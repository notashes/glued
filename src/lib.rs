//! DataFusion integration for AWS Glue Data Catalog
//!
//! This library provides both `CatalogProvider` and `SchemaProvider` implementations
//! for AWS Glue Data Catalog, allowing DataFusion to query Delta Lake tables registered in Glue.

pub mod catalog;

use std::any::Any;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, SchemaProvider};
use datafusion::datasource::TableProvider;
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::prelude::SessionContext;
use deltalake::DeltaTableBuilder;

#[cfg(feature = "tracing")]
use tracing::{debug, info, instrument, warn};

#[cfg(feature = "cache")]
use moka::future::Cache;
#[cfg(feature = "cache")]
use std::time::Duration;

pub use crate::catalog::{GlueCatalog, GlueError, Result};

/// A DataFusion `SchemaProvider` backed by AWS Glue Data Catalog
///
/// This represents a single Glue database and provides access to all tables within it.
pub struct GlueSchemaProvider {
    catalog: Arc<GlueCatalog>,
    catalog_id: Option<String>,
    database_name: String,
    table_names: Vec<String>,

    #[cfg(feature = "cache")]
    table_cache: Cache<String, Arc<dyn TableProvider>>,
}

// Manual Debug implementation because TableProvider isn't Debug
impl std::fmt::Debug for GlueSchemaProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GlueSchemaProvider")
            .field("catalog", &self.catalog)
            .field("catalog_id", &self.catalog_id)
            .field("database_name", &self.database_name)
            .field("table_names", &self.table_names)
            .finish()
    }
}

impl GlueSchemaProvider {
    /// Create a builder for `GlueSchemaProvider`
    pub fn builder(database_name: impl Into<String>) -> GlueSchemaProviderBuilder {
        GlueSchemaProviderBuilder::new(database_name)
    }

    /// Create a new `GlueSchemaProvider` for the given database (legacy method)
    #[deprecated(since = "0.1.0", note = "Use `GlueSchemaProvider::builder()` instead")]
    pub async fn try_new(
        catalog: Arc<GlueCatalog>,
        catalog_id: Option<String>,
        database_name: impl Into<String>,
    ) -> Result<Self> {
        Self::builder(database_name)
            .catalog(catalog)
            .catalog_id_opt(catalog_id)
            .build()
            .await
    }

    /// Get the underlying catalog
    pub fn catalog(&self) -> Arc<GlueCatalog> {
        self.catalog.clone()
    }
}

/// Builder for `GlueSchemaProvider`
pub struct GlueSchemaProviderBuilder {
    database_name: String,
    catalog: Option<Arc<GlueCatalog>>,
    catalog_id: Option<String>,

    #[cfg(feature = "cache")]
    cache_max_capacity: u64,
    #[cfg(feature = "cache")]
    cache_ttl: Duration,
}

impl GlueSchemaProviderBuilder {
    fn new(database_name: impl Into<String>) -> Self {
        Self {
            database_name: database_name.into(),
            catalog: None,
            catalog_id: None,

            #[cfg(feature = "cache")]
            cache_max_capacity: 100,
            #[cfg(feature = "cache")]
            cache_ttl: Duration::from_secs(300), // 5 minutes
        }
    }

    /// Set the Glue catalog
    pub fn catalog(mut self, catalog: Arc<GlueCatalog>) -> Self {
        self.catalog = Some(catalog);
        self
    }

    /// Set the optional catalog ID
    pub fn catalog_id(mut self, id: impl Into<String>) -> Self {
        self.catalog_id = Some(id.into());
        self
    }

    /// Set the optional catalog ID (for Option<String>)
    pub fn catalog_id_opt(mut self, id: Option<String>) -> Self {
        self.catalog_id = id;
        self
    }

    /// Set cache max capacity (only with 'cache' feature)
    #[cfg(feature = "cache")]
    pub fn cache_max_capacity(mut self, capacity: u64) -> Self {
        self.cache_max_capacity = capacity;
        self
    }

    /// Set cache TTL (only with 'cache' feature)
    #[cfg(feature = "cache")]
    pub fn cache_ttl(mut self, ttl: Duration) -> Self {
        self.cache_ttl = ttl;
        self
    }

    /// Build the `GlueSchemaProvider`
    #[cfg_attr(feature = "tracing", instrument(skip(self), fields(database = %self.database_name)))]
    pub async fn build(self) -> Result<GlueSchemaProvider> {
        let catalog = self
            .catalog
            .ok_or_else(|| GlueError::MissingMetadata("catalog is required".to_string()))?;

        #[cfg(feature = "tracing")]
        debug!("Fetching table list from Glue catalog");

        // List all tables in the database
        let table_names = catalog
            .list_tables(self.catalog_id.as_deref(), &self.database_name)
            .await?;

        #[cfg(feature = "tracing")]
        info!(count = table_names.len(), "Retrieved table names from Glue");

        Ok(GlueSchemaProvider {
            catalog,
            catalog_id: self.catalog_id,
            database_name: self.database_name,
            table_names,

            #[cfg(feature = "cache")]
            table_cache: Cache::builder()
                .max_capacity(self.cache_max_capacity)
                .time_to_live(self.cache_ttl)
                .build(),
        })
    }
}

#[async_trait]
impl SchemaProvider for GlueSchemaProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn table_names(&self) -> Vec<String> {
        self.table_names.clone()
    }

    #[cfg_attr(feature = "tracing", instrument(skip(self), fields(table = %name, database = %self.database_name)))]
    async fn table(&self, name: &str) -> DataFusionResult<Option<Arc<dyn TableProvider>>> {
        // Check cache first
        #[cfg(feature = "cache")]
        if let Some(cached) = self.table_cache.get(name).await {
            #[cfg(feature = "tracing")]
            debug!("Table cache hit");
            return Ok(Some(cached));
        }

        #[cfg(feature = "cache")]
        #[cfg(feature = "tracing")]
        debug!("Table cache miss");

        #[cfg(feature = "tracing")]
        debug!("Fetching table location from Glue");

        // Get table storage location from Glue catalog
        let table_location = match self
            .catalog
            .get_table_location(self.catalog_id.as_deref(), &self.database_name, name)
            .await
        {
            Ok(location) => {
                #[cfg(feature = "tracing")]
                info!(%location, "Resolved table location");
                location
            }
            Err(e) => {
                #[cfg(feature = "tracing")]
                warn!(error = %e, "Table not found in Glue catalog");
                return Ok(None);
            }
        };

        // Load as Delta table
        #[cfg(feature = "tracing")]
        debug!("Loading Delta table");

        let table = DeltaTableBuilder::from_uri(&table_location)
            .load()
            .await
            .map_err(|e| {
                #[cfg(feature = "tracing")]
                warn!(error = %e, "Failed to load Delta table");
                DataFusionError::External(Box::new(e))
            })?;

        #[cfg(feature = "tracing")]
        info!(files = table.get_files_count(), "Delta table loaded");

        let provider = Arc::new(table) as Arc<dyn TableProvider>;

        // Cache the result
        #[cfg(feature = "cache")]
        {
            self.table_cache
                .insert(name.to_string(), provider.clone())
                .await;
            #[cfg(feature = "tracing")]
            debug!("Table cached");
        }

        Ok(Some(provider))
    }

    fn table_exist(&self, name: &str) -> bool {
        self.table_names.contains(&name.to_string())
    }
}

/// A DataFusion `CatalogProvider` backed by AWS Glue Data Catalog
///
/// This allows registering multiple Glue databases as schemas in a DataFusion catalog.
#[derive(Debug)]
pub struct GlueCatalogProvider {
    schemas: parking_lot::RwLock<std::collections::HashMap<String, Arc<dyn SchemaProvider>>>,
}

impl GlueCatalogProvider {
    /// Create a new empty `GlueCatalogProvider`
    pub fn new() -> Self {
        Self {
            schemas: parking_lot::RwLock::new(std::collections::HashMap::new()),
        }
    }

    /// Register a Glue database as a schema
    pub fn register_schema(
        &self,
        name: impl Into<String>,
        schema: Arc<dyn SchemaProvider>,
    ) -> DataFusionResult<()> {
        let mut schemas = self.schemas.write();
        schemas.insert(name.into(), schema);
        Ok(())
    }
}

impl Default for GlueCatalogProvider {
    fn default() -> Self {
        Self::new()
    }
}

impl CatalogProvider for GlueCatalogProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema_names(&self) -> Vec<String> {
        let schemas = self.schemas.read();
        schemas.keys().cloned().collect()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        let schemas = self.schemas.read();
        schemas.get(name).cloned()
    }

    fn register_schema(
        &self,
        name: &str,
        schema: Arc<dyn SchemaProvider>,
    ) -> DataFusionResult<Option<Arc<dyn SchemaProvider>>> {
        let mut schemas = self.schemas.write();
        Ok(schemas.insert(name.to_string(), schema))
    }
}

/// Extension trait for `SessionContext` to simplify Glue catalog setup
#[async_trait]
pub trait GlueContextExt {
    /// Register a Glue database with this SessionContext in one line
    ///
    /// # Example
    /// ```no_run
    /// use datafusion::prelude::SessionContext;
    /// use glue_query_runner::GlueContextExt;
    ///
    /// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// let aws_config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
    /// let ctx = SessionContext::new()
    ///     .with_glue_database(&aws_config, "my_database")
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    async fn with_glue_database(
        self,
        aws_config: &aws_config::SdkConfig,
        database: impl Into<String> + Send,
    ) -> Result<Self>
    where
        Self: Sized;
}

#[async_trait]
impl GlueContextExt for SessionContext {
    async fn with_glue_database(
        self,
        aws_config: &aws_config::SdkConfig,
        database: impl Into<String> + Send,
    ) -> Result<Self> {
        let database = database.into();
        let glue_catalog = Arc::new(GlueCatalog::new(aws_config));

        let schema_provider = GlueSchemaProvider::builder(&database)
            .catalog(glue_catalog)
            .build()
            .await?;

        let catalog_provider = GlueCatalogProvider::new();
        catalog_provider.register_schema(&database, Arc::new(schema_provider))?;

        self.register_catalog("glue", Arc::new(catalog_provider));

        Ok(self)
    }
}
