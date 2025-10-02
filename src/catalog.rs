//! AWS Glue Data Catalog client wrapper

use aws_sdk_glue::Client;
use datafusion::error::DataFusionError;
use thiserror::Error;

/// Custom Result type for Glue operations
pub type Result<T> = std::result::Result<T, GlueError>;

#[derive(Error, Debug)]
pub enum GlueError {
    #[error("Missing metadata '{0}' in Glue Data Catalog")]
    MissingMetadata(String),

    #[error("AWS SDK error: {0}")]
    AWSError(#[from] Box<dyn std::error::Error + Send + Sync>),

    #[error("Delta Lake error: {0}")]
    DeltaTable(#[from] deltalake::DeltaTableError),

    #[error("DataFusion error: {0}")]
    DataFusion(#[from] DataFusionError),
}

/// Automatic conversion to DataFusion errors
impl From<GlueError> for DataFusionError {
    fn from(e: GlueError) -> Self {
        match e {
            GlueError::DataFusion(df_err) => df_err,
            other => DataFusionError::External(Box::new(other)),
        }
    }
}

/// Wrapper around AWS Glue client for catalog operations
#[derive(Debug)]
pub struct GlueCatalog {
    client: Client,
}

impl GlueCatalog {
    /// Create a new GlueCatalog from AWS config
    ///
    /// Automatically registers S3 object store handlers for Delta Lake
    pub fn new(config: &aws_config::SdkConfig) -> Self {
        // Register S3 handlers for Delta Lake
        deltalake::aws::register_handlers(None);

        Self {
            client: Client::new(config),
        }
    }

    /// List all table names in a database
    pub async fn list_tables(
        &self,
        catalog_id: Option<&str>,
        database_name: impl Into<String>,
    ) -> Result<Vec<String>> {
        let database_name = database_name.into();
        let mut builder = self.client.get_tables().database_name(database_name);

        if let Some(catalog) = catalog_id {
            builder = builder.catalog_id(catalog);
        }

        let response = builder
            .send()
            .await
            .map_err(|e| GlueError::AWSError(Box::new(e)))?;

        let table_names = response
            .table_list
            .unwrap_or_default()
            .into_iter()
            .map(|table| table.name)
            .collect();

        Ok(table_names)
    }

    /// Get the S3 storage location for a table
    pub async fn get_table_location(
        &self,
        catalog_id: Option<&str>,
        database_name: impl Into<String>,
        table_name: impl Into<String>,
    ) -> Result<String> {
        let database_name = database_name.into();
        let table_name = table_name.into();
        let mut builder = self
            .client
            .get_table()
            .database_name(database_name)
            .name(table_name);

        if let Some(catalog) = catalog_id {
            builder = builder.catalog_id(catalog);
        }

        let response = builder
            .send()
            .await
            .map_err(|e| GlueError::AWSError(Box::new(e)))?;

        let location = response
            .table
            .ok_or_else(|| GlueError::MissingMetadata("Table".to_string()))?
            .storage_descriptor
            .ok_or_else(|| GlueError::MissingMetadata("StorageDescriptor".to_string()))?
            .location
            .ok_or_else(|| GlueError::MissingMetadata("Location".to_string()))?;

        // Replace s3a:// with s3:// for compatibility
        let location = location.replace("s3a://", "s3://");

        // Remove Spark placeholder suffix if present
        const PLACEHOLDER_SUFFIX: &str = "-__PLACEHOLDER__";
        if location.ends_with(PLACEHOLDER_SUFFIX) {
            Ok(location[..location.len() - PLACEHOLDER_SUFFIX.len()].to_string())
        } else {
            Ok(location)
        }
    }
}
