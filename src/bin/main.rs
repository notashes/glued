mod sql_runner {
    pub mod cli;
    pub mod executor;
}

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

use aws_config::BehaviorVersion;
use clap::Parser;
use datafusion::execution::context::SessionConfig;
use datafusion::prelude::*;

use glue_query_runner::catalog::GlueCatalog;
use glue_query_runner::{GlueCatalogProvider, GlueSchemaProvider};

#[cfg(feature = "tracing")]
use tracing::{info, warn};

use sql_runner::cli::Args;
use sql_runner::executor::{execute_sql_file, find_sql_files};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Setup tracing if requested
    #[cfg(feature = "tracing")]
    if std::env::var("RUST_LOG").is_ok() {
        tracing_subscriber::fmt()
            .with_target(false)
            .with_thread_ids(true)
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .init();
    }

    // Parse and validate CLI args
    let args = Args::parse();
    args.validate().map_err(|e| {
        eprintln!("error: {}", e);
        std::process::exit(1)
    }).ok();

    // Prepare file list
    let files = prepare_files(&args)?;

    // Setup AWS and Glue catalog
    #[cfg(feature = "tracing")]
    info!("Loading AWS configuration");
    let aws_config = aws_config::load_defaults(BehaviorVersion::latest()).await;
    let glue_catalog = Arc::new(GlueCatalog::new(&aws_config));

    // Create schema provider
    #[cfg(feature = "tracing")]
    info!(database = %args.database, "Creating Glue schema provider");

    let schema_provider = GlueSchemaProvider::builder(&args.database)
        .catalog(glue_catalog)
        .catalog_id_opt(args.catalog_id.clone())
        .build()
        .await
        .map_err(|e| {
            eprintln!("error: failed to create schema provider: {}", e);
            eprintln!("  hint: ensure database '{}' exists in Glue catalog", args.database);
            #[cfg(feature = "tracing")]
            warn!(error = %e, "Failed to create schema provider");
            e
        })?;

    #[cfg(feature = "tracing")]
    info!("Schema provider created successfully");

    // Setup DataFusion context
    let config = SessionConfig::new()
        .with_information_schema(true)
        .with_target_partitions(num_cpus::get())
        .with_default_catalog_and_schema("glue", &args.database);

    let ctx = SessionContext::new_with_config(config);
    let catalog_provider = GlueCatalogProvider::new();
    catalog_provider.register_schema(&args.database, Arc::new(schema_provider))?;
    ctx.register_catalog("glue", Arc::new(catalog_provider));

    #[cfg(feature = "tracing")]
    info!("DataFusion context configured");

    // Execute all files
    for (sql_path, out_path) in &files {
        if !args.quiet {
            println!("\n>> {}", sql_path.file_name().unwrap_or_default().to_string_lossy());
        }

        if let Err(e) = execute_sql_file(sql_path, out_path, &ctx, &args).await {
            eprintln!("   error: {}", e);
        }
    }

    // Show output paths
    if !args.no_output_file && !args.quiet {
        if files.len() == 1 {
            println!("\nOutput: {}", files[0].1.display());
        } else {
            println!("\nOutputs:");
            for (_, out) in &files {
                println!("  {}", out.display());
            }
        }
    }

    Ok(())
}

/// Prepare list of (input, output) file pairs
fn prepare_files(args: &Args) -> anyhow::Result<Vec<(PathBuf, PathBuf)>> {
    if let Some(file) = args.resolved_query_file() {
        Ok(vec![(PathBuf::from(file), PathBuf::from(&args.output_file))])
    } else if let Some(dir) = &args.input_folder {
        let out_dir = args.output_folder.as_ref().unwrap();
        fs::create_dir_all(out_dir)?;

        let files = find_sql_files(dir)?;
        if files.is_empty() {
            anyhow::bail!("no SQL files found in '{}'", dir);
        }

        Ok(files
            .into_iter()
            .map(|f| {
                let stem = f.file_stem().unwrap_or_default().to_string_lossy();
                let out = PathBuf::from(out_dir).join(format!("{}_result.output", stem));
                (f, out)
            })
            .collect())
    } else {
        unreachable!("validation should have caught this")
    }
}
