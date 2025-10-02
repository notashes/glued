use clap::{command, Parser, ValueEnum};

/// Explain mode for query execution
#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum ExplainMode {
    /// Show basic execution plan (EXPLAIN)
    Plan,
    /// Show execution plan with runtime metrics (EXPLAIN ANALYZE)
    Analyze,
    /// Show detailed execution plan with verbose metrics (EXPLAIN ANALYZE VERBOSE)
    AnalyzeVerbose,
}

#[derive(Parser)]
#[command(name = "sql-runner")]
#[command(version)]
#[command(about = "Execute SQL queries against Delta Lake tables in AWS Glue Data Catalog")]
#[command(after_help = "EXAMPLES:\n  \
    sql-runner query.sql\n  \
    sql-runner query.sql -d my_database\n  \
    sql-runner query.sql --explain analyze\n  \
    sql-runner --input-folder ./queries --output-folder ./results")]
pub struct Args {
    /// Path to a single SQL file to execute (can be positional or -f/--file)
    #[arg(value_name = "FILE", group = "input")]
    pub query_file: Option<String>,

    /// Path to a single SQL file to execute (alternative to positional)
    #[arg(
        short = 'f',
        long = "file",
        group = "input",
        conflicts_with = "query_file"
    )]
    pub file_flag: Option<String>,

    /// Output file path for single file mode
    #[arg(short = 'o', long = "output", default_value = "/tmp/query_result")]
    pub output_file: String,

    /// Path to folder containing SQL files
    #[arg(long = "input-folder", group = "input")]
    pub input_folder: Option<String>,

    /// Output folder for batch processing mode
    #[arg(long = "output-folder")]
    pub output_folder: Option<String>,

    /// Explain mode: show query execution plan
    #[arg(long = "explain", value_name = "MODE")]
    pub explain: Option<ExplainMode>,

    /// Suppress terminal output (write to file only)
    #[arg(long = "quiet", short = 'q')]
    pub quiet: bool,

    /// Skip writing output file (terminal only)
    #[arg(long = "no-output-file")]
    pub no_output_file: bool,

    /// AWS Glue database name
    #[arg(short = 'd', long = "database", default_value = "tpcds_1000_delta")]
    pub database: String,

    /// AWS Glue catalog ID (optional)
    #[arg(long = "catalog-id")]
    pub catalog_id: Option<String>,
}

impl Args {
    /// Validate arguments and return errors if invalid
    pub fn validate(&self) -> Result<(), String> {
        if self.input_folder.is_some() && self.output_folder.is_none() {
            return Err("--output-folder is required when using --input-folder".to_string());
        }

        if self.quiet && self.no_output_file {
            return Err(
                "cannot use --quiet and --no-output-file together (no output would be generated)"
                    .to_string(),
            );
        }

        let has_input = self.query_file.is_some()
            || self.file_flag.is_some()
            || self.input_folder.is_some();

        if !has_input {
            return Err("must provide either a query file or --input-folder\nTry 'sql-runner --help' for more information.".to_string());
        }

        Ok(())
    }

    /// Get the resolved query file path (from positional or flag argument)
    pub fn resolved_query_file(&self) -> Option<String> {
        self.query_file.clone().or(self.file_flag.clone())
    }
}
