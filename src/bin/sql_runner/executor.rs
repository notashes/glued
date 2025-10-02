use std::fs;
use std::io::Write;
use std::path::Path;
use std::time::Instant;

use datafusion::prelude::*;

use super::cli::{Args, ExplainMode};

/// Execute a single SQL file and handle results
pub async fn execute_sql_file(
    file_path: &Path,
    output_path: &Path,
    ctx: &SessionContext,
    args: &Args,
) -> anyhow::Result<()> {
    // Parse queries from file
    let queries = parse_queries(file_path)?;
    if queries.is_empty() {
        anyhow::bail!("No valid SQL queries found in file");
    }

    // Setup output file if needed
    let mut output = (!args.no_output_file)
        .then(|| -> anyhow::Result<_> {
            let mut f = fs::File::create(output_path)?;
            writeln_file(&mut f, file_path)?;
            Ok(f)
        })
        .transpose()?;

    // Execute each query
    for (i, query) in queries.iter().enumerate() {
        let sql = build_query(query, args.explain);

        if let Some(ref mut f) = output {
            writeln!(f, "\nQuery {}: {}", i + 1, query.lines().next().unwrap_or("").trim())?;
            writeln!(f, "{}", "-".repeat(80))?;
        }

        let start = Instant::now();
        match ctx.sql(&sql).await?.collect().await {
            Ok(batches) => {
                let elapsed = start.elapsed();
                let rows: usize = batches.iter().map(|b| b.num_rows()).sum();

                // Write to file
                if let Some(ref mut f) = output {
                    for batch in &batches {
                        writeln!(f, "{}",
                            datafusion::arrow::util::pretty::pretty_format_batches(&[batch.clone()])?)?;
                    }
                    writeln!(f, "\nQuery Statistics:\n• Execution Time: {:?}\n• Rows Returned: {}", elapsed, rows)?;
                }

                // Print to terminal
                if !args.quiet {
                    let label = if args.explain.is_some() { "Execution Plan" } else { "Results" };
                    println!("\nQuery {} {}:", i + 1, label);
                    for batch in &batches {
                        println!("{}",
                            datafusion::arrow::util::pretty::pretty_format_batches(&[batch.clone()])?);
                    }
                    println!("{} rows in {:.2}s", rows, elapsed.as_secs_f64());
                }
            }
            Err(e) => {
                if let Some(ref mut f) = output {
                    writeln!(f, "Query failed: {}", e)?;
                }
                if !args.quiet {
                    eprintln!("❌ Query failed: {}", e);
                }
                return Err(e.into());
            }
        }
    }

    Ok(())
}

/// Parse SQL queries from a file
fn parse_queries(path: &Path) -> anyhow::Result<Vec<String>> {
    Ok(fs::read_to_string(path)?
        .split(';')
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.starts_with("--"))
        .map(String::from)
        .collect())
}

/// Build SQL with EXPLAIN prefix if needed
fn build_query(query: &str, mode: Option<ExplainMode>) -> String {
    match mode {
        Some(ExplainMode::Plan) => format!("EXPLAIN {}", query),
        Some(ExplainMode::Analyze) => format!("EXPLAIN ANALYZE {}", query),
        Some(ExplainMode::AnalyzeVerbose) => format!("EXPLAIN ANALYZE VERBOSE {}", query),
        None => query.to_string(),
    }
}

/// Write file header
fn writeln_file(f: &mut fs::File, path: &Path) -> std::io::Result<()> {
    writeln!(f, "SQL Query Results for {} - Generated at {}",
        path.file_name().unwrap_or_default().to_string_lossy(),
        chrono::Utc::now().format("%Y-%m-%d %H:%M:%S UTC"))?;
    writeln!(f, "{}", "=".repeat(80))
}

/// Find all SQL files in a directory
pub fn find_sql_files(dir: &str) -> anyhow::Result<Vec<std::path::PathBuf>> {
    let mut files: Vec<_> = fs::read_dir(dir)?
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.extension().map_or(false, |e| e == "sql"))
        .collect();

    files.sort();
    Ok(files)
}
