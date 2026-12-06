use bigdata_rust::error_sink::ErrorSink;
use bigdata_rust::parallel::{Counts, Options, Pipeline};
use bigdata_rust::partitioning::{PartitionWriter, ShardReport, Strategy, write_manifest};
use bigdata_rust::postgres_sink::{InputSchema, LoadOptions, load};
use bigdata_rust::streaming::{Filter, Format, RecordWriter, generate};
use clap::{Args, Parser, Subcommand};
use serde::Serialize;
use std::fs::File;
use std::io::{self, Write};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Instant;

#[derive(Parser)]
#[command(
    version,
    about = "Stream, transform, partition, and measure large CSV/NDJSON files"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Write deterministic test data without keeping records in memory
    Generate {
        #[arg(long, value_enum)]
        format: Format,
        #[arg(long)]
        output: PathBuf,
        #[arg(long)]
        count: u64,
    },
    /// Validate, filter, and transform records; save rejected records separately
    Process {
        #[command(flatten)]
        read: ReadArgs,
        #[arg(long)]
        output: PathBuf,
        #[arg(long)]
        errors: PathBuf,
    },
    /// Split validated records by stable key hash or ID range and write a manifest
    Partition {
        #[command(flatten)]
        read: ReadArgs,
        #[arg(long)]
        output_dir: PathBuf,
        #[arg(
            long,
            required_unless_present = "boundaries",
            conflicts_with = "boundaries"
        )]
        shards: Option<NonZeroUsize>,
        #[arg(long, value_delimiter = ',')]
        boundaries: Vec<u64>,
    },
    /// Load bounded chunks into PostgreSQL using COPY and durable ID deduplication
    LoadPostgres {
        #[arg(long)]
        input: PathBuf,
        #[arg(long, value_enum)]
        format: Format,
        #[arg(long, value_enum, default_value = "rust")]
        input_schema: InputSchema,
        #[arg(long)]
        errors: PathBuf,
        #[arg(long, default_value_t = 8)]
        partitions: i32,
        #[arg(long, default_value_t = 3)]
        retry_attempts: u8,
        #[arg(long, env = "BIGDATA_PG_LOCK_TIMEOUT_MS", default_value_t = 5000)]
        lock_timeout_ms: u32,
        #[command(flatten)]
        tuning: Tuning,
    },
    /// Measure the pipeline with identical serialization and without disk output
    Benchmark {
        #[command(flatten)]
        read: ReadArgs,
        #[arg(long, default_value_t = 3, value_parser = clap::value_parser!(u8).range(1..=20))]
        iterations: u8,
    },
}

#[derive(Args)]
struct ReadArgs {
    #[arg(long)]
    input: PathBuf,
    #[arg(long, value_enum)]
    format: Format,
    #[arg(long, value_enum)]
    output_format: Option<Format>,
    #[arg(long, default_value_t = 0)]
    min_amount: u64,
    #[arg(long)]
    key_prefix: Option<String>,
    #[command(flatten)]
    tuning: Tuning,
}

#[derive(Args)]
struct Tuning {
    #[arg(long, env = "BIGDATA_THREADS", default_value_t = default_threads())]
    threads: usize,
    #[arg(long, env = "BIGDATA_BATCH_SIZE", default_value_t = 512)]
    batch_size: usize,
    #[arg(long, env = "BIGDATA_QUEUE_CAPACITY", default_value_t = 2)]
    queue_capacity: usize,
    #[arg(long, env = "BIGDATA_MAX_RECORD_BYTES", default_value_t = 16384)]
    max_record_bytes: usize,
}

impl Tuning {
    fn pipeline(&self) -> io::Result<Pipeline> {
        Pipeline::new(Options {
            threads: self.threads,
            batch_size: self.batch_size,
            queue_capacity: self.queue_capacity,
            max_record_bytes: self.max_record_bytes,
        })
    }
}

impl ReadArgs {
    fn filter(&self) -> Filter {
        Filter {
            min_amount: self.min_amount,
            key_prefix: self
                .key_prefix
                .as_ref()
                .map(|value| value.trim().to_ascii_lowercase()),
        }
    }

    fn output_format(&self) -> Format {
        self.output_format.unwrap_or(self.format)
    }
}

fn default_threads() -> usize {
    std::thread::available_parallelism()
        .map_or(1, NonZeroUsize::get)
        .min(8)
}

#[derive(Serialize)]
struct Timing {
    elapsed_seconds: f64,
    rows_per_second: f64,
    #[serde(flatten)]
    counts: Counts,
}

impl Timing {
    fn new(start: Instant, counts: Counts) -> Self {
        let elapsed_seconds = start.elapsed().as_secs_f64();
        Self {
            elapsed_seconds,
            rows_per_second: counts.read as f64 / elapsed_seconds.max(f64::EPSILON),
            counts,
        }
    }
}

#[derive(Serialize)]
struct PartitionReport {
    format: Format,
    partitioning: Strategy,
    #[serde(flatten)]
    timing: Timing,
    shards: Vec<ShardReport>,
}

fn main() -> ExitCode {
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(error) => {
            let status = if error.use_stderr() { 64 } else { 0 };
            return match error.print() {
                Ok(()) => ExitCode::from(status),
                Err(_) => ExitCode::FAILURE,
            };
        }
    };
    match execute(cli.command) {
        Ok(status) => ExitCode::from(status),
        Err(error) => {
            eprintln!("bigdata-rust: {error}");
            ExitCode::FAILURE
        }
    }
}

fn execute(command: Command) -> io::Result<u8> {
    match command {
        Command::Generate {
            format,
            output,
            count,
        } => {
            generate(File::create_new(output)?, format, count)?;
            print_json(&serde_json::json!({"generated": count, "format": format}))?;
            Ok(0)
        }
        Command::Process {
            read,
            output,
            errors,
        } => process(read, &output, &errors),
        Command::Partition {
            read,
            output_dir,
            shards,
            boundaries,
        } => {
            let strategy = match shards {
                Some(shards) => Strategy::Hash { shards },
                None => Strategy::Range { boundaries },
            };
            partition(read, &output_dir, strategy)
        }
        Command::LoadPostgres {
            input,
            format,
            input_schema,
            errors,
            partitions,
            retry_attempts,
            lock_timeout_ms,
            tuning,
        } => {
            let dsn = std::env::var("BIGDATA_PG_DSN")
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "set BIGDATA_PG_DSN"))?;
            let pipeline = tuning.pipeline()?;
            let source = File::open(input)?;
            let start = Instant::now();
            let mut sink = ErrorSink::new(File::create_new(errors)?);
            let counts = load(
                &pipeline,
                source,
                format,
                &mut sink,
                &dsn,
                LoadOptions {
                    schema: input_schema,
                    partitions,
                    lock_timeout_ms,
                    retry_attempts,
                },
            )?;
            let elapsed = start.elapsed().as_secs_f64();
            print_json(&serde_json::json!({
                "counts": counts, "elapsed_seconds": elapsed,
                "rows_per_second": counts.total as f64 / elapsed.max(f64::EPSILON),
            }))?;
            Ok(completed_with(counts.rejected))
        }
        Command::Benchmark { read, iterations } => benchmark(read, iterations),
    }
}

fn process(read: ReadArgs, output: &Path, errors: &Path) -> io::Result<u8> {
    ensure_new(output)?;
    ensure_new(errors)?;
    if output == errors {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "output and errors must be distinct",
        ));
    }
    let pipeline = read.tuning.pipeline()?;
    let source = File::open(&read.input)?;
    let start = Instant::now();
    let mut output = RecordWriter::new(File::create_new(output)?, read.output_format())?;
    let mut errors = ErrorSink::new(File::create_new(errors)?);
    let counts = pipeline.run(
        source,
        read.format,
        &read.filter(),
        |row| output.write(row),
        |row| errors.write(row),
    )?;
    output.flush()?;
    errors.flush()?;
    let status = completed_with(counts.rejected);
    print_json(&Timing::new(start, counts))?;
    Ok(status)
}

fn partition(read: ReadArgs, output_dir: &Path, strategy: Strategy) -> io::Result<u8> {
    let pipeline = read.tuning.pipeline()?;
    let source = File::open(&read.input)?;
    let start = Instant::now();
    let format = read.output_format();
    let mut writer = PartitionWriter::new(output_dir, format, strategy.clone())?;
    let mut errors = ErrorSink::new(File::create_new(output_dir.join("errors.ndjson"))?);
    let counts = pipeline.run(
        source,
        read.format,
        &read.filter(),
        |row| writer.write(row),
        |row| errors.write(row),
    )?;
    errors.flush()?;
    let shards = writer.finish()?;
    let status = completed_with(counts.rejected);
    let report = PartitionReport {
        format,
        partitioning: strategy,
        timing: Timing::new(start, counts),
        shards,
    };
    write_manifest(&output_dir.join("manifest.json"), &report)?;
    print_json(&report)?;
    Ok(status)
}

fn benchmark(read: ReadArgs, iterations: u8) -> io::Result<u8> {
    let pipeline = read.tuning.pipeline()?;
    let filter = read.filter();
    let mut runs = Vec::with_capacity(usize::from(iterations));
    for _ in 0..iterations {
        let start = Instant::now();
        let mut output = RecordWriter::new(io::sink(), read.output_format())?;
        let mut errors = ErrorSink::new(io::sink());
        let counts = pipeline.run(
            File::open(&read.input)?,
            read.format,
            &filter,
            |row| output.write(row),
            |row| errors.write(row),
        )?;
        output.flush()?;
        errors.flush()?;
        runs.push(Timing::new(start, counts));
    }
    let mut rates: Vec<_> = runs.iter().map(|run| run.rows_per_second).collect();
    rates.sort_by(f64::total_cmp);
    let median = (rates[(rates.len() - 1) / 2] + rates[rates.len() / 2]) / 2.0;
    let status = completed_with(
        runs.iter()
            .map(|run| run.counts.rejected)
            .max()
            .unwrap_or_default(),
    );
    print_json(&serde_json::json!({
        "threads": read.tuning.threads,
        "output_format": read.output_format(),
        "output_destination": "discard",
        "median_rows_per_second": median,
        "iterations": runs
    }))?;
    Ok(status)
}

fn ensure_new(path: &Path) -> io::Result<()> {
    if path.try_exists()? {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("destination exists: {}", path.display()),
        ));
    }
    Ok(())
}

fn completed_with(rejected: u64) -> u8 {
    if rejected == 0 { 0 } else { 2 }
}

fn print_json(value: &impl Serialize) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    serde_json::to_writer_pretty(&mut stdout, value)?;
    stdout.write_all(b"\n")
}
