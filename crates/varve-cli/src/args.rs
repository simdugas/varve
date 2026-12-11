use std::ffi::OsString;
use std::time::Duration;

use clap::error::ErrorKind;
use clap::{Args as ClapArgs, CommandFactory, Parser, Subcommand, ValueEnum};

/// Parsed `varve` command line.
#[derive(Debug, Clone, PartialEq, Eq, Parser)]
#[command(
    name = "varve",
    version,
    about = "Command-line tool for Varve: produce, consume and inspect topics"
)]
pub struct Args {
    /// Server address: HOST:PORT, or a Unix socket path (anything with a `/`)
    #[arg(
        short,
        long,
        global = true,
        env = "VARVE_ADDR",
        default_value = "127.0.0.1:7400",
        value_name = "ADDR"
    )]
    pub addr: String,
    /// Output format
    #[arg(short, long, global = true, value_enum, default_value_t = Output::Text)]
    pub output: Output,
    /// Longest time to connect to a core, handshake included (e.g. 5s, 500ms)
    #[arg(long, global = true, value_name = "DURATION", value_parser = duration, default_value = "5s")]
    pub connect_timeout: Duration,
    /// Longest wait for an answer, on top of a long poll's wait (e.g. 30s)
    #[arg(long, global = true, value_name = "DURATION", value_parser = duration, default_value = "30s")]
    pub request_timeout: Duration,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Output {
    /// Plain text; tables are aligned
    Text,
    /// JSON: one object, or JSON Lines for streams of records
    Json,
}

/// A `varve` subcommand.
#[derive(Debug, Clone, PartialEq, Eq, Subcommand)]
pub enum Command {
    /// Append records to a topic, from VALUE or from stdin
    Produce(Produce),
    /// Print a topic's records
    Consume(Consume),
    /// List topics and the core that owns each
    Topics,
    /// Show a topic's start and end, and a consumer's committed offset and lag
    Offsets(Offsets),
    /// Show server metrics, per core
    Stats(Stats),
    /// Print a shell completion script
    Completions(Completions),
    /// Load existing topics and measure throughput and latency
    Bench(Bench),
}

/// `varve produce`.
#[derive(Debug, Clone, PartialEq, Eq, ClapArgs)]
pub struct Produce {
    /// Topic
    pub topic: String,
    /// One record with this value; without it, records are read from stdin
    #[arg(conflicts_with_all = ["null", "raw"])]
    pub value: Option<OsString>,
    /// Key of every record
    #[arg(short, long, value_name = "KEY", conflicts_with = "key_sep")]
    pub key: Option<OsString>,
    /// Split each record at the first SEP into key and value
    #[arg(long, value_name = "SEP", conflicts_with = "raw")]
    pub key_sep: Option<OsString>,
    /// Records on stdin end with NUL instead of a newline
    #[arg(short = '0', long, conflicts_with = "raw")]
    pub null: bool,
    /// All of stdin is one record
    #[arg(long)]
    pub raw: bool,
    /// Longest time a record waits for its batch to fill
    #[arg(long, value_name = "DURATION", value_parser = duration, default_value = "5ms")]
    pub linger: Duration,
    /// Send a batch once it reaches this many bytes (before compression)
    #[arg(long, value_name = "BYTES", default_value_t = 1 << 20,
          value_parser = clap::value_parser!(u32).range(1..))]
    pub batch_bytes: u32,
    /// Batch compression (LZ4 is kept only when it saves an eighth of the batch)
    #[arg(long, value_enum, default_value_t = Codec::Lz4)]
    pub compression: Codec,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Codec {
    /// LZ4 block compression
    Lz4,
    /// No compression
    None,
}

/// `varve consume`.
#[derive(Debug, Clone, PartialEq, Eq, ClapArgs)]
pub struct Consume {
    /// Topic
    pub topic: String,
    /// Consumer name: takes its lease, resumes from its committed offset
    /// and commits what was printed. Without one, reads from the log start
    /// and never commits.
    #[arg(long, value_name = "NAME", value_parser = clap::builder::NonEmptyStringValueParser::new())]
    pub name: Option<String>,
    /// Where to start: earliest, latest or an offset (overrides the
    /// committed offset)
    #[arg(long, value_name = "FROM", value_parser = start)]
    pub from: Option<Start>,
    /// Keep waiting for new records instead of stopping at the log end
    #[arg(short, long)]
    pub follow: bool,
    /// Stop after N records
    #[arg(short = 'n', long, value_name = "N")]
    pub count: Option<u64>,
    /// Don't commit (with --name)
    #[arg(long)]
    pub no_commit: bool,
    /// Fields printed before the value, tab-separated (text output)
    #[arg(long, value_enum, value_delimiter = ',', value_name = "FIELDS")]
    pub print: Vec<Field>,
    /// Write the exact bytes of one value, nothing else (needs -n 1; not to a
    /// terminal)
    #[arg(long, conflicts_with = "print")]
    pub raw_values: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Start {
    Earliest,
    Latest,
    Offset(u64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Field {
    /// The record's offset
    Offset,
    /// The record's timestamp (RFC 3339)
    Ts,
    /// The record's key
    Key,
}

/// `varve offsets`.
#[derive(Debug, Clone, PartialEq, Eq, ClapArgs)]
pub struct Offsets {
    /// Topic
    pub topic: String,
    /// Consumer name: adds its committed offset and lag
    #[arg(long, value_name = "NAME", value_parser = clap::builder::NonEmptyStringValueParser::new())]
    pub name: Option<String>,
}

/// `varve stats`.
#[derive(Debug, Clone, PartialEq, Eq, ClapArgs)]
pub struct Stats {
    /// Only this core (default: every core)
    #[arg(long, value_name = "N")]
    pub core: Option<u16>,
}

/// `varve completions`.
#[derive(Debug, Clone, PartialEq, Eq, ClapArgs)]
pub struct Completions {
    /// Shell
    #[arg(value_enum)]
    pub shell: Shell,
}

/// `varve bench`.
#[derive(Debug, Clone, PartialEq, Eq, ClapArgs)]
pub struct Bench {
    /// Topics to load, one run each (they must exist; the bench never
    /// deletes data)
    #[arg(required = true, value_name = "TOPIC")]
    pub topics: Vec<String>,
    /// Producer threads
    #[arg(long, value_name = "N", default_value_t = 1,
          value_parser = clap::value_parser!(u32).range(1..))]
    pub producers: u32,
    /// Consumer threads, anonymous readers (default 1; 0 for produce-only;
    /// with --max, none during the ramp unless given)
    #[arg(long, value_name = "M")]
    pub consumers: Option<u32>,
    /// Value size: bytes, or with a unit (B, KiB, MiB, GiB); at least 8
    #[arg(short = 's', long, visible_alias = "record-size", value_name = "SIZE",
          value_parser = message_size, default_value = "100")]
    pub message_size: u32,
    /// Measured time, after the warmup
    #[arg(long, value_name = "DURATION", value_parser = duration, default_value = "10s",
          conflicts_with = "max")]
    pub duration: Duration,
    /// Unmeasured time first
    #[arg(long, value_name = "DURATION", value_parser = duration, default_value = "2s")]
    pub warmup: Duration,
    /// Records/s per producer, on a fixed schedule (default: as fast as
    /// possible)
    #[arg(long, value_name = "RECORDS", conflicts_with = "max",
          value_parser = clap::value_parser!(u64).range(1..))]
    pub rate: Option<u64>,
    /// Find the max throughput: ramp the rate up by steps, then bisect
    #[arg(long)]
    pub max: bool,
    /// Length of each --max step
    #[arg(long, value_name = "DURATION", value_parser = duration, default_value = "5s",
          requires = "max")]
    pub step: Duration,
    /// Highest rate the --max ramp tries, records/s per producer
    #[arg(long, value_name = "RECORDS", requires = "max",
          value_parser = clap::value_parser!(u64).range(1..))]
    pub max_rate: Option<u64>,
    /// Ack p99 target for the sustainable rate of --max
    #[arg(long, value_name = "DURATION", value_parser = duration, requires = "max")]
    pub slo: Option<Duration>,
    /// Fill values with repeated text instead of random bytes
    #[arg(long)]
    pub compressible: bool,
    /// Pin the bench threads to these CPUs (e.g. 4-7,10); keep them apart
    /// from the server's cores
    #[arg(long, value_name = "LIST", value_parser = cpu_list)]
    pub cpus: Option<Cpus>,
    /// Longest time a record waits for its batch to fill
    #[arg(long, value_name = "DURATION", value_parser = duration, default_value = "5ms")]
    pub linger: Duration,
    /// Send a batch once it reaches this many bytes (before compression)
    #[arg(long, value_name = "BYTES", default_value_t = 1 << 20,
          value_parser = clap::value_parser!(u32).range(1..))]
    pub batch_bytes: u32,
    /// Batch compression (LZ4 is kept only when it saves an eighth of the batch)
    #[arg(long, value_enum, default_value_t = Codec::Lz4)]
    pub compression: Codec,
}

/// A shell `completions` supports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Shell {
    /// Bash
    Bash,
    /// Zsh
    Zsh,
    /// Fish
    Fish,
}

fn duration(s: &str) -> Result<Duration, humantime::DurationError> {
    humantime::parse_duration(s)
}

/// Smallest bench value: it starts with an 8-byte send time.
pub const MIN_MESSAGE_SIZE: u32 = 8;

/// Largest bench value, the server's largest `max_batch_bytes`.
const MAX_MESSAGE_SIZE: u64 = 1 << 30;

fn message_size(s: &str) -> Result<u32, String> {
    let expected = || "expected bytes, or a number with B, KiB, MiB or GiB".to_string();
    let digits = s.bytes().take_while(u8::is_ascii_digit).count();
    let (n, unit) = s.split_at(digits);
    let scale: u64 = match unit {
        "" | "B" => 1,
        "KiB" => 1 << 10,
        "MiB" => 1 << 20,
        "GiB" => 1 << 30,
        _ => return Err(expected()),
    };
    let n: u64 = n.parse().map_err(|_| expected())?;
    match n.checked_mul(scale) {
        Some(b) if b < u64::from(MIN_MESSAGE_SIZE) => Err(format!(
            "must be at least {MIN_MESSAGE_SIZE} bytes: values start with an 8-byte send time"
        )),
        Some(b) if b <= MAX_MESSAGE_SIZE => Ok(b as u32),
        _ => Err("must be at most 1GiB".to_string()),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cpus(pub Vec<usize>);

fn cpu_list(s: &str) -> Result<Cpus, String> {
    let bad = || format!("expected CPUs such as 4-7,10, got {s:?}");
    let mut cpus = Vec::new();
    for part in s.split(',') {
        let (a, b) = part.split_once('-').unwrap_or((part, part));
        let a: usize = a.parse().map_err(|_| bad())?;
        let b: usize = b.parse().map_err(|_| bad())?;
        if a > b || b >= 1 << 16 {
            return Err(bad());
        }
        cpus.extend(a..=b);
    }
    Ok(Cpus(cpus))
}

fn start(s: &str) -> Result<Start, String> {
    match s {
        "earliest" => Ok(Start::Earliest),
        "latest" => Ok(Start::Latest),
        _ => s
            .parse()
            .map(Start::Offset)
            .map_err(|_| "expected earliest, latest or an offset".to_string()),
    }
}

pub fn parse<I, T>(argv: I) -> Result<Args, clap::Error>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    let args = Args::try_parse_from(argv)?;
    if let Command::Consume(c) = &args.command {
        if c.raw_values && c.count != Some(1) {
            return Err(usage(
                ErrorKind::MissingRequiredArgument,
                "--raw-values needs -n 1: it writes exactly one value",
            ));
        }
        if c.raw_values && args.output == Output::Json {
            return Err(usage(
                ErrorKind::ArgumentConflict,
                "--raw-values can't be used with -o json",
            ));
        }
    }
    Ok(args)
}

pub fn usage(kind: ErrorKind, message: &str) -> clap::Error {
    Args::command().error(kind, message)
}
