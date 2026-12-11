use std::collections::HashSet;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr};
use std::path::PathBuf;
use std::time::Duration;

use toml::{Table, Value};

const MIN_BLOCK: u64 = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Durability {
    Memory,
    GroupCommit,
    Fsync,
}

impl Durability {
    pub fn is_durable(self) -> bool {
        self != Durability::Memory
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum LogLevel {
    Error,
    Warn,
    Info,
    Debug,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListenConfig {
    pub tcp_bind: IpAddr,
    pub tcp_base_port: u16,
    pub uds_dir: Option<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupCommitConfig {
    pub interval: Duration,
    pub max_pending_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicConfig {
    pub name: String,
    pub core: u16,
    pub segment_bytes: u64,
    pub retention_bytes: Option<u64>,
    pub retention_age: Option<Duration>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    pub data_dir: Option<PathBuf>,
    pub durability: Durability,
    pub cores: u16,
    pub memory_pool_bytes: u64,
    pub max_batch_bytes: u32,
    pub max_request_bytes: u32,
    pub listen: ListenConfig,
    pub group_commit: GroupCommitConfig,
    pub consumer_lease: Duration,
    pub offsets_segment_bytes: u64,
    pub shutdown_timeout: Duration,
    pub log_level: LogLevel,
    pub retention_check_interval: Duration,
    pub memory_mode_max_bytes: u64,
    pub topics: Vec<TopicConfig>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError(String);

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ConfigError {}

fn err<T>(msg: impl Into<String>) -> Result<T, ConfigError> {
    Err(ConfigError(msg.into()))
}

impl Config {
    pub fn parse(text: &str) -> Result<Config, ConfigError> {
        let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
        Config::parse_for_cpus(text, cpus)
    }

    pub fn parse_for_cpus(text: &str, cpus: usize) -> Result<Config, ConfigError> {
        let table: Table = text
            .parse()
            .map_err(|e: toml::de::Error| ConfigError(format!("invalid TOML: {e}")))?;
        let mut root = Fields::new("", table);

        let durability = match root.string("durability")?.as_deref() {
            None | Some("group_commit") => Durability::GroupCommit,
            Some("memory") => Durability::Memory,
            Some("fsync") => Durability::Fsync,
            Some(other) => {
                return err(format!(
                    "durability: expected \"memory\", \"group_commit\" or \"fsync\", got {other:?}"
                ));
            }
        };
        let data_dir = root.string("data_dir")?.map(PathBuf::from);
        if data_dir.is_none() && durability.is_durable() {
            return err("data_dir is required unless durability = \"memory\"");
        }
        let default_cores = cpus.saturating_sub(1).clamp(1, u16::MAX as usize) as u16;
        let cores = match root.integer("cores")? {
            None => default_cores,
            Some(n) if (1..=1024).contains(&n) => n as u16,
            Some(n) => return err(format!("cores: must be between 1 and 1024, got {n}")),
        };
        let memory_pool_bytes = root
            .size("memory_pool_bytes")?
            .unwrap_or((u64::from(cores) * (8 << 20)).max(64 << 20));
        let max_batch_bytes = match root.size("max_batch_bytes")?.unwrap_or(1 << 20) {
            n if (1024..=(1 << 30)).contains(&n) => n as u32,
            n => {
                return err(format!(
                    "max_batch_bytes: must be between 1KiB and 1GiB, got {n}"
                ));
            }
        };
        let default_request = (u64::from(max_batch_bytes) + (64 << 10)).max(4 << 20);
        let max_request_bytes = root.size("max_request_bytes")?.unwrap_or(default_request);
        if max_request_bytes < u64::from(max_batch_bytes) + 1024
            || max_request_bytes > u32::MAX.into()
        {
            return err(
                "max_request_bytes: must leave room for a batch of max_batch_bytes and be below 4GiB",
            );
        }
        let per_core = memory_pool_bytes / u64::from(cores);
        if per_core / 4 < u64::from(max_batch_bytes) + (64 << 10) {
            return err(format!(
                "memory_pool_bytes: each of the {cores} cores needs a staging quarter that holds a \
                 batch of max_batch_bytes ({max_batch_bytes}); {memory_pool_bytes} is too small"
            ));
        }
        let consumer_lease = root
            .duration("consumer_lease")?
            .unwrap_or(Duration::from_secs(30));
        let shutdown_timeout = root
            .duration("shutdown_timeout")?
            .unwrap_or(Duration::from_secs(10));
        let offsets_segment_bytes = root.size("offsets_segment_bytes")?.unwrap_or(4 << 20);
        check_segment_bytes(
            "offsets_segment_bytes",
            offsets_segment_bytes,
            max_batch_bytes,
        )?;
        let log_level = match root.string("log_level")?.as_deref() {
            None | Some("info") => LogLevel::Info,
            Some("error") => LogLevel::Error,
            Some("warn") => LogLevel::Warn,
            Some("debug") => LogLevel::Debug,
            Some(other) => {
                return err(format!(
                    "log_level: expected \"error\", \"warn\", \"info\" or \"debug\", got {other:?}"
                ));
            }
        };

        let retention_check_interval = root
            .duration("retention_check_interval")?
            .unwrap_or(Duration::from_secs(30));
        if retention_check_interval.is_zero() {
            return err("retention_check_interval: must be positive");
        }
        let memory_mode_max_bytes = root.size("memory_mode_max_bytes")?.unwrap_or(1 << 30);

        let listen = match root.table("listen")? {
            None => Fields::new("listen.", Table::new()),
            Some(t) => t,
        };
        let listen = parse_listen(listen, cores)?;
        let group_commit = match root.table("group_commit")? {
            None => Fields::new("group_commit.", Table::new()),
            Some(t) => t,
        };
        let group_commit = parse_group_commit(group_commit)?;
        let topics = root.tables("topic")?;
        let topics = parse_topics(topics, cores, max_batch_bytes)?;
        root.finish()?;
        if durability == Durability::Memory {
            let largest = topics
                .iter()
                .map(|t| t.segment_bytes)
                .max()
                .unwrap_or(0)
                .max(offsets_segment_bytes);
            let need = topics.iter().map(|t| t.segment_bytes).sum::<u64>()
                + u64::from(cores) * offsets_segment_bytes
                + largest;
            if memory_mode_max_bytes < need {
                return err(format!(
                    "memory_mode_max_bytes: must hold every topic's and every core's offsets \
                     active segment plus one more of the largest ({need} bytes), got \
                     {memory_mode_max_bytes}"
                ));
            }
        }

        Ok(Config {
            data_dir,
            durability,
            cores,
            memory_pool_bytes,
            max_batch_bytes,
            max_request_bytes: max_request_bytes as u32,
            listen,
            group_commit,
            consumer_lease,
            offsets_segment_bytes,
            shutdown_timeout,
            log_level,
            retention_check_interval,
            memory_mode_max_bytes,
            topics,
        })
    }
}

fn parse_listen(mut t: Fields, cores: u16) -> Result<ListenConfig, ConfigError> {
    let tcp_bind = match t.string("tcp_bind")? {
        None => IpAddr::V4(Ipv4Addr::LOCALHOST),
        Some(s) => s
            .parse()
            .or_else(|_| err(format!("listen.tcp_bind: not an IP address: {s:?}")))?,
    };
    let tcp_base_port = match t.integer("tcp_base_port")? {
        None => 7400,
        Some(p) if p == 0 || (1..=i64::from(u16::MAX) - i64::from(cores) + 1).contains(&p) => {
            p as u16
        }
        Some(p) => {
            return err(format!(
                "listen.tcp_base_port: ports {p}..{p}+{cores} must be valid TCP ports"
            ));
        }
    };
    let uds_dir = t.string("uds_dir")?.map(PathBuf::from);
    t.finish()?;
    Ok(ListenConfig {
        tcp_bind,
        tcp_base_port,
        uds_dir,
    })
}

fn parse_group_commit(mut t: Fields) -> Result<GroupCommitConfig, ConfigError> {
    let interval = t.duration("interval")?.unwrap_or(Duration::from_millis(2));
    if interval.is_zero() {
        return err("group_commit.interval: must be positive");
    }
    let max_pending_bytes = t.size("max_pending_bytes")?.unwrap_or(1 << 20);
    if max_pending_bytes == 0 {
        return err("group_commit.max_pending_bytes: must be positive");
    }
    t.finish()?;
    Ok(GroupCommitConfig {
        interval,
        max_pending_bytes,
    })
}

fn parse_topics(
    tables: Vec<Fields>,
    cores: u16,
    max_batch_bytes: u32,
) -> Result<Vec<TopicConfig>, ConfigError> {
    let mut names = HashSet::new();
    let mut topics = Vec::with_capacity(tables.len());
    let mut next_core = 0u16;
    for mut t in tables {
        let Some(name) = t.string("name")? else {
            return err(format!("{}name: required", t.prefix));
        };
        check_topic_name(&name)?;
        if !names.insert(name.clone()) {
            return err(format!("topic {name:?} is declared twice"));
        }
        let core = match t.integer("core")? {
            Some(c) if (0..i64::from(cores)).contains(&c) => c as u16,
            Some(c) => {
                return err(format!(
                    "topic {name:?}: core {c} doesn't exist (cores = {cores})"
                ));
            }
            None => {
                let c = next_core;
                next_core = (next_core + 1) % cores;
                c
            }
        };
        let segment_bytes = t.size("segment_bytes")?.unwrap_or(64 << 20);
        check_segment_bytes(
            &format!("topic {name:?}: segment_bytes"),
            segment_bytes,
            max_batch_bytes,
        )?;
        let retention_bytes = t.size("retention_bytes")?;
        let retention_age = t.duration("retention_age")?;
        t.finish()?;
        topics.push(TopicConfig {
            name,
            core,
            segment_bytes,
            retention_bytes,
            retention_age,
        });
    }
    Ok(topics)
}

fn check_segment_bytes(what: &str, n: u64, max_batch_bytes: u32) -> Result<(), ConfigError> {
    if !n.is_multiple_of(MIN_BLOCK) || n > u64::from(u32::MAX) + 1 - MIN_BLOCK {
        return err(format!(
            "{what}: must be a multiple of 4KiB below 4GiB, got {n}"
        ));
    }
    if n < u64::from(max_batch_bytes) + MIN_BLOCK {
        return err(format!(
            "{what}: must hold a batch of max_batch_bytes ({max_batch_bytes}) plus a block, got {n}"
        ));
    }
    Ok(())
}

fn check_topic_name(name: &str) -> Result<(), ConfigError> {
    let ok_chars = name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    if name.is_empty() || name.len() > 255 || !ok_chars || name == "." || name == ".." {
        return err(format!(
            "topic name {name:?}: use 1-255 ASCII letters, digits, '.', '_' or '-'"
        ));
    }
    if name.starts_with("__") {
        return err(format!(
            "topic name {name:?}: names starting with \"__\" are reserved"
        ));
    }
    Ok(())
}

struct Fields {
    prefix: String,
    table: Table,
}

impl Fields {
    fn new(prefix: &str, table: Table) -> Self {
        Fields {
            prefix: prefix.to_string(),
            table,
        }
    }

    fn take(&mut self, key: &str) -> Option<Value> {
        self.table.remove(key)
    }

    fn type_error<T>(&self, key: &str, expected: &str, got: &Value) -> Result<T, ConfigError> {
        err(format!(
            "{}{key}: expected {expected}, got {}",
            self.prefix,
            got.type_str()
        ))
    }

    fn string(&mut self, key: &str) -> Result<Option<String>, ConfigError> {
        match self.take(key) {
            None => Ok(None),
            Some(Value::String(s)) => Ok(Some(s)),
            Some(v) => self.type_error(key, "a string", &v),
        }
    }

    fn integer(&mut self, key: &str) -> Result<Option<i64>, ConfigError> {
        match self.take(key) {
            None => Ok(None),
            Some(Value::Integer(n)) => Ok(Some(n)),
            Some(v) => self.type_error(key, "an integer", &v),
        }
    }

    fn size(&mut self, key: &str) -> Result<Option<u64>, ConfigError> {
        match self.take(key) {
            None => Ok(None),
            Some(Value::Integer(n)) if n >= 0 => Ok(Some(n as u64)),
            Some(Value::String(s)) => match parse_size(&s) {
                Some(n) => Ok(Some(n)),
                None => err(format!(
                    "{}{key}: invalid size {s:?} (use e.g. 4096, \"64KiB\", \"512MiB\", \"4GiB\")",
                    self.prefix
                )),
            },
            Some(v) => self.type_error(key, "a size", &v),
        }
    }

    fn duration(&mut self, key: &str) -> Result<Option<Duration>, ConfigError> {
        match self.take(key) {
            None => Ok(None),
            Some(Value::String(s)) => match parse_duration(&s) {
                Some(d) => Ok(Some(d)),
                None => err(format!(
                    "{}{key}: invalid duration {s:?} (use e.g. \"500us\", \"2ms\", \"30s\", \
                     \"5m\", \"1h\", \"7d\")",
                    self.prefix
                )),
            },
            Some(v) => self.type_error(key, "a duration string", &v),
        }
    }

    fn table(&mut self, key: &str) -> Result<Option<Fields>, ConfigError> {
        let prefix = format!("{}{key}.", self.prefix);
        match self.take(key) {
            None => Ok(None),
            Some(Value::Table(t)) => Ok(Some(Fields::new(&prefix, t))),
            Some(v) => self.type_error(key, "a table", &v),
        }
    }

    fn tables(&mut self, key: &str) -> Result<Vec<Fields>, ConfigError> {
        match self.take(key) {
            None => Ok(Vec::new()),
            Some(Value::Array(items)) => items
                .into_iter()
                .enumerate()
                .map(|(i, v)| match v {
                    Value::Table(t) => Ok(Fields::new(&format!("{key}[{i}]."), t)),
                    v => self.type_error(key, "an array of tables", &v),
                })
                .collect(),
            Some(v) => self.type_error(key, "an array of tables", &v),
        }
    }

    fn finish(self) -> Result<(), ConfigError> {
        match self.table.keys().next() {
            None => Ok(()),
            Some(k) => err(format!("unknown key {}{k}", self.prefix)),
        }
    }
}

fn parse_size(s: &str) -> Option<u64> {
    let (num, unit) = split_number(s)?;
    let mult: u64 = match unit {
        "" | "B" => 1,
        "KiB" => 1 << 10,
        "MiB" => 1 << 20,
        "GiB" => 1 << 30,
        "TiB" => 1 << 40,
        _ => return None,
    };
    num.checked_mul(mult)
}

fn parse_duration(s: &str) -> Option<Duration> {
    let (num, unit) = split_number(s)?;
    let micros: u64 = match unit {
        "us" => 1,
        "ms" => 1_000,
        "s" => 1_000_000,
        "m" => 60_000_000,
        "h" => 3_600_000_000,
        "d" => 86_400_000_000,
        _ => return None,
    };
    num.checked_mul(micros).map(Duration::from_micros)
}

fn split_number(s: &str) -> Option<(u64, &str)> {
    let s = s.trim();
    let digits = s.bytes().take_while(u8::is_ascii_digit).count();
    if digits == 0 {
        return None;
    }
    let num = s[..digits].parse().ok()?;
    Some((num, s[digits..].trim_start()))
}
