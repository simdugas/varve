use std::cell::Cell;
use std::fmt;
use std::io::Write;
use std::sync::RwLock;
use std::sync::atomic::{AtomicU8, Ordering};

use crate::config::LogLevel;

static LEVEL: AtomicU8 = AtomicU8::new(LogLevel::Info as u8);

static SINK: RwLock<Option<fn(&str)>> = RwLock::new(None);

thread_local! {
    static CORE: Cell<Option<u16>> = const { Cell::new(None) };
}

pub(crate) fn set_level(level: LogLevel) {
    LEVEL.store(level as u8, Ordering::Relaxed);
}

/// Routes every log line, newline included, to `sink` instead of the
/// process's stderr, process-wide. Meant for in-process tests: for example
/// `set_sink(|line| eprint!("{line}"))` lets the test harness capture the
/// lines of the server threads a test starts, and `set_sink(|_| {})`
/// silences them.
pub fn set_sink(sink: fn(&str)) {
    *SINK.write().unwrap_or_else(|e| e.into_inner()) = Some(sink);
}

pub(crate) fn set_core(core: u16) {
    CORE.with(|c| c.set(Some(core)));
}

pub(crate) fn enabled(level: LogLevel) -> bool {
    level as u8 <= LEVEL.load(Ordering::Relaxed)
}

pub(crate) fn write(level: LogLevel, args: fmt::Arguments<'_>) {
    let name = match level {
        LogLevel::Error => "ERROR",
        LogLevel::Warn => "WARN ",
        LogLevel::Info => "INFO ",
        LogLevel::Debug => "DEBUG",
    };
    let core = CORE.with(Cell::get);
    let ts = Timestamp::now();
    let line = match core {
        Some(c) => format!("{ts} {name} core-{c} {args}\n"),
        None => format!("{ts} {name} main {args}\n"),
    };
    let sink = *SINK.read().unwrap_or_else(|e| e.into_inner());
    match sink {
        Some(sink) => sink(&line),
        None => {
            let _ = std::io::stderr().lock().write_all(line.as_bytes());
        }
    }
}

macro_rules! log_at {
    ($level:expr, $($arg:tt)*) => {
        if $crate::logging::enabled($level) {
            $crate::logging::write($level, format_args!($($arg)*));
        }
    };
}
macro_rules! error { ($($arg:tt)*) => { $crate::logging::log_at!($crate::config::LogLevel::Error, $($arg)*) }; }
macro_rules! warning { ($($arg:tt)*) => { $crate::logging::log_at!($crate::config::LogLevel::Warn, $($arg)*) }; }
macro_rules! info { ($($arg:tt)*) => { $crate::logging::log_at!($crate::config::LogLevel::Info, $($arg)*) }; }
macro_rules! debug { ($($arg:tt)*) => { $crate::logging::log_at!($crate::config::LogLevel::Debug, $($arg)*) }; }
pub(crate) use {debug, error, info, log_at, warning};

fn civil_from_unix_days(days: i64) -> (i64, i64, i64) {
    const DAYS_0000_03_01_TO_1970_01_01: i64 = 719_468;
    const DAYS_PER_ERA: i64 = 146_097;
    let z = days + DAYS_0000_03_01_TO_1970_01_01;
    let era = z.div_euclid(DAYS_PER_ERA);
    let day_of_era = z.rem_euclid(DAYS_PER_ERA);
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_from_march = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_from_march + 2) / 5 + 1;
    let month = if month_from_march < 10 {
        month_from_march + 3
    } else {
        month_from_march - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

struct Timestamp(std::time::Duration);

impl Timestamp {
    fn now() -> Self {
        Timestamp(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default(),
        )
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let secs = self.0.as_secs();
        let (days, rem) = (secs / 86_400, secs % 86_400);
        let (year, month, day) = civil_from_unix_days(days as i64);
        write!(
            f,
            "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
            rem / 3_600,
            rem / 60 % 60,
            rem % 60,
            self.0.subsec_millis()
        )
    }
}
