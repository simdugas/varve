use std::fmt::Write as _;
use std::io::Write as _;
use std::time::{Duration, UNIX_EPOCH};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use serde::Serialize;
use serde_json::Value;
use varve_proto::record::Record;

use crate::args::Field;
use crate::util::Failure;

const BINARY_SHARE: f64 = 0.3;

pub(crate) fn write_stdout(bytes: &[u8]) -> Result<(), Failure> {
    let mut out = std::io::stdout().lock();
    match out.write_all(bytes).and_then(|()| out.flush()) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => Ok(()),
        Err(e) => Err(Failure::op(format!("writing to stdout: {e}"))),
    }
}

pub(crate) fn text(bytes: Option<&[u8]>, out: &mut String) {
    let Some(bytes) = bytes else {
        out.push_str("<null>");
        return;
    };
    match std::str::from_utf8(bytes) {
        Ok(s) if !s.chars().any(char::is_control) => {
            out.push_str(s);
            return;
        }
        _ => {}
    }
    let mut unprintable = 0usize;
    for chunk in bytes.utf8_chunks() {
        unprintable += chunk.invalid().len();
        unprintable += chunk
            .valid()
            .chars()
            .filter(|c| c.is_control())
            .map(char::len_utf8)
            .sum::<usize>();
    }
    if unprintable as f64 > BINARY_SHARE * bytes.len() as f64 {
        let _ = write!(out, "<binary, {} bytes>", bytes.len());
        return;
    }
    for chunk in bytes.utf8_chunks() {
        for c in chunk.valid().chars() {
            match c {
                '\\' => out.push_str("\\\\"),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                c if c.is_control() => {
                    let mut buf = [0u8; 4];
                    for b in c.encode_utf8(&mut buf).bytes() {
                        let _ = write!(out, "\\x{b:02x}");
                    }
                }
                c => out.push(c),
            }
        }
        for b in chunk.invalid() {
            let _ = write!(out, "\\x{b:02x}");
        }
    }
}

pub(crate) fn text_line(r: &Record<'_>, fields: &[Field], out: &mut String) {
    for f in fields {
        match f {
            Field::Offset => {
                let _ = write!(out, "{}", r.offset);
            }
            Field::Ts => out.push_str(&timestamp(r.timestamp)),
            Field::Key => text(r.key, out),
        }
        out.push('\t');
    }
    text(r.value, out);
    out.push('\n');
}

pub(crate) fn json_line(r: &Record<'_>, out: &mut String) {
    let (key, key_b64) = json_bytes(r.key);
    let (value, value_b64) = json_bytes(r.value);
    let line = JsonRecord {
        offset: r.offset,
        ts: match rfc3339(r.timestamp) {
            Some(t) => Value::String(t),
            None => r.timestamp.into(),
        },
        key,
        key_b64,
        value,
        value_b64,
    };
    out.push_str(&serde_json::to_string(&line).expect("plain struct serializes"));
    out.push('\n');
}

#[derive(Serialize)]
struct JsonRecord<'a> {
    offset: u64,
    ts: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    key: Option<Option<&'a str>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    key_b64: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    value: Option<Option<&'a str>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    value_b64: Option<String>,
}

fn json_bytes(bytes: Option<&[u8]>) -> (Option<Option<&str>>, Option<String>) {
    match bytes {
        None => (Some(None), None),
        Some(b) => match std::str::from_utf8(b) {
            Ok(s) => (Some(Some(s)), None),
            Err(_) => (None, Some(B64.encode(b))),
        },
    }
}

const MAX_RFC3339_MICROS: i64 = 253_402_300_800_000_000;

fn rfc3339(micros: i64) -> Option<String> {
    (0..MAX_RFC3339_MICROS).contains(&micros).then(|| {
        let t = UNIX_EPOCH + Duration::from_micros(micros as u64);
        humantime::format_rfc3339_micros(t).to_string()
    })
}

pub(crate) fn timestamp(micros: i64) -> String {
    rfc3339(micros).unwrap_or_else(|| micros.to_string())
}

pub(crate) fn table(header: &[&str], rows: &[Vec<String>]) -> String {
    let mut widths: Vec<usize> = header.iter().map(|h| h.chars().count()).collect();
    for r in rows {
        for (w, c) in widths.iter_mut().zip(r) {
            *w = (*w).max(c.chars().count());
        }
    }
    let mut out = String::new();
    let mut line = |cells: &mut dyn Iterator<Item = &str>| {
        let cells: Vec<&str> = cells.collect();
        for (i, c) in cells.iter().enumerate() {
            if i + 1 == cells.len() {
                out.push_str(c);
            } else {
                let _ = write!(out, "{c:<w$}  ", w = widths[i]);
            }
        }
        out.push('\n');
    };
    line(&mut header.iter().copied());
    for r in rows {
        line(&mut r.iter().map(String::as_str));
    }
    out
}
