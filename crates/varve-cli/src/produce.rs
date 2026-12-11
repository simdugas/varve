use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::io::{self, Write};
use std::os::fd::AsFd;
use std::os::unix::ffi::OsStrExt;
use std::rc::Rc;

use varve_client::{Compression, Delivery, Error, Producer, ProducerConfig};

use crate::args::{Args, Codec, Output, Produce};
use crate::signal::Interrupt;
use crate::util::{Either, FAILED, Failure, INTERRUPTED, Notify, connect, exit_code, race};

const CHUNK: usize = 64 << 10;

pub(crate) async fn run(args: &Args, p: &Produce) -> Result<u8, Failure> {
    let mut interrupt = Interrupt::install()?;
    let client = connect(args).await?;
    let producer = client.producer(ProducerConfig {
        linger: p.linger,
        max_batch_bytes: p.batch_bytes as usize,
        compression: match p.compression {
            Codec::Lz4 => Compression::Lz4,
            Codec::None => Compression::None,
        },
        ..ProducerConfig::default()
    });
    let queue = Rc::new(Queue::default());
    let printer = monoio::spawn(print(queue.clone(), args.output));
    let sender = Sender {
        producer: &producer,
        topic: &p.topic,
        key: p.key.as_ref().map(|k| k.as_bytes()),
        key_sep: p.key_sep.as_ref().map(|s| s.as_bytes()),
        queue: &queue,
    };

    let mut interrupted = false;
    let mut read_error = None;
    if let Some(v) = &p.value {
        sender.send(v.as_bytes()).await;
    } else {
        let delimiter = match (p.raw, p.null) {
            (true, _) => None,
            (false, true) => Some(0),
            (false, false) => Some(b'\n'),
        };
        let mut input = Input::stdin().map_err(|e| Failure::op(format!("reading stdin: {e}")))?;
        loop {
            match race(input.fill(), interrupt.wait()).await {
                Either::Right(()) => {
                    interrupted = true;
                    break;
                }
                Either::Left(Err(e)) => {
                    read_error = Some(e);
                    break;
                }
                Either::Left(Ok(0)) => {
                    if delimiter.is_none() || !input.pending.is_empty() {
                        let rest = std::mem::take(&mut input.pending);
                        sender.send(&rest).await;
                    }
                    break;
                }
                Either::Left(Ok(_)) => {
                    if let Some(d) = delimiter {
                        let mut start = 0;
                        while let Some(i) = input.pending[start..].iter().position(|&b| b == d) {
                            sender.send(&input.pending[start..start + i]).await;
                            start += i + 1;
                        }
                        input.pending.drain(..start);
                    }
                }
            }
        }
    }

    producer.flush().await;
    queue.closed.set(true);
    queue.notify.notify();
    let summary = printer.await;

    if args.output == Output::Text {
        let mut line = format!("produced {} records to {}", summary.acked, p.topic);
        if let Some((a, b)) = summary.range {
            line.push_str(&format!(" (offsets {a}..{b})"));
        }
        eprintln!("{line}");
    }
    let mut code = 0;
    if let Some(e) = &summary.first_error {
        eprintln!(
            "varve: {} of {} records failed: {e}",
            summary.failed,
            summary.acked + summary.failed
        );
        code = summary.worst;
    }
    if let Some(e) = read_error {
        eprintln!("varve: reading stdin: {e}");
        code = code.max(FAILED);
    }
    if interrupted || interrupt.fired() {
        code = INTERRUPTED;
    }
    Ok(code)
}

struct Sender<'a> {
    producer: &'a Producer,
    topic: &'a str,
    key: Option<&'a [u8]>,
    key_sep: Option<&'a [u8]>,
    queue: &'a Queue,
}

impl Sender<'_> {
    async fn send(&self, record: &[u8]) {
        let (key, value) = match self.key_sep {
            Some(sep) => match find(record, sep) {
                Some(i) => (Some(&record[..i]), &record[i + sep.len()..]),
                None => (None, record),
            },
            None => (self.key, record),
        };
        let d = self.producer.send(self.topic, key, Some(value)).await;
        self.queue.items.borrow_mut().push_back(d);
        self.queue.notify.notify();
    }
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

#[derive(Default)]
struct Queue {
    items: RefCell<VecDeque<Result<Delivery, Error>>>,
    closed: Cell<bool>,
    notify: Notify,
}

#[derive(Default)]
struct Summary {
    acked: u64,
    failed: u64,
    range: Option<(u64, u64)>,
    first_error: Option<Error>,
    worst: u8,
}

async fn print(queue: Rc<Queue>, output: Output) -> Summary {
    let mut s = Summary::default();
    let mut out = io::BufWriter::new(io::stdout().lock());
    let mut broken = false;
    loop {
        let item = queue.items.borrow_mut().pop_front();
        let r = match item {
            Some(Ok(d)) => d.await,
            Some(Err(e)) => Err(e),
            None if queue.closed.get() => break,
            None => {
                if !broken && out.flush().is_err() {
                    broken = true;
                }
                queue.notify.wait().await;
                continue;
            }
        };
        match &r {
            Ok(o) => {
                s.acked += 1;
                s.range = Some(s.range.map_or((*o, *o), |(a, b)| (a.min(*o), b.max(*o))));
            }
            Err(e) => {
                s.failed += 1;
                s.worst = s.worst.max(exit_code(e));
                s.first_error.get_or_insert_with(|| e.clone());
            }
        }
        if output == Output::Json && !broken {
            let line = match &r {
                Ok(o) => serde_json::json!({ "offset": o }),
                Err(e) => serde_json::json!({ "error": e.to_string() }),
            };
            if writeln!(out, "{line}").is_err() {
                broken = true;
            }
        }
    }
    if !broken {
        let _ = out.flush();
    }
    s
}

struct Input {
    file: monoio::fs::File,
    pending: Vec<u8>,
    spare: Option<Vec<u8>>,
}

impl Input {
    fn stdin() -> io::Result<Input> {
        let fd = io::stdin().as_fd().try_clone_to_owned()?;
        Ok(Input {
            file: monoio::fs::File::from_std(std::fs::File::from(fd))?,
            pending: Vec::new(),
            spare: None,
        })
    }

    async fn fill(&mut self) -> io::Result<usize> {
        let buf = self
            .spare
            .take()
            .unwrap_or_else(|| Vec::with_capacity(CHUNK));
        // Offset -1: the file's own position, so pipes, terminals and
        // redirected files all read in order.
        let (r, mut buf) = self.file.read_at(buf, u64::MAX).await;
        let n = r?;
        self.pending.extend_from_slice(&buf[..n]);
        buf.clear();
        self.spare = Some(buf);
        Ok(n)
    }
}
