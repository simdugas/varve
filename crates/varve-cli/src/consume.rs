use std::io::{self, IsTerminal, Write};
use std::time::Duration;

use varve_client::{Consumer, ConsumerConfig, Error, Fetched, Reader};

use crate::args::{Args, Consume, Output, Start};
use crate::output;
use crate::signal::Interrupt;
use crate::util::{Either, FAILED, Failure, INTERRUPTED, connect, offsets_of, race};

const MAX_WAIT: Duration = Duration::from_millis(500);

pub(crate) async fn run(args: &Args, c: &Consume) -> Result<u8, Failure> {
    if c.raw_values && io::stdout().is_terminal() {
        return Err(Failure::usage(
            "--raw-values writes raw bytes: redirect stdout to a file or a pipe",
        ));
    }
    let mut interrupt = Interrupt::install()?;
    let client = connect(args).await?;
    let topic = c.topic.as_str();
    let offsets = offsets_of(&client, topic, c.name.as_deref()).await?;
    let committed = c.name.as_ref().and(offsets.committed);
    let start = match (c.from, committed) {
        (Some(Start::Earliest), _) | (None, None) => offsets.log_start,
        (Some(Start::Latest), _) => offsets.end,
        (Some(Start::Offset(o)), _) => o,
        (None, Some(committed)) => committed,
    };
    let stop_at = (!c.follow).then_some(offsets.end);

    let mut source = match &c.name {
        Some(name) => {
            let mut consumer = client
                .consumer(
                    topic,
                    name,
                    ConsumerConfig {
                        max_wait: MAX_WAIT,
                        ..ConsumerConfig::default()
                    },
                )
                .await
                .map_err(|e| Failure::client(&format!("consuming {topic} as {name}"), &e))?;
            consumer.seek(start);
            Source::Named {
                consumer,
                commit: !c.no_commit,
            }
        }
        None => Source::Anonymous(client.reader(
            topic,
            start,
            ConsumerConfig {
                max_wait: MAX_WAIT,
                ..ConsumerConfig::default()
            },
        )),
    };

    let mut out = io::BufWriter::with_capacity(64 << 10, io::stdout().lock());
    let mut line = String::new();
    let mut printed = 0u64;
    let mut flushed = start;
    let end = loop {
        if c.count.is_some_and(|n| printed >= n) {
            break End::Done;
        }
        if stop_at.is_some_and(|s| source.position() >= s) {
            break End::Done;
        }
        if interrupt.fired() {
            break End::Interrupted;
        }
        let fetched = match race(source.poll(), interrupt.wait()).await {
            Either::Right(()) => break End::Interrupted,
            Either::Left(Err(e)) => break End::Failed(e),
            Either::Left(Ok(f)) => f,
        };
        let mut done = fetched.next_offset();
        let mut stopped = false;
        let mut write_error = None;
        let mut each = |r: varve_proto::record::Record<'_>| {
            if stopped {
                return;
            }
            if c.count.is_some_and(|n| printed >= n) || stop_at.is_some_and(|s| r.offset >= s) {
                done = r.offset;
                stopped = true;
                return;
            }
            line.clear();
            let write = if c.raw_values {
                out.write_all(r.value.unwrap_or_default())
            } else {
                match args.output {
                    Output::Text => output::text_line(&r, &c.print, &mut line),
                    Output::Json => output::json_line(&r, &mut line),
                }
                out.write_all(line.as_bytes())
            };
            if let Err(e) = write {
                done = r.offset;
                stopped = true;
                write_error = Some(e);
                return;
            }
            printed += 1;
        };
        if let Err(e) = fetched.for_each(&mut each) {
            break End::Failed(e);
        }
        if let Some(e) = write_error {
            break End::Write(e);
        }
        if let Err(e) = out.flush() {
            break End::Write(e);
        }
        flushed = done;
        source.stage_commit(flushed);
    };

    let end = match end {
        End::Write(e) => End::Write(e),
        other => match out.flush() {
            Ok(()) => other,
            Err(e) => End::Write(e),
        },
    };
    let commit = source.commit_now(start, flushed).await;
    let code = match end {
        End::Done if c.raw_values && printed == 0 => {
            eprintln!("varve: no record to write for --raw-values");
            FAILED
        }
        End::Done => 0,
        End::Interrupted => INTERRUPTED,
        End::Write(e) if e.kind() == io::ErrorKind::BrokenPipe => 0,
        End::Write(e) => {
            eprintln!("varve: writing to stdout: {e}");
            FAILED
        }
        End::Failed(e) => {
            let f = Failure::client(&format!("consuming {topic}"), &e);
            eprintln!("varve: {}", f.message.as_deref().unwrap_or_default());
            f.code
        }
    };
    match commit {
        Ok(()) => Ok(code),
        Err(e) => {
            let f = Failure::client(&format!("committing {topic} at {flushed}"), &e);
            Err(Failure {
                code: code.max(f.code),
                ..f
            })
        }
    }
}

enum End {
    Done,
    Interrupted,
    Write(io::Error),
    Failed(Error),
}

enum Source {
    Named { consumer: Consumer, commit: bool },
    Anonymous(Reader),
}

impl Source {
    fn position(&self) -> u64 {
        match self {
            Source::Named { consumer, .. } => consumer.position(),
            Source::Anonymous(reader) => reader.position(),
        }
    }

    async fn poll(&mut self) -> Result<Fetched, Error> {
        match self {
            Source::Named { consumer, .. } => consumer.poll().await,
            Source::Anonymous(reader) => reader.poll().await,
        }
    }

    fn stage_commit(&mut self, offset: u64) {
        if let Source::Named {
            consumer,
            commit: true,
        } = self
        {
            consumer.commit(offset);
        }
    }

    async fn commit_now(&mut self, start: u64, flushed: u64) -> Result<(), Error> {
        match self {
            Source::Named {
                consumer,
                commit: true,
            } if flushed != start => {
                consumer.commit(flushed);
                consumer.commit_now().await
            }
            _ => Ok(()),
        }
    }
}
