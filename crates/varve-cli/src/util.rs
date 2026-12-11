use std::cell::Cell;
use std::future::{Future, poll_fn};
use std::net::ToSocketAddrs;
use std::path::PathBuf;
use std::pin::pin;
use std::task::{Poll, Waker};

use varve_client::{Address, Client, ClientConfig, Error, Offsets};

use crate::args::Args;

pub(crate) const FAILED: u8 = 1;
pub(crate) const USAGE: u8 = 2;
pub(crate) const UNREACHABLE: u8 = 3;
pub(crate) const INTERRUPTED: u8 = 130;

#[derive(Debug)]
pub(crate) struct Failure {
    pub(crate) code: u8,
    pub(crate) message: Option<String>,
}

impl Failure {
    pub(crate) fn op(message: impl Into<String>) -> Failure {
        Failure {
            code: FAILED,
            message: Some(message.into()),
        }
    }

    pub(crate) fn usage(message: impl Into<String>) -> Failure {
        Failure {
            code: USAGE,
            message: Some(message.into()),
        }
    }

    pub(crate) fn client(context: &str, e: &Error) -> Failure {
        Failure {
            code: exit_code(e),
            message: Some(format!("{context}: {e}")),
        }
    }
}

pub(crate) fn exit_code(e: &Error) -> u8 {
    match e {
        Error::Io(_) | Error::Disconnected | Error::Timeout => UNREACHABLE,
        _ => FAILED,
    }
}

pub(crate) fn address(addr: &str) -> Result<Address, Failure> {
    if addr.contains('/') {
        return Ok(Address::Uds(PathBuf::from(addr)));
    }
    let unreachable = |why: String| Failure {
        code: UNREACHABLE,
        message: Some(format!("can't resolve {addr}: {why}")),
    };
    addr.to_socket_addrs()
        .map_err(|e| unreachable(e.to_string()))?
        .next()
        .map(Address::Tcp)
        .ok_or_else(|| unreachable("no address".to_string()))
}

pub(crate) fn client_config(args: &Args) -> Result<ClientConfig, Failure> {
    let mut config = ClientConfig::new(address(&args.addr)?);
    config.connect_timeout = args.connect_timeout;
    config.request_timeout = args.request_timeout;
    Ok(config)
}

pub(crate) async fn connect(args: &Args) -> Result<Client, Failure> {
    Client::connect(client_config(args)?)
        .await
        .map_err(|e| Failure::client(&format!("connecting to {}", args.addr), &e))
}

pub(crate) async fn offsets_of(
    client: &Client,
    topic: &str,
    name: Option<&str>,
) -> Result<Offsets, Failure> {
    client
        .list_offsets(name.unwrap_or(""), &[topic])
        .await
        .pop()
        .expect("one topic asked")
        .map_err(|e| Failure::client(&format!("reading the offsets of {topic}"), &e))
}

pub(crate) type Runtime = monoio::Runtime<monoio::time::TimeDriver<monoio::IoUringDriver>>;

pub(crate) fn runtime() -> Result<Runtime, Failure> {
    monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
        .enable_timer()
        .build()
        .map_err(|e| Failure::op(format!("starting the io_uring runtime: {e}")))
}

pub(crate) enum Either<A, B> {
    Left(A),
    Right(B),
}

pub(crate) async fn race<A: Future, B: Future>(a: A, b: B) -> Either<A::Output, B::Output> {
    let mut a = pin!(a);
    let mut b = pin!(b);
    poll_fn(|cx| {
        if let Poll::Ready(v) = a.as_mut().poll(cx) {
            return Poll::Ready(Either::Left(v));
        }
        if let Poll::Ready(v) = b.as_mut().poll(cx) {
            return Poll::Ready(Either::Right(v));
        }
        Poll::Pending
    })
    .await
}

#[derive(Default)]
pub(crate) struct Notify {
    set: Cell<bool>,
    waker: Cell<Option<Waker>>,
}

impl Notify {
    pub(crate) fn notify(&self) {
        self.set.set(true);
        if let Some(w) = self.waker.take() {
            w.wake();
        }
    }

    pub(crate) async fn wait(&self) {
        poll_fn(|cx| {
            if self.set.replace(false) {
                Poll::Ready(())
            } else {
                self.waker.set(Some(cx.waker().clone()));
                Poll::Pending
            }
        })
        .await
    }
}
