use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::future::poll_fn;
use std::ops::Range;
use std::path::PathBuf;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

use monoio::buf::IoBufMut;
use monoio::io::{AsyncReadRent, AsyncWriteRent, AsyncWriteRentExt, Split, Splitable};
use monoio::net::{TcpStream, UnixStream};
use varve_proto::error::ErrorCode;
use varve_proto::protocol::{
    HandshakeRequest, HandshakeResponse, Message, Request, RequestHeader, SUPPORTED_VERSIONS,
    read_frame, read_response_header, write_request,
};

use crate::client::ClientConfig;
use crate::error::Error;
use crate::util::{Notify, expiry, until, within};

#[derive(Debug, Default)]
pub(crate) struct Tasks {
    live: Cell<usize>,
    ended: Notify,
}

impl Tasks {
    pub(crate) async fn ended(&self) {
        loop {
            let ended = self.ended.wait();
            if self.live.get() == 0 {
                return;
            }
            ended.await;
        }
    }

    fn spawn(self: &Rc<Self>, task: impl std::future::Future<Output = ()> + 'static) {
        self.live.set(self.live.get() + 1);
        let tasks = self.clone();
        monoio::spawn(async move {
            task.await;
            tasks.live.set(tasks.live.get() - 1);
            tasks.ended.notify();
        });
    }
}

/// Where a core listens.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Address {
    /// A TCP address.
    Tcp(std::net::SocketAddr),
    /// A Unix domain socket path.
    Uds(PathBuf),
}

impl From<std::net::SocketAddr> for Address {
    fn from(a: std::net::SocketAddr) -> Self {
        Address::Tcp(a)
    }
}

impl From<PathBuf> for Address {
    fn from(p: PathBuf) -> Self {
        Address::Uds(p)
    }
}

impl From<&std::path::Path> for Address {
    fn from(p: &std::path::Path) -> Self {
        Address::Uds(p.to_path_buf())
    }
}

#[derive(Debug)]
pub(crate) struct Response {
    error: ErrorCode,
    bytes: Vec<u8>,
    body_at: usize,
}

impl Response {
    pub(crate) fn decode<'a, M: Message<'a>>(&'a self) -> Result<M, Error> {
        if self.error != ErrorCode::None {
            return Err(Error::Server(self.error));
        }
        Ok(M::decode(self.body())?)
    }

    pub(crate) fn body(&self) -> &[u8] {
        &self.bytes[self.body_at..]
    }

    pub(crate) fn range_of(&self, part: &[u8]) -> Range<usize> {
        let at = part.as_ptr() as usize - self.bytes.as_ptr() as usize;
        debug_assert!(at + part.len() <= self.bytes.len());
        at..at + part.len()
    }

    pub(crate) fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

#[derive(Debug, Default)]
struct Slot {
    result: RefCell<Option<Result<Response, Error>>>,
    waker: RefCell<Option<Waker>>,
}

impl Slot {
    fn complete(&self, r: Result<Response, Error>) {
        *self.result.borrow_mut() = Some(r);
        if let Some(w) = self.waker.take() {
            w.wake();
        }
    }
}

#[derive(Debug)]
pub(crate) struct Conn {
    address: Address,
    out: RefCell<Vec<u8>>,
    wake: Notify,
    stop: Notify,
    closed: Notify,
    pending: RefCell<BTreeMap<u32, Rc<Slot>>>,
    next_id: Cell<u32>,
    dead: Cell<bool>,
    closing: Cell<bool>,
    max_response_bytes: u32,
    request_timeout: Duration,
}

impl Conn {
    pub(crate) async fn open(
        address: &Address,
        config: &ClientConfig,
        tasks: &Rc<Tasks>,
    ) -> Result<Rc<Conn>, Error> {
        let started = Instant::now();
        let connect = async {
            Ok::<_, Error>(match address {
                Address::Tcp(a) => {
                    let s = TcpStream::connect_addr(*a).await?;
                    s.set_nodelay(true)?;
                    Conn::start(s, address.clone(), config, tasks)
                }
                Address::Uds(p) => {
                    let s = UnixStream::connect(p).await?;
                    Conn::start(s, address.clone(), config, tasks)
                }
            })
        };
        let conn = within(config.connect_timeout, connect)
            .await
            .ok_or(Error::Timeout)??;
        let left = config.connect_timeout.saturating_sub(started.elapsed());
        if let Err(e) = conn.handshake(left).await {
            conn.close();
            return Err(e);
        }
        Ok(conn)
    }

    fn start<S>(stream: S, address: Address, config: &ClientConfig, tasks: &Rc<Tasks>) -> Rc<Conn>
    where
        S: Split + AsyncReadRent + AsyncWriteRent + 'static,
    {
        let conn = Rc::new(Conn {
            address,
            out: RefCell::new(Vec::new()),
            wake: Notify::default(),
            stop: Notify::default(),
            closed: Notify::default(),
            pending: RefCell::new(BTreeMap::new()),
            next_id: Cell::new(1),
            dead: Cell::new(false),
            closing: Cell::new(false),
            max_response_bytes: config.max_response_bytes,
            request_timeout: config.request_timeout,
        });
        let (rd, wr) = stream.into_split();
        tasks.spawn(read_loop(conn.clone(), rd));
        tasks.spawn(write_loop(conn.clone(), wr));
        conn
    }

    async fn handshake(&self, limit: Duration) -> Result<(), Error> {
        let req = HandshakeRequest {
            versions: SUPPORTED_VERSIONS.to_vec(),
        };
        let r = self.request_within(&req, limit).await?;
        let h: HandshakeResponse<'_> = r.decode()?;
        for want in SUPPORTED_VERSIONS {
            let got = h.versions.iter().find(|v| v.api_key == want.api_key);
            if !matches!(got, Some(v) if v.version == Ok(0)) {
                return Err(Error::Unsupported {
                    api_key: want.api_key,
                });
            }
        }
        Ok(())
    }

    pub(crate) fn address(&self) -> &Address {
        &self.address
    }

    pub(crate) fn is_dead(&self) -> bool {
        self.dead.get()
    }

    pub(crate) async fn request<'a, R: Request<'a>>(&self, req: &R) -> Result<Response, Error> {
        self.request_within(req, self.request_timeout).await
    }

    pub(crate) async fn request_waiting<'a, R: Request<'a>>(
        &self,
        req: &R,
        wait: Duration,
    ) -> Result<Response, Error> {
        let limit = self.request_timeout.saturating_add(wait);
        self.request_within(req, limit).await
    }

    async fn request_within<'a, R: Request<'a>>(
        &self,
        req: &R,
        limit: Duration,
    ) -> Result<Response, Error> {
        if self.dead.get() || self.closing.get() {
            return Err(Error::Disconnected);
        }
        let id = self.next_id.get();
        self.next_id.set(id.wrapping_add(1));
        write_request(
            &mut self.out.borrow_mut(),
            &RequestHeader {
                api_key: R::API_KEY as u16,
                api_version: 0,
                correlation_id: id,
            },
            req,
        );
        let slot = Rc::new(Slot::default());
        self.pending.borrow_mut().insert(id, slot.clone());
        self.wake.notify();
        let _forget = Forget { conn: self, id };
        let mut expired = pin!(expiry(limit));
        poll_fn(|cx| {
            if let Some(r) = slot.result.take() {
                return Poll::Ready(r);
            }
            *slot.waker.borrow_mut() = Some(cx.waker().clone());
            if expired.as_mut().poll(cx).is_ready() {
                self.fail(Error::Timeout);
            }
            Poll::Pending
        })
        .await
    }

    pub(crate) fn close(&self) {
        self.closing.set(true);
        self.closed.notify();
        self.wake.notify();
    }

    fn complete(&self, id: u32, r: Response) {
        if let Some(slot) = self.pending.borrow_mut().remove(&id) {
            slot.complete(Ok(r));
        }
    }

    fn fail(&self, e: Error) {
        if self.dead.replace(true) {
            return;
        }
        self.stop.notify();
        let pending = std::mem::take(&mut *self.pending.borrow_mut());
        for slot in pending.into_values() {
            slot.complete(Err(e.clone()));
        }
        self.wake.notify();
    }
}

struct Forget<'a> {
    conn: &'a Conn,
    id: u32,
}

impl Drop for Forget<'_> {
    fn drop(&mut self) {
        self.conn.pending.borrow_mut().remove(&self.id);
    }
}

const READ_BUFFER: usize = 64 << 10;

const OWN_BUFFER_AT: usize = 32 << 10;

const MIN_READ: usize = READ_BUFFER - OWN_BUFFER_AT;

const _: () = {
    let frame_len_bytes = 4;
    let longest_partial_shared_frame = frame_len_bytes + OWN_BUFFER_AT - 1;
    assert!(longest_partial_shared_frame < READ_BUFFER);
};

async fn read_loop<R: AsyncReadRent>(conn: Rc<Conn>, mut rd: R) {
    let mut buf: Vec<u8> = Vec::with_capacity(READ_BUFFER);
    let mut start = 0;
    loop {
        loop {
            let rest = &buf[start..];
            match read_frame(rest, conn.max_response_bytes) {
                Ok(Some((frame, n))) => {
                    let frame = frame.to_vec();
                    start += n;
                    if !deliver(&conn, frame) {
                        return;
                    }
                }
                Ok(None) => {
                    let Some(len) = rest.first_chunk::<4>().map(|p| u32::from_le_bytes(*p)) else {
                        break;
                    };
                    let len = len as usize;
                    if len < OWN_BUFFER_AT {
                        break;
                    }
                    let mut own = Vec::with_capacity(len);
                    own.extend_from_slice(&rest[4..]);
                    start = buf.len();
                    while own.len() < len {
                        let Some(b) = read_some(&conn, &mut rd, own, len).await else {
                            return;
                        };
                        own = b;
                    }
                    if !deliver(&conn, own) {
                        return;
                    }
                }
                Err(e) => return conn.fail(Error::Protocol(e)),
            }
        }
        if start == buf.len() {
            buf.clear();
            start = 0;
        } else if buf.capacity() - buf.len() < MIN_READ {
            buf.copy_within(start.., 0);
            buf.truncate(buf.len() - start);
            start = 0;
        }
        let cap = buf.capacity();
        let Some(b) = read_some(&conn, &mut rd, buf, cap).await else {
            return;
        };
        buf = b;
    }
}

fn deliver(conn: &Conn, frame: Vec<u8>) -> bool {
    match read_response_header(&frame) {
        Ok((h, body)) => {
            let body_at = frame.len() - body.len();
            let r = Response {
                error: h.error_code,
                bytes: frame,
                body_at,
            };
            conn.complete(h.correlation_id, r);
            true
        }
        Err(e) => {
            conn.fail(Error::Protocol(e));
            false
        }
    }
}

async fn read_some<R: AsyncReadRent>(
    conn: &Conn,
    rd: &mut R,
    buf: Vec<u8>,
    end: usize,
) -> Option<Vec<u8>> {
    let (failed, closed) = (conn.stop.wait(), conn.closed.wait());
    let stop = async {
        until(failed, closed).await;
    };
    if conn.dead.get() || conn.closing.get() {
        return None;
    }
    let len = buf.len();
    let (res, slice) = until(rd.read(buf.slice_mut(len..end)), stop).await?;
    match res {
        Ok(0) | Err(_) => {
            conn.fail(Error::Disconnected);
            None
        }
        Ok(_) => Some(slice.into_inner()),
    }
}

async fn write_loop<W: AsyncWriteRent>(conn: Rc<Conn>, mut wr: W) {
    let mut spare = Vec::new();
    loop {
        let wake = conn.wake.wait();
        let stop = conn.stop.wait();
        if conn.dead.get() {
            break;
        }
        if !conn.out.borrow().is_empty() {
            let out = std::mem::replace(&mut *conn.out.borrow_mut(), spare);
            let Some((res, mut b)) = until(wr.write_all(out), stop).await else {
                return;
            };
            if res.is_err() {
                conn.fail(Error::Disconnected);
                break;
            }
            b.clear();
            spare = b;
            continue;
        }
        if conn.closing.get() {
            break;
        }
        wake.await;
    }
    let _ = wr.shutdown().await;
}
