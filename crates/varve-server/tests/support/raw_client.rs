use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::Duration;

use varve_proto::error::ErrorCode;
use varve_proto::protocol::{
    ApiVersionRange, HandshakeRequest, HandshakeResponse, Message, Request, RequestHeader,
    ResponseHeader, SUPPORTED_VERSIONS, read_frame, read_response_header, write_request,
};

pub trait Stream: Read + Write + Send {}
impl<T: Read + Write + Send> Stream for T {}

pub struct Client {
    stream: Box<dyn Stream>,
    next_id: u32,
    buf: Vec<u8>,
}

#[derive(Debug)]
pub struct Response {
    pub header: ResponseHeader,
    pub body: Vec<u8>,
}

impl Response {
    pub fn ok<'a, M: Message<'a>>(&'a self) -> M {
        assert_eq!(
            self.header.error_code,
            ErrorCode::None,
            "request-level error"
        );
        M::decode(&self.body).expect("response body decodes")
    }
}

impl Client {
    pub fn tcp(addr: SocketAddr) -> Client {
        let s = TcpStream::connect(addr).expect("connect over TCP");
        s.set_nodelay(true).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        Client::new(Box::new(s))
    }

    pub fn uds(path: &Path) -> Client {
        let s = UnixStream::connect(path).expect("connect over UDS");
        s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        Client::new(Box::new(s))
    }

    fn new(stream: Box<dyn Stream>) -> Client {
        Client {
            stream,
            next_id: 1,
            buf: Vec::new(),
        }
    }

    pub fn connect(addr: SocketAddr) -> Client {
        let mut c = Client::tcp(addr);
        c.handshake();
        c
    }

    pub fn handshake(&mut self) -> Vec<(u16, Result<u16, ErrorCode>)> {
        let versions: Vec<ApiVersionRange> = SUPPORTED_VERSIONS.to_vec();
        let r = self.call(&HandshakeRequest { versions });
        let h: HandshakeResponse<'_> = r.ok();
        h.versions
            .iter()
            .map(|v| (v.api_key, v.version.map_err(|e| e.code())))
            .collect()
    }

    pub fn send<'a, R: Request<'a>>(&mut self, req: &R) -> u32 {
        self.send_raw(R::API_KEY as u16, 0, req)
    }

    pub fn send_raw<'a, M: Message<'a>>(&mut self, api_key: u16, version: u16, body: &M) -> u32 {
        let id = self.next_id;
        self.next_id += 1;
        let mut out = Vec::new();
        write_request(
            &mut out,
            &RequestHeader {
                api_key,
                api_version: version,
                correlation_id: id,
            },
            body,
        );
        self.stream.write_all(&out).expect("send request");
        id
    }

    pub fn write_bytes(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).expect("write");
    }

    pub fn try_recv(&mut self) -> Option<Response> {
        loop {
            if let Some((frame, n)) = read_frame(&self.buf, u32::MAX).unwrap() {
                let (header, body) = read_response_header(frame).expect("response header");
                let r = Response {
                    header,
                    body: body.to_vec(),
                };
                self.buf.drain(..n);
                return Some(r);
            }
            let mut chunk = [0u8; 64 << 10];
            match self.stream.read(&mut chunk) {
                Ok(0) => return None,
                Ok(n) => self.buf.extend_from_slice(&chunk[..n]),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => return None,
                Err(e) => panic!("receive response: {e}"),
            }
        }
    }

    pub fn recv(&mut self) -> Response {
        self.try_recv().expect("server closed the connection")
    }

    pub fn call<'a, R: Request<'a>>(&mut self, req: &R) -> Response {
        let id = self.send(req);
        let r = self.recv();
        assert_eq!(r.header.correlation_id, id);
        r
    }

    pub fn is_closed(&mut self) -> bool {
        self.try_recv().is_none()
    }
}

pub struct Raw<'b>(pub &'b [u8]);

impl<'a> Message<'a> for Raw<'_> {
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(self.0);
    }
    fn decode(_: &'a [u8]) -> Result<Self, varve_proto::error::DecodeError> {
        unimplemented!("encode only")
    }
}
