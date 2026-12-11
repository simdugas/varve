use std::io;
use std::os::fd::IntoRawFd;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};

use monoio::io::AsyncReadRent;

use crate::util::Failure;

static FIRED: AtomicBool = AtomicBool::new(false);
static WAKE_FD: AtomicI32 = AtomicI32::new(-1);

extern "C" fn on_sigint(_: libc::c_int) {
    if FIRED.swap(true, Ordering::SeqCst) {
        // SAFETY: `_exit` is async-signal-safe.
        unsafe { libc::_exit(130) };
    }
    // SAFETY: `__errno_location` returns this thread's errno, which the
    // handler restores so the interrupted code never sees a changed value.
    let errno = unsafe { *libc::__errno_location() };
    let fd = WAKE_FD.load(Ordering::SeqCst);
    if fd >= 0 {
        let b = 1u8;
        // SAFETY: `write` is async-signal-safe, the fd is a non-blocking
        // socket that stays open for the life of the process, and `b`
        // outlives the call.
        unsafe { libc::write(fd, (&raw const b).cast(), 1) };
    }
    // SAFETY: as above.
    unsafe { *libc::__errno_location() = errno };
}

pub(crate) struct Interrupt {
    reader: monoio::net::UnixStream,
}

impl Interrupt {
    pub(crate) fn install() -> Result<Interrupt, Failure> {
        Interrupt::try_install()
            .map_err(|e| Failure::op(format!("installing the Ctrl-C handler: {e}")))
    }

    fn try_install() -> io::Result<Interrupt> {
        let (reader, writer) = std::os::unix::net::UnixStream::pair()?;
        writer.set_nonblocking(true)?;
        WAKE_FD.store(writer.into_raw_fd(), Ordering::SeqCst);
        // SAFETY: an all-zero `sigaction` is valid (empty mask, no flags),
        // and the handler only calls async-signal-safe functions.
        unsafe {
            let mut sa: libc::sigaction = std::mem::zeroed();
            sa.sa_sigaction = on_sigint as extern "C" fn(libc::c_int) as libc::sighandler_t;
            sa.sa_flags = libc::SA_RESTART;
            if libc::sigaction(libc::SIGINT, &sa, std::ptr::null_mut()) != 0 {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(Interrupt {
            reader: monoio::net::UnixStream::from_std(reader)?,
        })
    }

    pub(crate) fn fired(&self) -> bool {
        FIRED.load(Ordering::SeqCst)
    }

    pub(crate) async fn wait(&mut self) {
        while !self.fired() {
            let (r, _) = self.reader.read(vec![0u8; 1]).await;
            if r.is_err() {
                monoio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }
    }
}
