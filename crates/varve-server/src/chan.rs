use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender, TryRecvError};
use std::time::Duration;

use crate::logging::error;

#[derive(Debug)]
pub(crate) struct EventFd(OwnedFd);

impl EventFd {
    pub(crate) fn new() -> io::Result<Self> {
        // SAFETY: plain syscall with no pointers.
        let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `fd` is a fresh descriptor that nothing else owns.
        Ok(EventFd(unsafe { OwnedFd::from_raw_fd(fd) }))
    }

    pub(crate) fn notify(&self) {
        let one: u64 = 1;
        // SAFETY: writes 8 bytes from a live local to an eventfd we own.
        let n = unsafe {
            libc::write(
                self.0.as_raw_fd(),
                (&raw const one).cast(),
                size_of::<u64>(),
            )
        };
        if n < 0 {
            error!(
                "signalling an eventfd failed: {}",
                io::Error::last_os_error()
            );
        }
    }

    pub(crate) fn waiter(&self) -> io::Result<Waiter> {
        let fd = self.0.try_clone()?;
        Ok(Waiter(monoio::fs::File::from_std(std::fs::File::from(fd))?))
    }
}

pub(crate) struct Waiter(monoio::fs::File);

impl Waiter {
    pub(crate) async fn wait(&self) -> io::Result<()> {
        let (res, _) = self.0.read_at(vec![0u8; 8], 0).await;
        res.map(|_| ())
    }
}

#[derive(Debug)]
pub(crate) struct Outbox<T> {
    tx: Sender<T>,
    wake: Arc<EventFd>,
}

impl<T> Clone for Outbox<T> {
    fn clone(&self) -> Self {
        Outbox {
            tx: self.tx.clone(),
            wake: self.wake.clone(),
        }
    }
}

#[derive(Debug)]
pub(crate) struct Inbox<T> {
    rx: Receiver<T>,
    pub(crate) wake: Arc<EventFd>,
}

pub(crate) fn channel<T>() -> io::Result<(Outbox<T>, Inbox<T>)> {
    let (tx, rx) = std::sync::mpsc::channel();
    let wake = Arc::new(EventFd::new()?);
    Ok((
        Outbox {
            tx,
            wake: wake.clone(),
        },
        Inbox { rx, wake },
    ))
}

impl<T> Outbox<T> {
    pub(crate) fn send(&self, msg: T) -> Result<(), T> {
        self.tx.send(msg).map_err(|e| e.0)?;
        self.wake.notify();
        Ok(())
    }
}

impl<T> Inbox<T> {
    pub(crate) fn try_recv(&self) -> Option<T> {
        self.rx.try_recv().ok()
    }
}

#[derive(Debug)]
pub(crate) struct FanIn<T> {
    queues: Vec<Receiver<T>>,
    wake: Arc<EventFd>,
}

pub(crate) fn fan_in<T>(n: usize) -> io::Result<(Vec<Outbox<T>>, FanIn<T>)> {
    let wake = Arc::new(EventFd::new()?);
    let (outboxes, queues) = (0..n)
        .map(|_| {
            let (tx, rx) = std::sync::mpsc::channel();
            let outbox = Outbox {
                tx,
                wake: wake.clone(),
            };
            (outbox, rx)
        })
        .unzip();
    Ok((outboxes, FanIn { queues, wake }))
}

impl<T> FanIn<T> {
    pub(crate) fn wait(&self, timeout: Duration) {
        let fd = self.wake.0.as_raw_fd();
        let mut pfd = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        let ms = libc::c_int::try_from(timeout.as_millis()).unwrap_or(libc::c_int::MAX);
        // SAFETY: `pfd` is a valid pollfd array of length 1.
        let n = unsafe { libc::poll(&mut pfd, 1, ms) };
        if n > 0 {
            let mut count = 0u64;
            // SAFETY: reads 8 bytes into a live local from an eventfd that
            // poll reported readable, so the read doesn't block.
            unsafe { libc::read(fd, (&raw mut count).cast(), size_of::<u64>()) };
        }
    }

    pub(crate) fn drain(&self, mut f: impl FnMut(T)) -> bool {
        let mut alive = false;
        for q in &self.queues {
            loop {
                match q.try_recv() {
                    Ok(m) => f(m),
                    Err(TryRecvError::Empty) => {
                        alive = true;
                        break;
                    }
                    Err(TryRecvError::Disconnected) => break,
                }
            }
        }
        alive
    }
}
