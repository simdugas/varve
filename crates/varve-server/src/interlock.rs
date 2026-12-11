//! The data-dir lock and its startup interlock (ADR 0001, ADR 0009).
//!
//! A killed server's io_uring writes can complete after the process is
//! reaped, so the lock on `<data_dir>/varved.lock` must outlive the rings,
//! not the process: every core registers the locked descriptor in its own
//! ring (`IORING_REGISTER_FILES`). The kernel drops a ring's registered
//! files only in `io_ring_ctx_free`, after the ring's last request, so the
//! lock comes free only once no write of the previous server can still
//! land. Startup waits a bounded time for it ([`LOCK_WAIT`]).
//!
//! **Finding a core's own ring.** monoio exposes no ring descriptor
//! (`IoUringDriver` implements `AsRawFd`, but `Runtime` keeps its driver
//! private), so [`build_runtime`] builds the runtime while holding
//! [`ring_setup`], a process-wide lock that every ring `varve-server`
//! sets up is created under (the cores' and the preflight probe's), and
//! takes the one io_uring descriptor that appeared in `/proc/self/fd`
//! meanwhile. In `varved` nothing else sets up rings, so that is the
//! core's ring by construction. A process embedding the server may set up
//! rings of its own concurrently (the tests' clients), so rings are told
//! apart by open file, not by number: the scan holds a duplicate of every
//! ring open before the build and compares with `kcmp(KCMP_FILE)`, so a
//! ring that closed meanwhile and whose number the core's ring reused
//! isn't taken for an old one. If more than one new ring appeared, the
//! build is retried. Without `kcmp` (a kernel built without it), rings
//! are told apart by number, which a reused number can fool.

use std::collections::BTreeSet;
use std::fs::File;
use std::io;
use std::os::fd::{AsRawFd, BorrowedFd, OwnedFd, RawFd};
use std::path::Path;
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use crate::logging::{info, warning};

pub(crate) const LOCK_WAIT: Duration = Duration::from_secs(10);

const LOCK_POLL: Duration = Duration::from_millis(5);

const BUILD_TRIES: u32 = 20;

const BUILD_RETRY: Duration = Duration::from_millis(1);

static RING_SETUP: Mutex<()> = Mutex::new(());

pub(crate) fn ring_setup() -> MutexGuard<'static, ()> {
    RING_SETUP.lock().unwrap_or_else(|e| e.into_inner())
}

pub(crate) fn lock_data_dir(dir: &Path, wait: Duration) -> Result<File, String> {
    let path = dir.join("varved.lock");
    let file = std::fs::create_dir_all(dir)
        .and_then(|()| {
            File::options()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&path)
        })
        .map_err(|e| format!("opening {}: {e}", path.display()))?;
    let began = Instant::now();
    let mut waiting = false;
    loop {
        // SAFETY: plain syscall on a descriptor `file` owns.
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
            if waiting {
                info!(
                    "got the lock on data_dir {} after {:?}",
                    dir.display(),
                    began.elapsed()
                );
            }
            return Ok(file);
        }
        let e = io::Error::last_os_error();
        if e.kind() != io::ErrorKind::WouldBlock {
            return Err(format!("locking {}: {e}", path.display()));
        }
        if began.elapsed() >= wait {
            return Err(format!(
                "data_dir {} is in use: another varved process holds {} (waited {wait:?}; \
                 a varved that just died holds it until its last writes complete)",
                dir.display(),
                path.display()
            ));
        }
        if !waiting {
            waiting = true;
            warning!(
                "waiting up to {wait:?} for the lock on data_dir {}: another varved runs, \
                 or the writes of one that just exited are still landing",
                dir.display()
            );
        }
        std::thread::sleep(LOCK_POLL.min(wait.saturating_sub(began.elapsed())));
    }
}

fn io_uring_fds() -> io::Result<BTreeSet<RawFd>> {
    let mut fds = BTreeSet::new();
    for e in std::fs::read_dir("/proc/self/fd")? {
        let e = e?;
        // Entries can vanish while we read (including `read_dir`'s own).
        let Ok(target) = std::fs::read_link(e.path()) else {
            continue;
        };
        if target.as_os_str() == "anon_inode:[io_uring]"
            && let Some(fd) = e.file_name().to_str().and_then(|n| n.parse().ok())
        {
            fds.insert(fd);
        }
    }
    Ok(fds)
}

fn same_file(a: RawFd, b: RawFd) -> Option<bool> {
    const KCMP_FILE: libc::c_int = 0;
    let pid = std::process::id() as libc::pid_t;
    // SAFETY: plain syscall comparing two descriptors; reads nothing of ours.
    let rc = unsafe { libc::syscall(libc::SYS_kcmp, pid, pid, KCMP_FILE, a, b) };
    (rc >= 0).then_some(rc == 0)
}

struct Before {
    rings: Vec<(RawFd, OwnedFd)>,
}

impl Before {
    fn scan() -> io::Result<Before> {
        let mut rings = Vec::new();
        for fd in io_uring_fds()? {
            // SAFETY: borrows `fd` only for the dup; if it closed
            // meanwhile, the dup fails (or copies whatever reused the
            // number, which is then one more file to compare against).
            let b = unsafe { BorrowedFd::borrow_raw(fd) };
            if let Ok(d) = b.try_clone_to_owned() {
                rings.push((fd, d));
            }
        }
        Ok(Before { rings })
    }

    fn new_rings(&self) -> io::Result<Vec<RawFd>> {
        let ours: BTreeSet<RawFd> = self.rings.iter().map(|(_, d)| d.as_raw_fd()).collect();
        let mut new = Vec::new();
        for fd in io_uring_fds()? {
            if ours.contains(&fd) {
                continue;
            }
            let old = self
                .rings
                .iter()
                .any(|(n, d)| match same_file(fd, d.as_raw_fd()) {
                    Some(same) => same,
                    None => *n == fd,
                });
            if !old {
                new.push(fd);
            }
        }
        Ok(new)
    }
}

pub(crate) fn build_locked_runtime<R>(
    lock: &File,
    build: impl FnMut() -> io::Result<R>,
) -> io::Result<R> {
    let (runtime, ring) = build_runtime(build)?;
    register(ring, lock)?;
    Ok(runtime)
}

fn build_runtime<R>(mut build: impl FnMut() -> io::Result<R>) -> io::Result<(R, RawFd)> {
    for _ in 0..BUILD_TRIES {
        let guard = ring_setup();
        let before = Before::scan()?;
        let runtime = build()?;
        let new = before.new_rings()?;
        drop(guard);
        drop(before);
        if let [fd] = new[..] {
            return Ok((runtime, fd));
        }
        drop(runtime);
        std::thread::sleep(BUILD_RETRY);
    }
    Err(io::Error::other(
        "couldn't tell this core's io_uring from rings set up elsewhere in the process",
    ))
}

fn register(ring: RawFd, lock: &File) -> io::Result<()> {
    const IORING_REGISTER_FILES: libc::c_long = 2;
    let fds = [lock.as_raw_fd()];
    // SAFETY: `fds` is a live array of one descriptor for the call; the
    // kernel only reads it.
    let rc = unsafe {
        libc::syscall(
            libc::SYS_io_uring_register,
            ring,
            IORING_REGISTER_FILES,
            fds.as_ptr(),
            1 as libc::c_uint,
        )
    };
    if rc < 0 {
        let e = io::Error::last_os_error();
        return Err(io::Error::new(
            e.kind(),
            format!("registering the data-dir lock in its io_uring (IORING_REGISTER_FILES): {e}"),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::fd::{FromRawFd, IntoRawFd};

    fn ring() -> OwnedFd {
        // SAFETY: `params` is a zeroed `io_uring_params` (120 bytes) the
        // kernel fills in; the returned descriptor is ours.
        unsafe {
            let mut params = [0u8; 120];
            let fd = libc::syscall(libc::SYS_io_uring_setup, 4, params.as_mut_ptr());
            assert!(fd >= 0, "io_uring_setup: {}", io::Error::last_os_error());
            OwnedFd::from_raw_fd(fd as RawFd)
        }
    }

    #[test]
    fn a_ring_reusing_a_closed_rings_number_counts_as_new() {
        let old = ring().into_raw_fd();
        let kept = ring();
        let before = Before::scan().unwrap();
        let fresh = ring();
        // SAFETY: `old` is ours; `dup2` closes it and reuses its number.
        assert_eq!(unsafe { libc::dup2(fresh.as_raw_fd(), old) }, old);
        drop(fresh);
        // SAFETY: `old` now holds the new ring, and nothing else owns it.
        let new = unsafe { OwnedFd::from_raw_fd(old) };
        let found = before.new_rings().unwrap();
        assert!(found.contains(&new.as_raw_fd()), "{found:?}");
        assert!(!found.contains(&kept.as_raw_fd()), "{found:?}");
    }
}
