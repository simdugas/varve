use std::io;
use std::time::Duration;

use crate::logging::{error, info};
use crate::server::Server;

fn signal_set() -> libc::sigset_t {
    // SAFETY: `sigset_t` is plain data, initialized by `sigemptyset`.
    let mut set: libc::sigset_t = unsafe { std::mem::zeroed() };
    // SAFETY: `set` is a valid, live sigset_t.
    unsafe {
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGTERM);
        libc::sigaddset(&mut set, libc::SIGINT);
    }
    set
}

pub(crate) fn block_signals() -> io::Result<()> {
    let set = signal_set();
    // SAFETY: `set` is a valid sigset_t; the old mask isn't wanted.
    let rc = unsafe { libc::pthread_sigmask(libc::SIG_BLOCK, &set, std::ptr::null_mut()) };
    if rc != 0 {
        return Err(io::Error::from_raw_os_error(rc));
    }
    Ok(())
}

fn wait_signal() -> i32 {
    let set = signal_set();
    let mut sig = 0;
    // SAFETY: `set` and `sig` are valid for the call.
    unsafe { libc::sigwait(&set, &mut sig) };
    sig
}

pub(crate) fn run_until_signalled(server: Server, timeout: Duration) {
    let handle = server.shutdown_handle();
    let spawned = std::thread::Builder::new()
        .name("bus-signals".into())
        .spawn(move || {
            let sig = wait_signal();
            info!("received signal {sig}: shutting down (signal again to exit now)");
            handle.begin();
            std::thread::spawn(move || {
                std::thread::sleep(timeout);
                error!("shutdown took longer than {timeout:?}: exiting now");
                std::process::exit(1);
            });
            let sig = wait_signal();
            error!("received signal {sig} again: exiting now");
            std::process::exit(1);
        });
    if let Err(e) = spawned {
        error!("spawning the signal thread: {e}");
        std::process::exit(1);
    }
    server.wait();
    info!("stopped");
}
