//! Startup preflight (ADR 0001, ADR 0007): before any core starts, check
//! what `varved` needs from the kernel and the process limits, and turn
//! what would otherwise be a cryptic failure deep in startup into one
//! clear line.
//!
//! The decision, [`check`], is a pure function of gathered [`Facts`] and
//! the config. [`gather`] is the thin layer that reads them
//! from the running system.
//!
//! # Minimum kernel
//!
//! `varved` submits these io_uring opcodes, all through monoio 0.2.4 with
//! the `iouring` and `async-cancel` features (`sync` and `poll-io` off):
//!
//! | Opcode | Used for | Since |
//! |--------|----------|-------|
//! | `FSYNC` (with `DATASYNC`) | `sync_data`, directory `sync_all` | 5.1 |
//! | `TIMEOUT` | parking with a timer, kernels without `EXT_ARG` (< 5.11) | 5.4 |
//! | `ACCEPT` | TCP and Unix listeners | 5.5 |
//! | `ASYNC_CANCEL` | dropped futures (`async-cancel`) | 5.5 |
//! | `OPENAT`, `CLOSE` | opening and closing segment files | 5.6 |
//! | `STATX` | a segment's length (`File::metadata`) | 5.6 |
//! | `READ`, `WRITE` | segment I/O, the cores' eventfds | 5.6 |
//! | `SEND`, `RECV` | connections | 5.6 |
//!
//! Ring setup uses no setup flags. `IORING_REGISTER_PROBE`, which lists
//! the supported opcodes, is itself 5.6; `IORING_REGISTER_FILES`, which
//! registers the data-dir lock in each core's ring (ADR 0009's startup
//! interlock), is 5.1. So the code needs **5.6**, and
//! the probe checks those opcodes one by one. The enforced minimum is
//! **5.10**, the platform floor of ADR 0001 (the first LTS with mature
//! io_uring), which is above it: kernels from 5.6 to 5.9 might run but are
//! unsupported, and are refused.
//!
//! Before 5.12 the ring memory is charged to `RLIMIT_MEMLOCK` (from 5.12
//! on, to the memory cgroup).

use std::ffi::CStr;
use std::fmt;
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

use crate::config::Config;

pub(crate) const RING_ENTRIES: u32 = 1024;

const MIN_KERNEL: (u32, u32) = (5, 10);

/// From this kernel on, ring memory isn't charged to `RLIMIT_MEMLOCK`.
const MEMLOCK_FREE_KERNEL: (u32, u32) = (5, 12);

/// The opcodes `varved` submits (see the module docs), as numbered in
/// `include/uapi/linux/io_uring.h`.
const REQUIRED_OPCODES: [(u8, &str); 11] = [
    (3, "FSYNC"),
    (11, "TIMEOUT"),
    (13, "ACCEPT"),
    (14, "ASYNC_CANCEL"),
    (18, "OPENAT"),
    (19, "CLOSE"),
    (21, "STATX"),
    (22, "READ"),
    (23, "WRITE"),
    (26, "SEND"),
    (27, "RECV"),
];

/// Locked memory a ring of [`RING_ENTRIES`] is charged before 5.12: 64
/// bytes per SQE, 16 per CQE (twice as many CQEs), 4 per SQ index, plus
/// the ring headers, rounded up to pages.
const RING_MEMLOCK_BYTES: u64 = 26 * 4096;

const PROCESS_FDS: u64 = 16;

const CORE_FDS: u64 = 8;

const CONNECTION_FDS: u64 = 256;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Facts {
    pub kernel_release: String,
    /// `kernel.io_uring_disabled` (Linux 6.6+), if the sysctl exists.
    pub io_uring_disabled: Option<u32>,
    /// `kernel.io_uring_group`, unless unset (`-1`) or missing.
    pub io_uring_group: Option<u32>,
    pub groups: Vec<u32>,
    pub cap_sys_admin: bool,
    pub ring: RingProbe,
    pub memlock: Option<u64>,
    pub nofile: Option<u64>,
    pub data_dir_fs: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RingProbe {
    SetupFailed(i32),
    /// The ring was set up, but `IORING_REGISTER_PROBE` failed with this
    /// errno (kernels before 5.6).
    ProbeFailed(i32),
    Opcodes(Vec<u8>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal(String);

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Refusal {}

fn refuse<T>(msg: String) -> Result<T, Refusal> {
    Err(Refusal(msg))
}

fn kernel_version(release: &str) -> Option<(u32, u32)> {
    let mut parts = release.split('.');
    let number = |s: Option<&str>| -> Option<u32> {
        let s = s?;
        let end = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
        s[..end].parse().ok()
    };
    Some((number(parts.next())?, number(parts.next())?))
}

fn errno_text(errno: i32) -> String {
    io::Error::from_raw_os_error(errno).to_string()
}

/// Decides whether `varved` may start: the warnings to log, or why not.
/// Pure: everything it looks at is in `facts` and `config`.
pub fn check(facts: &Facts, config: &Config) -> Result<Vec<String>, Refusal> {
    let mut warnings = Vec::new();
    let release = &facts.kernel_release;
    let version = kernel_version(release);
    match version {
        Some(v) if v < MIN_KERNEL => {
            return refuse(format!(
                "Linux {release} is too old: varved needs Linux {}.{} or newer with io_uring; \
                 upgrade the kernel",
                MIN_KERNEL.0, MIN_KERNEL.1
            ));
        }
        Some(_) => {}
        None => warnings.push(format!(
            "can't parse the kernel release {release:?}; skipping the kernel version check \
             (varved needs Linux {}.{} or newer)",
            MIN_KERNEL.0, MIN_KERNEL.1
        )),
    }

    match facts.io_uring_disabled {
        Some(2) => {
            return refuse(
                "io_uring is disabled (kernel.io_uring_disabled = 2): set it to 0 with \
                 `sysctl -w kernel.io_uring_disabled=0` (or to 1 and run varved in \
                 kernel.io_uring_group), and persist it in /etc/sysctl.d"
                    .to_string(),
            );
        }
        Some(1) if !facts.cap_sys_admin => match facts.io_uring_group {
            Some(g) if facts.groups.contains(&g) => {}
            Some(g) => {
                return refuse(format!(
                    "io_uring is restricted to kernel.io_uring_group (gid {g}) \
                     (kernel.io_uring_disabled = 1), and varved isn't in it: add its user to \
                     group {g} (SupplementaryGroups= under systemd), or set \
                     kernel.io_uring_disabled to 0"
                ));
            }
            None => {
                return refuse(
                    "io_uring is restricted to CAP_SYS_ADMIN (kernel.io_uring_disabled = 1, \
                     no kernel.io_uring_group set): set kernel.io_uring_group to a group \
                     varved's user is in, or kernel.io_uring_disabled to 0"
                        .to_string(),
                );
            }
        },
        _ => {}
    }

    match &facts.ring {
        RingProbe::SetupFailed(errno) => {
            let err = errno_text(*errno);
            return refuse(match *errno {
                libc::ENOSYS => format!(
                    "io_uring_setup failed ({err}): the kernel is built without io_uring \
                     (CONFIG_IO_URING); use a kernel with it enabled"
                ),
                libc::EPERM | libc::EACCES => format!(
                    "io_uring_setup was denied ({err}): a seccomp profile (container runtimes \
                     block io_uring by default) or a security module forbids it; allow \
                     io_uring_setup, io_uring_enter and io_uring_register"
                ),
                libc::ENOMEM if version.is_some_and(|v| v < MEMLOCK_FREE_KERNEL) => format!(
                    "io_uring_setup failed ({err}): on Linux {release} (before 5.12) the ring is \
                     charged to RLIMIT_MEMLOCK, which is too low; raise it \
                     (LimitMEMLOCK=infinity under systemd, `ulimit -l unlimited` in a shell)"
                ),
                _ => format!(
                    "io_uring_setup failed ({err}) for a ring of {RING_ENTRIES} entries; \
                     varved can't run without io_uring"
                ),
            });
        }
        RingProbe::ProbeFailed(errno) => {
            return refuse(format!(
                "can't list the io_uring opcodes (IORING_REGISTER_PROBE: {}): the kernel is \
                 probably older than 5.6; varved needs Linux {}.{} or newer",
                errno_text(*errno),
                MIN_KERNEL.0,
                MIN_KERNEL.1
            ));
        }
        RingProbe::Opcodes(ops) => {
            let missing: Vec<&str> = REQUIRED_OPCODES
                .iter()
                .filter(|(op, _)| !ops.contains(op))
                .map(|&(_, name)| name)
                .collect();
            if !missing.is_empty() {
                return refuse(format!(
                    "io_uring on Linux {release} lacks opcodes varved needs: {}; use Linux \
                     {}.{} or newer",
                    missing.join(", "),
                    MIN_KERNEL.0,
                    MIN_KERNEL.1
                ));
            }
        }
    }

    let cores = u64::from(config.cores);
    if let (Some(v), Some(limit)) = (version, facts.memlock)
        && v < MEMLOCK_FREE_KERNEL
    {
        // One ring per core, plus the probe's, whose teardown is
        // asynchronous and may still be charged when the cores start.
        let need = (cores + 1) * RING_MEMLOCK_BYTES;
        if limit < need {
            warnings.push(format!(
                "RLIMIT_MEMLOCK is {limit} bytes, but on Linux {release} (before 5.12) the \
                 io_uring rings of {cores} cores are charged to it, about {need} bytes: cores \
                 may fail to start; raise it (LimitMEMLOCK=infinity under systemd, \
                 `ulimit -l unlimited` in a shell)"
            ));
        }
    }

    if let Some(limit) = facts.nofile {
        let segments = segment_files(config);
        let need = PROCESS_FDS + cores * CORE_FDS + segments + CONNECTION_FDS;
        if limit < need {
            warnings.push(format!(
                "RLIMIT_NOFILE is {limit}, but this config needs about {need} open files \
                 ({segments} for topic directories and segments, plus rings, listeners and \
                 {CONNECTION_FDS} connections): opening segments or accepting connections \
                 may fail; raise it (LimitNOFILE=65536 under systemd, `ulimit -n` in a shell)"
            ));
        }
    }

    if config.durability.is_durable()
        && let (Some(dir), Some(fs)) = (&config.data_dir, facts.data_dir_fs)
    {
        let dir = dir.display();
        match fs_name(fs) {
            Some(name @ ("tmpfs" | "ramfs")) => warnings.push(format!(
                "data_dir {dir} is on {name}: its data is gone at reboot, so the durable \
                 modes promise nothing; put it on ext4 or xfs, or use durability = \"memory\""
            )),
            Some(name) => warnings.push(format!(
                "data_dir {dir} is on {name}, a network or FUSE filesystem: these often lack \
                 O_DIRECT or don't honor fdatasync; put it on ext4 or xfs on local storage"
            )),
            None => {}
        }
    }

    Ok(warnings)
}

fn fs_name(magic: i64) -> Option<&'static str> {
    Some(match magic {
        0x0102_1994 => "tmpfs",
        0x8584_58f6 => "ramfs",
        0x6969 => "nfs",
        0x517b => "smb",
        0xff53_4d42 => "cifs",
        0xfe53_4d42 => "smb2",
        0x0102_1997 => "9p",
        0x6573_5546 => "fuse",
        _ => return None,
    })
}

fn segment_files(config: &Config) -> u64 {
    if !config.durability.is_durable() {
        return 0;
    }
    config
        .topics
        .iter()
        .map(|t| {
            let retained = t.retention_bytes.map_or(0, |b| b.div_ceil(t.segment_bytes));
            1 + retained + 2
        })
        .sum()
}

pub fn run(config: &Config) -> Result<Vec<String>, Refusal> {
    check(&gather(config), config)
}

/// Reads the [`Facts`] from the running system. Anything it can't read is
/// left out (`None`, or an empty list), never guessed.
pub fn gather(config: &Config) -> Facts {
    let sysctl = |name: &str| -> Option<i64> {
        std::fs::read_to_string(format!("/proc/sys/kernel/{name}"))
            .ok()?
            .trim()
            .parse()
            .ok()
    };
    Facts {
        kernel_release: kernel_release(),
        io_uring_disabled: sysctl("io_uring_disabled").and_then(|v| u32::try_from(v).ok()),
        io_uring_group: sysctl("io_uring_group").and_then(|v| u32::try_from(v).ok()),
        groups: groups(),
        cap_sys_admin: cap_sys_admin(),
        ring: probe_ring(),
        memlock: soft_limit(libc::RLIMIT_MEMLOCK as libc::c_int),
        nofile: soft_limit(libc::RLIMIT_NOFILE as libc::c_int),
        data_dir_fs: config
            .data_dir
            .as_deref()
            .filter(|_| config.durability.is_durable())
            .and_then(fs_magic),
    }
}

fn kernel_release() -> String {
    // SAFETY: `utsname` is plain old data; all zeros is a valid value.
    let mut uts: libc::utsname = unsafe { std::mem::zeroed() };
    // SAFETY: `uts` is a valid, writable `utsname`.
    if unsafe { libc::uname(&mut uts) } != 0 {
        return String::new();
    }
    // SAFETY: uname NUL-terminates `release`, which lives as long as `uts`.
    unsafe { CStr::from_ptr(uts.release.as_ptr()) }
        .to_string_lossy()
        .into_owned()
}

fn groups() -> Vec<u32> {
    // SAFETY: plain syscall without arguments.
    let mut groups = vec![unsafe { libc::getegid() }];
    // SAFETY: a zero size only asks for the count.
    let n = unsafe { libc::getgroups(0, std::ptr::null_mut()) };
    if n > 0 {
        let mut extra = vec![0 as libc::gid_t; n as usize];
        // SAFETY: `extra` holds `n` gids.
        let n = unsafe { libc::getgroups(n, extra.as_mut_ptr()) };
        if n > 0 {
            groups.extend_from_slice(&extra[..n as usize]);
        }
    }
    groups
}

fn cap_sys_admin() -> bool {
    const CAP_SYS_ADMIN: u32 = 21;
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            let hex = s.lines().find_map(|l| l.strip_prefix("CapEff:"))?.trim();
            u64::from_str_radix(hex, 16).ok()
        })
        .is_some_and(|caps| caps & (1 << CAP_SYS_ADMIN) != 0)
}

/// `resource` is an `RLIMIT_*` constant; their type differs between glibc
/// and musl, hence the `c_int`.
fn soft_limit(resource: libc::c_int) -> Option<u64> {
    let mut lim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `lim` is a valid, writable `rlimit`.
    if unsafe { libc::getrlimit(resource as _, &mut lim) } != 0
        || lim.rlim_cur == libc::RLIM_INFINITY
    {
        return None;
    }
    Some(lim.rlim_cur)
}

fn fs_magic(dir: &Path) -> Option<i64> {
    let existing = dir.ancestors().find(|p| p.exists())?;
    let mut path = existing.as_os_str().as_bytes().to_vec();
    path.push(0);
    // SAFETY: `statfs` is plain old data; all zeros is a valid value.
    let mut st: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: `path` is NUL-terminated and `st` is a valid, writable
    // `statfs`.
    if unsafe { libc::statfs(path.as_ptr().cast(), &mut st) } != 0 {
        return None;
    }
    #[allow(clippy::unnecessary_cast)] // `f_type`'s type differs by target.
    Some(st.f_type as i64)
}

fn probe_ring() -> RingProbe {
    const IORING_REGISTER_PROBE: libc::c_long = 8;
    const IO_URING_OP_SUPPORTED: u16 = 1;
    /// Opcodes the probe asks about; the kernel caps it at its own count.
    const PROBE_OPS: usize = 256;

    // `struct io_uring_params` is 120 bytes; the kernel fills it in.
    let mut params = [0u8; 120];
    let _setup = crate::interlock::ring_setup();
    // SAFETY: io_uring_setup reads and writes `params`, a live buffer of
    // the size the kernel expects.
    let fd = unsafe { libc::syscall(libc::SYS_io_uring_setup, RING_ENTRIES, params.as_mut_ptr()) };
    if fd < 0 {
        return RingProbe::SetupFailed(io::Error::last_os_error().raw_os_error().unwrap_or(0));
    }
    // `struct io_uring_probe`: a 16-byte header (`last_op`, `ops_len`,
    // reserved), then 8 bytes per op (`op`, reserved, `u16 flags`,
    // reserved).
    let mut probe = vec![0u8; 16 + 8 * PROBE_OPS];
    // SAFETY: the kernel writes at most `PROBE_OPS` entries into `probe`,
    // which is sized for them; `fd` is the ring just set up.
    let rc = unsafe {
        libc::syscall(
            libc::SYS_io_uring_register,
            fd,
            IORING_REGISTER_PROBE,
            probe.as_mut_ptr(),
            PROBE_OPS as libc::c_uint,
        )
    };
    let result = if rc < 0 {
        RingProbe::ProbeFailed(io::Error::last_os_error().raw_os_error().unwrap_or(0))
    } else {
        let ops_len = usize::from(probe[1]).min(PROBE_OPS);
        RingProbe::Opcodes(
            probe[16..16 + 8 * ops_len]
                .as_chunks::<8>()
                .0
                .iter()
                .filter(|op| u16::from_ne_bytes([op[2], op[3]]) & IO_URING_OP_SUPPORTED != 0)
                .map(|op| op[0])
                .collect(),
        )
    };
    // SAFETY: closes the descriptor io_uring_setup returned.
    unsafe { libc::close(fd as i32) };
    result
}
