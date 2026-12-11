mod support;

use std::cell::Cell;
use std::fs::File;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::time::{Duration, Instant};

use monoio::buf::IoBuf;
use support::Rng;
use support::varved::Varved;
use varve_client::{Client, ClientConfig, Compression, ProducerConfig};
use varve_proto::batch::Batch;
use varve_server::storage::AlignedBuf;

const BLOCK: usize = 4096;
const IORING_REGISTER_FILES: libc::c_uint = 2;

const SUBMITTED: u8 = 1;
const DONE: u8 = 2;

fn root() -> PathBuf {
    let dir = std::env::var_os("RR_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("restart-race"));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn env_or(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_string())
}

fn env_list(name: &str, default: &str) -> Vec<usize> {
    env_or(name, default)
        .split(',')
        .map(|s| s.trim().parse().expect("a number"))
        .collect()
}

fn tag(i: usize) -> u8 {
    (i % 251) as u8 + 1
}

fn map_state(path: &Path, len: usize) -> &'static [AtomicU8] {
    let f = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .unwrap();
    f.set_len(len as u64).unwrap();
    // SAFETY: a fresh shared mapping of an open file of `len` bytes; the
    // kernel picks the address. Never unmapped, so the slice stays valid.
    unsafe {
        let p = libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            f.as_raw_fd(),
            0,
        );
        assert_ne!(p, libc::MAP_FAILED, "mmap");
        std::slice::from_raw_parts(p as *const AtomicU8, len)
    }
}

#[test]
#[ignore = "run by late_writes"]
fn writer_child() {
    if std::env::var("RR_ROLE").as_deref() != Ok("writer") {
        return;
    }
    let path = PathBuf::from(std::env::var("RR_FILE").unwrap());
    let state = PathBuf::from(std::env::var("RR_STATE").unwrap());
    let size: usize = env_or("RR_SIZE", "65536").parse().unwrap();
    let qd: usize = env_or("RR_QD", "1").parse().unwrap();
    let sync = env_or("RR_SYNC", "0") == "1";
    let wrap = env_or("RR_WRAP", "0") == "1";
    let len: usize = env_or("RR_LEN", "0").parse().unwrap();
    let slots = len / size;
    let state = map_state(&state, slots);

    let mut rt = monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
        .with_entries(1024)
        .enable_timer()
        .build()
        .expect("io_uring runtime");
    if let Ok(lock) = std::env::var("RR_LOCKFILE") {
        hold_lock(Path::new(&lock), env_or("RR_LOCK", "none") == "ring");
    }
    rt.block_on(async move {
        let file = monoio::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_DIRECT)
            .open(&path)
            .await
            .unwrap();
        let file = Rc::new(file);
        let next = Rc::new(Cell::new(0usize));
        let mut tasks = Vec::new();
        for _ in 0..qd {
            let (file, next) = (file.clone(), next.clone());
            tasks.push(monoio::spawn(async move {
                loop {
                    let mut i = next.get();
                    if i >= slots {
                        if !wrap {
                            break;
                        }
                        i = 0;
                    }
                    next.set(i + 1);
                    let mut buf = AlignedBuf::zeroed(size, BLOCK);
                    buf.as_mut_slice().fill(tag(i));
                    state[i].store(SUBMITTED, Ordering::SeqCst);
                    let (res, _) = file
                        .write_all_at(buf.slice(0..size), (i * size) as u64)
                        .await;
                    res.unwrap();
                    if sync {
                        file.sync_data().await.unwrap();
                    }
                    state[i].store(DONE, Ordering::SeqCst);
                }
            }));
        }
        for t in tasks {
            t.await;
        }
    });
}

fn hold_lock(path: &Path, ring: bool) {
    let f = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .unwrap();
    // SAFETY: the fd is open; plain syscall.
    assert_eq!(unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX) }, 0);
    if ring {
        let ring_fd = io_uring_fd().expect("this process has an io_uring");
        let fds = [f.as_raw_fd()];
        // SAFETY: `fds` is a valid array of one open fd for the call; the
        // ring fd is open (the runtime lives on this thread).
        let rc = unsafe {
            libc::syscall(
                libc::SYS_io_uring_register,
                ring_fd,
                IORING_REGISTER_FILES,
                fds.as_ptr(),
                1,
            )
        };
        assert_eq!(
            rc,
            0,
            "IORING_REGISTER_FILES: {}",
            std::io::Error::last_os_error()
        );
    }
    std::mem::forget(f);
}

fn io_uring_fd() -> Option<i32> {
    std::fs::read_dir("/proc/self/fd").ok()?.find_map(|e| {
        let e = e.ok()?;
        let target = std::fs::read_link(e.path()).ok()?;
        (target.to_str()? == "anon_inode:[io_uring]")
            .then(|| e.file_name().to_str()?.parse().ok())
            .flatten()
    })
}

fn wait_lock(path: &Path) -> File {
    let f = File::options().read(true).write(true).open(path).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    // SAFETY: the fd is open; plain syscall.
    while unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        assert!(
            Instant::now() < deadline,
            "lock still held 10 s after the reap"
        );
        std::hint::spin_loop();
    }
    f
}

struct Writer<'a> {
    file: &'a Path,
    state: &'a Path,
    len: usize,
    size: usize,
    qd: usize,
    sync: bool,
    wrap: bool,
    lock: &'a str,
}

fn spawn_writer(w: Writer<'_>) -> Child {
    let Writer {
        file,
        state,
        len,
        size,
        qd,
        sync,
        wrap,
        lock,
    } = w;
    let mut cmd = Command::new(std::env::current_exe().unwrap());
    if lock != "none" {
        cmd.env("RR_LOCKFILE", file.with_extension("lock"));
    }
    cmd.args(["--ignored", "--exact", "writer_child", "--nocapture"])
        .env("RR_ROLE", "writer")
        .env("RR_FILE", file)
        .env("RR_STATE", state)
        .env("RR_LEN", len.to_string())
        .env("RR_SIZE", size.to_string())
        .env("RR_QD", qd.to_string())
        .env("RR_SYNC", if sync { "1" } else { "0" })
        .env("RR_WRAP", if wrap { "1" } else { "0" })
        .env("RR_LOCK", lock)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .spawn()
        .expect("spawning the writer child")
}

struct Noise(Child);

impl Noise {
    fn start() -> Option<Noise> {
        if env_or("RR_NOISE", "0") != "1" {
            return None;
        }
        let dir = root();
        let file = dir.join("noise.dat");
        let f = File::create(&file).unwrap();
        fallocate(&f, 256 << 20);
        Some(Noise(spawn_writer(Writer {
            file: &file,
            state: &dir.join("noise.state"),
            len: 256 << 20,
            size: 1 << 20,
            qd: 64,
            sync: false,
            wrap: true,
            lock: "none",
        })))
    }
}

impl Drop for Noise {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn fallocate(f: &File, len: u64) {
    // SAFETY: the fd is open; `fallocate` only reads its arguments.
    let rc = unsafe { libc::fallocate(f.as_raw_fd(), 0, 0, len as libc::off_t) };
    assert_eq!(rc, 0, "fallocate: {}", std::io::Error::last_os_error());
}

fn open_direct(path: &Path) -> File {
    File::options()
        .read(true)
        .custom_flags(libc::O_DIRECT)
        .open(path)
        .unwrap()
}

fn landed(f: &File, buf: &mut AlignedBuf, i: usize, size: usize) -> usize {
    let n = f
        .read_at(buf.as_mut_slice(), (i * size) as u64)
        .unwrap_or(0);
    buf.as_slice()[..n]
        .chunks(BLOCK)
        .filter(|b| b.iter().all(|&x| x == tag(i)))
        .count()
}

#[derive(Default)]
struct Tally {
    trials: usize,
    reap_us: Vec<u64>,
    inflight: usize,
    pending_blocks: usize,
    late_blocks: usize,
    late_trials: usize,
    max_late_us: u64,
    max_seen_us: u64,
    first_look_us: Vec<u64>,
    lock_us: Vec<u64>,
}

fn pct(v: &mut [u64], p: usize) -> u64 {
    if v.is_empty() {
        return 0;
    }
    v.sort_unstable();
    v[(v.len() - 1) * p / 100]
}

#[test]
#[ignore = "restart race experiment, run by hand"]
fn late_writes() {
    let sizes = env_list("RR_SIZES", "4096,65536,1048576");
    let qds = env_list("RR_QDS", "1,16,128");
    let preallocs = env_list("RR_PREALLOC", "1,0");
    let sync = env_or("RR_SYNC", "0") == "1";
    let trials: usize = env_or("RR_TRIALS", "20").parse().unwrap();
    let max_done: usize = env_or("RR_MAX_DONE", "1000000").parse().unwrap();
    let watch = Duration::from_millis(env_or("RR_WATCH_MS", "300").parse().unwrap());
    let mut rng = Rng::new(env_or("RR_SEED", "1").parse().unwrap());
    let _noise = Noise::start();
    let dir = root();
    println!(
        "lock   size     qd  prealloc  trials  reap p50/max us  first look p50 us  in flight  not visible at first look  landed after  trials w/ late  late: missing at/seen at us (max)  lock p50/max us"
    );
    let locks = env_or("RR_LOCK", "none");
    for lock in locks.split(',') {
        for &prealloc in &preallocs {
            for &size in &sizes {
                for &qd in &qds {
                    let len = (64usize << 20).max(size * qd * 4);
                    let slots = len / size;
                    let mut t = Tally::default();
                    for trial in 0..trials {
                        let file = dir.join("late.dat");
                        let state = dir.join(format!("late-{trial}.state"));
                        let _ = std::fs::remove_file(&file);
                        let _ = std::fs::remove_file(&state);
                        let f = File::create(&file).unwrap();
                        if prealloc == 1 {
                            fallocate(&f, len as u64);
                        }
                        drop(f);
                        let slots_state = map_state(&state, slots);
                        let mut child = spawn_writer(Writer {
                            file: &file,
                            state: &state,
                            len,
                            size,
                            qd,
                            sync,
                            wrap: false,
                            lock,
                        });
                        let target = qd + rng.below(max_done.min(slots / 2).max(1) as u64) as usize;
                        let deadline = Instant::now() + Duration::from_secs(20);
                        loop {
                            let done = slots_state
                                .iter()
                                .filter(|s| s.load(Ordering::Relaxed) == DONE)
                                .count();
                            if done >= target.min(slots - qd) || Instant::now() > deadline {
                                break;
                            }
                            std::hint::spin_loop();
                        }
                        let pid = child.id() as libc::pid_t;
                        let t0 = Instant::now();
                        // SAFETY: plain syscall; `pid` is our unreaped child.
                        unsafe { libc::kill(pid, libc::SIGKILL) };
                        child.wait().unwrap();
                        let reaped = Instant::now();
                        t.reap_us.push((reaped - t0).as_micros() as u64);
                        t.trials += 1;
                        let _locked = (lock != "none").then(|| {
                            let f = wait_lock(&file.with_extension("lock"));
                            t.lock_us.push(reaped.elapsed().as_micros() as u64);
                            f
                        });

                        let inflight: Vec<usize> = (0..slots)
                            .filter(|&i| slots_state[i].load(Ordering::SeqCst) == SUBMITTED)
                            .collect();
                        t.inflight += inflight.len();
                        let f = open_direct(&file);
                        let mut buf = AlignedBuf::zeroed(size, BLOCK);
                        let blocks = size / BLOCK;
                        let mut seen = Vec::with_capacity(inflight.len());
                        let mut missing_at = Vec::with_capacity(inflight.len());
                        for &i in &inflight {
                            missing_at.push(reaped.elapsed().as_micros() as u64);
                            seen.push(landed(&f, &mut buf, i, size));
                        }
                        t.first_look_us.push(reaped.elapsed().as_micros() as u64);
                        let pending: usize = seen.iter().map(|&n| blocks - n).sum();
                        t.pending_blocks += pending;
                        let mut late = 0;
                        let watch_until = Instant::now() + watch;
                        while pending > late && Instant::now() < watch_until {
                            for (k, &i) in inflight.iter().enumerate() {
                                if seen[k] == blocks {
                                    continue;
                                }
                                let start = reaped.elapsed().as_micros() as u64;
                                let n = landed(&f, &mut buf, i, size);
                                if n > seen[k] {
                                    late += n - seen[k];
                                    seen[k] = n;
                                    t.max_late_us = t.max_late_us.max(missing_at[k]);
                                    t.max_seen_us =
                                        t.max_seen_us.max(reaped.elapsed().as_micros() as u64);
                                }
                                if n < blocks {
                                    missing_at[k] = start;
                                }
                            }
                        }
                        if late > 0 {
                            t.late_trials += 1;
                        }
                        t.late_blocks += late;
                        for i in (0..slots)
                            .filter(|&i| slots_state[i].load(Ordering::SeqCst) == DONE)
                            .take(4)
                        {
                            assert_eq!(
                                landed(&f, &mut buf, i, size),
                                blocks,
                                "completed write {i}"
                            );
                        }
                        let _ = std::fs::remove_file(&state);
                    }
                    let _ = std::fs::remove_file(dir.join("late.dat"));
                    let _ = std::fs::remove_file(dir.join("late.lock"));
                    let reap50 = pct(&mut t.reap_us, 50);
                    let reapmax = pct(&mut t.reap_us, 100);
                    let lock50 = pct(&mut t.lock_us, 50);
                    let lockmax = pct(&mut t.lock_us, 100);
                    println!(
                        "{lock:<6} {size:<8} {qd:<3} {prealloc:<9} {:<7} {:>6}/{:<8} {:<18} {:<10} {:<26} {:<13} {:<15} {:>8}/{:<24} {lock50}/{lockmax}",
                        t.trials,
                        reap50,
                        reapmax,
                        pct(&mut t.first_look_us, 50),
                        t.inflight,
                        t.pending_blocks,
                        t.late_blocks,
                        t.late_trials,
                        t.max_late_us,
                        t.max_seen_us
                    );
                }
            }
        }
    }
}

const DATA_TOPICS: [&str; 4] = ["t0", "t1", "t2", "t3"];

fn varved_config(data: &Path, sock: &Path, mode: &str, segment: &str) -> String {
    let mut text = format!(
        r#"
        data_dir = "{}"
        durability = "{mode}"
        cores = 2
        log_level = "info"
        max_batch_bytes = "1MiB"
        memory_pool_bytes = "64MiB"
        memory_mode_max_bytes = "64MiB"
        [group_commit]
        interval = "1ms"
        [listen]
        tcp_base_port = 0
        uds_dir = "{}"
        "#,
        data.display(),
        sock.display()
    );
    for (i, t) in DATA_TOPICS.iter().enumerate() {
        text += &format!(
            "[[topic]]\nname = \"{t}\"\ncore = {}\nsegment_bytes = \"{segment}\"\nretention_bytes = \"256MiB\"\n",
            i % 2
        );
    }
    text
}

fn snapshot(data: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut out = Vec::new();
    for t in DATA_TOPICS {
        let Ok(entries) = std::fs::read_dir(data.join("topics").join(t)) else {
            continue;
        };
        let last = entries
            .filter_map(|e| {
                let p = e.ok()?.path();
                let base: u64 = p
                    .file_name()?
                    .to_str()?
                    .strip_suffix(".log")?
                    .parse()
                    .ok()?;
                Some((base, p))
            })
            .max();
        let Some((_, p)) = last else {
            continue;
        };
        let f = open_direct(&p);
        let len = f.metadata().unwrap().len() as usize;
        let mut buf = AlignedBuf::zeroed(len.next_multiple_of(BLOCK).max(BLOCK), BLOCK);
        let mut at = 0;
        while at < len {
            let n = f.read_at(&mut buf.as_mut_slice()[at..], at as u64).unwrap();
            if n == 0 {
                break;
            }
            at += n;
        }
        out.push((p, buf.as_slice()[..len].to_vec()));
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

fn data_end(bytes: &[u8]) -> usize {
    bytes
        .chunks(BLOCK)
        .position(|b| b.iter().all(|&x| x == 0))
        .map_or(bytes.len(), |i| i * BLOCK)
}

fn log_ends(addr: &Path) -> Vec<u64> {
    let addr = addr.to_path_buf();
    support::e2e::run(async move {
        let client = Client::connect(ClientConfig::new(addr)).await.unwrap();
        client
            .list_offsets("rr", &DATA_TOPICS)
            .await
            .into_iter()
            .map(|o| o.unwrap().end)
            .collect()
    })
}

fn load(sock: PathBuf, stop: Arc<AtomicBool>, seed: u64) {
    support::e2e::run(async move {
        let Ok(client) = Client::connect(ClientConfig::new(sock)).await else {
            return;
        };
        let producer = client.producer(ProducerConfig {
            linger: Duration::from_micros(200),
            max_batch_bytes: 512 << 10,
            max_request_bytes: 4 << 20,
            max_buffered_bytes: 32 << 20,
            compression: Compression::None,
        });
        let mut tasks = Vec::new();
        for (k, topic) in DATA_TOPICS.iter().enumerate() {
            let (producer, stop) = (producer.clone(), stop.clone());
            tasks.push(monoio::spawn(async move {
                let mut rng = Rng::new(seed ^ (k as u64 + 1));
                let mut n = 0u64;
                let mut pending = std::collections::VecDeque::new();
                while !stop.load(Ordering::Relaxed) {
                    let mut value = vec![0u8; 512 + rng.below(8192) as usize];
                    value.fill(b'a' + (n % 26) as u8);
                    n += 1;
                    match producer.send(topic, None, Some(&value)).await {
                        Ok(d) => pending.push_back(d),
                        Err(_) => return,
                    }
                    if pending.len() > 4096
                        && let Some(d) = pending.pop_front()
                        && d.await.is_err()
                    {
                        return;
                    }
                }
            }));
        }
        for t in tasks {
            t.await;
        }
    });
}

#[test]
#[ignore = "restart race experiment, run by hand"]
fn varved_restart_loop() {
    let rounds: usize = env_or("RR_ROUNDS", "30").parse().unwrap();
    let mode = env_or("RR_MODE", "group_commit");
    let segment = env_or("RR_SEGMENT", "64MiB");
    let watch = Duration::from_millis(env_or("RR_WATCH_MS", "300").parse().unwrap());
    let mut rng = Rng::new(env_or("RR_SEED", "1").parse().unwrap());
    let _noise = Noise::start();
    let work = root().join("varved");
    let _ = std::fs::remove_dir_all(&work);
    let data = work.join("data");
    std::fs::create_dir_all(&work).unwrap();
    let config = varved_config(&data, &Varved::sock_dir(&work), &mode, &segment);

    let mut server = Varved::start_with(&work, &config);
    let addr = server.addr();
    let (mut changed_rounds, mut changed_blocks, mut past_end, mut ghosts) = (0, 0, 0, 0);
    let mut restart_us = Vec::new();
    println!(
        "round  killed after ms  reap->started us  reap->snapshot us  changed blocks (past data end)  batches past the recovered end"
    );
    for round in 0..rounds {
        let stop = Arc::new(AtomicBool::new(false));
        let loader = {
            let (addr, stop) = (addr.clone(), stop.clone());
            let seed = rng.next_u64();
            std::thread::spawn(move || load(addr, stop, seed))
        };
        let after = 100 + rng.below(400);
        std::thread::sleep(Duration::from_millis(after));
        stop.store(true, Ordering::Relaxed);
        server.kill();
        let reaped = Instant::now();
        server = Varved::start_with(&work, &config);
        let up = reaped.elapsed();
        restart_us.push(up.as_micros() as u64);
        loader.join().unwrap();
        let a = snapshot(&data);
        let snap = reaped.elapsed();
        std::thread::sleep(watch);
        let b = snapshot(&data);
        let mut changed = 0;
        let mut beyond = 0;
        for ((pa, da), (pb, db)) in a.iter().zip(&b) {
            assert_eq!(pa, pb, "segment set changed without load");
            let end = data_end(da);
            for (k, (x, y)) in da.chunks(BLOCK).zip(db.chunks(BLOCK)).enumerate() {
                if x != y {
                    changed += 1;
                    if k * BLOCK >= end {
                        beyond += 1;
                    }
                    println!(
                        "  changed: {} block {k} (data end at block {})",
                        pa.display(),
                        end / BLOCK
                    );
                }
            }
        }
        let ends = log_ends(&addr);
        let mut ghost = 0;
        for (p, bytes) in &b {
            let topic = p.parent().unwrap().file_name().unwrap().to_str().unwrap();
            let end = ends[DATA_TOPICS.iter().position(|&t| t == topic).unwrap()];
            for (k, block) in bytes.chunks(BLOCK).enumerate() {
                if let Ok(batch) = Batch::parse(&bytes[k * BLOCK..])
                    && !batch.is_padding()
                    && batch.header().base_offset >= end
                    && block.iter().any(|&x| x != 0)
                {
                    ghost += 1;
                    println!(
                        "  past the end: {} block {k}: batch at offset {} (recovered end {end})",
                        p.display(),
                        batch.header().base_offset
                    );
                }
            }
        }
        ghosts += ghost;
        if changed > 0 || ghost > 0 {
            changed_rounds += 1;
        }
        changed_blocks += changed;
        past_end += beyond;
        println!(
            "{round:<6} {after:<16} {:<17} {:<18} {changed} ({beyond})                     {ghost}",
            up.as_micros(),
            snap.as_micros()
        );
    }
    drop(server);
    println!(
        "{rounds} rounds ({mode}, {segment} segments): {changed_rounds} with a late write, {changed_blocks} blocks changed after recovery ({past_end} past the data end), {ghosts} batches past the recovered end; reap->started p50 {} us, min {} us",
        pct(&mut restart_us.clone(), 50),
        pct(&mut restart_us, 0)
    );
    let _ = std::fs::remove_dir_all(&work);
}
