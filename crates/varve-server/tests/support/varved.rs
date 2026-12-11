use std::collections::BTreeMap;
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use super::crash;

const STARTED: &str = " INFO  main started ";

pub fn work_dir(test: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("real")
        .join(test);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[derive(Debug)]
pub struct Varved {
    child: Child,
    work: PathBuf,
}

impl Varved {
    pub fn start(work: &Path, data: &Path, durability: &str) -> Varved {
        Self::start_with(work, &Self::config(work, data, durability))
    }

    pub fn try_start(work: &Path, data: &Path, durability: &str) -> Result<Varved, String> {
        Self::try_start_with(work, &Self::config(work, data, durability))
    }

    pub fn spawn(work: &Path, data: &Path, durability: &str) -> Varved {
        Self::spawn_with(work, &Self::config(work, data, durability))
    }

    fn config(work: &Path, data: &Path, durability: &str) -> String {
        crash::config_toml(data, durability, "info", Some(&Self::sock_dir(work)))
    }

    pub fn sock_dir(work: &Path) -> PathBuf {
        work.join("sock")
    }

    pub fn start_with(work: &Path, config: &str) -> Varved {
        Self::try_start_with(work, config).unwrap_or_else(|e| panic!("{e}"))
    }

    pub fn try_start_with(work: &Path, config: &str) -> Result<Varved, String> {
        // Ready means this process logged that it started. Probing the
        // sockets isn't enough: a killed server's listeners outlive it by a
        // few milliseconds while the kernel tears down its io_uring, and
        // they accept connections that are then dropped.
        let started = || {
            std::fs::read_to_string(work.join("varved.log"))
                .unwrap_or_default()
                .matches(STARTED)
                .count()
        };
        let before = started();
        let mut v = Self::spawn_with(work, config);
        let deadline = Instant::now() + Duration::from_secs(20);
        while started() == before {
            if let Some(status) = v.child.try_wait().expect("try_wait") {
                return Err(format!("varved exited with {status}\n{}", v.log_tail()));
            }
            if Instant::now() > deadline {
                let tail = v.log_tail();
                v.kill();
                return Err(format!("varved didn't come up\n{tail}"));
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        Ok(v)
    }

    pub fn spawn_with(work: &Path, config: &str) -> Varved {
        let path = work.join("varved.toml");
        std::fs::write(&path, config).unwrap();
        let log = File::options()
            .create(true)
            .append(true)
            .open(work.join("varved.log"))
            .unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_varved"))
            .arg("--config")
            .arg(&path)
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .expect("spawning varved");
        Varved {
            child,
            work: work.to_path_buf(),
        }
    }

    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    pub fn addr(&self) -> PathBuf {
        Self::sock_dir(&self.work).join("core-0.sock")
    }

    pub fn kill_after(&self, delay: Duration) -> JoinHandle<()> {
        let pid = self.child.id() as libc::pid_t;
        std::thread::spawn(move || {
            std::thread::sleep(delay);
            // SAFETY: plain syscall; `pid` is our unreaped child.
            unsafe { libc::kill(pid, libc::SIGKILL) };
        })
    }

    pub fn kill(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    pub fn stop(mut self) {
        // SAFETY: plain syscall; the child isn't reaped yet.
        unsafe { libc::kill(self.child.id() as libc::pid_t, libc::SIGTERM) };
        let status = self.child.wait().expect("waiting for varved");
        assert!(
            status.success(),
            "varved exited with {status}\n{}",
            self.log_tail()
        );
    }

    pub fn log_tail(&mut self) -> String {
        let status = match self.child.try_wait() {
            Ok(Some(s)) => format!("varved exited with {s}"),
            _ => "varved still runs".to_string(),
        };
        format!("{status}\n{}", log_tail(&self.work))
    }
}

impl Drop for Varved {
    fn drop(&mut self) {
        self.kill();
    }
}

pub fn log_tail(work: &Path) -> String {
    let text = std::fs::read_to_string(work.join("varved.log")).unwrap_or_default();
    let lines: Vec<&str> = text.lines().collect();
    let tail = lines[lines.len().saturating_sub(40)..].join("\n");
    format!("--- varved.log (last lines) ---\n{tail}")
}

#[derive(Debug)]
pub struct Retained(BTreeMap<String, (u64, u64)>);

impl Retained {
    pub fn of(data: &Path) -> Retained {
        let mut topics = BTreeMap::new();
        for (topic, _) in crash::TOPICS {
            let dir = data.join("topics").join(topic);
            let Ok(entries) = std::fs::read_dir(&dir) else {
                continue;
            };
            let files: Vec<(String, Vec<u8>)> = entries
                .map(|e| {
                    let e = e.unwrap();
                    let name = e.file_name().into_string().unwrap();
                    (name, std::fs::read(e.path()).unwrap())
                })
                .collect();
            let files: Vec<(&str, &[u8])> = files
                .iter()
                .map(|(n, d)| (n.as_str(), d.as_slice()))
                .collect();
            let segments = crash::segments(&files, 4096, 0);
            if let Some(floor) = crash::retention_floor(topic, &segments) {
                topics.insert(topic.to_string(), (segments[0].base_offset, floor));
            }
        }
        Retained(topics)
    }

    pub fn dropped(&self, topic: &str, offset: u64) -> Result<(), String> {
        let (first, floor) = self.0.get(topic).copied().unwrap_or((0, 0));
        if offset < first || offset < floor {
            Ok(())
        } else {
            Err(format!(
                "the dead server left segments from {first} on, and retention may drop only below {floor}"
            ))
        }
    }
}

pub fn shell(cmd: &str, arg: &str) -> io::Result<()> {
    let status = Command::new("sh")
        .arg("-c")
        .arg(format!("{cmd} {arg}"))
        .status()?;
    if status.success() {
        Ok(())
    } else {
        Err(io::Error::other(format!("{cmd} {arg}: {status}")))
    }
}
