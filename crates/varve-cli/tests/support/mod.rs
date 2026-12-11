#![allow(dead_code)]
#![allow(unreachable_pub)]

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};

use varve_server::config::Config;
use varve_server::server::{Server, StartOptions};

pub struct TestServer {
    pub server: Server,
    pub dir: PathBuf,
}

impl TestServer {
    pub fn start(test: &str) -> TestServer {
        TestServer::start_with(test, "")
    }

    pub fn start_with(test: &str, extra: &str) -> TestServer {
        varve_server::logging::set_sink(|line| eprint!("{line}"));
        let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join("s9")
            .join(test);
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let text = format!(
            r#"
            data_dir = "{dir}"
            durability = "group_commit"
            cores = 2
            log_level = "warn"
            {extra}
            [listen]
            tcp_base_port = 0
            uds_dir = "{dir}/sock"
            [[topic]]
            name = "a"
            segment_bytes = "4MiB"
            [[topic]]
            name = "b"
            segment_bytes = "4MiB"
            "#,
            dir = dir.display(),
        );
        let config = Config::parse(&text).expect("test config parses");
        let server = Server::start(config, StartOptions::default()).expect("server starts");
        TestServer { server, dir }
    }

    pub fn tcp(&self) -> String {
        self.server.endpoints()[0].tcp.to_string()
    }

    pub fn uds(&self) -> String {
        let p = self.server.endpoints()[1].uds.clone().expect("uds_dir set");
        p.display().to_string()
    }

    pub fn varve(&self, argv: &[&str], stdin: &[u8]) -> Run {
        let addr = self.tcp();
        let mut v = vec!["-a", addr.as_str()];
        v.extend_from_slice(argv);
        varve(&v, stdin)
    }
}

#[derive(Debug)]
pub struct Run {
    pub code: i32,
    pub stdout: Vec<u8>,
    pub stderr: String,
}

impl Run {
    pub fn stdout(&self) -> String {
        String::from_utf8(self.stdout.clone()).expect("UTF-8 stdout")
    }

    pub fn lines(&self) -> Vec<String> {
        self.stdout().lines().map(str::to_string).collect()
    }

    pub fn json_lines(&self) -> Vec<serde_json::Value> {
        self.stdout()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap_or_else(|e| panic!("{l:?}: {e}")))
            .collect()
    }

    pub fn json(&self) -> serde_json::Value {
        serde_json::from_slice(&self.stdout).unwrap_or_else(|e| panic!("{:?}: {e}", self.stdout()))
    }

    #[track_caller]
    pub fn ok(&self) -> &Run {
        assert_eq!(self.code, 0, "varve failed: {self:?}");
        self
    }
}

pub fn command(argv: &[&str]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_varve"));
    c.args(argv).env_remove("VARVE_ADDR");
    c
}

pub fn varve(argv: &[&str], stdin: &[u8]) -> Run {
    let child = command(argv)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("varve starts");
    finish(child, stdin)
}

pub fn finish(mut child: Child, stdin: &[u8]) -> Run {
    let mut input = child.stdin.take().expect("piped stdin");
    let data = stdin.to_vec();
    let writer = std::thread::spawn(move || {
        let _ = input.write_all(&data);
    });
    let out: Output = child.wait_with_output().expect("varve runs");
    writer.join().unwrap();
    Run {
        code: out.status.code().unwrap_or(-1),
        stdout: out.stdout,
        stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
    }
}

pub fn run<F: std::future::Future>(f: F) -> F::Output {
    monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
        .enable_timer()
        .build()
        .expect("io_uring runtime")
        .block_on(f)
}

pub fn dead_socket(dir: &Path) -> String {
    dir.join("nobody-here.sock").display().to_string()
}
