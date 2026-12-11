use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use varve_client::{Address, Client, ClientConfig};
use varve_server::config::Config;
use varve_server::server::{Server, StartOptions};

pub fn data_dir(test: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("e2e")
        .join(test);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

pub fn config(dir: &Path, durability: &str, extra: &str) -> Config {
    config_cores(dir, durability, 2, extra)
}

pub fn config_cores(dir: &Path, durability: &str, cores: usize, extra: &str) -> Config {
    let text = format!(
        r#"
        data_dir = "{dir}"
        durability = "{durability}"
        cores = {cores}
        log_level = "warn"
        {extra}
        [listen]
        tcp_base_port = 0
        uds_dir = "{dir}/sock"
        "#,
        dir = dir.display()
    );
    Config::parse(&text).expect("test config parses")
}

pub const TOPICS: &str = r#"
    [[topic]]
    name = "a"
    segment_bytes = "4MiB"
    [[topic]]
    name = "b"
    segment_bytes = "4MiB"
"#;

pub fn start(config: Config) -> Server {
    super::capture_logs();
    Server::start(config, StartOptions::default()).expect("server starts")
}

pub fn run<F: Future>(f: F) -> F::Output {
    monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
        .enable_timer()
        .build()
        .expect("io_uring runtime")
        .block_on(f)
}

pub async fn connect(addr: impl Into<Address>) -> Client {
    Client::connect(ClientConfig::new(addr))
        .await
        .expect("client connects")
}

pub async fn client(server: &Server) -> Client {
    connect(server.endpoints()[0].tcp).await
}

pub fn tcp(server: &Server, core: usize) -> SocketAddr {
    server.endpoints()[core].tcp
}

pub fn files(dir: &Path, ext: &str) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.ends_with(ext))
        .collect();
    v.sort();
    v
}

pub async fn sleep(d: Duration) {
    monoio::time::sleep(d).await;
}

pub async fn eventually<T, F: Future<Output = Option<T>>>(
    what: &str,
    mut f: impl FnMut() -> F,
) -> T {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(v) = f().await {
            return v;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        sleep(Duration::from_millis(20)).await;
    }
}
