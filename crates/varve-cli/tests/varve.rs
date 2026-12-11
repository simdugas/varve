mod support;

use std::io::{BufRead, BufReader};
use std::process::Stdio;

use base64::Engine as _;
use serde_json::{Value, json};
use support::{TestServer, command, dead_socket, finish, run, varve};
use varve_client::{Client, ClientConfig, FetchOptions};

#[test]
fn produce_lines_then_consume_them_over_tcp_and_uds() {
    let s = TestServer::start("round_trip");
    let r = s.varve(&["produce", "a"], b"one\ntwo\n\nfour");
    r.ok();
    assert_eq!(r.stdout, b"", "text produce prints nothing on stdout");
    assert_eq!(r.stderr, "produced 4 records to a (offsets 0..3)\n");

    let r = varve(&["-a", &s.uds(), "consume", "a"], b"");
    assert_eq!(r.ok().lines(), ["one", "two", "", "four"]);

    s.varve(&["produce", "a", "five", "--key", "k"], b"").ok();
    let r = s.varve(
        &["consume", "a", "--from", "4", "--print", "offset,key"],
        b"",
    );
    assert_eq!(r.ok().lines(), ["4\tk\tfive"]);
}

#[test]
fn key_separator_and_nul_separated_input() {
    let s = TestServer::start("key_sep");
    s.varve(&["produce", "b", "--key-sep", "=>"], b"k1=>v1=>x\nnokey\n")
        .ok();
    s.varve(&["produce", "b", "-0"], b"line one\nline two\0z\0")
        .ok();
    let r = s.varve(&["consume", "b", "--print", "offset,key"], b"");
    assert_eq!(
        r.ok().lines(),
        [
            "0\tk1\tv1=>x",
            "1\t<null>\tnokey",
            "2\t<null>\tline one\\nline two",
            "3\t<null>\tz"
        ]
    );
    let r = s.varve(&["consume", "b", "-n", "1", "--print", "ts"], b"");
    let ts = r.ok().lines()[0].split('\t').next().unwrap().to_string();
    assert!(humantime::parse_rfc3339(&ts).is_ok(), "{ts:?}");
}

#[test]
fn raw_binary_round_trip_in_json() {
    let s = TestServer::start("raw_json");
    let value: Vec<u8> = (0..=255u8).chain([0xff, 0xfe]).collect();
    let r = s.varve(&["-o", "json", "produce", "a", "--raw"], &value);
    assert_eq!(r.ok().json_lines(), [json!({"offset": 0})]);
    assert_eq!(r.stderr, "", "JSON mode prints no summary");

    s.varve(&["produce", "a", "text", "--key", "k"], b"").ok();
    let r = s.varve(&["-o", "json", "consume", "a"], b"");
    let lines = r.ok().json_lines();
    assert_eq!(lines.len(), 2);
    let first = lines[0].as_object().unwrap();
    let mut keys: Vec<&str> = first.keys().map(String::as_str).collect();
    keys.sort();
    assert_eq!(keys, ["key", "offset", "ts", "value_b64"]);
    assert_eq!(first["offset"], 0);
    assert_eq!(first["key"], Value::Null);
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(first["value_b64"].as_str().unwrap())
        .unwrap();
    assert_eq!(decoded, value);
    assert!(humantime::parse_rfc3339(first["ts"].as_str().unwrap()).is_ok());
    assert!(
        r.stdout().starts_with("{\"offset\":0,\"ts\":\""),
        "key order"
    );
    assert!(
        r.lines()[1].ends_with(",\"key\":\"k\",\"value\":\"text\"}"),
        "key order"
    );
    assert_eq!(lines[1]["offset"], 1);
    assert_eq!(lines[1]["key"], "k");
    assert_eq!(lines[1]["value"], "text");
}

#[test]
fn json_shapes_of_the_one_shot_commands() {
    let s = TestServer::start("json_shapes");
    s.varve(&["produce", "a"], b"x\ny\nz\n").ok();

    let t = s.varve(&["-o", "json", "topics"], b"").ok().json();
    assert_eq!(t["topics"][0]["topic"], "a");
    assert_eq!(t["topics"][0]["core"], 0);
    assert_eq!(t["topics"][0]["endpoint"], s.tcp());
    assert_eq!(t["topics"][1]["topic"], "b");
    assert_eq!(t["topics"][1]["core"], 1);
    let text = s.varve(&["topics"], b"").ok().lines();
    assert_eq!(text[0], "TOPIC  CORE  ENDPOINT");
    assert!(text[1].starts_with("a      0     127.0.0.1:"), "{text:?}");

    let o = s.varve(&["-o", "json", "offsets", "a"], b"").ok().json();
    assert_eq!(o, json!({"topic": "a", "start": 0, "end": 3}));
    let o = s
        .varve(&["-o", "json", "offsets", "a", "--name", "n"], b"")
        .ok()
        .json();
    assert_eq!(
        o,
        json!({"topic": "a", "start": 0, "end": 3, "consumer": "n", "committed": null, "lag": null})
    );
    let text = s.varve(&["offsets", "a", "--name", "n"], b"").ok().lines();
    assert_eq!(
        text,
        [
            "TOPIC  START  END  COMMITTED  LAG",
            "a      0      3    -          -"
        ]
    );

    let st = s.varve(&["-o", "json", "stats"], b"").ok().json();
    let cores = st["cores"].as_array().unwrap();
    assert_eq!(cores.len(), 2);
    assert_eq!(cores[1]["core"], 1);
    let counter = cores[0]["counters"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == "produce_records" && c["label"] == "a")
        .expect("produce_records{a}");
    assert_eq!(counter["value"], 3);
    for h in cores[0]["histograms"].as_array().unwrap() {
        for k in ["name", "label", "count", "sum", "p50", "p99", "p999", "max"] {
            assert!(h.get(k).is_some(), "histogram without {k}: {h}");
        }
    }
    let st = s
        .varve(&["-o", "json", "stats", "--core", "1"], b"")
        .ok()
        .json();
    assert_eq!(st["cores"].as_array().unwrap().len(), 1);
    let text = s.varve(&["stats"], b"").ok().stdout();
    assert!(text.starts_with("core 0\n"), "{text}");
    assert!(text.contains("\ncore 1\n"), "{text}");
    assert!(
        text.lines()
            .any(|l| l.starts_with("produce_records{a}") && l.ends_with(" 3")),
        "{text}"
    );
}

#[test]
fn exit_codes() {
    let s = TestServer::start("exit_codes");

    let r = s.varve(&["consume", "nope"], b"");
    assert_eq!(r.code, 1, "{r:?}");
    assert!(
        r.stderr.starts_with("varve: ") && r.stderr.contains("UNKNOWN_TOPIC"),
        "{r:?}"
    );
    assert_eq!(r.stderr.lines().count(), 1, "{r:?}");
    let r = s.varve(&["-o", "json", "produce", "nope"], b"x\ny\n");
    assert_eq!(r.code, 1, "{r:?}");
    let lines = r.json_lines();
    assert_eq!(lines.len(), 2);
    for l in &lines {
        assert!(
            l["error"].as_str().unwrap().contains("UNKNOWN_TOPIC"),
            "{l}"
        );
    }
    assert!(
        r.stderr.starts_with("varve: 2 of 2 records failed"),
        "{r:?}"
    );

    let r = s.varve(&["consume"], b"");
    assert_eq!(r.code, 2, "{r:?}");
    let r = s.varve(&["consume", "a", "--raw-values"], b"");
    assert_eq!(r.code, 2, "{r:?}");

    let r = varve(&["-a", &dead_socket(&s.dir), "topics"], b"");
    assert_eq!(r.code, 3, "{r:?}");
    assert!(r.stderr.starts_with("varve: "), "{r:?}");
    assert_eq!(r.stderr.lines().count(), 1, "{r:?}");
    // Accepted by the kernel, never answered.
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = silent.local_addr().unwrap().to_string();
    let r = varve(&["-a", &addr, "--connect-timeout", "100ms", "topics"], b"");
    assert_eq!(r.code, 3, "{r:?}");
    assert!(r.stderr.contains("in time"), "{r:?}");

    s.varve(&["topics"], b"").ok();
}

#[test]
fn named_consumer_commits_what_it_printed_and_resumes() {
    let s = TestServer::start("commit");
    s.varve(&["produce", "a"], b"0\n1\n2\n3\n4\n").ok();
    let committed = |name: &str| {
        s.varve(&["-o", "json", "offsets", "a", "--name", name], b"")
            .ok()
            .json()["committed"]
            .clone()
    };

    let r = s.varve(&["consume", "a", "--name", "c", "-n", "2"], b"");
    assert_eq!(r.ok().lines(), ["0", "1"]);
    assert_eq!(committed("c"), 2);
    let r = s.varve(&["consume", "a", "--name", "c"], b"");
    assert_eq!(r.ok().lines(), ["2", "3", "4"]);
    assert_eq!(committed("c"), 5);
    let r = s.varve(&["consume", "a", "--name", "c"], b"");
    assert_eq!(r.ok().stdout, b"");
    assert_eq!(committed("c"), 5);

    let r = s.varve(
        &["consume", "a", "--name", "d", "-n", "2", "--no-commit"],
        b"",
    );
    assert_eq!(r.ok().lines(), ["0", "1"]);
    assert_eq!(committed("d"), Value::Null);
    let r = s.varve(&["consume", "a", "--name", "d", "--from", "latest"], b"");
    assert_eq!(r.ok().stdout, b"");
    assert_eq!(committed("d"), Value::Null);
    let r = s.varve(&["consume", "a", "--name", "c", "--from", "3"], b"");
    assert_eq!(r.ok().lines(), ["3", "4"]);
}

#[test]
fn a_held_name_is_busy_but_anonymous_readers_take_no_lease() {
    let s = TestServer::start("leases");
    s.varve(&["produce", "a"], b"x\ny\n").ok();
    let addr = s.server.endpoints()[0].tcp;
    run(async {
        let client = Client::connect(ClientConfig::new(addr)).await.unwrap();
        client
            .fetch(&FetchOptions::new("a", "held", 0))
            .await
            .unwrap();
        client.fetch(&FetchOptions::new("a", "", 0)).await.unwrap();
        client.commit("a", "", 1).await.unwrap();

        let r = s.varve(&["consume", "a", "--name", "held"], b"");
        assert_eq!(r.code, 1, "{r:?}");
        assert!(r.stderr.contains("CONSUMER_BUSY"), "{r:?}");
        let r = s.varve(&["consume", "a"], b"");
        assert_eq!(r.ok().lines(), ["x", "y"]);
        drop(client);
    });
}

#[test]
fn a_closed_pipe_commits_what_was_written_and_exits_quietly() {
    let s = TestServer::start("epipe");
    s.varve(&["produce", "a"], b"r0\nr1\nr2\n").ok();
    let addr = s.tcp();
    let mut child = command(&["-a", &addr, "consume", "a", "--name", "p", "-f"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut out = BufReader::new(child.stdout.take().unwrap());
    for want in ["r0", "r1", "r2"] {
        let mut line = String::new();
        out.read_line(&mut line).unwrap();
        assert_eq!(line, format!("{want}\n"));
    }
    drop(out);
    s.varve(&["produce", "a"], b"r3\nr4\n").ok();
    let r = finish(child, b"");
    assert_eq!(r.code, 0, "{r:?}");
    assert_eq!(r.stderr, "", "EPIPE is quiet");
    let o = s
        .varve(&["-o", "json", "offsets", "a", "--name", "p"], b"")
        .ok()
        .json();
    assert_eq!(
        o["committed"], 3,
        "only what reached the reader is committed"
    );
}

#[test]
fn one_shot_commands_exit_quietly_on_a_closed_pipe() {
    let s = TestServer::start("epipe_one_shot");
    let addr = s.tcp();
    for argv in [&["stats"][..], &["topics"], &["completions", "bash"]] {
        let mut v = vec!["-a", addr.as_str()];
        v.extend_from_slice(argv);
        let mut child = command(&v)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        drop(child.stdout.take());
        let out = child.wait_with_output().unwrap();
        assert_eq!(out.status.code(), Some(0), "{argv:?}: {out:?}");
        assert_eq!(out.stderr, b"", "{argv:?}");
    }
}

#[test]
fn text_output_escapes_control_characters_and_shows_binary() {
    let s = TestServer::start("escaping");
    let mut input = Vec::new();
    for r in [
        &b"plain text, caf\xc3\xa9 and a \\ backslash"[..],
        b"tab\there",
        b"esc\x1b[31mred",
        b"two\nlines and a \\",
        b"bad \xff utf-8",
    ] {
        input.extend_from_slice(r);
        input.push(0);
    }
    let binary: Vec<u8> = (1..64u8).collect();
    input.extend_from_slice(&binary);
    s.varve(&["produce", "a", "-0"], &input).ok();
    let r = s.varve(&["consume", "a"], b"");
    assert_eq!(
        r.ok().lines(),
        [
            "plain text, café and a \\ backslash",
            "tab\\there",
            "esc\\x1b[31mred",
            "two\\nlines and a \\\\",
            "bad \\xff utf-8",
            "<binary, 63 bytes>",
        ]
    );
}

#[test]
fn raw_values_writes_exactly_one_value_and_refuses_a_terminal() {
    let s = TestServer::start("raw_values");
    let value: Vec<u8> = (0..=255u8).collect();
    s.varve(&["produce", "b", "--raw"], &value).ok();
    s.varve(&["produce", "b", "second"], b"").ok();

    let r = s.varve(&["consume", "b", "-n", "1", "--raw-values"], b"");
    assert_eq!(r.ok().stdout, value);
    let r = s.varve(
        &["consume", "b", "--from", "1", "-n", "1", "--raw-values"],
        b"",
    );
    assert_eq!(r.ok().stdout, b"second");

    let r = s.varve(&["consume", "b", "-n", "2", "--raw-values"], b"");
    assert_eq!(r.code, 2, "{r:?}");
    let r = s.varve(
        &["consume", "b", "--from", "2", "-n", "1", "--raw-values"],
        b"",
    );
    assert_eq!(r.code, 1, "{r:?}");
    assert_eq!(r.stdout, b"");

    let tty = Pty::open();
    let addr = s.tcp();
    let child = command(&["-a", &addr, "consume", "b", "-n", "1", "--raw-values"])
        .stdin(Stdio::piped())
        .stdout(tty.slave())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let r = finish(child, b"");
    assert_eq!(r.code, 2, "{r:?}");
    assert!(
        r.stderr.starts_with("varve: ") && r.stderr.contains("--raw-values"),
        "{r:?}"
    );
}

#[test]
fn produce_waits_for_every_ack_of_a_large_input() {
    let s = TestServer::start("large");
    let mut input = Vec::new();
    for i in 0..20_000 {
        input.extend_from_slice(format!("record {i}\n").as_bytes());
    }
    let r = s.varve(
        &[
            "-o",
            "json",
            "produce",
            "b",
            "--batch-bytes",
            "16384",
            "--linger",
            "1ms",
        ],
        &input,
    );
    let lines = r.ok().json_lines();
    assert_eq!(lines.len(), 20_000);
    for (i, l) in lines.iter().enumerate() {
        assert_eq!(l["offset"], i, "acks are reported in input order");
    }
    let o = s.varve(&["-o", "json", "offsets", "b"], b"").ok().json();
    assert_eq!(o["end"], 20_000);
    let r = s.varve(&["consume", "b", "--from", "19999"], b"");
    assert_eq!(r.ok().lines(), ["record 19999"]);
}

struct Pty {
    master: std::fs::File,
    path: std::path::PathBuf,
}

impl Pty {
    fn open() -> Pty {
        use std::os::fd::FromRawFd;
        // SAFETY: plain libc calls on a descriptor this function owns;
        // `ptsname_r` writes a NUL-terminated path into `buf`.
        unsafe {
            let fd = libc::posix_openpt(libc::O_RDWR | libc::O_NOCTTY);
            assert!(fd >= 0, "posix_openpt");
            assert_eq!(libc::grantpt(fd), 0, "grantpt");
            assert_eq!(libc::unlockpt(fd), 0, "unlockpt");
            let mut buf = [0 as libc::c_char; 128];
            assert_eq!(libc::ptsname_r(fd, buf.as_mut_ptr(), buf.len()), 0);
            let path = std::ffi::CStr::from_ptr(buf.as_ptr())
                .to_str()
                .unwrap()
                .into();
            Pty {
                master: std::fs::File::from_raw_fd(fd),
                path,
            }
        }
    }

    fn slave(&self) -> Stdio {
        let _ = &self.master;
        let f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&self.path)
            .unwrap();
        Stdio::from(f)
    }
}
