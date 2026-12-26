mod support;

use serde_json::Value;
use support::{TestServer, dead_socket, varve};

fn keys(v: &Value) -> Vec<&str> {
    let mut k: Vec<&str> = v
        .as_object()
        .unwrap_or_else(|| panic!("not an object: {v}"))
        .keys()
        .map(String::as_str)
        .collect();
    k.sort();
    k
}

const LATENCY: [&str; 5] = ["count", "max", "p50", "p99", "p999"];

#[test]
fn plain_run_reports_each_topic_in_json_and_compares_them_in_text() {
    let s = TestServer::start("bench_plain");
    let r = s.varve(
        &[
            "-o",
            "json",
            "bench",
            "a",
            "b",
            "--duration",
            "1s",
            "--warmup",
            "200ms",
            "--linger",
            "1ms",
        ],
        b"",
    );
    r.ok();
    let a = r.stderr.find("loading topic a").expect("announces a");
    let b = r.stderr.find("loading topic b").expect("announces b");
    assert!(a < b, "{}", r.stderr);

    let j = r.json();
    assert_eq!(keys(&j), ["mode", "topics"]);
    assert_eq!(j["mode"], "plain");
    let topics = j["topics"].as_array().unwrap();
    assert_eq!(topics.len(), 2);
    for (t, (name, core)) in topics.iter().zip([("a", 0), ("b", 1)]) {
        assert_eq!(
            keys(t),
            [
                "client_bound",
                "consume",
                "consumers",
                "cpu",
                "duration_s",
                "message_size",
                "produce",
                "producers",
                "rate",
                "server",
                "topic",
                "warmup_s"
            ]
        );
        assert_eq!(t["topic"], name);
        assert_eq!(t["producers"], 1);
        assert_eq!(t["consumers"], 1);
        assert_eq!(t["message_size"], 100);
        assert_eq!(t["duration_s"], 1.0);
        assert_eq!(t["rate"], Value::Null);
        let p = &t["produce"];
        assert_eq!(
            keys(p),
            [
                "ack_latency_us",
                "errors",
                "mb_per_s",
                "records",
                "records_per_s",
                "timeouts"
            ]
        );
        assert!(p["records"].as_u64().unwrap() > 0, "{p}");
        assert!(p["records_per_s"].as_f64().unwrap() > 0.0, "{p}");
        assert_eq!(p["errors"], 0);
        assert_eq!(keys(&p["ack_latency_us"]), LATENCY);
        assert!(p["ack_latency_us"]["count"].as_u64().unwrap() > 0, "{p}");
        let c = &t["consume"];
        assert_eq!(
            keys(c),
            [
                "consumers",
                "e2e_latency_us",
                "errors",
                "mb_per_s",
                "records",
                "records_per_s",
                "timeouts"
            ]
        );
        assert!(c["records"].as_u64().unwrap() > 0, "{c}");
        assert!(c["e2e_latency_us"]["count"].as_u64().unwrap() > 0, "{c}");
        let threads: Vec<&str> = t["cpu"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| {
                assert_eq!(keys(c), ["cpu_s", "share", "thread"]);
                c["thread"].as_str().unwrap()
            })
            .collect();
        assert!(threads.contains(&"producer-0"), "{threads:?}");
        assert!(threads.contains(&"consumer-0"), "{threads:?}");
        let srv = &t["server"];
        assert_eq!(
            keys(srv),
            ["backpressure_waits", "bytes_written", "core", "fsyncs"]
        );
        assert_eq!(srv["core"], core);
        assert!(srv["bytes_written"].as_u64().unwrap() > 0, "{srv}");
        assert!(srv["fsyncs"].as_u64().unwrap() > 0, "group commit: {srv}");
        assert!(t["client_bound"].is_boolean());
    }

    let r = s.varve(
        &["bench", "a", "b", "--duration", "200ms", "--warmup", "0s"],
        b"",
    );
    let out = r.ok().stdout();
    assert!(out.starts_with("a: 0.2 s after 0 s warmup"), "{out}");
    assert!(out.contains("\nb: 0.2 s after 0 s warmup"), "{out}");
    assert!(out.contains("\nTOPIC  PRODUCE REC/S"), "{out}");
}

#[test]
fn rate_and_no_consumers() {
    let s = TestServer::start("bench_rate");
    let r = s.varve(
        &[
            "-o",
            "json",
            "bench",
            "a",
            "--rate",
            "2000",
            "--consumers",
            "0",
            "--duration",
            "500ms",
            "--warmup",
            "100ms",
            "--linger",
            "1ms",
        ],
        b"",
    );
    let t = &r.ok().json()["topics"][0];
    assert_eq!(t["rate"], 2000);
    assert_eq!(t["consumers"], 0);
    assert_eq!(t["consume"], Value::Null);
    let p = &t["produce"];
    let due_measured = 1_000;
    let due_in_warmup = 200;
    let sent = p["ack_latency_us"]["count"].as_u64().unwrap();
    assert!((due_measured / 2..=due_measured).contains(&sent), "{p}");
    // Acks count when they arrive, so a stall can move the warmup's into the window.
    let acked = p["records"].as_u64().unwrap();
    assert!((1..=due_in_warmup + due_measured).contains(&acked), "{p}");
    assert_eq!(p["records_per_s"], acked as f64 / 0.5);
}

#[test]
fn max_rate_caps_the_ramp_then_the_ramp_is_read_back() {
    let s = TestServer::start("bench_max");
    let r = s.varve(
        &[
            "-o",
            "json",
            "bench",
            "a",
            "--max",
            "--max-rate",
            "4000",
            "--step",
            "400ms",
            "--warmup",
            "100ms",
            "--linger",
            "1ms",
            "--slo",
            "1h",
        ],
        b"",
    );
    let j = r.ok().json();
    assert_eq!(j["mode"], "max");
    let t = &j["topics"][0];
    assert_eq!(
        keys(t),
        [
            "catch_up",
            "client_bound",
            "cpu",
            "live_consume",
            "max_rate",
            "message_size",
            "peak",
            "producers",
            "server",
            "slo_us",
            "step_s",
            "steps",
            "sustainable",
            "topic",
            "warmup_s"
        ]
    );
    assert_eq!(t["max_rate"], 4000);
    assert_eq!(t["slo_us"], 3_600_000_000u64);
    let steps = t["steps"].as_array().unwrap();
    for st in steps {
        assert_eq!(
            keys(st),
            [
                "ack_latency_us",
                "acked_rate",
                "errors",
                "mb_per_s",
                "pass",
                "producer_cpu",
                "target_rate",
                "timeouts"
            ]
        );
        assert_eq!(keys(&st["ack_latency_us"]), LATENCY);
        assert!(st["target_rate"].as_u64().unwrap() <= 4000, "{st}");
    }
    let targets: Vec<u64> = steps
        .iter()
        .map(|s| s["target_rate"].as_u64().unwrap())
        .collect();
    assert_eq!(targets[0], 1000, "{targets:?}");
    if steps.iter().all(|s| s["pass"] == true) {
        assert_eq!(targets, [1000, 2000, 4000]);
        assert_eq!(t["sustainable"]["records_per_s"], 4000.0);
    }
    let peak = t["peak"]["records_per_s"].as_f64().unwrap();
    assert!(peak > 0.0, "{t}");
    assert_eq!(keys(&t["peak"]), ["mb_per_s", "records_per_s"]);
    assert_eq!(t["live_consume"], Value::Null);
    let c = &t["catch_up"];
    assert_eq!(
        keys(c),
        ["consumers", "mb_per_s", "records", "records_per_s"]
    );
    assert_eq!(c["consumers"], 1);
    let written: u64 = steps
        .iter()
        .map(|s| s["ack_latency_us"]["count"].as_u64().unwrap())
        .sum();
    assert!(written > 0, "{t}");
    assert_eq!(c["records"], written, "{t}");
    assert!(c["records_per_s"].as_f64().unwrap() > 0.0, "{c}");

    let r = s.varve(
        &[
            "bench",
            "a",
            "--max",
            "--max-rate",
            "1000",
            "--step",
            "200ms",
            "--warmup",
            "0s",
        ],
        b"",
    );
    let out = r.ok().stdout();
    assert!(out.contains("\nTARGET REC/S  ACKED REC/S"), "{out}");
    assert!(out.contains("\npeak "), "{out}");
    assert!(out.contains("\ncatch-up read "), "{out}");
}

#[test]
fn a_failed_step_is_bisected_and_failed_records_exit_1() {
    let s = TestServer::start_with("bench_bisect", "max_batch_bytes = \"1KiB\"");
    let r = s.varve(
        &[
            "-o",
            "json",
            "bench",
            "a",
            "--max",
            "-s",
            "2KiB",
            "--compression",
            "none",
            "--step",
            "100ms",
            "--warmup",
            "0s",
        ],
        b"",
    );
    assert_eq!(r.code, 1, "{r:?}");
    assert!(
        r.stderr.contains("records failed") && r.stderr.contains("BATCH_TOO_LARGE"),
        "{}",
        r.stderr
    );
    let t = &r.json()["topics"][0];
    let steps = t["steps"].as_array().unwrap();
    let targets: Vec<u64> = steps
        .iter()
        .map(|s| s["target_rate"].as_u64().unwrap())
        .collect();
    assert_eq!(targets, [1000, 500, 250, 125]);
    for st in steps {
        assert_eq!(st["pass"], false, "{st}");
        assert!(st["errors"].as_u64().unwrap() > 0, "{st}");
    }
    assert_eq!(t["peak"]["records_per_s"], 0.0);
    assert_eq!(t["catch_up"], Value::Null, "nothing to read back");
}

#[test]
fn message_size_and_exit_codes() {
    let s = TestServer::start("bench_exit");
    let r = s.varve(
        &[
            "-o",
            "json",
            "bench",
            "a",
            "-s",
            "8",
            "--rate",
            "2000",
            "--duration",
            "300ms",
            "--warmup",
            "100ms",
            "--linger",
            "1ms",
        ],
        b"",
    );
    let t = &r.ok().json()["topics"][0];
    assert_eq!(t["message_size"], 8);
    assert!(t["consume"]["e2e_latency_us"]["count"].as_u64().unwrap() > 0);

    let r = s.varve(&["bench", "a", "-s", "7"], b"");
    assert_eq!(r.code, 2, "{r:?}");
    assert!(r.stderr.contains("at least 8 bytes"), "{r:?}");
    let r = s.varve(&["bench", "a", "--max", "--rate", "10"], b"");
    assert_eq!(r.code, 2, "{r:?}");

    let r = s.varve(&["bench", "nope"], b"");
    assert_eq!(r.code, 1, "{r:?}");
    assert!(r.stderr.contains("UNKNOWN_TOPIC"), "{r:?}");
    assert!(!r.stderr.contains("loading"), "{r:?}");
    assert_eq!(r.stdout, b"");

    let r = varve(&["-a", &dead_socket(&s.dir), "bench", "a"], b"");
    assert_eq!(r.code, 3, "{r:?}");
    assert!(r.stderr.starts_with("varve: "), "{r:?}");
}
