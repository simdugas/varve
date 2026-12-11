mod support;

use std::path::PathBuf;

use support::batch;
use support::e2e::{TOPICS, config, data_dir, start};
use support::raw_client::{Client, Raw};
use varve_proto::error::ErrorCode;
use varve_proto::protocol::{
    ApiKey, ApiVersionRange, HandshakeRequest, HandshakeResponse, MetadataRequest,
    MetadataResponse, ProduceEntry, ProduceRequest, ProduceResponse, StatsRequest, TopicError,
};

fn produce(c: &mut Client, entries: &[(&str, &[u8])]) -> Vec<Result<u64, ErrorCode>> {
    let entries = entries
        .iter()
        .map(|&(topic, batch)| ProduceEntry { topic, batch })
        .collect();
    let r = c.call(&ProduceRequest { entries });
    let p: ProduceResponse<'_> = r.ok();
    p.results.iter().map(|r| r.map_err(|e| e.code())).collect()
}

#[test]
fn not_owner_carries_the_owners_endpoint_and_spares_other_entries() {
    let dir = data_dir("wire_not_owner");
    let server = start(config(&dir, "group_commit", TOPICS));
    let eps = server.endpoints().to_vec();
    let mut c = Client::connect(eps[0].tcp);
    let b = batch("x", 1, 0);
    let r = c.call(&ProduceRequest {
        entries: vec![
            ProduceEntry {
                topic: "b",
                batch: &b,
            },
            ProduceEntry {
                topic: "a",
                batch: &b,
            },
            ProduceEntry {
                topic: "nope",
                batch: &b,
            },
        ],
    });
    let p: ProduceResponse<'_> = r.ok();
    match &p.results[0] {
        Err(TopicError::NotOwner(ep)) => {
            assert_eq!(ep.core, 1);
            assert_eq!(ep.tcp, eps[1].tcp.to_string());
            assert_eq!(PathBuf::from(ep.uds), *eps[1].uds.as_ref().unwrap());
        }
        other => panic!("expected NOT_OWNER, got {other:?}"),
    }
    assert_eq!(
        p.results[1],
        Ok(0),
        "other entries of the request still succeed"
    );
    assert_eq!(p.results[2], Err(TopicError::UnknownTopic));
    server.shutdown();
}

#[test]
fn handshake_must_come_first_and_unknown_apis_are_unsupported() {
    let dir = data_dir("handshake");
    let server = start(config(&dir, "group_commit", TOPICS));
    let mut c = Client::tcp(server.endpoints()[0].tcp);
    let r = c.call(&MetadataRequest { topics: vec![] });
    assert_eq!(
        r.header.error_code,
        ErrorCode::UnsupportedVersion,
        "before HANDSHAKE"
    );
    assert!(r.body.is_empty());

    let h = c.call(&HandshakeRequest {
        versions: vec![
            ApiVersionRange {
                api_key: 2,
                min: 0,
                max: 5,
            },
            ApiVersionRange {
                api_key: 3,
                min: 1,
                max: 2,
            },
            ApiVersionRange {
                api_key: 999,
                min: 0,
                max: 0,
            },
        ],
    });
    let h: HandshakeResponse<'_> = h.ok();
    let got: Vec<_> = h
        .versions
        .iter()
        .map(|v| (v.api_key, v.version.map_err(|e| e.code())))
        .collect();
    assert_eq!(
        got,
        [
            (2, Ok(0)),
            (3, Err(ErrorCode::UnsupportedVersion)),
            (999, Err(ErrorCode::UnsupportedVersion))
        ]
    );

    let id = c.send_raw(999, 0, &StatsRequest {});
    let r = c.recv();
    assert_eq!(
        (r.header.correlation_id, r.header.error_code),
        (id, ErrorCode::UnsupportedVersion)
    );
    c.send_raw(
        ApiKey::Metadata as u16,
        7,
        &MetadataRequest { topics: vec![] },
    );
    assert_eq!(c.recv().header.error_code, ErrorCode::UnsupportedVersion);

    let r = c.call(&MetadataRequest {
        topics: vec!["a", "zz"],
    });
    let m: MetadataResponse<'_> = r.ok();
    assert_eq!(m.topics[0].core, Ok(0));
    assert_eq!(m.topics[1].core, Err(TopicError::UnknownTopic));
    server.shutdown();
}

#[test]
fn a_malformed_request_closes_the_connection() {
    let dir = data_dir("malformed");
    let server = start(config(&dir, "group_commit", TOPICS));
    let mut c = Client::connect(server.endpoints()[0].tcp);
    c.send_raw(ApiKey::Metadata as u16, 0, &Raw(&[5, 0, 0, 0]));
    assert!(c.is_closed());

    let mut c = Client::connect(server.endpoints()[0].tcp);
    c.write_bytes(&u32::MAX.to_le_bytes());
    assert!(c.is_closed());

    let mut c = Client::connect(server.endpoints()[0].tcp);
    assert_eq!(produce(&mut c, &[("a", &batch("x", 1, 0))]), [Ok(0)]);
    server.shutdown();
}
