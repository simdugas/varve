use proptest::prelude::*;
use varve_proto::error::{DecodeError, ErrorCode};
use varve_proto::protocol::*;

fn leak_str(s: String) -> &'static str {
    Box::leak(s.into_boxed_str())
}
fn leak_bytes(b: Vec<u8>) -> &'static [u8] {
    Box::leak(b.into_boxed_slice())
}

fn name() -> impl Strategy<Value = &'static str> {
    "[a-z0-9_./-]{0,24}".prop_map(leak_str)
}
fn bytes() -> impl Strategy<Value = &'static [u8]> {
    proptest::collection::vec(any::<u8>(), 0..128).prop_map(leak_bytes)
}
fn endpoint() -> impl Strategy<Value = Endpoint<'static>> {
    (any::<u16>(), name(), name()).prop_map(|(core, tcp, uds)| Endpoint { core, tcp, uds })
}
fn topic_error() -> impl Strategy<Value = TopicError<'static>> {
    prop_oneof![
        endpoint().prop_map(TopicError::NotOwner),
        any::<u64>().prop_map(|log_start| TopicError::OffsetOutOfRange { log_start }),
        Just(TopicError::UnknownTopic),
        Just(TopicError::UnsupportedVersion),
        Just(TopicError::CorruptBatch),
        Just(TopicError::BatchTooLarge),
        Just(TopicError::ConsumerBusy),
        Just(TopicError::CorruptData),
        Just(TopicError::ShuttingDown),
    ]
}
fn result<T: std::fmt::Debug + Clone>(
    ok: impl Strategy<Value = T>,
) -> impl Strategy<Value = Result<T, TopicError<'static>>> {
    prop_oneof![ok.prop_map(Ok), topic_error().prop_map(Err)]
}
fn list<T: std::fmt::Debug>(s: impl Strategy<Value = T>) -> impl Strategy<Value = Vec<T>> {
    proptest::collection::vec(s, 0..6)
}

macro_rules! request_round_trip {
    ($ty:ident, $msg:expr) => {{
        let msg = $msg;
        let header = RequestHeader {
            api_key: $ty::API_KEY as u16,
            api_version: 0,
            correlation_id: 99,
        };
        let mut stream = Vec::new();
        write_request(&mut stream, &header, &msg);
        stream.extend_from_slice(b"next");
        let (frame, used) = read_frame(&stream, u32::MAX)
            .unwrap()
            .expect("complete frame");
        prop_assert_eq!(used, stream.len() - 4);
        let (h, body) = read_request_header(frame).unwrap();
        prop_assert_eq!(h, header);
        prop_assert_eq!(h.api(), Some($ty::API_KEY));
        prop_assert_eq!($ty::decode(body), Ok(msg));
    }};
}

macro_rules! response_round_trip {
    ($ty:ident, $msg:expr) => {{
        let msg = $msg;
        let header = ResponseHeader {
            correlation_id: 7,
            error_code: ErrorCode::None,
        };
        let mut stream = Vec::new();
        write_response(&mut stream, &header, &msg);
        let (frame, used) = read_frame(&stream, u32::MAX)
            .unwrap()
            .expect("complete frame");
        prop_assert_eq!(used, stream.len());
        let (h, body) = read_response_header(frame).unwrap();
        prop_assert_eq!(h, header);
        prop_assert_eq!($ty::decode(body), Ok(msg));
    }};
}

proptest! {
    #[test]
    fn handshake(
        req in list((any::<u16>(), any::<u16>(), any::<u16>()).prop_map(|(api_key, min, max)| ApiVersionRange { api_key, min, max })),
        resp in list((any::<u16>(), result(any::<u16>())).prop_map(|(api_key, version)| ApiVersion { api_key, version })),
    ) {
        request_round_trip!(HandshakeRequest, HandshakeRequest { versions: req });
        response_round_trip!(HandshakeResponse, HandshakeResponse { versions: resp });
    }

    #[test]
    fn metadata(
        topics in list(name()),
        cores in list(endpoint()),
        meta in list((name(), result(any::<u16>())).prop_map(|(name, core)| TopicMetadata { name, core })),
    ) {
        request_round_trip!(MetadataRequest, MetadataRequest { topics });
        response_round_trip!(MetadataResponse, MetadataResponse { cores, topics: meta });
    }

    #[test]
    fn produce(
        entries in list((name(), bytes()).prop_map(|(topic, batch)| ProduceEntry { topic, batch })),
        results in list(result(any::<u64>())),
    ) {
        request_round_trip!(ProduceRequest, ProduceRequest { entries });
        response_round_trip!(ProduceResponse, ProduceResponse { results });
    }

    #[test]
    fn fetch(
        topic in name(), consumer in name(),
        offset in any::<u64>(), min_bytes in any::<u32>(), max_bytes in any::<u32>(), max_wait_ms in any::<u32>(),
        commit in proptest::option::of(any::<u64>()),
        res in result((any::<u64>(), any::<u64>(), bytes()).prop_map(|(log_start, end_offset, batches)| FetchData { log_start, end_offset, batches })),
    ) {
        request_round_trip!(FetchRequest, FetchRequest { topic, consumer, offset, min_bytes, max_bytes, max_wait_ms, commit });
        response_round_trip!(FetchResponse, FetchResponse { result: res });
    }

    #[test]
    fn fetch_response_head_then_the_batches_is_the_whole_frame(
        correlation_id in any::<u32>(), log_start in any::<u64>(), end_offset in any::<u64>(),
        batches in bytes(),
    ) {
        let mut whole = Vec::new();
        let header = ResponseHeader { correlation_id, error_code: ErrorCode::None };
        let data = FetchData { log_start, end_offset, batches };
        write_response(&mut whole, &header, &FetchResponse { result: Ok(data) });
        let head = fetch_response_head(correlation_id, log_start, end_offset, batches.len());
        prop_assert_eq!(head.len(), FETCH_RESPONSE_HEAD_LEN);
        prop_assert_eq!(&whole[..FETCH_RESPONSE_HEAD_LEN], &head[..]);
        prop_assert_eq!(&whole[FETCH_RESPONSE_HEAD_LEN..], batches);
    }

    #[test]
    fn commit(topic in name(), consumer in name(), offset in any::<u64>(), res in result(Just(()))) {
        request_round_trip!(CommitRequest, CommitRequest { topic, consumer, offset });
        response_round_trip!(CommitResponse, CommitResponse { result: res });
    }

    #[test]
    fn list_offsets(
        consumer in name(),
        topics in list(name()),
        offsets in list((name(), result((any::<u64>(), any::<u64>(), proptest::option::of(any::<u64>()))
            .prop_map(|(log_start, end, committed)| OffsetRange { log_start, end, committed })))
            .prop_map(|(topic, range)| TopicOffsets { topic, range })),
    ) {
        request_round_trip!(ListOffsetsRequest, ListOffsetsRequest { consumer, topics });
        response_round_trip!(ListOffsetsResponse, ListOffsetsResponse { topics: offsets });
    }

    #[test]
    fn stats(
        core in any::<u16>(),
        counters in list((name(), name(), any::<u64>()).prop_map(|(name, label, value)| Counter { name, label, value })),
        histograms in list((name(), name(), any::<u64>(), list((any::<u64>(), any::<u64>()).prop_map(|(upper_bound, count)| Bucket { upper_bound, count })))
            .prop_map(|(name, label, sum, buckets)| Histogram { name, label, sum, buckets })),
    ) {
        request_round_trip!(StatsRequest, StatsRequest {});
        response_round_trip!(StatsResponse, StatsResponse { core, counters, histograms });
    }

    #[test]
    fn decoders_never_panic_on_arbitrary_bytes(buf in proptest::collection::vec(any::<u8>(), 0..256)) {
        let _ = read_frame(&buf, 1 << 20);
        let _ = read_request_header(&buf);
        let _ = read_response_header(&buf);
        let _ = HandshakeRequest::decode(&buf);
        let _ = HandshakeResponse::decode(&buf);
        let _ = MetadataRequest::decode(&buf);
        let _ = MetadataResponse::decode(&buf);
        let _ = ProduceRequest::decode(&buf);
        let _ = ProduceResponse::decode(&buf);
        let _ = FetchRequest::decode(&buf);
        let _ = FetchResponse::decode(&buf);
        let _ = CommitRequest::decode(&buf);
        let _ = CommitResponse::decode(&buf);
        let _ = ListOffsetsRequest::decode(&buf);
        let _ = ListOffsetsResponse::decode(&buf);
        let _ = StatsRequest::decode(&buf);
        let _ = StatsResponse::decode(&buf);
    }
}

#[test]
fn request_frame_layout() {
    let mut out = Vec::new();
    let header = RequestHeader {
        api_key: ApiKey::Commit as u16,
        api_version: 0,
        correlation_id: 0x0102_0304,
    };
    write_request(
        &mut out,
        &header,
        &CommitRequest {
            topic: "t",
            consumer: "c",
            offset: 5,
        },
    );
    #[rustfmt::skip]
    let expected: &[u8] = &[
        22, 0, 0, 0,
        4, 0,
        0, 0,
        0x04, 0x03, 0x02, 0x01,
        1, 0, b't',
        1, 0, b'c',
        5, 0, 0, 0, 0, 0, 0, 0,
    ];
    assert_eq!(out, expected);
}

#[test]
fn response_frame_layout_with_a_request_level_error() {
    let mut out = Vec::new();
    write_response_error(&mut out, 0x0A0B_0C0D, ErrorCode::ShuttingDown);
    assert_eq!(out, [6, 0, 0, 0, 0x0D, 0x0C, 0x0B, 0x0A, 9, 0]);
    let (frame, _) = read_frame(&out, 64).unwrap().unwrap();
    let (h, body) = read_response_header(frame).unwrap();
    assert_eq!(
        h,
        ResponseHeader {
            correlation_id: 0x0A0B_0C0D,
            error_code: ErrorCode::ShuttingDown
        }
    );
    assert!(body.is_empty());
}

#[test]
fn error_codes_are_stable() {
    let codes = [
        (ErrorCode::None, 0),
        (ErrorCode::NotOwner, 1),
        (ErrorCode::UnknownTopic, 2),
        (ErrorCode::UnsupportedVersion, 3),
        (ErrorCode::CorruptBatch, 4),
        (ErrorCode::BatchTooLarge, 5),
        (ErrorCode::OffsetOutOfRange, 6),
        (ErrorCode::ConsumerBusy, 7),
        (ErrorCode::CorruptData, 8),
        (ErrorCode::ShuttingDown, 9),
    ];
    for (code, value) in codes {
        assert_eq!(code as u16, value);
        assert_eq!(ErrorCode::from_u16(value), Ok(code));
    }
    assert_eq!(
        ErrorCode::from_u16(10),
        Err(DecodeError::UnknownErrorCode(10))
    );
}

#[test]
fn not_owner_carries_the_owner_endpoint() {
    let ep = Endpoint {
        core: 3,
        tcp: "127.0.0.1:9103",
        uds: "/run/bus/core-3.sock",
    };
    let msg = ProduceResponse {
        results: vec![Ok(10), Err(TopicError::NotOwner(ep))],
    };
    let mut body = Vec::new();
    msg.encode(&mut body);
    let decoded = ProduceResponse::decode(&body).unwrap();
    assert_eq!(
        decoded.results[1].as_ref().unwrap_err().code(),
        ErrorCode::NotOwner
    );
    assert_eq!(decoded, msg);
}

#[test]
fn every_api_has_a_supported_version_range() {
    let keys = [
        ApiKey::Handshake,
        ApiKey::Metadata,
        ApiKey::Produce,
        ApiKey::Fetch,
        ApiKey::Commit,
        ApiKey::ListOffsets,
        ApiKey::Stats,
    ];
    for (i, k) in keys.into_iter().enumerate() {
        assert_eq!(k as u16, i as u16);
        assert_eq!(ApiKey::from_u16(i as u16), Some(k));
        assert!(
            SUPPORTED_VERSIONS
                .iter()
                .any(|r| r.api_key == k as u16 && r.min <= r.max)
        );
    }
    assert_eq!(ApiKey::from_u16(7), None);
    let header = RequestHeader {
        api_key: 0xFFFF,
        api_version: 0,
        correlation_id: 1,
    };
    assert_eq!(
        header.api(),
        None,
        "unknown keys decode, so the server can answer UNSUPPORTED_VERSION"
    );
}

#[test]
fn incomplete_frames_wait_for_more_bytes() {
    let mut out = Vec::new();
    write_request(
        &mut out,
        &RequestHeader {
            api_key: 6,
            api_version: 0,
            correlation_id: 1,
        },
        &StatsRequest {},
    );
    for cut in 0..out.len() {
        assert_eq!(read_frame(&out[..cut], 1024), Ok(None), "cut at {cut}");
    }
    assert!(read_frame(&out, 1024).unwrap().is_some());
}

#[test]
fn oversized_frames_are_rejected_before_buffering() {
    let buf = 2_000u32.to_le_bytes();
    assert_eq!(
        read_frame(&buf, 1_000),
        Err(DecodeError::FrameTooLarge(2_000))
    );
}

#[test]
fn trailing_bytes_and_bad_utf8_are_rejected() {
    let mut body = Vec::new();
    CommitRequest {
        topic: "t",
        consumer: "c",
        offset: 1,
    }
    .encode(&mut body);
    body.push(0);
    assert_eq!(
        CommitRequest::decode(&body),
        Err(DecodeError::TrailingBytes)
    );

    let bad = [1, 0, 0xFF, 1, 0, b'c', 0, 0, 0, 0, 0, 0, 0, 0];
    assert_eq!(CommitRequest::decode(&bad), Err(DecodeError::InvalidUtf8));
}

#[test]
fn unknown_error_codes_in_bodies_are_rejected() {
    let body = [0x34, 0x12];
    assert_eq!(
        CommitResponse::decode(&body),
        Err(DecodeError::UnknownErrorCode(0x1234))
    );
}

#[test]
fn handshake_rejects_unknown_apis_individually() {
    let msg = HandshakeResponse {
        versions: vec![
            ApiVersion {
                api_key: ApiKey::Produce as u16,
                version: Ok(0),
            },
            ApiVersion {
                api_key: 0x7777,
                version: Err(TopicError::UnsupportedVersion),
            },
        ],
    };
    let mut body = Vec::new();
    msg.encode(&mut body);
    assert_eq!(HandshakeResponse::decode(&body), Ok(msg));
}

#[test]
fn maximum_sizes_round_trip() {
    let topic = "t".repeat(u16::MAX as usize);
    let batch = vec![0xAB; 4 << 20];
    let msg = ProduceRequest {
        entries: vec![ProduceEntry {
            topic: &topic,
            batch: &batch,
        }],
    };
    let mut body = Vec::new();
    msg.encode(&mut body);
    assert_eq!(ProduceRequest::decode(&body), Ok(msg));
}

#[test]
#[should_panic(expected = "65535")]
fn encoding_a_string_over_the_limit_panics() {
    let topic = "t".repeat(u16::MAX as usize + 1);
    CommitRequest {
        topic: &topic,
        consumer: "c",
        offset: 0,
    }
    .encode(&mut Vec::new());
}
