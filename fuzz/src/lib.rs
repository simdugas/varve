use varve_proto::protocol::{
    ApiKey, CommitRequest, CommitResponse, FetchRequest, FetchResponse, HandshakeRequest,
    HandshakeResponse, ListOffsetsRequest, ListOffsetsResponse, Message, MetadataRequest,
    MetadataResponse, ProduceRequest, ProduceResponse, SUPPORTED_VERSIONS, StatsRequest,
    StatsResponse,
};

pub fn api(v: u16) -> ApiKey {
    let n = SUPPORTED_VERSIONS.len() as u16;
    ApiKey::from_u16(v % n).expect("API keys are 0..SUPPORTED_VERSIONS.len()")
}

fn round_trip<'a, M: Message<'a> + std::fmt::Debug>(body: &'a [u8]) {
    if let Ok(m) = M::decode(body) {
        let mut out = Vec::new();
        m.encode(&mut out);
        assert_eq!(out, body, "{m:?} re-encodes differently");
    }
}

pub fn request(api: ApiKey, body: &[u8]) {
    match api {
        ApiKey::Handshake => round_trip::<HandshakeRequest>(body),
        ApiKey::Metadata => round_trip::<MetadataRequest>(body),
        ApiKey::Produce => round_trip::<ProduceRequest>(body),
        ApiKey::Fetch => round_trip::<FetchRequest>(body),
        ApiKey::Commit => round_trip::<CommitRequest>(body),
        ApiKey::ListOffsets => round_trip::<ListOffsetsRequest>(body),
        ApiKey::Stats => round_trip::<StatsRequest>(body),
    }
}

pub fn response(api: ApiKey, body: &[u8]) {
    match api {
        ApiKey::Handshake => round_trip::<HandshakeResponse>(body),
        ApiKey::Metadata => round_trip::<MetadataResponse>(body),
        ApiKey::Produce => round_trip::<ProduceResponse>(body),
        ApiKey::Fetch => round_trip::<FetchResponse>(body),
        ApiKey::Commit => round_trip::<CommitResponse>(body),
        ApiKey::ListOffsets => round_trip::<ListOffsetsResponse>(body),
        ApiKey::Stats => round_trip::<StatsResponse>(body),
    }
}
