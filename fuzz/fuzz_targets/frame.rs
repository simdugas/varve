#![no_main]

use libfuzzer_sys::fuzz_target;
use varve_proto::protocol::{read_frame, read_request_header, read_response_header};

fuzz_target!(|data: &[u8]| {
    let Some((max_len, mut stream)) = data.split_first_chunk::<4>() else {
        return;
    };
    let max_len = u32::from_le_bytes(*max_len);
    while let Ok(Some((frame, used))) = read_frame(stream, max_len) {
        assert_eq!(used, 4 + frame.len());
        assert!(frame.len() <= max_len as usize);
        if let Ok((header, body)) = read_request_header(frame) {
            varve_proto_fuzz::request(varve_proto_fuzz::api(header.api_key), body);
        }
        if let Ok((header, body)) = read_response_header(frame) {
            varve_proto_fuzz::response(varve_proto_fuzz::api(header.correlation_id as u16), body);
        }
        stream = &stream[used..];
    }
});
