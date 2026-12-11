#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Some((&api, body)) = data.split_first() {
        varve_proto_fuzz::request(varve_proto_fuzz::api(api.into()), body);
    }
});
