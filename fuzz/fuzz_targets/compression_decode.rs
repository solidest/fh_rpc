#![no_main]
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if data.is_empty() {
        return;
    }
    let alg = data[0];
    let max_output = 64 * 1024;
    fh_rpc::fuzz_support::decompress(alg, &data[1..], max_output);
});
