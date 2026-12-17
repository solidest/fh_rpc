#![no_main]
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if data.len() < 2 {
        return;
    }
    let alg = data[0];
    // Exercise zero/tiny/common/large output limits without letting a fuzz
    // corpus file request an unbounded host allocation.
    let max_output = match data[1] % 6 {
        0 => 0,
        1 => 1,
        2 => 1024,
        3 => 64 * 1024,
        4 => 1024 * 1024,
        _ => 16 * 1024 * 1024,
    };
    fh_rpc::fuzz_support::decompress(alg, &data[2..], max_output);
});
