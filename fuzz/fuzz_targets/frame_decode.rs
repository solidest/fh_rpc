#![no_main]
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let limits = fh_rpc::proto::FrameLimits::default();
    let _ = fh_rpc::proto::Frame::decode(data, &limits);
    let _ = fh_rpc::proto::FrameHeader::decode(data);
    let _ = fh_rpc::proto::Status::decode(data, 64 * 1024);
    fh_rpc::fuzz_support::decode_preamble(data);
    fh_rpc::fuzz_support::decode_trace_context(data);
});
