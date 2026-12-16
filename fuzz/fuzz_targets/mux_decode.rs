#![no_main]
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = fh_rpc::mux::MuxFrame::decode(data);
    let _ = fh_rpc::mux::ConnectionPreface::decode(data);
    let _ = fh_rpc::mux::MuxFrameHeader::decode(data);
});
