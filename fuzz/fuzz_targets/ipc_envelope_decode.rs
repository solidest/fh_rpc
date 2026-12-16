#![no_main]
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = fh_rpc::transport::ipc::Envelope::decode(data);
    let _ = fh_rpc::transport::ipc::ControlMessage::decode(data);
});
