#![no_main]
use bytes::Bytes;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = fh_rpc::DocBuf::from_bytes(Bytes::copy_from_slice(data));
    let _ = <fh_rpc::DocBuf as fh_rpc::Decode>::decode(data);
    let _ = <fh_rpc::DocBuf as fh_rpc::DecodeOwned>::decode_owned(Bytes::copy_from_slice(data));
});
