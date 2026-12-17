use super::*;
use bytes::Bytes;

#[test]
fn scalar_roundtrips() {
    fn rt<T: Encode + DecodeOwned + PartialEq + std::fmt::Debug>(v: T) {
        let mut out = Vec::new();
        v.encode(&mut out).unwrap();
        let d = T::decode_owned(Bytes::from(out.clone())).unwrap();
        assert_eq!(d, v);
    }
    rt(42i64);
    rt(-7i64);
    rt(42i32);
    rt(42u32);
    rt(42u64);
    rt(true);
    rt(false);
    rt(2.5f64);
    rt("hello".to_string());
    rt(vec![1u8, 2, 3, 255]);
    rt(());
}

#[test]
fn doc_roundtrip_deterministic_and_zero_copy() {
    let mut b = fh_data::DocBuilder::new();
    b.begin_object().unwrap();
    b.key(b"bin").unwrap();
    b.bytes(&[1, 2, 3, 4, 5]).unwrap();
    b.key(b"text").unwrap();
    b.str("hello").unwrap();
    b.end_object().unwrap();
    let doc = b.finish().unwrap();
    let mut bytes1 = Vec::new();
    doc.encode(&mut bytes1).unwrap();
    let mut bytes2 = Vec::new();
    doc.encode(&mut bytes2).unwrap();
    assert_eq!(bytes1, bytes2);

    let decoded = <fh_data::Doc<'_> as Decode>::decode(&bytes1).unwrap();
    let bin = decoded.get_path("bin").unwrap().as_bytes().unwrap();
    let range = bytes1.as_ptr() as usize..bytes1.as_ptr() as usize + bytes1.len();
    assert!(range.contains(&(bin.as_ptr() as usize)));
    assert!(bin.as_ptr() as usize + bin.len() <= range.end);

    let buf = DocBuf::from_bytes(Bytes::from(bytes1.clone())).unwrap();
    let mut encoded_buf = Vec::new();
    buf.encode(&mut encoded_buf).unwrap();
    assert_eq!(encoded_buf, bytes1);
    assert_eq!(
        buf.as_doc().get_path("text").and_then(|n| n.as_str().ok()),
        Some("hello")
    );
    let owned = DocBuf::decode_owned(Bytes::from(bytes1.clone())).unwrap();
    assert_eq!(owned.as_bytes(), bytes1.as_slice());
    let payload = OwnedPayload::from_bytes(Bytes::from(bytes1.clone()));
    let owned2 = DocBuf::decode_owned_payload(payload).unwrap();
    assert_eq!(owned2.as_bytes(), bytes1.as_slice());
}

#[test]
fn invalid_docs_fail_cleanly() {
    assert!(DocBuf::from_bytes(Bytes::from_static(&[0, 1, 2])).is_err());
    assert!(<fh_data::Doc<'_> as Decode>::decode(&[]).is_err());
    assert!(String::decode_owned(Bytes::from_static(&[0xff])).is_err());
    let mut b = fh_data::DocBuilder::new();
    b.begin_object().unwrap();
    b.key(b"v").unwrap();
    b.int(1).unwrap();
    b.end_object().unwrap();
    let doc = b.finish().unwrap();
    let mut bytes = Vec::new();
    doc.encode(&mut bytes).unwrap();
    bytes.pop();
    assert!(DocBuf::from_bytes(Bytes::from(bytes.clone())).is_err());
    assert!(<fh_data::Doc<'_> as Decode>::decode(&bytes).is_err());
}

#[test]
fn empty_doc_constant_and_helper() {
    assert_eq!(encode_empty_doc().unwrap(), EMPTY_DOC);
    assert!(fh_data::decode(EMPTY_DOC).is_ok());
    let b = DocBuf::from_bytes(Bytes::from_static(EMPTY_DOC)).unwrap();
    assert!(b.as_doc().root().is_object());
}

#[test]
fn encode_error_maps() {
    let err = DecodeError::InvalidType("i64");
    assert!(err.to_string().contains("i64"));
    let e = encode_message(&String::from("x"), 0).unwrap_err();
    assert_eq!(e.code(), crate::error::StatusCode::ResourceExhausted);
}

#[test]
fn stream_batch_encoder_chunks_bounded_wire_size() {
    // 1 KiB payloads: 1100 messages exceed the 1 MiB batch bound and must be
    // emitted as multiple bounded batches without losing any frame.
    let payload = "x".repeat(1000);
    let total = 1100usize;
    let mut enc = StreamBatchEncoder::new(64 * 1024 * 1024);
    let mut batches = 0usize;
    let mut count_total = 0usize;
    let verify = |bytes: Bytes, count: usize| {
        assert!(!bytes.is_empty());
        let mut rest: &[u8] = &bytes;
        let mut in_batch = 0usize;
        while !rest.is_empty() {
            let header = crate::proto::FrameHeader::decode(rest).unwrap();
            assert_eq!(header.ty, crate::proto::FrameType::Message.as_u8());
            assert_eq!(header.flags, 0);
            let total_frame = 6 + header.len as usize;
            assert!(rest.len() >= total_frame);
            let msg = String::decode(&rest[6..total_frame]).unwrap();
            assert_eq!(msg.len(), 1000);
            rest = &rest[total_frame..];
            in_batch += 1;
        }
        assert_eq!(in_batch, count);
    };
    for i in 0..total {
        // Vary payload prefix slightly to ensure ordering is preserved.
        let mut msg = format!("{i:04}");
        msg.push_str(&payload[4..]);
        if let Some((bytes, count)) = enc.push(&msg).unwrap() {
            assert!(bytes.len() <= MAX_BATCH_WIRE_BYTES);
            verify(bytes, count);
            batches += 1;
            count_total += count;
        }
    }
    if let Some((bytes, count)) = enc.finish() {
        assert!(bytes.len() <= MAX_BATCH_WIRE_BYTES);
        verify(bytes, count);
        batches += 1;
        count_total += count;
    }
    assert!(batches >= 2, "expected chunking, got {batches} batch(es)");
    assert_eq!(count_total, total);
    // Oversized messages fail at encode time.
    let mut enc = StreamBatchEncoder::new(16);
    assert!(enc.push(&"y".repeat(100)).is_err());
    assert!(enc.finish().is_none());
}
