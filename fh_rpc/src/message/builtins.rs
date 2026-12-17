//! Built-in message implementations backed by fh_data / FhBin v2.

use bytes::Bytes;

use super::{Decode, DecodeError, DecodeOwned, Encode, EncodeError, OwnedPayload, ServerMessage};

/// Encoded FhBin v2 empty document (empty object), used as a safe fallback.
const EMPTY_DOC_BYTES: &[u8] = &[70, 72, 66, 50, 2, 0, 1, 0, 0, 0, 57];

/// Empty document bytes placeholder (kept for tests / documentation).
pub const EMPTY_DOC: &[u8] = EMPTY_DOC_BYTES;
const EMPTY_DOC_FHBIN: &[u8] = &[70, 72, 66, 50, 2, 0, 1, 0, 0, 0, 57];

/// Encode an empty FhBin v2 document (empty object).
pub fn encode_empty_doc() -> Result<Vec<u8>, EncodeError> {
    let mut b = fh_data::DocBuilder::new();
    b.begin_object()?;
    b.end_object()?;
    let doc = b.finish()?;
    let mut out = Vec::new();
    doc.encode_fhbin_into(&mut out)?;
    Ok(out)
}

/// Owned fh_data document whose bytes may come from a `Bytes` slice or an
/// iceoryx2 shared-memory sample.
///
/// Access the zero-copy document view with [`DocBuf::as_doc`]. `DocBuf`
/// deliberately does not implement `Deref`.
pub struct DocBuf {
    payload: OwnedPayload,
}

impl std::fmt::Debug for DocBuf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DocBuf")
            .field("len", &self.payload.len())
            .finish()
    }
}

impl DocBuf {
    /// Construct from raw FhBin v2 bytes, validating the document.
    pub fn from_bytes(bytes: Bytes) -> Result<Self, DecodeError> {
        fh_data::decode(&bytes).map_err(DecodeError::FhBin)?;
        Ok(DocBuf {
            payload: OwnedPayload::Bytes(bytes),
        })
    }

    /// Construct from an encoded document owned as `Vec<u8>`.
    pub fn from_vec(bytes: Vec<u8>) -> Result<Self, DecodeError> {
        Self::from_bytes(Bytes::from(bytes))
    }

    pub(crate) fn from_payload(payload: OwnedPayload) -> Result<Self, DecodeError> {
        fh_data::decode(payload.as_slice()).map_err(DecodeError::FhBin)?;
        Ok(DocBuf { payload })
    }

    /// Zero-copy view of the document.
    ///
    /// Construction validates the FhBin payload, so decoding cannot fail.
    pub fn as_doc(&self) -> fh_data::Doc<'_> {
        match fh_data::decode(self.payload.as_slice()) {
            Ok(doc) => doc,
            Err(_) => {
                fh_data::decode(EMPTY_DOC_FHBIN).expect("static empty FhBin document is valid")
            }
        }
    }

    /// Raw FhBin bytes.
    pub fn as_bytes(&self) -> &[u8] {
        self.payload.as_slice()
    }

    /// Consume and return shared bytes (copies if backed by an IPC sample).
    pub fn into_bytes(self) -> Bytes {
        self.payload.into_bytes()
    }
}

impl<T: Encode + ?Sized> Encode for &T {
    fn encode(&self, out: &mut Vec<u8>) -> Result<(), EncodeError> {
        (*self).encode(out)
    }
}

impl<'a> Encode for fh_data::Doc<'a> {
    fn encode(&self, out: &mut Vec<u8>) -> Result<(), EncodeError> {
        self.encode_fhbin_into(out).map_err(EncodeError::FhBin)
    }
}

impl<'a> Decode<'a> for fh_data::Doc<'a> {
    fn decode(src: &'a [u8]) -> Result<Self, DecodeError> {
        fh_data::decode(src).map_err(DecodeError::FhBin)
    }
}

impl ServerMessage for fh_data::Doc<'_> {
    type Owned = DocBuf;
}

impl Encode for DocBuf {
    fn encode(&self, out: &mut Vec<u8>) -> Result<(), EncodeError> {
        let doc = self.as_doc();
        doc.encode_fhbin_into(out).map_err(EncodeError::FhBin)
    }
}

impl DecodeOwned for DocBuf {
    fn decode_owned(src: Bytes) -> Result<Self, DecodeError> {
        DocBuf::from_bytes(src)
    }

    fn decode_owned_payload(src: OwnedPayload) -> Result<Self, DecodeError> {
        DocBuf::from_payload(src)
    }
}

impl<'a> Decode<'a> for DocBuf {
    fn decode(src: &'a [u8]) -> Result<Self, DecodeError> {
        fh_data::decode(src).map_err(DecodeError::FhBin)?;
        Ok(DocBuf {
            payload: OwnedPayload::Bytes(Bytes::copy_from_slice(src)),
        })
    }
}

impl Encode for fh_data::DocMut {
    fn encode(&self, out: &mut Vec<u8>) -> Result<(), EncodeError> {
        self.as_doc()
            .encode_fhbin_into(out)
            .map_err(EncodeError::FhBin)
    }
}

impl Encode for fh_data::DocBuilder<'_> {
    fn encode(&self, _out: &mut Vec<u8>) -> Result<(), EncodeError> {
        // DocBuilder encodes only after finish(); expose it as a message via
        // its finished document is not possible by value, so encode through
        // a fresh builder is not meaningful. Return a clear error instead of
        // panicking.
        Err(EncodeError::Other(
            "DocBuilder must be finished before encoding".into(),
        ))
    }
}

// ---- Built-in scalar and container types ----

fn decode_doc<'a>(src: &'a [u8]) -> Result<fh_data::Doc<'a>, DecodeError> {
    fh_data::decode(src).map_err(DecodeError::FhBin)
}

macro_rules! int_impl {
    ($ty:ty, $as:ident, $variant:ident) => {
        impl Encode for $ty {
            fn encode(&self, out: &mut Vec<u8>) -> Result<(), EncodeError> {
                encode_int_scalar(out, *self as i64)
            }
        }

        impl<'de> Decode<'de> for $ty {
            fn decode(src: &'de [u8]) -> Result<Self, DecodeError> {
                let doc = decode_doc(src)?;
                let root = doc.root();
                if let Some(v) = root.as_i64() {
                    return Ok(v as $ty);
                }
                if let Some(v) = root.as_f64() {
                    return Ok(v as $ty);
                }
                Err(DecodeError::InvalidType(stringify!($ty)))
            }
        }

        impl DecodeOwned for $ty {
            fn decode_owned(src: Bytes) -> Result<Self, DecodeError> {
                let doc = decode_doc(&src)?;
                let root = doc.root();
                if let Some(v) = root.as_i64() {
                    return Ok(v as $ty);
                }
                if let Some(v) = root.as_f64() {
                    return Ok(v as $ty);
                }
                Err(DecodeError::InvalidType(stringify!($ty)))
            }
        }
    };
}

int_impl!(i64, as_i64, int);
int_impl!(i32, as_i64, int);
int_impl!(u32, as_i64, int);
int_impl!(u64, as_i64, int);

impl Encode for bool {
    fn encode(&self, out: &mut Vec<u8>) -> Result<(), EncodeError> {
        encode_bool_scalar(out, *self)
    }
}

impl<'de> Decode<'de> for bool {
    fn decode(src: &'de [u8]) -> Result<Self, DecodeError> {
        decode_doc(src)?
            .root()
            .as_bool()
            .ok_or(DecodeError::InvalidType("bool"))
    }
}

impl DecodeOwned for bool {
    fn decode_owned(src: Bytes) -> Result<Self, DecodeError> {
        decode_doc(&src)?
            .root()
            .as_bool()
            .ok_or(DecodeError::InvalidType("bool"))
    }
}

impl Encode for f64 {
    fn encode(&self, out: &mut Vec<u8>) -> Result<(), EncodeError> {
        encode_f64_scalar(out, *self)
    }
}

impl<'de> Decode<'de> for f64 {
    fn decode(src: &'de [u8]) -> Result<Self, DecodeError> {
        decode_doc(src)?
            .root()
            .as_f64()
            .ok_or(DecodeError::InvalidType("f64"))
    }
}

impl DecodeOwned for f64 {
    fn decode_owned(src: Bytes) -> Result<Self, DecodeError> {
        decode_doc(&src)?
            .root()
            .as_f64()
            .ok_or(DecodeError::InvalidType("f64"))
    }
}

const FHBIN_HEADER: [u8; 10] = [b'F', b'H', b'B', b'2', 2, 0, 0, 0, 0, 0];

fn push_varint(mut v: u64, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn finish_scalar(out: &mut Vec<u8>) -> Result<(), EncodeError> {
    let node_len = out.len().saturating_sub(FHBIN_HEADER.len());
    match u32::try_from(node_len) {
        Ok(n) => {
            out[6..10].copy_from_slice(&n.to_le_bytes());
            Ok(())
        }
        Err(_) => {
            out.clear();
            Err(EncodeError::Other("fhbin encode length overflow".into()))
        }
    }
}

fn encode_text(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), EncodeError> {
    out.clear();
    out.reserve(bytes.len().saturating_add(32));
    out.extend_from_slice(&FHBIN_HEADER);
    if bytes.len() <= 15 {
        out.push(0x09 + bytes.len() as u8);
    } else {
        out.push(0x05);
        push_varint(bytes.len() as u64, out);
    }
    out.extend_from_slice(bytes);
    finish_scalar(out)
}

fn encode_bin(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), EncodeError> {
    out.clear();
    out.reserve(bytes.len().saturating_add(32));
    out.extend_from_slice(&FHBIN_HEADER);
    if bytes.len() <= 15 {
        out.push(0x19 + bytes.len() as u8);
    } else {
        out.push(0x06);
        push_varint(bytes.len() as u64, out);
    }
    out.extend_from_slice(bytes);
    finish_scalar(out)
}

fn encode_int_scalar(out: &mut Vec<u8>, v: i64) -> Result<(), EncodeError> {
    out.clear();
    out.reserve(24);
    out.extend_from_slice(&FHBIN_HEADER);
    let fix = v.wrapping_add(32) as u64;
    if fix <= 159 {
        out.push(0x49 + fix as u8);
    } else {
        out.push(0x03);
        let z = (v.wrapping_shl(1) ^ (v >> 63)) as u64;
        push_varint(z, out);
    }
    finish_scalar(out)
}

fn encode_bool_scalar(out: &mut Vec<u8>, v: bool) -> Result<(), EncodeError> {
    out.clear();
    out.reserve(16);
    out.extend_from_slice(&FHBIN_HEADER);
    out.push(if v { 0x02 } else { 0x01 });
    finish_scalar(out)
}

fn encode_f64_scalar(out: &mut Vec<u8>, v: f64) -> Result<(), EncodeError> {
    out.clear();
    out.reserve(24);
    out.extend_from_slice(&FHBIN_HEADER);
    out.push(0x04);
    out.extend_from_slice(&v.to_le_bytes());
    finish_scalar(out)
}

impl Encode for String {
    fn encode(&self, out: &mut Vec<u8>) -> Result<(), EncodeError> {
        encode_text(out, self.as_bytes())
    }
}

impl Encode for str {
    fn encode(&self, out: &mut Vec<u8>) -> Result<(), EncodeError> {
        encode_text(out, self.as_bytes())
    }
}

impl<'de> Decode<'de> for String {
    fn decode(src: &'de [u8]) -> Result<Self, DecodeError> {
        decode_doc(src)?
            .root()
            .as_str()
            .map(|s| s.to_owned())
            .map_err(|_| DecodeError::InvalidType("String"))
    }
}

impl DecodeOwned for String {
    fn decode_owned(src: Bytes) -> Result<Self, DecodeError> {
        decode_doc(&src)?
            .root()
            .as_str()
            .map(|s| s.to_owned())
            .map_err(|_| DecodeError::InvalidType("String"))
    }
}

impl Encode for Vec<u8> {
    fn encode(&self, out: &mut Vec<u8>) -> Result<(), EncodeError> {
        encode_bin(out, self.as_slice())
    }
}

impl Encode for [u8] {
    fn encode(&self, out: &mut Vec<u8>) -> Result<(), EncodeError> {
        encode_bin(out, self)
    }
}

impl<'de> Decode<'de> for Vec<u8> {
    fn decode(src: &'de [u8]) -> Result<Self, DecodeError> {
        decode_doc(src)?
            .root()
            .as_bytes()
            .map(|b| b.to_vec())
            .ok_or(DecodeError::InvalidType("Vec<u8>"))
    }
}

impl DecodeOwned for Vec<u8> {
    fn decode_owned(src: Bytes) -> Result<Self, DecodeError> {
        decode_doc(&src)?
            .root()
            .as_bytes()
            .map(|b| b.to_vec())
            .ok_or(DecodeError::InvalidType("Vec<u8>"))
    }
}

impl Encode for () {
    fn encode(&self, _out: &mut Vec<u8>) -> Result<(), EncodeError> {
        Ok(())
    }
}

impl<'de> Decode<'de> for () {
    fn decode(src: &'de [u8]) -> Result<Self, DecodeError> {
        if src.is_empty() {
            Ok(())
        } else {
            // Accept a valid empty-ish FhBin document gracefully.
            decode_doc(src).map(|_| ())
        }
    }
}

impl DecodeOwned for () {
    fn decode_owned(src: Bytes) -> Result<Self, DecodeError> {
        <()>::decode(&src)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn owned_text(s: &str) -> Vec<u8> {
        let mut out = Vec::new();
        let mut b = fh_data::DocBuilder::new();
        b.str(s).unwrap();
        let d = b.finish().unwrap();
        d.encode_fhbin_into(&mut out).unwrap();
        out
    }

    fn owned_bin(bytes: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        let mut b = fh_data::DocBuilder::new();
        b.bytes(bytes).unwrap();
        let d = b.finish().unwrap();
        d.encode_fhbin_into(&mut out).unwrap();
        out
    }

    fn owned_int(v: i64) -> Vec<u8> {
        let mut out = Vec::new();
        let mut b = fh_data::DocBuilder::new();
        b.int(v).unwrap();
        let d = b.finish().unwrap();
        d.encode_fhbin_into(&mut out).unwrap();
        out
    }

    #[test]
    fn direct_scalar_encoding_matches_owned() {
        for len in [0usize, 1, 15, 16, 127, 128, 300, 4096] {
            let s = "a".repeat(len);
            let mut got = Vec::new();
            s.encode(&mut got).unwrap();
            assert_eq!(got, owned_text(&s), "text len {len}");
            assert_eq!(String::decode(&got).unwrap(), s);

            let bin: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
            let mut got = Vec::new();
            bin.encode(&mut got).unwrap();
            assert_eq!(got, owned_bin(&bin), "bin len {len}");
            assert_eq!(Vec::<u8>::decode(&got).unwrap(), bin);
        }
        let unicode = "hello-世界-".repeat(40);
        let mut got = Vec::new();
        unicode.encode(&mut got).unwrap();
        assert_eq!(got, owned_text(&unicode));
        assert_eq!(String::decode(&got).unwrap(), unicode);

        for v in [
            i64::MIN,
            i64::MIN + 1,
            -33,
            -32,
            -1,
            0,
            1,
            127,
            128,
            16383,
            i64::MAX - 1,
            i64::MAX,
        ] {
            let mut got = Vec::new();
            v.encode(&mut got).unwrap();
            assert_eq!(got, owned_int(v), "int {v}");
            assert_eq!(i64::decode(&got).unwrap(), v);
        }
        for v in [true, false] {
            let mut got = Vec::new();
            v.encode(&mut got).unwrap();
            let mut owned = Vec::new();
            let mut b = fh_data::DocBuilder::new();
            b.bool(v).unwrap();
            b.finish().unwrap().encode_fhbin_into(&mut owned).unwrap();
            assert_eq!(got, owned);
            assert_eq!(bool::decode(&got).unwrap(), v);
        }
        for v in [0.0f64, -1.5, f64::MIN_POSITIVE, f64::MAX] {
            let mut got = Vec::new();
            v.encode(&mut got).unwrap();
            let mut owned = Vec::new();
            let mut b = fh_data::DocBuilder::new();
            b.dec(v).unwrap();
            b.finish().unwrap().encode_fhbin_into(&mut owned).unwrap();
            assert_eq!(got, owned);
            assert_eq!(f64::decode(&got).unwrap(), v);
        }
    }
}
