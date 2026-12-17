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

    #[inline]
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
        if out.is_empty() && out.capacity() == 0 {
            out.reserve(128);
        }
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
    #[inline]
    fn decode_owned(src: Bytes) -> Result<Self, DecodeError> {
        DocBuf::from_bytes(src)
    }

    #[inline]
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
                let v = i64::try_from(*self).map_err(|_| {
                    EncodeError::Other(format!(
                        "{} value exceeds FhBin signed integer range",
                        stringify!($ty)
                    ))
                })?;
                encode_int_scalar(out, v)
            }
        }

        impl<'de> Decode<'de> for $ty {
            fn decode(src: &'de [u8]) -> Result<Self, DecodeError> {
                if let Some(FastScalar::Int(v)) = try_fast_scalar(src) {
                    return <$ty>::try_from(v)
                        .map_err(|_| DecodeError::InvalidType(stringify!($ty)));
                }
                let doc = decode_doc(src)?;
                let root = doc.root();
                if root.is_int() {
                    if let Some(v) = root.as_i64() {
                        return <$ty>::try_from(v)
                            .map_err(|_| DecodeError::InvalidType(stringify!($ty)));
                    }
                    return Err(DecodeError::InvalidType(stringify!($ty)));
                }
                if root.is_dec() {
                    if let Some(f) = root.as_f64() {
                        if !f.is_finite() || f.fract() != 0.0 {
                            return Err(DecodeError::InvalidType(stringify!($ty)));
                        }
                        if f < <$ty>::MIN as f64 || f >= <$ty>::MAX as f64 + 1.0 {
                            return Err(DecodeError::InvalidType(stringify!($ty)));
                        }
                        return Ok(f as $ty);
                    }
                }
                Err(DecodeError::InvalidType(stringify!($ty)))
            }
        }

        impl DecodeOwned for $ty {
            fn decode_owned(src: Bytes) -> Result<Self, DecodeError> {
                <$ty>::decode(&src)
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
        if let Some(FastScalar::Bool(v)) = try_fast_scalar(src) {
            return Ok(v);
        }
        decode_doc(src)?
            .root()
            .as_bool()
            .ok_or(DecodeError::InvalidType("bool"))
    }
}

impl DecodeOwned for bool {
    fn decode_owned(src: Bytes) -> Result<Self, DecodeError> {
        <bool>::decode(&src)
    }
}

impl Encode for f64 {
    fn encode(&self, out: &mut Vec<u8>) -> Result<(), EncodeError> {
        encode_f64_scalar(out, *self)
    }
}

impl<'de> Decode<'de> for f64 {
    fn decode(src: &'de [u8]) -> Result<Self, DecodeError> {
        if let Some(FastScalar::Dec(v)) = try_fast_scalar(src) {
            return Ok(v);
        }
        decode_doc(src)?
            .root()
            .as_f64()
            .ok_or(DecodeError::InvalidType("f64"))
    }
}

impl DecodeOwned for f64 {
    fn decode_owned(src: Bytes) -> Result<Self, DecodeError> {
        <f64>::decode(&src)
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

enum FastScalar<'a> {
    Text(&'a str),
    Bin(&'a [u8]),
    Int(i64),
    Bool(bool),
    Dec(f64),
}

fn read_canonical_varint(node: &[u8], mut pos: usize) -> Option<(u64, usize)> {
    let first = *node.get(pos)?;
    pos += 1;
    if first < 0x80 {
        return Some((first as u64, pos));
    }
    let mut result = (first & 0x7f) as u64;
    let mut shift = 7u32;
    for i in 1..10 {
        let b = *node.get(pos)?;
        pos += 1;
        if i == 9 {
            if b != 1 {
                return None;
            }
            result |= 1u64 << 63;
            return Some((result, pos));
        }
        result |= ((b & 0x7f) as u64) << shift;
        if b & 0x80 == 0 {
            if b & 0x7f == 0 {
                return None;
            }
            return Some((result, pos));
        }
        shift += 7;
    }
    None
}

fn try_fast_scalar(src: &[u8]) -> Option<FastScalar<'_>> {
    if src.len() < FHBIN_HEADER.len() {
        return None;
    }
    if src[0..4] != FHBIN_HEADER[0..4] || src[4] != 2 || src[5] != 0 {
        return None;
    }
    let node_len = u32::from_le_bytes([src[6], src[7], src[8], src[9]]) as usize;
    let node = src.get(FHBIN_HEADER.len()..)?;
    if node.len() != node_len {
        return None;
    }
    let tag = *node.first()?;
    let rest = &node[1..];
    match tag {
        0x09..=0x18 => {
            let len = (tag - 0x09) as usize;
            if rest.len() != len {
                return None;
            }
            let text = std::str::from_utf8(rest).ok()?;
            Some(FastScalar::Text(text))
        }
        0x05 => {
            let (len, end) = read_canonical_varint(node, 1)?;
            if len <= 15 {
                return None;
            }
            let bytes = node.get(end..)?;
            if bytes.len() as u64 != len {
                return None;
            }
            let text = std::str::from_utf8(bytes).ok()?;
            Some(FastScalar::Text(text))
        }
        0x19..=0x28 => {
            let len = (tag - 0x19) as usize;
            if rest.len() != len {
                return None;
            }
            Some(FastScalar::Bin(rest))
        }
        0x06 => {
            let (len, end) = read_canonical_varint(node, 1)?;
            if len <= 15 {
                return None;
            }
            let bytes = node.get(end..)?;
            if bytes.len() as u64 != len {
                return None;
            }
            Some(FastScalar::Bin(bytes))
        }
        0x49..=0xe8 => {
            if !rest.is_empty() {
                return None;
            }
            Some(FastScalar::Int(tag as i64 - 0x49 - 32))
        }
        0x03 => {
            let (z, end) = read_canonical_varint(node, 1)?;
            if end != node.len() {
                return None;
            }
            let v = ((z >> 1) as i64) ^ -((z & 1) as i64);
            if (-32..=127).contains(&v) {
                return None;
            }
            Some(FastScalar::Int(v))
        }
        0x01 | 0x02 => {
            if !rest.is_empty() {
                return None;
            }
            Some(FastScalar::Bool(tag == 0x02))
        }
        0x04 => {
            if rest.len() != 8 {
                return None;
            }
            let mut b = [0u8; 8];
            b.copy_from_slice(rest);
            Some(FastScalar::Dec(f64::from_le_bytes(b)))
        }
        _ => None,
    }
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
        if let Some(FastScalar::Text(text)) = try_fast_scalar(src) {
            return Ok(text.to_owned());
        }
        decode_doc(src)?
            .root()
            .as_str()
            .map(|s| s.to_owned())
            .map_err(|_| DecodeError::InvalidType("String"))
    }
}

impl DecodeOwned for String {
    fn decode_owned(src: Bytes) -> Result<Self, DecodeError> {
        <String>::decode(&src)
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
        if let Some(FastScalar::Bin(bytes)) = try_fast_scalar(src) {
            return Ok(bytes.to_vec());
        }
        decode_doc(src)?
            .root()
            .as_bytes()
            .map(|b| b.to_vec())
            .ok_or(DecodeError::InvalidType("Vec<u8>"))
    }
}

impl DecodeOwned for Vec<u8> {
    fn decode_owned(src: Bytes) -> Result<Self, DecodeError> {
        <Vec<u8>>::decode(&src)
    }
}

impl Encode for () {
    fn encode(&self, out: &mut Vec<u8>) -> Result<(), EncodeError> {
        out.clear();
        // Exact capacity keeps `Bytes::from(Vec)` allocation-free (one
        // allocation total for the canonical 11-byte empty object).
        out.reserve_exact(FHBIN_HEADER.len() + 1);
        out.extend_from_slice(&FHBIN_HEADER);
        out.push(0x39);
        finish_scalar(out)
    }
}

impl<'de> Decode<'de> for () {
    fn decode(src: &'de [u8]) -> Result<Self, DecodeError> {
        // Canonical empty-object encoding is by far the common case; avoid
        // building an fh_data document (and its node table) for it. Legacy
        // peers (protocol version 1) may also send a zero-length payload for
        // `()`, which remains accepted for compatibility.
        if src == EMPTY_DOC || src.is_empty() {
            return Ok(());
        }
        let doc = decode_doc(src)?;
        if doc.root().as_object().is_some_and(|o| o.is_empty()) {
            Ok(())
        } else {
            Err(DecodeError::InvalidType("()"))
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
        // Malformed scalar inputs must never panic and must return errors via
        // the fh_data fallback path.
        for bad in [
            &b"FHB2"[..],
            &b"FHB3\x02\x00\x01\x00\x00\x00\x01"[..],
            &b"FHB2\x02\x00\x02\x00\x00\x00\x49"[..],
            &b"FHB2\x02\x00\x03\x00\x00\x00\x05\x80\x00"[..],
            &b"FHB2\x02\x00\x04\x00\x00\x00\x05\x80\x01a"[..],
        ] {
            assert!(String::decode(bad).is_err());
            assert!(Vec::<u8>::decode(bad).is_err());
            assert!(i64::decode(bad).is_err());
        }
        let mut unit = Vec::new();
        ().encode(&mut unit).unwrap();
        let mut owned_unit = Vec::new();
        let mut b = fh_data::DocBuilder::new();
        b.begin_object().unwrap();
        b.end_object().unwrap();
        b.finish()
            .unwrap()
            .encode_fhbin_into(&mut owned_unit)
            .unwrap();
        assert_eq!(unit, owned_unit);
        <()>::decode(&unit).unwrap();
        assert!(<()>::decode(&[0x39]).is_err());
        // Non-canonical scalar encodings must be rejected by the fast path
        // (falling back to fh_data::decode, which reports InvalidStructure).
        let mk = |node: &[u8]| {
            let mut v = Vec::new();
            v.extend_from_slice(b"FHB2");
            v.push(2);
            v.push(0);
            v.extend_from_slice(&(node.len() as u32).to_le_bytes());
            v.extend_from_slice(node);
            v
        };
        for bad in [
            mk(&[0x03, 0x00]),
            mk(&[0x05, 0x01, b'a']),
            mk(&[0x06, 0x01, b'a']),
        ] {
            assert!(i64::decode(&bad).is_err());
            assert!(String::decode(&bad).is_err());
            assert!(Vec::<u8>::decode(&bad).is_err());
        }
        // Canonical fixint range covers -32..=127, including 96..=127.
        for v in [96i64, 100, 127] {
            let mut got = Vec::new();
            v.encode(&mut got).unwrap();
            assert_eq!(i64::decode(&got).unwrap(), v);
        }
        // Non-scalar documents fall back to the full decoder and type-check.
        let mut b = fh_data::DocBuilder::new();
        b.begin_object().unwrap();
        b.key("k").unwrap();
        b.int(7).unwrap();
        b.end_object().unwrap();
        let mut obj = Vec::new();
        b.finish().unwrap().encode_fhbin_into(&mut obj).unwrap();
        assert!(String::decode(&obj).is_err());
        assert!(Vec::<u8>::decode(&obj).is_err());
        assert!(i64::decode(&obj).is_err());
        assert!(bool::decode(&obj).is_err());
        assert!(f64::decode(&obj).is_err());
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

    #[test]
    fn integer_decoding_is_range_checked() {
        let enc_i64 = |v: i64| {
            let mut out = Vec::new();
            v.encode(&mut out).unwrap();
            out
        };
        // Out-of-range signed/unsigned values must fail, never truncate.
        assert!(i32::decode(&enc_i64(i64::from(i32::MAX) + 1)).is_err());
        assert!(i32::decode(&enc_i64(i64::from(i32::MIN) - 1)).is_err());
        assert!(u32::decode(&enc_i64(-1)).is_err());
        assert!(u32::decode(&enc_i64(i64::from(u32::MAX) + 1)).is_err());
        assert!(u64::decode(&enc_i64(-1)).is_err());
        for v in [i32::MIN, i32::MAX, 0] {
            assert_eq!(i32::decode(&enc_i64(i64::from(v))).unwrap(), v);
        }
        for v in [0u32, 1, u32::MAX] {
            assert_eq!(u32::decode(&enc_i64(i64::from(v))).unwrap(), v);
        }
        for v in [0u64, 1, u64::MAX] {
            let mut out = Vec::new();
            match v.encode(&mut out) {
                Ok(()) => assert_eq!(u64::decode(&out).unwrap(), v),
                Err(_) => assert!(v > i64::MAX as u64),
            }
        }
        // Non-finite / fractional floats cannot decode into integers.
        for v in [1.5f64, f64::NAN, f64::INFINITY, -1e30] {
            let mut out = Vec::new();
            v.encode(&mut out).unwrap();
            assert!(i64::decode(&out).is_err());
            assert!(u64::decode(&out).is_err());
        }
    }

    #[test]
    fn unit_decodes_legacy_empty_payload_and_canonical_empty_object() {
        // Canonical encoding (FhBin empty object) and legacy protocol v1
        // zero-length payload must both decode to ().
        assert!(<() as Decode>::decode(&[]).is_ok());
        assert!(<() as Decode>::decode(EMPTY_DOC).is_ok());
        let owned = <() as DecodeOwned>::decode_owned(bytes::Bytes::new());
        assert!(owned.is_ok());
        let mut canonical = Vec::new();
        ().encode(&mut canonical).unwrap();
        assert_eq!(canonical, EMPTY_DOC);
        assert!(<() as Decode>::decode(&canonical).is_ok());
    }
}
