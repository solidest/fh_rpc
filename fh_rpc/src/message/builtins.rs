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

fn encode_doc<F>(out: &mut Vec<u8>, build: F) -> Result<(), EncodeError>
where
    F: FnOnce(&mut fh_data::DocBuilder<'_>) -> Result<(), fh_data::Error>,
{
    let mut builder = fh_data::DocBuilder::new();
    build(&mut builder)?;
    let doc = builder.finish()?;
    doc.encode_fhbin_into(out)?;
    Ok(())
}

fn decode_doc<'a>(src: &'a [u8]) -> Result<fh_data::Doc<'a>, DecodeError> {
    fh_data::decode(src).map_err(DecodeError::FhBin)
}

macro_rules! int_impl {
    ($ty:ty, $as:ident, $variant:ident) => {
        impl Encode for $ty {
            fn encode(&self, out: &mut Vec<u8>) -> Result<(), EncodeError> {
                let v = *self as i64;
                encode_doc(out, |b| {
                    b.$variant(v)?;
                    Ok(())
                })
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
        encode_doc(out, |b| {
            b.bool(*self)?;
            Ok(())
        })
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
        encode_doc(out, |b| {
            b.dec(*self)?;
            Ok(())
        })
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

fn encode_borrowed_text(out: &mut Vec<u8>, text: &str) -> Result<(), EncodeError> {
    let bytes = text.as_bytes();
    let mut builder = fh_data::DocBuilder::with_source(bytes);
    builder.str_borrowed(bytes)?;
    let doc = builder.finish()?;
    out.clear();
    out.reserve(bytes.len().saturating_add(32));
    doc.encode_fhbin_into(out)?;
    Ok(())
}

fn encode_borrowed_bin(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), EncodeError> {
    let mut builder = fh_data::DocBuilder::with_source(bytes);
    builder.bytes_borrowed(bytes)?;
    let doc = builder.finish()?;
    out.clear();
    out.reserve(bytes.len().saturating_add(32));
    doc.encode_fhbin_into(out)?;
    Ok(())
}

impl Encode for String {
    fn encode(&self, out: &mut Vec<u8>) -> Result<(), EncodeError> {
        encode_borrowed_text(out, self.as_str())
    }
}

impl Encode for str {
    fn encode(&self, out: &mut Vec<u8>) -> Result<(), EncodeError> {
        encode_borrowed_text(out, self)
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
        encode_borrowed_bin(out, self.as_slice())
    }
}

impl Encode for [u8] {
    fn encode(&self, out: &mut Vec<u8>) -> Result<(), EncodeError> {
        encode_borrowed_bin(out, self)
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

    #[test]
    fn borrowed_builtin_encoding_matches_owned() {
        let s = "borrowed-text-".repeat(300);
        let mut owned = Vec::new();
        let mut b = fh_data::DocBuilder::new();
        b.str(&s).unwrap();
        let d = b.finish().unwrap();
        d.encode_fhbin_into(&mut owned).unwrap();
        let mut got = Vec::new();
        s.encode(&mut got).unwrap();
        assert_eq!(got, owned);
        assert_eq!(String::decode(&got).unwrap(), s);

        let bin: Vec<u8> = (0..4096).map(|i| (i % 251) as u8).collect();
        let mut owned_bin = Vec::new();
        let mut b = fh_data::DocBuilder::new();
        b.bytes(&bin).unwrap();
        let d = b.finish().unwrap();
        d.encode_fhbin_into(&mut owned_bin).unwrap();
        let mut got_bin = Vec::new();
        bin.encode(&mut got_bin).unwrap();
        assert_eq!(got_bin, owned_bin);
        assert_eq!(Vec::<u8>::decode(&got_bin).unwrap(), bin);
    }
}
