//! Optional strongly-typed message helper layer for `fh_rpc`.
//!
//! `fh_rpc_typed` is a separate, optional crate. It does not add an IDL,
//! code-generation toolchain or any public API to the core `fh_rpc` crate.
//! User types derive serde's `Serialize`/`Deserialize` and are wrapped in
//! [`Typed<T>`], which implements the core `Encode`/`Decode`/`DecodeOwned`
//! traits over fh_data's FhBin v2 encoding.
//!
//! The wrapper is transparent on the wire: [`Typed::encode`] produces exactly
//! the same FhBin bytes as [`fh_rpc::Serde`]. Conversion to/from
//! [`fh_rpc::DocBuf`] reuses those FhBin bytes and validates the document, but
//! is not allocation-free: serde serialization/deserialization and document
//! validation allocate as in the underlying `Serde<T>` adapter.
//!
//! ```
//! use fh_rpc_typed::{Deserialize, Serialize, Typed};
//!
//! #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
//! struct Request {
//!     id: u64,
//!     tags: Vec<String>,
//!     note: Option<String>,
//! }
//!
//! let req = Typed(Request {
//!     id: 7,
//!     tags: vec!["a".into(), "b".into()],
//!     note: Some("hello".into()),
//! });
//! let mut bytes = Vec::new();
//! fh_rpc::Encode::encode(&req, &mut bytes).unwrap();
//! let decoded: Typed<Request> =
//!     fh_rpc::Decode::decode(&bytes).unwrap();
//! assert_eq!(decoded.0, req.0);
//! ```

#![forbid(unsafe_code)]

use std::fmt;
use std::ops::{Deref, DerefMut};

use bytes::Bytes;
use fh_rpc::message::OwnedPayload;
use fh_rpc::{Decode, DecodeError, DecodeOwned, DocBuf, Encode, EncodeError, Serde};
use serde::de::DeserializeOwned;

/// Re-export of serde's derive macros (traits and derive macros).
pub use serde::{Deserialize, Serialize};

/// Wrapper turning a serde type into an `fh_rpc` message.
///
/// Implements `Encode`, `Decode`, `DecodeOwned` (and therefore
/// `ServerMessage` through the blanket impl) with the same FhBin v2 bytes as
/// `fh_rpc::Serde<T>`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Typed<T>(pub T);

impl<T> Typed<T> {
    pub fn new(value: T) -> Self {
        Typed(value)
    }

    pub fn into_inner(self) -> T {
        self.0
    }

    /// Borrow the inner value.
    pub fn inner(&self) -> &T {
        &self.0
    }

    /// Mutably borrow the inner value.
    pub fn inner_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

impl<T> From<T> for Typed<T> {
    fn from(value: T) -> Self {
        Typed(value)
    }
}

impl<T> Deref for Typed<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T> DerefMut for Typed<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

impl<T: Serialize> Encode for Typed<T> {
    fn encode(&self, out: &mut Vec<u8>) -> Result<(), EncodeError> {
        Serde(&self.0).encode(out)
    }
}

impl<'de, T: DeserializeOwned> Decode<'de> for Typed<T> {
    fn decode(src: &'de [u8]) -> Result<Self, DecodeError> {
        Serde::<T>::decode(src).map(|s| Typed(s.0))
    }
}

impl<T: DeserializeOwned> DecodeOwned for Typed<T> {
    fn decode_owned(src: Bytes) -> Result<Self, DecodeError> {
        Serde::<T>::decode_owned(src).map(|s| Typed(s.0))
    }

    fn decode_owned_payload(src: OwnedPayload) -> Result<Self, DecodeError> {
        Serde::<T>::decode_owned_payload(src).map(|s| Typed(s.0))
    }
}

impl<T: Serialize> Typed<T> {
    /// Encode into FhBin bytes using a fresh buffer.
    pub fn to_bytes(&self) -> Result<Vec<u8>, EncodeError> {
        let mut out = Vec::new();
        self.encode(&mut out)?;
        Ok(out)
    }

    /// Encode to FhBin bytes and wrap them in a validated `DocBuf`.
    ///
    /// This reuses the same encoding as [`fh_rpc::Serde`] and validates the
    /// resulting FhBin document; it is a copy/validation boundary, not a
    /// zero-allocation conversion.
    pub fn to_docbuf(&self) -> Result<DocBuf, EncodeError> {
        let bytes = self.to_bytes()?;
        DocBuf::from_vec(bytes).map_err(|e| match e {
            DecodeError::FhBin(e) => EncodeError::FhBin(e),
            other => EncodeError::Other(other.to_string()),
        })
    }

    /// Encode directly into an existing byte buffer (same FhBin bytes as
    /// [`Encode::encode`]).
    pub fn encode_doc(&self, out: &mut Vec<u8>) -> Result<(), EncodeError> {
        self.encode(out)
    }
}

impl<T: DeserializeOwned> Typed<T> {
    /// Decode from raw FhBin bytes.
    pub fn from_bytes(src: &[u8]) -> Result<Self, DecodeError> {
        <Self as Decode>::decode(src)
    }

    /// Decode from an existing `DocBuf`'s validated FhBin bytes. The serde
    /// adapter still decodes the fh_data document to deserialize `T`.
    pub fn from_docbuf(doc: &DocBuf) -> Result<Self, DecodeError> {
        <Self as Decode>::decode(doc.as_bytes())
    }
}

/// Error returned by convenience conversions.
#[derive(Debug)]
pub enum TypedError {
    Encode(EncodeError),
    Decode(DecodeError),
}

impl fmt::Display for TypedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TypedError::Encode(e) => write!(f, "encode error: {e}"),
            TypedError::Decode(e) => write!(f, "decode error: {e}"),
        }
    }
}

impl std::error::Error for TypedError {}

impl From<EncodeError> for TypedError {
    fn from(e: EncodeError) -> Self {
        TypedError::Encode(e)
    }
}

impl From<DecodeError> for TypedError {
    fn from(e: DecodeError) -> Self {
        TypedError::Decode(e)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Debug, PartialEq, Serialize, serde::Deserialize)]
    struct Address {
        city: String,
        zip: Option<u32>,
    }

    #[derive(Clone, Debug, PartialEq, Serialize, serde::Deserialize)]
    enum Kind {
        A,
        B(u32),
        C { name: String, flag: bool },
    }

    #[derive(Clone, Debug, PartialEq, Serialize, serde::Deserialize)]
    struct Request {
        id: u64,
        addr: Address,
        kinds: Vec<Kind>,
        note: Option<String>,
    }

    fn sample() -> Request {
        Request {
            id: 42,
            addr: Address {
                city: "Paris".into(),
                zip: None,
            },
            kinds: vec![
                Kind::A,
                Kind::B(7),
                Kind::C {
                    name: "x".into(),
                    flag: true,
                },
            ],
            note: Some("nested".into()),
        }
    }

    #[test]
    fn typed_roundtrip_nested_enum_option() {
        let req = Typed(sample());
        let bytes = req.to_bytes().unwrap();
        let decoded: Typed<Request> = Typed::from_bytes(&bytes).unwrap();
        assert_eq!(decoded.0, req.0);
    }

    #[test]
    fn typed_encoding_matches_serde_adapter_byte_for_byte() {
        let req = sample();
        let typed = Typed(&req).to_bytes().unwrap();
        let mut via_serde = Vec::new();
        Serde(&req).encode(&mut via_serde).unwrap();
        assert_eq!(typed, via_serde);
        // Deterministic across repeated encodings.
        assert_eq!(typed, Typed(&req).to_bytes().unwrap());
    }

    #[test]
    fn typed_docbuf_conversion_roundtrip() {
        let req = Typed(sample());
        let doc = req.to_docbuf().unwrap();
        assert_eq!(doc.as_bytes(), req.to_bytes().unwrap().as_slice());
        let back = Typed::<Request>::from_docbuf(&doc).unwrap();
        assert_eq!(back.0, req.0);
    }

    #[test]
    fn typed_decode_error_on_malformed_input() {
        assert!(Typed::<Request>::from_bytes(&[]).is_err());
        assert!(Typed::<Request>::from_bytes(&[0xff, 0xff, 0xff]).is_err());
        // Valid FhBin, wrong shape for Request.
        let wrong = Typed(5u32).to_bytes().unwrap();
        assert!(Typed::<Request>::from_bytes(&wrong).is_err());
    }

    #[test]
    fn option_none_and_empty_collections_roundtrip() {
        let req = Typed(Request {
            id: 0,
            addr: Address {
                city: String::new(),
                zip: Some(12345),
            },
            kinds: Vec::new(),
            note: None,
        });
        let bytes = req.to_bytes().unwrap();
        let back: Typed<Request> = Typed::from_bytes(&bytes).unwrap();
        assert_eq!(back.0, req.0);
    }
}
