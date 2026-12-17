//! Optional payload compression (gzip / zstd) negotiated via the TCP preface.
//! Only MESSAGE and STATUS stream-frame payloads are compressed; PREAMBLE and
//! mux control frames are never compressed.

use crate::config::CompressionAlgorithm;

#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(dead_code)]
pub(crate) enum CompressionError {
    #[allow(dead_code)]
    Unsupported(&'static str),
    Compress(String),
    Decompress(String),
    TooLarge {
        len: usize,
        max: usize,
    },
}

impl CompressionError {
    pub(crate) fn message(&self) -> String {
        match self {
            CompressionError::Unsupported(alg) => {
                format!("compression algorithm '{alg}' is not enabled")
            }
            CompressionError::Compress(e) => format!("compression failed: {e}"),
            CompressionError::Decompress(e) => format!("decompression failed: {e}"),
            CompressionError::TooLarge { len, max } => {
                format!("decompressed payload length {len} exceeds limit {max}")
            }
        }
    }
}

pub(crate) fn compress(
    algorithm: CompressionAlgorithm,
    input: &[u8],
) -> Result<Vec<u8>, CompressionError> {
    match algorithm {
        CompressionAlgorithm::Gzip => {
            #[cfg(feature = "compression-gzip")]
            {
                use std::io::Write;
                let mut encoder =
                    flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
                encoder
                    .write_all(input)
                    .map_err(|e| CompressionError::Compress(e.to_string()))?;
                encoder
                    .finish()
                    .map_err(|e| CompressionError::Compress(e.to_string()))
            }
            #[cfg(not(feature = "compression-gzip"))]
            {
                let _ = input;
                Err(CompressionError::Unsupported("gzip"))
            }
        }
        CompressionAlgorithm::Zstd => {
            #[cfg(feature = "compression-zstd")]
            {
                zstd::stream::encode_all(input, 1)
                    .map_err(|e| CompressionError::Compress(e.to_string()))
            }
            #[cfg(not(feature = "compression-zstd"))]
            {
                let _ = input;
                Err(CompressionError::Unsupported("zstd"))
            }
        }
    }
}

pub(crate) fn decompress(
    algorithm: CompressionAlgorithm,
    input: &[u8],
    max_output: usize,
) -> Result<Vec<u8>, CompressionError> {
    match algorithm {
        CompressionAlgorithm::Gzip => {
            #[cfg(feature = "compression-gzip")]
            {
                use std::io::Read;
                let decoder = flate2::read::GzDecoder::new(input);
                let mut limited = decoder.take(max_output.saturating_add(1) as u64);
                let mut out = Vec::new();
                limited
                    .read_to_end(&mut out)
                    .map_err(|e| CompressionError::Decompress(e.to_string()))?;
                if out.len() > max_output {
                    return Err(CompressionError::TooLarge {
                        len: out.len(),
                        max: max_output,
                    });
                }
                Ok(out)
            }
            #[cfg(not(feature = "compression-gzip"))]
            {
                let _ = (input, max_output);
                Err(CompressionError::Unsupported("gzip"))
            }
        }
        CompressionAlgorithm::Zstd => {
            #[cfg(feature = "compression-zstd")]
            {
                use std::io::Read;
                let decoder = zstd::stream::read::Decoder::new(input)
                    .map_err(|e| CompressionError::Decompress(e.to_string()))?;
                let mut limited = decoder.take(max_output.saturating_add(1) as u64);
                let mut out = Vec::new();
                limited
                    .read_to_end(&mut out)
                    .map_err(|e| CompressionError::Decompress(e.to_string()))?;
                if out.len() > max_output {
                    return Err(CompressionError::TooLarge {
                        len: out.len(),
                        max: max_output,
                    });
                }
                Ok(out)
            }
            #[cfg(not(feature = "compression-zstd"))]
            {
                let _ = (input, max_output);
                Err(CompressionError::Unsupported("zstd"))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip(alg: CompressionAlgorithm) -> bool {
        if !alg.feature_enabled() {
            return false;
        }
        let data = b"hello compression test payload hello compression test payload".repeat(8);
        let compressed = compress(alg, &data).unwrap();
        assert!(compressed.len() < data.len());
        let decoded = decompress(alg, &compressed, data.len()).unwrap();
        assert_eq!(decoded, data);
        assert!(matches!(
            decompress(alg, &compressed, 8),
            Err(CompressionError::TooLarge { .. })
        ));
        assert!(matches!(
            decompress(alg, b"not a compressed stream", 1024),
            Err(CompressionError::Decompress(_))
        ));
        true
    }

    #[test]
    fn compression_roundtrips_and_rejects_malformed_or_oversize() {
        #[cfg(feature = "compression-gzip")]
        assert!(roundtrip(CompressionAlgorithm::Gzip));
        #[cfg(feature = "compression-zstd")]
        assert!(roundtrip(CompressionAlgorithm::Zstd));
        #[cfg(not(any(feature = "compression-gzip", feature = "compression-zstd")))]
        {
            let _ = roundtrip;
        }
    }
}
