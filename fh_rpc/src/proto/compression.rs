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

#[cfg(feature = "compression-zstd")]
fn zstd_window_log_for(len: usize) -> u32 {
    if len <= 1 {
        10
    } else {
        (usize::BITS - (len - 1).leading_zeros()).clamp(10, 27)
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
                // Bound the encoder window to the input size (10..=27) so a
                // tiny payload cannot advertise a large decoder window.
                let window_log = zstd_window_log_for(input.len());
                let mut compressor = zstd::bulk::Compressor::new(1)
                    .map_err(|e| CompressionError::Compress(e.to_string()))?;
                compressor
                    .set_parameter(zstd::zstd_safe::CParameter::WindowLog(window_log))
                    .map_err(|e| CompressionError::Compress(format!("zstd window log: {e:?}")))?;
                compressor
                    .compress(input)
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
                use std::io::{BufReader, Read};
                // Bound the zstd window allocation to the configured output
                // limit (clamped to the format's 10..=27 range) instead of
                // accepting the decoder default of up to 128 MiB.
                let window_log = zstd_window_log_for(max_output);
                let mut dctx = zstd::zstd_safe::DCtx::try_create().ok_or_else(|| {
                    CompressionError::Decompress("zstd context allocation failed".into())
                })?;
                dctx.set_parameter(zstd::zstd_safe::DParameter::WindowLogMax(window_log))
                    .map_err(|e| {
                        CompressionError::Decompress(format!("zstd window limit failed: {e:?}"))
                    })?;
                let reader = BufReader::new(input);
                let decoder = zstd::stream::read::Decoder::with_context(reader, &mut dctx);
                let mut limited = decoder.take(max_output.saturating_add(1) as u64);
                let mut out = Vec::new();
                limited.read_to_end(&mut out).map_err(|e| {
                    let msg = e.to_string();
                    if msg.contains("too much memory")
                        || msg.contains("windowTooLarge")
                        || msg.contains("Window")
                    {
                        CompressionError::TooLarge {
                            len: max_output.saturating_add(1),
                            max: max_output,
                        }
                    } else {
                        CompressionError::Decompress(msg)
                    }
                })?;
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
    #[test]
    fn decompression_bounds_highly_expanding_payloads() {
        #[cfg(feature = "compression-gzip")]
        {
            let data = vec![b'a'; 2 * 1024 * 1024];
            let compressed = compress(CompressionAlgorithm::Gzip, &data).unwrap();
            assert!(matches!(
                decompress(CompressionAlgorithm::Gzip, &compressed, 64 * 1024),
                Err(CompressionError::TooLarge { .. })
            ));
        }
        #[cfg(feature = "compression-zstd")]
        {
            let data = vec![b'a'; 2 * 1024 * 1024];
            let compressed = compress(CompressionAlgorithm::Zstd, &data).unwrap();
            assert!(matches!(
                decompress(CompressionAlgorithm::Zstd, &compressed, 64 * 1024),
                Err(CompressionError::TooLarge { .. })
            ));
            // Correct limit round-trips.
            let ok = decompress(CompressionAlgorithm::Zstd, &compressed, data.len()).unwrap();
            assert_eq!(ok, data);
        }
    }
}
