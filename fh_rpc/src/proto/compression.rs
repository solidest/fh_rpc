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
pub(crate) fn zstd_window_log_for(len: usize) -> u32 {
    if len <= 1 {
        10
    } else {
        (usize::BITS - (len - 1).leading_zeros()).clamp(10, 27)
    }
}

/// Conservative decoder workspace/output overhead (in bytes) charged against
/// the connection receive memory budget while decompressing a payload of at
/// most `max_output` bytes.
pub(crate) fn decompression_workspace(algorithm: CompressionAlgorithm, max_output: usize) -> usize {
    match algorithm {
        CompressionAlgorithm::Gzip => {
            #[cfg(feature = "compression-gzip")]
            {
                64usize.saturating_mul(1024).max(max_output / 8)
            }
            #[cfg(not(feature = "compression-gzip"))]
            {
                let _ = max_output;
                0
            }
        }
        CompressionAlgorithm::Zstd => {
            #[cfg(feature = "compression-zstd")]
            {
                let log = zstd_window_log_for(max_output);
                1usize.checked_shl(log).unwrap_or(usize::MAX)
            }
            #[cfg(not(feature = "compression-zstd"))]
            {
                let _ = max_output;
                0
            }
        }
    }
}

/// Push decompressed bytes while keeping output length bounded and avoiding
/// over-allocation beyond the caller's limit.
#[cfg(any(feature = "compression-gzip", feature = "compression-zstd"))]
fn push_bounded(
    out: &mut Vec<u8>,
    chunk: &[u8],
    max_output: usize,
) -> Result<(), CompressionError> {
    let Some(new_len) = out.len().checked_add(chunk.len()) else {
        return Err(CompressionError::TooLarge {
            len: usize::MAX,
            max: max_output,
        });
    };
    if new_len > max_output {
        return Err(CompressionError::TooLarge {
            len: new_len,
            max: max_output,
        });
    }
    out.try_reserve_exact(chunk.len())
        .map_err(|_| CompressionError::Decompress("output allocation failed".into()))?;
    out.extend_from_slice(chunk);
    Ok(())
}

#[cfg(feature = "compression-zstd")]
fn zstd_window_too_large(code: usize) -> bool {
    use zstd::zstd_safe::zstd_sys::ZSTD_ErrorCode;
    let window_too_large =
        (ZSTD_ErrorCode::ZSTD_error_frameParameter_windowTooLarge as usize).wrapping_neg();
    let window_unsupported =
        (ZSTD_ErrorCode::ZSTD_error_frameParameter_unsupported as usize).wrapping_neg();
    code == window_too_large || code == window_unsupported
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
                let mut decoder = flate2::read::GzDecoder::new(input);
                let mut out = Vec::new();
                let mut buf = [0u8; 16 * 1024];
                loop {
                    let n = decoder
                        .read(&mut buf)
                        .map_err(|e| CompressionError::Decompress(e.to_string()))?;
                    if n == 0 {
                        break;
                    }
                    push_bounded(&mut out, &buf[..n], max_output)?;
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
                use zstd::zstd_safe::{
                    zstd_sys::ZSTD_ErrorCode, DCtx, DParameter, InBuffer, OutBuffer,
                };
                // Bound the zstd window allocation to the configured output
                // limit (clamped to the format's 10..=27 range) instead of
                // accepting the decoder default of up to 128 MiB.
                let window_log = zstd_window_log_for(max_output);
                let mut dctx = DCtx::try_create().ok_or_else(|| {
                    CompressionError::Decompress("zstd context allocation failed".into())
                })?;
                dctx.set_parameter(DParameter::WindowLogMax(window_log))
                    .map_err(|code| {
                        CompressionError::Decompress(format!(
                            "zstd window limit failed: {}",
                            zstd::zstd_safe::get_error_name(code)
                        ))
                    })?;
                let mut in_buf = InBuffer::around(input);
                let mut out = Vec::new();
                let mut chunk = [0u8; 16 * 1024];
                loop {
                    let mut out_buf = OutBuffer::around(&mut chunk[..]);
                    let before_in = in_buf.pos;
                    match dctx.decompress_stream(&mut out_buf, &mut in_buf) {
                        Ok(hint) => {
                            let produced = out_buf.pos();
                            if produced > 0 {
                                push_bounded(&mut out, &chunk[..produced], max_output)?;
                            }
                            if hint == 0 {
                                // Frame decoded. Reject unread trailing data
                                // (a single stream frame carries one zstd frame).
                                if in_buf.pos < input.len() {
                                    return Err(CompressionError::Decompress(
                                        "trailing data after zstd frame".into(),
                                    ));
                                }
                                break;
                            }
                            if produced == 0 && in_buf.pos == before_in {
                                return Err(CompressionError::Decompress(
                                    "truncated zstd frame".into(),
                                ));
                            }
                        }
                        Err(code) => {
                            if zstd_window_too_large(code) {
                                return Err(CompressionError::TooLarge {
                                    len: max_output.saturating_add(1),
                                    max: max_output,
                                });
                            }
                            if code
                                == (ZSTD_ErrorCode::ZSTD_error_dstSize_tooSmall as usize)
                                    .wrapping_neg()
                            {
                                return Err(CompressionError::TooLarge {
                                    len: max_output.saturating_add(1),
                                    max: max_output,
                                });
                            }
                            return Err(CompressionError::Decompress(format!(
                                "zstd error code {code} ({})",
                                zstd::zstd_safe::get_error_name(code)
                            )));
                        }
                    }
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
    #[cfg(feature = "compression-zstd")]
    #[test]
    fn zstd_window_limit_uses_structured_error_code() {
        // A frame advertising a 1 MiB window must be rejected as TooLarge when
        // the configured output limit only allows a 64 KiB window, regardless
        // of whether error strings are compiled into libzstd (thin builds).
        let data = vec![b'a'; 1024 * 1024];
        let mut compressor = zstd::bulk::Compressor::new(1).unwrap();
        compressor
            .set_parameter(zstd::zstd_safe::CParameter::WindowLog(20))
            .unwrap();
        let compressed = compressor.compress(&data).unwrap();
        assert!(matches!(
            decompress(CompressionAlgorithm::Zstd, &compressed, 64 * 1024),
            Err(CompressionError::TooLarge { .. })
        ));
        // Malformed input remains a plain Decompress error (not TooLarge).
        assert!(matches!(
            decompress(CompressionAlgorithm::Zstd, b"not a zstd frame", 64 * 1024),
            Err(CompressionError::Decompress(_))
        ));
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
