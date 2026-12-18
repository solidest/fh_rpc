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
    BudgetExhausted {
        requested: usize,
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
            CompressionError::BudgetExhausted { requested } => format!(
                "decompression memory budget exhausted while growing output by {requested} bytes"
            ),
        }
    }
}

/// Incremental memory-budget hook used while growing decompressed output.
/// Implementations return `false` when the reservation cannot be granted.
#[cfg_attr(
    not(any(feature = "compression-gzip", feature = "compression-zstd")),
    allow(dead_code)
)]
pub(crate) trait GrowBudget {
    fn grow(&mut self, additional: usize) -> bool;
}

#[cfg_attr(not(feature = "fuzz-support"), allow(dead_code))]
struct NoLimitBudget;

impl GrowBudget for NoLimitBudget {
    fn grow(&mut self, _additional: usize) -> bool {
        true
    }
}

/// Memory accounting for one decompression attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DecompressionPlan {
    /// Decoder workspace to reserve while decompressing (plus the compressed
    /// input length, charged separately by the caller).
    pub workspace: usize,
    /// Exact output size when the frame header declares it.
    pub expected_output: Option<usize>,
}

/// flate2's rust backend keeps a 32 KiB LZ dictionary plus three Huffman
/// tables and decoder state (measured lower bound >42,368 bytes); reserve a
/// conservative 48 KiB. The gzip header parser below performs zero heap
/// allocations (optional FEXTRA/FNAME/FCOMMENT fields are skipped in place).
const GZIP_WORKSPACE: usize = 48 * 1024;

#[cfg(feature = "compression-zstd")]
pub(crate) fn zstd_window_log_for(len: usize) -> u32 {
    if len <= 1 {
        10
    } else {
        (usize::BITS - (len - 1).leading_zeros()).clamp(10, 27)
    }
}

#[cfg(feature = "compression-zstd")]
fn zstd_dctx_size() -> usize {
    static SIZE: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *SIZE.get_or_init(|| {
        zstd::zstd_safe::DCtx::try_create()
            .map(|d| d.sizeof())
            .unwrap_or(128 * 1024)
    })
}

#[cfg(feature = "compression-zstd")]
fn zstd_max_window_bytes(max_output: usize) -> usize {
    let log = zstd_window_log_for(max_output);
    1usize.checked_shl(log).unwrap_or(usize::MAX)
}

#[cfg(feature = "compression-zstd")]
fn zstd_stream_workspace(window_size: usize) -> usize {
    let window = window_size.max(1);
    let block = window.min(128 * 1024);
    zstd_dctx_size()
        .saturating_add(window)
        .saturating_add(block.saturating_mul(3))
        .saturating_add(256)
}

/// Worst-case decoder workspace for a legal frame whose decompressed output
/// is capped at `max_output`. For gzip this is the fixed 48 KiB state. For
/// zstd the largest legal unknown-content-size frame may advertise any
/// window up to the parser's `WindowLogMax` bound derived from `max_output`,
/// so configuration validation must reserve the full streaming workspace
/// (DCtx + window + 3×min(window,128 KiB) buffers) rather than only DCtx.
pub(crate) fn max_decompression_workspace(
    algorithm: CompressionAlgorithm,
    max_output: usize,
) -> usize {
    match algorithm {
        CompressionAlgorithm::Gzip => GZIP_WORKSPACE,
        CompressionAlgorithm::Zstd => {
            #[cfg(feature = "compression-zstd")]
            {
                zstd_stream_workspace(zstd_max_window_bytes(max_output))
            }
            #[cfg(not(feature = "compression-zstd"))]
            {
                let _ = max_output;
                128 * 1024
            }
        }
    }
}

#[cfg(feature = "compression-zstd")]
#[derive(Debug, Clone, Copy)]
struct ZstdFrameInfo {
    window_size: usize,
    content_size: Option<u64>,
}

/// Strict, bounds-checked zstd frame header/block walker. It validates that
/// the input contains exactly one frame (no trailing bytes or concatenated
/// frames), extracts the declared content size, and computes the decoder
/// window size without relying on zstd error strings.
#[cfg(feature = "compression-zstd")]
fn parse_zstd_frame(input: &[u8]) -> Result<ZstdFrameInfo, CompressionError> {
    const MAGIC: u32 = 0xFD2F_B528;
    if input.len() < 5 {
        return Err(CompressionError::Decompress("truncated zstd frame".into()));
    }
    let magic = u32::from_le_bytes([input[0], input[1], input[2], input[3]]);
    if magic != MAGIC {
        return Err(CompressionError::Decompress(
            "invalid zstd frame magic".into(),
        ));
    }
    let fhd = input[4];
    if fhd & 0x18 != 0 {
        return Err(CompressionError::Decompress(
            "unsupported zstd frame header flags".into(),
        ));
    }
    let fcs_flag = fhd >> 6;
    let single_segment = (fhd >> 5) & 1 == 1;
    let checksum = (fhd >> 2) & 1 == 1;
    let dict_flag = fhd & 0x03;
    let mut pos = 5usize;
    let mut window_size = 0usize;
    if !single_segment {
        if pos >= input.len() {
            return Err(CompressionError::Decompress(
                "truncated zstd frame header".into(),
            ));
        }
        let wd = input[pos];
        pos += 1;
        let exponent = u32::from(wd >> 3);
        let mantissa = u32::from(wd & 0x07);
        let window_log = 10u32.saturating_add(exponent);
        if window_log >= 31 {
            // Larger than any configured window; report as too large below.
            window_size = usize::MAX;
        } else {
            let base = 1usize << window_log;
            let add = (base / 8).saturating_mul(mantissa as usize);
            window_size = base.saturating_add(add);
        }
    }
    let dict_len = match dict_flag {
        0 => 0,
        1 => 1,
        2 => 2,
        _ => 4,
    };
    let Some(after_dict) = pos.checked_add(dict_len) else {
        return Err(CompressionError::Decompress("zstd header overflow".into()));
    };
    if after_dict > input.len() {
        return Err(CompressionError::Decompress(
            "truncated zstd dictionary id".into(),
        ));
    }
    pos = after_dict;
    let fcs_len = match fcs_flag {
        0 => usize::from(single_segment),
        1 => 2,
        2 => 4,
        _ => 8,
    };
    let content_size = if fcs_len > 0 {
        let Some(end) = pos.checked_add(fcs_len) else {
            return Err(CompressionError::Decompress("zstd header overflow".into()));
        };
        if end > input.len() {
            return Err(CompressionError::Decompress(
                "truncated zstd frame content size".into(),
            ));
        }
        let mut raw = 0u64;
        for (i, b) in input[pos..end].iter().enumerate() {
            raw |= u64::from(*b) << (8 * i);
        }
        let value = if fcs_len == 2 { raw + 256 } else { raw };
        pos = end;
        Some(value)
    } else {
        None
    };
    if single_segment {
        let Some(cs) = content_size else {
            return Err(CompressionError::Decompress(
                "zstd single-segment frame missing content size".into(),
            ));
        };
        window_size = usize::try_from(cs).unwrap_or(usize::MAX);
    }
    let mut last_block = false;
    let mut blocks = 0usize;
    while !last_block {
        let Some(hdr_end) = pos.checked_add(3) else {
            return Err(CompressionError::Decompress("zstd block overflow".into()));
        };
        if hdr_end > input.len() {
            return Err(CompressionError::Decompress(
                "truncated zstd block header".into(),
            ));
        }
        let h = u32::from(input[pos])
            | (u32::from(input[pos + 1]) << 8)
            | (u32::from(input[pos + 2]) << 16);
        pos = hdr_end;
        last_block = h & 1 != 0;
        let block_type = (h >> 1) & 3;
        let block_size = ((h >> 3) & 0x001F_FFFF) as usize;
        if block_type == 3 {
            return Err(CompressionError::Decompress(
                "reserved zstd block type".into(),
            ));
        }
        let payload_len = if block_type == 1 { 1 } else { block_size };
        let Some(block_end) = pos.checked_add(payload_len) else {
            return Err(CompressionError::Decompress("zstd block overflow".into()));
        };
        if block_end > input.len() {
            return Err(CompressionError::Decompress(
                "truncated zstd block payload".into(),
            ));
        }
        pos = block_end;
        blocks = blocks.saturating_add(1);
        if blocks > input.len() / 3 + 2 {
            return Err(CompressionError::Decompress("zstd block loop bound".into()));
        }
    }
    if checksum {
        let Some(end) = pos.checked_add(4) else {
            return Err(CompressionError::Decompress(
                "zstd checksum overflow".into(),
            ));
        };
        if end > input.len() {
            return Err(CompressionError::Decompress(
                "truncated zstd checksum".into(),
            ));
        }
        pos = end;
    }
    if pos != input.len() {
        return Err(CompressionError::Decompress(
            "trailing data after zstd frame".into(),
        ));
    }
    Ok(ZstdFrameInfo {
        window_size,
        content_size,
    })
}

/// Compute the decoder memory reservation and, when available, the exact
/// output size for a compressed payload. Frames whose expansion limit is
/// already known to be exceeded fail with `TooLarge` before any allocation.
pub(crate) fn decompression_plan(
    algorithm: CompressionAlgorithm,
    input: &[u8],
    max_output: usize,
) -> Result<DecompressionPlan, CompressionError> {
    match algorithm {
        CompressionAlgorithm::Gzip => {
            #[cfg(feature = "compression-gzip")]
            {
                let _ = input;
                Ok(DecompressionPlan {
                    workspace: GZIP_WORKSPACE,
                    expected_output: None,
                })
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
                let info = parse_zstd_frame(input)?;
                let max_window = zstd_max_window_bytes(max_output);
                if info.window_size > max_window {
                    return Err(CompressionError::TooLarge {
                        len: info.window_size,
                        max: max_window,
                    });
                }
                if let Some(cs) = info.content_size {
                    let len = usize::try_from(cs).unwrap_or(usize::MAX);
                    if len > max_output {
                        return Err(CompressionError::TooLarge {
                            len,
                            max: max_output,
                        });
                    }
                    Ok(DecompressionPlan {
                        workspace: zstd_dctx_size().saturating_add(256),
                        expected_output: Some(len),
                    })
                } else {
                    Ok(DecompressionPlan {
                        workspace: zstd_stream_workspace(info.window_size),
                        expected_output: None,
                    })
                }
            }
            #[cfg(not(feature = "compression-zstd"))]
            {
                let _ = (input, max_output);
                Err(CompressionError::Unsupported("zstd"))
            }
        }
    }
}

#[cfg(any(feature = "compression-gzip", feature = "compression-zstd"))]
fn append_bounded(
    out: &mut Vec<u8>,
    chunk: &[u8],
    max_output: usize,
    budget: &mut dyn GrowBudget,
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
    if new_len <= out.capacity() {
        out.extend_from_slice(chunk);
        return Ok(());
    }
    let current = out.capacity();
    let mut target = if current == 0 {
        new_len.max(4096)
    } else {
        current.saturating_mul(2).max(new_len)
    };
    if target > max_output {
        target = max_output;
    }
    if target < new_len {
        target = new_len;
    }
    let delta = target.saturating_sub(current);
    if delta > 0 {
        if !budget.grow(delta) {
            return Err(CompressionError::BudgetExhausted { requested: delta });
        }
        out.try_reserve_exact(target - out.len())
            .map_err(|_| CompressionError::Decompress("output allocation failed".into()))?;
    }
    out.extend_from_slice(chunk);
    Ok(())
}

#[cfg(feature = "compression-gzip")]
fn parse_gzip_header(input: &[u8]) -> Result<usize, CompressionError> {
    const FHCRC: u8 = 0x02;
    const FEXTRA: u8 = 0x04;
    const FNAME: u8 = 0x08;
    const FCOMMENT: u8 = 0x10;
    if input.len() < 10 {
        return Err(CompressionError::Decompress("truncated gzip header".into()));
    }
    if input[0] != 0x1f || input[1] != 0x8b || input[2] != 8 {
        return Err(CompressionError::Decompress(
            "invalid gzip header magic/method".into(),
        ));
    }
    let flags = input[3];
    if flags & 0xe0 != 0 {
        return Err(CompressionError::Decompress(
            "reserved gzip header flags set".into(),
        ));
    }
    let mut pos = 10usize;
    if flags & FEXTRA != 0 {
        let Some(end_len) = pos.checked_add(2) else {
            return Err(CompressionError::Decompress("gzip header overflow".into()));
        };
        if end_len > input.len() {
            return Err(CompressionError::Decompress(
                "truncated gzip FEXTRA length".into(),
            ));
        }
        let xlen = u16::from_le_bytes([input[pos], input[pos + 1]]) as usize;
        let Some(next) = end_len.checked_add(xlen) else {
            return Err(CompressionError::Decompress("gzip header overflow".into()));
        };
        if next > input.len() {
            return Err(CompressionError::Decompress(
                "truncated gzip FEXTRA data".into(),
            ));
        }
        pos = next;
    }
    for (flag, name) in [(FNAME, "FNAME"), (FCOMMENT, "FCOMMENT")] {
        if flags & flag != 0 {
            let Some(rel) = input[pos..].iter().position(|b| *b == 0) else {
                return Err(CompressionError::Decompress(format!(
                    "unterminated gzip {name}"
                )));
            };
            pos = pos.saturating_add(rel).saturating_add(1);
        }
    }
    if flags & FHCRC != 0 {
        let Some(end) = pos.checked_add(2) else {
            return Err(CompressionError::Decompress("gzip header overflow".into()));
        };
        if end > input.len() {
            return Err(CompressionError::Decompress(
                "truncated gzip header CRC".into(),
            ));
        }
        let mut crc = flate2::Crc::new();
        crc.update(&input[..pos]);
        let expected = u16::from_le_bytes([input[pos], input[pos + 1]]);
        if (crc.sum() & 0xffff) as u16 != expected {
            return Err(CompressionError::Decompress(
                "gzip header CRC mismatch".into(),
            ));
        }
        pos = end;
    }
    Ok(pos)
}

#[cfg(feature = "compression-zstd")]
fn zstd_window_too_large(code: usize) -> bool {
    use zstd::zstd_safe::zstd_sys::ZSTD_ErrorCode;
    let window_too_large =
        (ZSTD_ErrorCode::ZSTD_error_frameParameter_windowTooLarge as usize).wrapping_neg();
    code == window_too_large
}

#[cfg(feature = "compression-zstd")]
fn zstd_error(code: usize) -> CompressionError {
    CompressionError::Decompress(format!(
        "zstd error code {code} ({})",
        zstd::zstd_safe::get_error_name(code)
    ))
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

#[cfg_attr(not(feature = "fuzz-support"), allow(dead_code))]
pub(crate) fn decompress(
    algorithm: CompressionAlgorithm,
    input: &[u8],
    max_output: usize,
) -> Result<Vec<u8>, CompressionError> {
    let mut budget = NoLimitBudget;
    decompress_with_budget(algorithm, input, max_output, &mut budget)
}

pub(crate) fn decompress_with_budget(
    algorithm: CompressionAlgorithm,
    input: &[u8],
    max_output: usize,
    budget: &mut dyn GrowBudget,
) -> Result<Vec<u8>, CompressionError> {
    match algorithm {
        CompressionAlgorithm::Gzip => {
            #[cfg(feature = "compression-gzip")]
            {
                use std::io::Read;
                let start = parse_gzip_header(input)?;
                let mut decoder = flate2::bufread::DeflateDecoder::new(&input[start..]);
                let mut out = Vec::new();
                let mut buf = [0u8; 16 * 1024];
                let mut crc = flate2::Crc::new();
                loop {
                    let n = decoder
                        .read(&mut buf)
                        .map_err(|e| CompressionError::Decompress(e.to_string()))?;
                    if n == 0 {
                        break;
                    }
                    crc.update(&buf[..n]);
                    append_bounded(&mut out, &buf[..n], max_output, budget)?;
                }
                let trailer = decoder.into_inner();
                if trailer.len() != 8 {
                    return Err(CompressionError::Decompress(format!(
                        "gzip member must end with exactly one 8-byte trailer ({} trailing bytes)",
                        trailer.len()
                    )));
                }
                let expected_crc =
                    u32::from_le_bytes([trailer[0], trailer[1], trailer[2], trailer[3]]);
                let expected_size =
                    u32::from_le_bytes([trailer[4], trailer[5], trailer[6], trailer[7]]);
                if crc.sum() != expected_crc {
                    return Err(CompressionError::Decompress("gzip CRC32 mismatch".into()));
                }
                if out.len() as u32 != expected_size {
                    return Err(CompressionError::Decompress("gzip ISIZE mismatch".into()));
                }
                Ok(out)
            }
            #[cfg(not(feature = "compression-gzip"))]
            {
                let _ = (input, max_output, budget);
                Err(CompressionError::Unsupported("gzip"))
            }
        }
        CompressionAlgorithm::Zstd => {
            #[cfg(feature = "compression-zstd")]
            {
                use zstd::zstd_safe::{
                    zstd_sys::ZSTD_ErrorCode, DCtx, DParameter, InBuffer, OutBuffer,
                };
                let info = parse_zstd_frame(input)?;
                let max_window = zstd_max_window_bytes(max_output);
                if info.window_size > max_window {
                    return Err(CompressionError::TooLarge {
                        len: info.window_size,
                        max: max_window,
                    });
                }
                let window_log = zstd_window_log_for(max_output);
                let mut dctx = DCtx::try_create().ok_or_else(|| {
                    CompressionError::Decompress("zstd context allocation failed".into())
                })?;
                dctx.set_parameter(DParameter::WindowLogMax(window_log))
                    .map_err(zstd_error)?;
                if let Some(cs) = info.content_size {
                    let expected = usize::try_from(cs).unwrap_or(usize::MAX);
                    if expected > max_output {
                        return Err(CompressionError::TooLarge {
                            len: expected,
                            max: max_output,
                        });
                    }
                    if !budget.grow(expected) {
                        return Err(CompressionError::BudgetExhausted {
                            requested: expected,
                        });
                    }
                    let mut out = Vec::new();
                    out.try_reserve_exact(expected).map_err(|_| {
                        CompressionError::Decompress("output allocation failed".into())
                    })?;
                    match dctx.decompress(&mut out, input) {
                        Ok(n) => {
                            if n != expected || out.len() != expected {
                                return Err(CompressionError::Decompress(
                                    "zstd content size mismatch".into(),
                                ));
                            }
                            return Ok(out);
                        }
                        Err(code) => {
                            if zstd_window_too_large(code) {
                                return Err(CompressionError::TooLarge {
                                    len: max_window.saturating_add(1),
                                    max: max_window,
                                });
                            }
                            if code
                                == (ZSTD_ErrorCode::ZSTD_error_dstSize_tooSmall as usize)
                                    .wrapping_neg()
                            {
                                return Err(CompressionError::TooLarge {
                                    len: expected.saturating_add(1),
                                    max: max_output,
                                });
                            }
                            return Err(zstd_error(code));
                        }
                    }
                }
                // Unknown content size: stream into bounded, incrementally
                // charged output. The frame header/block walker already
                // validated exact length and single-frame framing.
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
                                append_bounded(&mut out, &chunk[..produced], max_output, budget)?;
                            }
                            if hint == 0 {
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
                                    len: max_window.saturating_add(1),
                                    max: max_window,
                                });
                            }
                            return Err(zstd_error(code));
                        }
                    }
                }
                Ok(out)
            }
            #[cfg(not(feature = "compression-zstd"))]
            {
                let _ = (input, max_output, budget);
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

    #[cfg(feature = "compression-gzip")]
    #[test]
    fn gzip_rejects_truncated_trailing_and_multimember_input() {
        let data = b"gzip strict framing payload ".repeat(256);
        let compressed = compress(CompressionAlgorithm::Gzip, &data).unwrap();
        assert_eq!(
            decompress(CompressionAlgorithm::Gzip, &compressed, data.len()).unwrap(),
            data
        );
        for cut in [1usize, 4, 8, 12, compressed.len() / 2, compressed.len() - 1] {
            let err = decompress(CompressionAlgorithm::Gzip, &compressed[..cut], data.len())
                .expect_err("truncated gzip must fail");
            assert!(
                matches!(err, CompressionError::Decompress(_)),
                "unexpected error for cut {cut}: {err:?}"
            );
        }
        let mut trailing = compressed.clone();
        trailing.extend_from_slice(b"trailing-garbage");
        assert!(matches!(
            decompress(CompressionAlgorithm::Gzip, &trailing, data.len()),
            Err(CompressionError::Decompress(_))
        ));
        let mut two_members = compressed.clone();
        two_members.extend_from_slice(&compressed);
        assert!(matches!(
            decompress(CompressionAlgorithm::Gzip, &two_members, data.len() * 2),
            Err(CompressionError::Decompress(_))
        ));
    }

    #[cfg(feature = "compression-zstd")]
    #[test]
    fn zstd_strict_frame_framing_and_error_classification() {
        use std::io::Write;

        let data = b"zstd strict framing payload ".repeat(256);
        let compressed = compress(CompressionAlgorithm::Zstd, &data).unwrap();
        assert_eq!(
            decompress(CompressionAlgorithm::Zstd, &compressed, data.len()).unwrap(),
            data
        );
        for cut in [0usize, 1, 4, 5, compressed.len() / 2, compressed.len() - 1] {
            let err = decompress(CompressionAlgorithm::Zstd, &compressed[..cut], data.len())
                .expect_err("truncated zstd must fail");
            assert!(
                matches!(err, CompressionError::Decompress(_)),
                "unexpected error for cut {cut}: {err:?}"
            );
        }
        let mut trailing = compressed.clone();
        trailing.extend_from_slice(b"x");
        assert!(matches!(
            decompress(CompressionAlgorithm::Zstd, &trailing, 64 * 1024),
            Err(CompressionError::Decompress(_))
        ));
        let mut two_frames = compressed.clone();
        two_frames.extend_from_slice(&compressed);
        assert!(matches!(
            decompress(CompressionAlgorithm::Zstd, &two_frames, 64 * 1024),
            Err(CompressionError::Decompress(_))
        ));
        // Reserved frame-header bit / reserved block type are malformed
        // (`Decompress`), not classified as `TooLarge`.
        let mut reserved_flag = compressed.clone();
        reserved_flag[4] |= 0x08;
        assert!(matches!(
            decompress(CompressionAlgorithm::Zstd, &reserved_flag, 64 * 1024),
            Err(CompressionError::Decompress(_))
        ));
        let mut reserved_block = compressed.clone();
        let fhd = reserved_block[4];
        let single_segment = (fhd >> 5) & 1 == 1;
        let fcs_flag = fhd >> 6;
        let dict_flag = fhd & 0x03;
        let mut pos = 5usize;
        if !single_segment {
            pos += 1;
        }
        pos += match dict_flag {
            0 => 0,
            1 => 1,
            2 => 2,
            _ => 4,
        };
        pos += match fcs_flag {
            0 => usize::from(single_segment),
            1 => 2,
            2 => 4,
            _ => 8,
        };
        assert!(
            reserved_block.len() > pos + 2,
            "frame header unexpectedly long"
        );
        // Set block type bits (bits 1..2) to 3 (reserved).
        reserved_block[pos] = (reserved_block[pos] & !0x06) | 0x06;
        assert!(matches!(
            decompress(CompressionAlgorithm::Zstd, &reserved_block, 64 * 1024),
            Err(CompressionError::Decompress(_))
        ));
        // Structured error-code classification is exact: `windowTooLarge`
        // maps to TooLarge while unrelated parameter errors do not.
        {
            use zstd::zstd_safe::zstd_sys::ZSTD_ErrorCode;
            let window_code =
                (ZSTD_ErrorCode::ZSTD_error_frameParameter_windowTooLarge as usize).wrapping_neg();
            let unsupported_code =
                (ZSTD_ErrorCode::ZSTD_error_frameParameter_unsupported as usize).wrapping_neg();
            assert!(zstd_window_too_large(window_code));
            assert!(!zstd_window_too_large(unsupported_code));
        }
        // Unknown-content-size streaming frame with a tiny window and high
        // expansion ratio: output must stop at max_output.
        let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 1).unwrap();
        encoder
            .set_parameter(zstd::zstd_safe::CParameter::WindowLog(10))
            .unwrap();
        let bomb = vec![b'a'; 512 * 1024];
        encoder.write_all(&bomb).unwrap();
        let stream_frame = encoder.finish().unwrap();
        let info = parse_zstd_frame(&stream_frame).unwrap();
        assert!(info.content_size.is_none());
        assert_eq!(info.window_size, 1024);
        let plan =
            decompression_plan(CompressionAlgorithm::Zstd, &stream_frame, 512 * 1024).unwrap();
        assert_eq!(plan.expected_output, None);
        assert!(plan.workspace >= zstd_stream_workspace(1024));
        {
            // Streaming initialization allocates inBuff+outBuff inside the
            // DCtx; the plan must cover the real runtime sizeof(DCtx).
            use zstd::zstd_safe::{DCtx, DParameter, InBuffer, OutBuffer};
            let mut dctx = DCtx::try_create().unwrap();
            dctx.set_parameter(DParameter::WindowLogMax(zstd_window_log_for(512 * 1024)))
                .unwrap();
            let mut in_buf = InBuffer::around(&stream_frame);
            let mut chunk = [0u8; 1024];
            let mut out_buf = OutBuffer::around(&mut chunk[..]);
            let _ = dctx.decompress_stream(&mut out_buf, &mut in_buf).unwrap();
            assert!(
                dctx.sizeof() <= plan.workspace,
                "zstd runtime workspace {} exceeds planned {}",
                dctx.sizeof(),
                plan.workspace
            );
            assert!(zstd_dctx_size() > 65_536);
        }
        assert!(matches!(
            decompress(CompressionAlgorithm::Zstd, &stream_frame, 64 * 1024),
            Err(CompressionError::TooLarge { .. })
        ));
        let ok = decompress(CompressionAlgorithm::Zstd, &stream_frame, 512 * 1024).unwrap();
        assert_eq!(ok, bomb);
    }

    #[cfg(any(feature = "compression-gzip", feature = "compression-zstd"))]
    #[test]
    fn append_bounded_grows_geometrically_and_charges_budget() {
        struct CountingBudget {
            calls: usize,
            charged: usize,
            cap: usize,
        }
        impl GrowBudget for CountingBudget {
            fn grow(&mut self, additional: usize) -> bool {
                if self.charged.saturating_add(additional) > self.cap {
                    return false;
                }
                self.calls += 1;
                self.charged += additional;
                true
            }
        }
        let mut budget = CountingBudget {
            calls: 0,
            charged: 0,
            cap: usize::MAX,
        };
        let chunk = vec![0x5a_u8; 16 * 1024];
        let mut out = Vec::new();
        let max = 1024 * 1024;
        for _ in 0..(max / chunk.len()) {
            append_bounded(&mut out, &chunk, max, &mut budget).unwrap();
        }
        assert_eq!(out.len(), max);
        assert!(
            budget.calls <= 16,
            "exact 16 KiB chunks caused {} reallocations",
            budget.calls
        );
        assert!(out.capacity() <= max);
        // Once the limit is reached, another byte fails as TooLarge without
        // charging; a tight budget fails as BudgetExhausted without mutation.
        assert!(matches!(
            append_bounded(&mut out, b"x", max, &mut budget),
            Err(CompressionError::TooLarge { .. })
        ));
        let mut out = Vec::new();
        let mut tight = CountingBudget {
            calls: 0,
            charged: 0,
            cap: 1024,
        };
        assert!(matches!(
            append_bounded(&mut out, &vec![0u8; 8192], 8192, &mut tight),
            Err(CompressionError::BudgetExhausted { .. })
        ));
        assert!(out.is_empty());
    }

    #[cfg(feature = "compression-gzip")]
    #[test]
    fn gzip_skips_optional_header_fields_without_allocations() {
        // Build a valid gzip member with FEXTRA + FNAME + FCOMMENT fields and
        // recomputed CRC32/ISIZE trailer from compress().
        let data = b"optional header fields payload".repeat(64);
        let base = compress(CompressionAlgorithm::Gzip, &data).unwrap();
        assert_eq!(&base[..2], &[0x1f, 0x8b]);
        let deflate_start = 10usize;
        // Header with FLG = FEXTRA|FNAME|FCOMMENT = 0x1c.
        let mut custom = Vec::new();
        custom.extend_from_slice(&base[..deflate_start]);
        custom[3] = 0x1c;
        custom.extend_from_slice(&3u16.to_le_bytes());
        custom.extend_from_slice(b"xyz");
        custom.extend_from_slice(b"name.bin\0");
        custom.extend_from_slice(b"comment\0");
        // Deflate stream + trailer unchanged from base.
        custom.extend_from_slice(&base[deflate_start..]);
        assert_eq!(
            decompress(CompressionAlgorithm::Gzip, &custom, data.len()).unwrap(),
            data
        );
        // Reserved header flag and truncated optional field are rejected.
        let mut reserved = custom.clone();
        reserved[3] |= 0x20;
        assert!(matches!(
            decompress(CompressionAlgorithm::Gzip, &reserved, data.len()),
            Err(CompressionError::Decompress(_))
        ));
        let mut truncated = custom.clone();
        truncated.truncate(12);
        assert!(matches!(
            decompress(CompressionAlgorithm::Gzip, &truncated, data.len()),
            Err(CompressionError::Decompress(_))
        ));
        // Workspace accounts flate2 InflateState (>42,368 bytes) rather than
        // the previous under-estimated 40 KiB.
        let plan = decompression_plan(CompressionAlgorithm::Gzip, &base, data.len()).unwrap();
        assert!(plan.workspace >= 48 * 1024);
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
