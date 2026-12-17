//! Optional compression payload-ratio and codec throughput probe (BENCHMARKS).
//! Run with `cargo run --release --all-features --example compression_probe`.

#[cfg(any(feature = "compression-gzip", feature = "compression-zstd"))]
use std::time::Instant;

#[cfg(any(feature = "compression-gzip", feature = "compression-zstd"))]
fn payload(size: usize) -> Vec<u8> {
    let pattern = b"fh_rpc compressible payload example-0123456789 ";
    let mut out = Vec::with_capacity(size);
    while out.len() < size {
        let take = (size - out.len()).min(pattern.len());
        out.extend_from_slice(&pattern[..take]);
    }
    out
}

#[cfg(feature = "compression-gzip")]
fn probe_gzip() {
    use std::io::{Read, Write};
    for size in [16 * 1024usize, 64 * 1024] {
        let data = payload(size);
        let mut compressed = Vec::new();
        let start = Instant::now();
        for _ in 0..100 {
            let mut enc = flate2::write::GzEncoder::new(
                Vec::with_capacity(data.len()),
                flate2::Compression::default(),
            );
            enc.write_all(&data).unwrap();
            compressed = enc.finish().unwrap();
        }
        let comp_ms = start.elapsed().as_secs_f64() * 1000.0 / 100.0;
        let start = Instant::now();
        let mut out = Vec::new();
        for _ in 0..100 {
            let mut dec = flate2::read::GzDecoder::new(&compressed[..]);
            out.clear();
            dec.read_to_end(&mut out).unwrap();
        }
        let dec_ms = start.elapsed().as_secs_f64() * 1000.0 / 100.0;
        assert_eq!(out, data);
        println!(
            "gzip {size}B: compressed={}B ratio={:.2}% compress={:.1}us ({:.1} MB/s) decompress={:.1}us ({:.1} MB/s)",
            compressed.len(),
            100.0 * compressed.len() as f64 / data.len() as f64,
            comp_ms * 1000.0,
            data.len() as f64 / 1e6 / (comp_ms / 1000.0),
            dec_ms * 1000.0,
            data.len() as f64 / 1e6 / (dec_ms / 1000.0),
        );
    }
}

#[cfg(feature = "compression-zstd")]
fn probe_zstd() {
    use std::io::Read;
    for size in [16 * 1024usize, 64 * 1024] {
        let data = payload(size);
        let mut compressed = Vec::new();
        let start = Instant::now();
        for _ in 0..100 {
            compressed = zstd::stream::encode_all(&data[..], 1).unwrap();
        }
        let comp_ms = start.elapsed().as_secs_f64() * 1000.0 / 100.0;
        let start = Instant::now();
        let mut out = Vec::new();
        for _ in 0..100 {
            let mut dec = zstd::stream::read::Decoder::new(&compressed[..]).unwrap();
            out.clear();
            dec.read_to_end(&mut out).unwrap();
        }
        let dec_ms = start.elapsed().as_secs_f64() * 1000.0 / 100.0;
        assert_eq!(out, data);
        println!(
            "zstd {size}B: compressed={}B ratio={:.2}% compress={:.1}us ({:.1} MB/s) decompress={:.1}us ({:.1} MB/s)",
            compressed.len(),
            100.0 * compressed.len() as f64 / data.len() as f64,
            comp_ms * 1000.0,
            data.len() as f64 / 1e6 / (comp_ms / 1000.0),
            dec_ms * 1000.0,
            data.len() as f64 / 1e6 / (dec_ms / 1000.0),
        );
    }
}

fn main() {
    #[cfg(feature = "compression-gzip")]
    probe_gzip();
    #[cfg(feature = "compression-zstd")]
    probe_zstd();
    #[cfg(not(any(feature = "compression-gzip", feature = "compression-zstd")))]
    println!(
        "compression features disabled; build with --features compression-gzip,compression-zstd"
    );
}
