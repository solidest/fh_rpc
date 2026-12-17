//! AC-03 decode hot-path allocation assertion.
//!
//! Review note (DESIGN 13.2 / BENCHMARKS §6): this integration test uses a
//! counting `GlobalAlloc` wrapper delegated to `std::alloc::System` solely to
//! count allocations around synchronous `Decode`/`DecodeOwned` calls. It does
//! not inspect, free or reinterpret memory; core libraries remain
//! `#![forbid(unsafe_code)]`.

#![allow(clippy::field_reassign_with_default)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use fh_data::{Doc, DocBuilder};
use fh_rpc::message::{Decode, DecodeOwned, DocBuf};
use fh_rpc::Encode;

struct CountingAlloc;

static ALLOCS: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
        }
        p
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc_zeroed(layout) };
        if !p.is_null() {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
        }
        p
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let p = unsafe { System.realloc(ptr, layout, new_size) };
        if !p.is_null() {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
        }
        p
    }
}

#[global_allocator]
static ALLOCATOR: CountingAlloc = CountingAlloc;

fn count<R>(f: impl FnOnce() -> R) -> (R, usize) {
    let before = ALLOCS.load(Ordering::SeqCst);
    let result = f();
    let after = ALLOCS.load(Ordering::SeqCst);
    (result, after - before)
}

fn build_small_doc() -> Vec<u8> {
    let mut b = DocBuilder::new();
    b.begin_object().unwrap();
    b.key("id").unwrap();
    b.int(42).unwrap();
    b.key("name").unwrap();
    b.str("abc").unwrap();
    b.end_object().unwrap();
    let doc = b.finish().unwrap();
    let mut out = Vec::new();
    doc.encode_fhbin_into(&mut out).unwrap();
    out
}

#[test]
fn small_doc_decode_hot_path_allocation_budget() {
    let bytes = build_small_doc();
    let encoded_i64 = {
        let mut out = Vec::new();
        42i64.encode(&mut out).unwrap();
        out
    };
    let encoded_str = {
        let mut out = Vec::new();
        "hello".encode(&mut out).unwrap();
        out
    };

    let (scalar_int, int_allocs) = count(|| <i64 as Decode>::decode(&encoded_i64));
    assert_eq!(scalar_int.unwrap(), 42);
    assert_eq!(int_allocs, 0, "scalar integer decode must not allocate");

    let (scalar_str, str_allocs) = count(|| <String as Decode>::decode(&encoded_str));
    assert_eq!(scalar_str.unwrap(), "hello");
    assert_eq!(
        str_allocs, 1,
        "scalar string decode allocates only the returned String"
    );

    let (doc_res, doc_allocs) = count(|| <Doc<'_> as Decode>::decode(&bytes));
    let doc = doc_res.unwrap();
    assert_eq!(doc.get_path("id").and_then(|n| n.as_i64()), Some(42));
    // Typical small object (2 keys): node table + key dictionary; payload
    // slices are borrowed from `bytes` without copying.
    assert_eq!(
        doc_allocs, 2,
        "small Doc decode should only allocate node/key tables"
    );
    let mut name = "abc";
    if let Some(node) = doc.get_path("name") {
        if let Ok(s) = node.as_str() {
            name = s;
        }
    }
    let bytes_range = bytes.as_ptr_range();
    assert!(bytes_range.contains(&name.as_ptr()));

    // Actual RPC owned path: the payload Bytes is already provided by the
    // transport (cloning the handle does not allocate).
    let shared = Bytes::from(bytes.clone());
    let (buf_res, buf_allocs) = count(|| <DocBuf as DecodeOwned>::decode_owned(shared.clone()));
    let buf = buf_res.unwrap();
    assert_eq!(
        buf.as_doc().get_path("id").and_then(|n| n.as_i64()),
        Some(42)
    );
    assert_eq!(
        buf.as_doc().get_path("name").and_then(|n| n.as_str().ok()),
        Some("abc")
    );
    // Pre-owned Bytes payload: validation metadata only; payload/text remain
    // zero-copy over the provided Bytes (no payload Vec allocation).
    assert_eq!(
        buf_allocs, 3,
        "small DocBuf decode_owned should only allocate validation tables"
    );
    let doc_view = buf.as_doc();
    let name = doc_view
        .get_path("name")
        .and_then(|n| n.as_str().ok())
        .unwrap_or("");
    let buf_range = buf.as_bytes().as_ptr_range();
    assert!(buf_range.contains(&name.as_ptr()));
}
