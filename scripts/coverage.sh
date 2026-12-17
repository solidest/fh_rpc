#!/usr/bin/env bash
# Stage E (WP-E3): generate LCOV + text summary using cargo-llvm-cov.
set -euo pipefail
cd "$(dirname "$0")/.."
if ! command -v cargo-llvm-cov >/dev/null 2>&1; then
  echo "cargo-llvm-cov not found; install with: cargo install cargo-llvm-cov --locked (and rustup component add llvm-tools-preview)" >&2
  exit 1
fi
mkdir -p target/coverage
cargo +nightly llvm-cov --workspace --all-features --doctests --lcov --output-path target/coverage/lcov.info
cargo +nightly llvm-cov --workspace --all-features --doctests --summary-only | tee target/coverage/summary.txt
