#!/usr/bin/env bash
# Stage E (WP-E4): build a local 1.0.0-rc.2 source release archive.
#
# Note: `cargo package -p fh_rpc` requires the versioned dependency
# `fh_data 0.2.0` to exist in the crates.io registry. Per project constraint
# fh_rpc depends on the local path `../../fh_data` with `version = "0.2.0"`;
# until fh_data 0.2.0 is published, this script produces a reproducible source
# archive containing both siblings so it can be built locally. The macro crate
# is packaged independently via `cargo package -p fh_rpc_macros`.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
VERSION="${1:-1.0.0-rc.2}"
DIST="$ROOT/dist"
mkdir -p "$DIST"
STAGE="$(mktemp -d)"
trap 'rm -rf "$STAGE"' EXIT
NAME="fh_rpc-$VERSION"
# Verify the requested version matches the workspace package version.
CARGO_VERSION="$(python3 - "$ROOT/Cargo.toml" <<'PY'
import re, sys
text = open(sys.argv[1]).read()
section = text.split("[workspace.package]", 1)[1]
m = re.search(r'^version\s*=\s*"([^"]+)"', section, re.M)
print(m.group(1) if m else "")
PY
)"
if [ "$VERSION" != "$CARGO_VERSION" ]; then
  echo "version mismatch: requested $VERSION, Cargo.toml workspace version is '$CARGO_VERSION'" >&2
  exit 1
fi
# Refuse to package a stale fuzz lockfile (it is copied into the source archive).
cargo metadata --format-version 1 --manifest-path "$ROOT/fuzz/Cargo.toml" --locked >/dev/null
mkdir -p "$STAGE/$NAME"
# Copy workspace sources excluding build artifacts and VCS data.
for item in Cargo.toml Cargo.lock README.md CHANGELOG.md LICENSE-MIT LICENSE-APACHE CLAUDE.md docs scripts api benchmarks fh_rpc fh_rpc_macros fh_rpc_ext fh_rpc_typed fuzz deny.toml rust-toolchain.toml .github; do
  if [ -e "$ROOT/$item" ]; then
    mkdir -p "$STAGE/$NAME/$(dirname "$item")"
    tar -C "$ROOT" --exclude='target' --exclude='.git' --exclude='fuzz/target' --exclude='fuzz/corpus' --exclude='fuzz/artifacts' --exclude='__pycache__' --exclude='*.pyc' --exclude='*.profraw' -cf - "$item" | tar -C "$STAGE/$NAME" -xf -
  fi
done
# Include the local sibling fh_data dependency when available at ../fh_data.
if [ -d "$ROOT/../fh_data" ]; then
  mkdir -p "$STAGE/fh_data-src"
  tar -C "$ROOT/.." --exclude='target' --exclude='.git' --exclude='fuzz/target' --exclude='fuzz/corpus' --exclude='fuzz/artifacts' --exclude='__pycache__' --exclude='*.pyc' -cf - fh_data | tar -C "$STAGE/fh_data-src" -xf -
  mv "$STAGE/fh_data-src/fh_data" "$STAGE/$NAME/fh_data"
  rmdir "$STAGE/fh_data-src"
  # Adjust the path dependency inside the archive copy to the bundled sibling.
  python3 - "$STAGE/$NAME/fh_rpc/Cargo.toml" <<'PY'
import sys
p = sys.argv[1]
s = open(p).read().replace('path = "../../fh_data"', 'path = "../fh_data"')
open(p, "w").write(s)
PY
fi
ARCHIVE="$DIST/$NAME-src.tar.gz"
tar -C "$STAGE" -czf "$ARCHIVE" "$NAME"
sha256sum "$ARCHIVE" 2>/dev/null | sed "s#$STAGE/##" || shasum -a 256 "$ARCHIVE"
echo "source archive: $ARCHIVE"
if [ -f "$ROOT/target/package/fh_rpc_macros-$VERSION.crate" ]; then
  cp "$ROOT/target/package/fh_rpc_macros-$VERSION.crate" "$DIST/"
  echo "macros crate: $DIST/fh_rpc_macros-$VERSION.crate"
fi
