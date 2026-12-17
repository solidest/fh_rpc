#!/usr/bin/env python3
"""Generate or check the public API snapshot lock (WP-E2).

Uses rustdoc's JSON output (`RUSTC_BOOTSTRAP=1 cargo rustdoc ... --output-format json`)
and writes a stable, sorted text snapshot of public items, re-exports, fields,
variants, trait/inherent methods and signatures. Documentation text and source
spans are excluded so the lock tracks API surface only.

Usage:
    python3 scripts/api_snapshot.py --update   # rewrite api/*.api
    python3 scripts/api_snapshot.py            # verify (CI)
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
API_DIR = ROOT / "api"
CRATES = ["fh_rpc", "fh_rpc_macros"]


def run_rustdoc(crate: str) -> dict:
    env = dict(os.environ)
    env["RUSTC_BOOTSTRAP"] = "1"
    cmd = [
        "cargo",
        "rustdoc",
        "-p",
        crate,
        "--all-features",
        "--lib",
        "--",
        "-Z",
        "unstable-options",
        "--output-format",
        "json",
    ]
    proc = subprocess.run(cmd, cwd=ROOT, env=env, capture_output=True, text=True)
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout)
        sys.stderr.write(proc.stderr)
        raise SystemExit(f"rustdoc JSON failed for {crate}")
    path = ROOT / "target" / "doc" / f"{crate.replace('-', '_')}.json"
    if not path.is_file():
        raise SystemExit(f"missing rustdoc JSON: {path}")
    return json.loads(path.read_text(encoding="utf-8"))


def canon(value):
    """Normalize rustdoc JSON, dropping unstable/source-only data."""
    if isinstance(value, dict):
        out = {}
        for k, v in value.items():
            if k in ("docs", "span", "links", "id", "crate_id"):
                continue
            if k == "attrs":
                kept = [a for a in (v or []) if "doc" not in str(a).lower()]
                if kept:
                    out[k] = canon(kept)
                continue
            if k in ("impls", "implementations"):
                # Implementations are enumerated separately as method entries.
                continue
            out[k] = canon(v)
        return out
    if isinstance(value, list):
        return [canon(v) for v in value]
    return value


def collect_crate(crate: str) -> list[str]:
    data = run_rustdoc(crate)
    index = {int(k): v for k, v in data["index"].items()}
    paths = data["paths"]
    root = index[data["root"]]
    lines: list[str] = []
    emitted: set[tuple[str, str]] = set()

    def emit(kind: str, path: str, item: dict | None = None) -> None:
        key = (kind, path)
        if key in emitted:
            return
        emitted.add(key)
        if item is None:
            lines.append(f"{kind} {path}")
            return
        inner = item.get("inner", {})
        payload = ""
        if inner:
            payload = " :: " + json.dumps(canon(inner), sort_keys=True, separators=(",", ":"))
        lines.append(f"{kind} {path}{payload}")

    def emit_impl_methods(type_path: str, item: dict, inner_key: str) -> None:
        inner = item.get("inner", {}).get(inner_key)
        if not isinstance(inner, dict):
            return
        for impl_id in inner.get("impls", []) or []:
            im = index.get(impl_id)
            if not im:
                continue
            imp = im.get("inner", {}).get("impl")
            if not imp or imp.get("trait") is not None or imp.get("is_synthetic"):
                continue
            for iid in imp.get("items", []) or []:
                m = index.get(iid)
                if m and m.get("name"):
                    emit("method", f"{type_path}::{m['name']}", m)

    def visit(item_id: int, public_path: str, prefix: str) -> None:
        item = index.get(item_id)
        if not item:
            return
        inner = item.get("inner", {})
        name = item.get("name")
        if "module" in inner:
            for cid in inner["module"].get("items", []) or []:
                child = index.get(cid)
                if not child:
                    continue
                if "use" in child.get("inner", {}):
                    use = child["inner"]["use"]
                    alias = use.get("name") or ""
                    if use.get("is_glob"):
                        emit("reexport", f"{public_path}::* <- {use.get('source')}")
                    else:
                        emit("reexport", f"{public_path}::{alias} <- {use.get('source')}")
                    # Also include the target signature under the re-export path.
                    target_id = use.get("id")
                    target = index.get(target_id)
                    if target:
                        visit_target(target, f"{public_path}::{alias}", skip_reexports=True)
                else:
                    child_name = child.get("name")
                    if child_name:
                        visit(cid, f"{public_path}::{child_name}", f"{prefix}::{child_name}")
            return
        if "use" in inner:
            use = inner["use"]
            alias = use.get("name") or ""
            emit("reexport", f"{public_path} <- {use.get('source')}")
            target_id = use.get("id")
            target = index.get(target_id)
            if target:
                visit_target(target, public_path, skip_reexports=True)
            return
        visit_target(item, public_path, skip_reexports=False)

    def visit_target(item: dict, public_path: str, skip_reexports: bool) -> None:
        if skip_reexports and "use" in item.get("inner", {}):
            return
        inner = item.get("inner", {})
        if "module" in inner:
            for cid in inner["module"].get("items", []) or []:
                child = index.get(cid)
                if not child:
                    continue
                if "use" in child.get("inner", {}):
                    use = child["inner"]["use"]
                    alias = use.get("name") or ""
                    src = use.get("source")
                    emit("reexport", f"{public_path}::{alias} <- {src}")
                    target = index.get(use.get("id"))
                    if target:
                        visit_target(target, f"{public_path}::{alias}", True)
                else:
                    cname = child.get("name")
                    if cname:
                        visit_target(child, f"{public_path}::{cname}", False)
            return
        if "use" in inner:
            use = inner["use"]
            alias = use.get("name") or ""
            emit("reexport", f"{public_path} <- {use.get('source')}")
            target = index.get(use.get("id"))
            if target:
                visit_target(target, alias and public_path or public_path, True)
            return
        # Skip implementations/index-only items that rustdoc does not list in paths.
        item_id = item.get("id")
        if str(item_id) not in paths or paths[str(item_id)].get("crate_id") != 0:
            if item.get("visibility") not in ("public", "default") and item.get("name") is None:
                return
        if item.get("name") is None:
            return
        kind = next(
            (
                k
                for k in (
                    "struct",
                    "enum",
                    "trait",
                    "function",
                    "constant",
                    "static",
                    "type_alias",
                    "macro",
                    "union",
                    "proc_macro",
                    "primitive",
                )
                if k in inner
            ),
            None,
        )
        if kind is None:
            return
        emit(kind, public_path, item)
        if kind in ("struct", "enum", "union"):
            emit_impl_methods(public_path, item, kind)
        elif kind == "trait":
            tr = inner.get("trait", {})
            for iid in tr.get("items", []) or []:
                m = index.get(iid)
                if m and m.get("name"):
                    emit("trait_method", f"{public_path}::{m['name']}", m)

    # Root module items use crate name as path prefix.
    crate_path = crate.replace("-", "_")
    emit("crate", crate_path)
    for cid in root.get("inner", {}).get("module", {}).get("items", []) or []:
        child = index.get(cid)
        if not child:
            continue
        if "use" in child.get("inner", {}):
            use = child["inner"]["use"]
            alias = use.get("name") or ""
            emit("reexport", f"{crate_path}::{alias} <- {use.get('source')}")
            target = index.get(use.get("id"))
            if target:
                visit_target(target, f"{crate_path}::{alias}", True)
        else:
            cname = child.get("name")
            if cname:
                visit_target(child, f"{crate_path}::{cname}", False)
    # Include public associated items on impl blocks reachable only via paths.
    for pid, pinfo in paths.items():
        if pinfo.get("crate_id") != 0:
            continue
        item = index.get(int(pid))
        if not item:
            continue
        inner = item.get("inner", {})
        for k in ("struct", "enum", "union"):
            if k in inner:
                emit_impl_methods("::".join(pinfo["path"]), item, k)
        if "trait" in inner:
            tr = inner["trait"]
            for iid in tr.get("items", []) or []:
                m = index.get(iid)
                if m and m.get("name"):
                    emit("trait_method", "::".join(pinfo["path"]) + "::" + str(m["name"]), m)
    return sorted(set(lines))


def main() -> int:
    update = "--update" in sys.argv[1:]
    API_DIR.mkdir(exist_ok=True)
    failures = 0
    for crate in CRATES:
        lines = collect_crate(crate)
        dest = API_DIR / f"{crate}.api"
        text = "\n".join(lines) + "\n"
        if update:
            dest.write_text(text, encoding="utf-8")
            print(f"api_snapshot: wrote {dest.relative_to(ROOT)} ({len(lines)} entries)")
        else:
            if not dest.is_file():
                print(f"api_snapshot: ERROR missing {dest.relative_to(ROOT)}; run --update", file=sys.stderr)
                failures += 1
                continue
            current = dest.read_text(encoding="utf-8")
            if current != text:
                old = set(current.splitlines())
                new = set(lines)
                removed = sorted(old - new)[:20]
                added = sorted(new - old)[:20]
                print(f"api_snapshot: ERROR public API changed for {crate}", file=sys.stderr)
                for r in removed:
                    print(f"  - {r[:160]}", file=sys.stderr)
                for a in added:
                    print(f"  + {a[:160]}", file=sys.stderr)
                failures += 1
    if failures:
        return 1
    print(f"api_snapshot: OK ({len(CRATES)} crates)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
