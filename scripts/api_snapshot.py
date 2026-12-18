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
import re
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
        "--document-hidden-items",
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


_ATTR_SPAN_RE = re.compile(r",?\s*span:\s*[^,}]+")


def sanitize_attr(value):
    """Strip source spans embedded in attribute Debug strings/objects."""
    if isinstance(value, str):
        cleaned = _ATTR_SPAN_RE.sub("", value)
        # Collapse leftover whitespace before closing braces introduced by
        # removing a trailing span field, keeping output stable across edits.
        return cleaned.replace("{ }", "{}")
    if isinstance(value, dict):
        return {
            k: sanitize_attr(v)
            for k, v in value.items()
            if k != "span"
        }
    if isinstance(value, list):
        return [sanitize_attr(v) for v in value]
    return value


def canon(value, index=None):
    """Normalize rustdoc JSON, dropping unstable/source-only data.

    DefId lists for fields/variants/items are replaced with stable names so
    unrelated item insertions do not produce pseudo-diffs; the field/variant
    payloads themselves are emitted as separate entries.
    """
    if isinstance(value, dict):
        out = {}
        for k, v in value.items():
            if k in ("docs", "span", "links", "id", "crate_id"):
                continue
            if k == "attrs":
                kept = [
                    sanitize_attr(a)
                    for a in (v or [])
                    if "doc" not in str(a).lower()
                ]
                if kept:
                    out[k] = canon(kept, index)
                continue
            if k in ("impls", "implementations"):
                continue
            if (
                k in ("fields", "variants", "items", "tuple")
                and isinstance(v, list)
                and all(item is None or isinstance(item, int) for item in v)
            ):
                names = []
                for item_id in v:
                    if item_id is None:
                        names.append("_")
                    elif isinstance(item_id, int):
                        item = (index or {}).get(item_id)
                        names.append(item.get("name") if item and item.get("name") else "_")
                out[k] = names
                continue
            out[k] = canon(v, index)
        return out
    if isinstance(value, list):
        return [canon(v, index) for v in value]
    return value


def item_metadata(item: dict, index: dict) -> dict:
    """Attributes/deprecation live beside `inner` in rustdoc JSON; include
    them so adding/removing #[deprecated] or #[non_exhaustive] is gated."""
    meta: dict = {}
    attrs = canon({"attrs": item.get("attrs") or []}, index).get("attrs")
    if attrs:
        meta["attrs"] = attrs
    if item.get("deprecation") is not None:
        meta["deprecation"] = canon(item.get("deprecation"), index)
    return meta


def canonical_inner(item: dict, index: dict) -> str:
    inner = item.get("inner", {})
    meta = item_metadata(item, index)
    if not inner and not meta:
        return ""
    if meta:
        payload = {"item_attrs": meta, "inner": canon(inner, index)}
    else:
        payload = canon(inner, index)
    return " :: " + json.dumps(payload, sort_keys=True, separators=(",", ":"))


def _field_entries(type_path: str, kind_value, index: dict, out: list[str], prefix: str = "field") -> None:
    """Emit field entries for a plain/tuple struct or variant kind."""
    if not isinstance(kind_value, dict):
        return
    if "kind" in kind_value and isinstance(kind_value.get("kind"), dict):
        kind_value = kind_value["kind"]

    def emit_fields(field_ids) -> None:
        if not isinstance(field_ids, list):
            return
        for idx, fid in enumerate(field_ids):
            if fid is None:
                out.append(f"{prefix} {type_path}::#{idx} :: null")
                continue
            fitem = index.get(fid)
            if not fitem:
                out.append(f"{prefix} {type_path}::#{idx} :: <missing>")
                continue
            fname = fitem.get("name") or f"#{idx}"
            out.append(f"{prefix} {type_path}::{fname}{canonical_inner(fitem, index)}")

    for key, val in kind_value.items():
        if isinstance(val, dict) and "fields" in val:
            emit_fields(val.get("fields"))
        elif isinstance(val, list) and key in ("plain", "tuple"):
            emit_fields(val)
        elif key == "fields":
            emit_fields(val)
        elif isinstance(val, dict):
            _field_entries(type_path, val, index, out, prefix)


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
        payload = canonical_inner(item, index)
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
        if kind in ("struct", "union"):
            for k in ("struct", "union"):
                if k in inner:
                    _field_entries(public_path, inner[k].get("kind", {}), index, lines)
                    emit_impl_methods(public_path, item, k)
        elif kind == "enum":
            en = inner.get("enum", {})
            for vid in en.get("variants", []) or []:
                vitem = index.get(vid)
                if not vitem:
                    continue
                vname = vitem.get("name") or "?"
                vpath = f"{public_path}::{vname}"
                emit("variant", vpath, vitem)
                vkind = vitem.get("inner", {}).get("variant", {}).get("kind")
                if isinstance(vkind, dict):
                    _field_entries(vpath, vkind, index, lines, prefix="variant_field")
            emit_impl_methods(public_path, item, "enum")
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
