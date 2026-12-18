#!/usr/bin/env python3
"""Validate version cross-references across project documentation (AC-12).

Checks that PRD, DESIGN, README, CLAUDE, BENCHMARKS and the latest CHANGELOG
section agree on the current PRD/DESIGN versions and that every document's
own version header matches the highest revision row. Also verifies the
license files required by the workspace `license = "MIT OR Apache-2.0"`.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

VERSION = r"v(\d+\.\d+)"


def read(rel: str) -> str:
    path = ROOT / rel
    if not path.is_file():
        fail(f"missing required file: {rel}")
    return path.read_text(encoding="utf-8")


def fail(message: str) -> None:
    print(f"check_docs: ERROR: {message}", file=sys.stderr)
    raise SystemExit(1)


def require_match(pattern: str, text: str, description: str) -> re.Match[str]:
    match = re.search(pattern, text, flags=re.MULTILINE)
    if not match:
        fail(f"could not find {description}")
    return match


def check_all_equal(values: list[tuple[str, str]], expected: str, label: str) -> None:
    for location, value in values:
        if value != expected:
            fail(f"{location} references {label} {value}, expected {expected}")


def main() -> int:
    prd = read("docs/PRD.md")
    design = read("docs/DESIGN.md")
    readme = read("README.md")
    claude = read("CLAUDE.md")
    benchmarks = read("docs/BENCHMARKS.md")
    changelog = read("CHANGELOG.md")
    dev_plan = read("docs/DEV_PLAN.md")

    for license_name in ("LICENSE-MIT", "LICENSE-APACHE"):
        license_text = read(license_name).strip()
        if len(license_text) < 200:
            fail(f"{license_name} is unexpectedly short")

    prd_version = require_match(
        r"^\|\s*文档版本\s*\|\s*v(\d+\.\d+)\s*\|", prd, "PRD document version"
    ).group(0)
    prd_version = re.search(VERSION, prd_version).group(1)
    design_version = require_match(
        r"^\|\s*文档版本\s*\|\s*v(\d+\.\d+)\s*\|", design, "DESIGN document version"
    ).group(1)

    # Revision tables must end at the declared document version.
    prd_revs = re.findall(r"^\|\s*v(\d+\.\d+)\s*\|", prd, flags=re.MULTILINE)
    if not prd_revs or prd_revs[-1] != prd_version:
        fail(
            f"PRD revision table ends at v{prd_revs[-1] if prd_revs else '?'}, "
            f"expected v{prd_version}"
        )
    design_revs = re.findall(r"^\|\s*v(\d+\.\d+)\s*\|", design, flags=re.MULTILINE)
    if not design_revs or design_revs[-1] != design_version:
        fail(
            f"DESIGN revision table ends at v{design_revs[-1] if design_revs else '?'}, "
            f"expected v{design_version}"
        )

    # DESIGN -> PRD
    design_prd = require_match(
        r"^\|\s*对应需求\s*\|.*?\bv(\d+\.\d+)\b", design, "DESIGN reference to PRD"
    ).group(1)
    if design_prd != prd_version:
        fail(f"DESIGN references PRD v{design_prd}, PRD is v{prd_version}")

    # PRD -> DESIGN
    prd_design = require_match(
        r"^\|\s*关联文档\s*\|.*?docs/DESIGN\.md`?（v(\d+\.\d+)）",
        prd,
        "PRD reference to DESIGN",
    ).group(1)
    if prd_design != design_version:
        fail(f"PRD references DESIGN v{prd_design}, DESIGN is v{design_version}")

    # README references
    readme_pair = require_match(
        r"对应 PRD v(\d+\.\d+)、DESIGN v(\d+\.\d+)", readme, "README PRD/DESIGN pair"
    )
    check_all_equal(
        [("README summary", readme_pair.group(1))], prd_version, "PRD"
    )
    check_all_equal(
        [("README summary", readme_pair.group(2))], design_version, "DESIGN"
    )
    readme_prd = re.findall(r"PRD v(\d+\.\d+)", readme)
    check_all_equal([("README", v) for v in readme_prd], prd_version, "PRD")
    readme_design = re.findall(r"DESIGN v(\d+\.\d+)", readme)
    check_all_equal([("README", v) for v in readme_design], design_version, "DESIGN")
    readme_doc_prd = require_match(
        r"docs/PRD\.md`?\)?\s*\|[^\n]*?（v(\d+\.\d+)）", readme, "README docs table PRD"
    ).group(1)
    check_all_equal([("README docs table", readme_doc_prd)], prd_version, "PRD")
    readme_doc_design = require_match(
        r"docs/DESIGN\.md`?\)?\s*\|[^\n]*?（v(\d+\.\d+)）",
        readme,
        "README docs table DESIGN",
    ).group(1)
    check_all_equal([("README docs table", readme_doc_design)], design_version, "DESIGN")

    # CLAUDE.md references
    claude_prd = require_match(
        r"docs/PRD\.md`?（v(\d+\.\d+)）", claude, "CLAUDE PRD version"
    ).group(1)
    check_all_equal([("CLAUDE", claude_prd)], prd_version, "PRD")
    claude_design = require_match(
        r"docs/DESIGN\.md`?（v(\d+\.\d+)）", claude, "CLAUDE DESIGN version"
    ).group(1)
    check_all_equal([("CLAUDE", claude_design)], design_version, "DESIGN")
    claude_pair = require_match(
        r"当前 PRD v(\d+\.\d+) ↔ DESIGN v(\d+\.\d+)", claude, "CLAUDE version pair"
    )
    check_all_equal([("CLAUDE pair", claude_pair.group(1))], prd_version, "PRD")
    check_all_equal(
        [("CLAUDE pair", claude_pair.group(2))], design_version, "DESIGN"
    )

    # BENCHMARKS references
    bench_prd = require_match(
        r"^\|\s*对应需求\s*\|\s*PRD v(\d+\.\d+)", benchmarks, "BENCHMARKS PRD version"
    ).group(1)
    check_all_equal([("BENCHMARKS", bench_prd)], prd_version, "PRD")
    design_heading = require_match(
        r"^\|\s*对应设计\s*\|\s*DESIGN v(\d+\.\d+)",
        benchmarks,
        "BENCHMARKS DESIGN version",
    ).group(1)
    check_all_equal([("BENCHMARKS", design_heading)], design_version, "DESIGN")
    bench_version = require_match(
        r"^\|\s*报告版本\s*\|\s*(\d+\.\d+)", benchmarks, "BENCHMARKS report version"
    ).group(1)

    # DEV_PLAN must reference the current baseline versions (stage/plan drift).
    if f"PRD.md`（v{prd_version}）" not in dev_plan or f"DESIGN.md`（v{design_version}）" not in dev_plan:
        fail(
            "DEV_PLAN.md does not reference current baseline versions "
            f"(PRD v{prd_version} / DESIGN v{design_version})"
        )
    if f"BENCHMARKS.md`（{bench_version}）" not in dev_plan:
        fail(
            "DEV_PLAN.md does not reference current BENCHMARKS version "
            f"(expected 6.x = {bench_version})"
        )

    # Latest CHANGELOG section should record the synchronized versions,
    # including the current benchmarks report version.
    latest_section = changelog.split("\n### ", 2)[1] if "\n### " in changelog else changelog
    if f"PRD v{prd_version}" not in latest_section or f"DESIGN v{design_version}" not in latest_section:
        fail(
            "latest CHANGELOG section does not mention "
            f"PRD v{prd_version} / DESIGN v{design_version}"
        )
    if f"BENCHMARKS {bench_version}" not in latest_section:
        fail(
            "latest CHANGELOG section does not mention "
            f"BENCHMARKS {bench_version}"
        )

    # DEV_PLAN body must not retain stale benchmark edition references.
    dev_bench_refs = re.findall(r"BENCHMARKS\.md`?（(\d+\.\d+)）", dev_plan)
    check_all_equal(
        [("DEV_PLAN", v) for v in dev_bench_refs],
        bench_version,
        "BENCHMARKS",
    )
    dev_bench_current = re.findall(r"已按 (\d+\.\d+) 当前口径", dev_plan)
    check_all_equal(
        [("DEV_PLAN current", v) for v in dev_bench_current],
        bench_version,
        "BENCHMARKS",
    )
    for rel in ("docs/release/RELEASE_NOTES_1.0.0-rc.2.md",):
        notes = read(rel)
        if f"PRD v{prd_version}" not in notes or f"DESIGN v{design_version}" not in notes:
            fail(f"{rel} does not reference PRD v{prd_version} / DESIGN v{design_version}")
        if f"BENCHMARKS {bench_version}" not in notes:
            fail(f"{rel} does not reference BENCHMARKS {bench_version}")

    # RELEASE checklist must include the CI feature-profile command.
    release = read("docs/RELEASE.md")
    if "--features macros,ipc" not in release:
        fail("RELEASE.md checklist is missing the macros,ipc feature-profile test")

    print(
        "check_docs: OK "
        f"(PRD v{prd_version}, DESIGN v{design_version}, BENCHMARKS {bench_version}, "
        f"{len(prd_revs)} PRD revisions, {len(design_revs)} DESIGN revisions)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
