#!/usr/bin/env python3
"""Benchmark + allocation budget gate for fh_rpc (PRD 6.1 / AC-09).

Runs the criterion benchmark suite and alloc_probe, validates the deterministic
idle-memory / per-call allocation budgets, and compares benchmark medians
against a saved baseline (default 15% regression tolerance).
"""

import argparse
import json
import math
import os
import re
import statistics
import platform as platform_mod
import sys
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def platform_tag() -> str:
    system = {
        "darwin": "darwin",
        "linux": "linux",
    }.get(platform_mod.system().lower(), platform_mod.system().lower())
    machine = platform_mod.machine().lower()
    if machine in ("x86_64", "amd64"):
        machine = "x86_64"
    elif machine in ("arm64", "aarch64"):
        machine = "arm64"
    return f"{system}-{machine}"


def controlled_platform_baseline() -> Path:
    return ROOT / "benchmarks" / "baselines" / f"{platform_tag()}.json"


def default_write_baseline_path() -> Path:
    """Path used when --save-baseline is passed without an explicit baseline.

    Never silently overwrites the checked-in platform baselines; updating one
    requires passing --baseline benchmarks/baselines/<platform>.json explicitly.
    """
    env = os.environ.get("FH_BENCH_BASELINE")
    if env:
        return Path(env)
    return ROOT / "target" / "bench_baseline.json"


def resolve_read_baseline_path(explicit: str | None) -> Path:
    if explicit:
        return Path(explicit)
    env = os.environ.get("FH_BENCH_BASELINE")
    if env:
        return Path(env)
    local = ROOT / "target" / "bench_baseline.json"
    if local.exists():
        return local
    platform_file = controlled_platform_baseline()
    if platform_file.exists():
        return platform_file
    return local
IDLE_LIMIT = 256 * 1024
ALLOC_LIMITS = {"tcp": 15.0, "ipc": 20.0}
ACTIVE_SLOT_LIMIT = 4 * 1024 * 1024
IDLE_CPU_LIMIT_PERCENT = 2.0
REGRESSION_TOLERANCE = 0.15
# Sub-100 µs streaming/micro metrics show higher run-to-run jitter; use a
# wider relative tolerance for those while keeping the 15% rule elsewhere.
NOISY_TIME_THRESHOLD_NS = 100_000
NOISY_MIN_TIME_NS = 1_000
NOISY_REGRESSION_TOLERANCE = 0.25
NOISY_ABSOLUTE_JITTER_NS = 8_000.0
NOISY_ABSOLUTE_CAP = 0.40


def parse_time_to_ns(value: float, unit: str) -> float:
    unit = unit.strip()
    scale = {"ns": 1.0, "µs": 1e3, "us": 1e3, "ms": 1e6, "s": 1e9}[unit]
    return value * scale


def parse_throughput(value: float, unit: str) -> tuple[float, str]:
    unit = unit.strip()
    prefix = {
        "": 1.0,
        "K": 1e3,
        "M": 1e6,
        "G": 1e9,
    }
    if unit.endswith("elem/s"):
        base = "elem/s"
        p = unit[: -len("elem/s")]
    elif unit.endswith("B/s"):
        base = "B/s"
        p = unit[: -len("B/s")]
        for suffix, mult in (("Ki", 1024.0), ("Mi", 1024.0**2), ("Gi", 1024.0**3)):
            if p.endswith(suffix):
                return value * mult, base
    else:
        return value, unit
    return value * prefix.get(p, 1.0), base


def run_benchmarks() -> dict:
    cmd = [
        "cargo",
        "bench",
        "--bench",
        "rpc_bench",
        "--",
        "--warm-up-time",
        "0.3",
        "--measurement-time",
        "1",
        "--sample-size",
        "10",
        "--noplot",
    ]
    proc = subprocess.run(cmd, cwd=ROOT, text=True, capture_output=True)
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout)
        sys.stderr.write(proc.stderr)
        raise SystemExit("benchmark run failed")

    metrics: dict = {}
    current = None
    seen_time = False
    seen_thrpt = False
    in_change = False
    bench_id = re.compile(r"^([A-Za-z0-9_]+/[A-Za-z0-9_]+)\s*$")
    inline_bench = re.compile(
        r"^([A-Za-z0-9_]+/[A-Za-z0-9_]+)\s+time:\s*\[\s*([0-9.]+)\s+([a-zµ]+)\s+([0-9.]+)\s+([a-zµ]+)\s+([0-9.]+)\s+([a-zµ]+)\s*\]"
    )
    time_re = re.compile(
        r"^\s*time:\s*\[\s*([0-9.]+)\s+([a-zµ]+)\s+([0-9.]+)\s+([a-zµ]+)\s+([0-9.]+)\s+([a-zµ]+)\s*\]"
    )
    thrpt_re = re.compile(
        r"^\s*thrpt:\s*\[\s*([0-9.]+)\s+([A-Za-z/]+)\s+([0-9.]+)\s+([A-Za-z/]+)\s+([0-9.]+)\s+([A-Za-z/]+)\s*\]"
    )
    for line in proc.stdout.splitlines():
        inline = inline_bench.match(line.strip())
        if inline:
            current = inline.group(1)
            metrics.setdefault(current, {})
            metrics[current]["median_ns"] = parse_time_to_ns(
                float(inline.group(4)), inline.group(5)
            )
            seen_time = True
            seen_thrpt = False
            in_change = False
            continue
        m = bench_id.match(line.strip())
        if m and not line.startswith(" "):
            current = m.group(1)
            metrics.setdefault(current, {})
            seen_time = False
            seen_thrpt = False
            in_change = False
            continue
        if current is None:
            continue
        if line.strip().startswith("change:"):
            in_change = True
            continue
        if in_change:
            continue
        tm = time_re.match(line)
        if tm and not seen_time:
            metrics[current]["median_ns"] = parse_time_to_ns(float(tm.group(3)), tm.group(4))
            seen_time = True
            continue
        th = thrpt_re.match(line)
        if th and not seen_thrpt:
            value, unit = parse_throughput(float(th.group(3)), th.group(4))
            metrics[current]["throughput"] = value
            metrics[current]["throughput_unit"] = unit
            seen_thrpt = True
    if not metrics:
        sys.stderr.write(proc.stdout)
        raise SystemExit("no benchmark metrics parsed")
    return metrics


def run_alloc_probe() -> dict:
    cmd = [
        "cargo",
        "run",
        "--release",
        "--quiet",
        "--example",
        "alloc_probe",
        "--all-features",
    ]
    proc = subprocess.run(cmd, cwd=ROOT, text=True, capture_output=True)
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout)
        sys.stderr.write(proc.stderr)
        raise SystemExit("alloc_probe failed")
    result = {}
    slot_bytes = {}
    idle_cpu = {}
    for line in proc.stdout.splitlines():
        if line.startswith("slot_mem "):
            parts = [p.strip() for p in line.split("|")]
            if len(parts) == 2:
                transport = parts[0].split()[1]
                slot_bytes[transport] = int(parts[1])
            continue
        if line.startswith("idle_cpu "):
            parts = [p.strip() for p in line.split("|")]
            if len(parts) == 2:
                transport = parts[0].split()[1]
                idle_cpu[transport] = float(parts[1])
            continue
        parts = [p.strip() for p in line.split("|")]
        if len(parts) >= 5 and parts[0] in ("tcp", "ipc"):
            result[parts[0]] = {
                "server_idle_bytes": int(parts[1]),
                "client_idle_bytes": int(parts[2]),
                "allocs_per_call": float(parts[3]),
                "net_bytes_per_call": float(parts[4]),
            }
    if slot_bytes:
        result["_slot_mem"] = slot_bytes
    if idle_cpu:
        result["_idle_cpu"] = idle_cpu
    return result


def check_alloc_budgets(probe: dict) -> list[str]:
    failures = []
    for transport in ("tcp", "ipc"):
        if transport not in probe:
            failures.append(f"alloc_probe missing transport {transport}")
            continue
        data = probe[transport]
        idle = data["server_idle_bytes"] + data["client_idle_bytes"]
        print(
            f"[alloc] {transport}: idle={idle} B (server={data['server_idle_bytes']}, "
            f"client={data['client_idle_bytes']}), allocs/call={data['allocs_per_call']:.2f}"
        )
        if idle >= IDLE_LIMIT:
            failures.append(
                f"{transport} idle endpoint bytes {idle} >= {IDLE_LIMIT} (256 KiB)"
            )
        limit = ALLOC_LIMITS[transport]
        if data["allocs_per_call"] > limit:
            failures.append(
                f"{transport} allocations/call {data['allocs_per_call']:.2f} > {limit}"
            )
    slot_mem = probe.get("_slot_mem", {})
    ipc_slot = slot_mem.get("ipc")
    if ipc_slot is None:
        failures.append("alloc_probe missing ipc active-slot measurement (slot_mem ipc)")
    else:
        print(f"[mem] ipc active slot (client+server) ~{ipc_slot} B")
        if ipc_slot <= 0 or ipc_slot > ACTIVE_SLOT_LIMIT:
            failures.append(
                f"ipc active slot bytes {ipc_slot} outside (0, {ACTIVE_SLOT_LIMIT}]"
            )
    idle_cpu = probe.get("_idle_cpu", {})
    for transport, pct in sorted(idle_cpu.items()):
        print(f"[cpu] {transport} idle CPU ~{pct:.2f}%")
        if pct > IDLE_CPU_LIMIT_PERCENT:
            failures.append(
                f"{transport} idle CPU {pct:.2f}% > {IDLE_CPU_LIMIT_PERCENT:.1f}%"
            )
    return failures


def _is_noisy(base_time_ns: float | None) -> bool:
    return (
        base_time_ns is not None
        and NOISY_MIN_TIME_NS <= base_time_ns < NOISY_TIME_THRESHOLD_NS
    )


def time_tolerance_for(base_time_ns: float | None) -> float:
    if _is_noisy(base_time_ns):
        absolute = NOISY_ABSOLUTE_JITTER_NS / base_time_ns
        return max(NOISY_REGRESSION_TOLERANCE, min(absolute, NOISY_ABSOLUTE_CAP))
    return REGRESSION_TOLERANCE


def throughput_tolerance_for(base_time_ns: float | None) -> float:
    if _is_noisy(base_time_ns):
        return NOISY_REGRESSION_TOLERANCE
    return REGRESSION_TOLERANCE


def merge_run_metrics(runs: list[dict]) -> dict:
    if len(runs) == 1:
        return runs[0]
    names = sorted({name for run in runs for name in run})
    merged: dict = {}
    for name in names:
        entries = [run[name] for run in runs if name in run]
        item: dict = {}
        times = [e["median_ns"] for e in entries if "median_ns" in e]
        if times:
            item["median_ns"] = statistics.median(times)
        through_entries = [
            e for e in entries if "throughput" in e and "throughput_unit" in e
        ]
        if through_entries:
            unit = through_entries[0].get("throughput_unit")
            same_unit = [
                e["throughput"]
                for e in through_entries
                if e.get("throughput_unit") == unit
            ]
            if same_unit:
                item["throughput"] = statistics.median(same_unit)
                item["throughput_unit"] = unit
        merged[name] = item
    return merged


def _valid_positive_number(value) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value > 0
    )


def _validate_metric_entry(name: str, entry, label: str) -> list[str]:
    failures = []
    if not isinstance(entry, dict):
        failures.append(f"{label} entry for {name} is malformed")
        return failures
    is_codec = name.startswith("codec/")
    if "median_ns" not in entry:
        failures.append(f"{name} {label} missing median_ns")
    elif not _valid_positive_number(entry["median_ns"]):
        failures.append(f"{name} {label} median_ns is invalid")
    if is_codec:
        if "throughput" in entry and entry["throughput"] is not None:
            if not _valid_positive_number(entry["throughput"]):
                failures.append(f"{name} {label} throughput is invalid")
            unit = entry.get("throughput_unit")
            if not isinstance(unit, str) or not unit:
                failures.append(f"{name} {label} throughput_unit is invalid")
    else:
        if "throughput" not in entry:
            failures.append(f"{name} {label} missing throughput")
        elif not _valid_positive_number(entry["throughput"]):
            failures.append(f"{name} {label} throughput is invalid")
        unit = entry.get("throughput_unit")
        if not isinstance(unit, str) or not unit:
            failures.append(f"{name} {label} throughput_unit is invalid")
    return failures


def compare_baseline(metrics: dict, baseline: dict) -> list[str]:
    failures = []
    if not isinstance(baseline, dict) or not baseline:
        return ["baseline is empty or unreadable"]
    base_keys = set(baseline.keys())
    current_keys = set(metrics.keys())
    for missing in sorted(base_keys - current_keys):
        failures.append(f"{missing} missing from current benchmark run")
    for extra in sorted(current_keys - base_keys):
        failures.append(f"{extra} missing from baseline (refresh baseline explicitly)")
    for name, base in sorted(baseline.items()):
        base_errors = _validate_metric_entry(name, base, "baseline")
        failures.extend(base_errors)
        if name not in metrics:
            continue
        cur = metrics[name]
        cur_errors = _validate_metric_entry(name, cur, "current")
        failures.extend(cur_errors)
        if base_errors or cur_errors:
            continue
        b_time = base["median_ns"]
        c_time = cur["median_ns"]
        time_tol = time_tolerance_for(b_time)
        ratio = c_time / b_time
        status = "ok" if ratio <= 1.0 + time_tol else "REGRESSED"
        print(
            f"[bench] {name}: time {c_time / 1000:.2f}µs vs {b_time / 1000:.2f}µs "
            f"({ratio:.2f}x, tol {time_tol * 100:.0f}%) {status}"
        )
        if ratio > 1.0 + time_tol:
            failures.append(
                f"{name} time regressed {ratio:.2f}x vs baseline (tol {time_tol:.2f})"
            )
        if "throughput" in base:
            b_thr = base["throughput"]
            c_thr = cur["throughput"]
            if base.get("throughput_unit") != cur.get("throughput_unit"):
                failures.append(
                    f"{name} throughput unit changed "
                    f"({base.get('throughput_unit')} -> {cur.get('throughput_unit')})"
                )
            else:
                thr_tol = throughput_tolerance_for(b_time)
                thr_ratio = c_thr / b_thr
                thr_status = "ok" if thr_ratio >= 1.0 - thr_tol else "REGRESSED"
                print(
                    f"[bench] {name}: throughput {thr_ratio:.2f}x baseline "
                    f"(tol {thr_tol * 100:.0f}%) {thr_status}"
                )
                if thr_ratio < 1.0 - thr_tol:
                    failures.append(
                        f"{name} throughput regressed {thr_ratio:.2f}x vs baseline "
                        f"(tol {thr_tol:.2f})"
                    )
    return failures


# PRD 6.1 absolute targets. Metrics listed in BENCHMARKS.md §4.1 as documented
# deviations are reported explicitly as waived instead of silently ignored.
PRD_UNARY_LATENCY_NS = 500_000.0
PRD_UNARY_THROUGHPUT = 50_000.0
PRD_STREAM_THROUGHPUT = 500_000_000.0  # 500 MB/s (decimal)
PRD_CODEC_MIN_RATIO = 0.80
DOCUMENTED_PRD_WAIVERS = {
    "unary_tcp/echo_small_message": "TCP single-connection sequential RTT deviation (BENCHMARKS §4.1)",
    "stream_tcp/server_stream_32x1k": "TCP per-message server stream deviation (BENCHMARKS §4.1)",
}


def check_prd_targets(metrics: dict) -> list[str]:
    failures = []
    for name, item in sorted(metrics.items()):
        if (
            "median_ns" in item
            and name.startswith("unary_")
            and not name.endswith("_32_concurrent")
        ):
            t = item["median_ns"]
            if t > PRD_UNARY_LATENCY_NS:
                failures.append(
                    f"{name} unary latency {t / 1000:.2f}µs > PRD target 500µs"
                )
            else:
                print(f"[target] {name}: latency {t / 1000:.2f}µs <= 500µs ok")
        thr = item.get("throughput")
        unit = item.get("throughput_unit")
        if thr is None:
            continue
        if name.startswith("unary_") and unit == "elem/s":
            if thr < PRD_UNARY_THROUGHPUT:
                if name in DOCUMENTED_PRD_WAIVERS:
                    print(
                        f"[target] {name}: throughput {thr:.0f} elem/s below "
                        f"{PRD_UNARY_THROUGHPUT:.0f} WAIVED ({DOCUMENTED_PRD_WAIVERS[name]})"
                    )
                else:
                    failures.append(
                        f"{name} unary throughput {thr:.0f} elem/s < PRD target "
                        f"{PRD_UNARY_THROUGHPUT:.0f} elem/s"
                    )
            else:
                print(f"[target] {name}: throughput {thr:.0f} elem/s >= 50000 elem/s ok")
        elif name.startswith("stream_") and unit == "B/s":
            if thr < PRD_STREAM_THROUGHPUT:
                if name in DOCUMENTED_PRD_WAIVERS:
                    print(
                        f"[target] {name}: throughput {thr / 1e6:.1f} MB/s below "
                        f"500 MB/s WAIVED ({DOCUMENTED_PRD_WAIVERS[name]})"
                    )
                else:
                    failures.append(
                        f"{name} stream throughput {thr / 1e6:.1f} MB/s < PRD target "
                        "500 MB/s"
                    )
            else:
                print(
                    f"[target] {name}: throughput {thr / 1e6:.1f} MB/s >= 500 MB/s ok"
                )
    for op in ("encode", "decode"):
        base = metrics.get(f"codec/fhbin_{op}", {}).get("median_ns")
        rpc = metrics.get(f"codec/rpc_{op}", {}).get("median_ns")
        if isinstance(base, (int, float)) and isinstance(rpc, (int, float)):
            if base <= 0 or rpc <= 0:
                failures.append(f"codec/{op} median must be positive")
                continue
            ratio = base / rpc
            if ratio < PRD_CODEC_MIN_RATIO:
                failures.append(
                    f"codec/rpc_{op} is {ratio * 100:.1f}% of fh_data baseline "
                    f"(< {PRD_CODEC_MIN_RATIO * 100:.0f}%)"
                )
            else:
                print(
                    f"[target] codec/rpc_{op}: {ratio * 100:.1f}% of fh_data baseline ok"
                )
        else:
            failures.append(
                f"codec/fhbin_{op} or codec/rpc_{op} missing or non-numeric"
            )
    return failures


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--baseline",
        default=None,
    )
    parser.add_argument("--save-baseline", action="store_true")
    parser.add_argument("--skip-bench", action="store_true")
    parser.add_argument(
        "--runs",
        type=int,
        default=3,
        help="Number of benchmark repetitions; per-metric medians are used (default 3)",
    )
    parser.add_argument(
        "--soft",
        action="store_true",
        default=os.environ.get("FH_BENCH_SOFT", "0") in ("1", "true", "TRUE"),
        help="Report relative baseline regressions as warnings (non-fatal); absolute budgets/targets remain fatal",
    )
    args = parser.parse_args()

    failures: list[str] = []
    probe = run_alloc_probe()
    failures.extend(check_alloc_budgets(probe))

    if args.save_baseline:
        baseline_path = (
            Path(args.baseline) if args.baseline else default_write_baseline_path()
        )
    else:
        baseline_path = resolve_read_baseline_path(args.baseline)
    if not args.skip_bench:
        runs = max(1, args.runs)
        run_results = [run_benchmarks() for _ in range(runs)]
        metrics = merge_run_metrics(run_results)
        failures.extend(check_prd_targets(metrics))
        if args.save_baseline:
            baseline_path.parent.mkdir(parents=True, exist_ok=True)
            baseline_path.write_text(json.dumps(metrics, indent=2) + "\n")
            print(f"[bench] saved baseline to {baseline_path}")
        elif not baseline_path.exists():
            failures.append(
                f"baseline {baseline_path} is missing; run --save-baseline or set "
                "FH_BENCH_BASELINE"
            )
        else:
            try:
                baseline = json.loads(
                    baseline_path.read_text(),
                    parse_constant=lambda value: (_ for _ in ()).throw(
                        ValueError(f"non-finite JSON constant {value}")
                    ),
                )
            except Exception as exc:
                failures.append(f"could not read baseline {baseline_path}: {exc}")
                baseline = None
            if baseline is not None and not isinstance(baseline, dict):
                failures.append(f"baseline {baseline_path} is not a JSON object")
                baseline = None
            if baseline is not None:
                relative_failures = compare_baseline(metrics, baseline)
                if args.soft:
                    for item in relative_failures:
                        print(f"[bench][soft] {item}")
                    if relative_failures:
                        print(
                            f"bench_gate: {len(relative_failures)} relative baseline "
                            f"regression(s) reported as warnings (--soft, platform={platform_tag()})"
                        )
                else:
                    failures.extend(relative_failures)
            # Never overwrite the baseline automatically on success: gradual
            # in-tolerance regressions must not accumulate silently. Use
            # --save-baseline deliberately to refresh it.

    if failures:
        print("\nbench_gate failures:")
        for f in failures:
            print(f"  - {f}")
        return 1
    print(f"bench_gate: OK (platform={platform_tag()}, baseline={baseline_path})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
