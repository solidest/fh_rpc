# Benchmark baselines (platform-specific)

`scripts/bench_gate.py` resolves the comparison baseline in this order:

1. Explicit `--baseline <path>`.
2. `FH_BENCH_BASELINE` environment variable (used by the CI cache).
3. `target/bench_baseline.json` (local working baseline).
4. Checked-in `benchmarks/baselines/<platform>.json` (read-only fallback).

`--save-baseline` without an explicit path always writes
`target/bench_baseline.json` (or `FH_BENCH_BASELINE` when set); it never
silently overwrites the checked-in platform baseline directory. To refresh a
checked-in platform baseline, pass `--baseline benchmarks/baselines/<tag>.json`
explicitly and commit the resulting file.

## Capturing a platform baseline

Run on an otherwise idle runner and commit the resulting file explicitly:

```bash
cargo build --release
python3 scripts/bench_gate.py --runs 3 --save-baseline \
  --baseline benchmarks/baselines/$(uname -s | tr '[:upper:]' '[:lower:]')-$(uname -m \
  | sed 's/x86_64/x86_64/; s/arm64/arm64/').json
```

(On macOS `uname -m` is `arm64`; on x86_64 Linux it is `x86_64`.)

Only `darwin-arm64.json` is currently a measured checked-in baseline. There is
no Linux seed copied from Darwin: the Linux CI `bench-gate` job bootstraps its
own platform baseline in the runner cache on the first non-PR run and then
compares subsequent runs against that cache (`--soft` on pull requests,
hard on main/scheduled runs). Absolute PRD targets, allocation/memory/CPU
budgets and codec ratios remain fatal on every run.

## Environment snapshot template (include in benchmark PRs/reports)

- Host / architecture: `<Apple M5 Max / arm64>` or `<Linux x86_64 runner>`
- OS/kernel version: `<uname -a>`; Rust toolchain: `<rustc --version>`
- Build profile: release (`lto = "thin"`, `codegen-units = 1`)
- Command: `python3 scripts/bench_gate.py --runs 3`
- Baseline file/platform tag and dependency lock (`Cargo.lock`) commit id
