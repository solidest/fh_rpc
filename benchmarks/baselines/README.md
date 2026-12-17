# Benchmark baselines (platform-specific)

`scripts/bench_gate.py` resolves the comparison baseline in this order:

1. `FH_BENCH_BASELINE` environment variable (used by CI cache).
2. `benchmarks/baselines/<platform>.json` where `<platform>` is e.g.
   `darwin-arm64` or `linux-x86_64`.
3. `target/bench_baseline.json` fallback.

## Capturing a platform baseline

Run on an otherwise idle runner and commit the resulting file explicitly:

```bash
cargo build --release
python3 scripts/bench_gate.py --runs 3 --save-baseline \
  --baseline benchmarks/baselines/$(uname -s | tr '[:upper:]' '[:lower:]')-$(uname -m \
  | sed 's/x86_64/x86_64/; s/arm64/arm64/').json
```

(On macOS `uname -m` is `arm64`; on x86_64 Linux it is `x86_64`.)

The checked-in `linux-x86_64.json` is an initial seed derived from the Darwin
baseline until the first Linux benchmark runner refreshes it with
`--save-baseline`; CI caches a per-runner baseline and compares against it
with `--soft` on pull requests (relative regressions are warnings) and hard
gating on main/scheduled runs. Absolute PRD targets, allocation/memory/CPU
budgets and codec ratios remain fatal on every run.

## Environment snapshot template (include in benchmark PRs/reports)

- Host / architecture: `<Apple M5 Max / arm64>` or `<Linux x86_64 runner>`
- OS/kernel version: `<uname -a>`; Rust toolchain: `<rustc --version>`
- Build profile: release (`lto = "thin"`, `codegen-units = 1`)
- Command: `python3 scripts/bench_gate.py --runs 3`
- Baseline file/platform tag and dependency lock (`Cargo.lock`) commit id
