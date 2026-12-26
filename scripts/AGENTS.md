# `scripts/` — tooling (outside the layer DAG)

Not C++ layers; ignored by `check_layering.py` (`IGNORED_PREFIXES`).

## Key files

- `check_layering.py` — include-lint. `python3 scripts/check_layering.py`
  must exit 0. Reads quoted `#include`s, ranks `common → … → server`
  (`executor/detail/` before `executor/`) and rejects the unconditional
  `FORBIDDEN_PATTERNS` edges (currently `expression/* -> database/*`)
  regardless of rank or allowlist. Exempts `build*`, `benchmark/`,
  `main.cpp`, `*_test*`/`*_fuzzer*`/`*_benchmark.*` — except the nine fuzzer
  harnesses in `PRODUCTION_FUZZERS` (built into `tinylamb_fuzz_lib` in
  `CMakeLists.txt`). Accepted debt lives in
  `DEFAULT_ALLOWLIST` (13 remaining structural edges; V3'/V4 debt resolved in
  Wave 10) — **pay it down by deleting lines, never extend it without
  rethinking placement**.
  Options: `--root DIR`, `--allowlist FILE`.
- `check_ooc_invariants.py` — OOC static invariant lint. Enforces allowlists on
  forced memory reservations (`ReserveForced`/`AddForced`), unconditional
  `QueryMemoryCharge::Add(` calls, full result materialization (`Collect`),
  eager row reads (`ReadAllRows` / `ReadAllPositioned`), and `grant_blind_rows`
  with strict case-sensitive budget API vocabulary; `python3 scripts/check_ooc_invariants.py`
  must exit 0.
- `check_perf_antipatterns.py` — governance/hot-path antipattern lint. Enforces
  allowlist upper bounds on self-referential `O(N²)` `X.reserve(X.size() + ...)`,
  raw `std::getenv(` outside `common/platform/process.cpp`, raw `std::thread`/
  `std::jthread`/`std::thread::hardware_concurrency()` outside permitted files,
  test-only literals (`"TESTENUM"`, etc.) in production C++, and undocumented
  `TINYLAMB_*` runtime env vars missing from `docs/environment_variables.md`;
  `python3 scripts/check_perf_antipatterns.py` must exit 0 (`--strict-stale` /
  `--print-allowlist` assist debt paydown).
- `check_docs_links.py` — Markdown relative-link, loopback-URL, and `docs/`
  path-reference lint across tracked non-`lean/` `.md` files (with
  `--include-lean` opt-in); `python3 scripts/check_docs_links.py` must exit 0.
- `check_tlaplus.py` — static integrity lint + optional `--sany`/`--tlc`
  (`--fast`) runner for `tlaplus/` specs, `cfg/*.cfg`, and `tlaplus/run.sh`;
  `python3 scripts/check_tlaplus.py` must exit 0.
- `check_code_budget.py` — ADR-0006 frozen legacy LOC ceiling guard over
  `executor/detail/fused_*.cpp`, `executor/detail/typed_stream_aggregate*.cpp`,
  `executor/relational_*.cpp`, and `query/*_rewrites.cpp` (baseline pinned to
  `phase2-complete`); `python3 scripts/check_code_budget.py` must exit 0
  (`--strict-stale` / `--print-baseline` assist paydown).
- `check_wiring.py` — static 0-caller, write-only, unused-field, and
  never-written wiring gate over governed optimizer, Lamb-IR, JIT, PAX/TLCS,
  stats, cost-model, and RPT headers (plus targeted Wave F hooks and the 5 new
  Phase 1 headers `op_traits.hpp`, `phys_type.hpp`, `tile_view.hpp`,
  `ir_editor.hpp`, `lowering_admission.hpp` gated on `min_phase=1` until the
  pre-G1 wiring sync). Uses a
  phase-expiring, strictly monotonic-decreasing `DEFAULT_ALLOWLIST`
  (`due_phase` in `0..4`, target 0 at G4); supports `--strict-stale`,
  `--phase N`, `--baseline JSON`, `--print-allowlist`, `--json`, and
  `--forbid-pipeline-datachunk` (auto-enabled at `--phase >= 1`, restricting
  `DataChunk` in `executor/detail/pipeline/` to the 2 boundary adapters), plus
  `DEFAULT_BASELINE_EXEMPTIONS` for explicit, audited `unmasked_preexisting` /
  `new_header` keys against `--baseline` (dangling/baseline-present keys fail
  closed, and total allowlist size must stay strictly below baseline when any
  exemption is exercised).
- `check_jit_ir_gate.py` — LLVM IR (`.pre.ll`/`.ll`), native object (`.o` via
  `llvm-objdump-23`, optional `--mca` via `llvm-mca-23`), `jit_stats*.json[l]`
  (`compiled`/`executed` + 6-stage `compile_us`), and `MemoryEffects::unknown`
  source-scan gate. Supports labeled `--dump-dir <label>=<path>`
  (`jit_test`, `sql`, `tpcds`, `const_div`, `default`), `--gate G0..G5`,
  `--baseline JSON`, and `--json`. At `G1+`, `hot_rsp_ratio` (`< 5%`) excludes
  diagnostic `Tier D` (`O0`) modules fail-closed (only when every `jit_stats`
  record for the module stem reports `tier == "D"`) and reports `Tier D`
  separately (`rsp_tier_d` / `rsp_all`); `G0` stays all-tier for baseline
  comparability. Stage 3 opt-in requirements: `--require-ht-probe`,
  `--require-narrow-lanes`, `--require-encoded-reads`,
  `--require-window-stage`, `--require-sort-stage`, and
  `--require-zero-probe-fallback` (with `--explain-log`).
- `check_rule_reachability.py` + `representative_sql_suite.sql` — runs or
  parses real-SQL `EXPLAIN` / `EXPLAIN ANALYZE` / `EXPLAIN (IR)` outputs to
  tabulate `cbo`/`rbo`/`phys`/`expr`/`lamb` rule firings and unexpected
  `downgrade=<op>:<reason>` tokens, and cross-checks
  `docs/ir/77-optimization-rules.md` status column (`--check-doc`,
  `--report-only`, `--only-tag`, `--jit-dump-dir`, `--baseline`,
  `--strict-stale`, `--phase N`, `--root`, `--json`). Uses an explicit,
  reason+phase-annotated `EXPECTED_SHADOWED_RULES` map (no blanket waivers) for
  rules intentionally shadowed in the default stack; `--strict-stale` fails if
  an entry re-fires or is deleted from its defining source file.
- `optimizer_probes.py` — 49+4 (`Q01`–`Q49` + `P50`–`P53`) separate-process
  reopen `EXPLAIN ANALYZE` regression suite checking errors, exact results,
  q-error, spill, granted memory, stage count, and `Plan nodes:` observability
  %, plus isolated `G1+` scale-join smoke probes (`S1_star_15way`,
  `S2_join_100way`, via `--include-scale-joins` or auto-enabled for
  `--gate G1..G5`) and `G0..G5` gate assertions (`G1` scale joins, `G2`
  `obs >= 90%` + `Q15`/`Q49` q-error, `G3` single-Memo/decorrelation/pushdown,
  `G4` `Q32` `IndexSkipScan` / `Q46` `IEJoin`, `G5` zero-spill & `<= 64 MiB`
  across all 53 probes; `--gate G0..G5`, `--filter`, `--json`, `--save-raw`,
  `--list-probes`).
- `run_clang_tidy.py` — runs `clang-tidy` across translation units in
  parallel locally (`--jobs`; no remote/distributed mode).
- `verify_all.sh` — configures and builds the verification build directory
  (`cmake -S ... -B ... -G Ninja`, `cmake --build`), then runs `ctest`,
  `check_layering.py`, `check_ooc_invariants.py`, `check_perf_antipatterns.py`,
  `check_docs_links.py`, `check_lean_refs.py`, `check_tlaplus.py`,
  `check_code_budget.py`, and `check_wiring.py --strict-stale` (plus optional
  env-gated `WIRING_PHASE`, `FORBID_PIPELINE_DATACHUNK`,
  `RUN_RULE_REACHABILITY`, and `RUN_JIT_IR_GATE` / `JIT_IR_DUMP_DIR`).
- `clean_root_artifacts.py` — sweeps leftover `.db`/`.log`/benchmark
  artifacts (`--dry-run` supported); fuzzer crash/timeout inputs and
  `*-repro-*.test` files are removed only with `--fuzz-artifacts`; stale
  `tinylamb-spill-*.bin` files owned by the current user in the system temp
  dir are removed only with `--include-temp` (minimum age controlled by
  `--temp-min-age`, default `3600` seconds).
- `bench_gate.py` — compares benchmark JSON/TSV against the
  `BenchmarkHistory.md` baseline section; exits 1 past threshold.
- `roadmap_bench.py` — fast reproducible Phase 0–3 A/B benchmark harness
  (`run` / `compare` / `list-lanes`) over built C++ binaries (`tinylamb`,
  `tinylamb_tpcds_compare`, `tinylamb_tpcds_benchmark`,
  `tinylamb_tpcc_benchmark`, `tinylamb_ooc_baseline_measure`,
  `tinylamb_expression_jit_benchmark`) for warm in-process SQL sessions
  (`sql_session`, 500k rows default, pure execution latency without per-query
  parser startup), 1T–32T multicore scaling, OOC memory budgets
  (`ooc_sql`: `512M`/`1G`/`always-spill`; `ooc_spill`: tight `32M` & `64M`
  query budgets on 500k rows exercising the grant-splitting policy and
  verifying real `spill_bytes > 0`, latency, and Peak RSS; explicit `<q>/<op>`
  diagnostic pairs remain opt-in), high-cardinality GROUP BY, multi-table JOIN, opt-in high-scale
  TPC-DS (`tpcds_s10`, excluded from `DEFAULT_LANES`, `--tpcds-s10-scale`
  default `10`, `--tpcds-s10-runs`), and OLTP; emits JSON
  and Markdown tables with geomean, median, p90, win rate, and drop-best-1
  metrics.
- `ce_bench.py` — opt-in offline cardinality-estimation harness (`run` /
  `run-lanes` / `compare` / `list-queries` / `list-lanes`, stdlib-only, no
  network fetch) over a built `tinylamb` binary; parses
  `EXPLAIN (ANALYZE, FORMAT JSON)` and text `EXPLAIN ANALYZE` (`Plan nodes:`)
  for a deterministic synthetic suite (lanes: `4k` default, `40k`, `200k` with
  chunked `<16 MiB` stdin loading, `reopen` same-session vs reopen drift,
  `oor_append` post-`ANALYZE` ascending append, and opt-in `block_sample`
  `>32,768`-page heap table via `--include-block-sample` or
  `--lane block_sample`) or external `--data-dir` SQL+CSV suites (JOB /
  STATS-CEB), emitting JSON and Markdown `q-error` summaries
  (geomean/p50/p90/p99/max).
- `frontier_bench.py` — opt-in offline Phase 4–5 synthetic benchmark suite
  (`list-cases` / `run` / `compare`, stdlib-only, chunked `<16 MiB` stdin,
  reopened warm-session `EXPLAIN ANALYZE` + exact/ANN oracle verification)
  covering 14 deterministic cases across `IndexSkipScan`, `IEJoin`,
  `VECTOR_SEARCH` (pre/post/exact), `MERGE` (forced spill), `M12AsyncTierUp`
  (async vs `TINYLAMB_JIT_SYNC=1` parity + cold/warm timing), `DHJ`,
  `Yannakakis+`, `Parachute` (optional `--compact-bin`), `FreeJoin`
  (triangle/4-clique), `L1a`, and `MV` SPJG (match, rollup, DML stale
  invalidation, `REFRESH`/`DROP`); supports
  `--gate G4|G5`, `--require-supported`, `--scale`, `--only`, `--json`,
  `--markdown`, `--save-raw`, and `compare` (`--fail-on-diff` default on).
- `p6_stress_bench.py` — Phase 6 deterministic CLI stress harness
  (`list-cases` / `run` / `compare`, stdlib-only, reuses `frontier_bench.py`)
  covering 37 self-verifying cases across all 5 audit focus areas (`subq` incl.
  `S1`–`S5`/`S9` regressions, `joins`, `mem`, `dict`, `agg`) with extended
  `EXPLAIN ANALYZE` telemetry (`unaccounted_rss`, pools, `downgrade=`, dict/agg
  batches, `compact_merge_width`, spill depth).
- `compliance_summary.py` — runs the `googlesql_compliance_test` binary and
  aggregates results. Default is `build/googlesql_compliance_test`; pass
  `--binary PATH` to use a custom build directory (e.g. `build-fuzz/`).
- `expr_oracle.py` — Python oracle for Lisp S-expressions with GoogleSQL
  semantics (`[PY-DIFF]` marks intentional divergences).
- `fetch_googlesql_compliance.py` — fetches
  `google/googlesql@2026.7.2` testdata (keep in sync with the
  `TINYLAMB_GOOGLESQL_VERSION` CMake variable).
- `oci_fuzz.sh` + `remote_fuzz_supervisor.sh` + `fuzz_collector.py` —
  continuous remote SQL fuzzing & failure collection pipeline on `ssh oci`
  (`deploy`, `status`, `collect`, `logs`, `start`, `stop`, `restart`); keeps
  active DB/WAL/corpus/logs on `tmpfs` (`/tmp/tinylamb-fuzz`); each fuzz
  worker parses through its own zygote socket
  (`TINYLAMB_GOOGLESQL_ZYGOTE_SOCK=/tmp/googlesql_zygote_<worker>.sock`; the
  watchdog maintains `/tmp/googlesql_zygote{,_1.._5}.sock`, and the base
  `/tmp/googlesql_zygote.sock` serves replay/test paths).
  Supervisor worker 5 runs the out-of-core campaign (`ooc_fuzz.py run` over
  `build-fuzz/sql_ooc_fuzz`, `TINYLAMB_FUZZ_OOC_*` knobs); `collect` mirrors
  its signature buckets and replayable traces to `.fuzz_findings/ooc/` —
  see `docs/ooc_fuzzing.md`. `deploy` clears remote findings: `collect` first.
- `build_googlesql_parse.sh` — builds a native `aarch64` / `x86_64`
  parser-only `execute_query` binary from `google/googlesql` (`2026.7.2`) with
  a built-in zero-fork Unix-domain socket daemon (`--zygote_sock` /
  `GOOGLESQL_ZYGOTE_SOCK`), replacing QEMU x86_64 emulation on ARM64.
- `oci_small_fuzz.sh` + `remote_small_fuzz_supervisor.sh` — continuous
  low-memory (`nice -n 19`, `-rss_limit_mb=192`) in-process C++ fuzzing
  controller and supervisor for `ssh oci-small1` and `ssh oci-small2`.
- `build_gantt.py` — distributed clean-build timeline viewer. Runs a clean
  build through `tools/distcomp` (starts `distcomp_coord --trace`), then
  renders ONE self-contained HTML Gantt chart: X = elapsed time, Y = bands for
  CPU core / distcomp slots on both machines plus link, archive, and other
  tasks (hover detail, zoom; idle compile slots are visible).
  Data joined from `<build>/.ninja_log` + the coordinator's JSONL trace
  (`<build>/distcomp_trace.jsonl`). Output: `<build>/gantt.html`.
  `--no-build` re-renders from the last run; `--sync-src` rsyncs the source
  tree to the remote first (the remote compiles files from ITS own disk).
- `ctest_gantt.py` — distributed **ctest** timeline viewer sharing the same
  HTML template (imports `build_gantt`). Schedules every test itself from a
  global queue (`ctest -N` list) executed one-at-a-time via `ctest -I n,n` by
  L local + R remote worker threads (ssh ControlMaster-multiplexed), so
  per-test start/end/host/worker are exact; rsync reuses
  `distributed_ctest.run_rsync`. Output: `<build>/ctest_gantt.html` (bars =
  tests, pass/fail/skip colors, failure tails, workers-per-row, in-flight
  strip). `-R/-E`, `--no-sync`, `--local-only` supported; exits 1 on failures.
