# `benchmark/` — above all layers, may include anything

Standalone benchmark binaries (plus the `tinylamb_tpcc` workload library, which
is also linked by `tpcc_workload_test` / `tpcc_workload_extra_test`); never
linked into DB core libraries. TPC-H DBGEN is
an executable build dependency of the TPC-H benchmark alone (pinned commit,
not fetched for normal builds).

## Key files

- `tpch_benchmark.cpp` + `tpch_queries.hpp` (all 22 queries; kept unchanged
  for historical comparability) + `tpch_standard_queries.hpp` (opt-in
  `--standard-tpch` variant: `NOT NULL`, all 8 `PRIMARY KEY`s, all 7
  single-column `FOREIGN KEY`s, and unmodified Q19/Q20/Q21; also wired as the
  opt-in `tpch_std` lane in `../scripts/roadmap_bench.py`) →
  `tinylamb_tpch_benchmark` (**`EXCLUDE_FROM_ALL`**: `cmake --build build
  -j --target tinylamb_tpch_benchmark`; usage
  `./build/tinylamb_tpch_benchmark /tmp/tpch.db --scale-factor 1 --data-dir …
  [--standard-tpch]`). Known gap: `lineitem`'s composite FK
  `(l_partkey, l_suppkey) -> partsupp(ps_partkey, ps_suppkey)` is omitted
  because `tinylamb` rejects multi-column `FOREIGN KEY`s (not silently
  weakened); `tpch_standard_test.cpp` verifies the standard DDL, the composite
  FK rejection, and all 22 standard queries offline without DBGEN. Note the
  bulk loader uses `Table::Insert` directly (`NOT NULL` + PK unique indexes
  enforced; FK checks live in `executor/foreign_key.*`).
- `tpcc_benchmark.cpp` + `tpcc_workload.{hpp,cpp}` →
  `tinylamb_tpcc_benchmark` / `tinylamb_tpcc` lib (multi-client OLTP, TPS +
  per-type latency; callgrind-capable).
- `pg_read_benchmark.cpp` → `tinylamb_pg_read_benchmark`: raw-socket parallel
  read load generator, links `tinylamb::common` and `Threads` only (no DB link).
- `expression_jit_benchmark.cpp` →
  `tinylamb_expression_jit_benchmark` (**`EXCLUDE_FROM_ALL`**): scalar-vs-JIT
  on INT64 filters, reports compile ms + break-even row count (LLVM
  availability probe).
- `ooc_baseline_measure.cpp` →
  `tinylamb_ooc_baseline_measure` (**`EXCLUDE_FROM_ALL`**): measures pooled
  tracked memory (`ProcessMemoryBudget`) and unaccounted RSS across load and
  self-join execution.
- `lean_opt_benchmark.cpp` →
  `tinylamb_lean_opt_benchmark` (**`EXCLUDE_FROM_ALL`**): comparative OFF-vs-ON
  benchmark spanning the integrated Lean optimization workloads under
  `lean/TinylambOpt/`.
- `fts_benchmark.cpp` → `tinylamb_fts_benchmark` (**`EXCLUDE_FROM_ALL`**):
  full-text search index benchmark (build explicitly with `--target tinylamb_fts_benchmark`).
- `tpcc_tcp_benchmark.cpp` → `tinylamb_tpcc_three_benchmark`
  (**`EXCLUDE_FROM_ALL`**): external-client three-engine TPC-C TCP benchmark
  driver (`TINYLAMB_TPCC_EXTERNAL_ONLY=1`; build explicitly with
  `--target tinylamb_tpcc_three_benchmark`).
- `tpcds_benchmark.cpp`, `tpcds_compare.cpp`, `tpcc_tcp_benchmark.cpp`,
  `spsc_aggregation_benchmark.cpp`, `wasm_spike/` — TPC-DS, external-client
  TPC-C, SPSC aggregation, and WASM execution spike runners/benchmarks.

Gate: `../scripts/bench_gate.py` compares against `../BenchmarkHistory.md`
(paths relative to this directory; both files live at the repository root).
