# Working with the `tinylamb` Project

`tinylamb` is a C++20 RDBMS: GoogleSQL frontend, Cascades optimizer,
three-tier expression engine (AST / Bytecode / LLVM JIT), hybrid
row+PAX/TLCS storage, logical WAL, MVCC, LSM-Tree/HNSW/search indexes,
morsel-driven out-of-core (OOC) pipeline execution, and a PostgreSQL v3
(Simple + Extended Query) server.

> **Core rule — one canonical path, no ad-hoc side paths.**
> This repository previously grew to ~723K production C++ LOC via overlapping
> execution stacks, benchmark-specific fast paths, and default-OFF experimental
> modules, and was consolidated to ~297K LOC (target envelope: **250K–300K**).
> **Do not add parallel fast paths or query-shape shortcuts.** Fix and extend
> the single canonical path so it is complete, fast, parallel, and OOC-safe.

Each directory has its own `AGENTS.md` (24 total). **Before touching code in a
directory, read its `AGENTS.md` first.** If `AGENTS.local.md` exists in the
repository root, read it as well for machine-specific rules and workflows.

---

## 1. Project Overview & Architecture

### 1.1 End-to-End Query & Data Flow

```
Entry: main.cpp (CLI) | server/postgres_server.* (PGWire v3, worker pool)
       | server/adbc_driver.cpp (ADBC) | cloud/flock/ (distributed gRPC)
  │
  ▼
SqlEngine::Execute / Prepare (query/sql_engine.hpp) over TransactionContext
  │  (EXPLAIN [ANALYZE] is stripped here as a Prepare-level prefix)
  ▼
Parse & Cache: googlesql_frontend.* (external `execute_query --mode=parse`,
  syntax prepasses, 16-shard parse cache) -> googlesql_ast_visitor.*
  -> Statement IR (expression/statement.hpp)
  -> sql_template.* / plan_cache.hpp (fingerprint & literal-slot replay)
  -> sql_normalizer.* + join_reduction.* (general normalization only)
  │
  ├── DDL / Catalog ──► database/ (Database, CatalogReader, TransactionContext)
  ├── DML (INSERT/UPDATE/DELETE/MERGE) ──► executor/{insert,update,delete,foreign_key}.*
  │                                        + query/sql_engine_statements.cpp
  ▼
Optimize (SELECT/WITH, 3 value-passed rule sets via OptimizerOptions):
  ExpressionRuleSet (expression/rewrite.cpp)
  -> plan/query_data.* + cascades::RuleSet (plan/cascades*.cpp)
  -> DefaultImplementationRules (plan/implementation_rules.cpp)
  + plan/rpt_transfer_pass.* + table/table_statistics.*
  │
  ├── [CANONICAL] PipelineLowering (executor/pipeline_lowering.*)
  │   & TryLowerGroupedStatementToPipeline (query/grouped_pipeline_lowering.*)
  │     -> PipelineGraph (executor/detail/pipeline/pipeline_ir.*, pipeline_ops.*)
  │     -> OOC sinks/sources (ooc_{group_agg,hash_join,sort_distinct,window,
  │        setop_incsort}_sink.cpp, ooc_join_cte_sources.cpp)
  │        built on executor/detail/ooc/ (alloc_safe, chunk_codec,
  │        spillable_store, external_sorter, recursive_partitioner)
  │     -> Streaming batch leaves in executor/ (NextBatch(DataChunk*, 1024)):
  │        full_scan, index_scan, index_only_scan, skip_scan_distinct,
  │        lookup_join, late_materialization_join, zigzag_join,
  │        selection, projection, limit, table_sample, values, unnest,
  │        constant_executor
  │
  └── [FROZEN FALLBACK — shrink-only, ADR-0006] RelationalPlan -> RelationalExecutor
        executor/relational.cpp + relational_{derived,projection,set_ops}.cpp
        (plus legacy Relation helpers in executor/detail/).
        Visible as `legacy_source_ms > 0` in pipeline EXPLAIN ANALYZE metrics
        (e.g. ROLLUP, complex multi-CTE UNION ALL, unlifted correlated shapes).
  │
  ▼
Expressions (expression/): AST (ground truth) -> Bytecode VM -> LLVM ORC JIT
  (optional, TINYLAMB_HAS_LLVM, narrow INT64/stage kernels)
  + DataChunk / SelectionVector / ZoneMap + ScalarFunctionId (function_registry.hpp)
  │
  ▼
Storage, Indexing & Durability:
  table/: Table, FullScanIterator, LSTableStore (lstable_bridge.*),
          persistent TlcsFile (tlcs_file.*), PaxNative (pax_chunk/pax_chunk.hpp,
          11 dense schemes 0..10, kPaxSchemeCount == 11), search_index.* (bigram)
  index/: LsmIndex (BPlusTree is a compat alias), HnswIndex, IndexScanIterator
  page/:  PageManager (RowPage, cold eviction to <db>.blocks.<gen>,
          uncommitted overlays, OutOfLineStore, columnar stubs)
  recovery/: Logger (logical WAL), CheckpointManager (fuzzy), RecoveryManager
  transaction/: TransactionManager (MVCC, write-intents, large-txn spill)

Cross-cutting runtime (common/):
  ProcessMemoryBudget (kStorage/kColumnar/kQuery/kTx) | QueryMemoryCoordinator &
  QueryMemoryGrant (LocalBatchCache, ComputeEffectiveDop) | SpillStore |
  ParallelWorkerCount & RunParallelTasks (cgroup/affinity/OOC/deadline-aware)
```

### 1.2 Subsystem & Status Map

| Area | Directory (has `AGENTS.md`) | Status | Role & key entry points |
|---|---|---|---|
| Runtime & primitives | `common/`, `type/` | Canonical | `StatusOr`, `ValueType`, memory budgets, grants, `SpillStore`, parallel pool, `Value`/`Row`/`Schema`, collations |
| Storage band | `page/`, `recovery/`, `transaction/` | Canonical | Single layering rank: `PageManager`, logical WAL/checkpoint/recovery, MVCC & write-intents |
| Indexes & tables | `index/`, `table/`, `database/` | Canonical | `LsmIndex`, `HnswIndex`, `Table`, `LSTableStore`, `TlcsFile`, 11-scheme `PaxChunk`, stats, catalog/DDL |
| Expressions & batch IR | `expression/` | Canonical | AST/Bytecode/JIT, `function_registry.hpp`, `statement.hpp`, `data_chunk`, `selection_vector`, `zone_map` |
| OOC pipeline runtime | `executor/detail/{ooc,pipeline}/` | Canonical | `PipelineGraph`, `Sink` (`Consume`→`Combine`→`Finalize`, `OnSpillRequested`), spillable primitives |
| Shared relational helpers | `executor/detail/` (shared) | Canonical | `aggregate_accumulator`, `expression_eval` (group-key contract), `function_eval`, `scan_filter`, `window_eval`, `explain_format`, `work_table_index`, `rpt_transfer_graph`, `hash_join_mode.hpp` |
| Legacy relational fallback | `executor/relational*.cpp` & rest of `executor/detail/` | **Frozen / shrink-only** | `RelationalExecutor` (`relational.cpp`, `relational_{derived,projection,set_ops}.cpp`) + `relation`, `build_input`, `planning_heuristics`, `subquery_runtime`, `relational_sort_limit`, `scan_source`, `inner_row_join`, `row_join`, `query_memory`, `spill_file` (`relational_factory.cpp` is the `Plan::EmitExecutor` factory, also LOC-capped) |
| Optimizer | `plan/` | Canonical | `QueryData`, Cascades memo/search/rules, `implementation_rules.cpp`, `rpt_transfer_pass.hpp`, `Plan` nodes |
| Lowering & leaves | `executor/` | Canonical | `pipeline_lowering.*`, streaming `ExecutorBase` leaves, DML, `foreign_key.*`, `simd_comparison.*` |
| SQL frontend | `query/` | Canonical | `SqlEngine`, `googlesql_frontend.*`, `sql_normalizer.*`, `join_reduction.*`, `plan_cache.hpp`, `sql_template.*`, `grouped_pipeline_lowering.*` |
| Server / cloud / tools | `server/`, `cloud/`, `tools/` | Canonical (some optional) | PGWire v3, `adbc_driver.cpp` (optional ADBC), `cloud/flock/` (optional gRPC), `tools/distcomp/` |
| Tooling & specs | `benchmark/`, `cmake/`, `scripts/`, `docs/`, `tlaplus/`, `lean/` | Support | Benchmarks, CMake helpers, lints/fuzz runners, normative docs & ADRs (`docs/opt/` is a book guide), TLA+ specs |

### 1.3 Layer DAG & CMake Mapping

Upper layers may include lower layers, never the reverse. Enforced by
`scripts/check_layering.py` (include-lint). Accepted debt lives in
`DEFAULT_ALLOWLIST` (**13** exact edges: `index->table=3`,
`table->expression=7`, `relational->executor=3`; former V3'/V4 debt is
resolved). `FORBIDDEN_PATTERNS` unconditionally bans
`expression/* -> database/*` (cannot be allowlisted). Stale allowlist entries
fail with exit 1.

```
common -> type -> storage(page/ + recovery/ + transaction/) -> index
       -> table -> database -> expression -> relational(executor/detail/)
       -> plan -> executor -> sql(query/) -> server -> cloud -> tools
[above all] main.cpp, benchmark/, *_test*, *_fuzzer*, *_benchmark*
```

CMake mapping (`CMakeLists.txt`): `tinylamb_common` … `tinylamb_executor` are
declared with `tinylamb_add_layer`: `tinylamb_common`, `tinylamb_type`,
`tinylamb_page` (page+recovery+transaction, one rank), `tinylamb_index`,
`tinylamb_table` (**includes `index/index_scan_iterator.cpp`** to avoid a
table<->index cycle), `tinylamb_database`, `tinylamb_expression` (includes
`statement.hpp`, `data_chunk`, `selection_vector`, `zone_map`),
`tinylamb_executor` (**`plan/` + `executor/` + `executor/detail/`**, including
`plan/query_data.cpp`); `tinylamb_sql` and `tinylamb_postgres_server` are
plain `add_library` targets. SQL fuzzers live exclusively in
`tinylamb_fuzz_lib` (`tinylamb::fuzz_lib`, `EXCLUDE_FROM_ALL`) and are never
linked into production libraries or binaries.

When unsure where code belongs: **place it in the lowest valid layer.** See
[`ARCHITECTURE.md`](ARCHITECTURE.md) (§3 placement table, §4 lint rules,
§5 allowlisted edges, §6 governance gates).

---

## 2. Modification & Optimization Policy (Mandatory)

### 2.1 Where a Change or Optimization Belongs

| Problem / Goal | Canonical destination | Do NOT do this |
|---|---|---|
| Query is slow with `legacy_source_ms > 0` or hits `RelationalPlan` | Lower the general query shape into `executor/pipeline_lowering.*` or `query/grouped_pipeline_lowering.*` + `executor/detail/pipeline/` | Optimize `RelationalExecutor` or add shortcuts in `relational*.cpp`, `build_input.cpp`, `subquery_runtime.cpp`, or `row_join.cpp` |
| Join / agg / sort / top-N / distinct / window / set-op is slow | Improve the general OOC sink/source in `executor/detail/pipeline/` or primitive in `executor/detail/ooc/` (keep `Consume`→`Combine`→`Finalize`, `OnSpillRequested`, `QueryMemoryGrant`, timeout checks) | Add standalone Volcano operators, hand-fused query-shape operators, or unbudgeted in-memory bypasses |
| Bad join order, missing pushdown, or algebraic rewrite | Add a sound, general rule in `expression/rewrite.cpp`, `plan/cascades*.cpp`, or `plan/implementation_rules.cpp`, or fix stats/cost in `table/table_statistics.*` | Add query-shape AST rewrites in `query/sql_normalizer.cpp` or `query/*_rewrites.cpp` |
| Expression or scalar function is slow / missing | AST first (`expression/`), shared `ScalarFunctionId` (`expression/function_registry.hpp`), then `bytecode.*`, then narrow INT64/stage kernels in `jit.*` | Add query-specific IR generators or ship bytecode/JIT without AST parity |
| Scan / storage / compression is slow | Improve `table/tlcs_file.*`, `table/lstable_bridge.*`, `table/full_scan_iterator.*`, or the existing 11 `PaxChunk::Scheme`s (`0..10`) | Add a new compression scheme unless it Pareto-dominates and replaces an existing one (keep 8–12 total) |
| Shared runtime primitive needed | Reuse `common/{hash,flat_hash_map,container_util,runtime_filter,memory_budget,query_grant,parallel_work}.hpp`, `common/spill/spill_store.hpp`, `common/platform/process.hpp` | Roll one-off hash maps, thread pools, spill files, or env-var parsers |
| New SQL syntax | `query/googlesql_frontend.*` + `expression/statement.hpp` + `SqlTemplate::BindSelect` (if templatable) + `SqlEngine` route (+ `Plan` node if optimized) | Add a second parser or bypass `Statement` IR |

### 2.2 Strictly Prohibited

1. **No query-shape or benchmark-overfit fast paths.** Do not add
   TPC-H/TPC-DS/ClickBench-specific branches, hand-fused operators, or
   `*_fastpath.cpp`. `scripts/check_code_budget.py` freezes
   `executor/detail/fused_*.cpp`, `executor/detail/typed_stream_aggregate*.cpp`,
   `executor/relational_*.cpp` (4 remaining files, 5,309 LOC), and
   `query/*_rewrites.cpp` — **never evade it** by putting new ad-hoc fast paths
   in `executor/relational.cpp`, `executor/detail/*.cpp`,
   `query/sql_normalizer.cpp`, or differently named files.
2. **No incomplete ("happy-path-only") optimizations.** Every optimization must
   preserve full SQL and engine semantics: 3-valued logic / `NULL`, `NaN` and
   `-0.0` (peer/group folding via `CanonicalDistinctValue` /
   `EqualUnderCollation`), collations (`und:ci`), signed/unsigned comparisons,
   integer overflow / `INT64_MIN / -1` / division-by-zero, error-suppression
   and short-circuit order, outer-join null-rejection, `ORDER BY` ties, MVCC
   snapshot visibility and `LayoutGeneration` (never cache plans relying on
   measured clustered order), OOC spill and memory-budget accounting,
   cooperative statement timeouts, and `plan_cache.hpp` /
   `SqlTemplate::BindSelect` metadata fidelity. Never silently drop `Status`
   errors or omit spill handling.
3. **No default-OFF speculative features or dead code.** Do not land
   `TINYLAMB_ENABLE_*` paper prototypes, unconnected helpers (including
   `lean/`-only bridge headers with zero production callers), or keep an old
   path alive beside its replacement. Follow one-in, one-out to stay in the
   250K–300K production C++ LOC envelope.
4. **No resurrecting retired subsystems**
   ([ADR-0006](docs/adr/0006-ooc-parts-on-new-sinks-only.md)). All of the
   following are retired/deleted: `parser/` and `legacy/`, `PagePool`,
   `LockManager`, `TINYLAMB_EXEC_ENGINE=legacy`, standalone Volcano
   blocking/scan/join operators (`hash_join`, `merge_join`, `cross_join`,
   `apply`, `aggregation`, `sort`, `topn`, `distinct`, `window`,
   `set_operation`, `parallel_scan`, `bitmap_scan`,
   `multi_index_covering_scan`, `pdqsort`), `fused_*.cpp`,
   `typed_stream_aggregate*.cpp`, `query/*_rewrites.cpp`, the deleted
   `executor/relational_*.cpp` shards, `columnar_table`, `pax_jit`,
   `table/memtable/`, `table/sorted_run/`, the standalone `PaxChunk` file
   container, B+Tree `IndexReservation`, default-OFF modules
   (`polar_adaptive_router`, `vectorized_chunk_compactor`,
   `dynamic_flat_filter`, `join_memory_planner`,
   `TINYLAMB_ENABLE_PREBUILT_SCALAR`), unconnected Lean-bridge helpers
   (`BlockKleene`, `TrigramBlockSummary`, `BlockBloomSignature`),
   `BaseRelationArena`, and `Relation::virtual_null_rows`.
5. **No hot-path or concurrency antipatterns** (enforced by
   `scripts/check_perf_antipatterns.py` and `scripts/check_ooc_invariants.py`):
   - No `X.reserve(X.size() + ...)` — use `ReserveGeometric` or pre-size.
   - No raw `std::getenv` — use `platform::GetEnv`, `platform::EnvTruthy`
     (treats `0`/`false`/`off`/`no` as false), or `ReadEnvUnsignedSize`.
   - No raw `std::thread`, `std::jthread`, `hardware_concurrency()`, or
     hardcoded 8/16-thread caps — use `ParallelWorkerCount` / `RunParallelTasks`
     (inherits CPU affinity, cgroup quota, admission budget, OOC scope, and
     statement deadline).
   - No unbudgeted `thread_local`/`static` caches, global test mutexes,
     strong-ref registries, or per-row shared atomics (batch in TLS).
   - No test-only literals in production code.
   - No new `TINYLAMB_*` env var without updating
     [`docs/environment_variables.md`](docs/environment_variables.md) (and
     `query/plan_cache.hpp` if it affects plans) plus a retirement plan.
6. **No relaxing gates or formatting.** Never grow `DEFAULT_ALLOWLIST` in
   `check_layering.py`, `check_ooc_invariants.py`, or
   `check_perf_antipatterns.py`; never raise `check_code_budget.py` ceilings or
   CTest `TIMEOUT 60`; never edit `.clang-format` or add `clang-format off` /
   macro-packing to hide LOC; never link fuzzers into production targets; no
   wall-clock `EXPECT_LT` in unit tests.
7. **Architecture symmetry & commit hygiene.** New SIMD must be portable or
   AVX2/NEON-symmetric. Keep **one intent per commit** (bisectable; no grab-bag
   commits). Update normative docs in the same change whenever behavior
   changes.

### 2.3 Required Verification Gate for Optimizations

Summary of the 8 merge gates in [`ARCHITECTURE.md`](ARCHITECTURE.md) §6:

1. **Diagnose first**: inspect `EXPLAIN ANALYZE` (`legacy_source_ms`, planning
   vs execution time, `spill_bytes`, RSS) and profile before editing.
2. **Prove semantic parity**: add a unit test in the same layer; pass
   `expression/differential_test.cpp` for expression edits; run SQL oracle
   fuzzers / `sql_ooc_fuzzer` (see §4) after touching optimizer, executor,
   expression, or OOC/storage code.
3. **Prove E2E A/B benefit** (for performance changes): run
   `scripts/roadmap_bench.py` (`run` + `compare`) and `scripts/bench_gate.py`.
   Do not judge by a single query, a synthetic microbenchmark, or cold
   parse-dominated `runs=1` totals — check **pure `exec_ms`, geomean, median,
   p90, win rate, drop-best-1, 1T→multi-T scaling, peak RSS / `RSS - tracked`,
   `spill_bytes`, and 0 row-count diffs**. Record notable runs in
   [`BenchmarkHistory.md`](BenchmarkHistory.md).
4. **Pass all 6 lints and CTest**: run the §4 commands (pass `--strict-stale`
   on `check_ooc_invariants.py`, `check_perf_antipatterns.py`, and
   `check_code_budget.py`, tightening baselines when you shrink debt).

---

## 3. Project-Wide Invariants

1. **`StatusOr<T>` error handling** (`common/status_or.hpp`): public storage,
   catalog, executor, and query APIs return `Status` / `StatusOr<T>` and must
   not let exceptions escape across `Status` boundaries (internal codec bounds
   checks such as `Row::DeserializeBounded` are caught and translated to
   `Status::kCorrupt` / `false` at boundary callers; legacy `exc_shim.hpp`
   helpers are transitional). Macro form is 3-arg:
   `ASSIGN_OR_RETURN(type, value, expr)` (plus `ASSIGN_OR_ASSERT_FAIL`,
   `ASSIGN_OR_CRASH`, `COERCE`).
2. **`PageRef` RAII** (`page/page_ref.hpp`): latches the in-memory `Page` on
   construct and unlocks on destroy (`PageUnlock()` releases early). Never hold
   a raw `Page*` across latch release (`PagePool` is retired; pages live under
   `PageManager` and persist to `<db>.db` on LSM compaction or explicit
   `WriteCheckpoint` — no final snapshot is written at shutdown; the WAL is
   replayed on next open).
3. **Expression ground truth**: AST `Expression::Evaluate` is the semantic
   reference. New operators go AST-first, then Bytecode; JIT only mirrors
   narrow INT64/stage kernels. `expression/differential_test.cpp` must pass.
4. **WAL-before-data**: `CheckpointManager::WriteCheckpoint` waits for
   `Logger::WaitForDurable(durable_target)` before writing the `<db>.db`
   snapshot and recycling WAL segments; never bypass it. See
   [`docs/recovery_invariants.md`](docs/recovery_invariants.md) and
   [`docs/wal_format.md`](docs/wal_format.md).
5. **Lock ordering**: [`docs/lock_order.md`](docs/lock_order.md) is normative.
   Page content latch (`PageRef`) vs MVCC write-intent
   (`TransactionManager::AcquireWriteIntent`) are distinct — do not conflate
   them (`LockManager` is retired).
6. **Plan/executor split**: `plan/` holds logical/plan info only (0 upward
   edges to `executor/`); concrete `EmitExecutor` implementations live in
   `executor/relational_factory.cpp` (routing blocking ops to
   `PipelineLowering`).
7. **SQL entry points**: `SqlEngine::Execute` / `Prepare`
   (`query/sql_engine.hpp`) over `TransactionContext`. `EXPLAIN [ANALYZE]` is a
   `Prepare`-level string prefix for `SELECT`/`WITH` and DML
   (`INSERT`/`UPDATE`/`DELETE`/`MERGE`) — there is no `kExplain` statement
   type.
8. **Single SQL frontend**: `query/` + external `execute_query --mode=parse`
   child process. The hand-written `parser/` and `legacy/` are removed; nothing
   may reference or re-add them.
9. **Server protocol**: PostgreSQL v3 Simple Query (`Q`) and Extended Query
   (`Parse`/`Bind`/`Describe`/`Execute`/`Close`/`Sync`/`Flush`) with Text
   (`format=0`) and Binary (`format=1`, big-endian int8/float8/date + raw
   UTF-8 text) result formats; unsupported frontend message types fail with
   SQLSTATE `0A000`.
10. **OOC memory accounting & error codes**
    ([ADR-0003](docs/adr/0003-memory-budget-thresholds.md),
    [ADR-0004](docs/adr/0004-query-memory-grants.md),
    [ADR-0012](docs/adr/0012-memory-limit-error-code.md)): new pipeline/OOC
    buffers must be tracked under `QueryMemoryGrant` / `ProcessMemoryBudget`
    and spill via `SpillStore` (never accumulate grant-blind `Row`/`DataChunk`
    vectors). Return `kMemoryLimitExceeded` (SQLSTATE `53200`) for memory/OOM,
    `kNoSpace` (`53100`) for spill/disk exhaustion, and `kTooBigData` for
    unsplittable oversized items.
11. **No on-disk backward compatibility**
    ([ADR-0011](docs/adr/0011-no-on-disk-compatibility.md)): on format changes,
    bump the magic/version, fail closed on old files, and update
    [`docs/page_format.md`](docs/page_format.md) /
    [`docs/wal_format.md`](docs/wal_format.md). **Exception for safety**: never
    delete a version-mismatched `.tlcs` file when the table's chain contains
    `RowPage::IsColumnarStub()` pages (it is the sole primary copy; fail closed
    with `kCorrupt` unless a matching `.bak.*` restores it).

---

## 4. Development Workflow & References

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo
cmake --build build -j
ctest --test-dir build --output-on-failure -LE scale -j$(nproc)
python3 scripts/check_layering.py                         # must exit 0
python3 scripts/check_ooc_invariants.py --strict-stale    # must exit 0
python3 scripts/check_perf_antipatterns.py --strict-stale # must exit 0
python3 scripts/check_code_budget.py --strict-stale       # must exit 0
python3 scripts/check_docs_links.py                       # must exit 0
python3 scripts/check_tlaplus.py                          # must exit 0
```

(Full-repo wrapper: `scripts/verify_all.sh`; static analysis:
`python3 scripts/run_clang_tidy.py`; script unit tests:
`python3 -m unittest discover -s scripts -p '*_test.py'`.)

- **Unit-test concurrency & duration contract**:
  - Every `TEST`/`TEST_F` must be safe to run concurrently under
    `ctest --test-dir <dir> --output-on-failure -j$(nproc)` (no shared mutable
    paths, ports, or process-global fixtures; derive unique filenames per test,
    e.g. `RandomString()`).
  - Every test unit must finish in **at most 60 seconds** (`add_simple_test`
    enforces `TIMEOUT 60` in `CMakeLists.txt`). Do not raise timeouts; shard
    heavy suites or bound input sizes so every unit finishes well under 60s
    even in Debug builds.
  - Exception: `scale`-labeled tests (`add_scale_test`, `TIMEOUT 600`, e.g.
    GiB-scale spill/sort baselines) are opt-in via `ctest -L scale` and
    excluded from default/CI runs (`-LE scale`). Do not add new scale tests
    without rethinking sharding first.
  - Always pass `-j` (add `-R 'Suite\.Case'` to filter). Avoid serial
    full-suite runs.
- **Test targets & style**:
  - Most tests link `tinylamb::sql` + `tinylamb::test_util`; SQL fuzzer
    tests/harnesses link `tinylamb::fuzz_lib`; `add_replay_test` targets link
    `tinylamb::core` plus explicit per-target libs (no `tinylamb::test_util`).
  - Format touched `*.hpp`/`*.cpp` with `clang-format -i`. Add a unit test per
    bugfix/feature in the same layer dir (`*_test.cpp`).
  - In new tests, separate Arrange, Act, and Assert with blank lines; omit
    section comments that only repeat those names.
- **Throwaway `.db`/`.log` cleanup**: every test binary links
  `database/workspace_cleanup_test_env.cpp`, removing DB artifacts newly
  created in the working directory at exit (`TINYLAMB_KEEP_TEST_DATABASES=1`
  keeps them for post-mortem). Benchmarks, fuzzers, and servers outlive that
  hook; sweep with
  `python3 scripts/clean_root_artifacts.py [--dry-run] [--fuzz-artifacts] [--include-temp [--temp-min-age SECONDS]]`
  (CI runs it without `--include-temp`). Fuzz harnesses must open DBs through
  `query/scoped_db_fuzzer_util.hpp` (`ScopedDb`) to delete files per iteration.
- **Benchmarks**: build by explicit target, e.g.
  `cmake --build build -j --target tinylamb_tpch_benchmark`
  (`tinylamb_tpch_benchmark` and `tinylamb_expression_jit_benchmark` are
  `EXCLUDE_FROM_ALL`; TPC-H fetches a pinned `dbgen` dependency; also
  `tinylamb_tpcds_benchmark`, `tinylamb_tpcc_benchmark`). Compare runs with
  `scripts/roadmap_bench.py` (`list-lanes` / `run` / `compare`).
- **SQL oracle fuzzers** (logic bugs, not just crashes, fail the run; run long
  after touching optimizer/executor/expression code):
  `sql_oracle_fuzzer_libfuzzer` (TLP/NoREC/PQS/DQE/index-independence/txn-splitting),
  `expr_oracle_fuzzer_libfuzzer` (scalar rewrite + engine + Python cross-check),
  `griffin_fuzzer_libfuzzer` (catalog-guided sessions, AST vs bytecode/JIT),
  `sql_session_fuzzer_libfuzzer` (C++ row-level mirror vs full-table dump
  across txn/checkpoint/PreCommit boundaries), `sql_ooc_fuzzer_libfuzzer`
  (budget/eviction/spill-invariant oracle). Build with
  `cmake -S . -B build-fuzz -DTINYLAMB_ENABLE_FUZZ=ON` and run e.g.
  `./build-fuzz/sql_oracle_fuzzer_libfuzzer -max_total_time=3600` in a scratch
  dir. On mismatch each writes a re-verified `*_fuzz-repro-<seed>.test` next to
  `abort()`. Commit it as a regression guard:
  `SqlOracleFuzzer.ReplayCommittedRegressionFiles`
  (`TINYLAMB_ORACLE_REGRESSION_DIR`), `ReplayExprOracleTrace` /
  `ReplayGriffinTrace` (in their `*_fuzzer_test`),
  `RegressionShards/SqlSessionRegressionTest.ReplayCommittedRegressionFiles/ReplayCommittedRegressionFilesShard0..63`
  (`TINYLAMB_SESSION_REGRESSION_DIR` → `query/testdata/session_regressions/`),
  and
  `RegressionShards/OocCommittedRegressionTest.ReplayCommittedRegressionFiles/<trace>`
  (`TINYLAMB_OOC_REGRESSION_DIR` → `query/testdata/ooc_regressions/`).
- **`.fuzz_findings/` (and `.fuzz_findings_small/`) is add-only**:
  `scripts/oci_fuzz.sh collect|deploy` and `scripts/oci_small_fuzz.sh collect`
  only merge; never `rm` files by hand. Retire only after verifying the bug is
  absent or committing a regression test, via:
  `python3 scripts/fuzz_collector.py --findings-dir .fuzz_findings --retire <id>... --reason {bug-absent,regression-test} --evidence "<test name / replay cmd>"`
  (`--retire-bug-id` retires every record of a `bug_id`; logs to `retired.jsonl`).
- **Out-of-Core fuzzing**: after touching `executor/detail/ooc/`,
  `executor/detail/pipeline/ooc_*`, `common/spill/`, `common/memory_budget.*`,
  or `page/page_manager.*`, run `sql_ooc_fuzzer`
  (`query/sql_ooc_fuzzer.*`, `query/sql_ooc_fuzzer_query_gen.*`) out-of-process:
  `ninja -C build sql_ooc_fuzz && scripts/ooc_fuzz.py run --bin build/sql_ooc_fuzz --out /tmp/ooc --minutes 30 --minimize`
  (findings bucketed under `<out>/findings/`; `--ignore` /
  `TINYLAMB_OOC_FUZZ_SKIP_OPS` skip known ones). See
  [`docs/ooc_fuzzing.md`](docs/ooc_fuzzing.md).
- **Key docs & records**: [`ARCHITECTURE.md`](ARCHITECTURE.md),
  [`docs/AGENTS.md`](docs/AGENTS.md) (normative spec index),
  [`docs/adr/`](docs/adr/) (0001–0012),
  [`docs/expression_evaluation.md`](docs/expression_evaluation.md),
  [`docs/environment_variables.md`](docs/environment_variables.md),
  [`docs/design.md`](docs/design.md), [`docs/review/`](docs/review/),
  [`ooca-v2.md`](ooca-v2.md), [`TODO.md`](TODO.md),
  [`BenchmarkHistory.md`](BenchmarkHistory.md).
