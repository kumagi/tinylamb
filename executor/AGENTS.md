# `executor/` — Layer 10 (with `plan/`) physical operators

Pure batch-driven execution via `virtual size_t NextBatch(DataChunk*,
max_rows = kDefaultVectorSize = 1024) = 0` (`executor_base.hpp`;
`Executor = shared_ptr<ExecutorBase>`). A non-virtual `bool Next(Row*, RowPosition*)`
sink adapter on `ExecutorBase` buffers up to `kDefaultVectorSize` (1024) rows
via `NextBatch(&row_buffer_, kDefaultVectorSize)` for outermost row-consumer
boundaries only; internal operators pull batches exclusively via `NextBatch`.
`row_buffer_` is per-executor-instance and unprotected, so `ExecutorBase`
instances (including `Next()` and `NextBatchDraining()`) are not thread-safe
and must not be shared concurrently across threads.
Callers that mix row-at-a-time and batch fetching on one executor must use
`NextBatchDraining()`, which drains the `Next()` buffer first so buffered rows
are never skipped. Morsel-driven parallel scans/joins/aggregations with disk
spilling.
CMake target `tinylamb_executor` covers `plan/`, `executor/detail/`, and
`executor/` (including `plan/query_data.cpp`) — cross-include inside that set
is build-free, but `check_layering.py` still ranks them. `data_chunk`,
`selection_vector`, and `zone_map` moved to `expression/` (`tinylamb_expression`),
and `query_memory`, `spill_file`, and `hash_join_mode.hpp` moved to
`executor/detail/` in Wave 10.

## Key files

- `relational_factory.cpp` + `relational.{hpp,cpp}` (+
  `relational_derived.cpp`, `relational_projection.cpp`,
  `relational_set_ops.cpp`) — `Plan::EmitExecutor` factory (routing retired
  physical `Plan` nodes via `EmitViaPipeline` to `PipelineLowering`) and
  relational/grouped fallback (`RelationalExecutor`). New physical operator =
  `Plan` node + implementation rule + factory + `PipelineLowering` wiring.
- `pipeline_lowering.{hpp,cpp}` — **unified execution lowering**: lowers
  physical `Plan` trees into a topological `PipelineGraph` DAG of streaming
  sources and OOC spillable sinks/sources (`executor/detail/pipeline/`),
  returning a pullable root executor (`TINYLAMB_EXEC_ENGINE=legacy` was retired
  in Wave 9b).
- `foreign_key.{hpp,cpp}` — foreign-key constraint enforcement (including
  OOC `ExternalSorter` verification for bulk DML).
- Scans: `full_scan`, `index_scan`, `index_only_scan`, `constant_executor`
  (`zone_map` lives in `expression/`). The serial `IndexScan` prefetches its upcoming heap pages
  with a look-ahead cursor (`TINYLAMB_DISABLE_INDEX_SCAN_PREFETCH`); the
  index-only visibility map is `IndexScanIterator::TryReadIndexOnly`.
  `IndexScan::TrySetSparseProjection` (a Map, optionally over one Filter,
  directly on the scan) decodes only `TouchedColumns()`. It refuses any
  expression that contains a subquery, because a per-row call reads its
  correlated outer columns through region captures that `TouchedColumns()`
  does not report. Without that check the call would see NULL captures.
  Parallel,
  bitmap, min-max index, and multi-index covering scans lower through
  `PipelineLowering` to `executor/detail/pipeline/` sources (the historical
  standalone Volcano headers `parallel_scan`, `parallel_index_scan`,
  `bitmap_scan`, `multi_index_covering_scan`, `minmax_index` were retired in
  Wave 9b).
- Joins: `lookup_join`, `late_materialization_join`,
  `detail/hash_join_mode.hpp` (cost helper). `lookup_join` short-circuits a **point
  probe on a complete single-value unique key** (`!range_position_`,
  `Index::StoresSingleValue()`, `left_cols.size() == key.size()`): a matching
  candidate is the only row that key can name, so it steps the outer cursor
  instead of walking the index (`AtMostOneProbe()`, rendered as `at-most-one`
  in the operator dump). Only a *match* short-circuits — a non-matching
  candidate keeps walking, because the seek is an enclosure that
  `BuildSeekRange` may widen and `Matches` is the authority. An `und:ci` probe
  value has no single position in a byte-ordered index, so the seek stops at the
  key column before it (the whole index for a leading key), turns the
  short-circuit off, and reports a collation conflict against explicit
  `binary` keys. A non-unique or
  entry-retaining (`kVersionedUnique`) index and any prefix/range probe keep
  the per-candidate walk. Hash, merge, band, cross joins, and correlated
  `ApplyPlan` lower through `PipelineLowering` to `executor/detail/pipeline/`
  (including `EnableDynamicFilter` / `RuntimeFilterGroup` and
  `EnableSemiReduction`; historical standalone Volcano operators `hash_join`,
  `parallel_hash_join`, `merge_join`, `parallel_merge_join`,
  `batch_nested_loop_join`, `cross_join`, `apply` were retired in Wave 9b, and
  `JoinKind` lives in `common/join_kind.hpp`).
- Sort/agg/window/distinct/setop: `skip_scan_distinct` remains in `executor/`
  (`spill_file` moved to `executor/detail/`); `SortPlan`, `TopNPlan`, `IncrementalSortPlan`, `AggregationPlan`,
  grouped aggregates, `DistinctPlan`, `WindowPlan` (backed by
  `detail/window_eval`), and `SetOperationPlan` all lower through
  `PipelineLowering` onto `executor/detail/pipeline/ooc_*.cpp` +
  `executor/detail/ooc/` (`OocSortSink`, `OocDistinctSink`, `OocGroupAggSink`,
  `OocWindowSink`, `OocSetOpCoordinator`, `IncrementalSortSource`,
  `ExternalSorter`), sharing `type/collation.hpp`'s `SortKeyOrder` /
  `EqualUnderCollation` and `AggregateAccumulator` semantics. Set operations
  compare text by the tags of the two values: DISTINCT results collapse like
  GROUP BY (`CanonicalDistinctValue`), while EXCEPT / INTERSECT match rows as
  IN does (their anti / semi join form in the memo), including the
  `und:ci` vs `binary` conflict error (the historical
  standalone operators `sort`, `topn`, `incremental_sort`, `pdqsort`,
  `aggregation`, `grouped_aggregate`, `parallel_aggregation`, `distinct`,
  `window`, `set_operation`, `merge_append`, and `pipeline_breaker.hpp` were
  retired in Wave 9b).
- DML/streaming & relational helpers: `selection`, `projection`, `limit`,
  `table_sample`, `insert`, `update`, `delete`, `values`, `unnest`.
  `ExecuteRecursiveCte` (`relational.cpp`, alongside `OocRecursiveCteSource`
  in `executor/detail/pipeline/` for lifted CTEs) evaluates the anchor once,
  then re-binds the CTE name to the previous round's delta. **The anchor fixes
  the CTE's shape** — every round must produce those columns, which is what
  keeps `SELECT * FROM <cte>` stable. Set-operation metadata adds a per-term
  column match (`SetOperationMatch`, resolved with
  `SelectStatement::MatchFor(term)`): `BY NAME` / `STRICT CORRESPONDING`
  require the term to produce exactly the anchor's names, plain
  `CORRESPONDING` also matches by name but drops the term's extra columns, and
  an ON/BY list has to cover the working shape (it may not drop an anchor
  column). Name matching reorders the term's values; it never shrinks the
  working table, so a missing anchor name or a duplicate/unnamed column is an
  error instead of a NULL-filled cell, and positional terms must keep the
  anchor width. `WITH DEPTH` appends its counter after the aligned columns.
  The leaf runs with no sibling CTE in scope, so `ExecuteUnnestSelect` only
  mints one when `RecursiveCteLiftable` holds (single site, no sibling
  reference); otherwise the statement falls through to the dependency-ordered
  relational route. Regressions: `QueryTest.SqlEngineRecursiveCteNameMatching*`,
  `SqlEngineRecursiveCteJoinUsingFeedsNameMatching`,
  `SqlEngineRecursiveCteReadsSiblingCteInDependencyOrder`.
- Infra: `simd_comparison` (`data_chunk`, `selection_vector`, `zone_map` live in
  `expression/`; `query_memory`, `spill_file`, `hash_join_mode.hpp` live in
  `executor/detail/`).

## Rules for new operators

1. Add the `Plan` node in `plan/` (logical info only) + implementation rule.
2. Wire lowering in `pipeline_lowering.cpp` and `Plan::EmitExecutor` in
   `relational_factory.cpp` (delegating via `EmitViaPipeline` unless implementing
   a streaming scan/source leaf).
3. Pure batch execution: implement `NextBatch(DataChunk*, size_t)` only (`Next` is a non-virtual row-at-a-time sink adapter on `ExecutorBase` and must not be overridden or called between operators; code that must mix `Next()` and `NextBatch()` uses `NextBatchDraining()`).
4. **No ad-hoc fast paths in the frozen fallback**: `relational.cpp` and
   `relational_*.cpp` are frozen/shrink-only (ADR-0006,
   `scripts/check_code_budget.py`). Do not optimize `RelationalExecutor` or add
   query-shape/fused shortcuts; lower missing shapes into
   `pipeline_lowering.cpp` and `detail/pipeline/` per root
   [`AGENTS.md`](../AGENTS.md) §2.

Test: `./build/executor_test` (`executor_test_part*.cpp`),
`executor_feature_test` (`executor_feature_test_part*.cpp`),
`relational_regression_test` (`relational_regression_test_part*.cpp`),
`data_chunk_test`, `band_join_test`, `late_materialization_join_test`,
`hash_semi_reduction_test`,
`multi_index_covering_scan_test`, `query_memory_test`, `spill_file_test`,
`window_coeval_test`, `ooc_primitives_test`,
`pipeline_p3a_test`, `pipeline_p3b_test`, `executor_extra_test`.
