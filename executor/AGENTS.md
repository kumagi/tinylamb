# `executor/` — Layer 10 (with `plan/`) physical operators

Pure batch-driven execution via `virtual size_t NextBatch(DataChunk*,
max_rows = kDefaultVectorSize = 1024) = 0` (`executor_base.hpp`;
`Executor = shared_ptr<ExecutorBase>`), with `lstable::Fragment` WASM/native
pushdown over `lstable::PaxChunk` (`FullScan::ExecuteLSTableFragment` /
`LSTableStore::ExecuteFragment`). A non-virtual `bool Next(Row*, RowPosition*)`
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
CMake target `tinylamb_executor` also covers `plan/`, `executor/detail/`, and
`query/query_data.cpp` — cross-include inside that set is build-free, but
`check_layering.py` still ranks them.

## Key files

- `relational_factory.cpp` + `relational.{hpp,cpp}` — legacy
  `Plan::EmitExecutor` factory (V4 split, still active when
  `TINYLAMB_EXEC_ENGINE=legacy`). New physical operator = `Plan` node +
  implementation rule + factory + `PipelineLowering` wiring.
- `pipeline_lowering.{hpp,cpp}` — **default execution lowering** (when
  `TINYLAMB_EXEC_ENGINE` is unset or `!= legacy`): lowers physical `Plan` trees
  into a topological `PipelineGraph` DAG of streaming sources and OOC spillable
  sinks (`executor/detail/pipeline/`), returning a pullable root executor.
- `columnar_tlcs_scan_executor.{hpp,cpp}` — direct columnar TLCS scan / Top-N
  fast path.
- `foreign_key.{hpp,cpp}` — foreign-key constraint enforcement (including
  OOC `ExternalSorter` verification for bulk DML).
- Scans: `full_scan`, `parallel_scan`, `index_scan`,
  `index_only_scan`, `parallel_index_scan` (morsel-driven parallel index
  scan over partitioned key ranges, morsel-ordered handoff),
  `bitmap_scan`, `minmax_index`, `zone_map`, `constant_executor`.
  The serial `IndexScan` prefetches its upcoming heap pages with a look-ahead
  cursor (`TINYLAMB_DISABLE_INDEX_SCAN_PREFETCH`); the index-only visibility
  map is `IndexScanIterator::TryReadIndexOnly`.
  `multi_index_covering_scan` intersects two or more index ranges BY ROW
  POSITION and assembles each output row from the index images alone
  (`TryReadIndexOnly`) when the entry's page carries no version chains — the
  case no single index covers, since it needs two indexes' stored columns at
  once. A position on a chain-bearing page falls back to the heap read (which
  resolves this snapshot's version), and a position absent from any
  participant's range is dropped; the surviving rows are rechecked against the
  predicate on the covered columns, so the intersection is a superset filter
  and never a shortcut. Like `BitmapHeapScan` it materializes the position
  set, and the plan orders participants narrowest-first so the table starts
  from the smallest side.
- Joins: `hash_join` (+ `hash_join_mode.hpp` cost helper; `EnableDynamicFilter`
  drains the build side first and publishes a `RuntimeFilterGroup` through
  `ExecutorBase::AttachRuntimeFilter`, falling back to filtering the probe side
  itself when the child cannot prune; `EnableSemiReduction` builds the probe
  side's key domain first and cuts an existence-only build down to one row per
  distinct key inside it — semi/anti/null-aware-anti only, with a domain-cap
  fallback to the unrestricted intake),
  `parallel_hash_join`,
  `merge_join`, `parallel_merge_join`,
  `batch_nested_loop_join`, `cross_join`, `lookup_join`,
  `late_materialization_join`, `band_join`, `zigzag_join`, `apply`
  (correlated), `join_kind.hpp`. `lookup_join` short-circuits a **point probe
  on a complete single-value unique key** (`!range_position_`,
  `Index::StoresSingleValue()`, `left_cols.size() == key.size()`): a matching
  candidate is the only row that key can name, so it steps the outer cursor
  instead of walking the index (`AtMostOneProbe()`, rendered as `at-most-one`
  in the operator dump). Only a *match* short-circuits — a non-matching
  candidate keeps walking, because the seek is an enclosure that
  `BuildSeekRange` may widen and `Matches` is the authority. A non-unique or
  entry-retaining (`kVersionedUnique`) index and any prefix/range probe keep
  the per-candidate walk.
- Sort/agg: `sort`, `topn`, `incremental_sort`, `pdqsort`,
  (every sort-shaped operator resolves its keys through
  `type/collation.hpp`'s `SortKeyOrder` / `EqualUnderCollation`; `sort.cpp`
  folds a collated key *before* the memcomparable encoding so the in-memory
  permutation, the spilled runs and the external merge windows share one
  encoding, and `ColumnVector` keeps a VARCHAR column's collator so a
  collated value survives the batch path),
  `spill_file`, `aggregation`, `grouped_aggregate`, `parallel_aggregation`,
  `distinct`, `skip_scan_distinct`.
  `grouped_aggregate.{hpp,cpp}` is the physical half of the three GROUP BY
  shapes (`plan/aggregation_plan.hpp`): `HashAggregateExecutor` (one hash table
  over the group keys; when the table outgrows `GroupedAggregateOptions::
  memory_budget_bytes` the rows read so far are split across
  `spill_partition_count` files by key hash and re-grouped one partition at a
  time, so every group stays inside one partition), `SortAggregateExecutor`
  (a `SortExecutor` over the group keys, then one pass over the equal runs, so
  the working set is one group plus the sort's window), and
  `StreamAggregateExecutor` (one group resident, no table and no sort — only
  correct over an input that already arrives in group-key order, which
  `require_ordered_input` makes it verify instead of assuming). The two grouped
  algorithms are separated by state as well as by order, and both expose it as
  `PeakResidentGroups()`: the hash shape's peak is the most groups one of its
  group tables held (distinct keys when resident, the largest single partition
  after a spill), the sort shape's is always 1 (the run being folded). Their
  knobs are disjoint too — the factory hands the worker count to the hash shape
  only, the run threshold to the sort shape only, and the order check to the
  stream shape only. All three share
  `AggregateGroupTable` (canonicalized group key -> slot, one accumulator per
  (group, aggregate)), the "keys then aggregates" output row, and HAVING as a
  predicate over that row; `AggregateAccumulator` is the ground truth for the
  payload, so the shapes agree with the relational path row for row. The hash
  shape folds its input in parallel only for a payload every worker can read
  positionally (plain column keys and arguments, no FILTER/HAVING modifier/
  ORDER BY/trailing args) and refuses the worker count otherwise; a worker build
  unions private tables, so `GroupCapacity()` bounds the serial build and the
  partition spill, not the worker build. A failure
  anywhere is the shape's own `Status` with no partial group set. A keyless
  payload keeps the historical scalar operators (`AggregationExecutor` /
  `ParallelAggregationExecutor`) — the factory routes all three shapes there.
  `SortExecutor::Options{spill_mode, memory_budget_bytes, merge_window_rows,
  spill_threshold_rows}` is the physical form of the plan's `SortMemoryPolicy`
  (`BufferedSortPlan` / `ExternalMergeSortPlan`, see `plan/sort_plan.hpp`):
  `kBuffered` never *plans* a spill and only falls back to the internal budget
  selection, `kExternalMerge` writes a sorted run once `spill_threshold_rows`
  is reached (the tail run too) and merges through `merge_window_rows`-row
  windows, and the default 4-argument constructor stays `kAuto` for the
  historical behavior. A mis-estimated shape must never change the answer, so
  every mode keeps the internal spill selection as the last resort.
- Window: `window` (physical operator wired from `WindowPlan::EmitExecutor`)
  over `detail/window_eval` partition/frame evaluation. `BuildWindowOrderLayout`
  groups the buffered rows by their PARTITION BY tuple through a hash table
  (`std::unordered_map<std::vector<Value>, size_t, PartitionKeyHash,
  PartitionKeyEq>`), so grouping is expected O(rows) instead of O(rows x
  partitions); groups are appended in first-seen order, so the layout and every
  output position are unchanged. Equality stays `EqualUnderCollation` (via
  `PartitionKeyEq`: CI-tagged VARCHARs fold like the direct-partition and OOC
  paths; all NULLs are one partition, all NaNs one peer group, interval-shaped
  text compares as the interval it renders) and the hash is
  `WindowPartitionKeyHash`, which folds
  VARCHAR components under `kCaseInsensitive` before delegating to
  `std::hash<Value>` (which canonicalizes NULL, NaN, and interval-shaped text
  the same way) -- a hash collision cannot merge two partitions because
  `PartitionKeyEq` decides. Ordering inside each partition is a `stable_sort`
  over precomputed `order_values` with `peer_end` boundaries.
  Two memory shapes, chosen by `WindowPlan::Memory()` and handed to
  `WindowExecutor::Options{memory_budget_bytes, spill_partition_count}`:
  **buffered** (budget 0, the historical shape) holds the whole input and emits
  it in input order; **partitioned spill** drains into
  `spill_partition_count` `SpillFile`s routed by
  `relational_detail::WindowPartitionKeyHash` and keeps one file resident at a
  time (the bound is one file -- i.e. the largest partition -- not one
  partition). The routing hash is the grouping hash, so a partition is never
  split across files. Spilling needs every call to share one PARTITION BY
  expression list (`WindowExecutor::SharedPartitionKey`); otherwise the
  operator stays buffered. `SpillEnabled()`, `SpillFileCount()` and
  `PeakResidentRows()` expose the shape. End of stream is sticky
  (`exhausted_`): a parent may keep pulling after a false return, so the
  operator must never rewind onto its resident chunk. Tests:
  `./build/window_spill_test` (operator) and `./build/window_shape_test` (plan,
  in `plan/`).
- DML/other: `insert`, `update`, `delete`,
  `values`, `unnest`, `recursive_cte`, `set_operation`,
  `merge_append`, `limit`, `minmax_index`,
  `pipeline_breaker.hpp`.
  `ExecuteRecursiveCte` (relational.cpp) is the work-table loop: it evaluates
  the anchor once, then re-binds the CTE name to the previous round's delta.
  **The anchor fixes the CTE's shape** — every round must produce those
  columns, which is what keeps `SELECT * FROM <cte>` stable. Set-operation
  metadata adds a per-term column match (`SetOperationMatch`, resolved with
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
- Infra: `data_chunk` (+ `selection_vector`), `query_memory`,
  `simd_comparison`.

## Rules for new operators

1. Add the `Plan` node in `plan/` (logical info only) + implementation rule.
2. Implement the executor + wire `EmitExecutor` in `relational_factory.cpp`.
3. Pure batch execution: implement `NextBatch(DataChunk*, size_t)` only (`Next` is a non-virtual row-at-a-time sink adapter on `ExecutorBase` and must not be overridden or called between operators; code that must mix `Next()` and `NextBatch()` uses `NextBatchDraining()`).
4. `executor/{apply,recursive_cte,unnest}.cpp + relational.cpp ->
   query/statement.hpp` is V3' debt — read-only, do not widen.

Test: `./build/executor_test` (`executor_test_part*.cpp`),
`executor_feature_test` (`executor_feature_test_part*.cpp`),
`relational_regression_test` (`relational_regression_test_part*.cpp`),
`data_chunk_test`, `distinct_test`, `merge_append_test`, `sort_collation_test`,
`sort_shape_executor_test`, `grouped_aggregate_test`,
`late_materialization_join_test`, `hash_semi_reduction_test`,
`multi_index_covering_scan_test`, `columnar_tlcs_fast_path_test`,
`query_memory_test`, `spill_file_test`, `window_spill_test`,
`ooc_primitives_test`, `pipeline_p3a_test`, `pipeline_p3b_test`,
`executor_extra_test`.
