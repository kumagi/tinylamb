# `table/` — Layer 5 heap + secondary-index sync + statistics

`Table{Schema, first/last pid, vector<Index>}` over `RowPage` chains. Every
DML keeps all secondary indexes in sync (the old `hint_leaf` hint was retired
and removed).

## Key files

- `table.{hpp,cpp}` — `Insert/Update/Delete/Read`, `BeginFullScan`,
  `BeginMorselScan` (`BuildScanMorsels`, 8 pages/morsel for parallel scans),
  `BeginIndexScan`, `CreateIndex`. New tail links are owned by the creating
  transaction through `PageManager` until commit/abort; other transactions
  cannot traverse an unpublished tail page.
- `iterator_base.hpp`/`iterator.hpp`/`full_scan_iterator.{hpp,cpp}` +
  `scan_options.hpp` (`TableScanOptions`: projection, key filter,
  peek compares) — the narrow cross-layer scan interface
  (`IndexScanIterator : IteratorBase`, see `index/AGENTS.md`).
- `full_scan_iterator` visibility goes through `Transaction::ReadVersion`,
  with a fast path (`PhysicalReadEligible`): read-only transactions scanning a
  page that currently has no MVCC version chains
  (`txn.IsReadOnly() && !txn.HasPageVersionChains(pid)`) read the physical row
  image directly without per-slot version resolution (every INSERT/UPDATE/DELETE
  installs a version chain entry, so any page with uncommitted or historical
  versions takes the MVCC path). Returned rows are owned copies — valid after
  the latch is released.
- `full_scan_iterator` also applies **dynamic join filters**
  (`common/runtime_filter.hpp`): `TableScanOptions::runtime_filter` +
  `runtime_filter_type` are checked against the scanned column's declared type
  once, and pre-decode key extraction uses `BuildPeek`/`PeekIntegerPlanned`
  (`Row::TryPeekInteger` is only the `kFallback` path for NULL-bitmap rows or
  invalid plans) so a probe row with no counterpart on a join's build side
  never materializes a `Row`. On the read-only typed-batch fast path, a dense
  runtime filter tests `RuntimeFilterGroup::dense_bits_data()` directly via
  `(off >> 6)` instead of calling `Reject(int64)`; alongside the primary
  filter, up to 7 `extra_runtime_filters_` (`AddExtraRuntimeFilter`) likewise
  test `dense_bits_data()` when `has_dense_bits()` holds and fall back to
  `Reject(int64)` per row only for non-dense filters.
  `IteratorBase::SetRuntimeFilter` installs one
  after construction (a full scan has already seeked, so the iterator re-seeks)
  and is a no-op for iterators that cannot prune.
- `table_statistics.{hpp,cpp}` — persistent stats (v8):
  explicit `is_measured_` flag (distinguishing un-analyzed from measured 0-row
  or all-NULL tables), row count + per-column NULL/non-NULL/distinct and
  `base_domain_ndv_` counts, 128 gap-free MCV-separated hybrid histogram
  buckets (`kHistogramBucketCount`, carrying `repeat_count`), 5 top/bottom
  boundary values (`kBoundaryValueCount`), up to 100 significance-gated MCVs
  (`kMostCommonValueCount`, Bonferroni Poisson-Chernoff gate in sampled mode;
  truncated 64-byte string prefixes excluded), a decoupled 16,384-row
  per-column reservoir (`kStatSampleSize`), persisted `stats::HllSketch`
  (`table/stats/hll_sketch.hpp`, `p=12`, sparse `<= 256` / dense 4 KiB),
  unbiased cell-compacted `row_sample_` (default 2,048 / cap 4,096 rows, 2 MiB
  with `elided_col_mask` and non-sticky per-cell `cell_trunc_mask`),
  `functional_deps_` (up to 512, `group_size >= 2`), `extended_stats_` (up to
  64 `TLSTEXT9` entries), `PhysicalTableStats`, and `IndexStats`.
  Collection charges `QueryMemoryGrant` / `ProcessMemoryBudget` (`kQuery`) in
  64 KiB batches, clamps workers and shrinks `sample_cap` down to 1,024 before
  failing closed with `kMemoryLimitExceeded`, checks statement timeouts, and
  block-samples non-vector heap tables above 4,096 morsels (1,024 morsels,
  disabling exact proofs). `Update()` stamps `LayoutGeneration()` (dropped on
  concurrent mutation, block sampling, or any derived estimate). Payload format
  is stats v9 (`TLSTMT10` meta + `TLSTCOL9`/`TLSTFD09`/`TLSTSMP9`/`TLSTEXT9` in
  `Database`, `TLCSST09` with trailing CRC32C and Zstd inner subtag `0x09` in
  `.tlcs` directories; see `docs/page_format.md`); legacy `TLSTMET9`, stats v8,
  `TLSTATS` v7, `TLSTMET7`, and `kTlcsStatsNormsMagic` are retired and rejected
  fail-closed per ADR-0011 (`TINYLAMB_DISABLE_SUBLIME_SKETCH` disables transient
  `SublimeSketch` collection).
- `lstable_bridge.{hpp,cpp}`, `tlcs_file.{hpp,cpp}`, `pax_chunk/`, `fuzz/` —
  native `tinylamb` LSM/PAX columnar storage components (`LSTableStore` reserved
  under `MemoryPoolKind::kColumnar`, `TlcsFile` `kFormatVersion = 5` persistent
  columnar files (`kTlcsMagic = "TLCS0001"` and 72-byte header unchanged, plus
  an optional tagged aux-section table after `col_synopses` reserving
  `kAuxTagParachute = "PRCH"`; supports 8B `kTime` in
  integer-like paths, 8B/12B SoA `kTimestamp`/`kDatetime` under
  `kFor`/`kZstdNumeric`, and uniform-scale `NUMERIC(p, s)` with `s <= 9` as
  8B `Decimal64` [`p <= 18`, `kFor`/`kBitPackedFor`/`kPaxNativeNumeric`/
  `kZstdNumeric`] and 8B/16B SoA `Decimal128` [`19 <= p <= 38` incl. bare
  `NUMERIC(38, 9)`, `kFor`/`kZstdNumeric`], while `BIGNUMERIC`/mixed-scale
  `NUMERIC` and `kInterval` stay on heap via `kNotImplemented`;
  `serialized_column_stats_` is validated eagerly on open (Zstd frames are
  retained compressed until `SerializedColumnStats()` is requested, avoiding
  eager inflation on cold queries when catalog stats already exist) and shared
  via `std::shared_ptr<const std::string>` with a single `kColumnar` charge) with `DirGroupMeta` directory groups, mmap `MmapReadContext`
  / paged `Pread` + bounded LRU cache, `DecodeBlockColumnsWithOptions`
  defaulting `allow_zero_copy_cache = true` — callers should read via
  `.Column(i)` rather than direct `.columns[i]`; `PaxChunk::Scheme` 11 core
  codecs `kPlain` (0)..`kChimp128` (10), `kPaxSchemeCount == 11`, and
  `PaxNative*` wire v2 (`kPaxNativeWireVersion = 2`) block codecs used by
  `TlcsFile` (`kForBp` uses FastLanes 1024-value LE tiles + LSB-first LE tail
  via `fastlanes_bitpack.{hpp,cpp}`; `kBitWeave`, numeric `kPlain`, and
  `kDict`/`kOpDict` codes + numeric entries are LE); standalone `SortedRun`, the
  `PaxChunk` container, `TryReadIntegerKeyCounts`, `FindCachedIntegerKeyCounts`,
  and the 8 container-only fuzzers were retired in Wave 9c), plus persistent
  `.hnsw.<first_pid>.<hex_lower_name>` HNSW vector index sidecars
  (`table/table.cpp`, `database/database_files.cpp`), and 4 libFuzzer storage
  harnesses (`row_codec_fuzzer`, `memcmp_fuzzer`, `tlcs_compression_fuzzer`,
  `tlcs_file_fuzzer`; `row_codec_fuzzer` and `memcmp_fuzzer` are replayed in
  `pax_storage_fuzzer_test`). All reside in `namespace tinylamb` and use
  `common/` and `type/` directly.
  `TlcsFile`'s `cache_mu_`, `dir_cache_mu_`, `resident_mu_`,
  `varchar_bounds_mu_` and `cache_reclaim_bridge_->mu` are independent leaf
  mutexes: each `std::scoped_lock`/`std::unique_lock` is a separate, sequential
  critical section (often an early-return fast path followed by a later
  publish step), never a nested acquisition. Multiple lock sites within one
  function are therefore not an ABBA hazard and need no combined
  `std::scoped_lock(m1, m2)`.
- **row-layout generation** — `TableIncarnation` (`common/incarnation.hpp`,
  the per-catalog-entry state every `Table` copy shares) carries
  `LayoutGeneration()` (bumped on entry to *and* exit from every row mutation,
  so a writer in flight while ANALYZE scans cannot leave a usable proof) and
  the sticky `RowsRewrittenInPlace()` latch set by UPDATE/DELETE (an in-place
  rewrite leaves a pre-image an older snapshot can resolve, and MVCC versions
  are in-memory only, so no measurement of current images speaks for it).
  Generations start at `1` on table creation and are persisted per `first_pid`
  (alongside `committed_mutations` and `committed_deleted_mutations`) via WAL
  v12 `kTableLayoutMeta` records and `<db>.db` snapshot v8
  (`PageManager::TableLayoutMeta`), so `Database` restores
  each table's `LayoutGeneration()` across clean shutdown and crash recovery
  without per-startup re-seeding (preserving `TLSTMET9`, TLCS, clustered-order,
  and `LpBound` proofs while advancing past any committed mutation).

## Layering notes (allowlisted edges)

- `index/index_scan_iterator.* -> table/*`: the V2 cycle-avoidance seam —
  do not widen it.
- `table/* -> expression/*`: zone-map/statistics predicate evaluation. New
  predicate logic belongs in `expression/`, not here.
- Batch-first: prefer `DecodeNextTypedBatch(TypedCellBatch*)` paths for new scan work.

Test: `./build/table_test`, `index_test`, `full_scan_iterator_test`,
`full_scan_mvcc_fastpath_test`, `table_statistics_test` (the layout-generation
cases are the `*LayoutGeneration*` / `DerivedStatisticsDropTheLayoutGeneration`
ones), `tlcs_file_test`, `pax_storage_fuzzer_test`.

Optimizer statistics: `ColumnStats::EstimateJoinMatches` consumes MCV, NULL mass,
NDV, LCP-stripped histogram domains, and 1D bucket-overlap estimation;
`TableStatistics::EstimateDistinctRows` is the shared GROUP BY / DISTINCT /
incremental-sort NDV backoff. `table/stats/extended_stats.hpp` provides
auto-detected functional dependencies for `EstimateAndPredicate`,
`table/stats/lp_bound.hpp` provides multi-way LpBound upper bounds, and
bounded reservoir row samples (`row_sample_`) handle correlated `AND`/`OR` and
substring `LIKE '%...%'` predicates. Neither is a semantic proof of uniqueness
or emptiness.

`Correlation()` stores Spearman/Pearson rank correlation in `[-1, 1]` and
`ClusteringStrength()` returns `|Correlation()|` for direction-independent
range-I/O locality costing only. Keep it separate from `IsNonDecreasing()`, the
exact full-scan ascending-order proof used by FullScanPlan with the
layout-generation gate.
