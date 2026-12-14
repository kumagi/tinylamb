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
- `table_statistics.{hpp,cpp}` — persistent stats:
  row count + per-column NULL/non-NULL/distinct counts, 16 equi-depth
  histogram, top/bottom values, 5 MCVs. `EstimateEqual/Range/LessThan`,
  `ReductionFactor` with explicit AND/OR/XOR/IN/IS-NULL probability rules.
  `Update()` also stamps `LayoutGeneration()` (the table's row-layout
  generation) and drops that stamp when the chain moved while it scanned; the
  stamp is the only freshness handle a *physical* order claim gets
  (`plan/full_scan_plan.hpp::ClusteredOrderColumn`), it persists in the
  per-table statistics meta record, and every derived estimate
  (Filter/TransformBy/ScaleToRows/ScaleCardinality/Concat/`operator*`) clears
  it. Payload format is TLSTATS v5 (adds LpBound `degree_l2_norm_` /
  `degree_linf_norm_` via `kTlcsStatsNormsMagic` on top of v4 optional
  `VectorColumnStatistics`); v4/v3/v2 remain decodable cleanly
  (`TINYLAMB_DISABLE_SUBLIME_SKETCH` disables Sublime Sketch collection).
- `lstable_bridge.{hpp,cpp}`, `tlcs_file.{hpp,cpp}`, `memtable/`, `sorted_run/`,
  `pax_chunk/`, `fuzz/` — native `tinylamb`
  LSM/PAX columnar storage components (`LSTableStore` reserved under
  `MemoryPoolKind::kColumnar`, `TlcsFile` `kFormatVersion = 3` persistent
  columnar files with `DirGroupMeta` directory groups, mmap `MmapReadContext`
  / paged `Pread` + bounded LRU cache, `DecodeBlockColumnsWithOptions`
  defaulting `allow_zero_copy_cache = true` — callers should read via
  `.Column(i)` rather than direct `.columns[i]`, `MemTable`, `SkipList`,
  `SortedRun`, `PaxChunk` with 36 retained codecs `kPlain` (0)..`kDeltaFastPfor`
  (35), `kPaxSchemeCount == 36`, after retiring 32 dominated codecs), plus
  persistent `.hnsw.<first_pid>.<hex_lower_name>` HNSW vector index sidecars
  (`table/table.cpp`, `database/database_files.cpp`), and 13 libFuzzer storage
  harnesses (`row_codec_fuzzer`, `memcmp_fuzzer`, `pax_mutate_fuzzer`,
  `lsm_merge_fuzzer`, `memtable_model_fuzzer`, `schema_fuzzer`,
  `chunk_footer_fuzzer`, `region_scheme_fuzzer`, `nullmap_varchar_fuzzer`,
  `footer_sections_fuzzer`, `encode_agree_fuzzer`, `tlcs_compression_fuzzer`,
  `tlcs_file_fuzzer`; the first 11 are replayed in the GTest harness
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
  Generations are seeded from a process-global counter with a $2^{32}$ stride
  whose initial value is mixed from `system_clock::now() ^ pid` (see
  `NextLayoutGenerationSeed` in `common/incarnation.hpp`); this reduces
  collisions across restarts, though the process does not persist stamps from
  previous processes so no cross-process guarantee of uniqueness is made.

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
NDV and histogram domains; `TableStatistics::EstimateDistinctRows` is the shared
GROUP BY / DISTINCT / incremental-sort NDV backoff. Neither is a semantic proof
of uniqueness or emptiness. Multicolumn correlation is still a heuristic, not a
collected statistic. These estimators do not change the serialized format.

`ClusteringStrength()` derives direction-independent range-I/O locality from the
stored adjacency fraction. Keep it separate from `Correlation() == 1`, the
ascending-order proof used by FullScanPlan with the layout-generation gate.

`TryReadIntegerKeyCounts` is a bounded exact physical projection for unfiltered
integer join keys, independent of SQL text and dimension values. One entry
(up to 1 MiB) per caller thread stores a dense-domain histogram and page LSNs.
Every call holds a table lease, checks the complete row-page chain, and under
each page latch requires no MVCC chains and unchanged LSNs; a stable layout
generation brackets the pass. Old snapshots, pending writes, runtime undo,
unpublished tails, different domains and incarnations must never reuse a
stale histogram. Failure to prove visibility/freshness returns null so the
caller uses the ordinary snapshot scan. This is not optimizer statistics.

`FindCachedIntegerKeyCounts` uses the saved page list for that same validation
instead of first building another morsel list. It follows/checks every current
next-page link, requires the chain to finish at zero, checks PageLSN and MVCC
under each latch, and checks layout generation before/after. It returns null
on a miss and cannot build a histogram. This avoids a duplicate page-pool walk
without treating the saved page list alone as a freshness proof.
