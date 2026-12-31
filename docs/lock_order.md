# Lock order

Acquire locks in **increasing** layer order. Never hold an inner lock while
waiting on an outer one.

```
1. Database / catalog latch (schema changes)
1a. Database `catalog_mu_` → `table_incarnations_mu_`: catalog-mutating paths
   (CreateTable, RenameTable) hold `catalog_mu_` and take the per-database
   incarnation registry below it; `GetTable` takes only the registry mutex.
   No path takes `table_incarnations_mu_` before `catalog_mu_`. A
   `TableIncarnation`'s own locks are leaf locks, taken only after both are
   released (see the `CreateIndex`/`IsCurrentIncarnation` comments).
1b. Database `catalog_mu_` → `tlcs_attach_mu_`: DDL (CreateTable/DropTable)
   holds `catalog_mu_` and takes `tlcs_attach_mu_` in a short nested scope;
   `MaybeAttachBackingTlcs` takes `tlcs_attach_mu_` alone. No path takes
   `tlcs_attach_mu_` before `catalog_mu_`.
1b'. Database `catalog_mu_` → `mv_watch_mu_` (strict leaf lock in
   `database/database.hpp`): guards `mv_watched_pids_`, the conservative
   superset of immutable `first_pid`s watched by any materialized view.
   Never acquire any lock inside `mv_watch_mu_`, and never acquire
   `catalog_mu_` while holding `mv_watch_mu_`.
1c. Database `VsplitCheckpointMutexFor(db_name)` (16-shard static array in
    `database/database.cpp`, serializing `.vsplit` split-vector file
    publication per database during `WriteCheckpoint`),
    `TransactionContext::cache_mutex_` (per-context table/index/stats cache
    guard in `database/transaction_context.hpp`),
    `Database::shared_stats_cache_mu_` (in `database/database.hpp`, guarding the
    byte-bounded `shared_stats_cache_lru_` / `shared_stats_cache_index_` /
    `shared_stats_cache_bytes_` LRU and bounded `shared_stats_table_versions_`;
    strict leaf lock held only for in-memory lookup/splice/insert/evict/clear,
    never across `statistics_` reads, `stats_freshness_mu_`, or any catalog,
    page, index, or transaction lock; may be acquired below
    `TransactionManager::layout_commit_mu_` (2a) via `NotifyStatsCommitted` →
    `InvalidateSharedStatsCache`),
    `Database::shared_ce_feedback_io_mu_` (in `database/database.hpp`,
    serializing `.cefb` temp-file write/`fsync`/`rename`/unlink inside
    `PersistSharedCeFeedback()`; ordered strictly **outside**
    `shared_ce_feedback_mu_`, and never acquired inside `catalog_mu_`,
    `stats_freshness_mu_`, or `layout_commit_mu_`),
    `Database::shared_ce_feedback_mu_` (in `database/database.hpp`, guarding
    the bounded `shared_ce_{exact,template}_{lru,index}_` LRUs and
    `shared_ce_table_metas_`; strict leaf lock never held across catalog reads,
    `TableStatsEpoch`, `GetTableLayoutMeta`, file I/O, or any other mutex;
    may be acquired below `TransactionManager::layout_commit_mu_` (2a) via
    `NotifyStatsCommitted` → `InvalidateSharedCeFeedbackTables`, or briefly
    below `shared_ce_feedback_io_mu_` in `PersistSharedCeFeedback`),
    `PlanCacheOorTracker::mu_` (in `query/sql_engine.cpp`, guarding the bounded
    4096-entry per-`(catalog_instance_id, key)` OOR DML mutation LRU; strict
    leaf lock released before calling `TablePendingMutationCounts`),
    and `Database::stats_freshness_mu_` (with `stats_freshness_cv_`, in
    `database/database.hpp`, guarding `stats_freshness_` and
    `next_auto_analyze_token_`): leaf locks with respect to
    `CheckpointManager::checkpoint_mu_`, `catalog_mu_`,
    `table_incarnations_mu_`, and `tlcs_attach_mu_`. `stats_freshness_mu_` is
    a strict leaf lock: never hold it across `GetStatistics`,
    `TransactionContext::EraseCachedRelation`, `Transaction::Abort`,
    `test_hook_mu_`, or any catalog, page, index, or transaction lock.
    `stats_freshness_cv_.notify_all()` runs after releasing it;
    `RefreshStatistics` waits on `stats_freshness_cv_` only when
    `ctx.txn_.WriteSetEmpty()` with no outer lock held; `DropTable` /
    `RenameTable` commit finish hooks and `WriteCheckpoint` auto-compaction
    deferral acquire it only briefly for map updates.
1d. Table / TLCS leaf locks (`table/lstable_bridge.hpp`, `table/tlcs_file.hpp`,
    `table/tlcs_file.cpp`): `LSTableBridge::full_pax_mutex_` (guards lazy
    `GetOrBuildFullPaxChunk` rebuild/cache), `TlcsFile::CacheReclaimBridge::mu`
    (acquired via `std::try_to_lock` by the `kColumnar` reclaim hook,
    exclusively on `TlcsFile` close and by `HoldReclaimBridgeForTest`),
    `TlcsFile::stream_cache_shards_[i].mu`
    (64 cache-line-aligned shards, never nested across shards),
    `TlcsFile::raw_extent_mu_`
    (guards the bounded 1–4 MiB unmapped sequential raw-extent cache; never
    nested with any other lock and never held across `PreadAllFd`, `TryReserve`,
    or `RawExtentEntry::owner` destruction; acquired via `std::try_to_lock` in
    `EvictDecodedCacheForReclaim`),
    `LSTableLazyColumnState::lazy_stripes[i]` (64 stripes guarding cached
    lazy blocks; a hit, a publication, and each CLOCK eviction step hold one
    stripe at a time, eviction only via `std::try_to_lock`, and evicted
    blocks are dropped after the stripe is released),
    `TlcsFile::varchar_bounds_mu_`, `TlcsFile::parachute_mu_` (with
    `parachute_cv_` for cold singleflight decode), and `g_tlcs_col_access_mu` (optional
    telemetry counters). All are leaf locks relative to catalog, incarnation,
    page, and transaction locks.
2. `PageManager::stub_install_mu_` (held shared by `WriteFuzzyCheckpoint` across
   block emission, and exclusively by `BeginColumnarStubReplacement` through
   `ColumnarStubInstallGuard` `Commit`/`Rollback` across installing columnar
   stubs and committing/rolling back secondary index rebuilds in
   `CompactTableImpl`; strictly below `CheckpointManager::checkpoint_mu_` (8
   outer), and ordered above `TransactionManager::layout_commit_mu_` (2a),
   `Page::Latch()`, and `BlockShard::mu` / `blocks_meta_mu_`) → `Page`
   content latch (`Page::Latch()` via `PageRef`) → PageManager block-table
   mutex (64-shard `BlockShard::mu` indexed by `SplitMix64(pid) & 63` in
   strictly ascending shard index `0..63`, and `blocks_meta_mu_` — referred to
   collectively in legacy comments as `blocks_mu_`; short map lookup/update;
   never acquire `checkpoint_mu_` or `checkpoint_io_mu_` while holding
   `stub_install_mu_` exclusively, never acquire `Page::Latch()` while holding
   `blocks_mu_` / any `BlockShard::mu` / `blocks_meta_mu_`, and never acquire
   `stub_install_mu_` while holding `layout_commit_mu_`, `Page::Latch()`, or
   any block-table mutex)
2a. Layout-commit gate (`TransactionManager::layout_commit_mu_`): acquired at
   the top of `PreCommit` (unique lock for DDL layout-generation checks such
   as `CREATE INDEX` and for `kTableLayoutMeta` `stats_reset`/`created`/
   `dropped` commits; shared lock for DML commits that mutate table
   incarnations or record `mutation_delta`) and held across
   `RemoveWaitForEdgesOf` (7), `chain_mu_` (8), `Logger::AddLog` (5),
   `CommitVersions()` (3, 6, 6a, transaction table lock), layout-generation
   bumps, `PageManager::ApplyTableLayoutMeta` (`table_layout_meta_mu_`, 4b),
   and `NotifyStatsCommitted` (`Database::shared_stats_cache_mu_`, 1c);
   released before `Abort()` and before `WaitForWalDurable()`.
   `CheckpointManager::WriteCheckpoint` also briefly acquires it exclusively
   via `AcquireLayoutCommitBarrier()` below `checkpoint_mu_` (8) to capture
   `PageManager::SnapshotTableLayoutMeta()` and `Logger::BufferedLSN()`,
   releasing it before `WaitForDurable` and `WriteFuzzyCheckpoint`. Never
   acquire `layout_commit_mu_` while holding any index gate, logger latch,
   version shard mutex, wait-for graph mutex, transaction table lock,
   `chain_mu_`, `table_layout_meta_mu_`, or `shared_stats_cache_mu_`.
3. Index mutation gate(s) (`TransactionManager::AcquireIndexReadGuard` /
   `AcquireIndexWriteGuard`) → `PageManager` `trees_mu_` →
   `PageManager::lsm_append_mu_` (serializes SSTable append streams during
   flush/compaction; acquired before per-tree `LsmTreeState::mutex` on flush
   and before `PageManager::lsm_file_mu_`) → per-tree `LsmTreeState::mutex`
4. Table-tail ownership mutex (`PageManager::table_tails_mu_`, leaf lock)
4a. Out-of-line blob store (`OutOfLineStore::pack_mu_` → `OutOfLineStore::dir_mu_`,
    plus `OutOfLineStore::fd_cache_mu_` leaf lock): `dir_mu_` protects only
    in-memory directory maps, pending txn maps, and generation pin lists;
    `fd_cache_mu_` protects the bounded LRU open segment-FD cache independently
    and is never nested with `dir_mu_` or held across open/close/read/write/
    fsync syscalls. Neither is ever held across page latches, WAL durability
    waits, segment file I/O, or memory budget reclamation.
4b. Persistent table layout metadata mutex (`PageManager::table_layout_meta_mu_`,
    strict leaf lock): guards `table_layout_meta_` for short in-memory
    lookup/apply/advance/snapshot/clear operations. May be acquired below
    `CheckpointManager::checkpoint_mu_` (8), `PageManager::stub_install_mu_`
    (2), and `TransactionManager::layout_commit_mu_` (2a); never acquire any
    other lock or perform I/O while holding it.
5. Logger enqueue latch → Logger work mutex (D1, see below); `sync_hook_mutex`
   (`recovery/logger.cpp`) guards diagnostic/test `SyncHook` registration and
   invocation around `SyncSegment`.
6. MVCC version shard mutex (`VersionShard::mutex`) → transaction table lock
   (Wound-Wait preemption, the deadlock detector's victim wounding, and the
   diagnostics listed below). Never the reverse: no path may acquire a version
   shard mutex while holding the transaction table lock.
   Also `VersionShard::mutex` → `SpillStore::LifetimeAnchor::mu` (shared) →
   `SpillStore::stripes_[segment_id % stripe_count_].mu` when
   `GarbageCollectVersions` destroys the last `shared_ptr<SpilledVersionSegment>`
   inline (`~SpilledVersionSegment` → `SpillStore::DropSegment`); never acquire
   `VersionShard::mutex` while holding any `SpillStore` lock.
6a. MVCC version shard mutex → page-chain shard mutex (leaf, see
    `TransactionManager::page_chain_shards_`): chain create/erase updates the
    per-page map under the storage shard's mutex. The page-chain shard mutex
    is never held while acquiring any other lock; `HasPageVersionChains` takes
    it alone (after an atomic fast-path check), whereas `HasVersionChain` takes
    the `VersionShard` mutex (not the page-chain shard mutex) after its atomic
    fast-path check.
7. MVCC version shard mutex → wait-for graph mutex (`wait_for_mu_`) and
   separately `deadlock_detector_mu_` (`AddWaitForEdge` inserts under
   `wait_for_mu_`, releases it, then acquires `deadlock_detector_mu_` to wake
   `deadlock_detector_cv_`; `DeadlockDetectorLoop` snapshots the graph under
   `wait_for_mu_` alone and re-locks the table only to wound).
   `TransactionManager::deadlock_detector_mutex_` serializes starting/stopping
   the detector thread outside shard/wait-for locks, and
   `TransactionManager::gc_mutex_` guards background GC wakeup/shutdown outside
   shard locks.
   `TransactionManager::pending_commits_mutex_` (short commit-timestamp/
   unpublished-set guard inside `PreCommit` / `PublishCommit`),
   `TransactionManager::catalog_commit_cb_mu_` (leaf callback guard),
   `Transaction::read_state_mutex_` (guards per-transaction read set/version
   cache across parallel scan workers), and `Transaction::finish_hooks_mu_`
   (guards transaction finish-hook registration/drain in `ForgetTransaction`)
   never acquire `VersionShard::mutex`, `wait_for_mu_`, or storage/page locks.
8. `CheckpointManager::checkpoint_mu_` (outermost checkpoint serializer) →
   `TransactionManager::layout_commit_mu_` (2a, briefly via
   `AcquireLayoutCommitBarrier()` and released before `WaitForDurable` /
   `WriteFuzzyCheckpoint`) and → transaction table lock → per-transaction
   `Transaction::chain_mu_` (the
   checkpoint's active-transaction snapshot iterates the registry under
   `checkpoint_mu_` and takes each transaction's chain mutex below the table
   lock). WAL chain maintenance (`AppendLog`, `PreCommit`'s commit record,
   `Abort`'s terminator) takes the transaction's own chain mutex (with
   `PreCommit` optionally holding outer `layout_commit_mu_` per 2a) — never the
   table lock or `checkpoint_mu_` while holding `chain_mu_` (registry cleanup
   happens after the mutex is released).
9. Expression & JIT compilation caches (`expression/jit_runtime.hpp`,
   `expression/jit.cpp`, `expression/sql_udf.cpp`):
   - `JitCacheRegistry::mu_` (short `reclaim_fns_` registration in
     `RegisterCache` and non-blocking `std::try_to_lock` snapshot in
     `Reclaim`; released before invoking each cache's `ReclaimTryLock`).
   - Per-kernel `SingleflightJitCache::mu_` (`expression/jit.cpp`) and
     `SingleflightJitCache::InFlight::m`:
     `mu_` is held only for O(1) map/LRU/`in_flight_` updates (and via
     `std::try_to_lock` in `ReclaimTryLock`). `compile_fn()`, `InFlight::m`
     waits/publications (never nested with `mu_`), evicted `ValuePtr`
     destruction, and `MaybeEnforceGlobalBudget()` all run **outside** `mu_`.
   - `JitInt64Kernels::Impl::variant_mu_` (`expression/jit.cpp`): acquired only
     via non-blocking `std::try_to_lock` in `EnsureVariant` (concurrent threads
     fall back to `RunStageTierC0` when busy). Ordered strictly above
     `TryReserveWithReclaim` → `JitCacheRegistry::Reclaim` →
     `SingleflightJitCache::mu_` / `StageVersionBudget::mu_` (all via
     `try_to_lock`), and always released before calling
     `Int64KernelsCache().AddEntryBytes`.
   - `SharedOrcJitEngine::link_mu_` (short critical section for
     `createResourceTracker`, `addObjectFile`, `lookup`, and `RemoveTracker`):
     LLVM O3 optimization, MC object emission, and both
     `SharedOrcJitEngine::CompileModule` `TryReserveWithReclaim(kColumnar, ...,
     kHigh)` sites (`expression/jit_core.cpp`) execute strictly **outside**
     `SingleflightJitCache::mu_`, `link_mu_`, `SlabJitLinkMemoryManager::mu_`,
     `JitCacheRegistry::mu_`, and `StageVersionBudget::mu_` (callers such as
     `EnsureVariant` may hold the outer `variant_mu_` or per-stage
     `EnsureCompiledSlot` mutex, which reclaim hooks never acquire). All 5
     `JitInt64Kernels::Impl::output_charge.TryAddWithReclaim` sites
     (`expression/jit.cpp`) additionally execute strictly **outside**
     `variant_mu_`; error paths inside `CompileModule` only call non-blocking
     `Release(kColumnar, ..., kHigh)`. Never acquires storage, page,
     transaction, or catalog locks.
   - `SlabJitLinkMemoryManager::mu_` (`expression/jit_core.cpp`): leaf lock
     strictly below `SharedOrcJitEngine::link_mu_`, guarding the `<2 GiB` slab's
     coalescing free-list, live-span table, and active `LinkBudgetScope`
     pointer. Never calls `TryReserveWithReclaim`, `mprotect`, `madvise`,
     `LLJIT`, or any other lock while held
     (`SlabJitLinkMemoryManager::TryChargeBudget` under `link_mu_` remains
     non-reclaiming `TryReserve(kColumnar, ..., kHigh)` outside `mu_`; budget
     reclaim and 1-shot retry run strictly outside `link_mu_`).
   - `StageVersionBudget::mu_` (`expression/jit.cpp`): leaf lock guarding the
     fixed-size 512-bucket per-stage specialization cap (C14/M8, `<= 8`
     versions/stage). Acquired strictly outside `SingleflightJitCache::mu_` and
     `link_mu_`; cleared via `std::try_to_lock` in `JitCacheRegistry::Reclaim`;
     never allocates or acquires any other lock.
   - `JitInt64Kernels::Impl::variant_mu_` (`expression/jit.cpp`): per-kernel
     mutex serializing lazy compilation and publication of `kHot`/`kWarm`/`kGen`
     stage variant modules (L18). Acquired strictly outside
     `SingleflightJitCache::mu_` and never by `JitCacheRegistry::Reclaim` hooks
     (eviction drops `shared_ptr<Impl>` outside `SingleflightJitCache::mu_`);
     ordered strictly above `SharedOrcJitEngine::CompilerPool::mu_` and
     `SharedOrcJitEngine::link_mu_`; never held during JIT or `RunStageTierC0`
     execution.
   - `RegistryMutex()` (`std::shared_mutex` in `expression/sql_udf.cpp`) is a
     leaf lock; it never calls into storage/page/transaction layers or
     `TryReserveWithReclaim` while held.
10. Executor, pipeline, and shared work-stealing pool (`common/parallel_work.cpp`,
    `executor/detail/pipeline/`, `executor/detail/relation.*`):
    - `TaskScheduler::pool_mu_` (worker creation / `stopping_` flag),
      per-worker `Worker::mu` (overflow `WorkerDeque` when the lock-free
      `Worker::inbox` atomic slot is occupied; `TrySteal` uses
      `std::try_to_lock`), per-group `TaskScheduler::ParkGroup::mu` (batched
      parking/wakeup condition variable across 8 workers, paired with
      `seq_cst` Dekker ordering on `Worker::inbox` / `Worker::queued_hint` and
      `Worker::sleeping`), and per-batch `TaskBatch::mutex` (`error`,
      completion publication, and waiter signaling) are acquired in disjoint
      scopes without nesting; task bodies execute strictly **outside** all
      four mutexes so nested dispatch and caller work-helping cannot deadlock.
    - `PipelineExecutor` stage-local `source_mu` (used only when
      `!source->SupportsParallelPull()`; bypassed on lock-free parallel-pull
      sources) sits outside per-worker sink state and is never held across
      `QueryMemoryCoordinator` waits. `OocHashBuildSink::ci_index_mu_`
      (`std::shared_mutex`) is a leaf lock protecting lazy CI index creation.
    - `GroupAggLeafSource` parallel pull `ParallelPull::parent_leaves_mu`
      (`executor/detail/pipeline/ooc_group_agg_sink.cpp`) is operator-local:
      lanes claim leaf groups through an atomic index, and the mutex only
      guards `PartitionLeafSet::DropLeaf` on the parent set once a lane
      finishes a claimed group. That drop may release grant bytes beneath it
      (`QueryMemoryGrant::LifetimeAnchor::mu` shared,
      `QueryMemoryCoordinator::ReleaseSignal::mu`); it is never held across
      leaf reads, merges, grant reservations, spill I/O, or `source_mu`.
    - `TableIncarnation::columnar_cache_->mu` is a leaf lock (never held across
      `TryReserveWithReclaim` or page latches); `Relation` instances are
      single-owner during materialization and immutable during parallel scans
      and probes.
    - `QueryMemoryCoordinator::ReleaseSignal::mu` (`common/query_grant.hpp`,
      `common/query_grant.cpp`) and `ProcessMemoryBudget::hooks_mu_`
      (`common/memory_budget.hpp`, `common/memory_budget.cpp`; `release_view_`
      is a copy-on-write snapshot published under `hooks_mu_` so `Release()`
      stays off the mutex) are acquired without holding `PageRef`, block-table
      locks, `VersionShard::mutex`, or pipeline `source_mu`.
    - Executor operator instance locks (`executor/`):
      - Per-operator instance locks — `ExecutorBase::status_mu_` (sticky status
        across workers) and `FullScan::state_mutex_` (`executor/full_scan.hpp`)
        — are operator-local leaves ordered strictly below pipeline/source
        scheduling and never nested with storage latches (`PageRef`,
        `BlockShard::mu`).
```

Timeout diagnostics (`RecordIntentWaitTimeout`) also take the transaction table lock below
a version shard mutex. They follow the same direction as
rule 6; the reverse acquisition remains forbidden.

## Rules

- **Write-intent before page latch on updates/deletes**: `Table::Update` and
  `Table::Delete` pre-acquire the MVCC write intent (`AddWriteSet`) before
  latching the target `RowPage` so contended row waits park latch-free.
  `RowPage::Insert` probes free slots under the page latch with non-blocking
  `TryAddWriteSet` and unlocks the page before `IndexInsert`.
- **Index gate before LSM-Tree mutex**: DDL takes all affected index-gate shards
  in sorted order before destroying LSM-Trees; readers hold a shared gate for
  their cursor lifetime.
- **Logger record atomicity (D1, `docs/design.md`)**: `AddLog` holds the
  enqueue latch until the whole record has landed in the ring buffer.  When
  the buffer is full the producer waits on the work condition variable **while
  keeping the latch**, ordering enqueue latch → work mutex.  The flush worker
  never acquires the enqueue latch, so the wait can never form a cycle.  A
  record's byte stream is never fragmented by another producer.
- **Logger internal mutex order**: `enqueue_latch_` → `segment_mu_` →
  (`durable_mu_`, `work_mu_`, `ring_mu_`).  `AddLog` / `TruncateTo` take the enqueue latch
  first; segment rolls and the flush worker take `segment_mu_`; `ring_mu_` is
  a leaf `std::shared_mutex` taken exclusively around ring-buffer `memset`/
  `memcpy` + `buffered_lsn_` updates (never while waiting on `work_cv_` or
  disk I/O) and via non-blocking `try_lock_shared()` in `TryCopyBuffered`; `SetFailed`
  takes `durable_mu_` and then `work_mu_` in separate short scopes (even when
  called with `segment_mu_` held), and `AdvanceDurable` / `NotifyWorker` take
  one of those leaf mutexes alone.  Never acquire `segment_mu_` or the enqueue
  latch while holding `durable_mu_` or `work_mu_`.  Keeping this order explicit
  matters because `SetFailed` does volume-state logging outside those scopes.
- **No page/tree lock while blocking on disk I/O**: `CheckpointManager` and
  `PageManager` avoid holding page latches or `blocks_mu_` across
  `WaitForDurable` and large sequential companion-file I/O (`<db>.blocks.*`,
  `<db>.lsm.*`). Current exceptions for per-tree `LsmTreeState::mutex`:
  `PageManager::FlushTreeCommittedMemToDisk` (`page/page_manager.cpp`) holds
  `lsm_append_mu_` and a `std::shared_lock` on `tree->mutex` across
  `WriteLsmRunStream`, and `PageManager::WriteFuzzyCheckpoint` holds a
  `std::shared_lock` on `t->mutex` across `MergeLsmSourcesToFd`.
- **`blocks_mu_` / 64-shard `BlockShard::mu` vs companion-file / spill mutexes**:
  `PageManager::checkpoint_io_mu_` is the outermost checkpoint I/O serializer
  held above `eviction_mu_` → `Page::Latch()` (when snapshotting a live page) →
  block-table lock (`blocks_mu_` / ascending `BlockShard[0..63]::mu`) →
  `trees_mu_` → `blocks_file_mu_` → `lsm_file_mu_` (`LoadFuzzyCheckpoint` and
  `WriteFuzzyCheckpoint` keep this strict order so companion-file leaf mutexes
  remain innermost; never acquire `checkpoint_io_mu_` or `eviction_mu_` while
  holding any of those inner locks).
  `PageManager::lsm_append_mu_` sits above per-tree `LsmTreeState::mutex`
  (shared during flush) and `PageManager::lsm_file_mu_`; never acquire
  `lsm_append_mu_` while holding a tree mutex or `lsm_file_mu_`.
  `PageManager::blocks_file_mu_`, `PageManager::lsm_file_mu_`,
  `PageManager::durable_waiter_mu_`, `PageManager::stub_hydrator_mu_`,
  `PageManager::ReclaimBridge::mu`,
  `PageManager::uncommitted_spill_store_mu_`, `SpillStore` lifetime anchor and
  per-stripe leaf mutexes (`LifetimeAnchor::mu` shared/unique and
  `stripes_[segment_id % stripe_count_].mu`, never nested across stripes),
  `LsmBlockCache::mu_`, `TransactionManager::write_set_spill_mu_`,
  and `TransactionManager::version_spill_mu_` are leaf mutexes; never acquire
  any block-table lock or `PageRef` latch while holding them, and never acquire
  `Page` latches while holding a block-table lock.
- **Uncommitted page overlay spill (`ADR 0007`)**: `EvictBatch` acquires
  `Page::Latch()` via `try_to_lock` **before** `blocks_mu_` (matching rule 2)
  to snapshot live page state, releases both before writing to
  `uncommitted_spill_store_`, and re-acquires `Page::Latch()` (`try_to_lock`) →
  `blocks_mu_` to commit the eviction after verifying `live_seq_` /
  `committed_seq_`.
- **Checkpoint lifecycle chain**: `CheckpointManager::lifecycle_mu_` →
  `PageManager::compaction_cb_mu_` → `CheckpointManager::worker_wait_mu_`.
  `Start()` and `Stop()` hold `lifecycle_mu_` and register/clear the callback
  under `compaction_cb_mu_` before taking `worker_wait_mu_`; the LSM compaction
  callback invokes `RequestCompaction()` while holding `compaction_cb_mu_` and
  takes `worker_wait_mu_` inside. Never acquire `compaction_cb_mu_` while
  holding `worker_wait_mu_`.
- **Table-tail ownership is a leaf lock**: `PageManager` may inspect or update
  table-tail state while holding a page content latch, but it must release that
  page latch before waiting on `table_tails_cv_`. Never hold `table_tails_mu_`
  while taking a page, transaction, index, or catalog latch. A pending
  tail owner is resolved only after commit or complete runtime undo.
- **WAL footer access**: The logger updates the fixed-segment footer while
  holding `segment_mu_`, then `footer_mu_`. The recovery reader
  (`RecoveryManager::SegmentFdFor` in `recovery/recovery_manager.cpp`) opens
  and validates the fixed-segment footer **outside** `read_fd_mutex_`, so
  `read_fd_mutex_` is not nested with `footer_mu_`. `footer_mu_` is a leaf
  lock and covers neither the durability barrier nor the recycle validator.
- **Write-intent timeout**: waits use `GetWriteIntentWaitLimit()` (default 5 s,
  extended toward the 60 s durability floor during WAL stalls); on expiry the
  wait gives up and returns false / `Status::kConflicts` (see
  `docs/lock_timeout.md`).

## TSAN / deadlock tests

`transaction_test`, `transaction_extra_test`, `page_manager_test`, and the
expanded concurrency suite in `.github/workflows/tsan.yml` exercise
cross-thread concurrency across storage, MVCC, WAL, index, memory budget,
parallel execution, pipeline, and PGWire server paths; extend them when adding
a new latch.

Configure with `-DTINYLAMB_ENABLE_TSAN=ON -DTINYLAMB_TSAN_DETECT_DEADLOCKS=ON`
(or `cmake --preset debug-tsan`) to verify both data-race freedom and lock-order
(ABBA) compliance. `.github/workflows/tsan.yml` enables
`TINYLAMB_TSAN_DETECT_DEADLOCKS=ON` as a gating check in both its `concurrency`
and `lock-order` jobs.

## Memory Reservation & Non-Blocking Reclaim Rules (ADR 0003)

- Callers invoke `ProcessMemoryBudget::TryReserveWithReclaim` only while holding
  no lower-layer latches (`PageRef`, `PageManager` `blocks_mu_` /
  `BlockShard::mu`, `TableIncarnation::columnar_cache_->mu`,
  `TlcsFile::cache_mu_`, `TlcsFile::dir_cache_mu_`, `TlcsFile::resident_mu_`,
  `TlcsFile::stream_cache_shards_[i].mu`, `TlcsFile::varchar_bounds_mu_`,
  `TlcsFile::parachute_mu_`,
  `JitCacheRegistry::mu_` / `SingleflightJitCache::mu_` /
  `SharedOrcJitEngine::link_mu_`). Inside a block-table
  lock or a `PageRef` latch, use non-reclaiming `TryReserve` (or
  `ReserveEmergency` for unavoidable small metadata).
- Reclaim callbacks registered on `ProcessMemoryBudget` run across 5 stages
  (`ReclaimStage::kColumnar` on `TlcsFile` and `TableIncarnation`;
  `ReclaimStage::kQueryMetadataCache` on `ParseCacheState`, `PreparedPlanCache`,
  `TemplateCacheState`, and `ScanFilterCache`; `ReclaimStage::kCleanStorage` on
  `PageManager`'s resident clean row pages and `LsmBlockCache`;
  `ReclaimStage::kCodegen` on `JitCacheRegistry`; and
  `ReclaimStage::kSpillableQuery` registered by `QueryMemoryGrant` in
  `common/query_grant.cpp`) and **must never block**:
  - `TlcsFile::EvictDecodedCacheForReclaim` acquires `resident_mu_` with
    `std::try_to_lock`, snapshots `resident_mmap_` (moving it out only on a
    tracked-budget pass, `!from_rss_pressure && freed < target_bytes &&
    resident_mmap_.use_count() == 1`; an RSS-pressure pass only advises it),
    and releases `resident_mu_` **before** calling `MemoryMap::AdviseDontNeed`
    or `old_mmap.reset()`. The re-map (`ResolveMmap` for a scan read context →
    `EnsureResidentMmap`) runs outside any hook, takes `resident_mu_` alone
    after the `mmap` call, and is never invoked with another `TlcsFile` lock
    held.
  - `ProcessMemoryBudget::hooks_mu_` snapshots hooks before invoking callbacks
    outside the lock, and `QueryMemoryCoordinator::ReleaseSignal::mu`
    coordinates grant waits without holding page, version, or pipeline source
    locks.
  - `ReclaimStage::kSpillableQuery` (`QueryMemoryGrant` constructor) holds a
    `std::weak_ptr<ReclaimState>` and is **lock-free**: it sets
    `spill_requested` (`memory_order_release`) and saturating-adds
    `target_bytes` to `reclaim_target_bytes` (`compare_exchange_weak`), then
    returns `0` immediately. Blocking pipeline sinks observe
    `grant.SpillRequested()` cooperatively outside storage latches and flush
    resident buffers via `OnSpillRequested()`.
  - Every mutex/latch acquisition inside a reclaim hook must be non-blocking
    (`std::try_to_lock` / `try_lock`) and skip the target if contended
    (all `PageManager`, `TlcsFile` — `CacheReclaimBridge::mu`, `cache_mu_`,
    `dir_cache_mu_`, `stream_cache_shards_[i].mu`, `resident_mu_`,
    `varchar_bounds_mu_`, `parachute_mu_` — executor pool, and JIT reclaim hooks skip
    immediately on a failed `std::try_to_lock`). Reclaim hooks must never
    re-enter `TryReserveWithReclaim`.
  - Waiting for a contended latch happens on the reserving side, never in a
    hook: `TlcsFile` hooks count each skipped latch in a thread-local counter,
    and `ReserveColumnarWithReclaim` (`table/tlcs_file.cpp`, used for
    `PinBlockColumns` / `PinBlockColumn` and FOR/BP pin buffers, called with
    no `TlcsFile` lock held) retries a failed `kColumnar` reservation only
    when its own pass skipped a latch held by another thread, or when
    `ColumnarReleaseEpoch()` advanced during the pass (`kColumnar` bytes were
    released or a stage reclaimed some) and
    `ReclaimableColumnarBytesEstimate()` still covers the request (a peer took
    the bytes the pass freed). A pass with neither (an injected failure, or
    `used_bytes` hints that the hooks could not evict, e.g. a pinned cache
    under another pool's pressure) fails at once even when the estimate covers
    the request. It makes at most 64 retries with yield / ≤ 1 ms
    sleep backoff and stops on statement timeout or cancellation. It adds no
    mutex, condition variable, or lock-order edge.
- **Columnar-only reclaim, non-reclaiming reservations, `RevokeLentFloor`, and
  `used_bytes` hints (ADR 0003 / ADR 0004)**:
  - `ProcessMemoryBudget::TryReserveReclaimingColumnar` invokes
    `ReclaimStage::kColumnar` exclusively (never `kQueryMetadataCache`,
    `kCleanStorage`, `kCodegen`, or `kSpillableQuery`). Because `kColumnar`
    hooks only acquire `TlcsFile` / `TableIncarnation` leaf locks via
    `std::try_to_lock`, callers may invoke `TryReserveReclaimingColumnar` (and
    `QueryMemoryGrant::TryGrow`) while holding
    `QueryMemoryGrant::LifetimeAnchor::mu` or sink locks such as
    `OocHashBuildSink::budget_grow_mu_` — still never while holding storage
    latches (`PageRef`, `BlockShard::mu`) or `TlcsFile` / `TableIncarnation`
    locks.
  - `TryReserve` and `TryReserveNoFault` remain strictly non-reclaiming: they
    never run reclaim hooks or `RevokeLentFloor`.
  - `ProcessMemoryBudget::MaybeTrimHeapAfterQuery` (query-end
    `platform::ReleaseFreeHeapToOs()` / `malloc_trim(0)`) is called only from
    `QueryMemoryGrant::ReleaseGrant` after `ReclaimState::mu` is released and
    the grant's bytes are returned; it takes no budget, grant, or `TlcsFile`
    lock and must never be called while holding one.
  - `RevokeLentFloor` runs strictly inside `ReserveReclaiming` when
    `!columnar_only`, before any reclaim stage, and invokes only
    `ReclaimStage::kSpillableQuery` Phase 0 (`kTrimUnused`) with
    `ReclaimCallContext::revoke_lent_floor = true` (non-blocking
    `std::try_to_lock` on `ReclaimState::mu`, retaining `0` unused bytes instead
    of `64 KiB`).
  - `ReclaimableColumnarBytesEstimate()` reads each `kColumnar` hook's
    `std::shared_ptr<const std::atomic<size_t>> used_bytes` hint from the
    lock-free `reclaim_view_` snapshot (returning `0` if `!view` without touching
    `hooks_mu_`; only `InvokeReclaimStageUnlocked` has a `std::try_to_lock`
    fallback). Because the `shared_ptr` is owned by `ReclaimHookEntry`, the
    atomic outlives concurrent `TlcsFile` / `TableIncarnation` teardown and
    never acquires any table or cache mutex.
