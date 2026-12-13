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
2. `PageManager::stub_install_mu_` (shared during fuzzy-checkpoint block
   emission, exclusive during atomic table-chain stub installation) → `Page`
   content latch (`PageRef`) → PageManager `blocks_mu_` (short map
   lookup/update; never acquire `Page::Latch()` while holding `blocks_mu_`, and
   never acquire `stub_install_mu_` while holding `Page::Latch()` or
   `blocks_mu_`)
2a. Layout-commit gate (`TransactionManager::layout_commit_mu_`): acquired at
   the top of `PreCommit` (unique lock for DDL layout-generation checks such
   as `CREATE INDEX`, shared lock for DML commits that mutate table
   incarnations) and held across `RemoveWaitForEdgesOf` (7), `chain_mu_` (8),
   `Logger::AddLog` (5), `CommitVersions()` (3, 6, 6a, transaction table lock),
   and layout-generation bumps; released before `Abort()` and before
   `WaitForWalDurable()`. Never acquire `layout_commit_mu_` while holding any
   index gate, logger latch, version shard mutex, wait-for graph mutex,
   transaction table lock, or `chain_mu_`.
3. Index mutation gate(s) (`TransactionManager::AcquireIndexReadGuard` /
   `AcquireIndexWriteGuard`) → `PageManager` `trees_mu_` →
   `PageManager::lsm_append_mu_` (serializes SSTable append streams during
   flush/compaction; acquired before per-tree `LsmTreeState::mutex` on flush
   and before `PageManager::lsm_file_mu_`) → per-tree `LsmTreeState::mutex`
4. Table-tail ownership mutex (`PageManager::table_tails_mu_`, leaf lock)
4a. Out-of-line blob store (`OutOfLineStore::pack_mu_` → `OutOfLineStore::dir_mu_`,
    leaf lock): `dir_mu_` protects only in-memory directory maps, pending txn
    maps, and generation pin lists; it is never held across page latches, WAL
    durability waits, segment file I/O, or memory budget reclamation.
5. Logger enqueue latch → Logger work mutex (D1, see below)
6. MVCC version shard mutex (`VersionShard::mutex`) → transaction table lock
   (Wound-Wait preemption and the deadlock detector's victim wounding and the diagnostics listed below).
   Never the reverse: no path may acquire a version shard mutex while holding
   the transaction table lock.
6a. MVCC version shard mutex → page-chain shard mutex (leaf, see
    `TransactionManager::page_chain_shards_`): chain create/erase updates the
    per-page map under the storage shard's mutex. The page-chain shard mutex
    is never held while acquiring any other lock; `HasPageVersionChains` takes
    it alone (after an atomic fast-path check), whereas `HasVersionChain` takes
    the `VersionShard` mutex (not the page-chain shard mutex) after its atomic
    fast-path check.
7. MVCC version shard mutex → wait-for graph mutex (`AddWaitForEdge` under the
   shard lock; the detector snapshots the graph under the graph mutex alone
   and re-locks the table only to wound).
8. `CheckpointManager::checkpoint_mu_` (outermost checkpoint serializer) →
   transaction table lock → per-transaction `Transaction::chain_mu_` (the
   checkpoint's active-transaction snapshot iterates the registry under
   `checkpoint_mu_` and takes each transaction's chain mutex below the table
   lock). WAL chain maintenance (`AppendLog`, `PreCommit`'s commit record,
   `Abort`'s terminator) takes the transaction's own chain mutex (with
   `PreCommit` optionally holding outer `layout_commit_mu_` per 2a) — never the
   table lock or `checkpoint_mu_` while holding `chain_mu_` (registry cleanup
   happens after the mutex is released).
```

Timeout diagnostics (`RecordIntentWaitTimeout`) and reservation diagnostics
(`DebugDumpAllIndexReservations`) also take the transaction table lock below
a version/index reservation shard mutex. They follow the same direction as
rule 6; the reverse acquisition remains forbidden.
Index-undo reservation drain waits order
`TransactionManager::reservation_drain_mu_` → index reservation shard mutex
(`WaitForAllIndexReservationsDrain` holds `reservation_drain_mu_` while calling
`HasForeignIndexReservations`, which locks each shard mutex; release-side
notifications acquire `reservation_drain_mu_` alone, never while holding a
shard mutex).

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
  `<db>.lsm.*`).
- **`blocks_mu_` vs companion-file / spill mutexes**:
  `PageManager::checkpoint_io_mu_` is the outermost checkpoint I/O serializer
  held above `eviction_mu_` → `blocks_mu_` → `trees_mu_` → `blocks_file_mu_` →
  `lsm_file_mu_` (`LoadFuzzyCheckpoint` and `WriteFuzzyCheckpoint` keep this
  strict order so companion-file leaf mutexes remain innermost; never acquire
  `checkpoint_io_mu_` or `eviction_mu_` while holding any of those inner locks).
  `PageManager::lsm_append_mu_` sits above per-tree `LsmTreeState::mutex`
  (shared during flush) and `PageManager::lsm_file_mu_`; never acquire
  `lsm_append_mu_` while holding a tree mutex or `lsm_file_mu_`.
  `PageManager::blocks_file_mu_`, `PageManager::lsm_file_mu_`,
  `PageManager::uncommitted_spill_store_mu_`, `SpillStore::mu_`,
  `LsmBlockCache::mu_`, `TransactionManager::write_set_spill_mu_`, and
  `TransactionManager::version_spill_mu_` are leaf mutexes; never acquire
  `blocks_mu_` or any `PageRef` latch while holding them, and never acquire
  `Page` latches while holding `blocks_mu_`.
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
  holding `segment_mu_`, then `footer_mu_`. The recovery reader validates it
  while holding `read_fd_mutex_`, then `footer_mu_`. `footer_mu_` is a leaf
  lock and covers neither the durability barrier nor the recycle validator.
- **Write-intent timeout**: waits use `GetWriteIntentWaitLimit()` (default 5 s,
  extended toward the 60 s durability floor during WAL stalls); on expiry the
  wait gives up and returns false / `Status::kConflicts` (see
  `docs/lock_timeout.md`).

## TSAN / deadlock tests

`transaction_test`, `transaction_extra_test`, and `page_manager_test` exercise
cross-thread concurrency; extend them when adding a new latch.

The default TSAN build runs with `detect_deadlocks=0`, so it finds data races
only and does **not** verify the acquisition order above.  Lock-order (ABBA)
inversions are checked only by configuring with
`-DTINYLAMB_ENABLE_TSAN=ON -DTINYLAMB_TSAN_DETECT_DEADLOCKS=ON`; the `tsan`
workflow's `lock-order` job does this (advisory until its baseline is clean).

## Memory Reservation & Non-Blocking Reclaim Rules (ADR 0003)

- Callers invoke `ProcessMemoryBudget::TryReserveWithReclaim` only while holding
  no lower-layer latches (`PageRef`, `PageManager::blocks_mu_`,
  `TableIncarnation::columnar_cache_->mu`, `TlcsFile::cache_mu_`,
  `TlcsFile::dir_cache_mu_`, `TlcsFile::resident_mu_`). Inside
  `blocks_mu_` or a `PageRef` latch, use non-reclaiming `TryReserve` (or
  `ReserveEmergency` for unavoidable small metadata).
- Reclaim callbacks registered on `ProcessMemoryBudget` (`ReclaimStage::kColumnar`
  on the `TlcsFile` decoded-block cache and `TableIncarnation`'s columnar cache,
  `ReclaimStage::kCleanStorage` on `PageManager`'s resident clean row pages and
  `LsmBlockCache`; `ReclaimStage::kSpillableQuery` registered by
  `QueryMemoryGrant` for limited grants, which atomically sets
  `spill_requested` and accumulates `reclaim_target_bytes` so queries spill at
  chunk boundaries, returning `0` synchronously) **must never block**:
  `ProcessMemoryBudget::hooks_mu_` snapshots hooks before invoking callbacks
  outside the lock, and `QueryMemoryCoordinator::mu_` coordinates grant waits
  without holding page or version locks. Every mutex/latch acquisition inside a
  reclaim hook must be non-blocking (`std::try_to_lock` / `try_lock`) and skip
  the target if contended (most hooks skip immediately on the first failed
  `try_lock`; `TlcsFile`'s reclaim hook performs a bounded non-blocking retry of
  up to 64 `try_lock` + `std::this_thread::yield()` attempts on its bridge and
  cache mutexes before skipping). Reclaim hooks must not re-enter
  `TryReserveWithReclaim`.
