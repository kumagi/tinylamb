# `transaction/` — Layer 3 storage: MVCC + locks + txn lifecycle

Strict-2PL + MVCC version chains + write intents. Normative doc:
`docs/lock_order.md` (+ `docs/commit_durability.md`, `docs/lock_timeout.md`).

## Key files

- `transaction.{hpp,cpp}` — `Transaction{txn_id, snapshot, read/write sets,
  prev_lsn chain, status}`. Emits row (`InsertLog`/`UpdateLog`/`DeleteLog`/
  `SetRowPageNextLog`/`SetRowPagePrevLog`), LSM index (`LsmPutLog`/
  `LsmDeleteLog`/`LsmDestroyLog`), page allocation (`AllocatePageLog`/
  `DestroyPageLog`), and CLR log records; visibility and durability are
  separate (dependent durable-LSN barrier before commit). `ReserveIndexUndoBytes`
  tracks per-page index-undo byte reservations across 64 shards (counted per
  `(page, owner)` under each shard's mutex so coarse foreign-owner checks stay
  O(1) per shard).
- `transaction_manager.{hpp,cpp}` — `Begin(read_only)` / `PreCommit` /
  commit (`COMMIT` record → publish versions/release intents → durability
  barrier → reply) / abort (reverse staged in-memory records, discard pending
  versions, append `kAbort`; no restart undo chain). All locks held to commit/abort (Strict 2PL).
  `layout_commit_mu_` serializes DDL layout-generation verification + commit
  publication (`unique_lock`) against concurrent DML commit publication +
  generation bumps (`shared_lock`) at the top of `PreCommit` (released before
  `Abort()` and `WaitForWalDurable()`; see `docs/lock_order.md` rule 2a).
  `PrepareCommitForDurableReply` can return the explicit own+dependency
  barrier after publication; its caller MUST wait and surface failures before
  external results/acknowledgements. GC retains undurable committed versions.
  A write-capable context with no WAL/write/index/allocation work uses the
  dependency-only finish path; empty read work must not manufacture an own
  COMMIT record. Staged version writes still require normal publication.
  `synchronous_commit_` switch; deadlock policy selectable
  (`kLegacy/kWaitDie/kWoundWait/kDeadlockDetect/kNoWait`; **default
  `kDeadlockDetect`** — event-driven wait-for detector, spawns with the
  manager, wounds the youngest cycle participant; `kNoWait` fails immediately
  on write-intent/drain conflict for single-threaded server paths; `kLegacy`
  is the old 5ms-timeout behavior kept for benchmark comparability). The write-intent
  wait's latch-cycle escape hatch (a waiter that holds a page latch its
  blocked holder needs) gives up after
  `TINYLAMB_WRITE_INTENT_WAIT_MS` (default 5000); every give-up bumps
  `RuntimeStats().write_intent_wait_timeouts` — surfaced by the TPC-C
  benchmark as `mvcc.write_intent.wait_timeouts` — and logs the row
  rate-limited, so a climbing gauge exposes a latch-cycle hot spot.
  **The wait deadline (and the 250ms holder-abort grace) restart on every
  intent handover**: on a contended hot row the waiters queue, and each
  handover is progress — only a single holder that never moves rides the
  hatch to its limit. `TINYLAMB_INTENT_NO_PROGRESS_RESET=1` restores the
  entry-time deadline for A/B comparisons.
  **The escape hatch is durability-aware**: while a WAL durability barrier
  is in flight (commit fsync, write-back gate — counted by
  `DurabilityBarrierGuard` around `WaitForWalDurable`) or the group-commit
  backlog exceeds 1 MiB, an expired hatch deadline extends toward
  `kDurabilityIntentWaitFloor` (60 s) instead of firing. A stalled fsync slows
  holders without deadlocking them, and timing their waiters out manufactured
  abort cascades whenever a data-file sync stretched every fsync.
  MVCC version chains live
  in 256 shards; the background GC worker sweeps small version spaces in
  one full pass and large ones in rotating shard windows (adaptive to
  `kGcFullScanChainLimit`), so GC's shard-lock interference stays bounded
  no matter how many chains accumulate over a long uptime. Retained chains
  are retried on the 100 ms timed wake after writes stop: untouched shards,
  finishing snapshots, and WAL durability can need another pass without a
  writable commit. Keep retention out of the wake predicate so pinned chains
  never busy-spin. `RuntimeStats()`
  carries long-uptime gauges (active transactions, retained version chains,
  oldest-snapshot lag); `GarbageCollectVersions` rate-limits a WARN when a
  live snapshot pins a large chain backlog.
  Stale index epochs retain a bounded exact key history under the existing
  index-gate shard: pending removed keys + committed keys newer than a reader.
  Readers may refine a coarse stale-root fallback only while holding that
  same shared gate and proving their entire encoded seek range disjoint.
  Keep 512 committed events / 64 KiB of key bytes per shard; eviction advances
  a timestamp watermark, so older snapshots still fall back. Pending keys
  have separate 512-key / 64-KiB / 128-owner bounds. Exceeding those bounds or
  losing allocation precision revokes that shard's refinement. Legacy
  root-only mutation calls revoke manager-wide refinement. Commit/abort
  resolve records inside the existing write gate; allocation failure in this
  optional metadata must never fail an already published commit.
- **Large-transaction OOC spills (P6a / P6b, ADRs 0007 / 0008):**
  - WAL re-read mode (`kDefaultWalRereadThresholdBytes = 4 MiB`): once a
    transaction's staged WAL buffer exceeds the threshold, staged copies are
    dropped and abort/commit replay re-reads its WAL chain via `Logger::TryCopyBuffered`
    and `RecoveryManager::ReadLog`.
  - Write-set spill (`kDefaultWriteSetSpillEntries = 4096`): excess write-set
    entries spill to `SpillStore` as raw `RowPosition` bytes via
    `SpillSegmentWriter::Write` (no `RowBlockCodec` framing).
  - MVCC version payload spill (`kDefaultVersionSpillThresholdBytes = 4 MiB`,
    `kVersionSpillSegmentBytes = 256 KiB`): cold MVCC version payloads spill
    via `SpillStore` while active snapshot reads reload transparently.
  - Statement timeout (`TINYLAMB_STATEMENT_TIMEOUT_MS` / `SetStatementTimeout` /
    `CheckStatementTimeout`) bounds long-running reader retention of MVCC
    versions and WAL segments.

## Two things you must not conflate

Page content **latch** (`PageRef`) vs MVCC **write-intent** (version chain).
Canonical flow: `Begin → write-intent → WAL → PreCommit/Abort`.

Test: `./build/transaction_test`, `transaction_extra_test`,
`transaction_coverage_test`, `index_key_history_test`.
