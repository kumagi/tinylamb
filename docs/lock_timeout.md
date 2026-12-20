# Write-intent timeouts & deadlock handling

Row-level write serialization uses MVCC write intents
(`TransactionManager::AcquireWriteIntent` and
`TransactionManager::WaitForRowWriteIntent` in
`transaction/transaction_manager.hpp`, sharded across 256 `VersionShard`s;
`LockManager` is retired). Waiting mode (`wait=true`) blocks up to
`TINYLAMB_WRITE_INTENT_WAIT_MS` (default **5 seconds**, stretched toward
`kDurabilityIntentWaitFloor` = 60 seconds from wait entry while a WAL
durability barrier is in flight or the group-commit backlog exceeds 1 MiB) for
a conflicting intent holder to commit or abort. Non-waiting mode
(`wait=false`, used by `TryAddWriteSet`) is a try-lock.

`DeadlockPolicy::kNoWait` also makes the transaction manager's page-specific
and all-index undo-reservation drains immediate checks. The byte reservation
and page admission checks remain active: operations that fit may proceed;
operations requiring a foreign reservation to drain return a retryable conflict.

Snapshot reads never acquire row locks or block behind write intents: they
resolve the version visible at `txn.SnapshotTimestamp()` through the MVCC
version chain.

## Isolation semantics: snapshot reads vs. DML re-evaluation

`BEGIN` pins the transaction's snapshot timestamp (`snapshot_ts = stable_timestamp_`,
`transaction/transaction_manager.cpp`), so plain `SELECT` queries inside the
transaction always read a consistent snapshot as of `BEGIN` (plus the
transaction's own writes).

DML source scans (`UPDATE`, `DELETE`, `MERGE`, and `SELECT ... FOR UPDATE`,
i.e., `lock_rows_ = true` in `table/full_scan_iterator.cpp` and
`executor/index_scan.cpp`) acquire the row's MVCC write intent first and then
evaluate predicates and `SET` expressions against the **latest committed head
version** (READ COMMITTED-style re-evaluation) rather than the `BEGIN` snapshot.
This prevents lost updates without raising serialization errors (explicit
`SERIALIZABLE` isolation is rejected with SQLSTATE `0A000`), and means a
`SELECT` and an `UPDATE`/`DELETE` with the same `WHERE` predicate in the same
transaction can observe different versions of a concurrently committed row:

| Operation | Row version seen | Blocks on write intent? | Concurrent commit after `BEGIN` |
|---|---|---|---|
| `SELECT` (plain) | `BEGIN` snapshot (+ own writes) | No | Not visible to this transaction |
| `UPDATE` / `DELETE` / `MERGE` | Latest committed head (+ own writes) | Yes | Visible to `WHERE` and `SET` after acquiring intent |
| `SELECT ... FOR UPDATE` | Latest committed head (+ own writes) | Yes | Visible after acquiring intent |

Write-intent acquisition (`TransactionManager::AcquireWriteIntent`) supports
five deadlock policies (`DeadlockPolicy`: `kLegacy` 5ms abort,
`kWaitDie`/`kWoundWait` timestamp ordering, `kDeadlockDetect` background
wait-for graph with youngest-victim wounding, and `kNoWait` immediate conflict); see
`transaction/transaction_manager.hpp` and `docs/lock_order.md`.
**The default is `kDeadlockDetect`**: the wait-for detector is
event-driven (sleeps until a wait-for edge exists) and resolves a cycle by
wounding the youngest participant within one notification. `kLegacy` remains
selectable explicitly for benchmarks.

## Single-worker / event-loop mode (`read_worker_threads < 2`)

In `tinylamb_server` (`server/postgres_server.cpp`), write-intent waiting and
deadlock detection depend on the worker pool size (`read_worker_threads` /
`--read-workers`):

- **`read_worker_threads < 2`** (`0` or `1`, as well as single-threaded
  CLI/REPL execution): write-intent waiting and deadlock detection are
  **intentionally disabled** (`DeadlockPolicy::kNoWait`), returning an
  immediate serialization conflict (`40001`) on row write-intent contention.
  With zero workers (inline execution on the event-loop thread) or a single
  worker thread, blocking a waiter on a conflicting intent holder whose
  `COMMIT`/`ROLLBACK` message is queued behind the waiter on the same thread
  would cause a single-thread event-loop self-deadlock.
- **`read_worker_threads >= 2`**: the server enables
  `DeadlockPolicy::kDeadlockDetect` with `TINYLAMB_WRITE_INTENT_WAIT_MS`
  (default 5 seconds) and caps concurrent intent waiters at
  `max(1, read_worker_threads - 2)` so at least one worker remains free to
  process the intent holder's `COMMIT`/`ROLLBACK`.

## Write-intent wait failure classification

Every failed write-intent wait records *why* it gave up —
`Transaction::IntentWaitFailure`: `kConflict` (try-mode contention),
`kWounded` (wounded by the deadlock detector or a waiter-die timestamp
rule), `kHolderAborting` (the conflicting holder started aborting),
`kTimeout` (wait deadline expired: the 5-second wait ceiling, the 5 ms `kLegacy`
wait, or a per-statement deadline from `CheckStatementTimeout`), or `kFailStopped` (the manager is
shutting down). `executor/index_scan.cpp` surfaces these as distinct
messages.

When the conflicting holder is itself aborting, waiters give up after
`kHolderAbortGiveupDelay` (250 ms, `transaction/transaction_manager.cpp`)
instead of waiting out the full 5 seconds: the holder's undo walk may need
the very page latch a waiter holds, so a shorter give-up breaks the latch
cycle. A `kDeadlockDetect` give-up also removes its own wait-for edge so a
stale edge cannot fabricate a phantom cycle.

## Implementation notes

- On write-intent conflict or timeout, the caller unwinds and aborts the
  transaction (or compensates the in-flight statement).
- By default, the 5-second wait ceiling (`TINYLAMB_WRITE_INTENT_WAIT_MS`)
  resets whenever the intent hands over to a new holder
  (`check_holder_progress`), so deep queues that make forward progress do not
  time out. When the A/B hatch `TINYLAMB_INTENT_NO_PROGRESS_RESET` is set to a
  nonempty value other than `"0"`, the wait keeps its entry-time deadline instead
  (unset, empty, or `"0"` keeps the default no-progress reset).
- Version chains and write intents are sharded across 256 `VersionShard`s by
  `(page_id * 131 + slot) % 256`.

## Statement timeout

Long-running statements (including slow result consumers) can pin MVCC
snapshots and WAL retention (`Transaction::BeginStatementTimer` /
`CheckStatementTimeout` in `transaction/transaction.cpp`). Setting
`TINYLAMB_STATEMENT_TIMEOUT_MS` (or calling
`Transaction::SetStatementTimeout`) caps execution duration in milliseconds;
`0` (the default) disables the per-statement deadline.

After Cascades search, the optimizer checks the active statement deadline
and cancellation flag before interpreting the search result. An interrupted
search returns `kQueryCanceled` even if it found no physical implementation.
