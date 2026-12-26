# WAL format

Current implementation, verified against `recovery/log_record.hpp`,
`recovery/log_record.cpp`, `recovery/logger.cpp`, and
`recovery/recovery_manager.cpp` on 2026-12-21.

Catalog rows use the [column encoding](value_storage.md). ARRAY and STRUCT
require the version marker in attribute bit 7. Bit 6 indicates a recursively
encoded child list. Unversioned nested columns fail catalog decoding.
This version applies to the column payload only.

## Segments and checkpoints

`Logger` writes segment 0 to `<db>.log` itself (the unsuffixed legacy base
file) and segment `index >= 1` to `<db>.log.<index>` with a zero-padded
20-digit index. The ordinary segment size is 16 MiB;
`TINYLAMB_LOG_SEGMENT_BYTES` can request another size. Persisted
`<db>.log.meta` geometry is authoritative once a numbered series exists or when
metadata version 2 (`fixed_size`) is active — even if only the base segment
exists (a different requested size is warned about and ignored); a numbered
series without metadata fails closed. Absolute LSNs map to `index = lsn / segment_size`
and `offset = lsn % segment_size`; recycling never renumbers them. Metadata uses
big-endian fields and CRC32C and is published through a synced temporary file
and rename. Base-file legacy migration concerns segment layout; it does not add
support for old record versions.

New records never straddle segment boundaries. If a record does not fit, the
writer waits for pending data, pre-rolls to the next segment and places the
record at its start. Legacy segments use zero padding; fixed-file segments use
the framed logical end. Readers retain boundary-spanning reads for migrated
logs, and recycling validates the next retained record boundary.

`CheckpointManager::WriteCheckpoint` returns `0` as a no-op (writing no
snapshot and recycling no WAL) when the WAL is empty (`snap_lsn == 0`).
Otherwise it chooses `min(buffered_end_at_capture, oldest_active_first_lsn)`,
waits for WAL durability, and persists committed row/LSM state with that replay
anchor in `<db>.db`.
The snapshot magic is `TLSMCKP1`, version 7 (includes the out-of-line blob store directory, native temporal `ValueType` tags `9..12`, and the persistent per-table `layout_epoch` / `committed_mutations` table). Incremental LSM checkpointing tracks per-tree dirty state since the last checkpoint so unmodified LSM trees reuse their existing disk runs without rewriting unchanged SSTables while preserving the same `TLSMCKP1` v7 format and replay-anchor invariant. It has no DPT/ATT and no checkpoint
WAL records or `.last_checkpoint` sidecar are emitted. Successful publication
allows whole WAL segments below the anchor to be recycled. After recycling,
the recovery reader drops its cached descriptors below the actual retained
boundary. In-flight readers keep their own pins until they finish. An open
that races with recycling cannot repopulate the retired prefix. There is no
full-page-image geometry requirement or full-page-image retention term.
See [recovery invariants](recovery_invariants.md) and
[page format](page_format.md).

## Record version 12

Only `LogRecord::kCurrentVersion = 12` is accepted (v12 extends
`kTableLayoutMeta` with an optional 8-byte big-endian `deleted_mutation_delta`
in `redo_data`; v11 added `kTableLayoutMeta` to persist per-table `layout_epoch`
and `committed_mutations` across clean shutdown and crash recovery; v10 bumped
the format for native temporal `ValueType` tags `kTimestamp=9`, `kDatetime=10`,
`kTime=11`, and `kInterval=12` in persisted row/catalog/key payloads; v9 added
`kValueChunk` and `kValueSeal` for out-of-line BYTES/VARCHAR values; v8 added
`kLsmPutBatch`). Versions 1–11 from earlier storage implementations are
rejected, not transparently upgraded; an older binary fails its version check
on a version-12 record instead of decoding it (ADR 0011: reload the database).

| Offset | Field | Bytes | Encoding |
|---:|---|---:|---|
| 0 | magic | 2 | native-endian integer `0x4C53` |
| 2 | version | 2 | native-endian integer 11 |
| 4 | total length, including CRC | 4 | native-endian unsigned |
| 8 | previous transaction-record LSN | 8 | big-endian |
| 16 | owner transaction ID | 8 | big-endian |
| 24 | type | 1 | `LogType` |
| 25 | flags | 1 | bit 0: `lsm_had_prev`; remaining bits: allocated page type |
| 26 | payload | variable | type-specific, below |
| total − 4 | CRC32C | 4 | native-endian standard finalized CRC32C |

The minimum record length is 30 bytes. Page IDs and slots use the big-endian
serdes helpers. Strings use a native-endian uint32 length followed by bytes.
Thus version 11 is **not an architecture-independent interchange format**: its
header, string lengths, `kValueSeal` body, and CRC retain host byte order. Do
not copy WAL between hosts of different endianness. A portable encoding needs a
new version and an explicit migration; changing readers alone would reinterpret
existing records.

`Deserialize` validates magic/version and total bounds, checks CRC over all
preceding bytes, then decodes type and payload with bounds checks. Failure
returns zero consumed bytes and is handled by recovery's tail policy.

## Record payloads

| Types | Payload |
|---|---|
| `kBegin`, `kCommit`, `kAbort`, `kBeginCheckpoint`, `kEndCheckpoint` | none |
| `kSystemAllocPage`, `kSystemDestroyPage`, `kLsmDestroy` | page/tree ID |
| `kSetRowPageNext`, `kSetRowPagePrev` | page ID, new page ID, old page ID |
| `kInsertRow`, `kCompensateUpdate` | page ID, slot, new row string |
| `kDeleteRow` | page ID, slot, old row string |
| `kUpdateRow` | page ID, slot, new row string, old row string |
| `kLsmPut` | tree ID, key, new value, old value |
| `kLsmDelete` | tree ID, key, old value |
| `kLsmPutBatch` | tree ID, common key suffix, packed key prefixes |
| `kValueChunk` | chunk number (stored in `page_id` field), 16-byte value ID, chunk payload |
| `kValueSeal` | 16-byte value ID, 20-byte seal metadata |
| `kTableLayoutMeta` | `first_pid` (8B BE), `layout_epoch` (8B BE), `mutation_delta` (8B BE), `meta_flags` (2B BE), `redo_data` (4B len + optional 8B BE non-zero `deleted_mutation_delta`) |

`kLsmPutBatch` (type 17) stands for one `kLsmPut` with an empty new value and
no old value (`lsm_had_prev` must be clear) per key, all carrying the record's
LSN. The packed prefixes are a native-endian uint32 count (1–4096) followed,
per key, by a little-endian uint16 length and the prefix bytes; key *i* is
prefix *i* followed by the suffix. Decoding rejects a count out of range,
lengths past the payload, trailing bytes, and full keys that are not strictly
ascending (so no duplicates). Abort, restart replay, and the pending-write
lookups (staged records and WAL re-read alike) expand the record into those
`kLsmPut`s and run the single-key code. Commit takes a dedicated fast path
(`PageManager::ApplyLsmPutBatchCommit`) under one tree latch that installs
empty-valued committed entries directly and checks only the in-memory overlays
(`committed_mem` and `immutable_mem`, not sorted runs) for the existing
committed LSN, relying on the empty-value contract of `LsmInsertBatch`. The
writer (`PageManager::LsmInsertBatch`, used for search-index postings, docs/FulltextSearch.md) logs only keys that are not live in memory
(memtable and committed overlays; a key only a sorted run holds is written
again, an idempotent overwrite for an empty value), skips the record entirely
when there are none, and reports a conflict when a key is held only by other
running transactions.

`kValueChunk` (type 18) and `kValueSeal` (type 19) log out-of-line
BYTES/VARCHAR payloads:

- `kValueChunk` overloads the 8-byte big-endian `page_id` field (`pid`) to
  carry the zero-extended `uint32_t chunk_no`, followed by `key` (length-prefixed
  16-byte `value_id`; decoding rejects any length other than 16) and `redo_data`
  (length-prefixed raw chunk payload).
- `kValueSeal` omits `pid` and carries `key` (length-prefixed 16-byte
  `value_id`) followed by `redo_data` (length-prefixed 20-byte native-endian
  packed `{uint64_t total_length, uint32_t chunk_size, uint32_t chunk_count,
  uint32_t whole_crc32c}`; decoding rejects any key length other than 16 or
  body length other than 20).

`kTableLayoutMeta` (type 20, 60-byte record when `deleted_mutation_delta == 0`,
68 bytes when non-zero) is emitted at most once per
touched table immediately before `kCommit` inside `TransactionManager::PreCommit`
(under `layout_commit_mu_`; exclusive for `kCreate`/`kResetMutations`/`kDrop`,
shared for DML-only updates) so per-table `layout_epoch`,
`committed_mutations`, and `committed_deleted_mutations` survive both normal
shutdown and crash recovery without a checkpoint:

- `first_pid` (`pid`, 8-byte big-endian): table head page ID (`0` and
  `UINT64_MAX` are rejected).
- `layout_epoch` (`redo_pid`, 8-byte big-endian): post-commit layout generation
  (`0` iff `kLayoutMetaDrop` is set).
- `mutation_delta` (`undo_pid`, 8-byte big-endian): committed DML row delta
  (or replacement count when `kLayoutMetaResetMutations` / `kLayoutMetaCreate`
  is set; must be `0` when `kLayoutMetaDrop` is set).
- `meta_flags` (`slot`, 2-byte big-endian bitmask): bit 0
  `kLayoutMetaResetMutations` (`1`), bit 1 `kLayoutMetaMutate` (`2`, advances
  `layout_epoch = max(cur + 1, rec.layout_epoch)`), bit 2 `kLayoutMetaDrop`
  (`4`, must not be combined with other bits; erases `first_pid`), bit 3
  `kLayoutMetaCreate` (`8`, initializes a fresh entry for `first_pid`,
  replacing any stale entry on PID reuse). Unknown bits, `lsm_had_prev != 0`,
  or non-`kUnknown` `allocated_page_type` are rejected on decode.
- `deleted_mutation_delta` (`redo_data`, length-prefixed): empty when `0`, or
  8-byte big-endian non-zero `uint64_t` (`<= mutation_delta`; must be empty
  when `kLayoutMetaDrop` is set). Other lengths, explicit zero, or values
  exceeding `mutation_delta` are rejected on decode.

`kTableLayoutMeta` is excluded from `Transaction::IsWalPayloadType` (applied
directly at `PreCommit` after `CommitVersions` and
`BumpMutatedTableLayoutGenerations`, so WAL re-read commit/abort scans never
double-apply it). During recovery, `PageManager::ReplayCommittedRecord` applies
only committed owners' records in LSN order and skips any record with
`lsn <= entry.last_lsn` already captured in the v8 checkpoint snapshot (whose
capture in `CheckpointManager::WriteCheckpoint` briefly acquires
`TransactionManager::AcquireLayoutCommitBarrier()` so no concurrent
`PreCommit` is split between WAL append and in-memory apply).

`kUnknown` is not a valid decoded type. Checkpoint enumerators remain but the
current checkpoint writer does not emit them. `kCompensateUpdate` is the only
compensation enumerator; `kFullPageImage`, allocation CLRs, B+Tree and other
legacy compensation types no longer exist. Runtime abort reverses staged
in-memory records (or walks the transaction's `prev_lsn` WAL chain in WAL
re-read mode above 4 MiB, ADR 0008) and appends `kAbort`; restart replays only
`kCommit` owners.

## Damaged tails

The first unparsable record ends the valid prefix. Recovery returns `kCorrupt`
for suspect damage unless explicit force truncation is enabled; it does not
terminate the process with `LOG(FATAL)`.

- A short trailing record in the newest legacy segment is classified
  `kTornRecord` and can be truncated automatically.
- An all-zero newest legacy tail, including one reaching the segment boundary,
  is `kZeroTail`. Legacy rolling pads before creating the next file; a crash
  between those steps therefore needs no force flag. A later segment beyond a
  missing successor still proves a hole and returns an I/O error.
- Interior corruption, missing segments and other ambiguous damage are
  `kSuspect`. Fixed-file bytes below the framed logical end are always data;
  damaged bytes there cannot claim the legacy never-written-tail exemption.

Only recognized damage is automatically truncated. Explicit force can discard
history and does not constitute proof that no acknowledged commit was lost.
There is no data-page reconstruction from full-page-image WAL in this format.

## Durability

Acknowledgement uses `WaitForDurable` on a record's exclusive end LSN, not the
record start or `CommittedLSN`. See [commit durability](commit_durability.md)
for own-commit and observed-dependency barriers.

## Fixed-file prototype (metadata version 2)

C14 introduces an opt-in fixed-file series; see
[ADR 0001](adr/0001-fixed-wal-logical-end.md) for its format and adoption gates.
Its S-byte LSN data area is followed by two 32-byte CRC32C logical-end slots.
The physical S+64 bytes never mean S+64 bytes of WAL records. A successful
fdatasync covers both data and the new logical end before DurableLSN advances.
Both slots and physical length must validate, except that a zero-length segment
file (crash residue between file creation and frame materialization) is treated
as empty-and-valid and re-initialized without explicit force on reopen or
segment roll; the older valid slot is never an automatic fallback after damage.
A damaged frame requires explicit force,
which scans the available data area for a CRC-valid prefix before truncating.
Every byte below a framed logical end is data: zero tails there cannot use
the legacy never-written-region exemption. Existing version-1 series retain
their format, and older binaries reject version 2.
