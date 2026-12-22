# Page and persistence format

`tinylamb` keeps table rows in variable-capacity in-memory `RowPage` blocks
(`page/row_page.hpp`) and secondary/catalog indexes in `LsmIndex` trees
(`index/lsm_index.hpp`) managed by `PageManager` (`page/page_manager.hpp`,
partitioned across 64 cache-line-aligned block-table shards indexed by
`SplitMix64(pid) & 63` under ascending shard lock order; see [lock order](lock_order.md)).

Catalog rows use the [column encoding](value_storage.md). ARRAY and STRUCT
require the version marker in attribute bit 7. Bit 6 indicates a recursively
encoded child list. Unversioned nested columns fail catalog decoding.
This version applies to the column payload only.

## `PageType` (`page/page_type.hpp`)

- **`PageType::kUnknown` (0)** — uninitialized placeholder.
- **`PageType::kRowPage` (1)** — in-memory slotted row block (`RowPage`), linked
  into per-table doubly-linked chains (`prev_page_id_`, `next_page_id_`) with
  a `page_lsn` stamp and per-row commit stamps (`committed_link_lsn_`,
  `committed_lsns_`).
- Retired B+Tree page types (`BranchPage`, `LeafPage`, `MetaPage`, `FreePage`)
  have been removed; all indexes and catalog maps are stored as LSM-Tree runs
  in `PageManager`.

## `<dbname>.db` snapshot format (`page/page_manager.cpp`)

When LSM compaction completes or an explicit `WriteCheckpoint` runs with a
non-empty WAL (`snap_lsn > 0`; `WriteCheckpoint` returns `0` as a no-op without
writing `<dbname>.db` when the WAL is empty, and shutdown does not write a
final snapshot — the WAL is replayed on next open),
`PageManager::WriteFuzzyCheckpoint` atomically writes `<dbname>.db` via a
temporary file + `fsync` + `rename` with the following layout:

| Section | Fields | Purpose |
|---------|--------|---------|
| Header | In order: `magic` (8 bytes, `TLSMCKP1`), `version` (u32, 7), `replay_start_lsn` (u64), `max_committed_txn_id` (u64), `has_blocks_flag` (u32), `target_blocks_gen` (u64), `has_lsm_flag` (u32), `target_lsm_gen` (u64) | Snapshot identity, WAL replay anchor, transaction-ID high-water mark, and presence/generation of the blocks and LSM sidecar files (v5 appended the out-of-line blob store directory string before the trailing CRC32C; v6 bumped for native `TIMESTAMP`/`DATETIME`/`TIME`/`INTERVAL` `ValueType`s and retired the `DecodeLegacyTable` catalog fallback; v7 appends the persistent per-table layout-epoch and committed-mutation table after the blob store directory and before the trailing CRC32C per ADR-0011; `<db>.blob.<segment_id>` stores 16 KiB-target chunk frames with native-endian magic `0x46424C54` / `"TLBF"` v1, native-endian header fields, and per-frame CRC32C) |
| Pages | `max_pid`, `free_range_count` followed by coalesced `[lo, hi]` free ID ranges, then `[chunk_count > 0 ... 0]` streaming page batches encoding `kDiskBackedSlotTag` (referencing `<dbname>.blocks` for gen 0 or `<dbname>.blocks.<gen>` for `gen > 0` via `{disk_offset (u64), disk_length (u32)}`), `kColumnarStubSlotTag`, or inline row-page state | Committed state of all live and evicted `RowPage` blocks bounded by chunk batching without holding a full-DB snapshot vector in RAM |
| Trees | `num_trees` followed by per-tree `(tree_id, storage_mode)` switching between one compacted `<dbname>.lsm` (gen 0) / `<dbname>.lsm.<gen>` (`gen > 0`) disk run (`kLsmTreeStorageDisk = 1`: `entry_count`, `blk_count`, `LsmRunBlockMeta[]`) and inline entries (`kLsmTreeStorageInline = 0`: `nentries`, `(lsn, key, val)[]`) | Compacted committed state of all LSM-Tree indexes and catalog trees (incremental checkpointing tracks per-tree dirty state since the previous checkpoint and skips re-merging unmodified disk runs) |
| Blob directory | Length-prefixed `ool_dir` (`u32` byte length + bytes) | Out-of-line blob store directory (`OutOfLineStore::SerializeDirectory`) |
| Table layout metadata (v7) | `layout_meta_count` (`u32`), followed by `layout_meta_count` entries of `(first_pid: u64, layout_epoch: u64, committed_mutations: u64, last_lsn: u64)` in strictly ascending `first_pid` order | Persistent per-table `TableIncarnation::LayoutGeneration()` epoch and committed DML mutation count (eliminating per-startup re-seeding so `TLSTMET8` / TLCS / clustered-order / `LpBound` proofs survive reopen and crash recovery). `last_lsn` uses `UINT64_MAX` (`LogRecord::kUnknownRecordLsn`) when no WAL record has been applied (since offset `0` is a valid LSN); during WAL replay, `kTableLayoutMeta` records with `lsn <= last_lsn` are skipped idempotently. Readers reject `first_pid == 0`, `first_pid == UINT64_MAX`, unsorted/duplicate `first_pid`, `layout_epoch == 0`, out-of-bounds counts, and trailing bytes with `Status::kCorrupt`. |
| Footer | `crc32c` | Whole-payload standard CRC-32C (`Crc32C`: initial and final XOR `0xffffffff`) |

The header is 52 bytes; integers are written in native byte order. Older
versions are rejected with `Status::kCorrupt`. In v5+ blob segments
(`<db>.blob.<segment_id>`), all frame header fields (`magic` `0x46424C54` /
`"TLBF"`, `chunk_no`, `payload_length`), the trailing frame `crc32c`, and the
embedded blob directory integers likewise use host/native endianness
(little-endian on x86-64/ARM64), matching `wal_format.md`'s explicit
endianness contract. The transaction-ID high-water
mark can include aborted transactions and seeds the next ID. Each sidecar flag
is 0 or 1; when set, generation `0` maps to the unsuffixed path
(`<dbname>.blocks` or `<dbname>.lsm`), and `gen > 0` maps to
`<dbname>.blocks.<gen>` or `<dbname>.lsm.<gen>` (any `.0` suffixed file is
treated as stale and removed during cleanup). The writer emits generation 0
when the corresponding flag is clear; the loader limits the blocks generation
to u32.

### LSM run blocks

A disk run in `<dbname>.lsm` (gen 0) or `<dbname>.lsm.<gen>` (`gen > 0`) is a
sequence of CRC-32C-protected data blocks, each addressed by one
`LsmRunBlockMeta` (`last_key`, offset, length, entry count). A block is
`magic (u32) | entry_count (u32) | entries | crc32c` and holds up to ~32 KiB of
encoded entries and at most 1024 entries (`page/page_lsm_store.cpp`). Two entry
encodings exist; the writer emits v2 by default (`TINYLAMB_LSM_RUN_FORMAT_V1`
selects v1 for A/B measurements) and the reader accepts both (a documented
exception to [ADR 0011](adr/0011-no-on-disk-compatibility.md)):

- **v1** (`TLRB`): `lsn (u64) | deleted (u8) | key_len (u32) | key |
  value_len (u32) | value`.
- **v2** (`TLR2`): `varint shared | varint suffix_len | suffix |
  varint value_len | value | varint (zigzag(lsn − previous lsn) << 1 |
  deleted)`. `shared` counts the leading key bytes equal to the previous
  entry's key in the same block (0 for the first entry, whose LSN deltas
  from 0). When a block encounters an LSN `> INT64_MAX` or a delta where
  `ZigZag(delta)` sets bit 63, the writer falls back per block to v1 (`TLRB`) so
  encoding remains lossless. The decoder rejects a shared length beyond the
  previous key, any overrun, a negative LSN, descending keys and trailing bytes.
  Search-index
  postings, whose sorted keys share the gram and the high bytes of the row
  position, shrink from ~37 to ~12 bytes on disk (docs/FulltextSearch.md);
  the per-entry LSN delta (typically 2–4 bytes) is now about as large as the
  position suffix.

On startup, `RecoveryManager::RecoverFrom` loads `<dbname>.db` via
`PageManager::LoadFuzzyCheckpoint`. When a checkpoint snapshot is loaded
(`ckpt_loaded`), the replay anchor is `min(checkpoint_lsn, replay_start_lsn)`
(or `replay_start_lsn` when the caller passes `checkpoint_lsn == 0`); when no
checkpoint is loaded, the anchor is `checkpoint_lsn`. Before scanning,
`RecoverFrom` rejects `anchor_lsn == 0 && log_start > 0`,
`anchor_lsn < log_start`, or `anchor_lsn > on_disk` with `Status::kCorrupt`,
and then starts WAL replay at `scan_start = std::max(anchor_lsn, log_start)`.

## PAX chunk checksums（`table/pax_chunk/pax_chunk_scan.cpp` は Wave 9c で削除済み）

旧 PAX チャンクコンテナ（`table/pax_chunk/pax_chunk_scan.cpp`、Wave 9c で削除済み）は既定で `format_version = 2` を書き出し、
`crc_data` と `crc_footer`（計 8 バイト）を `footer_size` の直前に付与していた（英語原文: historical PAX chunks wrote `format_version = 2` by default, appending `crc_data` and `crc_footer`）。
これらは `Crc32cOf`（初期値 `0xffffffff`、**最終 XOR なし**の生の Castagnoli レジスタ値、標準 CRC-32C のビット反転）を使っていた。スナップショット側の `Crc32C` 規約とは異なる点に注意（`TINYLAMB_NO_CRC` 設定時は `format_version = 1`）。`Crc32CTest.AuditPaxChecksumUsesRawRegisterConvention` が生のレジスタ規約を固定している。

## TLCS v4 columnar table file format (`table/tlcs_file.{hpp,cpp}`)

`<db>.db.tlcs.<first_pid>` uses magic `TLCS0001` and `kFormatVersion = 4`. The
trailing `0001` in the magic is a historical label; the authoritative format
version is the `version` field in the header. `TlcsFile::Open` accepts v4 and
rejects older versions, including v3 and v2, per ADR 0011 (a version-mismatched
`.tlcs` file is never deleted when the table's page chain contains
`RowPage::IsColumnarStub()` pages or cannot be scanned completely; it fails
closed with `Status::kCorrupt` unless a matching v4 `.bak.*` restores it):

- **Fixed 72-byte Header (offset `0`)**: magic (`8B`), `version = 4`,
  `flags = 0`, `layout_generation`, `first_pid`, `total_rows`, `block_count`,
  `column_count`, `meta_dir_offset`, `meta_dir_length`, `meta_dir_crc32c`,
  and `hdr_crc32c`.
- **Interleaved Column Data & Paged Directory Groups**: every up-to-128 block
  batch writes column streams using `TlcsColumnEncoding` tags 0–16: active
  default writer tags `kNarrowDict` (1), `kFor` (2, all-NULL / fallback),
  `kPaxNativeNumeric` (12), and `kPaxNativeVarChar` (13); reserved/retired
  tags 14 (`kAlpDouble`), 15 (`kOnPair16`), and 16 (`kFastLanesFor`), whose
  encoders/decoders were removed (rejected as `kCorrupt` on decode and never
  reused for future tags);
  legacy/fallback writer tags `kRawDouble` (3), `kVarChar` (4),
  `kTemporalText` (5), `kVarCharFrontDict` (6), `kBitPackedFor` (7),
  `kXorDouble` (8), `kVarCharPhraseTable` (9), `kZstdVarChar` (10), and
  `kZstdNumeric` (11); plus `kConstNull` (0) for empty blocks and all-NULL
  non-integer blocks including `TIMESTAMP`/`DATETIME` (all-NULL
  `INT64`/`DATE`/`TIME` blocks use `kFor` with `for_width = 0`).
  Native `kTime` (8-byte `int64_t` nanoseconds in `[0, 86'400'000'000'000)`)
  uses the integer-like encodings (no new `PaxChunk::Scheme`) and validates
  every non-NULL decoded value on read (`kCorrupt` on out-of-range). Native
  `kTimestamp` and `kDatetime` encode non-empty blocks as a structure-of-arrays
  (SoA) stream of `n` little-endian `int64_t` `seconds` followed by `n`
  little-endian `uint32_t` `nanos` when any non-NULL row has `nanos != 0`
  (`sub = 12`, else `sub = 8` omitting the nanos plane; `0` in NULL slots),
  stored either raw under `kFor` (`for_width = sub`, `for_base = 0`) or
  compressed under `kZstdNumeric` (inner tag `kFor`, `sub` in `{8, 12}`);
  dictionaries are rejected for `kTimestamp`/`kDatetime`, and decoders validate
  `TimestampValue::IsValid()` and zero `reserved` on every row. Uniform-scale
  `NUMERIC(p, s)` (`DeclaredNumericKind::kNumeric`, `1 <= p <= 38`,
  `0 <= s <= min(9, p)`; bare `NUMERIC` maps to `(38, 9)`) is also stored in
  TLCS v4 with no new `PaxChunk::Scheme` or encoding tag (dictionaries are
  rejected, `has_min_max = false`, and all-NULL blocks use `kConstNull`):
  `p <= 18` (`Decimal64`) stores signed `int64_t` unscaled values via
  `kFor`/`kBitPackedFor`/`kPaxNativeNumeric`/`kZstdNumeric` and validates
  `|unscaled| < 10^18` on read (`kCorrupt`); `19 <= p <= 38` (`Decimal128`)
  stores an SoA stream of `n` little-endian `uint64_t` `lo` words (`sub = 8`,
  sign-extended from `int64_t` when all non-NULL rows fit in signed 64-bit)
  followed by `n` little-endian `int64_t` `hi` words when any non-NULL row
  exceeds signed 64-bit (`sub = 16`; `0` in NULL slots), raw under `kFor`
  (`for_width = sub`, `for_base = 0`) or compressed under `kZstdNumeric`
  (inner tag `kFor`, `sub` in `{8, 16}`), validating `|unscaled| < 10^38` on
  read (`kCorrupt`). `BIGNUMERIC`, `scale > 9`, mixed-scale rows, and
  out-of-range `Decimal64` rows stay on heap (`Status::kNotImplemented`).
  Native `kInterval` (like `kArray`, `kStruct`, and `VECTOR`) is not
  compacted to TLCS and returns `Status::kNotImplemented` (heap `RowPage`
  storage). `kTemporalText` (5) remains for `STRING` columns. Each batch
  is followed by an aligned `DirGroup` containing
  `[block_count * uint64_t stub_pids]` (patched during `FinalizeTlcsFile`)
  and `block_count` serialized `BlockDirEntry` payloads (`row_count`,
  `has_any_null`, per-column `ColumnMeta`).
- **Compact Meta Directory (at `meta_dir_offset`)**: stores column types
  (`(type: u8, is_unsigned: u8)` per column, followed by
  `(precision: u8, scale: u8)` with `is_unsigned == 0` when `type == kNumeric`),
  small dictionaries (`<= 254` entries), `dir_group_size (= 128)`,
  `group_count`, fixed-size `DirGroupMeta` summaries (`group_offset`,
  `block_count`, `pid_crc32c`, `body_size`, `body_crc32c`, `first_pid`,
  `last_pid`, `min_pid`, `max_pid`, `pids_monotonic`), the embedded column
  statistics section `{codec: u8, stored_len: u32, bytes}` (`codec = 0` stores
  raw `TLCSST08` bytes; `codec = 1` stores a `tlcs_compression` Zstd frame
  `[u8 inner_tag = 0x53][u8 inner_subtag = 0x08][u32 orig_len][u32 crc32c]
  [zstd]` whose decompressed payload is `TLCSST08`; writers use `codec = 0`
  when compression is disabled or Zstd does not shrink the blob, and drop the
  section (`stored_len = 0`) when the raw blob exceeds 64 MiB; readers reject
  unknown codecs, `orig_len > 64 MiB` before allocating, content-size or
  CRC32C mismatches, and wrong inner tags with `Status::kCorrupt`), allowing
  large tables to open with `O(N / 128)` directory index
  metadata in RAM and fault `DirGroup` slices through a bounded LRU cache.
- **Column Synopsis Trailer (at the end of the compact meta directory)**:
  for each column, `has_null`, `is_monotonic`, `is_unique_nonnull`,
  `is_identity_1_to_n` (one byte each, 0/1) followed by `min_int` and `max_int`
  (`int64_t` each). Every v4 file carries this trailer.

For narrow TLCS dictionaries, every non-NULL row must reference an existing
entry. The NULL bitmap permits a sentinel code on a NULL row. PAX Dict and
OpDict payloads encode valid indices even for NULL placeholders, including
dictionary-backed ALP mantissas. Decoders reject out-of-range references
before exposing decoded values or dictionary codes.

A TLCS reader pins one file generation when it opens the file. Metadata
reads, positional reads, and both initial and lazy memory mappings use the
same open file descriptor. After an atomic replacement at the same path,
only a new reader can see the new file. Eviction and remapping preserve
the original reader's generation.

During a pipeline scan, a lazily decoded block retained in the shared cache
is charged to the columnar pool. A transient block uses the scan's limited
query grant when available. If the grant cannot cover it or there is no
limited grant, the scan requests space from the process query pool. The
transient charge ends when the iterator releases the block.

## Catalog Statistics Format (v8: `TLSTMET8` / `TLSTCOL8` / `TLSTFD08` / `TLSTSMP8` / `TLCSST08`)

Table and column statistics persisted in the `statistics_` catalog LSM index
and embedded inside `.tlcs` directories follow ADR-0011 (no backward
compatibility; legacy `TLSTMET7`, monolithic `TLSTATS` v7, and
`kTlcsStatsNormsMagic` are retired). Every record carries its own `uint64_t`
magic tag, enforces bounded lengths and finite/in-range scalars, and must end at
exact EOF (wrong magic, truncation, trailing bytes, unknown flag bits,
non-finite floats, or missing/unexpected subkeys fail closed with `kCorrupt`).
`SublimeSketch` is transient during collection and is never persisted.

Catalog entries for `<table>` use disjoint 1-byte-tagged subkeys under
`<table>\0` (never colliding with `<table>_x` since `'\0' < '_'`):

- **`<table>` — metadata (`TLSTMET8`, `0x544C53544D455438`)**:
  `magic` (`u64`), `flags` (`u8`: bit 0 `is_measured`, bits 1–7 must be 0),
  `column_count` (`u32`, `<= 4096`), `row_count` (`u64`),
  `layout_generation` (`u64`), `analyzed_at_ms` (`i64`, epoch ms),
  `modification_count` (`u64`), `sample_rows` (`u32`, `<= 2048`),
  `sample_chunks` (`u16`, `<= 8`; zero iff `sample_rows == 0`),
  `fd_count` (`u32`, `<= 128`). `CreateTable` writes `is_measured = false`.
- **`<table>\0C<u16_be col>` — column (`TLSTCOL8`, `0x544C5354434F4C38`)**:
  `magic` (`u64`), `type` (`ValueType` `u8`), `flags` (`u8`: bit 0
  `is_measured`, bit 1 `norms_exact_upper`, bit 2 `is_non_decreasing`, bit 3
  `has_truncated_values`, bit 4 `has_vector_stats`, bit 5 `has_hll`; bits 6–7
  must be 0), `collation` (`u8`, `0..2`, must be `0` unless `kVarChar`),
  `non_null_count` (`u64`), `null_count` (`u64`), `distinct_count` (`u64`,
  `<= non_null_count`), `base_domain_ndv` (`u64`), `histogram` (`u32` len
  `<= 128`, each `{lower: Value, upper: Value, count: u64, distinct: u64,
  repeat_count: u64}` with `repeat_count <= count`, `lower <= upper`, and
  non-decreasing `upper` under `collation`), `lowest` (`u32` len
  `<= 5`), `highest` (`u32` len `<= 5`), `mcv` (`u32` len `<= 100`, each
  `{value: Value, count: u64, truncated: u8 in {0, 1}}`), `pearson_corr`
  (`f64` in `[-1, 1]`), `degree_l2_norm` (`f64 >= 0`), `degree_linf_norm`
  (`f64 >= 0`), `avg_width_bytes` (`f64 >= 0`), optional `vector_stats`
  (`u32` total len `1..1 MiB` split into `<= 32 KiB` `Encoder` string slices),
  and optional `HllSketch` (`mode: u8`; `0` = sparse `u16 count <= 256` +
  strictly increasing `u64[count]`; `1` = dense `4096` `u8` registers each
  `<= 53`).
- **`<table>\0F` — functional dependencies (`TLSTFD08`, `0x544C535446443038`,
  present iff `fd_count > 0`)**:
  `magic` (`u64`), `fd_count` (`u32`, `<= 128`), each `{det_len: u16 (1..16),
  det_cols: u16[det_len] (strictly increasing, < column_count), dep_col: u16
  (< column_count, not in det_cols), degree: f64 in [0, 1]}`, with no duplicate
  `(det_cols, dep_col)` pairs (total `<= 64 KiB`).
- **`<table>\0S<u16_be idx>` — row sample chunk (`TLSTSMP8`,
  `0x544C5354534D5038`, `0 <= idx < sample_chunks`)**:
  `magic` (`u64`), `chunk_rows` (`u32`, `1..2048`), `mask_bytes` (`u16`,
  `== ceil(column_count / 8)`), `truncated_col_mask` (`u8[mask_bytes]`, unused
  high bits must be 0), followed by `chunk_rows * column_count`
  `Encoder`-serialized `Value` cells (preserving per-`Value` tags; each cell
  must be `NULL` or match the column's `ValueType`; cells of columns marked in
  `truncated_col_mask` are elided as `NULL` at finalization because sample
  evaluation and FD detection skip those columns, and all-truncated samples are
  omitted). Each chunk is `<= 256 KiB`
  and total sample bytes are `<= 1 MiB` across at most 8 chunks.
- **Embedded `.tlcs` directory stats (`TLCSST08`, `0x544C435353543038`)**:
  self-versioned inside `serialized_column_stats` (after decoding the meta
  directory stats codec above; `DecodeTlcsStats` returns
  `std::nullopt` on mismatch so `TableStatistics::Update` falls back to
  scanning): `magic`
  (`u64`), `flags` (`u8`: bit 0 `is_measured`, bit 1 `has_fds`, bit 2
  `has_sample`), `column_count` (`u32`), `column_count` × `TLSTCOL8`, optional
  `{fd_len: u32, TLSTFD08 bytes}`, and optional `{sample_chunks: u16 (1..8),
  sample_chunks × {chunk_len: u32, TLSTSMP8 bytes}}`.
