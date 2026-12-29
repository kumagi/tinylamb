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
| Header | In order: `magic` (8 bytes, `TLSMCKP1`), `version` (u32, 8), `replay_start_lsn` (u64), `max_committed_txn_id` (u64), `has_blocks_flag` (u32), `target_blocks_gen` (u64), `has_lsm_flag` (u32), `target_lsm_gen` (u64) | Snapshot identity, WAL replay anchor, transaction-ID high-water mark, and presence/generation of the blocks and LSM sidecar files (v5 appended the out-of-line blob store directory string before the trailing CRC32C; v6 bumped for native `TIMESTAMP`/`DATETIME`/`TIME`/`INTERVAL` `ValueType`s and retired the `DecodeLegacyTable` catalog fallback; v7 appended the persistent per-table layout-epoch and committed-mutation table after the blob store directory; v8 adds `committed_deleted_mutations` (`u64`) to each `TableLayoutMeta` entry per ADR-0011; `<db>.blob.<segment_id>` stores 16 KiB-target chunk frames with native-endian magic `0x46424C54` / `"TLBF"` v1, native-endian header fields, and per-frame CRC32C) |
| Pages | `max_pid`, `free_range_count` followed by coalesced `[lo, hi]` free ID ranges, then `[chunk_count > 0 ... 0]` streaming page batches encoding `kDiskBackedSlotTag` (referencing `<dbname>.blocks` for gen 0 or `<dbname>.blocks.<gen>` for `gen > 0` via `{disk_offset (u64), disk_length (u32)}`), `kColumnarStubSlotTag`, or inline row-page state | Committed state of all live and evicted `RowPage` blocks bounded by chunk batching without holding a full-DB snapshot vector in RAM |
| Trees | `num_trees` followed by per-tree `(tree_id, storage_mode)` switching between one compacted `<dbname>.lsm` (gen 0) / `<dbname>.lsm.<gen>` (`gen > 0`) disk run (`kLsmTreeStorageDisk = 1`: `entry_count`, `blk_count`, `LsmRunBlockMeta[]`) and inline entries (`kLsmTreeStorageInline = 0`: `nentries`, `(lsn, key, val)[]`) | Compacted committed state of all LSM-Tree indexes and catalog trees (incremental checkpointing tracks per-tree dirty state since the previous checkpoint and skips re-merging unmodified disk runs) |
| Blob directory | Length-prefixed `ool_dir` (`u32` byte length + bytes) | Out-of-line blob store directory (`OutOfLineStore::SerializeDirectory`) |
| Table layout metadata (v8) | `layout_meta_count` (`u32`), followed by `layout_meta_count` entries of `(first_pid: u64, layout_epoch: u64, committed_mutations: u64, committed_deleted_mutations: u64, last_lsn: u64)` in strictly ascending `first_pid` order | Persistent per-table `TableIncarnation::LayoutGeneration()` epoch and committed total/delete DML mutation counts (eliminating per-startup re-seeding so `TLSTMT10` / TLCS / clustered-order / `LpBound` proofs and delete-only OOR exclusion survive reopen and crash recovery). `last_lsn` uses `UINT64_MAX` (`LogRecord::kUnknownRecordLsn`) when no WAL record has been applied (since offset `0` is a valid LSN); during WAL replay, `kTableLayoutMeta` records with `lsn <= last_lsn` are skipped idempotently. Readers reject `first_pid == 0`, `first_pid == UINT64_MAX`, unsorted/duplicate `first_pid`, `layout_epoch == 0`, `committed_deleted_mutations > committed_mutations`, out-of-bounds counts, and trailing bytes with `Status::kCorrupt`. |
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

## TLCS v5 columnar table file format (`table/tlcs_file.{hpp,cpp}`)

`<db>.db.tlcs.<first_pid>` uses magic `TLCS0001` and `kFormatVersion = 5`. The
trailing `0001` in the magic is a historical label; the authoritative format
version is the `version` field in the header. `TlcsFile::Open` accepts v5 and
rejects all other versions, including v1–v4 and v6+, per ADR 0011 (a
version-mismatched `.tlcs` file is never deleted when the table's page chain
contains `RowPage::IsColumnarStub()` pages or cannot be scanned completely; it
fails closed with `Status::kCorrupt` unless a matching v5 `.bak.*` restores
it):

- **Fixed 72-byte Header (offset `0`)**: magic (`8B`), `version = 5`,
  `flags = 0`, `layout_generation`, `first_pid`, `total_rows`, `block_count`,
  `column_count`, `meta_dir_offset`, `meta_dir_length`, `meta_dir_crc32c`,
  and `hdr_crc32c` (layout unchanged from v4 so `TlcsFile::IsVersionMismatch`
  cleanly distinguishes v1–v4 headers from corrupted headers).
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
  TLCS v5 with no new `PaxChunk::Scheme` or encoding tag (dictionaries are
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
  `[block_count * uint64_t stub_pids]` (patched during `FinalizeTlcsTempFile`)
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
  raw `TLCSST09` bytes; `codec = 1` stores a `tlcs_compression` Zstd frame
  `[u8 inner_tag = 0x53][u8 inner_subtag = 0x09][u32 orig_len][u32 crc32c]
  [zstd]` whose decompressed payload is `TLCSST09`; writers use `codec = 0`
  when compression is disabled or Zstd does not shrink the blob, and drop the
  section (`stored_len = 0`) when the raw blob exceeds 64 MiB; `TlcsFile::Open`
  rejects unknown codecs, `orig_len > 64 MiB` before allocating, content-size or
  CRC32C mismatches, wrong inner tags/subtags (including legacy `0x08`), empty
  Zstd payloads, and any non-empty payload whose leading 8-byte big-endian
  magic is not `TLCSST09` (including `codec = 0` `TLCSST08`) with
  `Status::kCorrupt`, without unlinking the `.tlcs` file), allowing
  large tables to open with `O(N / 128)` directory index
  metadata in RAM and fault `DirGroup` slices through a bounded LRU cache.
- **`PaxNativeBlock` wire v2 & `kBitPackedFor` (7) FastLanes LE layout**:
  `kPaxNativeNumeric` (12) and `kPaxNativeVarChar` (13) carry
  `kPaxNativeWireVersion = 2` (8-byte header `ver:u8=2, type:u8, sub_count:u16,
  total_rows:u32` + 13-byte per-subregion header `scheme:u8, param:u32,
  row_count:u32, byte_len:u32`; `ver != 2` fails closed;
  `kPaxSchemeCount == 11`, ordinals `0..10` unchanged). In v2:
  - `kForBp` (3): `param = bw` (`1 <= bw <= 64`), exact length
    `8 + ceil(n * bw / 8)` bytes: `LE64 base` (reconstructed modulo `2^64` as
    `base_u + delta`) followed by `n / 1024` FastLanes 1024-value LE tiles
    (`128 * bw` bytes each, row-major `local_idx = step * Lanes + lane`, no
    intra-tile permutation: `bw in [1, 32]` uses 32 lanes × 32 steps of LE
    `uint32_t`, `bw in [33, 64]` uses 16 lanes × 64 steps of LE `uint64_t`;
    `bw in {32, 64}` is byte-identical to sequential LE `u32`/`u64`) and
    `n % 1024` sequential LSB-first LE tail rows (unused trailing bits zeroed).
  - `kBitWeave` (6, including `kAlp` inner mantissas): `LE64 base` + `u8 w`
    (`1 <= w <= 64`; `0` and `> 64` rejected) + `ceil(n * w / 8)` sequential
    LSB-first LE bits.
  - Numeric `kPlain` (0): `n * 8` bytes of `LE64` (varchar `kPlain` remains
    `BE32 len + bytes`).
  - `kDict` (4) / `kOpDict` (9, numeric and varchar, including `kAlp` inner
    `kDict`): `BE16 ncodes` + `ceil(n * cw / 8)` sequential LSB-first LE codes
    (`cw = bit_width(ncodes - 1)`, 0 bytes when `ncodes == 1`) + `ncodes * LE64`
    numeric entries (varchar entries remain `BE32 len + bytes`).
  - `kConst`, `kRle`, `kDeltaFp`, `kFsst`, `kChimp128`, and `kAlp` outer
    headers/exceptions are unchanged.
  - `kBitPackedFor` (7): `[u8 bw][LE64 stride]` with `bw in [1, 63]` (legacy
    `0x80` flag bit and `TINYLAMB_DISABLE_FASTLANES` are retired; `enc[0] == 0`
    or `>= 64` is rejected), always followed by `n / 1024` FastLanes 1024-value
    LE tiles and `n % 1024` sequential LSB-first LE tail rows.
- **Column Synopsis Trailer (in the compact meta directory)**:
  for each column, `has_null`, `is_monotonic`, `is_unique_nonnull`,
  `is_identity_1_to_n` (one byte each, 0/1) followed by `min_int` and `max_int`
  (`int64_t` each). Every v5 file carries this trailer.
- **Optional Tagged Aux-Section Table (end of the compact meta directory,
  covered by `meta_dir_crc32c`)**: immediately after `col_synopses`,
  `aux_section_count: u16` (LE, `0 <= count <= kMaxAuxSections = 64`; 2 bytes
  when empty; current writers emit `0`) followed by `aux_section_count`
  32-byte LE records `(tag: u32, flags: u32, offset: u64, length: u64,
  crc32c: u32, reserved: u32)`. `TlcsFile::Open` rejects (`Status::kCorrupt`):
  `tag == 0`, non-strictly-ascending/duplicate tags, any set flag bit other
  than `kAuxFlagRequired = 1U`, `reserved != 0`, unknown tags with
  `kAuxFlagRequired` set (unknown optional tags are validated structurally and
  ignored), `length == 0` with `offset != 0 || crc32c != 0`, `length > 0` with
  `offset < min_aux_offset` (where
  `min_aux_offset = max(72, max_gm(gm.group_offset + gm.block_count * 8 +
  gm.body_size))`) or `[offset, offset + length)` outside `[0, meta_dir_offset)`,
  overlapping non-empty payload ranges, and any trailing bytes after the table.
  Tag `0x50524348` (`"PRCH"`, `TlcsFile::kAuxTagParachute`) is reserved for
  out-of-line Parachute metadata (`flags = 0`, optional); payload `crc32c` is
  standard `Crc32C` verified on lazy payload read.
  The `"PRCH"` payload format (`PCH1` magic, v2, LE, `table/parachute.{hpp,cpp}`)
  is a 16-byte header `(magic: u32 = 0x31484350, version: u32 = 2,
  block_count: u32, entry_count: u32 <= 32)` followed by `entry_count` entries,
  each consisting of a 56-byte header `(child_fk_col: u16, parent_pk_col: u16,
  parent_attr_col: u16, encoding: u8 [0=kExactU8, 1=kOrderBinU8],
  is_unsigned: u8 [0/1], parent_first_pid: u64, parent_layout_generation: u64,
  global_min: i64, global_max: i64, global_flags: u8, has_row_codes: u8 [0/1],
  fk_is_unsigned: u8 [0/1], pad: u8[5] = 0, total_rows: u64)`, per-block arrays
  `(block_min: i64[B], block_max: i64[B], block_flags: u8[B],
  block_bloom64: u64[B])`, and optional `row_codes: u8[total_rows]` (when
  `has_row_codes == 1`; `0..253` exact/order-preserving bins, `254 = NULL`,
  `255 = UNKNOWN` pass-through, including NULL child FKs). Summary flag bit 4
  (`kParachuteHasNullFk = 1 << 4`) records NULL child FKs separately from
  `kParachuteHasUnknown` (`1 << 2`, missing parent / invalid input), allowing
  non-null-safe `INNER`/`SEMI` block pruning and `kParachuteBloomValid` to
  proceed when only NULL child FKs are present. Total payload is capped at
  `64 MiB`; any v1 payload, reserved flag bit, non-zero pad, inconsistent range,
  or `kParachuteBloomValid` paired with `kParachuteHasUnknown` fails closed with
  `StatusCode::kCorrupt` (ADR-0011).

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

## Catalog Statistics Format (v9: `TLSTMT10` / `TLSTCOL9` / `TLSTFD09` / `TLSTSMP9` / `TLSTEXT9` / `TLCSST09`)

Table and column statistics persisted in the `statistics_` catalog LSM index
and embedded inside `.tlcs` directories follow ADR-0011 (no backward
compatibility; legacy `TLSTMET9` meta header, stats v8 `TLSTMET8`/`TLSTCOL8`/
`TLSTFD08`/`TLSTSMP8`/`TLCSST08`, `TLSTMET7`, monolithic `TLSTATS` v7, and
`kTlcsStatsNormsMagic` are retired; column/FD/sample/ext/TLCS subkey tags stay
v9).
All scalars use `common/encoder.hpp` / `common/decoder.hpp` (big-endian
fixed-width integers, IEEE-754 `f64`, tagged `Value`, and `Blob32` split into
`<= 32 KiB` string slices). Every record carries its own 8-byte ASCII
big-endian `uint64_t` magic tag, enforces bounded lengths and finite/in-range
scalars, and must end at exact EOF (wrong magic, truncation, trailing bytes,
unknown flag bits, non-finite floats, or missing/unexpected subkeys fail closed
with `Status::kCorrupt`). `SublimeSketch` is transient during collection and is
never persisted. `TlcsFile` is v5 (see above), `<db>.db` checkpoint is v8, and
WAL is v12.

Every persisted 64-bit hash in Stats v9 (`ValueFrequency::full_hash`,
`kMultiColStats` `tuple_hash`, `BigramDfStats` CMS row hashes, and
`kCs2CorrelatedSample` `hash_algo = 1`) uses the frozen, endian-independent
`StatsHash64V9(bytes, seed)` (explicit little-endian byte loads +
`SplitMix64Finalizer`, decoupled from `std::hash` and `Fnv1a64`) and
`StatsHashValueV9(value, collation, seed)` (tagging `(ValueType, is_unsigned,
is_json, collation)`, folding `-0.0 -> +0.0` and all `NaN` to canonical qNaN
`0x7ff8000000000000`, normalizing `Numeric128` trailing zeros, and folding
`und:ci` `kVarChar` via `FoldCaseForCollation`).

On `Database::Create` reopen, only the `<table>` `TLSTMT10` record is read and
validated (`ReadStatisticsMeta`) to populate freshness tracking, failing closed
with `Status::kCorrupt` on legacy/corrupt metadata (skipping only
`kNotExists`); `<table>\0*` subkeys are decoded lazily on the first
`GetStatistics` call.

Catalog entries for `<table>` use disjoint 1-byte-tagged subkeys under
`<table>\0` (never colliding with `<table>_x` since `'\0' < '_'`):

- **`<table>` — metadata (`TLSTMT10`, `0x544C53544D543130`, `<= 256 KiB`;
  encode returns `kTooBigData` if exceeded)**:
  `magic` (`u64`), `flags` (`u16`: bit 0 `is_measured`, bit 1 `is_sampled`,
  bit 2 `has_physical`, bit 3 `has_index_stats`; bits 4–15 must be 0),
  `column_count` (`u32`, `<= 4096`), `row_count` (`u64`),
  `layout_generation` (`u64`, must be `0` when `is_sampled`),
  `analyzed_at_ms` (`i64`, epoch ms), `modification_count` (`u64`),
  `deleted_modification_count` (`u64`, must be `<= modification_count`),
  `sample_rate` (`f64`: `0.0` when `!is_measured`, `1.0` when
  `is_measured && !is_sampled`, `(0.0, 1.0]` when `is_measured && is_sampled`),
  `sample_rows` (`u32`, `<= 4096`; default 2048), `sample_chunks` (`u16`,
  `<= 8`; zero iff `sample_rows == 0`), `fd_count` (`u32`, `<= 512`),
  `ext_count` (`u16`, `<= 64`). Optional `PhysicalTableStats` (56 B, iff
  `has_physical`): `{heap_page_count, stub_page_count, cold_page_count
  (<= heap_page_count), heap_bytes, tlcs_compressed_bytes,
  tlcs_uncompressed_bytes, tlcs_block_count}` (each `u64`). Optional
  `IndexStats[]` (iff `has_index_stats`): `index_count` (`u16`, `1..256`),
  sorted strictly by `index_name` (no duplicates), each `{index_name: string
  (1..256 B), kind: u8 (0=LSM, 1=bigram search, 2=HNSW), idx_flags: u8 (bit 0
  is_unique, bit 1 has_prefix_ndv [must be 0 when kind != 0], bit 2
  has_clustering_stats [must be 0 when kind != 0]; bits 3–7 = 0),
  root_pid: u64 (0 iff kind == 2; != 0 && != UINT64_MAX for kind in {0, 1}),
  entry_count: u64 (inclusive of tombstones), live_entries: u64
  (<= entry_count), tombstone_count: u64 (<= entry_count), run_count: u32,
  level_count: u16, size_bytes: u64, prefix_len: u16 (0..32; 0 iff
  !has_prefix_ndv), prefix_ndv: u64[prefix_len] (non-decreasing, each
  <= row_count), [iff has_clustering_stats: leaf_pages: u64,
  clustering_factor: f64 in [0.0, 1.0]]}`. `CreateTable` writes `flags = 0`,
  `sample_rate = 0.0`, `ext_count = 0`.
- **`<table>\0C<u16_be col>` — column (`TLSTCOL9`, `0x544C5354434F4C39`,
  `<= 2 MiB`)**:
  `magic` (`u64`), `type` (`ValueType` `u8`), `flags` (`u16`: bit 0
  `is_measured`, bit 1 `norms_exact_upper`, bit 2 `linf_exact_upper`, bit 3
  `is_non_decreasing`, bit 4 `has_truncated_values`, bit 5 `is_unsigned`
  [`kInt64` only], bit 6 `is_json` [`kVarChar` only; observed from
  `Value::IsJson()`], bit 7 `is_bool` [`kInt64 && !is_unsigned` only], bit 8
  `has_exact_minmax` [must be 0 when `non_null_count == 0 || non_null_count ==
  nan_count`], bit 9 `has_vector_stats`, bit 10 `has_hll`, bit 11
  `has_bigram_df` [`kVarChar` only], bit 12 `has_composite_stats`
  [`kArray`/`kStruct`/`is_json` only]; bits 13–15 must be 0), `collation`
  (`u8`, `0..2`, must be `0` unless `kVarChar && !is_json`), `non_null_count`
  (`u64`, `nn + nulls <= UINT64_MAX`), `null_count` (`u64`), `nan_count`
  (`u64`, `0` unless `kDouble`, `<= non_null_count`), `distinct_count` (`u64`,
  `<= non_null_count`), `base_domain_ndv` (`u64`), `compressed_bytes` (`u64`),
  `synopsis_flags` (`u8`: bit 0 `has_synopsis`, bit 1 `is_unique_nonnull`,
  bit 2 `is_identity_1_to_n`, bit 3 `is_monotonic`; bits 4–7 must be 0;
  bit 0 == 0 forces bits 1–3 == 0; must be 0 when `is_sampled` or
  `layout_generation == 0`). Every `Value` in `min/max`, `histogram`, `lowest`,
  `highest`, and `mcv` must be non-null, non-`NaN` (`NaN` lives solely in
  `nan_count`), match `type`, satisfy `v.IsUnsigned() == is_unsigned` for
  `kInt64`, and `(!is_json || v.IsJson())` for `kVarChar`. Followed by:
  1. Optional separated `min/max` (iff `has_exact_minmax`): `minmax_flags`
     (`u8`: bit 0 `min_exact`, bit 1 `max_exact`, bit 2 `min_truncated`, bit 3
     `max_truncated`; bits 4–7 = 0; `exact && truncated` rejected; `*_exact`
     must be 0 when `is_sampled`), `min_value` (`Value`), `max_value` (`Value`,
     `min <= max` under `collation`).
  2. Gap-aware `histogram` (`u32` len `<= 256`, default 128, disjoint from MCVs
     and `NaN`): each `{lower: Value, upper: Value, count: u64 (>= 1),
     distinct: u64 (1..count), lower_repeat: u64 (<= count), upper_repeat: u64
     (<= count), bucket_flags: u8 (bit 0 lower_inclusive, bit 1
     upper_inclusive, bit 2 lower_truncated, bit 3 upper_truncated; bits 4–7 =
     0)}`. When `lower == upper && !lower_truncated && !upper_truncated`,
     requires `distinct == 1 && lower_repeat == count && upper_repeat ==
     count`; when `distinct == 1`, requires `lower == upper && lower_repeat ==
     count && upper_repeat == count`; otherwise `lower_repeat <= count -
     upper_repeat`. Requires `lower <= upper` and `hist[i-1].upper <=
     hist[i].lower` (strictly `<` when neither endpoint is truncated and
     `hist[i]` is `lower_inclusive`).
  3. `lowest` (`u32` len `<= 5`), `highest` (`u32` len `<= 5`), and `mcv`
     (`u32` len `<= 200`, default 100): each `ValueFrequencyV9` is `{value:
     Value (up to 256 B for kVarChar/kBytes, UTF-8-safe), count: u64 (>= 1),
     vf_flags: u8 (bit 0 truncated, bit 1 has_full_hash [requires truncated &&
     kVarChar/kBytes]; bits 2–7 = 0), [full_len: u32 (> value.size()),
     full_hash: u64]}`.
  4. Scalars: `pearson_corr` (`f64` in `[-1, 1]`), `avg_width_bytes` (`f64 >=
     0`), `degree_l1_norm`, `degree_l2_norm`, `degree_l4_norm`,
     `degree_linf_norm`, `degree_l2_est` (all finite `f64 >= 0`; when
     `norms_exact_upper`, requires `linf_exact_upper`, `l1 >= double(nn)`,
     `linf <= l4 <= l2 <= l1` and `l2_est <= l2` within `1e-9` relative
     tolerance; `NaN` counts as one canonical group and `-0.0` folds to
     `+0.0`).
  5. Optional `vector_stats` (`Blob32`, `1..1 MiB`).
  6. Optional `HllSketch` (`mode: u8`; `0` = sparse `u16 <= 256` + strictly
     increasing `u64[]`; `1` = dense `4096` `u8` registers `<= 53`).
  7. Optional `BigramDfStats` (iff `has_bigram_df`): `doc_count` (`u64 <= nn`),
     `distinct_grams` (`u32`), `total_gram_docs` (`u64`), `top_count` (`u16
     <= 512`), `top_count × {gram_len: u8 (1..8), gram_bytes: u8[gram_len],
     df: u64 (1..doc_count)}` (sorted strictly by `gram_bytes`), `cms_rows`
     (`u8`: `0` or `4`), `cms_width_log2` (`u8`: `0` if `cms_rows == 0`, else
     `8..11`), and `cms_counters` (`u16[cms_rows * (1 << cms_width_log2)]`,
     residual-only excluding `top`, `u128`-clamped
     `min(65535, ceil(sum_df * 65535 / max(1, doc_count)))`).
  8. Optional `CompositeColumnStats` (iff `has_composite_stats`): `comp_kind`
     (`u8`: `1`=`ARRAY`, `2`=`STRUCT`, `3`=`JSON`, matching `type`/`is_json`).
     `ARRAY`: `{empty_count: u64 (<= nn), min_len: u32, max_len: u32 (>=
     min_len), avg_len: f64 (>= 0), elem_null_frac: f64 in [0, 1], elem_ndv:
     u64, elem_mcv_len: u16 (<= 32), elem_mcv: ValueFrequencyV9[] (scalar,
     non-null, non-NaN)}`. `STRUCT`: `{field_count: u16 (1..64; empty STRUCT<>
     omits has_composite_stats), field_count × {field_idx: u16 (strictly
     increasing), null_count: u64 (<= nn), ndv: u64 (<= nn - null_count)}}`.
     `JSON`: `{type_counts: u64[6] (null/bool/number/string/array/object,
     overflow-checked sum <= nn), key_count: u16 (<= 64), key_count × {key:
     string (0..128 B, strictly sorted), present_cnt: u64 (1..type_counts[5]),
     ndv: u64 (<= present_cnt)}}`.
- **`<table>\0F` — functional dependencies (`TLSTFD09`, `0x544C535446443039`,
  present iff `fd_count > 0`, `<= 128 KiB`)**:
  `magic` (`u64`), `fd_count` (`u32`, `1..512`), each `{fd_flags: u8 (bit 0
  exact_full_scan [must be 0 when is_sampled]; bits 1–7 = 0), det_len: u16
  (1..16), det_cols: u16[det_len] (strictly increasing, < column_count),
  dep_col: u16 (< column_count, not in det_cols), degree: f64 in [0, 1],
  support_rows: u32 (>= 1)}`, with no duplicate `(det_cols, dep_col)` pairs.
  Stores auto-detected FDs only; user-declared `CREATE STATISTICS
  (dependencies)` FDs live solely in `TLSTEXT9` `kMultiColStats`.
- **`<table>\0S<u16_be idx>` — row sample chunk (`TLSTSMP9`,
  `0x544C5354534D5039`, `0 <= idx < sample_chunks`, `<= 256 KiB`/chunk,
  `<= 2 MiB` total across `<= 8` chunks)**:
  `magic` (`u64`), `chunk_flags` (`u8`, must be 0), `chunk_rows` (`u32`,
  `1..4096`), `mask_bytes` (`u16`, `== ceil(column_count / 8)`),
  `elided_col_mask` (`u8[mask_bytes]`, unused high bits 0), `row_trunc_bytes`
  (`u32`: `0` or `(u64(chunk_rows) * column_count + 7) / 8`), optional
  `cell_trunc_mask` (`u8[row_trunc_bytes]`, non-sticky per-cell truncation bit
  at `u64(r) * column_count + c`, unused high bits 0), followed by
  `chunk_rows * column_count` `Value` cells. Elided columns must have `NULL`
  cells with `cell_trunc_mask` bit 0; non-null cells must match the column's
  `ValueType`, `IsUnsigned()`, and `(!is_json || cell.IsJson())`.
- **`<table>\0E<u16_be idx>` — extended stats & `CS2` slots (`TLSTEXT9`,
  `0x544C535445585439`, `0 <= idx < ext_count`, `<= 256 KiB`/entry, `<= 4 MiB`
  total across `<= 64` entries)**:
  `magic` (`u64`), `ext_kind` (`u8`: `1`=`kMultiColStats`,
  `2`=`kCs2CorrelatedSample`, `3`=`kConditionalLpNorms`), `ext_flags` (`u8`:
  bit 0 `user_declared`, bit 1 `is_sampled`; bits 2–7 = 0), `stat_name`
  (`string`, `0..256 B`), `col_count` (`u16`, `1..16`; `>= 2` for kind 1),
  `cols` (`u16[col_count]`, strictly increasing, `< column_count`), followed by
  the kind-specific payload (`kMultiColStats`: `kinds_mask` `{ndv, mcv, deps}`
  with `trunc_col_mask` + `tuple_hash` on truncated MCV tuples;
  `kCs2CorrelatedSample`: `hash_seed`, `hash_algo = 1`, `cs2_flags`, `key_cols`
  `1..4`, `threshold_u64`, `source_nn_rows`, `proj_cols` `1..64`, `sample_rows`
  `0..4096`, optional `elided_proj_mask`/`cell_trunc_mask`, and weighted rows;
  `kConditionalLpNorms`: `cond_col` [`< column_count` or `0xFFFF` for
  unconditional multi-column `col_count >= 2`], `bucket_count` `1..64` [`1` iff
  `0xFFFF`], and `{cond_kind 0..4, bucket_flags, exact_flags, [val_lo],
  [val_hi], l1, l2, l4, linf}`;
  `kExpressionStats` (`kind = 4`): `item_count` `1..16`, each `{expr_sql
  (1..2048 B), canonical_key (1..4096 B), col_stats_blob (ReadBlob32/WriteBlob32
  TLSTCOL9 bytes)}` storing full histogram/MCV/HLL/null-fraction/min-max
  statistics for deterministic scalar expressions keyed by slot-addressed
  canonical expression keys).
- **Embedded `.tlcs` directory stats (`TLCSST09`, `0x544C435353543039`,
  `<= 64 MiB`)**:
  `magic` (`u64`), `flags` (`u8`: bit 0 `is_measured`, bit 1 `has_fds`, bit 2
  `has_sample`, bit 3 `has_ext`; bits 4–7 = 0), `column_count` (`u32`,
  `<= 4096`), `column_count × {col_len: u32 (1..2 MiB), TLSTCOL9 bytes}`,
  optional `{fd_len: u32 (1..128 KiB), TLSTFD09 bytes}`, optional
  `{sample_chunks: u16 (1..8), sample_chunks × {chunk_len: u32 (1..256 KiB),
  TLSTSMP9 bytes}}`, optional `{ext_count: u16 (1..64), ext_count × {ext_len:
  u32 (1..256 KiB), TLSTEXT9 bytes}}`, and trailing `crc32c` (`u32`, standard
  `Crc32C` over all preceding bytes). `EncodeTlcsStats` rejects sampled bundles
  with `Status::kInvalidArgument`; `DecodeTlcsStatsV9` rejects embedded
  `TLSTEXT9` entries with `ext_flags.is_sampled`, CRC32C mismatches, or
  trailing bytes with `Status::kCorrupt`.
- **Extended statistics definitions (`functions_` key
  `__tinylamb_extstat__:<lower_stat_name>`, `TLESDEF2`,
  `0x544C455344454632`)**:
  `magic` (`u64`), `stat_name` (`string`, `1..256 B`), `table_canonical`
  (`string`), `kinds_mask` (`u8`: bit 0 `ndistinct`, bit 1 `mcv`, bit 2
  `dependencies`; `!= 0`, bits 3–7 = 0), `col_count` (`u16`: `2..16` for
  multi-column statistics or `0` for expression statistics),
  `col_names` (`string[col_count]`), `expr_count` (`u16`: `0` for multi-column
  statistics or `1..16` for expression statistics; exactly one of `col_count`
  or `expr_count` is non-zero), followed by `expr_count` entries of
  `{expr_sql (1..2048 B), canonical_key (1..4096 B), ref_col_count (u16,
  1..16), ref_cols (string[ref_col_count])}`. Legacy `TLESDEF1`
  (`0x544C455344454631`) is retired and rejected fail-closed with `kCorrupt`
  (ADR-0011). Stored in `functions_` separately from `statistics_` so `ANALYZE`
  preserves definitions; guarded by `IsReservedFunctionsCatalogKey`. Session
  `TEMP` table definitions stay strictly in memory and are never persisted.
- **Table-level foreign keys (`functions_` key
  `__tinylamb_fk__:<lower_child_table>`, `TLFKDEF1`, `0x544C464B44454631`)**:
  `magic` (`u64`), `count` (`u16`, `1..64`), per entry: `name` (`string`),
  `col_count` (`u16`, `1..16`), `child_columns` (`string[col_count]`),
  `parent_table` (`string`, canonical lowercase), `parent_columns`
  (`string[col_count]`), `enforced` (`u8`: `0`=`NOT ENFORCED`, `1`=`ENFORCED`),
  `on_delete` (`u8`, reserved `0`; non-zero rejected with `kCorrupt`),
  `on_update` (`u8`, reserved `0`; non-zero rejected with `kCorrupt`). Guarded
  by `IsReservedFunctionsCatalogKey`; `TEMP` table FKs stay strictly in memory.
  `Table` exposes only `EnforcedForeignKeys()` (`Proven`-safe) and
  `AllForeignKeysForEstimation()` (`Estimate`-only, including `NOT ENFORCED`).
  Legacy column-level `Constraint::kForeign` is retired (ADR-0011):
  `CreateTable` rejects it with `kInvalidArgument`, and catalog `Table`
  deserialization fails closed with `kCorrupt` if any column carries it.
- **Table-level enforced `CHECK` constraints (`functions_` key
  `__tinylamb_chk__:<lower_table>`, `TLCHKDF1`, `0x544C43484B444631`)**:
  `magic` (`u64`), `count` (`u16`, `1..64`), per entry: `name` (`string`,
  `<= 256` bytes), `expr_sql` (`string`, `1..8192` bytes), `expr_blob`
  (`string`, `1..65536` bytes), `flags` (`u8`, reserved `0`; non-zero rejected
  with `kCorrupt`). `expr_blob` encodes a deterministic, immutable,
  subquery-free AST (`TLCHKAST`, `0x544C43484B415354`, version `u8 = 1`, depth
  `<= 32`, nodes `<= 1024`) with column references stored as physical `slot_t`
  so `ALTER TABLE RENAME COLUMN` preserves validity without rewriting blobs.
  Guarded by `IsReservedFunctionsCatalogKey`; `TEMP` table constraints stay
  strictly in memory. `NOT ENFORCED` `CHECK` constraints are validated at DDL
  time as declarative-only and are not persisted or exposed. `Table` exposes
  only `EnforcedCheckConstraints()` (`Proven`-safe).
- **Materialized view freshness metadata (`functions_` key
  `__matview_meta\x1e<lower_mv_name>`, `TLMVMD01`, `0x544C4D564D443031`)**:
  `magic` (`u64`), `version` (`u8 = 1`), `flags` (`u8 = 0`; non-zero rejected
  with `kCorrupt`), `self_first_pid` (`u64 != 0`), `self_data_epoch` (`u64`),
  `base_count` (`u16`, `0..64`), followed by `base_count` strictly sorted
  unique entries `(table_name: lowercase string, first_pid: u64 != 0,
  data_epoch: u64)`. Guarded by `IsReservedFunctionsCatalogKey`.
- **Per-table monotonic MV data epoch (`functions_` key
  `__tinylamb_depoch__:<first_pid>`, `TLDEPO01`, `0x544C4445504F3031`)**:
  `magic` (`u64`), `epoch` (`u64 >= 1`; absent reads as `0`). Keyed by
  immutable `page_id_t first_pid` (decimal string) so `ALTER TABLE RENAME`
  cannot lose or reset epoch history. Bumped transactionally inside DML on
  tables watched by at least one materialized view (`IsMvWatchedTable`), so
  uncommitted same-txn DML, committed cross-txn DML, and WAL-replay/crash
  recovery all invalidate stale MVs without resetting on `ANALYZE`. Guarded by
  `IsReservedFunctionsCatalogKey`.
- **Shared CE feedback sidecar (`<db>.cefb`, `TLCEFB01`, v2)**:
  Atomic temp-and-rename sidecar (unique `.tmp.<pid>.<seq>`, `fsync(fd)`,
  `rename`, parent-directory `fsync`, serialized by
  `Database::shared_ce_feedback_io_mu_`) written on `Database::WriteCheckpoint`,
  `MarkTableStatsPublished`, and clean `~Database()` (skipped on
  `EmulateCrash()`) when dirty, and loaded on `Database::Create`. Max size
  `16 MiB`; deleted automatically when empty or in `Database::TryDeleteAll` /
  `database_files::RemoveCreatedDatabaseFiles`.
  Layout (`Encoder`/`Decoder`): 8-byte ASCII magic `"TLCEFB01"`, `version`
  (`u32 = 2`), `meta_count` (`u32`, `<= 4096`) × `(table: string <= 512 B,
  first_pid: u64, layout_epoch: u64, analyzed_at_ms: i64)`, `exact_count`
  (`u32`, `<= 4096`) ×
  `(plan_signature: u64, layout_generation: u64, observed_rows: f64 >= 0,
  estimated_rows: f64 >= 0, sample_count: u64 >= 1, tables: string[<= 64])`,
  `template_count` (`u32`, `<= 4096`) × `(plan_signature: u64,
  layout_generation: u64, log_ratio_ema: f64, sample_count: u64 >= 1, tables:
  string[<= 64])`, followed by a trailing `u32` CRC32C over the preceding
  bytes. `LoadSharedCeFeedback()` fails closed with `Status::kCorrupt` on
  magic/version/CRC/size/bounds/non-finite/trailing-byte mismatches (ADR-0011);
  `Database::Create()` treats corrupt/unreadable sidecars as non-fatal
  (unlinking the sidecar and opening with an empty advisory cache). Table
  names are matched case-insensitively (`ReadTableCatalogEntry`); exact entries
  require matching `first_pid`, committed `layout_epoch`, and `analyzed_at_ms`,
  while template entries require matching `first_pid` and `analyzed_at_ms` with
  pending committed mutations below `max(64, analyzed_rows / 10)` and not
  all-deleted (re-seeding in-memory `shared_ce_dml_deltas_` on load). Stale
  entries are dropped cleanly.
