/**
 * Copyright 2026 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef TINYLAMB_TABLE_TLCS_FILE_HPP
#define TINYLAMB_TABLE_TLCS_FILE_HPP

#include <array>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <limits>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/file_io.hpp"
#include "common/status_or.hpp"
#include "table/lstable_bridge.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value_type.hpp"

namespace tinylamb {

struct TlcsImportSource;
class RuntimeFilterGroup;
class Table;
class Transaction;
struct IntegerPeekCompare;
struct VarcharPeekCompare;

// On-disk v3 TLCS column encoding tags (stable wire format — do not renumber).
// Default writer reachability (with PaxNative enabled, the default):
//   - Active default writer tags: kNarrowDict (1), kFor (2, all-NULL /
//     fallback), and kPaxNativeNumeric (12). VARCHAR/BYTES compression
//     prefers kTemporalText (5) or its kZstdVarChar (10) wrapper if smaller
//     than raw. Other candidates include kVarCharFrontDict (6), kZstdVarChar,
//     kPaxNativeVarChar (13), kVarCharPhraseTable (9, non-Zstd builds),
//     and raw kVarChar (4).
//   - Legacy / fallback numeric writer tags (emitted when
//     TINYLAMB_DISABLE_PAX_NATIVE_ENCODING=1,
//     TINYLAMB_DISABLE_TLCS_COMPRESSION=1, or PaxNative serialization fails):
//     kRawDouble (3), kBitPackedFor (7), kXorDouble (8), kZstdNumeric (11).
//   - kConstNull (0): legacy v3 reader-compatible tag and default ColumnMeta
//     sentinel; the writer encodes all-NULL INT64/DATE blocks as kFor with
//     for_width=0, while the v3 reader retains full kConstNull decoding.
enum class TlcsColumnEncoding : uint8_t {
  kConstNull = 0,
  kNarrowDict = 1,
  kFor = 2,
  kRawDouble = 3,
  kVarChar = 4,
  // Lean: Compression/TemporalText.lean (47-bit 6-byte UTC timestamp packing).
  kTemporalText = 5,
  // Lean: Compression/Text.lean + Wire.lean (sorted front-coded dict + packed
  // IDs).
  kVarCharFrontDict = 6,
  // Lean: Compression/IntegerFrames.lean + Wire.lean (GCD-strided bit-packed
  // FOR).
  kBitPackedFor = 7,
  // Lean: Compression/BitPatterns.lean (bit-exact Gorilla XOR-chain doubles).
  kXorDouble = 8,
  // Lean: Compression/PhraseTables.lean (FSST-style DP shortest-parse phrases).
  kVarCharPhraseTable = 9,
  // Lean: Compression/Container.lean (CRC32C-verified Zstd VARCHAR frame).
  kZstdVarChar = 10,
  // Lean: Compression/Container.lean (CRC32C-verified Zstd numeric frame).
  kZstdNumeric = 11,
  // LSTable-native 67-scheme adaptive PAX block (INT64/DATE/DOUBLE).
  kPaxNativeNumeric = 12,
  // LSTable-native 67-scheme adaptive PAX block (VARCHAR).
  kPaxNativeVarChar = 13,
  // ALP lossless floating-point compression on FastLanes 1024-value tiles
  // (Afroozeh et al., SIGMOD 2024 / FastLanes PVLDB 2025).
  kAlpDouble = 14,
  // OnPair16 dictionary string compression with 16B SIMD decode and O(1)
  // random access (arXiv 2025).
  kOnPair16 = 15,
  // FastLanes 16-lane interleaved bit-packed FOR (1024-value SIMD tiles,
  // Afroozeh & Boncz, PVLDB 2025).
  kFastLanesFor = 16,
};

enum class TlcsDictKind : uint8_t {
  kNone = 0,
  kCompleteNarrow = 1,
  kPartialFrozen = 2,
};

// Persistent columnar file reader/directory (`<db>.tlcs.<first_pid>`).
// Keeps resident metadata and independently budgeted bounded caches in memory:
// block zone maps, small (<=254 entry) dictionaries, directory groups
// (`DirCacheLimitBytes()`), point-read decoded/encoded caches
// (`PointReadCacheLimitBytes()`), varchar bounds cache, and per-column integer
// frequency histograms. Memory-mapping uses three tiers governed by
// `mmap_cap = min(EffectiveColumnarPoolMaxBytes() / 2,
// env_limit.value_or(kDefaultResidentMmapLimitBytes))` where
// `EffectiveColumnarPoolMaxBytes() = min(ColumnarPoolLimit(),
// EffectivePoolMaxBytes(kColumnar))` and `env_limit` is parsed on each `Open`
// from `TINYLAMB_TLCS_MMAP_LIMIT_BYTES`:
//   1. Eager resident (`fsize <= min(mmap_cap, kEagerResidentFileBytes)`, 64
//   MiB
//      by default; `mmap_cap` when `TINYLAMB_TLCS_MMAP_LIMIT_BYTES` is set):
//      maps the file and exposes a resident `LSTableStore`
//      (`is_persistent_tlcs = true`).
//   2. Mmap-only paged (`resident_cap < fsize <= map_only_cap`, where
//      `map_only_cap = max(mmap_cap, budget.Limit() / 2)` when no env override
//      is set): maps the file read-only (`resident_mmap_`) while keeping
//      `IsPaged() == true` and serving column reads through the paged caches.
//   3. Pure paged (`fsize > map_only_cap` or `AlwaysSpill` enabled): uses
//      projected `platform::Pread` calls with bounded LRU caches for directory
//      groups and point lookups.
class TlcsFile : public std::enable_shared_from_this<TlcsFile> {
 public:
  static constexpr uint64_t kDefaultResidentMmapLimitBytes = uint64_t{1}
                                                             << 30;  // 1 GiB
  static constexpr uint64_t kEagerResidentFileBytes = uint64_t{64}
                                                      << 20;  // 64 MiB
  static constexpr uint32_t kFormatVersion = 3;
  static constexpr uint32_t kDirGroupSize = 128;

  struct ColumnSynopsis {
    bool has_null{false};
    bool is_monotonic{false};
    bool is_unique_nonnull{false};
    bool is_identity_1_to_n{false};
    int64_t min_int{std::numeric_limits<int64_t>::max()};
    int64_t max_int{std::numeric_limits<int64_t>::min()};
  };

  struct DirGroupMeta {
    uint64_t group_offset{0};
    uint32_t block_count{0};
    uint32_t pid_crc32c{0};
    uint64_t body_size{0};
    uint32_t body_crc32c{0};
    page_id_t first_pid{0};
    page_id_t last_pid{0};
    page_id_t min_pid{0};
    page_id_t max_pid{0};
    bool pids_monotonic{false};
  };

  struct ColumnMeta {
    ValueType type{ValueType::kNull};
    bool is_unsigned{false};
    TlcsColumnEncoding encoding{TlcsColumnEncoding::kConstNull};
    uint8_t for_width{0};
    bool has_null{false};
    bool has_min_max{false};
    bool has_double_min_max{false};
    bool has_nan{false};
    bool all_single_byte_varchar{false};
    bool is_const_code{false};
    bool has_code_min_max{false};
    int64_t for_base{0};
    int64_t min_int{std::numeric_limits<int64_t>::max()};
    int64_t max_int{std::numeric_limits<int64_t>::min()};
    double min_double{std::numeric_limits<double>::infinity()};
    double max_double{-std::numeric_limits<double>::infinity()};
    uint32_t const_code{UINT32_MAX};
    uint32_t min_code{UINT32_MAX};
    uint32_t max_code{0};
    std::array<uint64_t, 4> dict_mask{};
    uint64_t nulls_offset{0};
    uint64_t nulls_size{0};
    uint64_t data_offset{0};
    uint64_t data_size{0};
    uint64_t aux_offset{0};
    uint64_t aux_size{0};
  };

  struct BlockDirEntry {
    page_id_t pid{0};
    uint32_t row_count{0};
    bool has_any_null{false};
    std::vector<ColumnMeta> columns;
  };

  struct DecodedColumnChunk {
    ValueType type{ValueType::kNull};
    bool is_unsigned{false};
    bool has_null{false};
    bool has_min_max{false};
    bool has_double_min_max{false};
    bool has_nan{false};
    uint32_t row_count{0};
    int64_t min_int{std::numeric_limits<int64_t>::max()};
    int64_t max_int{std::numeric_limits<int64_t>::min()};
    double min_double{std::numeric_limits<double>::infinity()};
    double max_double{-std::numeric_limits<double>::infinity()};
    const LSTableColumnDictionary* dict{nullptr};
    bool dict_encoded{false};
    std::vector<uint8_t> nulls;
    std::vector<int64_t> int_cells;
    std::vector<uint8_t> dict_codes;
    std::vector<uint8_t> varchar_bytes;
    std::vector<uint32_t> varchar_ends;

    [[nodiscard]] bool IsNull(size_t row) const noexcept {
      return has_null && row < nulls.size() && nulls[row] != 0;
    }

    [[nodiscard]] std::string_view VarcharAt(size_t row) const noexcept {
      if (dict_encoded && dict != nullptr) {
        if (row >= dict_codes.size()) {
          return {};
        }
        const uint8_t code = dict_codes[row];
        return code < dict->StringEntryCount() ? dict->StringEntryAt(code)
                                               : std::string_view{};
      }
      if (row >= varchar_ends.size()) {
        return {};
      }
      const uint32_t begin = (row == 0) ? 0U : varchar_ends[row - 1];
      const uint32_t end = varchar_ends[row];
      if (end < begin || end > varchar_bytes.size()) {
        return {};
      }
      return {reinterpret_cast<const char*>(varchar_bytes.data()) + begin,
              end - begin};
    }

    [[nodiscard]] size_t VarcharLength(size_t row) const noexcept {
      if (dict_encoded && dict != nullptr) {
        if (row >= dict_codes.size()) {
          return 0;
        }
        const uint8_t code = dict_codes[row];
        return code < dict->StringEntryCount()
                   ? dict->StringEntryAt(code).size()
                   : 0;
      }
      if (row >= varchar_ends.size()) {
        return 0;
      }
      const uint32_t begin = (row == 0) ? 0U : varchar_ends[row - 1];
      const uint32_t end = varchar_ends[row];
      return end >= begin ? static_cast<size_t>(end - begin) : 0;
    }
  };

  struct DecodedBlock {
    uint32_t block_index{0};
    page_id_t pid{0};
    uint32_t row_count{0};
    std::vector<slot_t> column_ids;
    std::vector<DecodedColumnChunk> columns;
    std::vector<std::shared_ptr<const DecodedColumnChunk>> cached_columns;

    [[nodiscard]] const DecodedColumnChunk& Column(size_t i) const noexcept {
      return (i < cached_columns.size() && cached_columns[i] != nullptr)
                 ? *cached_columns[i]
                 : columns[i];
    }
  };

  TlcsFile() = default;
  TlcsFile(const TlcsFile&) = delete;
  TlcsFile& operator=(const TlcsFile&) = delete;
  TlcsFile(TlcsFile&&) = delete;
  TlcsFile& operator=(TlcsFile&&) = delete;
  ~TlcsFile();

  [[nodiscard]] static StatusOr<std::shared_ptr<TlcsFile>> Open(
      const std::string& path, const Schema& schema);
  [[nodiscard]] static StatusOr<std::shared_ptr<TlcsFile>> OpenWithStoredSchema(
      const std::string& path, Schema* schema_out);
  // Returns true iff `path` exists, carries a valid TLCS header magic and
  // header CRC-32C, and its format version differs from `kFormatVersion`
  // (ADR-0011 Rule 4).
  [[nodiscard]] static bool IsVersionMismatch(const std::string& path);

  [[nodiscard]] const std::string& Path() const noexcept { return path_; }
  [[nodiscard]] uint64_t FileSize() const noexcept { return file_size_; }
  [[nodiscard]] uint64_t LayoutGeneration() const noexcept {
    return layout_generation_.load(std::memory_order_acquire);
  }
  void BindLayoutGeneration(uint64_t generation) noexcept {
    layout_generation_.store(generation, std::memory_order_release);
    std::shared_lock lk(resident_mu_);
    if (resident_store_ != nullptr) {
      resident_store_->layout_generation.store(generation,
                                               std::memory_order_release);
    }
  }
  [[nodiscard]] page_id_t FirstPageId() const noexcept { return first_pid_; }
  [[nodiscard]] uint64_t TotalRows() const noexcept { return total_rows_; }
  [[nodiscard]] uint32_t BlockCount() const noexcept { return block_count_; }

  // #1111 test pins: column-decode executions are counted so tests can
  // assert the encoded-image cache serves repeat reads, and the reclaim
  // eviction loop is reachable without driving global memory pressure.
  static void ResetDecodeCallsForTest();
  [[nodiscard]] static uint64_t DecodeCallsForTest();

  static constexpr size_t kTelemetryMaxColumns = 64;
  struct ColumnAccessCounters {
    uint64_t block_decode_calls{0};
    uint64_t block_decoded_rows{0};
    uint64_t block_decoded_bytes{0};
    uint64_t point_decode_calls{0};
    uint64_t point_decoded_rows{0};
    uint64_t point_decoded_bytes{0};
    uint64_t raw_region_reads{0};
    uint64_t raw_region_bytes{0};

    [[nodiscard]] uint64_t TotalAccesses() const noexcept {
      return block_decode_calls + point_decode_calls + raw_region_reads;
    }
  };
  struct ColumnAccessTelemetry {
    std::array<ColumnAccessCounters, kTelemetryMaxColumns> by_col{};
    // Aggregated counters for columns with index >= kTelemetryMaxColumns.
    ColumnAccessCounters overflow{};
  };
  static void SetColumnAccessTelemetryEnabled(bool enabled) noexcept;
  static void ResetColumnAccessTelemetry() noexcept;
  [[nodiscard]] static ColumnAccessTelemetry
  GetColumnAccessTelemetry() noexcept;
  [[nodiscard]] static uint64_t ComputeMapOnlyCapForTest(
      uint64_t budget_limit, uint64_t effective_col_max,
      std::optional<uint64_t> env_limit) noexcept;
  [[nodiscard]] size_t StreamCacheBytesForTest() const noexcept {
    return stream_cache_bytes_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] uint64_t CachedEncodedBlocksForTest() const;
  size_t EvictDecodedCacheForTest(size_t target_bytes) const noexcept {
    return EvictDecodedCacheForReclaim(target_bytes);
  }
  [[nodiscard]] bool HasResidentMmapForTest() const noexcept {
    std::shared_lock lk(resident_mu_);
    return resident_mmap_ != nullptr && resident_mmap_->IsValid();
  }
  [[nodiscard]] slot_t ColumnCount() const noexcept { return column_count_; }
  [[nodiscard]] bool IsPaged() const noexcept {
    std::shared_lock lk(resident_mu_);
    return resident_store_ == nullptr;
  }
  [[nodiscard]] bool IsPagedDirectory() const noexcept {
    return block_count_ > 0 &&
           (eager_dir_group_count_ == 0 ||
            eager_dir_evicted_.load(std::memory_order_acquire));
  }
  [[nodiscard]] std::shared_ptr<const LSTableStore> ResidentStore()
      const noexcept {
    std::shared_lock lk(resident_mu_);
    return resident_store_;
  }
  [[nodiscard]] std::string_view SerializedColumnStats() const noexcept {
    return serialized_column_stats_;
  }
  [[nodiscard]] bool HasColumnSynopses() const noexcept {
    return has_col_synopses_;
  }
  [[nodiscard]] const std::vector<ColumnSynopsis>& ColumnSynopses()
      const noexcept {
    return col_synopses_;
  }
  [[nodiscard]] uint32_t FormatVersion() const noexcept {
    return format_version_;
  }
  struct DirGroup;

  // Per-worker lockless read context caching the pinned read-only mmap and
  // current DirGroup across consecutive blocks (eliminates per-block
  // `resident_mu_` / `dir_cache_mu_` mutex contention across parallel workers).
  struct MmapReadContext {
    std::shared_ptr<const platform::MemoryMap> mmap_pin;
    std::shared_ptr<const DirGroup> cached_dg;
    uint32_t cached_dg_idx{std::numeric_limits<uint32_t>::max()};
    bool mmap_checked{false};
  };

  [[nodiscard]] StatusOr<uint32_t> BlockRowCount(
      uint32_t idx, MmapReadContext* read_ctx = nullptr) const;
  [[nodiscard]] bool BlockAllRowsMatchPeek(
      uint32_t block_idx,
      const std::vector<IntegerPeekCompare>& peek_compares) const noexcept;
  [[nodiscard]] const LSTableColumnDictionary& Dictionary(
      slot_t col) const noexcept {
    static const LSTableColumnDictionary empty;
    return col < dicts_.size() ? dicts_[col] : empty;
  }
  [[nodiscard]] TlcsDictKind DictionaryKind(slot_t col) const noexcept {
    return col < dict_kinds_.size() ? dict_kinds_[col] : TlcsDictKind::kNone;
  }
  // Optional exact proof over this immutable file. False means inconclusive.
  [[nodiscard]] bool VerifyDenseIntKey(slot_t col, const Schema& schema,
                                       const Transaction& txn) const;

  struct IntFrequencies {
    std::optional<int64_t> first_value;
    std::vector<uint64_t> counts;
  };
  // Exact non-NULL counts indexed by dictionary code or by value minus
  // first_value. The summary belongs to this immutable file.
  [[nodiscard]] StatusOr<std::shared_ptr<const IntFrequencies>>
  GetOrComputeIntFrequencies(slot_t col, const Schema& schema,
                             bool allow_dense_range) const;

  [[nodiscard]] uint32_t FindBlockIndex(page_id_t pid) const noexcept;

  [[nodiscard]] bool BlockMatchesZoneMaps(
      uint32_t block_idx, const std::vector<IntegerPeekCompare>* peek_compares,
      const RuntimeFilterGroup* runtime_filter,
      std::optional<slot_t> runtime_filter_column,
      const std::vector<VarcharPeekCompare>* varchar_peeks = nullptr,
      const Schema* schema = nullptr,
      std::span<const std::pair<slot_t, const RuntimeFilterGroup*>>
          extra_runtime_filters = {}) const noexcept;

  // Reads the integer/date zone-map [min_out, max_out] for `(block_idx, col)`.
  // Returns false if the block is empty, out of range, non-integer, or lacks
  // min/max statistics (or if the directory group failed to load).
  [[nodiscard]] bool BlockIntBounds(uint32_t block_idx, slot_t col,
                                    int64_t* min_out,
                                    int64_t* max_out) const noexcept;

  // Streaming decode of only `column_ids` for `block_idx` into caller-owned
  // reusable buffers (`out`, optional `io_scratch`). Safe to call concurrently
  // from multiple scan threads with distinct `out`/`io_scratch` instances.
  [[nodiscard]] Status DecodeBlockColumns(
      uint32_t block_idx, std::span<const slot_t> column_ids,
      const Schema& schema, DecodedBlock* out,
      bool materialize_dict_ints = true,
      std::vector<uint8_t>* io_scratch = nullptr,
      bool allow_zero_copy_cache = false) const;
  // When varchar_rows is nonempty, it must be strictly increasing and only
  // those row ordinals are guaranteed to be decoded: VARCHAR columns decode
  // bytes only for varchar_rows, and fixed-width / PAX-native numeric columns
  // may also point-decode only varchar_rows (leaving other slots zeroed).
  // Null bitmaps are still decoded for the full block.
  [[nodiscard]] Status DecodeBlockColumnsWithOptions(
      uint32_t block_idx, std::span<const slot_t> column_ids,
      const Schema& schema, DecodedBlock* out, bool materialize_dict_ints,
      std::vector<uint8_t>* io_scratch,
      std::span<const uint8_t> varchar_lengths_only,
      bool read_projected_streams_directly = false,
      std::span<const uint32_t> varchar_rows = {},
      bool allow_zero_copy_cache = false,
      MmapReadContext* read_ctx = nullptr) const;

  // Sparse O(|rows|) direct gather from resident mmap for fixed-width numeric
  // encodings (kFor, kRawDouble, non-varchar kNarrowDict). Returns true on
  // success (populating `out->columns[i]` with `rows.size()` dense entries),
  // or false if mmap is unavailable or any requested column requires full
  // block decode.
  // Lean proof: lean/TinylambOpt/VectorizedJoinAndPruning.lean
  //   (gather_decode_commutes)
  [[nodiscard]] bool TryGatherMmapFixedColumns(
      uint32_t block_idx, std::span<const slot_t> column_ids,
      std::span<const uint32_t> rows, const Schema& schema, DecodedBlock* out,
      std::vector<uint8_t>* io_scratch = nullptr) const;

  // Zero-copy mmap (or scratch-backed Pread for >64 MiB paged files) view over
  // a `kPaxNativeNumeric` or `kFor` column block so `PaxCompressedJit` can
  // evaluate predicates directly on compressed bytes without full column
  // decoding.
  struct MmapPaxNativeColumn {
    std::shared_ptr<const platform::MemoryMap> mmap_pin;
    std::span<const uint8_t> raw_bytes;
    std::span<const uint8_t> nulls_bytes;
    const LSTableColumnDictionary* dict{nullptr};
    uint32_t row_count{0};
    ValueType type{ValueType::kNull};
    TlcsColumnEncoding encoding{TlcsColumnEncoding::kPaxNativeNumeric};
    int64_t for_base{0};
    uint8_t for_width{0};
    uint8_t const_code{0};
    bool is_const_code{false};
    bool is_unsigned{false};
    bool has_null{false};
  };

  [[nodiscard]] bool TryGetMmapPaxNativeColumn(
      uint32_t block_idx, slot_t col_id, MmapPaxNativeColumn* out,
      std::vector<uint8_t>* data_scratch = nullptr,
      std::vector<uint8_t>* nulls_scratch = nullptr,
      MmapReadContext* read_ctx = nullptr) const;

  // Evaluates `col contains needle` directly over a compressed VARCHAR block
  // (`kVarCharFrontDict` or `kZstdVarChar` wrapping FrontDict/plain) without
  // expanding row bytes. Returns true if handled (writing exact ascending
  // matching row ordinals into `matching_rows_out` and block row count into
  // `row_count_out`), or false if the encoding is not handled by this fast
  // path (caller falls back to `DecodeBlockColumnsWithOptions`).
  [[nodiscard]] StatusOr<bool> TryMatchCompressedVarCharContains(
      uint32_t block_idx, slot_t col_id, std::string_view needle,
      uint32_t* row_count_out, std::vector<uint32_t>* matching_rows_out) const;

  [[nodiscard]] uint32_t DirGroupCount() const noexcept {
    return static_cast<uint32_t>(dir_groups_.size());
  }
  [[nodiscard]] uint32_t DirGroupSize() const noexcept {
    return dir_group_size_;
  }
  [[nodiscard]] const std::vector<LSTableColumnDictionary>& Dicts()
      const noexcept {
    return dicts_;
  }
  [[nodiscard]] const std::vector<TlcsDictKind>& DictKinds() const noexcept {
    return dict_kinds_;
  }
  struct DirGroup {
    std::vector<page_id_t> pids;
    std::vector<BlockDirEntry> blocks;
  };
  struct VarcharBlockBound {
    bool has_null{false};
    bool is_const_null{false};
    bool has_min_max{false};
    bool has_nonempty_min{false};
    bool all_canonical_utc_ts{false};
    uint8_t min_len{0};
    uint8_t max_len{0};
    uint8_t nonempty_min_len{0};
    bool min_truncated{false};
    bool max_truncated{false};
    bool nonempty_min_truncated{false};
    std::array<char, 24> min_prefix{};
    std::array<char, 24> max_prefix{};
    std::array<char, 24> nonempty_min_prefix{};
  };
  [[nodiscard]] Status CollectPageIds(std::vector<page_id_t>* out) const;
  [[nodiscard]] StatusOr<std::shared_ptr<const DirGroup>> GetDirGroup(
      uint32_t group_idx) const;
  [[nodiscard]] std::shared_ptr<const std::vector<VarcharBlockBound>>
  GetCachedVarcharBlockBounds(slot_t col_idx) const noexcept;
  [[nodiscard]] StatusOr<std::shared_ptr<const std::vector<VarcharBlockBound>>>
  GetOrComputeVarcharBlockBounds(slot_t col_idx, const Schema& schema) const;
  // Sound byte-order zone-map pruning over a single block's VarcharBlockBound
  // for binary-collated, non-interval, non-timestamp VARCHAR comparisons
  // (`=`, `!=`, `<`, `<=`, `>`, `>=`) and literal-prefix `LIKE`.
  // Returns false only when NO row in the block can satisfy `col <op>
  // constant`.
  [[nodiscard]] static bool VarcharBoundMayMatch(
      const VarcharBlockBound& bound, BinaryOperation op,
      std::string_view constant) noexcept;

  // Bounded-cache lookup helpers for stub RowPage point reads, stub full scans,
  // and lazy page hydration on UPDATE/DELETE.
  // Point-read a single row without unpacking the whole block. Only the bytes
  // for the requested row are fetched from each column segment; block row
  // counts are variable up to the format limit.
  [[nodiscard]] Status DecodeSingleRowByBlockIndex(uint32_t block_idx,
                                                   uint32_t row_idx,
                                                   const Schema& schema,
                                                   Row* out) const;
  [[nodiscard]] Status ReadRowByBlockIndex(uint32_t block_idx, uint32_t row_idx,
                                           const Schema& schema,
                                           Row* out) const;
  [[nodiscard]] Status ReadRowByPid(page_id_t pid, slot_t slot,
                                    const Schema& schema, Row* out) const;
  // #1111: resolves a stub row's encoded image from TlcsFile's cached
  // per-block images without copying the whole block's rows per call.
  // Returns kNotExists when the pid has no block or the slot is out of range.
  [[nodiscard]] StatusOr<std::shared_ptr<const std::vector<std::string>>>
  GetCachedEncodedBlockByPid(page_id_t pid, const Schema& schema) const;

  [[nodiscard]] Status ReadEncodedRowByPid(page_id_t pid, slot_t slot,
                                           const Schema& schema,
                                           std::string* out) const;
  [[nodiscard]] Status DecodeBlockEncodedRowsByPid(
      page_id_t pid, const Schema& schema, std::vector<std::string>* out) const;
  [[nodiscard]] Status ForEachBlockRow(
      const Schema& schema,
      const std::function<Status(page_id_t pid, slot_t slot, const Row& row)>&
          fn) const;
  // Single-block variant of ForEachBlockRow used by whole-block consumers
  // like tlcs compaction: fills each Row straight from the decoded block
  // instead of round-tripping through the encoded-image cache
  // (DecodeBlockEncodedRowsByPid + Row::TryDeserialize).
  [[nodiscard]] Status ForEachBlockRowByPid(
      page_id_t pid, const Schema& schema,
      const std::function<Status(slot_t slot, const Row& row)>& fn) const;

  // Attempts to build a partial projected resident LSTableStore from this file
  // when `effective_max_bytes` permits (or returns nullptr when too large).
  [[nodiscard]] std::shared_ptr<const LSTableStore> BuildProjectedResidentStore(
      const Schema& schema, const std::vector<slot_t>* projection,
      uint64_t effective_max_bytes, bool* capacity_rejected = nullptr) const;

  [[nodiscard]] size_t EstimateColumnsCacheBytes(
      const Schema& schema, const std::vector<slot_t>& columns) const;

  [[nodiscard]] std::shared_ptr<const LSTableBlockLayout> BuildBlockLayout(
      const Schema& schema, uint64_t generation,
      bool* capacity_rejected = nullptr) const;

  [[nodiscard]] std::vector<std::shared_ptr<const LSTableColumnCacheEntry>>
  BuildColumnCacheEntries(
      const Schema& schema, uint64_t generation,
      const std::vector<slot_t>& columns, uint64_t effective_max_bytes,
      std::vector<slot_t>* rejected_cols = nullptr,
      const std::vector<std::shared_ptr<const LSTableColumnCacheEntry>>*
          existing_lazy = nullptr) const;

  [[nodiscard]] std::vector<std::shared_ptr<const LSTableColumnCacheEntry>>
  BuildLazyColumnCacheEntries(const Schema& schema, uint64_t generation,
                              const std::vector<slot_t>& columns) const;

  [[nodiscard]] bool DecodeSingleColumnBlockForCache(
      uint32_t block_idx, slot_t col, const LSTableColumnCacheEntry& entry,
      std::unique_ptr<LSTableLazyDecodedBlock>* out) const;

 private:
  struct ColumnDecodePlan {
    bool zero_copy_64{false};
    bool need_int_vec{false};
    uint64_t mapped_bytes{0};
    uint64_t heap_bytes{0};
  };

  [[nodiscard]] bool LoadAllDirGroups(
      std::vector<std::shared_ptr<const DirGroup>>* groups_out) const;
  [[nodiscard]] ColumnDecodePlan PlanColumnDecode(
      slot_t col, bool using_mmap,
      const std::vector<std::shared_ptr<const DirGroup>>& groups) const;
  [[nodiscard]] static StatusOr<std::shared_ptr<TlcsFile>> OpenInternal(
      const std::string& path, const Schema* expected_schema,
      Schema* schema_out);

  struct CachedDirGroup {
    CachedDirGroup(std::shared_ptr<const DirGroup> g, size_t b,
                   std::list<uint32_t>::iterator it)
        : group(std::move(g)), bytes(b), lru_it(it), referenced(true) {}
    std::shared_ptr<const DirGroup> group;
    size_t bytes{0};
    std::list<uint32_t>::iterator lru_it;
    mutable std::atomic<bool> referenced{false};
  };

  struct InflightDirLoad {
    std::mutex mu;
    std::condition_variable cv;
    bool done{false};
    StatusOr<std::shared_ptr<const DirGroup>> result{Status::kSuccess};
  };

  struct CachedBlock {
    std::shared_ptr<const DecodedBlock> block;
    size_t bytes{0};
    std::list<uint32_t>::iterator lru_it;
  };

  // #1111: block rows in Row::Serialize wire form, built once per block from
  // the cached decoded block and reused by every later scan / stub resolve
  // instead of redoing decode -> Row -> Serialize per read.
  struct CachedEncodedBlock {
    std::shared_ptr<const std::vector<std::string>> rows;
    size_t bytes{0};
    std::list<uint32_t>::iterator lru_it;
  };

  [[nodiscard]] StatusOr<std::shared_ptr<const DirGroup>> LoadDirGroupFromFd(
      uint32_t group_idx) const;

  // Reads just a directory group's pid span (no ColumnMeta bodies) and
  // verifies its checksum. Used by the non-monotonic `FindBlockIndex` path so
  // a point lookup never parses a ~195 KB group just to find one pid.
  [[nodiscard]] Status LoadDirGroupPids(uint32_t group_idx,
                                        std::vector<page_id_t>* pids_out) const;

  // One-time, budget-guarded construction of the compact page -> block map
  // from pid spans only. Turns repeated non-monotonic lookups into O(1).
  bool TryBuildPidIndex() const noexcept;

  [[nodiscard]] StatusOr<std::shared_ptr<const DecodedBlock>>
  GetOrLoadCachedFullBlock(uint32_t block_idx, const Schema& schema) const;

  // #1111: encoded-image cache accessor; builds on a miss from
  // GetOrLoadCachedFullBlock so the column decode is also done at most once.
  [[nodiscard]] StatusOr<std::shared_ptr<const std::vector<std::string>>>
  GetOrLoadCachedEncodedRows(uint32_t block_idx, const Schema& schema) const;

  [[nodiscard]] std::shared_ptr<const platform::MemoryMap> EnsureResidentMmap()
      const;

  [[nodiscard]] std::shared_ptr<LSTableStore> BuildResidentStoreInternal(
      const Schema& schema, const std::vector<slot_t>* projection,
      uint64_t max_bytes,
      const std::shared_ptr<const platform::MemoryMap>& mmap,
      bool* capacity_rejected = nullptr) const;

  std::string path_;
  int fd_{-1};
  uint64_t file_size_{0};
  uint32_t format_version_{kFormatVersion};
  std::atomic<uint64_t> layout_generation_{0};
  page_id_t first_pid_{0};
  uint64_t total_rows_{0};
  uint32_t block_count_{0};
  uint32_t dir_group_size_{kDirGroupSize};
  slot_t column_count_{0};
  bool groups_monotonic_pids_{false};
  std::vector<ValueType> col_types_;
  std::vector<uint8_t> col_unsigned_;
  std::vector<LSTableColumnDictionary> dicts_;
  std::vector<TlcsDictKind> dict_kinds_;
  std::vector<DirGroupMeta> dir_groups_;
  // Lock-free per-group eager directory table populated once in OpenInternal
  // and optionally cleared once by EvictDecodedCacheForReclaim.
#if defined(__cpp_lib_atomic_shared_ptr) && \
    __cpp_lib_atomic_shared_ptr >= 201711L
  struct alignas(64) EagerDirSlot {
    mutable std::atomic<std::shared_ptr<const DirGroup>> group;
  };
  mutable std::unique_ptr<EagerDirSlot[]> eager_dir_groups_;
#else
  mutable std::shared_mutex eager_dir_mu_;
  mutable std::vector<std::shared_ptr<const DirGroup>> eager_dir_groups_;
#endif
  size_t eager_dir_group_count_{0};
  mutable std::atomic<bool> eager_dir_evicted_{false};
  mutable std::vector<uint32_t> flat_page_to_block_;
  mutable std::unordered_map<page_id_t, uint32_t> page_to_block_;
  mutable size_t eager_dir_reserved_bytes_{0};
  // Env-derived stream cache settings snapshotted once in OpenInternal so
  // DecodeBlockColumnsWithOptions never calls GetEnv/PhysicalMemoryBytes.
  bool stream_cache_disabled_from_env_{false};
  std::optional<uint64_t> stream_cache_env_bytes_;
  std::string serialized_column_stats_;
  uint64_t stats_file_offset_{0};
  uint64_t stats_file_size_{0};
  std::vector<ColumnSynopsis> col_synopses_;
  bool has_col_synopses_{false};

  // The four mutexes below (resident_mu_, dir_cache_mu_, cache_mu_,
  // varchar_bounds_mu_) plus cache_reclaim_bridge_->mu are independent leaf
  // locks: each critical section is separate and sequential, never nested.
  // Multiple lock sites in one function are not an ABBA hazard and need no
  // combined std::scoped_lock — see table/AGENTS.md.
  mutable std::shared_mutex resident_mu_;
  mutable std::shared_ptr<const platform::MemoryMap> resident_mmap_;
  mutable std::shared_ptr<LSTableStore> resident_store_;
  size_t meta_reserved_bytes_{0};
  bool meta_emergency_{false};

  struct CacheReclaimBridge {
    std::mutex mu;
    TlcsFile* self{nullptr};
  };
  std::shared_ptr<CacheReclaimBridge> cache_reclaim_bridge_;
  ScopedReclaimHook cache_reclaim_hook_;
  size_t EvictDecodedCacheForReclaim(size_t target_bytes) const noexcept;

  mutable std::shared_mutex dir_cache_mu_;
  mutable std::list<uint32_t> dir_cache_lru_;
  mutable std::unordered_map<uint32_t, CachedDirGroup> dir_cache_map_;
  mutable size_t dir_cache_bytes_{0};
  mutable std::mutex dir_inflight_mu_;
  mutable std::unordered_map<uint32_t, std::shared_ptr<InflightDirLoad>>
      dir_inflight_;

  mutable std::mutex cache_mu_;
  mutable std::list<uint32_t> cache_lru_;
  mutable std::unordered_map<uint32_t, CachedBlock> cache_map_;
  mutable size_t cache_bytes_{0};
  // Encoded-image LRU (#1111); guarded by the same cache_mu_ so the reclaim
  // hook and destructor release both caches under one lock.
  mutable std::list<uint32_t> encoded_cache_lru_;
  mutable std::unordered_map<uint32_t, CachedEncodedBlock> encoded_cache_map_;
  mutable size_t encoded_cache_bytes_{0};
  mutable std::unordered_map<slot_t, std::shared_ptr<const IntFrequencies>>
      int_frequencies_;
  mutable std::unordered_set<slot_t> verified_dense_keys_;

  mutable std::mutex varchar_bounds_mu_;
  mutable std::unordered_map<
      slot_t, std::shared_ptr<const std::vector<VarcharBlockBound>>>
      varchar_bounds_cache_;
  mutable size_t varchar_bounds_bytes_{0};

  // 2-hit admission-filtered sharded decoded-column-block cache for warm
  // streaming scans: 1st decode of `(block_idx, cid)` only flips a bit in
  // `seen_once` (0 bytes cached on cold single-query runs); 2nd+ decode admits
  // the decoded chunk into the bounded `kColumnar`-charged shard cache so
  // repeated warm scans avoid re-decompressing hot blocks while ZoneMap-pruned
  // blocks are never decoded or cached.
  static constexpr size_t kStreamCacheShards = 64;
  struct StreamCacheEntry {
    std::shared_ptr<const DecodedColumnChunk> chunk;
    size_t bytes{0};
    std::list<uint64_t>::iterator lru_it;
  };
  struct alignas(64) StreamCacheShard {
    mutable std::mutex mu;
    mutable std::array<uint64_t, 64> seen_once{};
    mutable uint32_t seen_once_inserts{0};
    mutable std::list<uint64_t> lru;
    mutable std::unordered_map<uint64_t, StreamCacheEntry> map;
    mutable size_t bytes{0};
  };
  mutable std::array<StreamCacheShard, kStreamCacheShards> stream_cache_shards_;
  alignas(64) mutable std::atomic<size_t> stream_cache_bytes_{0};

 public:
  [[nodiscard]] static size_t StreamBlockCacheLimitBytes() noexcept;

 private:
  [[nodiscard]] size_t EffectiveStreamBlockCacheLimitBytes() const noexcept;
  void SubStreamCacheBytes(size_t delta) const noexcept;
  [[nodiscard]] static size_t EstimateDecodedChunkBytes(
      const DecodedColumnChunk& chunk) noexcept;
};

// Staged streaming `.tlcs` write state returned by `WriteTlcsTempFile` so the
// caller can swap `PageManager` to the columnar stub chain and obtain exact
// stub `page_id_t`s before finalizing header/directory and atomically renaming.
struct PendingTlcsCommit {
  int fd{-1};
  std::string temp_path;
  Schema schema;
  uint64_t layout_generation{0};
  page_id_t first_pid{0};
  uint64_t total_rows{0};
  uint32_t block_count{0};
  lsn_t max_chain_lsn{0};
  uint64_t directory_offset{0};
  std::vector<page_id_t> old_pids;
  std::vector<uint32_t> block_row_counts;
  std::vector<TlcsFile::DirGroupMeta> dir_groups;
  std::vector<LSTableColumnDictionary> dicts;
  std::vector<TlcsDictKind> dict_kinds;
  std::string serialized_column_stats;
  std::vector<TlcsFile::ColumnSynopsis> col_synopses;

  PendingTlcsCommit() = default;
  PendingTlcsCommit(const PendingTlcsCommit&) = delete;
  PendingTlcsCommit& operator=(const PendingTlcsCommit&) = delete;
  PendingTlcsCommit(PendingTlcsCommit&& other) noexcept;
  PendingTlcsCommit& operator=(PendingTlcsCommit&& other) noexcept;
  ~PendingTlcsCommit();

  void Abort() noexcept;

  // Publish-failure escape hatch: once the page chain points at columnar
  // stubs, the finalized temp file is the only row-image copy, so a rename
  // or reopen failure must leave it on disk for recovery instead of
  // deleting it through Abort(). Clearing temp_path keeps the file while
  // making the destructor's Abort() a no-op for it.
  void KeepTempFileOnDisk() noexcept { temp_path.clear(); }
};

[[nodiscard]] StatusOr<PendingTlcsCommit> WriteTlcsTempFile(
    Transaction& txn, const Table& table, const TlcsFile* existing_tlcs,
    const std::string& temp_path,
    const std::function<StatusOr<bool>(Row&)>& import_next = {},
    const TlcsImportSource* chunks = nullptr);

[[nodiscard]] Status FinalizeTlcsTempFile(
    PendingTlcsCommit& pending, const std::vector<page_id_t>& stub_pids,
    uint64_t final_layout_generation);

[[nodiscard]] Status RenameFinalizedTlcsTemp(PendingTlcsCommit& pending,
                                             const std::string& final_path);

[[nodiscard]] Status FinalizeTlcsFile(PendingTlcsCommit& pending,
                                      const std::vector<page_id_t>& stub_pids,
                                      uint64_t final_layout_generation,
                                      const std::string& final_path);

// Convenience helper for tests/callers: streams `table` into `final_path`
// without touching `PageManager`, borrowing a unique prefix of `old_pids` as
// synthetic block ids. Because blocks pack up to `kMaxColumnarRows` across
// chain pages (and pages are not stub-replaced), block ids are unique keys
// only, not a 1:1 page-to-block content mapping.
[[nodiscard]] Status WriteTableToTlcsReadOnly(Transaction& txn,
                                              const Table& table,
                                              const TlcsFile* existing_tlcs,
                                              const std::string& final_path);

// Parses TINYLAMB_TLCS_ZSTD_LEVEL ("1".."19"); returns the default (3) for
// null, empty, signed, whitespace-padded, non-numeric, or out-of-range strings.
[[nodiscard]] int ParseTlcsZstdLevel(const char* env) noexcept;

}  // namespace tinylamb

#endif  // TINYLAMB_TABLE_TLCS_FILE_HPP
