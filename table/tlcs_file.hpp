/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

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
#include "common/value_type.hpp"
#include "table/lstable_bridge.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"

namespace tinylamb {

struct TlcsImportSource;
class ParachuteCollector;
struct ParachuteIndex;
class RuntimeFilterGroup;
class Table;
class Transaction;
struct IntegerPeekCompare;
struct VarcharPeekCompare;

// On-disk v3 TLCS column encoding tags (stable wire format; do not renumber).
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
  kPaxNativeNumeric = 12,
  kPaxNativeVarChar = 13,
};

enum class TlcsDictKind : uint8_t {
  kNone = 0,
  kCompleteNarrow = 1,
  kPartialFrozen = 2,
};

// On-disk codec of the embedded TLCSST09 stats section in the meta directory.
enum class TlcsStatsCodec : uint8_t {
  kRaw = 0,
  kZstd = 1,  // tlcs_compression Zstd frame (inner tag 'S', subtag 0x09).
};

// Persistent columnar file reader/directory (`<db>.tlcs.<first_pid>`).
// Keeps metadata + bounded caches in memory with three mmap tiers (eager
// resident <=eager_cap [kEagerResidentFileBytes floor, scaled with kColumnar
// headroom up to kDefaultResidentMmapLimitBytes], read-only mmap-only paged
// <=map_only_cap [up to kDefaultMapOnlyMmapLimitBytes on 64-bit unless
// overridden by TINYLAMB_TLCS_MMAP_LIMIT_BYTES], or Pread paged).
class TlcsFile : public std::enable_shared_from_this<TlcsFile> {
 public:
  static constexpr uint64_t kDefaultResidentMmapLimitBytes = uint64_t{1}
                                                             << 30;  // 1 GiB
  static constexpr uint64_t kDefaultMapOnlyMmapLimitBytes = uint64_t{16}
                                                            << 40;  // 16 TiB
  static constexpr uint64_t kEagerResidentFileBytes = uint64_t{64}
                                                      << 20;  // 64 MiB
  static constexpr uint32_t kFormatVersion = 5;
  static constexpr uint32_t kDirGroupSize = 128;
  // v5 optional tagged aux-section table (appended after col_synopses in
  // meta_dir; payloads live out-of-line between the last DirGroup and
  // meta_dir_offset).
  static constexpr uint16_t kMaxAuxSections = 64;
  static constexpr uint32_t kAuxFlagRequired = 1U;
  static constexpr uint32_t kAuxTagParachute = 0x50524348U;            // "PRCH"
  static constexpr uint64_t kMaxAuxSectionBytes = uint64_t{64} << 20;  // 64 MiB

  struct AuxSectionMeta {
    uint32_t tag{0};
    uint32_t flags{0};
    uint64_t offset{0};
    uint64_t length{0};
    uint32_t crc32c{0};
  };
  // Decompressed TLCSST09 cap: writers drop larger stats (readers fall back to
  // scanning) and readers reject larger payloads with kCorrupt before
  // allocating (decompression-bomb guard).
  static constexpr uint32_t kMaxSerializedStatsBytes = uint32_t{64} << 20;
  static constexpr uint8_t kStatsZstdInnerTag = 0x53;
  static constexpr uint8_t kStatsZstdInnerSubtag = 0x09;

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
    LSTableDecimalKind decimal_kind{LSTableDecimalKind::kNone};
    uint8_t decimal_scale{Column::kUnspecifiedNumericScale};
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
    LSTableDecimalKind decimal_kind{LSTableDecimalKind::kNone};
    uint8_t decimal_scale{Column::kUnspecifiedNumericScale};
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
    std::vector<TimestampValue> timestamp_cells;
    std::vector<LSTableDecimal128> decimal128_cells;
    std::vector<uint8_t> dict_codes;
    std::vector<uint8_t> varchar_bytes;
    std::vector<uint32_t> varchar_ends;

    [[nodiscard]] bool IsNull(size_t row) const noexcept {
      return has_null && row < nulls.size() && nulls[row] != 0;
    }

    // NOLINTNEXTLINE(readability-convert-member-functions-to-static)
    [[nodiscard]] bool HasRawIntCells() const noexcept { return true; }

    [[nodiscard]] int64_t IntAt(size_t row) const noexcept {
      return int_cells[row];
    }

    [[nodiscard]] TimestampValue TimestampAt(size_t row) const noexcept {
      return row < timestamp_cells.size() ? timestamp_cells[row]
                                          : TimestampValue{};
    }

    [[nodiscard]] LSTableDecimal128 Decimal128At(size_t row) const noexcept {
      return row < decimal128_cells.size() ? decimal128_cells[row]
                                           : LSTableDecimal128{};
    }

    [[nodiscard]] Numeric128 NumericAt(size_t row) const noexcept {
      if (decimal_kind == LSTableDecimalKind::kDec64) {
        return LSTableDecimal64ToNumeric(IntAt(row), decimal_scale);
      }
      if (decimal_kind == LSTableDecimalKind::kDec128) {
        return Decimal128At(row).ToNumeric(decimal_scale);
      }
      return Numeric128{};
    }

    void MaterializeIntSlice(size_t r0, size_t count,
                             int64_t* __restrict dst) const noexcept {
      if (count > 0) {
        std::memcpy(dst, int_cells.data() + r0, count * sizeof(int64_t));
      }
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
  static void SetColumnAccessTelemetryEnabledForTest(bool enabled) noexcept;
  static void ResetColumnAccessTelemetryForTest() noexcept;
  [[nodiscard]] static ColumnAccessTelemetry
  GetColumnAccessTelemetryForTest() noexcept;
  [[nodiscard]] static uint64_t ComputeMapOnlyCapForTest(
      uint64_t budget_limit, uint64_t effective_col_max,
      std::optional<uint64_t> env_limit) noexcept;
  [[nodiscard]] static uint64_t ComputeEagerResidentCapForTest(
      uint64_t effective_col_max, uint64_t col_used,
      std::optional<uint64_t> env_limit) noexcept;
  [[nodiscard]] size_t StreamCacheBytesForTest() const noexcept {
    return stream_cache_bytes_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] size_t RawExtentCacheBytesForTest() const noexcept {
    return raw_extent_bytes_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] static Status PreadWithRetryForTest(
      size_t len, uint64_t off,
      const std::function<int64_t(void*, size_t, uint64_t, int*)>& pread_fn,
      std::vector<uint8_t>* out);
  [[nodiscard]] uint64_t CachedEncodedBlocksForTest() const;
  size_t EvictDecodedCacheForTest(size_t target_bytes) const noexcept {
    return EvictDecodedCacheForReclaim(target_bytes);
  }
  // Holds the reclaim bridge latch the way a peer thread mid-eviction does, so
  // this file's kColumnar reclaim hook skips it.
  [[nodiscard]] std::unique_lock<std::mutex> HoldReclaimBridgeForTest() const {
    return std::unique_lock<std::mutex>(cache_reclaim_bridge_->mu);
  }
  void SetBeforeDirGroupLoadHookForTest(
      std::function<void(uint32_t)> hook) const;
  [[nodiscard]] bool HasResidentMmapForTest() const noexcept {
    std::shared_lock lk(resident_mu_);
    return resident_mmap_ != nullptr && resident_mmap_->IsValid();
  }
  [[nodiscard]] slot_t ColumnCount() const noexcept { return column_count_; }
  [[nodiscard]] bool IsPaged() const noexcept {
    std::shared_lock lk(resident_mu_);
    return resident_store_ == nullptr;
  }
  [[nodiscard]] bool IsPagedDirectoryForTest() const noexcept {
    return block_count_ > 0 &&
           (eager_dir_group_count_ == 0 ||
            eager_dir_evicted_.load(std::memory_order_acquire));
  }
  [[nodiscard]] std::shared_ptr<const LSTableStore> ResidentStore()
      const noexcept {
    std::shared_lock lk(resident_mu_);
    if (resident_store_ != nullptr) {
      TouchCacheRecency();
    }
    return resident_store_;
  }
  [[nodiscard]] bool HasSerializedColumnStats() const noexcept {
    return has_serialized_column_stats_;
  }
  [[nodiscard]] std::string_view SerializedColumnStats() const noexcept;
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
    // Tracks sequential block advancement on unmapped scans to ramp shared
    // 1-4 MiB raw-extent read-ahead without penalizing point/random reads.
    uint32_t readahead_last_block{std::numeric_limits<uint32_t>::max()};
    uint8_t readahead_seq_hits{0};
  };

  [[nodiscard]] StatusOr<uint32_t> BlockRowCount(
      uint32_t idx, MmapReadContext* read_ctx = nullptr) const;
  [[nodiscard]] bool BlockAllRowsMatchPeek(
      uint32_t block_idx, const std::vector<IntegerPeekCompare>& peek_compares,
      MmapReadContext* read_ctx = nullptr) const;
  [[nodiscard]] const LSTableColumnDictionary& Dictionary(
      slot_t col) const noexcept {
    static const LSTableColumnDictionary empty;
    return col < dicts_.size() ? dicts_[col] : empty;
  }
  [[nodiscard]] TlcsDictKind DictionaryKind(slot_t col) const noexcept {
    return col < dict_kinds_.size() ? dict_kinds_[col] : TlcsDictKind::kNone;
  }

  [[nodiscard]] uint32_t FindBlockIndex(page_id_t pid) const;

  [[nodiscard]] bool BlockMatchesZoneMaps(
      uint32_t block_idx, const std::vector<IntegerPeekCompare>* peek_compares,
      const RuntimeFilterGroup* runtime_filter,
      std::optional<slot_t> runtime_filter_column,
      const std::vector<VarcharPeekCompare>* varchar_peeks = nullptr,
      const Schema* schema = nullptr,
      std::span<const std::pair<slot_t, const RuntimeFilterGroup*>>
          extra_runtime_filters = {}) const;

  // C6: RAII lifetime pin keeping the owning TlcsFile, DirGroup, mmap, and
  // DecodedColumnChunk alive until borrowed StringSlice/dict pointers have been
  // consumed or copied into owned storage before spill/release.
  class BufferPin {
   public:
    BufferPin() = default;

    [[nodiscard]] bool IsPinned() const noexcept {
      return file_ != nullptr && chunk_ != nullptr;
    }
    [[nodiscard]] const DecodedColumnChunk* Chunk() const noexcept {
      return chunk_.get();
    }

   private:
    friend class TlcsFile;
    std::shared_ptr<const TlcsFile> file_;
    std::shared_ptr<const platform::MemoryMap> mmap_;
    std::shared_ptr<const DirGroup> dir_group_;
    std::shared_ptr<const DecodedColumnChunk> chunk_;
  };

  [[nodiscard]] StatusOr<BufferPin> PinBlockColumn(
      uint32_t block_idx, slot_t col, const Schema& schema,
      MmapReadContext* read_ctx = nullptr) const;
  // Pins `cols` of one block into `out` (same length, same order) with a
  // single decode, so on an unmapped file the cache-miss columns share
  // coalesced reads. On error `out` holds no pins.
  [[nodiscard]] Status PinBlockColumns(
      uint32_t block_idx, std::span<const slot_t> cols, const Schema& schema,
      std::span<BufferPin> out, MmapReadContext* read_ctx = nullptr) const;

  // Borrowed zero-copy FOR+BitPacking slice inside a `PinnedForBpBlock`.
  // Logical value is `base + unpack(first_row + i) * stride` (mod 2^64).
  struct ForBpSliceView {
    const uint8_t* data{nullptr};
    uint32_t packed_bytes{0};
    uint32_t first_row{0};
    uint32_t available_rows{0};
    int64_t base{0};
    uint64_t stride{1};
    uint8_t bit_width{0};
    bool msb_first{false};
    bool fastlanes{false};
    bool tail_padded_64{false};
  };

  // RAII pin exposing raw `kPaxNativeNumeric` (kForBp/kBitWeave),
  // `kBitPackedFor`, or `kFor` (width 0/1/2/4) block bytes without decoding to
  // flat `int64_t`. Keeps the owning `TlcsFile`, `DirGroup`, `MemoryMap`, and
  // any `kColumnar`-charged paged/null buffers alive.
  class PinnedForBpBlock {
   public:
    PinnedForBpBlock() = default;

    [[nodiscard]] bool IsPinned() const noexcept { return file_ != nullptr; }
    [[nodiscard]] uint32_t RowCount() const noexcept { return row_count_; }
    [[nodiscard]] ValueType Type() const noexcept { return type_; }
    [[nodiscard]] bool HasNulls() const noexcept { return has_null_; }
    [[nodiscard]] const uint8_t* Nulls() const noexcept {
      return nulls_.empty() ? nullptr : nulls_.data();
    }
    [[nodiscard]] bool HasMinMax() const noexcept { return has_min_max_; }
    [[nodiscard]] int64_t MinInt() const noexcept { return min_int_; }
    [[nodiscard]] int64_t MaxInt() const noexcept { return max_int_; }
    [[nodiscard]] std::optional<ForBpSliceView> SliceAt(
        uint32_t row) const noexcept;

   private:
    friend class TlcsFile;
    std::shared_ptr<const TlcsFile> file_;
    std::shared_ptr<const platform::MemoryMap> mmap_;
    std::shared_ptr<const DirGroup> dir_group_;
    std::shared_ptr<const void> owned_bytes_;
    std::shared_ptr<const void> owned_nulls_;
    std::span<const uint8_t> raw_;
    std::span<const uint8_t> nulls_;
    PaxPackedIndex pax_index_;
    uint32_t row_count_{0};
    ValueType type_{ValueType::kNull};
    TlcsColumnEncoding encoding_{TlcsColumnEncoding::kConstNull};
    uint8_t for_width_{0};
    uint8_t bp_bit_width_{0};
    bool has_null_{false};
    bool has_min_max_{false};
    bool tail_padded_64_{false};
    int64_t for_base_{0};
    int64_t min_int_{0};
    int64_t max_int_{0};
    uint64_t bp_stride_{1};
    uint32_t bp_full_tiles_{0};
  };

  [[nodiscard]] StatusOr<std::optional<PinnedForBpBlock>> TryPinBlockForBp(
      uint32_t block_idx, slot_t col, const Schema& schema,
      MmapReadContext* read_ctx = nullptr) const;

  // C5: AllVisible block column summary (authorizes integer-sum substitution
  // only for constant non-null signed INT64 blocks; never for DOUBLE / XOR /
  // ALP or unsigned blocks). Returns std::nullopt when !all_visible ||
  // !pred_holds_all.
  struct BlockColumnSummary {
    uint64_t row_count{0};
    TlcsColumnEncoding encoding{TlcsColumnEncoding::kConstNull};
    TlcsDictKind dict_kind{TlcsDictKind::kNone};
    bool has_null{false};
    bool all_null{false};
    bool has_int_min_max{false};
    int64_t int_min{0};
    int64_t int_max{0};
    bool has_dbl_min_max{false};
    bool has_nan{false};
    double dbl_min{0.0};
    double dbl_max{0.0};
    bool allow_int_sum{false};
  };

  [[nodiscard]] std::optional<BlockColumnSummary> SummarizeBlockAllVisible(
      uint32_t block_idx, slot_t col, bool all_visible, bool pred_holds_all,
      MmapReadContext* read_ctx = nullptr) const;

  // Reads the integer/date zone-map [min_out, max_out] for `(block_idx, col)`.
  // Returns false if the block is empty, out of range, non-integer, or lacks
  // min/max statistics (or if the directory group failed to load).
  [[nodiscard]] bool BlockIntBounds(uint32_t block_idx, slot_t col,
                                    int64_t* min_out, int64_t* max_out,
                                    MmapReadContext* read_ctx = nullptr) const;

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
      bool allow_zero_copy_cache = true,
      MmapReadContext* read_ctx = nullptr) const;

  [[nodiscard]] uint32_t DirGroupCount() const noexcept {
    return static_cast<uint32_t>(dir_groups_.size());
  }
  [[nodiscard]] uint32_t DirGroupSize() const noexcept {
    return dir_group_size_;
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
  [[nodiscard]] static bool VarcharBoundMayMatch(
      const VarcharBlockBound& bound, BinaryOperation op,
      std::string_view constant) noexcept;

  [[nodiscard]] Status DecodeSingleRowByBlockIndex(uint32_t block_idx,
                                                   uint32_t row_idx,
                                                   const Schema& schema,
                                                   Row* out) const;
  [[nodiscard]] Status ReadRowByBlockIndex(uint32_t block_idx, uint32_t row_idx,
                                           const Schema& schema,
                                           Row* out) const;
  [[nodiscard]] Status ReadRowByPid(page_id_t pid, slot_t slot,
                                    const Schema& schema, Row* out) const;
  // Resolves a stub row's encoded image via cached per-block images; returns
  // kNotExists when pid/slot is out of range.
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
  [[nodiscard]] Status ForEachBlockRowByPid(
      page_id_t pid, const Schema& schema,
      const std::function<Status(slot_t slot, const Row& row)>& fn) const;

  [[nodiscard]] bool HasAuxSection(uint32_t tag) const noexcept;
  [[nodiscard]] std::optional<uint64_t> AuxSectionSize(
      uint32_t tag) const noexcept;
  // Reads an optional v5 aux section payload (pinned fd/mmap, verifies CRC-32C,
  // enforces kMaxAuxSectionBytes). Returns nullopt if absent.
  [[nodiscard]] StatusOr<std::optional<std::vector<uint8_t>>> ReadAuxSection(
      uint32_t tag) const;
  // Decodes and caches the optional PRCH aux section under `kColumnar`,
  // charging before read/decode, dropping the raw buffer on decode, and
  // evicting idle entries in EvictDecodedCacheForReclaim. Returns nullptr when
  // absent or empty.
  [[nodiscard]] StatusOr<std::shared_ptr<const ParachuteIndex>>
  GetOrDecodeParachute() const;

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
    StatusOr<std::shared_ptr<const DirGroup>> result{Status::kRuntimeError};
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
  std::vector<LSTableDecimalSpec> col_decimal_specs_;
  std::vector<LSTableColumnDictionary> dicts_;
  std::vector<TlcsDictKind> dict_kinds_;
  std::vector<DirGroupMeta> dir_groups_;
  std::vector<AuxSectionMeta> aux_sections_;
  // Lock-free per-group eager directory table populated once in OpenInternal
  // and optionally cleared once by EvictDecodedCacheForReclaim.
#if defined(__cpp_lib_atomic_shared_ptr) && \
    __cpp_lib_atomic_shared_ptr >= 201711L
  struct alignas(64) EagerDirSlot {
    mutable std::atomic<std::shared_ptr<const DirGroup>> group;
  };
  // NOLINTNEXTLINE(modernize-avoid-c-arrays)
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
  [[nodiscard]] std::shared_ptr<const std::string> LoadedColumnStats()
      const noexcept {
    return column_stats_loaded_.load(std::memory_order_acquire)
               ? serialized_column_stats_
               : nullptr;
  }
  bool has_serialized_column_stats_{false};
  mutable std::atomic<bool> column_stats_loaded_{false};
  mutable std::mutex column_stats_mu_;
  mutable std::shared_ptr<const std::string> compressed_column_stats_;
  mutable std::shared_ptr<const std::string> serialized_column_stats_;
  std::vector<ColumnSynopsis> col_synopses_;
  bool has_col_synopses_{false};

  // The mutexes below (resident_mu_, dir_cache_mu_, cache_mu_,
  // varchar_bounds_mu_, raw_extent_mu_) plus cache_reclaim_bridge_->mu are
  // independent leaf locks: each critical section is separate and sequential,
  // never nested. Multiple lock sites in one function are not an ABBA hazard
  // and need no combined std::scoped_lock — see table/AGENTS.md.
  mutable std::shared_mutex resident_mu_;
  mutable std::shared_ptr<const platform::MemoryMap> resident_mmap_;
  // Set when tracked-budget reclaim dropped resident_mmap_; ResolveMmap
  // re-maps it for a scan read context once pressure clears.
  mutable std::atomic<bool> mmap_remap_pending_{false};
  mutable std::shared_ptr<LSTableStore> resident_store_;
  mutable size_t resident_store_bytes_{0};
  size_t meta_reserved_bytes_{0};
  bool meta_emergency_{false};

  struct CacheReclaimBridge {
    std::mutex mu;
    TlcsFile* self{nullptr};
  };
  std::shared_ptr<CacheReclaimBridge> cache_reclaim_bridge_;
  mutable ReclaimRecency cache_recency_{
      std::make_shared<std::atomic<uint64_t>>(0)};
  // Tracked kColumnar bytes currently reclaimable by
  // EvictDecodedCacheForReclaim (excludes meta_reserved_bytes_ and untracked
  // resident_mmap_).
  mutable std::shared_ptr<std::atomic<size_t>> reclaimable_bytes_hint_{
      std::make_shared<std::atomic<size_t>>(0)};
  ScopedReclaimHook cache_reclaim_hook_;
  void AddReclaimableBytes(size_t bytes) const noexcept {
    if (bytes > 0) {
      reclaimable_bytes_hint_->fetch_add(bytes, std::memory_order_relaxed);
    }
  }
  void SubReclaimableBytes(size_t bytes) const noexcept;
  void TouchCacheRecency() const noexcept;
  size_t EvictDecodedCacheForReclaim(size_t target_bytes) const noexcept;

  mutable std::shared_mutex dir_cache_mu_;
  mutable std::list<uint32_t> dir_cache_lru_;
  mutable std::unordered_map<uint32_t, CachedDirGroup> dir_cache_map_;
  mutable size_t dir_cache_bytes_{0};
  mutable std::mutex dir_inflight_mu_;
  mutable std::unordered_map<uint32_t, std::shared_ptr<InflightDirLoad>>
      dir_inflight_;
  mutable std::atomic<bool> has_before_dir_group_load_hook_for_test_{false};
  mutable std::function<void(uint32_t)> before_dir_group_load_hook_for_test_;

  mutable std::mutex cache_mu_;
  mutable std::list<uint32_t> cache_lru_;
  mutable std::unordered_map<uint32_t, CachedBlock> cache_map_;
  mutable size_t cache_bytes_{0};
  // Encoded-image LRU (#1111); guarded by the same cache_mu_ so the reclaim
  // hook and destructor release both caches under one lock.
  mutable std::list<uint32_t> encoded_cache_lru_;
  mutable std::unordered_map<uint32_t, CachedEncodedBlock> encoded_cache_map_;
  mutable size_t encoded_cache_bytes_{0};

  mutable std::mutex varchar_bounds_mu_;
  mutable std::unordered_map<
      slot_t, std::shared_ptr<const std::vector<VarcharBlockBound>>>
      varchar_bounds_cache_;
  mutable size_t varchar_bounds_bytes_{0};

  mutable std::mutex parachute_mu_;
  mutable std::condition_variable parachute_cv_;
  mutable bool parachute_loading_{false};
  mutable std::shared_ptr<const ParachuteIndex> cached_parachute_;
  mutable size_t cached_parachute_bytes_{0};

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

  // Bounded, reclaimable raw-extent cache shared across workers for unmapped
  // sequential scans (coalesces tiny per-block preads into 1-4 MiB reads).
  struct RawExtentEntry {
    std::shared_ptr<const void> owner;
    const uint8_t* data{nullptr};
    uint64_t off{0};
    uint32_t len{0};
    uint64_t last_use{0};
  };
  mutable std::mutex raw_extent_mu_;
  mutable std::vector<RawExtentEntry> raw_extents_;
  mutable std::atomic<size_t> raw_extent_bytes_{0};
  mutable uint64_t raw_extent_tick_{0};

 public:
  [[nodiscard]] static size_t StreamBlockCacheLimitBytesForTest() noexcept;

 private:
  [[nodiscard]] std::shared_ptr<const platform::MemoryMap>
  SnapshotResidentMmap() const noexcept;
  [[nodiscard]] const platform::MemoryMap* ResolveMmap(
      MmapReadContext* read_ctx,
      std::shared_ptr<const platform::MemoryMap>* owned_pin) const noexcept;
  [[nodiscard]] size_t EffectiveStreamBlockCacheLimitBytes() const noexcept;
  [[nodiscard]] static size_t EstimateDecodedChunkBytes(
      const DecodedColumnChunk& chunk) noexcept;
  struct Helper;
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
  // On-disk TLCSST09 payload: raw bytes for kRaw, a Zstd frame for kZstd.
  TlcsStatsCodec stats_codec{TlcsStatsCodec::kRaw};
  std::string serialized_column_stats;
  std::vector<TlcsFile::ColumnSynopsis> col_synopses;

  PendingTlcsCommit() = default;
  PendingTlcsCommit(const PendingTlcsCommit&) = delete;
  PendingTlcsCommit& operator=(const PendingTlcsCommit&) = delete;
  PendingTlcsCommit(PendingTlcsCommit&& other) noexcept;
  PendingTlcsCommit& operator=(PendingTlcsCommit&& other) noexcept;
  ~PendingTlcsCommit();

  void Abort() noexcept;
};

struct TlcsAuxSectionInput {
  uint32_t tag{0};
  std::vector<uint8_t> payload;
};

[[nodiscard]] StatusOr<PendingTlcsCommit> WriteTlcsTempFile(
    Transaction& txn, const Table& table, const TlcsFile* existing_tlcs,
    const std::string& temp_path,
    const std::function<StatusOr<bool>(Row&)>& import_next = {},
    const TlcsImportSource* chunks = nullptr,
    ParachuteCollector* parachute = nullptr);

[[nodiscard]] Status FinalizeTlcsTempFile(
    PendingTlcsCommit& pending, const std::vector<page_id_t>& stub_pids,
    uint64_t final_layout_generation,
    std::span<const TlcsAuxSectionInput> aux_sections = {});

[[nodiscard]] Status RenameFinalizedTlcsTemp(PendingTlcsCommit& pending,
                                             const std::string& final_path);

// Parses TINYLAMB_TLCS_ZSTD_LEVEL ("1".."19"); returns the default (3) for
// null, empty, signed, whitespace-padded, non-numeric, or out-of-range strings.
[[nodiscard]] int ParseTlcsZstdLevel(const char* env) noexcept;

}  // namespace tinylamb

#endif  // TINYLAMB_TABLE_TLCS_FILE_HPP
