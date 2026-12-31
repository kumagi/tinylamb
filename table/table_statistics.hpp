/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_TABLE_STATISTICS_HPP
#define TINYLAMB_TABLE_STATISTICS_HPP

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <iosfwd>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "expression/expression.hpp"
#include "table/stats/extended_stats.hpp"
#include "table/stats/hll_sketch.hpp"
#include "table/stats/lp_bound.hpp"
#include "table/vector_statistics.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
struct Row;
class Table;
class Transaction;
class Encoder;
class Decoder;
class QueryMemoryGrant;
class TableStatistics;
struct TlcsStatsBundle;

inline constexpr size_t kHistogramBucketCount = 128;
inline constexpr size_t kMaxHistogramBucketCount = 256;
inline constexpr size_t kBoundaryValueCount = 5;
inline constexpr size_t kMostCommonValueCount = 100;
inline constexpr size_t kMaxMostCommonValueCount = 200;
inline constexpr size_t kStoredMcvMaxBytes = 256;
inline constexpr size_t kMaxMcvPayloadBytesPerColumn = size_t{32} << 10;
inline constexpr size_t kMaxStatisticsColumns = 4096;
inline constexpr size_t kMaxFunctionalDeps = 512;
inline constexpr size_t kDefaultRowSampleRows = 2048;
inline constexpr size_t kMaxRowSampleRows = 4096;
inline constexpr size_t kMaxRowSampleChunkBytes = size_t{256} << 10;
inline constexpr size_t kMaxRowSampleTotalBytes = size_t{2} << 20;
inline constexpr size_t kMaxRowSampleChunks = 8;
inline constexpr size_t kMaxStatsMetaBytes = size_t{256} << 10;
inline constexpr size_t kMaxStatsColBytes = size_t{2} << 20;
inline constexpr size_t kMaxStatsFdBytes = size_t{128} << 10;
inline constexpr size_t kMaxExtendedStatsEntries = 64;
inline constexpr size_t kMaxExtendedStatBytes = size_t{256} << 10;
inline constexpr size_t kMaxExtendedStatsTotalBytes = size_t{4} << 20;
inline constexpr size_t kMaxIndexStatsCount = 256;
inline constexpr size_t kMaxIndexPrefixLen = 32;
inline constexpr size_t kMaxBigramTopCount = 512;
inline constexpr size_t kMaxBigramBytes = 8;
inline constexpr size_t kMaxCompositeArrayMcv = 32;
inline constexpr size_t kMaxCompositeStructFields = 64;
inline constexpr size_t kMaxCompositeJsonKeys = 64;
inline constexpr size_t kMaxCompositeJsonKeyBytes = 128;
inline constexpr size_t kMaxMultiColStatsCols = 16;
inline constexpr size_t kMaxMultiColMcvCount = 512;
inline constexpr size_t kMaxMultiColMcvBytes = size_t{128} << 10;
inline constexpr size_t kMaxMultiColMcvCellBytes = 128;
inline constexpr size_t kMaxMultiColDepCount = 128;
inline constexpr size_t kMaxCs2KeyCols = 4;
inline constexpr size_t kMaxCs2ProjCols = 64;
inline constexpr size_t kMaxCs2CellBytes = 256;
inline constexpr size_t kMaxConditionalLpBuckets = 64;
inline constexpr uint16_t kUnconditionalLpCondCol = 0xFFFFU;

// Stats v9 wire-format magic tags (ADR-0011: fail closed on mismatch, incl.
// v8).
inline constexpr uint64_t kStatsMetaMagicV10 =
    0x544C53544D543130ULL;  // "TLSTMT10"
inline constexpr uint64_t kStatsColMagicV9 =
    0x544C5354434F4C39ULL;  // "TLSTCOL9"
inline constexpr uint64_t kStatsFdMagicV9 =
    0x544C535446443039ULL;  // "TLSTFD09"
inline constexpr uint64_t kStatsSampleMagicV9 =
    0x544C5354534D5039ULL;  // "TLSTSMP9"
inline constexpr uint64_t kStatsExtMagicV9 =
    0x544C535445585439ULL;  // "TLSTEXT9"
inline constexpr uint64_t kTlcsStatsMagicV9 =
    0x544C435353543039ULL;  // "TLCSST09"

// ColumnStats::SynopsisFlags() bitmask (mirrors TlcsFile::ColumnSynopsis when
// the full table is covered by .tlcs at matching LayoutGeneration()).
inline constexpr uint8_t kSynopsisHas = 0x01U;
inline constexpr uint8_t kSynopsisUniqueNonNull = 0x02U;
inline constexpr uint8_t kSynopsisIdentity1ToN = 0x04U;
inline constexpr uint8_t kSynopsisMonotonic = 0x08U;
inline constexpr uint8_t kSynopsisValidMask = 0x0FU;

// Frozen, endian-independent 64-bit hash seeds for all persisted Stats v9
// hashes (strictly decoupled from std::hash and Fnv1a64).
inline constexpr uint64_t kMcvHashSeed = 0x544C4D4356303039ULL;
inline constexpr uint64_t kMultiColTupleHashSeed = 0x544C4D5455503039ULL;
inline constexpr uint64_t kCs2HashSeed = 0x544C435332303039ULL;
inline constexpr uint8_t kCs2HashAlgoV1 = 1;
inline constexpr std::array<uint64_t, 4> kBigramCmsSeed = {
    0x243F6A8885A308D3ULL,
    0x13198A2E03707344ULL,
    0xA4093822299F31D0ULL,
    0x082EFA98EC4E6C89ULL,
};

[[nodiscard]] uint64_t StatsHash64V9(std::span<const uint8_t> data,
                                     uint64_t seed) noexcept;
[[nodiscard]] inline uint64_t StatsHash64V9(std::string_view data,
                                            uint64_t seed) noexcept {
  return StatsHash64V9(
      std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(data.data()),
                               data.size()),
      seed);
}
[[nodiscard]] uint64_t StatsHashValueV9(const Value& value, uint8_t collation,
                                        uint64_t seed);
[[nodiscard]] uint64_t ComputeCs2KeyHashV9(std::span<const Value> key_vals,
                                           std::span<const uint8_t> key_colls,
                                           uint64_t seed);

struct ValueFrequency {
  Value value;
  // In-memory derived stats may still construct count == 0 as a synthetic
  // value-only bound; TLSTCOL9 skips count == 0 on encode and rejects
  // count == 0 on decode (use ColumnMinMax for separated bounds).
  size_t count{0};
  bool truncated{false};
  bool has_full_hash{false};
  uint32_t full_len{0};
  uint64_t full_hash{0};

  bool operator==(const ValueFrequency&) const = default;
  friend Encoder& operator<<(Encoder& encoder, const ValueFrequency& frequency);
  friend Decoder& operator>>(Decoder& decoder, ValueFrequency& frequency);
};

// Separated non-null, non-NaN min/max bounds (replaces v8 count == 0 sentinel).
struct ColumnMinMax {
  Value min_value;
  Value max_value;
  bool min_exact{false};
  bool max_exact{false};
  bool min_truncated{false};
  bool max_truncated{false};

  bool operator==(const ColumnMinMax&) const = default;
};

// Gap-aware equi-depth hybrid histogram bucket (disjoint from MCVs and NaNs).
// Measured buckets cover closed [lower, upper] using actual in-bucket extrema;
// `repeat_count` is the wire `upper_repeat` (kept at position 5 for callers).
struct HistogramBucket {
  Value lower;
  Value upper;
  size_t count{0};
  size_t distinct{0};
  size_t repeat_count{0};
  size_t lower_repeat{0};
  bool lower_inclusive{true};
  bool upper_inclusive{true};
  bool lower_truncated{false};
  bool upper_truncated{false};

  bool operator==(const HistogramBucket&) const = default;
  friend Encoder& operator<<(Encoder& encoder, const HistogramBucket& bucket);
  friend Decoder& operator>>(Decoder& decoder, HistogramBucket& bucket);
};

struct BigramDfEntry {
  std::string gram;  // 1..8 bytes, strictly sorted by raw bytes.
  uint64_t df{0};    // 1..doc_count.

  bool operator==(const BigramDfEntry&) const = default;
};

struct BigramDfStats {
  uint64_t doc_count{0};
  uint32_t distinct_grams{0};
  uint64_t total_gram_docs{0};
  std::vector<BigramDfEntry> top;
  uint8_t cms_rows{0};                 // 0 or 4.
  uint8_t cms_width_log2{0};           // 0 if cms_rows == 0, else 8..11.
  std::vector<uint16_t> cms_counters;  // Residual-only (top excluded).

  bool operator==(const BigramDfStats&) const = default;
  [[nodiscard]] size_t EstimatedMemoryBytes() const noexcept;
};

struct ArrayColumnStats {
  uint64_t empty_count{0};
  uint32_t min_len{0};
  uint32_t max_len{0};
  double avg_len{0.0};
  double elem_null_frac{0.0};
  uint64_t elem_ndv{0};
  std::vector<ValueFrequency> elem_mcv;  // <= 32, scalar non-null non-NaN.

  bool operator==(const ArrayColumnStats&) const = default;
};

struct StructFieldStat {
  uint16_t field_idx{0};
  uint64_t null_count{0};
  uint64_t ndv{0};

  bool operator==(const StructFieldStat&) const = default;
};

struct StructColumnStats {
  std::vector<StructFieldStat> fields;  // 1..64, strictly increasing.

  bool operator==(const StructColumnStats&) const = default;
};

struct JsonKeyStat {
  std::string key;  // 0..128 B, strictly sorted.
  uint64_t present_count{0};
  uint64_t ndv{0};

  bool operator==(const JsonKeyStat&) const = default;
};

struct JsonColumnStats {
  // Counts of top-level JSON: null, bool, number, string, array, object.
  std::array<uint64_t, 6> type_counts{};
  std::vector<JsonKeyStat> keys;  // <= 64.

  bool operator==(const JsonColumnStats&) const = default;
};

struct CompositeColumnStats {
  std::variant<ArrayColumnStats, StructColumnStats, JsonColumnStats> data;

  bool operator==(const CompositeColumnStats&) const = default;
  [[nodiscard]] size_t EstimatedMemoryBytes() const noexcept;
};

struct PhysicalTableStats {
  uint64_t heap_page_count{0};
  uint64_t stub_page_count{0};
  uint64_t cold_page_count{0};
  uint64_t heap_bytes{0};
  uint64_t tlcs_compressed_bytes{0};
  uint64_t tlcs_uncompressed_bytes{0};
  uint64_t tlcs_block_count{0};

  bool operator==(const PhysicalTableStats&) const = default;
};

enum class IndexStatKind : uint8_t {
  kLsm = 0,
  kBigramSearch = 1,
  kHnsw = 2,
};

struct IndexStats {
  std::string index_name;
  IndexStatKind kind{IndexStatKind::kLsm};
  bool is_unique{false};
  uint64_t root_pid{0};
  uint64_t entry_count{0};      // Inclusive of tombstones.
  uint64_t live_entries{0};     // <= entry_count.
  uint64_t tombstone_count{0};  // <= entry_count.
  uint32_t run_count{0};
  uint16_t level_count{0};
  uint64_t size_bytes{0};
  std::vector<uint64_t> prefix_ndv;  // 0..32; empty when kind != kLsm.
  // Physical clustering correlation magnitude in [0.0, 1.0] (1.0 = clustered
  // with physical scan order, 0.0 = uncorrelated/scattered) and leaf page
  // count for kLsm indexes.
  bool has_clustering_stats{false};
  uint64_t leaf_page_count{0};
  double clustering_factor_val{0.0};
  // Transient (not serialized in TLSTMT10, excluded from operator==): leading
  // table column slots corresponding to `prefix_ndv` when collations match,
  // columns are measured, and each prefix length >= 2 carries a measured joint
  // NDV.
  std::vector<uint16_t> key_cols;

  [[nodiscard]] double BloatRatio() const noexcept {
    return static_cast<double>(entry_count) /
           static_cast<double>(live_entries > 0 ? live_entries : 1ULL);
  }
  [[nodiscard]] bool has_clustering_factor() const noexcept {
    return has_clustering_stats;
  }
  [[nodiscard]] double clustering_factor() const noexcept {
    return clustering_factor_val;
  }
  [[nodiscard]] uint64_t leaf_pages() const noexcept { return leaf_page_count; }
  bool operator==(const IndexStats& other) const {
    return index_name == other.index_name && kind == other.kind &&
           is_unique == other.is_unique && root_pid == other.root_pid &&
           entry_count == other.entry_count &&
           live_entries == other.live_entries &&
           tombstone_count == other.tombstone_count &&
           run_count == other.run_count && level_count == other.level_count &&
           size_bytes == other.size_bytes && prefix_ndv == other.prefix_ndv &&
           has_clustering_stats == other.has_clustering_stats &&
           leaf_page_count == other.leaf_page_count &&
           clustering_factor_val == other.clustering_factor_val;
  }
};

enum class ExtendedStatKind : uint8_t {
  kMultiColStats = 1,
  kCs2CorrelatedSample = 2,
  kConditionalLpNorms = 3,
  kExpressionStats = 4,
};

struct MultiColNdvSubset {
  uint16_t col_mask{0};
  uint64_t ndv{0};
  uint64_t all_nn_ndv{0};

  bool operator==(const MultiColNdvSubset&) const = default;
};

struct MultiColMcvItem {
  uint64_t count{0};
  double base_freq{0.0};
  std::vector<Value> values;
  uint16_t trunc_col_mask{0};  // Non-zero iff any_truncated.
  uint64_t tuple_hash{0};

  bool operator==(const MultiColMcvItem&) const = default;
};

struct MultiColDep {
  uint16_t det_mask{0};
  uint8_t dep_idx{0};
  double degree{0.0};
  uint32_t support_rows{1};

  bool operator==(const MultiColDep&) const = default;
};

struct MultiColStats {
  bool has_ndv{false};
  bool has_mcv{false};
  bool has_deps{false};
  std::vector<MultiColNdvSubset> ndv_subsets;
  std::vector<MultiColMcvItem> mcv;
  std::vector<MultiColDep> deps;

  bool operator==(const MultiColStats&) const = default;
};

struct Cs2SampleRow {
  uint64_t key_hash{0};
  uint32_t weight{1};
  std::vector<Value> values;

  bool operator==(const Cs2SampleRow&) const = default;
};

struct Cs2CorrelatedSample {
  uint64_t hash_seed{0};
  uint8_t hash_algo{1};
  std::vector<uint16_t> key_cols;
  uint64_t threshold_u64{0};
  uint64_t source_nn_rows{0};
  std::vector<uint16_t> proj_cols;
  std::vector<uint8_t> elided_proj_mask;
  std::vector<uint8_t> cell_trunc_mask;
  std::vector<Cs2SampleRow> rows;

  bool operator==(const Cs2CorrelatedSample&) const = default;
};

struct ConditionalLpBucket {
  uint8_t cond_kind{0};     // 0=eq, 1=range, 2=residual, 3=IS NULL, 4=uncond.
  uint8_t bucket_flags{0};  // 0:lo_inc, 1:hi_inc, 2:lo_trunc, 3:hi_trunc.
  uint8_t exact_flags{0};   // 0:norms_exact_upper, 1:linf_exact_upper.
  Value val_lo;
  Value val_hi;
  double l1{0.0};
  double l2{0.0};
  double l4{0.0};
  double linf{0.0};

  bool operator==(const ConditionalLpBucket&) const = default;
};

struct ConditionalLpNorms {
  uint16_t cond_col{0};  // < column_count or kUnconditionalLpCondCol.
  std::vector<ConditionalLpBucket> buckets;

  bool operator==(const ConditionalLpNorms&) const = default;
};

struct ExpressionStatItem;
struct ExpressionStats;

struct ExtendedStatEntry;

// Per-column type/tag descriptor used to validate TLSTSMP9 / TLSTEXT9 cells.
struct StatsColumnSpec {
  ValueType type{ValueType::kNull};
  uint8_t collation{0};
  bool is_unsigned{false};
  bool is_json{false};
};

// Decoded TLSTMET9 header (used by Database::ReadStatisticsMeta for lazy
// startup decode, GetStatistics, WriteSplitStatistics, and meta-only flushes).
struct StatisticsMetaV9 {
  bool is_measured{false};
  bool is_sampled{false};
  uint32_t column_count{0};
  uint64_t row_count{0};
  uint64_t layout_generation{0};
  int64_t analyzed_at_ms{0};
  uint64_t modification_count{0};
  uint64_t deleted_modification_count{0};
  double sample_rate{0.0};
  uint32_t sample_rows{0};
  slot_t sample_chunks{0};
  uint32_t fd_count{0};
  slot_t ext_count{0};
  std::optional<PhysicalTableStats> physical;
  std::vector<IndexStats> index_stats;

  bool operator==(const StatisticsMetaV9&) const = default;
};

// Uniform reservoir row sample with a whole-column elision bitset
// (`elided_col_mask`, e.g. VECTOR or mostly-huge columns) and a non-sticky
// per-cell truncation bitset (`cell_trunc_mask`, bit at row * ncols + col).
struct RowSampleData {
  std::vector<Row> rows;
  std::vector<uint8_t> elided_col_mask;
  std::vector<uint8_t> cell_trunc_mask;

  [[nodiscard]] bool IsColumnElided(size_t col) const noexcept {
    const size_t byte = col >> 3U;
    return byte < elided_col_mask.size() &&
           (elided_col_mask[byte] & static_cast<uint8_t>(1U << (col & 7U))) !=
               0;
  }
  void MarkColumnElided(size_t col) {
    const size_t byte = col >> 3U;
    if (byte >= elided_col_mask.size()) {
      elided_col_mask.resize(byte + 1, 0);
    }
    elided_col_mask[byte] |= static_cast<uint8_t>(1U << (col & 7U));
  }
  [[nodiscard]] bool IsCellTruncated(size_t row, size_t col,
                                     size_t ncols) const noexcept {
    if (cell_trunc_mask.empty() || col >= ncols) {
      return false;
    }
    const uint64_t bit = (static_cast<uint64_t>(row) * ncols) + col;
    const uint64_t byte = bit >> 3U;
    return byte < cell_trunc_mask.size() &&
           (cell_trunc_mask[static_cast<size_t>(byte)] &
            static_cast<uint8_t>(1U << (bit & 7U))) != 0;
  }
  void MarkCellTruncated(size_t row, size_t col, size_t ncols) {
    const uint64_t bit = (static_cast<uint64_t>(row) * ncols) + col;
    const auto byte = static_cast<size_t>(bit >> 3U);
    if (byte >= cell_trunc_mask.size()) {
      cell_trunc_mask.resize(byte + 1, 0);
    }
    cell_trunc_mask[byte] |= static_cast<uint8_t>(1U << (bit & 7U));
  }
  [[nodiscard]] bool HasAnyCellTruncated() const noexcept {
    for (const uint8_t b : cell_trunc_mask) {
      if (b != 0) {
        return true;
      }
    }
    return false;
  }
  void NormalizeMask() noexcept {
    while (!elided_col_mask.empty() && elided_col_mask.back() == 0) {
      elided_col_mask.pop_back();
    }
    while (!cell_trunc_mask.empty() && cell_trunc_mask.back() == 0) {
      cell_trunc_mask.pop_back();
    }
  }
  [[nodiscard]] bool Empty() const noexcept { return rows.empty(); }
  bool operator==(const RowSampleData& other) const {
    if (rows != other.rows) {
      return false;
    }
    const auto masks_eq = [](const std::vector<uint8_t>& l,
                             const std::vector<uint8_t>& r) noexcept {
      const size_t n = l.size() > r.size() ? l.size() : r.size();
      for (size_t i = 0; i < n; ++i) {
        const uint8_t a = i < l.size() ? l[i] : uint8_t{0};
        const uint8_t b = i < r.size() ? r[i] : uint8_t{0};
        if (a != b) {
          return false;
        }
      }
      return true;
    };
    return masks_eq(elided_col_mask, other.elided_col_mask) &&
           masks_eq(cell_trunc_mask, other.cell_trunc_mask);
  }
};

// Immutable reference to a single pre-join relation's row sample, shared by
// columns originating from that relation across joins and projections.
struct OriginTableSample {
  std::shared_ptr<const RowSampleData> row_sample;
  size_t row_count{0};
  size_t col_count{0};
  size_t effective_rows{0};
  bool is_sampled{false};
};

class ColumnStats {
 public:
  ColumnStats() = default;
  explicit ColumnStats(ValueType type) : type_(type) {}
  static ColumnStats FromRawParts(
      ValueType type, size_t non_null_count, size_t null_count,
      size_t distinct_count, std::vector<HistogramBucket> histogram,
      std::vector<ValueFrequency> lowest_values,
      std::vector<ValueFrequency> highest_values,
      std::vector<ValueFrequency> most_common_values, double correlation,
      double degree_l2_norm = 0.0, double degree_linf_norm = 0.0,
      double avg_width_bytes = 0.0, uint8_t collation = 0,
      bool norms_exact_upper = false, bool is_measured = true,
      bool is_non_decreasing = false, size_t base_domain_ndv = 0,
      std::shared_ptr<const stats::HllSketch> hll = nullptr,
      bool has_truncated_values = false);

  [[nodiscard]] ValueType Type() const { return type_; }
  [[nodiscard]] size_t Count() const { return non_null_count_; }
  [[nodiscard]] size_t NonNullCount() const { return non_null_count_; }
  [[nodiscard]] size_t NullCount() const { return null_count_; }
  [[nodiscard]] size_t NanCount() const noexcept { return nan_count_; }
  [[nodiscard]] size_t Distinct() const { return distinct_count_; }
  [[nodiscard]] bool IsUnsigned() const noexcept { return is_unsigned_; }
  [[nodiscard]] bool IsJson() const noexcept { return is_json_; }
  [[nodiscard]] bool IsBool() const noexcept { return is_bool_; }
  [[nodiscard]] uint64_t CompressedBytes() const noexcept {
    return compressed_bytes_;
  }
  [[nodiscard]] uint8_t SynopsisFlags() const noexcept {
    return synopsis_flags_;
  }
  [[nodiscard]] const std::optional<ColumnMinMax>& MinMax() const noexcept {
    return min_max_;
  }
  [[nodiscard]] const BigramDfStats* BigramDf() const noexcept {
    return bigram_df_.get();
  }
  [[nodiscard]] const CompositeColumnStats* CompositeStats() const noexcept {
    return composite_stats_.get();
  }
  [[nodiscard]] StatsColumnSpec ColumnSpec() const noexcept {
    return StatsColumnSpec{.type = type_,
                           .collation = collation_,
                           .is_unsigned = is_unsigned_,
                           .is_json = is_json_};
  }
  void SetNanCount(size_t nan_count) noexcept {
    nan_count_ =
        (type_ == ValueType::kDouble)
            ? (nan_count <= non_null_count_ ? nan_count : non_null_count_)
            : 0;
  }
  void SetTypeFlags(bool is_unsigned, bool is_json, bool is_bool) noexcept {
    is_unsigned_ = (type_ == ValueType::kInt64) && is_unsigned;
    is_json_ = (type_ == ValueType::kVarChar) && is_json;
    is_bool_ = (type_ == ValueType::kInt64) && !is_unsigned_ && is_bool;
    if (is_json_) {
      collation_ = 0;
    }
  }
  void SetCompressedBytes(uint64_t bytes) noexcept {
    compressed_bytes_ = bytes;
  }
  void SetSynopsisFlags(uint8_t flags) noexcept {
    const uint8_t masked = flags & kSynopsisValidMask;
    synopsis_flags_ = (masked & kSynopsisHas) != 0 ? masked : uint8_t{0};
  }
  void SetMinMax(std::optional<ColumnMinMax> min_max) {
    min_max_ = std::move(min_max);
  }
  void SetBigramDf(std::shared_ptr<const BigramDfStats> bigram_df) {
    bigram_df_ = std::move(bigram_df);
  }
  void SetCompositeStats(
      std::shared_ptr<const CompositeColumnStats> composite_stats) {
    composite_stats_ = std::move(composite_stats);
  }
  [[nodiscard]] const std::vector<HistogramBucket>& Histogram() const noexcept {
    if (dist_ != nullptr) {
      return dist_->histogram;
    }
    static const std::vector<HistogramBucket> kEmpty;
    return kEmpty;
  }
  [[nodiscard]] const std::vector<ValueFrequency>& LowestValues()
      const noexcept {
    if (dist_ != nullptr) {
      return dist_->lowest;
    }
    static const std::vector<ValueFrequency> kEmpty;
    return kEmpty;
  }
  [[nodiscard]] const std::vector<ValueFrequency>& HighestValues()
      const noexcept {
    if (dist_ != nullptr) {
      return dist_->highest;
    }
    static const std::vector<ValueFrequency> kEmpty;
    return kEmpty;
  }
  [[nodiscard]] const std::vector<ValueFrequency>& MostCommonValues()
      const noexcept {
    if (dist_ != nullptr) {
      return dist_->most_common;
    }
    static const std::vector<ValueFrequency> kEmpty;
    return kEmpty;
  }
  [[nodiscard]] const std::optional<VectorColumnStatistics>& VectorStats()
      const {
    return vector_stats_;
  }
  void SetVectorStats(std::optional<VectorColumnStatistics> vector_stats) {
    vector_stats_ = std::move(vector_stats);
  }
  // Rank/physical-order correlation in [-1, 1] (for I/O locality costing only;
  // never certifies physical scan order — use IsNonDecreasing()).
  [[nodiscard]] double Correlation() const { return correlation_; }
  // Exact full-scan non-decreasing proof. Paired with a matching
  // LayoutGeneration(), certifies clustered ascending order.
  [[nodiscard]] bool IsNonDecreasing() const noexcept {
    return is_non_decreasing_;
  }
  // Direction-independent locality for I/O costing (never certifies order).
  [[nodiscard]] double ClusteringStrength() const;
  // Explicit measured flag distinguishing un-analyzed columns from measured
  // empty (0-row) or all-NULL columns.
  [[nodiscard]] bool IsMeasured() const noexcept { return is_measured_; }
  [[nodiscard]] bool Unmeasured() const noexcept { return !is_measured_; }
  [[nodiscard]] bool HasTruncatedValues() const noexcept {
    return has_truncated_values_;
  }
  // Unfiltered base-table NDV preserved across Filter/ScaleCardinality for
  // PK-FK and semi-join cardinality estimation (0 when unknown/unmeasured).
  [[nodiscard]] size_t BaseDomainNdv() const noexcept {
    return base_domain_ndv_;
  }
  // Lazy scale factor applied to Histogram/MCV/boundary counts on derived
  // statistics (1.0 on freshly measured/persisted statistics).
  [[nodiscard]] double DistScale() const noexcept { return dist_scale_; }
  [[nodiscard]] const stats::HllSketch* Hll() const noexcept {
    return hll_.get();
  }
  [[nodiscard]] const std::shared_ptr<const stats::HllSketch>& HllPtr()
      const noexcept {
    return hll_;
  }
  void SetHll(std::shared_ptr<const stats::HllSketch> hll) {
    hll_ = std::move(hll);
  }
  void SetCounts(size_t non_null_count, size_t null_count,
                 size_t distinct_count) noexcept;
  void SetNorms(double degree_l2_norm, double degree_linf_norm,
                bool exact_upper) noexcept;
  void SetNormsV9(double degree_l1_norm, double degree_l2_norm,
                  double degree_l4_norm, double degree_linf_norm,
                  double degree_l2_est, bool norms_exact_upper,
                  bool linf_exact_upper) noexcept;
  void ClearLayoutProofs() noexcept {
    is_non_decreasing_ = false;
    norms_exact_upper_ = false;
    linf_exact_upper_ = false;
    synopsis_flags_ = 0;
    if (min_max_.has_value()) {
      min_max_->min_exact = false;
      min_max_->max_exact = false;
    }
  }
  // Clips stored distribution/boundaries to [lower, upper] (preserving
  // base_domain_ndv_, clearing HLL when restricted, and renormalizing
  // dist_scale_ to non_null_count_ when non_null_count_ > 0; callers that
  // update counts must call SetCounts() before ClipToRange()).
  void ClipToRange(const std::optional<Value>& lower, bool lower_inclusive,
                   const std::optional<Value>& upper, bool upper_inclusive);
  // Preserves row mass and NDV upper bound across transforms, dropping values.
  [[nodiscard]] ColumnStats UntransformedPrior() const;

  [[nodiscard]] double EstimateEqual(const Value& value) const;
  [[nodiscard]] double EstimateJoinMatches(const ColumnStats& other,
                                           bool null_safe = false) const;
  // LpBound (SIGMOD 2025) degree norms (p = 1, 2, 4, inf) + separate skew est.
  [[nodiscard]] double DegreeL1Norm() const noexcept {
    return degree_l1_norm_ > 0.0 ? degree_l1_norm_ : 0.0;
  }
  [[nodiscard]] double DegreeL2Norm() const;
  [[nodiscard]] double DegreeL4Norm() const noexcept {
    return degree_l4_norm_ > 0.0 ? degree_l4_norm_ : 0.0;
  }
  [[nodiscard]] double DegreeLinfNorm() const;
  [[nodiscard]] double DegreeL2Est() const noexcept {
    return degree_l2_est_ > 0.0 ? degree_l2_est_ : 0.0;
  }
  [[nodiscard]] bool NormsExactUpper() const { return norms_exact_upper_; }
  [[nodiscard]] bool LinfExactUpper() const noexcept {
    return linf_exact_upper_;
  }
  [[nodiscard]] double AvgWidthBytes() const { return avg_width_bytes_; }
  [[nodiscard]] uint8_t CollationId() const { return collation_; }
  // Transient join-lineage metadata (not serialized, excluded from operator==).
  // 0 means unjoined or unknown/synthesized origin.
  [[nodiscard]] uint16_t OriginGroup() const noexcept { return origin_group_; }
  [[nodiscard]] uint16_t OriginColumn() const noexcept { return origin_col_; }
  [[nodiscard]] bool OriginNullPadded() const noexcept {
    return origin_null_padded_;
  }
  [[nodiscard]] const std::shared_ptr<const OriginTableSample>& OriginSample()
      const noexcept {
    return origin_sample_;
  }
  void SetOrigin(uint16_t group, uint16_t col,
                 std::shared_ptr<const OriginTableSample> sample = nullptr,
                 bool null_padded = false) noexcept {
    origin_group_ = group;
    origin_col_ = col;
    origin_sample_ = std::move(sample);
    origin_null_padded_ = null_padded;
  }
  void ClearOriginSample() noexcept { origin_sample_.reset(); }
  [[nodiscard]] double EstimateRange(const std::optional<Value>& lower,
                                     bool lower_inclusive,
                                     const std::optional<Value>& upper,
                                     bool upper_inclusive) const;
  // Returns estimated fraction of non-null rows matching all bigrams of
  // `query` using BigramDfStats, or std::nullopt when unavailable / no grams.
  [[nodiscard]] std::optional<double> EstimateBigramSelectivity(
      std::string_view query, bool is_sampled = false) const;

  [[nodiscard]] size_t EstimatedMemoryBytes() const noexcept;

  ColumnStats& operator*=(double multiplier);
  bool operator==(const ColumnStats& other) const;

  friend Encoder& operator<<(Encoder& encoder, const ColumnStats& stats);
  friend Decoder& operator>>(Decoder& decoder, ColumnStats& stats);
  friend StatusOr<TlcsStatsBundle> DecodeTlcsStatsV9(std::string_view encoded,
                                                     size_t column_count);
  friend std::ostream& operator<<(std::ostream& out, const ColumnStats& stats);

 private:
  friend class TableStatistics;
  friend class StreamingStatsCollector;

  struct ColumnDistribution {
    std::vector<HistogramBucket> histogram;
    std::vector<ValueFrequency> lowest;
    std::vector<ValueFrequency> highest;
    std::vector<ValueFrequency> most_common;

    [[nodiscard]] bool Empty() const noexcept {
      return histogram.empty() && lowest.empty() && highest.empty() &&
             most_common.empty();
    }
    bool operator==(const ColumnDistribution&) const = default;
  };

  ColumnDistribution& MutableDist() {
    if (dist_ == nullptr) {
      dist_ = std::make_shared<ColumnDistribution>();
    } else if (dist_.use_count() != 1) {
      dist_ = std::make_shared<ColumnDistribution>(*dist_);
    } else {
      std::atomic_thread_fence(std::memory_order_acquire);
    }
    return *dist_;
  }
  [[nodiscard]] double EstimateLessThan(const Value& value) const;
  void Duplicate(size_t multiplier);

  ValueType type_{ValueType::kNull};
  size_t non_null_count_{0};
  size_t null_count_{0};
  size_t nan_count_{0};
  size_t distinct_count_{0};
  size_t base_domain_ndv_{0};
  uint64_t compressed_bytes_{0};
  std::optional<ColumnMinMax> min_max_;
  std::shared_ptr<ColumnDistribution> dist_;
  double dist_scale_{1.0};
  double correlation_{0.0};
  double degree_l1_norm_{0.0};
  double degree_l2_norm_{0.0};
  double degree_l4_norm_{0.0};
  double degree_linf_norm_{0.0};
  double degree_l2_est_{0.0};
  double avg_width_bytes_{0.0};
  uint8_t collation_{0};
  uint8_t synopsis_flags_{0};
  bool is_measured_{false};
  bool is_non_decreasing_{false};
  bool has_truncated_values_{false};
  bool norms_exact_upper_{false};
  bool linf_exact_upper_{false};
  bool is_unsigned_{false};
  bool is_json_{false};
  bool is_bool_{false};
  uint16_t origin_group_{0};
  uint16_t origin_col_{0};
  bool origin_null_padded_{false};
  std::optional<VectorColumnStatistics> vector_stats_;
  std::shared_ptr<const stats::HllSketch> hll_;
  std::shared_ptr<const BigramDfStats> bigram_df_;
  std::shared_ptr<const CompositeColumnStats> composite_stats_;
  std::shared_ptr<const OriginTableSample> origin_sample_;
};

inline constexpr uint64_t kExtStatDefMagicV2 = 0x544C455344454632ULL;
inline constexpr size_t kMaxExpressionStatExprBytes = 2048;
inline constexpr uint8_t kExtStatKindNdv = 1U << 0U;
inline constexpr uint8_t kExtStatKindMcv = 1U << 1U;
inline constexpr uint8_t kExtStatKindDeps = 1U << 2U;
inline constexpr uint8_t kExtStatKindAll =
    kExtStatKindNdv | kExtStatKindMcv | kExtStatKindDeps;
inline constexpr size_t kMaxUserExtendedStatsPerTable = 32;

struct ExpressionStatItem {
  std::string expr_sql;
  std::string canonical_key;
  ColumnStats stats;

  bool operator==(const ExpressionStatItem&) const = default;
};

struct ExpressionStats {
  std::vector<ExpressionStatItem> items;

  bool operator==(const ExpressionStats&) const = default;
};

struct ExtendedStatEntry {
  bool user_declared{false};
  bool is_sampled{false};
  std::string stat_name;
  std::vector<uint16_t> cols;
  std::variant<MultiColStats, Cs2CorrelatedSample, ConditionalLpNorms,
               ExpressionStats>
      payload;

  [[nodiscard]] ExtendedStatKind Kind() const noexcept {
    return static_cast<ExtendedStatKind>(payload.index() + 1);
  }
  bool operator==(const ExtendedStatEntry&) const = default;
  [[nodiscard]] size_t EstimatedMemoryBytes() const noexcept;
};

struct ExpressionStatDef {
  std::string expr_sql;
  std::string canonical_key;
  std::vector<std::string> ref_cols;
  // Transient compiled AST populated before ANALYZE; never serialized.
  Expression compiled_expr;

  bool operator==(const ExpressionStatDef& other) const {
    return expr_sql == other.expr_sql && canonical_key == other.canonical_key &&
           ref_cols == other.ref_cols;
  }
};

struct ExtendedStatDefinition {
  std::string stat_name;
  std::string table_canonical;
  uint8_t kinds_mask{kExtStatKindAll};
  std::vector<std::string> col_names;
  std::vector<ExpressionStatDef> expr_defs;

  [[nodiscard]] bool IsExpressionStat() const noexcept {
    return !expr_defs.empty();
  }
  bool operator==(const ExtendedStatDefinition&) const = default;
};

struct AnalyzeOptions {
  std::vector<ExtendedStatDefinition> ext_stats_defs;
  std::vector<std::string> columns;   // Empty => all columns.
  std::optional<double> sample_rate;  // (0.0, 1.0]; nullopt => auto.
  std::optional<size_t> sample_rows;  // [32, 4096]; nullopt => default.
  bool full_scan{false};  // Disables kBlockSampleMorselThreshold cutoff.

  [[nodiscard]] bool HasCustomScan() const noexcept {
    return !columns.empty() || sample_rate.has_value() ||
           sample_rows.has_value() || full_scan;
  }
};

class TableStatistics {
 public:
  explicit TableStatistics(const Schema& schema);
  TableStatistics(const TableStatistics&) = default;
  TableStatistics(TableStatistics&&) = default;
  TableStatistics& operator=(const TableStatistics&) = default;
  TableStatistics& operator=(TableStatistics&&) = default;
  bool operator==(const TableStatistics& other) const;
  ~TableStatistics() = default;

  Status Update(Transaction& txn, const Table& target,
                QueryMemoryGrant* grant = nullptr,
                const AnalyzeOptions& options = {});

  // Inverse selectivity kept for the existing Plan API. A return value of 10
  // means that approximately one tenth of the input rows survive.
  [[nodiscard]] double ReductionFactor(const Schema& schema,
                                       const Expression& predicate) const;
  [[nodiscard]] double EstimateSelectivity(const Schema& schema,
                                           const Expression& predicate) const;

  // Analyzed/baseline row count matching ColumnStats counts, TLSTMT10
  // row_count persistence, and LpBound soundness. Does not change for pending
  // DML; use LiveRows() for a DML-adjusted row estimate.
  [[nodiscard]] size_t Rows() const { return row_count_; }
  // DML-adjusted live row estimate computed from Rows(), modification_count_,
  // and deleted_modification_count_: `analyzed + added - deleted`, where
  // `deleted = min(deleted_modification_count_, modification_count_)` and
  // `added = modification_count_ - deleted` (matching OorModificationCount();
  // in-place UPDATEs are conservatively included in `added` because TLSTMT10
  // stores only total and deleted mutation counters). Returns Rows() when
  // unmeasured or when no pending DML exists (e.g. right after ANALYZE).
  // Saturates on overflow and clamps to >= 1 on underflow whenever
  // `Rows() > 0 || added > 0` so unanalyzed deletes neither prove emptiness nor
  // cause division by zero; an untouched measured-empty table stays 0.
  [[nodiscard]] size_t LiveRows() const noexcept;
  [[nodiscard]] size_t Columns() const { return stats_->size(); }
  [[nodiscard]] bool IsMeasured() const noexcept { return is_measured_; }
  [[nodiscard]] bool IsSampled() const noexcept { return is_sampled_; }
  [[nodiscard]] double SampleRate() const noexcept { return sample_rate_; }
  void SetSampling(bool is_sampled, double sample_rate) noexcept {
    is_sampled_ = is_sampled;
    sample_rate_ = sample_rate;
  }
  [[nodiscard]] const std::optional<PhysicalTableStats>& PhysicalStats()
      const noexcept {
    return physical_stats_;
  }
  void SetPhysicalStats(std::optional<PhysicalTableStats> physical) {
    physical_stats_ = std::move(physical);
  }
  [[nodiscard]] const std::vector<IndexStats>* Indexes() const noexcept {
    return index_stats_ ? index_stats_.get() : nullptr;
  }
  void SetIndexStats(std::vector<IndexStats> indexes) {
    if (indexes.empty()) {
      index_stats_.reset();
    } else {
      index_stats_ =
          std::make_shared<std::vector<IndexStats>>(std::move(indexes));
    }
  }
  [[nodiscard]] const std::vector<ExtendedStatEntry>* ExtendedStats()
      const noexcept {
    return extended_stats_ ? extended_stats_.get() : nullptr;
  }
  [[nodiscard]] const std::shared_ptr<const std::vector<ExtendedStatEntry>>&
  ExtendedStatsPtr() const noexcept {
    return extended_stats_;
  }
  void SetExtendedStats(std::vector<ExtendedStatEntry> entries) {
    if (entries.empty()) {
      extended_stats_.reset();
    } else {
      extended_stats_ =
          std::make_shared<std::vector<ExtendedStatEntry>>(std::move(entries));
    }
  }
  // Preserves persisted user-declared kExpressionStats entries from `prev` for
  // any expression stat definition whose `compiled_expr` is null (e.g. when
  // ANALYZE/Auto-ANALYZE runs in a non-SQL context without a registered
  // expression compiler), scaling counts to match `row_count_`.
  void PreserveUncompiledExpressionStats(
      const TableStatistics& prev,
      std::span<const ExtendedStatDefinition> defs);
  // Clears layout_generation_ and per-column physical-order / exact-norm proofs
  // (used when publishing snapshot statistics after concurrent DML).
  void ClearLayoutProofs();
  // Group cardinality with duplicate keys removed and exponential backoff
  // when no joint distribution has been measured. NULL is one group.
  [[nodiscard]] double EstimateDistinctRows(
      const std::vector<size_t>& columns) const;
  // Canonical slot-addressed key for deterministic pure scalar expression
  // statistics matching (normalizes qualifiers/aliases, case, whitespace, and
  // commutative binary operands).
  [[nodiscard]] static std::optional<std::string> CanonicalizeExpressionKey(
      const Schema& schema, const Expression& expr);
  // Looks up persisted/collected expression statistics matching `expr`.
  [[nodiscard]] const ColumnStats* FindExpressionStats(
      const Schema& schema, const Expression& expr) const;
  // Returns estimated distinct count (including NULL as one group) for `expr`
  // when measured expression statistics exist, or std::nullopt otherwise.
  [[nodiscard]] std::optional<double> EstimateExpressionDistinct(
      const Schema& schema, const Expression& expr) const;
  // Group cardinality over arbitrary scalar expressions (combining bare-column
  // multi-column stats with persisted expression statistics).
  [[nodiscard]] double EstimateDistinctExprs(
      const Schema& schema, std::span<const Expression> exprs) const;
  // Extracts sound `JoinKeyNorms` for `col_idx` against `table`.
  // Fails closed whenever the column lacks certified norms, or when
  // `layout_generation_` is stale/zero or `table.RowsRewrittenInPlace()` is
  // set — unless the caller provides a verified cumulative upper bound
  // `max_delta_rows` on unanalyzed inserts + in-place rewrites + live MVCC
  // version pre-images, which is applied via Minkowski additive relaxation
  // (`stats::RelaxJoinKeyNormsForDelta`).
  [[nodiscard]] stats::JoinKeyNorms ExtractSoundJoinKeyNorms(
      size_t col_idx, const Table& table,
      std::optional<uint64_t> max_delta_rows = std::nullopt) const noexcept;
  [[nodiscard]] const ColumnStats& Column(size_t index) const {
    return stats_->at(index);
  }

  // Table::LayoutGeneration() at ANALYZE time (0 = unmeasured / invalidated).
  // Derived statistics must clear this field.
  [[nodiscard]] uint64_t LayoutGeneration() const { return layout_generation_; }
  [[nodiscard]] int64_t AnalyzedAtMs() const { return analyzed_at_ms_; }
  [[nodiscard]] uint64_t ModificationCount() const {
    return modification_count_;
  }
  [[nodiscard]] uint64_t DeletedModificationCount() const {
    return deleted_modification_count_;
  }
  [[nodiscard]] uint64_t OorModificationCount() const {
    return modification_count_ >= deleted_modification_count_
               ? (modification_count_ - deleted_modification_count_)
               : 0;
  }
  void SetAnalyzedAtMs(int64_t ms) { analyzed_at_ms_ = ms; }
  void SetModificationCount(uint64_t mods) { modification_count_ = mods; }
  void SetDeletedModificationCount(uint64_t del) {
    deleted_modification_count_ = del;
  }
  // GetStatistics-time snapshot of the verified upper bound on cumulative
  // unanalyzed row mutations (inserts + in-place rewrites + historical MVCC
  // pre-images) relative to `layout_generation_`. Empty (std::nullopt) fails
  // closed for Minkowski LpBound relaxation. Callers holding a `Table` should
  // query `Table::UnanalyzedMutationUpperBound(stats.LayoutGeneration())`
  // directly so uncommitted/in-flight writes are always reflected.
  [[nodiscard]] std::optional<uint64_t> UnanalyzedDeltaUpper() const noexcept {
    return layout_generation_ != 0 ? unanalyzed_delta_upper_ : std::nullopt;
  }
  void SetUnanalyzedDeltaUpper(std::optional<uint64_t> delta) noexcept {
    unanalyzed_delta_upper_ = layout_generation_ != 0 ? delta : std::nullopt;
  }
  [[nodiscard]] const std::vector<Row>* RowSample() const noexcept {
    return row_sample_ ? &row_sample_->rows : nullptr;
  }
  [[nodiscard]] const std::shared_ptr<const RowSampleData>& RowSampleDataPtr()
      const noexcept {
    return row_sample_;
  }
  void SetRowSampleForTesting(std::vector<Row> sample,
                              std::vector<uint8_t> elided_col_mask = {},
                              std::vector<uint8_t> cell_trunc_mask = {}) {
    if (sample.empty()) {
      row_sample_.reset();
      return;
    }
    row_sample_ = std::make_shared<RowSampleData>(RowSampleData{
        .rows = std::move(sample),
        .elided_col_mask = std::move(elided_col_mask),
        .cell_trunc_mask = std::move(cell_trunc_mask),
    });
  }
  [[nodiscard]] const std::vector<stats::FunctionalDependencyStat>*
  FunctionalDeps() const noexcept {
    return functional_deps_ ? functional_deps_.get() : nullptr;
  }
  [[nodiscard]] const std::shared_ptr<
      const std::vector<stats::FunctionalDependencyStat>>&
  FunctionalDepsPtr() const noexcept {
    return functional_deps_;
  }
  void SetFunctionalDepsForTesting(
      std::vector<stats::FunctionalDependencyStat> fds) {
    if (fds.empty()) {
      functional_deps_.reset();
      return;
    }
    functional_deps_ =
        std::make_shared<std::vector<stats::FunctionalDependencyStat>>(
            std::move(fds));
  }
  [[nodiscard]] static uint64_t FullScanCountForTesting() noexcept;

  [[nodiscard]] double EstimateCount(int column_index, const Value& from,
                                     const Value& to) const;
  [[nodiscard]] TableStatistics TransformBy(int column_index, const Value& from,
                                            const Value& to) const;
  [[nodiscard]] TableStatistics Filter(const Schema& schema,
                                       const Expression& predicate) const;
  [[nodiscard]] TableStatistics ScaleToRows(size_t rows) const;
  // Scales row count and NDV while preserving column distributions lazily.
  // `is_subset` may be true only for row-subsetting operators (never joins);
  // otherwise exact upper-bound degree norms are cleared.
  [[nodiscard]] TableStatistics ScaleCardinality(size_t rows,
                                                 bool is_subset = false) const;

  void Concat(const TableStatistics& rhs);
  // Assigns disjoint non-zero OriginGroup IDs to `lcols` and `rcols` while
  // preserving per-origin pre-join row samples and outer-join null-padding.
  static void AssignDisjointOrigins(const TableStatistics& left,
                                    std::vector<ColumnStats>* lcols,
                                    bool left_null_padded,
                                    const TableStatistics& right,
                                    std::vector<ColumnStats>* rcols,
                                    bool right_null_padded);
  TableStatistics operator*(size_t multiplier) const;

  // Rebuild from per-column catalog or derived entries.
  // |layout_generation| is the table's row-layout generation the columns were
  // measured at; 0 (the default) means "no clustering proof".
  // When |is_measured| is nullopt, it is inferred as true iff any column is
  // measured. Always replaces |row_sample| and |functional_deps|.
  void Assign(
      size_t rows, std::vector<ColumnStats> columns,
      uint64_t layout_generation = 0,
      std::optional<bool> is_measured = std::nullopt,
      std::shared_ptr<const RowSampleData> row_sample = nullptr,
      std::shared_ptr<const std::vector<stats::FunctionalDependencyStat>>
          functional_deps = nullptr,
      std::shared_ptr<const std::vector<ExtendedStatEntry>> extended_stats =
          nullptr);

  [[nodiscard]] size_t EstimatedMemoryBytes() const noexcept;

  friend std::ostream& operator<<(std::ostream& out,
                                  const TableStatistics& stats);

 private:
  // Clips each `candidates` column whose `kept` sample rows sit in a window
  // too narrow to be a random subset of `sample` (see the .cpp).
  static void NarrowCorrelatedRanges(const RowSampleData& sample,
                                     std::span<const size_t> kept,
                                     std::span<const uint8_t> candidates,
                                     std::vector<ColumnStats>* cols);
  size_t row_count_{0};
  std::vector<ColumnStats>& MutableColumns() {
    if (stats_.use_count() != 1) {
      stats_ = std::make_shared<std::vector<ColumnStats>>(*stats_);
    } else {
      std::atomic_thread_fence(std::memory_order_acquire);
    }
    return *stats_;
  }
  std::shared_ptr<std::vector<ColumnStats>> stats_ =
      std::make_shared<std::vector<ColumnStats>>();
  std::shared_ptr<const RowSampleData> row_sample_;
  std::shared_ptr<const std::vector<stats::FunctionalDependencyStat>>
      functional_deps_;
  std::shared_ptr<const std::vector<ExtendedStatEntry>> extended_stats_;
  std::optional<PhysicalTableStats> physical_stats_;
  std::shared_ptr<const std::vector<IndexStats>> index_stats_;
  uint64_t layout_generation_{0};
  int64_t analyzed_at_ms_{0};
  uint64_t modification_count_{0};
  uint64_t deleted_modification_count_{0};
  std::optional<uint64_t> unanalyzed_delta_upper_;
  double sample_rate_{0.0};
  bool is_measured_{false};
  bool is_sampled_{false};
};

// Incremental row-at-a-time statistics builder using the same collector and
// reservoir logic as TableStatistics::Update.
class StreamingStatsCollector {
 public:
  explicit StreamingStatsCollector(const Schema& schema);
  ~StreamingStatsCollector();
  StreamingStatsCollector(const StreamingStatsCollector&) = delete;
  StreamingStatsCollector& operator=(const StreamingStatsCollector&) = delete;
  StreamingStatsCollector(StreamingStatsCollector&&) noexcept;
  StreamingStatsCollector& operator=(StreamingStatsCollector&&) noexcept;

  void AddRow(const Row& row);
  void BeginRow();
  void EndRow();
  void AddNull(slot_t col);
  void AddInt(slot_t col, int64_t val, bool is_unsigned = false);
  void AddDouble(slot_t col, double val);
  void AddTimestamp(slot_t col, TimestampValue val);
  void AddNumeric(slot_t col, const Numeric128& val);
  void AddVarChar(slot_t col, std::string_view val, bool is_json = false);

  struct SamplePick {
    size_t row_offset{0};
    size_t slot{0};
    uint64_t phys_ord{0};
  };

  // Column-major batch ingestion with exact parity against AddRow /
  // BeginRow+Add*+EndRow. Distinct columns may be fed concurrently from
  // separate threads provided each column is fed in strict physical row order
  // and `RefreshBudget()` / `AddRow()` / `BeginRow()` / `EndRow()` are not
  // executing concurrently. Call `RefreshBudget()` serially before/after a
  // parallel batch.
  void AddIntBlock(slot_t col, std::span<const int64_t> vals,
                   const uint8_t* nulls = nullptr, bool is_unsigned = false);
  void AddDoubleBlock(slot_t col, std::span<const double> vals,
                      const uint8_t* nulls = nullptr);
  void AddVarCharBlock(slot_t col, const char* bytes,
                       std::span<const uint32_t> ends,
                       const uint8_t* nulls = nullptr, bool is_json = false);

  // Advances `RowCount()` and the deterministic Algorithm L row reservoir by
  // `rows` rows, appending selected entries in ascending `row_offset` order.
  // Disjoint from per-column `Add*Block` calls; callers must apply every pick
  // via `StoreRowSample` in ascending order before calling again.
  void AdvanceRowSample(size_t rows, std::vector<SamplePick>* picks);
  void StoreRowSample(size_t slot, uint64_t phys_ord, Row row);

  [[nodiscard]] bool HasAutoExtendedStats() const noexcept;
  // Feeds only auto extended stats (conditional LpNorms / CS2) for one
  // full-width row; disjoint from `Add*Block` and `AdvanceRowSample`.
  void AddAutoExtendedRow(const Row& row);
  // Flushes pending row state and syncs memory budget tracking (serial only).
  void RefreshBudget();

  [[nodiscard]] uint64_t RowCount() const noexcept;
  [[nodiscard]] bool BudgetExceeded() const noexcept;
  [[nodiscard]] bool HasVectorColumns() const noexcept;
  [[nodiscard]] std::vector<ColumnStats> FinishStats() const;
  [[nodiscard]] std::string FinishEncoded() const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

struct TlcsStatsBundle {
  std::vector<ColumnStats> columns;
  std::shared_ptr<const RowSampleData> row_sample;
  std::shared_ptr<const std::vector<stats::FunctionalDependencyStat>>
      functional_deps;
  std::shared_ptr<const std::vector<ExtendedStatEntry>> extended_stats;
  bool is_measured{true};
  bool is_sampled{false};  // Rejected with kInvalidArgument by EncodeTlcsStats.
};

// Stats v9 codecs (ADR-0011): TLSTMET9, TLSTFD09, TLSTSMP9, TLSTEXT9, shared by
// Database catalog persistence and TLCSST09.
[[nodiscard]] StatusOr<std::string> EncodeStatsMetaV9(
    const StatisticsMetaV9& meta);
[[nodiscard]] StatusOr<StatisticsMetaV9> DecodeStatsMetaV9(
    std::string_view encoded);
[[nodiscard]] StatusOr<std::string> EncodeFunctionalDepsV9(
    const std::vector<stats::FunctionalDependencyStat>& fds,
    size_t column_count, bool table_is_sampled = false);
[[nodiscard]] StatusOr<std::vector<stats::FunctionalDependencyStat>>
DecodeFunctionalDepsV9(std::string_view encoded, size_t column_count,
                       bool table_is_sampled = false);
[[nodiscard]] StatusOr<std::vector<std::string>> EncodeRowSampleChunksV9(
    const RowSampleData& sample, size_t column_count);
[[nodiscard]] Status DecodeRowSampleChunkV9(
    std::string_view encoded, std::span<const StatsColumnSpec> expected_cols,
    RowSampleData* out);
[[nodiscard]] StatusOr<std::string> EncodeExtendedStatV9(
    const ExtendedStatEntry& entry, std::span<const StatsColumnSpec> cols,
    uint64_t row_count, bool table_is_sampled = false);
[[nodiscard]] StatusOr<ExtendedStatEntry> DecodeExtendedStatV9(
    std::string_view encoded, std::span<const StatsColumnSpec> cols,
    uint64_t row_count, bool table_is_sampled = false);

// Charikar et al. (PODS 2000) GEE NDV estimator for block-sampled columns,
// scaling reservoir singleton counts up to the scanned block-sample domain
// (`scanned_non_null`) so `observed` (from HLL over all sampled blocks) and
// `f_1` share the same sample scale before multiplying by `sqrt(pop_scale)-1`.
[[nodiscard]] size_t EstimateBlockSampledGeeNdv(
    size_t scanned_non_null, size_t population_non_null, double pop_scale,
    size_t hll_estimate, size_t reservoir_rows, size_t reservoir_distinct,
    size_t reservoir_singletons, size_t reservoir_exact_repeats) noexcept;

// Encode/decode the TLCSST09 stats blob stored in the TLCS directory.
// EncodeTlcsStats forbids sampled bundles (returns kInvalidArgument).
// DecodeTlcsStatsV9 verifies trailing CRC32C + exact EOF and fails closed with
// Status::kCorrupt.
[[nodiscard]] StatusOr<std::string> EncodeTlcsStats(
    const TlcsStatsBundle& bundle);
[[nodiscard]] StatusOr<TlcsStatsBundle> DecodeTlcsStatsV9(
    std::string_view encoded, size_t column_count);

}  // namespace tinylamb

#endif  // TINYLAMB_TABLE_STATISTICS_HPP
