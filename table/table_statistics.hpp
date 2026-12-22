/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_TABLE_STATISTICS_HPP
#define TINYLAMB_TABLE_STATISTICS_HPP

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <iosfwd>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "expression/expression.hpp"
#include "table/stats/extended_stats.hpp"
#include "table/stats/hll_sketch.hpp"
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
inline constexpr size_t kBoundaryValueCount = 5;
inline constexpr size_t kMostCommonValueCount = 100;
inline constexpr size_t kMaxStatisticsColumns = 4096;
inline constexpr size_t kMaxFunctionalDeps = 128;
inline constexpr size_t kMaxRowSampleRows = 2048;
inline constexpr size_t kMaxRowSampleChunkBytes = size_t{256} << 10;
inline constexpr size_t kMaxRowSampleTotalBytes = size_t{1} << 20;
inline constexpr size_t kMaxRowSampleChunks = 8;

// Stats v8 wire-format magic tags (ADR-0011: fail closed on mismatch).
inline constexpr uint64_t kStatsMetaMagicV8 =
    0x544C53544D455438ULL;  // "TLSTMET8"
inline constexpr uint64_t kStatsColMagicV8 =
    0x544C5354434F4C38ULL;  // "TLSTCOL8"
inline constexpr uint64_t kStatsFdMagicV8 =
    0x544C535446443038ULL;  // "TLSTFD08"
inline constexpr uint64_t kStatsSampleMagicV8 =
    0x544C5354534D5038ULL;  // "TLSTSMP8"
inline constexpr uint64_t kTlcsStatsMagicV8 =
    0x544C435353543038ULL;  // "TLCSST08"

struct ValueFrequency {
  Value value;
  // In lowest/highest boundary lists, count == 0 denotes a synthetic
  // value-only bound with unknown frequency (Stats v8 sentinel; skipped by
  // exact-frequency lookups in EstimateEqual/EstimateRange/EstimateNaNCount).
  size_t count{0};
  bool truncated{false};

  bool operator==(const ValueFrequency&) const = default;
  friend Encoder& operator<<(Encoder& encoder, const ValueFrequency& frequency);
  friend Decoder& operator>>(Decoder& decoder, ValueFrequency& frequency);
};

// Equi-depth hybrid histogram bucket. In stats v8, bucket 0 covers
// [lower, upper] and buckets i >= 1 cover (lower, upper] (gap-free, disjoint
// from MCVs); `repeat_count` is the frequency of `upper` within the bucket.
struct HistogramBucket {
  Value lower;
  Value upper;
  size_t count{0};
  size_t distinct{0};
  size_t repeat_count{0};

  bool operator==(const HistogramBucket&) const = default;
  friend Encoder& operator<<(Encoder& encoder, const HistogramBucket& bucket);
  friend Decoder& operator>>(Decoder& decoder, HistogramBucket& bucket);
};

// Uniform reservoir row sample plus a per-column truncation bitset so wide
// rows stay sampled without width bias while predicates touching truncated
// columns decline sample evaluation.
struct RowSampleData {
  std::vector<Row> rows;
  std::vector<uint8_t> truncated_col_mask;

  [[nodiscard]] bool IsColumnTruncated(size_t col) const noexcept {
    const size_t byte = col >> 3U;
    return byte < truncated_col_mask.size() &&
           (truncated_col_mask[byte] &
            static_cast<uint8_t>(1U << (col & 7U))) != 0;
  }
  void MarkColumnTruncated(size_t col) {
    const size_t byte = col >> 3U;
    if (byte >= truncated_col_mask.size()) {
      truncated_col_mask.resize(byte + 1, 0);
    }
    truncated_col_mask[byte] |= static_cast<uint8_t>(1U << (col & 7U));
  }
  void NormalizeMask() noexcept {
    while (!truncated_col_mask.empty() && truncated_col_mask.back() == 0) {
      truncated_col_mask.pop_back();
    }
  }
  [[nodiscard]] bool Empty() const noexcept { return rows.empty(); }
  bool operator==(const RowSampleData& other) const {
    if (rows != other.rows) {
      return false;
    }
    const size_t n = truncated_col_mask.size() > other.truncated_col_mask.size()
                         ? truncated_col_mask.size()
                         : other.truncated_col_mask.size();
    for (size_t i = 0; i < n; ++i) {
      const uint8_t a =
          i < truncated_col_mask.size() ? truncated_col_mask[i] : uint8_t{0};
      const uint8_t b = i < other.truncated_col_mask.size()
                            ? other.truncated_col_mask[i]
                            : uint8_t{0};
      if (a != b) {
        return false;
      }
    }
    return true;
  }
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
  [[nodiscard]] size_t Distinct() const { return distinct_count_; }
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
  void ClearLayoutProofs() noexcept {
    is_non_decreasing_ = false;
    norms_exact_upper_ = false;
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
  // LpBound (SIGMOD 2025) degree norms.
  [[nodiscard]] double DegreeL2Norm() const;
  [[nodiscard]] double DegreeLinfNorm() const;
  [[nodiscard]] bool NormsExactUpper() const { return norms_exact_upper_; }
  [[nodiscard]] double AvgWidthBytes() const { return avg_width_bytes_; }
  [[nodiscard]] uint8_t CollationId() const { return collation_; }
  [[nodiscard]] double EstimateRange(const std::optional<Value>& lower,
                                     bool lower_inclusive,
                                     const std::optional<Value>& upper,
                                     bool upper_inclusive) const;

  [[nodiscard]] size_t EstimatedMemoryBytes() const noexcept;

  ColumnStats& operator*=(double multiplier);
  bool operator==(const ColumnStats& other) const;

  friend Encoder& operator<<(Encoder& encoder, const ColumnStats& stats);
  friend Decoder& operator>>(Decoder& decoder, ColumnStats& stats);
  friend std::optional<TlcsStatsBundle> DecodeTlcsStats(
      std::string_view encoded, size_t column_count);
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
  size_t distinct_count_{0};
  size_t base_domain_ndv_{0};
  std::shared_ptr<ColumnDistribution> dist_;
  double dist_scale_{1.0};
  double correlation_{0.0};
  double degree_l2_norm_{0.0};
  double degree_linf_norm_{0.0};
  double avg_width_bytes_{0.0};
  uint8_t collation_{0};
  bool is_measured_{false};
  bool is_non_decreasing_{false};
  bool has_truncated_values_{false};
  bool norms_exact_upper_{false};
  std::optional<VectorColumnStatistics> vector_stats_;
  std::shared_ptr<const stats::HllSketch> hll_;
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
                QueryMemoryGrant* grant = nullptr);

  // Inverse selectivity kept for the existing Plan API. A return value of 10
  // means that approximately one tenth of the input rows survive.
  [[nodiscard]] double ReductionFactor(const Schema& schema,
                                       const Expression& predicate) const;
  [[nodiscard]] double EstimateSelectivity(const Schema& schema,
                                           const Expression& predicate) const;

  [[nodiscard]] size_t Rows() const { return row_count_; }
  [[nodiscard]] size_t Columns() const { return stats_->size(); }
  [[nodiscard]] bool IsMeasured() const noexcept { return is_measured_; }
  // Clears layout_generation_ and per-column physical-order / exact-norm proofs
  // (used when publishing snapshot statistics after concurrent DML).
  void ClearLayoutProofs();
  // Group cardinality with duplicate keys removed and exponential backoff
  // when no joint distribution has been measured. NULL is one group.
  [[nodiscard]] double EstimateDistinctRows(
      const std::vector<size_t>& columns) const;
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
  void SetAnalyzedAtMs(int64_t ms) { analyzed_at_ms_ = ms; }
  void SetModificationCount(uint64_t mods) { modification_count_ = mods; }
  [[nodiscard]] const std::vector<Row>* RowSample() const noexcept {
    return row_sample_ ? &row_sample_->rows : nullptr;
  }
  [[nodiscard]] const std::shared_ptr<const RowSampleData>& RowSampleDataPtr()
      const noexcept {
    return row_sample_;
  }
  [[nodiscard]] bool IsRowSampleColumnTruncated(size_t col) const noexcept {
    return row_sample_ != nullptr && row_sample_->IsColumnTruncated(col);
  }
  void SetRowSampleForTesting(std::vector<Row> sample,
                              std::vector<uint8_t> truncated_col_mask = {}) {
    if (sample.empty()) {
      row_sample_.reset();
      return;
    }
    row_sample_ = std::make_shared<RowSampleData>(RowSampleData{
        .rows = std::move(sample),
        .truncated_col_mask = std::move(truncated_col_mask),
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
          functional_deps = nullptr);

  [[nodiscard]] size_t EstimatedMemoryBytes() const noexcept;

  friend std::ostream& operator<<(std::ostream& out,
                                  const TableStatistics& stats);

 private:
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
  uint64_t layout_generation_{0};
  int64_t analyzed_at_ms_{0};
  uint64_t modification_count_{0};
  bool is_measured_{false};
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
  bool is_measured{true};
};

// Stats v8 codecs for functional dependencies (TLSTFD08) and chunked row
// samples (TLSTSMP8), shared by Database catalog persistence and TLCSST08.
[[nodiscard]] StatusOr<std::string> EncodeFunctionalDepsV8(
    const std::vector<stats::FunctionalDependencyStat>& fds,
    size_t column_count);
[[nodiscard]] StatusOr<std::vector<stats::FunctionalDependencyStat>>
DecodeFunctionalDepsV8(std::string_view encoded, size_t column_count);
[[nodiscard]] StatusOr<std::vector<std::string>> EncodeRowSampleChunksV8(
    const RowSampleData& sample, size_t column_count);
[[nodiscard]] Status DecodeRowSampleChunkV8(
    std::string_view encoded, size_t column_count,
    const std::vector<ValueType>& expected_types, RowSampleData* out);

// Charikar et al. (PODS 2000) GEE NDV estimator for block-sampled columns,
// scaling reservoir singleton counts up to the scanned block-sample domain
// (`scanned_non_null`) so `observed` (from HLL over all sampled blocks) and
// `f_1` share the same sample scale before multiplying by `sqrt(pop_scale)-1`.
[[nodiscard]] size_t EstimateBlockSampledGeeNdv(
    size_t scanned_non_null, size_t population_non_null, double pop_scale,
    size_t hll_estimate, size_t reservoir_rows, size_t reservoir_distinct,
    size_t reservoir_singletons, size_t reservoir_exact_repeats) noexcept;

// Encode/decode the TLCSST08 stats blob stored in the TLCS directory.
[[nodiscard]] StatusOr<std::string> EncodeTlcsStats(
    const TlcsStatsBundle& bundle);
[[nodiscard]] std::optional<TlcsStatsBundle> DecodeTlcsStats(
    std::string_view encoded, size_t column_count);

}  // namespace tinylamb

#endif  // TINYLAMB_TABLE_STATISTICS_HPP
