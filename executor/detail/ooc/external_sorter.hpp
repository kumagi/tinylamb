/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_OOC_EXTERNAL_SORTER_HPP
#define TINYLAMB_EXECUTOR_DETAIL_OOC_EXTERNAL_SORTER_HPP

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "common/query_grant.hpp"
#include "common/spill/spill_store.hpp"
#include "common/status_or.hpp"
#include "executor/data_chunk.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"
#include "type/row_block_codec.hpp"

namespace tinylamb {

struct OocSortKey {
  slot_t column_index{0};
  bool ascending{true};
  std::optional<bool> nulls_first{std::nullopt};
  Collation collation{Collation::kNone};
  // When true, skip ORDER BY mixed-collation validation and compare
  // non-interval VARCHAR values by raw bytes regardless of collation tag.
  // Used by internal GROUP BY / DISTINCT skew sorters whose keys are already
  // canonicalized via CanonicalDistinctValue (folded CI + binary byte peers).
  bool ignore_collation_tags{false};
  // When true (with or without ignore_collation_tags), skip mixed-collation
  // validation and fold each non-interval VARCHAR value iff its own collation
  // tag is Collation::kCaseInsensitive before byte comparison, matching
  // CanonicalDistinctValue without duplicating payload columns.
  bool fold_ci_values{false};
};

// Bounded-memory external K-way merge sorter and Top-N operator over `Row`s
// (`ooca-v2.md` §5.2, ADR 0005 / ADR 0006).
//
// - Keeps purely in-memory sort / Top-N max-heap when inputs fit within
//   `memory_budget_bytes` and forced spill (`options_.force_spill` /
//   `ProcessMemoryBudget::Global().AlwaysSpillEnabled()`) is disabled
//   (0 SpillStore FDs, zero spill overhead).
// - Spills sorted runs framed via `WriteRowBlock` when exceeding budget or
//   when forced spill is enabled, then performs multi-pass K-way merges
//   keeping active reader/writer buffers inside budget and immediately
//   dropping consumed source runs for block reuse.
class ExternalSorter {
 public:
  struct Options {
    SpillStore* spill_store{nullptr};
    size_t memory_budget_bytes{16ULL << 20};
    QueryMemoryGrant* grant{nullptr};
    std::vector<OocSortKey> keys;
    std::optional<size_t> limit;
    bool force_spill{false};
    // When false, the caller (e.g. OocSortSink) already holds an
    // ActiveConsumerGuard for this operator and ExternalSorter does not
    // register a second guard that would double-count active consumers.
    bool register_consumer_guard{true};
  };

  explicit ExternalSorter(Options options);
  ~ExternalSorter();

  ExternalSorter(const ExternalSorter&) = delete;
  ExternalSorter& operator=(const ExternalSorter&) = delete;
  ExternalSorter(ExternalSorter&&) = delete;
  ExternalSorter& operator=(ExternalSorter&&) = delete;

  [[nodiscard]] Status AddRow(const Row& row);
  [[nodiscard]] Status AddRow(Row&& row);
  [[nodiscard]] Status AddChunk(const DataChunk& chunk);
  // Pre-checks whether row `row_idx` in `chunk` cannot enter the active
  // Top-K heap (`!RowPrecedes(row, heap_root)`), letting callers skip
  // materializing `chunk.RowAt(row_idx)` when all SQL keys are direct slots
  // followed by an ascending sequence tie-breaker.
  [[nodiscard]] bool ShouldSkipTopKChunkRow(
      const DataChunk& chunk, size_t row_idx,
      size_t sql_key_count) const noexcept;
  void RecordSkippedRow() noexcept { ++total_rows_; }

  // Cooperatively flushes buffered in-memory rows to a sorted spill run and
  // releases unused grant headroom (used by PipelineSink::OnSpillRequested).
  [[nodiscard]] Status ForceSpillCurrentRun();

  // Completes input phase, flushes any remaining run, and reduces spilled runs
  // via intermediate merge passes until a single streaming K-way pass can
  // emit directly into `NextRow`/`NextChunk`.
  [[nodiscard]] Status Finish();

  // Streams sorted output rows. Must be called after `Finish()`.
  [[nodiscard]] StatusOr<bool> NextRow(Row* row_out);
  [[nodiscard]] StatusOr<bool> NextChunk(DataChunk* chunk_out,
                                         size_t max_rows = kDefaultVectorSize);

  // Clears accumulated rows/runs and statistics so the sorter can be reused
  // for a new input. Construction-time `Options` are intentionally retained:
  // in particular a `limit` cannot be cleared here, so a sorter built with a
  // Top-N limit keeps applying it after Reset(). Rebuild the sorter for a
  // limit-less pass.
  void Reset() noexcept;

  [[nodiscard]] bool Spilled() const noexcept { return spilled_; }
  [[nodiscard]] uint64_t TotalRows() const noexcept { return total_rows_; }
  [[nodiscard]] uint64_t PeakMemoryBytes() const noexcept {
    return peak_mem_bytes_;
  }
  [[nodiscard]] uint64_t SpilledBytes() const noexcept {
    return spilled_bytes_;
  }
  [[nodiscard]] uint32_t RunCount() const noexcept { return run_count_; }
  [[nodiscard]] uint32_t MergePasses() const noexcept { return merge_passes_; }

 private:
  struct MergeStream {
    std::unique_ptr<SpillSegmentReader> reader;
    DataChunk chunk_buf;
    size_t chunk_row_idx{0};
    std::vector<Row> row_buf;
    size_t row_buf_idx{0};
    std::string decode_scratch;
    Row current_row;
    bool has_row{false};
    // Preserves a row decoded from the active block if `RefreshStreamKey` fails
    // so a retry can re-emit `current_row` without dropping the next row.
    std::optional<Row> pushback_row;
    bool eof{false};
    // Normalized 8-byte memcomparable prefix of key 0 (`OOC-06`) so most loser
    // tree comparisons resolve in a single integer compare without inspecting
    // `Value` variants or dereferencing strings.
    uint64_t key0_preview{0};
    uint8_t key0_null_rank{1};  // 0 = NULLS FIRST, 1 = non-NULL, 2 = NULLS LAST
    uint8_t key0_kind{0};       // 0 = unsupported/none, 1..7 = PreviewKind
    // P34/61: owned copy of the current row's key columns (deep Value
    // copies; a copied VarChar materializes its data, so scratch reuse
    // cannot dangle).  The K-way merge compares these compact, contiguous
    // cells instead of chasing Row -> values_ -> Value per comparison.
    std::vector<Value> key_cells;
    std::vector<uint8_t> key_present;  // 1 = cells[i] valid for this row
  };

  // P34/61: loser tree over the merge streams (memory.md §3.4).  Each pop
  // costs exactly ceil(log2 k) key comparisons (the binary heap did ~2 log2 k)
  // and compares cached key cells; equal keys break by stream index.
  struct LoserMerge;

  [[nodiscard]] size_t EffectiveBudgetBytes() const noexcept;
  [[nodiscard]] int CompareRows(const Row& lhs, const Row& rhs) const noexcept;
  [[nodiscard]] bool RowPrecedes(const Row& lhs,
                                 const Row& rhs) const noexcept {
    return CompareRows(lhs, rhs) < 0;
  }
  [[nodiscard]] bool TrySortRowsPackedTwoKey(
      const std::vector<Row>& rows, std::vector<uint32_t>* order_out) const;
  void BuildSortedOrder(const std::vector<Row>& rows,
                        std::vector<uint32_t>* order_out) const;

  [[nodiscard]] Status FlushCurrentRun();
  [[nodiscard]] int CompareKeyCells(const MergeStream& lhs,
                                    const MergeStream& rhs) const noexcept;
  [[nodiscard]] Status RefreshStreamKey(MergeStream* stream) noexcept;
  [[nodiscard]] Status WriteSortedRun(std::vector<Row>* rows,
                                      SpillSegmentId* seg_out);
  [[nodiscard]] Status MergeRunGroup(std::span<const SpillSegmentId> inputs,
                                     size_t reader_buf_bytes,
                                     size_t writer_buf_bytes,
                                     SpillSegmentId* merged_out);
  [[nodiscard]] static Status AdvanceMergeStream(MergeStream* stream);
  [[nodiscard]] Status OpenFinalMergeStreams(size_t reader_buf_bytes);
  void ComputeMergeGeometry(size_t* merge_fan_in_out, size_t* reader_buf_out,
                            size_t* writer_buf_out) const noexcept;
  void ObservePeakMemory(size_t bytes) noexcept;
  void FlushPeakMemoryMetric() noexcept;
  void DropRunSegments() noexcept;

  Options options_;
  SpillStore::LifetimeTokenHandle spill_store_alive_;
  std::vector<SortKeyOrder> key_orders_;
  // Count this sorter as a live memory consumer for the query's grant, like
  // SpillableStore does, so ComputeEffectiveDop sees the whole query (#12699).
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;

  std::vector<Row> run_rows_;
  std::vector<uint32_t> in_mem_order_;
  size_t run_bytes_{0};
  bool in_limit_heap_{false};

  std::vector<SpillSegmentId> run_segments_;
  std::vector<MergeStream> final_streams_;
  std::unique_ptr<LoserMerge> final_merge_;  // stream-idx loser tree
  std::vector<Value> key_refresh_cells_;
  std::vector<uint8_t> key_refresh_present_;
  std::vector<Row> next_chunk_pushback_;
  size_t next_chunk_pushback_idx_{0};

  size_t in_mem_cursor_{0};
  uint64_t total_rows_{0};
  uint64_t emitted_rows_{0};
  uint64_t spilled_bytes_{0};
  size_t peak_mem_bytes_{0};
  size_t last_reported_peak_bytes_{0};
  uint32_t run_count_{0};
  uint32_t merge_passes_{0};
  bool spilled_{false};
  bool finished_{false};
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_OOC_EXTERNAL_SORTER_HPP
