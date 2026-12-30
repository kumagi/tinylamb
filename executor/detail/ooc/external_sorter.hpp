/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_OOC_EXTERNAL_SORTER_HPP
#define TINYLAMB_EXECUTOR_DETAIL_OOC_EXTERNAL_SORTER_HPP

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "common/query_grant.hpp"
#include "common/spill/spill_store.hpp"
#include "common/status_or.hpp"
#include "expression/data_chunk.hpp"
#include "expression/state_ir.hpp"
#include "expression/tile_view.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"
#include "type/row_block_codec.hpp"

namespace tinylamb {

class JitInt64Kernels;

struct OocSortKey {
  slot_t column_index{0};
  bool ascending{true};
  std::optional<bool> nulls_first{std::nullopt};
  Collation collation{Collation::kNone};
  // Skip ORDER BY mixed-collation validation and compare VARCHAR, including
  // text nested in STRUCT/ARRAY, by raw bytes (for CanonicalDistinctValue
  // keys).
  bool ignore_collation_tags{false};
  // Fold each (possibly nested) VARCHAR iff its own tag is kCaseInsensitive.
  bool fold_ci_values{false};
};

// Batch-updated provisional K-th threshold loosely shared across Top-N
// workers (`wave_e_design.md` §2.2 R7c). Workers read a cached local snapshot
// and refresh only when Version() advances — no per-row shared atomics.
// Rejection is always strict (`cmp > 0`) so WITH TIES keeps boundary peers
// and non-ties respect the tie-breaker key.
class SharedTopKFence {
 public:
  SharedTopKFence(std::vector<OocSortKey> keys, size_t sql_key_count,
                  size_t fence_k, bool with_ties);

  [[nodiscard]] size_t FenceK() const noexcept { return fence_k_; }
  [[nodiscard]] bool WithTies() const noexcept { return with_ties_; }
  [[nodiscard]] size_t KeyCount() const noexcept { return keys_.size(); }
  [[nodiscard]] uint64_t Version() const noexcept {
    return version_.load(std::memory_order_acquire);
  }
  void CopySnapshot(uint64_t* version_out, bool* has_out,
                    std::vector<Value>* values_out) const noexcept;
  void MaybeTighten(const Row& candidate) noexcept;

 private:
  std::vector<OocSortKey> keys_;
  std::vector<SortKeyOrder> key_orders_;
  size_t fence_k_{0};
  bool with_ties_{false};
  std::atomic<uint64_t> version_{0};
  mutable std::mutex mu_;
  bool has_fence_{false};
  std::vector<Value> fence_values_;
};

// Bounded-memory external K-way merge sorter and Top-N operator (`ooca-v2.md`
// §5.2).
class ExternalSorter {
 public:
  struct Options {
    SpillStore* spill_store{nullptr};
    size_t memory_budget_bytes{16ULL << 20};
    QueryMemoryGrant* grant{nullptr};
    std::vector<OocSortKey> keys;
    std::optional<size_t> limit;
    bool force_spill{false};
    // Set false when caller already holds an ActiveConsumerGuard.
    bool register_consumer_guard{true};
    // Optional shared atomic counter enforcing memory_budget_bytes across
    // concurrent ExternalSorter instances (and sibling tuple buffers) even
    // when grant is unlimited or larger than memory_budget_bytes.
    std::shared_ptr<std::atomic<size_t>> shared_op_bytes;
    // Optional refill overrides (0 = default heuristic).
    size_t grant_refill_bytes{0};
    size_t shared_op_refill_bytes{0};
    // Optional per-worker budget bounds when multiple ExternalSorter instances
    // share `shared_op_bytes` (0 = EffectiveBudgetBytes()).
    // - `merge_budget_bytes` caps ComputeMergeGeometry / run-sort scratch so
    //   parallel merges do not size O(dop * op).
    // - `min_worker_budget_bytes` lets a starved late worker retain a small
    //   run buffer instead of emitting single-row runs.
    size_t merge_budget_bytes{0};
    size_t min_worker_budget_bytes{0};
    // When true and a limited grant is attached (with no global op override),
    // follow min(wave_share, grant->OperatorBudgetBytes()) dynamically instead
    // of clamping to the initial memory_budget_bytes snapshot.
    bool follow_grant_budget{false};
    // Wave snapshot from PipelineContext (used when follow_grant_budget is true
    // and wave_stage_count > 0) so EffectiveBudgetBytes and grant growth match
    // PipelineContext::LiveWaveShare() / TryGrowOperatorBudget().
    size_t wave_stage_count{0};
    size_t wave_start_used{0};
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
  [[nodiscard]] Status AddTile(const TileView& tile);
  [[nodiscard]] bool ShouldSkipTopKChunkRow(
      const DataChunk& chunk, size_t row_idx,
      size_t sql_key_count) const noexcept;
  [[nodiscard]] bool ShouldSkipTopKTileRow(const TileView& tile,
                                           uint32_t row_idx,
                                           size_t sql_key_count) const noexcept;
  // Returns true when either the shared Top-K fence or an in-memory limit heap
  // with an ascending tie-breaker is currently active for `sql_key_count`.
  [[nodiscard]] bool HasActiveTopKFence(size_t sql_key_count) const noexcept;
  // Extracts K15 `JitSortKeySpec`s for `tile` if all `sql_key_count` key
  // columns match the K15 fence contract (`kFlat`/`kConst`, `Collation::kNone`,
  // supported physical types). Does not compile or allocate.
  [[nodiscard]] bool ExtractTopKFenceSortSpecs(
      const TileView& tile, size_t sql_key_count,
      std::array<JitSortKeySpec, kMaxSortStageKeys>* specs_out) const noexcept;
  // Batch K15 Top-N fence filter over `tile`. Returns `true` and fills
  // `surviving_rows_out` with 0-based logical row indices that must NOT be
  // rejected when the fence is active and keys fit K15; returns `false`
  // otherwise (caller falls back to `ShouldSkipTopKTileRow`). Uses `sort_jit`
  // only when non-null and matching the extracted specs/layout; otherwise uses
  // Tier C0.
  [[nodiscard]] StatusOr<bool> FilterTopKTile(
      const TileView& tile, size_t sql_key_count,
      std::vector<uint32_t>* surviving_rows_out,
      const JitInt64Kernels* sort_jit = nullptr,
      std::span<const JitSortKeySpec> sort_jit_keys = {});
  void RecordSkippedRow() noexcept { ++total_rows_; }
  void RecordSkippedRows(size_t count) noexcept { total_rows_ += count; }
  void SetSharedTopKFence(std::shared_ptr<SharedTopKFence> fence) noexcept;
  void RefreshSharedTopKFence() noexcept;
  void PublishSharedTopKFence() noexcept;

  [[nodiscard]] Status ForceSpillCurrentRun();
  [[nodiscard]] Status Finish();
  [[nodiscard]] StatusOr<bool> NextRow(Row* row_out);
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
  [[nodiscard]] std::span<const SortKeyOrder> KeyOrders() const noexcept {
    return key_orders_;
  }
  // Merges pre-observed collation domains into `key_orders_` starting at
  // `offset` (e.g. when draining a bounded Top-K state that already evicted
  // earlier rows).
  [[nodiscard]] Status MergeKeyOrders(std::span<const SortKeyOrder> orders,
                                      size_t offset = 0);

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
    std::optional<Row> pushback_row;
    bool eof{false};
    uint64_t key0_preview{0};
    uint8_t key0_null_rank{1};  // 0 = NULLS FIRST, 1 = non-NULL, 2 = NULLS LAST
    uint8_t key0_kind{0};       // 0 = unsupported/none, 1..7 = PreviewKind
    std::vector<Value> key_cells;
    std::vector<uint8_t> key_present;  // 1 = cells[i] valid for this row
  };

  struct LoserMerge;
  struct SortStageCache;

  [[nodiscard]] size_t EffectiveBudgetBytes() const noexcept;
  [[nodiscard]] int CompareRows(const Row& lhs, const Row& rhs) const noexcept;
  [[nodiscard]] bool RowPrecedes(const Row& lhs,
                                 const Row& rhs) const noexcept {
    return CompareRows(lhs, rhs) < 0;
  }
  [[nodiscard]] bool StrictlyWorseThanLocalFence(const Row& row) const noexcept;
  [[nodiscard]] bool TrySortRowsPackedTwoKey(
      const std::vector<Row>& rows, std::vector<uint32_t>* order_out) const;
  void BuildSortedOrder(const std::vector<Row>& rows,
                        std::vector<uint32_t>* order_out);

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

  struct SharedOpBudgetCache {
    std::shared_ptr<std::atomic<size_t>> shared;
    size_t refill_bytes{0};
    size_t cached_bytes{0};
    size_t held_bytes{0};

    [[nodiscard]] bool Active(size_t budget) const noexcept {
      return shared != nullptr && budget > 0;
    }
    [[nodiscard]] bool Reserve(size_t bytes, size_t budget) noexcept;
    void Release(size_t bytes) noexcept;
    void FlushUnusedCache() noexcept;
    void ReleaseAll() noexcept;
  };

  Options options_;
  SpillStore::LifetimeTokenHandle spill_store_alive_;
  std::vector<SortKeyOrder> key_orders_;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;
  SharedOpBudgetCache op_budget_cache_;

  std::vector<Row> run_rows_;
  std::vector<uint32_t> in_mem_order_;
  size_t run_bytes_{0};
  bool in_limit_heap_{false};
  std::shared_ptr<SharedTopKFence> shared_fence_;
  uint64_t local_fence_version_{0};
  bool local_fence_has_{false};
  std::vector<Value> local_fence_values_;
  size_t last_fence_publish_rows_{0};
  bool local_heap_dirty_for_fence_{false};

  static constexpr size_t kMaxDictFenceCacheKeys = 8;
  struct DictFenceCacheEntry {
    uint64_t dict_id{0};
    uint64_t dict_gen{0};
    uint64_t fence_version{0};
    uint32_t lb{0};
    uint32_t ub{0};
    bool valid{false};
  };
  uint64_t heap_fence_gen_{1};
  mutable std::array<DictFenceCacheEntry, kMaxDictFenceCacheKeys>
      shared_dict_fence_cache_{};
  mutable std::array<DictFenceCacheEntry, kMaxDictFenceCacheKeys>
      heap_dict_fence_cache_{};

  std::vector<SpillSegmentId> run_segments_;
  std::vector<MergeStream> final_streams_;
  std::unique_ptr<LoserMerge> final_merge_;  // stream-idx loser tree
  std::unique_ptr<SortStageCache> sort_stage_cache_;
  std::vector<Value> key_refresh_cells_;
  std::vector<uint8_t> key_refresh_present_;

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
