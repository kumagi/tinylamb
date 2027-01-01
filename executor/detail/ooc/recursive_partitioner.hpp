/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_OOC_RECURSIVE_PARTITIONER_HPP
#define TINYLAMB_EXECUTOR_DETAIL_OOC_RECURSIVE_PARTITIONER_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "common/query_grant.hpp"
#include "common/spill/spill_store.hpp"
#include "common/status_or.hpp"
#include "expression/data_chunk.hpp"
#include "expression/jit.hpp"
#include "expression/tile_view.hpp"
#include "page/row_position.hpp"
#include "type/row.hpp"

namespace tinylamb {

struct PartitionLeaf {
  bool in_memory{false};
  bool columnar{false};
  std::vector<Row> memory_rows;
  std::shared_ptr<TileArena> memory_arena;
  std::vector<TileView> memory_tiles;
  SpillSegmentId segment_id{kInvalidSpillSegmentId};
  uint64_t row_count{0};
  uint64_t estimated_bytes{0};
  uint32_t depth{0};
  bool skew_fallback{false};
  uint32_t root_bucket{0};
  bool has_root_bucket{false};
  uint32_t producer_id{0};
  uint8_t root_fanout_bits{0};
  int32_t cache_index{-1};
};

// RAII owner for PartitionLeaf segments from RecursivePartitioner.
class PartitionLeafSet {
 public:
  explicit PartitionLeafSet(SpillStore* store = nullptr)
      : store_(store),
        store_alive_(store != nullptr ? store->LifetimeToken()
                                      : SpillStore::LifetimeTokenHandle{}) {}
  ~PartitionLeafSet() { DropAll(); }

  PartitionLeafSet(const PartitionLeafSet&) = delete;
  PartitionLeafSet& operator=(const PartitionLeafSet&) = delete;
  PartitionLeafSet(PartitionLeafSet&& other) noexcept;
  PartitionLeafSet& operator=(PartitionLeafSet&& other) noexcept;

  void DropLeaf(size_t index) noexcept;
  void DropAll() noexcept;
  [[nodiscard]] StatusOr<int32_t> AdoptGrantCache(
      QueryMemoryGrant::LocalBatchCache&& cache);
  [[nodiscard]] Status AdoptFrom(PartitionLeafSet&& other);

  std::vector<PartitionLeaf> leaves;

 private:
  friend class RecursivePartitioner;
  SpillStore* store_{nullptr};
  SpillStore::LifetimeTokenHandle store_alive_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;
  std::vector<QueryMemoryGrant::LocalBatchCache> adopted_caches_;
};

// Grace-style recursive radix hash partitioner (`ooca-v2.md` §5.2).
class RecursivePartitioner {
 public:
  struct Options {
    SpillStore* spill_store{nullptr};
    size_t memory_budget_bytes{16ULL << 20};
    QueryMemoryGrant* grant{nullptr};
    uint32_t max_depth{8};
    bool force_spill{false};
    uint32_t fixed_root_fanout_bits{0};
    uint32_t initial_bit_offset{0};
    uint32_t producer_id{0};
    bool report_skew_fallback_telemetry{true};
  };

  using RowHashFn = std::function<uint64_t(const Row&)>;
  using TileHashFn = std::function<void(const TileView&, uint64_t*)>;

  RecursivePartitioner(Options options, RowHashFn hash_fn);
  RecursivePartitioner(Options options, TileHashFn tile_hash_fn);
  ~RecursivePartitioner();

  RecursivePartitioner(const RecursivePartitioner&) = delete;
  RecursivePartitioner& operator=(const RecursivePartitioner&) = delete;
  RecursivePartitioner(RecursivePartitioner&&) = delete;
  RecursivePartitioner& operator=(RecursivePartitioner&&) = delete;

  [[nodiscard]] static uint32_t ComputeFanoutBits(
      size_t budget_bytes, size_t* writer_buf_bytes_out) noexcept;
  [[nodiscard]] static uint32_t RadixBucket(uint64_t hash, uint32_t depth,
                                            uint32_t fanout_bits) noexcept;
  [[nodiscard]] static uint32_t RadixBucketAtOffset(
      uint64_t hash, uint64_t bit_offset, uint32_t fanout_bits) noexcept;

  [[nodiscard]] Status AddRow(const Row& row);
  [[nodiscard]] Status AddRow(Row&& row);
  [[nodiscard]] Status AddTile(const TileView& tile);
  [[nodiscard]] Status AddTile(const TileView& tile,
                               std::span<const uint64_t> hashes);
  [[nodiscard]] Status FlushStagedTiles();
  [[nodiscard]] Status Finalize(PartitionLeafSet* result_out);
  [[nodiscard]] static Status ReadLeafRows(
      SpillStore* store, const PartitionLeaf& leaf,
      const std::function<Status(Row&&)>& on_row,
      size_t reader_buf_bytes = SpillStore::kBlockSize);
  [[nodiscard]] static Status ReadLeafTiles(
      SpillStore* store, const PartitionLeaf& leaf,
      const std::function<Status(TileView&&)>& on_tile,
      size_t reader_buf_bytes = SpillStore::kBlockSize,
      QueryMemoryGrant* grant = nullptr);

  void Reset() noexcept;

  [[nodiscard]] bool Spilled() const noexcept { return spilled_; }
  [[nodiscard]] bool IsRowMode() const noexcept {
    return input_mode_ == InputMode::kRow;
  }
  [[nodiscard]] bool IsTileMode() const noexcept {
    return input_mode_ == InputMode::kTile ||
           (input_mode_ == InputMode::kUnset &&
            static_cast<bool>(tile_hash_fn_));
  }
  [[nodiscard]] uint32_t MaxObservedDepth() const noexcept {
    return max_observed_depth_;
  }
  [[nodiscard]] uint32_t SkewFallbackCount() const noexcept {
    return skew_fallback_count_;
  }
  [[nodiscard]] uint64_t TotalRows() const noexcept { return total_rows_; }
  [[nodiscard]] uint64_t PeakMemoryBytes() const noexcept {
    return peak_mem_bytes_;
  }

 private:
  struct StagedTileChunk {
    TileView tile;
    size_t est_bytes{0};
  };

  struct TileStage {
    // Declared before `chunks` so TileViews are destroyed before their arena.
    std::optional<TileArena> arena;
    std::vector<StagedTileChunk> chunks;
    size_t col_count{0};
    uint32_t rows{0};
    size_t est_bytes{0};
    size_t charged_bytes{0};

    [[nodiscard]] bool Empty() const noexcept { return chunks.empty(); }
    void Clear() noexcept {
      std::vector<StagedTileChunk>().swap(chunks);
      if (arena.has_value()) {
        arena->ReleaseAll();
        arena.reset();
      }
      col_count = 0;
      rows = 0;
      est_bytes = 0;
      charged_bytes = 0;
    }
  };

  struct BucketWriter {
    std::unique_ptr<SpillSegmentWriter> writer;
    std::vector<Row> batch;
    size_t batch_bytes{0};
    size_t batch_reserved_bytes{0};
    TileStage tile_stage;
    uint64_t row_count{0};
    uint64_t estimated_bytes{0};
    Status failed_status{Status::kSuccess};
  };

  enum class InputMode : uint8_t {
    kUnset = 0,
    kRow = 1,
    kTile = 2,
  };

  struct PendingPartition {
    SpillSegmentId segment_id{kInvalidSpillSegmentId};
    uint64_t row_count{0};
    uint64_t estimated_bytes{0};
    uint64_t parent_bytes{0};
    uint32_t depth{0};
    uint32_t bit_offset{0};
    bool columnar{false};
    uint32_t root_bucket{0};
    bool has_root_bucket{false};
    uint8_t root_fanout_bits{0};
  };

  void InitGrantCache() noexcept;
  void InitSwcJit() noexcept;
  [[nodiscard]] size_t EffectiveBudgetBytes() const noexcept;
  [[nodiscard]] size_t BoundWriterBufferByGrant(
      size_t fanout, size_t writer_buf) const noexcept;
  [[nodiscard]] size_t EncodeScratchTrimThreshold(
      size_t writer_buf) const noexcept;
  void TrimEncodeScratch(std::string* scratch,
                         size_t writer_buf) const noexcept;
  void ComputeTileStageCaps(size_t fanout, size_t writer_buf,
                            size_t current_staged, size_t* per_bucket_cap_out,
                            size_t* total_cap_out) const noexcept;
  [[nodiscard]] Status FlushBucket(BucketWriter* bucket, std::string* scratch,
                                   size_t writer_buf);
  [[nodiscard]] Status FlushTileBucket(BucketWriter* bucket,
                                       std::string* scratch, size_t writer_buf,
                                       size_t retain_cap,
                                       size_t* total_stage_bytes,
                                       bool flush_writer_if_unreserved,
                                       bool release_arena,
                                       bool poison_on_error = true);
  [[nodiscard]] Status FlushAllTileBuckets(std::vector<BucketWriter>* writers,
                                           std::string* scratch,
                                           size_t writer_buf,
                                           size_t* total_stage_bytes,
                                           bool flush_writer_if_unreserved,
                                           bool release_arena,
                                           bool poison_on_error = true);
  [[nodiscard]] Status WriteRowToBucket(BucketWriter* bucket, Row&& row,
                                        size_t est_bytes, std::string* scratch,
                                        size_t writer_buf,
                                        bool flush_writer_if_unreserved);
  [[nodiscard]] Status TransitionToSpill();
  [[nodiscard]] Status TransitionTilesToSpill();
  [[nodiscard]] StatusOr<bool> TryBufferTileInMemory(const TileView& tile);
  // hash_fn_ / tile_hash_fn_ may throw; translate exceptions at the Status
  // boundary.
  [[nodiscard]] StatusOr<uint64_t> HashRow(const Row& row);
  [[nodiscard]] Status HashTile(const TileView& tile, uint64_t* out_hashes);
  [[nodiscard]] Status ScatterTileToBuckets(
      const TileView& tile, std::span<const uint64_t> hashes,
      uint32_t bit_offset, uint32_t fanout_bits, size_t writer_buf,
      std::vector<BucketWriter>* writers, std::string* scratch,
      size_t* total_stage_bytes, bool flush_writer_if_unreserved);
  [[nodiscard]] Status SplitOversizedPartition(
      const PendingPartition& part, uint32_t fanout_bits, size_t writer_buf,
      std::vector<PendingPartition>* children_out);
  [[nodiscard]] Status SplitOversizedTilePartition(
      const PendingPartition& part, uint32_t fanout_bits, size_t writer_buf,
      std::vector<PendingPartition>* children_out);
  void CleanupInternal() noexcept;
  void FlushPeakMemoryMetric() noexcept;

  Options options_;
  SpillStore::LifetimeTokenHandle store_alive_;
  RowHashFn hash_fn_;
  TileHashFn tile_hash_fn_;
  InputMode input_mode_{InputMode::kUnset};
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;
  bool swc_jit_enabled_{false};
  std::array<std::optional<JitSwcScatterStage>, 2> swc_jit_kernels_{};

  uint32_t root_fanout_bits_{4};
  size_t root_writer_buf_bytes_{0};
  size_t root_writer_reserved_bytes_{0};
  size_t root_tile_stage_bytes_{0};
  bool root_writers_unreserved_{false};
  std::string encode_scratch_;

  std::vector<Row> mem_rows_;
  std::shared_ptr<TileArena> mem_tile_arena_;
  std::vector<TileView> mem_tiles_;
  size_t mem_bytes_{0};
  size_t peak_mem_bytes_{0};
  size_t last_reported_peak_bytes_{0};
  uint64_t total_rows_{0};

  std::vector<BucketWriter> root_writers_;
  std::vector<PendingPartition> pending_partitions_;
  PartitionLeafSet completed_leaves_;
  uint32_t max_observed_depth_{0};
  uint32_t skew_fallback_count_{0};
  bool spilled_{false};
  bool finalization_started_{false};
  bool finalized_{false};
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_OOC_RECURSIVE_PARTITIONER_HPP
