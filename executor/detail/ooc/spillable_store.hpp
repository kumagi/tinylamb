/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_OOC_SPILLABLE_STORE_HPP
#define TINYLAMB_EXECUTOR_DETAIL_OOC_SPILLABLE_STORE_HPP

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "common/query_grant.hpp"
#include "common/spill/spill_store.hpp"
#include "common/status_or.hpp"
#include "expression/data_chunk.hpp"
#include "expression/tile_view.hpp"
#include "page/row_position.hpp"
#include "type/row.hpp"

namespace tinylamb {

// Budget-bounded batch container that stays in RAM until exceeding budget
// or forced spill, then streams into one SpillStore segment (single sequential
// cursor).
class SpillableStore {
 public:
  struct Options {
    SpillStore* spill_store{nullptr};
    size_t memory_budget_bytes{16ULL << 20};
    QueryMemoryGrant* grant{nullptr};
    size_t io_buffer_bytes{SpillStore::kBlockSize};
    bool force_spill{false};
    bool register_consumer_guard{true};
  };

  explicit SpillableStore(Options options);
  ~SpillableStore();

  SpillableStore(const SpillableStore&) = delete;
  SpillableStore& operator=(const SpillableStore&) = delete;
  SpillableStore(SpillableStore&&) = delete;
  SpillableStore& operator=(SpillableStore&&) = delete;

  [[nodiscard]] Status AppendChunk(const DataChunk& chunk);
  [[nodiscard]] Status AppendChunk(DataChunk&& chunk);
  [[nodiscard]] Status AppendTile(const TileView& tile);
  [[nodiscard]] Status AppendRow(const Row& row,
                                 RowPosition pos = RowPosition());

  [[nodiscard]] Status ForceSpill();
  [[nodiscard]] Status Seal();
  [[nodiscard]] Status ResetCursor();
  [[nodiscard]] StatusOr<bool> NextChunk(DataChunk* chunk_out);
  [[nodiscard]] StatusOr<bool> NextChunkView(const DataChunk** chunk_out,
                                             DataChunk* spill_scratch);
  // Reads the next batch into `tile_out` backed by caller-owned `arena`
  // (in-memory batches borrow via `NextChunkView` and spilled batches decode
  // directly via `ReadTile` without an intermediate DataChunk copy). Returns
  // `false` and resets `tile_out` at EOF.
  [[nodiscard]] StatusOr<bool> NextTile(TileArena& arena, TileView* tile_out);
  // Single-consumer cursor. Releases each batch as it is delivered and
  // resets the store after the last row. Cannot mix with rewindable reads.
  [[nodiscard]] Status DrainBatch(DataChunk* out, size_t max_rows);
  // Drains up to `max_rows` into `out` backed by `arena`. Releases the store's
  // in-memory reservation before populating `arena` to avoid double-charging.
  [[nodiscard]] Status DrainTile(TileArena& arena, TileView* out,
                                 size_t max_rows);
  void Reset() noexcept;

  [[nodiscard]] bool Spilled() const noexcept { return spilled_; }
  [[nodiscard]] bool Empty() const noexcept { return total_rows_ == 0; }
  [[nodiscard]] uint64_t RowCount() const noexcept { return total_rows_; }
  [[nodiscard]] uint64_t InMemoryBytes() const noexcept { return mem_bytes_; }
  [[nodiscard]] uint64_t PeakMemoryBytes() const noexcept {
    return peak_mem_bytes_;
  }
  [[nodiscard]] uint64_t SpilledBytes() const noexcept {
    return spilled_bytes_;
  }
  [[nodiscard]] SpillSegmentId SegmentId() const noexcept {
    return segment_id_;
  }

 private:
  template <typename ChunkRef>
  [[nodiscard]] Status AppendChunkImpl(ChunkRef&& chunk);
  template <typename ChunkRef>
  [[nodiscard]] Status AppendReadyChunk(ChunkRef&& chunk, size_t reserved);
  [[nodiscard]] size_t EffectiveBudgetBytes() const noexcept;
  [[nodiscard]] size_t EffectiveIoBufferBytes() const noexcept;
  [[nodiscard]] size_t StagingFlushBytes() const noexcept;
  [[nodiscard]] Status FlushStagingChunk();
  [[nodiscard]] Status TransitionToSpill();
  [[nodiscard]] Status FinishSpillWrite(uint64_t before, Status st);
  [[nodiscard]] Status SpillChunk(const DataChunk& chunk);
  [[nodiscard]] Status SpillTile(const TileView& tile);
  void TrimCodecScratch();
  void SyncCodecScratchCharge() noexcept;
  void ReleaseCodecScratch() noexcept;

  Options options_;
  SpillStore::LifetimeTokenHandle spill_store_alive_;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;

  std::vector<DataChunk> mem_chunks_;
  DataChunk staging_chunk_;
  size_t staging_bytes_{0};
  size_t staging_reserved_bytes_{0};
  size_t mem_bytes_{0};
  size_t mem_chunks_cap_reserved_bytes_{0};
  size_t scratch_reserved_bytes_{0};
  size_t peak_mem_bytes_{0};
  uint64_t spilled_bytes_{0};
  uint64_t total_rows_{0};

  bool spilled_{false};
  bool sealed_{false};
  Status failure_status_{Status::kSuccess};
  std::unique_ptr<SpillSegmentWriter> writer_;
  SpillSegmentId segment_id_{kInvalidSpillSegmentId};
  std::string scratch_codec_;

  // Sequential read cursor state:
  std::unique_ptr<SpillSegmentReader> reader_;
  size_t mem_cursor_idx_{0};
  bool draining_{false};
  size_t drain_offset_{0};
  [[nodiscard]] StatusOr<bool> ReadNextChunk(DataChunk* chunk_out);
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_OOC_SPILLABLE_STORE_HPP
