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

#ifndef TINYLAMB_OUT_OF_LINE_STORE_HPP
#define TINYLAMB_OUT_OF_LINE_STORE_HPP

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <list>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "common/constants.hpp"
#include "common/flat_hash_map.hpp"
#include "common/memory_budget.hpp"
#include "common/status_or.hpp"
#include "type/out_of_line_ref.hpp"

namespace tinylamb {

// Separate I/O accounting counters for out-of-line values (see
// docs/out_of_line_storage.md).
struct OutOfLineIoStatsSnapshot {
  uint64_t logical_bytes_written{0};
  uint64_t wal_payload_bytes{0};
  uint64_t pending_spill_bytes{0};
  uint64_t initial_pack_bytes{0};
  uint64_t gc_relocated_bytes{0};
  uint64_t directory_bytes_written{0};
  uint64_t chunks_read{0};
  uint64_t bytes_read{0};
};

// Pin token keeping a generation's referenced blob segments alive on disk
// until all active readers / cursors / backups / Flock snapshots release it.
struct OutOfLineGenerationPin {
  std::vector<uint64_t> segment_ids;
};

struct OutOfLineGcResult {
  uint64_t live_values{0};
  uint64_t dead_values_removed{0};
  uint64_t segments_dropped_empty{0};
  uint64_t segments_compacted{0};
  uint64_t segments_inherited{0};
  uint64_t bytes_relocated{0};
  std::vector<uint64_t> reclaimable_segment_ids;
};

// Per-DB chunked immutable out-of-line value store backed by shared append-only
// segment files `<db>.blob.<segment_id>`.
//
// Locking rule (docs/lock_order.md):
//   `dir_mu_` is a leaf lock protecting directory maps and pin bookkeeping
//   only. It is NEVER held across page latches, WAL durability waits, segment
//   file I/O, or memory budget reclamation.
class OutOfLineStore {
 public:
  static constexpr uint32_t kFrameMagic = 0x46424C54U;  // "TLBF"
  static constexpr uint8_t kFrameVersion = 1;
  static constexpr size_t kFrameHeaderBytes =
      4 + 1 + OutOfLineValueId::kByteSize + 4 + 4;  // 29 bytes
  static constexpr size_t kFrameFooterBytes = 4;    // CRC32C
  static constexpr size_t kFrameOverheadBytes =
      kFrameHeaderBytes + kFrameFooterBytes;                // 33 bytes
  static constexpr uint32_t kDirectoryMagic = 0x444C4F54U;  // "TOLD"
  static constexpr uint32_t kDirectoryVersion = 1;
  static constexpr size_t kDefaultSegmentCapacity = size_t{128} << 20;  // 128M
  static constexpr size_t kDefaultGcMoveBudget = size_t{256} << 20;     // 256M
  static constexpr size_t kDefaultMaxCachedSegmentFds = 64;

  explicit OutOfLineStore(std::string db_name);
  OutOfLineStore(const OutOfLineStore&) = delete;
  OutOfLineStore& operator=(const OutOfLineStore&) = delete;
  OutOfLineStore(OutOfLineStore&&) = delete;
  OutOfLineStore& operator=(OutOfLineStore&&) = delete;
  ~OutOfLineStore();

  [[nodiscard]] std::string SegmentPath(uint64_t segment_id) const;

  // Test/tuning knobs.
  void SetSegmentCapacity(size_t bytes) noexcept {
    segment_capacity_.store(bytes, std::memory_order_relaxed);
  }
  [[nodiscard]] size_t SegmentCapacity() const noexcept {
    return segment_capacity_.load(std::memory_order_relaxed);
  }
  void SetChunkTargetBytes(uint32_t bytes) noexcept {
    chunk_target_bytes_.store(bytes, std::memory_order_relaxed);
  }
  [[nodiscard]] uint32_t ChunkTargetBytes() const noexcept {
    return chunk_target_bytes_.load(std::memory_order_relaxed);
  }
  void SetMaxCachedSegmentFds(size_t max_fds);
  [[nodiscard]] size_t MaxCachedSegmentFds() const noexcept {
    return max_cached_fds_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] size_t CachedSegmentFdCount() const;
  [[nodiscard]] uint64_t FdCacheHits() const noexcept {
    return fd_cache_hits_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] uint64_t FdCacheMisses() const noexcept {
    return fd_cache_misses_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] uint64_t DirSyncCount() const noexcept {
    return dir_sync_count_.load(std::memory_order_relaxed);
  }

  // Computes effective chunk size clamped to logger record/segment limits.
  [[nodiscard]] uint32_t EffectiveChunkSize(size_t max_wal_payload) const;

  // --- Transaction lifecycle (pending -> committed -> packed) ---

  // Generates a unique 128-bit ID (re-rolling on collision) and stores the
  // chunked payload as unpublished pending state owned by `txn_id`.
  // Outputs the chunk_size, chunk_count, and whole_crc32c for WAL emission.
  [[nodiscard]] StatusOr<OutOfLineValueId> StagePendingValue(
      txn_id_t txn_id, std::string_view payload, uint32_t chunk_size,
      uint32_t* out_chunk_count, uint32_t* out_whole_crc32c);

  // Records WAL payload bytes written for a value (I/O accounting).
  void RecordWalPayloadBytes(uint64_t bytes) noexcept {
    wal_payload_bytes_.fetch_add(bytes, std::memory_order_relaxed);
  }

  // Promotes all unpublished values of `txn_id` to committed visibility.
  // Called during PreCommit BEFORE row versions become visible to other txns.
  void CommitTxn(txn_id_t txn_id);

  // Discards all unpublished values of `txn_id` after row rollback.
  void AbortTxn(txn_id_t txn_id);

  // --- Read API (storage-layer entry points) ---

  // Pins the current committed disk generation so its segments cannot be
  // unlinked while the pin is held.
  [[nodiscard]] std::shared_ptr<const OutOfLineGenerationPin> AcquirePin();

  // Returns logical byte length of `id` visible to `txn_id` (0 = committed
  // only).
  [[nodiscard]] StatusOr<uint64_t> LogicalLength(
      txn_id_t txn_id, const OutOfLineValueId& id) const;

  // Reads `[offset, offset + count)` of `id`, verifying only overlapping
  // chunks. Validates `offset <= length` and `count <= length - offset`.
  [[nodiscard]] StatusOr<std::string> ReadRange(txn_id_t txn_id,
                                                const OutOfLineValueId& id,
                                                uint64_t offset,
                                                uint64_t count) const;

  // Reads the entire logical value and verifies its length matches
  // `expected_length`.
  [[nodiscard]] StatusOr<std::string> ReadFull(txn_id_t txn_id,
                                               const OutOfLineValueId& id,
                                               uint64_t expected_length) const;

  // Returns true if `id` is currently committed (disk or memory) with matching
  // logical length.
  [[nodiscard]] bool HasCommittedValue(const OutOfLineValueId& id,
                                       uint64_t expected_length) const;

  // Full integrity verification of all committed values and chunks.
  [[nodiscard]] Status VerifyAll() const;

  // --- Recovery staging (single-threaded Pass 2) ---

  [[nodiscard]] Status StageRecoveryChunk(txn_id_t owner,
                                          const OutOfLineValueId& id,
                                          uint32_t chunk_no,
                                          std::string_view payload);
  [[nodiscard]] Status SealRecoveryValue(
      txn_id_t owner, const OutOfLineValueId& id, uint64_t total_length,
      uint32_t chunk_size, uint32_t chunk_count, uint32_t whole_crc32c);
  void DiscardRecoveryStaging();

  // --- Checkpoint pack & directory persistence ---

  // Packs all committed-in-memory values into append-only `<db>.blob.<seg>`
  // segments and DataSyncs every modified segment. Safe to call during fuzzy
  // checkpoint after WAL durability is confirmed.
  [[nodiscard]] Status PackCommittedToSegments();

  // Serializes the persisted segment manifest + value directory for embedding
  // in `<db>.db`.
  [[nodiscard]] Status SerializeDirectory(std::string* out) const;

  // Loads the persisted segment manifest + value directory from `<db>.db` and
  // validates that every referenced segment exists with at least its committed
  // prefix length. Sweeps unreferenced, unpinned `<db>.blob.<id>` files.
  [[nodiscard]] Status LoadDirectory(std::string_view data);

  // Unlinks `<db>.blob.<id>` files on disk that are neither referenced by the
  // current directory manifest nor pinned by any active reader. Safe to call
  // during single-threaded startup/open (including when no checkpoint exists).
  void SweepOrphanSegments();

  // Drops all in-memory state (used by crash emulation / DiscardAllUpdates).
  void ResetInMemory();

  // --- Quiescent Mark & Selective Segment Compaction GC ---

  // Returns the monotonic commit epoch counter. Callers running a mark scan
  // capture this watermark BEFORE scanning so values committed during the scan
  // (commit_epoch > gc_cutoff_epoch) are never erased by CompactForGc.
  [[nodiscard]] uint64_t CurrentCommitEpoch() const;

  // Marks `live_ids`, drops dead entries from the directory (preserving entries
  // with `commit_epoch > gc_cutoff_epoch` or chunks residing in pinned
  // segments), drops empty sealed unpinned segments (L == 0), selectively
  // compacts low-liveness sealed unpinned segments (0 < L <= S/4, ascending
  // L/(S-L)) up to `move_budget_bytes`, and inherits high-liveness segments
  // (L > S/4).
  // Caller MUST publish a full checkpoint before calling
  // `UnlinkReclaimableSegments(result.reclaimable_segment_ids)`.
  [[nodiscard]] StatusOr<OutOfLineGcResult> CompactForGc(
      const std::unordered_set<OutOfLineValueId, OutOfLineValueIdHash>&
          live_ids,
      size_t move_budget_bytes = kDefaultGcMoveBudget,
      const std::unordered_set<uint64_t>& extra_pinned_segments = {},
      uint64_t gc_cutoff_epoch = std::numeric_limits<uint64_t>::max());

  // Unlinks segments that are no longer referenced by the current directory
  // or any live generation pin.
  void UnlinkReclaimableSegments(const std::vector<uint64_t>& segment_ids);

  // --- Inspection & stats ---

  [[nodiscard]] OutOfLineIoStatsSnapshot IoStats() const noexcept;
  void ResetIoStats() noexcept;
  [[nodiscard]] size_t CommittedValueCount() const;
  [[nodiscard]] size_t SegmentCount() const;
  [[nodiscard]] std::vector<uint64_t> ActiveSegmentIds() const;

 private:
  struct ChunkLoc {
    uint64_t segment_id{0};
    uint64_t offset{0};
    uint32_t frame_length{0};
    uint32_t payload_length{0};
    uint32_t crc32c{0};
  };

  struct DiskValueEntry {
    uint64_t total_length{0};
    uint32_t chunk_size{0};
    uint32_t chunk_count{0};
    uint32_t whole_crc32c{0};
    uint64_t commit_epoch{0};
    std::vector<ChunkLoc> chunks;
  };

  struct PendingSpillFile;
  struct CachedSegmentFd;

  struct FdCacheEntry {
    std::shared_ptr<CachedSegmentFd> handle;
    std::list<uint64_t>::iterator lru_it;
  };

  struct MemChunk {
    std::string data;
    uint64_t spill_offset{0};
    uint32_t length{0};
    uint32_t crc32c{0};
  };

  struct MemValueEntry {
    uint64_t total_length{0};
    uint32_t chunk_size{0};
    uint32_t chunk_count{0};
    uint32_t whole_crc32c{0};
    uint64_t commit_epoch{0};
    std::vector<MemChunk> chunks;
    std::shared_ptr<PendingSpillFile> spill_file;
    ProcessMemoryCharge tx_charge{MemoryPoolKind::kTx};
  };

  struct SegmentMeta {
    uint64_t segment_id{0};
    uint64_t committed_end{0};
    uint64_t stored_frame_bytes{0};
    bool sealed{false};
  };

  struct RecoveryChunk {
    std::string data;
    uint64_t spill_offset{0};
    uint32_t length{0};
    uint32_t crc32c{0};
    bool spilled{false};
    ProcessMemoryCharge tx_charge{MemoryPoolKind::kTx};
  };

  struct RecoveryPending {
    std::unordered_map<uint32_t, RecoveryChunk> chunks;
    std::shared_ptr<PendingSpillFile> spill_file;
  };

  [[nodiscard]] StatusOr<std::shared_ptr<PendingSpillFile>>
  OpenPendingSpillFile() const;
  [[nodiscard]] StatusOr<std::shared_ptr<CachedSegmentFd>> GetOrOpenSegmentFd(
      uint64_t segment_id, bool writable) const;
  void InvalidateSegmentFd(uint64_t segment_id) const noexcept;
  void ClearFdCache() const noexcept;
  [[nodiscard]] Status SyncParentDirectory() const;
  [[nodiscard]] OutOfLineValueId GenerateUniqueIdLocked();
  [[nodiscard]] Status ReadChunkFromDisk(const OutOfLineValueId& id,
                                         uint32_t chunk_no, const ChunkLoc& loc,
                                         std::string* out) const;
  [[nodiscard]] Status AppendFrameToSegment(
      uint64_t segment_id, uint64_t offset, const OutOfLineValueId& id,
      uint32_t chunk_no, std::string_view payload, uint32_t* out_crc,
      uint32_t* out_frame_len) const;
  [[nodiscard]] Status AppendSpilledFrameToSegment(
      uint64_t segment_id, uint64_t offset, const OutOfLineValueId& id,
      uint32_t chunk_no, int spill_fd, uint64_t spill_offset,
      uint32_t payload_len, uint32_t expected_payload_crc, uint32_t* out_crc,
      uint32_t* out_frame_len) const;
  [[nodiscard]] std::unordered_set<uint64_t> CollectPinnedSegmentsLocked()
      const;
  [[nodiscard]] Status SyncDirtySegmentsAndDir(
      const std::unordered_set<uint64_t>& dirty_segments) const;
  struct VolatileMapsDrop {
    std::unordered_map<OutOfLineValueId, std::shared_ptr<const MemValueEntry>,
                       OutOfLineValueIdHash>
        committed_mem;
    std::unordered_map<
        txn_id_t,
        std::unordered_map<OutOfLineValueId, std::shared_ptr<MemValueEntry>,
                           OutOfLineValueIdHash>>
        pending_by_txn;
    std::unordered_map<txn_id_t, std::shared_ptr<PendingSpillFile>>
        pending_spill_by_txn;
    std::unordered_map<txn_id_t,
                       std::unordered_map<OutOfLineValueId, RecoveryPending,
                                          OutOfLineValueIdHash>>
        recovery_staging;
  };
  VolatileMapsDrop DetachVolatileMapsLocked();

  std::string db_name_;
  std::atomic<size_t> segment_capacity_{kDefaultSegmentCapacity};
  std::atomic<uint32_t> chunk_target_bytes_{kOutOfLineDefaultChunkBytes};

  // Serializes segment pack / GC writers so only one pack writer appends to
  // active segments at a time (never held simultaneously with page latches).
  mutable std::mutex pack_mu_;
  // Leaf lock protecting directory maps, pending maps, and pin registry.
  mutable std::shared_mutex dir_mu_;
  // Leaf lock protecting the bounded LRU open segment-FD cache. Never held
  // across file open/close/read/write/fsync syscalls or alongside `dir_mu_`.
  mutable std::mutex fd_cache_mu_;
  mutable std::list<uint64_t> fd_lru_;
  mutable FlatHashMap<uint64_t, FdCacheEntry> fd_cache_;
  std::atomic<size_t> max_cached_fds_{kDefaultMaxCachedSegmentFds};
  mutable std::atomic<uint64_t> fd_cache_hits_{0};
  mutable std::atomic<uint64_t> fd_cache_misses_{0};
  mutable std::atomic<uint64_t> dir_sync_count_{0};

  uint64_t next_segment_id_{1};
  uint64_t active_segment_id_{0};
  uint64_t commit_epoch_{0};
  std::unordered_map<uint64_t, SegmentMeta> segments_;
  std::unordered_map<OutOfLineValueId, DiskValueEntry, OutOfLineValueIdHash>
      committed_disk_;
  std::unordered_map<OutOfLineValueId, std::shared_ptr<const MemValueEntry>,
                     OutOfLineValueIdHash>
      committed_mem_;
  std::unordered_map<
      txn_id_t,
      std::unordered_map<OutOfLineValueId, std::shared_ptr<MemValueEntry>,
                         OutOfLineValueIdHash>>
      pending_by_txn_;
  // Shared pending spill file per active transaction so spilling many blobs in
  // one transaction opens a single unlinked temp fd instead of one per blob.
  std::unordered_map<txn_id_t, std::shared_ptr<PendingSpillFile>>
      pending_spill_by_txn_;
  // Recovery staging keyed by (owner -> value_id -> chunks).
  std::unordered_map<txn_id_t,
                     std::unordered_map<OutOfLineValueId, RecoveryPending,
                                        OutOfLineValueIdHash>>
      recovery_staging_;
  mutable std::vector<std::weak_ptr<const OutOfLineGenerationPin>> active_pins_;

  // I/O accounting counters.
  std::atomic<uint64_t> logical_bytes_written_{0};
  std::atomic<uint64_t> wal_payload_bytes_{0};
  std::shared_ptr<std::atomic<uint64_t>> pending_spill_bytes_{
      std::make_shared<std::atomic<uint64_t>>(0)};
  std::atomic<uint64_t> initial_pack_bytes_{0};
  std::atomic<uint64_t> gc_relocated_bytes_{0};
  std::atomic<uint64_t> directory_bytes_written_{0};
  mutable std::atomic<uint64_t> chunks_read_{0};
  mutable std::atomic<uint64_t> bytes_read_{0};
};

// Lightweight per-operation resolver binding a transaction ID and generation
// pin to an OutOfLineStore.
class TxnOutOfLineResolver final : public OutOfLineResolver {
 public:
  TxnOutOfLineResolver(const OutOfLineStore* store, txn_id_t txn_id,
                       std::shared_ptr<const OutOfLineGenerationPin> pin)
      : store_(store), txn_id_(txn_id), pin_(std::move(pin)) {}

  [[nodiscard]] StatusOr<std::string> ReadFull(
      const OutOfLineValueId& id, uint64_t expected_length) const override {
    if (store_ == nullptr) {
      return StatusError(StatusCode::kCorrupt, "missing OutOfLineStore");
    }
    return store_->ReadFull(txn_id_, id, expected_length);
  }

  [[nodiscard]] StatusOr<std::string> ReadRange(const OutOfLineValueId& id,
                                                uint64_t expected_length,
                                                uint64_t offset,
                                                uint64_t count) const override {
    if (store_ == nullptr) {
      return StatusError(StatusCode::kCorrupt, "missing OutOfLineStore");
    }
    ASSIGN_OR_RETURN(uint64_t, len, store_->LogicalLength(txn_id_, id));
    if (len != expected_length) {
      return StatusError(StatusCode::kCorrupt,
                         "out-of-line value length mismatch");
    }
    return store_->ReadRange(txn_id_, id, offset, count);
  }

 private:
  const OutOfLineStore* store_{nullptr};
  txn_id_t txn_id_{0};
  std::shared_ptr<const OutOfLineGenerationPin> pin_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_OUT_OF_LINE_STORE_HPP
