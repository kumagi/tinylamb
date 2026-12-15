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

#ifndef TINYLAMB_PAGE_LSM_STORE_HPP
#define TINYLAMB_PAGE_LSM_STORE_HPP

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/hash.hpp"
#include "common/status_or.hpp"
#include "page/row_page.hpp"

namespace tinylamb {

namespace page_detail {

struct UniqueFd {
  int fd{-1};
  explicit UniqueFd(int f = -1) noexcept : fd(f) {}
  UniqueFd(const UniqueFd&) = delete;
  UniqueFd& operator=(const UniqueFd&) = delete;
  UniqueFd(UniqueFd&& o) noexcept : fd(std::exchange(o.fd, -1)) {}
  UniqueFd& operator=(UniqueFd&& o) noexcept {
    if (this != &o) {
      Reset(o.Release());
    }
    return *this;
  }
  ~UniqueFd() { Reset(); }
  int Release() noexcept { return std::exchange(fd, -1); }
  void Reset(int next = -1) noexcept;
};

template <typename T>
inline void AppendLe(std::string* dst, const T& v) {
  dst->append(reinterpret_cast<const char*>(&v), sizeof(T));
}

template <typename T>
inline bool ConsumeLe(const char* data, size_t size, size_t* off, T* out) {
  if (*off + sizeof(T) > size) {
    return false;
  }
  std::memcpy(out, data + *off, sizeof(T));
  *off += sizeof(T);
  return true;
}

template <typename T>
inline bool ConsumeViewLe(std::string_view* src, T* out) noexcept {
  if (src->size() < sizeof(T)) {
    return false;
  }
  std::memcpy(out, src->data(), sizeof(T));
  src->remove_prefix(sizeof(T));
  return true;
}

Status PwriteAllFd(int fd, const void* data, size_t len, uint64_t offset,
                   const char* err_ctx = "pwrite failed",
                   StatusCode enospc_code = StatusCode::kIOError);
Status PreadAllFd(int fd, void* dst, size_t len, uint64_t offset,
                  const char* err_ctx = "pread failed",
                  Status eof_status = Status::kCorrupt);

}  // namespace page_detail

// Compact 16-byte descriptor for a non-resident committed RowPage whose payload
// resides in `<db>.blocks.<generation>`.
struct EvictedPageDesc {
  static constexpr uint64_t kUncommittedOnlyDiskOffset =
      RowPage::kInvalidDiskOffset - 1;

  uint64_t disk_offset{RowPage::kInvalidDiskOffset};
  uint32_t disk_length{0};
  uint32_t file_gen{0};

  [[nodiscard]] bool HasCommittedDiskBlock() const noexcept {
    return disk_offset != RowPage::kInvalidDiskOffset &&
           disk_offset != kUncommittedOnlyDiskOffset;
  }
};
static_assert(sizeof(EvictedPageDesc) == 16);

// Two-level sparse chunk table for non-resident page descriptors (~16 B/page
// dense, zero per-page heap nodes or mutexes, O(1) lookup, ordered cursor
// scan).
class EvictedPageTable {
 public:
  static constexpr page_id_t kChunkBits = 8;
  static constexpr page_id_t kChunkSize = page_id_t{1} << kChunkBits;  // 256
  static constexpr page_id_t kChunkMask = kChunkSize - 1;

  struct Chunk {
    uint16_t count{0};
    std::array<EvictedPageDesc, kChunkSize> slots{};
  };

  EvictedPageTable() = default;

  [[nodiscard]] const EvictedPageDesc* Find(page_id_t pid) const noexcept;
  [[nodiscard]] bool Contains(page_id_t pid) const noexcept {
    return Find(pid) != nullptr;
  }

  // Returns signed delta to `Bytes()` (`+ssize_t(sizeof(Chunk))` on new chunk).
  ssize_t Set(page_id_t pid, const EvictedPageDesc& desc);

  // Returns `{erased, signed delta to Bytes()}`.
  std::pair<bool, ssize_t> Erase(page_id_t pid) noexcept;

  // Fills up to `limit` entries strictly after `after_pid` in ascending order.
  void NextBatchAfter(
      page_id_t after_pid, size_t limit,
      std::vector<std::pair<page_id_t, EvictedPageDesc>>* out) const;

  void Clear() noexcept;

  [[nodiscard]] size_t Count() const noexcept { return total_entries_; }
  [[nodiscard]] size_t Bytes() const noexcept {
    return chunks_.size() * sizeof(Chunk);
  }
  [[nodiscard]] bool Empty() const noexcept { return total_entries_ == 0; }

 private:
  std::map<page_id_t, std::unique_ptr<Chunk>> chunks_;
  size_t total_entries_{0};
};

// Bounded, range-coalesced set of reusable page IDs (ADR 0009).
class BoundedFreeIdSet {
 public:
  static constexpr size_t kMaxRanges = 65536;

  void Insert(page_id_t pid);
  void Erase(page_id_t pid);
  bool TryPop(page_id_t* pid_out) noexcept;
  [[nodiscard]] bool Contains(page_id_t pid) const noexcept;
  void Clear() noexcept { by_lo_.clear(); }

  void LoadRanges(std::span<const std::pair<page_id_t, page_id_t>> ranges);
  [[nodiscard]] const std::map<page_id_t, page_id_t>& Ranges() const noexcept {
    return by_lo_;
  }
  [[nodiscard]] size_t RangeCount() const noexcept { return by_lo_.size(); }
  [[nodiscard]] bool Empty() const noexcept { return by_lo_.empty(); }

 private:
  std::map<page_id_t, page_id_t> by_lo_;
};

struct LsmRunEntry {
  std::string key;
  std::string value;
  bool deleted{false};
  lsn_t committed_lsn{0};
};

class DivaRangeFilter;

struct LsmRunBlockMeta {
  std::string last_key;
  uint64_t offset{0};
  uint32_t length{0};
  uint32_t entry_count{0};
  // Optional, immutable and never serialized. A missing filter admits all keys.
  std::shared_ptr<const DivaRangeFilter> filter{};
  [[nodiscard]] bool MayContain(std::string_view key) const;
  [[nodiscard]] bool MayContainRange(std::string_view lo,
                                     std::string_view hi) const;
  [[nodiscard]] size_t FilterBytes() const;
};

struct DecodedLsmBlock {
  std::vector<LsmRunEntry> entries;
  size_t approx_bytes{0};

  [[nodiscard]] const LsmRunEntry* Find(std::string_view key) const noexcept;
};

struct LsmRunSpec {
  uint64_t run_id{0};
  std::span<const LsmRunBlockMeta> blocks;
  // Optional per-run file descriptor override (for runs retained across
  // multiple `<db>.lsm.<gen>` generations). When < 0, falls back to `in_fd`.
  int fd{-1};
};

// Byte-bounded LRU cache for decoded SSTable blocks under
// MemoryPoolKind::kStorage.
class LsmBlockCache {
 public:
  LsmBlockCache() = default;
  ~LsmBlockCache();

  LsmBlockCache(const LsmBlockCache&) = delete;
  LsmBlockCache& operator=(const LsmBlockCache&) = delete;
  LsmBlockCache(LsmBlockCache&&) = delete;
  LsmBlockCache& operator=(LsmBlockCache&&) = delete;

  [[nodiscard]] StatusOr<std::shared_ptr<const DecodedLsmBlock>> GetOrLoad(
      int fd, std::mutex& file_mu, uint64_t run_id, uint32_t block_idx,
      const LsmRunBlockMeta& meta, size_t limit_bytes, bool populate_cache);

  size_t EvictToTarget(size_t target_bytes,
                       bool try_lock_only = false) noexcept;
  void InvalidateRun(uint64_t run_id) noexcept;
  void Clear() noexcept;

  [[nodiscard]] size_t CachedBytes() const noexcept {
    return cached_bytes_.load(std::memory_order_relaxed);
  }

 private:
  struct CacheKey {
    uint64_t run_id{0};
    uint32_t block_idx{0};
    bool operator==(const CacheKey& o) const noexcept {
      return run_id == o.run_id && block_idx == o.block_idx;
    }
  };
  struct CacheKeyHash {
    size_t operator()(const CacheKey& k) const noexcept {
      return static_cast<size_t>(
          HashCombine64(k.run_id * 0x9E3779B97F4A7C15ULL,
                        static_cast<uint64_t>(k.block_idx)));
    }
  };
  struct Entry {
    std::shared_ptr<const DecodedLsmBlock> block;
    size_t bytes{0};
    size_t normal_bytes{0};
    size_t emergency_bytes{0};
    std::list<CacheKey>::iterator lru_it;
  };

  static void ReserveStorageBytes(size_t bytes, size_t* normal_out,
                                  size_t* emergency_out) noexcept;
  static void ReleaseStorageBytes(size_t normal_bytes,
                                  size_t emergency_bytes) noexcept;
  size_t EraseEntryLocked(
      std::unordered_map<CacheKey, Entry, CacheKeyHash>::iterator it) noexcept;

  mutable std::mutex mu_;
  std::list<CacheKey> lru_;
  std::unordered_map<CacheKey, Entry, CacheKeyHash> map_;
  std::atomic<size_t> cached_bytes_{0};
  size_t normal_bytes_{0};
  size_t emergency_bytes_{0};
};

// Streaming cursor over one disk-backed SSTable run (~32 KiB of encoded block
// bytes per cursor (plus decoded rows)).
class LsmRunCursor {
 public:
  // `blocks` may be a slice of the run's block list starting at block
  // `first_block`; the block cache is keyed by the run's own block index.
  LsmRunCursor(int fd, std::mutex& file_mu, LsmBlockCache& cache,
               uint64_t run_id, std::span<const LsmRunBlockMeta> blocks,
               size_t cache_limit_bytes, bool populate_cache,
               uint32_t first_block = 0);

  Status SeekToFirst();
  Status SeekToLast();
  Status Seek(std::string_view key);
  Status SeekForPrev(std::string_view key);
  Status Next();
  Status Prev();

  [[nodiscard]] bool Valid() const noexcept {
    return block_ != nullptr && entry_idx_ < block_->entries.size();
  }
  [[nodiscard]] const LsmRunEntry& Current() const noexcept {
    // T4094: defensive for consumers that skip Valid(): an exhausted cursor
    // hands back a stable empty entry instead of dereferencing a reset
    // block_ or indexing past the last decoded entry.
    static const LsmRunEntry kInvalidEntry{};
    if (block_ == nullptr || entry_idx_ >= block_->entries.size()) {
      return kInvalidEntry;
    }
    return block_->entries[entry_idx_];
  }

 private:
  Status LoadBlock(size_t bidx);
  Status PrevNonEmptyFrom(size_t bidx);
  void ResetPosition(size_t bidx) noexcept;

  int fd_;
  std::mutex& file_mu_;
  LsmBlockCache& cache_;
  uint64_t run_id_{0};
  std::span<const LsmRunBlockMeta> blocks_;
  uint32_t first_block_{0};
  size_t cache_limit_bytes_{0};
  bool populate_cache_{false};
  size_t block_idx_{0};
  size_t entry_idx_{0};
  std::shared_ptr<const DecodedLsmBlock> block_;
};

// Writes sorted entries from an arbitrary producer callback as CRC-protected
// ~32 KiB SSTable blocks sequentially into `fd` starting at `*append_offset`.
Status WriteLsmRunStream(int fd, std::mutex& file_mu, uint64_t* append_offset,
                         const std::function<bool(LsmRunEntry*)>& next_entry,
                         std::vector<LsmRunBlockMeta>* blocks_out,
                         uint64_t* entry_count_out, bool* has_tombstones_out);

// Streaming K-way heap merge across `runs` (ordered oldest -> newest) plus an
// optional newest sorted memory overlay producer (`next_mem_entry`), writing
// the merged output run to `out_fd` (~O(K * 32 KiB) memory total).
Status MergeLsmSourcesToFd(
    int in_fd, std::mutex& in_file_mu, int out_fd, std::mutex& out_file_mu,
    uint64_t* out_append_offset, LsmBlockCache& cache,
    std::span<const LsmRunSpec> runs,
    const std::function<bool(LsmRunEntry*)>& next_mem_entry,
    bool drop_tombstones, std::vector<LsmRunBlockMeta>* blocks_out,
    uint64_t* entry_count_out, bool* has_tombstones_out);

// Ascending, lazy view over one LSM-Tree's visible entries inside an
// inclusive [begin, end] key range. At open time, the implementation snapshots
// the in-range slice of the bounded in-memory overlays (`committed_mem`,
// `immutable_mem`, `memtable`) and run metadata once under the tree latch (so
// the latch is released before Next() and later writes by other transactions
// cannot leak into the scan), resolves MVCC/transaction-local visibility for
// the snapshotted memtable entries up front, and then yields resolved live
// (key, value) pairs one at a time via a heap merge across the memory
// snapshots and lazy disk-run cursors (~32 KiB per run), so callers that stop
// early (e.g. LIMIT pushdown) never read or materialize on-disk SSTable blocks
// beyond what they consume (the bounded in-memory overlay slice is still
// copied at open time).
//
// An ascending cursor yields strictly ascending unique keys, tombstones
// hidden, newest-source-wins value resolution, inclusive bounds (empty `end`
// means unbounded above). On I/O or decode failure Next() returns false and
// status() reports the error; entries already emitted stay valid.
class LsmScanCursor {  // NOLINT(cppcoreguidelines-special-member-functions):
                       // scope-owned cleanup.

 public:
  LsmScanCursor() = default;
  virtual ~LsmScanCursor() = default;

  // Advances to the next live entry. On success `out` receives an owned copy
  // of the resolved (key, value) pair and true is returned. Returns false at
  // end-of-range or on error (see status()).
  virtual bool Next(std::pair<std::string, std::string>* out) = 0;

  // Descending cursors only: repositions to the greatest live entry strictly
  // below `key` within the cursor's [begin, end] range, writes it to `*out`,
  // and returns true (leaving subsequent Next() calls to continue descending
  // below that entry). Returns false if no live entry exists below `key`, on
  // ascending cursors, or on error (see status()).
  virtual bool SeekBefore(std::string_view key,
                          std::pair<std::string, std::string>* out) {
    (void)key;
    (void)out;
    return false;
  }

  // Status of the scan: kSuccess while healthy (including clean
  // end-of-range), or the first error encountered.
  [[nodiscard]] virtual Status status() const = 0;
};

}  // namespace tinylamb

#endif  // TINYLAMB_PAGE_LSM_STORE_HPP
