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

#ifndef TINYLAMB_MEMTABLE_HPP
#define TINYLAMB_MEMTABLE_HPP

#include <atomic>
#include <limits>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/hash.hpp"
#include "common/status_or.hpp"
#include "table/memtable/row_entry.hpp"
#include "table/memtable/skiplist.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"

namespace tinylamb {

// Per-shard spin lock (unfair, unbounded spin; also held across SnapshotShard
// copy for a consistent skiplist view). Flushes serialize on flush_mutex_.
class ShardLock {
 public:
  ShardLock() = default;
  ShardLock(const ShardLock&) = delete;
  ShardLock& operator=(const ShardLock&) = delete;
  ShardLock(ShardLock&&) = delete;
  ShardLock& operator=(ShardLock&&) = delete;
  ~ShardLock() = default;
  void lock() {
    while (flag_.test_and_set(std::memory_order_acquire)) {
#ifdef __x86_64__
      __builtin_ia32_pause();
#elif defined(__aarch64__) || defined(_M_ARM64)
      __asm__ __volatile__("yield" ::: "memory");
#endif
    }
  }
  void unlock() { flag_.clear(std::memory_order_release); }

 private:
  std::atomic_flag flag_;
};

class SortedRun;

class MemTable final {
 public:
  explicit MemTable(const Schema& sc);
  MemTable(const MemTable&) = delete;
  MemTable(MemTable&&) = delete;
  MemTable& operator=(const MemTable&) = delete;
  MemTable& operator=(MemTable&&) = delete;
  ~MemTable() = default;

  [[nodiscard]] StatusOr<Row> Get(std::string_view key) const;
  // Three-state point lookup: kSuccess (row_out filled), kDeleted (tombstone
  // here; stop searching older layers), kNotExists (absent; keep searching).
  [[nodiscard]] Status Lookup(std::string_view key, Row* row_out) const;
  [[nodiscard]] bool Contains(std::string_view key) const;
  Status Put(const Row& r, bool sync = false);
  Status Delete(std::string_view key, bool sync = false);
  // T4191: sync=true runs Sync() (firing durability_fn_) and discards outputs.
  // On kNoSpace, outputs are cleared, *generation_out is untouched, and sealed
  // data stays pending for the next Sync. Optional deleted_out gets
  // 1=tombstone. Durability is the caller's responsibility (callback or fsync
  // of blob_out).
  Status Sync(std::vector<char>* blob_out, std::vector<uint32_t>* key_run_out,
              std::vector<uint32_t>* row_run_out, size_t* generation_out,
              std::vector<uint8_t>* deleted_out = nullptr);

  // Optional hook invoked at the end of each successful Sync. May call
  // SetDurabilityCallback; re-entrant Sync/Put(sync)/Delete(sync) returns
  // Status::kConflicts.
  using DurabilityFn = void (*)(const char* data, size_t len, void* ctx);
  void SetDurabilityCallback(DurabilityFn fn, void* ctx) {
    std::scoped_lock lk(durability_mu_);
    durability_fn_ = fn;
    durability_ctx_ = ctx;
  }

  // Opt-in process-wide monotonic version stamps (common/version.hpp) so
  // generations are comparable across memtables and Snapshot(V) can pin V.
  void SetGlobalVersionMode(bool on) {
    global_version_mode_.store(on, std::memory_order_relaxed);
  }
  [[nodiscard]] bool GlobalVersionMode() const {
    return global_version_mode_.load(std::memory_order_relaxed);
  }

  // Per-shard sequential snapshot in ascending memcomparable key order (incl.
  // tombstones), keeping the newest version <= max_visible_version (0 = always
  // visible; Issue 2525 retains up to 16 prior in-generation versions).
  [[nodiscard]] std::vector<std::pair<std::string, RowEntry>> Snapshot(
      uint64_t max_visible_version = UINT64_MAX) const;
  // Physical entry count across active + sealed (duplicates counted twice).
  [[nodiscard]] size_t Size() const;
  [[nodiscard]] const Schema& SchemaRef() const { return schema_; }

 private:
  static constexpr int kNumShards = 16;

  // Writes hit `active`; Sync swaps into `sealed` under lock and drains free.
  struct alignas(64) Shard {
    mutable ShardLock lock;
    SkipList active;
    SkipList sealed;
    bool draining{false};
  };
  Shard& ShardFor(std::string_view key) {
    return shards_[static_cast<size_t>(ShardIndex(key))];
  }
  [[nodiscard]] const Shard& ShardFor(std::string_view key) const {
    return shards_[static_cast<size_t>(ShardIndex(key))];
  }
  static int ShardIndex(std::string_view key) {
    return static_cast<int>(Fnv1a64(key) % static_cast<uint64_t>(kNumShards));
  }

  static std::vector<std::pair<std::string, RowEntry>> SnapshotShard(
      const Shard& s, uint64_t max_visible_version);
  Status SyncIfRequested(bool sync);

  const Schema schema_;  // Owned by value so caller temporaries cannot dangle.
  std::vector<Shard> shards_;
  std::mutex flush_mutex_;
  std::atomic<std::thread::id> sync_owner_thread_{};
  bool fixed_key_{false};
  ValueType key_type_{ValueType::kNull};
  slot_t key_idx_{0};
  size_t generation_{0};
  std::atomic<size_t> drain_budget_{std::numeric_limits<uint32_t>::max()};
  std::atomic<bool> global_version_mode_{false};
  // Leaf mutex; never held while invoking durability_fn_.
  std::mutex durability_mu_;
  DurabilityFn durability_fn_{nullptr};
  void* durability_ctx_{nullptr};
};

}  // namespace tinylamb

#endif  // TINYLAMB_MEMTABLE_HPP
