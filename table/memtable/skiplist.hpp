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

#ifndef TINYLAMB_MEMTABLE_SKIPLIST_HPP
#define TINYLAMB_MEMTABLE_SKIPLIST_HPP

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string_view>
#include <utility>
#include <vector>

#include "table/memtable/row_entry.hpp"

namespace tinylamb {

// 16-byte-aligned bump-pointer arena backed by 256 KiB chunks.
class SkipArena final {
 public:
  SkipArena() = default;
  SkipArena(const SkipArena&) = delete;
  SkipArena& operator=(const SkipArena&) = delete;
  SkipArena(SkipArena&&) = delete;
  SkipArena& operator=(SkipArena&&) = delete;
  ~SkipArena() { FreeAll(); }

  void* Allocate(size_t bytes) {
    if (bytes > std::numeric_limits<size_t>::max() - 15U) {
      return nullptr;
    }
    bytes = (bytes + 15U) & ~size_t{15};
    if (remaining_ < bytes) {
      const size_t cap = std::max(bytes, kChunkSize);
      chunks_.emplace_back(cap);
      cursor_ = chunks_.back().data();
      remaining_ = cap;
    }
    void* p = cursor_;
    cursor_ += bytes;
    remaining_ -= bytes;
    return p;
  }

  void FreeAll() noexcept {
    chunks_.clear();
    cursor_ = nullptr;
    remaining_ = 0;
  }

  void Swap(SkipArena& other) noexcept {
    std::swap(chunks_, other.chunks_);
    std::swap(cursor_, other.cursor_);
    std::swap(remaining_, other.remaining_);
  }

 private:
  static constexpr size_t kChunkSize = size_t{1} << 18;
  std::vector<std::vector<char>> chunks_;
  char* cursor_{nullptr};
  size_t remaining_{0};
};

// Arena-backed ordered map keyed by memcomparable byte strings. Not
// thread-safe (not lock-free); caller must hold MemTable's per-shard lock.
class SkipList final {
 public:
  static constexpr int kMaxLevel = 16;

  SkipList();
  SkipList(const SkipList&) = delete;
  SkipList& operator=(const SkipList&) = delete;
  SkipList(SkipList&&) = delete;
  SkipList& operator=(SkipList&&) = delete;
  ~SkipList() { Clear(); }

  // Inserts or replaces `key`; returns true when `key` is new.
  bool Upsert(std::string_view key, RowEntry&& entry);
  // Returns live entry or nullptr; invalidated by Upsert/Clear/Swap.
  [[nodiscard]] const RowEntry* Find(std::string_view key) const;

  // Scoped mutable access under the same locking rules as Find (issue 2525).
  template <typename Fn>
  bool VisitMutable(std::string_view key, Fn&& fn) {
    const RowEntry* found = Find(key);
    if (found == nullptr) {
      return false;
    }
    fn(*const_cast<RowEntry*>(found));
    return true;
  }

  [[nodiscard]] bool Contains(std::string_view key) const {
    return Find(key) != nullptr;
  }
  [[nodiscard]] size_t Size() const { return size_; }
  [[nodiscard]] bool Empty() const { return size_ == 0; }
  // Destroys all entries and frees arena memory without allocating.
  void Clear() noexcept;

  void Swap(SkipList& other) noexcept {
    arena_.Swap(other.arena_);
    std::swap(head_, other.head_);
    tail_.swap(other.tail_);
    std::swap(rng_, other.rng_);
    std::swap(size_, other.size_);
    std::swap(max_height_, other.max_height_);
  }

  struct ConstIterator {
    const void* node{nullptr};
    [[nodiscard]] bool Valid() const { return node != nullptr; }
    void Next();
    [[nodiscard]] std::string_view Key() const;
    [[nodiscard]] const RowEntry& Entry() const;
  };

  [[nodiscard]] ConstIterator Begin() const;

 private:
  struct Node;
  Node* head_{nullptr};
  std::array<Node*, kMaxLevel> tail_{};

  [[nodiscard]] int PickHeight();
  Node* NewNode(std::string_view key, RowEntry&& entry, int height);
  void InitHead();
  static int CompareNodePrepared(const Node& n, std::string_view original,
                                 uint64_t word, uint8_t tail, bool fixed9);

  SkipArena arena_;
  uint32_t rng_{0x9E3779B9U};
  size_t size_{0};
  int max_height_{1};
};

}  // namespace tinylamb

#endif  // TINYLAMB_MEMTABLE_SKIPLIST_HPP
