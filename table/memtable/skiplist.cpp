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

#include "table/memtable/skiplist.hpp"

#include <algorithm>
#include <cassert>
#include <limits>
#include <new>
#include <stdexcept>

#include "common/platform/endian.hpp"

namespace tinylamb {

namespace {

// Key pre-decoded for comparison: the original view plus, for the fixed
// 9-byte memcomparable shape, a big-endian word and the 9th byte.
struct PreparedKey {
  std::string_view original;
  uint64_t word{0};
  uint8_t tail{0};
  bool fixed9{false};
};

PreparedKey PrepareKey(std::string_view key) {
  PreparedKey prepared{.original = key, .word = 0, .tail = 0, .fixed9 = false};
  if (key.size() == 9) {
    uint64_t word = 0;
    std::memcpy(&word, key.data(), sizeof(word));
    prepared.word = htobe64(word);
    prepared.tail = static_cast<uint8_t>(key[8]);
    prepared.fixed9 = true;
  }
  return prepared;
}

}  // namespace

// Node: one arena block holds the header, `height` next pointers, and the key
// bytes inline. sizeof(Node) rounds to 8 (RowEntry contains Row => alignof 8),
// so nexts() stays pointer-aligned.
struct SkipList::Node {
  RowEntry entry;
  // Cached big-endian view of the first 8 key bytes (plus the 9th byte in
  // tail9), valid only when key_len == 9. Every descent step on a fixed9
  // key otherwise paid a memcpy + bswap of the key bytes -- which live on a
  // DIFFERENT cache line than this header -- per comparison; the header
  // line is already loaded for key_len/height, so comparing against the
  // cached word turns the step into two register compares. In-memory only:
  // nothing here reaches the wire.
  uint64_t word0;
  uint8_t tail9;
  uint32_t key_len;
  uint16_t height;

  [[nodiscard]] void** nexts() {
    return reinterpret_cast<void**>(reinterpret_cast<char*>(this) +
                                    sizeof(Node));
  }
  [[nodiscard]] void* const* nexts() const {
    return reinterpret_cast<void* const*>(reinterpret_cast<const char*>(this) +
                                          sizeof(Node));
  }
  [[nodiscard]] void*& next(int lvl) { return nexts()[lvl]; }
  [[nodiscard]] void* const& next(int lvl) const { return nexts()[lvl]; }
  [[nodiscard]] std::string_view Key() const {
    // No embedded pointer member: all `height` links live in the trailing
    // block, so key bytes start right after them.
    const char* kb = reinterpret_cast<const char*>(this) + sizeof(Node) +
                     (static_cast<size_t>(height) * sizeof(void*));
    return {kb, key_len};
  }
};

int SkipList::CompareNodePrepared(const Node& n, std::string_view original,
                                  uint64_t word, uint8_t tail, bool fixed9) {
  if (fixed9 && n.key_len == 9) {
    if (n.word0 != word) {
      return n.word0 < word ? -1 : 1;
    }
    if (n.tail9 != tail) {
      return n.tail9 < tail ? -1 : 1;
    }
    return 0;
  }
  return n.Key().compare(original);
}

// ---- Iterator --------------------------------------------------------------

void SkipList::ConstIterator::Next() {
  if (node == nullptr) {
    return;
  }
  const auto* n = static_cast<const Node*>(node);
  node = n->next(0);
}

std::string_view SkipList::ConstIterator::Key() const {
  if (node == nullptr) {
    throw std::invalid_argument("Key() on invalid iterator");
  }
  return static_cast<const Node*>(node)->Key();
}

const RowEntry& SkipList::ConstIterator::Entry() const {
  if (node == nullptr) {
    throw std::invalid_argument("Entry() on invalid iterator");
  }
  return static_cast<const Node*>(node)->entry;
}

SkipList::ConstIterator SkipList::Begin() const {
  ConstIterator it;
  it.node = head_ != nullptr ? head_->next(0) : nullptr;
  return it;
}

// ---- Construction / destruction -------------------------------------------

void SkipList::InitHead() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory): arena owns the memory.
  auto* mem = static_cast<char*>(arena_.Allocate(
      sizeof(Node) + (static_cast<size_t>(kMaxLevel) * sizeof(void*))));
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory): arena retains this node.
  auto* h = new (mem) Node{
      .entry = {}, .word0 = 0, .tail9 = 0, .key_len = 0, .height = kMaxLevel};
  for (int i = 0; i < kMaxLevel; ++i) {
    h->next(i) = nullptr;
    tail_[static_cast<size_t>(i)] = h;
  }
  head_ = h;
}

int SkipList::PickHeight() {
  // Approximate geometric-style height from consecutive LCG bit groups
  // (the low bits are short-period; this is not an i.i.d. geometric draw):
  // height ~1.33 keeps level-0 traversal cache-friendly.
  uint32_t r = rng_;
  rng_ = (rng_ * 1664525U) + 1013904223U;
  int h = 1;
  r >>= 2;  // drop low bits: least correlated with insertion patterns
  while (h < kMaxLevel && (r & 3U) == 0) {
    ++h;
    r >>= 2;
  }
  return h;
}

SkipList::Node* SkipList::NewNode(std::string_view key, RowEntry&& entry,
                                  int height) {
  // key_len is uint32: a key past 4 GiB would silently truncate and corrupt
  // ordering (shortened Key() view compares equal to a different key).
  if (key.size() > std::numeric_limits<uint32_t>::max()) {
    throw std::runtime_error("skiplist key exceeds uint32 range");
  }
  const size_t node_bytes =
      sizeof(Node) + (static_cast<size_t>(height) * sizeof(void*));
  if (key.size() > std::numeric_limits<size_t>::max() - node_bytes) {
    throw std::bad_alloc();
  }
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory): arena owns the memory.
  auto* mem = static_cast<char*>(arena_.Allocate(node_bytes + key.size()));
  if (mem == nullptr) {
    // Allocate reports an unserviceable size by returning nullptr; placement-
    // new-ing a Node there would crash outside any Status boundary. Upsert's
    // API has no Status, so surface the same allocation failure as the other
    // oversized-key guard above.
    throw std::bad_alloc();
  }
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory): arena retains this node.
  auto* n = new (mem) Node{.entry = std::move(entry),
                           .word0 = 0,
                           .tail9 = 0,
                           .key_len = static_cast<uint32_t>(key.size()),
                           .height = static_cast<uint16_t>(height)};
  for (int i = 0; i < height; ++i) {
    n->next(i) = nullptr;
  }
  if (key.size() == 9) {
    uint64_t word = 0;
    std::memcpy(&word, key.data(), sizeof(word));
    n->word0 = htobe64(word);
    n->tail9 = static_cast<uint8_t>(key[8]);
  }
  if (!key.empty()) {
    memcpy(const_cast<char*>(n->Key().data()), key.data(), key.size());
  }
  return n;
}

SkipList::SkipList() = default;

void SkipList::Clear() noexcept {
  if (head_ != nullptr) {
    // Run node destructors before releasing arena memory.
    ConstIterator it = Begin();
    while (it.Valid()) {
      auto* n = static_cast<Node*>(const_cast<void*>(it.node));
      it.Next();
      n->~Node();
    }
    // The sentinel was placement-new'd in InitHead like any other node:
    // destroy it too before FreeAll releases its chunk.
    head_->~Node();
    head_ = nullptr;
  }
  tail_.fill(nullptr);
  size_ = 0;
  max_height_ = 1;
  arena_.FreeAll();
}

// ---- Core operations -------------------------------------------------------

bool SkipList::Upsert(std::string_view key, RowEntry&& entry) {
  if (head_ == nullptr) {
    InitHead();
  }
  const PreparedKey prepared = PrepareKey(key);
  Node* const tail = tail_[0];
  if (size_ != 0) {
    const int tail_cmp =
        CompareNodePrepared(*tail, prepared.original, prepared.word,
                            prepared.tail, prepared.fixed9);
    if (tail_cmp == 0) {
      tail->entry.~RowEntry();
      new (&tail->entry) RowEntry(std::move(entry));
      return false;
    }
    if (tail_cmp < 0) {
      const int height = PickHeight();
      Node* n = NewNode(key, std::move(entry), height);
      for (int level = 0; level < height; ++level) {
        Node* const previous = tail_[static_cast<size_t>(level)];
        n->next(level) = previous->next(level);
        previous->next(level) = n;
        tail_[static_cast<size_t>(level)] = n;
      }
      max_height_ = std::max(height, max_height_);
      ++size_;
      return true;
    }
  }
  std::array<Node*, kMaxLevel> update{};
  Node* x = head_;
  for (int lvl = max_height_ - 1; lvl >= 0; --lvl) {
    while (true) {
      void* nxt = x->next(lvl);
      if (nxt == nullptr) {
        break;
      }
      auto* nx = static_cast<Node*>(nxt);
      // The descent is a chain of dependent cache lines: the next level's
      // loop loads nx's pointer array while this level's compare reads nx's
      // header and key bytes, so pull the pointer-array line in early and
      // let it travel during the compare.
      __builtin_prefetch(reinterpret_cast<const char*>(nx) + sizeof(Node));
      if (CompareNodePrepared(*nx, prepared.original, prepared.word,
                              prepared.tail, prepared.fixed9) >= 0) {
        break;
      }
      x = nx;
    }
    update[static_cast<size_t>(lvl)] = x;
  }
  void* cand_v = x->next(0);
  if (cand_v != nullptr) {
    auto* cand = static_cast<Node*>(cand_v);
    if (CompareNodePrepared(*cand, prepared.original, prepared.word,
                            prepared.tail, prepared.fixed9) == 0) {
      // Overwrite in place: newest value replaces the old one.
      cand->entry.~RowEntry();
      new (&cand->entry) RowEntry(std::move(entry));
      return false;
    }
  }

  const int height = PickHeight();
  Node* n = NewNode(key, std::move(entry), height);
  const int previous_max = max_height_;
  max_height_ = std::max(height, max_height_);
  for (int lvl = previous_max; lvl < height; ++lvl) {
    update[static_cast<size_t>(lvl)] = head_;
  }
  for (int lvl = 0; lvl < height; ++lvl) {
    Node* const upd = update[static_cast<size_t>(lvl)];
    n->next(lvl) = upd->next(lvl);
    upd->next(lvl) = n;
    // tail_[lvl] must track the LAST node at every level. Leaving a stale
    // sentinel here (e.g. head, after this node extends past the old
    // max_height_) made the append fast path link its tower through head
    // while an existing node still hung off head->next(lvl) -- producing an
    // out-of-order higher-level chain. Find() stays correct (level 0 is
    // exhaustive and every comparison is conservative), but searches lose
    // the skipped levels. n->next(lvl) == nullptr exactly when n is the new
    // last node at that level (this also covers the empty-list insert,
    // where every update[lvl] is head).
    if (n->next(lvl) == nullptr) {
      tail_[static_cast<size_t>(lvl)] = n;
    }
  }
  ++size_;
  return true;
}

const RowEntry* SkipList::Find(std::string_view key) const {
  if (head_ == nullptr || size_ == 0) {
    return nullptr;
  }
  const PreparedKey prepared = PrepareKey(key);
  const Node* x = head_;
  for (int lvl = max_height_ - 1; lvl >= 0; --lvl) {
    while (true) {
      void* const& nxt = x->next(lvl);
      if (nxt == nullptr) {
        break;
      }
      const auto* nx = static_cast<const Node*>(nxt);
      // Same prefetch as Upsert's descent: the next level reads nx's
      // pointer array while this level compares nx's key.
      __builtin_prefetch(reinterpret_cast<const char*>(nx) + sizeof(Node));
      if (CompareNodePrepared(*nx, prepared.original, prepared.word,
                              prepared.tail, prepared.fixed9) >= 0) {
        break;
      }
      x = nx;
    }
  }
  const void* cand_v = x->next(0);
  if (cand_v != nullptr) {
    const auto* cand = static_cast<const Node*>(cand_v);
    if (CompareNodePrepared(*cand, prepared.original, prepared.word,
                            prepared.tail, prepared.fixed9) == 0) {
      return &cand->entry;
    }
  }
  return nullptr;
}

}  // namespace tinylamb
