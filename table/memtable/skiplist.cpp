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
#include <cstring>
#include <limits>
#include <new>
#include <stdexcept>

#include "common/platform/endian.hpp"

namespace tinylamb {
namespace {

// Pre-decoded key: original view plus cached big-endian 8+1 bytes for fixed9.
struct PreparedKey {
  std::string_view original;
  uint64_t word{0};
  uint8_t tail{0};
  bool fixed9{false};
};

PreparedKey PrepareKey(std::string_view key) {
  PreparedKey p{.original = key};
  if (key.size() == 9) {
    uint64_t w = 0;
    std::memcpy(&w, key.data(), sizeof(w));
    p.word = htobe64(w);
    p.tail = static_cast<uint8_t>(key[8]);
    p.fixed9 = true;
  }
  return p;
}

}  // namespace

// One arena block holds header, `height` next pointers (8-byte aligned), and
// inline key bytes. `word0`/`tail9` cache fixed-9 keys on the header line.
struct SkipList::Node {
  RowEntry entry;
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
    const char* kb = reinterpret_cast<const char*>(this) + sizeof(Node) +
                     (static_cast<size_t>(height) * sizeof(void*));
    return {kb, key_len};
  }
  void ReplaceEntry(RowEntry&& e) {
    entry.~RowEntry();
    new (&entry) RowEntry(std::move(e));
  }
  [[nodiscard]] int Cmp(const PreparedKey& p) const {
    return SkipList::CompareNodePrepared(*this, p.original, p.word, p.tail,
                                         p.fixed9);
  }
  template <bool TrackUpdate>
  static Node* Descend(Node* head, int max_height, const PreparedKey& p,
                       std::array<Node*, kMaxLevel>* update) {
    Node* x = head;
    for (int lvl = max_height - 1; lvl >= 0; --lvl) {
      while (auto* nxt = static_cast<Node*>(x->next(lvl))) {
        __builtin_prefetch(static_cast<const void*>(nxt->nexts()));
        if (nxt->Cmp(p) >= 0) {
          break;
        }
        x = nxt;
      }
      if constexpr (TrackUpdate) {
        (*update)[static_cast<size_t>(lvl)] = x;
      }
    }
    return static_cast<Node*>(x->next(0));
  }
};

int SkipList::CompareNodePrepared(const Node& n, std::string_view original,
                                  uint64_t word, uint8_t tail, bool fixed9) {
  if (fixed9 && n.key_len == 9) {
    return n.word0 != word ? (n.word0 < word ? -1 : 1)
                           : (n.tail9 != tail ? (n.tail9 < tail ? -1 : 1) : 0);
  }
  return n.Key().compare(original);
}

void SkipList::ConstIterator::Next() {
  if (node != nullptr) {
    node = static_cast<const Node*>(node)->next(0);
  }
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

void SkipList::InitHead() {
  head_ = NewNode({}, RowEntry{}, kMaxLevel);
  tail_.fill(head_);
}

int SkipList::PickHeight() {
  uint32_t r = rng_ >> 2;  // drop short-period low LCG bits
  rng_ = (rng_ * 1664525U) + 1013904223U;
  int h = 1;
  while (h < kMaxLevel && (r & 3U) == 0) {
    ++h;
    r >>= 2;
  }
  return h;
}

SkipList::Node* SkipList::NewNode(std::string_view key, RowEntry&& entry,
                                  int height) {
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
    throw std::bad_alloc();
  }
  const PreparedKey p = PrepareKey(key);
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory): arena retains this node.
  auto* n = new (mem) Node{.entry = std::move(entry),
                           .word0 = p.word,
                           .tail9 = p.tail,
                           .key_len = static_cast<uint32_t>(key.size()),
                           .height = static_cast<uint16_t>(height)};
  std::fill_n(n->nexts(), height, nullptr);
  if (!key.empty()) {
    std::memcpy(mem + node_bytes, key.data(), key.size());
  }
  return n;
}

SkipList::SkipList() = default;

void SkipList::Clear() noexcept {
  for (Node* n = head_; n != nullptr;) {
    auto* nxt = static_cast<Node*>(n->next(0));
    n->~Node();
    n = nxt;
  }
  head_ = nullptr;
  tail_.fill(nullptr);
  size_ = 0;
  max_height_ = 1;
  arena_.FreeAll();
}

bool SkipList::Upsert(std::string_view key, RowEntry&& entry) {
  if (head_ == nullptr) {
    InitHead();
  }
  const PreparedKey p = PrepareKey(key);
  const auto link_after = [&](const std::array<Node*, kMaxLevel>& preds,
                              int height, Node* n) {
    for (int lvl = 0; lvl < height; ++lvl) {
      Node* const prev = preds[static_cast<size_t>(lvl)];
      n->next(lvl) = prev->next(lvl);
      prev->next(lvl) = n;
      if (n->next(lvl) == nullptr) {
        tail_[static_cast<size_t>(lvl)] = n;
      }
    }
    max_height_ = std::max(height, max_height_);
    ++size_;
    return true;
  };
  if (size_ != 0) {
    const int tc = tail_[0]->Cmp(p);
    if (tc == 0) {
      tail_[0]->ReplaceEntry(std::move(entry));
      return false;
    }
    if (tc < 0) {
      const int h = PickHeight();
      return link_after(tail_, h, NewNode(key, std::move(entry), h));
    }
  }
  std::array<Node*, kMaxLevel> update{};
  if (Node* cand = Node::Descend<true>(head_, max_height_, p, &update);
      cand != nullptr && cand->Cmp(p) == 0) {
    cand->ReplaceEntry(std::move(entry));
    return false;
  }
  const int h = PickHeight();
  Node* n = NewNode(key, std::move(entry), h);
  for (int lvl = max_height_; lvl < h; ++lvl) {
    update[static_cast<size_t>(lvl)] = head_;
  }
  return link_after(update, h, n);
}

const RowEntry* SkipList::Find(std::string_view key) const {
  if (head_ == nullptr || size_ == 0) {
    return nullptr;
  }
  const PreparedKey p = PrepareKey(key);
  const Node* cand = Node::Descend<false>(head_, max_height_, p, nullptr);
  return (cand != nullptr && cand->Cmp(p) == 0) ? &cand->entry : nullptr;
}

}  // namespace tinylamb
