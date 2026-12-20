/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_IR_COLUMN_ID_HPP
#define TINYLAMB_PLAN_IR_COLUMN_ID_HPP

#include <bit>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <vector>

namespace tinylamb::plan_ir {

struct ColumnId {
  uint32_t value{std::numeric_limits<uint32_t>::max()};

  static constexpr ColumnId Invalid() noexcept { return {}; }
  [[nodiscard]] constexpr bool Valid() const noexcept {
    return value != std::numeric_limits<uint32_t>::max();
  }
  constexpr bool operator==(const ColumnId&) const noexcept = default;
  constexpr auto operator<=>(const ColumnId&) const noexcept = default;
};

struct TableOccId {
  uint32_t value{std::numeric_limits<uint32_t>::max()};

  static constexpr TableOccId Invalid() noexcept { return {}; }
  [[nodiscard]] constexpr bool Valid() const noexcept {
    return value != std::numeric_limits<uint32_t>::max();
  }
  constexpr bool operator==(const TableOccId&) const noexcept = default;
  constexpr auto operator<=>(const TableOccId&) const noexcept = default;
};

// Small-buffer-optimized relation bitset: zero heap allocations for <= 64
// relations, seamless overflow to heap words for > 64 relations.
class RelBitSet {
 public:
  RelBitSet() = default;

  static RelBitSet Single(size_t rel_idx) {
    RelBitSet bs;
    bs.Set(rel_idx);
    return bs;
  }

  void Set(size_t idx) {
    if (idx < 64 && extra_.empty()) {
      inline_ |= (uint64_t{1} << idx);
      return;
    }
    PromoteIfNeeded(idx);
    extra_[idx / 64] |= (uint64_t{1} << (idx % 64));
  }

  void Reset(size_t idx) noexcept {
    if (extra_.empty()) {
      if (idx < 64) inline_ &= ~(uint64_t{1} << idx);
      return;
    }
    if (idx / 64 < extra_.size()) {
      extra_[idx / 64] &= ~(uint64_t{1} << (idx % 64));
    }
  }

  [[nodiscard]] bool Test(size_t idx) const noexcept {
    if (extra_.empty()) {
      return idx < 64 && ((inline_ & (uint64_t{1} << idx)) != 0);
    }
    return (idx / 64) < extra_.size() &&
           ((extra_[idx / 64] & (uint64_t{1} << (idx % 64))) != 0);
  }

  [[nodiscard]] bool Empty() const noexcept {
    if (extra_.empty()) return inline_ == 0;
    for (const uint64_t w : extra_) {
      if (w != 0) return false;
    }
    return true;
  }

  [[nodiscard]] size_t PopCount() const noexcept {
    if (extra_.empty()) return static_cast<size_t>(std::popcount(inline_));
    size_t c = 0;
    for (const uint64_t w : extra_) {
      c += static_cast<size_t>(std::popcount(w));
    }
    return c;
  }

  [[nodiscard]] bool Disjoint(const RelBitSet& other) const noexcept {
    if (extra_.empty() && other.extra_.empty()) {
      return (inline_ & other.inline_) == 0;
    }
    const size_t n = std::min(WordCount(), other.WordCount());
    for (size_t i = 0; i < n; ++i) {
      if ((WordAt(i) & other.WordAt(i)) != 0) return false;
    }
    return true;
  }

  [[nodiscard]] bool IsSubsetOf(const RelBitSet& sup) const noexcept {
    if (extra_.empty() && sup.extra_.empty()) {
      return (inline_ & ~sup.inline_) == 0;
    }
    const size_t n = WordCount();
    for (size_t i = 0; i < n; ++i) {
      if ((WordAt(i) & ~sup.WordAt(i)) != 0) return false;
    }
    return true;
  }

  [[nodiscard]] RelBitSet Union(const RelBitSet& other) const {
    RelBitSet res;
    if (extra_.empty() && other.extra_.empty()) {
      res.inline_ = inline_ | other.inline_;
      return res;
    }
    const size_t n = std::max(WordCount(), other.WordCount());
    res.extra_.resize(n, 0);
    for (size_t i = 0; i < n; ++i) {
      res.extra_[i] = WordAt(i) | other.WordAt(i);
    }
    return res;
  }

  [[nodiscard]] RelBitSet Intersect(const RelBitSet& other) const {
    RelBitSet res;
    if (extra_.empty() && other.extra_.empty()) {
      res.inline_ = inline_ & other.inline_;
      return res;
    }
    const size_t n = std::min(WordCount(), other.WordCount());
    res.extra_.resize(n, 0);
    for (size_t i = 0; i < n; ++i) {
      res.extra_[i] = WordAt(i) & other.WordAt(i);
    }
    return res;
  }

  [[nodiscard]] bool operator==(const RelBitSet& other) const noexcept {
    if (extra_.empty() && other.extra_.empty()) {
      return inline_ == other.inline_;
    }
    const size_t n = std::max(WordCount(), other.WordCount());
    for (size_t i = 0; i < n; ++i) {
      if (WordAt(i) != other.WordAt(i)) return false;
    }
    return true;
  }

  [[nodiscard]] size_t Hash() const noexcept {
    size_t h = 14695981039346656037ULL;
    const size_t n = WordCount();
    size_t last_nonzero = 0;
    for (size_t i = 0; i < n; ++i) {
      if (WordAt(i) != 0) last_nonzero = i + 1;
    }
    for (size_t i = 0; i < last_nonzero; ++i) {
      h ^= static_cast<size_t>(WordAt(i));
      h *= 1099511628211ULL;
    }
    return h;
  }

 private:
  [[nodiscard]] size_t WordCount() const noexcept {
    return extra_.empty() ? 1U : extra_.size();
  }
  [[nodiscard]] uint64_t WordAt(size_t i) const noexcept {
    if (extra_.empty()) return i == 0 ? inline_ : 0;
    return i < extra_.size() ? extra_[i] : 0;
  }
  void PromoteIfNeeded(size_t idx) {
    const size_t need = (idx / 64) + 1;
    if (extra_.empty()) {
      extra_.assign(need, 0);
      extra_[0] = inline_;
      inline_ = 0;
    } else if (extra_.size() < need) {
      extra_.resize(need, 0);
    }
  }

  uint64_t inline_{0};
  std::vector<uint64_t> extra_;
};

}  // namespace tinylamb::plan_ir

namespace std {
template <>
struct hash<tinylamb::plan_ir::ColumnId> {
  size_t operator()(tinylamb::plan_ir::ColumnId id) const noexcept {
    return hash<uint32_t>{}(id.value);
  }
};
template <>
struct hash<tinylamb::plan_ir::TableOccId> {
  size_t operator()(tinylamb::plan_ir::TableOccId id) const noexcept {
    return hash<uint32_t>{}(id.value);
  }
};
template <>
struct hash<tinylamb::plan_ir::RelBitSet> {
  size_t operator()(const tinylamb::plan_ir::RelBitSet& bs) const noexcept {
    return bs.Hash();
  }
};
}  // namespace std

#endif  // TINYLAMB_PLAN_IR_COLUMN_ID_HPP
