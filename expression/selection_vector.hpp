/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_SELECTION_VECTOR_HPP
#define TINYLAMB_EXPRESSION_SELECTION_VECTOR_HPP

#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

namespace tinylamb {

// Sentinel row index representing a NULL-extended slot (e.g. outer join
// mismatch). Preserved across selection composition without indexing source
// column buffers.
inline constexpr uint32_t kNullRowIndex = ~uint32_t{0};

// Borrowed for the duration of one batch. Offsets are relative to the
// current block. Repeated indices preserve join multiplicity, and
// kNullRowIndex represents a NULL-extended row.
struct RowMapping {
  size_t base{0};
  const uint32_t* indices{nullptr};
  [[nodiscard]] bool IsNullRow(size_t i) const noexcept {
    return indices != nullptr && indices[i] == kNullRowIndex;
  }
  [[nodiscard]] size_t operator[](size_t i) const noexcept {
    return base + (indices ? indices[i] : i);
  }
};

// Composes `outer` logical row indices (which may contain duplicates,
// permutations, or `kNullRowIndex`) through `inner` in a single pass,
// writing the resulting physical row indices into `*out`.
inline void ComposeRowMapping(const RowMapping& inner,
                              std::span<const uint32_t> outer,
                              std::span<uint32_t> out) {
  assert(out.size() == outer.size());
  uint32_t* dst = out.data();
  if (inner.indices == nullptr) {
    const uint32_t base = static_cast<uint32_t>(inner.base);
    for (size_t i = 0; i < outer.size(); ++i) {
      const uint32_t idx = outer[i];
      dst[i] = idx == kNullRowIndex ? kNullRowIndex : base + idx;
    }
    return;
  }
  const uint32_t base = static_cast<uint32_t>(inner.base);
  for (size_t i = 0; i < outer.size(); ++i) {
    const uint32_t idx = outer[i];
    if (idx == kNullRowIndex) {
      dst[i] = kNullRowIndex;
    } else {
      const uint32_t mapped = inner.indices[idx];
      dst[i] = mapped == kNullRowIndex ? kNullRowIndex : base + mapped;
    }
  }
}

inline void ComposeRowMapping(const RowMapping& inner,
                              std::span<const uint32_t> outer,
                              std::vector<uint32_t>* out) {
  out->resize(outer.size());
  ComposeRowMapping(inner, outer, std::span(*out));
}

// The two ordinal spaces are independent, even for a self join.
// Either side may contain `kNullRowIndex` for NULL-extended outer join rows.
struct JoinMatches {
  std::span<const uint32_t> left;
  std::span<const uint32_t> right;
};

class SelectionVector;

// Validity / boolean bitmap packed into 64-bit words for high-performance
// vectorized operations.
class ValidityBitmap {
 public:
  ValidityBitmap() = default;
  explicit ValidityBitmap(size_t count, bool default_val = true);

  void Reset(size_t count, bool default_val = true);
  void Resize(size_t count, bool default_val = true);
  void Clear();

  [[nodiscard]] size_t Size() const { return size_; }
  [[nodiscard]] bool Empty() const { return size_ == 0; }
  [[nodiscard]] size_t WordCount() const { return words_.size(); }

  [[nodiscard]] bool Get(size_t index) const {
    assert(index < size_ && "ValidityBitmap index out of range");
    return (words_[index / 64] & (1ULL << (index % 64))) != 0;
  }

  [[nodiscard]] bool operator[](size_t index) const { return Get(index); }

  void Set(size_t index, bool val) {
    assert(index < size_ && "ValidityBitmap index out of range");
    if (val) {
      words_[index / 64] |= (1ULL << (index % 64));
    } else {
      words_[index / 64] &= ~(1ULL << (index % 64));
    }
  }

  void SetBit(size_t index) {
    assert(index < size_ && "ValidityBitmap index out of range");
    words_[index / 64] |= (1ULL << (index % 64));
  }

  void ClearBit(size_t index) {
    assert(index < size_ && "ValidityBitmap index out of range");
    words_[index / 64] &= ~(1ULL << (index % 64));
  }

  [[nodiscard]] size_t CountValid() const;
  [[nodiscard]] size_t CountTrue() const { return CountValid(); }
  [[nodiscard]] bool AllValid() const { return CountValid() == size_; }
  [[nodiscard]] bool NoneValid() const { return CountValid() == 0; }

  [[nodiscard]] const std::vector<uint64_t>& Words() const { return words_; }
  [[nodiscard]] std::vector<uint64_t>& Words() { return words_; }

  void ToSelectionVector(SelectionVector* sel) const;

 private:
  void MaskTrailingBits();

  std::vector<uint64_t> words_;
  size_t size_{0};
};

// Selection vector holding indices of active rows in a batch / DataChunk,
// avoiding row-by-row memory copying.
class SelectionVector {
 public:
  SelectionVector() = default;
  explicit SelectionVector(size_t capacity);
  explicit SelectionVector(std::vector<uint32_t> indices);

  void Initialize(size_t count);
  void Clear() { indices_.clear(); }
  void Reserve(size_t capacity) { indices_.reserve(capacity); }
  void Resize(size_t size) { indices_.resize(size); }
  void PushBack(uint32_t index) { indices_.push_back(index); }

  [[nodiscard]] size_t Size() const { return indices_.size(); }
  [[nodiscard]] bool Empty() const { return indices_.empty(); }
  [[nodiscard]] size_t Capacity() const { return indices_.capacity(); }

  [[nodiscard]] uint32_t operator[](size_t index) const {
    assert(index < indices_.size() && "SelectionVector index out of range");
    return indices_[index];
  }

  [[nodiscard]] uint32_t& operator[](size_t index) {
    assert(index < indices_.size() && "SelectionVector index out of range");
    return indices_[index];
  }

  [[nodiscard]] uint32_t Get(size_t index) const { return (*this)[index]; }
  void Set(size_t index, uint32_t row_idx) { (*this)[index] = row_idx; }

  [[nodiscard]] RowMapping Rows() const noexcept {
    return {0, indices_.data()};
  }
  [[nodiscard]] const uint32_t* Data() const { return indices_.data(); }
  [[nodiscard]] uint32_t* Data() { return indices_.data(); }
  [[nodiscard]] const std::vector<uint32_t>& Indices() const {
    return indices_;
  }

 private:
  std::vector<uint32_t> indices_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_SELECTION_VECTOR_HPP
