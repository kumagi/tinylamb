/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/selection_vector.hpp"

#include <algorithm>
#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <numeric>
#include <utility>
#include <vector>

#if (defined(__x86_64__) || defined(__i386__)) && \
    (defined(__GNUC__) || defined(__clang__))
#include <immintrin.h>
#define TINYLAMB_SELVEC_X86 1
#elif defined(__aarch64__)
#include <arm_neon.h>
#endif

namespace tinylamb {

namespace {

enum class WordBitOp : uint8_t { kAnd, kOr, kNot };

template <WordBitOp Op>
inline uint64_t EvalScalarWord(uint64_t a, uint64_t b) {
  if constexpr (Op == WordBitOp::kAnd) {
    return a & b;
  } else if constexpr (Op == WordBitOp::kOr) {
    return a | b;
  } else {
    return ~a;
  }
}

#ifdef TINYLAMB_SELVEC_X86
bool HasAvx2() {
  static const bool supported = __builtin_cpu_supports("avx2");
  return supported;
}

bool HasAvx512Vl() {
  static const bool supported =
      __builtin_cpu_supports("avx512f") && __builtin_cpu_supports("avx512vl");
  return supported;
}

template <WordBitOp Op>
__attribute__((target("avx2"))) void BitwiseWordsAvx2(const uint64_t* a,
                                                      const uint64_t* b,
                                                      uint64_t* dst,
                                                      size_t count) {
  const __m256i ones = _mm256_set1_epi64x(-1);
  size_t i = 0;
  for (; i < (count & ~size_t{3}); i += 4) {
    const __m256i va =
        _mm256_loadu_si256(reinterpret_cast<const __m256i*>(a + i));
    __m256i res;
    if constexpr (Op == WordBitOp::kNot) {
      res = _mm256_xor_si256(va, ones);
    } else {
      const __m256i vb =
          _mm256_loadu_si256(reinterpret_cast<const __m256i*>(b + i));
      res = (Op == WordBitOp::kAnd) ? _mm256_and_si256(va, vb)
                                    : _mm256_or_si256(va, vb);
    }
    _mm256_storeu_si256(reinterpret_cast<__m256i*>(dst + i), res);
  }
  for (; i < count; ++i) {
    dst[i] = EvalScalarWord<Op>(a[i], b ? b[i] : 0);
  }
}

template <bool IsScatter>
__attribute__((target("avx512f,avx512vl"))) size_t
CompressBitsAvx512(const uint64_t* words, size_t word_count, size_t size,
                   const uint32_t* src, uint32_t* dst) {
  const __m256i offsets = _mm256_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7);
  size_t out_pos = 0;
  for (size_t word_idx = 0; word_idx < word_count; ++word_idx) {
    const size_t base = word_idx * 64;
    if (base >= size) {
      break;
    }
    uint64_t w = words[word_idx];
    const size_t valid_bits = std::min<size_t>(64, size - base);
    if (valid_bits < 64) {
      w &= (uint64_t{1} << valid_bits) - 1ULL;
    }
    if (w == 0) {
      continue;
    }
    if (w == ~uint64_t{0} && valid_bits == 64) {
      if constexpr (IsScatter) {
        std::memcpy(dst + out_pos, src + base, 64 * sizeof(uint32_t));
        out_pos += 64;
      } else {
        const auto b = static_cast<uint32_t>(base);
        for (uint32_t j = 0; j < 64; j += 8) {
          const __m256i pos = _mm256_add_epi32(
              offsets, _mm256_set1_epi32(std::bit_cast<int32_t>(b + j)));
          _mm256_storeu_si256(reinterpret_cast<__m256i*>(dst + out_pos), pos);
          out_pos += 8;
        }
      }
      continue;
    }
    size_t j = 0;
    const size_t vec_bits = IsScatter ? (valid_bits & ~size_t{7}) : 64;
    for (; j < vec_bits && w != 0; j += 8, w >>= 8) {
      const auto mask = static_cast<__mmask8>(w & 0xFFU);
      if (mask == 0) {
        continue;
      }
      const __m256i vals =
          IsScatter ? _mm256_loadu_si256(
                          reinterpret_cast<const __m256i*>(src + base + j))
                    : _mm256_add_epi32(offsets,
                                       _mm256_set1_epi32(std::bit_cast<int32_t>(
                                           static_cast<uint32_t>(base + j))));
      _mm256_mask_compressstoreu_epi32(dst + out_pos, mask, vals);
      out_pos +=
          static_cast<size_t>(std::popcount(static_cast<uint32_t>(mask)));
    }
    if constexpr (IsScatter) {
      while (w != 0) {
        dst[out_pos++] =
            src[base + j + static_cast<size_t>(std::countr_zero(w))];
        w &= w - 1;
      }
    }
  }
  return out_pos;
}
#endif

template <bool IsScatter>
size_t CompressBitsScalar(const uint64_t* words, size_t word_count, size_t size,
                          const uint32_t* src, uint32_t* dst) {
  size_t out_pos = 0;
  for (size_t word_idx = 0; word_idx < word_count; ++word_idx) {
    const size_t base = word_idx * 64;
    if (base >= size) {
      break;
    }
    uint64_t w = words[word_idx];
    const size_t valid_bits = std::min<size_t>(64, size - base);
    if (valid_bits < 64) {
      w &= (uint64_t{1} << valid_bits) - 1ULL;
    }
    if (w == 0) {
      continue;
    }
    if (w == ~uint64_t{0} && valid_bits == 64) {
      if constexpr (IsScatter) {
        std::memcpy(dst + out_pos, src + base, 64 * sizeof(uint32_t));
      } else {
        const auto b = static_cast<uint32_t>(base);
        for (uint32_t i = 0; i < 64; ++i) {
          dst[out_pos + i] = b + i;
        }
      }
      out_pos += 64;
      continue;
    }
    while (w != 0) {
      const size_t bit = base + static_cast<size_t>(std::countr_zero(w));
      dst[out_pos++] = IsScatter ? src[bit] : static_cast<uint32_t>(bit);
      w &= w - 1;
    }
  }
  return out_pos;
}

template <WordBitOp Op>
void BitwiseWords(const uint64_t* a, const uint64_t* b, uint64_t* dst,
                  size_t count) {
#ifdef TINYLAMB_SELVEC_X86
  if (count >= 4 && HasAvx2()) {
    BitwiseWordsAvx2<Op>(a, b, dst, count);
    return;
  }
#elif defined(__aarch64__)
  size_t i = 0;
  for (; i < (count & ~size_t{1}); i += 2) {
    const uint64x2_t va = vld1q_u64(a + i);
    uint64x2_t res;
    if constexpr (Op == WordBitOp::kAnd) {
      res = vandq_u64(va, vld1q_u64(b + i));
    } else if constexpr (Op == WordBitOp::kOr) {
      res = vorrq_u64(va, vld1q_u64(b + i));
    } else {
      res = vreinterpretq_u64_u32(vmvnq_u32(vreinterpretq_u32_u64(va)));
    }
    vst1q_u64(dst + i, res);
  }
  for (; i < count; ++i) {
    dst[i] = EvalScalarWord<Op>(a[i], b ? b[i] : 0);
  }
  return;
#endif
  for (size_t i = 0; i < count; ++i) {
    dst[i] = EvalScalarWord<Op>(a[i], b ? b[i] : 0);
  }
}

template <typename Pred>
void FilterIndices(const std::vector<uint32_t>& src, Pred&& pred,
                   SelectionVector* output, bool in_place) {
  if (in_place) {
    uint32_t* dst = output->Data();
    size_t write = 0;
    for (uint32_t idx : src) {
      if (pred(idx)) {
        dst[write++] = idx;
      }
    }
    output->Resize(write);
  } else {
    output->Clear();
    output->Reserve(src.size());
    for (uint32_t idx : src) {
      if (pred(idx)) {
        output->PushBack(idx);
      }
    }
  }
}

}  // namespace

ValidityBitmap::ValidityBitmap(size_t count, bool default_val) : size_(count) {
  Reset(count, default_val);
}

ValidityBitmap::ValidityBitmap(std::vector<uint64_t> words, size_t count)
    : words_(std::move(words)), size_(count) {
  const size_t expected_words = count == 0 ? 0 : ((count - 1) / 64) + 1;
  if (words_.size() != expected_words) {
    words_.resize(expected_words, 0);
  }
  MaskTrailingBits();
}

void ValidityBitmap::Reset(size_t count, bool default_val) {
  size_ = count;
  words_.assign((count + 63) / 64, default_val ? ~uint64_t{0} : uint64_t{0});
  MaskTrailingBits();
}

void ValidityBitmap::Resize(size_t count, bool default_val) {
  const size_t old_size = size_;
  const size_t old_word_count = words_.size();
  size_ = count;
  words_.resize((count + 63) / 64, default_val ? ~uint64_t{0} : uint64_t{0});
  if (count > old_size && default_val && old_word_count > 0) {
    const size_t remainder = old_size % 64;
    if (remainder != 0) {
      words_[old_word_count - 1] |= (~uint64_t{0}) << remainder;
    }
  }
  MaskTrailingBits();
}

void ValidityBitmap::Clear() {
  words_.clear();
  size_ = 0;
}

void ValidityBitmap::MaskTrailingBits() {
  const size_t expected_words = size_ == 0 ? 0 : ((size_ - 1) / 64) + 1;
  if (words_.size() > expected_words) {
    words_.resize(expected_words);
  }
  if (size_ == 0 || words_.empty()) {
    return;
  }
  const size_t remainder = size_ % 64;
  if (remainder != 0) {
    words_.back() &= (1ULL << remainder) - 1ULL;
  }
}

size_t ValidityBitmap::CountValid() const {
  size_t count = 0;
  for (uint64_t w : words_) {
    count += static_cast<size_t>(std::popcount(w));
  }
  return count;
}

ValidityBitmap ValidityBitmap::BitwiseAnd(const ValidityBitmap& other) const {
  const size_t min_size = std::min(size_, other.size_);
  const size_t word_count = (min_size + 63) / 64;
  std::vector<uint64_t> result(word_count, 0);
  const size_t available_words =
      std::min({word_count, words_.size(), other.words_.size()});
  if (available_words > 0) {
    BitwiseWords<WordBitOp::kAnd>(words_.data(), other.words_.data(),
                                  result.data(), available_words);
  }
  return ValidityBitmap(std::move(result), min_size);
}

ValidityBitmap ValidityBitmap::BitwiseOr(const ValidityBitmap& other) const {
  const size_t max_size = std::max(size_, other.size_);
  const size_t word_count = (max_size + 63) / 64;
  std::vector<uint64_t> result(word_count, 0);
  const size_t common =
      std::min({word_count, words_.size(), other.words_.size()});
  if (common > 0) {
    BitwiseWords<WordBitOp::kOr>(words_.data(), other.words_.data(),
                                 result.data(), common);
  }
  for (size_t i = common; i < word_count; ++i) {
    const uint64_t w1 = i < words_.size() ? words_[i] : 0;
    const uint64_t w2 = i < other.words_.size() ? other.words_[i] : 0;
    result[i] = w1 | w2;
  }
  return ValidityBitmap(std::move(result), max_size);
}

ValidityBitmap ValidityBitmap::BitwiseNot() const {
  std::vector<uint64_t> result(words_.size());
  if (!words_.empty()) {
    BitwiseWords<WordBitOp::kNot>(words_.data(), nullptr, result.data(),
                                  words_.size());
  }
  return ValidityBitmap(std::move(result), size_);
}

ValidityBitmap& ValidityBitmap::operator&=(const ValidityBitmap& other) {
  const size_t min_size = std::min(size_, other.size_);
  const size_t word_count = (min_size + 63) / 64;
  const size_t available_words =
      std::min({word_count, words_.size(), other.words_.size()});
  words_.resize(word_count, 0);
  if (available_words > 0) {
    BitwiseWords<WordBitOp::kAnd>(words_.data(), other.words_.data(),
                                  words_.data(), available_words);
  }
  for (size_t i = available_words; i < word_count; ++i) {
    words_[i] = 0;
  }
  size_ = min_size;
  MaskTrailingBits();
  return *this;
}

ValidityBitmap& ValidityBitmap::operator|=(const ValidityBitmap& other) {
  const size_t max_size = std::max(size_, other.size_);
  const size_t word_count = (max_size + 63) / 64;
  const size_t old_words = words_.size();
  words_.resize(word_count, 0);
  const size_t common = std::min({word_count, old_words, other.words_.size()});
  if (common > 0) {
    BitwiseWords<WordBitOp::kOr>(words_.data(), other.words_.data(),
                                 words_.data(), common);
  }
  for (size_t i = common; i < word_count && i < other.words_.size(); ++i) {
    words_[i] |= other.words_[i];
  }
  size_ = max_size;
  MaskTrailingBits();
  return *this;
}

void ValidityBitmap::ToSelectionVector(SelectionVector* sel) const {
  if (sel == nullptr) {
    return;
  }
  sel->Clear();
  if (size_ == 0 || words_.empty()) {
    return;
  }
  const size_t total_valid = CountValid();
  if (total_valid == 0) {
    return;
  }
  sel->Resize(total_valid);
  uint32_t* out = sel->Data();
#ifdef TINYLAMB_SELVEC_X86
  if (HasAvx512Vl()) {
    sel->Resize(CompressBitsAvx512<false>(words_.data(), words_.size(), size_,
                                          nullptr, out));
    return;
  }
#endif
  sel->Resize(CompressBitsScalar<false>(words_.data(), words_.size(), size_,
                                        nullptr, out));
}

void ValidityBitmap::ToContiguousRanges(std::vector<RowRange>* out,
                                        uint32_t base) const {
  if (out == nullptr) {
    return;
  }
  out->clear();
  if (size_ == 0 || words_.empty()) {
    return;
  }
  auto append_range = [&](uint32_t start, uint32_t len) {
    if (!out->empty() && out->back().start + out->back().length == start) {
      out->back().length += len;
    } else {
      out->push_back(RowRange{.start = start, .length = len});
    }
  };
  for (size_t word_idx = 0; word_idx < words_.size(); ++word_idx) {
    const size_t word_start = word_idx * 64;
    if (word_start >= size_) {
      break;
    }
    uint64_t w = words_[word_idx];
    if (w == 0) {
      continue;
    }
    const uint32_t word_base = base + static_cast<uint32_t>(word_start);
    const size_t valid_bits = std::min<size_t>(64, size_ - word_start);
    if (valid_bits < 64) {
      w &= (uint64_t{1} << valid_bits) - 1ULL;
    }
    if (w == ~uint64_t{0} && valid_bits == 64) {
      append_range(word_base, 64);
      continue;
    }
    uint32_t bit_offset = 0;
    while (w != 0) {
      const auto zeros = static_cast<uint32_t>(std::countr_zero(w));
      w >>= zeros;
      bit_offset += zeros;
      const auto ones = static_cast<uint32_t>(std::countr_one(w));
      append_range(word_base + bit_offset, ones);
      if (ones >= 64) {
        break;
      }
      w >>= ones;
      bit_offset += ones;
    }
  }
}

size_t ValidityBitmap::RankScatter(const uint32_t* src, uint32_t* dst) const {
  if (src == nullptr || dst == nullptr || size_ == 0 || words_.empty()) {
    return 0;
  }
#ifdef TINYLAMB_SELVEC_X86
  if (HasAvx512Vl()) {
    return CompressBitsAvx512<true>(words_.data(), words_.size(), size_, src,
                                    dst);
  }
#endif
  return CompressBitsScalar<true>(words_.data(), words_.size(), size_, src,
                                  dst);
}

SelectionVector::SelectionVector(size_t capacity) {
  indices_.reserve(capacity);
}

SelectionVector::SelectionVector(std::vector<uint32_t> indices)
    : indices_(std::move(indices)) {}

void SelectionVector::Initialize(size_t count) {
  if (count > static_cast<size_t>(std::numeric_limits<uint32_t>::max()) + 1) {
    indices_.clear();
    return;
  }
  indices_.resize(count);
  std::iota(indices_.begin(), indices_.end(), 0U);
}

void SelectionVector::Filter(const ValidityBitmap& validity,
                             SelectionVector* output) const {
  assert(output != nullptr);
  FilterIndices(
      indices_,
      [&](uint32_t idx) { return idx < validity.Size() && validity.Get(idx); },
      output, output == this);
}

void SelectionVector::Filter(const std::function<bool(uint32_t)>& pred,
                             SelectionVector* output) const {
  assert(output != nullptr);
  FilterIndices(indices_, pred, output, output == this);
}

SelectionVector SelectionVector::Slice(size_t offset, size_t count) const {
  if (offset >= indices_.size()) {
    return SelectionVector{};
  }
  const size_t actual_count = std::min(count, indices_.size() - offset);
  std::vector<uint32_t> sliced(
      indices_.begin() + static_cast<std::ptrdiff_t>(offset),
      indices_.begin() + static_cast<std::ptrdiff_t>(offset) +
          static_cast<std::ptrdiff_t>(actual_count));
  return SelectionVector(std::move(sliced));
}

ValidityBitmap SelectionVector::ToValidityBitmap(size_t batch_size) const {
  ValidityBitmap bm(batch_size, false);
  for (uint32_t idx : indices_) {
    if (idx < batch_size) {
      bm.SetBit(idx);
    }
  }
  return bm;
}

}  // namespace tinylamb
