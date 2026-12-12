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

__attribute__((target("avx2"))) void BitwiseAndWordsAvx2(const uint64_t* a,
                                                         const uint64_t* b,
                                                         uint64_t* dst,
                                                         size_t count) {
  size_t i = 0;
  const size_t vec_end = count & ~size_t{3};
  for (; i < vec_end; i += 4) {
    const __m256i va =
        _mm256_loadu_si256(reinterpret_cast<const __m256i*>(a + i));
    const __m256i vb =
        _mm256_loadu_si256(reinterpret_cast<const __m256i*>(b + i));
    _mm256_storeu_si256(reinterpret_cast<__m256i*>(dst + i),
                        _mm256_and_si256(va, vb));
  }
  for (; i < count; ++i) {
    dst[i] = a[i] & b[i];
  }
}

__attribute__((target("avx2"))) void BitwiseOrWordsAvx2(const uint64_t* a,
                                                        const uint64_t* b,
                                                        uint64_t* dst,
                                                        size_t count) {
  size_t i = 0;
  const size_t vec_end = count & ~size_t{3};
  for (; i < vec_end; i += 4) {
    const __m256i va =
        _mm256_loadu_si256(reinterpret_cast<const __m256i*>(a + i));
    const __m256i vb =
        _mm256_loadu_si256(reinterpret_cast<const __m256i*>(b + i));
    _mm256_storeu_si256(reinterpret_cast<__m256i*>(dst + i),
                        _mm256_or_si256(va, vb));
  }
  for (; i < count; ++i) {
    dst[i] = a[i] | b[i];
  }
}

__attribute__((target("avx2"))) void BitwiseNotWordsAvx2(const uint64_t* src,
                                                         uint64_t* dst,
                                                         size_t count) {
  const __m256i ones = _mm256_set1_epi64x(-1);
  size_t i = 0;
  const size_t vec_end = count & ~size_t{3};
  for (; i < vec_end; i += 4) {
    const __m256i v =
        _mm256_loadu_si256(reinterpret_cast<const __m256i*>(src + i));
    _mm256_storeu_si256(reinterpret_cast<__m256i*>(dst + i),
                        _mm256_xor_si256(v, ones));
  }
  for (; i < count; ++i) {
    dst[i] = ~src[i];
  }
}

__attribute__((target("avx512f,avx512vl"))) size_t ToSelectionVectorAvx512(
    const uint64_t* words, size_t word_count, size_t size, uint32_t* out) {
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
      const auto b = static_cast<uint32_t>(base);
      for (uint32_t j = 0; j < 64; j += 8) {
        const __m256i pos = _mm256_add_epi32(
            offsets, _mm256_set1_epi32(std::bit_cast<int32_t>(b + j)));
        _mm256_storeu_si256(reinterpret_cast<__m256i*>(out + out_pos), pos);
        out_pos += 8;
      }
      continue;
    }
    const auto b = static_cast<uint32_t>(base);
    for (uint32_t j = 0; j < 64 && w != 0; j += 8, w >>= 8) {
      const auto mask = static_cast<__mmask8>(w & 0xFFU);
      if (mask == 0) {
        continue;
      }
      const __m256i pos = _mm256_add_epi32(
          offsets, _mm256_set1_epi32(std::bit_cast<int32_t>(b + j)));
      _mm256_mask_compressstoreu_epi32(out + out_pos, mask, pos);
      out_pos +=
          static_cast<size_t>(std::popcount(static_cast<uint32_t>(mask)));
    }
  }
  return out_pos;
}

__attribute__((target("avx512f,avx512vl"))) size_t
RankScatterAvx512(const uint64_t* words, size_t word_count, size_t size,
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
      std::memcpy(dst + out_pos, src + base, 64 * sizeof(uint32_t));
      out_pos += 64;
      continue;
    }
    size_t j = 0;
    const size_t vec_bits = valid_bits & ~size_t{7};
    for (; j < vec_bits && w != 0; j += 8, w >>= 8) {
      const auto mask = static_cast<__mmask8>(w & 0xFFU);
      if (mask == 0) {
        continue;
      }
      const __m256i vals =
          _mm256_loadu_si256(reinterpret_cast<const __m256i*>(src + base + j));
      _mm256_mask_compressstoreu_epi32(dst + out_pos, mask, vals);
      out_pos +=
          static_cast<size_t>(std::popcount(static_cast<uint32_t>(mask)));
    }
    while (w != 0) {
      const int bit = std::countr_zero(w);
      dst[out_pos++] = src[base + j + static_cast<size_t>(bit)];
      w &= w - 1;
    }
  }
  return out_pos;
}
#endif

void BitwiseAndWords(const uint64_t* a, const uint64_t* b, uint64_t* dst,
                     size_t count) {
#ifdef TINYLAMB_SELVEC_X86
  if (count >= 4 && HasAvx2()) {
    BitwiseAndWordsAvx2(a, b, dst, count);
    return;
  }
#elif defined(__aarch64__)
  size_t i = 0;
  const size_t vec_end = count & ~size_t{1};
  for (; i < vec_end; i += 2) {
    vst1q_u64(dst + i, vandq_u64(vld1q_u64(a + i), vld1q_u64(b + i)));
  }
  for (; i < count; ++i) {
    dst[i] = a[i] & b[i];
  }
  return;
#endif
  for (size_t i = 0; i < count; ++i) {
    dst[i] = a[i] & b[i];
  }
}

void BitwiseOrWords(const uint64_t* a, const uint64_t* b, uint64_t* dst,
                    size_t count) {
#ifdef TINYLAMB_SELVEC_X86
  if (count >= 4 && HasAvx2()) {
    BitwiseOrWordsAvx2(a, b, dst, count);
    return;
  }
#elif defined(__aarch64__)
  size_t i = 0;
  const size_t vec_end = count & ~size_t{1};
  for (; i < vec_end; i += 2) {
    vst1q_u64(dst + i, vorrq_u64(vld1q_u64(a + i), vld1q_u64(b + i)));
  }
  for (; i < count; ++i) {
    dst[i] = a[i] | b[i];
  }
  return;
#endif
  for (size_t i = 0; i < count; ++i) {
    dst[i] = a[i] | b[i];
  }
}

void BitwiseNotWords(const uint64_t* src, uint64_t* dst, size_t count) {
#ifdef TINYLAMB_SELVEC_X86
  if (count >= 4 && HasAvx2()) {
    BitwiseNotWordsAvx2(src, dst, count);
    return;
  }
#elif defined(__aarch64__)
  size_t i = 0;
  const size_t vec_end = count & ~size_t{1};
  for (; i < vec_end; i += 2) {
    const uint32x4_t v = vreinterpretq_u32_u64(vld1q_u64(src + i));
    vst1q_u64(dst + i, vreinterpretq_u64_u32(vmvnq_u32(v)));
  }
  for (; i < count; ++i) {
    dst[i] = ~src[i];
  }
  return;
#endif
  for (size_t i = 0; i < count; ++i) {
    dst[i] = ~src[i];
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
  const size_t word_count = (count + 63) / 64;
  words_.assign(word_count, default_val ? ~uint64_t{0} : uint64_t{0});
  MaskTrailingBits();
}

void ValidityBitmap::Resize(size_t count, bool default_val) {
  const size_t old_size = size_;
  const size_t old_word_count = words_.size();
  const size_t new_word_count = (count + 63) / 64;
  size_ = count;
  words_.resize(new_word_count, default_val ? ~uint64_t{0} : uint64_t{0});
  if (count > old_size && default_val && old_word_count > 0) {
    // If the last word of old_size had unused bits masked out, fill them.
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
    const uint64_t mask = (1ULL << remainder) - 1ULL;
    words_.back() &= mask;
  }
}

size_t ValidityBitmap::CountValid() const {
  size_t c0 = 0;
  size_t c1 = 0;
  size_t c2 = 0;
  size_t c3 = 0;
  const size_t n = words_.size();
  const size_t unrolled = n & ~size_t{3};
  for (size_t i = 0; i < unrolled; i += 4) {
    c0 += static_cast<size_t>(std::popcount(words_[i]));
    c1 += static_cast<size_t>(std::popcount(words_[i + 1]));
    c2 += static_cast<size_t>(std::popcount(words_[i + 2]));
    c3 += static_cast<size_t>(std::popcount(words_[i + 3]));
  }
  size_t count = (c0 + c1) + (c2 + c3);
  for (size_t i = unrolled; i < n; ++i) {
    count += static_cast<size_t>(std::popcount(words_[i]));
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
    BitwiseAndWords(words_.data(), other.words_.data(), result.data(),
                    available_words);
  }
  ValidityBitmap res(std::move(result), min_size);
  return res;
}

ValidityBitmap ValidityBitmap::BitwiseOr(const ValidityBitmap& other) const {
  const size_t max_size = std::max(size_, other.size_);
  const size_t word_count = (max_size + 63) / 64;
  std::vector<uint64_t> result(word_count, 0);
  const size_t common =
      std::min({word_count, words_.size(), other.words_.size()});
  if (common > 0) {
    BitwiseOrWords(words_.data(), other.words_.data(), result.data(), common);
  }
  for (size_t i = common; i < word_count; ++i) {
    const uint64_t w1 = i < words_.size() ? words_[i] : 0;
    const uint64_t w2 = i < other.words_.size() ? other.words_[i] : 0;
    result[i] = w1 | w2;
  }
  ValidityBitmap res(std::move(result), max_size);
  return res;
}

ValidityBitmap ValidityBitmap::BitwiseNot() const {
  std::vector<uint64_t> result(words_.size());
  if (!words_.empty()) {
    BitwiseNotWords(words_.data(), result.data(), words_.size());
  }
  ValidityBitmap res(std::move(result), size_);
  return res;
}

ValidityBitmap& ValidityBitmap::operator&=(const ValidityBitmap& other) {
  const size_t min_size = std::min(size_, other.size_);
  const size_t word_count = (min_size + 63) / 64;
  const size_t available_words =
      std::min({word_count, words_.size(), other.words_.size()});
  words_.resize(word_count, 0);
  if (available_words > 0) {
    BitwiseAndWords(words_.data(), other.words_.data(), words_.data(),
                    available_words);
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
    BitwiseOrWords(words_.data(), other.words_.data(), words_.data(), common);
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
  size_t out_pos = 0;
#ifdef TINYLAMB_SELVEC_X86
  if (HasAvx512Vl()) {
    out_pos = ToSelectionVectorAvx512(words_.data(), words_.size(), size_, out);
    sel->Resize(out_pos);
    return;
  }
#endif
  for (size_t word_idx = 0; word_idx < words_.size(); ++word_idx) {
    const size_t base = word_idx * 64;
    if (base >= size_) {
      break;
    }
    uint64_t w = words_[word_idx];
    const size_t valid_bits = std::min<size_t>(64, size_ - base);
    if (valid_bits < 64) {
      w &= (uint64_t{1} << valid_bits) - 1ULL;
    }
    if (w == 0) {
      continue;
    }
    if (w == ~uint64_t{0} && valid_bits == 64) {
      const auto b = static_cast<uint32_t>(base);
      for (uint32_t i = 0; i < 64; ++i) {
        out[out_pos + i] = b + i;
      }
      out_pos += 64;
      continue;
    }
    while (w != 0) {
      const int bit = std::countr_zero(w);
      out[out_pos++] = static_cast<uint32_t>(base + static_cast<size_t>(bit));
      w &= w - 1;  // Clear lowest set bit
    }
  }
  sel->Resize(out_pos);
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
      if (!out->empty() &&
          out->back().start + out->back().length == word_base) {
        out->back().length += 64;
      } else {
        out->push_back(RowRange{.start = word_base, .length = 64});
      }
      continue;
    }
    uint32_t bit_offset = 0;
    while (w != 0) {
      const auto zeros = static_cast<uint32_t>(std::countr_zero(w));
      w >>= zeros;
      bit_offset += zeros;
      const auto ones = static_cast<uint32_t>(std::countr_one(w));
      const uint32_t run_start = word_base + bit_offset;
      if (!out->empty() &&
          out->back().start + out->back().length == run_start) {
        out->back().length += ones;
      } else {
        out->push_back(RowRange{.start = run_start, .length = ones});
      }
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
    return RankScatterAvx512(words_.data(), words_.size(), size_, src, dst);
  }
#endif
  size_t out_pos = 0;
  for (size_t word_idx = 0; word_idx < words_.size(); ++word_idx) {
    const size_t base = word_idx * 64;
    if (base >= size_) {
      break;
    }
    uint64_t w = words_[word_idx];
    const size_t valid_bits = std::min<size_t>(64, size_ - base);
    if (valid_bits < 64) {
      w &= (uint64_t{1} << valid_bits) - 1ULL;
    }
    if (w == 0) {
      continue;
    }
    if (w == ~uint64_t{0} && valid_bits == 64) {
      std::memcpy(dst + out_pos, src + base, 64 * sizeof(uint32_t));
      out_pos += 64;
      continue;
    }
    while (w != 0) {
      const int bit = std::countr_zero(w);
      dst[out_pos++] = src[base + static_cast<size_t>(bit)];
      w &= w - 1;
    }
  }
  return out_pos;
}

SelectionVector::SelectionVector(size_t capacity) {
  indices_.reserve(capacity);
}

SelectionVector::SelectionVector(std::vector<uint32_t> indices)
    : indices_(std::move(indices)) {}

void SelectionVector::Initialize(size_t count) {
  // Indices are uint32_t; a larger batch cannot be represented.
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
  if (output == this) {
    std::erase_if(output->indices_, [&](uint32_t idx) {
      return idx >= validity.Size() || !validity.Get(idx);
    });
    return;
  }
  output->Clear();
  output->Reserve(indices_.size());
  for (uint32_t idx : indices_) {
    if (idx < validity.Size() && validity.Get(idx)) {
      output->PushBack(idx);
    }
  }
}

void SelectionVector::Filter(const std::function<bool(uint32_t)>& pred,
                             SelectionVector* output) const {
  assert(output != nullptr);
  if (output == this) {
    std::erase_if(output->indices_, std::not_fn(std::cref(pred)));
    return;
  }
  output->Clear();
  output->Reserve(indices_.size());
  for (uint32_t idx : indices_) {
    if (pred(idx)) {
      output->PushBack(idx);
    }
  }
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
