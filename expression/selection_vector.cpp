/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/selection_vector.hpp"

#include <algorithm>
#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <numeric>
#include <utility>
#include <vector>

#if (defined(__x86_64__) || defined(__i386__)) && \
    (defined(__GNUC__) || defined(__clang__))
#include <immintrin.h>
#define TINYLAMB_SELVEC_X86 1
#endif

namespace tinylamb {

namespace {

#ifdef TINYLAMB_SELVEC_X86
bool HasAvx512Vl() {
  static const bool supported =
      __builtin_cpu_supports("avx512f") && __builtin_cpu_supports("avx512vl");
  return supported;
}

__attribute__((target("avx512f,avx512vl"))) size_t CompressBitsAvx512(
    const uint64_t* words, size_t word_count, size_t size, uint32_t* dst) {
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
        _mm256_storeu_si256(reinterpret_cast<__m256i*>(dst + out_pos), pos);
        out_pos += 8;
      }
      continue;
    }
    for (size_t j = 0; j < 64 && w != 0; j += 8, w >>= 8) {
      const auto mask = static_cast<__mmask8>(w & 0xFFU);
      if (mask == 0) {
        continue;
      }
      const __m256i vals =
          _mm256_add_epi32(offsets, _mm256_set1_epi32(std::bit_cast<int32_t>(
                                        static_cast<uint32_t>(base + j))));
      _mm256_mask_compressstoreu_epi32(dst + out_pos, mask, vals);
      out_pos +=
          static_cast<size_t>(std::popcount(static_cast<uint32_t>(mask)));
    }
  }
  return out_pos;
}
#endif

size_t CompressBitsScalar(const uint64_t* words, size_t word_count, size_t size,
                          uint32_t* dst) {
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
      for (uint32_t i = 0; i < 64; ++i) {
        dst[out_pos + i] = b + i;
      }
      out_pos += 64;
      continue;
    }
    while (w != 0) {
      dst[out_pos++] = static_cast<uint32_t>(
          base + static_cast<size_t>(std::countr_zero(w)));
      w &= w - 1;
    }
  }
  return out_pos;
}

}  // namespace

ValidityBitmap::ValidityBitmap(size_t count, bool default_val) : size_(count) {
  Reset(count, default_val);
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
    sel->Resize(CompressBitsAvx512(words_.data(), words_.size(), size_, out));
    return;
  }
#endif
  sel->Resize(CompressBitsScalar(words_.data(), words_.size(), size_, out));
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

}  // namespace tinylamb
