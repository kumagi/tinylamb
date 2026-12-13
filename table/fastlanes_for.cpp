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

#include "table/fastlanes_for.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <limits>
#include <utility>

#if defined(__ARM_NEON)
#include <arm_neon.h>
#define TINYLAMB_FLS_FOR_NEON 1
#else
#define TINYLAMB_FLS_FOR_NEON 0
#endif

#if (defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || \
     defined(_M_IX86)) &&                                           \
    (defined(__AVX512F__) || defined(__AVX2__))
#include <immintrin.h>
#if defined(__AVX512F__)
#define TINYLAMB_FLS_FOR_AVX512 1
#else
#define TINYLAMB_FLS_FOR_AVX512 0
#endif
#if defined(__AVX2__)
#define TINYLAMB_FLS_FOR_AVX2 1
#else
#define TINYLAMB_FLS_FOR_AVX2 0
#endif
#else
#define TINYLAMB_FLS_FOR_AVX512 0
#define TINYLAMB_FLS_FOR_AVX2 0
#endif

namespace tinylamb {

namespace {

constexpr std::array<uint8_t, 4> kMagic{'F', 'L', 'S', '4'};
constexpr size_t kStepsPerVector =
    kFastLanesVectorSize / kFastLanesLanes;                           // 64
constexpr size_t kLaneRowBytes = kFastLanesLanes * sizeof(uint32_t);  // 64

inline void AppendU32(std::vector<uint8_t>* out, uint32_t v) {
  const size_t pos = out->size();
  out->resize(pos + 4);
  std::memcpy(out->data() + pos, &v, 4);
}

inline void AppendI64(std::vector<uint8_t>* out, int64_t v) {
  const size_t pos = out->size();
  out->resize(pos + 8);
  std::memcpy(out->data() + pos, &v, 8);
}

inline uint32_t ReadU32(const uint8_t* p) noexcept {
  uint32_t v = 0;
  std::memcpy(&v, p, 4);
  return v;
}

[[maybe_unused]] inline void WriteU32(uint8_t* p, uint32_t v) noexcept {
  std::memcpy(p, &v, 4);
}

inline int64_t ReadI64(const uint8_t* p) noexcept {
  int64_t v = 0;
  std::memcpy(&v, p, 8);
  return v;
}

inline bool IsNullBit(const uint8_t* bitmap, size_t idx) noexcept {
  return ((bitmap[idx >> 3] >> (idx & 7U)) & 1U) != 0;
}

// Packs 1024 uint32_t deltas directly into unaligned byte destination `dst`
// (bw * 64 bytes for 16-lane interleaved 32-bit words; total bw * 128 bytes).
void PackVector16LaneBytes(const uint32_t* deltas, uint8_t bw,
                           uint8_t* dst) noexcept {
  if (bw == 0) {
    return;
  }
  const size_t total_bytes = static_cast<size_t>(bw) * 128U;
  if (bw == 32) {
    std::memcpy(dst, deltas, kFastLanesVectorSize * sizeof(uint32_t));
    return;
  }
  std::memset(dst, 0, total_bytes);
  const uint32_t mask = (uint32_t{1} << bw) - 1U;
#if TINYLAMB_FLS_FOR_AVX512
  const __m512i vmask = _mm512_set1_epi32(static_cast<int>(mask));
  for (size_t step = 0; step < kStepsPerVector; ++step) {
    const size_t bit_pos = step * bw;
    const size_t word_idx = bit_pos >> 5;
    const auto bit_off = static_cast<unsigned>(bit_pos & 31U);
    const __m512i v = _mm512_and_si512(
        _mm512_loadu_si512(deltas + (step * kFastLanesLanes)), vmask);
    uint8_t* w0 = dst + (word_idx * kLaneRowBytes);
    const __m128i voff = _mm_cvtsi32_si128(static_cast<int>(bit_off));
    const __m512i cur0 = _mm512_loadu_si512(w0);
    _mm512_storeu_si512(w0, _mm512_or_si512(cur0, _mm512_sll_epi32(v, voff)));
    if (bit_off + bw > 32U) {
      uint8_t* w1 = w0 + kLaneRowBytes;
      const __m128i vhi = _mm_cvtsi32_si128(static_cast<int>(32U - bit_off));
      const __m512i cur1 = _mm512_loadu_si512(w1);
      _mm512_storeu_si512(w1, _mm512_or_si512(cur1, _mm512_srl_epi32(v, vhi)));
    }
  }
#elif TINYLAMB_FLS_FOR_AVX2
  const __m256i vmask = _mm256_set1_epi32(static_cast<int>(mask));
  for (size_t step = 0; step < kStepsPerVector; ++step) {
    const size_t bit_pos = step * bw;
    const size_t word_idx = bit_pos >> 5;
    const auto bit_off = static_cast<unsigned>(bit_pos & 31U);
    const uint32_t* srow = deltas + (step * kFastLanesLanes);
    uint8_t* w0 = dst + (word_idx * kLaneRowBytes);
    const __m128i voff = _mm_cvtsi32_si128(static_cast<int>(bit_off));
    const __m128i vhi = _mm_cvtsi32_si128(static_cast<int>(32U - bit_off));
    for (size_t g = 0; g < kFastLanesLanes; g += 8U) {
      const __m256i v = _mm256_and_si256(
          _mm256_loadu_si256(reinterpret_cast<const __m256i*>(srow + g)),
          vmask);
      uint8_t* p0 = w0 + (g * sizeof(uint32_t));
      const __m256i cur0 =
          _mm256_loadu_si256(reinterpret_cast<const __m256i*>(p0));
      _mm256_storeu_si256(reinterpret_cast<__m256i*>(p0),
                          _mm256_or_si256(cur0, _mm256_sll_epi32(v, voff)));
      if (bit_off + bw > 32U) {
        uint8_t* p1 = p0 + kLaneRowBytes;
        const __m256i cur1 =
            _mm256_loadu_si256(reinterpret_cast<const __m256i*>(p1));
        _mm256_storeu_si256(reinterpret_cast<__m256i*>(p1),
                            _mm256_or_si256(cur1, _mm256_srl_epi32(v, vhi)));
      }
    }
  }
#else
  for (size_t step = 0; step < kStepsPerVector; ++step) {
    const size_t bit_pos = step * bw;
    const size_t word_idx = bit_pos >> 5;
    const auto bit_off = static_cast<unsigned>(bit_pos & 31U);
    const uint32_t* src_row = deltas + (step * kFastLanesLanes);
    uint8_t* dst_w0 = dst + (word_idx * kLaneRowBytes);
    if (bit_off + bw <= 32U) {
      for (size_t l = 0; l < kFastLanesLanes; ++l) {
        const uint32_t cur = ReadU32(dst_w0 + (l * 4U));
        WriteU32(dst_w0 + (l * 4U), cur | ((src_row[l] & mask) << bit_off));
      }
    } else {
      uint8_t* dst_w1 = dst_w0 + kLaneRowBytes;
      const unsigned hi_shift = 32U - bit_off;
      for (size_t l = 0; l < kFastLanesLanes; ++l) {
        const uint32_t v = src_row[l] & mask;
        WriteU32(dst_w0 + (l * 4U),
                 ReadU32(dst_w0 + (l * 4U)) | (v << bit_off));
        WriteU32(dst_w1 + (l * 4U),
                 ReadU32(dst_w1 + (l * 4U)) | (v >> hi_shift));
      }
    }
  }
#endif
}

#if TINYLAMB_FLS_FOR_NEON
inline uint32x4_t LoadU32x4Neon(const uint8_t* p) noexcept {
  alignas(16) uint32_t tmp[4];
  std::memcpy(tmp, p, sizeof(tmp));
  return vld1q_u32(tmp);
}
#endif

// Single-pass 16-lane unpack + Frame-of-Reference `base + delta` directly from
// unaligned packed bytes `src` into `out[0..valid_count-1]` (zero 4 KiB staging
// array, zero `aligned_words` copy).
template <unsigned BW>
void UnpackVector16LaneI64Fixed(const uint8_t* __restrict src, int64_t base,
                                size_t valid_count,
                                int64_t* __restrict out) noexcept {
  const uint64_t base_u = static_cast<uint64_t>(base);
  const uint32_t mask_s =
      (BW == 32U) ? 0xFFFFFFFFU : ((uint32_t{1} << BW) - 1U);
  const size_t full_steps = valid_count / kFastLanesLanes;
  const size_t rem = valid_count % kFastLanesLanes;

#if TINYLAMB_FLS_FOR_AVX512
  const __m512i vmask = _mm512_set1_epi32(static_cast<int>(mask_s));
  const __m512i vbase = _mm512_set1_epi64(static_cast<long long>(base_u));
  auto unpack_step = [&](size_t step) noexcept -> __m512i {
    const size_t bit_pos = step * BW;
    const size_t word_idx = bit_pos >> 5;
    const auto bit_off = static_cast<unsigned>(bit_pos & 31U);
    const uint8_t* w0 = src + (word_idx * kLaneRowBytes);
    if constexpr (BW == 32U) {
      return _mm512_loadu_si512(w0);
    } else {
      const __m128i voff = _mm_cvtsi32_si128(static_cast<int>(bit_off));
      const __m512i lo = _mm512_srl_epi32(_mm512_loadu_si512(w0), voff);
      if (bit_off + BW <= 32U) {
        return _mm512_and_si512(lo, vmask);
      }
      const __m128i vhi = _mm_cvtsi32_si128(static_cast<int>(32U - bit_off));
      const __m512i hi =
          _mm512_sll_epi32(_mm512_loadu_si512(w0 + kLaneRowBytes), vhi);
      return _mm512_and_si512(_mm512_or_si512(lo, hi), vmask);
    }
  };
  for (size_t step = 0; step < full_steps; ++step) {
    const __m512i v = unpack_step(step);
    const __m512i lo64 = _mm512_cvtepu32_epi64(_mm512_castsi512_si256(v));
    const __m512i hi64 = _mm512_cvtepu32_epi64(_mm512_extracti64x4_epi64(v, 1));
    int64_t* dst = out + (step * kFastLanesLanes);
    _mm512_storeu_si512(dst, _mm512_add_epi64(vbase, lo64));
    _mm512_storeu_si512(dst + 8, _mm512_add_epi64(vbase, hi64));
  }
  if (rem > 0) {
    const __m512i v = unpack_step(full_steps);
    alignas(64) uint32_t tail[kFastLanesLanes];
    _mm512_store_si512(tail, v);
    int64_t* dst = out + (full_steps * kFastLanesLanes);
    for (size_t l = 0; l < rem; ++l) {
      dst[l] = static_cast<int64_t>(base_u + static_cast<uint64_t>(tail[l]));
    }
  }
#elif TINYLAMB_FLS_FOR_AVX2
  const __m256i vmask = _mm256_set1_epi32(static_cast<int>(mask_s));
  const __m256i vbase = _mm256_set1_epi64x(static_cast<long long>(base_u));
  auto unpack_half = [&](const uint8_t* w0,
                         unsigned bit_off) noexcept -> __m256i {
    if constexpr (BW == 32U) {
      return _mm256_loadu_si256(reinterpret_cast<const __m256i*>(w0));
    } else {
      const __m128i voff = _mm_cvtsi32_si128(static_cast<int>(bit_off));
      const __m256i lo = _mm256_srl_epi32(
          _mm256_loadu_si256(reinterpret_cast<const __m256i*>(w0)), voff);
      if (bit_off + BW <= 32U) {
        return _mm256_and_si256(lo, vmask);
      }
      const __m128i vhi = _mm_cvtsi32_si128(static_cast<int>(32U - bit_off));
      const __m256i hi = _mm256_sll_epi32(
          _mm256_loadu_si256(
              reinterpret_cast<const __m256i*>(w0 + kLaneRowBytes)),
          vhi);
      return _mm256_and_si256(_mm256_or_si256(lo, hi), vmask);
    }
  };
  for (size_t step = 0; step < full_steps; ++step) {
    const size_t bit_pos = step * BW;
    const size_t word_idx = bit_pos >> 5;
    const auto bit_off = static_cast<unsigned>(bit_pos & 31U);
    const uint8_t* w0 = src + (word_idx * kLaneRowBytes);
    int64_t* dst = out + (step * kFastLanesLanes);
    for (size_t g = 0; g < kFastLanesLanes; g += 8U) {
      const __m256i v = unpack_half(w0 + (g * 4U), bit_off);
      const __m256i lo64 = _mm256_cvtepu32_epi64(_mm256_castsi256_si128(v));
      const __m256i hi64 =
          _mm256_cvtepu32_epi64(_mm256_extracti128_si256(v, 1));
      _mm256_storeu_si256(reinterpret_cast<__m256i*>(dst + g),
                          _mm256_add_epi64(vbase, lo64));
      _mm256_storeu_si256(reinterpret_cast<__m256i*>(dst + g + 4),
                          _mm256_add_epi64(vbase, hi64));
    }
  }
  if (rem > 0) {
    const size_t bit_pos = full_steps * BW;
    const size_t word_idx = bit_pos >> 5;
    const auto bit_off = static_cast<unsigned>(bit_pos & 31U);
    const uint8_t* w0 = src + (word_idx * kLaneRowBytes);
    int64_t* dst = out + (full_steps * kFastLanesLanes);
    for (size_t l = 0; l < rem; ++l) {
      uint32_t d = ReadU32(w0 + (l * 4U)) >> bit_off;
      if (bit_off + BW > 32U) {
        d |= ReadU32(w0 + kLaneRowBytes + (l * 4U)) << (32U - bit_off);
      }
      dst[l] = static_cast<int64_t>(base_u + static_cast<uint64_t>(d & mask_s));
    }
  }
#elif TINYLAMB_FLS_FOR_NEON
  const uint32x4_t vmask = vdupq_n_u32(mask_s);
  const uint64x2_t vbase = vdupq_n_u64(base_u);
  for (size_t step = 0; step < full_steps; ++step) {
    const size_t bit_pos = step * BW;
    const size_t word_idx = bit_pos >> 5;
    const int bit_off = static_cast<int>(bit_pos & 31U);
    const uint8_t* w0 = src + (word_idx * kLaneRowBytes);
    int64_t* dst = out + (step * kFastLanesLanes);
    const int32x4_t rshift0 = vdupq_n_s32(-bit_off);
    const int32x4_t lshift1 = vdupq_n_s32(32 - bit_off);
    for (size_t q = 0; q < kFastLanesLanes; q += 4U) {
      uint32x4_t d;
      if constexpr (BW == 32U) {
        d = LoadU32x4Neon(w0 + (q * 4U));
      } else if (bit_off + static_cast<int>(BW) <= 32) {
        d = vandq_u32(vshlq_u32(LoadU32x4Neon(w0 + (q * 4U)), rshift0), vmask);
      } else {
        const uint32x4_t lo = vshlq_u32(LoadU32x4Neon(w0 + (q * 4U)), rshift0);
        const uint32x4_t hi =
            vshlq_u32(LoadU32x4Neon(w0 + kLaneRowBytes + (q * 4U)), lshift1);
        d = vandq_u32(vorrq_u32(lo, hi), vmask);
      }
      const uint64x2_t lo64 = vaddq_u64(vmovl_u32(vget_low_u32(d)), vbase);
      const uint64x2_t hi64 = vaddq_u64(vmovl_u32(vget_high_u32(d)), vbase);
      vst1q_s64(dst + q, vreinterpretq_s64_u64(lo64));
      vst1q_s64(dst + q + 2, vreinterpretq_s64_u64(hi64));
    }
  }
  if (rem > 0) {
    const size_t bit_pos = full_steps * BW;
    const size_t word_idx = bit_pos >> 5;
    const auto bit_off = static_cast<unsigned>(bit_pos & 31U);
    const uint8_t* w0 = src + (word_idx * kLaneRowBytes);
    int64_t* dst = out + (full_steps * kFastLanesLanes);
    for (size_t l = 0; l < rem; ++l) {
      uint32_t d = ReadU32(w0 + (l * 4U)) >> bit_off;
      if (bit_off + BW > 32U) {
        d |= ReadU32(w0 + kLaneRowBytes + (l * 4U)) << (32U - bit_off);
      }
      dst[l] = static_cast<int64_t>(base_u + static_cast<uint64_t>(d & mask_s));
    }
  }
#else
  for (size_t step = 0; step < full_steps; ++step) {
    const size_t bit_pos = step * BW;
    const size_t word_idx = bit_pos >> 5;
    const auto bit_off = static_cast<unsigned>(bit_pos & 31U);
    const uint8_t* w0 = src + (word_idx * kLaneRowBytes);
    int64_t* dst = out + (step * kFastLanesLanes);
    if (bit_off + BW <= 32U) {
      for (size_t l = 0; l < kFastLanesLanes; ++l) {
        const uint32_t d = (ReadU32(w0 + (l * 4U)) >> bit_off) & mask_s;
        dst[l] = static_cast<int64_t>(base_u + static_cast<uint64_t>(d));
      }
    } else {
      const uint8_t* w1 = w0 + kLaneRowBytes;
      const unsigned hi_shift = 32U - bit_off;
      for (size_t l = 0; l < kFastLanesLanes; ++l) {
        const uint32_t d = ((ReadU32(w0 + (l * 4U)) >> bit_off) |
                            (ReadU32(w1 + (l * 4U)) << hi_shift)) &
                           mask_s;
        dst[l] = static_cast<int64_t>(base_u + static_cast<uint64_t>(d));
      }
    }
  }
  if (rem > 0) {
    const size_t bit_pos = full_steps * BW;
    const size_t word_idx = bit_pos >> 5;
    const auto bit_off = static_cast<unsigned>(bit_pos & 31U);
    const uint8_t* w0 = src + (word_idx * kLaneRowBytes);
    int64_t* dst = out + (full_steps * kFastLanesLanes);
    for (size_t l = 0; l < rem; ++l) {
      uint32_t d = ReadU32(w0 + (l * 4U)) >> bit_off;
      if (bit_off + BW > 32U) {
        d |= ReadU32(w0 + kLaneRowBytes + (l * 4U)) << (32U - bit_off);
      }
      dst[l] = static_cast<int64_t>(base_u + static_cast<uint64_t>(d & mask_s));
    }
  }
#endif
}

void UnpackVector16LaneI64(const uint8_t* src, uint8_t bw, int64_t base,
                           size_t valid_count, int64_t* out) noexcept {
  if (valid_count == 0) {
    return;
  }
  if (bw == 0) {
    std::fill(out, out + valid_count, base);
    return;
  }
  switch (bw) {
    case 1:
      UnpackVector16LaneI64Fixed<1>(src, base, valid_count, out);
      return;
    case 2:
      UnpackVector16LaneI64Fixed<2>(src, base, valid_count, out);
      return;
    case 3:
      UnpackVector16LaneI64Fixed<3>(src, base, valid_count, out);
      return;
    case 4:
      UnpackVector16LaneI64Fixed<4>(src, base, valid_count, out);
      return;
    case 5:
      UnpackVector16LaneI64Fixed<5>(src, base, valid_count, out);
      return;
    case 6:
      UnpackVector16LaneI64Fixed<6>(src, base, valid_count, out);
      return;
    case 7:
      UnpackVector16LaneI64Fixed<7>(src, base, valid_count, out);
      return;
    case 8:
      UnpackVector16LaneI64Fixed<8>(src, base, valid_count, out);
      return;
    case 9:
      UnpackVector16LaneI64Fixed<9>(src, base, valid_count, out);
      return;
    case 10:
      UnpackVector16LaneI64Fixed<10>(src, base, valid_count, out);
      return;
    case 11:
      UnpackVector16LaneI64Fixed<11>(src, base, valid_count, out);
      return;
    case 12:
      UnpackVector16LaneI64Fixed<12>(src, base, valid_count, out);
      return;
    case 13:
      UnpackVector16LaneI64Fixed<13>(src, base, valid_count, out);
      return;
    case 14:
      UnpackVector16LaneI64Fixed<14>(src, base, valid_count, out);
      return;
    case 15:
      UnpackVector16LaneI64Fixed<15>(src, base, valid_count, out);
      return;
    case 16:
      UnpackVector16LaneI64Fixed<16>(src, base, valid_count, out);
      return;
    case 17:
      UnpackVector16LaneI64Fixed<17>(src, base, valid_count, out);
      return;
    case 18:
      UnpackVector16LaneI64Fixed<18>(src, base, valid_count, out);
      return;
    case 19:
      UnpackVector16LaneI64Fixed<19>(src, base, valid_count, out);
      return;
    case 20:
      UnpackVector16LaneI64Fixed<20>(src, base, valid_count, out);
      return;
    case 21:
      UnpackVector16LaneI64Fixed<21>(src, base, valid_count, out);
      return;
    case 22:
      UnpackVector16LaneI64Fixed<22>(src, base, valid_count, out);
      return;
    case 23:
      UnpackVector16LaneI64Fixed<23>(src, base, valid_count, out);
      return;
    case 24:
      UnpackVector16LaneI64Fixed<24>(src, base, valid_count, out);
      return;
    case 25:
      UnpackVector16LaneI64Fixed<25>(src, base, valid_count, out);
      return;
    case 26:
      UnpackVector16LaneI64Fixed<26>(src, base, valid_count, out);
      return;
    case 27:
      UnpackVector16LaneI64Fixed<27>(src, base, valid_count, out);
      return;
    case 28:
      UnpackVector16LaneI64Fixed<28>(src, base, valid_count, out);
      return;
    case 29:
      UnpackVector16LaneI64Fixed<29>(src, base, valid_count, out);
      return;
    case 30:
      UnpackVector16LaneI64Fixed<30>(src, base, valid_count, out);
      return;
    case 31:
      UnpackVector16LaneI64Fixed<31>(src, base, valid_count, out);
      return;
    case 32:
      UnpackVector16LaneI64Fixed<32>(src, base, valid_count, out);
      return;
    default:
      return;
  }
}

// Single-pass SIMD range filter directly over unaligned 16-lane packed bytes.
void FilterVector16LaneBetween(const uint8_t* src, uint8_t bw, uint32_t u_lo,
                               uint32_t u_hi, size_t start, size_t valid_count,
                               bool has_nulls, const uint8_t* null_bm,
                               std::vector<uint32_t>* matches_out) {
  const uint32_t mask_s = (bw == 32) ? 0xFFFFFFFFU : ((uint32_t{1} << bw) - 1U);
  const size_t steps = (valid_count + kFastLanesLanes - 1U) / kFastLanesLanes;

#if TINYLAMB_FLS_FOR_AVX512
  const __m512i vmask = _mm512_set1_epi32(static_cast<int>(mask_s));
  const __m512i vlo = _mm512_set1_epi32(static_cast<int>(u_lo));
  const __m512i vspan = _mm512_set1_epi32(static_cast<int>(u_hi - u_lo));
  for (size_t step = 0; step < steps; ++step) {
    const size_t step_base = step * kFastLanesLanes;
    const size_t limit = std::min(kFastLanesLanes, valid_count - step_base);
    const size_t bit_pos = step * bw;
    const size_t word_idx = bit_pos >> 5;
    const auto bit_off = static_cast<unsigned>(bit_pos & 31U);
    const uint8_t* w0 = src + (word_idx * kLaneRowBytes);
    __m512i v;
    if (bw == 32) {
      v = _mm512_loadu_si512(w0);
    } else {
      const __m128i voff = _mm_cvtsi32_si128(static_cast<int>(bit_off));
      const __m512i lo = _mm512_srl_epi32(_mm512_loadu_si512(w0), voff);
      if (bit_off + bw <= 32U) {
        v = _mm512_and_si512(lo, vmask);
      } else {
        const __m128i vhi = _mm_cvtsi32_si128(static_cast<int>(32U - bit_off));
        const __m512i hi =
            _mm512_sll_epi32(_mm512_loadu_si512(w0 + kLaneRowBytes), vhi);
        v = _mm512_and_si512(_mm512_or_si512(lo, hi), vmask);
      }
    }
    uint32_t m = static_cast<uint32_t>(
        _mm512_cmp_epu32_mask(_mm512_sub_epi32(v, vlo), vspan, _MM_CMPINT_LE));
    if (limit < kFastLanesLanes) {
      m &= (uint32_t{1} << limit) - 1U;
    }
    while (m != 0U) {
      const auto bit = static_cast<size_t>(std::countr_zero(m));
      m &= m - 1U;
      const size_t row = start + step_base + bit;
      if (!has_nulls || !IsNullBit(null_bm, row)) {
        matches_out->push_back(static_cast<uint32_t>(row));
      }
    }
  }
#elif TINYLAMB_FLS_FOR_AVX2
  const __m256i vmask = _mm256_set1_epi32(static_cast<int>(mask_s));
  const __m256i vlo = _mm256_set1_epi32(static_cast<int>(u_lo));
  const __m256i vsign = _mm256_set1_epi32(static_cast<int>(0x80000000U));
  const __m256i vspan_signed =
      _mm256_set1_epi32(static_cast<int>((u_hi - u_lo) ^ 0x80000000U));
  for (size_t step = 0; step < steps; ++step) {
    const size_t step_base = step * kFastLanesLanes;
    const size_t limit = std::min(kFastLanesLanes, valid_count - step_base);
    const size_t bit_pos = step * bw;
    const size_t word_idx = bit_pos >> 5;
    const auto bit_off = static_cast<unsigned>(bit_pos & 31U);
    const uint8_t* w0 = src + (word_idx * kLaneRowBytes);
    const __m128i voff = _mm_cvtsi32_si128(static_cast<int>(bit_off));
    const __m128i vhi = _mm_cvtsi32_si128(static_cast<int>(32U - bit_off));
    for (size_t g = 0; g < limit; g += 8U) {
      const uint8_t* p0 = w0 + (g * 4U);
      __m256i v;
      if (bw == 32) {
        v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(p0));
      } else {
        const __m256i lo = _mm256_srl_epi32(
            _mm256_loadu_si256(reinterpret_cast<const __m256i*>(p0)), voff);
        if (bit_off + bw <= 32U) {
          v = _mm256_and_si256(lo, vmask);
        } else {
          const __m256i hi = _mm256_sll_epi32(
              _mm256_loadu_si256(
                  reinterpret_cast<const __m256i*>(p0 + kLaneRowBytes)),
              vhi);
          v = _mm256_and_si256(_mm256_or_si256(lo, hi), vmask);
        }
      }
      const __m256i diff_signed =
          _mm256_xor_si256(_mm256_sub_epi32(v, vlo), vsign);
      const __m256i gt = _mm256_cmpgt_epi32(diff_signed, vspan_signed);
      uint32_t m = (~static_cast<uint32_t>(
                       _mm256_movemask_ps(_mm256_castsi256_ps(gt)))) &
                   0xFFU;
      const size_t chunk_lim = std::min<size_t>(8U, limit - g);
      if (chunk_lim < 8U) {
        m &= (uint32_t{1} << chunk_lim) - 1U;
      }
      while (m != 0U) {
        const auto bit = static_cast<size_t>(std::countr_zero(m));
        m &= m - 1U;
        const size_t row = start + step_base + g + bit;
        if (!has_nulls || !IsNullBit(null_bm, row)) {
          matches_out->push_back(static_cast<uint32_t>(row));
        }
      }
    }
  }
#elif TINYLAMB_FLS_FOR_NEON
  const uint32x4_t vmask = vdupq_n_u32(mask_s);
  const uint32x4_t vlo = vdupq_n_u32(u_lo);
  const uint32x4_t vhi = vdupq_n_u32(u_hi);
  for (size_t step = 0; step < steps; ++step) {
    const size_t step_base = step * kFastLanesLanes;
    const size_t limit = std::min(kFastLanesLanes, valid_count - step_base);
    const size_t bit_pos = step * bw;
    const size_t word_idx = bit_pos >> 5;
    const int bit_off = static_cast<int>(bit_pos & 31U);
    const uint8_t* w0 = src + (word_idx * kLaneRowBytes);
    const int32x4_t rshift0 = vdupq_n_s32(-bit_off);
    const int32x4_t lshift1 = vdupq_n_s32(32 - bit_off);
    for (size_t q = 0; q < limit; q += 4U) {
      uint32x4_t d;
      if (bw == 32) {
        d = LoadU32x4Neon(w0 + (q * 4U));
      } else if (bit_off + static_cast<int>(bw) <= 32) {
        d = vandq_u32(vshlq_u32(LoadU32x4Neon(w0 + (q * 4U)), rshift0), vmask);
      } else {
        const uint32x4_t lo = vshlq_u32(LoadU32x4Neon(w0 + (q * 4U)), rshift0);
        const uint32x4_t hi =
            vshlq_u32(LoadU32x4Neon(w0 + kLaneRowBytes + (q * 4U)), lshift1);
        d = vandq_u32(vorrq_u32(lo, hi), vmask);
      }
      const uint32x4_t cmp = vandq_u32(vcgeq_u32(d, vlo), vcleq_u32(d, vhi));
      if (vmaxvq_u32(cmp) != 0U) {
        alignas(16) uint32_t m[4];
        vst1q_u32(m, cmp);
        const size_t chunk_lim = std::min<size_t>(4U, limit - q);
        for (size_t k = 0; k < chunk_lim; ++k) {
          if (m[k] != 0U) {
            const size_t row = start + step_base + q + k;
            if (!has_nulls || !IsNullBit(null_bm, row)) {
              matches_out->push_back(static_cast<uint32_t>(row));
            }
          }
        }
      }
    }
  }
#else
  for (size_t step = 0; step < steps; ++step) {
    const size_t step_base = step * kFastLanesLanes;
    const size_t limit = std::min(kFastLanesLanes, valid_count - step_base);
    const size_t bit_pos = step * bw;
    const size_t word_idx = bit_pos >> 5;
    const auto bit_off = static_cast<unsigned>(bit_pos & 31U);
    const uint8_t* w0 = src + (word_idx * kLaneRowBytes);
    for (size_t l = 0; l < limit; ++l) {
      uint32_t d = ReadU32(w0 + (l * 4U)) >> bit_off;
      if (bit_off + bw > 32U) {
        d |= ReadU32(w0 + kLaneRowBytes + (l * 4U)) << (32U - bit_off);
      }
      d &= mask_s;
      const size_t row = start + step_base + l;
      if (d >= u_lo && d <= u_hi && (!has_nulls || !IsNullBit(null_bm, row))) {
        matches_out->push_back(static_cast<uint32_t>(row));
      }
    }
  }
#endif
}

// Extracts a single element `local_idx` in [0..1023] in O(1) directly from
// unaligned packed bytes without copying or unpacking the whole vector.
inline int64_t UnpackSingle16LaneI64(const uint8_t* src, uint8_t bw,
                                     int64_t base, size_t local_idx) noexcept {
  if (bw == 0) {
    return base;
  }
  if (bw == 32) {
    return static_cast<int64_t>(
        static_cast<uint64_t>(base) +
        static_cast<uint64_t>(ReadU32(src + (local_idx * 4U))));
  }
  const size_t step = local_idx >> 4;
  const size_t lane = local_idx & 15U;
  const size_t bit_pos = step * bw;
  const size_t word_idx = bit_pos >> 5;
  const auto bit_off = static_cast<unsigned>(bit_pos & 31U);
  const uint32_t mask = (uint32_t{1} << bw) - 1U;
  const uint8_t* w0_ptr = src + (word_idx * kLaneRowBytes) + (lane * 4U);
  const uint32_t w0 = ReadU32(w0_ptr);
  uint32_t delta = 0;
  if (bit_off + bw <= 32U) {
    delta = (w0 >> bit_off) & mask;
  } else {
    const uint32_t w1 = ReadU32(w0_ptr + kLaneRowBytes);
    delta = ((w0 >> bit_off) | (w1 << (32U - bit_off))) & mask;
  }
  return static_cast<int64_t>(static_cast<uint64_t>(base) +
                              static_cast<uint64_t>(delta));
}

}  // namespace

bool TryEncodeFastLanesForInt64(const int64_t* values, const uint8_t* nulls,
                                size_t count, std::vector<uint8_t>* out) {
  if (out == nullptr || (count > 0 && values == nullptr)) {
    return false;
  }
  out->clear();
  bool has_nulls = false;
  if (nulls != nullptr) {
    for (size_t i = 0; i < count; ++i) {
      if (nulls[i] != 0) {
        has_nulls = true;
        break;
      }
    }
  }

  out->insert(out->end(), kMagic.begin(), kMagic.end());
  AppendU32(out, static_cast<uint32_t>(count));
  out->push_back(has_nulls ? uint8_t{1} : uint8_t{0});
  if (has_nulls) {
    const size_t bm_bytes = (count + 7U) / 8U;
    const size_t bm_off = out->size();
    out->resize(bm_off + bm_bytes, 0);
    for (size_t i = 0; i < count; ++i) {
      if (nulls[i] != 0) {
        (*out)[bm_off + (i >> 3)] |= static_cast<uint8_t>(1U << (i & 7U));
      }
    }
  }

  const size_t num_vecs =
      (count + kFastLanesVectorSize - 1U) / kFastLanesVectorSize;
  AppendU32(out, static_cast<uint32_t>(num_vecs));

  alignas(64) std::array<uint32_t, kFastLanesVectorSize> deltas{};
  for (size_t v = 0; v < num_vecs; ++v) {
    const size_t start = v * kFastLanesVectorSize;
    const size_t n = std::min(kFastLanesVectorSize, count - start);
    bool any = false;
    int64_t mn = 0;
    int64_t mx = 0;
    for (size_t i = 0; i < n; ++i) {
      if (has_nulls && nulls[start + i] != 0) {
        continue;
      }
      const int64_t val = values[start + i];
      if (!any) {
        mn = mx = val;
        any = true;
      } else {
        mn = std::min(mn, val);
        mx = std::max(mx, val);
      }
    }
    if (!any) {
      AppendI64(out, 0);
      out->push_back(0);
      continue;
    }
    const uint64_t range =
        static_cast<uint64_t>(mx) - static_cast<uint64_t>(mn);
    if (range > std::numeric_limits<uint32_t>::max()) {
      out->clear();
      return false;
    }
    const uint8_t bw = (range == 0) ? uint8_t{0}
                                    : static_cast<uint8_t>(std::bit_width(
                                          static_cast<uint32_t>(range)));
    AppendI64(out, mn);
    out->push_back(bw);
    if (bw == 0) {
      continue;
    }
    deltas.fill(0);
    for (size_t i = 0; i < n; ++i) {
      if (has_nulls && nulls[start + i] != 0) {
        deltas[i] = 0;
      } else {
        deltas[i] =
            static_cast<uint32_t>(static_cast<uint64_t>(values[start + i]) -
                                  static_cast<uint64_t>(mn));
      }
    }
    const size_t pos = out->size();
    const size_t bytes = static_cast<size_t>(bw) * 128U;
    out->resize(pos + bytes);
    PackVector16LaneBytes(deltas.data(), bw, out->data() + pos);
  }
  return true;
}

bool DecodeFastLanesForInt64(std::span<const uint8_t> encoded,
                             size_t expected_rows,
                             std::vector<int64_t>* values_out,
                             std::vector<uint8_t>* nulls_out,
                             std::span<const uint32_t> selected_rows) {
  if (values_out == nullptr || nulls_out == nullptr || encoded.size() < 13) {
    return false;
  }
  const uint8_t* p = encoded.data();
  const uint8_t* end = p + encoded.size();
  if (std::memcmp(p, kMagic.data(), kMagic.size()) != 0) {
    return false;
  }
  p += 4;
  const uint32_t count = ReadU32(p);
  p += 4;
  if (count != expected_rows) {
    return false;
  }
  const bool has_nulls = (*p++ != 0);
  const uint8_t* null_bm = nullptr;
  if (has_nulls) {
    const size_t bm_bytes = (count + 7U) / 8U;
    if (std::cmp_less(end - p, bm_bytes)) {
      return false;
    }
    null_bm = p;
    p += bm_bytes;
  }
  if (static_cast<size_t>(end - p) < 4) {
    return false;
  }
  const uint32_t num_vecs = ReadU32(p);
  p += 4;
  const size_t expected_vecs =
      (count + kFastLanesVectorSize - 1U) / kFastLanesVectorSize;
  if (num_vecs != expected_vecs) {
    return false;
  }

  if (selected_rows.empty()) {
    values_out->resize(count);
    nulls_out->assign(count, 0);
    if (has_nulls) {
      for (size_t i = 0; i < count; ++i) {
        if (IsNullBit(null_bm, i)) {
          (*nulls_out)[i] = 1;
        }
      }
    }
    for (size_t v = 0; v < num_vecs; ++v) {
      if (static_cast<size_t>(end - p) < 9) {
        return false;
      }
      const int64_t base = ReadI64(p);
      p += 8;
      const uint8_t bw = *p++;
      if (bw > 32) {
        return false;
      }
      const size_t bytes = static_cast<size_t>(bw) * 128U;
      if (std::cmp_less(end - p, bytes)) {
        return false;
      }
      const size_t start = v * kFastLanesVectorSize;
      const size_t n = std::min(kFastLanesVectorSize, count - start);
      UnpackVector16LaneI64(p, bw, base, n, values_out->data() + start);
      p += bytes;
    }
    return true;
  }

  // Selective / random-access decode: index vector offsets once, then decode
  // only touched elements in O(1) directly from unaligned packed bytes.
  struct VecSlice {
    int64_t base{0};
    uint8_t bw{0};
    const uint8_t* data{nullptr};
  };
  std::vector<VecSlice> slices(num_vecs);
  for (size_t v = 0; v < num_vecs; ++v) {
    if (static_cast<size_t>(end - p) < 9) {
      return false;
    }
    slices[v].base = ReadI64(p);
    p += 8;
    slices[v].bw = *p++;
    if (slices[v].bw > 32) {
      return false;
    }
    const size_t bytes = static_cast<size_t>(slices[v].bw) * 128U;
    if (std::cmp_less(end - p, bytes)) {
      return false;
    }
    slices[v].data = p;
    p += bytes;
  }

  const size_t sel_n = selected_rows.size();
  values_out->resize(sel_n);
  nulls_out->assign(sel_n, 0);
  for (size_t i = 0; i < sel_n; ++i) {
    const uint32_t row = selected_rows[i];
    if (row >= count) {
      return false;
    }
    if (has_nulls && IsNullBit(null_bm, row)) {
      (*nulls_out)[i] = 1;
      (*values_out)[i] = 0;
      continue;
    }
    const size_t v = row / kFastLanesVectorSize;
    const size_t local = row % kFastLanesVectorSize;
    const auto& sl = slices[v];
    (*values_out)[i] = UnpackSingle16LaneI64(sl.data, sl.bw, sl.base, local);
  }
  return true;
}

bool FilterBetweenFastLanesForInt64(std::span<const uint8_t> encoded,
                                    size_t expected_rows, int64_t lo,
                                    int64_t hi,
                                    std::vector<uint32_t>* matches_out) {
  if (matches_out == nullptr || encoded.size() < 13) {
    return false;
  }
  matches_out->clear();
  if (lo > hi) {
    return true;
  }
  const uint8_t* p = encoded.data();
  const uint8_t* end = p + encoded.size();
  if (std::memcmp(p, kMagic.data(), kMagic.size()) != 0) {
    return false;
  }
  p += 4;
  const uint32_t count = ReadU32(p);
  p += 4;
  if (count != expected_rows) {
    return false;
  }
  const bool has_nulls = (*p++ != 0);
  const uint8_t* null_bm = nullptr;
  if (has_nulls) {
    const size_t bm_bytes = (count + 7U) / 8U;
    if (std::cmp_less(end - p, bm_bytes)) {
      return false;
    }
    null_bm = p;
    p += bm_bytes;
  }
  if (static_cast<size_t>(end - p) < 4) {
    return false;
  }
  const uint32_t num_vecs = ReadU32(p);
  p += 4;
  const size_t expected_vecs =
      (count + kFastLanesVectorSize - 1U) / kFastLanesVectorSize;
  if (num_vecs != expected_vecs) {
    return false;
  }

  for (size_t v = 0; v < num_vecs; ++v) {
    if (static_cast<size_t>(end - p) < 9) {
      return false;
    }
    const int64_t base = ReadI64(p);
    p += 8;
    const uint8_t bw = *p++;
    if (bw > 32) {
      return false;
    }
    const size_t bytes = static_cast<size_t>(bw) * 128U;
    if (std::cmp_less(end - p, bytes)) {
      return false;
    }
    const uint8_t* vec_ptr = p;
    p += bytes;

    const size_t start = v * kFastLanesVectorSize;
    const size_t n = std::min(kFastLanesVectorSize, count - start);

    // Per-vector compressed-domain zone pruning: max possible value in this
    // vector is base + ((1ULL << bw) - 1).
    const uint64_t max_delta =
        (bw == 0) ? 0ULL : ((bw == 32) ? 0xFFFFFFFFULL : ((1ULL << bw) - 1ULL));
    if (hi < base) {
      continue;
    }
    const uint64_t hi_rel =
        static_cast<uint64_t>(hi) - static_cast<uint64_t>(base);
    const uint64_t lo_rel =
        (lo <= base)
            ? 0ULL
            : (static_cast<uint64_t>(lo) - static_cast<uint64_t>(base));
    if (lo_rel > max_delta) {
      continue;
    }
    // Entire vector guaranteed to match (just filter NULLs if present).
    if (lo_rel == 0 && hi_rel >= max_delta) {
      for (size_t i = 0; i < n; ++i) {
        if (!has_nulls || !IsNullBit(null_bm, start + i)) {
          matches_out->push_back(static_cast<uint32_t>(start + i));
        }
      }
      continue;
    }

    const auto u_lo = static_cast<uint32_t>(lo_rel);
    const uint32_t u_hi = static_cast<uint32_t>(
        std::min<uint64_t>(hi_rel, std::numeric_limits<uint32_t>::max()));
    FilterVector16LaneBetween(vec_ptr, bw, u_lo, u_hi, start, n, has_nulls,
                              null_bm, matches_out);
  }
  return true;
}

void PackSequentialFor32(const uint32_t* deltas, size_t count, uint8_t bw,
                         std::vector<uint32_t>* out) {
  out->clear();
  if (bw == 0 || count == 0) {
    return;
  }
  const size_t total_bits = count * bw;
  const size_t total_words = (total_bits + 31U) / 32U;
  out->assign(total_words + 1U, 0);
  const uint32_t mask = (bw == 32) ? 0xFFFFFFFFU : ((uint32_t{1} << bw) - 1U);
  for (size_t i = 0; i < count; ++i) {
    const size_t bit_pos = i * bw;
    const size_t w = bit_pos >> 5;
    const auto off = static_cast<unsigned>(bit_pos & 31U);
    const uint32_t v = deltas[i] & mask;
    (*out)[w] |= v << off;
    if (off + bw > 32U) {
      (*out)[w + 1U] |= v >> (32U - off);
    }
  }
}

void UnpackSequentialFor32(const uint32_t* packed, size_t count, uint8_t bw,
                           int64_t base, int64_t* out) {
  if (bw == 0) {
    std::fill(out, out + count, base);
    return;
  }
  const uint32_t mask = (bw == 32) ? 0xFFFFFFFFU : ((uint32_t{1} << bw) - 1U);
  for (size_t i = 0; i < count; ++i) {
    const size_t bit_pos = i * bw;
    const size_t w = bit_pos >> 5;
    const auto off = static_cast<unsigned>(bit_pos & 31U);
    uint32_t d = packed[w] >> off;
    if (off + bw > 32U) {
      d |= packed[w + 1U] << (32U - off);
    }
    d &= mask;
    out[i] = static_cast<int64_t>(static_cast<uint64_t>(base) +
                                  static_cast<uint64_t>(d));
  }
}

}  // namespace tinylamb
