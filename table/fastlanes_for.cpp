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

#if defined(__ARM_NEON)
#include <arm_neon.h>
#endif

namespace tinylamb {

namespace {

constexpr uint8_t kMagic[4] = {'F', 'L', 'S', '4'};
constexpr size_t kStepsPerVector = kFastLanesVectorSize / kFastLanesLanes;  // 64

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

inline int64_t ReadI64(const uint8_t* p) noexcept {
  int64_t v = 0;
  std::memcpy(&v, p, 8);
  return v;
}

inline bool IsNullBit(const uint8_t* bitmap, size_t idx) noexcept {
  return ((bitmap[idx >> 3] >> (idx & 7U)) & 1U) != 0;
}

// Packs 1024 uint32_t deltas into 16-lane interleaved 32-bit words
// (bw * 32 uint32_t words = bw * 128 bytes).
void PackVector16Lane(const uint32_t* deltas, uint8_t bw, uint32_t* dst) {
  if (bw == 0) {
    return;
  }
  const size_t total_words = static_cast<size_t>(bw) * 32U;
  std::memset(dst, 0, total_words * sizeof(uint32_t));
  if (bw == 32) {
    std::memcpy(dst, deltas, kFastLanesVectorSize * sizeof(uint32_t));
    return;
  }
  const uint32_t mask = (uint32_t{1} << bw) - 1U;
  for (size_t step = 0; step < kStepsPerVector; ++step) {
    const size_t bit_pos = step * bw;
    const size_t word_idx = bit_pos >> 5;
    const unsigned bit_off = static_cast<unsigned>(bit_pos & 31U);
    const uint32_t* src_row = deltas + step * kFastLanesLanes;
    uint32_t* dst_w0 = dst + word_idx * kFastLanesLanes;
    if (bit_off + bw <= 32U) {
      for (size_t l = 0; l < kFastLanesLanes; ++l) {
        dst_w0[l] |= (src_row[l] & mask) << bit_off;
      }
    } else {
      uint32_t* dst_w1 = dst_w0 + kFastLanesLanes;
      const unsigned hi_shift = 32U - bit_off;
      for (size_t l = 0; l < kFastLanesLanes; ++l) {
        const uint32_t v = src_row[l] & mask;
        dst_w0[l] |= v << bit_off;
        dst_w1[l] |= v >> hi_shift;
      }
    }
  }
}

// Unpacks 1024 uint32_t deltas from 16-lane interleaved packed words using
// ARM64 NEON when available, or auto-vectorized 16-wide loops.
void UnpackVector16LaneU32(const uint32_t* src, uint8_t bw, uint32_t* out) {
  if (bw == 0) {
    std::memset(out, 0, kFastLanesVectorSize * sizeof(uint32_t));
    return;
  }
  if (bw == 32) {
    std::memcpy(out, src, kFastLanesVectorSize * sizeof(uint32_t));
    return;
  }
  const uint32_t mask = (uint32_t{1} << bw) - 1U;
#if defined(__ARM_NEON)
  const uint32x4_t vmask = vdupq_n_u32(mask);
  for (size_t step = 0; step < kStepsPerVector; ++step) {
    const size_t bit_pos = step * bw;
    const size_t word_idx = bit_pos >> 5;
    const int bit_off = static_cast<int>(bit_pos & 31U);
    const uint32_t* w0 = src + word_idx * kFastLanesLanes;
    uint32_t* dst = out + step * kFastLanesLanes;
    const int32x4_t rshift0 = vdupq_n_s32(-bit_off);
    if (bit_off + static_cast<int>(bw) <= 32) {
      for (size_t q = 0; q < 16; q += 4) {
        const uint32x4_t a = vld1q_u32(w0 + q);
        const uint32x4_t u = vandq_u32(vshlq_u32(a, rshift0), vmask);
        vst1q_u32(dst + q, u);
      }
    } else {
      const uint32_t* w1 = w0 + kFastLanesLanes;
      const int32x4_t lshift1 = vdupq_n_s32(32 - bit_off);
      for (size_t q = 0; q < 16; q += 4) {
        const uint32x4_t a = vld1q_u32(w0 + q);
        const uint32x4_t b = vld1q_u32(w1 + q);
        const uint32x4_t combined =
            vorrq_u32(vshlq_u32(a, rshift0), vshlq_u32(b, lshift1));
        vst1q_u32(dst + q, vandq_u32(combined, vmask));
      }
    }
  }
#else
  for (size_t step = 0; step < kStepsPerVector; ++step) {
    const size_t bit_pos = step * bw;
    const size_t word_idx = bit_pos >> 5;
    const unsigned bit_off = static_cast<unsigned>(bit_pos & 31U);
    const uint32_t* w0 = src + word_idx * kFastLanesLanes;
    uint32_t* dst = out + step * kFastLanesLanes;
    if (bit_off + bw <= 32U) {
      for (size_t l = 0; l < kFastLanesLanes; ++l) {
        dst[l] = (w0[l] >> bit_off) & mask;
      }
    } else {
      const uint32_t* w1 = w0 + kFastLanesLanes;
      const unsigned hi_shift = 32U - bit_off;
      for (size_t l = 0; l < kFastLanesLanes; ++l) {
        dst[l] = ((w0[l] >> bit_off) | (w1[l] << hi_shift)) & mask;
      }
    }
  }
#endif
}

// Unpacks and adds `base` directly into `out[0..valid_count-1]` as int64_t.
void UnpackVector16LaneI64(const uint32_t* src, uint8_t bw, int64_t base,
                           size_t valid_count, int64_t* out) {
  if (bw == 0) {
    std::fill(out, out + valid_count, base);
    return;
  }
  alignas(64) std::array<uint32_t, kFastLanesVectorSize> tmp{};
  UnpackVector16LaneU32(src, bw, tmp.data());
#if defined(__ARM_NEON)
  const uint64x2_t vbase = vdupq_n_u64(static_cast<uint64_t>(base));
  size_t i = 0;
  for (; i + 4 <= valid_count; i += 4) {
    const uint32x4_t d = vld1q_u32(tmp.data() + i);
    const uint64x2_t lo = vaddq_u64(vmovl_u32(vget_low_u32(d)), vbase);
    const uint64x2_t hi = vaddq_u64(vmovl_u32(vget_high_u32(d)), vbase);
    vst1q_s64(out + i, vreinterpretq_s64_u64(lo));
    vst1q_s64(out + i + 2, vreinterpretq_s64_u64(hi));
  }
  for (; i < valid_count; ++i) {
    out[i] = static_cast<int64_t>(static_cast<uint64_t>(base) +
                                  static_cast<uint64_t>(tmp[i]));
  }
#else
  for (size_t i = 0; i < valid_count; ++i) {
    out[i] = static_cast<int64_t>(static_cast<uint64_t>(base) +
                                  static_cast<uint64_t>(tmp[i]));
  }
#endif
}

// Extracts a single element `local_idx` in [0..1023] in O(1) without unpacking
// the whole vector.
inline int64_t UnpackSingle16LaneI64(const uint32_t* src, uint8_t bw,
                                     int64_t base, size_t local_idx) noexcept {
  if (bw == 0) {
    return base;
  }
  if (bw == 32) {
    return static_cast<int64_t>(static_cast<uint64_t>(base) +
                                static_cast<uint64_t>(src[local_idx]));
  }
  const size_t step = local_idx >> 4;
  const size_t lane = local_idx & 15U;
  const size_t bit_pos = step * bw;
  const size_t word_idx = bit_pos >> 5;
  const unsigned bit_off = static_cast<unsigned>(bit_pos & 31U);
  const uint32_t mask = (uint32_t{1} << bw) - 1U;
  uint32_t delta = 0;
  const uint32_t w0 = src[word_idx * kFastLanesLanes + lane];
  if (bit_off + bw <= 32U) {
    delta = (w0 >> bit_off) & mask;
  } else {
    const uint32_t w1 = src[(word_idx + 1) * kFastLanesLanes + lane];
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

  out->insert(out->end(), std::begin(kMagic), std::end(kMagic));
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
  std::vector<uint32_t> packed_words;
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
    const uint8_t bw =
        (range == 0) ? uint8_t{0}
                     : static_cast<uint8_t>(
                           std::bit_width(static_cast<uint32_t>(range)));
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
        deltas[i] = static_cast<uint32_t>(static_cast<uint64_t>(values[start + i]) -
                                          static_cast<uint64_t>(mn));
      }
    }
    const size_t words = static_cast<size_t>(bw) * 32U;
    packed_words.resize(words);
    PackVector16Lane(deltas.data(), bw, packed_words.data());
    const size_t pos = out->size();
    const size_t bytes = words * sizeof(uint32_t);
    out->resize(pos + bytes);
    std::memcpy(out->data() + pos, packed_words.data(), bytes);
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
  if (std::memcmp(p, kMagic, 4) != 0) {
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
    if (static_cast<size_t>(end - p) < bm_bytes) {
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
    std::vector<uint32_t> aligned_words;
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
      if (static_cast<size_t>(end - p) < bytes) {
        return false;
      }
      const size_t start = v * kFastLanesVectorSize;
      const size_t n = std::min(kFastLanesVectorSize, count - start);
      if (bw == 0) {
        std::fill(values_out->data() + start, values_out->data() + start + n,
                  base);
      } else {
        aligned_words.resize(static_cast<size_t>(bw) * 32U);
        std::memcpy(aligned_words.data(), p, bytes);
        UnpackVector16LaneI64(aligned_words.data(), bw, base, n,
                              values_out->data() + start);
      }
      p += bytes;
    }
    return true;
  }

  // Selective / random-access decode: index vector offsets once, then decode
  // only touched vectors (using O(1) single-element unpack for sparse hits).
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
    if (static_cast<size_t>(end - p) < bytes) {
      return false;
    }
    slices[v].data = p;
    p += bytes;
  }

  const size_t sel_n = selected_rows.size();
  values_out->resize(sel_n);
  nulls_out->assign(sel_n, 0);
  std::vector<uint32_t> aligned_words;
  size_t cached_vec = std::numeric_limits<size_t>::max();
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
    if (sl.bw == 0) {
      (*values_out)[i] = sl.base;
      continue;
    }
    if (cached_vec != v) {
      aligned_words.resize(static_cast<size_t>(sl.bw) * 32U);
      std::memcpy(aligned_words.data(), sl.data,
                  static_cast<size_t>(sl.bw) * 128U);
      cached_vec = v;
    }
    (*values_out)[i] =
        UnpackSingle16LaneI64(aligned_words.data(), sl.bw, sl.base, local);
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
  if (std::memcmp(p, kMagic, 4) != 0) {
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
    if (static_cast<size_t>(end - p) < bm_bytes) {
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

  std::vector<uint32_t> aligned_words;
  alignas(64) std::array<uint32_t, kFastLanesVectorSize> deltas{};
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
    if (static_cast<size_t>(end - p) < bytes) {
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
        (lo <= base) ? 0ULL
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

    const uint32_t u_lo = static_cast<uint32_t>(lo_rel);
    const uint32_t u_hi = static_cast<uint32_t>(
        std::min<uint64_t>(hi_rel, std::numeric_limits<uint32_t>::max()));
    aligned_words.resize(static_cast<size_t>(bw) * 32U);
    std::memcpy(aligned_words.data(), vec_ptr, bytes);
    UnpackVector16LaneU32(aligned_words.data(), bw, deltas.data());
    for (size_t i = 0; i < n; ++i) {
      const uint32_t d = deltas[i];
      if (d >= u_lo && d <= u_hi &&
          (!has_nulls || !IsNullBit(null_bm, start + i))) {
        matches_out->push_back(static_cast<uint32_t>(start + i));
      }
    }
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
    const unsigned off = static_cast<unsigned>(bit_pos & 31U);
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
    const unsigned off = static_cast<unsigned>(bit_pos & 31U);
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
