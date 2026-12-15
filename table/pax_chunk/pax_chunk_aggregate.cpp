/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <algorithm>
#include <array>
#include <stdexcept>

#include "table/pax_chunk/pax_chunk.hpp"
#include "table/pax_chunk/pax_chunk_internal.hpp"

namespace tinylamb {
namespace {

// Lean proof:
// lean/TinylambOpt/ResearchProofs/UnconditionalBlockSumAvgReuse.lean

using U8 = uint8_t;
using U16 = uint16_t;
using U32 = uint32_t;
using U64 = uint64_t;
using I64 = int64_t;
using S = Scheme;

inline size_t RegLen(const char* r, const char* e) {
  return (r != nullptr && e != nullptr && e >= r) ? static_cast<size_t>(e - r)
                                                  : 0;
}

#if defined(__AVX2__) || (defined(__ARM_NEON) && defined(__aarch64__))
#define PAX_SIMD 1
std::array<unsigned char, 16> InitByteShuffleCtl(U32 bpv) {
  std::array<unsigned char, 16> ctl{};
  ctl.fill(0x80U);
  for (U32 k = 0; k < bpv; ++k) {
    ctl[k] = static_cast<unsigned char>(k);
    ctl[8 + k] = static_cast<unsigned char>(bpv + k);
  }
  return ctl;
}
void UnpackForBaTail(const unsigned char* vp, U32 n, U32 i, U32 bpv, I64 base,
                     I64* out) {
  const auto* cp = reinterpret_cast<const char*>(vp);
  for (; i < n; ++i) {
    const U64 off = ReadForByteOffset(cp + (static_cast<size_t>(i) * bpv), bpv,
                                      static_cast<U64>(n - i) * bpv >= 8);
    out[i] = static_cast<I64>(static_cast<U64>(base) + off);
  }
}
void UnpackPlainTail(const char* r, U32 n, size_t i, I64* out) {
  for (; i < n; ++i) {
    out[i] = static_cast<I64>(ReadBE64(r + (i * 8)));
  }
}
#else
#define PAX_SIMD 0
#endif

#ifdef __AVX2__
#define PAX_A512 __attribute__((target("avx512f,avx512bw")))
alignas(16) constexpr std::array<U8, 16> kBswap16 = {
    7, 6, 5, 4, 3, 2, 1, 0, 15, 14, 13, 12, 11, 10, 9, 8};
inline __m256i Ld256(const void* p) {
  return _mm256_loadu_si256(static_cast<const __m256i*>(p));
}
inline void St256(void* p, __m256i v) {
  _mm256_storeu_si256(static_cast<__m256i*>(p), v);
}
inline __m128i Ld128(const void* p) {
  return _mm_loadu_si128(static_cast<const __m128i*>(p));
}
inline __m128i Lo128(__m256i v) { return _mm256_castsi256_si128(v); }
inline __m128i Hi128(__m256i v) { return _mm256_extracti128_si256(v, 1); }
inline __m256i Avx2Bswap() {
  return _mm256_broadcastsi128_si256(Ld128(kBswap16.data()));
}
#if defined(__x86_64__) || defined(__i386__)
#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC push_options
#pragma GCC target("avx512f,avx512bw,avx512vl")
#endif
PAX_A512 void DecodePlainAvx512(const char* r, U32 n, I64* out) {
  const __m512i bs = _mm512_broadcast_i32x4(Ld128(kBswap16.data()));
  auto step = [&](U32 row) {
    _mm512_storeu_si512(
        out + row,
        _mm512_shuffle_epi8(
            _mm512_loadu_si512(r + (static_cast<size_t>(row) * 8)), bs));
  };
  U32 i = 0;
  for (; i + 16 <= n; i += 16) {
    step(i);
    step(i + 8);
  }
  for (; i + 8 <= n; i += 8) {
    step(i);
  }
  UnpackPlainTail(r, n, i, out);
}
#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC pop_options
#endif
#endif
void UnpackForBaSimd(const unsigned char* vp, U32 n, U32 bpv, I64 base,
                     I64* out) {
  const __m256i vb = _mm256_set1_epi64x(base);
  auto st32 = [&](U32 idx, __m128i x) {
    St256(out + idx, _mm256_add_epi64(_mm256_cvtepu32_epi64(x), vb));
  };
  auto st16 = [&](U32 idx, __m128i x) {
    const __m256i y = _mm256_cvtepu16_epi32(x);
    st32(idx, Lo128(y));
    st32(idx + 4, Hi128(y));
  };
  auto st16_256 = [&](U32 idx, __m256i x) {
    st16(idx, Lo128(x));
    st16(idx + 8, Hi128(x));
  };
  U32 i = 0;
  if (bpv == 1) {
    for (; i + 32 <= n; i += 32) {
      const __m256i b = Ld256(vp + i);
      st16_256(i, _mm256_cvtepu8_epi16(Lo128(b)));
      st16_256(i + 16, _mm256_cvtepu8_epi16(Hi128(b)));
    }
  } else if (bpv == 2) {
    for (; i + 16 <= n; i += 16) {
      st16_256(i, Ld256(vp + (static_cast<size_t>(i) * 2)));
    }
  } else if (bpv == 4) {
    for (; i + 8 <= n; i += 8) {
      const __m256i b = Ld256(vp + (static_cast<size_t>(i) * 4));
      st32(i, Lo128(b));
      st32(i + 4, Hi128(b));
    }
  } else if (bpv == 8) {
    for (; i + 4 <= n; i += 4) {
      St256(out + i,
            _mm256_add_epi64(Ld256(vp + (static_cast<size_t>(i) * 8)), vb));
    }
  } else {
    const __m128i ctl = Ld128(InitByteShuffleCtl(bpv).data());
    const U64 nb = static_cast<U64>(n) * bpv;
    auto shuf = [&](U32 row) {
      return _mm_shuffle_epi8(Ld128(vp + (static_cast<size_t>(row) * bpv)),
                              ctl);
    };
    for (; i + 2 <= n && ((static_cast<U64>(i) + 2) * bpv) + 16 <= nb; i += 4) {
      St256(out + i,
            _mm256_add_epi64(_mm256_set_m128i(shuf(i + 2), shuf(i)), vb));
    }
    for (; i + 2 <= n && (static_cast<U64>(i) * bpv) + 16 <= nb; i += 2) {
      _mm_storeu_si128(reinterpret_cast<__m128i*>(out + i),
                       _mm_add_epi64(shuf(i), Lo128(vb)));
    }
  }
  UnpackForBaTail(vp, n, i, bpv, base, out);
}
void DecodePlainSimd(const char* r, U32 n, I64* out) {
#if defined(__x86_64__) || defined(__i386__)
  if (__builtin_cpu_supports("avx512f") && __builtin_cpu_supports("avx512bw")) {
    DecodePlainAvx512(r, n, out);
    return;
  }
#endif
  const __m256i bs = Avx2Bswap();
  size_t i = 0;
  for (; i + 8 <= n; i += 8) {
    St256(out + i, _mm256_shuffle_epi8(Ld256(r + (i * 8)), bs));
    St256(out + i + 4, _mm256_shuffle_epi8(Ld256(r + ((i + 4) * 8)), bs));
  }
  UnpackPlainTail(r, n, i, out);
}
#undef PAX_A512
#elif defined(__ARM_NEON) && defined(__aarch64__)
void UnpackForBaSimd(const unsigned char* vp, U32 n, U32 bpv, I64 base,
                     I64* out) {
  const uint64x2_t vb = vreinterpretq_u64_s64(vdupq_n_s64(base));
  auto st64 = [&](U32 idx, uint64x2_t x) {
    vst1q_s64(out + idx, vreinterpretq_s64_u64(vaddq_u64(x, vb)));
  };
  auto st32 = [&](U32 idx, uint32x4_t x) {
    st64(idx, vmovl_u32(vget_low_u32(x)));
    st64(idx + 2, vmovl_u32(vget_high_u32(x)));
  };
  auto st16 = [&](U32 idx, uint16x8_t x) {
    st32(idx, vmovl_u16(vget_low_u16(x)));
    st32(idx + 4, vmovl_u16(vget_high_u16(x)));
  };
  U32 i = 0;
  if (bpv == 1) {
    for (; i + 16 <= n; i += 16) {
      const uint8x16_t b = vld1q_u8(vp + i);
      st16(i, vmovl_u8(vget_low_u8(b)));
      st16(i + 8, vmovl_u8(vget_high_u8(b)));
    }
  } else if (bpv == 2) {
    for (; i + 8 <= n; i += 8) {
      st16(i,
           vreinterpretq_u16_u8(vld1q_u8(vp + (static_cast<size_t>(i) * 2))));
    }
  } else if (bpv == 4) {
    for (; i + 4 <= n; i += 4) {
      st32(i,
           vreinterpretq_u32_u8(vld1q_u8(vp + (static_cast<size_t>(i) * 4))));
    }
  } else if (bpv == 8) {
    for (; i + 2 <= n; i += 2) {
      st64(i,
           vreinterpretq_u64_u8(vld1q_u8(vp + (static_cast<size_t>(i) * 8))));
    }
  } else {
    const uint8x16_t ctl = vld1q_u8(InitByteShuffleCtl(bpv).data());
    const U64 nb = static_cast<U64>(n) * bpv;
    for (; i + 2 <= n && (static_cast<U64>(i) * bpv) + 16 <= nb; i += 2) {
      st64(i, vreinterpretq_u64_u8(vqtbl1q_u8(
                  vld1q_u8(vp + (static_cast<size_t>(i) * bpv)), ctl)));
    }
  }
  UnpackForBaTail(vp, n, i, bpv, base, out);
}
void DecodePlainSimd(const char* r, U32 n, I64* out) {
  auto ld = [&](size_t row) {
    return vreinterpretq_s64_u8(
        vrev64q_u8(vld1q_u8(reinterpret_cast<const U8*>(r) + (row * 8))));
  };
  size_t i = 0;
  for (; i + 4 <= n; i += 4) {
    vst1q_s64(out + i, ld(i));
    vst1q_s64(out + i + 2, ld(i + 2));
  }
  UnpackPlainTail(r, n, i, out);
}
#endif

}  // namespace

namespace pax_detail {

void DecodeInt64RegionFast(const char* region, const char* region_end, Scheme s,
                           uint32_t prm, uint32_t rc, int64_t* out) {
  if (rc == 0) {
    return;
  }
  const size_t len = RegLen(region, region_end);
  auto zero = [&] { std::fill_n(out, rc, 0); };
  auto make_br = [&](const char* p, U32 n, U32 w) {
    return WordBitReader(
        p, std::min(p + (((static_cast<size_t>(n) * w) + 7) / 8), region_end));
  };
#if PAX_SIMD
  if (s == S::kForBp && prm >= 1 && prm <= 8 &&
      len >= 8 + (static_cast<size_t>(rc) * prm)) {
    UnpackForBaSimd(reinterpret_cast<const unsigned char*>(region) + 8, rc, prm,
                    static_cast<I64>(ReadBE64(region)), out);
    return;
  }
  if (s == S::kPlain && len >= static_cast<size_t>(rc) * 8) {
    DecodePlainSimd(region, rc, out);
    return;
  }
#endif
  if (s == S::kRle && prm <= rc && len >= 4 && prm <= (len - 4) / 12 &&
      DecodeInnerI64All(region, static_cast<U8>(s), prm, rc, region_end, out)) {
    return;
  }
  if (s == S::kAlp) {
    ParsedAlpHeader alp;
    U32 iprm = 0;
    if (!ParseAlpHeader(region, len, rc, &alp) ||
        !ValidateAlpInner(alp, rc, &iprm)) {
      zero();
      return;
    }
    DecodeInt64RegionFast(alp.inner, region_end, alp.backend, iprm, rc, out);
    const double f10 = AlpFactorOf(alp.exp);
    for (U32 i = 0; i < rc; ++i) {
      out[i] = AlpDecodeMantissa(out[i], f10);
    }
    for (U32 k = 0; k < alp.nexc; ++k) {
      const char* ep = alp.exc + (static_cast<size_t>(k) * 10);
      if (const U32 pos = ReadBE16(ep); pos < rc) {
        out[pos] = static_cast<I64>(ReadBE64(ep + 2));
      }
    }
    return;
  }
  if (s == S::kDeltaFp) {
    const size_t hdr =
        8 + (static_cast<size_t>((rc + kDeltaCheckpointEvery - 1) /
                                 kDeltaCheckpointEvery) *
             8);
    if (len < hdr || prm > 64) {
      zero();
      return;
    }
    U64 v = ReadBE64(region);
    out[0] = static_cast<I64>(v);
    if (rc > 1) {
      WordBitReader br = make_br(region + hdr, rc - 1, prm);
      for (U32 i = 1; i < rc; ++i) {
        v += br.get(static_cast<int>(prm));
        out[i] = static_cast<I64>(v);
      }
    }
    return;
  }
  if (s == S::kDict || s == S::kOpDict) {
    ParsedDictHeader d;
    if (!ParseDictHeader(region, region_end, rc, 8, &d)) {
      zero();
      return;
    }
    WordBitReader br(d.codes, d.dict);
    for (U32 i = 0; i < rc; ++i) {
      out[i] = d.ValueAt(br.get(d.cw));
    }
    return;
  }
  if (s == S::kBitWeave) {
    if (len < 9) {
      zero();
      return;
    }
    const I64 bv = static_cast<I64>(ReadBE64(region));
    const int w = static_cast<U8>(region[8]);
    if (w > 64) {
      std::fill_n(out, rc, bv);
      return;
    }
    WordBitReader br = make_br(region + 9, rc, static_cast<U32>(w));
    for (U32 i = 0; i < rc; ++i) {
      out[i] = static_cast<I64>(static_cast<U64>(bv) + br.get(w));
    }
    return;
  }
  if (s == S::kConst && len >= 8) {
    std::fill_n(out, rc, static_cast<I64>(ReadBE64(region)));
    return;
  }
  if (DecodeCascadeI64All(region, s, prm, rc, region_end, out)) {
    return;
  }
  for (U32 i = 0; i < rc; ++i) {
    out[i] = Int64RegionAt(region, s, prm, rc, i, region_end);
  }
}

}  // namespace pax_detail

void PaxChunk::DecodeInt64ColumnRg(slot_t col, uint32_t g, int64_t* out) const {
  if (col >= footer_.column_count || g >= footer_.row_group_count ||
      g >= footer_.row_counts.size()) {
    throw std::out_of_range("DecodeInt64ColumnRg: group/column out of range");
  }
  const size_t oi = (static_cast<size_t>(g) * footer_.column_count) + col;
  if (oi >= footer_.column_offsets.size() || oi >= footer_.encodings.size() ||
      oi >= footer_.params.size()) {
    throw std::out_of_range("DecodeInt64ColumnRg: footer arrays misaligned");
  }
  const U16 rc = footer_.row_counts[g];
  if (rc == 0) {
    return;
  }
  const size_t de = ChunkDataEnd(footer_, data_);
  const char *r = nullptr, *end = nullptr;
  if (de == 0 || !ResolveCellRegionSpan(footer_, oi, de, data_, &r, &end)) {
    throw std::out_of_range("DecodeInt64ColumnRg: hostile column offset");
  }
  DecodeInt64RegionFast(r, end, static_cast<S>(footer_.encodings[oi]),
                        footer_.params[oi], rc, out);
}

#undef PAX_SIMD

}  // namespace tinylamb
