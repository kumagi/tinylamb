/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <algorithm>
#include <array>
#include <utility>

#include "table/pax_chunk/pax_chunk.hpp"
#include "table/pax_chunk/pax_chunk_internal.hpp"

namespace tinylamb::pax_detail {
namespace {

using U8 = uint8_t;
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
  U32 i = 0;
  for (; i + 16 <= n; i += 16) {
    _mm512_storeu_si512(
        out + i, _mm512_shuffle_epi8(
                     _mm512_loadu_si512(r + (static_cast<size_t>(i) * 8)), bs));
    _mm512_storeu_si512(
        out + i + 8,
        _mm512_shuffle_epi8(
            _mm512_loadu_si512(r + (static_cast<size_t>(i + 8) * 8)), bs));
  }
  for (; i + 8 <= n; i += 8) {
    _mm512_storeu_si512(
        out + i, _mm512_shuffle_epi8(
                     _mm512_loadu_si512(r + (static_cast<size_t>(i) * 8)), bs));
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

bool ParseI64DictAllowUnbounded(const char* r, const char* end, uint32_t n,
                                ParsedDictHeader* out) noexcept {
  if (end != nullptr) {
    return ParseDictHeader(r, end, n, sizeof(int64_t), out);
  }
  const uint16_t ncodes = r != nullptr ? ReadBE16(r) : 0;
  if (ncodes == 0) {
    return false;
  }
  const int cw = BitsNeeded(ncodes - 1U);
  *out = {.ncodes = ncodes,
          .cw = cw,
          .codes = r + 2,
          .dict = r + 2 +
                  ((static_cast<size_t>(n) * static_cast<size_t>(cw) + 7) / 8)};
  return true;
}

bool ParseDeltaFpHeader(const char* r, uint32_t n, uint32_t param,
                        uint32_t need_deltas, const char* end, uint32_t* cks,
                        const char** packed) noexcept {
  *cks = (n + kDeltaCheckpointEvery - 1) / kDeltaCheckpointEvery;
  *packed = r + 8 + (static_cast<size_t>(*cks) * 8);
  return end == nullptr ||
         (*packed <= end &&
          *packed + ((static_cast<size_t>(need_deltas) * param + 7) / 8) <=
              end);
}

const char* SkipLenPrefixed(const char* p, const char* end, uint32_t count) {
  for (uint32_t i = 0; i < count && p + 4 <= end; ++i) {
    const uint32_t len = ReadBE32(p);
    if (p + 4 + len > end) {
      return end;
    }
    p += 4 + len;
  }
  return p;
}

Value VarcharRegionAtFsstFallback(const char* r, uint32_t n, uint32_t idx,
                                  const char* end) {
  ParsedFsstRegion fsst;
  uint32_t off = 0, next = 0;
  std::string out;
  if (idx >= n || !ParseFsstRegionHeader(r, end, n, 256, &fsst) ||
      !ReadFsstRowSpan(fsst.offsets, fsst.stream_len, n, idx, &off, &next)) {
    return Value(std::string());
  }
  DecodeFsstStreamSlice(fsst.stream, off, next, fsst.symbol_count, fsst.symbols,
                        static_cast<size_t>(-1), false, false, &out);
  return Value(std::move(out));
}

}  // namespace

int64_t Int64AtBitWeave(const char* r, uint32_t /*u*/, uint32_t /*u2*/,
                        uint32_t idx, const char* end) {
  if (end != nullptr && r + 9 > end) {
    return 0;
  }
  const int w = static_cast<uint8_t>(r[8]);
  const uint64_t bo = static_cast<uint64_t>(idx) * static_cast<uint64_t>(w);
  if (w == 0 || w > 64 ||
      (end != nullptr &&
       r + 9 + ((bo + static_cast<uint64_t>(w) + 7) / 8) > end)) {
    return 0;
  }
  const char* vp = r + 9 + (bo >> 3);
  const auto sh = static_cast<uint32_t>(bo & 7);
  const uint64_t off =
      (sh + static_cast<uint32_t>(w) <= 64 && end != nullptr && vp + 8 <= end)
          ? ((ReadBE64(vp) >> (64 - sh - static_cast<uint32_t>(w))) &
             (w == 64 ? ~0ULL : ((1ULL << w) - 1)))
          : UnpackBitAt(r + 9, bo, w);
  return static_cast<int64_t>(ReadBE64(r) + off);
}

int64_t Int64RegionAt(const char* r, Scheme s, uint32_t param, uint32_t n,
                      uint32_t idx, const char* end) {
  if (UNLIKELY(n == 0 || idx >= n)) {
    return 0;
  }
  switch (s) {
    case Scheme::kPlain: {
      const size_t off = static_cast<size_t>(idx) * 8;
      return (end != nullptr && r + off + 8 > end)
                 ? 0
                 : static_cast<int64_t>(ReadBE64(r + off));
    }
    case Scheme::kConst:
      return (end != nullptr && r + 8 > end)
                 ? 0
                 : static_cast<int64_t>(ReadBE64(r));
    case Scheme::kForBp: {
      if (param == 0 || param > 8 ||
          (end != nullptr &&
           (end - r < 8 || idx >= static_cast<size_t>(end - r - 8) / param))) {
        return 0;
      }
      const char* vp = r + 8 + (static_cast<size_t>(idx) * param);
      return static_cast<int64_t>(
          ReadBE64(r) +
          ReadForByteOffset(vp, param, end != nullptr && end - vp >= 8));
    }
    case Scheme::kBitWeave:
      return Int64AtBitWeave(r, param, n, idx, end);
    case Scheme::kRle: {
      if (end != nullptr && r + 4 + (static_cast<size_t>(param) * 12) > end) {
        return 0;
      }
      uint64_t acc = 0;
      const char* p = r + 4;
      for (uint32_t i = 0; i < param; ++i, p += 12) {
        const uint64_t len = ReadBE32(p + 8);
        if (idx < acc + len) {
          return static_cast<int64_t>(ReadBE64(p));
        }
        acc += len;
      }
      return 0;
    }
    case Scheme::kDict:
    case Scheme::kOpDict: {
      ParsedDictHeader d;
      if (!ParseI64DictAllowUnbounded(r, end, n, &d)) {
        return 0;
      }
      const auto code =
          UnpackBitAt(d.codes, static_cast<uint64_t>(idx) * d.cw, d.cw);
      int64_t value;
      return d.ReadInt64(code, &value) ? value : 0;
    }
    case Scheme::kDeltaFp: {
      uint32_t cks = 0;
      const char* packed = nullptr;
      if (!ParseDeltaFpHeader(r, n, param, idx, end, &cks, &packed)) {
        return 0;
      }
      const uint32_t ci = idx / kDeltaCheckpointEvery;
      uint64_t v = ReadBE64(r + 8 + (static_cast<size_t>(ci) * 8));
      for (uint32_t t = (ci * kDeltaCheckpointEvery) + 1; t <= idx; ++t) {
        v += UnpackBitAt(packed, static_cast<uint64_t>(t - 1) * param,
                         static_cast<int>(param));
      }
      return static_cast<int64_t>(v);
    }
    case Scheme::kChimp128: {
      Chimp128Region parsed;
      const uint32_t bi = idx / kChimp128BlockRows;
      std::array<uint64_t, kChimp128BlockRows> decoded{};
      if (!ParseChimp128Region(r, n, param, end, &parsed) ||
          bi >= parsed.block_count ||
          !DecodeChimp128Block(parsed.blocks[bi], decoded.data())) {
        return 0;
      }
      return static_cast<int64_t>(decoded[idx % kChimp128BlockRows]);
    }
    case Scheme::kAlp: {
      ParsedAlpHeader alp;
      if (!ParseAlpHeader(r,
                          end != nullptr ? static_cast<size_t>(end - r) : 64U,
                          n, &alp, true) ||
          !InnerSchemeOk(static_cast<uint8_t>(alp.backend)) ||
          alp.backend == Scheme::kPlain || alp.backend == Scheme::kForBp) {
        return 0;
      }
      for (uint32_t k = 0; k < alp.nexc; ++k) {
        const char* ep = alp.exc + (static_cast<size_t>(k) * 10);
        const uint32_t pos = ReadBE16(ep);
        if (pos == idx) {
          return static_cast<int64_t>(ReadBE64(ep + 2));
        }
        if (pos > idx) {
          break;
        }
      }
      return AlpDecodeMantissa(
          Int64RegionAt(alp.inner, alp.backend, alp.inner_param, n, idx, end),
          AlpFactorOf(alp.exp));
    }
    case Scheme::kFsst:
      return 0;
  }
  return 0;
}

bool DecodeInnerI64All(const char* r, uint8_t scheme, uint32_t param,
                       uint32_t cnt, const char* end, int64_t* out) {
  if (!InnerSchemeOk(scheme)) {
    return false;
  }
  const auto s = static_cast<Scheme>(scheme);
  if (s == Scheme::kRle) {
    uint32_t row = 0;
    if (!WalkRleRuns(
            r, end, param, cnt,
            [&](int64_t v, uint32_t p0, uint32_t p1) {
              std::fill(out + p0, out + p1, v);
            },
            &row)) {
      return false;
    }
    std::fill(out + row, out + cnt, 0);
    return true;
  }
  for (uint32_t i = 0; i < cnt; ++i) {
    out[i] = Int64RegionAt(r, s, param, cnt, i, end);
  }
  return true;
}

bool DecodeCascadeI64All(const char* region, Scheme s, uint32_t param,
                         uint32_t n, const char* end, int64_t* out) {
  if (s != Scheme::kChimp128) {
    return false;
  }
  Chimp128Region parsed;
  std::array<uint64_t, kChimp128BlockRows> decoded{};
  if (!ParseChimp128Region(region, n, param, end, &parsed)) {
    std::fill(out, out + n, 0);
    return true;
  }
  for (uint32_t bi = 0; bi < parsed.block_count; ++bi) {
    const auto& blk = parsed.blocks[bi];
    if (!DecodeChimp128Block(blk, decoded.data())) {
      std::fill(out, out + n, 0);
      return true;
    }
    for (uint32_t r = 0; r < blk.rows; ++r) {
      out[(bi * kChimp128BlockRows) + r] = static_cast<int64_t>(decoded[r]);
    }
  }
  return true;
}

bool DecodeInt64RegionFast(const char* region, const char* region_end, Scheme s,
                           uint32_t prm, uint32_t rc, int64_t* out) {
  if (rc == 0) {
    return true;
  }
  const size_t len = RegLen(region, region_end);
  auto make_br = [&](const char* p, U32 n, U32 w) {
    return WordBitReader(
        p, std::min(p + (((static_cast<size_t>(n) * w) + 7) / 8), region_end));
  };
#if PAX_SIMD
  if (s == S::kForBp && prm >= 1 && prm <= 8 &&
      len >= 8 + (static_cast<size_t>(rc) * prm)) {
    UnpackForBaSimd(reinterpret_cast<const unsigned char*>(region) + 8, rc, prm,
                    static_cast<I64>(ReadBE64(region)), out);
    return true;
  }
  if (s == S::kPlain && len >= static_cast<size_t>(rc) * 8) {
    DecodePlainSimd(region, rc, out);
    return true;
  }
#endif
  if (s == S::kRle && prm <= rc && len >= 4 && prm <= (len - 4) / 12 &&
      DecodeInnerI64All(region, static_cast<U8>(s), prm, rc, region_end, out)) {
    return true;
  }
  if (s == S::kAlp) {
    ParsedAlpHeader alp;
    U32 iprm = 0;
    if (!ParseAlpHeader(region, len, rc, &alp) ||
        !ValidateAlpInner(alp, rc, &iprm)) {
      return false;
    }
    if (!DecodeInt64RegionFast(alp.inner, region_end, alp.backend, iprm, rc,
                               out))
      return false;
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
    return true;
  }
  if (s == S::kDeltaFp) {
    const size_t hdr =
        8 + (static_cast<size_t>((rc + kDeltaCheckpointEvery - 1) /
                                 kDeltaCheckpointEvery) *
             8);
    if (len < hdr || prm > 64) {
      return false;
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
    return true;
  }
  if (s == S::kDict || s == S::kOpDict) {
    ParsedDictHeader d;
    if (!ParseDictHeader(region, region_end, rc, 8, &d)) {
      return false;
    }
    WordBitReader br(d.codes, d.dict);
    for (U32 i = 0; i < rc; ++i) {
      if (!d.ReadInt64(br.get(d.cw), out + i)) return false;
    }
    return true;
  }
  if (s == S::kBitWeave) {
    if (len < 9) {
      return false;
    }
    const I64 bv = static_cast<I64>(ReadBE64(region));
    const int w = static_cast<U8>(region[8]);
    if (w > 64) {
      std::fill_n(out, rc, bv);
      return true;
    }
    WordBitReader br = make_br(region + 9, rc, static_cast<U32>(w));
    for (U32 i = 0; i < rc; ++i) {
      out[i] = static_cast<I64>(static_cast<U64>(bv) + br.get(w));
    }
    return true;
  }
  if (s == S::kConst && len >= 8) {
    std::fill_n(out, rc, static_cast<I64>(ReadBE64(region)));
    return true;
  }
  if (DecodeCascadeI64All(region, s, prm, rc, region_end, out)) {
    return true;
  }
  for (U32 i = 0; i < rc; ++i) {
    out[i] = Int64RegionAt(region, s, prm, rc, i, region_end);
  }
  return true;
}

Value VarcharRegionAt(const char* r, Scheme s, uint32_t /*param*/, uint32_t n,
                      uint32_t idx, const char* end) {
  const char* p = r;
  if (s == Scheme::kPlain) {
    p = SkipLenPrefixed(r, end, idx);
  } else if (s == Scheme::kDict || s == Scheme::kOpDict) {
    ParsedDictHeader d;
    if (!ParseDictHeader(r, end, n, 0, &d)) {
      return {};
    }
    const uint64_t code = UnpackBitAt(
        d.codes, static_cast<uint64_t>(idx) * static_cast<uint64_t>(d.cw),
        d.cw);
    if (code >= d.ncodes) {
      return {};
    }
    p = SkipLenPrefixed(d.dict, end, static_cast<uint32_t>(code));
  } else if (s == Scheme::kFsst) {
    return VarcharRegionAtFsstFallback(r, n, idx, end);
  } else if (s != Scheme::kConst) {
    return {};
  }
  if (p + 4 > end) {
    return Value(std::string());
  }
  const uint32_t len = ReadBE32(p);
  return (p + 4 + len > end || len == 0) ? Value(std::string())
                                         : Value(std::string(p + 4, len));
}

#undef PAX_SIMD

}  // namespace tinylamb::pax_detail
