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

#include <algorithm>
#include <bit>
#include <cmath>
#include <utility>

#include "common/exception_status.hpp"
#include "common/parallel_work.hpp"
#include "table/pax_chunk/pax_chunk.hpp"
#include "table/pax_chunk/pax_chunk_internal.hpp"

namespace tinylamb {

bool TryAccumulateScaledSum(int64_t coefficient, platform::Int128 subtotal,
                            platform::Int128* total) {
  platform::Int128 scaled = 0;
  return CheckedMulI128(subtotal, coefficient, &scaled) &&
         CheckedAddI128(*total, scaled, total);
}

namespace {

using U8 = uint8_t;
using U16 = uint16_t;
using U32 = uint32_t;
using U64 = uint64_t;
using I64 = int64_t;
using I128 = platform::Int128;
using Footer = PaxChunk::Footer;
using CmpOp = PaxChunk::CompareOp;
using S = Scheme;
constexpr size_t kRg = PaxChunk::kRowGroupSize;
template <class T, class U>
constexpr T as(U v) {
  return static_cast<T>(v);
}
inline bool IsDict(S s) { return s == S::kDict || s == S::kOpDict; }
inline size_t CellIdx(const Footer& f, U32 g, slot_t c) {
  return (as<size_t>(g) * f.column_count) + c;
}
inline size_t RegLen(const char* r, const char* e) {
  return (r != nullptr && e != nullptr && e >= r) ? as<size_t>(e - r) : 0;
}
inline bool HasBytes(const char* r, const char* e, size_t n) {
  return RegLen(r, e) >= n;
}
inline const char* CellSpan(const PaxChunk& c, U32 g, slot_t col,
                            const char** end) {
  *end = RegionEndAt(c.GetFooter(), g, col, c.Data());
  return RegionStartAt(c.GetFooter(), g, col, c.Data(), 0);
}
inline bool ReadConstI64(const char* r, const char* e, I64* out) {
  if (!HasBytes(r, e, 8)) {
    return false;
  }
  *out = as<I64>(ReadBE64(r));
  return true;
}
inline bool HasZM(const Footer& f, size_t zi) {
  return f.all_zm_present && zi < f.all_zone_mins.size() &&
         zi < f.all_zone_maxs.size();
}
inline size_t MaskWords(size_t rc) { return (rc + 63U) / 64U; }
inline void MaskTail(U64* bits, size_t rc) {
  if ((rc & 63U) != 0U) {
    bits[rc >> 6] &= (1ULL << (rc & 63U)) - 1ULL;
  }
}
inline Status SumOverflow(const char* msg = "integer overflow in SUM") {
  return StatusError(StatusCode::kIsInfinity, msg);
}
bool TryDecodeRg(const PaxChunk& c, slot_t col, U32 g, I64* out) noexcept {
  try {
    c.DecodeInt64ColumnRg(col, g, out);
    return true;
  } catch (...) {
    return false;
  }
}
bool DecodeInto(const PaxChunk& c, slot_t col, U32 g, U16 rc,
                std::vector<I64>* buf) {
  if (buf->size() < rc) {
    buf->resize(rc);
  }
  return TryDecodeRg(c, col, g, buf->data());
}
inline void AccScan(ScanResult* r, U64 cnt, I64 sm) {
  r->hit_count += cnt;
  r->hit_sum = as<I64>(as<U64>(r->hit_sum) + as<U64>(sm));
}
inline void UpdateMinMax(AggOp op, I64 v, ReduceResult* res, bool* seen) {
  I64& dst = op == AggOp::kMin ? res->min_val : res->max_val;
  if (!*seen || (op == AggOp::kMin ? v < dst : v > dst)) {
    dst = v;
  }
  *seen = true;
}
template <class T>
void UniqueSorted(std::vector<T>* v) {
  std::sort(v->begin(), v->end());
  v->erase(std::unique(v->begin(), v->end()), v->end());
}
template <class Fn>
void ScanDictCodes(const ParsedDictHeader& d, U32 rc, Fn&& fn) {
  WordBitReader br(d.codes, d.dict);
  for (U32 i = 0; i < rc; ++i) {
    fn(i, br.get(d.cw));
  }
}
template <class Fn>
bool ForEachSetBit(const std::vector<U64>& words, U16 rc, Fn&& fn) {
  for (size_t w = 0; w < words.size(); ++w) {
    for (U64 bits = words[w]; bits != 0U; bits &= bits - 1) {
      const U16 i = as<U16>((w * 64) + as<U32>(std::countr_zero(bits)));
      if (i >= rc) {
        break;
      }
      if (!fn(i)) {
        return false;
      }
    }
  }
  return true;
}
inline void AndNotNulls(U16 rc, const U8* bmp, U64* bits) {
  if (bmp == nullptr) {
    return;
  }
  for (size_t b = 0; b < (as<size_t>(rc) + 7U) / 8U; ++b) {
    bits[b >> 3U] &= ~(as<U64>(ReverseByte(bmp[b])) << (8U * (b & 7U)));
  }
}
template <auto V, auto... Vs, class T, class Fn>
inline void DispatchVal(T v, Fn&& fn) {
  if (v == V) {
    fn(std::integral_constant<decltype(V), V>{});
  } else if constexpr (sizeof...(Vs) > 0) {
    DispatchVal<Vs...>(v, fn);
  }
}
template <class Fn>
inline void DispatchOp(ScanOp op, Fn&& fn) {
  using O = ScanOp;
  DispatchVal<O::kEq, O::kLe, O::kLt, O::kGe, O::kGt>(op, fn);
}
inline bool ValidCol(const Footer& f, slot_t c, const Schema* sc) {
  return c < f.column_count &&
         (sc == nullptr || IsSignedInt64PushdownColumn(*sc, c));
}
U64 CountMsbBits(const U8* bmp, U32 lo, U32 hi) {
  U64 cnt = 0;
  for (U32 i = lo; bmp != nullptr && i < hi;) {
    const U32 b = i & 7U;
    const U32 take = std::min(hi - i, 8U - b);
    const U8 m = as<U8>(((0xFFU << (8U - take)) & 0xFFU) >> b);
    cnt += as<U32>(std::popcount(as<U8>(bmp[i >> 3] & m)));
    i += take;
  }
  return cnt;
}
U64 CountColNonNull(const PaxChunk& c, const Footer& f, slot_t col) {
  U64 nn = 0;
  for (U32 g = 0; g < f.row_group_count; ++g) {
    nn += f.row_counts[g] -
          CountMsbBits(c.CellNullBits(g, col), 0, f.row_counts[g]);
  }
  return nn;
}
inline bool EmptyI64Pred(ScanOp op, I64 lit) {
  return (op == ScanOp::kLt && lit == INT64_MIN) ||
         (op == ScanOp::kGt && lit == INT64_MAX);
}
// 0 = none match, 1 = partial, 2 = all match.
template <class Op, class T>
int RangeStatus(Op op, T mn, T mx, T lit) {
  const bool upper = op == Op::kLe || op == Op::kLt;
  if (op == Op::kEq ? (lit < mn || lit > mx)
                    : !EvalCompareOp(op, upper ? mn : mx, lit)) {
    return 0;
  }
  return (op == Op::kEq ? (mn == mx && mn == lit)
                        : EvalCompareOp(op, upper ? mx : mn, lit))
             ? 2
             : 1;
}
int ZoneStatus(const Footer& f, U32 g, slot_t col, ScanOp op, I64 lit) {
  const size_t zi = CellIdx(f, g, col);
  return (!HasZM(f, zi) || RgColHasNull(f, g, col))
             ? 1
             : RangeStatus(op, f.all_zone_mins[zi], f.all_zone_maxs[zi], lit);
}
bool MatchInverted(const Footer& f, U32 g, slot_t col,
                   std::span<const I64> lits, ScanResult* r) {
  const InvertedCell* cell = FindInvertedCell(f, g, col);
  if (cell == nullptr) {
    return false;
  }
  for (I64 lit : lits) {
    if (const InvertedPosting* p = FindInvertedPosting(*cell, lit)) {
      AccScan(r, p->rows.size(), as<I64>(as<U64>(lit) * p->rows.size()));
    }
  }
  return true;
}
template <class Res, class Init, class RgFn, class Combine>
StatusOr<Res> RunParallelRg(bool par, int nt_in, U32 rg, U32 sweeps,
                            Init&& init, RgFn&& rg_fn, Combine&& combine) {
  auto run = [&](U32 start, U32 stride, Res& dst, const char* msg) -> Status {
    try {
      auto scratch = init();
      for (U32 sw = 0; sw < sweeps; ++sw) {
        for (U32 g = start; g < rg; g += stride) {
          RETURN_IF_FAIL(rg_fn(g, dst, scratch));
        }
      }
      return Status::kSuccess;
    } catch (...) {
      return StatusFromCurrentException(msg);
    }
  };
  Res total{};
  if (!par || rg <= 1 || sweeps == 0) {
    RETURN_IF_FAIL(run(0, 1, total, "pax chunk aggregate failed"));
    return total;
  }
  const auto nt = as<size_t>(std::clamp(
      nt_in <= 0 ? as<int>(ParallelWorkerCount(rg)) : nt_in, 1, as<int>(rg)));
  std::vector<Res> res(nt);
  std::vector<Status> errs(nt, Status::kSuccess);
  RETURN_IF_FAIL(RunParallelTasks(nt, [&](size_t t) {
    errs[t] =
        run(as<U32>(t), as<U32>(nt), res[t], "pax chunk scan worker failed");
  }));
  for (const Status& st : errs) {
    RETURN_IF_FAIL(st);
  }
  for (const auto& r : res) {
    RETURN_IF_FAIL(combine(total, r));
  }
  return total;
}
template <class RgFn>
StatusOr<ScanResult> RunParallelScan(bool par, int nt, U32 rg, U32 sweeps,
                                     RgFn&& fn) {
  return RunParallelRg<ScanResult>(
      par, nt, rg, sweeps, [] { return 0; },
      [&](U32 g, ScanResult& r, int&) {
        fn(g, r);
        return Status::kSuccess;
      },
      [](ScanResult& d, const ScanResult& r) {
        AccScan(&d, r.hit_count, r.hit_sum);
        return Status::kSuccess;
      });
}
bool ParseAlp(const char* r, size_t len, U32 rc, ParsedAlpHeader* alp,
              U32* prm) {
  return ParseAlpHeader(r, len, rc, alp) && ValidateAlpInner(*alp, rc, prm);
}
template <class Fn>
void ForEachAlpExc(const ParsedAlpHeader& alp, U32 rc, Fn&& fn) {
  for (U32 k = 0; k < alp.nexc; ++k) {
    const char* ep = alp.exc + (as<size_t>(k) * 10);
    if (const U32 pos = ReadBE16(ep); pos < rc) {
      fn(pos, as<I64>(ReadBE64(ep + 2)));
    }
  }
}
template <bool BE>
inline I64 ReadAt(const void* src, size_t i) {
  return BE ? as<I64>(ReadBE64(static_cast<const char*>(src) + (i * 8)))
            : static_cast<const I64*>(src)[i];
}
template <bool BE>
void FillMaskTail(const void* src, U32 i, U32 n, ScanOp op, I64 lit,
                  U64* bits) {
  for (; i < n; ++i) {
    if (EvalCompareOp(op, ReadAt<BE>(src, i), lit)) {
      SetLsbBit(bits, i);
    }
  }
}
template <bool BE>
void ScanCountSumTail(const void* src, U32 n, size_t i, ScanOp op, I64 lit,
                      U64 cnt, U64 sm, U64* cnt_out, U64* sm_out) {
  for (; i < n; ++i) {
    if (const I64 v = ReadAt<BE>(src, i); EvalCompareOp(op, v, lit)) {
      ++cnt;
      sm += as<U64>(v);
    }
  }
  *cnt_out = cnt;
  *sm_out = sm;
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
template <size_t kStep, class Fn>
inline size_t ForEachVec4(size_t n, Fn&& step) {
  size_t i = 0;
  for (; i + (4 * kStep) <= n; i += 4 * kStep) {
    for (size_t k = 0; k < 4; ++k) {
      step(k, i + (k * kStep));
    }
  }
  for (; i + kStep <= n; i += kStep) {
    step(0, i);
  }
  return i;
}
void UnpackForBaTail(const unsigned char* vp, U32 n, U32 i, U32 bpv, I64 base,
                     I64* out) {
  const auto* cp = reinterpret_cast<const char*>(vp);
  for (; i < n; ++i) {
    const U64 off = ReadForByteOffset(cp + (as<size_t>(i) * bpv), bpv,
                                      as<U64>(n - i) * bpv >= 8);
    out[i] = as<I64>(as<U64>(base) + off);
  }
}
void UnpackPlainTail(const char* r, U32 n, size_t i, I64* out) {
  for (; i < n; ++i) {
    out[i] = as<I64>(ReadBE64(r + (i * 8)));
  }
}
void PlainSum128Tail(const char* r, U32 n, size_t i, U64 lo, I64 hi,
                     I128* out) {
  for (; i < n; ++i) {
    const U64 v = ReadBE64(r + (i * 8));
    lo += v & 0xFFFFFFFFULL;
    hi += static_cast<int32_t>(v >> 32);
  }
  *out = (as<I128>(hi) * (INT64_C(1) << 32)) + as<I128>(lo);
}
#else
#define PAX_SIMD 0
#endif

#ifdef __AVX2__
#define PAX_A512 __attribute__((target("avx512f,avx512bw")))
#define PAX_A512VL __attribute__((target("avx512f,avx512bw,avx512vl")))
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
template <bool BE>
inline __m256i LoadAvx2(const void* src, size_t row, __m256i bs) {
  const __m256i v = Ld256(static_cast<const char*>(src) + (row * 8));
  return BE ? _mm256_shuffle_epi8(v, bs) : v;
}
inline U64 HsumAvx2(const std::array<__m256i, 4>& v) {
  alignas(32) std::array<U64, 4> l{};
  St256(l.data(), _mm256_add_epi64(_mm256_add_epi64(v[0], v[1]),
                                   _mm256_add_epi64(v[2], v[3])));
  return l[0] + l[1] + l[2] + l[3];
}
#if defined(__x86_64__) || defined(__i386__)
#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC push_options
#pragma GCC target("avx512f,avx512bw,avx512vl")
#endif
PAX_A512 inline __m512i Avx512Bswap() {
  return _mm512_broadcast_i32x4(Ld128(kBswap16.data()));
}
PAX_A512 void DecodePlainAvx512(const char* r, U32 n, I64* out) {
  const __m512i bs = Avx512Bswap();
  auto step = [&](U32 row) {
    _mm512_storeu_si512(
        out + row,
        _mm512_shuffle_epi8(_mm512_loadu_si512(r + (as<size_t>(row) * 8)), bs));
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
#ifdef __x86_64__
template <ScanOp Op, bool BE>
PAX_A512VL U32 FillMaskAvx512(const void* src, U32 n, I64 lit, U64* bits) {
  constexpr std::array<int, 5> kCmp = {_MM_CMPINT_EQ, _MM_CMPINT_LE,
                                       _MM_CMPINT_LT, _MM_CMPINT_NLT,
                                       _MM_CMPINT_NLE};
  constexpr int kImm = kCmp[as<size_t>(Op)];
  const __m512i vl = _mm512_set1_epi64(lit);
  const __m512i bs = BE ? Avx512Bswap() : _mm512_setzero_si512();
  const auto* base = static_cast<const char*>(src);
  U32 i = 0;
  for (; i + 64 <= n; i += 64) {
    U64 w = 0;
    for (U32 j = 0; j < 8; ++j) {
      __m512i v = _mm512_loadu_si512(base + (as<size_t>(i + (8U * j)) * 8));
      v = BE ? _mm512_shuffle_epi8(v, bs) : v;
      w |= as<U64>(_mm512_cmp_epi64_mask(v, vl, kImm)) << (8U * j);
    }
    bits[i >> 6] = w;
  }
  return i;
}
#endif
#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC pop_options
#endif
#endif
template <ScanOp Op>
inline __m256i Cmp256(__m256i v, __m256i vl) {
  using O = ScanOp;
  if constexpr (Op == O::kEq) {
    return _mm256_cmpeq_epi64(v, vl);
  }
  constexpr bool kFlip = Op == O::kLt || Op == O::kGe;
  const __m256i gt = _mm256_cmpgt_epi64(kFlip ? vl : v, kFlip ? v : vl);
  return (Op == O::kLe || Op == O::kGe)
             ? _mm256_xor_si256(gt, _mm256_set1_epi64x(-1))
             : gt;
}
template <ScanOp Op, bool BE>
void FillMaskAvx2(const void* src, U32 n, ScanOp op, I64 lit, U64* bits) {
  const __m256i bs = BE ? Avx2Bswap() : _mm256_setzero_si256();
  const __m256i vl = _mm256_set1_epi64x(lit);
  auto m4 = [&](U32 row) {
    const __m256i m = Cmp256<Op>(LoadAvx2<BE>(src, row, bs), vl);
    return as<U64>(as<U32>(_mm256_movemask_pd(_mm256_castsi256_pd(m))));
  };
  U32 i = 0;
  for (; i + 64 <= n; i += 64) {
    U64 w = 0;
    for (U32 j = 0; j < 16; ++j) {
      w |= m4(i + (j * 4)) << (j * 4);
    }
    bits[i >> 6] = w;
  }
  for (; i + 4 <= n; i += 4) {
    bits[i >> 6] |= m4(i) << (i & 63U);
  }
  FillMaskTail<BE>(src, i, n, op, lit, bits);
}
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
      st16_256(i, Ld256(vp + (as<size_t>(i) * 2)));
    }
  } else if (bpv == 4) {
    for (; i + 8 <= n; i += 8) {
      const __m256i b = Ld256(vp + (as<size_t>(i) * 4));
      st32(i, Lo128(b));
      st32(i + 4, Hi128(b));
    }
  } else if (bpv == 8) {
    for (; i + 4 <= n; i += 4) {
      St256(out + i, _mm256_add_epi64(Ld256(vp + (as<size_t>(i) * 8)), vb));
    }
  } else {
    const __m128i ctl = Ld128(InitByteShuffleCtl(bpv).data());
    const U64 nb = as<U64>(n) * bpv;
    auto shuf = [&](U32 row) {
      return _mm_shuffle_epi8(Ld128(vp + (as<size_t>(row) * bpv)), ctl);
    };
    for (; i + 2 <= n && ((as<U64>(i) + 2) * bpv) + 16 <= nb; i += 4) {
      St256(out + i,
            _mm256_add_epi64(_mm256_set_m128i(shuf(i + 2), shuf(i)), vb));
    }
    for (; i + 2 <= n && (as<U64>(i) * bpv) + 16 <= nb; i += 2) {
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
    St256(out + i, LoadAvx2<true>(r, i, bs));
    St256(out + i + 4, LoadAvx2<true>(r, i + 4, bs));
  }
  UnpackPlainTail(r, n, i, out);
}
void PlainSum128Simd(const char* r, U32 n, I128* out) {
  const __m256i bs = Avx2Bswap();
  const __m256i lm = _mm256_set1_epi64x(0xFFFFFFFF);
  const __m256i sm = _mm256_set1_epi64x(INT64_C(0x80000000));
  std::array<__m256i, 4> lv{};
  std::array<__m256i, 4> hv{};
  const size_t i = ForEachVec4<4>(n, [&](size_t k, size_t row) {
    const __m256i v = LoadAvx2<true>(r, row, bs);
    const __m256i hi = _mm256_srli_epi64(v, 32);
    lv[k] = _mm256_add_epi64(lv[k], _mm256_and_si256(v, lm));
    hv[k] = _mm256_add_epi64(
        hv[k],
        _mm256_sub_epi64(hi, _mm256_slli_epi64(_mm256_and_si256(hi, sm), 1)));
  });
  PlainSum128Tail(r, n, i, HsumAvx2(lv), as<I64>(HsumAvx2(hv)), out);
}
template <ScanOp Op, bool BE>
void ScanCountSumSimdImpl(const void* src, U32 n, ScanOp op, I64 lit,
                          U64* cnt_out, U64* sm_out) {
  const __m256i bs = BE ? Avx2Bswap() : _mm256_setzero_si256();
  const __m256i vl = _mm256_set1_epi64x(lit);
  std::array<__m256i, 4> sv{};
  std::array<U64, 4> cv{};
  const size_t i = ForEachVec4<4>(n, [&](size_t k, size_t row) {
    const __m256i v = LoadAvx2<BE>(src, row, bs);
    const __m256i m = Cmp256<Op>(v, vl);
    cv[k] += as<U32>(
        std::popcount(as<U32>(_mm256_movemask_pd(_mm256_castsi256_pd(m)))));
    sv[k] = _mm256_add_epi64(sv[k], _mm256_and_si256(v, m));
  });
  ScanCountSumTail<BE>(src, n, i, op, lit, cv[0] + cv[1] + cv[2] + cv[3],
                       HsumAvx2(sv), cnt_out, sm_out);
}
#undef PAX_A512
#undef PAX_A512VL
#elif defined(__ARM_NEON) && defined(__aarch64__)
template <bool BE>
inline int64x2_t LoadNeon(const void* src, size_t row) {
  return BE ? vreinterpretq_s64_u8(
                  vrev64q_u8(vld1q_u8(static_cast<const U8*>(src) + (row * 8))))
            : vld1q_s64(static_cast<const I64*>(src) + row);
}
inline U64 HsumNeon(const std::array<uint64x2_t, 4>& v) {
  const uint64x2_t s = vaddq_u64(vaddq_u64(v[0], v[1]), vaddq_u64(v[2], v[3]));
  return vgetq_lane_u64(s, 0) + vgetq_lane_u64(s, 1);
}
template <ScanOp Op>
inline uint64x2_t CmpNeon(int64x2_t v, int64x2_t vl) {
  using O = ScanOp;
  if constexpr (Op == O::kEq) {
    return vceqq_s64(v, vl);
  }
  constexpr bool kFlip = Op == O::kLt || Op == O::kLe;
  const int64x2_t a = kFlip ? vl : v;
  const int64x2_t b = kFlip ? v : vl;
  return (Op == O::kLt || Op == O::kGt) ? vcgtq_s64(a, b) : vcgeq_s64(a, b);
}
template <ScanOp Op, bool BE>
inline U8 Pack8Neon(const void* ptr, U32 row, int64x2_t vl) {
  static constexpr U64 kW[4][2] = {{1, 2}, {4, 8}, {16, 32}, {64, 128}};
  uint64x2_t acc = vdupq_n_u64(0);
  for (U32 k = 0; k < 4; ++k) {
    acc = vorrq_u64(acc,
                    vandq_u64(CmpNeon<Op>(LoadNeon<BE>(ptr, row + (k * 2)), vl),
                              vld1q_u64(kW[k])));
  }
  return as<U8>(vgetq_lane_u64(acc, 0) | vgetq_lane_u64(acc, 1));
}
template <ScanOp Op, bool BE>
void FillMaskNeonImpl(const void* src, U32 n, ScanOp op, I64 lit, U64* bits) {
  const int64x2_t vl = vdupq_n_s64(lit);
  U32 i = 0;
  for (; i + 64 <= n; i += 64) {
    U64 w = 0;
    for (U32 b = 0; b < 8; ++b) {
      w |= as<U64>(Pack8Neon<Op, BE>(src, i + (b * 8), vl)) << (b * 8);
    }
    bits[i >> 6] = w;
  }
  for (; i + 8 <= n; i += 8) {
    bits[i >> 6] |= as<U64>(Pack8Neon<Op, BE>(src, i, vl)) << (i & 63U);
  }
  FillMaskTail<BE>(src, i, n, op, lit, bits);
}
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
      st16(i, vreinterpretq_u16_u8(vld1q_u8(vp + (as<size_t>(i) * 2))));
    }
  } else if (bpv == 4) {
    for (; i + 4 <= n; i += 4) {
      st32(i, vreinterpretq_u32_u8(vld1q_u8(vp + (as<size_t>(i) * 4))));
    }
  } else if (bpv == 8) {
    for (; i + 2 <= n; i += 2) {
      st64(i, vreinterpretq_u64_u8(vld1q_u8(vp + (as<size_t>(i) * 8))));
    }
  } else {
    const uint8x16_t ctl = vld1q_u8(InitByteShuffleCtl(bpv).data());
    const U64 nb = as<U64>(n) * bpv;
    for (; i + 2 <= n && (as<U64>(i) * bpv) + 16 <= nb; i += 2) {
      st64(i, vreinterpretq_u64_u8(
                  vqtbl1q_u8(vld1q_u8(vp + (as<size_t>(i) * bpv)), ctl)));
    }
  }
  UnpackForBaTail(vp, n, i, bpv, base, out);
}
void DecodePlainSimd(const char* r, U32 n, I64* out) {
  size_t i = 0;
  for (; i + 4 <= n; i += 4) {
    vst1q_s64(out + i, LoadNeon<true>(r, i));
    vst1q_s64(out + i + 2, LoadNeon<true>(r, i + 2));
  }
  UnpackPlainTail(r, n, i, out);
}
void PlainSum128Simd(const char* r, U32 n, I128* out) {
  const uint64x2_t lm = vdupq_n_u64(0xFFFFFFFFULL);
  std::array<uint64x2_t, 4> lv{};
  std::array<uint64x2_t, 4> hv{};
  const size_t i = ForEachVec4<2>(n, [&](size_t k, size_t row) {
    const int64x2_t v = LoadNeon<true>(r, row);
    lv[k] = vaddq_u64(lv[k], vandq_u64(vreinterpretq_u64_s64(v), lm));
    hv[k] = vaddq_u64(hv[k], vreinterpretq_u64_s64(vshrq_n_s64(v, 32)));
  });
  PlainSum128Tail(r, n, i, HsumNeon(lv), as<I64>(HsumNeon(hv)), out);
}
template <ScanOp Op, bool BE>
void ScanCountSumSimdImpl(const void* src, U32 n, ScanOp op, I64 lit,
                          U64* cnt_out, U64* sm_out) {
  const int64x2_t vl = vdupq_n_s64(lit);
  std::array<uint64x2_t, 4> sv{};
  std::array<uint64x2_t, 4> cv{};
  const size_t i = ForEachVec4<2>(n, [&](size_t k, size_t row) {
    const int64x2_t v = LoadNeon<BE>(src, row);
    const uint64x2_t m = CmpNeon<Op>(v, vl);
    cv[k] = vsubq_u64(cv[k], m);
    sv[k] = vaddq_u64(sv[k], vandq_u64(vreinterpretq_u64_s64(v), m));
  });
  ScanCountSumTail<BE>(src, n, i, op, lit, HsumNeon(cv), HsumNeon(sv), cnt_out,
                       sm_out);
}
#endif

template <bool BE>
inline void FillMaskFromSrc(const void* src, U32 n, ScanOp op, I64 lit,
                            U64* bits) {
  if (n == 0) {
    return;
  }
#ifdef __AVX2__
  DispatchOp(op, [&](auto tag) {
    constexpr ScanOp kOp = decltype(tag)::value;
    U32 done = 0;
#ifdef __x86_64__
    static const bool kA512 = __builtin_cpu_supports("avx512f") &&
                              __builtin_cpu_supports("avx512bw") &&
                              __builtin_cpu_supports("avx512vl");
    if (kA512) {
      done = FillMaskAvx512<kOp, BE>(src, n, lit, bits);
    }
#endif
    if (done < n) {
      FillMaskAvx2<kOp, BE>(
          static_cast<const char*>(src) + (as<size_t>(done) * 8), n - done, op,
          lit, bits + (done >> 6));
    }
  });
#elif defined(__ARM_NEON) && defined(__aarch64__)
  DispatchOp(op, [&](auto tag) {
    FillMaskNeonImpl<decltype(tag)::value, BE>(src, n, op, lit, bits);
  });
#else
  FillMaskTail<BE>(src, 0, n, op, lit, bits);
#endif
}
template <bool BE>
inline void ScanCountSumSrc(const void* src, U32 n, ScanOp op, I64 lit,
                            U64* cnt, U64* sm) {
#if PAX_SIMD
  DispatchOp(op, [&](auto tag) {
    ScanCountSumSimdImpl<decltype(tag)::value, BE>(src, n, op, lit, cnt, sm);
  });
#else
  ScanCountSumTail<BE>(src, n, 0, op, lit, 0, 0, cnt, sm);
#endif
}
template <class T, size_t kN>
struct SmallBuf {
  std::array<T, kN> stack{};
  std::vector<T> heap;
  T* ptr{stack.data()};
  explicit SmallBuf(size_t n) : heap(n > kN ? n : 0) {
    if (n > kN) {
      ptr = heap.data();
    }
  }
  T* data() { return ptr; }
  T& operator[](size_t i) { return ptr[i]; }
};
#if PAX_SIMD
const char* PlainRegionPtr(const PaxChunk& c, const Footer& f, U32 g,
                           slot_t col, U16 rc) {
  const char* end = nullptr;
  const char* r = static_cast<S>(f.encodings[CellIdx(f, g, col)]) == S::kPlain
                      ? CellSpan(c, g, col, &end)
                      : nullptr;
  return HasBytes(r, end, as<size_t>(rc) * 8) ? r : nullptr;
}
#endif

}  // namespace

bool PaxChunk::IsCellNull(uint32_t g, slot_t c, uint32_t local) const {
  return CellIsNull(footer_, g, c, local);
}

bool PaxChunk::CellHasNull(uint32_t g, slot_t c) const {
  return RgColHasNull(footer_, g, c);
}

const uint8_t* PaxChunk::CellNullBits(uint32_t g, slot_t c,
                                      bool* truncated) const {
  auto fail = [&](bool trunc) -> const U8* {
    if (truncated != nullptr) {
      *truncated = trunc;
    }
    return nullptr;
  };
  fail(false);
  if (!footer_.null_present ||
      (footer_.null_summary_valid && !footer_.null_any)) {
    return nullptr;
  }
  if (c >= footer_.column_count || g >= footer_.row_group_count ||
      g >= footer_.row_counts.size()) {
    return fail(true);
  }
  if (g >= null_rg_offsets_.size()) {
    return RgColNullBits(footer_, g, c, truncated);
  }
  const size_t cb = (as<size_t>(footer_.row_counts[g]) + 7) / 8;
  const size_t off = as<size_t>(null_rg_offsets_[g]) + (as<size_t>(c) * cb);
  return off + cb > footer_.null_bitmaps.size()
             ? fail(true)
             : footer_.null_bitmaps.data() + off;
}
double PaxChunk::SchemeDecodeCost(Scheme s) {
  return SchemeDecodeCostInternal(s);
}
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
        p, std::min(p + (((as<size_t>(n) * w) + 7) / 8), region_end));
  };
#if PAX_SIMD
  if (s == S::kForBp && prm >= 1 && prm <= 8 &&
      len >= 8 + (as<size_t>(rc) * prm)) {
    UnpackForBaSimd(reinterpret_cast<const unsigned char*>(region) + 8, rc, prm,
                    as<I64>(ReadBE64(region)), out);
    return;
  }
  if (s == S::kPlain && len >= as<size_t>(rc) * 8) {
    DecodePlainSimd(region, rc, out);
    return;
  }
#endif
  if (s == S::kRle && prm <= rc && len >= 4 && prm <= (len - 4) / 12 &&
      DecodeInnerI64All(region, as<U8>(s), prm, rc, region_end, out)) {
    return;
  }
  if (s == S::kAlp) {
    ParsedAlpHeader alp;
    U32 iprm = 0;
    if (!ParseAlp(region, len, rc, &alp, &iprm)) {
      zero();
      return;
    }
    DecodeInt64RegionFast(alp.inner, region_end, alp.backend, iprm, rc, out);
    const double f10 = AlpFactorOf(alp.exp);
    for (U32 i = 0; i < rc; ++i) {
      out[i] = AlpDecodeMantissa(out[i], f10);
    }
    ForEachAlpExc(alp, rc, [&](U32 pos, I64 val) { out[pos] = val; });
    return;
  }
  if (s == S::kDeltaFp) {
    const size_t hdr =
        8 +
        (as<size_t>((rc + kDeltaCheckpointEvery - 1) / kDeltaCheckpointEvery) *
         8);
    if (len < hdr || prm > 64) {
      zero();
      return;
    }
    U64 v = ReadBE64(region);
    out[0] = as<I64>(v);
    if (rc > 1) {
      WordBitReader br = make_br(region + hdr, rc - 1, prm);
      for (U32 i = 1; i < rc; ++i) {
        out[i] = as<I64>(v += br.get(as<int>(prm)));
      }
    }
    return;
  }
  if (IsDict(s)) {
    ParsedDictHeader d;
    if (!ParseDictHeader(region, region_end, rc, 8, &d)) {
      zero();
      return;
    }
    ScanDictCodes(d, rc, [&](U32 i, U64 c) { out[i] = d.ValueAt(c); });
    return;
  }
  if (s == S::kBitWeave) {
    if (len < 9) {
      zero();
      return;
    }
    const I64 bv = as<I64>(ReadBE64(region));
    const int w = as<U8>(region[8]);
    if (w > 64) {
      std::fill_n(out, rc, bv);
      return;
    }
    WordBitReader br = make_br(region + 9, rc, as<U32>(w));
    for (U32 i = 0; i < rc; ++i) {
      out[i] = as<I64>(as<U64>(bv) + br.get(w));
    }
    return;
  }
  if (I64 cv = 0; s == S::kConst && ReadConstI64(region, region_end, &cv)) {
    std::fill_n(out, rc, cv);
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
  const size_t oi = CellIdx(footer_, g, col);
  if (oi >= footer_.column_offsets.size() || oi >= footer_.encodings.size() ||
      oi >= footer_.params.size()) {
    throw std::out_of_range("DecodeInt64ColumnRg: footer arrays misaligned");
  }
  const U16 rc = footer_.row_counts[g];
  if (rc == 0) {
    return;
  }
  const char* r = RegionStartAt(footer_, g, col, data_, 0);
  if (r == nullptr) {
    throw std::out_of_range("DecodeInt64ColumnRg: hostile column offset");
  }
  DecodeInt64RegionFast(r, RegionEndAt(footer_, g, col, data_),
                        static_cast<S>(footer_.encodings[oi]),
                        footer_.params[oi], rc, out);
}

bool Chimp128ColumnCountSum(const PaxChunk& chunk, slot_t col,
                            PaxChunk::CompareOp op, double literal,
                            uint64_t* count_out, double* sum_out,
                            const Schema* sc) {
  const Footer& f = chunk.GetFooter();
  if (count_out == nullptr || sum_out == nullptr || !FooterArraysValid(f) ||
      col >= f.column_count ||
      (sc != nullptr && (col >= sc->ColumnCount() ||
                         sc->GetColumn(col).Type() != ValueType::kDouble))) {
    return false;
  }
  const bool lnan = std::isnan(literal);
  U64 count = 0;
  double sum = 0.0;
  bool has_c128 = false;
  for (U32 g = 0; g < f.row_group_count; ++g) {
    const U16 rows = f.row_counts[g];
    if (rows > kRg) {
      return false;
    }
    if (rows == 0) {
      continue;
    }
    bool trunc = false;
    const U8* nb = chunk.CellNullBits(g, col, &trunc);
    auto is_null = [&](U32 r) {
      return trunc ? CellIsNull(f, g, col, r)
                   : (nb != nullptr && TestMsbBit(nb, r));
    };
    auto scan = [&](U32 st, U32 n, const auto* raw) {
      for (U32 r = 0; r < n; ++r) {
        if (is_null(st + r)) {
          continue;
        }
        const double v = Chimp128Double(as<U64>(raw[r]));
        const bool vn = std::isnan(v);
        if ((vn || lnan) ? EvalCompareOp(op, vn ? 0 : 1, lnan ? 0 : 1)
                         : EvalCompareOp(op, v, literal)) {
          ++count;
          sum += v;
        }
      }
    };
    const size_t off = CellIdx(f, g, col);
    if (static_cast<S>(f.encodings[off]) != S::kChimp128) {
      std::array<I64, kRg> dec{};
      if (!TryDecodeRg(chunk, col, g, dec.data())) {
        return false;
      }
      scan(0, rows, dec.data());
      continue;
    }
    has_c128 = true;
    const char* r = RegionStartAt(f, g, col, chunk.Data(), 4);
    const char* e = RegionEndAt(f, g, col, chunk.Data());
    Chimp128Region parsed;
    if (r == nullptr || e == nullptr ||
        !ParseChimp128Region(r, rows, f.params[off], e, &parsed) ||
        (!chunk.HasValidatedChimp128Metadata() &&
         !Chimp128MetadataMatches(parsed))) {
      return false;
    }
    auto has_null_in = [&](U32 st, U32 n) {
      if (!trunc) {
        return CountMsbBits(nb, st, st + n) != 0;
      }
      for (U32 k = 0; k < n; ++k) {
        if (CellIsNull(f, g, col, st + k)) {
          return true;
        }
      }
      return false;
    };
    for (U32 bi = 0; bi < parsed.block_count; ++bi) {
      const Chimp128Block& md = parsed.blocks[bi];
      const U32 st = bi * kChimp128BlockRows;
      if (md.numeric_metadata && !lnan) {
        const double mn = Chimp128Double(md.minimum);
        const double mx = Chimp128Double(md.maximum);
        if (!std::isnan(mn) && !std::isnan(mx)) {
          const int cmp = RangeStatus(op, mn, mx, literal);
          if (cmp == 0) {
            continue;
          }
          // Lean proof:
          // lean/TinylambOpt/ResearchProofs/UnconditionalBlockSumAvgReuse.lean
          // (sound)
          const double bs = Chimp128Double(md.sum);
          if (cmp == 2 && !has_null_in(st, md.rows) && !std::isinf(bs) &&
              !std::isinf(sum + bs)) {
            count += md.rows;
            sum += bs;
            continue;
          }
        }
      }
      std::array<U64, kChimp128BlockRows> dec{};
      if (!DecodeChimp128Block(md, dec.data())) {
        return false;
      }
      scan(st, md.rows, dec.data());
    }
  }
  if (!has_c128) {
    return false;
  }
  *count_out = count;
  *sum_out = sum;
  return true;
}

uint64_t ApproxCountDistinct(const PaxChunk& chunk, slot_t col) {
  const Footer& f = chunk.GetFooter();
  if (!f.hll_present || col >= f.column_count) {
    return 0;
  }
  constexpr U32 kM = 64;
  std::array<U8, kM> regs{};
  for (U32 g = 0; g < f.row_group_count; ++g) {
    const size_t base = CellIdx(f, g, col) * kM;
    if (base + kM > f.hll_sketches.size()) {
      break;
    }
    for (U32 r = 0; r < kM; ++r) {
      regs[r] = std::max(regs[r], f.hll_sketches[base + r]);
    }
  }
  double z_inv = 0.0;
  U32 zeros = 0;
  for (U8 r : regs) {
    z_inv += std::ldexp(1.0, -static_cast<int>(r));
    zeros += r == 0U ? 1U : 0U;
  }
  double est = 0.709 * kM * kM / z_inv;
  if (est <= 2.5 * kM && zeros > 0) {
    est = kM * std::log(as<double>(kM) / as<double>(zeros));
  }
  return as<U64>(std::llround(est));
}

namespace {
void SvSetRangeRaw(U64* bits, U32 s, U32 e) {
  for (U32 w = s >> 6; s < e; ++w) {
    const U32 lo = s & 63U;
    const U32 take = std::min(e - s, 64U - lo);
    bits[w] |= take == 64U ? ~0ULL : (((1ULL << take) - 1ULL) << lo);
    s += take;
  }
}
template <class Pred, class Fn>
void ScanDictWithPass(const ParsedDictHeader& d, U32 rc, U8 clamp, Pred&& pred,
                      Fn&& fn) {
  SmallBuf<U8, 1025> pb(as<size_t>(d.ncodes) + 1);
  for (U32 k = 0; k < d.ncodes; ++k) {
    pb[k] = pred(d.ValueAt(k)) ? 1 : 0;
  }
  pb[d.ncodes] = clamp;
  ScanDictCodes(d, rc, [&](U32 i, U64 c) {
    if (pb[c < d.ncodes ? c : d.ncodes] != 0) {
      fn(i, c);
    }
  });
}
template <class Fn>
bool TryEmitDictExpanded(const ParsedDictHeader& d, U32 n, U64* out, Fn&& ok) {
  const U32 cw = as<U32>(d.cw);
  if (!DictPassByteExpandable(cw)) {
    return false;
  }
  std::array<U8, 16> pass{};
  for (U32 k = 0; k < (1U << cw); ++k) {
    pass[k] = ok(k) ? 1 : 0;
  }
  struct Cache {
    U32 cw{0};
    std::array<U8, 16> pass{};
    std::array<U8, 256> tbl{};
  };
  thread_local Cache c;
  if (c.cw != cw || c.pass != pass) {
    const U32 pb = 8U / cw;
    const U32 cm = (1U << cw) - 1U;
    for (U32 b = 0; b < 256; ++b) {
      U32 bits = 0;
      for (U32 k = 0; k < pb; ++k) {
        bits |= as<U32>(pass[(b >> (8U - (cw * (k + 1U)))) & cm]) << k;
      }
      c.tbl[b] = as<U8>(bits);
    }
    c.cw = cw;
    c.pass = pass;
  }
  const auto* src = reinterpret_cast<const U8*>(d.codes);
  DispatchVal<8U, 4U, 2U>(8U / cw, [&](auto tag) {
    constexpr U32 kPb = decltype(tag)::value;
    U32 i = 0;
    for (; i + 64 <= n; i += 64) {
      U64 w = 0;
      for (U32 j = 0; j < 64; j += kPb) {
        w |= as<U64>(c.tbl[src[(i + j) / kPb]]) << j;
      }
      out[i >> 6] |= w;
    }
    for (U32 j = 0; i + j < n; ++j) {
      out[i >> 6] |= as<U64>((c.tbl[src[(i + j) / kPb]] >> (j % kPb)) & 1U)
                     << j;
    }
  });
  return true;
}
template <class Fn>
bool ApplySimpleMask(const char* r, const char* e, S s, U32 prm, U32 rc,
                     U64* out, Fn&& match, U8 clamp) {
  auto set_if = [&](I64 v, U32 p0, U32 p1) {
    if (match(v)) {
      SvSetRangeRaw(out, p0, p1);
    }
  };
  if (I64 v = 0; s == S::kConst) {
    if (!ReadConstI64(r, e, &v)) {
      return false;
    }
    set_if(v, 0, rc);
    return true;
  }
  if (s == S::kRle) {
    U32 idx = 0;
    if (!WalkRleRuns(r, e, prm, rc, set_if, &idx)) {
      return false;
    }
    if (idx < rc) {
      set_if(0, idx, rc);
    }
    return true;
  }
  ParsedDictHeader d;
  if (s != S::kDict || !ParseDictHeader(r, e, rc, 8, &d)) {
    return false;
  }
  if (!TryEmitDictExpanded(d, rc, out, [&](U32 k) {
        return k < d.ncodes ? match(d.ValueAt(k)) : clamp != 0;
      })) {
    ScanDictWithPass(d, rc, clamp, match,
                     [&](U32 i, U64) { SetLsbBit(out, i); });
  }
  return true;
}
bool TryFastPredicateMask(const PaxChunk& chunk, const Predicate& p, U32 g,
                          U64* out) {
  const Footer& f = chunk.GetFooter();
  const U16 rc = f.row_counts[g];
  const size_t oi = CellIdx(f, g, p.col);
  const auto s = static_cast<S>(f.encodings[oi]);
  const char* e = nullptr;
  const char* r = CellSpan(chunk, g, p.col, &e);
  if (r == nullptr) {
    return false;
  }
#if PAX_SIMD
  if (s == S::kPlain && HasBytes(r, e, as<size_t>(rc) * 8)) {
    FillMaskFromSrc<true>(r, rc, p.op, p.lit, out);
    return true;
  }
#endif
  auto match = [&](I64 v) { return EvalCompareOp(p.op, v, p.lit); };
  const U8 clamp = match(0) ? 1 : 0;
  if (s == S::kOpDict) {
    ParsedDictHeader d;
    if (!ParseDictHeader(r, e, rc, 8, &d)) {
      return false;
    }
    U64 lo = 0;
    U64 span = 0;
    bool cp = false;
    OpDictWindowForValue(r, rc, d.ncodes, static_cast<CmpOp>(p.op), p.lit, &lo,
                         &span, &cp);
    auto ok = [&](U64 c) { return c < d.ncodes ? (c - lo < span) : cp; };
    if (!TryEmitDictExpanded(d, rc, out, ok)) {
      ScanDictCodes(d, rc, [&](U32 i, U64 c) {
        if (ok(c)) {
          SetLsbBit(out, i);
        }
      });
    }
    return true;
  }
  if (ApplySimpleMask(r, e, s, f.params[oi], rc, out, match, clamp)) {
    return true;
  }
  ParsedAlpHeader alp;
  U32 iprm = 0;
  if (s != S::kAlp || !ParseAlp(r, RegLen(r, e), rc, &alp, &iprm)) {
    return false;
  }
  const double f10 = AlpFactorOf(alp.exp);
  if (!ApplySimpleMask(
          alp.inner, e, alp.backend, iprm, rc, out,
          [&](I64 m) { return match(AlpDecodeMantissa(m, f10)); }, clamp)) {
    return false;
  }
  ForEachAlpExc(alp, rc, [&](U32 pos, I64 val) {
    if (match(val)) {
      SetLsbBit(out, pos);
    } else {
      out[pos >> 6] &= ~(1ULL << (pos & 63U));
    }
  });
  return true;
}
template <class DecodeFn>
bool EvalPredMask(const PaxChunk& c, const Predicate& p, U32 g, U16 rc, U64* pm,
                  size_t nw, DecodeFn&& decode) {
  if (TryFastPredicateMask(c, p, g, pm)) {
    return true;
  }
  std::fill_n(pm, nw, 0);
  const I64* vals = decode();
  if (vals == nullptr) {
    return false;
  }
  FillMaskFromSrc<false>(vals, rc, p.op, p.lit, pm);
  return true;
}
// Returns 1 = handled compressed, 0 = fall back to decode, -1 = overflow abort.
int TryReduceCompressedRg(const PaxChunk& chunk, const Footer& f, U32 g, U16 rc,
                          const ReducePlan& plan, const PaxSelectionVector& sel,
                          ReduceResult* res, bool* seen) {
  const bool is_sum = plan.op == AggOp::kSum;
  if (!is_sum && plan.op != AggOp::kMin && plan.op != AggOp::kMax) {
    return 0;
  }
  const size_t oi = CellIdx(f, g, plan.col);
  const auto ts = static_cast<S>(f.encodings[oi]);
  const char* te = nullptr;
  const char* tr = CellSpan(chunk, g, plan.col, &te);
  if ((ts != S::kConst && ts != S::kRle && !IsDict(ts)) ||
      !HasBytes(tr, te, 8)) {
    return 0;
  }
  const U8* tn = RgColNullBits(f, g, plan.col);
  auto add_sum = [&](I64 v, U64 w) {
    return TryAccumulateScaledSum(plan.coeff, v * as<I128>(w), &res->sum);
  };
  if (ts == S::kConst) {
    const I64 v = as<I64>(ReadBE64(tr));
    const U64 nn = SelNonNullCount(sel, tn, 0, rc);
    if (is_sum) {
      return add_sum(v, nn) ? 1 : -1;
    }
    if (nn > 0) {
      UpdateMinMax(plan.op, v, res, seen);
    }
    return 1;
  }
  if (ts == S::kRle) {
    U32 pos = 0;
    bool ovf = false;
    if (WalkRleRuns(
            tr, te, f.params[oi], rc,
            [&](I64 v, U32 p0, U32 p1) {
              const U64 w = is_sum ? SelNonNullCount(sel, tn, p0, p1)
                                   : SelPopcountRange(sel, p0, p1);
              if (w == 0) {
                return;
              }
              if (is_sum) {
                ovf = ovf || !add_sum(v, w);
              } else if (v != 0 || SelNonNullCount(sel, tn, p0, p1) > 0) {
                UpdateMinMax(plan.op, v, res, seen);
              }
            },
            &pos)) {
      if (ovf) {
        return -1;
      }
      if (!is_sum && pos < rc && SelNonNullCount(sel, tn, pos, rc) > 0) {
        UpdateMinMax(plan.op, 0, res, seen);
      }
    }
    return 1;
  }
  ParsedDictHeader d;
  if (!ParseDictHeader(tr, te, rc, 8, &d)) {
    return 0;
  }
  SmallBuf<U64, 257> fb(as<size_t>(d.ncodes) + 1);
  U64* freq = fb.data();
  bool zero_nn = false;
  const U32 cw = as<U32>(d.cw);
  if (is_sum && DictPassByteExpandable(cw)) {
    const auto* codes = reinterpret_cast<const U8*>(d.codes);
    DispatchVal<8U, 4U, 2U>(8U / cw, [&](auto tag) {
      DictSelectedCodeHistogramRun<decltype(tag)::value>(codes, rc, d.ncodes,
                                                         sel.bits.data(), freq);
    });
  } else {
    DictSelectedCodeFold(tr, rc, cw, d.ncodes, sel.bits.data(),
                         [&](U32 row, U32 code) {
                           ++freq[code];
                           if (!is_sum && !zero_nn && d.ValueAt(code) == 0 &&
                               (tn == nullptr || !TestMsbBit(tn, row))) {
                             zero_nn = true;
                           }
                         });
  }
  for (U16 k = 0; k < d.ncodes; ++k) {
    if (freq[k] == 0) {
      continue;
    }
    const I64 v = d.ValueAt(k);
    if (is_sum) {
      if (!add_sum(v, freq[k])) {
        return -1;
      }
    } else if (v != 0) {
      UpdateMinMax(plan.op, v, res, seen);
    }
  }
  if (!is_sum && zero_nn) {
    UpdateMinMax(plan.op, 0, res, seen);
  }
  return 1;
}
template <class CellT>
const CellT* FindGroupColCell(const std::vector<CellT>& vec, bool present,
                              U32 g, slot_t c) {
  if (!present) {
    return nullptr;
  }
  for (const CellT& cell : vec) {
    if (cell.group == g && cell.column == c) {
      return &cell;
    }
    if (cell.group > g) {
      break;
    }
  }
  return nullptr;
}
inline bool ValidPredCols(const Footer& f, std::span<const Predicate> preds,
                          const Schema* sc) {
  return std::ranges::all_of(
      preds, [&](const Predicate& p) { return ValidCol(f, p.col, sc); });
}
bool ValidStrictRle(const char* r, const char* e, U32 runs, U16 rc) {
  if (!HasBytes(r, e, 4 + (as<size_t>(runs) * 12))) {
    return false;
  }
  const char* q = r + 4;
  U32 acc = 0;
  for (U32 i = 0; i < runs && acc < rc; ++i, q += 12) {
    const U32 len = ReadBE32(q + 8);
    if (len == 0 || acc + len < acc) {
      return false;
    }
    acc += len;
  }
  return acc >= rc;
}
}  // namespace

ReduceResult ReduceColumn(const PaxChunk& chunk, const ReducePlan& plan,
                          bool parallel, int nthreads, uint32_t scan_sweeps,
                          const Schema* sc) {
  (void)parallel;
  (void)nthreads;
  const Footer& f = chunk.GetFooter();
  const bool bad_col = plan.op == AggOp::kCount
                           ? (plan.col >= f.column_count ||
                              (sc != nullptr && plan.col >= sc->ColumnCount()))
                           : !ValidCol(f, plan.col, sc);
  if (!FooterArraysValid(f) || bad_col || !ValidPredCols(f, plan.preds, sc)) {
    return {};
  }
  if (plan.preds.empty()) {
    if (plan.op == AggOp::kCount) {
      return {.count = CountColNonNull(chunk, f, plan.col), .valid = true};
    }
    if (I64 s = 0; plan.op == AggOp::kSum && plan.coeff == 1) {
      if (U64 c = 0; FastColumnSum(chunk, plan.col, &s, &c)) {
        return {.sum = s, .count = c, .valid = true};
      }
    }
    if (plan.op == AggOp::kApproxDistinct && f.hll_present) {
      return {.approx_distinct = ApproxCountDistinct(chunk, plan.col),
              .valid = true};
    }
    if (I64 mn = 0, mx = 0;
        (plan.op == AggOp::kMin || plan.op == AggOp::kMax) &&
        chunk.ColumnMinMax(plan.col, &mn, &mx) == Status::kSuccess) {
      const U64 nn = CountColNonNull(chunk, f, plan.col);
      return {.min_val = mn, .max_val = mx, .count = nn, .valid = nn > 0};
    }
  }
  ReduceResult res;
  const U32 sweeps = std::max<U32>(scan_sweeps, 1);
  bool seen = false;
  std::unordered_set<I64> distinct;
#if PAX_SIMD
  const bool sel_all = std::ranges::all_of(plan.preds, [](const Predicate& p) {
    return (p.op == ScanOp::kGe && p.lit == INT64_MIN) ||
           (p.op == ScanOp::kLe && p.lit == INT64_MAX);
  });
#endif
  for (U32 sw = 0; sw < sweeps; ++sw) {
    for (U32 g = 0; g < f.row_group_count; ++g) {
      const U16 rc = f.row_counts[g];
#if PAX_SIMD
      if (sel_all && plan.op == AggOp::kSum && rc <= kRg &&
          RgColNullBits(f, g, plan.col) == nullptr &&
          std::ranges::all_of(plan.preds, [&](const Predicate& p) {
            return RgColNullBits(f, g, p.col) == nullptr;
          })) {
        if (const char* region = PlainRegionPtr(chunk, f, g, plan.col, rc)) {
          I128 sum = 0;
          PlainSum128Simd(region, rc, &sum);
          res.count += rc;
          if (!TryAccumulateScaledSum(plan.coeff, sum, &res.sum)) {
            return {};
          }
          continue;
        }
      }
#endif
      I64RgBuf buf(0);
      I64* vals = nullptr;
      auto decode = [&]() -> const I64* {
        if (vals == nullptr) {
          buf = I64RgBuf(rc);
          if (!TryDecodeRg(chunk, plan.col, g, buf.data())) {
            return nullptr;
          }
          vals = buf.data();
        }
        return vals;
      };
      PaxSelectionVector sel;
      if (plan.preds.size() == 1 && plan.preds[0].col == plan.col &&
          rc <= kRg) {
        sel.bits.assign(MaskWords(rc), 0);
        if (!EvalPredMask(chunk, plan.preds[0], g, rc, sel.bits.data(),
                          sel.bits.size(), decode)) {
          return {};
        }
        MaskTail(sel.bits.data(), rc);
      } else {
        sel = BuildSelectionVector(chunk, plan.preds, g, false);
      }
      if (!sel.bits.empty()) {
        AndNotNulls(rc, chunk.CellNullBits(g, plan.col), sel.bits.data());
        sel.count = PopcountWords(sel.bits.data(), sel.bits.size());
      }
      res.count += sel.count;
      if (plan.op == AggOp::kCount || sel.count == 0) {
        continue;
      }
      if (const int cs =
              TryReduceCompressedRg(chunk, f, g, rc, plan, sel, &res, &seen);
          cs != 0) {
        if (cs < 0) {
          return {};
        }
        continue;
      }
      if (decode() == nullptr) {
        return {};
      }
      I128 rg_sum = 0;
      const bool ok = ForEachSetBit(sel.bits, rc, [&](U16 i) {
        if (plan.op == AggOp::kSum) {
          return CheckedAddI128(rg_sum, vals[i], &rg_sum);
        }
        if (plan.op == AggOp::kMin || plan.op == AggOp::kMax) {
          UpdateMinMax(plan.op, vals[i], &res, &seen);
        } else if (plan.op == AggOp::kApproxDistinct) {
          distinct.insert(vals[i]);
        }
        return true;
      });
      if (!ok || (plan.op == AggOp::kSum &&
                  !TryAccumulateScaledSum(plan.coeff, rg_sum, &res.sum))) {
        return {};
      }
    }
  }
  res.approx_distinct = plan.op == AggOp::kApproxDistinct ? distinct.size() : 0;
  res.valid = (plan.op != AggOp::kMin && plan.op != AggOp::kMax) || seen;
  return res;
}

bool FastColumnSum(const PaxChunk& chunk, slot_t col, int64_t* sum_out,
                   uint64_t* count_out) {
  const Footer& f = chunk.GetFooter();
  if (!f.rg_sums_present || col >= f.column_count ||
      col >= f.col_sum_valid.size() || f.col_sum_valid[col] == 0U ||
      f.row_counts.size() < f.row_group_count ||
      f.rg_sums.size() < as<size_t>(f.row_group_count) * f.column_count) {
    return false;
  }
  I128 s = 0;
  U64 c = 0;
  for (U32 g = 0; g < f.row_group_count; ++g) {
    s += f.rg_sums[CellIdx(f, g, col)];
    const U32 rc = f.row_counts[g];
    if (!chunk.CellHasNull(g, col)) {
      c += rc;
      continue;
    }
    bool trunc = false;
    const U8* nb = chunk.CellNullBits(g, col, &trunc);
    if (trunc || nb == nullptr) {
      return false;
    }
    c += rc - CountMsbBits(nb, 0, rc);
  }
  if (!FitsInI64(s)) {
    return false;
  }
  *sum_out = as<I64>(s);
  *count_out = c;
  return true;
}

StatusOr<ScanResult> VectorizedScanColumn(const PaxChunk& chunk, slot_t col,
                                          ScanOp op, int64_t lit, bool parallel,
                                          int nthreads, uint32_t scan_sweeps,
                                          const Schema* sc) {
  scan_sweeps = std::max<U32>(scan_sweeps, 1);
  const Footer& f = chunk.GetFooter();
  if (!FooterArraysValid(f) || !ValidCol(f, col, sc) || EmptyI64Pred(op, lit)) {
    return ScanResult{};
  }
  auto scan_rg = [&](U32 g, ScanResult& r) {
    const U16 rc = f.row_counts[g];
    const size_t zi = CellIdx(f, g, col);
    const int z = ZoneStatus(f, g, col, op, lit);
    if (z == 0) {
      return;
    }
    if (z == 2 && f.rg_sums_present && col < f.col_sum_valid.size() &&
        f.col_sum_valid[col] != 0U && f.rg_sums.size() > zi) {
      AccScan(&r, rc, f.rg_sums[zi]);
      return;
    }
    if (op == ScanOp::kEq) {
      if (MatchInverted(f, g, col, {&lit, 1}, &r)) {
        return;
      }
      if (const XorCell* xc = FindXorCell(f, g, col);
          xc != nullptr && !XorCellMayContain(*xc, lit)) {
        return;
      }
    }
    U64 cnt = 0;
    if (static_cast<S>(f.encodings[zi]) == S::kOpDict && rc > 0) {
      const char* e = nullptr;
      const char* reg = CellSpan(chunk, g, col, &e);
      if (I64 sm = 0;
          HasBytes(reg, e, 1) &&
          OpDictRegionCountSum(reg, rc, f.params[zi], e, static_cast<CmpOp>(op),
                               lit, &cnt, &sm)) {
        AccScan(&r, cnt, sm);
        return;
      }
    }
    U64 sm = 0;
#if PAX_SIMD
    if (const char* reg = PlainRegionPtr(chunk, f, g, col, rc)) {
      ScanCountSumSrc<true>(reg, rc, op, lit, &cnt, &sm);
      AccScan(&r, cnt, as<I64>(sm));
      return;
    }
#endif
    I64RgBuf buf(rc);
    chunk.DecodeInt64ColumnRg(col, g, buf.data());
    ScanCountSumSrc<false>(buf.data(), rc, op, lit, &cnt, &sm);
    AccScan(&r, cnt, as<I64>(sm));
  };
  return RunParallelScan(parallel, nthreads, f.row_group_count, scan_sweeps,
                         scan_rg);
}

StatusOr<ScanResult> VectorizedScanColumnInList(const PaxChunk& chunk,
                                                slot_t col,
                                                std::span<const int64_t> lits,
                                                bool parallel, int nthreads,
                                                const Schema* sc) {
  const Footer& f = chunk.GetFooter();
  if (!FooterArraysValid(f) || !ValidCol(f, col, sc) || lits.empty()) {
    return ScanResult{};
  }
  std::vector<I64> slits(lits.begin(), lits.end());
  UniqueSorted(&slits);
  auto member = [&](I64 v) { return std::ranges::binary_search(slits, v); };
  const bool zero_mem = member(0);
  auto scan_rg = [&](U32 g, ScanResult& r) {
    const U16 rc = f.row_counts[g];
    if (rc == 0) {
      return;
    }
    const size_t zi = CellIdx(f, g, col);
    if (HasZM(f, zi)) {
      const auto it = std::ranges::lower_bound(slits, f.all_zone_mins[zi]);
      if ((it == slits.end() || *it > f.all_zone_maxs[zi]) &&
          !(RgColHasNull(f, g, col) && zero_mem)) {
        return;
      }
    }
    if (MatchInverted(f, g, col, slits, &r)) {
      return;
    }
    const auto s = static_cast<S>(f.encodings[zi]);
    const char* e = nullptr;
    const char* reg = CellSpan(chunk, g, col, &e);
    if (ParsedDictHeader d; IsDict(s) && ParseDictHeader(reg, e, rc, 8, &d) &&
                            d.ncodes <= 1024 && d.ncodes == f.params[zi]) {
      U64 cnt = 0;
      U64 sm = 0;
      ScanDictWithPass(d, rc, zero_mem ? 1 : 0, member, [&](U32, U64 c) {
        ++cnt;
        sm += as<U64>(d.ValueAt(c));
      });
      AccScan(&r, cnt, as<I64>(sm));
      return;
    }
    const U8* nulls = RgColNullBits(f, g, col);
    auto emit_run = [&](I64 v, U32 p0, U32 p1) {
      const U64 nnull = CountMsbBits(nulls, p0, p1);
      const U64 nn = (p1 - p0) - nnull;
      if (member(v)) {
        AccScan(&r, nn, as<I64>(as<U64>(v) * nn));
      }
      if (zero_mem) {
        r.hit_count += nnull;
      }
    };
    if (I64 cv = 0; s == S::kConst && ReadConstI64(reg, e, &cv)) {
      emit_run(cv, 0, rc);
      return;
    }
    if (U32 acc = 0; s == S::kRle && HasBytes(reg, e, 4) &&
                     ReadBE32(reg) == f.params[zi] &&
                     WalkRleRuns(reg, e, f.params[zi], rc, emit_run, &acc)) {
      if (acc < rc && zero_mem) {
        r.hit_count += rc - acc;
      }
      return;
    }
    I64RgBuf buf(rc);
    chunk.DecodeInt64ColumnRg(col, g, buf.data());
    U64 cnt = 0;
    U64 sm = 0;
    for (U32 i = 0; i < rc; ++i) {
      if (member(buf.data()[i])) {
        ++cnt;
        sm += as<U64>(buf.data()[i]);
      }
    }
    AccScan(&r, cnt, as<I64>(sm));
  };
  return RunParallelScan(parallel, nthreads, f.row_group_count, 1, scan_rg);
}

Status PaxChunk::ColumnMinMax(slot_t col_idx, int64_t* min_out,
                              int64_t* max_out) const {
  if (!footer_.all_zm_present || col_idx >= footer_.column_count ||
      footer_.row_counts.size() < footer_.row_group_count) {
    return Status::kNotExists;
  }
  I64 mn = INT64_MAX;
  I64 mx = INT64_MIN;
  for (U32 g = 0; g < footer_.row_group_count; ++g) {
    if (footer_.row_counts[g] == 0) {
      continue;
    }
    const size_t zi = CellIdx(footer_, g, col_idx);
    if (!HasZM(footer_, zi)) {
      return Status::kNotExists;
    }
    mn = std::min(footer_.all_zone_mins[zi], mn);
    mx = std::max(footer_.all_zone_maxs[zi], mx);
  }
  if (mn > mx) {
    return Status::kNotExists;
  }
  *min_out = mn;
  *max_out = mx;
  return Status::kSuccess;
}

PaxSelectionVector BuildSelectionVector(const PaxChunk& chunk,
                                        const std::vector<Predicate>& preds,
                                        uint32_t g, bool all_inside) {
  const Footer& f = chunk.GetFooter();
  if (g >= f.row_group_count || g >= f.row_counts.size() ||
      CellIdx(f, g + 1, 0) > f.column_offsets.size() ||
      f.encodings.size() < f.column_offsets.size() ||
      f.params.size() < f.column_offsets.size()) {
    return {};
  }
  const U16 rc = f.row_counts[g];
  const size_t nw = MaskWords(rc);
  PaxSelectionVector sv{.bits = std::vector<U64>(nw, ~0ULL), .count = rc};
  U64* ap = sv.bits.data();
  MaskTail(ap, rc);
  if (preds.empty() || all_inside) {
    return sv;
  }
  std::vector<slot_t> pcols;
  pcols.reserve(preds.size());
  for (const auto& p : preds) {
    pcols.push_back(p.col);
  }
  UniqueSorted(&pcols);
  for (slot_t col : pcols) {
    if (col >= f.column_count) {
      return {.bits = std::vector<U64>(nw, 0), .count = 0};
    }
    I64RgBuf buf(0);
    I64* dec = nullptr;
    auto decode = [&]() -> const I64* {
      if (dec == nullptr) {
        buf = I64RgBuf(rc);
        if (rc > 0 && !TryDecodeRg(chunk, col, g, buf.data())) {
          return nullptr;
        }
        dec = buf.data();
      }
      return dec;
    };
    for (const auto& p : preds) {
      if (p.col != col) {
        continue;
      }
      SmallBuf<U64, 16> pm(nw);
      if (!EvalPredMask(chunk, p, g, rc, pm.data(), nw, decode)) {
        return {};
      }
      for (size_t w = 0; w < nw; ++w) {
        ap[w] &= pm.data()[w];
      }
    }
    AndNotNulls(rc, chunk.CellNullBits(g, col), ap);
  }
  sv.count = PopcountWords(ap, nw);
  return sv;
}

StatusOr<AggResult> PaxChunk::ScanAggregate(const PaxChunk& chunk,
                                            const AggPlan& plan, bool parallel,
                                            int nthreads, uint32_t scan_sweeps,
                                            const Schema* sc) {
  scan_sweeps = std::max<U32>(scan_sweeps, 1);
  const Footer& f = chunk.GetFooter();
  if (!FooterArraysValid(f) || !ValidPredCols(f, plan.preds, sc) ||
      std::ranges::any_of(plan.terms, [&](const AggTerm& t) {
        return std::ranges::any_of(
            t.cols, [&](slot_t c) { return !ValidCol(f, c, sc); });
      })) {
    return AggResult{};
  }
  if (plan.preds.empty()) {
    if (plan.count_only || plan.terms.empty()) {
      return AggResult{.sum = 0, .count = chunk.TotalRowCount()};
    }
    if (I64 s = 0; plan.terms.size() == 1 && plan.terms[0].coeff == 1 &&
                   plan.terms[0].cols.size() == 1 && plan.out_scale == 0) {
      if (U64 c = 0; FastColumnSum(chunk, plan.terms[0].cols[0], &s, &c)) {
        return AggResult{.sum = s, .count = c};
      }
    }
  }
  std::vector<slot_t> cols;
  for (const auto& t : plan.terms) {
    cols.insert(cols.end(), t.cols.begin(), t.cols.end());
  }
  UniqueSorted(&cols);
  using Bufs = std::vector<std::vector<I64>>;
  auto ovf = [] {
    return SumOverflow("integer overflow in PAX scan aggregate");
  };
  auto agg_rg = [&](U32 g, AggResult& r, Bufs& bufs) -> Status {
    const U16 rc = f.row_counts[g];
    bool all_in = !plan.preds.empty() && f.all_zm_present;
    if (all_in) {
      for (const auto& p : plan.preds) {
        if (EmptyI64Pred(p.op, p.lit)) {
          return Status::kSuccess;
        }
        const int z = ZoneStatus(f, g, p.col, p.op, p.lit);
        if (z == 0) {
          return Status::kSuccess;
        }
        all_in = all_in && (z == 2);
      }
    }
    const PaxSelectionVector sel =
        BuildSelectionVector(chunk, plan.preds, g, all_in);
    if (plan.count_only || plan.terms.empty()) {
      r.count += sel.count;
      return Status::kSuccess;
    }
    if (sel.count == 0) {
      return Status::kSuccess;
    }
    std::vector<const U8*> tnulls;
    tnulls.reserve(cols.size());
    for (size_t i = 0; i < cols.size(); ++i) {
      if (bufs[i].size() < rc) {
        bufs[i].resize(rc);
      }
      chunk.DecodeInt64ColumnRg(cols[i], g, bufs[i].data());
      if (const U8* nb = RgColNullBits(f, g, cols[i])) {
        tnulls.push_back(nb);
      }
    }
    auto tcol = [&](slot_t c) -> const std::vector<I64>& {
      return bufs[as<size_t>(std::ranges::lower_bound(cols, c) - cols.begin())];
    };
    const bool ok = ForEachSetBit(sel.bits, rc, [&](U16 i) {
      if (std::ranges::any_of(
              tnulls, [&](const U8* nb) { return TestMsbBit(nb, i); })) {
        return true;
      }
      I128 acc = 0;
      for (const auto& t : plan.terms) {
        I128 term = t.coeff;
        for (slot_t c : t.cols) {
          if (!CheckedMulI128(term, tcol(c)[i], &term)) {
            return false;
          }
        }
        if (!CheckedAddI128(acc, term, &acc)) {
          return false;
        }
      }
      if (!CheckedAddI128(r.sum, acc, &r.sum)) {
        return false;
      }
      ++r.count;
      return true;
    });
    return ok ? Status::kSuccess : ovf();
  };
  return RunParallelRg<AggResult>(
      parallel, nthreads, f.row_group_count, scan_sweeps,
      [&] { return Bufs(cols.size()); }, agg_rg,
      [&](AggResult& dst, const AggResult& r) -> Status {
        if (!CheckedAddI128(dst.sum, r.sum, &dst.sum)) {
          return ovf();
        }
        dst.count += r.count;
        return Status::kSuccess;
      });
}

StatusOr<std::vector<GroupByEntry>> GroupBySumColumn(const PaxChunk& chunk,
                                                     slot_t group_col,
                                                     slot_t sum_col,
                                                     const Schema* sc) {
  using GB = std::vector<GroupByEntry>;
  GB out;
  const Footer& f = chunk.GetFooter();
  if (!FooterArraysValid(f) || !ValidCol(f, group_col, sc) ||
      !ValidCol(f, sum_col, sc)) {
    return out;
  }
  std::unordered_map<I64, size_t> index;
  std::vector<I128> sums;
  auto ensure_group = [&](I64 key) -> size_t {
    const auto [it, ins] = index.emplace(key, out.size());
    if (ins) {
      out.push_back(GroupByEntry{.key = key, .sum = 0, .count = 0});
      sums.push_back(0);
    }
    return it->second;
  };
  auto emit = [&](I64 key, I128 sum, U64 cnt) {
    if (cnt != 0) {
      const size_t pos = ensure_group(key);
      sums[pos] += sum;
      out[pos].count += cnt;
    }
  };
  std::vector<I64> sbuf;
  std::vector<I64> gv;
  std::vector<U32> gcodes;
  for (U32 g = 0; g < f.row_group_count; ++g) {
    const U16 rc = f.row_counts[g];
    if (rc == 0) {
      continue;
    }
    const size_t goff = CellIdx(f, g, group_col);
    const size_t soff = CellIdx(f, g, sum_col);
    const auto gs = static_cast<S>(f.encodings[goff]);
    const auto ss = static_cast<S>(f.encodings[soff]);
    const char* gend = nullptr;
    const char* send = nullptr;
    const char* gr = CellSpan(chunk, g, group_col, &gend);
    const char* sr = CellSpan(chunk, g, sum_col, &send);
    if (gr == nullptr || sr == nullptr) {
      continue;
    }
    const U8* snulls = RgColNullBits(f, g, sum_col);
    bool sdec = false;
    I64 csum = 0;
    ParsedDictHeader sdict;
    auto ensure_sbuf = [&]() {
      if (!sdec) {
        if (!DecodeInto(chunk, sum_col, g, rc, &sbuf)) {
          return false;
        }
        sdec = true;
      }
      return true;
    };
    const bool sfast =
        (ss == S::kConst && ReadConstI64(sr, send, &csum)) ||
        (ss == S::kRle && ValidStrictRle(sr, send, f.params[soff], rc)) ||
        (IsDict(ss) && ParseDictHeader(sr, send, rc, 8, &sdict));
    if (!sfast && !ensure_sbuf()) {
      return GB{};
    }
    auto fold_sum = [&](auto&& on_run) {
      if (sfast && ss == S::kConst) {
        on_run(0, rc, csum);
      } else if (sfast && ss == S::kRle) {
        const char* q = sr + 4;
        for (U32 pos = 0, r = 0; r < f.params[soff] && pos < rc; ++r, q += 12) {
          const U32 nxt = std::min<U32>(pos + ReadBE32(q + 8), rc);
          on_run(pos, nxt, as<I64>(ReadBE64(q)));
          pos = nxt;
        }
      } else if (sfast && IsDict(ss)) {
        ScanDictCodes(sdict, rc, [&](U32 i, U64 c) {
          on_run(i, i + 1, sdict.ValueAt(c));
        });
      } else {
        for (U32 i = 0; i < rc; ++i) {
          on_run(i, i + 1, sbuf[i]);
        }
      }
    };
    if (I64 key = 0;
        snulls == nullptr && gs == S::kConst && ReadConstI64(gr, gend, &key)) {
      I128 s = 0;
      if (I64 ds = 0; IsDict(ss) && sfast &&
                      DictColumnSum(sr, rc, f.params[soff], send, &ds)) {
        s = ds;
      } else {
        fold_sum([&](U32 a, U32 b, I64 v) { s += as<I128>(v) * (b - a); });
      }
      emit(key, s, rc);
      continue;
    }
    if (ParsedDictHeader gd; snulls == nullptr && IsDict(gs) &&
                             ParseDictHeader(gr, gend, rc, 8, &gd)) {
      if (std::vector<U64> freq;
          ss == S::kConst && sfast &&
          DictCodeHistogram(gr, rc, f.params[goff], gend, &freq)) {
        for (U32 d = 0; d <= gd.ncodes; ++d) {
          emit(gd.ValueAt(d), as<I128>(csum) * freq[d], freq[d]);
        }
        continue;
      }
      gcodes.resize(rc);
      ScanDictCodes(gd, rc, [&](U32 i, U64 c) {
        gcodes[i] = as<U32>(c < gd.ncodes ? c : gd.ncodes);
      });
      const size_t ns = as<size_t>(gd.ncodes) + 1;
      std::vector<I128> acc(ns, 0);
      std::vector<U64> cnt(ns, 0);
      fold_sum([&](U32 a, U32 b, I64 v) {
        for (U32 i = a; i < b; ++i) {
          acc[gcodes[i]] += v;
          ++cnt[gcodes[i]];
        }
      });
      for (U32 d = 0; d <= gd.ncodes; ++d) {
        emit(gd.ValueAt(d), acc[d], cnt[d]);
      }
      continue;
    }
    if (snulls == nullptr && gs == S::kRle &&
        HasBytes(gr, gend, 4 + (as<size_t>(f.params[goff]) * 12))) {
      if (!ensure_sbuf()) {
        return GB{};
      }
      U32 pos = 0;
      WalkRleRuns(
          gr, gend, f.params[goff], rc,
          [&](I64 key, U32 p0, U32 p1) {
            I128 s = 0;
            for (U32 i = p0; i < p1; ++i) {
              s += sbuf[i];
            }
            emit(key, s, p1 - p0);
          },
          &pos);
      for (; pos < rc; ++pos) {
        emit(0, sbuf[pos], 1);
      }
      continue;
    }
    if (!DecodeInto(chunk, group_col, g, rc, &gv) || !ensure_sbuf()) {
      return GB{};
    }
    for (U32 i = 0; i < rc; ++i) {
      if (snulls != nullptr && TestMsbBit(snulls, i)) {
        ensure_group(gv[i]);
      } else {
        emit(gv[i], sbuf[i], 1);
      }
    }
  }
  for (size_t k = 0; k < out.size(); ++k) {
    if (!FitsInI64(sums[k])) {
      return SumOverflow();
    }
    out[k].sum = as<I64>(sums[k]);
  }
  return out;
}

StatusOr<std::vector<GroupByEntryN>> GroupBySumColumns(
    const PaxChunk& chunk, const std::vector<slot_t>& group_cols,
    slot_t sum_col, const Schema* sc) try {
  std::vector<GroupByEntryN> out;
  const Footer& f = chunk.GetFooter();
  if (group_cols.empty() || !FooterArraysValid(f) ||
      !ValidCol(f, sum_col, sc) ||
      std::ranges::any_of(group_cols,
                          [&](slot_t c) { return !ValidCol(f, c, sc); })) {
    return Status::kInvalidArgument;
  }
  std::unordered_map<U64, std::vector<U32>> by_hash;
  by_hash.reserve(1024);
  const size_t nkeys = group_cols.size();
  std::vector<std::vector<I64>> gbuf(nkeys);
  std::vector<I64> sbuf;
  std::vector<I64> key;
  key.reserve(nkeys);
  for (U32 g = 0; g < f.row_group_count; ++g) {
    const U16 rc = f.row_counts[g];
    if (rc == 0) {
      continue;
    }
    for (size_t ki = 0; ki < nkeys; ++ki) {
      if (!DecodeInto(chunk, group_cols[ki], g, rc, &gbuf[ki])) {
        return Status::kCorruption;
      }
    }
    if (!DecodeInto(chunk, sum_col, g, rc, &sbuf)) {
      return Status::kCorruption;
    }
    const U8* snulls = RgColNullBits(f, g, sum_col);
    for (U32 i = 0; i < rc; ++i) {
      key.clear();
      U64 h = 0x9E3779B97F4A7C15ULL;
      for (size_t ki = 0; ki < nkeys; ++ki) {
        key.push_back(gbuf[ki][i]);
        h = HashCombine64(h, Fmix64(as<U64>(gbuf[ki][i])));
      }
      auto& bucket = by_hash[h];
      const auto it = std::ranges::find_if(
          bucket, [&](U32 cand) { return out[cand].key == key; });
      const size_t pos = it != bucket.end() ? *it : out.size();
      if (it == bucket.end()) {
        bucket.push_back(as<U32>(pos));
        out.push_back(GroupByEntryN{.key = key, .sum = 0, .count = 0});
      }
      if (snulls != nullptr && TestMsbBit(snulls, i)) {
        continue;
      }
      if (__builtin_add_overflow(out[pos].sum, sbuf[i], &out[pos].sum)) {
        return SumOverflow();
      }
      out[pos].count += 1;
    }
  }
  return out;
} catch (const std::exception& error) {
  return StatusError(StatusCode::kCorruption, error.what());
}

std::vector<TopKEntry> TopKColumn(const PaxChunk& chunk, slot_t col, size_t k,
                                  bool descending, const Schema* sc,
                                  bool* ok_out) {
  auto set_ok = [ok_out](bool v) {
    if (ok_out != nullptr) {
      *ok_out = v;
    }
  };
  set_ok(true);
  std::vector<TopKEntry> out;
  const Footer& f = chunk.GetFooter();
  if (k == 0) {
    return out;
  }
  if (!FooterArraysValid(f) || !ValidCol(f, col, sc)) {
    set_ok(false);
    return out;
  }
  auto better = [descending](const TopKEntry& a, const TopKEntry& b) {
    return a.value != b.value
               ? (descending ? a.value > b.value : a.value < b.value)
               : a.row < b.row;
  };
  U64 base_row = 0;
  std::vector<I64> buf;
  for (U32 g = 0; g < f.row_group_count; ++g) {
    const U16 rc = f.row_counts[g];
    const size_t zi = CellIdx(f, g, col);
    const bool pruned = out.size() == k && HasZM(f, zi) &&
                        !RgColHasNull(f, g, col) &&
                        (descending ? f.all_zone_maxs[zi] <= out.front().value
                                    : f.all_zone_mins[zi] >= out.front().value);
    if (!pruned) {
      if (!DecodeInto(chunk, col, g, rc, &buf)) {
        set_ok(false);
        return {};
      }
      for (U16 i = 0; i < rc; ++i) {
        const TopKEntry e{.value = buf[i], .row = base_row + i};
        if (out.size() < k) {
          out.push_back(e);
          std::push_heap(out.begin(), out.end(), better);
        } else if (better(e, out.front())) {
          std::pop_heap(out.begin(), out.end(), better);
          out.back() = e;
          std::push_heap(out.begin(), out.end(), better);
        }
      }
    }
    base_row += rc;
  }
  std::sort_heap(out.begin(), out.end(), better);
  return out;
}

uint64_t PgmPredict(const PaxChunk::Footer& f, int64_t key, uint64_t total) {
  if (!f.pgm_present || f.pgm_segments.empty() || total == 0) {
    return total;
  }
  const auto it =
      std::upper_bound(f.pgm_segments.begin(), f.pgm_segments.end(), key,
                       [](I64 k, const PgmSegment& s) { return k < s.key; });
  const PgmSegment& s = *(it == f.pgm_segments.begin() ? it : std::prev(it));
  const U64 dx = key >= s.key ? as<U64>(key) - as<U64>(s.key) : 0ULL;
  const double pred = as<double>(s.pos) + (s.slope * as<double>(dx));
  return !(pred >= 0.0)
             ? 0
             : (pred >= as<double>(total) ? total - 1 : as<U64>(pred));
}
const InvertedCell* FindInvertedCell(const PaxChunk::Footer& f, uint32_t g,
                                     slot_t c) {
  return FindGroupColCell(f.inv_index, f.inv_idx_present, g, c);
}
const InvertedPosting* FindInvertedPosting(const InvertedCell& cell,
                                           int64_t value) {
  const auto it = std::lower_bound(
      cell.postings.begin(), cell.postings.end(), value,
      [](const InvertedPosting& p, I64 v) { return p.value < v; });
  return (it != cell.postings.end() && it->value == value) ? &*it : nullptr;
}
bool InvertedEqCount(const PaxChunk& chunk, slot_t col, int64_t value,
                     uint64_t* count_out) {
  return InvertedInCount(chunk, col, &value, 1, count_out);
}
bool InvertedInCount(const PaxChunk& chunk, slot_t col, const int64_t* values,
                     size_t nvalues, uint64_t* count_out) {
  const Footer& f = chunk.GetFooter();
  if (count_out == nullptr || (values == nullptr && nvalues > 0) ||
      col >= f.column_count || f.row_counts.size() < f.row_group_count) {
    return false;
  }
  ScanResult r;
  for (U32 g = 0; g < f.row_group_count; ++g) {
    if (!MatchInverted(f, g, col, {values, nvalues}, &r)) {
      return false;
    }
  }
  *count_out = r.hit_count;
  return true;
}
const XorCell* FindXorCell(const PaxChunk::Footer& f, uint32_t g, slot_t c) {
  return FindGroupColCell(f.xor_cells, f.xor_present, g, c);
}
bool XorCellMayContain(const XorCell& cell, int64_t value) {
  return cell.table.empty() || XorCellMatches(cell, value);
}
std::vector<uint64_t> XorRgMask(const PaxChunk& chunk, slot_t col,
                                int64_t value) {
  const Footer& f = chunk.GetFooter();
  std::vector<U64> mask(MaskWords(f.row_group_count), 0);
  if (col < f.column_count) {
    for (U32 g = 0; g < f.row_group_count; ++g) {
      const XorCell* cell = FindXorCell(f, g, col);
      if (cell == nullptr || XorCellMayContain(*cell, value)) {
        SetLsbBit(mask.data(), g);
      }
    }
  }
  return mask;
}
bool InvertedAndCount(const PaxChunk& chunk, slot_t col_a, int64_t val_a,
                      slot_t col_b, int64_t val_b, uint64_t* count_out) {
  const Footer& f = chunk.GetFooter();
  if (count_out == nullptr || col_a >= f.column_count ||
      col_b >= f.column_count || f.row_counts.size() < f.row_group_count) {
    return false;
  }
  U64 total = 0;
  for (U32 g = 0; g < f.row_group_count; ++g) {
    const InvertedCell* ca = FindInvertedCell(f, g, col_a);
    const InvertedCell* cb = FindInvertedCell(f, g, col_b);
    if (ca == nullptr || cb == nullptr) {
      return false;
    }
    const InvertedPosting* pa = FindInvertedPosting(*ca, val_a);
    const InvertedPosting* pb = FindInvertedPosting(*cb, val_b);
    if (pa == nullptr || pb == nullptr) {
      continue;
    }
    for (size_t ia = 0, ib = 0; ia < pa->rows.size() && ib < pb->rows.size();) {
      if (pa->rows[ia] == pb->rows[ib]) {
        ++total;
        ++ia;
        ++ib;
      } else {
        ++(pa->rows[ia] < pb->rows[ib] ? ia : ib);
      }
    }
  }
  *count_out = total;
  return true;
}
#undef PAX_SIMD

}  // namespace tinylamb
