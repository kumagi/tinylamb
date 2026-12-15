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

#include <tuple>
#include <unordered_map>

#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"
#include "table/pax_chunk/codec_block_benchmark.hpp"
#include "table/pax_chunk/pax_chunk_internal.hpp"

namespace tinylamb::pax_detail {
using enum Scheme;
using enum ValueType;
namespace {
using u8 = uint8_t;
using u16 = uint16_t;
using u32 = uint32_t;
using u64 = uint64_t;
using i64 = int64_t;
using sz = size_t;
using Sv = std::string_view;
using Str = std::string;
using EC = EncodedCol;
using platform::GetEnv;
using std::fill;
using std::fill_n;
using std::max;
using std::memcpy;
using std::memset;
using std::min;
using std::pair;
using std::tie;
template <class T>
using Vec = std::vector<T>;
template <class T>
using Span = std::span<T>;
template <class T, sz N>
using Arr = std::array<T, N>;
template <class R, class T>
constexpr R As(T x) noexcept {
  return static_cast<R>(x);
}
constexpr sz PackB(sz n, sz w) noexcept { return (n * w + 7) / 8; }
template <class T>
inline void PutBE(char* p, T v) noexcept {
  const T be = sizeof(T) == 4 ? As<T>(htobe32(v)) : As<T>(htobe64(v));
  memcpy(p, &be, sizeof(T));
}
inline EC MakeEC(Scheme s, u32 p = 0, Vec<char> b = {}) {
  return {.buf = std::move(b), .scheme = s, .param = p};
}
inline void AppendLenStr(Vec<char>& b, Sv s) {
  AppendBE32(b, As<u32>(s.size()));
  b.insert(b.end(), s.begin(), s.end());
}
inline void PickSmaller(EC& best, EC cand) {
  if (!cand.buf.empty() && cand.buf.size() < best.buf.size()) {
    best = std::move(cand);
  }
}
template <class R>
bool AllEq(const R& r) {
  return !r.empty() && std::all_of(r.begin() + 1, r.end(),
                                   [&](const auto& x) { return x == r[0]; });
}
inline pair<i64, int> MinMaxBits(const Vec<i64>& v) {
  const auto [lo, hi] = std::minmax_element(v.begin(), v.end());
  return {*lo, max(1, BitsNeeded(As<u64>(*hi) - As<u64>(*lo)))};
}
inline bool DistinctAtMost(const Vec<i64>& v, sz limit) {
  FlatMapI64 seen(min(v.size(), limit + 1));
  for (i64 x : v) {
    (void)seen.UpsertSlot(As<u64>(x));
    if (seen.size() > limit) {
      return false;
    }
  }
  return true;
}
EC EncPlainU64(Span<const u64> vals) {
  EC e = MakeEC(kPlain);
  e.buf.resize(vals.size() * 8);
  char* wp = e.buf.data();
  for (u64 v : vals) {
    PutBE(wp, v);
    wp += 8;
  }
  return e;
}
template <class R>
EC PackDict(Scheme s, const Vec<u64>& codes, const R& dict) {
  EC e = MakeEC(s, As<u32>(dict.size()));
  AppendBE16(e.buf, As<u16>(dict.size()));
  AppendPackBits(e.buf, codes, BitsNeeded(dict.size() - 1));
  for (const auto& x : dict) {
    if constexpr (std::is_integral_v<std::decay_t<decltype(x)>>) {
      AppendI64(e.buf, x);
    } else {
      AppendLenStr(e.buf, x);
    }
  }
  return e;
}
template <class T>
EC EncOpDict(Span<const T> vals, sz max_dict) {
  Vec<T> d(vals.begin(), vals.end());
  if (!std::is_sorted(d.begin(), d.end())) {
    std::sort(d.begin(), d.end());
  }
  d.erase(std::unique(d.begin(), d.end()), d.end());
  if (d.size() > max_dict) {
    return {};
  }
  Vec<u64> codes;
  codes.reserve(vals.size());
  for (const T& v : vals) {
    codes.push_back(
        As<u64>(std::lower_bound(d.begin(), d.end(), v) - d.begin()));
  }
  return PackDict(kOpDict, codes, d);
}
inline sz I64DictB(sz n, sz nd) noexcept {
  return 2 + PackB(n, As<sz>(BitsNeeded(nd - 1))) + (8 * nd);
}
inline bool I64DictFits(const Vec<i64>& v, sz budget, int kd) noexcept {
  return !v.empty() && (kd <= 0 || I64DictB(v.size(), As<sz>(kd)) <= budget);
}
EC EncPlainStr(Span<const Sv> sv, sz total = 0) {
  if (total == 0) {
    for (Sv s : sv) {
      total += 4 + s.size();
    }
  }
  EC e = MakeEC(kPlain);
  e.buf.resize(total);
  char* wp = e.buf.data();
  for (Sv s : sv) {
    const auto len = As<u32>(s.size());
    PutBE(wp, len);
    wp += 4;
    if (len != 0) {
      memcpy(wp, s.data(), len);
      wp += len;
    }
  }
  return e;
}
EC EncConstStr(Span<const Sv> sv) {
  if (!AllEq(sv)) {
    return {};
  }
  EC e = MakeEC(kConst);
  AppendLenStr(e.buf, sv[0]);
  return e;
}
EC EncDictStr(Span<const Sv> sv) {
  if (sv.empty()) {
    return {};
  }
  Vec<Sv> dict;
  dict.reserve(min<sz>(sv.size(), 256));
  std::unordered_map<Sv, u16> code;
  Vec<u64> codes;
  codes.reserve(sv.size());
  for (Sv s : sv) {
    const auto [it, ins] = code.emplace(s, As<u16>(dict.size()));
    if (ins) {
      if (dict.size() >= 256) {
        return {};
      }
      dict.push_back(s);
    }
    codes.push_back(it->second);
  }
  return PackDict(kDict, codes, dict);
}
constexpr sz kMaxFsst = 254;
inline u64 FsstKey(u64 raw, sz l) noexcept {
  return l == 8 ? raw : raw & ((1ULL << (8 * l)) - 1ULL);
}
inline u64 LoadU64(const char* p, sz l) noexcept {
  u64 raw = 0;
  memcpy(&raw, p, l);
  return raw;
}
inline void EmitFsst(Vec<u8>& out, u8 code, u8 lit) {
  out.push_back(code);
  if (code == 0) {
    out.push_back(lit);
  }
}
struct FsstSym {
  u64 key = 0, score = 0;
  u32 len = 0;
  FsstSym(u64 k, u64 s, u32 l) noexcept : key(k), score(s), len(l) {}
};
bool FsstBetter(const FsstSym& a, const FsstSym& b) noexcept {
  return tie(a.score, a.len, a.key) > tie(b.score, b.len, b.key);
}
struct FsstLookup {
  Vec<FsstSym> top;
  Arr<u8, 256> len1{};
  Arr<FlatMapI64, 7> by_len;
  u8 mask = 0;
  [[nodiscard]] bool Has(sz l) const noexcept {
    return (mask & (1U << (l - 2))) != 0;
  }
  void Push(FsstSym c) {
    if (top.size() < kMaxFsst) {
      top.push_back(c);
    } else if (FsstBetter(c, top.front())) {
      std::pop_heap(top.begin(), top.end(), FsstBetter);
      top.back() = c;
    } else {
      return;
    }
    std::push_heap(top.begin(), top.end(), FsstBetter);
  }
  bool Finalize() {
    if (top.empty()) {
      return false;
    }
    std::sort_heap(top.begin(), top.end(), FsstBetter);
    len1.fill(0);
    for (auto& m : by_len) {
      m.ResetFor(256);
    }
    mask = 0;
    for (u32 c = 0; c < top.size(); ++c) {
      const FsstSym& s = top[c];
      const u8 code = As<u8>(c + 1);
      if (s.len == 1) {
        len1[s.key & 0xFFU] = code;
      } else {
        by_len[s.len - 2].InsertNew(s.key, code);
        mask |= As<u8>(1U << (s.len - 2));
      }
    }
    return true;
  }
  u8 Match(const char* p, sz pos, sz n, u64* ko, u8* lo) const {
    const sz ml = mask != 0 ? min<sz>(8, n - pos) : 0;
    const u64 raw = ml >= 2 ? LoadU64(p + pos, ml) : 0;
    for (sz l = ml; l >= 2; --l) {
      const u64 key = FsstKey(raw, l);
      if (const u64* c = Has(l) ? by_len[l - 2].Find(key) : nullptr) {
        *ko = key;
        *lo = As<u8>(l);
        return As<u8>(*c);
      }
    }
    return 0;
  }
};
Vec<Sv> BuildFsstSample(Span<const Sv> sv) {
  constexpr sz kBudget = 16384;
  sz total = 0, bytes = 0;
  for (Sv s : sv) {
    total += s.size();
  }
  Vec<Sv> out;
  out.reserve(total <= kBudget ? sv.size() : min<sz>(sv.size(), 1024));
  auto add = [&](sz stride) {
    for (sz i = 0; i < sv.size() && (total <= kBudget || bytes < kBudget);
         i += stride) {
      if (!sv[i].empty()) {
        out.push_back(sv[i]);
        bytes += sv[i].size();
      }
    }
  };
  add(total <= kBudget ? 1 : max<sz>(1, total / kBudget));
  if (out.empty() && total != 0) {
    add(1);
  }
  return out;
}
bool TrainFsstTable(Span<const Sv> sv, bool opt, FsstLookup* tbl) {
  tbl->top.reserve(kMaxFsst);
  auto finish = [&](const Arr<FlatMapI64, 7>& fbl, auto&& fn) {
    for (u32 l = 2; l <= 8; ++l) {
      fbl[l - 2].ForEach([&](u64 k, u64 f) { fn(k, l, f); });
    }
    return tbl->Finalize();
  };
  if (!opt) {
    Arr<FlatMapI64, 7> fbl;
    for (Sv s : sv) {
      for (sz pos = 0; pos + 2 <= s.size(); ++pos) {
        const sz ml = min<sz>(8, s.size() - pos);
        const u64 raw = LoadU64(s.data() + pos, ml);
        for (sz l = 2; l <= ml; ++l) {
          ++*fbl[l - 2].UpsertSlot(FsstKey(raw, l));
        }
      }
    }
    return finish(fbl,
                  [&](u64 k, u32 l, u64 f) { tbl->Push({k, f * (l - 1), l}); });
  }
  const Vec<Sv> sample = BuildFsstSample(sv);
  if (sample.empty()) {
    return false;
  }
  Vec<pair<u64, u8>> toks;
  toks.reserve(256);
  for (int gen = 0; gen < 3; ++gen) {
    Arr<u64, 256> freq1{};
    Arr<FlatMapI64, 7> fbl;
    for (Sv s : sample) {
      toks.clear();
      for (sz pos = 0; pos < s.size();) {
        u8 ml = 1;
        u64 mk = As<u8>(s[pos]);
        tbl->Match(s.data(), pos, s.size(), &mk, &ml);
        toks.emplace_back(mk, ml);
        pos += ml;
      }
      for (sz i = 0; i < toks.size(); ++i) {
        const auto [tk, tl] = toks[i];
        ++(tl == 1 ? freq1[tk & 0xFFU] : *fbl[tl - 2].UpsertSlot(tk));
        u64 k = tk;
        u32 len = tl;
        for (sz d = 1;
             d <= 2 && i + d < toks.size() && len + toks[i + d].second <= 8;
             ++d) {
          k |= toks[i + d].first << (len * 8U);
          len += toks[i + d].second;
          ++*fbl[len - 2].UpsertSlot(k);
        }
      }
    }
    tbl->top.clear();
    auto consider = [&](u64 k, u32 l, u64 f) {
      const u64 hc = gen == 2 ? l + 1ULL : 0ULL;
      if (f > 0 && f * l > hc) {
        tbl->Push({k, (f * l) - hc, l});
      }
    };
    for (u32 b = 0; b < 256; ++b) {
      consider(b, 1, freq1[b]);
    }
    if (!finish(fbl, consider)) {
      return false;
    }
  }
  return true;
}
struct FsstDp {
  Vec<u32> cost;
  Vec<u8> len, code;
};
void EncodeFsstOptRow(const FsstLookup& tbl, Sv s, FsstDp& dp, Vec<u8>& out) {
  const char* p = s.data();
  const sz n = s.size();
  if (n == 0) {
    return;
  }
  if (dp.cost.size() < n + 1) {
    dp.cost.resize(n + 1);
    dp.len.resize(n);
    dp.code.resize(n);
  }
  dp.cost[n] = 0;
  for (sz pos = n; pos-- > 0;) {
    const u8 c1 = tbl.len1[As<u8>(p[pos])];
    u32 bc = (c1 != 0 ? 1U : 2U) + dp.cost[pos + 1];
    u8 bl = c1 != 0 ? 1U : 0U, bcode = c1;
    const sz ml = tbl.mask != 0 ? min<sz>(8, n - pos) : 0;
    const u64 raw = ml >= 2 ? LoadU64(p + pos, ml) : 0;
    for (sz l = 2; l <= ml; ++l) {
      if (const u64* c =
              tbl.Has(l) ? tbl.by_len[l - 2].Find(FsstKey(raw, l)) : nullptr) {
        if (const u32 cc = 1U + dp.cost[pos + l];
            cc < bc || (cc == bc && l > bl)) {
          tie(bc, bl, bcode) = std::tuple{cc, As<u8>(l), As<u8>(*c)};
        }
      }
    }
    tie(dp.cost[pos], dp.len[pos], dp.code[pos]) = std::tuple{bc, bl, bcode};
  }
  for (sz pos = 0; pos < n;) {
    EmitFsst(out, dp.code[pos], As<u8>(p[pos]));
    pos += dp.len[pos] != 0 ? dp.len[pos] : 1U;
  }
}
EC EncFsstStrSpan(Span<const Sv> sv) {
  EC e = MakeEC(kFsst);
  if (sv.empty()) {
    AppendBE16(e.buf, 0);
    return e;
  }
  const bool opt = GetEnv("TINYLAMB_DISABLE_OPTFSST") == nullptr;
  FsstLookup tbl;
  if (!TrainFsstTable(sv, opt, &tbl)) {
    return {};
  }
  Vec<u8> stream;
  stream.reserve(1024);
  Vec<u32> ends;
  ends.reserve(sv.size());
  thread_local FsstDp dp;
  const ScopeExit dp_guard([&] {
    auto trim = [](auto& v) {
      if (v.capacity() * sizeof(v[0]) > (sz{256} << 10)) {
        std::decay_t<decltype(v)>().swap(v);
      }
    };
    trim(dp.cost);
    trim(dp.len);
    trim(dp.code);
  });
  for (Sv s : sv) {
    if (opt) {
      EncodeFsstOptRow(tbl, s, dp, stream);
    } else {
      for (sz pos = 0; pos < s.size();) {
        u8 ml = 1;
        u64 dummy = 0;
        EmitFsst(stream, tbl.Match(s.data(), pos, s.size(), &dummy, &ml),
                 As<u8>(s[pos]));
        pos += ml;
      }
    }
    ends.push_back(As<u32>(stream.size()));
  }
  if (stream.size() > UINT32_MAX) {
    return {};
  }
  sz sb = 0;
  for (const auto& sym : tbl.top) {
    sb += 1 + sym.len;
  }
  e.param = As<u32>(tbl.top.size());
  e.buf.reserve(6 + sb + (sv.size() * 4) + stream.size());
  AppendBE16(e.buf, As<u16>(e.param));
  AppendBE32(e.buf, As<u32>(stream.size()));
  for (const auto& sym : tbl.top) {
    e.buf.push_back(As<char>(sym.len));
    const auto* sp = reinterpret_cast<const char*>(&sym.key);
    e.buf.insert(e.buf.end(), sp, sp + sym.len);
  }
  u32 cur = 0;
  for (u32 end : ends) {
    AppendBE32(e.buf, std::exchange(cur, end));
  }
  const auto* sp = reinterpret_cast<const char*>(stream.data());
  e.buf.insert(e.buf.end(), sp, sp + stream.size());
  return e;
}
void BuildPostingsCsr(RgColumnProfile& P, u32 n) {
  auto& csr = P.postings;
  csr.rows.resize(n);
  csr.key_count = P.xorset.size();
  constexpr sz kMask = (4 * kMaxIdxDistinct) - 1;
  Arr<pair<u64, u32>, 4 * kMaxIdxDistinct> tab{};
  auto probe = [&](u64 key) {
    sz j = XorMix64(key) & kMask;
    while (tab[j].second != 0 && tab[j].first != key) {
      j = (j + 1) & kMask;
    }
    return j;
  };
  u32 slot = 0, acc = 0;
  P.xorset.ForEach([&](u64 key, u64 cnt) {
    tab[probe(key)] = {key, slot + 1};
    csr.keys[slot] = As<i64>(key);
    csr.offsets[slot++] = acc;
    acc += As<u32>(cnt);
  });
  csr.offsets[slot] = acc;
  Arr<u32, kMaxIdxDistinct> cnt{};
  for (u32 i = 0; i < n; ++i) {
    const u32 s = tab[probe(P.ubits[i])].second - 1;
    csr.rows[csr.offsets[s] + cnt[s]++] = As<u16>(i);
  }
}
bool ParseForcedSchemeName(const char* fv, Scheme* out) {
  if (fv == nullptr) {
    return false;
  }
  static constexpr Arr<pair<Sv, Scheme>, 13> kMap = {{{"CONST", kConst},
                                                      {"RLE", kRle},
                                                      {"FORBP", kForBp},
                                                      {"FOR_BP", kForBp},
                                                      {"FORBA", kForBp},
                                                      {"DICT", kDict},
                                                      {"OPDICT", kOpDict},
                                                      {"DELTAFP", kDeltaFp},
                                                      {"PLAIN", kPlain},
                                                      {"BITWEAVE", kBitWeave},
                                                      {"FSST", kFsst},
                                                      {"ALP", kAlp},
                                                      {"CHIMP128", kChimp128}}};
  const auto* const it =
      std::ranges::find_if(kMap, [&](const auto& p) { return p.first == fv; });
  if (it == kMap.end()) {
    return false;
  }
  *out = it->second;
  return true;
}
void WarnInvalidForcedScheme(std::atomic<bool>& warned, const char* fv) {
  if (bool exp = false; warned.compare_exchange_strong(exp, true)) {
    LOG(WARN) << "TINYLAMB_FORCE_SCHEME=" << fv
              << " not applicable to this column; keeping the adaptive choice";
  }
}
Vec<Sv> CollectStringViews(Span<const Row> rows, slot_t col_idx) {
  Vec<Sv> sv;
  sv.reserve(rows.size());
  for (const auto& rw : rows) {
    sv.push_back(rw[col_idx].type == kVarChar ? rw[col_idx].AsStringView()
                                              : Sv{});
  }
  return sv;
}
EC EncodeVarcharByScheme(Scheme s, Span<const Sv> sv, sz hint = 0) {
  return s == kPlain    ? EncPlainStr(sv, hint)
         : s == kConst  ? EncConstStr(sv)
         : s == kDict   ? EncDictStr(sv)
         : s == kOpDict ? (sv.empty() ? EC{} : EncOpDict<Sv>(sv, 256))
         : s == kFsst   ? EncFsstStrSpan(sv)
                        : EC{};
}
EC EncodeVarcharAdaptive(Span<const Sv> sv, const AdaptiveEnv& env) {
  EC best = EncPlainStr(sv);
  if (env.force_plain) {
    return best;
  }
  if (const char* fv = env.forced_scheme) {
    if (Scheme w = kPlain; ParseForcedSchemeName(fv, &w)) {
      if (EC c = EncodeVarcharByScheme(w, sv); !c.buf.empty()) {
        return c;
      }
    } else {
      static std::atomic<bool> vwarned{false};
      WarnInvalidForcedScheme(vwarned, fv);
    }
  }
  if (EC c = EncConstStr(sv); !c.buf.empty()) {
    PickSmaller(best, std::move(c));
    return best;
  }
  PickSmaller(best,
              !env.no_new_schemes ? EncodeVarcharByScheme(kOpDict, sv) : EC{});
  PickSmaller(best, EncDictStr(sv));
  PickSmaller(best, !env.no_new_schemes ? EncFsstStrSpan(sv) : EC{});
  return best;
}
double HintMult(AccessHint h, Scheme s) noexcept {
  using enum AccessHint;
  return h == kFilter ? (s == kOpDict ? 0.60 : (s == kChimp128 ? 0.35 : 1.0))
         : h == kAggregate
             ? ((s == kForBp || s == kBitWeave || s == kPlain || s == kAlp)
                    ? 0.80
                : s == kDeltaFp ? 1.20
                                : (s == kChimp128 ? 0.40 : 1.0))
         : h == kPointLookup
             ? (s == kRle ? 1.50 : (s == kChimp128 ? 1.05 : 1.0))
             : 1.0;
}
EC EncodeInt64ByScheme(Scheme s, const Vec<i64>& vals, bool all_same, int kd,
                       sz max_dict) {
  auto dok = [&]() {
    return kd >= 0 ? As<sz>(kd) <= max_dict : DistinctAtMost(vals, max_dict);
  };
  return s == kConst      ? (all_same ? EncConstI64(vals[0]) : EC{})
         : s == kRle      ? EncRleI64(vals)
         : s == kForBp    ? EncForBA(vals)
         : s == kDict     ? (dok() ? EncDictI64(vals) : EC{})
         : s == kOpDict   ? (dok() ? EncOpDictI64(vals) : EC{})
         : s == kDeltaFp  ? EncDeltaFp(vals)
         : s == kBitWeave ? EncBitWeaveI64(vals)
                          : EC{};
}
}  // namespace

bool ForcePlain() { return GetEnv("TINYLAMB_FORCE_PLAIN") != nullptr; }
EC EncConstI64(i64 v) {
  EC e = MakeEC(kConst);
  AppendI64(e.buf, v);
  return e;
}
EC EncRleI64(const Vec<i64>& vals, sz budget) {
  const sz nruns = CountRuns(vals);
  if (4 + (12 * nruns) > budget) {
    return {};
  }
  EC e = MakeEC(kRle, As<u32>(nruns));
  e.buf.reserve(4 + (12 * nruns));
  AppendBE32(e.buf, e.param);
  for (sz i = 0, j = 0; i < vals.size(); i = j) {
    for (j = i + 1; j < vals.size() && vals[j] == vals[i]; ++j) {
    }
    AppendI64(e.buf, vals[i]);
    AppendBE32(e.buf, As<u32>(j - i));
  }
  return e;
}
EC EncForBA(const Vec<i64>& vals, sz budget) {
  if (vals.empty()) {
    return {};
  }
  const auto [mn, w] = MinMaxBits(vals);
  const auto bpv = As<u32>((w + 7) / 8);
  if (8 + (sz{bpv} * vals.size()) > budget) {
    return {};
  }
  EC e = MakeEC(kForBp, bpv);
  AppendI64(e.buf, mn);
  char* wp = BufTail(e.buf, sz{bpv} * vals.size());
  for (i64 v : vals) {
    const u64 off = As<u64>(v) - As<u64>(mn);
    for (u32 b = 0; b < bpv; ++b) {
      *wp++ = As<char>((off >> (b * 8)) & 0xFF);
    }
  }
  return e;
}
EC EncDictI64(const Vec<i64>& vals, sz budget, int known_distinct) {
  if (!I64DictFits(vals, budget, known_distinct)) {
    return {};
  }
  static thread_local Vec<i64> dict;
  static thread_local FlatMapI64 code(0);
  static thread_local Vec<u64> codes;
  dict.clear();
  dict.reserve(As<sz>(max(known_distinct, 0)));
  code.ResetFor(vals.size());
  codes.clear();
  codes.reserve(vals.size());
  for (i64 v : vals) {
    if (const u64* found = code.Find(v)) {
      codes.push_back(*found);
      continue;
    }
    if (I64DictB(vals.size(), dict.size() + 1) > budget) {
      return {};
    }
    code.InsertNew(v, dict.size());
    codes.push_back(dict.size());
    dict.push_back(v);
  }
  return PackDict(kDict, codes, dict);
}
EC EncOpDictI64(const Vec<i64>& vals, sz budget, int known_distinct) {
  return I64DictFits(vals, budget, known_distinct)
             ? EncOpDict<i64>(vals, UINT16_MAX)
             : EC{};
}
EC EncDeltaFp(const Vec<i64>& vals, sz budget) {
  if (vals.empty()) {
    return {};
  }
  Vec<u64> deltas;
  deltas.reserve(vals.size() - 1);
  u64 maxd = 0;
  for (sz i = 1; i < vals.size(); ++i) {
    if (vals[i] < vals[i - 1]) {
      return {};
    }
    const u64 d = As<u64>(vals[i]) - As<u64>(vals[i - 1]);
    deltas.push_back(d);
    maxd = max(maxd, d);
  }
  const int w = max(1, BitsNeeded(maxd));
  const sz cks =
      (vals.size() + kDeltaCheckpointEvery - 1) / kDeltaCheckpointEvery;
  if (8 + (8 * cks) + PackB(deltas.size(), As<sz>(w)) > budget) {
    return {};
  }
  EC e = MakeEC(kDeltaFp, As<u32>(w));
  AppendI64(e.buf, vals.front());
  for (sz j = 0; j < cks; ++j) {
    AppendI64(e.buf, vals[j * kDeltaCheckpointEvery]);
  }
  AppendPackBits(e.buf, deltas, w);
  return e;
}
EC EncOpDictStr(const Vec<Sv>& sv) {
  return sv.empty() ? EC{} : EncOpDict<Sv>(sv, 256);
}
EC EncFsstStr(const Vec<Sv>& sv) { return EncFsstStrSpan(sv); }
EC EncBitWeaveI64(const Vec<i64>& vals, sz budget) {
  if (vals.empty()) {
    return {};
  }
  const auto [mn, w] = MinMaxBits(vals);
  if (9 + PackB(vals.size(), As<sz>(w)) > budget) {
    return {};
  }
  EC e = MakeEC(kBitWeave, As<u32>(w));
  AppendBE64(e.buf, As<u64>(mn));
  e.buf.push_back(As<char>(w));
  Vec<u64> offs(vals.size());
  for (sz i = 0; i < vals.size(); ++i) {
    offs[i] = As<u64>(vals[i]) - As<u64>(mn);
  }
  AppendPackBits(e.buf, offs, w);
  return e;
}
EC EncChimp128F64(const Vec<u64>& bits) {
  if (bits.empty() || bits.size() > PaxChunk::kRowGroupSize) {
    return {};
  }
  const auto blocks =
      As<u32>((bits.size() + kChimp128BlockRows - 1) / kChimp128BlockRows);
  EC e = MakeEC(kChimp128, blocks, {1, 0});
  AppendBE16(e.buf, As<u16>(blocks));
  auto lz_tz = [](u64 x) {
    return pair{min(std::countl_zero(x), 31), std::countr_zero(x)};
  };
  for (u32 bi = 0; bi < blocks; ++bi) {
    const u32 start = bi * kChimp128BlockRows;
    const auto rows = As<u32>(min<sz>(kChimp128BlockRows, bits.size() - start));
    u64 mn = 0, mx = 0, sum_bits = 0;
    bool has_num = false, num_meta = false;
    ComputeChimp128BlockMetadata(bits.data() + start, rows, &mn, &mx, &sum_bits,
                                 &has_num, &num_meta);
    e.buf.push_back(As<char>(rows));
    e.buf.push_back(has_num && num_meta ? 1 : 0);
    const sz boff = e.buf.size();
    AppendBE32(e.buf, 0);
    for (u64 h : {bits[start], has_num ? mn : u64{0}, has_num ? mx : u64{0},
                  sum_bits}) {
      AppendBE64(e.buf, h);
    }
    BitWriter w;
    Arr<u64, kChimp128BlockRows> hist{};
    u64 prev = hist[0] = bits[start];
    u32 head = 1;
    int plz = 0, ptz = 64;
    bool wok = false;
    for (u32 local = 1; local < rows; ++local) {
      const u64 cur = bits[start + local], xp = cur ^ prev;
      if (xp == 0) {
        w.put1(0);
      } else if (const auto [lz, tz] = lz_tz(xp);
                 wok && plz + ptz < 64 && lz >= plz && tz >= ptz) {
        w.put(0b10, 2);
        w.put(xp >> ptz, 64 - plz - ptz);
      } else {
        int blz = lz, btz = tz, bw = 64 - lz - tz;
        u64 bx = xp;
        u32 bage = 0;
        for (u32 age = 1; age < local; ++age) {
          if (const u64 cand = cur ^ hist[(head - 1 - age) & 127U]; cand != 0) {
            if (const auto [clz, ctz] = lz_tz(cand); 64 - clz - ctz < bw) {
              tie(bw, blz, btz, bx, bage) =
                  std::tuple{64 - clz - ctz, clz, ctz, cand, age};
            }
          }
        }
        if (bage == 0) {
          w.put(0b110, 3);
          tie(plz, ptz, wok) = std::tuple{blz, btz, true};
        } else {
          w.put(0b111, 3);
          w.put(bage, 7);
        }
        w.put(As<u64>(blz), 5);
        w.put(As<u64>(btz), 6);
        w.put(bx >> btz, 64 - blz - btz);
      }
      hist[head++ & 127U] = prev = cur;
    }
    PutBE(e.buf.data() + boff, As<u32>((w.buf.size() * 8) + As<sz>(w.cnt)));
    w.finish();
    e.buf.insert(e.buf.end(), w.buf.begin(), w.buf.end());
  }
  return e;
}
EC EncAlpF64(const Vec<u64>& bits) {
  if (bits.empty()) {
    return {};
  }
  const sz n = bits.size();
  sz best_b = SIZE_MAX;
  int best_exp = 0;
  Vec<i64> best_m, mant(n);
  Vec<pair<u16, u64>> best_e, exc;
  for (int exp = 0; exp <= 18; ++exp) {
    const double f = AlpFactorOf(exp), lim = 9.0e18 / f;
    exc.clear();
    for (sz i = 0; i < n; ++i) {
      const auto d = std::bit_cast<double>(bits[i]);
      const bool in_rng = d > -lim && d < lim;
      const i64 mr = in_rng ? As<i64>(std::llround(d * f)) : 0;
      if (in_rng && As<u64>(AlpDecodeMantissa(mr, f)) == bits[i]) {
        mant[i] = mr;
      } else {
        mant[i] = 0;
        exc.emplace_back(As<u16>(i), bits[i]);
      }
    }
    const int w = MinMaxBits(mant).second;
    if (const sz b = 13 + (exc.size() * 10) + PackB(n, As<sz>(w)); b < best_b) {
      tie(best_b, best_exp, best_m, best_e) = std::tuple{b, exp, mant, exc};
    }
  }
  EC inner = EncBitWeaveI64(best_m);
  PickSmaller(inner, DistinctAtMost(best_m, 1024) ? EncDictI64(best_m) : EC{});
  PickSmaller(inner, EncRleI64(best_m));
  PickSmaller(inner, AllEq(best_m) ? EncConstI64(best_m.front()) : EC{});
  EC e = MakeEC(kAlp, 0, {As<char>(best_exp), As<char>(As<u8>(inner.scheme))});
  AppendBE16(e.buf, As<u16>(best_e.size()));
  for (const auto& [pos, val] : best_e) {
    AppendBE16(e.buf, pos);
    AppendBE64(e.buf, val);
  }
  e.buf.insert(e.buf.end(), inner.buf.begin(), inner.buf.end());
  return e;
}
void BuildCellsInto(const SortedRun::Entry& e, const Vec<char>& blob,
                    const Schema& sc, const Vec<ValueType>& col_types,
                    sz row_idx, RgCells* out) {
  if (e.IsDeleted() || e.row_offset_ >= blob.size()) {
    return;
  }
  const char* cur = blob.data() + e.row_offset_;
  sz avail = blob.size() - e.row_offset_;
  auto take = [&](sz k, const char* msg) {
    if (avail < k) {
      throw std::runtime_error(msg);
    }
    avail -= k;
    return std::exchange(cur, cur + k);
  };
  u16 raw = 0;
  DeserializeSlot(take(2, "truncated row header"), &raw);
  const bool has_map = (raw & slot_t{0x8000}) != 0;
  const auto count = As<u16>(raw & ~slot_t{0x8000});
  if (count != sc.ColumnCount()) {
    throw std::runtime_error("column count mismatch");
  }
  const char* nm =
      has_map ? take((sz{count} + 7) / 8, "truncated row nullmap") : nullptr;
  for (u16 c = 0; c < count; ++c) {
    if (has_map && (nm[c >> 3] & As<char>(1U << (c & 7))) != 0) {
      out->types[c][row_idx] = As<u8>(kNull);
      out->payload[c][row_idx] = 0;
      continue;
    }
    out->types[c][row_idx] = As<u8>(col_types[c]);
    DeserializeU64(take(8, "row exceeds available bytes"),
                   &out->payload[c][row_idx]);
  }
}
void ProfileRowGroup(Span<const Row> group_rows, const Schema& sc,
                     Vec<RgColumnProfile>& prof, Vec<FlatMapI64>& col_freq,
                     Vec<i64>& col_mode_val, Vec<u64>& col_mode_cnt,
                     Vec<i64>& pgm_keys, bool& pgm_usable, const RgCells* cells,
                     Vec<Vec<ModeFrontEntry>>& mode_front) {
  constexpr u8 kNT = As<u8>(kNull), kIT = As<u8>(kInt64);
  const auto n = As<u32>(cells != nullptr ? cells->n : group_rows.size());
  const slot_t cc = sc.ColumnCount(), kci = sc.KeyColumnIndex();
  const sz bb = (n + 7) / 8;
  const u64 zmix = XorMix64(0ULL), zbloom = 1ULL << (zmix & 63);
  prof.resize(cc);
  for (slot_t c = 0; c < cc; ++c) {
    RgColumnProfile& P = prof[c];
    P.Reset();
    P.type = sc.GetColumn(c).Type();
    P.is_i64 = P.type == kInt64;
    P.is_double = P.type == kDouble;
    if (P.is_i64 || P.is_double) {
      P.vals.resize(n);
      P.ubits.resize(n);
    }
    P.null_bmp.assign(bb, 0);
    P.count = n;
    const bool is_key = c == kci;
    bool do_pgm = pgm_usable && is_key;
    const u64* pay = cells != nullptr ? cells->payload[c].data() : nullptr;
    const u8* typ = cells != nullptr ? cells->types[c].data() : nullptr;
    i64 prev = 0;
    auto mark_null = [&](u32 i) {
      P.null_bmp[i >> 3] |= As<u8>(0x80 >> (i & 7));
      P.has_null = true;
    };
    auto push_val = [&](u32 i, i64 x) {
      P.mono = P.mono && (i == 0 || x >= prev);
      prev = x;
      P.emin = min(P.emin, x);
      P.emax = max(P.emax, x);
      P.vals[i] = x;
      P.ubits[i] = As<u64>(x);
    };
    auto drop_pgm = [&]() {
      if (do_pgm) {
        pgm_usable = do_pgm = false;
        pgm_keys.clear();
      }
    };
    if (P.is_i64) {
      auto& fm = col_freq[c];
      ModeFrontEntry* front = mode_front[c].data();
      u64 mcnt = col_mode_cnt[c];
      i64 mval = col_mode_val[c];
      for (u32 i = 0; i < n; ++i) {
        const bool is_null =
            pay != nullptr ? typ[i] == kNT : group_rows[i][c].type == kNull;
        if (is_null) {
          mark_null(i);
          ++P.null_count;
          push_val(i, 0);
          ++*P.xorset.UpsertSlotPrehashed(0ULL, zmix);
          drop_pgm();
          continue;
        }
        if (pay != nullptr && typ[i] != kIT) {
          Value::ThrowAsInt64();
        }
        const i64 sv =
            pay != nullptr ? As<i64>(pay[i]) : group_rows[i][c].AsInt64();
        push_val(i, sv);
        P.sum_overflow |= __builtin_add_overflow(P.sum, sv, &P.sum);
        P.mn = min(P.mn, sv);
        P.mx = max(P.mx, sv);
        const u64 sv_u = As<u64>(sv), mixed = XorMix64(sv_u);
        P.bloom |= 1ULL << (mixed & 63);
        ModeFrontEntry& fe =
            front[(mixed >> (64 - kModeFrontBits)) & (kModeFrontSize - 1)];
        u64 seen = 0;
        if (fe.key == sv && fe.count != 0) {
          seen = ++fe.count;
        } else {
          if (fe.count != fe.synced) {
            *fm.UpsertSlotPrehashed(As<u64>(fe.key), fe.hash) +=
                fe.count - fe.synced;
          }
          u64* hit = fm.size() < kMaxModeKeys
                         ? fm.UpsertSlotPrehashed(sv_u, mixed)
                         : fm.FindPrehashed(sv_u, mixed);
          seen = hit != nullptr ? ++*hit : 0;
          fe.key = sv;
          fe.count = fe.synced = seen;
          fe.hash = mixed;
          fe.in_fm = As<u32>(hit != nullptr);
        }
        if (seen > mcnt) {
          tie(mcnt, mval) = pair{seen, sv};
        }
        u8& hr = P.hll[mixed >> 58];
        hr = max(hr, As<u8>((mixed << 6) != 0 ? std::countl_zero(mixed << 6) + 1
                                              : 63));
        ++*P.xorset.UpsertSlotPrehashed(sv_u, mixed);
      }
      if (do_pgm) {
        pgm_keys.insert(pgm_keys.end(), P.vals.data(), P.vals.data() + n);
      }
      tie(P.cmin, P.cmax, col_mode_cnt[c], col_mode_val[c]) =
          std::tuple{P.mn, P.mx, mcnt, mval};
      if (P.xorset.size() > kMaxIdxDistinct) {
        P.postings_big = true;
      } else if (P.xorset.size() >= 2) {
        BuildPostingsCsr(P, n);
      }
      continue;
    }
    for (u32 i = 0; i < n; ++i) {
      bool is_null = false, ci64 = false;
      i64 eraw = 0;
      if (pay != nullptr) {
        is_null = typ[i] == kNT;
        ci64 = typ[i] == kIT;
        eraw = is_null ? 0 : As<i64>(pay[i]);
      } else {
        const Value& v = group_rows[i][c];
        is_null = v.type == kNull;
        ci64 = v.type == kInt64;
        eraw = ci64 ? v.AsInt64()
                    : (v.type == kDouble && P.is_double
                           ? std::bit_cast<i64>(v.AsDouble())
                           : i64{0});
      }
      if (is_null) {
        mark_null(i);
      } else {
        P.mn = min<i64>(0, P.mn);
        P.mx = max<i64>(0, P.mx);
        P.bloom |= zbloom;
      }
      if (P.is_double) {
        push_val(i, eraw);
        (void)P.distinct.UpsertSlot(As<u64>(eraw));
      }
      if (do_pgm && !ci64) {
        drop_pgm();
      } else if (do_pgm) {
        pgm_keys.push_back(eraw);
      }
      if (is_key && !is_null && !ci64) {
        P.typed_clean = false;
      }
    }
  }
}
double SchemeDecodeCostInternal(Scheme s) {
  static constexpr Arr<double, kPaxSchemeCount> kCost = {
      1.00, 1.00, 3.00, 1.01, 1.30, 4.00, 1.04, 2.00, 1.20, 1.30, 3.00};
  return As<sz>(s) < kCost.size() ? kCost[As<sz>(s)] : 16.0;
}
EC EncodeColumnAdaptive(slot_t col_idx, const Schema& sc, Span<const Row> rows,
                        const RgColumnProfile& prof, const AdaptiveEnv& env,
                        const RgCells* cells) {
  const ValueType vt = sc.GetColumn(col_idx).Type();
  const bool no_new = env.no_new_schemes;
  if (env.force_plain && cells != nullptr) {
    return EncPlainU64({cells->payload[col_idx].data(), prof.vals.size()});
  }
  if (vt == kVarChar || vt == kNull) {
    return EncodeVarcharAdaptive(CollectStringViews(rows, col_idx), env);
  }
  if (env.force_plain) {
    EC best = MakeEC(kPlain);
    best.buf.resize(rows.size() * 8);
    char* wp = best.buf.data();
    for (const auto& rw : rows) {
      const Value& v = rw[col_idx];
      PutBE(wp, v.type == kInt64
                    ? As<u64>(v.AsInt64())
                    : (v.type == kDouble ? std::bit_cast<u64>(v.AsDouble())
                                         : u64{0}));
      wp += 8;
    }
    return best;
  }
  const bool is_dbl = vt == kDouble;
  const auto& vals = prof.vals;
  const auto& ub = prof.ubits;
  const bool all_same = !vals.empty() && prof.emin == prof.emax;
  const char* forced = env.forced_scheme;
  if (forced == nullptr && all_same) {
    return EncConstI64(vals[0]);
  }
  EC best = EncPlainU64(ub);
  const int kd =
      As<int>(prof.is_i64 ? prof.xorset.size() : prof.distinct.size());
  if (forced != nullptr) {
    if (Scheme fk = kPlain; ParseForcedSchemeName(forced, &fk) &&
                            (!no_new || As<u8>(fk) < As<u8>(kFsst))) {
      if (fk == kPlain || fk == kFsst) {
        return best;
      }
      EC d = fk == kAlp ? (is_dbl && vals.size() > 1 ? EncAlpF64(ub) : EC{})
             : fk == kChimp128
                 ? (is_dbl && !prof.has_null ? EncChimp128F64(ub) : EC{})
             : (!is_dbl || (fk != kOpDict && fk != kDeltaFp && fk != kBitWeave))
                 ? EncodeInt64ByScheme(fk, vals, all_same, kd, 1024)
                 : EC{};
      if (!d.buf.empty()) {
        return d;
      }
    }
    static std::atomic<bool> warned{false};
    WarnInvalidForcedScheme(warned, forced);
  }
  const AccessHint hint = sc.GetColumn(col_idx).Hint();
  double best_c = As<double>(best.buf.size()), prune_c = best_c;
  bool prune_best = true;
  auto mult = [&](Scheme s) {
    return SchemeDecodeCostInternal(s) * HintMult(hint, s);
  };
  auto budget = [&](Scheme s) -> sz {
    const double m = mult(s), lim = m > 0.0 ? prune_c / m : 0.0;
    return (!(m > 0.0) || !(lim < As<double>(SIZE_MAX))) ? kNoEncodeBudget
           : lim <= 0.0 ? 0
                        : As<sz>(prune_best ? lim : std::ceil(lim));
  };
  auto consider = [&](EC cand) {
    if (const double c = cand.buf.empty()
                             ? best_c
                             : As<double>(cand.buf.size()) * mult(cand.scheme);
        c < best_c) {
      best = std::move(cand);
      best_c = prune_c = c;
      prune_best = true;
    }
  };
  EC bw = (!no_new && !is_dbl && vals.size() > 1) ? EncBitWeaveI64(vals) : EC{};
  if (const double c = bw.buf.empty()
                           ? prune_c
                           : As<double>(bw.buf.size()) * mult(kBitWeave);
      c < prune_c) {
    tie(prune_c, prune_best) = pair{c, false};
  }
  consider(all_same ? EncConstI64(vals[0]) : EC{});
  consider(EncRleI64(vals, budget(kRle)));
  if (kd <= 1024) {
    consider(EncDictI64(vals, budget(kDict), kd));
    consider(!no_new && !is_dbl ? EncOpDictI64(vals, budget(kOpDict), kd)
                                : EC{});
  }
  consider(!is_dbl && prof.mono ? EncDeltaFp(vals, budget(kDeltaFp)) : EC{});
  if (!no_new && !is_dbl) {
    consider(!bw.buf.empty() ? std::move(bw)
                             : EncBitWeaveI64(vals, budget(kBitWeave)));
  }
  consider(EncForBA(vals, budget(kForBp)));
  if (!no_new && is_dbl && vals.size() > 1) {
    consider(EncAlpF64(ub));
    consider(!prof.has_null ? EncChimp128F64(ub) : EC{});
  }
  return best;
}
namespace {
EC EncodeNumByScheme(Scheme s, Span<const u64> raw, bool is_double,
                     bool rle_ok) {
  const sz n = raw.size();
  if (n == 0 || n > UINT32_MAX ||
      (n > UINT16_MAX && s != kPlain && s != kConst &&
       (!rle_ok || s != kRle))) {
    return {};
  }
  if (s == kPlain) {
    return EncPlainU64(raw);
  }
  if (is_double && (s == kChimp128 || s == kAlp)) {
    const Vec<u64> in(raw.begin(), raw.end());
    return s == kChimp128 ? EncChimp128F64(in) : EncAlpF64(in);
  }
  Vec<i64> in(n);
  memcpy(in.data(), raw.data(), n * sizeof(i64));
  return EncodeInt64ByScheme(s, in, s == kConst && AllEq(in), -1, UINT16_MAX);
}
}  // namespace
}  // namespace tinylamb::pax_detail

namespace tinylamb {
namespace codec_benchmark {
namespace {
using OptBlk = std::optional<EncodedBlock>;
OptBlk Wrap(EncodedCol e, u32 n, ValueKind kind) {
  if (e.buf.empty()) {
    return std::nullopt;
  }
  return EncodedBlock{.bytes = std::move(e.buf),
                      .scheme = e.scheme,
                      .param = e.param,
                      .row_count = n,
                      .kind = kind};
}
}  // namespace
OptBlk EncodeInt64Block(Scheme scheme, Span<const i64> values) {
  return Wrap(
      EncodeNumByScheme(
          scheme, {reinterpret_cast<const u64*>(values.data()), values.size()},
          false, true),
      As<u32>(values.size()), ValueKind::kInt64);
}
OptBlk EncodeDoubleBitsBlock(Scheme scheme, Span<const u64> values) {
  return Wrap(EncodeNumByScheme(scheme, values, true, false),
              As<u32>(values.size()), ValueKind::kDoubleBits);
}
OptBlk EncodeVarcharBlock(Scheme scheme, Span<const Str> values) {
  const sz n = values.size();
  if (n == 0 || n > UINT32_MAX ||
      (n > UINT16_MAX && scheme != kPlain && scheme != kConst)) {
    return std::nullopt;
  }
  Vec<Sv> views(values.begin(), values.end());
  return Wrap(EncodeVarcharByScheme(scheme, views), As<u32>(n),
              ValueKind::kVarchar);
}
void DecodeInt64All(const EncodedBlock& block, Span<i64> output) {
  const u32 n = block.row_count;
  if (block.kind == ValueKind::kVarchar || output.size() < n || n == 0 ||
      block.bytes.empty()) {
    return;
  }
  const char* const reg = block.bytes.data();
  const size_t avail = block.bytes.size();
  const char* const end = reg + avail;
  if (block.scheme == kRle) {
    const auto runs =
        As<u32>(avail >= 4 ? min<size_t>(block.param, (avail - 4) / 12) : 0);
    u32 row = 0;
    WalkRleRuns(
        reg, end, runs, n,
        [&](i64 v, u32 a, u32 b) {
          fill(output.data() + a, output.data() + b, v);
        },
        &row);
    fill(output.data() + row, output.data() + n, 0);
    return;
  }
  if (block.scheme == kDeltaFp) {
    const size_t hdr =
        8 +
        (((size_t{n} + kDeltaCheckpointEvery - 1) / kDeltaCheckpointEvery) * 8);
    if (block.param > 64 || hdr > avail ||
        PackB(n - 1, block.param) > avail - hdr) {
      fill_n(output.data(), n, 0);
      return;
    }
  }
  DecodeInt64RegionFast(reg, end, block.scheme, block.param, n, output.data());
}
}  // namespace codec_benchmark

namespace {
constexpr u32 kProbeInterval = 32;
constexpr u8 kWireVer = 1;
constexpr u32 kRgRows = As<u32>(PaxChunk::kRowGroupSize);
struct alignas(64) AlignedSchemeCounter {
  std::atomic<u64> count{0};
};
alignas(64) std::atomic<bool> g_hist_enabled{false};
Arr<AlignedSchemeCounter, kPaxSchemeCount> g_hist_counts{};
void RecordScheme(Scheme s) noexcept {
  if (g_hist_enabled.load(std::memory_order_relaxed)) [[unlikely]] {
    if (As<size_t>(s) < kPaxSchemeCount) {
      g_hist_counts[As<size_t>(s)].count.fetch_add(1,
                                                   std::memory_order_relaxed);
    }
  }
}
template <class T, class U>
inline void SetOpt(T* p, U v) noexcept {
  if (p != nullptr) {
    *p = As<T>(v);
  }
}
inline void AddOpt(u64* p, u64 d) noexcept {
  if (p != nullptr) {
    *p += d;
  }
}
inline void AppendRaw(Vec<u8>* out, const void* p, size_t n) {
  if (n != 0) {
    const auto* bp = static_cast<const u8*>(p);
    out->insert(out->end(), bp, bp + n);
  }
}
AdaptiveEnv NativeEnv() {
  return {.force_plain = ForcePlain(),
          .no_new_schemes = GetEnv("TINYLAMB_NO_NEW_SCHEMES") != nullptr,
          .no_inv_idx = true,
          .forced_scheme = GetEnv("TINYLAMB_FORCE_SCHEME")};
}
template <class HintFn, class AdaptFn>
EncodedCol EncodeWithHint(PaxColumnSchemeHint* hint, const AdaptiveEnv& env,
                          size_t max_b, HintFn&& try_h, AdaptFn&& adapt) {
  if (hint != nullptr && hint->valid &&
      hint->blocks_since_probe < kProbeInterval &&
      env.forced_scheme == nullptr && !env.force_plain) {
    if (EncodedCol c = try_h(hint->scheme);
        !c.buf.empty() && c.buf.size() <= max_b) {
      ++hint->blocks_since_probe;
      return c;
    }
  }
  EncodedCol c = adapt();
  if (hint != nullptr) {
    *hint = {.valid = true, .scheme = c.scheme, .blocks_since_probe = 0};
  }
  return c;
}
template <class T>
void AppendLe(Vec<u8>* out, T v) {
  if constexpr (sizeof(T) == 2) {
    v = htole16(v);
  } else if constexpr (sizeof(T) == 4) {
    v = htole32(v);
  }
  AppendRaw(out, &v, sizeof(v));
}
template <class T>
bool ReadLe(Span<const u8> raw, size_t* pos, T* out) noexcept {
  if (*pos + sizeof(T) > raw.size()) {
    return false;
  }
  T v{};
  memcpy(&v, raw.data() + *pos, sizeof(T));
  *pos += sizeof(T);
  if constexpr (sizeof(T) == 2) {
    v = le16toh(v);
  } else if constexpr (sizeof(T) == 4) {
    v = le32toh(v);
  }
  *out = v;
  return true;
}
bool IsNumType(ValueType t) noexcept {
  return t == kInt64 || t == kDouble || t == kDate;
}
bool IsStrScheme(Scheme s) noexcept {
  return s == kPlain || s == kConst || s == kDict || s == kOpDict || s == kFsst;
}
struct PaxWireHeader {
  ValueType type = kNull;
  u16 sub_count = 0;
  u32 total_rows = 0;
};
struct PaxSubView {
  Scheme scheme = kPlain;
  u32 param = 0, row_count = 0;
  const char *region = nullptr, *region_end = nullptr;
  PaxSubView() = default;
  PaxSubView(Scheme s, u32 p, u32 r, const char* b, const char* e) noexcept
      : scheme(s), param(p), row_count(r), region(b), region_end(e) {}
};
bool ReadHdr(Span<const u8> raw, size_t* pos, PaxWireHeader* out) noexcept {
  u8 ver = 0, vt = 0;
  if (!ReadLe(raw, pos, &ver) || ver != kWireVer || !ReadLe(raw, pos, &vt) ||
      !ReadLe(raw, pos, &out->sub_count) ||
      !ReadLe(raw, pos, &out->total_rows)) {
    return false;
  }
  out->type = As<ValueType>(vt);
  return true;
}
bool ReadSub(Span<const u8> raw, size_t* pos, u32 max_rows,
             PaxSubView* out) noexcept {
  u8 sraw = 0;
  u32 blen = 0;
  if (!ReadLe(raw, pos, &sraw) || sraw >= kPaxSchemeCount ||
      !ReadLe(raw, pos, &out->param) || !ReadLe(raw, pos, &out->row_count) ||
      !ReadLe(raw, pos, &blen) || out->row_count > kRgRows ||
      out->row_count > max_rows || blen > raw.size() - *pos) {
    return false;
  }
  const auto* p = reinterpret_cast<const char*>(raw.data() + *pos);
  *out = {As<Scheme>(sraw), out->param, out->row_count, p, p + blen};
  *pos += blen;
  return true;
}
template <class Fn>
bool ForEachBlockSub(const PaxNativeBlock& blk, u32 expected, Fn&& fn) {
  u32 base = 0;
  for (const auto& s : blk.subs) {
    const char* p = s.bytes.data();
    if (s.row_count > expected - base ||
        !fn(PaxSubView{s.scheme, s.param, s.row_count, p, p + s.bytes.size()},
            base)) {
      return false;
    }
    base += s.row_count;
  }
  return base == expected;
}
template <class Fn>
bool ForEachBytesSub(Span<const u8> raw, u16 nsubs, u32 expected, size_t pos,
                     Fn&& fn, bool allow_empty = false) {
  if (expected == 0 && !allow_empty) {
    return pos == raw.size() && nsubs == 0;
  }
  u32 base = 0;
  for (u16 i = 0; i < nsubs; ++i) {
    PaxSubView s;
    if (!ReadSub(raw, &pos, expected - base, &s) || !fn(s, base)) {
      return false;
    }
    base += s.row_count;
  }
  return pos == raw.size() && base == expected;
}
size_t NextRowEnd(Span<const u32> rows, size_t ri, u32 limit) noexcept {
  while (ri < rows.size() && rows[ri] < limit) {
    ++ri;
  }
  return ri;
}
void PrepVarcharOut(Vec<u8>* bytes_out, Vec<u32>* ends_out, u32 n) {
  if (bytes_out != nullptr) {
    bytes_out->clear();
  }
  ends_out->assign(n, 0);
}
bool ReadConstVarchar(const char* r, const char* end, Sv* out) noexcept {
  if (r + 4 > end) {
    return false;
  }
  const u32 len = ReadBE32(r);
  if (std::cmp_less(end - (r + 4), len)) {
    return false;
  }
  *out = Sv(r + 4, len);
  return true;
}
template <class Fn>
bool ForEachPlainVarchar(const char* r, const char* end, u32 n, Fn&& fn) {
  for (u32 i = 0; i < n; ++i) {
    Sv sv;
    if (!ReadConstVarchar(r, end, &sv)) {
      return false;
    }
    fn(i, sv);
    r += 4 + sv.size();
  }
  return true;
}
bool ReadVarcharDict(const char* r, const char* end, u32 n, ParsedDictHeader* d,
                     Vec<Sv>* dict) {
  return ParseDictHeader(r, end, n, 0, d) &&
         ReadVarcharDictEntries(d->dict, end, d->ncodes, dict);
}
bool DecodeFsstRowChecked(const ParsedFsstRegion& f, u32 r, u32 n,
                          size_t max_len, Str* scratch, bool* too_long) {
  u32 b = 0, e = 0;
  return ReadFsstRowSpan(f.offsets, f.stream_len, n, r, &b, &e) &&
         DecodeFsstStreamSlice(f.stream, b, e, f.symbol_count, f.symbols,
                               max_len, true, false, scratch, too_long);
}
bool ValidateFastRaNum(const char* r, sz len, Scheme s, u32 p, u32 n,
                       ParsedAlpHeader* alp_out = nullptr,
                       ParsedDictHeader* dict_out = nullptr) noexcept {
  if (r == nullptr || n == 0) {
    return false;
  }
  if (s == kPlain || s == kConst || s == kForBp) {
    return s == kPlain
               ? len >= sz{n} * 8
               : (s == kConst ? len >= 8
                              : p >= 1 && p <= 8 && len >= 8 + (sz{n} * p));
  }
  if (s == kBitWeave) {
    const u32 w = len >= 9 ? As<u8>(r[8]) : 65U;
    return w <= 64U && (p == 0 || w == p) && len >= 9 + PackB(n, w);
  }
  if (s == kDict || s == kOpDict) {
    ParsedDictHeader d{};
    const bool ok =
        ParseDictHeader(r, r + len, n, 8U, &d) && (p == 0 || d.ncodes == p);
    SetOpt(dict_out, d);
    return ok;
  }
  ParsedAlpHeader alp{};
  const bool ok = s == kAlp && ParseAlpHeader(r, len, n, &alp) &&
                  alp.backend != kRle && ValidateAlpInner(alp, n);
  SetOpt(alp_out, alp);
  return ok;
}
bool DecodeNumSub(const PaxSubView& s, i64* out) {
  if (s.row_count == 0) {
    return true;
  }
  if (s.region == nullptr || s.region_end < s.region || out == nullptr ||
      s.scheme == kFsst) {
    return false;
  }
  const auto len = As<size_t>(s.region_end - s.region);
  if (s.scheme == kRle) {
    return s.param <= s.row_count &&
           DecodeInnerI64All(s.region, As<u8>(s.scheme), s.param, s.row_count,
                             s.region_end, out);
  }
  ParsedAlpHeader alp;
  if ((s.scheme == kAlp && !ParseAlpHeader(s.region, len, s.row_count, &alp)) ||
      (s.scheme != kAlp && IsPaxSchemeFastRandomAccess(s.scheme) &&
       !ValidateFastRaNum(s.region, len, s.scheme, s.param, s.row_count))) {
    return false;
  }
  DecodeInt64RegionFast(s.region, s.region_end, s.scheme, s.param, s.row_count,
                        out);
  return true;
}
bool DecodeStrSub(const PaxSubView& s, const u8* nulls, u32 row_base,
                  Vec<u8>* bytes_out, Vec<u32>* ends_out, bool lengths_only,
                  u32* cursor_len) {
  if (s.row_count == 0) {
    return true;
  }
  if (s.region == nullptr || s.region_end < s.region || ends_out == nullptr ||
      cursor_len == nullptr || (!lengths_only && bytes_out == nullptr) ||
      !IsStrScheme(s.scheme)) {
    return false;
  }
  auto is_null = [&](u32 i) {
    return nulls != nullptr && nulls[row_base + i] != 0;
  };
  auto emit = [&](u32 i, Sv sv) {
    if (!is_null(i)) {
      if (!lengths_only) {
        AppendRaw(bytes_out, sv.data(), sv.size());
      }
      *cursor_len += As<u32>(sv.size());
    }
    (*ends_out)[row_base + i] = *cursor_len;
  };
  if (s.scheme == kPlain) {
    return ForEachPlainVarchar(s.region, s.region_end, s.row_count, emit);
  }
  if (s.scheme == kConst) {
    Sv sv;
    if (!ReadConstVarchar(s.region, s.region_end, &sv)) {
      return false;
    }
    for (u32 i = 0; i < s.row_count; ++i) {
      emit(i, sv);
    }
    return true;
  }
  if (s.scheme == kFsst) {
    ParsedFsstRegion fsst;
    if (!ParseFsstRegionHeader(s.region, s.region_end, s.row_count, 256,
                               &fsst)) {
      return false;
    }
    Str scratch;
    for (u32 i = 0; i < s.row_count; ++i) {
      if (!is_null(i) && !DecodeFsstRowChecked(fsst, i, s.row_count, SIZE_MAX,
                                               &scratch, nullptr)) {
        return false;
      }
      emit(i, scratch);
    }
    return true;
  }
  ParsedDictHeader d;
  Vec<Sv> dict;
  if (!ReadVarcharDict(s.region, s.region_end, s.row_count, &d, &dict)) {
    return false;
  }
  for (u32 i = 0; i < s.row_count; ++i) {
    const u64 c =
        is_null(i) ? u64{d.ncodes} : UnpackBitAt(d.codes, u64{i} * d.cw, d.cw);
    emit(i, c < d.ncodes ? dict[c] : Sv{});
  }
  return true;
}
template <class Fn>
PaxNativeBlock BuildPaxNativeBlock(ValueType pt, u32 total, Fn&& enc_fn) {
  PaxNativeBlock out{.type = pt, .total_rows = total, .subs = {}};
  if (total == 0) {
    return out;
  }
  const AdaptiveEnv env = NativeEnv();
  out.subs.reserve((total + kRgRows - 1) / kRgRows);
  for (u32 base = 0; base < total; base += kRgRows) {
    const u32 cn = min(kRgRows, total - base);
    EncodedCol enc = enc_fn(base, cn, env);
    RecordScheme(enc.scheme);
    out.subs.push_back({.scheme = enc.scheme,
                        .param = enc.param,
                        .row_count = cn,
                        .bytes = std::move(enc.buf)});
  }
  return out;
}
inline u64 MaskLimit(u32 wi, u32 n) noexcept {
  const u32 wlen = min<u32>(64U, n - (wi * 64U));
  return wlen == 64U ? ~0ULL : ((u64{1} << wlen) - 1ULL);
}
template <class Fn>
bool MatchSparse(u32 n, u32 nwords, bool and_mode, u64* mask_words,
                 u32* alive_out, Fn&& match_row) {
  u32 alive = 0;
  for (u32 wi = 0; wi < nwords; ++wi) {
    const u64 full = MaskLimit(wi, n);
    u64 in_w = and_mode ? (mask_words[wi] & full) : full, out_w = 0;
    while (in_w != 0) {
      const auto bi = As<u32>(std::countr_zero(in_w));
      in_w &= in_w - 1;
      bool matched = false;
      if (!match_row((wi * 64U) + bi, &matched)) {
        return false;
      }
      out_w |= u64{matched} << bi;
    }
    mask_words[wi] = out_w;
    alive += As<u32>(std::popcount(out_w));
  }
  *alive_out = alive;
  return true;
}
}  // namespace

PaxNativeBlock EncodePaxNativeNumericBlock(ValueType type, bool is_unsigned,
                                           Span<const i64> values,
                                           Span<const u8> nulls,
                                           PaxColumnSchemeHint* hint) {
  (void)is_unsigned;
  const ValueType pt = type == kDouble ? kDouble : kInt64;
  const auto total = As<u32>(values.size());
  if (total == 0) {
    return {.type = pt, .total_rows = 0, .subs = {}};
  }
  const Schema sc("pax_native", {Column("c0", pt)});
  RgCells cells;
  cells.payload.resize(1);
  cells.types.resize(1);
  Vec<RgColumnProfile> prof(1);
  Vec<FlatMapI64> col_freq;
  col_freq.emplace_back(kMaxModeKeys);
  Vec<i64> cmv(1, 0), pgm_keys;
  Vec<u64> cmc(1, 0);
  Vec<Vec<ModeFrontEntry>> mfront(1, Vec<ModeFrontEntry>(kModeFrontSize));
  const u8 vtag = As<u8>(pt), ntag = As<u8>(kNull);
  return BuildPaxNativeBlock(
      pt, total, [&](u32 base, u32 cn, const AdaptiveEnv& env) {
        cells.n = cn;
        cells.payload[0].resize(cn);
        cells.types[0].resize(cn);
        for (u32 i = 0; i < cn; ++i) {
          const bool nu = !nulls.empty() && nulls[base + i] != 0;
          cells.types[0][i] = nu ? ntag : vtag;
          cells.payload[0][i] = nu ? u64{0} : As<u64>(values[base + i]);
        }
        return EncodeWithHint(
            hint, env, (size_t{cn} * 8) + 16,
            [&](Scheme s) {
              return EncodeNumByScheme(s, cells.payload[0], pt == kDouble,
                                       pt != kDouble);
            },
            [&]() {
              bool pgm = false;
              ProfileRowGroup({}, sc, prof, col_freq, cmv, cmc, pgm_keys, pgm,
                              &cells, mfront);
              return EncodeColumnAdaptive(0, sc, {}, prof[0], env, &cells);
            });
      });
}
PaxNativeBlock EncodePaxNativeVarcharBlock(Span<const u8> bytes,
                                           Span<const u32> ends,
                                           Span<const u8> nulls, u32 n,
                                           PaxColumnSchemeHint* hint) {
  Vec<Sv> sv;
  sv.reserve(min(n, kRgRows));
  return BuildPaxNativeBlock(
      kVarChar, n, [&](u32 base, u32 cn, const AdaptiveEnv& env) {
        sv.clear();
        size_t raw_b = 0;
        for (u32 i = 0; i < cn; ++i) {
          const u32 r = base + i, b = r == 0 ? 0 : ends[r - 1], e = ends[r];
          const bool ok =
              (nulls.empty() || nulls[r] == 0) && e > b && e <= bytes.size();
          sv.emplace_back(
              ok ? Sv(reinterpret_cast<const char*>(bytes.data() + b), e - b)
                 : Sv{});
          raw_b += 4 + (ok ? e - b : 0);
        }
        return EncodeWithHint(
            hint, env, raw_b,
            [&](Scheme s) { return EncodeVarcharByScheme(s, sv, raw_b); },
            [&]() { return EncodeVarcharAdaptive(sv, env); });
      });
}
bool SerializePaxNativeBlock(const PaxNativeBlock& block, Vec<u8>* out) {
  if (out == nullptr || block.subs.size() > UINT16_MAX) {
    return false;
  }
  size_t total = 8;
  for (const auto& s : block.subs) {
    total += 13 + s.bytes.size();
  }
  out->clear();
  out->reserve(total);
  out->push_back(kWireVer);
  out->push_back(As<u8>(block.type));
  AppendLe(out, As<u16>(block.subs.size()));
  AppendLe(out, block.total_rows);
  for (const auto& s : block.subs) {
    if (s.bytes.size() > UINT32_MAX) {
      return false;
    }
    out->push_back(As<u8>(s.scheme));
    AppendLe(out, s.param);
    AppendLe(out, s.row_count);
    AppendLe(out, As<u32>(s.bytes.size()));
    AppendRaw(out, s.bytes.data(), s.bytes.size());
  }
  return true;
}
bool DeserializePaxNativeBlock(Span<const u8> raw, PaxNativeBlock* out) {
  size_t pos = 0;
  PaxWireHeader hdr;
  if (out == nullptr || !ReadHdr(raw, &pos, &hdr)) {
    return false;
  }
  PaxNativeBlock blk{
      .type = hdr.type, .total_rows = hdr.total_rows, .subs = {}};
  blk.subs.reserve(hdr.sub_count);
  const bool ok = ForEachBytesSub(
      raw, hdr.sub_count, hdr.total_rows, pos,
      [&](const PaxSubView& s, u32) {
        blk.subs.push_back({.scheme = s.scheme,
                            .param = s.param,
                            .row_count = s.row_count,
                            .bytes = {s.region, s.region_end}});
        return true;
      },
      true);
  if (ok) {
    *out = std::move(blk);
  }
  return ok;
}
bool DecodePaxNativeNumericBlock(const PaxNativeBlock& block, u32 expected_rows,
                                 i64* dst) {
  return IsNumType(block.type) && block.total_rows == expected_rows &&
         (expected_rows == 0 ||
          (dst != nullptr && ForEachBlockSub(block, expected_rows,
                                             [&](const PaxSubView& s, u32 b) {
                                               return DecodeNumSub(s, dst + b);
                                             })));
}
bool DecodePaxNativeNumericBytes(Span<const u8> raw, u32 expected_rows,
                                 i64* dst) {
  size_t pos = 0;
  PaxWireHeader hdr;
  return ReadHdr(raw, &pos, &hdr) && IsNumType(hdr.type) &&
         hdr.total_rows == expected_rows &&
         (expected_rows == 0 || dst != nullptr) &&
         ForEachBytesSub(raw, hdr.sub_count, expected_rows, pos,
                         [&](const PaxSubView& s, u32 b) {
                           return DecodeNumSub(s, dst + b);
                         });
}
bool GatherPaxNativeNumericBytes(Span<const u8> raw, u32 expected_rows,
                                 Span<const u32> rows, i64* dst,
                                 u64* point_rows_out, u64* block_rows_out) {
  SetOpt(point_rows_out, 0);
  SetOpt(block_rows_out, 0);
  if (rows.empty()) {
    return true;
  }
  size_t pos = 0, ri = 0;
  PaxWireHeader hdr;
  if (dst == nullptr || !ReadHdr(raw, &pos, &hdr) || !IsNumType(hdr.type) ||
      hdr.total_rows != expected_rows) {
    return false;
  }
  Arr<i64, PaxChunk::kRowGroupSize> tmp{};
  Vec<u32> lrows;
  const bool ok = ForEachBytesSub(
      raw, hdr.sub_count, expected_rows, pos,
      [&](const PaxSubView& s, u32 base) {
        const u32 rend = base + s.row_count;
        if (ri >= rows.size() || rows[ri] >= rend) {
          return true;
        }
        const auto blen = As<size_t>(s.region_end - s.region);
        const size_t ri_end = NextRowEnd(rows, ri, rend), hit = ri_end - ri;
        if (s.scheme == kConst && blen >= 8) {
          fill_n(dst + ri, hit, As<i64>(ReadBE64(s.region)));
          AddOpt(point_rows_out, hit);
        } else if (IsPaxSubRegionFastRandomAccess(s.region, blen, s.scheme,
                                                  s.row_count, As<u32>(hit))) {
          lrows.resize(hit);
          for (size_t j = 0; j < hit; ++j) {
            lrows[j] = rows[ri + j] - base;
          }
          if (!GatherPaxSubRegionNumeric(s.region, blen, s.scheme, s.param,
                                         s.row_count, lrows, dst + ri)) {
            return false;
          }
          AddOpt(point_rows_out, hit);
        } else {
          if (!DecodeNumSub(s, tmp.data())) {
            return false;
          }
          for (size_t j = ri; j < ri_end; ++j) {
            dst[j] = tmp[rows[j] - base];
          }
          AddOpt(block_rows_out, s.row_count);
        }
        ri = ri_end;
        return true;
      });
  return ok && ri == rows.size();
}
bool DecodePaxNativeVarcharBlock(const PaxNativeBlock& block, const u8* nulls,
                                 u32 expected_rows, Vec<u8>* bytes_out,
                                 Vec<u32>* ends_out, bool lengths_only) {
  if (block.type != kVarChar || block.total_rows != expected_rows ||
      ends_out == nullptr || (!lengths_only && bytes_out == nullptr)) {
    return false;
  }
  PrepVarcharOut(bytes_out, ends_out, expected_rows);
  u32 cur = 0;
  return ForEachBlockSub(block, expected_rows, [&](const PaxSubView& s, u32 b) {
    return DecodeStrSub(s, nulls, b, bytes_out, ends_out, lengths_only, &cur);
  });
}
bool DecodePaxNativeVarcharBytes(Span<const u8> raw, const u8* nulls,
                                 u32 expected_rows, Vec<u8>* bytes_out,
                                 Vec<u32>* ends_out, bool lengths_only,
                                 Span<const u32> selected_rows,
                                 bool* selected_rows_applied) {
  SetOpt(selected_rows_applied, false);
  size_t pos = 0;
  PaxWireHeader hdr;
  if (ends_out == nullptr || (!lengths_only && bytes_out == nullptr) ||
      (!selected_rows.empty() &&
       (selected_rows.back() >= expected_rows ||
        std::ranges::adjacent_find(selected_rows, std::greater_equal<>{}) !=
            selected_rows.end())) ||
      !ReadHdr(raw, &pos, &hdr) || hdr.type != kVarChar ||
      hdr.total_rows != expected_rows) {
    return false;
  }
  PrepVarcharOut(bytes_out, ends_out, expected_rows);
  const bool sparse =
      expected_rows != 0 && !selected_rows.empty() && !lengths_only;
  SetOpt(selected_rows_applied, sparse);
  u32 cur = 0;
  sz ri = 0;
  auto emit_sv = [&](u32 r, u32& next_r, Sv sv) {
    fill_n(ends_out->begin() + next_r, r - next_r, cur);
    if (nulls == nullptr || nulls[r] == 0) {
      AppendRaw(bytes_out, sv.data(), sv.size());
      cur += As<u32>(sv.size());
    }
    (*ends_out)[r] = cur;
    next_r = r + 1;
  };
  const bool ok = ForEachBytesSub(
      raw, hdr.sub_count, expected_rows, pos,
      [&](const PaxSubView& s, u32 base) {
        if (!sparse) {
          return DecodeStrSub(s, nulls, base, bytes_out, ends_out, lengths_only,
                              &cur);
        }
        const u32 rend = base + s.row_count;
        if (ri >= selected_rows.size() || selected_rows[ri] >= rend) {
          fill_n(ends_out->begin() + base, s.row_count, cur);
          return true;
        }
        if (!IsStrScheme(s.scheme)) {
          return false;
        }
        const sz ri_end = NextRowEnd(selected_rows, ri, rend);
        u32 next_r = base;
        if (s.scheme == kPlain) {
          sz j = ri;
          if (!ForEachPlainVarchar(
                  s.region, s.region_end, s.row_count, [&](u32 i, Sv sv) {
                    if (j < ri_end && base + i == selected_rows[j]) {
                      emit_sv(selected_rows[j++], next_r, sv);
                    }
                  })) {
            return false;
          }
        } else {
          Sv csv;
          if (s.scheme == kConst &&
              !ReadConstVarchar(s.region, s.region_end, &csv)) {
            return false;
          }
          for (sz j = ri; j < ri_end; ++j) {
            const u32 r = selected_rows[j];
            Value owned;
            Sv sv = csv;
            if (s.scheme != kConst && (nulls == nullptr || nulls[r] == 0)) {
              owned = VarcharRegionAt(s.region, s.scheme, s.param, s.row_count,
                                      r - base, s.region_end);
              if (owned.type != kVarChar) {
                return false;
              }
              sv = owned.AsStringView();
            }
            emit_sv(r, next_r, sv);
          }
        }
        fill_n(ends_out->begin() + next_r, rend - next_r, cur);
        ri = ri_end;
        return true;
      });
  return ok && (!sparse || ri == selected_rows.size());
}
bool IsPaxSchemeFastRandomAccess(Scheme scheme) noexcept {
  return scheme == kPlain || scheme == kConst || scheme == kForBp ||
         scheme == kBitWeave || scheme == kDict || scheme == kOpDict ||
         scheme == kAlp;
}
bool IsPaxSubRegionFastRandomAccess(const char* region, size_t region_len,
                                    Scheme scheme, u32 n, u32 alive) noexcept {
  if (n == 0 || alive == 0 || alive >= n) {
    return false;
  }
  if (scheme != kAlp) {
    return alive * 4 < n && IsPaxSchemeFastRandomAccess(scheme);
  }
  ParsedAlpHeader alp;
  if (!ParseAlpHeader(region, region_len, n, &alp)) {
    return false;
  }
  const u64 eff = u64{alive} * (u64{n} - alp.nexc), n2 = u64{n} * n;
  return alp.backend == kConst ? alive * 16 < n
         : alp.backend == kDict
             ? eff * 20 < n2 * 7
             : (alp.backend == kBitWeave && eff * 13 < n2 * 5);
}
bool GatherPaxSubRegionNumeric(const char* region, size_t region_len,
                               Scheme scheme, u32 param, u32 n,
                               Span<const u32> row_indices, i64* dst) {
  if (row_indices.empty()) {
    return true;
  }
  ParsedAlpHeader alp{};
  ParsedDictHeader d{};
  if (region == nullptr || dst == nullptr ||
      !IsPaxSchemeFastRandomAccess(scheme) ||
      !ValidateFastRaNum(region, region_len, scheme, param, n, &alp, &d) ||
      std::any_of(row_indices.begin(), row_indices.end(),
                  [&](u32 r) { return r >= n; })) {
    return false;
  }
  const char* end = region + region_len;
  if (scheme == kConst) {
    fill_n(dst, row_indices.size(), As<i64>(ReadBE64(region)));
    return true;
  }
  if (scheme == kPlain) {
    for (u32 r : row_indices) {
      *dst++ = As<i64>(ReadBE64(region + (size_t{r} * 8)));
    }
    return true;
  }
  if (scheme == kAlp) {
    const double f = AlpFactorOf(alp.exp);
    const i64 cbits = alp.backend == kConst
                          ? AlpDecodeMantissa(As<i64>(ReadBE64(alp.inner)), f)
                          : 0;
    u32 ek = 0, prev_r = 0;
    for (u32 r : row_indices) {
      if (r < prev_r) {
        ek = 0;
      }
      prev_r = r;
      while (ek < alp.nexc && ReadBE16(alp.exc + (size_t{ek} * 10)) < r) {
        ++ek;
      }
      const char* ep = alp.exc + (size_t{ek} * 10);
      *dst++ =
          (ek < alp.nexc && ReadBE16(ep) == r)
              ? As<i64>(ReadBE64(ep + 2))
              : (alp.backend == kConst
                     ? cbits
                     : AlpDecodeMantissa(
                           Int64RegionAt(alp.inner, alp.backend, 0, n, r, end),
                           f));
    }
    return true;
  }
  if (scheme == kForBp) {
    const u64 base = ReadBE64(region);
    for (u32 r : row_indices) {
      const char* p = region + 8 + (size_t{r} * param);
      *dst++ =
          As<i64>(base + ReadForByteOffset(p, param, As<size_t>(end - p) >= 8));
    }
    return true;
  }
  if (scheme == kBitWeave) {
    const u64 base = ReadBE64(region);
    const int w = As<u8>(region[8]);
    for (u32 r : row_indices) {
      *dst++ = As<i64>(base + UnpackBitAt(region + 9, u64{r} * w, w));
    }
    return true;
  }
  for (u32 r : row_indices) {
    *dst++ = d.ValueAt(UnpackBitAt(d.codes, u64{r} * d.cw, d.cw));
  }
  return true;
}
bool DecodePaxSubRegionNumeric(const char* region, size_t region_len,
                               Scheme scheme, u32 param, u32 n, i64* dst) {
  return n == 0 ||
         (region != nullptr && dst != nullptr &&
          DecodeNumSub({scheme, param, n, region, region + region_len}, dst));
}
bool MatchPaxSubRegionVarcharIn(const char* region, size_t region_len,
                                Scheme scheme, u32 /*param*/, u32 n,
                                const Str* needles, size_t num_needles,
                                bool and_mode, u64* mask_words, u32* alive_out,
                                u64* decompressed_bytes_out) {
  SetOpt(decompressed_bytes_out, 0);
  if (alive_out == nullptr) {
    return false;
  }
  *alive_out = 0;
  if (n == 0) {
    return true;
  }
  if (region == nullptr || mask_words == nullptr || !IsStrScheme(scheme)) {
    return false;
  }
  const u32 nwords = (n + 63) / 64;
  auto clear_mask = [&]() {
    memset(mask_words, 0, nwords * sizeof(u64));
    return true;
  };
  if (num_needles == 0 || needles == nullptr) {
    return clear_mask();
  }
  if (and_mode && std::none_of(mask_words, mask_words + nwords,
                               [](u64 w) { return w != 0; })) {
    return true;
  }
  size_t min_l = needles[0].size(), max_l = min_l;
  for (size_t k = 1; k < num_needles; ++k) {
    min_l = min(min_l, needles[k].size());
    max_l = max(max_l, needles[k].size());
  }
  auto matches = [&](Sv sv) noexcept {
    return sv.size() >= min_l && sv.size() <= max_l &&
           std::any_of(needles, needles + num_needles,
                       [&](const Str& nd) { return sv == nd; });
  };
  const char* end = region + region_len;
  if (scheme == kConst) {
    Sv sv;
    if (!ReadConstVarchar(region, end, &sv)) {
      return false;
    }
    if (!matches(sv)) {
      return clear_mask();
    }
    for (u32 wi = 0; wi < nwords; ++wi) {
      const u64 full = MaskLimit(wi, n);
      mask_words[wi] = and_mode ? (mask_words[wi] & full) : full;
    }
    *alive_out = As<u32>(PopcountWords(mask_words, nwords));
    return true;
  }
  if (scheme == kPlain) {
    if (!and_mode) {
      clear_mask();
    }
    u64 decoded = 0;
    const bool ok = ForEachPlainVarchar(region, end, n, [&](u32 i, Sv sv) {
      u64& w = mask_words[i >> 6];
      const u64 bit = u64{1} << (i & 63U);
      if (!and_mode || (w & bit) != 0) {
        decoded += sv.size();
        w = matches(sv) ? (w | bit) : (w & ~bit);
      }
    });
    if (!ok) {
      return false;
    }
    if (and_mode) {
      mask_words[nwords - 1] &= MaskLimit(nwords - 1, n);
    }
    SetOpt(decompressed_bytes_out, decoded);
    *alive_out = As<u32>(PopcountWords(mask_words, nwords));
    return true;
  }
  if (scheme == kFsst) {
    ParsedFsstRegion fsst;
    if (!ParseFsstRegionHeader(region, end, n, 256, &fsst)) {
      return false;
    }
    Str scratch;
    scratch.reserve(min<size_t>(max_l + 8, 256));
    u64 decoded = 0;
    const bool ok = MatchSparse(
        n, nwords, and_mode, mask_words, alive_out, [&](u32 row, bool* m) {
          bool too_long = false;
          if (!DecodeFsstRowChecked(fsst, row, n, max_l, &scratch, &too_long)) {
            return false;
          }
          decoded += scratch.size();
          *m = !too_long && matches(scratch);
          return true;
        });
    if (ok) {
      SetOpt(decompressed_bytes_out, decoded);
    }
    return ok;
  }
  ParsedDictHeader d;
  Vec<Sv> dict;
  if (!ReadVarcharDict(region, end, n, &d, &dict)) {
    return false;
  }
  Vec<u8> cm(d.ncodes, 0);
  bool any_m = false;
  u64 dict_b = 0;
  for (u16 c = 0; c < d.ncodes; ++c) {
    dict_b += dict[c].size();
    const bool hit = matches(dict[c]);
    cm[c] = hit ? u8{1} : u8{0};
    any_m |= hit;
  }
  SetOpt(decompressed_bytes_out, dict_b);
  const bool empty_m = matches({});
  if (!any_m && !empty_m) {
    return clear_mask();
  }
  return MatchSparse(
      n, nwords, and_mode, mask_words, alive_out, [&](u32 row, bool* m) {
        const u64 c = UnpackBitAt(d.codes, u64{row} * d.cw, d.cw);
        *m = c < d.ncodes ? cm[c] != 0 : empty_m;
        return true;
      });
}
Arr<u64, kPaxSchemeCount> GetPaxNativeSchemeHistogram() noexcept {
  Arr<u64, kPaxSchemeCount> snap{};
  for (size_t i = 0; i < kPaxSchemeCount; ++i) {
    snap[i] = g_hist_counts[i].count.load(std::memory_order_relaxed);
  }
  return snap;
}
void ResetPaxNativeSchemeHistogram() noexcept {
  g_hist_enabled.store(true, std::memory_order_release);
  for (auto& c : g_hist_counts) {
    c.count.store(0, std::memory_order_relaxed);
  }
}
}  // namespace tinylamb
