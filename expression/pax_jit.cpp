/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/pax_jit.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#if defined(__aarch64__)
#include <arm_neon.h>
#endif

#include "common/parallel_work.hpp"
#include "common/platform/endian.hpp"
#include "common/platform/process.hpp"
#include "expression/jit_runtime.hpp"
#include "expression/pax_jit_internal.hpp"
#include "table/pax_chunk/pax_chunk_internal.hpp"

#ifdef TINYLAMB_HAS_LLVM
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wcpp"
#include <llvm/Config/llvm-config.h>
#include <llvm/IR/BasicBlock.h>
#include <llvm/IR/Constants.h>
#include <llvm/IR/DerivedTypes.h>
#include <llvm/IR/Function.h>
#include <llvm/IR/IRBuilder.h>
#include <llvm/IR/Intrinsics.h>
#include <llvm/IR/LLVMContext.h>
#include <llvm/IR/Module.h>
#pragma GCC diagnostic pop
#endif

namespace tinylamb {

namespace {

using Clock = std::chrono::steady_clock;
using Scheme = PaxChunk::Scheme;
using Op = PaxJitOpKind;
using AggShape = PaxDoubleAggShape;
using i128 = __int128_t;
using std::array;
using std::optional;
using std::span;
using std::vector;

constexpr uint32_t NumWords(uint32_t n) noexcept { return (n + 63U) / 64U; }
constexpr uint64_t MaskBits(uint32_t w) noexcept {
  return w == 64U ? ~0ULL : ((uint64_t{1} << w) - 1ULL);
}

#if defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))
inline bool HasAvx512Vpopcntdq() noexcept {
  static const bool kHas = __builtin_cpu_supports("avx512f") &&
                           __builtin_cpu_supports("avx512vpopcntdq");
  return kHas;
}

__attribute__((target("avx512f,avx512vpopcntdq"))) uint32_t
PopcountMaskWordsAvx512(const uint64_t* words, uint32_t n_words) noexcept {
  __m512i acc = _mm512_setzero_si512();
  uint32_t i = 0;
  for (; i + 8 <= n_words; i += 8) {
    acc = _mm512_add_epi64(acc,
                           _mm512_popcnt_epi64(_mm512_loadu_si512(words + i)));
  }
  alignas(64) std::array<uint64_t, 8> lanes{};
  _mm512_store_si512(lanes.data(), acc);
  uint64_t total = 0;
  for (uint64_t v : lanes) {
    total += v;
  }
  for (; i < n_words; ++i) {
    total += static_cast<uint64_t>(std::popcount(words[i]));
  }
  return static_cast<uint32_t>(total);
}
#endif

#if defined(__aarch64__)
inline uint32_t PopcountBytesNeon(const uint8_t* data, size_t nbytes,
                                  size_t* consumed) noexcept {
  uint32_t total = 0;
  size_t off = 0;
  while (off + 16U <= nbytes) {
    uint8x16_t sum8 = vdupq_n_u8(0);
    const size_t batch_end = std::min(nbytes, off + (28U * 16U));
    for (; off + 16U <= batch_end; off += 16U) {
      sum8 = vaddq_u8(sum8, vcntq_u8(vld1q_u8(data + off)));
    }
    total += static_cast<uint32_t>(vaddlvq_u8(sum8));
  }
  *consumed = off;
  return total;
}
#endif

inline uint32_t PopcountMaskWords(const uint64_t* words,
                                  uint32_t n_words) noexcept {
#if defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))
  if (n_words >= 8 && HasAvx512Vpopcntdq()) {
    return PopcountMaskWordsAvx512(words, n_words);
  }
#elif defined(__aarch64__)
  if (n_words >= 4) {
    size_t consumed = 0;
    uint32_t alive =
        PopcountBytesNeon(reinterpret_cast<const uint8_t*>(words),
                          static_cast<size_t>(n_words) * 8U, &consumed);
    for (uint32_t i = static_cast<uint32_t>(consumed / 8U); i < n_words; ++i) {
      alive += static_cast<uint32_t>(std::popcount(words[i]));
    }
    return alive;
  }
#endif
  uint32_t alive = 0;
  for (uint32_t i = 0; i < n_words; ++i) {
    alive += static_cast<uint32_t>(std::popcount(words[i]));
  }
  return alive;
}

constexpr std::array<uint8_t, 256> MakeBitRevTable() noexcept {
  std::array<uint8_t, 256> t{};
  for (uint32_t i = 0; i < 256U; ++i) {
    auto b = static_cast<uint8_t>(i);
    b = static_cast<uint8_t>(((b & 0xF0U) >> 4U) | ((b & 0x0FU) << 4U));
    b = static_cast<uint8_t>(((b & 0xCCU) >> 2U) | ((b & 0x33U) << 2U));
    t[i] = static_cast<uint8_t>(((b & 0xAAU) >> 1U) | ((b & 0x55U) << 1U));
  }
  return t;
}

inline constexpr std::array<uint8_t, 256> kBitRevTable = MakeBitRevTable();

inline uint32_t ApplyCellNonNullMask(uint32_t n, const uint8_t* null_bmp,
                                     uint64_t* mask_words) noexcept {
  const uint32_t nwords = NumWords(n);
  if (null_bmp != nullptr) {
    const size_t nbytes = (static_cast<size_t>(n) + 7U) / 8U;
    size_t byte = 0;
#if defined(__aarch64__) && \
    (!defined(__BYTE_ORDER__) || __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__)
    for (; byte + 16U <= nbytes; byte += 16U) {
      const uint8x16_t rev_nulls = vrbitq_u8(vld1q_u8(null_bmp + byte));
      const uint8x16_t cur =
          vreinterpretq_u8_u64(vld1q_u64(mask_words + (byte >> 3U)));
      vst1q_u64(mask_words + (byte >> 3U),
                vreinterpretq_u64_u8(vbicq_u8(cur, rev_nulls)));
    }
    if (byte + 8U <= nbytes) {
      const uint8x8_t rev_nulls = vrbit_u8(vld1_u8(null_bmp + byte));
      mask_words[byte >> 3U] &=
          ~vget_lane_u64(vreinterpret_u64_u8(rev_nulls), 0);
      byte += 8U;
    }
#endif
    for (; byte < nbytes; ++byte) {
      const auto shift = static_cast<unsigned>(8U * (byte & 7U));
      mask_words[byte >> 3U] &=
          ~(static_cast<uint64_t>(kBitRevTable[null_bmp[byte]]) << shift);
    }
  }
  if ((n & 63U) != 0U && nwords > 0U) {
    mask_words[nwords - 1] &= (uint64_t{1} << (n & 63U)) - 1ULL;
  }
  return PopcountMaskWords(mask_words, nwords);
}

using pax_detail::BitsNeeded;
using pax_detail::ReadBE16;
using pax_detail::ReadBE32;
using pax_detail::ReadBE64;

inline int64_t ReadBE64S(const char* p) noexcept {
  return static_cast<int64_t>(ReadBE64(p));
}
inline bool AnyEq(std::string_view sv,
                  const std::vector<std::string>& vals) noexcept {
  return std::ranges::any_of(vals, [&](const auto& t) { return sv == t; });
}

// Counter indices: 0=direct, 1=decompressed_jit, 2=fallback, 3=rows, 4=bytes.
struct alignas(64) AtomicSchemeOpCounters {
  std::array<std::atomic<uint64_t>, 5> v{};
};
alignas(64) std::atomic<bool> g_pax_decomp_telemetry_enabled{false};
using AtomicDecompTable = std::array<
    std::array<AtomicSchemeOpCounters, static_cast<size_t>(Op::kCount)>,
    kPaxSchemeCount>;
AtomicDecompTable& DecompTelemetryTable() noexcept {
  static AtomicDecompTable table{};
  return table;
}

thread_local PaxJitQueryScope* tl_pax_jit_query_scope = nullptr;
thread_local uint32_t tl_pax_jit_record_depth = 0;

class ScopedPaxJitQueryRecord {
 public:
  explicit ScopedPaxJitQueryRecord(const PaxJitStats* stats) noexcept
      : stats_(stats), is_root_(tl_pax_jit_record_depth++ == 0U) {}
  ScopedPaxJitQueryRecord(const ScopedPaxJitQueryRecord&) = delete;
  ScopedPaxJitQueryRecord& operator=(const ScopedPaxJitQueryRecord&) = delete;
  ScopedPaxJitQueryRecord(ScopedPaxJitQueryRecord&&) = delete;
  ScopedPaxJitQueryRecord& operator=(ScopedPaxJitQueryRecord&&) = delete;
  ~ScopedPaxJitQueryRecord() {
    --tl_pax_jit_record_depth;
    if (is_root_ && stats_ != nullptr && tl_pax_jit_query_scope != nullptr) {
      PaxJitQueryScope::Record(*stats_);
    }
  }

 private:
  const PaxJitStats* stats_{nullptr};
  bool is_root_{false};
};

inline void FillAllOnesMask(uint64_t* mw, uint32_t n) noexcept {
  for (uint32_t wi = 0, nw = NumWords(n); wi < nw; ++wi) {
    mw[wi] = MaskBits(std::min<uint32_t>(64U, n - (wi * 64U)));
  }
}

enum class DecompStatMode : uint8_t { kDirect = 0, kDecomp = 1, kFallback = 2 };

void RecordDecompStat(PaxJitStats* st, Scheme scheme, Op op,
                      DecompStatMode mode, uint64_t rows, uint64_t bytes,
                      bool bump_exec, bool bump_rg) noexcept {
  if (st != nullptr) {
    if (mode != DecompStatMode::kFallback && bump_exec) {
      ++st->rgs_jit_executed;
    }
    if (mode == DecompStatMode::kDirect) {
      ++st->rgs_jit_direct_compressed;
    } else {
      if (bump_rg) {
        ++(mode == DecompStatMode::kDecomp ? st->rgs_jit_decompressed
                                           : st->rgs_fallback);
      }
      st->decompressed_rows += rows;
      st->decompressed_bytes += bytes;
    }
  }
  if (!g_pax_decomp_telemetry_enabled.load(std::memory_order_relaxed))
      [[likely]] {
    return;
  }
  const auto si = static_cast<size_t>(scheme), oi = static_cast<size_t>(op);
  if (si < kPaxSchemeCount && oi < static_cast<size_t>(Op::kCount)) {
    auto& v = DecompTelemetryTable()[si][oi].v;
    if (mode == DecompStatMode::kDirect || bump_rg) {
      v[static_cast<size_t>(mode)].fetch_add(1, std::memory_order_relaxed);
    }
    if (rows > 0) {
      v[3].fetch_add(rows, std::memory_order_relaxed);
    }
    if (bytes > 0) {
      v[4].fetch_add(bytes, std::memory_order_relaxed);
    }
  }
}
inline void RecordDirectCompressed(PaxJitStats* st, Scheme s, Op op,
                                   bool bump_exec = true) noexcept {
  RecordDecompStat(st, s, op, DecompStatMode::kDirect, 0, 0, bump_exec, true);
}
inline void RecordDecompressedJit(PaxJitStats* st, Scheme s, Op op, uint64_t r,
                                  uint64_t b, bool bump_exec = true,
                                  bool bump_rg = true) noexcept {
  RecordDecompStat(st, s, op, DecompStatMode::kDecomp, r, b, bump_exec,
                   bump_rg);
}
inline void RecordFallbackDecomp(PaxJitStats* st, Scheme s, Op op, uint64_t r,
                                 uint64_t b, bool bump_rg = true) noexcept {
  RecordDecompStat(st, s, op, DecompStatMode::kFallback, r, b, false, bump_rg);
}

struct ClosedRange {
  int64_t lo{std::numeric_limits<int64_t>::min()};
  int64_t hi{std::numeric_limits<int64_t>::max()};
  bool empty{false};
};

ClosedRange NormalizeRange(const PaxIntRangePred& p) noexcept {
  ClosedRange r;
  auto adj = [&](bool has, int64_t v, bool inc, int64_t lim, int64_t d,
                 int64_t* out) {
    if (!has) {
      return;
    }
    if (!inc && v == lim) {
      r.empty = true;
    } else {
      *out = inc ? v : (v + d);
    }
  };
  adj(p.has_lo, p.lo, p.lo_inclusive, std::numeric_limits<int64_t>::max(), 1,
      &r.lo);
  adj(p.has_hi, p.hi, p.hi_inclusive, std::numeric_limits<int64_t>::min(), -1,
      &r.hi);
  r.empty = r.empty || r.lo > r.hi;
  return r;
}

struct RegionSlice {
  const char* begin{nullptr};
  const char* end{nullptr};
  Scheme scheme{Scheme::kPlain};
  uint32_t param{0};
  uint32_t rows{0};
  [[nodiscard]] size_t Size() const noexcept {
    return (begin != nullptr && end != nullptr && end >= begin)
               ? static_cast<size_t>(end - begin)
               : 0;
  }
  [[nodiscard]] const uint8_t* U8(size_t off = 0) const noexcept {
    return reinterpret_cast<const uint8_t*>(begin + off);
  }
};

RegionSlice GetRegionSlice(const PaxChunk& chunk, uint32_t g,
                           slot_t col) noexcept {
  RegionSlice s;
  const auto& f = chunk.GetFooter();
  const size_t idx = (static_cast<size_t>(g) * f.column_count) + col;
  if (g >= f.row_counts.size() || col >= f.column_count ||
      idx >= f.column_offsets.size() || idx >= f.encodings.size() ||
      idx >= f.params.size()) {
    return s;
  }
  const auto& data = chunk.Data();
  const uint32_t start = f.column_offsets[idx];
  const uint32_t stop =
      idx + 1 < f.column_offsets.size()
          ? f.column_offsets[idx + 1]
          : static_cast<uint32_t>(chunk.UncompressedRegionSize());
  if (start <= stop && stop <= data.size()) {
    s.begin = data.data() + start;
    s.end = data.data() + stop;
  }
  s.scheme = static_cast<Scheme>(f.encodings[idx]);
  s.param = f.params[idx];
  s.rows = f.row_counts[g];
  return s;
}

int ClassifyZoneMap(const PaxChunk& chunk, uint32_t g, slot_t col,
                    const ClosedRange& r) noexcept {
  if (r.empty) {
    return 0;
  }
  const auto& f = chunk.GetFooter();
  const size_t idx = (static_cast<size_t>(g) * f.column_count) + col;
  if (!f.all_zm_present || chunk.CellHasNull(g, col) ||
      idx >= f.all_zone_mins.size() || idx >= f.all_zone_maxs.size()) {
    return 2;
  }
  const int64_t zmin = f.all_zone_mins[idx], zmax = f.all_zone_maxs[idx];
  if (zmin > zmax) {
    return 2;
  }
  if (zmax < r.lo || zmin > r.hi) {
    return 0;
  }
  return (zmin >= r.lo && zmax <= r.hi) ? 1 : 2;
}

std::atomic<uint8_t> g_inject_parallel_failure_code{
    static_cast<uint8_t>(StatusCode::kSuccess)};

Status RunPaxParallelTasks(size_t nworkers,
                           const std::function<void(size_t)>& fn) {
  if (const auto inj = static_cast<StatusCode>(
          g_inject_parallel_failure_code.load(std::memory_order_relaxed));
      inj != StatusCode::kSuccess) [[unlikely]] {
    return StatusError(inj, "injected PAX JIT parallel task failure");
  }
  return RunParallelTasks(nworkers, fn);
}

#ifdef TINYLAMB_HAS_LLVM
using jit_detail::IrUnit;
using BB = llvm::BasicBlock;
using LFn = llvm::Function;
using Phi = llvm::PHINode;
using Ty = llvm::Type;
using Val = llvm::Value;

inline bool IsDictScheme(Scheme s) noexcept {
  return s == Scheme::kDict || s == Scheme::kOpDict;
}
inline uint64_t AbsI64ToU64(int64_t v) noexcept {
  return v < 0 ? (static_cast<uint64_t>(-(v + 1)) + 1ULL)
               : static_cast<uint64_t>(v);
}
inline bool AlpScaledConstIsExactInt64(double k, double f) noexcept {
  const double s = k * f;
  return std::isfinite(s) && s >= -9223372036854775808.0 &&
         s <= 9223372036854774784.0 && std::trunc(s) == s;
}

int ProjectRangeToOffset(const ClosedRange& r, int64_t base, uint64_t max_off,
                         uint64_t* u_lo_out, uint64_t* u_hi_out) noexcept {
  if (r.empty) {
    return 0;
  }
  const i128 b = base, max_v = b + static_cast<i128>(max_off);
  if (max_v > std::numeric_limits<int64_t>::max()) {
    return -1;
  }
  if (i128{r.hi} < b || i128{r.lo} > max_v) {
    return 0;
  }
  const auto ulo = static_cast<uint64_t>(std::max<i128>(i128{r.lo}, b) - b);
  const auto uhi = static_cast<uint64_t>(std::min<i128>(i128{r.hi}, max_v) - b);
  if (ulo > uhi) {
    return 0;
  }
  if (ulo == 0 && uhi >= max_off) {
    return 1;
  }
  *u_lo_out = ulo;
  *u_hi_out = uhi;
  return 2;
}

inline uint32_t SafeBitUnpackCount(size_t bytes, uint32_t n,
                                   uint32_t w) noexcept {
  if (w == 0 || w > 56 || bytes < 8) {
    return 0;
  }
  const uint64_t max_bit = (static_cast<uint64_t>(bytes - 8) * 8ULL) + 7ULL;
  return static_cast<uint32_t>(std::min<uint64_t>(n, (max_bit / w) + 1));
}

struct BitWeaveHdr {
  int64_t base{0};
  uint8_t w{0};
  const uint8_t* pay{nullptr};
  size_t pay_len{0};
};
bool ParseBitWeave(const RegionSlice& reg, BitWeaveHdr* out,
                   bool check_len = false) noexcept {
  if (reg.scheme != Scheme::kBitWeave || reg.Size() < 9) {
    return false;
  }
  const auto w = static_cast<uint8_t>(reg.begin[8]);
  const size_t pl = reg.Size() - 9;
  if (w < 1 || w > 56 ||
      (check_len && pl < ((static_cast<size_t>(reg.rows) * w) + 7) / 8)) {
    return false;
  }
  *out = {
      .base = ReadBE64S(reg.begin), .w = w, .pay = reg.U8(9), .pay_len = pl};
  return true;
}

struct DictHdr {
  uint16_t ncodes{0};
  uint8_t cw{0};
  const uint8_t* codes{nullptr};
  size_t codes_bytes{0};
  const char* dict{nullptr};
  bool valid{false};
};
DictHdr ParseDictHdr(const RegionSlice& reg, size_t min_tail = 0) noexcept {
  DictHdr o;
  if (reg.Size() < 2) {
    return o;
  }
  const uint16_t n = ReadBE16(reg.begin);
  const int w = BitsNeeded(n > 0 ? n - 1 : 0);
  const size_t cb =
      ((static_cast<size_t>(reg.rows) * static_cast<size_t>(w)) + 7) / 8;
  const size_t off = 2 + cb;
  if (off > reg.Size() || (reg.Size() - off) < min_tail * n) {
    return o;
  }
  return {.ncodes = n,
          .cw = static_cast<uint8_t>(w),
          .codes = reg.U8(2),
          .codes_bytes = cb,
          .dict = reg.begin + off,
          .valid = true};
}

struct ParsedVarcharDict : DictHdr {
  std::vector<std::string_view> entries;
};
ParsedVarcharDict ParseVarcharDict(const RegionSlice& reg) {
  ParsedVarcharDict o{ParseDictHdr(reg, 0), {}};
  if (!o.valid) {
    return o;
  }
  o.valid = false;
  o.entries.reserve(o.ncodes);
  const char* d = o.dict;
  for (uint16_t c = 0; c < o.ncodes; ++c) {
    if (d + 4 > reg.end) {
      return o;
    }
    const uint32_t len = ReadBE32(d);
    if (d + 4 + len > reg.end) {
      return o;
    }
    o.entries.emplace_back(d + 4, len);
    d += 4 + len;
  }
  o.valid = true;
  return o;
}

struct KernelOwner {
  std::shared_ptr<const jit_detail::CompiledModuleHandle> module;
  void* fn_ptr{nullptr};
  double compile_ms{0.0};
};
using KernelOwnerPtr = std::shared_ptr<KernelOwner>;

template <typename Fn>
struct KernelLease {
  KernelOwnerPtr owner;
  Fn fn{nullptr};
  KernelLease() = default;
  explicit KernelLease(KernelOwnerPtr o) noexcept
      : owner(std::move(o)),
        fn(owner ? reinterpret_cast<Fn>(owner->fn_ptr) : nullptr) {}
  explicit operator bool() const noexcept { return fn != nullptr; }
  template <typename... Args>
  decltype(auto) operator()(Args&&... args) const {
    return fn(std::forward<Args>(args)...);
  }
};

struct PaxKernelKey {
  uint8_t tag{0};
  uint64_t raw{0};
  bool operator==(const PaxKernelKey&) const = default;
};
struct PaxKernelKeyHash {
  size_t operator()(const PaxKernelKey& k) const noexcept {
    return static_cast<size_t>(k.raw ^
                               (uint64_t{k.tag} * 0x9e3779b97f4a7c15ULL));
  }
};
constexpr uint64_t PackKey(std::initializer_list<uint64_t> bytes) noexcept {
  uint64_t k = 0;
  for (uint64_t b : bytes) {
    k = (k << 8U) | (b & 0xFFU);
  }
  return k;
}

// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
auto& g_pax_kernel_cache =
    *new jit_detail::SingleflightJitCache<PaxKernelKey, KernelOwnerPtr,
                                          PaxKernelKeyHash>(
        1024, 32ULL * 1024 * 1024);

KernelOwnerPtr CompilePaxKernel(IrUnit& u, std::string_view sym) {
  const auto t0 = Clock::now();
  auto handle = u.Compile();
  void* ptr = handle ? handle->LookupRaw(sym) : nullptr;
  if (ptr == nullptr) {
    return nullptr;
  }
  auto o = std::make_shared<KernelOwner>();
  o->module = std::move(handle);
  o->fn_ptr = ptr;
  o->compile_ms =
      std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
  return o;
}

auto& PaxTlsCache() {
  static thread_local jit_detail::BoundedTlsJitCache<
      PaxKernelKey, KernelOwnerPtr, 128, PaxKernelKeyHash>
      tl_cache;
  return tl_cache;
}

template <typename Fn, typename BuildFn>
KernelLease<Fn> GetCachedPaxKernel(uint8_t tag, uint64_t raw_key,
                                   double* compile_ms, BuildFn&& build_fn) {
  const PaxKernelKey key{.tag = tag, .raw = raw_key};
  auto& tl_cache = PaxTlsCache();
  if (auto hit = tl_cache.Lookup(key)) {
    return KernelLease<Fn>(std::move(hit));
  }
  bool cache_hit = false;
  auto owner = g_pax_kernel_cache.GetOrCompile(
      key, std::forward<BuildFn>(build_fn),
      [](const KernelOwnerPtr& o) noexcept -> size_t {
        return o && o->module ? o->module->ChargedBytes() : 0;
      },
      &cache_hit);
  if (!cache_hit && owner && compile_ms != nullptr) {
    *compile_ms += owner->compile_ms;
  }
  if (owner && owner->fn_ptr != nullptr) {
    tl_cache.Insert(key, owner);
  }
  return KernelLease<Fn>(std::move(owner));
}

Ty* IntTy(IrUnit& u, uint32_t bpv) {
  return bpv == 1 ? u.i8 : (bpv == 2 ? u.i16 : (bpv == 4 ? u.i32 : u.i64));
}

Val* EmitUnpackMsb(IrUnit& u, Val* pay, Val* idx, uint32_t w, bool safe) {
  if (w == 0) {
    return u.I64(0);
  }
  Val* bit = w == 1 ? idx : u.Mul(idx, u.I64(w));
  Val *bo = u.LShr(bit, u.I64(3)), *sh = u.And(bit, u.I64(7));
  Val *word = nullptr, *rsh = nullptr;
  if (!safe) {
    word = u.BSwap(u.Load(u.i64, u.PtrByte(pay, bo), 1));
    rsh = u.Sub(u.I64(64 - w), sh);
  } else {
    Val* need = u.LShr(u.Add(sh, u.I64(w + 7)), u.I64(3));
    LFn* fn = u.b.GetInsertBlock()->getParent();
    word = u.ForLoop(fn, u.I64(0), need, u.I64(1), {u.I64(0)}, nullptr, "up",
                     [&](Val* k, const auto& ps) -> std::vector<Val*> {
                       Val* bv =
                           u.Z64(u.LoadAt(u.i8, pay, u.Add(bo, k), 0, true));
                       return {u.Or(u.Shl(ps[0], u.I64(8)), bv)};
                     })[0];
    rsh = u.Sub(u.Sub(u.Shl(need, u.I64(3)), sh), u.I64(w));
  }
  return u.And(u.LShr(word, rsh), u.I64(MaskBits(w)));
}

Val* EmitUnpackMsbWithTail(IrUnit& u, Val* ptr, Val* sn, uint32_t w, Val* row,
                           bool assume_safe, const char* pfx = "u") {
  if (w == 0 || assume_safe) {
    return EmitUnpackMsb(u, ptr, row, w, false);
  }
  return u.IfElse(
      u.b.CreateICmpULT(row, sn), pfx,
      [&]() { return EmitUnpackMsb(u, ptr, row, w, false); },
      [&]() { return EmitUnpackMsb(u, ptr, row, w, true); });
}

Val* EmitLoadForBpOffset(IrUnit& u, Val* pay, Val* idx, uint32_t bpv,
                         bool safe_word) {
  if (bpv == 1 || bpv == 2 || bpv == 4 || bpv == 8) {
    Val* ld = u.LoadAt(IntTy(u, bpv), pay, idx, bpv == 1 ? 0 : 1, true);
    return bpv == 8 ? ld : u.Z64(ld);
  }
  if (bpv == 0 || bpv > 7) {
    return u.I64(0);
  }
  Val* p = u.PtrByte(pay, u.Mul(idx, u.I64(bpv)));
  if (safe_word) {
    Val* ld = u.Load(bpv == 3 ? u.i32 : u.i64, p, 1);
    return u.And(bpv == 3 ? u.Z64(ld) : ld, u.I64(MaskBits(8U * bpv)));
  }
  Val* acc = u.Z64(u.Load(bpv == 3 ? u.i8 : u.i32, p, bpv == 3 ? 0 : 1));
  uint32_t done = bpv == 3 ? 1 : 4;
  if (bpv >= 6) {
    Val* ld16 = u.Load(u.i16, u.PtrByte(p, u.I64(4)), 1);
    acc = u.Or(acc, u.Shl(u.Z64(ld16), u.I64(32)));
    done = 6;
  }
  for (uint32_t k = done; k < bpv; ++k) {
    acc = u.Or(acc, u.Shl(u.Z64(u.LoadAt(u.i8, p, u.I64(k), 0, true)),
                          u.I64(uint64_t{8} * k)));
  }
  return acc;
}

Val* EmitSwarMask64W1(IrUnit& u, Val* pay, Val* wi, Val* p0, Val* p1) {
  Val* bits =
      u.BitRev(u.BSwap(u.Load(u.i64, u.PtrByte(pay, u.Shl(wi, u.I64(3))), 1)));
  return u.Or(u.And(u.b.CreateNot(bits), u.b.CreateSExt(p0, u.i64)),
              u.And(bits, u.b.CreateSExt(p1, u.i64)));
}

Val* EmitSwarMask64W2(IrUnit& u, Val* pay, Val* wi, Val* p0, Val* p1, Val* p2,
                      Val* p3) {
  Val* c55 = u.I64(0x5555555555555555ULL);
  auto mf = [&](Val* p) { return u.And(u.b.CreateSExt(p, u.i64), c55); };
  Val *m0 = mf(p0), *m1 = mf(p1), *m2 = mf(p2), *m3 = mf(p3),
      *base = u.Shl(wi, u.I64(4));
  std::array<Val*, 2> halves{};
  for (size_t h = 0; h < 2; ++h) {
    Val* off = h == 0 ? base : u.Add(base, u.I64(8));
    Val* be = u.BSwap(u.Load(u.i64, u.PtrByte(pay, off), 1));
    Val *hi = u.And(u.LShr(be, u.I64(1)), c55), *lo = u.And(be, c55);
    Val *nhi = u.And(u.b.CreateNot(hi), c55),
        *nlo = u.And(u.b.CreateNot(lo), c55);
    Val* x = u.Or(u.Or(u.And(u.And(nhi, nlo), m0), u.And(u.And(nhi, lo), m1)),
                  u.Or(u.And(u.And(hi, nlo), m2), u.And(u.And(hi, lo), m3)));
    for (auto [sh, k] : std::array<std::pair<uint64_t, uint64_t>, 5>{
             {{1, 0x3333333333333333ULL},
              {2, 0x0F0F0F0F0F0F0F0FULL},
              {4, 0x00FF00FF00FF00FFULL},
              {8, 0x0000FFFF0000FFFFULL},
              {16, 0x00000000FFFFFFFFULL}}}) {
      x = u.And(u.Or(x, u.LShr(x, u.I64(sh))), u.I64(k));
    }
    halves[h] = u.Z64(u.BitRev(u.b.CreateTrunc(x, u.i32)));
  }
  return u.Or(halves[0], u.Shl(halves[1], u.I64(32)));
}

Val* EmitSimdMask64W4Or8(IrUnit& u, Val* pay, Val* wi, Val* ulo, Val* uspan,
                         uint32_t w) {
  const unsigned lanes = w == 4 ? 32 : 64;
  auto* vty = llvm::FixedVectorType::get(u.i8, lanes);
  Val* bytes = u.Load(vty, u.PtrByte(pay, u.Shl(wi, u.I64(w == 4 ? 5 : 6))), 1);
  Val *vlo = u.b.CreateVectorSplat(lanes, u.b.CreateTrunc(ulo, u.i8)),
      *vsp = u.b.CreateVectorSplat(lanes, u.b.CreateTrunc(uspan, u.i8));
  if (w == 8) {
    return u.b.CreateBitCast(u.InRangeU(bytes, vlo, vsp), u.i64);
  }
  Val* ev = u.InRangeU(u.LShr(bytes, llvm::ConstantInt::get(vty, 4)), vlo, vsp);
  Val* od = u.InRangeU(u.And(bytes, llvm::ConstantInt::get(vty, 15)), vlo, vsp);
  std::array<int, 64> idx{};
  for (size_t i = 0; i < 32; ++i) {
    idx[2 * i] = static_cast<int>(i);
    idx[(2 * i) + 1] = 32 + static_cast<int>(i);
  }
  return u.b.CreateBitCast(u.b.CreateShuffleVector(ev, od, idx), u.i64);
}

struct MaskWordCtx {
  Val *wi, *base, *wlen, *old_w, *bi, *word, *fast_val;
  BB *store_bb, *fast_bb;
};

template <typename SetupFn, typename HitFn>
void EmitMaskWordLoop(IrUnit& u, LFn* fn, bool and_m, Val* n, Val* mp,
                      SetupFn&& setup, HitFn&& hit_fn) {
  auto eval_word = [&](Val* wi, const auto& ps) -> vector<Val*> {
    Val* wp = u.PtrAt(u.i64, mp, wi);
    Val* old_w = and_m ? static_cast<Val*>(u.Load(u.i64, wp))
                       : static_cast<Val*>(u.I64(~0ULL));
    Val *base = u.Shl(wi, u.I64(6)), *rem = u.Sub(n, base);
    Val* wlen = u.Sel(u.Ult(rem, u.I64(64)), rem, u.I64(64));
    auto body = [&]() -> Val* {
      auto* st = u.BB(fn, "st");
      MaskWordCtx c{.wi = wi,
                    .base = base,
                    .wlen = wlen,
                    .old_w = old_w,
                    .bi = u.I64(0),
                    .word = u.I64(0),
                    .fast_val = nullptr,
                    .store_bb = st,
                    .fast_bb = nullptr};
      setup(c);
      Val* acc = u.ForLoop(
          fn, c.bi, wlen, u.I64(1), {c.word}, nullptr, "b",
          [&](Val* bi, const auto& bp) -> vector<Val*> {
            return {u.Or(bp[0], u.Shl(u.Z64(hit_fn(u.Add(base, bi))), bi))};
          })[0];
      auto* sd = u.b.GetInsertBlock();
      u.b.CreateBr(st);
      u.b.SetInsertPoint(st);
      Val* fin =
          c.fast_val != nullptr
              ? static_cast<Val*>(u.Phi2(u.i64, c.fast_val, c.fast_bb, acc, sd))
              : acc;
      Val* ow = and_m ? u.And(old_w, fin) : fin;
      u.Store(ow, wp);
      return u.Ctpop(ow);
    };
    Val* add = and_m ? u.IfElse(
                           u.Eq(old_w, u.I64(0)), "sk",
                           [&]() { return u.I64(0); }, body)
                     : body();
    return {u.Add(ps[0], add)};
  };
  Val* tot = u.ForLoop(fn, u.I64(0), u.NWords(n), u.I64(1), {u.I64(0)}, nullptr,
                       "w", eval_word)[0];
  u.b.CreateRet(u.b.CreateTrunc(tot, u.i32));
}

using BitWeaveMaskFn = uint32_t (*)(const uint8_t*, uint32_t, uint32_t,
                                    uint64_t, uint64_t, uint64_t*);
using Dict64MaskFn = uint32_t (*)(const uint8_t*, uint32_t, uint32_t, uint64_t,
                                  uint64_t*);
using LinearMaskFn = uint32_t (*)(const uint8_t*, uint32_t, uint64_t, uint64_t,
                                  uint64_t*);
enum PaxKernelTag : uint8_t {
  kTagBitWeave = 1,
  kTagDict64 = 2,
  kTagLinear = 3,
  kTagQ1 = 4,
  kTagAlpAgg = 5,
  kTagFusedQ6 = 6,
};

KernelOwnerPtr BuildBitPackedMaskKernel(bool is_bw, uint32_t w, bool and_m) {
  const char* sym = is_bw ? "bw_mask" : "dict64_mask";
  IrUnit u(sym);
  const unsigned mi = is_bw ? 5U : 4U;
  vector<Ty*> pt = is_bw ? vector<Ty*>{u.ptr, u.i32, u.i32, u.i64, u.i64, u.ptr}
                         : vector<Ty*>{u.ptr, u.i32, u.i32, u.i64, u.ptr};
  LFn* fn = u.CreateFn(u.i32, pt, sym, LFn::ExternalLinkage, {0U, mi}, {0U});
  u.Entry(fn);
  Val *pay = fn->getArg(0), *n = u.Z64(fn->getArg(1)),
      *sn = u.Z64(fn->getArg(2)), *a3 = fn->getArg(3),
      *us = is_bw ? fn->getArg(4) : nullptr, *mp = fn->getArg(mi);
  auto hit = [&](Val* code) -> Val* {
    return is_bw ? u.InRangeU(code, a3, us)
                 : u.b.CreateTrunc(u.LShr(a3, code), u.i1);
  };
  auto sp = [&](uint32_t v) { return hit(u.I64(v)); };
  auto setup = [&](MaskWordCtx& c) {
    auto *fast = u.BB(fn, "f"), *slow = u.BB(fn, "s");
    Val* we = u.Add(c.base, u.I64(64));
    u.b.CreateCondBr(u.And(u.Ule(we, sn), u.Ule(we, n)), fast, slow);
    u.b.SetInsertPoint(fast);
    auto step = [&](Val* bp, const auto& ps) -> vector<Val*> {
      Val* code = EmitUnpackMsb(u, pay, u.Add(c.base, bp), w, false);
      return {u.Or(ps[0], u.Shl(u.Z64(hit(code)), bp))};
    };
    Val* fa = nullptr;
    if (w == 1) {
      fa = EmitSwarMask64W1(u, pay, c.wi, sp(0), sp(1));
    } else if (w == 2) {
      fa = EmitSwarMask64W2(u, pay, c.wi, sp(0), sp(1), sp(2), sp(3));
    } else if (is_bw && (w == 4 || w == 8)) {
      fa = EmitSimdMask64W4Or8(u, pay, c.wi, a3, us, w);
    } else if (!and_m) {
      fa = u.ForLoop(fn, u.I64(0), u.I64(64), u.I64(1), {u.I64(0)}, nullptr,
                     "fw", step)[0];
    } else {
      fa = u.BitLoop(fn, c.old_w, {u.I64(0)}, nullptr, "fb", step)[0];
    }
    c.fast_val = fa;
    c.fast_bb = u.b.GetInsertBlock();
    u.b.CreateBr(c.store_bb);
    u.b.SetInsertPoint(slow);
  };
  EmitMaskWordLoop(u, fn, and_m, n, mp, setup, [&](Val* r) {
    return hit(EmitUnpackMsbWithTail(u, pay, sn, w, r, false));
  });
  return CompilePaxKernel(u, sym);
}

// bpv == 0 selects Plain (signed BE64 [a, b]); 1..8 selects ForBp (u_lo, span).
KernelOwnerPtr BuildLinearMaskKernel(uint32_t bpv, bool and_m) {
  const char* sym = bpv == 0 ? "pax_plain_mask" : "pax_forbp_mask";
  IrUnit u(sym);
  auto* fn = u.CreateFn(u.i32, {u.ptr, u.i32, u.i64, u.i64, u.ptr}, sym);
  u.Entry(fn);
  Val *pay = fn->getArg(0), *n = u.Z64(fn->getArg(1)), *a = fn->getArg(2),
      *b = fn->getArg(3), *mp = fn->getArg(4);
  const bool vec4 = bpv <= 2 || bpv == 4 || bpv == 8;
  auto* v4i64 = llvm::FixedVectorType::get(u.i64, 4);
  Val *av = vec4 ? u.b.CreateVectorSplat(4, a) : nullptr,
      *bv = vec4 ? u.b.CreateVectorSplat(4, b) : nullptr;
  auto cmp = [&](Val* v, Val* x, Val* y) {
    return bpv == 0 ? u.And(u.b.CreateICmpSGE(v, x), u.b.CreateICmpSLE(v, y))
                    : u.InRangeU(v, x, y);
  };
  auto setup = [&](MaskWordCtx& c) {
    if (!vec4) {
      return;
    }
    Val* vn = u.And(c.wlen, u.I64(~3ULL));
    c.word = u.ForLoop(
        fn, u.I64(0), vn, u.I64(4), {u.I64(0)}, nullptr, "v",
        [&](Val* vbi, const auto& vp) -> vector<Val*> {
          Val *vr = u.Add(c.base, vbi), *vv = nullptr;
          if (bpv == 0) {
            vv = u.BSwap(u.Load(v4i64, u.b.CreateGEP(u.i64, pay, vr), 1));
          } else {
            Ty* et = IntTy(u, bpv);
            Val* ld = u.Load(llvm::FixedVectorType::get(et, 4),
                             u.PtrAt(et, pay, vr), 1);
            vv = bpv == 8 ? ld : u.b.CreateZExt(ld, v4i64);
          }
          Val* b4 = u.Z64(u.b.CreateBitCast(cmp(vv, av, bv),
                                            llvm::Type::getIntNTy(*u.ctx, 4)));
          return {u.Or(vp[0], u.Shl(b4, vbi))};
        })[0];
    c.bi = vn;
  };
  EmitMaskWordLoop(u, fn, and_m, n, mp, setup, [&](Val* r) {
    Val* v = bpv == 0 ? u.BSwap(u.LoadAt(u.i64, pay, r, 1))
                      : EmitLoadForBpOffset(u, pay, r, bpv, false);
    return cmp(v, a, b);
  });
  return CompilePaxKernel(u, sym);
}

using pax_jit_detail::ColReadKind;

struct CompressedColDesc {
  ColReadKind kind{ColReadKind::kPlain};
  uint8_t width{0};
  bool has_max_abs{false};
  const uint8_t* payload{nullptr};
  int64_t base{0};
  uint32_t safe_n{0};
  const int64_t* dict_vals{nullptr};
  uint64_t max_abs{0};
  CompressedColDesc() = default;
  CompressedColDesc(ColReadKind k, uint8_t w, const uint8_t* p, int64_t b,
                    uint32_t sn, const int64_t* dv = nullptr, bool hma = false,
                    uint64_t ma = 0) noexcept
      : kind(k),
        width(w),
        has_max_abs(hma),
        payload(p),
        base(b),
        safe_n(sn),
        dict_vals(dv),
        max_abs(ma) {}
};

struct CompressedColArg {
  const uint8_t* payload{nullptr};
  int64_t base{0};
  const int64_t* dict{nullptr};
  uint32_t safe_n{0}, pad{0};
};
static_assert(sizeof(CompressedColArg) == 32 &&
              offsetof(CompressedColArg, payload) == 0 &&
              offsetof(CompressedColArg, base) == 8 &&
              offsetof(CompressedColArg, dict) == 16 &&
              offsetof(CompressedColArg, safe_n) == 24);

struct CompressedColIr {
  Val *p, *b, *d, *sn;
};
Val* LoadField(IrUnit& u, llvm::StructType* st, Val* ep, unsigned f, Ty* t,
               unsigned align = 8) {
  return u.Load(t, u.b.CreateStructGEP(st, ep, f), align);
}
llvm::StructType* ColArgStructTy(IrUnit& u) {
  return llvm::StructType::get(*u.ctx, {u.ptr, u.i64, u.ptr, u.i32, u.i32});
}
CompressedColIr LoadColArg(IrUnit& u, llvm::StructType* st, Val* arr,
                           unsigned idx) {
  Val* ep = u.PtrAt(st, arr, u.I64(idx));
  return {.p = LoadField(u, st, ep, 0, u.ptr),
          .b = LoadField(u, st, ep, 1, u.i64),
          .d = LoadField(u, st, ep, 2, u.ptr),
          .sn = u.Z64(LoadField(u, st, ep, 3, u.i32, 4))};
}
inline CompressedColArg MakeColArg(const CompressedColDesc& d) noexcept {
  return {.payload = d.payload,
          .base = d.base,
          .dict = d.dict_vals,
          .safe_n = d.safe_n,
          .pad = 0};
}
inline bool ColNeedsSafeTail(ColReadKind k, uint8_t w) noexcept {
  return (k == ColReadKind::kBitWeave || k == ColReadKind::kDict64)
             ? (w > 0)
             : (k == ColReadKind::kForBp &&
                (w == 3 || w == 5 || w == 6 || w == 7));
}

inline bool Q1FitsInt64(uint32_t n,
                        const array<CompressedColDesc, 4>& d) noexcept {
  if (n == 0) {
    return true;
  }
  if (!std::ranges::all_of(d, [](const auto& x) { return x.has_max_abs; })) {
    return false;
  }
  constexpr i128 kM = std::numeric_limits<int64_t>::max();
  const i128 nn = n, mq = d[0].max_abs, me = d[1].max_abs, md = d[2].max_abs,
             mt = d[3].max_abs;
  if (mq > kM || me > kM || md > kM - 100 || mt > kM - 100) {
    return false;
  }
  const i128 dp = me * (100 + md);
  if (dp > kM) {
    return false;
  }
  const i128 ch = dp * (100 + mt);
  return ch <= kM && mq * nn <= kM && me * nn <= kM && md * nn <= kM &&
         dp * nn <= kM && ch * nn <= kM;
}

Val* EmitReadCompressedValue(IrUnit& u, ColReadKind k, uint32_t w,
                             const CompressedColIr& c, Val* row, bool safe) {
  switch (k) {
    case ColReadKind::kConst:
      return c.b;
    case ColReadKind::kPlain:
      return u.BSwap(u.LoadAt(u.i64, c.p, row, 1, true));
    case ColReadKind::kForBp:
      if (!ColNeedsSafeTail(k, w) || safe) {
        return u.Add(c.b, EmitLoadForBpOffset(u, c.p, row, w, true));
      }
      return u.Add(
          c.b,
          u.IfElse(
              u.Ult(row, c.sn), "fn",
              [&]() { return EmitLoadForBpOffset(u, c.p, row, w, true); },
              [&]() { return EmitLoadForBpOffset(u, c.p, row, w, false); }));
    case ColReadKind::kBitWeave:
      return u.Add(c.b,
                   EmitUnpackMsbWithTail(u, c.p, c.sn, w, row, safe, "bw"));
    case ColReadKind::kDict64:
      return u.LoadAt(u.i64, c.d,
                      EmitUnpackMsbWithTail(u, c.p, c.sn, w, row, safe, "d"), 0,
                      true);
  }
  return u.I64(0);
}

template <typename BodyFn>
vector<Val*> EmitSplitColLoop(IrUnit& u, LFn* fn, bool dense, Val* mp,
                              Val* slim, Val* n, llvm::ArrayRef<Val*> inits,
                              BodyFn&& body) {
  if (dense) {
    auto mid =
        u.ForLoop(fn, u.I64(0), slim, u.I64(1), inits, nullptr, "f",
                  [&](Val* r, const auto& p) { return body(r, p, true); });
    return u.ForLoop(fn, slim, n, u.I64(1), mid, nullptr, "t",
                     [&](Val* r, const auto& p) { return body(r, p, false); });
  }
  auto sparse = [&](Val* sw, Val* ew, llvm::ArrayRef<Val*> iv, bool safe,
                    const char* tag) {
    return u.ForLoop(
        fn, sw, ew, u.I64(1), iv, nullptr, tag,
        [&](Val* wi, const vector<Phi*>& wp) {
          Val *wv = u.LoadAt(u.i64, mp, wi, 0, true), *rb = u.Shl(wi, u.I64(6));
          return u.BitLoop(fn, wv, vector<Val*>(wp.begin(), wp.end()), nullptr,
                           std::string(tag) + "b",
                           [&](Val* tz, const auto& bp) {
                             return body(u.Add(rb, tz), bp, safe);
                           });
        });
  };
  Val* fw = u.LShr(slim, u.I64(6));
  auto mid = sparse(u.I64(0), fw, inits, true, "sf");
  return sparse(fw, u.NWords(n), mid, false, "st");
}

template <size_t N>
Val* EmitColsSafeLimit(IrUnit& u, Val* n, const array<bool, N>& active,
                       const array<Val*, N>& sns) {
  Val* lim = n;
  for (size_t i = 0; i < N; ++i) {
    if (active[i]) {
      lim = u.Sel(u.Ult(lim, sns[i]), lim, sns[i]);
    }
  }
  return lim;
}

struct Q1GroupSlot {
  array<int64_t, 10> sum{};
  uint64_t count{0}, pad{0};
};
struct Q1GroupSlot64 {
  array<int64_t, 5> sum{};
  uint64_t count{0};
};
static_assert(sizeof(Q1GroupSlot) == 96 && sizeof(Q1GroupSlot64) == 48);
using Q1FusedFn = void (*)(const uint64_t*, uint32_t, const CompressedColArg*,
                           void*);

KernelOwnerPtr BuildQ1FusedKernel(ColReadKind qk, array<uint8_t, 6> ws,
                                  bool dense, bool i64m) {
  IrUnit u("pax_q1_fused");
  LFn* fn = u.CreateFn(u.void_ty, {u.ptr, u.i32, u.ptr, u.ptr}, "q1_fused",
                       LFn::ExternalLinkage, {0U, 2U, 3U}, {0U, 2U});
  u.Entry(fn);
  Val *mp = fn->getArg(0), *n = u.Z64(fn->getArg(1)), *ac = fn->getArg(2),
      *slots = fn->getArg(3);
  using CK = ColReadKind;
  const array<CK, 6> ks{
      qk,           CK::kForBp, CK::kBitWeave, CK::kBitWeave, CK::kBitWeave,
      CK::kBitWeave};
  auto* cty = ColArgStructTy(u);
  array<CompressedColIr, 6> c{};
  array<bool, 6> act{};
  array<Val*, 6> sns{};
  for (unsigned i = 0; i < 6; ++i) {
    c[i] = LoadColArg(u, cty, ac, i);
    act[i] = ColNeedsSafeTail(ks[i], ws[i]);
    sns[i] = c[i].sn;
  }
  auto row_fn = [&](Val* row, const auto&, bool safe) -> vector<Val*> {
    Val* rf = EmitUnpackMsbWithTail(u, c[4].p, c[4].sn, ws[4], row, safe, "rf");
    Val* ls = EmitUnpackMsbWithTail(u, c[5].p, c[5].sn, ws[5], row, safe, "ls");
    Val* gid = u.And(u.Or(u.Shl(rf, u.I64(2)), ls), u.I64(15));
    Val* sp = u.PtrByte(slots, u.Mul(gid, u.I64(i64m ? sizeof(Q1GroupSlot64)
                                                     : sizeof(Q1GroupSlot))));
    Ty* aty = i64m ? u.i64 : u.i128;
    array<Val*, 4> v{};
    for (size_t i = 0; i < 4; ++i) {
      Val* x = EmitReadCompressedValue(u, ks[i], ws[i], c[i], row, safe);
      v[i] = i64m ? x : u.S128(x);
    }
    Val* c100 = llvm::ConstantInt::get(aty, 100);
    Val* dp = u.Mul(v[1], u.Sub(c100, v[2]));
    const array<Val*, 5> ds{v[0], v[1], dp, u.Mul(dp, u.Add(c100, v[3])), v[2]};
    const uint64_t stride = i64m ? 8 : 16;
    for (size_t fi = 0; fi < 5; ++fi) {
      Val* fp = u.PtrByte(sp, u.I64(fi * stride));
      u.b.CreateStore(u.Add(u.Load(aty, fp, 8), ds[fi]), fp)
          ->setAlignment(llvm::Align(8));
    }
    Val* cp = u.PtrByte(sp, u.I64(5 * stride));
    u.Store(u.Add(u.Load(u.i64, cp), u.I64(1)), cp);
    return {};
  };
  (void)EmitSplitColLoop(u, fn, dense, mp, EmitColsSafeLimit(u, n, act, sns), n,
                         {}, row_fn);
  u.b.CreateRetVoid();
  return CompilePaxKernel(u, "q1_fused");
}

bool PrepareCompressedCol(const RegionSlice& reg, CompressedColDesc* d,
                          array<int64_t, 64>* dbuf) noexcept {
  *d = {};
  auto set_max = [&](int64_t base, uint64_t mo) {
    const i128 hi = i128{base} + static_cast<i128>(mo);
    if (hi <= std::numeric_limits<int64_t>::max()) {
      d->max_abs =
          std::max(AbsI64ToU64(base), AbsI64ToU64(static_cast<int64_t>(hi)));
      d->has_max_abs = true;
    }
  };
  const uint32_t n = reg.rows;
  using CK = ColReadKind;
  if (reg.scheme == Scheme::kConst && reg.Size() >= 8) {
    const int64_t v = ReadBE64S(reg.begin);
    *d = {CK::kConst, 0, nullptr, v, n, nullptr, true, AbsI64ToU64(v)};
    return true;
  }
  if (reg.scheme == Scheme::kPlain &&
      reg.Size() >= static_cast<size_t>(n) * 8) {
    *d = {CK::kPlain, 8, reg.U8(), 0, n};
    return true;
  }
  if (reg.scheme == Scheme::kForBp && reg.param >= 1 && reg.param <= 8 &&
      reg.Size() >= 8 + (static_cast<size_t>(n) * reg.param)) {
    const auto w = static_cast<uint8_t>(reg.param);
    const uint32_t sn = (ColNeedsSafeTail(CK::kForBp, w) && n > 0) ? n - 1 : n;
    *d = {CK::kForBp, w, reg.U8(8), ReadBE64S(reg.begin), sn};
    if (w <= 7) {
      set_max(d->base, MaskBits(w * 8U));
    }
    return true;
  }
  BitWeaveHdr h;
  if (ParseBitWeave(reg, &h, true)) {
    *d = {CK::kBitWeave, h.w, h.pay, h.base,
          SafeBitUnpackCount(h.pay_len, n, h.w)};
    set_max(h.base, MaskBits(h.w));
    return true;
  }
  if (IsDictScheme(reg.scheme)) {
    const auto pd = ParseDictHdr(reg, 8);
    if (!pd.valid || pd.ncodes == 0 || pd.ncodes > 64 || pd.cw > 56 ||
        dbuf == nullptr) {
      return false;
    }
    dbuf->fill(0);
    uint64_t ma = 0;
    for (uint16_t c = 0; c < pd.ncodes; ++c) {
      const int64_t dv = ReadBE64S(pd.dict + (static_cast<size_t>(c) * 8));
      (*dbuf)[c] = dv;
      ma = std::max(ma, AbsI64ToU64(dv));
    }
    *d = {CK::kDict64,
          pd.cw,
          pd.codes,
          0,
          SafeBitUnpackCount(pd.codes_bytes, n, pd.cw),
          dbuf->data(),
          true,
          ma};
    return true;
  }
  return false;
}

#endif  // TINYLAMB_HAS_LLVM

uint32_t PruneEmptyMask(uint64_t* mw, uint32_t nw, PaxJitStats* st,
                        bool count) noexcept {
  std::memset(mw, 0, nw * sizeof(uint64_t));
  if (count && st != nullptr) {
    ++st->rgs_pruned_empty;
  }
  return 0;
}

uint32_t PruneFullMask(uint64_t* mw, uint32_t n, uint32_t nw, bool and_m,
                       PaxJitStats* st, bool count) noexcept {
  if (count && st != nullptr) {
    ++st->rgs_pruned_full;
  }
  if (!and_m) {
    FillAllOnesMask(mw, n);
    return n;
  }
  return PopcountMaskWords(mw, nw);
}

inline bool DoubleMatches(const PaxDoubleRangePred& p, double v) noexcept {
  return (!p.has_lo || (p.lo_inclusive ? v >= p.lo : v > p.lo)) &&
         (!p.has_hi || (p.hi_inclusive ? v <= p.hi : v < p.hi));
}

template <typename Fn>
uint32_t EvalMaskWords(uint32_t n, bool and_m, uint64_t* mw, Fn&& pred) {
  uint32_t alive = 0;
  for (uint32_t wi = 0, nw = NumWords(n); wi < nw; ++wi) {
    const uint32_t base = wi * 64, wlen = std::min<uint32_t>(64, n - base);
    uint64_t cur = and_m ? mw[wi] : MaskBits(wlen), out = 0;
    while (cur != 0) {
      const auto b = static_cast<uint32_t>(std::countr_zero(cur));
      cur &= cur - 1;
      if (b < wlen && pred(base + b)) {
        out |= uint64_t{1} << b;
      }
    }
    mw[wi] = out;
    alive += static_cast<uint32_t>(std::popcount(out));
  }
  return alive;
}

template <typename Fn>
void ForEachMaskSetBit(uint32_t n, const uint64_t* mw, Fn&& fn) {
  for (uint32_t wi = 0, nw = NumWords(n); wi < nw; ++wi) {
    uint64_t w = mw[wi];
    const uint32_t base = wi * 64;
    while (w != 0) {
      const auto b = static_cast<uint32_t>(std::countr_zero(w));
      w &= w - 1;
      fn(base + b);
    }
  }
}

#ifdef TINYLAMB_HAS_LLVM

constexpr std::array<double, 19> kAlpPow10 = {
    1e0,  1e1,  1e2,  1e3,  1e4,  1e5,  1e6,  1e7,  1e8,  1e9,
    1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18,
};

struct ParsedAlpRegion {
  uint8_t exp{0};
  Scheme backend{Scheme::kPlain};
  RegionSlice inner;
  bool valid{false};
};

ParsedAlpRegion ParseZeroExcAlp(const RegionSlice& reg) noexcept {
  ParsedAlpRegion out;
  if (reg.scheme != Scheme::kAlp || reg.Size() < 4) {
    return out;
  }
  const auto exp = static_cast<uint8_t>(reg.begin[0]);
  const auto bk = static_cast<Scheme>(static_cast<uint8_t>(reg.begin[1]));
  if (exp > 18 || ReadBE16(reg.begin + 2) != 0 ||
      (bk != Scheme::kBitWeave && bk != Scheme::kDict &&
       bk != Scheme::kConst)) {
    return out;
  }
  return {.exp = exp,
          .backend = bk,
          .inner = {.begin = reg.begin + 4,
                    .end = reg.end,
                    .scheme = bk,
                    .param = 0,
                    .rows = reg.rows},
          .valid = true};
}

bool ScaleAlpBound(bool has, double bound, bool inc, double factor, bool is_lo,
                   int64_t* out_m, bool* out_empty) noexcept {
  if (!has) {
    return true;
  }
  const double inf = std::numeric_limits<double>::infinity();
  if ((is_lo && bound == inf) || (!is_lo && bound == -inf)) {
    *out_empty = true;
    return true;
  }
  if ((is_lo && bound == -inf) || (!is_lo && bound == inf)) {
    return true;
  }
  const double scaled = bound * factor;
  if (!std::isfinite(scaled) || std::abs(scaled) > 4.5e15) {
    return false;
  }
  int64_t m = is_lo ? (static_cast<int64_t>(std::floor(scaled)) - 2)
                    : (static_cast<int64_t>(std::ceil(scaled)) + 2);
  auto ok = [&](int64_t c) {
    const double v = static_cast<double>(c) / factor;
    return is_lo ? (inc ? v >= bound : v > bound)
                 : (inc ? v <= bound : v < bound);
  };
  for (int g = 0; !ok(m) && g < 8; ++g) {
    m += is_lo ? 1 : -1;
  }
  if (!ok(m)) {
    return false;
  }
  *out_m = m;
  return true;
}

bool DoubleRangeToAlpMantissaRange(const PaxDoubleRangePred& p, uint8_t exp,
                                   ClosedRange* out) noexcept {
  if ((p.has_lo && std::isnan(p.lo)) || (p.has_hi && std::isnan(p.hi))) {
    out->empty = true;
    return true;
  }
  int64_t lo = std::numeric_limits<int64_t>::min(),
          hi = std::numeric_limits<int64_t>::max();
  bool empty = false;
  if (!ScaleAlpBound(p.has_lo, p.lo, p.lo_inclusive, kAlpPow10[exp], true, &lo,
                     &empty) ||
      !ScaleAlpBound(p.has_hi, p.hi, p.hi_inclusive, kAlpPow10[exp], false, &hi,
                     &empty)) {
    return false;
  }
  *out = {.lo = lo, .hi = hi, .empty = empty || lo > hi};
  return true;
}

std::optional<uint32_t> EvalDict64Mask(const DictHdr& pd, uint32_t n,
                                       Scheme tel_s, Op op, uint64_t pass_mask,
                                       bool check_all, bool and_m, uint64_t* mw,
                                       PaxJitStats* st, bool standalone) {
  const uint32_t nw = NumWords(n);
  if (pass_mask == 0) {
    return PruneEmptyMask(mw, nw, st, standalone);
  }
  if (check_all && pass_mask == MaskBits(pd.ncodes)) {
    RecordDirectCompressed(st, tel_s, op, standalone);
    return PruneFullMask(mw, n, nw, and_m, st, false);
  }
  if (auto fn = GetCachedPaxKernel<Dict64MaskFn>(
          kTagDict64, (pd.cw << 1U) | (and_m ? 1U : 0U), &st->compile_ms,
          [cw = pd.cw, and_m]() {
            return BuildBitPackedMaskKernel(false, cw, and_m);
          })) {
    RecordDirectCompressed(st, tel_s, op, standalone);
    return fn(pd.codes, n, SafeBitUnpackCount(pd.codes_bytes, n, pd.cw),
              pass_mask, mw);
  }
  return std::nullopt;
}

template <typename RunFn>
std::optional<uint32_t> EvalProjectedMask(int proj, uint32_t n, uint32_t nw,
                                          bool and_m, uint64_t* mw,
                                          PaxJitStats* st, bool standalone,
                                          RunFn&& run) {
  if (proj == 0) {
    return PruneEmptyMask(mw, nw, st, standalone);
  }
  if (proj == 1) {
    return PruneFullMask(mw, n, nw, and_m, st, standalone);
  }
  if (proj == 2) {
    return run();
  }
  return std::nullopt;
}

optional<uint32_t> TryFilterDirectIntEncoded(const RegionSlice& reg,
                                             Scheme tel_s, Op op,
                                             const ClosedRange& mr, bool and_m,
                                             bool const_as_direct, uint64_t* mw,
                                             PaxJitStats* st, bool standalone,
                                             bool allow_linear = false) {
  const uint32_t n = reg.rows, nw = NumWords(n);
  if (mr.empty) {
    return PruneEmptyMask(mw, nw, st, standalone);
  }
  if (reg.scheme == Scheme::kConst && reg.Size() >= 8) {
    const int64_t v = ReadBE64S(reg.begin);
    if (v < mr.lo || v > mr.hi) {
      return PruneEmptyMask(mw, nw, st, standalone);
    }
    if (const_as_direct) {
      RecordDirectCompressed(st, tel_s, op, standalone);
    }
    return PruneFullMask(mw, n, nw, and_m, st, !const_as_direct && standalone);
  }
  const uint32_t am = and_m ? 1U : 0U;
  BitWeaveHdr bw;
  if (ParseBitWeave(reg, &bw)) {
    uint64_t ulo = 0, uhi = 0;
    const int p = ProjectRangeToOffset(mr, bw.base, MaskBits(bw.w), &ulo, &uhi);
    return EvalProjectedMask(
        p, n, nw, and_m, mw, st, standalone, [&]() -> optional<uint32_t> {
          if (auto fn = GetCachedPaxKernel<BitWeaveMaskFn>(
                  kTagBitWeave, (bw.w << 1U) | am, &st->compile_ms,
                  [w = bw.w, and_m]() {
                    return BuildBitPackedMaskKernel(true, w, and_m);
                  })) {
            RecordDirectCompressed(st, tel_s, op, standalone);
            return fn(bw.pay, n, SafeBitUnpackCount(bw.pay_len, n, bw.w), ulo,
                      uhi - ulo, mw);
          }
          return std::nullopt;
        });
  }
  if (IsDictScheme(reg.scheme)) {
    const auto pd = ParseDictHdr(reg, 8);
    if (pd.valid && pd.ncodes > 0 && pd.ncodes <= 64 && pd.cw >= 1 &&
        pd.cw <= 56) {
      uint64_t pm = 0;
      for (uint16_t c = 0; c < pd.ncodes; ++c) {
        const int64_t m = ReadBE64S(pd.dict + (static_cast<size_t>(c) * 8));
        if (m >= mr.lo && m <= mr.hi) {
          pm |= uint64_t{1} << c;
        }
      }
      return EvalDict64Mask(pd, n, tel_s, op, pm, false, and_m, mw, st,
                            standalone);
    }
  }
  auto run_lin = [&](uint32_t bpv, const uint8_t* ptr, uint64_t a,
                     uint64_t b) -> optional<uint32_t> {
    if (auto fn = GetCachedPaxKernel<LinearMaskFn>(
            kTagLinear, (bpv << 1U) | am, &st->compile_ms,
            [bpv, and_m]() { return BuildLinearMaskKernel(bpv, and_m); })) {
      RecordDirectCompressed(st, tel_s, op, standalone);
      return fn(ptr, n, a, b, mw);
    }
    return std::nullopt;
  };
  if (allow_linear && reg.scheme == Scheme::kForBp && reg.param >= 1 &&
      reg.param <= 8 &&
      reg.Size() >= 8 + (static_cast<size_t>(n) * reg.param)) {
    uint64_t ulo = 0, uhi = 0;
    const int p = ProjectRangeToOffset(mr, ReadBE64S(reg.begin),
                                       MaskBits(8U * reg.param), &ulo, &uhi);
    return EvalProjectedMask(p, n, nw, and_m, mw, st, standalone, [&]() {
      return run_lin(reg.param, reg.U8(8), ulo, uhi - ulo);
    });
  }
  if (allow_linear && reg.scheme == Scheme::kPlain &&
      reg.Size() >= static_cast<size_t>(n) * 8) {
    return run_lin(0, reg.U8(), static_cast<uint64_t>(mr.lo),
                   static_cast<uint64_t>(mr.hi));
  }
  return std::nullopt;
}

using AlpDoubleAggFn = double (*)(const uint64_t*, uint32_t,
                                  const CompressedColArg*, const double*,
                                  double, double);

KernelOwnerPtr BuildAlpDoubleAggKernel(AggShape shape, array<ColReadKind, 3> ks,
                                       array<uint8_t, 3> ws, bool dense) {
  IrUnit u("pax_alp_dagg");
  LFn* fn =
      u.CreateFn(u.f64, {u.ptr, u.i32, u.ptr, u.ptr, u.f64, u.f64}, "alp_dagg",
                 LFn::ExternalLinkage, {0U, 2U, 3U}, {0U, 2U, 3U});
  u.Entry(fn);
  Val *mp = fn->getArg(0), *n = u.Z64(fn->getArg(1)), *ac = fn->getArg(2),
      *af = fn->getArg(3), *k0 = fn->getArg(4), *k1 = fn->getArg(5);
  const bool c1 = shape != AggShape::kSingleCol,
             c2 = shape == AggShape::kMulConstMinusColMulConstPlusCol;
  const array<bool, 3> act{true, c1, c2};
  auto* cty = ColArgStructTy(u);
  array<CompressedColIr, 3> cols{};
  array<Val*, 3> fs{}, sns{};
  array<bool, 3> tail{};
  for (unsigned i = 0; i < 3; ++i) {
    if (act[i]) {
      cols[i] = LoadColArg(u, cty, ac, i);
      fs[i] = u.LoadAt(u.f64, af, u.I64(i), 8, true);
      tail[i] = ColNeedsSafeTail(ks[i], ws[i]);
      sns[i] = cols[i].sn;
    }
  }
  auto sk = [&](Val* k, Val* f) {
    return u.S128(u.b.CreateFPToSI(u.b.CreateFMul(k, f), u.i64));
  };
  Val *k0s = c2 ? sk(k0, fs[1]) : nullptr, *k1s = c2 ? sk(k1, fs[2]) : nullptr;
  auto acc_fn = [&](Val* row, const auto& a, bool safe) -> vector<Val*> {
    auto r = [&](size_t i) {
      return u.S128(
          EmitReadCompressedValue(u, ks[i], ws[i], cols[i], row, safe));
    };
    Val* m0 = r(0);
    if (shape == AggShape::kSingleCol) {
      return {u.Add(a[0], m0), a[1]};
    }
    Val* m1 = r(1);
    if (shape == AggShape::kMulTwoCols) {
      return {u.Add(a[0], u.Mul(m0, m1)), a[1]};
    }
    if (shape == AggShape::kMulConstMinusCol) {
      return {u.Add(a[0], m0), u.Add(a[1], u.Mul(m0, m1))};
    }
    return {u.Add(a[0], u.Mul(u.Mul(m0, u.Sub(k0s, m1)), u.Add(k1s, r(2)))),
            a[1]};
  };
  Val* z = llvm::ConstantInt::get(u.i128, 0);
  auto fin = EmitSplitColLoop(
      u, fn, dense, mp, EmitColsSafeLimit(u, n, tail, sns), n, {z, z}, acc_fn);
  Val *f0 = u.b.CreateSIToFP(fin[0], u.f64),
      *f01 = c1 ? u.b.CreateFMul(fs[0], fs[1]) : nullptr;
  Val* res = nullptr;
  if (shape == AggShape::kMulConstMinusCol) {
    res = u.b.CreateFSub(u.b.CreateFMul(k0, u.b.CreateFDiv(f0, fs[0])),
                         u.b.CreateFDiv(u.b.CreateSIToFP(fin[1], u.f64), f01));
  } else {
    Val* den =
        shape == AggShape::kSingleCol
            ? fs[0]
            : (shape == AggShape::kMulTwoCols ? f01
                                              : u.b.CreateFMul(f01, fs[2]));
    res = u.b.CreateFDiv(f0, den);
  }
  u.b.CreateRet(res);
  return CompilePaxKernel(u, "alp_dagg");
}

struct Q6ColArg {
  const uint8_t* payload{nullptr};
  uint64_t u_lo{0}, u_span{0};
  int64_t base{0};
  uint32_t safe_n{0}, pad{0};
};
static_assert(sizeof(Q6ColArg) == 40 && offsetof(Q6ColArg, payload) == 0 &&
              offsetof(Q6ColArg, u_lo) == 8 &&
              offsetof(Q6ColArg, u_span) == 16 &&
              offsetof(Q6ColArg, base) == 24 &&
              offsetof(Q6ColArg, safe_n) == 32);
using FusedQ6BitWeaveFn = double (*)(uint32_t, const Q6ColArg*, double,
                                     uint64_t*);

KernelOwnerPtr BuildFusedQ6Kernel(array<uint8_t, 4> ws, bool sd_all) {
  IrUnit u("pax_fused_q6");
  LFn* fn = u.CreateFn(u.f64, {u.i32, u.ptr, u.f64, u.ptr}, "fused_q6",
                       LFn::ExternalLinkage, {1U, 3U}, {1U});
  u.Entry(fn);
  Val *n = u.Z64(fn->getArg(0)), *ac = fn->getArg(1), *inv = fn->getArg(2),
      *oc = fn->getArg(3);
  auto* qty =
      llvm::StructType::get(*u.ctx, {u.ptr, u.i64, u.i64, u.i64, u.i32, u.i32});
  struct Ir {
    Val *p, *ulo, *usp, *base, *sn;
  };
  array<Ir, 4> c{};
  const array<bool, 4> act{!sd_all, true, true, true};
  array<Val*, 4> sns{};
  for (unsigned i = 0; i < 4; ++i) {
    if (act[i]) {
      Val* ep = u.PtrAt(qty, ac, u.I64(i));
      c[i] = {.p = LoadField(u, qty, ep, 0, u.ptr),
              .ulo = LoadField(u, qty, ep, 1, u.i64),
              .usp = LoadField(u, qty, ep, 2, u.i64),
              .base = LoadField(u, qty, ep, 3, u.i64),
              .sn = u.Z64(LoadField(u, qty, ep, 4, u.i32, 4))};
      sns[i] = c[i].sn;
    }
  }
  auto body = [&](Val* row, const auto& a, bool safe) -> vector<Val*> {
    auto *hit = u.BB(fn, "hit"), *latch = u.BB(fn, "lat");
    llvm::SmallVector<BB*, 3> misses;
    Val* d0_off = nullptr;
    for (size_t i = sd_all ? 1 : 0; i < 3; ++i) {
      Val* off = EmitUnpackMsbWithTail(u, c[i].p, c[i].sn, ws[i], row, safe);
      if (i == 1) {
        d0_off = off;
      }
      misses.push_back(u.b.GetInsertBlock());
      BB* next = i == 2 ? hit : u.BB(fn, "c");
      u.b.CreateCondBr(u.InRangeU(off, c[i].ulo, c[i].usp), next, latch);
      u.b.SetInsertPoint(next);
    }
    Val* ext = u.Add(
        c[3].base, EmitUnpackMsbWithTail(u, c[3].p, c[3].sn, ws[3], row, safe));
    Val* prod = u.Mul(u.S128(ext), u.S128(u.Add(c[1].base, d0_off)));
    BB* hf = u.b.GetInsertBlock();
    Val *hc = u.Add(a[0], u.I64(1)), *ha = u.Add(a[1], prod);
    u.b.CreateBr(latch);
    u.b.SetInsertPoint(latch);
    const auto np = static_cast<unsigned>(misses.size() + 1);
    auto *nc = u.b.CreatePHI(u.i64, np), *na = u.b.CreatePHI(u.i128, np);
    for (BB* mb : misses) {
      nc->addIncoming(a[0], mb);
      na->addIncoming(a[1], mb);
    }
    nc->addIncoming(hc, hf);
    na->addIncoming(ha, hf);
    return {nc, na};
  };
  auto fin =
      EmitSplitColLoop(u, fn, true, nullptr, EmitColsSafeLimit(u, n, act, sns),
                       n, {u.I64(0), llvm::ConstantInt::get(u.i128, 0)}, body);
  u.Store(fin[0], oc);
  u.b.CreateRet(u.b.CreateFMul(u.b.CreateSIToFP(fin[1], u.f64), inv));
  return CompilePaxKernel(u, "fused_q6");
}

#endif  // TINYLAMB_HAS_LLVM

template <typename T>
T ReadLE(const uint8_t* p) noexcept {
  T v{};
  std::memcpy(&v, p, sizeof(T));
  if constexpr (sizeof(T) == 2) {
    v = le16toh(v);
  } else {
    v = le32toh(v);
  }
  return v;
}

constexpr bool IsUnsupportedNativeTypeTag(uint8_t vt) noexcept {
  return vt == static_cast<uint8_t>(ValueType::kStruct) ||
         vt == static_cast<uint8_t>(ValueType::kArray) ||
         vt == static_cast<uint8_t>(ValueType::kNumeric);
}

bool ExtractNativeSubRegionSlices(const PaxNativeColBlockRef& ref,
                                  uint32_t expected_rows,
                                  std::vector<RegionSlice>* out) {
  out->clear();
  if (ref.owned_block != nullptr) {
    const auto& blk = *ref.owned_block;
    if (IsUnsupportedNativeTypeTag(static_cast<uint8_t>(blk.type)) ||
        blk.total_rows != expected_rows) {
      return false;
    }
    out->reserve(blk.subs.size());
    for (const auto& s : blk.subs) {
      const char* p = s.bytes.empty() ? nullptr : s.bytes.data();
      out->push_back({p, p != nullptr ? p + s.bytes.size() : nullptr, s.scheme,
                      s.param, s.row_count});
    }
    return true;
  }
  const auto raw = ref.raw_bytes;
  if (raw.size() < 8 || raw[0] != 1U || IsUnsupportedNativeTypeTag(raw[1]) ||
      ReadLE<uint32_t>(raw.data() + 4) != expected_rows) {
    return false;
  }
  const auto sub_count = ReadLE<uint16_t>(raw.data() + 2);
  size_t pos = 8;
  uint64_t sum_rows = 0;
  out->reserve(sub_count);
  for (uint16_t s = 0; s < sub_count; ++s) {
    if (pos + 13 > raw.size()) {
      return false;
    }
    const uint8_t sr = raw[pos];
    const auto param = ReadLE<uint32_t>(raw.data() + pos + 1),
               rc = ReadLE<uint32_t>(raw.data() + pos + 5),
               blen = ReadLE<uint32_t>(raw.data() + pos + 9);
    pos += 13;
    if (sr >= kPaxSchemeCount || rc > PaxChunk::kRowGroupSize ||
        blen > raw.size() - pos) {
      return false;
    }
    const auto* bp = reinterpret_cast<const char*>(raw.data() + pos);
    out->push_back({bp, bp + blen, static_cast<Scheme>(sr), param, rc});
    pos += blen;
    sum_rows += rc;
  }
  return pos == raw.size() && sum_rows == expected_rows;
}

template <typename PredFn>
uint32_t DecodeNumericSliceMask(const RegionSlice& reg, Op op, bool as_jit,
                                bool and_m, uint64_t* mw, PaxJitStats* st,
                                int64_t* opt_out, bool* opt_flag,
                                bool standalone, PredFn&& pred) {
  const uint32_t n = reg.rows;
  const uint64_t bytes = static_cast<uint64_t>(n) * sizeof(int64_t);
  if (!as_jit) {
    RecordFallbackDecomp(st, reg.scheme, op, n, bytes);
  }
  std::array<int64_t, PaxChunk::kRowGroupSize> sbuf{};
  std::vector<int64_t> hbuf;
  const bool use_opt = opt_out != nullptr && opt_flag != nullptr;
  int64_t* buf =
      use_opt ? opt_out
              : (n > PaxChunk::kRowGroupSize ? (hbuf.assign(n, 0), hbuf.data())
                                             : sbuf.data());
  if (!DecodePaxSubRegionNumeric(reg.begin, reg.Size(), reg.scheme, reg.param,
                                 n, buf)) {
    return PruneEmptyMask(mw, NumWords(n), st, false);
  }
  if (use_opt) {
    *opt_flag = true;
  }
  if (as_jit) {
    RecordDecompressedJit(st, reg.scheme, op, n, bytes, standalone);
  }
  return EvalMaskWords(n, and_m, mw, [&](uint32_t i) { return pred(buf[i]); });
}

uint32_t FilterMaskIntSlice(const RegionSlice& reg, const ClosedRange& r,
                            bool and_m, uint64_t* mw, PaxJitStats* st,
                            bool standalone = false) {
  const uint32_t n = reg.rows;
  if (n == 0 || r.empty) {
    return PruneEmptyMask(mw, NumWords(n), st, standalone && r.empty);
  }
  bool as_jit = false;
#ifdef TINYLAMB_HAS_LLVM
  if (auto res =
          TryFilterDirectIntEncoded(reg, reg.scheme, Op::kFilterIntMask, r,
                                    and_m, true, mw, st, standalone, true)) {
    return *res;
  }
  as_jit = n <= PaxChunk::kRowGroupSize && reg.begin != nullptr;
#endif
  return DecodeNumericSliceMask(
      reg, Op::kFilterIntMask, as_jit, and_m, mw, st, nullptr, nullptr,
      standalone, [&](int64_t v) { return v >= r.lo && v <= r.hi; });
}

uint32_t FilterMaskDoubleSlice(const RegionSlice& reg,
                               const PaxDoubleRangePred& p, bool and_m,
                               uint64_t* mw, PaxJitStats* st,
                               int64_t* dec_out = nullptr,
                               bool* did_dec = nullptr,
                               bool standalone = false) {
  const uint32_t n = reg.rows, nw = NumWords(n);
  if (n == 0) {
    return 0;
  }
  auto dpred = [&](int64_t raw) {
    return DoubleMatches(p, std::bit_cast<double>(raw));
  };
  if (dec_out != nullptr && did_dec != nullptr && *did_dec) {
    return EvalMaskWords(n, and_m, mw,
                         [&](uint32_t i) { return dpred(dec_out[i]); });
  }
  if (reg.scheme == Scheme::kConst && reg.Size() >= 8) {
    return dpred(ReadBE64S(reg.begin))
               ? PruneFullMask(mw, n, nw, and_m, st, standalone)
               : PruneEmptyMask(mw, nw, st, standalone);
  }
  bool as_jit = false;
#ifdef TINYLAMB_HAS_LLVM
  ClosedRange mr;
  if (const auto alp = ParseZeroExcAlp(reg);
      alp.valid && DoubleRangeToAlpMantissaRange(p, alp.exp, &mr)) {
    if (auto res = TryFilterDirectIntEncoded(alp.inner, reg.scheme,
                                             Op::kFilterDoubleMask, mr, and_m,
                                             false, mw, st, standalone)) {
      return *res;
    }
  }
  as_jit = n <= PaxChunk::kRowGroupSize && reg.begin != nullptr;
#endif
  return DecodeNumericSliceMask(reg, Op::kFilterDoubleMask, as_jit, and_m, mw,
                                st, dec_out, did_dec, standalone, dpred);
}

uint32_t FilterMaskVarcharSlice(const RegionSlice& reg,
                                const PaxVarcharInPred& pred, bool and_m,
                                uint64_t* mw, PaxJitStats* st,
                                bool standalone = false) {
  const uint32_t n = reg.rows, nw = NumWords(n);
  if (n == 0 || pred.values.empty()) {
    return PruneEmptyMask(mw, nw, st, standalone && pred.values.empty());
  }
  bool as_jit = false;
#ifdef TINYLAMB_HAS_LLVM
  if (IsDictScheme(reg.scheme)) {
    const auto pd = ParseVarcharDict(reg);
    if (pd.valid && pd.ncodes > 0 && pd.ncodes <= 64 && pd.cw >= 1 &&
        pd.cw <= 56) {
      uint64_t pm = 0;
      for (uint16_t c = 0; c < pd.ncodes; ++c) {
        if (AnyEq(pd.entries[c], pred.values)) {
          pm |= uint64_t{1} << c;
        }
      }
      if (auto res = EvalDict64Mask(pd, n, reg.scheme, Op::kFilterVarcharInMask,
                                    pm, true, and_m, mw, st, standalone)) {
        return *res;
      }
    }
  }
  if (reg.scheme == Scheme::kConst && reg.Size() >= 4) {
    const uint32_t len = ReadBE32(reg.begin);
    if (reg.Size() >= 4 + static_cast<size_t>(len)) {
      if (!AnyEq(std::string_view(reg.begin + 4, len), pred.values)) {
        return PruneEmptyMask(mw, nw, st, standalone);
      }
      RecordDirectCompressed(st, reg.scheme, Op::kFilterVarcharInMask,
                             standalone);
      return PruneFullMask(mw, n, nw, and_m, st, false);
    }
  }
  as_jit = reg.begin != nullptr;
#endif
  uint32_t alive = 0;
  uint64_t db = 0;
  if (!MatchPaxSubRegionVarcharIn(reg.begin, reg.Size(), reg.scheme, reg.param,
                                  n, pred.values.data(), pred.values.size(),
                                  and_m, mw, &alive, &db) &&
      as_jit) {
    alive = PruneEmptyMask(mw, nw, st, false);
  }
  RecordDecompStat(st, reg.scheme, Op::kFilterVarcharInMask,
                   as_jit ? DecompStatMode::kDecomp : DecompStatMode::kFallback,
                   n, db, as_jit && standalone, true);
  return alive;
}

template <typename SliceFn, typename FallbackFn>
uint32_t EvalChunkColMask(const PaxChunk& chunk, uint32_t g, slot_t col,
                          uint64_t* mw, SliceFn&& slice_fn,
                          FallbackFn&& fb_fn) {
  const uint32_t n = chunk.GetFooter().row_counts[g];
  bool trunc = false;
  const uint8_t* nb =
      chunk.CellHasNull(g, col) ? chunk.CellNullBits(g, col, &trunc) : nullptr;
  const uint32_t alive =
      !trunc ? slice_fn(GetRegionSlice(chunk, g, col)) : fb_fn(n);
  return (nb != nullptr && alive > 0U) ? ApplyCellNonNullMask(n, nb, mw)
                                       : alive;
}

template <typename PredFn>
uint32_t EvalChunkNumericFallback(const PaxChunk& chunk, uint32_t g, slot_t col,
                                  Op op, uint32_t nr, bool and_m, uint64_t* mw,
                                  PaxJitStats* st, std::vector<int64_t>* fb,
                                  PredFn&& pred) {
  RecordFallbackDecomp(st, GetRegionSlice(chunk, g, col).scheme, op, nr,
                       static_cast<uint64_t>(nr) * sizeof(int64_t));
  fb->resize(nr);
  chunk.DecodeInt64ColumnRg(col, g, fb->data());
  return EvalMaskWords(nr, and_m, mw, [&](uint32_t i) {
    return !chunk.IsCellNull(g, col, i) && pred((*fb)[i]);
  });
}

uint32_t EvalChunkIntMask(const PaxChunk& chunk, uint32_t g,
                          const PaxIntRangePred& p, const ClosedRange& r,
                          bool and_m, uint64_t* mw, PaxJitStats* st,
                          std::vector<int64_t>* fb) {
  const uint32_t n = chunk.GetFooter().row_counts[g], nw = NumWords(n);
  const int zm = (n == 0 || r.empty) ? 0 : ClassifyZoneMap(chunk, g, p.col, r);
  if (zm == 0) {
    return PruneEmptyMask(mw, nw, st, false);
  }
  if (zm == 1) {
    return PruneFullMask(mw, n, nw, and_m, st, false);
  }
  return EvalChunkColMask(
      chunk, g, p.col, mw,
      [&](const RegionSlice& reg) {
        return FilterMaskIntSlice(reg, r, and_m, mw, st);
      },
      [&](uint32_t nr) {
        return EvalChunkNumericFallback(
            chunk, g, p.col, Op::kFilterIntMask, nr, and_m, mw, st, fb,
            [&](int64_t v) { return v >= r.lo && v <= r.hi; });
      });
}

[[maybe_unused]] uint32_t EvalChunkDoubleMask(const PaxChunk& chunk, uint32_t g,
                                              const PaxDoubleRangePred& p,
                                              bool and_m, uint64_t* mw,
                                              PaxJitStats* st,
                                              std::vector<int64_t>* fb) {
  return EvalChunkColMask(
      chunk, g, p.col, mw,
      [&](const RegionSlice& reg) {
        return FilterMaskDoubleSlice(reg, p, and_m, mw, st);
      },
      [&](uint32_t nr) {
        return EvalChunkNumericFallback(
            chunk, g, p.col, Op::kFilterDoubleMask, nr, and_m, mw, st, fb,
            [&](int64_t raw) {
              return DoubleMatches(p, std::bit_cast<double>(raw));
            });
      });
}

uint32_t EvalChunkVarcharInMask(const PaxChunk& chunk, uint32_t g,
                                const PaxVarcharInPred& p, bool and_m,
                                uint64_t* mw, PaxJitStats* st) {
  const uint32_t n = chunk.GetFooter().row_counts[g];
  if (p.values.empty()) {
    return PruneEmptyMask(mw, NumWords(n), st, false);
  }
  return EvalChunkColMask(
      chunk, g, p.col, mw,
      [&](const RegionSlice& reg) {
        return FilterMaskVarcharSlice(reg, p, and_m, mw, st);
      },
      [&](uint32_t nr) {
        ++st->rgs_fallback;
        return EvalMaskWords(nr, and_m, mw, [&](uint32_t i) {
          const Value v = chunk.ReadVarcharCellRg(p.col, g, i);
          return !v.IsNull() &&
                 (v.type == ValueType::kVarChar ||
                  v.type == ValueType::kBytes) &&
                 AnyEq(v.value.varchar_value, p.values);
        });
      });
}

bool InitFilterPreds(std::span<const PaxIntRangePred> ip,
                     std::span<const PaxVarcharInPred> sp, uint64_t total_rgs,
                     std::vector<ClosedRange>* nr, PaxJitStats* st,
                     bool check_strs) {
  nr->clear();
  nr->reserve(ip.size());
  for (const auto& p : ip) {
    nr->push_back(NormalizeRange(p));
    if (nr->back().empty) {
      st->rgs_pruned_empty = total_rgs;
      return false;
    }
  }
  if (check_strs &&
      std::ranges::any_of(sp, [](const auto& s) { return s.values.empty(); })) {
    st->rgs_pruned_empty = total_rgs;
    return false;
  }
  return true;
}

template <typename InitFn, typename StepFn>
Status RunAtomicWork(size_t nworkers, uint32_t total, InitFn&& init_fn,
                     StepFn&& step_fn) {
  alignas(64) std::atomic<uint32_t> next{0};
  auto run = [&](size_t wid) {
    auto state = init_fn(wid);
    for (uint32_t id = next.fetch_add(1U, std::memory_order_relaxed);
         id < total; id = next.fetch_add(1U, std::memory_order_relaxed)) {
      step_fn(wid, state, id);
    }
  };
  return RunPaxParallelTasks(nworkers, std::ref(run));
}

}  // namespace

PaxJitQueryScope::PaxJitQueryScope(PaxJitStats* stats) noexcept
    : stats_(stats), prev_scope_(tl_pax_jit_query_scope) {
  tl_pax_jit_query_scope = this;
}
PaxJitQueryScope::~PaxJitQueryScope() { tl_pax_jit_query_scope = prev_scope_; }
PaxJitStats* PaxJitQueryScope::Current() noexcept {
  return tl_pax_jit_query_scope != nullptr ? tl_pax_jit_query_scope->Stats()
                                           : nullptr;
}
PaxJitQueryScope* PaxJitQueryScope::CurrentScope() noexcept {
  return tl_pax_jit_query_scope;
}
void PaxJitQueryScope::Record(const PaxJitStats& stats) noexcept {
  for (auto* s = tl_pax_jit_query_scope; s != nullptr; s = s->PrevScope()) {
    PaxJitStats* dst = s->Stats();
    bool dup = dst == nullptr;
    for (auto* p = tl_pax_jit_query_scope; !dup && p != s; p = p->PrevScope()) {
      dup = p->Stats() == dst;
    }
    if (!dup) {
      dst->Merge(stats);
    }
  }
}

bool PaxCompressedJit::IsAvailable() noexcept {
#ifdef TINYLAMB_HAS_LLVM
  return true;
#else
  return false;
#endif
}

bool PaxCompressedJit::SupportsColumnType(ValueType t) noexcept {
  return t == ValueType::kInt64 || t == ValueType::kDate ||
         t == ValueType::kDouble || t == ValueType::kVarChar ||
         t == ValueType::kBytes;
}

namespace {

using Q1GroupMap = std::map<std::pair<std::string, std::string>, PaxJitQ1Group>;

#ifdef TINYLAMB_HAS_LLVM
bool TryEvalQ1Rg(const PaxChunk& chunk, uint32_t g, uint32_t n,
                 const array<slot_t, 6>& req, bool all_in, const uint64_t* mw,
                 Q1GroupMap* groups, double* compile_ms) {
  array<RegionSlice, 6> rs{};
  for (size_t i = 0; i < 6; ++i) {
    if (chunk.CellHasNull(g, req[i])) {
      return false;
    }
    rs[i] = GetRegionSlice(chunk, g, req[i]);
  }
  if (!IsDictScheme(rs[0].scheme) || !IsDictScheme(rs[1].scheme) ||
      rs[3].scheme != Scheme::kForBp || rs[4].scheme != Scheme::kBitWeave ||
      rs[5].scheme != Scheme::kBitWeave) {
    return false;
  }
  const auto rf = ParseVarcharDict(rs[0]), ls = ParseVarcharDict(rs[1]);
  array<CompressedColDesc, 4> cd{};
  array<int64_t, 64> qd{};
  if (!rf.valid || !ls.valid || rf.ncodes == 0 || rf.ncodes > 4 ||
      ls.ncodes == 0 || ls.ncodes > 4 ||
      !PrepareCompressedCol(rs[2], cd.data(), &qd) ||
      !PrepareCompressedCol(rs[3], &cd[1], nullptr) ||
      !PrepareCompressedCol(rs[4], &cd[2], nullptr) ||
      !PrepareCompressedCol(rs[5], &cd[3], nullptr)) {
    return false;
  }
  const bool i64m = Q1FitsInt64(n, cd);
  const array<uint8_t, 6> ws{cd[0].width, cd[1].width, cd[2].width,
                             cd[3].width, rf.cw,       ls.cw};
  const uint64_t key =
      PackKey({rf.cw, ls.cw, static_cast<uint64_t>(cd[0].kind), ws[0], ws[1],
               ws[2], ws[3], (all_in ? 2ULL : 0ULL) | (i64m ? 1ULL : 0ULL)});
  auto fn = GetCachedPaxKernel<Q1FusedFn>(
      kTagQ1, key, compile_ms, [qk = cd[0].kind, ws, all_in, i64m]() {
        return BuildQ1FusedKernel(qk, ws, all_in, i64m);
      });
  if (!fn) {
    return false;
  }
  const array<CompressedColArg, 6> ca{
      MakeColArg(cd[0]),
      MakeColArg(cd[1]),
      MakeColArg(cd[2]),
      MakeColArg(cd[3]),
      {.payload = rf.codes,
       .base = 0,
       .dict = nullptr,
       .safe_n = SafeBitUnpackCount(rf.codes_bytes, n, rf.cw),
       .pad = 0},
      {.payload = ls.codes,
       .base = 0,
       .dict = nullptr,
       .safe_n = SafeBitUnpackCount(ls.codes_bytes, n, ls.cw),
       .pad = 0}};
  static constexpr array<i128 PaxJitQ1Group::*, 5> kF{
      &PaxJitQ1Group::sum_qty, &PaxJitQ1Group::sum_base_price,
      &PaxJitQ1Group::sum_disc_price, &PaxJitQ1Group::sum_charge,
      &PaxJitQ1Group::sum_disc};
  auto run = [&](auto& slots, auto&& get_s) {
    fn(mw, n, ca.data(), slots.data());
    for (uint16_t rfc = 0; rfc < rf.ncodes; ++rfc) {
      for (uint16_t lsc = 0; lsc < ls.ncodes; ++lsc) {
        const auto& s = slots[(rfc << 2U) | lsc];
        if (s.count == 0) {
          continue;
        }
        auto& dst = (*groups)[{std::string(rf.entries[rfc]),
                               std::string(ls.entries[lsc])}];
        if (dst.count_order == 0) {
          dst.returnflag = std::string(rf.entries[rfc]);
          dst.linestatus = std::string(ls.entries[lsc]);
        }
        for (size_t k = 0; k < 5; ++k) {
          dst.*kF[k] += get_s(s, k);
        }
        dst.count_order += s.count;
      }
    }
  };
  if (i64m) {
    array<Q1GroupSlot64, 16> s{};
    run(s, [](const Q1GroupSlot64& x, size_t k) {
      return static_cast<i128>(x.sum[k]);
    });
  } else {
    array<Q1GroupSlot, 16> s{};
    run(s, [](const Q1GroupSlot& x, size_t k) {
      return (static_cast<i128>(x.sum[(2 * k) + 1]) << 64) |
             static_cast<i128>(static_cast<uint64_t>(x.sum[2 * k]));
    });
  }
  return true;
}
#endif

struct ChunkFilterScratch {
  array<uint64_t, 16> mw{};
  vector<int64_t> fb;
  vector<bool> pass;
};

void FilterChunkRg(const PaxChunk& chunk, uint32_t g, uint32_t n, uint32_t base,
                   span<const PaxIntRangePred> ip, span<const ClosedRange> ir,
                   span<const PaxDoubleRangePred> dp,
                   span<const PaxVarcharInPred> sp, ChunkFilterScratch* sc,
                   PaxJitStats* ws, vector<uint32_t>* out) {
  bool all_in = dp.empty() && sp.empty();
  for (size_t i = 0; i < ip.size(); ++i) {
    const int zm = ClassifyZoneMap(chunk, g, ip[i].col, ir[i]);
    if (zm == 0) {
      ++ws->rgs_pruned_empty;
      return;
    }
    sc->pass[i] = zm == 1;
    all_in = all_in && sc->pass[i];
  }
  if (!all_in) {
    uint32_t alive = n;
    bool hm = false;
    auto run_p = [&](uint32_t a) {
      alive = a;
      hm = true;
    };
    for (size_t i = 0; i < sp.size() && alive > 0; ++i) {
      run_p(EvalChunkVarcharInMask(chunk, g, sp[i], hm, sc->mw.data(), ws));
    }
    for (size_t i = 0; i < ip.size() && alive > 0; ++i) {
      if (!sc->pass[i]) {
        run_p(EvalChunkIntMask(chunk, g, ip[i], ir[i], hm, sc->mw.data(), ws,
                               &sc->fb));
      }
    }
#ifdef TINYLAMB_HAS_LLVM
    for (size_t i = 0; i < dp.size() && alive > 0; ++i) {
      run_p(
          EvalChunkDoubleMask(chunk, g, dp[i], hm, sc->mw.data(), ws, &sc->fb));
    }
#endif
    if (alive == 0) {
      ++ws->rgs_pruned_empty;
      return;
    }
    all_in = alive == n;
  }
  if (all_in) {
    ++ws->rgs_pruned_full;
    const size_t old = out->size();
    out->resize(old + n);
    for (uint32_t i = 0; i < n; ++i) {
      (*out)[old + i] = base + i;
    }
  } else {
    ++ws->rgs_jit_executed;
    ForEachMaskSetBit(n, sc->mw.data(),
                      [&](uint32_t r) { out->push_back(base + r); });
  }
}

}  // namespace

PaxJitQ1Result PaxCompressedJit::FusedTpchQ1(
    const PaxChunk& chunk, slot_t col_shipdate, int64_t shipdate_le,
    slot_t col_returnflag, slot_t col_linestatus, slot_t col_quantity,
    slot_t col_extendedprice, slot_t col_discount, slot_t col_tax) {
  PaxJitQ1Result res;
  ScopedPaxJitQueryRecord query_rec(&res.stats);
  const auto& f = chunk.GetFooter();
  res.stats.rgs_total = f.row_group_count;
  const PaxIntRangePred sd_pred{.col = col_shipdate,
                                .has_lo = false,
                                .has_hi = true,
                                .hi_inclusive = true,
                                .hi = shipdate_le};
  const ClosedRange sd_range = NormalizeRange(sd_pred);
  Q1GroupMap groups;
  std::array<uint64_t, 16> mw{};
  std::vector<int64_t> fb;
  const std::array<slot_t, 6> req{col_returnflag, col_linestatus,
                                  col_quantity,   col_extendedprice,
                                  col_discount,   col_tax};
  (void)req;
  for (uint32_t g = 0; g < f.row_group_count; ++g) {
    const uint32_t n = f.row_counts[g];
    if (n == 0) {
      continue;
    }
    const int zm = ClassifyZoneMap(chunk, g, col_shipdate, sd_range);
    if (zm == 0) {
      ++res.stats.rgs_pruned_empty;
      continue;
    }
    bool all_in = zm == 1;
    if (!all_in) {
      const uint32_t alive = EvalChunkIntMask(
          chunk, g, sd_pred, sd_range, false, mw.data(), &res.stats, &fb);
      if (alive == 0) {
        ++res.stats.rgs_pruned_empty;
        continue;
      }
      all_in = alive == n;
    }
#ifdef TINYLAMB_HAS_LLVM
    if (TryEvalQ1Rg(chunk, g, n, req, all_in, mw.data(), &groups,
                    &res.stats.compile_ms)) {
      ++res.stats.rgs_jit_executed;
      continue;
    }
#endif
    ++res.stats.rgs_fallback;
  }
  res.groups.reserve(groups.size());
  for (auto& [k, grp] : groups) {
    res.groups.push_back(std::move(grp));
  }
  return res;
}

PaxJitFilterRowsResult PaxCompressedJit::FilterRowIndices(
    const PaxChunk& chunk, std::span<const PaxIntRangePred> int_preds,
    std::span<const PaxDoubleRangePred> dbl_preds,
    std::span<const PaxVarcharInPred> str_preds, int threads) {
  PaxJitFilterRowsResult res;
  ScopedPaxJitQueryRecord query_rec(&res.stats);
  const auto& f = chunk.GetFooter();
  const uint32_t rgc = f.row_group_count;
  res.stats.rgs_total = rgc;
  std::vector<ClosedRange> ir;
  if (!InitFilterPreds(int_preds, str_preds, rgc, &ir, &res.stats, false)) {
    return res;
  }
  std::vector<uint32_t> rg_starts(rgc, 0);
  for (uint32_t g = 0, acc = 0; g < rgc; acc += f.row_counts[g++]) {
    rg_starts[g] = acc;
  }
  const size_t nw = (threads > 1 && rgc >= 16)
                        ? std::min<size_t>(static_cast<size_t>(threads), rgc)
                        : 1;
  struct alignas(64) Worker {
    PaxJitStats stats;
  };
  std::vector<Worker> workers(nw);
  constexpr uint32_t kMorsel = 4;
  std::vector<std::vector<uint32_t>> morsels((rgc + kMorsel - 1U) / kMorsel);
  if (const Status st = RunAtomicWork(
          nw, static_cast<uint32_t>(morsels.size()),
          [&](size_t) {
            ChunkFilterScratch sc;
            sc.pass.resize(int_preds.size());
            return sc;
          },
          [&](size_t wid, ChunkFilterScratch& sc, uint32_t mid) {
            const uint32_t beg = mid * kMorsel,
                           end = std::min(rgc, beg + kMorsel);
            for (uint32_t g = beg; g < end; ++g) {
              if (f.row_counts[g] > 0) {
                FilterChunkRg(chunk, g, f.row_counts[g], rg_starts[g],
                              int_preds, ir, dbl_preds, str_preds, &sc,
                              &workers[wid].stats, &morsels[mid]);
              }
            }
          });
      !st.ok()) {
    res.status = st;
    return res;
  }
  for (const auto& w : workers) {
    res.stats.Merge(w.stats);
  }
  size_t total = 0;
  for (const auto& m : morsels) {
    total += m.size();
  }
  res.row_indices.reserve(total);
  for (const auto& m : morsels) {
    res.row_indices.insert(res.row_indices.end(), m.begin(), m.end());
  }
  return res;
}

namespace {

struct NativeGridQuery {
  std::span<const PaxIntRangePred> ip;
  std::span<const ClosedRange> nr;
  std::span<const PaxDoubleRangePred> dp;
  std::span<const PaxVarcharInPred> sp;
  const PaxDoubleAggSpec& agg;
  std::array<slot_t, 3> ac;
  std::array<bool, 3> hc;
};

struct NativeGridWorkBuffers {
  std::vector<std::vector<RegionSlice>> int_subs, dbl_subs, str_subs;
  std::array<std::vector<RegionSlice>, 3> agg_subs;
  alignas(64) std::array<uint64_t, 16> mw{};
  std::array<std::array<int64_t, PaxChunk::kRowGroupSize>, 3> agg_bufs{};
  std::vector<bool> int_pass, dbl_pass;
};

double EvalDoubleAggShape(const PaxDoubleAggSpec& a, double v0, double v1,
                          double v2) noexcept {
  switch (a.shape) {
    case AggShape::kSingleCol:
      return v0;
    case AggShape::kMulTwoCols:
      return v0 * v1;
    case AggShape::kMulConstMinusCol:
      return v0 * (a.k0 - v1);
    case AggShape::kMulConstMinusColMulConstPlusCol:
      return v0 * (a.k0 - v1) * (a.k1 + v2);
    case AggShape::kCountStar:
      return 0.0;
  }
  return 0.0;
}

bool EvalNativeBlockZoneMaps(const PaxNativeColBlockRef* rc,
                             const NativeGridQuery& q,
                             NativeGridWorkBuffers* wb) {
  wb->int_pass.assign(q.ip.size(), false);
  for (size_t i = 0; i < q.ip.size(); ++i) {
    const auto& c = rc[q.ip[i].col];
    if (c.has_min_max && !c.has_null) {
      if (c.max_int < q.nr[i].lo || c.min_int > q.nr[i].hi) {
        return false;
      }
      wb->int_pass[i] = c.min_int >= q.nr[i].lo && c.max_int <= q.nr[i].hi;
    }
  }
  wb->dbl_pass.assign(q.dp.size(), false);
  for (size_t i = 0; i < q.dp.size(); ++i) {
    const auto& p = q.dp[i];
    const auto& c = rc[p.col];
    if (c.has_double_min_max && !c.has_null) {
      if ((p.has_lo &&
           (p.lo_inclusive ? c.max_double < p.lo : c.max_double <= p.lo)) ||
          (p.has_hi &&
           (p.hi_inclusive ? c.min_double > p.hi : c.min_double >= p.hi))) {
        return false;
      }
      wb->dbl_pass[i] =
          DoubleMatches(p, c.min_double) && DoubleMatches(p, c.max_double);
    }
  }
  return true;
}

uint32_t FirstNonZeroSubRows(size_t si,
                             const NativeGridWorkBuffers& wb) noexcept {
  if (si < wb.agg_subs[0].size()) {
    return wb.agg_subs[0][si].rows;
  }
  for (const auto* g : {&wb.int_subs, &wb.dbl_subs, &wb.str_subs}) {
    for (const auto& s : *g) {
      if (si < s.size()) {
        return s[si].rows;
      }
    }
  }
  return 0;
}

bool ExtractGridBlockSlices(const PaxNativeColBlockRef* rc, uint32_t bn,
                            const NativeGridQuery& q, NativeGridWorkBuffers* wb,
                            size_t* nsubs_out) {
  size_t nsubs = 0;
  auto ext = [&](slot_t col, std::vector<RegionSlice>* dst) {
    if (!ExtractNativeSubRegionSlices(rc[col], bn, dst)) {
      return false;
    }
    nsubs = nsubs == 0 ? dst->size() : nsubs;
    return dst->size() == nsubs;
  };
  bool ok = true;
  for (size_t i = 0; ok && i < q.sp.size(); ++i) {
    ok = ext(q.sp[i].col, &wb->str_subs[i]);
  }
  for (size_t i = 0; ok && i < q.ip.size(); ++i) {
    ok = wb->int_pass[i] || ext(q.ip[i].col, &wb->int_subs[i]);
  }
  for (size_t i = 0; ok && i < q.dp.size(); ++i) {
    ok = wb->dbl_pass[i] || ext(q.dp[i].col, &wb->dbl_subs[i]);
  }
  for (size_t k = 0; ok && k < 3; ++k) {
    ok = !q.hc[k] || ext(q.ac[k], &wb->agg_subs[k]);
  }
  *nsubs_out = nsubs;
  return ok;
}

#ifdef TINYLAMB_HAS_LLVM
enum class Q6TryStatus : uint8_t { kNotApplicable, kPrunedEmpty, kExecuted };

Q6TryStatus TryEvalQ6NativeSub(uint32_t n, size_t si,
                               const PaxNativeColBlockRef* rc,
                               const NativeGridQuery& q,
                               const NativeGridWorkBuffers& wb, uint64_t* cnt,
                               double* sum, PaxJitStats* st) {
  if (q.ip.size() != 1 || q.dp.size() != 2 || !q.sp.empty() ||
      q.agg.shape != AggShape::kMulTwoCols ||
      (q.agg.col1 != q.dp[0].col && q.agg.col1 != q.dp[1].col) ||
      wb.dbl_pass[0] || wb.dbl_pass[1] || rc[q.ip[0].col].has_null ||
      rc[q.dp[0].col].has_null || rc[q.dp[1].col].has_null ||
      rc[q.agg.col0].has_null) {
    return Q6TryStatus::kNotApplicable;
  }
  const size_t d0 = q.agg.col1 == q.dp[0].col ? 0 : 1, d1 = 1 - d0;
  const bool sd_in = wb.int_pass[0];
  std::array<BitWeaveHdr, 4> bw{};
  bool ok = sd_in || ParseBitWeave(wb.int_subs[0][si], bw.data());
  const std::array<RegionSlice, 3> raw{wb.dbl_subs[d0][si], wb.dbl_subs[d1][si],
                                       wb.agg_subs[0][si]};
  std::array<ParsedAlpRegion, 3> alp{};
  for (size_t i = 0; i < 3 && ok; ++i) {
    alp[i] = ParseZeroExcAlp(raw[i]);
    ok = alp[i].valid && ParseBitWeave(alp[i].inner, &bw[i + 1]);
  }
  ClosedRange r0{}, r1{};
  if (!ok || !DoubleRangeToAlpMantissaRange(q.dp[d0], alp[0].exp, &r0) ||
      !DoubleRangeToAlpMantissaRange(q.dp[d1], alp[1].exp, &r1)) {
    return Q6TryStatus::kNotApplicable;
  }
  if (r0.empty || r1.empty) {
    return Q6TryStatus::kPrunedEmpty;
  }
  auto make_arg = [&](const BitWeaveHdr& h, uint64_t ulo, uint64_t usp) {
    return Q6ColArg{.payload = h.pay,
                    .u_lo = ulo,
                    .u_span = usp,
                    .base = h.base,
                    .safe_n = SafeBitUnpackCount(h.pay_len, n, h.w),
                    .pad = 0};
  };
  const std::array<const ClosedRange*, 3> rngs{q.nr.data(), &r0, &r1};
  std::array<Q6ColArg, 4> ca{};
  int sd_proj = 1;
  for (size_t i = 0; i < 3; ++i) {
    if (i == 0 && sd_in) {
      continue;
    }
    uint64_t ulo = 0, uhi = 0, mo = MaskBits(bw[i].w);
    const int p = ProjectRangeToOffset(*rngs[i], bw[i].base, mo, &ulo, &uhi);
    if (p == 0) {
      return Q6TryStatus::kPrunedEmpty;
    }
    if (p < 0) {
      return Q6TryStatus::kNotApplicable;
    }
    if (p == 1) {
      ulo = 0;
      uhi = mo;
    }
    if (i == 0) {
      sd_proj = p;
    }
    ca[i] = make_arg(bw[i], ulo, uhi - ulo);
  }
  const bool eff_sd = sd_in || sd_proj == 1;
  if (eff_sd) {
    ca[0] = {};
  }
  ca[3] = make_arg(bw[3], 0, 0);
  const array<uint8_t, 4> ws{bw[0].w, bw[1].w, bw[2].w, bw[3].w};
  const uint64_t key = PackKey(
      {eff_sd ? 0ULL : ws[0], ws[1], ws[2], ws[3], eff_sd ? 1ULL : 0ULL});
  auto fn = GetCachedPaxKernel<FusedQ6BitWeaveFn>(
      kTagFusedQ6, key, &st->compile_ms,
      [ws, eff_sd]() { return BuildFusedQ6Kernel(ws, eff_sd); });
  if (!fn) {
    return Q6TryStatus::kNotApplicable;
  }
  uint64_t rgc = 0;
  *sum += fn(n, ca.data(),
             1.0 / (kAlpPow10[alp[2].exp] * kAlpPow10[alp[0].exp]), &rgc);
  *cnt += rgc;
  RecordDirectCompressed(st, raw[2].scheme, Op::kFusedDoubleAgg);
  return Q6TryStatus::kExecuted;
}
#endif

uint32_t EvalNativeSubPredicates(size_t si, uint32_t n,
                                 const NativeGridQuery& q,
                                 NativeGridWorkBuffers* wb,
                                 std::array<bool, 3>* dec, bool* hm,
                                 PaxJitStats* st) {
  *hm = false;
  uint32_t alive = n;
  auto step = [&](uint32_t a) {
    alive = a;
    *hm = true;
  };
  for (size_t i = 0; i < q.sp.size() && alive > 0; ++i) {
    step(FilterMaskVarcharSlice(wb->str_subs[i][si], q.sp[i], *hm,
                                wb->mw.data(), st));
  }
  for (size_t i = 0; i < q.ip.size() && alive > 0; ++i) {
    if (!wb->int_pass[i]) {
      step(FilterMaskIntSlice(wb->int_subs[i][si], q.nr[i], *hm, wb->mw.data(),
                              st));
    }
  }
  for (size_t i = 0; i < q.dp.size() && alive > 0; ++i) {
    if (wb->dbl_pass[i]) {
      continue;
    }
    int64_t* sb = nullptr;
    bool* sf = nullptr;
    for (size_t k = 0; k < 3; ++k) {
      if (q.hc[k] && q.dp[i].col == q.ac[k]) {
        sb = wb->agg_bufs[k].data();
        sf = &(*dec)[k];
        break;
      }
    }
    step(FilterMaskDoubleSlice(wb->dbl_subs[i][si], q.dp[i], *hm, wb->mw.data(),
                               st, sb, sf));
  }
  return alive;
}

#ifdef TINYLAMB_HAS_LLVM
bool TryEvalAlpSubAgg(size_t si, uint32_t n, bool all_in,
                      const NativeGridQuery& q, const NativeGridWorkBuffers& wb,
                      PaxJitStats* st, double* sum_out) {
  array<array<int64_t, 64>, 3> db{};
  array<CompressedColDesc, 3> cs{};
  array<double, 3> fs{1.0, 1.0, 1.0};
  for (size_t k = 0; k < 3; ++k) {
    if (!q.hc[k]) {
      continue;
    }
    const auto ak = ParseZeroExcAlp(wb.agg_subs[k][si]);
    if (!ak.valid || !PrepareCompressedCol(ak.inner, &cs[k], &db[k])) {
      return false;
    }
    fs[k] = kAlpPow10[ak.exp];
  }
  if (q.hc[2] && (!AlpScaledConstIsExactInt64(q.agg.k0, fs[1]) ||
                  !AlpScaledConstIsExactInt64(q.agg.k1, fs[2]))) {
    return false;
  }
  const array<ColReadKind, 3> ks{cs[0].kind, cs[1].kind, cs[2].kind};
  const array<uint8_t, 3> ws{cs[0].width, cs[1].width, cs[2].width};
  const uint64_t key =
      PackKey({static_cast<uint64_t>(q.agg.shape), static_cast<uint64_t>(ks[0]),
               ws[0], static_cast<uint64_t>(ks[1]), ws[1],
               static_cast<uint64_t>(ks[2]), ws[2], all_in ? 1ULL : 0ULL});
  auto fn = GetCachedPaxKernel<AlpDoubleAggFn>(
      kTagAlpAgg, key, &st->compile_ms, [sh = q.agg.shape, ks, ws, all_in]() {
        return BuildAlpDoubleAggKernel(sh, ks, ws, all_in);
      });
  if (!fn) {
    return false;
  }
  const array<CompressedColArg, 3> ca{MakeColArg(cs[0]), MakeColArg(cs[1]),
                                      MakeColArg(cs[2])};
  RecordDirectCompressed(st, wb.agg_subs[0][si].scheme, Op::kFusedDoubleAgg,
                         false);
  *sum_out += fn(wb.mw.data(), n, ca.data(), fs.data(), q.agg.k0, q.agg.k1);
  return true;
}
#endif

void EvalNativeSubAgg(size_t si, uint32_t n, uint32_t alive, bool all_in,
                      const NativeGridQuery& q, const array<bool, 3>& dec,
                      NativeGridWorkBuffers* wb, PaxJitStats* st,
                      double* sum_out) {
#ifdef TINYLAMB_HAS_LLVM
  if (TryEvalAlpSubAgg(si, n, all_in, q, *wb, st, sum_out)) {
    return;
  }
#endif
  array<double, 3> cd{};
  bool all_c = true;
  for (size_t k = 0; k < 3 && all_c; ++k) {
    if (q.hc[k]) {
      const auto& s = wb->agg_subs[k][si];
      all_c = s.scheme == Scheme::kConst && s.Size() >= 8;
      cd[k] = all_c ? std::bit_cast<double>(ReadBE64(s.begin)) : 0.0;
    }
  }
  if (all_c) {
    RecordDirectCompressed(st, wb->agg_subs[0][si].scheme, Op::kFusedDoubleAgg,
                           false);
    const double term = EvalDoubleAggShape(q.agg, cd[0], cd[1], cd[2]);
    double ls = 0.0;
    for (uint32_t r = 0; r < alive; ++r) {
      ls += term;
    }
    *sum_out += ls;
    return;
  }
  array<int, 3> alias{-1, -1, -1};
  array<bool, 3> need{}, sparse{}, gath{}, eff_g{};
  bool any_sp = false;
  for (size_t k = 0; k < 3; ++k) {
    if (!q.hc[k]) {
      continue;
    }
    for (size_t j = 0; j < k && alias[k] < 0; ++j) {
      if (q.hc[j] && q.ac[k] == q.ac[j]) {
        alias[k] = static_cast<int>(j);
      }
    }
    need[k] = alias[k] < 0 && !dec[k];
    if (need[k] && !all_in) {
      const auto& s = wb->agg_subs[k][si];
      sparse[k] =
          IsPaxSubRegionFastRandomAccess(s.begin, s.Size(), s.scheme, n, alive);
      any_sp = any_sp || sparse[k];
    }
  }
  array<uint32_t, PaxChunk::kRowGroupSize> surv{};
  uint32_t scnt = 0;
  if (any_sp) {
    ForEachMaskSetBit(n, wb->mw.data(), [&](uint32_t r) { surv[scnt++] = r; });
  }
  bool first = true;
  for (size_t k = 0; k < 3; ++k) {
    if (!need[k]) {
      continue;
    }
    const auto& s = wb->agg_subs[k][si];
    int64_t* dst = wb->agg_bufs[k].data();
    uint32_t rows = n;
    if (sparse[k] &&
        GatherPaxSubRegionNumeric(s.begin, s.Size(), s.scheme, s.param, n,
                                  {surv.data(), scnt}, dst)) {
      gath[k] = true;
      rows = scnt;
    } else if (!DecodePaxSubRegionNumeric(s.begin, s.Size(), s.scheme, s.param,
                                          n, dst)) {
      RecordFallbackDecomp(st, s.scheme, Op::kFusedDoubleAgg, n,
                           static_cast<uint64_t>(n) * 8U, true);
      return;
    }
    RecordDecompressedJit(st, s.scheme, Op::kFusedDoubleAgg, rows,
                          static_cast<uint64_t>(rows) * 8U, false, first);
    first = false;
  }
  array<const int64_t*, 3> ptrs{};
  for (size_t k = 0; k < 3; ++k) {
    const size_t src = alias[k] >= 0 ? static_cast<size_t>(alias[k]) : k;
    ptrs[k] = wb->agg_bufs[src].data();
    eff_g[k] = gath[src];
  }
  auto add = [&](uint32_t r, uint32_t j) {
    auto v = [&](size_t k) {
      return q.hc[k] ? std::bit_cast<double>(ptrs[k][eff_g[k] ? j : r]) : 0.0;
    };
    *sum_out += EvalDoubleAggShape(q.agg, v(0), v(1), v(2));
  };
  if (any_sp) {
    for (uint32_t j = 0; j < scnt; ++j) {
      add(surv[j], j);
    }
  } else if (all_in) {
    for (uint32_t i = 0; i < n; ++i) {
      add(i, i);
    }
  } else {
    ForEachMaskSetBit(n, wb->mw.data(), [&](uint32_t r) { add(r, r); });
  }
}

struct alignas(64) GridWorkerOut {
  uint64_t count{0};
  double sum{0.0};
  PaxJitStats stats;
};

void EvalGridBlock(const PaxNativeGrid& grid, uint32_t bi,
                   const NativeGridQuery& q, NativeGridWorkBuffers* wb,
                   GridWorkerOut* w) {
  const uint32_t bn = grid.block_rows[bi];
  if (bn == 0) {
    return;
  }
  const auto* rc = grid.cols + (static_cast<size_t>(bi) * grid.col_count);
  if (!EvalNativeBlockZoneMaps(rc, q, wb)) {
    ++w->stats.rgs_pruned_empty;
    return;
  }
  size_t nsubs = 0;
  if (!ExtractGridBlockSlices(rc, bn, q, wb, &nsubs)) {
    ++w->stats.rgs_total;
    ++w->stats.rgs_fallback;
    return;
  }
  if (nsubs == 0) {
    w->count += bn;
    ++w->stats.rgs_pruned_full;
    return;
  }
  for (size_t si = 0; si < nsubs; ++si) {
    const uint32_t n = FirstNonZeroSubRows(si, *wb);
    if (n == 0) {
      continue;
    }
    ++w->stats.rgs_total;
#ifdef TINYLAMB_HAS_LLVM
    if (const auto q6 = TryEvalQ6NativeSub(n, si, rc, q, *wb, &w->count,
                                           &w->sum, &w->stats);
        q6 != Q6TryStatus::kNotApplicable) {
      if (q6 == Q6TryStatus::kPrunedEmpty) {
        ++w->stats.rgs_pruned_empty;
      }
      continue;
    }
#endif
    array<bool, 3> dec{};
    bool hm = false;
    const uint32_t alive =
        EvalNativeSubPredicates(si, n, q, wb, &dec, &hm, &w->stats);
    if (alive == 0) {
      ++w->stats.rgs_pruned_empty;
      continue;
    }
    ++w->stats.rgs_jit_executed;
    w->count += alive;
    if (q.hc[0]) {
      EvalNativeSubAgg(si, n, alive, !hm || alive == n, q, dec, wb, &w->stats,
                       &w->sum);
    }
  }
}

}  // namespace

PaxJitDoubleAggResult PaxCompressedJit::FusedDoubleFilterAggregateNativeGrid(
    const PaxNativeGrid& grid, std::span<const PaxIntRangePred> int_preds,
    std::span<const PaxDoubleRangePred> dbl_preds,
    std::span<const PaxVarcharInPred> str_preds, const PaxDoubleAggSpec& agg,
    int threads) {
  PaxJitDoubleAggResult res;
  ScopedPaxJitQueryRecord query_rec(&res.stats);
  std::vector<ClosedRange> nr;
  if (grid.block_count == 0 || grid.block_rows == nullptr ||
      grid.cols == nullptr ||
      !InitFilterPreds(int_preds, str_preds, grid.block_count, &nr, &res.stats,
                       true)) {
    return res;
  }
  const bool c2 = agg.shape == AggShape::kMulConstMinusColMulConstPlusCol;
  const bool c1 = c2 || agg.shape == AggShape::kMulTwoCols ||
                  agg.shape == AggShape::kMulConstMinusCol;
  const NativeGridQuery q{.ip = int_preds,
                          .nr = nr,
                          .dp = dbl_preds,
                          .sp = str_preds,
                          .agg = agg,
                          .ac = {agg.col0, agg.col1, agg.col2},
                          .hc = {agg.shape != AggShape::kCountStar, c1, c2}};
  const size_t nw = std::min<size_t>(std::max(1, threads), grid.block_count);
  std::vector<GridWorkerOut> workers(nw);
  if (const Status st = RunAtomicWork(
          nw, grid.block_count,
          [&](size_t) {
            NativeGridWorkBuffers wb;
            wb.int_subs.resize(int_preds.size());
            wb.dbl_subs.resize(dbl_preds.size());
            wb.str_subs.resize(str_preds.size());
            return wb;
          },
          [&](size_t tid, NativeGridWorkBuffers& wb, uint32_t bi) {
            EvalGridBlock(grid, bi, q, &wb, &workers[tid]);
          });
      !st.ok()) {
    res.status = st;
    return res;
  }
  for (const auto& w : workers) {
    res.count += w.count;
    res.sum += w.sum;
    res.stats.Merge(w.stats);
  }
  return res;
}

void PaxCompressedJit::SetInjectParallelFailureForTest(
    StatusCode code) noexcept {
  g_inject_parallel_failure_code.store(static_cast<uint8_t>(code),
                                       std::memory_order_relaxed);
}

PaxJitDecompressionTelemetry
PaxCompressedJit::GetDecompressionTelemetry() noexcept {
  PaxJitDecompressionTelemetry out{};
  using C = decltype(out.totals);
  static constexpr std::array<uint64_t C::*, 5> kF{
      &C::direct_compressed_rgs, &C::decompressed_jit_rgs, &C::fallback_rgs,
      &C::decompressed_rows, &C::decompressed_bytes};
  const auto& table = DecompTelemetryTable();
  for (size_t s = 0; s < kPaxSchemeCount; ++s) {
    for (size_t o = 0; o < static_cast<size_t>(Op::kCount); ++o) {
      for (size_t i = 0; i < 5; ++i) {
        const uint64_t val = table[s][o].v[i].load(std::memory_order_relaxed);
        out.by_scheme_op[s][o].*kF[i] = val;
        out.totals.*kF[i] += val;
      }
    }
  }
  return out;
}

void PaxCompressedJit::ResetDecompressionTelemetry() noexcept {
  g_pax_decomp_telemetry_enabled.store(true, std::memory_order_release);
  for (auto& row : DecompTelemetryTable()) {
    for (auto& cell : row) {
      for (auto& a : cell.v) {
        a.store(0, std::memory_order_relaxed);
      }
    }
  }
}

}  // namespace tinylamb
