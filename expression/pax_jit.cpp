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
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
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

inline uint64_t AbsI64ToU64(int64_t v) noexcept {
  return (v < 0) ? (static_cast<uint64_t>(-(v + 1)) + 1ULL)
                 : static_cast<uint64_t>(v);
}

inline bool AlpScaledConstIsExactInt64(double k, double f) noexcept {
  const double s = k * f;
  constexpr double kMinI64 = -9223372036854775808.0;
  constexpr double kMaxI64 = 9223372036854774784.0;
  return std::isfinite(s) && s >= kMinI64 && s <= kMaxI64 && std::trunc(s) == s;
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
    const __m512i v = _mm512_loadu_si512(words + i);
    acc = _mm512_add_epi64(acc, _mm512_popcnt_epi64(v));
  }
  alignas(64) std::array<uint64_t, 8> lanes{};
  _mm512_store_si512(lanes.data(), acc);
  uint64_t total = lanes[0] + lanes[1] + lanes[2] + lanes[3] + lanes[4] +
                   lanes[5] + lanes[6] + lanes[7];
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
    // Cap at 28 vectors (56 bytes -> max 224 bits/lane <= 255) before widening
    // so uint8x16_t accumulators never overflow.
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
    const size_t total_bytes = static_cast<size_t>(n_words) * sizeof(uint64_t);
    uint32_t alive = PopcountBytesNeon(reinterpret_cast<const uint8_t*>(words),
                                       total_bytes, &consumed);
    for (uint32_t i = static_cast<uint32_t>(consumed / sizeof(uint64_t));
         i < n_words; ++i) {
      alive += static_cast<uint32_t>(std::popcount(words[i]));
    }
    return alive;
  }
#endif
  uint32_t alive = 0;
  uint32_t i = 0;
  for (; i + 4 <= n_words; i += 4) {
    alive += static_cast<uint32_t>(std::popcount(words[i])) +
             static_cast<uint32_t>(std::popcount(words[i + 1])) +
             static_cast<uint32_t>(std::popcount(words[i + 2])) +
             static_cast<uint32_t>(std::popcount(words[i + 3]));
  }
  for (; i < n_words; ++i) {
    alive += static_cast<uint32_t>(std::popcount(words[i]));
  }
  return alive;
}

constexpr uint8_t ReverseByte8(uint8_t b) noexcept {
  b = static_cast<uint8_t>(((b & 0xF0U) >> 4U) | ((b & 0x0FU) << 4U));
  b = static_cast<uint8_t>(((b & 0xCCU) >> 2U) | ((b & 0x33U) << 2U));
  b = static_cast<uint8_t>(((b & 0xAAU) >> 1U) | ((b & 0x55U) << 1U));
  return b;
}

constexpr std::array<uint8_t, 256> MakeBitRevTable() noexcept {
  std::array<uint8_t, 256> t{};
  for (uint32_t i = 0; i < 256U; ++i) {
    t[i] = ReverseByte8(static_cast<uint8_t>(i));
  }
  return t;
}

inline constexpr std::array<uint8_t, 256> kBitRevTable = MakeBitRevTable();

// Applies a PaxChunk cell's MSB-first null bitmap (`bit i == 1` => row i is
// NULL) to LSB-first `mask_words` (`bit i == 1` => row i is selected),
// clearing NULL rows (`mask_words[w] &= valid_word`) and returning popcount.
inline uint32_t ApplyCellNonNullMask(uint32_t n, const uint8_t* null_bmp,
                                     uint64_t* mask_words) noexcept {
  const uint32_t nwords = (n + 63U) / 64U;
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

struct alignas(64) AtomicSchemeOpCounters {
  std::atomic<uint64_t> direct_compressed_rgs{0};
  std::atomic<uint64_t> decompressed_jit_rgs{0};
  std::atomic<uint64_t> fallback_rgs{0};
  std::atomic<uint64_t> decompressed_rows{0};
  std::atomic<uint64_t> decompressed_bytes{0};
};

alignas(64) std::atomic<bool> g_pax_decomp_telemetry_enabled{false};

using AtomicDecompTable =
    std::array<std::array<AtomicSchemeOpCounters,
                          static_cast<size_t>(PaxJitOpKind::kCount)>,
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
      : stats_(stats), is_root_(tl_pax_jit_record_depth == 0U) {
    ++tl_pax_jit_record_depth;
  }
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

inline void FillAllOnesMask(uint64_t* mask_words, uint32_t n) noexcept {
  const uint32_t nwords = (n + 63U) / 64U;
  for (uint32_t wi = 0; wi < nwords; ++wi) {
    const uint32_t rem = n - (wi * 64U);
    mask_words[wi] = (rem >= 64U) ? ~0ULL : ((uint64_t{1} << rem) - 1ULL);
  }
}

void AddDecompTelemetry(PaxChunk::Scheme scheme, PaxJitOpKind op,
                        int direct_delta, int decomp_delta, int fallback_delta,
                        uint64_t rows, uint64_t bytes) noexcept {
  if (!g_pax_decomp_telemetry_enabled.load(std::memory_order_relaxed))
      [[likely]] {
    return;
  }
  const auto si = static_cast<size_t>(scheme);
  const auto oi = static_cast<size_t>(op);
  if (si < kPaxSchemeCount && oi < static_cast<size_t>(PaxJitOpKind::kCount)) {
    auto& c = DecompTelemetryTable()[si][oi];
    if (direct_delta > 0) {
      c.direct_compressed_rgs.fetch_add(direct_delta,
                                        std::memory_order_relaxed);
    }
    if (decomp_delta > 0) {
      c.decompressed_jit_rgs.fetch_add(decomp_delta, std::memory_order_relaxed);
    }
    if (fallback_delta > 0) {
      c.fallback_rgs.fetch_add(fallback_delta, std::memory_order_relaxed);
    }
    if (rows > 0) {
      c.decompressed_rows.fetch_add(rows, std::memory_order_relaxed);
    }
    if (bytes > 0) {
      c.decompressed_bytes.fetch_add(bytes, std::memory_order_relaxed);
    }
  }
}

void RecordDirectCompressed(PaxJitStats* st, PaxChunk::Scheme scheme,
                            PaxJitOpKind op,
                            bool bump_executed = true) noexcept {
  if (st != nullptr) {
    if (bump_executed) {
      ++st->rgs_jit_executed;
    }
    ++st->rgs_jit_direct_compressed;
  }
  AddDecompTelemetry(scheme, op, 1, 0, 0, 0, 0);
}

void RecordDecompressedJit(PaxJitStats* st, PaxChunk::Scheme scheme,
                           PaxJitOpKind op, uint64_t rows, uint64_t bytes,
                           bool bump_executed = true,
                           bool bump_rg = true) noexcept {
  if (st != nullptr) {
    if (bump_executed) {
      ++st->rgs_jit_executed;
    }
    if (bump_rg) {
      ++st->rgs_jit_decompressed;
    }
    st->decompressed_rows += rows;
    st->decompressed_bytes += bytes;
  }
  AddDecompTelemetry(scheme, op, 0, bump_rg ? 1 : 0, 0, rows, bytes);
}

void RecordFallbackDecomp(PaxJitStats* st, PaxChunk::Scheme scheme,
                          PaxJitOpKind op, uint64_t rows, uint64_t bytes,
                          bool bump_rg = true) noexcept {
  if (st != nullptr) {
    if (bump_rg) {
      ++st->rgs_fallback;
    }
    st->decompressed_rows += rows;
    st->decompressed_bytes += bytes;
  }
  AddDecompTelemetry(scheme, op, 0, 0, bump_rg ? 1 : 0, rows, bytes);
}

// Normalized closed interval [lo, hi] in signed int64 space.
struct ClosedRange {
  int64_t lo{std::numeric_limits<int64_t>::min()};
  int64_t hi{std::numeric_limits<int64_t>::max()};
  bool empty{false};
};

ClosedRange NormalizeRange(const PaxIntRangePred& pred) noexcept {
  ClosedRange r;
  if (pred.has_lo) {
    if (pred.lo_inclusive) {
      r.lo = pred.lo;
    } else if (pred.lo == std::numeric_limits<int64_t>::max()) {
      r.empty = true;
      return r;
    } else {
      r.lo = pred.lo + 1;
    }
  }
  if (pred.has_hi) {
    if (pred.hi_inclusive) {
      r.hi = pred.hi;
    } else if (pred.hi == std::numeric_limits<int64_t>::min()) {
      r.empty = true;
      return r;
    } else {
      r.hi = pred.hi - 1;
    }
  }
  if (r.lo > r.hi) {
    r.empty = true;
  }
  return r;
}

// Project a signed closed range [r.lo, r.hi] onto unsigned offsets [0, max_off]
// relative to `base`. Returns:
//   0 = definitely empty (0 rows match)
//   1 = definitely full (all rows match)
//   2 = partial range [u_lo, u_hi]
//  -1 = cannot project safely (signed wrap), use fallback
int ProjectRangeToOffset(const ClosedRange& r, int64_t base, uint64_t max_off,
                         uint64_t* u_lo_out, uint64_t* u_hi_out) noexcept {
  if (r.empty) {
    return 0;
  }
  const auto b = static_cast<__int128_t>(base);
  const __int128_t max_v = b + static_cast<__int128_t>(max_off);
  if (max_v > static_cast<__int128_t>(std::numeric_limits<int64_t>::max())) {
    return -1;
  }
  if (static_cast<__int128_t>(r.hi) < b ||
      static_cast<__int128_t>(r.lo) > max_v) {
    return 0;
  }
  const uint64_t u_lo =
      static_cast<__int128_t>(r.lo) <= b
          ? 0ULL
          : static_cast<uint64_t>(static_cast<__int128_t>(r.lo) - b);
  const uint64_t u_hi =
      static_cast<__int128_t>(r.hi) >= max_v
          ? max_off
          : static_cast<uint64_t>(static_cast<__int128_t>(r.hi) - b);
  if (u_lo > u_hi) {
    return 0;
  }
  if (u_lo == 0 && u_hi >= max_off) {
    return 1;
  }
  *u_lo_out = u_lo;
  *u_hi_out = u_hi;
  return 2;
}

// Compute the region byte slice [begin, end) for (g, col) in `chunk`.
struct RegionSlice {
  const char* begin{nullptr};
  const char* end{nullptr};
  PaxChunk::Scheme scheme{PaxChunk::Scheme::kPlain};
  uint32_t param{0};
  uint32_t rows{0};

  [[nodiscard]] size_t Size() const noexcept {
    return (begin != nullptr && end != nullptr && end >= begin)
               ? static_cast<size_t>(end - begin)
               : 0;
  }
};

RegionSlice GetRegionSlice(const PaxChunk& chunk, uint32_t g,
                           slot_t col) noexcept {
  RegionSlice s;
  const auto& f = chunk.GetFooter();
  if (g >= f.row_counts.size() || col >= f.column_count) {
    return s;
  }
  const size_t idx = (static_cast<size_t>(g) * f.column_count) + col;
  if (idx >= f.column_offsets.size() || idx >= f.encodings.size() ||
      idx >= f.params.size()) {
    return s;
  }
  const auto& data = chunk.Data();
  const uint32_t start = f.column_offsets[idx];
  const size_t data_end = chunk.UncompressedRegionSize();
  const uint32_t stop = (idx + 1 < f.column_offsets.size())
                            ? f.column_offsets[idx + 1]
                            : static_cast<uint32_t>(data_end);
  if (start <= stop && stop <= data.size()) {
    s.begin = data.data() + start;
    s.end = data.data() + stop;
  }
  s.scheme = static_cast<PaxChunk::Scheme>(f.encodings[idx]);
  s.param = f.params[idx];
  s.rows = f.row_counts[g];
  return s;
}

// Zone-map classification for a single row group against a closed int64 range:
//   0 = definitely empty
//   1 = definitely full
//   2 = partial / unknown
int ClassifyZoneMap(const PaxChunk& chunk, uint32_t g, slot_t col,
                    const ClosedRange& r) noexcept {
  if (r.empty) {
    return 0;
  }
  const auto& f = chunk.GetFooter();
  if (!f.all_zm_present || chunk.CellHasNull(g, col)) {
    return 2;
  }
  const size_t idx = (static_cast<size_t>(g) * f.column_count) + col;
  if (idx >= f.all_zone_mins.size() || idx >= f.all_zone_maxs.size()) {
    return 2;
  }
  const int64_t zmin = f.all_zone_mins[idx];
  const int64_t zmax = f.all_zone_maxs[idx];
  if (zmin > zmax) {
    return 2;
  }
  if (zmax < r.lo || zmin > r.hi) {
    return 0;
  }
  if (zmin >= r.lo && zmax <= r.hi) {
    return 1;
  }
  return 2;
}

inline uint32_t SafeBitUnpackCount(size_t payload_bytes, uint32_t n,
                                   uint32_t w) noexcept {
  if (w == 0 || w > 56) {
    return 0;
  }
  if (payload_bytes < 8) {
    return 0;
  }
  // For index i, byte_off = (i * w) / 8. We need byte_off + 8 <= payload_bytes,
  // i.e. (i * w) / 8 <= payload_bytes - 8, which is guaranteed when
  // i * w <= (payload_bytes - 8) * 8 + 7.
  const uint64_t max_bit =
      (static_cast<uint64_t>(payload_bytes - 8) * 8ULL) + 7ULL;
  const uint64_t max_idx = max_bit / w;
  return static_cast<uint32_t>(std::min<uint64_t>(n, max_idx + 1));
}

// Build a 64-bit pass mask (or byte table) for an INT64 kDict / kOpDict cell.
struct ParsedIntDict {
  uint16_t ncodes{0};
  uint8_t cw{0};
  const uint8_t* codes{nullptr};
  size_t codes_bytes{0};
  const char* dict_be64{nullptr};
  bool valid{false};
};

ParsedIntDict ParseIntDict(const RegionSlice& reg) noexcept {
  ParsedIntDict out;
  if (reg.Size() < 2) {
    return out;
  }
  const uint16_t ncodes = ReadBE16(reg.begin);
  const int cw = BitsNeeded(ncodes > 0 ? ncodes - 1 : 0);
  const size_t code_bytes =
      (static_cast<size_t>(reg.rows) * static_cast<size_t>(cw) + 7) / 8;
  const size_t dict_off = 2 + code_bytes;
  if (dict_off + (static_cast<size_t>(ncodes) * 8) > reg.Size()) {
    return out;
  }
  out.ncodes = ncodes;
  out.cw = static_cast<uint8_t>(cw);
  out.codes = reinterpret_cast<const uint8_t*>(reg.begin + 2);
  out.codes_bytes = code_bytes;
  out.dict_be64 = reg.begin + dict_off;
  out.valid = true;
  return out;
}

// Parse a VARCHAR kDict / kOpDict cell and extract string views of its dict.
struct ParsedVarcharDict {
  uint16_t ncodes{0};
  uint8_t cw{0};
  const uint8_t* codes{nullptr};
  size_t codes_bytes{0};
  std::vector<std::string_view> entries;
  bool valid{false};
};

ParsedVarcharDict ParseVarcharDict(const RegionSlice& reg) {
  ParsedVarcharDict out;
  if (reg.Size() < 2) {
    return out;
  }
  const uint16_t ncodes = ReadBE16(reg.begin);
  const int cw = BitsNeeded(ncodes > 0 ? ncodes - 1 : 0);
  const size_t code_bytes =
      (static_cast<size_t>(reg.rows) * static_cast<size_t>(cw) + 7) / 8;
  const size_t dict_off = 2 + code_bytes;
  if (dict_off > reg.Size()) {
    return out;
  }
  out.entries.reserve(ncodes);
  const char* d = reg.begin + dict_off;
  for (uint16_t c = 0; c < ncodes; ++c) {
    if (d + 4 > reg.end) {
      return out;
    }
    const uint32_t len = ReadBE32(d);
    if (d + 4 + len > reg.end) {
      return out;
    }
    out.entries.emplace_back(d + 4, len);
    d += 4 + len;
  }
  out.ncodes = ncodes;
  out.cw = static_cast<uint8_t>(cw);
  out.codes = reinterpret_cast<const uint8_t*>(reg.begin + 2);
  out.codes_bytes = code_bytes;
  out.valid = true;
  return out;
}

std::atomic<uint8_t> g_inject_parallel_failure_code{
    static_cast<uint8_t>(StatusCode::kSuccess)};

Status RunPaxParallelTasks(size_t nworkers,
                           const std::function<void(size_t)>& fn) {
  const auto injected = static_cast<StatusCode>(
      g_inject_parallel_failure_code.load(std::memory_order_relaxed));
  if (injected != StatusCode::kSuccess) [[unlikely]] {
    return StatusError(injected, "injected PAX JIT parallel task failure");
  }
  return RunParallelTasks(nworkers, fn);
}

#ifdef TINYLAMB_HAS_LLVM
struct KernelOwner {
  std::shared_ptr<const jit_detail::CompiledModuleHandle> module;
  void* fn_ptr{nullptr};
  double compile_ms{0.0};

  [[nodiscard]] size_t MemoryBytes() const noexcept {
    return module ? module->ChargedBytes() : sizeof(KernelOwner);
  }
};
#else
struct KernelOwner {
  void* fn_ptr{nullptr};
  double compile_ms{0.0};
};
#endif

using KernelOwnerPtr = std::shared_ptr<KernelOwner>;

template <typename Fn>
struct KernelLease {
  KernelOwnerPtr owner;
  Fn fn{nullptr};

  KernelLease() = default;
  KernelLease(std::nullptr_t) noexcept {}
  explicit KernelLease(KernelOwnerPtr o) noexcept
      : owner(std::move(o)),
        fn(owner ? reinterpret_cast<Fn>(owner->fn_ptr) : nullptr) {}

  explicit operator bool() const noexcept { return fn != nullptr; }
  bool operator==(std::nullptr_t) const noexcept { return fn == nullptr; }
  bool operator!=(std::nullptr_t) const noexcept { return fn != nullptr; }

  template <typename... Args>
  decltype(auto) operator()(Args&&... args) const {
    return fn(std::forward<Args>(args)...);
  }
};

#ifdef TINYLAMB_HAS_LLVM

inline size_t KernelOwnerBytes(const KernelOwnerPtr& owner) noexcept {
  return owner ? owner->MemoryBytes() : 0;
}

llvm::Function* IntrinsicDecl(llvm::Module* module, llvm::Intrinsic::ID id,
                              llvm::ArrayRef<llvm::Type*> tys) {
#if LLVM_VERSION_MAJOR >= 20
  return llvm::Intrinsic::getOrInsertDeclaration(module, id, tys);
#else
  return llvm::Intrinsic::getDeclaration(module, id, tys);
#endif
}

std::unique_ptr<llvm::Module> CreateJitModule(llvm::StringRef name,
                                              llvm::LLVMContext& ctx) {
  auto mod = std::make_unique<llvm::Module>(name, ctx);
  mod->setDataLayout(jit_detail::SharedOrcJitEngine::Global().HostDataLayout());
  return mod;
}

KernelOwnerPtr CompileKernelOwner(std::unique_ptr<llvm::Module> module,
                                  std::unique_ptr<llvm::LLVMContext> context,
                                  std::string_view symbol_name,
                                  std::string_view dump_tag = {}) {
  const auto t0 = Clock::now();
  auto handle = jit_detail::SharedOrcJitEngine::Global().CompileModule(
      std::move(module), std::move(context), dump_tag);
  if (!handle) {
    return nullptr;
  }
  void* ptr = handle->LookupRaw(symbol_name);
  if (ptr == nullptr) {
    return nullptr;
  }
  auto owner = std::make_shared<KernelOwner>();
  owner->module = std::move(handle);
  owner->fn_ptr = ptr;
  owner->compile_ms =
      std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
  return owner;
}

template <typename CacheT, typename KeyT, typename BuildFn>
KernelOwnerPtr LookupCachedKernelOwner(CacheT& cache, const KeyT& key,
                                       double* compile_ms, BuildFn&& build_fn) {
  bool cache_hit = false;
  auto owner = cache.GetOrCompile(key, std::forward<BuildFn>(build_fn),
                                  KernelOwnerBytes, &cache_hit);
  if (!cache_hit && owner && compile_ms != nullptr) {
    *compile_ms += owner->compile_ms;
  }
  return owner;
}

template <typename Fn, typename CacheT, typename TlsCacheT, typename KeyT,
          typename BuildFn>
KernelLease<Fn> LookupTlsKernelLease(CacheT& cache, TlsCacheT& tl_cache,
                                     const KeyT& key, double* compile_ms,
                                     BuildFn&& build_fn) {
  if (auto hit = tl_cache.Lookup(key)) {
    return KernelLease<Fn>(std::move(hit));
  }
  auto owner = LookupCachedKernelOwner(cache, key, compile_ms,
                                       std::forward<BuildFn>(build_fn));
  if (owner && owner->fn_ptr != nullptr) {
    tl_cache.Insert(key, owner);
  }
  return KernelLease<Fn>(std::move(owner));
}

// Bundles LLVMContext + Module + IRBuilder + common LLVM types for one
// compiled kernel so builders share identical module setup & compilation.
struct JitKernelUnit {
  std::unique_ptr<llvm::LLVMContext> ctx;
  std::unique_ptr<llvm::Module> mod;
  llvm::IRBuilder<> b;
  llvm::Type* i1;
  llvm::Type* i8;
  llvm::Type* i16;
  llvm::Type* i32;
  llvm::Type* i64;
  llvm::Type* f64;
  llvm::Type* ptr;
  std::string symbol;

  explicit JitKernelUnit(llvm::StringRef module_name,
                         std::string_view symbol_name = {})
      : ctx(std::make_unique<llvm::LLVMContext>()),
        mod(CreateJitModule(module_name, *ctx)),
        b(*ctx),
        i1(b.getInt1Ty()),
        i8(b.getInt8Ty()),
        i16(b.getInt16Ty()),
        i32(b.getInt32Ty()),
        i64(b.getInt64Ty()),
        f64(b.getDoubleTy()),
        ptr(llvm::PointerType::get(*ctx, 0)),
        symbol(symbol_name.empty() ? std::string(module_name)
                                   : std::string(symbol_name)) {}

  llvm::Function* CreateFn(llvm::Type* ret, llvm::ArrayRef<llvm::Type*> args) {
    return llvm::Function::Create(llvm::FunctionType::get(ret, args, false),
                                  llvm::Function::ExternalLinkage, symbol,
                                  mod.get());
  }

  KernelOwnerPtr Compile(std::string_view dump_tag = {}) {
    return CompileKernelOwner(std::move(mod), std::move(ctx), symbol, dump_tag);
  }
};

// Emit fast MSB-first bit unpack of compile-time constant width `w` (1..56)
// assuming `byte_off + 8 <= payload_bytes`.
llvm::Value* EmitFastUnpackMsb(llvm::IRBuilder<>& b, llvm::Module* mod,
                               llvm::Value* payload_ptr, llvm::Value* idx_i64,
                               uint32_t w) {
  llvm::Type* i8 = b.getInt8Ty();
  llvm::Type* i64 = b.getInt64Ty();
  if (w == 0) {
    return b.getInt64(0);
  }
  llvm::Value* bit_off =
      (w == 1) ? idx_i64 : b.CreateMul(idx_i64, b.getInt64(w));
  llvm::Value* byte_off = b.CreateLShr(bit_off, b.getInt64(3));
  llvm::Value* sh = b.CreateAnd(bit_off, b.getInt64(7));
  llvm::Value* ptr = b.CreateInBoundsGEP(i8, payload_ptr, byte_off);
  llvm::LoadInst* raw = b.CreateLoad(i64, ptr);
  raw->setAlignment(llvm::Align(1));
  llvm::Function* bswap = IntrinsicDecl(mod, llvm::Intrinsic::bswap, {i64});
  llvm::Value* word = b.CreateCall(bswap, {raw});
  llvm::Value* rshift = b.CreateSub(b.getInt64(64 - w), sh);
  llvm::Value* shifted = b.CreateLShr(word, rshift);
  const uint64_t mask = (w == 64) ? ~0ULL : ((uint64_t{1} << w) - 1ULL);
  return b.CreateAnd(shifted, b.getInt64(mask));
}

// Emit byte-safe MSB-first bit unpack of compile-time constant width `w`
// (1..56) for tail rows near the end of the buffer.
llvm::Value* EmitSafeUnpackMsb(llvm::IRBuilder<>& b, llvm::Value* payload_ptr,
                               llvm::Value* idx_i64, uint32_t w) {
  llvm::Type* i8 = b.getInt8Ty();
  llvm::Type* i64 = b.getInt64Ty();
  if (w == 0) {
    return b.getInt64(0);
  }
  llvm::Value* bit_off =
      (w == 1) ? idx_i64 : b.CreateMul(idx_i64, b.getInt64(w));
  llvm::Value* byte_off = b.CreateLShr(bit_off, b.getInt64(3));
  llvm::Value* sh = b.CreateAnd(bit_off, b.getInt64(7));
  llvm::Value* need =
      b.CreateLShr(b.CreateAdd(b.CreateAdd(sh, b.getInt64(w)), b.getInt64(7)),
                   b.getInt64(3));

  llvm::Function* fn = b.GetInsertBlock()->getParent();
  llvm::BasicBlock* entry_bb = b.GetInsertBlock();
  llvm::BasicBlock* loop_bb =
      llvm::BasicBlock::Create(b.getContext(), "unpack.loop", fn);
  llvm::BasicBlock* done_bb =
      llvm::BasicBlock::Create(b.getContext(), "unpack.done", fn);
  b.CreateBr(loop_bb);

  b.SetInsertPoint(loop_bb);
  llvm::PHINode* k = b.CreatePHI(i64, 2);
  llvm::PHINode* win = b.CreatePHI(i64, 2);
  k->addIncoming(b.getInt64(0), entry_bb);
  win->addIncoming(b.getInt64(0), entry_bb);
  llvm::Value* p =
      b.CreateInBoundsGEP(i8, payload_ptr, b.CreateAdd(byte_off, k));
  llvm::Value* byte_val = b.CreateZExt(b.CreateLoad(i8, p), i64);
  llvm::Value* next_win = b.CreateOr(b.CreateShl(win, b.getInt64(8)), byte_val);
  llvm::Value* next_k = b.CreateAdd(k, b.getInt64(1));
  k->addIncoming(next_k, loop_bb);
  win->addIncoming(next_win, loop_bb);
  b.CreateCondBr(b.CreateICmpULT(next_k, need), loop_bb, done_bb);

  b.SetInsertPoint(done_bb);
  llvm::Value* rshift = b.CreateSub(
      b.CreateSub(b.CreateShl(need, b.getInt64(3)), sh), b.getInt64(w));
  const uint64_t mask = (w == 64) ? ~0ULL : ((uint64_t{1} << w) - 1ULL);
  return b.CreateAnd(b.CreateLShr(next_win, rshift), b.getInt64(mask));
}

// Emit ForBp LE byte offset load for compile-time constant bpv in [1, 8].
llvm::Value* EmitLoadForBpOffset(llvm::IRBuilder<>& b, llvm::Value* payload_ptr,
                                 llvm::Value* idx_i64, uint32_t bpv,
                                 bool safe_word) {
  llvm::Type* i8 = b.getInt8Ty();
  llvm::Type* i16 = b.getInt16Ty();
  llvm::Type* i32 = b.getInt32Ty();
  llvm::Type* i64 = b.getInt64Ty();
  if (bpv == 1) {
    llvm::Value* p = b.CreateInBoundsGEP(i8, payload_ptr, idx_i64);
    return b.CreateZExt(b.CreateLoad(i8, p), i64);
  }
  if (bpv == 2) {
    llvm::Value* p = b.CreateInBoundsGEP(i16, payload_ptr, idx_i64);
    llvm::LoadInst* ld = b.CreateLoad(i16, p);
    ld->setAlignment(llvm::Align(1));
    return b.CreateZExt(ld, i64);
  }
  if (bpv == 4) {
    llvm::Value* p = b.CreateInBoundsGEP(i32, payload_ptr, idx_i64);
    llvm::LoadInst* ld = b.CreateLoad(i32, p);
    ld->setAlignment(llvm::Align(1));
    return b.CreateZExt(ld, i64);
  }
  if (bpv == 8) {
    llvm::Value* p = b.CreateInBoundsGEP(i64, payload_ptr, idx_i64);
    llvm::LoadInst* ld = b.CreateLoad(i64, p);
    ld->setAlignment(llvm::Align(1));
    return ld;
  }
  if (bpv == 3) {
    llvm::Value* off = b.CreateMul(idx_i64, b.getInt64(3));
    llvm::Value* p = b.CreateInBoundsGEP(i8, payload_ptr, off);
    if (safe_word) {
      llvm::LoadInst* ld = b.CreateLoad(i32, p);
      ld->setAlignment(llvm::Align(1));
      return b.CreateAnd(b.CreateZExt(ld, i64), b.getInt64(0xFFFFFFULL));
    }
    llvm::Value* b0 = b.CreateZExt(b.CreateLoad(i8, p), i64);
    llvm::Value* b1 = b.CreateZExt(
        b.CreateLoad(i8, b.CreateInBoundsGEP(i8, p, b.getInt64(1))), i64);
    llvm::Value* b2 = b.CreateZExt(
        b.CreateLoad(i8, b.CreateInBoundsGEP(i8, p, b.getInt64(2))), i64);
    return b.CreateOr(b.CreateOr(b0, b.CreateShl(b1, b.getInt64(8))),
                      b.CreateShl(b2, b.getInt64(16)));
  }
  if (bpv == 5 || bpv == 6 || bpv == 7) {
    llvm::Value* off = b.CreateMul(idx_i64, b.getInt64(bpv));
    llvm::Value* p = b.CreateInBoundsGEP(i8, payload_ptr, off);
    if (safe_word) {
      llvm::LoadInst* ld = b.CreateLoad(i64, p);
      ld->setAlignment(llvm::Align(1));
      const uint64_t mask = (uint64_t{1} << (8U * bpv)) - 1ULL;
      return b.CreateAnd(ld, b.getInt64(mask));
    }
    llvm::LoadInst* lo_ld = b.CreateLoad(i32, p);
    lo_ld->setAlignment(llvm::Align(1));
    llvm::Value* lo = b.CreateZExt(lo_ld, i64);
    if (bpv == 5) {
      llvm::Value* b4 = b.CreateZExt(
          b.CreateLoad(i8, b.CreateInBoundsGEP(i8, p, b.getInt64(4))), i64);
      return b.CreateOr(lo, b.CreateShl(b4, b.getInt64(32)));
    }
    llvm::LoadInst* mid_ld =
        b.CreateLoad(i16, b.CreateInBoundsGEP(i8, p, b.getInt64(4)));
    mid_ld->setAlignment(llvm::Align(1));
    llvm::Value* mid = b.CreateShl(b.CreateZExt(mid_ld, i64), b.getInt64(32));
    llvm::Value* lo_mid = b.CreateOr(lo, mid);
    if (bpv == 6) {
      return lo_mid;
    }
    llvm::Value* b6 = b.CreateZExt(
        b.CreateLoad(i8, b.CreateInBoundsGEP(i8, p, b.getInt64(6))), i64);
    return b.CreateOr(lo_mid, b.CreateShl(b6, b.getInt64(48)));
  }
  return b.getInt64(0);
}

// Loads 4 contiguous little-endian FOR+BP offsets (for power-of-two byte
// widths bpv in {1, 2, 4, 8}) as `<4 x i64>`.
llvm::Value* EmitLoadForBpOffsetVec4(llvm::IRBuilder<>& b,
                                     llvm::Value* payload_ptr,
                                     llvm::Value* idx_i64, uint32_t bpv) {
  llvm::Type* i8 = b.getInt8Ty();
  llvm::Type* i16 = b.getInt16Ty();
  llvm::Type* i32 = b.getInt32Ty();
  llvm::Type* i64 = b.getInt64Ty();
  auto* v4i64 = llvm::FixedVectorType::get(i64, 4);
  if (bpv == 1) {
    auto* v4i8 = llvm::FixedVectorType::get(i8, 4);
    llvm::Value* p = b.CreateInBoundsGEP(i8, payload_ptr, idx_i64);
    return b.CreateZExt(b.CreateAlignedLoad(v4i8, p, llvm::Align(1)), v4i64);
  }
  if (bpv == 2) {
    auto* v4i16 = llvm::FixedVectorType::get(i16, 4);
    llvm::Value* p = b.CreateInBoundsGEP(i16, payload_ptr, idx_i64);
    return b.CreateZExt(b.CreateAlignedLoad(v4i16, p, llvm::Align(1)), v4i64);
  }
  if (bpv == 4) {
    auto* v4i32 = llvm::FixedVectorType::get(i32, 4);
    llvm::Value* p = b.CreateInBoundsGEP(i32, payload_ptr, idx_i64);
    return b.CreateZExt(b.CreateAlignedLoad(v4i32, p, llvm::Align(1)), v4i64);
  }
  llvm::Value* p = b.CreateInBoundsGEP(i64, payload_ptr, idx_i64);
  return b.CreateAlignedLoad(v4i64, p, llvm::Align(1));
}

// ============================================================================
// 2. Compressed Predicate -> 1024-bit Selection Mask JIT Kernels
// ============================================================================
//
// Evaluates a compressed column directly into `uint64_t mask[16]` (either
// writing fresh when `and_mode == false` or intersecting `&=` when
// `and_mode == true`) and returns total surviving rows (`popcount`).

// --- SWAR / SIMD 64-row bit-parallel mask helpers for narrow bit widths ---
llvm::Value* EmitSwarMask64W1(llvm::IRBuilder<>& b, llvm::Module* mod,
                              llvm::Value* payload, llvm::Value* wi,
                              llvm::Value* p0_i1, llvm::Value* p1_i1) {
  llvm::Type* i8 = b.getInt8Ty();
  llvm::Type* i64 = b.getInt64Ty();
  llvm::Function* bswap64 = IntrinsicDecl(mod, llvm::Intrinsic::bswap, {i64});
  llvm::Function* bitrev64 =
      IntrinsicDecl(mod, llvm::Intrinsic::bitreverse, {i64});
  llvm::Value* ptr = b.CreateInBoundsGEP(i8, payload, b.CreateShl(wi, 3));
  llvm::LoadInst* raw = b.CreateLoad(i64, ptr);
  raw->setAlignment(llvm::Align(1));
  llvm::Value* bits = b.CreateCall(bitrev64, {b.CreateCall(bswap64, {raw})});
  llvm::Value* m0 = b.CreateSExt(p0_i1, i64);
  llvm::Value* m1 = b.CreateSExt(p1_i1, i64);
  return b.CreateOr(b.CreateAnd(b.CreateNot(bits), m0), b.CreateAnd(bits, m1));
}

llvm::Value* EmitSwarMask64W2(llvm::IRBuilder<>& b, llvm::Module* mod,
                              llvm::Value* payload, llvm::Value* wi,
                              llvm::Value* p0_i1, llvm::Value* p1_i1,
                              llvm::Value* p2_i1, llvm::Value* p3_i1) {
  llvm::Type* i8 = b.getInt8Ty();
  llvm::Type* i32 = b.getInt32Ty();
  llvm::Type* i64 = b.getInt64Ty();
  llvm::Function* bswap64 = IntrinsicDecl(mod, llvm::Intrinsic::bswap, {i64});
  llvm::Function* bitrev32 =
      IntrinsicDecl(mod, llvm::Intrinsic::bitreverse, {i32});
  llvm::Value* c55 = b.getInt64(0x5555555555555555ULL);
  llvm::Value* m0 = b.CreateAnd(b.CreateSExt(p0_i1, i64), c55);
  llvm::Value* m1 = b.CreateAnd(b.CreateSExt(p1_i1, i64), c55);
  llvm::Value* m2 = b.CreateAnd(b.CreateSExt(p2_i1, i64), c55);
  llvm::Value* m3 = b.CreateAnd(b.CreateSExt(p3_i1, i64), c55);

  llvm::Value* base_off = b.CreateShl(wi, 4);
  std::array<llvm::Value*, 2> halves = {nullptr, nullptr};
  for (size_t h = 0; h < 2; ++h) {
    llvm::Value* byte_off =
        (h == 0) ? base_off : b.CreateAdd(base_off, b.getInt64(8));
    llvm::Value* ptr = b.CreateInBoundsGEP(i8, payload, byte_off);
    llvm::LoadInst* raw = b.CreateLoad(i64, ptr);
    raw->setAlignment(llvm::Align(1));
    llvm::Value* be = b.CreateCall(bswap64, {raw});
    llvm::Value* hi = b.CreateAnd(b.CreateLShr(be, 1), c55);
    llvm::Value* lo = b.CreateAnd(be, c55);
    llvm::Value* nhi = b.CreateAnd(b.CreateNot(hi), c55);
    llvm::Value* nlo = b.CreateAnd(b.CreateNot(lo), c55);
    llvm::Value* ev =
        b.CreateOr(b.CreateOr(b.CreateAnd(b.CreateAnd(nhi, nlo), m0),
                              b.CreateAnd(b.CreateAnd(nhi, lo), m1)),
                   b.CreateOr(b.CreateAnd(b.CreateAnd(hi, nlo), m2),
                              b.CreateAnd(b.CreateAnd(hi, lo), m3)));
    // Compact 32 even bits into bits 0..31.
    llvm::Value* x = b.CreateAnd(b.CreateOr(ev, b.CreateLShr(ev, 1)),
                                 b.getInt64(0x3333333333333333ULL));
    x = b.CreateAnd(b.CreateOr(x, b.CreateLShr(x, 2)),
                    b.getInt64(0x0F0F0F0F0F0F0F0FULL));
    x = b.CreateAnd(b.CreateOr(x, b.CreateLShr(x, 4)),
                    b.getInt64(0x00FF00FF00FF00FFULL));
    x = b.CreateAnd(b.CreateOr(x, b.CreateLShr(x, 8)),
                    b.getInt64(0x0000FFFF0000FFFFULL));
    x = b.CreateAnd(b.CreateOr(x, b.CreateLShr(x, 16)),
                    b.getInt64(0x00000000FFFFFFFFULL));
    llvm::Value* rev32 = b.CreateCall(bitrev32, {b.CreateTrunc(x, i32)});
    halves[h] = b.CreateZExt(rev32, i64);
  }
  return b.CreateOr(halves[0], b.CreateShl(halves[1], 32));
}

llvm::Value* EmitSimdMask64W4Range(llvm::IRBuilder<>& b, llvm::Value* payload,
                                   llvm::Value* wi, llvm::Value* u_lo,
                                   llvm::Value* u_span) {
  llvm::Type* i8 = b.getInt8Ty();
  llvm::Type* i64 = b.getInt64Ty();
  auto* v32i8 = llvm::FixedVectorType::get(i8, 32);
  llvm::Value* ptr = b.CreateInBoundsGEP(i8, payload, b.CreateShl(wi, 5));
  llvm::LoadInst* bytes = b.CreateLoad(v32i8, ptr);
  bytes->setAlignment(llvm::Align(1));
  llvm::Value* hi = b.CreateLShr(bytes, llvm::ConstantInt::get(v32i8, 4));
  llvm::Value* lo = b.CreateAnd(bytes, llvm::ConstantInt::get(v32i8, 15));
  llvm::Value* vlo = b.CreateVectorSplat(32, b.CreateTrunc(u_lo, i8));
  llvm::Value* vsp = b.CreateVectorSplat(32, b.CreateTrunc(u_span, i8));
  llvm::Value* hit_even = b.CreateICmpULE(b.CreateSub(hi, vlo), vsp);
  llvm::Value* hit_odd = b.CreateICmpULE(b.CreateSub(lo, vlo), vsp);
  std::vector<int> interleave(64);
  for (size_t i = 0; i < 32; ++i) {
    interleave[2 * i] = static_cast<int>(i);
    interleave[(2 * i) + 1] = 32 + static_cast<int>(i);
  }
  llvm::Value* hit64 = b.CreateShuffleVector(hit_even, hit_odd, interleave);
  return b.CreateBitCast(hit64, i64);
}

llvm::Value* EmitSimdMask64W8Range(llvm::IRBuilder<>& b, llvm::Value* payload,
                                   llvm::Value* wi, llvm::Value* u_lo,
                                   llvm::Value* u_span) {
  llvm::Type* i8 = b.getInt8Ty();
  llvm::Type* i64 = b.getInt64Ty();
  auto* v64i8 = llvm::FixedVectorType::get(i8, 64);
  llvm::Value* ptr = b.CreateInBoundsGEP(i8, payload, b.CreateShl(wi, 6));
  llvm::LoadInst* bytes = b.CreateLoad(v64i8, ptr);
  bytes->setAlignment(llvm::Align(1));
  llvm::Value* vlo = b.CreateVectorSplat(64, b.CreateTrunc(u_lo, i8));
  llvm::Value* vsp = b.CreateVectorSplat(64, b.CreateTrunc(u_span, i8));
  llvm::Value* hit64 = b.CreateICmpULE(b.CreateSub(bytes, vlo), vsp);
  return b.CreateBitCast(hit64, i64);
}

llvm::Value* EmitUnpackMsbWithTail(llvm::IRBuilder<>& b, llvm::Module* mod,
                                   llvm::Value* ptr, llvm::Value* safe_n,
                                   uint32_t w, llvm::Value* row,
                                   bool assume_safe, const char* pfx = "u") {
  if (w == 0) {
    return b.getInt64(0);
  }
  if (assume_safe) {
    return EmitFastUnpackMsb(b, mod, ptr, row, w);
  }
  llvm::Function* fn = b.GetInsertBlock()->getParent();
  llvm::LLVMContext& ctx = b.getContext();
  auto* fbb = llvm::BasicBlock::Create(ctx, std::string(pfx) + ".f", fn);
  auto* sbb = llvm::BasicBlock::Create(ctx, std::string(pfx) + ".s", fn);
  auto* mbb = llvm::BasicBlock::Create(ctx, std::string(pfx) + ".m", fn);
  b.CreateCondBr(b.CreateICmpULT(row, safe_n), fbb, sbb);
  b.SetInsertPoint(fbb);
  llvm::Value* vf = EmitFastUnpackMsb(b, mod, ptr, row, w);
  b.CreateBr(mbb);
  b.SetInsertPoint(sbb);
  llvm::Value* vs = EmitSafeUnpackMsb(b, ptr, row, w);
  llvm::BasicBlock* slatch = b.GetInsertBlock();
  b.CreateBr(mbb);
  b.SetInsertPoint(mbb);
  auto* phi = b.CreatePHI(b.getInt64Ty(), 2);
  phi->addIncoming(vf, fbb);
  phi->addIncoming(vs, slatch);
  return phi;
}

using BitWeaveMaskFn = uint32_t (*)(const uint8_t* payload, uint32_t n,
                                    uint32_t safe_n, uint64_t u_lo,
                                    uint64_t u_span, uint64_t* mask_words);
using Dict64MaskFn = uint32_t (*)(const uint8_t* codes, uint32_t n,
                                  uint32_t safe_n, uint64_t pass_mask,
                                  uint64_t* mask_words);

// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
auto& g_bw_mask_cache =
    *new jit_detail::SingleflightJitCache<uint32_t, KernelOwnerPtr>(
        256, 4ULL * 1024 * 1024);
// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
auto& g_dict64_mask_cache =
    *new jit_detail::SingleflightJitCache<uint32_t, KernelOwnerPtr>(
        64, 2ULL * 1024 * 1024);

KernelOwnerPtr BuildBitPackedMaskKernel(bool is_bw, uint32_t w, bool and_mode) {
  JitKernelUnit u(is_bw ? "pax_bw_mask" : "pax_dict64_mask",
                  is_bw ? "bw_mask" : "dict64_mask");
  llvm::LLVMContext& ctx = *u.ctx;
  llvm::Module* mod = u.mod.get();
  llvm::IRBuilder<>& b = u.b;
  llvm::Type* i1 = u.i1;
  llvm::Type* i32 = u.i32;
  llvm::Type* i64 = u.i64;
  llvm::Type* ptr_ty = u.ptr;

  llvm::Function* fn =
      is_bw ? u.CreateFn(i32, {ptr_ty, i32, i32, i64, i64, ptr_ty})
            : u.CreateFn(i32, {ptr_ty, i32, i32, i64, ptr_ty});
  fn->addParamAttr(0, llvm::Attribute::NoAlias);
  fn->addParamAttr(0, llvm::Attribute::ReadOnly);
  const unsigned mask_idx = is_bw ? 5U : 4U;
  fn->addParamAttr(mask_idx, llvm::Attribute::NoAlias);

  auto* entry = llvm::BasicBlock::Create(ctx, "entry", fn);
  auto* word_hdr = llvm::BasicBlock::Create(ctx, "word.hdr", fn);
  auto* word_check = llvm::BasicBlock::Create(ctx, "word.check", fn);
  auto* word_mode = llvm::BasicBlock::Create(ctx, "word.mode", fn);
  const bool use_swar_fast =
      is_bw ? (w == 1 || w == 2 || w == 4 || w == 8) : (w == 1 || w == 2);
  auto* fast_hdr = llvm::BasicBlock::Create(ctx, "fast.hdr", fn);
  llvm::BasicBlock* fast_body =
      use_swar_fast ? nullptr : llvm::BasicBlock::Create(ctx, "fast.body", fn);
  auto* bit_hdr = llvm::BasicBlock::Create(ctx, "bit.hdr", fn);
  auto* bit_disp = llvm::BasicBlock::Create(ctx, "bit.disp", fn);
  auto* bit_fast = llvm::BasicBlock::Create(ctx, "bit.fast", fn);
  auto* bit_safe = llvm::BasicBlock::Create(ctx, "bit.safe", fn);
  auto* bit_merge = llvm::BasicBlock::Create(ctx, "bit.merge", fn);
  auto* word_store = llvm::BasicBlock::Create(ctx, "word.store", fn);
  auto* word_next = llvm::BasicBlock::Create(ctx, "word.next", fn);
  auto* exit_bb = llvm::BasicBlock::Create(ctx, "exit", fn);

  b.SetInsertPoint(entry);
  auto* arg_payload = fn->getArg(0);
  auto* arg_n = b.CreateZExt(fn->getArg(1), i64);
  auto* arg_safe_n = b.CreateZExt(fn->getArg(2), i64);
  llvm::Value* arg_ulo = is_bw ? fn->getArg(3) : nullptr;
  llvm::Value* arg_uspan = is_bw ? fn->getArg(4) : nullptr;
  llvm::Value* arg_pmask = is_bw ? nullptr : fn->getArg(3);
  auto* arg_mask = fn->getArg(mask_idx);
  llvm::Function* ctpop64 = IntrinsicDecl(mod, llvm::Intrinsic::ctpop, {i64});
  llvm::Value* nwords =
      b.CreateLShr(b.CreateAdd(arg_n, b.getInt64(63)), b.getInt64(6));
  b.CreateBr(word_hdr);

  b.SetInsertPoint(word_hdr);
  auto* wi = b.CreatePHI(i64, 2);
  auto* total_alive = b.CreatePHI(i64, 2);
  wi->addIncoming(b.getInt64(0), entry);
  total_alive->addIncoming(b.getInt64(0), entry);
  b.CreateCondBr(b.CreateICmpULT(wi, nwords), word_check, exit_bb);

  b.SetInsertPoint(word_check);
  llvm::Value* wptr = b.CreateInBoundsGEP(i64, arg_mask, wi);
  llvm::Value* old_word =
      and_mode ? static_cast<llvm::Value*>(b.CreateLoad(i64, wptr))
               : static_cast<llvm::Value*>(b.getInt64(~0ULL));
  llvm::Value* row_base = b.CreateShl(wi, b.getInt64(6));
  llvm::Value* rem = b.CreateSub(arg_n, row_base);
  llvm::Value* wlen =
      b.CreateSelect(b.CreateICmpULT(rem, b.getInt64(64)), rem, b.getInt64(64));
  if (and_mode) {
    b.CreateCondBr(b.CreateICmpEQ(old_word, b.getInt64(0)), word_next,
                   word_mode);
  } else {
    b.CreateBr(word_mode);
  }

  b.SetInsertPoint(word_mode);
  llvm::Value* word_end = b.CreateAdd(row_base, b.getInt64(64));
  llvm::Value* is_fast_word = b.CreateAnd(b.CreateICmpULE(word_end, arg_safe_n),
                                          b.CreateICmpULE(word_end, arg_n));
  b.CreateCondBr(is_fast_word, fast_hdr, bit_hdr);

  auto emit_code_bit = [&](llvm::Value* code, llvm::Value* bit_pos) {
    if (is_bw) {
      llvm::Value* hit = b.CreateICmpULE(b.CreateSub(code, arg_ulo), arg_uspan);
      return b.CreateShl(b.CreateZExt(hit, i64), bit_pos);
    }
    return b.CreateShl(
        b.CreateAnd(b.CreateLShr(arg_pmask, code), b.getInt64(1)), bit_pos);
  };
  auto emit_swar_pred = [&](uint32_t val) -> llvm::Value* {
    if (is_bw) {
      return b.CreateICmpULE(b.CreateSub(b.getInt64(val), arg_ulo), arg_uspan);
    }
    llvm::Value* shifted =
        (val == 0) ? arg_pmask : b.CreateLShr(arg_pmask, val);
    return b.CreateTrunc(shifted, i1);
  };

  b.SetInsertPoint(fast_hdr);
  llvm::Value* facc = nullptr;
  if (w == 1) {
    facc = EmitSwarMask64W1(b, mod, arg_payload, wi, emit_swar_pred(0),
                            emit_swar_pred(1));
    b.CreateBr(word_store);
  } else if (w == 2) {
    facc = EmitSwarMask64W2(b, mod, arg_payload, wi, emit_swar_pred(0),
                            emit_swar_pred(1), emit_swar_pred(2),
                            emit_swar_pred(3));
    b.CreateBr(word_store);
  } else if (is_bw && w == 4) {
    facc = EmitSimdMask64W4Range(b, arg_payload, wi, arg_ulo, arg_uspan);
    b.CreateBr(word_store);
  } else if (is_bw && w == 8) {
    facc = EmitSimdMask64W8Range(b, arg_payload, wi, arg_ulo, arg_uspan);
    b.CreateBr(word_store);
  } else if (and_mode) {
    llvm::Function* cttz64 = IntrinsicDecl(mod, llvm::Intrinsic::cttz, {i64});
    auto* cur_w = b.CreatePHI(i64, 2);
    auto* facc_phi = b.CreatePHI(i64, 2);
    facc = facc_phi;
    cur_w->addIncoming(old_word, word_mode);
    facc_phi->addIncoming(b.getInt64(0), word_mode);
    b.CreateCondBr(b.CreateICmpNE(cur_w, b.getInt64(0)), fast_body, word_store);

    b.SetInsertPoint(fast_body);
    llvm::Value* tz = b.CreateCall(cttz64, {cur_w, b.getTrue()});
    llvm::Value* next_w = b.CreateAnd(cur_w, b.CreateSub(cur_w, b.getInt64(1)));
    llvm::Value* frow = b.CreateAdd(row_base, tz);
    llvm::Value* fcode = EmitFastUnpackMsb(b, mod, arg_payload, frow, w);
    cur_w->addIncoming(next_w, fast_body);
    facc_phi->addIncoming(b.CreateOr(facc_phi, emit_code_bit(fcode, tz)),
                          fast_body);
    b.CreateBr(fast_hdr);
  } else {
    auto* fbi = b.CreatePHI(i64, 2);
    auto* facc_phi = b.CreatePHI(i64, 2);
    facc = facc_phi;
    fbi->addIncoming(b.getInt64(0), word_mode);
    facc_phi->addIncoming(b.getInt64(0), word_mode);
    b.CreateCondBr(b.CreateICmpULT(fbi, b.getInt64(64)), fast_body, word_store);

    b.SetInsertPoint(fast_body);
    llvm::Value* frow = b.CreateAdd(row_base, fbi);
    llvm::Value* fcode = EmitFastUnpackMsb(b, mod, arg_payload, frow, w);
    fbi->addIncoming(b.CreateAdd(fbi, b.getInt64(1)), fast_body);
    facc_phi->addIncoming(b.CreateOr(facc_phi, emit_code_bit(fcode, fbi)),
                          fast_body);
    b.CreateBr(fast_hdr);
  }

  b.SetInsertPoint(bit_hdr);
  auto* bi = b.CreatePHI(i64, 2);
  auto* acc_word = b.CreatePHI(i64, 2);
  bi->addIncoming(b.getInt64(0), word_mode);
  acc_word->addIncoming(b.getInt64(0), word_mode);
  llvm::Value* row = b.CreateAdd(row_base, bi);
  b.CreateCondBr(b.CreateICmpULT(bi, wlen), bit_disp, word_store);

  b.SetInsertPoint(bit_disp);
  b.CreateCondBr(b.CreateICmpULT(row, arg_safe_n), bit_fast, bit_safe);

  b.SetInsertPoint(bit_fast);
  llvm::Value* code_f = EmitFastUnpackMsb(b, mod, arg_payload, row, w);
  b.CreateBr(bit_merge);

  b.SetInsertPoint(bit_safe);
  llvm::Value* code_s = EmitSafeUnpackMsb(b, arg_payload, row, w);
  llvm::BasicBlock* bit_safe_latch = b.GetInsertBlock();
  b.CreateBr(bit_merge);

  b.SetInsertPoint(bit_merge);
  auto* code = b.CreatePHI(i64, 2);
  code->addIncoming(code_f, bit_fast);
  code->addIncoming(code_s, bit_safe_latch);
  bi->addIncoming(b.CreateAdd(bi, b.getInt64(1)), bit_merge);
  acc_word->addIncoming(b.CreateOr(acc_word, emit_code_bit(code, bi)),
                        bit_merge);
  b.CreateBr(bit_hdr);

  b.SetInsertPoint(word_store);
  auto* final_acc = b.CreatePHI(i64, 2);
  final_acc->addIncoming(facc, fast_hdr);
  final_acc->addIncoming(acc_word, bit_hdr);
  llvm::Value* out_word =
      and_mode ? b.CreateAnd(old_word, final_acc) : final_acc;
  b.CreateStore(out_word, wptr);
  llvm::Value* pop = b.CreateCall(ctpop64, {out_word});
  b.CreateBr(word_next);

  b.SetInsertPoint(word_next);
  auto* add_alive = b.CreatePHI(i64, and_mode ? 2 : 1);
  if (and_mode) {
    add_alive->addIncoming(b.getInt64(0), word_check);
  }
  add_alive->addIncoming(pop, word_store);
  wi->addIncoming(b.CreateAdd(wi, b.getInt64(1)), word_next);
  total_alive->addIncoming(b.CreateAdd(total_alive, add_alive), word_next);
  b.CreateBr(word_hdr);

  b.SetInsertPoint(exit_bb);
  b.CreateRet(b.CreateTrunc(total_alive, i32));
  return u.Compile();
}

KernelLease<BitWeaveMaskFn> GetBitWeaveMaskKernel(uint32_t w, bool and_mode,
                                                  double* compile_ms) {
  const uint32_t key = (w << 1U) | (and_mode ? 1U : 0U);
  static thread_local jit_detail::BoundedTlsJitCache<uint32_t, KernelOwnerPtr,
                                                     64>
      tl_cache;
  return LookupTlsKernelLease<BitWeaveMaskFn>(
      g_bw_mask_cache, tl_cache, key, compile_ms, [w, and_mode]() {
        return BuildBitPackedMaskKernel(/*is_bw=*/true, w, and_mode);
      });
}

KernelLease<Dict64MaskFn> GetDict64MaskKernel(uint32_t cw, bool and_mode,
                                              double* compile_ms) {
  const uint32_t key = (cw << 1U) | (and_mode ? 1U : 0U);
  static thread_local jit_detail::BoundedTlsJitCache<uint32_t, KernelOwnerPtr,
                                                     64>
      tl_cache;
  return LookupTlsKernelLease<Dict64MaskFn>(
      g_dict64_mask_cache, tl_cache, key, compile_ms, [cw, and_mode]() {
        return BuildBitPackedMaskKernel(/*is_bw=*/false, cw, and_mode);
      });
}

// ============================================================================
// 3. Compressed Sparse/Dense Fused Monomial Aggregate JIT (TPC-H Q6, Q12, Q14)
// ============================================================================
//
// Reads payload columns directly from their compressed byte streams (ForBp,
// BitWeave, Plain, Const, Dict) ONLY at rows selected by `mask_words` (via
// cttz sparse skipping!) and accumulates 128-bit sums in registers.

using pax_jit_detail::ColReadKind;

struct CompressedColDesc {
  ColReadKind kind{ColReadKind::kPlain};
  uint8_t width{0};  // bpv for ForBp, w for BitWeave, cw for Dict64
  bool has_max_abs{false};
  const uint8_t* payload{nullptr};
  int64_t base{0};
  uint32_t safe_n{0};
  const int64_t* dict_vals{nullptr};
  uint64_t max_abs{0};  // Exact upper bound on |val| when has_max_abs.
};

inline bool ColNeedsSafeTail(ColReadKind kind, uint8_t width) noexcept {
  switch (kind) {
    case ColReadKind::kBitWeave:
      return true;
    case ColReadKind::kDict64:
      return width > 0;
    case ColReadKind::kForBp:
      return width == 3 || width == 5 || width == 6 || width == 7;
    case ColReadKind::kConst:
    case ColReadKind::kPlain:
      return false;
  }
  return true;
}

inline bool Q1FitsInt64(uint32_t n, const CompressedColDesc& qty_d,
                        const CompressedColDesc& ext_d,
                        const CompressedColDesc& disc_d,
                        const CompressedColDesc& tax_d) noexcept {
  if (n == 0) {
    return true;
  }
  if (!qty_d.has_max_abs || !ext_d.has_max_abs || !disc_d.has_max_abs ||
      !tax_d.has_max_abs) {
    return false;
  }
  constexpr auto kMaxI64 =
      static_cast<__int128_t>(std::numeric_limits<int64_t>::max());
  const auto n128 = static_cast<__int128_t>(n);
  const auto mq = static_cast<__int128_t>(qty_d.max_abs);
  const auto me = static_cast<__int128_t>(ext_d.max_abs);
  const auto md = static_cast<__int128_t>(disc_d.max_abs);
  const auto mt = static_cast<__int128_t>(tax_d.max_abs);
  if (mq > kMaxI64 || me > kMaxI64 || md > kMaxI64 - 100 ||
      mt > kMaxI64 - 100) {
    return false;
  }
  const __int128_t dp_factor = 100 + md;
  const __int128_t max_dp = me * dp_factor;
  if (max_dp > kMaxI64) {
    return false;
  }
  const __int128_t ch_factor = 100 + mt;
  const __int128_t max_ch = max_dp * ch_factor;
  if (max_ch > kMaxI64) {
    return false;
  }
  return (mq * n128 <= kMaxI64) && (me * n128 <= kMaxI64) &&
         (md * n128 <= kMaxI64) && (max_dp * n128 <= kMaxI64) &&
         (max_ch * n128 <= kMaxI64);
}

// Emit compressed value read of column `desc` at row index `row` (i64).
// When `assume_safe` is true, omits the per-row `row < safe_n` branch (caller
// must guarantee `row < safe_n`).
llvm::Value* EmitReadCompressedValue(llvm::IRBuilder<>& b, llvm::Module* mod,
                                     ColReadKind kind, uint32_t width,
                                     llvm::Value* payload_ptr,
                                     llvm::Value* base_val, llvm::Value* safe_n,
                                     llvm::Value* dict_ptr, llvm::Value* row,
                                     bool assume_safe = false) {
  llvm::Type* i64 = b.getInt64Ty();
  switch (kind) {
    case ColReadKind::kConst:
      return base_val;
    case ColReadKind::kPlain: {
      llvm::Value* p = b.CreateInBoundsGEP(i64, payload_ptr, row);
      llvm::LoadInst* ld = b.CreateLoad(i64, p);
      ld->setAlignment(llvm::Align(1));
      llvm::Function* bswap = IntrinsicDecl(mod, llvm::Intrinsic::bswap, {i64});
      return b.CreateCall(bswap, {ld});
    }
    case ColReadKind::kForBp: {
      const bool needs_tail =
          (width == 3 || width == 5 || width == 6 || width == 7);
      if (!needs_tail || assume_safe) {
        llvm::Value* off =
            EmitLoadForBpOffset(b, payload_ptr, row, width, true);
        return b.CreateAdd(base_val, off);
      }
      llvm::Function* fn = b.GetInsertBlock()->getParent();
      auto* fast_bb = llvm::BasicBlock::Create(b.getContext(), "forn.f", fn);
      auto* safe_bb = llvm::BasicBlock::Create(b.getContext(), "forn.s", fn);
      auto* merge_bb = llvm::BasicBlock::Create(b.getContext(), "forn.m", fn);
      b.CreateCondBr(b.CreateICmpULT(row, safe_n), fast_bb, safe_bb);
      b.SetInsertPoint(fast_bb);
      llvm::Value* vf = EmitLoadForBpOffset(b, payload_ptr, row, width, true);
      b.CreateBr(merge_bb);
      b.SetInsertPoint(safe_bb);
      llvm::Value* vs = EmitLoadForBpOffset(b, payload_ptr, row, width, false);
      b.CreateBr(merge_bb);
      b.SetInsertPoint(merge_bb);
      auto* off = b.CreatePHI(i64, 2);
      off->addIncoming(vf, fast_bb);
      off->addIncoming(vs, safe_bb);
      return b.CreateAdd(base_val, off);
    }
    case ColReadKind::kBitWeave:
      return b.CreateAdd(
          base_val, EmitUnpackMsbWithTail(b, mod, payload_ptr, safe_n, width,
                                          row, assume_safe, "bw"));
    case ColReadKind::kDict64: {
      llvm::Value* code = EmitUnpackMsbWithTail(b, mod, payload_ptr, safe_n,
                                                width, row, assume_safe, "d");
      return b.CreateLoad(i64, b.CreateInBoundsGEP(i64, dict_ptr, code));
    }
  }
  return b.getInt64(0);
}

// ============================================================================
// 4. TPC-H Q1 Compressed-Domain Fused GROUP BY + 6-Aggregate JIT Kernel
// ============================================================================
//
// Directly maps compressed OpDict codes for (returnflag, linestatus) into a
// dense group id `gid = (rf_code << 2) | ls_code` (0..15) and accumulates all
// 6 TPC-H Q1 aggregates straight from compressed streams in one pass!

struct Q1GroupSlot {
  int64_t sum_qty_lo{0};
  int64_t sum_qty_hi{0};
  int64_t sum_base_lo{0};
  int64_t sum_base_hi{0};
  int64_t sum_disc_price_lo{0};
  int64_t sum_disc_price_hi{0};
  int64_t sum_charge_lo{0};
  int64_t sum_charge_hi{0};
  int64_t sum_disc_lo{0};
  int64_t sum_disc_hi{0};
  uint64_t count{0};
  uint64_t pad{0};  // 96 bytes per slot (6 * 16B)
};

static_assert(sizeof(Q1GroupSlot) == 96);

struct Q1GroupSlot64 {
  int64_t sum_qty{0};
  int64_t sum_base{0};
  int64_t sum_disc_price{0};
  int64_t sum_charge{0};
  int64_t sum_disc{0};
  uint64_t count{0};
};

static_assert(sizeof(Q1GroupSlot64) == 48);

using Q1FusedFn = void (*)(
    const uint64_t* mask_words, uint32_t n, const uint8_t* rf_codes,
    uint32_t rf_safe_n, const uint8_t* ls_codes, uint32_t ls_safe_n,
    const uint8_t* qty_p, int64_t qty_base, uint32_t qty_sn,
    const int64_t* qty_dict, const uint8_t* ext_p, int64_t ext_base,
    uint32_t ext_sn, const uint8_t* disc_p, int64_t disc_base, uint32_t disc_sn,
    const uint8_t* tax_p, int64_t tax_base, uint32_t tax_sn, void* slots);

// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
auto& g_q1_fused_cache =
    *new jit_detail::SingleflightJitCache<uint64_t, KernelOwnerPtr>(
        256, 8ULL * 1024 * 1024);

KernelOwnerPtr GetQ1FusedKernel(uint8_t rf_cw, uint8_t ls_cw,
                                ColReadKind qty_kind, uint8_t qty_w,
                                uint8_t ext_bpv, uint8_t disc_w, uint8_t tax_w,
                                bool all_inside, bool use_i64,
                                double* compile_ms) {
  const uint64_t key = (static_cast<uint64_t>(rf_cw) << 50U) |
                       (static_cast<uint64_t>(ls_cw) << 42U) |
                       (static_cast<uint64_t>(qty_kind) << 34U) |
                       (static_cast<uint64_t>(qty_w) << 26U) |
                       (static_cast<uint64_t>(ext_bpv) << 18U) |
                       (static_cast<uint64_t>(disc_w) << 10U) |
                       (static_cast<uint64_t>(tax_w) << 2U) |
                       (all_inside ? 2ULL : 0ULL) | (use_i64 ? 1ULL : 0ULL);
  return LookupCachedKernelOwner(
      g_q1_fused_cache, key, compile_ms,
      [rf_cw, ls_cw, qty_kind, qty_w, ext_bpv, disc_w, tax_w, all_inside,
       use_i64]() -> KernelOwnerPtr {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_q1_fused", *ctx);
        llvm::IRBuilder<> b(*ctx);
        llvm::Type* ptr_ty = llvm::PointerType::getUnqual(*ctx);
        llvm::Type* i8 = b.getInt8Ty();
        llvm::Type* i32 = b.getInt32Ty();
        llvm::Type* i64 = b.getInt64Ty();
        llvm::Type* i128 = b.getInt128Ty();

        auto* fn_ty = llvm::FunctionType::get(
            b.getVoidTy(), {ptr_ty, i32, ptr_ty, i32,    ptr_ty, i32,   ptr_ty,
                            i64,    i32, ptr_ty, ptr_ty, i64,    i32,   ptr_ty,
                            i64,    i32, ptr_ty, i64,    i32,    ptr_ty},
            false);
        llvm::Function* fn = llvm::Function::Create(
            fn_ty, llvm::Function::ExternalLinkage, "q1_fused", mod.get());
        for (unsigned idx : {0U, 2U, 4U, 6U, 9U, 10U, 13U, 16U}) {
          fn->addParamAttr(idx, llvm::Attribute::NoAlias);
          fn->addParamAttr(idx, llvm::Attribute::ReadOnly);
        }
        fn->addParamAttr(19, llvm::Attribute::NoAlias);

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* exit_bb = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        auto* arg_mask = fn->getArg(0);
        auto* arg_n = b.CreateZExt(fn->getArg(1), i64);
        auto* arg_rf = fn->getArg(2);
        auto* arg_rf_sn = b.CreateZExt(fn->getArg(3), i64);
        auto* arg_ls = fn->getArg(4);
        auto* arg_ls_sn = b.CreateZExt(fn->getArg(5), i64);
        auto* arg_qty_p = fn->getArg(6);
        auto* arg_qty_b = fn->getArg(7);
        auto* arg_qty_sn = b.CreateZExt(fn->getArg(8), i64);
        auto* arg_qty_d = fn->getArg(9);
        auto* arg_ext_p = fn->getArg(10);
        auto* arg_ext_b = fn->getArg(11);
        auto* arg_ext_sn = b.CreateZExt(fn->getArg(12), i64);
        auto* arg_disc_p = fn->getArg(13);
        auto* arg_disc_b = fn->getArg(14);
        auto* arg_disc_sn = b.CreateZExt(fn->getArg(15), i64);
        auto* arg_tax_p = fn->getArg(16);
        auto* arg_tax_b = fn->getArg(17);
        auto* arg_tax_sn = b.CreateZExt(fn->getArg(18), i64);
        auto* arg_slots = fn->getArg(19);

        // Hoist minimum safe_n across all 6 compressed columns so the hot loop
        // runs with zero per-row tail-safety branches.
        auto min_u64 = [&](llvm::Value* a, llvm::Value* c) -> llvm::Value* {
          return b.CreateSelect(b.CreateICmpULT(a, c), a, c);
        };
        llvm::Value* safe_limit = arg_n;
        if (rf_cw > 0) {
          safe_limit = min_u64(safe_limit, arg_rf_sn);
        }
        if (ls_cw > 0) {
          safe_limit = min_u64(safe_limit, arg_ls_sn);
        }
        if (ColNeedsSafeTail(qty_kind, qty_w)) {
          safe_limit = min_u64(safe_limit, arg_qty_sn);
        }
        if (ColNeedsSafeTail(ColReadKind::kForBp, ext_bpv)) {
          safe_limit = min_u64(safe_limit, arg_ext_sn);
        }
        safe_limit = min_u64(safe_limit, arg_disc_sn);
        safe_limit = min_u64(safe_limit, arg_tax_sn);

        auto emit_row = [&](llvm::Value* row, bool assume_safe) {
          llvm::Value* rf_c = EmitUnpackMsbWithTail(
              b, mod.get(), arg_rf, arg_rf_sn, rf_cw, row, assume_safe, "rf");
          llvm::Value* ls_c = EmitUnpackMsbWithTail(
              b, mod.get(), arg_ls, arg_ls_sn, ls_cw, row, assume_safe, "ls");
          llvm::Value* gid =
              b.CreateAnd(b.CreateOr(b.CreateShl(rf_c, b.getInt64(2)), ls_c),
                          b.getInt64(15));
          const uint64_t slot_sz =
              use_i64 ? sizeof(Q1GroupSlot64) : sizeof(Q1GroupSlot);
          llvm::Value* slot_off = b.CreateMul(gid, b.getInt64(slot_sz));
          llvm::Value* slot_ptr = b.CreateInBoundsGEP(i8, arg_slots, slot_off);

          llvm::Value* qty = EmitReadCompressedValue(
              b, mod.get(), qty_kind, qty_w, arg_qty_p, arg_qty_b, arg_qty_sn,
              arg_qty_d, row, assume_safe);
          llvm::Value* ext = EmitReadCompressedValue(
              b, mod.get(), ColReadKind::kForBp, ext_bpv, arg_ext_p, arg_ext_b,
              arg_ext_sn,
              llvm::ConstantPointerNull::get(
                  llvm::cast<llvm::PointerType>(ptr_ty)),
              row, assume_safe);
          llvm::Value* disc = EmitReadCompressedValue(
              b, mod.get(), ColReadKind::kBitWeave, disc_w, arg_disc_p,
              arg_disc_b, arg_disc_sn,
              llvm::ConstantPointerNull::get(
                  llvm::cast<llvm::PointerType>(ptr_ty)),
              row, assume_safe);
          llvm::Value* tax = EmitReadCompressedValue(
              b, mod.get(), ColReadKind::kBitWeave, tax_w, arg_tax_p, arg_tax_b,
              arg_tax_sn,
              llvm::ConstantPointerNull::get(
                  llvm::cast<llvm::PointerType>(ptr_ty)),
              row, assume_safe);

          llvm::Type* acc_ty = use_i64 ? i64 : i128;
          auto widen = [&](llvm::Value* v) {
            return use_i64 ? v : b.CreateSExt(v, i128);
          };
          llvm::Value* qty_a = widen(qty);
          llvm::Value* ext_a = widen(ext);
          llvm::Value* disc_a = widen(disc);
          llvm::Value* tax_a = widen(tax);
          llvm::Value* c100 = llvm::ConstantInt::get(acc_ty, 100);
          llvm::Value* disc_price =
              b.CreateMul(ext_a, b.CreateSub(c100, disc_a));
          llvm::Value* charge =
              b.CreateMul(disc_price, b.CreateAdd(c100, tax_a));
          const uint64_t stride = use_i64 ? 8 : 16;
          const std::array<llvm::Value*, 5> deltas = {qty_a, ext_a, disc_price,
                                                      charge, disc_a};
          for (size_t fi = 0; fi < deltas.size(); ++fi) {
            llvm::Value* fp =
                b.CreateInBoundsGEP(i8, slot_ptr, b.getInt64(fi * stride));
            llvm::LoadInst* cur = b.CreateLoad(acc_ty, fp);
            cur->setAlignment(llvm::Align(8));
            llvm::StoreInst* st =
                b.CreateStore(b.CreateAdd(cur, deltas[fi]), fp);
            st->setAlignment(llvm::Align(8));
          }
          llvm::Value* cnt_p =
              b.CreateInBoundsGEP(i8, slot_ptr, b.getInt64(5 * stride));
          llvm::Value* cur_cnt = b.CreateLoad(i64, cnt_p);
          b.CreateStore(b.CreateAdd(cur_cnt, b.getInt64(1)), cnt_p);
        };

        if (all_inside) {
          auto emit_dense_range = [&](llvm::Value* start_row,
                                      llvm::Value* end_row, bool assume_safe,
                                      llvm::BasicBlock* done_bb,
                                      const char* tag) {
            llvm::BasicBlock* pred_bb = b.GetInsertBlock();
            auto* hdr =
                llvm::BasicBlock::Create(*ctx, std::string(tag) + ".hdr", fn);
            auto* body =
                llvm::BasicBlock::Create(*ctx, std::string(tag) + ".body", fn);
            b.CreateBr(hdr);
            b.SetInsertPoint(hdr);
            auto* row = b.CreatePHI(i64, 2);
            row->addIncoming(start_row, pred_bb);
            b.CreateCondBr(b.CreateICmpULT(row, end_row), body, done_bb);
            b.SetInsertPoint(body);
            emit_row(row, assume_safe);
            llvm::BasicBlock* latch = b.GetInsertBlock();
            row->addIncoming(b.CreateAdd(row, b.getInt64(1)), latch);
            b.CreateBr(hdr);
          };
          auto* tail_entry = llvm::BasicBlock::Create(*ctx, "tail.entry", fn);
          emit_dense_range(b.getInt64(0), safe_limit, true, tail_entry, "fast");
          b.SetInsertPoint(tail_entry);
          emit_dense_range(safe_limit, arg_n, false, exit_bb, "tail");
        } else {
          llvm::Function* cttz64 =
              IntrinsicDecl(mod.get(), llvm::Intrinsic::cttz, {i64});
          llvm::Value* nwords =
              b.CreateLShr(b.CreateAdd(arg_n, b.getInt64(63)), b.getInt64(6));
          llvm::Value* fast_words = b.CreateLShr(safe_limit, b.getInt64(6));
          auto emit_sparse_words = [&](llvm::Value* start_w, llvm::Value* end_w,
                                       bool assume_safe,
                                       llvm::BasicBlock* done_bb,
                                       const char* tag) {
            llvm::BasicBlock* pred_bb = b.GetInsertBlock();
            auto* word_hdr =
                llvm::BasicBlock::Create(*ctx, std::string(tag) + ".whdr", fn);
            auto* word_load =
                llvm::BasicBlock::Create(*ctx, std::string(tag) + ".wld", fn);
            auto* bit_hdr =
                llvm::BasicBlock::Create(*ctx, std::string(tag) + ".bhdr", fn);
            auto* bit_body =
                llvm::BasicBlock::Create(*ctx, std::string(tag) + ".bbody", fn);
            auto* word_next =
                llvm::BasicBlock::Create(*ctx, std::string(tag) + ".wnxt", fn);
            b.CreateBr(word_hdr);

            b.SetInsertPoint(word_hdr);
            auto* wi = b.CreatePHI(i64, 2);
            wi->addIncoming(start_w, pred_bb);
            b.CreateCondBr(b.CreateICmpULT(wi, end_w), word_load, done_bb);

            b.SetInsertPoint(word_load);
            llvm::Value* wval =
                b.CreateLoad(i64, b.CreateInBoundsGEP(i64, arg_mask, wi));
            llvm::Value* row_base = b.CreateShl(wi, b.getInt64(6));
            b.CreateCondBr(b.CreateICmpEQ(wval, b.getInt64(0)), word_next,
                           bit_hdr);

            b.SetInsertPoint(bit_hdr);
            auto* cur_w = b.CreatePHI(i64, 2);
            cur_w->addIncoming(wval, word_load);
            b.CreateCondBr(b.CreateICmpNE(cur_w, b.getInt64(0)), bit_body,
                           word_next);

            b.SetInsertPoint(bit_body);
            llvm::Value* tz = b.CreateCall(cttz64, {cur_w, b.getTrue()});
            llvm::Value* next_w =
                b.CreateAnd(cur_w, b.CreateSub(cur_w, b.getInt64(1)));
            llvm::Value* row = b.CreateAdd(row_base, tz);
            emit_row(row, assume_safe);
            llvm::BasicBlock* latch = b.GetInsertBlock();
            cur_w->addIncoming(next_w, latch);
            b.CreateBr(bit_hdr);

            b.SetInsertPoint(word_next);
            wi->addIncoming(b.CreateAdd(wi, b.getInt64(1)), word_next);
            b.CreateBr(word_hdr);
          };
          auto* tail_entry = llvm::BasicBlock::Create(*ctx, "stail.entry", fn);
          emit_sparse_words(b.getInt64(0), fast_words, true, tail_entry,
                            "sfast");
          b.SetInsertPoint(tail_entry);
          emit_sparse_words(fast_words, nwords, false, exit_bb, "stail");
        }

        b.SetInsertPoint(exit_bb);
        b.CreateRetVoid();

        return CompileKernelOwner(std::move(mod), std::move(ctx), "q1_fused");
      });
}

// Helper: prepare a CompressedColDesc for a row-group column (with optional
// host-endian dict storage).
bool PrepareCompressedCol(const RegionSlice& reg, CompressedColDesc* desc,
                          std::array<int64_t, 64>* dict_buf) noexcept {
  desc->has_max_abs = false;
  desc->max_abs = 0;
  auto set_base_offset_max_abs = [&](int64_t base, uint64_t max_off) {
    const __int128_t hi =
        static_cast<__int128_t>(base) + static_cast<__int128_t>(max_off);
    if (hi <= static_cast<__int128_t>(std::numeric_limits<int64_t>::max())) {
      desc->max_abs =
          std::max(AbsI64ToU64(base), AbsI64ToU64(static_cast<int64_t>(hi)));
      desc->has_max_abs = true;
    }
  };
  switch (reg.scheme) {
    case PaxChunk::Scheme::kConst:
      if (reg.Size() < 8) {
        return false;
      }
      desc->kind = ColReadKind::kConst;
      desc->width = 0;
      desc->base = static_cast<int64_t>(ReadBE64(reg.begin));
      desc->safe_n = reg.rows;
      desc->max_abs = AbsI64ToU64(desc->base);
      desc->has_max_abs = true;
      return true;
    case PaxChunk::Scheme::kPlain:
      if (reg.Size() < static_cast<size_t>(reg.rows) * 8) {
        return false;
      }
      desc->kind = ColReadKind::kPlain;
      desc->width = 8;
      desc->payload = reinterpret_cast<const uint8_t*>(reg.begin);
      desc->safe_n = reg.rows;
      return true;
    case PaxChunk::Scheme::kForBp: {
      const uint32_t bpv = reg.param;
      if (bpv == 0 || bpv > 8 ||
          reg.Size() < 8 + (static_cast<size_t>(reg.rows) * bpv)) {
        return false;
      }
      desc->kind = ColReadKind::kForBp;
      desc->width = static_cast<uint8_t>(bpv);
      desc->base = static_cast<int64_t>(ReadBE64(reg.begin));
      desc->payload = reinterpret_cast<const uint8_t*>(reg.begin + 8);
      const bool needs_tail = (bpv == 3 || bpv == 5 || bpv == 6 || bpv == 7);
      desc->safe_n = (needs_tail && reg.rows > 0) ? (reg.rows - 1) : reg.rows;
      if (bpv <= 7) {
        set_base_offset_max_abs(desc->base, (uint64_t{1} << (bpv * 8U)) - 1ULL);
      }
      return true;
    }
    case PaxChunk::Scheme::kBitWeave: {
      if (reg.Size() < 9) {
        return false;
      }
      const uint32_t w = static_cast<uint8_t>(reg.begin[8]);
      if (w == 0 || w > 56) {
        return false;
      }
      const size_t payload_bytes = reg.Size() - 9;
      if (payload_bytes < (static_cast<size_t>(reg.rows) * w + 7) / 8) {
        return false;
      }
      desc->kind = ColReadKind::kBitWeave;
      desc->width = static_cast<uint8_t>(w);
      desc->base = static_cast<int64_t>(ReadBE64(reg.begin));
      desc->payload = reinterpret_cast<const uint8_t*>(reg.begin + 9);
      desc->safe_n = SafeBitUnpackCount(payload_bytes, reg.rows, w);
      set_base_offset_max_abs(desc->base, (uint64_t{1} << w) - 1ULL);
      return true;
    }
    case PaxChunk::Scheme::kDict:
    case PaxChunk::Scheme::kOpDict: {
      const auto pd = ParseIntDict(reg);
      if (!pd.valid || pd.ncodes == 0 || pd.ncodes > 64 || pd.cw > 56 ||
          dict_buf == nullptr) {
        return false;
      }
      dict_buf->fill(0);
      uint64_t max_abs = 0;
      for (uint16_t c = 0; c < pd.ncodes; ++c) {
        const auto dv = static_cast<int64_t>(
            ReadBE64(pd.dict_be64 + (static_cast<size_t>(c) * 8)));
        (*dict_buf)[c] = dv;
        max_abs = std::max(max_abs, AbsI64ToU64(dv));
      }
      desc->kind = ColReadKind::kDict64;
      desc->width = pd.cw;
      desc->payload = pd.codes;
      desc->safe_n = SafeBitUnpackCount(pd.codes_bytes, reg.rows, pd.cw);
      desc->dict_vals = dict_buf->data();
      desc->max_abs = max_abs;
      desc->has_max_abs = true;
      return true;
    }
    default:
      return false;
  }
}

inline __int128_t CombineI128(int64_t lo, int64_t hi) noexcept {
  return (static_cast<__int128_t>(hi) << 64) |
         static_cast<__int128_t>(static_cast<uint64_t>(lo));
}

using PlainMaskFn = uint32_t (*)(const uint8_t* data, uint32_t n, int64_t lo,
                                 int64_t hi, uint64_t* mask_words);
using ForBpMaskFn = uint32_t (*)(const uint8_t* payload, uint32_t n,
                                 uint64_t u_lo, uint64_t u_span,
                                 uint64_t* mask_words);
using SubRegionDecodeNumericFn = bool (*)(const char* region, size_t region_len,
                                          PaxChunk::Scheme scheme,
                                          uint32_t param, uint32_t n,
                                          int64_t* dst);
using SubRegionMatchVarcharFn =
    bool (*)(const char* region, size_t region_len, PaxChunk::Scheme scheme,
             uint32_t param, uint32_t n, const std::string* needles,
             size_t num_needles, bool and_mode, uint64_t* mask_words,
             uint32_t* alive_out, uint64_t* decompressed_bytes_out);
using UniversalIntMaskFn = uint32_t (*)(SubRegionDecodeNumericFn decode_fn,
                                        const char* region, size_t region_len,
                                        uint32_t scheme, uint32_t param,
                                        uint32_t n, int64_t lo, int64_t hi,
                                        uint64_t* mask_words);
using UniversalDoubleMaskFn = uint32_t (*)(SubRegionDecodeNumericFn decode_fn,
                                           const char* region,
                                           size_t region_len, uint32_t scheme,
                                           uint32_t param, uint32_t n,
                                           double lo, double hi,
                                           uint64_t* mask_words);
using UniversalVarcharInMaskFn = uint32_t (*)(
    SubRegionMatchVarcharFn match_fn, const char* region, size_t region_len,
    uint32_t scheme, uint32_t param, uint32_t n, const std::string* needles,
    size_t num_needles, uint64_t* mask_words, uint64_t* decompressed_bytes_out);

enum class UniversalKernelKind : uint8_t {
  kPlainMask = 1,
  kForBpMask = 2,
  kUniversalIntMask = 9,
  kUniversalDoubleMask = 10,
  kUniversalVarcharInMask = 11,
};

constexpr uint64_t MakeUniversalKernelKey(UniversalKernelKind kind,
                                          uint32_t params) noexcept {
  return (static_cast<uint64_t>(kind) << 32) | static_cast<uint64_t>(params);
}

// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
auto& g_universal_kernel_cache =
    *new jit_detail::SingleflightJitCache<uint64_t, KernelOwnerPtr>(
        512, 16ULL * 1024 * 1024);

template <typename Fn, typename BuildFn>
KernelLease<Fn> LookupUniversalKernelLease(uint64_t key, double* compile_ms,
                                           BuildFn&& build_fn) {
  static thread_local jit_detail::BoundedTlsJitCache<uint64_t, KernelOwnerPtr,
                                                     64>
      tl_cache;
  return LookupTlsKernelLease<Fn>(
      g_universal_kernel_cache, tl_cache, key, compile_ms,
      [&]() -> KernelOwnerPtr {
        const auto t0 = Clock::now();
        auto built = build_fn();
        if (built && built->compile_ms == 0.0) {
          built->compile_ms =
              std::chrono::duration<double, std::milli>(Clock::now() - t0)
                  .count();
        }
        return built;
      });
}

template <typename Vec4EmitFn, typename ScalarEmitFn>
void EmitWordMaskLoop(JitKernelUnit& u, llvm::Function* fn, bool and_mode,
                      llvm::Value* n_arg, llvm::Value* mask_p,
                      llvm::Value* extra_go, llvm::BasicBlock* fail_bb,
                      Vec4EmitFn&& emit_vec4, ScalarEmitFn&& emit_hit) {
  llvm::LLVMContext& ctx = *u.ctx;
  llvm::IRBuilder<>& b = u.b;
  llvm::Type* i32 = u.i32;
  llvm::Type* i64 = u.i64;
  llvm::BasicBlock* entry_bb = b.GetInsertBlock();
  auto* wloop = llvm::BasicBlock::Create(ctx, "wloop", fn);
  auto* bloop_hdr = llvm::BasicBlock::Create(ctx, "bloop.hdr", fn);
  auto* bloop_body = llvm::BasicBlock::Create(ctx, "bloop.body", fn);
  auto* wstore = llvm::BasicBlock::Create(ctx, "wstore", fn);
  auto* exit_bb = llvm::BasicBlock::Create(ctx, "exit", fn);

  llvm::Value* nwords = b.CreateLShr(b.CreateAdd(n_arg, b.getInt32(63)), 6);
  llvm::Value* go = b.CreateICmpNE(nwords, b.getInt32(0));
  if (extra_go != nullptr) {
    go = b.CreateAnd(extra_go, go);
  }
  llvm::BasicBlock* zero_pred = (fail_bb != nullptr) ? fail_bb : entry_bb;
  b.CreateCondBr(go, wloop, (fail_bb != nullptr) ? fail_bb : exit_bb);

  if (fail_bb != nullptr) {
    b.SetInsertPoint(fail_bb);
    llvm::Value* fail_bytes = b.CreateShl(b.CreateZExt(nwords, i64), 3);
    b.CreateMemSet(mask_p, b.getInt8(0), fail_bytes, llvm::MaybeAlign(8));
    b.CreateBr(exit_bb);
  }

  b.SetInsertPoint(wloop);
  auto* wi = b.CreatePHI(i32, 2);
  auto* alive = b.CreatePHI(i32, 2);
  wi->addIncoming(b.getInt32(0), entry_bb);
  alive->addIncoming(b.getInt32(0), entry_bb);
  llvm::Value* base_r = b.CreateShl(wi, 6);
  llvm::Value* rem = b.CreateSub(n_arg, base_r);
  llvm::Value* wlen =
      b.CreateSelect(b.CreateICmpUGT(rem, b.getInt32(64)), b.getInt32(64), rem);
  llvm::BasicBlock* scalar_pred = wloop;
  llvm::Value* init_bi = b.getInt32(0);
  llvm::Value* init_word = b.getInt64(0);
  emit_vec4(base_r, wlen, bloop_hdr, &scalar_pred, &init_bi, &init_word);
  if (b.GetInsertBlock()->getTerminator() == nullptr) {
    b.CreateBr(bloop_hdr);
  }

  b.SetInsertPoint(bloop_hdr);
  auto* bi = b.CreatePHI(i32, 2);
  auto* word = b.CreatePHI(i64, 2);
  bi->addIncoming(init_bi, scalar_pred);
  word->addIncoming(init_word, scalar_pred);
  b.CreateCondBr(b.CreateICmpULT(bi, wlen), bloop_body, wstore);

  b.SetInsertPoint(bloop_body);
  llvm::Value* r_idx = b.CreateZExt(b.CreateAdd(base_r, bi), i64);
  llvm::Value* ok = emit_hit(r_idx);
  llvm::Value* bit = b.CreateShl(b.CreateZExt(ok, i64), b.CreateZExt(bi, i64));
  llvm::Value* next_word = b.CreateOr(word, bit);
  llvm::Value* next_bi = b.CreateAdd(bi, b.getInt32(1));
  bi->addIncoming(next_bi, b.GetInsertBlock());
  word->addIncoming(next_word, b.GetInsertBlock());
  b.CreateBr(bloop_hdr);

  b.SetInsertPoint(wstore);
  llvm::Value* mp = b.CreateGEP(i64, mask_p, b.CreateZExt(wi, i64));
  llvm::Value* out_w = word;
  if (and_mode) {
    out_w = b.CreateAnd(b.CreateLoad(i64, mp), word);
  }
  b.CreateStore(out_w, mp);
  llvm::Function* ctpop =
      IntrinsicDecl(u.mod.get(), llvm::Intrinsic::ctpop, {i64});
  llvm::Value* pop = b.CreateTrunc(b.CreateCall(ctpop, {out_w}), i32);
  llvm::Value* next_alive = b.CreateAdd(alive, pop);
  llvm::Value* next_wi = b.CreateAdd(wi, b.getInt32(1));
  wi->addIncoming(next_wi, wstore);
  alive->addIncoming(next_alive, wstore);
  b.CreateCondBr(b.CreateICmpULT(next_wi, nwords), wloop, exit_bb);

  b.SetInsertPoint(exit_bb);
  auto* res = b.CreatePHI(i32, 2);
  res->addIncoming(b.getInt32(0), zero_pred);
  res->addIncoming(next_alive, wstore);
  b.CreateRet(res);
}

template <typename HitVec4Fn>
void EmitVec4MaskLoop(JitKernelUnit& u, llvm::Function* fn, llvm::Value* base_r,
                      llvm::Value* wlen, llvm::BasicBlock* bloop_hdr,
                      llvm::BasicBlock** scalar_pred, llvm::Value** init_bi,
                      llvm::Value** init_word, HitVec4Fn&& emit_vec4_hit) {
  llvm::LLVMContext& ctx = *u.ctx;
  llvm::IRBuilder<>& b = u.b;
  llvm::Type* i4 = llvm::Type::getIntNTy(ctx, 4);
  llvm::BasicBlock* entry_from = b.GetInsertBlock();
  auto* vbloop_hdr = llvm::BasicBlock::Create(ctx, "vbloop.hdr", fn, bloop_hdr);
  auto* vbloop_body =
      llvm::BasicBlock::Create(ctx, "vbloop.body", fn, bloop_hdr);
  llvm::Value* vec_wlen = b.CreateAnd(wlen, b.getInt32(~uint32_t{3}));
  b.CreateBr(vbloop_hdr);

  b.SetInsertPoint(vbloop_hdr);
  auto* vbi = b.CreatePHI(u.i32, 2);
  auto* vword = b.CreatePHI(u.i64, 2);
  vbi->addIncoming(b.getInt32(0), entry_from);
  vword->addIncoming(b.getInt64(0), entry_from);
  b.CreateCondBr(b.CreateICmpULT(vbi, vec_wlen), vbloop_body, bloop_hdr);

  b.SetInsertPoint(vbloop_body);
  llvm::Value* vr_idx = b.CreateZExt(b.CreateAdd(base_r, vbi), u.i64);
  llvm::Value* ok_v = emit_vec4_hit(vr_idx);
  llvm::Value* bits4 = b.CreateZExt(b.CreateBitCast(ok_v, i4), u.i64);
  llvm::Value* next_vword =
      b.CreateOr(vword, b.CreateShl(bits4, b.CreateZExt(vbi, u.i64)));
  llvm::Value* next_vbi = b.CreateAdd(vbi, b.getInt32(4));
  vbi->addIncoming(next_vbi, vbloop_body);
  vword->addIncoming(next_vword, vbloop_body);
  b.CreateBr(vbloop_hdr);

  *scalar_pred = vbloop_hdr;
  *init_bi = vbi;
  *init_word = vword;
}

KernelLease<PlainMaskFn> GetPlainMaskKernel(bool and_mode, double* compile_ms) {
  const uint64_t key = MakeUniversalKernelKey(UniversalKernelKind::kPlainMask,
                                              and_mode ? 1U : 0U);
  return LookupUniversalKernelLease<PlainMaskFn>(key, compile_ms, [and_mode]() {
    JitKernelUnit u("pax_plain_mask");
    llvm::IRBuilder<>& b = u.b;
    auto* fn = u.CreateFn(u.i32, {u.ptr, u.i32, u.i64, u.i64, u.ptr});
    auto* data_p = fn->getArg(0);
    auto* n_arg = fn->getArg(1);
    auto* lo_arg = fn->getArg(2);
    auto* hi_arg = fn->getArg(3);
    auto* mask_p = fn->getArg(4);
    auto* v4i64 = llvm::FixedVectorType::get(u.i64, 4);

    auto* entry = llvm::BasicBlock::Create(*u.ctx, "entry", fn);
    b.SetInsertPoint(entry);
    llvm::Value* lo_v = b.CreateVectorSplat(4, lo_arg);
    llvm::Value* hi_v = b.CreateVectorSplat(4, hi_arg);
    llvm::Function* bswap_v4 =
        IntrinsicDecl(u.mod.get(), llvm::Intrinsic::bswap, {v4i64});
    llvm::Function* bswap_s =
        IntrinsicDecl(u.mod.get(), llvm::Intrinsic::bswap, {u.i64});
    EmitWordMaskLoop(
        u, fn, and_mode, n_arg, mask_p, nullptr, nullptr,
        [&](llvm::Value* base_r, llvm::Value* wlen, llvm::BasicBlock* bhdr,
            llvm::BasicBlock** spred, llvm::Value** ibi, llvm::Value** iword) {
          EmitVec4MaskLoop(
              u, fn, base_r, wlen, bhdr, spred, ibi, iword,
              [&](llvm::Value* vr_idx) {
                llvm::Value* raw_v = b.CreateAlignedLoad(
                    v4i64, b.CreateGEP(u.i64, data_p, vr_idx), llvm::Align(1));
                llvm::Value* val_v = b.CreateCall(bswap_v4, {raw_v});
                return b.CreateAnd(b.CreateICmpSGE(val_v, lo_v),
                                   b.CreateICmpSLE(val_v, hi_v));
              });
        },
        [&](llvm::Value* r_idx) {
          llvm::Value* raw_be = b.CreateAlignedLoad(
              u.i64, b.CreateGEP(u.i64, data_p, r_idx), llvm::Align(1));
          llvm::Value* val = b.CreateCall(bswap_s, {raw_be});
          return b.CreateAnd(b.CreateICmpSGE(val, lo_arg),
                             b.CreateICmpSLE(val, hi_arg));
        });
    return u.Compile();
  });
}

KernelLease<ForBpMaskFn> GetForBpMaskKernel(uint32_t bpv, bool and_mode,
                                            double* compile_ms) {
  const uint64_t key = MakeUniversalKernelKey(
      UniversalKernelKind::kForBpMask, (bpv << 1) | (and_mode ? 1U : 0U));
  return LookupUniversalKernelLease<ForBpMaskFn>(
      key, compile_ms, [bpv, and_mode]() {
        JitKernelUnit u("pax_forbp_mask");
        llvm::IRBuilder<>& b = u.b;
        auto* fn = u.CreateFn(u.i32, {u.ptr, u.i32, u.i64, u.i64, u.ptr});
        auto* pay_p = fn->getArg(0);
        auto* n_arg = fn->getArg(1);
        auto* ulo_arg = fn->getArg(2);
        auto* uspan_arg = fn->getArg(3);
        auto* mask_p = fn->getArg(4);
        const bool use_vec4 = (bpv == 1 || bpv == 2 || bpv == 4 || bpv == 8);

        auto* entry = llvm::BasicBlock::Create(*u.ctx, "entry", fn);
        b.SetInsertPoint(entry);
        llvm::Value* ulo_v =
            use_vec4 ? b.CreateVectorSplat(4, ulo_arg) : nullptr;
        llvm::Value* uspan_v =
            use_vec4 ? b.CreateVectorSplat(4, uspan_arg) : nullptr;
        EmitWordMaskLoop(
            u, fn, and_mode, n_arg, mask_p, nullptr, nullptr,
            [&](llvm::Value* base_r, llvm::Value* wlen, llvm::BasicBlock* bhdr,
                llvm::BasicBlock** spred, llvm::Value** ibi,
                llvm::Value** iword) {
              if (!use_vec4) {
                return;
              }
              EmitVec4MaskLoop(
                  u, fn, base_r, wlen, bhdr, spred, ibi, iword,
                  [&](llvm::Value* vr_idx) {
                    llvm::Value* off_v =
                        EmitLoadForBpOffsetVec4(b, pay_p, vr_idx, bpv);
                    return b.CreateICmpULE(b.CreateSub(off_v, ulo_v), uspan_v);
                  });
            },
            [&](llvm::Value* r_idx) {
              llvm::Value* off =
                  EmitLoadForBpOffset(b, pay_p, r_idx, bpv, false);
              return b.CreateICmpULE(b.CreateSub(off, ulo_arg), uspan_arg);
            });
        return u.Compile();
      });
}

KernelOwnerPtr BuildUniversalNumericMaskKernel(bool is_double, bool has_lo,
                                               bool lo_inc, bool has_hi,
                                               bool hi_inc, bool and_mode) {
  JitKernelUnit u(is_double ? "pax_univ_f64_mask" : "pax_univ_i64_mask");
  llvm::IRBuilder<>& b = u.b;
  llvm::Type* val_ty = is_double ? u.f64 : u.i64;
  auto* fn = u.CreateFn(
      u.i32, {u.ptr, u.ptr, u.i64, u.i32, u.i32, u.i32, val_ty, val_ty, u.ptr});
  auto* dec_fn = fn->getArg(0);
  auto* reg_p = fn->getArg(1);
  auto* rlen = fn->getArg(2);
  auto* sch = fn->getArg(3);
  auto* prm = fn->getArg(4);
  auto* n_arg = fn->getArg(5);
  auto* lo_arg = fn->getArg(6);
  auto* hi_arg = fn->getArg(7);
  auto* mask_p = fn->getArg(8);

  auto* entry = llvm::BasicBlock::Create(*u.ctx, "entry", fn);
  auto* dec_fail = llvm::BasicBlock::Create(*u.ctx, "dec.fail", fn);
  b.SetInsertPoint(entry);
  auto* buf =
      b.CreateAlloca(llvm::ArrayType::get(u.i64, 1024), nullptr, "l1_buf");
  buf->setAlignment(llvm::Align(32));
  auto* dec_ty = llvm::FunctionType::get(
      u.i1, {u.ptr, u.i64, u.i8, u.i32, u.i32, u.ptr}, false);
  llvm::Value* dec_ok = b.CreateCall(
      dec_ty, dec_fn, {reg_p, rlen, b.CreateTrunc(sch, u.i8), prm, n_arg, buf});
  EmitWordMaskLoop(
      u, fn, and_mode, n_arg, mask_p, dec_ok, dec_fail,
      [](llvm::Value*, llvm::Value*, llvm::BasicBlock*, llvm::BasicBlock**,
         llvm::Value**, llvm::Value**) {},
      [&](llvm::Value* r_idx) -> llvm::Value* {
        llvm::Value* raw = b.CreateLoad(u.i64, b.CreateGEP(u.i64, buf, r_idx));
        if (!is_double) {
          return b.CreateAnd(b.CreateICmpSGE(raw, lo_arg),
                             b.CreateICmpSLE(raw, hi_arg));
        }
        llvm::Value* val = b.CreateBitCast(raw, u.f64);
        llvm::Value* ok = b.getInt1(true);
        if (has_lo) {
          ok = b.CreateAnd(ok, lo_inc ? b.CreateFCmpOGE(val, lo_arg)
                                      : b.CreateFCmpOGT(val, lo_arg));
        }
        if (has_hi) {
          ok = b.CreateAnd(ok, hi_inc ? b.CreateFCmpOLE(val, hi_arg)
                                      : b.CreateFCmpOLT(val, hi_arg));
        }
        return ok;
      });
  return u.Compile();
}

KernelLease<UniversalIntMaskFn> GetUniversalIntMaskKernel(bool and_mode,
                                                          double* compile_ms) {
  const uint64_t key = MakeUniversalKernelKey(
      UniversalKernelKind::kUniversalIntMask, and_mode ? 1U : 0U);
  return LookupUniversalKernelLease<UniversalIntMaskFn>(
      key, compile_ms, [and_mode]() {
        return BuildUniversalNumericMaskKernel(false, true, true, true, true,
                                               and_mode);
      });
}

KernelLease<UniversalDoubleMaskFn> GetUniversalDoubleMaskKernel(
    bool has_lo, bool lo_inc, bool has_hi, bool hi_inc, bool and_mode,
    double* compile_ms) {
  const uint64_t key = MakeUniversalKernelKey(
      UniversalKernelKind::kUniversalDoubleMask,
      (has_lo ? 16U : 0U) | (lo_inc ? 8U : 0U) | (has_hi ? 4U : 0U) |
          (hi_inc ? 2U : 0U) | (and_mode ? 1U : 0U));
  return LookupUniversalKernelLease<UniversalDoubleMaskFn>(
      key, compile_ms, [has_lo, lo_inc, has_hi, hi_inc, and_mode]() {
        return BuildUniversalNumericMaskKernel(true, has_lo, lo_inc, has_hi,
                                               hi_inc, and_mode);
      });
}

KernelLease<UniversalVarcharInMaskFn> GetUniversalVarcharInMaskKernel(
    bool and_mode, double* compile_ms) {
  const uint64_t key = MakeUniversalKernelKey(
      UniversalKernelKind::kUniversalVarcharInMask, and_mode ? 1U : 0U);
  return LookupUniversalKernelLease<UniversalVarcharInMaskFn>(
      key, compile_ms, [and_mode]() {
        JitKernelUnit u("pax_univ_vc_mask");
        llvm::IRBuilder<>& b = u.b;
        auto* fn = u.CreateFn(u.i32, {u.ptr, u.ptr, u.i64, u.i32, u.i32, u.i32,
                                      u.ptr, u.i64, u.ptr, u.ptr});
        auto* m_fn = fn->getArg(0);
        auto* reg_p = fn->getArg(1);
        auto* rlen = fn->getArg(2);
        auto* sch = fn->getArg(3);
        auto* prm = fn->getArg(4);
        auto* n_arg = fn->getArg(5);
        auto* needles = fn->getArg(6);
        auto* nneed = fn->getArg(7);
        auto* mask_p = fn->getArg(8);
        auto* decomp_bytes_p = fn->getArg(9);

        auto* entry = llvm::BasicBlock::Create(*u.ctx, "entry", fn);
        auto* ok_bb = llvm::BasicBlock::Create(*u.ctx, "ok", fn);
        auto* fail_bb = llvm::BasicBlock::Create(*u.ctx, "fail", fn);
        b.SetInsertPoint(entry);
        auto* alive_slot = b.CreateAlloca(u.i32, nullptr, "alive");
        b.CreateStore(b.getInt32(0), alive_slot);
        auto* m_ty =
            llvm::FunctionType::get(u.i1,
                                    {u.ptr, u.i64, u.i8, u.i32, u.i32, u.ptr,
                                     u.i64, u.i1, u.ptr, u.ptr, u.ptr},
                                    false);
        llvm::Value* ok = b.CreateCall(
            m_ty, m_fn,
            {reg_p, rlen, b.CreateTrunc(sch, u.i8), prm, n_arg, needles, nneed,
             b.getInt1(and_mode), mask_p, alive_slot, decomp_bytes_p});
        b.CreateCondBr(ok, ok_bb, fail_bb);

        b.SetInsertPoint(ok_bb);
        b.CreateRet(b.CreateLoad(u.i32, alive_slot));

        b.SetInsertPoint(fail_bb);
        llvm::Value* nwords =
            b.CreateLShr(b.CreateAdd(n_arg, b.getInt32(63)), 6);
        b.CreateMemSet(mask_p, b.getInt8(0),
                       b.CreateShl(b.CreateZExt(nwords, u.i64), 3),
                       llvm::MaybeAlign(8));
        b.CreateRet(b.getInt32(0));
        return u.Compile();
      });
}

#endif  // TINYLAMB_HAS_LLVM

// FilterMask*Slice / EvalChunk*Mask follow after ALP helpers.

constexpr std::array<double, 19> kAlpPow10 = {
    1e0,  1e1,  1e2,  1e3,  1e4,  1e5,  1e6,  1e7,  1e8,  1e9,
    1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18,
};

struct ParsedAlpRegion {
  uint8_t exp{0};
  PaxChunk::Scheme backend{PaxChunk::Scheme::kPlain};
  RegionSlice inner;
  bool valid{false};
};

// Parse a zero-exception kAlp region so its inner integer mantissa stream can
// be evaluated directly in the compressed domain.
ParsedAlpRegion ParseZeroExcAlp(const RegionSlice& reg) noexcept {
  ParsedAlpRegion out;
  if (reg.scheme != PaxChunk::Scheme::kAlp || reg.Size() < 4) {
    return out;
  }
  const auto exp = static_cast<uint8_t>(reg.begin[0]);
  const auto backend =
      static_cast<PaxChunk::Scheme>(static_cast<uint8_t>(reg.begin[1]));
  const uint16_t nexc = ReadBE16(reg.begin + 2);
  if (exp > 18 || nexc != 0) {
    return out;
  }
  if (backend != PaxChunk::Scheme::kBitWeave &&
      backend != PaxChunk::Scheme::kDict &&
      backend != PaxChunk::Scheme::kConst) {
    return out;
  }
  out.exp = exp;
  out.backend = backend;
  out.inner.begin = reg.begin + 4;
  out.inner.end = reg.end;
  out.inner.scheme = backend;
  out.inner.param = 0;
  out.inner.rows = reg.rows;
  out.valid = true;
  return out;
}

// Convert a DOUBLE range predicate into an IEEE-754-exact closed integer
// mantissa interval [m_lo, m_hi] under `v == static_cast<double>(m) / 10^exp`.
// Returns false if bounds exceed safe int64 mantissa range (caller falls back).
bool DoubleRangeToAlpMantissaRange(const PaxDoubleRangePred& pred, uint8_t exp,
                                   ClosedRange* out) noexcept {
  if ((pred.has_lo && std::isnan(pred.lo)) ||
      (pred.has_hi && std::isnan(pred.hi))) {
    out->empty = true;
    return true;
  }
  const double factor = kAlpPow10[exp];
  constexpr double kSafeLimit = 4.5e15;  // well inside exact 53-bit double int

  int64_t m_lo = std::numeric_limits<int64_t>::min();
  if (pred.has_lo) {
    if (pred.lo == std::numeric_limits<double>::infinity()) {
      out->empty = true;
      return true;
    }
    if (pred.lo != -std::numeric_limits<double>::infinity()) {
      const double scaled = pred.lo * factor;
      if (!std::isfinite(scaled) || std::abs(scaled) > kSafeLimit) {
        return false;
      }
      auto m = static_cast<int64_t>(std::floor(scaled)) - 2;
      auto satisfies_lo = [&](int64_t cand) {
        const double v = static_cast<double>(cand) / factor;
        return pred.lo_inclusive ? (v >= pred.lo) : (v > pred.lo);
      };
      int guard = 0;
      while (!satisfies_lo(m) && guard++ < 8) {
        ++m;
      }
      if (!satisfies_lo(m)) {
        return false;
      }
      m_lo = m;
    }
  }

  int64_t m_hi = std::numeric_limits<int64_t>::max();
  if (pred.has_hi) {
    if (pred.hi == -std::numeric_limits<double>::infinity()) {
      out->empty = true;
      return true;
    }
    if (pred.hi != std::numeric_limits<double>::infinity()) {
      const double scaled = pred.hi * factor;
      if (!std::isfinite(scaled) || std::abs(scaled) > kSafeLimit) {
        return false;
      }
      auto m = static_cast<int64_t>(std::ceil(scaled)) + 2;
      auto satisfies_hi = [&](int64_t cand) {
        const double v = static_cast<double>(cand) / factor;
        return pred.hi_inclusive ? (v <= pred.hi) : (v < pred.hi);
      };
      int guard = 0;
      while (!satisfies_hi(m) && guard++ < 8) {
        --m;
      }
      if (!satisfies_hi(m)) {
        return false;
      }
      m_hi = m;
    }
  }

  out->lo = m_lo;
  out->hi = m_hi;
  out->empty = (m_lo > m_hi);
  return true;
}

#ifdef TINYLAMB_HAS_LLVM

// Helpers deleted (moved to native slice path).

// Evaluate a DOUBLE range predicate directly on a compressed zero-exception
// kAlp region (kConst / kBitWeave / kDict<=64) into `mask_words`.
// Returns std::nullopt when no compressed-domain evaluator applies.
std::optional<uint32_t> TryFilterZeroExcAlpSlice(
    const RegionSlice& reg, const PaxDoubleRangePred& pred, bool and_mode,
    uint64_t* mask_words, PaxJitStats* stats, bool record_telemetry,
    bool standalone_subregion) {
  const uint32_t n = reg.rows;
  const uint32_t nwords = (n + 63) / 64;
  const auto alp = ParseZeroExcAlp(reg);
  if (!alp.valid) {
    return std::nullopt;
  }
  ClosedRange mr;
  if (!DoubleRangeToAlpMantissaRange(pred, alp.exp, &mr)) {
    return std::nullopt;
  }
  auto prune_empty = [&]() -> uint32_t {
    std::memset(mask_words, 0, nwords * sizeof(uint64_t));
    if (record_telemetry && standalone_subregion) {
      ++stats->rgs_pruned_empty;
    }
    return 0;
  };
  auto prune_full = [&]() -> uint32_t {
    if (record_telemetry && standalone_subregion) {
      ++stats->rgs_pruned_full;
    }
    if (!and_mode) {
      FillAllOnesMask(mask_words, n);
      return n;
    }
    return PopcountMaskWords(mask_words, nwords);
  };
  if (mr.empty) {
    return prune_empty();
  }
  if (alp.backend == PaxChunk::Scheme::kConst && alp.inner.Size() >= 8) {
    const auto m = static_cast<int64_t>(ReadBE64(alp.inner.begin));
    if (m < mr.lo || m > mr.hi) {
      return prune_empty();
    }
    return prune_full();
  }
  if (alp.backend == PaxChunk::Scheme::kBitWeave && alp.inner.Size() >= 9) {
    const auto base = static_cast<int64_t>(ReadBE64(alp.inner.begin));
    const uint32_t w = static_cast<uint8_t>(alp.inner.begin[8]);
    if (w >= 1 && w <= 56) {
      uint64_t u_lo = 0, u_hi = 0;
      const int proj = ProjectRangeToOffset(mr, base, (uint64_t{1} << w) - 1ULL,
                                            &u_lo, &u_hi);
      if (proj == 0) {
        return prune_empty();
      }
      if (proj == 1) {
        return prune_full();
      }
      if (proj == 2) {
        if (auto fn = GetBitWeaveMaskKernel(w, and_mode, &stats->compile_ms)) {
          const uint32_t safe_n =
              SafeBitUnpackCount(alp.inner.Size() - 9, n, w);
          if (record_telemetry) {
            RecordDirectCompressed(stats, reg.scheme,
                                   PaxJitOpKind::kFilterDoubleMask,
                                   standalone_subregion);
          }
          return fn(reinterpret_cast<const uint8_t*>(alp.inner.begin + 9), n,
                    safe_n, u_lo, u_hi - u_lo, mask_words);
        }
      }
    }
  }
  if (alp.backend == PaxChunk::Scheme::kDict) {
    const auto pd = ParseIntDict(alp.inner);
    if (pd.valid && pd.ncodes > 0 && pd.ncodes <= 64 && pd.cw >= 1 &&
        pd.cw <= 56) {
      uint64_t pass_mask = 0;
      for (uint16_t c = 0; c < pd.ncodes; ++c) {
        const auto m = static_cast<int64_t>(
            ReadBE64(pd.dict_be64 + (static_cast<size_t>(c) * 8)));
        if (m >= mr.lo && m <= mr.hi) {
          pass_mask |= (uint64_t{1} << c);
        }
      }
      if (pass_mask == 0) {
        return prune_empty();
      }
      if (auto fn = GetDict64MaskKernel(pd.cw, and_mode, &stats->compile_ms)) {
        const uint32_t safe_n = SafeBitUnpackCount(pd.codes_bytes, n, pd.cw);
        if (record_telemetry) {
          RecordDirectCompressed(stats, reg.scheme,
                                 PaxJitOpKind::kFilterDoubleMask,
                                 standalone_subregion);
        }
        return fn(pd.codes, n, safe_n, pass_mask, mask_words);
      }
    }
  }
  return std::nullopt;
}

// Sparse/dense compressed kAlp DOUBLE scalar aggregate JIT kernel.
using AlpDoubleAggFn = double (*)(
    const uint64_t* mask_words, uint32_t n, const uint8_t* p0, int64_t b0,
    uint32_t sn0, const int64_t* d0, double f0, const uint8_t* p1, int64_t b1,
    uint32_t sn1, const int64_t* d1, double f1, const uint8_t* p2, int64_t b2,
    uint32_t sn2, const int64_t* d2, double f2, double k0, double k1);

// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
auto& g_alp_double_agg_cache =
    *new jit_detail::SingleflightJitCache<uint64_t, KernelOwnerPtr>(
        256, 8ULL * 1024 * 1024);

KernelLease<AlpDoubleAggFn> GetAlpDoubleAggKernel(PaxDoubleAggShape shape,
                                                  ColReadKind k0, uint8_t w0,
                                                  ColReadKind k1, uint8_t w1,
                                                  ColReadKind k2, uint8_t w2,
                                                  bool all_inside,
                                                  double* compile_ms) {
  const uint64_t key =
      (static_cast<uint64_t>(shape) << 56U) |
      (static_cast<uint64_t>(k0) << 48U) | (static_cast<uint64_t>(w0) << 40U) |
      (static_cast<uint64_t>(k1) << 32U) | (static_cast<uint64_t>(w1) << 24U) |
      (static_cast<uint64_t>(k2) << 16U) | (static_cast<uint64_t>(w2) << 8U) |
      (all_inside ? 1ULL : 0ULL);
  static thread_local jit_detail::BoundedTlsJitCache<uint64_t, KernelOwnerPtr,
                                                     64>
      tl_cache;
  return LookupTlsKernelLease<AlpDoubleAggFn>(
      g_alp_double_agg_cache, tl_cache, key, compile_ms,
      [shape, k0, w0, k1, w1, k2, w2, all_inside]() -> KernelOwnerPtr {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_alp_dagg", *ctx);
        llvm::IRBuilder<> b(*ctx);
        llvm::Type* ptr_ty = llvm::PointerType::getUnqual(*ctx);
        llvm::Type* i32 = b.getInt32Ty();
        llvm::Type* i64 = b.getInt64Ty();
        llvm::Type* i128 = b.getInt128Ty();
        llvm::Type* f64 = b.getDoubleTy();

        auto* fn_ty = llvm::FunctionType::get(
            f64,
            {ptr_ty, i32, ptr_ty, i64, i32, ptr_ty, f64, ptr_ty, i64, i32,
             ptr_ty, f64, ptr_ty, i64, i32, ptr_ty, f64, f64, f64},
            false);
        llvm::Function* fn = llvm::Function::Create(
            fn_ty, llvm::Function::ExternalLinkage, "alp_dagg", mod.get());
        for (unsigned idx : {0U, 2U, 5U, 7U, 10U, 12U, 15U}) {
          fn->addParamAttr(idx, llvm::Attribute::NoAlias);
          fn->addParamAttr(idx, llvm::Attribute::ReadOnly);
        }

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* exit_bb = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        auto* arg_mask = fn->getArg(0);
        auto* arg_n = b.CreateZExt(fn->getArg(1), i64);
        auto* arg_p0 = fn->getArg(2);
        auto* arg_b0 = fn->getArg(3);
        auto* arg_sn0 = b.CreateZExt(fn->getArg(4), i64);
        auto* arg_d0 = fn->getArg(5);
        auto* arg_f0 = fn->getArg(6);
        auto* arg_p1 = fn->getArg(7);
        auto* arg_b1 = fn->getArg(8);
        auto* arg_sn1 = b.CreateZExt(fn->getArg(9), i64);
        auto* arg_d1 = fn->getArg(10);
        auto* arg_f1 = fn->getArg(11);
        auto* arg_p2 = fn->getArg(12);
        auto* arg_b2 = fn->getArg(13);
        auto* arg_sn2 = b.CreateZExt(fn->getArg(14), i64);
        auto* arg_d2 = fn->getArg(15);
        auto* arg_f2 = fn->getArg(16);
        auto* arg_k0 = fn->getArg(17);
        auto* arg_k1 = fn->getArg(18);

        // Hoist minimum safe_n across all active columns so the hot loop runs
        // with zero per-row bounds branches!
        auto min_u64 = [&](llvm::Value* a, llvm::Value* c) {
          return b.CreateSelect(b.CreateICmpULT(a, c), a, c);
        };
        llvm::Value* safe_limit = arg_n;
        if (k0 != ColReadKind::kConst && k0 != ColReadKind::kPlain) {
          safe_limit = min_u64(safe_limit, arg_sn0);
        }
        if (shape != PaxDoubleAggShape::kSingleCol &&
            k1 != ColReadKind::kConst && k1 != ColReadKind::kPlain) {
          safe_limit = min_u64(safe_limit, arg_sn1);
        }
        if (shape == PaxDoubleAggShape::kMulConstMinusColMulConstPlusCol &&
            k2 != ColReadKind::kConst && k2 != ColReadKind::kPlain) {
          safe_limit = min_u64(safe_limit, arg_sn2);
        }

        llvm::Value* k0_scaled = nullptr;
        llvm::Value* k1_scaled = nullptr;
        if (shape == PaxDoubleAggShape::kMulConstMinusColMulConstPlusCol) {
          k0_scaled = b.CreateSExt(
              b.CreateFPToSI(b.CreateFMul(arg_k0, arg_f1), i64), i128);
          k1_scaled = b.CreateSExt(
              b.CreateFPToSI(b.CreateFMul(arg_k1, arg_f2), i64), i128);
        }

        // Pure integer mantissa accumulation (zero sitofp / fdiv inside the
        // loop!).
        const bool need_two_acc =
            (shape == PaxDoubleAggShape::kMulConstMinusCol);
        auto emit_accum =
            [&](llvm::Value* row, llvm::Value* a0, llvm::Value* a1,
                bool assume_safe) -> std::pair<llvm::Value*, llvm::Value*> {
          llvm::Value* m0 =
              EmitReadCompressedValue(b, mod.get(), k0, w0, arg_p0, arg_b0,
                                      arg_sn0, arg_d0, row, assume_safe);
          llvm::Value* m0_128 = b.CreateSExt(m0, i128);
          if (shape == PaxDoubleAggShape::kSingleCol) {
            return {b.CreateAdd(a0, m0_128), a1};
          }
          llvm::Value* m1 =
              EmitReadCompressedValue(b, mod.get(), k1, w1, arg_p1, arg_b1,
                                      arg_sn1, arg_d1, row, assume_safe);
          llvm::Value* m1_128 = b.CreateSExt(m1, i128);
          if (shape == PaxDoubleAggShape::kMulTwoCols) {
            return {b.CreateAdd(a0, b.CreateMul(m0_128, m1_128)), a1};
          }
          if (shape == PaxDoubleAggShape::kMulConstMinusCol) {
            return {b.CreateAdd(a0, m0_128),
                    b.CreateAdd(a1, b.CreateMul(m0_128, m1_128))};
          }
          llvm::Value* m2 =
              EmitReadCompressedValue(b, mod.get(), k2, w2, arg_p2, arg_b2,
                                      arg_sn2, arg_d2, row, assume_safe);
          llvm::Value* m2_128 = b.CreateSExt(m2, i128);
          llvm::Value* dp = b.CreateMul(m0_128, b.CreateSub(k0_scaled, m1_128));
          return {
              b.CreateAdd(a0, b.CreateMul(dp, b.CreateAdd(k1_scaled, m2_128))),
              a1};
        };

        llvm::Value* zero128 = llvm::ConstantInt::get(i128, 0);
        llvm::Value* final_a0 = nullptr;
        llvm::Value* final_a1 = nullptr;
        if (all_inside) {
          auto emit_range = [&](llvm::Value* start_row, llvm::Value* end_row,
                                llvm::Value* in_a0, llvm::Value* in_a1,
                                llvm::BasicBlock* done_bb, bool assume_safe,
                                const char* tag) {
            llvm::BasicBlock* pred_bb = b.GetInsertBlock();
            auto* hdr =
                llvm::BasicBlock::Create(*ctx, std::string(tag) + ".hdr", fn);
            auto* body =
                llvm::BasicBlock::Create(*ctx, std::string(tag) + ".body", fn);
            b.CreateBr(hdr);
            b.SetInsertPoint(hdr);
            auto* row = b.CreatePHI(i64, 2);
            auto* a0_p = b.CreatePHI(i128, 2);
            auto* a1_p = b.CreatePHI(i128, 2);
            row->addIncoming(start_row, pred_bb);
            a0_p->addIncoming(in_a0, pred_bb);
            a1_p->addIncoming(in_a1, pred_bb);
            b.CreateCondBr(b.CreateICmpULT(row, end_row), body, done_bb);
            b.SetInsertPoint(body);
            auto [na0, na1] = emit_accum(row, a0_p, a1_p, assume_safe);
            llvm::BasicBlock* latch = b.GetInsertBlock();
            row->addIncoming(b.CreateAdd(row, b.getInt64(1)), latch);
            a0_p->addIncoming(na0, latch);
            a1_p->addIncoming(na1, latch);
            b.CreateBr(hdr);
            return std::tuple{row, a0_p, a1_p};
          };
          auto* tail_entry = llvm::BasicBlock::Create(*ctx, "tail.entry", fn);
          auto [rf, a0f, a1f] = emit_range(b.getInt64(0), safe_limit, zero128,
                                           zero128, tail_entry, true, "fast");
          b.SetInsertPoint(tail_entry);
          auto [rt, a0t, a1t] =
              emit_range(rf, arg_n, a0f, a1f, exit_bb, false, "tail");
          (void)rt;
          final_a0 = a0t;
          final_a1 = a1t;
        } else {
          llvm::Function* cttz64 =
              IntrinsicDecl(mod.get(), llvm::Intrinsic::cttz, {i64});
          auto* word_hdr = llvm::BasicBlock::Create(*ctx, "word.hdr", fn);
          auto* word_load = llvm::BasicBlock::Create(*ctx, "word.load", fn);
          auto* word_disp = llvm::BasicBlock::Create(*ctx, "word.disp", fn);
          auto* word_next = llvm::BasicBlock::Create(*ctx, "word.next", fn);
          llvm::Value* nwords =
              b.CreateLShr(b.CreateAdd(arg_n, b.getInt64(63)), b.getInt64(6));
          b.CreateBr(word_hdr);

          b.SetInsertPoint(word_hdr);
          auto* wi = b.CreatePHI(i64, 2);
          auto* a0_w = b.CreatePHI(i128, 2);
          auto* a1_w = b.CreatePHI(i128, 2);
          wi->addIncoming(b.getInt64(0), entry);
          a0_w->addIncoming(zero128, entry);
          a1_w->addIncoming(zero128, entry);
          b.CreateCondBr(b.CreateICmpULT(wi, nwords), word_load, exit_bb);

          b.SetInsertPoint(word_load);
          llvm::Value* wval =
              b.CreateLoad(i64, b.CreateInBoundsGEP(i64, arg_mask, wi));
          llvm::Value* row_base = b.CreateShl(wi, b.getInt64(6));
          b.CreateCondBr(b.CreateICmpEQ(wval, b.getInt64(0)), word_next,
                         word_disp);

          auto emit_word_bits = [&](bool assume_safe, const char* tag,
                                    llvm::Value* wval_v, llvm::Value* rb_v)
              -> std::tuple<llvm::BasicBlock*, llvm::PHINode*, llvm::PHINode*> {
            auto* bhdr =
                llvm::BasicBlock::Create(*ctx, std::string(tag) + ".hdr", fn);
            auto* bbody =
                llvm::BasicBlock::Create(*ctx, std::string(tag) + ".body", fn);
            b.SetInsertPoint(bhdr);
            auto* cur_w = b.CreatePHI(i64, 2);
            auto* ba0 = b.CreatePHI(i128, 2);
            auto* ba1 = b.CreatePHI(i128, 2);
            cur_w->addIncoming(wval_v, word_disp);
            ba0->addIncoming(a0_w, word_disp);
            ba1->addIncoming(a1_w, word_disp);
            b.CreateCondBr(b.CreateICmpNE(cur_w, b.getInt64(0)), bbody,
                           word_next);
            b.SetInsertPoint(bbody);
            llvm::Value* tz = b.CreateCall(cttz64, {cur_w, b.getTrue()});
            llvm::Value* next_w =
                b.CreateAnd(cur_w, b.CreateSub(cur_w, b.getInt64(1)));
            auto [na0, na1] =
                emit_accum(b.CreateAdd(rb_v, tz), ba0, ba1, assume_safe);
            llvm::BasicBlock* latch = b.GetInsertBlock();
            cur_w->addIncoming(next_w, latch);
            ba0->addIncoming(na0, latch);
            ba1->addIncoming(na1, latch);
            b.CreateBr(bhdr);
            return {bhdr, ba0, ba1};
          };

          auto [fhdr, fa0, fa1] = emit_word_bits(true, "fbit", wval, row_base);
          auto [shdr, sa0, sa1] = emit_word_bits(false, "sbit", wval, row_base);
          b.SetInsertPoint(word_disp);
          b.CreateCondBr(b.CreateICmpULE(b.CreateAdd(row_base, b.getInt64(64)),
                                         safe_limit),
                         fhdr, shdr);

          b.SetInsertPoint(word_next);
          auto* a0_after = b.CreatePHI(i128, 3);
          auto* a1_after = b.CreatePHI(i128, 3);
          a0_after->addIncoming(a0_w, word_load);
          a0_after->addIncoming(fa0, fhdr);
          a0_after->addIncoming(sa0, shdr);
          a1_after->addIncoming(a1_w, word_load);
          a1_after->addIncoming(fa1, fhdr);
          a1_after->addIncoming(sa1, shdr);
          wi->addIncoming(b.CreateAdd(wi, b.getInt64(1)), word_next);
          a0_w->addIncoming(a0_after, word_next);
          a1_w->addIncoming(a1_after, word_next);
          b.CreateBr(word_hdr);
          final_a0 = a0_w;
          final_a1 = a1_w;
        }

        // Single floating-point conversion & division at RowGroup exit!
        b.SetInsertPoint(exit_bb);
        llvm::Value* res_f64 = nullptr;
        if (shape == PaxDoubleAggShape::kSingleCol) {
          res_f64 = b.CreateFDiv(b.CreateSIToFP(final_a0, f64), arg_f0);
        } else if (shape == PaxDoubleAggShape::kMulTwoCols) {
          res_f64 = b.CreateFDiv(b.CreateSIToFP(final_a0, f64),
                                 b.CreateFMul(arg_f0, arg_f1));
        } else if (need_two_acc) {
          llvm::Value* t0_d = b.CreateFMul(
              arg_k0, b.CreateFDiv(b.CreateSIToFP(final_a0, f64), arg_f0));
          llvm::Value* t1_d = b.CreateFDiv(b.CreateSIToFP(final_a1, f64),
                                           b.CreateFMul(arg_f0, arg_f1));
          res_f64 = b.CreateFSub(t0_d, t1_d);
        } else {
          llvm::Value* denom =
              b.CreateFMul(b.CreateFMul(arg_f0, arg_f1), arg_f2);
          res_f64 = b.CreateFDiv(b.CreateSIToFP(final_a0, f64), denom);
        }
        b.CreateRet(res_f64);

        return CompileKernelOwner(std::move(mod), std::move(ctx), "alp_dagg");
      });
}

// True single-pass Loop-Fused Filter + Aggregate JIT kernel for 1 INT64
// BitWeave predicate + 2 kAlp-BitWeave DOUBLE predicates + kMulTwoCols
// mantissa product SUM (e.g., TPC-H Q6). Zero mask_words traffic, hoisted
// safe_limit, short-circuiting predicate order, and reuses the already-unpacked
// filter column when agg.col1 matches dbl_preds[0].col!
using FusedQ6BitWeaveFn = double (*)(
    uint32_t n, const uint8_t* p_sd, uint32_t sn_sd, uint64_t sd_ulo,
    uint64_t sd_uspan, const uint8_t* p_d0, uint32_t sn_d0, uint64_t d0_ulo,
    uint64_t d0_uspan, int64_t d0_base, const uint8_t* p_d1, uint32_t sn_d1,
    uint64_t d1_ulo, uint64_t d1_uspan, const uint8_t* p_ext, uint32_t sn_ext,
    int64_t ext_base, double inv_denom, uint64_t* out_count);

// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
auto& g_fused_q6_cache =
    *new jit_detail::SingleflightJitCache<uint64_t, KernelOwnerPtr>(
        256, 8ULL * 1024 * 1024);

KernelLease<FusedQ6BitWeaveFn> GetFusedQ6BitWeaveKernel(
    uint8_t w_sd, uint8_t w_d0, uint8_t w_d1, uint8_t w_ext, bool sd_all_inside,
    double* compile_ms) {
  const uint64_t key = (static_cast<uint64_t>(w_sd) << 25U) |
                       (static_cast<uint64_t>(w_d0) << 17U) |
                       (static_cast<uint64_t>(w_d1) << 9U) |
                       (static_cast<uint64_t>(w_ext) << 1U) |
                       (sd_all_inside ? 1ULL : 0ULL);
  static thread_local jit_detail::BoundedTlsJitCache<uint64_t, KernelOwnerPtr,
                                                     64>
      tl_cache;
  return LookupTlsKernelLease<FusedQ6BitWeaveFn>(
      g_fused_q6_cache, tl_cache, key, compile_ms,
      [w_sd, w_d0, w_d1, w_ext, sd_all_inside]() -> KernelOwnerPtr {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_fused_q6", *ctx);
        llvm::IRBuilder<> b(*ctx);
        llvm::Type* ptr_ty = llvm::PointerType::getUnqual(*ctx);
        llvm::Type* i32 = b.getInt32Ty();
        llvm::Type* i64 = b.getInt64Ty();
        llvm::Type* i128 = b.getInt128Ty();
        llvm::Type* f64 = b.getDoubleTy();

        auto* fn_ty = llvm::FunctionType::get(
            f64,
            {i32, ptr_ty, i32, i64, i64, ptr_ty, i32, i64, i64, i64, ptr_ty,
             i32, i64, i64, ptr_ty, i32, i64, f64, ptr_ty},
            false);
        llvm::Function* fn = llvm::Function::Create(
            fn_ty, llvm::Function::ExternalLinkage, "fused_q6", mod.get());
        for (unsigned idx : {1U, 5U, 10U, 14U}) {
          fn->addParamAttr(idx, llvm::Attribute::NoAlias);
          fn->addParamAttr(idx, llvm::Attribute::ReadOnly);
        }
        fn->addParamAttr(18, llvm::Attribute::NoAlias);

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* exit_bb = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        auto* arg_n = b.CreateZExt(fn->getArg(0), i64);
        auto* arg_p_sd = fn->getArg(1);
        auto* arg_sn_sd = b.CreateZExt(fn->getArg(2), i64);
        auto* arg_sd_ulo = fn->getArg(3);
        auto* arg_sd_uspan = fn->getArg(4);
        auto* arg_p_d0 = fn->getArg(5);
        auto* arg_sn_d0 = b.CreateZExt(fn->getArg(6), i64);
        auto* arg_d0_ulo = fn->getArg(7);
        auto* arg_d0_uspan = fn->getArg(8);
        auto* arg_d0_base = fn->getArg(9);
        auto* arg_p_d1 = fn->getArg(10);
        auto* arg_sn_d1 = b.CreateZExt(fn->getArg(11), i64);
        auto* arg_d1_ulo = fn->getArg(12);
        auto* arg_d1_uspan = fn->getArg(13);
        auto* arg_p_ext = fn->getArg(14);
        auto* arg_sn_ext = b.CreateZExt(fn->getArg(15), i64);
        auto* arg_ext_base = fn->getArg(16);
        auto* arg_inv_denom = fn->getArg(17);
        auto* arg_out_cnt = fn->getArg(18);

        auto min_u64 = [&](llvm::Value* a, llvm::Value* c) {
          return b.CreateSelect(b.CreateICmpULT(a, c), a, c);
        };
        llvm::Value* safe_limit = arg_n;
        if (!sd_all_inside) {
          safe_limit = min_u64(safe_limit, arg_sn_sd);
        }
        safe_limit = min_u64(safe_limit, arg_sn_d0);
        safe_limit = min_u64(safe_limit, arg_sn_d1);
        safe_limit = min_u64(safe_limit, arg_sn_ext);

        auto unpack_bw = [&](llvm::Value* ptr, llvm::Value* sn, uint8_t w,
                             llvm::Value* row,
                             bool assume_safe) -> llvm::Value* {
          return EmitUnpackMsbWithTail(b, mod.get(), ptr, sn, w, row,
                                       assume_safe);
        };

        auto emit_fused_loop = [&](llvm::Value* start_row, llvm::Value* end_row,
                                   llvm::Value* init_cnt, llvm::Value* init_acc,
                                   llvm::BasicBlock* pred_bb,
                                   llvm::BasicBlock* next_bb, bool assume_safe,
                                   const char* pfx)
            -> std::tuple<llvm::Value*, llvm::Value*, llvm::Value*,
                          llvm::BasicBlock*> {
          auto* hdr =
              llvm::BasicBlock::Create(*ctx, std::string(pfx) + ".hdr", fn);
          auto* body =
              llvm::BasicBlock::Create(*ctx, std::string(pfx) + ".body", fn);
          auto* chk_d0 =
              llvm::BasicBlock::Create(*ctx, std::string(pfx) + ".d0", fn);
          auto* chk_d1 =
              llvm::BasicBlock::Create(*ctx, std::string(pfx) + ".d1", fn);
          auto* hit_bb =
              llvm::BasicBlock::Create(*ctx, std::string(pfx) + ".hit", fn);
          auto* latch =
              llvm::BasicBlock::Create(*ctx, std::string(pfx) + ".latch", fn);

          b.SetInsertPoint(pred_bb);
          b.CreateBr(hdr);

          b.SetInsertPoint(hdr);
          auto* row = b.CreatePHI(i64, 2);
          auto* cnt = b.CreatePHI(i64, 2);
          auto* acc = b.CreatePHI(i128, 2);
          row->addIncoming(start_row, pred_bb);
          cnt->addIncoming(init_cnt, pred_bb);
          acc->addIncoming(init_acc, pred_bb);
          b.CreateCondBr(b.CreateICmpULT(row, end_row), body, next_bb);

          b.SetInsertPoint(body);
          llvm::BasicBlock* sd_miss_from = nullptr;
          if (!sd_all_inside) {
            llvm::Value* sd_off =
                unpack_bw(arg_p_sd, arg_sn_sd, w_sd, row, assume_safe);
            llvm::Value* sd_ok =
                b.CreateICmpULE(b.CreateSub(sd_off, arg_sd_ulo), arg_sd_uspan);
            sd_miss_from = b.GetInsertBlock();
            b.CreateCondBr(sd_ok, chk_d0, latch);
          } else {
            b.CreateBr(chk_d0);
          }

          b.SetInsertPoint(chk_d0);
          llvm::Value* d0_off =
              unpack_bw(arg_p_d0, arg_sn_d0, w_d0, row, assume_safe);
          llvm::Value* d0_ok =
              b.CreateICmpULE(b.CreateSub(d0_off, arg_d0_ulo), arg_d0_uspan);
          llvm::BasicBlock* d0_miss_from = b.GetInsertBlock();
          b.CreateCondBr(d0_ok, chk_d1, latch);

          b.SetInsertPoint(chk_d1);
          llvm::Value* d1_off =
              unpack_bw(arg_p_d1, arg_sn_d1, w_d1, row, assume_safe);
          llvm::Value* d1_ok =
              b.CreateICmpULE(b.CreateSub(d1_off, arg_d1_ulo), arg_d1_uspan);
          llvm::BasicBlock* d1_miss_from = b.GetInsertBlock();
          b.CreateCondBr(d1_ok, hit_bb, latch);

          b.SetInsertPoint(hit_bb);
          llvm::Value* ext_off =
              unpack_bw(arg_p_ext, arg_sn_ext, w_ext, row, assume_safe);
          llvm::Value* m_ext = b.CreateAdd(arg_ext_base, ext_off);
          llvm::Value* m_d0 = b.CreateAdd(arg_d0_base, d0_off);
          llvm::Value* prod =
              b.CreateMul(b.CreateSExt(m_ext, i128), b.CreateSExt(m_d0, i128));
          llvm::Value* hit_cnt = b.CreateAdd(cnt, b.getInt64(1));
          llvm::Value* hit_acc = b.CreateAdd(acc, prod);
          llvm::BasicBlock* hit_from = b.GetInsertBlock();
          b.CreateBr(latch);

          b.SetInsertPoint(latch);
          const unsigned npreds = sd_all_inside ? 3U : 4U;
          auto* next_cnt = b.CreatePHI(i64, npreds);
          auto* next_acc = b.CreatePHI(i128, npreds);
          if (!sd_all_inside) {
            next_cnt->addIncoming(cnt, sd_miss_from);
            next_acc->addIncoming(acc, sd_miss_from);
          }
          next_cnt->addIncoming(cnt, d0_miss_from);
          next_acc->addIncoming(acc, d0_miss_from);
          next_cnt->addIncoming(cnt, d1_miss_from);
          next_acc->addIncoming(acc, d1_miss_from);
          next_cnt->addIncoming(hit_cnt, hit_from);
          next_acc->addIncoming(hit_acc, hit_from);

          row->addIncoming(b.CreateAdd(row, b.getInt64(1)), latch);
          cnt->addIncoming(next_cnt, latch);
          acc->addIncoming(next_acc, latch);
          b.CreateBr(hdr);
          return {row, cnt, acc, hdr};
        };

        auto* tail_bridge = llvm::BasicBlock::Create(*ctx, "tail.bridge", fn);
        llvm::Value* zero128 = llvm::ConstantInt::get(i128, 0);
        auto [row_after_fast, cnt_after_fast, acc_after_fast, fast_hdr_bb] =
            emit_fused_loop(b.getInt64(0), safe_limit, b.getInt64(0), zero128,
                            entry, tail_bridge, /*assume_safe=*/true, "f");
        auto [row_after_tail, final_cnt, final_acc, tail_hdr_bb] =
            emit_fused_loop(row_after_fast, arg_n, cnt_after_fast,
                            acc_after_fast, tail_bridge, exit_bb,
                            /*assume_safe=*/false, "t");
        (void)row_after_tail;
        (void)fast_hdr_bb;
        (void)tail_hdr_bb;

        b.SetInsertPoint(exit_bb);
        b.CreateStore(final_cnt, arg_out_cnt);
        b.CreateRet(
            b.CreateFMul(b.CreateSIToFP(final_acc, f64), arg_inv_denom));

        return CompileKernelOwner(std::move(mod), std::move(ctx), "fused_q6");
      });
}

#endif  // TINYLAMB_HAS_LLVM

// ============================================================================
// Direct PaxNativeBlock / PaxNativeSubRegion LLVM ORC JIT Execution
// ============================================================================

RegionSlice SubRegionToSlice(const PaxNativeSubRegion& sub) noexcept {
  RegionSlice reg;
  reg.begin = sub.bytes.empty() ? nullptr : sub.bytes.data();
  reg.end = sub.bytes.empty() ? nullptr : (sub.bytes.data() + sub.bytes.size());
  reg.scheme = sub.scheme;
  reg.param = sub.param;
  reg.rows = sub.row_count;
  return reg;
}

constexpr bool IsUnsupportedNativeTypeTag(uint8_t vt_raw) noexcept {
  return vt_raw == static_cast<uint8_t>(ValueType::kStruct) ||
         vt_raw == static_cast<uint8_t>(ValueType::kArray) ||
         vt_raw == static_cast<uint8_t>(ValueType::kNumeric);
}

bool ExtractNativeSubRegionSlices(const PaxNativeColBlockRef& ref,
                                  uint32_t expected_rows,
                                  std::vector<RegionSlice>* out) {
  out->clear();
  if (ref.owned_block != nullptr) {
    if (IsUnsupportedNativeTypeTag(
            static_cast<uint8_t>(ref.owned_block->type)) ||
        ref.owned_block->total_rows != expected_rows) {
      return false;
    }
    out->reserve(ref.owned_block->subs.size());
    for (const auto& sub : ref.owned_block->subs) {
      out->push_back(SubRegionToSlice(sub));
    }
    return true;
  }
  const auto raw = ref.raw_bytes;
  if (raw.size() < 8 || raw[0] != 1U || IsUnsupportedNativeTypeTag(raw[1])) {
    return false;
  }
  uint16_t sub_count = 0;
  uint32_t total_rows = 0;
  std::memcpy(&sub_count, raw.data() + 2, sizeof(sub_count));
  std::memcpy(&total_rows, raw.data() + 4, sizeof(total_rows));
  sub_count = le16toh(sub_count);
  total_rows = le32toh(total_rows);
  if (total_rows != expected_rows) {
    return false;
  }
  size_t pos = 8;
  out->reserve(sub_count);
  uint64_t sum_rows = 0;
  for (uint16_t s = 0; s < sub_count; ++s) {
    if (pos + 13 > raw.size()) {
      return false;
    }
    const uint8_t scheme_raw = raw[pos];
    uint32_t param = 0;
    uint32_t rc = 0;
    uint32_t blen = 0;
    std::memcpy(&param, raw.data() + pos + 1, 4);
    std::memcpy(&rc, raw.data() + pos + 5, 4);
    std::memcpy(&blen, raw.data() + pos + 9, 4);
    param = le32toh(param);
    rc = le32toh(rc);
    blen = le32toh(blen);
    pos += 13;
    if (scheme_raw >= kPaxSchemeCount || rc > PaxChunk::kRowGroupSize ||
        blen > raw.size() - pos) {
      return false;
    }
    RegionSlice sl;
    sl.begin = reinterpret_cast<const char*>(raw.data() + pos);
    sl.end = sl.begin + blen;
    sl.scheme = static_cast<PaxChunk::Scheme>(scheme_raw);
    sl.param = param;
    sl.rows = rc;
    out->push_back(sl);
    pos += blen;
    sum_rows += rc;
  }
  return pos == raw.size() && sum_rows == expected_rows;
}

uint32_t FilterMaskIntSlice(const RegionSlice& reg, const ClosedRange& r,
                            bool and_mode, uint64_t* mask_words,
                            PaxJitStats* st,
                            bool standalone_subregion = false) {
  const uint32_t n = reg.rows;
  const uint32_t nwords = (n + 63) / 64;
  if (n == 0 || r.empty) {
    std::memset(mask_words, 0, nwords * sizeof(uint64_t));
    if (standalone_subregion && r.empty) {
      ++st->rgs_pruned_empty;
    }
    return 0;
  }
#ifdef TINYLAMB_HAS_LLVM
  if (reg.scheme == PaxChunk::Scheme::kConst && reg.Size() >= 8) {
    const auto v = static_cast<int64_t>(ReadBE64(reg.begin));
    if (v < r.lo || v > r.hi) {
      std::memset(mask_words, 0, nwords * sizeof(uint64_t));
      if (standalone_subregion) {
        ++st->rgs_pruned_empty;
      }
      return 0;
    }
    RecordDirectCompressed(st, reg.scheme, PaxJitOpKind::kFilterIntMask,
                           standalone_subregion);
    if (!and_mode) {
      FillAllOnesMask(mask_words, n);
      return n;
    }
    return PopcountMaskWords(mask_words, nwords);
  }
  if (reg.scheme == PaxChunk::Scheme::kBitWeave && reg.Size() >= 9) {
    const auto base = static_cast<int64_t>(ReadBE64(reg.begin));
    const uint32_t w = static_cast<uint8_t>(reg.begin[8]);
    if (w >= 1 && w <= 56) {
      uint64_t u_lo = 0, u_hi = 0;
      const int proj = ProjectRangeToOffset(r, base, (uint64_t{1} << w) - 1ULL,
                                            &u_lo, &u_hi);
      if (proj == 0) {
        std::memset(mask_words, 0, nwords * sizeof(uint64_t));
        if (standalone_subregion) {
          ++st->rgs_pruned_empty;
        }
        return 0;
      }
      if (proj == 1) {
        if (standalone_subregion) {
          ++st->rgs_pruned_full;
        }
        if (!and_mode) {
          FillAllOnesMask(mask_words, n);
          return n;
        }
        return PopcountMaskWords(mask_words, nwords);
      }
      if (proj == 2) {
        if (auto fn = GetBitWeaveMaskKernel(w, and_mode, &st->compile_ms)) {
          const uint32_t safe_n = SafeBitUnpackCount(reg.Size() - 9, n, w);
          RecordDirectCompressed(st, reg.scheme, PaxJitOpKind::kFilterIntMask,
                                 standalone_subregion);
          return fn(reinterpret_cast<const uint8_t*>(reg.begin + 9), n, safe_n,
                    u_lo, u_hi - u_lo, mask_words);
        }
      }
    }
  }
  if (reg.scheme == PaxChunk::Scheme::kForBp && reg.param >= 1 &&
      reg.param <= 8 &&
      reg.Size() >= 8 + (static_cast<size_t>(n) * reg.param)) {
    const auto base = static_cast<int64_t>(ReadBE64(reg.begin));
    const uint64_t max_off =
        (reg.param == 8) ? ~0ULL : ((uint64_t{1} << (8U * reg.param)) - 1ULL);
    uint64_t u_lo = 0, u_hi = 0;
    const int proj = ProjectRangeToOffset(r, base, max_off, &u_lo, &u_hi);
    if (proj == 0) {
      std::memset(mask_words, 0, nwords * sizeof(uint64_t));
      if (standalone_subregion) {
        ++st->rgs_pruned_empty;
      }
      return 0;
    }
    if (proj == 1) {
      if (standalone_subregion) {
        ++st->rgs_pruned_full;
      }
      if (!and_mode) {
        FillAllOnesMask(mask_words, n);
        return n;
      }
      return PopcountMaskWords(mask_words, nwords);
    }
    if (proj == 2) {
      if (auto fn = GetForBpMaskKernel(reg.param, and_mode, &st->compile_ms)) {
        RecordDirectCompressed(st, reg.scheme, PaxJitOpKind::kFilterIntMask,
                               standalone_subregion);
        return fn(reinterpret_cast<const uint8_t*>(reg.begin + 8), n, u_lo,
                  u_hi - u_lo, mask_words);
      }
    }
  }
  if (reg.scheme == PaxChunk::Scheme::kDict ||
      reg.scheme == PaxChunk::Scheme::kOpDict) {
    const auto pd = ParseIntDict(reg);
    if (pd.valid && pd.ncodes > 0 && pd.ncodes <= 64 && pd.cw >= 1 &&
        pd.cw <= 56) {
      uint64_t pass_mask = 0;
      for (uint16_t c = 0; c < pd.ncodes; ++c) {
        const auto v = static_cast<int64_t>(
            ReadBE64(pd.dict_be64 + (static_cast<size_t>(c) * 8)));
        if (v >= r.lo && v <= r.hi) {
          pass_mask |= (uint64_t{1} << c);
        }
      }
      if (pass_mask == 0) {
        std::memset(mask_words, 0, nwords * sizeof(uint64_t));
        if (standalone_subregion) {
          ++st->rgs_pruned_empty;
        }
        return 0;
      }
      if (auto fn = GetDict64MaskKernel(pd.cw, and_mode, &st->compile_ms)) {
        const uint32_t safe_n = SafeBitUnpackCount(pd.codes_bytes, n, pd.cw);
        RecordDirectCompressed(st, reg.scheme, PaxJitOpKind::kFilterIntMask,
                               standalone_subregion);
        return fn(pd.codes, n, safe_n, pass_mask, mask_words);
      }
    }
  }
  if (reg.scheme == PaxChunk::Scheme::kPlain &&
      reg.Size() >= static_cast<size_t>(n) * 8) {
    if (auto fn = GetPlainMaskKernel(and_mode, &st->compile_ms)) {
      RecordDirectCompressed(st, reg.scheme, PaxJitOpKind::kFilterIntMask,
                             standalone_subregion);
      return fn(reinterpret_cast<const uint8_t*>(reg.begin), n, r.lo, r.hi,
                mask_words);
    }
  }
  if (n <= PaxChunk::kRowGroupSize && reg.begin != nullptr) {
    if (auto fn = GetUniversalIntMaskKernel(and_mode, &st->compile_ms)) {
      RecordDecompressedJit(st, reg.scheme, PaxJitOpKind::kFilterIntMask, n,
                            static_cast<uint64_t>(n) * sizeof(int64_t),
                            standalone_subregion);
      return fn(&DecodePaxSubRegionNumeric, reg.begin, reg.Size(),
                static_cast<uint32_t>(reg.scheme), reg.param, n, r.lo, r.hi,
                mask_words);
    }
  }
#endif
  RecordFallbackDecomp(st, reg.scheme, PaxJitOpKind::kFilterIntMask, n,
                       static_cast<uint64_t>(n) * sizeof(int64_t));
  std::array<int64_t, PaxChunk::kRowGroupSize> stack_buf{};
  std::vector<int64_t> heap_buf;
  int64_t* buf = stack_buf.data();
  if (n > PaxChunk::kRowGroupSize) {
    heap_buf.assign(n, 0);
    buf = heap_buf.data();
  }
  if (!DecodePaxSubRegionNumeric(reg.begin, reg.Size(), reg.scheme, reg.param,
                                 n, buf)) {
    std::memset(mask_words, 0, nwords * sizeof(uint64_t));
    return 0;
  }
  uint32_t alive = 0;
  for (uint32_t wi = 0; wi < nwords; ++wi) {
    const uint32_t base_r = wi * 64;
    const uint32_t wlen = std::min<uint32_t>(64, n - base_r);
    uint64_t word = 0;
    for (uint32_t bi = 0; bi < wlen; ++bi) {
      if (buf[base_r + bi] >= r.lo && buf[base_r + bi] <= r.hi) {
        word |= (uint64_t{1} << bi);
      }
    }
    const uint64_t out_w = and_mode ? (mask_words[wi] & word) : word;
    mask_words[wi] = out_w;
    alive += static_cast<uint32_t>(std::popcount(out_w));
  }
  return alive;
}

uint32_t FilterMaskDoubleSlice(const RegionSlice& reg,
                               const PaxDoubleRangePred& pred, bool and_mode,
                               uint64_t* mask_words, PaxJitStats* st,
                               int64_t* decoded_out = nullptr,
                               bool* did_decode_out = nullptr,
                               bool standalone_subregion = false) {
  const uint32_t n = reg.rows;
  const uint32_t nwords = (n + 63) / 64;
  if (n == 0) {
    return 0;
  }
  auto filter_decoded_buf = [&](const int64_t* buf) -> uint32_t {
    uint32_t alive = 0;
    for (uint32_t wi = 0; wi < nwords; ++wi) {
      const uint32_t base_r = wi * 64;
      const uint32_t wlen = std::min<uint32_t>(64, n - base_r);
      uint64_t word = 0;
      for (uint32_t bi = 0; bi < wlen; ++bi) {
        double v = 0.0;
        std::memcpy(&v, &buf[base_r + bi], sizeof(v));
        const bool lo_ok =
            !pred.has_lo || (pred.lo_inclusive ? v >= pred.lo : v > pred.lo);
        const bool hi_ok =
            !pred.has_hi || (pred.hi_inclusive ? v <= pred.hi : v < pred.hi);
        if (lo_ok && hi_ok) {
          word |= (uint64_t{1} << bi);
        }
      }
      const uint64_t out_w = and_mode ? (mask_words[wi] & word) : word;
      mask_words[wi] = out_w;
      alive += static_cast<uint32_t>(std::popcount(out_w));
    }
    return alive;
  };
  if (decoded_out != nullptr && did_decode_out != nullptr && *did_decode_out) {
    return filter_decoded_buf(decoded_out);
  }
  if (reg.scheme == PaxChunk::Scheme::kConst && reg.Size() >= 8) {
    const uint64_t raw_bits = ReadBE64(reg.begin);
    double v = 0.0;
    std::memcpy(&v, &raw_bits, sizeof(v));
    const bool lo_ok =
        !pred.has_lo || (pred.lo_inclusive ? v >= pred.lo : v > pred.lo);
    const bool hi_ok =
        !pred.has_hi || (pred.hi_inclusive ? v <= pred.hi : v < pred.hi);
    if (!(lo_ok && hi_ok)) {
      std::memset(mask_words, 0, nwords * sizeof(uint64_t));
      if (standalone_subregion) {
        ++st->rgs_pruned_empty;
      }
      return 0;
    }
    if (standalone_subregion) {
      ++st->rgs_pruned_full;
    }
    if (!and_mode) {
      FillAllOnesMask(mask_words, n);
      return n;
    }
    return PopcountMaskWords(mask_words, nwords);
  }
#ifdef TINYLAMB_HAS_LLVM
  if (const std::optional<uint32_t> alp_alive = TryFilterZeroExcAlpSlice(
          reg, pred, and_mode, mask_words, st, /*record_telemetry=*/true,
          standalone_subregion);
      alp_alive.has_value()) {
    return *alp_alive;
  }
  if (decoded_out != nullptr && did_decode_out != nullptr &&
      n <= PaxChunk::kRowGroupSize && reg.begin != nullptr) {
    if (!DecodePaxSubRegionNumeric(reg.begin, reg.Size(), reg.scheme, reg.param,
                                   n, decoded_out)) {
      std::memset(mask_words, 0, nwords * sizeof(uint64_t));
      return 0;
    }
    *did_decode_out = true;
    RecordDecompressedJit(st, reg.scheme, PaxJitOpKind::kFilterDoubleMask, n,
                          static_cast<uint64_t>(n) * sizeof(double),
                          standalone_subregion);
    return filter_decoded_buf(decoded_out);
  }
  if (n <= PaxChunk::kRowGroupSize && reg.begin != nullptr) {
    if (auto fn = GetUniversalDoubleMaskKernel(pred.has_lo, pred.lo_inclusive,
                                               pred.has_hi, pred.hi_inclusive,
                                               and_mode, &st->compile_ms)) {
      RecordDecompressedJit(st, reg.scheme, PaxJitOpKind::kFilterDoubleMask, n,
                            static_cast<uint64_t>(n) * sizeof(double),
                            standalone_subregion);
      return fn(&DecodePaxSubRegionNumeric, reg.begin, reg.Size(),
                static_cast<uint32_t>(reg.scheme), reg.param, n, pred.lo,
                pred.hi, mask_words);
    }
  }
#endif
  RecordFallbackDecomp(st, reg.scheme, PaxJitOpKind::kFilterDoubleMask, n,
                       static_cast<uint64_t>(n) * sizeof(double));
  std::array<int64_t, PaxChunk::kRowGroupSize> buf{};
  int64_t* dst_buf = (decoded_out != nullptr && did_decode_out != nullptr)
                         ? decoded_out
                         : buf.data();
  if (!DecodePaxSubRegionNumeric(reg.begin, reg.Size(), reg.scheme, reg.param,
                                 n, dst_buf)) {
    std::memset(mask_words, 0, nwords * sizeof(uint64_t));
    return 0;
  }
  if (decoded_out != nullptr && did_decode_out != nullptr) {
    *did_decode_out = true;
  }
  return filter_decoded_buf(dst_buf);
}

uint32_t FilterMaskVarcharSlice(const RegionSlice& reg,
                                const PaxVarcharInPred& pred, bool and_mode,
                                uint64_t* mask_words, PaxJitStats* st,
                                bool standalone_subregion = false) {
  const uint32_t n = reg.rows;
  const uint32_t nwords = (n + 63) / 64;
  if (n == 0 || pred.values.empty()) {
    std::memset(mask_words, 0, nwords * sizeof(uint64_t));
    if (standalone_subregion && pred.values.empty()) {
      ++st->rgs_pruned_empty;
    }
    return 0;
  }
#ifdef TINYLAMB_HAS_LLVM
  if (reg.scheme == PaxChunk::Scheme::kOpDict ||
      reg.scheme == PaxChunk::Scheme::kDict) {
    const auto pd = ParseVarcharDict(reg);
    if (pd.valid && pd.ncodes > 0 && pd.ncodes <= 64 && pd.cw >= 1 &&
        pd.cw <= 56) {
      uint64_t pass_mask = 0;
      for (uint16_t c = 0; c < pd.ncodes; ++c) {
        for (const auto& target : pred.values) {
          if (pd.entries[c] == target) {
            pass_mask |= (uint64_t{1} << c);
            break;
          }
        }
      }
      if (pass_mask == 0) {
        std::memset(mask_words, 0, nwords * sizeof(uint64_t));
        if (standalone_subregion) {
          ++st->rgs_pruned_empty;
        }
        return 0;
      }
      const uint64_t all_mask = (pd.ncodes == 64)
                                    ? ~uint64_t{0}
                                    : ((uint64_t{1} << pd.ncodes) - 1ULL);
      if (pass_mask == all_mask) {
        RecordDirectCompressed(st, reg.scheme,
                               PaxJitOpKind::kFilterVarcharInMask,
                               standalone_subregion);
        if (!and_mode) {
          FillAllOnesMask(mask_words, n);
          return n;
        }
        return PopcountMaskWords(mask_words, nwords);
      }
      if (auto fn = GetDict64MaskKernel(pd.cw, and_mode, &st->compile_ms)) {
        const uint32_t safe_n = SafeBitUnpackCount(pd.codes_bytes, n, pd.cw);
        RecordDirectCompressed(st, reg.scheme,
                               PaxJitOpKind::kFilterVarcharInMask,
                               standalone_subregion);
        return fn(pd.codes, n, safe_n, pass_mask, mask_words);
      }
    }
  }
  if (reg.scheme == PaxChunk::Scheme::kConst && reg.Size() >= 4) {
    const uint32_t len = ReadBE32(reg.begin);
    if (reg.Size() >= 4 + static_cast<size_t>(len)) {
      const std::string_view sv(reg.begin + 4, len);
      bool hit = false;
      for (const auto& target : pred.values) {
        if (sv == target) {
          hit = true;
          break;
        }
      }
      if (!hit) {
        std::memset(mask_words, 0, nwords * sizeof(uint64_t));
        if (standalone_subregion) {
          ++st->rgs_pruned_empty;
        }
        return 0;
      }
      RecordDirectCompressed(st, reg.scheme, PaxJitOpKind::kFilterVarcharInMask,
                             standalone_subregion);
      if (!and_mode) {
        FillAllOnesMask(mask_words, n);
        return n;
      }
      return PopcountMaskWords(mask_words, nwords);
    }
  }
  if (reg.begin != nullptr) {
    if (auto fn = GetUniversalVarcharInMaskKernel(and_mode, &st->compile_ms)) {
      uint64_t decomp_bytes = 0;
      const uint32_t alive =
          fn(&MatchPaxSubRegionVarcharIn, reg.begin, reg.Size(),
             static_cast<uint32_t>(reg.scheme), reg.param, n,
             pred.values.data(), pred.values.size(), mask_words, &decomp_bytes);
      RecordDecompressedJit(st, reg.scheme, PaxJitOpKind::kFilterVarcharInMask,
                            n, decomp_bytes, standalone_subregion);
      return alive;
    }
  }
#endif
  uint32_t alive = 0;
  uint64_t decomp_bytes = 0;
  (void)MatchPaxSubRegionVarcharIn(reg.begin, reg.Size(), reg.scheme, reg.param,
                                   n, pred.values.data(), pred.values.size(),
                                   and_mode, mask_words, &alive, &decomp_bytes);
  RecordFallbackDecomp(st, reg.scheme, PaxJitOpKind::kFilterVarcharInMask, n,
                       decomp_bytes);
  return alive;
}

uint32_t EvalChunkIntMask(const PaxChunk& chunk, uint32_t g,
                          const PaxIntRangePred& pred, const ClosedRange& r,
                          bool and_mode, uint64_t* mask_words,
                          PaxJitStats* stats,
                          std::vector<int64_t>* fallback_buf) {
  const uint32_t n = chunk.GetFooter().row_counts[g];
  const uint32_t nwords = (n + 63) / 64;
  if (n == 0 || r.empty || ClassifyZoneMap(chunk, g, pred.col, r) == 0) {
    std::memset(mask_words, 0, nwords * sizeof(uint64_t));
    return 0;
  }
  if (ClassifyZoneMap(chunk, g, pred.col, r) == 1) {
    if (!and_mode) {
      FillAllOnesMask(mask_words, n);
      return n;
    }
    return PopcountMaskWords(mask_words, nwords);
  }
  bool null_truncated = false;
  const uint8_t* null_bmp =
      chunk.CellHasNull(g, pred.col)
          ? chunk.CellNullBits(g, pred.col, &null_truncated)
          : nullptr;
  if (!null_truncated) {
    const uint32_t alive = FilterMaskIntSlice(
        GetRegionSlice(chunk, g, pred.col), r, and_mode, mask_words, stats);
    return (null_bmp != nullptr && alive > 0U)
               ? ApplyCellNonNullMask(n, null_bmp, mask_words)
               : alive;
  }
  const RegionSlice fallback_reg = GetRegionSlice(chunk, g, pred.col);
  RecordFallbackDecomp(stats, fallback_reg.scheme, PaxJitOpKind::kFilterIntMask,
                       n, static_cast<uint64_t>(n) * sizeof(int64_t));
  fallback_buf->resize(n);
  chunk.DecodeInt64ColumnRg(pred.col, g, fallback_buf->data());
  uint32_t alive = 0;
  for (uint32_t wi = 0; wi < nwords; ++wi) {
    const uint32_t base_r = wi * 64;
    const uint32_t wlen = std::min<uint32_t>(64, n - base_r);
    uint64_t word = 0;
    for (uint32_t bi = 0; bi < wlen; ++bi) {
      if (chunk.IsCellNull(g, pred.col, base_r + bi)) {
        continue;
      }
      const int64_t v = (*fallback_buf)[base_r + bi];
      if (v >= r.lo && v <= r.hi) {
        word |= (uint64_t{1} << bi);
      }
    }
    const uint64_t out_w = and_mode ? (mask_words[wi] & word) : word;
    mask_words[wi] = out_w;
    alive += static_cast<uint32_t>(std::popcount(out_w));
  }
  return (null_bmp != nullptr && alive > 0U)
             ? ApplyCellNonNullMask(n, null_bmp, mask_words)
             : alive;
}

uint32_t EvalChunkDoubleMask(const PaxChunk& chunk, uint32_t g,
                             const PaxDoubleRangePred& pred, bool and_mode,
                             uint64_t* mask_words, PaxJitStats* stats,
                             std::vector<int64_t>* fallback_buf) {
  const uint32_t n = chunk.GetFooter().row_counts[g];
  const uint32_t nwords = (n + 63) / 64;
  bool null_truncated = false;
  const uint8_t* null_bmp =
      chunk.CellHasNull(g, pred.col)
          ? chunk.CellNullBits(g, pred.col, &null_truncated)
          : nullptr;
  if (!null_truncated) {
    const uint32_t alive = FilterMaskDoubleSlice(
        GetRegionSlice(chunk, g, pred.col), pred, and_mode, mask_words, stats);
    return (null_bmp != nullptr && alive > 0U)
               ? ApplyCellNonNullMask(n, null_bmp, mask_words)
               : alive;
  }
  RecordFallbackDecomp(stats, GetRegionSlice(chunk, g, pred.col).scheme,
                       PaxJitOpKind::kFilterDoubleMask, n,
                       static_cast<uint64_t>(n) * sizeof(double));
  fallback_buf->resize(n);
  chunk.DecodeInt64ColumnRg(pred.col, g, fallback_buf->data());
  uint32_t alive = 0;
  for (uint32_t wi = 0; wi < nwords; ++wi) {
    const uint32_t base_r = wi * 64;
    const uint32_t wlen = std::min<uint32_t>(64, n - base_r);
    uint64_t word = 0;
    for (uint32_t bi = 0; bi < wlen; ++bi) {
      if (chunk.IsCellNull(g, pred.col, base_r + bi)) {
        continue;
      }
      double v = 0.0;
      std::memcpy(&v, &(*fallback_buf)[base_r + bi], sizeof(v));
      const bool lo_ok =
          !pred.has_lo || (pred.lo_inclusive ? v >= pred.lo : v > pred.lo);
      const bool hi_ok =
          !pred.has_hi || (pred.hi_inclusive ? v <= pred.hi : v < pred.hi);
      if (lo_ok && hi_ok) {
        word |= (uint64_t{1} << bi);
      }
    }
    const uint64_t out_w = and_mode ? (mask_words[wi] & word) : word;
    mask_words[wi] = out_w;
    alive += static_cast<uint32_t>(std::popcount(out_w));
  }
  return (null_bmp != nullptr && alive > 0U)
             ? ApplyCellNonNullMask(n, null_bmp, mask_words)
             : alive;
}

uint32_t EvalChunkVarcharInMask(const PaxChunk& chunk, uint32_t g,
                                const PaxVarcharInPred& pred, bool and_mode,
                                uint64_t* mask_words, PaxJitStats* stats) {
  const uint32_t n = chunk.GetFooter().row_counts[g];
  const uint32_t nwords = (n + 63) / 64;
  if (pred.values.empty()) {
    std::memset(mask_words, 0, nwords * sizeof(uint64_t));
    return 0;
  }
  bool null_truncated = false;
  const uint8_t* null_bmp =
      chunk.CellHasNull(g, pred.col)
          ? chunk.CellNullBits(g, pred.col, &null_truncated)
          : nullptr;
  if (!null_truncated) {
    const uint32_t alive = FilterMaskVarcharSlice(
        GetRegionSlice(chunk, g, pred.col), pred, and_mode, mask_words, stats);
    return (null_bmp != nullptr && alive > 0U)
               ? ApplyCellNonNullMask(n, null_bmp, mask_words)
               : alive;
  }
  ++stats->rgs_fallback;
  uint32_t alive = 0;
  for (uint32_t wi = 0; wi < nwords; ++wi) {
    const uint32_t base = wi * 64;
    const uint32_t lim = std::min<uint32_t>(64, n - base);
    const uint64_t in_mask =
        and_mode ? mask_words[wi]
                 : ((lim == 64) ? ~0ULL : ((uint64_t{1} << lim) - 1ULL));
    uint64_t out_mask = 0;
    uint64_t cur = in_mask;
    while (cur != 0) {
      const auto b = static_cast<uint32_t>(std::countr_zero(cur));
      cur &= cur - 1;
      const Value v = chunk.ReadVarcharCellRg(pred.col, g, base + b);
      if (!v.IsNull() &&
          (v.type == ValueType::kVarChar || v.type == ValueType::kBytes)) {
        for (const auto& target : pred.values) {
          if (v.value.varchar_value == target) {
            out_mask |= (uint64_t{1} << b);
            break;
          }
        }
      }
    }
    mask_words[wi] = out_mask;
    alive += static_cast<uint32_t>(std::popcount(out_mask));
  }
  return alive;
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
  for (PaxJitQueryScope* s = tl_pax_jit_query_scope; s != nullptr;
       s = s->PrevScope()) {
    PaxJitStats* dst = s->Stats();
    if (dst == nullptr) {
      continue;
    }
    bool duplicate = false;
    for (PaxJitQueryScope* p = tl_pax_jit_query_scope; p != s;
         p = p->PrevScope()) {
      if (p->Stats() == dst) {
        duplicate = true;
        break;
      }
    }
    if (duplicate) {
      continue;
    }
    dst->Merge(stats);
  }
}

bool PaxCompressedJit::IsAvailable() noexcept {
#ifdef TINYLAMB_HAS_LLVM
  return true;
#else
  return false;
#endif
}

bool PaxCompressedJit::SupportsColumnType(ValueType type) noexcept {
  switch (type) {
    case ValueType::kInt64:
    case ValueType::kDate:
    case ValueType::kDouble:
    case ValueType::kVarChar:
    case ValueType::kBytes:
      return true;
    case ValueType::kNull:
    case ValueType::kArray:
    case ValueType::kStruct:
    case ValueType::kNumeric:
      return false;
  }
  return false;
}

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

  std::map<std::pair<std::string, std::string>, PaxJitQ1Group> global_groups;
  std::array<uint64_t, 16> mask_words{};
  std::vector<int64_t> fallback_buf;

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
    bool all_inside = (zm == 1);
    if (!all_inside) {
      const uint32_t alive =
          EvalChunkIntMask(chunk, g, sd_pred, sd_range, false,
                           mask_words.data(), &res.stats, &fallback_buf);
      if (alive == 0) {
        ++res.stats.rgs_pruned_empty;
        continue;
      }
      if (alive == n) {
        all_inside = true;
      }
    }

#ifdef TINYLAMB_HAS_LLVM
    const RegionSlice rf_reg = GetRegionSlice(chunk, g, col_returnflag);
    const RegionSlice ls_reg = GetRegionSlice(chunk, g, col_linestatus);
    const RegionSlice qty_reg = GetRegionSlice(chunk, g, col_quantity);
    const RegionSlice ext_reg = GetRegionSlice(chunk, g, col_extendedprice);
    const RegionSlice disc_reg = GetRegionSlice(chunk, g, col_discount);
    const RegionSlice tax_reg = GetRegionSlice(chunk, g, col_tax);

    if ((rf_reg.scheme == PaxChunk::Scheme::kOpDict ||
         rf_reg.scheme == PaxChunk::Scheme::kDict) &&
        (ls_reg.scheme == PaxChunk::Scheme::kOpDict ||
         ls_reg.scheme == PaxChunk::Scheme::kDict) &&
        ext_reg.scheme == PaxChunk::Scheme::kForBp &&
        disc_reg.scheme == PaxChunk::Scheme::kBitWeave &&
        tax_reg.scheme == PaxChunk::Scheme::kBitWeave &&
        !chunk.CellHasNull(g, col_returnflag) &&
        !chunk.CellHasNull(g, col_linestatus) &&
        !chunk.CellHasNull(g, col_quantity) &&
        !chunk.CellHasNull(g, col_extendedprice) &&
        !chunk.CellHasNull(g, col_discount) && !chunk.CellHasNull(g, col_tax)) {
      const auto rf_pd = ParseVarcharDict(rf_reg);
      const auto ls_pd = ParseVarcharDict(ls_reg);
      CompressedColDesc qty_d{}, ext_d{}, disc_d{}, tax_d{};
      std::array<int64_t, 64> qty_dict{};
      if (rf_pd.valid && ls_pd.valid && rf_pd.ncodes > 0 && rf_pd.ncodes <= 4 &&
          ls_pd.ncodes > 0 && ls_pd.ncodes <= 4 &&
          PrepareCompressedCol(qty_reg, &qty_d, &qty_dict) &&
          PrepareCompressedCol(ext_reg, &ext_d, nullptr) &&
          PrepareCompressedCol(disc_reg, &disc_d, nullptr) &&
          PrepareCompressedCol(tax_reg, &tax_d, nullptr)) {
        const bool use_i64 = Q1FitsInt64(n, qty_d, ext_d, disc_d, tax_d);
        auto k = GetQ1FusedKernel(rf_pd.cw, ls_pd.cw, qty_d.kind, qty_d.width,
                                  ext_d.width, disc_d.width, tax_d.width,
                                  all_inside, use_i64, &res.stats.compile_ms);
        if (k && k->fn_ptr != nullptr) {
          const auto fn = reinterpret_cast<Q1FusedFn>(k->fn_ptr);
          const uint32_t rf_sn =
              SafeBitUnpackCount(rf_pd.codes_bytes, n, rf_pd.cw);
          const uint32_t ls_sn =
              SafeBitUnpackCount(ls_pd.codes_bytes, n, ls_pd.cw);
          auto merge_q1_slots = [&](auto&& emit_slot) {
            for (uint16_t rfc = 0; rfc < rf_pd.ncodes; ++rfc) {
              for (uint16_t lsc = 0; lsc < ls_pd.ncodes; ++lsc) {
                emit_slot(rfc, lsc, (rfc << 2U) | lsc);
              }
            }
          };
          auto get_grp = [&](uint16_t rfc, uint16_t lsc) -> PaxJitQ1Group& {
            auto& dst = global_groups[{std::string(rf_pd.entries[rfc]),
                                       std::string(ls_pd.entries[lsc])}];
            if (dst.count_order == 0) {
              dst.returnflag = std::string(rf_pd.entries[rfc]);
              dst.linestatus = std::string(ls_pd.entries[lsc]);
            }
            return dst;
          };
          if (use_i64) {
            std::array<Q1GroupSlot64, 16> slots64{};
            fn(mask_words.data(), n, rf_pd.codes, rf_sn, ls_pd.codes, ls_sn,
               qty_d.payload, qty_d.base, qty_d.safe_n, qty_d.dict_vals,
               ext_d.payload, ext_d.base, ext_d.safe_n, disc_d.payload,
               disc_d.base, disc_d.safe_n, tax_d.payload, tax_d.base,
               tax_d.safe_n, slots64.data());
            merge_q1_slots([&](uint16_t rfc, uint16_t lsc, size_t sid) {
              const auto& s = slots64[sid];
              if (s.count == 0) {
                return;
              }
              auto& dst = get_grp(rfc, lsc);
              dst.sum_qty += static_cast<__int128_t>(s.sum_qty);
              dst.sum_base_price += static_cast<__int128_t>(s.sum_base);
              dst.sum_disc_price += static_cast<__int128_t>(s.sum_disc_price);
              dst.sum_charge += static_cast<__int128_t>(s.sum_charge);
              dst.sum_disc += static_cast<__int128_t>(s.sum_disc);
              dst.count_order += s.count;
            });
          } else {
            std::array<Q1GroupSlot, 16> slots{};
            fn(mask_words.data(), n, rf_pd.codes, rf_sn, ls_pd.codes, ls_sn,
               qty_d.payload, qty_d.base, qty_d.safe_n, qty_d.dict_vals,
               ext_d.payload, ext_d.base, ext_d.safe_n, disc_d.payload,
               disc_d.base, disc_d.safe_n, tax_d.payload, tax_d.base,
               tax_d.safe_n, slots.data());
            merge_q1_slots([&](uint16_t rfc, uint16_t lsc, size_t sid) {
              const auto& s = slots[sid];
              if (s.count == 0) {
                return;
              }
              auto& dst = get_grp(rfc, lsc);
              dst.sum_qty += CombineI128(s.sum_qty_lo, s.sum_qty_hi);
              dst.sum_base_price += CombineI128(s.sum_base_lo, s.sum_base_hi);
              dst.sum_disc_price +=
                  CombineI128(s.sum_disc_price_lo, s.sum_disc_price_hi);
              dst.sum_charge += CombineI128(s.sum_charge_lo, s.sum_charge_hi);
              dst.sum_disc += CombineI128(s.sum_disc_lo, s.sum_disc_hi);
              dst.count_order += s.count;
            });
          }
          ++res.stats.rgs_jit_executed;
          continue;
        }
      }
    }
#endif
    ++res.stats.rgs_fallback;
  }

  res.groups.reserve(global_groups.size());
  for (auto& [key, grp] : global_groups) {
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
  const uint32_t rg_count = f.row_group_count;
  res.stats.rgs_total = rg_count;

  std::vector<ClosedRange> int_ranges;
  int_ranges.reserve(int_preds.size());
  for (const auto& p : int_preds) {
    int_ranges.push_back(NormalizeRange(p));
    if (int_ranges.back().empty) {
      res.stats.rgs_pruned_empty = rg_count;
      return res;
    }
  }

  std::vector<uint32_t> rg_starts(rg_count, 0);
  uint32_t acc_rows = 0;
  for (uint32_t g = 0; g < rg_count; ++g) {
    rg_starts[g] = acc_rows;
    acc_rows += f.row_counts[g];
  }

  const size_t nworkers =
      (threads > 1 && rg_count >= 16)
          ? std::min<size_t>(static_cast<size_t>(threads), rg_count)
          : 1;
  struct alignas(64) WorkerRows {
    PaxJitStats stats;
  };
  std::vector<WorkerRows> workers(nworkers);
  constexpr uint32_t kMorselRgs = 4;
  const uint32_t num_morsels = (rg_count + kMorselRgs - 1U) / kMorselRgs;
  std::vector<std::vector<uint32_t>> morsel_rows(num_morsels);
  alignas(64) std::atomic<uint32_t> next_morsel{0};

  auto run_worker = [&](size_t wid) {
    auto& w = workers[wid];
    std::array<uint64_t, 16> mask_words{};
    std::vector<int64_t> fb_buf;

    while (true) {
      const uint32_t mid = next_morsel.fetch_add(1U, std::memory_order_relaxed);
      if (mid >= num_morsels) {
        break;
      }
      const uint32_t begin = mid * kMorselRgs;
      const uint32_t end = std::min(rg_count, begin + kMorselRgs);
      std::vector<uint32_t> local_rows;

      for (uint32_t g = begin; g < end; ++g) {
        const uint32_t n = f.row_counts[g];
        if (n == 0) {
          continue;
        }
        bool pruned = false;
        bool all_inside = dbl_preds.empty() && str_preds.empty();
        for (size_t pi = 0; pi < int_preds.size(); ++pi) {
          const int zm =
              ClassifyZoneMap(chunk, g, int_preds[pi].col, int_ranges[pi]);
          if (zm == 0) {
            pruned = true;
            break;
          }
          if (zm != 1) {
            all_inside = false;
          }
        }
        if (pruned) {
          ++w.stats.rgs_pruned_empty;
          continue;
        }

        uint32_t alive = n;
        if (!all_inside) {
          bool has_mask = false;
          for (const auto& sp : str_preds) {
            alive = EvalChunkVarcharInMask(chunk, g, sp, has_mask,
                                           mask_words.data(), &w.stats);
            has_mask = true;
            if (alive == 0) {
              break;
            }
          }
          for (size_t pi = 0; pi < int_preds.size() && alive > 0; ++pi) {
            if (ClassifyZoneMap(chunk, g, int_preds[pi].col, int_ranges[pi]) ==
                1) {
              continue;
            }
            alive = EvalChunkIntMask(chunk, g, int_preds[pi], int_ranges[pi],
                                     has_mask, mask_words.data(), &w.stats,
                                     &fb_buf);
            has_mask = true;
          }
#ifdef TINYLAMB_HAS_LLVM
          for (size_t pi = 0; pi < dbl_preds.size() && alive > 0; ++pi) {
            alive = EvalChunkDoubleMask(chunk, g, dbl_preds[pi], has_mask,
                                        mask_words.data(), &w.stats, &fb_buf);
            has_mask = true;
          }
#endif
          if (alive == 0) {
            ++w.stats.rgs_pruned_empty;
            continue;
          }
          if (alive == n) {
            all_inside = true;
          }
        }

        const uint32_t base = rg_starts[g];
        if (all_inside) {
          ++w.stats.rgs_pruned_full;
          const size_t old_sz = local_rows.size();
          local_rows.resize(old_sz + n);
          for (uint32_t i = 0; i < n; ++i) {
            local_rows[old_sz + i] = base + i;
          }
        } else {
          ++w.stats.rgs_jit_executed;
          const uint32_t nwords = (n + 63) / 64;
          for (uint32_t wi = 0; wi < nwords; ++wi) {
            uint64_t word = mask_words[wi];
            const uint32_t row_base = base + (wi * 64);
            while (word != 0) {
              const auto bit = static_cast<uint32_t>(std::countr_zero(word));
              word &= word - 1;
              local_rows.push_back(row_base + bit);
            }
          }
        }
      }
      morsel_rows[mid] = std::move(local_rows);
    }
  };

  if (const Status st = RunPaxParallelTasks(nworkers, std::ref(run_worker));
      !st.ok()) {
    res.status = st;
    return res;
  }

  for (const auto& w : workers) {
    res.stats.Merge(w.stats);
  }
  size_t total_out = 0;
  for (const auto& mr : morsel_rows) {
    total_out += mr.size();
  }
  res.row_indices.reserve(total_out);
  for (const auto& mr : morsel_rows) {
    res.row_indices.insert(res.row_indices.end(), mr.begin(), mr.end());
  }
  return res;
}

double EvalDoubleAggShape(const PaxDoubleAggSpec& agg, double v0, double v1,
                          double v2) noexcept {
  switch (agg.shape) {
    case PaxDoubleAggShape::kSingleCol:
      return v0;
    case PaxDoubleAggShape::kMulTwoCols:
      return v0 * v1;
    case PaxDoubleAggShape::kMulConstMinusCol:
      return v0 * (agg.k0 - v1);
    case PaxDoubleAggShape::kMulConstMinusColMulConstPlusCol:
      return v0 * (agg.k0 - v1) * (agg.k1 + v2);
    case PaxDoubleAggShape::kCountStar:
      return 0.0;
  }
  return 0.0;
}

bool EvalNativeBlockZoneMaps(const PaxNativeColBlockRef* row_cols,
                             std::span<const PaxIntRangePred> int_preds,
                             std::span<const ClosedRange> norm_ranges,
                             std::span<const PaxDoubleRangePred> dbl_preds,
                             std::vector<bool>* int_all_pass,
                             std::vector<bool>* dbl_all_pass) {
  int_all_pass->assign(int_preds.size(), false);
  for (size_t pi = 0; pi < int_preds.size(); ++pi) {
    const auto& c = row_cols[int_preds[pi].col];
    if (c.has_min_max && !c.has_null) {
      if (c.max_int < norm_ranges[pi].lo || c.min_int > norm_ranges[pi].hi) {
        return false;
      }
      if (c.min_int >= norm_ranges[pi].lo && c.max_int <= norm_ranges[pi].hi) {
        (*int_all_pass)[pi] = true;
      }
    }
  }
  dbl_all_pass->assign(dbl_preds.size(), false);
  for (size_t pi = 0; pi < dbl_preds.size(); ++pi) {
    const auto& dp = dbl_preds[pi];
    const auto& c = row_cols[dp.col];
    if (c.has_double_min_max && !c.has_null) {
      const bool miss_lo =
          dp.has_lo &&
          (dp.lo_inclusive ? (c.max_double < dp.lo) : (c.max_double <= dp.lo));
      const bool miss_hi =
          dp.has_hi &&
          (dp.hi_inclusive ? (c.min_double > dp.hi) : (c.min_double >= dp.hi));
      if (miss_lo || miss_hi) {
        return false;
      }
      const bool pass_lo =
          !dp.has_lo ||
          (dp.lo_inclusive ? (c.min_double >= dp.lo) : (c.min_double > dp.lo));
      const bool pass_hi =
          !dp.has_hi ||
          (dp.hi_inclusive ? (c.max_double <= dp.hi) : (c.max_double < dp.hi));
      if (pass_lo && pass_hi) {
        (*dbl_all_pass)[pi] = true;
      }
    }
  }
  return true;
}

uint32_t FirstNonZeroSubRows(
    size_t si, std::span<const RegionSlice> agg0_subs,
    std::span<const std::vector<RegionSlice>> int_subs,
    std::span<const std::vector<RegionSlice>> dbl_subs,
    std::span<const std::vector<RegionSlice>> str_subs) noexcept {
  if (si < agg0_subs.size()) {
    return agg0_subs[si].rows;
  }
  for (const auto& group : {int_subs, dbl_subs, str_subs}) {
    for (const auto& subs : group) {
      if (si < subs.size()) {
        return subs[si].rows;
      }
    }
  }
  return 0;
}

#ifdef TINYLAMB_HAS_LLVM
enum class Q6TryStatus : uint8_t { kNotApplicable, kPrunedEmpty, kExecuted };

Q6TryStatus TryEvalQ6NativeSub(
    uint32_t n, size_t si, const PaxNativeColBlockRef* row_cols,
    std::span<const PaxIntRangePred> int_preds,
    std::span<const ClosedRange> norm_ranges,
    const std::vector<bool>& int_all_pass,
    std::span<const PaxDoubleRangePred> dbl_preds,
    const std::vector<bool>& dbl_all_pass,
    std::span<const PaxVarcharInPred> str_preds, const PaxDoubleAggSpec& agg,
    std::span<const std::vector<RegionSlice>> int_subs,
    std::span<const std::vector<RegionSlice>> dbl_subs,
    std::span<const RegionSlice> agg0_subs, uint64_t* count_out,
    double* sum_out, PaxJitStats* stats) {
  if (int_preds.size() != 1 || dbl_preds.size() != 2 || !str_preds.empty() ||
      agg.shape != PaxDoubleAggShape::kMulTwoCols ||
      (agg.col1 != dbl_preds[0].col && agg.col1 != dbl_preds[1].col) ||
      dbl_all_pass[0] || dbl_all_pass[1] ||
      row_cols[int_preds[0].col].has_null ||
      row_cols[dbl_preds[0].col].has_null ||
      row_cols[dbl_preds[1].col].has_null || row_cols[agg.col0].has_null) {
    return Q6TryStatus::kNotApplicable;
  }
  const size_t d0_idx = (agg.col1 == dbl_preds[0].col) ? 0 : 1;
  const size_t d1_idx = 1 - d0_idx;
  const bool sd_all_in = int_all_pass[0];
  const RegionSlice sd_reg = sd_all_in ? RegionSlice{} : int_subs[0][si];
  const auto d0_alp = ParseZeroExcAlp(dbl_subs[d0_idx][si]);
  const auto d1_alp = ParseZeroExcAlp(dbl_subs[d1_idx][si]);
  const auto ext_alp = ParseZeroExcAlp(agg0_subs[si]);
  const bool enc_ok =
      (sd_all_in ||
       (sd_reg.scheme == PaxChunk::Scheme::kBitWeave && sd_reg.Size() >= 9)) &&
      d0_alp.valid && d0_alp.backend == PaxChunk::Scheme::kBitWeave &&
      d0_alp.inner.Size() >= 9 && d1_alp.valid &&
      d1_alp.backend == PaxChunk::Scheme::kBitWeave &&
      d1_alp.inner.Size() >= 9 && ext_alp.valid &&
      ext_alp.backend == PaxChunk::Scheme::kBitWeave &&
      ext_alp.inner.Size() >= 9;
  ClosedRange r_d0{}, r_d1{};
  if (!enc_ok ||
      !DoubleRangeToAlpMantissaRange(dbl_preds[d0_idx], d0_alp.exp, &r_d0) ||
      !DoubleRangeToAlpMantissaRange(dbl_preds[d1_idx], d1_alp.exp, &r_d1)) {
    return Q6TryStatus::kNotApplicable;
  }
  if (r_d0.empty || r_d1.empty) {
    return Q6TryStatus::kPrunedEmpty;
  }
  const uint8_t w_sd = sd_all_in ? 0 : static_cast<uint8_t>(sd_reg.begin[8]);
  const auto w_d0 = static_cast<uint8_t>(d0_alp.inner.begin[8]);
  const auto w_d1 = static_cast<uint8_t>(d1_alp.inner.begin[8]);
  const auto w_ext = static_cast<uint8_t>(ext_alp.inner.begin[8]);
  if ((!sd_all_in && (w_sd < 1 || w_sd > 56)) || w_d0 < 1 || w_d0 > 56 ||
      w_d1 < 1 || w_d1 > 56 || w_ext < 1 || w_ext > 56) {
    return Q6TryStatus::kNotApplicable;
  }
  auto proj_col = [](const ClosedRange& rng, const char* ptr, uint8_t w,
                     uint64_t* ulo, uint64_t* uhi) {
    const uint64_t max_off = (uint64_t{1} << w) - 1ULL;
    const int p = ProjectRangeToOffset(rng, static_cast<int64_t>(ReadBE64(ptr)),
                                       max_off, ulo, uhi);
    if (p == 1) {
      *ulo = 0;
      *uhi = max_off;
    }
    return p;
  };
  uint64_t sd_ulo = 0, sd_uhi = 0, d0_ulo = 0, d0_uhi = 0, d1_ulo = 0,
           d1_uhi = 0;
  const int sd_proj = sd_all_in ? 1
                                : proj_col(norm_ranges[0], sd_reg.begin, w_sd,
                                           &sd_ulo, &sd_uhi);
  const int d0_proj =
      proj_col(r_d0, d0_alp.inner.begin, w_d0, &d0_ulo, &d0_uhi);
  const int d1_proj =
      proj_col(r_d1, d1_alp.inner.begin, w_d1, &d1_ulo, &d1_uhi);
  if (sd_proj == 0 || d0_proj == 0 || d1_proj == 0) {
    return Q6TryStatus::kPrunedEmpty;
  }
  if (sd_proj < 0 || d0_proj < 0 || d1_proj < 0) {
    return Q6TryStatus::kNotApplicable;
  }
  const bool eff_sd_all = (sd_all_in || sd_proj == 1);
  auto fn = GetFusedQ6BitWeaveKernel(eff_sd_all ? 0 : w_sd, w_d0, w_d1, w_ext,
                                     eff_sd_all, &stats->compile_ms);
  if (fn == nullptr) {
    return Q6TryStatus::kNotApplicable;
  }
  const uint32_t sn_sd =
      eff_sd_all ? n : SafeBitUnpackCount(sd_reg.Size() - 9, n, w_sd);
  const uint32_t sn_d0 = SafeBitUnpackCount(d0_alp.inner.Size() - 9, n, w_d0);
  const uint32_t sn_d1 = SafeBitUnpackCount(d1_alp.inner.Size() - 9, n, w_d1);
  const uint32_t sn_ext =
      SafeBitUnpackCount(ext_alp.inner.Size() - 9, n, w_ext);
  const auto ext_base = static_cast<int64_t>(ReadBE64(ext_alp.inner.begin));
  const double inv_denom =
      1.0 / (kAlpPow10[ext_alp.exp] * kAlpPow10[d0_alp.exp]);
  uint64_t rg_cnt = 0;
  *sum_out += fn(
      n,
      eff_sd_all ? nullptr : reinterpret_cast<const uint8_t*>(sd_reg.begin + 9),
      sn_sd, sd_ulo, sd_uhi - sd_ulo,
      reinterpret_cast<const uint8_t*>(d0_alp.inner.begin + 9), sn_d0, d0_ulo,
      d0_uhi - d0_ulo, static_cast<int64_t>(ReadBE64(d0_alp.inner.begin)),
      reinterpret_cast<const uint8_t*>(d1_alp.inner.begin + 9), sn_d1, d1_ulo,
      d1_uhi - d1_ulo,
      reinterpret_cast<const uint8_t*>(ext_alp.inner.begin + 9), sn_ext,
      ext_base, inv_denom, &rg_cnt);
  *count_out += rg_cnt;
  RecordDirectCompressed(stats, agg0_subs[si].scheme,
                         PaxJitOpKind::kFusedDoubleAgg);
  return Q6TryStatus::kExecuted;
}
#endif

PaxJitDoubleAggResult PaxCompressedJit::FusedDoubleFilterAggregateNativeGrid(
    const PaxNativeGrid& grid, std::span<const PaxIntRangePred> int_preds,
    std::span<const PaxDoubleRangePred> dbl_preds,
    std::span<const PaxVarcharInPred> str_preds, const PaxDoubleAggSpec& agg,
    int threads) {
  PaxJitDoubleAggResult res;
  ScopedPaxJitQueryRecord query_rec(&res.stats);
  if (grid.block_count == 0 || grid.block_rows == nullptr ||
      grid.cols == nullptr) {
    return res;
  }
  std::vector<ClosedRange> norm_ranges;
  norm_ranges.reserve(int_preds.size());
  for (const auto& ip : int_preds) {
    const ClosedRange r = NormalizeRange(ip);
    if (r.empty) {
      res.stats.rgs_pruned_empty = grid.block_count;
      return res;
    }
    norm_ranges.push_back(r);
  }
  for (const auto& sp : str_preds) {
    if (sp.values.empty()) {
      res.stats.rgs_pruned_empty = grid.block_count;
      return res;
    }
  }

  const size_t nworkers =
      std::min<size_t>(std::max(1, threads), grid.block_count);
  struct alignas(64) WorkerOut {
    uint64_t count{0};
    double sum{0.0};
    PaxJitStats stats;
  };
  std::vector<WorkerOut> workers(nworkers);
  alignas(64) std::atomic<uint32_t> next_blk{0};

  auto run_worker = [&](size_t tid) {
    WorkerOut& w = workers[tid];

    std::vector<std::vector<RegionSlice>> int_subs(int_preds.size());
    std::vector<std::vector<RegionSlice>> dbl_subs(dbl_preds.size());
    std::vector<std::vector<RegionSlice>> str_subs(str_preds.size());
    std::vector<RegionSlice> agg0_subs;
    std::vector<RegionSlice> agg1_subs;
    std::vector<RegionSlice> agg2_subs;
    alignas(64) std::array<uint64_t, 16> mask_words{};
    std::array<int64_t, PaxChunk::kRowGroupSize> b0{};
    std::array<int64_t, PaxChunk::kRowGroupSize> b1{};
    std::array<int64_t, PaxChunk::kRowGroupSize> b2{};
    std::vector<bool> int_all_pass;
    std::vector<bool> dbl_all_pass;

    while (true) {
      const uint32_t bi = next_blk.fetch_add(1U, std::memory_order_relaxed);
      if (bi >= grid.block_count) {
        break;
      }
      const uint32_t bn = grid.block_rows[bi];
      if (bn == 0) {
        continue;
      }
      const PaxNativeColBlockRef* row_cols =
          grid.cols + (static_cast<size_t>(bi) * grid.col_count);

      if (!EvalNativeBlockZoneMaps(row_cols, int_preds, norm_ranges, dbl_preds,
                                   &int_all_pass, &dbl_all_pass)) {
        ++w.stats.rgs_pruned_empty;
        continue;
      }

      // Extract zero-copy sub-region descriptors for active columns
      size_t nsubs = 0;
      auto extract_col = [&](slot_t col, std::vector<RegionSlice>* dst) {
        if (!ExtractNativeSubRegionSlices(row_cols[col], bn, dst)) {
          return false;
        }
        if (nsubs == 0) {
          nsubs = dst->size();
        }
        return dst->size() == nsubs;
      };
      bool ok = true;
      for (size_t pi = 0; ok && pi < str_preds.size(); ++pi) {
        ok = extract_col(str_preds[pi].col, &str_subs[pi]);
      }
      for (size_t pi = 0; ok && pi < int_preds.size(); ++pi) {
        if (!int_all_pass[pi]) {
          ok = extract_col(int_preds[pi].col, &int_subs[pi]);
        }
      }
      for (size_t pi = 0; ok && pi < dbl_preds.size(); ++pi) {
        if (!dbl_all_pass[pi]) {
          ok = extract_col(dbl_preds[pi].col, &dbl_subs[pi]);
        }
      }
      const bool has_c1 =
          (agg.shape == PaxDoubleAggShape::kMulTwoCols ||
           agg.shape == PaxDoubleAggShape::kMulConstMinusCol ||
           agg.shape == PaxDoubleAggShape::kMulConstMinusColMulConstPlusCol);
      const bool has_c2 =
          (agg.shape == PaxDoubleAggShape::kMulConstMinusColMulConstPlusCol);
      if (ok && agg.shape != PaxDoubleAggShape::kCountStar) {
        ok = extract_col(agg.col0, &agg0_subs);
        if (ok && has_c1) {
          ok = extract_col(agg.col1, &agg1_subs);
        }
        if (ok && has_c2) {
          ok = extract_col(agg.col2, &agg2_subs);
        }
      }
      if (!ok) {
        ++w.stats.rgs_total;
        ++w.stats.rgs_fallback;
        continue;
      }
      if (nsubs == 0) {
        w.count += bn;
        ++w.stats.rgs_pruned_full;
        continue;
      }

      for (size_t si = 0; si < nsubs; ++si) {
        const uint32_t n =
            FirstNonZeroSubRows(si, agg0_subs, int_subs, dbl_subs, str_subs);
        if (n == 0) {
          continue;
        }
        ++w.stats.rgs_total;

#ifdef TINYLAMB_HAS_LLVM
        const Q6TryStatus q6 = TryEvalQ6NativeSub(
            n, si, row_cols, int_preds, norm_ranges, int_all_pass, dbl_preds,
            dbl_all_pass, str_preds, agg, int_subs, dbl_subs, agg0_subs,
            &w.count, &w.sum, &w.stats);
        if (q6 == Q6TryStatus::kPrunedEmpty) {
          ++w.stats.rgs_pruned_empty;
          continue;
        }
        if (q6 == Q6TryStatus::kExecuted) {
          continue;
        }
#endif

        bool b0_decoded = false;
        bool b1_decoded = false;
        bool b2_decoded = false;

        bool has_mask = false;
        uint32_t alive = n;
        for (size_t pi = 0; pi < str_preds.size() && alive > 0; ++pi) {
          alive = FilterMaskVarcharSlice(str_subs[pi][si], str_preds[pi],
                                         has_mask, mask_words.data(), &w.stats);
          has_mask = true;
        }
        for (size_t pi = 0; pi < int_preds.size() && alive > 0; ++pi) {
          if (int_all_pass[pi]) {
            continue;
          }
          alive = FilterMaskIntSlice(int_subs[pi][si], norm_ranges[pi],
                                     has_mask, mask_words.data(), &w.stats);
          has_mask = true;
        }
        for (size_t pi = 0; pi < dbl_preds.size() && alive > 0; ++pi) {
          if (dbl_all_pass[pi]) {
            continue;
          }
          int64_t* shared_buf = nullptr;
          bool* shared_flag = nullptr;
          if (agg.shape != PaxDoubleAggShape::kCountStar) {
            if (dbl_preds[pi].col == agg.col0) {
              shared_buf = b0.data();
              shared_flag = &b0_decoded;
            } else if (has_c1 && dbl_preds[pi].col == agg.col1) {
              shared_buf = b1.data();
              shared_flag = &b1_decoded;
            } else if (has_c2 && dbl_preds[pi].col == agg.col2) {
              shared_buf = b2.data();
              shared_flag = &b2_decoded;
            }
          }
          alive = FilterMaskDoubleSlice(dbl_subs[pi][si], dbl_preds[pi],
                                        has_mask, mask_words.data(), &w.stats,
                                        shared_buf, shared_flag);
          has_mask = true;
        }
        if (alive == 0) {
          ++w.stats.rgs_pruned_empty;
          continue;
        }
        ++w.stats.rgs_jit_executed;
        w.count += alive;
        if (agg.shape == PaxDoubleAggShape::kCountStar) {
          continue;
        }

        const bool all_in = (!has_mask || alive == n);
#ifdef TINYLAMB_HAS_LLVM
        const auto a0 = ParseZeroExcAlp(agg0_subs[si]);
        if (a0.valid) {
          std::array<int64_t, 64> d0_buf{};
          std::array<int64_t, 64> d1_buf{};
          std::array<int64_t, 64> d2_buf{};
          CompressedColDesc c0{}, c1{}, c2{};
          bool alp_ok = PrepareCompressedCol(a0.inner, &c0, &d0_buf);
          double f0 = kAlpPow10[a0.exp], f1 = 1.0, f2 = 1.0;
          if (alp_ok && has_c1) {
            const auto a1 = ParseZeroExcAlp(agg1_subs[si]);
            alp_ok = a1.valid && PrepareCompressedCol(a1.inner, &c1, &d1_buf);
            if (alp_ok) {
              f1 = kAlpPow10[a1.exp];
            }
          }
          if (alp_ok && has_c2) {
            const auto a2 = ParseZeroExcAlp(agg2_subs[si]);
            alp_ok = a2.valid && PrepareCompressedCol(a2.inner, &c2, &d2_buf);
            if (alp_ok) {
              f2 = kAlpPow10[a2.exp];
              alp_ok = AlpScaledConstIsExactInt64(agg.k0, f1) &&
                       AlpScaledConstIsExactInt64(agg.k1, f2);
            }
          }
          if (alp_ok) {
            if (auto fn = GetAlpDoubleAggKernel(
                    agg.shape, c0.kind, c0.width, c1.kind, c1.width, c2.kind,
                    c2.width, all_in, &w.stats.compile_ms)) {
              RecordDirectCompressed(&w.stats, agg0_subs[si].scheme,
                                     PaxJitOpKind::kFusedDoubleAgg,
                                     /*bump_executed=*/false);
              w.sum += fn(mask_words.data(), n, c0.payload, c0.base, c0.safe_n,
                          c0.dict_vals, f0, c1.payload, c1.base, c1.safe_n,
                          c1.dict_vals, f1, c2.payload, c2.base, c2.safe_n,
                          c2.dict_vals, f2, agg.k0, agg.k1);
              continue;
            }
          }
        }
#endif
        auto read_const_double = [](const RegionSlice& s,
                                    double* out) noexcept {
          if (s.scheme != PaxChunk::Scheme::kConst || s.Size() < 8) {
            return false;
          }
          const uint64_t raw_bits = ReadBE64(s.begin);
          std::memcpy(out, &raw_bits, sizeof(*out));
          return true;
        };
        double c0_dbl = 0.0, c1_dbl = 0.0, c2_dbl = 0.0;
        if (read_const_double(agg0_subs[si], &c0_dbl) &&
            (!has_c1 || read_const_double(agg1_subs[si], &c1_dbl)) &&
            (!has_c2 || read_const_double(agg2_subs[si], &c2_dbl))) {
          RecordDirectCompressed(&w.stats, agg0_subs[si].scheme,
                                 PaxJitOpKind::kFusedDoubleAgg,
                                 /*bump_executed=*/false);
          const double term = EvalDoubleAggShape(agg, c0_dbl, c1_dbl, c2_dbl);
          double local_sum = 0.0;
          for (uint32_t r = 0; r < alive; ++r) {
            local_sum += term;
          }
          w.sum += local_sum;
          continue;
        }
        // General L1-stack decode/sparse gather for surviving sub-regions.
        const bool c1_alias_c0 = has_c1 && (agg.col1 == agg.col0);
        const bool c2_alias_c0 = has_c2 && (agg.col2 == agg.col0);
        const bool c2_alias_c1 =
            has_c2 && !c2_alias_c0 && (agg.col2 == agg.col1);
        const bool c0_need = !b0_decoded;
        const bool c1_need = has_c1 && !c1_alias_c0 && !b1_decoded;
        const bool c2_need =
            has_c2 && !c2_alias_c0 && !c2_alias_c1 && !b2_decoded;
        auto is_sparse = [&](bool need, const RegionSlice& s) {
          return need && !all_in &&
                 IsPaxSubRegionFastRandomAccess(s.begin, s.Size(), s.scheme, n,
                                                alive);
        };
        const bool c0_sparse = is_sparse(c0_need, agg0_subs[si]);
        const bool c1_sparse = has_c1 && is_sparse(c1_need, agg1_subs[si]);
        const bool c2_sparse = has_c2 && is_sparse(c2_need, agg2_subs[si]);
        const bool any_sparse = c0_sparse || c1_sparse || c2_sparse;

        std::array<uint32_t, PaxChunk::kRowGroupSize> surv_idx{};
        uint32_t surv_cnt = 0;
        if (any_sparse) {
          const uint32_t nwords = (n + 63) / 64;
          for (uint32_t wi = 0; wi < nwords; ++wi) {
            uint64_t word = mask_words[wi];
            const uint32_t base_r = wi * 64;
            while (word != 0) {
              const auto bit = static_cast<uint32_t>(std::countr_zero(word));
              word &= word - 1;
              surv_idx[surv_cnt++] = base_r + bit;
            }
          }
        }
        const std::span<const uint32_t> surv_span(surv_idx.data(), surv_cnt);

        bool decode_failed = false;
        auto decode_or_gather = [&](const RegionSlice& sub, bool try_sparse,
                                    int64_t* dst, bool bump_rg) -> bool {
          if (try_sparse &&
              GatherPaxSubRegionNumeric(sub.begin, sub.Size(), sub.scheme,
                                        sub.param, n, surv_span, dst)) {
            RecordDecompressedJit(
                &w.stats, sub.scheme, PaxJitOpKind::kFusedDoubleAgg, surv_cnt,
                static_cast<uint64_t>(surv_cnt) * sizeof(double),
                /*bump_executed=*/false, bump_rg);
            return true;
          }
          if (!DecodePaxSubRegionNumeric(sub.begin, sub.Size(), sub.scheme,
                                         sub.param, n, dst)) {
            decode_failed = true;
            RecordFallbackDecomp(&w.stats, sub.scheme,
                                 PaxJitOpKind::kFusedDoubleAgg, n,
                                 static_cast<uint64_t>(n) * sizeof(double),
                                 /*bump_rg=*/true);
            return false;
          }
          RecordDecompressedJit(&w.stats, sub.scheme,
                                PaxJitOpKind::kFusedDoubleAgg, n,
                                static_cast<uint64_t>(n) * sizeof(double),
                                /*bump_executed=*/false, bump_rg);
          return false;
        };

        const bool g0 = c0_need ? decode_or_gather(agg0_subs[si], c0_sparse,
                                                   b0.data(), true)
                                : false;
        const bool g1 = (!decode_failed && c1_need)
                            ? decode_or_gather(agg1_subs[si], c1_sparse,
                                               b1.data(), !c0_need)
                            : false;
        const bool g2 = (!decode_failed && c2_need)
                            ? decode_or_gather(agg2_subs[si], c2_sparse,
                                               b2.data(), !c0_need && !c1_need)
                            : false;
        if (decode_failed) {
          continue;
        }

        const int64_t* p0 = b0.data();
        const int64_t* p1 = c1_alias_c0 ? p0 : b1.data();
        const int64_t* p2 = c2_alias_c0 ? p0 : (c2_alias_c1 ? p1 : b2.data());
        const bool eff_g1 = c1_alias_c0 ? g0 : g1;
        const bool eff_g2 = c2_alias_c0 ? g0 : (c2_alias_c1 ? eff_g1 : g2);

        auto eval_vals = [&](int64_t raw0, int64_t raw1,
                             int64_t raw2) noexcept -> double {
          double v0 = 0.0, v1 = 0.0, v2 = 0.0;
          std::memcpy(&v0, &raw0, sizeof(v0));
          std::memcpy(&v1, &raw1, sizeof(v1));
          std::memcpy(&v2, &raw2, sizeof(v2));
          return EvalDoubleAggShape(agg, v0, v1, v2);
        };
        if (any_sparse) {
          for (uint32_t j = 0; j < surv_cnt; ++j) {
            const uint32_t r = surv_idx[j];
            const int64_t raw0 = g0 ? p0[j] : p0[r];
            const int64_t raw1 = has_c1 ? (eff_g1 ? p1[j] : p1[r]) : 0;
            const int64_t raw2 = has_c2 ? (eff_g2 ? p2[j] : p2[r]) : 0;
            w.sum += eval_vals(raw0, raw1, raw2);
          }
        } else if (all_in) {
          for (uint32_t i = 0; i < n; ++i) {
            w.sum += eval_vals(p0[i], has_c1 ? p1[i] : 0, has_c2 ? p2[i] : 0);
          }
        } else {
          const uint32_t nwords = (n + 63) / 64;
          for (uint32_t wi = 0; wi < nwords; ++wi) {
            uint64_t word = mask_words[wi];
            const uint32_t base_r = wi * 64;
            while (word != 0) {
              const auto bit = static_cast<uint32_t>(std::countr_zero(word));
              word &= word - 1;
              const uint32_t r = base_r + bit;
              w.sum += eval_vals(p0[r], has_c1 ? p1[r] : 0, has_c2 ? p2[r] : 0);
            }
          }
        }
      }
    }
  };

  if (const Status st = RunPaxParallelTasks(nworkers, std::ref(run_worker));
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
  const auto& table = DecompTelemetryTable();
  for (size_t s = 0; s < kPaxSchemeCount; ++s) {
    for (size_t o = 0; o < static_cast<size_t>(PaxJitOpKind::kCount); ++o) {
      const auto& src = table[s][o];
      auto& dst = out.by_scheme_op[s][o];
      dst.direct_compressed_rgs =
          src.direct_compressed_rgs.load(std::memory_order_relaxed);
      dst.decompressed_jit_rgs =
          src.decompressed_jit_rgs.load(std::memory_order_relaxed);
      dst.fallback_rgs = src.fallback_rgs.load(std::memory_order_relaxed);
      dst.decompressed_rows =
          src.decompressed_rows.load(std::memory_order_relaxed);
      dst.decompressed_bytes =
          src.decompressed_bytes.load(std::memory_order_relaxed);
      out.totals.direct_compressed_rgs += dst.direct_compressed_rgs;
      out.totals.decompressed_jit_rgs += dst.decompressed_jit_rgs;
      out.totals.fallback_rgs += dst.fallback_rgs;
      out.totals.decompressed_rows += dst.decompressed_rows;
      out.totals.decompressed_bytes += dst.decompressed_bytes;
    }
  }
  return out;
}

void PaxCompressedJit::ResetDecompressionTelemetry() noexcept {
  g_pax_decomp_telemetry_enabled.store(true, std::memory_order_release);
  auto& table = DecompTelemetryTable();
  for (size_t s = 0; s < kPaxSchemeCount; ++s) {
    for (size_t o = 0; o < static_cast<size_t>(PaxJitOpKind::kCount); ++o) {
      auto& c = table[s][o];
      c.direct_compressed_rgs.store(0, std::memory_order_relaxed);
      c.decompressed_jit_rgs.store(0, std::memory_order_relaxed);
      c.fallback_rgs.store(0, std::memory_order_relaxed);
      c.decompressed_rows.store(0, std::memory_order_relaxed);
      c.decompressed_bytes.store(0, std::memory_order_relaxed);
    }
  }
}

}  // namespace tinylamb
