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

#include "common/literal_like_pattern.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/endian.hpp"
#include "common/platform/process.hpp"
#include "expression/jit_runtime.hpp"
#include "expression/pax_jit_internal.hpp"
#include "table/pax_chunk/fsst_like.hpp"
#include "table/pax_chunk/pax_chunk_internal.hpp"
#include "table/tlcs_compression.hpp"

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

inline bool Dict64SumFitsInt64(const int64_t* dict_vals, uint16_t ncodes,
                               uint64_t pass_mask, uint32_t n) noexcept {
  if (n == 0) {
    return true;
  }
  const uint64_t max_abs =
      static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) / n;
  for (uint16_t c = 0; c < ncodes; ++c) {
    if ((pass_mask & (uint64_t{1} << c)) != 0ULL &&
        AbsI64ToU64(dict_vals[c]) > max_abs) {
      return false;
    }
  }
  return true;
}

inline bool LaneSumFitsInt64(const int64_t* bases, const int64_t* steps,
                             uint32_t nd, uint32_t n, int64_t lo,
                             int64_t hi) noexcept {
  if (n == 0) {
    return true;
  }
  const uint64_t max_abs =
      static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) / n;
  if (AbsI64ToU64(lo) <= max_abs && AbsI64ToU64(hi) <= max_abs) {
    return true;
  }
  const auto bound = static_cast<__int128_t>(max_abs);
  for (uint32_t l = 0; l < nd; ++l) {
    if (l >= n) {
      break;
    }
    const uint32_t lane_rows = ((n - 1U - l) / nd) + 1U;
    const auto start = static_cast<__int128_t>(bases[l]);
    const __int128_t end =
        start + (static_cast<__int128_t>(lane_rows - 1U) * steps[l]);
    if (start < -bound || start > bound || end < -bound || end > bound) {
      return false;
    }
  }
  return true;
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

inline uint32_t PopcountMaskWords(const uint64_t* words,
                                  uint32_t n_words) noexcept {
#if defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))
  if (n_words >= 8 && HasAvx512Vpopcntdq()) {
    return PopcountMaskWordsAvx512(words, n_words);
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
    for (size_t byte = 0; byte < nbytes; ++byte) {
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

inline uint32_t CountCellNonNullRows(uint32_t n,
                                     const uint8_t* null_bmp) noexcept {
  if (null_bmp == nullptr) {
    return n;
  }
  uint32_t nulls = 0;
  const uint32_t full_bytes = n >> 3U;
  for (uint32_t byte = 0; byte < full_bytes; ++byte) {
    nulls += static_cast<uint32_t>(std::popcount(null_bmp[byte]));
  }
  const uint32_t rem = n & 7U;
  if (rem != 0U) {
    const auto tail_mask = static_cast<uint8_t>(0xFFU << (8U - rem));
    nulls += static_cast<uint32_t>(
        std::popcount(static_cast<uint8_t>(null_bmp[full_bytes] & tail_mask)));
  }
  return n - nulls;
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

class ScopedPaxJitQueryDeltaRecord {
 public:
  explicit ScopedPaxJitQueryDeltaRecord(const PaxJitStats* stats) noexcept
      : stats_(stats),
        is_root_(tl_pax_jit_record_depth == 0U),
        active_(is_root_ && stats != nullptr &&
                tl_pax_jit_query_scope != nullptr) {
    ++tl_pax_jit_record_depth;
    if (active_) {
      before_ = *stats_;
    }
  }
  ScopedPaxJitQueryDeltaRecord(const ScopedPaxJitQueryDeltaRecord&) = delete;
  ScopedPaxJitQueryDeltaRecord& operator=(const ScopedPaxJitQueryDeltaRecord&) =
      delete;
  ScopedPaxJitQueryDeltaRecord(ScopedPaxJitQueryDeltaRecord&&) = delete;
  ScopedPaxJitQueryDeltaRecord& operator=(ScopedPaxJitQueryDeltaRecord&&) =
      delete;
  ~ScopedPaxJitQueryDeltaRecord() {
    --tl_pax_jit_record_depth;
    if (!active_) {
      return;
    }
    PaxJitStats delta;
    delta.rgs_total = stats_->rgs_total - before_.rgs_total;
    delta.rgs_pruned_empty =
        stats_->rgs_pruned_empty - before_.rgs_pruned_empty;
    delta.rgs_pruned_full = stats_->rgs_pruned_full - before_.rgs_pruned_full;
    delta.rgs_jit_executed =
        stats_->rgs_jit_executed - before_.rgs_jit_executed;
    delta.rgs_jit_direct_compressed =
        stats_->rgs_jit_direct_compressed - before_.rgs_jit_direct_compressed;
    delta.rgs_jit_decompressed =
        stats_->rgs_jit_decompressed - before_.rgs_jit_decompressed;
    delta.rgs_fallback = stats_->rgs_fallback - before_.rgs_fallback;
    delta.decompressed_rows =
        stats_->decompressed_rows - before_.decompressed_rows;
    delta.decompressed_bytes =
        stats_->decompressed_bytes - before_.decompressed_bytes;
    delta.compile_ms = stats_->compile_ms - before_.compile_ms;
    PaxJitQueryScope::Record(delta);
  }

  [[nodiscard]] bool IsRoot() const noexcept { return is_root_; }

 private:
  const PaxJitStats* stats_{nullptr};
  bool is_root_{false};
  bool active_{false};
  PaxJitStats before_{};
};

void RecordDirectCompressed(PaxJitStats* st, PaxChunk::Scheme scheme,
                            PaxJitOpKind op,
                            bool bump_executed = true) noexcept {
  if (st != nullptr) {
    if (bump_executed) {
      ++st->rgs_jit_executed;
    }
    ++st->rgs_jit_direct_compressed;
  }
  if (!g_pax_decomp_telemetry_enabled.load(std::memory_order_relaxed))
      [[likely]] {
    return;
  }
  const auto si = static_cast<size_t>(scheme);
  const auto oi = static_cast<size_t>(op);
  if (si < kPaxSchemeCount && oi < static_cast<size_t>(PaxJitOpKind::kCount)) {
    DecompTelemetryTable()[si][oi].direct_compressed_rgs.fetch_add(
        1, std::memory_order_relaxed);
  }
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
  if (!g_pax_decomp_telemetry_enabled.load(std::memory_order_relaxed))
      [[likely]] {
    return;
  }
  const auto si = static_cast<size_t>(scheme);
  const auto oi = static_cast<size_t>(op);
  if (si < kPaxSchemeCount && oi < static_cast<size_t>(PaxJitOpKind::kCount)) {
    auto& c = DecompTelemetryTable()[si][oi];
    if (bump_rg) {
      c.decompressed_jit_rgs.fetch_add(1, std::memory_order_relaxed);
    }
    c.decompressed_rows.fetch_add(rows, std::memory_order_relaxed);
    c.decompressed_bytes.fetch_add(bytes, std::memory_order_relaxed);
  }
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
  if (!g_pax_decomp_telemetry_enabled.load(std::memory_order_relaxed))
      [[likely]] {
    return;
  }
  const auto si = static_cast<size_t>(scheme);
  const auto oi = static_cast<size_t>(op);
  if (si < kPaxSchemeCount && oi < static_cast<size_t>(PaxJitOpKind::kCount)) {
    auto& c = DecompTelemetryTable()[si][oi];
    if (bump_rg) {
      c.fallback_rgs.fetch_add(1, std::memory_order_relaxed);
    }
    c.decompressed_rows.fetch_add(rows, std::memory_order_relaxed);
    c.decompressed_bytes.fetch_add(bytes, std::memory_order_relaxed);
  }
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

// Returns true iff every `m = base + u` (0 <= u < 2^w) and every partial sum of
// up to `count` such mantissas is guaranteed to fit in signed int64_t without
// wrapping.
inline bool AlpBitWeaveMantissaSumFitsInt64(int64_t base, uint32_t w,
                                            uint32_t count) noexcept {
  if (count == 0) {
    return true;
  }
  const auto lo = static_cast<__int128_t>(base);
  const __int128_t hi = static_cast<__int128_t>(base) +
                        static_cast<__int128_t>((uint64_t{1} << w) - 1ULL);
  const __int128_t abs_lo = lo < 0 ? -lo : lo;
  const __int128_t abs_hi = hi < 0 ? -hi : hi;
  const __int128_t max_abs = abs_lo > abs_hi ? abs_lo : abs_hi;
  return max_abs * static_cast<__int128_t>(count) <=
         static_cast<__int128_t>(std::numeric_limits<int64_t>::max());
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

llvm::Value* EmitHorizontalSumV4I64(llvm::IRBuilder<>& b, llvm::Value* v) {
  llvm::Value* e0 = b.CreateExtractElement(v, b.getInt64(0));
  llvm::Value* e1 = b.CreateExtractElement(v, b.getInt64(1));
  llvm::Value* e2 = b.CreateExtractElement(v, b.getInt64(2));
  llvm::Value* e3 = b.CreateExtractElement(v, b.getInt64(3));
  return b.CreateAdd(b.CreateAdd(e0, e1), b.CreateAdd(e2, e3));
}

// ============================================================================
// 1. Compressed Single-Column Filter + Count + OffsetSum JIT Kernels
// ============================================================================
//
// Each kernel operates directly on compressed bytes without materializing an
// int64_t array, and writes (count, sum_lo, sum_hi) via out pointers.

// --- 1A. BitWeave Filter+Count+Sum (specialized on bit width `w`) ---
// Returns matching count; writes sum of matching offsets (uint64_t) to
// *out_off_sum. Caller computes total_sum = (int128)count * base +
// (int128)off_sum.
using BitWeaveFilterSumFn = uint64_t (*)(const uint8_t* payload, uint32_t n,
                                         uint32_t safe_n, uint64_t u_lo,
                                         uint64_t u_span,
                                         uint64_t* out_off_sum);

// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
auto& g_bitweave_filter_sum_cache =
    *new jit_detail::SingleflightJitCache<uint32_t, KernelOwnerPtr>(
        128, 4ULL * 1024 * 1024);

KernelOwnerPtr GetBitWeaveFilterSumKernel(uint32_t w, double* compile_ms) {
  bool cache_hit = false;
  auto owner = g_bitweave_filter_sum_cache.GetOrCompile(
      w,
      [w]() -> KernelOwnerPtr {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_bw_fsum", *ctx);
        llvm::IRBuilder<> b(*ctx);
        llvm::Type* ptr_ty = llvm::PointerType::getUnqual(*ctx);
        llvm::Type* i32 = b.getInt32Ty();
        llvm::Type* i64 = b.getInt64Ty();
        auto* fn_ty = llvm::FunctionType::get(
            i64, {ptr_ty, i32, i32, i64, i64, ptr_ty}, false);
        llvm::Function* fn = llvm::Function::Create(
            fn_ty, llvm::Function::ExternalLinkage, "bw_fsum", mod.get());
        fn->addParamAttr(0, llvm::Attribute::NoAlias);
        fn->addParamAttr(0, llvm::Attribute::ReadOnly);
        fn->addParamAttr(5, llvm::Attribute::NoAlias);

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* fast_hdr = llvm::BasicBlock::Create(*ctx, "fast.hdr", fn);
        auto* fast_body = llvm::BasicBlock::Create(*ctx, "fast.body", fn);
        auto* tail_hdr = llvm::BasicBlock::Create(*ctx, "tail.hdr", fn);
        auto* tail_body = llvm::BasicBlock::Create(*ctx, "tail.body", fn);
        auto* exit_bb = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        auto* arg_payload = fn->getArg(0);
        auto* arg_n = b.CreateZExt(fn->getArg(1), i64);
        auto* arg_safe_n = b.CreateZExt(fn->getArg(2), i64);
        auto* arg_ulo = fn->getArg(3);
        auto* arg_uspan = fn->getArg(4);
        auto* arg_out = fn->getArg(5);
        b.CreateBr(fast_hdr);

        b.SetInsertPoint(fast_hdr);
        auto* i_fast = b.CreatePHI(i64, 2);
        auto* cnt_fast = b.CreatePHI(i64, 2);
        auto* sum_fast = b.CreatePHI(i64, 2);
        i_fast->addIncoming(b.getInt64(0), entry);
        cnt_fast->addIncoming(b.getInt64(0), entry);
        sum_fast->addIncoming(b.getInt64(0), entry);
        b.CreateCondBr(b.CreateICmpULT(i_fast, arg_safe_n), fast_body,
                       tail_hdr);

        b.SetInsertPoint(fast_body);
        llvm::Value* off_f =
            EmitFastUnpackMsb(b, mod.get(), arg_payload, i_fast, w);
        llvm::Value* hit_f =
            b.CreateICmpULE(b.CreateSub(off_f, arg_ulo), arg_uspan);
        llvm::Value* next_cnt_f =
            b.CreateAdd(cnt_fast, b.CreateZExt(hit_f, i64));
        llvm::Value* next_sum_f =
            b.CreateAdd(sum_fast, b.CreateSelect(hit_f, off_f, b.getInt64(0)));
        llvm::Value* next_i_f = b.CreateAdd(i_fast, b.getInt64(1));
        i_fast->addIncoming(next_i_f, fast_body);
        cnt_fast->addIncoming(next_cnt_f, fast_body);
        sum_fast->addIncoming(next_sum_f, fast_body);
        b.CreateBr(fast_hdr);

        b.SetInsertPoint(tail_hdr);
        auto* i_tail = b.CreatePHI(i64, 2);
        auto* cnt_tail = b.CreatePHI(i64, 2);
        auto* sum_tail = b.CreatePHI(i64, 2);
        i_tail->addIncoming(i_fast, fast_hdr);
        cnt_tail->addIncoming(cnt_fast, fast_hdr);
        sum_tail->addIncoming(sum_fast, fast_hdr);
        b.CreateCondBr(b.CreateICmpULT(i_tail, arg_n), tail_body, exit_bb);

        b.SetInsertPoint(tail_body);
        llvm::Value* off_t = EmitSafeUnpackMsb(b, arg_payload, i_tail, w);
        llvm::BasicBlock* tail_latch = b.GetInsertBlock();
        llvm::Value* hit_t =
            b.CreateICmpULE(b.CreateSub(off_t, arg_ulo), arg_uspan);
        llvm::Value* next_cnt_t =
            b.CreateAdd(cnt_tail, b.CreateZExt(hit_t, i64));
        llvm::Value* next_sum_t =
            b.CreateAdd(sum_tail, b.CreateSelect(hit_t, off_t, b.getInt64(0)));
        llvm::Value* next_i_t = b.CreateAdd(i_tail, b.getInt64(1));
        i_tail->addIncoming(next_i_t, tail_latch);
        cnt_tail->addIncoming(next_cnt_t, tail_latch);
        sum_tail->addIncoming(next_sum_t, tail_latch);
        b.CreateBr(tail_hdr);

        b.SetInsertPoint(exit_bb);
        b.CreateStore(sum_tail, arg_out);
        b.CreateRet(cnt_tail);

        return CompileKernelOwner(std::move(mod), std::move(ctx), "bw_fsum");
      },
      KernelOwnerBytes, &cache_hit);
  if (!cache_hit && owner && compile_ms != nullptr) {
    *compile_ms += owner->compile_ms;
  }
  return owner;
}

// --- 1B. ForBp Filter+Count+Sum (specialized on bpv in {1,2,3,4,8}) ---
using ForBpFilterSumFn = uint64_t (*)(const uint8_t* payload, uint32_t n,
                                      uint64_t u_lo, uint64_t u_span,
                                      uint64_t* out_off_sum);

// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
auto& g_forbp_filter_sum_cache =
    *new jit_detail::SingleflightJitCache<uint32_t, KernelOwnerPtr>(
        64, 2ULL * 1024 * 1024);

KernelOwnerPtr GetForBpFilterSumKernel(uint32_t bpv, double* compile_ms) {
  bool cache_hit = false;
  auto owner = g_forbp_filter_sum_cache.GetOrCompile(
      bpv,
      [bpv]() -> KernelOwnerPtr {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_forbp_fsum", *ctx);
        llvm::IRBuilder<> b(*ctx);
        llvm::Type* ptr_ty = llvm::PointerType::getUnqual(*ctx);
        llvm::Type* i32 = b.getInt32Ty();
        llvm::Type* i64 = b.getInt64Ty();
        auto* fn_ty = llvm::FunctionType::get(
            i64, {ptr_ty, i32, i64, i64, ptr_ty}, false);
        llvm::Function* fn = llvm::Function::Create(
            fn_ty, llvm::Function::ExternalLinkage, "forbp_fsum", mod.get());
        fn->addParamAttr(0, llvm::Attribute::NoAlias);
        fn->addParamAttr(0, llvm::Attribute::ReadOnly);
        fn->addParamAttr(4, llvm::Attribute::NoAlias);

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* loop_hdr = llvm::BasicBlock::Create(*ctx, "loop.hdr", fn);
        auto* loop_body = llvm::BasicBlock::Create(*ctx, "loop.body", fn);
        auto* exit_bb = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        auto* arg_payload = fn->getArg(0);
        auto* arg_n = b.CreateZExt(fn->getArg(1), i64);
        auto* arg_ulo = fn->getArg(2);
        auto* arg_uspan = fn->getArg(3);
        auto* arg_out = fn->getArg(4);
        // For non-power-of-two widths (bpv in {3,5,6,7}), leave the last
        // element for a byte-safe tail so the fast loop can use unaligned
        // 32/64-bit loads. For power-of-two widths (bpv in {1,2,4,8}), emit
        // explicit `<4 x i64>` vector IR for the bulk loop and a clean scalar
        // tail for `n % 4`.
        const bool needs_tail = (bpv == 3 || bpv == 5 || bpv == 6 || bpv == 7);
        const bool use_vec4 = (bpv == 1 || bpv == 2 || bpv == 4 || bpv == 8);
        llvm::Value* fast_limit =
            needs_tail ? b.CreateSelect(b.CreateICmpUGT(arg_n, b.getInt64(0)),
                                        b.CreateSub(arg_n, b.getInt64(1)),
                                        b.getInt64(0))
                       : arg_n;

        llvm::BasicBlock* scalar_pred = entry;
        llvm::Value* init_idx = b.getInt64(0);
        llvm::Value* init_cnt = b.getInt64(0);
        llvm::Value* init_sum = b.getInt64(0);
        if (use_vec4) {
          auto* v4i64 = llvm::FixedVectorType::get(i64, 4);
          auto* vloop_hdr =
              llvm::BasicBlock::Create(*ctx, "vloop.hdr", fn, loop_hdr);
          auto* vloop_body =
              llvm::BasicBlock::Create(*ctx, "vloop.body", fn, loop_hdr);
          auto* vloop_done =
              llvm::BasicBlock::Create(*ctx, "vloop.done", fn, loop_hdr);
          llvm::Value* vec_limit = b.CreateAnd(arg_n, b.getInt64(~uint64_t{3}));
          llvm::Value* v_ulo = b.CreateVectorSplat(4, arg_ulo);
          llvm::Value* v_uspan = b.CreateVectorSplat(4, arg_uspan);
          llvm::Value* v_zero = llvm::ConstantInt::get(v4i64, 0);
          b.CreateBr(vloop_hdr);

          b.SetInsertPoint(vloop_hdr);
          auto* v_idx = b.CreatePHI(i64, 2);
          auto* v_cnt = b.CreatePHI(v4i64, 2);
          auto* v_sum = b.CreatePHI(v4i64, 2);
          v_idx->addIncoming(b.getInt64(0), entry);
          v_cnt->addIncoming(v_zero, entry);
          v_sum->addIncoming(v_zero, entry);
          b.CreateCondBr(b.CreateICmpULT(v_idx, vec_limit), vloop_body,
                         vloop_done);

          b.SetInsertPoint(vloop_body);
          llvm::Value* off4 =
              EmitLoadForBpOffsetVec4(b, arg_payload, v_idx, bpv);
          llvm::Value* hit4 =
              b.CreateICmpULE(b.CreateSub(off4, v_ulo), v_uspan);
          llvm::Value* next_v_cnt =
              b.CreateAdd(v_cnt, b.CreateZExt(hit4, v4i64));
          llvm::Value* next_v_sum =
              b.CreateAdd(v_sum, b.CreateSelect(hit4, off4, v_zero));
          llvm::Value* next_v_idx = b.CreateAdd(v_idx, b.getInt64(4));
          v_idx->addIncoming(next_v_idx, vloop_body);
          v_cnt->addIncoming(next_v_cnt, vloop_body);
          v_sum->addIncoming(next_v_sum, vloop_body);
          b.CreateBr(vloop_hdr);

          b.SetInsertPoint(vloop_done);
          init_idx = v_idx;
          init_cnt = EmitHorizontalSumV4I64(b, v_cnt);
          init_sum = EmitHorizontalSumV4I64(b, v_sum);
          scalar_pred = vloop_done;
          b.CreateBr(loop_hdr);
        } else {
          b.CreateBr(loop_hdr);
        }

        b.SetInsertPoint(loop_hdr);
        auto* idx = b.CreatePHI(i64, 2);
        auto* cnt = b.CreatePHI(i64, 2);
        auto* sum = b.CreatePHI(i64, 2);
        idx->addIncoming(init_idx, scalar_pred);
        cnt->addIncoming(init_cnt, scalar_pred);
        sum->addIncoming(init_sum, scalar_pred);
        b.CreateCondBr(b.CreateICmpULT(idx, fast_limit), loop_body, exit_bb);

        b.SetInsertPoint(loop_body);
        llvm::Value* off = EmitLoadForBpOffset(b, arg_payload, idx, bpv, true);
        llvm::Value* hit =
            b.CreateICmpULE(b.CreateSub(off, arg_ulo), arg_uspan);
        llvm::Value* next_cnt = b.CreateAdd(cnt, b.CreateZExt(hit, i64));
        llvm::Value* next_sum =
            b.CreateAdd(sum, b.CreateSelect(hit, off, b.getInt64(0)));
        llvm::Value* next_idx = b.CreateAdd(idx, b.getInt64(1));
        idx->addIncoming(next_idx, loop_body);
        cnt->addIncoming(next_cnt, loop_body);
        sum->addIncoming(next_sum, loop_body);
        b.CreateBr(loop_hdr);

        b.SetInsertPoint(exit_bb);
        llvm::Value* final_cnt = cnt;
        llvm::Value* final_sum = sum;
        if (needs_tail) {
          auto* tail_bb = llvm::BasicBlock::Create(*ctx, "tail", fn);
          auto* ret_bb = llvm::BasicBlock::Create(*ctx, "ret", fn);
          b.CreateCondBr(b.CreateICmpULT(idx, arg_n), tail_bb, ret_bb);

          b.SetInsertPoint(tail_bb);
          llvm::Value* toff =
              EmitLoadForBpOffset(b, arg_payload, idx, bpv, false);
          llvm::Value* thit =
              b.CreateICmpULE(b.CreateSub(toff, arg_ulo), arg_uspan);
          llvm::Value* tcnt = b.CreateAdd(cnt, b.CreateZExt(thit, i64));
          llvm::Value* tsum =
              b.CreateAdd(sum, b.CreateSelect(thit, toff, b.getInt64(0)));
          b.CreateBr(ret_bb);

          b.SetInsertPoint(ret_bb);
          auto* pcnt = b.CreatePHI(i64, 2);
          auto* psum = b.CreatePHI(i64, 2);
          pcnt->addIncoming(cnt, exit_bb);
          pcnt->addIncoming(tcnt, tail_bb);
          psum->addIncoming(sum, exit_bb);
          psum->addIncoming(tsum, tail_bb);
          final_cnt = pcnt;
          final_sum = psum;
        }
        b.CreateStore(final_sum, arg_out);
        b.CreateRet(final_cnt);

        return CompileKernelOwner(std::move(mod), std::move(ctx), "forbp_fsum");
      },
      KernelOwnerBytes, &cache_hit);
  if (!cache_hit && owner && compile_ms != nullptr) {
    *compile_ms += owner->compile_ms;
  }
  return owner;
}

// --- 1C. Dict/OpDict Filter+Count+Sum (specialized on code width `cw`, <= 64
// entries) --- Uses a 64-bit `pass_mask` and pre-swapped host-endian
// `dict_vals[64]`.
using Dict64FilterSumFn = uint64_t (*)(const uint8_t* codes, uint32_t n,
                                       uint32_t safe_n, uint64_t pass_mask,
                                       const int64_t* dict_vals,
                                       int64_t* out_sum);

// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
auto& g_dict64_filter_sum_cache =
    *new jit_detail::SingleflightJitCache<uint32_t, KernelOwnerPtr>(
        64, 2ULL * 1024 * 1024);

KernelOwnerPtr GetDict64FilterSumKernel(uint32_t cw, bool need_sum,
                                        double* compile_ms) {
  const uint32_t key = (cw << 1U) | (need_sum ? 1U : 0U);
  bool cache_hit = false;
  auto owner = g_dict64_filter_sum_cache.GetOrCompile(
      key,
      [cw, need_sum]() -> KernelOwnerPtr {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_dict64_fsum", *ctx);
        llvm::IRBuilder<> b(*ctx);
        llvm::Type* ptr_ty = llvm::PointerType::getUnqual(*ctx);
        llvm::Type* i32 = b.getInt32Ty();
        llvm::Type* i64 = b.getInt64Ty();
        auto* fn_ty = llvm::FunctionType::get(
            i64, {ptr_ty, i32, i32, i64, ptr_ty, ptr_ty}, false);
        llvm::Function* fn = llvm::Function::Create(
            fn_ty, llvm::Function::ExternalLinkage, "dict64_fsum", mod.get());
        fn->addParamAttr(0, llvm::Attribute::NoAlias);
        fn->addParamAttr(0, llvm::Attribute::ReadOnly);
        fn->addParamAttr(4, llvm::Attribute::NoAlias);
        fn->addParamAttr(4, llvm::Attribute::ReadOnly);
        fn->addParamAttr(5, llvm::Attribute::NoAlias);

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* fast_hdr = llvm::BasicBlock::Create(*ctx, "fast.hdr", fn);
        auto* fast_body = llvm::BasicBlock::Create(*ctx, "fast.body", fn);
        auto* tail_hdr = llvm::BasicBlock::Create(*ctx, "tail.hdr", fn);
        auto* tail_body = llvm::BasicBlock::Create(*ctx, "tail.body", fn);
        auto* exit_bb = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        auto* arg_codes = fn->getArg(0);
        auto* arg_n = b.CreateZExt(fn->getArg(1), i64);
        auto* arg_safe_n = b.CreateZExt(fn->getArg(2), i64);
        auto* arg_pmask = fn->getArg(3);
        auto* arg_dict = fn->getArg(4);
        auto* arg_out = fn->getArg(5);
        b.CreateBr(fast_hdr);

        auto emit_step =
            [&](llvm::Value* code, llvm::Value* cur_cnt,
                llvm::Value* cur_sum) -> std::pair<llvm::Value*, llvm::Value*> {
          llvm::Value* bit =
              b.CreateAnd(b.CreateLShr(arg_pmask, code), b.getInt64(1));
          llvm::Value* hit = b.CreateICmpNE(bit, b.getInt64(0));
          llvm::Value* ncnt = b.CreateAdd(cur_cnt, bit);
          if (!need_sum) {
            return {ncnt, cur_sum};
          }
          llvm::Value* val_ptr = b.CreateInBoundsGEP(i64, arg_dict, code);
          llvm::Value* val = b.CreateLoad(i64, val_ptr);
          llvm::Value* nsum =
              b.CreateAdd(cur_sum, b.CreateSelect(hit, val, b.getInt64(0)));
          return {ncnt, nsum};
        };

        b.SetInsertPoint(fast_hdr);
        auto* i_f = b.CreatePHI(i64, 2);
        auto* c_f = b.CreatePHI(i64, 2);
        auto* s_f = b.CreatePHI(i64, 2);
        i_f->addIncoming(b.getInt64(0), entry);
        c_f->addIncoming(b.getInt64(0), entry);
        s_f->addIncoming(b.getInt64(0), entry);
        b.CreateCondBr(b.CreateICmpULT(i_f, arg_safe_n), fast_body, tail_hdr);

        b.SetInsertPoint(fast_body);
        llvm::Value* code_f =
            EmitFastUnpackMsb(b, mod.get(), arg_codes, i_f, cw);
        auto [nc_f, ns_f] = emit_step(code_f, c_f, s_f);
        llvm::Value* ni_f = b.CreateAdd(i_f, b.getInt64(1));
        i_f->addIncoming(ni_f, fast_body);
        c_f->addIncoming(nc_f, fast_body);
        s_f->addIncoming(ns_f, fast_body);
        b.CreateBr(fast_hdr);

        b.SetInsertPoint(tail_hdr);
        auto* i_t = b.CreatePHI(i64, 2);
        auto* c_t = b.CreatePHI(i64, 2);
        auto* s_t = b.CreatePHI(i64, 2);
        i_t->addIncoming(i_f, fast_hdr);
        c_t->addIncoming(c_f, fast_hdr);
        s_t->addIncoming(s_f, fast_hdr);
        b.CreateCondBr(b.CreateICmpULT(i_t, arg_n), tail_body, exit_bb);

        b.SetInsertPoint(tail_body);
        llvm::Value* code_t = EmitSafeUnpackMsb(b, arg_codes, i_t, cw);
        llvm::BasicBlock* tail_latch = b.GetInsertBlock();
        auto [nc_t, ns_t] = emit_step(code_t, c_t, s_t);
        llvm::Value* ni_t = b.CreateAdd(i_t, b.getInt64(1));
        i_t->addIncoming(ni_t, tail_latch);
        c_t->addIncoming(nc_t, tail_latch);
        s_t->addIncoming(ns_t, tail_latch);
        b.CreateBr(tail_hdr);

        b.SetInsertPoint(exit_bb);
        if (need_sum) {
          b.CreateStore(s_t, arg_out);
        }
        b.CreateRet(c_t);

        return CompileKernelOwner(std::move(mod), std::move(ctx),
                                  "dict64_fsum");
      },
      KernelOwnerBytes, &cache_hit);
  if (!cache_hit && owner && compile_ms != nullptr) {
    *compile_ms += owner->compile_ms;
  }
  return owner;
}

// --- 1D. EliasFano Monotone Filter+Count+Sum (specialized on low-bits `l`) ---
// Walks high bitmap via ctlz (MSB-first) and combines with low `l` bits,
// stopping early as soon as offset > u_hi (monotone non-decreasing!).
using EliasFanoFilterSumFn = uint64_t (*)(const uint8_t* hbmp,
                                          const uint8_t* lowbits, uint32_t n,
                                          uint32_t safe_low_n, uint64_t u_lo,
                                          uint64_t u_hi, uint64_t* out_off_sum);

// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
auto& g_ef_filter_sum_cache =
    *new jit_detail::SingleflightJitCache<uint32_t, KernelOwnerPtr>(
        128, 4ULL * 1024 * 1024);

KernelOwnerPtr GetEliasFanoFilterSumKernel(uint32_t l, double* compile_ms) {
  bool cache_hit = false;
  auto owner = g_ef_filter_sum_cache.GetOrCompile(
      l,
      [l]() -> KernelOwnerPtr {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_ef_fsum", *ctx);
        llvm::IRBuilder<> b(*ctx);
        llvm::Type* ptr_ty = llvm::PointerType::getUnqual(*ctx);
        llvm::Type* i8 = b.getInt8Ty();
        llvm::Type* i32 = b.getInt32Ty();
        llvm::Type* i64 = b.getInt64Ty();
        auto* fn_ty = llvm::FunctionType::get(
            i64, {ptr_ty, ptr_ty, i32, i32, i64, i64, ptr_ty}, false);
        llvm::Function* fn = llvm::Function::Create(
            fn_ty, llvm::Function::ExternalLinkage, "ef_fsum", mod.get());
        fn->addParamAttr(0, llvm::Attribute::NoAlias);
        fn->addParamAttr(0, llvm::Attribute::ReadOnly);
        fn->addParamAttr(1, llvm::Attribute::NoAlias);
        fn->addParamAttr(1, llvm::Attribute::ReadOnly);
        fn->addParamAttr(6, llvm::Attribute::NoAlias);

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* byte_hdr = llvm::BasicBlock::Create(*ctx, "byte.hdr", fn);
        auto* bit_hdr = llvm::BasicBlock::Create(*ctx, "bit.hdr", fn);
        auto* bit_body = llvm::BasicBlock::Create(*ctx, "bit.body", fn);
        auto* low_fast = llvm::BasicBlock::Create(*ctx, "low.fast", fn);
        auto* low_safe = llvm::BasicBlock::Create(*ctx, "low.safe", fn);
        auto* low_merge = llvm::BasicBlock::Create(*ctx, "low.merge", fn);
        auto* byte_next = llvm::BasicBlock::Create(*ctx, "byte.next", fn);
        auto* exit_bb = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        auto* arg_hbmp = fn->getArg(0);
        auto* arg_low = fn->getArg(1);
        auto* arg_n = b.CreateZExt(fn->getArg(2), i64);
        auto* arg_safe_low = b.CreateZExt(fn->getArg(3), i64);
        auto* arg_ulo = fn->getArg(4);
        auto* arg_uhi = fn->getArg(5);
        auto* arg_out = fn->getArg(6);
        llvm::Function* ctlz_i8 =
            IntrinsicDecl(mod.get(), llvm::Intrinsic::ctlz, {i8});
        b.CreateBr(byte_hdr);

        // Outer loop over bytes of hbmp (safe for any hlen without OOB word
        // loads)
        b.SetInsertPoint(byte_hdr);
        auto* byte_idx = b.CreatePHI(i64, 2);
        auto* row_idx = b.CreatePHI(i64, 2);
        auto* cnt_outer = b.CreatePHI(i64, 2);
        auto* sum_outer = b.CreatePHI(i64, 2);
        byte_idx->addIncoming(b.getInt64(0), entry);
        row_idx->addIncoming(b.getInt64(0), entry);
        cnt_outer->addIncoming(b.getInt64(0), entry);
        sum_outer->addIncoming(b.getInt64(0), entry);

        llvm::Value* cur_byte =
            b.CreateLoad(i8, b.CreateInBoundsGEP(i8, arg_hbmp, byte_idx));
        b.CreateBr(bit_hdr);

        // Inner loop over set bits in cur_byte (MSB-first)
        b.SetInsertPoint(bit_hdr);
        auto* bits = b.CreatePHI(i8, 2);
        auto* r_in = b.CreatePHI(i64, 2);
        auto* c_in = b.CreatePHI(i64, 2);
        auto* s_in = b.CreatePHI(i64, 2);
        bits->addIncoming(cur_byte, byte_hdr);
        r_in->addIncoming(row_idx, byte_hdr);
        c_in->addIncoming(cnt_outer, byte_hdr);
        s_in->addIncoming(sum_outer, byte_hdr);

        llvm::Value* has_bit = b.CreateICmpNE(bits, b.getInt8(0));
        llvm::Value* more_rows = b.CreateICmpULT(r_in, arg_n);
        b.CreateCondBr(b.CreateAnd(has_bit, more_rows), bit_body, byte_next);

        b.SetInsertPoint(bit_body);
        llvm::Value* lz = b.CreateCall(ctlz_i8, {bits, b.getTrue()});
        llvm::Value* lz64 = b.CreateZExt(lz, i64);
        llvm::Value* clear_mask =
            b.CreateNot(b.CreateLShr(b.getInt8(0x80U), lz));
        llvm::Value* rem_bits = b.CreateAnd(bits, clear_mask);
        llvm::Value* pos =
            b.CreateAdd(b.CreateShl(byte_idx, b.getInt64(3)), lz64);
        llvm::Value* h = b.CreateSub(pos, r_in);
        llvm::Value* hpart = (l == 0) ? h : b.CreateShl(h, b.getInt64(l));
        if (l == 0) {
          b.CreateBr(low_merge);
        } else {
          b.CreateCondBr(b.CreateICmpULT(r_in, arg_safe_low), low_fast,
                         low_safe);
        }

        b.SetInsertPoint(low_fast);
        llvm::Value* lval_fast =
            (l == 0) ? b.getInt64(0)
                     : EmitFastUnpackMsb(b, mod.get(), arg_low, r_in, l);
        b.CreateBr(low_merge);

        b.SetInsertPoint(low_safe);
        llvm::Value* lval_safe =
            (l == 0) ? b.getInt64(0) : EmitSafeUnpackMsb(b, arg_low, r_in, l);
        llvm::BasicBlock* low_safe_latch = b.GetInsertBlock();
        b.CreateBr(low_merge);

        b.SetInsertPoint(low_merge);
        llvm::Value* off = nullptr;
        if (l == 0) {
          off = hpart;
        } else {
          auto* lphi = b.CreatePHI(i64, 2);
          lphi->addIncoming(lval_fast, low_fast);
          lphi->addIncoming(lval_safe, low_safe_latch);
          off = b.CreateOr(hpart, lphi);
        }
        // Monotone early exit: if off > u_hi, no subsequent row can match!
        llvm::Value* past_hi = b.CreateICmpUGT(off, arg_uhi);
        llvm::Value* ge_lo = b.CreateICmpUGE(off, arg_ulo);
        llvm::Value* hit = b.CreateAnd(ge_lo, b.CreateNot(past_hi));
        llvm::Value* nc = b.CreateAdd(c_in, b.CreateZExt(hit, i64));
        llvm::Value* ns =
            b.CreateAdd(s_in, b.CreateSelect(hit, off, b.getInt64(0)));
        llvm::Value* nr = b.CreateAdd(r_in, b.getInt64(1));
        bits->addIncoming(rem_bits, low_merge);
        r_in->addIncoming(nr, low_merge);
        c_in->addIncoming(nc, low_merge);
        s_in->addIncoming(ns, low_merge);
        b.CreateCondBr(past_hi, exit_bb, bit_hdr);

        b.SetInsertPoint(byte_next);
        llvm::Value* next_byte = b.CreateAdd(byte_idx, b.getInt64(1));
        byte_idx->addIncoming(next_byte, byte_next);
        row_idx->addIncoming(r_in, byte_next);
        cnt_outer->addIncoming(c_in, byte_next);
        sum_outer->addIncoming(s_in, byte_next);
        b.CreateCondBr(b.CreateICmpULT(r_in, arg_n), byte_hdr, exit_bb);

        b.SetInsertPoint(exit_bb);
        auto* final_c = b.CreatePHI(i64, 2);
        auto* final_s = b.CreatePHI(i64, 2);
        final_c->addIncoming(c_in, low_merge);
        final_c->addIncoming(c_in, byte_next);
        final_s->addIncoming(s_in, low_merge);
        final_s->addIncoming(s_in, byte_next);
        b.CreateStore(final_s, arg_out);
        b.CreateRet(final_c);

        return CompileKernelOwner(std::move(mod), std::move(ctx), "ef_fsum");
      },
      KernelOwnerBytes, &cache_hit);
  if (!cache_hit && owner && compile_ms != nullptr) {
    *compile_ms += owner->compile_ms;
  }
  return owner;
}

// --- 1E. Lane (nexc == 0) Filter+Count+Sum (specialized on lane count `nd`)
// ---
using LaneFilterSumFn = uint64_t (*)(const int64_t* lane_bases,
                                     const int64_t* lane_steps, uint32_t n,
                                     int64_t lo, int64_t hi, int64_t* out_sum);

// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
auto& g_lane_filter_sum_cache =
    *new jit_detail::SingleflightJitCache<uint32_t, KernelOwnerPtr>(
        64, 2ULL * 1024 * 1024);

KernelOwnerPtr GetLaneFilterSumKernel(uint32_t nd, double* compile_ms) {
  bool cache_hit = false;
  auto owner = g_lane_filter_sum_cache.GetOrCompile(
      nd,
      [nd]() -> KernelOwnerPtr {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_lane_fsum", *ctx);
        llvm::IRBuilder<> b(*ctx);
        llvm::Type* ptr_ty = llvm::PointerType::getUnqual(*ctx);
        llvm::Type* i32 = b.getInt32Ty();
        llvm::Type* i64 = b.getInt64Ty();
        auto* fn_ty = llvm::FunctionType::get(
            i64, {ptr_ty, ptr_ty, i32, i64, i64, ptr_ty}, false);
        llvm::Function* fn = llvm::Function::Create(
            fn_ty, llvm::Function::ExternalLinkage, "lane_fsum", mod.get());
        fn->addParamAttr(0, llvm::Attribute::NoAlias);
        fn->addParamAttr(0, llvm::Attribute::ReadOnly);
        fn->addParamAttr(1, llvm::Attribute::NoAlias);
        fn->addParamAttr(1, llvm::Attribute::ReadOnly);
        fn->addParamAttr(5, llvm::Attribute::NoAlias);

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* loop_hdr = llvm::BasicBlock::Create(*ctx, "loop.hdr", fn);
        auto* loop_body = llvm::BasicBlock::Create(*ctx, "loop.body", fn);
        auto* tail_hdr = llvm::BasicBlock::Create(*ctx, "tail.hdr", fn);
        auto* tail_body = llvm::BasicBlock::Create(*ctx, "tail.body", fn);
        auto* exit_bb = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        auto* arg_bases = fn->getArg(0);
        auto* arg_steps = fn->getArg(1);
        auto* arg_n = b.CreateZExt(fn->getArg(2), i64);
        auto* arg_lo = fn->getArg(3);
        auto* arg_hi = fn->getArg(4);
        auto* arg_out = fn->getArg(5);
        // Load all `nd` lane bases and steps into SSA registers before the
        // loop!
        std::vector<llvm::Value*> bases(nd);
        std::vector<llvm::Value*> steps(nd);
        for (uint32_t k = 0; k < nd; ++k) {
          bases[k] = b.CreateLoad(
              i64, b.CreateInBoundsGEP(i64, arg_bases, b.getInt64(k)));
          steps[k] = b.CreateLoad(
              i64, b.CreateInBoundsGEP(i64, arg_steps, b.getInt64(k)));
        }
        llvm::Value* full_ticks = b.CreateUDiv(arg_n, b.getInt64(nd));
        llvm::Value* tail_rem = b.CreateURem(arg_n, b.getInt64(nd));
        b.CreateBr(loop_hdr);

        // Full ticks: completely unrolled across all `nd` lanes with zero
        // memory loads
        b.SetInsertPoint(loop_hdr);
        auto* tick = b.CreatePHI(i64, 2);
        auto* cnt_f = b.CreatePHI(i64, 2);
        auto* sum_f = b.CreatePHI(i64, 2);
        tick->addIncoming(b.getInt64(0), entry);
        cnt_f->addIncoming(b.getInt64(0), entry);
        sum_f->addIncoming(b.getInt64(0), entry);
        b.CreateCondBr(b.CreateICmpULT(tick, full_ticks), loop_body, tail_hdr);

        b.SetInsertPoint(loop_body);
        llvm::Value* cur_c = cnt_f;
        llvm::Value* cur_s = sum_f;
        for (uint32_t k = 0; k < nd; ++k) {
          llvm::Value* val = b.CreateAdd(bases[k], b.CreateMul(tick, steps[k]));
          llvm::Value* hit = b.CreateAnd(b.CreateICmpSGE(val, arg_lo),
                                         b.CreateICmpSLE(val, arg_hi));
          cur_c = b.CreateAdd(cur_c, b.CreateZExt(hit, i64));
          cur_s = b.CreateAdd(cur_s, b.CreateSelect(hit, val, b.getInt64(0)));
        }
        llvm::Value* next_tick = b.CreateAdd(tick, b.getInt64(1));
        tick->addIncoming(next_tick, loop_body);
        cnt_f->addIncoming(cur_c, loop_body);
        sum_f->addIncoming(cur_s, loop_body);
        b.CreateBr(loop_hdr);

        // Tail rows (< nd)
        b.SetInsertPoint(tail_hdr);
        auto* k_t = b.CreatePHI(i64, 2);
        auto* cnt_t = b.CreatePHI(i64, 2);
        auto* sum_t = b.CreatePHI(i64, 2);
        k_t->addIncoming(b.getInt64(0), loop_hdr);
        cnt_t->addIncoming(cnt_f, loop_hdr);
        sum_t->addIncoming(sum_f, loop_hdr);
        b.CreateCondBr(b.CreateICmpULT(k_t, tail_rem), tail_body, exit_bb);

        b.SetInsertPoint(tail_body);
        llvm::Value* tb =
            b.CreateLoad(i64, b.CreateInBoundsGEP(i64, arg_bases, k_t));
        llvm::Value* ts =
            b.CreateLoad(i64, b.CreateInBoundsGEP(i64, arg_steps, k_t));
        llvm::Value* tval = b.CreateAdd(tb, b.CreateMul(full_ticks, ts));
        llvm::Value* thit = b.CreateAnd(b.CreateICmpSGE(tval, arg_lo),
                                        b.CreateICmpSLE(tval, arg_hi));
        k_t->addIncoming(b.CreateAdd(k_t, b.getInt64(1)), tail_body);
        cnt_t->addIncoming(b.CreateAdd(cnt_t, b.CreateZExt(thit, i64)),
                           tail_body);
        sum_t->addIncoming(
            b.CreateAdd(sum_t, b.CreateSelect(thit, tval, b.getInt64(0))),
            tail_body);
        b.CreateBr(tail_hdr);

        b.SetInsertPoint(exit_bb);
        b.CreateStore(sum_t, arg_out);
        b.CreateRet(cnt_t);

        return CompileKernelOwner(std::move(mod), std::move(ctx), "lane_fsum");
      },
      KernelOwnerBytes, &cache_hit);
  if (!cache_hit && owner && compile_ms != nullptr) {
    *compile_ms += owner->compile_ms;
  }
  return owner;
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

using BitWeaveMaskFn = uint32_t (*)(const uint8_t* payload, uint32_t n,
                                    uint32_t safe_n, uint64_t u_lo,
                                    uint64_t u_span, uint64_t* mask_words);

// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
auto& g_bw_mask_cache =
    *new jit_detail::SingleflightJitCache<uint32_t, KernelOwnerPtr>(
        256, 4ULL * 1024 * 1024);

KernelLease<BitWeaveMaskFn> GetBitWeaveMaskKernel(uint32_t w, bool and_mode,
                                                  double* compile_ms) {
  const uint32_t key = (w << 1U) | (and_mode ? 1U : 0U);
  static thread_local jit_detail::BoundedTlsJitCache<uint32_t, KernelOwnerPtr,
                                                     64>
      tl_cache;
  if (auto hit = tl_cache.Lookup(key)) {
    return KernelLease<BitWeaveMaskFn>(std::move(hit));
  }
  bool cache_hit = false;
  auto owner = g_bw_mask_cache.GetOrCompile(
      key,
      [w, and_mode]() -> KernelOwnerPtr {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_bw_mask", *ctx);
        llvm::IRBuilder<> b(*ctx);
        llvm::Type* ptr_ty = llvm::PointerType::getUnqual(*ctx);
        llvm::Type* i32 = b.getInt32Ty();
        llvm::Type* i64 = b.getInt64Ty();
        auto* fn_ty = llvm::FunctionType::get(
            i32, {ptr_ty, i32, i32, i64, i64, ptr_ty}, false);
        llvm::Function* fn = llvm::Function::Create(
            fn_ty, llvm::Function::ExternalLinkage, "bw_mask", mod.get());
        fn->addParamAttr(0, llvm::Attribute::NoAlias);
        fn->addParamAttr(0, llvm::Attribute::ReadOnly);
        fn->addParamAttr(5, llvm::Attribute::NoAlias);

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* word_hdr = llvm::BasicBlock::Create(*ctx, "word.hdr", fn);
        auto* word_check = llvm::BasicBlock::Create(*ctx, "word.check", fn);
        auto* word_mode = llvm::BasicBlock::Create(*ctx, "word.mode", fn);
        const bool use_swar_fast = (w == 1 || w == 2 || w == 4 || w == 8);
        auto* fast_hdr = llvm::BasicBlock::Create(*ctx, "fast.hdr", fn);
        llvm::BasicBlock* fast_body =
            use_swar_fast ? nullptr
                          : llvm::BasicBlock::Create(*ctx, "fast.body", fn);
        auto* bit_hdr = llvm::BasicBlock::Create(*ctx, "bit.hdr", fn);
        auto* bit_disp = llvm::BasicBlock::Create(*ctx, "bit.disp", fn);
        auto* bit_fast = llvm::BasicBlock::Create(*ctx, "bit.fast", fn);
        auto* bit_safe = llvm::BasicBlock::Create(*ctx, "bit.safe", fn);
        auto* bit_merge = llvm::BasicBlock::Create(*ctx, "bit.merge", fn);
        auto* word_store = llvm::BasicBlock::Create(*ctx, "word.store", fn);
        auto* word_next = llvm::BasicBlock::Create(*ctx, "word.next", fn);
        auto* exit_bb = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        auto* arg_payload = fn->getArg(0);
        auto* arg_n = b.CreateZExt(fn->getArg(1), i64);
        auto* arg_safe_n = b.CreateZExt(fn->getArg(2), i64);
        auto* arg_ulo = fn->getArg(3);
        auto* arg_uspan = fn->getArg(4);
        auto* arg_mask = fn->getArg(5);
        llvm::Function* ctpop64 =
            IntrinsicDecl(mod.get(), llvm::Intrinsic::ctpop, {i64});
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
        llvm::Value* wlen = b.CreateSelect(b.CreateICmpULT(rem, b.getInt64(64)),
                                           rem, b.getInt64(64));
        if (and_mode) {
          // Skip entire 64-row word if previous predicate cleared all its bits!
          b.CreateCondBr(b.CreateICmpEQ(old_word, b.getInt64(0)), word_next,
                         word_mode);
        } else {
          b.CreateBr(word_mode);
        }

        // Hoist the safe-bounds check once per 64-row word so the inner 64-row
        // loop is completely branchless and vectorizable by LLVM O3!
        b.SetInsertPoint(word_mode);
        llvm::Value* word_end = b.CreateAdd(row_base, b.getInt64(64));
        llvm::Value* is_fast_word =
            b.CreateAnd(b.CreateICmpULE(word_end, arg_safe_n),
                        b.CreateICmpULE(word_end, arg_n));
        b.CreateCondBr(is_fast_word, fast_hdr, bit_hdr);

        b.SetInsertPoint(fast_hdr);
        llvm::Value* facc = nullptr;
        if (w == 1) {
          llvm::Value* p0 =
              b.CreateICmpULE(b.CreateSub(b.getInt64(0), arg_ulo), arg_uspan);
          llvm::Value* p1 =
              b.CreateICmpULE(b.CreateSub(b.getInt64(1), arg_ulo), arg_uspan);
          facc = EmitSwarMask64W1(b, mod.get(), arg_payload, wi, p0, p1);
          b.CreateBr(word_store);
        } else if (w == 2) {
          llvm::Value* p0 =
              b.CreateICmpULE(b.CreateSub(b.getInt64(0), arg_ulo), arg_uspan);
          llvm::Value* p1 =
              b.CreateICmpULE(b.CreateSub(b.getInt64(1), arg_ulo), arg_uspan);
          llvm::Value* p2 =
              b.CreateICmpULE(b.CreateSub(b.getInt64(2), arg_ulo), arg_uspan);
          llvm::Value* p3 =
              b.CreateICmpULE(b.CreateSub(b.getInt64(3), arg_ulo), arg_uspan);
          facc =
              EmitSwarMask64W2(b, mod.get(), arg_payload, wi, p0, p1, p2, p3);
          b.CreateBr(word_store);
        } else if (w == 4) {
          facc = EmitSimdMask64W4Range(b, arg_payload, wi, arg_ulo, arg_uspan);
          b.CreateBr(word_store);
        } else if (w == 8) {
          facc = EmitSimdMask64W8Range(b, arg_payload, wi, arg_ulo, arg_uspan);
          b.CreateBr(word_store);
        } else if (and_mode) {
          llvm::Function* cttz64 =
              IntrinsicDecl(mod.get(), llvm::Intrinsic::cttz, {i64});
          auto* cur_w = b.CreatePHI(i64, 2);
          auto* facc_phi = b.CreatePHI(i64, 2);
          facc = facc_phi;
          cur_w->addIncoming(old_word, word_mode);
          facc_phi->addIncoming(b.getInt64(0), word_mode);
          b.CreateCondBr(b.CreateICmpNE(cur_w, b.getInt64(0)), fast_body,
                         word_store);

          b.SetInsertPoint(fast_body);
          llvm::Value* tz = b.CreateCall(cttz64, {cur_w, b.getTrue()});
          llvm::Value* next_w =
              b.CreateAnd(cur_w, b.CreateSub(cur_w, b.getInt64(1)));
          llvm::Value* frow = b.CreateAdd(row_base, tz);
          llvm::Value* foff =
              EmitFastUnpackMsb(b, mod.get(), arg_payload, frow, w);
          llvm::Value* fhit =
              b.CreateICmpULE(b.CreateSub(foff, arg_ulo), arg_uspan);
          llvm::Value* fbit = b.CreateShl(b.CreateZExt(fhit, i64), tz);
          cur_w->addIncoming(next_w, fast_body);
          facc_phi->addIncoming(b.CreateOr(facc_phi, fbit), fast_body);
          b.CreateBr(fast_hdr);
        } else {
          auto* fbi = b.CreatePHI(i64, 2);
          auto* facc_phi = b.CreatePHI(i64, 2);
          facc = facc_phi;
          fbi->addIncoming(b.getInt64(0), word_mode);
          facc_phi->addIncoming(b.getInt64(0), word_mode);
          b.CreateCondBr(b.CreateICmpULT(fbi, b.getInt64(64)), fast_body,
                         word_store);

          b.SetInsertPoint(fast_body);
          llvm::Value* frow = b.CreateAdd(row_base, fbi);
          llvm::Value* foff =
              EmitFastUnpackMsb(b, mod.get(), arg_payload, frow, w);
          llvm::Value* fhit =
              b.CreateICmpULE(b.CreateSub(foff, arg_ulo), arg_uspan);
          llvm::Value* fbit = b.CreateShl(b.CreateZExt(fhit, i64), fbi);
          fbi->addIncoming(b.CreateAdd(fbi, b.getInt64(1)), fast_body);
          facc_phi->addIncoming(b.CreateOr(facc_phi, fbit), fast_body);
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
        llvm::Value* off_f =
            EmitFastUnpackMsb(b, mod.get(), arg_payload, row, w);
        b.CreateBr(bit_merge);

        b.SetInsertPoint(bit_safe);
        llvm::Value* off_s = EmitSafeUnpackMsb(b, arg_payload, row, w);
        llvm::BasicBlock* bit_safe_latch = b.GetInsertBlock();
        b.CreateBr(bit_merge);

        b.SetInsertPoint(bit_merge);
        auto* off = b.CreatePHI(i64, 2);
        off->addIncoming(off_f, bit_fast);
        off->addIncoming(off_s, bit_safe_latch);
        llvm::Value* hit =
            b.CreateICmpULE(b.CreateSub(off, arg_ulo), arg_uspan);
        llvm::Value* bit = b.CreateShl(b.CreateZExt(hit, i64), bi);
        llvm::Value* next_acc = b.CreateOr(acc_word, bit);
        bi->addIncoming(b.CreateAdd(bi, b.getInt64(1)), bit_merge);
        acc_word->addIncoming(next_acc, bit_merge);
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
        total_alive->addIncoming(b.CreateAdd(total_alive, add_alive),
                                 word_next);
        b.CreateBr(word_hdr);

        b.SetInsertPoint(exit_bb);
        b.CreateRet(b.CreateTrunc(total_alive, i32));

        return CompileKernelOwner(std::move(mod), std::move(ctx), "bw_mask");
      },
      KernelOwnerBytes, &cache_hit);
  if (!cache_hit && owner && compile_ms != nullptr) {
    *compile_ms += owner->compile_ms;
  }
  if (owner && owner->fn_ptr != nullptr) {
    tl_cache.Insert(key, owner);
  }
  return KernelLease<BitWeaveMaskFn>(std::move(owner));
}

// Dict/OpDict (INT64 or VARCHAR, ncodes <= 64) -> 1024-bit selection mask JIT.
using Dict64MaskFn = uint32_t (*)(const uint8_t* codes, uint32_t n,
                                  uint32_t safe_n, uint64_t pass_mask,
                                  uint64_t* mask_words);

// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
auto& g_dict64_mask_cache =
    *new jit_detail::SingleflightJitCache<uint32_t, KernelOwnerPtr>(
        64, 2ULL * 1024 * 1024);

KernelLease<Dict64MaskFn> GetDict64MaskKernel(uint32_t cw, bool and_mode,
                                              double* compile_ms) {
  const uint32_t key = (cw << 1U) | (and_mode ? 1U : 0U);
  static thread_local jit_detail::BoundedTlsJitCache<uint32_t, KernelOwnerPtr,
                                                     64>
      tl_cache;
  if (auto hit = tl_cache.Lookup(key)) {
    return KernelLease<Dict64MaskFn>(std::move(hit));
  }
  bool cache_hit = false;
  auto owner = g_dict64_mask_cache.GetOrCompile(
      key,
      [cw, and_mode]() -> KernelOwnerPtr {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_dict64_mask", *ctx);
        llvm::IRBuilder<> b(*ctx);
        llvm::Type* ptr_ty = llvm::PointerType::getUnqual(*ctx);
        llvm::Type* i32 = b.getInt32Ty();
        llvm::Type* i64 = b.getInt64Ty();
        auto* fn_ty = llvm::FunctionType::get(
            i32, {ptr_ty, i32, i32, i64, ptr_ty}, false);
        llvm::Function* fn = llvm::Function::Create(
            fn_ty, llvm::Function::ExternalLinkage, "dict64_mask", mod.get());
        fn->addParamAttr(0, llvm::Attribute::NoAlias);
        fn->addParamAttr(0, llvm::Attribute::ReadOnly);
        fn->addParamAttr(4, llvm::Attribute::NoAlias);

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* word_hdr = llvm::BasicBlock::Create(*ctx, "word.hdr", fn);
        auto* word_check = llvm::BasicBlock::Create(*ctx, "word.check", fn);
        auto* word_mode = llvm::BasicBlock::Create(*ctx, "word.mode", fn);
        const bool use_swar_fast = (cw == 1 || cw == 2);
        auto* fast_hdr = llvm::BasicBlock::Create(*ctx, "fast.hdr", fn);
        llvm::BasicBlock* fast_body =
            use_swar_fast ? nullptr
                          : llvm::BasicBlock::Create(*ctx, "fast.body", fn);
        auto* bit_hdr = llvm::BasicBlock::Create(*ctx, "bit.hdr", fn);
        auto* bit_disp = llvm::BasicBlock::Create(*ctx, "bit.disp", fn);
        auto* bit_fast = llvm::BasicBlock::Create(*ctx, "bit.fast", fn);
        auto* bit_safe = llvm::BasicBlock::Create(*ctx, "bit.safe", fn);
        auto* bit_merge = llvm::BasicBlock::Create(*ctx, "bit.merge", fn);
        auto* word_store = llvm::BasicBlock::Create(*ctx, "word.store", fn);
        auto* word_next = llvm::BasicBlock::Create(*ctx, "word.next", fn);
        auto* exit_bb = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        auto* arg_codes = fn->getArg(0);
        auto* arg_n = b.CreateZExt(fn->getArg(1), i64);
        auto* arg_safe_n = b.CreateZExt(fn->getArg(2), i64);
        auto* arg_pmask = fn->getArg(3);
        auto* arg_mask = fn->getArg(4);
        llvm::Function* ctpop64 =
            IntrinsicDecl(mod.get(), llvm::Intrinsic::ctpop, {i64});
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
        llvm::Value* wlen = b.CreateSelect(b.CreateICmpULT(rem, b.getInt64(64)),
                                           rem, b.getInt64(64));
        if (and_mode) {
          b.CreateCondBr(b.CreateICmpEQ(old_word, b.getInt64(0)), word_next,
                         word_mode);
        } else {
          b.CreateBr(word_mode);
        }

        b.SetInsertPoint(word_mode);
        llvm::Value* word_end = b.CreateAdd(row_base, b.getInt64(64));
        llvm::Value* is_fast_word =
            b.CreateAnd(b.CreateICmpULE(word_end, arg_safe_n),
                        b.CreateICmpULE(word_end, arg_n));
        b.CreateCondBr(is_fast_word, fast_hdr, bit_hdr);

        b.SetInsertPoint(fast_hdr);
        llvm::Value* facc = nullptr;
        if (cw == 1) {
          llvm::Value* p0 = b.CreateTrunc(arg_pmask, b.getInt1Ty());
          llvm::Value* p1 =
              b.CreateTrunc(b.CreateLShr(arg_pmask, 1), b.getInt1Ty());
          facc = EmitSwarMask64W1(b, mod.get(), arg_codes, wi, p0, p1);
          b.CreateBr(word_store);
        } else if (cw == 2) {
          llvm::Value* p0 = b.CreateTrunc(arg_pmask, b.getInt1Ty());
          llvm::Value* p1 =
              b.CreateTrunc(b.CreateLShr(arg_pmask, 1), b.getInt1Ty());
          llvm::Value* p2 =
              b.CreateTrunc(b.CreateLShr(arg_pmask, 2), b.getInt1Ty());
          llvm::Value* p3 =
              b.CreateTrunc(b.CreateLShr(arg_pmask, 3), b.getInt1Ty());
          facc = EmitSwarMask64W2(b, mod.get(), arg_codes, wi, p0, p1, p2, p3);
          b.CreateBr(word_store);
        } else if (and_mode) {
          llvm::Function* cttz64 =
              IntrinsicDecl(mod.get(), llvm::Intrinsic::cttz, {i64});
          auto* cur_w = b.CreatePHI(i64, 2);
          auto* facc_phi = b.CreatePHI(i64, 2);
          facc = facc_phi;
          cur_w->addIncoming(old_word, word_mode);
          facc_phi->addIncoming(b.getInt64(0), word_mode);
          b.CreateCondBr(b.CreateICmpNE(cur_w, b.getInt64(0)), fast_body,
                         word_store);

          b.SetInsertPoint(fast_body);
          llvm::Value* tz = b.CreateCall(cttz64, {cur_w, b.getTrue()});
          llvm::Value* next_w =
              b.CreateAnd(cur_w, b.CreateSub(cur_w, b.getInt64(1)));
          llvm::Value* frow = b.CreateAdd(row_base, tz);
          llvm::Value* fcode =
              EmitFastUnpackMsb(b, mod.get(), arg_codes, frow, cw);
          llvm::Value* fbit = b.CreateShl(
              b.CreateAnd(b.CreateLShr(arg_pmask, fcode), b.getInt64(1)), tz);
          cur_w->addIncoming(next_w, fast_body);
          facc_phi->addIncoming(b.CreateOr(facc_phi, fbit), fast_body);
          b.CreateBr(fast_hdr);
        } else {
          auto* fbi = b.CreatePHI(i64, 2);
          auto* facc_phi = b.CreatePHI(i64, 2);
          facc = facc_phi;
          fbi->addIncoming(b.getInt64(0), word_mode);
          facc_phi->addIncoming(b.getInt64(0), word_mode);
          b.CreateCondBr(b.CreateICmpULT(fbi, b.getInt64(64)), fast_body,
                         word_store);

          b.SetInsertPoint(fast_body);
          llvm::Value* frow = b.CreateAdd(row_base, fbi);
          llvm::Value* fcode =
              EmitFastUnpackMsb(b, mod.get(), arg_codes, frow, cw);
          llvm::Value* fbit = b.CreateShl(
              b.CreateAnd(b.CreateLShr(arg_pmask, fcode), b.getInt64(1)), fbi);
          fbi->addIncoming(b.CreateAdd(fbi, b.getInt64(1)), fast_body);
          facc_phi->addIncoming(b.CreateOr(facc_phi, fbit), fast_body);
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
        llvm::Value* code_f =
            EmitFastUnpackMsb(b, mod.get(), arg_codes, row, cw);
        b.CreateBr(bit_merge);

        b.SetInsertPoint(bit_safe);
        llvm::Value* code_s = EmitSafeUnpackMsb(b, arg_codes, row, cw);
        llvm::BasicBlock* bit_safe_latch = b.GetInsertBlock();
        b.CreateBr(bit_merge);

        b.SetInsertPoint(bit_merge);
        auto* code = b.CreatePHI(i64, 2);
        code->addIncoming(code_f, bit_fast);
        code->addIncoming(code_s, bit_safe_latch);
        llvm::Value* bit = b.CreateShl(
            b.CreateAnd(b.CreateLShr(arg_pmask, code), b.getInt64(1)), bi);
        bi->addIncoming(b.CreateAdd(bi, b.getInt64(1)), bit_merge);
        acc_word->addIncoming(b.CreateOr(acc_word, bit), bit_merge);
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
        total_alive->addIncoming(b.CreateAdd(total_alive, add_alive),
                                 word_next);
        b.CreateBr(word_hdr);

        b.SetInsertPoint(exit_bb);
        b.CreateRet(b.CreateTrunc(total_alive, i32));

        return CompileKernelOwner(std::move(mod), std::move(ctx),
                                  "dict64_mask");
      },
      KernelOwnerBytes, &cache_hit);
  if (!cache_hit && owner && compile_ms != nullptr) {
    *compile_ms += owner->compile_ms;
  }
  if (owner && owner->fn_ptr != nullptr) {
    tl_cache.Insert(key, owner);
  }
  return KernelLease<Dict64MaskFn>(std::move(owner));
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

inline bool MonoAggFitsInt64(uint8_t mode, uint32_t n,
                             const CompressedColDesc& d0,
                             const CompressedColDesc& d1, int64_t coeff0,
                             int64_t coeff1) noexcept {
  if (n == 0) {
    return true;
  }
  if (!d0.has_max_abs) {
    return false;
  }
  constexpr auto kMaxI64 =
      static_cast<__int128_t>(std::numeric_limits<int64_t>::max());
  const auto c0 = static_cast<__int128_t>(AbsI64ToU64(coeff0));
  const auto m0 = static_cast<__int128_t>(d0.max_abs);
  if (c0 > kMaxI64 || m0 > kMaxI64) {
    return false;
  }
  __int128_t max_term = 0;
  if (mode == 0) {
    max_term = c0 * m0;
  } else {
    if (!d1.has_max_abs) {
      return false;
    }
    const auto m1 = static_cast<__int128_t>(d1.max_abs);
    if (m1 > kMaxI64) {
      return false;
    }
    if (mode == 1) {
      const __int128_t p01 = m0 * m1;
      if (p01 > kMaxI64) {
        return false;
      }
      max_term = c0 * p01;
    } else {
      const auto c1 = static_cast<__int128_t>(AbsI64ToU64(coeff1));
      if (c1 > kMaxI64) {
        return false;
      }
      const __int128_t c1m1 = c1 * m1;
      if (c1m1 > kMaxI64) {
        return false;
      }
      const __int128_t factor = c0 + c1m1;
      if (factor > kMaxI64) {
        return false;
      }
      max_term = m0 * factor;
    }
  }
  if (max_term > kMaxI64) {
    return false;
  }
  return (max_term * static_cast<__int128_t>(n)) <= kMaxI64;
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
    case ColReadKind::kBitWeave: {
      if (assume_safe) {
        llvm::Value* vf = EmitFastUnpackMsb(b, mod, payload_ptr, row, width);
        return b.CreateAdd(base_val, vf);
      }
      llvm::Function* fn = b.GetInsertBlock()->getParent();
      auto* fast_bb = llvm::BasicBlock::Create(b.getContext(), "bw.f", fn);
      auto* safe_bb = llvm::BasicBlock::Create(b.getContext(), "bw.s", fn);
      auto* merge_bb = llvm::BasicBlock::Create(b.getContext(), "bw.m", fn);
      b.CreateCondBr(b.CreateICmpULT(row, safe_n), fast_bb, safe_bb);
      b.SetInsertPoint(fast_bb);
      llvm::Value* vf = EmitFastUnpackMsb(b, mod, payload_ptr, row, width);
      b.CreateBr(merge_bb);
      b.SetInsertPoint(safe_bb);
      llvm::Value* vs = EmitSafeUnpackMsb(b, payload_ptr, row, width);
      llvm::BasicBlock* safe_latch = b.GetInsertBlock();
      b.CreateBr(merge_bb);
      b.SetInsertPoint(merge_bb);
      auto* off = b.CreatePHI(i64, 2);
      off->addIncoming(vf, fast_bb);
      off->addIncoming(vs, safe_latch);
      return b.CreateAdd(base_val, off);
    }
    case ColReadKind::kDict64: {
      if (assume_safe) {
        llvm::Value* cf = EmitFastUnpackMsb(b, mod, payload_ptr, row, width);
        return b.CreateLoad(i64, b.CreateInBoundsGEP(i64, dict_ptr, cf));
      }
      llvm::Function* fn = b.GetInsertBlock()->getParent();
      auto* fast_bb = llvm::BasicBlock::Create(b.getContext(), "d.f", fn);
      auto* safe_bb = llvm::BasicBlock::Create(b.getContext(), "d.s", fn);
      auto* merge_bb = llvm::BasicBlock::Create(b.getContext(), "d.m", fn);
      b.CreateCondBr(b.CreateICmpULT(row, safe_n), fast_bb, safe_bb);
      b.SetInsertPoint(fast_bb);
      llvm::Value* cf = EmitFastUnpackMsb(b, mod, payload_ptr, row, width);
      b.CreateBr(merge_bb);
      b.SetInsertPoint(safe_bb);
      llvm::Value* cs = EmitSafeUnpackMsb(b, payload_ptr, row, width);
      llvm::BasicBlock* safe_latch = b.GetInsertBlock();
      b.CreateBr(merge_bb);
      b.SetInsertPoint(merge_bb);
      auto* code = b.CreatePHI(i64, 2);
      code->addIncoming(cf, fast_bb);
      code->addIncoming(cs, safe_latch);
      return b.CreateLoad(i64, b.CreateInBoundsGEP(i64, dict_ptr, code));
    }
  }
  return b.getInt64(0);
}

// 1-column or 2-column sparse/dense compressed monomial aggregate kernel:
//   mode == 0: SUM(coeff0 * c0)
//   mode == 1: SUM(coeff0 * c0 * c1)               (e.g. TPC-H Q6)
//   mode == 2: SUM(coeff0 * c0 + coeff1 * c0 * c1) (e.g. TPC-H Q14)
using SparseMonoAggFn = void (*)(const uint64_t* mask_words, uint32_t n,
                                 const uint8_t* p0, int64_t b0, uint32_t sn0,
                                 const int64_t* d0, const uint8_t* p1,
                                 int64_t b1, uint32_t sn1, const int64_t* d1,
                                 int64_t coeff0, int64_t coeff1,
                                 int64_t* out_lo, int64_t* out_hi);

// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
auto& g_mono_agg_cache =
    *new jit_detail::SingleflightJitCache<uint64_t, KernelOwnerPtr>(
        256, 8ULL * 1024 * 1024);

KernelOwnerPtr GetCompressedMonoAggKernel(uint8_t mode, ColReadKind k0,
                                          uint8_t w0, ColReadKind k1,
                                          uint8_t w1, bool all_inside,
                                          bool use_i64, double* compile_ms) {
  const uint64_t key =
      (static_cast<uint64_t>(mode) << 40U) |
      (static_cast<uint64_t>(k0) << 32U) | (static_cast<uint64_t>(w0) << 24U) |
      (static_cast<uint64_t>(k1) << 16U) | (static_cast<uint64_t>(w1) << 8U) |
      (all_inside ? 2ULL : 0ULL) | (use_i64 ? 1ULL : 0ULL);
  bool cache_hit = false;
  auto owner = g_mono_agg_cache.GetOrCompile(
      key,
      [mode, k0, w0, k1, w1, all_inside, use_i64]() -> KernelOwnerPtr {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_mono_agg", *ctx);
        llvm::IRBuilder<> b(*ctx);
        llvm::Type* ptr_ty = llvm::PointerType::getUnqual(*ctx);
        llvm::Type* i32 = b.getInt32Ty();
        llvm::Type* i64 = b.getInt64Ty();
        llvm::Type* i128 = b.getInt128Ty();
        llvm::Type* acc_ty = use_i64 ? i64 : i128;
        llvm::Value* zero_acc = llvm::ConstantInt::get(acc_ty, 0);

        auto* fn_ty = llvm::FunctionType::get(
            b.getVoidTy(),
            {ptr_ty, i32, ptr_ty, i64, i32, ptr_ty, ptr_ty, i64, i32, ptr_ty,
             i64, i64, ptr_ty, ptr_ty},
            false);
        llvm::Function* fn = llvm::Function::Create(
            fn_ty, llvm::Function::ExternalLinkage, "mono_agg", mod.get());
        for (unsigned idx : {0U, 2U, 5U, 6U, 9U}) {
          fn->addParamAttr(idx, llvm::Attribute::NoAlias);
          fn->addParamAttr(idx, llvm::Attribute::ReadOnly);
        }
        fn->addParamAttr(12, llvm::Attribute::NoAlias);
        fn->addParamAttr(13, llvm::Attribute::NoAlias);

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* exit_bb = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        auto* arg_mask = fn->getArg(0);
        auto* arg_n = b.CreateZExt(fn->getArg(1), i64);
        auto* arg_p0 = fn->getArg(2);
        auto* arg_b0 = fn->getArg(3);
        auto* arg_sn0 = b.CreateZExt(fn->getArg(4), i64);
        auto* arg_d0 = fn->getArg(5);
        auto* arg_p1 = fn->getArg(6);
        auto* arg_b1 = fn->getArg(7);
        auto* arg_sn1 = b.CreateZExt(fn->getArg(8), i64);
        auto* arg_d1 = fn->getArg(9);
        llvm::Value* arg_c0 = use_i64
                                  ? static_cast<llvm::Value*>(fn->getArg(10))
                                  : b.CreateSExt(fn->getArg(10), i128);
        llvm::Value* arg_c1 = use_i64
                                  ? static_cast<llvm::Value*>(fn->getArg(11))
                                  : b.CreateSExt(fn->getArg(11), i128);
        auto* arg_out_lo = fn->getArg(12);
        auto* arg_out_hi = fn->getArg(13);

        const bool need_sn0 = ColNeedsSafeTail(k0, w0);
        const bool need_sn1 = (mode != 0) && ColNeedsSafeTail(k1, w1);
        const bool any_need_sn = need_sn0 || need_sn1;
        llvm::Value* safe_limit = arg_n;
        if (need_sn0) {
          safe_limit = b.CreateSelect(b.CreateICmpULT(arg_sn0, safe_limit),
                                      arg_sn0, safe_limit);
        }
        if (need_sn1) {
          safe_limit = b.CreateSelect(b.CreateICmpULT(arg_sn1, safe_limit),
                                      arg_sn1, safe_limit);
        }

        auto emit_accum = [&](llvm::Value* row, llvm::Value* acc,
                              bool assume_safe) -> llvm::Value* {
          llvm::Value* v0 =
              EmitReadCompressedValue(b, mod.get(), k0, w0, arg_p0, arg_b0,
                                      arg_sn0, arg_d0, row, assume_safe);
          llvm::Value* v0_acc = use_i64 ? v0 : b.CreateSExt(v0, i128);
          if (mode == 0) {
            return b.CreateAdd(acc, b.CreateMul(arg_c0, v0_acc));
          }
          llvm::Value* v1 =
              EmitReadCompressedValue(b, mod.get(), k1, w1, arg_p1, arg_b1,
                                      arg_sn1, arg_d1, row, assume_safe);
          llvm::Value* v1_acc = use_i64 ? v1 : b.CreateSExt(v1, i128);
          if (mode == 1) {
            return b.CreateAdd(
                acc, b.CreateMul(arg_c0, b.CreateMul(v0_acc, v1_acc)));
          }
          // mode == 2: coeff0 * v0 + coeff1 * v0 * v1 = v0 * (coeff0 + coeff1 *
          // v1)
          llvm::Value* factor =
              b.CreateAdd(arg_c0, b.CreateMul(arg_c1, v1_acc));
          return b.CreateAdd(acc, b.CreateMul(v0_acc, factor));
        };

        llvm::Value* final_acc = nullptr;
        if (all_inside) {
          auto emit_dense_range =
              [&](llvm::Value* start_row, llvm::Value* end_row,
                  llvm::Value* init_acc, bool assume_safe,
                  llvm::BasicBlock* done_bb, const char* tag) -> llvm::Value* {
            llvm::BasicBlock* pred_bb = b.GetInsertBlock();
            auto* hdr =
                llvm::BasicBlock::Create(*ctx, std::string(tag) + ".hdr", fn);
            auto* body =
                llvm::BasicBlock::Create(*ctx, std::string(tag) + ".body", fn);
            b.CreateBr(hdr);
            b.SetInsertPoint(hdr);
            auto* row = b.CreatePHI(i64, 2);
            auto* acc = b.CreatePHI(acc_ty, 2);
            row->addIncoming(start_row, pred_bb);
            acc->addIncoming(init_acc, pred_bb);
            b.CreateCondBr(b.CreateICmpULT(row, end_row), body, done_bb);
            b.SetInsertPoint(body);
            llvm::Value* next_acc = emit_accum(row, acc, assume_safe);
            llvm::BasicBlock* latch = b.GetInsertBlock();
            row->addIncoming(b.CreateAdd(row, b.getInt64(1)), latch);
            acc->addIncoming(next_acc, latch);
            b.CreateBr(hdr);
            return acc;
          };
          if (!any_need_sn) {
            final_acc = emit_dense_range(b.getInt64(0), arg_n, zero_acc, true,
                                         exit_bb, "fast");
          } else {
            auto* tail_entry = llvm::BasicBlock::Create(*ctx, "tail.entry", fn);
            llvm::Value* fast_acc = emit_dense_range(
                b.getInt64(0), safe_limit, zero_acc, true, tail_entry, "fast");
            b.SetInsertPoint(tail_entry);
            final_acc = emit_dense_range(safe_limit, arg_n, fast_acc, false,
                                         exit_bb, "tail");
          }
        } else {
          // Sparse cttz-driven loop: skips all 0-bits in mask_words without
          // touching compressed payload bytes for rejected rows!
          llvm::Function* cttz64 =
              IntrinsicDecl(mod.get(), llvm::Intrinsic::cttz, {i64});
          llvm::Value* nwords =
              b.CreateLShr(b.CreateAdd(arg_n, b.getInt64(63)), b.getInt64(6));
          llvm::Value* fast_words =
              any_need_sn ? b.CreateLShr(safe_limit, b.getInt64(6)) : nwords;
          auto emit_sparse_words = [&](llvm::Value* start_w, llvm::Value* end_w,
                                       llvm::Value* init_acc, bool assume_safe,
                                       llvm::BasicBlock* done_bb,
                                       const char* tag) -> llvm::Value* {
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
            auto* acc_w = b.CreatePHI(acc_ty, 2);
            wi->addIncoming(start_w, pred_bb);
            acc_w->addIncoming(init_acc, pred_bb);
            b.CreateCondBr(b.CreateICmpULT(wi, end_w), word_load, done_bb);

            b.SetInsertPoint(word_load);
            llvm::Value* wval =
                b.CreateLoad(i64, b.CreateInBoundsGEP(i64, arg_mask, wi));
            llvm::Value* row_base = b.CreateShl(wi, b.getInt64(6));
            b.CreateCondBr(b.CreateICmpEQ(wval, b.getInt64(0)), word_next,
                           bit_hdr);

            b.SetInsertPoint(bit_hdr);
            auto* cur_w = b.CreatePHI(i64, 2);
            auto* acc_b = b.CreatePHI(acc_ty, 2);
            cur_w->addIncoming(wval, word_load);
            acc_b->addIncoming(acc_w, word_load);
            b.CreateCondBr(b.CreateICmpNE(cur_w, b.getInt64(0)), bit_body,
                           word_next);

            b.SetInsertPoint(bit_body);
            llvm::Value* tz = b.CreateCall(cttz64, {cur_w, b.getTrue()});
            llvm::Value* next_w =
                b.CreateAnd(cur_w, b.CreateSub(cur_w, b.getInt64(1)));
            llvm::Value* row = b.CreateAdd(row_base, tz);
            llvm::Value* next_acc = emit_accum(row, acc_b, assume_safe);
            llvm::BasicBlock* latch = b.GetInsertBlock();
            cur_w->addIncoming(next_w, latch);
            acc_b->addIncoming(next_acc, latch);
            b.CreateBr(bit_hdr);

            b.SetInsertPoint(word_next);
            auto* acc_after = b.CreatePHI(acc_ty, 2);
            acc_after->addIncoming(acc_w, word_load);
            acc_after->addIncoming(acc_b, bit_hdr);
            wi->addIncoming(b.CreateAdd(wi, b.getInt64(1)), word_next);
            acc_w->addIncoming(acc_after, word_next);
            b.CreateBr(word_hdr);
            return acc_w;
          };
          if (!any_need_sn) {
            final_acc = emit_sparse_words(b.getInt64(0), nwords, zero_acc, true,
                                          exit_bb, "sfast");
          } else {
            auto* tail_entry =
                llvm::BasicBlock::Create(*ctx, "stail.entry", fn);
            llvm::Value* fast_acc = emit_sparse_words(
                b.getInt64(0), fast_words, zero_acc, true, tail_entry, "sfast");
            b.SetInsertPoint(tail_entry);
            final_acc = emit_sparse_words(fast_words, nwords, fast_acc, false,
                                          exit_bb, "stail");
          }
        }

        b.SetInsertPoint(exit_bb);
        llvm::Value* final_128 =
            use_i64 ? b.CreateSExt(final_acc, i128) : final_acc;
        llvm::Value* lo = b.CreateTrunc(final_128, i64);
        llvm::Value* hi = b.CreateTrunc(
            b.CreateLShr(final_128, llvm::ConstantInt::get(i128, 64)), i64);
        b.CreateStore(lo, arg_out_lo);
        b.CreateStore(hi, arg_out_hi);
        b.CreateRetVoid();

        return CompileKernelOwner(std::move(mod), std::move(ctx), "mono_agg");
      },
      KernelOwnerBytes, &cache_hit);
  if (!cache_hit && owner && compile_ms != nullptr) {
    *compile_ms += owner->compile_ms;
  }
  return owner;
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
  bool cache_hit = false;
  auto owner = g_q1_fused_cache.GetOrCompile(
      key,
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

        auto emit_code_unpack = [&](llvm::Value* ptr, llvm::Value* sn,
                                    uint8_t cw, llvm::Value* row,
                                    bool assume_safe) -> llvm::Value* {
          if (cw == 0) {
            return b.getInt64(0);
          }
          if (assume_safe) {
            return EmitFastUnpackMsb(b, mod.get(), ptr, row, cw);
          }
          auto* fbb = llvm::BasicBlock::Create(*ctx, "c.f", fn);
          auto* sbb = llvm::BasicBlock::Create(*ctx, "c.s", fn);
          auto* mbb = llvm::BasicBlock::Create(*ctx, "c.m", fn);
          b.CreateCondBr(b.CreateICmpULT(row, sn), fbb, sbb);
          b.SetInsertPoint(fbb);
          llvm::Value* vf = EmitFastUnpackMsb(b, mod.get(), ptr, row, cw);
          b.CreateBr(mbb);
          b.SetInsertPoint(sbb);
          llvm::Value* vs = EmitSafeUnpackMsb(b, ptr, row, cw);
          llvm::BasicBlock* slatch = b.GetInsertBlock();
          b.CreateBr(mbb);
          b.SetInsertPoint(mbb);
          auto* phi = b.CreatePHI(i64, 2);
          phi->addIncoming(vf, fbb);
          phi->addIncoming(vs, slatch);
          return phi;
        };

        auto emit_row = [&](llvm::Value* row, bool assume_safe) {
          llvm::Value* rf_c =
              emit_code_unpack(arg_rf, arg_rf_sn, rf_cw, row, assume_safe);
          llvm::Value* ls_c =
              emit_code_unpack(arg_ls, arg_ls_sn, ls_cw, row, assume_safe);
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

          if (use_i64) {
            llvm::Value* c100 = b.getInt64(100);
            llvm::Value* disc_price = b.CreateMul(ext, b.CreateSub(c100, disc));
            llvm::Value* charge =
                b.CreateMul(disc_price, b.CreateAdd(c100, tax));
            auto add_i64_field = [&](uint64_t byte_off, llvm::Value* delta) {
              llvm::Value* fp =
                  b.CreateInBoundsGEP(i8, slot_ptr, b.getInt64(byte_off));
              llvm::LoadInst* cur = b.CreateLoad(i64, fp);
              cur->setAlignment(llvm::Align(8));
              llvm::StoreInst* st = b.CreateStore(b.CreateAdd(cur, delta), fp);
              st->setAlignment(llvm::Align(8));
            };
            add_i64_field(0, qty);
            add_i64_field(8, ext);
            add_i64_field(16, disc_price);
            add_i64_field(24, charge);
            add_i64_field(32, disc);
            add_i64_field(40, b.getInt64(1));
          } else {
            llvm::Value* qty128 = b.CreateSExt(qty, i128);
            llvm::Value* ext128 = b.CreateSExt(ext, i128);
            llvm::Value* disc128 = b.CreateSExt(disc, i128);
            llvm::Value* tax128 = b.CreateSExt(tax, i128);
            llvm::Value* c100 = llvm::ConstantInt::get(i128, 100);
            llvm::Value* disc_price =
                b.CreateMul(ext128, b.CreateSub(c100, disc128));
            llvm::Value* charge =
                b.CreateMul(disc_price, b.CreateAdd(c100, tax128));

            auto add_i128_field = [&](uint64_t byte_off, llvm::Value* delta) {
              llvm::Value* fp =
                  b.CreateInBoundsGEP(i8, slot_ptr, b.getInt64(byte_off));
              llvm::LoadInst* cur = b.CreateLoad(i128, fp);
              cur->setAlignment(llvm::Align(8));
              llvm::StoreInst* st = b.CreateStore(b.CreateAdd(cur, delta), fp);
              st->setAlignment(llvm::Align(8));
            };
            add_i128_field(0, qty128);
            add_i128_field(16, ext128);
            add_i128_field(32, disc_price);
            add_i128_field(48, charge);
            add_i128_field(64, disc128);

            llvm::Value* cnt_p =
                b.CreateInBoundsGEP(i8, slot_ptr, b.getInt64(80));
            llvm::Value* cur_cnt = b.CreateLoad(i64, cnt_p);
            b.CreateStore(b.CreateAdd(cur_cnt, b.getInt64(1)), cnt_p);
          }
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
      },
      KernelOwnerBytes, &cache_hit);
  if (!cache_hit && owner && compile_ms != nullptr) {
    *compile_ms += owner->compile_ms;
  }
  return owner;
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

// ============================================================================
// Tier A Direct Compressed-Domain LLVM IR Kernels:
//   - kPlain   (SIMD bswap64 filter+sum & mask)
//   - kForBp   (byte-width-specialized mask kernel)
//   - kRle     (O(runs) run-length filter+sum & mask)
//   - kBitmap  (64-row-per-word MSB->LSB bitmap filter+sum & mask)
//   - kRleDict / kOpRle (O(runs) dictionary-RLE filter+sum & mask)
// ============================================================================

using PlainFilterSumFn = uint64_t (*)(const uint8_t* data, uint32_t n,
                                      int64_t lo, int64_t hi, int64_t* sum_lo,
                                      int64_t* sum_hi);
using PlainMaskFn = uint32_t (*)(const uint8_t* data, uint32_t n, int64_t lo,
                                 int64_t hi, uint64_t* mask_words);
using ForBpMaskFn = uint32_t (*)(const uint8_t* payload, uint32_t n,
                                 uint64_t u_lo, uint64_t u_span,
                                 uint64_t* mask_words);
using RleFilterSumFn = uint64_t (*)(const uint8_t* runs_data, uint32_t runs,
                                    uint32_t n, int64_t lo, int64_t hi,
                                    int64_t* sum_lo, int64_t* sum_hi);
using RleMaskFn = uint32_t (*)(const uint8_t* runs_data, uint32_t runs,
                               uint32_t n, int64_t lo, int64_t hi,
                               uint64_t* mask_words);
using BitmapMaskFn = uint32_t (*)(const uint8_t* bmp, uint32_t n,
                                  uint64_t* mask_words);
using RleDictFilterSumFn = uint64_t (*)(const uint8_t* runs_data, uint32_t runs,
                                        uint32_t n, uint32_t d,
                                        const uint8_t* pass_tbl,
                                        const int64_t* dict_vals,
                                        int64_t* sum_lo, int64_t* sum_hi);

// ============================================================================
// Tier B Universal L1-Stack Compressed-State LLVM IR Kernels (ALL 68 schemes)
// ============================================================================
using SubRegionDecodeNumericFn = bool (*)(const char* region, size_t region_len,
                                          PaxChunk::Scheme scheme,
                                          uint32_t param, uint32_t n,
                                          int64_t* dst);
using SubRegionMatchVarcharFn =
    bool (*)(const char* region, size_t region_len, PaxChunk::Scheme scheme,
             uint32_t param, uint32_t n, const std::string* needles,
             size_t num_needles, bool and_mode, uint64_t* mask_words,
             uint32_t* alive_out, uint64_t* decompressed_bytes_out);

using UniversalIntFilterSumFn = uint64_t (*)(SubRegionDecodeNumericFn decode_fn,
                                             const char* region,
                                             size_t region_len, uint32_t scheme,
                                             uint32_t param, uint32_t n,
                                             int64_t lo, int64_t hi,
                                             int64_t* sum_lo, int64_t* sum_hi);
using UniversalIntMaskFn = uint32_t (*)(SubRegionDecodeNumericFn decode_fn,
                                        const char* region, size_t region_len,
                                        uint32_t scheme, uint32_t param,
                                        uint32_t n, int64_t lo, int64_t hi,
                                        uint64_t* mask_words);
using UniversalDoubleFilterSumFn =
    uint64_t (*)(SubRegionDecodeNumericFn decode_fn, const char* region,
                 size_t region_len, uint32_t scheme, uint32_t param, uint32_t n,
                 double lo, double hi, double* sum_out);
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
  kPlainFilterSum = 1,
  kPlainMask = 2,
  kForBpMask = 3,
  kBitWeaveLutLookup = 4,
  kBitWeaveRangeCollect = 5,
  kBitWeaveAlpMantissaAgg = 6,
  kBitWeaveDenseBitset = 7,
  kForBpDenseBitset = 8,
  kRleFilterSum = 9,
  kBitmapMask = 10,
  kRleDictFilterSum = 11,
  kUniversalIntFilterSum = 12,
  kUniversalIntMask = 13,
  kUniversalDoubleFilterSum = 14,
  kUniversalDoubleMask = 15,
  kUniversalVarcharInMask = 16,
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
  if (auto hit = tl_cache.Lookup(key)) {
    return KernelLease<Fn>(std::move(hit));
  }
  bool cache_hit = false;
  auto owner = g_universal_kernel_cache.GetOrCompile(
      key,
      [&]() -> KernelOwnerPtr {
        const auto t0 = Clock::now();
        auto built = build_fn();
        if (built && built->compile_ms == 0.0) {
          built->compile_ms =
              std::chrono::duration<double, std::milli>(Clock::now() - t0)
                  .count();
        }
        return built;
      },
      KernelOwnerBytes, &cache_hit);
  if (!cache_hit && owner && compile_ms != nullptr) {
    *compile_ms += owner->compile_ms;
  }
  if (owner && owner->fn_ptr != nullptr) {
    tl_cache.Insert(key, owner);
  }
  return KernelLease<Fn>(std::move(owner));
}

KernelLease<PlainFilterSumFn> GetPlainFilterSumKernel(double* compile_ms) {
  const uint64_t key =
      MakeUniversalKernelKey(UniversalKernelKind::kPlainFilterSum, 0U);
  return LookupUniversalKernelLease<PlainFilterSumFn>(key, compile_ms, []() {
    auto ctx = std::make_unique<llvm::LLVMContext>();
    auto mod = CreateJitModule("pax_plain_fs", *ctx);
    llvm::IRBuilder<> b(*ctx);
    auto* i32 = llvm::Type::getInt32Ty(*ctx);
    auto* i64 = llvm::Type::getInt64Ty(*ctx);
    auto* i128 = llvm::Type::getInt128Ty(*ctx);
    auto* ptr = llvm::PointerType::get(*ctx, 0);
    auto* fn = llvm::Function::Create(
        llvm::FunctionType::get(i64, {ptr, i32, i64, i64, ptr, ptr}, false),
        llvm::Function::ExternalLinkage, "pax_plain_fs", mod.get());
    auto* data_p = fn->getArg(0);
    auto* n_arg = fn->getArg(1);
    auto* lo_arg = fn->getArg(2);
    auto* hi_arg = fn->getArg(3);
    auto* sum_lo_p = fn->getArg(4);
    auto* sum_hi_p = fn->getArg(5);

    auto* v4i64 = llvm::FixedVectorType::get(i64, 4);
    auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
    auto* vloop_hdr = llvm::BasicBlock::Create(*ctx, "vloop.hdr", fn);
    auto* vloop_body = llvm::BasicBlock::Create(*ctx, "vloop.body", fn);
    auto* vloop_done = llvm::BasicBlock::Create(*ctx, "vloop.done", fn);
    auto* sloop_hdr = llvm::BasicBlock::Create(*ctx, "sloop.hdr", fn);
    auto* sloop_body = llvm::BasicBlock::Create(*ctx, "sloop.body", fn);
    auto* exit = llvm::BasicBlock::Create(*ctx, "exit", fn);

    b.SetInsertPoint(entry);
    auto* vec_n = b.CreateAnd(n_arg, b.getInt32(~uint32_t{3}));
    auto* lo_v = b.CreateVectorSplat(4, lo_arg);
    auto* hi_v = b.CreateVectorSplat(4, hi_arg);
    auto* zero_v4 = llvm::ConstantInt::get(v4i64, 0);
    auto* zero_i128 = llvm::ConstantInt::get(i128, 0);
    auto* bswap_v4 = IntrinsicDecl(mod.get(), llvm::Intrinsic::bswap, {v4i64});
    auto* bswap_s = IntrinsicDecl(mod.get(), llvm::Intrinsic::bswap, {i64});
    b.CreateBr(vloop_hdr);

    b.SetInsertPoint(vloop_hdr);
    auto* vi = b.CreatePHI(i32, 2);
    auto* vcnt = b.CreatePHI(v4i64, 2);
    auto* vsum = b.CreatePHI(i128, 2);
    vi->addIncoming(b.getInt32(0), entry);
    vcnt->addIncoming(zero_v4, entry);
    vsum->addIncoming(zero_i128, entry);
    b.CreateCondBr(b.CreateICmpULT(vi, vec_n), vloop_body, vloop_done);

    b.SetInsertPoint(vloop_body);
    auto* v_elem_p = b.CreateGEP(i64, data_p, b.CreateZExt(vi, i64));
    auto* raw_v = b.CreateAlignedLoad(v4i64, v_elem_p, llvm::Align(1));
    auto* val_v = b.CreateCall(bswap_v4, {raw_v});
    auto* ok_v =
        b.CreateAnd(b.CreateICmpSGE(val_v, lo_v), b.CreateICmpSLE(val_v, hi_v));
    auto* next_vcnt = b.CreateAdd(vcnt, b.CreateZExt(ok_v, v4i64));
    auto* masked_v = b.CreateSelect(ok_v, val_v, zero_v4);
    auto* s0 =
        b.CreateSExt(b.CreateExtractElement(masked_v, b.getInt64(0)), i128);
    auto* s1 =
        b.CreateSExt(b.CreateExtractElement(masked_v, b.getInt64(1)), i128);
    auto* s2 =
        b.CreateSExt(b.CreateExtractElement(masked_v, b.getInt64(2)), i128);
    auto* s3 =
        b.CreateSExt(b.CreateExtractElement(masked_v, b.getInt64(3)), i128);
    auto* next_vsum = b.CreateAdd(
        vsum, b.CreateAdd(b.CreateAdd(s0, s1), b.CreateAdd(s2, s3)));
    auto* next_vi = b.CreateAdd(vi, b.getInt32(4));
    vi->addIncoming(next_vi, vloop_body);
    vcnt->addIncoming(next_vcnt, vloop_body);
    vsum->addIncoming(next_vsum, vloop_body);
    b.CreateBr(vloop_hdr);

    b.SetInsertPoint(vloop_done);
    auto* init_cnt = EmitHorizontalSumV4I64(b, vcnt);
    b.CreateBr(sloop_hdr);

    b.SetInsertPoint(sloop_hdr);
    auto* i_phi = b.CreatePHI(i32, 2);
    auto* cnt_phi = b.CreatePHI(i64, 2);
    auto* sum_phi = b.CreatePHI(i128, 2);
    i_phi->addIncoming(vi, vloop_done);
    cnt_phi->addIncoming(init_cnt, vloop_done);
    sum_phi->addIncoming(vsum, vloop_done);
    b.CreateCondBr(b.CreateICmpULT(i_phi, n_arg), sloop_body, exit);

    b.SetInsertPoint(sloop_body);
    auto* i64_idx = b.CreateZExt(i_phi, i64);
    auto* elem_p = b.CreateGEP(i64, data_p, i64_idx);
    auto* raw_be = b.CreateAlignedLoad(i64, elem_p, llvm::Align(1));
    auto* val = b.CreateCall(bswap_s, {raw_be});
    auto* ge_lo = b.CreateICmpSGE(val, lo_arg);
    auto* le_hi = b.CreateICmpSLE(val, hi_arg);
    auto* ok = b.CreateAnd(ge_lo, le_hi);
    auto* next_cnt = b.CreateAdd(cnt_phi, b.CreateZExt(ok, i64));
    auto* val128 = b.CreateSExt(val, i128);
    auto* next_sum =
        b.CreateAdd(sum_phi, b.CreateSelect(ok, val128, zero_i128));
    auto* next_i = b.CreateAdd(i_phi, b.getInt32(1));
    i_phi->addIncoming(next_i, sloop_body);
    cnt_phi->addIncoming(next_cnt, sloop_body);
    sum_phi->addIncoming(next_sum, sloop_body);
    b.CreateBr(sloop_hdr);

    b.SetInsertPoint(exit);
    b.CreateStore(b.CreateTrunc(sum_phi, i64), sum_lo_p);
    b.CreateStore(
        b.CreateTrunc(b.CreateLShr(sum_phi, llvm::ConstantInt::get(i128, 64)),
                      i64),
        sum_hi_p);
    b.CreateRet(cnt_phi);

    return CompileKernelOwner(std::move(mod), std::move(ctx), "pax_plain_fs");
  });
}

KernelLease<PlainMaskFn> GetPlainMaskKernel(bool and_mode, double* compile_ms) {
  const uint64_t key = MakeUniversalKernelKey(UniversalKernelKind::kPlainMask,
                                              and_mode ? 1U : 0U);
  return LookupUniversalKernelLease<PlainMaskFn>(key, compile_ms, [and_mode]() {
    auto ctx = std::make_unique<llvm::LLVMContext>();
    auto mod = CreateJitModule("pax_plain_mask", *ctx);
    llvm::IRBuilder<> b(*ctx);
    auto* i32 = llvm::Type::getInt32Ty(*ctx);
    auto* i64 = llvm::Type::getInt64Ty(*ctx);
    auto* ptr = llvm::PointerType::get(*ctx, 0);
    auto* fn = llvm::Function::Create(
        llvm::FunctionType::get(i32, {ptr, i32, i64, i64, ptr}, false),
        llvm::Function::ExternalLinkage, "pax_plain_mask", mod.get());
    auto* data_p = fn->getArg(0);
    auto* n_arg = fn->getArg(1);
    auto* lo_arg = fn->getArg(2);
    auto* hi_arg = fn->getArg(3);
    auto* mask_p = fn->getArg(4);

    auto* v4i64 = llvm::FixedVectorType::get(i64, 4);
    auto* i4 = llvm::Type::getIntNTy(*ctx, 4);
    auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
    auto* wloop = llvm::BasicBlock::Create(*ctx, "wloop", fn);
    auto* vbloop_hdr = llvm::BasicBlock::Create(*ctx, "vbloop.hdr", fn);
    auto* vbloop_body = llvm::BasicBlock::Create(*ctx, "vbloop.body", fn);
    auto* bloop_hdr = llvm::BasicBlock::Create(*ctx, "bloop.hdr", fn);
    auto* bloop_body = llvm::BasicBlock::Create(*ctx, "bloop.body", fn);
    auto* wstore = llvm::BasicBlock::Create(*ctx, "wstore", fn);
    auto* exit = llvm::BasicBlock::Create(*ctx, "exit", fn);

    b.SetInsertPoint(entry);
    auto* nwords = b.CreateLShr(b.CreateAdd(n_arg, b.getInt32(63)), 6);
    auto* lo_v = b.CreateVectorSplat(4, lo_arg);
    auto* hi_v = b.CreateVectorSplat(4, hi_arg);
    auto* bswap_v4 = IntrinsicDecl(mod.get(), llvm::Intrinsic::bswap, {v4i64});
    auto* bswap_s = IntrinsicDecl(mod.get(), llvm::Intrinsic::bswap, {i64});
    b.CreateCondBr(b.CreateICmpNE(nwords, b.getInt32(0)), wloop, exit);

    b.SetInsertPoint(wloop);
    auto* wi = b.CreatePHI(i32, 2);
    auto* alive = b.CreatePHI(i32, 2);
    wi->addIncoming(b.getInt32(0), entry);
    alive->addIncoming(b.getInt32(0), entry);
    auto* base_r = b.CreateShl(wi, 6);
    auto* rem = b.CreateSub(n_arg, base_r);
    auto* wlen = b.CreateSelect(b.CreateICmpUGT(rem, b.getInt32(64)),
                                b.getInt32(64), rem);
    auto* vec_wlen = b.CreateAnd(wlen, b.getInt32(~uint32_t{3}));
    b.CreateBr(vbloop_hdr);

    b.SetInsertPoint(vbloop_hdr);
    auto* vbi = b.CreatePHI(i32, 2);
    auto* vword = b.CreatePHI(i64, 2);
    vbi->addIncoming(b.getInt32(0), wloop);
    vword->addIncoming(b.getInt64(0), wloop);
    b.CreateCondBr(b.CreateICmpULT(vbi, vec_wlen), vbloop_body, bloop_hdr);

    b.SetInsertPoint(vbloop_body);
    auto* vr_idx = b.CreateZExt(b.CreateAdd(base_r, vbi), i64);
    auto* raw_v = b.CreateAlignedLoad(v4i64, b.CreateGEP(i64, data_p, vr_idx),
                                      llvm::Align(1));
    auto* val_v = b.CreateCall(bswap_v4, {raw_v});
    auto* ok_v =
        b.CreateAnd(b.CreateICmpSGE(val_v, lo_v), b.CreateICmpSLE(val_v, hi_v));
    auto* bits4 = b.CreateZExt(b.CreateBitCast(ok_v, i4), i64);
    auto* next_vword =
        b.CreateOr(vword, b.CreateShl(bits4, b.CreateZExt(vbi, i64)));
    auto* next_vbi = b.CreateAdd(vbi, b.getInt32(4));
    vbi->addIncoming(next_vbi, vbloop_body);
    vword->addIncoming(next_vword, vbloop_body);
    b.CreateBr(vbloop_hdr);

    b.SetInsertPoint(bloop_hdr);
    auto* bi = b.CreatePHI(i32, 2);
    auto* word = b.CreatePHI(i64, 2);
    bi->addIncoming(vbi, vbloop_hdr);
    word->addIncoming(vword, vbloop_hdr);
    b.CreateCondBr(b.CreateICmpULT(bi, wlen), bloop_body, wstore);

    b.SetInsertPoint(bloop_body);
    auto* r_idx = b.CreateZExt(b.CreateAdd(base_r, bi), i64);
    auto* raw_be = b.CreateAlignedLoad(i64, b.CreateGEP(i64, data_p, r_idx),
                                       llvm::Align(1));
    auto* val = b.CreateCall(bswap_s, {raw_be});
    auto* ok =
        b.CreateAnd(b.CreateICmpSGE(val, lo_arg), b.CreateICmpSLE(val, hi_arg));
    auto* bit = b.CreateShl(b.CreateZExt(ok, i64), b.CreateZExt(bi, i64));
    auto* next_word = b.CreateOr(word, bit);
    auto* next_bi = b.CreateAdd(bi, b.getInt32(1));
    bi->addIncoming(next_bi, bloop_body);
    word->addIncoming(next_word, bloop_body);
    b.CreateBr(bloop_hdr);

    b.SetInsertPoint(wstore);
    auto* mp = b.CreateGEP(i64, mask_p, b.CreateZExt(wi, i64));
    llvm::Value* out_w = word;
    if (and_mode) {
      out_w = b.CreateAnd(b.CreateLoad(i64, mp), word);
    }
    b.CreateStore(out_w, mp);
    auto* ctpop = IntrinsicDecl(mod.get(), llvm::Intrinsic::ctpop, {i64});
    auto* pop = b.CreateTrunc(b.CreateCall(ctpop, {out_w}), i32);
    auto* next_alive = b.CreateAdd(alive, pop);
    auto* next_wi = b.CreateAdd(wi, b.getInt32(1));
    wi->addIncoming(next_wi, wstore);
    alive->addIncoming(next_alive, wstore);
    b.CreateCondBr(b.CreateICmpULT(next_wi, nwords), wloop, exit);

    b.SetInsertPoint(exit);
    auto* res = b.CreatePHI(i32, 2);
    res->addIncoming(b.getInt32(0), entry);
    res->addIncoming(next_alive, wstore);
    b.CreateRet(res);

    return CompileKernelOwner(std::move(mod), std::move(ctx), "pax_plain_mask");
  });
}

KernelLease<ForBpMaskFn> GetForBpMaskKernel(uint32_t bpv, bool and_mode,
                                            double* compile_ms) {
  const uint64_t key = MakeUniversalKernelKey(
      UniversalKernelKind::kForBpMask, (bpv << 1) | (and_mode ? 1U : 0U));
  return LookupUniversalKernelLease<ForBpMaskFn>(
      key, compile_ms, [bpv, and_mode]() {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_forbp_mask", *ctx);
        llvm::IRBuilder<> b(*ctx);
        auto* i32 = llvm::Type::getInt32Ty(*ctx);
        auto* i64 = llvm::Type::getInt64Ty(*ctx);
        auto* ptr = llvm::PointerType::get(*ctx, 0);
        auto* fn = llvm::Function::Create(
            llvm::FunctionType::get(i32, {ptr, i32, i64, i64, ptr}, false),
            llvm::Function::ExternalLinkage, "pax_forbp_mask", mod.get());
        auto* pay_p = fn->getArg(0);
        auto* n_arg = fn->getArg(1);
        auto* ulo_arg = fn->getArg(2);
        auto* uspan_arg = fn->getArg(3);
        auto* mask_p = fn->getArg(4);

        const bool use_vec4 = (bpv == 1 || bpv == 2 || bpv == 4 || bpv == 8);
        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* wloop = llvm::BasicBlock::Create(*ctx, "wloop", fn);
        auto* bloop_hdr = llvm::BasicBlock::Create(*ctx, "bloop.hdr", fn);
        auto* bloop_body = llvm::BasicBlock::Create(*ctx, "bloop.body", fn);
        auto* wstore = llvm::BasicBlock::Create(*ctx, "wstore", fn);
        auto* exit = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        auto* nwords = b.CreateLShr(b.CreateAdd(n_arg, b.getInt32(63)), 6);
        llvm::Value* ulo_v = nullptr;
        llvm::Value* uspan_v = nullptr;
        if (use_vec4) {
          ulo_v = b.CreateVectorSplat(4, ulo_arg);
          uspan_v = b.CreateVectorSplat(4, uspan_arg);
        }
        b.CreateCondBr(b.CreateICmpNE(nwords, b.getInt32(0)), wloop, exit);

        b.SetInsertPoint(wloop);
        auto* wi = b.CreatePHI(i32, 2);
        auto* alive = b.CreatePHI(i32, 2);
        wi->addIncoming(b.getInt32(0), entry);
        alive->addIncoming(b.getInt32(0), entry);
        auto* base_r = b.CreateShl(wi, 6);
        auto* rem = b.CreateSub(n_arg, base_r);
        auto* wlen = b.CreateSelect(b.CreateICmpUGT(rem, b.getInt32(64)),
                                    b.getInt32(64), rem);

        llvm::BasicBlock* scalar_pred = wloop;
        llvm::Value* init_bi = b.getInt32(0);
        llvm::Value* init_word = b.getInt64(0);
        if (use_vec4) {
          auto* i4 = llvm::Type::getIntNTy(*ctx, 4);
          auto* vbloop_hdr =
              llvm::BasicBlock::Create(*ctx, "vbloop.hdr", fn, bloop_hdr);
          auto* vbloop_body =
              llvm::BasicBlock::Create(*ctx, "vbloop.body", fn, bloop_hdr);
          auto* vec_wlen = b.CreateAnd(wlen, b.getInt32(~uint32_t{3}));
          b.CreateBr(vbloop_hdr);

          b.SetInsertPoint(vbloop_hdr);
          auto* vbi = b.CreatePHI(i32, 2);
          auto* vword = b.CreatePHI(i64, 2);
          vbi->addIncoming(b.getInt32(0), wloop);
          vword->addIncoming(b.getInt64(0), wloop);
          b.CreateCondBr(b.CreateICmpULT(vbi, vec_wlen), vbloop_body,
                         bloop_hdr);

          b.SetInsertPoint(vbloop_body);
          auto* vr_idx = b.CreateZExt(b.CreateAdd(base_r, vbi), i64);
          llvm::Value* off_v = EmitLoadForBpOffsetVec4(b, pay_p, vr_idx, bpv);
          auto* ok_v = b.CreateICmpULE(b.CreateSub(off_v, ulo_v), uspan_v);
          auto* bits4 = b.CreateZExt(b.CreateBitCast(ok_v, i4), i64);
          auto* next_vword =
              b.CreateOr(vword, b.CreateShl(bits4, b.CreateZExt(vbi, i64)));
          auto* next_vbi = b.CreateAdd(vbi, b.getInt32(4));
          vbi->addIncoming(next_vbi, vbloop_body);
          vword->addIncoming(next_vword, vbloop_body);
          b.CreateBr(vbloop_hdr);

          scalar_pred = vbloop_hdr;
          init_bi = vbi;
          init_word = vword;
        } else {
          b.CreateBr(bloop_hdr);
        }

        b.SetInsertPoint(bloop_hdr);
        auto* bi = b.CreatePHI(i32, 2);
        auto* word = b.CreatePHI(i64, 2);
        bi->addIncoming(init_bi, scalar_pred);
        word->addIncoming(init_word, scalar_pred);
        b.CreateCondBr(b.CreateICmpULT(bi, wlen), bloop_body, wstore);

        b.SetInsertPoint(bloop_body);
        auto* r_idx = b.CreateZExt(b.CreateAdd(base_r, bi), i64);
        llvm::Value* off = EmitLoadForBpOffset(b, pay_p, r_idx, bpv, false);
        auto* ok = b.CreateICmpULE(b.CreateSub(off, ulo_arg), uspan_arg);
        auto* bit = b.CreateShl(b.CreateZExt(ok, i64), b.CreateZExt(bi, i64));
        auto* next_word = b.CreateOr(word, bit);
        auto* next_bi = b.CreateAdd(bi, b.getInt32(1));
        bi->addIncoming(next_bi, bloop_body);
        word->addIncoming(next_word, bloop_body);
        b.CreateBr(bloop_hdr);

        b.SetInsertPoint(wstore);
        auto* mp = b.CreateGEP(i64, mask_p, b.CreateZExt(wi, i64));
        llvm::Value* out_w = word;
        if (and_mode) {
          out_w = b.CreateAnd(b.CreateLoad(i64, mp), word);
        }
        b.CreateStore(out_w, mp);
        auto* ctpop = IntrinsicDecl(mod.get(), llvm::Intrinsic::ctpop, {i64});
        auto* pop = b.CreateTrunc(b.CreateCall(ctpop, {out_w}), i32);
        auto* next_alive = b.CreateAdd(alive, pop);
        auto* next_wi = b.CreateAdd(wi, b.getInt32(1));
        wi->addIncoming(next_wi, wstore);
        alive->addIncoming(next_alive, wstore);
        b.CreateCondBr(b.CreateICmpULT(next_wi, nwords), wloop, exit);

        b.SetInsertPoint(exit);
        auto* res = b.CreatePHI(i32, 2);
        res->addIncoming(b.getInt32(0), entry);
        res->addIncoming(next_alive, wstore);
        b.CreateRet(res);

        return CompileKernelOwner(std::move(mod), std::move(ctx),
                                  "pax_forbp_mask");
      });
}

using BitWeaveDenseBitsetFn = uint32_t (*)(
    const uint8_t* payload, uint32_t n, uint32_t safe_n, uint64_t base_minus_lo,
    uint64_t span, const uint64_t* rf_bits, uint64_t* mask_words);

using ForBpDenseBitsetFn = uint32_t (*)(const uint8_t* payload, uint32_t n,
                                        uint64_t base_minus_lo, uint64_t span,
                                        const uint64_t* rf_bits,
                                        uint64_t* mask_words);

using PlainDenseBitsetFn = uint32_t (*)(const uint8_t* payload, uint32_t n,
                                        uint64_t lo_u, uint64_t span,
                                        const uint64_t* rf_bits,
                                        uint64_t* mask_words);

using BitWeaveLutLookupFn = uint32_t (*)(const uint8_t* payload, uint32_t n,
                                         uint32_t safe_n,
                                         uint64_t base_minus_min, uint64_t span,
                                         const uint32_t* lut, uint32_t* out_g);

KernelLease<BitWeaveLutLookupFn> GetBitWeaveLutLookupKernel(
    uint32_t w, double* compile_ms) {
  const uint64_t key =
      MakeUniversalKernelKey(UniversalKernelKind::kBitWeaveLutLookup, w);
  return LookupUniversalKernelLease<BitWeaveLutLookupFn>(
      key, compile_ms, [w]() {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_bw_lut", *ctx);
        llvm::IRBuilder<> b(*ctx);
        auto* ptr_ty = llvm::PointerType::getUnqual(*ctx);
        auto* i32 = b.getInt32Ty();
        auto* i64 = b.getInt64Ty();
        auto* fn_ty = llvm::FunctionType::get(
            i32, {ptr_ty, i32, i32, i64, i64, ptr_ty, ptr_ty}, false);
        auto* fn = llvm::Function::Create(
            fn_ty, llvm::Function::ExternalLinkage, "bw_lut", mod.get());
        fn->addParamAttr(0, llvm::Attribute::NoAlias);
        fn->addParamAttr(0, llvm::Attribute::ReadOnly);
        fn->addParamAttr(5, llvm::Attribute::NoAlias);
        fn->addParamAttr(5, llvm::Attribute::ReadOnly);
        fn->addParamAttr(6, llvm::Attribute::NoAlias);

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* fast_hdr = llvm::BasicBlock::Create(*ctx, "fast.hdr", fn);
        auto* fast_body = llvm::BasicBlock::Create(*ctx, "fast.body", fn);
        auto* tail_hdr = llvm::BasicBlock::Create(*ctx, "tail.hdr", fn);
        auto* tail_body = llvm::BasicBlock::Create(*ctx, "tail.body", fn);
        auto* exit_bb = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        auto* arg_pay = fn->getArg(0);
        auto* arg_n = b.CreateZExt(fn->getArg(1), i64);
        auto* arg_safe_n = b.CreateZExt(fn->getArg(2), i64);
        auto* arg_bm = fn->getArg(3);
        auto* arg_span = fn->getArg(4);
        auto* arg_lut = fn->getArg(5);
        auto* arg_out = fn->getArg(6);
        auto* fast_lim = b.CreateSelect(b.CreateICmpULT(arg_safe_n, arg_n),
                                        arg_safe_n, arg_n);
        b.CreateBr(fast_hdr);

        auto emit_lut_step = [&](llvm::Value* row, llvm::Value* u,
                                 llvm::Value* alive_in) -> llvm::Value* {
          auto* off = b.CreateAdd(u, arg_bm);
          auto* in_rng = b.CreateICmpULT(off, arg_span);
          auto* safe_off = b.CreateSelect(in_rng, off, b.getInt64(0));
          auto* g_raw =
              b.CreateLoad(i32, b.CreateInBoundsGEP(i32, arg_lut, safe_off));
          auto* g = b.CreateSelect(in_rng, g_raw, b.getInt32(0xFFFFFFFFU));
          b.CreateStore(g, b.CreateInBoundsGEP(i32, arg_out, row));
          auto* hit = b.CreateICmpNE(g, b.getInt32(0xFFFFFFFFU));
          return b.CreateAdd(alive_in, b.CreateZExt(hit, i32));
        };

        b.SetInsertPoint(fast_hdr);
        auto* fi = b.CreatePHI(i64, 2);
        auto* falive = b.CreatePHI(i32, 2);
        fi->addIncoming(b.getInt64(0), entry);
        falive->addIncoming(b.getInt32(0), entry);
        b.CreateCondBr(b.CreateICmpULT(fi, fast_lim), fast_body, tail_hdr);

        b.SetInsertPoint(fast_body);
        auto* fu = EmitFastUnpackMsb(b, mod.get(), arg_pay, fi, w);
        auto* fnext_alive = emit_lut_step(fi, fu, falive);
        fi->addIncoming(b.CreateAdd(fi, b.getInt64(1)), fast_body);
        falive->addIncoming(fnext_alive, fast_body);
        b.CreateBr(fast_hdr);

        b.SetInsertPoint(tail_hdr);
        auto* ti = b.CreatePHI(i64, 2);
        auto* talive = b.CreatePHI(i32, 2);
        ti->addIncoming(fast_lim, fast_hdr);
        talive->addIncoming(falive, fast_hdr);
        b.CreateCondBr(b.CreateICmpULT(ti, arg_n), tail_body, exit_bb);

        b.SetInsertPoint(tail_body);
        auto* tu = EmitSafeUnpackMsb(b, arg_pay, ti, w);
        auto* tnext_alive = emit_lut_step(ti, tu, talive);
        auto* tlatch = b.GetInsertBlock();
        ti->addIncoming(b.CreateAdd(ti, b.getInt64(1)), tlatch);
        talive->addIncoming(tnext_alive, tlatch);
        b.CreateBr(tail_hdr);

        b.SetInsertPoint(exit_bb);
        b.CreateRet(talive);

        return CompileKernelOwner(std::move(mod), std::move(ctx), "bw_lut");
      });
}

using BitWeaveRangeCollectFn = uint32_t (*)(const uint8_t* payload, uint32_t n,
                                            uint32_t safe_n, int64_t base,
                                            uint64_t u_lo, uint64_t u_span,
                                            const uint8_t* nulls_sub,
                                            uint32_t* out_rows,
                                            int64_t* out_vals);

// Branchless LLVM ORC JIT kernel for `kBitWeave` local closed-range filter +
// value collect (e.g. TPC-DS DS_INV `inv_quantity_on_hand BETWEEN 100 AND 500`,
// ~40% selectivity where branching causes massive branch mispredictions).
// Callers must size `out_rows` and `out_vals` to at least `n + 1` elements.
KernelLease<BitWeaveRangeCollectFn> GetBitWeaveRangeCollectKernel(
    uint32_t w, bool nullable, double* compile_ms) {
  const uint64_t key =
      MakeUniversalKernelKey(UniversalKernelKind::kBitWeaveRangeCollect,
                             (w << 1) | (nullable ? 1U : 0U));
  return LookupUniversalKernelLease<BitWeaveRangeCollectFn>(
      key, compile_ms, [w, nullable]() {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_bw_rng_collect", *ctx);
        llvm::IRBuilder<> b(*ctx);
        auto* ptr_ty = llvm::PointerType::getUnqual(*ctx);
        auto* i8 = b.getInt8Ty();
        auto* i32 = b.getInt32Ty();
        auto* i64 = b.getInt64Ty();
        auto* fn_ty = llvm::FunctionType::get(
            i32, {ptr_ty, i32, i32, i64, i64, i64, ptr_ty, ptr_ty, ptr_ty},
            false);
        auto* fn =
            llvm::Function::Create(fn_ty, llvm::Function::ExternalLinkage,
                                   "bw_rng_collect", mod.get());
        fn->addParamAttr(0, llvm::Attribute::NoAlias);
        fn->addParamAttr(0, llvm::Attribute::ReadOnly);
        fn->addParamAttr(7, llvm::Attribute::NoAlias);
        fn->addParamAttr(8, llvm::Attribute::NoAlias);

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* fast_hdr = llvm::BasicBlock::Create(*ctx, "fast.hdr", fn);
        auto* fast_body = llvm::BasicBlock::Create(*ctx, "fast.body", fn);
        auto* tail_hdr = llvm::BasicBlock::Create(*ctx, "tail.hdr", fn);
        auto* tail_body = llvm::BasicBlock::Create(*ctx, "tail.body", fn);
        auto* exit_bb = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        auto* arg_pay = fn->getArg(0);
        auto* arg_n = b.CreateZExt(fn->getArg(1), i64);
        auto* arg_safe_n = b.CreateZExt(fn->getArg(2), i64);
        auto* arg_base = fn->getArg(3);
        auto* arg_ulo = fn->getArg(4);
        auto* arg_uspan = fn->getArg(5);
        auto* arg_nulls = fn->getArg(6);
        auto* arg_rows = fn->getArg(7);
        auto* arg_vals = fn->getArg(8);
        auto* fast_lim = b.CreateSelect(b.CreateICmpULT(arg_safe_n, arg_n),
                                        arg_safe_n, arg_n);
        b.CreateBr(fast_hdr);

        auto emit_step = [&](llvm::Value* row, llvm::Value* u,
                             llvm::Value* cnt_in) -> llvm::Value* {
          auto* in_rng = b.CreateICmpULE(b.CreateSub(u, arg_ulo), arg_uspan);
          llvm::Value* hit = in_rng;
          if (nullable) {
            auto* nb =
                b.CreateLoad(i8, b.CreateInBoundsGEP(i8, arg_nulls, row));
            hit = b.CreateAnd(in_rng, b.CreateICmpEQ(nb, b.getInt8(0)));
          }
          // Branchless speculative store + conditional count increment!
          auto* cnt64 = b.CreateZExt(cnt_in, i64);
          b.CreateStore(b.CreateTrunc(row, i32),
                        b.CreateInBoundsGEP(i32, arg_rows, cnt64));
          b.CreateStore(b.CreateAdd(arg_base, u),
                        b.CreateInBoundsGEP(i64, arg_vals, cnt64));
          return b.CreateAdd(cnt_in, b.CreateZExt(hit, i32));
        };

        b.SetInsertPoint(fast_hdr);
        auto* fi = b.CreatePHI(i64, 2);
        auto* fcnt = b.CreatePHI(i32, 2);
        fi->addIncoming(b.getInt64(0), entry);
        fcnt->addIncoming(b.getInt32(0), entry);
        b.CreateCondBr(b.CreateICmpULT(fi, fast_lim), fast_body, tail_hdr);

        b.SetInsertPoint(fast_body);
        auto* fu = EmitFastUnpackMsb(b, mod.get(), arg_pay, fi, w);
        auto* fcnt_next = emit_step(fi, fu, fcnt);
        fi->addIncoming(b.CreateAdd(fi, b.getInt64(1)), fast_body);
        fcnt->addIncoming(fcnt_next, fast_body);
        b.CreateBr(fast_hdr);

        b.SetInsertPoint(tail_hdr);
        auto* ti = b.CreatePHI(i64, 2);
        auto* tcnt = b.CreatePHI(i32, 2);
        ti->addIncoming(fast_lim, fast_hdr);
        tcnt->addIncoming(fcnt, fast_hdr);
        b.CreateCondBr(b.CreateICmpULT(ti, arg_n), tail_body, exit_bb);

        b.SetInsertPoint(tail_body);
        auto* tu = EmitSafeUnpackMsb(b, arg_pay, ti, w);
        auto* tcnt_next = emit_step(ti, tu, tcnt);
        auto* tlatch = b.GetInsertBlock();
        ti->addIncoming(b.CreateAdd(ti, b.getInt64(1)), tlatch);
        tcnt->addIncoming(tcnt_next, tlatch);
        b.CreateBr(tail_hdr);

        b.SetInsertPoint(exit_bb);
        b.CreateRet(tcnt);

        return CompileKernelOwner(std::move(mod), std::move(ctx),
                                  "bw_rng_collect");
      });
}

using BitWeaveAlpAggFn = void (*)(const uint8_t* payload, uint32_t safe_n,
                                  int64_t base, const uint32_t* hit_rows,
                                  const uint32_t* hit_gids, uint32_t nhit,
                                  const uint8_t* nulls_sub, int64_t* alp_m_sum,
                                  uint8_t* alp_mark, uint32_t* alp_touched,
                                  uint32_t* touched_cnt, uint64_t* cnt_p);

// LLVM ORC JIT kernel for ALP DOUBLE compressed-domain mantissa accumulation
// (kAlp with kBitWeave backend, nexc == 0): unpacks `w`-bit mantissas directly
// into integer `alp_m_sum[gid]` with zero double conversion per row.
KernelLease<BitWeaveAlpAggFn> GetBitWeaveAlpMantissaAggKernel(
    uint32_t w, bool nullable, double* compile_ms) {
  const uint64_t key =
      MakeUniversalKernelKey(UniversalKernelKind::kBitWeaveAlpMantissaAgg,
                             (w << 1) | (nullable ? 1U : 0U));
  return LookupUniversalKernelLease<BitWeaveAlpAggFn>(
      key, compile_ms, [w, nullable]() {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_bw_alp_agg", *ctx);
        llvm::IRBuilder<> b(*ctx);
        auto* ptr_ty = llvm::PointerType::getUnqual(*ctx);
        auto* void_ty = b.getVoidTy();
        auto* i8 = b.getInt8Ty();
        auto* i32 = b.getInt32Ty();
        auto* i64 = b.getInt64Ty();
        auto* fn_ty = llvm::FunctionType::get(
            void_ty,
            {ptr_ty, i32, i64, ptr_ty, ptr_ty, i32, ptr_ty, ptr_ty, ptr_ty,
             ptr_ty, ptr_ty, ptr_ty},
            false);
        auto* fn = llvm::Function::Create(
            fn_ty, llvm::Function::ExternalLinkage, "bw_alp_agg", mod.get());
        fn->addParamAttr(0, llvm::Attribute::NoAlias);
        fn->addParamAttr(0, llvm::Attribute::ReadOnly);
        fn->addParamAttr(3, llvm::Attribute::NoAlias);
        fn->addParamAttr(3, llvm::Attribute::ReadOnly);
        fn->addParamAttr(4, llvm::Attribute::NoAlias);
        fn->addParamAttr(4, llvm::Attribute::ReadOnly);

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* loop_hdr = llvm::BasicBlock::Create(*ctx, "loop.hdr", fn);
        auto* null_chk =
            nullable ? llvm::BasicBlock::Create(*ctx, "null.chk", fn) : nullptr;
        auto* row_disp = llvm::BasicBlock::Create(*ctx, "row.disp", fn);
        auto* row_fast = llvm::BasicBlock::Create(*ctx, "row.fast", fn);
        auto* row_safe = llvm::BasicBlock::Create(*ctx, "row.safe", fn);
        auto* row_acc = llvm::BasicBlock::Create(*ctx, "row.acc", fn);
        auto* mark_new = llvm::BasicBlock::Create(*ctx, "mark.new", fn);
        auto* loop_next = llvm::BasicBlock::Create(*ctx, "loop.next", fn);
        auto* exit_bb = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        auto* arg_pay = fn->getArg(0);
        auto* arg_safe_n = b.CreateZExt(fn->getArg(1), i64);
        auto* arg_base = fn->getArg(2);
        auto* arg_rows = fn->getArg(3);
        auto* arg_gids = fn->getArg(4);
        auto* arg_nhit = b.CreateZExt(fn->getArg(5), i64);
        auto* arg_nulls = fn->getArg(6);
        auto* arg_msum = fn->getArg(7);
        auto* arg_mark = fn->getArg(8);
        auto* arg_touched = fn->getArg(9);
        auto* arg_tcnt = fn->getArg(10);
        auto* arg_cnt = fn->getArg(11);
        auto* init_tc = b.CreateLoad(i32, arg_tcnt);
        b.CreateBr(loop_hdr);

        b.SetInsertPoint(loop_hdr);
        auto* ji = b.CreatePHI(i64, 2);
        auto* tc = b.CreatePHI(i32, 2);
        ji->addIncoming(b.getInt64(0), entry);
        tc->addIncoming(init_tc, entry);
        b.CreateCondBr(b.CreateICmpULT(ji, arg_nhit),
                       nullable ? null_chk : row_disp, exit_bb);

        llvm::Value* r64 = nullptr;
        if (nullable) {
          b.SetInsertPoint(null_chk);
          r64 = b.CreateZExt(
              b.CreateLoad(i32, b.CreateInBoundsGEP(i32, arg_rows, ji)), i64);
          auto* nb = b.CreateLoad(i8, b.CreateInBoundsGEP(i8, arg_nulls, r64));
          b.CreateCondBr(b.CreateICmpNE(nb, b.getInt8(0)), loop_next, row_disp);
        }

        b.SetInsertPoint(row_disp);
        if (!nullable) {
          r64 = b.CreateZExt(
              b.CreateLoad(i32, b.CreateInBoundsGEP(i32, arg_rows, ji)), i64);
        }
        b.CreateCondBr(b.CreateICmpULT(r64, arg_safe_n), row_fast, row_safe);

        b.SetInsertPoint(row_fast);
        auto* uf = EmitFastUnpackMsb(b, mod.get(), arg_pay, r64, w);
        b.CreateBr(row_acc);

        b.SetInsertPoint(row_safe);
        auto* us = EmitSafeUnpackMsb(b, arg_pay, r64, w);
        auto* safe_latch = b.GetInsertBlock();
        b.CreateBr(row_acc);

        b.SetInsertPoint(row_acc);
        auto* uval = b.CreatePHI(i64, 2);
        uval->addIncoming(uf, row_fast);
        uval->addIncoming(us, safe_latch);
        auto* mval = b.CreateAdd(arg_base, uval);
        auto* gid32 = b.CreateLoad(i32, b.CreateInBoundsGEP(i32, arg_gids, ji));
        auto* gid64 = b.CreateZExt(gid32, i64);
        auto* mp = b.CreateInBoundsGEP(i64, arg_msum, gid64);
        b.CreateStore(b.CreateAdd(b.CreateLoad(i64, mp), mval), mp);
        auto* cp = b.CreateInBoundsGEP(i64, arg_cnt, gid64);
        b.CreateStore(b.CreateAdd(b.CreateLoad(i64, cp), b.getInt64(1)), cp);
        auto* mkp = b.CreateInBoundsGEP(i8, arg_mark, gid64);
        auto* mkv = b.CreateLoad(i8, mkp);
        b.CreateCondBr(b.CreateICmpEQ(mkv, b.getInt8(0)), mark_new, loop_next);

        b.SetInsertPoint(mark_new);
        b.CreateStore(b.getInt8(1), mkp);
        b.CreateStore(gid32, b.CreateInBoundsGEP(i32, arg_touched,
                                                 b.CreateZExt(tc, i64)));
        auto* tc_inc = b.CreateAdd(tc, b.getInt32(1));
        b.CreateBr(loop_next);

        b.SetInsertPoint(loop_next);
        auto* tc_next = b.CreatePHI(i32, nullable ? 3 : 2);
        if (nullable) {
          tc_next->addIncoming(tc, null_chk);
        }
        tc_next->addIncoming(tc, row_acc);
        tc_next->addIncoming(tc_inc, mark_new);
        ji->addIncoming(b.CreateAdd(ji, b.getInt64(1)), loop_next);
        tc->addIncoming(tc_next, loop_next);
        b.CreateBr(loop_hdr);

        b.SetInsertPoint(exit_bb);
        b.CreateStore(tc, arg_tcnt);
        b.CreateRetVoid();

        return CompileKernelOwner(std::move(mod), std::move(ctx), "bw_alp_agg");
      });
}

// Emits branchless `off < span && ((rf_bits[off >> 6] >> (off & 63)) & 1) !=
// 0`. Since callers only invoke this when `span > 0`, `rf_bits[0]` is always
// valid, so clamping `widx` to 0 via `select` (CMOV) avoids out-of-bounds loads
// while eliminating every branch misprediction inside the 64-row JIT inner
// loop.
llvm::Value* EmitDenseBitsetHit(llvm::IRBuilder<>& b,
                                llvm::LLVMContext& /*ctx*/,
                                llvm::Function* /*fn*/, llvm::Value* off,
                                llvm::Value* span, llvm::Value* rf_bits,
                                const char* /*tag*/) {
  auto* i64 = b.getInt64Ty();
  llvm::Value* in_range = b.CreateICmpULT(off, span);
  llvm::Value* widx = b.CreateLShr(off, b.getInt64(6));
  llvm::Value* safe_widx = b.CreateSelect(in_range, widx, b.getInt64(0));
  llvm::Value* wptr = b.CreateInBoundsGEP(i64, rf_bits, safe_widx);
  llvm::Value* rfw = b.CreateLoad(i64, wptr);
  llvm::Value* bidx = b.CreateAnd(off, b.getInt64(63));
  llvm::Value* bit = b.CreateAnd(b.CreateLShr(rfw, bidx), b.getInt64(1));
  llvm::Value* bit_set = b.CreateICmpNE(bit, b.getInt64(0));
  return b.CreateAnd(in_range, bit_set);
}

KernelLease<BitWeaveDenseBitsetFn> GetBitWeaveDenseBitsetKernel(
    uint32_t w, bool and_mode, double* compile_ms) {
  const uint64_t key =
      MakeUniversalKernelKey(UniversalKernelKind::kBitWeaveDenseBitset,
                             (w << 1) | (and_mode ? 1U : 0U));
  return LookupUniversalKernelLease<BitWeaveDenseBitsetFn>(
      key, compile_ms, [w, and_mode]() {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_bw_rf_mask", *ctx);
        llvm::IRBuilder<> b(*ctx);
        auto* ptr_ty = llvm::PointerType::getUnqual(*ctx);
        auto* i32 = b.getInt32Ty();
        auto* i64 = b.getInt64Ty();
        auto* fn_ty = llvm::FunctionType::get(
            i32, {ptr_ty, i32, i32, i64, i64, ptr_ty, ptr_ty}, false);
        auto* fn = llvm::Function::Create(
            fn_ty, llvm::Function::ExternalLinkage, "bw_rf_mask", mod.get());
        fn->addParamAttr(0, llvm::Attribute::NoAlias);
        fn->addParamAttr(0, llvm::Attribute::ReadOnly);
        fn->addParamAttr(5, llvm::Attribute::NoAlias);
        fn->addParamAttr(5, llvm::Attribute::ReadOnly);
        fn->addParamAttr(6, llvm::Attribute::NoAlias);

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* word_hdr = llvm::BasicBlock::Create(*ctx, "word.hdr", fn);
        auto* word_check = llvm::BasicBlock::Create(*ctx, "word.check", fn);
        auto* word_store = llvm::BasicBlock::Create(*ctx, "word.store", fn);
        auto* word_next = llvm::BasicBlock::Create(*ctx, "word.next", fn);
        auto* exit_bb = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        auto* arg_payload = fn->getArg(0);
        auto* arg_n = b.CreateZExt(fn->getArg(1), i64);
        auto* arg_safe_n = b.CreateZExt(fn->getArg(2), i64);
        auto* arg_bmlo = fn->getArg(3);
        auto* arg_span = fn->getArg(4);
        auto* arg_rf = fn->getArg(5);
        auto* arg_mask = fn->getArg(6);
        auto* ctpop64 = IntrinsicDecl(mod.get(), llvm::Intrinsic::ctpop, {i64});
        auto* nwords =
            b.CreateLShr(b.CreateAdd(arg_n, b.getInt64(63)), b.getInt64(6));
        b.CreateBr(word_hdr);

        b.SetInsertPoint(word_hdr);
        auto* wi = b.CreatePHI(i64, 2);
        auto* total_alive = b.CreatePHI(i64, 2);
        wi->addIncoming(b.getInt64(0), entry);
        total_alive->addIncoming(b.getInt64(0), entry);
        b.CreateCondBr(b.CreateICmpULT(wi, nwords), word_check, exit_bb);

        b.SetInsertPoint(word_check);
        auto* wptr = b.CreateInBoundsGEP(i64, arg_mask, wi);
        auto* row_base = b.CreateShl(wi, b.getInt64(6));

        llvm::Value* final_word = nullptr;
        llvm::BasicBlock* store_pred = nullptr;
        llvm::BasicBlock* zero_store_bb = nullptr;

        if (and_mode) {
          // Sparse AND path: skip zero words entirely; otherwise unpack ONLY
          // set bits via cttz (bounded to valid rows < arg_n).
          auto* cttz64 = IntrinsicDecl(mod.get(), llvm::Intrinsic::cttz, {i64});
          auto* rem = b.CreateSub(arg_n, row_base);
          auto* is_partial = b.CreateICmpULT(rem, b.getInt64(64));
          auto* shift_amt = b.CreateSelect(is_partial, rem, b.getInt64(0));
          auto* valid_mask = b.CreateSelect(
              is_partial,
              b.CreateSub(b.CreateShl(b.getInt64(1), shift_amt), b.getInt64(1)),
              b.getInt64(~uint64_t{0}));
          auto* raw_word = b.CreateLoad(i64, wptr);
          auto* old_word = b.CreateAnd(raw_word, valid_mask);
          auto* mask_check = llvm::BasicBlock::Create(*ctx, "sbit.mchk", fn);
          zero_store_bb = llvm::BasicBlock::Create(*ctx, "sbit.zst", fn);
          auto* bit_hdr = llvm::BasicBlock::Create(*ctx, "sbit.hdr", fn);
          auto* bit_fast = llvm::BasicBlock::Create(*ctx, "sbit.fast", fn);
          auto* bit_safe = llvm::BasicBlock::Create(*ctx, "sbit.safe", fn);
          auto* bit_eval = llvm::BasicBlock::Create(*ctx, "sbit.eval", fn);
          b.CreateCondBr(b.CreateICmpEQ(raw_word, b.getInt64(0)), word_next,
                         mask_check);

          b.SetInsertPoint(mask_check);
          b.CreateCondBr(b.CreateICmpEQ(old_word, b.getInt64(0)), zero_store_bb,
                         bit_hdr);

          b.SetInsertPoint(zero_store_bb);
          b.CreateStore(b.getInt64(0), wptr);
          b.CreateBr(word_next);

          b.SetInsertPoint(bit_hdr);
          auto* rem_w = b.CreatePHI(i64, 2);
          auto* acc_w = b.CreatePHI(i64, 2);
          rem_w->addIncoming(old_word, mask_check);
          acc_w->addIncoming(b.getInt64(0), mask_check);
          auto* bi = b.CreateCall(cttz64, {rem_w, b.getInt1(true)});
          auto* row = b.CreateAdd(row_base, bi);
          b.CreateCondBr(b.CreateICmpULT(row, arg_safe_n), bit_fast, bit_safe);

          b.SetInsertPoint(bit_fast);
          auto* uf = EmitFastUnpackMsb(b, mod.get(), arg_payload, row, w);
          b.CreateBr(bit_eval);

          b.SetInsertPoint(bit_safe);
          auto* us = EmitSafeUnpackMsb(b, arg_payload, row, w);
          auto* safe_latch = b.GetInsertBlock();
          b.CreateBr(bit_eval);

          b.SetInsertPoint(bit_eval);
          auto* uval = b.CreatePHI(i64, 2);
          uval->addIncoming(uf, bit_fast);
          uval->addIncoming(us, safe_latch);
          auto* off = b.CreateAdd(uval, arg_bmlo);
          auto* hit =
              EmitDenseBitsetHit(b, *ctx, fn, off, arg_span, arg_rf, "sbw");
          auto* set_bit = b.CreateShl(b.CreateZExt(hit, i64), bi);
          auto* next_acc = b.CreateOr(acc_w, set_bit);
          auto* next_rem =
              b.CreateAnd(rem_w, b.CreateSub(rem_w, b.getInt64(1)));
          auto* eval_latch = b.GetInsertBlock();
          rem_w->addIncoming(next_rem, eval_latch);
          acc_w->addIncoming(next_acc, eval_latch);
          b.CreateCondBr(b.CreateICmpNE(next_rem, b.getInt64(0)), bit_hdr,
                         word_store);
          final_word = next_acc;
          store_pred = eval_latch;
        } else {
          auto* rem = b.CreateSub(arg_n, row_base);
          auto* wlen = b.CreateSelect(b.CreateICmpULT(rem, b.getInt64(64)), rem,
                                      b.getInt64(64));
          auto* word_end = b.CreateAdd(row_base, b.getInt64(64));
          auto* is_fast = b.CreateAnd(b.CreateICmpULE(word_end, arg_safe_n),
                                      b.CreateICmpULE(word_end, arg_n));
          auto* fast_hdr = llvm::BasicBlock::Create(*ctx, "fast.hdr", fn);
          auto* fast_body = llvm::BasicBlock::Create(*ctx, "fast.body", fn);
          auto* slow_hdr = llvm::BasicBlock::Create(*ctx, "slow.hdr", fn);
          auto* slow_disp = llvm::BasicBlock::Create(*ctx, "slow.disp", fn);
          auto* slow_fast = llvm::BasicBlock::Create(*ctx, "slow.fast", fn);
          auto* slow_safe = llvm::BasicBlock::Create(*ctx, "slow.safe", fn);
          auto* slow_eval = llvm::BasicBlock::Create(*ctx, "slow.eval", fn);
          b.CreateCondBr(is_fast, fast_hdr, slow_hdr);

          b.SetInsertPoint(fast_hdr);
          auto* fbi = b.CreatePHI(i64, 2);
          auto* facc = b.CreatePHI(i64, 2);
          fbi->addIncoming(b.getInt64(0), word_check);
          facc->addIncoming(b.getInt64(0), word_check);
          b.CreateCondBr(b.CreateICmpULT(fbi, b.getInt64(64)), fast_body,
                         word_store);

          b.SetInsertPoint(fast_body);
          auto* frow = b.CreateAdd(row_base, fbi);
          auto* fu = EmitFastUnpackMsb(b, mod.get(), arg_payload, frow, w);
          auto* foff = b.CreateAdd(fu, arg_bmlo);
          auto* fhit =
              EmitDenseBitsetHit(b, *ctx, fn, foff, arg_span, arg_rf, "fbw");
          auto* fbit = b.CreateShl(b.CreateZExt(fhit, i64), fbi);
          auto* flatch = b.GetInsertBlock();
          fbi->addIncoming(b.CreateAdd(fbi, b.getInt64(1)), flatch);
          facc->addIncoming(b.CreateOr(facc, fbit), flatch);
          b.CreateBr(fast_hdr);

          b.SetInsertPoint(slow_hdr);
          auto* sbi = b.CreatePHI(i64, 2);
          auto* sacc = b.CreatePHI(i64, 2);
          sbi->addIncoming(b.getInt64(0), word_check);
          sacc->addIncoming(b.getInt64(0), word_check);
          auto* srow = b.CreateAdd(row_base, sbi);
          b.CreateCondBr(b.CreateICmpULT(sbi, wlen), slow_disp, word_store);

          b.SetInsertPoint(slow_disp);
          b.CreateCondBr(b.CreateICmpULT(srow, arg_safe_n), slow_fast,
                         slow_safe);

          b.SetInsertPoint(slow_fast);
          auto* suf = EmitFastUnpackMsb(b, mod.get(), arg_payload, srow, w);
          b.CreateBr(slow_eval);

          b.SetInsertPoint(slow_safe);
          auto* sus = EmitSafeUnpackMsb(b, arg_payload, srow, w);
          auto* ss_latch = b.GetInsertBlock();
          b.CreateBr(slow_eval);

          b.SetInsertPoint(slow_eval);
          auto* su = b.CreatePHI(i64, 2);
          su->addIncoming(suf, slow_fast);
          su->addIncoming(sus, ss_latch);
          auto* soff = b.CreateAdd(su, arg_bmlo);
          auto* shit =
              EmitDenseBitsetHit(b, *ctx, fn, soff, arg_span, arg_rf, "nbw");
          auto* sbit = b.CreateShl(b.CreateZExt(shit, i64), sbi);
          auto* slatch = b.GetInsertBlock();
          sbi->addIncoming(b.CreateAdd(sbi, b.getInt64(1)), slatch);
          sacc->addIncoming(b.CreateOr(sacc, sbit), slatch);
          b.CreateBr(slow_hdr);

          b.SetInsertPoint(word_store);
          auto* merged_w = b.CreatePHI(i64, 2);
          merged_w->addIncoming(facc, fast_hdr);
          merged_w->addIncoming(sacc, slow_hdr);
          final_word = merged_w;
        }

        if (and_mode) {
          b.SetInsertPoint(word_store);
          (void)store_pred;
        }
        b.CreateStore(final_word, wptr);
        auto* pop = b.CreateCall(ctpop64, {final_word});
        b.CreateBr(word_next);

        b.SetInsertPoint(word_next);
        auto* add_alive = b.CreatePHI(i64, and_mode ? 3 : 1);
        if (and_mode) {
          add_alive->addIncoming(b.getInt64(0), word_check);
          add_alive->addIncoming(b.getInt64(0), zero_store_bb);
        }
        add_alive->addIncoming(pop, word_store);
        wi->addIncoming(b.CreateAdd(wi, b.getInt64(1)), word_next);
        total_alive->addIncoming(b.CreateAdd(total_alive, add_alive),
                                 word_next);
        b.CreateBr(word_hdr);

        b.SetInsertPoint(exit_bb);
        b.CreateRet(b.CreateTrunc(total_alive, i32));

        return CompileKernelOwner(std::move(mod), std::move(ctx), "bw_rf_mask");
      });
}

KernelLease<ForBpDenseBitsetFn> GetForBpDenseBitsetKernel(uint32_t bpv,
                                                          bool and_mode,
                                                          double* compile_ms) {
  const uint64_t key =
      MakeUniversalKernelKey(UniversalKernelKind::kForBpDenseBitset,
                             (bpv << 1) | (and_mode ? 1U : 0U));
  return LookupUniversalKernelLease<ForBpDenseBitsetFn>(
      key, compile_ms, [bpv, and_mode]() {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_forbp_rf_mask", *ctx);
        llvm::IRBuilder<> b(*ctx);
        auto* i32 = b.getInt32Ty();
        auto* i64 = b.getInt64Ty();
        auto* ptr_ty = llvm::PointerType::getUnqual(*ctx);
        auto* fn_ty = llvm::FunctionType::get(
            i32, {ptr_ty, i32, i64, i64, ptr_ty, ptr_ty}, false);
        auto* fn = llvm::Function::Create(
            fn_ty, llvm::Function::ExternalLinkage, "forbp_rf_mask", mod.get());
        auto* pay_p = fn->getArg(0);
        auto* arg_n_raw = fn->getArg(1);
        auto* arg_bmlo = fn->getArg(2);
        auto* arg_span = fn->getArg(3);
        auto* arg_rf = fn->getArg(4);
        auto* arg_mask = fn->getArg(5);

        auto load_forbp = [&](llvm::Value* r_idx) -> llvm::Value* {
          return EmitLoadForBpOffset(b, pay_p, r_idx, bpv, false);
        };

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* word_hdr = llvm::BasicBlock::Create(*ctx, "word.hdr", fn);
        auto* word_check = llvm::BasicBlock::Create(*ctx, "word.check", fn);
        auto* word_store = llvm::BasicBlock::Create(*ctx, "word.store", fn);
        auto* word_next = llvm::BasicBlock::Create(*ctx, "word.next", fn);
        auto* exit_bb = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        auto* arg_n = b.CreateZExt(arg_n_raw, i64);
        auto* ctpop64 = IntrinsicDecl(mod.get(), llvm::Intrinsic::ctpop, {i64});
        auto* nwords =
            b.CreateLShr(b.CreateAdd(arg_n, b.getInt64(63)), b.getInt64(6));
        b.CreateBr(word_hdr);

        b.SetInsertPoint(word_hdr);
        auto* wi = b.CreatePHI(i64, 2);
        auto* total_alive = b.CreatePHI(i64, 2);
        wi->addIncoming(b.getInt64(0), entry);
        total_alive->addIncoming(b.getInt64(0), entry);
        b.CreateCondBr(b.CreateICmpULT(wi, nwords), word_check, exit_bb);

        b.SetInsertPoint(word_check);
        auto* wptr = b.CreateInBoundsGEP(i64, arg_mask, wi);
        auto* row_base = b.CreateShl(wi, b.getInt64(6));
        llvm::Value* final_word = nullptr;
        llvm::BasicBlock* zero_store_bb = nullptr;

        if (and_mode) {
          auto* cttz64 = IntrinsicDecl(mod.get(), llvm::Intrinsic::cttz, {i64});
          auto* rem = b.CreateSub(arg_n, row_base);
          auto* is_partial = b.CreateICmpULT(rem, b.getInt64(64));
          auto* shift_amt = b.CreateSelect(is_partial, rem, b.getInt64(0));
          auto* valid_mask = b.CreateSelect(
              is_partial,
              b.CreateSub(b.CreateShl(b.getInt64(1), shift_amt), b.getInt64(1)),
              b.getInt64(~uint64_t{0}));
          auto* raw_word = b.CreateLoad(i64, wptr);
          auto* old_word = b.CreateAnd(raw_word, valid_mask);
          auto* mask_check = llvm::BasicBlock::Create(*ctx, "fbit.mchk", fn);
          zero_store_bb = llvm::BasicBlock::Create(*ctx, "fbit.zst", fn);
          auto* bit_hdr = llvm::BasicBlock::Create(*ctx, "fbit.hdr", fn);
          b.CreateCondBr(b.CreateICmpEQ(raw_word, b.getInt64(0)), word_next,
                         mask_check);

          b.SetInsertPoint(mask_check);
          b.CreateCondBr(b.CreateICmpEQ(old_word, b.getInt64(0)), zero_store_bb,
                         bit_hdr);

          b.SetInsertPoint(zero_store_bb);
          b.CreateStore(b.getInt64(0), wptr);
          b.CreateBr(word_next);

          b.SetInsertPoint(bit_hdr);
          auto* rem_w = b.CreatePHI(i64, 2);
          auto* acc_w = b.CreatePHI(i64, 2);
          rem_w->addIncoming(old_word, mask_check);
          acc_w->addIncoming(b.getInt64(0), mask_check);
          auto* bi = b.CreateCall(cttz64, {rem_w, b.getInt1(true)});
          auto* row = b.CreateAdd(row_base, bi);
          auto* u = load_forbp(row);
          auto* off = b.CreateAdd(u, arg_bmlo);
          auto* hit =
              EmitDenseBitsetHit(b, *ctx, fn, off, arg_span, arg_rf, "sfbp");
          auto* next_acc =
              b.CreateOr(acc_w, b.CreateShl(b.CreateZExt(hit, i64), bi));
          auto* next_rem =
              b.CreateAnd(rem_w, b.CreateSub(rem_w, b.getInt64(1)));
          auto* latch = b.GetInsertBlock();
          rem_w->addIncoming(next_rem, latch);
          acc_w->addIncoming(next_acc, latch);
          b.CreateCondBr(b.CreateICmpNE(next_rem, b.getInt64(0)), bit_hdr,
                         word_store);
          final_word = next_acc;
        } else {
          auto* rem = b.CreateSub(arg_n, row_base);
          auto* wlen = b.CreateSelect(b.CreateICmpULT(rem, b.getInt64(64)), rem,
                                      b.getInt64(64));
          auto* bloop = llvm::BasicBlock::Create(*ctx, "bloop", fn);
          b.CreateBr(bloop);

          b.SetInsertPoint(bloop);
          auto* bi = b.CreatePHI(i64, 2);
          auto* acc_w = b.CreatePHI(i64, 2);
          bi->addIncoming(b.getInt64(0), word_check);
          acc_w->addIncoming(b.getInt64(0), word_check);
          auto* row = b.CreateAdd(row_base, bi);
          auto* u = load_forbp(row);
          auto* off = b.CreateAdd(u, arg_bmlo);
          auto* hit =
              EmitDenseBitsetHit(b, *ctx, fn, off, arg_span, arg_rf, "nfbp");
          auto* next_acc =
              b.CreateOr(acc_w, b.CreateShl(b.CreateZExt(hit, i64), bi));
          auto* next_bi = b.CreateAdd(bi, b.getInt64(1));
          auto* latch = b.GetInsertBlock();
          bi->addIncoming(next_bi, latch);
          acc_w->addIncoming(next_acc, latch);
          b.CreateCondBr(b.CreateICmpULT(next_bi, wlen), bloop, word_store);
          final_word = next_acc;
        }

        b.SetInsertPoint(word_store);
        b.CreateStore(final_word, wptr);
        auto* pop = b.CreateCall(ctpop64, {final_word});
        b.CreateBr(word_next);

        b.SetInsertPoint(word_next);
        auto* add_alive = b.CreatePHI(i64, and_mode ? 3 : 1);
        if (and_mode) {
          add_alive->addIncoming(b.getInt64(0), word_check);
          add_alive->addIncoming(b.getInt64(0), zero_store_bb);
        }
        add_alive->addIncoming(pop, word_store);
        wi->addIncoming(b.CreateAdd(wi, b.getInt64(1)), word_next);
        total_alive->addIncoming(b.CreateAdd(total_alive, add_alive),
                                 word_next);
        b.CreateBr(word_hdr);

        b.SetInsertPoint(exit_bb);
        b.CreateRet(b.CreateTrunc(total_alive, i32));

        return CompileKernelOwner(std::move(mod), std::move(ctx),
                                  "forbp_rf_mask");
      });
}

KernelLease<RleFilterSumFn> GetRleFilterSumKernel(double* compile_ms) {
  const uint64_t key =
      MakeUniversalKernelKey(UniversalKernelKind::kRleFilterSum, 0U);
  return LookupUniversalKernelLease<RleFilterSumFn>(key, compile_ms, []() {
    auto ctx = std::make_unique<llvm::LLVMContext>();
    auto mod = CreateJitModule("pax_rle_fs", *ctx);
    llvm::IRBuilder<> b(*ctx);
    auto* i8 = llvm::Type::getInt8Ty(*ctx);
    auto* i32 = llvm::Type::getInt32Ty(*ctx);
    auto* i64 = llvm::Type::getInt64Ty(*ctx);
    auto* i128 = llvm::Type::getInt128Ty(*ctx);
    auto* ptr = llvm::PointerType::get(*ctx, 0);
    auto* fn = llvm::Function::Create(
        llvm::FunctionType::get(i64, {ptr, i32, i32, i64, i64, ptr, ptr},
                                false),
        llvm::Function::ExternalLinkage, "pax_rle_fs", mod.get());
    auto* runs_p = fn->getArg(0);
    auto* runs_arg = fn->getArg(1);
    auto* n_arg = fn->getArg(2);
    auto* lo_arg = fn->getArg(3);
    auto* hi_arg = fn->getArg(4);
    auto* sum_lo_p = fn->getArg(5);
    auto* sum_hi_p = fn->getArg(6);

    auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
    auto* loop = llvm::BasicBlock::Create(*ctx, "loop", fn);
    auto* exit = llvm::BasicBlock::Create(*ctx, "exit", fn);

    b.SetInsertPoint(entry);
    auto* ok_start = b.CreateAnd(b.CreateICmpNE(runs_arg, b.getInt32(0)),
                                 b.CreateICmpNE(n_arg, b.getInt32(0)));
    b.CreateCondBr(ok_start, loop, exit);

    b.SetInsertPoint(loop);
    auto* r_phi = b.CreatePHI(i32, 2);
    auto* row_phi = b.CreatePHI(i32, 2);
    auto* cnt_phi = b.CreatePHI(i64, 2);
    auto* sum_phi = b.CreatePHI(i128, 2);
    r_phi->addIncoming(b.getInt32(0), entry);
    row_phi->addIncoming(b.getInt32(0), entry);
    cnt_phi->addIncoming(b.getInt64(0), entry);
    sum_phi->addIncoming(llvm::ConstantInt::get(i128, 0), entry);

    auto* off = b.CreateMul(b.CreateZExt(r_phi, i64), b.getInt64(12));
    auto* ep = b.CreateGEP(i8, runs_p, off);
    auto* bswap64 = IntrinsicDecl(mod.get(), llvm::Intrinsic::bswap, {i64});
    auto* bswap32 = IntrinsicDecl(mod.get(), llvm::Intrinsic::bswap, {i32});
    auto* val =
        b.CreateCall(bswap64, {b.CreateAlignedLoad(i64, ep, llvm::Align(1))});
    auto* raw_len = b.CreateCall(
        bswap32, {b.CreateAlignedLoad(i32, b.CreateGEP(i8, ep, b.getInt64(8)),
                                      llvm::Align(1))});
    auto* rem = b.CreateSub(n_arg, row_phi);
    auto* len = b.CreateSelect(b.CreateICmpUGT(raw_len, rem), rem, raw_len);
    auto* ok =
        b.CreateAnd(b.CreateICmpSGE(val, lo_arg), b.CreateICmpSLE(val, hi_arg));
    auto* len64 = b.CreateZExt(len, i64);
    auto* add_cnt = b.CreateSelect(ok, len64, b.getInt64(0));
    auto* prod = b.CreateMul(b.CreateSExt(val, i128), b.CreateZExt(len, i128));
    auto* add_sum = b.CreateSelect(ok, prod, llvm::ConstantInt::get(i128, 0));
    auto* next_cnt = b.CreateAdd(cnt_phi, add_cnt);
    auto* next_sum = b.CreateAdd(sum_phi, add_sum);
    auto* next_row = b.CreateAdd(row_phi, len);
    auto* next_r = b.CreateAdd(r_phi, b.getInt32(1));
    r_phi->addIncoming(next_r, loop);
    row_phi->addIncoming(next_row, loop);
    cnt_phi->addIncoming(next_cnt, loop);
    sum_phi->addIncoming(next_sum, loop);
    auto* cont = b.CreateAnd(b.CreateICmpULT(next_r, runs_arg),
                             b.CreateICmpULT(next_row, n_arg));
    b.CreateCondBr(cont, loop, exit);

    b.SetInsertPoint(exit);
    auto* final_cnt = b.CreatePHI(i64, 2);
    auto* final_sum = b.CreatePHI(i128, 2);
    final_cnt->addIncoming(b.getInt64(0), entry);
    final_cnt->addIncoming(next_cnt, loop);
    final_sum->addIncoming(llvm::ConstantInt::get(i128, 0), entry);
    final_sum->addIncoming(next_sum, loop);
    b.CreateStore(b.CreateTrunc(final_sum, i64), sum_lo_p);
    b.CreateStore(
        b.CreateTrunc(b.CreateLShr(final_sum, llvm::ConstantInt::get(i128, 64)),
                      i64),
        sum_hi_p);
    b.CreateRet(final_cnt);

    return CompileKernelOwner(std::move(mod), std::move(ctx), "pax_rle_fs");
  });
}

KernelLease<BitmapMaskFn> GetBitmapMaskKernel(bool invert, bool and_mode,
                                              double* compile_ms) {
  const uint64_t key =
      MakeUniversalKernelKey(UniversalKernelKind::kBitmapMask,
                             (invert ? 2U : 0U) | (and_mode ? 1U : 0U));
  return LookupUniversalKernelLease<BitmapMaskFn>(
      key, compile_ms, [invert, and_mode]() {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_bitmap_mask", *ctx);
        llvm::IRBuilder<> b(*ctx);
        auto* i8 = llvm::Type::getInt8Ty(*ctx);
        auto* i32 = llvm::Type::getInt32Ty(*ctx);
        auto* i64 = llvm::Type::getInt64Ty(*ctx);
        auto* ptr = llvm::PointerType::get(*ctx, 0);
        auto* fn = llvm::Function::Create(
            llvm::FunctionType::get(i32, {ptr, i32, ptr}, false),
            llvm::Function::ExternalLinkage, "pax_bitmap_mask", mod.get());
        auto* bmp_p = fn->getArg(0);
        auto* n_arg = fn->getArg(1);
        auto* mask_p = fn->getArg(2);

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* wloop = llvm::BasicBlock::Create(*ctx, "wloop", fn);
        auto* full_w = llvm::BasicBlock::Create(*ctx, "full_w", fn);
        auto* tail_w = llvm::BasicBlock::Create(*ctx, "tail_w", fn);
        auto* tloop = llvm::BasicBlock::Create(*ctx, "tloop", fn);
        auto* tfinish = llvm::BasicBlock::Create(*ctx, "tfinish", fn);
        auto* wmerge = llvm::BasicBlock::Create(*ctx, "wmerge", fn);
        auto* exit = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        auto* nwords = b.CreateLShr(b.CreateAdd(n_arg, b.getInt32(63)), 6);
        b.CreateCondBr(b.CreateICmpNE(nwords, b.getInt32(0)), wloop, exit);

        b.SetInsertPoint(wloop);
        auto* wi = b.CreatePHI(i32, 2);
        auto* alive = b.CreatePHI(i32, 2);
        wi->addIncoming(b.getInt32(0), entry);
        alive->addIncoming(b.getInt32(0), entry);
        auto* base_r = b.CreateShl(wi, 6);
        auto* rem = b.CreateSub(n_arg, base_r);
        auto* is_full = b.CreateICmpUGE(rem, b.getInt32(64));
        b.CreateCondBr(is_full, full_w, tail_w);

        b.SetInsertPoint(full_w);
        auto* bp_full = b.CreateGEP(i64, bmp_p, b.CreateZExt(wi, i64));
        auto* raw_le = b.CreateAlignedLoad(i64, bp_full, llvm::Align(1));
        auto* bswap64 = IntrinsicDecl(mod.get(), llvm::Intrinsic::bswap, {i64});
        auto* bitrev64 =
            IntrinsicDecl(mod.get(), llvm::Intrinsic::bitreverse, {i64});
        // Byte b's bit (7-k) maps to row (b*8 + k) in LSB-first word:
        // bitreverse(bswap(raw_le)) reverses every byte's bit order while
        // keeping byte 0 in bits 0..7!
        auto* full_bits =
            b.CreateCall(bitrev64, {b.CreateCall(bswap64, {raw_le})});
        llvm::Value* full_val =
            invert ? b.CreateXor(full_bits, b.getInt64(~0ULL)) : full_bits;
        b.CreateBr(wmerge);

        b.SetInsertPoint(tail_w);
        auto* tail_bytes = b.CreateLShr(b.CreateAdd(rem, b.getInt32(7)), 3);
        auto* base_byte = b.CreateShl(wi, 3);
        b.CreateBr(tloop);

        b.SetInsertPoint(tloop);
        auto* ti = b.CreatePHI(i32, 2);
        auto* tword = b.CreatePHI(i64, 2);
        ti->addIncoming(b.getInt32(0), tail_w);
        tword->addIncoming(b.getInt64(0), tail_w);
        auto* b_byte = b.CreateLoad(
            i8, b.CreateGEP(i8, bmp_p,
                            b.CreateZExt(b.CreateAdd(base_byte, ti), i64)));
        auto* bitrev8 =
            IntrinsicDecl(mod.get(), llvm::Intrinsic::bitreverse, {i8});
        auto* rev_b = b.CreateZExt(b.CreateCall(bitrev8, {b_byte}), i64);
        auto* sh = b.CreateShl(b.CreateZExt(ti, i64), 3);
        auto* next_tw = b.CreateOr(tword, b.CreateShl(rev_b, sh));
        auto* next_ti = b.CreateAdd(ti, b.getInt32(1));
        ti->addIncoming(next_ti, tloop);
        tword->addIncoming(next_tw, tloop);
        b.CreateCondBr(b.CreateICmpULT(next_ti, tail_bytes), tloop, tfinish);

        b.SetInsertPoint(tfinish);
        llvm::Value* tail_val =
            invert ? b.CreateXor(next_tw, b.getInt64(~0ULL)) : next_tw;
        auto* tail_mask = b.CreateSub(
            b.CreateShl(b.getInt64(1), b.CreateZExt(rem, i64)), b.getInt64(1));
        tail_val = b.CreateAnd(tail_val, tail_mask);
        b.CreateBr(wmerge);

        b.SetInsertPoint(wmerge);
        auto* w_phi = b.CreatePHI(i64, 2);
        w_phi->addIncoming(full_val, full_w);
        w_phi->addIncoming(tail_val, tfinish);

        auto* mp = b.CreateGEP(i64, mask_p, b.CreateZExt(wi, i64));
        llvm::Value* out_w = w_phi;
        if (and_mode) {
          out_w = b.CreateAnd(b.CreateLoad(i64, mp), w_phi);
        }
        b.CreateStore(out_w, mp);
        auto* ctpop = IntrinsicDecl(mod.get(), llvm::Intrinsic::ctpop, {i64});
        auto* pop = b.CreateTrunc(b.CreateCall(ctpop, {out_w}), i32);
        auto* next_alive = b.CreateAdd(alive, pop);
        auto* next_wi = b.CreateAdd(wi, b.getInt32(1));
        wi->addIncoming(next_wi, wmerge);
        alive->addIncoming(next_alive, wmerge);
        b.CreateCondBr(b.CreateICmpULT(next_wi, nwords), wloop, exit);

        b.SetInsertPoint(exit);
        auto* res = b.CreatePHI(i32, 2);
        res->addIncoming(b.getInt32(0), entry);
        res->addIncoming(next_alive, wmerge);
        b.CreateRet(res);

        return CompileKernelOwner(std::move(mod), std::move(ctx),
                                  "pax_bitmap_mask");
      });
}

KernelLease<RleDictFilterSumFn> GetRleDictFilterSumKernel(uint32_t cb,
                                                          double* compile_ms) {
  const uint64_t key =
      MakeUniversalKernelKey(UniversalKernelKind::kRleDictFilterSum, cb);
  return LookupUniversalKernelLease<
      RleDictFilterSumFn>(key, compile_ms, [cb]() {
    auto ctx = std::make_unique<llvm::LLVMContext>();
    auto mod = CreateJitModule("pax_rledict_fs", *ctx);
    llvm::IRBuilder<> b(*ctx);
    auto* i8 = llvm::Type::getInt8Ty(*ctx);
    auto* i16 = llvm::Type::getInt16Ty(*ctx);
    auto* i32 = llvm::Type::getInt32Ty(*ctx);
    auto* i64 = llvm::Type::getInt64Ty(*ctx);
    auto* i128 = llvm::Type::getInt128Ty(*ctx);
    auto* ptr = llvm::PointerType::get(*ctx, 0);
    auto* fn = llvm::Function::Create(
        llvm::FunctionType::get(i64, {ptr, i32, i32, i32, ptr, ptr, ptr, ptr},
                                false),
        llvm::Function::ExternalLinkage, "pax_rledict_fs", mod.get());
    auto* runs_p = fn->getArg(0);
    auto* runs_arg = fn->getArg(1);
    auto* n_arg = fn->getArg(2);
    auto* d_arg = fn->getArg(3);
    auto* pass_p = fn->getArg(4);
    auto* dict_p = fn->getArg(5);
    auto* sum_lo_p = fn->getArg(6);
    auto* sum_hi_p = fn->getArg(7);

    auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
    auto* loop = llvm::BasicBlock::Create(*ctx, "loop", fn);
    auto* exit = llvm::BasicBlock::Create(*ctx, "exit", fn);

    b.SetInsertPoint(entry);
    auto* ok_start = b.CreateAnd(b.CreateICmpNE(runs_arg, b.getInt32(0)),
                                 b.CreateICmpNE(n_arg, b.getInt32(0)));
    b.CreateCondBr(ok_start, loop, exit);

    b.SetInsertPoint(loop);
    auto* r_phi = b.CreatePHI(i32, 2);
    auto* row_phi = b.CreatePHI(i32, 2);
    auto* cnt_phi = b.CreatePHI(i64, 2);
    auto* sum_phi = b.CreatePHI(i128, 2);
    r_phi->addIncoming(b.getInt32(0), entry);
    row_phi->addIncoming(b.getInt32(0), entry);
    cnt_phi->addIncoming(b.getInt64(0), entry);
    sum_phi->addIncoming(llvm::ConstantInt::get(i128, 0), entry);

    const uint64_t stride = static_cast<uint64_t>(cb) + 4ULL;
    auto* ep = b.CreateGEP(
        i8, runs_p, b.CreateMul(b.CreateZExt(r_phi, i64), b.getInt64(stride)));
    llvm::Value* code = nullptr;
    if (cb == 1) {
      code = b.CreateZExt(b.CreateLoad(i8, ep), i32);
    } else {
      auto* bswap16 = IntrinsicDecl(mod.get(), llvm::Intrinsic::bswap, {i16});
      code = b.CreateZExt(
          b.CreateCall(bswap16, {b.CreateAlignedLoad(i16, ep, llvm::Align(1))}),
          i32);
    }
    auto* bswap32 = IntrinsicDecl(mod.get(), llvm::Intrinsic::bswap, {i32});
    auto* raw_len = b.CreateCall(
        bswap32, {b.CreateAlignedLoad(i32, b.CreateGEP(i8, ep, b.getInt64(cb)),
                                      llvm::Align(1))});
    auto* rem = b.CreateSub(n_arg, row_phi);
    auto* len = b.CreateSelect(b.CreateICmpUGT(raw_len, rem), rem, raw_len);
    auto* in_bounds = b.CreateICmpULT(code, d_arg);
    auto* safe_code = b.CreateSelect(in_bounds, code, b.getInt32(0));
    auto* pflag =
        b.CreateLoad(i8, b.CreateGEP(i8, pass_p, b.CreateZExt(safe_code, i64)));
    auto* ok = b.CreateAnd(in_bounds, b.CreateICmpNE(pflag, b.getInt8(0)));
    auto* dval = b.CreateLoad(
        i64, b.CreateGEP(i64, dict_p, b.CreateZExt(safe_code, i64)));
    auto* add_cnt = b.CreateSelect(ok, b.CreateZExt(len, i64), b.getInt64(0));
    auto* prod = b.CreateMul(b.CreateSExt(dval, i128), b.CreateZExt(len, i128));
    auto* add_sum = b.CreateSelect(ok, prod, llvm::ConstantInt::get(i128, 0));
    auto* next_cnt = b.CreateAdd(cnt_phi, add_cnt);
    auto* next_sum = b.CreateAdd(sum_phi, add_sum);
    auto* next_row = b.CreateAdd(row_phi, len);
    auto* next_r = b.CreateAdd(r_phi, b.getInt32(1));
    r_phi->addIncoming(next_r, loop);
    row_phi->addIncoming(next_row, loop);
    cnt_phi->addIncoming(next_cnt, loop);
    sum_phi->addIncoming(next_sum, loop);
    auto* cont = b.CreateAnd(b.CreateICmpULT(next_r, runs_arg),
                             b.CreateICmpULT(next_row, n_arg));
    b.CreateCondBr(cont, loop, exit);

    b.SetInsertPoint(exit);
    auto* final_cnt = b.CreatePHI(i64, 2);
    auto* final_sum = b.CreatePHI(i128, 2);
    final_cnt->addIncoming(b.getInt64(0), entry);
    final_cnt->addIncoming(next_cnt, loop);
    final_sum->addIncoming(llvm::ConstantInt::get(i128, 0), entry);
    final_sum->addIncoming(next_sum, loop);
    b.CreateStore(b.CreateTrunc(final_sum, i64), sum_lo_p);
    b.CreateStore(
        b.CreateTrunc(b.CreateLShr(final_sum, llvm::ConstantInt::get(i128, 64)),
                      i64),
        sum_hi_p);
    b.CreateRet(final_cnt);

    return CompileKernelOwner(std::move(mod), std::move(ctx), "pax_rledict_fs");
  });
}

KernelLease<UniversalIntFilterSumFn> GetUniversalIntFilterSumKernel(
    double* compile_ms) {
  const uint64_t key =
      MakeUniversalKernelKey(UniversalKernelKind::kUniversalIntFilterSum, 0U);
  return LookupUniversalKernelLease<UniversalIntFilterSumFn>(
      key, compile_ms, []() {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_univ_i64_fs", *ctx);
        llvm::IRBuilder<> b(*ctx);
        auto* i1 = llvm::Type::getInt1Ty(*ctx);
        auto* i8 = llvm::Type::getInt8Ty(*ctx);
        auto* i32 = llvm::Type::getInt32Ty(*ctx);
        auto* i64 = llvm::Type::getInt64Ty(*ctx);
        auto* i128 = llvm::Type::getInt128Ty(*ctx);
        auto* ptr = llvm::PointerType::get(*ctx, 0);
        auto* fn = llvm::Function::Create(
            llvm::FunctionType::get(
                i64, {ptr, ptr, i64, i32, i32, i32, i64, i64, ptr, ptr}, false),
            llvm::Function::ExternalLinkage, "pax_univ_i64_fs", mod.get());
        auto* dec_fn = fn->getArg(0);
        auto* reg_p = fn->getArg(1);
        auto* rlen = fn->getArg(2);
        auto* sch = fn->getArg(3);
        auto* prm = fn->getArg(4);
        auto* n_arg = fn->getArg(5);
        auto* lo_arg = fn->getArg(6);
        auto* hi_arg = fn->getArg(7);
        auto* sum_lo_p = fn->getArg(8);
        auto* sum_hi_p = fn->getArg(9);

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* loop = llvm::BasicBlock::Create(*ctx, "loop", fn);
        auto* exit = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        auto* buf =
            b.CreateAlloca(llvm::ArrayType::get(i64, 1024), nullptr, "l1_buf");
        buf->setAlignment(llvm::Align(32));
        auto* dec_ty =
            llvm::FunctionType::get(i1, {ptr, i64, i8, i32, i32, ptr}, false);
        auto* dec_ok = b.CreateCall(
            dec_ty, dec_fn,
            {reg_p, rlen, b.CreateTrunc(sch, i8), prm, n_arg, buf});
        auto* go = b.CreateAnd(dec_ok, b.CreateICmpNE(n_arg, b.getInt32(0)));
        b.CreateCondBr(go, loop, exit);

        b.SetInsertPoint(loop);
        auto* i_phi = b.CreatePHI(i32, 2);
        auto* cnt_phi = b.CreatePHI(i64, 2);
        auto* sum_phi = b.CreatePHI(i128, 2);
        i_phi->addIncoming(b.getInt32(0), entry);
        cnt_phi->addIncoming(b.getInt64(0), entry);
        sum_phi->addIncoming(llvm::ConstantInt::get(i128, 0), entry);

        auto* val =
            b.CreateLoad(i64, b.CreateGEP(i64, buf, b.CreateZExt(i_phi, i64)));
        auto* ok = b.CreateAnd(b.CreateICmpSGE(val, lo_arg),
                               b.CreateICmpSLE(val, hi_arg));
        auto* next_cnt = b.CreateAdd(cnt_phi, b.CreateZExt(ok, i64));
        auto* next_sum = b.CreateAdd(
            sum_phi, b.CreateSelect(ok, b.CreateSExt(val, i128),
                                    llvm::ConstantInt::get(i128, 0)));
        auto* next_i = b.CreateAdd(i_phi, b.getInt32(1));
        i_phi->addIncoming(next_i, loop);
        cnt_phi->addIncoming(next_cnt, loop);
        sum_phi->addIncoming(next_sum, loop);
        b.CreateCondBr(b.CreateICmpULT(next_i, n_arg), loop, exit);

        b.SetInsertPoint(exit);
        auto* final_cnt = b.CreatePHI(i64, 2);
        auto* final_sum = b.CreatePHI(i128, 2);
        final_cnt->addIncoming(b.getInt64(0), entry);
        final_cnt->addIncoming(next_cnt, loop);
        final_sum->addIncoming(llvm::ConstantInt::get(i128, 0), entry);
        final_sum->addIncoming(next_sum, loop);
        b.CreateStore(b.CreateTrunc(final_sum, i64), sum_lo_p);
        b.CreateStore(
            b.CreateTrunc(
                b.CreateLShr(final_sum, llvm::ConstantInt::get(i128, 64)), i64),
            sum_hi_p);
        b.CreateRet(final_cnt);

        return CompileKernelOwner(std::move(mod), std::move(ctx),
                                  "pax_univ_i64_fs");
      });
}

KernelLease<UniversalIntMaskFn> GetUniversalIntMaskKernel(bool and_mode,
                                                          double* compile_ms) {
  const uint64_t key = MakeUniversalKernelKey(
      UniversalKernelKind::kUniversalIntMask, and_mode ? 1U : 0U);
  return LookupUniversalKernelLease<UniversalIntMaskFn>(
      key, compile_ms, [and_mode]() {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_univ_i64_mask", *ctx);
        llvm::IRBuilder<> b(*ctx);
        auto* i1 = llvm::Type::getInt1Ty(*ctx);
        auto* i8 = llvm::Type::getInt8Ty(*ctx);
        auto* i32 = llvm::Type::getInt32Ty(*ctx);
        auto* i64 = llvm::Type::getInt64Ty(*ctx);
        auto* ptr = llvm::PointerType::get(*ctx, 0);
        auto* fn = llvm::Function::Create(
            llvm::FunctionType::get(
                i32, {ptr, ptr, i64, i32, i32, i32, i64, i64, ptr}, false),
            llvm::Function::ExternalLinkage, "pax_univ_i64_mask", mod.get());
        auto* dec_fn = fn->getArg(0);
        auto* reg_p = fn->getArg(1);
        auto* rlen = fn->getArg(2);
        auto* sch = fn->getArg(3);
        auto* prm = fn->getArg(4);
        auto* n_arg = fn->getArg(5);
        auto* lo_arg = fn->getArg(6);
        auto* hi_arg = fn->getArg(7);
        auto* mask_p = fn->getArg(8);

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* wloop = llvm::BasicBlock::Create(*ctx, "wloop", fn);
        auto* bloop = llvm::BasicBlock::Create(*ctx, "bloop", fn);
        auto* wstore = llvm::BasicBlock::Create(*ctx, "wstore", fn);
        auto* exit = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        auto* buf =
            b.CreateAlloca(llvm::ArrayType::get(i64, 1024), nullptr, "l1_buf");
        buf->setAlignment(llvm::Align(32));
        auto* dec_ty =
            llvm::FunctionType::get(i1, {ptr, i64, i8, i32, i32, ptr}, false);
        auto* dec_ok = b.CreateCall(
            dec_ty, dec_fn,
            {reg_p, rlen, b.CreateTrunc(sch, i8), prm, n_arg, buf});
        auto* nwords = b.CreateLShr(b.CreateAdd(n_arg, b.getInt32(63)), 6);
        auto* dec_fail = llvm::BasicBlock::Create(*ctx, "dec.fail", fn);
        auto* go = b.CreateAnd(dec_ok, b.CreateICmpNE(nwords, b.getInt32(0)));
        b.CreateCondBr(go, wloop, dec_fail);

        b.SetInsertPoint(dec_fail);
        auto* fail_bytes = b.CreateShl(b.CreateZExt(nwords, i64), 3);
        b.CreateMemSet(mask_p, b.getInt8(0), fail_bytes, llvm::MaybeAlign(8));
        b.CreateBr(exit);

        b.SetInsertPoint(wloop);
        auto* wi = b.CreatePHI(i32, 2);
        auto* alive = b.CreatePHI(i32, 2);
        wi->addIncoming(b.getInt32(0), entry);
        alive->addIncoming(b.getInt32(0), entry);
        auto* base_r = b.CreateShl(wi, 6);
        auto* rem = b.CreateSub(n_arg, base_r);
        auto* wlen = b.CreateSelect(b.CreateICmpUGT(rem, b.getInt32(64)),
                                    b.getInt32(64), rem);
        b.CreateBr(bloop);

        b.SetInsertPoint(bloop);
        auto* bi = b.CreatePHI(i32, 2);
        auto* word = b.CreatePHI(i64, 2);
        bi->addIncoming(b.getInt32(0), wloop);
        word->addIncoming(b.getInt64(0), wloop);
        auto* r_idx = b.CreateZExt(b.CreateAdd(base_r, bi), i64);
        auto* val = b.CreateLoad(i64, b.CreateGEP(i64, buf, r_idx));
        auto* ok = b.CreateAnd(b.CreateICmpSGE(val, lo_arg),
                               b.CreateICmpSLE(val, hi_arg));
        auto* bit = b.CreateShl(b.CreateZExt(ok, i64), b.CreateZExt(bi, i64));
        auto* next_word = b.CreateOr(word, bit);
        auto* next_bi = b.CreateAdd(bi, b.getInt32(1));
        bi->addIncoming(next_bi, bloop);
        word->addIncoming(next_word, bloop);
        b.CreateCondBr(b.CreateICmpULT(next_bi, wlen), bloop, wstore);

        b.SetInsertPoint(wstore);
        auto* mp = b.CreateGEP(i64, mask_p, b.CreateZExt(wi, i64));
        llvm::Value* out_w = next_word;
        if (and_mode) {
          out_w = b.CreateAnd(b.CreateLoad(i64, mp), next_word);
        }
        b.CreateStore(out_w, mp);
        auto* ctpop = IntrinsicDecl(mod.get(), llvm::Intrinsic::ctpop, {i64});
        auto* pop = b.CreateTrunc(b.CreateCall(ctpop, {out_w}), i32);
        auto* next_alive = b.CreateAdd(alive, pop);
        auto* next_wi = b.CreateAdd(wi, b.getInt32(1));
        wi->addIncoming(next_wi, wstore);
        alive->addIncoming(next_alive, wstore);
        b.CreateCondBr(b.CreateICmpULT(next_wi, nwords), wloop, exit);

        b.SetInsertPoint(exit);
        auto* res = b.CreatePHI(i32, 2);
        res->addIncoming(b.getInt32(0), dec_fail);
        res->addIncoming(next_alive, wstore);
        b.CreateRet(res);

        return CompileKernelOwner(std::move(mod), std::move(ctx),
                                  "pax_univ_i64_mask");
      });
}

KernelLease<UniversalDoubleFilterSumFn> GetUniversalDoubleFilterSumKernel(
    bool has_lo, bool lo_inc, bool has_hi, bool hi_inc, double* compile_ms) {
  const uint64_t key =
      MakeUniversalKernelKey(UniversalKernelKind::kUniversalDoubleFilterSum,
                             (has_lo ? 8U : 0U) | (lo_inc ? 4U : 0U) |
                                 (has_hi ? 2U : 0U) | (hi_inc ? 1U : 0U));
  return LookupUniversalKernelLease<UniversalDoubleFilterSumFn>(
      key, compile_ms, [has_lo, lo_inc, has_hi, hi_inc]() {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_univ_f64_fs", *ctx);
        llvm::IRBuilder<> b(*ctx);
        auto* i1 = llvm::Type::getInt1Ty(*ctx);
        auto* i8 = llvm::Type::getInt8Ty(*ctx);
        auto* i32 = llvm::Type::getInt32Ty(*ctx);
        auto* i64 = llvm::Type::getInt64Ty(*ctx);
        auto* f64 = llvm::Type::getDoubleTy(*ctx);
        auto* ptr = llvm::PointerType::get(*ctx, 0);
        auto* fn = llvm::Function::Create(
            llvm::FunctionType::get(
                i64, {ptr, ptr, i64, i32, i32, i32, f64, f64, ptr}, false),
            llvm::Function::ExternalLinkage, "pax_univ_f64_fs", mod.get());
        auto* dec_fn = fn->getArg(0);
        auto* reg_p = fn->getArg(1);
        auto* rlen = fn->getArg(2);
        auto* sch = fn->getArg(3);
        auto* prm = fn->getArg(4);
        auto* n_arg = fn->getArg(5);
        auto* lo_arg = fn->getArg(6);
        auto* hi_arg = fn->getArg(7);
        auto* sum_p = fn->getArg(8);

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* loop = llvm::BasicBlock::Create(*ctx, "loop", fn);
        auto* exit = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        auto* buf =
            b.CreateAlloca(llvm::ArrayType::get(i64, 1024), nullptr, "l1_f64");
        buf->setAlignment(llvm::Align(32));
        auto* dec_ty =
            llvm::FunctionType::get(i1, {ptr, i64, i8, i32, i32, ptr}, false);
        auto* dec_ok = b.CreateCall(
            dec_ty, dec_fn,
            {reg_p, rlen, b.CreateTrunc(sch, i8), prm, n_arg, buf});
        auto* go = b.CreateAnd(dec_ok, b.CreateICmpNE(n_arg, b.getInt32(0)));
        b.CreateCondBr(go, loop, exit);

        b.SetInsertPoint(loop);
        auto* i_phi = b.CreatePHI(i32, 2);
        auto* cnt_phi = b.CreatePHI(i64, 2);
        auto* sum_phi = b.CreatePHI(f64, 2);
        i_phi->addIncoming(b.getInt32(0), entry);
        cnt_phi->addIncoming(b.getInt64(0), entry);
        sum_phi->addIncoming(llvm::ConstantFP::get(f64, 0.0), entry);

        auto* bits =
            b.CreateLoad(i64, b.CreateGEP(i64, buf, b.CreateZExt(i_phi, i64)));
        auto* val = b.CreateBitCast(bits, f64);
        llvm::Value* ok = b.getInt1(true);
        if (has_lo) {
          auto* lo_ok = lo_inc ? b.CreateFCmpOGE(val, lo_arg)
                               : b.CreateFCmpOGT(val, lo_arg);
          ok = b.CreateAnd(ok, lo_ok);
        }
        if (has_hi) {
          auto* hi_ok = hi_inc ? b.CreateFCmpOLE(val, hi_arg)
                               : b.CreateFCmpOLT(val, hi_arg);
          ok = b.CreateAnd(ok, hi_ok);
        }
        auto* next_cnt = b.CreateAdd(cnt_phi, b.CreateZExt(ok, i64));
        auto* next_sum = b.CreateFAdd(
            sum_phi, b.CreateSelect(ok, val, llvm::ConstantFP::get(f64, 0.0)));
        auto* next_i = b.CreateAdd(i_phi, b.getInt32(1));
        i_phi->addIncoming(next_i, loop);
        cnt_phi->addIncoming(next_cnt, loop);
        sum_phi->addIncoming(next_sum, loop);
        b.CreateCondBr(b.CreateICmpULT(next_i, n_arg), loop, exit);

        b.SetInsertPoint(exit);
        auto* final_cnt = b.CreatePHI(i64, 2);
        auto* final_sum = b.CreatePHI(f64, 2);
        final_cnt->addIncoming(b.getInt64(0), entry);
        final_cnt->addIncoming(next_cnt, loop);
        final_sum->addIncoming(llvm::ConstantFP::get(f64, 0.0), entry);
        final_sum->addIncoming(next_sum, loop);
        b.CreateStore(final_sum, sum_p);
        b.CreateRet(final_cnt);

        return CompileKernelOwner(std::move(mod), std::move(ctx),
                                  "pax_univ_f64_fs");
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
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_univ_f64_mask", *ctx);
        llvm::IRBuilder<> b(*ctx);
        auto* i1 = llvm::Type::getInt1Ty(*ctx);
        auto* i8 = llvm::Type::getInt8Ty(*ctx);
        auto* i32 = llvm::Type::getInt32Ty(*ctx);
        auto* i64 = llvm::Type::getInt64Ty(*ctx);
        auto* f64 = llvm::Type::getDoubleTy(*ctx);
        auto* ptr = llvm::PointerType::get(*ctx, 0);
        auto* fn = llvm::Function::Create(
            llvm::FunctionType::get(
                i32, {ptr, ptr, i64, i32, i32, i32, f64, f64, ptr}, false),
            llvm::Function::ExternalLinkage, "pax_univ_f64_mask", mod.get());
        auto* dec_fn = fn->getArg(0);
        auto* reg_p = fn->getArg(1);
        auto* rlen = fn->getArg(2);
        auto* sch = fn->getArg(3);
        auto* prm = fn->getArg(4);
        auto* n_arg = fn->getArg(5);
        auto* lo_arg = fn->getArg(6);
        auto* hi_arg = fn->getArg(7);
        auto* mask_p = fn->getArg(8);

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* wloop = llvm::BasicBlock::Create(*ctx, "wloop", fn);
        auto* bloop = llvm::BasicBlock::Create(*ctx, "bloop", fn);
        auto* wstore = llvm::BasicBlock::Create(*ctx, "wstore", fn);
        auto* exit = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        auto* buf =
            b.CreateAlloca(llvm::ArrayType::get(i64, 1024), nullptr, "l1_f64");
        buf->setAlignment(llvm::Align(32));
        auto* dec_ty =
            llvm::FunctionType::get(i1, {ptr, i64, i8, i32, i32, ptr}, false);
        auto* dec_ok = b.CreateCall(
            dec_ty, dec_fn,
            {reg_p, rlen, b.CreateTrunc(sch, i8), prm, n_arg, buf});
        auto* nwords = b.CreateLShr(b.CreateAdd(n_arg, b.getInt32(63)), 6);
        auto* dec_fail = llvm::BasicBlock::Create(*ctx, "dec.fail", fn);
        auto* go = b.CreateAnd(dec_ok, b.CreateICmpNE(nwords, b.getInt32(0)));
        b.CreateCondBr(go, wloop, dec_fail);

        b.SetInsertPoint(dec_fail);
        auto* fail_bytes = b.CreateShl(b.CreateZExt(nwords, i64), 3);
        b.CreateMemSet(mask_p, b.getInt8(0), fail_bytes, llvm::MaybeAlign(8));
        b.CreateBr(exit);

        b.SetInsertPoint(wloop);
        auto* wi = b.CreatePHI(i32, 2);
        auto* alive = b.CreatePHI(i32, 2);
        wi->addIncoming(b.getInt32(0), entry);
        alive->addIncoming(b.getInt32(0), entry);
        auto* base_r = b.CreateShl(wi, 6);
        auto* rem = b.CreateSub(n_arg, base_r);
        auto* wlen = b.CreateSelect(b.CreateICmpUGT(rem, b.getInt32(64)),
                                    b.getInt32(64), rem);
        b.CreateBr(bloop);

        b.SetInsertPoint(bloop);
        auto* bi = b.CreatePHI(i32, 2);
        auto* word = b.CreatePHI(i64, 2);
        bi->addIncoming(b.getInt32(0), wloop);
        word->addIncoming(b.getInt64(0), wloop);
        auto* r_idx = b.CreateZExt(b.CreateAdd(base_r, bi), i64);
        auto* bits = b.CreateLoad(i64, b.CreateGEP(i64, buf, r_idx));
        auto* val = b.CreateBitCast(bits, f64);
        llvm::Value* ok = b.getInt1(true);
        if (has_lo) {
          auto* lo_ok = lo_inc ? b.CreateFCmpOGE(val, lo_arg)
                               : b.CreateFCmpOGT(val, lo_arg);
          ok = b.CreateAnd(ok, lo_ok);
        }
        if (has_hi) {
          auto* hi_ok = hi_inc ? b.CreateFCmpOLE(val, hi_arg)
                               : b.CreateFCmpOLT(val, hi_arg);
          ok = b.CreateAnd(ok, hi_ok);
        }
        auto* bit = b.CreateShl(b.CreateZExt(ok, i64), b.CreateZExt(bi, i64));
        auto* next_word = b.CreateOr(word, bit);
        auto* next_bi = b.CreateAdd(bi, b.getInt32(1));
        bi->addIncoming(next_bi, bloop);
        word->addIncoming(next_word, bloop);
        b.CreateCondBr(b.CreateICmpULT(next_bi, wlen), bloop, wstore);

        b.SetInsertPoint(wstore);
        auto* mp = b.CreateGEP(i64, mask_p, b.CreateZExt(wi, i64));
        llvm::Value* out_w = next_word;
        if (and_mode) {
          out_w = b.CreateAnd(b.CreateLoad(i64, mp), next_word);
        }
        b.CreateStore(out_w, mp);
        auto* ctpop = IntrinsicDecl(mod.get(), llvm::Intrinsic::ctpop, {i64});
        auto* pop = b.CreateTrunc(b.CreateCall(ctpop, {out_w}), i32);
        auto* next_alive = b.CreateAdd(alive, pop);
        auto* next_wi = b.CreateAdd(wi, b.getInt32(1));
        wi->addIncoming(next_wi, wstore);
        alive->addIncoming(next_alive, wstore);
        b.CreateCondBr(b.CreateICmpULT(next_wi, nwords), wloop, exit);

        b.SetInsertPoint(exit);
        auto* res = b.CreatePHI(i32, 2);
        res->addIncoming(b.getInt32(0), dec_fail);
        res->addIncoming(next_alive, wstore);
        b.CreateRet(res);

        return CompileKernelOwner(std::move(mod), std::move(ctx),
                                  "pax_univ_f64_mask");
      });
}

KernelLease<UniversalVarcharInMaskFn> GetUniversalVarcharInMaskKernel(
    bool and_mode, double* compile_ms) {
  const uint64_t key = MakeUniversalKernelKey(
      UniversalKernelKind::kUniversalVarcharInMask, and_mode ? 1U : 0U);
  return LookupUniversalKernelLease<UniversalVarcharInMaskFn>(
      key, compile_ms, [and_mode]() {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_univ_vc_mask", *ctx);
        llvm::IRBuilder<> b(*ctx);
        auto* i1 = llvm::Type::getInt1Ty(*ctx);
        auto* i8 = llvm::Type::getInt8Ty(*ctx);
        auto* i32 = llvm::Type::getInt32Ty(*ctx);
        auto* i64 = llvm::Type::getInt64Ty(*ctx);
        auto* ptr = llvm::PointerType::get(*ctx, 0);
        auto* fn = llvm::Function::Create(
            llvm::FunctionType::get(
                i32, {ptr, ptr, i64, i32, i32, i32, ptr, i64, ptr, ptr}, false),
            llvm::Function::ExternalLinkage, "pax_univ_vc_mask", mod.get());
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

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        b.SetInsertPoint(entry);
        auto* alive_slot = b.CreateAlloca(i32, nullptr, "alive");
        b.CreateStore(b.getInt32(0), alive_slot);
        auto* m_ty = llvm::FunctionType::get(
            i1, {ptr, i64, i8, i32, i32, ptr, i64, i1, ptr, ptr, ptr}, false);
        auto* ok = b.CreateCall(
            m_ty, m_fn,
            {reg_p, rlen, b.CreateTrunc(sch, i8), prm, n_arg, needles, nneed,
             b.getInt1(and_mode), mask_p, alive_slot, decomp_bytes_p});
        auto* ok_bb = llvm::BasicBlock::Create(*ctx, "ok", fn);
        auto* fail_bb = llvm::BasicBlock::Create(*ctx, "fail", fn);
        b.CreateCondBr(ok, ok_bb, fail_bb);

        b.SetInsertPoint(ok_bb);
        auto* alive_val = b.CreateLoad(i32, alive_slot);
        b.CreateRet(alive_val);

        b.SetInsertPoint(fail_bb);
        auto* nwords = b.CreateLShr(b.CreateAdd(n_arg, b.getInt32(63)), 6);
        auto* fail_bytes = b.CreateShl(b.CreateZExt(nwords, i64), 3);
        b.CreateMemSet(mask_p, b.getInt8(0), fail_bytes, llvm::MaybeAlign(8));
        b.CreateRet(b.getInt32(0));

        return CompileKernelOwner(std::move(mod), std::move(ctx),
                                  "pax_univ_vc_mask");
      });
}

#endif  // TINYLAMB_HAS_LLVM

// Apply a single INT64 range predicate to `mask_words` for row group `g`.
// Returns surviving row count (0 means the whole RG is pruned).
uint32_t EvalIntPredToMask(const PaxChunk& chunk, uint32_t g,
                           const PaxIntRangePred& pred, const ClosedRange& r,
                           bool and_mode, uint64_t* mask_words,
                           PaxJitStats* stats,
                           std::vector<int64_t>* fallback_buf) {
  const uint32_t n = chunk.GetFooter().row_counts[g];
  const uint32_t nwords = (n + 63) / 64;
  if (r.empty) {
    std::memset(mask_words, 0, nwords * sizeof(uint64_t));
    return 0;
  }
  const int zm = ClassifyZoneMap(chunk, g, pred.col, r);
  if (zm == 0) {
    std::memset(mask_words, 0, nwords * sizeof(uint64_t));
    return 0;
  }
  if (zm == 1) {
    if (!and_mode) {
      for (uint32_t w = 0; w < nwords; ++w) {
        const uint32_t rem = n - (w * 64);
        mask_words[w] = (rem >= 64) ? ~0ULL : ((uint64_t{1} << rem) - 1ULL);
      }
      return n;
    }
    return PopcountMaskWords(mask_words, nwords);
  }

  bool null_truncated = false;
  const uint8_t* null_bmp =
      chunk.CellHasNull(g, pred.col)
          ? chunk.CellNullBits(g, pred.col, &null_truncated)
          : nullptr;
  auto finish_mask = [&](uint32_t alive) noexcept -> uint32_t {
    if (null_bmp != nullptr && alive > 0U) {
      return ApplyCellNonNullMask(n, null_bmp, mask_words);
    }
    return alive;
  };

#ifdef TINYLAMB_HAS_LLVM
  if (!null_truncated) {
    const RegionSlice reg = GetRegionSlice(chunk, g, pred.col);
    if (reg.scheme == PaxChunk::Scheme::kConst && reg.Size() >= 8) {
      const auto v = static_cast<int64_t>(ReadBE64(reg.begin));
      const bool ok = (v >= r.lo && v <= r.hi);
      if (!ok) {
        std::memset(mask_words, 0, nwords * sizeof(uint64_t));
        return 0;
      }
      if (!and_mode) {
        for (uint32_t w = 0; w < nwords; ++w) {
          const uint32_t rem = n - (w * 64);
          mask_words[w] = (rem >= 64) ? ~0ULL : ((uint64_t{1} << rem) - 1ULL);
        }
        return finish_mask(n);
      }
      return finish_mask(PopcountMaskWords(mask_words, nwords));
    }

    if (reg.scheme == PaxChunk::Scheme::kBitWeave && reg.Size() >= 9) {
      const auto base = static_cast<int64_t>(ReadBE64(reg.begin));
      const uint32_t w = static_cast<uint8_t>(reg.begin[8]);
      if (w >= 1 && w <= 56) {
        const uint64_t max_off = (uint64_t{1} << w) - 1ULL;
        uint64_t u_lo = 0, u_hi = 0;
        const int proj = ProjectRangeToOffset(r, base, max_off, &u_lo, &u_hi);
        if (proj == 0) {
          std::memset(mask_words, 0, nwords * sizeof(uint64_t));
          return 0;
        }
        if (proj == 1) {
          if (!and_mode) {
            for (uint32_t wi = 0; wi < nwords; ++wi) {
              const uint32_t rem = n - (wi * 64);
              mask_words[wi] =
                  (rem >= 64) ? ~0ULL : ((uint64_t{1} << rem) - 1ULL);
            }
            return finish_mask(n);
          }
          return finish_mask(PopcountMaskWords(mask_words, nwords));
        }
        if (proj == 2) {
          if (auto fn =
                  GetBitWeaveMaskKernel(w, and_mode, &stats->compile_ms)) {
            const size_t payload_bytes = reg.Size() - 9;
            const uint32_t safe_n = SafeBitUnpackCount(payload_bytes, n, w);
            return finish_mask(
                fn(reinterpret_cast<const uint8_t*>(reg.begin + 9), n, safe_n,
                   u_lo, u_hi - u_lo, mask_words));
          }
        }
      }
    }

    if ((reg.scheme == PaxChunk::Scheme::kDict ||
         reg.scheme == PaxChunk::Scheme::kOpDict)) {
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
          return 0;
        }
        if (auto fn =
                GetDict64MaskKernel(pd.cw, and_mode, &stats->compile_ms)) {
          const uint32_t safe_n = SafeBitUnpackCount(pd.codes_bytes, n, pd.cw);
          return finish_mask(fn(pd.codes, n, safe_n, pass_mask, mask_words));
        }
      }
    }

    if (reg.scheme == PaxChunk::Scheme::kPlain &&
        reg.Size() >= static_cast<size_t>(n) * 8) {
      if (auto fn = GetPlainMaskKernel(and_mode, &stats->compile_ms)) {
        return finish_mask(fn(reinterpret_cast<const uint8_t*>(reg.begin), n,
                              r.lo, r.hi, mask_words));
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
        return 0;
      }
      if (proj == 1) {
        if (!and_mode) {
          for (uint32_t wi = 0; wi < nwords; ++wi) {
            const uint32_t rem = n - (wi * 64);
            mask_words[wi] =
                (rem >= 64) ? ~0ULL : ((uint64_t{1} << rem) - 1ULL);
          }
          return finish_mask(n);
        }
        return finish_mask(PopcountMaskWords(mask_words, nwords));
      }
      if (proj == 2) {
        if (auto fn =
                GetForBpMaskKernel(reg.param, and_mode, &stats->compile_ms)) {
          return finish_mask(fn(reinterpret_cast<const uint8_t*>(reg.begin + 8),
                                n, u_lo, u_hi - u_lo, mask_words));
        }
      }
    }

    if (reg.scheme == PaxChunk::Scheme::kBitmap &&
        reg.Size() >= 16 + ((static_cast<size_t>(n) + 7) / 8)) {
      const auto tval = static_cast<int64_t>(ReadBE64(reg.begin));
      const auto fval = static_cast<int64_t>(ReadBE64(reg.begin + 8));
      const bool tok = (tval >= r.lo && tval <= r.hi);
      const bool fok = (fval >= r.lo && fval <= r.hi);
      if (!tok && !fok) {
        std::memset(mask_words, 0, nwords * sizeof(uint64_t));
        return 0;
      }
      if (tok && fok) {
        if (!and_mode) {
          for (uint32_t wi = 0; wi < nwords; ++wi) {
            const uint32_t rem = n - (wi * 64);
            mask_words[wi] =
                (rem >= 64) ? ~0ULL : ((uint64_t{1} << rem) - 1ULL);
          }
          return finish_mask(n);
        }
        return finish_mask(PopcountMaskWords(mask_words, nwords));
      }
      if (auto fn = GetBitmapMaskKernel(/*invert=*/!tok, and_mode,
                                        &stats->compile_ms)) {
        return finish_mask(fn(reinterpret_cast<const uint8_t*>(reg.begin + 16),
                              n, mask_words));
      }
    }

    // Universal L1-stack LLVM ORC JIT for remaining INT64/DATE schemes.
    if (n <= PaxChunk::kRowGroupSize && reg.begin != nullptr) {
      if (auto fn = GetUniversalIntMaskKernel(and_mode, &stats->compile_ms)) {
        RecordDecompressedJit(stats, reg.scheme, PaxJitOpKind::kFilterIntMask,
                              n, static_cast<uint64_t>(n) * sizeof(int64_t),
                              /*bump_executed=*/false);
        return finish_mask(fn(&DecodePaxSubRegionNumeric, reg.begin, reg.Size(),
                              static_cast<uint32_t>(reg.scheme), reg.param, n,
                              r.lo, r.hi, mask_words));
      }
    }
  }
#endif

  // Verified fallback via PaxChunk::DecodeInt64ColumnRg.
  {
    const RegionSlice fallback_reg = GetRegionSlice(chunk, g, pred.col);
    RecordFallbackDecomp(stats, fallback_reg.scheme,
                         PaxJitOpKind::kFilterIntMask, n,
                         static_cast<uint64_t>(n) * sizeof(int64_t));
  }
  fallback_buf->resize(n);
  chunk.DecodeInt64ColumnRg(pred.col, g, fallback_buf->data());
  uint32_t alive = 0;
  for (uint32_t wi = 0; wi < nwords; ++wi) {
    const uint32_t base_r = wi * 64;
    const uint32_t wlen = std::min<uint32_t>(64, n - base_r);
    uint64_t word = 0;
    for (uint32_t bi = 0; bi < wlen; ++bi) {
      if (null_truncated && chunk.IsCellNull(g, pred.col, base_r + bi)) {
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
  return finish_mask(alive);
}

uint32_t EvalVarcharInToMask(const PaxChunk& chunk, uint32_t g,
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
  auto finish_mask = [&](uint32_t alive) noexcept -> uint32_t {
    if (null_bmp != nullptr && alive > 0U) {
      return ApplyCellNonNullMask(n, null_bmp, mask_words);
    }
    return alive;
  };

#ifdef TINYLAMB_HAS_LLVM
  if (!null_truncated) {
    const RegionSlice reg = GetRegionSlice(chunk, g, pred.col);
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
          return 0;
        }
        const uint64_t all_mask = (pd.ncodes == 64)
                                      ? ~uint64_t{0}
                                      : ((uint64_t{1} << pd.ncodes) - 1ULL);
        if (pass_mask == all_mask) {
          if (!and_mode) {
            for (uint32_t wi = 0; wi < nwords; ++wi) {
              const uint32_t rem = n - (wi * 64);
              mask_words[wi] =
                  (rem >= 64) ? ~0ULL : ((uint64_t{1} << rem) - 1ULL);
            }
            return finish_mask(n);
          }
          return finish_mask(PopcountMaskWords(mask_words, nwords));
        }
        if (auto fn =
                GetDict64MaskKernel(pd.cw, and_mode, &stats->compile_ms)) {
          const uint32_t safe_n = SafeBitUnpackCount(pd.codes_bytes, n, pd.cw);
          return finish_mask(fn(pd.codes, n, safe_n, pass_mask, mask_words));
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
          return 0;
        }
        if (!and_mode) {
          for (uint32_t wi = 0; wi < nwords; ++wi) {
            const uint32_t rem = n - (wi * 64);
            mask_words[wi] =
                (rem >= 64) ? ~0ULL : ((uint64_t{1} << rem) - 1ULL);
          }
          return finish_mask(n);
        }
        return finish_mask(PopcountMaskWords(mask_words, nwords));
      }
    }

    // Universal compressed-domain VARCHAR JIT for kPlain, kFsst, kFrontCode,
    // kDictX, kTemplate, kDStream, and >64-entry dictionaries.
    if (reg.begin != nullptr) {
      if (auto fn =
              GetUniversalVarcharInMaskKernel(and_mode, &stats->compile_ms)) {
        uint64_t decomp_bytes = 0;
        const uint32_t alive = fn(
            &MatchPaxSubRegionVarcharIn, reg.begin, reg.Size(),
            static_cast<uint32_t>(reg.scheme), reg.param, n, pred.values.data(),
            pred.values.size(), mask_words, &decomp_bytes);
        RecordDecompressedJit(stats, reg.scheme,
                              PaxJitOpKind::kFilterVarcharInMask, n,
                              decomp_bytes, /*bump_executed=*/false);
        return finish_mask(alive);
      }
    }
  }
#endif

  // Verified fallback for non-dictionary varchar schemes (e.g. kConst, kPlain,
  // kFsst, kFrontCode, kDeltaString, or >64 distinct entries).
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
      if (!v.IsNull() && v.type == ValueType::kVarChar) {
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

PaxJitColumnAggResult PaxCompressedJit::FilterCountSumColumn(
    const PaxChunk& chunk, const PaxIntRangePred& pred) {
  PaxJitColumnAggResult res;
  ScopedPaxJitQueryRecord query_rec(&res.stats);
  const auto& f = chunk.GetFooter();
  const ClosedRange r = NormalizeRange(pred);
  res.stats.rgs_total = f.row_group_count;
  if (r.empty || pred.col >= f.column_count) {
    res.stats.rgs_pruned_empty = f.row_group_count;
    return res;
  }

  std::vector<int64_t> fallback_buf;
  for (uint32_t g = 0; g < f.row_group_count; ++g) {
    const uint32_t n = f.row_counts[g];
    if (n == 0) {
      continue;
    }
    const int zm = ClassifyZoneMap(chunk, g, pred.col, r);
    if (zm == 0) {
      ++res.stats.rgs_pruned_empty;
      continue;
    }
    if (zm == 1 && f.rg_sums_present) {
      const size_t idx = (static_cast<size_t>(g) * f.column_count) + pred.col;
      res.count += n;
      res.sum += static_cast<__int128_t>(f.rg_sums[idx]);
      ++res.stats.rgs_pruned_full;
      continue;
    }

#ifdef TINYLAMB_HAS_LLVM
    if (!chunk.CellHasNull(g, pred.col)) {
      const RegionSlice reg = GetRegionSlice(chunk, g, pred.col);

      // 1) kConst: O(1) zero-loop fold
      if (reg.scheme == PaxChunk::Scheme::kConst && reg.Size() >= 8) {
        const auto v = static_cast<int64_t>(ReadBE64(reg.begin));
        if (v >= r.lo && v <= r.hi) {
          res.count += n;
          res.sum += static_cast<__int128_t>(v) * static_cast<__int128_t>(n);
        }
        ++res.stats.rgs_jit_executed;
        continue;
      }

      // 2) kArith (nexc == 0): O(1) closed-form arithmetic series fold
      if (reg.scheme == PaxChunk::Scheme::kArith && reg.param == 0 &&
          reg.Size() >= 23) {
        const auto a = static_cast<int64_t>(ReadBE64(reg.begin));
        const auto d = static_cast<int64_t>(ReadBE64(reg.begin + 8));
        if (d > 0) {
          const __int128_t last =
              static_cast<__int128_t>(a) +
              (static_cast<__int128_t>(n - 1) * static_cast<__int128_t>(d));
          if (last <=
              static_cast<__int128_t>(std::numeric_limits<int64_t>::max())) {
            __int128_t i_lo = 0;
            if (r.lo > a) {
              i_lo = (static_cast<__int128_t>(r.lo) - a + d - 1) / d;
            }
            __int128_t i_hi = static_cast<__int128_t>(n) - 1;
            if (r.hi < a) {
              i_hi = -1;
            } else if (static_cast<__int128_t>(r.hi) < last) {
              i_hi = (static_cast<__int128_t>(r.hi) - a) / d;
            }
            const __int128_t n128 = n;
            if (i_lo <= i_hi && i_hi >= 0 && i_lo < n128) {
              const __int128_t cnt = i_hi - i_lo + 1;
              const __int128_t first_v =
                  static_cast<__int128_t>(a) + (i_lo * d);
              const __int128_t last_v = static_cast<__int128_t>(a) + (i_hi * d);
              res.count += static_cast<uint64_t>(cnt);
              res.sum += cnt * (first_v + last_v) / 2;
            }
            ++res.stats.rgs_jit_executed;
            continue;
          }
        }
      }

      // 3) kBitWeave: width-specialized compressed-offset JIT
      if (reg.scheme == PaxChunk::Scheme::kBitWeave && reg.Size() >= 9) {
        const auto base = static_cast<int64_t>(ReadBE64(reg.begin));
        const uint32_t w = static_cast<uint8_t>(reg.begin[8]);
        if (w >= 1 && w <= 56) {
          const uint64_t max_off = (uint64_t{1} << w) - 1ULL;
          uint64_t u_lo = 0, u_hi = 0;
          const int proj = ProjectRangeToOffset(r, base, max_off, &u_lo, &u_hi);
          if (proj == 0) {
            ++res.stats.rgs_pruned_empty;
            continue;
          }
          if (proj == 1 && f.rg_sums_present) {
            res.count += n;
            res.sum += static_cast<__int128_t>(
                f.rg_sums[(static_cast<size_t>(g) * f.column_count) +
                          pred.col]);
            ++res.stats.rgs_pruned_full;
            continue;
          }
          if (proj == 2 &&
              (n == 0 || u_hi <= std::numeric_limits<uint64_t>::max() / n)) {
            auto k = GetBitWeaveFilterSumKernel(w, &res.stats.compile_ms);
            if (k && k->fn_ptr != nullptr) {
              const auto fn = reinterpret_cast<BitWeaveFilterSumFn>(k->fn_ptr);
              const size_t payload_bytes = reg.Size() - 9;
              const uint32_t safe_n = SafeBitUnpackCount(payload_bytes, n, w);
              uint64_t off_sum = 0;
              const uint64_t cnt =
                  fn(reinterpret_cast<const uint8_t*>(reg.begin + 9), n, safe_n,
                     u_lo, u_hi - u_lo, &off_sum);
              res.count += cnt;
              res.sum += (static_cast<__int128_t>(cnt) *
                          static_cast<__int128_t>(base)) +
                         static_cast<__int128_t>(off_sum);
              ++res.stats.rgs_jit_executed;
              continue;
            }
          }
        }
      }

      // 4) kForBp: byte-width-specialized SIMD offset JIT
      if (reg.scheme == PaxChunk::Scheme::kForBp && reg.param >= 1 &&
          reg.param <= 8 &&
          reg.Size() >= 8 + (static_cast<size_t>(n) * reg.param)) {
        const auto base = static_cast<int64_t>(ReadBE64(reg.begin));
        const uint64_t max_off =
            (reg.param == 8) ? ~0ULL
                             : ((uint64_t{1} << (8U * reg.param)) - 1ULL);
        uint64_t u_lo = 0, u_hi = 0;
        const int proj = ProjectRangeToOffset(r, base, max_off, &u_lo, &u_hi);
        if (proj == 0) {
          ++res.stats.rgs_pruned_empty;
          continue;
        }
        if (proj == 1 && f.rg_sums_present) {
          res.count += n;
          res.sum += static_cast<__int128_t>(
              f.rg_sums[(static_cast<size_t>(g) * f.column_count) + pred.col]);
          ++res.stats.rgs_pruned_full;
          continue;
        }
        if (proj == 2 &&
            (n == 0 || u_hi <= std::numeric_limits<uint64_t>::max() / n)) {
          auto k = GetForBpFilterSumKernel(reg.param, &res.stats.compile_ms);
          if (k && k->fn_ptr != nullptr) {
            const auto fn = reinterpret_cast<ForBpFilterSumFn>(k->fn_ptr);
            uint64_t off_sum = 0;
            const uint64_t cnt =
                fn(reinterpret_cast<const uint8_t*>(reg.begin + 8), n, u_lo,
                   u_hi - u_lo, &off_sum);
            res.count += cnt;
            res.sum +=
                (static_cast<__int128_t>(cnt) * static_cast<__int128_t>(base)) +
                static_cast<__int128_t>(off_sum);
            ++res.stats.rgs_jit_executed;
            continue;
          }
        }
      }

      // 5) kDict / kOpDict: code-width-specialized bitmask JIT
      if (reg.scheme == PaxChunk::Scheme::kDict ||
          reg.scheme == PaxChunk::Scheme::kOpDict) {
        const auto pd = ParseIntDict(reg);
        if (pd.valid && pd.ncodes > 0 && pd.ncodes <= 64 && pd.cw >= 1 &&
            pd.cw <= 56) {
          uint64_t pass_mask = 0;
          std::array<int64_t, 64> dict_vals{};
          for (uint16_t c = 0; c < pd.ncodes; ++c) {
            const auto v = static_cast<int64_t>(
                ReadBE64(pd.dict_be64 + (static_cast<size_t>(c) * 8)));
            dict_vals[c] = v;
            if (v >= r.lo && v <= r.hi) {
              pass_mask |= (uint64_t{1} << c);
            }
          }
          if (pass_mask == 0) {
            ++res.stats.rgs_pruned_empty;
            continue;
          }
          if (Dict64SumFitsInt64(dict_vals.data(), pd.ncodes, pass_mask, n)) {
            auto k =
                GetDict64FilterSumKernel(pd.cw, true, &res.stats.compile_ms);
            if (k && k->fn_ptr != nullptr) {
              const auto fn = reinterpret_cast<Dict64FilterSumFn>(k->fn_ptr);
              const uint32_t safe_n =
                  SafeBitUnpackCount(pd.codes_bytes, n, pd.cw);
              int64_t rg_sum = 0;
              const uint64_t cnt =
                  fn(pd.codes, n, safe_n, pass_mask, dict_vals.data(), &rg_sum);
              res.count += cnt;
              res.sum += static_cast<__int128_t>(rg_sum);
              ++res.stats.rgs_jit_executed;
              continue;
            }
          }
        }
      }

      // 6) kEliasFano: low-bit-specialized ctlz walk with monotone early exit
      if (reg.scheme == PaxChunk::Scheme::kEliasFano && reg.Size() >= 17) {
        const auto base = static_cast<int64_t>(ReadBE64(reg.begin));
        const uint64_t maxd = ReadBE64(reg.begin + 8);
        const uint32_t l = static_cast<uint8_t>(reg.begin[16]);
        if (l <= 56) {
          const uint64_t high_max = maxd >> l;
          uint64_t hlen_u64 = 0;
          uint64_t hlen_plus7 = 0;
          const size_t max_hbytes = reg.Size() - 17;
          if (!__builtin_add_overflow(static_cast<uint64_t>(n), high_max,
                                      &hlen_u64) &&
              !__builtin_add_overflow(hlen_u64, uint64_t{7}, &hlen_plus7) &&
              (hlen_plus7 / 8ULL) <= max_hbytes) {
            const auto hbytes = static_cast<size_t>(hlen_plus7 / 8ULL);
            const size_t low_off = 17 + hbytes;
            uint64_t u_lo = 0, u_hi = 0;
            const int proj = ProjectRangeToOffset(r, base, maxd, &u_lo, &u_hi);
            if (proj == 0) {
              ++res.stats.rgs_pruned_empty;
              continue;
            }
            if (proj == 1 && f.rg_sums_present) {
              res.count += n;
              res.sum += static_cast<__int128_t>(
                  f.rg_sums[(static_cast<size_t>(g) * f.column_count) +
                            pred.col]);
              ++res.stats.rgs_pruned_full;
              continue;
            }
            if (proj == 2 &&
                (n == 0 || u_hi <= std::numeric_limits<uint64_t>::max() / n)) {
              auto k = GetEliasFanoFilterSumKernel(l, &res.stats.compile_ms);
              if (k && k->fn_ptr != nullptr) {
                const auto fn =
                    reinterpret_cast<EliasFanoFilterSumFn>(k->fn_ptr);
                const size_t low_bytes = reg.Size() - low_off;
                const uint32_t safe_low_n =
                    (l == 0) ? n : SafeBitUnpackCount(low_bytes, n, l);
                uint64_t off_sum = 0;
                const uint64_t cnt =
                    fn(reinterpret_cast<const uint8_t*>(reg.begin + 17),
                       reinterpret_cast<const uint8_t*>(reg.begin + low_off), n,
                       safe_low_n, u_lo, u_hi, &off_sum);
                res.count += cnt;
                res.sum += (static_cast<__int128_t>(cnt) *
                            static_cast<__int128_t>(base)) +
                           static_cast<__int128_t>(off_sum);
                ++res.stats.rgs_jit_executed;
                continue;
              }
            }
          }
        }
      }

      // 7) kLane (nexc == 0): lane-unrolled register arithmetic (zero payload
      // reads!)
      if (reg.scheme == PaxChunk::Scheme::kLane && reg.param == 0 &&
          reg.Size() >= 40) {
        const uint32_t nd = static_cast<uint8_t>(reg.begin[0]);
        const size_t hdr = 1 + (static_cast<size_t>(nd) * 16) + 7;
        if (nd >= 2 && nd <= 16 && reg.Size() >= hdr) {
          std::array<int64_t, 16> bases{};
          std::array<int64_t, 16> steps{};
          for (uint32_t l = 0; l < nd; ++l) {
            bases[l] = static_cast<int64_t>(
                ReadBE64(reg.begin + 1 + (static_cast<size_t>(l) * 16)));
            steps[l] = static_cast<int64_t>(
                ReadBE64(reg.begin + 1 + (static_cast<size_t>(l) * 16) + 8));
          }
          if (LaneSumFitsInt64(bases.data(), steps.data(), nd, n, r.lo, r.hi)) {
            auto k = GetLaneFilterSumKernel(nd, &res.stats.compile_ms);
            if (k && k->fn_ptr != nullptr) {
              const auto fn = reinterpret_cast<LaneFilterSumFn>(k->fn_ptr);
              int64_t rg_sum = 0;
              const uint64_t cnt =
                  fn(bases.data(), steps.data(), n, r.lo, r.hi, &rg_sum);
              res.count += cnt;
              res.sum += static_cast<__int128_t>(rg_sum);
              ++res.stats.rgs_jit_executed;
              continue;
            }
          }
        }
      }

      // 8) kPlain: SIMD bswap64 filter+sum JIT
      if (reg.scheme == PaxChunk::Scheme::kPlain &&
          reg.Size() >= static_cast<size_t>(n) * 8) {
        if (auto fn = GetPlainFilterSumKernel(&res.stats.compile_ms)) {
          int64_t slo = 0, shi = 0;
          const uint64_t cnt = fn(reinterpret_cast<const uint8_t*>(reg.begin),
                                  n, r.lo, r.hi, &slo, &shi);
          res.count += cnt;
          res.sum += CombineI128(slo, shi);
          ++res.stats.rgs_jit_executed;
          continue;
        }
      }

      // 9) kRle: O(runs) direct run-length LLVM IR JIT
      if (reg.scheme == PaxChunk::Scheme::kRle && reg.Size() >= 4) {
        const uint32_t runs = ReadBE32(reg.begin);
        if (reg.Size() >= 4 + (static_cast<size_t>(runs) * 12)) {
          if (auto fn = GetRleFilterSumKernel(&res.stats.compile_ms)) {
            int64_t slo = 0, shi = 0;
            const uint64_t cnt =
                fn(reinterpret_cast<const uint8_t*>(reg.begin + 4), runs, n,
                   r.lo, r.hi, &slo, &shi);
            res.count += cnt;
            res.sum += CombineI128(slo, shi);
            ++res.stats.rgs_jit_executed;
            continue;
          }
        }
      }

      // 10) kBitmap: 64-row-per-word bitmap popcount LLVM IR JIT
      if (reg.scheme == PaxChunk::Scheme::kBitmap &&
          reg.Size() >= 16 + ((static_cast<size_t>(n) + 7) / 8)) {
        const auto tval = static_cast<int64_t>(ReadBE64(reg.begin));
        const auto fval = static_cast<int64_t>(ReadBE64(reg.begin + 8));
        const bool tok = (tval >= r.lo && tval <= r.hi);
        const bool fok = (fval >= r.lo && fval <= r.hi);
        if (!tok && !fok) {
          ++res.stats.rgs_pruned_empty;
          continue;
        }
        if (auto fn = GetBitmapMaskKernel(/*invert=*/!tok, /*and_mode=*/false,
                                          &res.stats.compile_ms)) {
          alignas(64) std::array<uint64_t, 16> tmp_mask{};
          const uint32_t tcnt =
              fn(reinterpret_cast<const uint8_t*>(reg.begin + 16), n,
                 tmp_mask.data());
          if (tok && fok) {
            res.count += n;
            res.sum += (static_cast<__int128_t>(tcnt) * tval) +
                       (static_cast<__int128_t>(n - tcnt) * fval);
          } else {
            res.count += tcnt;
            res.sum += static_cast<__int128_t>(tcnt) * (tok ? tval : fval);
          }
          ++res.stats.rgs_jit_executed;
          continue;
        }
      }

      // 11) kRleDict / kOpRle: O(runs) dictionary-RLE LLVM IR JIT
      if ((reg.scheme == PaxChunk::Scheme::kRleDict ||
           reg.scheme == PaxChunk::Scheme::kOpRle) &&
          reg.Size() >= 2) {
        const uint16_t d = ReadBE16(reg.begin);
        const uint32_t cb =
            d > 0 ? static_cast<uint32_t>((BitsNeeded(d - 1) + 7) / 8) : 0;
        const size_t runs_off = 2 + (static_cast<size_t>(d) * 8);
        if (d > 0 && (cb == 1 || cb == 2) && reg.Size() >= runs_off + 4) {
          const uint32_t runs = ReadBE32(reg.begin + runs_off);
          if (reg.Size() >=
              runs_off + 4 + (static_cast<size_t>(runs) * (cb + 4))) {
            std::vector<uint8_t> pass_tbl(d, 0);
            std::vector<int64_t> dict_vals(d, 0);
            bool any_pass = false;
            for (uint16_t c = 0; c < d; ++c) {
              const auto v = static_cast<int64_t>(
                  ReadBE64(reg.begin + 2 + (static_cast<size_t>(c) * 8)));
              dict_vals[c] = v;
              if (v >= r.lo && v <= r.hi) {
                pass_tbl[c] = 1;
                any_pass = true;
              }
            }
            if (!any_pass) {
              ++res.stats.rgs_pruned_empty;
              continue;
            }
            if (auto fn =
                    GetRleDictFilterSumKernel(cb, &res.stats.compile_ms)) {
              int64_t slo = 0, shi = 0;
              const uint64_t cnt =
                  fn(reinterpret_cast<const uint8_t*>(reg.begin + runs_off + 4),
                     runs, n, d, pass_tbl.data(), dict_vals.data(), &slo, &shi);
              res.count += cnt;
              res.sum += CombineI128(slo, shi);
              ++res.stats.rgs_jit_executed;
              continue;
            }
          }
        }
      }

      // 12) Universal L1-stack LLVM ORC JIT for remaining INT64 schemes
      if (n <= PaxChunk::kRowGroupSize && reg.begin != nullptr) {
        if (auto fn = GetUniversalIntFilterSumKernel(&res.stats.compile_ms)) {
          int64_t slo = 0, shi = 0;
          const uint64_t cnt = fn(&DecodePaxSubRegionNumeric, reg.begin,
                                  reg.Size(), static_cast<uint32_t>(reg.scheme),
                                  reg.param, n, r.lo, r.hi, &slo, &shi);
          res.count += cnt;
          res.sum += CombineI128(slo, shi);
          RecordDecompressedJit(&res.stats, reg.scheme,
                                PaxJitOpKind::kFilterCountSumInt, n,
                                static_cast<uint64_t>(n) * sizeof(int64_t));
          continue;
        }
      }
    } else {
      bool null_truncated = false;
      const uint8_t* null_bmp =
          chunk.CellNullBits(g, pred.col, &null_truncated);
      if (!null_truncated && null_bmp != nullptr) {
        alignas(64) std::array<uint64_t, 16> stack_mask{};
        std::vector<uint64_t> heap_mask;
        uint64_t* mask_ptr = stack_mask.data();
        const uint32_t nwords = (n + 63U) / 64U;
        if (nwords > stack_mask.size()) {
          heap_mask.resize(nwords, 0);
          mask_ptr = heap_mask.data();
        }
        const uint32_t alive =
            EvalIntPredToMask(chunk, g, pred, r, /*and_mode=*/false, mask_ptr,
                              &res.stats, &fallback_buf);
        if (alive == 0U) {
          ++res.stats.rgs_pruned_empty;
          continue;
        }
        const RegionSlice reg = GetRegionSlice(chunk, g, pred.col);
        CompressedColDesc d0{};
        std::array<int64_t, 64> dict0{};
        if (PrepareCompressedCol(reg, &d0, &dict0)) {
          const CompressedColDesc dummy_d1{};
          const bool use_i64 =
              MonoAggFitsInt64(/*mode=*/0, n, d0, dummy_d1, 1, 0);
          auto k = GetCompressedMonoAggKernel(
              /*mode=*/0, d0.kind, d0.width, ColReadKind::kConst, 0,
              /*all_inside=*/false, use_i64, &res.stats.compile_ms);
          if (k && k->fn_ptr != nullptr) {
            const auto fn = reinterpret_cast<SparseMonoAggFn>(k->fn_ptr);
            int64_t slo = 0, shi = 0;
            fn(mask_ptr, n, d0.payload, d0.base, d0.safe_n, d0.dict_vals,
               nullptr, 0, 0, nullptr, 1, 0, &slo, &shi);
            res.count += alive;
            res.sum += CombineI128(slo, shi);
            ++res.stats.rgs_jit_executed;
            continue;
          }
        }
        fallback_buf.resize(n);
        chunk.DecodeInt64ColumnRg(pred.col, g, fallback_buf.data());
        res.count += alive;
        for (uint32_t wi = 0; wi < nwords; ++wi) {
          uint64_t w = mask_ptr[wi];
          while (w != 0U) {
            const auto bi = static_cast<uint32_t>(std::countr_zero(w));
            w &= w - 1U;
            res.sum += static_cast<__int128_t>(fallback_buf[(wi * 64U) + bi]);
          }
        }
        RecordDecompressedJit(&res.stats, reg.scheme,
                              PaxJitOpKind::kFilterCountSumInt, n,
                              static_cast<uint64_t>(n) * sizeof(int64_t));
        continue;
      }
    }
#endif

    // Verified fallback
    bool null_truncated = false;
    const uint8_t* null_bmp =
        chunk.CellHasNull(g, pred.col)
            ? chunk.CellNullBits(g, pred.col, &null_truncated)
            : nullptr;
    RecordFallbackDecomp(&res.stats, GetRegionSlice(chunk, g, pred.col).scheme,
                         PaxJitOpKind::kFilterCountSumInt, n,
                         static_cast<uint64_t>(n) * sizeof(int64_t));
    fallback_buf.resize(n);
    chunk.DecodeInt64ColumnRg(pred.col, g, fallback_buf.data());
    for (uint32_t i = 0; i < n; ++i) {
      if (null_bmp != nullptr &&
          ((static_cast<unsigned>(null_bmp[i >> 3U]) >> (7U - (i & 7U))) &
           1U) != 0U) {
        continue;
      }
      if (null_truncated && chunk.IsCellNull(g, pred.col, i)) {
        continue;
      }
      const int64_t v = fallback_buf[i];
      if (v >= r.lo && v <= r.hi) {
        ++res.count;
        res.sum += static_cast<__int128_t>(v);
      }
    }
  }
  return res;
}

PaxJitColumnAggResult PaxCompressedJit::FilterCountVarcharIn(
    const PaxChunk& chunk, const PaxVarcharInPred& pred) {
  PaxJitColumnAggResult res;
  ScopedPaxJitQueryRecord query_rec(&res.stats);
  const auto& f = chunk.GetFooter();
  res.stats.rgs_total = f.row_group_count;
  if (pred.values.empty() || pred.col >= f.column_count) {
    res.stats.rgs_pruned_empty = f.row_group_count;
    return res;
  }

  for (uint32_t g = 0; g < f.row_group_count; ++g) {
    const uint32_t n = f.row_counts[g];
    if (n == 0) {
      continue;
    }

#ifdef TINYLAMB_HAS_LLVM
    bool null_truncated = false;
    const uint8_t* null_bmp =
        chunk.CellHasNull(g, pred.col)
            ? chunk.CellNullBits(g, pred.col, &null_truncated)
            : nullptr;
    if (!null_truncated) {
      const RegionSlice reg = GetRegionSlice(chunk, g, pred.col);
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
            ++res.stats.rgs_pruned_empty;
            continue;
          }
          if (null_bmp == nullptr) {
            auto k =
                GetDict64FilterSumKernel(pd.cw, false, &res.stats.compile_ms);
            if (k && k->fn_ptr != nullptr) {
              const auto fn = reinterpret_cast<Dict64FilterSumFn>(k->fn_ptr);
              const uint32_t safe_n =
                  SafeBitUnpackCount(pd.codes_bytes, n, pd.cw);
              int64_t dummy = 0;
              res.count += fn(pd.codes, n, safe_n, pass_mask, nullptr, &dummy);
              ++res.stats.rgs_jit_executed;
              continue;
            }
          } else {
            const uint64_t all_mask = (pd.ncodes == 64)
                                          ? ~uint64_t{0}
                                          : ((uint64_t{1} << pd.ncodes) - 1ULL);
            if (pass_mask == all_mask) {
              res.count += CountCellNonNullRows(n, null_bmp);
              ++res.stats.rgs_jit_executed;
              continue;
            }
            if (auto fn = GetDict64MaskKernel(pd.cw, /*and_mode=*/false,
                                              &res.stats.compile_ms)) {
              alignas(64) std::array<uint64_t, 16> stack_mask{};
              std::vector<uint64_t> heap_mask;
              uint64_t* mask_ptr = stack_mask.data();
              const uint32_t nwords = (n + 63U) / 64U;
              if (nwords > stack_mask.size()) {
                heap_mask.resize(nwords, 0);
                mask_ptr = heap_mask.data();
              }
              const uint32_t safe_n =
                  SafeBitUnpackCount(pd.codes_bytes, n, pd.cw);
              const uint32_t raw_alive =
                  fn(pd.codes, n, safe_n, pass_mask, mask_ptr);
              res.count += (raw_alive > 0U)
                               ? ApplyCellNonNullMask(n, null_bmp, mask_ptr)
                               : 0U;
              ++res.stats.rgs_jit_executed;
              continue;
            }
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
          if (hit) {
            res.count +=
                (null_bmp != nullptr) ? CountCellNonNullRows(n, null_bmp) : n;
          }
          ++res.stats.rgs_jit_executed;
          continue;
        }
      }
      if (n <= PaxChunk::kRowGroupSize && reg.begin != nullptr) {
        if (auto fn = GetUniversalVarcharInMaskKernel(/*and_mode=*/false,
                                                      &res.stats.compile_ms)) {
          alignas(64) std::array<uint64_t, 16> tmp_mask{};
          uint64_t decomp_bytes = 0;
          uint32_t alive =
              fn(&MatchPaxSubRegionVarcharIn, reg.begin, reg.Size(),
                 static_cast<uint32_t>(reg.scheme), reg.param, n,
                 pred.values.data(), pred.values.size(), tmp_mask.data(),
                 &decomp_bytes);
          if (null_bmp != nullptr && alive > 0U) {
            alive = ApplyCellNonNullMask(n, null_bmp, tmp_mask.data());
          }
          res.count += alive;
          RecordDecompressedJit(&res.stats, reg.scheme,
                                PaxJitOpKind::kFilterVarcharInMask, n,
                                decomp_bytes);
          continue;
        }
      }
    }
#endif
    ++res.stats.rgs_fallback;
    for (uint32_t i = 0; i < n; ++i) {
      const Value v = chunk.ReadVarcharCellRg(pred.col, g, i);
      if (!v.IsNull() && v.type == ValueType::kVarChar) {
        for (const auto& target : pred.values) {
          if (v.value.varchar_value == target) {
            ++res.count;
            break;
          }
        }
      }
    }
  }
  return res;
}

PaxJitAggResult PaxCompressedJit::FusedFilterAggregate(
    const PaxChunk& chunk, std::span<const PaxIntRangePred> int_preds,
    std::span<const PaxVarcharInPred> str_preds,
    std::span<const AggTerm> terms) {
  PaxJitAggResult res;
  ScopedPaxJitQueryRecord query_rec(&res.stats);
  const auto& f = chunk.GetFooter();
  res.stats.rgs_total = f.row_group_count;

  std::vector<ClosedRange> ranges;
  ranges.reserve(int_preds.size());
  for (const auto& p : int_preds) {
    ranges.push_back(NormalizeRange(p));
    if (ranges.back().empty) {
      res.stats.rgs_pruned_empty = f.row_group_count;
      return res;
    }
  }

  // Classify term shape for direct compressed-domain JIT fusion:
  //   mode 0: single 1-col term `c0 * col0`
  //   mode 1: single 2-col term `c0 * col0 * col1` (e.g. TPC-H Q6)
  //   mode 2: two terms `c0 * col0 + c1 * col0 * col1` (e.g. TPC-H Q14)
  int fused_mode = -1;
  slot_t tcol0 = 0, tcol1 = 0;
  int64_t coeff0 = 0, coeff1 = 0;
  if (terms.size() == 1 && terms[0].cols.size() == 1) {
    fused_mode = 0;
    tcol0 = terms[0].cols[0];
    coeff0 = terms[0].coeff;
  } else if (terms.size() == 1 && terms[0].cols.size() == 2) {
    fused_mode = 1;
    tcol0 = terms[0].cols[0];
    tcol1 = terms[0].cols[1];
    coeff0 = terms[0].coeff;
  } else if (terms.size() == 2 && terms[0].cols.size() == 1 &&
             terms[1].cols.size() == 2 &&
             (terms[1].cols[0] == terms[0].cols[0] ||
              terms[1].cols[1] == terms[0].cols[0])) {
    fused_mode = 2;
    tcol0 = terms[0].cols[0];
    tcol1 = (terms[1].cols[0] == tcol0) ? terms[1].cols[1] : terms[1].cols[0];
    coeff0 = terms[0].coeff;
    coeff1 = terms[1].coeff;
  }

  std::array<uint64_t, 16> mask_words{};
  std::vector<int64_t> fallback_buf;
  std::vector<std::vector<int64_t>> term_bufs;

  for (uint32_t g = 0; g < f.row_group_count; ++g) {
    const uint32_t n = f.row_counts[g];
    if (n == 0) {
      continue;
    }

    // 1) ZoneMap check across all INT64 predicates
    bool pruned = false;
    bool all_inside = str_preds.empty();
    for (size_t pi = 0; pi < int_preds.size(); ++pi) {
      const int zm = ClassifyZoneMap(chunk, g, int_preds[pi].col, ranges[pi]);
      if (zm == 0) {
        pruned = true;
        break;
      }
      if (zm != 1) {
        all_inside = false;
      }
    }
    if (pruned) {
      ++res.stats.rgs_pruned_empty;
      continue;
    }

    // 2) Compressed-domain predicate evaluation into 1024-bit mask
    uint32_t alive = n;
    if (!all_inside) {
      bool has_mask = false;
      for (size_t pi = 0; pi < int_preds.size(); ++pi) {
        if (ClassifyZoneMap(chunk, g, int_preds[pi].col, ranges[pi]) == 1) {
          continue;
        }
        alive = EvalIntPredToMask(chunk, g, int_preds[pi], ranges[pi], has_mask,
                                  mask_words.data(), &res.stats, &fallback_buf);
        has_mask = true;
        if (alive == 0) {
          break;
        }
      }
      if (alive > 0) {
        for (const auto& sp : str_preds) {
          alive = EvalVarcharInToMask(chunk, g, sp, has_mask, mask_words.data(),
                                      &res.stats);
          has_mask = true;
          if (alive == 0) {
            break;
          }
        }
      }
      if (alive == 0) {
        ++res.stats.rgs_pruned_empty;
        continue;
      }
      if (alive == n) {
        all_inside = true;
      }
    }

    res.count += alive;
    if (terms.empty()) {
      ++res.stats.rgs_jit_executed;
      continue;
    }

    // 3) Compressed-domain fused monomial aggregate JIT
#ifdef TINYLAMB_HAS_LLVM
    if (fused_mode >= 0 && !chunk.CellHasNull(g, tcol0) &&
        (fused_mode == 0 || !chunk.CellHasNull(g, tcol1))) {
      CompressedColDesc d0{}, d1{};
      std::array<int64_t, 64> dict0{}, dict1{};
      const bool ok0 =
          PrepareCompressedCol(GetRegionSlice(chunk, g, tcol0), &d0, &dict0);
      const bool ok1 = (fused_mode == 0)
                           ? true
                           : PrepareCompressedCol(
                                 GetRegionSlice(chunk, g, tcol1), &d1, &dict1);
      if (ok0 && ok1) {
        const bool use_i64 = MonoAggFitsInt64(static_cast<uint8_t>(fused_mode),
                                              n, d0, d1, coeff0, coeff1);
        auto k = GetCompressedMonoAggKernel(
            static_cast<uint8_t>(fused_mode), d0.kind, d0.width, d1.kind,
            d1.width, all_inside, use_i64, &res.stats.compile_ms);
        if (k && k->fn_ptr != nullptr) {
          const auto fn = reinterpret_cast<SparseMonoAggFn>(k->fn_ptr);
          int64_t lo = 0, hi = 0;
          fn(mask_words.data(), n, d0.payload, d0.base, d0.safe_n, d0.dict_vals,
             d1.payload, d1.base, d1.safe_n, d1.dict_vals, coeff0, coeff1, &lo,
             &hi);
          res.sum += CombineI128(lo, hi);
          ++res.stats.rgs_jit_executed;
          continue;
        }
      }
    }
#endif

    // Verified fallback
    ++res.stats.rgs_fallback;
    term_bufs.resize(f.column_count);
    for (const auto& t : terms) {
      for (slot_t c : t.cols) {
        if (term_bufs[c].size() < n) {
          term_bufs[c].resize(n);
        }
        chunk.DecodeInt64ColumnRg(c, g, term_bufs[c].data());
      }
    }
    const uint32_t nwords = (n + 63) / 64;
    for (uint32_t wi = 0; wi < nwords; ++wi) {
      uint64_t w = all_inside ? ((n - (wi * 64) >= 64)
                                     ? ~0ULL
                                     : ((uint64_t{1} << (n - wi * 64)) - 1ULL))
                              : mask_words[wi];
      while (w != 0) {
        const auto bit = static_cast<uint32_t>(std::countr_zero(w));
        w &= w - 1;
        const uint32_t row = (wi * 64) + bit;
        for (const auto& t : terms) {
          __int128_t prod = t.coeff;
          for (slot_t c : t.cols) {
            prod *= static_cast<__int128_t>(term_bufs[c][row]);
          }
          res.sum += prod;
        }
      }
    }
  }
  return res;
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

  // Global map keyed by (returnflag, linestatus) string pair.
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
          EvalIntPredToMask(chunk, g, sd_pred, sd_range, false,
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
          if (use_i64) {
            std::array<Q1GroupSlot64, 16> slots64{};
            fn(mask_words.data(), n, rf_pd.codes, rf_sn, ls_pd.codes, ls_sn,
               qty_d.payload, qty_d.base, qty_d.safe_n, qty_d.dict_vals,
               ext_d.payload, ext_d.base, ext_d.safe_n, disc_d.payload,
               disc_d.base, disc_d.safe_n, tax_d.payload, tax_d.base,
               tax_d.safe_n, slots64.data());
            for (uint16_t rfc = 0; rfc < rf_pd.ncodes; ++rfc) {
              for (uint16_t lsc = 0; lsc < ls_pd.ncodes; ++lsc) {
                const auto& s = slots64[(rfc << 2U) | lsc];
                if (s.count == 0) {
                  continue;
                }
                auto& dst = global_groups[{std::string(rf_pd.entries[rfc]),
                                           std::string(ls_pd.entries[lsc])}];
                if (dst.count_order == 0) {
                  dst.returnflag = std::string(rf_pd.entries[rfc]);
                  dst.linestatus = std::string(ls_pd.entries[lsc]);
                }
                dst.sum_qty += static_cast<__int128_t>(s.sum_qty);
                dst.sum_base_price += static_cast<__int128_t>(s.sum_base);
                dst.sum_disc_price += static_cast<__int128_t>(s.sum_disc_price);
                dst.sum_charge += static_cast<__int128_t>(s.sum_charge);
                dst.sum_disc += static_cast<__int128_t>(s.sum_disc);
                dst.count_order += s.count;
              }
            }
          } else {
            std::array<Q1GroupSlot, 16> slots{};
            fn(mask_words.data(), n, rf_pd.codes, rf_sn, ls_pd.codes, ls_sn,
               qty_d.payload, qty_d.base, qty_d.safe_n, qty_d.dict_vals,
               ext_d.payload, ext_d.base, ext_d.safe_n, disc_d.payload,
               disc_d.base, disc_d.safe_n, tax_d.payload, tax_d.base,
               tax_d.safe_n, slots.data());
            for (uint16_t rfc = 0; rfc < rf_pd.ncodes; ++rfc) {
              for (uint16_t lsc = 0; lsc < ls_pd.ncodes; ++lsc) {
                const auto& s = slots[(rfc << 2U) | lsc];
                if (s.count == 0) {
                  continue;
                }
                auto& dst = global_groups[{std::string(rf_pd.entries[rfc]),
                                           std::string(ls_pd.entries[lsc])}];
                if (dst.count_order == 0) {
                  dst.returnflag = std::string(rf_pd.entries[rfc]);
                  dst.linestatus = std::string(ls_pd.entries[lsc]);
                }
                dst.sum_qty += CombineI128(s.sum_qty_lo, s.sum_qty_hi);
                dst.sum_base_price += CombineI128(s.sum_base_lo, s.sum_base_hi);
                dst.sum_disc_price +=
                    CombineI128(s.sum_disc_price_lo, s.sum_disc_price_hi);
                dst.sum_charge += CombineI128(s.sum_charge_lo, s.sum_charge_hi);
                dst.sum_disc += CombineI128(s.sum_disc_lo, s.sum_disc_hi);
                dst.count_order += s.count;
              }
            }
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

// ============================================================================
// 5. Production SQL DOUBLE (kAlp) Compressed-Domain & Parallel JIT Kernels
// ============================================================================

namespace {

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

// Prepare a DOUBLE column descriptor by unwrapping zero-exception kAlp into
// its inner compressed integer backend + scale factor `10^exp`.
struct CompressedDoubleColDesc {
  CompressedColDesc mantissa;
  double factor{1.0};
  bool valid{false};
};

bool PrepareCompressedDoubleCol(const RegionSlice& reg,
                                CompressedDoubleColDesc* out,
                                std::array<int64_t, 64>* dict_buf) noexcept {
  const auto alp = ParseZeroExcAlp(reg);
  if (!alp.valid) {
    return false;
  }
  if (!PrepareCompressedCol(alp.inner, &out->mantissa, dict_buf)) {
    return false;
  }
  out->factor = kAlpPow10[alp.exp];
  out->valid = true;
  return true;
}

// Evaluate a DOUBLE range predicate directly on a compressed kAlp region into
// `mask_words` (reusing the INT64 BitWeave/Dict64 compressed mask JIT!).
uint32_t EvalDoublePredToMask(const PaxChunk& chunk, uint32_t g,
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
  auto finish_mask = [&](uint32_t alive) noexcept -> uint32_t {
    if (null_bmp != nullptr && alive > 0U) {
      return ApplyCellNonNullMask(n, null_bmp, mask_words);
    }
    return alive;
  };
  if (!null_truncated) {
    const RegionSlice reg = GetRegionSlice(chunk, g, pred.col);
    const auto alp = ParseZeroExcAlp(reg);
    if (alp.valid) {
      ClosedRange mr;
      if (DoubleRangeToAlpMantissaRange(pred, alp.exp, &mr)) {
        if (mr.empty) {
          std::memset(mask_words, 0, nwords * sizeof(uint64_t));
          return 0;
        }
        if (alp.backend == PaxChunk::Scheme::kConst && alp.inner.Size() >= 8) {
          const auto m = static_cast<int64_t>(ReadBE64(alp.inner.begin));
          if (m < mr.lo || m > mr.hi) {
            std::memset(mask_words, 0, nwords * sizeof(uint64_t));
            return 0;
          }
          if (!and_mode) {
            for (uint32_t wi = 0; wi < nwords; ++wi) {
              const uint32_t rem = n - (wi * 64);
              mask_words[wi] =
                  (rem >= 64) ? ~0ULL : ((uint64_t{1} << rem) - 1ULL);
            }
            return finish_mask(n);
          }
          return finish_mask(PopcountMaskWords(mask_words, nwords));
        }
        if (alp.backend == PaxChunk::Scheme::kBitWeave &&
            alp.inner.Size() >= 9) {
          const auto base = static_cast<int64_t>(ReadBE64(alp.inner.begin));
          const uint32_t w = static_cast<uint8_t>(alp.inner.begin[8]);
          if (w >= 1 && w <= 56) {
            const uint64_t max_off = (uint64_t{1} << w) - 1ULL;
            uint64_t u_lo = 0, u_hi = 0;
            const int proj =
                ProjectRangeToOffset(mr, base, max_off, &u_lo, &u_hi);
            if (proj == 0) {
              std::memset(mask_words, 0, nwords * sizeof(uint64_t));
              return 0;
            }
            if (proj == 1) {
              if (!and_mode) {
                for (uint32_t wi = 0; wi < nwords; ++wi) {
                  const uint32_t rem = n - (wi * 64);
                  mask_words[wi] =
                      (rem >= 64) ? ~0ULL : ((uint64_t{1} << rem) - 1ULL);
                }
                return finish_mask(n);
              }
              return finish_mask(PopcountMaskWords(mask_words, nwords));
            }
            if (proj == 2) {
              if (auto fn =
                      GetBitWeaveMaskKernel(w, and_mode, &stats->compile_ms)) {
                const size_t payload_bytes = alp.inner.Size() - 9;
                const uint32_t safe_n = SafeBitUnpackCount(payload_bytes, n, w);
                return finish_mask(
                    fn(reinterpret_cast<const uint8_t*>(alp.inner.begin + 9), n,
                       safe_n, u_lo, u_hi - u_lo, mask_words));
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
              std::memset(mask_words, 0, nwords * sizeof(uint64_t));
              return 0;
            }
            if (auto fn =
                    GetDict64MaskKernel(pd.cw, and_mode, &stats->compile_ms)) {
              const uint32_t safe_n =
                  SafeBitUnpackCount(pd.codes_bytes, n, pd.cw);
              return finish_mask(
                  fn(pd.codes, n, safe_n, pass_mask, mask_words));
            }
          }
        }
      }
    }
    // Universal L1-stack LLVM ORC JIT for ALL DOUBLE schemes (kPlain, kConst,
    // kRle, kDict, kOpDict, kXorFor*, kGorilla*, kChimp*, kPatas, kAlpRdTans,
    // kSfor, kExpFor, and kAlp with exceptions).
    if (n <= PaxChunk::kRowGroupSize && reg.begin != nullptr) {
      if (auto fn = GetUniversalDoubleMaskKernel(
              pred.has_lo, pred.lo_inclusive, pred.has_hi, pred.hi_inclusive,
              and_mode, &stats->compile_ms)) {
        RecordDecompressedJit(stats, reg.scheme,
                              PaxJitOpKind::kFilterDoubleMask, n,
                              static_cast<uint64_t>(n) * sizeof(double),
                              /*bump_executed=*/false);
        return finish_mask(fn(&DecodePaxSubRegionNumeric, reg.begin, reg.Size(),
                              static_cast<uint32_t>(reg.scheme), reg.param, n,
                              pred.lo, pred.hi, mask_words));
      }
    }
  }

  // Verified fallback via raw double bits decode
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
      if (null_truncated && chunk.IsCellNull(g, pred.col, base_r + bi)) {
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
  return finish_mask(alive);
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
  if (auto hit = tl_cache.Lookup(key)) {
    return KernelLease<AlpDoubleAggFn>(std::move(hit));
  }
  bool cache_hit = false;
  auto owner = g_alp_double_agg_cache.GetOrCompile(
      key,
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
          auto* fast_hdr = llvm::BasicBlock::Create(*ctx, "fast.hdr", fn);
          auto* fast_body = llvm::BasicBlock::Create(*ctx, "fast.body", fn);
          auto* tail_hdr = llvm::BasicBlock::Create(*ctx, "tail.hdr", fn);
          auto* tail_body = llvm::BasicBlock::Create(*ctx, "tail.body", fn);
          b.CreateBr(fast_hdr);

          b.SetInsertPoint(fast_hdr);
          auto* row_f = b.CreatePHI(i64, 2);
          auto* a0_f = b.CreatePHI(i128, 2);
          auto* a1_f = b.CreatePHI(i128, 2);
          row_f->addIncoming(b.getInt64(0), entry);
          a0_f->addIncoming(zero128, entry);
          a1_f->addIncoming(zero128, entry);
          b.CreateCondBr(b.CreateICmpULT(row_f, safe_limit), fast_body,
                         tail_hdr);

          b.SetInsertPoint(fast_body);
          auto [na0_f, na1_f] =
              emit_accum(row_f, a0_f, a1_f, /*assume_safe=*/true);
          llvm::BasicBlock* flatch = b.GetInsertBlock();
          row_f->addIncoming(b.CreateAdd(row_f, b.getInt64(1)), flatch);
          a0_f->addIncoming(na0_f, flatch);
          a1_f->addIncoming(na1_f, flatch);
          b.CreateBr(fast_hdr);

          b.SetInsertPoint(tail_hdr);
          auto* row_t = b.CreatePHI(i64, 2);
          auto* a0_t = b.CreatePHI(i128, 2);
          auto* a1_t = b.CreatePHI(i128, 2);
          row_t->addIncoming(row_f, fast_hdr);
          a0_t->addIncoming(a0_f, fast_hdr);
          a1_t->addIncoming(a1_f, fast_hdr);
          b.CreateCondBr(b.CreateICmpULT(row_t, arg_n), tail_body, exit_bb);

          b.SetInsertPoint(tail_body);
          auto [na0_t, na1_t] =
              emit_accum(row_t, a0_t, a1_t, /*assume_safe=*/false);
          llvm::BasicBlock* tlatch = b.GetInsertBlock();
          row_t->addIncoming(b.CreateAdd(row_t, b.getInt64(1)), tlatch);
          a0_t->addIncoming(na0_t, tlatch);
          a1_t->addIncoming(na1_t, tlatch);
          b.CreateBr(tail_hdr);
          final_a0 = a0_t;
          final_a1 = a1_t;
        } else {
          llvm::Function* cttz64 =
              IntrinsicDecl(mod.get(), llvm::Intrinsic::cttz, {i64});
          auto* word_hdr = llvm::BasicBlock::Create(*ctx, "word.hdr", fn);
          auto* word_load = llvm::BasicBlock::Create(*ctx, "word.load", fn);
          auto* word_disp = llvm::BasicBlock::Create(*ctx, "word.disp", fn);
          auto* fbit_hdr = llvm::BasicBlock::Create(*ctx, "fbit.hdr", fn);
          auto* fbit_body = llvm::BasicBlock::Create(*ctx, "fbit.body", fn);
          auto* sbit_hdr = llvm::BasicBlock::Create(*ctx, "sbit.hdr", fn);
          auto* sbit_body = llvm::BasicBlock::Create(*ctx, "sbit.body", fn);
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

          b.SetInsertPoint(word_disp);
          llvm::Value* word_end = b.CreateAdd(row_base, b.getInt64(64));
          b.CreateCondBr(b.CreateICmpULE(word_end, safe_limit), fbit_hdr,
                         sbit_hdr);

          b.SetInsertPoint(fbit_hdr);
          auto* fcur_w = b.CreatePHI(i64, 2);
          auto* fa0 = b.CreatePHI(i128, 2);
          auto* fa1 = b.CreatePHI(i128, 2);
          fcur_w->addIncoming(wval, word_disp);
          fa0->addIncoming(a0_w, word_disp);
          fa1->addIncoming(a1_w, word_disp);
          b.CreateCondBr(b.CreateICmpNE(fcur_w, b.getInt64(0)), fbit_body,
                         word_next);

          b.SetInsertPoint(fbit_body);
          llvm::Value* ftz = b.CreateCall(cttz64, {fcur_w, b.getTrue()});
          llvm::Value* fnext_w =
              b.CreateAnd(fcur_w, b.CreateSub(fcur_w, b.getInt64(1)));
          llvm::Value* frow = b.CreateAdd(row_base, ftz);
          auto [fna0, fna1] = emit_accum(frow, fa0, fa1, /*assume_safe=*/true);
          llvm::BasicBlock* fblatch = b.GetInsertBlock();
          fcur_w->addIncoming(fnext_w, fblatch);
          fa0->addIncoming(fna0, fblatch);
          fa1->addIncoming(fna1, fblatch);
          b.CreateBr(fbit_hdr);

          b.SetInsertPoint(sbit_hdr);
          auto* scur_w = b.CreatePHI(i64, 2);
          auto* sa0 = b.CreatePHI(i128, 2);
          auto* sa1 = b.CreatePHI(i128, 2);
          scur_w->addIncoming(wval, word_disp);
          sa0->addIncoming(a0_w, word_disp);
          sa1->addIncoming(a1_w, word_disp);
          b.CreateCondBr(b.CreateICmpNE(scur_w, b.getInt64(0)), sbit_body,
                         word_next);

          b.SetInsertPoint(sbit_body);
          llvm::Value* stz = b.CreateCall(cttz64, {scur_w, b.getTrue()});
          llvm::Value* snext_w =
              b.CreateAnd(scur_w, b.CreateSub(scur_w, b.getInt64(1)));
          llvm::Value* srow = b.CreateAdd(row_base, stz);
          auto [sna0, sna1] = emit_accum(srow, sa0, sa1, /*assume_safe=*/false);
          llvm::BasicBlock* sblatch = b.GetInsertBlock();
          scur_w->addIncoming(snext_w, sblatch);
          sa0->addIncoming(sna0, sblatch);
          sa1->addIncoming(sna1, sblatch);
          b.CreateBr(sbit_hdr);

          b.SetInsertPoint(word_next);
          auto* a0_after = b.CreatePHI(i128, 3);
          auto* a1_after = b.CreatePHI(i128, 3);
          a0_after->addIncoming(a0_w, word_load);
          a0_after->addIncoming(fa0, fbit_hdr);
          a0_after->addIncoming(sa0, sbit_hdr);
          a1_after->addIncoming(a1_w, word_load);
          a1_after->addIncoming(fa1, fbit_hdr);
          a1_after->addIncoming(sa1, sbit_hdr);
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
      },
      KernelOwnerBytes, &cache_hit);
  if (!cache_hit && owner && compile_ms != nullptr) {
    *compile_ms += owner->compile_ms;
  }
  if (owner && owner->fn_ptr != nullptr) {
    tl_cache.Insert(key, owner);
  }
  return KernelLease<AlpDoubleAggFn>(std::move(owner));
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
  if (auto hit = tl_cache.Lookup(key)) {
    return KernelLease<FusedQ6BitWeaveFn>(std::move(hit));
  }
  bool cache_hit = false;
  auto owner = g_fused_q6_cache.GetOrCompile(
      key,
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
          if (assume_safe) {
            return EmitFastUnpackMsb(b, mod.get(), ptr, row, w);
          }
          auto* fbb = llvm::BasicBlock::Create(*ctx, "u.f", fn);
          auto* sbb = llvm::BasicBlock::Create(*ctx, "u.s", fn);
          auto* mbb = llvm::BasicBlock::Create(*ctx, "u.m", fn);
          b.CreateCondBr(b.CreateICmpULT(row, sn), fbb, sbb);
          b.SetInsertPoint(fbb);
          llvm::Value* vf = EmitFastUnpackMsb(b, mod.get(), ptr, row, w);
          b.CreateBr(mbb);
          b.SetInsertPoint(sbb);
          llvm::Value* vs = EmitSafeUnpackMsb(b, ptr, row, w);
          llvm::BasicBlock* slatch = b.GetInsertBlock();
          b.CreateBr(mbb);
          b.SetInsertPoint(mbb);
          auto* phi = b.CreatePHI(i64, 2);
          phi->addIncoming(vf, fbb);
          phi->addIncoming(vs, slatch);
          return phi;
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
      },
      KernelOwnerBytes, &cache_hit);
  if (!cache_hit && owner && compile_ms != nullptr) {
    *compile_ms += owner->compile_ms;
  }
  if (owner && owner->fn_ptr != nullptr) {
    tl_cache.Insert(key, owner);
  }
  return KernelLease<FusedQ6BitWeaveFn>(std::move(owner));
}

// Production SQL DOUBLE-domain TPC-H Q1 fused GROUP BY + 6-aggregate JIT
// Accumulates exact integer mantissas per group (64B = 1 cache line per slot,
// zero sitofp / fdiv inside the row loop) and scales once per group per RG.
struct alignas(16) Q1IntSlot {
  int64_t sum_qty{0};     // offset 0
  int64_t sum_ext{0};     // offset 8
  int64_t sum_disc{0};    // offset 16
  int64_t count{0};       // offset 24
  __int128_t sum_dp{0};   // offset 32
  __int128_t sum_chg{0};  // offset 48
};
static_assert(sizeof(Q1IntSlot) == 64);

constexpr __uint128_t AbsI64ToU128(int64_t v) noexcept {
  const auto wide = static_cast<__int128_t>(v);
  return wide < 0 ? static_cast<__uint128_t>(-wide)
                  : static_cast<__uint128_t>(wide);
}

bool CompressedColMaxAbsMantissa(const CompressedColDesc& d,
                                 __uint128_t* max_abs_out) noexcept {
  switch (d.kind) {
    case ColReadKind::kConst:
      *max_abs_out = AbsI64ToU128(d.base);
      return true;
    case ColReadKind::kBitWeave: {
      if (d.width == 0 || d.width > 56) {
        return false;
      }
      const auto lo = static_cast<__int128_t>(d.base);
      const __int128_t hi =
          lo + static_cast<__int128_t>((uint64_t{1} << d.width) - 1ULL);
      if (hi > static_cast<__int128_t>(std::numeric_limits<int64_t>::max())) {
        return false;
      }
      const __uint128_t abs_lo =
          lo < 0 ? static_cast<__uint128_t>(-lo) : static_cast<__uint128_t>(lo);
      const __uint128_t abs_hi =
          hi < 0 ? static_cast<__uint128_t>(-hi) : static_cast<__uint128_t>(hi);
      *max_abs_out = abs_lo > abs_hi ? abs_lo : abs_hi;
      return true;
    }
    case ColReadKind::kForBp: {
      if (d.width == 0 || d.width >= 8) {
        return false;
      }
      const auto lo = static_cast<__int128_t>(d.base);
      const uint64_t max_delta =
          (uint64_t{1} << (static_cast<uint32_t>(d.width) * 8U)) - 1ULL;
      const __int128_t hi = lo + static_cast<__int128_t>(max_delta);
      if (hi > static_cast<__int128_t>(std::numeric_limits<int64_t>::max())) {
        return false;
      }
      const __uint128_t abs_lo =
          lo < 0 ? static_cast<__uint128_t>(-lo) : static_cast<__uint128_t>(lo);
      const __uint128_t abs_hi =
          hi < 0 ? static_cast<__uint128_t>(-hi) : static_cast<__uint128_t>(hi);
      *max_abs_out = abs_lo > abs_hi ? abs_lo : abs_hi;
      return true;
    }
    case ColReadKind::kDict64: {
      if (d.dict_vals == nullptr) {
        return false;
      }
      __uint128_t max_abs = 0;
      for (size_t i = 0; i < 64; ++i) {
        const __uint128_t a = AbsI64ToU128(d.dict_vals[i]);
        max_abs = std::max(a, max_abs);
      }
      *max_abs_out = max_abs;
      return true;
    }
    case ColReadKind::kPlain:
      return false;
  }
  return false;
}

bool Q1DoubleMantissasFit(const CompressedColDesc& qty,
                          const CompressedColDesc& ext,
                          const CompressedColDesc& disc, int64_t disc_scale,
                          const CompressedColDesc& tax, int64_t tax_scale,
                          uint32_t row_count) noexcept {
  if (row_count == 0) {
    return true;
  }
  if (disc_scale < 0 || tax_scale < 0) {
    return false;
  }
  __uint128_t max_qty = 0;
  __uint128_t max_ext = 0;
  __uint128_t max_disc = 0;
  __uint128_t max_tax = 0;
  if (!CompressedColMaxAbsMantissa(qty, &max_qty) ||
      !CompressedColMaxAbsMantissa(ext, &max_ext) ||
      !CompressedColMaxAbsMantissa(disc, &max_disc) ||
      !CompressedColMaxAbsMantissa(tax, &max_tax)) {
    return false;
  }
  constexpr auto kI64Max =
      static_cast<__uint128_t>(std::numeric_limits<int64_t>::max());
  constexpr __uint128_t kI128Max = (~static_cast<__uint128_t>(0)) >> 1;
  const __uint128_t count = row_count;
  if (max_qty > kI64Max / count || max_ext > kI64Max / count ||
      max_disc > kI64Max / count) {
    return false;
  }
  const __uint128_t max_disc_term =
      static_cast<__uint128_t>(disc_scale) + max_disc;
  const __uint128_t max_tax_term =
      static_cast<__uint128_t>(tax_scale) + max_tax;
  if (max_disc_term > kI64Max || max_tax_term > kI64Max) {
    return false;
  }
  const __uint128_t max_dp = max_ext * max_disc_term;
  if (max_dp > kI128Max / count) {
    return false;
  }
  if (max_tax_term > 0 && max_dp > kI128Max / max_tax_term) {
    return false;
  }
  const __uint128_t max_chg = max_dp * max_tax_term;
  return max_chg <= kI128Max / count;
}

using Q1DoubleFusedFn = void (*)(
    const uint64_t* mask_words, uint32_t n, const uint8_t* rf_codes,
    uint32_t rf_sn, const uint8_t* ls_codes, uint32_t ls_sn,
    const uint8_t* qty_p, int64_t qty_b, uint32_t qty_sn, const int64_t* qty_d,
    const uint8_t* ext_p, int64_t ext_b, uint32_t ext_sn, const int64_t* ext_d,
    const uint8_t* disc_p, int64_t disc_b, uint32_t disc_sn,
    const int64_t* disc_d, int64_t disc_scale, const uint8_t* tax_p,
    int64_t tax_b, uint32_t tax_sn, const int64_t* tax_d, int64_t tax_scale,
    Q1IntSlot* slots);

// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
auto& g_q1_double_cache =
    *new jit_detail::SingleflightJitCache<uint64_t, KernelOwnerPtr>(
        256, 8ULL * 1024 * 1024);

KernelLease<Q1DoubleFusedFn> GetQ1DoubleFusedKernel(
    uint8_t rf_cw, uint8_t ls_cw, ColReadKind qty_k, uint8_t qty_w,
    ColReadKind ext_k, uint8_t ext_w, ColReadKind disc_k, uint8_t disc_w,
    ColReadKind tax_k, uint8_t tax_w, bool all_inside, double* compile_ms) {
  const auto key =
      pax_jit_detail::Q1DoubleKey(rf_cw, ls_cw, qty_k, qty_w, ext_k, ext_w,
                                  disc_k, disc_w, tax_k, tax_w, all_inside);

  static thread_local jit_detail::BoundedTlsJitCache<uint64_t, KernelOwnerPtr,
                                                     64>
      tl_cache;
  if (auto hit = tl_cache.Lookup(key)) {
    return KernelLease<Q1DoubleFusedFn>(std::move(hit));
  }
  bool cache_hit = false;
  auto owner = g_q1_double_cache.GetOrCompile(
      key,
      [rf_cw, ls_cw, qty_k, qty_w, ext_k, ext_w, disc_k, disc_w, tax_k, tax_w,
       all_inside]() -> KernelOwnerPtr {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_q1_dbl", *ctx);
        llvm::IRBuilder<> b(*ctx);
        llvm::Type* ptr_ty = llvm::PointerType::getUnqual(*ctx);
        llvm::Type* i8 = b.getInt8Ty();
        llvm::Type* i32 = b.getInt32Ty();
        llvm::Type* i64 = b.getInt64Ty();
        llvm::Type* i128 = b.getInt128Ty();

        auto* fn_ty = llvm::FunctionType::get(
            b.getVoidTy(),
            {ptr_ty, i32,    ptr_ty, i32, ptr_ty, i32,    ptr_ty, i64, i32,
             ptr_ty, ptr_ty, i64,    i32, ptr_ty, ptr_ty, i64,    i32, ptr_ty,
             i64,    ptr_ty, i64,    i32, ptr_ty, i64,    ptr_ty},
            false);
        llvm::Function* fn = llvm::Function::Create(
            fn_ty, llvm::Function::ExternalLinkage, "q1_dbl", mod.get());
        for (unsigned idx :
             {0U, 2U, 4U, 6U, 9U, 10U, 13U, 14U, 17U, 19U, 22U}) {
          fn->addParamAttr(idx, llvm::Attribute::NoAlias);
          fn->addParamAttr(idx, llvm::Attribute::ReadOnly);
        }
        fn->addParamAttr(24, llvm::Attribute::NoAlias);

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
        auto* arg_ext_d = fn->getArg(13);
        auto* arg_disc_p = fn->getArg(14);
        auto* arg_disc_b = fn->getArg(15);
        auto* arg_disc_sn = b.CreateZExt(fn->getArg(16), i64);
        auto* arg_disc_d = fn->getArg(17);
        auto* arg_disc_scale = fn->getArg(18);
        auto* arg_tax_p = fn->getArg(19);
        auto* arg_tax_b = fn->getArg(20);
        auto* arg_tax_sn = b.CreateZExt(fn->getArg(21), i64);
        auto* arg_tax_d = fn->getArg(22);
        auto* arg_tax_scale = fn->getArg(23);
        auto* arg_slots = fn->getArg(24);

        // Hoist minimum safe_n across all 6 compressed columns!
        auto min_u64 = [&](llvm::Value* a, llvm::Value* c) {
          return b.CreateSelect(b.CreateICmpULT(a, c), a, c);
        };
        llvm::Value* safe_limit = arg_n;
        if (rf_cw > 0) {
          safe_limit = min_u64(safe_limit, arg_rf_sn);
        }
        if (ls_cw > 0) {
          safe_limit = min_u64(safe_limit, arg_ls_sn);
        }
        if (qty_k != ColReadKind::kConst && qty_k != ColReadKind::kPlain) {
          safe_limit = min_u64(safe_limit, arg_qty_sn);
        }
        if (ext_k != ColReadKind::kConst && ext_k != ColReadKind::kPlain) {
          safe_limit = min_u64(safe_limit, arg_ext_sn);
        }
        if (disc_k != ColReadKind::kConst && disc_k != ColReadKind::kPlain) {
          safe_limit = min_u64(safe_limit, arg_disc_sn);
        }
        if (tax_k != ColReadKind::kConst && tax_k != ColReadKind::kPlain) {
          safe_limit = min_u64(safe_limit, arg_tax_sn);
        }

        auto emit_code_unpack = [&](llvm::Value* ptr, llvm::Value* sn,
                                    uint8_t cw, llvm::Value* row,
                                    bool assume_safe) -> llvm::Value* {
          if (cw == 0) {
            return b.getInt64(0);
          }
          if (assume_safe) {
            return EmitFastUnpackMsb(b, mod.get(), ptr, row, cw);
          }
          auto* fbb = llvm::BasicBlock::Create(*ctx, "c.f", fn);
          auto* sbb = llvm::BasicBlock::Create(*ctx, "c.s", fn);
          auto* mbb = llvm::BasicBlock::Create(*ctx, "c.m", fn);
          b.CreateCondBr(b.CreateICmpULT(row, sn), fbb, sbb);
          b.SetInsertPoint(fbb);
          llvm::Value* vf = EmitFastUnpackMsb(b, mod.get(), ptr, row, cw);
          b.CreateBr(mbb);
          b.SetInsertPoint(sbb);
          llvm::Value* vs = EmitSafeUnpackMsb(b, ptr, row, cw);
          llvm::BasicBlock* slatch = b.GetInsertBlock();
          b.CreateBr(mbb);
          b.SetInsertPoint(mbb);
          auto* phi = b.CreatePHI(i64, 2);
          phi->addIncoming(vf, fbb);
          phi->addIncoming(vs, slatch);
          return phi;
        };

        auto emit_row = [&](llvm::Value* row, bool assume_safe) {
          llvm::Value* rf_c =
              emit_code_unpack(arg_rf, arg_rf_sn, rf_cw, row, assume_safe);
          llvm::Value* ls_c =
              emit_code_unpack(arg_ls, arg_ls_sn, ls_cw, row, assume_safe);
          llvm::Value* gid =
              b.CreateAnd(b.CreateOr(b.CreateShl(rf_c, b.getInt64(2)), ls_c),
                          b.getInt64(15));
          // sizeof(Q1IntSlot) == 64 -> shift left by 6!
          llvm::Value* slot_ptr = b.CreateInBoundsGEP(
              i8, arg_slots, b.CreateShl(gid, b.getInt64(6)));

          llvm::Value* qty = EmitReadCompressedValue(
              b, mod.get(), qty_k, qty_w, arg_qty_p, arg_qty_b, arg_qty_sn,
              arg_qty_d, row, assume_safe);
          llvm::Value* ext = EmitReadCompressedValue(
              b, mod.get(), ext_k, ext_w, arg_ext_p, arg_ext_b, arg_ext_sn,
              arg_ext_d, row, assume_safe);
          llvm::Value* disc = EmitReadCompressedValue(
              b, mod.get(), disc_k, disc_w, arg_disc_p, arg_disc_b, arg_disc_sn,
              arg_disc_d, row, assume_safe);
          llvm::Value* tax = EmitReadCompressedValue(
              b, mod.get(), tax_k, tax_w, arg_tax_p, arg_tax_b, arg_tax_sn,
              arg_tax_d, row, assume_safe);

          llvm::Value* dp_i = b.CreateMul(
              b.CreateSExt(ext, i128),
              b.CreateSExt(b.CreateSub(arg_disc_scale, disc), i128));
          llvm::Value* chg_i = b.CreateMul(
              dp_i, b.CreateSExt(b.CreateAdd(arg_tax_scale, tax), i128));

          auto add_i64 = [&](uint64_t off, llvm::Value* delta) {
            llvm::Value* p = b.CreateInBoundsGEP(i8, slot_ptr, b.getInt64(off));
            b.CreateStore(b.CreateAdd(b.CreateLoad(i64, p), delta), p);
          };
          auto add_i128 = [&](uint64_t off, llvm::Value* delta) {
            llvm::Value* p = b.CreateInBoundsGEP(i8, slot_ptr, b.getInt64(off));
            b.CreateStore(b.CreateAdd(b.CreateLoad(i128, p), delta), p);
          };
          add_i64(0, qty);
          add_i64(8, ext);
          add_i64(16, disc);
          add_i64(24, b.getInt64(1));
          add_i128(32, dp_i);
          add_i128(48, chg_i);
        };

        if (all_inside) {
          auto* fast_hdr = llvm::BasicBlock::Create(*ctx, "fast.hdr", fn);
          auto* fast_body = llvm::BasicBlock::Create(*ctx, "fast.body", fn);
          auto* tail_hdr = llvm::BasicBlock::Create(*ctx, "tail.hdr", fn);
          auto* tail_body = llvm::BasicBlock::Create(*ctx, "tail.body", fn);
          b.CreateBr(fast_hdr);

          b.SetInsertPoint(fast_hdr);
          auto* row_f = b.CreatePHI(i64, 2);
          row_f->addIncoming(b.getInt64(0), entry);
          b.CreateCondBr(b.CreateICmpULT(row_f, safe_limit), fast_body,
                         tail_hdr);

          b.SetInsertPoint(fast_body);
          emit_row(row_f, /*assume_safe=*/true);
          llvm::BasicBlock* flatch = b.GetInsertBlock();
          row_f->addIncoming(b.CreateAdd(row_f, b.getInt64(1)), flatch);
          b.CreateBr(fast_hdr);

          b.SetInsertPoint(tail_hdr);
          auto* row_t = b.CreatePHI(i64, 2);
          row_t->addIncoming(row_f, fast_hdr);
          b.CreateCondBr(b.CreateICmpULT(row_t, arg_n), tail_body, exit_bb);

          b.SetInsertPoint(tail_body);
          emit_row(row_t, /*assume_safe=*/false);
          llvm::BasicBlock* tlatch = b.GetInsertBlock();
          row_t->addIncoming(b.CreateAdd(row_t, b.getInt64(1)), tlatch);
          b.CreateBr(tail_hdr);
        } else {
          llvm::Function* cttz64 =
              IntrinsicDecl(mod.get(), llvm::Intrinsic::cttz, {i64});
          auto* word_hdr = llvm::BasicBlock::Create(*ctx, "word.hdr", fn);
          auto* word_load = llvm::BasicBlock::Create(*ctx, "word.load", fn);
          auto* word_disp = llvm::BasicBlock::Create(*ctx, "word.disp", fn);
          auto* fbit_hdr = llvm::BasicBlock::Create(*ctx, "fbit.hdr", fn);
          auto* fbit_body = llvm::BasicBlock::Create(*ctx, "fbit.body", fn);
          auto* sbit_hdr = llvm::BasicBlock::Create(*ctx, "sbit.hdr", fn);
          auto* sbit_body = llvm::BasicBlock::Create(*ctx, "sbit.body", fn);
          auto* word_next = llvm::BasicBlock::Create(*ctx, "word.next", fn);

          llvm::Value* nwords =
              b.CreateLShr(b.CreateAdd(arg_n, b.getInt64(63)), b.getInt64(6));
          b.CreateBr(word_hdr);
          b.SetInsertPoint(word_hdr);
          auto* wi = b.CreatePHI(i64, 2);
          wi->addIncoming(b.getInt64(0), entry);
          b.CreateCondBr(b.CreateICmpULT(wi, nwords), word_load, exit_bb);
          b.SetInsertPoint(word_load);
          llvm::Value* wval =
              b.CreateLoad(i64, b.CreateInBoundsGEP(i64, arg_mask, wi));
          llvm::Value* row_base = b.CreateShl(wi, b.getInt64(6));
          b.CreateCondBr(b.CreateICmpEQ(wval, b.getInt64(0)), word_next,
                         word_disp);
          b.SetInsertPoint(word_disp);
          llvm::Value* word_end = b.CreateAdd(row_base, b.getInt64(64));
          b.CreateCondBr(b.CreateICmpULE(word_end, safe_limit), fbit_hdr,
                         sbit_hdr);

          b.SetInsertPoint(fbit_hdr);
          auto* fcur_w = b.CreatePHI(i64, 2);
          fcur_w->addIncoming(wval, word_disp);
          b.CreateCondBr(b.CreateICmpNE(fcur_w, b.getInt64(0)), fbit_body,
                         word_next);
          b.SetInsertPoint(fbit_body);
          llvm::Value* ftz = b.CreateCall(cttz64, {fcur_w, b.getTrue()});
          llvm::Value* fnext_w =
              b.CreateAnd(fcur_w, b.CreateSub(fcur_w, b.getInt64(1)));
          llvm::Value* frow = b.CreateAdd(row_base, ftz);
          emit_row(frow, /*assume_safe=*/true);
          llvm::BasicBlock* fblatch = b.GetInsertBlock();
          fcur_w->addIncoming(fnext_w, fblatch);
          b.CreateBr(fbit_hdr);

          b.SetInsertPoint(sbit_hdr);
          auto* scur_w = b.CreatePHI(i64, 2);
          scur_w->addIncoming(wval, word_disp);
          b.CreateCondBr(b.CreateICmpNE(scur_w, b.getInt64(0)), sbit_body,
                         word_next);
          b.SetInsertPoint(sbit_body);
          llvm::Value* stz = b.CreateCall(cttz64, {scur_w, b.getTrue()});
          llvm::Value* snext_w =
              b.CreateAnd(scur_w, b.CreateSub(scur_w, b.getInt64(1)));
          llvm::Value* srow = b.CreateAdd(row_base, stz);
          emit_row(srow, /*assume_safe=*/false);
          llvm::BasicBlock* sblatch = b.GetInsertBlock();
          scur_w->addIncoming(snext_w, sblatch);
          b.CreateBr(sbit_hdr);

          b.SetInsertPoint(word_next);
          wi->addIncoming(b.CreateAdd(wi, b.getInt64(1)), word_next);
          b.CreateBr(word_hdr);
        }

        b.SetInsertPoint(exit_bb);
        b.CreateRetVoid();

        return CompileKernelOwner(std::move(mod), std::move(ctx), "q1_dbl");
      },
      KernelOwnerBytes, &cache_hit);
  if (!cache_hit && owner && compile_ms != nullptr) {
    *compile_ms += owner->compile_ms;
  }
  if (owner && owner->fn_ptr != nullptr) {
    tl_cache.Insert(key, owner);
  }
  return KernelLease<Q1DoubleFusedFn>(std::move(owner));
}

#endif  // TINYLAMB_HAS_LLVM

}  // namespace

PaxJitDoubleAggResult PaxCompressedJit::FusedDoubleFilterAggregate(
    const PaxChunk& chunk, std::span<const PaxIntRangePred> int_preds,
    std::span<const PaxDoubleRangePred> dbl_preds,
    std::span<const PaxVarcharInPred> str_preds, const PaxDoubleAggSpec& agg,
    int threads) {
  PaxJitDoubleAggResult res;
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

  const size_t nworkers =
      (threads > 1 && rg_count >= 16)
          ? std::min<size_t>(static_cast<size_t>(threads), rg_count)
          : 1;
  struct alignas(64) WorkerAcc {
    uint64_t count{0};
    double sum{0.0};
    PaxJitStats stats;
  };
  std::vector<WorkerAcc> accs(nworkers);
  alignas(64) std::atomic<uint32_t> next_rg{0};
  constexpr uint32_t kMorselRgs = 4;

  auto run_worker = [&](size_t wid) {
    auto& acc = accs[wid];
    std::array<uint64_t, 16> mask_words{};
    std::vector<int64_t> fb_buf;
    std::vector<int64_t> b0, b1, b2;

    while (true) {
      const uint32_t begin =
          next_rg.fetch_add(kMorselRgs, std::memory_order_relaxed);
      if (begin >= rg_count) {
        break;
      }
      const uint32_t end = std::min(rg_count, begin + kMorselRgs);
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
          ++acc.stats.rgs_pruned_empty;
          continue;
        }

#ifdef TINYLAMB_HAS_LLVM
        // True single-pass Loop-Fused Filter + Aggregate fast path for TPC-H Q6
        // shape: 1 INT64 BitWeave predicate + 2 kAlp-BitWeave DOUBLE predicates
        // + kMulTwoCols where agg.col1 matches one of the DOUBLE filter
        // columns.
        if (int_preds.size() == 1 && dbl_preds.size() == 2 &&
            str_preds.empty() && agg.shape == PaxDoubleAggShape::kMulTwoCols &&
            (agg.col1 == dbl_preds[0].col || agg.col1 == dbl_preds[1].col) &&
            !chunk.CellHasNull(g, int_preds[0].col) &&
            !chunk.CellHasNull(g, dbl_preds[0].col) &&
            !chunk.CellHasNull(g, dbl_preds[1].col) &&
            !chunk.CellHasNull(g, agg.col0)) {
          const size_t d0_idx = (agg.col1 == dbl_preds[0].col) ? 0 : 1;
          const size_t d1_idx = 1 - d0_idx;
          const int sd_zm =
              ClassifyZoneMap(chunk, g, int_preds[0].col, int_ranges[0]);
          const bool sd_all_in = (sd_zm == 1);
          const RegionSlice sd_reg = GetRegionSlice(chunk, g, int_preds[0].col);
          const auto d0_alp =
              ParseZeroExcAlp(GetRegionSlice(chunk, g, dbl_preds[d0_idx].col));
          const auto d1_alp =
              ParseZeroExcAlp(GetRegionSlice(chunk, g, dbl_preds[d1_idx].col));
          const auto ext_alp =
              ParseZeroExcAlp(GetRegionSlice(chunk, g, agg.col0));
          if ((sd_all_in || (sd_reg.scheme == PaxChunk::Scheme::kBitWeave &&
                             sd_reg.Size() >= 9)) &&
              d0_alp.valid && d0_alp.backend == PaxChunk::Scheme::kBitWeave &&
              d0_alp.inner.Size() >= 9 && d1_alp.valid &&
              d1_alp.backend == PaxChunk::Scheme::kBitWeave &&
              d1_alp.inner.Size() >= 9 && ext_alp.valid &&
              ext_alp.backend == PaxChunk::Scheme::kBitWeave &&
              ext_alp.inner.Size() >= 9) {
            ClosedRange r_d0{}, r_d1{};
            if (DoubleRangeToAlpMantissaRange(dbl_preds[d0_idx], d0_alp.exp,
                                              &r_d0) &&
                DoubleRangeToAlpMantissaRange(dbl_preds[d1_idx], d1_alp.exp,
                                              &r_d1)) {
              if (r_d0.empty || r_d1.empty) {
                ++acc.stats.rgs_pruned_empty;
                continue;
              }
              const uint8_t w_sd =
                  sd_all_in ? 0 : static_cast<uint8_t>(sd_reg.begin[8]);
              const auto w_d0 = static_cast<uint8_t>(d0_alp.inner.begin[8]);
              const auto w_d1 = static_cast<uint8_t>(d1_alp.inner.begin[8]);
              const auto w_ext = static_cast<uint8_t>(ext_alp.inner.begin[8]);
              if ((sd_all_in || (w_sd >= 1 && w_sd <= 56)) && w_d0 >= 1 &&
                  w_d0 <= 56 && w_d1 >= 1 && w_d1 <= 56 && w_ext >= 1 &&
                  w_ext <= 56) {
                uint64_t sd_ulo = 0, sd_uhi = 0;
                int sd_proj = 1;
                if (!sd_all_in) {
                  const auto sd_base =
                      static_cast<int64_t>(ReadBE64(sd_reg.begin));
                  sd_proj = ProjectRangeToOffset(int_ranges[0], sd_base,
                                                 (uint64_t{1} << w_sd) - 1ULL,
                                                 &sd_ulo, &sd_uhi);
                }
                const auto d0_base =
                    static_cast<int64_t>(ReadBE64(d0_alp.inner.begin));
                uint64_t d0_ulo = 0, d0_uhi = 0;
                const int d0_proj = ProjectRangeToOffset(
                    r_d0, d0_base, (uint64_t{1} << w_d0) - 1ULL, &d0_ulo,
                    &d0_uhi);
                const auto d1_base =
                    static_cast<int64_t>(ReadBE64(d1_alp.inner.begin));
                uint64_t d1_ulo = 0, d1_uhi = 0;
                const int d1_proj = ProjectRangeToOffset(
                    r_d1, d1_base, (uint64_t{1} << w_d1) - 1ULL, &d1_ulo,
                    &d1_uhi);
                if (sd_proj == 0 || d0_proj == 0 || d1_proj == 0) {
                  ++acc.stats.rgs_pruned_empty;
                  continue;
                }
                if (sd_proj > 0 && d0_proj > 0 && d1_proj > 0) {
                  if (d0_proj == 1) {
                    d0_ulo = 0;
                    d0_uhi = (uint64_t{1} << w_d0) - 1ULL;
                  }
                  if (d1_proj == 1) {
                    d1_ulo = 0;
                    d1_uhi = (uint64_t{1} << w_d1) - 1ULL;
                  }
                  const bool eff_sd_all = (sd_all_in || sd_proj == 1);
                  if (auto fn = GetFusedQ6BitWeaveKernel(
                          eff_sd_all ? 0 : w_sd, w_d0, w_d1, w_ext, eff_sd_all,
                          &acc.stats.compile_ms)) {
                    const uint32_t sn_sd =
                        eff_sd_all
                            ? n
                            : SafeBitUnpackCount(sd_reg.Size() - 9, n, w_sd);
                    const uint32_t sn_d0 =
                        SafeBitUnpackCount(d0_alp.inner.Size() - 9, n, w_d0);
                    const uint32_t sn_d1 =
                        SafeBitUnpackCount(d1_alp.inner.Size() - 9, n, w_d1);
                    const uint32_t sn_ext =
                        SafeBitUnpackCount(ext_alp.inner.Size() - 9, n, w_ext);
                    const auto ext_base =
                        static_cast<int64_t>(ReadBE64(ext_alp.inner.begin));
                    const double inv_denom =
                        1.0 / (kAlpPow10[ext_alp.exp] * kAlpPow10[d0_alp.exp]);
                    uint64_t rg_cnt = 0;
                    acc.sum += fn(n,
                                  eff_sd_all ? nullptr
                                             : reinterpret_cast<const uint8_t*>(
                                                   sd_reg.begin + 9),
                                  sn_sd, sd_ulo, sd_uhi - sd_ulo,
                                  reinterpret_cast<const uint8_t*>(
                                      d0_alp.inner.begin + 9),
                                  sn_d0, d0_ulo, d0_uhi - d0_ulo, d0_base,
                                  reinterpret_cast<const uint8_t*>(
                                      d1_alp.inner.begin + 9),
                                  sn_d1, d1_ulo, d1_uhi - d1_ulo,
                                  reinterpret_cast<const uint8_t*>(
                                      ext_alp.inner.begin + 9),
                                  sn_ext, ext_base, inv_denom, &rg_cnt);
                    acc.count += rg_cnt;
                    ++acc.stats.rgs_jit_executed;
                    continue;
                  }
                }
              }
            }
          }
        }
#endif

        uint32_t alive = n;
        if (!all_inside) {
          bool has_mask = false;
          for (size_t pi = 0; pi < int_preds.size(); ++pi) {
            if (ClassifyZoneMap(chunk, g, int_preds[pi].col, int_ranges[pi]) ==
                1) {
              continue;
            }
            alive = EvalIntPredToMask(chunk, g, int_preds[pi], int_ranges[pi],
                                      has_mask, mask_words.data(), &acc.stats,
                                      &fb_buf);
            has_mask = true;
            if (alive == 0) {
              break;
            }
          }
#ifdef TINYLAMB_HAS_LLVM
          if (alive > 0) {
            for (const auto& dp : dbl_preds) {
              alive =
                  EvalDoublePredToMask(chunk, g, dp, has_mask,
                                       mask_words.data(), &acc.stats, &fb_buf);
              has_mask = true;
              if (alive == 0) {
                break;
              }
            }
          }
#endif
          if (alive > 0) {
            for (const auto& sp : str_preds) {
              alive = EvalVarcharInToMask(chunk, g, sp, has_mask,
                                          mask_words.data(), &acc.stats);
              has_mask = true;
              if (alive == 0) {
                break;
              }
            }
          }
          if (alive == 0) {
            ++acc.stats.rgs_pruned_empty;
            continue;
          }
          if (alive == n) {
            all_inside = true;
          }
        }

        acc.count += alive;
        if (agg.shape == PaxDoubleAggShape::kCountStar) {
          ++acc.stats.rgs_jit_executed;
          continue;
        }

#ifdef TINYLAMB_HAS_LLVM
        const int need_cols =
            (agg.shape == PaxDoubleAggShape::kSingleCol) ? 1
            : (agg.shape == PaxDoubleAggShape::kMulConstMinusColMulConstPlusCol)
                ? 3
                : 2;
        CompressedDoubleColDesc d0{}, d1{}, d2{};
        std::array<int64_t, 64> dict0{}, dict1{}, dict2{};
        const bool ok0 = !chunk.CellHasNull(g, agg.col0) &&
                         PrepareCompressedDoubleCol(
                             GetRegionSlice(chunk, g, agg.col0), &d0, &dict0);
        const bool ok1 = need_cols < 2 ||
                         (!chunk.CellHasNull(g, agg.col1) &&
                          PrepareCompressedDoubleCol(
                              GetRegionSlice(chunk, g, agg.col1), &d1, &dict1));
        const bool ok2 = need_cols < 3 ||
                         (!chunk.CellHasNull(g, agg.col2) &&
                          PrepareCompressedDoubleCol(
                              GetRegionSlice(chunk, g, agg.col2), &d2, &dict2));
        const bool consts_ok =
            agg.shape != PaxDoubleAggShape::kMulConstMinusColMulConstPlusCol ||
            (AlpScaledConstIsExactInt64(agg.k0, d1.factor) &&
             AlpScaledConstIsExactInt64(agg.k1, d2.factor));
        if (ok0 && ok1 && ok2 && consts_ok) {
          if (auto fn = GetAlpDoubleAggKernel(
                  agg.shape, d0.mantissa.kind, d0.mantissa.width,
                  d1.mantissa.kind, d1.mantissa.width, d2.mantissa.kind,
                  d2.mantissa.width, all_inside, &acc.stats.compile_ms)) {
            acc.sum +=
                fn(mask_words.data(), n, d0.mantissa.payload, d0.mantissa.base,
                   d0.mantissa.safe_n, d0.mantissa.dict_vals, d0.factor,
                   d1.mantissa.payload, d1.mantissa.base, d1.mantissa.safe_n,
                   d1.mantissa.dict_vals, d1.factor, d2.mantissa.payload,
                   d2.mantissa.base, d2.mantissa.safe_n, d2.mantissa.dict_vals,
                   d2.factor, agg.k0, agg.k1);
            ++acc.stats.rgs_jit_executed;
            continue;
          }
        }
#endif

        // Verified fallback via raw double bits decode
        const uint64_t col_bytes = static_cast<uint64_t>(n) * sizeof(double);
        b0.resize(n);
        chunk.DecodeInt64ColumnRg(agg.col0, g, b0.data());
        RecordFallbackDecomp(&acc.stats,
                             GetRegionSlice(chunk, g, agg.col0).scheme,
                             PaxJitOpKind::kFusedDoubleAgg, n, col_bytes,
                             /*bump_rg=*/true);
        if (agg.shape != PaxDoubleAggShape::kSingleCol) {
          b1.resize(n);
          chunk.DecodeInt64ColumnRg(agg.col1, g, b1.data());
          RecordFallbackDecomp(&acc.stats,
                               GetRegionSlice(chunk, g, agg.col1).scheme,
                               PaxJitOpKind::kFusedDoubleAgg, n, col_bytes,
                               /*bump_rg=*/false);
        }
        if (agg.shape == PaxDoubleAggShape::kMulConstMinusColMulConstPlusCol) {
          b2.resize(n);
          chunk.DecodeInt64ColumnRg(agg.col2, g, b2.data());
          RecordFallbackDecomp(&acc.stats,
                               GetRegionSlice(chunk, g, agg.col2).scheme,
                               PaxJitOpKind::kFusedDoubleAgg, n, col_bytes,
                               /*bump_rg=*/false);
        }
        const uint32_t nwords = (n + 63) / 64;
        for (uint32_t wi = 0; wi < nwords; ++wi) {
          uint64_t w = all_inside
                           ? ((n - (wi * 64) >= 64)
                                  ? ~0ULL
                                  : ((uint64_t{1} << (n - wi * 64)) - 1ULL))
                           : mask_words[wi];
          while (w != 0) {
            const auto bit = static_cast<uint32_t>(std::countr_zero(w));
            w &= w - 1;
            const uint32_t row = (wi * 64) + bit;
            double v0 = 0.0, v1 = 0.0, v2 = 0.0;
            std::memcpy(&v0, &b0[row], sizeof(v0));
            if (agg.shape == PaxDoubleAggShape::kSingleCol) {
              acc.sum += v0;
            } else {
              std::memcpy(&v1, &b1[row], sizeof(v1));
              if (agg.shape == PaxDoubleAggShape::kMulTwoCols) {
                acc.sum += v0 * v1;
              } else if (agg.shape == PaxDoubleAggShape::kMulConstMinusCol) {
                acc.sum += v0 * (agg.k0 - v1);
              } else {
                std::memcpy(&v2, &b2[row], sizeof(v2));
                acc.sum += v0 * (agg.k0 - v1) * (agg.k1 + v2);
              }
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

  for (const auto& a : accs) {
    res.count += a.count;
    res.sum += a.sum;
    res.stats.rgs_pruned_empty += a.stats.rgs_pruned_empty;
    res.stats.rgs_pruned_full += a.stats.rgs_pruned_full;
    res.stats.rgs_jit_executed += a.stats.rgs_jit_executed;
    res.stats.rgs_jit_direct_compressed += a.stats.rgs_jit_direct_compressed;
    res.stats.rgs_jit_decompressed += a.stats.rgs_jit_decompressed;
    res.stats.decompressed_rows += a.stats.decompressed_rows;
    res.stats.decompressed_bytes += a.stats.decompressed_bytes;
    res.stats.rgs_fallback += a.stats.rgs_fallback;
    res.stats.compile_ms += a.stats.compile_ms;
  }
  return res;
}

PaxJitQ1DoubleResult PaxCompressedJit::FusedTpchQ1Double(
    const PaxChunk& chunk, slot_t col_shipdate, int64_t shipdate_le,
    slot_t col_returnflag, slot_t col_linestatus, slot_t col_quantity,
    slot_t col_extendedprice, slot_t col_discount, slot_t col_tax,
    int threads) {
  PaxJitQ1DoubleResult res;
  ScopedPaxJitQueryRecord query_rec(&res.stats);
  const auto& f = chunk.GetFooter();
  const uint32_t rg_count = f.row_group_count;
  res.stats.rgs_total = rg_count;

  const PaxIntRangePred sd_pred{.col = col_shipdate,
                                .has_lo = false,
                                .has_hi = true,
                                .hi_inclusive = true,
                                .hi = shipdate_le};
  const ClosedRange sd_range = NormalizeRange(sd_pred);

  const size_t nworkers =
      (threads > 1 && rg_count >= 16)
          ? std::min<size_t>(static_cast<size_t>(threads), rg_count)
          : 1;
  struct alignas(64) WorkerQ1 {
    std::map<std::pair<std::string, std::string>, PaxJitQ1DoubleGroup> groups;
    PaxJitStats stats;
  };
  std::vector<WorkerQ1> workers(nworkers);
  alignas(64) std::atomic<uint32_t> next_rg{0};
  constexpr uint32_t kMorselRgs = 4;

  auto run_worker = [&](size_t wid) {
    auto& w = workers[wid];
    std::array<uint64_t, 16> mask_words{};
    std::vector<int64_t> fb_buf;

    while (true) {
      const uint32_t begin =
          next_rg.fetch_add(kMorselRgs, std::memory_order_relaxed);
      if (begin >= rg_count) {
        break;
      }
      const uint32_t end = std::min(rg_count, begin + kMorselRgs);
      for (uint32_t g = begin; g < end; ++g) {
        const uint32_t n = f.row_counts[g];
        if (n == 0) {
          continue;
        }

        const int zm = ClassifyZoneMap(chunk, g, col_shipdate, sd_range);
        if (zm == 0) {
          ++w.stats.rgs_pruned_empty;
          continue;
        }
        bool all_inside = (zm == 1);
        uint32_t alive_rows = n;
        if (!all_inside) {
          const uint32_t alive =
              EvalIntPredToMask(chunk, g, sd_pred, sd_range, false,
                                mask_words.data(), &w.stats, &fb_buf);
          if (alive == 0) {
            ++w.stats.rgs_pruned_empty;
            continue;
          }
          alive_rows = alive;
          if (alive == n) {
            all_inside = true;
          }
        }

#ifdef TINYLAMB_HAS_LLVM
        const RegionSlice rf_reg = GetRegionSlice(chunk, g, col_returnflag);
        const RegionSlice ls_reg = GetRegionSlice(chunk, g, col_linestatus);
        if ((rf_reg.scheme == PaxChunk::Scheme::kOpDict ||
             rf_reg.scheme == PaxChunk::Scheme::kDict) &&
            (ls_reg.scheme == PaxChunk::Scheme::kOpDict ||
             ls_reg.scheme == PaxChunk::Scheme::kDict) &&
            !chunk.CellHasNull(g, col_returnflag) &&
            !chunk.CellHasNull(g, col_linestatus) &&
            !chunk.CellHasNull(g, col_quantity) &&
            !chunk.CellHasNull(g, col_extendedprice) &&
            !chunk.CellHasNull(g, col_discount) &&
            !chunk.CellHasNull(g, col_tax)) {
          const auto rf_pd = ParseVarcharDict(rf_reg);
          const auto ls_pd = ParseVarcharDict(ls_reg);
          CompressedDoubleColDesc qty_d{}, ext_d{}, disc_d{}, tax_d{};
          std::array<int64_t, 64> qdict{}, edict{}, ddict{}, tdict{};
          if (rf_pd.valid && ls_pd.valid && rf_pd.ncodes > 0 &&
              rf_pd.ncodes <= 4 && ls_pd.ncodes > 0 && ls_pd.ncodes <= 4 &&
              PrepareCompressedDoubleCol(GetRegionSlice(chunk, g, col_quantity),
                                         &qty_d, &qdict) &&
              PrepareCompressedDoubleCol(
                  GetRegionSlice(chunk, g, col_extendedprice), &ext_d,
                  &edict) &&
              PrepareCompressedDoubleCol(GetRegionSlice(chunk, g, col_discount),
                                         &disc_d, &ddict) &&
              PrepareCompressedDoubleCol(GetRegionSlice(chunk, g, col_tax),
                                         &tax_d, &tdict)) {
            const auto disc_scale =
                static_cast<int64_t>(std::llround(disc_d.factor));
            const auto tax_scale =
                static_cast<int64_t>(std::llround(tax_d.factor));
            if (Q1DoubleMantissasFit(qty_d.mantissa, ext_d.mantissa,
                                     disc_d.mantissa, disc_scale,
                                     tax_d.mantissa, tax_scale, alive_rows)) {
              if (auto fn = GetQ1DoubleFusedKernel(
                      rf_pd.cw, ls_pd.cw, qty_d.mantissa.kind,
                      qty_d.mantissa.width, ext_d.mantissa.kind,
                      ext_d.mantissa.width, disc_d.mantissa.kind,
                      disc_d.mantissa.width, tax_d.mantissa.kind,
                      tax_d.mantissa.width, all_inside, &w.stats.compile_ms)) {
                std::array<Q1IntSlot, 16> slots{};
                const uint32_t rf_sn =
                    SafeBitUnpackCount(rf_pd.codes_bytes, n, rf_pd.cw);
                const uint32_t ls_sn =
                    SafeBitUnpackCount(ls_pd.codes_bytes, n, ls_pd.cw);
                fn(mask_words.data(), n, rf_pd.codes, rf_sn, ls_pd.codes, ls_sn,
                   qty_d.mantissa.payload, qty_d.mantissa.base,
                   qty_d.mantissa.safe_n, qty_d.mantissa.dict_vals,
                   ext_d.mantissa.payload, ext_d.mantissa.base,
                   ext_d.mantissa.safe_n, ext_d.mantissa.dict_vals,
                   disc_d.mantissa.payload, disc_d.mantissa.base,
                   disc_d.mantissa.safe_n, disc_d.mantissa.dict_vals,
                   disc_scale, tax_d.mantissa.payload, tax_d.mantissa.base,
                   tax_d.mantissa.safe_n, tax_d.mantissa.dict_vals, tax_scale,
                   slots.data());
                const double inv_qty = 1.0 / qty_d.factor;
                const double inv_ext = 1.0 / ext_d.factor;
                const double inv_disc = 1.0 / disc_d.factor;
                const double inv_dp = 1.0 / (ext_d.factor * disc_d.factor);
                const double inv_chg =
                    1.0 / (ext_d.factor * disc_d.factor * tax_d.factor);
                for (uint16_t rfc = 0; rfc < rf_pd.ncodes; ++rfc) {
                  for (uint16_t lsc = 0; lsc < ls_pd.ncodes; ++lsc) {
                    const auto& s = slots[(rfc << 2U) | lsc];
                    if (s.count == 0) {
                      continue;
                    }
                    auto& dst = w.groups[{std::string(rf_pd.entries[rfc]),
                                          std::string(ls_pd.entries[lsc])}];
                    if (dst.count_order == 0) {
                      dst.returnflag = std::string(rf_pd.entries[rfc]);
                      dst.linestatus = std::string(ls_pd.entries[lsc]);
                    }
                    dst.sum_qty += static_cast<double>(s.sum_qty) * inv_qty;
                    dst.sum_base_price +=
                        static_cast<double>(s.sum_ext) * inv_ext;
                    dst.sum_disc_price +=
                        static_cast<double>(s.sum_dp) * inv_dp;
                    dst.sum_charge += static_cast<double>(s.sum_chg) * inv_chg;
                    dst.sum_disc += static_cast<double>(s.sum_disc) * inv_disc;
                    dst.count_order += static_cast<uint64_t>(s.count);
                  }
                }
                ++w.stats.rgs_jit_executed;
                continue;
              }
            }
          }
        }
#endif
        ++w.stats.rgs_fallback;
      }
    }
  };

  if (const Status st = RunPaxParallelTasks(nworkers, std::ref(run_worker));
      !st.ok()) {
    res.status = st;
    res.stats.rgs_fallback = rg_count;
    return res;
  }

  std::map<std::pair<std::string, std::string>, PaxJitQ1DoubleGroup> merged;
  for (const auto& w : workers) {
    res.stats.rgs_pruned_empty += w.stats.rgs_pruned_empty;
    res.stats.rgs_pruned_full += w.stats.rgs_pruned_full;
    res.stats.rgs_jit_executed += w.stats.rgs_jit_executed;
    res.stats.rgs_jit_direct_compressed += w.stats.rgs_jit_direct_compressed;
    res.stats.rgs_jit_decompressed += w.stats.rgs_jit_decompressed;
    res.stats.decompressed_rows += w.stats.decompressed_rows;
    res.stats.decompressed_bytes += w.stats.decompressed_bytes;
    res.stats.rgs_fallback += w.stats.rgs_fallback;
    res.stats.compile_ms += w.stats.compile_ms;
    for (const auto& [k, g] : w.groups) {
      auto& dst = merged[k];
      if (dst.count_order == 0) {
        dst.returnflag = g.returnflag;
        dst.linestatus = g.linestatus;
      }
      dst.sum_qty += g.sum_qty;
      dst.sum_base_price += g.sum_base_price;
      dst.sum_disc_price += g.sum_disc_price;
      dst.sum_charge += g.sum_charge;
      dst.sum_disc += g.sum_disc;
      dst.count_order += g.count_order;
    }
  }
  res.groups.reserve(merged.size());
  for (auto& [k, g] : merged) {
    res.groups.push_back(std::move(g));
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

  // Precompute global row start offset per row group.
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
          // Evaluate VARCHAR OpDict predicates first (1-3 bit codes, ultra-fast
          // and highly selective on TPC-H Q19/Q12), then INT64/DATE, then
          // DOUBLE!
          for (const auto& sp : str_preds) {
            alive = EvalVarcharInToMask(chunk, g, sp, has_mask,
                                        mask_words.data(), &w.stats);
            has_mask = true;
            if (alive == 0) {
              break;
            }
          }
          if (alive > 0) {
            for (size_t pi = 0; pi < int_preds.size(); ++pi) {
              if (ClassifyZoneMap(chunk, g, int_preds[pi].col,
                                  int_ranges[pi]) == 1) {
                continue;
              }
              alive = EvalIntPredToMask(chunk, g, int_preds[pi], int_ranges[pi],
                                        has_mask, mask_words.data(), &w.stats,
                                        &fb_buf);
              has_mask = true;
              if (alive == 0) {
                break;
              }
            }
          }
#ifdef TINYLAMB_HAS_LLVM
          if (alive > 0) {
            for (const auto& dp : dbl_preds) {
              alive = EvalDoublePredToMask(
                  chunk, g, dp, has_mask, mask_words.data(), &w.stats, &fb_buf);
              has_mask = true;
              if (alive == 0) {
                break;
              }
            }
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

  size_t total_out = 0;
  for (const auto& w : workers) {
    res.stats.Merge(w.stats);
  }
  for (const auto& mr : morsel_rows) {
    total_out += mr.size();
  }
  res.row_indices.reserve(total_out);
  for (const auto& mr : morsel_rows) {
    res.row_indices.insert(res.row_indices.end(), mr.begin(), mr.end());
  }
  return res;
}

// ============================================================================
// Direct PaxNativeBlock / PaxNativeSubRegion LLVM ORC JIT Execution
// Covers ALL 68 PaxChunk::Scheme encodings (INT64/DATE, DOUBLE, VARCHAR).
// ============================================================================

namespace {

RegionSlice SubRegionToSlice(const PaxNativeSubRegion& sub) noexcept {
  RegionSlice reg;
  reg.begin = sub.bytes.empty() ? nullptr : sub.bytes.data();
  reg.end = sub.bytes.empty() ? nullptr : (sub.bytes.data() + sub.bytes.size());
  reg.scheme = sub.scheme;
  reg.param = sub.param;
  reg.rows = sub.row_count;
  return reg;
}

}  // namespace

uint32_t PaxCompressedJit::FilterMaskSubRegion(const PaxNativeSubRegion& sub,
                                               const PaxIntRangePred& pred,
                                               bool and_mode,
                                               uint64_t* mask_words,
                                               PaxJitStats* stats) {
  PaxJitStats local_stats;
  PaxJitStats* st = (stats != nullptr) ? stats : &local_stats;
  ScopedPaxJitQueryDeltaRecord query_rec(st);
  const uint32_t n = sub.row_count;
  const uint32_t nwords = (n + 63) / 64;
  if (n == 0 || mask_words == nullptr) {
    return 0;
  }
  if (query_rec.IsRoot()) {
    ++st->rgs_total;
  }
  const ClosedRange r = NormalizeRange(pred);
  if (r.empty) {
    std::memset(mask_words, 0, nwords * sizeof(uint64_t));
    ++st->rgs_pruned_empty;
    return 0;
  }
#ifdef TINYLAMB_HAS_LLVM
  const RegionSlice reg = SubRegionToSlice(sub);
  if (reg.scheme == PaxChunk::Scheme::kConst && reg.Size() >= 8) {
    const auto v = static_cast<int64_t>(ReadBE64(reg.begin));
    if (v < r.lo || v > r.hi) {
      std::memset(mask_words, 0, nwords * sizeof(uint64_t));
      ++st->rgs_pruned_empty;
      return 0;
    }
    RecordDirectCompressed(st, reg.scheme, PaxJitOpKind::kFilterIntMask);
    if (!and_mode) {
      for (uint32_t wi = 0; wi < nwords; ++wi) {
        const uint32_t rem = n - (wi * 64);
        mask_words[wi] = (rem >= 64) ? ~0ULL : ((uint64_t{1} << rem) - 1ULL);
      }
      return n;
    }
    return PopcountMaskWords(mask_words, nwords);
  }
  if (reg.scheme == PaxChunk::Scheme::kBitWeave && reg.Size() >= 9) {
    const auto base = static_cast<int64_t>(ReadBE64(reg.begin));
    const uint32_t w = static_cast<uint8_t>(reg.begin[8]);
    if (w >= 1 && w <= 56) {
      const uint64_t max_off = (uint64_t{1} << w) - 1ULL;
      uint64_t u_lo = 0, u_hi = 0;
      const int proj = ProjectRangeToOffset(r, base, max_off, &u_lo, &u_hi);
      if (proj == 0) {
        std::memset(mask_words, 0, nwords * sizeof(uint64_t));
        ++st->rgs_pruned_empty;
        return 0;
      }
      if (proj == 1) {
        ++st->rgs_pruned_full;
        if (!and_mode) {
          for (uint32_t wi = 0; wi < nwords; ++wi) {
            const uint32_t rem = n - (wi * 64);
            mask_words[wi] =
                (rem >= 64) ? ~0ULL : ((uint64_t{1} << rem) - 1ULL);
          }
          return n;
        }
        return PopcountMaskWords(mask_words, nwords);
      }
      if (proj == 2) {
        if (auto fn = GetBitWeaveMaskKernel(w, and_mode, &st->compile_ms)) {
          const uint32_t safe_n = SafeBitUnpackCount(reg.Size() - 9, n, w);
          RecordDirectCompressed(st, reg.scheme, PaxJitOpKind::kFilterIntMask);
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
      ++st->rgs_pruned_empty;
      return 0;
    }
    if (proj == 1) {
      ++st->rgs_pruned_full;
      if (!and_mode) {
        for (uint32_t wi = 0; wi < nwords; ++wi) {
          const uint32_t rem = n - (wi * 64);
          mask_words[wi] = (rem >= 64) ? ~0ULL : ((uint64_t{1} << rem) - 1ULL);
        }
        return n;
      }
      return PopcountMaskWords(mask_words, nwords);
    }
    if (proj == 2) {
      if (auto fn = GetForBpMaskKernel(reg.param, and_mode, &st->compile_ms)) {
        RecordDirectCompressed(st, reg.scheme, PaxJitOpKind::kFilterIntMask);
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
        ++st->rgs_pruned_empty;
        return 0;
      }
      if (auto fn = GetDict64MaskKernel(pd.cw, and_mode, &st->compile_ms)) {
        const uint32_t safe_n = SafeBitUnpackCount(pd.codes_bytes, n, pd.cw);
        RecordDirectCompressed(st, reg.scheme, PaxJitOpKind::kFilterIntMask);
        return fn(pd.codes, n, safe_n, pass_mask, mask_words);
      }
    }
  }
  if (reg.scheme == PaxChunk::Scheme::kPlain &&
      reg.Size() >= static_cast<size_t>(n) * 8) {
    if (auto fn = GetPlainMaskKernel(and_mode, &st->compile_ms)) {
      RecordDirectCompressed(st, reg.scheme, PaxJitOpKind::kFilterIntMask);
      return fn(reinterpret_cast<const uint8_t*>(reg.begin), n, r.lo, r.hi,
                mask_words);
    }
  }
  if (reg.scheme == PaxChunk::Scheme::kBitmap &&
      reg.Size() >= 16 + ((static_cast<size_t>(n) + 7) / 8)) {
    const auto tval = static_cast<int64_t>(ReadBE64(reg.begin));
    const auto fval = static_cast<int64_t>(ReadBE64(reg.begin + 8));
    const bool tok = (tval >= r.lo && tval <= r.hi);
    const bool fok = (fval >= r.lo && fval <= r.hi);
    if (!tok && !fok) {
      std::memset(mask_words, 0, nwords * sizeof(uint64_t));
      ++st->rgs_pruned_empty;
      return 0;
    }
    if (tok && fok) {
      ++st->rgs_pruned_full;
      if (!and_mode) {
        for (uint32_t wi = 0; wi < nwords; ++wi) {
          const uint32_t rem = n - (wi * 64);
          mask_words[wi] = (rem >= 64) ? ~0ULL : ((uint64_t{1} << rem) - 1ULL);
        }
        return n;
      }
      return PopcountMaskWords(mask_words, nwords);
    }
    if (auto fn =
            GetBitmapMaskKernel(/*invert=*/!tok, and_mode, &st->compile_ms)) {
      RecordDirectCompressed(st, reg.scheme, PaxJitOpKind::kFilterIntMask);
      return fn(reinterpret_cast<const uint8_t*>(reg.begin + 16), n,
                mask_words);
    }
  }
  if (n <= PaxChunk::kRowGroupSize && reg.begin != nullptr) {
    if (auto fn = GetUniversalIntMaskKernel(and_mode, &st->compile_ms)) {
      RecordDecompressedJit(st, reg.scheme, PaxJitOpKind::kFilterIntMask, n,
                            static_cast<uint64_t>(n) * sizeof(int64_t));
      return fn(&DecodePaxSubRegionNumeric, reg.begin, reg.Size(),
                static_cast<uint32_t>(reg.scheme), reg.param, n, r.lo, r.hi,
                mask_words);
    }
  }
#endif
  RecordFallbackDecomp(st, sub.scheme, PaxJitOpKind::kFilterIntMask, n,
                       static_cast<uint64_t>(n) * sizeof(int64_t));
  std::vector<int64_t> tmp(n, 0);
  if (!DecodePaxSubRegionNumeric(sub.bytes.data(), sub.bytes.size(), sub.scheme,
                                 sub.param, n, tmp.data())) {
    std::memset(mask_words, 0, nwords * sizeof(uint64_t));
    return 0;
  }
  uint32_t alive = 0;
  for (uint32_t wi = 0; wi < nwords; ++wi) {
    const uint32_t base_r = wi * 64;
    const uint32_t wlen = std::min<uint32_t>(64, n - base_r);
    uint64_t word = 0;
    for (uint32_t bi = 0; bi < wlen; ++bi) {
      const int64_t v = tmp[base_r + bi];
      if (v >= r.lo && v <= r.hi) {
        word |= (uint64_t{1} << bi);
      }
    }
    const uint64_t out_w = and_mode ? (mask_words[wi] & word) : word;
    mask_words[wi] = out_w;
    alive += static_cast<uint32_t>(std::popcount(out_w));
  }
  return alive;
}

uint32_t PaxCompressedJit::FilterMaskDoubleSubRegion(
    const PaxNativeSubRegion& sub, const PaxDoubleRangePred& pred,
    bool and_mode, uint64_t* mask_words, PaxJitStats* stats) {
  PaxJitStats local_stats;
  PaxJitStats* st = (stats != nullptr) ? stats : &local_stats;
  ScopedPaxJitQueryDeltaRecord query_rec(st);
  const uint32_t n = sub.row_count;
  const uint32_t nwords = (n + 63) / 64;
  if (n == 0 || mask_words == nullptr) {
    return 0;
  }
  if (query_rec.IsRoot()) {
    ++st->rgs_total;
  }
#ifdef TINYLAMB_HAS_LLVM
  const RegionSlice reg = SubRegionToSlice(sub);
  const auto alp = ParseZeroExcAlp(reg);
  if (alp.valid) {
    ClosedRange mr;
    if (DoubleRangeToAlpMantissaRange(pred, alp.exp, &mr)) {
      if (mr.empty) {
        std::memset(mask_words, 0, nwords * sizeof(uint64_t));
        ++st->rgs_pruned_empty;
        return 0;
      }
      if (alp.backend == PaxChunk::Scheme::kBitWeave && alp.inner.Size() >= 9) {
        const auto base = static_cast<int64_t>(ReadBE64(alp.inner.begin));
        const uint32_t w = static_cast<uint8_t>(alp.inner.begin[8]);
        if (w >= 1 && w <= 56) {
          uint64_t u_lo = 0, u_hi = 0;
          const int proj = ProjectRangeToOffset(
              mr, base, (uint64_t{1} << w) - 1ULL, &u_lo, &u_hi);
          if (proj == 0) {
            std::memset(mask_words, 0, nwords * sizeof(uint64_t));
            ++st->rgs_pruned_empty;
            return 0;
          }
          if (proj == 2) {
            if (auto fn = GetBitWeaveMaskKernel(w, and_mode, &st->compile_ms)) {
              const uint32_t safe_n =
                  SafeBitUnpackCount(alp.inner.Size() - 9, n, w);
              RecordDirectCompressed(st, reg.scheme,
                                     PaxJitOpKind::kFilterDoubleMask);
              return fn(reinterpret_cast<const uint8_t*>(alp.inner.begin + 9),
                        n, safe_n, u_lo, u_hi - u_lo, mask_words);
            }
          }
        }
      }
    }
  }
  if (n <= PaxChunk::kRowGroupSize && reg.begin != nullptr) {
    if (auto fn = GetUniversalDoubleMaskKernel(pred.has_lo, pred.lo_inclusive,
                                               pred.has_hi, pred.hi_inclusive,
                                               and_mode, &st->compile_ms)) {
      RecordDecompressedJit(st, reg.scheme, PaxJitOpKind::kFilterDoubleMask, n,
                            static_cast<uint64_t>(n) * sizeof(double));
      return fn(&DecodePaxSubRegionNumeric, reg.begin, reg.Size(),
                static_cast<uint32_t>(reg.scheme), reg.param, n, pred.lo,
                pred.hi, mask_words);
    }
  }
#endif
  RecordFallbackDecomp(st, sub.scheme, PaxJitOpKind::kFilterDoubleMask, n,
                       static_cast<uint64_t>(n) * sizeof(double));
  std::vector<int64_t> tmp(n, 0);
  if (!DecodePaxSubRegionNumeric(sub.bytes.data(), sub.bytes.size(), sub.scheme,
                                 sub.param, n, tmp.data())) {
    std::memset(mask_words, 0, nwords * sizeof(uint64_t));
    return 0;
  }
  uint32_t alive = 0;
  for (uint32_t wi = 0; wi < nwords; ++wi) {
    const uint32_t base_r = wi * 64;
    const uint32_t wlen = std::min<uint32_t>(64, n - base_r);
    uint64_t word = 0;
    for (uint32_t bi = 0; bi < wlen; ++bi) {
      double v = 0.0;
      std::memcpy(&v, &tmp[base_r + bi], sizeof(v));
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
}

uint32_t PaxCompressedJit::FilterMaskVarcharSubRegion(
    const PaxNativeSubRegion& sub, const PaxVarcharInPred& pred, bool and_mode,
    uint64_t* mask_words, PaxJitStats* stats) {
  PaxJitStats local_stats;
  PaxJitStats* st = (stats != nullptr) ? stats : &local_stats;
  ScopedPaxJitQueryDeltaRecord query_rec(st);
  const uint32_t n = sub.row_count;
  const uint32_t nwords = (n + 63) / 64;
  if (n == 0 || mask_words == nullptr) {
    return 0;
  }
  if (query_rec.IsRoot()) {
    ++st->rgs_total;
  }
  if (pred.values.empty()) {
    std::memset(mask_words, 0, nwords * sizeof(uint64_t));
    ++st->rgs_pruned_empty;
    return 0;
  }
#ifdef TINYLAMB_HAS_LLVM
  const RegionSlice reg = SubRegionToSlice(sub);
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
        ++st->rgs_pruned_empty;
        return 0;
      }
      if (auto fn = GetDict64MaskKernel(pd.cw, and_mode, &st->compile_ms)) {
        const uint32_t safe_n = SafeBitUnpackCount(pd.codes_bytes, n, pd.cw);
        RecordDirectCompressed(st, reg.scheme,
                               PaxJitOpKind::kFilterVarcharInMask);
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
        ++st->rgs_pruned_empty;
        return 0;
      }
      RecordDirectCompressed(st, reg.scheme,
                             PaxJitOpKind::kFilterVarcharInMask);
      if (!and_mode) {
        for (uint32_t wi = 0; wi < nwords; ++wi) {
          const uint32_t rem = n - (wi * 64);
          mask_words[wi] = (rem >= 64) ? ~0ULL : ((uint64_t{1} << rem) - 1ULL);
        }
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
                            n, decomp_bytes);
      return alive;
    }
  }
#endif
  uint32_t alive = 0;
  uint64_t decomp_bytes = 0;
  (void)MatchPaxSubRegionVarcharIn(sub.bytes.data(), sub.bytes.size(),
                                   sub.scheme, sub.param, n, pred.values.data(),
                                   pred.values.size(), and_mode, mask_words,
                                   &alive, &decomp_bytes);
  RecordFallbackDecomp(st, sub.scheme, PaxJitOpKind::kFilterVarcharInMask, n,
                       decomp_bytes);
  return alive;
}

PaxJitColumnAggResult PaxCompressedJit::FilterCountSumBlock(
    const PaxNativeBlock& block, const PaxIntRangePred& pred) {
  PaxJitColumnAggResult res;
  ScopedPaxJitQueryRecord query_rec(&res.stats);
  res.stats.rgs_total = block.subs.size();
  const ClosedRange r = NormalizeRange(pred);
  if (r.empty) {
    res.stats.rgs_pruned_empty = block.subs.size();
    return res;
  }
  for (const PaxNativeSubRegion& sub : block.subs) {
    const uint32_t n = sub.row_count;
    if (n == 0) {
      continue;
    }
    const RegionSlice reg = SubRegionToSlice(sub);
    if (reg.scheme == PaxChunk::Scheme::kConst && reg.Size() >= 8) {
      const auto v = static_cast<int64_t>(ReadBE64(reg.begin));
      if (v >= r.lo && v <= r.hi) {
        res.count += n;
        res.sum += static_cast<__int128_t>(v) * static_cast<__int128_t>(n);
      }
      RecordDirectCompressed(&res.stats, reg.scheme,
                             PaxJitOpKind::kFilterCountSumInt);
      continue;
    }
    if (reg.scheme == PaxChunk::Scheme::kArith && reg.param == 0 &&
        reg.Size() >= 23) {
      const auto a = static_cast<int64_t>(ReadBE64(reg.begin));
      const auto d = static_cast<int64_t>(ReadBE64(reg.begin + 8));
      if (d > 0) {
        const __int128_t last =
            static_cast<__int128_t>(a) +
            (static_cast<__int128_t>(n - 1) * static_cast<__int128_t>(d));
        if (last <=
            static_cast<__int128_t>(std::numeric_limits<int64_t>::max())) {
          __int128_t i_lo = 0;
          if (r.lo > a) {
            i_lo = (static_cast<__int128_t>(r.lo) - a + d - 1) / d;
          }
          __int128_t i_hi = static_cast<__int128_t>(n) - 1;
          if (r.hi < a) {
            i_hi = -1;
          } else if (static_cast<__int128_t>(r.hi) < last) {
            i_hi = (static_cast<__int128_t>(r.hi) - a) / d;
          }
          const __int128_t n128 = n;
          if (i_lo <= i_hi && i_hi >= 0 && i_lo < n128) {
            const __int128_t cnt = i_hi - i_lo + 1;
            const __int128_t first_v = static_cast<__int128_t>(a) + (i_lo * d);
            const __int128_t last_v = static_cast<__int128_t>(a) + (i_hi * d);
            res.count += static_cast<uint64_t>(cnt);
            res.sum += cnt * (first_v + last_v) / 2;
          }
          RecordDirectCompressed(&res.stats, reg.scheme,
                                 PaxJitOpKind::kFilterCountSumInt);
          continue;
        }
      }
    }
    if (reg.scheme == PaxChunk::Scheme::kBp128 && reg.begin != nullptr) {
      pax_detail::Bp128Region parsed;
      if (pax_detail::ParseBp128Region(reg.begin, n, reg.param, reg.end,
                                       &parsed)) {
        uint64_t rg_cnt = 0;
        __int128_t rg_sum = 0;
        bool ok = true;
        for (uint32_t b = 0; b < parsed.block_count; ++b) {
          const pax_detail::Bp128Block& blk = parsed.blocks[b];
          if (blk.minimum > blk.maximum) {
            ok = false;
            break;
          }
          if (blk.maximum < r.lo || blk.minimum > r.hi) {
            continue;
          }
          if (blk.minimum >= r.lo && blk.maximum <= r.hi) {
            rg_cnt += blk.rows;
            rg_sum += static_cast<__int128_t>(pax_detail::Bp128BlockSum(blk));
            continue;
          }
          std::array<int64_t, pax_detail::kBp128BlockRows> dec{};
          pax_detail::DecodeBp128Block(parsed, b, dec.data());
          for (uint32_t i = 0; i < blk.rows; ++i) {
            if (dec[i] >= r.lo && dec[i] <= r.hi) {
              ++rg_cnt;
              rg_sum += static_cast<__int128_t>(dec[i]);
            }
          }
        }
        if (ok) {
          res.count += rg_cnt;
          res.sum += rg_sum;
          RecordDirectCompressed(&res.stats, reg.scheme,
                                 PaxJitOpKind::kFilterCountSumInt);
          continue;
        }
      }
    }
    if (reg.scheme == PaxChunk::Scheme::kFastPfor && reg.begin != nullptr) {
      pax_detail::FastPforRegion parsed;
      if (pax_detail::ParseFastPforRegion(reg.begin, n, reg.param, reg.end,
                                          &parsed)) {
        uint64_t rg_cnt = 0;
        __int128_t rg_sum = 0;
        bool ok = true;
        for (uint32_t b = 0; b < parsed.block_count; ++b) {
          const pax_detail::FastPforBlock& blk = parsed.blocks[b];
          if (blk.minimum > blk.maximum) {
            ok = false;
            break;
          }
          if (blk.maximum < r.lo || blk.minimum > r.hi) {
            continue;
          }
          if (blk.minimum >= r.lo && blk.maximum <= r.hi) {
            rg_cnt += blk.rows;
            rg_sum += static_cast<__int128_t>(blk.sum);
            continue;
          }
          std::array<int64_t, pax_detail::kFastPforBlockRows> dec{};
          pax_detail::FastPforDecodeBlock(blk, dec.data());
          for (uint32_t i = 0; i < blk.rows; ++i) {
            if (dec[i] >= r.lo && dec[i] <= r.hi) {
              ++rg_cnt;
              rg_sum += static_cast<__int128_t>(dec[i]);
            }
          }
        }
        if (ok) {
          res.count += rg_cnt;
          res.sum += rg_sum;
          RecordDirectCompressed(&res.stats, reg.scheme,
                                 PaxJitOpKind::kFilterCountSumInt);
          continue;
        }
      }
    }
    if (reg.scheme == PaxChunk::Scheme::kDeltaFastPfor &&
        reg.begin != nullptr) {
      pax_detail::DeltaFastPforRegion parsed;
      if (pax_detail::ParseDeltaFastPforRegion(reg.begin, n, reg.param, reg.end,
                                               &parsed)) {
        uint64_t rg_cnt = 0;
        __int128_t rg_sum = 0;
        bool ok = true;
        for (uint32_t b = 0; b < parsed.block_count; ++b) {
          const pax_detail::DeltaFastPforBlock& blk = parsed.blocks[b];
          if (blk.minimum > blk.maximum) {
            ok = false;
            break;
          }
          if (blk.maximum < r.lo || blk.minimum > r.hi) {
            continue;
          }
          if (blk.minimum >= r.lo && blk.maximum <= r.hi) {
            rg_cnt += blk.rows;
            rg_sum += static_cast<__int128_t>(blk.sum);
            continue;
          }
          std::array<int64_t, pax_detail::kDeltaFastPforBlockRows> dec{};
          pax_detail::DeltaFastPforDecodeBlock(blk, dec.data());
          for (uint32_t i = 0; i < blk.rows; ++i) {
            if (dec[i] >= r.lo && dec[i] <= r.hi) {
              ++rg_cnt;
              rg_sum += static_cast<__int128_t>(dec[i]);
            }
          }
        }
        if (ok) {
          res.count += rg_cnt;
          res.sum += rg_sum;
          RecordDirectCompressed(&res.stats, reg.scheme,
                                 PaxJitOpKind::kFilterCountSumInt);
          continue;
        }
      }
    }
#ifdef TINYLAMB_HAS_LLVM
    if (reg.scheme == PaxChunk::Scheme::kBitWeave && reg.Size() >= 9) {
      const auto base = static_cast<int64_t>(ReadBE64(reg.begin));
      const uint32_t w = static_cast<uint8_t>(reg.begin[8]);
      if (w >= 1 && w <= 56) {
        const uint64_t max_off = (uint64_t{1} << w) - 1ULL;
        uint64_t u_lo = 0, u_hi = 0;
        const int proj = ProjectRangeToOffset(r, base, max_off, &u_lo, &u_hi);
        if (proj == 0) {
          ++res.stats.rgs_pruned_empty;
          continue;
        }
        if (proj == 1) {
          u_lo = 0;
          u_hi = max_off;
        }
        if ((proj == 1 || proj == 2) &&
            (n == 0 || u_hi <= std::numeric_limits<uint64_t>::max() / n)) {
          auto k = GetBitWeaveFilterSumKernel(w, &res.stats.compile_ms);
          if (k && k->fn_ptr != nullptr) {
            const auto fn = reinterpret_cast<BitWeaveFilterSumFn>(k->fn_ptr);
            const uint32_t safe_n = SafeBitUnpackCount(reg.Size() - 9, n, w);
            uint64_t off_sum = 0;
            const uint64_t cnt =
                fn(reinterpret_cast<const uint8_t*>(reg.begin + 9), n, safe_n,
                   u_lo, u_hi - u_lo, &off_sum);
            res.count += cnt;
            res.sum += (static_cast<__int128_t>(cnt) * base) +
                       static_cast<__int128_t>(off_sum);
            RecordDirectCompressed(&res.stats, reg.scheme,
                                   PaxJitOpKind::kFilterCountSumInt);
            continue;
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
        ++res.stats.rgs_pruned_empty;
        continue;
      }
      if (proj == 1) {
        u_lo = 0;
        u_hi = max_off;
      }
      if ((proj == 1 || proj == 2) &&
          (n == 0 || u_hi <= std::numeric_limits<uint64_t>::max() / n)) {
        auto k = GetForBpFilterSumKernel(reg.param, &res.stats.compile_ms);
        if (k && k->fn_ptr != nullptr) {
          const auto fn = reinterpret_cast<ForBpFilterSumFn>(k->fn_ptr);
          uint64_t off_sum = 0;
          const uint64_t cnt =
              fn(reinterpret_cast<const uint8_t*>(reg.begin + 8), n, u_lo,
                 u_hi - u_lo, &off_sum);
          res.count += cnt;
          res.sum += (static_cast<__int128_t>(cnt) * base) +
                     static_cast<__int128_t>(off_sum);
          RecordDirectCompressed(&res.stats, reg.scheme,
                                 PaxJitOpKind::kFilterCountSumInt);
          continue;
        }
      }
    }
    if (reg.scheme == PaxChunk::Scheme::kDict ||
        reg.scheme == PaxChunk::Scheme::kOpDict) {
      const auto pd = ParseIntDict(reg);
      if (pd.valid && pd.ncodes > 0 && pd.ncodes <= 64 && pd.cw >= 1 &&
          pd.cw <= 56) {
        uint64_t pass_mask = 0;
        std::array<int64_t, 64> dict_vals{};
        for (uint16_t c = 0; c < pd.ncodes; ++c) {
          const auto v = static_cast<int64_t>(
              ReadBE64(pd.dict_be64 + (static_cast<size_t>(c) * 8)));
          dict_vals[c] = v;
          if (v >= r.lo && v <= r.hi) {
            pass_mask |= (uint64_t{1} << c);
          }
        }
        if (pass_mask == 0) {
          ++res.stats.rgs_pruned_empty;
          continue;
        }
        if (Dict64SumFitsInt64(dict_vals.data(), pd.ncodes, pass_mask, n)) {
          auto k = GetDict64FilterSumKernel(pd.cw, true, &res.stats.compile_ms);
          if (k && k->fn_ptr != nullptr) {
            const auto fn = reinterpret_cast<Dict64FilterSumFn>(k->fn_ptr);
            const uint32_t safe_n =
                SafeBitUnpackCount(pd.codes_bytes, n, pd.cw);
            int64_t rg_sum = 0;
            const uint64_t cnt =
                fn(pd.codes, n, safe_n, pass_mask, dict_vals.data(), &rg_sum);
            res.count += cnt;
            res.sum += static_cast<__int128_t>(rg_sum);
            RecordDirectCompressed(&res.stats, reg.scheme,
                                   PaxJitOpKind::kFilterCountSumInt);
            continue;
          }
        }
      }
    }
    if (reg.scheme == PaxChunk::Scheme::kEliasFano && reg.Size() >= 17) {
      const auto base = static_cast<int64_t>(ReadBE64(reg.begin));
      const uint64_t maxd = ReadBE64(reg.begin + 8);
      const uint32_t l = static_cast<uint8_t>(reg.begin[16]);
      if (l <= 56) {
        const uint64_t high_max = maxd >> l;
        uint64_t hlen_u64 = 0;
        uint64_t hlen_plus7 = 0;
        const size_t max_hbytes = reg.Size() - 17;
        if (!__builtin_add_overflow(static_cast<uint64_t>(n), high_max,
                                    &hlen_u64) &&
            !__builtin_add_overflow(hlen_u64, uint64_t{7}, &hlen_plus7) &&
            (hlen_plus7 / 8ULL) <= max_hbytes) {
          const auto hbytes = static_cast<size_t>(hlen_plus7 / 8ULL);
          const size_t low_off = 17 + hbytes;
          uint64_t u_lo = 0, u_hi = 0;
          const int proj = ProjectRangeToOffset(r, base, maxd, &u_lo, &u_hi);
          if (proj == 0) {
            ++res.stats.rgs_pruned_empty;
            continue;
          }
          if (proj == 1) {
            u_lo = 0;
            u_hi = maxd;
          }
          if ((proj == 1 || proj == 2) &&
              (n == 0 || u_hi <= std::numeric_limits<uint64_t>::max() / n)) {
            auto k = GetEliasFanoFilterSumKernel(l, &res.stats.compile_ms);
            if (k && k->fn_ptr != nullptr) {
              const auto fn = reinterpret_cast<EliasFanoFilterSumFn>(k->fn_ptr);
              const size_t low_bytes = reg.Size() - low_off;
              const uint32_t safe_low_n =
                  (l == 0) ? n : SafeBitUnpackCount(low_bytes, n, l);
              uint64_t off_sum = 0;
              const uint64_t cnt =
                  fn(reinterpret_cast<const uint8_t*>(reg.begin + 17),
                     reinterpret_cast<const uint8_t*>(reg.begin + low_off), n,
                     safe_low_n, u_lo, u_hi, &off_sum);
              res.count += cnt;
              res.sum += (static_cast<__int128_t>(cnt) *
                          static_cast<__int128_t>(base)) +
                         static_cast<__int128_t>(off_sum);
              RecordDirectCompressed(&res.stats, reg.scheme,
                                     PaxJitOpKind::kFilterCountSumInt);
              continue;
            }
          }
        }
      }
    }
    if (reg.scheme == PaxChunk::Scheme::kLane && reg.param == 0 &&
        reg.Size() >= 40) {
      const uint32_t nd = static_cast<uint8_t>(reg.begin[0]);
      const size_t hdr = 1 + (static_cast<size_t>(nd) * 16) + 7;
      if (nd >= 2 && nd <= 16 && reg.Size() >= hdr) {
        std::array<int64_t, 16> bases{};
        std::array<int64_t, 16> steps{};
        for (uint32_t l = 0; l < nd; ++l) {
          bases[l] = static_cast<int64_t>(
              ReadBE64(reg.begin + 1 + (static_cast<size_t>(l) * 16)));
          steps[l] = static_cast<int64_t>(
              ReadBE64(reg.begin + 1 + (static_cast<size_t>(l) * 16) + 8));
        }
        if (LaneSumFitsInt64(bases.data(), steps.data(), nd, n, r.lo, r.hi)) {
          auto k = GetLaneFilterSumKernel(nd, &res.stats.compile_ms);
          if (k && k->fn_ptr != nullptr) {
            const auto fn = reinterpret_cast<LaneFilterSumFn>(k->fn_ptr);
            int64_t rg_sum = 0;
            const uint64_t cnt =
                fn(bases.data(), steps.data(), n, r.lo, r.hi, &rg_sum);
            res.count += cnt;
            res.sum += static_cast<__int128_t>(rg_sum);
            RecordDirectCompressed(&res.stats, reg.scheme,
                                   PaxJitOpKind::kFilterCountSumInt);
            continue;
          }
        }
      }
    }
    if (reg.scheme == PaxChunk::Scheme::kRle && reg.Size() >= 4) {
      const uint32_t runs = ReadBE32(reg.begin);
      if (reg.Size() >= 4 + (static_cast<size_t>(runs) * 12)) {
        if (auto fn = GetRleFilterSumKernel(&res.stats.compile_ms)) {
          int64_t slo = 0, shi = 0;
          const uint64_t cnt =
              fn(reinterpret_cast<const uint8_t*>(reg.begin + 4), runs, n, r.lo,
                 r.hi, &slo, &shi);
          res.count += cnt;
          res.sum += CombineI128(slo, shi);
          RecordDirectCompressed(&res.stats, reg.scheme,
                                 PaxJitOpKind::kFilterCountSumInt);
          continue;
        }
      }
    }
    if (reg.scheme == PaxChunk::Scheme::kPlain &&
        reg.Size() >= static_cast<size_t>(n) * 8) {
      if (auto fn = GetPlainFilterSumKernel(&res.stats.compile_ms)) {
        int64_t slo = 0, shi = 0;
        const uint64_t cnt = fn(reinterpret_cast<const uint8_t*>(reg.begin), n,
                                r.lo, r.hi, &slo, &shi);
        res.count += cnt;
        res.sum += CombineI128(slo, shi);
        RecordDirectCompressed(&res.stats, reg.scheme,
                               PaxJitOpKind::kFilterCountSumInt);
        continue;
      }
    }
    if (reg.scheme == PaxChunk::Scheme::kBitmap &&
        reg.Size() >= 16 + ((static_cast<size_t>(n) + 7) / 8)) {
      const auto tval = static_cast<int64_t>(ReadBE64(reg.begin));
      const auto fval = static_cast<int64_t>(ReadBE64(reg.begin + 8));
      const bool tok = (tval >= r.lo && tval <= r.hi);
      const bool fok = (fval >= r.lo && fval <= r.hi);
      if (!tok && !fok) {
        ++res.stats.rgs_pruned_empty;
        continue;
      }
      if (auto fn = GetBitmapMaskKernel(/*invert=*/!tok, /*and_mode=*/false,
                                        &res.stats.compile_ms)) {
        alignas(64) std::array<uint64_t, 16> stack_mask{};
        std::vector<uint64_t> heap_mask;
        uint64_t* mask_ptr = stack_mask.data();
        const size_t nwords = (static_cast<size_t>(n) + 63) / 64;
        if (nwords > stack_mask.size()) {
          heap_mask.assign(nwords, 0);
          mask_ptr = heap_mask.data();
        }
        const uint32_t tcnt =
            fn(reinterpret_cast<const uint8_t*>(reg.begin + 16), n, mask_ptr);
        if (tok && fok) {
          res.count += n;
          res.sum += (static_cast<__int128_t>(tcnt) * tval) +
                     (static_cast<__int128_t>(n - tcnt) * fval);
        } else {
          res.count += tcnt;
          res.sum += static_cast<__int128_t>(tcnt) * (tok ? tval : fval);
        }
        RecordDirectCompressed(&res.stats, reg.scheme,
                               PaxJitOpKind::kFilterCountSumInt);
        continue;
      }
    }
    if ((reg.scheme == PaxChunk::Scheme::kRleDict ||
         reg.scheme == PaxChunk::Scheme::kOpRle) &&
        reg.Size() >= 2) {
      const uint16_t d = ReadBE16(reg.begin);
      const uint32_t cb =
          d > 0 ? static_cast<uint32_t>((BitsNeeded(d - 1) + 7) / 8) : 0;
      const size_t runs_off = 2 + (static_cast<size_t>(d) * 8);
      if (d > 0 && (cb == 1 || cb == 2) && reg.Size() >= runs_off + 4) {
        const uint32_t runs = ReadBE32(reg.begin + runs_off);
        if (reg.Size() >=
            runs_off + 4 + (static_cast<size_t>(runs) * (cb + 4))) {
          std::vector<uint8_t> pass_tbl(d, 0);
          std::vector<int64_t> dict_vals(d, 0);
          bool any_pass = false;
          for (uint16_t c = 0; c < d; ++c) {
            const auto v = static_cast<int64_t>(
                ReadBE64(reg.begin + 2 + (static_cast<size_t>(c) * 8)));
            dict_vals[c] = v;
            if (v >= r.lo && v <= r.hi) {
              pass_tbl[c] = 1;
              any_pass = true;
            }
          }
          if (!any_pass) {
            ++res.stats.rgs_pruned_empty;
            continue;
          }
          if (auto fn = GetRleDictFilterSumKernel(cb, &res.stats.compile_ms)) {
            int64_t slo = 0, shi = 0;
            const uint64_t cnt =
                fn(reinterpret_cast<const uint8_t*>(reg.begin + runs_off + 4),
                   runs, n, d, pass_tbl.data(), dict_vals.data(), &slo, &shi);
            res.count += cnt;
            res.sum += CombineI128(slo, shi);
            RecordDirectCompressed(&res.stats, reg.scheme,
                                   PaxJitOpKind::kFilterCountSumInt);
            continue;
          }
        }
      }
    }
    if (n <= PaxChunk::kRowGroupSize && reg.begin != nullptr) {
      if (auto fn = GetUniversalIntFilterSumKernel(&res.stats.compile_ms)) {
        int64_t slo = 0, shi = 0;
        const uint64_t cnt = fn(&DecodePaxSubRegionNumeric, reg.begin,
                                reg.Size(), static_cast<uint32_t>(reg.scheme),
                                reg.param, n, r.lo, r.hi, &slo, &shi);
        res.count += cnt;
        res.sum += CombineI128(slo, shi);
        RecordDecompressedJit(&res.stats, reg.scheme,
                              PaxJitOpKind::kFilterCountSumInt, n,
                              static_cast<uint64_t>(n) * sizeof(int64_t));
        continue;
      }
    }
#endif
    RecordFallbackDecomp(&res.stats, sub.scheme,
                         PaxJitOpKind::kFilterCountSumInt, n,
                         static_cast<uint64_t>(n) * sizeof(int64_t));
    std::vector<int64_t> tmp(n, 0);
    if (DecodePaxSubRegionNumeric(sub.bytes.data(), sub.bytes.size(),
                                  sub.scheme, sub.param, n, tmp.data())) {
      for (uint32_t i = 0; i < n; ++i) {
        if (tmp[i] >= r.lo && tmp[i] <= r.hi) {
          ++res.count;
          res.sum += static_cast<__int128_t>(tmp[i]);
        }
      }
    }
  }
  return res;
}

PaxJitDoubleAggResult PaxCompressedJit::FilterCountSumDoubleBlock(
    const PaxNativeBlock& block, const PaxDoubleRangePred& pred) {
  PaxJitDoubleAggResult res;
  ScopedPaxJitQueryRecord query_rec(&res.stats);
  res.stats.rgs_total = block.subs.size();
  for (const PaxNativeSubRegion& sub : block.subs) {
    const uint32_t n = sub.row_count;
    if (n == 0) {
      continue;
    }
    const RegionSlice reg = SubRegionToSlice(sub);
    if (reg.scheme == PaxChunk::Scheme::kConst && reg.Size() >= 8) {
      const uint64_t bits = ReadBE64(reg.begin);
      double v = 0.0;
      std::memcpy(&v, &bits, sizeof(v));
      const bool lo_ok =
          !pred.has_lo || (pred.lo_inclusive ? v >= pred.lo : v > pred.lo);
      const bool hi_ok =
          !pred.has_hi || (pred.hi_inclusive ? v <= pred.hi : v < pred.hi);
      if (lo_ok && hi_ok) {
        res.count += n;
        res.sum += v * static_cast<double>(n);
      }
      RecordDirectCompressed(&res.stats, reg.scheme,
                             PaxJitOpKind::kFilterCountSumDouble);
      continue;
    }
    if ((sub.scheme == PaxChunk::Scheme::kChimp128 ||
         sub.scheme == PaxChunk::Scheme::kAlpRdTans ||
         sub.scheme == PaxChunk::Scheme::kPatas) &&
        !sub.bytes.empty()) {
      uint64_t rg_cnt = 0;
      double rg_sum = 0.0;
      if (TryFastDoubleRegionRangeCountSum(
              reinterpret_cast<const char*>(sub.bytes.data()), sub.bytes.size(),
              sub.scheme, sub.param, n, pred.has_lo, pred.lo_inclusive, pred.lo,
              pred.has_hi, pred.hi_inclusive, pred.hi, &rg_cnt, &rg_sum)) {
        res.count += rg_cnt;
        res.sum += rg_sum;
        RecordDirectCompressed(&res.stats, sub.scheme,
                               PaxJitOpKind::kFilterCountSumDouble);
        continue;
      }
    }
    const auto alp = ParseZeroExcAlp(reg);
    if (alp.valid) {
      ClosedRange mr;
      if (DoubleRangeToAlpMantissaRange(pred, alp.exp, &mr)) {
        if (mr.empty) {
          ++res.stats.rgs_pruned_empty;
          continue;
        }
        if (alp.backend == PaxChunk::Scheme::kConst && alp.inner.Size() >= 8) {
          const auto m = static_cast<int64_t>(ReadBE64(alp.inner.begin));
          if (m >= mr.lo && m <= mr.hi) {
            const double v = static_cast<double>(m) / kAlpPow10[alp.exp];
            res.count += n;
            res.sum += v * static_cast<double>(n);
          }
          RecordDirectCompressed(&res.stats, reg.scheme,
                                 PaxJitOpKind::kFilterCountSumDouble);
          continue;
        }
#ifdef TINYLAMB_HAS_LLVM
        if (alp.backend == PaxChunk::Scheme::kBitWeave &&
            alp.inner.Size() >= 9) {
          const auto base = static_cast<int64_t>(ReadBE64(alp.inner.begin));
          const uint32_t w = static_cast<uint8_t>(alp.inner.begin[8]);
          if (w >= 1 && w <= 56) {
            const uint64_t max_off = (uint64_t{1} << w) - 1ULL;
            uint64_t u_lo = 0, u_hi = 0;
            const int proj =
                ProjectRangeToOffset(mr, base, max_off, &u_lo, &u_hi);
            if (proj == 0) {
              ++res.stats.rgs_pruned_empty;
              continue;
            }
            if (proj == 1) {
              u_lo = 0;
              u_hi = max_off;
            }
            if ((proj == 1 || proj == 2) &&
                (n == 0 || u_hi <= std::numeric_limits<uint64_t>::max() / n)) {
              auto k = GetBitWeaveFilterSumKernel(w, &res.stats.compile_ms);
              if (k && k->fn_ptr != nullptr) {
                const auto fn =
                    reinterpret_cast<BitWeaveFilterSumFn>(k->fn_ptr);
                const uint32_t safe_n =
                    SafeBitUnpackCount(alp.inner.Size() - 9, n, w);
                uint64_t off_sum = 0;
                const uint64_t cnt =
                    fn(reinterpret_cast<const uint8_t*>(alp.inner.begin + 9), n,
                       safe_n, u_lo, u_hi - u_lo, &off_sum);
                const __int128_t m_sum = (static_cast<__int128_t>(cnt) * base) +
                                         static_cast<__int128_t>(off_sum);
                res.count += cnt;
                res.sum += static_cast<double>(m_sum) / kAlpPow10[alp.exp];
                RecordDirectCompressed(&res.stats, reg.scheme,
                                       PaxJitOpKind::kFilterCountSumDouble);
                continue;
              }
            }
          }
        }
        if (alp.backend == PaxChunk::Scheme::kDict ||
            alp.backend == PaxChunk::Scheme::kOpDict) {
          const auto pd = ParseIntDict(alp.inner);
          if (pd.valid && pd.ncodes > 0 && pd.ncodes <= 64 && pd.cw >= 1 &&
              pd.cw <= 56) {
            uint64_t pass_mask = 0;
            std::array<int64_t, 64> dict_vals{};
            bool sum_safe = true;
            constexpr int64_t kMaxSafeMantissa = int64_t{1} << 51;
            for (uint16_t c = 0; c < pd.ncodes; ++c) {
              const auto v = static_cast<int64_t>(
                  ReadBE64(pd.dict_be64 + (static_cast<size_t>(c) * 8)));
              dict_vals[c] = v;
              if (v >= mr.lo && v <= mr.hi) {
                pass_mask |= (uint64_t{1} << c);
                if (v < -kMaxSafeMantissa || v > kMaxSafeMantissa) {
                  sum_safe = false;
                }
              }
            }
            if (pass_mask == 0) {
              ++res.stats.rgs_pruned_empty;
              continue;
            }
            if (sum_safe) {
              auto k =
                  GetDict64FilterSumKernel(pd.cw, true, &res.stats.compile_ms);
              if (k && k->fn_ptr != nullptr) {
                const auto fn = reinterpret_cast<Dict64FilterSumFn>(k->fn_ptr);
                const uint32_t safe_n =
                    SafeBitUnpackCount(pd.codes_bytes, n, pd.cw);
                int64_t rg_sum = 0;
                const uint64_t cnt = fn(pd.codes, n, safe_n, pass_mask,
                                        dict_vals.data(), &rg_sum);
                res.count += cnt;
                res.sum += static_cast<double>(rg_sum) / kAlpPow10[alp.exp];
                RecordDirectCompressed(&res.stats, reg.scheme,
                                       PaxJitOpKind::kFilterCountSumDouble);
                continue;
              }
            }
          }
        }
#endif
      }
    }
#ifdef TINYLAMB_HAS_LLVM
    if (n <= PaxChunk::kRowGroupSize && reg.begin != nullptr) {
      if (auto fn = GetUniversalDoubleFilterSumKernel(
              pred.has_lo, pred.lo_inclusive, pred.has_hi, pred.hi_inclusive,
              &res.stats.compile_ms)) {
        double rg_sum = 0.0;
        const uint64_t cnt = fn(&DecodePaxSubRegionNumeric, reg.begin,
                                reg.Size(), static_cast<uint32_t>(reg.scheme),
                                reg.param, n, pred.lo, pred.hi, &rg_sum);
        res.count += cnt;
        res.sum += rg_sum;
        RecordDecompressedJit(&res.stats, reg.scheme,
                              PaxJitOpKind::kFilterCountSumDouble, n,
                              static_cast<uint64_t>(n) * sizeof(double));
        continue;
      }
    }
#endif
    RecordFallbackDecomp(&res.stats, sub.scheme,
                         PaxJitOpKind::kFilterCountSumDouble, n,
                         static_cast<uint64_t>(n) * sizeof(double));
    std::vector<int64_t> tmp(n, 0);
    if (DecodePaxSubRegionNumeric(sub.bytes.data(), sub.bytes.size(),
                                  sub.scheme, sub.param, n, tmp.data())) {
      for (uint32_t i = 0; i < n; ++i) {
        double v = 0.0;
        std::memcpy(&v, &tmp[i], sizeof(v));
        const bool lo_ok =
            !pred.has_lo || (pred.lo_inclusive ? v >= pred.lo : v > pred.lo);
        const bool hi_ok =
            !pred.has_hi || (pred.hi_inclusive ? v <= pred.hi : v < pred.hi);
        if (lo_ok && hi_ok) {
          ++res.count;
          res.sum += v;
        }
      }
    }
  }
  return res;
}

PaxJitColumnAggResult PaxCompressedJit::FilterCountVarcharInBlock(
    const PaxNativeBlock& block, const PaxVarcharInPred& pred) {
  PaxJitColumnAggResult res;
  ScopedPaxJitQueryRecord query_rec(&res.stats);
  res.stats.rgs_total = block.subs.size();
  if (pred.values.empty()) {
    res.stats.rgs_pruned_empty = block.subs.size();
    return res;
  }
  alignas(64) std::array<uint64_t, 16> mask_words{};
  for (const PaxNativeSubRegion& sub : block.subs) {
    if (sub.row_count == 0) {
      continue;
    }
    res.count += FilterMaskVarcharSubRegion(sub, pred, /*and_mode=*/false,
                                            mask_words.data(), &res.stats);
  }
  return res;
}

namespace {

bool ExtractNativeSubRegionSlices(const PaxNativeColBlockRef& ref,
                                  uint32_t expected_rows,
                                  std::vector<RegionSlice>* out) {
  out->clear();
  if (ref.owned_block != nullptr) {
    if (ref.owned_block->total_rows != expected_rows) {
      return false;
    }
    out->reserve(ref.owned_block->subs.size());
    for (const auto& sub : ref.owned_block->subs) {
      out->push_back(SubRegionToSlice(sub));
    }
    return true;
  }
  const auto raw = ref.raw_bytes;
  if (raw.size() < 8 || raw[0] != 1U) {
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
                            PaxJitStats* st) {
  const uint32_t n = reg.rows;
  const uint32_t nwords = (n + 63) / 64;
  if (n == 0 || r.empty) {
    std::memset(mask_words, 0, nwords * sizeof(uint64_t));
    return 0;
  }
#ifdef TINYLAMB_HAS_LLVM
  if (reg.scheme == PaxChunk::Scheme::kConst && reg.Size() >= 8) {
    const auto v = static_cast<int64_t>(ReadBE64(reg.begin));
    if (v < r.lo || v > r.hi) {
      std::memset(mask_words, 0, nwords * sizeof(uint64_t));
      return 0;
    }
    if (!and_mode) {
      for (uint32_t wi = 0; wi < nwords; ++wi) {
        const uint32_t rem = n - (wi * 64);
        mask_words[wi] = (rem >= 64) ? ~0ULL : ((uint64_t{1} << rem) - 1ULL);
      }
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
        return 0;
      }
      if (proj == 1) {
        if (!and_mode) {
          for (uint32_t wi = 0; wi < nwords; ++wi) {
            const uint32_t rem = n - (wi * 64);
            mask_words[wi] =
                (rem >= 64) ? ~0ULL : ((uint64_t{1} << rem) - 1ULL);
          }
          return n;
        }
        return PopcountMaskWords(mask_words, nwords);
      }
      if (proj == 2) {
        if (auto fn = GetBitWeaveMaskKernel(w, and_mode, &st->compile_ms)) {
          const uint32_t safe_n = SafeBitUnpackCount(reg.Size() - 9, n, w);
          RecordDirectCompressed(st, reg.scheme, PaxJitOpKind::kFilterIntMask,
                                 /*bump_executed=*/false);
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
      return 0;
    }
    if (proj == 1) {
      if (!and_mode) {
        for (uint32_t wi = 0; wi < nwords; ++wi) {
          const uint32_t rem = n - (wi * 64);
          mask_words[wi] = (rem >= 64) ? ~0ULL : ((uint64_t{1} << rem) - 1ULL);
        }
        return n;
      }
      return PopcountMaskWords(mask_words, nwords);
    }
    if (proj == 2) {
      if (auto fn = GetForBpMaskKernel(reg.param, and_mode, &st->compile_ms)) {
        RecordDirectCompressed(st, reg.scheme, PaxJitOpKind::kFilterIntMask,
                               /*bump_executed=*/false);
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
        return 0;
      }
      if (auto fn = GetDict64MaskKernel(pd.cw, and_mode, &st->compile_ms)) {
        const uint32_t safe_n = SafeBitUnpackCount(pd.codes_bytes, n, pd.cw);
        RecordDirectCompressed(st, reg.scheme, PaxJitOpKind::kFilterIntMask,
                               /*bump_executed=*/false);
        return fn(pd.codes, n, safe_n, pass_mask, mask_words);
      }
    }
  }
  if (reg.scheme == PaxChunk::Scheme::kPlain &&
      reg.Size() >= static_cast<size_t>(n) * 8) {
    if (auto fn = GetPlainMaskKernel(and_mode, &st->compile_ms)) {
      RecordDirectCompressed(st, reg.scheme, PaxJitOpKind::kFilterIntMask,
                             /*bump_executed=*/false);
      return fn(reinterpret_cast<const uint8_t*>(reg.begin), n, r.lo, r.hi,
                mask_words);
    }
  }
  if (reg.scheme == PaxChunk::Scheme::kBitmap &&
      reg.Size() >= 16 + ((static_cast<size_t>(n) + 7) / 8)) {
    const auto tval = static_cast<int64_t>(ReadBE64(reg.begin));
    const auto fval = static_cast<int64_t>(ReadBE64(reg.begin + 8));
    const bool tok = (tval >= r.lo && tval <= r.hi);
    const bool fok = (fval >= r.lo && fval <= r.hi);
    if (!tok && !fok) {
      std::memset(mask_words, 0, nwords * sizeof(uint64_t));
      return 0;
    }
    if (tok && fok) {
      if (!and_mode) {
        for (uint32_t wi = 0; wi < nwords; ++wi) {
          const uint32_t rem = n - (wi * 64);
          mask_words[wi] = (rem >= 64) ? ~0ULL : ((uint64_t{1} << rem) - 1ULL);
        }
        return n;
      }
      return PopcountMaskWords(mask_words, nwords);
    }
    if (auto fn = GetBitmapMaskKernel(!tok, and_mode, &st->compile_ms)) {
      RecordDirectCompressed(st, reg.scheme, PaxJitOpKind::kFilterIntMask,
                             /*bump_executed=*/false);
      return fn(reinterpret_cast<const uint8_t*>(reg.begin + 16), n,
                mask_words);
    }
  }
  if (n <= PaxChunk::kRowGroupSize && reg.begin != nullptr) {
    if (auto fn = GetUniversalIntMaskKernel(and_mode, &st->compile_ms)) {
      RecordDecompressedJit(st, reg.scheme, PaxJitOpKind::kFilterIntMask, n,
                            static_cast<uint64_t>(n) * sizeof(int64_t),
                            /*bump_executed=*/false);
      return fn(&DecodePaxSubRegionNumeric, reg.begin, reg.Size(),
                static_cast<uint32_t>(reg.scheme), reg.param, n, r.lo, r.hi,
                mask_words);
    }
  }
#endif
  RecordFallbackDecomp(st, reg.scheme, PaxJitOpKind::kFilterIntMask, n,
                       static_cast<uint64_t>(n) * sizeof(int64_t));
  std::array<int64_t, PaxChunk::kRowGroupSize> buf{};
  if (!DecodePaxSubRegionNumeric(reg.begin, reg.Size(), reg.scheme, reg.param,
                                 n, buf.data())) {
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
                               bool* did_decode_out = nullptr) {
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
#ifdef TINYLAMB_HAS_LLVM
  const auto alp = ParseZeroExcAlp(reg);
  if (alp.valid) {
    ClosedRange mr;
    if (DoubleRangeToAlpMantissaRange(pred, alp.exp, &mr)) {
      if (mr.empty) {
        std::memset(mask_words, 0, nwords * sizeof(uint64_t));
        return 0;
      }
      if (alp.backend == PaxChunk::Scheme::kBitWeave && alp.inner.Size() >= 9) {
        const auto base = static_cast<int64_t>(ReadBE64(alp.inner.begin));
        const uint32_t w = static_cast<uint8_t>(alp.inner.begin[8]);
        if (w >= 1 && w <= 56) {
          uint64_t u_lo = 0, u_hi = 0;
          const int proj = ProjectRangeToOffset(
              mr, base, (uint64_t{1} << w) - 1ULL, &u_lo, &u_hi);
          if (proj == 0) {
            std::memset(mask_words, 0, nwords * sizeof(uint64_t));
            return 0;
          }
          if (proj == 1) {
            if (!and_mode) {
              for (uint32_t wi = 0; wi < nwords; ++wi) {
                const uint32_t rem = n - (wi * 64);
                mask_words[wi] =
                    (rem >= 64) ? ~0ULL : ((uint64_t{1} << rem) - 1ULL);
              }
              return n;
            }
            return PopcountMaskWords(mask_words, nwords);
          }
          if (proj == 2) {
            if (auto fn = GetBitWeaveMaskKernel(w, and_mode, &st->compile_ms)) {
              const uint32_t safe_n =
                  SafeBitUnpackCount(alp.inner.Size() - 9, n, w);
              RecordDirectCompressed(st, reg.scheme,
                                     PaxJitOpKind::kFilterDoubleMask,
                                     /*bump_executed=*/false);
              return fn(reinterpret_cast<const uint8_t*>(alp.inner.begin + 9),
                        n, safe_n, u_lo, u_hi - u_lo, mask_words);
            }
          }
        }
      }
    }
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
                          /*bump_executed=*/false);
    return filter_decoded_buf(decoded_out);
  }
  if (n <= PaxChunk::kRowGroupSize && reg.begin != nullptr) {
    if (auto fn = GetUniversalDoubleMaskKernel(pred.has_lo, pred.lo_inclusive,
                                               pred.has_hi, pred.hi_inclusive,
                                               and_mode, &st->compile_ms)) {
      RecordDecompressedJit(st, reg.scheme, PaxJitOpKind::kFilterDoubleMask, n,
                            static_cast<uint64_t>(n) * sizeof(double),
                            /*bump_executed=*/false);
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
                                uint64_t* mask_words, PaxJitStats* st) {
  const uint32_t n = reg.rows;
  const uint32_t nwords = (n + 63) / 64;
  if (n == 0 || pred.values.empty()) {
    std::memset(mask_words, 0, nwords * sizeof(uint64_t));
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
        return 0;
      }
      if (auto fn = GetDict64MaskKernel(pd.cw, and_mode, &st->compile_ms)) {
        const uint32_t safe_n = SafeBitUnpackCount(pd.codes_bytes, n, pd.cw);
        RecordDirectCompressed(st, reg.scheme,
                               PaxJitOpKind::kFilterVarcharInMask,
                               /*bump_executed=*/false);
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
        return 0;
      }
      RecordDirectCompressed(st, reg.scheme, PaxJitOpKind::kFilterVarcharInMask,
                             /*bump_executed=*/false);
      if (!and_mode) {
        for (uint32_t wi = 0; wi < nwords; ++wi) {
          const uint32_t rem = n - (wi * 64);
          mask_words[wi] = (rem >= 64) ? ~0ULL : ((uint64_t{1} << rem) - 1ULL);
        }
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
                            n, decomp_bytes, /*bump_executed=*/false);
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

}  // namespace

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

      // Block-level zone-map pruning
      bool pruned = false;
      std::vector<bool> int_all_pass(int_preds.size(), false);
      for (size_t pi = 0; pi < int_preds.size(); ++pi) {
        const auto& c = row_cols[int_preds[pi].col];
        if (c.has_min_max && !c.has_null) {
          if (c.max_int < norm_ranges[pi].lo ||
              c.min_int > norm_ranges[pi].hi) {
            pruned = true;
            break;
          }
          if (c.min_int >= norm_ranges[pi].lo &&
              c.max_int <= norm_ranges[pi].hi) {
            int_all_pass[pi] = true;
          }
        }
      }
      if (pruned) {
        ++w.stats.rgs_pruned_empty;
        continue;
      }
      std::vector<bool> dbl_all_pass(dbl_preds.size(), false);
      for (size_t pi = 0; pi < dbl_preds.size(); ++pi) {
        const auto& c = row_cols[dbl_preds[pi].col];
        const auto& dp = dbl_preds[pi];
        if (c.has_double_min_max && !c.has_null) {
          const bool miss_lo =
              dp.has_lo && (dp.lo_inclusive ? (c.max_double < dp.lo)
                                            : (c.max_double <= dp.lo));
          const bool miss_hi =
              dp.has_hi && (dp.hi_inclusive ? (c.min_double > dp.hi)
                                            : (c.min_double >= dp.hi));
          if (miss_lo || miss_hi) {
            pruned = true;
            break;
          }
          const bool pass_lo =
              !dp.has_lo || (dp.lo_inclusive ? (c.min_double >= dp.lo)
                                             : (c.min_double > dp.lo));
          const bool pass_hi =
              !dp.has_hi || (dp.hi_inclusive ? (c.max_double <= dp.hi)
                                             : (c.max_double < dp.hi));
          if (pass_lo && pass_hi) {
            dbl_all_pass[pi] = true;
          }
        }
      }
      if (pruned) {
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
      if (ok && agg.shape != PaxDoubleAggShape::kCountStar) {
        ok = extract_col(agg.col0, &agg0_subs);
        if (ok && (agg.shape == PaxDoubleAggShape::kMulTwoCols ||
                   agg.shape == PaxDoubleAggShape::kMulConstMinusCol ||
                   agg.shape ==
                       PaxDoubleAggShape::kMulConstMinusColMulConstPlusCol)) {
          ok = extract_col(agg.col1, &agg1_subs);
        }
        if (ok &&
            agg.shape == PaxDoubleAggShape::kMulConstMinusColMulConstPlusCol) {
          ok = extract_col(agg.col2, &agg2_subs);
        }
      }
      if (!ok) {
        ++w.stats.rgs_total;
        ++w.stats.rgs_fallback;
        continue;
      }
      if (nsubs == 0) {
        // All predicates pruned full and COUNT(*): O(1)!
        w.count += bn;
        ++w.stats.rgs_pruned_full;
        continue;
      }

      for (size_t si = 0; si < nsubs; ++si) {
        uint32_t n = 0;
        if (!agg0_subs.empty() && si < agg0_subs.size()) {
          n = agg0_subs[si].rows;
        }
        if (n == 0) {
          for (const auto& subs : int_subs) {
            if (si < subs.size()) {
              n = subs[si].rows;
              break;
            }
          }
        }
        if (n == 0) {
          for (const auto& subs : dbl_subs) {
            if (si < subs.size()) {
              n = subs[si].rows;
              break;
            }
          }
        }
        if (n == 0) {
          for (const auto& subs : str_subs) {
            if (si < subs.size()) {
              n = subs[si].rows;
              break;
            }
          }
        }
        if (n == 0) {
          continue;
        }
        ++w.stats.rgs_total;

#ifdef TINYLAMB_HAS_LLVM
        // Single-pass loop-fused filter + aggregate fast path for TPC-H Q6
        // shape: 1 INT64 BitWeave predicate + 2 kAlp-BitWeave DOUBLE predicates
        // + kMulTwoCols where agg.col1 matches one of the DOUBLE filter cols.
        if (int_preds.size() == 1 && dbl_preds.size() == 2 &&
            str_preds.empty() && agg.shape == PaxDoubleAggShape::kMulTwoCols &&
            (agg.col1 == dbl_preds[0].col || agg.col1 == dbl_preds[1].col) &&
            !dbl_all_pass[0] && !dbl_all_pass[1] &&
            !row_cols[int_preds[0].col].has_null &&
            !row_cols[dbl_preds[0].col].has_null &&
            !row_cols[dbl_preds[1].col].has_null &&
            !row_cols[agg.col0].has_null) {
          const size_t d0_idx = (agg.col1 == dbl_preds[0].col) ? 0 : 1;
          const size_t d1_idx = 1 - d0_idx;
          const bool sd_all_in = int_all_pass[0];
          const RegionSlice sd_reg =
              sd_all_in ? RegionSlice{} : int_subs[0][si];
          const auto d0_alp = ParseZeroExcAlp(dbl_subs[d0_idx][si]);
          const auto d1_alp = ParseZeroExcAlp(dbl_subs[d1_idx][si]);
          const auto ext_alp = ParseZeroExcAlp(agg0_subs[si]);
          if ((sd_all_in || (sd_reg.scheme == PaxChunk::Scheme::kBitWeave &&
                             sd_reg.Size() >= 9)) &&
              d0_alp.valid && d0_alp.backend == PaxChunk::Scheme::kBitWeave &&
              d0_alp.inner.Size() >= 9 && d1_alp.valid &&
              d1_alp.backend == PaxChunk::Scheme::kBitWeave &&
              d1_alp.inner.Size() >= 9 && ext_alp.valid &&
              ext_alp.backend == PaxChunk::Scheme::kBitWeave &&
              ext_alp.inner.Size() >= 9) {
            ClosedRange r_d0{}, r_d1{};
            if (DoubleRangeToAlpMantissaRange(dbl_preds[d0_idx], d0_alp.exp,
                                              &r_d0) &&
                DoubleRangeToAlpMantissaRange(dbl_preds[d1_idx], d1_alp.exp,
                                              &r_d1)) {
              if (r_d0.empty || r_d1.empty) {
                ++w.stats.rgs_pruned_empty;
                continue;
              }
              const uint8_t w_sd =
                  sd_all_in ? 0 : static_cast<uint8_t>(sd_reg.begin[8]);
              const auto w_d0 = static_cast<uint8_t>(d0_alp.inner.begin[8]);
              const auto w_d1 = static_cast<uint8_t>(d1_alp.inner.begin[8]);
              const auto w_ext = static_cast<uint8_t>(ext_alp.inner.begin[8]);
              if ((sd_all_in || (w_sd >= 1 && w_sd <= 56)) && w_d0 >= 1 &&
                  w_d0 <= 56 && w_d1 >= 1 && w_d1 <= 56 && w_ext >= 1 &&
                  w_ext <= 56) {
                uint64_t sd_ulo = 0, sd_uhi = 0;
                int sd_proj = 1;
                if (!sd_all_in) {
                  const auto sd_base =
                      static_cast<int64_t>(ReadBE64(sd_reg.begin));
                  sd_proj = ProjectRangeToOffset(norm_ranges[0], sd_base,
                                                 (uint64_t{1} << w_sd) - 1ULL,
                                                 &sd_ulo, &sd_uhi);
                }
                const auto d0_base =
                    static_cast<int64_t>(ReadBE64(d0_alp.inner.begin));
                uint64_t d0_ulo = 0, d0_uhi = 0;
                const int d0_proj = ProjectRangeToOffset(
                    r_d0, d0_base, (uint64_t{1} << w_d0) - 1ULL, &d0_ulo,
                    &d0_uhi);
                const auto d1_base =
                    static_cast<int64_t>(ReadBE64(d1_alp.inner.begin));
                uint64_t d1_ulo = 0, d1_uhi = 0;
                const int d1_proj = ProjectRangeToOffset(
                    r_d1, d1_base, (uint64_t{1} << w_d1) - 1ULL, &d1_ulo,
                    &d1_uhi);
                if (sd_proj == 0 || d0_proj == 0 || d1_proj == 0) {
                  ++w.stats.rgs_pruned_empty;
                  continue;
                }
                if (sd_proj > 0 && d0_proj > 0 && d1_proj > 0) {
                  if (d0_proj == 1) {
                    d0_ulo = 0;
                    d0_uhi = (uint64_t{1} << w_d0) - 1ULL;
                  }
                  if (d1_proj == 1) {
                    d1_ulo = 0;
                    d1_uhi = (uint64_t{1} << w_d1) - 1ULL;
                  }
                  const bool eff_sd_all = (sd_all_in || sd_proj == 1);
                  if (auto fn = GetFusedQ6BitWeaveKernel(
                          eff_sd_all ? 0 : w_sd, w_d0, w_d1, w_ext, eff_sd_all,
                          &w.stats.compile_ms)) {
                    const uint32_t sn_sd =
                        eff_sd_all
                            ? n
                            : SafeBitUnpackCount(sd_reg.Size() - 9, n, w_sd);
                    const uint32_t sn_d0 =
                        SafeBitUnpackCount(d0_alp.inner.Size() - 9, n, w_d0);
                    const uint32_t sn_d1 =
                        SafeBitUnpackCount(d1_alp.inner.Size() - 9, n, w_d1);
                    const uint32_t sn_ext =
                        SafeBitUnpackCount(ext_alp.inner.Size() - 9, n, w_ext);
                    const auto ext_base =
                        static_cast<int64_t>(ReadBE64(ext_alp.inner.begin));
                    const double inv_denom =
                        1.0 / (kAlpPow10[ext_alp.exp] * kAlpPow10[d0_alp.exp]);
                    uint64_t rg_cnt = 0;
                    w.sum += fn(n,
                                eff_sd_all ? nullptr
                                           : reinterpret_cast<const uint8_t*>(
                                                 sd_reg.begin + 9),
                                sn_sd, sd_ulo, sd_uhi - sd_ulo,
                                reinterpret_cast<const uint8_t*>(
                                    d0_alp.inner.begin + 9),
                                sn_d0, d0_ulo, d0_uhi - d0_ulo, d0_base,
                                reinterpret_cast<const uint8_t*>(
                                    d1_alp.inner.begin + 9),
                                sn_d1, d1_ulo, d1_uhi - d1_ulo,
                                reinterpret_cast<const uint8_t*>(
                                    ext_alp.inner.begin + 9),
                                sn_ext, ext_base, inv_denom, &rg_cnt);
                    w.count += rg_cnt;
                    RecordDirectCompressed(&w.stats, agg0_subs[si].scheme,
                                           PaxJitOpKind::kFusedDoubleAgg);
                    continue;
                  }
                }
              }
            }
          }
        }
#endif

        const bool has_c1 =
            (agg.shape == PaxDoubleAggShape::kMulTwoCols ||
             agg.shape == PaxDoubleAggShape::kMulConstMinusCol ||
             agg.shape == PaxDoubleAggShape::kMulConstMinusColMulConstPlusCol);
        const bool has_c2 =
            (agg.shape == PaxDoubleAggShape::kMulConstMinusColMulConstPlusCol);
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
        // Fast zero-decode compressed ALP aggregate path when all agg cols are
        // zero-exception ALP!
        const auto a0 = ParseZeroExcAlp(agg0_subs[si]);
        if (a0.valid) {
          std::array<int64_t, 64> d0_buf{};
          std::array<int64_t, 64> d1_buf{};
          std::array<int64_t, 64> d2_buf{};
          CompressedColDesc c0{}, c1{}, c2{};
          bool alp_ok = PrepareCompressedCol(a0.inner, &c0, &d0_buf);
          double f0 = kAlpPow10[a0.exp], f1 = 1.0, f2 = 1.0;
          if (alp_ok &&
              (agg.shape == PaxDoubleAggShape::kMulTwoCols ||
               agg.shape == PaxDoubleAggShape::kMulConstMinusCol ||
               agg.shape ==
                   PaxDoubleAggShape::kMulConstMinusColMulConstPlusCol)) {
            const auto a1 = ParseZeroExcAlp(agg1_subs[si]);
            alp_ok = a1.valid && PrepareCompressedCol(a1.inner, &c1, &d1_buf);
            if (alp_ok) {
              f1 = kAlpPow10[a1.exp];
            }
          }
          if (alp_ok &&
              agg.shape ==
                  PaxDoubleAggShape::kMulConstMinusColMulConstPlusCol) {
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
        // General L1-stack decode of aggregate columns only for surviving
        // sub-regions. For sparse matches on O(1) random-access schemes, gather
        // only the surviving rows instead of decoding the entire sub-region.
        // Any column already decoded during the predicate pass (or aliased to
        // an earlier aggregate column) reuses its decoded buffer directly.
        const bool c1_alias_c0 = has_c1 && (agg.col1 == agg.col0);
        const bool c2_alias_c0 = has_c2 && (agg.col2 == agg.col0);
        const bool c2_alias_c1 =
            has_c2 && !c2_alias_c0 && (agg.col2 == agg.col1);
        const bool c0_need = !b0_decoded;
        const bool c1_need = has_c1 && !c1_alias_c0 && !b1_decoded;
        const bool c2_need =
            has_c2 && !c2_alias_c0 && !c2_alias_c1 && !b2_decoded;
        const bool c0_sparse = c0_need && !all_in &&
                               IsPaxSubRegionFastRandomAccess(
                                   agg0_subs[si].begin, agg0_subs[si].Size(),
                                   agg0_subs[si].scheme, n, alive);
        const bool c1_sparse = c1_need && !all_in &&
                               IsPaxSubRegionFastRandomAccess(
                                   agg1_subs[si].begin, agg1_subs[si].Size(),
                                   agg1_subs[si].scheme, n, alive);
        const bool c2_sparse = c2_need && !all_in &&
                               IsPaxSubRegionFastRandomAccess(
                                   agg2_subs[si].begin, agg2_subs[si].Size(),
                                   agg2_subs[si].scheme, n, alive);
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
          double v0 = 0.0;
          std::memcpy(&v0, &raw0, sizeof(v0));
          if (agg.shape == PaxDoubleAggShape::kSingleCol) {
            return v0;
          }
          double v1 = 0.0;
          std::memcpy(&v1, &raw1, sizeof(v1));
          if (agg.shape == PaxDoubleAggShape::kMulTwoCols) {
            return v0 * v1;
          }
          if (agg.shape == PaxDoubleAggShape::kMulConstMinusCol) {
            return v0 * (agg.k0 - v1);
          }
          double v2 = 0.0;
          std::memcpy(&v2, &raw2, sizeof(v2));
          return v0 * (agg.k0 - v1) * (agg.k1 + v2);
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

PaxJitFilterRowsResult PaxCompressedJit::FilterRowIndicesNativeGrid(
    const PaxNativeGrid& grid, std::span<const PaxIntRangePred> int_preds,
    std::span<const PaxDoubleRangePred> dbl_preds,
    std::span<const PaxVarcharInPred> str_preds, int threads) {
  PaxJitFilterRowsResult res;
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

  std::vector<uint32_t> blk_starts(grid.block_count, 0);
  uint32_t cur_row = 0;
  for (uint32_t bi = 0; bi < grid.block_count; ++bi) {
    blk_starts[bi] = cur_row;
    cur_row += grid.block_rows[bi];
  }

  const size_t nworkers =
      std::min<size_t>(std::max(1, threads), grid.block_count);
  struct alignas(64) WorkerOut {
    PaxJitStats stats;
  };
  std::vector<WorkerOut> workers(nworkers);
  std::vector<std::vector<uint32_t>> block_rows_out(grid.block_count);
  alignas(64) std::atomic<uint32_t> next_blk{0};

  auto run_worker = [&](size_t tid) {
    WorkerOut& w = workers[tid];

    std::vector<std::vector<RegionSlice>> int_subs(int_preds.size());
    std::vector<std::vector<RegionSlice>> dbl_subs(dbl_preds.size());
    std::vector<std::vector<RegionSlice>> str_subs(str_preds.size());
    alignas(64) std::array<uint64_t, 16> mask_words{};

    while (true) {
      const uint32_t bi = next_blk.fetch_add(1U, std::memory_order_relaxed);
      if (bi >= grid.block_count) {
        break;
      }
      std::vector<uint32_t> local_rows;
      const uint32_t bn = grid.block_rows[bi];
      if (bn == 0) {
        continue;
      }
      const PaxNativeColBlockRef* row_cols =
          grid.cols + (static_cast<size_t>(bi) * grid.col_count);

      bool pruned = false;
      std::vector<bool> int_all_pass(int_preds.size(), false);
      for (size_t pi = 0; pi < int_preds.size(); ++pi) {
        const auto& c = row_cols[int_preds[pi].col];
        if (c.has_min_max && !c.has_null) {
          if (c.max_int < norm_ranges[pi].lo ||
              c.min_int > norm_ranges[pi].hi) {
            pruned = true;
            break;
          }
          if (c.min_int >= norm_ranges[pi].lo &&
              c.max_int <= norm_ranges[pi].hi) {
            int_all_pass[pi] = true;
          }
        }
      }
      if (pruned) {
        ++w.stats.rgs_pruned_empty;
        continue;
      }
      std::vector<bool> dbl_all_pass(dbl_preds.size(), false);
      for (size_t pi = 0; pi < dbl_preds.size(); ++pi) {
        const auto& c = row_cols[dbl_preds[pi].col];
        const auto& dp = dbl_preds[pi];
        if (c.has_double_min_max && !c.has_null) {
          const bool miss_lo =
              dp.has_lo && (dp.lo_inclusive ? (c.max_double < dp.lo)
                                            : (c.max_double <= dp.lo));
          const bool miss_hi =
              dp.has_hi && (dp.hi_inclusive ? (c.min_double > dp.hi)
                                            : (c.min_double >= dp.hi));
          if (miss_lo || miss_hi) {
            pruned = true;
            break;
          }
          const bool pass_lo =
              !dp.has_lo || (dp.lo_inclusive ? (c.min_double >= dp.lo)
                                             : (c.min_double > dp.lo));
          const bool pass_hi =
              !dp.has_hi || (dp.hi_inclusive ? (c.max_double <= dp.hi)
                                             : (c.max_double < dp.hi));
          if (pass_lo && pass_hi) {
            dbl_all_pass[pi] = true;
          }
        }
      }
      if (pruned) {
        ++w.stats.rgs_pruned_empty;
        continue;
      }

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
      if (!ok) {
        ++w.stats.rgs_total;
        ++w.stats.rgs_fallback;
        continue;
      }
      if (nsubs == 0) {
        local_rows.resize(bn);
        for (uint32_t i = 0; i < bn; ++i) {
          local_rows[i] = blk_starts[bi] + i;
        }
        block_rows_out[bi] = std::move(local_rows);
        ++w.stats.rgs_total;
        ++w.stats.rgs_pruned_full;
        continue;
      }

      uint32_t sub_base = blk_starts[bi];
      for (size_t si = 0; si < nsubs; ++si) {
        uint32_t n = 0;
        for (const auto& subs : int_subs) {
          if (si < subs.size()) {
            n = subs[si].rows;
            break;
          }
        }
        if (n == 0) {
          for (const auto& subs : dbl_subs) {
            if (si < subs.size()) {
              n = subs[si].rows;
              break;
            }
          }
        }
        if (n == 0) {
          for (const auto& subs : str_subs) {
            if (si < subs.size()) {
              n = subs[si].rows;
              break;
            }
          }
        }
        if (n == 0) {
          continue;
        }
        ++w.stats.rgs_total;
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
          alive = FilterMaskDoubleSlice(dbl_subs[pi][si], dbl_preds[pi],
                                        has_mask, mask_words.data(), &w.stats);
          has_mask = true;
        }
        if (alive > 0) {
          ++w.stats.rgs_jit_executed;
          if (!has_mask || alive == n) {
            const size_t old = local_rows.size();
            local_rows.resize(old + n);
            for (uint32_t i = 0; i < n; ++i) {
              local_rows[old + i] = sub_base + i;
            }
          } else {
            const uint32_t nwords = (n + 63) / 64;
            for (uint32_t wi = 0; wi < nwords; ++wi) {
              uint64_t word = mask_words[wi];
              const uint32_t rbase = sub_base + (wi * 64);
              while (word != 0) {
                const auto bit = static_cast<uint32_t>(std::countr_zero(word));
                word &= word - 1;
                local_rows.push_back(rbase + bit);
              }
            }
          }
        } else {
          ++w.stats.rgs_pruned_empty;
        }
        sub_base += n;
      }
      block_rows_out[bi] = std::move(local_rows);
    }
  };

  if (const Status st = RunPaxParallelTasks(nworkers, std::ref(run_worker));
      !st.ok()) {
    res.status = st;
    return res;
  }
  size_t total_out = 0;
  for (const auto& w : workers) {
    res.stats.Merge(w.stats);
  }
  for (const auto& br : block_rows_out) {
    total_out += br.size();
  }
  res.row_indices.reserve(total_out);
  for (const auto& br : block_rows_out) {
    res.row_indices.insert(res.row_indices.end(), br.begin(), br.end());
  }
  return res;
}

namespace {

inline bool MatchDenseBitsetValue(int64_t v,
                                  const PaxDenseBitsetPred& pred) noexcept {
  const uint64_t off =
      static_cast<uint64_t>(v) - static_cast<uint64_t>(pred.lo);
  return off < pred.span &&
         ((pred.bits[off >> 6] >> (off & 63)) & uint64_t{1}) != 0;
}

// Fast word-granularity bit-range set / clear on `mask_words` for [start, end).
inline void FillMaskRange(uint64_t* mask_words, uint32_t start,
                          uint32_t end) noexcept {
  if (start >= end) {
    return;
  }
  uint32_t w0 = start >> 6;
  const uint32_t w1 = (end - 1) >> 6;
  const uint64_t lo_m = ~uint64_t{0} << (start & 63);
  const uint32_t end_bit = end & 63;
  const uint64_t hi_m =
      (end_bit == 0) ? ~uint64_t{0} : ((uint64_t{1} << end_bit) - 1ULL);
  if (w0 == w1) {
    mask_words[w0] |= (lo_m & hi_m);
    return;
  }
  mask_words[w0] |= lo_m;
  for (uint32_t w = w0 + 1; w < w1; ++w) {
    mask_words[w] = ~uint64_t{0};
  }
  mask_words[w1] |= hi_m;
}

inline void ClearMaskRange(uint64_t* mask_words, uint32_t start,
                           uint32_t end) noexcept {
  if (start >= end) {
    return;
  }
  uint32_t w0 = start >> 6;
  const uint32_t w1 = (end - 1) >> 6;
  const uint64_t lo_m = ~uint64_t{0} << (start & 63);
  const uint32_t end_bit = end & 63;
  const uint64_t hi_m =
      (end_bit == 0) ? ~uint64_t{0} : ((uint64_t{1} << end_bit) - 1ULL);
  if (w0 == w1) {
    mask_words[w0] &= ~(lo_m & hi_m);
    return;
  }
  mask_words[w0] &= ~lo_m;
  for (uint32_t w = w0 + 1; w < w1; ++w) {
    mask_words[w] = 0;
  }
  mask_words[w1] &= ~hi_m;
}

inline bool AnyBitSetInRange(const uint64_t* mask_words, uint32_t start,
                             uint32_t end) noexcept {
  if (start >= end) {
    return false;
  }
  uint32_t w0 = start >> 6;
  const uint32_t w1 = (end - 1) >> 6;
  const uint64_t lo_m = ~uint64_t{0} << (start & 63);
  const uint32_t end_bit = end & 63;
  const uint64_t hi_m =
      (end_bit == 0) ? ~uint64_t{0} : ((uint64_t{1} << end_bit) - 1ULL);
  if (w0 == w1) {
    return (mask_words[w0] & (lo_m & hi_m)) != 0;
  }
  if ((mask_words[w0] & lo_m) != 0) {
    return true;
  }
  for (uint32_t w = w0 + 1; w < w1; ++w) {
    if (mask_words[w] != 0) {
      return true;
    }
  }
  return (mask_words[w1] & hi_m) != 0;
}

inline uint32_t CountMaskAlive(const uint64_t* mask_words,
                               uint32_t nwords) noexcept {
  return PopcountMaskWords(mask_words, nwords);
}

// Evaluates any scalar predicate `pred_fn(int64_t) -> bool` directly in the
// compressed domain for TPC-DS's non-bitpacked structured schemes:
// kRleBp (16.8%), kFreq (11.1%), kArith (2.9%), kLane (2.2%), kRleDelta (4.0%),
// kBitmap. Returns true if handled (writing/ANDing `mask_words` and setting
// `*alive_out`), false to fall back.
template <typename PredFn>
bool TryFilterStructuredSubRegion(const RegionSlice& reg, uint32_t n,
                                  bool and_mode, uint64_t* mask_words,
                                  uint32_t* alive_out, PredFn&& pred_fn,
                                  PaxJitStats* st) {
  const uint32_t nwords = (n + 63) / 64;
  if (reg.scheme == PaxChunk::Scheme::kRleBp) {
    pax_detail::RleBpRegion rle;
    if (!pax_detail::ParseRleBpRegion(reg.begin, n, reg.param, reg.end, &rle)) {
      return false;
    }
    if (!and_mode) {
      std::memset(mask_words, 0, nwords * sizeof(uint64_t));
    }
    uint32_t cur = 0;
    for (uint32_t run = 0; run < rle.runs; ++run) {
      const uint32_t len = pax_detail::RleBpLengthAt(rle, run);
      const uint32_t next = cur + len;
      if (and_mode) {
        if (AnyBitSetInRange(mask_words, cur, next)) {
          if (!pred_fn(pax_detail::RleBpValueAt(rle, run))) {
            ClearMaskRange(mask_words, cur, next);
          }
        }
      } else {
        if (pred_fn(pax_detail::RleBpValueAt(rle, run))) {
          FillMaskRange(mask_words, cur, next);
        }
      }
      cur = next;
    }
    ++st->rgs_jit_executed;
    *alive_out = CountMaskAlive(mask_words, nwords);
    return true;
  }

  if (reg.scheme == PaxChunk::Scheme::kRleDelta) {
    pax_detail::RleDeltaRegion rled;
    if (!pax_detail::ParseRleDeltaRegion(reg.begin, n, reg.param, reg.end,
                                         &rled)) {
      return false;
    }
    if (!and_mode) {
      std::memset(mask_words, 0, nwords * sizeof(uint64_t));
    }
    uint32_t cur = 0;
    for (uint32_t run = 0; run < rled.run_count; ++run) {
      const auto& rn = rled.runs[run];
      const uint32_t next = cur + rn.length;
      if (and_mode) {
        if (AnyBitSetInRange(mask_words, cur, next)) {
          if (!pred_fn(rn.value)) {
            ClearMaskRange(mask_words, cur, next);
          }
        }
      } else {
        if (pred_fn(rn.value)) {
          FillMaskRange(mask_words, cur, next);
        }
      }
      cur = next;
    }
    ++st->rgs_jit_executed;
    *alive_out = CountMaskAlive(mask_words, nwords);
    return true;
  }

  if (reg.scheme == PaxChunk::Scheme::kFreq && reg.Size() >= 15) {
    const auto top = static_cast<int64_t>(ReadBE64(reg.begin));
    const auto ischeme = static_cast<uint8_t>(reg.begin[8]);
    const uint32_t iparam = ReadBE32(reg.begin + 9);
    const uint32_t nexc = ReadBE16(reg.begin + 13);
    const size_t bmp_bytes = (static_cast<size_t>(n) + 7) / 8;
    if (reg.Size() < 15 + bmp_bytes || nexc > n) {
      return false;
    }
    const bool top_ok = pred_fn(top);
    const auto* bmp = reinterpret_cast<const uint8_t*>(reg.begin + 15);
    std::array<int64_t, PaxChunk::kRowGroupSize> exc_vals{};
    if (nexc > 0) {
      const char* inner = reg.begin + 15 + bmp_bytes;
      if (!DecodePaxSubRegionNumeric(inner,
                                     static_cast<size_t>(reg.end - inner),
                                     static_cast<PaxChunk::Scheme>(ischeme),
                                     iparam, nexc, exc_vals.data())) {
        return false;
      }
    }
    uint32_t eidx = 0;
    uint32_t alive = 0;
    for (uint32_t wi = 0; wi < nwords; ++wi) {
      const uint32_t rbase = wi * 64;
      const uint32_t wlen = std::min<uint32_t>(64, n - rbase);
      // Fast path when all 64 bits are on-model (common for kFreq):
      if (wlen == 64) {
        uint64_t bmp_w = 0;
        std::memcpy(&bmp_w, bmp + (static_cast<size_t>(wi) * 8), 8);
        if (bmp_w == ~uint64_t{0}) {
          uint64_t out_w = top_ok ? ~uint64_t{0} : uint64_t{0};
          if (and_mode) {
            out_w &= mask_words[wi];
          }
          mask_words[wi] = out_w;
          alive += static_cast<uint32_t>(std::popcount(out_w));
          continue;
        }
      }
      uint64_t wmask = 0;
      for (uint32_t bi = 0; bi < wlen; ++bi) {
        const uint32_t r = rbase + bi;
        const bool is_top = ((bmp[r >> 3] >> (7 - (r & 7))) & 1U) != 0U;
        bool ok = false;
        if (is_top) {
          ok = top_ok;
        } else {
          ok = (eidx < nexc) && pred_fn(exc_vals[eidx]);
          ++eidx;
        }
        if (ok) {
          wmask |= (uint64_t{1} << bi);
        }
      }
      if (and_mode) {
        wmask &= mask_words[wi];
      }
      mask_words[wi] = wmask;
      alive += static_cast<uint32_t>(std::popcount(wmask));
    }
    ++st->rgs_jit_executed;
    *alive_out = alive;
    return true;
  }

  if (reg.scheme == PaxChunk::Scheme::kArith && reg.Size() >= 23) {
    const uint64_t a = ReadBE64(reg.begin);
    const uint64_t d = ReadBE64(reg.begin + 8);
    const auto ischeme = static_cast<uint8_t>(reg.begin[16]);
    const uint32_t iparam = ReadBE32(reg.begin + 17);
    const uint32_t nexc = ReadBE16(reg.begin + 21);
    const size_t bmp_bytes = (static_cast<size_t>(n) + 7) / 8;
    if (reg.Size() < 23 + bmp_bytes || nexc != reg.param || nexc > n) {
      return false;
    }
    const auto* bmp = reinterpret_cast<const uint8_t*>(reg.begin + 23);
    std::array<int64_t, PaxChunk::kRowGroupSize> exc_vals{};
    if (nexc > 0) {
      const char* inner = reg.begin + 23 + bmp_bytes;
      if (!DecodePaxSubRegionNumeric(inner,
                                     static_cast<size_t>(reg.end - inner),
                                     static_cast<PaxChunk::Scheme>(ischeme),
                                     iparam, nexc, exc_vals.data())) {
        return false;
      }
    }
    uint32_t eidx = 0;
    uint32_t alive = 0;
    for (uint32_t wi = 0; wi < nwords; ++wi) {
      const uint32_t rbase = wi * 64;
      const uint32_t wlen = std::min<uint32_t>(64, n - rbase);
      const uint64_t prev_w = and_mode ? mask_words[wi] : ~uint64_t{0};
      if (and_mode && prev_w == 0) {
        // Still advance eidx for any clear bitmap bits in this word.
        if (nexc > 0) {
          for (uint32_t bi = 0; bi < wlen; ++bi) {
            const uint32_t r = rbase + bi;
            if (((bmp[r >> 3] >> (7 - (r & 7))) & 1U) == 0U) {
              ++eidx;
            }
          }
        }
        continue;
      }
      uint64_t wmask = 0;
      uint64_t cur_v = a + (static_cast<uint64_t>(rbase) * d);
      for (uint32_t bi = 0; bi < wlen; ++bi, cur_v += d) {
        const uint32_t r = rbase + bi;
        const bool on_model = ((bmp[r >> 3] >> (7 - (r & 7))) & 1U) != 0U;
        int64_t val = 0;
        if (on_model) {
          val = static_cast<int64_t>(cur_v);
        } else {
          val = (eidx < nexc) ? exc_vals[eidx] : 0;
          ++eidx;
        }
        if (((prev_w >> bi) & 1ULL) != 0 && pred_fn(val)) {
          wmask |= (uint64_t{1} << bi);
        }
      }
      mask_words[wi] = wmask;
      alive += static_cast<uint32_t>(std::popcount(wmask));
    }
    ++st->rgs_jit_executed;
    *alive_out = alive;
    return true;
  }

  if (reg.scheme == PaxChunk::Scheme::kLane) {
    pax_detail::LaneRegion lr;
    if (!pax_detail::ParseLaneRegion(reg.begin, n, reg.param, reg.end, &lr)) {
      return false;
    }
    const size_t bmp_bytes = (static_cast<size_t>(n) + 7) / 8;
    std::array<int64_t, PaxChunk::kRowGroupSize> exc_vals{};
    if (lr.nexc > 0) {
      const char* inner = lr.bmp + bmp_bytes;
      if (!DecodePaxSubRegionNumeric(inner,
                                     static_cast<size_t>(reg.end - inner),
                                     static_cast<PaxChunk::Scheme>(lr.ischeme),
                                     lr.iparam, lr.nexc, exc_vals.data())) {
        return false;
      }
    }
    const auto* bmp = reinterpret_cast<const uint8_t*>(lr.bmp);
    uint32_t eidx = 0;
    uint32_t alive = 0;
    for (uint32_t wi = 0; wi < nwords; ++wi) {
      const uint32_t rbase = wi * 64;
      const uint32_t wlen = std::min<uint32_t>(64, n - rbase);
      const uint64_t prev_w = and_mode ? mask_words[wi] : ~uint64_t{0};
      if (and_mode && prev_w == 0) {
        if (lr.nexc > 0) {
          for (uint32_t bi = 0; bi < wlen; ++bi) {
            const uint32_t r = rbase + bi;
            if (((bmp[r >> 3] >> (7 - (r & 7))) & 1U) == 0U) {
              ++eidx;
            }
          }
        }
        continue;
      }
      uint64_t wmask = 0;
      for (uint32_t bi = 0; bi < wlen; ++bi) {
        const uint32_t r = rbase + bi;
        const bool on_model = ((bmp[r >> 3] >> (7 - (r & 7))) & 1U) != 0U;
        int64_t val = 0;
        if (on_model) {
          val = pax_detail::LaneValueAt(lr, r);
        } else {
          val = (eidx < lr.nexc) ? exc_vals[eidx] : 0;
          ++eidx;
        }
        if (((prev_w >> bi) & 1ULL) != 0 && pred_fn(val)) {
          wmask |= (uint64_t{1} << bi);
        }
      }
      mask_words[wi] = wmask;
      alive += static_cast<uint32_t>(std::popcount(wmask));
    }
    ++st->rgs_jit_executed;
    *alive_out = alive;
    return true;
  }

  return false;
}

uint32_t FilterDenseBitsetSlice(const RegionSlice& reg, uint32_t n,
                                const PaxDenseBitsetPred& pred, bool and_mode,
                                uint64_t* mask_words, PaxJitStats* st) {
  const uint32_t nwords = (n + 63) / 64;
  if (n == 0 || pred.span == 0 || pred.bits == nullptr) {
    std::memset(mask_words, 0, nwords * sizeof(uint64_t));
    ++st->rgs_pruned_empty;
    return 0;
  }
  if (reg.scheme == PaxChunk::Scheme::kConst && reg.Size() >= 8) {
    const auto v = static_cast<int64_t>(ReadBE64(reg.begin));
    if (!MatchDenseBitsetValue(v, pred)) {
      std::memset(mask_words, 0, nwords * sizeof(uint64_t));
      ++st->rgs_pruned_empty;
      return 0;
    }
    RecordDirectCompressed(st, reg.scheme, PaxJitOpKind::kFilterIntMask);
    if (!and_mode) {
      for (uint32_t wi = 0; wi < nwords; ++wi) {
        const uint32_t rem = n - (wi * 64);
        mask_words[wi] = (rem >= 64) ? ~0ULL : ((uint64_t{1} << rem) - 1ULL);
      }
      return n;
    }
    return CountMaskAlive(mask_words, nwords);
  }
#ifdef TINYLAMB_HAS_LLVM
  if (reg.scheme == PaxChunk::Scheme::kBitWeave && reg.Size() >= 9) {
    const auto base = static_cast<int64_t>(ReadBE64(reg.begin));
    const uint32_t w = static_cast<uint8_t>(reg.begin[8]);
    if (w >= 1 && w <= 56) {
      if (auto fn =
              GetBitWeaveDenseBitsetKernel(w, and_mode, &st->compile_ms)) {
        const uint32_t safe_n = SafeBitUnpackCount(reg.Size() - 9, n, w);
        const uint64_t base_minus_lo =
            static_cast<uint64_t>(base) - static_cast<uint64_t>(pred.lo);
        ++st->rgs_jit_executed;
        return fn(reinterpret_cast<const uint8_t*>(reg.begin + 9), n, safe_n,
                  base_minus_lo, pred.span, pred.bits, mask_words);
      }
    }
  }
  if (reg.scheme == PaxChunk::Scheme::kForBp && reg.param >= 1 &&
      reg.param <= 8 &&
      reg.Size() >= 8 + (static_cast<size_t>(n) * reg.param)) {
    const auto base = static_cast<int64_t>(ReadBE64(reg.begin));
    if (auto fn =
            GetForBpDenseBitsetKernel(reg.param, and_mode, &st->compile_ms)) {
      const uint64_t base_minus_lo =
          static_cast<uint64_t>(base) - static_cast<uint64_t>(pred.lo);
      ++st->rgs_jit_executed;
      return fn(reinterpret_cast<const uint8_t*>(reg.begin + 8), n,
                base_minus_lo, pred.span, pred.bits, mask_words);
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
        if (MatchDenseBitsetValue(v, pred)) {
          pass_mask |= (uint64_t{1} << c);
        }
      }
      if (pass_mask == 0) {
        std::memset(mask_words, 0, nwords * sizeof(uint64_t));
        ++st->rgs_pruned_empty;
        return 0;
      }
      if (auto fn = GetDict64MaskKernel(pd.cw, and_mode, &st->compile_ms)) {
        const uint32_t safe_n = SafeBitUnpackCount(pd.codes_bytes, n, pd.cw);
        ++st->rgs_jit_executed;
        return fn(pd.codes, n, safe_n, pass_mask, mask_words);
      }
    }
  }
#endif
  if (reg.scheme == PaxChunk::Scheme::kPlain &&
      reg.Size() >= static_cast<size_t>(n) * 8) {
    ++st->rgs_jit_executed;
    uint32_t alive = 0;
    const auto lo_u = static_cast<uint64_t>(pred.lo);
    for (uint32_t wi = 0; wi < nwords; ++wi) {
      const uint32_t rbase = wi * 64;
      const uint32_t wlen = std::min<uint32_t>(64, n - rbase);
      uint64_t wmask = 0;
      if (and_mode) {
        const uint64_t valid_mask =
            (wlen >= 64) ? ~0ULL : ((uint64_t{1} << wlen) - 1ULL);
        uint64_t prev = mask_words[wi] & valid_mask;
        if (prev == 0) {
          mask_words[wi] = 0;
          continue;
        }
        while (prev != 0) {
          const auto bi = static_cast<uint32_t>(std::countr_zero(prev));
          prev &= prev - 1;
          const auto v = static_cast<int64_t>(
              ReadBE64(reg.begin + (static_cast<size_t>(rbase + bi) * 8)));
          const uint64_t off = static_cast<uint64_t>(v) - lo_u;
          if (off < pred.span &&
              ((pred.bits[off >> 6] >> (off & 63)) & uint64_t{1}) != 0) {
            wmask |= (uint64_t{1} << bi);
          }
        }
      } else {
        for (uint32_t bi = 0; bi < wlen; ++bi) {
          const auto v = static_cast<int64_t>(
              ReadBE64(reg.begin + (static_cast<size_t>(rbase + bi) * 8)));
          const uint64_t off = static_cast<uint64_t>(v) - lo_u;
          if (off < pred.span &&
              ((pred.bits[off >> 6] >> (off & 63)) & uint64_t{1}) != 0) {
            wmask |= (uint64_t{1} << bi);
          }
        }
      }
      mask_words[wi] = wmask;
      alive += static_cast<uint32_t>(std::popcount(wmask));
    }
    return alive;
  }
  uint32_t structured_alive = 0;
  if (TryFilterStructuredSubRegion(
          reg, n, and_mode, mask_words, &structured_alive,
          [&](int64_t v) noexcept { return MatchDenseBitsetValue(v, pred); },
          st)) {
    return structured_alive;
  }
  // Universal fallback: decode single sub-region (<= PaxChunk::kRowGroupSize
  // rows) on stack.
  std::array<int64_t, PaxChunk::kRowGroupSize> vals{};
  if (!DecodePaxSubRegionNumeric(reg.begin, reg.Size(), reg.scheme, reg.param,
                                 n, vals.data())) {
    std::memset(mask_words, 0, nwords * sizeof(uint64_t));
    return 0;
  }
  ++st->rgs_fallback;
  uint32_t alive = 0;
  const auto lo_u = static_cast<uint64_t>(pred.lo);
  for (uint32_t wi = 0; wi < nwords; ++wi) {
    const uint32_t rbase = wi * 64;
    const uint32_t wlen = std::min<uint32_t>(64, n - rbase);
    uint64_t prev_w = and_mode ? mask_words[wi] : ~uint64_t{0};
    if (and_mode && prev_w == 0) {
      continue;
    }
    uint64_t wmask = 0;
    if (and_mode) {
      while (prev_w != 0) {
        const auto bi = static_cast<uint32_t>(std::countr_zero(prev_w));
        prev_w &= prev_w - 1;
        const uint64_t off = static_cast<uint64_t>(vals[rbase + bi]) - lo_u;
        if (off < pred.span &&
            ((pred.bits[off >> 6] >> (off & 63)) & uint64_t{1}) != 0) {
          wmask |= (uint64_t{1} << bi);
        }
      }
    } else {
      for (uint32_t bi = 0; bi < wlen; ++bi) {
        const uint64_t off = static_cast<uint64_t>(vals[rbase + bi]) - lo_u;
        if (off < pred.span &&
            ((pred.bits[off >> 6] >> (off & 63)) & uint64_t{1}) != 0) {
          wmask |= (uint64_t{1} << bi);
        }
      }
    }
    mask_words[wi] = wmask;
    alive += static_cast<uint32_t>(std::popcount(wmask));
  }
  return alive;
}

// Zero-allocation parser for serialized `kPaxNativeNumeric` sub-regions into a
// caller-provided stack array (falls back to `overflow` only if sub_count >
// 32).
bool ParseRawSubRegionsZeroAlloc(std::span<const uint8_t> raw,
                                 uint32_t expected_rows,
                                 std::array<RegionSlice, 32>* stack_out,
                                 std::vector<RegionSlice>* overflow_out,
                                 uint32_t* count_out) {
  if (raw.size() < 8 || raw[0] != 1U) {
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
  RegionSlice* dst = stack_out->data();
  if (sub_count > stack_out->size()) {
    overflow_out->resize(sub_count);
    dst = overflow_out->data();
  }
  size_t pos = 8;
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
    RegionSlice& sl = dst[s];
    sl.begin = reinterpret_cast<const char*>(raw.data() + pos);
    sl.end = sl.begin + blen;
    sl.scheme = static_cast<PaxChunk::Scheme>(scheme_raw);
    sl.param = param;
    sl.rows = rc;
    pos += blen;
    sum_rows += rc;
  }
  if (pos != raw.size() || sum_rows != expected_rows) {
    return false;
  }
  *count_out = sub_count;
  return true;
}

}  // namespace

bool PaxCompressedJit::FilterDenseBitsetNativeBlock(
    std::span<const uint8_t> raw_bytes, uint32_t row_count,
    const PaxDenseBitsetPred& pred, bool and_mode, uint64_t* mask_words,
    uint32_t* alive_out, PaxJitStats* stats) {
  if (mask_words == nullptr || alive_out == nullptr) {
    return false;
  }
  if (row_count == 0) {
    *alive_out = 0;
    return true;
  }
  PaxJitStats local_stats;
  PaxJitStats* st = (stats != nullptr) ? stats : &local_stats;
  ScopedPaxJitQueryDeltaRecord query_rec(st);
  std::array<RegionSlice, 32> stack_subs;
  std::vector<RegionSlice> overflow_subs;
  uint32_t sub_count = 0;
  if (!ParseRawSubRegionsZeroAlloc(raw_bytes, row_count, &stack_subs,
                                   &overflow_subs, &sub_count)) {
    return false;
  }
  if (query_rec.IsRoot()) {
    st->rgs_total += sub_count;
  }
  const RegionSlice* subs =
      sub_count <= stack_subs.size() ? stack_subs.data() : overflow_subs.data();
  uint32_t total_alive = 0;
  uint32_t row_base = 0;
  for (uint32_t si = 0; si < sub_count; ++si) {
    const RegionSlice& reg = subs[si];
    const uint32_t n = reg.rows;
    if ((row_base & 63U) != 0U) {
      // Non-64-aligned sub-region boundary (only possible for last or
      // synthetic split): evaluate into aligned scratch and merge.
      std::array<uint64_t, (PaxChunk::kRowGroupSize + 63) / 64> tmp_m{};
      if (and_mode) {
        for (uint32_t i = 0; i < n; ++i) {
          const uint32_t g = row_base + i;
          if (((mask_words[g >> 6] >> (g & 63)) & 1ULL) != 0) {
            tmp_m[i >> 6] |= (1ULL << (i & 63));
          }
        }
      }
      const uint32_t sub_alive =
          FilterDenseBitsetSlice(reg, n, pred, and_mode, tmp_m.data(), st);
      for (uint32_t i = 0; i < n; ++i) {
        const uint32_t g = row_base + i;
        const bool bit = ((tmp_m[i >> 6] >> (i & 63)) & 1ULL) != 0;
        if (bit) {
          mask_words[g >> 6] |= (1ULL << (g & 63));
        } else {
          mask_words[g >> 6] &= ~(1ULL << (g & 63));
        }
      }
      total_alive += sub_alive;
      row_base += n;
      continue;
    }
    uint64_t* sub_mask = mask_words + (row_base >> 6);
    const uint32_t sub_nw = (n + 63) / 64;
    if (and_mode) {
      bool any_alive = false;
      for (uint32_t wi = 0; wi < sub_nw; ++wi) {
        if (sub_mask[wi] != 0) {
          any_alive = true;
          break;
        }
      }
      if (!any_alive) {
        ++st->rgs_pruned_empty;
        row_base += n;
        continue;
      }
    }
    total_alive += FilterDenseBitsetSlice(reg, n, pred, and_mode, sub_mask, st);
    row_base += n;
  }
  *alive_out = total_alive;
  return true;
}

bool PaxCompressedJit::FilterRangeNativeBlock(
    std::span<const uint8_t> raw_bytes, uint32_t row_count,
    const PaxIntRangePred& pred, bool and_mode, uint64_t* mask_words,
    uint32_t* alive_out, PaxJitStats* stats) {
  if (mask_words == nullptr || alive_out == nullptr) {
    return false;
  }
  if (row_count == 0) {
    *alive_out = 0;
    return true;
  }
  PaxJitStats local_stats;
  PaxJitStats* st = (stats != nullptr) ? stats : &local_stats;
  ScopedPaxJitQueryDeltaRecord query_rec(st);
  const ClosedRange r = NormalizeRange(pred);
  const uint32_t total_nw = (row_count + 63) / 64;
  if (r.empty) {
    std::memset(mask_words, 0, total_nw * sizeof(uint64_t));
    *alive_out = 0;
    return true;
  }
  std::array<RegionSlice, 32> stack_subs;
  std::vector<RegionSlice> overflow_subs;
  uint32_t sub_count = 0;
  if (!ParseRawSubRegionsZeroAlloc(raw_bytes, row_count, &stack_subs,
                                   &overflow_subs, &sub_count)) {
    return false;
  }
  if (query_rec.IsRoot()) {
    st->rgs_total += sub_count;
  }
  const RegionSlice* subs =
      sub_count <= stack_subs.size() ? stack_subs.data() : overflow_subs.data();
  uint32_t total_alive = 0;
  uint32_t row_base = 0;
  for (uint32_t si = 0; si < sub_count; ++si) {
    const RegionSlice& reg = subs[si];
    const uint32_t n = reg.rows;
    auto eval_slice = [&](uint64_t* dst_mask) -> uint32_t {
      uint32_t s_alive = 0;
      if (TryFilterStructuredSubRegion(
              reg, n, and_mode, dst_mask, &s_alive,
              [&](int64_t v) noexcept { return v >= r.lo && v <= r.hi; }, st)) {
        return s_alive;
      }
      return FilterMaskIntSlice(reg, r, and_mode, dst_mask, st);
    };
    if ((row_base & 63U) != 0U) {
      std::array<uint64_t, (PaxChunk::kRowGroupSize + 63) / 64> tmp_m{};
      if (and_mode) {
        for (uint32_t i = 0; i < n; ++i) {
          const uint32_t g = row_base + i;
          if (((mask_words[g >> 6] >> (g & 63)) & 1ULL) != 0) {
            tmp_m[i >> 6] |= (1ULL << (i & 63));
          }
        }
      }
      const uint32_t sub_alive = eval_slice(tmp_m.data());
      for (uint32_t i = 0; i < n; ++i) {
        const uint32_t g = row_base + i;
        if (((tmp_m[i >> 6] >> (i & 63)) & 1ULL) != 0) {
          mask_words[g >> 6] |= (1ULL << (g & 63));
        } else {
          mask_words[g >> 6] &= ~(1ULL << (g & 63));
        }
      }
      total_alive += sub_alive;
      row_base += n;
      continue;
    }
    uint64_t* sub_mask = mask_words + (row_base >> 6);
    const uint32_t sub_nw = (n + 63) / 64;
    if (and_mode) {
      bool any_alive = false;
      for (uint32_t wi = 0; wi < sub_nw; ++wi) {
        if (sub_mask[wi] != 0) {
          any_alive = true;
          break;
        }
      }
      if (!any_alive) {
        ++st->rgs_pruned_empty;
        row_base += n;
        continue;
      }
    }
    total_alive += eval_slice(sub_mask);
    row_base += n;
  }
  *alive_out = total_alive;
  return true;
}

namespace {

inline bool ExpandColNullsIfNeeded(const PaxCompressedJit::CompressedColRef& c,
                                   uint32_t n, std::vector<uint8_t>* buf,
                                   const uint8_t** out_ptr) {
  if (!c.has_null) {
    *out_ptr = nullptr;
    return true;
  }
  if (c.nulls_bytes.size() == n) {
    *out_ptr = c.nulls_bytes.data();
    return true;
  }
  buf->resize(n);
  if (!tlcs_compression::DecodeCompactNulls(c.nulls_bytes, n, buf)) {
    return false;
  }
  *out_ptr = buf->data();
  return true;
}

inline int64_t LoadForValue(const uint8_t* dp, uint8_t width, uint64_t base_u,
                            uint32_t r) noexcept {
  if (width == 0) {
    return static_cast<int64_t>(base_u);
  }
  if (width == 1) {
    return static_cast<int64_t>(base_u + dp[r]);
  }
  if (width == 2) {
    uint16_t d = 0;
    std::memcpy(&d, dp + (static_cast<size_t>(r) * 2U), 2U);
    return static_cast<int64_t>(base_u + le16toh(d));
  }
  if (width == 4) {
    uint32_t d = 0;
    std::memcpy(&d, dp + (static_cast<size_t>(r) * 4U), 4U);
    return static_cast<int64_t>(base_u + le32toh(d));
  }
  uint64_t d = 0;
  std::memcpy(&d, dp + (static_cast<size_t>(r) * 8U), 8U);
  return static_cast<int64_t>(le64toh(d));
}

inline uint32_t LookupLutVal(int64_t v, uint64_t min_u, uint64_t span,
                             const uint32_t* lut) noexcept {
  const uint64_t off = static_cast<uint64_t>(v) - min_u;
  return (off < span) ? lut[off]
                      : PaxCompressedJit::Star2DimAggSpec::kAbsentSlot;
}

inline uint32_t LookupDimSlot(int64_t v, uint64_t min_u, uint64_t span,
                              const uint32_t* lut,
                              const uint64_t* bits) noexcept {
  const uint64_t off = static_cast<uint64_t>(v) - min_u;
  if (off >= span) {
    return PaxCompressedJit::Star2DimAggSpec::kAbsentSlot;
  }
  if (lut != nullptr) {
    return lut[off];
  }
  return ((bits[off >> 6] >> (off & 63U)) & 1ULL) != 0ULL
             ? 0U
             : PaxCompressedJit::Star2DimAggSpec::kAbsentSlot;
}

// Helper to resolve a column's value for a single row `r` inside a sub-region
// `[row_base, row_base + sub_n)` without full decompression.
struct ColSubCursor {
  const PaxCompressedJit::CompressedColRef* col{nullptr};
  const uint8_t* nulls{nullptr};
  std::array<RegionSlice, 32> stack_subs{};
  std::vector<RegionSlice> overflow_subs;
  const RegionSlice* subs{nullptr};
  uint32_t sub_count{0};
  uint32_t cur_si{0};
  uint32_t cur_row_base{0};

  bool Init(const PaxCompressedJit::CompressedColRef* c, uint32_t total_rows,
            std::vector<uint8_t>* null_buf) {
    col = c;
    if (!ExpandColNullsIfNeeded(*c, total_rows, null_buf, &nulls)) {
      return false;
    }
    if (c->kind == PaxCompressedJit::CompressedColRef::Kind::kPaxNative) {
      if (!ParseRawSubRegionsZeroAlloc(c->raw_bytes, total_rows, &stack_subs,
                                       &overflow_subs, &sub_count)) {
        return false;
      }
      subs = sub_count <= stack_subs.size() ? stack_subs.data()
                                            : overflow_subs.data();
    } else if (c->kind == PaxCompressedJit::CompressedColRef::Kind::kFor) {
      if (c->for_width != 0 && c->for_width != 1 && c->for_width != 2 &&
          c->for_width != 4 && c->for_width != 8) {
        return false;
      }
      if (c->for_width != 0 &&
          c->raw_bytes.size() !=
              static_cast<size_t>(total_rows) * c->for_width) {
        return false;
      }
    } else if (c->kind ==
               PaxCompressedJit::CompressedColRef::Kind::kNarrowDict) {
      if (!c->is_const_code && c->raw_bytes.size() != total_rows) {
        return false;
      }
      if (c->dict_entries == nullptr) {
        return false;
      }
    } else if (c->kind == PaxCompressedJit::CompressedColRef::Kind::kFlatI64) {
      if (c->raw_bytes.size() != static_cast<size_t>(total_rows) * 8U) {
        return false;
      }
    } else {
      return false;
    }
    return true;
  }

  // Finds the sub-region covering `global_row` (advancing monotonically).
  const RegionSlice* FindSub(uint32_t global_row,
                             uint32_t* local_row_out) noexcept {
    while (cur_si < sub_count &&
           cur_row_base + subs[cur_si].rows <= global_row) {
      cur_row_base += subs[cur_si].rows;
      ++cur_si;
    }
    if (cur_si >= sub_count) {
      return nullptr;
    }
    *local_row_out = global_row - cur_row_base;
    return &subs[cur_si];
  }

  // Evaluates `lut[val - min_u]` for `sub_n` rows starting at `row_base` into
  // `out_g[0..sub_n)` using compressed-domain JIT / structured schemes.
  // Returns number of rows with `out_g[i] != kAbsentSlot`.
  uint32_t EvalLutSlice(
      uint32_t row_base, uint32_t sub_n, uint64_t min_u, uint64_t span,
      const uint32_t* lut, uint32_t* out_g,
      std::array<int64_t, PaxChunk::kRowGroupSize>* tmp_vals) {
    constexpr uint32_t kAbsent = PaxCompressedJit::Star2DimAggSpec::kAbsentSlot;
    if (span == 0 || lut == nullptr) {
      std::fill_n(out_g, sub_n, kAbsent);
      return 0;
    }
    if (col->kind == PaxCompressedJit::CompressedColRef::Kind::kFor) {
      const auto base_u = static_cast<uint64_t>(col->for_base);
      const uint8_t* dp = col->raw_bytes.data();
      if (col->for_width == 0) {
        const uint32_t g = LookupLutVal(col->for_base, min_u, span, lut);
        if (g == kAbsent) {
          std::fill_n(out_g, sub_n, kAbsent);
          return 0;
        }
        if (nulls == nullptr) {
          std::fill_n(out_g, sub_n, g);
          return sub_n;
        }
        uint32_t alive = 0;
        for (uint32_t i = 0; i < sub_n; ++i) {
          if (nulls[row_base + i] == 0U) {
            out_g[i] = g;
            ++alive;
          } else {
            out_g[i] = kAbsent;
          }
        }
        return alive;
      }
      uint32_t alive = 0;
      for (uint32_t i = 0; i < sub_n; ++i) {
        const uint32_t r = row_base + i;
        if (nulls != nullptr && nulls[r] != 0U) {
          out_g[i] = kAbsent;
          continue;
        }
        const int64_t v = LoadForValue(dp, col->for_width, base_u, r);
        const uint32_t g = LookupLutVal(v, min_u, span, lut);
        out_g[i] = g;
        alive += static_cast<uint32_t>(g != kAbsent);
      }
      return alive;
    }
    if (col->kind == PaxCompressedJit::CompressedColRef::Kind::kNarrowDict) {
      if (col->is_const_code && col->raw_bytes.empty()) {
        const uint32_t g =
            (col->const_code < col->dict_size)
                ? LookupLutVal(col->dict_entries[col->const_code], min_u, span,
                               lut)
                : kAbsent;
        if (g == kAbsent) {
          std::fill_n(out_g, sub_n, kAbsent);
          return 0;
        }
        if (nulls == nullptr) {
          std::fill_n(out_g, sub_n, g);
          return sub_n;
        }
        uint32_t alive = 0;
        for (uint32_t i = 0; i < sub_n; ++i) {
          if (nulls[row_base + i] == 0U) {
            out_g[i] = g;
            ++alive;
          } else {
            out_g[i] = kAbsent;
          }
        }
        return alive;
      }
      std::array<uint32_t, 256> code_lut{};
      code_lut.fill(kAbsent);
      const size_t nent = std::min<size_t>(col->dict_size, 255);
      for (size_t c = 0; c < nent; ++c) {
        code_lut[c] = LookupLutVal(col->dict_entries[c], min_u, span, lut);
      }
      const uint8_t* dp = col->raw_bytes.data() + row_base;
      uint32_t alive = 0;
      if (nulls == nullptr) {
        for (uint32_t i = 0; i < sub_n; ++i) {
          const uint32_t g = code_lut[dp[i]];
          out_g[i] = g;
          alive += static_cast<uint32_t>(g != kAbsent);
        }
      } else {
        const uint8_t* np = nulls + row_base;
        for (uint32_t i = 0; i < sub_n; ++i) {
          const uint32_t g = (np[i] == 0U) ? code_lut[dp[i]] : kAbsent;
          out_g[i] = g;
          alive += static_cast<uint32_t>(g != kAbsent);
        }
      }
      return alive;
    }

    // kPaxNative: check if sub-region aligns exactly with [row_base,
    // row_base+sub_n).
    uint32_t lrow = 0;
    const RegionSlice* reg = FindSub(row_base, &lrow);
    if (reg != nullptr && lrow == 0 && reg->rows == sub_n) {
      if (reg->scheme == PaxChunk::Scheme::kConst && reg->Size() >= 8) {
        const auto v = static_cast<int64_t>(ReadBE64(reg->begin));
        const uint32_t g = LookupLutVal(v, min_u, span, lut);
        if (g == kAbsent) {
          std::fill_n(out_g, sub_n, kAbsent);
          return 0;
        }
        if (nulls == nullptr) {
          std::fill_n(out_g, sub_n, g);
          return sub_n;
        }
        uint32_t alive = 0;
        for (uint32_t i = 0; i < sub_n; ++i) {
          out_g[i] = (nulls[row_base + i] == 0U) ? g : kAbsent;
          alive += static_cast<uint32_t>(out_g[i] != kAbsent);
        }
        return alive;
      }
      if (reg->scheme == PaxChunk::Scheme::kRleBp) {
        pax_detail::RleBpRegion rle;
        if (pax_detail::ParseRleBpRegion(reg->begin, sub_n, reg->param,
                                         reg->end, &rle)) {
          uint32_t cur = 0;
          uint32_t alive = 0;
          for (uint32_t run = 0; run < rle.runs; ++run) {
            const uint32_t len = pax_detail::RleBpLengthAt(rle, run);
            const uint32_t g = LookupLutVal(pax_detail::RleBpValueAt(rle, run),
                                            min_u, span, lut);
            if (g == kAbsent || nulls == nullptr) {
              std::fill_n(out_g + cur, len, g);
              if (g != kAbsent) {
                alive += len;
              }
            } else {
              for (uint32_t k = 0; k < len; ++k) {
                const bool ok = (nulls[row_base + cur + k] == 0U);
                out_g[cur + k] = ok ? g : kAbsent;
                alive += static_cast<uint32_t>(ok);
              }
            }
            cur += len;
          }
          return alive;
        }
      }
#ifdef TINYLAMB_HAS_LLVM
      if (reg->scheme == PaxChunk::Scheme::kBitWeave && reg->Size() >= 9) {
        const auto base = static_cast<int64_t>(ReadBE64(reg->begin));
        const uint32_t w = static_cast<uint8_t>(reg->begin[8]);
        if (w >= 1 && w <= 56) {
          if (auto fn = GetBitWeaveLutLookupKernel(w, nullptr)) {
            const uint32_t safe_n =
                SafeBitUnpackCount(reg->Size() - 9, sub_n, w);
            uint32_t alive = fn(
                reinterpret_cast<const uint8_t*>(reg->begin + 9), sub_n, safe_n,
                static_cast<uint64_t>(base) - min_u, span, lut, out_g);
            if (nulls != nullptr && alive > 0) {
              alive = 0;
              const uint8_t* np = nulls + row_base;
              for (uint32_t i = 0; i < sub_n; ++i) {
                if (np[i] != 0U) {
                  out_g[i] = kAbsent;
                }
                alive += static_cast<uint32_t>(out_g[i] != kAbsent);
              }
            }
            return alive;
          }
        }
      }
#endif
      // Lean: ExceptionPatchTwoPass.lean (TwoPassPatchEquivPerRow):
      // kArith 2-pass branchless affine model LUT lookup + exception patch.
      if (reg->scheme == PaxChunk::Scheme::kArith && reg->Size() >= 23) {
        const uint64_t a = ReadBE64(reg->begin);
        const uint64_t d = ReadBE64(reg->begin + 8);
        const auto ischeme = static_cast<uint8_t>(reg->begin[16]);
        const uint32_t iparam = ReadBE32(reg->begin + 17);
        const uint32_t nexc = ReadBE16(reg->begin + 21);
        const size_t bmp_bytes = (static_cast<size_t>(sub_n) + 7) / 8;
        if (reg->Size() >= 23 + bmp_bytes && nexc == reg->param &&
            nexc <= sub_n) {
          uint64_t cur_v = a;
          for (uint32_t i = 0; i < sub_n; ++i, cur_v += d) {
            out_g[i] =
                LookupLutVal(static_cast<int64_t>(cur_v), min_u, span, lut);
          }
          bool exc_ok = true;
          if (nexc > 0) {
            const char* inner = reg->begin + 23 + bmp_bytes;
            if (!DecodePaxSubRegionNumeric(
                    inner, static_cast<size_t>(reg->end - inner),
                    static_cast<PaxChunk::Scheme>(ischeme), iparam, nexc,
                    tmp_vals->data())) {
              exc_ok = false;
            } else {
              const auto* bmp =
                  reinterpret_cast<const uint8_t*>(reg->begin + 23);
              uint32_t eidx = 0;
              for (uint32_t i = 0; i < sub_n && eidx < nexc; ++i) {
                if (((bmp[i >> 3] >> (7 - (i & 7))) & 1U) == 0U) {
                  out_g[i] =
                      LookupLutVal((*tmp_vals)[eidx++], min_u, span, lut);
                }
              }
            }
          }
          if (exc_ok) {
            uint32_t alive = 0;
            if (nulls == nullptr) {
              for (uint32_t i = 0; i < sub_n; ++i) {
                alive += static_cast<uint32_t>(out_g[i] != kAbsent);
              }
            } else {
              const uint8_t* np = nulls + row_base;
              for (uint32_t i = 0; i < sub_n; ++i) {
                if (np[i] != 0U) {
                  out_g[i] = kAbsent;
                }
                alive += static_cast<uint32_t>(out_g[i] != kAbsent);
              }
            }
            return alive;
          }
        }
      }
      // Lean: ExceptionPatchTwoPass.lean (TwoPassPatchEquivPerRow) +
      // Tier2StructuralFusion.lean (kLane): 2-pass lane model LUT lookup.
      if (reg->scheme == PaxChunk::Scheme::kLane) {
        pax_detail::LaneRegion lr;
        if (pax_detail::ParseLaneRegion(reg->begin, sub_n, reg->param, reg->end,
                                        &lr) &&
            lr.nd > 0 && lr.nd <= 64) {
          std::array<uint64_t, 64> lcur{};
          std::array<uint64_t, 64> lstep{};
          for (uint32_t k = 0; k < lr.nd; ++k) {
            lcur[k] = ReadBE64(lr.base + (static_cast<size_t>(k) * 16U));
            lstep[k] = ReadBE64(lr.base + (static_cast<size_t>(k) * 16U) + 8U);
          }
          uint32_t lane = 0;
          for (uint32_t i = 0; i < sub_n; ++i) {
            out_g[i] = LookupLutVal(static_cast<int64_t>(lcur[lane]), min_u,
                                    span, lut);
            lcur[lane] += lstep[lane];
            if (++lane == lr.nd) {
              lane = 0;
            }
          }
          bool exc_ok = true;
          if (lr.nexc > 0) {
            const size_t bmp_bytes = (static_cast<size_t>(sub_n) + 7) / 8;
            const char* inner = lr.bmp + bmp_bytes;
            if (!DecodePaxSubRegionNumeric(
                    inner, static_cast<size_t>(reg->end - inner),
                    static_cast<PaxChunk::Scheme>(lr.ischeme), lr.iparam,
                    lr.nexc, tmp_vals->data())) {
              exc_ok = false;
            } else {
              const auto* bmp = reinterpret_cast<const uint8_t*>(lr.bmp);
              uint32_t eidx = 0;
              for (uint32_t i = 0; i < sub_n && eidx < lr.nexc; ++i) {
                if (((bmp[i >> 3] >> (7 - (i & 7))) & 1U) == 0U) {
                  out_g[i] =
                      LookupLutVal((*tmp_vals)[eidx++], min_u, span, lut);
                }
              }
            }
          }
          if (exc_ok) {
            uint32_t alive = 0;
            if (nulls == nullptr) {
              for (uint32_t i = 0; i < sub_n; ++i) {
                alive += static_cast<uint32_t>(out_g[i] != kAbsent);
              }
            } else {
              const uint8_t* np = nulls + row_base;
              for (uint32_t i = 0; i < sub_n; ++i) {
                if (np[i] != 0U) {
                  out_g[i] = kAbsent;
                }
                alive += static_cast<uint32_t>(out_g[i] != kAbsent);
              }
            }
            return alive;
          }
        }
      }
      // Other 68-scheme sub-region: decode single <=
      // PaxChunk::kRowGroupSize-row sub-region on stack.
      if (DecodePaxSubRegionNumeric(reg->begin, reg->Size(), reg->scheme,
                                    reg->param, sub_n, tmp_vals->data())) {
        uint32_t alive = 0;
        for (uint32_t i = 0; i < sub_n; ++i) {
          if (nulls != nullptr && nulls[row_base + i] != 0U) {
            out_g[i] = kAbsent;
            continue;
          }
          const uint32_t g = LookupLutVal((*tmp_vals)[i], min_u, span, lut);
          out_g[i] = g;
          alive += static_cast<uint32_t>(g != kAbsent);
        }
        return alive;
      }
    }
    // Unaligned sub-region boundary fallback: point-read each row.
    uint32_t alive = 0;
    for (uint32_t i = 0; i < sub_n; ++i) {
      const uint32_t r = row_base + i;
      if (nulls != nullptr && nulls[r] != 0U) {
        out_g[i] = kAbsent;
        continue;
      }
      uint32_t lr = 0;
      const RegionSlice* sr = FindSub(r, &lr);
      if (sr == nullptr) {
        out_g[i] = kAbsent;
        continue;
      }
      const int64_t v = pax_detail::Int64RegionAt(
          sr->begin, sr->scheme, sr->param, sr->rows, lr, sr->end);
      const uint32_t g = LookupLutVal(v, min_u, span, lut);
      out_g[i] = g;
      alive += static_cast<uint32_t>(g != kAbsent);
    }
    return alive;
  }

  // Sparse point-read of `row_indices[0..m)` (global row indices within the
  // current sub-region) without decoding unhit rows.
  bool GatherSubValues(uint32_t row_base, uint32_t sub_n,
                       const uint32_t* local_rows, uint32_t m,
                       int64_t* out_vals,
                       std::array<int64_t, PaxChunk::kRowGroupSize>* tmp_vals) {
    if (col->kind == PaxCompressedJit::CompressedColRef::Kind::kFlatI64) {
      const auto* vals =
          reinterpret_cast<const int64_t*>(col->raw_bytes.data());
      for (uint32_t j = 0; j < m; ++j) {
        out_vals[j] = vals[row_base + local_rows[j]];
      }
      return true;
    }
    if (col->kind == PaxCompressedJit::CompressedColRef::Kind::kFor) {
      const auto base_u = static_cast<uint64_t>(col->for_base);
      const uint8_t* dp = col->raw_bytes.data();
      for (uint32_t j = 0; j < m; ++j) {
        out_vals[j] =
            LoadForValue(dp, col->for_width, base_u, row_base + local_rows[j]);
      }
      return true;
    }
    if (col->kind == PaxCompressedJit::CompressedColRef::Kind::kNarrowDict) {
      if (col->is_const_code && col->raw_bytes.empty()) {
        const int64_t v = (col->const_code < col->dict_size)
                              ? col->dict_entries[col->const_code]
                              : 0;
        std::fill_n(out_vals, m, v);
        return true;
      }
      const uint8_t* dp = col->raw_bytes.data() + row_base;
      for (uint32_t j = 0; j < m; ++j) {
        const uint8_t c = dp[local_rows[j]];
        out_vals[j] = (c < col->dict_size) ? col->dict_entries[c] : 0;
      }
      return true;
    }
    uint32_t lrow = 0;
    const RegionSlice* reg = FindSub(row_base, &lrow);
    if (reg != nullptr && lrow == 0 && reg->rows == sub_n) {
      auto is_fast_ra = [](PaxChunk::Scheme sc) noexcept {
        switch (sc) {
          case PaxChunk::Scheme::kPlain:
          case PaxChunk::Scheme::kConst:
          case PaxChunk::Scheme::kForBp:
          case PaxChunk::Scheme::kBitWeave:
          case PaxChunk::Scheme::kDict:
          case PaxChunk::Scheme::kOpDict:
          case PaxChunk::Scheme::kAlp:
          case PaxChunk::Scheme::kArith:
          case PaxChunk::Scheme::kLane:
          case PaxChunk::Scheme::kMod:
          case PaxChunk::Scheme::kBitmap:
          case PaxChunk::Scheme::kPfor:
          case PaxChunk::Scheme::kRleIdx:
          case PaxChunk::Scheme::kTopk:
          case PaxChunk::Scheme::kPla:
            return true;
          default:
            return false;
        }
      };
      if (m * 4 < sub_n && is_fast_ra(reg->scheme)) {
        for (uint32_t j = 0; j < m; ++j) {
          out_vals[j] =
              pax_detail::Int64RegionAt(reg->begin, reg->scheme, reg->param,
                                        sub_n, local_rows[j], reg->end);
        }
        return true;
      }
      if (!DecodePaxSubRegionNumeric(reg->begin, reg->Size(), reg->scheme,
                                     reg->param, sub_n, tmp_vals->data())) {
        return false;
      }
      for (uint32_t j = 0; j < m; ++j) {
        out_vals[j] = (*tmp_vals)[local_rows[j]];
      }
      return true;
    }
    for (uint32_t j = 0; j < m; ++j) {
      uint32_t lr = 0;
      const RegionSlice* sr = FindSub(row_base + local_rows[j], &lr);
      if (sr == nullptr) {
        return false;
      }
      out_vals[j] = pax_detail::Int64RegionAt(sr->begin, sr->scheme, sr->param,
                                              sr->rows, lr, sr->end);
    }
    return true;
  }

  // Evaluates either a dense `lut` (when `lut != nullptr`) or a compact
  // semi-filter bitset `bits` (when `lut == nullptr && bits != nullptr`,
  // writing `0` for hit and `kAbsentSlot` for miss).
  uint32_t EvalDimSlice(
      uint32_t row_base, uint32_t sub_n, uint64_t min_u, uint64_t span,
      const uint32_t* lut, const uint64_t* bits, uint32_t* out_g,
      std::array<int64_t, PaxChunk::kRowGroupSize>* tmp_vals) {
    if (lut != nullptr) {
      return EvalLutSlice(row_base, sub_n, min_u, span, lut, out_g, tmp_vals);
    }
    constexpr uint32_t kAbsent = PaxCompressedJit::Star2DimAggSpec::kAbsentSlot;
    if (span == 0 || bits == nullptr) {
      std::fill_n(out_g, sub_n, kAbsent);
      return 0;
    }
    if (col->kind == PaxCompressedJit::CompressedColRef::Kind::kPaxNative) {
      uint32_t lrow = 0;
      const RegionSlice* reg = FindSub(row_base, &lrow);
      if (reg != nullptr && lrow == 0 && reg->rows == sub_n) {
        if (reg->scheme == PaxChunk::Scheme::kConst && reg->Size() >= 8) {
          const auto cv = static_cast<int64_t>(ReadBE64(reg->begin));
          const uint32_t g = LookupDimSlot(cv, min_u, span, nullptr, bits);
          if (g == kAbsent) {
            std::fill_n(out_g, sub_n, kAbsent);
            return 0;
          }
          if (nulls == nullptr) {
            std::fill_n(out_g, sub_n, 0U);
            return sub_n;
          }
          uint32_t alive = 0;
          for (uint32_t i = 0; i < sub_n; ++i) {
            const bool ok = nulls[row_base + i] == 0U;
            out_g[i] = ok ? 0U : kAbsent;
            alive += static_cast<uint32_t>(ok);
          }
          return alive;
        }
        if (reg->scheme == PaxChunk::Scheme::kRleBp) {
          pax_detail::RleBpRegion rle;
          if (pax_detail::ParseRleBpRegion(reg->begin, sub_n, reg->param,
                                           reg->end, &rle)) {
            uint32_t pos = 0;
            uint32_t alive = 0;
            for (uint32_t run = 0; run < rle.runs && pos < sub_n; ++run) {
              const uint32_t rlen = pax_detail::RleBpLengthAt(rle, run);
              const int64_t v = pax_detail::RleBpValueAt(rle, run);
              const uint32_t take = std::min<uint32_t>(rlen, sub_n - pos);
              const uint32_t g = LookupDimSlot(v, min_u, span, nullptr, bits);
              if (g == kAbsent) {
                std::fill_n(out_g + pos, take, kAbsent);
              } else if (nulls == nullptr) {
                std::fill_n(out_g + pos, take, 0U);
                alive += take;
              } else {
                for (uint32_t k = 0; k < take; ++k) {
                  const bool ok = nulls[row_base + pos + k] == 0U;
                  out_g[pos + k] = ok ? 0U : kAbsent;
                  alive += static_cast<uint32_t>(ok);
                }
              }
              pos += take;
            }
            if (pos < sub_n) {
              std::fill_n(out_g + pos, sub_n - pos, kAbsent);
            }
            return alive;
          }
        }
#ifdef TINYLAMB_HAS_LLVM
        if (reg->scheme == PaxChunk::Scheme::kBitWeave && reg->Size() >= 9) {
          const auto base = static_cast<int64_t>(ReadBE64(reg->begin));
          const uint32_t w = static_cast<uint8_t>(reg->begin[8]);
          if (w >= 1 && w <= 56 &&
              reg->Size() - 9 >= (static_cast<size_t>(sub_n) * w + 7) / 8) {
            if (auto fn = GetBitWeaveDenseBitsetKernel(w, false, nullptr)) {
              const uint32_t safe_n =
                  SafeBitUnpackCount(reg->Size() - 9, sub_n, w);
              std::array<uint64_t, PaxChunk::kRowGroupSize / 64> words{};
              const uint32_t hits =
                  fn(reinterpret_cast<const uint8_t*>(reg->begin + 9), sub_n,
                     safe_n, static_cast<uint64_t>(base) - min_u, span, bits,
                     words.data());
              if (hits == 0) {
                return 0;
              }
              std::fill_n(out_g, sub_n, kAbsent);
              uint32_t alive = 0;
              const uint32_t nwords = (sub_n + 63U) / 64U;
              for (uint32_t wi = 0; wi < nwords; ++wi) {
                uint64_t m = words[wi];
                while (m != 0ULL) {
                  const auto b = static_cast<uint32_t>(__builtin_ctzll(m));
                  const uint32_t i = (wi * 64U) + b;
                  if (i < sub_n &&
                      (nulls == nullptr || nulls[row_base + i] == 0U)) {
                    out_g[i] = 0U;
                    ++alive;
                  }
                  m &= (m - 1ULL);
                }
              }
              return alive;
            }
          }
        }
#endif
        if (DecodePaxSubRegionNumeric(reg->begin, reg->Size(), reg->scheme,
                                      reg->param, sub_n, tmp_vals->data())) {
          uint32_t alive = 0;
          for (uint32_t i = 0; i < sub_n; ++i) {
            if (nulls != nullptr && nulls[row_base + i] != 0U) {
              out_g[i] = kAbsent;
              continue;
            }
            const uint32_t g =
                LookupDimSlot((*tmp_vals)[i], min_u, span, nullptr, bits);
            out_g[i] = g;
            alive += static_cast<uint32_t>(g != kAbsent);
          }
          return alive;
        }
      }
    }
    // General fallback (kFor, kNarrowDict, or unaligned sub-region).
    uint32_t alive = 0;
    if (col->kind == PaxCompressedJit::CompressedColRef::Kind::kFor) {
      const auto base_u = static_cast<uint64_t>(col->for_base);
      const uint8_t* dp = col->raw_bytes.data();
      for (uint32_t i = 0; i < sub_n; ++i) {
        const uint32_t r = row_base + i;
        if (nulls != nullptr && nulls[r] != 0U) {
          out_g[i] = kAbsent;
          continue;
        }
        const int64_t v = LoadForValue(dp, col->for_width, base_u, r);
        const uint32_t g = LookupDimSlot(v, min_u, span, nullptr, bits);
        out_g[i] = g;
        alive += static_cast<uint32_t>(g != kAbsent);
      }
      return alive;
    }
    if (col->kind == PaxCompressedJit::CompressedColRef::Kind::kNarrowDict) {
      if (col->is_const_code && col->raw_bytes.empty()) {
        const uint32_t g =
            (col->const_code < col->dict_size)
                ? LookupDimSlot(col->dict_entries[col->const_code], min_u, span,
                                nullptr, bits)
                : kAbsent;
        if (g == kAbsent) {
          std::fill_n(out_g, sub_n, kAbsent);
          return 0;
        }
        for (uint32_t i = 0; i < sub_n; ++i) {
          const bool ok = nulls == nullptr || nulls[row_base + i] == 0U;
          out_g[i] = ok ? 0U : kAbsent;
          alive += static_cast<uint32_t>(ok);
        }
        return alive;
      }
      const uint8_t* dp = col->raw_bytes.data() + row_base;
      for (uint32_t i = 0; i < sub_n; ++i) {
        if (nulls != nullptr && nulls[row_base + i] != 0U) {
          out_g[i] = kAbsent;
          continue;
        }
        const uint8_t c = dp[i];
        const uint32_t g = (c < col->dict_size)
                               ? LookupDimSlot(col->dict_entries[c], min_u,
                                               span, nullptr, bits)
                               : kAbsent;
        out_g[i] = g;
        alive += static_cast<uint32_t>(g != kAbsent);
      }
      return alive;
    }
    for (uint32_t i = 0; i < sub_n; ++i) {
      const uint32_t r = row_base + i;
      if (nulls != nullptr && nulls[r] != 0U) {
        out_g[i] = kAbsent;
        continue;
      }
      uint32_t lr = 0;
      const RegionSlice* sr = FindSub(r, &lr);
      if (sr == nullptr) {
        out_g[i] = kAbsent;
        continue;
      }
      const int64_t v = pax_detail::Int64RegionAt(
          sr->begin, sr->scheme, sr->param, sr->rows, lr, sr->end);
      const uint32_t g = LookupDimSlot(v, min_u, span, nullptr, bits);
      out_g[i] = g;
      alive += static_cast<uint32_t>(g != kAbsent);
    }
    return alive;
  }

  // Fast direct-to-row-indices bitset filter when fk0 already matched 100% of
  // rows in the sub-region (`bits0 != nullptr && alive0 == sub_n`). Avoids
  // filling and scanning a PaxChunk::kRowGroupSize-element (1024) `sub_g1`
  // array when selectivity is low
  // (e.g. DS_Q07 `ss_cdemo_sk` 1.4% selectivity -> ~29 hits/sub-region).
  // Returns -1 if not handled (caller falls back to EvalDimSlice).
  int32_t TryEvalBitsetDirectToRows(uint32_t row_base, uint32_t sub_n,
                                    uint64_t min_u, uint64_t span,
                                    const uint64_t* bits, uint32_t* out_rows) {
#ifdef TINYLAMB_HAS_LLVM
    if (col->kind != PaxCompressedJit::CompressedColRef::Kind::kPaxNative ||
        span == 0 || bits == nullptr) {
      return -1;
    }
    uint32_t lrow = 0;
    const RegionSlice* reg = FindSub(row_base, &lrow);
    if (reg == nullptr || lrow != 0 || reg->rows != sub_n ||
        reg->scheme != PaxChunk::Scheme::kBitWeave || reg->Size() < 9) {
      return -1;
    }
    const auto base = static_cast<int64_t>(ReadBE64(reg->begin));
    const uint32_t w = static_cast<uint8_t>(reg->begin[8]);
    if (w < 1 || w > 56 ||
        reg->Size() - 9 < (static_cast<size_t>(sub_n) * w + 7) / 8) {
      return -1;
    }
    auto fn = GetBitWeaveDenseBitsetKernel(w, false, nullptr);
    if (fn == nullptr) {
      return -1;
    }
    const uint32_t safe_n = SafeBitUnpackCount(reg->Size() - 9, sub_n, w);
    std::array<uint64_t, PaxChunk::kRowGroupSize / 64> words{};
    const uint32_t hits =
        fn(reinterpret_cast<const uint8_t*>(reg->begin + 9), sub_n, safe_n,
           static_cast<uint64_t>(base) - min_u, span, bits, words.data());
    if (hits == 0) {
      return 0;
    }
    uint32_t nhit = 0;
    const uint32_t nwords = (sub_n + 63U) / 64U;
    for (uint32_t wi = 0; wi < nwords; ++wi) {
      uint64_t m = words[wi];
      while (m != 0ULL) {
        const auto b = static_cast<uint32_t>(__builtin_ctzll(m));
        const uint32_t i = (wi * 64U) + b;
        if (i < sub_n && (nulls == nullptr || nulls[row_base + i] == 0U)) {
          out_rows[nhit++] = i;
        }
        m &= (m - 1ULL);
      }
    }
    return static_cast<int32_t>(nhit);
#else
    (void)row_base;
    (void)sub_n;
    (void)min_u;
    (void)span;
    (void)bits;
    (void)out_rows;
    return -1;
#endif
  }
};

enum class StarJitColEnc : uint8_t {
  kNone = 0,
  kFlatI64 = 1,
  kForU8 = 2,
  kForU16 = 3,
  kForU32 = 4,
  kConstI64 = 5,
  kNarrowDictI64 = 6,
  kForU64 = 7,
};

struct StarJitColKey {
  uint8_t enc{0};
  uint8_t has_null{0};

  auto operator<=>(const StarJitColKey&) const = default;
};

struct StarJoinKernelKey {
  static constexpr size_t kMaxDims =
      2 + PaxCompressedJit::Star2DimAggSpec::kMaxExtraDims;
  static constexpr size_t kMaxAggs =
      PaxCompressedJit::Star2DimAggSpec::kMaxAggs;

  uint8_t num_dims{0};
  std::array<StarJitColKey, kMaxDims> dim_cols{};
  std::array<uint8_t, kMaxDims> dim_is_bitset{};
  std::array<uint8_t, kMaxDims> dim_dict_lut{};
  uint8_t has_local_range{0};
  uint8_t local_range_same_as_agg0{0};
  uint8_t local_range_dict_lut{0};
  StarJitColKey local_range_col{};
  uint8_t has_fact_gkey{0};
  uint8_t fact_gkey_same_as_local_range{0};
  uint8_t fact_gkey_dict_lut{0};
  StarJitColKey fact_gkey_col{};
  uint8_t num_aggs{0};
  std::array<uint8_t, kMaxAggs> agg_kind{};
  std::array<StarJitColKey, kMaxAggs> agg_cols{};
  std::array<uint8_t, kMaxAggs> agg_has_cnt{};
  std::array<uint8_t, kMaxAggs> agg_has_sum{};
  std::array<uint8_t, kMaxAggs> agg_has_pos_neg{};
  std::array<uint8_t, kMaxAggs> agg_use_cnt_sum_i64{};
  uint8_t has_seen{0};

  auto operator<=>(const StarJoinKernelKey&) const = default;
};

struct StarJoinColRuntime {
  const uint8_t* data{nullptr};
  const uint8_t* nulls{nullptr};
  const int64_t* dict{nullptr};
  uint64_t base_or_const{0};
  uint32_t dict_size{0};
  uint32_t pad{0};
};

struct StarJoinRuntimeArgs {
  static constexpr size_t kMaxDims = StarJoinKernelKey::kMaxDims;
  static constexpr size_t kMaxAggs = StarJoinKernelKey::kMaxAggs;

  std::array<StarJoinColRuntime, kMaxDims> dims{};
  std::array<uint64_t, kMaxDims> dim_min{};
  std::array<uint64_t, kMaxDims> dim_span{};
  std::array<const void*, kMaxDims> dim_table{};
  StarJoinColRuntime local_range{};
  uint64_t local_lo{0};
  uint64_t local_rspan{0};
  const void* local_dict_lut{nullptr};
  StarJoinColRuntime fact_gkey{};
  uint64_t fact_gkey_min{0};
  uint64_t fact_gkey_span{0};
  const uint32_t* fact_gkey_dict_lut{nullptr};
  uint32_t fact_gkey_stride{1};
  uint32_t dense_groups{0};
  std::array<StarJoinColRuntime, kMaxAggs> aggs{};
  uint8_t* seen{nullptr};
  std::array<uint64_t*, kMaxAggs> cnt{};
  std::array<PaxCompressedJit::Star2DimAggState::Int128*, kMaxAggs> sum_i{};
  std::array<PaxCompressedJit::Star2DimAggState::Int128*, kMaxAggs> pos_i{};
  std::array<PaxCompressedJit::Star2DimAggState::Int128*, kMaxAggs> neg_i{};
  std::array<PaxCompressedJit::Star2DimAggState::CntSumI64*, kMaxAggs>
      cnt_sum_i64{};
  std::array<double*, kMaxAggs> sum_d{};
};

using StarJoinKernelFn = void (*)(uint32_t n, const StarJoinRuntimeArgs* args,
                                  uint64_t* matched_out,
                                  uint8_t* non_finite_out);

#ifdef TINYLAMB_HAS_LLVM
struct StarJoinKernelKeyHash {
  size_t operator()(const StarJoinKernelKey& k) const noexcept {
    size_t h = 1469598103934665603ULL;
    auto mix = [&](uint8_t v) noexcept {
      h ^= static_cast<size_t>(v);
      h *= 1099511628211ULL;
    };
    mix(k.num_dims);
    for (const auto& c : k.dim_cols) {
      mix(c.enc);
      mix(c.has_null);
    }
    for (uint8_t v : k.dim_is_bitset) mix(v);
    for (uint8_t v : k.dim_dict_lut) mix(v);
    mix(k.has_local_range);
    mix(k.local_range_same_as_agg0);
    mix(k.local_range_dict_lut);
    mix(k.local_range_col.enc);
    mix(k.local_range_col.has_null);
    mix(k.has_fact_gkey);
    mix(k.fact_gkey_same_as_local_range);
    mix(k.fact_gkey_dict_lut);
    mix(k.fact_gkey_col.enc);
    mix(k.fact_gkey_col.has_null);
    mix(k.num_aggs);
    for (uint8_t v : k.agg_kind) mix(v);
    for (const auto& c : k.agg_cols) {
      mix(c.enc);
      mix(c.has_null);
    }
    for (uint8_t v : k.agg_has_cnt) mix(v);
    for (uint8_t v : k.agg_has_sum) mix(v);
    for (uint8_t v : k.agg_has_pos_neg) mix(v);
    for (uint8_t v : k.agg_use_cnt_sum_i64) mix(v);
    mix(k.has_seen);
    return h;
  }
};
#endif

KernelLease<StarJoinKernelFn> GetStarJoinAggKernel(
    const StarJoinKernelKey& key) {
#ifndef TINYLAMB_HAS_LLVM
  (void)key;
  return nullptr;
#else
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto& cache =
      *new jit_detail::SingleflightJitCache<StarJoinKernelKey, KernelOwnerPtr,
                                            StarJoinKernelKeyHash>(
          256, 12ULL * 1024 * 1024);
  auto owner = cache.GetOrCompile(
      key,
      [&key]() -> KernelOwnerPtr {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_star_join_agg", *ctx);
        llvm::IRBuilder<> b(*ctx);
        llvm::Type* void_ty = b.getVoidTy();
        llvm::Type* i8 = b.getInt8Ty();
        llvm::Type* i16 = b.getInt16Ty();
        llvm::Type* i32 = b.getInt32Ty();
        llvm::Type* i64 = b.getInt64Ty();
        llvm::Type* i128 = b.getInt128Ty();
        llvm::Type* f64 = b.getDoubleTy();
        llvm::Type* ptr_ty = llvm::PointerType::getUnqual(*ctx);

        // External C-ABI wrapper: unpacks StarJoinRuntimeArgs and delegates to
        // an internal helper whose every pointer argument carries `noalias`
        // (plus `readonly` for inputs), letting LLVM O3 disambiguate
        // loads/stores across column arrays, LUTs, and accumulators (via
        // !alias.scope / !noalias after inlining).
        auto* fn_ty = llvm::FunctionType::get(
            void_ty, {i32, ptr_ty, ptr_ty, ptr_ty}, false);
        auto* wrapper_fn = llvm::Function::Create(
            fn_ty, llvm::Function::ExternalLinkage, "star_join_agg", mod.get());
        wrapper_fn->addParamAttr(1, llvm::Attribute::NoAlias);
        wrapper_fn->addParamAttr(1, llvm::Attribute::ReadOnly);
        wrapper_fn->addParamAttr(2, llvm::Attribute::NoAlias);
        wrapper_fn->addParamAttr(3, llvm::Attribute::NoAlias);

        llvm::BasicBlock* w_entry =
            llvm::BasicBlock::Create(*ctx, "entry", wrapper_fn);
        b.SetInsertPoint(w_entry);
        llvm::Value* args_ptr = wrapper_fn->getArg(1);

        auto load_field = [&](size_t byte_off, llvm::Type* ty,
                              const char* name) -> llvm::Value* {
          llvm::Value* gep =
              b.CreateInBoundsGEP(i8, args_ptr, b.getInt64(byte_off), "");
          return b.CreateLoad(ty, gep, name);
        };

        // Dynamic parameter builder for internal `star_join_agg_impl`.
        std::vector<llvm::Type*> impl_param_tys;
        std::vector<llvm::Value*> impl_call_args;
        struct PtrParamAttr {
          unsigned idx;
          bool is_readonly;
        };
        std::vector<PtrParamAttr> impl_ptr_attrs;

        auto add_scalar_arg = [&](llvm::Value* v) -> int {
          const int idx = static_cast<int>(impl_param_tys.size());
          impl_param_tys.push_back(v->getType());
          impl_call_args.push_back(v);
          return idx;
        };
        auto add_ptr_arg = [&](llvm::Value* v, bool is_readonly) -> int {
          const int idx = static_cast<int>(impl_param_tys.size());
          impl_param_tys.push_back(ptr_ty);
          impl_call_args.push_back(v);
          impl_ptr_attrs.push_back({static_cast<unsigned>(idx), is_readonly});
          return idx;
        };

        const int idx_n = add_scalar_arg(wrapper_fn->getArg(0));
        const int idx_matched_out = add_ptr_arg(wrapper_fn->getArg(2), false);
        const int idx_non_finite_out =
            add_ptr_arg(wrapper_fn->getArg(3), false);

        struct ColParamIdx {
          int data{-1};
          int nulls{-1};
          int dict{-1};
          int base{-1};
          int dict_size{-1};
        };
        auto preload_col_idx = [&](size_t col_off, const StarJitColKey& ck,
                                   bool dict_lut_mode) -> ColParamIdx {
          ColParamIdx cp;
          const auto enc = static_cast<StarJitColEnc>(ck.enc);
          if (enc == StarJitColEnc::kNone) {
            if (ck.has_null) {
              cp.nulls = add_ptr_arg(
                  load_field(col_off + offsetof(StarJoinColRuntime, nulls),
                             ptr_ty, "c.nulls"),
                  true);
            }
            return cp;
          }
          if (enc != StarJitColEnc::kConstI64) {
            cp.data = add_ptr_arg(
                load_field(col_off + offsetof(StarJoinColRuntime, data), ptr_ty,
                           "c.data"),
                true);
          }
          if (ck.has_null) {
            cp.nulls = add_ptr_arg(
                load_field(col_off + offsetof(StarJoinColRuntime, nulls),
                           ptr_ty, "c.nulls"),
                true);
          }
          if (!dict_lut_mode) {
            if (enc == StarJitColEnc::kForU8 || enc == StarJitColEnc::kForU16 ||
                enc == StarJitColEnc::kForU32 ||
                enc == StarJitColEnc::kForU64 ||
                enc == StarJitColEnc::kConstI64) {
              cp.base = add_scalar_arg(load_field(
                  col_off + offsetof(StarJoinColRuntime, base_or_const), i64,
                  "c.base"));
            }
            if (enc == StarJitColEnc::kNarrowDictI64) {
              cp.dict = add_ptr_arg(
                  load_field(col_off + offsetof(StarJoinColRuntime, dict),
                             ptr_ty, "c.dict"),
                  true);
              cp.dict_size = add_scalar_arg(
                  load_field(col_off + offsetof(StarJoinColRuntime, dict_size),
                             i32, "c.dsz"));
            }
          }
          return cp;
        };

        std::array<ColParamIdx, StarJoinKernelKey::kMaxDims> idx_dims{};
        std::array<int, StarJoinKernelKey::kMaxDims> idx_dim_min{};
        std::array<int, StarJoinKernelKey::kMaxDims> idx_dim_span{};
        std::array<int, StarJoinKernelKey::kMaxDims> idx_dim_tbl{};
        idx_dim_min.fill(-1);
        idx_dim_span.fill(-1);
        idx_dim_tbl.fill(-1);
        for (uint8_t d = 0; d < key.num_dims; ++d) {
          const bool use_dlut = (key.dim_dict_lut[d] != 0);
          idx_dims[d] = preload_col_idx(offsetof(StarJoinRuntimeArgs, dims) +
                                            (d * sizeof(StarJoinColRuntime)),
                                        key.dim_cols[d], use_dlut);
          if (!use_dlut) {
            idx_dim_min[d] = add_scalar_arg(load_field(
                offsetof(StarJoinRuntimeArgs, dim_min) + (d * sizeof(uint64_t)),
                i64, "d.min"));
            idx_dim_span[d] = add_scalar_arg(
                load_field(offsetof(StarJoinRuntimeArgs, dim_span) +
                               (d * sizeof(uint64_t)),
                           i64, "d.span"));
          }
          idx_dim_tbl[d] =
              add_ptr_arg(load_field(offsetof(StarJoinRuntimeArgs, dim_table) +
                                         (d * sizeof(void*)),
                                     ptr_ty, "d.tbl"),
                          true);
        }

        ColParamIdx idx_loc{};
        int idx_loc_lo = -1;
        int idx_loc_rspan = -1;
        int idx_loc_dlut = -1;
        if (key.has_local_range != 0U) {
          const bool use_dlut = (key.local_range_dict_lut != 0);
          idx_loc = preload_col_idx(offsetof(StarJoinRuntimeArgs, local_range),
                                    key.local_range_col, use_dlut);
          if (use_dlut) {
            idx_loc_dlut = add_ptr_arg(
                load_field(offsetof(StarJoinRuntimeArgs, local_dict_lut),
                           ptr_ty, "loc.dlut"),
                true);
          } else {
            idx_loc_lo = add_scalar_arg(load_field(
                offsetof(StarJoinRuntimeArgs, local_lo), i64, "loc.lo"));
            idx_loc_rspan = add_scalar_arg(load_field(
                offsetof(StarJoinRuntimeArgs, local_rspan), i64, "loc.rspan"));
          }
        }

        ColParamIdx idx_fgk{};
        int idx_fgk_min = -1;
        int idx_fgk_span = -1;
        int idx_fgk_stride = -1;
        int idx_fgk_dlut = -1;
        if (key.has_fact_gkey != 0U) {
          if (key.fact_gkey_same_as_local_range != 0U) {
            if (key.local_range_dict_lut == 0U) {
              idx_fgk_min = add_scalar_arg(
                  load_field(offsetof(StarJoinRuntimeArgs, fact_gkey_min), i64,
                             "fgk.min"));
              idx_fgk_span = add_scalar_arg(
                  load_field(offsetof(StarJoinRuntimeArgs, fact_gkey_span), i64,
                             "fgk.span"));
              idx_fgk_stride = add_scalar_arg(
                  load_field(offsetof(StarJoinRuntimeArgs, fact_gkey_stride),
                             i32, "fgk.stride"));
            }
          } else if (key.fact_gkey_dict_lut != 0U) {
            idx_fgk = preload_col_idx(offsetof(StarJoinRuntimeArgs, fact_gkey),
                                      key.fact_gkey_col, true);
            idx_fgk_dlut = add_ptr_arg(
                load_field(offsetof(StarJoinRuntimeArgs, fact_gkey_dict_lut),
                           ptr_ty, "fgk.dlut"),
                true);
          } else {
            idx_fgk = preload_col_idx(offsetof(StarJoinRuntimeArgs, fact_gkey),
                                      key.fact_gkey_col, false);
            idx_fgk_min = add_scalar_arg(load_field(
                offsetof(StarJoinRuntimeArgs, fact_gkey_min), i64, "fgk.min"));
            idx_fgk_span = add_scalar_arg(
                load_field(offsetof(StarJoinRuntimeArgs, fact_gkey_span), i64,
                           "fgk.span"));
            idx_fgk_stride = add_scalar_arg(
                load_field(offsetof(StarJoinRuntimeArgs, fact_gkey_stride), i32,
                           "fgk.stride"));
          }
        }

        const int idx_dense_groups = add_scalar_arg(load_field(
            offsetof(StarJoinRuntimeArgs, dense_groups), i32, "dense.groups"));
        const int idx_seen =
            (key.has_seen != 0U)
                ? add_ptr_arg(load_field(offsetof(StarJoinRuntimeArgs, seen),
                                         ptr_ty, "seen"),
                              false)
                : -1;

        std::array<ColParamIdx, StarJoinKernelKey::kMaxAggs> idx_aggs{};
        std::array<int, StarJoinKernelKey::kMaxAggs> idx_cnt{};
        std::array<int, StarJoinKernelKey::kMaxAggs> idx_sum_i{};
        std::array<int, StarJoinKernelKey::kMaxAggs> idx_pos_i{};
        std::array<int, StarJoinKernelKey::kMaxAggs> idx_neg_i{};
        std::array<int, StarJoinKernelKey::kMaxAggs> idx_cnt_sum_i64{};
        std::array<int, StarJoinKernelKey::kMaxAggs> idx_sum_d{};
        idx_cnt.fill(-1);
        idx_sum_i.fill(-1);
        idx_pos_i.fill(-1);
        idx_neg_i.fill(-1);
        idx_cnt_sum_i64.fill(-1);
        idx_sum_d.fill(-1);
        for (uint8_t a = 0; a < key.num_aggs; ++a) {
          if (key.agg_kind[a] != 0 &&
              (a != 0 || key.local_range_same_as_agg0 == 0U)) {
            idx_aggs[a] = preload_col_idx(offsetof(StarJoinRuntimeArgs, aggs) +
                                              (a * sizeof(StarJoinColRuntime)),
                                          key.agg_cols[a], false);
          }
          if (key.agg_kind[a] == 2 && (key.agg_use_cnt_sum_i64[a] != 0U)) {
            idx_cnt_sum_i64[a] = add_ptr_arg(
                load_field(offsetof(StarJoinRuntimeArgs, cnt_sum_i64) +
                               (a * sizeof(void*)),
                           ptr_ty, "agg.csi64"),
                false);
            continue;
          }
          if (key.agg_has_cnt[a] != 0U) {
            idx_cnt[a] =
                add_ptr_arg(load_field(offsetof(StarJoinRuntimeArgs, cnt) +
                                           (a * sizeof(void*)),
                                       ptr_ty, "agg.cnt"),
                            false);
          }
          if (key.agg_has_sum[a] != 0U) {
            if (key.agg_kind[a] == 2) {
              idx_sum_i[a] =
                  add_ptr_arg(load_field(offsetof(StarJoinRuntimeArgs, sum_i) +
                                             (a * sizeof(void*)),
                                         ptr_ty, "agg.sumi"),
                              false);
            } else if (key.agg_kind[a] == 3) {
              idx_sum_d[a] =
                  add_ptr_arg(load_field(offsetof(StarJoinRuntimeArgs, sum_d) +
                                             (a * sizeof(void*)),
                                         ptr_ty, "agg.sumd"),
                              false);
            }
          }
          if (key.agg_has_pos_neg[a] != 0U) {
            idx_pos_i[a] =
                add_ptr_arg(load_field(offsetof(StarJoinRuntimeArgs, pos_i) +
                                           (a * sizeof(void*)),
                                       ptr_ty, "agg.posi"),
                            false);
            idx_neg_i[a] =
                add_ptr_arg(load_field(offsetof(StarJoinRuntimeArgs, neg_i) +
                                           (a * sizeof(void*)),
                                       ptr_ty, "agg.negi"),
                            false);
          }
        }

        auto* impl_ty = llvm::FunctionType::get(void_ty, impl_param_tys, false);
        auto* fn =
            llvm::Function::Create(impl_ty, llvm::Function::InternalLinkage,
                                   "star_join_agg_impl", mod.get());
        for (const auto& pa : impl_ptr_attrs) {
          fn->addParamAttr(pa.idx, llvm::Attribute::NoAlias);
          if (pa.is_readonly) {
            fn->addParamAttr(pa.idx, llvm::Attribute::ReadOnly);
          }
        }

        // Emit tail call from wrapper -> internal noalias helper.
        auto* call_inst = b.CreateCall(fn, impl_call_args);
        call_inst->setTailCall(true);
        b.CreateRetVoid();

        // Bind helper parameter SSA values inside `star_join_agg_impl`.
        auto arg_at = [&](int idx) -> llvm::Value* {
          return (idx >= 0) ? fn->getArg(static_cast<unsigned>(idx)) : nullptr;
        };
        struct PreloadedCol {
          llvm::Value* data{nullptr};
          llvm::Value* nulls{nullptr};
          llvm::Value* dict{nullptr};
          llvm::Value* base{nullptr};
          llvm::Value* dict_size{nullptr};
        };
        auto bind_col = [&](const ColParamIdx& cp) -> PreloadedCol {
          return PreloadedCol{.data = arg_at(cp.data),
                              .nulls = arg_at(cp.nulls),
                              .dict = arg_at(cp.dict),
                              .base = arg_at(cp.base),
                              .dict_size = arg_at(cp.dict_size)};
        };

        llvm::Value* n_arg = arg_at(idx_n);
        llvm::Value* matched_out = arg_at(idx_matched_out);
        llvm::Value* non_finite_out = arg_at(idx_non_finite_out);

        std::array<PreloadedCol, StarJoinKernelKey::kMaxDims> p_dims{};
        std::array<llvm::Value*, StarJoinKernelKey::kMaxDims> p_dim_min{};
        std::array<llvm::Value*, StarJoinKernelKey::kMaxDims> p_dim_span{};
        std::array<llvm::Value*, StarJoinKernelKey::kMaxDims> p_dim_tbl{};
        for (uint8_t d = 0; d < key.num_dims; ++d) {
          p_dims[d] = bind_col(idx_dims[d]);
          p_dim_min[d] = arg_at(idx_dim_min[d]);
          p_dim_span[d] = arg_at(idx_dim_span[d]);
          p_dim_tbl[d] = arg_at(idx_dim_tbl[d]);
        }
        PreloadedCol p_loc = bind_col(idx_loc);
        llvm::Value* p_loc_lo = arg_at(idx_loc_lo);
        llvm::Value* p_loc_rspan = arg_at(idx_loc_rspan);
        llvm::Value* p_loc_dlut = arg_at(idx_loc_dlut);
        PreloadedCol p_fgk = bind_col(idx_fgk);
        llvm::Value* p_fgk_min = arg_at(idx_fgk_min);
        llvm::Value* p_fgk_span = arg_at(idx_fgk_span);
        llvm::Value* p_fgk_stride = arg_at(idx_fgk_stride);
        llvm::Value* p_fgk_dlut = arg_at(idx_fgk_dlut);
        llvm::Value* p_dense_groups = arg_at(idx_dense_groups);
        llvm::Value* p_seen = arg_at(idx_seen);

        std::array<PreloadedCol, StarJoinKernelKey::kMaxAggs> p_aggs{};
        std::array<llvm::Value*, StarJoinKernelKey::kMaxAggs> p_cnt{};
        std::array<llvm::Value*, StarJoinKernelKey::kMaxAggs> p_sum_i{};
        std::array<llvm::Value*, StarJoinKernelKey::kMaxAggs> p_pos_i{};
        std::array<llvm::Value*, StarJoinKernelKey::kMaxAggs> p_neg_i{};
        std::array<llvm::Value*, StarJoinKernelKey::kMaxAggs> p_cnt_sum_i64{};
        std::array<llvm::Value*, StarJoinKernelKey::kMaxAggs> p_sum_d{};
        for (uint8_t a = 0; a < key.num_aggs; ++a) {
          p_aggs[a] = bind_col(idx_aggs[a]);
          p_cnt[a] = arg_at(idx_cnt[a]);
          p_sum_i[a] = arg_at(idx_sum_i[a]);
          p_pos_i[a] = arg_at(idx_pos_i[a]);
          p_neg_i[a] = arg_at(idx_neg_i[a]);
          p_cnt_sum_i64[a] = arg_at(idx_cnt_sum_i64[a]);
          p_sum_d[a] = arg_at(idx_sum_d[a]);
        }

        llvm::BasicBlock* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        llvm::BasicBlock* loop_hdr =
            llvm::BasicBlock::Create(*ctx, "loop.hdr", fn);
        llvm::BasicBlock* loop_body =
            llvm::BasicBlock::Create(*ctx, "loop.body", fn);
        llvm::BasicBlock* loop_latch =
            llvm::BasicBlock::Create(*ctx, "loop.latch", fn);
        llvm::BasicBlock* exit_bb = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        llvm::Value* n64 = b.CreateZExt(n_arg, i64, "n64");
        llvm::Value* is_empty = b.CreateICmpEQ(n_arg, b.getInt32(0), "empty");
        b.CreateCondBr(is_empty, exit_bb, loop_hdr);

        b.SetInsertPoint(loop_hdr);
        llvm::PHINode* idx_phi = b.CreatePHI(i64, 2, "i");
        llvm::PHINode* matched_phi = b.CreatePHI(i64, 2, "matched");
        idx_phi->addIncoming(b.getInt64(0), entry);
        matched_phi->addIncoming(b.getInt64(0), entry);
        b.CreateBr(loop_body);

        b.SetInsertPoint(loop_body);

        auto emit_load_col =
            [&](const StarJitColKey& ck, const PreloadedCol& pc,
                llvm::BasicBlock* on_null_bb, const char* tag) -> llvm::Value* {
          if (ck.has_null) {
            llvm::Value* np = b.CreateInBoundsGEP(i8, pc.nulls, idx_phi);
            llvm::Value* nv = b.CreateLoad(i8, np, "nv");
            llvm::Value* is_null = b.CreateICmpNE(nv, b.getInt8(0), "isnull");
            llvm::BasicBlock* nn_bb =
                llvm::BasicBlock::Create(*ctx, std::string(tag) + ".nn", fn);
            b.CreateCondBr(is_null, on_null_bb, nn_bb);
            b.SetInsertPoint(nn_bb);
          }
          switch (static_cast<StarJitColEnc>(ck.enc)) {
            case StarJitColEnc::kConstI64:
              return pc.base;
            case StarJitColEnc::kFlatI64: {
              llvm::Value* gp = b.CreateInBoundsGEP(i64, pc.data, idx_phi);
              return b.CreateLoad(i64, gp, tag);
            }
            case StarJitColEnc::kForU8: {
              llvm::Value* gp = b.CreateInBoundsGEP(i8, pc.data, idx_phi);
              llvm::Value* raw = b.CreateZExt(b.CreateLoad(i8, gp), i64);
              return b.CreateAdd(raw, pc.base, tag);
            }
            case StarJitColEnc::kForU16: {
              llvm::Value* gp = b.CreateInBoundsGEP(i16, pc.data, idx_phi);
              llvm::Value* raw = b.CreateZExt(b.CreateLoad(i16, gp), i64);
              return b.CreateAdd(raw, pc.base, tag);
            }
            case StarJitColEnc::kForU32: {
              llvm::Value* gp = b.CreateInBoundsGEP(i32, pc.data, idx_phi);
              llvm::Value* raw = b.CreateZExt(b.CreateLoad(i32, gp), i64);
              return b.CreateAdd(raw, pc.base, tag);
            }
            case StarJitColEnc::kForU64: {
              llvm::Value* gp = b.CreateInBoundsGEP(i64, pc.data, idx_phi);
              llvm::Value* raw = b.CreateLoad(i64, gp);
              return b.CreateAdd(raw, pc.base, tag);
            }
            case StarJitColEnc::kNarrowDictI64: {
              llvm::Value* gp = b.CreateInBoundsGEP(i8, pc.data, idx_phi);
              llvm::Value* c32 = b.CreateZExt(b.CreateLoad(i8, gp), i32);
              llvm::Value* inb = b.CreateICmpULT(c32, pc.dict_size);
              llvm::Value* safe_c = b.CreateSelect(inb, c32, b.getInt32(0));
              llvm::Value* dp =
                  b.CreateInBoundsGEP(i64, pc.dict, b.CreateZExt(safe_c, i64));
              llvm::Value* dv = b.CreateLoad(i64, dp);
              return b.CreateSelect(inb, dv, b.getInt64(0), tag);
            }
            default:
              return b.getInt64(0);
          }
        };

        // Track (value, incoming_block) edges into loop_latch for matched_next
        // PHI.
        std::vector<std::pair<llvm::Value*, llvm::BasicBlock*>> latch_edges;
        auto branch_miss = [&](llvm::Value* cond, llvm::BasicBlock* next_bb) {
          latch_edges.emplace_back(matched_phi, b.GetInsertBlock());
          b.CreateCondBr(cond, next_bb, loop_latch);
          b.SetInsertPoint(next_bb);
        };

        auto emit_null_miss = [&](const StarJitColKey& ck,
                                  const PreloadedCol& pc, const char* tag) {
          if (ck.has_null) {
            llvm::Value* np = b.CreateInBoundsGEP(i8, pc.nulls, idx_phi);
            llvm::Value* nv = b.CreateLoad(i8, np, "nv");
            llvm::Value* not_null =
                b.CreateICmpEQ(nv, b.getInt8(0), "not_null");
            llvm::BasicBlock* nn_bb =
                llvm::BasicBlock::Create(*ctx, std::string(tag) + ".nn", fn);
            branch_miss(not_null, nn_bb);
          }
        };

        // Wrapper for emit_load_col when NULL means row miss (branches to
        // loop_latch).
        auto emit_load_col_or_miss = [&](const StarJitColKey& ck,
                                         const PreloadedCol& pc,
                                         const char* tag) -> llvm::Value* {
          emit_null_miss(ck, pc, tag);
          StarJitColKey nonnull_ck = ck;
          nonnull_ck.has_null = 0;
          return emit_load_col(nonnull_ck, pc, loop_latch, tag);
        };

        // 1. Optional local closed-range filter (evaluated first to
        // short-circuit).
        llvm::Value* loc_val = nullptr;
        llvm::Value* loc_fgk_contrib = nullptr;
        if (key.has_local_range != 0U) {
          llvm::BasicBlock* after_loc =
              llvm::BasicBlock::Create(*ctx, "after.loc", fn);
          if (key.local_range_dict_lut != 0U) {
            emit_null_miss(key.local_range_col, p_loc, "loc");
            llvm::Value* cp = b.CreateInBoundsGEP(i8, p_loc.data, idx_phi);
            llvm::Value* code64 =
                b.CreateZExt(b.CreateLoad(i8, cp), i64, "loc.code");
            if (key.fact_gkey_same_as_local_range != 0U) {
              llvm::Value* lp = b.CreateInBoundsGEP(i32, p_loc_dlut, code64);
              loc_fgk_contrib = b.CreateLoad(i32, lp, "loc.fgk");
              llvm::Value* lok = b.CreateICmpNE(
                  loc_fgk_contrib,
                  b.getInt32(PaxCompressedJit::Star2DimAggSpec::kAbsentSlot),
                  "loc.ok");
              branch_miss(lok, after_loc);
            } else {
              llvm::Value* lp = b.CreateInBoundsGEP(i8, p_loc_dlut, code64);
              llvm::Value* pass = b.CreateLoad(i8, lp, "loc.pass");
              llvm::Value* lok = b.CreateICmpNE(pass, b.getInt8(0), "loc.ok");
              branch_miss(lok, after_loc);
            }
          } else {
            loc_val = emit_load_col_or_miss(key.local_range_col, p_loc, "loc");
            llvm::Value* loff = b.CreateSub(loc_val, p_loc_lo, "loc.off");
            llvm::Value* lok = b.CreateICmpULE(loff, p_loc_rspan, "loc.ok");
            branch_miss(lok, after_loc);
          }
        }

        // 2. Dimension lookups (1..5 dims): precomposed 256-entry dict LUT,
        // 1-bit bitset, or dense uint32 LUT.
        llvm::Value* cur_gid = b.getInt32(0);
        for (uint8_t d = 0; d < key.num_dims; ++d) {
          const std::string tag = "dim" + std::to_string(d);
          if (key.dim_dict_lut[d] != 0U) {
            emit_null_miss(key.dim_cols[d], p_dims[d], (tag + ".fk").c_str());
            llvm::Value* cp = b.CreateInBoundsGEP(i8, p_dims[d].data, idx_phi);
            llvm::Value* code64 =
                b.CreateZExt(b.CreateLoad(i8, cp), i64, tag + ".code");
            llvm::BasicBlock* next_bb =
                llvm::BasicBlock::Create(*ctx, tag + ".ok", fn);
            if (key.dim_is_bitset[d] != 0U) {
              llvm::Value* lp = b.CreateInBoundsGEP(i8, p_dim_tbl[d], code64);
              llvm::Value* pass = b.CreateLoad(i8, lp, tag + ".pass");
              llvm::Value* hit =
                  b.CreateICmpNE(pass, b.getInt8(0), tag + ".hit");
              branch_miss(hit, next_bb);
            } else {
              llvm::Value* lp = b.CreateInBoundsGEP(i32, p_dim_tbl[d], code64);
              llvm::Value* slot = b.CreateLoad(i32, lp, tag + ".slot");
              llvm::Value* hit = b.CreateICmpNE(
                  slot,
                  b.getInt32(PaxCompressedJit::Star2DimAggSpec::kAbsentSlot),
                  tag + ".hit");
              branch_miss(hit, next_bb);
              cur_gid =
                  (d == 0) ? slot : b.CreateAdd(cur_gid, slot, tag + ".gid");
            }
            continue;
          }

          llvm::Value* fk = emit_load_col_or_miss(key.dim_cols[d], p_dims[d],
                                                  (tag + ".fk").c_str());
          llvm::Value* off = b.CreateSub(fk, p_dim_min[d], tag + ".off");
          llvm::Value* inb = b.CreateICmpULT(off, p_dim_span[d], tag + ".inb");
          llvm::BasicBlock* tbl_bb =
              llvm::BasicBlock::Create(*ctx, tag + ".tbl", fn);
          branch_miss(inb, tbl_bb);

          if (key.dim_is_bitset[d] != 0U) {
            llvm::Value* widx = b.CreateLShr(off, b.getInt64(6), tag + ".widx");
            llvm::Value* bit = b.CreateAnd(off, b.getInt64(63), tag + ".bit");
            llvm::Value* wp = b.CreateInBoundsGEP(i64, p_dim_tbl[d], widx);
            llvm::Value* word = b.CreateLoad(i64, wp, tag + ".word");
            llvm::Value* sh = b.CreateLShr(word, bit);
            llvm::Value* hit = b.CreateICmpNE(b.CreateAnd(sh, b.getInt64(1)),
                                              b.getInt64(0), tag + ".hit");
            llvm::BasicBlock* next_bb =
                llvm::BasicBlock::Create(*ctx, tag + ".ok", fn);
            branch_miss(hit, next_bb);
          } else {
            llvm::Value* lp = b.CreateInBoundsGEP(i32, p_dim_tbl[d], off);
            llvm::Value* slot = b.CreateLoad(i32, lp, tag + ".slot");
            llvm::Value* hit = b.CreateICmpNE(
                slot,
                b.getInt32(PaxCompressedJit::Star2DimAggSpec::kAbsentSlot),
                tag + ".hit");
            llvm::BasicBlock* next_bb =
                llvm::BasicBlock::Create(*ctx, tag + ".ok", fn);
            branch_miss(hit, next_bb);
            cur_gid =
                (d == 0) ? slot : b.CreateAdd(cur_gid, slot, tag + ".gid");
          }
        }

        // 3. Optional fact-column GROUP BY key (late-materialized after dim
        // filters).
        if (key.has_fact_gkey != 0U) {
          if ((key.fact_gkey_same_as_local_range != 0U) &&
              (key.local_range_dict_lut != 0U)) {
            cur_gid = b.CreateAdd(cur_gid, loc_fgk_contrib, "gid.with.fgk");
          } else if (key.fact_gkey_dict_lut != 0U) {
            emit_null_miss(key.fact_gkey_col, p_fgk, "fgk");
            llvm::Value* cp = b.CreateInBoundsGEP(i8, p_fgk.data, idx_phi);
            llvm::Value* code64 =
                b.CreateZExt(b.CreateLoad(i8, cp), i64, "fgk.code");
            llvm::Value* lp = b.CreateInBoundsGEP(i32, p_fgk_dlut, code64);
            llvm::Value* fcontrib = b.CreateLoad(i32, lp, "fgk.contrib");
            llvm::Value* finb = b.CreateICmpNE(
                fcontrib,
                b.getInt32(PaxCompressedJit::Star2DimAggSpec::kAbsentSlot),
                "fgk.inb");
            llvm::BasicBlock* fgk_ok =
                llvm::BasicBlock::Create(*ctx, "fgk.ok", fn);
            branch_miss(finb, fgk_ok);
            cur_gid = b.CreateAdd(cur_gid, fcontrib, "gid.with.fgk");
          } else {
            llvm::Value* fgk_val =
                (key.fact_gkey_same_as_local_range != 0U)
                    ? loc_val
                    : emit_load_col_or_miss(key.fact_gkey_col, p_fgk, "fgk");
            llvm::Value* foff = b.CreateSub(fgk_val, p_fgk_min, "fgk.off");
            llvm::Value* finb = b.CreateICmpULT(foff, p_fgk_span, "fgk.inb");
            llvm::BasicBlock* fgk_ok =
                llvm::BasicBlock::Create(*ctx, "fgk.ok", fn);
            branch_miss(finb, fgk_ok);
            llvm::Value* foff32 = b.CreateTrunc(foff, i32);
            llvm::Value* fcontrib =
                b.CreateMul(foff32, p_fgk_stride, "fgk.contrib");
            cur_gid = b.CreateAdd(cur_gid, fcontrib, "gid.with.fgk");
          }
        }

        // 4. Bounds check dense_groups & accumulate surviving row.
        llvm::Value* gid_ok =
            b.CreateICmpULT(cur_gid, p_dense_groups, "gid.ok");
        llvm::BasicBlock* accum_bb =
            llvm::BasicBlock::Create(*ctx, "accum", fn);
        branch_miss(gid_ok, accum_bb);

        llvm::Value* gid64 = b.CreateZExt(cur_gid, i64, "gid64");
        if (key.has_seen != 0U) {
          llvm::Value* sp = b.CreateInBoundsGEP(i8, p_seen, gid64);
          b.CreateStore(b.getInt8(1), sp);
        }

        for (uint8_t a = 0; a < key.num_aggs; ++a) {
          const uint8_t kind = key.agg_kind[a];
          const std::string atag = "agg" + std::to_string(a);
          if (kind == 0) {
            // COUNT(*)
            if (key.agg_has_cnt[a] != 0U) {
              llvm::Value* cp = b.CreateInBoundsGEP(i64, p_cnt[a], gid64);
              b.CreateStore(b.CreateAdd(b.CreateLoad(i64, cp), b.getInt64(1)),
                            cp);
            }
            continue;
          }
          llvm::BasicBlock* after_agg =
              llvm::BasicBlock::Create(*ctx, atag + ".done", fn);
          if (kind == 1) {
            // COUNT(col): only check NULL flag.
            if (key.agg_cols[a].has_null != 0U) {
              llvm::Value* np =
                  b.CreateInBoundsGEP(i8, p_aggs[a].nulls, idx_phi);
              llvm::Value* is_null =
                  b.CreateICmpNE(b.CreateLoad(i8, np), b.getInt8(0));
              llvm::BasicBlock* nn_bb =
                  llvm::BasicBlock::Create(*ctx, atag + ".nn", fn);
              b.CreateCondBr(is_null, after_agg, nn_bb);
              b.SetInsertPoint(nn_bb);
            }
            if (key.agg_has_cnt[a] != 0U) {
              llvm::Value* cp = b.CreateInBoundsGEP(i64, p_cnt[a], gid64);
              b.CreateStore(b.CreateAdd(b.CreateLoad(i64, cp), b.getInt64(1)),
                            cp);
            }
            b.CreateBr(after_agg);
            b.SetInsertPoint(after_agg);
            continue;
          }

          llvm::Value* val = (a == 0 && (key.local_range_same_as_agg0 != 0U))
                                 ? loc_val
                                 : emit_load_col(key.agg_cols[a], p_aggs[a],
                                                 after_agg, atag.c_str());
          if (kind == 2) {
            // SUM/AVG(INT64)
            if (key.agg_use_cnt_sum_i64[a] != 0U) {
              llvm::StructType* cs_ty =
                  llvm::StructType::get(*ctx, {i64, i64}, false);
              llvm::Value* slot_p =
                  b.CreateInBoundsGEP(cs_ty, p_cnt_sum_i64[a], gid64, "cs.ptr");
              llvm::Value* cnt_p =
                  b.CreateStructGEP(cs_ty, slot_p, 0, "cs.cntp");
              llvm::Value* sum_p =
                  b.CreateStructGEP(cs_ty, slot_p, 1, "cs.sump");
              llvm::Value* old_cnt = b.CreateLoad(i64, cnt_p, "cs.cnt");
              llvm::Value* old_sum = b.CreateLoad(i64, sum_p, "cs.sum");
              b.CreateStore(b.CreateAdd(old_cnt, b.getInt64(1)), cnt_p);
              b.CreateStore(b.CreateAdd(old_sum, val), sum_p);
              b.CreateBr(after_agg);
            } else {
              if (key.agg_has_cnt[a] != 0U) {
                llvm::Value* cp = b.CreateInBoundsGEP(i64, p_cnt[a], gid64);
                b.CreateStore(b.CreateAdd(b.CreateLoad(i64, cp), b.getInt64(1)),
                              cp);
              }
              llvm::Value* v128 = b.CreateSExt(val, i128);
              if (key.agg_has_sum[a] != 0U) {
                llvm::Value* sp = b.CreateInBoundsGEP(i128, p_sum_i[a], gid64);
                b.CreateStore(b.CreateAdd(b.CreateLoad(i128, sp), v128), sp);
              }
              if (key.agg_has_pos_neg[a] != 0U) {
                llvm::Value* is_neg = b.CreateICmpSLT(val, b.getInt64(0));
                llvm::BasicBlock* pos_bb =
                    llvm::BasicBlock::Create(*ctx, atag + ".pos", fn);
                llvm::BasicBlock* neg_bb =
                    llvm::BasicBlock::Create(*ctx, atag + ".neg", fn);
                b.CreateCondBr(is_neg, neg_bb, pos_bb);
                b.SetInsertPoint(pos_bb);
                llvm::Value* pp = b.CreateInBoundsGEP(i128, p_pos_i[a], gid64);
                b.CreateStore(b.CreateAdd(b.CreateLoad(i128, pp), v128), pp);
                b.CreateBr(after_agg);
                b.SetInsertPoint(neg_bb);
                llvm::Value* np2 = b.CreateInBoundsGEP(i128, p_neg_i[a], gid64);
                b.CreateStore(b.CreateAdd(b.CreateLoad(i128, np2), v128), np2);
                b.CreateBr(after_agg);
              } else {
                b.CreateBr(after_agg);
              }
            }
            b.SetInsertPoint(after_agg);
          } else if (kind == 3) {
            // SUM/AVG(DOUBLE): IEEE-754 exponent check for finite values.
            constexpr uint64_t kExpMask = 0x7FF0000000000000ULL;
            llvm::Value* exp_bits = b.CreateAnd(val, b.getInt64(kExpMask));
            llvm::Value* is_non_finite =
                b.CreateICmpEQ(exp_bits, b.getInt64(kExpMask));
            llvm::BasicBlock* nf_bb =
                llvm::BasicBlock::Create(*ctx, atag + ".nf", fn);
            llvm::BasicBlock* fin_bb =
                llvm::BasicBlock::Create(*ctx, atag + ".fin", fn);
            b.CreateCondBr(is_non_finite, nf_bb, fin_bb);
            b.SetInsertPoint(nf_bb);
            b.CreateStore(b.getInt8(1), non_finite_out);
            b.CreateRetVoid();
            b.SetInsertPoint(fin_bb);
            if (key.agg_has_cnt[a] != 0U) {
              llvm::Value* cp = b.CreateInBoundsGEP(i64, p_cnt[a], gid64);
              b.CreateStore(b.CreateAdd(b.CreateLoad(i64, cp), b.getInt64(1)),
                            cp);
            }
            if (key.agg_has_sum[a] != 0U) {
              llvm::Value* dv = b.CreateBitCast(val, f64);
              llvm::Value* dp = b.CreateInBoundsGEP(f64, p_sum_d[a], gid64);
              b.CreateStore(b.CreateFAdd(b.CreateLoad(f64, dp), dv), dp);
            }
            b.CreateBr(after_agg);
            b.SetInsertPoint(after_agg);
          }
        }

        llvm::Value* matched_inc =
            b.CreateAdd(matched_phi, b.getInt64(1), "matched.inc");
        latch_edges.emplace_back(matched_inc, b.GetInsertBlock());
        b.CreateBr(loop_latch);

        b.SetInsertPoint(loop_latch);
        llvm::PHINode* matched_next = b.CreatePHI(
            i64, static_cast<unsigned>(latch_edges.size()), "m.next");
        for (const auto& [val, bb] : latch_edges) {
          matched_next->addIncoming(val, bb);
        }
        llvm::Value* idx_next = b.CreateAdd(idx_phi, b.getInt64(1), "i.next");
        idx_phi->addIncoming(idx_next, loop_latch);
        matched_phi->addIncoming(matched_next, loop_latch);
        llvm::Value* cont = b.CreateICmpULT(idx_next, n64, "cont");
        b.CreateCondBr(cont, loop_hdr, exit_bb);

        b.SetInsertPoint(exit_bb);
        llvm::PHINode* final_matched = b.CreatePHI(i64, 2, "matched.final");
        final_matched->addIncoming(b.getInt64(0), entry);
        final_matched->addIncoming(matched_next, loop_latch);
        b.CreateStore(final_matched, matched_out);
        b.CreateRetVoid();

        return CompileKernelOwner(std::move(mod), std::move(ctx),
                                  "star_join_agg", "pax_star_join_agg");
      },
      KernelOwnerBytes);
  return KernelLease<StarJoinKernelFn>(std::move(owner));
#endif
}

struct StarJitColSlot {
  const PaxCompressedJit::CompressedColRef* ref{nullptr};
  bool is_pax_native{false};
  bool nulls_only{false};
  StarJitColEnc enc{StarJitColEnc::kNone};
  std::vector<uint8_t> null_buf;
  const uint8_t* nulls{nullptr};
  // For kPaxNative tiled decoding:
  ColSubCursor cursor;
  uint32_t dec_base{0};
  uint32_t dec_rows{0};
  std::array<int64_t, PaxChunk::kRowGroupSize> dec_buf{};

  bool Init(const PaxCompressedJit::CompressedColRef* c, uint32_t total_rows,
            bool only_nulls = false) {
    ref = c;
    nulls_only = only_nulls;
    if (!ExpandColNullsIfNeeded(*c, total_rows, &null_buf, &nulls)) {
      return false;
    }
    if (only_nulls) {
      enc = StarJitColEnc::kNone;
      return true;
    }
    if (c->kind == PaxCompressedJit::CompressedColRef::Kind::kFlatI64) {
      if (c->raw_bytes.size() != static_cast<size_t>(total_rows) * 8U) {
        return false;
      }
      enc = StarJitColEnc::kFlatI64;
      return true;
    }
    if (c->kind == PaxCompressedJit::CompressedColRef::Kind::kFor) {
      if (c->for_width == 0) {
        enc = StarJitColEnc::kConstI64;
        return true;
      }
      if (c->for_width != 1 && c->for_width != 2 && c->for_width != 4 &&
          c->for_width != 8) {
        return false;
      }
      if (c->raw_bytes.size() !=
          static_cast<size_t>(total_rows) * c->for_width) {
        return false;
      }
      if (c->for_width == 1) {
        enc = StarJitColEnc::kForU8;
      } else if (c->for_width == 2) {
        enc = StarJitColEnc::kForU16;
      } else if (c->for_width == 4) {
        enc = StarJitColEnc::kForU32;
      } else {
        enc = (c->for_base == 0) ? StarJitColEnc::kFlatI64
                                 : StarJitColEnc::kForU64;
      }
      return true;
    }
    if (c->kind == PaxCompressedJit::CompressedColRef::Kind::kNarrowDict) {
      if (c->dict_entries == nullptr) {
        return false;
      }
      if (c->is_const_code && c->raw_bytes.empty()) {
        enc = StarJitColEnc::kConstI64;
        return true;
      }
      if (c->raw_bytes.size() != total_rows) {
        return false;
      }
      if (c->dict_size == 0) {
        enc = StarJitColEnc::kConstI64;
        return true;
      }
      enc = StarJitColEnc::kNarrowDictI64;
      return true;
    }
    if (c->kind == PaxCompressedJit::CompressedColRef::Kind::kPaxNative) {
      if (!cursor.Init(c, total_rows, &null_buf)) {
        return false;
      }
      is_pax_native = true;
      enc = StarJitColEnc::kFlatI64;
      return true;
    }
    return false;
  }

  [[nodiscard]] StarJitColKey Key() const {
    return StarJitColKey{
        .enc = static_cast<uint8_t>(enc),
        .has_null = static_cast<uint8_t>(nulls != nullptr ? 1U : 0U)};
  }

  bool PrepareTile(uint32_t row_base, uint32_t* tile_n_inout,
                   StarJoinColRuntime* rt) {
    rt->nulls = (nulls != nullptr) ? (nulls + row_base) : nullptr;
    if (nulls_only) {
      return true;
    }
    if (is_pax_native) {
      if (row_base < dec_base || row_base >= dec_base + dec_rows) {
        uint32_t lrow = 0;
        const RegionSlice* reg = cursor.FindSub(row_base, &lrow);
        if (reg == nullptr || reg->rows == 0 ||
            reg->rows > PaxChunk::kRowGroupSize) {
          return false;
        }
        if (!DecodePaxSubRegionNumeric(reg->begin, reg->Size(), reg->scheme,
                                       reg->param, reg->rows, dec_buf.data())) {
          return false;
        }
        dec_base = row_base - lrow;
        dec_rows = reg->rows;
      }
      const uint32_t off = row_base - dec_base;
      const uint32_t avail = dec_rows - off;
      *tile_n_inout = std::min(*tile_n_inout, avail);
      rt->data = reinterpret_cast<const uint8_t*>(dec_buf.data() + off);
      return true;
    }
    switch (enc) {
      case StarJitColEnc::kConstI64:
        if (ref->kind == PaxCompressedJit::CompressedColRef::Kind::kFor) {
          rt->base_or_const = static_cast<uint64_t>(ref->for_base);
        } else if (ref->kind ==
                   PaxCompressedJit::CompressedColRef::Kind::kNarrowDict) {
          rt->base_or_const =
              (ref->is_const_code && ref->const_code < ref->dict_size)
                  ? static_cast<uint64_t>(ref->dict_entries[ref->const_code])
                  : 0ULL;
        }
        return true;
      case StarJitColEnc::kFlatI64:
        rt->data = ref->raw_bytes.data() + (static_cast<size_t>(row_base) * 8U);
        return true;
      case StarJitColEnc::kForU8:
        rt->data = ref->raw_bytes.data() + row_base;
        rt->base_or_const = static_cast<uint64_t>(ref->for_base);
        return true;
      case StarJitColEnc::kForU16:
        rt->data = ref->raw_bytes.data() + (static_cast<size_t>(row_base) * 2U);
        rt->base_or_const = static_cast<uint64_t>(ref->for_base);
        return true;
      case StarJitColEnc::kForU32:
        rt->data = ref->raw_bytes.data() + (static_cast<size_t>(row_base) * 4U);
        rt->base_or_const = static_cast<uint64_t>(ref->for_base);
        return true;
      case StarJitColEnc::kForU64:
        rt->data = ref->raw_bytes.data() + (static_cast<size_t>(row_base) * 8U);
        rt->base_or_const = static_cast<uint64_t>(ref->for_base);
        return true;
      case StarJitColEnc::kNarrowDictI64:
        rt->data = ref->raw_bytes.data() + row_base;
        rt->dict = ref->dict_entries;
        rt->dict_size = ref->dict_size;
        return true;
      default:
        return false;
    }
  }
};

bool RunStarJoinAggJit(uint32_t row_count,
                       const PaxCompressedJit::Star2DimAggSpec& spec,
                       PaxCompressedJit::Star2DimAggState* state) {
  if (spec.has_local_range && spec.local_lo > spec.local_hi) {
    return true;
  }
  if (spec.has_fact_gkey && spec.fact_gkey_span == 0) {
    return true;
  }

  const uint32_t num_dims = spec.has_dim1 ? (2U + spec.num_extra_dims) : 1U;
  if (num_dims > StarJoinKernelKey::kMaxDims) {
    return false;
  }

  StarJoinKernelKey key{};
  key.num_dims = static_cast<uint8_t>(num_dims);
  key.has_local_range = spec.has_local_range ? 1U : 0U;
  key.local_range_same_as_agg0 =
      (spec.has_local_range && spec.local_range_same_as_agg0 &&
       spec.num_aggs > 0 && spec.agg_kind[0] == 2)
          ? 1U
          : 0U;
  key.has_fact_gkey = spec.has_fact_gkey ? 1U : 0U;
  key.fact_gkey_same_as_local_range =
      (spec.has_fact_gkey && spec.has_local_range &&
       spec.fact_gkey_same_as_local_range)
          ? 1U
          : 0U;
  key.num_aggs = static_cast<uint8_t>(spec.num_aggs);
  key.has_seen = (state->seen != nullptr) ? 1U : 0U;

  std::array<StarJitColSlot, StarJoinKernelKey::kMaxDims> dim_slots{};
  StarJitColSlot loc_slot{};
  StarJitColSlot fgk_slot{};
  std::array<StarJitColSlot, StarJoinKernelKey::kMaxAggs> agg_slots{};

  constexpr uint32_t kAbsent = PaxCompressedJit::Star2DimAggSpec::kAbsentSlot;
  std::array<std::array<uint32_t, 256>, StarJoinKernelKey::kMaxDims>
      dim_slot_luts{};
  std::array<std::array<uint8_t, 256>, StarJoinKernelKey::kMaxDims>
      dim_pass_luts{};
  std::array<uint32_t, 256> loc_fgk_lut{};
  std::array<uint8_t, 256> loc_pass_lut{};
  std::array<uint32_t, 256> fgk_lut{};

  StarJoinRuntimeArgs args{};
  args.dense_groups = spec.dense_groups;
  args.seen = state->seen;

  bool block_empty = false;
  auto init_dim = [&](uint32_t d, const PaxCompressedJit::CompressedColRef* fk,
                      int64_t min_pk, uint64_t span, const uint32_t* lut,
                      const uint64_t* bits) -> bool {
    if (!dim_slots[d].Init(fk, row_count)) {
      return false;
    }
    key.dim_cols[d] = dim_slots[d].Key();
    const bool is_bitset = (lut == nullptr && bits != nullptr);
    key.dim_is_bitset[d] = is_bitset ? 1U : 0U;
    args.dim_min[d] = static_cast<uint64_t>(min_pk);
    args.dim_span[d] = span;
    if (dim_slots[d].enc == StarJitColEnc::kNarrowDictI64) {
      key.dim_dict_lut[d] = 1U;
      const size_t dn = std::min<size_t>(fk->dict_size, 256U);
      bool any_hit = false;
      if (is_bitset) {
        dim_pass_luts[d].fill(0);
        for (size_t c = 0; c < dn; ++c) {
          const uint64_t off = static_cast<uint64_t>(fk->dict_entries[c]) -
                               static_cast<uint64_t>(min_pk);
          if (off < span && ((bits[off >> 6U] >> (off & 63U)) & 1ULL) != 0ULL) {
            dim_pass_luts[d][c] = 1U;
            any_hit = true;
          }
        }
        args.dim_table[d] = dim_pass_luts[d].data();
      } else {
        dim_slot_luts[d].fill(kAbsent);
        for (size_t c = 0; c < dn; ++c) {
          const uint64_t off = static_cast<uint64_t>(fk->dict_entries[c]) -
                               static_cast<uint64_t>(min_pk);
          if (off < span) {
            const uint32_t slot = lut[off];
            dim_slot_luts[d][c] = slot;
            if (slot != kAbsent) {
              any_hit = true;
            }
          }
        }
        args.dim_table[d] = dim_slot_luts[d].data();
      }
      if (!any_hit) {
        block_empty = true;
      }
    } else {
      args.dim_table[d] = (lut != nullptr) ? static_cast<const void*>(lut)
                                           : static_cast<const void*>(bits);
    }
    return true;
  };

  if (!init_dim(0, &spec.fk0, spec.min0, spec.span0, spec.lut0, spec.bits0)) {
    return false;
  }
  if (spec.has_dim1) {
    if (!init_dim(1, &spec.fk1, spec.min1, spec.span1, spec.lut1, spec.bits1)) {
      return false;
    }
    for (uint32_t e = 0; e < spec.num_extra_dims; ++e) {
      const auto& ed = spec.extra_dims[e];
      if (!init_dim(2U + e, &ed.fk, ed.min_pk, ed.span, ed.lut, ed.bits)) {
        return false;
      }
    }
  }

  if (spec.has_local_range) {
    if (!loc_slot.Init(&spec.local_range_col, row_count)) {
      return false;
    }
    key.local_range_col = loc_slot.Key();
    const uint64_t local_rspan = static_cast<uint64_t>(spec.local_hi) -
                                 static_cast<uint64_t>(spec.local_lo);
    args.local_lo = static_cast<uint64_t>(spec.local_lo);
    args.local_rspan = local_rspan;
    if ((key.local_range_same_as_agg0 == 0U) &&
        loc_slot.enc == StarJitColEnc::kNarrowDictI64) {
      key.local_range_dict_lut = 1U;
      const size_t dn = std::min<size_t>(spec.local_range_col.dict_size, 256U);
      bool any_hit = false;
      if (key.fact_gkey_same_as_local_range != 0U) {
        loc_fgk_lut.fill(kAbsent);
        for (size_t c = 0; c < dn; ++c) {
          const auto v =
              static_cast<uint64_t>(spec.local_range_col.dict_entries[c]);
          const uint64_t loff = v - static_cast<uint64_t>(spec.local_lo);
          const uint64_t foff = v - static_cast<uint64_t>(spec.fact_gkey_min);
          if (loff <= local_rspan && foff < spec.fact_gkey_span) {
            loc_fgk_lut[c] =
                static_cast<uint32_t>(foff) * spec.fact_gkey_stride;
            any_hit = true;
          }
        }
        args.local_dict_lut = loc_fgk_lut.data();
      } else {
        loc_pass_lut.fill(0);
        for (size_t c = 0; c < dn; ++c) {
          const auto v =
              static_cast<uint64_t>(spec.local_range_col.dict_entries[c]);
          if (v - static_cast<uint64_t>(spec.local_lo) <= local_rspan) {
            loc_pass_lut[c] = 1U;
            any_hit = true;
          }
        }
        args.local_dict_lut = loc_pass_lut.data();
      }
      if (!any_hit) {
        block_empty = true;
      }
    }
  }

  if (spec.has_fact_gkey) {
    if (key.fact_gkey_same_as_local_range == 0U) {
      if (!fgk_slot.Init(&spec.fact_gkey_col, row_count)) {
        return false;
      }
      key.fact_gkey_col = fgk_slot.Key();
      if (fgk_slot.enc == StarJitColEnc::kNarrowDictI64) {
        key.fact_gkey_dict_lut = 1U;
        fgk_lut.fill(kAbsent);
        const size_t dn = std::min<size_t>(spec.fact_gkey_col.dict_size, 256U);
        bool any_hit = false;
        for (size_t c = 0; c < dn; ++c) {
          const auto v =
              static_cast<uint64_t>(spec.fact_gkey_col.dict_entries[c]);
          const uint64_t foff = v - static_cast<uint64_t>(spec.fact_gkey_min);
          if (foff < spec.fact_gkey_span) {
            fgk_lut[c] = static_cast<uint32_t>(foff) * spec.fact_gkey_stride;
            any_hit = true;
          }
        }
        args.fact_gkey_dict_lut = fgk_lut.data();
        if (!any_hit) {
          block_empty = true;
        }
      }
    }
    args.fact_gkey_min = static_cast<uint64_t>(spec.fact_gkey_min);
    args.fact_gkey_span = spec.fact_gkey_span;
    args.fact_gkey_stride = spec.fact_gkey_stride;
  }

  if (block_empty) {
    return true;
  }

  for (uint32_t a = 0; a < spec.num_aggs; ++a) {
    const uint8_t kind = spec.agg_kind[a];
    if (kind > 3U) {
      return false;
    }
    key.agg_kind[a] = kind;
    if (kind == 2U && state->cnt_sum_i64[a] != nullptr) {
      key.agg_use_cnt_sum_i64[a] = 1U;
      args.cnt_sum_i64[a] = state->cnt_sum_i64[a];
    } else {
      key.agg_has_cnt[a] = (state->cnt[a] != nullptr) ? 1U : 0U;
      args.cnt[a] = state->cnt[a];
      if (kind == 2U) {
        key.agg_has_sum[a] = (state->sum_i[a] != nullptr) ? 1U : 0U;
        args.sum_i[a] = state->sum_i[a];
        const bool has_pn =
            (state->pos_i[a] != nullptr && state->neg_i[a] != nullptr);
        key.agg_has_pos_neg[a] = has_pn ? 1U : 0U;
        args.pos_i[a] = state->pos_i[a];
        args.neg_i[a] = state->neg_i[a];
      } else if (kind == 3U) {
        key.agg_has_sum[a] = (state->sum_d[a] != nullptr) ? 1U : 0U;
        args.sum_d[a] = state->sum_d[a];
      }
    }
    if (kind != 0U && (a != 0U || key.local_range_same_as_agg0 == 0U)) {
      if (!agg_slots[a].Init(&spec.agg_cols[a], row_count,
                             /*only_nulls=*/kind == 1U)) {
        return false;
      }
      key.agg_cols[a] = agg_slots[a].Key();
    }
  }

  auto fn = GetStarJoinAggKernel(key);
  if (fn == nullptr) {
    return false;
  }

  bool any_pax_native = false;
  for (uint32_t d = 0; d < num_dims; ++d) {
    any_pax_native |= dim_slots[d].is_pax_native;
  }
  if (spec.has_local_range) {
    any_pax_native |= loc_slot.is_pax_native;
  }
  if (spec.has_fact_gkey && (key.fact_gkey_same_as_local_range == 0U)) {
    any_pax_native |= fgk_slot.is_pax_native;
  }
  for (uint32_t a = 0; a < spec.num_aggs; ++a) {
    if (spec.agg_kind[a] != 0U &&
        (a != 0U || key.local_range_same_as_agg0 == 0U)) {
      any_pax_native |= agg_slots[a].is_pax_native;
    }
  }

  uint32_t base = 0;
  while (base < row_count) {
    uint32_t tile_n =
        any_pax_native
            ? std::min<uint32_t>(PaxChunk::kRowGroupSize, row_count - base)
            : (row_count - base);
    for (uint32_t d = 0; d < num_dims; ++d) {
      if (!dim_slots[d].PrepareTile(base, &tile_n, &args.dims[d])) {
        return false;
      }
    }
    if (spec.has_local_range) {
      if (!loc_slot.PrepareTile(base, &tile_n, &args.local_range)) {
        return false;
      }
    }
    if (spec.has_fact_gkey && (key.fact_gkey_same_as_local_range == 0U)) {
      if (!fgk_slot.PrepareTile(base, &tile_n, &args.fact_gkey)) {
        return false;
      }
    }
    for (uint32_t a = 0; a < spec.num_aggs; ++a) {
      if (spec.agg_kind[a] != 0U &&
          (a != 0U || key.local_range_same_as_agg0 == 0U)) {
        if (!agg_slots[a].PrepareTile(base, &tile_n, &args.aggs[a])) {
          return false;
        }
      }
    }
    uint64_t tile_matched = 0;
    uint8_t non_finite = 0;
    fn(tile_n, &args, &tile_matched, &non_finite);
    if (non_finite != 0U) {
      return false;
    }
    state->matched_rows += tile_matched;
    base += tile_n;
  }
  return true;
}

}  // namespace

bool PaxCompressedJit::FusedStar2DimAggBlock(uint32_t row_count,
                                             const Star2DimAggSpec& spec,
                                             Star2DimAggState* state) {
  if (state == nullptr || spec.num_aggs == 0 ||
      spec.num_aggs > Star2DimAggSpec::kMaxAggs ||
      spec.num_extra_dims > Star2DimAggSpec::kMaxExtraDims ||
      spec.dense_groups == 0 ||
      (spec.lut0 == nullptr && spec.bits0 == nullptr) ||
      (spec.has_dim1 && spec.lut1 == nullptr && spec.bits1 == nullptr) ||
      (!spec.has_dim1 && spec.num_extra_dims != 0)) {
    return false;
  }
  for (uint32_t e = 0; e < spec.num_extra_dims; ++e) {
    if (spec.extra_dims[e].lut == nullptr &&
        spec.extra_dims[e].bits == nullptr) {
      return false;
    }
  }
  if (row_count == 0) {
    return true;
  }
  auto has_flat_col = [&spec]() -> bool {
    if (spec.fk0.kind == CompressedColRef::Kind::kFlatI64) {
      return true;
    }
    if (spec.has_dim1 && spec.fk1.kind == CompressedColRef::Kind::kFlatI64) {
      return true;
    }
    for (uint32_t e = 0; e < spec.num_extra_dims; ++e) {
      if (spec.extra_dims[e].fk.kind == CompressedColRef::Kind::kFlatI64) {
        return true;
      }
    }
    if (spec.has_local_range &&
        spec.local_range_col.kind == CompressedColRef::Kind::kFlatI64) {
      return true;
    }
    if (spec.has_fact_gkey && !spec.fact_gkey_same_as_local_range &&
        spec.fact_gkey_col.kind == CompressedColRef::Kind::kFlatI64) {
      return true;
    }
    for (uint32_t a = 0; a < spec.num_aggs; ++a) {
      if (spec.agg_kind[a] != 0 &&
          spec.agg_cols[a].kind == CompressedColRef::Kind::kFlatI64) {
        return true;
      }
    }
    return false;
  };
  if (!spec.has_dim1 || spec.has_fact_gkey || has_flat_col()) {
    return RunStarJoinAggJit(row_count, spec, state);
  }
  constexpr uint32_t kAbsent = Star2DimAggSpec::kAbsentSlot;
  const auto min0_u = static_cast<uint64_t>(spec.min0);
  const auto min1_u = static_cast<uint64_t>(spec.min1);

  // Ultra-fast zero-buffer 1-pass path for DS_INV-shaped queries:
  // 1 INT64 SUM/AVG where local range filter is on the same kFor agg0 column
  // and both FKs are kFor/kNarrowDict (zero intermediate arrays!).
  auto valid_fast_fk = [row_count](const CompressedColRef& c) -> bool {
    if (c.kind == CompressedColRef::Kind::kFor) {
      if (c.for_width != 0 && c.for_width != 1 && c.for_width != 2 &&
          c.for_width != 4 && c.for_width != 8) {
        return false;
      }
      if (c.for_width != 0 &&
          c.raw_bytes.size() != static_cast<size_t>(row_count) * c.for_width) {
        return false;
      }
      return true;
    }
    if (c.kind == CompressedColRef::Kind::kNarrowDict) {
      if (c.dict_entries == nullptr) {
        return false;
      }
      if (!c.is_const_code && c.raw_bytes.size() != row_count) {
        return false;
      }
      return true;
    }
    return false;
  };
  if (spec.num_extra_dims == 0 && spec.lut0 != nullptr &&
      spec.lut1 != nullptr && spec.has_local_range &&
      spec.local_range_same_as_agg0 && spec.num_aggs == 1 &&
      spec.agg_kind[0] == 2 &&
      spec.agg_cols[0].kind == CompressedColRef::Kind::kFor &&
      spec.agg_cols[0].for_width == 2 && !spec.fk0.has_null &&
      !spec.fk1.has_null && !spec.agg_cols[0].has_null &&
      valid_fast_fk(spec.fk0) && valid_fast_fk(spec.fk1)) {
    if (spec.agg_cols[0].raw_bytes.size() ==
        static_cast<size_t>(row_count) * 2U) {
      if (spec.local_lo > spec.local_hi) {
        return true;
      }
      const auto* ap =
          reinterpret_cast<const uint16_t*>(spec.agg_cols[0].raw_bytes.data());
      const auto a_base = static_cast<uint64_t>(spec.agg_cols[0].for_base);
      const auto lo_u = static_cast<uint64_t>(spec.local_lo);
      const uint64_t rspan = static_cast<uint64_t>(spec.local_hi) - lo_u;
      const uint64_t abmlo = a_base - lo_u;
      // Pre-map narrow-dict codes to LUT values for O(1) lookup.
      std::array<uint32_t, 256> nd0{};
      std::array<uint32_t, 256> nd1{};
      if (spec.fk0.kind == CompressedColRef::Kind::kNarrowDict) {
        if (spec.fk0.dict_entries == nullptr) {
          return false;
        }
        nd0.fill(kAbsent);
        const size_t nent = std::min<size_t>(spec.fk0.dict_size, 255);
        for (size_t c = 0; c < nent; ++c) {
          nd0[c] = LookupLutVal(spec.fk0.dict_entries[c], min0_u, spec.span0,
                                spec.lut0);
        }
      }
      if (spec.fk1.kind == CompressedColRef::Kind::kNarrowDict) {
        if (spec.fk1.dict_entries == nullptr) {
          return false;
        }
        nd1.fill(kAbsent);
        const size_t nent = std::min<size_t>(spec.fk1.dict_size, 255);
        for (size_t c = 0; c < nent; ++c) {
          nd1[c] = LookupLutVal(spec.fk1.dict_entries[c], min1_u, spec.span1,
                                spec.lut1);
        }
      }
      const uint8_t* p0 = spec.fk0.raw_bytes.data();
      const uint8_t* p1 = spec.fk1.raw_bytes.data();
      const auto b0 = static_cast<uint64_t>(spec.fk0.for_base);
      const auto b1 = static_cast<uint64_t>(spec.fk1.for_base);
      const bool fk0_nd =
          (spec.fk0.kind == CompressedColRef::Kind::kNarrowDict);
      const bool fk1_nd =
          (spec.fk1.kind == CompressedColRef::Kind::kNarrowDict);
      uint8_t* __restrict seen = state->seen;
      Star2DimAggState::CntSumI64* __restrict cs0 = state->cnt_sum_i64[0];
      uint64_t* __restrict cnt0 = state->cnt[0];
      __int128_t* __restrict sum0 = state->sum_i[0];
      __int128_t* __restrict pos0 = state->pos_i[0];
      __int128_t* __restrict neg0 = state->neg_i[0];
      uint64_t matched = 0;
      for (uint32_t r = 0; r < row_count; ++r) {
        const uint64_t raw = ap[r];
        if (raw + abmlo > rspan) {
          continue;
        }
        const uint32_t g0 =
            fk0_nd ? (spec.fk0.is_const_code ? nd0[spec.fk0.const_code]
                                             : nd0[p0[r]])
                   : LookupLutVal(LoadForValue(p0, spec.fk0.for_width, b0, r),
                                  min0_u, spec.span0, spec.lut0);
        if (g0 == kAbsent) {
          continue;
        }
        const uint32_t g1 =
            fk1_nd ? (spec.fk1.is_const_code ? nd1[spec.fk1.const_code]
                                             : nd1[p1[r]])
                   : LookupLutVal(LoadForValue(p1, spec.fk1.for_width, b1, r),
                                  min1_u, spec.span1, spec.lut1);
        if (g1 == kAbsent) {
          continue;
        }
        const uint32_t gid = g0 + g1;
        ++matched;
        if (seen != nullptr) {
          seen[gid] = 1;
        }
        const auto v = static_cast<int64_t>(a_base + raw);
        if (cs0 != nullptr) {
          ++cs0[gid].cnt;
          cs0[gid].sum += v;
        } else {
          sum0[gid] += v;
          if (v > 0) {
            pos0[gid] += v;
          } else if (v < 0) {
            neg0[gid] += v;
          }
          ++cnt0[gid];
        }
      }
      state->matched_rows += matched;
      return true;
    }
  }

  // General compressed-domain PaxChunk::kRowGroupSize-row (1024) sub-region
  // lockstep path:
  // Supports ALL 68 schemes + kFor + kNarrowDict + ALP compressed-mantissa
  // DOUBLE aggregation with zero full-table materialization.
  std::vector<uint8_t> nb_fk0, nb_fk1, nb_loc;
  std::array<std::vector<uint8_t>, Star2DimAggSpec::kMaxExtraDims> nb_ex;
  std::array<std::vector<uint8_t>, Star2DimAggSpec::kMaxAggs> nb_agg;
  ColSubCursor c_fk0, c_fk1, c_loc;
  std::array<ColSubCursor, Star2DimAggSpec::kMaxExtraDims> c_ex;
  std::array<ColSubCursor, Star2DimAggSpec::kMaxAggs> c_agg;
  if (!c_fk0.Init(&spec.fk0, row_count, &nb_fk0) ||
      !c_fk1.Init(&spec.fk1, row_count, &nb_fk1)) {
    return false;
  }
  for (uint32_t e = 0; e < spec.num_extra_dims; ++e) {
    if (!c_ex[e].Init(&spec.extra_dims[e].fk, row_count, &nb_ex[e])) {
      return false;
    }
  }
  if (spec.has_local_range && !spec.local_range_same_as_agg0) {
    if (!c_loc.Init(&spec.local_range_col, row_count, &nb_loc)) {
      return false;
    }
  }
  for (uint32_t ai = 0; ai < spec.num_aggs; ++ai) {
    if (spec.agg_kind[ai] != 0 &&
        !c_agg[ai].Init(&spec.agg_cols[ai], row_count, &nb_agg[ai])) {
      return false;
    }
  }

  std::array<uint32_t, PaxChunk::kRowGroupSize> sub_g0{};
  std::array<uint32_t, PaxChunk::kRowGroupSize> sub_g1{};
  std::array<uint32_t, PaxChunk::kRowGroupSize + 1> hit_rows{};
  std::array<uint32_t, PaxChunk::kRowGroupSize> hit_gids{};
  std::array<int64_t, PaxChunk::kRowGroupSize + 1> sub_vals{};
  std::array<int64_t, PaxChunk::kRowGroupSize> tmp_vals{};
  std::vector<int64_t> alp_m_sum;
  std::vector<uint32_t> alp_touched;
  std::vector<uint8_t> alp_mark;
  if (spec.dense_groups <= 4096) {
    alp_m_sum.assign(spec.dense_groups, 0);
    alp_mark.assign(spec.dense_groups, 0);
    alp_touched.resize(spec.dense_groups);
  }

  // Local-range-first fast path for DS_INV at SF=1 & SF=10 (all encodings:
  // kBitWeave via branchless LLVM ORC JIT, kFor, or any 68-scheme). Filters
  // ~60% of rows BEFORE touching fk0/fk1, then evaluates fk0/fk1 (with
  // zero-payload kArith and division-free magic-multiply kLane!) only on the
  // surviving ~40%.
  if (spec.num_extra_dims == 0 && spec.lut0 != nullptr &&
      spec.lut1 != nullptr && spec.has_local_range &&
      spec.local_range_same_as_agg0 && spec.num_aggs == 1 &&
      spec.agg_kind[0] == 2) {
    const auto lo_u = static_cast<uint64_t>(spec.local_lo);
    const uint64_t rspan = static_cast<uint64_t>(spec.local_hi) - lo_u;
    const ClosedRange closed_rng{.lo = spec.local_lo,
                                 .hi = spec.local_hi,
                                 .empty = (spec.local_lo > spec.local_hi)};
    if (closed_rng.empty) {
      return true;
    }
    const uint8_t* a_nulls = c_agg[0].nulls;
    uint8_t* __restrict seen = state->seen;
    Star2DimAggState::CntSumI64* __restrict cs0 = state->cnt_sum_i64[0];
    uint64_t* __restrict cnt0 = state->cnt[0];
    __int128_t* __restrict sum0 = state->sum_i[0];
    __int128_t* __restrict pos0 = state->pos_i[0];
    __int128_t* __restrict neg0 = state->neg_i[0];

    std::array<int64_t, PaxChunk::kRowGroupSize> fk0_vals{};
    std::array<int64_t, PaxChunk::kRowGroupSize> fk1_vals{};
    for (uint32_t row_base = 0; row_base < row_count;
         row_base += PaxChunk::kRowGroupSize) {
      const uint32_t sub_n =
          std::min<uint32_t>(PaxChunk::kRowGroupSize, row_count - row_base);
      uint32_t nhit = 0;
      bool collected = false;
      if (spec.agg_cols[0].kind == CompressedColRef::Kind::kPaxNative) {
        uint32_t lr = 0;
        const RegionSlice* reg = c_agg[0].FindSub(row_base, &lr);
        if (reg != nullptr && lr == 0 && reg->rows == sub_n) {
#ifdef TINYLAMB_HAS_LLVM
          if (reg->scheme == PaxChunk::Scheme::kBitWeave && reg->Size() >= 9) {
            const auto base = static_cast<int64_t>(ReadBE64(reg->begin));
            const uint32_t w = static_cast<uint8_t>(reg->begin[8]);
            if (w >= 1 && w <= 56) {
              const uint64_t max_off = (uint64_t{1} << w) - 1ULL;
              uint64_t u_lo = 0, u_hi = 0;
              const int proj =
                  ProjectRangeToOffset(closed_rng, base, max_off, &u_lo, &u_hi);
              if (proj == 0) {
                continue;  // Sub-region completely outside range!
              }
              if (proj == 1) {
                u_lo = 0;
                u_hi = max_off;
              }
              if (proj > 0) {
                if (auto fn = GetBitWeaveRangeCollectKernel(
                        w, a_nulls != nullptr, nullptr)) {
                  const uint32_t safe_n =
                      SafeBitUnpackCount(reg->Size() - 9, sub_n, w);
                  nhit = fn(reinterpret_cast<const uint8_t*>(reg->begin + 9),
                            sub_n, safe_n, base, u_lo, u_hi - u_lo,
                            a_nulls != nullptr ? (a_nulls + row_base) : nullptr,
                            hit_rows.data(), sub_vals.data());
                  collected = true;
                }
              }
            }
          }
#endif
          if (!collected) {
            if (!DecodePaxSubRegionNumeric(reg->begin, reg->Size(), reg->scheme,
                                           reg->param, sub_n,
                                           tmp_vals.data())) {
              return false;
            }
            if (a_nulls == nullptr) {
              for (uint32_t i = 0; i < sub_n; ++i) {
                const int64_t v = tmp_vals[i];
                const bool ok = (static_cast<uint64_t>(v) - lo_u <= rspan);
                hit_rows[nhit] = i;
                sub_vals[nhit] = v;
                nhit += static_cast<uint32_t>(ok);
              }
            } else {
              const uint8_t* np = a_nulls + row_base;
              for (uint32_t i = 0; i < sub_n; ++i) {
                const int64_t v = tmp_vals[i];
                const bool ok =
                    (np[i] == 0U) && (static_cast<uint64_t>(v) - lo_u <= rspan);
                hit_rows[nhit] = i;
                sub_vals[nhit] = v;
                nhit += static_cast<uint32_t>(ok);
              }
            }
            collected = true;
          }
        }
      } else if (spec.agg_cols[0].kind == CompressedColRef::Kind::kFor &&
                 spec.agg_cols[0].for_width == 2 &&
                 spec.agg_cols[0].raw_bytes.size() ==
                     static_cast<size_t>(row_count) * 2U) {
        const auto* ap = reinterpret_cast<const uint16_t*>(
            spec.agg_cols[0].raw_bytes.data());
        const auto a_base = static_cast<uint64_t>(spec.agg_cols[0].for_base);
        const uint64_t abmlo = a_base - lo_u;
        if (a_nulls == nullptr) {
          for (uint32_t i = 0; i < sub_n; ++i) {
            const uint64_t raw = ap[row_base + i];
            const bool ok = (raw + abmlo <= rspan);
            hit_rows[nhit] = i;
            sub_vals[nhit] = static_cast<int64_t>(a_base + raw);
            nhit += static_cast<uint32_t>(ok);
          }
        } else {
          const uint8_t* np = a_nulls + row_base;
          for (uint32_t i = 0; i < sub_n; ++i) {
            const uint64_t raw = ap[row_base + i];
            const bool ok = (np[i] == 0U) && (raw + abmlo <= rspan);
            hit_rows[nhit] = i;
            sub_vals[nhit] = static_cast<int64_t>(a_base + raw);
            nhit += static_cast<uint32_t>(ok);
          }
        }
        collected = true;
      }
      if (!collected) {
        for (uint32_t i = 0; i < sub_n; ++i) {
          hit_rows[i] = i;
        }
        if (!c_agg[0].GatherSubValues(row_base, sub_n, hit_rows.data(), sub_n,
                                      tmp_vals.data(), &fk0_vals)) {
          return false;
        }
        for (uint32_t i = 0; i < sub_n; ++i) {
          const int64_t v = tmp_vals[i];
          const bool ok = (a_nulls == nullptr || a_nulls[row_base + i] == 0U) &&
                          (static_cast<uint64_t>(v) - lo_u <= rspan);
          hit_rows[nhit] = i;
          sub_vals[nhit] = v;
          nhit += static_cast<uint32_t>(ok);
        }
      }
      if (nhit == 0) {
        continue;
      }

      // Gather fk0 & fk1 ONLY for the ~40% surviving rows (with zero-payload
      // kArith, division-free magic-multiply kLane, and 2-pointer kRleBp!).
      auto gather_fk_fast = [&](ColSubCursor& fc, int64_t* dst) -> bool {
        if (fc.col->kind == CompressedColRef::Kind::kPaxNative) {
          uint32_t lr = 0;
          const RegionSlice* reg = fc.FindSub(row_base, &lr);
          if (reg != nullptr && lr == 0 && reg->rows == sub_n) {
            if (reg->scheme == PaxChunk::Scheme::kConst && reg->Size() >= 8) {
              const auto v = static_cast<int64_t>(ReadBE64(reg->begin));
              std::fill_n(dst, nhit, v);
              return true;
            }
            if (reg->scheme == PaxChunk::Scheme::kRleBp) {
              pax_detail::RleBpRegion rle;
              if (pax_detail::ParseRleBpRegion(reg->begin, sub_n, reg->param,
                                               reg->end, &rle)) {
                uint32_t cur_row = 0;
                uint32_t j = 0;
                for (uint32_t run = 0; run < rle.runs && j < nhit; ++run) {
                  const uint32_t len = pax_detail::RleBpLengthAt(rle, run);
                  const uint32_t run_end = cur_row + len;
                  if (hit_rows[j] < run_end) {
                    const int64_t v = pax_detail::RleBpValueAt(rle, run);
                    while (j < nhit && hit_rows[j] < run_end) {
                      dst[j++] = v;
                    }
                  }
                  cur_row = run_end;
                }
                if (j == nhit) {
                  return true;
                }
              }
            }
            if (reg->scheme == PaxChunk::Scheme::kArith && reg->Size() >= 23 &&
                reg->param == 0) {
              const uint64_t a = ReadBE64(reg->begin);
              const uint64_t d = ReadBE64(reg->begin + 8);
              for (uint32_t j = 0; j < nhit; ++j) {
                dst[j] = static_cast<int64_t>(
                    a + (static_cast<uint64_t>(hit_rows[j]) * d));
              }
              return true;
            }
            if (reg->scheme == PaxChunk::Scheme::kLane) {
              pax_detail::LaneRegion lr_reg;
              if (pax_detail::ParseLaneRegion(reg->begin, sub_n, reg->param,
                                              reg->end, &lr_reg) &&
                  lr_reg.nexc == 0 && lr_reg.nd > 0 && lr_reg.nd <= 64) {
                std::array<uint64_t, 64> lb{};
                std::array<uint64_t, 64> ls{};
                for (uint32_t k = 0; k < lr_reg.nd; ++k) {
                  lb[k] =
                      ReadBE64(lr_reg.base + (static_cast<size_t>(k) * 16U));
                  ls[k] = ReadBE64(lr_reg.base +
                                   (static_cast<size_t>(k) * 16U) + 8U);
                }
                const uint32_t nd = lr_reg.nd;
                // Division-free exact quotient/remainder for
                // r < PaxChunk::kRowGroupSize (1024), nd <= 64.
                const uint64_t recip =
                    ((uint64_t{1} << 32) + static_cast<uint64_t>(nd) - 1ULL) /
                    static_cast<uint64_t>(nd);
                for (uint32_t j = 0; j < nhit; ++j) {
                  const uint32_t r = hit_rows[j];
                  const auto q = static_cast<uint32_t>(
                      (static_cast<uint64_t>(r) * recip) >> 32);
                  const uint32_t ln = r - (q * nd);
                  dst[j] = static_cast<int64_t>(
                      lb[ln] + (static_cast<uint64_t>(q) * ls[ln]));
                }
                return true;
              }
            }
          }
        }
        return fc.GatherSubValues(row_base, sub_n, hit_rows.data(), nhit, dst,
                                  &tmp_vals);
      };
      if (!gather_fk_fast(c_fk0, fk0_vals.data()) ||
          !gather_fk_fast(c_fk1, fk1_vals.data())) {
        return false;
      }
      uint64_t sub_matched = 0;
      for (uint32_t j = 0; j < nhit; ++j) {
        const uint32_t r = row_base + hit_rows[j];
        if ((c_fk0.nulls != nullptr && c_fk0.nulls[r] != 0U) ||
            (c_fk1.nulls != nullptr && c_fk1.nulls[r] != 0U)) {
          continue;
        }
        const uint32_t g0 =
            LookupLutVal(fk0_vals[j], min0_u, spec.span0, spec.lut0);
        if (g0 == kAbsent) {
          continue;
        }
        const uint32_t g1 =
            LookupLutVal(fk1_vals[j], min1_u, spec.span1, spec.lut1);
        if (g1 == kAbsent) {
          continue;
        }
        const uint32_t gid = g0 + g1;
        ++sub_matched;
        if (seen != nullptr) {
          seen[gid] = 1;
        }
        const int64_t v = sub_vals[j];
        if (cs0 != nullptr) {
          ++cs0[gid].cnt;
          cs0[gid].sum += v;
        } else {
          sum0[gid] += v;
          if (v > 0) {
            pos0[gid] += v;
          } else if (v < 0) {
            neg0[gid] += v;
          }
          ++cnt0[gid];
        }
      }
      state->matched_rows += sub_matched;
    }
    return true;
  }

  for (uint32_t row_base = 0; row_base < row_count;
       row_base += PaxChunk::kRowGroupSize) {
    const uint32_t sub_n =
        std::min<uint32_t>(PaxChunk::kRowGroupSize, row_count - row_base);
    // 1. Evaluate fk0 in compressed domain (kRleBp skips entire runs,
    // kBitWeave runs LLVM ORC JIT LUT or dense-bitset kernel).
    const uint32_t alive0 =
        c_fk0.EvalDimSlice(row_base, sub_n, min0_u, spec.span0, spec.lut0,
                           spec.bits0, sub_g0.data(), &tmp_vals);
    if (alive0 == 0) {
      continue;  // Pruned! Never touch fk1, extra dims, or agg columns.
    }

    // 2. Evaluate fk1 and combine gid = g0 + g1.
    uint32_t nhit = 0;
    int32_t direct_fk1_hits = -1;
    if (spec.lut0 == nullptr && alive0 == sub_n && spec.lut1 == nullptr &&
        spec.bits1 != nullptr) {
      direct_fk1_hits = c_fk1.TryEvalBitsetDirectToRows(
          row_base, sub_n, min1_u, spec.span1, spec.bits1, hit_rows.data());
    }
    if (direct_fk1_hits >= 0) {
      nhit = static_cast<uint32_t>(direct_fk1_hits);
      std::fill_n(hit_gids.data(), nhit, 0U);
    } else if (alive0 * 4 < sub_n) {
      uint32_t n0 = 0;
      for (uint32_t i = 0; i < sub_n; ++i) {
        if (sub_g0[i] != kAbsent) {
          hit_rows[n0++] = i;
        }
      }
      if (!c_fk1.GatherSubValues(row_base, sub_n, hit_rows.data(), n0,
                                 sub_vals.data(), &tmp_vals)) {
        return false;
      }
      for (uint32_t j = 0; j < n0; ++j) {
        const uint32_t i = hit_rows[j];
        if (c_fk1.nulls != nullptr && c_fk1.nulls[row_base + i] != 0U) {
          continue;
        }
        const uint32_t g1 = LookupDimSlot(sub_vals[j], min1_u, spec.span1,
                                          spec.lut1, spec.bits1);
        if (g1 == kAbsent) {
          continue;
        }
        hit_rows[nhit] = i;
        hit_gids[nhit] = sub_g0[i] + g1;
        ++nhit;
      }
    } else {
      const uint32_t alive1 =
          c_fk1.EvalDimSlice(row_base, sub_n, min1_u, spec.span1, spec.lut1,
                             spec.bits1, sub_g1.data(), &tmp_vals);
      if (alive1 == 0) {
        continue;
      }
      for (uint32_t i = 0; i < sub_n; ++i) {
        const uint32_t g0 = sub_g0[i];
        const uint32_t g1 = sub_g1[i];
        if (g0 != kAbsent && g1 != kAbsent) {
          hit_rows[nhit] = i;
          hit_gids[nhit] = g0 + g1;
          ++nhit;
        }
      }
    }
    if (nhit == 0) {
      continue;
    }

    // 2b. Optional extra dimensions (dims 2..4) via compressed-domain sparse
    // gather on only the surviving `hit_rows[0..nhit)`.
    for (uint32_t e = 0; e < spec.num_extra_dims && nhit > 0; ++e) {
      const auto& ed = spec.extra_dims[e];
      const auto em_u = static_cast<uint64_t>(ed.min_pk);
      if (!c_ex[e].GatherSubValues(row_base, sub_n, hit_rows.data(), nhit,
                                   sub_vals.data(), &tmp_vals)) {
        return false;
      }
      uint32_t out_n = 0;
      for (uint32_t j = 0; j < nhit; ++j) {
        const uint32_t i = hit_rows[j];
        if (c_ex[e].nulls != nullptr && c_ex[e].nulls[row_base + i] != 0U) {
          continue;
        }
        const uint32_t ge =
            LookupDimSlot(sub_vals[j], em_u, ed.span, ed.lut, ed.bits);
        if (ge == kAbsent) {
          continue;
        }
        hit_rows[out_n] = i;
        hit_gids[out_n] = hit_gids[j] + ge;
        ++out_n;
      }
      nhit = out_n;
    }
    if (nhit == 0) {
      continue;
    }

    // 3. Optional local closed-range filter.
    bool agg0_already_loaded = false;
    if (spec.has_local_range) {
      ColSubCursor& lc = spec.local_range_same_as_agg0 ? c_agg[0] : c_loc;
      if (!lc.GatherSubValues(row_base, sub_n, hit_rows.data(), nhit,
                              sub_vals.data(), &tmp_vals)) {
        return false;
      }
      uint32_t out_n = 0;
      for (uint32_t j = 0; j < nhit; ++j) {
        const uint32_t i = hit_rows[j];
        if (lc.nulls != nullptr && lc.nulls[row_base + i] != 0U) {
          continue;
        }
        const int64_t v = sub_vals[j];
        if (v < spec.local_lo || v > spec.local_hi) {
          continue;
        }
        hit_rows[out_n] = i;
        hit_gids[out_n] = hit_gids[j];
        sub_vals[out_n] = v;
        ++out_n;
      }
      nhit = out_n;
      if (nhit == 0) {
        continue;
      }
      if (spec.local_range_same_as_agg0) {
        agg0_already_loaded = true;
      }
    }

    state->matched_rows += nhit;
    uint8_t* __restrict seen = state->seen;
    if (seen != nullptr) {
      for (uint32_t j = 0; j < nhit; ++j) {
        seen[hit_gids[j]] = 1;
      }
    }

    // 4. Accumulate aggregates (with ALP compressed-mantissa integer fast
    // path).
    for (uint32_t ai = 0; ai < spec.num_aggs; ++ai) {
      const uint8_t kind = spec.agg_kind[ai];
      uint64_t* __restrict cnt_p = state->cnt[ai];
      if (kind == 0) {  // COUNT(*)
        for (uint32_t j = 0; j < nhit; ++j) {
          ++cnt_p[hit_gids[j]];
        }
        continue;
      }
      ColSubCursor& ac = c_agg[ai];
      // ALP compressed-domain integer mantissa accumulation for DOUBLE SUM/AVG!
      if (kind == 3 && !alp_m_sum.empty() &&
          ac.col->kind == CompressedColRef::Kind::kPaxNative) {
        uint32_t lr = 0;
        const RegionSlice* reg = ac.FindSub(row_base, &lr);
        if (reg != nullptr && lr == 0 && reg->rows == sub_n &&
            reg->scheme == PaxChunk::Scheme::kAlp && reg->Size() >= 4) {
          const int exp = static_cast<uint8_t>(reg->begin[0]);
          const auto backend = static_cast<PaxChunk::Scheme>(
              static_cast<uint8_t>(reg->begin[1]));
          const uint32_t nexc = ReadBE16(reg->begin + 2);
          if (exp <= 18 && nexc == 0 &&
              backend == PaxChunk::Scheme::kBitWeave && reg->Size() >= 13) {
            const char* inner = reg->begin + 4;
            const auto base = static_cast<int64_t>(ReadBE64(inner));
            const uint32_t w = static_cast<uint8_t>(inner[8]);
            const auto* pay = reinterpret_cast<const uint8_t*>(inner + 9);
            const auto pay_bytes = static_cast<size_t>(reg->end - (inner + 9));
            if (w >= 1 && w <= 56 &&
                pay_bytes >= (static_cast<size_t>(sub_n) * w + 7) / 8 &&
                AlpBitWeaveMantissaSumFitsInt64(base, w, nhit)) {
              const uint32_t safe_n = SafeBitUnpackCount(pay_bytes, sub_n, w);
              uint32_t touched_n = 0;
#ifdef TINYLAMB_HAS_LLVM
              if (auto alp_fn = GetBitWeaveAlpMantissaAggKernel(
                      w, ac.nulls != nullptr, nullptr)) {
                alp_fn(pay, safe_n, base, hit_rows.data(), hit_gids.data(),
                       nhit,
                       ac.nulls != nullptr ? (ac.nulls + row_base) : nullptr,
                       alp_m_sum.data(), alp_mark.data(), alp_touched.data(),
                       &touched_n, cnt_p);
              } else
#endif
              {
                const uint64_t mask = (uint64_t{1} << w) - 1ULL;
                for (uint32_t j = 0; j < nhit; ++j) {
                  const uint32_t r = hit_rows[j];
                  if (ac.nulls != nullptr && ac.nulls[row_base + r] != 0U) {
                    continue;
                  }
                  uint64_t u = 0;
                  const uint64_t bit_pos = static_cast<uint64_t>(r) * w;
                  const auto byte_off = static_cast<size_t>(bit_pos >> 3);
                  const auto bit_off = static_cast<uint32_t>(bit_pos & 7);
                  if (r < safe_n) {
                    uint64_t word = 0;
                    std::memcpy(&word, pay + byte_off, 8);
                    word = be64toh(word);
                    u = (word >> (64U - bit_off - w)) & mask;
                  } else {
                    uint64_t acc = 0;
                    const uint32_t total_bits = bit_off + w;
                    const size_t nb = (total_bits + 7) / 8;
                    for (size_t bi = 0; bi < nb; ++bi) {
                      acc = (acc << 8) | pay[byte_off + bi];
                    }
                    u = (acc >> (nb * 8 - total_bits)) & mask;
                  }
                  const int64_t m = base + static_cast<int64_t>(u);
                  const uint32_t gid = hit_gids[j];
                  if (alp_mark[gid] == 0U) {
                    alp_mark[gid] = 1U;
                    alp_touched[touched_n++] = gid;
                  }
                  alp_m_sum[gid] += m;
                  ++cnt_p[gid];
                }
              }
              const double inv_scale = 1.0 / pax_detail::AlpFactorOf(exp);
              double* __restrict sum_dp = state->sum_d[ai];
              for (uint32_t ti = 0; ti < touched_n; ++ti) {
                const uint32_t gid = alp_touched[ti];
                sum_dp[gid] += static_cast<double>(alp_m_sum[gid]) * inv_scale;
                alp_m_sum[gid] = 0;
                alp_mark[gid] = 0U;
                if (!std::isfinite(sum_dp[gid])) {
                  return false;
                }
              }
              continue;
            }
          }
        }
      }

      if (kind == 1) {  // COUNT(col)
        if (ac.nulls == nullptr) {
          for (uint32_t j = 0; j < nhit; ++j) {
            ++cnt_p[hit_gids[j]];
          }
        } else {
          for (uint32_t j = 0; j < nhit; ++j) {
            if (ac.nulls[row_base + hit_rows[j]] == 0U) {
              ++cnt_p[hit_gids[j]];
            }
          }
        }
        continue;
      }

      if (ai != 0 || !agg0_already_loaded) {
        if (!ac.GatherSubValues(row_base, sub_n, hit_rows.data(), nhit,
                                sub_vals.data(), &tmp_vals)) {
          return false;
        }
      }
      if (kind == 2) {  // SUM/AVG(INT64)
        if (Star2DimAggState::CntSumI64* __restrict cs_p =
                state->cnt_sum_i64[ai];
            cs_p != nullptr) {
          for (uint32_t j = 0; j < nhit; ++j) {
            if (ac.nulls != nullptr && ac.nulls[row_base + hit_rows[j]] != 0U) {
              continue;
            }
            const uint32_t gid = hit_gids[j];
            ++cs_p[gid].cnt;
            cs_p[gid].sum += sub_vals[j];
          }
        } else {
          __int128_t* __restrict sum_p = state->sum_i[ai];
          __int128_t* __restrict pos_p = state->pos_i[ai];
          __int128_t* __restrict neg_p = state->neg_i[ai];
          for (uint32_t j = 0; j < nhit; ++j) {
            if (ac.nulls != nullptr && ac.nulls[row_base + hit_rows[j]] != 0U) {
              continue;
            }
            const uint32_t gid = hit_gids[j];
            const int64_t v = sub_vals[j];
            sum_p[gid] += v;
            if (v > 0) {
              pos_p[gid] += v;
            } else if (v < 0) {
              neg_p[gid] += v;
            }
            ++cnt_p[gid];
          }
        }
      } else {  // SUM/AVG(DOUBLE)
        double* __restrict sum_dp = state->sum_d[ai];
        for (uint32_t j = 0; j < nhit; ++j) {
          if (ac.nulls != nullptr && ac.nulls[row_base + hit_rows[j]] != 0U) {
            continue;
          }
          double dv = 0.0;
          std::memcpy(&dv, &sub_vals[j], sizeof(double));
          if (!std::isfinite(dv)) {
            return false;
          }
          const uint32_t gid = hit_gids[j];
          sum_dp[gid] += dv;
          if (!std::isfinite(sum_dp[gid])) {
            return false;
          }
          ++cnt_p[gid];
        }
      }
    }
  }
  return true;
}

std::optional<PaxCompressedJit::CompiledContainsDfa>
PaxCompressedJit::CompiledContainsDfa::Compile(std::string_view body,
                                               bool allow_underscore_wildcard) {
  if (body.empty() || body.size() > 63) {
    return std::nullopt;
  }
  CompiledContainsDfa dfa;
  dfa.pattern.assign(body);
  dfa.len = static_cast<uint32_t>(body.size());
  dfa.win_bit = uint64_t{1} << (dfa.len - 1U);
  dfa.char_mask.fill(0ULL);
  for (uint32_t i = 0; i < dfa.len; ++i) {
    const char ch = body[i];
    const uint64_t bit = uint64_t{1} << i;
    if (allow_underscore_wildcard) {
      if (ch == '%' || ch == '\\') {
        return std::nullopt;
      }
      if (ch == '_') {
        dfa.has_wildcard = true;
        for (uint32_t b = 0; b < 256; ++b) {
          dfa.char_mask[b] |= bit;
        }
        continue;
      }
    }
    dfa.char_mask[static_cast<uint8_t>(ch)] |= bit;
  }
  return dfa;
}

bool PaxCompressedJit::GroupedVarCharContainsCountBlock(
    std::span<const uint8_t> raw_bytes, std::span<const uint8_t> nulls_bytes,
    bool has_null, uint32_t row_count, const CompiledContainsDfa& dfa,
    void* emit_ctx, VarCharGroupEmitFn emit_fn) {
  if (row_count == 0) {
    return true;
  }
  if (dfa.len == 0 || dfa.len > 63 || emit_fn == nullptr) {
    return false;
  }

  // Stage all emissions until the entire block has been validated and decoded
  // so a late sub-region/row failure never leaves partial mutations in the
  // caller's aggregate table (which would be double-counted on fallback).
  struct StagedEmit {
    size_t offset;
    size_t len;
    uint64_t count;
  };
  std::string staged_buf;
  std::vector<StagedEmit> staged_emits;
  auto stage_emit = [&](std::string_view key, uint64_t cnt) {
    const size_t off = staged_buf.size();
    staged_buf.append(key.data(), key.size());
    staged_emits.push_back(
        StagedEmit{.offset = off, .len = key.size(), .count = cnt});
  };

  std::vector<uint8_t> null_buf;
  const uint8_t* nulls = nullptr;
  if (has_null) {
    if (nulls_bytes.empty()) {
      return false;
    }
    if (!tlcs_compression::DecodeCompactNulls(nulls_bytes, row_count,
                                              &null_buf)) {
      return false;
    }
    nulls = null_buf.data();
  }

  std::array<RegionSlice, 32> stack_subs{};
  std::vector<RegionSlice> overflow_subs;
  uint32_t sub_count = 0;
  if (!ParseRawSubRegionsZeroAlloc(raw_bytes, row_count, &stack_subs,
                                   &overflow_subs, &sub_count)) {
    return false;
  }
  const RegionSlice* subs =
      sub_count <= stack_subs.size() ? stack_subs.data() : overflow_subs.data();

  const uint32_t L = dfa.len;
  const uint64_t win_bit = dfa.win_bit;
  const uint64_t* __restrict cmask = dfa.char_mask.data();
  const char* pat_ptr = dfa.pattern.data();
  auto has_non_ascii = [](const char* s, size_t len) noexcept -> bool {
    unsigned char or_all = 0;
    for (size_t i = 0; i < len; ++i) {
      or_all |= static_cast<unsigned char>(s[i]);
    }
    return (or_all & 0x80U) != 0U;
  };
  std::string utf8_like_pattern;
  bool pat_non_ascii = false;
  if (dfa.has_wildcard) {
    utf8_like_pattern.reserve(dfa.pattern.size() + 2U);
    utf8_like_pattern.push_back('%');
    utf8_like_pattern.append(dfa.pattern);
    utf8_like_pattern.push_back('%');
    pat_non_ascii = has_non_ascii(dfa.pattern.data(), dfa.pattern.size());
  }
  auto contains_plain = [&](const char* s, size_t n) noexcept -> bool {
    if (!dfa.has_wildcard) {
      if (n < L) {
        return false;
      }
      return ::memmem(s, n, pat_ptr, L) != nullptr;
    }
    if (pat_non_ascii || has_non_ascii(s, n)) {
      return EscapedLikeMatchUtf8(std::string_view(s, n), utf8_like_pattern);
    }
    if (n < L) {
      return false;
    }
    uint64_t st = 0;
    for (size_t i = 0; i < n; ++i) {
      st = ((st << 1) | 1ULL) & cmask[static_cast<uint8_t>(s[i])];
      if ((st & win_bit) != 0ULL) {
        return true;
      }
    }
    return false;
  };

  // Per-symbol lifted Shift-And transition for `kDStream`:
  //   hit  = self_hit || ((state & hit_in) != 0)
  //   next = ((state << slen) & and_m) | or_m
  struct DStreamSymOp {
    uint64_t and_m{0};
    uint64_t or_m{0};
    uint64_t hit_in{0};
    uint8_t slen{0};
    uint8_t self_hit{0};
  };
  std::array<DStreamSymOp, 256> sym_ops{};
  std::string expand_buf;
  expand_buf.reserve(512);
  uint32_t row_base = 0;

  for (uint32_t si = 0; si < sub_count; ++si) {
    const RegionSlice& reg = subs[si];
    const uint32_t sub_n = reg.rows;
    const uint8_t* sub_nulls = nulls != nullptr ? (nulls + row_base) : nullptr;

    if (reg.scheme == PaxChunk::Scheme::kDStream) {
      pax_detail::DStreamRegion ds;
      if (!pax_detail::ParseDStreamRegion(reg.begin, sub_n, reg.param, reg.end,
                                          &ds)) {
        return false;
      }
      // Lift Shift-And automaton to each symbol in `ds.sym[0..ds.nsym-1]`.
      for (uint32_t c = 1; c <= ds.nsym; ++c) {
        const char* sp_sym = ds.sym[c - 1];
        const uint32_t slen = ds.sym_len[c - 1];
        uint64_t a = ~0ULL;
        uint64_t b = 0ULL;
        uint64_t hit_in = 0ULL;
        uint8_t self_hit = 0U;
        for (uint32_t step = 1; step <= slen; ++step) {
          const uint64_t m = cmask[static_cast<uint8_t>(sp_sym[step - 1])];
          a = (a << 1) & m;
          b = ((b << 1) | 1ULL) & m;
          if ((b & win_bit) != 0ULL) {
            self_hit = 1U;
          }
          if ((a & win_bit) != 0ULL && step < L) {
            hit_in |= (uint64_t{1} << (L - 1U - step));
          }
        }
        sym_ops[c] = DStreamSymOp{
            .and_m = (slen >= L) ? 0ULL : a,
            .or_m = b,
            .hit_in = hit_in,
            .slen = static_cast<uint8_t>(std::min<uint32_t>(slen, 63U)),
            .self_hit = self_hit,
        };
      }
      const char* sp = ds.stream;
      const char* const send = ds.stream + ds.stream_len;
      const char* ep = ds.exc;
      const bool no_exc = (ds.nexc == 0);
      bool dstream_needs_utf8 = false;
      if (dfa.has_wildcard) {
        if (pat_non_ascii ||
            (ds.stream_len > 0 &&
             std::memchr(ds.stream, 0, ds.stream_len) != nullptr)) {
          dstream_needs_utf8 = true;
        } else {
          for (uint32_t c = 1; c <= ds.nsym; ++c) {
            if (has_non_ascii(ds.sym[c - 1], ds.sym_len[c - 1])) {
              dstream_needs_utf8 = true;
              break;
            }
          }
        }
      }

      auto expand_to_buf = [&](const char* codes, uint32_t clen) -> bool {
        expand_buf.clear();
        for (uint32_t k = 0; k < clen; ++k) {
          const uint32_t c = static_cast<uint8_t>(codes[k]);
          if (c != 0) {
            if (c > ds.nsym) {
              return false;
            }
            expand_buf.append(ds.sym[c - 1], ds.sym_len[c - 1]);
          } else {
            if (k + 1 >= clen) {
              return false;
            }
            expand_buf.push_back(codes[++k]);
          }
        }
        return true;
      };
      auto expand_and_emit = [&](const char* codes, uint32_t clen) -> bool {
        if (!expand_to_buf(codes, clen)) {
          return false;
        }
        stage_emit(std::string_view(expand_buf), 1ULL);
        return true;
      };

      // Fast path: compile the reachable Shift-And bitmasks into a tiny
      // stack-resident DFA (`dfa_tbl[state][sym_code]`, zero heap
      // allocations!). When there are no `0x00` raw-byte escapes, scan 4 rows
      // interleaved with zero branches; when `0x00` escapes exist, use
      // `dfa_raw[state][byte]` so non-escape codes still execute a single L1
      // table lookup.
      bool ran_dfa = false;
      if (no_exc && !dstream_needs_utf8) {
        const bool no_zero =
            (ds.stream_len == 0 ||
             std::memchr(ds.stream, 0, ds.stream_len) == nullptr);
        constexpr uint32_t kMaxDfaStates = 14;
        constexpr uint8_t kAcceptSt = 14U;
        constexpr uint8_t kInvalidSt = 15U;
        std::array<uint64_t, kMaxDfaStates> state_masks{};
        uint32_t num_states = 1;
        state_masks[0] = 0ULL;
        const uint64_t valid_mask =
            (L == 64U) ? ~0ULL : ((uint64_t{1} << L) - 1ULL);
        bool dfa_ok = true;
        std::array<uint8_t, size_t{16} * 256> dfa_tbl{};
        std::array<uint8_t, size_t{16} * 256> dfa_raw{};
        auto intern_state = [&](uint64_t nxt) -> uint8_t {
          for (uint32_t q = 0; q < num_states; ++q) {
            if (state_masks[q] == nxt) {
              return static_cast<uint8_t>(q);
            }
          }
          if (num_states >= kMaxDfaStates) {
            dfa_ok = false;
            return kInvalidSt;
          }
          state_masks[num_states] = nxt;
          return static_cast<uint8_t>(num_states++);
        };
        for (uint32_t s = 0; s < num_states && dfa_ok; ++s) {
          const uint64_t st_mask = state_masks[s];
          uint8_t* row = dfa_tbl.data() + (static_cast<size_t>(s) * 256U);
          std::memset(row, kInvalidSt, 256);
          for (uint32_t c = 1; c <= ds.nsym; ++c) {
            const DStreamSymOp& op = sym_ops[c];
            if (op.self_hit != 0U || (st_mask & op.hit_in) != 0ULL) {
              row[c] = kAcceptSt;
              continue;
            }
            const uint64_t nxt =
                (op.slen >= L)
                    ? (op.or_m & valid_mask)
                    : ((((st_mask << op.slen) & op.and_m) | op.or_m) &
                       valid_mask);
            row[c] = intern_state(nxt);
            if (!dfa_ok) {
              break;
            }
          }
          if (!no_zero && dfa_ok) {
            uint8_t* rrow = dfa_raw.data() + (static_cast<size_t>(s) * 256U);
            for (uint32_t b = 0; b < 256; ++b) {
              const uint64_t nxt =
                  (((st_mask << 1) | 1ULL) & cmask[b]) & valid_mask;
              if ((nxt & win_bit) != 0ULL) {
                rrow[b] = kAcceptSt;
              } else {
                rrow[b] = intern_state(nxt);
                if (!dfa_ok) {
                  break;
                }
              }
            }
          }
        }
        if (dfa_ok) {
          uint8_t* acc_row =
              dfa_tbl.data() + (static_cast<size_t>(kAcceptSt) * 256U);
          std::memset(acc_row, kInvalidSt, 256);
          std::memset(acc_row + 1, kAcceptSt, ds.nsym);
          std::memset(dfa_tbl.data() + (static_cast<size_t>(kInvalidSt) * 256U),
                      kInvalidSt, 256);
          const uint8_t* dfa_p = dfa_tbl.data();

          if (no_zero) {
            uint32_t i = 0;
            for (; i + 4U <= sub_n; i += 4U) {
              if (sp >= send) {
                return false;
              }
              const uint32_t l0 = static_cast<uint8_t>(*sp++);
              if (std::cmp_less(send - sp, l0)) {
                return false;
              }
              const char* p0 = sp;
              sp += l0;
              if (sp >= send) {
                return false;
              }
              const uint32_t l1 = static_cast<uint8_t>(*sp++);
              if (std::cmp_less(send - sp, l1)) {
                return false;
              }
              const char* p1 = sp;
              sp += l1;
              if (sp >= send) {
                return false;
              }
              const uint32_t l2 = static_cast<uint8_t>(*sp++);
              if (std::cmp_less(send - sp, l2)) {
                return false;
              }
              const char* p2 = sp;
              sp += l2;
              if (sp >= send) {
                return false;
              }
              const uint32_t l3 = static_cast<uint8_t>(*sp++);
              if (std::cmp_less(send - sp, l3)) {
                return false;
              }
              const char* p3 = sp;
              sp += l3;

              const uint32_t min_l = std::min({l0, l1, l2, l3});
              uint32_t s0 = 0U, s1 = 0U, s2 = 0U, s3 = 0U;
              for (uint32_t k = 0; k < min_l; ++k) {
                s0 = dfa_p[(s0 << 8U) | static_cast<uint8_t>(p0[k])];
                s1 = dfa_p[(s1 << 8U) | static_cast<uint8_t>(p1[k])];
                s2 = dfa_p[(s2 << 8U) | static_cast<uint8_t>(p2[k])];
                s3 = dfa_p[(s3 << 8U) | static_cast<uint8_t>(p3[k])];
              }
              for (uint32_t k = min_l; k < l0; ++k) {
                s0 = dfa_p[(s0 << 8U) | static_cast<uint8_t>(p0[k])];
              }
              for (uint32_t k = min_l; k < l1; ++k) {
                s1 = dfa_p[(s1 << 8U) | static_cast<uint8_t>(p1[k])];
              }
              for (uint32_t k = min_l; k < l2; ++k) {
                s2 = dfa_p[(s2 << 8U) | static_cast<uint8_t>(p2[k])];
              }
              for (uint32_t k = min_l; k < l3; ++k) {
                s3 = dfa_p[(s3 << 8U) | static_cast<uint8_t>(p3[k])];
              }
              if (s0 >= kAcceptSt || s1 >= kAcceptSt || s2 >= kAcceptSt ||
                  s3 >= kAcceptSt) {
                if (s0 == kInvalidSt || s1 == kInvalidSt || s2 == kInvalidSt ||
                    s3 == kInvalidSt) {
                  return false;
                }
                if (s0 == kAcceptSt &&
                    (sub_nulls == nullptr || sub_nulls[i] == 0U)) {
                  if (!expand_and_emit(p0, l0)) {
                    return false;
                  }
                }
                if (s1 == kAcceptSt &&
                    (sub_nulls == nullptr || sub_nulls[i + 1U] == 0U)) {
                  if (!expand_and_emit(p1, l1)) {
                    return false;
                  }
                }
                if (s2 == kAcceptSt &&
                    (sub_nulls == nullptr || sub_nulls[i + 2U] == 0U)) {
                  if (!expand_and_emit(p2, l2)) {
                    return false;
                  }
                }
                if (s3 == kAcceptSt &&
                    (sub_nulls == nullptr || sub_nulls[i + 3U] == 0U)) {
                  if (!expand_and_emit(p3, l3)) {
                    return false;
                  }
                }
              }
            }
            for (; i < sub_n; ++i) {
              if (sp >= send) {
                return false;
              }
              const uint32_t l0 = static_cast<uint8_t>(*sp++);
              if (std::cmp_less(send - sp, l0)) {
                return false;
              }
              const char* p0 = sp;
              sp += l0;
              uint32_t s0 = 0U;
              for (uint32_t k = 0; k < l0; ++k) {
                s0 = dfa_p[(s0 << 8U) | static_cast<uint8_t>(p0[k])];
              }
              if (s0 == kInvalidSt) {
                return false;
              }
              if (s0 == kAcceptSt &&
                  (sub_nulls == nullptr || sub_nulls[i] == 0U)) {
                if (!expand_and_emit(p0, l0)) {
                  return false;
                }
              }
            }
          } else {
            std::memset(
                dfa_raw.data() + (static_cast<size_t>(kAcceptSt) * 256U),
                kAcceptSt, 256);
            std::memset(
                dfa_raw.data() + (static_cast<size_t>(kInvalidSt) * 256U),
                kInvalidSt, 256);
            const uint8_t* raw_p = dfa_raw.data();
            for (uint32_t i = 0; i < sub_n; ++i) {
              if (sp >= send) {
                return false;
              }
              const uint32_t l0 = static_cast<uint8_t>(*sp++);
              if (std::cmp_less(send - sp, l0)) {
                return false;
              }
              const char* p0 = sp;
              sp += l0;
              if (sub_nulls != nullptr && sub_nulls[i] != 0U) {
                continue;
              }
              uint32_t s0 = 0U;
              for (uint32_t k = 0; k < l0; ++k) {
                const uint32_t c = static_cast<uint8_t>(p0[k]);
                if (c != 0U) {
                  s0 = dfa_p[(s0 << 8U) | c];
                } else {
                  if (k + 1U >= l0) {
                    return false;
                  }
                  s0 = raw_p[(s0 << 8U) | static_cast<uint8_t>(p0[++k])];
                }
              }
              if (s0 == kInvalidSt) {
                return false;
              }
              if (s0 == kAcceptSt) {
                if (!expand_and_emit(p0, l0)) {
                  return false;
                }
              }
            }
          }
          ran_dfa = true;
        }
      }

      if (!ran_dfa) {
        for (uint32_t i = 0; i < sub_n; ++i) {
          const bool conforms =
              no_exc || (((ds.bmp[i >> 3] >> (7U - (i & 7U))) & 1U) != 0U);
          if (!conforms) {
            if (static_cast<size_t>(reg.end - ep) < 4) {
              return false;
            }
            const uint32_t elen = ReadBE32(ep);
            const char* estr = ep + 4;
            if (std::cmp_less(reg.end - estr, elen)) {
              return false;
            }
            ep = estr + elen;
            if (sub_nulls != nullptr && sub_nulls[i] != 0U) {
              continue;
            }
            if (contains_plain(estr, elen)) {
              stage_emit(std::string_view(estr, elen), 1ULL);
            }
            continue;
          }
          if (sp >= send) {
            return false;
          }
          const uint32_t clen = static_cast<uint8_t>(*sp++);
          if (std::cmp_less(send - sp, clen)) {
            return false;
          }
          const char* codes = sp;
          sp += clen;
          if (sub_nulls != nullptr && sub_nulls[i] != 0U) {
            continue;
          }

          if (dstream_needs_utf8) {
            if (!expand_to_buf(codes, clen)) {
              return false;
            }
            if (contains_plain(expand_buf.data(), expand_buf.size())) {
              stage_emit(std::string_view(expand_buf), 1ULL);
            }
            continue;
          }

          uint64_t st = 0ULL;
          bool matched = false;
          for (uint32_t k = 0; k < clen; ++k) {
            const uint32_t c = static_cast<uint8_t>(codes[k]);
            if (c != 0) {
              if (c > ds.nsym) {
                return false;
              }
              const DStreamSymOp& op = sym_ops[c];
              if (op.self_hit != 0U || (st & op.hit_in) != 0ULL) {
                matched = true;
                break;
              }
              st = ((st << op.slen) & op.and_m) | op.or_m;
            } else {
              if (k + 1 >= clen) {
                return false;
              }
              const auto raw_b = static_cast<uint8_t>(codes[++k]);
              st = ((st << 1) | 1ULL) & cmask[raw_b];
              if ((st & win_bit) != 0ULL) {
                matched = true;
                break;
              }
            }
          }
          if (!matched) {
            continue;
          }
          if (!expand_and_emit(codes, clen)) {
            return false;
          }
        }
      }
    } else if (reg.scheme == PaxChunk::Scheme::kTemplate) {
      pax_detail::TemplateRegion tr;
      if (!pax_detail::ParseTemplateRegion(reg.begin, sub_n, reg.param, reg.end,
                                           &tr) ||
          tr.nseg == 0 || tr.nseg > 4 || tr.nexc != 0) {
        return false;
      }
      const uint32_t nseg = tr.nseg;
      std::array<std::vector<int64_t>, 4> seg_vals;
      for (uint32_t s = 0; s < nseg; ++s) {
        seg_vals[s].resize(sub_n);
        if (!pax_detail::DecodeInnerI64All(
                tr.seg[s], static_cast<uint8_t>(tr.seg_scheme[s]),
                tr.seg_param[s], sub_n, tr.seg_end[s], seg_vals[s].data())) {
          return false;
        }
      }

      const uint64_t valid_mask =
          (L == 64U) ? ~0ULL : ((uint64_t{1} << L) - 1ULL);
      auto build_str_op = [&](const char* str, uint32_t slen) -> DStreamSymOp {
        uint64_t a = valid_mask;
        uint64_t b = 0ULL;
        uint64_t hit_in = 0ULL;
        uint8_t self_hit = 0U;
        for (uint32_t step = 1; step <= slen; ++step) {
          const uint64_t m = cmask[static_cast<uint8_t>(str[step - 1])];
          a = ((a << 1) & m) & valid_mask;
          b = (((b << 1) | 1ULL) & m) & valid_mask;
          if ((b & win_bit) != 0ULL) {
            self_hit = 1U;
          }
          if ((a & win_bit) != 0ULL && step < L) {
            hit_in |= (uint64_t{1} << (L - 1U - step));
          }
        }
        return DStreamSymOp{
            .and_m = (slen >= L) ? 0ULL : a,
            .or_m = b,
            .hit_in = hit_in,
            .slen = static_cast<uint8_t>(std::min<uint32_t>(slen, 63U)),
            .self_hit = self_hit,
        };
      };

      std::array<DStreamSymOp, 5> lit_ops{};
      bool any_lit_self_hit = false;
      bool tpl_needs_utf8 = pat_non_ascii;
      for (uint32_t s = 0; s <= nseg; ++s) {
        if (dfa.has_wildcard && has_non_ascii(tr.lit[s], tr.lit_len[s])) {
          tpl_needs_utf8 = true;
        }
        lit_ops[s] = build_str_op(tr.lit[s], tr.lit_len[s]);
        if (lit_ops[s].self_hit != 0U) {
          any_lit_self_hit = true;
        }
      }

      // Precompute Shift-And transitions for unpadded small integers 0..99.
      std::array<DStreamSymOp, 100> dec_ops{};
      for (uint32_t v = 0; v < 100; ++v) {
        std::array<char, 4> db{};
        uint32_t dl = 0;
        if (v < 10U) {
          db[0] = static_cast<char>('0' + v);
          dl = 1U;
        } else {
          db[0] = static_cast<char>('0' + (v / 10U));
          db[1] = static_cast<char>('0' + (v % 10U));
          dl = 2U;
        }
        dec_ops[v] = build_str_op(db.data(), dl);
      }

      auto format_int = [](int64_t val, uint8_t width, char* buf) -> uint32_t {
        uint64_t uv = 0;
        bool neg = false;
        if (val < 0) {
          neg = true;
          uv = static_cast<uint64_t>(-(val + 1)) + 1ULL;
        } else {
          uv = static_cast<uint64_t>(val);
        }
        std::array<char, 24> tmp{};
        uint32_t len = 0;
        do {
          tmp[len++] = static_cast<char>('0' + (uv % 10ULL));
          uv /= 10ULL;
        } while (uv != 0ULL);
        while (len < width) {
          tmp[len++] = '0';
        }
        uint32_t out_len = 0;
        if (neg) {
          buf[out_len++] = '-';
        }
        while (len > 0) {
          buf[out_len++] = tmp[--len];
        }
        return out_len;
      };

      struct TplCacheSlot {
        std::array<int64_t, 4> v{0, 0, 0, 0};
        uint32_t cnt{0};
      };
      constexpr uint32_t kTplCacheSize = 4096;
      constexpr uint32_t kTplCacheMask = kTplCacheSize - 1U;
      std::vector<TplCacheSlot> tpl_cache(kTplCacheSize);

      auto flush_tpl_slot = [&](const TplCacheSlot& slot) {
        expand_buf.clear();
        std::array<char, 24> db{};
        for (uint32_t s = 0; s < nseg; ++s) {
          if (tr.lit_len[s] > 0) {
            expand_buf.append(tr.lit[s], tr.lit_len[s]);
          }
          const uint32_t dl = format_int(slot.v[s], tr.widths[s], db.data());
          expand_buf.append(db.data(), dl);
        }
        if (tr.lit_len[nseg] > 0) {
          expand_buf.append(tr.lit[nseg], tr.lit_len[nseg]);
        }
        stage_emit(std::string_view(expand_buf),
                   static_cast<uint64_t>(slot.cnt));
      };

      const uint64_t st0 = lit_ops[0].or_m;
      const int64_t* s0p = seg_vals[0].data();
      const int64_t* s1p = nseg > 1 ? seg_vals[1].data() : nullptr;
      const int64_t* s2p = nseg > 2 ? seg_vals[2].data() : nullptr;
      const int64_t* s3p = nseg > 3 ? seg_vals[3].data() : nullptr;

      for (uint32_t i = 0; i < sub_n; ++i) {
        if (sub_nulls != nullptr && sub_nulls[i] != 0U) {
          continue;
        }
        std::array<int64_t, 4> cur = {s0p[i], s1p != nullptr ? s1p[i] : 0,
                                      s2p != nullptr ? s2p[i] : 0,
                                      s3p != nullptr ? s3p[i] : 0};
        bool matched = false;
        if (tpl_needs_utf8) {
          expand_buf.clear();
          std::array<char, 24> db{};
          for (uint32_t s = 0; s < nseg; ++s) {
            if (tr.lit_len[s] > 0) {
              expand_buf.append(tr.lit[s], tr.lit_len[s]);
            }
            const uint32_t dl = format_int(cur[s], tr.widths[s], db.data());
            expand_buf.append(db.data(), dl);
          }
          if (tr.lit_len[nseg] > 0) {
            expand_buf.append(tr.lit[nseg], tr.lit_len[nseg]);
          }
          matched = contains_plain(expand_buf.data(), expand_buf.size());
        } else {
          matched = any_lit_self_hit;
        }
        if (!tpl_needs_utf8 && !matched) {
          uint64_t st = st0;
          for (uint32_t s = 0; s < nseg; ++s) {
            const int64_t v = cur[s];
            if (tr.widths[s] == 0U && v >= 0 && v < 100) {
              const DStreamSymOp& dop = dec_ops[static_cast<uint32_t>(v)];
              if (dop.self_hit != 0U || (st & dop.hit_in) != 0ULL) {
                matched = true;
                break;
              }
              st = ((st << dop.slen) & dop.and_m) | dop.or_m;
            } else {
              std::array<char, 24> db{};
              const uint32_t dl = format_int(v, tr.widths[s], db.data());
              for (uint32_t d = 0; d < dl; ++d) {
                st = ((st << 1) | 1ULL) & cmask[static_cast<uint8_t>(db[d])];
                if ((st & win_bit) != 0ULL) {
                  matched = true;
                  break;
                }
              }
              if (matched) {
                break;
              }
            }
            const DStreamSymOp& lop = lit_ops[s + 1];
            if ((st & lop.hit_in) != 0ULL) {
              matched = true;
              break;
            }
            st = ((st << lop.slen) & lop.and_m) | lop.or_m;
          }
        }
        if (!matched) {
          continue;
        }

        uint64_t h = static_cast<uint64_t>(cur[0]) * 0x9e3779b97f4a7c15ULL;
        if (nseg > 1) {
          h = (h ^ static_cast<uint64_t>(cur[1])) * 0xBF58476D1CE4E5B9ULL;
        }
        if (nseg > 2) {
          h = (h ^ static_cast<uint64_t>(cur[2])) * 0x94D049BB133111EBULL;
        }
        if (nseg > 3) {
          h = (h ^ static_cast<uint64_t>(cur[3])) * 0x9e3779b97f4a7c15ULL;
        }
        h ^= (h >> 32);
        TplCacheSlot& slot =
            tpl_cache[static_cast<uint32_t>(h) & kTplCacheMask];
        if (slot.cnt != 0U && slot.v[0] == cur[0] && slot.v[1] == cur[1] &&
            slot.v[2] == cur[2] && slot.v[3] == cur[3]) {
          ++slot.cnt;
          continue;
        }
        if (slot.cnt != 0U) {
          flush_tpl_slot(slot);
        }
        slot.v[0] = cur[0];
        slot.v[1] = cur[1];
        slot.v[2] = cur[2];
        slot.v[3] = cur[3];
        slot.cnt = 1U;
      }
      for (const TplCacheSlot& slot : tpl_cache) {
        if (slot.cnt != 0U) {
          flush_tpl_slot(slot);
        }
      }
    } else if (reg.scheme == PaxChunk::Scheme::kDictX) {
      if (reg.Size() < 12) {
        return false;
      }
      const uint16_t d = ReadBE16(reg.begin);
      const auto ce_scheme = static_cast<uint8_t>(reg.begin[2]);
      const uint32_t ce_param = ReadBE32(reg.begin + 3);
      const uint32_t ce_len = ReadBE32(reg.begin + 7);
      if (d == 0 || static_cast<size_t>(11U) + ce_len + 1U > reg.Size()) {
        return false;
      }
      const char* ce_begin = reg.begin + 11;
      const char* ce_end = ce_begin + ce_len;
      const auto pool_scheme = static_cast<uint8_t>(*ce_end);
      const char* pool = ce_end + 1;

      std::vector<int64_t> codes_i64(sub_n);
      if (!pax_detail::DecodeInnerI64All(ce_begin, ce_scheme, ce_param, sub_n,
                                         ce_end, codes_i64.data())) {
        return false;
      }
      std::vector<uint64_t> counts(d, 0ULL);
      if (sub_nulls == nullptr) {
        for (uint32_t i = 0; i < sub_n; ++i) {
          const int64_t c = codes_i64[i];
          if (c < 0 || std::cmp_greater_equal(c, d)) {
            return false;
          }
          ++counts[static_cast<uint32_t>(c)];
        }
      } else {
        for (uint32_t i = 0; i < sub_n; ++i) {
          if (sub_nulls[i] != 0U) {
            continue;
          }
          const int64_t c = codes_i64[i];
          if (c < 0 || std::cmp_greater_equal(c, d)) {
            return false;
          }
          ++counts[static_cast<uint32_t>(c)];
        }
      }

      if (pool_scheme == 0U) {
        const char* dp = pool;
        for (uint16_t c = 0; c < d; ++c) {
          if (dp + 4 > reg.end) {
            return false;
          }
          const uint32_t slen = ReadBE32(dp);
          dp += 4;
          if (dp + slen > reg.end) {
            return false;
          }
          if (counts[c] != 0ULL && contains_plain(dp, slen)) {
            stage_emit(std::string_view(dp, slen), counts[c]);
          }
          dp += slen;
        }
      } else if (pool_scheme == static_cast<uint8_t>(PaxChunk::Scheme::kFsst)) {
        if (pool + 6 > reg.end) {
          return false;
        }
        const uint16_t nsym = ReadBE16(pool);
        if (nsym > 255) {
          return false;
        }
        const uint32_t tsl = ReadBE32(pool + 2);
        const char* sp = pool + 6;
        std::array<std::string_view, 256> fsst_sym{};
        for (uint16_t s = 0; s < nsym; ++s) {
          if (sp + 1 > reg.end) {
            return false;
          }
          const auto sym_len = static_cast<uint8_t>(*sp++);
          if (sp + sym_len > reg.end) {
            return false;
          }
          fsst_sym[s] = std::string_view(sp, sym_len);
          sp += sym_len;
        }
        const char* otable = sp;
        if (otable + (static_cast<size_t>(d) * 4U) > reg.end) {
          return false;
        }
        const char* fstream = otable + (static_cast<size_t>(d) * 4U);
        if (fstream + tsl > reg.end) {
          return false;
        }
        for (uint16_t c = 0; c < d; ++c) {
          if (counts[c] == 0ULL) {
            continue;
          }
          const uint32_t code_off =
              ReadBE32(otable + (static_cast<size_t>(c) * 4U));
          const uint32_t next_off =
              (static_cast<uint32_t>(c) + 1U < d)
                  ? ReadBE32(otable + ((static_cast<size_t>(c) + 1U) * 4U))
                  : tsl;
          if (code_off > next_off || next_off > tsl) {
            return false;
          }
          expand_buf.clear();
          const auto* cp = reinterpret_cast<const uint8_t*>(fstream + code_off);
          const auto* cend =
              reinterpret_cast<const uint8_t*>(fstream + next_off);
          while (cp < cend) {
            const uint8_t fc = *cp++;
            if (fc == 0U) {
              if (cp >= cend) {
                return false;
              }
              expand_buf.push_back(static_cast<char>(*cp++));
            } else if (fc <= nsym) {
              expand_buf.append(fsst_sym[fc - 1U]);
            } else {
              return false;
            }
          }
          if (contains_plain(expand_buf.data(), expand_buf.size())) {
            stage_emit(std::string_view(expand_buf), counts[c]);
          }
        }
      } else {
        return false;
      }
    } else if (reg.scheme == PaxChunk::Scheme::kFsst) {
      if (reg.Size() < 6) {
        return false;
      }
      const uint16_t nsym = ReadBE16(reg.begin);
      if (nsym > 255) {
        return false;
      }
      const uint32_t tsl = ReadBE32(reg.begin + 2);
      const char* sp = reg.begin + 6;
      std::array<std::string_view, 256> fsst_sym{};
      for (uint16_t s = 0; s < nsym; ++s) {
        if (sp + 1 > reg.end) {
          return false;
        }
        const auto sym_len = static_cast<uint8_t>(*sp++);
        if (sp + sym_len > reg.end) {
          return false;
        }
        fsst_sym[s] = std::string_view(sp, sym_len);
        sp += sym_len;
      }
      const char* otable = sp;
      if (otable + (static_cast<size_t>(sub_n) * 4U) > reg.end) {
        return false;
      }
      const char* fstream = otable + (static_cast<size_t>(sub_n) * 4U);
      if (fstream + tsl > reg.end) {
        return false;
      }
      const uint64_t valid_mask =
          (L == 64U) ? ~0ULL : ((uint64_t{1} << L) - 1ULL);
      for (uint32_t c = 1; c <= nsym; ++c) {
        const std::string_view sv = fsst_sym[c - 1];
        const auto slen = static_cast<uint32_t>(sv.size());
        uint64_t a = valid_mask;
        uint64_t b = 0ULL;
        uint64_t hit_in = 0ULL;
        uint8_t self_hit = 0U;
        for (uint32_t step = 1; step <= slen; ++step) {
          const uint64_t m = cmask[static_cast<uint8_t>(sv[step - 1])];
          a = ((a << 1) & m) & valid_mask;
          b = (((b << 1) | 1ULL) & m) & valid_mask;
          if ((b & win_bit) != 0ULL) {
            self_hit = 1U;
          }
          if ((a & win_bit) != 0ULL && step < L) {
            hit_in |= (uint64_t{1} << (L - 1U - step));
          }
        }
        sym_ops[c] = DStreamSymOp{
            .and_m = (slen >= L) ? 0ULL : a,
            .or_m = b,
            .hit_in = hit_in,
            .slen = static_cast<uint8_t>(std::min<uint32_t>(slen, 63U)),
            .self_hit = self_hit,
        };
      }
      for (uint32_t i = 0; i < sub_n; ++i) {
        if (sub_nulls != nullptr && sub_nulls[i] != 0U) {
          continue;
        }
        const uint32_t code_off =
            ReadBE32(otable + (static_cast<size_t>(i) * 4U));
        const uint32_t next_off =
            (i + 1U < sub_n)
                ? ReadBE32(otable + ((static_cast<size_t>(i) + 1U) * 4U))
                : tsl;
        if (code_off > next_off || next_off > tsl) {
          return false;
        }
        const auto* cp = reinterpret_cast<const uint8_t*>(fstream + code_off);
        const auto* cend = reinterpret_cast<const uint8_t*>(fstream + next_off);
        uint64_t st = 0ULL;
        bool matched = false;
        const auto* p = cp;
        while (p < cend) {
          const uint8_t fc = *p++;
          if (fc != 0U) {
            if (fc > nsym) {
              return false;
            }
            const DStreamSymOp& op = sym_ops[fc];
            if (op.self_hit != 0U || (st & op.hit_in) != 0ULL) {
              matched = true;
              break;
            }
            st = ((st << op.slen) & op.and_m) | op.or_m;
          } else {
            if (p >= cend) {
              return false;
            }
            st = ((st << 1) | 1ULL) & cmask[*p++];
            if ((st & win_bit) != 0ULL) {
              matched = true;
              break;
            }
          }
        }
        if (!matched) {
          continue;
        }
        expand_buf.clear();
        p = cp;
        while (p < cend) {
          const uint8_t fc = *p++;
          if (fc == 0U) {
            if (p >= cend) {
              return false;
            }
            expand_buf.push_back(static_cast<char>(*p++));
          } else {
            expand_buf.append(fsst_sym[fc - 1U]);
          }
        }
        stage_emit(std::string_view(expand_buf), 1ULL);
      }
    } else if (reg.scheme == PaxChunk::Scheme::kConst) {
      if (reg.Size() < 4) {
        return false;
      }
      const uint32_t clen = ReadBE32(reg.begin);
      if (reg.Size() - 4 < clen) {
        return false;
      }
      const char* cstr = reg.begin + 4;
      if (contains_plain(cstr, clen)) {
        uint64_t cnt = 0;
        if (sub_nulls == nullptr) {
          cnt = sub_n;
        } else {
          for (uint32_t i = 0; i < sub_n; ++i) {
            cnt += static_cast<uint64_t>(sub_nulls[i] == 0U);
          }
        }
        if (cnt > 0) {
          stage_emit(std::string_view(cstr, clen), cnt);
        }
      }
    } else if (reg.scheme == PaxChunk::Scheme::kDict ||
               reg.scheme == PaxChunk::Scheme::kOpDict) {
      // Dictionary-encoded varchar: test `needle` ONCE per unique dictionary
      // entry, then count matching codes in L1 without touching strings!
      const ParsedVarcharDict vd = ParseVarcharDict(reg);
      if (!vd.valid || vd.ncodes == 0 || vd.ncodes > 4096) {
        return false;
      }
      std::vector<uint8_t> match(vd.ncodes, 0U);
      uint32_t matched_entries = 0;
      for (uint32_t c = 0; c < vd.ncodes; ++c) {
        if (contains_plain(vd.entries[c].data(), vd.entries[c].size())) {
          match[c] = 1U;
          ++matched_entries;
        }
      }
      if (matched_entries > 0) {
        std::vector<uint32_t> code_cnt(vd.ncodes, 0U);
        const char* cp = reinterpret_cast<const char*>(vd.codes);
        for (uint32_t i = 0; i < sub_n; ++i) {
          if (sub_nulls != nullptr && sub_nulls[i] != 0U) {
            continue;
          }
          const uint32_t c =
              vd.cw == 0 ? 0U
                         : static_cast<uint32_t>(pax_detail::UnpackBitAt(
                               cp, static_cast<uint64_t>(i) * vd.cw, vd.cw));
          if (c < vd.ncodes && match[c] != 0U) {
            ++code_cnt[c];
          }
        }
        for (uint32_t c = 0; c < vd.ncodes; ++c) {
          if (code_cnt[c] > 0) {
            stage_emit(vd.entries[c], code_cnt[c]);
          }
        }
      }
    } else {
      return false;
    }

    row_base += sub_n;
  }
  for (const StagedEmit& e : staged_emits) {
    emit_fn(emit_ctx, std::string_view(staged_buf.data() + e.offset, e.len),
            e.count);
  }
  return true;
}

PaxChunk::Scheme PaxCompressedJit::PeekFirstSubRegionScheme(
    std::span<const uint8_t> raw_bytes, uint32_t row_count) {
  if (row_count == 0 || raw_bytes.empty()) {
    return PaxChunk::Scheme::kPlain;
  }
  std::array<RegionSlice, 32> stack{};
  std::vector<RegionSlice> overflow;
  uint32_t sc = 0;
  if (!ParseRawSubRegionsZeroAlloc(raw_bytes, row_count, &stack, &overflow,
                                   &sc) ||
      sc == 0) {
    return PaxChunk::Scheme::kPlain;
  }
  return sc <= stack.size() ? stack[0].scheme : overflow[0].scheme;
}

bool PaxCompressedJit::FusedTemplateTwoKeyDoubleAggBlock(
    uint32_t row_count, const TemplateTwoKeyAggSpec& spec,
    TemplateTwoKeyAggState* state) {
  if (state == nullptr || spec.k0_has_null || spec.k1_has_null ||
      spec.agg_col.has_null) {
    return false;
  }
  if (!spec.k0_is_pax_native &&
      (spec.k0_dict_size == 0 || spec.k0_dict_size > 256)) {
    return false;
  }
  if (row_count == 0) {
    return true;
  }
  if (!spec.k0_is_pax_native && !spec.k0_is_const &&
      spec.k0_bytes.size() < row_count) {
    return false;
  }

  std::array<RegionSlice, 32> k1_stack{};
  std::vector<RegionSlice> k1_overflow;
  uint32_t k1_sc = 0;
  if (!ParseRawSubRegionsZeroAlloc(spec.k1_bytes, row_count, &k1_stack,
                                   &k1_overflow, &k1_sc)) {
    return false;
  }
  const RegionSlice* k1_subs =
      k1_sc <= k1_stack.size() ? k1_stack.data() : k1_overflow.data();

  std::array<RegionSlice, 32> k0_stack{};
  std::vector<RegionSlice> k0_overflow;
  uint32_t k0_sc = 0;
  const RegionSlice* k0_subs = nullptr;
  if (spec.k0_is_pax_native) {
    if (!ParseRawSubRegionsZeroAlloc(spec.k0_bytes, row_count, &k0_stack,
                                     &k0_overflow, &k0_sc) ||
        k0_sc != k1_sc) {
      return false;
    }
    k0_subs = k0_sc <= k0_stack.size() ? k0_stack.data() : k0_overflow.data();
  }

  std::vector<uint8_t> nb_flt, nb_agg;
  ColSubCursor c_flt, c_agg;
  if (spec.has_filter && !c_flt.Init(&spec.filter_col, row_count, &nb_flt)) {
    return false;
  }
  if (!c_agg.Init(&spec.agg_col, row_count, &nb_agg)) {
    return false;
  }

  // Verify filter range is non-empty.
  if (spec.has_filter && spec.filter_lo > spec.filter_hi) {
    return true;
  }

  std::array<int64_t, PaxChunk::kRowGroupSize> seg_vals{};
  std::array<int64_t, PaxChunk::kRowGroupSize> k0_codes_buf{};
  std::array<int64_t, PaxChunk::kRowGroupSize> tmp_vals{};
  std::array<uint32_t, PaxChunk::kRowGroupSize> hit_rows{};
  std::array<uint32_t, PaxChunk::kRowGroupSize> hit_gids{};
  std::vector<int64_t> alp_m_sum;
  std::vector<uint32_t> alp_touched;
  std::vector<uint8_t> alp_mark;
  std::array<uint16_t, 256> k0_local_to_global{};
  const uint8_t* k0_ptr = spec.k0_bytes.data();

  auto map_local_dict0 =
      [&](std::span<const std::string_view> local_entries) -> bool {
    if (local_entries.empty() || local_entries.size() > 256) {
      return false;
    }
    const size_t old_d0 = state->dict0_strings.size();
    for (size_t lc = 0; lc < local_entries.size(); ++lc) {
      const std::string_view sv = local_entries[lc];
      auto gc = static_cast<uint32_t>(state->dict0_strings.size());
      for (uint32_t i = 0; i < state->dict0_strings.size(); ++i) {
        if (state->dict0_strings[i] == sv) {
          gc = i;
          break;
        }
      }
      if (gc == state->dict0_strings.size()) {
        if (state->dict0_strings.size() >= 256) {
          return false;
        }
        const size_t new_slots = (state->dict0_strings.size() + 1U) *
                                 static_cast<size_t>(state->sym_span);
        if (new_slots > 65536) {
          return false;
        }
        state->dict0_strings.emplace_back(sv);
      }
      k0_local_to_global[lc] = static_cast<uint16_t>(gc);
    }
    if (state->dict0_strings.size() != old_d0) {
      state->dict0_size = static_cast<uint32_t>(state->dict0_strings.size());
      const size_t total_slots = static_cast<size_t>(state->dict0_size) *
                                 static_cast<size_t>(state->sym_span);
      state->cnt.resize(total_slots, 0ULL);
      state->sum_d.resize(total_slots, 0.0);
      if (total_slots <= 65536) {
        alp_m_sum.resize(total_slots, 0);
        alp_mark.resize(total_slots, 0U);
        alp_touched.resize(total_slots);
      }
    }
    return true;
  };

  uint32_t row_base = 0;
  for (uint32_t si = 0; si < k1_sc; ++si) {
    const RegionSlice& k1_reg = k1_subs[si];
    const uint32_t sub_n = k1_reg.rows;
    if (k1_reg.scheme != PaxChunk::Scheme::kTemplate) {
      return false;
    }
    if (spec.k0_is_pax_native && k0_subs[si].rows != sub_n) {
      return false;
    }

    // 1. Optional INT64/DATE closed-range filter (O(1) slice on `kArith`!).
    uint32_t nhit = 0;
    bool contiguous_range = false;
    uint32_t r_lo = 0;
    if (!spec.has_filter) {
      contiguous_range = true;
      nhit = sub_n;
    } else {
      bool handled_fast = false;
      if (spec.filter_col.kind == CompressedColRef::Kind::kPaxNative &&
          c_flt.nulls == nullptr) {
        uint32_t lr = 0;
        const RegionSlice* freg = c_flt.FindSub(row_base, &lr);
        if (freg != nullptr && lr == 0 && freg->rows == sub_n &&
            freg->scheme == PaxChunk::Scheme::kArith && freg->param == 0 &&
            freg->Size() >= 23) {
          const auto a = static_cast<int64_t>(ReadBE64(freg->begin));
          const auto d = static_cast<int64_t>(ReadBE64(freg->begin + 8));
          const uint32_t nexc = ReadBE16(freg->begin + 21);
          if (nexc == 0 && d > 0) {
            // Monotone ascending `v[i] = a + i * d`: exact O(1) slice!
            const __int128_t sub_n128 = sub_n;
            const __int128_t last_v = static_cast<__int128_t>(a) +
                                      (static_cast<__int128_t>(sub_n - 1U) *
                                       static_cast<__int128_t>(d));
            if (last_v < spec.filter_lo || a > spec.filter_hi) {
              row_base += sub_n;
              continue;  // Entire sub-region skipped in O(1)!
            }
            const __int128_t lo_num =
                static_cast<__int128_t>(spec.filter_lo) - a;
            if (lo_num <= 0) {
              r_lo = 0U;
            } else {
              const __int128_t lo_idx = (lo_num + d - 1) / d;
              r_lo =
                  (lo_idx >= sub_n128) ? sub_n : static_cast<uint32_t>(lo_idx);
            }
            const __int128_t hi_num =
                static_cast<__int128_t>(spec.filter_hi) - a;
            const uint32_t r_hi = [&]() -> uint32_t {
              if (hi_num < 0) {
                return 0U;
              }
              const __int128_t hi_idx = (hi_num / d) + 1;
              return (hi_idx >= sub_n128) ? sub_n
                                          : static_cast<uint32_t>(hi_idx);
            }();
            if (r_lo >= r_hi) {
              row_base += sub_n;
              continue;
            }
            contiguous_range = true;
            nhit = r_hi - r_lo;
            handled_fast = true;
          }
        }
      }
      if (!handled_fast) {
        // General fallback: decode filter sub-region values.
        for (uint32_t i = 0; i < sub_n; ++i) {
          hit_rows[i] = i;
        }
        if (!c_flt.GatherSubValues(row_base, sub_n, hit_rows.data(), sub_n,
                                   tmp_vals.data(), &seg_vals)) {
          return false;
        }
        nhit = 0;
        for (uint32_t i = 0; i < sub_n; ++i) {
          if (c_flt.nulls != nullptr && c_flt.nulls[row_base + i] != 0U) {
            continue;
          }
          const int64_t v = tmp_vals[i];
          if (v >= spec.filter_lo && v <= spec.filter_hi) {
            hit_rows[nhit++] = i;
          }
        }
        if (nhit == 0) {
          row_base += sub_n;
          continue;
        }
      }
    }

    // 2. Parse `kTemplate` (scheme 64): must be 1 digit plane, 0 exceptions,
    // width 1..4, matching skeleton across all sub-regions.
    pax_detail::TemplateRegion tr;
    if (!pax_detail::ParseTemplateRegion(k1_reg.begin, sub_n, k1_reg.param,
                                         k1_reg.end, &tr) ||
        tr.nseg != 1 || tr.nexc != 0 || tr.widths[0] == 0 || tr.widths[0] > 4) {
      return false;
    }
    const std::string_view cur_lit0(tr.lit[0], tr.lit_len[0]);
    const std::string_view cur_lit1(tr.lit[1], tr.lit_len[1]);
    if (!state->skeleton_initialized) {
      uint32_t span = 1;
      for (uint32_t w = 0; w < tr.widths[0]; ++w) {
        span *= 10U;
      }
      state->lit0.assign(cur_lit0);
      state->lit1.assign(cur_lit1);
      state->width = tr.widths[0];
      state->sym_span = span;
      if (!spec.k0_is_pax_native) {
        const size_t total_slots =
            static_cast<size_t>(spec.k0_dict_size) * static_cast<size_t>(span);
        if (total_slots == 0 || total_slots > 65536) {
          return false;
        }
        state->dict0_size = spec.k0_dict_size;
        state->cnt.assign(total_slots, 0ULL);
        state->sum_d.assign(total_slots, 0.0);
      }
      state->skeleton_initialized = true;
    } else if (tr.widths[0] != state->width || cur_lit0 != state->lit0 ||
               cur_lit1 != state->lit1) {
      return false;
    }
    if (alp_m_sum.empty() && !state->cnt.empty() &&
        state->cnt.size() <= 65536) {
      alp_m_sum.assign(state->cnt.size(), 0);
      alp_mark.assign(state->cnt.size(), 0);
      alp_touched.resize(state->cnt.size());
    }

    // Decode the single integer digit plane directly (zero string formatting!).
    if (!pax_detail::DecodeInnerI64All(
            tr.seg[0], static_cast<uint8_t>(tr.seg_scheme[0]), tr.seg_param[0],
            sub_n, tr.seg_end[0], seg_vals.data())) {
      return false;
    }

    const uint32_t sym_span = state->sym_span;
    if (!spec.k0_is_pax_native) {
      const uint32_t dict0_sz = spec.k0_dict_size;
      if (contiguous_range) {
        for (uint32_t j = 0; j < nhit; ++j) {
          const uint32_t i = r_lo + j;
          const uint32_t c0 =
              spec.k0_is_const ? spec.k0_const_code : k0_ptr[row_base + i];
          const int64_t v1 = seg_vals[i];
          if (c0 >= dict0_sz || v1 < 0 ||
              std::cmp_greater_equal(v1, sym_span)) {
            return false;
          }
          hit_rows[j] = i;
          hit_gids[j] = (c0 * sym_span) + static_cast<uint32_t>(v1);
        }
      } else {
        for (uint32_t j = 0; j < nhit; ++j) {
          const uint32_t i = hit_rows[j];
          const uint32_t c0 =
              spec.k0_is_const ? spec.k0_const_code : k0_ptr[row_base + i];
          const int64_t v1 = seg_vals[i];
          if (c0 >= dict0_sz || v1 < 0 ||
              std::cmp_greater_equal(v1, sym_span)) {
            return false;
          }
          hit_gids[j] = (c0 * sym_span) + static_cast<uint32_t>(v1);
        }
      }
    } else {
      // Key 0 is `kPaxNativeVarChar`: extract local small dictionary & map
      // codes directly in L1 without touching strings per row!
      const RegionSlice& k0_reg = k0_subs[si];
      if (k0_reg.scheme == PaxChunk::Scheme::kConst) {
        if (k0_reg.Size() < 4) {
          return false;
        }
        const uint32_t slen = ReadBE32(k0_reg.begin);
        if (4U + slen > k0_reg.Size()) {
          return false;
        }
        const std::string_view sv(k0_reg.begin + 4, slen);
        if (!map_local_dict0(std::span<const std::string_view>(&sv, 1))) {
          return false;
        }
        const uint32_t base_gid =
            static_cast<uint32_t>(k0_local_to_global[0]) * sym_span;
        if (contiguous_range) {
          for (uint32_t j = 0; j < nhit; ++j) {
            const uint32_t i = r_lo + j;
            const int64_t v1 = seg_vals[i];
            if (v1 < 0 || std::cmp_greater_equal(v1, sym_span)) {
              return false;
            }
            hit_rows[j] = i;
            hit_gids[j] = base_gid + static_cast<uint32_t>(v1);
          }
        } else {
          for (uint32_t j = 0; j < nhit; ++j) {
            const int64_t v1 = seg_vals[hit_rows[j]];
            if (v1 < 0 || std::cmp_greater_equal(v1, sym_span)) {
              return false;
            }
            hit_gids[j] = base_gid + static_cast<uint32_t>(v1);
          }
        }
      } else if (k0_reg.scheme == PaxChunk::Scheme::kDict ||
                 k0_reg.scheme == PaxChunk::Scheme::kOpDict) {
        const ParsedVarcharDict vd = ParseVarcharDict(k0_reg);
        if (!vd.valid || !map_local_dict0(vd.entries)) {
          return false;
        }
        const char* cp = reinterpret_cast<const char*>(vd.codes);
        if (contiguous_range) {
          for (uint32_t j = 0; j < nhit; ++j) {
            const uint32_t i = r_lo + j;
            const uint32_t lc =
                vd.cw == 0 ? 0U
                           : static_cast<uint32_t>(pax_detail::UnpackBitAt(
                                 cp, static_cast<uint64_t>(i) * vd.cw, vd.cw));
            const int64_t v1 = seg_vals[i];
            if (lc >= vd.ncodes || v1 < 0 ||
                std::cmp_greater_equal(v1, sym_span)) {
              return false;
            }
            hit_rows[j] = i;
            hit_gids[j] =
                (static_cast<uint32_t>(k0_local_to_global[lc]) * sym_span) +
                static_cast<uint32_t>(v1);
          }
        } else {
          for (uint32_t j = 0; j < nhit; ++j) {
            const uint32_t i = hit_rows[j];
            const uint32_t lc =
                vd.cw == 0 ? 0U
                           : static_cast<uint32_t>(pax_detail::UnpackBitAt(
                                 cp, static_cast<uint64_t>(i) * vd.cw, vd.cw));
            const int64_t v1 = seg_vals[i];
            if (lc >= vd.ncodes || v1 < 0 ||
                std::cmp_greater_equal(v1, sym_span)) {
              return false;
            }
            hit_gids[j] =
                (static_cast<uint32_t>(k0_local_to_global[lc]) * sym_span) +
                static_cast<uint32_t>(v1);
          }
        }
      } else if (k0_reg.scheme == PaxChunk::Scheme::kDictX) {
        if (k0_reg.Size() < 12) {
          return false;
        }
        const uint16_t ncodes = ReadBE16(k0_reg.begin);
        const auto ce_scheme = static_cast<uint8_t>(k0_reg.begin[2]);
        const uint32_t ce_param = ReadBE32(k0_reg.begin + 3);
        const uint32_t ce_len = ReadBE32(k0_reg.begin + 7);
        if (ncodes == 0 || ncodes > 256 ||
            static_cast<size_t>(11U) + ce_len + 1U > k0_reg.Size()) {
          return false;
        }
        const char* ce_begin = k0_reg.begin + 11;
        const char* ce_end = ce_begin + ce_len;
        const auto pool_scheme = static_cast<uint8_t>(*ce_end);
        if (pool_scheme != 0U) {
          return false;
        }
        std::array<std::string_view, 256> local_entries{};
        const char* dp = ce_end + 1;
        for (uint16_t c = 0; c < ncodes; ++c) {
          if (dp + 4 > k0_reg.end) {
            return false;
          }
          const uint32_t slen = ReadBE32(dp);
          dp += 4;
          if (dp + slen > k0_reg.end) {
            return false;
          }
          local_entries[c] = std::string_view(dp, slen);
          dp += slen;
        }
        if (!map_local_dict0(std::span<const std::string_view>(
                local_entries.data(), ncodes))) {
          return false;
        }
        if (!pax_detail::DecodeInnerI64All(ce_begin, ce_scheme, ce_param, sub_n,
                                           ce_end, k0_codes_buf.data())) {
          return false;
        }
        if (contiguous_range) {
          for (uint32_t j = 0; j < nhit; ++j) {
            const uint32_t i = r_lo + j;
            const int64_t lc = k0_codes_buf[i];
            const int64_t v1 = seg_vals[i];
            if (lc < 0 || std::cmp_greater_equal(lc, ncodes) || v1 < 0 ||
                std::cmp_greater_equal(v1, sym_span)) {
              return false;
            }
            hit_rows[j] = i;
            hit_gids[j] =
                (static_cast<uint32_t>(k0_local_to_global[lc]) * sym_span) +
                static_cast<uint32_t>(v1);
          }
        } else {
          for (uint32_t j = 0; j < nhit; ++j) {
            const uint32_t i = hit_rows[j];
            const int64_t lc = k0_codes_buf[i];
            const int64_t v1 = seg_vals[i];
            if (lc < 0 || std::cmp_greater_equal(lc, ncodes) || v1 < 0 ||
                std::cmp_greater_equal(v1, sym_span)) {
              return false;
            }
            hit_gids[j] =
                (static_cast<uint32_t>(k0_local_to_global[lc]) * sym_span) +
                static_cast<uint32_t>(v1);
          }
        }
      } else {
        return false;
      }
    }
    state->matched_rows += nhit;

    // 3. Accumulate DOUBLE aggregate (`kAlp` compressed-mantissa LLVM JIT fast
    // path, with general fallback).
    bool agg_done = false;
    uint64_t* __restrict cnt_p = state->cnt.data();
    double* __restrict sum_dp = state->sum_d.data();
    if (!alp_m_sum.empty() &&
        spec.agg_col.kind == CompressedColRef::Kind::kPaxNative) {
      uint32_t lr = 0;
      const RegionSlice* areg = c_agg.FindSub(row_base, &lr);
      if (areg != nullptr && lr == 0 && areg->rows == sub_n &&
          areg->scheme == PaxChunk::Scheme::kAlp && areg->Size() >= 4) {
        const int exp = static_cast<uint8_t>(areg->begin[0]);
        const auto backend =
            static_cast<PaxChunk::Scheme>(static_cast<uint8_t>(areg->begin[1]));
        const uint32_t nexc = ReadBE16(areg->begin + 2);
        if (exp <= 18 && nexc == 0 && backend == PaxChunk::Scheme::kBitWeave &&
            areg->Size() >= 13) {
          const char* inner = areg->begin + 4;
          const auto base = static_cast<int64_t>(ReadBE64(inner));
          const uint32_t w = static_cast<uint8_t>(inner[8]);
          const auto* pay = reinterpret_cast<const uint8_t*>(inner + 9);
          const auto pay_bytes = static_cast<size_t>(areg->end - (inner + 9));
          if (w >= 1 && w <= 56 &&
              pay_bytes >= (static_cast<size_t>(sub_n) * w + 7) / 8 &&
              AlpBitWeaveMantissaSumFitsInt64(base, w, nhit)) {
            const uint32_t safe_n = SafeBitUnpackCount(pay_bytes, sub_n, w);
            uint32_t touched_n = 0;
#ifdef TINYLAMB_HAS_LLVM
            if (auto alp_fn = GetBitWeaveAlpMantissaAggKernel(
                    w, c_agg.nulls != nullptr, nullptr)) {
              alp_fn(
                  pay, safe_n, base, hit_rows.data(), hit_gids.data(), nhit,
                  c_agg.nulls != nullptr ? (c_agg.nulls + row_base) : nullptr,
                  alp_m_sum.data(), alp_mark.data(), alp_touched.data(),
                  &touched_n, cnt_p);
              agg_done = true;
            }
#endif
            if (agg_done) {
              const double inv_scale = 1.0 / pax_detail::AlpFactorOf(exp);
              for (uint32_t ti = 0; ti < touched_n; ++ti) {
                const uint32_t gid = alp_touched[ti];
                sum_dp[gid] += static_cast<double>(alp_m_sum[gid]) * inv_scale;
                alp_m_sum[gid] = 0;
                alp_mark[gid] = 0U;
                if (!std::isfinite(sum_dp[gid])) {
                  return false;
                }
              }
            }
          }
        }
      }
    }
    if (!agg_done) {
      if (!c_agg.GatherSubValues(row_base, sub_n, hit_rows.data(), nhit,
                                 tmp_vals.data(), &seg_vals)) {
        return false;
      }
      for (uint32_t j = 0; j < nhit; ++j) {
        if (c_agg.nulls != nullptr &&
            c_agg.nulls[row_base + hit_rows[j]] != 0U) {
          continue;
        }
        double dv = 0.0;
        std::memcpy(&dv, &tmp_vals[j], sizeof(double));
        if (!std::isfinite(dv)) {
          return false;
        }
        const uint32_t gid = hit_gids[j];
        sum_dp[gid] += dv;
        if (!std::isfinite(sum_dp[gid])) {
          return false;
        }
        ++cnt_p[gid];
      }
    }

    row_base += sub_n;
  }
  return true;
}

bool PaxCompressedJit::FusedTemplateSingleKeyAggBlock(
    uint32_t row_count, const TemplateSingleKeyAggSpec& spec,
    TemplateSingleKeyAggState* state) {
  constexpr uint32_t kMaxDenseSlots = 2097152U;
  if (state == nullptr || spec.k0_has_null) {
    return false;
  }
  if (spec.agg_kind != TemplateSingleKeyAggSpec::AggKind::kCountStar &&
      spec.agg_col.has_null) {
    return false;
  }
  if (row_count == 0) {
    return true;
  }
  if (spec.has_filter && spec.filter_lo > spec.filter_hi) {
    return true;
  }

  std::array<RegionSlice, 32> k0_stack{};
  std::vector<RegionSlice> k0_overflow;
  uint32_t k0_sc = 0;
  if (!ParseRawSubRegionsZeroAlloc(spec.k0_bytes, row_count, &k0_stack,
                                   &k0_overflow, &k0_sc)) {
    return false;
  }
  const RegionSlice* k0_subs =
      k0_sc <= k0_stack.size() ? k0_stack.data() : k0_overflow.data();

  std::vector<uint8_t> nb_flt, nb_agg;
  ColSubCursor c_flt, c_agg;
  if (spec.has_filter && !c_flt.Init(&spec.filter_col, row_count, &nb_flt)) {
    return false;
  }
  if (spec.agg_kind != TemplateSingleKeyAggSpec::AggKind::kCountStar &&
      !c_agg.Init(&spec.agg_col, row_count, &nb_agg)) {
    return false;
  }

  std::array<int64_t, PaxChunk::kRowGroupSize> seg_vals{};
  std::array<int64_t, PaxChunk::kRowGroupSize> agg_scratch{};
  std::array<int64_t, PaxChunk::kRowGroupSize> tmp_vals{};
  std::array<uint32_t, PaxChunk::kRowGroupSize> hit_rows{};
  std::array<uint32_t, PaxChunk::kRowGroupSize> hit_gids{};
  std::vector<int64_t> alp_m_sum;
  std::vector<uint32_t> alp_touched;
  std::vector<uint8_t> alp_mark;

  const bool is_double_agg =
      (spec.agg_kind == TemplateSingleKeyAggSpec::AggKind::kSumDouble ||
       spec.agg_kind == TemplateSingleKeyAggSpec::AggKind::kAvgDouble);
  if (is_double_agg && !state->cnt.empty() && state->cnt.size() <= 65536) {
    alp_m_sum.assign(state->cnt.size(), 0);
    alp_mark.assign(state->cnt.size(), 0U);
    alp_touched.resize(state->cnt.size());
  }

  uint32_t row_base = 0;
  for (uint32_t si = 0; si < k0_sc; ++si) {
    const RegionSlice& k0_reg = k0_subs[si];
    const uint32_t sub_n = k0_reg.rows;
    if (k0_reg.scheme != PaxChunk::Scheme::kTemplate &&
        k0_reg.scheme != PaxChunk::Scheme::kDStream) {
      return false;
    }

    uint32_t nhit = 0;
    bool contiguous_range = false;
    uint32_t r_lo = 0;
    if (!spec.has_filter) {
      contiguous_range = true;
      nhit = sub_n;
    } else {
      bool handled_fast = false;
      if (spec.filter_col.kind == CompressedColRef::Kind::kPaxNative &&
          c_flt.nulls == nullptr) {
        uint32_t lr = 0;
        const RegionSlice* freg = c_flt.FindSub(row_base, &lr);
        if (freg != nullptr && lr == 0 && freg->rows == sub_n &&
            freg->scheme == PaxChunk::Scheme::kArith && freg->param == 0 &&
            freg->Size() >= 23) {
          const auto a = static_cast<int64_t>(ReadBE64(freg->begin));
          const auto d = static_cast<int64_t>(ReadBE64(freg->begin + 8));
          const uint32_t nexc = ReadBE16(freg->begin + 21);
          if (nexc == 0 && d > 0) {
            const __int128_t sub_n128 = sub_n;
            const __int128_t last_v = static_cast<__int128_t>(a) +
                                      (static_cast<__int128_t>(sub_n - 1U) *
                                       static_cast<__int128_t>(d));
            if (last_v < spec.filter_lo || a > spec.filter_hi) {
              row_base += sub_n;
              continue;
            }
            const __int128_t lo_num =
                static_cast<__int128_t>(spec.filter_lo) - a;
            if (lo_num <= 0) {
              r_lo = 0U;
            } else {
              const __int128_t lo_idx = (lo_num + d - 1) / d;
              r_lo =
                  (lo_idx >= sub_n128) ? sub_n : static_cast<uint32_t>(lo_idx);
            }
            const __int128_t hi_num =
                static_cast<__int128_t>(spec.filter_hi) - a;
            const uint32_t r_hi = [&]() -> uint32_t {
              if (hi_num < 0) {
                return 0U;
              }
              const __int128_t hi_idx = (hi_num / d) + 1;
              return (hi_idx >= sub_n128) ? sub_n
                                          : static_cast<uint32_t>(hi_idx);
            }();
            if (r_lo >= r_hi) {
              row_base += sub_n;
              continue;
            }
            contiguous_range = true;
            nhit = r_hi - r_lo;
            handled_fast = true;
          }
        }
      }
      if (!handled_fast) {
        for (uint32_t i = 0; i < sub_n; ++i) {
          hit_rows[i] = i;
        }
        if (!c_flt.GatherSubValues(row_base, sub_n, hit_rows.data(), sub_n,
                                   tmp_vals.data(), &agg_scratch)) {
          return false;
        }
        nhit = 0;
        for (uint32_t i = 0; i < sub_n; ++i) {
          if (c_flt.nulls != nullptr && c_flt.nulls[row_base + i] != 0U) {
            continue;
          }
          const int64_t v = tmp_vals[i];
          if (v >= spec.filter_lo && v <= spec.filter_hi) {
            hit_rows[nhit++] = i;
          }
        }
        if (nhit == 0) {
          row_base += sub_n;
          continue;
        }
      }
    }

    if (k0_reg.scheme == PaxChunk::Scheme::kTemplate) {
      pax_detail::TemplateRegion tr;
      if (!pax_detail::ParseTemplateRegion(k0_reg.begin, sub_n, k0_reg.param,
                                           k0_reg.end, &tr) ||
          tr.nseg != 1 || tr.nexc != 0 || tr.widths[0] > 6) {
        return false;
      }
      const std::string_view cur_lit0(tr.lit[0], tr.lit_len[0]);
      const std::string_view cur_lit1(tr.lit[1], tr.lit_len[1]);
      if (!state->skeleton_initialized) {
        state->lit0.assign(cur_lit0);
        state->lit1.assign(cur_lit1);
        state->width = tr.widths[0];
        state->skeleton_initialized = true;
      } else if (tr.widths[0] != state->width || cur_lit0 != state->lit0 ||
                 cur_lit1 != state->lit1) {
        return false;
      }

      if (!pax_detail::DecodeInnerI64All(
              tr.seg[0], static_cast<uint8_t>(tr.seg_scheme[0]),
              tr.seg_param[0], sub_n, tr.seg_end[0], seg_vals.data())) {
        return false;
      }
    } else {
      // `kDStream` (scheme 65): lift prefix + decimal digit parsing directly
      // onto the 1-byte symbol table so `"page-5972"` maps straight to `5972`
      // without materializing strings!
      pax_detail::DStreamRegion ds;
      if (!pax_detail::ParseDStreamRegion(k0_reg.begin, sub_n, k0_reg.param,
                                          k0_reg.end, &ds) ||
          ds.nsym == 0) {
        return false;
      }
      const char* sp = ds.stream;
      const char* const send = ds.stream + ds.stream_len;
      const char* ep = ds.exc;
      const bool no_exc = (ds.nexc == 0);
      if (!state->skeleton_initialized) {
        // Peek row 0 to discover canonical `<lit0><digits>` skeleton.
        std::string row0;
        const bool r0_conforms = no_exc || ((ds.bmp[0] >> 7U) & 1U) != 0U;
        if (!r0_conforms) {
          if (static_cast<size_t>(k0_reg.end - ep) < 4) {
            return false;
          }
          const uint32_t elen = ReadBE32(ep);
          if (std::cmp_less(k0_reg.end - (ep + 4), elen)) {
            return false;
          }
          row0.assign(ep + 4, elen);
        } else {
          if (sp >= send) {
            return false;
          }
          const uint32_t clen = static_cast<uint8_t>(*sp);
          if (std::cmp_less(send - (sp + 1), clen)) {
            return false;
          }
          const char* codes0 = sp + 1;
          for (uint32_t k = 0; k < clen; ++k) {
            const auto c = static_cast<uint8_t>(codes0[k]);
            if (c != 0) {
              if (c > ds.nsym) {
                return false;
              }
              row0.append(ds.sym[c - 1], ds.sym_len[c - 1]);
            } else {
              if (k + 1 >= clen) {
                return false;
              }
              row0.push_back(codes0[++k]);
            }
          }
        }
        size_t cut = row0.size();
        while (cut > 0 && row0[cut - 1] >= '0' && row0[cut - 1] <= '9') {
          --cut;
        }
        if (cut == 0 || cut == row0.size()) {
          return false;
        }
        state->lit0.assign(row0.data(), cut);
        state->lit1.clear();
        state->width = 0;
        state->skeleton_initialized = true;
      } else if (state->width != 0 || !state->lit1.empty() ||
                 state->lit0.empty()) {
        return false;
      }

      const std::string_view lit0(state->lit0);
      // Classify each symbol 1..ds.nsym once per sub-region.
      enum SymKind : uint8_t { kOther = 0, kDigits = 1, kPrefDigits = 2 };
      std::array<uint8_t, 256> sym_kind{};
      std::array<uint32_t, 256> sym_val{};
      std::array<uint32_t, 256> sym_pow10{};
      std::array<uint8_t, 256> sym_dlen{};
      std::array<char, 256> sym_first_d{};
      for (uint32_t c = 1; c <= ds.nsym; ++c) {
        const std::string_view sv(ds.sym[c - 1], ds.sym_len[c - 1]);
        if (sv.empty()) {
          continue;
        }
        auto parse_all_digits = [&](std::string_view dsv, uint32_t* out_v,
                                    uint32_t* out_p10) -> bool {
          if (dsv.size() > 7) {
            return false;
          }
          uint32_t v = 0;
          uint32_t p10 = 1;
          for (char ch : dsv) {
            if (ch < '0' || ch > '9') {
              return false;
            }
            v = (v * 10U) + static_cast<uint32_t>(ch - '0');
            p10 *= 10U;
          }
          *out_v = v;
          *out_p10 = p10;
          return true;
        };
        uint32_t v = 0;
        uint32_t p10 = 1;
        if (sv.size() >= lit0.size() &&
            std::memcmp(sv.data(), lit0.data(), lit0.size()) == 0) {
          const std::string_view rem = sv.substr(lit0.size());
          if (rem.empty()) {
            sym_kind[c] = kPrefDigits;
            sym_val[c] = 0;
            sym_pow10[c] = 1;
            sym_dlen[c] = 0;
            sym_first_d[c] = 0;
          } else if (parse_all_digits(rem, &v, &p10)) {
            sym_kind[c] = kPrefDigits;
            sym_val[c] = v;
            sym_pow10[c] = p10;
            sym_dlen[c] = static_cast<uint8_t>(rem.size());
            sym_first_d[c] = rem[0];
          }
        } else if (parse_all_digits(sv, &v, &p10)) {
          sym_kind[c] = kDigits;
          sym_val[c] = v;
          sym_pow10[c] = p10;
          sym_dlen[c] = static_cast<uint8_t>(sv.size());
          sym_first_d[c] = sv[0];
        }
      }

      for (uint32_t i = 0; i < sub_n; ++i) {
        const bool conforms =
            no_exc || (((ds.bmp[i >> 3] >> (7U - (i & 7U))) & 1U) != 0U);
        if (!conforms) {
          if (static_cast<size_t>(k0_reg.end - ep) < 4) {
            return false;
          }
          const uint32_t elen = ReadBE32(ep);
          const char* estr = ep + 4;
          if (std::cmp_less(k0_reg.end - estr, elen)) {
            return false;
          }
          ep += 4 + elen;
          if (elen <= lit0.size() ||
              std::memcmp(estr, lit0.data(), lit0.size()) != 0) {
            return false;
          }
          const char* dp = estr + lit0.size();
          const size_t dlen = elen - lit0.size();
          if (dlen > 7 || (dlen > 1 && dp[0] == '0')) {
            return false;
          }
          uint64_t val = 0;
          for (size_t di = 0; di < dlen; ++di) {
            if (dp[di] < '0' || dp[di] > '9') {
              return false;
            }
            val = (val * 10ULL) + static_cast<uint64_t>(dp[di] - '0');
          }
          if (val >= kMaxDenseSlots) {
            return false;
          }
          seg_vals[i] = static_cast<int64_t>(val);
          continue;
        }
        if (sp >= send) {
          return false;
        }
        const uint32_t clen = static_cast<uint8_t>(*sp++);
        if (clen == 0 || std::cmp_less(send - sp, clen)) {
          return false;
        }
        const char* codes = sp;
        sp += clen;

        uint64_t val = 0;
        uint32_t dlen = 0;
        char first_d = 0;
        uint32_t k = 0;
        const auto c0 = static_cast<uint8_t>(codes[0]);
        if (c0 != 0 && c0 <= ds.nsym && sym_kind[c0] == kPrefDigits) {
          val = sym_val[c0];
          dlen = sym_dlen[c0];
          first_d = sym_first_d[c0];
          k = 1;
        } else {
          // Match `lit0` across multiple symbols / raw escape bytes.
          size_t matched = 0;
          while (matched < lit0.size()) {
            if (k >= clen) {
              return false;
            }
            const auto c = static_cast<uint8_t>(codes[k++]);
            if (c != 0) {
              if (c > ds.nsym) {
                return false;
              }
              const std::string_view sv(ds.sym[c - 1], ds.sym_len[c - 1]);
              const size_t need = lit0.size() - matched;
              if (sv.size() <= need) {
                if (std::memcmp(sv.data(), lit0.data() + matched, sv.size()) !=
                    0) {
                  return false;
                }
                matched += sv.size();
              } else {
                if (std::memcmp(sv.data(), lit0.data() + matched, need) != 0) {
                  return false;
                }
                matched = lit0.size();
                const std::string_view rem = sv.substr(need);
                for (char ch : rem) {
                  if (ch < '0' || ch > '9') {
                    return false;
                  }
                  if (dlen == 0) {
                    first_d = ch;
                  }
                  val = (val * 10ULL) + static_cast<uint64_t>(ch - '0');
                  ++dlen;
                }
              }
            } else {
              if (k >= clen) {
                return false;
              }
              const char ch = codes[k++];
              if (ch != lit0[matched]) {
                return false;
              }
              ++matched;
            }
          }
        }
        while (k < clen) {
          const auto c = static_cast<uint8_t>(codes[k++]);
          if (c != 0) {
            if (c > ds.nsym || sym_kind[c] != kDigits) {
              return false;
            }
            if (dlen == 0) {
              first_d = sym_first_d[c];
            }
            val = (val * static_cast<uint64_t>(sym_pow10[c])) +
                  static_cast<uint64_t>(sym_val[c]);
            dlen += sym_dlen[c];
          } else {
            if (k >= clen) {
              return false;
            }
            const char ch = codes[k++];
            if (ch < '0' || ch > '9') {
              return false;
            }
            if (dlen == 0) {
              first_d = ch;
            }
            val = (val * 10ULL) + static_cast<uint64_t>(ch - '0');
            ++dlen;
          }
          if (val >= kMaxDenseSlots) {
            return false;
          }
        }
        if (dlen == 0 || (first_d == '0' && dlen > 1) ||
            val >= kMaxDenseSlots) {
          return false;
        }
        seg_vals[i] = static_cast<int64_t>(val);
      }
    }

    uint32_t sub_max_v = 0;
    if (contiguous_range) {
      for (uint32_t j = 0; j < nhit; ++j) {
        const uint32_t i = r_lo + j;
        const int64_t v = seg_vals[i];
        if (v < 0 || std::cmp_greater_equal(v, kMaxDenseSlots)) {
          return false;
        }
        const auto vu = static_cast<uint32_t>(v);
        sub_max_v = std::max(sub_max_v, vu);
        hit_rows[j] = i;
        hit_gids[j] = vu;
      }
    } else {
      for (uint32_t j = 0; j < nhit; ++j) {
        const int64_t v = seg_vals[hit_rows[j]];
        if (v < 0 || std::cmp_greater_equal(v, kMaxDenseSlots)) {
          return false;
        }
        const auto vu = static_cast<uint32_t>(v);
        sub_max_v = std::max(sub_max_v, vu);
        hit_gids[j] = vu;
      }
    }
    if (static_cast<size_t>(sub_max_v) + 1U > state->cnt.size()) {
      const size_t new_sz = static_cast<size_t>(sub_max_v) + 1U;
      state->cnt.resize(new_sz, 0ULL);
      if (spec.agg_kind == TemplateSingleKeyAggSpec::AggKind::kSumInt64) {
        state->sum_i64.resize(new_sz, 0LL);
      } else if (is_double_agg) {
        state->sum_d.resize(new_sz, 0.0);
        if (new_sz <= 65536) {
          alp_m_sum.resize(new_sz, 0);
          alp_mark.resize(new_sz, 0U);
          alp_touched.resize(new_sz);
        } else {
          alp_m_sum.clear();
          alp_mark.clear();
          alp_touched.clear();
        }
      }
    }
    state->matched_rows += nhit;

    uint64_t* __restrict cnt_p = state->cnt.data();
    if (spec.agg_kind == TemplateSingleKeyAggSpec::AggKind::kCountStar) {
      for (uint32_t j = 0; j < nhit; ++j) {
        ++cnt_p[hit_gids[j]];
      }
    } else if (spec.agg_kind == TemplateSingleKeyAggSpec::AggKind::kSumInt64) {
      if (!c_agg.GatherSubValues(row_base, sub_n, hit_rows.data(), nhit,
                                 tmp_vals.data(), &agg_scratch)) {
        return false;
      }
      int64_t* __restrict sum_ip = state->sum_i64.data();
      for (uint32_t j = 0; j < nhit; ++j) {
        const uint32_t gid = hit_gids[j];
        if (__builtin_add_overflow(sum_ip[gid], tmp_vals[j], &sum_ip[gid])) {
          return false;
        }
        ++cnt_p[gid];
      }
    } else {
      bool agg_done = false;
      double* __restrict sum_dp = state->sum_d.data();
      if (!alp_m_sum.empty() &&
          spec.agg_col.kind == CompressedColRef::Kind::kPaxNative) {
        uint32_t lr = 0;
        const RegionSlice* areg = c_agg.FindSub(row_base, &lr);
        if (areg != nullptr && lr == 0 && areg->rows == sub_n &&
            areg->scheme == PaxChunk::Scheme::kAlp && areg->Size() >= 4) {
          const int exp = static_cast<uint8_t>(areg->begin[0]);
          const auto backend = static_cast<PaxChunk::Scheme>(
              static_cast<uint8_t>(areg->begin[1]));
          const uint32_t nexc = ReadBE16(areg->begin + 2);
          if (exp <= 18 && nexc == 0 &&
              backend == PaxChunk::Scheme::kBitWeave && areg->Size() >= 13) {
            const char* inner = areg->begin + 4;
            const auto base = static_cast<int64_t>(ReadBE64(inner));
            const uint32_t w = static_cast<uint8_t>(inner[8]);
            const auto* pay = reinterpret_cast<const uint8_t*>(inner + 9);
            const auto pay_bytes = static_cast<size_t>(areg->end - (inner + 9));
            if (w >= 1 && w <= 56 &&
                pay_bytes >= (static_cast<size_t>(sub_n) * w + 7) / 8 &&
                AlpBitWeaveMantissaSumFitsInt64(base, w, nhit)) {
              const uint32_t safe_n = SafeBitUnpackCount(pay_bytes, sub_n, w);
              uint32_t touched_n = 0;
#ifdef TINYLAMB_HAS_LLVM
              if (auto alp_fn =
                      GetBitWeaveAlpMantissaAggKernel(w, false, nullptr)) {
                alp_fn(pay, safe_n, base, hit_rows.data(), hit_gids.data(),
                       nhit, nullptr, alp_m_sum.data(), alp_mark.data(),
                       alp_touched.data(), &touched_n, cnt_p);
                agg_done = true;
              }
#endif
              if (agg_done) {
                const double inv_scale = 1.0 / pax_detail::AlpFactorOf(exp);
                for (uint32_t ti = 0; ti < touched_n; ++ti) {
                  const uint32_t gid = alp_touched[ti];
                  sum_dp[gid] +=
                      static_cast<double>(alp_m_sum[gid]) * inv_scale;
                  alp_m_sum[gid] = 0;
                  alp_mark[gid] = 0U;
                  if (!std::isfinite(sum_dp[gid])) {
                    return false;
                  }
                }
              }
            }
          }
        }
      }
      if (!agg_done) {
        if (!c_agg.GatherSubValues(row_base, sub_n, hit_rows.data(), nhit,
                                   tmp_vals.data(), &agg_scratch)) {
          return false;
        }
        for (uint32_t j = 0; j < nhit; ++j) {
          double dv = 0.0;
          std::memcpy(&dv, &tmp_vals[j], sizeof(double));
          if (!std::isfinite(dv)) {
            return false;
          }
          const uint32_t gid = hit_gids[j];
          sum_dp[gid] += dv;
          if (!std::isfinite(sum_dp[gid])) {
            return false;
          }
          ++cnt_p[gid];
        }
      }
    }

    row_base += sub_n;
  }
  return true;
}

namespace {

struct DictDisjRuntimeScalars {
  std::array<uint32_t, PaxCompressedJit::DictDisjScalarAggSpec::kMaxBranches>
      param{};
  std::array<uint32_t, PaxCompressedJit::DictDisjScalarAggSpec::kMaxBranches>
      null_code{};
  int64_t val_base{0};
  const int64_t* val_dict{nullptr};
  uint32_t val_dict_size{0};
};

#ifdef TINYLAMB_HAS_LLVM

using DictDisjKernelFn = void (*)(
    uint32_t n, const uint8_t* b0_codes, const uint8_t* b0_nulls,
    const uint64_t* b0_bits, const uint8_t* b1_codes, const uint8_t* b1_nulls,
    const uint64_t* b1_bits, const uint8_t* b2_codes, const uint8_t* b2_nulls,
    const uint64_t* b2_bits, const uint8_t* b3_codes, const uint8_t* b3_nulls,
    const uint64_t* b3_bits, const uint8_t* val_ptr, const uint8_t* val_nulls,
    const DictDisjRuntimeScalars* scalars, uint64_t* out_words);

struct DictDisjBranchKey {
  uint8_t match_kind{0};
  uint8_t code_bytes{1};
  uint8_t has_null_bitmap{0};
  uint8_t has_null_code{0};
  // For kBitset: 1..4 when dict_size <= 256 (preloaded into i64 registers,
  // zero memory loads in the hot loop so LLVM emits NEON SIMD); 0 otherwise.
  uint8_t bitset_words{0};

  auto operator<=>(const DictDisjBranchKey&) const = default;
};

struct DictDisjKernelKey {
  uint8_t num_branches{0};
  std::array<DictDisjBranchKey,
             PaxCompressedJit::DictDisjScalarAggSpec::kMaxBranches>
      branches{};
  uint8_t val_encoding{0};
  uint8_t val_has_null{0};
  uint8_t sum_needs_i128{0};
  uint8_t val_dict_full{0};

  auto operator<=>(const DictDisjKernelKey&) const = default;
};

struct DictDisjKernelKeyHash {
  size_t operator()(const DictDisjKernelKey& k) const noexcept {
    size_t h = 1469598103934665603ULL;
    auto mix = [&](uint8_t v) noexcept {
      h ^= static_cast<size_t>(v);
      h *= 1099511628211ULL;
    };
    mix(k.num_branches);
    for (const auto& br : k.branches) {
      mix(br.match_kind);
      mix(br.code_bytes);
      mix(br.has_null_bitmap);
      mix(br.has_null_code);
      mix(br.bitset_words);
    }
    mix(k.val_encoding);
    mix(k.val_has_null);
    mix(k.sum_needs_i128);
    mix(k.val_dict_full);
    return h;
  }
};

KernelLease<DictDisjKernelFn> GetDictDisjScalarAggKernel(
    const DictDisjKernelKey& key) {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto& cache =
      *new jit_detail::SingleflightJitCache<DictDisjKernelKey, KernelOwnerPtr,
                                            DictDisjKernelKeyHash>(
          256, 8ULL * 1024 * 1024);
  auto owner = cache.GetOrCompile(
      key,
      [&key]() -> KernelOwnerPtr {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_dict_disj_scalar", *ctx);
        llvm::IRBuilder<> b(*ctx);
        llvm::Type* void_ty = b.getVoidTy();
        llvm::Type* i1 = b.getInt1Ty();
        llvm::Type* i8 = b.getInt8Ty();
        llvm::Type* i16 = b.getInt16Ty();
        llvm::Type* i32 = b.getInt32Ty();
        llvm::Type* i64 = b.getInt64Ty();
        llvm::Type* i128 = b.getInt128Ty();
        llvm::Type* ptr_ty = llvm::PointerType::getUnqual(*ctx);

        // Args:
        //   0: i32 n
        //   1..12: for b in 0..3: (b_codes, b_nulls, b_bits)
        //   13: val_ptr, 14: val_nulls, 15: scalars_ptr, 16: out_words
        std::vector<llvm::Type*> arg_tys;
        arg_tys.reserve(17);
        arg_tys.push_back(i32);
        for (size_t i = 0; i < 16; ++i) {
          arg_tys.push_back(ptr_ty);
        }
        auto* fn_ty = llvm::FunctionType::get(void_ty, arg_tys, false);
        auto* fn =
            llvm::Function::Create(fn_ty, llvm::Function::ExternalLinkage,
                                   "dict_disj_scalar_agg", mod.get());
        for (unsigned a = 1; a <= 15; ++a) {
          fn->addParamAttr(a, llvm::Attribute::NoAlias);
          fn->addParamAttr(a, llvm::Attribute::ReadOnly);
        }
        fn->addParamAttr(16, llvm::Attribute::NoAlias);
        fn->addParamAttr(16, llvm::Attribute::WriteOnly);

        llvm::BasicBlock* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        llvm::BasicBlock* loop_bb = llvm::BasicBlock::Create(*ctx, "loop", fn);
        llvm::BasicBlock* exit_bb = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        llvm::Value* n64 = b.CreateZExt(fn->getArg(0), i64);
        llvm::Value* scalars_ptr = fn->getArg(15);
        llvm::Value* out_ptr = fn->getArg(16);

        // Preload loop-invariant scalars and small bitset words (<= 256
        // entries) into registers so the hot loop stays gather-free and
        // NEON-vectorizable.
        std::array<llvm::Value*, 4> param_vals{};
        std::array<llvm::Value*, 4> null_code_vals{};
        std::array<std::array<llvm::Value*, 4>, 4> preloaded_bits{};
        bool has_gather = false;
        for (uint32_t bi = 0; bi < key.num_branches; ++bi) {
          llvm::Value* p_gep = b.CreateConstInBoundsGEP1_64(
              i32, scalars_ptr, static_cast<int64_t>(bi));
          param_vals[bi] = b.CreateLoad(i32, p_gep);
          if (key.branches[bi].has_null_code != 0) {
            llvm::Value* nc_gep = b.CreateConstInBoundsGEP1_64(
                i32, scalars_ptr, static_cast<int64_t>(4 + bi));
            null_code_vals[bi] = b.CreateLoad(i32, nc_gep);
          }
          const auto& bk = key.branches[bi];
          if (bk.match_kind ==
              static_cast<uint8_t>(
                  PaxCompressedJit::DictDisjBranchRef::MatchKind::kBitset)) {
            if (bk.bitset_words >= 1 && bk.bitset_words <= 4) {
              llvm::Value* bits_ptr = fn->getArg(3 + (bi * 3));
              for (uint8_t wi = 0; wi < bk.bitset_words; ++wi) {
                preloaded_bits[bi][wi] = b.CreateLoad(
                    i64, b.CreateConstInBoundsGEP1_64(i64, bits_ptr, wi));
              }
            } else {
              has_gather = true;
            }
          }
        }
        const auto val_enc =
            static_cast<PaxCompressedJit::DictDisjScalarAggSpec::ValEncoding>(
                key.val_encoding);
        const bool need_val =
            val_enc !=
            PaxCompressedJit::DictDisjScalarAggSpec::ValEncoding::kNone;
        const bool need_base =
            val_enc ==
                PaxCompressedJit::DictDisjScalarAggSpec::ValEncoding::kForU8 ||
            val_enc ==
                PaxCompressedJit::DictDisjScalarAggSpec::ValEncoding::kForU16 ||
            val_enc ==
                PaxCompressedJit::DictDisjScalarAggSpec::ValEncoding::kForU32 ||
            val_enc ==
                PaxCompressedJit::DictDisjScalarAggSpec::ValEncoding::kConstI64;
        llvm::Value* val_base = nullptr;
        if (need_base) {
          // offsetof(DictDisjRuntimeScalars, val_base) == 32 bytes (8 *
          // uint32_t).
          llvm::Value* vb_gep =
              b.CreateConstInBoundsGEP1_64(i8, scalars_ptr, 32);
          val_base = b.CreateLoad(i64, vb_gep);
        }
        llvm::Value* val_dict_ptr = nullptr;
        llvm::Value* val_dict_size = nullptr;
        if (val_enc == PaxCompressedJit::DictDisjScalarAggSpec::ValEncoding::
                           kNarrowDictI64) {
          static_assert(offsetof(DictDisjRuntimeScalars, val_dict) == 40);
          static_assert(offsetof(DictDisjRuntimeScalars, val_dict_size) == 48);
          val_dict_ptr = b.CreateLoad(
              ptr_ty, b.CreateConstInBoundsGEP1_64(i8, scalars_ptr, 40));
          if (key.val_dict_full == 0) {
            val_dict_size = b.CreateLoad(
                i32, b.CreateConstInBoundsGEP1_64(i8, scalars_ptr, 48));
          }
          has_gather = true;
        }

        llvm::Type* sum_ty = (key.sum_needs_i128 != 0) ? i128 : i64;
        llvm::Value* zero_i64 = b.getInt64(0);
        llvm::Value* zero_sum = llvm::ConstantInt::get(sum_ty, 0);
        llvm::Value* empty_cond = b.CreateICmpEQ(n64, zero_i64);
        b.CreateCondBr(empty_cond, exit_bb, loop_bb);

        // Branchless hot loop.
        b.SetInsertPoint(loop_bb);
        llvm::PHINode* idx = b.CreatePHI(i64, 2, "i");
        llvm::PHINode* cnt_phi = b.CreatePHI(i64, 2, "cnt");
        llvm::PHINode* vcnt_phi = (need_val && key.val_has_null != 0)
                                      ? b.CreatePHI(i64, 2, "vcnt")
                                      : nullptr;
        llvm::PHINode* sum_phi =
            need_val ? b.CreatePHI(sum_ty, 2, "sum") : nullptr;

        idx->addIncoming(zero_i64, entry);
        cnt_phi->addIncoming(zero_i64, entry);
        if (vcnt_phi != nullptr) {
          vcnt_phi->addIncoming(zero_i64, entry);
        }
        if (sum_phi != nullptr) {
          sum_phi->addIncoming(zero_sum, entry);
        }

        llvm::Value* any_hit = nullptr;
        for (uint32_t bi = 0; bi < key.num_branches; ++bi) {
          const DictDisjBranchKey& bk = key.branches[bi];
          llvm::Value* codes_ptr = fn->getArg(1 + (bi * 3));
          llvm::Value* nulls_ptr = fn->getArg(2 + (bi * 3));
          llvm::Value* bits_ptr = fn->getArg(3 + (bi * 3));

          llvm::Value* code32 = nullptr;
          if (bk.code_bytes == 1) {
            llvm::Value* gep = b.CreateInBoundsGEP(i8, codes_ptr, idx);
            code32 = b.CreateZExt(b.CreateLoad(i8, gep), i32);
          } else if (bk.code_bytes == 2) {
            llvm::Value* gep = b.CreateInBoundsGEP(i16, codes_ptr, idx);
            code32 = b.CreateZExt(b.CreateLoad(i16, gep), i32);
          } else {
            llvm::Value* gep = b.CreateInBoundsGEP(i32, codes_ptr, idx);
            code32 = b.CreateLoad(i32, gep);
          }

          llvm::Value* br_hit = nullptr;
          if (bk.match_kind ==
              static_cast<uint8_t>(
                  PaxCompressedJit::DictDisjBranchRef::MatchKind::kEqCode)) {
            br_hit = b.CreateICmpEQ(code32, param_vals[bi]);
          } else if (bk.bitset_words >= 1 && bk.bitset_words <= 4) {
            // kBitset (dict_size <= 256): register-resident word select +
            // shift, zero memory loads inside the loop (NEON-vectorizable).
            llvm::Value* in_bounds = b.CreateICmpULT(code32, param_vals[bi]);
            llvm::Value* word = preloaded_bits[bi][0];
            if (bk.bitset_words == 2) {
              llvm::Value* w_idx = b.CreateLShr(code32, b.getInt32(6));
              word =
                  b.CreateSelect(b.CreateICmpNE(w_idx, b.getInt32(0)),
                                 preloaded_bits[bi][1], preloaded_bits[bi][0]);
            } else if (bk.bitset_words == 3) {
              llvm::Value* w_idx = b.CreateLShr(code32, b.getInt32(6));
              llvm::Value* w01 =
                  b.CreateSelect(b.CreateICmpEQ(w_idx, b.getInt32(1)),
                                 preloaded_bits[bi][1], preloaded_bits[bi][0]);
              word = b.CreateSelect(b.CreateICmpEQ(w_idx, b.getInt32(2)),
                                    preloaded_bits[bi][2], w01);
            } else if (bk.bitset_words == 4) {
              llvm::Value* w_idx = b.CreateLShr(code32, b.getInt32(6));
              llvm::Value* b0 = b.CreateTrunc(w_idx, i1);
              llvm::Value* b1 =
                  b.CreateTrunc(b.CreateLShr(w_idx, b.getInt32(1)), i1);
              llvm::Value* w01 = b.CreateSelect(b0, preloaded_bits[bi][1],
                                                preloaded_bits[bi][0]);
              llvm::Value* w23 = b.CreateSelect(b0, preloaded_bits[bi][3],
                                                preloaded_bits[bi][2]);
              word = b.CreateSelect(b1, w23, w01);
            }
            llvm::Value* bit_pos =
                b.CreateZExt(b.CreateAnd(code32, b.getInt32(63)), i64);
            llvm::Value* shifted = b.CreateLShr(word, bit_pos);
            llvm::Value* bit_set = b.CreateTrunc(shifted, i1);
            br_hit = b.CreateAnd(in_bounds, bit_set);
          } else {
            // kBitset (dict_size > 256): branchless bounds-clamped bit test.
            llvm::Value* in_bounds = b.CreateICmpULT(code32, param_vals[bi]);
            llvm::Value* safe_code =
                b.CreateSelect(in_bounds, code32, b.getInt32(0));
            llvm::Value* safe64 = b.CreateZExt(safe_code, i64);
            llvm::Value* w_idx = b.CreateLShr(safe64, b.getInt64(6));
            llvm::Value* word =
                b.CreateLoad(i64, b.CreateInBoundsGEP(i64, bits_ptr, w_idx));
            llvm::Value* bit_pos = b.CreateAnd(safe64, b.getInt64(63));
            llvm::Value* shifted = b.CreateLShr(word, bit_pos);
            llvm::Value* bit_set = b.CreateTrunc(shifted, i1);
            br_hit = b.CreateAnd(in_bounds, bit_set);
          }

          if (bk.has_null_code != 0) {
            llvm::Value* not_null_code =
                b.CreateICmpNE(code32, null_code_vals[bi]);
            br_hit = b.CreateAnd(br_hit, not_null_code);
          }
          if (bk.has_null_bitmap != 0) {
            llvm::Value* nb =
                b.CreateLoad(i8, b.CreateInBoundsGEP(i8, nulls_ptr, idx));
            llvm::Value* not_null = b.CreateICmpEQ(nb, b.getInt8(0));
            br_hit = b.CreateAnd(br_hit, not_null);
          }

          any_hit = (any_hit == nullptr) ? br_hit : b.CreateOr(any_hit, br_hit);
        }

        llvm::Value* next_cnt =
            b.CreateAdd(cnt_phi, b.CreateZExt(any_hit, i64));
        llvm::Value* next_vcnt = nullptr;
        llvm::Value* next_sum = nullptr;
        if (need_val) {
          llvm::Value* val_hit = any_hit;
          if (key.val_has_null != 0) {
            llvm::Value* vnb =
                b.CreateLoad(i8, b.CreateInBoundsGEP(i8, fn->getArg(14), idx));
            llvm::Value* v_ok = b.CreateICmpEQ(vnb, b.getInt8(0));
            val_hit = b.CreateAnd(any_hit, v_ok);
            next_vcnt = b.CreateAdd(vcnt_phi, b.CreateZExt(val_hit, i64));
          }

          llvm::Value* val_ptr = fn->getArg(13);
          llvm::Value* v64 = nullptr;
          switch (val_enc) {
            case PaxCompressedJit::DictDisjScalarAggSpec::ValEncoding::kFlatI64:
              v64 = b.CreateLoad(i64, b.CreateInBoundsGEP(i64, val_ptr, idx));
              break;
            case PaxCompressedJit::DictDisjScalarAggSpec::ValEncoding::kForU8: {
              llvm::Value* d = b.CreateZExt(
                  b.CreateLoad(i8, b.CreateInBoundsGEP(i8, val_ptr, idx)), i64);
              v64 = b.CreateAdd(val_base, d);
              break;
            }
            case PaxCompressedJit::DictDisjScalarAggSpec::ValEncoding::
                kForU16: {
              llvm::Value* d = b.CreateZExt(
                  b.CreateLoad(i16, b.CreateInBoundsGEP(i16, val_ptr, idx)),
                  i64);
              v64 = b.CreateAdd(val_base, d);
              break;
            }
            case PaxCompressedJit::DictDisjScalarAggSpec::ValEncoding::
                kForU32: {
              llvm::Value* d = b.CreateZExt(
                  b.CreateLoad(i32, b.CreateInBoundsGEP(i32, val_ptr, idx)),
                  i64);
              v64 = b.CreateAdd(val_base, d);
              break;
            }
            case PaxCompressedJit::DictDisjScalarAggSpec::ValEncoding::
                kConstI64:
              v64 = val_base;
              break;
            case PaxCompressedJit::DictDisjScalarAggSpec::ValEncoding::
                kNarrowDictI64: {
              llvm::Value* vc = b.CreateZExt(
                  b.CreateLoad(i8, b.CreateInBoundsGEP(i8, val_ptr, idx)), i32);
              llvm::Value* vc_idx = vc;
              if (key.val_dict_full == 0) {
                llvm::Value* vc_ok = b.CreateICmpULT(vc, val_dict_size);
                vc_idx = b.CreateSelect(vc_ok, vc, b.getInt32(0));
              }
              v64 = b.CreateLoad(
                  i64, b.CreateInBoundsGEP(i64, val_dict_ptr,
                                           b.CreateZExt(vc_idx, i64)));
              break;
            }
            case PaxCompressedJit::DictDisjScalarAggSpec::ValEncoding::kNone:
              v64 = zero_i64;
              break;
          }

          llvm::Value* v_acc =
              (key.sum_needs_i128 != 0) ? b.CreateSExt(v64, i128) : v64;
          llvm::Value* addend = b.CreateSelect(val_hit, v_acc, zero_sum);
          next_sum = b.CreateAdd(sum_phi, addend);
        }

        llvm::Value* next_i = b.CreateAdd(idx, b.getInt64(1));
        idx->addIncoming(next_i, loop_bb);
        cnt_phi->addIncoming(next_cnt, loop_bb);
        if (vcnt_phi != nullptr) {
          vcnt_phi->addIncoming(next_vcnt, loop_bb);
        }
        if (sum_phi != nullptr) {
          sum_phi->addIncoming(next_sum, loop_bb);
        }
        llvm::Value* cont = b.CreateICmpULT(next_i, n64);
        llvm::BranchInst* loop_br = b.CreateCondBr(cont, loop_bb, exit_bb);
        {
          llvm::MDNode* dummy = llvm::MDNode::get(*ctx, {});
          std::vector<llvm::Metadata*> loop_mds;
          loop_mds.push_back(dummy);
          loop_mds.push_back(llvm::MDNode::get(
              *ctx, {llvm::MDString::get(*ctx, "llvm.loop.vectorize.enable"),
                     llvm::ConstantAsMetadata::get(b.getInt1(true))}));
          if (has_gather) {
            loop_mds.push_back(llvm::MDNode::get(
                *ctx, {llvm::MDString::get(*ctx, "llvm.loop.vectorize.width"),
                       llvm::ConstantAsMetadata::get(b.getInt32(1))}));
            loop_mds.push_back(llvm::MDNode::get(
                *ctx, {llvm::MDString::get(*ctx, "llvm.loop.interleave.count"),
                       llvm::ConstantAsMetadata::get(b.getInt32(4))}));
          }
          llvm::MDNode* loop_id = llvm::MDNode::getDistinct(*ctx, loop_mds);
          loop_id->replaceOperandWith(0, loop_id);
          loop_br->setMetadata(llvm::LLVMContext::MD_loop, loop_id);
        }

        b.SetInsertPoint(exit_bb);
        llvm::PHINode* final_cnt = b.CreatePHI(i64, 2);
        final_cnt->addIncoming(zero_i64, entry);
        final_cnt->addIncoming(next_cnt, loop_bb);

        llvm::Value* final_vcnt = zero_i64;
        llvm::Value* final_sum_128 = llvm::ConstantInt::get(i128, 0);
        if (need_val) {
          if (vcnt_phi != nullptr) {
            llvm::PHINode* fv = b.CreatePHI(i64, 2);
            fv->addIncoming(zero_i64, entry);
            fv->addIncoming(next_vcnt, loop_bb);
            final_vcnt = fv;
          } else {
            final_vcnt = final_cnt;
          }
          llvm::PHINode* fs = b.CreatePHI(sum_ty, 2);
          fs->addIncoming(zero_sum, entry);
          fs->addIncoming(next_sum, loop_bb);
          final_sum_128 = (key.sum_needs_i128 != 0)
                              ? static_cast<llvm::Value*>(fs)
                              : b.CreateSExt(fs, i128);
        }

        llvm::Value* sum_lo = b.CreateTrunc(final_sum_128, i64);
        llvm::Value* sum_hi = b.CreateTrunc(
            b.CreateLShr(final_sum_128, llvm::ConstantInt::get(i128, 64)), i64);
        b.CreateStore(final_cnt, b.CreateConstInBoundsGEP1_64(i64, out_ptr, 0));
        b.CreateStore(final_vcnt,
                      b.CreateConstInBoundsGEP1_64(i64, out_ptr, 1));
        b.CreateStore(sum_lo, b.CreateConstInBoundsGEP1_64(i64, out_ptr, 2));
        b.CreateStore(sum_hi, b.CreateConstInBoundsGEP1_64(i64, out_ptr, 3));
        b.CreateRetVoid();

        return CompileKernelOwner(std::move(mod), std::move(ctx),
                                  "dict_disj_scalar_agg",
                                  "pax_dict_disj_scalar");
      },
      KernelOwnerBytes);
  return KernelLease<DictDisjKernelFn>(std::move(owner));
}

#endif  // TINYLAMB_HAS_LLVM

}  // namespace

#ifdef __clang__
#define TINYLAMB_PAX_JIT_CALL_BOUNDARY __attribute__((no_sanitize("function")))
#else
#define TINYLAMB_PAX_JIT_CALL_BOUNDARY
#endif

namespace {

#ifdef TINYLAMB_HAS_LLVM
TINYLAMB_PAX_JIT_CALL_BOUNDARY void InvokeDictDisjKernel(
    DictDisjKernelFn fn, uint32_t row_count, const uint8_t* c0,
    const uint8_t* n0, const uint64_t* b0, const uint8_t* c1, const uint8_t* n1,
    const uint64_t* b1, const uint8_t* c2, const uint8_t* n2,
    const uint64_t* b2, const uint8_t* c3, const uint8_t* n3,
    const uint64_t* b3, const uint8_t* val_ptr, const uint8_t* val_nulls,
    const DictDisjRuntimeScalars* scalars, uint64_t* out_words) {
  fn(row_count, c0, n0, b0, c1, n1, b1, c2, n2, b2, c3, n3, b3, val_ptr,
     val_nulls, scalars, out_words);
}
#endif

}  // namespace

bool PaxCompressedJit::FusedDictDisjScalarAggChunk(
    uint32_t row_count, const DictDisjScalarAggSpec& spec,
    DictDisjScalarAggResult* out) {
  if (out == nullptr || spec.num_branches == 0 ||
      spec.num_branches > DictDisjScalarAggSpec::kMaxBranches) {
    return false;
  }
  if (spec.val_encoding != DictDisjScalarAggSpec::ValEncoding::kNone &&
      spec.val_encoding != DictDisjScalarAggSpec::ValEncoding::kConstI64 &&
      spec.val_ptr == nullptr) {
    return false;
  }
  if (spec.val_encoding == DictDisjScalarAggSpec::ValEncoding::kNarrowDictI64 &&
      (spec.val_dict == nullptr || spec.val_dict_size == 0)) {
    return false;
  }

  // Validate branches and compact out empty bitset branches (`dict_size == 0`,
  // which can never match any row).
  std::array<DictDisjBranchRef, DictDisjScalarAggSpec::kMaxBranches> active{};
  uint32_t active_n = 0;
  for (uint32_t bi = 0; bi < spec.num_branches; ++bi) {
    const DictDisjBranchRef& br = spec.branches[bi];
    if (br.codes == nullptr ||
        (br.code_bytes != 1 && br.code_bytes != 2 && br.code_bytes != 4)) {
      return false;
    }
    if (br.match_kind == DictDisjBranchRef::MatchKind::kBitset) {
      if (br.dict_size == 0) {
        continue;
      }
      if (br.bits == nullptr) {
        return false;
      }
    }
    active[active_n++] = br;
  }

  if (row_count == 0 || active_n == 0) {
    *out = DictDisjScalarAggResult{};
    return true;
  }

#ifndef TINYLAMB_HAS_LLVM
  return false;
#else
  if (!IsAvailable()) {
    return false;
  }

  DictDisjKernelKey key{};
  key.num_branches = static_cast<uint8_t>(active_n);
  key.val_encoding = static_cast<uint8_t>(spec.val_encoding);
  key.val_has_null = (spec.val_nulls != nullptr) ? 1 : 0;
  key.sum_needs_i128 = spec.sum_needs_i128 ? 1 : 0;
  key.val_dict_full = (spec.val_encoding ==
                           DictDisjScalarAggSpec::ValEncoding::kNarrowDictI64 &&
                       spec.val_dict_size >= 256U)
                          ? 1
                          : 0;

  DictDisjRuntimeScalars scalars{};
  scalars.val_base = spec.val_base;
  scalars.val_dict = spec.val_dict;
  scalars.val_dict_size = spec.val_dict_size;
  for (uint32_t bi = 0; bi < active_n; ++bi) {
    const DictDisjBranchRef& br = active[bi];
    uint8_t bitset_words = 0;
    if (br.match_kind == DictDisjBranchRef::MatchKind::kBitset &&
        br.dict_size >= 1U && br.dict_size <= 256U) {
      bitset_words = static_cast<uint8_t>((br.dict_size + 63U) / 64U);
    }
    key.branches[bi] = DictDisjBranchKey{
        .match_kind = static_cast<uint8_t>(br.match_kind),
        .code_bytes = br.code_bytes,
        .has_null_bitmap = (br.nulls != nullptr) ? uint8_t{1} : uint8_t{0},
        .has_null_code = br.has_null_code ? uint8_t{1} : uint8_t{0},
        .bitset_words = bitset_words,
    };
    scalars.param[bi] = (br.match_kind == DictDisjBranchRef::MatchKind::kEqCode)
                            ? br.eq_code
                            : br.dict_size;
    scalars.null_code[bi] = br.null_code;
  }

  auto fn = GetDictDisjScalarAggKernel(key);
  if (fn == nullptr) {
    return false;
  }

  std::array<uint64_t, 4> out_words{};
  InvokeDictDisjKernel(
      fn.fn, row_count, active[0].codes, active[0].nulls, active[0].bits,
      active[1].codes, active[1].nulls, active[1].bits, active[2].codes,
      active[2].nulls, active[2].bits, active[3].codes, active[3].nulls,
      active[3].bits, spec.val_ptr, spec.val_nulls, &scalars, out_words.data());

  out->matched_rows = out_words[0];
  out->non_null_values = out_words[1];
  const __uint128_t raw_sum = (static_cast<__uint128_t>(out_words[3]) << 64) |
                              static_cast<__uint128_t>(out_words[2]);
  out->sum = static_cast<__int128_t>(raw_sum);
  return true;
#endif
}

bool PaxCompressedJit::MatchPaxNativeVarCharBlock(
    std::span<const uint8_t> raw_bytes, uint32_t row_count,
    const void* match_ctx, VarCharMatchFn match_fn,
    const CompiledContainsDfa* contains_dfa, std::vector<uint8_t>* mask_out,
    const FsstLikePattern* fsst_like) {
  if (mask_out == nullptr || match_fn == nullptr) {
    return false;
  }
  mask_out->resize(row_count);
  if (row_count == 0) {
    return true;
  }
  std::array<RegionSlice, 32> stack_subs{};
  std::vector<RegionSlice> overflow_subs;
  uint32_t sub_count = 0;
  if (!ParseRawSubRegionsZeroAlloc(raw_bytes, row_count, &stack_subs,
                                   &overflow_subs, &sub_count)) {
    return false;
  }
  const RegionSlice* subs =
      sub_count <= stack_subs.size() ? stack_subs.data() : overflow_subs.data();

  std::vector<uint8_t> dict_hit;
  std::string expand_buf;
  uint32_t row_base = 0;
  for (uint32_t si = 0; si < sub_count; ++si) {
    const RegionSlice& reg = subs[si];
    const uint32_t sub_n = reg.rows;
    uint8_t* dst = mask_out->data() + row_base;
    if (sub_n == 0) {
      continue;
    }
    if (reg.scheme == PaxChunk::Scheme::kConst) {
      if (reg.Size() < 4) {
        return false;
      }
      const uint32_t slen = ReadBE32(reg.begin);
      if (4U + slen > reg.Size()) {
        return false;
      }
      const uint8_t hit =
          match_fn(match_ctx, std::string_view(reg.begin + 4, slen)) ? 1U : 0U;
      std::memset(dst, hit, sub_n);
    } else if (reg.scheme == PaxChunk::Scheme::kDict ||
               reg.scheme == PaxChunk::Scheme::kOpDict) {
      const ParsedVarcharDict vd = ParseVarcharDict(reg);
      if (!vd.valid) {
        return false;
      }
      dict_hit.resize(vd.ncodes);
      uint32_t hit_cnt = 0;
      for (uint32_t c = 0; c < vd.ncodes; ++c) {
        const uint8_t h = match_fn(match_ctx, vd.entries[c]) ? 1U : 0U;
        dict_hit[c] = h;
        hit_cnt += h;
      }
      if (hit_cnt == 0) {
        std::memset(dst, 0, sub_n);
      } else if (hit_cnt == vd.ncodes) {
        std::memset(dst, 1, sub_n);
      } else if (vd.cw == 0) {
        std::memset(dst, dict_hit[0], sub_n);
      } else {
        const char* cp = reinterpret_cast<const char*>(vd.codes);
        const uint8_t* dh = dict_hit.data();
        for (uint32_t i = 0; i < sub_n; ++i) {
          const auto lc = static_cast<uint32_t>(pax_detail::UnpackBitAt(
              cp, static_cast<uint64_t>(i) * vd.cw, vd.cw));
          if (lc >= vd.ncodes) {
            return false;
          }
          dst[i] = dh[lc];
        }
      }
    } else if (reg.scheme == PaxChunk::Scheme::kPlain) {
      const char* p = reg.begin;
      for (uint32_t i = 0; i < sub_n; ++i) {
        if (p + 4 > reg.end) {
          return false;
        }
        const uint32_t slen = ReadBE32(p);
        p += 4;
        if (p + slen > reg.end) {
          return false;
        }
        dst[i] = match_fn(match_ctx, std::string_view(p, slen)) ? 1U : 0U;
        p += slen;
      }
    } else if (reg.scheme == PaxChunk::Scheme::kDStream) {
      pax_detail::DStreamRegion ds;
      if (!pax_detail::ParseDStreamRegion(reg.begin, sub_n, reg.param, reg.end,
                                          &ds)) {
        return false;
      }
      const char* sp = ds.stream;
      const char* const send = ds.stream + ds.stream_len;
      const char* ep = ds.exc;
      const bool no_exc = (ds.nexc == 0);
      bool can_dfa =
          (contains_dfa != nullptr && contains_dfa->len > 0 &&
           contains_dfa->len <= 63 && !contains_dfa->has_wildcard && no_exc);
      if (can_dfa) {
        const uint32_t L = contains_dfa->len;
        const uint64_t win_bit = contains_dfa->win_bit;
        const uint64_t* cmask = contains_dfa->char_mask.data();
        struct SymOp {
          uint64_t and_m{0};
          uint64_t or_m{0};
          uint64_t hit_in{0};
          uint8_t slen{0};
          uint8_t self_hit{0};
        };
        std::array<SymOp, 256> sym_ops{};
        for (uint32_t c = 1; c <= ds.nsym; ++c) {
          const char* sp_sym = ds.sym[c - 1];
          const uint32_t slen = ds.sym_len[c - 1];
          uint64_t a = ~0ULL;
          uint64_t b = 0ULL;
          uint64_t hit_in = 0ULL;
          uint8_t self_hit = 0U;
          for (uint32_t step = 1; step <= slen; ++step) {
            const uint64_t m = cmask[static_cast<uint8_t>(sp_sym[step - 1])];
            a = (a << 1) & m;
            b = ((b << 1) | 1ULL) & m;
            if ((b & win_bit) != 0ULL) {
              self_hit = 1U;
            }
            if ((a & win_bit) != 0ULL && step < L) {
              hit_in |= (uint64_t{1} << (L - 1U - step));
            }
          }
          sym_ops[c] = SymOp{.and_m = a,
                             .or_m = b,
                             .hit_in = hit_in,
                             .slen = static_cast<uint8_t>(slen),
                             .self_hit = self_hit};
        }
        for (uint32_t i = 0; i < sub_n; ++i) {
          if (sp >= send) {
            return false;
          }
          const uint32_t clen = static_cast<uint8_t>(*sp++);
          if (std::cmp_less(send - sp, clen)) {
            return false;
          }
          uint64_t st = 0;
          uint8_t hit = 0;
          for (uint32_t k = 0; k < clen; ++k) {
            const uint32_t c = static_cast<uint8_t>(sp[k]);
            if (c != 0) {
              if (c > ds.nsym) {
                return false;
              }
              const SymOp& op = sym_ops[c];
              if (op.self_hit != 0U || (st & op.hit_in) != 0ULL) {
                hit = 1;
                break;
              }
              st = (op.slen >= L) ? op.or_m
                                  : (((st << op.slen) & op.and_m) | op.or_m);
            } else {
              if (k + 1 >= clen) {
                return false;
              }
              const auto ch = static_cast<uint8_t>(sp[++k]);
              st = ((st << 1) | 1ULL) & cmask[ch];
              if ((st & win_bit) != 0ULL) {
                hit = 1;
                break;
              }
            }
          }
          dst[i] = hit;
          sp += clen;
        }
      } else {
        expand_buf.reserve(256);
        for (uint32_t i = 0; i < sub_n; ++i) {
          const bool conforms =
              no_exc || (((ds.bmp[i >> 3] >> (7U - (i & 7U))) & 1U) != 0U);
          if (conforms) {
            if (sp >= send) {
              return false;
            }
            const uint32_t clen = static_cast<uint8_t>(*sp++);
            if (std::cmp_less(send - sp, clen)) {
              return false;
            }
            expand_buf.clear();
            for (uint32_t k = 0; k < clen; ++k) {
              const uint32_t c = static_cast<uint8_t>(sp[k]);
              if (c != 0) {
                if (c > ds.nsym) {
                  return false;
                }
                expand_buf.append(ds.sym[c - 1], ds.sym_len[c - 1]);
              } else {
                if (k + 1 >= clen) {
                  return false;
                }
                expand_buf.push_back(sp[++k]);
              }
            }
            dst[i] = match_fn(match_ctx, expand_buf) ? 1U : 0U;
            sp += clen;
          } else {
            if (static_cast<size_t>(reg.end - ep) < 4) {
              return false;
            }
            const uint32_t slen = ReadBE32(ep);
            ep += 4;
            if (std::cmp_less(reg.end - ep, slen)) {
              return false;
            }
            dst[i] = match_fn(match_ctx, std::string_view(ep, slen)) ? 1U : 0U;
            ep += slen;
          }
        }
      }
    } else if (reg.scheme == PaxChunk::Scheme::kFsst && fsst_like != nullptr &&
               fsst_like->IsCompiled()) {
      FsstLikeRegionMatcher matcher;
      if (!matcher.Bind(*fsst_like, reg.begin, sub_n, reg.end) ||
          !matcher.MatchMask({dst, sub_n})) {
        return false;
      }
    } else if (reg.scheme == PaxChunk::Scheme::kFsst) {
      if (reg.Size() < 6) {
        return false;
      }
      const uint16_t nsym = ReadBE16(reg.begin);
      if (nsym > 255) {
        return false;
      }
      const uint32_t tsl = ReadBE32(reg.begin + 2);
      const char* sp = reg.begin + 6;
      std::array<std::string_view, 256> fsst_sym{};
      for (uint16_t s = 0; s < nsym; ++s) {
        if (sp + 1 > reg.end) {
          return false;
        }
        const auto sym_len = static_cast<uint8_t>(*sp++);
        if (sp + sym_len > reg.end) {
          return false;
        }
        fsst_sym[s] = std::string_view(sp, sym_len);
        sp += sym_len;
      }
      const char* otable = sp;
      if (otable + (static_cast<size_t>(sub_n) * 4U) > reg.end) {
        return false;
      }
      const char* fstream = otable + (static_cast<size_t>(sub_n) * 4U);
      if (fstream + tsl > reg.end) {
        return false;
      }
      const bool can_dfa =
          (contains_dfa != nullptr && contains_dfa->len > 0 &&
           contains_dfa->len <= 63 && !contains_dfa->has_wildcard);
      if (can_dfa) {
        const uint32_t L = contains_dfa->len;
        const uint64_t win_bit = contains_dfa->win_bit;
        const uint64_t* cmask = contains_dfa->char_mask.data();
        const uint64_t valid_mask =
            (L == 64U) ? ~0ULL : ((uint64_t{1} << L) - 1ULL);
        struct SymOp {
          uint64_t and_m{0};
          uint64_t or_m{0};
          uint64_t hit_in{0};
          uint8_t slen{0};
          uint8_t self_hit{0};
        };
        std::array<SymOp, 256> sym_ops{};
        for (uint32_t c = 1; c <= nsym; ++c) {
          const std::string_view sv = fsst_sym[c - 1];
          const auto slen = static_cast<uint32_t>(sv.size());
          uint64_t a = valid_mask;
          uint64_t b = 0ULL;
          uint64_t hit_in = 0ULL;
          uint8_t self_hit = 0U;
          for (uint32_t step = 1; step <= slen; ++step) {
            const uint64_t m = cmask[static_cast<uint8_t>(sv[step - 1])];
            a = ((a << 1) & m) & valid_mask;
            b = (((b << 1) | 1ULL) & m) & valid_mask;
            if ((b & win_bit) != 0ULL) {
              self_hit = 1U;
            }
            if ((a & win_bit) != 0ULL && step < L) {
              hit_in |= (uint64_t{1} << (L - 1U - step));
            }
          }
          sym_ops[c] = SymOp{
              .and_m = (slen >= L) ? 0ULL : a,
              .or_m = b,
              .hit_in = hit_in,
              .slen = static_cast<uint8_t>(std::min<uint32_t>(slen, 63U)),
              .self_hit = self_hit,
          };
        }
        for (uint32_t i = 0; i < sub_n; ++i) {
          const uint32_t r0 = ReadBE32(otable + (static_cast<size_t>(i) * 4U));
          const uint32_t r1 =
              (i + 1 < sub_n)
                  ? ReadBE32(otable + (static_cast<size_t>(i + 1) * 4U))
                  : tsl;
          if (r0 > r1 || r1 > tsl) {
            return false;
          }
          uint64_t st = 0;
          uint8_t hit = 0;
          for (uint32_t k = r0; k < r1; ++k) {
            const uint32_t c = static_cast<uint8_t>(fstream[k]);
            if (c != 0) {
              if (c > nsym) {
                return false;
              }
              const SymOp& op = sym_ops[c];
              if (op.self_hit != 0U || (st & op.hit_in) != 0ULL) {
                hit = 1;
                break;
              }
              st = (op.slen >= L) ? op.or_m
                                  : (((st << op.slen) & op.and_m) | op.or_m);
            } else {
              if (k + 1 >= r1) {
                return false;
              }
              const auto ch = static_cast<uint8_t>(fstream[++k]);
              st = (((st << 1) | 1ULL) & cmask[ch]) & valid_mask;
              if ((st & win_bit) != 0ULL) {
                hit = 1;
                break;
              }
            }
          }
          dst[i] = hit;
        }
      } else {
        expand_buf.reserve(256);
        for (uint32_t i = 0; i < sub_n; ++i) {
          const uint32_t r0 = ReadBE32(otable + (static_cast<size_t>(i) * 4U));
          const uint32_t r1 =
              (i + 1 < sub_n)
                  ? ReadBE32(otable + (static_cast<size_t>(i + 1) * 4U))
                  : tsl;
          if (r0 > r1 || r1 > tsl) {
            return false;
          }
          expand_buf.clear();
          for (uint32_t k = r0; k < r1; ++k) {
            const uint32_t c = static_cast<uint8_t>(fstream[k]);
            if (c != 0) {
              if (c > nsym) {
                return false;
              }
              expand_buf.append(fsst_sym[c - 1]);
            } else {
              if (k + 1 >= r1) {
                return false;
              }
              expand_buf.push_back(fstream[++k]);
            }
          }
          dst[i] = match_fn(match_ctx, expand_buf) ? 1U : 0U;
        }
      }
    } else {
      return false;
    }
    row_base += sub_n;
  }
  return row_base == row_count;
}

namespace {

#ifdef TINYLAMB_HAS_LLVM

struct DictGroupAggKernelKey {
  uint8_t code_bytes{4};
  uint8_t has_val{1};
  uint8_t has_allowed{0};
  uint8_t emit_prefetch{1};
  uint8_t clamp_null{1};

  bool operator==(const DictGroupAggKernelKey& o) const noexcept {
    return code_bytes == o.code_bytes && has_val == o.has_val &&
           has_allowed == o.has_allowed && emit_prefetch == o.emit_prefetch &&
           clamp_null == o.clamp_null;
  }
};

struct DictGroupAggKernelKeyHash {
  size_t operator()(const DictGroupAggKernelKey& k) const noexcept {
    size_t h = k.code_bytes;
    h = (h * 131U) ^ k.has_val;
    h = (h * 131U) ^ k.has_allowed;
    h = (h * 131U) ^ k.emit_prefetch;
    h = (h * 131U) ^ k.clamp_null;
    return h;
  }
};

using DictGroupAggKernelFn = void (*)(const uint8_t* codes, const int64_t* vals,
                                      const uint8_t* allowed,
                                      PaxCompressedJit::DictGroupAggSlot* slots,
                                      uint32_t row_count, uint32_t null_code);

llvm::Value* EmitLoadDictCode64(llvm::IRBuilder<>& b, llvm::LLVMContext& ctx,
                                llvm::Value* codes_ptr, llvm::Value* idx64,
                                uint8_t code_bytes) {
  llvm::Type* i64 = llvm::Type::getInt64Ty(ctx);
  if (code_bytes == 1) {
    llvm::Type* i8 = llvm::Type::getInt8Ty(ctx);
    llvm::Value* p = b.CreateInBoundsGEP(i8, codes_ptr, idx64);
    return b.CreateZExt(b.CreateLoad(i8, p), i64);
  }
  if (code_bytes == 2) {
    llvm::Type* i16 = llvm::Type::getInt16Ty(ctx);
    llvm::Value* p = b.CreateInBoundsGEP(i16, codes_ptr, idx64);
    return b.CreateZExt(b.CreateLoad(i16, p), i64);
  }
  llvm::Type* i32 = llvm::Type::getInt32Ty(ctx);
  llvm::Value* p = b.CreateInBoundsGEP(i32, codes_ptr, idx64);
  return b.CreateZExt(b.CreateLoad(i32, p), i64);
}

llvm::Value* EmitClampCode64(llvm::IRBuilder<>& b, llvm::Value* code64,
                             llvm::Value* null_code64, bool clamp_null) {
  if (!clamp_null) {
    return code64;
  }
  llvm::Value* lt = b.CreateICmpULT(code64, null_code64);
  return b.CreateSelect(lt, code64, null_code64);
}

KernelLease<DictGroupAggKernelFn> GetDictGroupAggKernel(
    const DictGroupAggKernelKey& key) {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto& cache = *new jit_detail::SingleflightJitCache<
      DictGroupAggKernelKey, KernelOwnerPtr, DictGroupAggKernelKeyHash>(
      128, 4ULL * 1024 * 1024);
  auto owner = cache.GetOrCompile(
      key,
      [key]() -> KernelOwnerPtr {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_dict_group_agg", *ctx);
        llvm::Type* void_ty = llvm::Type::getVoidTy(*ctx);
        llvm::Type* i8 = llvm::Type::getInt8Ty(*ctx);
        llvm::Type* i32 = llvm::Type::getInt32Ty(*ctx);
        llvm::Type* i64 = llvm::Type::getInt64Ty(*ctx);
        llvm::PointerType* ptr_ty = llvm::PointerType::getUnqual(*ctx);
        llvm::StructType* slot_ty = llvm::StructType::get(*ctx, {i64, i64});

        llvm::FunctionType* fn_ty = llvm::FunctionType::get(
            void_ty, {ptr_ty, ptr_ty, ptr_ty, ptr_ty, i32, i32}, false);
        llvm::Function* fn =
            llvm::Function::Create(fn_ty, llvm::Function::ExternalLinkage,
                                   "dict_group_agg", mod.get());
        fn->addParamAttr(0, llvm::Attribute::NoAlias);
        fn->addParamAttr(0, llvm::Attribute::ReadOnly);
        fn->addParamAttr(1, llvm::Attribute::NoAlias);
        fn->addParamAttr(1, llvm::Attribute::ReadOnly);
        fn->addParamAttr(2, llvm::Attribute::ReadOnly);
        fn->addParamAttr(3, llvm::Attribute::NoAlias);

        llvm::Value* codes_ptr = fn->getArg(0);
        llvm::Value* vals_ptr = fn->getArg(1);
        llvm::Value* allowed_ptr = fn->getArg(2);
        llvm::Value* slots_ptr = fn->getArg(3);
        llvm::Value* n32 = fn->getArg(4);
        llvm::Value* null32 = fn->getArg(5);

        llvm::BasicBlock* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        llvm::BasicBlock* exit_bb = llvm::BasicBlock::Create(*ctx, "exit", fn);
        llvm::IRBuilder<> b(entry);

        llvm::Value* n64 = b.CreateZExt(n32, i64);
        llvm::Value* null64 = b.CreateZExt(null32, i64);
        llvm::Value* zero64 = llvm::ConstantInt::get(i64, 0);
        llvm::Value* one64 = llvm::ConstantInt::get(i64, 1);

        llvm::Function* prefetch_fn =
            (key.emit_prefetch != 0U)
                ? IntrinsicDecl(mod.get(), llvm::Intrinsic::prefetch, {ptr_ty})
                : nullptr;

        auto emit_update = [&](llvm::Value* idx64, llvm::BasicBlock* cur_bb,
                               llvm::BasicBlock* latch_bb, bool do_prefetch) {
          b.SetInsertPoint(cur_bb);
          if (do_prefetch) {
            llvm::Value* pf_idx =
                b.CreateAdd(idx64, llvm::ConstantInt::get(i64, 16));
            llvm::Value* pf_raw =
                EmitLoadDictCode64(b, *ctx, codes_ptr, pf_idx, key.code_bytes);
            llvm::Value* pf_code =
                EmitClampCode64(b, pf_raw, null64, key.clamp_null != 0);
            llvm::Value* pf_slot =
                b.CreateInBoundsGEP(slot_ty, slots_ptr, pf_code);
            b.CreateCall(prefetch_fn, {pf_slot, llvm::ConstantInt::get(i32, 1),
                                       llvm::ConstantInt::get(i32, 3),
                                       llvm::ConstantInt::get(i32, 1)});
          }
          llvm::Value* raw_code =
              EmitLoadDictCode64(b, *ctx, codes_ptr, idx64, key.code_bytes);
          llvm::Value* code =
              EmitClampCode64(b, raw_code, null64, key.clamp_null != 0);

          llvm::BasicBlock* accum_bb = cur_bb;
          if (key.has_allowed != 0) {
            llvm::Value* allow_p = b.CreateInBoundsGEP(i8, allowed_ptr, code);
            llvm::Value* allow_v = b.CreateLoad(i8, allow_p);
            llvm::Value* ok =
                b.CreateICmpNE(allow_v, llvm::ConstantInt::get(i8, 0));
            accum_bb = llvm::BasicBlock::Create(*ctx, "accum", fn);
            b.CreateCondBr(ok, accum_bb, latch_bb);
            b.SetInsertPoint(accum_bb);
          }

          llvm::Value* slot_ptr = b.CreateInBoundsGEP(slot_ty, slots_ptr, code);
          llvm::Value* cnt_ptr = b.CreateStructGEP(slot_ty, slot_ptr, 1);
          llvm::Value* old_cnt = b.CreateLoad(i64, cnt_ptr);
          b.CreateStore(b.CreateAdd(old_cnt, one64), cnt_ptr);
          if (key.has_val != 0) {
            llvm::Value* val_p = b.CreateInBoundsGEP(i64, vals_ptr, idx64);
            llvm::Value* v = b.CreateLoad(i64, val_p);
            llvm::Value* sum_ptr = b.CreateStructGEP(slot_ty, slot_ptr, 0);
            llvm::Value* old_sum = b.CreateLoad(i64, sum_ptr);
            b.CreateStore(b.CreateAdd(old_sum, v), sum_ptr);
          }
          b.CreateBr(latch_bb);
        };

        if (key.emit_prefetch != 0) {
          constexpr uint64_t kPfDist = 16;
          llvm::Value* pf_dist = llvm::ConstantInt::get(i64, kPfDist);
          llvm::Value* has_main = b.CreateICmpUGT(n64, pf_dist);
          llvm::Value* main_n =
              b.CreateSelect(has_main, b.CreateSub(n64, pf_dist), zero64);

          llvm::BasicBlock* main_hdr =
              llvm::BasicBlock::Create(*ctx, "main_hdr", fn);
          llvm::BasicBlock* main_body =
              llvm::BasicBlock::Create(*ctx, "main_body", fn);
          llvm::BasicBlock* main_latch =
              llvm::BasicBlock::Create(*ctx, "main_latch", fn);
          llvm::BasicBlock* tail_check =
              llvm::BasicBlock::Create(*ctx, "tail_check", fn);
          llvm::BasicBlock* tail_body =
              llvm::BasicBlock::Create(*ctx, "tail_body", fn);
          llvm::BasicBlock* tail_latch =
              llvm::BasicBlock::Create(*ctx, "tail_latch", fn);

          b.CreateCondBr(has_main, main_hdr, tail_check);

          b.SetInsertPoint(main_hdr);
          llvm::PHINode* mi = b.CreatePHI(i64, 2, "mi");
          mi->addIncoming(zero64, entry);
          b.CreateBr(main_body);

          emit_update(mi, main_body, main_latch, /*do_prefetch=*/true);

          b.SetInsertPoint(main_latch);
          llvm::Value* mi_next = b.CreateAdd(mi, one64);
          mi->addIncoming(mi_next, main_latch);
          b.CreateCondBr(b.CreateICmpULT(mi_next, main_n), main_hdr,
                         tail_check);

          b.SetInsertPoint(tail_check);
          llvm::Value* has_tail = b.CreateICmpULT(main_n, n64);
          b.CreateCondBr(has_tail, tail_body, exit_bb);

          b.SetInsertPoint(tail_body);
          llvm::PHINode* ti = b.CreatePHI(i64, 2, "ti");
          ti->addIncoming(main_n, tail_check);
          llvm::BasicBlock* tail_work =
              llvm::BasicBlock::Create(*ctx, "tail_work", fn);
          b.CreateBr(tail_work);

          emit_update(ti, tail_work, tail_latch, /*do_prefetch=*/false);

          b.SetInsertPoint(tail_latch);
          llvm::Value* ti_next = b.CreateAdd(ti, one64);
          ti->addIncoming(ti_next, tail_latch);
          b.CreateCondBr(b.CreateICmpULT(ti_next, n64), tail_body, exit_bb);
        } else {
          llvm::BasicBlock* loop_hdr =
              llvm::BasicBlock::Create(*ctx, "loop_hdr", fn);
          llvm::BasicBlock* loop_body =
              llvm::BasicBlock::Create(*ctx, "loop_body", fn);
          llvm::BasicBlock* loop_latch =
              llvm::BasicBlock::Create(*ctx, "loop_latch", fn);
          b.CreateCondBr(b.CreateICmpNE(n64, zero64), loop_hdr, exit_bb);

          b.SetInsertPoint(loop_hdr);
          llvm::PHINode* i = b.CreatePHI(i64, 2, "i");
          i->addIncoming(zero64, entry);
          b.CreateBr(loop_body);

          emit_update(i, loop_body, loop_latch, /*do_prefetch=*/false);

          b.SetInsertPoint(loop_latch);
          llvm::Value* i_next = b.CreateAdd(i, one64);
          i->addIncoming(i_next, loop_latch);
          b.CreateCondBr(b.CreateICmpULT(i_next, n64), loop_hdr, exit_bb);
        }

        b.SetInsertPoint(exit_bb);
        b.CreateRetVoid();

        const char* dump_tag =
            key.clamp_null != 0 ? "pax_dict_group_agg" : "pax_dict_part_agg";
        return CompileKernelOwner(std::move(mod), std::move(ctx),
                                  "dict_group_agg", dump_tag);
      },
      KernelOwnerBytes);
  return KernelLease<DictGroupAggKernelFn>(std::move(owner));
}

struct DictRadixCountKey {
  uint8_t code_bytes{4};
  uint8_t has_allowed{0};
  bool operator==(const DictRadixCountKey& o) const noexcept {
    return code_bytes == o.code_bytes && has_allowed == o.has_allowed;
  }
};

struct DictRadixCountKeyHash {
  size_t operator()(const DictRadixCountKey& k) const noexcept {
    return (static_cast<size_t>(k.code_bytes) << 1U) | k.has_allowed;
  }
};

using DictRadixCountFn = void (*)(const uint8_t* codes, const uint8_t* allowed,
                                  uint32_t* counts, uint32_t row_count,
                                  uint32_t null_code, uint32_t shift,
                                  uint32_t max_part);

KernelLease<DictRadixCountFn> GetDictRadixCountKernel(
    const DictRadixCountKey& key) {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto& cache =
      *new jit_detail::SingleflightJitCache<DictRadixCountKey, KernelOwnerPtr,
                                            DictRadixCountKeyHash>(
          64, 2ULL * 1024 * 1024);
  auto owner = cache.GetOrCompile(
      key,
      [key]() -> KernelOwnerPtr {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_dict_radix_count", *ctx);
        llvm::Type* void_ty = llvm::Type::getVoidTy(*ctx);
        llvm::Type* i8 = llvm::Type::getInt8Ty(*ctx);
        llvm::Type* i32 = llvm::Type::getInt32Ty(*ctx);
        llvm::Type* i64 = llvm::Type::getInt64Ty(*ctx);
        llvm::PointerType* ptr_ty = llvm::PointerType::getUnqual(*ctx);

        llvm::FunctionType* fn_ty = llvm::FunctionType::get(
            void_ty, {ptr_ty, ptr_ty, ptr_ty, i32, i32, i32, i32}, false);
        llvm::Function* fn =
            llvm::Function::Create(fn_ty, llvm::Function::ExternalLinkage,
                                   "dict_radix_count", mod.get());
        fn->addParamAttr(0, llvm::Attribute::NoAlias);
        fn->addParamAttr(0, llvm::Attribute::ReadOnly);
        fn->addParamAttr(1, llvm::Attribute::ReadOnly);
        fn->addParamAttr(2, llvm::Attribute::NoAlias);

        llvm::Value* codes_ptr = fn->getArg(0);
        llvm::Value* allowed_ptr = fn->getArg(1);
        llvm::Value* counts_ptr = fn->getArg(2);
        llvm::Value* n32 = fn->getArg(3);
        llvm::Value* null32 = fn->getArg(4);
        llvm::Value* shift32 = fn->getArg(5);
        llvm::Value* max_part32 = fn->getArg(6);

        llvm::BasicBlock* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        llvm::BasicBlock* loop_bb = llvm::BasicBlock::Create(*ctx, "loop", fn);
        llvm::BasicBlock* latch_bb =
            llvm::BasicBlock::Create(*ctx, "latch", fn);
        llvm::BasicBlock* exit_bb = llvm::BasicBlock::Create(*ctx, "exit", fn);
        llvm::IRBuilder<> b(entry);

        llvm::Value* n64 = b.CreateZExt(n32, i64);
        llvm::Value* null64 = b.CreateZExt(null32, i64);
        llvm::Value* shift64 = b.CreateZExt(shift32, i64);
        llvm::Value* max_part64 = b.CreateZExt(max_part32, i64);
        llvm::Value* zero64 = llvm::ConstantInt::get(i64, 0);
        llvm::Value* one64 = llvm::ConstantInt::get(i64, 1);
        llvm::Value* one32 = llvm::ConstantInt::get(i32, 1);

        b.CreateCondBr(b.CreateICmpNE(n64, zero64), loop_bb, exit_bb);

        b.SetInsertPoint(loop_bb);
        llvm::PHINode* i = b.CreatePHI(i64, 2, "i");
        i->addIncoming(zero64, entry);

        llvm::Value* raw_code =
            EmitLoadDictCode64(b, *ctx, codes_ptr, i, key.code_bytes);
        llvm::Value* code =
            EmitClampCode64(b, raw_code, null64, /*clamp_null=*/true);

        if (key.has_allowed != 0) {
          llvm::Value* allow_v =
              b.CreateLoad(i8, b.CreateInBoundsGEP(i8, allowed_ptr, code));
          llvm::BasicBlock* inc_bb = llvm::BasicBlock::Create(*ctx, "inc", fn);
          b.CreateCondBr(b.CreateICmpNE(allow_v, llvm::ConstantInt::get(i8, 0)),
                         inc_bb, latch_bb);
          b.SetInsertPoint(inc_bb);
        }

        llvm::Value* shifted = b.CreateLShr(code, shift64);
        llvm::Value* part = b.CreateSelect(b.CreateICmpULT(shifted, max_part64),
                                           shifted, max_part64);
        llvm::Value* cnt_p = b.CreateInBoundsGEP(i32, counts_ptr, part);
        b.CreateStore(b.CreateAdd(b.CreateLoad(i32, cnt_p), one32), cnt_p);
        b.CreateBr(latch_bb);

        b.SetInsertPoint(latch_bb);
        llvm::Value* next_i = b.CreateAdd(i, one64);
        i->addIncoming(next_i, latch_bb);
        b.CreateCondBr(b.CreateICmpULT(next_i, n64), loop_bb, exit_bb);

        b.SetInsertPoint(exit_bb);
        b.CreateRetVoid();

        return CompileKernelOwner(std::move(mod), std::move(ctx),
                                  "dict_radix_count", "pax_dict_radix_count");
      },
      KernelOwnerBytes);
  return KernelLease<DictRadixCountFn>(std::move(owner));
}

struct DictRadixScatterKey {
  uint8_t code_bytes{4};
  uint8_t local_code_bytes{2};
  uint8_t has_val{1};
  uint8_t has_allowed{0};
  bool operator==(const DictRadixScatterKey& o) const noexcept {
    return code_bytes == o.code_bytes &&
           local_code_bytes == o.local_code_bytes && has_val == o.has_val &&
           has_allowed == o.has_allowed;
  }
};

struct DictRadixScatterKeyHash {
  size_t operator()(const DictRadixScatterKey& k) const noexcept {
    size_t h = k.code_bytes;
    h = (h * 131U) ^ k.local_code_bytes;
    h = (h * 131U) ^ k.has_val;
    h = (h * 131U) ^ k.has_allowed;
    return h;
  }
};

using DictRadixScatterFn = void (*)(const uint8_t* codes, const int64_t* vals,
                                    const uint8_t* allowed, uint32_t* offsets,
                                    uint8_t* dst_local_codes, int64_t* dst_vals,
                                    uint32_t row_count, uint32_t null_code,
                                    uint32_t shift, uint32_t local_mask,
                                    uint32_t max_part);

KernelLease<DictRadixScatterFn> GetDictRadixScatterKernel(
    const DictRadixScatterKey& key) {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto& cache =
      *new jit_detail::SingleflightJitCache<DictRadixScatterKey, KernelOwnerPtr,
                                            DictRadixScatterKeyHash>(
          64, 2ULL * 1024 * 1024);
  auto owner = cache.GetOrCompile(
      key,
      [key]() -> KernelOwnerPtr {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_dict_radix_scatter", *ctx);
        llvm::Type* void_ty = llvm::Type::getVoidTy(*ctx);
        llvm::Type* i8 = llvm::Type::getInt8Ty(*ctx);
        llvm::Type* i16 = llvm::Type::getInt16Ty(*ctx);
        llvm::Type* i32 = llvm::Type::getInt32Ty(*ctx);
        llvm::Type* i64 = llvm::Type::getInt64Ty(*ctx);
        llvm::PointerType* ptr_ty = llvm::PointerType::getUnqual(*ctx);

        llvm::FunctionType* fn_ty =
            llvm::FunctionType::get(void_ty,
                                    {ptr_ty, ptr_ty, ptr_ty, ptr_ty, ptr_ty,
                                     ptr_ty, i32, i32, i32, i32, i32},
                                    false);
        llvm::Function* fn =
            llvm::Function::Create(fn_ty, llvm::Function::ExternalLinkage,
                                   "dict_radix_scatter", mod.get());
        fn->addParamAttr(0, llvm::Attribute::NoAlias);
        fn->addParamAttr(0, llvm::Attribute::ReadOnly);
        fn->addParamAttr(1, llvm::Attribute::NoAlias);
        fn->addParamAttr(1, llvm::Attribute::ReadOnly);
        fn->addParamAttr(2, llvm::Attribute::ReadOnly);
        fn->addParamAttr(3, llvm::Attribute::NoAlias);
        fn->addParamAttr(4, llvm::Attribute::NoAlias);
        fn->addParamAttr(5, llvm::Attribute::NoAlias);

        llvm::Value* codes_ptr = fn->getArg(0);
        llvm::Value* vals_ptr = fn->getArg(1);
        llvm::Value* allowed_ptr = fn->getArg(2);
        llvm::Value* offsets_ptr = fn->getArg(3);
        llvm::Value* dst_codes_ptr = fn->getArg(4);
        llvm::Value* dst_vals_ptr = fn->getArg(5);
        llvm::Value* n32 = fn->getArg(6);
        llvm::Value* null32 = fn->getArg(7);
        llvm::Value* shift32 = fn->getArg(8);
        llvm::Value* mask32 = fn->getArg(9);
        llvm::Value* max_part32 = fn->getArg(10);

        llvm::BasicBlock* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        llvm::BasicBlock* loop_bb = llvm::BasicBlock::Create(*ctx, "loop", fn);
        llvm::BasicBlock* latch_bb =
            llvm::BasicBlock::Create(*ctx, "latch", fn);
        llvm::BasicBlock* exit_bb = llvm::BasicBlock::Create(*ctx, "exit", fn);
        llvm::IRBuilder<> b(entry);

        llvm::Value* n64 = b.CreateZExt(n32, i64);
        llvm::Value* null64 = b.CreateZExt(null32, i64);
        llvm::Value* shift64 = b.CreateZExt(shift32, i64);
        llvm::Value* mask64 = b.CreateZExt(mask32, i64);
        llvm::Value* max_part64 = b.CreateZExt(max_part32, i64);
        llvm::Value* zero64 = llvm::ConstantInt::get(i64, 0);
        llvm::Value* one64 = llvm::ConstantInt::get(i64, 1);
        llvm::Value* one32 = llvm::ConstantInt::get(i32, 1);

        b.CreateCondBr(b.CreateICmpNE(n64, zero64), loop_bb, exit_bb);

        b.SetInsertPoint(loop_bb);
        llvm::PHINode* i = b.CreatePHI(i64, 2, "i");
        i->addIncoming(zero64, entry);

        llvm::Value* raw_code =
            EmitLoadDictCode64(b, *ctx, codes_ptr, i, key.code_bytes);
        llvm::Value* code =
            EmitClampCode64(b, raw_code, null64, /*clamp_null=*/true);

        if (key.has_allowed != 0) {
          llvm::Value* allow_v =
              b.CreateLoad(i8, b.CreateInBoundsGEP(i8, allowed_ptr, code));
          llvm::BasicBlock* scatter_bb =
              llvm::BasicBlock::Create(*ctx, "scatter", fn);
          b.CreateCondBr(b.CreateICmpNE(allow_v, llvm::ConstantInt::get(i8, 0)),
                         scatter_bb, latch_bb);
          b.SetInsertPoint(scatter_bb);
        }

        llvm::Value* shifted = b.CreateLShr(code, shift64);
        llvm::Value* part = b.CreateSelect(b.CreateICmpULT(shifted, max_part64),
                                           shifted, max_part64);
        llvm::Value* off_p = b.CreateInBoundsGEP(i32, offsets_ptr, part);
        llvm::Value* pos32 = b.CreateLoad(i32, off_p);
        b.CreateStore(b.CreateAdd(pos32, one32), off_p);
        llvm::Value* pos64 = b.CreateZExt(pos32, i64);

        llvm::Value* local64 = b.CreateAnd(code, mask64);
        if (key.local_code_bytes == 2) {
          llvm::Value* dst_c = b.CreateInBoundsGEP(i16, dst_codes_ptr, pos64);
          b.CreateStore(b.CreateTrunc(local64, i16), dst_c);
        } else {
          llvm::Value* dst_c = b.CreateInBoundsGEP(i32, dst_codes_ptr, pos64);
          b.CreateStore(b.CreateTrunc(local64, i32), dst_c);
        }
        if (key.has_val != 0) {
          llvm::Value* v =
              b.CreateLoad(i64, b.CreateInBoundsGEP(i64, vals_ptr, i));
          b.CreateStore(v, b.CreateInBoundsGEP(i64, dst_vals_ptr, pos64));
        }
        b.CreateBr(latch_bb);

        b.SetInsertPoint(latch_bb);
        llvm::Value* next_i = b.CreateAdd(i, one64);
        i->addIncoming(next_i, latch_bb);
        b.CreateCondBr(b.CreateICmpULT(next_i, n64), loop_bb, exit_bb);

        b.SetInsertPoint(exit_bb);
        b.CreateRetVoid();

        return CompileKernelOwner(std::move(mod), std::move(ctx),
                                  "dict_radix_scatter",
                                  "pax_dict_radix_scatter");
      },
      KernelOwnerBytes);
  return KernelLease<DictRadixScatterFn>(std::move(owner));
}

#endif  // TINYLAMB_HAS_LLVM

bool ValidateDictCodeBytes(uint8_t cb) { return cb == 1 || cb == 2 || cb == 4; }

bool ValidateRadixSpec(const PaxCompressedJit::DictGroupAggSpec& spec) {
  if (!ValidateDictCodeBytes(spec.code_bytes)) {
    return false;
  }
  if (spec.partition_bits < 1 || spec.partition_bits > 8) {
    return false;
  }
  if (spec.partition_shift > 31) {
    return false;
  }
  if (spec.local_code_bytes != 2 && spec.local_code_bytes != 4) {
    return false;
  }
  if (spec.local_code_bytes == 2 && spec.partition_shift > 16) {
    return false;
  }
  const uint64_t num_parts = uint64_t{1} << spec.partition_bits;
  return (static_cast<uint64_t>(spec.null_code) >> spec.partition_shift) <
         num_parts;
}

}  // namespace

bool PaxCompressedJit::DictGroupAggDirectChunk(
    uint32_t row_count, const DictGroupAggSpec& spec, const uint8_t* codes,
    const int64_t* vals, const uint8_t* allowed, DictGroupAggSlot* slots) {
  if (!ValidateDictCodeBytes(spec.code_bytes) || slots == nullptr) {
    return false;
  }
  if (row_count == 0) {
    return true;
  }
  if (codes == nullptr || (spec.has_val && vals == nullptr) ||
      (spec.has_allowed && allowed == nullptr)) {
    return false;
  }
#ifdef TINYLAMB_HAS_LLVM
  DictGroupAggKernelKey key{
      .code_bytes = spec.code_bytes,
      .has_val = static_cast<uint8_t>(spec.has_val ? 1 : 0),
      .has_allowed = static_cast<uint8_t>(spec.has_allowed ? 1 : 0),
      .emit_prefetch = static_cast<uint8_t>(spec.emit_prefetch ? 1 : 0),
      .clamp_null = 1,
  };
  auto fn = GetDictGroupAggKernel(key);
  if (fn == nullptr) {
    return false;
  }
  fn(codes, vals, allowed, slots, row_count, spec.null_code);
  return true;
#else
  (void)codes;
  (void)vals;
  (void)allowed;
  return false;
#endif
}

bool PaxCompressedJit::DictRadixCountChunk(uint32_t row_count,
                                           const DictGroupAggSpec& spec,
                                           const uint8_t* codes,
                                           const uint8_t* allowed,
                                           uint32_t* counts) {
  if (!ValidateRadixSpec(spec) || counts == nullptr) {
    return false;
  }
  if (row_count == 0) {
    return true;
  }
  if (codes == nullptr || (spec.has_allowed && allowed == nullptr)) {
    return false;
  }
#ifdef TINYLAMB_HAS_LLVM
  DictRadixCountKey key{
      .code_bytes = spec.code_bytes,
      .has_allowed = static_cast<uint8_t>(spec.has_allowed ? 1 : 0),
  };
  auto fn = GetDictRadixCountKernel(key);
  if (fn == nullptr) {
    return false;
  }
  const uint32_t max_part = (uint32_t{1} << spec.partition_bits) - 1U;
  fn(codes, allowed, counts, row_count, spec.null_code, spec.partition_shift,
     max_part);
  return true;
#else
  (void)codes;
  (void)allowed;
  return false;
#endif
}

bool PaxCompressedJit::DictRadixScatterChunk(
    uint32_t row_count, const DictGroupAggSpec& spec, const uint8_t* codes,
    const int64_t* vals, const uint8_t* allowed, uint32_t* offsets,
    uint8_t* dst_local_codes, int64_t* dst_vals) {
  if (!ValidateRadixSpec(spec) || offsets == nullptr) {
    return false;
  }
  if (row_count == 0) {
    return true;
  }
  if (codes == nullptr || dst_local_codes == nullptr ||
      (spec.has_val && (vals == nullptr || dst_vals == nullptr)) ||
      (spec.has_allowed && allowed == nullptr)) {
    return false;
  }
#ifdef TINYLAMB_HAS_LLVM
  DictRadixScatterKey key{
      .code_bytes = spec.code_bytes,
      .local_code_bytes = spec.local_code_bytes,
      .has_val = static_cast<uint8_t>(spec.has_val ? 1 : 0),
      .has_allowed = static_cast<uint8_t>(spec.has_allowed ? 1 : 0),
  };
  auto fn = GetDictRadixScatterKernel(key);
  if (fn == nullptr) {
    return false;
  }
  const uint32_t max_part = (uint32_t{1} << spec.partition_bits) - 1U;
  const uint32_t local_mask =
      spec.partition_shift == 32 ? UINT32_MAX
                                 : ((uint32_t{1} << spec.partition_shift) - 1U);
  fn(codes, vals, allowed, offsets, dst_local_codes, dst_vals, row_count,
     spec.null_code, spec.partition_shift, local_mask, max_part);
  return true;
#else
  (void)codes;
  (void)vals;
  (void)allowed;
  (void)dst_local_codes;
  (void)dst_vals;
  return false;
#endif
}

bool PaxCompressedJit::DictGroupAggPartitionChunk(
    uint32_t row_count, const DictGroupAggSpec& spec,
    const uint8_t* local_codes, const int64_t* part_vals,
    DictGroupAggSlot* local_slots) {
  if ((spec.local_code_bytes != 2 && spec.local_code_bytes != 4) ||
      local_slots == nullptr) {
    return false;
  }
  if (row_count == 0) {
    return true;
  }
  if (local_codes == nullptr || (spec.has_val && part_vals == nullptr)) {
    return false;
  }
#ifdef TINYLAMB_HAS_LLVM
  DictGroupAggKernelKey key{
      .code_bytes = spec.local_code_bytes,
      .has_val = static_cast<uint8_t>(spec.has_val ? 1 : 0),
      .has_allowed = 0,
      .emit_prefetch = static_cast<uint8_t>(spec.emit_prefetch ? 1 : 0),
      .clamp_null = 0,
  };
  auto fn = GetDictGroupAggKernel(key);
  if (fn == nullptr) {
    return false;
  }
  fn(local_codes, part_vals, nullptr, local_slots, row_count, 0);
  return true;
#else
  (void)local_codes;
  (void)part_vals;
  return false;
#endif
}

namespace {

bool ValidateCollapsedProbeAggSpec(
    const PaxCompressedJit::CollapsedProbeAggSpec& spec) {
  using ValEnc = PaxCompressedJit::CollapsedProbeAggSpec::ValEncoding;
  if (spec.prefetch_dist > 256) {
    return false;
  }
  if (spec.val_enc == ValEnc::kNone && (spec.has_sum || spec.track_agg_count)) {
    return false;
  }
  if (spec.val_enc == ValEnc::kForI64) {
    if (spec.val_for_width != 0 && spec.val_for_width != 1 &&
        spec.val_for_width != 2 && spec.val_for_width != 4 &&
        spec.val_for_width != 8) {
      return false;
    }
  }
  return true;
}

#ifdef TINYLAMB_HAS_LLVM

struct CollapsedProbeAggSpecHash {
  size_t operator()(
      const PaxCompressedJit::CollapsedProbeAggSpec& s) const noexcept {
    auto h = static_cast<size_t>(s.join_code_enc);
    auto mix = [&](size_t v) { h = (h * 131U) ^ v; };
    mix(s.join_has_null ? 1U : 0U);
    mix(s.join_has_null_bitmap ? 1U : 0U);
    mix(s.assume_join_codes_in_bounds ? 1U : 0U);
    mix(static_cast<size_t>(s.group_code_enc));
    mix(s.group_has_null ? 1U : 0U);
    mix(s.group_has_null_bitmap ? 1U : 0U);
    mix(s.group_has_remap ? 1U : 0U);
    mix(s.assume_group_codes_in_bounds ? 1U : 0U);
    mix(static_cast<size_t>(s.val_enc));
    mix(s.val_for_width);
    mix(s.val_has_null ? 1U : 0U);
    mix(s.val_has_null_bitmap ? 1U : 0U);
    mix(s.has_count_star ? 1U : 0U);
    mix(s.has_sum ? 1U : 0U);
    mix(s.track_agg_count ? 1U : 0U);
    mix(s.sum_needs_i128 ? 1U : 0U);
    mix(s.sum_check_bound ? 1U : 0U);
    mix(s.prefetch_dist);
    return h;
  }
};

llvm::Value* EmitLoadCollapsedCode64(
    llvm::IRBuilder<>& b, llvm::LLVMContext& ctx, llvm::Value* base_ptr,
    llvm::Value* idx64,
    PaxCompressedJit::CollapsedProbeAggSpec::CodeEncoding enc) {
  using CodeEnc = PaxCompressedJit::CollapsedProbeAggSpec::CodeEncoding;
  llvm::Type* i64 = llvm::Type::getInt64Ty(ctx);
  if (enc == CodeEnc::kU8Borrowed) {
    llvm::Type* i8 = llvm::Type::getInt8Ty(ctx);
    llvm::Value* p = b.CreateInBoundsGEP(i8, base_ptr, idx64);
    return b.CreateZExt(b.CreateLoad(i8, p), i64);
  }
  llvm::Type* i32 = llvm::Type::getInt32Ty(ctx);
  llvm::Value* p = b.CreateInBoundsGEP(i32, base_ptr, idx64);
  return b.CreateZExt(b.CreateLoad(i32, p), i64);
}

KernelLease<PaxCompressedJit::CollapsedProbeAggFn> BuildCollapsedProbeAggKernel(
    const PaxCompressedJit::CollapsedProbeAggSpec& spec) {
  using CodeEnc = PaxCompressedJit::CollapsedProbeAggSpec::CodeEncoding;
  using ValEnc = PaxCompressedJit::CollapsedProbeAggSpec::ValEncoding;
  using Args = PaxCompressedJit::CollapsedProbeAggArgs;

  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto& cache = *new jit_detail::SingleflightJitCache<
      PaxCompressedJit::CollapsedProbeAggSpec, KernelOwnerPtr,
      CollapsedProbeAggSpecHash>(256, 8ULL * 1024 * 1024);

  auto owner = cache.GetOrCompile(
      spec,
      [spec]() -> KernelOwnerPtr {
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto mod = CreateJitModule("pax_collapsed_probe_agg", *ctx);

        llvm::Type* void_ty = llvm::Type::getVoidTy(*ctx);
        llvm::Type* i8 = llvm::Type::getInt8Ty(*ctx);
        llvm::Type* i16 = llvm::Type::getInt16Ty(*ctx);
        llvm::Type* i32 = llvm::Type::getInt32Ty(*ctx);
        llvm::Type* i64 = llvm::Type::getInt64Ty(*ctx);
        llvm::Type* i128 = llvm::Type::getInt128Ty(*ctx);
        llvm::Type* ptr_ty = llvm::PointerType::getUnqual(*ctx);
        const bool use_slot64 = !spec.sum_needs_i128;
        llvm::StructType* slot_ty =
            use_slot64
                ? llvm::StructType::get(*ctx, {i64, i64, i64, i64})
                : llvm::StructType::get(*ctx, {i64, i64, i128, i128, i128});

        // Internal worker with explicit `noalias readonly` inputs and `noalias`
        // output `slots` so LLVM -O3 can hoist invariants and avoid alias
        // stalls.
        llvm::FunctionType* impl_ty =
            llvm::FunctionType::get(void_ty,
                                    {
                                        ptr_ty,  // 0: join_codes
                                        ptr_ty,  // 1: join_nulls
                                        ptr_ty,  // 2: dict_weights
                                        ptr_ty,  // 3: group_codes
                                        ptr_ty,  // 4: group_nulls
                                        ptr_ty,  // 5: group_remap
                                        ptr_ty,  // 6: val_data
                                        ptr_ty,  // 7: val_nulls
                                        ptr_ty,  // 8: val_dict_ints
                                        ptr_ty,  // 9: slots
                                        i64,     // 10: row_count
                                        i64,     // 11: join_dict_n
                                        i64,     // 12: group_dict_n
                                        i64,     // 13: null_gid
                                        i64,     // 14: val_for_base_or_const
                                        i64,     // 15: val_dict_n
                                        i64,     // 16: sum_abs_lim
                                        ptr_ty,  // 17: out_overflow
                                    },
                                    false);
        llvm::Function* impl_fn =
            llvm::Function::Create(impl_ty, llvm::Function::InternalLinkage,
                                   "collapsed_probe_agg_impl", mod.get());
        impl_fn->addFnAttr(llvm::Attribute::NoInline);
        for (unsigned p = 0; p < 9; ++p) {
          impl_fn->addParamAttr(p, llvm::Attribute::NoAlias);
          impl_fn->addParamAttr(p, llvm::Attribute::ReadOnly);
        }
        impl_fn->addParamAttr(9, llvm::Attribute::NoAlias);
        impl_fn->addParamAttr(17, llvm::Attribute::NoAlias);

        llvm::Value* join_codes = impl_fn->getArg(0);
        llvm::Value* join_nulls = impl_fn->getArg(1);
        llvm::Value* dict_weights = impl_fn->getArg(2);
        llvm::Value* group_codes = impl_fn->getArg(3);
        llvm::Value* group_nulls = impl_fn->getArg(4);
        llvm::Value* group_remap = impl_fn->getArg(5);
        llvm::Value* val_data = impl_fn->getArg(6);
        llvm::Value* val_nulls = impl_fn->getArg(7);
        llvm::Value* val_dict_ints = impl_fn->getArg(8);
        llvm::Value* slots = impl_fn->getArg(9);
        llvm::Value* row_count = impl_fn->getArg(10);
        llvm::Value* join_dict_n = impl_fn->getArg(11);
        llvm::Value* group_dict_n = impl_fn->getArg(12);
        llvm::Value* null_gid = impl_fn->getArg(13);
        llvm::Value* val_for_base_or_const = impl_fn->getArg(14);
        llvm::Value* val_dict_n = impl_fn->getArg(15);
        llvm::Value* sum_abs_lim = impl_fn->getArg(16);
        llvm::Value* out_overflow = impl_fn->getArg(17);

        llvm::BasicBlock* entry =
            llvm::BasicBlock::Create(*ctx, "entry", impl_fn);
        llvm::BasicBlock* exit_bb =
            llvm::BasicBlock::Create(*ctx, "exit", impl_fn);
        const bool emit_bound_check =
            use_slot64 && spec.has_sum && spec.sum_check_bound;
        llvm::BasicBlock* overflow_bb =
            emit_bound_check
                ? llvm::BasicBlock::Create(*ctx, "sum_ovf", impl_fn)
                : nullptr;
        llvm::IRBuilder<> b(entry);

        llvm::Value* zero8 = llvm::ConstantInt::get(i8, 0);
        llvm::Value* zero64 = llvm::ConstantInt::get(i64, 0);
        llvm::Value* one64 = llvm::ConstantInt::get(i64, 1);
        llvm::Value* sentinel_u8 = llvm::ConstantInt::get(i64, 255);
        llvm::Value* zero128 = llvm::ConstantInt::get(i128, 0);

        llvm::Function* prefetch_fn =
            spec.prefetch_dist > 0
                ? IntrinsicDecl(mod.get(), llvm::Intrinsic::prefetch, {ptr_ty})
                : nullptr;

        const bool skip_join_bounds =
            !spec.join_has_null && spec.assume_join_codes_in_bounds;
        const bool skip_group_bounds =
            !spec.group_has_null && spec.assume_group_codes_in_bounds;

        auto emit_row = [&](llvm::Value* idx64, llvm::BasicBlock* cur_bb,
                            llvm::BasicBlock* latch_bb, bool do_prefetch) {
          b.SetInsertPoint(cur_bb);

          // Software prefetch `dict_weights[join_codes[i + prefetch_dist]]`.
          if (do_prefetch) {
            llvm::Value* pf_idx = b.CreateAdd(
                idx64, llvm::ConstantInt::get(i64, spec.prefetch_dist));
            llvm::Value* pf_raw = EmitLoadCollapsedCode64(
                b, *ctx, join_codes, pf_idx, spec.join_code_enc);
            llvm::Value* pf_safe = pf_raw;
            if (!skip_join_bounds) {
              llvm::Value* pf_ok = b.CreateICmpULT(pf_raw, join_dict_n);
              pf_safe = b.CreateSelect(pf_ok, pf_raw, zero64);
            }
            llvm::Value* pf_ptr =
                b.CreateInBoundsGEP(i64, dict_weights, pf_safe);
            b.CreateCall(prefetch_fn, {pf_ptr, llvm::ConstantInt::get(i32, 0),
                                       llvm::ConstantInt::get(i32, 3),
                                       llvm::ConstantInt::get(i32, 1)});
          }

          // 1. Join key NULL bitmap check (if present).
          if (spec.join_has_null && spec.join_has_null_bitmap) {
            llvm::Value* jn =
                b.CreateLoad(i8, b.CreateInBoundsGEP(i8, join_nulls, idx64));
            llvm::BasicBlock* jcode_bb =
                llvm::BasicBlock::Create(*ctx, "jcode", impl_fn);
            b.CreateCondBr(b.CreateICmpEQ(jn, zero8), jcode_bb, latch_bb);
            b.SetInsertPoint(jcode_bb);
          }

          // 2. Join code load + range/sentinel check.
          llvm::Value* jcode = EmitLoadCollapsedCode64(
              b, *ctx, join_codes, idx64, spec.join_code_enc);
          if (!skip_join_bounds) {
            llvm::Value* jvalid = b.CreateICmpULT(jcode, join_dict_n);
            if (spec.join_has_null &&
                spec.join_code_enc == CodeEnc::kU8Borrowed) {
              jvalid = b.CreateAnd(jvalid, b.CreateICmpNE(jcode, sentinel_u8));
            }
            llvm::BasicBlock* weight_bb =
                llvm::BasicBlock::Create(*ctx, "weight", impl_fn);
            b.CreateCondBr(jvalid, weight_bb, latch_bb);
            b.SetInsertPoint(weight_bb);
          }

          // 3. Collapsed probe weight lookup + zero-weight early skip.
          llvm::Value* weight =
              b.CreateLoad(i64, b.CreateInBoundsGEP(i64, dict_weights, jcode));
          llvm::BasicBlock* group_bb =
              llvm::BasicBlock::Create(*ctx, "group", impl_fn);
          b.CreateCondBr(b.CreateICmpNE(weight, zero64), group_bb, latch_bb);

          // 4. Group key resolution -> `gid` (direct array index).
          b.SetInsertPoint(group_bb);
          llvm::Value* gid = nullptr;
          if (skip_group_bounds) {
            llvm::Value* gcode = EmitLoadCollapsedCode64(
                b, *ctx, group_codes, idx64, spec.group_code_enc);
            if (spec.group_has_remap) {
              llvm::Value* remapped32 = b.CreateLoad(
                  i32, b.CreateInBoundsGEP(i32, group_remap, gcode));
              gid = b.CreateZExt(remapped32, i64);
            } else {
              gid = gcode;
            }
          } else if (spec.group_has_remap ||
                     (spec.group_has_null && spec.group_has_null_bitmap)) {
            llvm::BasicBlock* accum_bb =
                llvm::BasicBlock::Create(*ctx, "accum", impl_fn);
            llvm::SmallVector<std::pair<llvm::Value*, llvm::BasicBlock*>, 3>
                gid_incomings;

            llvm::BasicBlock* gdecode_bb = group_bb;
            if (spec.group_has_null && spec.group_has_null_bitmap) {
              llvm::Value* gn =
                  b.CreateLoad(i8, b.CreateInBoundsGEP(i8, group_nulls, idx64));
              gdecode_bb = llvm::BasicBlock::Create(*ctx, "gdecode", impl_fn);
              gid_incomings.emplace_back(null_gid, group_bb);
              b.CreateCondBr(b.CreateICmpNE(gn, zero8), accum_bb, gdecode_bb);
              b.SetInsertPoint(gdecode_bb);
            }

            llvm::Value* gcode = EmitLoadCollapsedCode64(
                b, *ctx, group_codes, idx64, spec.group_code_enc);
            llvm::Value* gvalid = b.CreateICmpULT(gcode, group_dict_n);
            if (spec.group_has_null &&
                spec.group_code_enc == CodeEnc::kU8Borrowed) {
              gvalid = b.CreateAnd(gvalid, b.CreateICmpNE(gcode, sentinel_u8));
            }

            if (spec.group_has_remap) {
              llvm::BasicBlock* gremap_bb =
                  llvm::BasicBlock::Create(*ctx, "gremap", impl_fn);
              gid_incomings.emplace_back(null_gid, gdecode_bb);
              b.CreateCondBr(gvalid, gremap_bb, accum_bb);

              b.SetInsertPoint(gremap_bb);
              llvm::Value* remapped32 = b.CreateLoad(
                  i32, b.CreateInBoundsGEP(i32, group_remap, gcode));
              llvm::Value* remapped64 = b.CreateZExt(remapped32, i64);
              gid_incomings.emplace_back(remapped64, gremap_bb);
              b.CreateBr(accum_bb);
            } else {
              llvm::Value* direct_gid = b.CreateSelect(gvalid, gcode, null_gid);
              gid_incomings.emplace_back(direct_gid, gdecode_bb);
              b.CreateBr(accum_bb);
            }

            b.SetInsertPoint(accum_bb);
            llvm::PHINode* gid_phi = b.CreatePHI(
                i64, static_cast<unsigned>(gid_incomings.size()), "gid");
            for (const auto& [val_in, pred_bb] : gid_incomings) {
              gid_phi->addIncoming(val_in, pred_bb);
            }
            gid = gid_phi;
          } else {
            llvm::Value* gcode = EmitLoadCollapsedCode64(
                b, *ctx, group_codes, idx64, spec.group_code_enc);
            llvm::Value* gvalid = b.CreateICmpULT(gcode, group_dict_n);
            if (spec.group_has_null &&
                spec.group_code_enc == CodeEnc::kU8Borrowed) {
              gvalid = b.CreateAnd(gvalid, b.CreateICmpNE(gcode, sentinel_u8));
            }
            gid = b.CreateSelect(gvalid, gcode, null_gid);
          }

          // 5. Slot pointer & COUNT(*) accumulation.
          llvm::Value* slot_ptr = b.CreateInBoundsGEP(slot_ty, slots, gid);
          if (spec.has_count_star) {
            llvm::Value* cs_ptr = b.CreateStructGEP(slot_ty, slot_ptr, 0);
            llvm::Value* old_cs = b.CreateLoad(i64, cs_ptr);
            b.CreateStore(b.CreateAdd(old_cs, weight), cs_ptr);
          }

          // 6. Value decode + SUM / agg_count accumulation (64-bit fast path or
          //    exact i128 overflow-sound path).
          if (spec.has_sum || spec.track_agg_count) {
            llvm::Value* val64 = nullptr;
            switch (spec.val_enc) {
              case ValEnc::kFlatI64: {
                if (spec.val_has_null) {
                  llvm::Value* vn = b.CreateLoad(
                      i8, b.CreateInBoundsGEP(i8, val_nulls, idx64));
                  llvm::BasicBlock* vload_bb =
                      llvm::BasicBlock::Create(*ctx, "vload", impl_fn);
                  b.CreateCondBr(b.CreateICmpEQ(vn, zero8), vload_bb, latch_bb);
                  b.SetInsertPoint(vload_bb);
                }
                val64 = b.CreateLoad(i64,
                                     b.CreateInBoundsGEP(i64, val_data, idx64));
                break;
              }
              case ValEnc::kForI64: {
                if (spec.val_has_null) {
                  llvm::Value* vn = b.CreateLoad(
                      i8, b.CreateInBoundsGEP(i8, val_nulls, idx64));
                  llvm::BasicBlock* vload_bb =
                      llvm::BasicBlock::Create(*ctx, "vload", impl_fn);
                  b.CreateCondBr(b.CreateICmpEQ(vn, zero8), vload_bb, latch_bb);
                  b.SetInsertPoint(vload_bb);
                }
                if (spec.val_for_width == 0) {
                  val64 = val_for_base_or_const;
                } else if (spec.val_for_width == 1) {
                  llvm::Value* d = b.CreateLoad(
                      i8, b.CreateInBoundsGEP(i8, val_data, idx64));
                  val64 =
                      b.CreateAdd(val_for_base_or_const, b.CreateZExt(d, i64));
                } else if (spec.val_for_width == 2) {
                  llvm::Value* d = b.CreateAlignedLoad(
                      i16, b.CreateInBoundsGEP(i16, val_data, idx64),
                      llvm::Align(1));
                  val64 =
                      b.CreateAdd(val_for_base_or_const, b.CreateZExt(d, i64));
                } else if (spec.val_for_width == 4) {
                  llvm::Value* d = b.CreateAlignedLoad(
                      i32, b.CreateInBoundsGEP(i32, val_data, idx64),
                      llvm::Align(1));
                  val64 =
                      b.CreateAdd(val_for_base_or_const, b.CreateZExt(d, i64));
                } else {
                  // width == 8: raw int64_t stored directly (ignores for_base).
                  val64 = b.CreateAlignedLoad(
                      i64, b.CreateInBoundsGEP(i64, val_data, idx64),
                      llvm::Align(1));
                }
                break;
              }
              case ValEnc::kDictI64U8:
              case ValEnc::kDictI64U32: {
                if (spec.val_has_null && spec.val_has_null_bitmap) {
                  llvm::Value* vn = b.CreateLoad(
                      i8, b.CreateInBoundsGEP(i8, val_nulls, idx64));
                  llvm::BasicBlock* vcode_bb =
                      llvm::BasicBlock::Create(*ctx, "vcode", impl_fn);
                  b.CreateCondBr(b.CreateICmpEQ(vn, zero8), vcode_bb, latch_bb);
                  b.SetInsertPoint(vcode_bb);
                }
                const CodeEnc v_code_enc = (spec.val_enc == ValEnc::kDictI64U8)
                                               ? CodeEnc::kU8Borrowed
                                               : CodeEnc::kU32Vec;
                llvm::Value* vcode = EmitLoadCollapsedCode64(b, *ctx, val_data,
                                                             idx64, v_code_enc);
                llvm::Value* vvalid = b.CreateICmpULT(vcode, val_dict_n);
                if (spec.val_has_null && spec.val_enc == ValEnc::kDictI64U8) {
                  vvalid =
                      b.CreateAnd(vvalid, b.CreateICmpNE(vcode, sentinel_u8));
                }
                llvm::BasicBlock* vload_bb =
                    llvm::BasicBlock::Create(*ctx, "vload", impl_fn);
                b.CreateCondBr(vvalid, vload_bb, latch_bb);
                b.SetInsertPoint(vload_bb);
                val64 = b.CreateLoad(
                    i64, b.CreateInBoundsGEP(i64, val_dict_ints, vcode));
                break;
              }
              case ValEnc::kConstI64: {
                if (spec.val_has_null && spec.val_has_null_bitmap) {
                  llvm::Value* vn = b.CreateLoad(
                      i8, b.CreateInBoundsGEP(i8, val_nulls, idx64));
                  llvm::BasicBlock* vload_bb =
                      llvm::BasicBlock::Create(*ctx, "vload", impl_fn);
                  b.CreateCondBr(b.CreateICmpEQ(vn, zero8), vload_bb, latch_bb);
                  b.SetInsertPoint(vload_bb);
                }
                val64 = val_for_base_or_const;
                break;
              }
              case ValEnc::kNone:
                break;
            }

            if (use_slot64) {
              if (spec.has_sum && val64 != nullptr) {
                if (emit_bound_check) {
                  llvm::Value* shifted = b.CreateAdd(val64, sum_abs_lim);
                  llvm::Value* two_lim = b.CreateShl(sum_abs_lim, one64);
                  llvm::Value* oob = b.CreateICmpUGT(shifted, two_lim);
                  llvm::BasicBlock* sum_ok_bb =
                      llvm::BasicBlock::Create(*ctx, "sum_ok", impl_fn);
                  b.CreateCondBr(oob, overflow_bb, sum_ok_bb);
                  b.SetInsertPoint(sum_ok_bb);
                }
                llvm::Value* prod64 = b.CreateMul(val64, weight);
                llvm::Value* sum_ptr = b.CreateStructGEP(slot_ty, slot_ptr, 1);
                llvm::Value* old_sum = b.CreateLoad(i64, sum_ptr);
                b.CreateStore(b.CreateAdd(old_sum, prod64), sum_ptr);
              }
              if (spec.track_agg_count) {
                llvm::Value* ac_ptr = b.CreateStructGEP(slot_ty, slot_ptr, 2);
                llvm::Value* old_ac = b.CreateLoad(i64, ac_ptr);
                b.CreateStore(b.CreateAdd(old_ac, weight), ac_ptr);
              }
            } else {
              if (spec.track_agg_count) {
                llvm::Value* ac_ptr = b.CreateStructGEP(slot_ty, slot_ptr, 1);
                llvm::Value* old_ac = b.CreateLoad(i64, ac_ptr);
                b.CreateStore(b.CreateAdd(old_ac, weight), ac_ptr);
              }
              if (spec.has_sum && val64 != nullptr) {
                llvm::Value* val128 = b.CreateSExt(val64, i128);
                llvm::Value* w128 = b.CreateZExt(weight, i128);
                llvm::Value* prod = b.CreateMul(val128, w128);

                llvm::Value* sum_ptr = b.CreateStructGEP(slot_ty, slot_ptr, 2);
                llvm::Value* old_sum = b.CreateLoad(i128, sum_ptr);
                b.CreateStore(b.CreateAdd(old_sum, prod), sum_ptr);

                llvm::Value* is_pos = b.CreateICmpSGT(prod, zero128);
                llvm::Value* pos_delta = b.CreateSelect(is_pos, prod, zero128);
                llvm::Value* pos_ptr = b.CreateStructGEP(slot_ty, slot_ptr, 3);
                llvm::Value* old_pos = b.CreateLoad(i128, pos_ptr);
                b.CreateStore(b.CreateAdd(old_pos, pos_delta), pos_ptr);

                llvm::Value* is_neg = b.CreateICmpSLT(prod, zero128);
                llvm::Value* neg_delta = b.CreateSelect(is_neg, prod, zero128);
                llvm::Value* neg_ptr = b.CreateStructGEP(slot_ty, slot_ptr, 4);
                llvm::Value* old_neg = b.CreateLoad(i128, neg_ptr);
                b.CreateStore(b.CreateAdd(old_neg, neg_delta), neg_ptr);
              }
            }
          }

          b.CreateBr(latch_bb);
        };

        llvm::Value* non_empty =
            b.CreateAnd(b.CreateICmpNE(row_count, zero64),
                        b.CreateICmpNE(join_dict_n, zero64));
        llvm::BasicBlock* run_bb =
            llvm::BasicBlock::Create(*ctx, "run", impl_fn);
        b.CreateCondBr(non_empty, run_bb, exit_bb);

        b.SetInsertPoint(run_bb);
        if (spec.prefetch_dist > 0) {
          llvm::Value* pf_dist =
              llvm::ConstantInt::get(i64, spec.prefetch_dist);
          llvm::Value* has_main = b.CreateICmpUGT(row_count, pf_dist);
          llvm::Value* main_n =
              b.CreateSelect(has_main, b.CreateSub(row_count, pf_dist), zero64);

          llvm::BasicBlock* main_hdr =
              llvm::BasicBlock::Create(*ctx, "main_hdr", impl_fn);
          llvm::BasicBlock* main_body =
              llvm::BasicBlock::Create(*ctx, "main_body", impl_fn);
          llvm::BasicBlock* main_latch =
              llvm::BasicBlock::Create(*ctx, "main_latch", impl_fn);
          llvm::BasicBlock* tail_check =
              llvm::BasicBlock::Create(*ctx, "tail_check", impl_fn);
          llvm::BasicBlock* tail_body =
              llvm::BasicBlock::Create(*ctx, "tail_body", impl_fn);
          llvm::BasicBlock* tail_latch =
              llvm::BasicBlock::Create(*ctx, "tail_latch", impl_fn);

          b.CreateCondBr(has_main, main_hdr, tail_check);

          b.SetInsertPoint(main_hdr);
          llvm::PHINode* mi = b.CreatePHI(i64, 2, "mi");
          mi->addIncoming(zero64, run_bb);
          b.CreateBr(main_body);

          emit_row(mi, main_body, main_latch, /*do_prefetch=*/true);

          b.SetInsertPoint(main_latch);
          llvm::Value* next_mi = b.CreateAdd(mi, one64);
          mi->addIncoming(next_mi, main_latch);
          b.CreateCondBr(b.CreateICmpULT(next_mi, main_n), main_hdr,
                         tail_check);

          b.SetInsertPoint(tail_check);
          b.CreateCondBr(b.CreateICmpULT(main_n, row_count), tail_body,
                         exit_bb);

          b.SetInsertPoint(tail_body);
          llvm::PHINode* ti = b.CreatePHI(i64, 2, "ti");
          ti->addIncoming(main_n, tail_check);
          llvm::BasicBlock* tail_work =
              llvm::BasicBlock::Create(*ctx, "tail_work", impl_fn);
          b.CreateBr(tail_work);

          emit_row(ti, tail_work, tail_latch, /*do_prefetch=*/false);

          b.SetInsertPoint(tail_latch);
          llvm::Value* next_ti = b.CreateAdd(ti, one64);
          ti->addIncoming(next_ti, tail_latch);
          b.CreateCondBr(b.CreateICmpULT(next_ti, row_count), tail_body,
                         exit_bb);
        } else {
          llvm::BasicBlock* loop_hdr =
              llvm::BasicBlock::Create(*ctx, "loop_hdr", impl_fn);
          llvm::BasicBlock* loop_body =
              llvm::BasicBlock::Create(*ctx, "loop_body", impl_fn);
          llvm::BasicBlock* loop_latch =
              llvm::BasicBlock::Create(*ctx, "loop_latch", impl_fn);

          b.CreateBr(loop_hdr);

          b.SetInsertPoint(loop_hdr);
          llvm::PHINode* i = b.CreatePHI(i64, 2, "i");
          i->addIncoming(zero64, run_bb);
          b.CreateBr(loop_body);

          emit_row(i, loop_body, loop_latch, /*do_prefetch=*/false);

          b.SetInsertPoint(loop_latch);
          llvm::Value* next_i = b.CreateAdd(i, one64);
          i->addIncoming(next_i, loop_latch);
          b.CreateCondBr(b.CreateICmpULT(next_i, row_count), loop_hdr, exit_bb);
        }

        if (emit_bound_check) {
          b.SetInsertPoint(overflow_bb);
          b.CreateStore(llvm::ConstantInt::get(i8, 1), out_overflow);
          b.CreateRetVoid();
        }

        b.SetInsertPoint(exit_bb);
        b.CreateRetVoid();

        // External C-ABI wrapper `void collapsed_probe_agg(const Args* args)`.
        llvm::FunctionType* wrap_ty =
            llvm::FunctionType::get(void_ty, {ptr_ty}, false);
        llvm::Function* wrap_fn =
            llvm::Function::Create(wrap_ty, llvm::Function::ExternalLinkage,
                                   "collapsed_probe_agg", mod.get());
        wrap_fn->addParamAttr(0, llvm::Attribute::ReadOnly);

        llvm::BasicBlock* w_entry =
            llvm::BasicBlock::Create(*ctx, "entry", wrap_fn);
        llvm::IRBuilder<> wb(w_entry);
        llvm::Value* args_ptr = wrap_fn->getArg(0);

        auto load_field = [&](size_t byte_off, llvm::Type* ty) -> llvm::Value* {
          llvm::Value* p =
              wb.CreateConstInBoundsGEP1_64(i8, args_ptr, byte_off);
          return wb.CreateLoad(ty, p);
        };

        llvm::Value* a_join_codes =
            load_field(offsetof(Args, join_codes), ptr_ty);
        llvm::Value* a_join_nulls =
            load_field(offsetof(Args, join_nulls), ptr_ty);
        llvm::Value* a_dict_weights =
            load_field(offsetof(Args, dict_weights), ptr_ty);
        llvm::Value* a_join_dict_n =
            wb.CreateZExt(load_field(offsetof(Args, join_dict_n), i32), i64);

        llvm::Value* a_group_codes =
            load_field(offsetof(Args, group_codes), ptr_ty);
        llvm::Value* a_group_nulls =
            load_field(offsetof(Args, group_nulls), ptr_ty);
        llvm::Value* a_group_remap =
            load_field(offsetof(Args, group_remap), ptr_ty);
        llvm::Value* a_group_dict_n =
            wb.CreateZExt(load_field(offsetof(Args, group_dict_n), i32), i64);
        llvm::Value* a_null_gid =
            wb.CreateZExt(load_field(offsetof(Args, null_gid), i32), i64);

        llvm::Value* a_val_data = load_field(offsetof(Args, val_data), ptr_ty);
        llvm::Value* a_val_nulls =
            load_field(offsetof(Args, val_nulls), ptr_ty);
        llvm::Value* a_val_dict_ints =
            load_field(offsetof(Args, val_dict_ints), ptr_ty);
        llvm::Value* a_val_base_const =
            load_field(offsetof(Args, val_for_base_or_const), i64);
        llvm::Value* a_val_dict_n =
            wb.CreateZExt(load_field(offsetof(Args, val_dict_n), i32), i64);

        llvm::Value* a_row_count = load_field(offsetof(Args, row_count), i64);
        llvm::Value* a_slots = load_field(
            use_slot64 ? offsetof(Args, slots64) : offsetof(Args, slots),
            ptr_ty);
        llvm::Value* a_sum_abs_lim =
            load_field(offsetof(Args, sum_abs_lim), i64);
        llvm::Value* a_out_overflow =
            load_field(offsetof(Args, out_overflow), ptr_ty);

        llvm::CallInst* call = wb.CreateCall(
            impl_fn, {a_join_codes, a_join_nulls, a_dict_weights, a_group_codes,
                      a_group_nulls, a_group_remap, a_val_data, a_val_nulls,
                      a_val_dict_ints, a_slots, a_row_count, a_join_dict_n,
                      a_group_dict_n, a_null_gid, a_val_base_const,
                      a_val_dict_n, a_sum_abs_lim, a_out_overflow});
        call->setTailCall(true);
        wb.CreateRetVoid();

        return CompileKernelOwner(std::move(mod), std::move(ctx),
                                  "collapsed_probe_agg",
                                  "pax_collapsed_probe_agg");
      },
      KernelOwnerBytes);
  return KernelLease<PaxCompressedJit::CollapsedProbeAggFn>(std::move(owner));
}

#endif  // TINYLAMB_HAS_LLVM

}  // namespace

PaxCompressedJit::CollapsedProbeAggFn
PaxCompressedJit::GetCollapsedProbeAggKernel(
    const CollapsedProbeAggSpec& spec) {
  if (!ValidateCollapsedProbeAggSpec(spec)) {
    return nullptr;
  }
#ifdef TINYLAMB_HAS_LLVM
  return BuildCollapsedProbeAggKernel(spec).fn;
#else
  return nullptr;
#endif
}

bool PaxCompressedJit::CollapsedProbeAggChunk(
    const CollapsedProbeAggSpec& spec, const CollapsedProbeAggArgs& args) {
  using ValEnc = CollapsedProbeAggSpec::ValEncoding;
  if (!ValidateCollapsedProbeAggSpec(spec)) {
    return false;
  }
  if (args.row_count == 0 || args.join_dict_n == 0) {
    return true;
  }
  if (args.join_codes == nullptr || args.dict_weights == nullptr ||
      args.group_codes == nullptr) {
    return false;
  }
  if (spec.sum_needs_i128 ? (args.slots == nullptr)
                          : (args.slots64 == nullptr)) {
    return false;
  }
  if (!spec.sum_needs_i128 && spec.has_sum && spec.sum_check_bound &&
      args.out_overflow == nullptr) {
    return false;
  }
  if (spec.join_has_null && spec.join_has_null_bitmap &&
      args.join_nulls == nullptr) {
    return false;
  }
  if (spec.group_has_null && spec.group_has_null_bitmap &&
      args.group_nulls == nullptr) {
    return false;
  }
  if (spec.group_has_remap && args.group_remap == nullptr) {
    return false;
  }
  if (spec.has_sum || spec.track_agg_count) {
    switch (spec.val_enc) {
      case ValEnc::kFlatI64:
        if (args.val_data == nullptr ||
            (spec.val_has_null && args.val_nulls == nullptr)) {
          return false;
        }
        break;
      case ValEnc::kForI64:
        if ((spec.val_for_width != 0 && args.val_data == nullptr) ||
            (spec.val_has_null && args.val_nulls == nullptr)) {
          return false;
        }
        break;
      case ValEnc::kDictI64U8:
      case ValEnc::kDictI64U32:
        if (args.val_data == nullptr ||
            (args.val_dict_n > 0 && args.val_dict_ints == nullptr) ||
            (spec.val_has_null && spec.val_has_null_bitmap &&
             args.val_nulls == nullptr)) {
          return false;
        }
        break;
      case ValEnc::kConstI64:
        if (spec.val_has_null && spec.val_has_null_bitmap &&
            args.val_nulls == nullptr) {
          return false;
        }
        break;
      case ValEnc::kNone:
        return false;
    }
  }
#ifdef TINYLAMB_HAS_LLVM
  auto fn = BuildCollapsedProbeAggKernel(spec);
  if (fn == nullptr) {
    return false;
  }
  fn(&args);
  return true;
#else
  return false;
#endif
}

}  // namespace tinylamb
