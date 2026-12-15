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

#include "common/hash.hpp"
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
  return LookupTlsKernelLease<BitWeaveMaskFn>(
      g_bw_mask_cache, tl_cache, key, compile_ms,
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
      });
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
  return LookupTlsKernelLease<Dict64MaskFn>(
      g_dict64_mask_cache, tl_cache, key, compile_ms,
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

// ============================================================================
// Tier A Direct Compressed-Domain LLVM IR Kernels:
//   - kPlain   (SIMD bswap64 filter+sum & mask)
//   - kForBp   (byte-width-specialized mask kernel)
//   - kRle     (O(runs) run-length filter+sum & mask)
// ============================================================================

using PlainMaskFn = uint32_t (*)(const uint8_t* data, uint32_t n, int64_t lo,
                                 int64_t hi, uint64_t* mask_words);
using ForBpMaskFn = uint32_t (*)(const uint8_t* payload, uint32_t n,
                                 uint64_t u_lo, uint64_t u_span,
                                 uint64_t* mask_words);

// ============================================================================
// Tier B Universal L1-Stack Compressed-State LLVM IR Kernels (11 schemes)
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
  kBitWeaveDenseBitset = 6,
  kForBpDenseBitset = 7,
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

KernelLease<PlainMaskFn> GetPlainMaskKernel(bool and_mode, double* compile_ms) {
  const uint64_t key = MakeUniversalKernelKey(UniversalKernelKind::kPlainMask,
                                              and_mode ? 1U : 0U);
  return LookupUniversalKernelLease<PlainMaskFn>(key, compile_ms, [and_mode]() {
    JitKernelUnit u("pax_plain_mask");
    auto& ctx = u.ctx;
    auto& mod = u.mod;
    auto& b = u.b;
    auto* i32 = u.i32;
    auto* i64 = u.i64;
    auto* fn = u.CreateFn(i32, {u.ptr, i32, i64, i64, u.ptr});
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

    return u.Compile();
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

    // Universal compressed-domain VARCHAR JIT for kPlain, kFsst, and >64-entry
    // dictionaries.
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
  // kFsst or >64 distinct entries).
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
      for (uint32_t wi = 0; wi < nwords; ++wi) {
        const uint32_t rem = n - (wi * 64);
        mask_words[wi] = (rem >= 64) ? ~0ULL : ((uint64_t{1} << rem) - 1ULL);
      }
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
    if (const std::optional<uint32_t> alp_alive = TryFilterZeroExcAlpSlice(
            reg, pred, and_mode, mask_words, stats,
            /*record_telemetry=*/false, /*standalone_subregion=*/false);
        alp_alive.has_value()) {
      return finish_mask(*alp_alive);
    }
    // Universal L1-stack LLVM ORC JIT for ALL DOUBLE schemes (kPlain, kConst,
    // kRle, kDict, kOpDict, kChimp128, etc.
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
      });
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
  return LookupTlsKernelLease<Q1DoubleFusedFn>(
      g_q1_double_cache, tl_cache, key, compile_ms,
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
      });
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
// Covers all 11 retained PaxChunk::Scheme encodings (INT64/DATE, DOUBLE,
// VARCHAR).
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

namespace {

constexpr bool IsUnsupportedNativeTypeTag(uint8_t vt_raw) noexcept {
  return vt_raw == static_cast<uint8_t>(ValueType::kStruct) ||
         vt_raw == static_cast<uint8_t>(ValueType::kArray) ||
         vt_raw == static_cast<uint8_t>(ValueType::kNumeric);
}

constexpr bool IsNumericNativeTypeTag(uint8_t vt_raw) noexcept {
  return vt_raw == static_cast<uint8_t>(ValueType::kInt64) ||
         vt_raw == static_cast<uint8_t>(ValueType::kDate) ||
         vt_raw == static_cast<uint8_t>(ValueType::kDouble);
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
    if (standalone_subregion) {
      RecordDirectCompressed(st, reg.scheme, PaxJitOpKind::kFilterIntMask);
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
      for (uint32_t wi = 0; wi < nwords; ++wi) {
        const uint32_t rem = n - (wi * 64);
        mask_words[wi] = (rem >= 64) ? ~0ULL : ((uint64_t{1} << rem) - 1ULL);
      }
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
        auto read_const_double = [](const RegionSlice& s,
                                    double* out) noexcept {
          if (s.scheme != PaxChunk::Scheme::kConst || s.Size() < 8) {
            return false;
          }
          const uint64_t raw_bits = ReadBE64(s.begin);
          std::memcpy(out, &raw_bits, sizeof(*out));
          return true;
        };
        double c0_dbl = 0.0;
        if (read_const_double(agg0_subs[si], &c0_dbl)) {
          double c1_dbl = 0.0;
          double c2_dbl = 0.0;
          double term = 0.0;
          bool const_ok = false;
          switch (agg.shape) {
            case PaxDoubleAggShape::kSingleCol:
              term = c0_dbl;
              const_ok = true;
              break;
            case PaxDoubleAggShape::kMulTwoCols:
              if (has_c1 && read_const_double(agg1_subs[si], &c1_dbl)) {
                term = c0_dbl * c1_dbl;
                const_ok = true;
              }
              break;
            case PaxDoubleAggShape::kMulConstMinusCol:
              if (has_c1 && read_const_double(agg1_subs[si], &c1_dbl)) {
                term = c0_dbl * (agg.k0 - c1_dbl);
                const_ok = true;
              }
              break;
            case PaxDoubleAggShape::kMulConstMinusColMulConstPlusCol:
              if (has_c1 && has_c2 &&
                  read_const_double(agg1_subs[si], &c1_dbl) &&
                  read_const_double(agg2_subs[si], &c2_dbl)) {
                term = c0_dbl * (agg.k0 - c1_dbl) * (agg.k1 + c2_dbl);
                const_ok = true;
              }
              break;
            case PaxDoubleAggShape::kCountStar:
              break;
          }
          if (const_ok) {
            RecordDirectCompressed(&w.stats, agg0_subs[si].scheme,
                                   PaxJitOpKind::kFusedDoubleAgg,
                                   /*bump_executed=*/false);
            double local_sum = 0.0;
            for (uint32_t r = 0; r < alive; ++r) {
              local_sum += term;
            }
            w.sum += local_sum;
            continue;
          }
        }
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
    return PopcountMaskWords(mask_words, nwords);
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
    const bool allow_rc = rc <= PaxChunk::kRowGroupSize;
    if (scheme_raw >= kPaxSchemeCount || !allow_rc || blen > raw.size() - pos) {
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

template <typename EvalSliceFn>
bool FilterNativeBlockSubRegions(std::span<const uint8_t> raw_bytes,
                                 uint32_t row_count, bool and_mode,
                                 uint64_t* mask_words, uint32_t* alive_out,
                                 PaxJitStats* stats, EvalSliceFn&& eval_slice) {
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
      std::array<uint64_t, (PaxChunk::kRowGroupSize + 63) / 64> tmp_stack{};
      std::vector<uint64_t> tmp_heap;
      const uint32_t tmp_nw = (n + 63) / 64;
      uint64_t* tmp_m = tmp_stack.data();
      if (tmp_nw > tmp_stack.size()) {
        tmp_heap.assign(tmp_nw, 0ULL);
        tmp_m = tmp_heap.data();
      }
      if (and_mode) {
        for (uint32_t i = 0; i < n; ++i) {
          const uint32_t g = row_base + i;
          if (((mask_words[g >> 6] >> (g & 63)) & 1ULL) != 0) {
            tmp_m[i >> 6] |= (1ULL << (i & 63));
          }
        }
      }
      const uint32_t sub_alive = eval_slice(reg, tmp_m, st);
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
    total_alive += eval_slice(reg, sub_mask, st);
    row_base += n;
  }
  *alive_out = total_alive;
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
  return FilterNativeBlockSubRegions(
      raw_bytes, row_count, and_mode, mask_words, alive_out, stats,
      [&](const RegionSlice& reg, uint64_t* dst_mask, PaxJitStats* st) {
        return FilterDenseBitsetSlice(reg, reg.rows, pred, and_mode, dst_mask,
                                      st);
      });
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
  const ClosedRange r = NormalizeRange(pred);
  const uint32_t total_nw = (row_count + 63) / 64;
  if (r.empty) {
    std::memset(mask_words, 0, total_nw * sizeof(uint64_t));
    *alive_out = 0;
    return true;
  }
  return FilterNativeBlockSubRegions(
      raw_bytes, row_count, and_mode, mask_words, alive_out, stats,
      [&](const RegionSlice& reg, uint64_t* dst_mask, PaxJitStats* st) {
        return FilterMaskIntSlice(reg, r, and_mode, dst_mask, st,
                                  /*standalone_subregion=*/true);
      });
}

bool PaxCompressedJit::FilterBytesInNativeBlock(
    std::span<const uint8_t> raw_bytes, uint32_t row_count,
    const PaxVarcharInPred& pred, bool and_mode, uint64_t* mask_words,
    uint32_t* alive_out, PaxJitStats* stats) {
  if (mask_words == nullptr || alive_out == nullptr || raw_bytes.size() < 8 ||
      raw_bytes[0] != 1U) {
    return false;
  }
  const auto col_type = static_cast<ValueType>(raw_bytes[1]);
  if (col_type != ValueType::kBytes && col_type != ValueType::kVarChar) {
    return false;
  }
  if (row_count == 0) {
    std::array<RegionSlice, 32> stack_subs;
    std::vector<RegionSlice> overflow_subs;
    uint32_t sub_count = 0;
    if (!ParseRawSubRegionsZeroAlloc(raw_bytes, 0, &stack_subs, &overflow_subs,
                                     &sub_count)) {
      return false;
    }
    *alive_out = 0;
    return true;
  }
  const uint32_t total_nw = (row_count + 63) / 64;
  if (pred.values.empty()) {
    std::array<RegionSlice, 32> stack_subs;
    std::vector<RegionSlice> overflow_subs;
    uint32_t sub_count = 0;
    if (!ParseRawSubRegionsZeroAlloc(raw_bytes, row_count, &stack_subs,
                                     &overflow_subs, &sub_count)) {
      return false;
    }
    std::memset(mask_words, 0, total_nw * sizeof(uint64_t));
    *alive_out = 0;
    return true;
  }
  return FilterNativeBlockSubRegions(
      raw_bytes, row_count, and_mode, mask_words, alive_out, stats,
      [&](const RegionSlice& reg, uint64_t* dst_mask, PaxJitStats* st) {
        return FilterMaskVarcharSlice(reg, pred, and_mode, dst_mask, st,
                                      /*standalone_subregion=*/true);
      });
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
  if (raw_bytes.size() < 8 || IsNumericNativeTypeTag(raw_bytes[1]) ||
      !ParseRawSubRegionsZeroAlloc(raw_bytes, row_count, &stack_subs,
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

  // Per-symbol lifted Shift-And transition for FSST:
  //   hit  = self_hit || ((state & hit_in) != 0)
  //   next = ((state << slen) & and_m) | or_m
  struct FsstSymOp {
    uint64_t and_m{0};
    uint64_t or_m{0};
    uint64_t hit_in{0};
    uint8_t slen{0};
    uint8_t self_hit{0};
  };
  std::array<FsstSymOp, 256> sym_ops{};
  std::string expand_buf;
  expand_buf.reserve(512);
  uint32_t row_base = 0;

  for (uint32_t si = 0; si < sub_count; ++si) {
    const RegionSlice& reg = subs[si];
    const uint32_t sub_n = reg.rows;
    const uint8_t* sub_nulls = nulls != nullptr ? (nulls + row_base) : nullptr;

    if (reg.scheme == PaxChunk::Scheme::kFsst) {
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
        sym_ops[c] = FsstSymOp{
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
            const FsstSymOp& op = sym_ops[fc];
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
  if (raw_bytes.size() < 8 || IsNumericNativeTypeTag(raw_bytes[1]) ||
      !ParseRawSubRegionsZeroAlloc(raw_bytes, row_count, &stack_subs,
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

}  // namespace tinylamb
