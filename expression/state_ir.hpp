/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_STATE_IR_HPP
#define TINYLAMB_EXPRESSION_STATE_IR_HPP
#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <span>
#include <type_traits>
#include <vector>

#if defined(__SSE2__)
#include <emmintrin.h>
#elif defined(__aarch64__)
#include <arm_neon.h>
#endif

#include "common/hash.hpp"
#include "common/platform/int128_conversion.hpp"
#include "type/date.hpp"

namespace tinylamb {
// SUM and AVG use the same typed sum and non-null count transition. Only
// the consumer finalizes (range-checks SUM or divides for AVG).
enum class JitStageAggKind : uint8_t {
  kCountStar = 0,
  kCountExpr = 1,
  kSumInt64 = 2,
  kMinInt64 = 3,
  kMaxInt64 = 4,
  kSumDouble = 5,
  kMinDouble = 6,
  kMaxDouble = 7,
};

// Compile-time specification of one aggregate in a unified grouped-agg stage
// (`JitInt64Kernels::CompileGroupedAggStage`) and its packed `AggStateLayout`.
struct JitGroupAggSpec {
  JitStageAggKind kind{JitStageAggKind::kCountStar};
  // Static runtime kind byte matching CompactState::kKind* (1=Int64, 2=Date,
  // 3=Double, 6=Time). Ignored for kCountStar / kCountExpr and when
  // `polymorphic` is true.
  uint8_t meta_kind_byte{0};
  // True when the aggregate column may contain nulls in this batch.
  bool nullable{false};
  // Computed columns have already been compacted into logical row order.
  bool logical{};
  // When true, SUM/AVG(double) starts inline as kKindDouble (tag 3) using
  // Knuth TwoSum and only bails out for lazy promotion to ExactF64Sum (tag 5)
  // when rounding error is non-zero or input/sum is non-finite.
  bool lazy_exact_f64{false};
  // When true, allocates an 8B int64_t count word inside the packed record
  // (always allocated for kCountStar/kCountExpr; needed for AVG or callers that
  // track per-slot counts explicitly).
  bool needs_count{false};
  // When true, input type may vary across chunks/workers; reserves a 1B tag
  // byte and full 24B lo/hi/count payload instead of header bitmasks.
  bool polymorphic{false};
  // When true, reserves a 1B decimal scale byte inside the packed record
  // (used by CompactState for kKindDec64 / kKindDec128 NUMERIC slots).
  bool needs_scale{false};
  bool operator==(const JitGroupAggSpec&) const = default;
};

// Maximum aggregates accepted by a single unified ungrouped reduce stage
// (`JitInt64Kernels::CompileReduceStage`).
inline constexpr size_t kMaxReduceStageAggs = 16;

// Binding of one aggregate in a unified `StageProgram` reduce stage (Slice A).
struct StageAggBinding {
  static constexpr uint32_t kDirectInput = UINT32_MAX;

  JitGroupAggSpec spec{};
  // Index into `exprs` passed to CompileReduceStage, or `kDirectInput` to read
  // directly from `direct_vals[agg_index]` / `direct_nulls[agg_index]` without
  // a LambScalar frame.
  uint32_t expr_index{kDirectInput};
  // Root index inside `exprs[expr_index]` (supports multi-root shared DAGs
  // such as `ChildStages::dag`). Must be 0 when `expr_index == kDirectInput`
  // or when `exprs[expr_index]` is single-root.
  uint32_t root_index{0};
  bool operator==(const StageAggBinding&) const = default;
};

// Caller/stack-owned out-of-window and special-lane (`NaN`/`±Inf`/subnormal)
// spill buffer for K5b (K13/L11). Never flushed until after the tile's SQL
// error barrier passes, keeping state intact on error/replay.
struct ExactF64MissBuf {
  uint64_t* bits{nullptr};     // raw IEEE-754 bit patterns
  uint16_t* agg_idx{nullptr};  // owning aggregate ordinal in [0, na)
  uint32_t capacity{0};
  uint32_t count{0};
};

// Per-`kSumDouble` adaptive K5b window state (caller-owned, one per spec).
struct K5bWindowHint {
  // Starting limb `w0` in [1, 61], or -1 to auto-select from the first normal
  // finite non-zero lane observed (persisted back in-place).
  int8_t w0{-1};
  // 0 = auto (3 for <= 2 SUM(DOUBLE), 2 for >= 3 SUM(DOUBLE), written back on
  // first run); 2 (32-bit exponent span, [w0*32+1, w0*32+32]); or 3 (64-bit
  // exponent span, [w0*32+1, w0*32+64]). Auto-promoted 2 -> 3 when tile OOW
  // rate exceeds 2%.
  uint8_t limbs{0};
};

// Packed per-group aggregate record layout shared by
// `JitInt64Kernels::{Compile,Run}GroupedAggStage` and
// `OocGroupAggSink::CompactState` (replaces the fixed 24B `JitGroupAggSlot`
// plus separate 1B/slot `metas` array):
//   * Header (8B aligned): optional `non_empty`, `exact_promoted`, `saw_nan`
//     bitmasks. K4 packs all three into a single 8B word (all offsets 0,
//     disjoint shifted bit indices, `non_empty_words = 1`, `exact_words =
//     nan_words = 0`) whenever `ne_bits + ex_bits + nan_bits <= 64` (0B when
//     none are needed); wider records use separate 8B-aligned word arrays.
//   * Payload (8B aligned fields):
//       - COUNT(*) / COUNT(x): 8B count
//       - MIN / MAX (static):  8B value (+8B if needs_count)
//       - SUM(DOUBLE) (static):8B double / ExactF64Sum* (+8B for AVG count)
//       - SUM(INT64) (static): 16B lo/hi Int128 (+8B for AVG count)
//       - polymorphic:         24B lo/hi/count + 1B tag byte
//   * Trailing packed 1B tag bytes (only when `any_tag == true`), padded to
//     `kRecordAlign` (8B).
struct AggFieldLayout {
  JitStageAggKind kind{JitStageAggKind::kCountStar};
  uint8_t static_kind{0};
  bool has_count{false};
  bool has_value{false};
  bool has_high{false};
  bool has_tag{false};
  bool has_scale{false};
  bool has_exact_bit{false};
  bool has_nan_bit{false};
  bool needs_non_empty_bit{false};
  uint16_t non_empty_bit{0};
  uint16_t exact_bit{0};
  uint16_t nan_bit{0};
  uint32_t value_offset{0};
  uint32_t high_offset{0};
  uint32_t count_offset{0};
  uint32_t tag_offset{0};
  uint32_t scale_offset{0};
  uint8_t payload_bytes{0};
  bool operator==(const AggFieldLayout&) const = default;
};

struct AggStateLayout {
  static constexpr uint32_t kRecordAlign = 8;
  uint32_t non_empty_offset{0};
  uint32_t non_empty_words{0};
  uint32_t exact_offset{0};
  uint32_t exact_words{0};
  uint32_t nan_offset{0};
  uint32_t nan_words{0};
  uint32_t record_bytes{0};
  bool any_tag{false};
  std::vector<AggFieldLayout> fields;

  [[nodiscard]] static constexpr uint8_t DefaultStaticKind(
      JitStageAggKind kind) noexcept {
    switch (kind) {
      case JitStageAggKind::kSumInt64:
      case JitStageAggKind::kMinInt64:
      case JitStageAggKind::kMaxInt64:
        return 1U;  // kKindInt64
      case JitStageAggKind::kSumDouble:
      case JitStageAggKind::kMinDouble:
      case JitStageAggKind::kMaxDouble:
        return 3U;  // kKindDouble
      case JitStageAggKind::kCountStar:
      case JitStageAggKind::kCountExpr:
        return 0U;
    }
    return 0U;
  }

  [[nodiscard]] static constexpr bool IsDoubleExtreme(
      JitStageAggKind kind) noexcept {
    return kind == JitStageAggKind::kMinDouble ||
           kind == JitStageAggKind::kMaxDouble;
  }

  [[nodiscard]] static AggStateLayout Build(
      std::span<const JitGroupAggSpec> specs) {
    AggStateLayout layout;
    layout.fields.resize(specs.size());
    uint16_t ne_bits = 0;
    uint16_t ex_bits = 0;
    uint16_t nan_bits = 0;
    for (size_t i = 0; i < specs.size(); ++i) {
      const auto& s = specs[i];
      auto& f = layout.fields[i];
      if (s.polymorphic) {
        // Canonicalize kind so polymorphic 24B+tag layouts compare equal
        // regardless of the chunk's runtime value type.
        f.has_tag = true;
        f.has_scale = s.needs_scale;
        f.has_value = true;
        f.has_high = true;
        f.has_count = true;
        f.payload_bytes = 24;
        layout.any_tag = true;
        continue;
      }
      f.kind = s.kind;
      const bool is_count = s.kind == JitStageAggKind::kCountStar ||
                            s.kind == JitStageAggKind::kCountExpr;
      if (is_count) {
        f.has_count = true;
        f.payload_bytes = 8;
        continue;
      }
      f.static_kind =
          s.meta_kind_byte != 0 ? s.meta_kind_byte : DefaultStaticKind(s.kind);
      f.has_scale = s.needs_scale;
      f.has_value = true;
      f.has_high = s.kind == JitStageAggKind::kSumInt64;
      f.has_count = s.needs_count;
      f.has_exact_bit =
          s.kind == JitStageAggKind::kSumDouble && s.lazy_exact_f64;
      f.has_nan_bit = IsDoubleExtreme(s.kind);
      f.needs_non_empty_bit = !f.has_count;
      if (f.needs_non_empty_bit) f.non_empty_bit = ne_bits++;
      if (f.has_exact_bit) f.exact_bit = ex_bits++;
      if (f.has_nan_bit) f.nan_bit = nan_bits++;
      f.payload_bytes = static_cast<uint8_t>((f.has_value ? 8U : 0U) +
                                             (f.has_high ? 8U : 0U) +
                                             (f.has_count ? 8U : 0U));
    }

    uint32_t off = 0;
    const uint32_t total_hdr_bits = static_cast<uint32_t>(ne_bits) +
                                    static_cast<uint32_t>(ex_bits) +
                                    static_cast<uint32_t>(nan_bits);
    if (total_hdr_bits <= 64U) {
      const uint16_t ex_shift = ne_bits;
      const auto nan_shift = static_cast<uint16_t>(ne_bits + ex_bits);
      for (auto& f : layout.fields) {
        if (f.has_exact_bit) {
          f.exact_bit = static_cast<uint16_t>(f.exact_bit + ex_shift);
        }
        if (f.has_nan_bit) {
          f.nan_bit = static_cast<uint16_t>(f.nan_bit + nan_shift);
        }
      }
      layout.non_empty_offset = 0;
      layout.exact_offset = 0;
      layout.nan_offset = 0;
      layout.non_empty_words = total_hdr_bits > 0U ? 1U : 0U;
      layout.exact_words = 0;
      layout.nan_words = 0;
      off = layout.non_empty_words * 8U;
    } else {
      layout.non_empty_offset = off;
      layout.non_empty_words = (ne_bits + 63U) / 64U;
      off += layout.non_empty_words * 8U;
      layout.exact_offset = off;
      layout.exact_words = (ex_bits + 63U) / 64U;
      off += layout.exact_words * 8U;
      layout.nan_offset = off;
      layout.nan_words = (nan_bits + 63U) / 64U;
      off += layout.nan_words * 8U;
    }

    for (auto& f : layout.fields) {
      if (!f.has_tag && (f.kind == JitStageAggKind::kCountStar ||
                         f.kind == JitStageAggKind::kCountExpr)) {
        f.count_offset = off;
        f.value_offset = off;
        off += 8U;
        continue;
      }
      if (f.has_value) {
        f.value_offset = off;
        off += 8U;
      }
      if (f.has_high) {
        f.high_offset = off;
        off += 8U;
      }
      if (f.has_count) {
        f.count_offset = off;
        off += 8U;
      }
    }
    for (auto& f : layout.fields) {
      if (f.has_tag) {
        f.tag_offset = off;
        off += 1U;
      }
    }
    for (auto& f : layout.fields) {
      if (f.has_scale) {
        f.scale_offset = off;
        off += 1U;
      }
    }
    const uint32_t rem = off % kRecordAlign;
    layout.record_bytes = rem == 0 ? off : off + (kRecordAlign - rem);
    return layout;
  }

  [[nodiscard]] bool operator==(const AggStateLayout&) const = default;

  [[nodiscard]] static bool TestBit(const uint8_t* rec, uint32_t base_off,
                                    uint16_t bit) noexcept {
    uint64_t word = 0;
    std::memcpy(&word, rec + base_off + (static_cast<size_t>(bit >> 6) * 8U),
                sizeof(word));
    return ((word >> (bit & 63U)) & 1ULL) != 0ULL;
  }
  static void SetBit(uint8_t* rec, uint32_t base_off, uint16_t bit) noexcept {
    const size_t pos = base_off + (static_cast<size_t>(bit >> 6) * 8U);
    uint64_t word = 0;
    std::memcpy(&word, rec + pos, sizeof(word));
    word |= (uint64_t{1} << (bit & 63U));
    std::memcpy(rec + pos, &word, sizeof(word));
  }
  static void ClearBit(uint8_t* rec, uint32_t base_off, uint16_t bit) noexcept {
    const size_t pos = base_off + (static_cast<size_t>(bit >> 6) * 8U);
    uint64_t word = 0;
    std::memcpy(&word, rec + pos, sizeof(word));
    word &= ~(uint64_t{1} << (bit & 63U));
    std::memcpy(rec + pos, &word, sizeof(word));
  }
  [[nodiscard]] static int64_t LoadI64(const uint8_t* rec,
                                       uint32_t off) noexcept {
    int64_t v = 0;
    std::memcpy(&v, rec + off, sizeof(v));
    return v;
  }
  static void StoreI64(uint8_t* rec, uint32_t off, int64_t v) noexcept {
    std::memcpy(rec + off, &v, sizeof(v));
  }
  [[nodiscard]] static platform::Int128 LoadInt128(
      const uint8_t* rec, const AggFieldLayout& f) noexcept {
    const auto lo = static_cast<uint64_t>(LoadI64(rec, f.value_offset));
    const auto hi = static_cast<uint64_t>(LoadI64(rec, f.high_offset));
    return static_cast<platform::Int128>(
        (static_cast<platform::UInt128>(hi) << 64) | lo);
  }
  static void StoreInt128(uint8_t* rec, const AggFieldLayout& f,
                          platform::Int128 total) noexcept {
    StoreI64(rec, f.value_offset, static_cast<int64_t>(total));
    StoreI64(rec, f.high_offset, static_cast<int64_t>(total >> 64));
  }

  // Sound minimum row count consistent with a signed Int128 SUM partial value
  // (satisfies INT64_MIN * count <= total <= INT64_MAX * count for
  // AggAcc::MergeSerializedPartialState validation when count is omitted).
  [[nodiscard]] static constexpr int64_t MinCountForSignedInt128Sum(
      platform::Int128 total) noexcept {
    if (total == 0) return 1;
    if (total > 0) {
      const auto mag = static_cast<platform::UInt128>(total);
      constexpr auto kMax =
          static_cast<platform::UInt128>(std::numeric_limits<int64_t>::max());
      const auto min_c = (mag - 1) / kMax + 1;
      return min_c > kMax ? std::numeric_limits<int64_t>::max()
                          : static_cast<int64_t>(min_c);
    }
    const auto mag =
        platform::UInt128{0} - static_cast<platform::UInt128>(total);
    constexpr auto kMax =
        static_cast<platform::UInt128>(std::numeric_limits<int64_t>::max());
    constexpr auto kMaxNeg = kMax + 1;
    const auto min_c = (mag - 1) / kMaxNeg + 1;
    return min_c > kMax ? std::numeric_limits<int64_t>::max()
                        : static_cast<int64_t>(min_c);
  }
};

// Shared open-addressed join hash-table storage records used by
// `PipelineJoinHashIndex` alongside Tier C0 `ProbeFlatAoS16Batch`.
// Arena allocation, resize, and spill stay with the owner.
struct LowProbe {
  struct Entry {
    size_t row, next;
  };
  enum class InsertResult : uint64_t { kExisting, kNew, kOverflow };
  struct Slice {
    uint64_t offset, length;
  };
};

// K12: 16-byte colocated open-addressing INT64 bucket slot (4 per 64B cache
// line). Co-locates `key` and `head` so a probe incurs 1 cache miss instead of
// 2 disjoint SoA accesses (`heads[]` + `keys[]`). `head == kEmpty` marks an
// empty slot, so every `int64_t` value is valid without a key sentinel.
struct alignas(16) FlatAoS16Slot {
  static constexpr uint64_t kEmpty = UINT64_MAX;
  int64_t key{0};
  uint64_t head{kEmpty};
};
static_assert(sizeof(FlatAoS16Slot) == 16);
static_assert(std::is_trivially_copyable_v<FlatAoS16Slot>);

// K12: 16-slot SwissTable control-byte group (1B H2 tag in [0, 127] from
// `HashSpec::Tag7`, 0x80 = empty). Bit `i` of the returned `uint16_t` is set
// iff `ctrl[i]` matches.
struct SwissGroup16 {
  static constexpr size_t kWidth = 16;
  static constexpr uint8_t kEmpty = 0x80U;

  [[nodiscard]] static inline uint16_t MatchByte(const uint8_t* ctrl,
                                                 uint8_t needle) noexcept {
#if defined(__SSE2__)
    const __m128i g = _mm_loadu_si128(reinterpret_cast<const __m128i*>(ctrl));
    const __m128i eq =
        _mm_cmpeq_epi8(g, _mm_set1_epi8(static_cast<char>(needle)));
    return static_cast<uint16_t>(_mm_movemask_epi8(eq));
#elif defined(__aarch64__)
    static constexpr uint8_t kBitPos[16] = {1, 2, 4, 8, 16, 32, 64, 128,
                                            1, 2, 4, 8, 16, 32, 64, 128};
    const uint8x16_t eq = vceqq_u8(vld1q_u8(ctrl), vdupq_n_u8(needle));
    const uint8x16_t m = vandq_u8(eq, vld1q_u8(kBitPos));
    const uint16_t lo = vaddv_u8(vget_low_u8(m));
    const uint16_t hi = vaddv_u8(vget_high_u8(m));
    return static_cast<uint16_t>(lo | (hi << 8U));
#else
    uint16_t mask = 0;
    for (size_t i = 0; i < kWidth; ++i) {
      if (ctrl[i] == needle) mask |= static_cast<uint16_t>(uint16_t{1} << i);
    }
    return mask;
#endif
  }
  [[nodiscard]] static inline uint16_t MatchTag(const uint8_t* ctrl,
                                                uint8_t tag7) noexcept {
    return MatchByte(ctrl, static_cast<uint8_t>(tag7 & HashSpec::kTag7Mask));
  }
  [[nodiscard]] static inline uint16_t MatchEmpty(
      const uint8_t* ctrl) noexcept {
    return MatchByte(ctrl, kEmpty);
  }
};

// K12/L7: single-key and batched (8-slot single-cache-line prefetch ring for
// `mask >= 4095`, i.e. >= 64 KiB) open-addressed probe over `FlatAoS16Slot`.
// Uses canonical K14 `HashInt64` unless `prehashed != nullptr` (K7 reuse).
[[nodiscard]] inline size_t ProbeFlatAoS16One(const FlatAoS16Slot* slots,
                                              size_t mask, uint64_t hash,
                                              int64_t needle) noexcept {
  const size_t start = HashSpec::Bucket(hash, mask);
  size_t pos = start;
  for (;;) {
    const FlatAoS16Slot& s = slots[pos];
    if (s.head == FlatAoS16Slot::kEmpty) return SIZE_MAX;
    if (s.key == needle) [[likely]] {
      return static_cast<size_t>(s.head);
    }
    pos = (pos + 1U) & mask;
    if (pos == start) [[unlikely]] {
      return SIZE_MAX;
    }
  }
}

namespace state_ir_detail {
template <bool kHasSelection, bool kPrehashed>
inline void ProbeFlatAoS16BatchImpl(const FlatAoS16Slot* slots, size_t mask,
                                    const int64_t* column,
                                    const uint32_t* selection, size_t base,
                                    size_t begin, size_t count,
                                    size_t* __restrict out,
                                    const uint64_t* prehashed) noexcept {
  constexpr size_t kPrefetchDist = 8;
  constexpr size_t kPrefetchMinMask = 4095;  // 4096 * 16B = 64 KiB
  auto load_key = [&](size_t k) noexcept -> int64_t {
    const size_t ord = begin + k;
    const size_t row =
        kHasSelection ? static_cast<size_t>(selection[ord]) : ord;
    return column[base + row];
  };
  auto load_hash = [&](size_t k, int64_t key) noexcept -> uint64_t {
    if constexpr (kPrehashed) return prehashed[k];
    return HashInt64(key);
  };
  if (mask < kPrefetchMinMask) {
    for (size_t i = 0; i < count; ++i) {
      const int64_t key = load_key(i);
      out[i] = ProbeFlatAoS16One(slots, mask, load_hash(i, key), key);
    }
    return;
  }
  std::array<uint64_t, kPrefetchDist> ring_hash{};
  std::array<int64_t, kPrefetchDist> ring_key{};
  auto stage = [&](size_t k, size_t slot) noexcept {
    const int64_t key = load_key(k);
    const uint64_t h = load_hash(k, key);
    ring_hash[slot] = h;
    ring_key[slot] = key;
    __builtin_prefetch(&slots[HashSpec::Bucket(h, mask)], 0, 1);
  };
  const size_t pre_end = std::min(count, kPrefetchDist);
  for (size_t j = 0; j < pre_end; ++j) stage(j, j);
  for (size_t i = 0; i < count; ++i) {
    const size_t slot = i & (kPrefetchDist - 1U);
    out[i] = ProbeFlatAoS16One(slots, mask, ring_hash[slot], ring_key[slot]);
    if (kPrefetchDist < count - i) stage(i + kPrefetchDist, slot);
  }
}
}  // namespace state_ir_detail

inline void ProbeFlatAoS16Batch(const FlatAoS16Slot* slots, size_t mask,
                                const int64_t* column,
                                const uint32_t* selection, size_t base,
                                size_t begin, size_t count, size_t* out,
                                const uint64_t* prehashed = nullptr) noexcept {
  if (count == 0) return;
  if (selection == nullptr) {
    if (prehashed == nullptr) {
      state_ir_detail::ProbeFlatAoS16BatchImpl<false, false>(
          slots, mask, column, nullptr, base, begin, count, out, nullptr);
    } else {
      state_ir_detail::ProbeFlatAoS16BatchImpl<false, true>(
          slots, mask, column, nullptr, base, begin, count, out, prehashed);
    }
  } else {
    if (prehashed == nullptr) {
      state_ir_detail::ProbeFlatAoS16BatchImpl<true, false>(
          slots, mask, column, selection, base, begin, count, out, nullptr);
    } else {
      state_ir_detail::ProbeFlatAoS16BatchImpl<true, true>(
          slots, mask, column, selection, base, begin, count, out, prehashed);
    }
  }
}

// K15: canonical normalized sort-key layout and execution contracts shared by
// `JitInt64Kernels::CompileSortStage` (LLVM JIT), `tier_c0.{hpp,cpp}` (LLVM-OFF
// / Tier C0 fallback), and `executor/detail/ooc/` (`ExternalSorter`,
// `OocSortSink`, `OocWindowSink`).
inline constexpr size_t kMaxSortStageKeys = 32;
inline constexpr size_t kMaxSortStrPrefixLen = 16;

// Uncollated (`Collation::kNone`) sort key physical kinds.
enum class JitSortKeyKind : uint8_t {
  kNull = 0,
  kInt64 = 1,
  kUint64 = 2,
  kDate = 3,
  kTime = 4,
  kDouble = 5,
  kDec64 = 6,
  kTimestamp = 7,
  kDatetime = 8,
  kInterval = 9,
  kVarChar = 10,
  kBytes = 11,
};

// Compile-time specification of one sort key column.
// When `nullable` is true, encoded keys emit a leading 1-byte null tag
// (`0` = NULLS FIRST, `1` = non-null, `2` = NULLS LAST) followed by the
// big-endian order-preserving payload (all-zero payload for numeric/temporal
// NULL, `ascending ? 0x00 : 0xff` for `kVarChar`/`kBytes` NULL).
// When `nullable` is false, the 1-byte null tag is omitted.
struct JitSortKeySpec {
  JitSortKeyKind kind{JitSortKeyKind::kInt64};
  bool ascending{true};
  bool nulls_first{false};
  bool nullable{true};
  uint8_t str_prefix_len{12};
  // `TupleRowLayout` positions used by `EncodeSortKeysRows` /
  // `CompareSortRows`.
  uint16_t null_bit_index{0};
  uint32_t row_byte_offset{0};
  bool operator==(const JitSortKeySpec&) const = default;
};

[[nodiscard]] constexpr size_t SortKeyPayloadBytes(
    JitSortKeyKind kind, uint8_t str_prefix_len) noexcept {
  switch (kind) {
    case JitSortKeyKind::kNull:
      return 0;
    case JitSortKeyKind::kInt64:
    case JitSortKeyKind::kUint64:
    case JitSortKeyKind::kDate:
    case JitSortKeyKind::kTime:
    case JitSortKeyKind::kDouble:
    case JitSortKeyKind::kDec64:
      return 8;
    case JitSortKeyKind::kTimestamp:
    case JitSortKeyKind::kDatetime:
      return kTimestampSerializedSize;
    case JitSortKeyKind::kInterval:
      return kIntervalSerializedSize;
    case JitSortKeyKind::kVarChar:
    case JitSortKeyKind::kBytes:
      return str_prefix_len;
  }
  return 0;
}

struct SortKeyLayout {
  size_t key_width{0};
  std::array<uint16_t, kMaxSortStageKeys> offsets{};
  uint8_t key_count{0};
  bool has_variable_len{false};
  bool all_fixed_width{true};
  bool operator==(const SortKeyLayout&) const = default;

  [[nodiscard]] bool Valid() const noexcept {
    return key_count > 0 && key_width > 0;
  }

  [[nodiscard]] static SortKeyLayout Build(
      std::span<const JitSortKeySpec> keys) noexcept {
    SortKeyLayout out{};
    if (keys.empty() || keys.size() > kMaxSortStageKeys) {
      return out;
    }
    size_t width = 0;
    bool has_var = false;
    for (size_t i = 0; i < keys.size(); ++i) {
      const JitSortKeySpec& k = keys[i];
      if (static_cast<uint8_t>(k.kind) >
          static_cast<uint8_t>(JitSortKeyKind::kBytes)) {
        return {};
      }
      const bool is_var = k.kind == JitSortKeyKind::kVarChar ||
                          k.kind == JitSortKeyKind::kBytes;
      if (is_var && k.str_prefix_len > kMaxSortStrPrefixLen) {
        return {};
      }
      out.offsets[i] = static_cast<uint16_t>(width);
      width += (k.nullable ? size_t{1} : size_t{0}) +
               SortKeyPayloadBytes(k.kind, k.str_prefix_len);
      has_var |= is_var;
    }
    if (width == 0) {
      return {};
    }
    out.key_width = width;
    out.key_count = static_cast<uint8_t>(keys.size());
    out.has_variable_len = has_var;
    out.all_fixed_width = !has_var;
    return out;
  }
};

// Pure-bit canonical SQL ascending IEEE-754 ordering: all NaNs map to 0 (before
// -Inf), -0.0 folds to +0.0, negative values invert all bits, non-negative
// values flip the sign bit. Invert with `~` for DESC.
[[nodiscard]] inline uint64_t DoubleToSortableU64(double d) noexcept {
  const uint64_t raw = std::bit_cast<uint64_t>(d);
  if ((raw & 0x7ff0000000000000ULL) == 0x7ff0000000000000ULL &&
      (raw & 0x000fffffffffffffULL) != 0ULL) {
    return 0ULL;
  }
  const uint64_t bits = (raw == 0x8000000000000000ULL) ? 0ULL : raw;
  const uint64_t mask =
      (bits >> 63U) != 0ULL ? ~uint64_t{0} : (uint64_t{1} << 63U);
  return bits ^ mask;
}

// Writes `out_diff_mask[b] = OR_{i=0..count-1}(keys[i * key_width + b] ^
// keys[b])` so radix sort can skip histogram passes on bytes where `mask == 0`.
inline void ComputeSortDiffMask(const uint8_t* keys, size_t count,
                                size_t key_width,
                                uint8_t* out_diff_mask) noexcept {
  if (out_diff_mask == nullptr || key_width == 0) {
    return;
  }
  std::memset(out_diff_mask, 0, key_width);
  if (keys == nullptr || count <= 1) {
    return;
  }
  const size_t full_words = key_width / sizeof(uint64_t);
  const size_t tail_off = full_words * sizeof(uint64_t);
  for (size_t i = 1; i < count; ++i) {
    const uint8_t* row = keys + i * key_width;
    for (size_t w = 0; w < full_words; ++w) {
      uint64_t a = 0;
      uint64_t b = 0;
      uint64_t m = 0;
      std::memcpy(&a, keys + w * sizeof(uint64_t), sizeof(uint64_t));
      std::memcpy(&b, row + w * sizeof(uint64_t), sizeof(uint64_t));
      std::memcpy(&m, out_diff_mask + w * sizeof(uint64_t), sizeof(uint64_t));
      m |= (a ^ b);
      std::memcpy(out_diff_mask + w * sizeof(uint64_t), &m, sizeof(uint64_t));
    }
    for (size_t t = tail_off; t < key_width; ++t) {
      out_diff_mask[t] |= static_cast<uint8_t>(keys[t] ^ row[t]);
    }
  }
}

// Arguments for `EncodeSortKeysColumns` / `EncodeSortKeysColumnsTierC0`.
struct SortColumnArgs {
  // `[key_count]` pointers to flat column payloads (`T[phys_rows]`, or `T[1]`
  // when bit `k` is set in `const_mask`). May be nullptr only for `kNull` keys
  // or when both `const_mask` and `const_null_mask` set bit `k`.
  const void* const* col_vals{nullptr};
  // Optional `[key_count]` LSB-first `uint64_t` null bitmaps (`1 = NULL`,
  // matching `TileColumnView::null_bm`; nullptr entry means no nulls).
  const uint64_t* const* col_nulls{nullptr};
  // Optional `[count]` logical-to-physical mapping; `kNullRowIndex` encodes all
  // keys as NULL for that logical row without dereferencing `col_vals`.
  const uint32_t* selection{nullptr};
  uint32_t const_mask{0};
  uint32_t const_null_mask{0};
  size_t count{0};
  // Output `[count * key_width]` normalized keys (must not alias inputs).
  uint8_t* out_keys{nullptr};
  // Optional `[key_width]` diff mask overwritten with `ComputeSortDiffMask`.
  uint8_t* out_diff_mask{nullptr};
  // Optional flag overwritten with `1` iff any non-null `kVarChar`/`kBytes`
  // value had `length > str_prefix_len` or an embedded `'\0'` byte in its
  // encoded prefix, else `0`.
  uint8_t* out_needs_tiebreak{nullptr};
};

// Arguments for `EncodeSortKeysRows` / `EncodeSortKeysRowsTierC0` over packed
// `TupleRowLayout` row pointers (`row[null_bit_index >> 3] & (1 << (b & 7))`).
struct SortRowArgs {
  const uint8_t* const* row_ptrs{nullptr};
  size_t count{0};
  uint8_t* out_keys{nullptr};
  uint8_t* out_diff_mask{nullptr};
  uint8_t* out_needs_tiebreak{nullptr};
};

// Arguments for `FilterTopNFenceColumns` / `FilterTopNFenceColumnsTierC0`.
struct SortFenceArgs {
  const void* const* col_vals{nullptr};
  const uint64_t* const* col_nulls{nullptr};
  const uint32_t* selection{nullptr};
  uint32_t const_mask{0};
  uint32_t const_null_mask{0};
  size_t count{0};
  // Pre-encoded `[key_width]` threshold key in the same `SortKeyLayout`.
  const uint8_t* fence_key{nullptr};
  // When true and `layout.all_fixed_width`, reject rows equal to `fence_key`
  // (strict `<`). Always treated as false when `layout.has_variable_len` or for
  // `WITH TIES` / trailing tie-breaker keys (`<=`).
  bool allow_equal_skip{false};
  // Output `[count]` surviving 0-based logical row indices `i` in `[0, count)`.
  uint32_t* out_rows{nullptr};
  // Optional `[count * key_width]` buffer receiving encoded keys for surviving
  // rows packed at `[0, surviving * key_width)`. Note: must have capacity for
  // all `count` rows because the rejected trailing slot may be overwritten.
  uint8_t* out_keys{nullptr};
  // Optional flag overwritten with `1` iff any surviving row had a truncated
  // `kVarChar`/`kBytes` prefix or embedded `'\0'`, else `0`.
  uint8_t* out_needs_tiebreak{nullptr};
};

}  // namespace tinylamb
#endif
