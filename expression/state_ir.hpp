/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_STATE_IR_HPP
#define TINYLAMB_EXPRESSION_STATE_IR_HPP
#include <cstddef>
#include <cstdint>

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

// Compile-time specification of one aggregate in a fused `JitGroupAggKernel`.
struct JitGroupAggSpec {
  JitStageAggKind kind{JitStageAggKind::kCountStar};
  // Meta tag byte written on first non-null value for a group (e.g.
  // kKindInt64 / kKindDate / kKindDouble). Ignored for kCountStar / kCountExpr.
  uint8_t meta_kind_byte{0};
  // True when the aggregate column may contain nulls in this batch.
  bool nullable{false};
  // Computed columns have already been compacted into logical row order.
  bool logical{};
  // When true, SUM/AVG(double) starts inline as kKindDouble (tag 3) using
  // Knuth TwoSum and only bails out for lazy promotion to ExactF64Sum (tag 5)
  // when rounding error is non-zero or input/sum is non-finite.
  bool lazy_exact_f64{false};
  bool operator==(const JitGroupAggSpec&) const = default;
};

// The result is a bucket, suitable for both lookup and insertion. Arena
// allocation, resize and spill stay with the owner. Addresses are passed at
// invocation so a rehash never invalidates compiled code.
struct LowProbe {
  enum class Layout : uint8_t { kInline, kGroupId, kBytes };
  static constexpr size_t kMaxKeys = 16;
  struct Entry {
    size_t row, next;
  };
  enum class InsertResult : uint64_t { kExisting, kNew, kOverflow };
  struct Slice {
    uint64_t offset, length;
  };
  [[nodiscard]] constexpr bool Valid() const {
    return width && width <= kMaxKeys && layout <= Layout::kBytes &&
           (layout != Layout::kBytes || width == 1);
  }
  [[nodiscard]] constexpr bool SupportsBatch() const {
    return layout == Layout::kInline && width == 1;
  }
  Layout layout;
  size_t width;
};

// K4 AggStateLayout design note (atomic flip deferred to d-wire-retire so
// JitGroupAggSlot stays ABI-compatible with OocGroupAggSink until then):
//   - Replace the fixed 24B JitGroupAggSlot + separate 1B/slot `metas` array
//     with a packed per-group record described by an AggStateLayout:
//       * Header: ceil(num_aggs / 64) uint64_t `non_empty` bitmask (eliminates
//         per-row `tags` byte writes for static-type aggregates) plus optional
//         `exact_promoted` bitmask for lazy DOUBLE -> ExactF64Sum promotion.
//       * Per-aggregate aligned payload slots `{offset, size, align}`:
//         - COUNT / COUNT(*): 8B uint64_t (no empty bit needed).
//         - MIN/MAX(INT64/DOUBLE): 8B value (initialized to type identity or
//           guarded by `non_empty` bit).
//         - SUM(INT64): 16B Int128 (or 8B int64_t when proven overflow-free).
//         - SUM/AVG(DOUBLE): 8B inline double or ExactF64Sum* when promoted.
//   - Spill/restore and Combine() must serialize/deserialize both compact
//     AggStateLayout records and demoted generic states identically (keeping
//     SpillMergesSharedAndDemotedPartialLayouts invariant intact).
}  // namespace tinylamb
#endif
