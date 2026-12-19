/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_STATE_IR_HPP
#define TINYLAMB_EXPRESSION_STATE_IR_HPP
#include <cstddef>
#include <cstdint>

namespace tinylamb {
// Scalar aggregate operation lowered into a fused stage-wide ORC JIT loop.
enum class JitStageAggKind : uint8_t {
  kCountStar = 0,
  kCountExpr = 1,
  kSumInt64 = 2,
  kMinInt64 = 3,
  kMaxInt64 = 4,
  kSumDouble = 5,
  kMinDouble = 6,
  kMaxDouble = 7,
  kAvgDouble = 8,
};

// Compile-time specification of one aggregate in a fused `JitGroupAggKernel`.
struct JitGroupAggSpec {
  JitStageAggKind kind{JitStageAggKind::kCountStar};
  // Meta tag byte written on first non-null value for a group (e.g.
  // kKindInt64 / kKindDate / kKindDouble). Ignored for kCountStar / kCountExpr.
  uint8_t meta_kind_byte{0};
  // True when input column holds int64_t values for kAvgDouble (needs sitofp).
  bool input_is_int64{false};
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
  enum class Layout : uint8_t { kInline, kGroupId, kBytes, kPackedGroup };
  // Compact group strings of up to seven bytes live in the key word.
  // Longer strings use a 40-bit arena offset and a 23-bit length.
  static constexpr size_t kMaxKeys = 16;
  static constexpr unsigned kOffsetBits = 40;
  static constexpr uint64_t kOffsetMask = (uint64_t{1} << kOffsetBits) - 1;
  struct PackedKey {
    const int64_t* words;
    const char* arena;
    struct Part {
      const char* bytes;
      uint64_t length;
    };
    Part parts[kMaxKeys];
  };
  struct Entry {
    size_t row, next;
  };
  enum class InsertResult : uint64_t { kExisting, kNew, kOverflow };
  struct Slice {
    uint64_t offset, length;
  };
  [[nodiscard]] constexpr bool Valid() const {
    return width && width <= kMaxKeys && layout <= Layout::kPackedGroup &&
           (layout != Layout::kBytes || width == 1);
  }
  [[nodiscard]] constexpr bool SupportsBatch() const {
    return layout == Layout::kInline && width == 1;
  }
  Layout layout;
  size_t width;
};
}  // namespace tinylamb
#endif
