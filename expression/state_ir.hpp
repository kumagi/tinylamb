/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_STATE_IR_HPP
#define TINYLAMB_EXPRESSION_STATE_IR_HPP
#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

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

// Row-local registers are numbered by instruction. Loads and candidate values
// precede a single commit barrier so a checked failure can replay the row.
struct LowState {
  enum class Op : uint8_t {
    kRunHead,
    kLogicalRow,
    kPhysicalRow,
    kMultiplicity,
    kRunLength,
    kGroupId,
    kStateSlot,
    kScaleI64,
    kValid,
    kLoadColumn,
    kLoadCount,
    kLoadValue,
    kIncrement,
    kSumI64,
    kAddExactF64,
    kTwoSumF64,
    kAddLazyExactF64,
    kMinI64,
    kMaxI64,
    kMinF64,
    kMaxF64,
    kCommit,
    kStoreCount,
    kStoreValue,
    kStoreTag
  };
  static LowState Lower(std::span<const JitGroupAggSpec> specs);
  using Id = size_t;
  struct Instruction {
    Op op;
    size_t slot;
    Id x{}, y{}, z{}, w{};
    uint8_t immediate{};
  };
  std::vector<Instruction> code;
  size_t stride{};
  Id Emit(Instruction ins) {
    code.push_back(ins);
    return code.size() - 1;
  }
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
  // The lookup loop returns on an empty bucket or equal key. Failed
  // checks jump to Advance. ProbeColumn maps lookup over the input view.
  enum class Op : uint8_t {
    kStart,
    kLoadHead,
    kLoadGroup,
    kCheckHash,
    kCheckNulls,
    kKeyOffset,
    kCompareWord,
    kComparePacked,
    kCompareBytes,
    kMatch,
    kAdvance,
    kReturnBucket,
    kLinkEntry,
    kProbeColumn
  };
  struct Instruction {
    Op op;
    size_t arg{};
  };
  [[nodiscard]] std::vector<Instruction> Lower() const;
  Layout layout;
  size_t width;
};
}  // namespace tinylamb
#endif
