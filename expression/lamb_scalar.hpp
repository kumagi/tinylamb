/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_LAMB_SCALAR_HPP
#define TINYLAMB_EXPRESSION_LAMB_SCALAR_HPP

#include <algorithm>
#include <array>
#include <bit>
#include <compare>
#include <cstdint>
#include <map>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/value_type.hpp"
#include "expression/function_registry.hpp"
#include "expression/lamb_facts.hpp"
#include "expression/numeric_cast.hpp"
#include "expression/text_encoding.hpp"
#include "type/value.hpp"

namespace tinylamb {

enum class DecimalLayout : uint8_t;

// A pure, ordered scalar DAG in a LambIR stage. Instruction i
// defines value i. Only input and literal ordinals cross the kernel ABI.
struct LambScalar {
  struct Input {
    // int64_t[] (INT64/DATE/TIME/kDec64), double[], StringSlice[],
    // Decimal128Bits[] (kDec128), or NUMERIC Value[] (kNone).
    const void* values;
    const uint64_t* nulls;
  };
  // Optional compile-time physical layout for a kInput slot (indexed by
  // inst.lhs). Non-kNumeric inputs and boxed/mixed-scale/BIGNUMERIC kNumeric
  // inputs use DecimalLayout::kNone (0) with scale 0xFF
  // (kUnspecifiedDecimalScale). Packed kDec64 (int64_t[], 8B/row) and kDec128
  // (Decimal128Bits[], 16B/row) require uniform
  // scale <= Numeric128::kMaxNumericScale (9).
  struct DecimalInput {
    DecimalLayout layout{};  // DecimalLayout::kNone (0)
    uint8_t scale{0xFFU};    // kUnspecifiedDecimalScale
    auto operator<=>(const DecimalInput&) const = default;
  };
  // One span per frame in the same order as Columns (filter first when a
  // filter is present, then each projection program; a single multi-root DAG
  // has one projection frame). An empty outer or inner span means all inputs
  // in that scope use kNone; otherwise an inner span must match that frame's
  // kInput slot count.
  using DecimalInputs = std::span<const std::span<const DecimalInput>>;
  struct Output {
    const Input* inputs;
    const int64_t* literals;
    int64_t* values;
    // Bit-packed null bitmap: (count + 63) / 64 uint64_t words (bit r&63 in
    // word r>>6 is 1 iff row r is NULL; unused trailing bits cleared to 0).
    uint64_t* nulls;
  };
  // kSelect consumes condition (lhs), THEN (extra_operands[rhs]), and
  // ELSE (extra_operands[rhs + 1]). kCoalesce returns lhs unless it is NULL,
  // then rhs. kMask defines an explicit active-lane mask (op byte = MaskOp,
  // lhs = operand SSA ID) refining its own enclosing mask MaskOf(id).
  enum class Kind : uint8_t {
    kInput,
    kFrameSlot,
    kImm,
    kDerivedFrame,
    kMask,
    kBinary,
    kNull,
    kSelect,
    kCoalesce,
    kUnary,
    kCallBuiltin,
    kInSet,
    kIfError,
    kIsError,
    kNullIfError,
    kCast,
    kSafeCast,
    kPromoteNumeric,
    kNullIf,
    kEmptyIn,
    kCheckBool,
    // Execution-only ops emitted solely by LowerLambScalarForExec() (never by
    // Match/Merge/RewriteLambScalar).
    kInRange,
    kCaseLut
  };
  // kInRange (E15): lhs = value (non-predicate kInt64/kDate/kTime),
  // extra_operands[rhs..rhs+1] = {lo, hi} (both IsLiteralLeaf of the same type,
  // non-predicate, hence non-NULL), op byte = bitmask of the two flags below.
  static constexpr uint8_t kInRangeLoInclusive = 1U << 0U;
  static constexpr uint8_t kInRangeHiInclusive = 1U << 1U;
  static constexpr uint8_t kInRangeFlagsMask =
      kInRangeLoInclusive | kInRangeHiInclusive;
  // kCaseLut (E7a): lhs = key (non-predicate kInt64), rhs = offset into
  // imm_words holding (3 + span) words: {base, packed_meta, else_val,
  // values[0..span-1]}. packed_meta bits: [0..7]=span (1..16),
  // [8..23]=null_mask, [24]=else_is_null, [25]=all_byte_values.
  static constexpr uint8_t kCaseLutMaxSpan = 16U;
  static constexpr size_t kCaseLutHeaderWords = 3U;
  struct CaseLutView {
    int64_t base{};
    uint8_t span{};
    uint16_t null_mask{};
    int64_t else_val{};
    bool else_is_null{};
    bool all_byte_values{};
    std::array<int64_t, kCaseLutMaxSpan> values{};
    bool operator==(const CaseLutView&) const = default;
  };
  [[nodiscard]] static constexpr int64_t PackCaseLutMeta(
      uint8_t span, uint16_t null_mask, bool else_is_null,
      bool all_byte_values) noexcept {
    const uint64_t m = static_cast<uint64_t>(span) |
                       (static_cast<uint64_t>(null_mask) << 8U) |
                       (else_is_null ? (uint64_t{1} << 24U) : 0ULL) |
                       (all_byte_values ? (uint64_t{1} << 25U) : 0ULL);
    return std::bit_cast<int64_t>(m);
  }
  [[nodiscard]] static constexpr size_t CaseLutWordCount(
      int64_t packed_meta) noexcept {
    return kCaseLutHeaderWords +
           static_cast<size_t>(std::bit_cast<uint64_t>(packed_meta) & 0xFFULL);
  }
  // Explicit mask-refinement operations (stored in Inst::op when kind ==
  // kMask). Every kMask refines its parent mask MaskOf(id), forming a strict
  // dominance tree rooted at kRootMask (0). Fatal errors bypass kOnError
  // unconditionally.
  enum class MaskOp : uint8_t {
    kIsTrue = 0,     // parent & !lhs.err & !lhs.null & (lhs.bits != 0)
    kIsNotTrue = 1,  // parent & !lhs.err & (lhs.null || lhs.bits == 0)
    kIsNull = 2,     // parent & !lhs.err & lhs.null   (COALESCE rhs)
    kAndRight = 3,   // parent & !lhs.err & (lhs.null || lhs.bits != 0)
    kOrRight = 4,    // parent & !lhs.err & (lhs.null || lhs.bits == 0)
    kOnOk = 5,       // parent & !lhs.err              (strict later arg)
    kOnError = 6,    // parent & lhs.err               (IFERROR recovery)
  };
  static constexpr uint8_t kMaskOpCount = 7;
  static constexpr uint32_t kRootMask = 0;
  // Query-bound derived descriptors computed once per frame bind by
  // PopulateLambDerivedFrame() and stored in 2 consecutive int64_t words at
  // literals[num_frame_slots + kDerivedSlotWords * derived_slot] (C8).
  // Stored in Inst::unary when kind == kDerivedFrame; lhs = derived_slot,
  // rhs = source_frame_slot, type = source domain.
  enum class DerivedKind : uint8_t {
    kLikeDesc = 0,      // w0 = exact/prefix len or UINT64_MAX, w1 = err_tag
    kInSetDesc = 1,     // w0 = const CompiledInConstantSet*, w1 = err_tag
    kSliceHeader8 = 2,  // len<=12: 16B StringSlice; else {len,pfx4}, body_off
    kDivMagicI64 = 3,   // w0 = signed GM mul (i64), w1 = shift_and_flags (u64)
  };
  static constexpr uint8_t kDerivedKindCount = 4;
  static constexpr uint32_t kDerivedSlotWords = 2;
  // Deferred err_tag values in word 1 of kLikeDesc / kInSetDesc (and bits
  // [8..9] of kDivMagicI64); checked only on active non-NULL lanes so empty
  // batches and skipped arms never fail.
  static constexpr int64_t kDerivedErrOk = 0;
  static constexpr int64_t kDerivedErrSql = 1;
  static constexpr int64_t kDerivedErrReplay = 2;
  // Bit layout of word 1 (shift_and_flags, stored via bit_cast<int64_t>) for
  // DerivedKind::kDivMagicI64 (Granlund-Montgomery signed 64-bit division):
  //   bits [0..5]:  post-mulhi arithmetic right shift `s` (0..62; 0 when
  //   d∈{-1,0,1}) bits [8..9]:  deferred err_tag (kDerivedErrSql when d == 0,
  //   else kDerivedErrOk) bit  10:      kDivMagicAdd    (d > 0 && mul < 0: add
  //   dividend before shift) bit  11:      kDivMagicSub    (d < 0 && mul > 0:
  //   sub dividend before shift) bit  12:      kDivMagicPosOne (d == 1:
  //   quotient is x, remainder is 0) bit  13:      kDivMagicNegOne (d == -1:
  //   INT64_MIN overflows; else q = -x, r = 0) bit  14:      kDivMagicPow2   (d
  //   == +2^k, 1 <= k <= 62; s == k - 1)
  // For all |d| >= 2 (including d == +2^k), word 0 and shift/add/sub form a
  // valid signed GM pair, so branchless codegen can apply one uniform sequence
  // while compile-time callers may emit shifts directly when kDivMagicPow2 is
  // set.
  static constexpr uint64_t kDivMagicShiftMask = 0x3FULL;
  static constexpr unsigned kDivMagicErrShift = 8U;
  static constexpr uint64_t kDivMagicErrMask = 0x3ULL << kDivMagicErrShift;
  static constexpr uint64_t kDivMagicAdd = 1ULL << 10U;
  static constexpr uint64_t kDivMagicSub = 1ULL << 11U;
  static constexpr uint64_t kDivMagicPosOne = 1ULL << 12U;
  static constexpr uint64_t kDivMagicNegOne = 1ULL << 13U;
  static constexpr uint64_t kDivMagicPow2 = 1ULL << 14U;
  // C8 extension: signed 32-bit Granlund-Montgomery magic (and negative
  // power-of-two flag) packed into previously unused bits [15..63] of
  // kDivMagicI64 word 1 (0 extra frame words). Populated whenever
  // d ∈ [INT32_MIN, INT32_MAX] \ {-1, 0, 1} (kDivMagicNegPow2 for any
  // d == -2^k, 1 <= k <= 63).
  //   bit  15:      kDivMagicHasI32    (32-bit GM fields below are valid)
  //   bits [16..20]: shift32           (0..30)
  //   bit  21:      kDivMagicI32Add    (d > 0 && mul32 < 0)
  //   bit  22:      kDivMagicI32Sub    (d < 0 && mul32 > 0)
  //   bit  23:      kDivMagicNegPow2   (d == -2^k, 1 <= k <= 63)
  //   bits [32..63]: mul32             (signed 32-bit GM multiplier)
  static constexpr uint64_t kDivMagicHasI32 = 1ULL << 15U;
  static constexpr unsigned kDivMagicI32ShiftOff = 16U;
  static constexpr uint64_t kDivMagicI32ShiftMask = 0x1FULL
                                                    << kDivMagicI32ShiftOff;
  static constexpr uint64_t kDivMagicI32Add = 1ULL << 21U;
  static constexpr uint64_t kDivMagicI32Sub = 1ULL << 22U;
  static constexpr uint64_t kDivMagicNegPow2 = 1ULL << 23U;
  static constexpr unsigned kDivMagicI32MulOff = 32U;
  // G1 for direct sources only. A binding describes the lifetime of the
  // external operand, not permission to move or omit the instruction.
  // In particular IN reads a query-bound set even for a row-varying probe.
  enum class BindingScope : uint8_t { kStatic, kQuery, kRow };
  struct Inst {
    // Keep the four byte-sized tags together so a full registry ID fits
    // without expanding each instruction. Operand order stays unchanged.
    constexpr Inst(Kind tag = {}, uint32_t left = {}, uint32_t right = {},
                   BinaryOperation binary = {},
                   ValueType result = ValueType::kInt64,
                   UnaryOperation operation = {},
                   ScalarFunctionId function = {}, uint8_t argc = 0)
        : kind(tag),
          op(binary),
          type(result),
          unary(operation),
          lhs(left),
          rhs(right),
          builtin(function),
          arity(argc) {}
    Kind kind;
    BinaryOperation op{};
    ValueType type{ValueType::kInt64};
    UnaryOperation unary{};
    uint32_t lhs;
    uint32_t rhs{};
    ScalarFunctionId builtin{};
    // For kCallBuiltin: arity <= 2 uses (lhs, rhs); arity >= 3 stores arg0 in
    // lhs and arg1..arg_{arity-1} in extra_operands[rhs .. rhs + arity - 2].
    uint8_t arity{};
    // Inputs, casts and control-flow joins use the same words for integers and
    // predicates. Preserve the distinction for downstream consumers.
    bool predicate_result{};
    auto operator<=>(const Inst&) const = default;
    [[nodiscard]] static constexpr Inst MakeMask(MaskOp mask_op,
                                                 uint32_t operand) noexcept {
      return Inst(Kind::kMask, operand, 0,
                  static_cast<BinaryOperation>(static_cast<uint8_t>(mask_op)),
                  ValueType::kInt64);
    }
    [[nodiscard]] constexpr MaskOp GetMaskOp() const noexcept {
      return static_cast<MaskOp>(static_cast<uint8_t>(op));
    }
    [[nodiscard]] static constexpr Inst MakeDerived(DerivedKind dk,
                                                    uint32_t derived_slot,
                                                    uint32_t source_frame_slot,
                                                    ValueType domain) noexcept {
      return Inst(Kind::kDerivedFrame, derived_slot, source_frame_slot,
                  BinaryOperation{}, domain,
                  static_cast<UnaryOperation>(static_cast<uint8_t>(dk)));
    }
    [[nodiscard]] constexpr DerivedKind GetDerivedKind() const noexcept {
      return static_cast<DerivedKind>(static_cast<uint8_t>(unary));
    }
    [[nodiscard]] static constexpr Inst MakeInRange(uint32_t value_id,
                                                    uint32_t extra_off,
                                                    uint8_t flags) noexcept {
      return Inst(Kind::kInRange, value_id, extra_off,
                  static_cast<BinaryOperation>(flags), ValueType::kInt64);
    }
    [[nodiscard]] constexpr uint8_t InRangeFlags() const noexcept {
      return static_cast<uint8_t>(op);
    }
    [[nodiscard]] static constexpr Inst MakeCaseLut(uint32_t key_id,
                                                    uint32_t imm_off) noexcept {
      return Inst(Kind::kCaseLut, key_id, imm_off, BinaryOperation{},
                  ValueType::kInt64);
    }
    [[nodiscard]] BindingScope Binding() const noexcept {
      if (kind == Kind::kInput) return BindingScope::kRow;
      if (kind == Kind::kFrameSlot || kind == Kind::kInSet ||
          kind == Kind::kDerivedFrame)
        return BindingScope::kQuery;
      return BindingScope::kStatic;  // No external operand of its own.
    }
    [[nodiscard]] Value LiteralValue(int64_t bits) const {
      return FixedValue(type, bits);
    }
  };
  [[nodiscard]] static bool FixedWidth(ValueType type) noexcept {
    return type == ValueType::kInt64 || type == ValueType::kDouble ||
           type == ValueType::kDate || type == ValueType::kTime;
  }
  // kTimestamp/kDatetime (16B TimestampValue) and kInterval (24B IntervalValue)
  // stay excluded (fail-closed) until the B.3 multi-word stage/output ABI.
  [[nodiscard]] static bool ScalarType(ValueType type) noexcept {
    return FixedWidth(type) || type == ValueType::kNumeric || SliceInput(type);
  }
  [[nodiscard]] static Value FixedValue(ValueType type, int64_t bits) {
    if (type == ValueType::kDate) return Value::DateFromDays(bits);
    if (type == ValueType::kTime) return Value::TimeFromNanos(bits);
    if (type == ValueType::kDouble) return Value(std::bit_cast<double>(bits));
    return Value(bits);
  }
  [[nodiscard]] static bool IsLogical(BinaryOperation op) noexcept {
    return op == BinaryOperation::kAnd || op == BinaryOperation::kOr;
  }
  // XOR checks both INT64 payloads at the operation, after both children
  // have run. Only short-circuit operators need prechecked predicates.
  [[nodiscard]] static bool TakesPredicates(BinaryOperation op) noexcept {
    return IsLogical(op) || op == BinaryOperation::kXor;
  }
  [[nodiscard]] static bool IsDistinct(BinaryOperation op) noexcept {
    return op == BinaryOperation::kIsDistinctFrom ||
           op == BinaryOperation::kIsNotDistinctFrom;
  }
  [[nodiscard]] static bool IsLike(BinaryOperation op) noexcept {
    return op == BinaryOperation::kLike || op == BinaryOperation::kNotLike;
  }
  [[nodiscard]] static bool IsComparisonPredicate(BinaryOperation op) noexcept {
    return IsComparison(op) || IsDistinct(op);
  }
  [[nodiscard]] static bool Predicate(const Inst& inst) noexcept {
    if (inst.predicate_result || inst.kind == Kind::kIsError ||
        inst.kind == Kind::kInSet || inst.kind == Kind::kEmptyIn ||
        inst.kind == Kind::kCheckBool || inst.kind == Kind::kInRange)
      return true;
    if (inst.kind == Kind::kCallBuiltin) {
      using enum ScalarFunctionId;
      return inst.builtin == kStartsWith || inst.builtin == kEndsWith ||
             inst.builtin == kContainsSubstr ||
             inst.builtin == kRegexpContains || inst.builtin == kRegexpMatch ||
             inst.builtin == kByteRegexpMatch;
    }
    if (inst.kind == Kind::kUnary)
      return inst.unary != UnaryOperation::kMinus &&
             inst.unary != UnaryOperation::kBitwiseNot;
    return inst.kind == Kind::kBinary &&
           (IsComparisonPredicate(inst.op) || IsLike(inst.op) ||
            TakesPredicates(inst.op));
  }
  [[nodiscard]] static bool HandlesError(Kind kind) noexcept {
    return kind == Kind::kIfError || kind == Kind::kIsError ||
           kind == Kind::kNullIfError;
  }
  // SAFE_CAST handles only a conversion failure, never a child error.
  [[nodiscard]] static bool IsCast(Kind kind) noexcept {
    return kind == Kind::kCast || kind == Kind::kSafeCast ||
           kind == Kind::kPromoteNumeric;
  }
  // After signature validation, these operators consume fixed SSA operands
  // in the current mask. Zero means a leaf or a non-shareable instruction.
  // In particular XOR is eager, whereas AND and OR guard the right operand.
  [[nodiscard]] static unsigned EagerArity(const Inst& inst) noexcept {
    if (IsCast(inst.kind) || inst.kind == Kind::kUnary) return 1;
    // NULLIF evaluates both operands, including a checked RHS when the
    // left is NULL.
    if (inst.kind == Kind::kNullIf) return 2;
    if (inst.kind == Kind::kBinary && !IsLogical(inst.op)) return 2;
    if (inst.kind == Kind::kCallBuiltin) return inst.arity;
    return 0;
  }
  [[nodiscard]] static bool CanCast(ValueType from, ValueType to,
                                    bool predicate,
                                    bool source_predicate) noexcept {
    using enum ValueType;
    if (source_predicate)
      return from == kInt64 &&
             (to == kInt64 ||
              (!predicate && (to == kDouble || to == kNumeric)));
    if (predicate)
      return to == kInt64 && (from == kInt64 || from == kDouble ||
                              from == kNumeric || from == kVarChar);
    return (from == kNumeric && (to == kInt64 || to == kDouble)) ||
           (to == kNumeric && (from == kInt64 || from == kDouble ||
                               from == kNumeric || from == kVarChar)) ||
           (from == kVarChar &&
            (to == kInt64 || to == kDouble || to == kDate)) ||
           (to == kVarChar &&
            (from == kInt64 || from == kDouble || from == kDate)) ||
           (from == kDate && to == kInt64) ||
           (from == kInt64 && (to == kDouble || to == kDate)) ||
           (from == kDouble && to == kInt64);
  }
  // A guard tests earlier operands of an enclosing operation. The guard
  // of that operation supplies the next outer condition. Zero is the
  // unguarded row domain (no parent can have instruction ID zero).
  enum class Mask : uint8_t {
    kAll,
    kAfterLeft,
    kAfterBoth,
    kThen,
    kElse,
    kMissing,
    kAndRight,
    kOrRight,
    kRecovery
  };
  // A passing filter can imply a stronger condition than simple reachability.
  // Attempted operands may have failed inside an error handler.
  enum class Demand : uint8_t {
    kUnknown,
    kAttempted,
    kSucceeded,
    kTrue,
    kFalse
  };
  struct InstMeta {
    static constexpr uint8_t kNeedsSliceDesc = 1U << 0;
    static constexpr uint8_t kMayError = 1U << 1;
    static constexpr uint8_t kHasFatal = 1U << 2;
    static constexpr uint8_t kIsLive = 1U << 3;

    uint32_t mask_id{kRootMask};
    // Euler-tour interval in the mask dominance tree. For a kMask instruction
    // at `id`, this is the interval of mask node `id + 1`; for value
    // instructions, it is the interval of the enclosing `mask_id`.
    uint32_t dom_in{};
    uint32_t dom_out{};
    FreqScopeTag value_scope{FreqScopeTag::kStatic};
    FreqScopeTag safe_scope{FreqScopeTag::kStatic};
    Demand passing{Demand::kUnknown};
    uint8_t flags{};

    [[nodiscard]] bool NeedsSliceDesc() const noexcept {
      return (flags & kNeedsSliceDesc) != 0;
    }
    [[nodiscard]] bool MayError() const noexcept {
      return (flags & kMayError) != 0;
    }
    [[nodiscard]] bool HasFatal() const noexcept {
      return (flags & kHasFatal) != 0;
    }
    [[nodiscard]] bool IsLive() const noexcept {
      return (flags & kIsLive) != 0;
    }
  };

  static_assert(sizeof(InstMeta) <= 16);

  // O(1) dominance query on the mask tree using Euler-tour intervals from
  // Analyze(). kRootMask (0) dominates every mask; m > 0 names code[m - 1].
  [[nodiscard]] static bool MaskDominates(std::span<const InstMeta> meta,
                                          uint32_t mask_a,
                                          uint32_t mask_b) noexcept {
    if (mask_a == kRootMask) return true;
    if (mask_b == kRootMask) return false;
    const auto& a = meta[mask_a - 1];
    const auto& b = meta[mask_b - 1];
    return a.dom_in <= b.dom_in && b.dom_out <= a.dom_out;
  }

  // Combines two proven passing-row demands on a shared DAG definition.
  // If any consumer requires the definition to succeed on every passing row,
  // it succeeded on every passing row; contradictory kTrue/kFalse is kept as
  // kSucceeded (vacuously true when no row can pass).
  [[nodiscard]] static Demand JoinDemand(Demand a, Demand b) noexcept {
    using enum Demand;
    if ((a == kTrue && b == kFalse) || (a == kFalse && b == kTrue))
      return kSucceeded;
    return static_cast<uint8_t>(a) >= static_cast<uint8_t>(b) ? a : b;
  }

  // Transfer the root's TRUE requirement down one edge of the control tree.
  // A failing first argument can skip even an otherwise eager right operand.
  static Demand PassingOperand(const Inst& parent, Demand result, Mask edge) {
    using enum Demand;
    if (result == kUnknown) return kUnknown;
    if (result == kAttempted) return edge == Mask::kAll ? kAttempted : kUnknown;
    if (HandlesError(parent.kind)) {
      if (edge == Mask::kRecovery) return kUnknown;
      return parent.kind == Kind::kIsError && result == kFalse ? kSucceeded
                                                               : kAttempted;
    }
    if (parent.kind == Kind::kBinary &&
        ((parent.op == BinaryOperation::kAnd && result == kTrue) ||
         (parent.op == BinaryOperation::kOr && result == kFalse)))
      return result;
    if (edge != Mask::kAll && edge != Mask::kAfterLeft &&
        edge != Mask::kAfterBoth)
      return kUnknown;
    if (parent.kind == Kind::kUnary && (result == kTrue || result == kFalse)) {
      if (parent.unary == UnaryOperation::kNot)
        return result == kTrue ? kFalse : kTrue;
      if ((parent.unary == UnaryOperation::kIsTrue && result == kTrue) ||
          (parent.unary == UnaryOperation::kIsNotTrue && result == kFalse))
        return kTrue;
      if ((parent.unary == UnaryOperation::kIsFalse && result == kTrue) ||
          (parent.unary == UnaryOperation::kIsNotFalse && result == kFalse))
        return kFalse;
    }
    return kSucceeded;
  }

  // Visits every SSA operand of instruction `id` with its control-edge role.
  // Caller must ensure `id` and any extra_operands range are valid.
  template <class Visit>
  void ForEachOperand(uint32_t id, Visit&& visit) const {
    using enum Kind;
    const auto& op = code[id];
    if (op.kind == kInput || IsLiteralLeaf(op.kind) || op.kind == kNull ||
        op.kind == kDerivedFrame)
      return;
    visit(op.lhs, Mask::kAll);
    if (op.kind == kSelect) {
      visit(SelectThen(id), Mask::kThen);
      visit(SelectElse(id), Mask::kElse);
    } else if (op.kind == kInRange) {
      visit(InRangeLo(id), Mask::kAfterLeft);
      visit(InRangeHi(id), Mask::kAfterBoth);
    } else if (op.kind == kIfError) {
      visit(op.rhs, Mask::kRecovery);
    } else if (op.kind == kCoalesce) {
      visit(op.rhs, Mask::kMissing);
    } else if (op.kind == kBinary && IsLogical(op.op)) {
      visit(op.rhs,
            op.op == BinaryOperation::kAnd ? Mask::kAndRight : Mask::kOrRight);
    } else if (op.kind == kBinary || op.kind == kNullIf) {
      visit(op.rhs, Mask::kAfterLeft);
    } else if (op.kind == kCallBuiltin) {
      for (uint8_t k = 1; k < op.arity; ++k)
        visit(CallArg(id, k), k == 1 ? Mask::kAfterLeft : Mask::kAfterBoth);
    }
  }

  // Visits (DerivedKind, source_frame_slot) pairs that instruction `id` may
  // consume from a kDerivedFrame descriptor (kInSetDesc is mandatory;
  // kLikeDesc, kSliceHeader8, and kDivMagicI64 are optional accelerators).
  template <class Lookup, class Visit>
  static void ForEachDerivedUseOf(const Inst& op, Lookup&& lookup,
                                  Visit&& visit) {
    if (op.kind == Kind::kInSet) {
      visit(DerivedKind::kInSetDesc, op.rhs);
    } else if (op.kind == Kind::kBinary && IsLike(op.op)) {
      const Inst& ri = lookup(op.rhs);
      if (ri.kind == Kind::kFrameSlot) visit(DerivedKind::kLikeDesc, ri.lhs);
    } else if ((op.kind == Kind::kBinary || op.kind == Kind::kNullIf) &&
               !IsLike(op.op) && SliceInput(lookup(op.lhs).type)) {
      const Inst& li = lookup(op.lhs);
      const Inst& ri = lookup(op.rhs);
      if (li.kind == Kind::kFrameSlot)
        visit(DerivedKind::kSliceHeader8, li.lhs);
      if (ri.kind == Kind::kFrameSlot)
        visit(DerivedKind::kSliceHeader8, ri.lhs);
    } else if ((op.kind == Kind::kBinary &&
                op.op == BinaryOperation::kModulo) ||
               (op.kind == Kind::kCallBuiltin && op.arity == 2 &&
                (op.builtin == ScalarFunctionId::kDiv ||
                 op.builtin == ScalarFunctionId::kMod))) {
      const Inst& li = lookup(op.lhs);
      const Inst& ri = lookup(op.rhs);
      if (li.type == ValueType::kInt64 && ri.type == ValueType::kInt64 &&
          ri.kind == Kind::kFrameSlot) {
        visit(DerivedKind::kDivMagicI64, ri.lhs);
      }
    }
  }
  template <class Visit>
  void ForEachDerivedUse(uint32_t id, Visit&& visit) const {
    ForEachDerivedUseOf(
        code[id], [this](uint32_t i) -> const Inst& { return code[i]; },
        std::forward<Visit>(visit));
  }
  [[nodiscard]] static constexpr uint64_t DerivedUseKey(
      DerivedKind dk, uint32_t source_frame_slot) noexcept {
    return (static_cast<uint64_t>(dk) << 32U) | source_frame_slot;
  }

  [[nodiscard]] static constexpr bool IsTimeClockPart(
      ScalarFunctionId id) noexcept {
    using enum ScalarFunctionId;
    return id == kExtractHour || id == kExtractMinute || id == kExtractSecond ||
           id == kExtractMillisecond || id == kExtractMicrosecond ||
           id == kExtractNanosecond;
  }

  // Returns true iff EmitStage lowers kCallBuiltin `id` inline without calling
  // an external runtime helper that can report a fatal failure or touch
  // LambStageArena. Single source of truth shared with JIT and StageProgram.
  [[nodiscard]] bool IsInlineBuiltin(size_t id) const noexcept {
    const auto& inst = code[id];
    if (IsIntegerDatePart(inst.builtin)) return true;
    const auto source = code[inst.lhs].type;
    if (inst.type == ValueType::kNumeric || source == ValueType::kNumeric ||
        (inst.arity >= 2 && code[CallArg(id, 1)].type == ValueType::kNumeric))
      return false;
    using enum ScalarFunctionId;
    if (inst.builtin == kUnixDate || inst.builtin == kDateFromUnixDate)
      return true;
    if (SliceInput(source)) {
      if (SliceInput(inst.type)) return false;
      return ByteLength(inst.builtin, source) || inst.builtin == kLength ||
             inst.builtin == kCharLength || inst.builtin == kCharacterLength ||
             inst.builtin == kStartsWith || inst.builtin == kEndsWith ||
             inst.builtin == kAscii;
    }
    switch (inst.builtin) {
      case kGreatest:
      case kLeast:
        return true;
      case kSafeAdd:
      case kSafeSubtract:
      case kSafeMultiply:
      case kSafeDivide:
      case kSafeNegate:
      case kAbs:
      case kSign:
      case kIsInf:
      case kIsNan:
      case kInternalBitAnd:
      case kInternalBitOr:
      case kInternalBitXor:
      case kInternalShiftLeft:
      case kInternalShiftRight:
      case kDiv:
      case kMod:
      case kBitCount:
      case kSqrt:
      case kIeeeDivide:
        return true;
      case kRound:
      case kTrunc:
      case kTruncate:
      case kCeil:
      case kCeiling:
      case kFloor:
        return inst.arity < 2;
      default:
        return false;
    }
  }

  // Conservative check: can instruction `id` itself produce a catchable SQL
  // error (excluding errors already carried by its operands)?
  [[nodiscard]] bool InstMayError(size_t id) const noexcept {
    using enum Kind;
    const auto& inst = code[id];
    switch (inst.kind) {
      case kInput:
      case kFrameSlot:
      case kImm:
      case kDerivedFrame:
      case kNull:
      case kMask:
      case kEmptyIn:
      case kInSet:
      case kIsError:
      case kNullIfError:
      case kSelect:
      case kCoalesce:
      case kIfError:
      case kSafeCast:
      case kPromoteNumeric:
      case kNullIf:
      case kInRange:
      case kCaseLut:
        return false;
      case kCheckBool:
        return true;
      case kCast: {
        const auto& src = code[inst.lhs];
        if (src.type == ValueType::kVarChar ||
            src.type == ValueType::kNumeric || inst.type == ValueType::kNumeric)
          return true;
        if (inst.type == ValueType::kVarChar)
          return src.type == ValueType::kDate;
        if (inst.predicate_result) return false;
        if (Predicate(src) && inst.type == ValueType::kInt64) return false;
        if (src.type == ValueType::kDate && inst.type == ValueType::kInt64)
          return false;
        if (src.type == ValueType::kInt64 && inst.type == ValueType::kDouble)
          return false;
        return true;
      }
      case kUnary: {
        using enum UnaryOperation;
        if (inst.unary == kIsNull || inst.unary == kIsNotNull ||
            inst.unary == kBitwiseNot)
          return false;
        if (inst.unary == kMinus) return inst.type != ValueType::kDouble;
        return !Predicate(code[inst.lhs]);
      }
      case kBinary:
        if (IsComparisonPredicate(inst.op) || IsLogical(inst.op)) return false;
        return true;
      case kCallBuiltin: {
        using enum ScalarFunctionId;
        const auto src = code[inst.lhs].type;
        if (inst.type == ValueType::kNumeric || src == ValueType::kNumeric)
          return true;
        if (SliceInput(src)) {
          return !(ByteLength(inst.builtin, src) || inst.builtin == kLength ||
                   inst.builtin == kCharLength ||
                   inst.builtin == kCharacterLength ||
                   inst.builtin == kStartsWith || inst.builtin == kEndsWith ||
                   (inst.builtin == kAscii && src == ValueType::kBytes));
        }
        switch (inst.builtin) {
          case kUnixDate:
          case kGreatest:
          case kLeast:
          case kSafeAdd:
          case kSafeSubtract:
          case kSafeMultiply:
          case kSafeDivide:
          case kSafeNegate:
          case kSign:
          case kIsInf:
          case kIsNan:
          case kBitCount:
          case kIeeeDivide:
          case kInternalBitAnd:
          case kInternalBitOr:
          case kInternalBitXor:
            return false;
          default:
            return true;
        }
      }
    }
    return true;
  }

  // Conservative check: can instruction `id` itself allocate in LambStageArena
  // or report a fatal/replay failure (never catchable by IFERROR/ISERROR)?
  [[nodiscard]] bool InstHasFatal(size_t id,
                                  bool needs_slice_desc) const noexcept {
    using enum Kind;
    const auto& inst = code[id];
    switch (inst.kind) {
      case kInput:
        return inst.type == ValueType::kNumeric;
      case kFrameSlot:
        return inst.type == ValueType::kNumeric || needs_slice_desc;
      case kImm:
        return needs_slice_desc;
      case kInSet:
        // Deferred kDerivedErrReplay requests uncatchable sequential replay.
        return true;
      case kCast:
      case kSafeCast:
      case kPromoteNumeric:
        return inst.type == ValueType::kNumeric ||
               inst.type == ValueType::kVarChar ||
               code[inst.lhs].type == ValueType::kNumeric ||
               code[inst.lhs].type == ValueType::kVarChar;
      case kUnary:
        return inst.type == ValueType::kNumeric ||
               code[inst.lhs].type == ValueType::kNumeric;
      case kBinary:
      case kNullIf:
        return inst.type == ValueType::kNumeric ||
               code[inst.lhs].type == ValueType::kNumeric ||
               code[inst.rhs].type == ValueType::kNumeric ||
               (inst.kind == kBinary &&
                code[inst.lhs].type == ValueType::kVarChar && IsLike(inst.op));
      case kCallBuiltin:
        return !IsInlineBuiltin(id);
      default:
        return false;
    }
  }

  // True iff SQL errors may be OR-reduced across lanes and checked once at a
  // post-loop barrier (no arena allocation or fatal runtime_failure channel
  // that could shadow an earlier lane's SQL error on replay).
  [[nodiscard]] bool CanSinkErrors() const noexcept {
    if (NeedsArena()) return false;
    for (size_t i = 0; i < code.size(); ++i)
      if (InstHasFatal(i, /*needs_slice_desc=*/false)) return false;
    return true;
  }

  // Iterative Euler tour of the mask dominance tree (0 = kRootMask,
  // id + 1 = kMask at code[id]). Requires every MaskOf(id) == 0 or
  // (MaskOf(id) - 1 < id && code[MaskOf(id) - 1].kind == kMask).
  [[nodiscard]] bool ComputeMaskEulerTour(uint32_t* tin,
                                          uint32_t* tout) const noexcept {
    if (code.size() >= SIZE_MAX / (4 * sizeof(uint32_t)) - 1) return false;
    const size_t n = code.size() + 1;
    constexpr size_t kInlineTourNodes = 129;  // Zero heap alloc for <= 128 ops.
    std::array<uint32_t, 4 * kInlineTourNodes> small_buf;
    std::unique_ptr<uint32_t[]> heap_buf;
    uint32_t* first_child = small_buf.data();
    if (n > kInlineTourNodes) {
      heap_buf.reset(new (std::nothrow) uint32_t[4 * n]);
      if (!heap_buf) return false;
      first_child = heap_buf.get();
    }
    uint32_t* next_sib = first_child + n;
    uint32_t* stk_node = next_sib + n;
    uint32_t* stk_cur = stk_node + n;
    std::fill_n(first_child, n, UINT32_MAX);
    std::fill_n(next_sib, n, UINT32_MAX);
    for (uint32_t id = 0; id < code.size(); ++id) {
      if (code[id].kind != Kind::kMask) continue;
      const uint32_t p = MaskOf(id);
      const uint32_t m = id + 1;
      next_sib[m] = first_child[p];
      first_child[p] = m;
    }
    uint32_t timer = 0;
    size_t sp = 0;
    tin[0] = ++timer;
    stk_node[sp] = 0;
    stk_cur[sp] = first_child[0];
    ++sp;
    while (sp > 0) {
      const uint32_t c = stk_cur[sp - 1];
      if (c == UINT32_MAX) {
        tout[stk_node[--sp]] = timer;
        continue;
      }
      stk_cur[sp - 1] = next_sib[c];
      tin[c] = ++timer;
      stk_node[sp] = c;
      stk_cur[sp] = first_child[c];
      ++sp;
    }
    return true;
  }

  // Computes mask dominance intervals, liveness, slice-descriptor demand,
  // error/fatal flags, G1 value_scope/safe_scope, and passing-row demand on a
  // Valid() DAG.
  [[nodiscard]] std::vector<InstMeta> Analyze() const {
    using enum Kind;
    const size_t n = code.size();
    std::vector<InstMeta> meta(n);
    if (n == 0) return meta;
    bool has_mask_inst = !masks.empty();
    if (!has_mask_inst) {
      has_mask_inst = std::ranges::any_of(
          code, [](const Inst& inst) { return inst.kind == kMask; });
    }
    if (has_mask_inst) {
      std::vector<uint32_t> tin(n + 1, 0), tout(n + 1, 0);
      if (!ComputeMaskEulerTour(tin.data(), tout.data())) {
        throw std::bad_alloc();
      }
      for (size_t id = 0; id < n; ++id) {
        const uint32_t m = MaskOf(id);
        meta[id].mask_id = m;
        const uint32_t node =
            code[id].kind == kMask ? static_cast<uint32_t>(id + 1) : m;
        meta[id].dom_in = tin[node];
        meta[id].dom_out = tout[node];
      }
    } else {
      for (size_t id = 0; id < n; ++id) {
        meta[id].dom_in = 1;
        meta[id].dom_out = 1;
      }
    }
    auto mark_slice_desc = [&](uint32_t u) {
      if (IsLiteralLeaf(code[u].kind) && SliceInput(code[u].type))
        meta[u].flags |= InstMeta::kNeedsSliceDesc;
    };
    if (outputs.empty()) {
      meta.back().flags |= InstMeta::kIsLive;
      mark_slice_desc(static_cast<uint32_t>(n - 1));
      if (IsPredicate()) meta.back().passing = Demand::kTrue;
    } else {
      for (const uint32_t root : outputs) {
        meta[root].flags |= InstMeta::kIsLive;
        mark_slice_desc(root);
      }
    }
    // Single backward pass: liveness, slice-descriptor demand across all uses,
    // and passing-row demand (joined across shared DAG uses).
    for (auto id = static_cast<uint32_t>(n); id-- > 0;) {
      const auto& inst = code[id];
      if (SliceInput(inst.type)) {
        if (inst.kind == kNullIf || inst.kind == kNullIfError) {
          mark_slice_desc(inst.lhs);
        } else if (inst.kind == kCoalesce || inst.kind == kIfError) {
          mark_slice_desc(inst.lhs);
          mark_slice_desc(inst.rhs);
        } else if (inst.kind == kSelect) {
          mark_slice_desc(SelectThen(id));
          mark_slice_desc(SelectElse(id));
        }
      }
      if (!meta[id].IsLive()) continue;
      if (const uint32_t m = MaskOf(id); m != kRootMask)
        meta[m - 1].flags |= InstMeta::kIsLive;
      const Demand cur_demand = meta[id].passing;
      ForEachOperand(id, [&](uint32_t child, Mask edge) {
        meta[child].flags |= InstMeta::kIsLive;
        if (inst.kind != kMask && cur_demand != Demand::kUnknown) {
          meta[child].passing = JoinDemand(
              meta[child].passing, PassingOperand(inst, cur_demand, edge));
        }
      });
    }
    if (num_derived > 0) {
      std::vector<uint64_t> used;
      for (uint32_t id = 0; id < n; ++id) {
        if (!meta[id].IsLive()) continue;
        ForEachDerivedUse(id, [&](DerivedKind dk, uint32_t src) {
          used.push_back(DerivedUseKey(dk, src));
        });
      }
      std::sort(used.begin(), used.end());
      for (uint32_t id = 0; id < n; ++id) {
        if (code[id].kind == kDerivedFrame &&
            std::binary_search(
                used.begin(), used.end(),
                DerivedUseKey(code[id].GetDerivedKind(), code[id].rhs))) {
          meta[id].flags |= InstMeta::kIsLive;
        }
      }
    }
    // Single forward pass: G1 value_scope vs safe_scope and error/fatal flags.
    auto join_tag = [](FreqScopeTag a, FreqScopeTag b) noexcept {
      return FreqScope::JoinRank(a, b);
    };
    auto binding_tag = [](BindingScope s) noexcept {
      switch (s) {
        case BindingScope::kStatic:
          return FreqScopeTag::kStatic;
        case BindingScope::kQuery:
          return FreqScopeTag::kQuery;
        case BindingScope::kRow:
          return FreqScopeTag::kRow;
      }
      return FreqScopeTag::kRow;
    };
    for (uint32_t id = 0; id < n; ++id) {
      auto& out = meta[id];
      FreqScopeTag vs = binding_tag(code[id].Binding());
      ForEachOperand(id, [&](uint32_t def, Mask) {
        vs = join_tag(vs, meta[def].value_scope);
      });
      const FreqScopeTag ms = out.mask_id == kRootMask
                                  ? FreqScopeTag::kStatic
                                  : meta[out.mask_id - 1].value_scope;
      if (code[id].kind == kMask) vs = join_tag(vs, ms);
      out.value_scope = vs;
      out.safe_scope = join_tag(vs, ms);
      if (InstMayError(id)) out.flags |= InstMeta::kMayError;
      if (InstHasFatal(id, out.NeedsSliceDesc()))
        out.flags |= InstMeta::kHasFatal;
    }
    return meta;
  }
  [[nodiscard]] std::vector<InstMeta> ControlMeta() const {
    return HasShortCircuit() ? Analyze() : std::vector<InstMeta>{};
  }
  // Slice results and control-flow merges require StringSlice descriptors.
  // One definition has one representation across all consumers.
  [[nodiscard]] bool MaterializeLiteral(size_t id) const noexcept {
    if (id >= code.size() || !IsLiteralLeaf(code[id].kind) ||
        !SliceInput(code[id].type))
      return false;
    if (outputs.empty()) {
      if (id + 1 == code.size()) return true;
    } else if (std::ranges::find(outputs, id) != outputs.end()) {
      return true;
    }
    for (const auto& use : code) {
      if (!SliceInput(use.type)) continue;
      if ((use.kind == Kind::kNullIf || use.kind == Kind::kNullIfError) &&
          use.lhs == id)
        return true;
      if ((use.kind == Kind::kCoalesce || use.kind == Kind::kIfError) &&
          (use.lhs == id || use.rhs == id))
        return true;
      if (use.kind == Kind::kSelect && use.rhs <= extra_operands.size() &&
          extra_operands.size() - use.rhs >= 2 &&
          (extra_operands[use.rhs] == id || extra_operands[use.rhs + 1] == id))
        return true;
    }
    return false;
  }
  [[nodiscard]] bool NeedsArena() const noexcept {
    if (!outputs.empty() && BorrowsOutput()) return true;
    auto is_slice_lit = [&](uint32_t u) noexcept {
      return u < code.size() && IsLiteralLeaf(code[u].kind) &&
             SliceInput(code[u].type);
    };
    if (outputs.empty() && !code.empty() &&
        is_slice_lit(static_cast<uint32_t>(code.size() - 1)))
      return true;
    for (size_t i = 0; i < code.size(); ++i) {
      const auto& inst = code[i];
      if (inst.type == ValueType::kNumeric) return true;
      if (IsCast(inst.kind) && inst.lhs < i &&
          code[inst.lhs].type == ValueType::kVarChar)
        return true;
      if (!SliceInput(inst.type)) continue;
      if (inst.kind == Kind::kCallBuiltin || IsCast(inst.kind)) return true;
      if ((inst.kind == Kind::kNullIf || inst.kind == Kind::kNullIfError) &&
          is_slice_lit(inst.lhs))
        return true;
      if ((inst.kind == Kind::kCoalesce || inst.kind == Kind::kIfError) &&
          (is_slice_lit(inst.lhs) || is_slice_lit(inst.rhs)))
        return true;
      if (inst.kind == Kind::kSelect && inst.rhs <= extra_operands.size() &&
          extra_operands.size() - inst.rhs >= 2 &&
          (is_slice_lit(extra_operands[inst.rhs]) ||
           is_slice_lit(extra_operands[inst.rhs + 1])))
        return true;
    }
    return false;
  }
  // A validated DAG may return an earlier definition, including a
  // pointer into the arena. All such results must survive the next lane.
  [[nodiscard]] bool BorrowsOutput() const noexcept {
    if (outputs.empty()) return !code.empty() && !FixedWidth(code.back().type);
    for (auto id : outputs)
      if (id >= code.size() || !FixedWidth(code[id].type)) return true;
    return false;
  }
  // Fixed-width root-mask expressions that depend only on static/query inputs
  // can be precomputed once per batch as (value, null, err) and observed only
  // where demanded. Guarded (MaskOf(id) != kRootMask) instructions stay inside
  // their mask so lane-0 interpreter seeding never observes a skipped slot.
  [[nodiscard]] std::vector<uint8_t> InvariantMask() const {
    using enum Kind;
    std::vector<uint8_t> ready;
    size_t end = 0;
    for (size_t id = 0; id < code.size(); ++id) {
      const auto& op = code[id];
      if (MaskOf(id) != kRootMask || !FixedWidth(op.type)) continue;
      if (IsLiteralLeaf(op.kind) || op.kind == kNull) {
        if (ready.empty()) ready.resize(code.size());
        ready[id] = 1;
      } else if (!ready.empty() && (op.kind == kBinary || op.kind == kUnary) &&
                 ready[op.lhs] && (op.kind == kUnary || ready[op.rhs])) {
        ready[id] = 1;
        end = id + 1;
      }
    }
    ready.resize(end);
    return ready;
  }
  [[nodiscard]] bool HasShortCircuit() const noexcept {
    if (!masks.empty()) return true;
    for (const auto& inst : code) {
      if (HandlesError(inst.kind) || inst.kind == Kind::kMask ||
          inst.kind == Kind::kSelect || inst.kind == Kind::kCoalesce ||
          (inst.kind == Kind::kBinary && IsLogical(inst.op)))
        return true;
    }
    return false;
  }
  // Upper bounds on explicit slot counts so untrusted sparse ordinals cannot
  // trigger unbounded descriptor-table allocations during compilation.
  static constexpr uint32_t kMaxInputSlots = 65536;
  static constexpr uint32_t kMaxFrameSlots = 1U << 20;
  static constexpr uint32_t kMaxDerivedSlots = 1U << 20;

  LambScalar() = default;
  LambScalar(std::vector<Inst> ops, std::vector<uint32_t> roots = {},
             std::vector<uint32_t> inst_masks = {},
             std::vector<uint32_t> extra = {}, std::vector<int64_t> imms = {})
      : code(std::move(ops)),
        outputs(std::move(roots)),
        masks(std::move(inst_masks)),
        extra_operands(std::move(extra)),
        imm_words(std::move(imms)) {
    SyncSlotCounts();
  }
  // Sets num_inputs, num_frame_slots, and num_derived to cover the highest
  // referenced ordinal. UINT32_MAX is intentionally left uncovered so Valid()
  // rejects it.
  void SyncSlotCounts() noexcept {
    num_inputs = 0;
    num_frame_slots = 0;
    num_derived = 0;
    for (const auto& inst : code) {
      if (inst.Binding() == BindingScope::kRow) {
        if (inst.lhs < UINT32_MAX)
          num_inputs = std::max(num_inputs, inst.lhs + 1);
      } else if (inst.kind == Kind::kDerivedFrame) {
        if (inst.lhs < UINT32_MAX)
          num_derived = std::max(num_derived, inst.lhs + 1);
        if (inst.rhs < UINT32_MAX)
          num_frame_slots = std::max(num_frame_slots, inst.rhs + 1);
      } else if (inst.Binding() == BindingScope::kQuery) {
        const uint32_t slot = inst.kind == Kind::kInSet ? inst.rhs : inst.lhs;
        if (slot < UINT32_MAX)
          num_frame_slots = std::max(num_frame_slots, slot + 1);
      }
    }
  }

  std::vector<Inst> code;
  // The implicit single output is code.back(). Explicit outputs share one
  // input and literal frame. Result order need not match definition order.
  std::vector<uint32_t> outputs{};
  // Empty means every instruction runs under kRootMask (0). When non-empty,
  // size() == code.size(); masks[i] == 0 is kRootMask, else code[masks[i] - 1]
  // is a preceding kMask instruction.
  std::vector<uint32_t> masks{};
  // Flat side table for 3+ operand instructions (kSelect and kCallBuiltin with
  // arity >= 3).
  std::vector<uint32_t> extra_operands{};
  // Compile-time static immediate pool for kImm (1 word for FixedWidth,
  // 3 words {hi, lo, scale} for kNumeric, ceil(byte_len / 8) words for slices).
  // Serialized in the JIT cache key; kFrameSlot (lhs = slot, rhs = eq_group)
  // remains query-bound for SqlTemplate-rebindable literals.
  std::vector<int64_t> imm_words{};
  // Explicit binding-frame sizes; ordinals may appear in any order, repeat, or
  // leave slots unused as long as every reference is strictly below the bound.
  uint32_t num_inputs{};
  uint32_t num_frame_slots{};
  uint32_t num_derived{};
  [[nodiscard]] size_t DerivedWordOffset(uint32_t derived_slot) const noexcept {
    return static_cast<size_t>(num_frame_slots) +
           static_cast<size_t>(derived_slot) * kDerivedSlotWords;
  }
  [[nodiscard]] size_t FrameHeaderWords() const noexcept {
    return DerivedWordOffset(num_derived);
  }
  [[nodiscard]] uint32_t MaskOf(size_t id) const noexcept {
    return masks.empty() ? kRootMask : masks[id];
  }
  [[nodiscard]] uint32_t SelectThen(size_t id) const noexcept {
    return extra_operands[code[id].rhs];
  }
  [[nodiscard]] uint32_t SelectElse(size_t id) const noexcept {
    return extra_operands[code[id].rhs + 1];
  }
  [[nodiscard]] uint32_t InRangeLo(size_t id) const noexcept {
    return extra_operands[code[id].rhs];
  }
  [[nodiscard]] uint32_t InRangeHi(size_t id) const noexcept {
    return extra_operands[code[id].rhs + 1];
  }
  [[nodiscard]] CaseLutView DecodeCaseLut(const Inst& inst) const noexcept {
    CaseLutView v;
    v.base = imm_words[inst.rhs];
    const uint64_t m = std::bit_cast<uint64_t>(imm_words[inst.rhs + 1]);
    v.span = static_cast<uint8_t>(m & 0xFFU);
    v.null_mask = static_cast<uint16_t>((m >> 8U) & 0xFFFFU);
    v.else_is_null = (m & (uint64_t{1} << 24U)) != 0;
    v.all_byte_values = (m & (uint64_t{1} << 25U)) != 0;
    v.else_val = imm_words[inst.rhs + 2];
    v.values.fill(v.else_val);
    for (uint8_t s = 0; s < v.span; ++s) {
      v.values[s] = imm_words[inst.rhs + kCaseLutHeaderWords + s];
    }
    return v;
  }
  [[nodiscard]] uint32_t CallArg(size_t id, uint8_t index) const noexcept {
    const auto& inst = code[id];
    if (index == 0) return inst.lhs;
    if (inst.arity <= 2) return inst.rhs;
    return extra_operands[inst.rhs + (index - 1)];
  }
  bool operator==(const LambScalar&) const = default;
  // Frame slots precede a variable tail. A text slot holds a word offset
  // to the byte count and payload, so a copied binding needs no relocation.
  [[nodiscard]] static std::string_view LiteralText(
      const int64_t* body) noexcept {
    return {reinterpret_cast<const char*>(body + 1),
            static_cast<size_t>(*body)};
  }
  [[nodiscard]] static size_t ImmWordCount(ValueType type,
                                           uint32_t byte_len) noexcept {
    if (FixedWidth(type)) return 1;
    if (type == ValueType::kNumeric) return 3;
    if (SliceInput(type)) return (static_cast<size_t>(byte_len) + 7U) / 8U;
    return 0;
  }
  [[nodiscard]] std::string_view ImmText(const Inst& inst) const noexcept {
    if (inst.rhs == 0) return {};
    return {reinterpret_cast<const char*>(imm_words.data() + inst.lhs),
            inst.rhs};
  }
  [[nodiscard]] static bool IsLiteralLeaf(Kind kind) noexcept {
    return kind == Kind::kFrameSlot || kind == Kind::kImm;
  }
  // A static NULL or immediate needs no external binding. Like a query frame
  // slot it can be a complete projection, but cannot hide preceding work.
  [[nodiscard]] static bool ConstantLeaf(const Inst& inst) noexcept {
    return IsLiteralLeaf(inst.kind) || inst.kind == Kind::kNull;
  }
  // Fused filters and maps consume the same lane. Borrowed results must
  // remain live until publication in either execution mode.
  [[nodiscard]] static bool IsValueKind(Kind kind) noexcept {
    return kind != Kind::kMask && kind != Kind::kDerivedFrame;
  }
  [[nodiscard]] static bool DagValue(const Inst& inst) noexcept {
    return IsValueKind(inst.kind) && ScalarType(inst.type);
  }
  [[nodiscard]] static bool SliceInput(ValueType type) noexcept {
    return type == ValueType::kVarChar || type == ValueType::kBytes;
  }
  [[nodiscard]] static bool ByteLength(ScalarFunctionId id,
                                       ValueType type) noexcept {
    return (type == ValueType::kBytes &&
            (id == ScalarFunctionId::kCharLength ||
             id == ScalarFunctionId::kCharacterLength ||
             id == ScalarFunctionId::kLength)) ||
           id == ScalarFunctionId::kByteLength ||
           id == ScalarFunctionId::kOctetLength;
  }
  [[nodiscard]] static bool IsTrim(ScalarFunctionId id) noexcept {
    using enum ScalarFunctionId;
    return id == kTrim || id == kLtrim || id == kRtrim;
  }
  [[nodiscard]] static bool IsSubstring(ScalarFunctionId id) noexcept {
    using enum ScalarFunctionId;
    return id == kSubstr || id == kSubstring || id == kByteSubstr ||
           id == kLeft || id == kByteLeft || id == kUtf8Left || id == kRight ||
           id == kByteRight || id == kUtf8Right;
  }
  [[nodiscard]] static std::optional<ValueType> BuiltinResult(
      ScalarFunctionId builtin, ValueType input,
      std::optional<ValueType> second = {},
      std::optional<ValueType> third = {}) noexcept {
    if (input == ValueType::kDate) {
      using enum ScalarFunctionId;
      if (builtin == kDateDiff && second == ValueType::kDate &&
          third == ValueType::kVarChar)
        return ValueType::kInt64;
      if (!third && second == ValueType::kVarChar &&
          (builtin == kDateTrunc || builtin == kLastDay || builtin == kNextDay))
        return ValueType::kDate;
    }
    if (SliceInput(input) && second == input) {
      using enum ScalarFunctionId;
      const bool bytes = input == ValueType::kBytes;
      if (third == input && (builtin == kRegexpReplace ||
                             (bytes && builtin == kByteRegexpReplace)))
        return input;
      if (!third &&
          ((builtin == kRegexpContains && !bytes) || builtin == kRegexpMatch ||
           (bytes && builtin == kByteRegexpMatch)))
        return ValueType::kInt64;
      if (!third || *third == ValueType::kInt64) {
        if (builtin == kRegexpInstr || (bytes && builtin == kByteRegexpInstr))
          return ValueType::kInt64;
        if (builtin == kRegexpExtract || builtin == kRegexpSubstr ||
            (bytes && builtin == kByteRegexpExtract))
          return input;
      }
    }
    if (builtin == ScalarFunctionId::kInternalScalePartialSum &&
        input == ValueType::kBytes && second == ValueType::kInt64 && !third) {
      return ValueType::kBytes;
    }
    if ((builtin == ScalarFunctionId::kLpad ||
         builtin == ScalarFunctionId::kRpad) &&
        SliceInput(input) && second == ValueType::kInt64 &&
        (!third || SliceInput(*third)))
      return input;
    if (builtin == ScalarFunctionId::kReplace && second && third &&
        SliceInput(input) && SliceInput(*second) && SliceInput(*third))
      return input;
    if (IsSubstring(builtin)) {
      using enum ScalarFunctionId;
      if (!SliceInput(input) || second != ValueType::kInt64 ||
          (third && (*third != ValueType::kInt64 ||
                     (builtin != kSubstr && builtin != kSubstring &&
                      builtin != kByteSubstr))) ||
          ((builtin == kByteSubstr || builtin == kByteLeft ||
            builtin == kByteRight) &&
           input != ValueType::kBytes) ||
          ((builtin == kUtf8Left || builtin == kUtf8Right) &&
           input != ValueType::kVarChar))
        return {};
      return input;
    }
    if (third) return {};
    if (input == ValueType::kNumeric || second == ValueType::kNumeric) {
      using enum ScalarFunctionId;
      if (!second) {
        if (builtin == kIsInf || builtin == kIsNan) return ValueType::kInt64;
        if (builtin == kAbs || builtin == kSign || builtin == kCeil ||
            builtin == kCeiling || builtin == kFloor ||
            builtin == kSafeNegate || builtin == kGreatest || builtin == kLeast)
          return ValueType::kNumeric;
      }
      if (input == ValueType::kNumeric &&
          (!second || *second == ValueType::kInt64) &&
          (builtin == kRound || builtin == kTrunc || builtin == kTruncate))
        return ValueType::kNumeric;
      if (!second) return {};
      const auto other = input == ValueType::kNumeric ? *second : input;
      if (builtin == kSafeAdd || builtin == kSafeSubtract ||
          builtin == kSafeMultiply || builtin == kSafeDivide) {
        if (other == ValueType::kDouble) return ValueType::kDouble;
        if (other == ValueType::kNumeric || other == ValueType::kInt64)
          return ValueType::kNumeric;
      }
      if ((other == ValueType::kNumeric || other == ValueType::kInt64) &&
          (builtin == kMod || builtin == kDiv || builtin == kGreatest ||
           builtin == kLeast))
        return ValueType::kNumeric;
      return {};
    }
    if (input == ValueType::kDate) {
      using enum ScalarFunctionId;
      if (!second && (IsIntegerDatePart(builtin) || builtin == kUnixDate))
        return ValueType::kInt64;
      if ((!second && builtin == kLastDay) ||
          (second == ValueType::kInt64 && builtin == kAddMonths))
        return ValueType::kDate;
      if (second == ValueType::kDate && builtin == kMonthsBetween)
        return ValueType::kDouble;
      return {};
    }
    if (input == ValueType::kTime) {
      if (!second && IsTimeClockPart(builtin)) return ValueType::kInt64;
      return {};
    }
    if (!second && input == ValueType::kInt64 &&
        builtin == ScalarFunctionId::kDateFromUnixDate)
      return ValueType::kDate;
    if (SliceInput(input)) {
      using enum ScalarFunctionId;
      if (builtin == kSafeConvertBytesToString && input != ValueType::kBytes)
        return {};
      if (!second && TextEncoding::Encodes(builtin)) return ValueType::kVarChar;
      if (!second && TextEncoding::Decodes(builtin)) return ValueType::kBytes;
      if (!second &&
          (builtin == kUpper || builtin == kLower || builtin == kReverse ||
           (builtin == kByteReverse && input == ValueType::kBytes)))
        return input;
      if (IsTrim(builtin) && (!second || *second == input)) return input;
      if (second) {
        if (builtin == kRepeat && *second == ValueType::kInt64) return input;
        if (!SliceInput(*second)) return {};
        if (builtin == kStrpos ||
            (builtin == kByteStrpos && input == ValueType::kBytes))
          return ValueType::kInt64;
        if (input != *second) return {};
        if (builtin == kConcat) return input;
        if (builtin == kStartsWith || builtin == kEndsWith ||
            (input == ValueType::kVarChar &&
             (builtin == kContainsSubstr || builtin == kInstr)))
          return ValueType::kInt64;
        return {};
      }
      if (builtin == kAscii ||
          (builtin == kUnicode && input == ValueType::kVarChar))
        return ValueType::kInt64;
      if (builtin == kLength || builtin == kCharacterLength ||
          builtin == kCharLength || builtin == kByteLength ||
          builtin == kOctetLength)
        return ValueType::kInt64;
      return {};
    }
    if (input != ValueType::kInt64 && input != ValueType::kDouble) return {};
    using enum ScalarFunctionId;
    if (builtin == kRound || builtin == kTrunc || builtin == kTruncate) {
      if (second && *second != ValueType::kInt64) return {};
      return input;
    }
    if (second) {
      if (*second != ValueType::kInt64 && *second != ValueType::kDouble)
        return {};
      switch (builtin) {
        case kDiv:
        case kMod:
        case kInternalBitAnd:
        case kInternalBitOr:
        case kInternalBitXor:
        case kInternalShiftLeft:
        case kInternalShiftRight:
          if (input == ValueType::kInt64 && *second == ValueType::kInt64)
            return input;
          return {};
        case kGreatest:
        case kLeast:
        case kSafeAdd:
        case kSafeSubtract:
        case kSafeMultiply:
          return input == ValueType::kDouble || *second == ValueType::kDouble
                     ? ValueType::kDouble
                     : ValueType::kInt64;
        case kPow:
        case kPower:
        case kLog:
        case kAtan2:
        case kSafeDivide:
        case kIeeeDivide:
          return ValueType::kDouble;
        default:
          return {};
      }
    }
    if (builtin == kBitCount && input == ValueType::kInt64) return input;
    switch (builtin) {
      case kGreatest:
      case kLeast:
      case kAbs:
      case kSign:
      case kSafeNegate:
      case kFloor:
      case kCeil:
      case kCeiling:
        return input;
      case kIsInf:
      case kIsNan:
        return ValueType::kInt64;
      case kLog:
      case kLog10:
      case kCbrt:
      case kExp:
      case kCos:
      case kSin:
      case kTan:
      case kAtan:
      case kRadians:
      case kDegrees:
      case kCosh:
      case kSinh:
      case kTanh:
      case kCsc:
      case kSec:
      case kCot:
      case kSech:
      case kCsch:
      case kCoth:
      case kSqrt:
      case kLn:
      case kAcos:
      case kAsin:
        return ValueType::kDouble;
      default:
        return {};
    }
  }
  // Maps duplicate INT64 binary builtins to their canonical BinaryOperation
  // (U4a: eliminates kInternalShift{Left,Right} and INT64 kMod duplication).
  [[nodiscard]] static constexpr std::optional<BinaryOperation>
  CanonicalBinaryForBuiltin(ScalarFunctionId builtin, ValueType lhs,
                            ValueType rhs) noexcept {
    if (lhs != ValueType::kInt64 || rhs != ValueType::kInt64) return {};
    switch (builtin) {
      case ScalarFunctionId::kInternalShiftLeft:
        return BinaryOperation::kShiftLeft;
      case ScalarFunctionId::kInternalShiftRight:
        return BinaryOperation::kShiftRight;
      case ScalarFunctionId::kMod:
        return BinaryOperation::kModulo;
      default:
        return {};
    }
  }
  // N-ary builtin result type (U4a: lifts the arity <= 3 cap for variadic
  // kConcat and numeric kGreatest/kLeast up to UINT8_MAX operands).
  [[nodiscard]] static std::optional<ValueType> BuiltinResultN(
      ScalarFunctionId builtin, std::span<const ValueType> args) noexcept {
    if (args.empty() || args.size() > UINT8_MAX) return {};
    if (args.size() == 1) return BuiltinResult(builtin, args[0]);
    if (args.size() == 2) return BuiltinResult(builtin, args[0], args[1]);
    if (args.size() == 3) {
      if (const auto r = BuiltinResult(builtin, args[0], args[1], args[2])) {
        return r;
      }
    }
    using enum ScalarFunctionId;
    if (builtin == kConcat) {
      if (!SliceInput(args[0])) return {};
      for (size_t i = 1; i < args.size(); ++i) {
        if (args[i] != args[0]) return {};
      }
      return args[0];
    }
    if (builtin == kGreatest || builtin == kLeast) {
      bool any_double = false;
      for (const ValueType t : args) {
        if (t == ValueType::kDouble) {
          any_double = true;
        } else if (t != ValueType::kInt64) {
          return {};
        }
      }
      return any_double ? ValueType::kDouble : ValueType::kInt64;
    }
    return {};
  }
  [[nodiscard]] static std::optional<ValueType> UnaryResult(
      UnaryOperation op, ValueType type) noexcept {
    using enum UnaryOperation;
    if (type == ValueType::kNumeric && op == kMinus) return type;
    if ((type == ValueType::kDate || type == ValueType::kTime ||
         type == ValueType::kNumeric || SliceInput(type)) &&
        (op == kIsNull || op == kIsNotNull))
      return ValueType::kInt64;
    if (type != ValueType::kInt64 && type != ValueType::kDouble) return {};
    switch (op) {
      case kMinus:
        return type;
      case kIsNull:
      case kIsNotNull:
        return ValueType::kInt64;
      case kIsTrue:
      case kIsNotTrue:
      case kIsFalse:
      case kIsNotFalse:
      case kNot:
      case kBitwiseNot:
        if (type == ValueType::kInt64) return type;
        return {};
    }
    return {};
  }
  [[nodiscard]] static std::optional<ValueType> BranchResult(
      ValueType lhs, ValueType rhs) noexcept {
    using enum ValueType;
    if (lhs == rhs &&
        (lhs == kDate || lhs == kTime || lhs == kNumeric || SliceInput(lhs)))
      return lhs;
    if ((lhs != kInt64 && lhs != kDouble) || (rhs != kInt64 && rhs != kDouble))
      return {};
    return lhs == kDouble || rhs == kDouble ? kDouble : kInt64;
  }
  [[nodiscard]] static std::optional<ValueType> BinaryResult(
      BinaryOperation op, ValueType lhs, ValueType rhs) noexcept {
    using enum ValueType;
    if (lhs == kNumeric || rhs == kNumeric) {
      const auto other = lhs == kNumeric ? rhs : lhs;
      if (other != kNumeric && other != kInt64 && other != kDouble) return {};
      if (IsComparisonPredicate(op)) return kInt64;
      if (op == BinaryOperation::kModulo && other != kDouble) return kNumeric;
      if (op == BinaryOperation::kAdd || op == BinaryOperation::kSubtract ||
          op == BinaryOperation::kMultiply || op == BinaryOperation::kDivide)
        return other == kDouble ? kDouble : kNumeric;
      return {};
    }
    if (lhs == rhs && SliceInput(lhs) &&
        (IsComparisonPredicate(op) || (lhs == kVarChar && IsLike(op))))
      return kInt64;
    if (lhs == kDate && rhs == kDate &&
        (IsComparisonPredicate(op) || op == BinaryOperation::kSubtract))
      return kInt64;
    if (lhs == kTime && rhs == kTime && IsComparisonPredicate(op))
      return kInt64;
    if ((lhs == kDate && rhs == kInt64 &&
         (op == BinaryOperation::kAdd || op == BinaryOperation::kSubtract)) ||
        (lhs == kInt64 && rhs == kDate && op == BinaryOperation::kAdd))
      return kDate;
    if ((lhs != kInt64 && lhs != kDouble) || (rhs != kInt64 && rhs != kDouble))
      return {};
    if (TakesPredicates(op) || op == BinaryOperation::kModulo ||
        op == BinaryOperation::kShiftLeft ||
        op == BinaryOperation::kShiftRight) {
      if (lhs != kInt64 || rhs != kInt64) return {};
      return kInt64;
    }
    if (IsComparisonPredicate(op)) return kInt64;
    if (op == BinaryOperation::kDivide) return kDouble;
    if (op != BinaryOperation::kAdd && op != BinaryOperation::kSubtract &&
        op != BinaryOperation::kMultiply)
      return {};
    return lhs == kDouble || rhs == kDouble ? kDouble : kInt64;
  }
  [[nodiscard]] bool IsPredicate() const noexcept {
    return outputs.empty() && !code.empty() && Predicate(code.back());
  }
  struct Bindings {
    bool row{};
    bool query{};
    [[nodiscard]] bool Accepts(const Input* inputs,
                               const int64_t* literals) const noexcept {
      return (!row || inputs) && (!query || literals);
    }
  };
  [[nodiscard]] Bindings RequiredBindings() const noexcept {
    Bindings result;
    for (const auto& inst : code) {
      result.row |= inst.Binding() == BindingScope::kRow;
      result.query |= inst.Binding() == BindingScope::kQuery;
    }
    return result;
  }
  // Columns are physical ordinals in one input batch, filter first. Link
  // only definitions that must have succeeded on every passing lane.
  struct Dominance {
    struct Alias {
      size_t frame;
      uint32_t slot, filter_slot;
    };
    // Zero means evaluate locally. Otherwise one plus a filter definition ID.
    std::vector<std::vector<uint32_t>> sources;
    std::vector<Alias> aliases;
    std::vector<InstMeta> filter_meta;
  };
  using Columns = std::span<const std::span<const size_t>>;
  [[nodiscard]] std::optional<Dominance> LinkPassingRows(
      std::span<const LambScalar* const> projections, Columns columns) const {
    if (columns.size() != projections.size() + 1 || !Valid() ||
        !IsPredicate() || !outputs.empty())
      return {};
    Dominance links;
    std::map<std::tuple<Inst, size_t, uint32_t>, uint32_t> defs;
    links.filter_meta = ControlMeta();
    for (size_t frame = 0; frame < columns.size(); ++frame) {
      const auto* program = frame ? projections[frame - 1] : this;
      if (!program || (frame && !program->Valid()) ||
          columns[frame].size() != program->num_inputs)
        return {};
      std::vector<uint32_t> ids(program->code.size());
      for (uint32_t id = 0; id < ids.size(); ++id) {
        auto inst = program->code[id];
        using enum Kind;
        size_t column = 0;
        if (inst.kind == kInput) {
          column = columns[frame][inst.lhs];
          inst.lhs = 0;
        } else if (inst.kind == kImm && FixedWidth(inst.type)) {
          static_assert(sizeof(size_t) >= sizeof(uint64_t));
          column = static_cast<size_t>(
              std::bit_cast<uint64_t>(program->imm_words[inst.lhs]));
          inst.lhs = 0;
        }
        if (!DagValue(inst)) continue;
        if (!frame && !links.filter_meta.empty()) {
          const auto demand = links.filter_meta[id].passing;
          if (demand == Demand::kUnknown ||
              (demand == Demand::kAttempted && inst.kind != kInput))
            continue;
        }
        uint32_t third = 0;
        if (inst.kind != kInput && inst.kind != kNull &&
            !(inst.kind == kImm && FixedWidth(inst.type))) {
          const auto arity = EagerArity(inst);
          if (!arity || arity > 3 || !ids[inst.lhs]) continue;
          inst.lhs = ids[inst.lhs] - 1;
          if (arity >= 2) {
            const uint32_t a1 =
                inst.kind == kCallBuiltin ? program->CallArg(id, 1) : inst.rhs;
            if (!ids[a1]) continue;
            inst.rhs = ids[a1] - 1;
          }
          if (arity == 3) {
            third = ids[program->CallArg(id, 2)];
            if (!third) continue;
          }
        }
        const auto key = std::tuple{inst, column, third};
        if (!frame) {
          auto [it, fresh] = defs.try_emplace(key, id + 1);
          ids[id] = it->second;
          if (fresh) continue;
        } else {
          auto it = defs.find(key);
          if (it == defs.end()) continue;
          ids[id] = it->second;
        }
        if (inst.kind == kInput) {
          const uint32_t slot = program->code[id].lhs;
          const uint32_t filter_slot = code[ids[id] - 1].lhs;
          if (frame || slot != filter_slot)
            links.aliases.push_back({frame, slot, filter_slot});
        }
      }
      if (frame) links.sources.push_back(std::move(ids));
    }
    return links;
  }
  [[nodiscard]] bool Valid() const noexcept {
    uint32_t id = 0;
    if (code.empty() || code.size() >= UINT32_MAX ||
        extra_operands.size() > UINT32_MAX || imm_words.size() > UINT32_MAX ||
        num_inputs > kMaxInputSlots || num_frame_slots > kMaxFrameSlots ||
        num_derived > kMaxDerivedSlots)
      return false;
    if (!masks.empty() && masks.size() != code.size()) return false;
    // Track per-slot (type, predicate_result) for kInput and (kind, type) for
    // query frame slots without allocating O(num_inputs) for sparse frames.
    constexpr uint32_t kInlineSlots = 64;
    std::array<uint8_t, kInlineSlots> small_in{};
    std::array<uint8_t, kInlineSlots> small_frame{};
    std::unique_ptr<std::pair<uint32_t, uint8_t>[]> big_in;
    std::unique_ptr<std::pair<uint32_t, uint8_t>[]> big_frame;
    size_t big_in_count = 0, big_frame_count = 0;
    auto record_slot = [&](uint32_t slot, uint8_t tag, uint32_t bound,
                           std::array<uint8_t, kInlineSlots>& small,
                           std::unique_ptr<std::pair<uint32_t, uint8_t>[]>& big,
                           size_t& big_count) noexcept -> bool {
      if (slot >= bound) return false;
      if (bound <= kInlineSlots) {
        if (small[slot] != 0 && small[slot] != tag) return false;
        small[slot] = tag;
        return true;
      }
      if (!big) {
        big.reset(new (std::nothrow) std::pair<uint32_t, uint8_t>[code.size()]);
        if (!big) return false;
      }
      big[big_count++] = {slot, tag};
      return true;
    };
    constexpr size_t kInlineDerived = 32;
    std::array<std::pair<uint32_t, uint64_t>, kInlineDerived> small_derived;
    std::unique_ptr<std::pair<uint32_t, uint64_t>[]> big_derived;
    std::pair<uint32_t, uint64_t>* derived_slots = small_derived.data();
    size_t derived_count = 0;
    bool has_in_set = false;
    auto is_val = [&](uint32_t u) noexcept {
      return u < id && IsValueKind(code[u].kind);
    };
    for (const auto& inst : code) {
      if (const uint32_t m = MaskOf(id);
          m != kRootMask && (m - 1 >= id || code[m - 1].kind != Kind::kMask))
        return false;
      // Row and query slots are independent ordinal spaces; arbitrary order,
      // duplicate references (with identical tag), and unused slots are valid.
      static_assert(kValueTypeCount < 64);
      switch (inst.Binding()) {
        case BindingScope::kStatic:
          break;
        case BindingScope::kQuery: {
          if (inst.kind == Kind::kDerivedFrame) {
            const auto raw_dk = static_cast<uint8_t>(inst.unary);
            if (raw_dk >= kDerivedKindCount || inst.lhs >= num_derived ||
                static_cast<uint8_t>(inst.type) >= kValueTypeCount)
              return false;
            const auto dk = inst.GetDerivedKind();
            const auto tag = static_cast<uint8_t>(
                (dk == DerivedKind::kInSetDesc ? 0x80U : 0U) |
                (static_cast<uint8_t>(inst.type) + 1U));
            if (!record_slot(inst.rhs, tag, num_frame_slots, small_frame,
                             big_frame, big_frame_count))
              return false;
            if (derived_count == kInlineDerived && !big_derived) {
              big_derived.reset(new (std::nothrow)
                                    std::pair<uint32_t, uint64_t>[code.size()]);
              if (!big_derived) return false;
              std::copy_n(small_derived.data(), kInlineDerived,
                          big_derived.get());
              derived_slots = big_derived.get();
            }
            const uint64_t sig = (static_cast<uint64_t>(raw_dk) << 40U) |
                                 (static_cast<uint64_t>(inst.type) << 32U) |
                                 inst.rhs;
            derived_slots[derived_count++] = {inst.lhs, sig};
            break;
          }
          const bool is_in = inst.kind == Kind::kInSet;
          const uint32_t slot = is_in ? inst.rhs : inst.lhs;
          ValueType slot_type = inst.type;
          if (is_in) {
            if (!is_val(inst.lhs)) return false;
            slot_type = code[inst.lhs].type;
            has_in_set = true;
          }
          if (static_cast<uint8_t>(slot_type) >= kValueTypeCount) return false;
          const auto tag = static_cast<uint8_t>(
              (is_in ? 0x80U : 0U) | (static_cast<uint8_t>(slot_type) + 1U));
          if (!record_slot(slot, tag, num_frame_slots, small_frame, big_frame,
                           big_frame_count))
            return false;
          break;
        }
        case BindingScope::kRow: {
          if (static_cast<uint8_t>(inst.type) >= kValueTypeCount) return false;
          const auto tag = static_cast<uint8_t>(
              ((static_cast<uint8_t>(inst.type) + 1U) << 1U) |
              (inst.predicate_result ? 1U : 0U));
          if (!record_slot(inst.lhs, tag, num_inputs, small_in, big_in,
                           big_in_count))
            return false;
          break;
        }
      }
      if (inst.kind != Kind::kUnary && inst.kind != Kind::kDerivedFrame &&
          inst.unary != UnaryOperation{})
        return false;
      if (inst.kind != Kind::kCallBuiltin &&
          (inst.arity || inst.builtin != ScalarFunctionId::kUnknown))
        return false;
      if (inst.predicate_result &&
          (inst.type != ValueType::kInt64 ||
           (!(inst.kind == Kind::kInput &&
              (!outputs.empty() || id + 1 < code.size())) &&
            inst.kind != Kind::kNull && inst.kind != Kind::kCast &&
            inst.kind != Kind::kSafeCast && inst.kind != Kind::kSelect &&
            inst.kind != Kind::kCoalesce && inst.kind != Kind::kIfError &&
            inst.kind != Kind::kNullIfError)))
        return false;
      switch (inst.kind) {
        case Kind::kDerivedFrame: {
          if (MaskOf(id) != kRootMask || inst.op != BinaryOperation{})
            return false;
          switch (inst.GetDerivedKind()) {
            case DerivedKind::kLikeDesc:
              if (inst.type != ValueType::kVarChar) return false;
              break;
            case DerivedKind::kInSetDesc:
              if (inst.type != ValueType::kInt64 &&
                  inst.type != ValueType::kDate &&
                  inst.type != ValueType::kVarChar)
                return false;
              break;
            case DerivedKind::kSliceHeader8:
              if (!SliceInput(inst.type)) return false;
              break;
            case DerivedKind::kDivMagicI64:
              if (inst.type != ValueType::kInt64) return false;
              break;
          }
          break;
        }
        case Kind::kMask: {
          const auto raw_op = static_cast<uint8_t>(inst.op);
          if (raw_op >= kMaskOpCount || inst.rhs != 0 ||
              inst.type != ValueType::kInt64 || !is_val(inst.lhs))
            return false;
          const auto mop = inst.GetMaskOp();
          if ((mop == MaskOp::kIsTrue || mop == MaskOp::kIsNotTrue ||
               mop == MaskOp::kAndRight || mop == MaskOp::kOrRight) &&
              !Predicate(code[inst.lhs]))
            return false;
          break;
        }
        case Kind::kIsError:
        case Kind::kNullIfError:
          if (!is_val(inst.lhs) || inst.rhs || inst.op != BinaryOperation{} ||
              (inst.kind == Kind::kNullIfError &&
               inst.predicate_result != Predicate(code[inst.lhs])) ||
              inst.type != (inst.kind == Kind::kIsError ? ValueType::kInt64
                                                        : code[inst.lhs].type))
            return false;
          break;
        case Kind::kPromoteNumeric:
          if (inst.rhs || !is_val(inst.lhs) ||
              code[inst.lhs].type != ValueType::kInt64 ||
              inst.type != ValueType::kNumeric)
            return false;
          [[fallthrough]];
        case Kind::kCast:
        case Kind::kSafeCast:
          // For a decimal target rhs is the type immediate, not an SSA edge.
          if (!is_val(inst.lhs) ||
              (inst.type == ValueType::kNumeric
                   ? !NumericCastSpec::Valid(inst.rhs)
                   : inst.rhs != 0) ||
              inst.op != BinaryOperation{} ||
              (inst.kind == Kind::kPromoteNumeric &&
               Predicate(code[inst.lhs])) ||
              !CanCast(code[inst.lhs].type, inst.type, inst.predicate_result,
                       Predicate(code[inst.lhs])))
            return false;
          break;
        case Kind::kCheckBool:
          if (!is_val(inst.lhs) || inst.rhs || !IsLogical(inst.op) ||
              inst.type != ValueType::kInt64 ||
              code[inst.lhs].type != ValueType::kInt64 ||
              Predicate(code[inst.lhs]))
            return false;
          break;
        case Kind::kEmptyIn:
          if (!is_val(inst.lhs) || inst.rhs || inst.op != BinaryOperation{} ||
              Predicate(code[inst.lhs]) || inst.type != ValueType::kInt64)
            return false;
          break;
        case Kind::kInSet: {
          // rhs indexes the execution frame rather than another definition.
          if (!is_val(inst.lhs) || inst.type != ValueType::kInt64 ||
              inst.op != BinaryOperation{} || Predicate(code[inst.lhs]) ||
              IsLiteralLeaf(code[inst.lhs].kind))
            return false;
          const auto domain = code[inst.lhs].type;
          if (domain != ValueType::kInt64 && domain != ValueType::kDate &&
              domain != ValueType::kVarChar)
            return false;
          break;
        }
        case Kind::kCallBuiltin: {
          if (!inst.arity || (inst.arity == 1 && inst.rhs) ||
              !is_val(inst.lhs) || inst.op != BinaryOperation{} ||
              Predicate(code[inst.lhs]))
            return false;
          if (inst.arity == 1) {
            if (BuiltinResult(inst.builtin, code[inst.lhs].type) != inst.type)
              return false;
          } else if (inst.arity == 2) {
            if (!is_val(inst.rhs) || Predicate(code[inst.rhs])) return false;
            if (BuiltinResult(inst.builtin, code[inst.lhs].type,
                              code[inst.rhs].type) != inst.type)
              return false;
          } else {
            const size_t need = static_cast<size_t>(inst.arity) - 1U;
            if (inst.rhs > extra_operands.size() ||
                extra_operands.size() - inst.rhs < need)
              return false;
            std::array<ValueType, UINT8_MAX> arg_types;
            arg_types[0] = code[inst.lhs].type;
            for (uint8_t k = 1; k < inst.arity; ++k) {
              const uint32_t ak = extra_operands[inst.rhs + (k - 1U)];
              if (!is_val(ak) || Predicate(code[ak])) return false;
              arg_types[k] = code[ak].type;
            }
            if (BuiltinResultN(inst.builtin,
                               std::span<const ValueType>(
                                   arg_types.data(), inst.arity)) != inst.type)
              return false;
          }
          break;
        }
        case Kind::kUnary:
          if (!is_val(inst.lhs) || inst.rhs || inst.op != BinaryOperation{} ||
              (Predicate(code[inst.lhs]) && !Predicate(inst)) ||
              UnaryResult(inst.unary, code[inst.lhs].type) != inst.type)
            return false;
          break;
        case Kind::kNull:
          if (inst.lhs) return false;
          [[fallthrough]];
        case Kind::kInput:
          if (!ScalarType(inst.type) || inst.rhs != 0 ||
              inst.op != BinaryOperation{})
            return false;
          break;
        case Kind::kFrameSlot:
          // lhs is the frame slot (< num_frame_slots, checked above); rhs is
          // the canonical equivalence-group ID used by Merge CSE & rebind.
          if (!ScalarType(inst.type) || inst.rhs >= num_frame_slots ||
              inst.op != BinaryOperation{})
            return false;
          break;
        case Kind::kImm: {
          if (!ScalarType(inst.type) || inst.op != BinaryOperation{} ||
              (!SliceInput(inst.type) && inst.rhs != 0))
            return false;
          const size_t words = ImmWordCount(inst.type, inst.rhs);
          if (inst.lhs > imm_words.size() ||
              imm_words.size() - inst.lhs < words)
            return false;
          if (inst.type == ValueType::kNumeric) {
            const int64_t sc = imm_words[inst.lhs + 2];
            if (sc < 0 || sc > Numeric128::kMaxScale) return false;
          }
          break;
        }
        case Kind::kIfError:
        case Kind::kSelect:
        case Kind::kCoalesce: {
          const bool select = inst.kind == Kind::kSelect;
          if (inst.op != BinaryOperation{} || !is_val(inst.lhs)) return false;
          uint32_t yes_id = inst.lhs;
          uint32_t no_id = inst.rhs;
          if (select) {
            if (!Predicate(code[inst.lhs]) ||
                inst.rhs > extra_operands.size() ||
                extra_operands.size() - inst.rhs < 2)
              return false;
            yes_id = extra_operands[inst.rhs];
            no_id = extra_operands[inst.rhs + 1];
            if (!is_val(yes_id) || !is_val(no_id)) return false;
          } else if (!is_val(no_id)) {
            return false;
          }
          auto compatible = [&](const Inst& child) {
            return (child.kind == Kind::kNull && !child.predicate_result) ||
                   Predicate(child) == inst.predicate_result;
          };
          if (!compatible(code[yes_id]) || !compatible(code[no_id]) ||
              BranchResult(code[yes_id].type, code[no_id].type) != inst.type)
            return false;
          break;
        }
        case Kind::kInRange: {
          if (inst.type != ValueType::kInt64 ||
              (inst.InRangeFlags() & ~kInRangeFlagsMask) != 0 ||
              !is_val(inst.lhs) || inst.rhs > extra_operands.size() ||
              extra_operands.size() - inst.rhs < 2)
            return false;
          const uint32_t lo_id = extra_operands[inst.rhs];
          const uint32_t hi_id = extra_operands[inst.rhs + 1];
          if (!is_val(lo_id) || !is_val(hi_id)) return false;
          const Inst& xi = code[inst.lhs];
          const Inst& li = code[lo_id];
          const Inst& hi = code[hi_id];
          if (!IsLiteralLeaf(li.kind) || !IsLiteralLeaf(hi.kind)) return false;
          if (xi.type != ValueType::kInt64 && xi.type != ValueType::kDate &&
              xi.type != ValueType::kTime)
            return false;
          if (li.type != xi.type || hi.type != xi.type || Predicate(xi) ||
              Predicate(li) || Predicate(hi))
            return false;
          break;
        }
        case Kind::kCaseLut: {
          if (inst.op != BinaryOperation{} || inst.type != ValueType::kInt64 ||
              !is_val(inst.lhs) || code[inst.lhs].type != ValueType::kInt64 ||
              Predicate(code[inst.lhs]) || inst.rhs > imm_words.size() ||
              imm_words.size() - inst.rhs < kCaseLutHeaderWords)
            return false;
          const uint64_t mu = std::bit_cast<uint64_t>(imm_words[inst.rhs + 1]);
          if ((mu >> 26U) != 0) return false;
          const auto span = static_cast<uint8_t>(mu & 0xFFU);
          if (span == 0 || span > kCaseLutMaxSpan) return false;
          const auto null_mask = static_cast<uint16_t>((mu >> 8U) & 0xFFFFU);
          if (span < kCaseLutMaxSpan && (null_mask >> span) != 0) return false;
          if (imm_words.size() - inst.rhs < kCaseLutHeaderWords + span)
            return false;
          const bool else_null = (mu & (uint64_t{1} << 24U)) != 0;
          const bool all_byte = (mu & (uint64_t{1} << 25U)) != 0;
          if (all_byte) {
            const int64_t ev = imm_words[inst.rhs + 2];
            if (!else_null && (ev < 0 || ev > 255)) return false;
            for (uint8_t s = 0; s < span; ++s) {
              if ((null_mask & (uint16_t{1} << s)) != 0) continue;
              const int64_t sv = imm_words[inst.rhs + kCaseLutHeaderWords + s];
              if (sv < 0 || sv > 255) return false;
            }
          }
          break;
        }
        case Kind::kNullIf:
          if (inst.op != BinaryOperation::kEquals || !is_val(inst.lhs) ||
              !is_val(inst.rhs) || inst.type != code[inst.lhs].type)
            return false;
          [[fallthrough]];
        case Kind::kBinary:
          if (!is_val(inst.lhs) || !is_val(inst.rhs) ||
              (inst.op != BinaryOperation::kXor &&
               (Predicate(code[inst.lhs]) != IsLogical(inst.op) ||
                Predicate(code[inst.rhs]) != IsLogical(inst.op))) ||
              BinaryResult(inst.op, code[inst.lhs].type, code[inst.rhs].type) !=
                  (inst.kind == Kind::kNullIf ? ValueType::kInt64 : inst.type))
            return false;
          break;
        default:
          return false;
      }
      ++id;
    }
    auto consistent = [](std::pair<uint32_t, uint8_t>* data,
                         size_t count) noexcept {
      if (count <= 1) return true;
      std::sort(data, data + count);
      for (size_t i = 1; i < count; ++i)
        if (data[i].first == data[i - 1].first &&
            data[i].second != data[i - 1].second)
          return false;
      return true;
    };
    if (!consistent(big_in.get(), big_in_count) ||
        !consistent(big_frame.get(), big_frame_count))
      return false;
    if (derived_count > 1) {
      std::sort(derived_slots, derived_slots + derived_count);
      for (size_t i = 1; i < derived_count; ++i)
        if (derived_slots[i].first == derived_slots[i - 1].first &&
            derived_slots[i].second != derived_slots[i - 1].second)
          return false;
    }
    if (has_in_set) {
      if (derived_count == 0) return false;
      std::array<uint32_t, kInlineDerived> small_in_descs;
      std::unique_ptr<uint32_t[]> big_in_descs;
      uint32_t* in_descs = small_in_descs.data();
      if (derived_count > kInlineDerived) {
        big_in_descs.reset(new (std::nothrow) uint32_t[derived_count]);
        if (!big_in_descs) return false;
        in_descs = big_in_descs.get();
      }
      size_t in_count = 0;
      for (const auto& inst : code) {
        if (inst.kind == Kind::kDerivedFrame &&
            inst.GetDerivedKind() == DerivedKind::kInSetDesc)
          in_descs[in_count++] = inst.rhs;
      }
      if (in_count == 0) return false;
      std::sort(in_descs, in_descs + in_count);
      for (const auto& inst : code) {
        if (inst.kind == Kind::kInSet &&
            !std::binary_search(in_descs, in_descs + in_count, inst.rhs))
          return false;
      }
    }
    // Mask dominance: every operand definition must dominate the required use
    // mask of its edge (either the user's mask or its single-edge refinement).
    if (!masks.empty()) {
      const size_t mn = code.size() + 1;
      constexpr size_t kInlineTourNodes = 129;
      std::array<uint32_t, 2 * kInlineTourNodes> small_tour;
      std::unique_ptr<uint32_t[]> big_tour;
      uint32_t* tin = small_tour.data();
      if (mn > kInlineTourNodes) {
        big_tour.reset(new (std::nothrow) uint32_t[2 * mn]{});
        if (!big_tour) return false;
        tin = big_tour.get();
      } else {
        std::fill_n(tin, 2 * mn, uint32_t{0});
      }
      uint32_t* tout = tin + mn;
      if (!ComputeMaskEulerTour(tin, tout)) return false;
      auto dom = [&](uint32_t a, uint32_t b) noexcept {
        return a == kRootMask ||
               (b != kRootMask && tin[a] <= tin[b] && tout[b] <= tout[a]);
      };
      auto dom_edge = [&](uint32_t def_m, uint32_t use_m, MaskOp edge_op,
                          uint32_t guard_val) noexcept {
        if (dom(def_m, use_m)) return true;
        const auto& mi = code[def_m - 1];
        return mi.GetMaskOp() == edge_op && mi.lhs == guard_val &&
               dom(masks[def_m - 1], use_m);
      };
      for (uint32_t i = 0; i < code.size(); ++i) {
        const auto& inst = code[i];
        const uint32_t m = masks[i];
        using enum Kind;
        switch (inst.kind) {
          case kInput:
          case kFrameSlot:
          case kImm:
          case kDerivedFrame:
          case kNull:
            break;
          case kSelect:
            if (!dom(masks[inst.lhs], m) ||
                !dom_edge(masks[SelectThen(i)], m, MaskOp::kIsTrue, inst.lhs) ||
                !dom_edge(masks[SelectElse(i)], m, MaskOp::kIsNotTrue,
                          inst.lhs))
              return false;
            break;
          case kInRange:
            if (!dom(masks[inst.lhs], m) || !dom(masks[InRangeLo(i)], m) ||
                !dom(masks[InRangeHi(i)], m))
              return false;
            break;
          case kCoalesce:
            if (!dom(masks[inst.lhs], m) ||
                !dom_edge(masks[inst.rhs], m, MaskOp::kIsNull, inst.lhs))
              return false;
            break;
          case kIfError:
            if (!dom(masks[inst.lhs], m) ||
                !dom_edge(masks[inst.rhs], m, MaskOp::kOnError, inst.lhs))
              return false;
            break;
          case kBinary:
            if (!dom(masks[inst.lhs], m)) return false;
            if (IsLogical(inst.op)) {
              const auto mop = inst.op == BinaryOperation::kAnd
                                   ? MaskOp::kAndRight
                                   : MaskOp::kOrRight;
              if (!dom_edge(masks[inst.rhs], m, mop, inst.lhs)) return false;
            } else if (!dom_edge(masks[inst.rhs], m, MaskOp::kOnOk, inst.lhs)) {
              return false;
            }
            break;
          case kNullIf:
            if (!dom(masks[inst.lhs], m) ||
                !dom_edge(masks[inst.rhs], m, MaskOp::kOnOk, inst.lhs))
              return false;
            break;
          case kCallBuiltin:
            if (!dom(masks[inst.lhs], m)) return false;
            for (uint8_t k = 1; k < inst.arity; ++k) {
              uint32_t cur = masks[CallArg(i, k)];
              while (!dom(cur, m)) {
                const auto& mi = code[cur - 1];
                if (mi.GetMaskOp() != MaskOp::kOnOk) return false;
                bool earlier = false;
                for (uint8_t j = 0; j < k; ++j) {
                  if (mi.lhs == CallArg(i, j)) {
                    earlier = true;
                    break;
                  }
                }
                if (!earlier) return false;
                cur = masks[cur - 1];
              }
            }
            break;
          default:
            if (!dom(masks[inst.lhs], m)) return false;
            break;
        }
      }
    }
    // Root checks and O(N) single-pass liveness + slice-descriptor demand
    // (avoids O(N^2) MaterializeLiteral scans and heap allocs for <= 256 ops).
    // Explicit-output DAGs (including outputs.size() == 1, U4a) require every
    // instruction to be reachable; implicit single-root DAGs forbid dead
    // may_error / has_fatal ops (and require code.size() == 1 for a leaf root).
    constexpr uint8_t kLiveBit = 1U;
    constexpr uint8_t kNeedsSliceBit = 2U;
    constexpr size_t kInlineState = 256;
    std::array<uint8_t, kInlineState> small_state;
    std::unique_ptr<uint8_t[]> big_state;
    uint8_t* state = small_state.data();
    if (code.size() > kInlineState) {
      big_state.reset(new (std::nothrow) uint8_t[code.size()]{});
      if (!big_state) return false;
      state = big_state.get();
    } else {
      std::fill_n(state, code.size(), uint8_t{0});
    }
    if (!outputs.empty()) {
      if (outputs.size() > UINT32_MAX || !IsValueKind(code.back().kind))
        return false;
      for (auto root : outputs) {
        // Passthrough slice columns are gathered directly from the input.
        if (root >= code.size() || !IsValueKind(code[root].kind) ||
            MaskOf(root) != kRootMask ||
            (code[root].kind == Kind::kInput && SliceInput(code[root].type)))
          return false;
        state[root] |= kLiveBit;
      }
    } else {
      if (!IsValueKind(code.back().kind) ||
          MaskOf(code.size() - 1) != kRootMask)
        return false;
      if (code.back().kind == Kind::kInput || ConstantLeaf(code.back()))
        return code.size() == 1;
      state[code.size() - 1] |= kLiveBit;
    }
    auto mark_slice = [&](uint32_t u) noexcept {
      if (IsLiteralLeaf(code[u].kind) && SliceInput(code[u].type))
        state[u] |= kNeedsSliceBit;
    };
    for (size_t i = code.size(); i-- > 0;) {
      const auto& inst = code[i];
      if (inst.kind == Kind::kDerivedFrame) continue;
      // Propagate slice-descriptor demand from all consumers (including dead
      // ones, matching MaterializeLiteral) before visiting earlier operands.
      if (SliceInput(inst.type)) {
        if (inst.kind == Kind::kNullIf || inst.kind == Kind::kNullIfError) {
          mark_slice(inst.lhs);
        } else if (inst.kind == Kind::kCoalesce ||
                   inst.kind == Kind::kIfError) {
          mark_slice(inst.lhs);
          mark_slice(inst.rhs);
        } else if (inst.kind == Kind::kSelect) {
          mark_slice(SelectThen(i));
          mark_slice(SelectElse(i));
        }
      }
      if ((state[i] & kLiveBit) == 0) {
        if (!outputs.empty()) return false;
        if (InstMayError(i) ||
            InstHasFatal(i, (state[i] & kNeedsSliceBit) != 0))
          return false;
        continue;
      }
      if (const uint32_t m = MaskOf(i); m != kRootMask)
        state[m - 1] |= kLiveBit;
      ForEachOperand(static_cast<uint32_t>(i),
                     [&](uint32_t child, Mask) { state[child] |= kLiveBit; });
    }
    if (!outputs.empty() && derived_count > 0) {
      // Every kDerivedFrame in an explicit-output DAG must serve a live
      // consumer.
      constexpr size_t kInlineUsed = 64;
      std::array<uint64_t, kInlineUsed> small_used;
      std::unique_ptr<uint64_t[]> big_used;
      uint64_t* used = small_used.data();
      size_t used_count = 0;
      bool used_oom = false;
      for (uint32_t i = 0; i < code.size(); ++i) {
        if ((state[i] & kLiveBit) == 0) continue;
        ForEachDerivedUse(i, [&](DerivedKind dk, uint32_t src) {
          if (used_oom) return;
          if (used_count == kInlineUsed && !big_used) {
            big_used.reset(new (std::nothrow) uint64_t[code.size() * 2]);
            if (!big_used) {
              used_oom = true;
              return;
            }
            std::copy_n(small_used.data(), kInlineUsed, big_used.get());
            used = big_used.get();
          }
          used[used_count++] = DerivedUseKey(dk, src);
        });
        if (used_oom) return false;
      }
      std::sort(used, used + used_count);
      for (const auto& inst : code) {
        if (inst.kind == Kind::kDerivedFrame &&
            !std::binary_search(used, used + used_count,
                                DerivedUseKey(inst.GetDerivedKind(), inst.rhs)))
          return false;
      }
    }
    return true;
  }
};
static_assert(sizeof(LambScalar::Inst) <= 16);
}  // namespace tinylamb
#endif
