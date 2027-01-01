/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_OP_TRAITS_HPP
#define TINYLAMB_EXPRESSION_OP_TRAITS_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>

#include "common/constants.hpp"
#include "expression/function_registry.hpp"
#include "type/value.hpp"

namespace tinylamb {

// Evaluation-stability classification shared by AST rewriting, Cascades,
// PlanCache, and Lamb-IR. Ordered from purest to least pure so joining is max.
enum class Volatility : uint8_t {
  kImmutable = 0,  // Same result for the same inputs across calls/statements.
  kStable = 1,     // Fixed within one statement; may change across statements.
  kVolatile = 2,   // May change between evaluations within a statement.
};

[[nodiscard]] constexpr Volatility JoinVolatility(Volatility a,
                                                  Volatility b) noexcept {
  return static_cast<uint8_t>(a) >= static_cast<uint8_t>(b) ? a : b;
}

// G4 (U4c): four-class error classification along active lanes, encoded as a
// bitmask join-semilattice (bottom = kTotal = 0, join = bitwise OR) so joining
// `kDataError` and `kDeopt` preserves both instead of silently dropping either
// an observable SQL error or a speculative Tier C0 bailout.
// Fatal errors (OOM, kNoSpace, kTooBigData, kCorrupt, cancellation) are never
// suppressed by IFERROR/ISERROR/NULLIFERROR/SAFE_* or permissive conjunctions.
enum class ErrorClass : uint8_t {
  kTotal = 0,            // Cannot fail on valid typed inputs.
  kDataError = 1U << 0,  // Catchable SQL error (overflow, div-by-zero, domain).
  kDeopt = 1U << 1,      // Speculative fast-path bailout to Tier C0.
  kFatal = 1U << 2,      // Uncatchable failure (OOM, I/O, corrupt, cancel).
};

// G6/C4: order-preservation property over totally ordered non-NaN domain
// values, strictly separated from injectivity (e.g. `-x` is injective + kDesc,
// `BYTE_REVERSE` is injective + kNone, `FLOOR(x)` is non-injective + kAsc).
enum class Monotonicity : uint8_t {
  kNone = 0,
  kAsc = 1,
  kDesc = 2,
};

// G6: static per-operator algebraic, nullability, and stability traits.
// Default-initialized traits are maximally conservative.
struct OpTraits {
  Volatility volatility{Volatility::kVolatile};
  // True iff ANY NULL operand guarantees a NULL result (assuming valid arity
  // and operand types, without raising a SQL error from this operator itself).
  bool null_strict{false};
  // True iff when ALL operands are non-NULL and the operator succeeds without
  // error, the result is guaranteed non-NULL.
  bool non_null_on_non_null{false};
  bool injective{false};
  Monotonicity monotonicity{Monotonicity::kNone};

  constexpr bool operator==(const OpTraits&) const noexcept = default;
};

// G6: aggregate capabilities shared by Cascades (PartialAggMode / EagerAgg /
// ROLLUP lattice) and Lamb-IR (K4/K5/K9/K11/K13).
struct AggregateTraits {
  bool ignores_nulls_default{true};
  bool idempotent_distinct{false};
  bool empty_is_zero{false};
  bool order_sensitive{false};
  bool supports_partial_mode{false};
  bool self_decomposable{false};
  bool count_decomposable{false};
  bool is_deterministic{true};

  constexpr bool operator==(const AggregateTraits&) const noexcept = default;
};

// Shared comparison/logical operator helpers (single canonical definition).
[[nodiscard]] constexpr bool IsRelationalComparison(
    BinaryOperation op) noexcept {
  using enum BinaryOperation;
  return op == kEquals || op == kNotEquals || op == kLessThan ||
         op == kLessThanEquals || op == kGreaterThan ||
         op == kGreaterThanEquals;
}

// Reverses operand order of a comparison (`a <op> b` == `b <flip(op)> a`,
// exact including IEEE NaN and NULL). Non-ordered ops are returned unchanged.
[[nodiscard]] constexpr BinaryOperation FlipComparison(
    BinaryOperation op) noexcept {
  using enum BinaryOperation;
  switch (op) {
    case kLessThan:
      return kGreaterThan;
    case kLessThanEquals:
      return kGreaterThanEquals;
    case kGreaterThan:
      return kLessThan;
    case kGreaterThanEquals:
      return kLessThanEquals;
    default:
      return op;
  }
}

// Logical negation of a relational comparison on totally ordered (non-NaN)
// operands. Callers must guard against IEEE NaN on ordered comparisons.
[[nodiscard]] constexpr BinaryOperation NegateComparison(
    BinaryOperation op) noexcept {
  using enum BinaryOperation;
  switch (op) {
    case kEquals:
      return kNotEquals;
    case kNotEquals:
      return kEquals;
    case kLessThan:
      return kGreaterThanEquals;
    case kLessThanEquals:
      return kGreaterThan;
    case kGreaterThan:
      return kLessThanEquals;
    case kGreaterThanEquals:
      return kLessThan;
    default:
      return op;
  }
}

namespace op_traits_detail {

constexpr OpTraits StrictScalar(bool inj = false,
                                Monotonicity mono = Monotonicity::kNone) {
  return OpTraits{
      .volatility = Volatility::kImmutable,
      .null_strict = true,
      .non_null_on_non_null = true,
      .injective = inj,
      .monotonicity = mono,
  };
}

constexpr OpTraits SafeArithScalar() {
  return OpTraits{
      .volatility = Volatility::kImmutable,
      .null_strict = true,
      .non_null_on_non_null = false,
      .injective = false,
      .monotonicity = Monotonicity::kNone,
  };
}

consteval std::array<OpTraits, detail::kScalarFunctionIdTableSize>
BuildScalarFunctionTraitsTable() {
  using enum ScalarFunctionId;
  using M = Monotonicity;

  std::array<OpTraits, detail::kScalarFunctionIdTableSize> t{};
  // Every registered builtin except kUnknown defaults to immutable with
  // conservative nullability/algebraic traits; entries below tighten only
  // properties verified against function_call_expression.cpp.
  for (size_t i = 1; i < t.size(); ++i) {
    t[i] = OpTraits{.volatility = Volatility::kImmutable};
  }
  auto set = [&](ScalarFunctionId id, OpTraits tr) {
    t[static_cast<size_t>(id)] = tr;
  };
  auto set_vol = [&](ScalarFunctionId id, Volatility v) {
    t[static_cast<size_t>(id)].volatility = v;
  };

  // Volatile / stable builtins (matches GetFunctionVolatility).
  set_vol(kRand, Volatility::kVolatile);
  set_vol(kGenerateUuid, Volatility::kVolatile);
  set_vol(kError, Volatility::kVolatile);
  for (ScalarFunctionId id :
       {kCurrentCatalog, kCurrentDate, kCurrentDatetime, kCurrentRole,
        kCurrentSchema, kCurrentTime, kCurrentTimestamp, kCurrentUser,
        kLocalTime, kLocalTimestamp, kSessionUser, kUser}) {
    set_vol(id, Volatility::kStable);
  }

  // ISERROR always yields a non-NULL boolean result; other control builtins
  // (COALESCE, IFNULL, IF, IFERROR, NULLIFERROR, NULLIF) keep the default
  // non-strict, nullable, immutable traits.
  t[static_cast<size_t>(kIserror)].non_null_on_non_null = true;

  // SAFE_* arithmetic: null-strict, may produce NULL on overflow/div-by-zero.
  for (ScalarFunctionId id :
       {kSafeAdd, kSafeMultiply, kSafeSubtract, kSafeDivide, kSafeNegate}) {
    set(id, SafeArithScalar());
  }

  // Strict scalar builtins with verified monotonicity / injectivity.
  for (ScalarFunctionId id :
       {kSign, kCbrt, kSqrt, kLn, kLog10, kAsin, kCeil, kCeiling, kFloor}) {
    set(id, StrictScalar(/*inj=*/false, M::kAsc));
  }
  set(kAcos, StrictScalar(/*inj=*/false, M::kDesc));
  set(kDateFromUnixDate, StrictScalar(/*inj=*/true, M::kAsc));
  for (ScalarFunctionId id : {kByteReverse, kToHex, kToBase64, kToBase32}) {
    set(id, StrictScalar(/*inj=*/true, M::kNone));
  }

  // Strict scalar builtins without verified monotonicity / injectivity
  // (e.g. BIT_CAST_TO_* and UNIX_DATE accept STRING/BYTES/TIMESTAMP/DOUBLE).
  for (ScalarFunctionId id : {kIsInf,
                              kIsNan,
                              kBitCount,
                              kIeeeDivide,
                              kInternalBitAnd,
                              kInternalBitOr,
                              kInternalBitXor,
                              kBitCastToInt64,
                              kBitCastToUint64,
                              kPi,
                              kAtan2,
                              kUnixDate,
                              kAbs,
                              kDiv,
                              kMod,
                              kInternalShiftLeft,
                              kInternalShiftRight,
                              kLog,
                              kPow,
                              kPower,
                              kRound,
                              kTrunc,
                              kTruncate,
                              kGreatest,
                              kLeast,
                              kLength,
                              kCharLength,
                              kCharacterLength,
                              kByteLength,
                              kOctetLength,
                              kStartsWith,
                              kEndsWith,
                              kStrpos,
                              kByteStrpos,
                              kInstr,
                              kAscii,
                              kUnicode,
                              kLower,
                              kUpper,
                              kTrim,
                              kLtrim,
                              kRtrim,
                              kSubstr,
                              kSubstring,
                              kByteSubstr,
                              kLeft,
                              kRight,
                              kByteLeft,
                              kByteRight,
                              kUtf8Left,
                              kUtf8Right,
                              kReplace,
                              kConcat,
                              kChr,
                              kReverse}) {
    set(id, StrictScalar());
  }

  // Fixed single-argument integer EXTRACT parts (null-strict, non-null on
  // non-null; year/isoyear are monotonically non-decreasing on DATE/TIMESTAMP
  // assuming 1-arg / a fixed timezone).
  for (size_t i = 1; i < t.size(); ++i) {
    const auto id = static_cast<ScalarFunctionId>(i);
    if (IsIntegerDatePart(id)) {
      const M mono =
          (id == kExtractYear || id == kExtractIsoyear) ? M::kAsc : M::kNone;
      set(id, StrictScalar(/*inj=*/false, mono));
    }
  }

  return t;
}

inline constexpr std::array<OpTraits, detail::kScalarFunctionIdTableSize>
    kScalarFunctionTraits = BuildScalarFunctionTraitsTable();

}  // namespace op_traits_detail

// O(1) constexpr trait lookup for every ScalarFunctionId.
[[nodiscard]] constexpr OpTraits GetScalarFunctionTraits(
    ScalarFunctionId id) noexcept {
  const auto idx = static_cast<size_t>(id);
  return idx < op_traits_detail::kScalarFunctionTraits.size()
             ? op_traits_detail::kScalarFunctionTraits[idx]
             : OpTraits{};
}

// O(1) constexpr capability lookup for every AggregationType.
[[nodiscard]] constexpr AggregateTraits GetAggregateTraits(
    AggregationType type) noexcept {
  using enum AggregationType;
  switch (type) {
    case kCount:
    case kCountIf:
      return {.ignores_nulls_default = true,
              .empty_is_zero = true,
              .count_decomposable = true};
    case kRegrCount:
      return {.ignores_nulls_default = true, .empty_is_zero = true};
    case kSum:
    case kAvg:
      return {.ignores_nulls_default = true, .supports_partial_mode = true};
    case kMin:
    case kMax:
    case kLogicalAnd:
    case kLogicalOr:
    case kBitAnd:
    case kBitOr:
      return {.ignores_nulls_default = true,
              .idempotent_distinct = true,
              .self_decomposable = true};
    case kBitXor:
      return {.ignores_nulls_default = true, .self_decomposable = true};
    case kAnyValue:
      return {.ignores_nulls_default = true,
              .idempotent_distinct = true,
              .self_decomposable = true,
              .is_deterministic = false};
    case kArrayAgg:
      return {.ignores_nulls_default = false, .order_sensitive = true};
    case kStringAgg:
    case kArrayConcatAgg:
      return {.ignores_nulls_default = true, .order_sensitive = true};
    default:
      return {.ignores_nulls_default = true};
  }
}

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_OP_TRAITS_HPP
