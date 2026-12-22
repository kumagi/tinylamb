/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_OP_TRAITS_HPP
#define TINYLAMB_EXPRESSION_OP_TRAITS_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>

#include "common/constants.hpp"
#include "expression/function_registry.hpp"
#include "expression/lamb_facts.hpp"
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

[[nodiscard]] constexpr ErrorClass JoinErrorClass(ErrorClass a,
                                                  ErrorClass b) noexcept {
  return static_cast<ErrorClass>(static_cast<uint8_t>(a) |
                                 static_cast<uint8_t>(b));
}

[[nodiscard]] constexpr bool HasErrorClass(ErrorClass mask,
                                           ErrorClass bit) noexcept {
  return (static_cast<uint8_t>(mask) & static_cast<uint8_t>(bit)) != 0;
}

// True iff `mask` may raise a user-observable error (catchable SQL error or
// uncatchable fatal failure; `kFatal` dominates, while `kDeopt` alone is an
// invisible speculative bailout to Tier C0).
[[nodiscard]] constexpr bool MayRaiseObservableError(ErrorClass mask) noexcept {
  return HasErrorClass(mask, ErrorClass::kDataError) ||
         HasErrorClass(mask, ErrorClass::kFatal);
}

// G6/C4: order-preservation property over totally ordered non-NaN domain
// values, strictly separated from injectivity (e.g. `-x` is injective + kDesc,
// `BYTE_REVERSE` is injective + kNone, `FLOOR(x)` is non-injective + kAsc).
enum class Monotonicity : uint8_t {
  kNone = 0,
  kAsc = 1,
  kDesc = 2,
};

// G6: static per-operator algebraic, nullability, and effect traits.
// Default-initialized traits are maximally conservative.
struct OpTraits {
  Volatility volatility{Volatility::kVolatile};
  ErrorClass error_class{ErrorClass::kFatal};
  // True iff ANY NULL operand guarantees a NULL result (assuming valid arity
  // and operand types, without raising a SQL error from this operator itself).
  bool null_strict{false};
  // True iff when ALL operands are non-NULL and the operator succeeds without
  // error, the result is guaranteed non-NULL.
  bool non_null_on_non_null{false};
  // True iff `f(a, b) == f(b, a)` on equal-typed, non-erroring operands
  // (callers must still check signedness, collation, and error order).
  bool commutative{false};
  bool injective{false};
  Monotonicity monotonicity{Monotonicity::kNone};
  // True iff non-NULL results are canonical BOOL (INT64 in {0, 1}).
  bool returns_bool{false};
  // True iff the operator may allocate variable-length/arena memory.
  bool may_allocate{true};
  // True iff the operator catches/suppresses *operand* catchable SQL errors
  // (IFERROR/NULLIFERROR/ISERROR). SAFE_* arithmetic only turns its own
  // overflow/div-by-zero into NULL (e.g. SAFE_ADD(1/0, 1) still errors), so it
  // leaves this false and sets error_class=kTotal, non_null_on_non_null=false.
  bool suppresses_data_error{false};
  // True iff the operator does not evaluate all operands eagerly.
  bool short_circuits{false};

  [[nodiscard]] constexpr EffectFlags ToEffectFlags() const noexcept {
    if (volatility != Volatility::kImmutable) {
      return EffectFlags::Conservative();
    }
    if (error_class == ErrorClass::kTotal && !may_allocate) {
      return EffectFlags::Pure();
    }
    // Immutable operators that may raise a data/fatal error cannot be freely
    // speculated, hoisted, reordered, or dropped under kStrict, but may be
    // duplicated on the same active mask (same deterministic outcome).
    EffectFlags flags{};
    flags.can_duplicate = !HasErrorClass(error_class, ErrorClass::kFatal);
    return flags;
  }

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

[[nodiscard]] constexpr bool IsDistinctComparison(BinaryOperation op) noexcept {
  return op == BinaryOperation::kIsDistinctFrom ||
         op == BinaryOperation::kIsNotDistinctFrom;
}

[[nodiscard]] constexpr bool IsLogicalBinaryOp(BinaryOperation op) noexcept {
  return op == BinaryOperation::kAnd || op == BinaryOperation::kOr ||
         op == BinaryOperation::kXor;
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

// Returns the flipped relational comparison, or std::nullopt for
// non-relational ops (and for kNotEquals when !allow_not_equals).
[[nodiscard]] constexpr std::optional<BinaryOperation> TryFlipComparison(
    BinaryOperation op, bool allow_not_equals = true) noexcept {
  using enum BinaryOperation;
  switch (op) {
    case kEquals:
      return kEquals;
    case kNotEquals:
      return allow_not_equals ? std::optional<BinaryOperation>(kNotEquals)
                              : std::nullopt;
    case kLessThan:
      return kGreaterThan;
    case kLessThanEquals:
      return kGreaterThanEquals;
    case kGreaterThan:
      return kLessThan;
    case kGreaterThanEquals:
      return kLessThanEquals;
    default:
      return std::nullopt;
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

constexpr OpTraits StrictScalar(ErrorClass err, bool may_alloc = false,
                                bool ret_bool = false, bool comm = false,
                                bool inj = false,
                                Monotonicity mono = Monotonicity::kNone) {
  return OpTraits{
      .volatility = Volatility::kImmutable,
      .error_class = err,
      .null_strict = true,
      .non_null_on_non_null = true,
      .commutative = comm,
      .injective = inj,
      .monotonicity = mono,
      .returns_bool = ret_bool,
      .may_allocate = may_alloc,
      .suppresses_data_error = false,
      .short_circuits = false,
  };
}

constexpr OpTraits SafeArithScalar(bool comm = false) {
  return OpTraits{
      .volatility = Volatility::kImmutable,
      .error_class = ErrorClass::kTotal,
      .null_strict = true,
      .non_null_on_non_null = false,
      .commutative = comm,
      .injective = false,
      .monotonicity = Monotonicity::kNone,
      .returns_bool = false,
      .may_allocate = false,
      .suppresses_data_error = false,
      .short_circuits = false,
  };
}

consteval std::array<OpTraits, detail::kScalarFunctionIdTableSize>
BuildScalarFunctionTraitsTable() {
  using enum ScalarFunctionId;
  using EC = ErrorClass;
  using M = Monotonicity;

  std::array<OpTraits, detail::kScalarFunctionIdTableSize> t{};
  // Every registered builtin except kUnknown defaults to immutable with
  // conservative error/nullability/allocation traits; entries below tighten
  // only properties verified against function_call_expression.cpp.
  for (size_t i = 1; i < t.size(); ++i) {
    t[i] = OpTraits{
        .volatility = Volatility::kImmutable,
        .error_class = EC::kDataError,
        .may_allocate = true,
    };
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
       {kCurrentDate, kCurrentDatetime, kCurrentTime, kCurrentTimestamp,
        kCurrentUser, kSessionUser, kUser}) {
    set_vol(id, Volatility::kStable);
  }

  // Error-suppressing / short-circuiting control builtins.
  for (ScalarFunctionId id : {kCoalesce, kIfnull, kIf}) {
    OpTraits tr = t[static_cast<size_t>(id)];
    tr.error_class = EC::kTotal;
    tr.may_allocate = false;
    tr.short_circuits = true;
    set(id, tr);
  }
  {
    OpTraits tr = t[static_cast<size_t>(kIferror)];
    tr.error_class = EC::kTotal;
    tr.may_allocate = false;
    tr.suppresses_data_error = true;
    tr.short_circuits = true;
    set(kIferror, tr);
  }
  {
    OpTraits tr = t[static_cast<size_t>(kNulliferror)];
    tr.error_class = EC::kTotal;
    tr.may_allocate = false;
    tr.suppresses_data_error = true;
    set(kNulliferror, tr);
  }
  {
    OpTraits tr = t[static_cast<size_t>(kIserror)];
    tr.error_class = EC::kTotal;
    tr.non_null_on_non_null = true;
    tr.returns_bool = true;
    tr.may_allocate = false;
    tr.suppresses_data_error = true;
    set(kIserror, tr);
  }
  // NULLIF(a, b) is NOT null-strict in b (NULLIF(1, NULL) == 1) and may return
  // NULL on non-NULL equal inputs.
  {
    OpTraits tr = t[static_cast<size_t>(kNullif)];
    tr.error_class = EC::kDataError;
    tr.may_allocate = false;
    set(kNullif, tr);
  }

  // SAFE_* arithmetic: null-strict, may produce NULL on overflow/div-by-zero.
  set(kSafeAdd, SafeArithScalar(/*comm=*/true));
  set(kSafeMultiply, SafeArithScalar(/*comm=*/true));
  set(kSafeSubtract, SafeArithScalar());
  set(kSafeDivide, SafeArithScalar());
  set(kSafeNegate, SafeArithScalar());

  // Total, fixed-width, strict scalar math/bitwise builtins (on valid types).
  set(kSign, StrictScalar(EC::kTotal, false, false, false, false, M::kAsc));
  set(kIsInf, StrictScalar(EC::kTotal, false, /*ret_bool=*/true));
  set(kIsNan, StrictScalar(EC::kTotal, false, /*ret_bool=*/true));
  set(kBitCount, StrictScalar(EC::kTotal));
  set(kIeeeDivide, StrictScalar(EC::kTotal));
  set(kInternalBitAnd, StrictScalar(EC::kTotal, false, false, /*comm=*/true));
  set(kInternalBitOr, StrictScalar(EC::kTotal, false, false, /*comm=*/true));
  set(kInternalBitXor, StrictScalar(EC::kTotal, false, false, /*comm=*/true));
  // BIT_CAST_TO_{INT,UINT}64 also accept STRING/BYTES (fails when size > 8,
  // non-injective: b"" and b"\x00" both yield 0) and DOUBLE (splits -0.0/+0.0);
  // refine to kTotal/injective only on verified INT64/UINT64 inputs.
  set(kBitCastToInt64, StrictScalar(EC::kDataError));
  set(kBitCastToUint64, StrictScalar(EC::kDataError));
  set(kPi, StrictScalar(EC::kTotal));
  set(kAtan2, StrictScalar(EC::kTotal));
  set(kCbrt, StrictScalar(EC::kTotal, false, false, false, false, M::kAsc));
  // UNIX_DATE also accepts STRING (parse may fail, non-monotone on unpadded
  // strings) and TIMESTAMP (truncates to day, non-injective; fails on invalid);
  // refine to kTotal/injective/kAsc only on verified DATE inputs.
  set(kUnixDate, StrictScalar(EC::kDataError));

  // Strict fixed-width math/bitwise builtins that may raise kDataError on some
  // inputs (e.g. ABS(INT64_MIN), DIV/MOD by 0, negative shift, SQRT(<0),
  // NUMERIC FLOOR/CEIL/ROUND overflow, GREATEST/LEAST collation conflict).
  set(kAbs, StrictScalar(EC::kDataError));
  set(kDiv, StrictScalar(EC::kDataError));
  set(kMod, StrictScalar(EC::kDataError));
  set(kInternalShiftLeft, StrictScalar(EC::kDataError));
  set(kInternalShiftRight, StrictScalar(EC::kDataError));
  set(kSqrt, StrictScalar(EC::kDataError, false, false, false, false, M::kAsc));
  set(kLn, StrictScalar(EC::kDataError, false, false, false, false, M::kAsc));
  set(kLog, StrictScalar(EC::kDataError));
  set(kLog10,
      StrictScalar(EC::kDataError, false, false, false, false, M::kAsc));
  set(kPow, StrictScalar(EC::kDataError));
  set(kPower, StrictScalar(EC::kDataError));
  set(kAcos,
      StrictScalar(EC::kDataError, false, false, false, false, M::kDesc));
  set(kAsin, StrictScalar(EC::kDataError, false, false, false, false, M::kAsc));
  set(kCeil, StrictScalar(EC::kDataError, false, false, false, false, M::kAsc));
  set(kCeiling,
      StrictScalar(EC::kDataError, false, false, false, false, M::kAsc));
  set(kFloor,
      StrictScalar(EC::kDataError, false, false, false, false, M::kAsc));
  set(kRound, StrictScalar(EC::kDataError));
  set(kTrunc, StrictScalar(EC::kDataError));
  set(kTruncate, StrictScalar(EC::kDataError));
  // GREATEST/LEAST are NOT marked commutative because of -0.0/+0.0 and
  // case-insensitive tie-breaking keeping the first operand.
  set(kGreatest, StrictScalar(EC::kDataError));
  set(kLeast, StrictScalar(EC::kDataError));
  set(kDateFromUnixDate, StrictScalar(EC::kDataError, false, false, false,
                                      /*inj=*/true, M::kAsc));

  // Fixed single-argument integer EXTRACT parts (null-strict, non-null on
  // non-null; year/isoyear are monotonically non-decreasing on DATE/TIMESTAMP
  // assuming 1-arg / a fixed timezone).
  for (size_t i = 1; i < t.size(); ++i) {
    const auto id = static_cast<ScalarFunctionId>(i);
    if (IsIntegerDatePart(id)) {
      const M mono =
          (id == kExtractYear || id == kExtractIsoyear) ? M::kAsc : M::kNone;
      set(id, StrictScalar(EC::kDataError, false, false, false, false, mono));
    }
  }

  // Strict fixed-width text-inspection builtins. `kTotal` holds strictly on
  // matching STRING/BYTES inputs (e.g. LENGTH(DATE) calls TryFormatDateDays).
  for (ScalarFunctionId id :
       {kLength, kCharLength, kCharacterLength, kByteLength, kOctetLength}) {
    set(id, StrictScalar(EC::kTotal));
  }
  set(kStartsWith, StrictScalar(EC::kTotal, false, /*ret_bool=*/true));
  set(kEndsWith, StrictScalar(EC::kTotal, false, /*ret_bool=*/true));
  set(kStrpos, StrictScalar(EC::kTotal));
  set(kByteStrpos, StrictScalar(EC::kTotal));
  set(kInstr, StrictScalar(EC::kDataError));
  set(kAscii, StrictScalar(EC::kDataError));
  set(kUnicode, StrictScalar(EC::kDataError));

  // Strict allocating text-producing builtins (`kTotal` holds strictly on
  // matching STRING/BYTES inputs).
  for (ScalarFunctionId id : {kLower, kUpper, kTrim, kLtrim, kRtrim}) {
    set(id, StrictScalar(EC::kTotal, /*may_alloc=*/true));
  }
  for (ScalarFunctionId id :
       {kSubstr, kSubstring, kByteSubstr, kLeft, kRight, kByteLeft, kByteRight,
        kUtf8Left, kUtf8Right, kReplace, kConcat, kChr}) {
    set(id, StrictScalar(EC::kDataError, /*may_alloc=*/true));
  }
  set(kReverse, StrictScalar(EC::kDataError, /*may_alloc=*/true));
  set(kByteReverse, StrictScalar(EC::kTotal, /*may_alloc=*/true, false, false,
                                 /*inj=*/true, M::kNone));
  for (ScalarFunctionId id : {kToHex, kToBase64, kToBase32}) {
    set(id, StrictScalar(EC::kTotal, /*may_alloc=*/true, false, false,
                         /*inj=*/true, M::kNone));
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

// O(1) constexpr trait lookup for every BinaryOperation (type-independent
// baseline; callers refine error_class with resolved operand types/collations).
[[nodiscard]] constexpr OpTraits GetBinaryOpTraits(
    BinaryOperation op) noexcept {
  using enum BinaryOperation;
  using EC = ErrorClass;
  using op_traits_detail::StrictScalar;
  switch (op) {
    case kAdd:
      // Untyped baseline: kVarChar + kVarChar concatenates (allocates and is
      // non-commutative); typed callers refine on numeric/interval operands.
      return StrictScalar(EC::kDataError, /*may_alloc=*/true, false,
                          /*comm=*/false);
    case kMultiply:
      return StrictScalar(EC::kDataError, false, false, /*comm=*/true);
    case kSubtract:
    case kDivide:
    case kModulo:
    case kShiftLeft:
    case kShiftRight:
      return StrictScalar(EC::kDataError);
    case kEquals:
    case kNotEquals:
    case kLessThan:
    case kLessThanEquals:
    case kGreaterThan:
    case kGreaterThanEquals: {
      // May fail on incompatible types / collation conflict / STRUCT arity
      // mismatch, and two non-NULL STRUCTs containing a NULL field compare to
      // NULL in TryEvaluateBinary. Typed callers refine non_null_on_non_null
      // to true on non-composite scalar types.
      OpTraits tr = StrictScalar(EC::kDataError, false, /*ret_bool=*/true,
                                 /*comm=*/(op == kEquals || op == kNotEquals));
      tr.non_null_on_non_null = false;
      return tr;
    }
    case kLike:
    case kNotLike:
      return StrictScalar(EC::kDataError, /*may_alloc=*/true,
                          /*ret_bool=*/true);
    case kIsDistinctFrom:
    case kIsNotDistinctFrom:
      return OpTraits{
          .volatility = Volatility::kImmutable,
          .error_class = EC::kDataError,
          .null_strict = false,
          .non_null_on_non_null = true,
          .commutative = true,
          .returns_bool = true,
          .may_allocate = false,
      };
    case kAnd:
    case kOr:
      return OpTraits{
          .volatility = Volatility::kImmutable,
          .error_class = EC::kDataError,
          .null_strict = false,
          .non_null_on_non_null = true,
          .commutative = false,  // Short-circuit order matters if RHS throws.
          .returns_bool = true,
          .may_allocate = false,
          .short_circuits = true,
      };
    case kXor:
      return StrictScalar(EC::kDataError, false, /*ret_bool=*/true,
                          /*comm=*/true);
  }
  return OpTraits{};
}

// O(1) constexpr trait lookup for every UnaryOperation.
[[nodiscard]] constexpr OpTraits GetUnaryOpTraits(UnaryOperation op) noexcept {
  using enum UnaryOperation;
  using EC = ErrorClass;
  using op_traits_detail::StrictScalar;
  switch (op) {
    case kIsNull:
    case kIsNotNull:
      return OpTraits{
          .volatility = Volatility::kImmutable,
          .error_class = EC::kTotal,
          .null_strict = false,
          .non_null_on_non_null = true,
          .returns_bool = true,
          .may_allocate = false,
      };
    case kIsTrue:
    case kIsNotTrue:
    case kIsFalse:
    case kIsNotFalse:
      return OpTraits{
          .volatility = Volatility::kImmutable,
          .error_class = EC::kDataError,  // Requires canonical BOOL operand.
          .null_strict = false,
          .non_null_on_non_null = true,
          .returns_bool = true,
          .may_allocate = false,
      };
    case kNot:
      return StrictScalar(EC::kDataError, false, /*ret_bool=*/true, false,
                          /*inj=*/true, Monotonicity::kDesc);
    case kMinus:
      return StrictScalar(EC::kDataError, false, false, false, /*inj=*/true,
                          Monotonicity::kDesc);
    case kBitwiseNot:
      return StrictScalar(EC::kTotal, false, false, false, /*inj=*/true,
                          Monotonicity::kDesc);
  }
  return OpTraits{};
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
