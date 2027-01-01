/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_NORMALIZE_SNAPSHOT_BOUNDS_HPP
#define TINYLAMB_PLAN_NORMALIZE_SNAPSHOT_BOUNDS_HPP

// Interval arithmetic behind the Stage 1b snapshot overflow proof: given
// snapshot-exact [min, max] bounds of base-table INT64/DOUBLE columns and an
// exact upper bound on the rows a subtree can produce, prove that INT64/DOUBLE
// `+ - * /c`, unary `-` and SUM cannot raise an overflow error on the current
// MVCC snapshot (see CteExprHasHardThrow in rbo_passes.cpp).

#include <cstdint>
#include <functional>
#include <optional>
#include <string>

#include "common/platform/int128_conversion.hpp"
#include "common/value_type.hpp"

namespace tinylamb::normalize {

// Snapshot-exact facts about one base-table column on the transaction's MVCC
// snapshot. `rows` is the exact number of rows the relation holds; `type` is
// kInt64 (signed, non-BOOL) or kDouble with every non-NULL value inside
// [lo, hi] (DOUBLE bounds finite and no NaN), or kNull when every value is
// NULL or only `rows` was asked for (empty column name).
struct SnapshotColumnBounds {
  uint64_t rows{0};
  ValueType type{ValueType::kNull};
  int64_t int_lo{0};
  int64_t int_hi{0};
  double dbl_lo{0.0};
  double dbl_hi{0.0};
};

// (relation alias, column name or "" for the row count only) -> bounds, or
// std::nullopt when the snapshot cannot certify them.
using SnapshotBoundsFn = std::function<std::optional<SnapshotColumnBounds>(
    const std::string& rel, const std::string& column)>;

// Closed interval covering every non-NULL value of an INT64 or DOUBLE
// expression. `type == kNull` means the expression is always NULL.
struct ValueInterval {
  ValueType type{ValueType::kNull};
  platform::Int128 int_lo{0};
  platform::Int128 int_hi{0};
  double dbl_lo{0.0};
  double dbl_hi{0.0};

  [[nodiscard]] static ValueInterval Null() { return {}; }
  [[nodiscard]] static ValueInterval Int(int64_t lo, int64_t hi);
  [[nodiscard]] static std::optional<ValueInterval> Double(double lo,
                                                           double hi);
};

// Largest row bound the proof accepts (2^62): keeps aggregate counts far from
// INT64_MAX and bounds rounding growth of any DOUBLE summation order.
inline constexpr uint64_t kMaxProofRowBound = uint64_t{1} << 62U;

// Overflow-checked row-bound arithmetic; nullopt above kMaxProofRowBound.
[[nodiscard]] std::optional<uint64_t> RowBoundAdd(uint64_t a, uint64_t b);
[[nodiscard]] std::optional<uint64_t> RowBoundMul(uint64_t a, uint64_t b);

// `a op b` exactly as the runtime evaluates it (INT64 op INT64 stays INT64 and
// raises outside [INT64_MIN, INT64_MAX]; any DOUBLE operand converts both to
// DOUBLE). nullopt when some operand value could make the operation raise.
[[nodiscard]] std::optional<ValueInterval> IntervalAdd(const ValueInterval& a,
                                                       const ValueInterval& b);
[[nodiscard]] std::optional<ValueInterval> IntervalSub(const ValueInterval& a,
                                                       const ValueInterval& b);
[[nodiscard]] std::optional<ValueInterval> IntervalMul(const ValueInterval& a,
                                                       const ValueInterval& b);
// `a / c` for a finite non-zero constant divisor (always DOUBLE division).
[[nodiscard]] std::optional<ValueInterval> IntervalDivConst(
    const ValueInterval& a, double c);
// Unary minus (INT64_MIN has no INT64 negation).
[[nodiscard]] std::optional<ValueInterval> IntervalNeg(const ValueInterval& a);
// Union of two branch results (CASE / COALESCE); nullopt on mixed types.
[[nodiscard]] std::optional<ValueInterval> IntervalHull(const ValueInterval& a,
                                                        const ValueInterval& b);

// True when SUM over at most `max_rows` values inside `arg` can never raise:
// INT64 partial and final totals stay inside INT64 for any subset and order,
// and a DOUBLE total (exact or naively rounded in any order) stays finite.
[[nodiscard]] bool SumCannotOverflow(const ValueInterval& arg,
                                     uint64_t max_rows);

}  // namespace tinylamb::normalize

#endif  // TINYLAMB_PLAN_NORMALIZE_SNAPSHOT_BOUNDS_HPP
