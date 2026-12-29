/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_SARG_SET_HPP
#define TINYLAMB_EXPRESSION_SARG_SET_HPP

#include <cstddef>
#include <functional>
#include <optional>
#include <span>
#include <vector>

#include "common/value_type.hpp"
#include "expression/binary_expression.hpp"
#include "expression/expression.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/value.hpp"

namespace tinylamb {

// Exact, non-coercing scalar domain over which SargSet performs interval
// algebra. Excludes DOUBLE (NaN, -0.0, 2^53 rounding), JSON, VECTOR, NULL,
// ARRAY, STRUCT, and VARCHAR while compliance ENUM ranks are enabled. INTERVAL
// is a dense (non-discrete) domain ordered by the same exact field-wise
// (months, days, nanos) total order `IntervalValue::operator<=>` that
// INTERVAL = / < comparisons evaluate with (no 30-day-month justification).
struct SargDomain {
  ValueType type{ValueType::kNull};
  bool is_unsigned{false};
  Collation collation{Collation::kNone};

  [[nodiscard]] bool operator==(const SargDomain& o) const noexcept = default;
  [[nodiscard]] bool IsSupported() const noexcept;
  [[nodiscard]] bool IsDiscrete() const noexcept;
  [[nodiscard]] bool IsValidValue(const Value& v) const noexcept;
  [[nodiscard]] int Compare(const Value& a, const Value& b) const noexcept;
};

struct SargBound {
  Value value;
  bool inclusive{true};
};

// Non-empty normalized interval in a SargDomain. nullopt endpoints represent
// -infinity (lo) or +infinity (hi) over non-NULL domain values.
struct SargInterval {
  std::optional<SargBound> lo;
  std::optional<SargBound> hi;

  [[nodiscard]] bool IsSingleton(const SargDomain& dom) const noexcept;
  [[nodiscard]] bool IsUnbounded() const noexcept { return !lo && !hi; }
};

// Sorted, disjoint, coalesced union of non-empty scalar intervals (search
// arguments / SARG). Represents a subset of non-NULL values in `domain_`;
// original inclusivity flags are preserved unless a discrete interval collapses
// to a singleton (e.g. `x > 4 AND x < 6` -> `[5, 5]`), empty, or merges across
// adjacent integers/dates/times.
class SargSet {
 public:
  [[nodiscard]] static SargSet Empty(SargDomain domain);
  [[nodiscard]] static SargSet All(SargDomain domain);
  [[nodiscard]] static std::optional<SargSet> FromComparison(
      SargDomain domain, BinaryOperation op, const Value& value);
  [[nodiscard]] static std::optional<SargSet> FromPoints(
      SargDomain domain, std::span<const Value> values);

  [[nodiscard]] static SargSet Intersect(const SargSet& a, const SargSet& b);
  [[nodiscard]] static SargSet Union(const SargSet& a, const SargSet& b);

  [[nodiscard]] SargSet Complement() const;
  [[nodiscard]] bool Contains(const Value& value) const noexcept;
  [[nodiscard]] bool IsEmpty() const noexcept { return intervals_.empty(); }
  [[nodiscard]] bool IsAll() const noexcept;
  [[nodiscard]] const std::vector<SargInterval>& Intervals() const noexcept {
    return intervals_;
  }

  // Returns all distinct values if the set is finite with <= max_points
  // elements (for discrete domains, enumerates contiguous spans up to the cap;
  // for non-discrete domains, requires every interval to be a singleton).
  [[nodiscard]] std::optional<std::vector<Value>> TryExtractPoints(
      size_t max_points) const;
  [[nodiscard]] std::optional<std::vector<Value>> TryExtractExcludedPoints(
      size_t max_points) const;

 private:
  SargSet(SargDomain domain, std::vector<SargInterval> intervals)
      : domain_(domain), intervals_(std::move(intervals)) {}

  SargDomain domain_;
  std::vector<SargInterval> intervals_;
};

// The exact SargDomain a column's declared metadata compares in, or nullopt
// when interval algebra over it would not match SQL comparison semantics:
// DOUBLE (NaN / -0.0), BOOL, VECTOR, ARRAY / STRUCT, Collation::kBinary (or
// unknown collation tags), and every domain SargDomain::IsSupported() refuses.
// Native INTERVAL and VARCHAR with Collation::kCaseInsensitive (`und:ci`, when
// compliance ENUM ranks are disabled) are admitted as dense domains.
[[nodiscard]] std::optional<SargDomain> SargDomainOfColumn(const Column* meta);

// True when the non-NULL constant `v` belongs to `dom` without any implicit
// coercion: same physical type and signedness, no JSON / VECTOR / BOOL tag,
// and matching collation tag (for `und:ci` VARCHAR, accepts untagged literals
// and `und:ci`-tagged literals while rejecting `binary`).
[[nodiscard]] bool SargLiteralInDomain(const Value& v, const SargDomain& dom);

// One single-column search-argument conjunct as a SargSet over the column's
// exact domain.
struct ColumnSargAtom {
  ColumnName column;
  SargDomain domain;
  SargSet set;
};

using SargColumnMetaFn = std::function<const Column*(const ColumnName&)>;

// Parses `col op lit`, `lit op col` (op one of = <> < <= > >=) or
// `col IN (lit, ...)` with parameter-free, non-NULL literals admitted by
// SargLiteralInDomain into the column's SargSet; `meta_of` resolves the
// column's declared metadata (nullptr fails closed). The atom is TRUE on a
// row exactly when the column value is non-NULL and inside `set`.
[[nodiscard]] std::optional<ColumnSargAtom> ParseColumnSargAtom(
    const Expression& expr, const SargColumnMetaFn& meta_of);

// Like ParseColumnSargAtom, but also accepts AND / OR trees (at most 32
// atoms) whose atoms all constrain the same column in the same domain: AND
// intersects and OR unites the atom sets, which keeps "TRUE exactly when the
// column is non-NULL and inside `set`" under SQL three-valued logic.
[[nodiscard]] std::optional<ColumnSargAtom> ParseColumnSargPredicate(
    const Expression& expr, const SargColumnMetaFn& meta_of);

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_SARG_SET_HPP
