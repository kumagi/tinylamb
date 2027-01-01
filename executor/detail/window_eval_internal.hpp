/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "common/hash.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/status_or.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/window_eval.hpp"
#include "expression/phys_type.hpp"
#include "expression/window_function_expression.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/numeric.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb::relational_detail {

// Half-open frame pieces for commutative aggregates. For CURRENT ROW
// [first, after) is the singleton row, otherwise it is the peer group.
// The peer interval may extend past either end of the requested frame.
template <class Index>
std::array<std::pair<Index, Index>, 3> WindowFramePieces(
    Index lo, Index stop, Index first, Index after, Index row,
    WindowFrameExclusion exclusion) {
  using enum WindowFrameExclusion;
  std::array<std::pair<Index, Index>, 3> pieces{};
  if (exclusion == kNone) {
    pieces[0] = {lo, stop};
  } else {
    if (lo < first) pieces[0] = {lo, std::min(first, stop)};
    if (after < stop) pieces[1] = {std::max(lo, after), stop};
    if (exclusion == kTies && lo <= row && row < stop)
      pieces[2] = {row, row + 1};
  }
  return pieces;
}

struct alignas(64) PaddedAtomicBool {
  std::atomic<bool> value{false};
};

[[nodiscard]] inline StatusOr<Numeric128> WindowInt128ToNumeric(
    platform::Int128 total) {
  if (total >= std::numeric_limits<int64_t>::min() &&
      total <= std::numeric_limits<int64_t>::max()) {
    return Numeric128::FromInt64(static_cast<int64_t>(total), 0);
  }
  return Numeric128::FromRaw(static_cast<int64_t>(total >> 64),
                             static_cast<uint64_t>(total), 0)
      .Rescale(Numeric128::kMaxPrecision, 0);
}

inline constexpr platform::UInt128 kWindowNumericMaxBound = []() constexpr {
  platform::UInt128 v = 1;
  for (uint8_t i = 0; i < Numeric128::kMaxPrecision; ++i) {
    v *= 10;
  }
  return v;
}();

[[nodiscard]] constexpr platform::UInt128 NumericRawBits(int64_t hi,
                                                         uint64_t lo) noexcept {
  return (static_cast<platform::UInt128>(static_cast<uint64_t>(hi)) << 64U) |
         static_cast<platform::UInt128>(lo);
}

static_assert(kWindowNumericMaxBound ==
              NumericRawBits(0x4b3b4ca85a86c47aLL, 0x098a224000000000ULL));

[[nodiscard]] constexpr platform::Int128 NumericToInt128(
    const Numeric128& v) noexcept {
  return static_cast<platform::Int128>(NumericRawBits(v.RawHi(), v.RawLo()));
}

[[nodiscard]] constexpr platform::UInt128 NumericAbsUInt128(
    int64_t hi, uint64_t lo) noexcept {
  const platform::UInt128 bits = NumericRawBits(hi, lo);
  return hi < 0 ? (platform::UInt128{0} - bits) : bits;
}

[[nodiscard]] constexpr Numeric128 NumericFromInt128(platform::Int128 v,
                                                     uint8_t scale) noexcept {
  const auto bits = static_cast<platform::UInt128>(v);
  return Numeric128::FromRaw(static_cast<int64_t>(bits >> 64U),
                             static_cast<uint64_t>(bits), scale);
}

[[nodiscard]] constexpr Decimal128Bits Decimal128BitsFromInt128(
    platform::Int128 v) noexcept {
  const auto bits = static_cast<platform::UInt128>(v);
  return {static_cast<uint64_t>(bits), static_cast<int64_t>(bits >> 64U)};
}

[[nodiscard]] constexpr Numeric128 NumericFromNonNegUInt128(
    platform::UInt128 mag, uint8_t scale) noexcept {
  return Numeric128::FromRaw(static_cast<int64_t>(mag >> 64U),
                             static_cast<uint64_t>(mag), scale);
}

[[nodiscard]] inline int CompareNumericFast(const Numeric128& lhs,
                                            const Numeric128& rhs) noexcept {
  if (lhs.Scale() == rhs.Scale()) {
    const platform::Int128 lv = NumericToInt128(lhs);
    const platform::Int128 rv = NumericToInt128(rhs);
    return lv < rv ? -1 : (lv > rv ? 1 : 0);
  }
  return Numeric128::Compare(lhs, rhs);
}

[[nodiscard]] inline StatusOr<Numeric128> AddNumericFast(
    const Numeric128& lhs, const Numeric128& rhs) {
  if (lhs.Scale() == rhs.Scale()) {
    const platform::Int128 a = NumericToInt128(lhs);
    const platform::Int128 b = NumericToInt128(rhs);
    const auto sum_bits =
        static_cast<platform::UInt128>(a) + static_cast<platform::UInt128>(b);
    const auto sum = static_cast<platform::Int128>(sum_bits);
    const bool signed_overflow = ((a ^ sum) & (b ^ sum)) < 0;
    const auto hi = static_cast<int64_t>(sum_bits >> 64U);
    const auto lo = static_cast<uint64_t>(sum_bits);
    if (!signed_overflow &&
        NumericAbsUInt128(hi, lo) < kWindowNumericMaxBound) {
      return Numeric128::FromRaw(hi, lo, lhs.Scale());
    }
  }
  return Numeric128::Add(lhs, rhs);
}

[[nodiscard]] inline uint64_t HashWindowValue(  // NOLINT(misc-no-recursion)
    const Value& value, size_t depth = 0) {
  if (depth < 64 && !value.IsNull()) {
    if (value.type == ValueType::kVarChar && !value.IsJson()) {
      return HashFoldedForCollation(value.value.varchar_value);
    }
    if (value.type == ValueType::kStruct) {
      uint64_t h = 0x517cc1b727220a95ULL ^ value.StructFields().size();
      for (const auto& [name, field] : value.StructFields()) {
        (void)name;
        h = HashCombine64(h, HashWindowValue(field, depth + 1));
      }
      return h;
    }
    if (value.type == ValueType::kArray) {
      uint64_t h = value.ArrayElements().size();
      for (const Value& elem : value.ArrayElements()) {
        h = HashCombine64(h, HashWindowValue(elem, depth + 1));
      }
      return h;
    }
  }
  return static_cast<uint64_t>(std::hash<Value>()(value));
}

struct PhaseTimer {
  double* slot{nullptr};
  std::chrono::steady_clock::time_point begin{std::chrono::steady_clock::now()};
  explicit PhaseTimer(double* slot_in) : slot(slot_in) {}
  ~PhaseTimer() {
    if (slot != nullptr) {
      *slot += std::chrono::duration<double, std::milli>(
                   std::chrono::steady_clock::now() - begin)
                   .count();
    }
  }
  PhaseTimer(const PhaseTimer&) = delete;
  PhaseTimer& operator=(const PhaseTimer&) = delete;
  PhaseTimer(PhaseTimer&&) = delete;
  PhaseTimer& operator=(PhaseTimer&&) = delete;
};

struct WindowOrderValues {
  WindowOrderValues() = default;
  WindowOrderValues(size_t rows, size_t columns)
      : row_count(rows), width(columns), values(rows * columns) {}
  WindowOrderValues(std::vector<Row>& rows, std::span<const size_t> perm,
                    size_t col)
      : row_count(perm.size()),
        width(1),
        source(&rows),
        ordered(perm),
        source_column(col) {}

  [[nodiscard]] bool empty() const { return row_count == 0; }
  std::span<Value> operator[](size_t row) {
    if (source != nullptr) {
      return {&(*source)[ordered[row]].values_[source_column], 1};
    }
    return width == 0 ? std::span<Value>{}
                      : std::span<Value>(values.data() + (row * width), width);
  }
  std::span<const Value> operator[](size_t row) const {
    if (source != nullptr) {
      return {&(*source)[ordered[row]].values_[source_column], 1};
    }
    return width == 0
               ? std::span<const Value>{}
               : std::span<const Value>(values.data() + (row * width), width);
  }
  size_t row_count{0}, width{0};
  std::vector<Value> values;
  std::vector<Row>* source{nullptr};
  std::span<const size_t> ordered;
  size_t source_column{0};
};

struct WindowPartitionLayout {
  std::vector<size_t> ordered, peer_end;
  size_t flat_begin{0}, flat_end{0}, first_row{0};
  WindowOrderValues order_values;
};

struct WindowOrderLayout {
  std::vector<size_t> flat_ordered;
  std::vector<WindowPartitionLayout> partitions;

  [[nodiscard]] std::span<const size_t> Ordered(
      const WindowPartitionLayout& p) const {
    return flat_ordered.empty()
               ? std::span<const size_t>(p.ordered)
               : std::span<const size_t>(flat_ordered.data() + p.flat_begin,
                                         p.flat_end - p.flat_begin);
  }
  [[nodiscard]] std::span<size_t> MutableOrdered(WindowPartitionLayout& p) {
    return flat_ordered.empty()
               ? std::span<size_t>(p.ordered)
               : std::span<size_t>(flat_ordered.data() + p.flat_begin,
                                   p.flat_end - p.flat_begin);
  }
};

struct WindowRuntime {
  TransactionContext& context;
  const Scope* outer{nullptr};
  const CteMap* ctes{nullptr};
  const Schema* schema{nullptr};
  bool uniform_cell_types{false};

  [[nodiscard]] StatusOr<Value> EvalAt(const Expression& expression,
                                       const std::vector<Row>& rows,
                                       size_t position) const {
    Scope scope{.row = &rows[position], .schema = schema, .outer = outer};
    return TryEvaluate(expression, scope, nullptr, context, *ctes);
  }

  [[nodiscard]] static StatusOr<std::pair<size_t, size_t>> ResolveFrame(
      const WindowFunctionCallExpression& window, const std::vector<Row>& rows,
      std::span<const size_t> ordered, const WindowOrderValues& order_values,
      size_t position, const std::vector<size_t>& peer_end,
      const std::vector<size_t>& group_ends, bool range_monotone = false);

  [[nodiscard]] StatusOr<std::vector<size_t>> FrameSurvivors(
      const WindowFunctionCallExpression& window, const std::vector<Row>& rows,
      std::span<const size_t> ordered, const WindowOrderValues& order_values,
      size_t current, size_t lo, size_t hi) const;

  [[nodiscard]] StatusOr<Value> AggregateOverFrame(
      const WindowFunctionCallExpression& window, const std::vector<Row>& rows,
      std::span<const size_t> ordered, const WindowOrderValues& order_values,
      size_t current, size_t lo, size_t hi) const;
};

struct WindowColTypeSummary {
  bool seen_non_null{false}, mixed{false}, saw_unsafe{false},
      is_unsigned{false};
  ValueType first_type{ValueType::kNull}, type{ValueType::kNull};

  static bool IsComplexType(ValueType vt) {
    return vt == ValueType::kArray || vt == ValueType::kStruct ||
           vt == ValueType::kNumeric || vt == ValueType::kBytes ||
           vt == ValueType::kInterval;
  }

  void Observe(const Value& v) {
    if (IsComplexType(v.type) || v.IsCaseInsensitive()) {
      saw_unsafe = true;
    }
    const ValueType vt = v.IsNull() ? ValueType::kNull : ValueTypeOf(v);
    if (vt == ValueType::kNull) {
      return;
    }
    const bool u = v.IsUnsigned();
    if (!seen_non_null) {
      seen_non_null = true;
      first_type = type = vt;
      is_unsigned = u;
    } else if (type != vt || is_unsigned != u) {
      mixed = true;
    }
  }

  void MergeFrom(const WindowColTypeSummary& o) {
    const bool unsafe = saw_unsafe || o.saw_unsafe;
    if (!o.seen_non_null) {
      saw_unsafe = unsafe;
      return;
    }
    if (!seen_non_null) {
      *this = o;
      saw_unsafe = unsafe;
      return;
    }
    saw_unsafe = unsafe;
    if (o.mixed || type != o.type || is_unsigned != o.is_unsigned) {
      mixed = true;
    }
  }

  void ApplyToColumn(Column* col, bool* all_uniform) const {
    if (mixed) {
      *col = Column(col->Name(), first_type);
      *all_uniform = false;
    } else if (seen_non_null) {
      *col = Column(col->Name(), type);
      col->SetUnsigned(is_unsigned);
      if (saw_unsafe || IsComplexType(type)) {
        *all_uniform = false;
      }
    } else if (saw_unsafe || col->Type() == ValueType::kNull ||
               IsComplexType(col->Type())) {
      *all_uniform = false;
    }
  }
};

}  // namespace tinylamb::relational_detail
