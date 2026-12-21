/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_HIGH_UTILS_HPP
#define TINYLAMB_EXECUTOR_DETAIL_HIGH_UTILS_HPP
#include <limits>
#include <optional>
#include <utility>
#include <vector>

#include "expression/column_value.hpp"
#include "expression/named_expression.hpp"
#include "type/schema.hpp"
namespace tinylamb::high_detail {
constexpr size_t kUnknownCardinalityGrantFloor = size_t{64} << 20;
constexpr size_t kMaxSizeT = std::numeric_limits<size_t>::max();
inline size_t SaturatingAdd(size_t a, size_t b) noexcept {
  return a > kMaxSizeT - b ? kMaxSizeT : a + b;
}

inline size_t SaturatingMul(size_t a, size_t b) noexcept {
  return b != 0 && a > kMaxSizeT / b ? kMaxSizeT : a * b;
}

// Set positions are ordinal. Ignore names and storage constraints, but
// preserve the entire value domain, including nested and semantic types.
inline bool SameSetDomain(const Column& src, const Column& dst) {
  return src.Type() != ValueType::kNull &&
         src.Projected({}) == dst.Projected({});
}

inline std::optional<size_t> ResolveColumnOffset(const Schema& schema,
                                                 const ColumnName& name) {
  const int off = schema.Offset(name);
  if (off < 0 || std::cmp_greater_equal(off, schema.ColumnCount())) {
    return std::nullopt;
  }
  return static_cast<size_t>(off);
}

inline std::optional<size_t> ResolveColumnExprOffset(const Schema& schema,
                                                     const Expression& expr) {
  if (!expr || expr->Type() != TypeTag::kColumnValue) {
    return std::nullopt;
  }
  return ResolveColumnOffset(schema, expr->AsColumnValue().GetColumnName());
}

inline bool ResolveKeyOffsets(const Schema& schema,
                              const std::vector<ColumnName>& cols,
                              std::vector<slot_t>* out) {
  out->clear();
  out->reserve(cols.size());
  for (const ColumnName& col : cols) {
    const auto off = ResolveColumnOffset(schema, col);
    if (!off.has_value()) {
      return false;
    }
    out->push_back(static_cast<slot_t>(*off));
  }
  return true;
}

inline size_t EstimateRowSetMemoryBytes(size_t rows, size_t cols,
                                        size_t extra_per_row = 0) noexcept {
  if (rows == 0) {
    return 0;
  }
  constexpr size_t kEstCellBytes = 48;
  constexpr size_t kEstRowOverhead = 64;
  const size_t per_row = SaturatingAdd(
      SaturatingAdd(SaturatingMul(std::max<size_t>(1, cols), kEstCellBytes),
                    kEstRowOverhead),
      extra_per_row);
  return SaturatingMul(rows, per_row);
}

inline std::vector<Expression> ExtractGroupKeyExprs(
    const std::vector<NamedExpression>& group_keys) {
  std::vector<Expression> exprs;
  exprs.reserve(group_keys.size());
  for (const NamedExpression& gk : group_keys) {
    exprs.push_back(gk.expression);
  }
  return exprs;
}

}  // namespace tinylamb::high_detail
#endif
