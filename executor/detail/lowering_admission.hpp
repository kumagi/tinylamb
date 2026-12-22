/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_LOWERING_ADMISSION_HPP
#define TINYLAMB_EXECUTOR_DETAIL_LOWERING_ADMISSION_HPP

#include <cstddef>
#include <span>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/value_type.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/high_utils.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/collation.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/schema.hpp"

namespace tinylamb::lowering_admission {

// Maximum number of leading order keys probed by ImportHigh::ImportOrder on
// opaque physical producers (scans / index scans).
inline constexpr size_t kMaxImportedOrderKeys = 16;

// True when a single aggregate expression can be executed by
// OocStreamGroupAggSource without downgrading to OocGroupAggSink + sort.
[[nodiscard]] inline bool CanLowerStreamAggExpr(const Expression& expr,
                                                const Schema& input_schema) {
  if (!expr || expr->Type() != TypeTag::kAggregateExp) {
    return false;
  }
  const AggregateExpression& ae = expr->AsAggregateExpression();
  if (ae.Distinct() || ae.NeedsGroupContext() || ae.HasInnerGroupBy() ||
      !ae.InnerOrderBy().empty()) {
    return false;
  }
  const auto shape =
      relational_detail::AggregateAccumulator::AnalyzeShape(&ae, &input_schema);
  return relational_detail::AggregateAccumulator(&ae, shape)
      .CanSerializePartial();
}

[[nodiscard]] inline bool CanLowerStreamAgg(
    std::span<const Expression> agg_exprs, const Schema& input_schema) {
  for (const Expression& expr : agg_exprs) {
    if (!CanLowerStreamAggExpr(expr, input_schema)) {
      return false;
    }
  }
  return true;
}

// Target-list variant for plan/ implementation rules: permits direct group-key
// passthroughs and rejects compound non-group-key expressions that would lower
// through post-aggregate finalizers (downgrade=StreamAgg:has_finalizers).
[[nodiscard]] inline bool CanLowerStreamAggTargets(
    std::span<const NamedExpression> targets,
    std::span<const Expression> group_keys, const Schema& input_schema) {
  if (group_keys.empty()) {
    return false;
  }
  std::unordered_set<std::string> key_texts;
  key_texts.reserve(group_keys.size());
  for (const Expression& gk : group_keys) {
    if (gk) key_texts.insert(gk->ToString());
  }
  for (const NamedExpression& target : targets) {
    const Expression& expr = target.expression;
    if (!expr) {
      return false;
    }
    if (expr->Type() != TypeTag::kAggregateExp) {
      if (key_texts.contains(expr->ToString())) {
        continue;
      }
      return false;
    }
    if (!CanLowerStreamAggExpr(expr, input_schema)) {
      return false;
    }
  }
  return true;
}

// True when a single column/order-key pair is accepted by AdjacentDistinctOp
// (HighOp::kUniqueAdjacent) without downgrading SortDistinct to OocDistinct.
[[nodiscard]] inline bool CanLowerSortDistinctColumn(
    const Column& col, Collation key_collation) noexcept {
  return key_collation != Collation::kCaseInsensitive &&
         static_cast<Collation>(col.GetCollation()) !=
             Collation::kCaseInsensitive &&
         col.Type() != ValueType::kArray && col.Type() != ValueType::kStruct;
}

// Shared admission check for SortDistinct -> HighOp::kUniqueAdjacent.
// Pass `require_importable_width = false` when the caller inserts an explicit
// SortPlan (HighOp::kOrder does not apply the 16-key ImportOrder cap), and
// `true` when relying on an opaque child's provided order.
[[nodiscard]] inline bool CanLowerSortDistinct(
    const Schema& input_schema,
    std::span<const Expression> distinct_on_keys = {},
    bool require_importable_width = true) {
  const size_t ncols = input_schema.ColumnCount();
  if (ncols == 0) {
    return false;
  }
  if (distinct_on_keys.empty()) {
    if (require_importable_width && ncols > kMaxImportedOrderKeys) {
      return false;
    }
    for (size_t i = 0; i < ncols; ++i) {
      const Column& col = input_schema.GetColumn(i);
      if (input_schema.Offset(col.Name()) != static_cast<int>(i)) {
        return false;
      }
      if (!CanLowerSortDistinctColumn(
              col, static_cast<Collation>(col.GetCollation()))) {
        return false;
      }
    }
    return true;
  }
  if (require_importable_width &&
      distinct_on_keys.size() > kMaxImportedOrderKeys) {
    return false;
  }
  std::vector<bool> seen(ncols, false);
  for (const Expression& expr : distinct_on_keys) {
    const auto slot = high_detail::ResolveColumnExprOffset(input_schema, expr);
    if (!slot || !std::in_range<slot_t>(*slot) || seen[*slot]) {
      return false;
    }
    const Collation ec = CollationOfExpression(expr, input_schema);
    if (!CanLowerSortDistinctColumn(input_schema.GetColumn(*slot), ec)) {
      return false;
    }
    seen[*slot] = true;
  }
  return true;
}

// Shared admission check for IncrementalSort prefix keys (HighProgram's
// ProvidesPrefix requires each prefix term to resolve to a direct column slot;
// direction, nulls_first, and per-key collation are verified against the
// child's provided order by the caller).
[[nodiscard]] inline bool CanLowerIncrementalSortPrefix(
    const Schema& input_schema, std::span<const Expression> prefix_exprs,
    bool has_suffix = true, bool require_importable_width = true) {
  if (prefix_exprs.empty() || !has_suffix) {
    return false;
  }
  if (require_importable_width && prefix_exprs.size() > kMaxImportedOrderKeys) {
    return false;
  }
  for (const Expression& expr : prefix_exprs) {
    if (!high_detail::ResolveColumnExprOffset(input_schema, expr).has_value()) {
      return false;
    }
  }
  return true;
}

// Shared admission check for BitmapScan -> OocBitmapScanSource.
// Rejects empty range lists and predicates carrying ParameterSlot (which
// otherwise downgrade to FullScan + FilterOp in pipeline_lowering.cpp).
[[nodiscard]] inline bool CanLowerBitmapScan(
    size_t range_count, const Expression& where_predicate) {
  return range_count > 0 &&
         (!where_predicate || !ContainsParameterSlot(where_predicate));
}

}  // namespace tinylamb::lowering_admission

#endif  // TINYLAMB_EXECUTOR_DETAIL_LOWERING_ADMISSION_HPP
