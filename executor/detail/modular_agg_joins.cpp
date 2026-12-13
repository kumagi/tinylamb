/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/modular_agg_joins.hpp"

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/decision_trace.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/platform/process.hpp"
#include "common/string_util.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "table/iterator.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb::relational_detail {

static_assert(sizeof(ModularAggJoinCostParams) ==
                  ModularAggJoinCostParams::kParameterCount * sizeof(double),
              "ModularAggJoinCostParams degree-of-freedom ratchet violated");

const ModularAggJoinCostParams& DefaultModularAggJoinCostParams() noexcept {
  static constexpr ModularAggJoinCostParams kDefault{};
  return kDefault;
}

namespace {

struct ResolvedCol {
  size_t source_idx{0};
  slot_t slot{0};
  Column column;
};

struct LeftArmPlan {
  size_t source_idx{0};
  std::vector<slot_t> fact_key_slots;
  std::vector<slot_t> right_key_slots;
  std::vector<Expression> local_filters;
  std::vector<slot_t> counted_non_null_cols;
};

struct ThresholdArmPlan {
  size_t source_idx{0};
  std::vector<slot_t> fact_key_slots;
  std::vector<slot_t> inner_key_slots;
  slot_t inner_val_slot{0};
  slot_t fact_thresh_slot{0};
  int64_t fact_scale{1};
  int64_t fact_delta{0};
  BinaryOperation op{
      BinaryOperation::kLessThan};  // inner_val <op> threshold(F)
  std::vector<Expression> local_filters;
  bool needs_sum_inner_val{false};
};

enum class OutputItemKind : uint8_t {
  kGroupKey,
  kCountStar,
  kCountFactCol,
  kCountLeftCol,
  kCountThresholdCol,
  kSumFactIntCol,
  kSumThresholdCol,
};

struct OutputItemPlan {
  OutputItemKind kind{OutputItemKind::kCountStar};
  std::string name;
  ValueType out_type{ValueType::kInt64};
  size_t group_pos{0};
  slot_t col_slot{0};
  size_t left_arm_pos{0};
  size_t left_col_counter_pos{0};
};

struct CompiledModularPlan {
  bool valid{false};
  std::string reject_reason;
  std::vector<Expression> fact_local_filters;
  std::vector<LeftArmPlan> left_arms;
  std::optional<ThresholdArmPlan> threshold_arm;
  std::vector<slot_t> group_fact_slots;
  std::vector<OutputItemPlan> outputs;
};

void SplitAndConjuncts(const Expression& expr, std::vector<Expression>* out) {
  if (!expr) {
    return;
  }
  if (expr->Type() == TypeTag::kBinaryExp &&
      expr->AsBinaryExpression().Op() == BinaryOperation::kAnd) {
    SplitAndConjuncts(expr->AsBinaryExpression().Left(), out);
    SplitAndConjuncts(expr->AsBinaryExpression().Right(), out);
    return;
  }
  out->push_back(expr);
}

bool ExpressionHasSubqueryOrVolatile(const Expression& expr) {
  if (!expr) {
    return false;
  }
  if (expr->Type() == TypeTag::kQueryExp ||
      expr->Type() == TypeTag::kWindowFunctionExp ||
      ContainsParameterSlot(expr)) {
    return true;
  }
  if (expr->Type() == TypeTag::kFunctionCallExp) {
    return true;
  }
  for (const Expression& child : ExpressionChildren(expr)) {
    if (ExpressionHasSubqueryOrVolatile(child)) {
      return true;
    }
  }
  return false;
}

std::optional<ResolvedCol> ResolveColumnUnique(
    const std::vector<ModularJoinSourceDesc>& sources, const ColumnName& name) {
  if (name.name.empty() || name.name == "*") {
    return std::nullopt;
  }
  std::optional<ResolvedCol> found;
  for (size_t si = 0; si < sources.size(); ++si) {
    const ModularJoinSourceDesc& src = sources[si];
    if (!name.schema.empty() && !IdentifierEquals(name.schema, src.qualifier) &&
        !IdentifierEquals(name.schema, src.table->GetSchema().Name())) {
      continue;
    }
    const Schema& raw = src.table->GetSchema();
    for (slot_t c = 0; c < raw.ColumnCount(); ++c) {
      if (IdentifierEquals(raw.GetColumn(c).Name().name, name.name)) {
        if (found.has_value()) {
          return std::nullopt;
        }
        found = ResolvedCol{
            .source_idx = si, .slot = c, .column = raw.GetColumn(c)};
      }
    }
  }
  return found;
}

bool CompatibleEquiKeyColumns(const Column& a, const Column& b) {
  if (a.Type() != b.Type() || a.IsUnsigned() != b.IsUnsigned() ||
      a.IsInterval() != b.IsInterval() || a.IsVector() || b.IsVector()) {
    return false;
  }
  if (a.Type() == ValueType::kInt64 || a.Type() == ValueType::kDate) {
    return !a.IsUnsigned();
  }
  if (a.Type() == ValueType::kVarChar) {
    return CollationOf(a.GetCollation()) == Collation::kNone &&
           CollationOf(b.GetCollation()) == Collation::kNone;
  }
  return false;
}

bool IsOrderedInequality(BinaryOperation op) {
  return op == BinaryOperation::kLessThan ||
         op == BinaryOperation::kLessThanEquals ||
         op == BinaryOperation::kGreaterThan ||
         op == BinaryOperation::kGreaterThanEquals;
}

BinaryOperation FlipInequality(BinaryOperation op) {
  switch (op) {
    case BinaryOperation::kLessThan:
      return BinaryOperation::kGreaterThan;
    case BinaryOperation::kLessThanEquals:
      return BinaryOperation::kGreaterThanEquals;
    case BinaryOperation::kGreaterThan:
      return BinaryOperation::kLessThan;
    case BinaryOperation::kGreaterThanEquals:
      return BinaryOperation::kLessThanEquals;
    default:
      return op;
  }
}

// Matches general monotone affine integer/date threshold expressions over F:
// `F.col`, `F.col * k`, `F.col +/- d`, `(F.col * k) +/- d`, `(F.col +/- d) * k`
// for positive integer scale `k > 0`.
bool MatchMonotoneFactThreshold(  // NOLINT(misc-no-recursion)
    const std::vector<ModularJoinSourceDesc>& sources, const Expression& expr,
    ValueType expected_type, slot_t* out_slot, int64_t* out_scale,
    int64_t* out_delta) {
  if (!expr) {
    return false;
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    auto rc =
        ResolveColumnUnique(sources, expr->AsColumnValue().GetColumnName());
    if (!rc || rc->source_idx != 0 || rc->column.Type() != expected_type ||
        rc->column.IsUnsigned()) {
      return false;
    }
    *out_slot = rc->slot;
    *out_scale = 1;
    *out_delta = 0;
    return true;
  }
  if (expr->Type() != TypeTag::kBinaryExp) {
    return false;
  }
  const auto& bin = expr->AsBinaryExpression();
  const BinaryOperation op = bin.Op();
  if (op != BinaryOperation::kMultiply && op != BinaryOperation::kAdd &&
      op != BinaryOperation::kSubtract) {
    return false;
  }

  const Expression* sub_expr = nullptr;
  const Expression* const_side = nullptr;
  if (bin.Right() && bin.Right()->Type() == TypeTag::kConstantValue) {
    sub_expr = &bin.Left();
    const_side = &bin.Right();
  } else if (op != BinaryOperation::kSubtract && bin.Left() &&
             bin.Left()->Type() == TypeTag::kConstantValue) {
    sub_expr = &bin.Right();
    const_side = &bin.Left();
  } else {
    return false;
  }

  const Value cv = (*const_side)->AsConstantValue().GetValue();
  if (cv.IsNull() || cv.type != ValueType::kInt64 || cv.IsUnsigned()) {
    return false;
  }
  const int64_t k = cv.value.int_value;

  slot_t base_slot = 0;
  int64_t base_scale = 1;
  int64_t base_delta = 0;
  if (!MatchMonotoneFactThreshold(sources, *sub_expr, expected_type, &base_slot,
                                  &base_scale, &base_delta)) {
    return false;
  }

  if (op == BinaryOperation::kMultiply) {
    if (k <= 0) {
      return false;
    }
    int64_t next_scale = 0;
    int64_t next_delta = 0;
    if (__builtin_mul_overflow(base_scale, k, &next_scale) ||
        __builtin_mul_overflow(base_delta, k, &next_delta)) {
      return false;
    }
    *out_slot = base_slot;
    *out_scale = next_scale;
    *out_delta = next_delta;
    return true;
  }

  if (op == BinaryOperation::kSubtract &&
      k == std::numeric_limits<int64_t>::min()) {
    return false;
  }
  const int64_t addend = (op == BinaryOperation::kAdd) ? k : -k;
  int64_t next_delta = 0;
  if (__builtin_add_overflow(base_delta, addend, &next_delta)) {
    return false;
  }
  *out_slot = base_slot;
  *out_scale = base_scale;
  *out_delta = next_delta;
  return true;
}

CompiledModularPlan CompilePlan(const ModularAggJoinQuery& query) {
  CompiledModularPlan plan;
  if (query.sources.size() < 2 || query.select_list.empty()) {
    plan.reject_reason = "insufficient_sources";
    return plan;
  }
  for (const ModularJoinSourceDesc& s : query.sources) {
    if (!s.table) {
      plan.reject_reason = "non_base_source";
      return plan;
    }
  }
  if (query.sources[0].is_left_join ||
      query.sources[0].join_condition != nullptr) {
    plan.reject_reason = "invalid_root_source";
    return plan;
  }

  const auto touched_source_mask = [&](const Expression& expr,
                                       uint64_t* mask_out) -> bool {
    if (ExpressionHasSubqueryOrVolatile(expr)) {
      return false;
    }
    uint64_t mask = 0;
    for (const ColumnName& cn : expr->TouchedColumns()) {
      auto rc = ResolveColumnUnique(query.sources, cn);
      if (!rc || rc->source_idx >= 63) {
        return false;
      }
      mask |= (uint64_t{1} << rc->source_idx);
    }
    *mask_out = mask;
    return true;
  };

  // Classify arms 1..N-1.
  std::vector<int> source_to_left_arm(query.sources.size(), -1);
  std::optional<size_t> inner_cand_idx;
  std::vector<Expression> inner_conjuncts;

  for (size_t si = 1; si < query.sources.size(); ++si) {
    const ModularJoinSourceDesc& src = query.sources[si];
    if (src.is_left_join) {
      if (!src.join_condition) {
        plan.reject_reason = "missing_left_join_on";
        return plan;
      }
      LeftArmPlan arm;
      arm.source_idx = si;
      std::vector<Expression> on_conjuncts;
      SplitAndConjuncts(src.join_condition, &on_conjuncts);
      for (const Expression& c : on_conjuncts) {
        uint64_t mask = 0;
        if (!touched_source_mask(c, &mask)) {
          plan.reject_reason = "unresolvable_left_on";
          return plan;
        }
        const uint64_t allowed = (uint64_t{1} << 0) | (uint64_t{1} << si);
        if ((mask & ~allowed) != 0) {
          plan.reject_reason = "cross_arm_left_join_dependency";
          return plan;
        }
        if (mask == (uint64_t{1} << si)) {
          arm.local_filters.push_back(c);
          continue;
        }
        if (mask != allowed || c->Type() != TypeTag::kBinaryExp) {
          plan.reject_reason = "non_equi_left_join_on";
          return plan;
        }
        const auto& bin = c->AsBinaryExpression();
        if (bin.Op() != BinaryOperation::kEquals ||
            bin.Left()->Type() != TypeTag::kColumnValue ||
            bin.Right()->Type() != TypeTag::kColumnValue) {
          plan.reject_reason = "non_equi_left_join_on";
          return plan;
        }
        auto lrc = ResolveColumnUnique(
            query.sources, bin.Left()->AsColumnValue().GetColumnName());
        auto rrc = ResolveColumnUnique(
            query.sources, bin.Right()->AsColumnValue().GetColumnName());
        if (!lrc || !rrc) {
          plan.reject_reason = "ambiguous_left_join_key";
          return plan;
        }
        if (lrc->source_idx == si && rrc->source_idx == 0) {
          std::swap(lrc, rrc);
        }
        if (lrc->source_idx != 0 || rrc->source_idx != si ||
            !CompatibleEquiKeyColumns(lrc->column, rrc->column)) {
          plan.reject_reason = "incompatible_left_join_key_types";
          return plan;
        }
        arm.fact_key_slots.push_back(lrc->slot);
        arm.right_key_slots.push_back(rrc->slot);
      }
      if (arm.fact_key_slots.empty()) {
        plan.reject_reason = "left_join_without_equality_key";
        return plan;
      }
      source_to_left_arm[si] = static_cast<int>(plan.left_arms.size());
      plan.left_arms.push_back(std::move(arm));
    } else {
      if (inner_cand_idx.has_value()) {
        plan.reject_reason = "multiple_inner_arms";
        return plan;
      }
      inner_cand_idx = si;
      if (src.join_condition) {
        SplitAndConjuncts(src.join_condition, &inner_conjuncts);
      }
    }
  }

  if (query.where_clause) {
    SplitAndConjuncts(query.where_clause, &inner_conjuncts);
  }

  ThresholdArmPlan thresh;
  bool saw_inequality = false;
  if (inner_cand_idx.has_value()) {
    thresh.source_idx = *inner_cand_idx;
  }

  for (const Expression& c : inner_conjuncts) {
    uint64_t mask = 0;
    if (!touched_source_mask(c, &mask)) {
      plan.reject_reason = "unsupported_where_predicate";
      return plan;
    }
    if (mask == 0 || mask == (uint64_t{1} << 0)) {
      plan.fact_local_filters.push_back(c);
      continue;
    }
    if (inner_cand_idx.has_value() &&
        mask == (uint64_t{1} << *inner_cand_idx)) {
      thresh.local_filters.push_back(c);
      continue;
    }
    if (!inner_cand_idx.has_value() ||
        mask != ((uint64_t{1} << 0) | (uint64_t{1} << *inner_cand_idx))) {
      // Touches a LEFT JOIN arm in WHERE (post-NULL filter) or unsupported
      // span.
      plan.reject_reason = "post_join_where_touches_left_arm";
      return plan;
    }
    if (c->Type() != TypeTag::kBinaryExp) {
      plan.reject_reason = "row_pair_residual_on_threshold_arm";
      return plan;
    }
    const auto& bin = c->AsBinaryExpression();
    if (bin.Op() == BinaryOperation::kEquals &&
        bin.Left()->Type() == TypeTag::kColumnValue &&
        bin.Right()->Type() == TypeTag::kColumnValue) {
      auto lrc = ResolveColumnUnique(
          query.sources, bin.Left()->AsColumnValue().GetColumnName());
      auto rrc = ResolveColumnUnique(
          query.sources, bin.Right()->AsColumnValue().GetColumnName());
      if (!lrc || !rrc) {
        plan.reject_reason = "ambiguous_threshold_key";
        return plan;
      }
      if (lrc->source_idx == *inner_cand_idx && rrc->source_idx == 0) {
        std::swap(lrc, rrc);
      }
      if (lrc->source_idx != 0 || rrc->source_idx != *inner_cand_idx ||
          !CompatibleEquiKeyColumns(lrc->column, rrc->column)) {
        plan.reject_reason = "incompatible_threshold_partition_key";
        return plan;
      }
      thresh.fact_key_slots.push_back(lrc->slot);
      thresh.inner_key_slots.push_back(rrc->slot);
      continue;
    }
    if (IsOrderedInequality(bin.Op()) && !saw_inequality) {
      // Match `I.val <op> monotone(F)` or `monotone(F) <op> I.val`.
      bool matched = false;
      if (bin.Left()->Type() == TypeTag::kColumnValue) {
        auto irc = ResolveColumnUnique(
            query.sources, bin.Left()->AsColumnValue().GetColumnName());
        if (irc && irc->source_idx == *inner_cand_idx &&
            (irc->column.Type() == ValueType::kInt64 ||
             irc->column.Type() == ValueType::kDate) &&
            !irc->column.IsUnsigned()) {
          slot_t f_slot = 0;
          int64_t scale = 1;
          int64_t delta = 0;
          if (MatchMonotoneFactThreshold(query.sources, bin.Right(),
                                         irc->column.Type(), &f_slot, &scale,
                                         &delta)) {
            thresh.inner_val_slot = irc->slot;
            thresh.fact_thresh_slot = f_slot;
            thresh.fact_scale = scale;
            thresh.fact_delta = delta;
            thresh.op = bin.Op();
            matched = true;
          }
        }
      }
      if (!matched && bin.Right()->Type() == TypeTag::kColumnValue) {
        auto irc = ResolveColumnUnique(
            query.sources, bin.Right()->AsColumnValue().GetColumnName());
        if (irc && irc->source_idx == *inner_cand_idx &&
            (irc->column.Type() == ValueType::kInt64 ||
             irc->column.Type() == ValueType::kDate) &&
            !irc->column.IsUnsigned()) {
          slot_t f_slot = 0;
          int64_t scale = 1;
          int64_t delta = 0;
          if (MatchMonotoneFactThreshold(query.sources, bin.Left(),
                                         irc->column.Type(), &f_slot, &scale,
                                         &delta)) {
            thresh.inner_val_slot = irc->slot;
            thresh.fact_thresh_slot = f_slot;
            thresh.fact_scale = scale;
            thresh.fact_delta = delta;
            thresh.op = FlipInequality(bin.Op());
            matched = true;
          }
        }
      }
      if (matched) {
        saw_inequality = true;
        continue;
      }
    }
    plan.reject_reason = "row_pair_residual_on_threshold_arm";
    return plan;
  }

  if (inner_cand_idx.has_value()) {
    if (thresh.fact_key_slots.empty() || !saw_inequality) {
      plan.reject_reason = "inner_arm_not_partitioned_threshold";
      return plan;
    }
    plan.threshold_arm = std::move(thresh);
  }

  if (plan.left_arms.empty() && !plan.threshold_arm.has_value()) {
    plan.reject_reason = "no_modular_multiplicity_or_threshold_arm";
    return plan;
  }

  // Resolve GROUP BY columns (must belong to root fact source 0).
  for (const Expression& g : query.group_by) {
    if (!g || g->Type() != TypeTag::kColumnValue) {
      plan.reject_reason = "non_column_group_by";
      return plan;
    }
    auto rc =
        ResolveColumnUnique(query.sources, g->AsColumnValue().GetColumnName());
    if (!rc || rc->source_idx != 0 || rc->column.IsVector()) {
      plan.reject_reason = "group_by_outside_preserved_fact";
      return plan;
    }
    if (rc->column.Type() == ValueType::kVarChar &&
        CollationOf(rc->column.GetCollation()) != Collation::kNone) {
      plan.reject_reason = "collated_group_by_key";
      return plan;
    }
    plan.group_fact_slots.push_back(rc->slot);
  }

  // Resolve SELECT list items: group keys or proved multiplicity-safe
  // aggregates.
  bool saw_agg = false;
  for (size_t i = 0; i < query.select_list.size(); ++i) {
    const NamedExpression& item = query.select_list[i];
    if (!item.expression || item.star_modifiers != nullptr) {
      plan.reject_reason = "unsupported_select_item";
      return plan;
    }
    const std::string out_name =
        item.name.empty() ? ("$col" + std::to_string(i)) : item.name;
    if (item.expression->Type() == TypeTag::kColumnValue) {
      auto rc = ResolveColumnUnique(
          query.sources, item.expression->AsColumnValue().GetColumnName());
      if (!rc || rc->source_idx != 0) {
        plan.reject_reason = "ungrouped_select_column";
        return plan;
      }
      auto git = std::ranges::find(plan.group_fact_slots, rc->slot);
      if (git == plan.group_fact_slots.end()) {
        plan.reject_reason = "ungrouped_select_column";
        return plan;
      }
      plan.outputs.push_back(OutputItemPlan{
          .kind = OutputItemKind::kGroupKey,
          .name = out_name,
          .out_type = rc->column.Type(),
          .group_pos = static_cast<size_t>(
              std::distance(plan.group_fact_slots.begin(), git)),
          .col_slot = rc->slot,
      });
      continue;
    }
    if (item.expression->Type() != TypeTag::kAggregateExp) {
      plan.reject_reason = "composite_select_expression";
      return plan;
    }
    const auto& agg = item.expression->AsAggregateExpression();
    if (agg.Distinct() || agg.HasWhereFilter() || agg.NeedsGroupContext() ||
        !agg.InnerGroupBy().empty()) {
      plan.reject_reason = "unsupported_aggregate_modifier";
      return plan;
    }
    saw_agg = true;
    if (agg.GetType() == AggregationType::kCount) {
      const bool is_star =
          !agg.Child() ||
          (agg.Child()->Type() == TypeTag::kColumnValue &&
           agg.Child()->AsColumnValue().GetColumnName().name == "*");
      if (is_star) {
        plan.outputs.push_back(OutputItemPlan{
            .kind = OutputItemKind::kCountStar,
            .name = out_name,
            .out_type = ValueType::kInt64,
        });
        continue;
      }
      if (agg.Child()->Type() != TypeTag::kColumnValue) {
        plan.reject_reason = "non_column_count_arg";
        return plan;
      }
      auto rc = ResolveColumnUnique(
          query.sources, agg.Child()->AsColumnValue().GetColumnName());
      if (!rc) {
        plan.reject_reason = "unresolvable_count_arg";
        return plan;
      }
      if (rc->source_idx == 0) {
        plan.outputs.push_back(OutputItemPlan{
            .kind = OutputItemKind::kCountFactCol,
            .name = out_name,
            .out_type = ValueType::kInt64,
            .col_slot = rc->slot,
        });
        continue;
      }
      if (plan.threshold_arm.has_value() &&
          rc->source_idx == plan.threshold_arm->source_idx &&
          rc->slot == plan.threshold_arm->inner_val_slot) {
        plan.outputs.push_back(OutputItemPlan{
            .kind = OutputItemKind::kCountThresholdCol,
            .name = out_name,
            .out_type = ValueType::kInt64,
            .col_slot = rc->slot,
        });
        continue;
      }
      const int arm_idx = source_to_left_arm[rc->source_idx];
      if (arm_idx < 0) {
        plan.reject_reason = "unsupported_count_target_source";
        return plan;
      }
      LeftArmPlan& arm = plan.left_arms[static_cast<size_t>(arm_idx)];
      auto cit = std::ranges::find(arm.counted_non_null_cols, rc->slot);
      size_t counter_pos = 0;
      if (cit == arm.counted_non_null_cols.end()) {
        counter_pos = arm.counted_non_null_cols.size();
        arm.counted_non_null_cols.push_back(rc->slot);
      } else {
        counter_pos = static_cast<size_t>(
            std::distance(arm.counted_non_null_cols.begin(), cit));
      }
      plan.outputs.push_back(OutputItemPlan{
          .kind = OutputItemKind::kCountLeftCol,
          .name = out_name,
          .out_type = ValueType::kInt64,
          .col_slot = rc->slot,
          .left_arm_pos = static_cast<size_t>(arm_idx),
          .left_col_counter_pos = counter_pos,
      });
      continue;
    }
    if (agg.GetType() == AggregationType::kSum) {
      if (!agg.Child() || agg.Child()->Type() != TypeTag::kColumnValue) {
        plan.reject_reason = "non_column_sum_arg";
        return plan;
      }
      auto rc = ResolveColumnUnique(
          query.sources, agg.Child()->AsColumnValue().GetColumnName());
      // Reject floating-point SUM to preserve IEEE-754 evaluation order (§6.1).
      if (!rc || rc->column.Type() != ValueType::kInt64 ||
          rc->column.IsUnsigned()) {
        plan.reject_reason = "non_signed_int64_sum";
        return plan;
      }
      if (rc->source_idx == 0) {
        plan.outputs.push_back(OutputItemPlan{
            .kind = OutputItemKind::kSumFactIntCol,
            .name = out_name,
            .out_type = ValueType::kInt64,
            .col_slot = rc->slot,
        });
        continue;
      }
      if (plan.threshold_arm.has_value() &&
          rc->source_idx == plan.threshold_arm->source_idx &&
          rc->slot == plan.threshold_arm->inner_val_slot) {
        plan.threshold_arm->needs_sum_inner_val = true;
        plan.outputs.push_back(OutputItemPlan{
            .kind = OutputItemKind::kSumThresholdCol,
            .name = out_name,
            .out_type = ValueType::kInt64,
            .col_slot = rc->slot,
        });
        continue;
      }
      plan.reject_reason = "sum_over_unweighted_side";
      return plan;
    }
    plan.reject_reason = "unsupported_aggregate_kind";
    return plan;
  }

  if (!saw_agg && query.group_by.empty()) {
    plan.reject_reason = "not_an_aggregation_query";
    return plan;
  }

  plan.valid = true;
  return plan;
}

double EstimateSourceRows(const ModularJoinSourceDesc& src) {
  if (src.stats != nullptr && src.stats->Rows() > 0) {
    return static_cast<double>(src.stats->Rows());
  }
  return 0.0;
}

double EstimateKeyDistinct(const ModularJoinSourceDesc& src,
                           const std::vector<slot_t>& slots,
                           double fallback_rows) {
  if (src.stats == nullptr || src.stats->Rows() == 0) {
    return std::max(1.0, fallback_rows);
  }
  std::vector<size_t> cols;
  cols.reserve(slots.size());
  for (slot_t s : slots) {
    cols.push_back(static_cast<size_t>(s));
  }
  return std::clamp(src.stats->EstimateDistinctRows(cols), 1.0,
                    std::max(1.0, fallback_rows));
}

struct TupleKey {
  std::vector<Value> values;
  bool operator==(const TupleKey&) const = default;
};

struct TupleKeyHash {
  size_t operator()(const TupleKey& key) const noexcept {
    size_t h = 0x9e3779b97f4a7c15ULL;
    for (const Value& v : key.values) {
      h ^=
          std::hash<Value>{}(v) + 0x9e3779b97f4a7c15ULL + (h << 6U) + (h >> 2U);
    }
    return h;
  }
};

bool ExtractNonNullKey(const Row& row, const std::vector<slot_t>& slots,
                       TupleKey* out) {
  out->values.clear();
  out->values.reserve(slots.size());
  for (slot_t s : slots) {
    if (s >= row.values_.size() || row[s].IsNull()) {
      return false;
    }
    out->values.push_back(row[s]);
  }
  return true;
}

Status PassesFilters(const Row& row, const Schema& qualified_schema,
                     const std::vector<Expression>& filters, bool* keep) {
  *keep = true;
  for (const Expression& f : filters) {
    ASSIGN_OR_RETURN(Value, v, f->TryEvaluate(row, qualified_schema));
    if (v.IsNull() || !v.Truthy()) {
      *keep = false;
      return Status::kSuccess;
    }
  }
  return Status::kSuccess;
}

// Scoped query-pool memory reservation so modular maps obey ADR 0003/0004
// without ever calling ReserveForced.
class ScopedQueryPoolBytes {
 public:
  ScopedQueryPoolBytes() = default;
  ScopedQueryPoolBytes(const ScopedQueryPoolBytes&) = delete;
  ScopedQueryPoolBytes& operator=(const ScopedQueryPoolBytes&) = delete;
  ~ScopedQueryPoolBytes() {
    if (reserved_ > 0) {
      ProcessMemoryBudget::Global().Release(MemoryPoolKind::kQuery, reserved_);
    }
  }
  [[nodiscard]] bool TryAdd(size_t bytes) {
    if (bytes == 0) {
      return true;
    }
    if (!ProcessMemoryBudget::Global().TryReserve(MemoryPoolKind::kQuery,
                                                  bytes)) {
      return false;
    }
    reserved_ += bytes;
    return true;
  }

 private:
  size_t reserved_{0};
};

}  // namespace

ModularAggJoinEvaluation InspectModularAggJoin(
    const ModularAggJoinQuery& query, const ModularAggJoinCostParams& params) {
  ModularAggJoinEvaluation eval;
  if (platform::GetEnv("TINYLAMB_DISABLE_MODULAR_AGG_JOINS") != nullptr) {
    eval.reason = "disabled_by_env";
    return eval;
  }
  const CompiledModularPlan plan = CompilePlan(query);
  if (!plan.valid) {
    eval.reason = plan.reject_reason;
    return eval;
  }
  eval.applicable = true;
  eval.uses_left_multiplicity = !plan.left_arms.empty();
  eval.uses_threshold_probe = plan.threshold_arm.has_value();
  if (eval.uses_left_multiplicity && eval.uses_threshold_probe) {
    eval.rule_name = "modular_multiplicity_and_threshold_agg";
  } else if (eval.uses_left_multiplicity) {
    eval.rule_name = "modular_left_join_multiplicity_agg";
  } else {
    eval.rule_name = "modular_sorted_threshold_agg";
  }

  const double fact_rows = EstimateSourceRows(query.sources[0]);
  if (fact_rows <= 0.0) {
    eval.reason = "unmeasured_or_empty_statistics";
    return eval;
  }

  double spec_work = fact_rows * params.scan_row_cost;
  double gen_work = fact_rows * params.scan_row_cost;
  double expanded_rows = fact_rows;

  if (plan.threshold_arm.has_value()) {
    const ModularJoinSourceDesc& isrc =
        query.sources[plan.threshold_arm->source_idx];
    const double i_rows = EstimateSourceRows(isrc);
    if (i_rows <= 0.0) {
      eval.reason = "unmeasured_threshold_statistics";
      return eval;
    }
    const double i_ndv =
        EstimateKeyDistinct(isrc, plan.threshold_arm->inner_key_slots, i_rows);
    const double avg_bucket = std::max(1.0, i_rows / i_ndv);
    const double log_bucket = std::log2(std::max(2.0, avg_bucket));

    // Specialized: scan + partition-local sort + O(log B) binary search per F
    // row.
    spec_work += i_rows * (params.scan_row_cost + params.hash_build_row_cost +
                           (params.sort_row_log_factor * log_bucket));
    spec_work += fact_rows * (params.hash_probe_row_cost +
                              (params.binary_search_log_factor * log_bucket));

    // General: build hash bucket over I + linearly scan all B candidates per F
    // row.
    gen_work += i_rows * (params.scan_row_cost + params.hash_build_row_cost);
    gen_work += fact_rows * (params.hash_probe_row_cost + avg_bucket);
    expanded_rows *= std::max(1.0, avg_bucket * 0.5);
  }

  for (const LeftArmPlan& arm : plan.left_arms) {
    const ModularJoinSourceDesc& rsrc = query.sources[arm.source_idx];
    const double r_rows = EstimateSourceRows(rsrc);
    if (r_rows <= 0.0) {
      eval.reason = "unmeasured_left_arm_statistics";
      return eval;
    }
    const double r_ndv = EstimateKeyDistinct(rsrc, arm.right_key_slots, r_rows);
    const double fanout = std::max(1.0, r_rows / r_ndv);

    // Specialized: pre-aggregate R into r_ndv multiplicity entries, then 1
    // probe per unexpanded F row (overhead of pre-agg hash updates on R vs
    // avoided tuple expansion & downstream multi-row aggregation).
    spec_work +=
        r_rows * (params.scan_row_cost + (params.hash_build_row_cost * 1.15));
    spec_work += fact_rows * params.hash_probe_row_cost;

    // General: build hash table storing all r_rows rows + materialize expanded
    // output rows across subsequent joins and final aggregation.
    gen_work += r_rows * (params.scan_row_cost + params.hash_build_row_cost);
    gen_work += expanded_rows * (params.hash_probe_row_cost + (fanout - 1.0));
    expanded_rows *= fanout;
  }

  spec_work += fact_rows * params.agg_update_row_cost;
  gen_work += expanded_rows * params.agg_update_row_cost;

  eval.specialized_work = spec_work;
  eval.general_work = gen_work;
  eval.profitable = (spec_work + 1e-6 < gen_work);
  eval.reason =
      eval.profitable ? "lower_estimated_work" : "general_join_agg_cheaper";
  return eval;
}

StatusOr<std::optional<Relation>> EvaluateAndExecuteModularAggJoin(
    TransactionContext& context, const ModularAggJoinQuery& query,
    const ModularAggJoinCostParams& params) {
  const CompiledModularPlan plan = CompilePlan(query);
  if (!plan.valid || ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
      platform::GetEnv("TINYLAMB_DISABLE_MODULAR_AGG_JOINS") != nullptr) {
    return std::optional<Relation>{};
  }
  const ModularAggJoinEvaluation eval = InspectModularAggJoin(query, params);
  if (auto* trace = PlanDecisionTrace::Current()) {
    std::vector<std::string> rels;
    rels.reserve(query.sources.size());
    for (const ModularJoinSourceDesc& s : query.sources) {
      rels.push_back(s.qualifier);
    }
    if (PlanDecision* dec = trace->Begin(0, "modular_agg_join_choice", rels)) {
      if (eval.specialized_work > 0.0 && eval.general_work > 0.0) {
        if (trace->Admit()) {
          PlanCandidate cand;
          cand.expression = 0;
          cand.rule = eval.rule_name;
          cand.physical = eval.rule_name;
          cand.rows = EstimateSourceRows(query.sources[0]);
          cand.local_cost = eval.specialized_work;
          cand.child_cost = 0.0;
          cand.score = eval.specialized_work;
          dec->candidates.push_back(std::move(cand));
        }
        if (trace->Admit()) {
          PlanCandidate cand;
          cand.expression = 0;
          cand.rule = "relational_general_join_agg";
          cand.physical = "BuildInput+FinishQuery";
          cand.rows = EstimateSourceRows(query.sources[0]);
          cand.local_cost = eval.general_work;
          cand.child_cost = 0.0;
          cand.score = eval.general_work;
          dec->candidates.push_back(std::move(cand));
        }
        if (dec->candidates.size() == 2) {
          dec->winner = eval.profitable ? 0U : 1U;
        }
      }
    }
  }
  if (!eval.profitable) {
    return std::optional<Relation>{};
  }

  ScopedQueryPoolBytes memory_guard;
  size_t total_scanned_rows = 0;
  size_t total_values_decoded = 0;
  size_t total_join_comparisons = 0;

  // 1. Pre-aggregate each independent LEFT JOIN arm into a multiplicity map.
  struct LeftMultiplicityEntry {
    uint64_t match_count{0};
    std::vector<uint64_t> non_null_col_counts;
  };
  std::vector<std::unordered_map<TupleKey, LeftMultiplicityEntry, TupleKeyHash>>
      left_maps(plan.left_arms.size());

  TupleKey scratch_key;
  for (size_t ai = 0; ai < plan.left_arms.size(); ++ai) {
    const LeftArmPlan& arm = plan.left_arms[ai];
    const ModularJoinSourceDesc& rsrc = query.sources[arm.source_idx];
    auto& rmap = left_maps[ai];

    Iterator it = rsrc.table->BeginFullScan(context.txn_);
    for (; it.IsValid(); ++it) {
      const Row& row = *it;
      ++total_scanned_rows;
      total_values_decoded +=
          arm.right_key_slots.size() + arm.counted_non_null_cols.size();
      bool keep = true;
      RETURN_IF_FAIL(
          PassesFilters(row, rsrc.qualified_schema, arm.local_filters, &keep));
      if (!keep || !ExtractNonNullKey(row, arm.right_key_slots, &scratch_key)) {
        continue;
      }
      auto found = rmap.find(scratch_key);
      if (found == rmap.end()) {
        if (!memory_guard.TryAdd(96 + (arm.counted_non_null_cols.size() * 8))) {
          // Safely fall back to general OOC-capable path before publishing
          // rows.
          return std::optional<Relation>{};
        }
        LeftMultiplicityEntry fresh;
        fresh.non_null_col_counts.assign(arm.counted_non_null_cols.size(), 0);
        found = rmap.emplace(scratch_key, std::move(fresh)).first;
      }
      ++found->second.match_count;
      for (size_t ci = 0; ci < arm.counted_non_null_cols.size(); ++ci) {
        const slot_t cslot = arm.counted_non_null_cols[ci];
        if (cslot < row.values_.size() && !row[cslot].IsNull()) {
          ++found->second.non_null_col_counts[ci];
        }
      }
    }
    RETURN_IF_FAIL(it.GetStatus());
  }

  // 2. Build sorted partitions (+ prefix sums if needed) for threshold arm.
  struct SortedPartition {
    std::vector<int64_t> values;
    std::vector<platform::Int128> prefix_sums;
    bool prefix_sum_overflow_risk{false};
  };
  std::unordered_map<TupleKey, SortedPartition, TupleKeyHash> threshold_map;
  if (plan.threshold_arm.has_value()) {
    const ThresholdArmPlan& tarm = *plan.threshold_arm;
    const ModularJoinSourceDesc& isrc = query.sources[tarm.source_idx];

    Iterator it = isrc.table->BeginFullScan(context.txn_);
    for (; it.IsValid(); ++it) {
      const Row& row = *it;
      ++total_scanned_rows;
      total_values_decoded += tarm.inner_key_slots.size() + 1;
      bool keep = true;
      RETURN_IF_FAIL(
          PassesFilters(row, isrc.qualified_schema, tarm.local_filters, &keep));
      if (!keep || row[tarm.inner_val_slot].IsNull() ||
          !ExtractNonNullKey(row, tarm.inner_key_slots, &scratch_key)) {
        continue;
      }
      if (!memory_guard.TryAdd(sizeof(int64_t) * 3)) {
        return std::optional<Relation>{};
      }
      threshold_map[scratch_key].values.push_back(
          row[tarm.inner_val_slot].value.int_value);
    }
    RETURN_IF_FAIL(it.GetStatus());

    for (auto& [_, part] : threshold_map) {
      std::ranges::sort(part.values);
      if (tarm.needs_sum_inner_val) {
        part.prefix_sums.assign(part.values.size() + 1, 0);
        for (size_t idx = 0; idx < part.values.size(); ++idx) {
          part.prefix_sums[idx + 1] =
              part.prefix_sums[idx] +
              static_cast<platform::Int128>(part.values[idx]);
          if (part.prefix_sums[idx + 1] <
                  static_cast<platform::Int128>(
                      std::numeric_limits<int64_t>::min()) ||
              part.prefix_sums[idx + 1] >
                  static_cast<platform::Int128>(
                      std::numeric_limits<int64_t>::max())) {
            part.prefix_sum_overflow_risk = true;
          }
        }
      }
    }
  }

  // 3. Stream preserved fact source 0 once, folding multiplicities directly
  // into per-group accumulators without row expansion.
  struct GroupAcc {
    std::vector<Value> group_keys;
    std::vector<int64_t> int_totals;
    std::vector<uint8_t> has_value;
  };
  std::unordered_map<TupleKey, size_t, TupleKeyHash> group_index;
  std::vector<GroupAcc> groups;
  const bool scalar_agg = plan.group_fact_slots.empty() && !query.is_group_all;
  if (scalar_agg || query.is_group_all) {
    GroupAcc single;
    single.int_totals.assign(plan.outputs.size(), 0);
    single.has_value.assign(plan.outputs.size(), 0);
    for (size_t oi = 0; oi < plan.outputs.size(); ++oi) {
      const OutputItemKind k = plan.outputs[oi].kind;
      if (k == OutputItemKind::kCountStar ||
          k == OutputItemKind::kCountFactCol ||
          k == OutputItemKind::kCountLeftCol ||
          k == OutputItemKind::kCountThresholdCol) {
        single.has_value[oi] = 1;
      }
    }
    groups.push_back(std::move(single));
  }

  const ModularJoinSourceDesc& fsrc = query.sources[0];
  std::vector<uint64_t> arm_eff_mult(plan.left_arms.size(), 1);
  std::vector<const LeftMultiplicityEntry*> arm_entries(plan.left_arms.size(),
                                                        nullptr);

  Iterator fit = fsrc.table->BeginFullScan(context.txn_);
  for (; fit.IsValid(); ++fit) {
    const Row& row = *fit;
    ++total_scanned_rows;
    total_values_decoded += fsrc.table->GetSchema().ColumnCount();
    bool keep = true;
    RETURN_IF_FAIL(PassesFilters(row, fsrc.qualified_schema,
                                 plan.fact_local_filters, &keep));
    if (!keep) {
      continue;
    }

    uint64_t thresh_matches = 1;
    platform::Int128 thresh_val_sum = 0;
    if (plan.threshold_arm.has_value()) {
      const ThresholdArmPlan& tarm = *plan.threshold_arm;
      if (row[tarm.fact_thresh_slot].IsNull() ||
          !ExtractNonNullKey(row, tarm.fact_key_slots, &scratch_key)) {
        continue;
      }
      const auto pit = threshold_map.find(scratch_key);
      ++total_join_comparisons;
      if (pit == threshold_map.end() || pit->second.values.empty()) {
        continue;
      }
      // Compute monotone threshold in Int128 so `F.t * scale + delta` never
      // suffers signed int64 UB, matching exact integer comparison semantics.
      int64_t scaled = 0;
      int64_t bound = 0;
      if (__builtin_mul_overflow(row[tarm.fact_thresh_slot].value.int_value,
                                 tarm.fact_scale, &scaled) ||
          __builtin_add_overflow(scaled, tarm.fact_delta, &bound)) {
        return StatusError(StatusCode::kIsInfinity,
                           "integer overflow in threshold expression");
      }
      const auto& vals = pit->second.values;
      size_t lo_idx = 0;
      size_t hi_idx = vals.size();
      switch (tarm.op) {
        case BinaryOperation::kLessThan:
          hi_idx = static_cast<size_t>(
              std::lower_bound(vals.begin(), vals.end(), bound) - vals.begin());
          break;
        case BinaryOperation::kLessThanEquals:
          hi_idx = static_cast<size_t>(
              std::upper_bound(vals.begin(), vals.end(), bound) - vals.begin());
          break;
        case BinaryOperation::kGreaterThan:
          lo_idx = static_cast<size_t>(
              std::upper_bound(vals.begin(), vals.end(), bound) - vals.begin());
          break;
        case BinaryOperation::kGreaterThanEquals:
          lo_idx = static_cast<size_t>(
              std::lower_bound(vals.begin(), vals.end(), bound) - vals.begin());
          break;
        default:
          break;
      }
      const size_t bin_steps =
          vals.empty() ? 1 : static_cast<size_t>(std::bit_width(vals.size()));
      total_join_comparisons += bin_steps;
      if (hi_idx <= lo_idx) {
        continue;
      }
      thresh_matches = static_cast<uint64_t>(hi_idx - lo_idx);
      if (tarm.needs_sum_inner_val) {
        if (pit->second.prefix_sum_overflow_risk) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow in SUM");
        }
        thresh_val_sum =
            pit->second.prefix_sums[hi_idx] - pit->second.prefix_sums[lo_idx];
      }
    }

    platform::Int128 total_weight =
        static_cast<platform::Int128>(thresh_matches);
    for (size_t ai = 0; ai < plan.left_arms.size(); ++ai) {
      const LeftArmPlan& arm = plan.left_arms[ai];
      arm_entries[ai] = nullptr;
      arm_eff_mult[ai] = 1;
      if (ExtractNonNullKey(row, arm.fact_key_slots, &scratch_key)) {
        ++total_join_comparisons;
        const auto rit = left_maps[ai].find(scratch_key);
        if (rit != left_maps[ai].end() && rit->second.match_count > 0) {
          arm_entries[ai] = &rit->second;
          arm_eff_mult[ai] = rit->second.match_count;
        }
      }
      total_weight *= static_cast<platform::Int128>(arm_eff_mult[ai]);
      if (total_weight >
          static_cast<platform::Int128>(std::numeric_limits<int64_t>::max())) {
        return StatusError(StatusCode::kIsInfinity,
                           "multiplicity overflow in COUNT");
      }
    }

    size_t g_idx = 0;
    if (!scalar_agg && !query.is_group_all) {
      scratch_key.values.clear();
      scratch_key.values.reserve(plan.group_fact_slots.size());
      for (slot_t gs : plan.group_fact_slots) {
        scratch_key.values.push_back(row[gs]);
      }
      auto git = group_index.find(scratch_key);
      if (git == group_index.end()) {
        if (!memory_guard.TryAdd(128 + (plan.outputs.size() * 16))) {
          return std::optional<Relation>{};
        }
        g_idx = groups.size();
        GroupAcc fresh;
        fresh.group_keys = scratch_key.values;
        fresh.int_totals.assign(plan.outputs.size(), 0);
        fresh.has_value.assign(plan.outputs.size(), 0);
        for (size_t oi = 0; oi < plan.outputs.size(); ++oi) {
          const OutputItemKind k = plan.outputs[oi].kind;
          if (k == OutputItemKind::kCountStar ||
              k == OutputItemKind::kCountFactCol ||
              k == OutputItemKind::kCountLeftCol ||
              k == OutputItemKind::kCountThresholdCol) {
            fresh.has_value[oi] = 1;
          }
        }
        groups.push_back(std::move(fresh));
        group_index.emplace(scratch_key, g_idx);
      } else {
        g_idx = git->second;
      }
    }

    GroupAcc& acc = groups[g_idx];
    const auto w_i64 = static_cast<int64_t>(total_weight);
    for (size_t oi = 0; oi < plan.outputs.size(); ++oi) {
      const OutputItemPlan& out_item = plan.outputs[oi];
      switch (out_item.kind) {
        case OutputItemKind::kGroupKey:
          break;
        case OutputItemKind::kCountStar:
        case OutputItemKind::kCountThresholdCol: {
          int64_t next = 0;
          if (__builtin_add_overflow(acc.int_totals[oi], w_i64, &next)) {
            return StatusError(StatusCode::kIsInfinity,
                               "integer overflow in COUNT");
          }
          acc.int_totals[oi] = next;
          break;
        }
        case OutputItemKind::kCountFactCol: {
          if (!row[out_item.col_slot].IsNull()) {
            int64_t next = 0;
            if (__builtin_add_overflow(acc.int_totals[oi], w_i64, &next)) {
              return StatusError(StatusCode::kIsInfinity,
                                 "integer overflow in COUNT");
            }
            acc.int_totals[oi] = next;
          }
          break;
        }
        case OutputItemKind::kCountLeftCol: {
          const LeftMultiplicityEntry* entry =
              arm_entries[out_item.left_arm_pos];
          if (entry != nullptr) {
            const uint64_t c_non_null =
                entry->non_null_col_counts[out_item.left_col_counter_pos];
            if (c_non_null > 0) {
              platform::Int128 contrib =
                  static_cast<platform::Int128>(thresh_matches) *
                  static_cast<platform::Int128>(c_non_null);
              for (size_t aj = 0; aj < plan.left_arms.size(); ++aj) {
                if (aj != out_item.left_arm_pos) {
                  contrib *= static_cast<platform::Int128>(arm_eff_mult[aj]);
                }
              }
              const platform::Int128 updated =
                  static_cast<platform::Int128>(acc.int_totals[oi]) + contrib;
              if (updated > static_cast<platform::Int128>(
                                std::numeric_limits<int64_t>::max())) {
                return StatusError(StatusCode::kIsInfinity,
                                   "integer overflow in COUNT");
              }
              acc.int_totals[oi] = static_cast<int64_t>(updated);
            }
          }
          break;
        }
        case OutputItemKind::kSumFactIntCol: {
          if (!row[out_item.col_slot].IsNull() && w_i64 > 0) {
            const platform::Int128 contrib =
                static_cast<platform::Int128>(
                    row[out_item.col_slot].value.int_value) *
                total_weight;
            const platform::Int128 updated =
                static_cast<platform::Int128>(acc.int_totals[oi]) + contrib;
            if (updated < static_cast<platform::Int128>(
                              std::numeric_limits<int64_t>::min()) ||
                updated > static_cast<platform::Int128>(
                              std::numeric_limits<int64_t>::max())) {
              return StatusError(StatusCode::kIsInfinity,
                                 "integer overflow in SUM");
            }
            acc.int_totals[oi] = static_cast<int64_t>(updated);
            acc.has_value[oi] = 1;
          }
          break;
        }
        case OutputItemKind::kSumThresholdCol: {
          if (thresh_matches > 0) {
            platform::Int128 left_mult = 1;
            for (uint64_t m : arm_eff_mult) {
              left_mult *= static_cast<platform::Int128>(m);
            }
            const platform::Int128 updated =
                static_cast<platform::Int128>(acc.int_totals[oi]) +
                (thresh_val_sum * left_mult);
            if (updated < static_cast<platform::Int128>(
                              std::numeric_limits<int64_t>::min()) ||
                updated > static_cast<platform::Int128>(
                              std::numeric_limits<int64_t>::max())) {
              return StatusError(StatusCode::kIsInfinity,
                                 "integer overflow in SUM");
            }
            acc.int_totals[oi] = static_cast<int64_t>(updated);
            acc.has_value[oi] = 1;
          }
          break;
        }
      }
    }
  }
  RETURN_IF_FAIL(fit.GetStatus());

  // 4. Assemble output Relation and publish execution counters.
  std::vector<Column> out_cols;
  out_cols.reserve(plan.outputs.size());
  for (const OutputItemPlan& item : plan.outputs) {
    out_cols.emplace_back(item.name, item.out_type);
  }
  Relation out(context.execution_runtime());
  out.schema = Schema("", std::move(out_cols));
  out.join_comparisons = total_join_comparisons;
  for (const GroupAcc& acc : groups) {
    std::vector<Value> cells;
    cells.reserve(plan.outputs.size());
    for (size_t oi = 0; oi < plan.outputs.size(); ++oi) {
      const OutputItemPlan& item = plan.outputs[oi];
      if (item.kind == OutputItemKind::kGroupKey) {
        cells.push_back(acc.group_keys[item.group_pos]);
      } else if (acc.has_value[oi] != 0U) {
        cells.emplace_back(acc.int_totals[oi]);
      } else {
        cells.emplace_back();
      }
    }
    out.AddRow(Row(std::move(cells)));
  }
  RETURN_IF_FAIL(out.FinishSpill());
  RETURN_IF_FAIL(out.GetStatus());

  if (ExecutionRuntime* rt = context.execution_runtime()) {
    rt->scan_rows += total_scanned_rows;
    rt->scan_values_decoded += total_values_decoded;
    rt->aggregate_groups += groups.size();
  }
  return std::optional<Relation>(std::move(out));
}

}  // namespace tinylamb::relational_detail
