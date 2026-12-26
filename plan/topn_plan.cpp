/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "topn_plan.hpp"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <ostream>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/string_util.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "plan/output_statistics.hpp"
#include "plan/selection_plan.hpp"
#include "type/collation.hpp"

namespace tinylamb {
namespace {

size_t ClampToSize(double v) noexcept {
  if (!(v > 0.0)) {
    return 0;
  }
  if (!std::isfinite(v) || v >= 1e18) {
    return std::numeric_limits<size_t>::max();
  }
  return static_cast<size_t>(std::llround(v));
}

std::shared_ptr<const RowSampleData> ClipRowSampleForTopN(
    const RowSampleData& sample, const Schema& schema,
    const std::vector<TopNKey>& keys, size_t in_rows,
    std::optional<size_t> limit, size_t offset, bool with_ties) {
  if (sample.Empty() || keys.empty() || in_rows == 0) {
    return nullptr;
  }
  const size_t width = schema.ColumnCount();
  for (const Row& r : sample.rows) {
    if (r.Count() != width) {
      return nullptr;
    }
  }
  const bool has_cell_trunc = sample.HasAnyCellTruncated();
  std::vector<uint8_t> checked_key_col(width, 0);
  std::vector<SortKeyOrder> orders;
  orders.reserve(keys.size());
  for (const TopNKey& k : keys) {
    if (!k.expression || ContainsParameterSlot(k.expression) ||
        !k.expression->IsSafeForSampleEval(16)) {
      return nullptr;
    }
    const EffectSummary eff = SummarizeEffects(k.expression, &schema);
    if (!eff.is_deterministic || eff.has_param_slot) {
      return nullptr;
    }
    for (const ColumnName& cn : k.expression->TouchedColumns()) {
      const int off = schema.Offset(cn);
      if (off < 0 || static_cast<size_t>(off) >= width) {
        return nullptr;
      }
      const auto uoff = static_cast<size_t>(off);
      if (sample.IsColumnElided(uoff)) {
        return nullptr;
      }
      if (has_cell_trunc && checked_key_col[uoff] == 0) {
        checked_key_col[uoff] = 1;
        for (size_t ri = 0; ri < sample.rows.size(); ++ri) {
          if (sample.IsCellTruncated(ri, uoff, width)) {
            return nullptr;
          }
        }
      }
    }
    orders.push_back(MakeSortKeyOrder(k));
  }

  const size_t m = sample.rows.size();
  const size_t nk = keys.size();
  std::vector<Value> eval_keys;
  eval_keys.reserve(m * nk);
  for (const Row& r : sample.rows) {
    for (size_t ki = 0; ki < nk; ++ki) {
      auto v_or = keys[ki].expression->TryEvaluate(r, schema);
      if (!v_or.HasValue()) {
        return nullptr;
      }
      if (!orders[ki].Observe(v_or.Value()).ok()) {
        return nullptr;
      }
      eval_keys.push_back(v_or.MoveValue());
    }
  }

  const auto cmp_idx = [&](size_t a, size_t b) -> int {
    const size_t ba = a * nk;
    const size_t bb = b * nk;
    for (size_t ki = 0; ki < nk; ++ki) {
      if (const int c =
              orders[ki].Compare(eval_keys[ba + ki], eval_keys[bb + ki]);
          c != 0) {
        return c;
      }
    }
    return 0;
  };
  std::vector<size_t> order(m);
  std::iota(order.begin(), order.end(), 0);
  std::ranges::stable_sort(
      order, [&](size_t a, size_t b) { return cmp_idx(a, b) < 0; });

  const auto in_d = static_cast<double>(in_rows);
  const auto m_d = static_cast<double>(m);
  const double off_frac =
      std::clamp(static_cast<double>(offset) / in_d, 0.0, 1.0);
  const size_t s_off =
      std::min(m, static_cast<size_t>(std::floor(m_d * off_frac)));
  size_t s_end = m;
  if (limit.has_value()) {
    const double end_rows = std::min(
        in_d, static_cast<double>(offset) + static_cast<double>(*limit));
    const double end_frac = std::clamp(end_rows / in_d, 0.0, 1.0);
    s_end = std::min(m, static_cast<size_t>(std::ceil(m_d * end_frac)));
  }
  if (with_ties && s_end > s_off && s_end < m) {
    while (s_end < m && cmp_idx(order[s_end - 1], order[s_end]) == 0) {
      ++s_end;
    }
  }
  if (s_end <= s_off) {
    return nullptr;
  }
  RowSampleData out;
  out.elided_col_mask = sample.elided_col_mask;
  out.rows.reserve(s_end - s_off);
  for (size_t i = s_off; i < s_end; ++i) {
    const size_t src_ri = order[i];
    const size_t out_ri = i - s_off;
    out.rows.push_back(sample.rows[src_ri]);
    if (has_cell_trunc) {
      for (size_t c = 0; c < width; ++c) {
        if (!out.IsColumnElided(c) &&
            sample.IsCellTruncated(src_ri, c, width)) {
          out.MarkCellTruncated(out_ri, c, width);
        }
      }
    }
  }
  out.NormalizeMask();
  return std::make_shared<const RowSampleData>(std::move(out));
}

TableStatistics BuildTopNStats(const Plan& child,
                               const std::vector<TopNKey>& keys,
                               std::optional<size_t> limit, size_t offset,
                               bool with_ties, size_t out_rows) {
  if (!child) {
    return TableStatistics(Schema("", {}));
  }
  const size_t in_rows = child->EmitRowCount();
  TableStatistics scaled = child->GetStats().ScaleToRows(out_rows);
  const auto& sample_ptr = scaled.RowSampleDataPtr();
  if (sample_ptr == nullptr || out_rows == 0 ||
      (offset == 0 && out_rows >= in_rows)) {
    return scaled;
  }
  // Never keep an unclipped sample across a row-truncating TopN: either clip it
  // in ORDER BY order or drop it to nullptr when keys cannot be evaluated.
  auto clipped = ClipRowSampleForTopN(*sample_ptr, child->GetSchema(), keys,
                                      in_rows, limit, offset, with_ties);
  std::vector<ColumnStats> cols;
  cols.reserve(scaled.Columns());
  for (size_t i = 0; i < scaled.Columns(); ++i) {
    cols.push_back(scaled.Column(i));
  }
  const bool measured = scaled.IsMeasured();
  auto fds = scaled.FunctionalDepsPtr();
  scaled.Assign(out_rows, std::move(cols), /*layout_generation=*/0, measured,
                std::move(clipped), std::move(fds));
  return scaled;
}

int ResolveUniqueOffset(const Schema& sc, const ColumnName& cn) {
  if (cn.name.empty()) {
    return -1;
  }
  const std::string_view sc_name = sc.Name();
  for (int pass = 0; pass < 2; ++pass) {
    if (pass == 1 &&
        (cn.schema.empty() ||
         (!sc_name.empty() && !IdentifierEquals(sc_name, cn.schema)))) {
      break;
    }
    int found = -1;
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      const ColumnName& col_name = sc.GetColumn(i).Name();
      if (!IdentifierEquals(col_name.name, cn.name)) {
        continue;
      }
      const bool matches = cn.schema.empty() ||
                           IdentifierEquals(col_name.schema, cn.schema) ||
                           (pass == 1 && col_name.schema.empty());
      if (!matches) {
        continue;
      }
      if (found >= 0) {
        return -1;
      }
      found = static_cast<int>(i);
    }
    if (found >= 0) {
      return found;
    }
  }
  return -1;
}

bool PredicateRejectsNullAtOffset(const Expression& pred, const Schema& sc,
                                  int target_off) {
  if (!pred || target_off < 0) {
    return false;
  }
  std::vector<const ExpressionBase*> stack{pred.get()};
  for (size_t visited = 0; !stack.empty() && visited < 64; ++visited) {
    const ExpressionBase* cur = stack.back();
    stack.pop_back();
    if (cur == nullptr) {
      continue;
    }
    if (cur->Type() == TypeTag::kBinaryExp) {
      const auto& bin = cur->AsBinaryExpression();
      if (bin.Op() == BinaryOperation::kAnd) {
        stack.push_back(bin.Left().get());
        stack.push_back(bin.Right().get());
      }
      continue;
    }
    if (cur->Type() == TypeTag::kUnaryExp) {
      const auto& un = cur->AsUnaryExpression();
      if (un.Op() == UnaryOperation::kIsNotNull && un.Child() &&
          un.Child()->Type() == TypeTag::kColumnValue &&
          ResolveUniqueOffset(
              sc, un.Child()->AsColumnValue().GetColumnName()) == target_off) {
        return true;
      }
    }
  }
  return false;
}

bool KeyProvenNotNull(const PlanBase& child, const Expression& key_expr) {
  const ExpressionBase* unwrapped = plan_detail::UnwrapCollateKey(key_expr);
  if (unwrapped == nullptr || unwrapped->Type() != TypeTag::kColumnValue) {
    return false;
  }
  const Schema& sc = child.GetSchema();
  const int key_off =
      ResolveUniqueOffset(sc, unwrapped->AsColumnValue().GetColumnName());
  if (key_off < 0) {
    return false;
  }
  if (sc.GetColumn(static_cast<size_t>(key_off)).IsNotNull()) {
    return true;
  }
  const PlanBase* cur = &child;
  for (size_t depth = 0;
       cur != nullptr && cur->NodeKind() == PlanKind::kSelection && depth < 16;
       ++depth) {
    const auto* sel = static_cast<const SelectionPlan*>(cur);
    if (PredicateRejectsNullAtOffset(sel->Predicate(), sc, key_off)) {
      return true;
    }
    cur = sel->Src().get();
  }
  return false;
}

}  // namespace

TopNPlan::TopNPlan(Plan child, std::vector<TopNKey> keys,
                   std::optional<size_t> limit, size_t offset, bool with_ties,
                   size_t prior_offset)
    : child_(std::move(child)),
      keys_(std::move(keys)),
      limit_(limit),
      offset_(offset),
      with_ties_(with_ties),
      prior_offset_(prior_offset),
      stats_(BuildTopNStats(child_, keys_, limit_, offset_, with_ties_,
                            EmitRowCount())) {}

size_t TopNPlan::EstimateOutputRows(size_t in_rows,
                                    const TableStatistics* child_stats,
                                    const Schema* child_schema,
                                    std::span<const Expression> key_exprs,
                                    std::optional<size_t> limit, size_t offset,
                                    bool with_ties) {
  if (limit.has_value() && *limit == 0) {
    return 0;
  }
  if (in_rows <= offset) {
    return 0;
  }
  const size_t remaining = in_rows - offset;
  if (!limit.has_value()) {
    return remaining;
  }
  const size_t capped = std::min(remaining, *limit);
  if (!with_ties) {
    return capped;
  }
  if (key_exprs.empty() || child_stats == nullptr || child_schema == nullptr ||
      !child_stats->IsMeasured() || child_stats->Rows() == 0) {
    return remaining;
  }
  const auto in_d = static_cast<double>(in_rows);
  const double ndv = std::clamp(plan_detail::EstimateDistinctExprs(
                                    *child_stats, *child_schema, key_exprs),
                                1.0, in_d);
  const double g = std::max(1.0, in_d / ndv);
  const double need = static_cast<double>(offset) + static_cast<double>(*limit);
  const double est = (std::ceil(need / g) * g) - static_cast<double>(offset);
  if (!std::isfinite(est) || est >= static_cast<double>(remaining)) {
    return remaining;
  }
  return std::clamp<size_t>(ClampToSize(est), capped, remaining);
}

size_t TopNPlan::EmitRowCount() const {
  if (!child_) {
    return 0;
  }
  std::vector<Expression> key_exprs;
  if (with_ties_ && limit_.has_value() && *limit_ > 0) {
    key_exprs.reserve(keys_.size());
    for (const TopNKey& k : keys_) {
      key_exprs.push_back(k.expression);
    }
  }
  return EstimateOutputRows(child_->EmitRowCount(), &child_->GetStats(),
                            &child_->GetSchema(), key_exprs, limit_, offset_,
                            with_ties_);
}

bool TopNPlan::IsOrderedBy(const std::vector<Expression>& expressions,
                           const std::vector<bool>& ascending) const {
  return IsOrderedBy(expressions, ascending, {});
}

bool TopNPlan::IsOrderedBy(
    const std::vector<Expression>& expressions,
    const std::vector<bool>& ascending,
    const std::vector<std::optional<bool>>& nulls_first) const {
  if (expressions.size() > keys_.size() ||
      ascending.size() != expressions.size()) {
    return false;
  }
  for (size_t i = 0; i < expressions.size(); ++i) {
    const std::optional<bool> req_nf =
        i < nulls_first.size() ? nulls_first[i] : std::nullopt;
    if (plan_detail::OrderedKeyMatchesAt(keys_[i], expressions[i], ascending[i],
                                         req_nf)) {
      continue;
    }
    if (keys_[i].ascending != ascending[i] || !keys_[i].expression ||
        !expressions[i]) {
      return false;
    }
    const ExpressionBase* key_u =
        plan_detail::UnwrapCollateKey(keys_[i].expression);
    const ExpressionBase* req_u = plan_detail::UnwrapCollateKey(expressions[i]);
    // A strictly NOT NULL key produces identical order under NULLS FIRST and
    // NULLS LAST for the same sort direction.
    if (key_u == nullptr || req_u == nullptr ||
        key_u->ToString() != req_u->ToString() || !child_ ||
        !KeyProvenNotNull(*child_, keys_[i].expression)) {
      return false;
    }
  }
  return true;
}

Collation TopNPlan::OrderCollation() const {
  return plan_detail::OrderedKeysCollation(keys_);
}

void TopNPlan::Dump(std::ostream& output, int indent) const {
  output << Indent(static_cast<size_t>(std::max(indent, 0))) << ToString()
         << "\n";
  DumpChild(output, *child_, indent + 2);
}

std::string TopNPlan::ToString() const {
  std::string out;
  if (!explain_label_.empty()) {
    out += explain_label_;
    out += " -> ";
  }
  out += "TopN (limit=" +
         (limit_.has_value() ? std::to_string(*limit_) : "unlimited") +
         ", offset=" + std::to_string(offset_) +
         (with_ties_ ? ", with ties" : "") + ") [" +
         plan_detail::FormatOrderKeys(keys_) + "]";
  return out;
}

bool TopNPlan::ContainsParameterSlots() const {
  if (child_->ContainsParameterSlots()) {
    return true;
  }
  return std::ranges::any_of(keys_, [](const TopNKey& key) {
    return ContainsParameterSlot(key.expression);
  });
}

bool TopNPlan::InstallParameterSlots(const std::vector<Value>& parameters,
                                     size_t* cursor,
                                     std::vector<Expression>* slots) {
  if (!child_->InstallParameterSlots(parameters, cursor, slots)) {
    return false;
  }
  for (TopNKey& key : keys_) {
    if (!CollectParameterSlots(&key.expression, slots)) {
      return false;
    }
  }
  return true;
}

}  // namespace tinylamb
