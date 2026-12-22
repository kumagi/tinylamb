/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/apply_plan.hpp"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <limits>
#include <memory>
#include <optional>
#include <ostream>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/join_kind.hpp"
#include "expression/expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/statement.hpp"
#include "plan/plan.hpp"
#include "plan/product_plan.hpp"
#include "table/table_statistics.hpp"
#include "type/schema.hpp"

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

bool IsScalarAggregateQuery(const SelectStatement& q) {
  if (!q.GroupBy().empty() || q.IsGroupByAll()) {
    return false;
  }
  if (q.Having() != nullptr) {
    return true;
  }
  return std::ranges::any_of(q.SelectList(), [](const NamedExpression& item) {
    return item.expression != nullptr &&
           SummarizeEffects(item.expression).has_aggregate;
  });
}

size_t EstimatedRows(const Plan& child, const Plan& inner_child,
                     const SelectStatement* inner_query,
                     const Expression& predicate, JoinKind kind) {
  const size_t outer_rows = child ? child->EmitRowCount() : 1;
  std::optional<size_t> inner_rows;
  bool inner_measured = false;
  if (inner_child != nullptr) {
    inner_rows = inner_child->EmitRowCount();
    inner_measured = inner_child->GetStats().IsMeasured();
  }
  return ApplyPlan::EstimateOutputRows(outer_rows, kind, inner_rows,
                                       inner_measured, inner_query,
                                       predicate != nullptr);
}

Schema BuildApplySchema(const Plan& child, const Plan& inner_child,
                        const std::string& alias, JoinKind kind,
                        Schema declared_schema) {
  const bool left_nullable =
      kind == JoinKind::kRightOuter || kind == JoinKind::kFullOuter;
  const bool right_nullable = kind == JoinKind::kLeftOuter ||
                              kind == JoinKind::kFullOuter ||
                              kind == JoinKind::kSingle;
  const bool left_only = kind == JoinKind::kSemi || kind == JoinKind::kAnti ||
                         kind == JoinKind::kNullAwareAnti;
  const auto maybe_null = [](const Schema& sc, bool nullable) {
    return nullable ? plan_detail::MakeNullableSchema(sc) : sc;
  };
  // The relation alias is part of the output schema's qualified name; do
  // not silently discard it.
  Schema output = declared_schema;
  if (!alias.empty()) {
    output.SetName(alias);
  }
  if (output.ColumnCount() > 0) {
    if (child && child->GetSchema().ColumnCount() > 0 &&
        declared_schema.Offset(child->GetSchema().GetColumn(0).Name()) == -1) {
      if (left_only) {
        return child->GetSchema();
      }
      return maybe_null(child->GetSchema(), left_nullable) +
             maybe_null(output, right_nullable);
    }
    // Keep the alias applied in this branch (the semi/anti branch above
    // deliberately returns the child schema unchanged). Returning the
    // original declared_schema here made the qualified name depend on
    // whether a child column happened to appear in the declaration.
    if (!left_only && (left_nullable || right_nullable)) {
      const size_t child_cols =
          child
              ? std::min(child->GetSchema().ColumnCount(), output.ColumnCount())
              : 0;
      const Schema nulled = plan_detail::MakeNullableSchema(output);
      std::vector<Column> cols;
      cols.reserve(output.ColumnCount());
      for (size_t i = 0; i < output.ColumnCount(); ++i) {
        const bool is_left = i < child_cols;
        cols.push_back((is_left ? left_nullable : right_nullable)
                           ? nulled.GetColumn(i)
                           : output.GetColumn(i));
      }
      return Schema(output.Name(), std::move(cols));
    }
    return output;
  }
  if (!child) {
    return declared_schema;
  }
  if (left_only) {
    return child->GetSchema();
  }
  if (inner_child && inner_child->GetSchema().ColumnCount() > 0) {
    return maybe_null(child->GetSchema(), left_nullable) +
           maybe_null(inner_child->GetSchema(), right_nullable);
  }
  return maybe_null(child->GetSchema(), left_nullable);
}

TableStatistics BuildApplyStats(const Plan& child, const Plan& inner_child,
                                const SelectStatement* inner_query,
                                const Expression& predicate,
                                const Schema& schema, JoinKind kind) {
  const size_t out_rows =
      EstimatedRows(child, inner_child, inner_query, predicate, kind);
  if (!child || child->GetStats().Columns() == 0) {
    return plan_detail::MakeSchemaStats(schema, out_rows);
  }
  const bool is_subset = kind == JoinKind::kSemi || kind == JoinKind::kAnti ||
                         kind == JoinKind::kNullAwareAnti ||
                         kind == JoinKind::kMark || kind == JoinKind::kSingle;
  TableStatistics cscaled =
      child->GetStats().ScaleCardinality(out_rows, is_subset);
  cscaled.ClearLayoutProofs();
  std::optional<TableStatistics> iscaled;
  if (inner_child && inner_child->GetStats().Columns() > 0) {
    iscaled =
        inner_child->GetStats().ScaleCardinality(out_rows, /*is_subset=*/false);
    iscaled->ClearLayoutProofs();
  }
  const Schema& csc = child->GetSchema();
  std::vector<ColumnStats> cols;
  cols.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const Column& col = schema.GetColumn(i);
    int coff = -1;
    if (i < csc.ColumnCount() && csc.GetColumn(i).Name() == col.Name()) {
      coff = static_cast<int>(i);
    } else {
      coff = csc.Offset(col.Name());
    }
    if (coff >= 0 && static_cast<size_t>(coff) < cscaled.Columns() &&
        csc.GetColumn(static_cast<size_t>(coff)).Type() == col.Type()) {
      cols.push_back(cscaled.Column(static_cast<size_t>(coff)));
      continue;
    }
    if (iscaled.has_value()) {
      const Schema& isc = inner_child->GetSchema();
      const int ioff = isc.Offset(col.Name());
      if (ioff >= 0 && static_cast<size_t>(ioff) < iscaled->Columns() &&
          isc.GetColumn(static_cast<size_t>(ioff)).Type() == col.Type()) {
        cols.push_back(iscaled->Column(static_cast<size_t>(ioff)));
        continue;
      }
    }
    cols.emplace_back(col.Type());
  }
  TableStatistics out(schema);
  out.Assign(out_rows, std::move(cols), /*layout_generation=*/0,
             child->GetStats().IsMeasured() ? std::optional<bool>(true)
                                            : std::nullopt);
  return out;
}

}  // namespace

size_t ApplyPlan::EstimateOutputRows(size_t outer_rows, JoinKind kind,
                                     std::optional<size_t> inner_rows,
                                     bool inner_measured,
                                     const SelectStatement* inner_query,
                                     bool has_predicate) {
  if (kind == JoinKind::kMark || kind == JoinKind::kSingle) {
    return outer_rows;
  }
  const bool inner_known_empty =
      (inner_measured && inner_rows.has_value() && *inner_rows == 0) ||
      (inner_query != nullptr && inner_query->HasLimit() &&
       inner_query->Limit() == 0);
  if (kind == JoinKind::kSemi) {
    if (outer_rows == 0 || inner_known_empty) {
      return 0;
    }
    return std::clamp<size_t>(
        ClampToSize(0.5 * static_cast<double>(outer_rows)), 1, outer_rows);
  }
  if (kind == JoinKind::kAnti || kind == JoinKind::kNullAwareAnti) {
    if (outer_rows == 0) {
      return 0;
    }
    if (inner_known_empty) {
      return outer_rows;
    }
    return std::clamp<size_t>(
        ClampToSize(0.5 * static_cast<double>(outer_rows)), 1, outer_rows);
  }

  double per_outer = 10.0;
  if (inner_measured && inner_rows.has_value()) {
    per_outer = static_cast<double>(*inner_rows) * (has_predicate ? 0.25 : 1.0);
  } else if (inner_query != nullptr && IsScalarAggregateQuery(*inner_query)) {
    per_outer = 1.0;
  }
  if (inner_query != nullptr && inner_query->HasLimit() &&
      !inner_query->WithTies()) {
    per_outer = std::min(per_outer, static_cast<double>(inner_query->Limit()));
  }
  const size_t inner_est =
      (outer_rows == 0 || !(per_outer > 0.0))
          ? 0
          : ClampToSize(static_cast<double>(outer_rows) * per_outer);
  const size_t rhs_rows = inner_rows.value_or(0);
  switch (kind) {
    case JoinKind::kLeftOuter:
      return std::max(outer_rows, inner_est);
    case JoinKind::kRightOuter:
      return std::max(rhs_rows, inner_est);
    case JoinKind::kFullOuter:
      return std::max({outer_rows, rhs_rows, inner_est});
    default:
      return inner_est;
  }
}

ApplyPlan::ApplyPlan(Plan child,
                     std::shared_ptr<const SelectStatement> inner_query,
                     std::string alias, Expression predicate, JoinKind kind,
                     Schema schema)
    : child_(std::move(child)),
      inner_query_(std::move(inner_query)),
      alias_(std::move(alias)),
      predicate_(std::move(predicate)),
      kind_(kind),
      schema_(BuildApplySchema(child_, inner_child_, alias_, kind_,
                               std::move(schema))),
      stats_(BuildApplyStats(child_, inner_child_, inner_query_.get(),
                             predicate_, schema_, kind_)) {}

ApplyPlan::ApplyPlan(Plan child, Plan inner_child, Expression predicate,
                     JoinKind kind, Schema schema)
    : child_(std::move(child)),
      inner_child_(std::move(inner_child)),
      predicate_(std::move(predicate)),
      kind_(kind),
      schema_(BuildApplySchema(child_, inner_child_, alias_, kind_,
                               std::move(schema))),
      stats_(BuildApplyStats(child_, inner_child_, inner_query_.get(),
                             predicate_, schema_, kind_)) {}

ApplyPlan::ApplyPlan(Plan child, Plan inner_child,
                     std::shared_ptr<const SelectStatement> inner_query,
                     std::string alias, Expression predicate, JoinKind kind,
                     Schema schema)
    : child_(std::move(child)),
      inner_child_(std::move(inner_child)),
      inner_query_(std::move(inner_query)),
      alias_(std::move(alias)),
      predicate_(std::move(predicate)),
      kind_(kind),
      schema_(BuildApplySchema(child_, inner_child_, alias_, kind_,
                               std::move(schema))),
      stats_(BuildApplyStats(child_, inner_child_, inner_query_.get(),
                             predicate_, schema_, kind_)) {}

void ApplyPlan::Dump(std::ostream& output, int indent) const {
  output << Indent(static_cast<size_t>(indent))
         << "ApplyPlan: [kind: " << static_cast<int>(kind_)
         << ", alias: " << alias_ << "]";
  if (predicate_) {
    output << " ON " << predicate_->ToString();
  }
  output << " (schema: " << schema_ << ")\n";
  if (child_) {
    DumpChild(output, *child_, indent + 2);
  }
  if (inner_child_) {
    DumpChild(output, *inner_child_, indent + 2);
  }
}

std::string ApplyPlan::ToString() const {
  std::ostringstream ss;
  Dump(ss, 0);
  return ss.str();
}

}  // namespace tinylamb
