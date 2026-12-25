/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_PLAN_IR_MATVIEW_CANDIDATE_HPP
#define TINYLAMB_PLAN_IR_MATVIEW_CANDIDATE_HPP

#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "expression/column_value.hpp"
#include "expression/expression.hpp"
#include "type/schema.hpp"

namespace tinylamb::plan_ir {

// One aggregate column exposed by a fresh SPJG materialized view.
struct MatViewAggOutput {
  AggregationType agg_type{AggregationType::kCount};
  bool is_star{false};
  // Canonicalized to `(mv_alias, col_name)` for the MV's FROM aliases.
  Expression input_expr{};
  // Output column name in `mv_schema`.
  std::string output_col;
};

// Pre-normalized SPJG signature of a fresh materialized view passed from
// `query/` into `plan/` via `OptimizerOptions` (zero `plan/ -> database/`
// upward edges).
struct MatViewCandidate {
  std::string mv_name;  // Canonical backing table name (lowercase).
  Schema mv_schema;
  // `(mv_alias_lower, physical_table_lower)` for every FROM table.
  std::vector<std::pair<std::string, std::string>> base_tables;
  // Inner equi-join predicates normalized to `col = col`.
  std::vector<Expression> equi_join_preds;
  // All non-equi-join inner conjuncts (from WHERE and inner ON clauses).
  std::vector<Expression> residual_preds;
  // Group-by columns `(mv_alias_lower, col_name)` aligned with
  // `group_by_output_cols` (output column names in `mv_schema`). For an SPJ
  // view (`is_grouped == false`: no GROUP BY, no aggregate) these list every
  // plain base column the view exposes; computed outputs are not listed.
  std::vector<ColumnName> group_by_cols;
  std::vector<std::string> group_by_output_cols;
  std::vector<MatViewAggOutput> agg_outputs;
  bool is_grouped{false};
};

}  // namespace tinylamb::plan_ir

#endif  // TINYLAMB_PLAN_IR_MATVIEW_CANDIDATE_HPP
