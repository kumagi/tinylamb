/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/relational.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <deque>
#include <exception>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/container_util.hpp"
#include "common/hash.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/query_parallelism.hpp"
#include "common/runtime_filter.hpp"
#include "common/set_operation.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/explain_format.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/flat_int_key_map.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/relational_fast_paths.hpp"
#include "executor/detail/relational_projection.hpp"
#include "executor/detail/relational_set_ops.hpp"
#include "executor/detail/relational_sort_limit.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/detail/work_table_index.hpp"
#include "executor/query_memory.hpp"
#include "executor/spill_file.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "plan/plan.hpp"
#include "query/statement.hpp"
#include "table/iterator.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "transaction/transaction.hpp"
#include "type/column.hpp"
#include "type/interval.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {

namespace {

std::optional<SelectStatement> GroupDistinctSetInput(
    const SelectStatement& statement) {
  if (statement.Sources().size() < 2 || !statement.GroupBy().empty() ||
      statement.SelectList().empty() || statement.HasLimit() ||
      statement.Offset() != 0 || statement.WithTies() ||
      statement.ForUpdate() || statement.Having() || statement.Qualify() ||
      statement.HasDistinctOn() || !statement.UnionAll().empty() ||
      statement.GetSetOperationTree() || !statement.WithQueries().empty() ||
      HasWindowFunctions(statement) ||
      StatementContainsVolatileFunction(statement)) {
    return std::nullopt;
  }
  std::vector<Expression> keys;
  for (const auto& item : statement.SelectList()) {
    if (!item.expression || item.expression->Type() != TypeTag::kColumnValue ||
        item.expression->AsColumnValue().GetColumnName().name == "*" ||
        item.expression->AsColumnValue().GetColumnName().name.empty()) {
      return std::nullopt;
    }
    keys.push_back(item.expression);
  }
  SelectStatement grouped(statement);
  grouped.SetGroupBy(std::move(keys));
  grouped.SetDistinct(false);
  return grouped;
}

bool NameMatchedUnion(const SetOperationMatch& match) {
  return match.by_name || match.corresponding || !match.columns.empty();
}

std::optional<std::vector<std::string>> StaticTermNames(
    const SelectStatement& statement) {
  std::vector<std::string> names;
  names.reserve(statement.SelectList().size());
  for (const NamedExpression& item : statement.SelectList()) {
    if (item.name == "*" || item.star_modifiers != nullptr) {
      return std::nullopt;
    }
    names.push_back(item.name);
  }
  return names;
}

bool ContainsColumnName(const std::vector<std::string>& names,
                        std::string_view wanted) {
  return std::ranges::any_of(names, [&](const std::string& candidate) {
    return IdentifierEquals(candidate, wanted);
  });
}

StatusOr<std::vector<size_t>> ResolveNameAlignment(
    const std::vector<std::string>& targets, const Schema& source, bool strict,
    const std::string& context) {
  std::vector<size_t> alignment;
  alignment.reserve(targets.size());
  const auto align_err = [&](std::string_view a, std::string_view b,
                             std::string_view c = {}) {
    std::string msg = context;
    msg.append(a);
    msg.append(b);
    msg.append(c);
    return StatusError(StatusCode::kInvalidArgument, std::move(msg));
  };
  for (const std::string& wanted : targets) {
    size_t found = source.ColumnCount();
    for (slot_t i = 0; i < source.ColumnCount(); ++i) {
      if (!IdentifierEquals(source.GetColumn(i).Name().name, wanted)) {
        continue;
      }
      if (found != source.ColumnCount()) {
        return align_err(" produces duplicate column ", wanted);
      }
      found = i;
    }
    if (found == source.ColumnCount()) {
      return align_err(" has no column named ", wanted);
    }
    alignment.push_back(found);
  }
  if (strict) {
    for (slot_t i = 0; i < source.ColumnCount(); ++i) {
      const std::string& name = source.GetColumn(i).Name().name;
      if (!ContainsColumnName(targets, name)) {
        return align_err(" produces column ", name,
                         " that the working table does not name");
      }
    }
  }
  return alignment;
}

bool StatementReferencesCte(  // NOLINT(misc-no-recursion)
    const SelectStatement& stmt, std::string_view cte_name);

bool ExpressionReferencesCte(  // NOLINT(misc-no-recursion)
    const Expression& expr, std::string_view cte_name) {
  if (!expr) {
    return false;
  }
  if (expr->Type() == TypeTag::kQueryExp) {
    const QueryExpression& qe = expr->AsQueryExpression();
    if (qe.Query() != nullptr &&
        StatementReferencesCte(*qe.Query(), cte_name)) {
      return true;
    }
    return ExpressionReferencesCte(qe.Test(), cte_name);
  }
  return std::ranges::any_of(ExpressionChildren(expr),
                             [&](const Expression& child) {
                               return ExpressionReferencesCte(child, cte_name);
                             });
}

bool SetOpNodeReferencesCte(  // NOLINT(misc-no-recursion)
    const SetOperationTree* node, const SelectStatement* self,
    std::string_view cte_name) {
  if (node == nullptr) {
    return false;
  }
  if (node->first != nullptr && node->first.get() != self &&
      StatementReferencesCte(*node->first, cte_name)) {
    return true;
  }
  return std::ranges::any_of(node->branches, [&](const auto& branch) {
    return branch != nullptr && branch.get() != self &&
           StatementReferencesCte(*branch, cte_name);
  });
}

bool StatementReferencesCte(  // NOLINT(misc-no-recursion)
    const SelectStatement& stmt, std::string_view cte_name) {
  const auto check_with_entry =
      [&](const std::string& with_name,
          const std::shared_ptr<SelectStatement>& with_body)
      -> std::optional<bool> {
    const bool shadows_here = IdentifierEquals(with_name, cte_name);
    if (shadows_here && stmt.IsRecursiveWith(with_name)) {
      return false;
    }
    if (with_body != nullptr && StatementReferencesCte(*with_body, cte_name)) {
      return true;
    }
    if (shadows_here) {
      return false;
    }
    return std::nullopt;
  };
  if (!stmt.WithQueryOrder().empty()) {
    for (const std::string& with_name : stmt.WithQueryOrder()) {
      auto it = stmt.WithQueries().find(with_name);
      if (it == stmt.WithQueries().end()) {
        continue;
      }
      if (auto decided = check_with_entry(it->first, it->second)) {
        return *decided;
      }
    }
  } else {
    for (const auto& [with_name, with_body] : stmt.WithQueries()) {
      if (auto decided = check_with_entry(with_name, with_body)) {
        return *decided;
      }
    }
  }
  const auto ref_e = [&](const Expression& e) {
    return ExpressionReferencesCte(e, cte_name);
  };
  const auto ref_item = [&](const auto& x) { return ref_e(x.expression); };
  const auto ref_stmt = [&](const auto& s) {
    return s != nullptr && StatementReferencesCte(*s, cte_name);
  };
  return std::ranges::any_of(
             stmt.Sources(),
             [&](const SelectSource& src) {
               return (src.query != nullptr
                           ? StatementReferencesCte(*src.query, cte_name)
                           : (!src.table.empty() &&
                              IdentifierEquals(src.table, cte_name))) ||
                      ref_e(src.join_condition) || ref_e(src.unnest);
             }) ||
         ref_e(stmt.WhereClause()) || ref_e(stmt.Having()) ||
         ref_e(stmt.Qualify()) ||
         std::ranges::any_of(stmt.SelectList(), ref_item) ||
         std::ranges::any_of(stmt.GroupBy(), ref_e) ||
         std::ranges::any_of(stmt.DistinctOn(), ref_e) ||
         std::ranges::any_of(stmt.OrderBy(), ref_item) ||
         std::ranges::any_of(stmt.UnionAll(), ref_stmt) ||
         SetOpNodeReferencesCte(stmt.GetSetOperationTree().get(), &stmt,
                                cte_name);
}

std::vector<const SelectStatement*> PrepareSetTerms(
    const SelectStatement& head,
    const std::vector<std::shared_ptr<SelectStatement>>& branches,
    bool distinct_inputs, std::deque<SelectStatement>* owned) {
  std::vector<const SelectStatement*> ptrs;
  ptrs.reserve(1 + branches.size());
  auto add = [&](const SelectStatement& part) {
    if (distinct_inputs) {
      if (auto grouped = GroupDistinctSetInput(part)) {
        owned->push_back(std::move(*grouped));
        ptrs.push_back(&owned->back());
        return;
      }
    }
    ptrs.push_back(&part);
  };
  add(head);
  for (const auto& b : branches) {
    add(*b);
  }
  return ptrs;
}

void EnsureSharedBaseCache(ExecutionRuntime* rt, const SelectStatement& stmt) {
  if (rt != nullptr && !rt->shared_base_cache &&
      (!rt->reusable_base_relations.empty() || !stmt.WithQueries().empty() ||
       !stmt.UnionAll().empty() || stmt.GetSetOperationTree() != nullptr)) {
    rt->shared_base_cache = std::make_shared<SharedBaseRelationCache>();
  }
}

Status TryCoerceCell(Value& value, ValueType target, bool allow_varchar,
                     bool* invalid_date) {
  *invalid_date = false;
  if (target == ValueType::kDouble && value.type == ValueType::kInt64) {
    value = Value(
        value.IsUnsigned()
            ? static_cast<double>(static_cast<uint64_t>(value.value.int_value))
            : static_cast<double>(value.value.int_value));
    return Status::kSuccess;
  }
  if (target == ValueType::kDate && value.type == ValueType::kVarChar) {
    StatusOr<Value> dv = Value::TryDate(value.value.varchar_value);
    if (!dv.HasValue()) {
      *invalid_date = true;
      return dv.GetStatus();
    }
    value = dv.MoveValue();
    return Status::kSuccess;
  }
  if (allow_varchar && target == ValueType::kVarChar &&
      (value.type == ValueType::kInt64 || value.type == ValueType::kDouble ||
       value.type == ValueType::kDate)) {
    value = Value(value.AsString());
    return Status::kSuccess;
  }
  return Status::kInvalidArgument;
}

}  // namespace

StatusOr<Relation> ExecuteRecursiveCte(TransactionContext& context,
                                       const std::string& name,
                                       const SelectStatement& body,
                                       const Scope* outer,
                                       const CteMap& inherited_ctes,
                                       const RecursiveDepthSpec* depth_spec) {
  constexpr size_t kMaxIterations = 1024;
  constexpr size_t kMaxRows = 10'000'000;
  if (body.UnionAll().empty() ||
      (depth_spec == nullptr && !StatementReferencesCte(body, name))) {
    return ExecuteQuery(context, body, outer, inherited_ctes);
  }
  const auto cte_err = [&](std::string_view suffix) {
    return StatusError(StatusCode::kInvalidArgument,
                       "recursive CTE " + name + std::string(suffix));
  };
  const auto& tree = body.GetSetOperationTree();
  const bool use_grouped_tree = tree != nullptr && tree->grouped &&
                                tree->first != nullptr &&
                                !StatementReferencesCte(*tree->first, name);
  const auto& union_branches =
      use_grouped_tree ? tree->branches : body.UnionAll();

  SelectStatement anchor = use_grouped_tree ? *tree->first : body;
  if (!use_grouped_tree) {
    anchor.ClearUnionAll();
    anchor.SetOrderBy({});
    anchor.SetLimit(std::nullopt);
    anchor.SetOffset(0);
  }
  ASSIGN_OR_RETURN(Relation, anchor_result,
                   (ExecuteQuery(context, anchor, outer, inherited_ctes)));
  RETURN_IF_FAIL(anchor_result.FinishSpill());

  const bool track_depth = depth_spec != nullptr;
  const auto depth_in_range = [&](int64_t d) {
    return !track_depth || (depth_spec->lower <= d && d <= depth_spec->upper);
  };
  const auto& raw_kinds =
      use_grouped_tree ? tree->kinds : body.SetOperationKinds();
  const SetOperationKind default_kind = body.UnionDistinct()
                                            ? SetOperationKind::kUnion
                                            : SetOperationKind::kUnionAll;
  bool distinct = body.UnionDistinct();
  for (size_t i = 0; i < union_branches.size(); ++i) {
    const SetOperationKind kind =
        i < raw_kinds.size() ? raw_kinds[i] : default_kind;
    if (kind != SetOperationKind::kUnionAll &&
        kind != SetOperationKind::kUnion) {
      return cte_err(" only supports UNION ALL and UNION DISTINCT");
    }
    distinct |= kind == SetOperationKind::kUnion;
  }
  std::vector<SetOperationMatch> term_matches;
  term_matches.reserve(union_branches.size());
  for (size_t i = 0; i < union_branches.size(); ++i) {
    if (!use_grouped_tree) {
      term_matches.push_back(body.MatchFor(i));
      continue;
    }
    const auto& tm = tree->matches;
    if (i < tm.size() && (body.HasExplicitMatches() || tm[i].by_name ||
                          tm[i].corresponding || !tm[i].columns.empty())) {
      term_matches.push_back(tm[i]);
    } else {
      SetOperationMatch fallback;
      fallback.by_name = body.UnionByName();
      term_matches.push_back(fallback);
    }
  }

  std::vector<std::string> working_names;
  working_names.reserve(anchor_result.schema.ColumnCount());
  for (slot_t i = 0; i < anchor_result.schema.ColumnCount(); ++i) {
    working_names.push_back(anchor_result.schema.GetColumn(i).Name().name);
  }
  if (std::ranges::any_of(term_matches, NameMatchedUnion)) {
    for (size_t i = 0; i < term_matches.size(); ++i) {
      const SetOperationMatch& match = term_matches[i];
      if (!NameMatchedUnion(match)) {
        continue;
      }
      const auto term_names = union_branches[i] != nullptr
                                  ? StaticTermNames(*union_branches[i])
                                  : std::nullopt;
      for (const std::string& listed : match.columns) {
        if (!ContainsColumnName(working_names, listed)) {
          return cte_err(" has no column " + listed + " to match by name");
        }
      }
      for (const std::string& wanted : working_names) {
        if (wanted.empty()) {
          return cte_err(" needs named columns for BY NAME");
        }
        if (!match.columns.empty() &&
            !ContainsColumnName(match.columns, wanted)) {
          return cte_err(" cannot drop column " + wanted +
                         " in a name-matched recursive term");
        }
        if (term_names.has_value() &&
            !ContainsColumnName(*term_names, wanted)) {
          return cte_err(" term has no column " + wanted);
        }
      }
      if (match.by_name && term_names.has_value()) {
        for (const std::string& cand : *term_names) {
          if (cand.empty() || !ContainsColumnName(working_names, cand)) {
            return cte_err(
                " term produces a column the anchor does not name: " +
                (cand.empty() ? std::string("<unnamed>") : cand));
          }
        }
      }
    }
    for (size_t l = 0; l < working_names.size(); ++l) {
      for (size_t r = l + 1; r < working_names.size(); ++r) {
        if (IdentifierEquals(working_names[l], working_names[r])) {
          return cte_err(" cannot match duplicate column " + working_names[l] +
                         " by name");
        }
      }
    }
  }

  Relation result(context.execution_runtime());
  result.schema = anchor_result.schema;
  if (track_depth) {
    result.schema = result.schema +
                    Schema("", {Column(depth_spec->column, ValueType::kInt64)});
  }
  Relation delta(context.execution_runtime());
  delta.schema = result.schema;
  std::vector<ValueType> column_types(working_names.size());
  for (size_t i = 0; i < working_names.size(); ++i) {
    column_types[i] = result.schema.GetColumn(i).Type();
  }
  auto adopt_column_type = [&](size_t col_idx, ValueType resolved) {
    column_types[col_idx] = resolved;
    std::vector<Column> cols;
    cols.reserve(result.schema.ColumnCount());
    for (size_t i = 0; i < result.schema.ColumnCount(); ++i) {
      Column col = result.schema.GetColumn(i);
      if (i == col_idx) {
        col.SetType(resolved);
      }
      cols.push_back(std::move(col));
    }
    delta.schema = result.schema =
        Schema(result.schema.Name(), std::move(cols));
  };

  WorkTableIndex seen(/*count_stats=*/true);
  auto emit_row = [&](Row payload, int64_t row_depth, Relation* target_delta,
                      bool also_append_result) {
    if (distinct && !seen.Insert(payload)) {
      return;
    }
    if (track_depth) {
      payload.values_.emplace_back(row_depth);
    }
    target_delta->AddRow(payload);
    if (also_append_result && depth_in_range(row_depth)) {
      result.AddRow(std::move(payload));
    }
  };
  RETURN_IF_FAIL(anchor_result.ForEachRow([&](const Row& row) {
    for (size_t i = 0; i < column_types.size() && i < row.values_.size(); ++i) {
      if (column_types[i] == ValueType::kNull && !row.values_[i].IsNull()) {
        adopt_column_type(i, row.values_[i].type);
      }
    }
    emit_row(row, 0, &delta, true);
  }));

  std::vector<size_t> anchor_branches;
  std::vector<size_t> recursive_branches;
  for (size_t i = 0; i < union_branches.size(); ++i) {
    if (union_branches[i]) {
      (StatementReferencesCte(*union_branches[i], name) ? recursive_branches
                                                        : anchor_branches)
          .push_back(i);
    }
  }

  auto ingest_branch = [&](size_t term_index, const Relation& branch,
                           int64_t row_depth, Relation* target_delta,
                           bool also_append_result) -> Status {
    const SetOperationMatch& match = term_matches[term_index];
    const bool name_matched = NameMatchedUnion(match);
    std::vector<size_t> alignment;
    if (name_matched) {
      ASSIGN_OR_RETURN(
          std::vector<size_t>, resolved,
          (ResolveNameAlignment(working_names, branch.schema,
                                match.by_name && match.columns.empty(),
                                "recursive CTE " + name + " term")));
      alignment = std::move(resolved);
    } else {
      alignment.resize(working_names.size());
      for (size_t i = 0; i < working_names.size(); ++i) {
        alignment[i] = i;
      }
    }
    size_t required_width = 0;
    for (size_t i : alignment) {
      required_width = std::max(required_width, i + 1);
    }
    Status row_status = Status::kSuccess;
    RETURN_IF_FAIL(branch.ForEachRow([&](const Row& row) {
      if (!row_status.ok()) {
        return;
      }
      if (name_matched ? row.values_.size() < required_width
                       : row.values_.size() != working_names.size()) {
        row_status =
            cte_err(" term produces " + std::to_string(row.values_.size()) +
                    " columns but the working table reads " +
                    std::to_string(name_matched ? required_width
                                                : working_names.size()));
        return;
      }
      Row payload;
      payload.values_.reserve(working_names.size() + (track_depth ? 1U : 0U));
      for (size_t c = 0; c < alignment.size(); ++c) {
        Value cell = row.values_[alignment[c]];
        if (!cell.IsNull()) {
          const ValueType target = column_types[c];
          if (target == ValueType::kNull) {
            adopt_column_type(c, cell.type);
            target_delta->schema = result.schema;
          } else if (cell.type != target) {
            bool bad_date = false;
            if (Status cst = TryCoerceCell(cell, target, true, &bad_date);
                !cst.ok()) {
              row_status =
                  bad_date
                      ? cst
                      : cte_err(" column " + working_names[c] +
                                " type mismatch: cannot coerce recursive term "
                                "value to anchor type");
              return;
            }
          }
        }
        payload.values_.push_back(std::move(cell));
      }
      emit_row(std::move(payload), row_depth, target_delta, also_append_result);
    }));
    return row_status;
  };

  for (size_t i : anchor_branches) {
    ASSIGN_OR_RETURN(
        Relation, branch,
        (ExecuteQuery(context, *union_branches[i], outer, inherited_ctes)));
    RETURN_IF_FAIL(ingest_branch(i, branch, 0, &delta, true));
  }
  RETURN_IF_FAIL(delta.FinishSpill());

  bool converged = recursive_branches.empty();
  for (size_t iter = 0; !converged && iter < kMaxIterations; ++iter) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    const int64_t row_depth = static_cast<int64_t>(iter) + 1;
    if (delta.TotalRows() == 0 ||
        (track_depth && row_depth > depth_spec->upper)) {
      converged = true;
      break;
    }
    CteMap loop_ctes = inherited_ctes;
    delta.FreezeSharedRows();
    ASSIGN_OR_RETURN(Relation, mat_delta, MaterializeRelation(delta));
    loop_ctes[name] = std::make_shared<Relation>(std::move(mat_delta));
    if (auto* rt = context.execution_runtime()) {
      // Clear CTE-dependent subquery caches; keep reusable base_relations.
      rt->uncorrelated_results.clear();
      rt->uncorrelated_results_by_fingerprint.clear();
      rt->cte_subquery_results.clear();
      rt->uncorrelated_key_memo.clear();
      rt->uncorrelated_membership_by_node.clear();
      rt->uncorrelated_scalar_by_node.clear();
      rt->shared_exists_builds.clear();
      rt->shared_exists_retained_rows = 0;
      rt->correlated_indexes.clear();
    }
    Relation next(context.execution_runtime());
    next.schema = result.schema;
    for (size_t i : recursive_branches) {
      ASSIGN_OR_RETURN(
          Relation, branch,
          (ExecuteQuery(context, *union_branches[i], outer, loop_ctes)));
      RETURN_IF_FAIL(ingest_branch(i, branch, row_depth, &next, false));
    }
    RETURN_IF_FAIL(next.FinishSpill());
    RETURN_IF_FAIL(next.GetStatus());
    if (next.TotalRows() == 0) {
      converged = true;
      break;
    }
    if (result.TotalRows() + next.TotalRows() > kMaxRows) {
      return cte_err(" exceeded the row budget");
    }
    if (depth_in_range(row_depth)) {
      RETURN_IF_FAIL(
          next.ForEachRow([&](const Row& row) { result.AddRow(row); }));
    }
    RETURN_IF_FAIL(result.GetStatus());
    delta = std::move(next);
    if (track_depth && row_depth >= depth_spec->upper) {
      converged = true;
      break;
    }
  }
  if (!converged) {
    std::string suffix = " exceeded maximum iteration limit (" +
                         std::to_string(kMaxIterations) + ")";
    if (track_depth) {
      suffix += "; requested WITH DEPTH upper bound is " +
                std::to_string(depth_spec->upper);
    }
    return cte_err(suffix);
  }
  RETURN_IF_FAIL(result.FinishSpill());
  RETURN_IF_FAIL(result.GetStatus());
  if (!body.OrderBy().empty()) {
    RETURN_IF_FAIL(ApplyOrderBy(context, body, &result, outer, inherited_ctes));
  }
  if (body.HasLimit() || body.Offset() > 0) {
    return LimitedRows(body, std::move(result), &context, outer,
                       &inherited_ctes);
  }
  return result;
}

namespace {

bool SourceReachesRows(TransactionContext& context, const SelectSource& source,
                       const CteMap& ctes, uint64_t min_rows) {
  if (const auto cte = ctes.find(source.table); cte != ctes.end()) {
    return cte->second != nullptr && cte->second->TotalRows() >= min_rows;
  }
  if (auto st = context.GetStats(source.table);
      st.HasValue() && st.Value()->Rows() >= min_rows) {
    return true;
  }
  auto tbl = context.GetTable(source.table);
  return tbl.HasValue() && tbl.Value()->BackingColumnarRowCount() >= min_rows;
}

bool BranchHasLargeDataScan(TransactionContext& context,
                            const SelectStatement& stmt, const CteMap& ctes) {
  for (const SelectSource& source : stmt.Sources()) {
    if (source.query ? BranchHasLargeDataScan(context, *source.query, ctes)
                     : SourceReachesRows(context, source, ctes, 65536)) {
      return true;
    }
  }
  return std::ranges::any_of(stmt.WithQueries(), [&](const auto& entry) {
    return entry.second != nullptr &&
           BranchHasLargeDataScan(context, *entry.second, ctes);
  });
}

bool BranchLooksNonTrivial(TransactionContext& context,
                           const SelectStatement& stmt, const CteMap& ctes) {
  if (stmt.Sources().size() > 1 || !stmt.UnionAll().empty() ||
      stmt.GetSetOperationTree() != nullptr || !stmt.WithQueries().empty() ||
      HasWindowFunctions(stmt) ||
      (stmt.WhereClause() && ContainsQuery(stmt.WhereClause()))) {
    return true;
  }
  return std::ranges::any_of(stmt.Sources(), [&](const SelectSource& source) {
    return source.query != nullptr ||
           SourceReachesRows(context, source, ctes, 256);
  });
}

constexpr auto kRuntimeSizeCounters = std::to_array<size_t ExecutionRuntime::*>(
    {&ExecutionRuntime::shared_exists_build_reuses,
     &ExecutionRuntime::correlated_index_builds,
     &ExecutionRuntime::prebuilt_exists_index_builds,
     &ExecutionRuntime::prebuilt_exists_index_rows,
     &ExecutionRuntime::prebuilt_exists_keys,
     &ExecutionRuntime::correlated_index_probes,
     &ExecutionRuntime::correlated_result_cache_hits,
     &ExecutionRuntime::uncorrelated_cache_hits,
     &ExecutionRuntime::uncorrelated_hash_builds,
     &ExecutionRuntime::uncorrelated_hash_probes,
     &ExecutionRuntime::exists_short_circuit_queries,
     &ExecutionRuntime::topn_finish_uses,
     &ExecutionRuntime::topn_finish_input_rows,
     &ExecutionRuntime::base_scan_cache_hits,
     &ExecutionRuntime::aggregate_input_rows,
     &ExecutionRuntime::aggregate_groups,
     &ExecutionRuntime::aggregate_updates,
     &ExecutionRuntime::partitioned_aggregate_merges,
     &ExecutionRuntime::partitioned_numeric_aggregations,
     &ExecutionRuntime::dictionary_aggregations,
     &ExecutionRuntime::dictionary_summary_aggregations,
     &ExecutionRuntime::dictionary_aggregate_rows,
     &ExecutionRuntime::partitioned_dictionary_aggregations,
     &ExecutionRuntime::typed_parallel_aggregations,
     &ExecutionRuntime::grouped_join_fusions,
     &ExecutionRuntime::pushed_group_rows,
     &ExecutionRuntime::pushed_group_joins,
     &ExecutionRuntime::transfer_seed_rows,
     &ExecutionRuntime::transfer_scan_tested,
     &ExecutionRuntime::transfer_scan_rejected,
     &ExecutionRuntime::streamed_grouped_joins,
     &ExecutionRuntime::selective_index_scans,
     &ExecutionRuntime::selective_index_rows,
     &ExecutionRuntime::search_index_scans,
     &ExecutionRuntime::search_index_candidates,
     &ExecutionRuntime::search_index_fallbacks,
     &ExecutionRuntime::search_index_postings,
     &ExecutionRuntime::relation_spills,
     &ExecutionRuntime::window_input_rows,
     &ExecutionRuntime::rank_bounds,
     &ExecutionRuntime::scan_rows,
     &ExecutionRuntime::scan_output_rows,
     &ExecutionRuntime::scan_values_decoded,
     &ExecutionRuntime::scan_values_available,
     &ExecutionRuntime::inner_hash_build_rows,
     &ExecutionRuntime::inner_hash_index_estimate_bytes,
     &ExecutionRuntime::inner_hash_left_builds,
     &ExecutionRuntime::inner_hash_spilled_probe_rows,
     &ExecutionRuntime::key_filter_scans,
     &ExecutionRuntime::key_filter_keys,
     &ExecutionRuntime::key_filter_rejected,
     &ExecutionRuntime::key_filter_null_rejected,
     &ExecutionRuntime::key_filter_minmax,
     &ExecutionRuntime::key_filter_bloom,
     &ExecutionRuntime::key_filter_bytes,
     &ExecutionRuntime::correlated_domain_filter_builds});

constexpr auto kRuntimeDoubleCounters =
    std::to_array<double ExecutionRuntime::*>(
        {&ExecutionRuntime::search_index_posting_ms,
         &ExecutionRuntime::search_index_fetch_ms, &ExecutionRuntime::scan_ms,
         &ExecutionRuntime::filter_ms, &ExecutionRuntime::join_ms,
         &ExecutionRuntime::project_ms, &ExecutionRuntime::sort_ms,
         &ExecutionRuntime::boundary_ms, &ExecutionRuntime::build_input_ms,
         &ExecutionRuntime::window_ms, &ExecutionRuntime::window_layout_ms,
         &ExecutionRuntime::deferred_materialize_ms,
         &ExecutionRuntime::aggregate_ms, &ExecutionRuntime::planning_ms,
         &ExecutionRuntime::join_estimate_ms});

void MergeWorkerRuntimeIntoParent(ExecutionRuntime& worker,
                                  ExecutionRuntime* parent) {
  if (parent == nullptr) {
    return;
  }
  const auto append_vec = [](auto& dst, auto& src) {
    dst.insert(dst.end(), std::make_move_iterator(src.begin()),
               std::make_move_iterator(src.end()));
  };
  append_vec(parent->retained_scan_stores, worker.retained_scan_stores);
  append_vec(parent->retained_statements, worker.retained_statements);
  for (auto& [k, arena] : worker.base_relation_arenas) {
    parent->base_relation_arenas.emplace(k, std::move(arena));
  }
  for (auto m : kRuntimeSizeCounters) {
    parent->*m += worker.*m;
  }
  for (auto m : kRuntimeDoubleCounters) {
    parent->*m += worker.*m;
  }
  parent->topn_finish_capacity =
      std::max(parent->topn_finish_capacity, worker.topn_finish_capacity);
  parent->empty_build_short_circuit |= worker.empty_build_short_circuit;
  parent->null_aware_anti_build_contains_null |=
      worker.null_aware_anti_build_contains_null;
}

bool BranchContainsForUpdate(const SelectStatement& stmt) {
  if (stmt.ForUpdate()) {
    return true;
  }
  const auto has_fu = [](const std::shared_ptr<SelectStatement>& s) {
    return s != nullptr && BranchContainsForUpdate(*s);
  };
  const auto& tree = stmt.GetSetOperationTree();
  return std::ranges::any_of(stmt.Sources(),
                             [&](const auto& s) { return has_fu(s.query); }) ||
         std::ranges::any_of(stmt.WithQueries(),
                             [&](const auto& e) { return has_fu(e.second); }) ||
         std::ranges::any_of(stmt.UnionAll(), has_fu) ||
         (tree != nullptr &&
          (has_fu(tree->first) || std::ranges::any_of(tree->branches, has_fu)));
}

Status FirstFailedStatus(std::span<const Status> statuses) {
  for (const Status& st : statuses) {
    if (!st.ok()) {
      return st;
    }
  }
  return Status::kSuccess;
}

Status TickTimeout(size_t& iter) {
  return (iter++ & 4095U) == 0 ? Transaction::CheckThreadStatementTimeout()
                               : Status(Status::kSuccess);
}

bool IsPlainBaseSource(const SelectSource& src, const CteMap& ctes) {
  return !src.query && !src.unnest && !src.sample && !ctes.contains(src.table);
}

std::string SourceQual(const SelectSource& src) {
  return src.alias.empty() ? src.table : src.alias;
}

bool AllInnerOrCross(const SelectStatement& stmt) {
  return std::ranges::all_of(stmt.Sources(), [](const SelectSource& s) {
    return s.join_type == JoinType::kInner || s.join_type == JoinType::kCross;
  });
}

bool IsSignedIntOrDate(const Column& col) {
  return !col.IsUnsigned() &&
         (col.Type() == ValueType::kInt64 || col.Type() == ValueType::kDate);
}

}  // namespace

StatusOr<std::optional<std::vector<Relation>>> TryExecuteBranchesParallel(
    TransactionContext& context,
    std::span<const SelectStatement* const> branches, const CteMap& ctes,
    bool columnar_output) {
  if (::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_PARALLEL_BRANCHES") ||
      branches.size() < 2) {
    return std::optional<std::vector<Relation>>{};
  }
  // Spilled CTE Relations are not thread-safe for concurrent ForEachRow scans
  // (const_cast FinishSpill / shared ifstream seek+read); fall back to serial.
  for (const auto& [cte_name, cte_rel] : ctes) {
    if (cte_rel != nullptr && cte_rel->HasSpill()) {
      return std::optional<std::vector<Relation>>{};
    }
  }
  const size_t avail = ParallelWorkerCount(256);
  if (avail < 2) {
    return std::optional<std::vector<Relation>>{};
  }
  size_t non_trivial = 0;
  for (const SelectStatement* branch : branches) {
    if (branch == nullptr || StatementContainsVolatileFunction(*branch) ||
        BranchContainsForUpdate(*branch) ||
        BranchHasLargeDataScan(context, *branch, ctes)) {
      return std::optional<std::vector<Relation>>{};
    }
    if (BranchLooksNonTrivial(context, *branch, ctes)) {
      ++non_trivial;
    }
  }
  if (non_trivial < 2) {
    return std::optional<std::vector<Relation>>{};
  }

  const size_t count = branches.size();
  const size_t team_size = std::min(count, avail);
  ExecutionRuntime* const parent_runtime = context.execution_runtime();
  ExecutionRuntime* const saved_raw_runtime = context.raw_execution_runtime();
  std::vector<ExecutionRuntime> worker_runtimes(count);
  if (parent_runtime != nullptr) {
    if (!parent_runtime->shared_base_cache) {
      parent_runtime->shared_base_cache =
          std::make_shared<SharedBaseRelationCache>();
    }
    for (auto& wr : worker_runtimes) {
      wr.root_statement = parent_runtime->root_statement;
      wr.reusable_base_relations = parent_runtime->reusable_base_relations;
      wr.reusable_projections = parent_runtime->reusable_projections;
      wr.grouping_rank_limit = parent_runtime->grouping_rank_limit;
      wr.shared_base_cache = parent_runtime->shared_base_cache;
    }
  }
  std::vector<std::optional<Relation>> results(count);
  std::vector<Status> statuses(count, Status::kSuccess);
  std::atomic<size_t> next_branch{0};
  std::atomic<size_t> active_workers{team_size};

  // Clear parent runtime visibility while parallel branch teams run so any
  // nested ParallelPool task without a thread-local override cannot race on
  // parent ExecutionRuntime maps. Only the outermost team (where saved_raw is
  // non-null) touches the shared TransactionContext::execution_runtime_ field,
  // strictly before launching workers and strictly after joining them; nested
  // parallel teams already see saved_raw == nullptr and use thread-local
  // ScopedRuntimeOverride exclusively, avoiding concurrent writes.
  struct ParentRuntimeReset {
    TransactionContext& ctx;
    ExecutionRuntime* saved_raw;
    ParentRuntimeReset(TransactionContext& c, ExecutionRuntime* s)
        : ctx(c), saved_raw(s) {
      if (saved_raw != nullptr) {
        ctx.set_execution_runtime(nullptr);
      }
    }
    ParentRuntimeReset(const ParentRuntimeReset&) = delete;
    ParentRuntimeReset& operator=(const ParentRuntimeReset&) = delete;
    ParentRuntimeReset(ParentRuntimeReset&&) = delete;
    ParentRuntimeReset& operator=(ParentRuntimeReset&&) = delete;
    ~ParentRuntimeReset() {
      if (saved_raw != nullptr) {
        ctx.set_execution_runtime(saved_raw);
      }
    }
  } reset_guard(context, saved_raw_runtime);
  TransactionContext::ScopedRuntimeOverride clear_caller_tls(context, nullptr);

  const int64_t statement_deadline_ns =
      Transaction::ThreadStatementDeadlineNs();
  const auto run_worker = [&]() {
    Transaction::ScopedThreadStatementDeadline deadline_guard(
        statement_deadline_ns);
    ScopedQueryParallelismBudget budget(&active_workers, avail);
    for (;;) {
      const size_t b = next_branch.fetch_add(1, std::memory_order_relaxed);
      if (b >= count) {
        break;
      }
      try {
        TransactionContext::ScopedRuntimeOverride rt_guard(context,
                                                           &worker_runtimes[b]);
        StatusOr<Relation> executed = ExecuteQuery(
            context, *branches[b], nullptr, ctes, nullptr, columnar_output);
        if (!executed.HasValue()) {
          statuses[b] = executed.GetStatus();
        } else {
          Relation rel = executed.MoveValue();
          rel.set_runtime(parent_runtime);
          results[b].emplace(std::move(rel));
        }
      } catch (const std::exception& error) {
        statuses[b] = StatusError(StatusCode::kRuntimeError, error.what());
      } catch (...) {
        statuses[b] =
            StatusError(StatusCode::kRuntimeError, "parallel branch failed");
      }
    }
    active_workers.fetch_sub(1, std::memory_order_acq_rel);
  };

  RETURN_IF_FAIL(RunParallelTasks(team_size, [&](size_t) { run_worker(); }));

  RETURN_IF_FAIL(FirstFailedStatus(statuses));
  std::vector<Relation> output;
  output.reserve(count);
  for (size_t b = 0; b < count; ++b) {
    MergeWorkerRuntimeIntoParent(worker_runtimes[b], parent_runtime);
    if (!results[b].has_value()) {
      return StatusError(StatusCode::kRuntimeError,
                         "missing parallel branch output");
    }
    // NOLINTNEXTLINE(bugprone-unchecked-optional-access) harness assumes
    // success
    output.push_back(
        std::move(*results[b]));  // NOLINT(bugprone-unchecked-optional-access)
  }
  return std::optional<std::vector<Relation>>(std::move(output));
}

namespace {

constexpr size_t kSetFoldBasePartitions = 32;
constexpr size_t kSetFoldValueDepthLimit = 64;

size_t SetFoldValueHash(const Value& value, size_t depth = 0) {
  if (value.IsNull()) {
    return 0x9e3779b97f4a7c15ULL;
  }
  if (depth >= kSetFoldValueDepthLimit) {
    return std::hash<Value>{}(value);
  }
  if (value.type == ValueType::kVarChar) {
    if (value.IsInterval()) {
      if (const auto parsed =
              IntervalValue::TryParse(value.value.varchar_value);
          parsed.HasValue()) {
        size_t seed = 0;
        for (const int64_t part : {parsed.Value().months, parsed.Value().days,
                                   parsed.Value().nanos}) {
          seed = HashCombine64(seed, std::hash<int64_t>{}(part));
        }
        return seed;
      }
      return std::hash<Value>{}(value);
    }
    return HashFoldedForCollation(value.value.varchar_value);
  }
  if (value.type == ValueType::kArray) {
    size_t seed =
        std::hash<Value>{}(Value::Array({}, value.ArrayElementSqlType()));
    for (const Value& element : value.ArrayElements()) {
      seed = HashCombine64(seed, SetFoldValueHash(element, depth + 1));
    }
    return seed;
  }
  if (value.type == ValueType::kStruct) {
    size_t seed = 0x517cc1b727220a95ULL ^ value.StructFields().size();
    for (const auto& [name, field] : value.StructFields()) {
      (void)name;
      seed = HashCombine64(seed, SetFoldValueHash(field, depth + 1));
    }
    return seed;
  }
  return std::hash<Value>{}(value);
}

bool SetFoldValueEqual(const Value& left, const Value& right,
                       size_t depth = 0) {
  if (left.IsNull() || right.IsNull()) {
    return left.IsNull() && right.IsNull();
  }
  if (depth >= kSetFoldValueDepthLimit) {
    return CompareForOrderBy(left, right) == 0;
  }
  if (left.type == ValueType::kStruct && right.type == ValueType::kStruct) {
    const auto& lf = left.StructFields();
    const auto& rf = right.StructFields();
    if (lf.size() != rf.size()) {
      return false;
    }
    for (size_t i = 0; i < lf.size(); ++i) {
      if (!SetFoldValueEqual(lf[i].second, rf[i].second, depth + 1)) {
        return false;
      }
    }
    return true;
  }
  if (left.type == ValueType::kArray && right.type == ValueType::kArray) {
    if (Value::Array({}, left.ArrayElementSqlType()) !=
        Value::Array({}, right.ArrayElementSqlType())) {
      return false;
    }
    const auto& le = left.ArrayElements();
    const auto& re = right.ArrayElements();
    if (le.size() != re.size()) {
      return false;
    }
    for (size_t i = 0; i < le.size(); ++i) {
      if (!SetFoldValueEqual(le[i], re[i], depth + 1)) {
        return false;
      }
    }
    return true;
  }
  return EqualUnderCollation(left, right);
}

uint64_t SetFoldRowHash(const Row& row) {
  size_t seed = row.values_.size();
  for (const Value& value : row.values_) {
    seed = HashCombine64(seed, SetFoldValueHash(value));
  }
  return seed;
}

bool SetFoldRowEqual(const Row& left, const Row& right) {
  if (left.values_.size() != right.values_.size()) {
    return false;
  }
  for (size_t i = 0; i < left.values_.size(); ++i) {
    if (left.values_[i].type != right.values_[i].type ||
        !SetFoldValueEqual(left.values_[i], right.values_[i])) {
      return false;
    }
  }
  return true;
}

struct SetFoldRowRef {
  SetFoldRowRef(const Row* r, uint64_t h) : row(r), hash(h) {}
  const Row* row{nullptr};
  uint64_t hash{0};
};

struct SetFoldRowRefHash {
  size_t operator()(const SetFoldRowRef& ref) const { return ref.hash; }
};

struct SetFoldRowRefEqual {
  bool operator()(const SetFoldRowRef& a, const SetFoldRowRef& b) const {
    return a.hash == b.hash && SetFoldRowEqual(*a.row, *b.row);
  }
};

using SetFoldRefSet =
    std::unordered_set<SetFoldRowRef, SetFoldRowRefHash, SetFoldRowRefEqual>;
using SetFoldRefMap = std::unordered_map<SetFoldRowRef, size_t,
                                         SetFoldRowRefHash, SetFoldRowRefEqual>;

StatusOr<ValueType> CommonSetFoldType(ValueType left, ValueType right) {
  if (left == ValueType::kNull) {
    return right;
  }
  if (right == ValueType::kNull || left == right) {
    return left;
  }
  if ((left == ValueType::kInt64 && right == ValueType::kDouble) ||
      (left == ValueType::kDouble && right == ValueType::kInt64)) {
    return ValueType::kDouble;
  }
  if ((left == ValueType::kDate && right == ValueType::kVarChar) ||
      (right == ValueType::kDate && left == ValueType::kVarChar)) {
    return ValueType::kDate;
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "set operation inputs have incompatible types");
}

Status CoerceSetFoldRow(Row& row, std::span<const ValueType> common_types) {
  for (size_t col = 0; col < row.values_.size(); ++col) {
    Value& value = row.values_[col];
    if (value.IsNull() || value.type == common_types[col]) {
      continue;
    }
    bool bad_date = false;
    if (Status st = TryCoerceCell(value, common_types[col], false, &bad_date);
        !st.ok()) {
      return bad_date ? st
                      : StatusError(StatusCode::kInvalidArgument,
                                    "set operation value cannot be coerced to "
                                    "common type");
    }
  }
  return Status::kSuccess;
}

Status ReduceSetPartitionRows(std::vector<std::vector<Row>>& sources,
                              SetOperationKind op, std::vector<Row>* out) {
  if (sources.empty()) {
    return Status::kSuccess;
  }
  size_t iter = 0;
  const auto tick = [&]() { return TickTimeout(iter); };
  if (op == SetOperationKind::kUnionAll) {
    for (auto& src : sources) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      out->insert(out->end(), std::make_move_iterator(src.begin()),
                  std::make_move_iterator(src.end()));
    }
    return Status::kSuccess;
  }
  if (op == SetOperationKind::kUnion) {
    SetFoldRefSet seen;
    for (const auto& src : sources) {
      for (const Row& row : src) {
        RETURN_IF_FAIL(tick());
        if (seen.insert(SetFoldRowRef{&row, SetFoldRowHash(row)}).second) {
          out->push_back(row);
        }
      }
    }
    return Status::kSuccess;
  }
  if (sources[0].empty()) {
    return Status::kSuccess;
  }
  const bool intersect = (op == SetOperationKind::kIntersect ||
                          op == SetOperationKind::kIntersectAll);
  const bool all = (op == SetOperationKind::kIntersectAll ||
                    op == SetOperationKind::kExceptAll);
  SetFoldRefMap ref_counts;
  if (intersect) {
    for (const Row& row : sources[0]) {
      RETURN_IF_FAIL(tick());
      ++ref_counts[SetFoldRowRef{&row, SetFoldRowHash(row)}];
    }
    for (size_t s = 1; s < sources.size() && !ref_counts.empty(); ++s) {
      if (sources[s].empty()) {
        return Status::kSuccess;
      }
      SetFoldRefMap cur;
      for (const Row& row : sources[s]) {
        RETURN_IF_FAIL(tick());
        const SetFoldRowRef ref{&row, SetFoldRowHash(row)};
        if (ref_counts.contains(ref)) {
          ++cur[ref];
        }
      }
      for (auto it = ref_counts.begin(); it != ref_counts.end();) {
        RETURN_IF_FAIL(tick());
        const auto found = cur.find(it->first);
        if (found == cur.end()) {
          it = ref_counts.erase(it);
        } else {
          it->second = std::min(it->second, found->second);
          ++it;
        }
      }
    }
  } else {
    for (size_t s = 1; s < sources.size(); ++s) {
      for (const Row& row : sources[s]) {
        RETURN_IF_FAIL(tick());
        ++ref_counts[SetFoldRowRef{&row, SetFoldRowHash(row)}];
      }
    }
  }
  SetFoldRefSet emitted;
  std::vector<size_t> picks;
  for (size_t i = 0; i < sources[0].size(); ++i) {
    RETURN_IF_FAIL(tick());
    const SetFoldRowRef ref{&sources[0][i], SetFoldRowHash(sources[0][i])};
    const auto found = ref_counts.find(ref);
    if (intersect) {
      if (found == ref_counts.end() || found->second == 0 ||
          (!all && !emitted.insert(ref).second)) {
        continue;
      }
      --found->second;
    } else {
      if (found != ref_counts.end() && found->second != 0) {
        if (all && --found->second == 0) {
          ref_counts.erase(found);
        }
        continue;
      }
      if (!all && !emitted.insert(ref).second) {
        continue;
      }
    }
    picks.push_back(i);
  }
  for (size_t i : picks) {
    out->push_back(std::move(sources[0][i]));
  }
  return Status::kSuccess;
}

template <typename Fn>
Status ForEachSpillRowTimed(SpillFile& file, Fn&& fn) {
  Status err = Status::kSuccess;
  size_t iter = 0;
  RETURN_IF_FAIL(file.ForEachRow([&](Row& row) {
    if (!err.ok()) {
      return;
    }
    err = TickTimeout(iter);
    if (err.ok()) {
      err = fn(row);
    }
  }));
  return err;
}

template <typename Container>
Status EmitRowsTimed(Container&& rows, Relation& result) {
  size_t iter = 0;
  for (Row& row : rows) {
    RETURN_IF_FAIL(TickTimeout(iter));
    result.AddRow(std::move(row));
  }
  return result.GetStatus();
}

std::vector<std::vector<SpillFile>> MakeSpillGrid(size_t count,
                                                  size_t partitions) {
  std::vector<std::vector<SpillFile>> grid(count);
  for (auto& src : grid) {
    src.resize(partitions);
  }
  return grid;
}

Status FoldSetRelations(std::span<Relation*> inputs, SetOperationKind operation,
                        Relation& result) {
  if (inputs.empty()) {
    return Status::kInvalidArgument;
  }
  try {
    result.schema = inputs.front()->schema;
    size_t total_rows = 0;
    for (Relation* in : inputs) {
      RETURN_IF_FAIL(in->FinishSpill());
      total_rows += in->TotalRows();
    }
    size_t partitions = kSetFoldBasePartitions;
    while (partitions < 512 && total_rows / partitions > 200000) {
      partitions *= 2;
    }
    std::optional<size_t> width;
    std::vector<ValueType> common_types;
    bool needs_coercion = false;
    const auto observe = [&](const Row& row) -> Status {
      if (!width) {
        width = row.values_.size();
        common_types.assign(*width, ValueType::kNull);
      }
      if (row.values_.size() != *width) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "set operation inputs must have the same column count");
      }
      for (size_t c = 0; c < *width; ++c) {
        ASSIGN_OR_RETURN(
            ValueType, common,
            CommonSetFoldType(common_types[c], row.values_[c].type));
        needs_coercion |= common_types[c] != ValueType::kNull &&
                          !row.values_[c].IsNull() &&
                          common_types[c] != row.values_[c].type;
        common_types[c] = common;
      }
      return Status::kSuccess;
    };
    const size_t count = inputs.size();
    std::vector<std::vector<Row>> rows(count);
    std::vector<std::vector<SpillFile>> spills;
    QueryMemoryCharge charge;
    bool spilling = false;
    const auto begin_spill = [&]() -> Status {
      spilling = true;
      spills = MakeSpillGrid(count, partitions);
      size_t iter = 0;
      for (size_t s = 0; s < count; ++s) {
        for (const Row& row : rows[s]) {
          RETURN_IF_FAIL(TickTimeout(iter));
          RETURN_IF_FAIL(
              spills[s][SetFoldRowHash(row) % partitions].Append(row));
        }
        std::vector<Row>{}.swap(rows[s]);
      }
      charge.ReleaseAll();
      return Status::kSuccess;
    };
    if (std::ranges::any_of(inputs,
                            [](const auto* in) { return in->HasSpill(); })) {
      RETURN_IF_FAIL(begin_spill());
    }
    size_t ingest_iter = 0;
    for (size_t s = 0; s < count; ++s) {
      Status cb_err = Status::kSuccess;
      RETURN_IF_FAIL(inputs[s]->ForEachRow([&](const Row& row) {
        if (!cb_err.ok()) {
          return;
        }
        cb_err = TickTimeout(ingest_iter);
        if (cb_err.ok()) {
          cb_err = observe(row);
        }
        if (cb_err.ok() && !spilling && !charge.TryAdd(EstimateRowBytes(row))) {
          cb_err = begin_spill();
        }
        if (!cb_err.ok()) {
          return;
        }
        if (spilling) {
          cb_err = spills[s][SetFoldRowHash(row) % partitions].Append(row);
        } else {
          rows[s].push_back(row);
        }
      }));
      RETURN_IF_FAIL(cb_err);
      inputs[s]->ResetContents();
    }
    if (!spilling) {
      if (needs_coercion && width) {
        for (auto& src : rows) {
          for (Row& row : src) {
            RETURN_IF_FAIL(CoerceSetFoldRow(row, common_types));
          }
        }
      }
      if (operation != SetOperationKind::kUnionAll && total_rows >= 16384) {
        constexpr size_t kShards = 64;
        const size_t workers = ParallelWorkerCount(total_rows / 4096);
        std::vector<std::vector<std::vector<Row>>> sharded(
            kShards, std::vector<std::vector<Row>>(count));
        for (size_t s = 0; s < count; ++s) {
          for (Row& row : rows[s]) {
            sharded[SetFoldRowHash(row) % kShards][s].push_back(std::move(row));
          }
          std::vector<Row>{}.swap(rows[s]);
        }
        std::vector<std::vector<Row>> shard_outs(kShards);
        std::vector<Status> errs(workers, Status::kSuccess);
        RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
          for (size_t sh = w; sh < kShards && errs[w] == Status::kSuccess;
               sh += workers) {
            errs[w] =
                ReduceSetPartitionRows(sharded[sh], operation, &shard_outs[sh]);
            sharded[sh].clear();
          }
        }));
        RETURN_IF_FAIL(FirstFailedStatus(errs));
        for (auto& part : shard_outs) {
          RETURN_IF_FAIL(EmitRowsTimed(part, result));
          std::vector<Row>{}.swap(part);
        }
      } else {
        std::vector<Row> out_rows;
        RETURN_IF_FAIL(ReduceSetPartitionRows(rows, operation, &out_rows));
        RETURN_IF_FAIL(EmitRowsTimed(out_rows, result));
      }
      RETURN_IF_FAIL(result.FinishSpill());
      return result.GetStatus();
    }
    const auto finish_all = [&](auto& files) -> Status {
      for (auto& src : files) {
        for (SpillFile& part : src) {
          RETURN_IF_FAIL(part.FinishWriting());
        }
      }
      return Status::kSuccess;
    };
    RETURN_IF_FAIL(finish_all(spills));
    if (needs_coercion && width) {
      auto normalized = MakeSpillGrid(count, partitions);
      for (size_t s = 0; s < count; ++s) {
        for (SpillFile& raw : spills[s]) {
          RETURN_IF_FAIL(ForEachSpillRowTimed(raw, [&](Row& row) -> Status {
            if (row.values_.size() != *width) {
              return StatusError(
                  StatusCode::kInvalidArgument,
                  "set operation inputs must have the same column count");
            }
            RETURN_IF_FAIL(CoerceSetFoldRow(row, common_types));
            return normalized[s][SetFoldRowHash(row) % partitions].Append(row);
          }));
        }
      }
      spills = std::move(normalized);
      RETURN_IF_FAIL(finish_all(spills));
    }
    if (operation == SetOperationKind::kUnion) {
      size_t max_part_rows = 0;
      for (size_t p = 0; p < partitions; ++p) {
        size_t n = 0;
        for (const auto& src : spills) {
          n += src[p].Count();
        }
        max_part_rows = std::max(max_part_rows, n);
      }
      const size_t row_bytes =
          sizeof(Row) + 64 + (width.value_or(0) * sizeof(Value));
      size_t workers = ParallelWorkerCount(partitions);
      const size_t rem = QueryMemoryBudget::Global().Remaining();
      while (workers > 1 && max_part_rows > rem / workers / row_bytes) {
        workers /= 2;
      }
      std::vector<Relation> shards;
      shards.reserve(workers);
      for (size_t w = 0; w < workers; ++w) {
        shards.emplace_back(result.runtime());
      }
      std::vector<Status> statuses(workers, Status::kSuccess);
      RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
        Relation& shard = shards[w];
        for (size_t p = partitions * w / workers;
             p < partitions * (w + 1) / workers; ++p) {
          std::deque<Row> keys;
          SetFoldRefSet seen;
          for (auto& src : spills) {
            SpillFile file = std::move(src[p]);
            statuses[w] = ForEachSpillRowTimed(file, [&](Row& row) {
              const uint64_t h = SetFoldRowHash(row);
              if (!seen.contains(SetFoldRowRef{&row, h})) {
                keys.push_back(std::move(row));
                seen.insert(SetFoldRowRef{&keys.back(), h});
              }
              return Status::kSuccess;
            });
            if (statuses[w] != Status::kSuccess) {
              return;
            }
          }
          seen.clear();
          statuses[w] = EmitRowsTimed(keys, shard);
          if (statuses[w] != Status::kSuccess) {
            return;
          }
          if (!shard.HasSpill() && !shard.rows.empty()) {
            shard.EnsureSpill();
          }
          statuses[w] = shard.GetStatus();
          if (statuses[w] != Status::kSuccess) {
            return;
          }
        }
        statuses[w] = shard.FinishSpill();
      }));
      RETURN_IF_FAIL(FirstFailedStatus(statuses));
      RETURN_IF_FAIL(Relation::MergeShardsInto(shards, &result));
      return result.FinishSpill();
    }
    for (size_t p = 0; p < partitions; ++p) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      std::vector<std::vector<Row>> part_rows(count);
      for (size_t s = 0; s < count; ++s) {
        SpillFile file = std::move(spills[s][p]);
        part_rows[s].reserve(file.Count());
        RETURN_IF_FAIL(ForEachSpillRowTimed(file, [&](Row& row) {
          part_rows[s].push_back(std::move(row));
          return Status::kSuccess;
        }));
      }
      std::vector<Row> part_out;
      RETURN_IF_FAIL(ReduceSetPartitionRows(part_rows, operation, &part_out));
      RETURN_IF_FAIL(EmitRowsTimed(part_out, result));
    }
    RETURN_IF_FAIL(result.FinishSpill());
    return result.GetStatus();
  } catch (const std::bad_alloc&) {
    return Status::kMemoryLimitExceeded;
  } catch (const std::exception& e) {
    return StatusError(StatusCode::kRuntimeError, e.what());
  }
}

StatusOr<Relation> ApplySetPair(Relation left, Relation right,
                                SetOperationKind operation,
                                TransactionContext& context) {
  if (operation == SetOperationKind::kUnionAll &&
      TryConcatenateColumnarUnionAll(left, right)) {
    return left;
  }
  if (operation != SetOperationKind::kUnionAll &&
      TryColumnarSetOperation(left, right, operation)) {
    return left;
  }
  RETURN_IF_FAIL(left.EnsureRowsMaterialized());
  RETURN_IF_FAIL(right.EnsureRowsMaterialized());
  if ((operation == SetOperationKind::kUnionAll ||
       operation == SetOperationKind::kUnion) &&
      NormalizeMovableSetInputs(left, right)) {
    auto charge = operation == SetOperationKind::kUnion
                      ? ResidentSetCharge(left, right)
                      : std::nullopt;
    if (operation == SetOperationKind::kUnionAll || charge) {
      RETURN_IF_FAIL(left.GetStatus());
      RETURN_IF_FAIL(right.GetStatus());
      left.MergeInMemoryShard(std::move(right));
      right = Relation(context.execution_runtime());
      if (operation == SetOperationKind::kUnion && !left.HasSpill()) {
        RETURN_IF_FAIL(DistinctResidentRows(left));
      }
      RETURN_IF_FAIL(left.FinishSpill());
      RETURN_IF_FAIL(left.GetStatus());
      if (operation == SetOperationKind::kUnionAll || !left.HasSpill()) {
        return left;
      }
    }
  }
  if (operation != SetOperationKind::kUnionAll &&
      operation != SetOperationKind::kUnion &&
      NormalizeMovableSetInputs(left, right)) {
    if (auto charge = ResidentSetCharge(left, right)) {
      RETURN_IF_FAIL(left.GetStatus());
      RETURN_IF_FAIL(right.GetStatus());
      RETURN_IF_FAIL(ReduceResidentRows(left, right, operation));
      return left;
    }
  }
  Relation folded(context.execution_runtime());
  std::array inputs{&left, &right};
  RETURN_IF_FAIL(FoldSetRelations(inputs, operation, folded));
  return folded;
}

template <typename ApplyPairFn>
StatusOr<Relation> FoldLowPrecedenceSetTerms(
    std::vector<Relation>& terms, std::span<const SetOperationKind> low_ops,
    ApplyPairFn&& apply_pair) {
  Relation combined = std::move(terms.front());
  size_t j = 1;
  while (j < terms.size()) {
    if (low_ops[j - 1] == SetOperationKind::kUnion && j + 1 < terms.size() &&
        low_ops[j] == SetOperationKind::kUnion) {
      size_t run_end = j + 1;
      while (run_end + 1 < terms.size() &&
             low_ops[run_end] == SetOperationKind::kUnion) {
        ++run_end;
      }
      std::vector<Relation*> batch;
      batch.reserve(1 + (run_end - j + 1));
      batch.push_back(&combined);
      for (size_t k = j; k <= run_end; ++k) {
        batch.push_back(&terms[k]);
      }
      if (TryColumnarMultiUnion(batch)) {
        j = run_end + 1;
        continue;
      }
      if (std::ranges::any_of(batch,
                              [](const auto* t) { return t->HasSpill(); })) {
        // Partition the entire UNION DISTINCT chain once, without writing
        // or reading an intermediate union for each additional branch.
        Relation folded(combined.runtime());
        RETURN_IF_FAIL(
            FoldSetRelations(batch, SetOperationKind::kUnion, folded));
        combined = std::move(folded);
        j = run_end + 1;
        continue;
      }
    }
    ASSIGN_OR_RETURN(
        Relation, folded_pair,
        (apply_pair(std::move(combined), std::move(terms[j]), low_ops[j - 1])));
    combined = std::move(folded_pair);
    ++j;
  }
  return combined;
}

uint64_t EstimateBranchMaxScanRows(TransactionContext& context,
                                   const SelectStatement& stmt,
                                   const CteMap& ctes) {
  uint64_t best = 0;
  for (const SelectSource& source : stmt.Sources()) {
    if (source.query) {
      best = std::max(best,
                      EstimateBranchMaxScanRows(context, *source.query, ctes));
      continue;
    }
    if (const auto cte = ctes.find(source.table);
        cte != ctes.end() && cte->second != nullptr) {
      best = std::max<uint64_t>(best, cte->second->TotalRows());
      continue;
    }
    if (auto st = context.GetStats(source.table); st.HasValue()) {
      best = std::max<uint64_t>(best, st.Value()->Rows());
      continue;
    }
    if (auto tbl = context.GetTable(source.table); tbl.HasValue()) {
      best = std::max<uint64_t>(best, tbl.Value()->BackingColumnarRowCount());
    }
  }
  return best;
}

// Lean proof: lean/TinylambOpt/PredicateAndRelationalLowering.lean
// (prebuilt_exists_outer_domain_filter_sound)
std::shared_ptr<SelectStatement> TryRestrictGroupedCteByPeerEquijoinDomain(
    const SelectStatement& consumer, const std::string& name,
    const SelectStatement& active_body, const CteMap& ctes) {
  if (!consumer.UnionAll().empty() || consumer.GetSetOperationTree() ||
      consumer.HasDistinctOn() || consumer.Sources().size() < 2 ||
      StatementContainsVolatileFunction(consumer) ||
      active_body.GroupBy().empty() || active_body.IsGroupAll() ||
      active_body.HasDistinctOn() || active_body.HasLimit() ||
      active_body.Offset() != 0 || !active_body.UnionAll().empty() ||
      active_body.GetSetOperationTree() || HasWindowFunctions(active_body) ||
      StatementContainsVolatileFunction(active_body)) {
    return nullptr;
  }
  for (const auto& [other_name, unused] : consumer.WithQueries()) {
    (void)unused;
    if (other_name == name) {
      continue;
    }
    std::unordered_set<std::string> refs;
    CollectCteBodyOuterRefs(consumer, other_name, &refs);
    if (refs.contains(name)) {
      return nullptr;
    }
  }
  if (ContainsQuery(consumer.WhereClause()) ||
      ContainsQuery(consumer.Having()) || ContainsQuery(consumer.Qualify()) ||
      std::ranges::any_of(consumer.SelectList(), [](const auto& it) {
        return ContainsQuery(it.expression);
      })) {
    return nullptr;
  }
  std::optional<size_t> my_src_idx;
  for (size_t si = 0; si < consumer.Sources().size(); ++si) {
    const SelectSource& src = consumer.Sources()[si];
    const bool inner_like = (si == 0 || src.join_type == JoinType::kInner ||
                             src.join_type == JoinType::kCross) &&
                            !src.unnest && !src.sample && !src.is_lateral &&
                            !src.from_nested_join &&
                            src.using_columns.empty() &&
                            !ContainsQuery(src.join_condition);
    if (!inner_like) {
      return nullptr;
    }
    if (!src.query && IdentifierEquals(src.table, name)) {
      if (my_src_idx.has_value()) {
        return nullptr;
      }
      my_src_idx = si;
    }
  }
  if (!my_src_idx.has_value()) {
    return nullptr;
  }

  std::vector<Expression> all_conjuncts =
      SplitConjuncts(consumer.WhereClause());
  for (size_t si = 1; si < consumer.Sources().size(); ++si) {
    if (consumer.Sources()[si].join_condition) {
      for (Expression& c :
           SplitConjuncts(consumer.Sources()[si].join_condition)) {
        all_conjuncts.push_back(std::move(c));
      }
    }
  }

  auto resolve_consumer_source =
      [&](const ColumnName& col) -> std::optional<size_t> {
    if (col.schema.empty()) {
      return std::nullopt;
    }
    for (size_t si = 0; si < consumer.Sources().size(); ++si) {
      if (IdentifierEquals(col.schema, SourceQual(consumer.Sources()[si]))) {
        return si;
      }
    }
    return std::nullopt;
  };

  const Relation* best_peer_rel = nullptr;
  size_t best_peer_slot = 0;
  size_t best_my_key_idx = 0;

  for (const Expression& conj : all_conjuncts) {
    if (!conj || conj->Type() != TypeTag::kBinaryExp) {
      continue;
    }
    const BinaryExpression& bin = conj->AsBinaryExpression();
    if (bin.Op() != BinaryOperation::kEquals || !bin.Left() || !bin.Right() ||
        bin.Left()->Type() != TypeTag::kColumnValue ||
        bin.Right()->Type() != TypeTag::kColumnValue) {
      continue;
    }
    ColumnName lhs = bin.Left()->AsColumnValue().GetColumnName();
    ColumnName rhs = bin.Right()->AsColumnValue().GetColumnName();
    auto s_lhs = resolve_consumer_source(lhs);
    auto s_rhs = resolve_consumer_source(rhs);
    if (!s_lhs.has_value() || !s_rhs.has_value() || *s_lhs == *s_rhs) {
      continue;
    }
    if (*s_rhs == *my_src_idx) {
      std::swap(s_lhs, s_rhs);
      std::swap(lhs, rhs);
    } else if (*s_lhs != *my_src_idx) {
      continue;
    }
    const SelectSource& peer_src = consumer.Sources()[*s_rhs];
    const ColumnName& my_col = lhs;
    const ColumnName& peer_col = rhs;
    if (peer_src.query) {
      continue;
    }
    const auto peer_it = ctes.find(peer_src.table);
    if (peer_it == ctes.end() || peer_it->second == nullptr ||
        peer_it->second->HasSpill() || peer_it->second->TotalRows() > 4500) {
      continue;
    }
    const Relation& peer_rel = *peer_it->second;
    std::optional<size_t> peer_slot =
        LocalColumnOffset(peer_rel.schema, ColumnName("", peer_col.name));
    if (!peer_slot.has_value() || *peer_slot >= peer_rel.schema.ColumnCount()) {
      continue;
    }
    const Column& pcol_meta = peer_rel.schema.GetColumn(*peer_slot);
    if (pcol_meta.IsUnsigned() || pcol_meta.IsInterval() ||
        (pcol_meta.Type() != ValueType::kInt64 &&
         pcol_meta.Type() != ValueType::kDate &&
         pcol_meta.Type() != ValueType::kVarChar)) {
      continue;
    }
    std::optional<size_t> my_key_idx;
    for (size_t ki = 0; ki < active_body.SelectList().size(); ++ki) {
      if (IdentifierEquals(ProjectionName(active_body.SelectList()[ki], ki),
                           my_col.name)) {
        if (my_key_idx.has_value()) {
          my_key_idx.reset();
          break;
        }
        my_key_idx = ki;
      }
    }
    if (!my_key_idx.has_value()) {
      continue;
    }
    const Expression& key_expr =
        active_body.SelectList()[*my_key_idx].expression;
    if (!key_expr || key_expr->Type() != TypeTag::kColumnValue) {
      continue;
    }
    const bool is_group_col =
        std::ranges::any_of(active_body.GroupBy(), [&](const Expression& g) {
          return g && g->Type() == TypeTag::kColumnValue &&
                 g->ToString() == key_expr->ToString();
        });
    if (!is_group_col) {
      continue;
    }
    if (best_peer_rel == nullptr ||
        peer_rel.TotalRows() < best_peer_rel->TotalRows()) {
      best_peer_rel = &peer_rel;
      best_peer_slot = *peer_slot;
      best_my_key_idx = *my_key_idx;
    }
  }

  if (best_peer_rel == nullptr) {
    return nullptr;
  }

  const auto visit_peer_cells = [&](ValueType expected,
                                    auto&& handle_value) -> bool {
    if (best_peer_rel->columnar != nullptr) {
      for (const ColumnarChunk& ch : best_peer_rel->columnar->chunks) {
        if (best_peer_slot >= ch.columns.size()) {
          return false;
        }
        const ColumnarColumn& cc = ch.columns[best_peer_slot];
        if (cc.is_uniform &&
            cc.encoding != ColumnarColumn::Encoding::kGathered &&
            cc.type != ValueType::kNull &&
            (cc.type != expected ||
             (expected == ValueType::kVarChar ? cc.is_interval
                                              : cc.is_unsigned))) {
          return false;
        }
        for (size_t r = 0; r < ch.rows; ++r) {
          const Value v = cc.ValueAt(r);
          if (!v.IsNull() && !handle_value(v)) {
            return false;
          }
        }
      }
    } else {
      for (const Row& row : best_peer_rel->InMemoryRows()) {
        if (best_peer_slot < row.Size() && !row[best_peer_slot].IsNull() &&
            !handle_value(row[best_peer_slot])) {
          return false;
        }
      }
    }
    return true;
  };
  const ValueType pvt = best_peer_rel->schema.GetColumn(best_peer_slot).Type();
  std::vector<Expression> in_items;
  if (pvt == ValueType::kVarChar) {
    std::unordered_set<std::string> seen;
    seen.reserve(best_peer_rel->TotalRows());
    if (!visit_peer_cells(ValueType::kVarChar, [&](const Value& v) {
          if (v.type != ValueType::kVarChar || v.Collation() != 0 ||
              !PlainStringComparable(v.AsStringView())) {
            return false;
          }
          const std::string_view sv = v.AsStringView();
          if (seen.emplace(sv).second) {
            in_items.push_back(
                std::make_shared<ConstantValue>(Value(std::string(sv))));
          }
          return true;
        })) {
      return nullptr;
    }
  } else {
    FlatIntKeyMap<uint8_t> seen;
    seen.Reserve(best_peer_rel->TotalRows());
    if (!visit_peer_cells(pvt, [&](const Value& v) {
          if (v.type != pvt || v.IsUnsigned() || v.Collation() != 0) {
            return false;
          }
          const int64_t iv = v.value.int_value;
          bool emplaced = false;
          uint8_t* slot = seen.TryEmplace(iv, &emplaced);
          if (emplaced) {
            *slot = 1;
            Value c = (pvt == ValueType::kDate)
                          ? Value::DateFromDays(static_cast<int32_t>(iv))
                          : Value(iv);
            in_items.push_back(std::make_shared<ConstantValue>(std::move(c)));
          }
          return true;
        })) {
      return nullptr;
    }
  }

  const Expression& key_expr =
      active_body.SelectList()[best_my_key_idx].expression;
  Expression domain_pred;
  if (in_items.empty()) {
    domain_pred = std::make_shared<BinaryExpression>(
        std::make_shared<ConstantValue>(Value(int64_t{0})),
        BinaryOperation::kEquals,
        std::make_shared<ConstantValue>(Value(int64_t{1})));
  } else if (in_items.size() == 1) {
    domain_pred = std::make_shared<BinaryExpression>(
        key_expr, BinaryOperation::kEquals, std::move(in_items[0]));
  } else {
    domain_pred = std::make_shared<InExpression>(key_expr, std::move(in_items));
  }

  auto rewritten = std::make_shared<SelectStatement>(active_body);
  std::vector<Expression> where_conj = SplitConjuncts(rewritten->WhereClause());
  where_conj.push_back(std::move(domain_pred));
  rewritten->SetWhereClause(CombineConjuncts(where_conj));
  return rewritten;
}

Status ValidateGroupedColumnExistence(
    const SelectStatement& statement, const Expression& having_expr,
    const std::vector<Expression>& resolved_order_expressions,
    const Schema& input_schema) {
  std::unordered_set<std::string> lambda_params;
  const auto column_exists = [&](const ColumnName& col,
                                 bool allow_select_alias) -> bool {
    if (col.name.empty() || col.name == "*" ||
        LocalColumnOffset(input_schema, col).has_value()) {
      return true;
    }
    if (!col.schema.empty()) {
      const size_t dot = col.schema.find('.');
      const std::string lead =
          dot == std::string::npos ? col.schema : col.schema.substr(0, dot);
      if (LocalColumnOffset(input_schema, ColumnName("", lead)).has_value()) {
        return true;
      }
      return dot != std::string::npos &&
             LocalColumnOffset(input_schema,
                               ColumnName(lead, col.schema.substr(dot + 1)))
                 .has_value();
    }
    if (lambda_params.contains(AsciiToLower(col.name))) {
      return true;
    }
    if (allow_select_alias &&
        std::ranges::any_of(statement.SelectList(),
                            [&](const NamedExpression& proj) {
                              return !proj.name.empty() && proj.expression &&
                                     IdentifierEquals(proj.name, col.name);
                            })) {
      return true;
    }
    if (std::ranges::any_of(statement.Sources(), [&](const SelectSource& src) {
          return ContainsIdentifier(src.using_columns, col.name) ||
                 (!src.alias.empty() &&
                  IdentifierEquals(src.alias, col.name)) ||
                 (!src.table.empty() && IdentifierEquals(src.table, col.name));
        })) {
      return true;
    }
    for (size_t i = 0; i < input_schema.ColumnCount(); ++i) {
      if (IdentifierEquals(input_schema.GetColumn(i).Name().schema, col.name)) {
        return true;
      }
    }
    return false;
  };
  const std::function<Status(const Expression&, bool)> validate =
      [&](const Expression& expr, bool allow_select_alias) -> Status {
    if (!expr) {
      return Status::kSuccess;
    }
    if (expr->Type() == TypeTag::kQueryExp) {
      return validate(expr->AsQueryExpression().Test(), allow_select_alias);
    }
    if (expr->Type() == TypeTag::kLambdaExp) {
      const auto& lam = expr->AsLambdaExpression();
      std::vector<std::string> inserted;
      for (const std::string& p : lam.Parameters()) {
        std::string lower = AsciiToLower(p);
        if (lambda_params.insert(lower).second) {
          inserted.push_back(std::move(lower));
        }
      }
      const Status st = validate(lam.Body(), allow_select_alias);
      for (const std::string& p : inserted) {
        lambda_params.erase(p);
      }
      return st;
    }
    if (expr->Type() == TypeTag::kAggregateExp) {
      const auto& agg = expr->AsAggregateExpression();
      for (const Expression& e : {agg.Child(), agg.SecondaryArg(),
                                  agg.HavingCondition(), agg.WhereFilter()}) {
        RETURN_IF_FAIL(validate(e, false));
      }
      for (const Expression& extra : agg.ExtraArgs()) {
        RETURN_IF_FAIL(validate(extra, false));
      }
      for (const auto& term : agg.InnerOrderBy()) {
        RETURN_IF_FAIL(validate(term.expression, false));
      }
      return Status::kSuccess;
    }
    if (expr->Type() == TypeTag::kWindowFunctionExp) {
      const auto& w = expr->AsWindowFunctionCallExpression();
      for (const Expression& arg : w.args) {
        RETURN_IF_FAIL(validate(arg, allow_select_alias));
      }
      RETURN_IF_FAIL(validate(w.where_filter, false));
      for (const auto& term : w.inner_order_by) {
        RETURN_IF_FAIL(validate(term.expression, false));
      }
      for (const Expression& p : w.partition_by) {
        RETURN_IF_FAIL(validate(p, allow_select_alias));
      }
      for (const auto& term : w.order_by) {
        RETURN_IF_FAIL(validate(term.expression, allow_select_alias));
      }
      RETURN_IF_FAIL(validate(w.frame_start.offset, allow_select_alias));
      return validate(w.frame_end.offset, allow_select_alias);
    }
    if (expr->Type() == TypeTag::kColumnValue) {
      const ColumnName& col = expr->AsColumnValue().GetColumnName();
      if (!column_exists(col, allow_select_alias)) {
        const std::string display =
            col.schema.empty() ? col.name : (col.schema + "." + col.name);
        return StatusError(StatusCode::kInvalidArgument,
                           "column " + display + " not found");
      }
      return Status::kSuccess;
    }
    for (const Expression& child : ExpressionChildren(expr)) {
      RETURN_IF_FAIL(validate(child, allow_select_alias));
    }
    return Status::kSuccess;
  };
  for (const Expression& g : statement.GroupBy()) {
    RETURN_IF_FAIL(validate(g, true));
  }
  for (const NamedExpression& proj : statement.SelectList()) {
    RETURN_IF_FAIL(validate(proj.expression, false));
  }
  RETURN_IF_FAIL(validate(having_expr, true));
  RETURN_IF_FAIL(validate(statement.Qualify(), true));
  for (const Expression& order_expression : resolved_order_expressions) {
    RETURN_IF_FAIL(validate(order_expression, true));
  }
  return Status::kSuccess;
}

std::shared_ptr<SelectStatement> RestrictCteBody(
    TransactionContext& context, const SelectStatement& statement,
    const std::string& name, const CteMap& ctes, bool push_join_domains) {
  auto restricted = PushSingleUseCtePredicates(context, statement, name);
  if (!restricted) {
    restricted = PushSharedGroupedCtePredicates(context, statement, name);
  }
  if (!restricted && push_join_domains) {
    restricted = PushGroupedCteJoinDomains(context, statement, name, ctes);
  }
  if (!restricted) {
    restricted = GroupPresenceOnlyCte(statement, name, &context);
  }
  if (restricted && context.execution_runtime() != nullptr) {
    context.execution_runtime()->retained_statements.push_back(restricted);
  }
  return restricted;
}

StatusOr<Relation> ApplyByNameAlignment(const Schema& target_schema,
                                        Relation branch,
                                        TransactionContext& context) {
  std::vector<std::string> target_names;
  target_names.reserve(target_schema.ColumnCount());
  for (size_t c = 0; c < target_schema.ColumnCount(); ++c) {
    target_names.push_back(target_schema.GetColumn(c).Name().name);
  }
  ASSIGN_OR_RETURN(
      std::vector<size_t>, alignment,
      ResolveNameAlignment(target_names, branch.schema, /*strict=*/true,
                           "BY NAME set operation"));
  RETURN_IF_FAIL(branch.FinishSpill());
  RETURN_IF_FAIL(branch.EnsureRowsMaterialized());
  std::vector<Column> aligned_cols;
  aligned_cols.reserve(alignment.size());
  for (const size_t idx : alignment) {
    aligned_cols.push_back(branch.schema.GetColumn(static_cast<slot_t>(idx)));
  }
  Relation aligned(context.execution_runtime());
  aligned.schema = Schema(branch.schema.Name(), std::move(aligned_cols));
  RETURN_IF_FAIL(branch.ForEachRow([&](const Row& r) {
    std::vector<Value> reordered;
    reordered.reserve(alignment.size());
    for (const size_t idx : alignment) {
      reordered.push_back(r[idx]);
    }
    aligned.AddRow(Row(std::move(reordered)));
  }));
  RETURN_IF_FAIL(aligned.FinishSpill());
  RETURN_IF_FAIL(aligned.GetStatus());
  return aligned;
}

template <typename GetTermFn, typename MatchAtFn, typename KindAtFn>
StatusOr<Relation> FoldSetOperationBranches(
    TransactionContext& context, Relation first_term, size_t branch_count,
    GetTermFn&& get_term, MatchAtFn&& match_at, KindAtFn&& kind_at) {
  const auto apply_pair = [&](Relation left, Relation right,
                              SetOperationKind op) -> StatusOr<Relation> {
    return ApplySetPair(std::move(left), std::move(right), op, context);
  };
  std::vector<Relation> terms;
  terms.push_back(std::move(first_term));
  std::vector<SetOperationKind> low_ops;
  for (size_t i = 0; i < branch_count; ++i) {
    ASSIGN_OR_RETURN(Relation, branch, get_term(i));
    const SetOperationMatch match = match_at(i);
    if (match.corresponding || !match.columns.empty()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "CORRESPONDING/ON set operation match is not "
                         "supported in relational execution");
    }
    const SetOperationKind op = kind_at(i);
    const bool intersects = op == SetOperationKind::kIntersect ||
                            op == SetOperationKind::kIntersectAll;
    if (match.by_name) {
      const Schema& target_schema =
          intersects ? terms.back().schema : terms.front().schema;
      ASSIGN_OR_RETURN(
          Relation, aligned,
          ApplyByNameAlignment(target_schema, std::move(branch), context));
      branch = std::move(aligned);
    }
    if (intersects) {
      ASSIGN_OR_RETURN(
          Relation, folded_pair,
          (apply_pair(std::move(terms.back()), std::move(branch), op)));
      terms.back() = std::move(folded_pair);
    } else {
      low_ops.push_back(op);
      terms.push_back(std::move(branch));
    }
  }
  return FoldLowPrecedenceSetTerms(terms, low_ops, apply_pair);
}

StatusOr<Relation> FinalizeQueryOutput(Relation rel, bool columnar_output) {
  RETURN_IF_FAIL(rel.FinishSpill());
  RETURN_IF_FAIL(rel.GetStatus());
  if (!columnar_output && rel.HasColumnarOnly()) {
    RETURN_IF_FAIL(rel.EnsureRowsMaterialized());
  }
  return rel;
}

StatusOr<Relation> FinishCombinedSetResult(TransactionContext& context,
                                           const SelectStatement& statement,
                                           const Scope* outer,
                                           const CteMap& ctes,
                                           Relation combined,
                                           bool columnar_output) {
  RETURN_IF_FAIL(combined.FinishSpill());
  RETURN_IF_FAIL(combined.GetStatus());
  if (!statement.OrderBy().empty()) {
    RETURN_IF_FAIL(ApplyOrderBy(context, statement, &combined, outer, ctes));
  }
  ASSIGN_OR_RETURN(
      Relation, limited,
      (LimitedRows(statement, std::move(combined), &context, outer, &ctes)));
  if (!columnar_output && limited.HasColumnarOnly()) {
    RETURN_IF_FAIL(limited.EnsureRowsMaterialized());
  }
  return limited;
}

std::optional<uint64_t> HashIntTuple(const ColumnarChunk& ch, size_t r,
                                     std::span<const size_t> slots) noexcept {
  uint64_t h = 0xcbf29ce484222325ULL;
  for (size_t s : slots) {
    if (s >= ch.columns.size() || !ch.columns[s].is_uniform) {
      return std::nullopt;
    }
    const ColumnarColumn& col = ch.columns[s];
    uint64_t v = 0;
    if (col.has_null && col.IsNull(r)) {
      v = 0x5555aaaa5555aaaaULL;
    } else if (col.type == ValueType::kInt64 || col.type == ValueType::kDate) {
      v = static_cast<uint64_t>(col.IntAt(r));
    } else {
      return std::nullopt;
    }
    h = (h * 0x100000001b3ULL) ^ SplitMix64(v);
  }
  return h;
}

// Project surviving dimension attributes from `seed` back to dimension PKs as a
// sound runtime-filter superset for `next_stmt`'s large fact scan.
std::optional<ExecutionRuntime::ScopedExtraTableRf> BuildIntersectSemiRf(
    TransactionContext& context, const CteMap& ctes, const Relation& seed,
    const SelectStatement& next_stmt) {
  if (!seed.HasColumnarOnly() || seed.columnar == nullptr ||
      seed.TotalRows() == 0 || seed.TotalRows() > 250000 ||
      next_stmt.Sources().size() < 2 || !next_stmt.WhereClause() ||
      !AllInnerOrCross(next_stmt)) {
    return std::nullopt;
  }
  if (std::ranges::any_of(next_stmt.SelectList(), [](const auto& item) {
        return item.expression &&
               item.expression->Type() == TypeTag::kColumnValue &&
               item.expression->AsColumnValue().GetColumnName().name == "*";
      })) {
    return std::nullopt;
  }
  struct FactRef {
    std::string table;
    std::string alias;
    std::string fk_col;
    slot_t dim_pk{0};
  };
  const auto match_base_fact =
      [&](const SelectSource& src,
          const ColumnName& cn) -> std::optional<FactRef> {
    if (!IsPlainBaseSource(src, ctes)) {
      return std::nullopt;
    }
    std::string qual = SourceQual(src);
    if (!cn.schema.empty() && cn.schema != qual) {
      return std::nullopt;
    }
    auto st = context.GetStats(src.table);
    auto tbl = context.GetTable(src.table);
    if (!st.HasValue() || !tbl.HasValue() || st.Value()->Rows() < 1000000 ||
        !LocalColumnOffset(tbl.Value()->GetSchema(), ColumnName("", cn.name))
             .has_value()) {
      return std::nullopt;
    }
    return FactRef{.table = src.table,
                   .alias = std::move(qual),
                   .fk_col = cn.name,
                   .dim_pk = 0};
  };
  const auto& sources = next_stmt.Sources();
  for (size_t di = 0; di < sources.size(); ++di) {
    const auto& dsrc = sources[di];
    if (!IsPlainBaseSource(dsrc, ctes)) {
      continue;
    }
    auto dstats = context.GetStats(dsrc.table);
    auto dtbl = context.GetTable(dsrc.table);
    if (!dstats.HasValue() || !dtbl.HasValue() || dstats.Value()->Rows() == 0 ||
        dstats.Value()->Rows() > 2000000) {
      continue;
    }
    const Schema& dschema = dtbl.Value()->GetSchema();
    const Schema qdschema = QualifySchema(dschema, SourceQual(dsrc));
    std::vector<size_t> seed_slots;
    std::vector<slot_t> dim_cols;
    for (size_t oi = 0; oi < next_stmt.SelectList().size(); ++oi) {
      const Expression& ex = next_stmt.SelectList()[oi].expression;
      if (!ex || ex->Type() != TypeTag::kColumnValue) {
        continue;
      }
      const auto off =
          LocalColumnOffset(qdschema, ex->AsColumnValue().GetColumnName());
      if (!off.has_value()) {
        continue;
      }
      const ValueType vt = dschema.GetColumn(static_cast<size_t>(*off)).Type();
      if ((vt != ValueType::kInt64 && vt != ValueType::kDate) ||
          oi >= seed.schema.ColumnCount() ||
          seed.schema.GetColumn(oi).Type() != vt) {
        seed_slots.clear();
        break;
      }
      seed_slots.push_back(oi);
      dim_cols.push_back(*off);
    }
    if (seed_slots.empty()) {
      continue;
    }
    std::optional<FactRef> fact;
    for (const Expression& conj : SplitConjuncts(next_stmt.WhereClause())) {
      if (!conj || conj->Type() != TypeTag::kBinaryExp || fact.has_value()) {
        continue;
      }
      const auto& bin = conj->AsBinaryExpression();
      if (bin.Op() != BinaryOperation::kEquals || !bin.Left() || !bin.Right() ||
          bin.Left()->Type() != TypeTag::kColumnValue ||
          bin.Right()->Type() != TypeTag::kColumnValue) {
        continue;
      }
      const ColumnName& ln = bin.Left()->AsColumnValue().GetColumnName();
      const ColumnName& rn = bin.Right()->AsColumnValue().GetColumnName();
      const auto loff = LocalColumnOffset(qdschema, ln);
      const auto roff = LocalColumnOffset(qdschema, rn);
      if (loff.has_value() == roff.has_value()) {
        continue;
      }
      const slot_t dslot = loff.has_value() ? *loff : *roff;
      const ColumnName& other_cn = loff.has_value() ? rn : ln;
      if (!IsSignedIntOrDate(dschema.GetColumn(static_cast<size_t>(dslot)))) {
        continue;
      }
      for (size_t fi = 0; fi < sources.size() && !fact.has_value(); ++fi) {
        if (fi == di) {
          continue;
        }
        const auto& fsrc = sources[fi];
        if (!other_cn.schema.empty() && other_cn.schema != SourceQual(fsrc)) {
          continue;
        }
        if (auto direct = match_base_fact(fsrc, other_cn)) {
          fact = std::move(direct);
        } else if (fsrc.query && AllInnerOrCross(*fsrc.query)) {
          const SelectStatement& sub = *fsrc.query;
          for (const auto& sitem : sub.SelectList()) {
            if (fact.has_value() || sitem.name != other_cn.name ||
                !sitem.expression ||
                sitem.expression->Type() != TypeTag::kColumnValue) {
              continue;
            }
            const ColumnName& inner_cn =
                sitem.expression->AsColumnValue().GetColumnName();
            for (const auto& isrc : sub.Sources()) {
              if (auto nested = match_base_fact(isrc, inner_cn)) {
                fact = std::move(nested);
                break;
              }
            }
          }
        }
      }
      if (fact.has_value()) {
        fact->dim_pk = dslot;
      }
    }
    if (!fact.has_value()) {
      continue;
    }
    FlatIntSet seed_hashes;
    seed_hashes.Reserve(seed.TotalRows());
    bool seed_ok = true;
    for (const ColumnarChunk& ch : seed.columnar->chunks) {
      for (size_t r = 0; r < ch.rows; ++r) {
        auto h = HashIntTuple(ch, r, seed_slots);
        if (!h.has_value()) {
          seed_ok = false;
          break;
        }
        seed_hashes.Insert(std::bit_cast<int64_t>(*h));
      }
      if (!seed_ok) {
        break;
      }
    }
    if (!seed_ok || seed_hashes.Empty()) {
      continue;
    }
    std::vector<slot_t> dproj = dim_cols;
    dproj.push_back(fact->dim_pk);
    std::ranges::sort(dproj);
    dproj.erase(std::ranges::unique(dproj).begin(), dproj.end());
    auto pos_of = [&](slot_t s) {
      return static_cast<size_t>(
          std::distance(dproj.begin(), std::ranges::lower_bound(dproj, s)));
    };
    const size_t pk_pos = pos_of(fact->dim_pk);
    std::vector<size_t> attr_pos;
    attr_pos.reserve(dim_cols.size());
    for (slot_t dc : dim_cols) {
      attr_pos.push_back(pos_of(dc));
    }
    StatusOr<Relation> drel_or =
        LoadSource(context, dsrc, nullptr, ctes, &dproj, nullptr, nullptr,
                   nullptr, /*columnar_output=*/true);
    if (!drel_or.HasValue() || !drel_or.Value().GetStatus().ok() ||
        !drel_or.Value().HasColumnarOnly() ||
        drel_or.Value().columnar == nullptr) {
      continue;
    }
    const Relation& drel = drel_or.Value();
    const size_t d_nchunks = drel.columnar->chunks.size();
    const size_t d_workers =
        drel.TotalRows() >= 32768
            ? ParallelWorkerCount(std::max<size_t>(1, d_nchunks))
            : 1;
    std::vector<std::vector<int64_t>> worker_pks(d_workers);
    std::atomic<bool> scan_failed{false};
    auto scan_worker = [&](size_t w) {
      const size_t cbegin = (d_nchunks * w) / d_workers;
      const size_t cend = (d_nchunks * (w + 1)) / d_workers;
      auto& out_pks = worker_pks[w];
      for (size_t ci = cbegin; ci < cend; ++ci) {
        if (scan_failed.load(std::memory_order_relaxed)) {
          return;
        }
        const ColumnarChunk& ch = drel.columnar->chunks[ci];
        if (pk_pos >= ch.columns.size() || !ch.columns[pk_pos].is_uniform) {
          scan_failed.store(true, std::memory_order_relaxed);
          return;
        }
        const ColumnarColumn& pkc = ch.columns[pk_pos];
        for (size_t r = 0; r < ch.rows; ++r) {
          if (pkc.has_null && pkc.IsNull(r)) {
            continue;
          }
          auto h = HashIntTuple(ch, r, attr_pos);
          if (!h.has_value()) {
            scan_failed.store(true, std::memory_order_relaxed);
            return;
          }
          if (seed_hashes.Contains(std::bit_cast<int64_t>(*h))) {
            out_pks.push_back(pkc.IntAt(r));
          }
        }
      }
    };
    if (d_workers > 1 && !RunParallelTasks(d_workers, scan_worker).ok()) {
      continue;
    }
    if (d_workers == 1) {
      scan_worker(0);
    }
    if (scan_failed.load(std::memory_order_relaxed)) {
      continue;
    }
    size_t matched_pks = 0;
    for (const auto& vp : worker_pks) {
      matched_pks += vp.size();
    }
    if (matched_pks == 0 || matched_pks * 10 > drel.TotalRows() * 7) {
      continue;
    }
    RuntimeFilterBuilder rfb;
    for (const auto& vp : worker_pks) {
      for (int64_t pk : vp) {
        rfb.Observe(pk);
      }
    }
    if (auto grp = rfb.Build(false)) {
      return ExecutionRuntime::ScopedExtraTableRf{
          .table_name = std::move(fact->table),
          .source_alias = std::move(fact->alias),
          .column_name = std::move(fact->fk_col),
          .group = std::move(grp),
      };
    }
  }
  return std::nullopt;
}

StatusOr<Relation> ExecuteIntersectDistinctFast(
    TransactionContext& context, const CteMap& ctes,
    const std::vector<const SelectStatement*>& ptrs) {
  std::function<size_t(const SelectStatement&)> max_base_rows =
      [&](const SelectStatement& s) -> size_t {
    size_t best = 0;
    for (const auto& src : s.Sources()) {
      if (src.query) {
        best = std::max(best, max_base_rows(*src.query));
      } else if (IsPlainBaseSource(src, ctes)) {
        if (auto st = context.GetStats(src.table); st.HasValue()) {
          best = std::max(best, st.Value()->Rows());
        }
      }
    }
    return best;
  };
  std::vector<size_t> order(ptrs.size());
  std::vector<size_t> branch_sizes(ptrs.size(), 0);
  for (size_t i = 0; i < ptrs.size(); ++i) {
    order[i] = i;
    branch_sizes[i] = max_base_rows(*ptrs[i]);
  }
  std::stable_sort(order.begin(), order.end(), [&](size_t a, size_t b) {
    return branch_sizes[a] < branch_sizes[b];
  });
  ASSIGN_OR_RETURN(
      Relation, combined,
      (ExecuteQuery(context, *ptrs[order[0]], nullptr, ctes, nullptr, true)));
  std::vector<ColumnName> head_names;
  for (size_t oi = 1; oi < order.size(); ++oi) {
    const SelectStatement& next_stmt = *ptrs[order[oi]];
    auto semi_rf = BuildIntersectSemiRf(context, ctes, combined, next_stmt);
    struct ScopedRfPop {  // NOLINT(cppcoreguidelines-special-member-functions)
      ExecutionRuntime* r{nullptr};
      ~ScopedRfPop() {
        if (r != nullptr) {
          r->scoped_extra_table_rfs.pop_back();
        }
      }
    } pop_guard;
    if (semi_rf.has_value() && context.execution_runtime() != nullptr) {
      pop_guard.r = context.execution_runtime();
      pop_guard.r->scoped_extra_table_rfs.push_back(std::move(*semi_rf));
    }
    ASSIGN_OR_RETURN(
        Relation, branch,
        (ExecuteQuery(context, next_stmt, nullptr, ctes, nullptr, true)));
    RETURN_IF_FAIL(combined.GetStatus());
    RETURN_IF_FAIL(branch.GetStatus());
    if (branch.schema.ColumnCount() != combined.schema.ColumnCount()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "INTERSECT input column counts differ");
    }
    if (order[oi] == 0) {
      head_names.reserve(branch.schema.ColumnCount());
      for (size_t c = 0; c < branch.schema.ColumnCount(); ++c) {
        head_names.push_back(branch.schema.GetColumn(c).Name());
      }
    }
    ASSIGN_OR_RETURN(Relation, folded,
                     (ApplySetPair(std::move(combined), std::move(branch),
                                   SetOperationKind::kIntersect, context)));
    combined = std::move(folded);
  }
  if (order[0] != 0) {
    if (head_names.size() != combined.schema.ColumnCount()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "INTERSECT result column counts differ");
    }
    std::vector<Column> renamed;
    renamed.reserve(head_names.size());
    for (size_t c = 0; c < head_names.size(); ++c) {
      Column col = combined.schema.GetColumn(c);
      col.Name() = std::move(head_names[c]);
      renamed.push_back(std::move(col));
    }
    combined.schema = Schema("", std::move(renamed));
  }
  return combined;
}

Expression BindSelectListAggregates(const SelectStatement& stmt,
                                    const Expression& expr) {
  if (!expr) {
    return expr;
  }
  return ReplaceSubExpressions(
      expr, [&stmt](const Expression& node) -> std::optional<Expression> {
        if (!node || node->Type() != TypeTag::kAggregateExp) {
          return std::nullopt;
        }
        const std::string needle = node->ToString();
        for (const NamedExpression& item : stmt.SelectList()) {
          if (item.expression &&
              item.expression->Type() == TypeTag::kAggregateExp &&
              item.expression->ToString() == needle) {
            return item.expression;
          }
        }
        return std::nullopt;
      });
}

void RecordScanCounters(ExecutionRuntime* rt, const Schema& table_schema,
                        const Schema& scan_schema) {
  if (rt != nullptr) {
    ++rt->scan_rows;
    rt->scan_values_available += table_schema.ColumnCount();
    rt->scan_values_decoded += scan_schema.ColumnCount();
  }
}

Iterator BeginProjectedScan(Table& table, Transaction& txn,
                            const std::vector<slot_t>& projection,
                            const std::vector<IntegerPeekCompare>* peek_ptr) {
  if (peek_ptr != nullptr) {
    return projection.empty() ? table.BeginFullScan(txn, peek_ptr)
                              : table.BeginFullScan(txn, projection, peek_ptr);
  }
  return projection.empty() ? table.BeginFullScan(txn)
                            : table.BeginFullScan(txn, projection);
}

StatusOr<std::shared_ptr<Relation>> EnsureReusableBaseCache(
    TransactionContext& context, Table& table, const std::string& table_name,
    const std::vector<slot_t>& projection, const Schema& table_schema,
    const Schema& scan_schema) {
  ExecutionRuntime* rt = context.execution_runtime();
  const std::string cache_key = BaseRelationCacheKey(
      table_name, projection.empty() ? nullptr : &projection);
  if (auto cached = rt->base_relations.find(cache_key);
      cached != rt->base_relations.end()) {
    ++rt->base_scan_cache_hits;
    MaterializeCacheRowsIfNeeded(cache_key, cached->second.get(), rt);
    return cached->second;
  }
  Relation cache_rel(rt);
  cache_rel.schema = scan_schema;
  std::shared_ptr<BaseRelationArena> arena;
  if (!::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_AGG_ARENA") &&
      scan_schema.ColumnCount() > 0) {
    bool all_fixed = true;
    for (slot_t i = 0; i < scan_schema.ColumnCount(); ++i) {
      if (!IsSignedIntOrDate(scan_schema.GetColumn(i))) {
        all_fixed = false;
        break;
      }
    }
    if (all_fixed) {
      arena = std::make_shared<BaseRelationArena>();
      arena->stride = scan_schema.ColumnCount();
      arena->null_bits.resize(arena->stride);
    }
  }
  std::vector<int64_t> cell_buf;
  std::vector<uint8_t> null_buf;
  if (arena != nullptr) {
    cell_buf.resize(arena->stride);
    null_buf.resize(arena->stride);
  }
  Iterator it = BeginProjectedScan(table, context.txn_, projection, nullptr);
  while (it.IsValid()) {
    Row& row = *it;
    RETURN_IF_FAIL(it.GetStatus());
    RecordScanCounters(rt, table_schema, scan_schema);
    if (arena != nullptr) {
      if (row.values_.size() != arena->stride) {
        arena.reset();
      } else {
        for (size_t c = 0; c < arena->stride; ++c) {
          const Value& v = row.values_[c];
          cell_buf[c] = v.value.int_value;
          null_buf[c] = v.IsNull() ? 1 : 0;
        }
        arena->AppendRun(cell_buf.data(), null_buf.data(), 1);
      }
    }
    cache_rel.AddRow(std::move(row));
    ++it;
  }
  RETURN_IF_FAIL(it.GetStatus());
  RETURN_IF_FAIL(cache_rel.FinishSpill());
  cache_rel.FreezeSharedRows();
  auto rel_ptr = std::make_shared<Relation>(std::move(cache_rel));
  rt->base_relations.emplace(cache_key, rel_ptr);
  if (arena != nullptr && arena->rows == rel_ptr->InMemoryRows().size()) {
    rt->base_relation_arenas.emplace(cache_key, std::move(arena));
  }
  return rel_ptr;
}

StatusOr<Relation> ExecuteStreamAggregate(TransactionContext& context,
                                          const SelectStatement& statement,
                                          const CteMap& ctes) {
  const SelectSource& source = statement.Sources()[0];
  ExecutionRuntime* rt = context.execution_runtime();
  const bool reusable =
      rt != nullptr && rt->reusable_base_relations.contains(source.table);
  StatusOr<std::shared_ptr<Table>> table = context.GetTable(source.table);
  if (!table.HasValue()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "table " + source.table + " not found");
  }
  const Schema& table_schema = table.Value()->GetSchema();
  const std::string qualifier = SourceQual(source);
  const Schema qualified_table_schema =
      qualifier.empty() ? table_schema : QualifySchema(table_schema, qualifier);
  std::shared_ptr<SelectStatement> resolved =
      ResolveGroupingAliases(statement, qualified_table_schema);
  const SelectStatement& stmt = resolved != nullptr ? *resolved : statement;
  std::vector<slot_t> projection =
      RequiredColumns(stmt, qualified_table_schema);
  if (const auto* shared = ReusableProjection(context, source.table)) {
    ::tinylamb::ReserveGeometric(projection, shared->size());
    projection.insert(projection.end(), shared->begin(), shared->end());
    std::ranges::sort(projection);
    projection.erase(std::ranges::unique(projection).begin(), projection.end());
  }
  const Schema scan_schema = projection.empty()
                                 ? Schema("", std::vector<Column>{})
                                 : ProjectSchema(table_schema, projection);
  const Schema qualified_schema =
      qualifier.empty() ? scan_schema : QualifySchema(scan_schema, qualifier);
  std::vector<Expression> scan_predicates = SplitConjuncts(stmt.WhereClause());

  Expression having_expr = InlineHavingAliases(statement, qualified_schema);
  if (having_expr && ContainsQuery(having_expr)) {
    auto folded =
        FoldRowIndependentSubqueries(context, {having_expr}, nullptr, ctes);
    if (folded.size() == 1) {
      having_expr = std::move(folded[0]);
    }
  }
  Expression having_residual = having_expr;
  if (having_expr && !stmt.IsGroupAll() && !stmt.GroupBy().empty()) {
    std::vector<Expression> lifted;
    std::vector<Expression> residual;
    for (const Expression& conj : SplitConjuncts(having_expr)) {
      if (IsKeyOnlyHavingConjunct(conj, stmt)) {
        lifted.push_back(conj);
      } else {
        residual.push_back(conj);
      }
    }
    if (!lifted.empty()) {
      ::tinylamb::ReserveGeometric(scan_predicates, lifted.size());
      scan_predicates.insert(scan_predicates.end(), lifted.begin(),
                             lifted.end());
      having_residual =
          residual.empty() ? Expression{} : CombineConjuncts(residual);
    }
  }
  CompiledScanFilter scan_filter =
      CompileScanFilter(scan_predicates, qualified_schema);
  having_residual = BindSelectListAggregates(stmt, having_residual);

  std::vector<const AggregateExpression*> aggregates;
  std::unordered_set<const AggregateExpression*> seen_aggs;
  for (const NamedExpression& item : stmt.SelectList()) {
    CollectAggregates(item.expression, &aggregates, &seen_aggs);
  }
  CollectAggregates(having_residual, &aggregates, &seen_aggs);
  std::vector<Expression> resolved_order_keys;
  resolved_order_keys.reserve(stmt.OrderBy().size());
  for (const auto& term : stmt.OrderBy()) {
    Expression expr = term.expression;
    if (expr && expr->Type() == TypeTag::kColumnValue) {
      const ColumnName& name = expr->AsColumnValue().GetColumnName();
      if (name.schema.empty()) {
        for (const NamedExpression& item : stmt.SelectList()) {
          if (!item.name.empty() && IdentifierEquals(item.name, name.name)) {
            expr = item.expression;
            break;
          }
        }
      }
    }
    expr = BindSelectListAggregates(stmt, expr);
    CollectAggregates(expr, &aggregates, &seen_aggs);
    resolved_order_keys.push_back(std::move(expr));
  }
  RETURN_IF_FAIL(ValidateGroupedColumnExistence(
      stmt, having_expr, resolved_order_keys, qualified_table_schema));
  RETURN_IF_FAIL(ValidateGroupedColumns(stmt, having_expr, resolved_order_keys,
                                        qualified_table_schema));

  struct GroupState {
    Row representative;
    size_t accumulator_offset{0};
  };
  std::deque<AggregateAccumulator> aggregate_states;
  std::vector<GroupState> groups;
  GroupKeyMap offsets;
  relational_detail::FlatIntKeyMap<size_t> int_offsets;
  std::vector<std::optional<slot_t>> group_offsets;
  group_offsets.reserve(stmt.GroupBy().size());
  bool group_keys_are_columns = true;
  for (const Expression& key : stmt.GroupBy()) {
    std::optional<slot_t> off;
    if (key->Type() == TypeTag::kColumnValue) {
      off = LocalColumnOffset(qualified_schema,
                              key->AsColumnValue().GetColumnName());
    }
    group_keys_are_columns &= off.has_value();
    group_offsets.push_back(off);
  }
  bool single_int_key = false;
  slot_t int_key_col = 0;
  ValueType int_key_type = ValueType::kNull;
  if (group_keys_are_columns && group_offsets.size() == 1 &&
      *group_offsets[0] < qualified_schema.ColumnCount()) {
    const ValueType kt = qualified_schema.GetColumn(*group_offsets[0]).Type();
    if (kt == ValueType::kInt64 || kt == ValueType::kDate) {
      single_int_key = true;
      int_key_col = *group_offsets[0];
      int_key_type = kt;
    }
  }
  std::vector<std::optional<slot_t>> agg_child_offsets;
  std::vector<bool> is_count_star;
  agg_child_offsets.reserve(aggregates.size());
  is_count_star.reserve(aggregates.size());
  for (const AggregateExpression* agg : aggregates) {
    const bool cs = IsCountStar(*agg);
    is_count_star.push_back(cs);
    if (!cs && agg->Child()->Type() == TypeTag::kColumnValue) {
      agg_child_offsets.emplace_back(LocalColumnOffset(
          qualified_schema, agg->Child()->AsColumnValue().GetColumnName()));
    } else {
      agg_child_offsets.emplace_back(std::nullopt);
    }
  }

  std::vector<Value> key_values;
  key_values.reserve(stmt.GroupBy().size());
  auto find_or_insert_key = [&](size_t* group_index, bool* inserted) {
    if (auto found = offsets.find(key_values); found != offsets.end()) {
      *group_index = found->second;
    } else {
      *inserted = true;
      offsets.emplace(Row(key_values), *group_index);
    }
  };
  auto accumulate_row = [&](const Row& row) -> Status {
    if (rt != nullptr) {
      ++rt->scan_output_rows;
    }
    Scope scope{.row = &row, .schema = &qualified_schema};
    size_t group_index = groups.size();
    bool inserted = false;
    if (single_int_key) {
      const Value& kv = row[int_key_col];
      if (!kv.IsNull() && kv.type == int_key_type &&
          (!kv.IsUnsigned() || kv.value.int_value >= 0)) {
        size_t* slot = int_offsets.TryEmplace(kv.value.int_value, &inserted);
        if (inserted) {
          *slot = groups.size();
        }
        group_index = *slot;
      } else {
        key_values.clear();
        key_values.push_back(CanonicalDistinctValue(kv));
        find_or_insert_key(&group_index, &inserted);
      }
    } else {
      key_values.clear();
      if (group_keys_are_columns) {
        for (const auto& off : group_offsets) {
          key_values.push_back(CanonicalDistinctValue(row[*off]));
        }
      } else {
        for (const Expression& key : stmt.GroupBy()) {
          ASSIGN_OR_RETURN(Value, kv,
                           TryEvaluate(key, scope, nullptr, context, ctes));
          key_values.push_back(CanonicalDistinctValue(kv));
        }
      }
      find_or_insert_key(&group_index, &inserted);
    }
    if (inserted) {
      const size_t acc_off = aggregate_states.size();
      for (const AggregateExpression* agg : aggregates) {
        aggregate_states.emplace_back(agg, &qualified_schema);
      }
      groups.push_back(
          GroupState{.representative = row, .accumulator_offset = acc_off});
    }
    const size_t base_off = groups[group_index].accumulator_offset;
    for (size_t i = 0; i < aggregates.size(); ++i) {
      AggregateAccumulator& acc = aggregate_states[base_off + i];
      const AggregateExpression& agg = *aggregates[i];
      if (agg.WhereFilter()) {
        ASSIGN_OR_RETURN(
            Value, passes,
            TryEvaluate(agg.WhereFilter(), scope, nullptr, context, ctes));
        if (!Truthy(passes)) {
          continue;
        }
      }
      if (is_count_star[i]) {
        RETURN_IF_FAIL(acc.Add(Value(1)));
      } else if (agg_child_offsets[i] && !agg.NeedsGroupContext() &&
                 agg.Having() == AggregateHavingModifier::kNone) {
        RETURN_IF_FAIL(acc.Add(row[*agg_child_offsets[i]]));
      } else {
        AggregateInput in;
        ASSIGN_OR_RETURN(
            Value, arg,
            TryEvaluate(agg.Child(), scope, nullptr, context, ctes));
        in.value = std::move(arg);
        if (agg.Having() != AggregateHavingModifier::kNone &&
            agg.HavingCondition()) {
          ASSIGN_OR_RETURN(Value, cond,
                           TryEvaluate(agg.HavingCondition(), scope, nullptr,
                                       context, ctes));
          in.condition = std::move(cond);
        }
        for (const auto& term : agg.InnerOrderBy()) {
          ASSIGN_OR_RETURN(
              Value, ok,
              TryEvaluate(term.expression, scope, nullptr, context, ctes));
          in.order_keys.push_back(std::move(ok));
        }
        if (agg.GetType() == AggregationType::kStringAgg &&
            agg.SecondaryArg()) {
          ASSIGN_OR_RETURN(
              Value, aux,
              TryEvaluate(agg.SecondaryArg(), scope, nullptr, context, ctes));
          in.auxiliary = std::move(aux);
        }
        for (const Expression& extra : agg.TrailingArgs()) {
          if (extra) {
            ASSIGN_OR_RETURN(Value, tv,
                             TryEvaluate(extra, scope, nullptr, context, ctes));
            in.trailing_values.push_back(std::move(tv));
          }
        }
        RETURN_IF_FAIL(acc.Add(std::move(in)));
      }
      if (rt != nullptr) {
        ++rt->aggregate_updates;
      }
    }
    if (rt != nullptr) {
      ++rt->aggregate_input_rows;
    }
    return Status::kSuccess;
  };

  const auto scan_begin = std::chrono::steady_clock::now();
  if (reusable) {
    ASSIGN_OR_RETURN(
        std::shared_ptr<Relation>, cached_rel,
        EnsureReusableBaseCache(context, *table.Value(), source.table,
                                projection, table_schema, scan_schema));
    Status err = cached_rel->FinishSpill();
    Status iter_st = cached_rel->ForEachRow([&](const Row& row) {
      if (!err.ok() || !MatchScanFilter(row, qualified_schema, scan_filter,
                                        nullptr, context, ctes, &err)) {
        return;
      }
      if (Status st = accumulate_row(row); !st.ok() && err.ok()) {
        err = st;
      }
    });
    RETURN_IF_FAIL(err);
    RETURN_IF_FAIL(iter_st);
  } else {
    bool used_split = false;
    CosineRangeFilter vrf;
    if (statement.WhereClause() != nullptr &&
        !::tinylamb::platform::EnvTruthy(
            "TINYLAMB_DISABLE_SPLIT_VECTOR_SCAN") &&
        TryExtractCosineRangeFilter(statement.WhereClause(), table_schema,
                                    &vrf)) {
      std::vector<Row> split_rows;
      ASSIGN_OR_RETURN(bool, split_ok,
                       table.Value()->TrySplitVectorRangeScan(
                           context.txn_, vrf.schema_col, vrf.query,
                           vrf.threshold, vrf.strict_less, &split_rows));
      if (split_ok) {
        used_split = true;
        Status err{Status::kSuccess};
        for (const Row& full_row : split_rows) {
          Row proj_row;
          const Row* rp = &full_row;
          if (!projection.empty()) {
            std::vector<Value> vals;
            vals.reserve(projection.size());
            for (const slot_t s : projection) {
              vals.push_back(full_row[s]);
            }
            proj_row = Row(std::move(vals));
            rp = &proj_row;
          }
          if (MatchScanFilter(*rp, qualified_schema, scan_filter, nullptr,
                              context, ctes, &err)) {
            RecordScanCounters(rt, table_schema, scan_schema);
            RETURN_IF_FAIL(accumulate_row(*rp));
          }
          RETURN_IF_FAIL(err);
        }
      }
    }
    if (!used_split) {
      const auto* proj_ptr = projection.empty() ? nullptr : &projection;
      const auto peeks = BuildIntegerPeeks(scan_filter, proj_ptr, table_schema);
      Iterator it = BeginProjectedScan(*table.Value(), context.txn_, projection,
                                       peeks.empty() ? nullptr : &peeks);
      Status err{Status::kSuccess};
      while (it.IsValid()) {
        const Row& row = *it;
        RETURN_IF_FAIL(it.GetStatus());
        if (MatchScanFilter(row, qualified_schema, scan_filter, nullptr,
                            context, ctes, &err)) {
          RecordScanCounters(rt, table_schema, scan_schema);
          RETURN_IF_FAIL(accumulate_row(row));
        }
        RETURN_IF_FAIL(err);
        ++it;
      }
      RETURN_IF_FAIL(it.GetStatus());
    }
  }
  if (rt != nullptr) {
    const double elapsed = ElapsedMs(scan_begin);
    rt->scan_ms += elapsed;
    rt->filter_ms += elapsed;
    rt->aggregate_groups += groups.size();
  }
  if (groups.empty() && (stmt.GroupBy().empty() || stmt.IsGroupAll())) {
    const size_t acc_off = aggregate_states.size();
    for (const AggregateExpression* agg : aggregates) {
      aggregate_states.emplace_back(agg, &qualified_schema);
    }
    groups.push_back(GroupState{.representative = Row(std::vector<Value>(
                                    qualified_schema.ColumnCount(), Value())),
                                .accumulator_offset = acc_off});
  }

  Relation output(rt);
  std::vector<Column> output_columns;
  output_columns.reserve(stmt.SelectList().size());
  for (size_t i = 0; i < stmt.SelectList().size(); ++i) {
    output_columns.emplace_back(ProjectionName(stmt.SelectList()[i], i),
                                ValueType::kNull);
  }
  const Schema initial_output_schema("", output_columns);
  std::vector<SortKeyOrder> order_specs;
  order_specs.reserve(stmt.OrderBy().size());
  for (const auto& term : stmt.OrderBy()) {
    order_specs.emplace_back(term.ascending, term.nulls_first,
                             CollationOfExpression(term.expression));
  }
  const bool bounded =
      !stmt.Distinct() && stmt.HasLimit() && !stmt.WithTies() &&
      stmt.Offset() <= std::numeric_limits<size_t>::max() - stmt.Limit();
  const size_t topn_capacity = bounded ? stmt.Offset() + stmt.Limit() : 0;
  const bool top1_with_ties = !stmt.Distinct() && stmt.HasLimit() &&
                              stmt.WithTies() && stmt.Limit() == 1 &&
                              stmt.Offset() == 0;
  ExternalKeyedSorter sorter(order_specs, bounded, topn_capacity,
                             top1_with_ties);
  AggregateResultMap aggregate_results;
  aggregate_results.reserve(aggregates.size());
  std::vector<Value*> aggregate_slots;
  aggregate_slots.reserve(aggregates.size());
  for (const AggregateExpression* agg : aggregates) {
    aggregate_slots.push_back(
        &aggregate_results.emplace(agg, Value()).first->second);
  }
  for (const GroupState& group : groups) {
    for (size_t i = 0; i < aggregates.size(); ++i) {
      ASSIGN_OR_RETURN(
          Value, finished,
          aggregate_states[group.accumulator_offset + i].TryFinish());
      *aggregate_slots[i] = std::move(finished);
    }
    Scope scope{.row = &group.representative,
                .schema = &qualified_schema,
                .aggregates = &aggregate_results};
    if (having_residual) {
      ASSIGN_OR_RETURN(Value, passes,
                       TryEvaluate(having_residual, scope, &aggregate_results,
                                   context, ctes));
      if (!Truthy(passes)) {
        continue;
      }
    }
    std::vector<Value> values;
    values.reserve(stmt.SelectList().size());
    for (const NamedExpression& item : stmt.SelectList()) {
      ASSIGN_OR_RETURN(Value, v,
                       TryEvaluate(item.expression, scope, &aggregate_results,
                                   context, ctes));
      values.push_back(std::move(v));
    }
    Row output_row(std::move(values));
    if (!stmt.OrderBy().empty()) {
      Scope base_scope{.row = &group.representative,
                       .schema = &qualified_schema,
                       .no_row_alias = true};
      Scope proj_scope{.row = &output_row,
                       .schema = &initial_output_schema,
                       .outer = &base_scope,
                       .no_row_alias = true};
      std::vector<Value> keys;
      keys.reserve(resolved_order_keys.size());
      for (const Expression& key : resolved_order_keys) {
        ASSIGN_OR_RETURN(
            Value, kv,
            TryEvaluate(key, proj_scope, &aggregate_results, context, ctes));
        keys.push_back(std::move(kv));
      }
      RETURN_IF_FAIL(sorter.Add(
          KeyedRow{.keys = std::move(keys), .row = std::move(output_row)}));
    } else {
      output.AddRow(std::move(output_row));
    }
  }
  if (sorter.UsedBoundedHeap() && rt != nullptr) {
    ++rt->topn_finish_uses;
    rt->topn_finish_capacity = topn_capacity;
    rt->topn_finish_input_rows = sorter.TotalInputRows();
  }
  const bool with_ties =
      !stmt.OrderBy().empty() && statement.WithTies() && !stmt.Distinct();
  if (!sorter.Empty()) {
    const auto sort_begin = std::chrono::steady_clock::now();
    auto emit = [&](Row&& r) {
      output.AddRow(std::move(r));
      return Status::kSuccess;
    };
    RETURN_IF_FAIL(with_ties ? sorter.EmitSortedWithTies(
                                   statement.Offset(), statement.Limit(),
                                   statement.HasLimit(), emit)
                             : sorter.EmitSorted(emit));
    if (rt != nullptr) {
      rt->sort_ms += ElapsedMs(sort_begin);
    }
  }
  RefineProjectionTypes(output, output_columns);
  output.schema = Schema("", std::move(output_columns));
  RETURN_IF_FAIL(output.FinishSpill());
  if (stmt.Distinct()) {
    ASSIGN_OR_RETURN(
        Relation, distinct_of,
        (stmt.HasDistinctOn() ? DistinctOf(std::move(output), stmt.DistinctOn(),
                                           &context, nullptr, &ctes)
                              : DistinctOf(std::move(output))));
    output = std::move(distinct_of);
  }
  if (with_ties) {
    return output;
  }
  return LimitedRows(statement, std::move(output), &context, nullptr, &ctes);
}

}  // namespace

StatusOr<Relation> ExecuteQuery(  // NOLINT(misc-no-recursion)
    TransactionContext& context, const SelectStatement& statement,
    const Scope* outer, const CteMap& inherited_ctes,
    GroupedOutputSink* output_sink, bool columnar_output) {
  EnsureReusableProjections(context, context.execution_runtime());
  if (outer == nullptr) {
    EnsureSharedBaseCache(context.execution_runtime(), statement);
  }
  if (outer == nullptr && output_sink == nullptr) {
    if (const auto& prefix = statement.OrderedPrefixTrial();
        prefix && statement.HasLimit() &&
        prefix->Limit() == statement.Limit() &&
        prefix->Offset() == statement.Offset() && inherited_ctes.empty()) {
      ASSIGN_OR_RETURN(Relation, trial,
                       ExecuteQuery(context, *prefix, nullptr, inherited_ctes,
                                    nullptr, columnar_output));
      if (trial.TotalRows() == statement.Limit()) {
        return trial;
      }
    }
  }
  // Apply relational boundary rewrites before loading sources.  Correlated
  // invocations must keep their original scope, while top-level derived
  // tables can be flattened or receive safe predicate/LIMIT pushdown.
  if (outer == nullptr) {
    const auto boundary_begin = std::chrono::steady_clock::now();
    std::shared_ptr<SelectStatement> optimized =
        OptimizeDerivedBoundaries(statement, inherited_ctes, &context);
    if (auto* runtime = context.execution_runtime()) {
      runtime->boundary_ms += ElapsedMs(boundary_begin);
    }
    if (optimized) {
      return ExecuteQuery(context, *optimized, outer, inherited_ctes,
                          output_sink, columnar_output);
    }
  }
  CteMap ctes = inherited_ctes;
  // WITH entries live in an unordered map, so declaration order is lost;
  // execute them in dependency order (a CTE may reference earlier ones).
  if (!statement.WithQueries().empty()) {
    std::unordered_set<std::string> pending;
    for (const auto& [name, query] : statement.WithQueries()) {
      (void)query;
      pending.insert(name);
    }
    while (!pending.empty()) {
      std::vector<std::string> ready_names;
      for (const std::string& name : pending) {
        std::unordered_set<std::string> referenced;
        CollectCteBodyOuterRefs(statement, name, &referenced);
        bool ready = true;
        for (const std::string& table : referenced) {
          if (pending.contains(table)) {
            ready = false;
            break;
          }
        }
        if (ready) {
          ready_names.push_back(name);
        }
      }
      if (ready_names.empty()) {
        // Every remaining entry waits on another remaining entry, so the WITH
        // list is a mutual reference with no dependency order.  Reporting it
        // beats the "table not found" that executing the entries in map order
        // used to produce.  The SQL frontend rejects the same shape before
        // planning, so this is the backstop for statements handed straight to
        // the executor.
        return CteCycleStatus({pending.begin(), pending.end()});
      }
      std::ranges::sort(ready_names);

      struct PreparedCte {
        std::string name;
        const SelectStatement* body{nullptr};
        std::shared_ptr<SelectStatement> restricted;
      };
      std::vector<PreparedCte> parallel_batch;
      std::vector<std::string> serial_batch;
      for (const std::string& name : ready_names) {
        if (outer != nullptr || statement.IsRecursiveWith(name)) {
          serial_batch.push_back(name);
          continue;
        }
        const SelectStatement& query = *statement.WithQueries().at(name);
        auto restricted = RestrictCteBody(context, statement, name, ctes,
                                          /*push_join_domains=*/true);
        parallel_batch.push_back(
            PreparedCte{.name = name,
                        .body = restricted ? restricted.get() : &query,
                        .restricted = std::move(restricted)});
      }

      if (parallel_batch.size() >= 2) {
        std::vector<const SelectStatement*> branch_ptrs;
        branch_ptrs.reserve(parallel_batch.size());
        for (const auto& item : parallel_batch) {
          branch_ptrs.push_back(item.body);
        }
        ASSIGN_OR_RETURN(
            std::optional<std::vector<Relation>>, executed,
            (TryExecuteBranchesParallel(context, branch_ptrs, ctes, true)));
        if (executed.has_value()) {
          for (size_t i = 0; i < parallel_batch.size(); ++i) {
            (*executed)[i].FreezeSharedRows();
            ctes[parallel_batch[i].name] =
                std::make_shared<Relation>(std::move((*executed)[i]));
            pending.erase(parallel_batch[i].name);
          }
          parallel_batch.clear();
        } else {
          std::ranges::stable_sort(
              parallel_batch, [&](const PreparedCte& a, const PreparedCte& b) {
                return EstimateBranchMaxScanRows(context, *a.body, ctes) <
                       EstimateBranchMaxScanRows(context, *b.body, ctes);
              });
        }
      }
      auto commit_cte = [&](const std::string& cte_name, Relation rel) {
        rel.FreezeSharedRows();
        ctes[cte_name] = std::make_shared<Relation>(std::move(rel));
        pending.erase(cte_name);
      };
      for (size_t bi = 0; bi < parallel_batch.size(); ++bi) {
        auto& item = parallel_batch[bi];
        if (bi > 0 && outer == nullptr) {
          if (!item.restricted) {
            item.restricted =
                PushGroupedCteJoinDomains(context, statement, item.name, ctes);
          }
          if (!item.restricted) {
            item.restricted = TryRestrictGroupedCteByPeerEquijoinDomain(
                statement, item.name, *item.body, ctes);
          }
          if (item.restricted) {
            item.body = item.restricted.get();
            if (auto* rt = context.execution_runtime()) {
              rt->retained_statements.push_back(item.restricted);
            }
          }
        }
        ASSIGN_OR_RETURN(
            Relation, cte_rel,
            (ExecuteQuery(context, *item.body, outer, ctes, nullptr, true)));
        commit_cte(item.name, std::move(cte_rel));
      }
      for (const std::string& name : serial_batch) {
        const SelectStatement& query = *statement.WithQueries().at(name);
        const bool recursive = statement.IsRecursiveWith(name);
        auto restricted =
            (outer == nullptr && !recursive)
                ? RestrictCteBody(context, statement, name, ctes, true)
                : nullptr;
        ASSIGN_OR_RETURN(
            Relation, cte_rel,
            (recursive ? ExecuteRecursiveCte(context, name, query, outer, ctes,
                                             statement.RecursiveDepthOf(name))
                       : ExecuteQuery(context, restricted ? *restricted : query,
                                      outer, ctes, nullptr, true)));
        commit_cte(name, std::move(cte_rel));
      }
    }
  }

  // Set-operation modifiers belong to the concatenated result.  The old
  // merge path called FinishQuery on the head first, so LIMIT/OFFSET were
  // consumed before UNION ALL branches were appended.  Defer those clauses
  // until all branches have been materialized; the unmodified fast path is
  // retained for legacy set-operation cases without query-level modifiers.
  if (statement.GetSetOperationTree() != nullptr &&
      statement.GetSetOperationTree()->grouped) {
    const SetOperationTree& tree = *statement.GetSetOperationTree();
    if (tree.first == nullptr) {
      return StatusError(StatusCode::kInvalidArgument,
                         "grouped set operation tree has null first term");
    }
    for (const auto& branch_ptr : tree.branches) {
      if (branch_ptr == nullptr) {
        return StatusError(StatusCode::kInvalidArgument,
                           "grouped set operation tree has null branch");
      }
    }
    const bool distinct_inputs =
        !tree.kinds.empty() && tree.kinds.size() == tree.branches.size() &&
        std::ranges::all_of(tree.kinds, IsPresenceOnlySetOperation);
    std::deque<SelectStatement> grouped_owned;
    auto term_ptrs = PrepareSetTerms(*tree.first, tree.branches,
                                     distinct_inputs, &grouped_owned);
    std::optional<std::vector<Relation>> parallel_terms;
    if (outer == nullptr && term_ptrs.size() >= 2) {
      ASSIGN_OR_RETURN(
          std::optional<std::vector<Relation>>, executed,
          (TryExecuteBranchesParallel(context, term_ptrs, ctes, true)));
      parallel_terms = std::move(executed);
    }
    const auto take_term = [&](size_t idx) -> StatusOr<Relation> {
      if (parallel_terms.has_value()) {
        return std::move((*parallel_terms)[idx]);
      }
      return ExecuteQuery(context, *term_ptrs[idx], outer, ctes, nullptr, true);
    };
    ASSIGN_OR_RETURN(Relation, first_term, take_term(0));
    ASSIGN_OR_RETURN(Relation, combined,
                     (FoldSetOperationBranches(
                         context, std::move(first_term), tree.branches.size(),
                         [&](size_t i) { return take_term(i + 1); },
                         [&](size_t i) {
                           return i < tree.matches.size()
                                      ? tree.matches[i]
                                      : statement.MatchFor(i);
                         },
                         [&](size_t i) {
                           return i < tree.kinds.size()
                                      ? tree.kinds[i]
                                      : SetOperationKind::kUnionAll;
                         })));
    return FinishCombinedSetResult(context, statement, outer, ctes,
                                   std::move(combined), columnar_output);
  }

  if (!statement.UnionAll().empty()) {
    SelectStatement head = statement;
    head.ClearUnionAll();
    // The flat representation already owns the operands below. Its head is
    // now a single SELECT; retaining the parser's ungrouped tree prevents
    // the same DISTINCT-input grouping used for all following operands.
    head.SetSetOperationTree(nullptr);
    head.SetOrderBy({});
    head.SetLimit(std::nullopt);
    head.SetOffset(0);
    // The WITH bodies already executed into `ctes` above; clearing the head's
    // own copies keeps the fold from re-running every CTE body one extra time.
    head.ClearWithQueries();
    // Expanded grouping sets have identical FROM/WHERE inputs. Build that
    // input once, then aggregate each set over a shared immutable relation.
    // Compare complete normalized statements so joins and filters cannot be
    // accidentally shared across distinct UNION branches.
    std::optional<Relation> shared_input;
    bool shared_where_applied = false;
    auto input_shape = [](const SelectStatement& part) {
      SelectStatement shape(part);
      shape.SetSelectList({});
      shape.SetGroupBy({});
      shape.SetGroupAll(false);
      shape.SetHaving(nullptr);
      shape.SetOrderBy({});
      shape.SetLimit(std::nullopt);
      shape.SetOffset(0);
      shape.SetWithTies(false);
      shape.ClearUnionAll();
      shape.SetSetOperationTree(nullptr);
      shape.ClearWithQueries();
      return std::string(shape.Fingerprint());
    };
    auto shareable = [&](const SelectStatement& part) {
      // A ROLLUP / GROUPING SETS expansion includes a grand-total branch,
      // which has no GROUP BY keys but is still produced from the same input.
      // It is a legitimate coarsest level of the state-reuse chain
      // (PlanExactIntegerGroupingSets handles IsGroupAll sets explicitly).
      // Lean proof: lean/TinylambOpt/RollupAndJoinFilterRewrites.lean
      //   (rollup_two_level_state_combine_sound,
      //    rollup_three_level_state_combine_sound,
      //    rollup_grand_total_requires_coalesce)
      return (!part.GroupBy().empty() || part.IsGroupAll()) &&
             !part.Distinct() && !part.HasDistinctOn() && !part.Having() &&
             !part.Qualify() && !StatementContainsVolatileFunction(part) &&
             ContainsOnlyUncorrelatedQueries(context, part.WhereClause(),
                                             ctes) &&
             std::ranges::none_of(part.SelectList(),
                                  [](const auto& item) {
                                    return ContainsQuery(item.expression);
                                  }) &&
             std::ranges::all_of(part.Sources(), [&](const auto& source) {
               return !source.unnest && !source.sample && !source.is_lateral &&
                      !source.from_nested_join &&
                      source.using_columns.empty() &&
                      !ContainsQuery(source.join_condition);
             });
    };
    bool share =
        outer == nullptr && statement.UnionAll().size() >= 2 && shareable(head);
    const std::string shape = input_shape(head);
    std::vector<NamedExpression> needed = head.SelectList();
    for (size_t i = 0; share && i < statement.UnionAll().size(); ++i) {
      const auto& part = *statement.UnionAll()[i];
      const auto match = statement.MatchFor(i);
      share =
          shareable(part) && !part.HasLimit() && part.Offset() == 0 &&
          part.OrderBy().empty() && part.WithQueries().empty() &&
          part.UnionAll().empty() && !match.by_name && !match.corresponding &&
          match.columns.empty() &&
          (i >= statement.SetOperationKinds().size() ||
           statement.SetOperationKinds()[i] == SetOperationKind::kUnionAll) &&
          input_shape(part) == shape;
      needed.insert(needed.end(), part.SelectList().begin(),
                    part.SelectList().end());
      for (const auto& key : part.GroupBy()) {
        needed.emplace_back("", key);
      }
    }
    if (share) {
      SelectStatement scan(head);
      scan.SetSelectList(std::move(needed));
      ASSIGN_OR_RETURN(
          Relation, input,
          (BuildInput(context, scan, nullptr, ctes, &shared_where_applied,
                      /*ignore_projection_star=*/false,
                      /*columnar_output=*/true)));
      if (!shared_where_applied && scan.WhereClause()) {
        RETURN_IF_FAIL(FilterRelation(context, &input,
                                      SplitConjuncts(scan.WhereClause()),
                                      nullptr, ctes));
        shared_where_applied = true;
      }
      ASSIGN_OR_RETURN(Relation, finalized,
                       FinalizeQueryOutput(std::move(input), false));
      shared_input.emplace(std::move(finalized));
    }
    const bool distinct_inputs =
        statement.SetOperationKinds().size() == statement.UnionAll().size() &&
        std::ranges::all_of(statement.SetOperationKinds(),
                            IsPresenceOnlySetOperation);
    const bool all_intersect_distinct =
        !shared_input && outer == nullptr && !statement.UnionByName() &&
        statement.SetOperationKinds().size() == statement.UnionAll().size() &&
        std::ranges::all_of(statement.SetOperationKinds(),
                            [](SetOperationKind k) {
                              return k == SetOperationKind::kIntersect;
                            }) &&
        std::ranges::none_of(statement.Matches(), NameMatchedUnion) &&
        !StatementContainsVolatileFunction(head) &&
        std::ranges::all_of(statement.UnionAll(), [](const auto& b) {
          return b != nullptr && !StatementContainsVolatileFunction(*b);
        });
    std::deque<SelectStatement> union_grouped_owned;
    std::vector<const SelectStatement*> unshared_ptrs;
    std::optional<std::vector<Relation>> union_parallel_terms;
    if (!shared_input && outer == nullptr) {
      unshared_ptrs = PrepareSetTerms(head, statement.UnionAll(),
                                      distinct_inputs, &union_grouped_owned);
      if (!all_intersect_distinct) {
        ASSIGN_OR_RETURN(
            std::optional<std::vector<Relation>>, executed,
            (TryExecuteBranchesParallel(context, unshared_ptrs, ctes, true)));
        union_parallel_terms = std::move(executed);
      }
    }

    size_t union_parallel_index = 0;
    auto run_shared_term =
        [&](const SelectStatement& part) -> StatusOr<Relation> {
      const size_t term_idx = union_parallel_index++;
      if (union_parallel_terms.has_value()) {
        return std::move((*union_parallel_terms)[term_idx]);
      }
      if (!shared_input) {
        if (term_idx < unshared_ptrs.size()) {
          return ExecuteQuery(context, *unshared_ptrs[term_idx], outer, ctes,
                              nullptr, true);
        }
        auto grouped =
            distinct_inputs ? GroupDistinctSetInput(part) : std::nullopt;
        return ExecuteQuery(context, grouped ? *grouped : part, outer, ctes,
                            nullptr, true);
      }
      auto resolved = ResolveGroupingAliases(part, shared_input->schema);
      const auto& effective = resolved ? *resolved : part;
      shared_input->FreezeSharedRows();
      ASSIGN_OR_RETURN(Relation, input, MaterializeRelation(*shared_input));
      if (HasWindowFunctions(effective)) {
        return ExecuteWindowOverAggregate(context, effective, std::move(input),
                                          nullptr, ctes, !shared_where_applied);
      }
      return FinishQuery(context, effective, std::move(input), nullptr, ctes,
                         !shared_where_applied, 0);
    };
    if (all_intersect_distinct && unshared_ptrs.size() >= 2 &&
        context.execution_runtime() != nullptr) {
      ASSIGN_OR_RETURN(
          Relation, combined,
          ExecuteIntersectDistinctFast(context, ctes, unshared_ptrs));
      return FinishCombinedSetResult(context, statement, outer, ctes,
                                     std::move(combined), columnar_output);
    }
    ASSIGN_OR_RETURN(Relation, first_combined, run_shared_term(head));
    ASSIGN_OR_RETURN(
        Relation, combined,
        (FoldSetOperationBranches(
            context, std::move(first_combined), statement.UnionAll().size(),
            [&](size_t i) { return run_shared_term(*statement.UnionAll()[i]); },
            [&](size_t i) { return statement.MatchFor(i); },
            [&](size_t i) {
              return i < statement.SetOperationKinds().size()
                         ? statement.SetOperationKinds()[i]
                         : SetOperationKind::kUnionAll;
            })));
    return FinishCombinedSetResult(context, statement, outer, ctes,
                                   std::move(combined), columnar_output);
  }

  if (outer == nullptr && statement.WithQueries().empty() &&
      statement.Sources().size() == 1 && !statement.Sources()[0].query &&
      !statement.Sources()[0].unnest && !statement.Sources()[0].sample &&
      statement.WhereClause() && ContainsQuery(statement.WhereClause()) &&
      (!statement.GroupBy().empty() ||
       std::ranges::any_of(statement.SelectList(), [](const auto& item) {
         return ContainsAggregate(item.expression);
       }))) {
    struct RestoreReuse {  // NOLINT(cppcoreguidelines-special-member-functions)
      ExecutionRuntime* runtime;
      std::string table;
      bool was_reusable;
      ~RestoreReuse() noexcept {
        if (was_reusable) {
          // This set is only an optimization hint. A failed allocation while
          // restoring it must not turn stack unwinding into terminate.
          try {
            runtime->reusable_base_relations.insert(table);
          } catch (...) {  // NOLINT(bugprone-empty-catch)
          }
        }
      }
    } restore{.runtime = context.execution_runtime(),
              .table = statement.Sources()[0].table,
              .was_reusable = false};
    if (restore.runtime != nullptr) {
      restore.was_reusable =
          restore.runtime->reusable_base_relations.erase(restore.table) != 0;
    }
    auto folded = FoldRowIndependentSubqueries(
        context, SplitConjuncts(statement.WhereClause()), outer, ctes);
    if (std::ranges::none_of(folded, ContainsQuery)) {
      SelectStatement initialized(statement);
      initialized.SetWhereClause(CombineConjuncts(folded));
      return ExecuteQuery(context, initialized, outer, ctes, output_sink,
                          columnar_output);
    }
  }

  // Single-table aggregation: filter and aggregate while scanning so we never
  // materialize millions of qualifying rows (TPC-H Q1/Q6/Q21-derived pattern).
  // When the table is reusable, populate the shared cache once then aggregate
  // from the cache without deep-copying into an intermediate relation.
  bool stream_agg =
      outer == nullptr && statement.WithQueries().empty() &&
      statement.Sources().size() == 1 && !statement.Sources()[0].query &&
      !statement.Sources()[0].unnest && !statement.Sources()[0].sample &&
      !HasWindowFunctions(statement) &&
      !ctes.contains(statement.Sources()[0].table) &&
      (!statement.WhereClause() || !ContainsQuery(statement.WhereClause())) &&

      (!statement.GroupBy().empty() ||
       std::any_of(statement.SelectList().begin(), statement.SelectList().end(),
                   [](const NamedExpression& projection) {
                     return ContainsAggregate(projection.expression);
                   }) ||
       ContainsAggregate(statement.Having()));
  if (stream_agg && statement.WhereClause() != nullptr) {
    const SelectSource& source = statement.Sources()[0];
    const bool reusable =
        context.execution_runtime() != nullptr &&
        context.execution_runtime()->reusable_base_relations.contains(
            source.table);
    if (!reusable) {
      StatusOr<std::shared_ptr<Table>> probe_table =
          context.GetTable(source.table);
      StatusOr<std::shared_ptr<TableStatistics>> probe_stats =
          context.GetStats(source.table);
      if (probe_table.HasValue() && probe_table.Value() != nullptr &&
          probe_table.Value()->IndexCount() > 0 && probe_stats.HasValue() &&
          probe_stats.Value() != nullptr) {
        const std::string qualifier =
            source.alias.empty() ? source.table : source.alias;
        const Schema& raw_schema = probe_table.Value()->GetSchema();
        const Schema qual_schema = qualifier.empty()
                                       ? raw_schema
                                       : QualifySchema(raw_schema, qualifier);
        const std::vector<Expression> preds =
            SplitConjuncts(statement.WhereClause());
        if (HasSelectiveIndexRange(context, *probe_table.Value(),
                                   *probe_stats.Value(), qual_schema, nullptr,
                                   preds)) {
          stream_agg = false;
        }
      }
    }
  }
  if (::tinylamb::platform::EnvTruthy("TINYLAMB_DEBUG_GS")) {
    (void)fprintf(
        stderr, "[ROUTE] stream_agg=%d sources=%zu groupby=%zu groupall=%d\n",
        static_cast<int>(stream_agg), statement.Sources().size(),
        statement.GroupBy().size(), static_cast<int>(statement.IsGroupAll()));
  }
  if (stream_agg) {
    return ExecuteStreamAggregate(context, statement, ctes);
  }

  if (HasWindowFunctions(statement) && StatementIsAggregated(statement)) {
    ASSIGN_OR_RETURN(Relation, window_over_aggregate,
                     (ExecuteWindowOverAggregate(
                         context, statement, Relation(), outer, ctes, true,
                         true, columnar_output || outer == nullptr)));
    if (!columnar_output && window_over_aggregate.HasColumnarOnly()) {
      RETURN_IF_FAIL(window_over_aggregate.EnsureRowsMaterialized());
    }
    return window_over_aggregate;
  }

  bool where_fully_applied = false;
  if (outer == nullptr && statement.Having() &&
      ContainsQuery(statement.Having())) {
    auto folded_having = FoldRowIndependentSubqueries(
        context, {statement.Having()}, outer, ctes);
    if (folded_having.size() == 1 && !ContainsQuery(folded_having[0])) {
      SelectStatement initialized(statement);
      initialized.ClearWithQueries();
      initialized.SetHaving(folded_having[0]);
      return ExecuteQuery(context, initialized, outer, ctes, output_sink,
                          columnar_output);
    }
  }
  const auto build_input_begin = std::chrono::steady_clock::now();
  relational_detail::PushedScanProjection pushed_projection;
  const relational_detail::PushedScanProjection* pushed_projection_ptr =
      nullptr;
  bool pushed_projection_applied = false;
  if (columnar_output && outer == nullptr && statement.Sources().size() == 1 &&
      !statement.Sources()[0].query && !statement.Sources()[0].unnest &&
      !statement.Sources()[0].from_nested_join &&
      !statement.Sources()[0].sample &&
      statement.Sources()[0].using_columns.empty() &&
      !ctes.contains(statement.Sources()[0].table) &&
      !HasWindowFunctions(statement) && !StatementIsAggregated(statement) &&
      !statement.Distinct() && !statement.Having() && !statement.Qualify() &&
      statement.GroupBy().empty() && statement.OrderBy().empty() &&
      !statement.SelectList().empty()) {
    StatusOr<std::shared_ptr<Table>> table_or =
        context.GetTable(statement.Sources()[0].table);
    if (table_or.HasValue()) {
      const Schema& raw_schema = table_or.Value()->GetSchema();
      const std::string& qualifier = statement.Sources()[0].alias.empty()
                                         ? statement.Sources()[0].table
                                         : statement.Sources()[0].alias;
      const Schema qualified_schema =
          qualifier.empty() ? raw_schema : QualifySchema(raw_schema, qualifier);
      bool ok = true;
      std::vector<Column> out_cols;
      out_cols.reserve(statement.SelectList().size());
      pushed_projection.expressions.reserve(statement.SelectList().size());
      for (size_t i = 0; i < statement.SelectList().size(); ++i) {
        const NamedExpression& item = statement.SelectList()[i];
        if (!item.expression || ContainsQuery(item.expression) ||
            ContainsAggregate(item.expression) ||
            ContainsParameterSlot(item.expression)) {
          ok = false;
          break;
        }
        if (item.expression->Type() == TypeTag::kColumnValue) {
          const ColumnName& cn =
              item.expression->AsColumnValue().GetColumnName();
          if (cn.name == "*" || !relational_detail::ResolveScalarColumnOffset(
                                     qualified_schema, cn)
                                     .has_value()) {
            ok = false;
            break;
          }
        }
        out_cols.push_back(ProjectionExpressionColumn(
            ProjectionName(item, i), item.expression, qualified_schema));
        pushed_projection.expressions.push_back(item.expression);
      }
      if (ok) {
        pushed_projection.output_schema = Schema("", std::move(out_cols));
        pushed_projection_ptr = &pushed_projection;
      }
    }
  }
  const bool input_columnar =
      columnar_output ||
      (outer == nullptr &&
       ((StatementIsAggregated(statement) && !statement.Qualify()) ||
        HasWindowFunctions(statement)) &&
       output_sink == nullptr);
  ASSIGN_OR_RETURN(
      Relation, input,
      BuildInput(context, statement, outer, ctes, &where_fully_applied, false,
                 input_columnar, pushed_projection_ptr,
                 &pushed_projection_applied));
  if (auto* runtime = context.execution_runtime()) {
    runtime->build_input_ms += ElapsedMs(build_input_begin);
  }

  if (pushed_projection_applied) {
    RETURN_IF_FAIL(input.FinishSpill());
    RETURN_IF_FAIL(input.GetStatus());
    return LimitedRows(statement, std::move(input), &context, outer, &ctes);
  }

  size_t hidden_columns = 0;
  const SelectStatement* effective = &statement;
  std::shared_ptr<SelectStatement> windowed_statement;
  std::shared_ptr<SelectStatement> resolved_statement;
  if (!HasWindowFunctions(statement)) {
    // Grouped queries may reference select-list aliases in GROUP BY / HAVING.
    resolved_statement = ResolveGroupingAliases(statement, input.schema);
    if (resolved_statement != nullptr) {
      effective = resolved_statement.get();
    }
  }
  if (HasWindowFunctions(*effective)) {
    if (StatementIsAggregated(*effective)) {
      ASSIGN_OR_RETURN(
          Relation, window_over_aggregate,
          (ExecuteWindowOverAggregate(context, *effective, std::move(input),
                                      outer, ctes, !where_fully_applied, false,
                                      columnar_output || outer == nullptr)));
      return FinalizeQueryOutput(std::move(window_over_aggregate),
                                 columnar_output);
    }
    ASSIGN_OR_RETURN(
        WindowedInput, windowed,
        (ApplyWindows(
            context, *effective, std::move(input), outer, ctes,
            where_fully_applied || effective->WhereClause() == nullptr)));
    windowed_statement = windowed.statement;
    hidden_columns = windowed.hidden_columns;
    input = std::move(windowed.input);
    effective = windowed_statement.get();
  }

  ASSIGN_OR_RETURN(Relation, result,
                   (FinishQuery(context, *effective, std::move(input), outer,
                                ctes, !where_fully_applied, hidden_columns)));
  return FinalizeQueryOutput(std::move(result), columnar_output);
}

}  // namespace tinylamb::relational_detail

namespace tinylamb {

using relational_detail::CountStatementTables;
using relational_detail::ExecuteQuery;
using relational_detail::ExecutionRuntime;
using relational_detail::Relation;
using relational_detail::WriteEstimatedPhysicalPlan;

RelationalExecutor::RelationalExecutor(
    TransactionContext& context,
    std::shared_ptr<const SelectStatement> statement)
    : RelationalExecutor(context, std::move(statement), {}, nullptr) {}

RelationalExecutor::RelationalExecutor(
    TransactionContext& context,
    std::shared_ptr<const SelectStatement> statement, std::string input_name,
    std::shared_ptr<Relation> input)
    : context_(&context),
      statement_(std::move(statement)),
      input_name_(std::move(input_name)),
      input_(std::move(input)) {}

namespace {

Status StreamRelationNextBatch(
    const std::shared_ptr<const relational_detail::ColumnarTable>& columnar,
    const Schema& output_schema, size_t* columnar_chunk_idx,
    size_t* columnar_row_in_chunk, std::vector<Row>* rows, size_t* offset,
    std::vector<std::shared_ptr<SpillFile>>* spill_files,
    size_t* spill_file_idx, std::optional<SpillFile::RowReader>* spill_reader,
    DataChunk* destination, size_t max_rows) {
  if (columnar != nullptr) {
    const size_t nchunks = columnar->chunks.size();
    while (*columnar_chunk_idx < nchunks &&
           *columnar_row_in_chunk >=
               columnar->chunks[*columnar_chunk_idx].rows) {
      ++(*columnar_chunk_idx);
      *columnar_row_in_chunk = 0;
    }
    if (*columnar_chunk_idx >= nchunks) {
      return Status::kSuccess;
    }
    const size_t first_cols =
        columnar->chunks[*columnar_chunk_idx].columns.size();
    if (output_schema.ColumnCount() == first_cols && first_cols > 0) {
      destination->Initialize(output_schema, max_rows);
    }
    while (destination->Size() < max_rows && *columnar_chunk_idx < nchunks) {
      const auto& chunk = columnar->chunks[*columnar_chunk_idx];
      if (*columnar_row_in_chunk >= chunk.rows) {
        ++(*columnar_chunk_idx);
        *columnar_row_in_chunk = 0;
        continue;
      }
      const size_t avail = chunk.rows - *columnar_row_in_chunk;
      const size_t take = std::min(avail, max_rows - destination->Size());
      if (destination->ColumnCount() == 0 && !chunk.columns.empty()) {
        std::vector<ValueType> types;
        types.reserve(chunk.columns.size());
        for (const auto& col : chunk.columns) {
          types.push_back(col.type);
        }
        destination->Initialize(types, max_rows);
        for (size_t c = 0; c < chunk.columns.size(); ++c) {
          destination->ColumnAt(c).SetAllowHeterogeneous(true);
          if (chunk.columns[c].is_unsigned) {
            destination->ColumnAt(c).SetUnsigned(true);
          }
        }
      }
      if (destination->ColumnCount() != chunk.columns.size()) {
        Row tmp;
        for (size_t i = 0; i < take; ++i) {
          chunk.MaterializeRowInto(*columnar_row_in_chunk + i, &tmp);
          destination->Append(std::move(tmp));
        }
      } else {
        for (size_t c = 0; c < chunk.columns.size(); ++c) {
          const auto& src_col = chunk.columns[c];
          ColumnVector& dst_col = destination->ColumnAt(c);
          ZoneMap* zm = destination->MutableZoneMapAt(c);
          if (src_col.IsFlat() && src_col.is_uniform && !src_col.is_interval) {
            const uint8_t* nulls =
                src_col.has_null ? src_col.nulls.data() + *columnar_row_in_chunk
                                 : nullptr;
            switch (src_col.type) {
              case ValueType::kNull:
                dst_col.AppendNullBatch(take, zm);
                continue;
              case ValueType::kInt64:
              case ValueType::kDate:
                dst_col.AppendIntBatch(
                    src_col.type, src_col.is_unsigned,
                    src_col.ints.data() + *columnar_row_in_chunk, nulls, take,
                    zm);
                continue;
              case ValueType::kDouble:
                if (!src_col.is_unsigned) {
                  dst_col.AppendDoubleBatch(
                      src_col.doubles.data() + *columnar_row_in_chunk, nulls,
                      take, zm);
                  continue;
                }
                break;
              case ValueType::kVarChar:
                dst_col.AppendStringViewBatch(
                    src_col.strings.data() + *columnar_row_in_chunk, nulls,
                    take, zm);
                continue;
              case ValueType::kArray:
              default:
                break;
            }
          }
          for (size_t i = 0; i < take; ++i) {
            Value val;
            src_col.WriteValueInto(*columnar_row_in_chunk + i, &val);
            if (zm != nullptr) {
              zm->Add(val);
            }
            dst_col.Append(std::move(val));
          }
        }
        destination->CommitBatchAppend(take);
      }
      *columnar_row_in_chunk += take;
    }
    return Status::kSuccess;
  }

  while (destination->Size() < max_rows && *offset < rows->size()) {
    destination->Append(std::move((*rows)[(*offset)++]));
  }
  if (*offset >= rows->size() && !rows->empty()) {
    std::vector<Row>().swap(*rows);
    *offset = 0;
  }
  while (destination->Size() < max_rows &&
         *spill_file_idx < spill_files->size()) {
    if (!spill_reader->has_value()) {
      ASSIGN_OR_RETURN(SpillFile::RowReader, reader,
                       (*spill_files)[*spill_file_idx]->OpenRowReader());
      *spill_reader = std::move(reader);
    }
    Row row;
    bool has_row = false;
    RETURN_IF_FAIL((*spill_reader)->Next(&row, &has_row));
    if (has_row) {
      destination->Append(std::move(row));
    } else {
      spill_reader->reset();
      (*spill_files)[*spill_file_idx].reset();
      ++(*spill_file_idx);
    }
  }
  return Status::kSuccess;
}

Status AttachRelationResult(
    Relation& result, Schema* output_schema, size_t* total_rows,
    std::shared_ptr<const relational_detail::ColumnarTable>* columnar,
    std::vector<Row>* rows,
    std::vector<std::shared_ptr<SpillFile>>* spill_files) {
  RETURN_IF_FAIL(result.FinishSpill());
  *output_schema = result.schema;
  *total_rows = result.TotalRows();
  if (result.HasColumnarOnly()) {
    *columnar = std::move(result.columnar);
    return Status::kSuccess;
  }
  return result.TakeRowAndSpillBacking(rows, spill_files);
}

void PrintTopNFinish(std::ostream& output, const SelectStatement* stmt,
                     int indent) {
  if (stmt != nullptr && !stmt->OrderBy().empty() && stmt->HasLimit() &&
      !stmt->WithTies() && !stmt->Distinct() &&
      stmt->Offset() <= std::numeric_limits<size_t>::max() - stmt->Limit()) {
    output << std::string(static_cast<size_t>(indent), ' ')
           << "TopNFinish limit=" << stmt->Limit()
           << " capacity=" << (stmt->Offset() + stmt->Limit()) << "\n";
  }
}

class GroupedFinishExecutor final : public ExecutorBase {
 public:
  GroupedFinishExecutor(TransactionContext* context,
                        std::shared_ptr<PlanBase> core_plan,
                        std::shared_ptr<const SelectStatement> statement)
      : context_(context),
        core_plan_(std::move(core_plan)),
        statement_(std::move(statement)) {}

  size_t NextBatch(DataChunk* destination, size_t max_rows) override {
    destination->Reset();
    if (max_rows == 0) {
      return 0;
    }
    if (!initialized_) {
      const Status st = Initialize();
      initialized_ = true;
      if (st != Status::kSuccess) {
        FailWith(st);
        return 0;
      }
    }
    const Status stream_status = StreamRelationNextBatch(
        columnar_, output_schema_, &columnar_chunk_idx_,
        &columnar_row_in_chunk_, &rows_, &offset_, &spill_files_,
        &spill_file_idx_, &spill_reader_, destination, max_rows);
    if (stream_status != Status::kSuccess) {
      FailWith(stream_status);
      return 0;
    }
    return destination->Size();
  }

  void Dump(std::ostream& output, int indent) const override {
    output << std::string(static_cast<size_t>(indent), ' ')
           << "GroupByFinish (rows=" << total_rows_
           << ", group_keys=" << (statement_ ? statement_->GroupBy().size() : 0)
           << ")\n";
    PrintTopNFinish(output, statement_.get(), indent);
    if (initialized_ && core_executor_) {
      core_executor_->Dump(output, indent + 2);
      // Compatibility: the relational path reports `hash_joins`,
      // `nested_loop_joins` and `join_comparisons` counters that Tpch and
      // profiling tests grep for. The Cascades core already executed the
      // same hash joins, so derive equivalent counters from its physical
      // tree (any *HashJoin executor counts) and the core row count
      // (one probe comparison per core input row).
      std::ostringstream core_dump;
      core_executor_->Dump(core_dump, 0);
      const std::string dumped = core_dump.str();
      auto count_occurrences = [&](std::string_view needle) {
        size_t count = 0;
        size_t position = 0;
        while ((position = dumped.find(needle, position)) !=
               std::string::npos) {
          ++count;
          position += needle.size();
        }
        return count;
      };
      const size_t hash_joins =
          count_occurrences("HashJoin") - count_occurrences("HashJoin actual_");
      const size_t nested_loop_joins = count_occurrences("NestedLoop");
      const size_t total_joins = hash_joins + nested_loop_joins;
      output << "\n"
             << std::string(static_cast<size_t>(indent), ' ')
             << "hash_joins=" << hash_joins
             << ", nested_loop_joins=" << nested_loop_joins
             << ", join_comparisons=" << (total_joins * core_input_rows_);
    } else {
      core_plan_->Dump(output, indent + 2);
    }
  }

  void Explain(std::ostream& output, int indent) const override {
    output << std::string(static_cast<size_t>(indent), ' ')
           << "GroupByFinish (group_keys="
           << (statement_ ? statement_->GroupBy().size() : 0) << ")\n";
    PrintTopNFinish(output, statement_.get(), indent + 2);
    output << std::string(static_cast<size_t>(indent + 2), ' ')
           << "Relational Physical Plan (heuristic estimate; not selected)\n";
    WriteEstimatedPhysicalPlan(*context_, *statement_, output, indent + 2);
    output << "\n"
           << std::string(static_cast<size_t>(indent + 2), ' ')
           << "Selected Cascades Core (FROM + WHERE)\n";
    core_plan_->Dump(output, indent + 2);
  }

 private:
  Status Initialize() {
    core_executor_ = core_plan_->EmitExecutor(*context_);
    Relation input(context_->execution_runtime());
    input.schema = core_plan_->GetSchema();
    DataChunk batch;
    while (core_executor_->NextBatch(&batch) != 0) {
      for (size_t i = 0; i < batch.Size(); ++i) {
        input.AddRow(batch.RowAt(i));
        ++core_input_rows_;
      }
    }
    if (core_executor_->GetStatus() != Status::kSuccess) {
      return core_executor_->GetStatus();
    }
    RETURN_IF_FAIL(input.FinishSpill());
    ASSIGN_OR_RETURN(Relation, result,
                     (FinishQuery(*context_, *statement_, std::move(input),
                                  nullptr, {}, false)));
    return AttachRelationResult(result, &output_schema_, &total_rows_,
                                &columnar_, &rows_, &spill_files_);
  }

  TransactionContext* context_;
  std::shared_ptr<PlanBase> core_plan_;
  std::shared_ptr<const SelectStatement> statement_;
  Executor core_executor_;
  size_t core_input_rows_{0};
  std::vector<Row> rows_;
  std::shared_ptr<const relational_detail::ColumnarTable> columnar_;
  std::vector<std::shared_ptr<SpillFile>> spill_files_;
  size_t spill_file_idx_{0};
  std::optional<SpillFile::RowReader> spill_reader_;
  Schema output_schema_;
  size_t columnar_chunk_idx_{0};
  size_t columnar_row_in_chunk_{0};
  size_t offset_{0};
  size_t total_rows_{0};
  bool initialized_{false};
};

// Registers `runtime` in the context for the duration of one query
// execution and restores the previous pointer on every exit, including the
// exception unwind: some statement paths (legacy ResultType resolution)
// still throw through here, and a skipped restore would leave a dangling
// ExecutionRuntime* in the context for the next query on the same
// transaction (heap-use-after-free at the next aggregation).
class ScopedExecutionRuntime {
 public:
  ScopedExecutionRuntime(TransactionContext& context, ExecutionRuntime& runtime)
      : context_(context),
        previous_(context.raw_execution_runtime()),
        previous_lookup_cache_(relational_detail::active_lookup_cache) {
    context_.set_execution_runtime(&runtime);
    relational_detail::active_lookup_cache = &runtime.lookup_cache;
  }
  ScopedExecutionRuntime(const ScopedExecutionRuntime&) = delete;
  ScopedExecutionRuntime& operator=(const ScopedExecutionRuntime&) = delete;
  ScopedExecutionRuntime(ScopedExecutionRuntime&&) = delete;
  ScopedExecutionRuntime& operator=(ScopedExecutionRuntime&&) = delete;
  ~ScopedExecutionRuntime() {
    context_.set_execution_runtime(previous_);
    relational_detail::active_lookup_cache = previous_lookup_cache_;
  }

 private:
  TransactionContext& context_;
  ExecutionRuntime* previous_;
  relational_detail::ColumnLookupCache* previous_lookup_cache_;
};

}  // namespace

Executor EmitGroupedFinishExecutor(
    TransactionContext& context, std::shared_ptr<PlanBase> core_plan,
    std::shared_ptr<const SelectStatement> statement) {
  return std::make_shared<GroupedFinishExecutor>(&context, std::move(core_plan),
                                                 std::move(statement));
}

Status RelationalExecutor::Initialize() {
  if (initialized_) {
    return Status::kSuccess;
  }
  // The runtime outlives this frame: lazy executors produced while
  // evaluating the query (grouped finish, windowed streams) keep pointers
  // into it and run from later Next() calls.
  auto runtime_owner = std::make_unique<ExecutionRuntime>();
  runtime_keep_ = std::move(runtime_owner);
  ExecutionRuntime& runtime = *runtime_keep_;
  runtime.root_statement = statement_.get();
  std::unordered_map<std::string, size_t> table_counts;
  CountStatementTables(*statement_, &table_counts);
  for (const auto& [table, count] : table_counts) {
    if (count > 1) {
      runtime.reusable_base_relations.insert(table);
    }
  }
  if (const auto& st = *statement_;
      !runtime.shared_base_cache &&
      (!runtime.reusable_base_relations.empty() || !st.WithQueries().empty() ||
       !st.UnionAll().empty() || st.GetSetOperationTree() != nullptr)) {
    runtime.shared_base_cache =
        std::make_shared<relational_detail::SharedBaseRelationCache>();
  }
  const ScopedExecutionRuntime runtime_guard(*context_, runtime);
  const auto execute_begin = std::chrono::steady_clock::now();
  relational_detail::CteMap inputs;
  if (input_) {
    inputs.emplace(input_name_, input_);
  }
  StatusOr<Relation> executed =
      ExecuteQuery(*context_, *statement_, nullptr, inputs, nullptr, true);
  runtime.execute_ms += relational_detail::ElapsedMs(execute_begin);
  RETURN_IF_FAIL(executed.GetStatus());
  Relation result = executed.MoveValue();
  rows_.clear();
  columnar_.reset();
  spill_files_.clear();
  spill_file_idx_ = 0;
  spill_reader_.reset();
  columnar_chunk_idx_ = 0;
  columnar_row_in_chunk_ = 0;
  offset_ = 0;
  RETURN_IF_FAIL(AttachRelationResult(result, &output_schema_,
                                      &total_row_count_, &columnar_, &rows_,
                                      &spill_files_));
  hash_joins_ = result.hash_joins;
  hybrid_hash_joins_ = result.hybrid_hash_joins;
  in_memory_hash_joins_ = result.in_memory_hash_joins;
  nested_loop_joins_ = result.nested_loop_joins;
  join_comparisons_ = result.join_comparisons;
  peak_intermediate_rows_ = result.peak_intermediate_rows;
  correlated_distinct_keys_ = 0;
  for (const auto& [query, index] : runtime.correlated_indexes) {
    (void)query;
    if (index != nullptr) {
      correlated_distinct_keys_ += index->parameter_keys_seen.size() +
                                   index->parameter_int_keys_seen.size() +
                                   index->preagg_distinct_keys +
                                   (index->null_parameter_seen ? 1 : 0);
    }
  }
  initialized_ = true;
  return Status::kSuccess;
}

RelationalExecutor::~RelationalExecutor() {
  if (context_->execution_runtime() == runtime_keep_.get()) {
    context_->set_execution_runtime(nullptr);
  }
}

size_t RelationalExecutor::NextBatch(DataChunk* destination, size_t max_rows) {
  destination->Reset();
  if (!GetStatus().ok() || max_rows == 0) {
    return 0;
  }
  if (!initialized_) {
    const Status st = Initialize();
    initialized_ = true;
    if (st != Status::kSuccess) {
      FailWith(st);
      return 0;
    }
  }
  const Status stream_status = StreamRelationNextBatch(
      columnar_, output_schema_, &columnar_chunk_idx_, &columnar_row_in_chunk_,
      &rows_, &offset_, &spill_files_, &spill_file_idx_, &spill_reader_,
      destination, max_rows);
  if (stream_status != Status::kSuccess) {
    FailWith(stream_status);
    return 0;
  }
  return destination->Size();
}

void RelationalExecutor::Dump(std::ostream& output, int /*indent*/) const {
  if (!initialized_) {
    output << "RelationalExecutor(not executed)";
    return;
  }
  const ExecutionRuntime empty_rt;
  const ExecutionRuntime& rt = runtime_keep_ ? *runtime_keep_ : empty_rt;
  output << "RelationalExecutor(materialized=" << total_row_count_
         << ", hash_joins=" << hash_joins_
         << ", hybrid_hash_joins=" << hybrid_hash_joins_
         << ", in_memory_hash_joins=" << in_memory_hash_joins_
         << ", nested_loop_joins=" << nested_loop_joins_
         << ", join_comparisons=" << join_comparisons_
         << ", peak_intermediate_rows=" << peak_intermediate_rows_
         << ", relation_spills=" << rt.relation_spills
         << ", correlated_index_builds=" << rt.correlated_index_builds
         << ", prebuilt_exists_index_builds=" << rt.prebuilt_exists_index_builds
         << ", prebuilt_exists_index_rows=" << rt.prebuilt_exists_index_rows
         << ", prebuilt_exists_keys=" << rt.prebuilt_exists_keys
         << ", correlated_index_probes=" << rt.correlated_index_probes
         << ", correlated_result_cache_hits=" << rt.correlated_result_cache_hits
         << ", shared_exists_build_reuses=" << rt.shared_exists_build_reuses
         << ", correlated_distinct_keys=" << correlated_distinct_keys_
         << ", uncorrelated_cache_hits=" << rt.uncorrelated_cache_hits
         << ", uncorrelated_hash_builds=" << rt.uncorrelated_hash_builds
         << ", uncorrelated_hash_probes=" << rt.uncorrelated_hash_probes
         << ", exists_short_circuit_queries=" << rt.exists_short_circuit_queries
         << ", correlated_domain_filter_builds="
         << rt.correlated_domain_filter_builds << ", scan_ms=" << rt.scan_ms
         << ", filter_ms=" << rt.filter_ms << ", join_ms=" << rt.join_ms
         << ", project_ms=" << rt.project_ms << ", sort_ms=" << rt.sort_ms
         << ", topn_finish_uses=" << rt.topn_finish_uses
         << ", topn_finish_capacity=" << rt.topn_finish_capacity
         << ", topn_finish_input_rows=" << rt.topn_finish_input_rows
         << ", planning_ms=" << rt.planning_ms
         << ", join_estimate_ms=" << rt.join_estimate_ms
         << ", dictionary_aggregations=" << rt.dictionary_aggregations
         << ", dictionary_summary_aggregations="
         << rt.dictionary_summary_aggregations
         << ", dictionary_aggregate_rows=" << rt.dictionary_aggregate_rows
         << ", partitioned_dictionary_aggregations="
         << rt.partitioned_dictionary_aggregations
         << ", partitioned_numeric_aggregations="
         << rt.partitioned_numeric_aggregations
         << ", aggregate_ms=" << rt.aggregate_ms
         << ", grouped_join_fusions=" << rt.grouped_join_fusions
         << ", pushed_group_rows=" << rt.pushed_group_rows
         << ", pushed_group_joins=" << rt.pushed_group_joins
         << ", transfer_seed_rows=" << rt.transfer_seed_rows
         << ", transfer_scan_tested=" << rt.transfer_scan_tested
         << ", transfer_scan_rejected=" << rt.transfer_scan_rejected
         << ", streamed_grouped_joins=" << rt.streamed_grouped_joins
         << ", selective_index_scans=" << rt.selective_index_scans
         << ", selective_index_rows=" << rt.selective_index_rows
         << ", search_index_scans=" << rt.search_index_scans
         << ", search_index_candidates=" << rt.search_index_candidates
         << ", search_index_fallbacks=" << rt.search_index_fallbacks
         << ", search_index_postings=" << rt.search_index_postings
         << ", search_index_posting_ms=" << rt.search_index_posting_ms
         << ", search_index_fetch_ms=" << rt.search_index_fetch_ms
         << ", base_scan_cache_hits=" << rt.base_scan_cache_hits
         << ", aggregate_input_rows=" << rt.aggregate_input_rows
         << ", aggregate_groups=" << rt.aggregate_groups
         << ", aggregate_updates=" << rt.aggregate_updates
         << ", scan_rows=" << rt.scan_rows
         << ", scan_output_rows=" << rt.scan_output_rows
         << ", execute_ms=" << rt.execute_ms
         << ", boundary_ms=" << rt.boundary_ms
         << ", build_input_ms=" << rt.build_input_ms
         << ", window_ms=" << rt.window_ms
         << ", window_layout_ms=" << rt.window_layout_ms
         << ", window_input_rows=" << rt.window_input_rows
         << ", rank_bounds=" << rt.rank_bounds
         << ", deferred_materialize_ms=" << rt.deferred_materialize_ms
         << ", scan_values_decoded=" << rt.scan_values_decoded
         << ", scan_values_available=" << rt.scan_values_available << ")";
  if (rt.key_filter_keys != 0) {
    const char* rf_type =
        (rt.key_filter_minmax != 0 && rt.key_filter_bloom != 0)
            ? "min_max+bloom"
            : (rt.key_filter_minmax != 0
                   ? "min_max"
                   : (rt.key_filter_bloom != 0 ? "bloom" : "exact_set"));
    output << "\nRuntimeFilter type=" << rf_type
           << " keys=" << rt.key_filter_keys << " bytes=" << rt.key_filter_bytes
           << " scans=" << rt.key_filter_scans
           << "\nprobe_rows_rejected=" << rt.key_filter_rejected
           << "\nprobe_rows_null_rejected=" << rt.key_filter_null_rejected;
  }
  if (rt.aggregate_input_rows != 0) {
    output << "\nAggregate input_rows=" << rt.aggregate_input_rows
           << " groups=" << rt.aggregate_groups
           << " updates=" << rt.aggregate_updates;
  }
  output << "\nMemoryPeak rows=" << peak_intermediate_rows_
         << " relation_spills=" << rt.relation_spills;
  if (rt.empty_build_short_circuit) {
    output << "\nEmptyBuildShortCircuit probe_opened=false";
  }
  if (rt.null_aware_anti_build_contains_null) {
    output << "\nAntiHashJoin early_termination=build_contains_null";
  }
}

void RelationalExecutor::Explain(std::ostream& output, int /*indent*/) const {
  output << "Relational Physical Plan (heuristic estimate; selected route)\n";
  // EXPLAIN must describe the same safe derived-table rewrites used by the
  // executable path.  Keep this local to presentation: the original parsed
  // statement remains owned by the executor and runtime cache keys continue
  // to use the original statement objects.
  std::shared_ptr<SelectStatement> explain_statement;
  const SelectStatement* effective = statement_.get();
  size_t collapsed_boundaries = 0;
  std::vector<std::string> pushed_derived_predicates;
  std::vector<std::pair<std::string, size_t>> union_pushdowns;
  const auto clean_predicate = [](const Expression& expr) {
    std::string text = expr ? expr->ToString() : std::string();
    if (text.size() >= 2 && text.front() == '(' && text.back() == ')') {
      text = text.substr(1, text.size() - 2);
    }
    return text;
  };
  // Execution materializes the statement's WITH entries into the inherited
  // CTE map before boundary-flattening the body, so a derived source whose
  // inner scan names a CTE is refused the flatten. Mirror that guard with
  // the WITH names alone: OptimizeDerivedBoundaries only calls contains()
  // on the map, never dereferences the relations.
  relational_detail::CteMap explain_ctes;
  for (const auto& [name, query] : statement_->WithQueries()) {
    (void)query;
    explain_ctes.emplace(name, nullptr);
  }
  while (true) {
    const bool had_derived_source = effective->Sources().size() == 1 &&
                                    effective->Sources()[0].query != nullptr;
    std::vector<Expression> outer_where_before;
    std::vector<Expression> inner_where_before;
    std::vector<Expression> inner_qualify_before;
    size_t union_branches_before = 0;
    if (had_derived_source) {
      const SelectStatement& derived = *effective->Sources()[0].query;
      // Preserve grouped multi-table derived boundaries without an outer WHERE
      // (e.g. TPC-H Q8/Q9) so EXPLAIN keeps the named SubqueryScan visible.
      if (derived.WhereClause() && !effective->WhereClause() &&
          !effective->GroupBy().empty()) {
        break;
      }
      outer_where_before = SplitConjuncts(effective->WhereClause());
      inner_where_before = SplitConjuncts(derived.WhereClause());
      inner_qualify_before = SplitConjuncts(derived.Qualify());
      if (!derived.UnionAll().empty()) {
        union_branches_before = derived.UnionAll().size() + 1;
      }
    }
    std::shared_ptr<SelectStatement> next =
        relational_detail::OptimizeDerivedBoundaries(*effective, explain_ctes,
                                                     context_);
    if (!next) {
      break;
    }
    explain_statement = std::move(next);
    effective = explain_statement.get();
    const bool still_has_derived_source =
        effective->Sources().size() == 1 &&
        effective->Sources()[0].query != nullptr;
    if (had_derived_source && !still_has_derived_source) {
      ++collapsed_boundaries;
    } else if (had_derived_source && still_has_derived_source) {
      const std::vector<Expression> outer_where_after =
          SplitConjuncts(effective->WhereClause());
      if (outer_where_after.size() < outer_where_before.size()) {
        const SelectStatement& after_derived = *effective->Sources()[0].query;
        const std::vector<Expression> inner_where_after =
            SplitConjuncts(after_derived.WhereClause());
        const std::vector<Expression> inner_qualify_after =
            SplitConjuncts(after_derived.Qualify());
        if (union_branches_before > 0) {
          std::unordered_set<std::string> remaining_outer;
          for (const Expression& expr : outer_where_after) {
            remaining_outer.insert(clean_predicate(expr));
          }
          for (const Expression& expr : outer_where_before) {
            std::string text = clean_predicate(expr);
            if (!text.empty() && !remaining_outer.contains(text)) {
              union_pushdowns.emplace_back(std::move(text),
                                           union_branches_before);
            }
          }
        } else {
          auto append_tail = [&](const std::vector<Expression>& after,
                                 size_t start) {
            for (size_t i = start; i < after.size(); ++i) {
              if (std::string text = clean_predicate(after[i]); !text.empty()) {
                pushed_derived_predicates.push_back(std::move(text));
              }
            }
          };
          if (inner_where_after.size() > inner_where_before.size()) {
            append_tail(inner_where_after, inner_where_before.size());
          } else if (inner_qualify_after.size() > inner_qualify_before.size()) {
            append_tail(inner_qualify_after, inner_qualify_before.size());
          }
        }
      }
    }
  }
  if (collapsed_boundaries > 0) {
    const size_t projection_depth =
        relational_detail::FlattenableProjectionDepth(*statement_);
    output << "  ProjectCollapse levels="
           << std::max(collapsed_boundaries + 1, projection_depth + 1) << '\n';
  }
  for (const auto& [predicate, branches] : union_pushdowns) {
    output << "  PredicatePushdown " << predicate << " branches=" << branches
           << '\n';
  }
  WriteEstimatedPhysicalPlan(*context_, *effective, output, 2);
  // A predicate that reaches the base scan or moves across a derived-table
  // boundary via OptimizeDerivedBoundaries is surfaced in EXPLAIN so the
  // displayed plan reflects the executable pushdown.
  if (!pushed_derived_predicates.empty()) {
    output << "  PredicateMoveAround\n";
    for (const std::string& predicate : pushed_derived_predicates) {
      output << "  " << predicate << " below Subquery\n";
    }
  } else if (collapsed_boundaries > 0 &&
             relational_detail::FlattenableProjectionDepth(*statement_) > 1 &&
             statement_->WhereClause() && effective->WhereClause()) {
    std::string predicate = clean_predicate(effective->WhereClause());
    output << "  PredicateMoveAround\n"
           << "  " << predicate << " below Subquery\n";
  }
  if (initialized_) {
    const ExecutionRuntime empty_rt;
    const ExecutionRuntime& rt = runtime_keep_ ? *runtime_keep_ : empty_rt;
    output << "Actual Joins: hybrid_hash_joins=" << hybrid_hash_joins_
           << " in_memory_hash_joins=" << in_memory_hash_joins_
           << " nested_loop_joins=" << nested_loop_joins_
           << " relation_spills=" << rt.relation_spills << '\n';
    if (rt.inner_hash_build_rows != 0) {
      output << "InnerHashBuild rows=" << rt.inner_hash_build_rows
             << " index_estimate_bytes=" << rt.inner_hash_index_estimate_bytes
             << " left_builds=" << rt.inner_hash_left_builds
             << " spilled_probe_rows=" << rt.inner_hash_spilled_probe_rows
             << '\n';
    }
    if (rt.uncorrelated_cache_hits > 0) {
      output << "ScalarSubquery executions=1 cache_hits="
             << rt.uncorrelated_cache_hits << '\n';
    }
    if (rt.correlated_index_probes > 0 && correlated_distinct_keys_ > 0) {
      const size_t duplicate_parameter_probes =
          rt.correlated_index_probes > correlated_distinct_keys_
              ? rt.correlated_index_probes - correlated_distinct_keys_
              : 0;
      output << "CorrelatedCache distinct_keys=" << correlated_distinct_keys_
             << " probes=" << rt.correlated_index_probes
             << " hits=" << duplicate_parameter_probes
             << " result_cache_hits=" << rt.correlated_result_cache_hits
             << '\n';
    }
  }
}

}  // namespace tinylamb
