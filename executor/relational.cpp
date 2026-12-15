/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/relational.hpp"

#include <algorithm>
#include <array>
#include <atomic>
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
#include "common/scope_exit.hpp"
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
#include "expression/lambda_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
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

namespace rg = std::ranges;
using BinOp = BinaryOperation;
using ER = ExecutionRuntime;
using Expr = Expression;
using ExprVec = std::vector<Expression>;
using OptRel = std::optional<Relation>;
using OptRels = std::optional<std::vector<Relation>>;
using OptSlot = std::optional<slot_t>;
using SK = SetOperationKind;
using Stmt = SelectStatement;
using TT = TypeTag;
using VT = ValueType;
template <typename T>
using Vec = std::vector<T>;
template <typename T>
using Opt = std::optional<T>;
template <typename T>
using Sp = std::shared_ptr<T>;
using Str = std::string;
using SV = std::string_view;
using Txn = TransactionContext;
using CN = ColumnName;
using Src = SelectSource;
using NE = NamedExpression;
using JT = JoinType;
using std::nullopt;

Status InvArg(Str msg) {
  return StatusError(StatusCode::kInvalidArgument, std::move(msg));
}

Schema QualifyIf(const Schema& s, const Str& q) {
  return q.empty() ? s : QualifySchema(s, q);
}

Vec<Str> SchemaColNames(const Schema& s) {
  Vec<Str> out;
  out.reserve(s.ColumnCount());
  for (size_t i = 0; i < s.ColumnCount(); ++i) {
    out.push_back(s.GetColumn(i).Name().name);
  }
  return out;
}

void ClearQueryModifiers(Stmt& s) {
  s.SetOrderBy({});
  s.SetLimit(nullopt);
  s.SetOffset(0);
}

bool SelectListHasAgg(const Stmt& s) {
  return rg::any_of(s.SelectList(), [](const NE& it) {
    return ContainsAggregate(it.expression);
  });
}

bool IsInnerLikeSource(const Src& s, bool allow_any_join) {
  return (allow_any_join || s.join_type == JT::kInner ||
          s.join_type == JT::kCross) &&
         !s.unnest && !s.sample && !s.is_lateral && !s.from_nested_join &&
         s.using_columns.empty() && !ContainsQuery(s.join_condition);
}

bool IsSignedIntOrDate(const Column& c) {
  return c.Type() == VT::kDate || (c.Type() == VT::kInt64 && !c.IsUnsigned());
}

Opt<Stmt> GroupDistinctSetInput(const Stmt& s) {
  if (s.Sources().size() < 2 || !s.GroupBy().empty() ||
      s.SelectList().empty() || s.HasLimit() || s.Offset() != 0 ||
      s.WithTies() || s.ForUpdate() || s.Having() || s.Qualify() ||
      s.HasDistinctOn() || !s.UnionAll().empty() || s.GetSetOperationTree() ||
      !s.WithQueries().empty() || HasWindowFunctions(s) ||
      StatementContainsVolatileFunction(s)) {
    return nullopt;
  }
  ExprVec keys;
  for (const auto& it : s.SelectList()) {
    if (!it.expression || it.expression->Type() != TT::kColumnValue ||
        it.expression->AsColumnValue().GetColumnName().name == "*" ||
        it.expression->AsColumnValue().GetColumnName().name.empty()) {
      return nullopt;
    }
    keys.push_back(it.expression);
  }
  Stmt grouped(s);
  grouped.SetGroupBy(std::move(keys));
  grouped.SetDistinct(false);
  return grouped;
}

bool NameMatchedUnion(const SetOperationMatch& match) {
  return match.by_name || match.corresponding || !match.columns.empty();
}

Opt<Vec<Str>> StaticTermNames(const Stmt& statement) {
  Vec<Str> names;
  names.reserve(statement.SelectList().size());
  for (const NE& item : statement.SelectList()) {
    if (item.name == "*" || item.star_modifiers != nullptr) {
      return nullopt;
    }
    names.push_back(item.name);
  }
  return names;
}

bool ContainsColumnName(const Vec<Str>& names, SV wanted) {
  return rg::any_of(names, [&](const Str& candidate) {
    return IdentifierEquals(candidate, wanted);
  });
}

StatusOr<Vec<size_t>> ResolveNameAlignment(const Vec<Str>& targets,
                                           const Schema& source, bool strict,
                                           const Str& context) {
  Vec<size_t> alignment;
  alignment.reserve(targets.size());
  const auto align_err = [&](SV a, SV b, SV c = {}) {
    return InvArg(context + Str(a) + Str(b) + Str(c));
  };
  for (const Str& wanted : targets) {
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
      const Str& name = source.GetColumn(i).Name().name;
      if (!ContainsColumnName(targets, name)) {
        return align_err(" produces column ", name,
                         " that the working table does not name");
      }
    }
  }
  return alignment;
}

bool StatementReferencesCte(  // NOLINT(misc-no-recursion)
    const Stmt& stmt, SV cte_name);

bool ExpressionReferencesCte(  // NOLINT(misc-no-recursion)
    const Expr& expr, SV cte_name) {
  if (!expr) {
    return false;
  }
  if (expr->Type() == TT::kQueryExp) {
    const QueryExpression& qe = expr->AsQueryExpression();
    if (qe.Query() != nullptr &&
        StatementReferencesCte(*qe.Query(), cte_name)) {
      return true;
    }
    return ExpressionReferencesCte(qe.Test(), cte_name);
  }
  return rg::any_of(ExpressionChildren(expr), [&](const Expr& child) {
    return ExpressionReferencesCte(child, cte_name);
  });
}

bool SetOpNodeReferencesCte(  // NOLINT(misc-no-recursion)
    const SetOperationTree* node, const Stmt* self, SV cte_name) {
  if (node == nullptr) {
    return false;
  }
  if (node->first != nullptr && node->first.get() != self &&
      StatementReferencesCte(*node->first, cte_name)) {
    return true;
  }
  return rg::any_of(node->branches, [&](const auto& branch) {
    return branch != nullptr && branch.get() != self &&
           StatementReferencesCte(*branch, cte_name);
  });
}

bool StatementReferencesCte(  // NOLINT(misc-no-recursion)
    const Stmt& stmt, SV cte_name) {
  const auto check_with_entry = [&](const Str& with_name,
                                    const Sp<Stmt>& with_body) -> Opt<bool> {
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
    return nullopt;
  };
  if (!stmt.WithQueryOrder().empty()) {
    for (const Str& with_name : stmt.WithQueryOrder()) {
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
  const auto ref_e = [&](const Expr& e) {
    return ExpressionReferencesCte(e, cte_name);
  };
  const auto ref_item = [&](const auto& x) { return ref_e(x.expression); };
  const auto ref_stmt = [&](const auto& s) {
    return s != nullptr && StatementReferencesCte(*s, cte_name);
  };
  return rg::any_of(stmt.Sources(),
                    [&](const Src& src) {
                      return (src.query != nullptr
                                  ? StatementReferencesCte(*src.query, cte_name)
                                  : (!src.table.empty() &&
                                     IdentifierEquals(src.table, cte_name))) ||
                             ref_e(src.join_condition) || ref_e(src.unnest);
                    }) ||
         ref_e(stmt.WhereClause()) || ref_e(stmt.Having()) ||
         ref_e(stmt.Qualify()) || rg::any_of(stmt.SelectList(), ref_item) ||
         rg::any_of(stmt.GroupBy(), ref_e) ||
         rg::any_of(stmt.DistinctOn(), ref_e) ||
         rg::any_of(stmt.OrderBy(), ref_item) ||
         rg::any_of(stmt.UnionAll(), ref_stmt) ||
         SetOpNodeReferencesCte(stmt.GetSetOperationTree().get(), &stmt,
                                cte_name);
}

Vec<const Stmt*> PrepareSetTerms(const Stmt& head,
                                 const Vec<Sp<Stmt>>& branches,
                                 bool distinct_inputs,
                                 std::deque<Stmt>* owned) {
  Vec<const Stmt*> ptrs;
  ptrs.reserve(1 + branches.size());
  auto add = [&](const Stmt& part) {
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

void EnsureSharedBaseCache(ER* rt, const Stmt& stmt) {
  if (rt != nullptr && !rt->shared_base_cache &&
      (!rt->reusable_base_relations.empty() || !stmt.WithQueries().empty() ||
       !stmt.UnionAll().empty() || stmt.GetSetOperationTree() != nullptr)) {
    rt->shared_base_cache = std::make_shared<SharedBaseRelationCache>();
  }
}

Status TryCoerceCell(Value& value, VT target, bool allow_varchar,
                     bool* invalid_date) {
  *invalid_date = false;
  if (target == VT::kDouble && value.type == VT::kInt64) {
    value = Value(
        value.IsUnsigned()
            ? static_cast<double>(static_cast<uint64_t>(value.value.int_value))
            : static_cast<double>(value.value.int_value));
    return Status::kSuccess;
  }
  if (target == VT::kDate && value.type == VT::kVarChar) {
    StatusOr<Value> dv = Value::TryDate(value.value.varchar_value);
    if (!dv.HasValue()) {
      *invalid_date = true;
      return dv.GetStatus();
    }
    value = dv.MoveValue();
    return Status::kSuccess;
  }
  if (allow_varchar && target == VT::kVarChar &&
      (value.type == VT::kInt64 || value.type == VT::kDouble ||
       value.type == VT::kDate)) {
    value = Value(value.AsString());
    return Status::kSuccess;
  }
  return Status::kInvalidArgument;
}

}  // namespace

StatusOr<Relation> ExecuteRecursiveCte(Txn& context, const Str& name,
                                       const Stmt& body, const Scope* outer,
                                       const CteMap& inherited_ctes,
                                       const RecursiveDepthSpec* depth_spec) {
  constexpr size_t kMaxIterations = 1024;
  constexpr size_t kMaxRows = 10'000'000;
  if (body.UnionAll().empty() ||
      (depth_spec == nullptr && !StatementReferencesCte(body, name))) {
    return ExecuteQuery(context, body, outer, inherited_ctes);
  }
  const auto cte_err = [&](SV suffix) {
    return InvArg("recursive CTE " + name + Str(suffix));
  };
  const auto& tree = body.GetSetOperationTree();
  const bool use_grouped_tree = tree != nullptr && tree->grouped &&
                                tree->first != nullptr &&
                                !StatementReferencesCte(*tree->first, name);
  const auto& union_branches =
      use_grouped_tree ? tree->branches : body.UnionAll();
  Stmt anchor = use_grouped_tree ? *tree->first : body;
  if (!use_grouped_tree) {
    anchor.ClearUnionAll();
    ClearQueryModifiers(anchor);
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
  const SK default_kind = body.UnionDistinct() ? SK::kUnion : SK::kUnionAll;
  bool distinct = body.UnionDistinct();
  Vec<SetOperationMatch> term_matches;
  term_matches.reserve(union_branches.size());
  for (size_t i = 0; i < union_branches.size(); ++i) {
    const SK kind = i < raw_kinds.size() ? raw_kinds[i] : default_kind;
    if (kind != SK::kUnionAll && kind != SK::kUnion) {
      return cte_err(" only supports UNION ALL and UNION DISTINCT");
    }
    distinct |= kind == SK::kUnion;
    if (!use_grouped_tree) {
      term_matches.push_back(body.MatchFor(i));
    } else if (const auto& tm = tree->matches;
               i < tm.size() &&
               (body.HasExplicitMatches() || NameMatchedUnion(tm[i]))) {
      term_matches.push_back(tm[i]);
    } else {
      SetOperationMatch fb;
      fb.by_name = body.UnionByName();
      term_matches.push_back(fb);
    }
  }
  const Vec<Str> working_names = SchemaColNames(anchor_result.schema);
  if (rg::any_of(term_matches, NameMatchedUnion)) {
    for (size_t i = 0; i < term_matches.size(); ++i) {
      const SetOperationMatch& match = term_matches[i];
      if (!NameMatchedUnion(match)) {
        continue;
      }
      const auto term_names = union_branches[i] != nullptr
                                  ? StaticTermNames(*union_branches[i])
                                  : nullopt;
      for (const Str& listed : match.columns) {
        if (!ContainsColumnName(working_names, listed)) {
          return cte_err(" has no column " + listed + " to match by name");
        }
      }
      for (const Str& wanted : working_names) {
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
        for (const Str& cand : *term_names) {
          if (cand.empty() || !ContainsColumnName(working_names, cand)) {
            return cte_err(
                " term produces a column the anchor does not name: " +
                (cand.empty() ? Str("<unnamed>") : cand));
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
    result.schema =
        result.schema + Schema("", {Column(depth_spec->column, VT::kInt64)});
  }
  Relation delta(context.execution_runtime());
  delta.schema = result.schema;
  Vec<VT> column_types(working_names.size());
  for (size_t i = 0; i < working_names.size(); ++i) {
    column_types[i] = result.schema.GetColumn(i).Type();
  }
  auto adopt_column_type = [&](size_t col_idx, VT resolved) {
    column_types[col_idx] = resolved;
    Vec<Column> cols;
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
      if (column_types[i] == VT::kNull && !row.values_[i].IsNull()) {
        adopt_column_type(i, row.values_[i].type);
      }
    }
    emit_row(row, 0, &delta, true);
  }));
  Vec<size_t> anchor_branches;
  Vec<size_t> recursive_branches;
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
    Vec<size_t> alignment;
    if (name_matched) {
      ASSIGN_OR_RETURN(
          Vec<size_t>, resolved,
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
          const VT target = column_types[c];
          if (target == VT::kNull) {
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
    Str suffix = " exceeded maximum iteration limit (" +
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

bool SourceReachesRows(Txn& context, const Src& source, const CteMap& ctes,
                       uint64_t min_rows) {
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

bool BranchHasLargeDataScan(Txn& context, const Stmt& stmt,
                            const CteMap& ctes) {
  for (const Src& source : stmt.Sources()) {
    if (source.query ? BranchHasLargeDataScan(context, *source.query, ctes)
                     : SourceReachesRows(context, source, ctes, 65536)) {
      return true;
    }
  }
  return rg::any_of(stmt.WithQueries(), [&](const auto& entry) {
    return entry.second != nullptr &&
           BranchHasLargeDataScan(context, *entry.second, ctes);
  });
}

bool BranchLooksNonTrivial(Txn& context, const Stmt& stmt, const CteMap& ctes) {
  if (stmt.Sources().size() > 1 || !stmt.UnionAll().empty() ||
      stmt.GetSetOperationTree() != nullptr || !stmt.WithQueries().empty() ||
      HasWindowFunctions(stmt) ||
      (stmt.WhereClause() && ContainsQuery(stmt.WhereClause()))) {
    return true;
  }
  return rg::any_of(stmt.Sources(), [&](const Src& source) {
    return source.query != nullptr ||
           SourceReachesRows(context, source, ctes, 256);
  });
}

constexpr auto kRuntimeSizeCounters =
    std::to_array<size_t ER::*>({&ER::shared_exists_build_reuses,
                                 &ER::correlated_index_builds,
                                 &ER::prebuilt_exists_index_builds,
                                 &ER::prebuilt_exists_index_rows,
                                 &ER::prebuilt_exists_keys,
                                 &ER::correlated_index_probes,
                                 &ER::correlated_result_cache_hits,
                                 &ER::uncorrelated_cache_hits,
                                 &ER::uncorrelated_hash_builds,
                                 &ER::uncorrelated_hash_probes,
                                 &ER::exists_short_circuit_queries,
                                 &ER::topn_finish_uses,
                                 &ER::topn_finish_input_rows,
                                 &ER::base_scan_cache_hits,
                                 &ER::aggregate_input_rows,
                                 &ER::aggregate_groups,
                                 &ER::aggregate_updates,
                                 &ER::partitioned_aggregate_merges,
                                 &ER::partitioned_numeric_aggregations,
                                 &ER::dictionary_aggregations,
                                 &ER::dictionary_summary_aggregations,
                                 &ER::dictionary_aggregate_rows,
                                 &ER::partitioned_dictionary_aggregations,
                                 &ER::typed_parallel_aggregations,
                                 &ER::grouped_join_fusions,
                                 &ER::pushed_group_rows,
                                 &ER::pushed_group_joins,
                                 &ER::transfer_seed_rows,
                                 &ER::transfer_scan_tested,
                                 &ER::transfer_scan_rejected,
                                 &ER::streamed_grouped_joins,
                                 &ER::selective_index_scans,
                                 &ER::selective_index_rows,
                                 &ER::search_index_scans,
                                 &ER::search_index_candidates,
                                 &ER::search_index_fallbacks,
                                 &ER::search_index_postings,
                                 &ER::relation_spills,
                                 &ER::window_input_rows,
                                 &ER::rank_bounds,
                                 &ER::scan_rows,
                                 &ER::scan_output_rows,
                                 &ER::scan_values_decoded,
                                 &ER::scan_values_available,
                                 &ER::inner_hash_build_rows,
                                 &ER::inner_hash_index_estimate_bytes,
                                 &ER::inner_hash_left_builds,
                                 &ER::inner_hash_spilled_probe_rows,
                                 &ER::key_filter_scans,
                                 &ER::key_filter_keys,
                                 &ER::key_filter_rejected,
                                 &ER::key_filter_null_rejected,
                                 &ER::key_filter_minmax,
                                 &ER::key_filter_bloom,
                                 &ER::key_filter_bytes,
                                 &ER::correlated_domain_filter_builds});

constexpr auto kRuntimeDoubleCounters = std::to_array<double ER::*>(
    {&ER::search_index_posting_ms, &ER::search_index_fetch_ms, &ER::scan_ms,
     &ER::filter_ms, &ER::join_ms, &ER::project_ms, &ER::sort_ms,
     &ER::boundary_ms, &ER::build_input_ms, &ER::window_ms,
     &ER::window_layout_ms, &ER::deferred_materialize_ms, &ER::aggregate_ms,
     &ER::planning_ms, &ER::join_estimate_ms});

void MergeWorkerRuntimeIntoParent(ER& worker, ER* parent) {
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

bool BranchContainsForUpdate(const Stmt& stmt) {
  if (stmt.ForUpdate()) {
    return true;
  }
  const auto has_fu = [](const Sp<Stmt>& s) {
    return s != nullptr && BranchContainsForUpdate(*s);
  };
  const auto& tree = stmt.GetSetOperationTree();
  return rg::any_of(stmt.Sources(),
                    [&](const auto& s) { return has_fu(s.query); }) ||
         rg::any_of(stmt.WithQueries(),
                    [&](const auto& e) { return has_fu(e.second); }) ||
         rg::any_of(stmt.UnionAll(), has_fu) ||
         (tree != nullptr &&
          (has_fu(tree->first) || rg::any_of(tree->branches, has_fu)));
}

template <typename Fn>
Status RunParallelStatus(size_t workers, Fn&& fn) {
  if (workers <= 1) {
    return fn(0);
  }
  Vec<Status> errs(workers, Status::kSuccess);
  RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) { errs[w] = fn(w); }));
  for (const Status& err : errs) {
    RETURN_IF_FAIL(err);
  }
  return Status::kSuccess;
}

Status TickTimeout(size_t& iter) {
  return (iter++ & 4095U) == 0 ? Transaction::CheckThreadStatementTimeout()
                               : Status(Status::kSuccess);
}

Str SourceQual(const Src& src) {
  return src.alias.empty() ? src.table : src.alias;
}

}  // namespace

StatusOr<OptRels> TryExecuteBranchesParallel(
    Txn& context, std::span<const Stmt* const> branches, const CteMap& ctes,
    bool /*columnar_output*/) {
  if (platform::EnvTruthy("TINYLAMB_DISABLE_PARALLEL_BRANCHES") ||
      branches.size() < 2 || rg::any_of(ctes, [](const auto& e) {
        return e.second != nullptr && e.second->HasSpill();
      })) {
    return OptRels{};
  }
  const size_t avail = ParallelWorkerCount(256);
  if (avail < 2) {
    return OptRels{};
  }
  size_t non_trivial = 0;
  for (const Stmt* b : branches) {
    if (b == nullptr || StatementContainsVolatileFunction(*b) ||
        BranchContainsForUpdate(*b) ||
        BranchHasLargeDataScan(context, *b, ctes)) {
      return OptRels{};
    }
    non_trivial += BranchLooksNonTrivial(context, *b, ctes) ? 1 : 0;
  }
  if (non_trivial < 2) {
    return OptRels{};
  }
  const size_t count = branches.size();
  const size_t team_size = std::min(count, avail);
  ER* const parent_rt = context.execution_runtime();
  ER* const saved_raw_rt = context.raw_execution_runtime();
  Vec<ER> worker_rts(count);
  if (parent_rt != nullptr) {
    if (!parent_rt->shared_base_cache) {
      parent_rt->shared_base_cache =
          std::make_shared<SharedBaseRelationCache>();
    }
    for (auto& wr : worker_rts) {
      wr.root_statement = parent_rt->root_statement;
      wr.reusable_base_relations = parent_rt->reusable_base_relations;
      wr.reusable_projections = parent_rt->reusable_projections;
      wr.grouping_rank_limit = parent_rt->grouping_rank_limit;
      wr.shared_base_cache = parent_rt->shared_base_cache;
    }
  }
  Vec<OptRel> results(count);
  std::atomic<size_t> next_branch{0};
  std::atomic<size_t> active_workers{team_size};
  if (saved_raw_rt != nullptr) {
    context.set_execution_runtime(nullptr);
  }
  const ScopeExit reset_guard([&]() noexcept {
    if (saved_raw_rt != nullptr) {
      context.set_execution_runtime(saved_raw_rt);
    }
  });
  Txn::ScopedRuntimeOverride clear_tls(context, nullptr);
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  RETURN_IF_FAIL(RunParallelStatus(team_size, [&](size_t) -> Status {
    Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
    ScopedQueryParallelismBudget budget(&active_workers, avail);
    const ScopeExit dec([&]() noexcept {
      active_workers.fetch_sub(1, std::memory_order_acq_rel);
    });
    Status err{Status::kSuccess};
    for (size_t b = next_branch.fetch_add(1, std::memory_order_relaxed);
         b < count; b = next_branch.fetch_add(1, std::memory_order_relaxed)) {
      try {
        Txn::ScopedRuntimeOverride rt_guard(context, &worker_rts[b]);
        ASSIGN_OR_RETURN(Relation, rel,
                         ExecuteQuery(context, *branches[b], nullptr, ctes));
        rel.set_runtime(parent_rt);
        results[b].emplace(std::move(rel));
      } catch (const std::exception& e) {
        if (err.ok()) {
          err = StatusError(StatusCode::kRuntimeError, e.what());
        }
      } catch (...) {
        if (err.ok()) {
          err =
              StatusError(StatusCode::kRuntimeError, "parallel branch failed");
        }
      }
    }
    return err;
  }));
  Vec<Relation> output;
  output.reserve(count);
  for (size_t b = 0; b < count; ++b) {
    MergeWorkerRuntimeIntoParent(worker_rts[b], parent_rt);
    if (!results[b].has_value()) {
      return StatusError(StatusCode::kRuntimeError,
                         "missing parallel branch output");
    }
    output.push_back(
        std::move(*results[b]));  // NOLINT(bugprone-unchecked-optional-access)
  }
  return OptRels(std::move(output));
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
  if (value.type == VT::kVarChar) {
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
  if (value.type == VT::kArray) {
    size_t seed =
        std::hash<Value>{}(Value::Array({}, value.ArrayElementSqlType()));
    for (const Value& element : value.ArrayElements()) {
      seed = HashCombine64(seed, SetFoldValueHash(element, depth + 1));
    }
    return seed;
  }
  if (value.type == VT::kStruct) {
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
  if (left.type == VT::kStruct && right.type == VT::kStruct) {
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
  if (left.type == VT::kArray && right.type == VT::kArray) {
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

StatusOr<VT> CommonSetFoldType(VT left, VT right) {
  if (left == VT::kNull) {
    return right;
  }
  if (right == VT::kNull || left == right) {
    return left;
  }
  if ((left == VT::kInt64 && right == VT::kDouble) ||
      (left == VT::kDouble && right == VT::kInt64)) {
    return VT::kDouble;
  }
  if ((left == VT::kDate && right == VT::kVarChar) ||
      (right == VT::kDate && left == VT::kVarChar)) {
    return VT::kDate;
  }
  return InvArg("set operation inputs have incompatible types");
}

Status CoerceSetFoldRow(Row& row, std::span<const VT> common_types) {
  for (size_t col = 0; col < row.values_.size(); ++col) {
    Value& value = row.values_[col];
    if (value.IsNull() || value.type == common_types[col]) {
      continue;
    }
    bool bad_date = false;
    if (Status st = TryCoerceCell(value, common_types[col], false, &bad_date);
        !st.ok()) {
      return bad_date ? st
                      : InvArg(
                            "set operation value cannot be coerced to "
                            "common type");
    }
  }
  return Status::kSuccess;
}

Status ReduceSetPartitionRows(Vec<Vec<Row>>& sources, SK op, Vec<Row>* out) {
  if (sources.empty()) {
    return Status::kSuccess;
  }
  size_t iter = 0;
  const auto tick = [&]() { return TickTimeout(iter); };
  if (op == SK::kUnionAll) {
    for (auto& src : sources) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      out->insert(out->end(), std::make_move_iterator(src.begin()),
                  std::make_move_iterator(src.end()));
    }
    return Status::kSuccess;
  }
  if (op == SK::kUnion) {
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
  const bool intersect = (op == SK::kIntersect || op == SK::kIntersectAll);
  const bool all = (op == SK::kIntersectAll || op == SK::kExceptAll);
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
  Vec<size_t> picks;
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

Vec<Vec<SpillFile>> MakeSpillGrid(size_t count, size_t partitions) {
  Vec<Vec<SpillFile>> grid(count);
  for (auto& src : grid) {
    src.resize(partitions);
  }
  return grid;
}

Status FoldSetRelations(std::span<Relation*> inputs, SK operation,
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
    Opt<size_t> width;
    Vec<VT> common_types;
    bool needs_coercion = false;
    const auto observe = [&](const Row& row) -> Status {
      if (!width) {
        width = row.values_.size();
        common_types.assign(*width, VT::kNull);
      }
      if (row.values_.size() != *width) {
        return InvArg("set operation inputs must have the same column count");
      }
      for (size_t c = 0; c < *width; ++c) {
        ASSIGN_OR_RETURN(
            VT, common,
            CommonSetFoldType(common_types[c], row.values_[c].type));
        needs_coercion |= common_types[c] != VT::kNull &&
                          !row.values_[c].IsNull() &&
                          common_types[c] != row.values_[c].type;
        common_types[c] = common;
      }
      return Status::kSuccess;
    };
    const size_t count = inputs.size();
    Vec<Vec<Row>> rows(count);
    Vec<Vec<SpillFile>> spills;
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
        Vec<Row>{}.swap(rows[s]);
      }
      charge.ReleaseAll();
      return Status::kSuccess;
    };
    if (rg::any_of(inputs, [](const auto* in) { return in->HasSpill(); })) {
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
      if (operation != SK::kUnionAll && total_rows >= 16384) {
        constexpr size_t kShards = 64;
        const size_t workers = ParallelWorkerCount(total_rows / 4096);
        Vec<Vec<Vec<Row>>> sharded(kShards, Vec<Vec<Row>>(count));
        for (size_t s = 0; s < count; ++s) {
          for (Row& row : rows[s]) {
            sharded[SetFoldRowHash(row) % kShards][s].push_back(std::move(row));
          }
          Vec<Row>{}.swap(rows[s]);
        }
        Vec<Vec<Row>> shard_outs(kShards);
        RETURN_IF_FAIL(RunParallelStatus(workers, [&](size_t w) -> Status {
          for (size_t sh = w; sh < kShards; sh += workers) {
            RETURN_IF_FAIL(ReduceSetPartitionRows(sharded[sh], operation,
                                                  &shard_outs[sh]));
            sharded[sh].clear();
          }
          return Status::kSuccess;
        }));
        for (auto& part : shard_outs) {
          RETURN_IF_FAIL(EmitRowsTimed(part, result));
          Vec<Row>{}.swap(part);
        }
      } else {
        Vec<Row> out_rows;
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
              return InvArg(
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
    if (operation == SK::kUnion) {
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
      Vec<Relation> shards;
      shards.reserve(workers);
      for (size_t w = 0; w < workers; ++w) {
        shards.emplace_back(result.runtime());
      }
      RETURN_IF_FAIL(RunParallelStatus(workers, [&](size_t w) -> Status {
        Relation& shard = shards[w];
        for (size_t p = partitions * w / workers;
             p < partitions * (w + 1) / workers; ++p) {
          std::deque<Row> keys;
          SetFoldRefSet seen;
          for (auto& src : spills) {
            SpillFile file = std::move(src[p]);
            RETURN_IF_FAIL(ForEachSpillRowTimed(file, [&](Row& row) {
              const uint64_t h = SetFoldRowHash(row);
              if (!seen.contains(SetFoldRowRef{&row, h})) {
                keys.push_back(std::move(row));
                seen.insert(SetFoldRowRef{&keys.back(), h});
              }
              return Status::kSuccess;
            }));
          }
          seen.clear();
          RETURN_IF_FAIL(EmitRowsTimed(keys, shard));
          if (!shard.HasSpill() && !shard.rows.empty()) {
            shard.EnsureSpill();
          }
          RETURN_IF_FAIL(shard.GetStatus());
        }
        return shard.FinishSpill();
      }));
      RETURN_IF_FAIL(Relation::MergeShardsInto(shards, &result));
      return result.FinishSpill();
    }
    for (size_t p = 0; p < partitions; ++p) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      Vec<Vec<Row>> part_rows(count);
      for (size_t s = 0; s < count; ++s) {
        SpillFile file = std::move(spills[s][p]);
        part_rows[s].reserve(file.Count());
        RETURN_IF_FAIL(ForEachSpillRowTimed(file, [&](Row& row) {
          part_rows[s].push_back(std::move(row));
          return Status::kSuccess;
        }));
      }
      Vec<Row> part_out;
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

StatusOr<Relation> ApplySetPair(Relation left, Relation right, SK op,
                                Txn& context) {
  RETURN_IF_FAIL(left.EnsureRowsMaterialized());
  RETURN_IF_FAIL(right.EnsureRowsMaterialized());
  if (NormalizeMovableSetInputs(left, right)) {
    const bool is_union_all = op == SK::kUnionAll;
    if (auto charge = is_union_all ? nullopt : ResidentSetCharge(left, right);
        is_union_all || charge) {
      RETURN_IF_FAIL(left.GetStatus());
      RETURN_IF_FAIL(right.GetStatus());
      if (is_union_all || op == SK::kUnion) {
        left.MergeInMemoryShard(std::move(right));
        right = Relation(context.execution_runtime());
        if (op == SK::kUnion && !left.HasSpill()) {
          RETURN_IF_FAIL(DistinctResidentRows(left));
        }
        RETURN_IF_FAIL(left.FinishSpill());
        RETURN_IF_FAIL(left.GetStatus());
        if (is_union_all || !left.HasSpill()) {
          return left;
        }
      } else {
        RETURN_IF_FAIL(ReduceResidentRows(left, right, op));
        return left;
      }
    }
  }
  Relation folded(context.execution_runtime());
  std::array inputs{&left, &right};
  RETURN_IF_FAIL(FoldSetRelations(inputs, op, folded));
  return folded;
}

template <typename ApplyPairFn>
StatusOr<Relation> FoldLowPrecedenceSetTerms(Vec<Relation>& terms,
                                             std::span<const SK> low_ops,
                                             ApplyPairFn&& apply_pair) {
  Relation combined = std::move(terms.front());
  size_t j = 1;
  while (j < terms.size()) {
    if (low_ops[j - 1] == SK::kUnion && j + 1 < terms.size() &&
        low_ops[j] == SK::kUnion) {
      size_t run_end = j + 1;
      while (run_end + 1 < terms.size() && low_ops[run_end] == SK::kUnion) {
        ++run_end;
      }
      Vec<Relation*> batch;
      batch.reserve(1 + (run_end - j + 1));
      batch.push_back(&combined);
      for (size_t k = j; k <= run_end; ++k) {
        batch.push_back(&terms[k]);
      }
      if (rg::any_of(batch, [](const auto* t) { return t->HasSpill(); })) {
        // Partition the entire UNION DISTINCT chain once, without writing
        // or reading an intermediate union for each additional branch.
        Relation folded(combined.runtime());
        RETURN_IF_FAIL(FoldSetRelations(batch, SK::kUnion, folded));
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

uint64_t EstimateBranchMaxScanRows(Txn& context, const Stmt& stmt,
                                   const CteMap& ctes) {
  uint64_t best = 0;
  for (const Src& source : stmt.Sources()) {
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
Sp<Stmt> TryRestrictGroupedCteByPeerEquijoinDomain(const Stmt& consumer,
                                                   const Str& name,
                                                   const Stmt& active_body,
                                                   const CteMap& ctes) {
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
    std::unordered_set<Str> refs;
    CollectCteBodyOuterRefs(consumer, other_name, &refs);
    if (refs.contains(name)) {
      return nullptr;
    }
  }
  if (ContainsQuery(consumer.WhereClause()) ||
      ContainsQuery(consumer.Having()) || ContainsQuery(consumer.Qualify()) ||
      rg::any_of(consumer.SelectList(),
                 [](const auto& it) { return ContainsQuery(it.expression); })) {
    return nullptr;
  }
  Opt<size_t> my_src_idx;
  for (size_t si = 0; si < consumer.Sources().size(); ++si) {
    const Src& src = consumer.Sources()[si];
    if (!IsInnerLikeSource(src, si == 0)) {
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
  ExprVec all_conjuncts = SplitConjuncts(consumer.WhereClause());
  for (size_t si = 1; si < consumer.Sources().size(); ++si) {
    if (consumer.Sources()[si].join_condition) {
      for (Expr& c : SplitConjuncts(consumer.Sources()[si].join_condition)) {
        all_conjuncts.push_back(std::move(c));
      }
    }
  }
  auto resolve_consumer_source = [&](const CN& col) -> Opt<size_t> {
    if (col.schema.empty()) {
      return nullopt;
    }
    for (size_t si = 0; si < consumer.Sources().size(); ++si) {
      if (IdentifierEquals(col.schema, SourceQual(consumer.Sources()[si]))) {
        return si;
      }
    }
    return nullopt;
  };
  const Relation* best_peer_rel = nullptr;
  size_t best_peer_slot = 0;
  size_t best_my_key_idx = 0;
  for (const Expr& conj : all_conjuncts) {
    if (!conj || conj->Type() != TT::kBinaryExp) {
      continue;
    }
    const BinaryExpression& bin = conj->AsBinaryExpression();
    if (bin.Op() != BinaryOperation::kEquals || !bin.Left() || !bin.Right() ||
        bin.Left()->Type() != TT::kColumnValue ||
        bin.Right()->Type() != TT::kColumnValue) {
      continue;
    }
    CN lhs = bin.Left()->AsColumnValue().GetColumnName();
    CN rhs = bin.Right()->AsColumnValue().GetColumnName();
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
    const Src& peer_src = consumer.Sources()[*s_rhs];
    const CN& my_col = lhs;
    const CN& peer_col = rhs;
    if (peer_src.query) {
      continue;
    }
    const auto peer_it = ctes.find(peer_src.table);
    if (peer_it == ctes.end() || peer_it->second == nullptr ||
        peer_it->second->HasSpill() || peer_it->second->TotalRows() > 4500) {
      continue;
    }
    const Relation& peer_rel = *peer_it->second;
    Opt<size_t> peer_slot =
        LocalColumnOffset(peer_rel.schema, CN("", peer_col.name));
    if (!peer_slot.has_value() || *peer_slot >= peer_rel.schema.ColumnCount()) {
      continue;
    }
    const Column& pcol_meta = peer_rel.schema.GetColumn(*peer_slot);
    if (pcol_meta.IsUnsigned() || pcol_meta.IsInterval() ||
        (pcol_meta.Type() != VT::kInt64 && pcol_meta.Type() != VT::kDate &&
         pcol_meta.Type() != VT::kVarChar)) {
      continue;
    }
    Opt<size_t> my_key_idx;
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
    const Expr& key_expr = active_body.SelectList()[*my_key_idx].expression;
    if (!key_expr || key_expr->Type() != TT::kColumnValue) {
      continue;
    }
    const bool is_group_col =
        rg::any_of(active_body.GroupBy(), [&](const Expr& g) {
          return g && g->Type() == TT::kColumnValue &&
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
  const auto visit_peer_cells = [&](auto&& handle_value) -> bool {
    return best_peer_rel->HasVirtualNullRowsOnly() ||
           rg::all_of(best_peer_rel->InMemoryRows(), [&](const Row& row) {
             return best_peer_slot >= row.Size() ||
                    row[best_peer_slot].IsNull() ||
                    handle_value(row[best_peer_slot]);
           });
  };
  const VT pvt = best_peer_rel->schema.GetColumn(best_peer_slot).Type();
  ExprVec in_items;
  if (pvt == VT::kVarChar) {
    std::unordered_set<Str> seen;
    seen.reserve(best_peer_rel->TotalRows());
    if (!visit_peer_cells([&](const Value& v) {
          if (v.type != VT::kVarChar || v.Collation() != 0 ||
              !PlainStringComparable(v.AsStringView())) {
            return false;
          }
          const SV sv = v.AsStringView();
          if (seen.emplace(sv).second) {
            in_items.push_back(std::make_shared<ConstantValue>(Value(Str(sv))));
          }
          return true;
        })) {
      return nullptr;
    }
  } else {
    FlatIntKeyMap<uint8_t> seen;
    seen.Reserve(best_peer_rel->TotalRows());
    if (!visit_peer_cells([&](const Value& v) {
          if (v.type != pvt || v.IsUnsigned() || v.Collation() != 0) {
            return false;
          }
          const int64_t iv = v.value.int_value;
          bool emplaced = false;
          uint8_t* slot = seen.TryEmplace(iv, &emplaced);
          if (emplaced) {
            *slot = 1;
            Value c = (pvt == VT::kDate)
                          ? Value::DateFromDays(static_cast<int32_t>(iv))
                          : Value(iv);
            in_items.push_back(std::make_shared<ConstantValue>(std::move(c)));
          }
          return true;
        })) {
      return nullptr;
    }
  }
  const Expr& key_expr = active_body.SelectList()[best_my_key_idx].expression;
  Expr domain_pred;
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
  auto rewritten = std::make_shared<Stmt>(active_body);
  ExprVec where_conj = SplitConjuncts(rewritten->WhereClause());
  where_conj.push_back(std::move(domain_pred));
  rewritten->SetWhereClause(CombineConjuncts(where_conj));
  return rewritten;
}

Status ValidateGroupedColumnExistence(const Stmt& statement,
                                      const Expr& having_expr,
                                      const ExprVec& resolved_order_expressions,
                                      const Schema& input_schema) {
  std::unordered_set<Str> lambda_params;
  const auto column_exists = [&](const CN& col,
                                 bool allow_select_alias) -> bool {
    if (col.name.empty() || col.name == "*" ||
        LocalColumnOffset(input_schema, col).has_value()) {
      return true;
    }
    if (!col.schema.empty()) {
      const size_t dot = col.schema.find('.');
      const Str lead =
          dot == Str::npos ? col.schema : col.schema.substr(0, dot);
      if (LocalColumnOffset(input_schema, CN("", lead)).has_value()) {
        return true;
      }
      return dot != Str::npos &&
             LocalColumnOffset(input_schema,
                               CN(lead, col.schema.substr(dot + 1)))
                 .has_value();
    }
    if (lambda_params.contains(AsciiToLower(col.name))) {
      return true;
    }
    if (allow_select_alias &&
        rg::any_of(statement.SelectList(), [&](const NE& proj) {
          return !proj.name.empty() && proj.expression &&
                 IdentifierEquals(proj.name, col.name);
        })) {
      return true;
    }
    if (rg::any_of(statement.Sources(), [&](const Src& src) {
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
  const std::function<Status(const Expr&, bool)> validate =
      [&](const Expr& expr, bool allow_select_alias) -> Status {
    if (!expr) {
      return Status::kSuccess;
    }
    if (expr->Type() == TT::kQueryExp) {
      return validate(expr->AsQueryExpression().Test(), allow_select_alias);
    }
    if (expr->Type() == TT::kLambdaExp) {
      const auto& lam = expr->AsLambdaExpression();
      Vec<Str> inserted;
      for (const Str& p : lam.Parameters()) {
        Str lower = AsciiToLower(p);
        if (lambda_params.insert(lower).second) {
          inserted.push_back(std::move(lower));
        }
      }
      const Status st = validate(lam.Body(), allow_select_alias);
      for (const Str& p : inserted) {
        lambda_params.erase(p);
      }
      return st;
    }
    if (expr->Type() == TT::kAggregateExp) {
      const auto& agg = expr->AsAggregateExpression();
      for (const Expr& e : {agg.Child(), agg.SecondaryArg(),
                            agg.HavingCondition(), agg.WhereFilter()}) {
        RETURN_IF_FAIL(validate(e, false));
      }
      for (const Expr& extra : agg.ExtraArgs()) {
        RETURN_IF_FAIL(validate(extra, false));
      }
      for (const auto& term : agg.InnerOrderBy()) {
        RETURN_IF_FAIL(validate(term.expression, false));
      }
      return Status::kSuccess;
    }
    if (expr->Type() == TT::kWindowFunctionExp) {
      const auto& w = expr->AsWindowFunctionCallExpression();
      for (const Expr& arg : w.args) {
        RETURN_IF_FAIL(validate(arg, allow_select_alias));
      }
      RETURN_IF_FAIL(validate(w.where_filter, false));
      for (const auto& term : w.inner_order_by) {
        RETURN_IF_FAIL(validate(term.expression, false));
      }
      for (const Expr& p : w.partition_by) {
        RETURN_IF_FAIL(validate(p, allow_select_alias));
      }
      for (const auto& term : w.order_by) {
        RETURN_IF_FAIL(validate(term.expression, allow_select_alias));
      }
      RETURN_IF_FAIL(validate(w.frame_start.offset, allow_select_alias));
      return validate(w.frame_end.offset, allow_select_alias);
    }
    if (expr->Type() == TT::kColumnValue) {
      const CN& col = expr->AsColumnValue().GetColumnName();
      if (!column_exists(col, allow_select_alias)) {
        const Str display =
            col.schema.empty() ? col.name : (col.schema + "." + col.name);
        return InvArg("column " + display + " not found");
      }
      return Status::kSuccess;
    }
    for (const Expr& child : ExpressionChildren(expr)) {
      RETURN_IF_FAIL(validate(child, allow_select_alias));
    }
    return Status::kSuccess;
  };
  const auto val_all = [&](const auto& range, bool allow,
                           auto&& proj) -> Status {
    for (const auto& item : range) {
      RETURN_IF_FAIL(validate(proj(item), allow));
    }
    return Status::kSuccess;
  };
  const auto tex = [](const auto& x) -> const Expr& { return x.expression; };
  RETURN_IF_FAIL(val_all(statement.GroupBy(), true, std::identity{}));
  RETURN_IF_FAIL(val_all(statement.SelectList(), false, tex));
  RETURN_IF_FAIL(validate(having_expr, true));
  RETURN_IF_FAIL(validate(statement.Qualify(), true));
  return val_all(resolved_order_expressions, true, std::identity{});
}

Sp<Stmt> RestrictCteBody(Txn& context, const Stmt& statement, const Str& name,
                         const CteMap& ctes, bool push_join_domains) {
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
                                        Relation branch, Txn& context) {
  ASSIGN_OR_RETURN(
      Vec<size_t>, alignment,
      ResolveNameAlignment(SchemaColNames(target_schema), branch.schema,
                           /*strict=*/true, "BY NAME set operation"));
  RETURN_IF_FAIL(branch.FinishSpill());
  RETURN_IF_FAIL(branch.EnsureRowsMaterialized());
  Vec<Column> aligned_cols;
  aligned_cols.reserve(alignment.size());
  for (const size_t idx : alignment) {
    aligned_cols.push_back(branch.schema.GetColumn(static_cast<slot_t>(idx)));
  }
  Relation aligned(context.execution_runtime());
  aligned.schema = Schema(branch.schema.Name(), std::move(aligned_cols));
  RETURN_IF_FAIL(branch.ForEachRow([&](const Row& r) {
    Vec<Value> reordered;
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
StatusOr<Relation> FoldSetOperationBranches(Txn& context, Relation first_term,
                                            size_t branch_count,
                                            GetTermFn&& get_term,
                                            MatchAtFn&& match_at,
                                            KindAtFn&& kind_at) {
  const auto apply_pair = [&](Relation left, Relation right,
                              SK op) -> StatusOr<Relation> {
    return ApplySetPair(std::move(left), std::move(right), op, context);
  };
  Vec<Relation> terms;
  terms.push_back(std::move(first_term));
  Vec<SK> low_ops;
  for (size_t i = 0; i < branch_count; ++i) {
    ASSIGN_OR_RETURN(Relation, branch, get_term(i));
    const SetOperationMatch match = match_at(i);
    if (match.corresponding || !match.columns.empty()) {
      return InvArg(
          "CORRESPONDING/ON set operation match is not "
          "supported in relational execution");
    }
    const SK op = kind_at(i);
    const bool intersects = op == SK::kIntersect || op == SK::kIntersectAll;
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

StatusOr<Relation> FinalizeQueryOutput(Relation rel) {
  RETURN_IF_FAIL(rel.FinishSpill());
  RETURN_IF_FAIL(rel.GetStatus());
  return rel;
}

StatusOr<Relation> FinishCombinedSetResult(Txn& context, const Stmt& statement,
                                           const Scope* outer,
                                           const CteMap& ctes,
                                           Relation combined) {
  RETURN_IF_FAIL(combined.FinishSpill());
  RETURN_IF_FAIL(combined.GetStatus());
  if (!statement.OrderBy().empty()) {
    RETURN_IF_FAIL(ApplyOrderBy(context, statement, &combined, outer, ctes));
  }
  return LimitedRows(statement, std::move(combined), &context, outer, &ctes);
}

void RecordScanCounters(ER* rt, const Schema& table_schema,
                        const Schema& scan_schema) {
  if (rt != nullptr) {
    ++rt->scan_rows;
    rt->scan_values_available += table_schema.ColumnCount();
    rt->scan_values_decoded += scan_schema.ColumnCount();
  }
}

Iterator BeginProjectedScan(Table& table, Transaction& txn,
                            const Vec<slot_t>& projection,
                            const Vec<IntegerPeekCompare>* peek_ptr) {
  if (peek_ptr != nullptr) {
    return projection.empty() ? table.BeginFullScan(txn, peek_ptr)
                              : table.BeginFullScan(txn, projection, peek_ptr);
  }
  return projection.empty() ? table.BeginFullScan(txn)
                            : table.BeginFullScan(txn, projection);
}

StatusOr<Sp<Relation>> EnsureReusableBaseCache(Txn& context, Table& table,
                                               const Str& table_name,
                                               const Vec<slot_t>& projection,
                                               const Schema& table_schema,
                                               const Schema& scan_schema) {
  ER* rt = context.execution_runtime();
  const Str cache_key = BaseRelationCacheKey(
      table_name, projection.empty() ? nullptr : &projection);
  if (auto cached = rt->base_relations.find(cache_key);
      cached != rt->base_relations.end()) {
    ++rt->base_scan_cache_hits;
    MaterializeCacheRowsIfNeeded(cache_key, cached->second.get(), rt);
    return cached->second;
  }
  Relation cache_rel(rt);
  cache_rel.schema = scan_schema;
  Sp<BaseRelationArena> arena;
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
  Vec<int64_t> cell_buf;
  Vec<uint8_t> null_buf;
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

StatusOr<Relation> ExecuteStreamAggregate(Txn& context, const Stmt& statement,
                                          const CteMap& ctes) {
  const Src& source = statement.Sources()[0];
  ER* rt = context.execution_runtime();
  const bool reusable =
      rt != nullptr && rt->reusable_base_relations.contains(source.table);
  StatusOr<Sp<Table>> table = context.GetTable(source.table);
  if (!table.HasValue()) {
    return InvArg("table " + source.table + " not found");
  }
  const Schema& table_schema = table.Value()->GetSchema();
  const Str qualifier = SourceQual(source);
  const Schema qualified_table_schema = QualifyIf(table_schema, qualifier);
  Sp<Stmt> resolved = ResolveGroupingAliases(statement, qualified_table_schema);
  const Stmt& stmt = resolved != nullptr ? *resolved : statement;
  Vec<slot_t> projection = RequiredColumns(stmt, qualified_table_schema);
  if (const auto* shared = ReusableProjection(context, source.table)) {
    ::tinylamb::ReserveGeometric(projection, shared->size());
    projection.insert(projection.end(), shared->begin(), shared->end());
    rg::sort(projection);
    projection.erase(rg::unique(projection).begin(), projection.end());
  }
  const Schema scan_schema = projection.empty()
                                 ? Schema("", Vec<Column>{})
                                 : ProjectSchema(table_schema, projection);
  const Schema qualified_schema = QualifyIf(scan_schema, qualifier);
  ExprVec scan_predicates = SplitConjuncts(stmt.WhereClause());
  Expr having_expr = InlineHavingAliases(statement, qualified_schema);
  if (having_expr && ContainsQuery(having_expr)) {
    auto folded =
        FoldRowIndependentSubqueries(context, {having_expr}, nullptr, ctes);
    if (folded.size() == 1) {
      having_expr = std::move(folded[0]);
    }
  }
  Expr having_residual = having_expr;
  if (having_expr && !stmt.IsGroupAll() && !stmt.GroupBy().empty()) {
    ExprVec lifted;
    ExprVec residual;
    for (const Expr& conj : SplitConjuncts(having_expr)) {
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
      having_residual = residual.empty() ? Expr{} : CombineConjuncts(residual);
    }
  }
  CompiledScanFilter scan_filter =
      CompileScanFilter(scan_predicates, qualified_schema);
  having_residual = BindSelectListAggregates(stmt, having_residual);
  Vec<const AggregateExpression*> aggregates;
  std::unordered_set<const AggregateExpression*> seen_aggs;
  for (const NE& item : stmt.SelectList()) {
    CollectAggregates(item.expression, &aggregates, &seen_aggs);
  }
  CollectAggregates(having_residual, &aggregates, &seen_aggs);
  ExprVec resolved_order_keys;
  resolved_order_keys.reserve(stmt.OrderBy().size());
  for (const auto& term : stmt.OrderBy()) {
    Expr expr = term.expression;
    if (expr && expr->Type() == TT::kColumnValue) {
      const CN& name = expr->AsColumnValue().GetColumnName();
      if (name.schema.empty()) {
        for (const NE& item : stmt.SelectList()) {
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
  Vec<GroupState> groups;
  GroupKeyMap offsets;
  relational_detail::FlatIntKeyMap<size_t> int_offsets;
  Vec<OptSlot> group_offsets;
  group_offsets.reserve(stmt.GroupBy().size());
  bool group_keys_are_columns = true;
  for (const Expr& key : stmt.GroupBy()) {
    OptSlot off;
    if (key->Type() == TT::kColumnValue) {
      off = LocalColumnOffset(qualified_schema,
                              key->AsColumnValue().GetColumnName());
    }
    group_keys_are_columns &= off.has_value();
    group_offsets.push_back(off);
  }
  bool single_int_key = false;
  slot_t int_key_col = 0;
  VT int_key_type = VT::kNull;
  if (group_keys_are_columns && group_offsets.size() == 1) {
    if (const OptSlot go0 = group_offsets[0];
        go0.has_value() && *go0 < qualified_schema.ColumnCount()) {
      const VT kt = qualified_schema.GetColumn(*go0).Type();
      if (kt == VT::kInt64 || kt == VT::kDate) {
        single_int_key = true;
        int_key_col = *go0;
        int_key_type = kt;
      }
    }
  }
  Vec<OptSlot> agg_child_offsets;
  Vec<bool> is_count_star;
  agg_child_offsets.reserve(aggregates.size());
  is_count_star.reserve(aggregates.size());
  for (const AggregateExpression* agg : aggregates) {
    const bool cs = IsCountStar(*agg);
    is_count_star.push_back(cs);
    if (!cs && agg->Child()->Type() == TT::kColumnValue) {
      agg_child_offsets.emplace_back(LocalColumnOffset(
          qualified_schema, agg->Child()->AsColumnValue().GetColumnName()));
    } else {
      agg_child_offsets.emplace_back(nullopt);
    }
  }
  Vec<Value> key_values;
  key_values.reserve(stmt.GroupBy().size());
  auto find_or_insert_key = [&](size_t* group_index, bool* inserted) {
    if (auto found = offsets.find(key_values); found != offsets.end()) {
      *group_index = found->second;
    } else {
      *inserted = true;
      offsets.emplace(Row(key_values), *group_index);
    }
  };
  auto push_group = [&](Row rep) {
    const size_t acc_off = aggregate_states.size();
    for (const AggregateExpression* agg : aggregates) {
      aggregate_states.emplace_back(agg, &qualified_schema);
    }
    groups.push_back(GroupState{.representative = std::move(rep),
                                .accumulator_offset = acc_off});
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
        for (const Expr& key : stmt.GroupBy()) {
          ASSIGN_OR_RETURN(Value, kv,
                           TryEvaluate(key, scope, nullptr, context, ctes));
          key_values.push_back(CanonicalDistinctValue(kv));
        }
      }
      find_or_insert_key(&group_index, &inserted);
    }
    if (inserted) {
      push_group(row);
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
        RETURN_IF_FAIL(BuildAggregateInput(agg, scope, nullptr, context, ctes,
                                           false, &in));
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
        Sp<Relation>, cached_rel,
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
    Status err{Status::kSuccess};
    auto feed = [&](const Row& row) -> Status {
      if (MatchScanFilter(row, qualified_schema, scan_filter, nullptr, context,
                          ctes, &err)) {
        RecordScanCounters(rt, table_schema, scan_schema);
        RETURN_IF_FAIL(accumulate_row(row));
      }
      return err;
    };
    if (statement.WhereClause() != nullptr &&
        !platform::EnvTruthy("TINYLAMB_DISABLE_SPLIT_VECTOR_SCAN") &&
        TryExtractCosineRangeFilter(statement.WhereClause(), table_schema,
                                    &vrf)) {
      Vec<Row> split_rows;
      ASSIGN_OR_RETURN(bool, split_ok,
                       table.Value()->TrySplitVectorRangeScan(
                           context.txn_, vrf.schema_col, vrf.query,
                           vrf.threshold, vrf.strict_less, &split_rows));
      if (split_ok) {
        used_split = true;
        for (const Row& full_row : split_rows) {
          Row proj_row;
          const Row* rp = &full_row;
          if (!projection.empty()) {
            Vec<Value> vals;
            vals.reserve(projection.size());
            for (const slot_t s : projection) {
              vals.push_back(full_row[s]);
            }
            proj_row = Row(std::move(vals));
            rp = &proj_row;
          }
          RETURN_IF_FAIL(feed(*rp));
        }
      }
    }
    if (!used_split) {
      const auto* proj_ptr = projection.empty() ? nullptr : &projection;
      const auto peeks = BuildIntegerPeeks(scan_filter, proj_ptr, table_schema);
      Iterator it = BeginProjectedScan(*table.Value(), context.txn_, projection,
                                       peeks.empty() ? nullptr : &peeks);
      while (it.IsValid()) {
        const Row& row = *it;
        RETURN_IF_FAIL(it.GetStatus());
        RETURN_IF_FAIL(feed(row));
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
    push_group(Row(Vec<Value>(qualified_schema.ColumnCount(), Value())));
  }
  Relation output(rt);
  Vec<Column> output_columns;
  output_columns.reserve(stmt.SelectList().size());
  for (size_t i = 0; i < stmt.SelectList().size(); ++i) {
    output_columns.emplace_back(ProjectionName(stmt.SelectList()[i], i),
                                VT::kNull);
  }
  const Schema initial_output_schema("", output_columns);
  const SortConfig scfg = BuildSortConfig(stmt);
  ExternalKeyedSorter sorter(scfg.specs, scfg.bounded, scfg.topn_capacity,
                             scfg.top1_with_ties);
  AggregateResultMap aggregate_results;
  aggregate_results.reserve(aggregates.size());
  Vec<Value*> aggregate_slots;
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
    Vec<Value> values;
    values.reserve(stmt.SelectList().size());
    for (const NE& item : stmt.SelectList()) {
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
      Vec<Value> keys;
      keys.reserve(resolved_order_keys.size());
      for (const Expr& key : resolved_order_keys) {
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
  const bool with_ties =
      !stmt.OrderBy().empty() && statement.WithTies() && !stmt.Distinct();
  RETURN_IF_FAIL(EmitSortedToRelation(sorter, statement, scfg.topn_capacity,
                                      with_ties, rt, &output));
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
    Txn& context, const Stmt& statement, const Scope* outer,
    const CteMap& inherited_ctes) {
  EnsureReusableProjections(context, context.execution_runtime());
  if (outer == nullptr) {
    EnsureSharedBaseCache(context.execution_runtime(), statement);
    const auto boundary_begin = std::chrono::steady_clock::now();
    Sp<Stmt> optimized =
        OptimizeDerivedBoundaries(statement, inherited_ctes, &context);
    if (auto* runtime = context.execution_runtime()) {
      runtime->boundary_ms += ElapsedMs(boundary_begin);
    }
    if (optimized) {
      return ExecuteQuery(context, *optimized, outer, inherited_ctes);
    }
  }
  CteMap ctes = inherited_ctes;
  // WITH entries live in an unordered map, so declaration order is lost;
  // execute them in dependency order (a CTE may reference earlier ones).
  if (!statement.WithQueries().empty()) {
    std::unordered_set<Str> pending;
    for (const auto& [name, query] : statement.WithQueries()) {
      (void)query;
      pending.insert(name);
    }
    while (!pending.empty()) {
      Vec<Str> ready_names;
      for (const Str& name : pending) {
        std::unordered_set<Str> referenced;
        CollectCteBodyOuterRefs(statement, name, &referenced);
        bool ready = true;
        for (const Str& table : referenced) {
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
        return CteCycleStatus({pending.begin(), pending.end()});
      }
      rg::sort(ready_names);
      struct PreparedCte {
        Str name;
        const Stmt* body{nullptr};
        Sp<Stmt> restricted;
      };
      Vec<PreparedCte> parallel_batch;
      Vec<Str> serial_batch;
      for (const Str& name : ready_names) {
        if (outer != nullptr || statement.IsRecursiveWith(name)) {
          serial_batch.push_back(name);
          continue;
        }
        const Stmt& query = *statement.WithQueries().at(name);
        auto restricted = RestrictCteBody(context, statement, name, ctes,
                                          /*push_join_domains=*/true);
        parallel_batch.push_back(
            PreparedCte{.name = name,
                        .body = restricted ? restricted.get() : &query,
                        .restricted = std::move(restricted)});
      }
      if (parallel_batch.size() >= 2) {
        Vec<const Stmt*> branch_ptrs;
        branch_ptrs.reserve(parallel_batch.size());
        for (const auto& item : parallel_batch) {
          branch_ptrs.push_back(item.body);
        }
        ASSIGN_OR_RETURN(
            OptRels, executed,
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
          rg::stable_sort(
              parallel_batch, [&](const PreparedCte& a, const PreparedCte& b) {
                return EstimateBranchMaxScanRows(context, *a.body, ctes) <
                       EstimateBranchMaxScanRows(context, *b.body, ctes);
              });
        }
      }
      auto commit_cte = [&](const Str& cte_name, Relation rel) {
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
        ASSIGN_OR_RETURN(Relation, cte_rel,
                         (ExecuteQuery(context, *item.body, outer, ctes)));
        commit_cte(item.name, std::move(cte_rel));
      }
      for (const Str& name : serial_batch) {
        const Stmt& query = *statement.WithQueries().at(name);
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
                                      outer, ctes)));
        commit_cte(name, std::move(cte_rel));
      }
    }
  }
  if (statement.GetSetOperationTree() != nullptr &&
      statement.GetSetOperationTree()->grouped) {
    const SetOperationTree& tree = *statement.GetSetOperationTree();
    if (tree.first == nullptr) {
      return InvArg("grouped set operation tree has null first term");
    }
    for (const auto& branch_ptr : tree.branches) {
      if (branch_ptr == nullptr) {
        return InvArg("grouped set operation tree has null branch");
      }
    }
    const bool distinct_inputs =
        !tree.kinds.empty() && tree.kinds.size() == tree.branches.size() &&
        rg::all_of(tree.kinds, IsPresenceOnlySetOperation);
    std::deque<Stmt> grouped_owned;
    auto term_ptrs = PrepareSetTerms(*tree.first, tree.branches,
                                     distinct_inputs, &grouped_owned);
    OptRels parallel_terms;
    if (outer == nullptr && term_ptrs.size() >= 2) {
      ASSIGN_OR_RETURN(OptRels, executed,
                       TryExecuteBranchesParallel(context, term_ptrs, ctes));
      parallel_terms = std::move(executed);
    }
    const auto take_term = [&](size_t idx) -> StatusOr<Relation> {
      return parallel_terms
                 ? StatusOr<Relation>(std::move((*parallel_terms)[idx]))
                 : ExecuteQuery(context, *term_ptrs[idx], outer, ctes);
    };
    ASSIGN_OR_RETURN(Relation, first_term, take_term(0));
    ASSIGN_OR_RETURN(
        Relation, combined,
        (FoldSetOperationBranches(
            context, std::move(first_term), tree.branches.size(),
            [&](size_t i) { return take_term(i + 1); },
            [&](size_t i) {
              return i < tree.matches.size() ? tree.matches[i]
                                             : statement.MatchFor(i);
            },
            [&](size_t i) {
              return i < tree.kinds.size() ? tree.kinds[i] : SK::kUnionAll;
            })));
    return FinishCombinedSetResult(context, statement, outer, ctes,
                                   std::move(combined));
  }
  if (!statement.UnionAll().empty()) {
    Stmt head = statement;
    head.ClearUnionAll();
    head.SetSetOperationTree(nullptr);
    ClearQueryModifiers(head);
    head.ClearWithQueries();
    // Expanded grouping sets have identical FROM/WHERE inputs. Build that
    // input once, then aggregate each set over a shared immutable relation.
    // Compare complete normalized statements so joins and filters cannot be
    // accidentally shared across distinct UNION branches.
    OptRel shared_input;
    bool shared_where_applied = false;
    auto input_shape = [](const Stmt& part) {
      Stmt shape(part);
      shape.SetSelectList({});
      shape.SetGroupBy({});
      shape.SetGroupAll(false);
      shape.SetHaving(nullptr);
      ClearQueryModifiers(shape);
      shape.SetWithTies(false);
      shape.ClearUnionAll();
      shape.SetSetOperationTree(nullptr);
      shape.ClearWithQueries();
      return Str(shape.Fingerprint());
    };
    auto shareable = [&](const Stmt& part) {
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
             rg::none_of(part.SelectList(),
                         [](const auto& item) {
                           return ContainsQuery(item.expression);
                         }) &&
             rg::all_of(part.Sources(), [&](const auto& source) {
               return IsInnerLikeSource(source, true);
             });
    };
    bool share =
        outer == nullptr && statement.UnionAll().size() >= 2 && shareable(head);
    const Str shape = input_shape(head);
    Vec<NE> needed = head.SelectList();
    for (size_t i = 0; share && i < statement.UnionAll().size(); ++i) {
      const auto& part = *statement.UnionAll()[i];
      const auto match = statement.MatchFor(i);
      share = shareable(part) && !part.HasLimit() && part.Offset() == 0 &&
              part.OrderBy().empty() && part.WithQueries().empty() &&
              part.UnionAll().empty() && !match.by_name &&
              !match.corresponding && match.columns.empty() &&
              (i >= statement.SetOperationKinds().size() ||
               statement.SetOperationKinds()[i] == SK::kUnionAll) &&
              input_shape(part) == shape;
      needed.insert(needed.end(), part.SelectList().begin(),
                    part.SelectList().end());
      for (const auto& key : part.GroupBy()) {
        needed.emplace_back("", key);
      }
    }
    if (share) {
      Stmt scan(head);
      scan.SetSelectList(std::move(needed));
      ASSIGN_OR_RETURN(
          Relation, input,
          (BuildInput(context, scan, nullptr, ctes, &shared_where_applied)));
      if (!shared_where_applied && scan.WhereClause()) {
        RETURN_IF_FAIL(FilterRelation(context, &input,
                                      SplitConjuncts(scan.WhereClause()),
                                      nullptr, ctes));
        shared_where_applied = true;
      }
      ASSIGN_OR_RETURN(Relation, finalized,
                       FinalizeQueryOutput(std::move(input)));
      shared_input.emplace(std::move(finalized));
    }
    const bool distinct_inputs =
        statement.SetOperationKinds().size() == statement.UnionAll().size() &&
        rg::all_of(statement.SetOperationKinds(), IsPresenceOnlySetOperation);
    std::deque<Stmt> union_grouped_owned;
    Vec<const Stmt*> unshared_ptrs;
    OptRels union_parallel_terms;
    if (!shared_input && outer == nullptr) {
      unshared_ptrs = PrepareSetTerms(head, statement.UnionAll(),
                                      distinct_inputs, &union_grouped_owned);
      ASSIGN_OR_RETURN(
          OptRels, executed,
          (TryExecuteBranchesParallel(context, unshared_ptrs, ctes)));
      union_parallel_terms = std::move(executed);
    }
    size_t union_parallel_index = 0;
    auto run_shared_term = [&](const Stmt& part) -> StatusOr<Relation> {
      const size_t term_idx = union_parallel_index++;
      if (union_parallel_terms.has_value()) {
        return std::move((*union_parallel_terms)[term_idx]);
      }
      if (!shared_input) {
        if (term_idx < unshared_ptrs.size()) {
          return ExecuteQuery(context, *unshared_ptrs[term_idx], outer, ctes);
        }
        auto grouped = distinct_inputs ? GroupDistinctSetInput(part) : nullopt;
        return ExecuteQuery(context, grouped ? *grouped : part, outer, ctes);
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
                         : SK::kUnionAll;
            })));
    return FinishCombinedSetResult(context, statement, outer, ctes,
                                   std::move(combined));
  }
  if (outer == nullptr && statement.WithQueries().empty() &&
      statement.Sources().size() == 1 && !statement.Sources()[0].query &&
      !statement.Sources()[0].unnest && !statement.Sources()[0].sample &&
      statement.WhereClause() && ContainsQuery(statement.WhereClause()) &&
      (!statement.GroupBy().empty() || SelectListHasAgg(statement))) {
    ER* const rt = context.execution_runtime();
    const Str& tbl = statement.Sources()[0].table;
    const bool was_reusable =
        rt != nullptr && rt->reusable_base_relations.erase(tbl) != 0;
    const ScopeExit restore([&]() noexcept {
      if (was_reusable) {
        try {
          rt->reusable_base_relations.insert(tbl);
        } catch (...) {  // NOLINT(bugprone-empty-catch)
        }
      }
    });
    auto folded = FoldRowIndependentSubqueries(
        context, SplitConjuncts(statement.WhereClause()), outer, ctes);
    if (rg::none_of(folded, ContainsQuery)) {
      Stmt initialized(statement);
      initialized.SetWhereClause(CombineConjuncts(folded));
      return ExecuteQuery(context, initialized, outer, ctes);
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
      (!statement.GroupBy().empty() || SelectListHasAgg(statement) ||
       ContainsAggregate(statement.Having()));
  if (stream_agg && statement.WhereClause() != nullptr) {
    const Src& source = statement.Sources()[0];
    const bool reusable =
        context.execution_runtime() != nullptr &&
        context.execution_runtime()->reusable_base_relations.contains(
            source.table);
    if (!reusable) {
      StatusOr<Sp<Table>> probe_table = context.GetTable(source.table);
      StatusOr<Sp<TableStatistics>> probe_stats =
          context.GetStats(source.table);
      if (probe_table.HasValue() && probe_table.Value() != nullptr &&
          probe_table.Value()->IndexCount() > 0 && probe_stats.HasValue() &&
          probe_stats.Value() != nullptr) {
        const Schema qual_schema =
            QualifyIf(probe_table.Value()->GetSchema(), SourceQual(source));
        const ExprVec preds = SplitConjuncts(statement.WhereClause());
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
    return ExecuteWindowOverAggregate(context, statement, Relation(), outer,
                                      ctes, true, true);
  }
  bool where_fully_applied = false;
  if (outer == nullptr && statement.Having() &&
      ContainsQuery(statement.Having())) {
    auto folded_having = FoldRowIndependentSubqueries(
        context, {statement.Having()}, outer, ctes);
    if (folded_having.size() == 1 && !ContainsQuery(folded_having[0])) {
      Stmt initialized(statement);
      initialized.ClearWithQueries();
      initialized.SetHaving(folded_having[0]);
      return ExecuteQuery(context, initialized, outer, ctes);
    }
  }
  const auto build_input_begin = std::chrono::steady_clock::now();
  ASSIGN_OR_RETURN(
      Relation, input,
      BuildInput(context, statement, outer, ctes, &where_fully_applied));
  if (auto* runtime = context.execution_runtime()) {
    runtime->build_input_ms += ElapsedMs(build_input_begin);
  }
  size_t hidden_columns = 0;
  const Stmt* effective = &statement;
  Sp<Stmt> windowed_statement;
  Sp<Stmt> resolved_statement;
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
                                      outer, ctes, !where_fully_applied)));
      return FinalizeQueryOutput(std::move(window_over_aggregate));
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
  return FinalizeQueryOutput(std::move(result));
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
template <typename T>
using Vec = std::vector<T>;
template <typename T>
using Opt = std::optional<T>;
template <typename T>
using Sp = std::shared_ptr<T>;
using Str = std::string;
using SV = std::string_view;
using Txn = TransactionContext;
using ER = ExecutionRuntime;
using Stmt = SelectStatement;
using Expr = Expression;

Status StreamRelationNextBatch(const Schema& output_schema,
                               size_t* virtual_null_rows, Vec<Row>* rows,
                               size_t* offset, Vec<Sp<SpillFile>>* spill_files,
                               size_t* spill_file_idx,
                               Opt<SpillFile::RowReader>* spill_reader,
                               DataChunk* destination, size_t max_rows) {
  if (*virtual_null_rows > 0) {
    const size_t take =
        std::min(*virtual_null_rows, max_rows - destination->Size());
    Row null_row(Vec<Value>(output_schema.ColumnCount(), Value()));
    for (size_t i = 0; i < take; ++i) {
      destination->Append(null_row);
    }
    *virtual_null_rows -= take;
    return Status::kSuccess;
  }
  while (destination->Size() < max_rows && *offset < rows->size()) {
    destination->Append(std::move((*rows)[(*offset)++]));
  }
  if (*offset >= rows->size() && !rows->empty()) {
    Vec<Row>().swap(*rows);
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

Status AttachRelationResult(Relation& result, Schema* output_schema,
                            size_t* total_rows, size_t* virtual_null_rows,
                            Vec<Row>* rows, Vec<Sp<SpillFile>>* spill_files) {
  RETURN_IF_FAIL(result.FinishSpill());
  *output_schema = result.schema;
  *total_rows = result.TotalRows();
  if (result.HasVirtualNullRowsOnly()) {
    *virtual_null_rows = std::exchange(result.virtual_null_rows, 0);
    return Status::kSuccess;
  }
  return result.TakeRowAndSpillBacking(rows, spill_files);
}

template <typename InitFn, typename FailFn>
size_t RunStreamBatch(InitFn&& init_fn, bool& initialized, const Schema& schema,
                      size_t* vnull, Vec<Row>* rows, size_t* offset,
                      Vec<Sp<SpillFile>>* spills, size_t* spill_idx,
                      Opt<SpillFile::RowReader>* reader, DataChunk* dst,
                      size_t max_rows, FailFn&& fail_fn) {
  if (!initialized) {
    const Status st = init_fn();
    initialized = true;
    if (st != Status::kSuccess) {
      fail_fn(st);
      return 0;
    }
  }
  const Status st = StreamRelationNextBatch(schema, vnull, rows, offset, spills,
                                            spill_idx, reader, dst, max_rows);
  if (st != Status::kSuccess) {
    fail_fn(st);
    return 0;
  }
  return dst->Size();
}

void PrintTopNFinish(std::ostream& output, const Stmt* stmt, int indent) {
  if (stmt != nullptr && !stmt->OrderBy().empty() && stmt->HasLimit() &&
      !stmt->WithTies() && !stmt->Distinct() &&
      stmt->Offset() <= std::numeric_limits<size_t>::max() - stmt->Limit()) {
    output << Str(static_cast<size_t>(indent), ' ')
           << "TopNFinish limit=" << stmt->Limit()
           << " capacity=" << (stmt->Offset() + stmt->Limit()) << "\n";
  }
}

class GroupedFinishExecutor final : public ExecutorBase {
 public:
  GroupedFinishExecutor(Txn* context, Sp<PlanBase> core_plan,
                        Sp<const Stmt> statement)
      : context_(context),
        core_plan_(std::move(core_plan)),
        statement_(std::move(statement)) {}
  size_t NextBatch(DataChunk* destination, size_t max_rows) override {
    destination->Reset();
    if (max_rows == 0) {
      return 0;
    }
    return RunStreamBatch([&] { return Initialize(); }, initialized_,
                          output_schema_, &virtual_null_rows_, &rows_, &offset_,
                          &spill_files_, &spill_file_idx_, &spill_reader_,
                          destination, max_rows,
                          [&](const Status& st) { FailWith(st); });
  }
  void Dump(std::ostream& output, int indent) const override {
    output << Str(static_cast<size_t>(indent), ' ')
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
      const Str dumped = core_dump.str();
      auto count_occurrences = [&](SV needle) {
        size_t count = 0;
        size_t position = 0;
        while ((position = dumped.find(needle, position)) != Str::npos) {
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
             << Str(static_cast<size_t>(indent), ' ')
             << "hash_joins=" << hash_joins
             << ", nested_loop_joins=" << nested_loop_joins
             << ", join_comparisons=" << (total_joins * core_input_rows_);
    } else {
      core_plan_->Dump(output, indent + 2);
    }
  }
  void Explain(std::ostream& output, int indent) const override {
    output << Str(static_cast<size_t>(indent), ' ')
           << "GroupByFinish (group_keys="
           << (statement_ ? statement_->GroupBy().size() : 0) << ")\n";
    PrintTopNFinish(output, statement_.get(), indent + 2);
    output << Str(static_cast<size_t>(indent + 2), ' ')
           << "Relational Physical Plan (heuristic estimate; not selected)\n";
    WriteEstimatedPhysicalPlan(*context_, *statement_, output, indent + 2);
    output << "\n"
           << Str(static_cast<size_t>(indent + 2), ' ')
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
                                &virtual_null_rows_, &rows_, &spill_files_);
  }
  Txn* context_;
  Sp<PlanBase> core_plan_;
  Sp<const Stmt> statement_;
  Executor core_executor_;
  size_t core_input_rows_{0};
  Vec<Row> rows_;
  Vec<Sp<SpillFile>> spill_files_;
  size_t spill_file_idx_{0};
  Opt<SpillFile::RowReader> spill_reader_;
  Schema output_schema_;
  size_t virtual_null_rows_{0};
  size_t offset_{0};
  size_t total_rows_{0};
  bool initialized_{false};
};

}  // namespace

Executor EmitGroupedFinishExecutor(Txn& context, Sp<PlanBase> core_plan,
                                   Sp<const Stmt> statement) {
  return std::make_shared<GroupedFinishExecutor>(&context, std::move(core_plan),
                                                 std::move(statement));
}

Status RelationalExecutor::Initialize() {
  if (initialized_) {
    return Status::kSuccess;
  }
  // Keep runtime alive past this frame for lazy executors' Next() calls.
  runtime_keep_ = std::make_unique<ER>();
  ER& runtime = *runtime_keep_;
  runtime.root_statement = statement_.get();
  std::unordered_map<Str, size_t> table_counts;
  CountStatementTables(*statement_, &table_counts);
  for (const auto& [table, count] : table_counts) {
    if (count > 1) {
      runtime.reusable_base_relations.insert(table);
    }
  }
  relational_detail::EnsureSharedBaseCache(&runtime, *statement_);
  // Restore context runtime & lookup cache on every exit (incl. throws).
  ER* prev_rt = context_->raw_execution_runtime();
  auto* prev_cache = relational_detail::active_lookup_cache;
  context_->set_execution_runtime(&runtime);
  relational_detail::active_lookup_cache = &runtime.lookup_cache;
  const ScopeExit runtime_guard([&]() noexcept {
    context_->set_execution_runtime(prev_rt);
    relational_detail::active_lookup_cache = prev_cache;
  });
  const auto execute_begin = std::chrono::steady_clock::now();
  relational_detail::CteMap inputs;
  if (input_) {
    inputs.emplace(input_name_, input_);
  }
  StatusOr<Relation> executed =
      ExecuteQuery(*context_, *statement_, nullptr, inputs);
  runtime.execute_ms += relational_detail::ElapsedMs(execute_begin);
  RETURN_IF_FAIL(executed.GetStatus());
  Relation result = executed.MoveValue();
  rows_.clear();
  spill_files_.clear();
  spill_file_idx_ = 0;
  spill_reader_.reset();
  virtual_null_rows_ = 0;
  offset_ = 0;
  RETURN_IF_FAIL(AttachRelationResult(result, &output_schema_,
                                      &total_row_count_, &virtual_null_rows_,
                                      &rows_, &spill_files_));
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
  return RunStreamBatch([&] { return Initialize(); }, initialized_,
                        output_schema_, &virtual_null_rows_, &rows_, &offset_,
                        &spill_files_, &spill_file_idx_, &spill_reader_,
                        destination, max_rows,
                        [&](const Status& st) { FailWith(st); });
}

void RelationalExecutor::Dump(std::ostream& output, int /*indent*/) const {
  if (!initialized_) {
    output << "RelationalExecutor(not executed)";
    return;
  }
  const ER empty_rt;
  const ER& rt = runtime_keep_ ? *runtime_keep_ : empty_rt;
  output << "RelationalExecutor(materialized=" << total_row_count_
         << ", hash_joins=" << hash_joins_
         << ", hybrid_hash_joins=" << hybrid_hash_joins_
         << ", in_memory_hash_joins=" << in_memory_hash_joins_
         << ", nested_loop_joins=" << nested_loop_joins_
         << ", join_comparisons=" << join_comparisons_
         << ", peak_intermediate_rows=" << peak_intermediate_rows_;
  const auto kv = [&](const char* k, auto v) {
    output << ", " << k << "=" << v;
  };
  kv("relation_spills", rt.relation_spills);
  kv("correlated_index_builds", rt.correlated_index_builds);
  kv("prebuilt_exists_index_builds", rt.prebuilt_exists_index_builds);
  kv("prebuilt_exists_index_rows", rt.prebuilt_exists_index_rows);
  kv("prebuilt_exists_keys", rt.prebuilt_exists_keys);
  kv("correlated_index_probes", rt.correlated_index_probes);
  kv("correlated_result_cache_hits", rt.correlated_result_cache_hits);
  kv("shared_exists_build_reuses", rt.shared_exists_build_reuses);
  kv("correlated_distinct_keys", correlated_distinct_keys_);
  kv("uncorrelated_cache_hits", rt.uncorrelated_cache_hits);
  kv("uncorrelated_hash_builds", rt.uncorrelated_hash_builds);
  kv("uncorrelated_hash_probes", rt.uncorrelated_hash_probes);
  kv("exists_short_circuit_queries", rt.exists_short_circuit_queries);
  kv("correlated_domain_filter_builds", rt.correlated_domain_filter_builds);
  kv("scan_ms", rt.scan_ms);
  kv("filter_ms", rt.filter_ms);
  kv("join_ms", rt.join_ms);
  kv("project_ms", rt.project_ms);
  kv("sort_ms", rt.sort_ms);
  kv("topn_finish_uses", rt.topn_finish_uses);
  kv("topn_finish_capacity", rt.topn_finish_capacity);
  kv("topn_finish_input_rows", rt.topn_finish_input_rows);
  kv("planning_ms", rt.planning_ms);
  kv("join_estimate_ms", rt.join_estimate_ms);
  kv("dictionary_aggregations", rt.dictionary_aggregations);
  kv("dictionary_summary_aggregations", rt.dictionary_summary_aggregations);
  kv("dictionary_aggregate_rows", rt.dictionary_aggregate_rows);
  kv("partitioned_dictionary_aggregations",
     rt.partitioned_dictionary_aggregations);
  kv("partitioned_numeric_aggregations", rt.partitioned_numeric_aggregations);
  kv("aggregate_ms", rt.aggregate_ms);
  kv("grouped_join_fusions", rt.grouped_join_fusions);
  kv("pushed_group_rows", rt.pushed_group_rows);
  kv("pushed_group_joins", rt.pushed_group_joins);
  kv("transfer_seed_rows", rt.transfer_seed_rows);
  kv("transfer_scan_tested", rt.transfer_scan_tested);
  kv("transfer_scan_rejected", rt.transfer_scan_rejected);
  kv("streamed_grouped_joins", rt.streamed_grouped_joins);
  kv("selective_index_scans", rt.selective_index_scans);
  kv("selective_index_rows", rt.selective_index_rows);
  kv("search_index_scans", rt.search_index_scans);
  kv("search_index_candidates", rt.search_index_candidates);
  kv("search_index_fallbacks", rt.search_index_fallbacks);
  kv("search_index_postings", rt.search_index_postings);
  kv("search_index_posting_ms", rt.search_index_posting_ms);
  kv("search_index_fetch_ms", rt.search_index_fetch_ms);
  kv("base_scan_cache_hits", rt.base_scan_cache_hits);
  kv("aggregate_input_rows", rt.aggregate_input_rows);
  kv("aggregate_groups", rt.aggregate_groups);
  kv("aggregate_updates", rt.aggregate_updates);
  kv("scan_rows", rt.scan_rows);
  kv("scan_output_rows", rt.scan_output_rows);
  kv("execute_ms", rt.execute_ms);
  kv("boundary_ms", rt.boundary_ms);
  kv("build_input_ms", rt.build_input_ms);
  kv("window_ms", rt.window_ms);
  kv("window_layout_ms", rt.window_layout_ms);
  kv("window_input_rows", rt.window_input_rows);
  kv("rank_bounds", rt.rank_bounds);
  kv("deferred_materialize_ms", rt.deferred_materialize_ms);
  kv("scan_values_decoded", rt.scan_values_decoded);
  kv("scan_values_available", rt.scan_values_available);
  output << ")";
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
  Sp<Stmt> explain_statement;
  const Stmt* effective = statement_.get();
  size_t collapsed_boundaries = 0;
  Vec<Str> pushed_derived_predicates;
  Vec<std::pair<Str, size_t>> union_pushdowns;
  const auto clean_predicate = [](const Expr& expr) {
    Str text = expr ? expr->ToString() : Str();
    if (text.size() >= 2 && text.front() == '(' && text.back() == ')') {
      text = text.substr(1, text.size() - 2);
    }
    return text;
  };
  relational_detail::CteMap explain_ctes;
  for (const auto& [name, query] : statement_->WithQueries()) {
    (void)query;
    explain_ctes.emplace(name, nullptr);
  }
  while (true) {
    const bool had_derived_source = effective->Sources().size() == 1 &&
                                    effective->Sources()[0].query != nullptr;
    Vec<Expr> outer_where_before;
    Vec<Expr> inner_where_before;
    Vec<Expr> inner_qualify_before;
    size_t union_branches_before = 0;
    if (had_derived_source) {
      const Stmt& derived = *effective->Sources()[0].query;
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
    Sp<Stmt> next = relational_detail::OptimizeDerivedBoundaries(
        *effective, explain_ctes, context_);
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
      const Vec<Expr> outer_where_after =
          SplitConjuncts(effective->WhereClause());
      if (outer_where_after.size() < outer_where_before.size()) {
        const Stmt& after_derived = *effective->Sources()[0].query;
        const Vec<Expr> inner_where_after =
            SplitConjuncts(after_derived.WhereClause());
        const Vec<Expr> inner_qualify_after =
            SplitConjuncts(after_derived.Qualify());
        if (union_branches_before > 0) {
          std::unordered_set<Str> remaining_outer;
          for (const Expr& expr : outer_where_after) {
            remaining_outer.insert(clean_predicate(expr));
          }
          for (const Expr& expr : outer_where_before) {
            Str text = clean_predicate(expr);
            if (!text.empty() && !remaining_outer.contains(text)) {
              union_pushdowns.emplace_back(std::move(text),
                                           union_branches_before);
            }
          }
        } else {
          auto append_tail = [&](const Vec<Expr>& after, size_t start) {
            for (size_t i = start; i < after.size(); ++i) {
              if (Str text = clean_predicate(after[i]); !text.empty()) {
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
  if (!pushed_derived_predicates.empty()) {
    output << "  PredicateMoveAround\n";
    for (const Str& predicate : pushed_derived_predicates) {
      output << "  " << predicate << " below Subquery\n";
    }
  } else if (collapsed_boundaries > 0 &&
             relational_detail::FlattenableProjectionDepth(*statement_) > 1 &&
             statement_->WhereClause() && effective->WhereClause()) {
    Str predicate = clean_predicate(effective->WhereClause());
    output << "  PredicateMoveAround\n"
           << "  " << predicate << " below Subquery\n";
  }
  if (initialized_) {
    const ER empty_rt;
    const ER& rt = runtime_keep_ ? *runtime_keep_ : empty_rt;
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
