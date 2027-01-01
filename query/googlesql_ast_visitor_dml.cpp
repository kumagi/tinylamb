/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <array>
#include <bit>
#include <cctype>
#include <cstddef>
#include <functional>
#include <limits>

#include "common/constants.hpp"
#include "common/set_operation.hpp"
#include "common/value_type.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/window_eval.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/function_registry.hpp"
#include "expression/lambda_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "plan/plan.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_ast_visitor_internal.hpp"
#include "query/sql_normalizer.hpp"
#include "table/table.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/constraint.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/vector.hpp"

namespace tinylamb::ast_visitor_detail {

struct VisibleCteEntry {
  const SelectStatement* owner{nullptr};
  std::string name_lower;
  const SelectStatement* body{nullptr};
  std::string depth_col;
  size_t visible_limit{0};
};

struct LatticeTypeEnv {
  TransactionContext* ctx{nullptr};
  const std::unordered_map<std::string, Plan>* inherited_ctes{nullptr};
  const std::unordered_map<std::string, size_t>* shadowed_ctes{nullptr};
  const std::vector<VisibleCteEntry>* visible_ctes{nullptr};
  bool in_correlated_scope{false};
};

struct FromInputColumns {
  std::unordered_set<std::string> names;
  std::unordered_set<std::string> source_quals;
  bool complete{true};
};

std::vector<std::string> OrderedWithNames(const SelectStatement& stmt);
FromInputColumns CollectFromInputColumns(const SelectStatement& stmt,
                                         const LatticeTypeEnv* env);
bool TryBuildGroupingSetLattice(
    SelectStatement& stmt, const std::vector<Expression>& keys,
    const std::vector<std::vector<size_t>>& index_sets,
    const LatticeTypeEnv& type_env);

namespace {

using Node = GoogleSqlAstNode;
using SelectPtr = std::shared_ptr<SelectStatement>;
using StmtPtr = std::unique_ptr<Statement>;
using ExprVec = std::vector<Expression>;
using StrVec = std::vector<std::string>;
using StrSet = std::unordered_set<std::string>;
using SV = std::string_view;
using std::string;
using NamedVec = std::vector<NamedExpression>;

bool IsGroupingCall(const Expression& e, ExprVec* args = nullptr,
                    bool* is_id = nullptr) {
  if (!e || e->Type() != TypeTag::kFunctionCallExp) {
    return false;
  }
  const auto& call = e->AsFunctionCallExpression();
  if (call.FuncName() != "grouping" && call.FuncName() != "grouping_id") {
    return false;
  }
  if (is_id != nullptr) {
    *is_id = call.FuncName() == "grouping_id";
  }
  if (args != nullptr) {
    *args = call.Args();
  }
  return true;
}

bool StopsGroupingWalk(TypeTag t) {
  return t == TypeTag::kAggregateExp || t == TypeTag::kWindowFunctionExp ||
         t == TypeTag::kQueryExp;
}

template <typename Fn>
StatusOr<Expression> MapChildrenIfChanged(const Expression& e, Fn&& fn) {
  ExprVec children = ExpressionChildren(e);
  bool changed = false;
  for (Expression& child : children) {
    ASSIGN_OR_RETURN(Expression, next, fn(child));
    if (next->ToString() != child->ToString()) {
      child = std::move(next);
      changed = true;
    }
  }
  return changed ? WithExpressionChildren(e, std::move(children)) : e;
}

void CollectWindowCalls(const Expression& e,
                        std::vector<const WindowFunctionCallExpression*>* out) {
  if (!e || e->Type() == TypeTag::kAggregateExp ||
      e->Type() == TypeTag::kQueryExp) {
    return;
  }
  if (e->Type() == TypeTag::kWindowFunctionExp) {
    out->push_back(&e->AsWindowFunctionCallExpression());
    return;
  }
  for (const Expression& c : ExpressionChildren(e)) {
    CollectWindowCalls(c, out);
  }
}

bool HasWindowCall(const Expression& e) {
  std::vector<const WindowFunctionCallExpression*> calls;
  CollectWindowCalls(e, &calls);
  return !calls.empty();
}

bool OnlyReferencesWrapperColumns(const Expression& e, const string& alias) {
  if (!e) {
    return true;
  }
  if (StopsGroupingWalk(e->Type())) {
    return false;
  }
  if (e->Type() == TypeTag::kColumnValue) {
    return e->AsColumnValue().GetColumnName().schema == alias;
  }
  return std::ranges::all_of(ExpressionChildren(e), [&](const Expression& c) {
    return OnlyReferencesWrapperColumns(c, alias);
  });
}

bool IsWindowCountStarArg(const WindowFunctionCallExpression& w, size_t arg_idx,
                          const Expression& arg) {
  return arg_idx == 0 && w.function == "COUNT" && w.args.size() == 1 &&
         !w.distinct && arg && arg->Type() == TypeTag::kColumnValue &&
         arg->AsColumnValue().GetColumnName().schema.empty() &&
         arg->AsColumnValue().GetColumnName().name == "*";
}

StatusOr<Expression> RewireWindowInputs(
    const Expression& e, const string& alias,
    const std::unordered_map<string, string>& hidden) {
  if (!e || e->Type() == TypeTag::kAggregateExp ||
      e->Type() == TypeTag::kQueryExp) {
    return e;
  }
  if (e->Type() == TypeTag::kWindowFunctionExp) {
    const auto& w = e->AsWindowFunctionCallExpression();
    ExprVec children = ExpressionChildren(e);
    const size_t mapped_count = w.args.size() + w.inner_order_by.size() +
                                w.partition_by.size() + w.order_by.size();
    for (size_t i = 0; i < mapped_count; ++i) {
      if (i < w.args.size() && IsWindowCountStarArg(w, i, children[i])) {
        continue;
      }
      const auto it = hidden.find(children[i]->ToString());
      if (it == hidden.end()) {
        return AstStatus(
            "window function input over GROUPING SETS / ROLLUP / CUBE was "
            "not materialized: " +
            children[i]->ToString());
      }
      children[i] = ColumnValueExp(ColumnName(alias, it->second));
    }
    return WithExpressionChildren(e, std::move(children));
  }
  return MapChildrenIfChanged(e, [&](const Expression& c) {
    return RewireWindowInputs(c, alias, hidden);
  });
}

string BranchCol(size_t i) { return "$gsc" + std::to_string(i); }
string HiddenCol(size_t i) { return "$gsw" + std::to_string(i); }

bool ExprReferencesUnqualifiedCol(  // NOLINT(misc-no-recursion)
    const Expression& e, SV target_lower);

Status RewriteGroupingSetBranchStmt(SelectStatement& branch,
                                    const NamedVec& src_list,
                                    const std::vector<ExprVec>& all_sets,
                                    const GroupingSetKeyTexts& key_texts,
                                    const ExprVec& active,
                                    const ExprVec* window_inputs,
                                    const FromInputColumns& from_cols) {
  const GroupingSetBranchContext ctx = key_texts.ForBranch(active);
  const bool windowed = window_inputs != nullptr;
  auto is_single_set_qual_identity = [&](const NamedExpression& item,
                                         SV lname) -> bool {
    if (all_sets.size() != 1 || !item.expression ||
        item.expression->Type() != TypeTag::kColumnValue) {
      return false;
    }
    const ColumnName& col = item.expression->AsColumnValue().GetColumnName();
    return !col.schema.empty() && Lower(col.name) == lname &&
           from_cols.source_quals.contains(Lower(col.schema));
  };
  // When FROM columns cannot be resolved completely (opaque source such as
  // UNION BY NAME, VECTOR_SEARCH, untyped ARRAY UNNEST, or AS STRUCT), fail
  // closed if any unqualified grouping key matches a non-identity SELECT alias
  // absent from known FROM columns (and not self-referencing that name), rather
  // than skipping inactive-branch alias nulling or leaving GROUP BY dangling.
  // Single-set non-windowed queries keep original SELECT names and have no
  // inactive branches, so runtime binding enforces FROM-first precedence.
  if (!from_cols.complete && (all_sets.size() > 1 || windowed)) {
    StrSet all_unqual_keys;
    for (const auto& set : all_sets) {
      for (const Expression& k : set) {
        if (k && k->Type() == TypeTag::kColumnValue &&
            k->AsColumnValue().GetColumnName().schema.empty()) {
          all_unqual_keys.insert(Lower(key_texts.TextOf(k)));
        }
      }
    }
    for (const NamedExpression& item : src_list) {
      if (!item.expression || item.name.empty()) {
        continue;
      }
      const string lname = Lower(item.name);
      if (!all_unqual_keys.contains(lname) || from_cols.names.contains(lname) ||
          ExprReferencesUnqualifiedCol(item.expression, lname) ||
          is_single_set_qual_identity(item, lname)) {
        continue;
      }
      return AstStatus("cannot disambiguate grouping set key '" + item.name +
                       "' against SELECT alias over an opaque FROM source");
    }
  }
  StrSet active_unqual_keys;
  if (all_sets.size() == 1) {
    for (const Expression& k : active) {
      if (k && k->Type() == TypeTag::kColumnValue &&
          k->AsColumnValue().GetColumnName().schema.empty()) {
        active_unqual_keys.insert(Lower(key_texts.TextOf(k)));
      }
    }
  }
  StrSet inactive_aliases, active_aliases;
  auto add_unqualified = [&](const Expression& k, StrSet* dst,
                             bool only_inact) {
    if (!from_cols.complete) {
      return;
    }
    if (k && k->Type() == TypeTag::kColumnValue &&
        k->AsColumnValue().GetColumnName().schema.empty() &&
        (!only_inact || !ctx.active_key_texts.contains(key_texts.TextOf(k)))) {
      const string lname = Lower(key_texts.TextOf(k));
      // GROUP BY / HAVING resolve FROM columns before SELECT aliases; only
      // names absent from FROM can refer to a SELECT-list alias.
      if (!from_cols.names.contains(lname)) {
        dst->insert(lname);
      }
    }
  };
  for (const auto& set : all_sets) {
    for (const Expression& k : set) {
      add_unqualified(k, &inactive_aliases, true);
    }
  }
  for (const Expression& k : active) {
    add_unqualified(k, &active_aliases, false);
  }
  // Windowed branches rename projected aliases to internal `$gscN` slots, so
  // record active SELECT-list alias definitions (strictly when FROM columns
  // are completely resolved and do not shadow the alias) to substitute into
  // GROUP BY, HAVING, and hidden window-input expressions.
  std::unordered_map<string, Expression> alias_exprs;
  if (windowed && from_cols.complete && !active_aliases.empty()) {
    std::unordered_map<string, size_t> alias_counts;
    for (const NamedExpression& item : src_list) {
      if (!item.name.empty()) {
        ++alias_counts[Lower(item.name)];
      }
    }
    for (const NamedExpression& item : src_list) {
      if (!item.name.empty() && item.expression &&
          !HasWindowCall(item.expression) &&
          !ContainsAggregate(item.expression) &&
          !ContainsGroupingCall(item.expression) &&
          !ContainsVolatileCall(item.expression) &&
          !select_rewrite_detail::ContainsQueryExpression(item.expression)) {
        const string lname = Lower(item.name);
        if (active_aliases.contains(lname) && alias_counts[lname] == 1 &&
            !from_cols.names.contains(lname) &&
            item.expression->ToString() != item.name) {
          alias_exprs.emplace(lname, item.expression);
        }
      }
    }
  }
  const std::function<StatusOr<Expression>(const Expression&)> expand_aliases =
      [&](const Expression& e) -> StatusOr<Expression> {
    if (!e || alias_exprs.empty() || StopsGroupingWalk(e->Type())) {
      return e;
    }
    if (e->Type() == TypeTag::kColumnValue) {
      const ColumnName& col = e->AsColumnValue().GetColumnName();
      if (col.schema.empty()) {
        if (const auto it = alias_exprs.find(Lower(col.name));
            it != alias_exprs.end()) {
          return it->second;
        }
      }
      return e;
    }
    return MapChildrenIfChanged(e, expand_aliases);
  };
  NamedVec out;
  out.reserve(src_list.size() + (windowed ? window_inputs->size() : 0));
  for (size_t j = 0; j < src_list.size(); ++j) {
    const NamedExpression& item = src_list[j];
    const string out_name = windowed ? BranchCol(j) : item.name;
    if (!item.expression) {
      out.push_back(windowed ? NamedExpression(out_name, item.expression)
                             : item);
      continue;
    }
    if (windowed && HasWindowCall(item.expression)) {
      continue;
    }
    const string text = item.expression->ToString();
    const string lower_name = item.name.empty() ? "" : Lower(item.name);
    const bool is_active =
        ctx.active_key_texts.contains(text) ||
        (!lower_name.empty() && active_aliases.contains(lower_name) &&
         !ContainsGroupingCall(item.expression)) ||
        (!lower_name.empty() && active_unqual_keys.contains(lower_name) &&
         is_single_set_qual_identity(item, lower_name));
    const bool is_inactive =
        !is_active &&
        ((!windowed && ctx.all_key_texts.contains(text)) ||
         (!lower_name.empty() && inactive_aliases.contains(lower_name)));
    if (is_inactive) {
      out.emplace_back(out_name, ConstantValueExp(Value()));
    } else if (is_active) {
      out.push_back(windowed ? NamedExpression(out_name, item.expression)
                             : item);
    } else {
      ASSIGN_OR_RETURN(Expression, rw,
                       RewriteGroupingSetBranch(item.expression, ctx));
      out.emplace_back(out_name, std::move(rw));
    }
  }
  if (windowed) {
    for (size_t i = 0; i < window_inputs->size(); ++i) {
      ASSIGN_OR_RETURN(Expression, rw,
                       RewriteGroupingSetBranch((*window_inputs)[i], ctx));
      if (!alias_exprs.empty()) {
        ASSIGN_OR_RETURN(Expression, expanded, expand_aliases(rw));
        rw = std::move(expanded);
      }
      out.emplace_back(HiddenCol(i), std::move(rw));
    }
    if (out.empty()) {
      out.emplace_back(BranchCol(0), ConstantValueExp(Value(int64_t{0})));
    }
  }
  branch.SetSelectList(std::move(out));
  if (branch.Having()) {
    ASSIGN_OR_RETURN(Expression, h,
                     RewriteGroupingSetBranch(branch.Having(), ctx));
    if (!alias_exprs.empty()) {
      ASSIGN_OR_RETURN(Expression, expanded, expand_aliases(h));
      h = std::move(expanded);
    }
    branch.SetHaving(std::move(h));
  }
  ExprVec keys = active;
  if (!alias_exprs.empty()) {
    for (Expression& k : keys) {
      ASSIGN_OR_RETURN(Expression, expanded, expand_aliases(k));
      k = std::move(expanded);
    }
  }
  if (keys.empty()) {
    keys.push_back(ConstantValueExp(Value(int64_t{0})));
    branch.SetGroupAll(true);
  }
  branch.SetGroupBy(std::move(keys));
  if (windowed) {
    branch.SetOrderBy({});
  }
  return Status::kSuccess;
}

Status ExpandGroupingSetBranches(SelectStatement& stmt,
                                 const SelectStatement& base,
                                 const std::vector<ExprVec>& sets,
                                 const GroupingSetKeyTexts& key_texts,
                                 const ExprVec* window_inputs,
                                 const FromInputColumns& from_cols) {
  for (size_t i = 0; i < sets.size(); ++i) {
    if (i == 0) {
      RETURN_IF_FAIL(RewriteGroupingSetBranchStmt(stmt, base.SelectList(), sets,
                                                  key_texts, sets[0],
                                                  window_inputs, from_cols));
      continue;
    }
    auto branch = std::make_shared<SelectStatement>(base);
    RETURN_IF_FAIL(RewriteGroupingSetBranchStmt(*branch, base.SelectList(),
                                                sets, key_texts, sets[i],
                                                window_inputs, from_cols));
    branch->SetOrderBy({});
    branch->SetLimit(std::nullopt);
    branch->SetOffset(0);
    branch->SetWithTies(false);
    branch->ClearWithQueries();
    stmt.AddSetOperation(SetOperationKind::kUnionAll, std::move(branch));
  }
  return Status::kSuccess;
}

void LiftGroupingInput(const SelectPtr& stmt, size_t count) {
  if (count > 1 && stmt->Sources().size() == 1 &&
      stmt->Sources()[0].query != nullptr && !stmt->Sources()[0].is_lateral &&
      !stmt->Sources()[0].sample && stmt->Sources()[0].using_columns.empty() &&
      !stmt->Sources()[0].from_nested_join) {
    string cte_name = "__tinylamb_gset_src";
    size_t suffix = 1;
    while (stmt->WithQueries().contains(cte_name) ||
           std::ranges::any_of(stmt->Sources()[0].query->Sources(),
                               [&](const auto& source) {
                                 return Lower(source.table) == cte_name;
                               })) {
      cte_name = "__tinylamb_gset_src_" + std::to_string(suffix++);
    }
    SelectSource lifted_src = stmt->Sources()[0];
    SelectPtr derived = std::move(lifted_src.query);
    if (lifted_src.alias.empty()) {
      lifted_src.alias = cte_name;
    }
    lifted_src.table = cte_name;
    stmt->AddWithQuery(cte_name, std::move(derived));
    stmt->SetSources({std::move(lifted_src)});
  }
}

bool ExprReferencesUnqualifiedCol(  // NOLINT(misc-no-recursion)
    const Expression& e, SV target_lower) {
  if (!e || StopsGroupingWalk(e->Type())) {
    return false;
  }
  if (e->Type() == TypeTag::kColumnValue) {
    const ColumnName& col = e->AsColumnValue().GetColumnName();
    return col.schema.empty() && Lower(col.name) == target_lower;
  }
  return std::ranges::any_of(ExpressionChildren(e), [&](const Expression& c) {
    return ExprReferencesUnqualifiedCol(c, target_lower);
  });
}

bool HasAliasedGroupingKey(const NamedVec& select_list, const ExprVec& keys,
                           const FromInputColumns& from_cols) {
  for (const NamedExpression& item : select_list) {
    if (!item.expression || item.name.empty()) {
      continue;
    }
    const string lname = Lower(item.name);
    if (from_cols.names.contains(lname) ||
        ExprReferencesUnqualifiedCol(item.expression, lname)) {
      continue;
    }
    for (const Expression& k : keys) {
      if (k && k->Type() == TypeTag::kColumnValue &&
          k->AsColumnValue().GetColumnName().schema.empty() &&
          Lower(k->AsColumnValue().GetColumnName().name) == lname &&
          item.expression->ToString() != k->ToString()) {
        return true;
      }
    }
  }
  return false;
}

StatusOr<SelectPtr> ExpandGroupingSetsWithWindowsImpl(
    const SelectPtr& stmt, const std::vector<ExprVec>& sets,
    const LatticeTypeEnv* type_env = nullptr,
    const ExprVec* lattice_keys = nullptr,
    const std::vector<std::vector<size_t>>* lattice_index_sets = nullptr,
    bool require_lattice = false) {
  const string alias = "$grouping_sets_window";
  const NamedVec orig_select = stmt->SelectList();
  std::vector<const WindowFunctionCallExpression*> window_calls;
  for (const NamedExpression& item : orig_select) {
    CollectWindowCalls(item.expression, &window_calls);
  }
  const bool has_windows = !window_calls.empty();
  const auto is_valid_ordinal = [&](const SelectStatement::OrderByTerm& term) {
    return term.ordinal_resolved && term.resolved_ordinal >= 1 &&
           term.resolved_ordinal <= orig_select.size() &&
           orig_select[term.resolved_ordinal - 1].expression != nullptr;
  };
  for (const auto& term : stmt->OrderBy()) {
    if (!is_valid_ordinal(term) && HasWindowCall(term.expression)) {
      return AstStatus(
          "window functions in ORDER BY with GROUPING SETS / ROLLUP / CUBE "
          "are not supported; reference the select-list alias instead");
    }
  }
  ExprVec window_inputs;
  std::unordered_map<string, string> hidden;
  auto add_input = [&](const Expression& in) -> Status {
    if (!in) {
      return Status::kSuccess;
    }
    if (HasWindowCall(in)) {
      return AstStatus(
          "nested window functions with GROUPING SETS / ROLLUP / "
          "CUBE are not supported");
    }
    if (hidden.emplace(in->ToString(), HiddenCol(window_inputs.size()))
            .second) {
      window_inputs.push_back(in);
    }
    return Status::kSuccess;
  };
  for (const auto* call : window_calls) {
    if (call->where_filter) {
      return AstStatus(
          "AGG(x WHERE p) OVER (...) with GROUPING SETS / ROLLUP / CUBE is "
          "not supported");
    }
    for (size_t i = 0; i < call->args.size(); ++i) {
      if (!IsWindowCountStarArg(*call, i, call->args[i])) {
        RETURN_IF_FAIL(add_input(call->args[i]));
      }
    }
    for (const Expression& e : call->partition_by) {
      RETURN_IF_FAIL(add_input(e));
    }
    for (const auto* vec : {&call->order_by, &call->inner_order_by}) {
      for (const WindowOrderTerm& t : *vec) {
        RETURN_IF_FAIL(add_input(t.expression));
      }
    }
  }

  std::unordered_map<string, size_t> name_counts;
  for (const NamedExpression& item : orig_select) {
    if (const string out_name = ProjectionOutputName(item); !out_name.empty()) {
      ++name_counts[Lower(out_name)];
    }
  }
  std::unordered_map<string, size_t> by_name, by_text, by_lower_col;
  StrSet window_names;
  for (size_t j = 0; j < orig_select.size(); ++j) {
    const NamedExpression& item = orig_select[j];
    if (item.expression && HasWindowCall(item.expression)) {
      if (!item.name.empty() && name_counts[Lower(item.name)] == 1) {
        window_names.insert(Lower(item.name));
      }
      continue;
    }
    if (const string out_name = ProjectionOutputName(item);
        !out_name.empty() && name_counts[Lower(out_name)] == 1) {
      by_name.emplace(Lower(out_name), j);
    }
    if (item.expression) {
      const string txt = item.expression->ToString();
      if (item.expression->Type() == TypeTag::kColumnValue) {
        by_lower_col.emplace(Lower(txt), j);
      }
      by_text.emplace(txt, j);
    }
  }
  const std::function<StatusOr<Expression>(const Expression&)> rebind =
      [&](const Expression& e) -> StatusOr<Expression> {
    if (!e || StopsGroupingWalk(e->Type())) {
      return e;
    }
    if (e->Type() == TypeTag::kColumnValue) {
      const ColumnName& col = e->AsColumnValue().GetColumnName();
      if (col.schema.empty()) {
        if (const auto it = by_name.find(Lower(col.name));
            it != by_name.end()) {
          return ColumnValueExp(ColumnName(alias, BranchCol(it->second)));
        }
      } else if (const auto it = by_lower_col.find(Lower(e->ToString()));
                 it != by_lower_col.end()) {
        return ColumnValueExp(ColumnName(alias, BranchCol(it->second)));
      }
      return e;
    }
    return MapChildrenIfChanged(e, rebind);
  };

  std::vector<SelectStatement::OrderByTerm> wrapper_terms;
  wrapper_terms.reserve(stmt->OrderBy().size());
  for (SelectStatement::OrderByTerm term : stmt->OrderBy()) {
    const Expression te = term.expression;
    if (is_valid_ordinal(term)) {
      const size_t idx = term.resolved_ordinal - 1;
      const Expression& target = orig_select[idx].expression;
      if (HasWindowCall(target)) {
        ASSIGN_OR_RETURN(Expression, rw,
                         RewireWindowInputs(target, alias, hidden));
        term.expression = ReapplyCollation(std::move(rw), te);
      } else {
        term.expression = ReapplyCollation(
            ColumnValueExp(ColumnName(alias, BranchCol(idx))), te);
      }
      wrapper_terms.push_back(std::move(term));
      continue;
    }
    const bool bare_win =
        te && te->Type() == TypeTag::kColumnValue &&
        te->AsColumnValue().GetColumnName().schema.empty() &&
        window_names.contains(Lower(te->AsColumnValue().GetColumnName().name));
    if (!te || te->Type() == TypeTag::kConstantValue || bare_win) {
      wrapper_terms.push_back(std::move(term));
      continue;
    }
    term.ordinal_resolved = false;
    term.resolved_ordinal = 0;
    if (ContainsGroupingCall(te)) {
      RETURN_IF_FAIL(add_input(te));
      term.expression =
          ColumnValueExp(ColumnName(alias, hidden.at(te->ToString())));
    } else {
      ASSIGN_OR_RETURN(Expression, rb, rebind(te));
      if (const auto it = by_text.find(rb->ToString()); it != by_text.end()) {
        term.expression =
            ColumnValueExp(ColumnName(alias, BranchCol(it->second)));
      } else if (OnlyReferencesWrapperColumns(rb, alias)) {
        term.expression = std::move(rb);
      } else {
        // Use the un-rebound expression `te` so partially substituted wrapper
        // references never leak into the inner grouping query.
        RETURN_IF_FAIL(add_input(te));
        term.expression =
            ColumnValueExp(ColumnName(alias, hidden.at(te->ToString())));
      }
    }
    wrapper_terms.push_back(std::move(term));
  }

  const std::optional<size_t> limit =
      stmt->HasLimit() ? std::optional<size_t>(stmt->Limit()) : std::nullopt;
  const size_t offset = stmt->Offset();
  const bool with_ties = stmt->WithTies();

  const FromInputColumns from_cols = CollectFromInputColumns(*stmt, type_env);
  bool used_lattice = false;
  if (type_env != nullptr && lattice_keys != nullptr &&
      lattice_index_sets != nullptr && lattice_index_sets->size() >= 2 &&
      !HasAliasedGroupingKey(orig_select, *lattice_keys, from_cols)) {
    SelectStatement candidate = *stmt;
    NamedVec inner_select;
    inner_select.reserve(orig_select.size() + window_inputs.size());
    for (size_t j = 0; j < orig_select.size(); ++j) {
      const NamedExpression& item = orig_select[j];
      if (item.expression && HasWindowCall(item.expression)) {
        continue;
      }
      inner_select.emplace_back(BranchCol(j), item.expression);
    }
    for (size_t i = 0; i < window_inputs.size(); ++i) {
      inner_select.emplace_back(HiddenCol(i), window_inputs[i]);
    }
    if (inner_select.empty()) {
      inner_select.emplace_back(BranchCol(0),
                                ConstantValueExp(Value(int64_t{0})));
    }
    candidate.SetSelectList(std::move(inner_select));
    candidate.SetOrderBy({});
    candidate.SetLimit(std::nullopt);
    candidate.SetOffset(0);
    candidate.SetWithTies(false);
    if (TryBuildGroupingSetLattice(candidate, *lattice_keys,
                                   *lattice_index_sets, *type_env)) {
      *stmt = std::move(candidate);
      used_lattice = true;
    }
  }
  if (!used_lattice) {
    if (require_lattice) {
      return SelectPtr{};
    }
    const GroupingSetKeyTexts key_texts(sets);
    // Snapshot before mutating *stmt.
    LiftGroupingInput(stmt, sets.size());
    const SelectStatement
        base =  // NOLINT(performance-unnecessary-copy-initialization)
        *stmt;
    RETURN_IF_FAIL(ExpandGroupingSetBranches(*stmt, base, sets, key_texts,
                                             &window_inputs, from_cols));
  }

  NamedVec wrapper_list;
  wrapper_list.reserve(orig_select.size());
  for (size_t j = 0; j < orig_select.size(); ++j) {
    const NamedExpression& item = orig_select[j];
    string name = ProjectionOutputName(item);
    if (!HasWindowCall(item.expression)) {
      if (name.empty() && item.expression && !has_windows) {
        name = item.expression->ToString();
      }
      wrapper_list.emplace_back(
          std::move(name), ColumnValueExp(ColumnName(alias, BranchCol(j))));
    } else {
      ASSIGN_OR_RETURN(Expression, rw,
                       RewireWindowInputs(item.expression, alias, hidden));
      wrapper_list.emplace_back(std::move(name), std::move(rw));
    }
  }

  auto wrapper = std::make_shared<SelectStatement>();
  SelectSource src;
  src.query = stmt;
  src.alias = alias;
  src.join_type = JoinType::kCross;
  wrapper->SetSources({std::move(src)});
  wrapper->SetSelectList(std::move(wrapper_list));
  wrapper->SetOrderBy(std::move(wrapper_terms));
  wrapper->SetLimit(limit);
  wrapper->SetOffset(offset);
  wrapper->SetWithTies(with_ties);
  stmt->SetLimit(std::nullopt);
  stmt->SetOffset(0);
  stmt->SetWithTies(false);
  return wrapper;
}

SelectSource MakePivotResult(const SelectSource& from, SelectPtr query,
                             string alias) {
  SelectSource to;
  to.join_type = from.join_type;
  to.join_condition = from.join_condition;
  to.unnest = from.unnest;
  to.offset_alias = from.offset_alias;
  to.is_lateral = from.is_lateral;
  to.from_nested_join = from.from_nested_join;
  to.using_columns = from.using_columns;
  to.query = std::move(query);
  to.alias = std::move(alias);
  return to;
}

struct ColumnTypeInfo {
  ValueType type{ValueType::kNull};
  bool is_unsigned{false};
  bool is_bool{false};
  uint8_t integer_bits{64};
  DeclaredNumericKind numeric_kind{DeclaredNumericKind::kNone};
  uint64_t max_length{0};
  uint16_t vector_dimension{0};
  uint8_t numeric_precision{0};
  uint8_t numeric_scale{Column::kUnspecifiedNumericScale};
};

StatusOr<std::optional<int64_t>> ParseMaxOrIntParam(const Node& p,
                                                    bool allow_max,
                                                    SV invalid_msg) {
  if (p.kind == "MaxLiteral") {
    return allow_max ? StatusOr<std::optional<int64_t>>(std::nullopt)
                     : AstErr(invalid_msg);
  }
  if (p.kind == "Identifier") {
    ASSIGN_OR_RETURN(string, id, Identifier(p));
    if (allow_max && Lower(id) == "max") {
      return std::optional<int64_t>{std::nullopt};
    }
    return AstErr(string(invalid_msg) + ": " + id);
  }
  if (p.kind == "IntLiteral") {
    ASSIGN_OR_RETURN(int64_t, val, ParseIntLiteral(p));
    return std::optional<int64_t>{val};
  }
  return AstErr(invalid_msg);
}

Status ParseColumnTypeParameters(const Node& type_params, const string& type,
                                 ColumnTypeInfo* info) {
  const auto params = NonTrivia(type_params);
  if (type == "string" || type == "varchar" || type == "char" ||
      type == "character" || type == "bytes") {
    if (params.size() != 1) {
      return AstErr(type + " accepts exactly 1 length parameter");
    }
    ASSIGN_OR_RETURN(
        std::optional<int64_t>, len,
        ParseMaxOrIntParam(*params[0], true,
                           "invalid length parameter for " + type));
    if (!len.has_value()) {
      info->max_length = 0;
      return Status::kSuccess;
    }
    if (*len <= 0) {
      return AstErr(type + " length parameter must be positive");
    }
    info->max_length = static_cast<uint64_t>(*len);
    return Status::kSuccess;
  }
  if (type == "vector") {
    if (params.size() != 1 || params[0]->kind != "IntLiteral") {
      return AstErr("vector requires a single integer dimension VECTOR(n)");
    }
    ASSIGN_OR_RETURN(int64_t, dim, ParseIntLiteral(*params[0]));
    if (dim < 1 || std::cmp_greater(dim, kMaxVectorDimension)) {
      return AstErr("vector dimension out of range (1.." +
                    std::to_string(kMaxVectorDimension) + ")");
    }
    info->vector_dimension = static_cast<uint16_t>(dim);
    return Status::kSuccess;
  }
  if (type == "float") {
    if (params.size() != 1 || params[0]->kind != "IntLiteral") {
      return AstErr("float accepts a single integer precision parameter");
    }
    ASSIGN_OR_RETURN(int64_t, prec, ParseIntLiteral(*params[0]));
    if (prec < 1 || prec > 53) {
      return AstErr("float precision out of range (1..53)");
    }
    info->numeric_kind =
        prec <= 24 ? DeclaredNumericKind::kFloat32 : DeclaredNumericKind::kNone;
    return Status::kSuccess;
  }
  const bool is_big = type == "bignumeric" || type == "bigdecimal";
  if (is_big || type == "numeric" || type == "decimal" || type == "dec") {
    if (params.empty() || params.size() > 2) {
      return AstErr(type + " accepts 1 or 2 type parameters");
    }
    const int64_t max_p = is_big ? 76 : 38, max_s = is_big ? 38 : 9;
    ASSIGN_OR_RETURN(
        std::optional<int64_t>, parsed_p,
        ParseMaxOrIntParam(*params[0], is_big,
                           "invalid precision parameter for " + type));
    const bool p_is_max = !parsed_p.has_value();
    int64_t p_val = 0, s_val = 0;
    if (!p_is_max) {
      if (*parsed_p < 1 || *parsed_p > max_p) {
        return AstErr(type + " precision out of range (1.." +
                      std::to_string(max_p) + ")");
      }
      p_val = *parsed_p;
    }
    if (params.size() == 2) {
      if (params[1]->kind != "IntLiteral") {
        return AstErr("invalid scale parameter for " + type);
      }
      ASSIGN_OR_RETURN(int64_t, parsed_s, ParseIntLiteral(*params[1]));
      if (parsed_s < 0 || parsed_s > max_s) {
        return AstErr(type + " scale out of range (0.." +
                      std::to_string(max_s) + ")");
      }
      s_val = parsed_s;
    }
    if (!p_is_max && s_val > p_val) {
      return AstErr(type + " scale cannot exceed precision");
    }
    info->numeric_precision = p_is_max ? 0 : static_cast<uint8_t>(p_val);
    info->numeric_scale = static_cast<uint8_t>(s_val);
    return Status::kSuccess;
  }
  return AstErr("type " + type + " does not accept type parameters");
}

const Node* ColumnSchemaOf(const Node& def) {
  return ChildAny(
      def, {"SimpleColumnSchema", "ArrayColumnSchema", "StructColumnSchema"});
}

StatusOr<ColumnTypeInfo> ColumnType(const Node* schema) {
  if (schema == nullptr) {
    return AstErr("column type missing");
  }
  if (schema->kind == "ArrayColumnSchema") {
    return ColumnTypeInfo{.type = ValueType::kArray};
  }
  if (schema->kind == "StructColumnSchema") {
    return ColumnTypeInfo{.type = ValueType::kStruct};
  }
  if (schema->kind != "SimpleColumnSchema") {
    return AstErr("unsupported column type " + schema->kind);
  }
  ASSIGN_OR_RETURN(string, raw, ReqPathAst(*schema, "column type missing"));
  std::erase(raw, '`');
  const string t = Lower(raw);
  if (t.starts_with("proto<") || t.find('.') != SV::npos) {
    return ColumnTypeInfo{.type = ValueType::kVarChar};
  }
  using VT = ValueType;
  using NK = DeclaredNumericKind;
  struct Entry {
    SV name;
    VT type;
    uint8_t bits;
    uint8_t flags;  // 1=unsigned, 2=bool
    NK nk;
    constexpr Entry(SV n, VT ty, uint8_t b = 64, uint8_t f = 0,
                    NK k = NK::kNone)
        : name(n), type(ty), bits(b), flags(f), nk(k) {}
  };
  static constexpr std::array<Entry, 37> kTypes = {{
      {"bool", VT::kInt64, 64, 2},
      {"boolean", VT::kInt64, 64, 2},
      {"int", VT::kInt64},
      {"int64", VT::kInt64},
      {"integer", VT::kInt64},
      {"bigint", VT::kInt64},
      {"int32", VT::kInt64, 32},
      {"int16", VT::kInt64, 16},
      {"smallint", VT::kInt64, 16},
      {"int8", VT::kInt64, 8},
      {"uint", VT::kInt64, 64, 1},
      {"uint64", VT::kInt64, 64, 1},
      {"uint32", VT::kInt64, 32, 1},
      {"uint16", VT::kInt64, 16, 1},
      {"uint8", VT::kInt64, 8, 1},
      {"float", VT::kDouble, 64, 0, NK::kFloat32},
      {"float32", VT::kDouble, 64, 0, NK::kFloat32},
      {"real", VT::kDouble, 64, 0, NK::kFloat32},
      {"numeric", VT::kNumeric, 64, 0, NK::kNumeric},
      {"decimal", VT::kNumeric, 64, 0, NK::kNumeric},
      {"dec", VT::kNumeric, 64, 0, NK::kNumeric},
      {"bignumeric", VT::kNumeric, 64, 0, NK::kBigNumeric},
      {"bigdecimal", VT::kNumeric, 64, 0, NK::kBigNumeric},
      {"double", VT::kDouble},
      {"float64", VT::kDouble},
      {"date", VT::kDate},
      {"interval", VT::kInterval},
      {"string", VT::kVarChar},
      {"varchar", VT::kVarChar},
      {"char", VT::kVarChar},
      {"character", VT::kVarChar},
      {"timestamp", VT::kTimestamp},
      {"bytes", VT::kBytes},
      {"vector", VT::kBytes},
      {"datetime", VT::kDatetime},
      {"time", VT::kTime},
      {"json", VT::kVarChar},
  }};
  ColumnTypeInfo info;
  if (const auto* const it = std::ranges::find_if(
          kTypes, [&](const Entry& e) { return e.name == t; });
      it != kTypes.end()) {
    info = {.type = it->type,
            .is_unsigned = (it->flags & 1) != 0,
            .is_bool = (it->flags & 2) != 0,
            .integer_bits = it->bits,
            .numeric_kind = it->nk};
  } else if (t == "array" || t.starts_with("array<")) {
    info.type = VT::kArray;
  } else {
    return AstErr("unsupported column type " + t);
  }
  if (const Node* tp = schema->Child("TypeParameterList")) {
    RETURN_IF_FAIL(ParseColumnTypeParameters(*tp, t, &info));
  }
  if (t == "vector" && info.vector_dimension == 0) {
    return AstErr(
        "VECTOR column type requires a dimension parameter "
        "VECTOR(n)");
  }
  return info;
}

Column ColumnOfInfo(const string& name, const ColumnTypeInfo& info) {
  Column col(ColumnName("", name), info.type);
  col.SetIntegerBits(info.integer_bits);
  col.SetUnsigned(info.is_unsigned);
  col.SetBool(info.is_bool);
  col.SetDeclaredNumericKind(info.numeric_kind);
  col.SetMaxLength(info.max_length);
  if (info.vector_dimension > 0) {
    col.SetVectorDimension(info.vector_dimension);
  }
  col.SetNumericParameters(info.numeric_precision, info.numeric_scale);
  return col;
}

StatusOr<Collation> ParseColumnCollate(const Node& collate_node) {
  ASSIGN_OR_RETURN(const Node*, spec,
                   ReqChildAst(collate_node, "StringLiteral",
                               "column COLLATE requires a string literal"));
  ASSIGN_OR_RETURN(string, sname, DecodeString(*spec));
  const std::optional<Collation> coll = CollationOfSpec(sname);
  if (!coll.has_value()) {
    return AstErr("unsupported column COLLATE spec: " + sname);
  }
  return *coll;
}

// Records the element type of an ARRAY column or the field types of a STRUCT
// column, so INSERT can check values and readers know the element type.
Status AttachNestedColumns(const Node& schema, Column* col, size_t depth) {
  if (depth + 1 >= Column::kMaxNestingDepth) {
    return AstErr("column type nests too deeply");
  }
  auto part = [&](const Node* part_schema,
                  const string& name) -> StatusOr<Column> {
    if (part_schema != nullptr &&
        part_schema->Child("ColumnAttributeList") != nullptr) {
      return AstErr(
          "attributes inside ARRAY or STRUCT types are not supported");
    }
    std::optional<Collation> coll;
    if (part_schema != nullptr) {
      for (const Node* cn : part_schema->Children("Collate")) {
        if (coll.has_value()) {
          return AstErr("column has more than one COLLATE clause");
        }
        ASSIGN_OR_RETURN(Collation, parsed, ParseColumnCollate(*cn));
        coll = parsed;
      }
    }
    ASSIGN_OR_RETURN(ColumnTypeInfo, info, ColumnType(part_schema));
    Column c = ColumnOfInfo(name, info);
    if (c.IsVector()) {
      return AstErr("VECTOR is not supported inside ARRAY or STRUCT types");
    }
    if (info.type == ValueType::kArray || info.type == ValueType::kStruct) {
      RETURN_IF_FAIL(AttachNestedColumns(*part_schema, &c, depth + 1));
    }
    if (coll.has_value()) {
      if (c.Type() != ValueType::kVarChar) {
        return AstErr("COLLATE is only supported on STRING columns");
      }
      c.SetCollation(static_cast<uint8_t>(*coll));
    }
    return c;
  };
  std::vector<Column> parts;
  if (schema.kind == "ArrayColumnSchema") {
    const Node* elem = nullptr;
    for (const auto& c : schema.children) {
      if (c->kind.ends_with("ColumnSchema")) {
        elem = c.get();
        break;
      }
    }
    if (elem != nullptr && elem->kind == "ArrayColumnSchema") {
      return AstErr("ARRAY of ARRAY is not supported");
    }
    ASSIGN_OR_RETURN(Column, e, part(elem, ""));
    parts.push_back(std::move(e));
  } else {
    for (const Node* f : schema.Children("StructColumnField")) {
      string name;
      if (const Node* id = f->Child("Identifier")) {
        ASSIGN_OR_RETURN(string, n, Identifier(*id));
        name = std::move(n);
      }
      ASSIGN_OR_RETURN(Column, fc, part(ColumnSchemaOf(*f), name));
      parts.push_back(std::move(fc));
    }
  }
  return col->SetNestedColumns(std::move(parts)) == Status::kSuccess
             ? Status::kSuccess
             : AstErr("invalid ARRAY or STRUCT column type");
}

StatusOr<ForeignKeyDef::Action> ParseForeignKeyAction(const Node& ref,
                                                      SV clause) {
  const Node* actions = ref.Child("ForeignKeyActions");
  if (actions == nullptr) {
    return ForeignKeyDef::Action::kNoAction;
  }
  const string detail = UpperCopy(actions->detail);
  const string marker = string(clause) + " ";
  const size_t pos = detail.find(marker);
  if (pos == SV::npos ||
      SV(detail).substr(pos + marker.size()).starts_with("NO ACTION")) {
    return ForeignKeyDef::Action::kNoAction;
  }
  return AstErr("only NO ACTION referential actions are supported");
}

StatusOr<ForeignKeyDef> VisitForeignKeyReference(const Node& ref,
                                                 StrVec child_cols) {
  if (child_cols.empty()) {
    return AstErr("bad FOREIGN KEY");
  }
  if (!ref.detail.empty() && !HasDetail(ref, "MATCH SIMPLE")) {
    return AstErr("only MATCH SIMPLE foreign keys are supported");
  }
  ASSIGN_OR_RETURN(const Node*, cols,
                   ReqChildAst(ref, "ColumnList", "bad FOREIGN KEY"));
  ASSIGN_OR_RETURN(string, parent, ReqPathAst(ref, "bad FOREIGN KEY"));
  ASSIGN_OR_RETURN(StrVec, parent_cols, CollectIdentifiers(*cols));
  if (parent_cols.size() != child_cols.size()) {
    return AstErr("FOREIGN KEY column count mismatch");
  }
  ASSIGN_OR_RETURN(ForeignKeyDef::Action, on_del,
                   ParseForeignKeyAction(ref, "ON DELETE"));
  ASSIGN_OR_RETURN(ForeignKeyDef::Action, on_upd,
                   ParseForeignKeyAction(ref, "ON UPDATE"));
  return ForeignKeyDef{.name = {},
                       .child_columns = std::move(child_cols),
                       .parent_table = std::move(parent),
                       .parent_columns = std::move(parent_cols),
                       .on_delete = on_del,
                       .on_update = on_upd,
                       .enforced = true};
}

StatusOr<string> ValidateCreateTableOptions(const Node& root) {
  const Node* options = root.Child("OptionsList");
  if (options == nullptr) {
    return string();
  }
  string engine;
  for (const Node* entry : options->Children("OptionsEntry")) {
    ASSIGN_OR_RETURN(
        const Node*, name_node,
        ReqChildAst(*entry, "Identifier", "bad CREATE TABLE option"));
    ASSIGN_OR_RETURN(string, key, Identifier(*name_node));
    if (const string lk = Lower(key);
        lk != "engine" && lk != "storage_engine") {
      return AstErr("unsupported CREATE TABLE option " + key);
    }
    string val_str;
    for (const auto& child : entry->children) {
      if (child.get() == name_node) {
        continue;
      }
      if (child->kind == "PathExpression" || child->kind == "Identifier") {
        RETURN_IF_FAIL(SetFrom(
            child->kind == "PathExpression" ? Path(*child) : Identifier(*child),
            &val_str));
      } else {
        ASSIGN_OR_RETURN(Expression, expr, VisitExpression(*child));
        if (!expr) {
          return AstErr(
              "unsupported CREATE TABLE engine option "
              "expression");
        }
        StatusOr<Value> val = expr->TryEvaluate(Row(), Schema());
        if (!val.HasValue() || val.Value().type != ValueType::kVarChar) {
          return AstErr("CREATE TABLE engine option must be a string");
        }
        val_str = string(val.Value().value.varchar_value);
      }
      break;
    }
    val_str = Lower(val_str);
    if (val_str != "lstable" && val_str != "lst" && val_str != "pax" &&
        val_str != "columnar" && val_str != "default") {
      return AstErr("unknown storage engine " + val_str);
    }
    if (!engine.empty() && engine != val_str) {
      string msg = "conflicting CREATE TABLE engine options (";
      msg.append(engine).append(" vs ").append(val_str).push_back(')');
      return AstErr(msg);
    }
    engine = std::move(val_str);
  }
  return engine;
}

SV DetailTokenValue(SV detail, SV key) {
  const size_t pos = detail.find(key);
  if (pos == SV::npos ||
      (pos > 0 &&
       (std::isalnum(static_cast<unsigned char>(detail[pos - 1])) != 0 ||
        detail[pos - 1] == '_'))) {
    return {};
  }
  size_t end = pos + key.size();
  while (end < detail.size() &&
         std::isalpha(static_cast<unsigned char>(detail[end])) != 0) {
    ++end;
  }
  return detail.substr(pos + key.size(), end - (pos + key.size()));
}

StatusOr<int64_t> AssertRowsModifiedValue(const Node& node) {
  ASSIGN_OR_RETURN(
      const Node*, lit,
      ReqChildAst(node, "IntLiteral", "ASSERT_ROWS_MODIFIED without count"));
  ASSIGN_OR_RETURN(int64_t, count, ParseIntLiteral(*lit));
  if (count < 0) {
    return AstErr("ASSERT_ROWS_MODIFIED count must be non-negative");
  }
  return count;
}

template <typename Stmt>
Status ApplyAssertRows(const Node& root, Stmt* stmt) {
  if (const Node* n = root.Child("AssertRowsModified")) {
    ASSIGN_OR_RETURN(int64_t, count, AssertRowsModifiedValue(*n));
    stmt->SetAssertRowsModified(count);
  }
  return Status::kSuccess;
}

template <typename Stmt>
Status ApplyAliasAndAssert(const Node& root, Stmt* stmt) {
  ASSIGN_OR_RETURN(string, alias, Alias(root));
  if (!alias.empty()) {
    stmt->SetAlias(std::move(alias));
  }
  return ApplyAssertRows(root, stmt);
}

// Extracts the single WHERE expression child (skipping target by identity so
// bare-column predicates like `WHERE flag` are not dropped as PathExpressions).
StatusOr<Expression> ExtractDmlWhere(const Node& node, const Node* target,
                                     bool skip_update_items, SV ret_err,
                                     SV from_err, SV multi_err) {
  const Node* candidate = nullptr;
  bool multiple = false;
  for (const auto& child : node.children) {
    const SV k = child->kind;
    if (child.get() == target || IsTriviaOrHint(k) || k == "Alias" ||
        k == "AssertRowsModified" ||
        (skip_update_items && k == "UpdateItemList") ||
        (from_err.empty() && k == "FromClause")) {
      continue;
    }
    if (k == "ReturningClause") {
      return AstErr(ret_err);
    }
    if (k == "FromClause") {
      return AstErr(from_err);
    }
    multiple |= candidate != nullptr;
    candidate = child.get();
  }
  if (multiple) {
    return AstErr(multi_err);
  }
  return candidate != nullptr ? VisitExpression(*candidate)
                              : StatusOr<Expression>(Expression{});
}

template <typename Fn>
Status ParseUpdateSetItems(const Node& items_node, SV bad_msg,
                           bool require_plain_col, Fn&& emit) {
  for (const Node* item : items_node.Children("UpdateItem")) {
    const Node* set = item->Child("UpdateSetValue");
    if (set == nullptr || set->children.size() < 2) {
      return AstErr(bad_msg);
    }
    if (require_plain_col && set->children[0]->kind != "PathExpression") {
      return AstErr("MERGE UPDATE SET target must be a column");
    }
    ASSIGN_OR_RETURN(string, col, Path(*set->children[0]));
    if (require_plain_col && col.find('.') != SV::npos) {
      return AstErr("MERGE UPDATE SET does not support dotted field targets");
    }
    ASSIGN_OR_RETURN(Expression, val, VisitExpression(*set->children[1]));
    emit(std::move(col), std::move(val));
  }
  return Status::kSuccess;
}

StatusOr<std::vector<ExprVec>> ParseInsertValuesRows(const Node& row_list) {
  const auto insert_rows = row_list.Children("InsertValuesRow");
  std::vector<ExprVec> rows;
  rows.reserve(insert_rows.size());
  for (const Node* row : insert_rows) {
    ExprVec values;
    values.reserve(row->children.size());
    for (const auto& v : row->children) {
      if (!IsTriviaOrHint(v->kind)) {
        RETURN_IF_FAIL(VisitPush(*v, &values));
      }
    }
    rows.push_back(std::move(values));
  }
  return rows;
}

StatusOr<OnConflictClause> ParseOnConflictClause(const Node& node) {
  OnConflictClause clause;
  const SV act = DetailTokenValue(node.detail, "conflict_action=");
  clause.action = act == "NOTHING"  ? OnConflictAction::kDoNothing
                  : act == "UPDATE" ? OnConflictAction::kDoUpdate
                                    : OnConflictAction::kNone;
  if (clause.action == OnConflictAction::kNone) {
    return AstErr("unsupported ON CONFLICT action: " + node.detail);
  }
  std::vector<const Node*> extra;
  for (const auto& child : node.children) {
    if (IsTriviaOrHint(child->kind)) {
      continue;
    }
    if (child->kind == "ColumnList") {
      ASSIGN_OR_RETURN(StrVec, cols, CollectIdentifiers(*child));
      clause.conflict_columns.insert(clause.conflict_columns.end(),
                                     std::make_move_iterator(cols.begin()),
                                     std::make_move_iterator(cols.end()));
    } else if (child->kind == "UpdateItemList") {
      if (clause.action != OnConflictAction::kDoUpdate) {
        return AstErr("ON CONFLICT DO NOTHING cannot have SET items");
      }
      RETURN_IF_FAIL(ParseUpdateSetItems(
          *child, "unsupported ON CONFLICT DO UPDATE SET item", false,
          [&](string col, Expression val) {
            clause.conflict_updates.emplace_back(std::move(col),
                                                 std::move(val));
          }));
    } else {
      extra.push_back(child.get());
    }
  }
  if (clause.action == OnConflictAction::kDoUpdate) {
    if (clause.conflict_updates.empty()) {
      return AstErr(
          "ON CONFLICT DO UPDATE requires at least one SET "
          "assignment");
    }
    if (extra.size() > 1) {
      return AstErr("multiple WHERE expressions in ON CONFLICT DO UPDATE");
    }
    if (!extra.empty()) {
      RETURN_IF_FAIL(VisitInto(*extra.front(), &clause.conflict_where));
    }
  } else if (!extra.empty()) {
    return AstErr("unexpected clause in ON CONFLICT DO NOTHING");
  }
  return clause;
}

StatusOr<NamedVec> ParseReturningClause(const Node& node) {
  if (node.Child("Alias") != nullptr) {
    return AstErr("INSERT ... THEN RETURN WITH ACTION is not supported");
  }
  ASSIGN_OR_RETURN(const Node*, list,
                   ReqChildAst(node, "SelectList", "empty THEN RETURN clause"));
  NamedVec items;
  for (const Node* col : list->Children("SelectColumn")) {
    ASSIGN_OR_RETURN(string, alias, Alias(*col));
    const Node* expr_node =
        FirstChildExcept(*col, {"Alias", "Location", "Hint"});
    if (expr_node == nullptr) {
      return AstErr("empty expression in THEN RETURN");
    }
    if (expr_node->kind == "Star") {
      items.emplace_back("*", ColumnValueExp(ColumnName("*")));
    } else if (expr_node->kind == "DotStar") {
      ASSIGN_OR_RETURN(
          string, prefix,
          ReqPathAst(*expr_node, "malformed table.* in THEN RETURN"));
      items.emplace_back("*",
                         ColumnValueExp(ColumnName(std::move(prefix), "*")));
    } else {
      ASSIGN_OR_RETURN(Expression, expr, VisitExpression(*expr_node));
      if (alias.empty() && expr && expr->Type() == TypeTag::kColumnValue) {
        alias = expr->AsColumnValue().GetColumnName().name;
      }
      items.emplace_back(std::move(alias), std::move(expr));
    }
  }
  if (items.empty()) {
    return AstErr("empty THEN RETURN clause");
  }
  return items;
}

struct DmlSourceResult {
  SelectPtr source;
  string alias;
  const Node* table_node{nullptr};
  const Node* subquery_node{nullptr};
};

StatusOr<DmlSourceResult> ParseDmlSource(const Node& container, SV stmt_name,
                                         bool single_from_item) {
  DmlSourceResult out;
  out.table_node = container.Child("TablePathExpression");
  out.subquery_node = container.Child("TableSubquery");
  const string bad_src = "bad " + string(stmt_name) + " source";
  if (out.table_node == nullptr && out.subquery_node == nullptr) {
    return AstErr(bad_src);
  }
  if (single_from_item) {
    for (const auto& c : container.children) {
      if (c.get() != out.table_node && c.get() != out.subquery_node &&
          !IsTriviaOrHint(c->kind) &&
          (out.table_node == nullptr || c->kind != "Alias")) {
        return AstErr(string(stmt_name) + " supports a single from item");
      }
    }
  }
  const Node* src_node =
      out.table_node != nullptr ? out.table_node : out.subquery_node;
  SelectSource base;
  if (out.table_node != nullptr) {
    ASSIGN_OR_RETURN(string, name, ReqPathAst(*out.table_node, bad_src));
    ASSIGN_OR_RETURN(string, tbl_alias, Alias(*out.table_node));
    out.alias = tbl_alias.empty() ? name : std::move(tbl_alias);
    out.source = std::make_shared<SelectStatement>(
        NamedVec{NamedExpression("", ColumnValueExp("*"))}, StrVec{name},
        Expression{});
    base.table = std::move(name);
  } else {
    ASSIGN_OR_RETURN(
        const Node*, qn,
        ReqChildAst(*out.subquery_node, "Query", bad_src + " subquery"));
    ASSIGN_OR_RETURN(SelectPtr, sq, VisitQuery(*qn));
    ASSIGN_OR_RETURN(string, sa, Alias(*out.subquery_node));
    out.source = std::move(sq);
    out.alias = std::move(sa);
    base.query = out.source;
  }
  base.alias = out.alias;
  const Node* pivot = src_node->Child("PivotClause");
  const Node* unpivot = src_node->Child("UnpivotClause");
  if (pivot != nullptr || unpivot != nullptr) {
    ASSIGN_OR_RETURN(SelectSource, expanded,
                     pivot != nullptr
                         ? ExpandPivotSource(std::move(base), *pivot)
                         : ExpandUnpivotSource(base, *unpivot));
    if (expanded.query != nullptr) {
      out.source = std::move(expanded.query);
    } else {
      auto wrapped = std::make_shared<SelectStatement>(
          NamedVec{NamedExpression("", ColumnValueExp("*"))}, StrVec{},
          Expression{});
      wrapped->SetSources({expanded});
      out.source = std::move(wrapped);
    }
    if (!expanded.alias.empty()) {
      out.alias = std::move(expanded.alias);
    }
  }
  if (out.table_node == nullptr && out.alias.empty()) {
    const string p = stmt_name == "MERGE" ? "MERGE source" : string(stmt_name);
    return AstErr(p + " subquery requires an alias");
  }
  return out;
}

}  // namespace

bool ContainsAggregate(const Expression& e) {
  if (!e) {
    return false;
  }
  switch (e->Type()) {
    case TypeTag::kAggregateExp:
      return true;
    case TypeTag::kBinaryExp:
    case TypeTag::kUnaryExp:
    case TypeTag::kCaseExp:
    case TypeTag::kFunctionCallExp:
    case TypeTag::kInExp:
    case TypeTag::kArrayExp:
    case TypeTag::kCastExp:
      return std::ranges::any_of(ExpressionChildren(e), ContainsAggregate);
    default:
      return false;
  }
}

bool ContainsGroupingCall(const Expression& e) {
  if (!e) {
    return false;
  }
  if (IsGroupingCall(e)) {
    return true;
  }
  return !StopsGroupingWalk(e->Type()) &&
         std::ranges::any_of(ExpressionChildren(e), ContainsGroupingCall);
}

GroupingSetKeyTexts::GroupingSetKeyTexts(
    const std::vector<ExprVec>& grouping_sets) {
  for (const auto& set : grouping_sets) {
    for (const Expression& key : set) {
      if (auto [it, inserted] = by_expression_.try_emplace(key.get());
          inserted) {
        it->second = key->ToString();
        all_.insert(it->second);
      }
    }
  }
}

GroupingSetBranchContext GroupingSetKeyTexts::ForBranch(
    const ExprVec& active) const {
  GroupingSetBranchContext ctx{.all_key_texts = all_, .active_key_texts = {}};
  ctx.active_key_texts.reserve(active.size());
  for (const Expression& key : active) {
    ctx.active_key_texts.insert(TextOf(key));
  }
  return ctx;
}

StatusOr<Expression> RewriteGroupingSetBranch(
    const Expression& e, const GroupingSetBranchContext& ctx) {
  if (!e) {
    return e;
  }
  ExprVec args;
  bool is_id = false;
  if (IsGroupingCall(e, &args, &is_id)) {
    const string fn = is_id ? "GROUPING_ID" : "GROUPING";
    if (args.empty()) {
      return AstStatus(fn + " requires at least one argument");
    }
    if (args.size() > 64) {
      return AstStatus(fn + " accepts at most 64 arguments");
    }
    uint64_t mask = 0;
    for (size_t i = 0; i < args.size(); ++i) {
      if (!args[i]) {
        return AstStatus(fn + " argument is malformed");
      }
      const string text = args[i]->ToString();
      if (!ctx.all_key_texts.contains(text)) {
        string msg = fn;
        msg.append(" argument must appear in the GROUP BY list: ").append(text);
        return AstStatus(std::move(msg));
      }
      if (!ctx.active_key_texts.contains(text)) {
        mask |= uint64_t{1} << (args.size() - 1 - i);
      }
    }
    Value res(static_cast<int64_t>(mask));
    if (std::cmp_greater(mask, std::numeric_limits<int64_t>::max())) {
      res.SetUnsigned();
    }
    return ConstantValueExp(res);
  }
  if (StopsGroupingWalk(e->Type())) {
    return e;
  }
  const string text = e->ToString();
  if (ctx.active_key_texts.contains(text)) {
    return e;
  }
  if (ctx.all_key_texts.contains(text)) {
    return ConstantValueExp(Value());
  }
  if (e->Type() == TypeTag::kColumnValue) {
    return AstStatus(
        "selected column must appear in a GROUP BY grouping set: " + text);
  }
  return MapChildrenIfChanged(
      e, [&](const Expression& c) { return RewriteGroupingSetBranch(c, ctx); });
}

// Factor the common FROM and WHERE of grouping-set branches. Only project
// input columns, leaving expression evaluation (including aggregate arguments
// and HAVING) in its original branch. Before binding we cannot safely flatten
// qualified references, nested scopes or ambiguous select-list aliases.
static SelectPtr GroupingJoinInput(const SelectStatement& stmt,
                                   const std::vector<ExprVec>& sets) {
  if (stmt.Sources().size() < 2) return nullptr;
  NamedVec projection;
  StrSet columns, aliases;
  const auto visit = [&](auto&& self, const Expression& e,
                         bool project) -> bool {
    if (!e) return true;
    if (e->Type() == TypeTag::kQueryExp ||
        e->Type() == TypeTag::kWindowFunctionExp)
      return false;
    if (e->Type() == TypeTag::kAggregateExp) {
      const auto& agg = e->AsAggregateExpression();
      if (agg.NeedsGroupContext() || !agg.InnerGroupBy().empty() ||
          !self(self, agg.WhereFilter(), project))
        return false;
    }
    if (project && e->Type() == TypeTag::kColumnValue) {
      const auto& col = e->AsColumnValue().GetColumnName();
      if (!col.schema.empty() || col.name == "*") return false;
      const string key = Lower(col.name);
      if (aliases.contains(key) && !columns.contains(key)) return false;
      if (columns.insert(key).second)
        projection.emplace_back(col.name, ColumnValueExp(col));
    }
    return std::ranges::all_of(ExpressionChildren(e), [&](const auto& c) {
      return self(self, c, project);
    });
  };
  auto shareable = [&](const Expression& e) {
    return !ContainsVolatileCall(e) && visit(visit, e, false);
  };
  if (!shareable(stmt.WhereClause())) return nullptr;
  for (const auto& src : stmt.Sources()) {
    if (src.query || src.unnest || src.is_lateral || src.sample ||
        src.vector_search || src.from_nested_join ||
        !src.using_columns.empty() || !shareable(src.join_condition))
      return nullptr;
  }
  for (const auto& item : stmt.SelectList()) {
    if (!visit(visit, item.expression, true)) return nullptr;
  }
  for (const auto& item : stmt.SelectList()) {
    if (!item.name.empty()) aliases.insert(Lower(item.name));
  }
  for (const auto& set : sets) {
    for (const auto& key : set) {
      if (!visit(visit, key, true)) return nullptr;
    }
  }
  if (!visit(visit, stmt.Having(), true) || projection.empty()) return nullptr;
  auto input = std::make_shared<SelectStatement>(
      std::move(projection), stmt.FromClause(), stmt.WhereClause());
  input->SetSources(stmt.Sources());
  for (const auto& [alias, table] : stmt.Aliases())
    input->AddAlias(alias, table);
  input->MarkComplex();
  return input;
}

bool ExprContainsLiteral(  // NOLINT(misc-no-recursion)
    const Expression& e) {
  if (!e) {
    return false;
  }
  const TypeTag t = e->Type();
  if (t == TypeTag::kConstantValue || t == TypeTag::kIntervalExp) {
    return true;
  }
  return std::ranges::any_of(ExpressionChildren(e), ExprContainsLiteral);
}

std::vector<std::string> OrderedWithNames(const SelectStatement& stmt) {
  std::vector<std::string> ordered;
  std::unordered_set<std::string> seen;
  ordered.reserve(stmt.WithQueries().size());
  for (const std::string& wn : stmt.WithQueryOrder()) {
    if (stmt.WithQueries().contains(wn) && seen.insert(wn).second) {
      ordered.push_back(wn);
    }
  }
  std::vector<std::string> extra;
  for (const auto& [wn, _] : stmt.WithQueries()) {
    if (seen.insert(wn).second) {
      extra.push_back(wn);
    }
  }
  std::ranges::sort(extra);
  ordered.insert(ordered.end(), extra.begin(), extra.end());
  return ordered;
}

struct LocalCteOverlay {
  const SelectStatement* owner{nullptr};
  std::vector<std::string> ordered_names;
  size_t visible_prefix{0};
  const LocalCteOverlay* parent{nullptr};
};

bool IsOwnerOnVisibleStack(const SelectStatement& stmt,
                           const LatticeTypeEnv* env, size_t env_limit) {
  if (env == nullptr || env->visible_ctes == nullptr) {
    return false;
  }
  for (size_t i = env_limit; i-- > 0;) {
    if ((*env->visible_ctes)[i].owner == &stmt) {
      return true;
    }
  }
  return false;
}

bool IsKnownScalarSqlTypeName(SV lower_type) {
  static constexpr std::array<SV, 18> kScalarTypes = {
      "int64",    "int32",     "uint64",  "uint32",     "float64",  "double",
      "bool",     "string",    "varchar", "bytes",      "date",     "time",
      "datetime", "timestamp", "numeric", "bignumeric", "interval", "json",
  };
  return std::ranges::find(kScalarTypes, lower_type) != kScalarTypes.end();
}

enum class StarExpandMode : uint8_t {
  kFromScope,
  kUnqualifiedStar,
  kQualifiedStar,
};

SV TrimAsciiWs(SV s) {
  while (!s.empty() &&
         std::isspace(static_cast<unsigned char>(s.front())) != 0) {
    s.remove_prefix(1);
  }
  while (!s.empty() &&
         std::isspace(static_cast<unsigned char>(s.back())) != 0) {
    s.remove_suffix(1);
  }
  return s;
}

bool IsBracedObjectText(SV s) {
  s = TrimAsciiWs(s);
  return s.size() >= 2 && s.front() == '{' && s.back() == '}';
}

bool IsStrictNonStructScalarCastType(SV type_name) {
  SV s = TrimAsciiWs(type_name);
  if (const size_t open = s.find('('); open != string::npos) {
    if (s.back() != ')') {
      return false;
    }
    int depth = 0;
    for (size_t i = open; i < s.size(); ++i) {
      if (s[i] == '(') {
        ++depth;
      } else if (s[i] == ')') {
        if (--depth < 0) {
          return false;
        }
        if (depth == 0 && i + 1 != s.size()) {
          return false;
        }
      }
    }
    if (depth != 0) {
      return false;
    }
    s = TrimAsciiWs(s.substr(0, open));
  }
  const string lower = Lower(s);
  static constexpr auto kStrictScalarCastTypes = std::to_array<SV>({
      "int64",      "int",        "integer", "bigint",  "smallint", "tinyint",
      "byteint",    "int32",      "int16",   "int8",    "uint64",   "uint32",
      "uint16",     "uint8",      "bool",    "boolean", "float64",  "float32",
      "float",      "double",     "real",    "numeric", "decimal",  "dec",
      "bignumeric", "bigdecimal", "date",    "time",    "datetime", "timestamp",
      "interval",
  });
  return std::ranges::find(kStrictScalarCastTypes, lower) !=
         kStrictScalarCastTypes.end();
}

bool IsProvablyNonStructScalarExpr(const Expression& elem) {
  if (!elem) {
    return false;
  }
  switch (elem->Type()) {
    case TypeTag::kConstantValue: {
      const Value& v = elem->AsConstantValue().GetValue();
      if (v.type == ValueType::kStruct || v.type == ValueType::kNull) {
        return false;
      }
      if (v.type == ValueType::kVarChar &&
          IsBracedObjectText(v.value.varchar_value)) {
        return false;
      }
      return true;
    }
    case TypeTag::kIntervalExp:
    case TypeTag::kUnaryExp:
    case TypeTag::kBinaryExp:
      return true;
    case TypeTag::kCastExp:
      return IsStrictNonStructScalarCastType(
          elem->AsCastExpression().TargetTypeName());
    default:
      return false;
  }
}

bool TryCollectValueStructFields(const Value& v, std::vector<string>* fields) {
  if (v.type != ValueType::kStruct || v.StructFields().empty()) {
    return false;
  }
  std::vector<string> local;
  local.reserve(v.StructFields().size());
  for (const auto& [fname, _] : v.StructFields()) {
    if (fname.empty()) {
      return false;
    }
    local.push_back(Lower(fname));
  }
  fields->insert(fields->end(), std::make_move_iterator(local.begin()),
                 std::make_move_iterator(local.end()));
  return true;
}

bool ParseDeclaredStructFieldNamesFallback(SV sql_type,
                                           std::vector<string>* fields) {
  const SV trimmed = TrimAsciiWs(sql_type);
  const string lower_prefix =
      Lower(trimmed.substr(0, std::min<size_t>(6, trimmed.size())));
  if (lower_prefix != "struct") {
    return false;
  }
  const SV after_kw = TrimAsciiWs(trimmed.substr(6));
  if (after_kw.size() < 2 || after_kw.front() != '<' ||
      after_kw.back() != '>') {
    return false;
  }
  const SV inner = after_kw.substr(1, after_kw.size() - 2);
  std::vector<SV> parts;
  int angle = 0;
  int paren = 0;
  bool in_bt = false;
  bool in_sq = false;
  bool in_dq = false;
  size_t start = 0;
  for (size_t i = 0; i < inner.size(); ++i) {
    const char c = inner[i];
    if (in_bt) {
      if (c == '\\' && i + 1 < inner.size()) {
        ++i;
      } else if (c == '`') {
        in_bt = false;
      }
      continue;
    }
    if (in_sq) {
      if (c == '\\' && i + 1 < inner.size()) {
        ++i;
      } else if (c == '\'') {
        in_sq = false;
      }
      continue;
    }
    if (in_dq) {
      if (c == '\\' && i + 1 < inner.size()) {
        ++i;
      } else if (c == '"') {
        in_dq = false;
      }
      continue;
    }
    if (c == '`') {
      in_bt = true;
    } else if (c == '\'') {
      in_sq = true;
    } else if (c == '"') {
      in_dq = true;
    } else if (c == '<') {
      ++angle;
    } else if (c == '>') {
      if (--angle < 0) {
        return false;
      }
    } else if (c == '(') {
      ++paren;
    } else if (c == ')') {
      if (--paren < 0) {
        return false;
      }
    } else if (c == ',' && angle == 0 && paren == 0) {
      parts.push_back(inner.substr(start, i - start));
      start = i + 1;
    }
  }
  if (angle != 0 || paren != 0 || in_bt || in_sq || in_dq) {
    return false;
  }
  parts.push_back(inner.substr(start));
  if (parts.empty()) {
    return false;
  }
  std::vector<string> local;
  local.reserve(parts.size());
  static constexpr auto kTypeTrailingKw = std::to_array<SV>({
      "not",
      "collate",
      "options",
      "default",
      "format",
      "precision",
      "varying",
      "with",
      "without",
      "unsigned",
      "signed",
  });
  for (SV part : parts) {
    part = TrimAsciiWs(part);
    if (part.empty()) {
      return false;
    }
    string fname;
    size_t pos = 0;
    if (part.front() == '`') {
      pos = 1;
      bool closed = false;
      while (pos < part.size()) {
        if (part[pos] == '\\' && pos + 1 < part.size()) {
          fname.push_back(part[pos + 1]);
          pos += 2;
        } else if (part[pos] == '`') {
          closed = true;
          ++pos;
          break;
        } else {
          fname.push_back(part[pos++]);
        }
      }
      if (!closed || fname.empty()) {
        return false;
      }
    } else {
      const unsigned char first = static_cast<unsigned char>(part.front());
      if (std::isalpha(first) == 0 && first != '_') {
        return false;
      }
      while (pos < part.size() &&
             (std::isalnum(static_cast<unsigned char>(part[pos])) != 0 ||
              part[pos] == '_')) {
        ++pos;
      }
      fname = string(part.substr(0, pos));
    }
    if (pos >= part.size() ||
        std::isspace(static_cast<unsigned char>(part[pos])) == 0) {
      // Unnamed field such as `INT64`, `DECIMAL(5, 1)`, or `ARRAY<INT64>`.
      return false;
    }
    const SV rest = TrimAsciiWs(part.substr(pos));
    if (rest.empty() || rest.front() == '<' || rest.front() == '(') {
      return false;
    }
    // Reject unnamed types followed by type modifiers (e.g. `INT64 NOT NULL`,
    // `STRING COLLATE 'und:ci'`, `BYTES FORMAT HEX`).
    size_t rpos = 0;
    while (rpos < rest.size() &&
           (std::isalnum(static_cast<unsigned char>(rest[rpos])) != 0 ||
            rest[rpos] == '_')) {
      ++rpos;
    }
    const string first_rest_kw = Lower(rest.substr(0, rpos));
    if (part.front() != '`' &&
        std::ranges::find(kTypeTrailingKw, first_rest_kw) !=
            kTypeTrailingKw.end()) {
      return false;
    }
    local.push_back(Lower(fname));
  }
  fields->insert(fields->end(), std::make_move_iterator(local.begin()),
                 std::make_move_iterator(local.end()));
  return true;
}

bool TryCollectDeclaredStructFields(SV sql_type, std::vector<string>* fields) {
  const string lower = Lower(TrimAsciiWs(sql_type));
  if (!lower.starts_with("struct")) {
    return false;
  }
  if (auto parsed = Column::OfRuntimeSqlTypeName(sql_type);
      parsed.has_value() && parsed->Type() == ValueType::kStruct &&
      parsed->HasNestedType()) {
    const auto& cols = parsed->NestedColumns();
    if (cols.empty()) {
      return false;
    }
    std::vector<string> local;
    local.reserve(cols.size());
    for (const Column& c : cols) {
      if (c.Name().name.empty()) {
        return false;
      }
      local.push_back(Lower(c.Name().name));
    }
    fields->insert(fields->end(), std::make_move_iterator(local.begin()),
                   std::make_move_iterator(local.end()));
    return true;
  }
  return ParseDeclaredStructFieldNamesFallback(sql_type, fields);
}

bool TryCollectStructConstructorFields(const Expression& elem,
                                       std::vector<string>* fields) {
  if (!elem) {
    return false;
  }
  if (elem->Type() == TypeTag::kConstantValue) {
    return TryCollectValueStructFields(elem->AsConstantValue().GetValue(),
                                       fields);
  }
  if (elem->Type() == TypeTag::kCastExp) {
    return TryCollectDeclaredStructFields(
        elem->AsCastExpression().TargetTypeName(), fields);
  }
  if (elem->Type() != TypeTag::kFunctionCallExp) {
    return false;
  }
  const auto& fn = elem->AsFunctionCallExpression();
  const auto& args = fn.Args();
  if (fn.FuncName() != "__struct_json__" || args.size() < 3 ||
      (args.size() % 3) != 0) {
    return false;
  }
  std::vector<string> local;
  local.reserve(args.size() / 3);
  for (size_t i = 0; i < args.size(); i += 3) {
    const Expression& name_arg = args[i];
    const Expression& flag_arg = args[i + 2];
    if (!name_arg || name_arg->Type() != TypeTag::kConstantValue || !flag_arg ||
        flag_arg->Type() != TypeTag::kConstantValue ||
        flag_arg->AsConstantValue().GetValue().type != ValueType::kInt64) {
      return false;
    }
    const Value& nv = name_arg->AsConstantValue().GetValue();
    if (nv.type != ValueType::kVarChar || nv.value.varchar_value.empty()) {
      return false;
    }
    local.push_back(Lower(nv.value.varchar_value));
  }
  fields->insert(fields->end(), std::make_move_iterator(local.begin()),
                 std::make_move_iterator(local.end()));
  return true;
}

void CollectUnnestColumns(
    const SelectSource& src, StarExpandMode mode,
    const std::vector<std::pair<string, Schema>>& preceding_schemas,
    FromInputColumns* out) {
  enum class UnnestElemKind : uint8_t { kUnknown, kScalar, kStruct };
  UnnestElemKind kind = UnnestElemKind::kUnknown;
  std::vector<string> struct_fields;

  const Expression& ue = src.unnest;
  if (ue) {
    if (ue->Type() == TypeTag::kColumnValue) {
      const ColumnName& col = ue->AsColumnValue().GetColumnName();
      const string col_low = Lower(col.name);
      const string qual_low = Lower(col.schema);
      const Column* matched = nullptr;
      size_t match_count = 0;
      for (const auto& [src_qual, sc] : preceding_schemas) {
        if (!qual_low.empty() && src_qual != qual_low) {
          continue;
        }
        for (size_t i = 0; i < sc.ColumnCount(); ++i) {
          if (Lower(sc.GetColumn(i).Name().name) == col_low) {
            matched = &sc.GetColumn(i);
            ++match_count;
          }
        }
      }
      if (match_count == 1 && matched != nullptr &&
          matched->Type() == ValueType::kArray && matched->HasNestedType() &&
          matched->NestedColumns().size() == 1) {
        const Column& elem = matched->NestedColumns()[0];
        if (elem.Type() == ValueType::kStruct) {
          if (elem.HasNestedType() && !elem.NestedColumns().empty()) {
            std::vector<string> local;
            local.reserve(elem.NestedColumns().size());
            bool all_named = true;
            for (const Column& f : elem.NestedColumns()) {
              if (f.Name().name.empty()) {
                all_named = false;
                break;
              }
              local.push_back(Lower(f.Name().name));
            }
            if (all_named) {
              struct_fields.insert(struct_fields.end(),
                                   std::make_move_iterator(local.begin()),
                                   std::make_move_iterator(local.end()));
              kind = UnnestElemKind::kStruct;
            }
          }
        } else if (elem.Type() != ValueType::kNull &&
                   elem.Type() != ValueType::kArray) {
          kind = UnnestElemKind::kScalar;
        }
      }
    } else if (ue->Type() == TypeTag::kConstantValue) {
      const Value& v = ue->AsConstantValue().GetValue();
      if (v.type == ValueType::kArray) {
        const string et = Lower(v.ArrayElementSqlType());
        std::vector<string> elem_fields;
        bool saw_struct = false;
        bool has_any_struct = false;
        bool has_braced_str = false;
        bool all_struct_or_null = true;
        for (const Value& elem : v.ArrayElements()) {
          if (elem.IsNull()) {
            continue;
          }
          if (elem.type == ValueType::kStruct) {
            has_any_struct = true;
            if (TryCollectValueStructFields(elem, &elem_fields)) {
              saw_struct = true;
            } else {
              all_struct_or_null = false;
            }
          } else {
            all_struct_or_null = false;
            if (elem.type == ValueType::kVarChar &&
                IsBracedObjectText(elem.value.varchar_value)) {
              has_braced_str = true;
            }
          }
        }
        if (et.find("struct") != string::npos) {
          const bool parsed = TryCollectDeclaredStructFields(
              v.ArrayElementSqlType(), &struct_fields);
          if (saw_struct && all_struct_or_null) {
            struct_fields.insert(struct_fields.end(),
                                 std::make_move_iterator(elem_fields.begin()),
                                 std::make_move_iterator(elem_fields.end()));
          }
          if (parsed || (saw_struct && all_struct_or_null)) {
            kind = UnnestElemKind::kStruct;
          }
        } else if (saw_struct && all_struct_or_null) {
          struct_fields = std::move(elem_fields);
          kind = UnnestElemKind::kStruct;
        } else if (!has_any_struct && !has_braced_str) {
          if (et.empty() || IsKnownScalarSqlTypeName(et)) {
            kind = UnnestElemKind::kScalar;
          }
        }
      }
    } else if (ue->Type() == TypeTag::kArrayExp) {
      const auto& arr = ue->AsArrayExpression();
      const string et = Lower(arr.ElementSqlType());
      if (et.find("struct") != string::npos) {
        const bool parsed = TryCollectDeclaredStructFields(arr.ElementSqlType(),
                                                           &struct_fields);
        if (parsed) {
          kind = UnnestElemKind::kStruct;
        } else {
          bool saw_struct = false;
          bool all_struct_or_null = true;
          for (const Expression& elem : arr.Elements()) {
            if (elem && elem->Type() == TypeTag::kConstantValue &&
                elem->AsConstantValue().GetValue().IsNull()) {
              continue;
            }
            if (!TryCollectStructConstructorFields(elem, &struct_fields)) {
              all_struct_or_null = false;
              break;
            }
            saw_struct = true;
          }
          if (all_struct_or_null && saw_struct) {
            kind = UnnestElemKind::kStruct;
          }
        }
      } else if (!et.empty()) {
        const bool elems_provably_scalar =
            std::ranges::all_of(arr.Elements(), [](const Expression& elem) {
              if (elem && elem->Type() == TypeTag::kConstantValue &&
                  elem->AsConstantValue().GetValue().IsNull()) {
                return true;
              }
              return IsProvablyNonStructScalarExpr(elem);
            });
        if ((IsKnownScalarSqlTypeName(et) ||
             IsStrictNonStructScalarCastType(et)) &&
            elems_provably_scalar) {
          kind = UnnestElemKind::kScalar;
        }
      } else if (arr.Elements().empty()) {
        kind = UnnestElemKind::kScalar;
      } else {
        bool saw_scalar = false;
        bool all_scalar_or_null = true;
        bool saw_struct = false;
        bool all_struct_or_null = true;
        for (const Expression& elem : arr.Elements()) {
          if (elem && elem->Type() == TypeTag::kConstantValue &&
              elem->AsConstantValue().GetValue().IsNull()) {
            continue;
          }
          if (IsProvablyNonStructScalarExpr(elem)) {
            saw_scalar = true;
            all_struct_or_null = false;
          } else if (TryCollectStructConstructorFields(elem, &struct_fields)) {
            saw_struct = true;
            all_scalar_or_null = false;
          } else {
            all_scalar_or_null = false;
            all_struct_or_null = false;
          }
        }
        if (all_struct_or_null && saw_struct) {
          kind = UnnestElemKind::kStruct;
        } else if (all_scalar_or_null && (saw_scalar || !saw_struct)) {
          kind = UnnestElemKind::kScalar;
        }
      }
    } else if (ue->Type() == TypeTag::kCastExp) {
      const SV raw_target = ue->AsCastExpression().TargetTypeName();
      const string target = Lower(raw_target);
      if (target.starts_with("array<") && target.ends_with(">")) {
        const SV raw_inner = raw_target.substr(6, raw_target.size() - 7);
        const string inner = Lower(raw_inner);
        if (inner.find("struct") != string::npos) {
          if (TryCollectDeclaredStructFields(raw_inner, &struct_fields)) {
            kind = UnnestElemKind::kStruct;
          }
        } else if (IsKnownScalarSqlTypeName(inner)) {
          kind = UnnestElemKind::kScalar;
        }
      }
    } else if (ue->Type() == TypeTag::kFunctionCallExp) {
      const string fn = Lower(ue->AsFunctionCallExpression().FuncName());
      if (fn == "generate_array" || fn == "generate_date_array" ||
          fn == "generate_timestamp_array" || fn == "split" ||
          fn == "regexp_extract_all") {
        kind = UnnestElemKind::kScalar;
      }
    }
  }

  const string elem_alias = src.alias.empty() ? "unnest" : Lower(src.alias);
  const string off_alias = Lower(src.offset_alias);
  // UnnestStructElements (scan_filter.cpp) keeps the struct element alias
  // only when an explicit non-`unnest` alias is present; unnamed struct UNNEST
  // does not bind bare `unnest` in FROM scope.
  const bool has_struct_elem_alias =
      !src.alias.empty() && elem_alias != "unnest";
  switch (kind) {
    case UnnestElemKind::kStruct:
      // UnnestStarSchema erases the struct element's range-variable alias from
      // both `*` and `u.*`, emitting struct fields (+ offset_alias).
      if (mode == StarExpandMode::kFromScope && has_struct_elem_alias) {
        out->names.insert(elem_alias);
      }
      if (!off_alias.empty()) {
        out->names.insert(off_alias);
      }
      for (string& f : struct_fields) {
        out->names.insert(std::move(f));
      }
      return;
    case UnnestElemKind::kScalar:
      // UnnestStarSchema keeps `elem_alias` (+ `off_alias`) across FROM scope,
      // `*`, and `u.*`.
      out->names.insert(elem_alias);
      if (!off_alias.empty()) {
        out->names.insert(off_alias);
      }
      return;
    case UnnestElemKind::kUnknown:
      if (mode == StarExpandMode::kFromScope && has_struct_elem_alias) {
        out->names.insert(elem_alias);
      }
      if (mode == StarExpandMode::kFromScope) {
        for (string& f : struct_fields) {
          out->names.insert(std::move(f));
        }
      }
      if (!off_alias.empty()) {
        out->names.insert(off_alias);
      }
      out->complete = false;
      return;
  }
}

FromInputColumns CollectFromInputColumnsImpl(  // NOLINT(misc-no-recursion)
    const SelectStatement& stmt, const LatticeTypeEnv* env,
    const LocalCteOverlay* overlay, size_t env_limit, int depth,
    std::unordered_set<const SelectStatement*>* active, StarExpandMode mode,
    std::optional<SV> target_qual_lower);

FromInputColumns CollectSelectOutputColumnNames(  // NOLINT(misc-no-recursion)
    const SelectStatement& stmt, const LatticeTypeEnv* env,
    const LocalCteOverlay* overlay, size_t env_limit, int depth,
    std::unordered_set<const SelectStatement*>* active) {
  FromInputColumns out;
  if (depth > 16 || !active->insert(&stmt).second) {
    out.complete = false;
    return out;
  }
  struct ActiveGuard {
    std::unordered_set<const SelectStatement*>* set;
    const SelectStatement* key;
    ~ActiveGuard() { set->erase(key); }
  } guard{active, &stmt};

  const SetOperationTree* st = stmt.GetSetOperationTree().get();
  const auto match_changes_names = [](const SetOperationMatch& m) {
    return m.by_name || m.corresponding || !m.columns.empty();
  };
  if (stmt.UnionByName() ||
      std::ranges::any_of(stmt.Matches(), match_changes_names) ||
      (st != nullptr &&
       std::ranges::any_of(st->matches, match_changes_names))) {
    out.complete = false;
    return out;
  }
  if (st != nullptr && st->grouped && st->first != nullptr) {
    LocalCteOverlay stmt_overlay;
    const LocalCteOverlay* child_overlay = overlay;
    if (!stmt.WithQueries().empty() &&
        !IsOwnerOnVisibleStack(stmt, env, env_limit)) {
      stmt_overlay.owner = &stmt;
      stmt_overlay.ordered_names = OrderedWithNames(stmt);
      stmt_overlay.visible_prefix = stmt_overlay.ordered_names.size();
      stmt_overlay.parent = overlay;
      child_overlay = &stmt_overlay;
    }
    return CollectSelectOutputColumnNames(*st->first, env, child_overlay,
                                          env_limit, depth + 1, active);
  }
  if (stmt.AsStruct()) {
    out.complete = false;
    return out;
  }
  for (const NamedExpression& item : stmt.SelectList()) {
    if (!item.expression) {
      out.complete = false;
      continue;
    }
    Expression expr = item.expression;
    if (expr->Type() == TypeTag::kFunctionCallExp) {
      const auto& fn = expr->AsFunctionCallExpression();
      if (fn.FuncName() == "__value_table_value") {
        // Standalone `SELECT t.*` is wrapped in `__value_table_value(t.*)` by
        // VisitQueryBody so value-table queries can be distinguished at bind
        // time; unwrap star arguments (matching UnwrapValueTableStar in
        // sql_engine.cpp) and fail closed on non-star value-table projections.
        if (fn.Args().size() == 1 && fn.Args()[0] &&
            fn.Args()[0]->Type() == TypeTag::kColumnValue &&
            fn.Args()[0]->AsColumnValue().GetColumnName().name == "*") {
          expr = fn.Args()[0];
        } else {
          out.complete = false;
          continue;
        }
      } else if (fn.FuncName() == "__proto_new") {
        out.complete = false;
        continue;
      }
    }
    if (expr->Type() == TypeTag::kColumnValue &&
        expr->AsColumnValue().GetColumnName().name == "*") {
      const string& schema = expr->AsColumnValue().GetColumnName().schema;
      std::optional<string> qual_lower;
      if (!schema.empty()) {
        qual_lower = Lower(schema);
      }
      const StarExpandMode star_mode = qual_lower.has_value()
                                           ? StarExpandMode::kQualifiedStar
                                           : StarExpandMode::kUnqualifiedStar;
      FromInputColumns star = CollectFromInputColumnsImpl(
          stmt, env, overlay, env_limit, depth + 1, active, star_mode,
          qual_lower.has_value() ? std::optional<SV>(*qual_lower)
                                 : std::nullopt);
      if (item.star_modifiers != nullptr) {
        StrSet excepted_cols;
        for (const string& ex : item.star_modifiers->except_columns) {
          const size_t dot = ex.rfind('.');
          const SV ex_col =
              dot != string::npos ? SV(ex).substr(dot + 1) : SV(ex);
          const string ex_low = Lower(ex_col);
          if (dot != string::npos) {
            if (!qual_lower.has_value()) {
              // Qualified EXCEPT on an unqualified star may drop the only copy
              // of `ex_col` or leave another relation's copy; erase it from
              // guaranteed FROM names AND fail closed.
              star.names.erase(ex_low);
              excepted_cols.insert(ex_low);
              star.complete = false;
              continue;
            }
            if (Lower(SV(ex).substr(0, dot)) != *qual_lower) {
              star.complete = false;
              continue;
            }
          }
          star.names.erase(ex_low);
          excepted_cols.insert(ex_low);
        }
        if (!star.complete) {
          for (const StarReplaceItem& rep :
               item.star_modifiers->replace_items) {
            if (!rep.column.empty()) {
              const string rlow = Lower(rep.column);
              if (!excepted_cols.contains(rlow)) {
                star.names.insert(rlow);
              }
            }
          }
        }
      }
      out.names.insert(star.names.begin(), star.names.end());
      out.complete = out.complete && star.complete;
      continue;
    }
    if (item.star_modifiers != nullptr) {
      out.complete = false;
      continue;
    }
    if (const string out_name = ProjectionOutputName(item); !out_name.empty()) {
      out.names.insert(Lower(out_name));
    }
  }
  return out;
}

FromInputColumns CollectFromInputColumnsImpl(  // NOLINT(misc-no-recursion)
    const SelectStatement& stmt, const LatticeTypeEnv* env,
    const LocalCteOverlay* overlay, size_t env_limit, int depth,
    std::unordered_set<const SelectStatement*>* active, StarExpandMode mode,
    std::optional<SV> target_qual_lower) {
  FromInputColumns out;
  if (depth > 16) {
    out.complete = false;
    return out;
  }
  LocalCteOverlay local_overlay;
  const LocalCteOverlay* cur_overlay = overlay;
  if (!stmt.WithQueries().empty() &&
      !IsOwnerOnVisibleStack(stmt, env, env_limit)) {
    local_overlay.owner = &stmt;
    local_overlay.ordered_names = OrderedWithNames(stmt);
    local_overlay.visible_prefix = local_overlay.ordered_names.size();
    local_overlay.parent = overlay;
    cur_overlay = &local_overlay;
  }
  struct ResolvedCte {
    const SelectStatement* body{nullptr};
    string depth_col;
    bool from_overlay{false};
    LocalCteOverlay next_overlay{};
    size_t next_env_limit{0};
  };
  auto lookup_cte = [&](const string& tlow) -> std::optional<ResolvedCte> {
    for (const LocalCteOverlay* ov = cur_overlay; ov != nullptr;
         ov = ov->parent) {
      if (ov->owner == nullptr) {
        continue;
      }
      for (size_t pos = ov->visible_prefix; pos-- > 0;) {
        const string& wn = ov->ordered_names[pos];
        if (Lower(wn) != tlow) {
          continue;
        }
        const auto it = ov->owner->WithQueries().find(wn);
        if (it == ov->owner->WithQueries().end()) {
          continue;
        }
        const bool is_rec = ov->owner->IsRecursiveWith(wn);
        string dcol;
        if (const auto* spec = ov->owner->RecursiveDepthOf(wn)) {
          dcol = spec->column;
        }
        return ResolvedCte{
            .body = it->second.get(),
            .depth_col = std::move(dcol),
            .from_overlay = true,
            .next_overlay = LocalCteOverlay{
                .owner = ov->owner,
                .ordered_names = ov->ordered_names,
                .visible_prefix = is_rec ? pos + 1 : pos,
                .parent = ov->parent,
            },
            .next_env_limit = env_limit,
        };
      }
    }
    if (env != nullptr && env->visible_ctes != nullptr) {
      for (size_t idx = env_limit; idx-- > 0;) {
        const VisibleCteEntry& ent = (*env->visible_ctes)[idx];
        if (ent.name_lower != tlow) {
          continue;
        }
        return ResolvedCte{
            .body = ent.body,
            .depth_col = ent.depth_col,
            .from_overlay = false,
            .next_overlay = {},
            .next_env_limit = ent.visible_limit,
        };
      }
    }
    return std::nullopt;
  };
  auto add_schema = [&](const Schema& sc) {
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      const string& nm = sc.GetColumn(i).Name().name;
      if (!nm.empty()) {
        out.names.insert(Lower(nm));
      }
    }
  };
  std::vector<std::pair<string, Schema>> preceding_schemas;
  bool matched_qual = false;
  const auto visit_sources =
      [&](auto&& self, const std::vector<SelectSource>& srcs) -> void {
    for (const SelectSource& src : srcs) {
      if (!src.nested_sources.empty()) {
        self(self, src.nested_sources);
        continue;
      }
      string eff_qual;
      if (!src.alias.empty()) {
        eff_qual = Lower(src.alias);
      } else if (!src.table.empty()) {
        eff_qual = Lower(src.table);
      } else if (src.vector_search.has_value() &&
                 !src.vector_search->table.empty()) {
        eff_qual = Lower(src.vector_search->table);
      } else if (src.unnest != nullptr) {
        eff_qual = "unnest";
      }
      if (!eff_qual.empty() && mode == StarExpandMode::kFromScope) {
        out.source_quals.insert(eff_qual);
      }
      const bool qual_matches =
          !target_qual_lower.has_value() || eff_qual == *target_qual_lower;
      if (target_qual_lower.has_value() && qual_matches) {
        matched_qual = true;
      }
      if (qual_matches && src.sample.has_value() && src.sample->with_weight) {
        if (!src.sample->weight_alias.empty()) {
          out.names.insert(Lower(src.sample->weight_alias));
        } else {
          out.complete = false;
        }
      }
      if (src.unnest != nullptr) {
        if (qual_matches) {
          CollectUnnestColumns(src, mode, preceding_schemas, &out);
        }
        continue;
      }
      if (src.query != nullptr) {
        if (qual_matches) {
          FromInputColumns sub = CollectSelectOutputColumnNames(
              *src.query, env, cur_overlay, env_limit, depth + 1, active);
          out.names.insert(sub.names.begin(), sub.names.end());
          out.complete = out.complete && sub.complete;
        }
        continue;
      }
      if (src.vector_search.has_value()) {
        if (env != nullptr && env->ctx != nullptr) {
          if (auto tbl = env->ctx->GetTable(src.vector_search->table);
              tbl.HasValue() && tbl.Value() != nullptr) {
            preceding_schemas.emplace_back(eff_qual, tbl.Value()->GetSchema());
            if (qual_matches) {
              add_schema(tbl.Value()->GetSchema());
            }
          }
        }
        if (qual_matches) {
          out.complete = false;
        }
        continue;
      }
      if (src.table.empty()) {
        if (qual_matches) {
          out.complete = false;
        }
        continue;
      }
      const string tlow = Lower(src.table);
      if (const auto cte = lookup_cte(tlow); cte.has_value()) {
        if (qual_matches) {
          if (cte->body == nullptr) {
            out.complete = false;
            continue;
          }
          const LocalCteOverlay* next_ov =
              cte->from_overlay ? &cte->next_overlay : nullptr;
          FromInputColumns sub = CollectSelectOutputColumnNames(
              *cte->body, env, next_ov, cte->next_env_limit, depth + 1, active);
          out.names.insert(sub.names.begin(), sub.names.end());
          out.complete = out.complete && sub.complete;
          if (!cte->depth_col.empty()) {
            out.names.insert(Lower(cte->depth_col));
          }
        }
        continue;
      }
      if (env != nullptr && env->visible_ctes == nullptr &&
          env->shadowed_ctes != nullptr && env->shadowed_ctes->contains(tlow)) {
        if (qual_matches) {
          out.complete = false;
        }
        continue;
      }
      bool resolved = false;
      if (env != nullptr && env->inherited_ctes != nullptr) {
        if (const auto it = env->inherited_ctes->find(src.table);
            it != env->inherited_ctes->end() && it->second != nullptr) {
          preceding_schemas.emplace_back(eff_qual, it->second->GetSchema());
          if (qual_matches) {
            add_schema(it->second->GetSchema());
          }
          resolved = true;
        } else {
          for (const auto& [k, p] : *env->inherited_ctes) {
            if (p != nullptr && Lower(k) == tlow) {
              preceding_schemas.emplace_back(eff_qual, p->GetSchema());
              if (qual_matches) {
                add_schema(p->GetSchema());
              }
              resolved = true;
              break;
            }
          }
        }
      }
      if (!resolved && env != nullptr && env->ctx != nullptr) {
        if (auto tbl = env->ctx->GetTable(src.table);
            tbl.HasValue() && tbl.Value() != nullptr) {
          preceding_schemas.emplace_back(eff_qual, tbl.Value()->GetSchema());
          if (qual_matches) {
            add_schema(tbl.Value()->GetSchema());
          }
          resolved = true;
        }
      }
      if (!resolved && qual_matches) {
        out.complete = false;
      }
    }
  };
  visit_sources(visit_sources, stmt.Sources());
  if (target_qual_lower.has_value() && !matched_qual) {
    out.complete = false;
  }
  return out;
}

FromInputColumns CollectFromInputColumns(const SelectStatement& stmt,
                                         const LatticeTypeEnv* env) {
  std::unordered_set<const SelectStatement*> active;
  const size_t env_limit = (env != nullptr && env->visible_ctes != nullptr)
                               ? env->visible_ctes->size()
                               : 0;
  return CollectFromInputColumnsImpl(stmt, env, /*overlay=*/nullptr, env_limit,
                                     /*depth=*/0, &active,
                                     StarExpandMode::kFromScope, std::nullopt);
}

struct ResolvedLatticeSource {
  string eff_lower;
  std::optional<Schema> schema;
};

std::vector<ResolvedLatticeSource> BuildResolvedLatticeSources(
    const SelectStatement& stmt, const LatticeTypeEnv& env) {
  std::vector<ResolvedLatticeSource> out;
  out.reserve(stmt.Sources().size());
  for (const SelectSource& src : stmt.Sources()) {
    ResolvedLatticeSource rs;
    rs.eff_lower = Lower(src.alias.empty() ? src.table : src.alias);
    if (src.query != nullptr || src.table.empty()) {
      out.push_back(std::move(rs));
      continue;
    }
    const string tlow = Lower(src.table);
    if (env.shadowed_ctes != nullptr && env.shadowed_ctes->contains(tlow)) {
      out.push_back(std::move(rs));
      continue;
    }
    if (env.inherited_ctes != nullptr) {
      if (const auto it = env.inherited_ctes->find(src.table);
          it != env.inherited_ctes->end() && it->second != nullptr) {
        rs.schema = it->second->GetSchema();
      } else {
        for (const auto& [k, p] : *env.inherited_ctes) {
          if (p != nullptr && Lower(k) == tlow) {
            rs.schema = p->GetSchema();
            break;
          }
        }
      }
    }
    if (!rs.schema.has_value() && env.ctx != nullptr) {
      if (auto tbl = env.ctx->GetTable(src.table);
          tbl.HasValue() && tbl.Value() != nullptr) {
        rs.schema = tbl.Value()->GetSchema();
      }
    }
    out.push_back(std::move(rs));
  }
  return out;
}

string MergeLatticeNumericType(SV lhs, SV rhs) {
  if (lhs.empty() || rhs.empty()) {
    return {};
  }
  if (lhs == rhs) {
    return string(lhs);
  }
  if (lhs == "FLOAT64" || rhs == "FLOAT64") {
    return "FLOAT64";
  }
  if (lhs == "NUMERIC" || rhs == "NUMERIC") {
    return (lhs == "UINT64" || rhs == "UINT64") ? string{} : "NUMERIC";
  }
  return {};
}

struct ResolvedLatticeElem {
  string type;
  Expression expr;
};

ResolvedLatticeElem ResolveLatticeSumAvgElem(  // NOLINT(misc-no-recursion)
    const Expression& e, const std::vector<ResolvedLatticeSource>& sources,
    int depth = 0) {
  if (!e || depth > 32) {
    return {};
  }
  auto same = [&](string t) -> ResolvedLatticeElem {
    return t.empty() ? ResolvedLatticeElem{}
                     : ResolvedLatticeElem{.type = std::move(t), .expr = e};
  };
  switch (e->Type()) {
    case TypeTag::kColumnValue: {
      const ColumnName& cn = e->AsColumnValue().GetColumnName();
      if (cn.name.empty() || cn.name == "*") {
        return {};
      }
      const string qlow = Lower(cn.schema);
      const string nlow = Lower(cn.name);
      const Column* match = nullptr;
      for (const ResolvedLatticeSource& rs : sources) {
        if (!qlow.empty() && rs.eff_lower != qlow) {
          continue;
        }
        if (!rs.schema.has_value()) {
          // An unresolved derived/CTE source may define or shadow this column.
          return {};
        }
        for (size_t c = 0; c < rs.schema->ColumnCount(); ++c) {
          const Column& col = rs.schema->GetColumn(c);
          if (Lower(col.Name().name) != nlow) {
            continue;
          }
          if (match != nullptr) {
            return {};
          }
          match = &col;
        }
      }
      if (match == nullptr) {
        return {};
      }
      if (match->Type() == ValueType::kInt64) {
        if (match->IsBool()) {
          return {};
        }
        if (match->IsUnsigned()) {
          // Inherited CTEs projecting CAST(x AS UINT8/16/32) record
          // IsUnsigned() with IntegerBits() < 64 while emitting signed Values.
          return same(match->IntegerBits() == 64 ? "UINT64" : string{});
        }
        return same("INT64");
      }
      if (match->Type() == ValueType::kDouble) {
        return same("FLOAT64");
      }
      if (match->Type() == ValueType::kNumeric) {
        return same("NUMERIC");
      }
      return {};
    }
    case TypeTag::kCastExp: {
      string u = UpperCopy(e->AsCastExpression().TargetTypeName());
      if (const size_t lp = u.find('('); lp != string::npos) {
        u.resize(lp);
      }
      const size_t first = u.find_first_not_of(" \t\r\n");
      if (first == string::npos) {
        return {};
      }
      const size_t last = u.find_last_not_of(" \t\r\n");
      const SV base(u.data() + first, last - first + 1);
      if (In(base, {"INT64", "INT32", "INT16", "INT8", "INT", "INTEGER",
                    "BIGINT", "SMALLINT", "TINYINT"})) {
        return same("INT64");
      }
      // CAST(x AS UINT8/UINT16/UINT32) emits a signed Value at runtime
      // (cast_expression.cpp sets unsigned only for UINT64), so fail closed on
      // narrow unsigned casts to preserve signedness and underflow parity.
      if (base == "UINT64") {
        return same("UINT64");
      }
      if (In(base, {"FLOAT64", "DOUBLE", "FLOAT", "FLOAT32", "REAL"})) {
        return same("FLOAT64");
      }
      if (In(base, {"NUMERIC", "DECIMAL", "BIGNUMERIC", "BIGDECIMAL"})) {
        return same("NUMERIC");
      }
      return {};
    }
    case TypeTag::kConstantValue: {
      const Value& v = e->AsConstantValue().GetValue();
      if (v.IsNull()) {
        return {};
      }
      if (v.type == ValueType::kInt64) {
        return same(v.IsUnsigned() ? "UINT64" : "INT64");
      }
      if (v.type == ValueType::kDouble) {
        return same("FLOAT64");
      }
      if (v.type == ValueType::kNumeric) {
        return same("NUMERIC");
      }
      return {};
    }
    case TypeTag::kUnaryExp: {
      const auto& ue = e->AsUnaryExpression();
      if (ue.Op() != UnaryOperation::kMinus) {
        return {};
      }
      ResolvedLatticeElem child =
          ResolveLatticeSumAvgElem(ue.Child(), sources, depth + 1);
      if (child.type != "INT64" && child.type != "FLOAT64" &&
          child.type != "NUMERIC") {
        return {};
      }
      Expression out = child.expr.get() != ue.Child().get()
                           ? WithExpressionChildren(e, {std::move(child.expr)})
                           : e;
      return {.type = std::move(child.type), .expr = std::move(out)};
    }
    case TypeTag::kBinaryExp: {
      const auto& be = e->AsBinaryExpression();
      const BinaryOperation op = be.Op();
      if (op != BinaryOperation::kAdd && op != BinaryOperation::kSubtract &&
          op != BinaryOperation::kMultiply && op != BinaryOperation::kDivide) {
        return {};
      }
      ResolvedLatticeElem lhs =
          ResolveLatticeSumAvgElem(be.Left(), sources, depth + 1);
      ResolvedLatticeElem rhs =
          ResolveLatticeSumAvgElem(be.Right(), sources, depth + 1);
      string merged = MergeLatticeNumericType(lhs.type, rhs.type);
      if (merged.empty()) {
        return {};
      }
      Expression out = (lhs.expr.get() != be.Left().get() ||
                        rhs.expr.get() != be.Right().get())
                           ? WithExpressionChildren(
                                 e, {std::move(lhs.expr), std::move(rhs.expr)})
                           : e;
      if (op == BinaryOperation::kDivide &&
          (merged == "INT64" || merged == "UINT64")) {
        return {.type = "FLOAT64", .expr = std::move(out)};
      }
      return {.type = std::move(merged), .expr = std::move(out)};
    }
    case TypeTag::kFunctionCallExp: {
      const auto& fn = e->AsFunctionCallExpression();
      const string fname = UpperCopy(fn.FuncName());
      if ((fname != "COALESCE" && fname != "IFNULL") || fn.Args().empty() ||
          (fname == "IFNULL" && fn.Args().size() != 2)) {
        return {};
      }
      string common;
      std::vector<string> arg_types;
      ExprVec arg_exprs;
      arg_types.reserve(fn.Args().size());
      arg_exprs.reserve(fn.Args().size());
      bool child_changed = false;
      for (const Expression& arg : fn.Args()) {
        if (!arg) {
          return {};
        }
        if (arg->Type() == TypeTag::kConstantValue &&
            arg->AsConstantValue().GetValue().IsNull()) {
          arg_types.emplace_back();
          arg_exprs.push_back(arg);
          continue;
        }
        ResolvedLatticeElem resolved =
            ResolveLatticeSumAvgElem(arg, sources, depth + 1);
        if (resolved.type.empty()) {
          return {};
        }
        common = common.empty()
                     ? resolved.type
                     : MergeLatticeNumericType(common, resolved.type);
        if (common.empty()) {
          return {};
        }
        child_changed = child_changed || resolved.expr.get() != arg.get();
        arg_types.push_back(std::move(resolved.type));
        arg_exprs.push_back(std::move(resolved.expr));
      }
      if (common.empty()) {
        return {};
      }
      // Wrap narrowed non-NULL arms in CAST(... AS <common>) so a group whose
      // earlier arguments are all NULL still emits the widened runtime
      // ValueType on every evaluation path (while preserving short-circuiting).
      bool widened = false;
      for (size_t i = 0; i < arg_exprs.size(); ++i) {
        if (!arg_types[i].empty() && arg_types[i] != common) {
          arg_exprs[i] = CastExpressionExp(std::move(arg_exprs[i]), common);
          widened = true;
        }
      }
      Expression out = (child_changed || widened)
                           ? WithExpressionChildren(e, std::move(arg_exprs))
                           : e;
      return {.type = std::move(common), .expr = std::move(out)};
    }
    default:
      return {};
  }
}

bool IsLatticeDecomposableAgg(const AggregateExpression& agg,
                              bool* is_sum_avg) {
  *is_sum_avg = false;
  if (agg.Distinct() || !agg.InnerOrderBy().empty() ||
      !agg.InnerGroupBy().empty() || agg.NeedsGroupContext() ||
      agg.GetPartialMode() != PartialAggMode::kNone) {
    return false;
  }
  switch (agg.GetType()) {
    case AggregationType::kCount:
    case AggregationType::kCountIf:
    case AggregationType::kMin:
    case AggregationType::kMax:
    case AggregationType::kBitAnd:
    case AggregationType::kBitOr:
    case AggregationType::kBitXor:
    case AggregationType::kLogicalAnd:
    case AggregationType::kLogicalOr:
      return true;
    case AggregationType::kSum:
    case AggregationType::kAvg:
      if (agg.Child() == nullptr) {
        return false;
      }
      *is_sum_avg = true;
      return true;
    default:
      return false;
  }
}

Expression MakeLatticePartialExpr(const AggregateExpression& orig,
                                  const string& elem_type) {
  auto partial = std::make_shared<AggregateExpression>(
      orig.GetType(), orig.Child(), /*distinct=*/false);
  partial->SetNullHandling(orig.GetNullHandling());
  if (orig.HasWhereFilter()) {
    partial->SetWhereFilter(orig.WhereFilter());
  }
  partial->SetArrayElementSqlType(elem_type);
  partial->SetPartialMode(PartialAggMode::kPartial);
  return partial;
}

Expression MakeLatticeReaggExpr(const AggregateExpression& orig,
                                const string& col_name, bool empty_set,
                                const string& elem_type, bool for_final) {
  const Expression col = ColumnValueExp(ColumnName("", col_name));
  switch (orig.GetType()) {
    case AggregationType::kCount:
    case AggregationType::kCountIf: {
      Expression s = AggregateExpressionExp(AggregationType::kSum, col, false);
      if (empty_set) {
        return FunctionCallExp(
            "coalesce", {std::move(s), ConstantValueExp(Value(int64_t{0}))});
      }
      return s;
    }
    case AggregationType::kSum:
    case AggregationType::kAvg: {
      auto reagg = std::make_shared<AggregateExpression>(orig.GetType(), col,
                                                         /*distinct=*/false);
      reagg->SetArrayElementSqlType(elem_type);
      reagg->SetPartialMode(for_final ? PartialAggMode::kFinal
                                      : PartialAggMode::kCombine);
      return reagg;
    }
    case AggregationType::kMin:
    case AggregationType::kMax:
    case AggregationType::kBitAnd:
    case AggregationType::kBitOr:
    case AggregationType::kBitXor:
    case AggregationType::kLogicalAnd:
    case AggregationType::kLogicalOr:
      return AggregateExpressionExp(orig.GetType(), col, false);
    default:
      return col;
  }
}

bool TryBuildGroupingSetLattice(
    SelectStatement& stmt, const ExprVec& keys,
    const std::vector<std::vector<size_t>>& index_sets,
    const LatticeTypeEnv& type_env) {
  if (index_sets.size() < 2 || keys.empty() || keys.size() > 63 ||
      stmt.Distinct() || stmt.HasDistinctOn() || stmt.Qualify() ||
      relational_detail::HasWindowFunctions(stmt) || stmt.Sources().empty()) {
    return false;
  }
  const bool has_recursive_with = std::ranges::any_of(
      stmt.WithQueryOrder(),
      [&](const string& wn) { return stmt.IsRecursiveWith(wn); });
  const bool allow_filter_subquery =
      !type_env.in_correlated_scope && !has_recursive_with;
  auto has_bad_expr = [](auto&& self, const Expression& e,
                         bool allow_subquery) -> bool {
    if (!e) {
      return false;
    }
    if (e->Type() == TypeTag::kQueryExp) {
      if (!allow_subquery) {
        return true;
      }
      const auto& qe = e->AsQueryExpression();
      if (!qe.Query() ||
          relational_detail::StatementContainsVolatileFunction(*qe.Query())) {
        return true;
      }
      return self(self, qe.Test(), /*allow_subquery=*/true);
    }
    if (e->Type() == TypeTag::kFunctionCallExp) {
      if (!IsGroupingCall(e) &&
          GetFunctionVolatility(e->AsFunctionCallExpression().FuncName()) ==
              Volatility::kVolatile) {
        return true;
      }
    } else if (e->Type() == TypeTag::kLambdaExp) {
      return ContainsVolatileCall(e);
    }
    return std::ranges::any_of(ExpressionChildren(e), [&](const auto& c) {
      return self(self, c, allow_subquery);
    });
  };
  for (const auto& src : stmt.Sources()) {
    if (src.unnest || src.is_lateral || src.sample || src.vector_search ||
        src.from_nested_join || !src.using_columns.empty() ||
        has_bad_expr(has_bad_expr, src.join_condition, allow_filter_subquery)) {
      return false;
    }
  }
  if (has_bad_expr(has_bad_expr, stmt.WhereClause(), allow_filter_subquery) ||
      has_bad_expr(has_bad_expr, stmt.Having(), /*allow_subquery=*/false)) {
    return false;
  }

  std::unordered_map<string, size_t> key_to_idx;
  std::unordered_set<SV> all_key_texts;
  std::vector<string> key_texts(keys.size());
  for (size_t i = 0; i < keys.size(); ++i) {
    if (!keys[i] || has_bad_expr(has_bad_expr, keys[i],
                                 /*allow_subquery=*/false)) {
      return false;
    }
    key_texts[i] = keys[i]->ToString();
    if (!key_to_idx.emplace(key_texts[i], i).second) {
      return false;
    }
  }
  for (const string& kt : key_texts) {
    all_key_texts.insert(kt);
  }
  const FromInputColumns from_cols = CollectFromInputColumns(stmt, &type_env);
  if (HasAliasedGroupingKey(stmt.SelectList(), keys, from_cols)) {
    return false;
  }
  StrSet select_aliases;
  for (const auto& item : stmt.SelectList()) {
    if (!item.expression || item.star_modifiers != nullptr ||
        has_bad_expr(has_bad_expr, item.expression, /*allow_subquery=*/false)) {
      return false;
    }
    if (item.expression->Type() == TypeTag::kColumnValue &&
        item.expression->AsColumnValue().GetColumnName().name == "*") {
      return false;
    }
    if (!item.name.empty()) {
      select_aliases.insert(Lower(item.name));
    }
  }

  std::vector<uint64_t> branch_masks;
  branch_masks.reserve(index_sets.size());
  for (const auto& set : index_sets) {
    uint64_t mask = 0;
    for (size_t idx : set) {
      if (idx >= keys.size()) {
        return false;
      }
      mask |= uint64_t{1} << idx;
    }
    branch_masks.push_back(mask);
  }

  struct AggEntry {
    Expression expr;
    string col_name;
    string fin_col_name;
    string elem_type;
    bool is_partial{false};
  };
  std::vector<AggEntry> aggs;
  std::unordered_map<string, size_t> agg_to_idx;
  std::optional<std::vector<ResolvedLatticeSource>> resolved_sources;
  bool has_partial_agg = false;
  auto collect_ok = [&](auto&& self, const Expression& e,
                        bool in_having) -> bool {
    if (!e) {
      return true;
    }
    ExprVec gargs;
    bool is_id = false;
    if (IsGroupingCall(e, &gargs, &is_id)) {
      if (gargs.empty() || gargs.size() > 64) {
        return false;
      }
      for (const Expression& ga : gargs) {
        if (!ga || !all_key_texts.contains(ga->ToString())) {
          return false;
        }
      }
      return true;
    }
    if (e->Type() == TypeTag::kAggregateExp) {
      const auto& agg = e->AsAggregateExpression();
      bool is_sum_avg = false;
      if (!IsLatticeDecomposableAgg(agg, &is_sum_avg)) {
        return false;
      }
      for (const Expression& c : ExpressionChildren(e)) {
        if (ContainsAggregate(c) || ContainsGroupingCall(c)) {
          return false;
        }
      }
      string elem_type;
      Expression agg_expr = e;
      if (is_sum_avg) {
        if (!resolved_sources.has_value()) {
          resolved_sources = BuildResolvedLatticeSources(stmt, type_env);
        }
        ResolvedLatticeElem resolved =
            ResolveLatticeSumAvgElem(agg.Child(), *resolved_sources);
        if (resolved.type.empty()) {
          return false;
        }
        elem_type = std::move(resolved.type);
        if (resolved.expr.get() != agg.Child().get()) {
          auto norm_agg = std::make_shared<AggregateExpression>(
              agg.GetType(), std::move(resolved.expr), /*distinct=*/false);
          norm_agg->SetNullHandling(agg.GetNullHandling());
          if (agg.HasWhereFilter()) {
            norm_agg->SetWhereFilter(agg.WhereFilter());
          }
          agg_expr = std::move(norm_agg);
        }
      }
      const string txt = e->ToString();
      if (!agg_to_idx.contains(txt)) {
        const size_t id = aggs.size();
        agg_to_idx.emplace(txt, id);
        has_partial_agg = has_partial_agg || is_sum_avg;
        aggs.push_back(
            AggEntry{.expr = std::move(agg_expr),
                     .col_name = "__gagg_" + std::to_string(id),
                     .fin_col_name = "__gagg_fin_" + std::to_string(id),
                     .elem_type = std::move(elem_type),
                     .is_partial = is_sum_avg});
      }
      return true;
    }
    if (key_to_idx.contains(e->ToString())) {
      return true;
    }
    if (e->Type() == TypeTag::kColumnValue) {
      if (in_having && e->AsColumnValue().GetColumnName().schema.empty() &&
          select_aliases.contains(
              Lower(e->AsColumnValue().GetColumnName().name))) {
        return false;
      }
      return false;
    }
    return std::ranges::all_of(ExpressionChildren(e), [&](const auto& c) {
      return self(self, c, in_having);
    });
  };
  for (const auto& item : stmt.SelectList()) {
    if (!collect_ok(collect_ok, item.expression, false)) {
      return false;
    }
  }
  if (stmt.Having() && !collect_ok(collect_ok, stmt.Having(), true)) {
    return false;
  }
  const NamedVec& sel_list = stmt.SelectList();
  std::unordered_map<string, size_t> output_name_counts;
  std::unordered_map<string, size_t> output_idx_by_text;
  std::unordered_map<string, size_t> output_idx_by_lower_col;
  for (size_t i = 0; i < sel_list.size(); ++i) {
    const NamedExpression& item = sel_list[i];
    if (const string out_name = ProjectionOutputName(item); !out_name.empty()) {
      ++output_name_counts[Lower(out_name)];
    }
    if (item.expression) {
      const string txt = item.expression->ToString();
      if (item.expression->Type() == TypeTag::kColumnValue) {
        output_idx_by_lower_col.emplace(Lower(txt), i);
      }
      output_idx_by_text.emplace(txt, i);
    }
  }
  std::vector<SelectStatement::OrderByTerm> rewritten_order = stmt.OrderBy();
  bool order_rewritten = false;
  for (auto& term : rewritten_order) {
    if (!term.expression) {
      return false;
    }
    if (term.ordinal_resolved) {
      continue;
    }
    if (term.expression->Type() == TypeTag::kConstantValue &&
        term.expression->AsConstantValue().GetValue().type ==
            ValueType::kInt64) {
      continue;
    }
    if (term.expression->Type() == TypeTag::kColumnValue &&
        term.expression->AsColumnValue().GetColumnName().schema.empty() &&
        output_name_counts.contains(
            Lower(term.expression->AsColumnValue().GetColumnName().name))) {
      continue;
    }
    // Rewrite an uncollated table-qualified column (`p.col`) or exact projected
    // expression (`SUM(p.x)`, `GROUPING(a)`) to its unique unqualified output
    // name so the UNION ALL lattice needs no wrapper. Remaining expressions
    // (compound, unprojected, collated, or duplicate output names) return false
    // so ExpandStoredGroupingSetsOne wraps them via
    // ExpandGroupingSetsWithWindowsImpl.
    if (CollationOfExpression(term.expression) == Collation::kNone) {
      const string txt = term.expression->ToString();
      std::optional<size_t> match_idx;
      if (const auto it = output_idx_by_text.find(txt);
          it != output_idx_by_text.end()) {
        match_idx = it->second;
      } else if (term.expression->Type() == TypeTag::kColumnValue) {
        if (const auto cit = output_idx_by_lower_col.find(Lower(txt));
            cit != output_idx_by_lower_col.end()) {
          match_idx = cit->second;
        }
      }
      if (match_idx.has_value()) {
        const string out_name = ProjectionOutputName(sel_list[*match_idx]);
        if (!out_name.empty() && output_name_counts[Lower(out_name)] == 1) {
          term.expression = ColumnValueExp(ColumnName("", out_name));
          order_rewritten = true;
          continue;
        }
      }
    }
    return false;
  }

  // Distinct sets sorted by descending popcount so parents always precede
  // children (inclusion lattice).
  std::vector<uint64_t> distinct_masks;
  std::unordered_map<uint64_t, size_t> mask_to_distinct;
  for (uint64_t m : branch_masks) {
    if (mask_to_distinct.emplace(m, distinct_masks.size()).second) {
      distinct_masks.push_back(m);
    }
  }
  std::ranges::sort(distinct_masks, [](uint64_t a, uint64_t b) {
    const int pa = std::popcount(a);
    const int pb = std::popcount(b);
    return pa != pb ? pa > pb : a > b;
  });
  bool has_virtual_root = false;
  uint64_t union_mask = 0;
  for (uint64_t m : distinct_masks) {
    union_mask |= m;
  }
  const bool covered_by_top = std::ranges::all_of(
      distinct_masks, [&](uint64_t m) { return (distinct_masks[0] & m) == m; });
  if (!covered_by_top) {
    const int max_branch_pop = std::popcount(distinct_masks[0]);
    const int union_pop = std::popcount(union_mask);
    const int extra_keys = union_pop - max_branch_pop;
    const bool beneficial =
        union_pop <= 6 && ((extra_keys == 1 && distinct_masks.size() >= 2) ||
                           (extra_keys == 2 && distinct_masks.size() >= 3));
    if (!beneficial) {
      return false;
    }
    distinct_masks.insert(distinct_masks.begin(), union_mask);
    has_virtual_root = true;
  }
  mask_to_distinct.clear();
  for (size_t d = 0; d < distinct_masks.size(); ++d) {
    mask_to_distinct.emplace(distinct_masks[d], d);
  }
  std::vector<size_t> parent(distinct_masks.size(), 0);
  std::vector<bool> materialize(distinct_masks.size(), false);
  materialize[0] = true;
  for (size_t d = 1; d < distinct_masks.size(); ++d) {
    size_t best_p = 0;
    int best_pop = std::popcount(distinct_masks[0]);
    for (size_t p = 0; p < d; ++p) {
      if ((distinct_masks[p] & distinct_masks[d]) == distinct_masks[d]) {
        const int pp = std::popcount(distinct_masks[p]);
        if (pp < best_pop) {
          best_pop = pp;
          best_p = p;
        }
      }
    }
    parent[d] = best_p;
    materialize[best_p] = true;
  }

  auto make_cte_name = [&](size_t id) {
    string candidate = "__tinylamb_gset_lat_" + std::to_string(id);
    size_t bump = 1;
    while (stmt.WithQueries().contains(candidate) ||
           (type_env.shadowed_ctes != nullptr &&
            type_env.shadowed_ctes->contains(candidate)) ||
           (type_env.inherited_ctes != nullptr &&
            type_env.inherited_ctes->contains(candidate)) ||
           (type_env.ctx != nullptr &&
            type_env.ctx->GetTable(candidate).HasValue()) ||
           std::ranges::any_of(stmt.Sources(), [&](const auto& s) {
             return Lower(s.table) == candidate || Lower(s.alias) == candidate;
           })) {
      candidate = "__tinylamb_gset_lat_" + std::to_string(id) + "_" +
                  std::to_string(bump++);
    }
    return candidate;
  };

  std::vector<string> cte_names(distinct_masks.size());
  size_t next_cte_id = 0;
  for (size_t d = 0; d < distinct_masks.size(); ++d) {
    if (!materialize[d]) {
      continue;
    }
    cte_names[d] = make_cte_name(next_cte_id++);
  }

  auto key_col_name = [](size_t k) { return "__gkey_" + std::to_string(k); };
  const auto base_sources = stmt.Sources();
  const auto base_aliases = stmt.Aliases();
  const Expression base_where = stmt.WhereClause();
  const NamedVec orig_select = stmt.SelectList();
  const Expression orig_having = stmt.Having();

  // Materialize finalized SUM/AVG values alongside their partial-state blobs in
  // each materialized lattice CTE so branches reading their own materialized
  // level can scan directly without a redundant FINAL re-aggregation. Skip
  // eager finalization when HAVING could prune groups before finalization
  // (e.g. GROUPING(...) pruning a branch or a key/constant filter), so an
  // overflowing partial state on a pruned group never throws spuriously.
  auto having_uses_grouping_or_key = [&](auto&& self,
                                         const Expression& e) -> bool {
    if (!e) {
      return false;
    }
    if (IsGroupingCall(e)) {
      return true;
    }
    if (e->Type() == TypeTag::kAggregateExp) {
      return false;
    }
    if (key_to_idx.contains(e->ToString())) {
      return true;
    }
    return std::ranges::any_of(ExpressionChildren(e),
                               [&](const auto& c) { return self(self, c); });
  };
  auto every_and_conjunct_has_agg = [&](auto&& self,
                                        const Expression& e) -> bool {
    if (!e) {
      return true;
    }
    if (e->Type() == TypeTag::kBinaryExp &&
        e->AsBinaryExpression().Op() == BinaryOperation::kAnd) {
      const auto& bin = e->AsBinaryExpression();
      return self(self, bin.Left()) && self(self, bin.Right());
    }
    return ContainsAggregate(e);
  };
  const bool finalize_in_cte =
      has_partial_agg &&
      (!orig_having ||
       (!having_uses_grouping_or_key(having_uses_grouping_or_key,
                                     orig_having) &&
        every_and_conjunct_has_agg(every_and_conjunct_has_agg, orig_having)));

  // Materialize finest level first, then intermediate lattice levels.
  for (size_t d = 0; d < distinct_masks.size(); ++d) {
    if (!materialize[d]) {
      continue;
    }
    auto cte = std::make_shared<SelectStatement>();
    NamedVec cte_sel;
    ExprVec cte_gb;
    const uint64_t mask = distinct_masks[d];
    for (size_t k = 0; k < keys.size(); ++k) {
      if ((mask & (uint64_t{1} << k)) == 0) {
        continue;
      }
      const string kn = key_col_name(k);
      if (d == 0) {
        cte_sel.emplace_back(kn, keys[k]);
        cte_gb.push_back(keys[k]);
      } else {
        Expression kref = ColumnValueExp(ColumnName("", kn));
        cte_sel.emplace_back(kn, kref);
        cte_gb.push_back(std::move(kref));
      }
    }
    for (const AggEntry& ae : aggs) {
      const auto& orig = ae.expr->AsAggregateExpression();
      Expression cte_agg;
      if (d == 0) {
        cte_agg = ae.is_partial ? MakeLatticePartialExpr(orig, ae.elem_type)
                                : ae.expr;
      } else {
        cte_agg = MakeLatticeReaggExpr(orig, ae.col_name, /*empty_set=*/false,
                                       ae.elem_type, /*for_final=*/false);
      }
      cte_sel.emplace_back(ae.col_name, std::move(cte_agg));
      if (finalize_in_cte && ae.is_partial && !(d == 0 && has_virtual_root)) {
        Expression cte_fin =
            d == 0
                ? ae.expr
                : MakeLatticeReaggExpr(orig, ae.col_name, /*empty_set=*/false,
                                       ae.elem_type, /*for_final=*/true);
        cte_sel.emplace_back(ae.fin_col_name, std::move(cte_fin));
      }
    }
    if (d == 0) {
      cte->SetSources(base_sources);
      for (const auto& [al, tb] : base_aliases) {
        cte->AddAlias(al, tb);
      }
      cte->SetWhereClause(base_where);
    } else {
      SelectSource psrc;
      psrc.table = cte_names[parent[d]];
      psrc.alias = psrc.table;
      psrc.join_type = JoinType::kCross;
      cte->SetSources({std::move(psrc)});
    }
    cte->SetSelectList(std::move(cte_sel));
    cte->SetGroupBy(std::move(cte_gb));
    stmt.AddWithQuery(cte_names[d], std::move(cte));
  }

  auto rewrite_branch_expr = [&](auto&& self, const Expression& e,
                                 uint64_t mask,
                                 bool direct_scan) -> Expression {
    if (!e) {
      return e;
    }
    ExprVec gargs;
    bool is_id = false;
    if (IsGroupingCall(e, &gargs, &is_id)) {
      uint64_t bits = 0;
      for (size_t i = 0; i < gargs.size(); ++i) {
        const size_t k = key_to_idx.at(gargs[i]->ToString());
        if ((mask & (uint64_t{1} << k)) == 0) {
          bits |= uint64_t{1} << (gargs.size() - 1 - i);
        }
      }
      Value res(static_cast<int64_t>(bits));
      if (std::cmp_greater(bits, std::numeric_limits<int64_t>::max())) {
        res.SetUnsigned();
      }
      return ConstantValueExp(res);
    }
    const string txt = e->ToString();
    if (const auto ait = agg_to_idx.find(txt); ait != agg_to_idx.end()) {
      const AggEntry& ae = aggs[ait->second];
      return direct_scan
                 ? ColumnValueExp(ColumnName(
                       "", (ae.is_partial && finalize_in_cte) ? ae.fin_col_name
                                                              : ae.col_name))
                 : MakeLatticeReaggExpr(ae.expr->AsAggregateExpression(),
                                        ae.col_name, mask == 0, ae.elem_type,
                                        /*for_final=*/true);
    }
    if (const auto kit = key_to_idx.find(txt); kit != key_to_idx.end()) {
      if ((mask & (uint64_t{1} << kit->second)) != 0) {
        return ColumnValueExp(ColumnName("", key_col_name(kit->second)));
      }
      return ConstantValueExp(Value());
    }
    ExprVec children = ExpressionChildren(e);
    bool changed = false;
    for (Expression& c : children) {
      Expression nc = self(self, c, mask, direct_scan);
      if (nc.get() != c.get()) {
        c = std::move(nc);
        changed = true;
      }
    }
    return changed ? WithExpressionChildren(e, std::move(children)) : e;
  };

  auto populate_branch = [&](SelectStatement& br, uint64_t mask, size_t d_idx) {
    const bool from_self = materialize[d_idx];
    // When `finalize_in_cte` holds, every materialized lattice CTE emits both
    // the partial-state blob (`__gagg_<i>`) for coarser rollups and the
    // finalized value (`__gagg_fin_<i>`) for its own output branch, eliminating
    // redundant FINAL re-aggregation over the already-grouped CTE.
    const bool direct_scan =
        from_self && mask != 0 && (!has_partial_agg || finalize_in_cte);
    const string& src_name =
        from_self ? cte_names[d_idx] : cte_names[parent[d_idx]];
    SelectSource src;
    src.table = src_name;
    src.alias = src_name;
    src.join_type = JoinType::kCross;
    br.SetSources({std::move(src)});
    NamedVec br_sel;
    br_sel.reserve(orig_select.size());
    for (const NamedExpression& item : orig_select) {
      string out_name = item.name;
      if (out_name.empty() && item.expression &&
          item.expression->Type() == TypeTag::kColumnValue) {
        out_name = item.expression->AsColumnValue().GetColumnName().name;
      }
      br_sel.emplace_back(
          std::move(out_name),
          rewrite_branch_expr(rewrite_branch_expr, item.expression, mask,
                              direct_scan));
    }
    br.SetSelectList(std::move(br_sel));
    Expression rewritten_having =
        orig_having ? rewrite_branch_expr(rewrite_branch_expr, orig_having,
                                          mask, direct_scan)
                    : Expression{};
    if (direct_scan) {
      // A direct-scan branch has no GROUP BY; keep any rewritten HAVING in
      // WHERE so logical lowering does not treat it as an ungrouped aggregate.
      br.SetWhereClause(std::move(rewritten_having));
      br.SetHaving(nullptr);
      br.SetGroupBy({});
      br.SetGroupAll(false);
    } else {
      // GROUPING becomes constant per branch. A false prefix of HAVING
      // can reject a level before FINAL converts an overflowing partial SUM.
      // Never move a guard past a potentially raising expression. NULL
      // rejects the whole predicate, but a NULL prefix still needs its RHS.
      // Keep HAVING since a grand total emits a row even on empty input.
      Expression guard;
      if (has_partial_agg && ContainsGroupingCall(orig_having)) {
        const auto terms = SplitConjuncts(rewritten_having);
        ExprVec prefix;
        for (const auto& term : terms) {
          if (!SafeToReduceEvaluationCount(term) ||
              !term->TouchedColumns().empty()) {
            break;
          }
          prefix.push_back(term);
        }
        if (prefix.size() == terms.size()) {
          guard = rewritten_having;
        } else if (!prefix.empty()) {
          guard = UnaryExpressionExp(CombineConjuncts(prefix),
                                     UnaryOperation::kIsNotFalse);
        }
      }
      br.SetWhereClause(std::move(guard));
      br.SetHaving(std::move(rewritten_having));
      if (mask == 0) {
        br.SetGroupBy({ConstantValueExp(Value(int64_t{0}))});
        br.SetGroupAll(true);
      } else {
        ExprVec gb;
        for (size_t k = 0; k < keys.size(); ++k) {
          if ((mask & (uint64_t{1} << k)) != 0) {
            gb.push_back(ColumnValueExp(ColumnName("", key_col_name(k))));
          }
        }
        br.SetGroupBy(std::move(gb));
        br.SetGroupAll(false);
      }
    }
  };

  for (size_t i = 0; i < branch_masks.size(); ++i) {
    const uint64_t mask = branch_masks[i];
    const size_t d_idx = mask_to_distinct.at(mask);
    if (i == 0) {
      populate_branch(stmt, mask, d_idx);
    } else {
      auto br = std::make_shared<SelectStatement>();
      populate_branch(*br, mask, d_idx);
      stmt.AddSetOperation(SetOperationKind::kUnionAll, std::move(br));
    }
  }
  if (order_rewritten) {
    stmt.SetOrderBy(std::move(rewritten_order));
  }
  return true;
}

Status ExpandStoredGroupingSetsOne(  // NOLINT(misc-no-recursion)
    SelectStatement* stmt, const LatticeTypeEnv& type_env) {
  if (stmt == nullptr || stmt->GroupingSets().empty()) {
    return Status::kSuccess;
  }
  if (const auto& st = stmt->GetSetOperationTree();
      st != nullptr && st->grouped && st->first != nullptr) {
    // Grouped set-operations evaluate `st->first` (expanded separately); drop
    // the duplicated marker on the flat carrier without mutating `UnionAll()`.
    stmt->ClearGroupingSets();
    return Status::kSuccess;
  }
  if (!stmt->UnionAll().empty() || stmt->GetSetOperationTree() != nullptr) {
    // Keep enclosing set operations (INTERSECT/EXCEPT/UNION) outside the
    // expanded grouping-set UNION ALL instead of appending branches after them.
    auto head = std::make_shared<SelectStatement>(*stmt);
    head->ClearUnionAll();
    head->SetSetOperationTree(nullptr);
    head->ClearUnionDistinct();
    head->SetExplicitMatches(false);
    head->SetOrderBy({});
    head->SetLimit(std::nullopt);
    head->SetOffset(0);
    head->SetWithTies(false);
    RETURN_IF_FAIL(ExpandStoredGroupingSetsOne(head.get(), type_env));

    // Build a fresh wrapper so no stale head fields (qualify_, distinct_,
    // distinct_on_, group_by_ordinals_, from_clause_, aliases_, as_struct_)
    // leak onto the enclosing set-operation carrier.
    SelectStatement wrapper;
    wrapper.SetSelectList(
        {NamedExpression("*", ColumnValueExp(ColumnName("*")))});
    wrapper.SetSources({SelectSource("", "__tinylamb_gset_head", head)});
    for (const string& wn : stmt->WithQueryOrder()) {
      const auto it = stmt->WithQueries().find(wn);
      if (it == stmt->WithQueries().end() || !it->second) {
        continue;
      }
      if (stmt->IsRecursiveWith(wn)) {
        wrapper.AddRecursiveWithQuery(wn, it->second);
        if (const auto* spec = stmt->RecursiveDepthOf(wn)) {
          wrapper.SetRecursiveDepth(wn, *spec);
        }
      } else {
        wrapper.AddWithQuery(wn, it->second);
      }
    }
    wrapper.SetOrderBy(stmt->OrderBy());
    wrapper.SetLimit(stmt->HasLimit() ? std::optional<size_t>(stmt->Limit())
                                      : std::nullopt);
    wrapper.SetOffset(stmt->Offset());
    wrapper.SetWithTies(stmt->WithTies());
    if (stmt->UnionDistinct()) {
      wrapper.MarkUnionDistinct(stmt->UnionByName());
    }
    wrapper.SetExplicitMatches(stmt->HasExplicitMatches());
    const auto& orig_union = stmt->UnionAll();
    const auto& orig_kinds = stmt->SetOperationKinds();
    const auto& orig_matches = stmt->Matches();
    for (size_t i = 0; i < orig_union.size(); ++i) {
      wrapper.AddSetOperation(
          i < orig_kinds.size() ? orig_kinds[i] : SetOperationKind::kUnionAll,
          orig_union[i],
          i < orig_matches.size() ? orig_matches[i] : SetOperationMatch{});
    }
    if (const auto& orig_tree = stmt->GetSetOperationTree()) {
      auto new_tree = std::make_shared<SetOperationTree>(*orig_tree);
      new_tree->first = head;
      new_tree->grouped = true;
      wrapper.SetSetOperationTree(std::move(new_tree));
    }
    *stmt = std::move(wrapper);
    return Status::kSuccess;
  }
  const ExprVec keys = stmt->GroupingSetKeys();
  const auto index_sets = stmt->GroupingSets();
  stmt->ClearGroupingSets();
  const bool has_window = relational_detail::HasWindowFunctions(*stmt);
  const bool grouping_order = std::ranges::any_of(
      stmt->OrderBy(),
      [](const auto& t) { return ContainsGroupingCall(t.expression); });
  if (!has_window &&
      TryBuildGroupingSetLattice(*stmt, keys, index_sets, type_env)) {
    return Status::kSuccess;
  }
  std::vector<ExprVec> sets;
  sets.reserve(index_sets.size());
  for (const auto& idx_set : index_sets) {
    ExprVec s;
    s.reserve(idx_set.size());
    for (size_t idx : idx_set) {
      if (idx >= keys.size()) {
        return AstStatus("invalid grouping set key index");
      }
      s.push_back(keys[idx]);
    }
    sets.push_back(std::move(s));
  }
  const bool needs_wrapper = has_window || grouping_order;
  if (needs_wrapper || (!stmt->OrderBy().empty() && index_sets.size() >= 2)) {
    auto inner = std::make_shared<SelectStatement>(*stmt);
    ASSIGN_OR_RETURN(SelectPtr, wrapped,
                     ExpandGroupingSetsWithWindowsImpl(
                         inner, sets, &type_env, &keys, &index_sets,
                         /*require_lattice=*/!needs_wrapper));
    if (wrapped != nullptr) {
      *stmt = std::move(*wrapped);
      return Status::kSuccess;
    }
  }
  const FromInputColumns from_cols = CollectFromInputColumns(*stmt, &type_env);
  const GroupingSetKeyTexts key_texts(sets);
  auto self_ptr = std::make_shared<SelectStatement>(*stmt);
  if (auto input = GroupingJoinInput(*self_ptr, sets)) {
    self_ptr->SetSources({SelectSource("", "", std::move(input))});
    self_ptr->SetWhereClause(nullptr);
    stmt->SetSources(self_ptr->Sources());
    stmt->SetWhereClause(nullptr);
  }
  LiftGroupingInput(self_ptr, sets.size());
  *stmt = *self_ptr;
  const SelectStatement
      base =  // NOLINT(performance-unnecessary-copy-initialization)
      *stmt;
  return ExpandGroupingSetBranches(*stmt, base, sets, key_texts, nullptr,
                                   from_cols);
}

StatusOr<SelectPtr> ExpandGroupingSets(SelectPtr stmt,
                                       const std::vector<ExprVec>& sets) {
  if (stmt->Distinct() || stmt->HasDistinctOn()) {
    return AstStatus(
        "SELECT DISTINCT with GROUPING SETS / ROLLUP / CUBE is not supported");
  }
  if (stmt->Qualify()) {
    return AstStatus(
        "QUALIFY with GROUPING SETS / ROLLUP / CUBE is not supported");
  }
  const bool grouping_order = std::ranges::any_of(
      stmt->OrderBy(),
      [](const auto& t) { return ContainsGroupingCall(t.expression); });
  const bool needs_wrapper =
      relational_detail::HasWindowFunctions(*stmt) || grouping_order;
  const GroupingSetKeyTexts key_texts(sets);
  if (sets.size() == 1 && !needs_wrapper) {
    const FromInputColumns from_cols =
        CollectFromInputColumns(*stmt, /*env=*/nullptr);
    RETURN_IF_FAIL(RewriteGroupingSetBranchStmt(*stmt, stmt->SelectList(), sets,
                                                key_texts, sets.front(),
                                                nullptr, from_cols));
    return stmt;
  }
  // Defer all multi-set and windowed/ORDER-BY-GROUPING queries to
  // ExpandStoredGroupingSets so FROM-first precedence resolves with full
  // TransactionContext and WITH-CTE visibility. Deduplicate literal-bearing
  // keys by Expression pointer identity so distinct textual literals keep
  // distinct SqlTemplate::BindSelect slots while ROLLUP/CUBE shared pointers
  // still bind once.
  ExprVec keys;
  std::unordered_map<string, size_t> key_idx;
  std::unordered_map<const ExpressionBase*, size_t> const_key_idx;
  std::vector<std::vector<size_t>> index_sets;
  index_sets.reserve(sets.size());
  for (const auto& set : sets) {
    std::vector<size_t> iset;
    iset.reserve(set.size());
    for (const Expression& k : set) {
      if (ExprContainsLiteral(k)) {
        auto [it, ins] = const_key_idx.emplace(k.get(), keys.size());
        if (ins) {
          keys.push_back(k);
        }
        iset.push_back(it->second);
      } else {
        const string& txt = key_texts.TextOf(k);
        auto [it, ins] = key_idx.emplace(txt, keys.size());
        if (ins) {
          keys.push_back(k);
        }
        iset.push_back(it->second);
      }
    }
    index_sets.push_back(std::move(iset));
  }
  stmt->SetGroupingSets(std::move(keys), std::move(index_sets));
  return stmt;
}

StatusOr<SelectSource> ExpandPivotSource(SelectSource base, const Node& pivot) {
  if (!base.query ||
      std::ranges::any_of(base.query->SelectList(), [](const auto& item) {
        return item.name.empty() || item.name == "*";
      })) {
    return AstStatus("PIVOT requires a subquery with explicit named columns");
  }
  constexpr SV kBad = "malformed PivotClause";
  ASSIGN_OR_RETURN(const Node*, expr_list,
                   ReqChildAst(pivot, "PivotExpressionList", kBad));
  ASSIGN_OR_RETURN(const Node*, value_list,
                   ReqChildAst(pivot, "PivotValueList", kBad));
  ASSIGN_OR_RETURN(string, pivot_col, ReqPathAst(pivot, kBad));

  struct PivotAgg {
    string alias, func;
    const Node* arg{nullptr};
    bool distinct{false};
  };
  std::vector<PivotAgg> aggs;
  StrSet agg_cols;
  for (const Node* pe : expr_list->Children("PivotExpression")) {
    PivotAgg info;
    RETURN_IF_FAIL(SetFrom(Alias(*pe), &info.alias));
    const Node* fn = pe->Child("FunctionCall");
    if (fn == nullptr) {
      fn = FirstChildExcept(*pe, {"Alias", "Location"});
    }
    if (fn != nullptr) {
      info.distinct = HasDetail(*fn, "distinct=true");
      if (const Node* fp = fn->Child("PathExpression")) {
        RETURN_IF_FAIL(SetFrom(Path(*fp), &info.func));
      }
      info.arg = FirstChildExcept(*fn, {"PathExpression", "Alias", "Location"});
      if (info.arg == nullptr) {
        if (const auto paths = fn->Children("PathExpression");
            paths.size() >= 2) {
          info.arg = paths[1];
        }
      }
      if (info.arg != nullptr && info.arg->kind == "PathExpression") {
        ASSIGN_OR_RETURN(string, ap, Path(*info.arg));
        agg_cols.insert(Lower(ap));
      }
    }
    aggs.push_back(std::move(info));
  }

  NamedVec projections;
  ExprVec group_by;
  StrSet out_names;
  const string lower_pivot = Lower(pivot_col);
  for (const NamedExpression& named : base.query->SelectList()) {
    const string lower_name = Lower(named.name);
    if (lower_name != lower_pivot && !agg_cols.contains(lower_name)) {
      projections.emplace_back(named.name,
                               ColumnValueExp(ColumnName(named.name)));
      group_by.push_back(ColumnValueExp(ColumnName(named.name)));
      out_names.insert(lower_name);
    }
  }

  using AT = AggregationType;
  static constexpr std::array<std::pair<SV, AT>, 10> kPivotAggs = {{
      {"sum", AT::kSum},
      {"count", AT::kCount},
      {"avg", AT::kAvg},
      {"min", AT::kMin},
      {"max", AT::kMax},
      {"bit_and", AT::kBitAnd},
      {"bit_or", AT::kBitOr},
      {"bit_xor", AT::kBitXor},
      {"logical_and", AT::kLogicalAnd},
      {"logical_or", AT::kLogicalOr},
  }};
  for (const Node* pv : value_list->Children("PivotValue")) {
    const Node* val_node = FirstChildExcept(*pv, {"Alias", "Location"});
    if (val_node == nullptr) {
      continue;
    }
    ASSIGN_OR_RETURN(Expression, val_expr, VisitExpression(*val_node));
    ASSIGN_OR_RETURN(string, val_alias, Alias(*pv));
    if (val_alias.empty() && val_node->kind == "StringLiteral") {
      RETURN_IF_FAIL(SetFrom(DecodeString(*val_node), &val_alias));
    }
    if (val_alias.empty()) {
      val_alias = val_node->detail;
    }
    const bool is_null = val_expr &&
                         val_expr->Type() == TypeTag::kConstantValue &&
                         val_expr->AsConstantValue().GetValue().IsNull();
    for (const auto& agg : aggs) {
      string col_name = agg.alias.empty()   ? val_alias
                        : val_alias.empty() ? agg.alias
                                            : (agg.alias + "_" + val_alias);
      if (!out_names.insert(Lower(col_name)).second) {
        return AstErr("duplicate PIVOT output column name: " + col_name);
      }
      Expression cond =
          BinaryExpressionExp(ColumnValueExp(ColumnName(pivot_col)),
                              is_null ? BinaryOperation::kIsNotDistinctFrom
                                      : BinaryOperation::kEquals,
                              val_expr);
      Expression inner = ConstantValueExp(Value(1));
      if (agg.arg != nullptr && agg.arg->kind != "Star") {
        RETURN_IF_FAIL(VisitInto(*agg.arg, &inner));
      }
      const string lf = Lower(agg.func);
      const auto* const it = std::ranges::find_if(
          kPivotAggs, [&](const auto& e) { return e.first == lf; });
      if (it == kPivotAggs.end()) {
        return AstErr("unsupported aggregate in PIVOT: " + agg.func);
      }
      Expression case_expr = CaseExpressionExp(
          {{std::move(cond), std::move(inner)}}, ConstantValueExp(Value()));
      projections.emplace_back(
          std::move(col_name),
          AggregateExpressionExp(it->second, std::move(case_expr),
                                 agg.distinct));
    }
  }

  auto sub = std::make_shared<SelectStatement>();
  sub->SetSelectList(std::move(projections));
  const SelectSource saved = base;
  sub->SetSources({std::move(base)});
  if (group_by.empty()) {
    for (const NamedExpression& n : sub->SelectList()) {
      if (n.expression && !ContainsAggregate(n.expression)) {
        group_by.push_back(n.expression);
      }
    }
  }
  if (!group_by.empty()) {
    sub->SetGroupBy(std::move(group_by));
  }
  sub->MarkComplex();
  ASSIGN_OR_RETURN(string, pivot_alias, Alias(pivot));
  return MakePivotResult(
      saved, std::move(sub),
      !pivot_alias.empty()
          ? std::move(pivot_alias)
          : (saved.alias.empty() ? "pivot_table" : saved.alias));
}

StatusOr<SelectSource> ExpandUnpivotSource(const SelectSource& base,
                                           const Node& unpivot) {
  constexpr SV kBad = "malformed UnpivotClause";
  ASSIGN_OR_RETURN(const Node*, val_cols,
                   ReqChildAst(unpivot, "ExpressionList", kBad));
  ASSIGN_OR_RETURN(const Node*, in_items,
                   ReqChildAst(unpivot, "UnpivotInItemList", kBad));
  ASSIGN_OR_RETURN(const Node*, name_col_node,
                   ReqChildAst(unpivot, "PathExpression", kBad));
  if (val_cols->children.size() > 1) {
    return AstErr("multi-column UNPIVOT value list is not supported");
  }
  string val_col = "val";
  if (!val_cols->children.empty()) {
    RETURN_IF_FAIL(SetFrom(Path(*val_cols->children[0]), &val_col));
  }
  ASSIGN_OR_RETURN(string, name_col, Path(*name_col_node));
  const bool include_nulls = HasDetail(unpivot, "INCLUDE NULLS");
  const auto item_nodes = in_items->Children("UnpivotInItem");
  StrSet in_cols;
  StrVec except_cols;
  for (const Node* other : item_nodes) {
    if (const Node* list = other->Child("ExpressionList");
        list != nullptr && !list->children.empty()) {
      if (auto p = Path(*list->children[0]);
          p.HasValue() && in_cols.insert(Lower(p.Value())).second) {
        except_cols.push_back(p.Value());
      }
    }
  }
  auto make_star = [&]() {
    NamedExpression star("", ColumnValueExp(ColumnName("*")));
    if (!except_cols.empty()) {
      auto mods = std::make_shared<StarModifiers>();
      mods->except_columns = except_cols;
      star.star_modifiers = std::move(mods);
    }
    return star;
  };

  SelectPtr root_branch;
  for (const Node* item : item_nodes) {
    const Node* list = item->Child("ExpressionList");
    if (list == nullptr || list->children.empty()) {
      return AstErr("empty UNPIVOT IN item");
    }
    if (list->children.size() > 1) {
      return AstErr("multi-column UNPIVOT IN tuple is not supported");
    }
    ASSIGN_OR_RETURN(string, in_col, Path(*list->children[0]));
    string label = in_col;
    if (const Node* label_node = item->Child("UnpivotInItemLabel")) {
      if (const Node* sn = label_node->Child("StringLiteral")) {
        RETURN_IF_FAIL(SetFrom(DecodeString(*sn), &label));
      } else if (!label_node->children.empty()) {
        label = label_node->children[0]->detail;
      }
    }
    NamedVec sel;
    sel.reserve((base.query != nullptr ? base.query->SelectList().size() : 1) +
                2);
    if (base.query != nullptr) {
      for (const NamedExpression& n : base.query->SelectList()) {
        const bool is_col =
            n.expression && n.expression->Type() == TypeTag::kColumnValue &&
            n.expression->AsColumnValue().GetColumnName().name != "*";
        if (is_col || !n.name.empty()) {
          const string& raw =
              n.name.empty()
                  ? n.expression->AsColumnValue().GetColumnName().name
                  : n.name;
          if (!in_cols.contains(Lower(raw))) {
            sel.emplace_back(n.name, ColumnValueExp(ColumnName(raw)));
          }
        } else {
          sel.push_back(make_star());
        }
      }
    } else {
      sel.push_back(make_star());
    }
    sel.emplace_back(val_col, ColumnValueExp(ColumnName(in_col)));
    sel.emplace_back(name_col, ConstantValueExp(Value(std::move(label))));

    auto branch = std::make_shared<SelectStatement>();
    branch->SetSelectList(std::move(sel));
    branch->SetSources({base});
    if (!include_nulls) {
      branch->SetWhereClause(UnaryExpressionExp(
          ColumnValueExp(ColumnName(in_col)), UnaryOperation::kIsNotNull));
    }
    branch->MarkComplex();
    if (!root_branch) {
      root_branch = std::move(branch);
    } else {
      root_branch->AddUnionAll(std::move(branch));
    }
  }
  if (root_branch == nullptr) {
    return AstErr("empty UNPIVOT IN list");
  }
  return MakePivotResult(base, std::move(root_branch),
                         base.alias.empty() ? "unpivot_table" : base.alias);
}

StatusOr<StmtPtr> VisitCreate(const Node& root) {
  ASSIGN_OR_RETURN(const Node*, path,
                   ReqChildAst(root, "PathExpression", "bad CREATE"));
  const bool ine = HasDetail(root, "is_if_not_exists");
  const bool or_rep = HasDetail(root, "is_or_replace");
  const bool is_temp = HasDetail(root, "is_temp");
  if (ine && or_rep) {
    return AstStatus(
        "CREATE TABLE cannot combine IF NOT EXISTS with OR REPLACE");
  }
  ASSIGN_OR_RETURN(string, engine, ValidateCreateTableOptions(root));
  const Node* elems = root.Child("TableElementList");
  const Node* query = root.Child("Query");
  if (elems == nullptr) {
    if (query == nullptr) {
      return AstErr("bad CREATE");
    }
    ASSIGN_OR_RETURN(SelectPtr, sq, VisitQuery(*query));
    ASSIGN_OR_RETURN(string, tbl, Path(*path));
    auto create = std::make_unique<CreateTableStatement>(
        std::move(tbl), std::move(sq), ine, or_rep, is_temp);
    create->SetEngine(std::move(engine));
    return create;
  }

  for (const auto& el : elems->children) {
    if (!In(el->kind, {"ColumnDefinition", "PrimaryKey", "ForeignKey",
                       "CheckConstraint", "UniqueConstraint"})) {
      return AstErr("CREATE TABLE " + el->kind + " is not supported");
    }
  }
  std::vector<Column> cols;
  std::vector<ForeignKeyDef> fks;
  bool has_pk = false;
  for (const Node* def : elems->Children("ColumnDefinition")) {
    ASSIGN_OR_RETURN(const Node*, nn,
                     ReqChildAst(*def, "Identifier", "unnamed column"));
    const Node* cs = ColumnSchemaOf(*def);
    ASSIGN_OR_RETURN(ColumnTypeInfo, info, ColumnType(cs));
    ASSIGN_OR_RETURN(string, col_name, Identifier(*nn));
    std::optional<Value> def_val;
    std::optional<Collation> coll;
    bool saw_def = false;
    if (cs != nullptr) {
      for (const auto& c : cs->children) {
        const string& k = c->kind;
        if (In(k, {"PathExpression", "TypeParameterList", "ColumnAttributeList",
                   "StructColumnField"}) ||
            k.ends_with("ColumnSchema")) {
          continue;
        }
        if (k == "Collate") {
          ASSIGN_OR_RETURN(Collation, parsed, ParseColumnCollate(*c));
          coll = parsed;
          continue;
        }
        if (k == "OptionsList") {
          return AstErr("column OPTIONS are not supported");
        }
        if (saw_def) {
          return AstErr("column has more than one DEFAULT clause");
        }
        saw_def = true;
        ASSIGN_OR_RETURN(Expression, de, VisitExpression(*c));
        StatusOr<Value> ev = SafeToReduceEvaluationCount(de)
                                 ? de->TryEvaluate(Row(), Schema())
                                 : StatusOr<Value>(Status::kInvalidArgument);
        if (!ev.HasValue()) {
          return AstStatus("column DEFAULT must be a constant expression");
        }
        if (!ev.Value().IsNull()) {
          def_val = ev.MoveValue();
        }
      }
    }
    Column col = ColumnOfInfo(col_name, info);
    if (info.type == ValueType::kArray || info.type == ValueType::kStruct) {
      RETURN_IF_FAIL(AttachNestedColumns(*cs, &col, 0));
    }
    if (coll.has_value()) {
      if (col.Type() != ValueType::kVarChar) {
        return AstErr("COLLATE is only supported on STRING columns");
      }
      col.SetCollation(static_cast<uint8_t>(*coll));
    }
    if (def_val.has_value()) {
      if (def_val->type == ValueType::kVarChar) {
        const SV raw = def_val->value.varchar_value;
        if (col.Type() == ValueType::kTimestamp && !def_val->IsJson()) {
          auto parsed = ParseTimestampText(raw);
          if (!parsed) {
            return AstErr("invalid TIMESTAMP DEFAULT for column " + col_name);
          }
          *def_val = Value::Timestamp(*parsed);
        } else if (col.Type() == ValueType::kDatetime && !def_val->IsJson()) {
          auto parsed = ParseDatetimeText(raw);
          if (!parsed) {
            return AstErr("invalid DATETIME DEFAULT for column " + col_name);
          }
          *def_val = Value::Datetime(*parsed);
        } else if (col.Type() == ValueType::kTime && !def_val->IsJson()) {
          auto parsed = ParseTimeText(raw);
          if (!parsed) {
            return AstErr("invalid TIME DEFAULT for column " + col_name);
          }
          *def_val = Value::TimeFromNanos(*parsed);
        } else if (col.Type() == ValueType::kInterval && !def_val->IsJson()) {
          auto parsed = IntervalValue::TryParse(raw);
          if (!parsed) {
            return AstErr("invalid INTERVAL DEFAULT for column " + col_name +
                          ": " + parsed.GetStatus().GetMessage());
          }
          *def_val = Value::Interval(parsed.Value());
        }
      }
      RETURN_IF_FAIL(col.ValidateAndCoerceValue(&*def_val));
    }
    cols.push_back(std::move(col));
    if (const Node* attrs =
            cs != nullptr ? cs->Child("ColumnAttributeList") : nullptr) {
      if (const Node* pk = attrs->Child("PrimaryKeyColumnAttribute");
          pk != nullptr && !HasDetail(*pk, "NOT ENFORCED") &&
          !HasDetail(*attrs, "NOT ENFORCED")) {
        if (has_pk) {
          return AstErr("multiple PRIMARY KEY constraints");
        }
        has_pk = true;
        cols.back() = cols.back().WithNotNull(true).WithConstraint(
            Constraint(Constraint::kPrimaryKey));
      }
      if (attrs->Child("NotNullColumnAttribute") != nullptr) {
        cols.back().SetNotNull(true);
      }
      for (const Node* attr : attrs->Children("ForeignKeyColumnAttribute")) {
        ASSIGN_OR_RETURN(
            const Node*, ref,
            ReqChildAst(*attr, "ForeignKeyReference", "bad FOREIGN KEY"));
        ASSIGN_OR_RETURN(
            ForeignKeyDef, parsed_fk,
            VisitForeignKeyReference(*ref, {cols.back().Name().name}));
        parsed_fk.enforced = !HasDetail(*attr, "NOT ENFORCED") &&
                             !HasDetail(*ref, "NOT ENFORCED");
        if (const Node* cname = attr->Child("Identifier"); cname != nullptr) {
          parsed_fk.name = cname->detail;
        }
        fks.push_back(std::move(parsed_fk));
      }
    }
    if (def_val.has_value()) {
      cols.back().SetDefaultValue(def_val);
    }
  }

  auto find_col = [&](SV name) {
    return std::ranges::find_if(cols, [&](const Column& c) {
      return IdentifierEquals(c.Name().name, name);
    });
  };
  StrVec comp_pk;
  for (const Node* pk : elems->Children("PrimaryKey")) {
    if (HasDetail(*pk, "NOT ENFORCED")) {
      continue;
    }
    ASSIGN_OR_RETURN(
        const Node*, list,
        ReqChildAst(*pk, "PrimaryKeyElementList", "bad PRIMARY KEY"));
    StrVec keys;
    for (const Node* el : list->Children("PrimaryKeyElement")) {
      RETURN_IF_FAIL(
          PushFrom(ReqIdentAst(*el, "bad PRIMARY KEY element"), &keys));
    }
    if (keys.empty()) {
      return AstErr("empty PRIMARY KEY");
    }
    if (has_pk) {
      return AstErr("multiple PRIMARY KEY constraints");
    }
    has_pk = true;
    for (const string& kc : keys) {
      auto target = find_col(kc);
      if (target == cols.end()) {
        return AstStatus("PRIMARY KEY column not found: " + kc);
      }
      if (keys.size() > 1) {
        target->SetNotNull(true);
        continue;
      }
      const auto existing = target->GetConstraint().ctype;
      if (existing == Constraint::kPrimaryKey) {
        target->SetNotNull(true);
      } else if (existing == Constraint::kNothing ||
                 existing == Constraint::kNotNull) {
        *target = target->WithNotNull(true).WithConstraint(
            Constraint(Constraint::kPrimaryKey));
      } else {
        return AstStatus("column " + target->Name().name +
                         " cannot combine PRIMARY KEY with its existing "
                         "constraint");
      }
    }
    if (keys.size() > 1) {
      comp_pk = std::move(keys);
    }
  }

  for (const Node* fk : elems->Children("ForeignKey")) {
    ASSIGN_OR_RETURN(const Node*, cl,
                     ReqChildAst(*fk, "ColumnList", "bad FOREIGN KEY"));
    ASSIGN_OR_RETURN(
        const Node*, ref,
        ReqChildAst(*fk, "ForeignKeyReference", "bad FOREIGN KEY"));
    ASSIGN_OR_RETURN(StrVec, ccols, CollectIdentifiers(*cl));
    ASSIGN_OR_RETURN(ForeignKeyDef, parsed_fk,
                     VisitForeignKeyReference(*ref, std::move(ccols)));
    parsed_fk.enforced =
        !HasDetail(*fk, "NOT ENFORCED") && !HasDetail(*ref, "NOT ENFORCED");
    if (const Node* cname = fk->Child("Identifier"); cname != nullptr) {
      parsed_fk.name = cname->detail;
    }
    fks.push_back(std::move(parsed_fk));
  }
  for (const ForeignKeyDef& fk : fks) {
    if (fk.child_columns.empty() || fk.child_columns.size() > 16) {
      return AstErr("FOREIGN KEY must reference between 1 and 16 columns");
    }
    StrSet fk_seen;
    for (const string& cc : fk.child_columns) {
      auto target = find_col(cc);
      if (target == cols.end()) {
        return AstErr("FOREIGN KEY on unknown column " + cc);
      }
      if (!fk_seen.insert(Lower(cc)).second) {
        return AstErr("duplicate column in FOREIGN KEY: " + cc);
      }
    }
  }

  std::vector<CheckConstraintDef> checks;
  for (const Node* cc : elems->Children("CheckConstraint")) {
    if (cc->Child("OptionsList") != nullptr) {
      return AstErr("CHECK constraint OPTIONS are not supported");
    }
    string cname;
    bool saw_name = false;
    const Node* expr_node = nullptr;
    for (const auto& child : cc->children) {
      if (child->kind == "Identifier") {
        if (saw_name) {
          return AstErr("CHECK constraint has multiple names");
        }
        saw_name = true;
        ASSIGN_OR_RETURN(string, parsed_name, Identifier(*child));
        cname = std::move(parsed_name);
        continue;
      }
      if (expr_node != nullptr) {
        return AstErr("CHECK constraint must contain a single expression");
      }
      expr_node = child.get();
    }
    if (expr_node == nullptr) {
      return AstErr("bad CHECK constraint");
    }
    ASSIGN_OR_RETURN(Expression, expr, VisitExpression(*expr_node));
    CheckConstraintDef def;
    def.name = std::move(cname);
    def.expr_sql = expr->ToString();
    def.expr = std::move(expr);
    def.enforced = !HasDetail(*cc, "NOT ENFORCED");
    checks.push_back(std::move(def));
  }

  std::vector<UniqueConstraintDef> uniques;
  for (const Node* uc : elems->Children("UniqueConstraint")) {
    ASSIGN_OR_RETURN(const Node*, cl,
                     ReqChildAst(*uc, "ColumnList", "bad UNIQUE constraint"));
    ASSIGN_OR_RETURN(StrVec, ucols, CollectIdentifiers(*cl));
    if (ucols.empty()) {
      return AstErr("empty UNIQUE constraint");
    }
    StrSet useen;
    for (const string& cn : ucols) {
      if (find_col(cn) == cols.end()) {
        return AstErr("UNIQUE constraint on unknown column " + cn);
      }
      if (!useen.insert(Lower(cn)).second) {
        return AstErr("duplicate column in UNIQUE constraint: " + cn);
      }
    }
    UniqueConstraintDef def;
    if (const Node* cname = uc->Child("Identifier"); cname != nullptr) {
      ASSIGN_OR_RETURN(string, parsed_name, Identifier(*cname));
      def.name = std::move(parsed_name);
    }
    def.columns = std::move(ucols);
    uniques.push_back(std::move(def));
  }

  StrSet seen;
  for (const Column& col : cols) {
    if (!seen.insert(Lower(col.Name().name)).second) {
      return AstErr("duplicate column name " + col.Name().name);
    }
  }
  SelectPtr as_query;
  if (query != nullptr) {
    RETURN_IF_FAIL(SetFrom(VisitQuery(*query), &as_query));
  }
  ASSIGN_OR_RETURN(string, tbl, Path(*path));
  auto stmt = std::make_unique<CreateTableStatement>(
      std::move(tbl), std::move(cols), std::move(fks), std::move(as_query), ine,
      or_rep, is_temp);
  stmt->SetEngine(std::move(engine));
  if (!comp_pk.empty()) {
    stmt->SetPrimaryKeyColumns(std::move(comp_pk));
  }
  if (!checks.empty()) {
    stmt->SetCheckConstraints(std::move(checks));
  }
  if (!uniques.empty()) {
    stmt->SetUniqueConstraints(std::move(uniques));
  }
  return stmt;
}

StatusOr<StmtPtr> VisitInsert(const Node& root) {
  ASSIGN_OR_RETURN(const Node*, path,
                   ReqChildAst(root, "PathExpression", "INSERT table missing"));
  StrVec columns;
  if (const Node* list = root.Child("InsertColumnList")) {
    for (const auto& c : list->children) {
      if (c->kind == "InsertColumnItem") {
        RETURN_IF_FAIL(PushFrom(
            ReqIdentAst(*c, "unsupported INSERT column item"), &columns));
      } else if (c->kind == "Identifier") {
        RETURN_IF_FAIL(PushFrom(Identifier(*c), &columns));
      }
    }
  } else if (const Node* cl = root.Child("ColumnList")) {
    RETURN_IF_FAIL(SetFrom(CollectIdentifiers(*cl), &columns));
  }
  std::vector<ExprVec> rows;
  if (const Node* rl = root.Child("InsertValuesRowList")) {
    RETURN_IF_FAIL(SetFrom(ParseInsertValuesRows(*rl), &rows));
  }
  ASSIGN_OR_RETURN(string, tbl, Path(*path));
  auto stmt = std::make_unique<InsertStatement>(std::move(tbl), std::move(rows),
                                                std::move(columns));
  static constexpr std::array<std::pair<SV, InsertMode>, 3> kModes = {{
      {"IGNORE", InsertMode::kIgnore},
      {"REPLACE", InsertMode::kReplace},
      {"UPDATE", InsertMode::kUpdate},
  }};
  stmt->SetMode(Lookup(kModes, DetailTokenValue(root.detail, "insert_mode="))
                    .value_or(InsertMode::kDefault));
  if (const Node* oc = root.Child("OnConflictClause")) {
    if (stmt->Mode() != InsertMode::kDefault) {
      return AstErr(
          "cannot combine INSERT OR IGNORE/UPDATE/REPLACE with ON CONFLICT");
    }
    ASSIGN_OR_RETURN(OnConflictClause, parsed, ParseOnConflictClause(*oc));
    stmt->SetOnConflict(std::move(parsed));
  }
  if (const Node* ret = root.Child("ReturningClause")) {
    ASSIGN_OR_RETURN(NamedVec, parsed, ParseReturningClause(*ret));
    stmt->SetReturning(std::move(parsed));
  }
  if (const Node* q = root.Child("Query")) {
    ASSIGN_OR_RETURN(SelectPtr, sq, VisitQuery(*q));
    stmt->SetQuery(std::move(sq));
  }
  RETURN_IF_FAIL(ApplyAssertRows(root, stmt.get()));
  return stmt;
}

StatusOr<StmtPtr> VisitUpdate(const Node& root) {
  ASSIGN_OR_RETURN(const Node*, path,
                   ReqChildAst(root, "PathExpression", "bad UPDATE"));
  ASSIGN_OR_RETURN(const Node*, items,
                   ReqChildAst(root, "UpdateItemList", "bad UPDATE"));
  std::vector<std::pair<ColumnName, Expression>> assigns;
  assigns.reserve(items->children.size());
  std::vector<NestedDmlItem> nested;
  auto parse_tail = [](const Node& n, NestedDmlItem* out) -> Status {
    RETURN_IF_FAIL(
        SetFrom(ExtractDmlWhere(n, n.Child("PathExpression"), true,
                                "nested DML RETURNING is not supported",
                                "nested DML FROM is not supported",
                                "multiple nested WHERE clause candidates"),
                &out->predicate));
    if (const Node* a = n.Child("AssertRowsModified")) {
      RETURN_IF_FAIL(
          SetFrom(AssertRowsModifiedValue(*a), &out->assert_rows_modified));
    }
    return Status::kSuccess;
  };

  for (const Node* item : items->Children("UpdateItem")) {
    if (const Node* set = item->Child("UpdateSetValue");
        set != nullptr && set->children.size() == 2) {
      ASSIGN_OR_RETURN(Expression, val, VisitExpression(*set->children[1]));
      ASSIGN_OR_RETURN(string, col, Path(*set->children[0]));
      assigns.emplace_back(ColumnName(std::move(col)), std::move(val));
      continue;
    }
    NestedDmlItem parsed;
    if (const Node* del = item->Child("DeleteStatement")) {
      parsed.kind = NestedDmlItem::Kind::kDelete;
      RETURN_IF_FAIL(SetFrom(ReqPathAst(*del, "nested DELETE without target"),
                             &parsed.target_path));
      RETURN_IF_FAIL(parse_tail(*del, &parsed));
    } else if (const Node* upd = item->Child("UpdateStatement")) {
      const Node* target = upd->Child("PathExpression");
      const Node* inner = upd->Child("UpdateItemList");
      const auto ilist = inner != nullptr ? inner->Children("UpdateItem")
                                          : std::vector<const Node*>{};
      const Node* set =
          ilist.size() == 1 ? ilist.front()->Child("UpdateSetValue") : nullptr;
      if (target == nullptr || set == nullptr || set->children.size() != 2) {
        return AstErr("bad nested UPDATE assignment");
      }
      parsed.kind = NestedDmlItem::Kind::kUpdate;
      RETURN_IF_FAIL(SetFrom(Path(*target), &parsed.target_path));
      RETURN_IF_FAIL(VisitInto(*set->children[1], &parsed.set_value));
      RETURN_IF_FAIL(parse_tail(*upd, &parsed));
    } else if (const Node* ins = item->Child("InsertStatement")) {
      if (ins->Child("ReturningClause") != nullptr) {
        return AstErr("nested DML RETURNING is not supported");
      }
      parsed.kind = NestedDmlItem::Kind::kInsert;
      RETURN_IF_FAIL(SetFrom(ReqPathAst(*ins, "nested INSERT without target"),
                             &parsed.target_path));
      if (const Node* rl = ins->Child("InsertValuesRowList")) {
        RETURN_IF_FAIL(
            SetFrom(ParseInsertValuesRows(*rl), &parsed.insert_values));
      }
      if (const Node* q = ins->Child("Query")) {
        RETURN_IF_FAIL(SetFrom(VisitQuery(*q), &parsed.insert_query));
      }
      if (parsed.insert_values.empty() && parsed.insert_query == nullptr) {
        return AstErr("nested INSERT without values or query");
      }
      if (const Node* a = ins->Child("AssertRowsModified")) {
        RETURN_IF_FAIL(
            SetFrom(AssertRowsModifiedValue(*a), &parsed.assert_rows_modified));
      }
    } else {
      return AstErr("bad UPDATE assignment");
    }
    nested.push_back(std::move(parsed));
  }

  ASSIGN_OR_RETURN(
      Expression, where,
      ExtractDmlWhere(root, path, true, "UPDATE ... RETURNING is not supported",
                      {}, "multiple UPDATE WHERE clause candidates"));
  if (const Node* from = root.Child("FromClause")) {
    if (root.Child("Alias") != nullptr) {
      return AstErr(
          "UPDATE ... FROM with a target alias is not "
          "supported; qualify target columns with the table name");
    }
    if (!nested.empty()) {
      return AstErr("UPDATE ... FROM does not support nested DML");
    }
    if (root.Child("AssertRowsModified") != nullptr) {
      return AstErr("UPDATE ... FROM does not support ASSERT_ROWS_MODIFIED");
    }
    ASSIGN_OR_RETURN(string, target, Path(*path));
    ASSIGN_OR_RETURN(DmlSourceResult, src,
                     ParseDmlSource(*from, "UPDATE ... FROM", true));
    MergeWhenClause matched;
    matched.match_type = MergeWhenClause::MatchType::kMatched;
    matched.action.kind = MergeActionKind::kUpdate;
    matched.action.set_clause = std::move(assigns);
    auto merge = std::make_unique<MergeStatement>(
        std::move(target), std::move(src.source), std::move(src.alias),
        where ? std::move(where) : ConstantValueExp(Value(true)));
    merge->SetDesugaredFromUpdate(true);
    merge->SetClauses({std::move(matched)});
    return merge;
  }
  ASSIGN_OR_RETURN(string, tbl, Path(*path));
  auto stmt = std::make_unique<UpdateStatement>(
      std::move(tbl), std::move(assigns), std::move(where));
  stmt->SetNestedItems(std::move(nested));
  RETURN_IF_FAIL(ApplyAliasAndAssert(root, stmt.get()));
  return stmt;
}

StatusOr<StmtPtr> VisitDelete(const Node& root) {
  ASSIGN_OR_RETURN(const Node*, path,
                   ReqChildAst(root, "PathExpression", "bad DELETE"));
  ASSIGN_OR_RETURN(
      Expression, where,
      ExtractDmlWhere(
          root, path, false, "DELETE ... RETURNING is not supported",
          "DELETE ... USING is not part of GoogleSQL; write the join as a "
          "subquery (WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k))",
          "multiple DELETE WHERE clause candidates"));
  ASSIGN_OR_RETURN(string, tbl, Path(*path));
  auto stmt =
      std::make_unique<DeleteStatement>(std::move(tbl), std::move(where));
  RETURN_IF_FAIL(ApplyAliasAndAssert(root, stmt.get()));
  return stmt;
}

StatusOr<StmtPtr> VisitAlterTable(const Node& root) {
  ASSIGN_OR_RETURN(const Node*, path,
                   ReqChildAst(root, "PathExpression", "bad ALTER TABLE"));
  ASSIGN_OR_RETURN(const Node*, actions,
                   ReqChildAst(root, "AlterActionList", "bad ALTER TABLE"));
  ASSIGN_OR_RETURN(string, tbl, Path(*path));
  size_t count = 0;
  AlterTableAction parsed;
  for (const auto& holder : actions->children) {
    const Node* a = holder.get();
    if (IsTriviaOrHint(a->kind)) {
      continue;
    }
    if (++count > 1) {
      return AstErr("exactly one ALTER action is supported per statement");
    }
    if (a->kind == "RenameToClause") {
      ASSIGN_OR_RETURN(string, nn, ReqPathAst(*a, "bad RENAME TO"));
      parsed.kind = AlterTableAction::Kind::kRenameTo;
      parsed.new_name = std::move(nn);
    } else if (a->kind == "RenameColumnAction") {
      const auto ids = a->Children("Identifier");
      if (ids.size() != 2) {
        return AstErr("bad RENAME COLUMN");
      }
      ASSIGN_OR_RETURN(string, old_n, Identifier(*ids[0]));
      ASSIGN_OR_RETURN(string, new_n, Identifier(*ids[1]));
      parsed = AlterTableAction{};
      parsed.kind = AlterTableAction::Kind::kRenameColumn;
      parsed.new_name = std::move(new_n);
      parsed.old_column = std::move(old_n);
      parsed.if_exists = HasDetail(*a, "is_if_exists");
    } else if (a->kind == "AddColumnAction") {
      ASSIGN_OR_RETURN(const Node*, def,
                       ReqChildAst(*a, "ColumnDefinition", "bad ADD COLUMN"));
      ASSIGN_OR_RETURN(const Node*, nn,
                       ReqChildAst(*def, "Identifier", "unnamed column"));
      const Node* cs = ColumnSchemaOf(*def);
      ASSIGN_OR_RETURN(ColumnTypeInfo, info, ColumnType(cs));
      ASSIGN_OR_RETURN(string, col_name, Identifier(*nn));
      std::optional<Value> def_val;
      std::optional<Collation> coll;
      bool saw_def = false;
      if (cs != nullptr) {
        for (const auto& c : cs->children) {
          const string& k = c->kind;
          if (In(k, {"PathExpression", "TypeParameterList",
                     "ColumnAttributeList", "StructColumnField"}) ||
              k.ends_with("ColumnSchema")) {
            continue;
          }
          if (k == "Collate") {
            ASSIGN_OR_RETURN(
                const Node*, spec,
                ReqChildAst(*c, "StringLiteral",
                            "column COLLATE requires a string literal"));
            ASSIGN_OR_RETURN(string, sname, DecodeString(*spec));
            coll = CollationOfSpec(sname);
            if (!coll.has_value()) {
              return AstErr("unsupported column COLLATE spec: " + sname);
            }
            continue;
          }
          if (k == "OptionsList") {
            return AstErr("column OPTIONS are not supported");
          }
          if (saw_def) {
            return AstErr("column has more than one DEFAULT clause");
          }
          saw_def = true;
          ASSIGN_OR_RETURN(Expression, de, VisitExpression(*c));
          StatusOr<Value> ev = SafeToReduceEvaluationCount(de)
                                   ? de->TryEvaluate(Row(), Schema())
                                   : StatusOr<Value>(Status::kInvalidArgument);
          if (!ev.HasValue()) {
            return AstStatus("column DEFAULT must be a constant expression");
          }
          if (!ev.Value().IsNull()) {
            def_val = ev.MoveValue();
          }
        }
      }
      Column col = ColumnOfInfo(col_name, info);
      if (info.type == ValueType::kArray || info.type == ValueType::kStruct) {
        RETURN_IF_FAIL(AttachNestedColumns(*cs, &col, 0));
      }
      if (coll.has_value()) {
        if (col.Type() != ValueType::kVarChar) {
          return AstErr("COLLATE is only supported on STRING columns");
        }
        col.SetCollation(static_cast<uint8_t>(*coll));
      }
      if (def_val.has_value()) {
        RETURN_IF_FAIL(col.ValidateAndCoerceValue(&*def_val));
      }
      if (const Node* attrs =
              cs != nullptr ? cs->Child("ColumnAttributeList") : nullptr) {
        if (attrs->Child("PrimaryKeyColumnAttribute") != nullptr ||
            attrs->Child("ForeignKeyColumnAttribute") != nullptr) {
          return AstErr(
              "ALTER TABLE ADD COLUMN with PRIMARY KEY or FOREIGN KEY is not "
              "supported");
        }
        if (attrs->Child("NotNullColumnAttribute") != nullptr) {
          col.SetNotNull(true);
        }
      }
      if (def_val.has_value()) {
        col.SetDefaultValue(def_val);
      }
      parsed = AlterTableAction{};
      parsed.kind = AlterTableAction::Kind::kAddColumn;
      parsed.new_name = col_name;
      parsed.if_not_exists = HasDetail(*a, "is_if_not_exists");
      parsed.added_column = std::move(col);
    } else if (a->kind == "DropColumnAction") {
      return AstErr(
          "ALTER TABLE DROP COLUMN is not supported (a table rebuild path is "
          "required; create a new table and INSERT SELECT instead)");
    } else {
      return AstErr("unsupported ALTER TABLE action " + a->kind);
    }
  }
  if (count == 0) {
    return AstErr("ALTER TABLE requires an action");
  }
  return std::make_unique<AlterTableStatement>(std::move(tbl),
                                               std::move(parsed));
}

StatusOr<StmtPtr> VisitMerge(const Node& root) {
  ASSIGN_OR_RETURN(const Node*, target_path,
                   ReqChildAst(root, "PathExpression", "bad MERGE target"));
  ASSIGN_OR_RETURN(string, target, Path(*target_path));
  ASSIGN_OR_RETURN(string, target_alias, Alias(root));
  ASSIGN_OR_RETURN(DmlSourceResult, src, ParseDmlSource(root, "MERGE", false));
  ASSIGN_OR_RETURN(
      const Node*, clause_list,
      ReqChildAst(root, "MergeWhenClauseList", "bad MERGE clause list"));
  const Node* on_node = nullptr;
  for (const auto& c : root.children) {
    if (c.get() != target_path && c.get() != src.table_node &&
        c.get() != src.subquery_node && !IsTriviaOrHint(c->kind) &&
        c->kind != "Alias" && c->kind != "MergeWhenClauseList") {
      on_node = c.get();
      break;
    }
  }
  if (on_node == nullptr) {
    return AstErr("bad MERGE ON condition");
  }
  ASSIGN_OR_RETURN(Expression, on_cond, VisitExpression(*on_node));

  using MT = MergeWhenClause::MatchType;
  const auto when_nodes = clause_list->Children("MergeWhenClause");
  std::vector<MergeWhenClause> clauses;
  clauses.reserve(when_nodes.size());
  static constexpr std::array<std::pair<SV, MT>, 3> kMatchTypes = {{
      {"match_type=NOT_MATCHED_BY_TARGET", MT::kNotMatchedByTarget},
      {"match_type=NOT_MATCHED_BY_SOURCE", MT::kNotMatchedBySource},
      {"match_type=MATCHED", MT::kMatched},
  }};
  for (const Node* cn : when_nodes) {
    MergeWhenClause parsed;
    const auto mt = Lookup(kMatchTypes, SV(cn->detail));
    if (!mt) {
      return AstErr("unknown MERGE match type " + cn->detail);
    }
    parsed.match_type = *mt;
    ASSIGN_OR_RETURN(const Node*, act,
                     ReqChildAst(*cn, "MergeAction", "bad MERGE action"));
    for (const auto& c : cn->children) {
      if (c.get() != act && !IsTriviaOrHint(c->kind) && c->kind != "Alias") {
        RETURN_IF_FAIL(VisitInto(*c, &parsed.condition));
        break;
      }
    }
    const bool matched_or_src = parsed.match_type == MT::kMatched ||
                                parsed.match_type == MT::kNotMatchedBySource;
    if (act->detail == "UPDATE") {
      if (!matched_or_src) {
        return AstErr("MERGE WHEN [NOT] MATCHED [BY TARGET] cannot UPDATE");
      }
      parsed.action.kind = MergeActionKind::kUpdate;
      ASSIGN_OR_RETURN(
          const Node*, items,
          ReqChildAst(*act, "UpdateItemList", "bad MERGE UPDATE SET"));
      RETURN_IF_FAIL(
          ParseUpdateSetItems(*items, "bad MERGE UPDATE SET item", true,
                              [&](const string& cp, Expression val) {
                                parsed.action.set_clause.emplace_back(
                                    ColumnName("", cp), std::move(val));
                              }));
    } else if (act->detail == "DELETE") {
      if (!matched_or_src) {
        return AstErr(
            "MERGE WHEN [NOT] MATCHED [BY TARGET] cannot "
            "DELETE");
      }
      parsed.action.kind = MergeActionKind::kDelete;
    } else if (act->detail == "INSERT") {
      if (parsed.match_type != MT::kNotMatchedByTarget) {
        return AstErr("MERGE WHEN MATCHED / BY SOURCE cannot INSERT");
      }
      parsed.action.kind = MergeActionKind::kInsert;
      if (const Node* cols = act->Child("ColumnList")) {
        RETURN_IF_FAIL(
            SetFrom(CollectIdentifiers(*cols), &parsed.action.insert_columns));
      }
      ASSIGN_OR_RETURN(const Node*, row,
                       ReqChildAst(*act, "InsertValuesRow",
                                   "MERGE INSERT ... SELECT is not supported"));
      if (row->children.empty()) {
        return AstErr(
            "MERGE INSERT ROW (source-row copy) is not "
            "supported");
      }
      for (const auto& v : row->children) {
        RETURN_IF_FAIL(
            PushFrom(VisitExpression(*v), &parsed.action.insert_values));
      }
    } else {
      return AstErr("unknown MERGE action " + act->detail);
    }
    clauses.push_back(std::move(parsed));
  }
  auto stmt = std::make_unique<MergeStatement>(
      std::move(target), std::move(src.source), std::move(src.alias),
      std::move(on_cond));
  stmt->SetTargetAlias(std::move(target_alias));
  stmt->SetClauses(std::move(clauses));
  return stmt;
}

}  // namespace tinylamb::ast_visitor_detail

namespace tinylamb {

Status ExpandStoredGroupingSets(
    SelectStatement* root, TransactionContext* ctx,
    const std::unordered_map<std::string, Plan>* inherited_ctes) {
  if (root == nullptr) {
    return Status::kSuccess;
  }
  std::unordered_set<const SelectStatement*> visited;
  std::unordered_map<std::string, size_t> shadowed_ctes;
  std::vector<ast_visitor_detail::VisibleCteEntry> visible_ctes;
  const ast_visitor_detail::LatticeTypeEnv type_env{
      .ctx = ctx,
      .inherited_ctes = inherited_ctes,
      .shadowed_ctes = &shadowed_ctes,
      .visible_ctes = &visible_ctes,
  };
  struct ShadowScope {
    std::unordered_map<std::string, size_t>* shadowed;
    std::vector<ast_visitor_detail::VisibleCteEntry>* visible;
    std::vector<std::string> keys;
    void Push(const std::string& lw, ast_visitor_detail::VisibleCteEntry ent) {
      ++(*shadowed)[lw];
      visible->push_back(std::move(ent));
      keys.push_back(lw);
    }
    ~ShadowScope() {
      for (size_t i = keys.size(); i-- > 0;) {
        if (const auto it = shadowed->find(keys[i]);
            it != shadowed->end() && --it->second == 0) {
          shadowed->erase(it);
        }
        if (!visible->empty()) {
          visible->pop_back();
        }
      }
    }
  };
  auto visit_expr = [&](auto&& self, auto&& visit_stmt,
                        const Expression& e) -> Status {
    if (!e) {
      return Status::kSuccess;
    }
    if (e->Type() == TypeTag::kQueryExp) {
      if (const auto& q = e->AsQueryExpression().Query()) {
        RETURN_IF_FAIL(visit_stmt(visit_stmt, q.get(), true));
      }
      if (const auto& test = e->AsQueryExpression().Test()) {
        RETURN_IF_FAIL(self(self, visit_stmt, test));
      }
      return Status::kSuccess;
    }
    if (e->Type() == TypeTag::kLambdaExp) {
      return self(self, visit_stmt, e->AsLambdaExpression().Body());
    }
    for (const Expression& c : ExpressionChildren(e)) {
      RETURN_IF_FAIL(self(self, visit_stmt, c));
    }
    return Status::kSuccess;
  };
  auto visit_stmt = [&](auto&& self, SelectStatement* stmt,
                        bool in_correlated_scope) -> Status {
    if (stmt == nullptr || !visited.insert(stmt).second) {
      return Status::kSuccess;
    }
    ShadowScope scope{
        .shadowed = &shadowed_ctes, .visible = &visible_ctes, .keys = {}};
    if (!stmt->WithQueries().empty()) {
      const std::vector<std::string> ordered_with =
          ast_visitor_detail::OrderedWithNames(*stmt);
      scope.keys.reserve(ordered_with.size());
      for (const std::string& wn : ordered_with) {
        const auto it = stmt->WithQueries().find(wn);
        if (it == stmt->WithQueries().end()) {
          continue;
        }
        const std::string lw = AsciiToLower(wn);
        std::string dcol;
        if (const auto* spec = stmt->RecursiveDepthOf(wn)) {
          dcol = spec->column;
        }
        if (stmt->IsRecursiveWith(wn)) {
          const size_t vis_limit = visible_ctes.size() + 1;
          scope.Push(lw, ast_visitor_detail::VisibleCteEntry{
                             .owner = stmt,
                             .name_lower = lw,
                             .body = it->second.get(),
                             .depth_col = std::move(dcol),
                             .visible_limit = vis_limit,
                         });
          RETURN_IF_FAIL(self(self, it->second.get(), in_correlated_scope));
        } else {
          RETURN_IF_FAIL(self(self, it->second.get(), in_correlated_scope));
          const size_t vis_limit = visible_ctes.size();
          scope.Push(lw, ast_visitor_detail::VisibleCteEntry{
                             .owner = stmt,
                             .name_lower = lw,
                             .body = it->second.get(),
                             .depth_col = std::move(dcol),
                             .visible_limit = vis_limit,
                         });
        }
      }
    }
    const auto visit_sources = [&](auto&& sself,
                                   const std::vector<SelectSource>& srcs,
                                   bool corr) -> Status {
      for (const SelectSource& src : srcs) {
        const bool child_corr = corr || src.is_lateral;
        if (!src.nested_sources.empty()) {
          RETURN_IF_FAIL(sself(sself, src.nested_sources, child_corr));
        }
        RETURN_IF_FAIL(self(self, src.query.get(), child_corr));
        RETURN_IF_FAIL(visit_expr(visit_expr, self, src.join_condition));
        RETURN_IF_FAIL(visit_expr(visit_expr, self, src.unnest));
        if (src.sample.has_value()) {
          RETURN_IF_FAIL(visit_expr(visit_expr, self, src.sample->size));
          if (src.sample->repeatable_seed.has_value()) {
            RETURN_IF_FAIL(
                visit_expr(visit_expr, self, *src.sample->repeatable_seed));
          }
          for (const Expression& p : src.sample->partition_by) {
            RETURN_IF_FAIL(visit_expr(visit_expr, self, p));
          }
        }
        if (src.vector_search.has_value()) {
          RETURN_IF_FAIL(
              visit_expr(visit_expr, self, src.vector_search->query));
          RETURN_IF_FAIL(
              visit_expr(visit_expr, self, src.vector_search->top_k));
          RETURN_IF_FAIL(
              visit_expr(visit_expr, self, src.vector_search->ef_search));
        }
      }
      return Status::kSuccess;
    };
    RETURN_IF_FAIL(
        visit_sources(visit_sources, stmt->Sources(), in_correlated_scope));
    for (const auto& item : stmt->SelectList()) {
      RETURN_IF_FAIL(visit_expr(visit_expr, self, item.expression));
      if (item.star_modifiers != nullptr) {
        for (const auto& rep : item.star_modifiers->replace_items) {
          RETURN_IF_FAIL(visit_expr(visit_expr, self, rep.expression));
        }
      }
    }
    RETURN_IF_FAIL(visit_expr(visit_expr, self, stmt->WhereClause()));
    for (const Expression& d : stmt->DistinctOn()) {
      RETURN_IF_FAIL(visit_expr(visit_expr, self, d));
    }
    for (const Expression& g : stmt->GroupBy()) {
      RETURN_IF_FAIL(visit_expr(visit_expr, self, g));
    }
    for (const Expression& gk : stmt->GroupingSetKeys()) {
      RETURN_IF_FAIL(visit_expr(visit_expr, self, gk));
    }
    RETURN_IF_FAIL(visit_expr(visit_expr, self, stmt->Having()));
    RETURN_IF_FAIL(visit_expr(visit_expr, self, stmt->Qualify()));
    for (const auto& ord : stmt->OrderBy()) {
      RETURN_IF_FAIL(visit_expr(visit_expr, self, ord.expression));
    }
    for (const auto& br : stmt->UnionAll()) {
      RETURN_IF_FAIL(self(self, br.get(), in_correlated_scope));
    }
    if (const auto& st = stmt->GetSetOperationTree()) {
      RETURN_IF_FAIL(self(self, st->first.get(), in_correlated_scope));
      for (const auto& br : st->branches) {
        RETURN_IF_FAIL(self(self, br.get(), in_correlated_scope));
      }
    }
    ast_visitor_detail::LatticeTypeEnv scoped_env = type_env;
    scoped_env.in_correlated_scope = in_correlated_scope;
    return ast_visitor_detail::ExpandStoredGroupingSetsOne(stmt, scoped_env);
  };
  return visit_stmt(visit_stmt, root, false);
}

}  // namespace tinylamb
