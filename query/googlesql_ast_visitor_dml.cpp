/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "query/googlesql_ast_visitor.hpp"

// NOLINTNEXTLINE(modernize-deprecated-headers) POSIX timegm/gmtime_r
#include <time.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <deque>
#include <exception>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/set_operation.hpp"
#include "common/string_util.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/window_eval.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/proto_schema.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/sql_udf.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor_internal.hpp"
#include "query/statement.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/constraint.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"
#include "type/vector.hpp"

namespace tinylamb::ast_visitor_detail {

bool ContainsAggregate(const Expression& expression) {
  if (!expression) {
    return false;
  }
  switch (expression->Type()) {
    case TypeTag::kAggregateExp:
      return true;
    case TypeTag::kBinaryExp:
      return ContainsAggregate(expression->AsBinaryExpression().Left()) ||
             ContainsAggregate(expression->AsBinaryExpression().Right());
    case TypeTag::kUnaryExp:
      return ContainsAggregate(expression->AsUnaryExpression().Child());
    case TypeTag::kCaseExp: {
      const auto& val = expression->AsCaseExpression();
      for (const auto& [c, r] : val.when_clauses_) {
        if (ContainsAggregate(c) || ContainsAggregate(r)) {
          return true;
        }
      }
      return ContainsAggregate(val.else_clause_);
    }
    case TypeTag::kFunctionCallExp: {
      const auto& call = expression->AsFunctionCallExpression();
      return std::ranges::any_of(call.Args(), [](const Expression& arg) {
        return ContainsAggregate(arg);
      });
    }
    case TypeTag::kInExp: {
      const auto& in_exp = expression->AsInExpression();
      if (ContainsAggregate(in_exp.child_)) {
        return true;
      }
      return std::ranges::any_of(in_exp.list_, [](const Expression& item) {
        return ContainsAggregate(item);
      });
    }
    case TypeTag::kArrayExp: {
      const auto& arr = expression->AsArrayExpression();
      return std::ranges::any_of(arr.Elements(), [](const Expression& item) {
        return ContainsAggregate(item);
      });
    }
    // CAST(SUM(x) AS STRING) is aggregated (GROUP BY ALL must not use it as
    // a key); mirror relational_detail::ContainsAggregate.
    case TypeTag::kCastExp:
      return ContainsAggregate(expression->AsCastExpression().Child());
    default:
      return false;
  }
}

// ---------------------------------------------------------------------------
// GROUPING SETS / ROLLUP / CUBE surface.
//
// The pinned GoogleSQL parser emits Rollup / Cube / GroupingSetList nodes for
// `GROUP BY ROLLUP(..)`, `GROUP BY CUBE(..)` and `GROUP BY GROUPING SETS(..)`.
// tinylamb expands them at AST-visit time into a UNION ALL concatenation of
// plain GROUP BY branches (the `grouping_sets_to_union` strategy): every
// branch keeps the original FROM/WHERE, groups by one set's keys, NULL-pads
// select entries that reference keys outside the active set, and folds
// GROUPING() calls to per-branch constants.  Each branch therefore runs
// through the ordinary grouped-select pipeline (Cascades-optimized
// FROM+WHERE core + GroupByPlan), and the wrapper keeps the statement-level
// ORDER BY / LIMIT.
// ---------------------------------------------------------------------------

namespace {

// Returns true when `expression` is a GROUPING(...) or GROUPING_ID(...) call,
// filling `args` and `is_grouping_id`.
bool IsGroupingFunctionCall(const Expression& expression,
                            std::vector<Expression>* args,
                            bool* is_grouping_id = nullptr) {
  if (!expression || expression->Type() != TypeTag::kFunctionCallExp) {
    return false;
  }
  const auto& call = expression->AsFunctionCallExpression();
  if (call.FuncName() != "grouping" && call.FuncName() != "grouping_id") {
    return false;
  }
  if (is_grouping_id != nullptr) {
    *is_grouping_id = call.FuncName() == "grouping_id";
  }
  *args = call.Args();
  return true;
}

}  // namespace

bool ContainsGroupingCall(const Expression& expression) {
  if (!expression) {
    return false;
  }
  std::vector<Expression> grouping_args;
  if (IsGroupingFunctionCall(expression, &grouping_args)) {
    return true;
  }
  // Aggregates, window calls and subqueries own their scopes: GROUPING cannot
  // legally appear inside them, so the walk does not descend.
  switch (expression->Type()) {
    case TypeTag::kAggregateExp:
    case TypeTag::kWindowFunctionExp:
    case TypeTag::kQueryExp:
      return false;
    default:
      break;
  }
  return std::ranges::any_of(
      ExpressionChildren(expression),
      [](const Expression& child) { return ContainsGroupingCall(child); });
}

// One-branch rewrite of the GROUPING SETS expansion: folds GROUPING() calls
// to constants and replaces references to inactive grouping keys by NULL.
// Aggregates, window calls and subqueries keep their inner scope untouched
// (their inputs are pre-grouping row values, not grouped outputs).
GroupingSetKeyTexts::GroupingSetKeyTexts(
    const std::vector<std::vector<Expression>>& grouping_sets) {
  for (const auto& set : grouping_sets) {
    for (const Expression& key : set) {
      auto [it, inserted] = by_expression_.try_emplace(key.get());
      if (inserted) {
        it->second = key->ToString();
        all_.insert(it->second);
      }
    }
  }
}

GroupingSetBranchContext GroupingSetKeyTexts::ForBranch(
    const std::vector<Expression>& active) const {
  GroupingSetBranchContext context{.all_key_texts = all_,
                                   .active_key_texts = {}};
  context.active_key_texts.reserve(active.size());
  for (const Expression& key : active) {
    context.active_key_texts.insert(TextOf(key));
  }
  return context;
}

StatusOr<Expression> RewriteGroupingSetBranch(
    const Expression& expression, const GroupingSetBranchContext& context) {
  if (!expression) {
    return expression;
  }
  std::vector<Expression> grouping_args;
  bool is_grouping_id = false;
  if (IsGroupingFunctionCall(expression, &grouping_args, &is_grouping_id)) {
    if (grouping_args.empty()) {
      return AstError<Expression>(
          is_grouping_id ? "GROUPING_ID requires at least one argument"
                         : "GROUPING requires at least one argument");
    }
    // GROUPING / GROUPING_ID packs one flag per argument into a 64-bit mask.
    if (grouping_args.size() > 64) {
      return AstError<Expression>(
          is_grouping_id ? "GROUPING_ID accepts at most 64 arguments"
                         : "GROUPING accepts at most 64 arguments");
    }
    uint64_t mask = 0;
    for (size_t i = 0; i < grouping_args.size(); ++i) {
      if (!grouping_args[i]) {
        return AstError<Expression>(is_grouping_id
                                        ? "GROUPING_ID argument is malformed"
                                        : "GROUPING argument is malformed");
      }
      const std::string arg_text = grouping_args[i]->ToString();
      if (!context.all_key_texts.contains(arg_text)) {
        return AstError<Expression>(
            (is_grouping_id ? "GROUPING_ID" : "GROUPING") +
            std::string(" argument must appear in the GROUP BY list: ") +
            arg_text);
      }
      if (!context.active_key_texts.contains(arg_text)) {
        // GROUPING(x) is 1 when x is aggregated away. Multi-argument
        // GROUPING and GROUPING_ID pack the same flags into one integer
        // with the leftmost argument as the most significant bit
        // (GoogleSQL bit-vector order: GROUPING_ID(a, b) ==
        //  2*GROUPING(a) + GROUPING(b)).
        mask |= uint64_t{1} << (grouping_args.size() - 1 - i);
      }
    }
    Value result(static_cast<int64_t>(mask));
    if (std::cmp_greater(mask, std::numeric_limits<int64_t>::max())) {
      result.SetUnsigned();
    }
    return ConstantValueExp(result);
  }
  switch (expression->Type()) {
    case TypeTag::kAggregateExp:
    case TypeTag::kWindowFunctionExp:
    case TypeTag::kQueryExp:
      return expression;
    default:
      break;
  }
  const std::string text = expression->ToString();
  if (context.active_key_texts.contains(text)) {
    // An active grouping key survives as a whole; descending further could
    // wrongly null an inactive key nested inside an active composite key.
    return expression;
  }
  if (context.all_key_texts.contains(text)) {
    // Inactive grouping key: the branch NULL-pads this output.
    return ConstantValueExp(Value());
  }
  if (expression->Type() == TypeTag::kColumnValue) {
    return AstError<Expression>(
        "selected column must appear in a GROUP BY grouping set: " + text);
  }
  std::vector<Expression> children = ExpressionChildren(expression);
  bool changed = false;
  for (Expression& child : children) {
    ASSIGN_OR_RETURN(Expression, rewritten,
                     (RewriteGroupingSetBranch(child, context)));
    if (rewritten->ToString() != child->ToString()) {
      child = std::move(rewritten);
      changed = true;
    }
  }
  if (!changed) {
    return expression;
  }
  return WithExpressionChildren(expression, std::move(children));
}

namespace {

// Collects window calls from a select-entry expression.  Window
// specifications own their scope: windows never nest inside aggregates,
// subqueries or other window calls, so the walk stops at those boundaries.
void CollectWindowCalls(const Expression& expression,
                        std::vector<const WindowFunctionCallExpression*>* out) {
  if (!expression) {
    return;
  }
  if (expression->Type() == TypeTag::kWindowFunctionExp) {
    out->push_back(&expression->AsWindowFunctionCallExpression());
    return;
  }
  switch (expression->Type()) {
    case TypeTag::kAggregateExp:
    case TypeTag::kQueryExp:
      return;
    default:
      break;
  }
  for (const Expression& child : ExpressionChildren(expression)) {
    CollectWindowCalls(child, out);
  }
}

// True when the expression can be evaluated directly against the combined
// grouping set output: only column references and constants downstream of
// scalar operators.  Aggregates would degrade into scalar aggregations and
// window calls cannot nest, so both fail the check.
bool OnlyReferencesWrapperColumns(const Expression& expression,
                                  const std::string& wrapper_alias) {
  if (!expression) {
    return true;
  }
  switch (expression->Type()) {
    case TypeTag::kAggregateExp:
    case TypeTag::kWindowFunctionExp:
    case TypeTag::kQueryExp:
      return false;
    case TypeTag::kColumnValue:
      return expression->AsColumnValue().GetColumnName().schema ==
             wrapper_alias;
    default:
      break;
  }
  return std::ranges::all_of(ExpressionChildren(expression),
                             [&wrapper_alias](const Expression& child) {
                               return OnlyReferencesWrapperColumns(
                                   child, wrapper_alias);
                             });
}

// Rewrites window calls into wrapper-level calls whose inputs reference the
// hidden per-branch columns.  Frame specifications carry constants and are
// copied verbatim; every other window input must have been materialized.
StatusOr<Expression> RewireWindowInputs(
    const Expression& expression, const std::string& wrapper_alias,
    const std::unordered_map<std::string, std::string>& hidden_columns) {
  if (!expression) {
    return expression;
  }
  if (expression->Type() == TypeTag::kWindowFunctionExp) {
    const WindowFunctionCallExpression& window =
        expression->AsWindowFunctionCallExpression();
    auto rebuilt = std::make_shared<WindowFunctionCallExpression>();
    rebuilt->function = window.function;
    rebuilt->distinct = window.distinct;
    rebuilt->respect_nulls = window.respect_nulls;
    rebuilt->ignore_nulls = window.ignore_nulls;
    rebuilt->inner_limit = window.inner_limit;
    rebuilt->frame_unit = window.frame_unit;
    rebuilt->frame_start = window.frame_start;
    rebuilt->frame_end = window.frame_end;
    rebuilt->has_frame = window.has_frame;
    rebuilt->exclusion = window.exclusion;
    const auto map_input =
        [&](const Expression& input) -> StatusOr<Expression> {
      const auto found = hidden_columns.find(input->ToString());
      if (found == hidden_columns.end()) {
        return AstError<Expression>(
            "window function input over GROUPING SETS / ROLLUP / CUBE was "
            "not materialized: " +
            input->ToString());
      }
      return ColumnValueExp(ColumnName(wrapper_alias, found->second));
    };
    for (const Expression& arg : window.args) {
      ASSIGN_OR_RETURN(Expression, mapped, (map_input(arg)));
      rebuilt->args.push_back(std::move(mapped));
    }
    for (const Expression& partition : window.partition_by) {
      ASSIGN_OR_RETURN(Expression, mapped, (map_input(partition)));
      rebuilt->partition_by.push_back(std::move(mapped));
    }
    for (const WindowOrderTerm& term : window.order_by) {
      ASSIGN_OR_RETURN(Expression, mapped, (map_input(term.expression)));
      rebuilt->order_by.push_back(
          {std::move(mapped), term.ascending, term.nulls_first});
    }
    for (const WindowOrderTerm& term : window.inner_order_by) {
      ASSIGN_OR_RETURN(Expression, mapped, (map_input(term.expression)));
      rebuilt->inner_order_by.push_back(
          {std::move(mapped), term.ascending, term.nulls_first});
    }
    return rebuilt;
  }
  switch (expression->Type()) {
    case TypeTag::kAggregateExp:
    case TypeTag::kQueryExp:
      return expression;
    default:
      break;
  }
  std::vector<Expression> children = ExpressionChildren(expression);
  bool changed = false;
  for (Expression& child : children) {
    ASSIGN_OR_RETURN(
        Expression, rewritten,
        (RewireWindowInputs(child, wrapper_alias, hidden_columns)));
    if (rewritten->ToString() != child->ToString()) {
      child = std::move(rewritten);
      changed = true;
    }
  }
  if (!changed) {
    return expression;
  }
  return WithExpressionChildren(expression, std::move(children));
}

}  // namespace

// Expands GROUPING SETS / ROLLUP / CUBE for statements that also carry window
// functions.  A window function sees the *combined* result of every grouping
// set (rank() over a ROLLUP output must span detail and subtotal rows
// together), so computing it per branch would restart each rank per branch.
// The expansion therefore:
//  1. rewrites every grouping set into a branch of a UNION ALL that keeps the
//     aggregates, folds GROUPING() to constants, NULL-pads inactive keys,
//     renames each entry to a synthetic column and appends one hidden column
//     per expression the window calls (and unresolvable ORDER BY terms)
//     consume;
//  2. wraps the union as a derived table whose select list re-projects the
//     original entries and evaluates the window calls over the hidden
//     columns.  ORDER BY and LIMIT move to the wrapper: they belong to the
//     ordered, post-window result.
StatusOr<std::shared_ptr<SelectStatement>> ExpandGroupingSetsWithWindows(
    // clang-tidy performance-unnecessary-value-param: kept by value on
    // purpose (cheap shared_ptr incref; see the snapshot note below).
    std::shared_ptr<SelectStatement>
        statement,  // NOLINT(performance-unnecessary-value-param)
    const std::vector<std::vector<Expression>>& pending_grouping_sets) {
  const std::string wrapper_alias = "$grouping_sets_window";
  const auto branch_column = [](size_t index) {
    return "$gsc" + std::to_string(index);
  };
  const auto hidden_column = [](size_t index) {
    return "$gsw" + std::to_string(index);
  };

  std::vector<const WindowFunctionCallExpression*> window_calls;
  for (const NamedExpression& item : statement->SelectList()) {
    CollectWindowCalls(item.expression, &window_calls);
  }
  for (const auto& term : statement->OrderBy()) {
    std::vector<const WindowFunctionCallExpression*> term_windows;
    CollectWindowCalls(term.expression, &term_windows);
    if (!term_windows.empty()) {
      return AstError<std::shared_ptr<SelectStatement>>(
          "window functions in ORDER BY with GROUPING SETS / ROLLUP / CUBE "
          "are not supported; reference the select-list alias instead");
    }
  }

  // Every expression a window call consumes (arguments, PARTITION BY, ORDER
  // BY, inner ORDER BY) is post-aggregation and must be materialized per
  // branch.  AGG(x WHERE p) OVER (...) mixes a pre-aggregation row filter
  // into that post-aggregation surface and stays unsupported here.
  std::vector<Expression> window_inputs;
  std::unordered_map<std::string, std::string> hidden_columns;
  const auto add_window_input = [&](const Expression& input) -> Status {
    if (!input) {
      return Status::kSuccess;
    }
    std::vector<const WindowFunctionCallExpression*> nested;
    CollectWindowCalls(input, &nested);
    if (!nested.empty()) {
      return AstStatus(
          "nested window functions with GROUPING SETS / ROLLUP / "
          "CUBE are not supported");
    }
    const std::string text = input->ToString();
    if (hidden_columns.contains(text)) {
      return Status::kSuccess;
    }
    hidden_columns.emplace(text, hidden_column(window_inputs.size()));
    window_inputs.push_back(input);
    return Status::kSuccess;
  };
  for (const WindowFunctionCallExpression* call : window_calls) {
    if (call->where_filter) {
      return AstError<std::shared_ptr<SelectStatement>>(
          "AGG(x WHERE p) OVER (...) with GROUPING SETS / ROLLUP / CUBE is "
          "not supported");
    }
    for (const Expression& arg : call->args) {
      RETURN_IF_FAIL(add_window_input(arg));
    }
    for (const Expression& partition : call->partition_by) {
      RETURN_IF_FAIL(add_window_input(partition));
    }
    for (const WindowOrderTerm& term : call->order_by) {
      RETURN_IF_FAIL(add_window_input(term.expression));
    }
    for (const WindowOrderTerm& term : call->inner_order_by) {
      RETURN_IF_FAIL(add_window_input(term.expression));
    }
  }

  // ORDER BY belongs to the wrapper.  Bare names that identify a select entry
  // (by alias, or by the entry's own bare column) rebind to that branch
  // column; ordinal terms pass through; anything else is materialized per
  // branch like a window input so it survives the union.  Window entries have
  // no branch column (their branch cell is a placeholder), so terms naming a
  // window alias stay unresolved and bind to the wrapper's own output.
  std::unordered_map<std::string, size_t> entry_by_name;
  entry_by_name.reserve(statement->SelectList().size());
  std::unordered_map<std::string, size_t> entry_by_text;
  entry_by_text.reserve(statement->SelectList().size());
  std::unordered_set<std::string> window_entry_names;
  window_entry_names.reserve(statement->SelectList().size());
  const std::vector<NamedExpression>& base_list = statement->SelectList();
  for (size_t j = 0; j < base_list.size(); ++j) {
    const NamedExpression& item = base_list[j];
    if (!item.name.empty()) {
      entry_by_name.emplace(Lower(item.name), j);
    } else if (item.expression &&
               item.expression->Type() == TypeTag::kColumnValue &&
               item.expression->AsColumnValue()
                   .GetColumnName()
                   .schema.empty()) {
      entry_by_name.emplace(
          Lower(item.expression->AsColumnValue().GetColumnName().name), j);
    }
    if (item.expression) {
      entry_by_text.emplace(item.expression->ToString(), j);
      std::vector<const WindowFunctionCallExpression*> windows;
      CollectWindowCalls(item.expression, &windows);
      if (!windows.empty() && !item.name.empty()) {
        window_entry_names.insert(Lower(item.name));
      }
    }
  }
  // Rebinds bare column references that name a select entry to that entry's
  // branch column.  Aggregate, window and subquery scopes are not descended.
  const std::function<Expression(const Expression&)> rebind_output_names =
      [&](const Expression& expression) -> Expression {
    if (!expression) {
      return expression;
    }
    if (expression->Type() == TypeTag::kColumnValue) {
      const ColumnName& column = expression->AsColumnValue().GetColumnName();
      if (column.schema.empty()) {
        const auto found = entry_by_name.find(Lower(column.name));
        if (found != entry_by_name.end()) {
          return ColumnValueExp(
              ColumnName(wrapper_alias, branch_column(found->second)));
        }
      }
      return expression;
    }
    switch (expression->Type()) {
      case TypeTag::kAggregateExp:
      case TypeTag::kWindowFunctionExp:
      case TypeTag::kQueryExp:
        return expression;
      default:
        break;
    }
    std::vector<Expression> children = ExpressionChildren(expression);
    bool changed = false;
    for (Expression& child : children) {
      Expression rebound = rebind_output_names(child);
      if (rebound->ToString() != child->ToString()) {
        child = std::move(rebound);
        changed = true;
      }
    }
    if (!changed) {
      return expression;
    }
    return WithExpressionChildren(expression, std::move(children));
  };
  std::vector<SelectStatement::OrderByTerm> wrapper_terms;
  wrapper_terms.reserve(statement->OrderBy().size());
  for (SelectStatement::OrderByTerm term : statement->OrderBy()) {
    if (term.expression && term.expression->Type() == TypeTag::kConstantValue) {
      // Ordinal terms resolve against the wrapper's select list, whose entry
      // order matches the original.
      wrapper_terms.push_back(std::move(term));
      continue;
    }
    if (term.expression && term.expression->Type() == TypeTag::kColumnValue &&
        term.expression->AsColumnValue().GetColumnName().schema.empty() &&
        window_entry_names.contains(
            Lower(term.expression->AsColumnValue().GetColumnName().name))) {
      // A bare window alias sorts the wrapper's own computed window column;
      // the engine's ORDER BY binding resolves it against the output.  The
      // branch-side column is a NULL placeholder and must not be used.
      wrapper_terms.push_back(std::move(term));
      continue;
    }
    // GROUPING describes a branch's active keys, not the NULL value in the
    // union output. Materialize before rebinding output columns; otherwise
    // GROUPING(wrapper.key) survives into the ordinary scalar evaluator.
    if (ContainsGroupingCall(term.expression)) {
      RETURN_IF_FAIL(add_window_input(term.expression));
      term.expression = ColumnValueExp(ColumnName(
          wrapper_alias, hidden_columns.at(term.expression->ToString())));
      wrapper_terms.push_back(std::move(term));
      continue;
    }
    Expression rebound = rebind_output_names(term.expression);
    const auto by_text = entry_by_text.find(rebound->ToString());
    if (by_text != entry_by_text.end()) {
      term.expression = ColumnValueExp(
          ColumnName(wrapper_alias, branch_column(by_text->second)));
    } else if (OnlyReferencesWrapperColumns(rebound, wrapper_alias)) {
      term.expression = std::move(rebound);
    } else {
      RETURN_IF_FAIL(add_window_input(rebound));
      term.expression = ColumnValueExp(
          ColumnName(wrapper_alias, hidden_columns.at(rebound->ToString())));
    }
    wrapper_terms.push_back(std::move(term));
  }

  // Reuse the grouping key fingerprints across all branches.
  const GroupingSetKeyTexts key_texts(pending_grouping_sets);

  const auto inactive_bare_key_aliases =
      [&](const GroupingSetBranchContext& context) {
        std::unordered_set<std::string> out;
        out.reserve(context.all_key_texts.size());
        for (const auto& set : pending_grouping_sets) {
          for (const Expression& key : set) {
            if (!key || key->Type() != TypeTag::kColumnValue) {
              continue;
            }
            const std::string& text = key_texts.TextOf(key);
            if (context.active_key_texts.contains(text)) {
              continue;
            }
            if (key->AsColumnValue().GetColumnName().schema.empty()) {
              out.insert(Lower(text));
            }
          }
        }
        return out;
      };

  // A snapshot, not a reference: the rewrite below mutates *statement while
  // still reading the original select list from `base`.
  const SelectStatement
      base =  // NOLINT(performance-unnecessary-copy-initialization)
      *statement;
  auto rewrite_window_branch =
      [&](SelectStatement& branch,
          const std::vector<Expression>& active) -> Status {
    const GroupingSetBranchContext context = key_texts.ForBranch(active);
    const std::unordered_set<std::string> inactive_aliases =
        inactive_bare_key_aliases(context);
    std::unordered_set<std::string> active_aliases;
    for (const Expression& key : active) {
      if (key && key->Type() == TypeTag::kColumnValue &&
          key->AsColumnValue().GetColumnName().schema.empty()) {
        active_aliases.insert(Lower(key_texts.TextOf(key)));
      }
    }

    std::vector<NamedExpression> rewritten_list;
    rewritten_list.reserve(base.SelectList().size() + window_inputs.size());
    std::vector<const WindowFunctionCallExpression*> windows_scratch;
    for (const NamedExpression& item : base.SelectList()) {
      const std::string entry_name = branch_column(rewritten_list.size());
      if (!item.expression) {
        rewritten_list.emplace_back(entry_name, item.expression);
        continue;
      }
      windows_scratch.clear();
      CollectWindowCalls(item.expression, &windows_scratch);
      if (!windows_scratch.empty()) {
        // The wrapper recomputes windows over the combined rows; the branch
        // keeps a placeholder so every branch shares the union width.
        rewritten_list.emplace_back(entry_name, ConstantValueExp(Value()));
        continue;
      }
      // `SELECT a AS k ... GROUP BY ROLLUP(k)`: an entry named after an
      // inactive bare-column key NULL-pads even though its expression (`a`)
      // differs from the key text (`k`).
      const std::string entry_text = item.expression->ToString();
      const bool entry_is_active =
          context.active_key_texts.contains(entry_text) ||
          (!item.name.empty() && active_aliases.contains(Lower(item.name)));
      const bool entry_aliases_inactive_key =
          !item.name.empty() && inactive_aliases.contains(Lower(item.name)) &&
          !entry_is_active;
      if (entry_aliases_inactive_key) {
        rewritten_list.emplace_back(entry_name, ConstantValueExp(Value()));
        continue;
      }
      if (entry_is_active) {
        rewritten_list.emplace_back(entry_name, item.expression);
        continue;
      }
      ASSIGN_OR_RETURN(Expression, rewritten,
                       (RewriteGroupingSetBranch(item.expression, context)));
      rewritten_list.emplace_back(entry_name, std::move(rewritten));
    }
    for (const Expression& input : window_inputs) {
      ASSIGN_OR_RETURN(Expression, rewritten,
                       (RewriteGroupingSetBranch(input, context)));
      rewritten_list.emplace_back(
          hidden_column(rewritten_list.size() - base.SelectList().size()),
          std::move(rewritten));
    }
    branch.SetSelectList(std::move(rewritten_list));
    if (branch.Having()) {
      ASSIGN_OR_RETURN(Expression, having,
                       (RewriteGroupingSetBranch(branch.Having(), context)));
      branch.SetHaving(std::move(having));
    }
    // The empty grouping set () aggregates the whole input into one row;
    // the plain-item path keys it on a constant for that shape.
    std::vector<Expression> group_keys = active;
    if (group_keys.empty()) {
      group_keys.push_back(ConstantValueExp(Value(int64_t{0})));
      branch.SetGroupAll(true);
    }
    branch.SetGroupBy(std::move(group_keys));
    branch.SetOrderBy({});
    return Status::kSuccess;
  };

  for (size_t i = 0; i < pending_grouping_sets.size(); ++i) {
    if (i == 0) {
      RETURN_IF_FAIL(
          rewrite_window_branch(*statement, pending_grouping_sets.front()));
      continue;
    }
    auto branch = std::make_shared<SelectStatement>(base);
    RETURN_IF_FAIL(rewrite_window_branch(*branch, pending_grouping_sets[i]));
    // ORDER BY / LIMIT / WITH TIES belong to the wrapper only.
    branch->SetOrderBy({});
    branch->SetLimit(std::nullopt);
    branch->SetOffset(0);
    branch->SetWithTies(false);
    // Same as the plain expansion: the owning statement keeps the WITH
    // declarations so the CTE bodies execute once, not once per grouping set.
    branch->ClearWithQueries();
    statement->AddSetOperation(SetOperationKind::kUnionAll, std::move(branch));
  }

  // Wrapper select list: non-window entries re-project their branch column;
  // window entries are rebuilt with every input rewired to a hidden column.
  std::vector<NamedExpression> wrapper_list;
  wrapper_list.reserve(base.SelectList().size());
  for (size_t j = 0; j < base.SelectList().size(); ++j) {
    const NamedExpression& item = base.SelectList()[j];
    std::string name = item.name;
    if (name.empty() && item.expression &&
        item.expression->Type() == TypeTag::kColumnValue) {
      // Unnamed bare-column entries keep their column as the output name.
      name = item.expression->AsColumnValue().GetColumnName().name;
    }
    std::vector<const WindowFunctionCallExpression*> windows;
    CollectWindowCalls(item.expression, &windows);
    if (windows.empty()) {
      wrapper_list.emplace_back(
          std::move(name),
          ColumnValueExp(ColumnName(wrapper_alias, branch_column(j))));
      continue;
    }
    ASSIGN_OR_RETURN(
        Expression, rewired,
        (RewireWindowInputs(item.expression, wrapper_alias, hidden_columns)));
    wrapper_list.emplace_back(std::move(name), std::move(rewired));
  }

  auto wrapper = std::make_shared<SelectStatement>();
  SelectSource source;
  source.query = statement;
  source.alias = wrapper_alias;
  source.join_type = JoinType::kCross;
  wrapper->SetSources({std::move(source)});
  wrapper->SetSelectList(std::move(wrapper_list));
  wrapper->SetOrderBy(std::move(wrapper_terms));
  wrapper->SetLimit(statement->HasLimit()
                        ? std::optional<size_t>(statement->Limit())
                        : std::nullopt);
  wrapper->SetOffset(statement->Offset());
  wrapper->SetWithTies(statement->WithTies());
  statement->SetLimit(std::nullopt);
  statement->SetOffset(0);
  statement->SetWithTies(false);
  return wrapper;
}

// The expanders replace the caller's whole SelectSource with the PIVOT /
// UNPIVOT subquery source. Everything that describes how this source joins
// to its siblings must survive that replacement, otherwise a PIVOT on the
// right operand of a JOIN silently turns the join into a cross product.
// NOLINTNEXTLINE(misc-use-anonymous-namespace): shared only within this TU.
static void CarryPivotJoinContext(const SelectSource& from, SelectSource* to) {
  to->join_type = from.join_type;
  to->join_condition = from.join_condition;
  to->unnest = from.unnest;
  to->offset_alias = from.offset_alias;
  to->is_lateral = from.is_lateral;
  to->from_nested_join = from.from_nested_join;
  to->using_columns = from.using_columns;
  // The TABLESAMPLE clause stays inside the pivot subquery source (which
  // keeps the original `base`). Copying it to the outer result would sample
  // the already-sampled rows a second time.
}

StatusOr<SelectSource> ExpandPivotSource(SelectSource base,
                                         const GoogleSqlAstNode& pivot) {
  // The parser has no catalog schema. Inferring no grouping keys for a base
  // table (or a derived *) silently turns PIVOT into one global aggregate.
  // Require an explicit derived projection until binding can expand the keys.
  if (!base.query || std::ranges::any_of(base.query->SelectList(),
                                         [](const NamedExpression& item) {
                                           return item.name.empty() ||
                                                  item.name == "*";
                                         })) {
    return AstError<SelectSource>(
        "PIVOT requires a subquery with explicit named columns");
  }
  const GoogleSqlAstNode* expr_list = pivot.Child("PivotExpressionList");
  const GoogleSqlAstNode* for_col = pivot.Child("PathExpression");
  const GoogleSqlAstNode* value_list = pivot.Child("PivotValueList");
  if (expr_list == nullptr || for_col == nullptr || value_list == nullptr) {
    return AstError<SelectSource>("GoogleSQL AST: malformed PivotClause");
  }
  ASSIGN_OR_RETURN(std::string, hv155978_0, (Path(*for_col)));
  const std::string pivot_col_name = std::move(hv155978_0);

  struct PivotAggInfo {
    std::string agg_alias;
    std::string func_name;
    const GoogleSqlAstNode* arg_node{nullptr};
    bool distinct{false};
  };
  std::vector<PivotAggInfo> aggs;
  aggs.reserve(expr_list->Children("PivotExpression").size());
  for (const GoogleSqlAstNode* pe : expr_list->Children("PivotExpression")) {
    PivotAggInfo info;
    ASSIGN_OR_RETURN(std::string, hv156297_0, (Alias(*pe)));
    info.agg_alias = std::move(hv156297_0);
    const GoogleSqlAstNode* fn_call = pe->Child("FunctionCall");
    if (fn_call == nullptr) {
      for (const auto& c : pe->children) {
        if (c->kind != "Alias" && c->kind != "Location") {
          fn_call = c.get();
          break;
        }
      }
    }
    if (fn_call != nullptr) {
      // `COUNT(DISTINCT x)` carries distinct=true in the AST node detail;
      // dropping it would count duplicate inputs and produce wrong pivots.
      info.distinct =
          fn_call->detail.find("distinct=true") != std::string::npos;
      if (const GoogleSqlAstNode* fn_path = fn_call->Child("PathExpression")) {
        ASSIGN_OR_RETURN(std::string, hv156707_0, (Path(*fn_path)));
        info.func_name = std::move(hv156707_0);
      }
      for (const auto& c : fn_call->children) {
        if (c->kind != "PathExpression" && c->kind != "Alias" &&
            c->kind != "Location") {
          info.arg_node = c.get();
          break;
        }
      }
      if (info.arg_node == nullptr) {
        const auto paths = fn_call->Children("PathExpression");
        if (paths.size() >= 2) {
          info.arg_node = paths[1];
        }
      }
    }
    aggs.push_back(info);
  }

  std::vector<NamedExpression> projections;
  projections.reserve(base.query->SelectList().size());
  std::unordered_set<std::string> agg_column_names;
  agg_column_names.reserve(aggs.size());
  for (const auto& agg : aggs) {
    // Only a plain column-reference aggregate argument is an implicit GROUP BY
    // candidate. COUNT(1) / COUNTIF(p) / MAX(CASE ...) etc. are expressions;
    // calling Path() on them fails with "empty path expression".
    if (agg.arg_node != nullptr && agg.arg_node->kind == "PathExpression") {
      ASSIGN_OR_RETURN(std::string, hv157400_0, (Path(*agg.arg_node)));
      agg_column_names.insert(Lower(std::move(hv157400_0)));
    }
  }

  std::vector<Expression> group_by_exprs;
  group_by_exprs.reserve(base.query->SelectList().size());
  if (base.query) {
    for (const NamedExpression& named : base.query->SelectList()) {
      if (Lower(named.name) != Lower(pivot_col_name) &&
          !agg_column_names.contains(Lower(named.name))) {
        projections.emplace_back(named.name,
                                 ColumnValueExp(ColumnName(named.name)));
        group_by_exprs.push_back(ColumnValueExp(ColumnName(named.name)));
      }
    }
  }

  // PIVOT output names must be unique (GoogleSQL rejects duplicates). Track
  // every projection name, including the implicit GROUP BY ones, so a repeated
  // IN-list alias cannot silently produce two same-named output columns.
  std::unordered_set<std::string> pivot_output_names;
  for (const auto& named : projections) {
    pivot_output_names.insert(Lower(named.name));
  }
  for (const GoogleSqlAstNode* pv : value_list->Children("PivotValue")) {
    const GoogleSqlAstNode* val_node = nullptr;
    for (const auto& c : pv->children) {
      if (c->kind != "Alias" && c->kind != "Location") {
        val_node = c.get();
        break;
      }
    }
    if (val_node == nullptr) {
      continue;
    }
    ASSIGN_OR_RETURN(Expression, hv158229_0, (VisitExpression(*val_node)));
    Expression val_expr = std::move(hv158229_0);
    ASSIGN_OR_RETURN(std::string, hv158283_0, (Alias(*pv)));
    std::string val_alias = std::move(hv158283_0);
    if (val_alias.empty()) {
      if (val_node->kind == "StringLiteral") {
        ASSIGN_OR_RETURN(std::string, decoded_alias, (DecodeString(*val_node)));
        val_alias = std::move(decoded_alias);
      }
      if (val_alias.empty()) {
        val_alias = val_node->detail;
      }
    }

    for (const auto& agg : aggs) {
      std::string col_name;
      if (agg.agg_alias.empty()) {
        col_name = val_alias;
      } else if (val_alias.empty()) {
        col_name = agg.agg_alias;
      } else {
        col_name = agg.agg_alias + "_" + val_alias;
      }
      if (!pivot_output_names.insert(Lower(col_name)).second) {
        return AstError<SelectSource>(
            "GoogleSQL AST: duplicate PIVOT output column name: " + col_name);
      }

      // A NULL in the PIVOT IN list matches rows whose pivot column is NULL,
      // which plain `=` can never do (three-valued logic). Use null-safe
      // equality for that value, matching GoogleSQL PIVOT semantics.
      const bool null_pivot_value =
          val_expr && val_expr->Type() == TypeTag::kConstantValue &&
          val_expr->AsConstantValue().GetValue().IsNull();
      Expression condition = BinaryExpressionExp(
          ColumnValueExp(ColumnName(pivot_col_name)),
          null_pivot_value ? BinaryOperation::kIsNotDistinctFrom
                           : BinaryOperation::kEquals,
          val_expr);
      Expression inner_arg;
      if ((agg.arg_node != nullptr) && agg.arg_node->kind != "Star") {
        ASSIGN_OR_RETURN(Expression, hv159410_0,
                         (VisitExpression(*agg.arg_node)));
        inner_arg = std::move(hv159410_0);
      } else {
        inner_arg = ConstantValueExp(Value(1));
      }
      std::vector<std::pair<Expression, Expression>> when_clauses;
      when_clauses.emplace_back(std::move(condition), std::move(inner_arg));
      Expression case_expr =
          CaseExpressionExp(std::move(when_clauses), ConstantValueExp(Value()));

      const std::string lower_fn = Lower(agg.func_name);
      // Each PIVOT aggregate becomes AGG(CASE WHEN piv = v THEN arg END);
      // that rewrite is exact for aggregates that ignore NULL inputs. Any
      // other name must fail loudly: defaulting to SUM silently computed a
      // different aggregate (BIT_AND(mask) returned SUM(mask)).
      AggregationType agg_type = AggregationType::kSum;
      if (lower_fn == "sum") {
        agg_type = AggregationType::kSum;
      } else if (lower_fn == "count") {
        agg_type = AggregationType::kCount;
      } else if (lower_fn == "avg") {
        agg_type = AggregationType::kAvg;
      } else if (lower_fn == "min") {
        agg_type = AggregationType::kMin;
      } else if (lower_fn == "max") {
        agg_type = AggregationType::kMax;
      } else if (lower_fn == "bit_and") {
        agg_type = AggregationType::kBitAnd;
      } else if (lower_fn == "bit_or") {
        agg_type = AggregationType::kBitOr;
      } else if (lower_fn == "bit_xor") {
        agg_type = AggregationType::kBitXor;
      } else if (lower_fn == "logical_and") {
        agg_type = AggregationType::kLogicalAnd;
      } else if (lower_fn == "logical_or") {
        agg_type = AggregationType::kLogicalOr;
      } else {
        return AstError<SelectSource>(
            "GoogleSQL AST: unsupported aggregate in PIVOT: " + agg.func_name);
      }

      Expression agg_expression =
          AggregateExpressionExp(agg_type, std::move(case_expr), agg.distinct);
      projections.emplace_back(col_name, std::move(agg_expression));
    }
  }

  auto pivot_subquery = std::make_shared<SelectStatement>();
  pivot_subquery->SetSelectList(std::move(projections));
  std::string saved_alias = base.alias;
  const SelectSource saved_join_context =
      base;  // base is moved into the subquery
  pivot_subquery->SetSources({std::move(base)});
  if (!group_by_exprs.empty()) {
    pivot_subquery->SetGroupBy(std::move(group_by_exprs));
  } else {
    std::vector<Expression> inferred;
    inferred.reserve(pivot_subquery->SelectList().size());
    for (const NamedExpression& named : pivot_subquery->SelectList()) {
      if (named.expression && !ContainsAggregate(named.expression)) {
        inferred.push_back(named.expression);
      }
    }
    if (!inferred.empty()) {
      pivot_subquery->SetGroupBy(std::move(inferred));
    }
  }
  pivot_subquery->MarkComplex();

  ASSIGN_OR_RETURN(std::string, pivot_alias, (Alias(pivot)));
  SelectSource result;
  CarryPivotJoinContext(saved_join_context, &result);
  result.query = std::move(pivot_subquery);
  result.alias = !pivot_alias.empty()
                     ? std::move(pivot_alias)
                     : (saved_alias.empty() ? "pivot_table" : saved_alias);
  return result;
}

StatusOr<SelectSource> ExpandUnpivotSource(const SelectSource& base,
                                           const GoogleSqlAstNode& unpivot) {
  const GoogleSqlAstNode* val_cols = unpivot.Child("ExpressionList");
  const GoogleSqlAstNode* name_col_node = unpivot.Child("PathExpression");
  const GoogleSqlAstNode* in_items = unpivot.Child("UnpivotInItemList");
  if (val_cols == nullptr || name_col_node == nullptr || in_items == nullptr) {
    return AstError<SelectSource>("GoogleSQL AST: malformed UnpivotClause");
  }
  // Only the single-value-column shape is implemented below. Reading just
  // children[0] of a multi-column list would silently drop the other value
  // columns and return wrong rows, so reject that shape explicitly.
  if (val_cols->children.size() > 1) {
    return AstError<SelectSource>(
        "GoogleSQL AST: multi-column UNPIVOT value list is not supported");
  }
  std::string val_col_name = "val";
  if (!val_cols->children.empty()) {
    ASSIGN_OR_RETURN(std::string, hv161845_0, (Path(*val_cols->children[0])));
    val_col_name = std::move(hv161845_0);
  }
  ASSIGN_OR_RETURN(std::string, hv161898_0, (Path(*name_col_node)));
  std::string name_col_name = std::move(hv161898_0);
  const bool include_nulls =
      unpivot.detail.find("INCLUDE NULLS") != std::string::npos;

  std::shared_ptr<SelectStatement> root_branch;
  std::string saved_alias = base.alias;

  for (const GoogleSqlAstNode* item : in_items->Children("UnpivotInItem")) {
    const GoogleSqlAstNode* in_expr_list = item->Child("ExpressionList");
    if (in_expr_list == nullptr || in_expr_list->children.empty()) {
      return AstError<SelectSource>("GoogleSQL AST: empty UNPIVOT IN item");
    }
    if (in_expr_list->children.size() > 1) {
      return AstError<SelectSource>(
          "GoogleSQL AST: multi-column UNPIVOT IN tuple is not supported");
    }
    ASSIGN_OR_RETURN(std::string, hv162376_0,
                     (Path(*in_expr_list->children[0])));
    std::string in_col_name = std::move(hv162376_0);
    std::string in_label = in_col_name;
    if (const GoogleSqlAstNode* label_node =
            item->Child("UnpivotInItemLabel")) {
      if (const GoogleSqlAstNode* str_node =
              label_node->Child("StringLiteral")) {
        ASSIGN_OR_RETURN(std::string, decoded_label, (DecodeString(*str_node)));
        in_label = std::move(decoded_label);
      } else if (!label_node->children.empty()) {
        in_label = label_node->children[0]->detail;
      }
    }

    std::vector<NamedExpression> branch_select;
    branch_select.reserve(
        (base.query != nullptr ? base.query->SelectList().size() : 1) + 2);
    // UNPIVOT converts the IN columns into value/name columns; leaving `*` in
    // the branch would keep the original IN columns as duplicate output.
    // Expand the base select list explicitly, skipping every IN source column.
    std::unordered_set<std::string> in_columns;
    in_columns.reserve(in_items->Children("UnpivotInItem").size());
    std::vector<std::string> except_cols;
    except_cols.reserve(in_items->Children("UnpivotInItem").size());
    for (const GoogleSqlAstNode* other : in_items->Children("UnpivotInItem")) {
      if (const GoogleSqlAstNode* list = other->Child("ExpressionList")) {
        if (!list->children.empty()) {
          auto path = Path(*list->children[0]);
          if (path.HasValue()) {
            if (in_columns.insert(Lower(path.Value())).second) {
              except_cols.push_back(path.Value());
            }
          }
        }
      }
    }
    if (base.query != nullptr) {
      for (const NamedExpression& named : base.query->SelectList()) {
        if (named.expression &&
            named.expression->Type() == TypeTag::kColumnValue &&
            named.expression->AsColumnValue().GetColumnName().name != "*") {
          const std::string col =
              Lower(named.name.empty()
                        ? named.expression->AsColumnValue().GetColumnName().name
                        : named.name);
          if (in_columns.contains(col)) {
            continue;  // NOLINT(readability-braces-around-statements)
          }
          branch_select.emplace_back(
              named.name,
              ColumnValueExp(ColumnName(
                  named.name.empty()
                      ? named.expression->AsColumnValue().GetColumnName().name
                      : named.name)));
          continue;
        }
        if (!named.name.empty() && in_columns.contains(Lower(named.name))) {
          continue;
        }
        if (!named.name.empty()) {
          branch_select.emplace_back(named.name,
                                     ColumnValueExp(ColumnName(named.name)));
        } else {
          NamedExpression star_item("", ColumnValueExp(ColumnName("*")));
          if (!except_cols.empty()) {
            auto mods = std::make_shared<StarModifiers>();
            mods->except_columns = except_cols;
            star_item.star_modifiers = std::move(mods);
          }
          branch_select.push_back(std::move(star_item));
        }
      }
    } else {
      NamedExpression star_item("", ColumnValueExp(ColumnName("*")));
      if (!except_cols.empty()) {
        auto mods = std::make_shared<StarModifiers>();
        mods->except_columns = except_cols;
        star_item.star_modifiers = std::move(mods);
      }
      branch_select.push_back(std::move(star_item));
    }
    branch_select.emplace_back(val_col_name,
                               ColumnValueExp(ColumnName(in_col_name)));
    branch_select.emplace_back(name_col_name,
                               ConstantValueExp(Value(std::string(in_label))));

    auto branch = std::make_shared<SelectStatement>();
    branch->SetSelectList(std::move(branch_select));
    branch->SetSources({base});
    if (!include_nulls) {
      branch->SetWhereClause(UnaryExpressionExp(
          ColumnValueExp(ColumnName(in_col_name)), UnaryOperation::kIsNotNull));
    }
    branch->MarkComplex();

    if (!root_branch) {
      root_branch = branch;
    } else {
      root_branch->AddUnionAll(branch);
    }
  }

  if (root_branch == nullptr) {
    return AstError<SelectSource>("GoogleSQL AST: empty UNPIVOT IN list");
  }
  SelectSource result;
  CarryPivotJoinContext(base, &result);
  result.query = std::move(root_branch);
  result.alias = saved_alias.empty() ? "unpivot_table" : saved_alias;
  return result;
}

namespace {

struct ColumnTypeInfo {
  ValueType type{ValueType::kNull};
  bool is_unsigned{false};
  bool is_bool{false};
  uint8_t integer_bits{64};
  bool is_interval{false};
  TextDomain text_domain{TextDomain::kUnspecified};
  DeclaredNumericKind numeric_kind{DeclaredNumericKind::kNone};
  uint64_t max_length{0};
  uint16_t vector_dimension{0};
  uint8_t numeric_precision{0};
  uint8_t numeric_scale{Column::kUnspecifiedNumericScale};
};

Status ParseColumnTypeParameters(const GoogleSqlAstNode& type_params,
                                 const std::string& type,
                                 ColumnTypeInfo* info) {
  std::vector<const GoogleSqlAstNode*> params;
  params.reserve(type_params.children.size());
  for (const auto& child : type_params.children) {
    if (child->kind != "Location") {
      params.push_back(child.get());
    }
  }
  if (type == "string" || type == "varchar" || type == "char" ||
      type == "bytes") {
    if (params.size() != 1) {
      return AstStatus("GoogleSQL AST: " + type +
                       " accepts exactly 1 length parameter");
    }
    const GoogleSqlAstNode& p = *params[0];
    if (p.kind == "MaxLiteral") {
      info->max_length = 0;
      return Status::kSuccess;
    }
    if (p.kind == "Identifier") {
      ASSIGN_OR_RETURN(std::string, ident, (Identifier(p)));
      if (Lower(ident) == "max") {
        info->max_length = 0;
        return Status::kSuccess;
      }
      return AstStatus("GoogleSQL AST: invalid length parameter for " + type +
                       ": " + ident);
    }
    if (p.kind == "IntLiteral") {
      ASSIGN_OR_RETURN(int64_t, len, (ParseIntLiteral(p)));
      if (len <= 0) {
        return AstStatus("GoogleSQL AST: " + type +
                         " length parameter must be positive");
      }
      info->max_length = static_cast<uint64_t>(len);
      return Status::kSuccess;
    }
    return AstStatus("GoogleSQL AST: invalid length parameter for " + type);
  }
  if (type == "vector") {
    if (params.size() != 1 || params[0]->kind != "IntLiteral") {
      return AstStatus(
          "GoogleSQL AST: vector requires a single integer dimension "
          "VECTOR(n)");
    }
    ASSIGN_OR_RETURN(int64_t, dim, (ParseIntLiteral(*params[0])));
    if (dim < 1 || std::cmp_greater(dim, kMaxVectorDimension)) {
      return AstStatus("GoogleSQL AST: vector dimension out of range (1.." +
                       std::to_string(kMaxVectorDimension) + ")");
    }
    info->vector_dimension = static_cast<uint16_t>(dim);
    return Status::kSuccess;
  }
  if (type == "numeric" || type == "decimal" || type == "bignumeric" ||
      type == "bigdecimal") {
    const bool is_big = (type == "bignumeric" || type == "bigdecimal");
    if (params.empty() || params.size() > 2) {
      return AstStatus("GoogleSQL AST: " + type +
                       " accepts 1 or 2 type parameters");
    }
    const int64_t max_p = is_big ? 76 : 38;
    const int64_t max_s = is_big ? 38 : 9;
    bool p_is_max = false;
    int64_t p_val = 0;
    if (params[0]->kind == "MaxLiteral") {
      if (is_big) {
        p_is_max = true;
      } else {
        return AstStatus("GoogleSQL AST: invalid precision parameter for " +
                         type + ": MAX");
      }
    } else if (params[0]->kind == "Identifier") {
      ASSIGN_OR_RETURN(std::string, ident, (Identifier(*params[0])));
      if (is_big && Lower(ident) == "max") {
        p_is_max = true;
      } else {
        return AstStatus("GoogleSQL AST: invalid precision parameter for " +
                         type + ": " + ident);
      }
    } else if (params[0]->kind == "IntLiteral") {
      ASSIGN_OR_RETURN(int64_t, parsed_p, (ParseIntLiteral(*params[0])));
      if (parsed_p < 1 || parsed_p > max_p) {
        return AstStatus("GoogleSQL AST: " + type +
                         " precision out of range (1.." +
                         std::to_string(max_p) + ")");
      }
      p_val = parsed_p;
    } else {
      return AstStatus("GoogleSQL AST: invalid precision parameter for " +
                       type);
    }
    int64_t s_val = 0;
    if (params.size() == 2) {
      if (params[1]->kind != "IntLiteral") {
        return AstStatus("GoogleSQL AST: invalid scale parameter for " + type);
      }
      ASSIGN_OR_RETURN(int64_t, parsed_s, (ParseIntLiteral(*params[1])));
      if (parsed_s < 0 || parsed_s > max_s) {
        return AstStatus("GoogleSQL AST: " + type + " scale out of range (0.." +
                         std::to_string(max_s) + ")");
      }
      s_val = parsed_s;
    }
    if (!p_is_max && s_val > p_val) {
      return AstStatus("GoogleSQL AST: " + type +
                       " scale cannot exceed precision");
    }
    info->numeric_precision = p_is_max ? 0 : static_cast<uint8_t>(p_val);
    info->numeric_scale = static_cast<uint8_t>(s_val);
    return Status::kSuccess;
  }
  return AstStatus("GoogleSQL AST: type " + type +
                   " does not accept type parameters");
}

StatusOr<ColumnTypeInfo> ColumnType(const GoogleSqlAstNode& definition) {
  const GoogleSqlAstNode* schema = definition.Child("SimpleColumnSchema");
  if (schema == nullptr) {
    if (definition.Child("ArrayColumnSchema") != nullptr) {
      return ColumnTypeInfo{.type = ValueType::kArray, .is_unsigned = false};
    }
  }
  const GoogleSqlAstNode* path =
      schema != nullptr ? schema->Child("PathExpression") : nullptr;
  if (path == nullptr) {
    return AstError<ColumnTypeInfo>("GoogleSQL AST: column type missing");
  }
  ASSIGN_OR_RETURN(std::string, hv212301_0, (Path(*path)));
  // Proto / user-defined type names arrive as backticked dotted paths
  // (`googlesql_test.Proto3KitchenSink`) or PROTO<...> wrappers; they store
  // through the VARCHAR channel carrying their TEXT-format payload.
  std::string raw_type = std::move(hv212301_0);
  std::string cleaned;
  for (const char c : raw_type) {
    if (c != '`') {
      cleaned.push_back(c);
    }
  }
  const std::string lower = Lower(std::move(cleaned));
  if (lower.starts_with("proto<") || lower.find('.') != std::string::npos) {
    return ColumnTypeInfo{.type = ValueType::kVarChar, .is_unsigned = false};
  }
  const std::string& type = lower;
  ColumnTypeInfo info;
  // Narrow integer spellings share the INT64 storage but keep their declared
  // width: assignments outside the range are rejected (never truncated),
  // matching CAST(x AS INT8) and friends.
  if (type == "bool" || type == "boolean") {
    info = ColumnTypeInfo{.type = ValueType::kInt64,
                          .is_unsigned = false,
                          .is_bool = true,
                          .integer_bits = 64};
  } else if (type == "int" || type == "int64" || type == "integer" ||
             type == "bigint" || type == "int32" || type == "int16" ||
             type == "int8") {
    info = ColumnTypeInfo{
        .type = ValueType::kInt64,
        .is_unsigned = false,
        .integer_bits = static_cast<uint8_t>(type == "int8"    ? 8
                                             : type == "int16" ? 16
                                             : type == "int32" ? 32
                                                               : 64)};
  } else if (type == "uint" || type == "uint64" || type == "uint32" ||
             type == "uint16" || type == "uint8") {
    info = ColumnTypeInfo{
        .type = ValueType::kInt64,
        .is_unsigned = true,
        .integer_bits = static_cast<uint8_t>(type == "uint8"    ? 8
                                             : type == "uint16" ? 16
                                             : type == "uint32" ? 32
                                                                : 64)};
  } else if (type == "float" || type == "float32" || type == "real") {
    info = ColumnTypeInfo{.type = ValueType::kDouble,
                          .numeric_kind = DeclaredNumericKind::kFloat32};
  } else if (type == "numeric" || type == "decimal") {
    info = ColumnTypeInfo{.type = ValueType::kNumeric,
                          .numeric_kind = DeclaredNumericKind::kNumeric};
  } else if (type == "bignumeric" || type == "bigdecimal") {
    info = ColumnTypeInfo{.type = ValueType::kNumeric,
                          .numeric_kind = DeclaredNumericKind::kBigNumeric};
  } else if (type == "double" || type == "float64") {
    info = ColumnTypeInfo{.type = ValueType::kDouble, .is_unsigned = false};
  } else if (type == "date") {
    info = ColumnTypeInfo{.type = ValueType::kDate, .is_unsigned = false};
  } else if (type == "interval") {
    info = ColumnTypeInfo{.type = ValueType::kVarChar, .is_interval = true};
  } else if (type == "string" || type == "varchar" || type == "char") {
    info = ColumnTypeInfo{.type = ValueType::kVarChar,
                          .text_domain = TextDomain::kString};
  } else if (type == "timestamp") {
    info = ColumnTypeInfo{.type = ValueType::kVarChar,
                          .text_domain = TextDomain::kTimestamp};
  } else if (type == "bytes" || type == "vector") {
    info = ColumnTypeInfo{.type = ValueType::kBytes, .is_unsigned = false};
  } else if (type == "datetime" || type == "time" || type == "json") {
    info = ColumnTypeInfo{.type = ValueType::kVarChar, .is_unsigned = false};
  } else if (type == "array" || type.starts_with("array<")) {
    info = ColumnTypeInfo{.type = ValueType::kArray, .is_unsigned = false};
  } else {
    return AstError<ColumnTypeInfo>("GoogleSQL AST: unsupported column type " +
                                    type);
  }
  if (const GoogleSqlAstNode* type_params = schema->Child("TypeParameterList");
      type_params != nullptr) {
    RETURN_IF_FAIL(ParseColumnTypeParameters(*type_params, type, &info));
  }
  if (type == "vector" && info.vector_dimension == 0) {
    return AstError<ColumnTypeInfo>(
        "GoogleSQL AST: VECTOR column type requires a dimension parameter "
        "VECTOR(n)");
  }
  return info;
}

// Parses a referential action ("NO ACTION" only) out of a ForeignKeyActions
// detail string such as "ON UPDATE NO ACTION ON DELETE NO ACTION".
// Anything stronger (CASCADE / SET NULL / SET DEFAULT) is rejected so
// unsupported semantics never silently degrade to NO ACTION.
StatusOr<ForeignKeyDef::Action> ParseForeignKeyAction(
    const GoogleSqlAstNode& reference, std::string_view clause) {
  const GoogleSqlAstNode* actions = reference.Child("ForeignKeyActions");
  if (actions == nullptr) {
    return ForeignKeyDef::Action::kNoAction;
  }
  std::string detail = actions->detail;
  for (char& c : detail) {
    c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
  }
  const std::string marker = std::string(clause) + " ";
  const size_t pos = detail.find(marker);
  if (pos == std::string::npos) {
    return ForeignKeyDef::Action::kNoAction;
  }
  const std::string rest = detail.substr(pos + marker.size());
  if (rest.starts_with("NO ACTION")) {
    return ForeignKeyDef::Action::kNoAction;
  }
  return AstError<ForeignKeyDef::Action>(
      "GoogleSQL AST: only NO ACTION referential actions are supported");
}

// Fills a ForeignKeyDef from a ForeignKeyReference node (parent table,
// parent columns, MATCH mode, actions).  `child_columns` come from the
// enclosing table-level ForeignKey node or the single column definition.
StatusOr<ForeignKeyDef> VisitForeignKeyReference(
    const GoogleSqlAstNode& reference, std::vector<std::string> child_columns) {
  if (child_columns.empty()) {
    return AstError<ForeignKeyDef>("GoogleSQL AST: bad FOREIGN KEY");
  }
  const std::string& match = reference.detail;
  if (!match.empty() && match.find("MATCH SIMPLE") == std::string::npos) {
    return AstError<ForeignKeyDef>(
        "GoogleSQL AST: only MATCH SIMPLE foreign keys are supported");
  }
  const GoogleSqlAstNode* parent = reference.Child("PathExpression");
  const GoogleSqlAstNode* columns = reference.Child("ColumnList");
  if (parent == nullptr || columns == nullptr) {
    return AstError<ForeignKeyDef>("GoogleSQL AST: bad FOREIGN KEY");
  }
  ASSIGN_OR_RETURN(std::string, h_parent, (Path(*parent)));
  std::vector<std::string> parent_columns;
  for (const GoogleSqlAstNode* id : columns->Children("Identifier")) {
    ASSIGN_OR_RETURN(std::string, h_col, (Identifier(*id)));
    parent_columns.push_back(std::move(h_col));
  }
  if (parent_columns.size() != child_columns.size()) {
    return AstError<ForeignKeyDef>(
        "GoogleSQL AST: FOREIGN KEY column count mismatch");
  }
  ASSIGN_OR_RETURN(ForeignKeyDef::Action, h_on_delete,
                   (ParseForeignKeyAction(reference, "ON DELETE")));
  ASSIGN_OR_RETURN(ForeignKeyDef::Action, h_on_update,
                   (ParseForeignKeyAction(reference, "ON UPDATE")));
  ForeignKeyDef def;
  def.child_columns = std::move(child_columns);
  def.parent_table = std::move(h_parent);
  def.parent_columns = std::move(parent_columns);
  def.on_delete = h_on_delete;
  def.on_update = h_on_update;
  return def;
}

// Validates `CREATE TABLE ... OPTIONS (engine=...)` (the frontend rewrites
// `ENGINE=`/`USING` into this shape) and transcribes the normalized engine
// name into the statement (P557/596: it used to be checked and dropped, so
// `CREATE TABLE ... ENGINE=LSTABLE` silently produced the same table as the
// unlabeled DDL).  Returns the lower-cased engine name, or "" when no
// engine option was given.
StatusOr<std::string> ValidateCreateTableOptions(const GoogleSqlAstNode& root) {
  const GoogleSqlAstNode* options = root.Child("OptionsList");
  if (options == nullptr) {
    return std::string();
  }
  std::string engine;
  for (const GoogleSqlAstNode* entry : options->Children("OptionsEntry")) {
    const GoogleSqlAstNode* name_node = entry->Child("Identifier");
    if (name_node == nullptr) {
      return AstStatus("GoogleSQL AST: bad CREATE TABLE option");
    }
    ASSIGN_OR_RETURN(std::string, key, (Identifier(*name_node)));
    std::string lower_key = key;
    for (char& c : lower_key) {
      c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
    if (lower_key != "engine" && lower_key != "storage_engine") {
      return AstStatus("GoogleSQL AST: unsupported CREATE TABLE option " + key);
    }
    std::string engine_str;
    for (const auto& child : entry->children) {
      if (child.get() == name_node) {
        continue;
      }
      if (child->kind == "PathExpression") {
        ASSIGN_OR_RETURN(std::string, parsed_path, (Path(*child)));
        engine_str = std::move(parsed_path);
        break;
      }
      if (child->kind == "Identifier") {
        ASSIGN_OR_RETURN(std::string, parsed_id, (Identifier(*child)));
        engine_str = std::move(parsed_id);
        break;
      }
      ASSIGN_OR_RETURN(Expression, expr, (VisitExpression(*child)));
      if (!expr) {
        return AstStatus(
            "GoogleSQL AST: unsupported CREATE TABLE engine option expression");
      }
      StatusOr<Value> val = expr->TryEvaluate(Row(), Schema());
      if (!val.HasValue() || val.Value().type != ValueType::kVarChar) {
        return AstStatus(
            "GoogleSQL AST: CREATE TABLE engine option must be a string");
      }
      engine_str = std::string(val.Value().value.varchar_value);
      break;
    }
    for (char& c : engine_str) {
      c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
    if (engine_str != "lstable" && engine_str != "lst" && engine_str != "pax" &&
        engine_str != "columnar" && engine_str != "default") {
      return AstStatus("GoogleSQL AST: unknown storage engine " + engine_str);
    }
    if (!engine.empty() && engine != engine_str) {
      std::string message =
          "GoogleSQL AST: conflicting CREATE TABLE engine options (";
      message += engine;
      message += " vs ";
      message += engine_str;
      message += ')';
      return AstStatus(std::move(message));
    }
    engine = std::move(engine_str);
  }
  return engine;
}

}  // namespace

StatusOr<std::unique_ptr<Statement>> VisitCreate(const GoogleSqlAstNode& root) {
  const GoogleSqlAstNode* path = root.Child("PathExpression");
  if (path == nullptr) {
    return AstError<std::unique_ptr<Statement>>("GoogleSQL AST: bad CREATE");
  }
  // The pinned parser emits "is_if_not_exists" / "is_or_replace" / "is_temp"
  // in the CreateStatement detail (same convention as CREATE VIEW).
  const bool if_not_exists =
      root.detail.find("is_if_not_exists") != std::string::npos;
  const bool or_replace =
      root.detail.find("is_or_replace") != std::string::npos;
  const bool is_temp = root.detail.find("is_temp") != std::string::npos;
  if (if_not_exists && or_replace) {
    return AstError<std::unique_ptr<Statement>>(
        "CREATE TABLE cannot combine IF NOT EXISTS with OR REPLACE");
  }
  ASSIGN_OR_RETURN(std::string, create_engine,
                   (ValidateCreateTableOptions(root)));
  const GoogleSqlAstNode* elements = root.Child("TableElementList");
  const GoogleSqlAstNode* query = root.Child("Query");
  if (elements != nullptr) {
    // Fail loudly on table constraints we cannot enforce. Skipping a CHECK or
    // UNIQUE element would create a table that silently accepts rows the DDL
    // forbids; the rest of this visitor rejects unsupported DDL the same way
    // (multi-column FOREIGN KEY, DELETE ... USING, ...). Only the three
    // element kinds handled below may pass.
    for (const std::unique_ptr<GoogleSqlAstNode>& owned_element :
         elements->children) {
      const GoogleSqlAstNode* element = owned_element.get();
      if (element->kind == "ColumnDefinition" ||
          element->kind == "PrimaryKey" || element->kind == "ForeignKey") {
        continue;
      }
      return AstError<std::unique_ptr<Statement>>(
          "GoogleSQL AST: CREATE TABLE " + element->kind + " is not supported");
    }
    std::vector<Column> columns;
    std::vector<ForeignKeyDef> foreign_keys;
    bool has_primary_key = false;
    for (const GoogleSqlAstNode* definition :
         elements->Children("ColumnDefinition")) {
      const GoogleSqlAstNode* name = definition->Child("Identifier");
      if (name == nullptr) {
        return AstError<std::unique_ptr<Statement>>(
            "GoogleSQL AST: unnamed column");
      }
      ASSIGN_OR_RETURN(ColumnTypeInfo, col_info, (ColumnType(*definition)));
      ASSIGN_OR_RETURN(std::string, col_name, (Identifier(*name)));
      // Column DEFAULT clause: the pinned parser emits the default
      // expression as a direct SimpleColumnSchema child next to the type
      // path and the attribute list.  GoogleSQL requires constant literals
      // here, so the expression must evaluate without a row.
      std::optional<Value> column_default;
      std::optional<Collation> column_collation;
      bool saw_column_default = false;
      const GoogleSqlAstNode* column_schema =
          definition->Child("SimpleColumnSchema");
      if (column_schema == nullptr) {
        // ARRAY columns carry their DEFAULT under ArrayColumnSchema.
        column_schema = definition->Child("ArrayColumnSchema");
      }
      if (column_schema != nullptr) {
        for (const auto& child : column_schema->children) {
          const std::string& kind = child->kind;
          // The type path, its parameter list (VARCHAR(10)), and the
          // attribute list are structural children; anything else is the
          // DEFAULT expression.
          // An ARRAY/STRUCT column schema nests its element type as a
          // child *ColumnSchema node; that is the type, not a DEFAULT.
          if (kind == "PathExpression" || kind == "TypeParameterList" ||
              kind == "ColumnAttributeList" || kind.ends_with("ColumnSchema")) {
            continue;
          }
          if (kind == "Collate") {
            const GoogleSqlAstNode* spec = child->Child("StringLiteral");
            if (spec == nullptr) {
              return AstError<std::unique_ptr<Statement>>(
                  "GoogleSQL AST: column COLLATE requires a string literal");
            }
            ASSIGN_OR_RETURN(std::string, spec_name, (DecodeString(*spec)));
            const std::optional<Collation> parsed = CollationOfSpec(spec_name);
            if (!parsed.has_value()) {
              return AstError<std::unique_ptr<Statement>>(
                  "GoogleSQL AST: unsupported column COLLATE spec: " +
                  spec_name);
            }
            column_collation = parsed;
            continue;
          }
          // A column-level OPTIONS list is a trailing schema child, not a
          // DEFAULT expression. Reject it explicitly instead of feeding a
          // non-expression AST node to the expression visitor.
          if (kind == "OptionsList") {
            return AstError<std::unique_ptr<Statement>>(
                "GoogleSQL AST: column OPTIONS are not supported");
          }
          if (saw_column_default) {
            return AstError<std::unique_ptr<Statement>>(
                "GoogleSQL AST: column has more than one DEFAULT clause");
          }
          saw_column_default = true;
          ASSIGN_OR_RETURN(Expression, default_expr, (VisitExpression(*child)));
          // The clause freezes one value for every future INSERT, so
          // volatile calls (RAND()) and subqueries must not reach it.
          if (!SafeToReduceEvaluationCount(default_expr)) {
            return AstError<std::unique_ptr<Statement>>(
                "column DEFAULT must be a constant expression");
          }
          StatusOr<Value> evaluated =
              default_expr->TryEvaluate(Row(), Schema());
          if (!evaluated.HasValue()) {
            return AstError<std::unique_ptr<Statement>>(
                "column DEFAULT must be a constant expression");
          }
          // Undeclared defaults are NULL, so DEFAULT NULL normalizes to no
          // explicit Constraint::kDefault payload.
          if (!evaluated.Value().IsNull()) {
            column_default = evaluated.MoveValue();
          }
        }
      }
      Column col(ColumnName("", col_name), col_info.type);
      col.SetIntegerBits(col_info.integer_bits);
      col.SetInterval(col_info.is_interval);
      if (col_info.is_unsigned) {
        col.SetUnsigned(true);
      }
      if (col_info.is_bool) {
        col.SetBool(true);
      }
      col.SetTextDomain(col_info.text_domain);
      col.SetDeclaredNumericKind(col_info.numeric_kind);
      col.SetMaxLength(col_info.max_length);
      if (col_info.vector_dimension > 0) {
        col.SetVectorDimension(col_info.vector_dimension);
      }
      col.SetNumericParameters(col_info.numeric_precision,
                               col_info.numeric_scale);
      if (column_collation.has_value()) {
        if (col.Type() != ValueType::kVarChar || col.IsInterval()) {
          return AstError<std::unique_ptr<Statement>>(
              "GoogleSQL AST: COLLATE is only supported on STRING columns");
        }
        col.SetCollation(static_cast<uint8_t>(*column_collation));
      }
      if (column_default.has_value()) {
        RETURN_IF_FAIL(col.ValidateAndCoerceValue(&*column_default));
      }
      columns.push_back(std::move(col));
      const GoogleSqlAstNode* schema = definition->Child("SimpleColumnSchema");
      if (schema == nullptr) {
        schema = definition->Child("ArrayColumnSchema");
      }
      const GoogleSqlAstNode* attrs =
          schema != nullptr ? schema->Child("ColumnAttributeList") : nullptr;
      if (attrs != nullptr) {
        if (const GoogleSqlAstNode* pk_attr =
                attrs->Child("PrimaryKeyColumnAttribute");
            pk_attr != nullptr &&
            pk_attr->detail.find("NOT ENFORCED") == std::string::npos &&
            attrs->detail.find("NOT ENFORCED") == std::string::npos) {
          if (has_primary_key) {
            return AstError<std::unique_ptr<Statement>>(
                "GoogleSQL AST: multiple PRIMARY KEY constraints");
          }
          has_primary_key = true;
          columns.back() = columns.back().WithNotNull(true).WithConstraint(
              Constraint(Constraint::kPrimaryKey));
        }
        if (attrs->Child("NotNullColumnAttribute") != nullptr) {
          columns.back().SetNotNull(true);
        }
        for (const GoogleSqlAstNode* attr :
             attrs->Children("ForeignKeyColumnAttribute")) {
          const GoogleSqlAstNode* reference =
              attr->Child("ForeignKeyReference");
          if (reference == nullptr) {
            return AstError<std::unique_ptr<Statement>>(
                "GoogleSQL AST: bad FOREIGN KEY");
          }
          if (attr->detail.find("NOT ENFORCED") != std::string::npos ||
              reference->detail.find("NOT ENFORCED") != std::string::npos) {
            continue;  // declarative only; matching table-level PK/FK behavior
          }
          ASSIGN_OR_RETURN(ForeignKeyDef, h_fk,
                           (VisitForeignKeyReference(
                               *reference, {columns.back().Name().name})));
          foreign_keys.push_back(std::move(h_fk));
        }
      }
      if (column_default.has_value()) {
        columns.back().SetDefaultValue(column_default);
      }
    }
    // Table-level PRIMARY KEY (k): a single-column key rides the same
    // column constraint slot as the column-level `k INT64 PRIMARY KEY`
    // spelling, so uniqueness is enforced identically. Composite keys do not
    // fit in the single per-column constraint slot; instead, each key column
    // is marked NOT NULL and uniqueness is enforced at runtime via a backing
    // unique index created by ExecuteCreateTable.
    std::vector<std::string> composite_primary_key;
    for (const GoogleSqlAstNode* pk : elements->Children("PrimaryKey")) {
      if (pk->detail.find("NOT ENFORCED") != std::string::npos) {
        continue;
      }
      const GoogleSqlAstNode* list = pk->Child("PrimaryKeyElementList");
      if (list == nullptr) {
        return AstError<std::unique_ptr<Statement>>(
            "GoogleSQL AST: bad PRIMARY KEY");
      }
      std::vector<std::string> key_columns;
      for (const GoogleSqlAstNode* element :
           list->Children("PrimaryKeyElement")) {
        const GoogleSqlAstNode* id = element->Child("Identifier");
        if (id == nullptr) {
          return AstError<std::unique_ptr<Statement>>(
              "GoogleSQL AST: bad PRIMARY KEY element");
        }
        ASSIGN_OR_RETURN(std::string, h_key, (Identifier(*id)));
        key_columns.push_back(std::move(h_key));
      }
      if (key_columns.empty()) {
        return AstError<std::unique_ptr<Statement>>(
            "GoogleSQL AST: empty PRIMARY KEY");
      }
      if (has_primary_key) {
        return AstError<std::unique_ptr<Statement>>(
            "GoogleSQL AST: multiple PRIMARY KEY constraints");
      }
      has_primary_key = true;
      if (key_columns.size() > 1) {
        for (const std::string& kc : key_columns) {
          auto target =
              std::ranges::find_if(columns, [&](const Column& column) {
                return IdentifierEquals(column.Name().name, kc);
              });
          if (target == columns.end()) {
            return AstError<std::unique_ptr<Statement>>(
                "PRIMARY KEY column not found: " + kc);
          }
          target->SetNotNull(true);
        }
        composite_primary_key = std::move(key_columns);
        continue;
      }
      auto target = std::ranges::find_if(columns, [&](const Column& column) {
        return IdentifierEquals(column.Name().name, key_columns[0]);
      });
      if (target == columns.end()) {
        return AstError<std::unique_ptr<Statement>>(
            "PRIMARY KEY column not found: " + key_columns[0]);
      }
      const Constraint::ConstraintType existing = target->GetConstraint().ctype;
      if (existing == Constraint::kPrimaryKey) {
        target->SetNotNull(true);
        continue;
      }
      if (existing != Constraint::kNothing &&
          existing != Constraint::kNotNull) {
        return AstError<std::unique_ptr<Statement>>(
            "column " + target->Name().name +
            " cannot combine PRIMARY KEY with its existing constraint");
      }
      *target = target->WithNotNull(true).WithConstraint(
          Constraint(Constraint::kPrimaryKey));
    }
    for (const GoogleSqlAstNode* fk : elements->Children("ForeignKey")) {
      if (fk->detail.find("NOT ENFORCED") != std::string::npos) {
        continue;  // declarative only; matching table-level PK behavior
      }
      const GoogleSqlAstNode* child_list = fk->Child("ColumnList");
      const GoogleSqlAstNode* reference = fk->Child("ForeignKeyReference");
      if (child_list == nullptr || reference == nullptr) {
        return AstError<std::unique_ptr<Statement>>(
            "GoogleSQL AST: bad FOREIGN KEY");
      }
      if (reference->detail.find("NOT ENFORCED") != std::string::npos) {
        continue;  // declarative only; matching table-level PK behavior
      }
      std::vector<std::string> child_columns;
      for (const GoogleSqlAstNode* id : child_list->Children("Identifier")) {
        ASSIGN_OR_RETURN(std::string, h_col, (Identifier(*id)));
        child_columns.push_back(std::move(h_col));
      }
      ASSIGN_OR_RETURN(
          ForeignKeyDef, h_fk,
          (VisitForeignKeyReference(*reference, std::move(child_columns))));
      foreign_keys.push_back(std::move(h_fk));
    }
    // Single-column foreign keys ride the column's constraint slot in the
    // canonical "parent(col)" form so catalog persistence and the existing
    // optimizer readers (ForeignKeyDef and friends) see them without
    // new schema plumbing.  Multi-column keys have no slot and are
    // rejected; a column claimed by two keys is ambiguous, also rejected.
    for (const ForeignKeyDef& fk : foreign_keys) {
      if (fk.child_columns.size() != 1) {
        return AstError<std::unique_ptr<Statement>>(
            "GoogleSQL AST: multi-column FOREIGN KEY is not supported");
      }
      bool found = false;
      for (Column& col : columns) {
        if (col.Name().name != fk.child_columns[0]) {
          continue;
        }
        if (col.GetConstraint().ctype == Constraint::kForeign) {
          return AstError<std::unique_ptr<Statement>>(
              "GoogleSQL AST: column has two FOREIGN KEY constraints");
        }
        // NOT NULL and DEFAULT live in independent Column fields, so only
        // conflicting single-slot constraints (e.g. PRIMARY KEY) are rejected.
        if (col.GetConstraint().ctype != Constraint::kNothing) {
          return AstError<std::unique_ptr<Statement>>(
              "column " + col.Name().name +
              " cannot combine FOREIGN KEY with its existing constraint");
        }
        col = col.WithConstraint(Constraint(
            Constraint::kForeign, Value(FormatForeignKeyReference(
                                      fk.parent_table, fk.parent_columns))));
        found = true;
        break;
      }
      if (!found) {
        return AstError<std::unique_ptr<Statement>>(
            "GoogleSQL AST: FOREIGN KEY on unknown column " +
            fk.child_columns[0]);
      }
    }
    std::unordered_set<std::string> seen_columns;
    seen_columns.reserve(columns.size());
    for (const Column& col : columns) {
      if (!seen_columns.insert(Lower(col.Name().name)).second) {
        return AstError<std::unique_ptr<Statement>>(
            "GoogleSQL AST: duplicate column name " + col.Name().name);
      }
    }
    std::shared_ptr<SelectStatement> as_query;
    if (query != nullptr) {
      ASSIGN_OR_RETURN(std::shared_ptr<SelectStatement>, visited_query,
                       (VisitQuery(*query)));
      as_query = std::move(visited_query);
    }
    ASSIGN_OR_RETURN(std::string, h_tbl, (Path(*path)));
    auto statement = std::make_unique<CreateTableStatement>(
        std::move(h_tbl), std::move(columns), std::move(foreign_keys),
        std::move(as_query), if_not_exists, or_replace, is_temp);
    statement->SetEngine(std::move(create_engine));
    if (!composite_primary_key.empty()) {
      statement->SetPrimaryKeyColumns(std::move(composite_primary_key));
    }
    return statement;
  }
  if (query != nullptr) {
    ASSIGN_OR_RETURN(std::shared_ptr<SelectStatement>, hv214435_0,
                     (VisitQuery(*query)));
    auto statement = std::move(hv214435_0);
    ASSIGN_OR_RETURN(std::string, h_tbl, (Path(*path)));
    auto create = std::make_unique<CreateTableStatement>(
        std::move(h_tbl), std::move(statement), if_not_exists, or_replace,
        is_temp);
    create->SetEngine(std::move(create_engine));
    return create;
  }
  return AstError<std::unique_ptr<Statement>>("GoogleSQL AST: bad CREATE");
}

namespace {

InsertMode InsertModeFromDetail(const std::string& detail) {
  // Parse the value of the `insert_mode=` token rather than matching arbitrary
  // substrings: a longer detail string may contain several mode-like keys.
  constexpr std::string_view kKey = "insert_mode=";
  const size_t pos = detail.find(kKey);
  if (pos == std::string::npos) {
    return InsertMode::kDefault;
  }
  if (pos > 0 &&
      (std::isalnum(static_cast<unsigned char>(detail[pos - 1])) != 0 ||
       detail[pos - 1] == '_')) {
    return InsertMode::kDefault;
  }
  size_t end = pos + kKey.size();
  while (end < detail.size() &&
         std::isalpha(static_cast<unsigned char>(detail[end])) != 0) {
    ++end;
  }
  const std::string_view value(detail.data() + pos + kKey.size(),
                               end - (pos + kKey.size()));
  if (value == "IGNORE") {
    return InsertMode::kIgnore;
  }
  if (value == "REPLACE") {
    return InsertMode::kReplace;
  }
  if (value == "UPDATE") {
    return InsertMode::kUpdate;
  }
  return InsertMode::kDefault;
}

StatusOr<int64_t> AssertRowsModifiedValue(const GoogleSqlAstNode& node) {
  const GoogleSqlAstNode* literal = node.Child("IntLiteral");
  if (literal == nullptr) {
    return AstError<int64_t>(
        "GoogleSQL AST: ASSERT_ROWS_MODIFIED without count");
  }
  ASSIGN_OR_RETURN(int64_t, count, ParseIntLiteral(*literal));
  if (count < 0) {
    return AstError<int64_t>(
        "GoogleSQL AST: ASSERT_ROWS_MODIFIED count must be non-negative");
  }
  return count;
}

OnConflictAction OnConflictActionFromDetail(const std::string& detail) {
  constexpr std::string_view kKey = "conflict_action=";
  const size_t pos = detail.find(kKey);
  if (pos == std::string::npos) {
    return OnConflictAction::kNone;
  }
  if (pos > 0 &&
      (std::isalnum(static_cast<unsigned char>(detail[pos - 1])) != 0 ||
       detail[pos - 1] == '_')) {
    return OnConflictAction::kNone;
  }
  size_t end = pos + kKey.size();
  while (end < detail.size() &&
         std::isalpha(static_cast<unsigned char>(detail[end])) != 0) {
    ++end;
  }
  const std::string_view value(detail.data() + pos + kKey.size(),
                               end - (pos + kKey.size()));
  if (value == "NOTHING") {
    return OnConflictAction::kDoNothing;
  }
  if (value == "UPDATE") {
    return OnConflictAction::kDoUpdate;
  }
  return OnConflictAction::kNone;
}

StatusOr<OnConflictClause> ParseOnConflictClause(const GoogleSqlAstNode& node) {
  OnConflictClause clause;
  clause.action = OnConflictActionFromDetail(node.detail);
  if (clause.action == OnConflictAction::kNone) {
    return AstError<OnConflictClause>(
        "GoogleSQL AST: unsupported ON CONFLICT action: " + node.detail);
  }
  std::vector<const GoogleSqlAstNode*> extra_children;
  for (const auto& child : node.children) {
    if (child->kind == "Location" || child->kind == "Hint") {
      continue;
    }
    if (child->kind == "ColumnList") {
      for (const GoogleSqlAstNode* name : child->Children("Identifier")) {
        ASSIGN_OR_RETURN(std::string, col_name, (Identifier(*name)));
        clause.conflict_columns.push_back(std::move(col_name));
      }
      continue;
    }
    if (child->kind == "UpdateItemList") {
      if (clause.action != OnConflictAction::kDoUpdate) {
        return AstError<OnConflictClause>(
            "GoogleSQL AST: ON CONFLICT DO NOTHING cannot have SET items");
      }
      for (const GoogleSqlAstNode* item : child->Children("UpdateItem")) {
        const GoogleSqlAstNode* set = item->Child("UpdateSetValue");
        if (set == nullptr || set->children.size() != 2) {
          return AstError<OnConflictClause>(
              "GoogleSQL AST: unsupported ON CONFLICT DO UPDATE SET item");
        }
        ASSIGN_OR_RETURN(std::string, target_col, (Path(*set->children[0])));
        ASSIGN_OR_RETURN(Expression, value_expr,
                         (VisitExpression(*set->children[1])));
        clause.conflict_updates.emplace_back(std::move(target_col),
                                             std::move(value_expr));
      }
      continue;
    }
    extra_children.push_back(child.get());
  }
  if (clause.action == OnConflictAction::kDoUpdate) {
    if (clause.conflict_updates.empty()) {
      return AstError<OnConflictClause>(
          "GoogleSQL AST: ON CONFLICT DO UPDATE requires at least one SET "
          "assignment");
    }
    if (extra_children.size() > 1) {
      return AstError<OnConflictClause>(
          "GoogleSQL AST: multiple WHERE expressions in ON CONFLICT DO UPDATE");
    }
    if (!extra_children.empty()) {
      ASSIGN_OR_RETURN(Expression, where_expr,
                       (VisitExpression(*extra_children.front())));
      clause.conflict_where = std::move(where_expr);
    }
  } else if (!extra_children.empty()) {
    return AstError<OnConflictClause>(
        "GoogleSQL AST: unexpected clause in ON CONFLICT DO NOTHING");
  }
  return clause;
}

StatusOr<std::vector<NamedExpression>> ParseReturningClause(
    const GoogleSqlAstNode& node) {
  if (node.Child("Alias") != nullptr) {
    return AstError<std::vector<NamedExpression>>(
        "GoogleSQL AST: INSERT ... THEN RETURN WITH ACTION is not supported");
  }
  const GoogleSqlAstNode* select_list = node.Child("SelectList");
  if (select_list == nullptr) {
    return AstError<std::vector<NamedExpression>>(
        "GoogleSQL AST: empty THEN RETURN clause");
  }
  std::vector<NamedExpression> items;
  for (const GoogleSqlAstNode* col : select_list->Children("SelectColumn")) {
    ASSIGN_OR_RETURN(std::string, alias, (Alias(*col)));
    const GoogleSqlAstNode* expr_node = nullptr;
    for (const auto& child : col->children) {
      if (child->kind == "Alias" || child->kind == "Location" ||
          child->kind == "Hint") {
        continue;
      }
      expr_node = child.get();
      break;
    }
    if (expr_node == nullptr) {
      return AstError<std::vector<NamedExpression>>(
          "GoogleSQL AST: empty expression in THEN RETURN");
    }
    if (expr_node->kind == "Star") {
      items.emplace_back("*", ColumnValueExp(ColumnName("*")));
      continue;
    }
    if (expr_node->kind == "DotStar") {
      const GoogleSqlAstNode* prefix_path = expr_node->Child("PathExpression");
      if (prefix_path == nullptr) {
        return AstError<std::vector<NamedExpression>>(
            "GoogleSQL AST: malformed table.* in THEN RETURN");
      }
      ASSIGN_OR_RETURN(std::string, prefix, (Path(*prefix_path)));
      items.emplace_back("*",
                         ColumnValueExp(ColumnName(std::move(prefix), "*")));
      continue;
    }
    ASSIGN_OR_RETURN(Expression, expr, (VisitExpression(*expr_node)));
    if (alias.empty() && expr && expr->Type() == TypeTag::kColumnValue) {
      alias = expr->AsColumnValue().GetColumnName().name;
    }
    items.emplace_back(std::move(alias), std::move(expr));
  }
  if (items.empty()) {
    return AstError<std::vector<NamedExpression>>(
        "GoogleSQL AST: empty THEN RETURN clause");
  }
  return items;
}

}  // namespace

StatusOr<std::unique_ptr<Statement>> VisitInsert(const GoogleSqlAstNode& root) {
  const GoogleSqlAstNode* path = root.Child("PathExpression");
  if (path == nullptr) {
    return AstError<std::unique_ptr<Statement>>(
        "GoogleSQL AST: INSERT table missing");
  }
  std::vector<std::string> columns;
  if (const GoogleSqlAstNode* list = root.Child("InsertColumnList")) {
    for (const auto& child : list->children) {
      if (child->kind == "InsertColumnItem") {
        const GoogleSqlAstNode* name = child->Child("Identifier");
        if (name == nullptr) {
          return AstError<std::unique_ptr<Statement>>(
              "GoogleSQL AST: unsupported INSERT column item");
        }
        ASSIGN_OR_RETURN(std::string, col_name, (Identifier(*name)));
        columns.push_back(std::move(col_name));
      } else if (child->kind == "Identifier") {
        ASSIGN_OR_RETURN(std::string, col_name, (Identifier(*child)));
        columns.push_back(std::move(col_name));
      }
    }
  } else if (const GoogleSqlAstNode* column_list = root.Child("ColumnList")) {
    for (const GoogleSqlAstNode* name : column_list->Children("Identifier")) {
      ASSIGN_OR_RETURN(std::string, hv218946_0, (Identifier(*name)));
      columns.push_back(std::move(hv218946_0));
    }
  }
  std::vector<std::vector<Expression>> rows;
  const GoogleSqlAstNode* row_list = root.Child("InsertValuesRowList");
  if (row_list != nullptr) {
    rows.reserve(row_list->children.size());
    for (const GoogleSqlAstNode* row : row_list->Children("InsertValuesRow")) {
      std::vector<Expression> values;
      values.reserve(row->children.size());
      for (const auto& value : row->children) {
        if (value->kind == "Location" || value->kind == "Hint") {
          continue;
        }
        ASSIGN_OR_RETURN(Expression, hv219408_0, (VisitExpression(*value)));
        values.push_back(std::move(hv219408_0));
      }
      rows.push_back(std::move(values));
    }
  }
  ASSIGN_OR_RETURN(std::string, hv219518_0, (Path(*path)));
  auto statement = std::make_unique<InsertStatement>(
      std::move(hv219518_0), std::move(rows), std::move(columns));
  statement->SetMode(InsertModeFromDetail(root.detail));
  if (const GoogleSqlAstNode* on_conflict = root.Child("OnConflictClause")) {
    if (statement->Mode() != InsertMode::kDefault) {
      return AstError<std::unique_ptr<Statement>>(
          "GoogleSQL AST: cannot combine INSERT OR IGNORE/UPDATE/REPLACE with "
          "ON CONFLICT");
    }
    ASSIGN_OR_RETURN(OnConflictClause, parsed_conflict,
                     (ParseOnConflictClause(*on_conflict)));
    statement->SetOnConflict(std::move(parsed_conflict));
  }
  if (const GoogleSqlAstNode* returning = root.Child("ReturningClause")) {
    ASSIGN_OR_RETURN(std::vector<NamedExpression>, parsed_returning,
                     (ParseReturningClause(*returning)));
    statement->SetReturning(std::move(parsed_returning));
  }
  if (const GoogleSqlAstNode* query = root.Child("Query")) {
    ASSIGN_OR_RETURN(std::shared_ptr<SelectStatement>, hv219747_0,
                     (VisitQuery(*query)));
    statement->SetQuery(std::move(hv219747_0));
  }
  if (const GoogleSqlAstNode* assert = root.Child("AssertRowsModified")) {
    ASSIGN_OR_RETURN(int64_t, hv219871_0, (AssertRowsModifiedValue(*assert)));
    statement->SetAssertRowsModified(hv219871_0);
  }
  return statement;
}

StatusOr<std::unique_ptr<Statement>> VisitUpdate(const GoogleSqlAstNode& root) {
  const GoogleSqlAstNode* path = root.Child("PathExpression");
  const GoogleSqlAstNode* items = root.Child("UpdateItemList");
  if (path == nullptr || items == nullptr) {
    return AstError<std::unique_ptr<Statement>>("GoogleSQL AST: bad UPDATE");
  }
  std::vector<std::pair<ColumnName, Expression>> assignments;
  assignments.reserve(items->children.size());
  std::vector<NestedDmlItem> nested_items;
  // Extracts "WHERE <expr>" plus an optional ASSERT_ROWS_MODIFIED from a
  // nested DELETE/UPDATE statement node; remaining children are ignored
  // because nested targets are columns, not relations (no alias support).
  // A nested RETURNING clause is rejected explicitly above so it cannot be
  // silently dropped.
  auto parse_nested_tail = [](const GoogleSqlAstNode& node,
                              Expression* predicate,
                              int64_t* assert_rows) -> Status {
    std::vector<const GoogleSqlAstNode*> candidates;
    const GoogleSqlAstNode* nested_target = node.Child("PathExpression");
    for (const auto& child : node.children) {
      // Identity skip for the target: bare-column predicates (`WHERE flag`)
      // are PathExpressions too (see VisitDelete).
      if (child.get() == nested_target || child->kind == "UpdateItemList" ||
          child->kind == "Location" || child->kind == "Hint" ||
          child->kind == "AssertRowsModified") {
        continue;
      }
      if (child->kind == "ReturningClause") {
        return AstStatus(
            "GoogleSQL AST: nested DML RETURNING is not supported");
      }
      if (child->kind == "FromClause") {
        return AstStatus("GoogleSQL AST: nested DML FROM is not supported");
      }
      if (child->kind == "Alias") {
        continue;
      }
      candidates.push_back(child.get());
    }
    if (candidates.size() > 1) {
      return AstStatus(
          "GoogleSQL AST: multiple nested WHERE clause candidates");
    }
    if (!candidates.empty()) {
      ASSIGN_OR_RETURN(Expression, hv221454_0,
                       (VisitExpression(*candidates.front())));
      *predicate = std::move(hv221454_0);
    }
    if (const GoogleSqlAstNode* assert = node.Child("AssertRowsModified")) {
      ASSIGN_OR_RETURN(int64_t, hv221594_0, (AssertRowsModifiedValue(*assert)));
      *assert_rows = hv221594_0;
    }
    return Status::kSuccess;
  };
  for (const GoogleSqlAstNode* item : items->Children("UpdateItem")) {
    const GoogleSqlAstNode* set = item->Child("UpdateSetValue");
    if (set != nullptr && set->children.size() == 2) {
      ASSIGN_OR_RETURN(Expression, hv221851_0,
                       (VisitExpression(*set->children[1])));
      ASSIGN_OR_RETURN(std::string, hv221851_1, (Path(*set->children[0])));
      assignments.emplace_back(ColumnName(std::move(hv221851_1)),
                               std::move(hv221851_0));
      continue;
    }
    // Nested DML: SET (DELETE arr WHERE ...), SET (UPDATE arr SET ... WHERE
    // ...) and SET (INSERT arr VALUES ... / (SELECT ...)).
    if (const GoogleSqlAstNode* nested = item->Child("DeleteStatement")) {
      const GoogleSqlAstNode* target = nested->Child("PathExpression");
      if (target == nullptr) {
        return AstError<std::unique_ptr<Statement>>(
            "GoogleSQL AST: nested DELETE without target");
      }
      NestedDmlItem parsed;
      parsed.kind = NestedDmlItem::Kind::kDelete;
      ASSIGN_OR_RETURN(std::string, hv222510_0, (Path(*target)));
      parsed.target_path = std::move(hv222510_0);
      if (Status st_tail = parse_nested_tail(*nested, &parsed.predicate,
                                             &parsed.assert_rows_modified);
          !st_tail.ok()) {
        return st_tail;
      }
      nested_items.push_back(std::move(parsed));
      continue;
    }
    if (const GoogleSqlAstNode* nested = item->Child("UpdateStatement")) {
      const GoogleSqlAstNode* target = nested->Child("PathExpression");
      const GoogleSqlAstNode* inner_items = nested->Child("UpdateItemList");
      if (target == nullptr || inner_items == nullptr ||
          inner_items->Children("UpdateItem").size() != 1) {
        return AstError<std::unique_ptr<Statement>>(
            "GoogleSQL AST: bad nested UPDATE assignment");
      }
      const GoogleSqlAstNode* inner_set =
          inner_items->Children("UpdateItem").front()->Child("UpdateSetValue");
      if (inner_set == nullptr || inner_set->children.size() != 2) {
        return AstError<std::unique_ptr<Statement>>(
            "GoogleSQL AST: bad nested UPDATE assignment");
      }
      NestedDmlItem parsed;
      parsed.kind = NestedDmlItem::Kind::kUpdate;
      ASSIGN_OR_RETURN(std::string, hv223557_0, (Path(*target)));
      parsed.target_path = std::move(hv223557_0);
      ASSIGN_OR_RETURN(Expression, hv223599_0,
                       (VisitExpression(*inner_set->children[1])));
      parsed.set_value = std::move(hv223599_0);
      if (Status st_tail = parse_nested_tail(*nested, &parsed.predicate,
                                             &parsed.assert_rows_modified);
          !st_tail.ok()) {
        return st_tail;
      }
      nested_items.push_back(std::move(parsed));
      continue;
    }
    if (const GoogleSqlAstNode* nested = item->Child("InsertStatement")) {
      if (nested->Child("ReturningClause") != nullptr) {
        return AstStatus(
            "GoogleSQL AST: nested DML RETURNING is not supported");
      }
      const GoogleSqlAstNode* target = nested->Child("PathExpression");
      if (target == nullptr) {
        return AstError<std::unique_ptr<Statement>>(
            "GoogleSQL AST: nested INSERT without target");
      }
      NestedDmlItem parsed;
      parsed.kind = NestedDmlItem::Kind::kInsert;
      ASSIGN_OR_RETURN(std::string, hv224208_0, (Path(*target)));
      parsed.target_path = std::move(hv224208_0);
      if (const GoogleSqlAstNode* row_list =
              nested->Child("InsertValuesRowList")) {
        const auto insert_rows = row_list->Children("InsertValuesRow");
        parsed.insert_values.reserve(insert_rows.size());
        for (const GoogleSqlAstNode* row : insert_rows) {
          std::vector<Expression> values;
          for (const auto& value : row->children) {
            if (value->kind == "Location" || value->kind == "Hint") {
              continue;
            }
            ASSIGN_OR_RETURN(Expression, hv224648_0, (VisitExpression(*value)));
            values.push_back(std::move(hv224648_0));
          }
          parsed.insert_values.push_back(std::move(values));
        }
      }
      if (const GoogleSqlAstNode* query = nested->Child("Query")) {
        ASSIGN_OR_RETURN(std::shared_ptr<SelectStatement>, hv224862_0,
                         (VisitQuery(*query)));
        parsed.insert_query = std::move(hv224862_0);
      }
      if (parsed.insert_values.empty() && parsed.insert_query == nullptr) {
        return AstError<std::unique_ptr<Statement>>(
            "GoogleSQL AST: nested INSERT without values or query");
      }
      if (const GoogleSqlAstNode* assert =
              nested->Child("AssertRowsModified")) {
        ASSIGN_OR_RETURN(int64_t, hv225209_0,
                         (AssertRowsModifiedValue(*assert)));
        parsed.assert_rows_modified = hv225209_0;
      }
      nested_items.push_back(std::move(parsed));
      continue;
    }
    return AstError<std::unique_ptr<Statement>>(
        "GoogleSQL AST: bad UPDATE assignment");
  }
  // The WHERE clause is the single remaining child once the target path and
  // the assignment list are removed. Table aliases, ASSERT_ROWS_MODIFIED,
  // and UPDATE...FROM siblings are recognized but not mapped (join-update is
  // a gated feature); they must not masquerade as WHERE candidates. A
  // RETURNING clause is rejected explicitly so it cannot be silently dropped.
  std::vector<const GoogleSqlAstNode*> where_candidates;
  where_candidates.reserve(root.children.size());
  if (root.Child("ReturningClause") != nullptr) {
    return AstError<std::unique_ptr<Statement>>(
        "GoogleSQL AST: UPDATE ... RETURNING is not supported");
  }
  for (const auto& child : root.children) {
    // The target is skipped by IDENTITY: `WHERE flag` also arrives as a
    // PathExpression, and a kind-based skip dropped bare-column predicates
    // (the UPDATE then touched every row).
    if (child.get() == path || child->kind == "UpdateItemList" ||
        child->kind == "Location" || child->kind == "Hint" ||
        child->kind == "Alias" || child->kind == "AssertRowsModified" ||
        child->kind == "FromClause") {
      continue;
    }
    where_candidates.push_back(child.get());
  }
  if (where_candidates.size() > 1) {
    return AstError<std::unique_ptr<Statement>>(
        "GoogleSQL AST: multiple UPDATE WHERE clause candidates");
  }
  Expression where;
  if (!where_candidates.empty()) {
    ASSIGN_OR_RETURN(Expression, hv226442_0,
                     (VisitExpression(*where_candidates.front())));
    where = std::move(hv226442_0);
  }
  // UPDATE ... FROM desugars to MERGE: `USING <from> ON (<where>) WHEN
  // MATCHED THEN UPDATE SET ...`.  BigQuery UPDATE...FROM errors when one
  // target row matches several source rows; MERGE's one-target-one-action
  // contract enforces exactly that.  Reusing MERGE keeps FK enforcement,
  // plan-cache rebinding, and the server command tag on one path.
  if (const GoogleSqlAstNode* from_clause = root.Child("FromClause")) {
    if (root.Child("Alias") != nullptr) {
      return AstError<std::unique_ptr<Statement>>(
          "GoogleSQL AST: UPDATE ... FROM with a target alias is not "
          "supported; qualify target columns with the table name");
    }
    if (!nested_items.empty()) {
      return AstError<std::unique_ptr<Statement>>(
          "GoogleSQL AST: UPDATE ... FROM does not support nested DML");
    }
    if (root.Child("AssertRowsModified") != nullptr) {
      return AstError<std::unique_ptr<Statement>>(
          "GoogleSQL AST: UPDATE ... FROM does not support "
          "ASSERT_ROWS_MODIFIED");
    }
    ASSIGN_OR_RETURN(std::string, update_from_target, (Path(*path)));
    const GoogleSqlAstNode* source_table =
        from_clause->Child("TablePathExpression");
    const GoogleSqlAstNode* source_subquery =
        from_clause->Child("TableSubquery");
    if (source_table == nullptr && source_subquery == nullptr) {
      return AstError<std::unique_ptr<Statement>>(
          "GoogleSQL AST: bad UPDATE ... FROM source");
    }
    for (const auto& child : from_clause->children) {
      if (child.get() == source_table || child.get() == source_subquery ||
          child->kind == "Location" || child->kind == "Hint" ||
          (source_table != nullptr && child->kind == "Alias")) {
        continue;
      }
      return AstError<std::unique_ptr<Statement>>(
          "GoogleSQL AST: UPDATE ... FROM supports a single from item");
    }
    std::shared_ptr<SelectStatement> source;
    std::string source_alias;
    if (source_table != nullptr) {
      const GoogleSqlAstNode* source_path =
          source_table->Child("PathExpression");
      if (source_path == nullptr) {
        return AstError<std::unique_ptr<Statement>>(
            "GoogleSQL AST: bad UPDATE ... FROM source");
      }
      ASSIGN_OR_RETURN(std::string, source_name, Path(*source_path));
      source_alias = source_name;
      source = std::make_shared<SelectStatement>(
          std::vector<NamedExpression>{
              NamedExpression("", ColumnValueExp("*"))},
          std::vector<std::string>{source_name}, Expression{});
      if (const GoogleSqlAstNode* alias = source_table->Child("Alias")) {
        if (const GoogleSqlAstNode* id = alias->Child("Identifier")) {
          ASSIGN_OR_RETURN(std::string, hv226910_0, (Identifier(*id)));
          source_alias = std::move(hv226910_0);
        }
      }
      if (source_table->Child("PivotClause") != nullptr ||
          source_table->Child("UnpivotClause") != nullptr) {
        SelectSource base;
        base.table = source_name;
        base.alias = source_alias;
        SelectSource expanded;
        if (const GoogleSqlAstNode* pivot =
                source_table->Child("PivotClause")) {
          ASSIGN_OR_RETURN(SelectSource, pivoted,
                           (ExpandPivotSource(std::move(base), *pivot)));
          expanded = std::move(pivoted);
        } else {
          const GoogleSqlAstNode* unpivot =
              source_table->Child("UnpivotClause");
          ASSIGN_OR_RETURN(SelectSource, unpivoted,
                           (ExpandUnpivotSource(base, *unpivot)));
          expanded = std::move(unpivoted);
        }
        if (expanded.query != nullptr) {
          source = std::move(expanded.query);
        } else {
          auto wrapped = std::make_shared<SelectStatement>(
              std::vector<NamedExpression>{
                  NamedExpression("", ColumnValueExp("*"))},
              std::vector<std::string>{}, Expression{});
          wrapped->SetSources({expanded});
          source = std::move(wrapped);
        }
        if (!expanded.alias.empty()) {
          source_alias = std::move(expanded.alias);
        }
      }
    } else {
      const GoogleSqlAstNode* query_node = source_subquery->Child("Query");
      if (query_node == nullptr) {
        return AstError<std::unique_ptr<Statement>>(
            "GoogleSQL AST: bad UPDATE ... FROM source subquery");
      }
      ASSIGN_OR_RETURN(std::shared_ptr<SelectStatement>, update_from_tmp,
                       (VisitQuery(*query_node)));
      source = std::move(update_from_tmp);
      ASSIGN_OR_RETURN(std::string, update_from_alias,
                       (Alias(*source_subquery)));
      source_alias = std::move(update_from_alias);
      if (source_subquery->Child("PivotClause") != nullptr ||
          source_subquery->Child("UnpivotClause") != nullptr) {
        SelectSource base;
        base.query = source;
        base.alias = source_alias;
        SelectSource expanded;
        if (const GoogleSqlAstNode* pivot =
                source_subquery->Child("PivotClause")) {
          ASSIGN_OR_RETURN(SelectSource, pivoted,
                           (ExpandPivotSource(std::move(base), *pivot)));
          expanded = std::move(pivoted);
        } else {
          const GoogleSqlAstNode* unpivot =
              source_subquery->Child("UnpivotClause");
          ASSIGN_OR_RETURN(SelectSource, unpivoted,
                           (ExpandUnpivotSource(base, *unpivot)));
          expanded = std::move(unpivoted);
        }
        if (expanded.query != nullptr) {
          source = std::move(expanded.query);
        } else {
          auto wrapped = std::make_shared<SelectStatement>(
              std::vector<NamedExpression>{
                  NamedExpression("", ColumnValueExp("*"))},
              std::vector<std::string>{}, Expression{});
          wrapped->SetSources({expanded});
          source = std::move(wrapped);
        }
        if (!expanded.alias.empty()) {
          source_alias = std::move(expanded.alias);
        }
      }
      if (source_alias.empty()) {
        return AstError<std::unique_ptr<Statement>>(
            "GoogleSQL AST: UPDATE ... FROM subquery requires an alias");
      }
    }
    Expression on_condition = where;
    if (!on_condition) {
      on_condition = ConstantValueExp(Value(true));
    }
    MergeWhenClause matched;
    matched.match_type = MergeWhenClause::MatchType::kMatched;
    matched.action.kind = MergeActionKind::kUpdate;
    matched.action.set_clause = std::move(assignments);
    auto merge = std::make_unique<MergeStatement>(
        update_from_target, std::move(source), std::move(source_alias),
        std::move(on_condition));
    merge->SetDesugaredFromUpdate(true);
    merge->SetClauses({std::move(matched)});
    return merge;
  }
  ASSIGN_OR_RETURN(std::string, hv226502_0, (Path(*path)));
  auto statement = std::make_unique<UpdateStatement>(
      std::move(hv226502_0), std::move(assignments), std::move(where));
  statement->SetNestedItems(std::move(nested_items));
  if (const GoogleSqlAstNode* alias = root.Child("Alias")) {
    if (const GoogleSqlAstNode* id = alias->Child("Identifier")) {
      ASSIGN_OR_RETURN(std::string, hv226800_0, (Identifier(*id)));
      statement->SetAlias(std::move(hv226800_0));
    }
  }
  if (const GoogleSqlAstNode* assert = root.Child("AssertRowsModified")) {
    ASSIGN_OR_RETURN(int64_t, hv226929_0, (AssertRowsModifiedValue(*assert)));
    statement->SetAssertRowsModified(hv226929_0);
  }
  return statement;
}

StatusOr<std::unique_ptr<Statement>> VisitDelete(const GoogleSqlAstNode& root) {
  const GoogleSqlAstNode* path = root.Child("PathExpression");
  if (path == nullptr) {
    return AstError<std::unique_ptr<Statement>>("GoogleSQL AST: bad DELETE");
  }
  const GoogleSqlAstNode* where_candidate = nullptr;
  bool multiple_where_candidates = false;
  for (const auto& child : root.children) {
    // Skip the target by IDENTITY, not by kind: a bare-column predicate
    // (`WHERE flag`) is itself a PathExpression in the dump, and skipping
    // every PathExpression silently dropped it -- the DELETE then matched
    // every row (sql_oracle_fuzz find: DQE DELETE WHERE flag deleted the
    // whole table).
    if (child.get() == path || child->kind == "Location" ||
        child->kind == "Hint" || child->kind == "Alias" ||
        child->kind == "AssertRowsModified") {
      continue;
    }
    if (child->kind == "ReturningClause") {
      return AstError<std::unique_ptr<Statement>>(
          "GoogleSQL AST: DELETE ... RETURNING is not supported");
    }
    if (child->kind == "FromClause") {
      // GoogleSQL has no DELETE ... USING.  Dropping the clause silently would
      // turn `DELETE FROM t USING u WHERE ...` into a delete whose WHERE can no
      // longer see the join, which deletes the wrong rows.  The parser rejects
      // the syntax, so reaching here means a future grammar or a hand-built
      // AST; either way the safe answer is an explicit error that names the
      // supported spelling.
      return AstError<std::unique_ptr<Statement>>(
          "GoogleSQL AST: DELETE ... USING is not part of GoogleSQL; write the "
          "join as a subquery (WHERE EXISTS (SELECT 1 FROM u WHERE u.k = "
          "t.k))");
    }
    multiple_where_candidates |= where_candidate != nullptr;
    where_candidate = child.get();
  }
  if (multiple_where_candidates) {
    return AstError<std::unique_ptr<Statement>>(
        "GoogleSQL AST: multiple DELETE WHERE clause candidates");
  }
  Expression where;
  if (where_candidate != nullptr) {
    ASSIGN_OR_RETURN(Expression, hv227907_0,
                     (VisitExpression(*where_candidate)));
    where = std::move(hv227907_0);
  }
  ASSIGN_OR_RETURN(std::string, hv227967_0, (Path(*path)));
  auto statement = std::make_unique<DeleteStatement>(std::move(hv227967_0),
                                                     std::move(where));
  if (const GoogleSqlAstNode* alias = root.Child("Alias")) {
    if (const GoogleSqlAstNode* id = alias->Child("Identifier")) {
      ASSIGN_OR_RETURN(std::string, hv228186_0, (Identifier(*id)));
      statement->SetAlias(std::move(hv228186_0));
    }
  }
  if (const GoogleSqlAstNode* assert = root.Child("AssertRowsModified")) {
    ASSIGN_OR_RETURN(int64_t, hv228315_0, (AssertRowsModifiedValue(*assert)));
    statement->SetAssertRowsModified(hv228315_0);
  }
  return statement;
}

// ALTER TABLE.  Catalog-level actions (RENAME TO, RENAME COLUMN) map to
// AlterTableStatement; row-layout actions (ADD/DROP COLUMN) stay explicit
// errors until the rebuild path lands — the earlier behavior silently
// rejected the whole statement as an unsupported node kind.
StatusOr<std::unique_ptr<Statement>> VisitAlterTable(
    const GoogleSqlAstNode& root) {
  const GoogleSqlAstNode* path = root.Child("PathExpression");
  const GoogleSqlAstNode* actions = root.Child("AlterActionList");
  if (path == nullptr || actions == nullptr) {
    return AstError<std::unique_ptr<Statement>>(
        "GoogleSQL AST: bad ALTER TABLE");
  }
  ASSIGN_OR_RETURN(std::string, table_name, Path(*path));
  const bool table_if_exists =
      root.detail.find("is_if_exists") != std::string::npos;
  size_t action_count = 0;
  AlterTableAction parsed;
  for (const auto& action_holder : actions->children) {
    const GoogleSqlAstNode* action = action_holder.get();
    if (action->kind == "Location" || action->kind == "Hint") {
      continue;
    }
    if (++action_count > 1) {
      return AstError<std::unique_ptr<Statement>>(
          "GoogleSQL AST: exactly one ALTER action is supported per "
          "statement");
    }
    if (action->kind == "RenameToClause") {
      const GoogleSqlAstNode* new_path = action->Child("PathExpression");
      if (new_path == nullptr) {
        return AstError<std::unique_ptr<Statement>>(
            "GoogleSQL AST: bad RENAME TO");
      }
      ASSIGN_OR_RETURN(std::string, new_name, Path(*new_path));
      parsed.if_exists = table_if_exists;
      parsed.kind = AlterTableAction::Kind::kRenameTo;
      parsed.new_name = std::move(new_name);
      continue;
    }
    if (action->kind == "RenameColumnAction") {
      const auto& identifiers = action->Children("Identifier");
      if (identifiers.size() != 2) {
        return AstError<std::unique_ptr<Statement>>(
            "GoogleSQL AST: bad RENAME COLUMN");
      }
      ASSIGN_OR_RETURN(std::string, old_name, Identifier(*identifiers[0]));
      ASSIGN_OR_RETURN(std::string, new_name, Identifier(*identifiers[1]));
      parsed.if_exists =
          table_if_exists ||
          action->detail.find("is_if_exists") != std::string::npos;
      parsed.kind = AlterTableAction::Kind::kRenameColumn;
      parsed.old_column = std::move(old_name);
      parsed.new_name = std::move(new_name);
      continue;
    }
    if (action->kind == "AddColumnAction") {
      return AstError<std::unique_ptr<Statement>>(
          "GoogleSQL AST: ALTER TABLE ADD COLUMN is not supported (a "
          "table rebuild path is required; create a new table and "
          "INSERT SELECT instead)");
    }
    if (action->kind == "DropColumnAction") {
      return AstError<std::unique_ptr<Statement>>(
          "GoogleSQL AST: ALTER TABLE DROP COLUMN is not supported (a "
          "table rebuild path is required; create a new table and "
          "INSERT SELECT instead)");
    }
    return AstError<std::unique_ptr<Statement>>(
        "GoogleSQL AST: unsupported ALTER TABLE action " + action->kind);
  }
  if (action_count == 0) {
    return AstError<std::unique_ptr<Statement>>(
        "GoogleSQL AST: ALTER TABLE requires an action");
  }
  return std::make_unique<AlterTableStatement>(std::move(table_name),
                                               std::move(parsed));
}

StatusOr<std::unique_ptr<Statement>> VisitMerge(const GoogleSqlAstNode& root) {
  const GoogleSqlAstNode* target_path = root.Child("PathExpression");
  if (target_path == nullptr) {
    return AstError<std::unique_ptr<Statement>>(
        "GoogleSQL AST: bad MERGE target");
  }
  ASSIGN_OR_RETURN(std::string, merge_target, Path(*target_path));
  ASSIGN_OR_RETURN(std::string, target_alias, Alias(root));
  const GoogleSqlAstNode* source_table = root.Child("TablePathExpression");
  const GoogleSqlAstNode* source_subquery = root.Child("TableSubquery");
  if (source_table == nullptr && source_subquery == nullptr) {
    return AstError<std::unique_ptr<Statement>>(
        "GoogleSQL AST: bad MERGE source");
  }
  std::shared_ptr<SelectStatement> source;
  std::string source_alias;
  if (source_table != nullptr) {
    const GoogleSqlAstNode* source_path = source_table->Child("PathExpression");
    if (source_path == nullptr) {
      return AstError<std::unique_ptr<Statement>>(
          "GoogleSQL AST: bad MERGE source");
    }
    ASSIGN_OR_RETURN(std::string, source_name, Path(*source_path));
    ASSIGN_OR_RETURN(std::string, table_alias, Alias(*source_table));
    source_alias = table_alias.empty() ? source_name : std::move(table_alias);
    // A bare table source reads as SELECT * FROM <table>; the star expands
    // during the prepare-time relation materialization in SqlEngine.
    source = std::make_shared<SelectStatement>(
        std::vector<NamedExpression>{NamedExpression("", ColumnValueExp("*"))},
        std::vector<std::string>{source_name}, Expression{});
    if (source_table->Child("PivotClause") != nullptr ||
        source_table->Child("UnpivotClause") != nullptr) {
      SelectSource base;
      base.table = source_name;
      base.alias = source_alias;
      SelectSource expanded;
      if (const GoogleSqlAstNode* pivot = source_table->Child("PivotClause")) {
        ASSIGN_OR_RETURN(SelectSource, pivoted,
                         (ExpandPivotSource(std::move(base), *pivot)));
        expanded = std::move(pivoted);
      } else {
        const GoogleSqlAstNode* unpivot = source_table->Child("UnpivotClause");
        ASSIGN_OR_RETURN(SelectSource, unpivoted,
                         (ExpandUnpivotSource(base, *unpivot)));
        expanded = std::move(unpivoted);
      }
      if (expanded.query != nullptr) {
        source = std::move(expanded.query);
      } else {
        auto wrapped = std::make_shared<SelectStatement>(
            std::vector<NamedExpression>{
                NamedExpression("", ColumnValueExp("*"))},
            std::vector<std::string>{}, Expression{});
        wrapped->SetSources({expanded});
        source = std::move(wrapped);
      }
      if (!expanded.alias.empty()) {
        source_alias = std::move(expanded.alias);
      }
    }
  } else {
    const GoogleSqlAstNode* query_node = source_subquery->Child("Query");
    if (query_node == nullptr) {
      return AstError<std::unique_ptr<Statement>>(
          "GoogleSQL AST: bad MERGE source subquery");
    }
    ASSIGN_OR_RETURN(std::shared_ptr<SelectStatement>, merge_source_tmp,
                     (VisitQuery(*query_node)));
    source = std::move(merge_source_tmp);
    ASSIGN_OR_RETURN(std::string, merge_alias_tmp, (Alias(*source_subquery)));
    source_alias = std::move(merge_alias_tmp);
    if (source_subquery->Child("PivotClause") != nullptr ||
        source_subquery->Child("UnpivotClause") != nullptr) {
      SelectSource base;
      base.query = source;
      base.alias = source_alias;
      SelectSource expanded;
      if (const GoogleSqlAstNode* pivot =
              source_subquery->Child("PivotClause")) {
        ASSIGN_OR_RETURN(SelectSource, pivoted,
                         (ExpandPivotSource(std::move(base), *pivot)));
        expanded = std::move(pivoted);
      } else {
        const GoogleSqlAstNode* unpivot =
            source_subquery->Child("UnpivotClause");
        ASSIGN_OR_RETURN(SelectSource, unpivoted,
                         (ExpandUnpivotSource(base, *unpivot)));
        expanded = std::move(unpivoted);
      }
      if (expanded.query != nullptr) {
        source = std::move(expanded.query);
      } else {
        auto wrapped = std::make_shared<SelectStatement>(
            std::vector<NamedExpression>{
                NamedExpression("", ColumnValueExp("*"))},
            std::vector<std::string>{}, Expression{});
        wrapped->SetSources({expanded});
        source = std::move(wrapped);
      }
      if (!expanded.alias.empty()) {
        source_alias = std::move(expanded.alias);
      }
    }
    if (source_alias.empty()) {
      return AstError<std::unique_ptr<Statement>>(
          "GoogleSQL AST: MERGE source subquery requires an alias");
    }
  }
  const GoogleSqlAstNode* clause_list = root.Child("MergeWhenClauseList");
  if (clause_list == nullptr) {
    return AstError<std::unique_ptr<Statement>>(
        "GoogleSQL AST: bad MERGE clause list");
  }
  // ON condition: the free-form expression child between the source and the
  // clause list (its dump kind varies, so find it positionally).
  const GoogleSqlAstNode* on_node = nullptr;
  for (const auto& child : root.children) {
    if (child.get() == target_path || child.get() == source_table ||
        child.get() == source_subquery || child->kind == "Location" ||
        child->kind == "Hint" || child->kind == "Alias" ||
        child->kind == "MergeWhenClauseList") {
      continue;
    }
    on_node = child.get();
    break;
  }
  if (on_node == nullptr) {
    return AstError<std::unique_ptr<Statement>>(
        "GoogleSQL AST: bad MERGE ON condition");
  }
  Expression on_condition;
  ASSIGN_OR_RETURN(Expression, merge_on_tmp, (VisitExpression(*on_node)));
  on_condition = std::move(merge_on_tmp);

  std::vector<MergeWhenClause> clauses;
  const auto when_clause_nodes = clause_list->Children("MergeWhenClause");
  clauses.reserve(when_clause_nodes.size());
  for (const GoogleSqlAstNode* clause_node : when_clause_nodes) {
    MergeWhenClause parsed;
    const std::string& match = clause_node->detail;
    if (match == "match_type=NOT_MATCHED_BY_TARGET") {
      parsed.match_type = MergeWhenClause::MatchType::kNotMatchedByTarget;
    } else if (match == "match_type=NOT_MATCHED_BY_SOURCE") {
      parsed.match_type = MergeWhenClause::MatchType::kNotMatchedBySource;
    } else if (match == "match_type=MATCHED") {
      parsed.match_type = MergeWhenClause::MatchType::kMatched;
    } else {
      return AstError<std::unique_ptr<Statement>>(
          "GoogleSQL AST: unknown MERGE match type " + match);
    }
    const GoogleSqlAstNode* action_node = clause_node->Child("MergeAction");
    if (action_node == nullptr) {
      return AstError<std::unique_ptr<Statement>>(
          "GoogleSQL AST: bad MERGE action");
    }
    for (const auto& child : clause_node->children) {
      // Skip the action and the non-expression wrapper nodes (by identity /
      // kind, mirroring the UPDATE/DELETE WHERE candidate scans). Breaking
      // here dropped the search condition whenever a Location/Hint preceded
      // it, so `WHEN MATCHED AND <pred>` behaved like an unconditional WHEN.
      if (child.get() == action_node || child->kind == "Location" ||
          child->kind == "Hint" || child->kind == "Alias") {
        continue;
      }
      // Search conditions precede the action; at most one condition node.
      Expression condition;
      ASSIGN_OR_RETURN(Expression, merge_cond_tmp, (VisitExpression(*child)));
      condition = std::move(merge_cond_tmp);
      parsed.condition = std::move(condition);
      break;
    }
    const std::string& action_kind = action_node->detail;
    if (action_kind == "UPDATE") {
      if (parsed.match_type != MergeWhenClause::MatchType::kMatched &&
          parsed.match_type !=
              MergeWhenClause::MatchType::kNotMatchedBySource) {
        return AstError<std::unique_ptr<Statement>>(
            "GoogleSQL AST: MERGE WHEN [NOT] MATCHED [BY TARGET] cannot "
            "UPDATE");
      }
      parsed.action.kind = MergeActionKind::kUpdate;
      const GoogleSqlAstNode* items = action_node->Child("UpdateItemList");
      if (items == nullptr) {
        return AstError<std::unique_ptr<Statement>>(
            "GoogleSQL AST: bad MERGE UPDATE SET");
      }
      const auto update_items = items->Children("UpdateItem");
      parsed.action.set_clause.reserve(update_items.size());
      for (const GoogleSqlAstNode* item : update_items) {
        const GoogleSqlAstNode* assignment = item->Child("UpdateSetValue");
        if (assignment == nullptr || assignment->children.size() < 2) {
          return AstError<std::unique_ptr<Statement>>(
              "GoogleSQL AST: bad MERGE UPDATE SET item");
        }
        const GoogleSqlAstNode* target_column = assignment->children[0].get();
        if (target_column->kind != "PathExpression") {
          return AstError<std::unique_ptr<Statement>>(
              "GoogleSQL AST: MERGE UPDATE SET target must be a column");
        }
        ASSIGN_OR_RETURN(std::string, merge_col_tmp, Path(*target_column));
        std::string column_path = std::move(merge_col_tmp);
        if (column_path.find('.') != std::string::npos) {
          return AstError<std::unique_ptr<Statement>>(
              "GoogleSQL AST: MERGE UPDATE SET does not support dotted "
              "field targets");
        }
        Expression value;
        ASSIGN_OR_RETURN(Expression, merge_val_tmp,
                         (VisitExpression(*assignment->children[1].get())));
        value = std::move(merge_val_tmp);
        parsed.action.set_clause.emplace_back(ColumnName("", column_path),
                                              std::move(value));
      }
    } else if (action_kind == "DELETE") {
      if (parsed.match_type != MergeWhenClause::MatchType::kMatched &&
          parsed.match_type !=
              MergeWhenClause::MatchType::kNotMatchedBySource) {
        return AstError<std::unique_ptr<Statement>>(
            "GoogleSQL AST: MERGE WHEN [NOT] MATCHED [BY TARGET] cannot "
            "DELETE");
      }
      parsed.action.kind = MergeActionKind::kDelete;
    } else if (action_kind == "INSERT") {
      if (parsed.match_type !=
          MergeWhenClause::MatchType::kNotMatchedByTarget) {
        return AstError<std::unique_ptr<Statement>>(
            "GoogleSQL AST: MERGE WHEN MATCHED / BY SOURCE cannot INSERT");
      }
      parsed.action.kind = MergeActionKind::kInsert;
      if (const GoogleSqlAstNode* columns = action_node->Child("ColumnList")) {
        for (const GoogleSqlAstNode* identifier :
             columns->Children("Identifier")) {
          ASSIGN_OR_RETURN(std::string, merge_ident_tmp,
                           (Identifier(*identifier)));
          parsed.action.insert_columns.push_back(std::move(merge_ident_tmp));
        }
      }
      const GoogleSqlAstNode* row = action_node->Child("InsertValuesRow");
      if (row == nullptr) {
        return AstError<std::unique_ptr<Statement>>(
            "GoogleSQL AST: MERGE INSERT ... SELECT is not supported");
      }
      if (row->children.empty()) {
        // `THEN INSERT ROW` (no explicit columns/values) means "copy the whole
        // source row", which this MERGE IR cannot express. Silently accepting
        // it would insert an all-NULL ghost row.
        return AstError<std::unique_ptr<Statement>>(
            "GoogleSQL AST: MERGE INSERT ROW (source-row copy) is not "
            "supported");
      }
      for (const auto& value : row->children) {
        Expression expression;
        ASSIGN_OR_RETURN(Expression, merge_expr_tmp, (VisitExpression(*value)));
        expression = std::move(merge_expr_tmp);
        parsed.action.insert_values.push_back(std::move(expression));
      }
    } else {
      return AstError<std::unique_ptr<Statement>>(
          "GoogleSQL AST: unknown MERGE action " + action_kind);
    }
    clauses.push_back(std::move(parsed));
  }
  auto statement = std::make_unique<MergeStatement>(
      std::move(merge_target), std::move(source), std::move(source_alias),
      std::move(on_condition));
  statement->SetTargetAlias(std::move(target_alias));
  statement->SetClauses(std::move(clauses));
  return statement;
}

}  // namespace tinylamb::ast_visitor_detail
