/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "query/sql_template.hpp"

#include <algorithm>
#include <array>
#include <cctype>
#include <cerrno>
#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/set_operation.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/interval_expression.hpp"
#include "expression/lambda_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/statement.hpp"
#include "type/column_name.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"
#include "type/vector.hpp"

namespace tinylamb {
namespace {

bool IsIdentChar(unsigned char c) {
  return std::isalnum(c) != 0 || c == '_' || c == '$';
}

bool TryParseDouble(std::string_view token, double* out) {
  // strtod preserves the old decimal and range behavior, including ERANGE
  // for underflow. Most tokens fit on the stack. Very long literals still
  // use the same parser with an owned NUL-terminated buffer.
  std::array<char, 64> stack{};
  std::string fallback;
  const char* text = nullptr;
  if (token.size() < stack.size()) {
    token.copy(stack.data(), token.size());
    stack[token.size()] = '\0';
    text = stack.data();
  } else {
    fallback = token;
    text = fallback.c_str();
  }
  char* end = nullptr;
  errno = 0;
  const double parsed = std::strtod(text, &end);
  if (errno == ERANGE || end == text || end != text + token.size()) {
    return false;
  }
  *out = parsed;
  return true;
}

bool TryParseInt64(std::string_view token, int64_t* out) {
  const auto result =
      std::from_chars(token.data(), token.data() + token.size(), *out);
  return result.ec == std::errc{} && result.ptr == token.data() + token.size();
}

bool KeywordAt(std::string_view sql, size_t pos, std::string_view keyword) {
  if (pos + keyword.size() > sql.size()) {
    return false;
  }
  for (size_t i = 0; i < keyword.size(); ++i) {
    if (AsciiToUpper(sql[pos + i]) != keyword[i]) {
      return false;
    }
  }
  const bool start_ok =
      pos == 0 || !IsIdentChar(static_cast<unsigned char>(sql[pos - 1]));
  const bool end_ok =
      pos + keyword.size() == sql.size() ||
      !IsIdentChar(static_cast<unsigned char>(sql[pos + keyword.size()]));
  return start_ok && end_ok;
}

bool SkipBindConstant(const Value& value) {
  return value.IsNull() || value.type == ValueType::kNull ||
         (value.type != ValueType::kInt64 && value.type != ValueType::kDouble &&
          value.type != ValueType::kVarChar && value.type != ValueType::kDate &&
          !value.IsBytes());
}

// Visitor-synthesized function calls carry structural constant arguments
// (operators, quantifier modes, field names, unit names) that have no
// counterpart in the SQL text.  The text-driven extractor never emits them,
// so binding must pass them through verbatim; treating them as bindable
// literals shifts every later parameter and silently rewrites operator or
// field-name slots into user data.
StatusOr<Expression> BindExpression(const Expression& expression,
                                    const std::vector<Value>& parameters,
                                    size_t* index);

StatusOr<NamedExpression> BindNamed(
    const NamedExpression&
        item,  // NOLINT(misc-no-recursion) // Recursive expression-tree binding
               // by design; trees are parser-bounded in depth.
    const std::vector<Value>& parameters, size_t* index) {
  ASSIGN_OR_RETURN(Expression, bound_expr,
                   (BindExpression(item.expression, parameters, index)));
  NamedExpression out{item.name, std::move(bound_expr)};
  if (item.star_modifiers) {
    auto modifiers = std::make_shared<StarModifiers>(*item.star_modifiers);
    for (StarReplaceItem& replace : modifiers->replace_items) {
      ASSIGN_OR_RETURN(Expression, bound_replace,
                       (BindExpression(replace.expression, parameters, index)));
      replace.expression = std::move(bound_replace);
    }
    out.star_modifiers = std::move(modifiers);
  }
  return out;
}

StatusOr<std::shared_ptr<SelectStatement>> BindSelect(
    const SelectStatement& select, const std::vector<Value>& parameters,
    size_t* index);

StatusOr<Expression> BindExpressionImpl(
    const Expression&
        expression,  // NOLINT(misc-no-recursion) // Recursive expression-tree
                     // binding by design; trees are parser-bounded in depth.
    const std::vector<Value>& parameters, size_t* index) {
  if (!expression) {
    return expression;
  }
  switch (expression->Type()) {
    case TypeTag::kConstantValue: {
      const Value current = expression->AsConstantValue().GetValue();
      if (SkipBindConstant(current)) {
        return expression;
      }
      if (*index >= parameters.size()) {
        return Status(Status::kInvalidArgument,
                      "SQL template parameter underflow at index " +
                          std::to_string(*index) + " (parameters size " +
                          std::to_string(parameters.size()) + ")");
      }
      Value parameter = parameters[(*index)++];
      // The extractor reads `date '...'` from the SQL text as a bare string and
      // would otherwise degrade the typed DATE constant into a VARCHAR.  Keep
      // the cached tree type-correct so later binds (and the interpreter) see a
      // DATE, not a string.  TryDate keeps the parse failure inside StatusOr:
      // this binder sits on Prepare's Status boundary, where the EXC-SHIM
      // Value::Date would otherwise leak a std::runtime_error.
      if (current.type == ValueType::kDate &&
          parameter.type == ValueType::kVarChar) {
        ASSIGN_OR_RETURN(Value, parsed_date,
                         (Value::TryDate(parameter.value.varchar_value)));
        parameter = std::move(parsed_date);
      }
      // The fingerprint collapses date literals and plain strings into the
      // same '?' slot. The forward direction is repaired above; the reverse
      // (cached string constant, new SQL carries a date literal) would
      // silently swap the comparison type, so reject it -- the engine falls
      // back to parsing the statement verbatim. The scanner only normalizes
      // TIMESTAMP text; DATE literals become plain VARCHAR parameters, so
      // this reverse-direction guard is unreachable from ExtractSqlTemplate
      // today. It protects hand-built binding calls; keep it in sync if
      // parameter typing changes.
      if (current.type == ValueType::kVarChar &&
          parameter.type == ValueType::kDate) {
        return Status(Status::kInvalidArgument,
                      "SQL template literal type mismatch: date "
                      "literal bound into a string slot");
      }
      if (current.IsBytes() != parameter.IsBytes()) {
        return Status(Status::kInvalidArgument,
                      "SQL template literal type mismatch: bytes/non-bytes");
      }
      // Only a VARCHAR literal can carry a text domain.  The cached
      // constant's domain must not be inherited by a rebound INT64/DOUBLE/
      // DATE value (e.g. after the DATE repair above), which would stamp a
      // stale type interpretation on the new statement.  TIMESTAMP/STRING
      // literals are distinguished by their own text in the fingerprint, so
      // two different domains never share one template in the first place.
      const TextDomain domain =
          parameter.type == ValueType::kVarChar
              ? expression->AsConstantValue().GetTextDomain()
              : TextDomain::kUnspecified;
      if (domain == TextDomain::kTimestamp &&
          parameter.type == ValueType::kVarChar) {
        std::optional<std::string> normalized =
            NormalizeTimestampText(std::string(parameter.value.varchar_value));
        if (!normalized.has_value()) {
          return Status(Status::kInvalidArgument,
                        "SQL template invalid TIMESTAMP literal");
        }
        parameter = Value(std::move(*normalized));
      }
      return std::make_shared<ConstantValue>(std::move(parameter), domain);
    }
    case TypeTag::kColumnValue:
      return ColumnValueExp(expression->AsColumnValue().GetColumnName());
    case TypeTag::kBinaryExp: {
      const auto& binary = expression->AsBinaryExpression();
      ASSIGN_OR_RETURN(Expression, left,
                       (BindExpression(binary.Left(), parameters, index)));
      ASSIGN_OR_RETURN(Expression, right,
                       (BindExpression(binary.Right(), parameters, index)));
      return BinaryExpressionExp(std::move(left), binary.Op(),
                                 std::move(right));
    }
    case TypeTag::kUnaryExp: {
      const auto& unary = expression->AsUnaryExpression();
      ASSIGN_OR_RETURN(Expression, h_child,
                       (BindExpression(unary.Child(), parameters, index)));
      return UnaryExpressionExp(std::move(h_child), unary.Op());
    }
    case TypeTag::kAggregateExp: {
      const auto& aggregate = expression->AsAggregateExpression();
      // Rebuild every expression-bearing attribute in SQL text order:
      // argument list -> WHERE -> HAVING modifier -> inner ORDER BY.
      // Rebuilding only type/child/distinct silently dropped
      // `AGG(arg WHERE cond)` filters (plus inner ordering, limits and
      // extra arguments) on every template-cache hit.
      Expression child;
      if (aggregate.Child()) {
        ASSIGN_OR_RETURN(
            Expression, h_agg,
            (BindExpression(aggregate.Child(), parameters, index)));
        child = std::move(h_agg);
      }
      auto bound = std::make_shared<AggregateExpression>(
          aggregate.GetType(), std::move(child), aggregate.Distinct());
      bound->SetNullHandling(aggregate.GetNullHandling());
      if (aggregate.SecondaryArg()) {
        ASSIGN_OR_RETURN(
            Expression, h_sec,
            (BindExpression(aggregate.SecondaryArg(), parameters, index)));
        bound->SetSecondaryArg(std::move(h_sec));
      }
      if (!aggregate.TrailingArgs().empty()) {
        std::vector<Expression> trailing;
        trailing.reserve(aggregate.TrailingArgs().size());
        for (const Expression& extra : aggregate.TrailingArgs()) {
          if (!extra) {
            trailing.emplace_back();
            continue;
          }
          ASSIGN_OR_RETURN(Expression, h_tr,
                           (BindExpression(extra, parameters, index)));
          trailing.push_back(std::move(h_tr));
        }
        bound->SetTrailingArgs(std::move(trailing));
      }
      if (aggregate.HasWhereFilter()) {
        ASSIGN_OR_RETURN(
            Expression, h_wf,
            (BindExpression(aggregate.WhereFilter(), parameters, index)));
        bound->SetWhereFilter(std::move(h_wf));
      }
      if (aggregate.Having() != AggregateHavingModifier::kNone) {
        ASSIGN_OR_RETURN(
            Expression, h_hc,
            (BindExpression(aggregate.HavingCondition(), parameters, index)));
        bound->SetHaving(aggregate.Having(), std::move(h_hc));
      }
      if (!aggregate.InnerOrderBy().empty()) {
        std::vector<WindowOrderTerm> order;
        order.reserve(aggregate.InnerOrderBy().size());
        for (const WindowOrderTerm& term : aggregate.InnerOrderBy()) {
          ASSIGN_OR_RETURN(
              Expression, h_ob,
              (BindExpression(term.expression, parameters, index)));
          WindowOrderTerm bound_term = term;
          bound_term.expression = std::move(h_ob);
          order.push_back(std::move(bound_term));
        }
        bound->SetInnerOrderBy(std::move(order));
      }
      if (aggregate.InnerLimit().has_value()) {
        bound->SetInnerLimit(aggregate.InnerLimit());
      }
      if (aggregate.HasInnerGroupBy()) {
        std::vector<Expression> group_by;
        group_by.reserve(aggregate.InnerGroupBy().size());
        for (const Expression& key : aggregate.InnerGroupBy()) {
          ASSIGN_OR_RETURN(Expression, h_gb,
                           (BindExpression(key, parameters, index)));
          group_by.push_back(std::move(h_gb));
        }
        bound->SetInnerGroupBy(std::move(group_by));
      }
      bound->SetArrayElementSqlType(aggregate.ArrayElementSqlType());
      return Expression{std::move(bound)};
    }
    case TypeTag::kCaseExp: {
      const auto& searched = expression->AsCaseExpression();
      std::vector<std::pair<Expression, Expression>> clauses;
      clauses.reserve(searched.when_clauses_.size());
      for (const auto& clause : searched.when_clauses_) {
        ASSIGN_OR_RETURN(Expression, hv7531_0,
                         (BindExpression(clause.first, parameters, index)));
        Expression when = std::move(hv7531_0);
        ASSIGN_OR_RETURN(Expression, hv7606_0,
                         (BindExpression(clause.second, parameters, index)));
        Expression then = std::move(hv7606_0);
        clauses.emplace_back(std::move(when), std::move(then));
      }
      ASSIGN_OR_RETURN(
          Expression, h_else,
          (BindExpression(searched.else_clause_, parameters, index)));
      return CaseExpressionExp(std::move(clauses), std::move(h_else));
    }
    case TypeTag::kInExp: {
      const auto& in = expression->AsInExpression();
      ASSIGN_OR_RETURN(Expression, child,
                       (BindExpression(in.child_, parameters, index)));
      std::vector<Expression> list;
      list.reserve(in.list_.size());
      for (const Expression& item : in.list_) {
        ASSIGN_OR_RETURN(Expression, hv8164_0,
                         (BindExpression(item, parameters, index)));
        list.push_back(std::move(hv8164_0));
      }
      return InExpressionExp(std::move(child), std::move(list));
    }
    case TypeTag::kFunctionCallExp: {
      const auto& call = expression->AsFunctionCallExpression();
      const std::string& func = call.FuncName();
      const size_t struct_width = StructJsonFieldWidth(call);
      std::vector<Expression> args;
      args.reserve(call.Args().size());
      for (size_t i = 0; i < call.Args().size(); ++i) {
        if (IsStructuralCallArg(func, i, struct_width)) {
          args.push_back(call.Args()[i]);
        } else {
          ASSIGN_OR_RETURN(Expression, h_arg,
                           (BindExpression(call.Args()[i], parameters, index)));
          args.push_back(std::move(h_arg));
        }
      }
      return FunctionCallExp(call.FuncName(), std::move(args));
    }
    case TypeTag::kArrayExp: {
      const auto& array = expression->AsArrayExpression();
      std::vector<Expression> elements;
      elements.reserve(array.Elements().size());
      for (const Expression& element : array.Elements()) {
        ASSIGN_OR_RETURN(Expression, hv9098_0,
                         (BindExpression(element, parameters, index)));
        elements.push_back(std::move(hv9098_0));
      }
      return ArrayExpressionExp(std::move(elements), array.ElementSqlType());
    }
    case TypeTag::kQueryExp: {
      const auto& query = expression->AsQueryExpression();
      // Text order inside "test IN (SELECT ...)": the tested expression comes
      // first, the subquery body afterwards.
      ASSIGN_OR_RETURN(Expression, test,
                       (BindExpression(query.Test(), parameters, index)));
      ASSIGN_OR_RETURN(std::shared_ptr<SelectStatement>, subquery,
                       (BindSelect(*query.Query(), parameters, index)));
      // Carry the quantifier op/mode across template rebinding (Bug 60):
      // the 4-arg constructor silently downgraded
      // `x op ANY/ALL (sub)` to plain IN membership.
      auto bound = std::make_shared<QueryExpression>(
          std::move(subquery), std::move(test), query.Exists(), query.Negated(),
          query.Op(), query.Mode());
      // Preserve ARRAY(SELECT ...) semantics across template rebinding,
      // including the static element-type annotation: dropping it makes the
      // second execution of the same SQL re-infer the element type from the
      // produced values, diverging from the first (cached-tree) run.
      bound->SetArrayResult(query.ArrayResult());
      bound->SetArrayElementSqlType(query.ArrayElementSqlType());
      return Expression{bound};
    }
    case TypeTag::kIntervalExp: {
      const auto& interval = expression->AsIntervalExpression();
      // Keep the quoted amount text: Amount() is the folded integer and a
      // quoted fractional value (INTERVAL '1.5' HOUR) would otherwise be
      // reinterpreted as 1 on a template replay.
      return IntervalExpressionExp(interval.Amount(), interval.Unit(),
                                   interval.RawAmount());
    }
    case TypeTag::kCastExp: {
      const auto& cast = expression->AsCastExpression();
      ASSIGN_OR_RETURN(Expression, child,
                       (BindExpression(cast.Child(), parameters, index)));
      return std::make_shared<CastExpression>(
          std::move(child), cast.TargetTypeName(), cast.ReturnNullOnError());
    }
    case TypeTag::kWindowFunctionExp: {
      // P363/432: every sub-expression of a window call appears in SQL text
      // order below (args, AGG(x WHERE ...), in-call ORDER BY, PARTITION BY,
      // ORDER BY, frame start, frame end), and the text extractor already
      // parameterized their literals (frame offsets, LAG(x, 2, 0) ...). The
      // old default arm shared the subtree consuming zero parameters, so any
      // statement with a parameterized window literal permanently missed the
      // template cache (global count check at BindStatementLiterals).
      const auto& window = expression->AsWindowFunctionCallExpression();
      auto bound = std::make_shared<WindowFunctionCallExpression>();
      bound->function = window.function;
      bound->args.reserve(window.args.size());
      for (const Expression& arg : window.args) {
        ASSIGN_OR_RETURN(Expression, bound_arg,
                         (BindExpression(arg, parameters, index)));
        bound->args.push_back(std::move(bound_arg));
      }
      if (window.where_filter != nullptr) {
        ASSIGN_OR_RETURN(
            Expression, bound_filter,
            (BindExpression(window.where_filter, parameters, index)));
        bound->where_filter = std::move(bound_filter);
      }
      bound->distinct = window.distinct;
      bound->inner_order_by.reserve(window.inner_order_by.size());
      for (const WindowOrderTerm& term : window.inner_order_by) {
        ASSIGN_OR_RETURN(Expression, bound_term,
                         (BindExpression(term.expression, parameters, index)));
        bound->inner_order_by.push_back(
            WindowOrderTerm{.expression = std::move(bound_term),
                            .ascending = term.ascending,
                            .nulls_first = term.nulls_first});
      }
      bound->inner_limit = window.inner_limit;
      bound->partition_by.reserve(window.partition_by.size());
      for (const Expression& key : window.partition_by) {
        ASSIGN_OR_RETURN(Expression, bound_key,
                         (BindExpression(key, parameters, index)));
        bound->partition_by.push_back(std::move(bound_key));
      }
      bound->order_by.reserve(window.order_by.size());
      for (const WindowOrderTerm& term : window.order_by) {
        ASSIGN_OR_RETURN(Expression, bound_term,
                         (BindExpression(term.expression, parameters, index)));
        bound->order_by.push_back(
            WindowOrderTerm{.expression = std::move(bound_term),
                            .ascending = term.ascending,
                            .nulls_first = term.nulls_first});
      }
      bound->frame_unit = window.frame_unit;
      for (size_t side = 0; side < 2; ++side) {
        const WindowFrameBound& source =
            side == 0 ? window.frame_start : window.frame_end;
        WindowFrameBound target;
        target.type = source.type;
        if (source.offset != nullptr) {
          ASSIGN_OR_RETURN(Expression, bound_offset,
                           (BindExpression(source.offset, parameters, index)));
          target.offset = std::move(bound_offset);
        }
        (side == 0 ? bound->frame_start : bound->frame_end) = std::move(target);
      }
      bound->has_frame = window.has_frame;
      bound->exclusion = window.exclusion;
      bound->respect_nulls = window.respect_nulls;
      bound->ignore_nulls = window.ignore_nulls;
      return Expression{std::move(bound)};
    }
    case TypeTag::kLambdaExp: {
      // P363/432: the extractor parameterizes literals inside the lambda
      // body (ARRAY_FIND((x) -> x > 5, ...)); bind the body so the
      // consumption count matches the text.
      const auto& lambda = expression->AsLambdaExpression();
      ASSIGN_OR_RETURN(Expression, bound_body,
                       (BindExpression(lambda.Body(), parameters, index)));
      return std::make_shared<LambdaExpression>(lambda.Parameters(),
                                                std::move(bound_body));
    }
    default:
      // Unhandled expression kinds return the cached tree's subtree SHARED
      // (not cloned). Consumers of THIS template tree must treat it as
      // read-only or the aliasing silently corrupts the cache. Note the
      // compiled-plan cache uses a separate, thread-local transactionally
      // bound tree; do not assume "all expression trees are immutable" as a
      // global invariant when merging the two filling paths.
      return expression;
  }
}

StatusOr<Expression> BindExpression(
    const Expression&
        expression,  // NOLINT(misc-no-recursion) // Recursive expression-tree
                     // binding by design; trees are parser-bounded in depth.
    const std::vector<Value>& parameters, size_t* index) {
  const size_t saved_index = *index;
  StatusOr<Expression> result =
      BindExpressionImpl(expression, parameters, index);
  if (!result.HasValue()) {
    *index = saved_index;
  }
  return result;
}

// Binding must consume parameters in SQL text order -- the order
// ExtractSqlTemplate emits them: WITH -> DISTINCT ON keys -> SELECT list ->
// FROM/JOIN conditions -> WHERE -> GROUP BY -> HAVING -> QUALIFY -> ORDER BY
// -> UNION ALL branches.  Binding clauses in any other order silently swaps
// parameters between clauses of same-fingerprint statements.

// `WITH DEPTH ... BETWEEN <lower> AND <upper>` keeps its bounds in the CTE's
// metadata, but each bound written as an integer literal is still a literal in
// the text, so ExtractSqlTemplate counted it as a parameter.  Consume it here
// in text order; an UNBOUNDED side contributes no parameter.
StatusOr<int64_t> BindDepthBound(bool is_literal, int64_t fallback,
                                 const std::vector<Value>& parameters,
                                 size_t* index) {
  if (!is_literal) {
    return fallback;
  }
  if (*index >= parameters.size()) {
    return Status(Status::kInvalidArgument,
                  "SQL template parameter underflow at index " +
                      std::to_string(*index) + " (parameters size " +
                      std::to_string(parameters.size()) + ")");
  }
  const Value& value = parameters[(*index)++];
  if (value.type != ValueType::kInt64) {
    return Status(Status::kInvalidArgument,
                  "SQL template WITH DEPTH bound is not an integer");
  }
  return value.value.int_value;
}

StatusOr<RecursiveDepthSpec> BindRecursiveDepth(
    const RecursiveDepthSpec& depth, const std::vector<Value>& parameters,
    size_t* index) {
  RecursiveDepthSpec bound = depth;
  ASSIGN_OR_RETURN(
      int64_t, lower,
      (BindDepthBound(depth.lower_is_literal, depth.lower, parameters, index)));
  bound.lower = lower;
  ASSIGN_OR_RETURN(
      int64_t, upper,
      (BindDepthBound(depth.upper_is_literal, depth.upper, parameters, index)));
  bound.upper = upper;
  return bound;
}

StatusOr<std::shared_ptr<SelectStatement>>
BindSelect(  // NOLINT(misc-no-recursion) // Recursive statement-tree binding by
             // design; trees are parser-bounded in depth.
    const SelectStatement& select, const std::vector<Value>& parameters,
    size_t* index) {
  std::vector<std::pair<std::string, std::shared_ptr<SelectStatement>>> withs;
  withs.reserve(select.WithQueries().size());
  // Depth specs are bound with their body (that is where their parameters
  // sit) but applied once `result` exists.
  std::vector<std::pair<std::string, RecursiveDepthSpec>> depths;
  {
    // T2540: bind CTE bodies in DECLARATION order.  WithQueries() is an
    // unordered_map, but the parser records declaration order in
    // WithQueryOrder(), and ExtractSqlTemplate emits parameters strictly
    // left-to-right in the text -- where bodies appear in declaration
    // order.  Binding by sorted name rebuilt with_query_order_
    // alphabetically, so select_rewrites (which reads WithQueryOrder() as
    // "deterministic declaration order for reproducible plans") could
    // lift/inline CTEs differently on a template-cache hit than on the
    // first execution even though the bound values were correct.
    std::vector<std::string> names = select.WithQueryOrder();
    names.reserve(select.WithQueries().size());
    std::erase_if(names, [&](const std::string& name) {
      return !select.WithQueries().contains(name);
    });
    for (const auto& [name, query] : select.WithQueries()) {
      if (std::find(names.begin(), names.end(), name) == names.end()) {
        // Defensive: a map entry the order vector never saw (hand-built
        // statement).  Bind it after the ordered ones, deterministically.
        names.push_back(name);
      }
    }
    // Bind the declaration order once: copying the vector inside the
    // comparator would allocate O(n log n) times for templates with many CTEs.
    const std::vector<std::string>& order = select.WithQueryOrder();
    std::stable_sort(
        names.begin(), names.end(),
        [&](const std::string& left, const std::string& right) {
          // keep ordered-prefix stable, sort the tail only
          const auto li = std::find(order.begin(), order.end(), left);
          const auto ri = std::find(order.begin(), order.end(), right);
          if (li == order.end() && ri == order.end()) {
            return left < right;
          }
          if (li == order.end()) {
            return false;
          }
          if (ri == order.end()) {
            return true;
          }
          return li < ri;
        });
    for (const std::string& name : names) {
      const auto body = select.WithQueries().find(name);
      if (body == select.WithQueries().end() || body->second == nullptr) {
        return StatusError(StatusCode::kInvalidArgument,
                           "SQL template CTE has no body: " + name);
      }
      ASSIGN_OR_RETURN(std::shared_ptr<SelectStatement>, bound,
                       BindSelect(*body->second, parameters, index));
      withs.emplace_back(name, std::move(bound));
      if (const RecursiveDepthSpec* depth = select.RecursiveDepthOf(name)) {
        // The depth modifier follows the body in the text, so its bounds are
        // the next parameters -- before the main SELECT's.
        ASSIGN_OR_RETURN(RecursiveDepthSpec, rebound_depth,
                         (BindRecursiveDepth(*depth, parameters, index)));
        depths.emplace_back(name, std::move(rebound_depth));
      }
    }
  }
  // The WITH bodies are bound; everything from here to the branch list is the
  // statement's own head.  The set-operation tree holds a second view of that
  // head (see below), which has to be bound from this same parameter range.
  const size_t head_begin = *index;

  std::vector<Expression> bound_distinct_on;
  if (select.HasDistinctOn()) {
    // DISTINCT ON keys sit immediately after SELECT in the SQL text -- before
    // the select list -- so bind them first to keep parameter consumption in
    // text order (ExtractSqlTemplate emits strictly left-to-right).
    bound_distinct_on.reserve(select.DistinctOn().size());
    for (const Expression& item : select.DistinctOn()) {
      ASSIGN_OR_RETURN(Expression, hv18863_0,
                       (BindExpression(item, parameters, index)));
      bound_distinct_on.push_back(std::move(hv18863_0));
    }
  }

  std::vector<NamedExpression> items;
  items.reserve(select.SelectList().size());
  for (const NamedExpression& item : select.SelectList()) {
    ASSIGN_OR_RETURN(NamedExpression, hv16537_0,
                     (BindNamed(item, parameters, index)));
    items.push_back(std::move(hv16537_0));
  }

  std::vector<SelectSource> sources;
  sources.reserve(select.Sources().size());
  for (const SelectSource& source : select.Sources()) {
    SelectSource copied = source;
    if (source.query) {
      ASSIGN_OR_RETURN(std::shared_ptr<SelectStatement>, hv16794_0,
                       (BindSelect(*source.query, parameters, index)));
      copied.query = std::move(hv16794_0);
    }
    if (source.sample) {
      TableSampleSpec sample = *source.sample;
      ASSIGN_OR_RETURN(Expression, size,
                       (BindExpression(sample.size, parameters, index)));
      sample.size = std::move(size);
      for (Expression& partition : sample.partition_by) {
        ASSIGN_OR_RETURN(Expression, bound_partition,
                         (BindExpression(partition, parameters, index)));
        partition = std::move(bound_partition);
      }
      if (sample.repeatable_seed) {
        ASSIGN_OR_RETURN(
            Expression, seed,
            (BindExpression(*sample.repeatable_seed, parameters, index)));
        sample.repeatable_seed = std::move(seed);
      }
      copied.sample = std::move(sample);
    }
    // UNNEST array constructors are expressions too: ExtractSqlTemplate
    // parameterizes their literals, so BindSelect must consume those
    // parameters in the same text order or every later binding shifts.
    ASSIGN_OR_RETURN(Expression, bound_unnest,
                     (BindExpression(source.unnest, parameters, index)));
    copied.unnest = std::move(bound_unnest);
    ASSIGN_OR_RETURN(
        Expression, hv16867_0,
        (BindExpression(source.join_condition, parameters, index)));
    copied.join_condition = std::move(hv16867_0);
    sources.push_back(std::move(copied));
  }
  ASSIGN_OR_RETURN(Expression, hv17007_0,
                   (BindExpression(select.WhereClause(), parameters, index)));
  Expression where = std::move(hv17007_0);

  std::vector<Expression> group;
  group.reserve(select.GroupBy().size());
  const auto& group_ordinals = select.GroupByOrdinals();
  for (size_t i = 0; i < select.GroupBy().size(); ++i) {
    const Expression& item = select.GroupBy()[i];
    if (select.IsGroupAll()) {
      // The GROUP BY () key is the visitor's synthesized `0` placeholder
      // (added after every literal in the SQL text), so the text-driven
      // extractor has no matching parameter: re-synthesize it instead of
      // consuming one, and carry the marker (below).
      group.push_back(ConstantValueExp(Value(int64_t{0})));
      continue;
    }
    const size_t ord = i < group_ordinals.size() ? group_ordinals[i] : 0;
    if (ord > 0) {
      // The SQL spelled an integer ordinal (`GROUP BY 1`), so the parameter
      // list holds the ordinal literal, NOT the constants inside the cloned
      // SELECT-list expression. Consume the ordinal parameter, verify it
      // matches this template's ordinal, and reuse the already-bound SELECT
      // item expression.
      if (*index >= parameters.size()) {
        return Status(Status::kInvalidArgument,
                      "SQL template parameter underflow");
      }
      const Value& ord_param = parameters[(*index)++];
      if (ord_param.type != ValueType::kInt64 ||
          std::cmp_not_equal(ord_param.value.int_value, ord) ||
          ord > items.size() || !items[ord - 1].expression) {
        return Status(Status::kNotImplemented,
                      "GROUP BY ordinal mismatch in SQL template");
      }
      group.push_back(items[ord - 1].expression);
      continue;
    }
    ASSIGN_OR_RETURN(Expression, hv17214_0,
                     (BindExpression(item, parameters, index)));
    group.push_back(std::move(hv17214_0));
  }

  Expression having;
  if (select.Having()) {
    ASSIGN_OR_RETURN(Expression, hv17327_0,
                     (BindExpression(select.Having(), parameters, index)));
    having = std::move(hv17327_0);
  }

  // QUALIFY precedes ORDER BY in the SQL text (SELECT ... [QUALIFY ...]
  // [ORDER BY ...]), so bind it before the ORDER BY terms.
  Expression bound_qualify;
  if (select.Qualify()) {
    ASSIGN_OR_RETURN(Expression, hv18599_0,
                     (BindExpression(select.Qualify(), parameters, index)));
    bound_qualify = std::move(hv18599_0);
  }

  std::vector<SelectStatement::OrderByTerm> order;
  order.reserve(select.OrderBy().size());
  for (const auto& term : select.OrderBy()) {
    if (term.ordinal_resolved && term.resolved_ordinal > 0) {
      if (*index >= parameters.size()) {
        return Status(Status::kInvalidArgument,
                      "SQL template parameter underflow");
      }
      const Value& ord_param = parameters[(*index)++];
      if (ord_param.type != ValueType::kInt64 ||
          std::cmp_not_equal(ord_param.value.int_value,
                             term.resolved_ordinal) ||
          term.resolved_ordinal > items.size() ||
          !items[term.resolved_ordinal - 1].expression) {
        return Status(Status::kNotImplemented,
                      "ORDER BY ordinal mismatch in SQL template");
      }
      order.push_back({items[term.resolved_ordinal - 1].expression,
                       term.ascending, term.nulls_first, true,
                       term.resolved_ordinal});
      continue;
    }
    ASSIGN_OR_RETURN(Expression, hv17536_0,
                     (BindExpression(term.expression, parameters, index)));
    order.push_back({std::move(hv17536_0), term.ascending, term.nulls_first,
                     term.ordinal_resolved, term.resolved_ordinal});
  }

  auto result = std::make_shared<SelectStatement>(
      std::move(items), select.FromClause(), std::move(where), std::move(order),
      select.Limit(), select.Offset(), select.Distinct());
  // The constructor sets limit_ but not has_limit_; re-apply every clause the
  // re-bound statement must preserve, otherwise a template-cache hit rebuilds
  // a statement that silently drops LIMIT / QUALIFY / DISTINCT ON / WITH TIES
  // / AS STRUCT (the visitor's SubstituteInSelect copies all of these).
  result->SetLimit(select.HasLimit() ? std::optional<size_t>(select.Limit())
                                     : std::nullopt);
  for (const auto& [alias, table] : select.Aliases()) {
    result->AddAlias(alias, table);
  }
  result->SetSources(std::move(sources));
  if (!group.empty()) {
    result->SetGroupBy(std::move(group));
    if (!group_ordinals.empty()) {
      result->SetGroupByOrdinals(group_ordinals);
    }
  }
  // `GROUP BY ()` is a placeholder constant key plus this marker; a re-bind
  // that dropped it would replay group-all aggregates as 0 rows on empty
  // input (the visitor's SubstituteInSelect transcribes it too).
  result->SetGroupAll(select.IsGroupAll());
  if (having) {
    result->SetHaving(std::move(having));
  }
  if (bound_qualify) {
    result->SetQualify(std::move(bound_qualify));
  }
  if (!bound_distinct_on.empty()) {
    result->SetDistinctOn(std::move(bound_distinct_on));
  }
  result->SetWithTies(select.WithTies());
  result->SetGroupByAll(select.IsGroupByAll());
  result->SetAsStruct(select.AsStruct());
  const size_t head_end = *index;
  // UNION ALL branches appear after the main SELECT in SQL text, so bind
  // them last (after every main-select parameter) in branch order. Dropping
  // them silently shrank re-bound statements to their first branch.
  for (size_t branch_index = 0; branch_index < select.UnionAll().size();
       ++branch_index) {
    const SetOperationKind kind =
        branch_index < select.SetOperationKinds().size()
            ? select.SetOperationKinds()[branch_index]
            : SetOperationKind::kUnionAll;
    const SetOperationMatch match = branch_index < select.Matches().size()
                                        ? select.Matches()[branch_index]
                                        : SetOperationMatch{};
    ASSIGN_OR_RETURN(
        std::shared_ptr<SelectStatement>, hv19796_0,
        (BindSelect(*select.UnionAll()[branch_index], parameters, index)));
    result->AddSetOperation(kind, std::move(hv19796_0), match);
  }
  if (const auto& source_tree = select.GetSetOperationTree();
      source_tree != nullptr) {
    auto tree = std::make_shared<SetOperationTree>();
    tree->kinds = source_tree->kinds;
    tree->matches = source_tree->matches;
    tree->grouped = source_tree->grouped;
    tree->disjoint_ordered_by_head = source_tree->disjoint_ordered_by_head;
    // The visitor keeps two views of one set operation: the flat branch
    // vectors and this tree, and both hold the SAME branch nodes (plus a
    // pre-branch copy of the head as `first`).  Binding both views consumed
    // every literal twice -- a parameter underflow that kept every statement
    // with a set operation (recursive WITH bodies included) out of the
    // template cache.  Reuse the branches that were just bound and bind the
    // head copy from the parameters the head itself consumed.
    bool shares_branches =
        source_tree->first != nullptr && !select.UnionAll().empty() &&
        source_tree->branches.size() == select.UnionAll().size();
    for (size_t i = 0; shares_branches && i < source_tree->branches.size();
         ++i) {
      shares_branches =
          source_tree->branches[i].get() == select.UnionAll()[i].get();
    }
    if (shares_branches) {
      size_t scratch = head_begin;
      StatusOr<std::shared_ptr<SelectStatement>> bound_first =
          BindSelect(*source_tree->first, parameters, &scratch);
      if (!bound_first.HasValue() || scratch != head_end) {
        return Status(Status::kInvalidArgument,
                      "SQL template cannot re-bind the set operation tree");
      }
      tree->first = bound_first.MoveValue();
      tree->branches = result->UnionAll();
    } else if (source_tree->first != nullptr) {
      ASSIGN_OR_RETURN(std::shared_ptr<SelectStatement>, hv20027_0,
                       (BindSelect(*source_tree->first, parameters, index)));
      tree->first = std::move(hv20027_0);
      tree->branches.reserve(source_tree->branches.size());
      for (const auto& branch : source_tree->branches) {
        ASSIGN_OR_RETURN(std::shared_ptr<SelectStatement>, hv20383_0,
                         (BindSelect(*branch, parameters, index)));
        tree->branches.push_back(std::move(hv20383_0));
      }
    }
    result->SetSetOperationTree(std::move(tree));
  }
  if (select.UnionDistinct()) {
    result->MarkUnionDistinct(select.UnionByName());
  }
  if (select.HasExplicitMatches()) {
    result->SetExplicitMatches(true);
  }
  for (auto& [name, query] : withs) {
    // WITH RECURSIVE markers must survive a re-bind, or a template-cache hit
    // replays a recursive CTE as a plain one (the executor's work-table route
    // and the depth column both disappear).  The depth spec itself was bound
    // with the body above, where its parameters sit.
    if (select.IsRecursiveWith(name)) {
      result->AddRecursiveWithQuery(name, std::move(query));
    } else {
      result->AddWithQuery(name, std::move(query));
    }
  }
  for (auto& [name, depth] : depths) {
    result->SetRecursiveDepth(name, std::move(depth));
  }
  if (select.RequiresRelationalEvaluation()) {
    result->MarkComplex();
  }
  // FOR UPDATE is part of the statement's meaning, not a literal: a re-bind
  // that dropped it would replay the query as an unlocked read on every
  // template-cache hit.
  if (select.ForUpdate()) {
    result->SetForUpdate(true);
  }
  return result;
}

// Returns the end offset (exclusive) of the "$$"/"$tag$" opener at pos, or
// pos when the token is not a dollar-quote opener.
size_t DollarQuoteDelimiterEnd(std::string_view sql, size_t pos) {
  if (pos + 1 >= sql.size()) {
    return pos;
  }
  if (sql[pos + 1] == '$') {
    return pos + 2;
  }
  const auto first = static_cast<unsigned char>(sql[pos + 1]);
  if (std::isalpha(first) == 0 && first != '_') {
    return pos;
  }
  size_t j = pos + 1;
  while (j < sql.size() && sql[j] != '$' &&
         IsIdentChar(static_cast<unsigned char>(sql[j]))) {
    ++j;
  }
  if (j < sql.size() && sql[j] == '$') {
    return j + 1;
  }
  return pos;
}

// Copies a "..." or `...` identifier verbatim into the fingerprint, honoring
// doubled quote escapes.  Contents never reach the literal scanner, so an
// apostrophe inside an identifier cannot start a string parameter.
void AppendQuotedIdentifier(std::string_view sql, size_t& i,
                            std::string& fingerprint, std::string* expanded,
                            std::string* parsed_sql, char quote) {
  auto emit_char = [&](char ch) {
    fingerprint.push_back(ch);
    if (expanded != nullptr) {
      expanded->push_back(ch);
    }
    if (parsed_sql != nullptr) {
      parsed_sql->push_back(ch);
    }
  };
  emit_char(quote);
  ++i;
  while (i < sql.size()) {
    emit_char(sql[i]);
    if (sql[i] == quote) {
      ++i;
      if (i < sql.size() && sql[i] == quote) {
        emit_char(quote);
        ++i;
        continue;
      }
      return;
    }
    ++i;
  }
}

std::string QuoteSqlStringLiteral(std::string_view text) {
  std::string out;
  out.reserve(text.size() + 2U);
  out.push_back('\'');
  for (const unsigned char ch : text) {
    if (ch == '\0') {
      out += "\\x00";
    } else if (ch == '\'' || ch == '\\') {
      out.push_back('\\');
      out.push_back(static_cast<char>(ch));
    } else {
      out.push_back(static_cast<char>(ch));
    }
  }
  out.push_back('\'');
  return out;
}

std::string QuoteSqlBytesLiteral(std::string_view bytes) {
  static constexpr char kHex[] = "0123456789abcdef";
  std::string out;
  out.reserve(bytes.size() + 3U);
  out += "b'";
  for (const unsigned char ch : bytes) {
    if (ch == '\'' || ch == '\\') {
      out.push_back('\\');
      out.push_back(static_cast<char>(ch));
    } else if (ch >= 0x20U && ch <= 0x7eU) {
      out.push_back(static_cast<char>(ch));
    } else {
      out += "\\x";
      out.push_back(kHex[(ch >> 4U) & 0x0fU]);
      out.push_back(kHex[ch & 0x0fU]);
    }
  }
  out.push_back('\'');
  return out;
}

std::string QuoteBacktickIdentifier(std::string_view ident) {
  std::string out;
  out.reserve(ident.size() + 2U);
  out.push_back('`');
  for (const char ch : ident) {
    if (ch == '`') {
      out.push_back('`');
    }
    out.push_back(ch);
  }
  out.push_back('`');
  return out;
}

std::string FormatFiniteDoubleLiteral(double value) {
  std::array<char, 64> buf{};
  const auto res = std::to_chars(buf.data(), buf.data() + buf.size(), value,
                                 std::chars_format::general);
  std::string out =
      res.ec == std::errc{} ? std::string(buf.data(), res.ptr) : "0.0";
  if (out.find_first_of(".eE") == std::string::npos) {
    out += ".0";
  }
  return out;
}

// Forward declaration for recursive ARRAY/STRUCT SQL literal formatting.
std::string FormatValueAsSqlLiteral(  // NOLINT(misc-no-recursion)
    const Value& value);

std::string FormatValueAsSqlLiteral(  // NOLINT(misc-no-recursion)
    const Value& value) {
  if (value.IsNull() || value.type == ValueType::kNull) {
    return "NULL";
  }
  switch (value.type) {
    case ValueType::kNull:
      return "NULL";
    case ValueType::kInt64:
      return std::to_string(value.value.int_value);
    case ValueType::kDouble: {
      const double d = value.value.double_value;
      if (std::isnan(d)) {
        return "CAST('NaN' AS FLOAT64)";
      }
      if (!std::isfinite(d)) {
        return d > 0 ? "CAST('Infinity' AS FLOAT64)"
                     : "CAST('-Infinity' AS FLOAT64)";
      }
      return FormatFiniteDoubleLiteral(d);
    }
    case ValueType::kVarChar:
      return QuoteSqlStringLiteral(value.value.varchar_value);
    case ValueType::kBytes:
      if (value.IsVector()) {
        uint16_t dim = 0;
        if (PeekVectorDimension(value.value.varchar_value, &dim) ==
            Status::kSuccess) {
          StatusOr<std::string> formatted =
              FormatVectorText(value.value.varchar_value);
          if (formatted.HasValue()) {
            return "CAST(" + QuoteSqlStringLiteral(formatted.Value()) +
                   " AS VECTOR(" + std::to_string(dim) + "))";
          }
        }
      }
      return QuoteSqlBytesLiteral(value.value.varchar_value);
    case ValueType::kDate:
      return "DATE '" + value.AsString() + "'";
    case ValueType::kNumeric:
      return "NUMERIC '" + value.AsString() + "'";
    case ValueType::kArray: {
      std::string out = "[";
      const auto& elems = value.ArrayElements();
      for (size_t i = 0; i < elems.size(); ++i) {
        if (i > 0) {
          out += ", ";
        }
        out += FormatValueAsSqlLiteral(elems[i]);
      }
      out.push_back(']');
      return out;
    }
    case ValueType::kStruct: {
      std::string out = "STRUCT(";
      const auto& fields = value.StructFields();
      for (size_t i = 0; i < fields.size(); ++i) {
        if (i > 0) {
          out += ", ";
        }
        out += FormatValueAsSqlLiteral(fields[i].second);
        if (!fields[i].first.empty()) {
          out += " AS ";
          out += QuoteBacktickIdentifier(fields[i].first);
        }
      }
      out.push_back(')');
      return out;
    }
  }
  return "NULL";
}

// Tries to parse `$1..$N` at `pos` when `dollar_params != nullptr`. Returns:
// - `false` if `sql[pos]` does not form a valid `$digits` parameter token,
// - `true` and fills `zero_idx_out` & `token_end_out` if it is a `$N` token,
// - `Status::kInvalidArgument` if `$0` or out-of-range index.
StatusOr<bool> TryMatchDollarParamToken(std::string_view sql, size_t pos,
                                        const std::vector<Value>* dollar_params,
                                        size_t* zero_idx_out,
                                        size_t* token_end_out) {
  if (dollar_params == nullptr || pos + 1 >= sql.size() || sql[pos] != '$' ||
      std::isdigit(static_cast<unsigned char>(sql[pos + 1])) == 0) {
    return false;
  }
  if (pos > 0 && IsIdentChar(static_cast<unsigned char>(sql[pos - 1]))) {
    return false;
  }
  size_t end = pos + 1;
  while (end < sql.size() &&
         std::isdigit(static_cast<unsigned char>(sql[end])) != 0) {
    ++end;
  }
  if (end < sql.size() && IsIdentChar(static_cast<unsigned char>(sql[end]))) {
    return false;
  }
  size_t param_num = 0;
  const std::string_view digits = sql.substr(pos + 1, end - (pos + 1));
  const auto res =
      std::from_chars(digits.data(), digits.data() + digits.size(), param_num);
  if (res.ec != std::errc{} || res.ptr != digits.data() + digits.size() ||
      param_num == 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       "there is no parameter $" + std::string(digits));
  }
  if (param_num > dollar_params->size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "parameter index $" + std::string(digits) +
                           " out of range (have " +
                           std::to_string(dollar_params->size()) + ")");
  }
  *zero_idx_out = param_num - 1;
  *token_end_out = end;
  return true;
}

void AppendMaybeSeparatedMinus(std::string& out, std::string_view literal) {
  if (!literal.empty() && literal.front() == '-' && !out.empty() &&
      out.back() == '-') {
    out.push_back(' ');
  }
  out.append(literal);
}

struct RenderedDollarParam {
  std::string expanded_lit;
  std::string parse_lit;
  std::string fp_lit;
  std::optional<Value> bind_default;
};

RenderedDollarParam RenderDollarParamForSlot(const Value& val,
                                             bool after_timestamp_kw,
                                             bool allow_slot_binding) {
  RenderedDollarParam out;
  if (val.IsNull() || val.type == ValueType::kNull) {
    out.expanded_lit = "NULL";
    out.parse_lit = "NULL";
    out.fp_lit = "NULL";
    return out;
  }
  out.expanded_lit = FormatValueAsSqlLiteral(val);
  if (!allow_slot_binding) {
    out.parse_lit = out.expanded_lit;
    out.fp_lit = out.expanded_lit;
    return out;
  }
  switch (val.type) {
    case ValueType::kInt64:
      out.parse_lit =
          val.value.int_value >= 0 ? out.expanded_lit : std::string("0");
      out.fp_lit = "0";
      out.bind_default = Value(int64_t{0});
      return out;
    case ValueType::kDouble: {
      const double d = val.value.double_value;
      if (!std::isfinite(d)) {
        out.parse_lit = out.expanded_lit;
        out.fp_lit = out.expanded_lit;
        return out;
      }
      out.parse_lit = !std::signbit(d) ? out.expanded_lit : std::string("0.0");
      out.fp_lit = "0.0";
      out.bind_default = Value(0.0);
      return out;
    }
    case ValueType::kVarChar: {
      const std::string_view sv = val.value.varchar_value;
      if (sv.find('\0') != std::string_view::npos) {
        out.parse_lit = out.expanded_lit;
        out.fp_lit = out.expanded_lit;
        return out;
      }
      if (after_timestamp_kw &&
          !NormalizeTimestampText(std::string(sv)).has_value()) {
        out.parse_lit = out.expanded_lit;
        out.fp_lit = out.expanded_lit;
        return out;
      }
      out.parse_lit = out.expanded_lit;
      out.fp_lit = "'?'";
      out.bind_default = Value(std::string());
      return out;
    }
    case ValueType::kBytes:
      if (val.IsVector()) {
        out.parse_lit = out.expanded_lit;
        out.fp_lit = out.expanded_lit;
        return out;
      }
      out.parse_lit = out.expanded_lit;
      out.fp_lit = "'?'";
      out.bind_default = Value::Bytes(std::string());
      return out;
    case ValueType::kDate:
      out.parse_lit = out.expanded_lit;
      out.fp_lit = "DATE '?'";
      out.bind_default = val;
      return out;
    case ValueType::kNull:
    case ValueType::kNumeric:
    case ValueType::kArray:
    case ValueType::kStruct:
      out.parse_lit = out.expanded_lit;
      out.fp_lit = out.expanded_lit;
      return out;
  }
  out.parse_lit = out.expanded_lit;
  out.fp_lit = out.expanded_lit;
  return out;
}

StatusOr<ParameterizedTemplatePlan> ScanSqlTemplateImpl(
    std::string_view sql, const std::vector<Value>* dollar_params) {
  ParameterizedTemplatePlan result;
  result.fingerprint.reserve(sql.size());
  const bool expand_dollars = dollar_params != nullptr;
  if (expand_dollars) {
    result.expanded_sql.reserve(sql.size());
    result.parse_sql.reserve(sql.size());
  }
  result.templatable = true;
  size_t i = 0;
  size_t last_non_trivia_end = 0;
  auto emit_verbatim_char = [&](char ch) {
    result.fingerprint.push_back(ch);
    if (expand_dollars) {
      result.expanded_sql.push_back(ch);
      result.parse_sql.push_back(ch);
    }
  };
  auto emit_verbatim_slice = [&](std::string_view sv) {
    result.fingerprint.append(sv);
    if (expand_dollars) {
      result.expanded_sql.append(sv);
      result.parse_sql.append(sv);
    }
  };
  auto append_inline_param = [&](Value val) {
    result.base_parameters.push_back(std::move(val));
    result.dollar_slot_indices.push_back(std::nullopt);
  };
  auto consume_structural_dollar = [&]() -> StatusOr<bool> {
    size_t zero_idx = 0;
    size_t end = 0;
    ASSIGN_OR_RETURN(
        bool, matched,
        TryMatchDollarParamToken(sql, i, dollar_params, &zero_idx, &end));
    if (!matched) {
      return false;
    }
    result.required_parameter_count =
        std::max(result.required_parameter_count, zero_idx + 1);
    result.templatable = false;
    const RenderedDollarParam rendered = RenderDollarParamForSlot(
        (*dollar_params)[zero_idx], /*after_timestamp_kw=*/false,
        /*allow_slot_binding=*/false);
    result.fingerprint.append(rendered.fp_lit);
    if (expand_dollars) {
      AppendMaybeSeparatedMinus(result.expanded_sql, rendered.expanded_lit);
      AppendMaybeSeparatedMinus(result.parse_sql, rendered.parse_lit);
    }
    i = end;
    return true;
  };
  while (i < sql.size()) {
    const auto c = static_cast<unsigned char>(sql[i]);
    const char next = i + 1 < sql.size() ? sql[i + 1] : '\0';
    if (std::isspace(c) != 0) {
      emit_verbatim_char(sql[i]);
      ++i;
      continue;
    }
    if (c == '-' && next == '-') {
      while (i < sql.size() && sql[i] != '\n') {
        emit_verbatim_char(sql[i]);
        ++i;
      }
      continue;
    }
    if (c == '/' && next == '*') {
      emit_verbatim_slice("/*");
      i += 2;
      while (i < sql.size()) {
        if (sql[i] == '*' && i + 1 < sql.size() && sql[i + 1] == '/') {
          emit_verbatim_slice("*/");
          i += 2;
          break;
        }
        emit_verbatim_char(sql[i]);
        ++i;
      }
      continue;
    }
    const bool is_triple_single = (c == '\'' && i + 2 < sql.size() &&
                                   sql[i + 1] == '\'' && sql[i + 2] == '\'');
    size_t double_run = 0;
    if (c == '"') {
      while (i + double_run < sql.size() && sql[i + double_run] == '"') {
        ++double_run;
      }
    }
    const bool is_triple_double = double_run == 3 || double_run >= 6;
    if (c == '\'' || is_triple_double) {
      const bool is_triple = is_triple_single || is_triple_double;
      const char quote = is_triple_double ? '"' : '\'';
      const size_t quote_pos = i;
      bool is_raw_prefix = false;
      bool is_bytes_prefix = false;
      size_t prefix_end = quote_pos;
      for (int taken = 0; taken < 3 && 0 < prefix_end; ++taken) {
        const char p = sql[prefix_end - 1];
        if (p == 'b' || p == 'B') {
          is_bytes_prefix = true;
          --prefix_end;
        } else if (p == 'r' || p == 'R') {
          is_raw_prefix = true;
          --prefix_end;
        } else {
          break;
        }
      }
      if (0 < prefix_end) {
        const char before = sql[prefix_end - 1];
        if (std::isalnum(static_cast<unsigned char>(before)) != 0 ||
            before == '_') {
          is_bytes_prefix = false;
          is_raw_prefix = false;
        }
      }
      i += is_triple ? 3 : 1;
      std::string raw_literal;
      bool closed = false;
      while (i < sql.size()) {
        if (!is_raw_prefix && sql[i] == '\\' && i + 1 < sql.size()) {
          raw_literal.push_back(sql[i]);
          raw_literal.push_back(sql[i + 1]);
          i += 2;
          continue;
        }
        if (is_triple) {
          if (sql[i] == quote && i + 2 < sql.size() && sql[i + 1] == quote &&
              sql[i + 2] == quote) {
            i += 3;
            closed = true;
            break;
          }
          raw_literal.push_back(sql[i]);
          ++i;
        } else {
          if (sql[i] == '\'') {
            if (i + 1 < sql.size() && sql[i + 1] == '\'') {
              raw_literal.push_back('\'');
              i += 2;
              continue;
            }
            ++i;
            closed = true;
            break;
          }
          raw_literal.push_back(sql[i]);
          ++i;
        }
      }
      if (!closed) {
        result.templatable = false;
      }
      if (expand_dollars) {
        const std::string_view raw_span = sql.substr(quote_pos, i - quote_pos);
        result.expanded_sql.append(raw_span);
        result.parse_sql.append(raw_span);
      }
      std::string literal = raw_literal;
      if (!is_raw_prefix) {
        auto decoded =
            DecodeStringEscapes(raw_literal, is_bytes_prefix, is_triple, quote);
        if (!decoded.HasValue()) {
          result.templatable = false;
          append_inline_param(Value(std::move(literal)));
          result.fingerprint += "'?'";
          continue;
        }
        literal = decoded.MoveValue();
      }
      const size_t kw_end =
          (is_raw_prefix || is_bytes_prefix) ? 0 : last_non_trivia_end;
      const bool is_timestamp_kw =
          9 <= kw_end && KeywordAt(sql, kw_end - 9, "TIMESTAMP");
      const bool is_datetime_kw =
          8 <= kw_end && KeywordAt(sql, kw_end - 8, "DATETIME");
      const bool is_time_kw = 4 <= kw_end && KeywordAt(sql, kw_end - 4, "TIME");
      if (is_datetime_kw || is_time_kw) {
        result.templatable = false;
      }
      if (is_timestamp_kw) {
        std::optional<std::string> normalized = NormalizeTimestampText(literal);
        if (!normalized.has_value()) {
          result.templatable = false;
          append_inline_param(Value(std::move(literal)));
          result.fingerprint += "'?'";
          last_non_trivia_end = i;
          continue;
        }
        literal = std::move(*normalized);
      }
      if (is_bytes_prefix) {
        append_inline_param(Value::Bytes(std::move(literal)));
      } else {
        append_inline_param(Value(std::move(literal)));
      }
      result.fingerprint += "'?'";
      last_non_trivia_end = i;
      continue;
    }
    if (c == '"') {
      AppendQuotedIdentifier(sql, i, result.fingerprint,
                             expand_dollars ? &result.expanded_sql : nullptr,
                             expand_dollars ? &result.parse_sql : nullptr, '"');
      last_non_trivia_end = i;
      continue;
    }
    if (c == '`') {
      AppendQuotedIdentifier(sql, i, result.fingerprint,
                             expand_dollars ? &result.expanded_sql : nullptr,
                             expand_dollars ? &result.parse_sql : nullptr, '`');
      last_non_trivia_end = i;
      continue;
    }
    if (c == '$') {
      const size_t delimiter_end = DollarQuoteDelimiterEnd(sql, i);
      if (delimiter_end > i + 1) {
        const std::string_view delimiter = sql.substr(i, delimiter_end - i);
        const size_t close = sql.find(delimiter, delimiter_end);
        const size_t content_end =
            close == std::string_view::npos ? sql.size() : close;
        const size_t next_i = close == std::string_view::npos
                                  ? sql.size()
                                  : close + delimiter.size();
        if (expand_dollars) {
          const std::string_view raw_span = sql.substr(i, next_i - i);
          result.expanded_sql.append(raw_span);
          result.parse_sql.append(raw_span);
        }
        append_inline_param(Value(std::string(
            sql.substr(delimiter_end, content_end - delimiter_end))));
        result.fingerprint += "'?'";
        i = next_i;
        last_non_trivia_end = i;
        continue;
      }
      size_t zero_idx = 0;
      size_t token_end = 0;
      ASSIGN_OR_RETURN(bool, matched_param,
                       TryMatchDollarParamToken(sql, i, dollar_params,
                                                &zero_idx, &token_end));
      if (matched_param) {
        result.required_parameter_count =
            std::max(result.required_parameter_count, zero_idx + 1);
        const size_t kw_end = last_non_trivia_end;
        const bool is_timestamp_kw =
            9 <= kw_end && KeywordAt(sql, kw_end - 9, "TIMESTAMP");
        const bool is_non_templatable_kw =
            (8 <= kw_end && KeywordAt(sql, kw_end - 8, "DATETIME")) ||
            (4 <= kw_end && KeywordAt(sql, kw_end - 4, "TIME")) ||
            (7 <= kw_end && KeywordAt(sql, kw_end - 7, "NUMERIC")) ||
            (7 <= kw_end && KeywordAt(sql, kw_end - 7, "DECIMAL")) ||
            (10 <= kw_end && KeywordAt(sql, kw_end - 10, "BIGNUMERIC")) ||
            (10 <= kw_end && KeywordAt(sql, kw_end - 10, "BIGDECIMAL"));
        const RenderedDollarParam rendered = RenderDollarParamForSlot(
            (*dollar_params)[zero_idx], is_timestamp_kw,
            /*allow_slot_binding=*/!is_non_templatable_kw);
        if (!rendered.bind_default.has_value()) {
          result.templatable = false;
        } else {
          result.base_parameters.push_back(*rendered.bind_default);
          result.dollar_slot_indices.push_back(zero_idx);
        }
        result.fingerprint.append(rendered.fp_lit);
        AppendMaybeSeparatedMinus(result.expanded_sql, rendered.expanded_lit);
        AppendMaybeSeparatedMinus(result.parse_sql, rendered.parse_lit);
        i = token_end;
        last_non_trivia_end = i;
        continue;
      }
    }
    const char upper_c = AsciiToUpper(static_cast<char>(c));
    if (upper_c == 'F' && KeywordAt(sql, i, "FETCH")) {
      emit_verbatim_slice(sql.substr(i, 5));
      i += 5;
      while (i < sql.size() &&
             std::isspace(static_cast<unsigned char>(sql[i])) != 0) {
        emit_verbatim_char(sql[i]);
        ++i;
      }
      if (KeywordAt(sql, i, "FIRST")) {
        emit_verbatim_slice(sql.substr(i, 5));
        i += 5;
      } else if (KeywordAt(sql, i, "NEXT")) {
        emit_verbatim_slice(sql.substr(i, 4));
        i += 4;
      }
      while (i < sql.size() &&
             std::isspace(static_cast<unsigned char>(sql[i])) != 0) {
        emit_verbatim_char(sql[i]);
        ++i;
      }
      ASSIGN_OR_RETURN(bool, handled_dollar, consume_structural_dollar());
      if (!handled_dollar) {
        while (i < sql.size() &&
               (std::isdigit(static_cast<unsigned char>(sql[i])) != 0 ||
                sql[i] == '.' || sql[i] == '-' || sql[i] == '+')) {
          emit_verbatim_char(sql[i]);
          ++i;
        }
      }
      last_non_trivia_end = i;
      continue;
    }
    if ((upper_c == 'T' && KeywordAt(sql, i, "TRUE")) ||
        (upper_c == 'F' && KeywordAt(sql, i, "FALSE"))) {
      result.templatable = false;
    }
    if ((upper_c == 'L' || upper_c == 'O' || upper_c == 'I') &&
        (KeywordAt(sql, i, "LIMIT") || KeywordAt(sql, i, "OFFSET") ||
         KeywordAt(sql, i, "INTERVAL"))) {
      size_t keyword_size = 5;
      if (KeywordAt(sql, i, "INTERVAL")) {
        keyword_size = 8;
      } else if (KeywordAt(sql, i, "OFFSET")) {
        keyword_size = 6;
      }
      emit_verbatim_slice(sql.substr(i, keyword_size));
      i += keyword_size;
      while (i < sql.size() &&
             std::isspace(static_cast<unsigned char>(sql[i])) != 0) {
        emit_verbatim_char(sql[i]);
        ++i;
      }
      ASSIGN_OR_RETURN(bool, handled_dollar, consume_structural_dollar());
      if (!handled_dollar) {
        while (i < sql.size() &&
               (std::isdigit(static_cast<unsigned char>(sql[i])) != 0 ||
                sql[i] == '.' || sql[i] == '-' || sql[i] == '+')) {
          emit_verbatim_char(sql[i]);
          ++i;
        }
        if (keyword_size == 8 && i < sql.size() && sql[i] == '\'') {
          emit_verbatim_char('\'');
          ++i;
          while (i < sql.size()) {
            if (sql[i] == '\\' && i + 1 < sql.size()) {
              emit_verbatim_slice(sql.substr(i, 2));
              i += 2;
              continue;
            }
            if (sql[i] == '\'') {
              if (i + 1 < sql.size() && sql[i + 1] == '\'') {
                emit_verbatim_slice("''");
                i += 2;
                continue;
              }
              emit_verbatim_char('\'');
              ++i;
              break;
            }
            emit_verbatim_char(sql[i]);
            ++i;
          }
        }
      }
      last_non_trivia_end = i;
      continue;
    }
    if (upper_c == 'A' && KeywordAt(sql, i, "ASSERT_ROWS_MODIFIED")) {
      constexpr std::string_view kAssert = "ASSERT_ROWS_MODIFIED";
      emit_verbatim_slice(kAssert);
      i += kAssert.size();
      while (i < sql.size() &&
             std::isspace(static_cast<unsigned char>(sql[i])) != 0) {
        emit_verbatim_char(sql[i]);
        ++i;
      }
      ASSIGN_OR_RETURN(bool, handled_dollar, consume_structural_dollar());
      if (!handled_dollar) {
        while (i < sql.size() &&
               std::isdigit(static_cast<unsigned char>(sql[i])) != 0) {
          emit_verbatim_char(sql[i]);
          ++i;
        }
      }
      last_non_trivia_end = i;
      continue;
    }
    if ((upper_c == 'N' && KeywordAt(sql, i, "NUMERIC")) ||
        (upper_c == 'D' && KeywordAt(sql, i, "DECIMAL")) ||
        (upper_c == 'B' && (KeywordAt(sql, i, "BIGNUMERIC") ||
                            KeywordAt(sql, i, "BIGDECIMAL")))) {
      result.templatable = false;
    }
    if ((upper_c == 'C' || upper_c == 'D') &&
        (KeywordAt(sql, i, "CREATE") || KeywordAt(sql, i, "DROP"))) {
      size_t stmt_begin = 0;
      for (size_t j = i; j-- > 0;) {
        if (sql[j] == ';') {
          stmt_begin = j + 1;
          break;
        }
      }
      bool only_whitespace = true;
      for (size_t j = stmt_begin; j < i;) {
        if (sql[j] == '-' && j + 1 < i && sql[j + 1] == '-') {
          j += 2;
          while (j < i && sql[j] != '\n') {
            ++j;
          }
          continue;
        }
        if (sql[j] == '/' && j + 1 < i && sql[j + 1] == '*') {
          j += 2;
          while (j < i && (sql[j] != '*' || j + 1 >= i || sql[j + 1] != '/')) {
            ++j;
          }
          if (j < i) {
            j += 2;
          }
          continue;
        }
        if (std::isspace(static_cast<unsigned char>(sql[j])) == 0) {
          only_whitespace = false;
          break;
        }
        ++j;
      }
      if (only_whitespace) {
        result.templatable = false;
      }
    }
    const bool number_start =
        std::isdigit(c) != 0 ||
        (sql[i] == '.' && i + 1 < sql.size() &&
         std::isdigit(static_cast<unsigned char>(sql[i + 1])) != 0);
    if (number_start &&
        (i == 0 || !IsIdentChar(static_cast<unsigned char>(sql[i - 1])))) {
      if (c == '0' && i + 1 < sql.size() &&
          (sql[i + 1] == 'x' || sql[i + 1] == 'X')) {
        size_t hex_end = i + 2;
        while (hex_end < sql.size() &&
               std::isxdigit(static_cast<unsigned char>(sql[hex_end])) != 0) {
          ++hex_end;
        }
        if (hex_end > i + 2) {
          result.templatable = false;
          emit_verbatim_slice(sql.substr(i, hex_end - i));
          i = hex_end;
          last_non_trivia_end = i;
          continue;
        }
      }
      const size_t begin = i;
      bool is_float = false;
      while (i < sql.size() &&
             std::isdigit(static_cast<unsigned char>(sql[i])) != 0) {
        ++i;
      }
      if (i < sql.size() && sql[i] == '.') {
        is_float = true;
        ++i;
        while (i < sql.size() &&
               std::isdigit(static_cast<unsigned char>(sql[i])) != 0) {
          ++i;
        }
      }
      if (i < sql.size() && (sql[i] == 'e' || sql[i] == 'E')) {
        is_float = true;
        ++i;
        if (i < sql.size() && (sql[i] == '+' || sql[i] == '-')) {
          ++i;
        }
        while (i < sql.size() &&
               std::isdigit(static_cast<unsigned char>(sql[i])) != 0) {
          ++i;
        }
      }
      const std::string_view token = sql.substr(begin, i - begin);
      if (expand_dollars) {
        result.expanded_sql.append(token);
        result.parse_sql.append(token);
      }
      if (is_float) {
        double parsed = 0;
        if (TryParseDouble(token, &parsed)) {
          append_inline_param(Value(parsed));
          result.fingerprint += "0.0";
        } else {
          result.templatable = false;
          result.fingerprint.append(token);
        }
      } else {
        int64_t parsed = 0;
        if (TryParseInt64(token, &parsed)) {
          append_inline_param(Value(parsed));
          result.fingerprint += "0";
        } else {
          result.templatable = false;
          result.fingerprint.append(token);
        }
      }
      last_non_trivia_end = i;
      continue;
    }
    emit_verbatim_char(sql[i]);
    ++i;
    last_non_trivia_end = i;
  }
  if (result.base_parameters.empty()) {
    result.templatable = false;
  }
  return result;
}

}  // namespace

SqlTemplate ExtractSqlTemplate(std::string_view sql) {
  StatusOr<ParameterizedTemplatePlan> scanned =
      ScanSqlTemplateImpl(sql, /*dollar_params=*/nullptr);
  SqlTemplate out;
  if (scanned.HasValue()) {
    ParameterizedTemplatePlan plan = scanned.MoveValue();
    out.fingerprint = std::move(plan.fingerprint);
    out.parameters = std::move(plan.base_parameters);
    out.templatable = plan.templatable;
  }
  return out;
}

StatusOr<ParameterizedTemplatePlan> ExpandDollarParameters(
    std::string_view sql, const std::vector<Value>& parameters) {
  return ScanSqlTemplateImpl(sql, &parameters);
}

StatusOr<std::vector<Value>> BindParameterizedSlots(
    const ParameterizedTemplatePlan& plan,
    const std::vector<Value>& parameters) {
  if (parameters.size() < plan.required_parameter_count) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "parameter index $" + std::to_string(plan.required_parameter_count) +
            " out of range (have " + std::to_string(parameters.size()) + ")");
  }
  std::vector<Value> bound = plan.base_parameters;
  for (size_t i = 0; i < plan.dollar_slot_indices.size(); ++i) {
    if (!plan.dollar_slot_indices[i].has_value()) {
      continue;
    }
    const size_t param_idx = *plan.dollar_slot_indices[i];
    if (param_idx >= parameters.size()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "parameter index $" + std::to_string(param_idx + 1) +
                             " out of range");
    }
    bound[i] = parameters[param_idx];
  }
  return bound;
}

StatusOr<std::unique_ptr<Statement>> BindStatementLiterals(
    const Statement& statement, const std::vector<Value>& parameters) {
  size_t index = 0;
  std::unique_ptr<Statement> bound;
  switch (statement.Type()) {
    case StatementType::kSelect: {
      ASSIGN_OR_RETURN(
          std::shared_ptr<SelectStatement>, select,
          (BindSelect(dynamic_cast<const SelectStatement&>(statement),
                      parameters, &index)));
      bound = std::make_unique<SelectStatement>(std::move(*select));
      break;
    }
    case StatementType::kInsert: {
      const auto& insert = dynamic_cast<const InsertStatement&>(statement);
      std::vector<std::vector<Expression>> rows;
      rows.reserve(insert.Values().size());
      for (const auto& row : insert.Values()) {
        std::vector<Expression> values;
        values.reserve(row.size());
        for (const Expression& value : row) {
          ASSIGN_OR_RETURN(Expression, hv33047_0,
                           (BindExpression(value, parameters, &index)));
          values.push_back(std::move(hv33047_0));
        }
        rows.push_back(std::move(values));
      }
      auto bound_insert = std::make_unique<InsertStatement>(
          insert.TableName(), std::move(rows), insert.Columns());
      // Preserve conflict-handling attributes across template rebinding;
      // dropping them would silently turn INSERT IGNORE/UPDATE/REPLACE and
      // ASSERT_ROWS_MODIFIED into plain inserts.
      bound_insert->SetMode(insert.Mode());
      bound_insert->SetAssertRowsModified(insert.AssertRowsModified());
      // P363/432: INSERT..SELECT carries literals in the SELECT body; the
      // extractor parameterized them but the old pass-through consumed zero,
      // permanently missing the cache for every INSERT..SELECT with a
      // literal. Bind in text order (VALUES rows above, then the query).
      if (insert.Query() != nullptr) {
        ASSIGN_OR_RETURN(std::shared_ptr<SelectStatement>, bound_query,
                         (BindSelect(*insert.Query(), parameters, &index)));
        bound_insert->SetQuery(std::move(bound_query));
      } else {
        bound_insert->SetQuery(insert.Query());
      }
      if (insert.HasOnConflict()) {
        OnConflictClause bound_conflict;
        bound_conflict.action = insert.OnConflict().action;
        bound_conflict.conflict_columns = insert.OnConflict().conflict_columns;
        bound_conflict.conflict_updates.reserve(
            insert.OnConflict().conflict_updates.size());
        for (const auto& [col, expr] : insert.OnConflict().conflict_updates) {
          ASSIGN_OR_RETURN(Expression, bound_expr,
                           (BindExpression(expr, parameters, &index)));
          bound_conflict.conflict_updates.emplace_back(col,
                                                       std::move(bound_expr));
        }
        if (insert.OnConflict().conflict_where != nullptr) {
          ASSIGN_OR_RETURN(Expression, bound_where,
                           (BindExpression(insert.OnConflict().conflict_where,
                                           parameters, &index)));
          bound_conflict.conflict_where = std::move(bound_where);
        }
        bound_insert->SetOnConflict(std::move(bound_conflict));
      }
      if (insert.HasReturning()) {
        std::vector<NamedExpression> bound_returning;
        bound_returning.reserve(insert.Returning().size());
        for (const NamedExpression& item : insert.Returning()) {
          ASSIGN_OR_RETURN(
              Expression, bound_expr,
              (BindExpression(item.expression, parameters, &index)));
          NamedExpression bound_item = item;
          bound_item.expression = std::move(bound_expr);
          bound_returning.push_back(std::move(bound_item));
        }
        bound_insert->SetReturning(std::move(bound_returning));
      }
      bound = std::move(bound_insert);
      break;
    }
    case StatementType::kUpdate: {
      const auto& update = dynamic_cast<const UpdateStatement&>(statement);
      std::vector<std::pair<ColumnName, Expression>> assignments;
      assignments.reserve(update.SetClause().size());
      for (const auto& assignment : update.SetClause()) {
        ASSIGN_OR_RETURN(
            Expression, hv34015_0,
            (BindExpression(assignment.second, parameters, &index)));
        assignments.emplace_back(assignment.first, std::move(hv34015_0));
      }
      ASSIGN_OR_RETURN(
          Expression, h_where,
          (BindExpression(update.WhereClause(), parameters, &index)));
      auto bound_update = std::make_unique<UpdateStatement>(
          update.TableName(), std::move(assignments), std::move(h_where));
      bound_update->SetAssertRowsModified(update.AssertRowsModified());
      // "UPDATE tbl AS alias" makes bare alias references denote the whole
      // row; dropping the alias changed name resolution on a cache replay.
      bound_update->SetAlias(update.Alias());
      // Nested per-row array DML carries expressions that may hold bound
      // constants; rebind them like the SET/WHERE expressions above.
      if (update.HasNestedDml()) {
        std::vector<NestedDmlItem> items;
        items.reserve(update.NestedItems().size());
        for (const NestedDmlItem& item : update.NestedItems()) {
          NestedDmlItem bound_item = item;
          if (bound_item.predicate) {
            ASSIGN_OR_RETURN(
                Expression, hv35028_0,
                (BindExpression(bound_item.predicate, parameters, &index)));
            bound_item.predicate = std::move(hv35028_0);
          }
          if (bound_item.set_value) {
            ASSIGN_OR_RETURN(
                Expression, hv35187_0,
                (BindExpression(bound_item.set_value, parameters, &index)));
            bound_item.set_value = std::move(hv35187_0);
          }
          for (auto& row : bound_item.insert_values) {
            for (Expression& value : row) {
              ASSIGN_OR_RETURN(Expression, hv35407_0,
                               (BindExpression(value, parameters, &index)));
              value = std::move(hv35407_0);
            }
          }
          if (bound_item.insert_query) {
            ASSIGN_OR_RETURN(
                std::shared_ptr<SelectStatement>, hv35539_0,
                (BindSelect(*bound_item.insert_query, parameters, &index)));
            bound_item.insert_query = std::move(hv35539_0);
          }
          items.push_back(std::move(bound_item));
        }
        bound_update->SetNestedItems(std::move(items));
      }
      bound = std::move(bound_update);
      break;
    }
    case StatementType::kDelete: {
      const auto& remove = dynamic_cast<const DeleteStatement&>(statement);
      ASSIGN_OR_RETURN(
          Expression, h_where,
          (BindExpression(remove.WhereClause(), parameters, &index)));
      auto bound_delete = std::make_unique<DeleteStatement>(remove.TableName(),
                                                            std::move(h_where));
      bound_delete->SetAssertRowsModified(remove.AssertRowsModified());
      // See the UPDATE branch: the whole-row alias must survive a re-bind.
      bound_delete->SetAlias(remove.Alias());
      bound = std::move(bound_delete);
      break;
    }
    case StatementType::kMerge: {
      const auto& merge = dynamic_cast<const MergeStatement&>(statement);
      ASSIGN_OR_RETURN(std::shared_ptr<SelectStatement>, bound_source,
                       (BindSelect(*merge.Source(), parameters, &index)));
      ASSIGN_OR_RETURN(
          Expression, bound_on,
          (BindExpression(merge.OnCondition(), parameters, &index)));
      auto bound_merge = std::make_unique<MergeStatement>(
          merge.TargetTable(), std::move(bound_source), merge.SourceAlias(),
          std::move(bound_on));
      bound_merge->SetTargetAlias(merge.TargetAlias());
      std::vector<MergeWhenClause> clauses;
      clauses.reserve(merge.Clauses().size());
      for (const MergeWhenClause& clause : merge.Clauses()) {
        MergeWhenClause bound_clause;
        bound_clause.match_type = clause.match_type;
        if (clause.condition) {
          ASSIGN_OR_RETURN(
              Expression, bound_condition,
              (BindExpression(clause.condition, parameters, &index)));
          bound_clause.condition = std::move(bound_condition);
        }
        bound_clause.action.kind = clause.action.kind;
        for (const auto& [column, value] : clause.action.set_clause) {
          ASSIGN_OR_RETURN(Expression, bound_value,
                           (BindExpression(value, parameters, &index)));
          bound_clause.action.set_clause.emplace_back(column,
                                                      std::move(bound_value));
        }
        bound_clause.action.insert_columns = clause.action.insert_columns;
        for (const Expression& value : clause.action.insert_values) {
          ASSIGN_OR_RETURN(Expression, bound_value,
                           (BindExpression(value, parameters, &index)));
          bound_clause.action.insert_values.push_back(std::move(bound_value));
        }
        clauses.push_back(std::move(bound_clause));
      }
      bound_merge->SetClauses(std::move(clauses));
      bound_merge->SetDesugaredFromUpdate(merge.DesugaredFromUpdate());
      bound = std::move(bound_merge);
      break;
    }
    case StatementType::kCreateTable:
    case StatementType::kCreateIndex:
    case StatementType::kDropIndex:
    case StatementType::kCreateView:
    case StatementType::kDropView:
    case StatementType::kDropTable:
    case StatementType::kAlterTable:
    case StatementType::kAnalyze:
    case StatementType::kCreateMaterializedView:
    case StatementType::kDropMaterializedView:
    case StatementType::kCreateFunction:
    case StatementType::kCreateConstant:
      return Status(Status::kInvalidArgument, "SQL template does not bind DDL");
  }
  if (index != parameters.size()) {
    return Status(Status::kInvalidArgument,
                  "SQL template parameter count mismatch");
  }
  return bound;
}

}  // namespace tinylamb
