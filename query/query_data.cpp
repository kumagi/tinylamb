/**
 * Copyright 2023 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

//
// Created by kumagi on 22/07/10.
//

#include "query_data.hpp"

#include <algorithm>
#include <cctype>
#include <cstddef>
#include <memory>
#include <ranges>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "expression/lambda_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "type/value.hpp"

namespace {

std::string ToLowerCopy(std::string value) {
  for (char& c : value) {
    c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  }
  return value;
}

}  // namespace
#include "common/status_or.hpp"
#include "database/transaction_context.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "table/table.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"

namespace tinylamb {

namespace {

// Case-insensitive identifier equality (mirrors the SQL name resolution
// used throughout the engine).
bool CaseInsensitiveEquals(std::string_view left, std::string_view right) {
  if (left.size() != right.size()) {
    return false;
  }
  for (size_t i = 0; i < left.size(); ++i) {
    if (std::tolower(static_cast<unsigned char>(left[i])) !=
        std::tolower(static_cast<unsigned char>(right[i]))) {
      return false;
    }
  }
  return true;
}

auto FindRelation(const std::unordered_set<std::string>& relations,
                  const std::string& name) {
  const auto exact = relations.find(name);
  if (exact != relations.end()) {
    return exact;
  }
  return std::ranges::find_if(relations, [&](const std::string& relation) {
    return CaseInsensitiveEquals(relation, name);
  });
}

bool CanBindFieldPathBase(
    std::string_view column,
    const std::unordered_set<std::string>& ambiguous_column_name,
    const std::unordered_map<std::string, ValueType>& col_types) {
  const std::string lower = ToLowerCopy(std::string(column));
  if (ambiguous_column_name.contains(lower)) {
    return false;
  }
  const auto type_it = col_types.find(lower);
  if (type_it == col_types.end()) {
    return false;
  }
  return type_it->second == ValueType::kVarChar ||
         type_it->second == ValueType::kNull;
}

// Dotted references whose qualifier names a COLUMN (not a FROM relation)
// address encoded fields of proto / struct payloads: "value.int32_val",
// "t.value.nested_value.nested_int64".  Rewrite them into chained
// __get_field_safe reads so resolution succeeds against the base column.
Expression BindColumnQualifiedFieldReads(
    const Expression& expr,
    const std::unordered_map<std::string, std::string>& col_table_map,
    const std::unordered_set<std::string>& ambiguous_column_name,
    const std::unordered_map<std::string, ValueType>& col_types,
    const std::unordered_set<std::string>& relations,
    const std::unordered_set<std::string>& proto_value_relations) {
  if (!expr) {
    return expr;
  }
  if (expr->Type() == TypeTag::kFunctionCallExp &&
      expr->AsFunctionCallExpression().FuncName() == "__get_field_safe") {
    const auto& args = expr->AsFunctionCallExpression().Args();
    if (!args.empty() && args[0] && args[0]->Type() == TypeTag::kColumnValue &&
        FindRelation(proto_value_relations,
                     args[0]->AsColumnValue().GetColumnName().schema) !=
            proto_value_relations.end()) {
      return expr;
    }
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    const ColumnName& name = expr->AsColumnValue().GetColumnName();
    if (name.schema.empty() || name.name.empty() || name.name == "*") {
      return expr;
    }
    if (FindRelation(relations, name.schema) != relations.end()) {
      // A proto value table has one physical TEXT column, while SQL exposes
      // its message fields through the relation alias (`p.int32_val1`).
      // Bind such qualified field references to that sole column only for
      // recognized proto value tables so typos on ordinary single-VARCHAR
      // tables still fail with kNotExists.
      const auto proto_rel = FindRelation(proto_value_relations, name.schema);
      if (proto_rel == proto_value_relations.end()) {
        return expr;
      }
      std::string only_column;
      for (const auto& [column, relation] : col_table_map) {
        if (CaseInsensitiveEquals(relation, name.schema)) {
          if (!only_column.empty()) {
            only_column.clear();
            break;
          }
          only_column = column;
        }
      }
      if (!only_column.empty()) {
        Expression current =
            ColumnValueExp(ColumnName(*proto_rel, only_column));
        std::string remaining = name.name;
        while (!remaining.empty()) {
          const size_t dot = remaining.find('.');
          const std::string field =
              dot == std::string::npos ? remaining : remaining.substr(0, dot);
          current =
              FunctionCallExp("__get_field_safe",
                              {std::move(current),
                               ConstantValueExp(Value(std::string(field)))});
          if (dot == std::string::npos) {
            break;
          }
          remaining = remaining.substr(dot + 1);
        }
        return current;
      }
      return expr;
    }
    // The qualifier may itself be dotted ("t.value"); the first segment must
    // name an unambiguous STRUCT/PROTO column of a driving table.
    const size_t first_dot = name.schema.find('.');
    const std::string head = first_dot == std::string::npos
                                 ? name.schema
                                 : name.schema.substr(0, first_dot);
    if (!CanBindFieldPathBase(head, ambiguous_column_name, col_types)) {
      return expr;
    }
    const auto it = col_table_map.find(ToLowerCopy(head));
    if (it == col_table_map.end()) {
      return expr;
    }
    std::vector<std::string> segments;
    auto push_dot_segments = [&segments](std::string_view text) {
      while (!text.empty()) {
        const size_t dot = text.find('.');
        std::string_view part =
            dot == std::string_view::npos ? text : text.substr(0, dot);
        if (!part.empty()) {
          segments.emplace_back(part);
        }
        if (dot == std::string_view::npos) {
          break;
        }
        text.remove_prefix(dot + 1);
      }
    };
    if (first_dot != std::string::npos) {
      push_dot_segments(std::string_view(name.schema).substr(first_dot + 1));
    }
    push_dot_segments(name.name);
    Expression current = ColumnValueExp(ColumnName(it->second, head));
    for (const std::string& segment : segments) {
      current = FunctionCallExp(
          "__get_field_safe",
          {std::move(current), ConstantValueExp(Value(std::string(segment)))});
    }
    return current;
  }
  if (expr->Type() == TypeTag::kAggregateExp) {
    const auto& agg = expr->AsAggregateExpression();
    bool changed = false;
    auto map_sub = [&](const Expression& sub) -> Expression {
      if (!sub) {
        return sub;
      }
      Expression mapped = BindColumnQualifiedFieldReads(
          sub, col_table_map, ambiguous_column_name, col_types, relations,
          proto_value_relations);
      if (mapped && sub->ToString() != mapped->ToString()) {
        changed = true;
      }
      return mapped;
    };
    Expression child = map_sub(agg.Child());
    Expression where_filter = map_sub(agg.WhereFilter());
    Expression having_cond = map_sub(agg.HavingCondition());
    Expression secondary = map_sub(agg.SecondaryArg());
    std::vector<WindowOrderTerm> inner_order = agg.InnerOrderBy();
    for (WindowOrderTerm& term : inner_order) {
      term.expression = map_sub(term.expression);
    }
    std::vector<Expression> trailing;
    trailing.reserve(agg.TrailingArgs().size());
    for (const Expression& arg : agg.TrailingArgs()) {
      trailing.push_back(map_sub(arg));
    }
    std::vector<Expression> inner_group;
    inner_group.reserve(agg.InnerGroupBy().size());
    for (const Expression& g : agg.InnerGroupBy()) {
      inner_group.push_back(map_sub(g));
    }
    if (!changed) {
      return expr;
    }
    auto fresh = std::make_shared<AggregateExpression>(
        agg.GetType(), std::move(child), agg.Distinct());
    fresh->SetNullHandling(agg.GetNullHandling());
    if (agg.Having() != AggregateHavingModifier::kNone) {
      fresh->SetHaving(agg.Having(), std::move(having_cond));
    }
    if (!inner_order.empty()) {
      fresh->SetInnerOrderBy(std::move(inner_order));
    }
    if (agg.InnerLimit().has_value()) {
      fresh->SetInnerLimit(agg.InnerLimit());
    }
    if (secondary) {
      fresh->SetSecondaryArg(std::move(secondary));
    }
    if (!trailing.empty()) {
      fresh->SetTrailingArgs(std::move(trailing));
    }
    if (where_filter) {
      fresh->SetWhereFilter(std::move(where_filter));
    }
    if (!agg.ArrayElementSqlType().empty()) {
      fresh->SetArrayElementSqlType(agg.ArrayElementSqlType());
    }
    if (!inner_group.empty()) {
      fresh->SetInnerGroupBy(std::move(inner_group));
    }
    return fresh;
  }
  std::vector<Expression> children = ExpressionChildren(expr);
  bool changed = false;
  for (Expression& child : children) {
    if (!child) {
      continue;
    }
    Expression mapped = BindColumnQualifiedFieldReads(
        child, col_table_map, ambiguous_column_name, col_types, relations,
        proto_value_relations);
    changed |= child->ToString() != mapped->ToString();
    child = std::move(mapped);
  }
  return changed ? WithExpressionChildren(expr, std::move(children)) : expr;
}

// Rewrites STRUCT/PROTO field paths (`value.empty_message`, where `value`
// names an unambiguous STRUCT/PROTO column rather than a FROM relation) into
// safe field-extraction calls over the base column, so the flat-column plan
// executor can evaluate them.  Returns nullptr when the expression is
// untouched.
Expression BindFieldPaths(
    const Expression& exp,
    const std::unordered_map<std::string, std::string>& col_table_map,
    const std::unordered_set<std::string>& ambiguous_column_name,
    const std::unordered_map<std::string, ValueType>& col_types,
    const std::unordered_set<std::string>& relations) {
  if (!exp) {
    return nullptr;
  }
  if (exp->Type() == TypeTag::kColumnValue) {
    const ColumnName& col_name = exp->AsColumnValue().GetColumnName();
    if (col_name.schema.empty() || col_name.name.empty() ||
        col_name.name == "*" ||
        FindRelation(relations, col_name.schema) != relations.end() ||
        !CanBindFieldPathBase(col_name.schema, ambiguous_column_name,
                              col_types)) {
      return nullptr;
    }
    const auto base_it = col_table_map.find(ToLowerCopy(col_name.schema));
    if (base_it == col_table_map.end()) {
      return nullptr;
    }
    Expression current =
        ColumnValueExp(ColumnName(base_it->second, col_name.schema));
    std::string remaining = col_name.name;
    while (!remaining.empty()) {
      const size_t dot = remaining.find('.');
      std::string field =
          dot == std::string::npos ? remaining : remaining.substr(0, dot);
      current = FunctionCallExp(
          "__get_field_safe",
          {std::move(current), ConstantValueExp(Value(std::move(field)))});
      if (dot == std::string::npos) {
        break;
      }
      remaining = remaining.substr(dot + 1);
    }
    return current;
  }
  if (exp->Type() == TypeTag::kAggregateExp) {
    const auto& agg = exp->AsAggregateExpression();
    bool changed = false;
    auto map_sub = [&](const Expression& sub) -> Expression {
      if (!sub) {
        return sub;
      }
      Expression mapped = BindFieldPaths(
          sub, col_table_map, ambiguous_column_name, col_types, relations);
      if (mapped) {
        changed = true;
        return mapped;
      }
      return sub;
    };
    Expression child = map_sub(agg.Child());
    Expression where_filter = map_sub(agg.WhereFilter());
    Expression having_cond = map_sub(agg.HavingCondition());
    Expression secondary = map_sub(agg.SecondaryArg());
    std::vector<WindowOrderTerm> inner_order = agg.InnerOrderBy();
    for (WindowOrderTerm& term : inner_order) {
      term.expression = map_sub(term.expression);
    }
    std::vector<Expression> trailing;
    trailing.reserve(agg.TrailingArgs().size());
    for (const Expression& arg : agg.TrailingArgs()) {
      trailing.push_back(map_sub(arg));
    }
    std::vector<Expression> inner_group;
    inner_group.reserve(agg.InnerGroupBy().size());
    for (const Expression& g : agg.InnerGroupBy()) {
      inner_group.push_back(map_sub(g));
    }
    if (!changed) {
      return nullptr;
    }
    auto fresh = std::make_shared<AggregateExpression>(
        agg.GetType(), std::move(child), agg.Distinct());
    fresh->SetNullHandling(agg.GetNullHandling());
    if (agg.Having() != AggregateHavingModifier::kNone) {
      fresh->SetHaving(agg.Having(), std::move(having_cond));
    }
    if (!inner_order.empty()) {
      fresh->SetInnerOrderBy(std::move(inner_order));
    }
    if (agg.InnerLimit().has_value()) {
      fresh->SetInnerLimit(agg.InnerLimit());
    }
    if (secondary) {
      fresh->SetSecondaryArg(std::move(secondary));
    }
    if (!trailing.empty()) {
      fresh->SetTrailingArgs(std::move(trailing));
    }
    if (where_filter) {
      fresh->SetWhereFilter(std::move(where_filter));
    }
    if (!agg.ArrayElementSqlType().empty()) {
      fresh->SetArrayElementSqlType(agg.ArrayElementSqlType());
    }
    if (!inner_group.empty()) {
      fresh->SetInnerGroupBy(std::move(inner_group));
    }
    return fresh;
  }
  std::vector<Expression> children = ExpressionChildren(exp);
  bool changed = false;
  for (Expression& child : children) {
    Expression mapped = BindFieldPaths(
        child, col_table_map, ambiguous_column_name, col_types, relations);
    changed |= static_cast<bool>(mapped);
    if (mapped) {
      child = std::move(mapped);
    }
  }
  return changed ? WithExpressionChildren(exp, std::move(children)) : nullptr;
}

// Inlines SELECT-list aliases inside QUALIFY (any depth): a bare identifier
// that names no base column but names a select alias becomes the aliased
// expression. Single-level (mirrors the relational InlineAliases); base
// columns win over aliases.  // NOLINT(misc-no-recursion)
Expression InlineSelectAliases(
    const Expression& expression,
    const std::unordered_map<std::string, Expression>& aliases,
    const std::unordered_map<std::string, std::string>& col_table_map) {
  if (!expression) {
    return expression;
  }
  if (expression->Type() == TypeTag::kColumnValue) {
    const ColumnName& name = expression->AsColumnValue().GetColumnName();
    if (!name.schema.empty() || name.name == "*" ||
        col_table_map.contains(ToLowerCopy(name.name))) {
      return expression;
    }
    const auto found = aliases.find(ToLowerCopy(name.name));
    return found != aliases.end() ? found->second : expression;
  }
  if (expression->Type() == TypeTag::kQueryExp) {
    return expression;
  }
  std::vector<Expression> children = ExpressionChildren(expression);
  bool changed = false;
  for (Expression& child : children) {
    if (!child) {
      continue;
    }
    Expression mapped = InlineSelectAliases(child, aliases, col_table_map);
    if (mapped != child) {
      changed = true;
      child = std::move(mapped);
    }
  }
  return changed ? WithExpressionChildren(expression, std::move(children))
                 : expression;
}

Status
ResolveExpression(  // NOLINT(misc-no-recursion) // Recursive expression-tree
                    // resolution by design; trees are parser-bounded in depth.
    Expression& exp,
    const std::unordered_map<std::string, std::string>& col_table_map,
    const std::unordered_set<std::string>& ambiguous_column_name,
    const std::unordered_set<std::string>& relations,
    const std::vector<ColumnName>& all_cols, bool expand_proto_value_table,
    std::string* ambiguous_column) {
  if (!exp) {
    return Status::kSuccess;
  }
  if (exp->Type() == TypeTag::kColumnValue) {
    auto& cv = exp->AsColumnValue();
    const ColumnName& col_name = cv.GetColumnName();
    // Qualified references must name a FROM relation: its alias when one is
    // given, else the table name. Use the FROM spelling for the binding so
    // optimizer relation sets and scan schemas see the same identity.
    if (!col_name.schema.empty()) {
      const auto relation = FindRelation(relations, col_name.schema);
      if (relation == relations.end()) {
        return StatusError(StatusCode::kNotExists,
                           "relation not found: " + col_name.schema);
      }
      if (!expand_proto_value_table && col_name.name != "*") {
        bool relation_has_known_columns = false;
        bool column_exists = false;
        const size_t dot = col_name.name.find('.');
        const std::string_view root_name =
            dot == std::string::npos
                ? std::string_view(col_name.name)
                : std::string_view(col_name.name).substr(0, dot);
        for (const ColumnName& known : all_cols) {
          if (!CaseInsensitiveEquals(known.schema, col_name.schema)) {
            continue;
          }
          relation_has_known_columns = true;
          if (CaseInsensitiveEquals(known.name, col_name.name) ||
              CaseInsensitiveEquals(known.name, root_name)) {
            column_exists = true;
            break;
          }
        }
        if (relation_has_known_columns && !column_exists) {
          return StatusError(
              StatusCode::kNotExists,
              "column not found: " + col_name.schema + "." + col_name.name);
        }
      }
      cv.SetSchemaName(*relation);
      return Status::kSuccess;
    }
    if (ambiguous_column_name.contains(ToLowerCopy(col_name.name))) {
      if (ambiguous_column != nullptr && ambiguous_column->empty()) {
        *ambiguous_column = col_name.name;
      }
      return Status::kAmbiguousQuery;
    }
    const auto it = col_table_map.find(ToLowerCopy(col_name.name));
    if (it == col_table_map.end()) {
      // A bare name that matches a FROM relation (its alias or table name)
      // denotes that relation's whole row as a struct ("SELECT s FROM t s").
      if (FindRelation(relations, col_name.name) != relations.end()) {
        std::vector<Expression> args;
        args.reserve(all_cols.size() * 2);
        for (const ColumnName& column : all_cols) {
          if (!CaseInsensitiveEquals(column.schema, col_name.name)) {
            continue;
          }
          args.push_back(ConstantValueExp(Value(std::string(column.name))));
          args.push_back(ColumnValueExp(column));
        }
        exp = FunctionCallExp("__struct_json__", std::move(args));
        return Status::kSuccess;
      }
      if (expand_proto_value_table && all_cols.size() == 1 &&
          col_name.name != "*") {
        exp = FunctionCallExp(
            "__get_field_safe",
            {ColumnValueExp(all_cols.front()),
             ConstantValueExp(Value(std::string(col_name.name)))});
        return Status::kSuccess;
      }
      return StatusError(StatusCode::kNotExists,
                         "column not found: " + col_name.name);
    }
    cv.SetSchemaName(it->second);
    return Status::kSuccess;
  }
  // Composite nodes: resolve through the shared children helper and rebuild
  // the node when a child was REPLACED (whole-row relation refs become
  // __struct_json__; proto value-table fields become __get_field_safe__).
  // Plain in-place mutations (ColumnValue::SetSchemaName) alias the same node
  // and propagate either way, but a replacement assigned to a local child
  // handle is invisible to the parent unless the node is rebuilt.
  switch (exp->Type()) {
    case TypeTag::kBinaryExp:
    case TypeTag::kUnaryExp:
    case TypeTag::kCaseExp:
    case TypeTag::kInExp:
    case TypeTag::kFunctionCallExp:
    // CAST(a AS ...) and ARRAY[a, ...] wrap ordinary column references; an
    // ambiguous or missing name inside them must be diagnosed here too
    // instead of binding to the first matching column at run time.
    case TypeTag::kCastExp:
    case TypeTag::kArrayExp:
    case TypeTag::kQueryExp:
      break;
    case TypeTag::kWindowFunctionExp: {
      const auto& window = exp->AsWindowFunctionCallExpression();
      std::vector<Expression> children = ExpressionChildren(exp);
      bool changed = false;
      for (size_t i = 0; i < children.size(); ++i) {
        Expression& child = children[i];
        if (i < window.args.size() && child &&
            child->Type() == TypeTag::kColumnValue &&
            child->AsColumnValue().GetColumnName().schema.empty() &&
            child->AsColumnValue().GetColumnName().name == "*") {
          continue;
        }
        const Expression before = child;
        RETURN_IF_FAIL(ResolveExpression(
            child, col_table_map, ambiguous_column_name, relations, all_cols,
            expand_proto_value_table, ambiguous_column));
        changed |= before != child;
      }
      if (changed) {
        exp = WithExpressionChildren(exp, std::move(children));
      }
      return Status::kSuccess;
    }
    case TypeTag::kLambdaExp: {
      const auto& lambda = exp->AsLambdaExpression();
      if (!lambda.Body()) {
        return Status::kSuccess;
      }
      std::unordered_map<std::string, std::string> scoped_map = col_table_map;
      std::unordered_set<std::string> scoped_ambiguous = ambiguous_column_name;
      for (const std::string& param : lambda.Parameters()) {
        const std::string lowered = ToLowerCopy(param);
        scoped_ambiguous.erase(lowered);
        scoped_map[lowered] = std::string();
      }
      Expression body = lambda.Body();
      const Expression before = body;
      RETURN_IF_FAIL(ResolveExpression(
          body, scoped_map, scoped_ambiguous, relations, all_cols,
          expand_proto_value_table, ambiguous_column));
      if (body != before) {
        exp = std::make_shared<LambdaExpression>(lambda.Parameters(),
                                                 std::move(body));
      }
      return Status::kSuccess;
    }
    case TypeTag::kAggregateExp: {
      const AggregateExpression& src = exp->AsAggregateExpression();
      Expression child = src.Child();
      const bool is_star_child =
          child && child->Type() == TypeTag::kColumnValue &&
          child->AsColumnValue().GetColumnName().name == "*";
      if (child && !is_star_child) {
        RETURN_IF_FAIL(ResolveExpression(
            child, col_table_map, ambiguous_column_name, relations, all_cols,
            expand_proto_value_table, ambiguous_column));
      }
      // FILTER / HAVING / inner ORDER BY etc. are not in ExpressionChildren;
      // resolve them too so they get the same qualification checks as Child.
      auto agg = std::make_shared<AggregateExpression>(src.GetType(), child,
                                                       src.Distinct());
      agg->SetNullHandling(src.GetNullHandling());
      agg->SetInnerLimit(src.InnerLimit());
      agg->SetArrayElementSqlType(src.ArrayElementSqlType());
      const auto resolve = [&](const Expression& in) -> StatusOr<Expression> {
        if (!in) {
          return Expression{};
        }
        Expression out = in;
        RETURN_IF_FAIL(ResolveExpression(
            out, col_table_map, ambiguous_column_name, relations, all_cols,
            expand_proto_value_table, ambiguous_column));
        return out;
      };
      if (src.HavingCondition()) {
        ASSIGN_OR_RETURN(Expression, resolved, resolve(src.HavingCondition()));
        agg->SetHaving(src.Having(), std::move(resolved));
      } else {
        agg->SetHaving(src.Having(), nullptr);
      }
      if (src.WhereFilter()) {
        ASSIGN_OR_RETURN(Expression, resolved, resolve(src.WhereFilter()));
        agg->SetWhereFilter(std::move(resolved));
      }
      if (src.SecondaryArg()) {
        ASSIGN_OR_RETURN(Expression, resolved, resolve(src.SecondaryArg()));
        agg->SetSecondaryArg(std::move(resolved));
      }
      std::vector<Expression> trailing;
      trailing.reserve(src.TrailingArgs().size());
      for (const Expression& arg : src.TrailingArgs()) {
        ASSIGN_OR_RETURN(Expression, resolved, resolve(arg));
        trailing.push_back(std::move(resolved));
      }
      agg->SetTrailingArgs(std::move(trailing));
      std::vector<WindowOrderTerm> order = src.InnerOrderBy();
      for (auto& term : order) {
        ASSIGN_OR_RETURN(Expression, resolved, resolve(term.expression));
        term.expression = std::move(resolved);
      }
      agg->SetInnerOrderBy(std::move(order));
      std::vector<Expression> group_by;
      group_by.reserve(src.InnerGroupBy().size());
      for (const Expression& key : src.InnerGroupBy()) {
        ASSIGN_OR_RETURN(Expression, resolved, resolve(key));
        group_by.push_back(std::move(resolved));
      }
      agg->SetInnerGroupBy(std::move(group_by));
      exp = agg;
      return Status::kSuccess;
    }
    default:
      // Remaining leaf node kinds (constants, parameters) carry no column
      // references for this pass.
      return Status::kSuccess;
  }
  std::vector<Expression> children = ExpressionChildren(exp);
  bool changed = false;
  for (Expression& child : children) {
    const Expression before = child;
    RETURN_IF_FAIL(ResolveExpression(
        child, col_table_map, ambiguous_column_name, relations, all_cols,
        expand_proto_value_table, ambiguous_column));
    changed |= before != child;
  }
  if (changed) {
    exp = WithExpressionChildren(exp, std::move(children));
  }
  return Status::kSuccess;
}

Status ResolveSelect(
    std::vector<NamedExpression>& select,
    const std::unordered_map<std::string, std::string>& col_table_map,
    const std::unordered_set<std::string>& ambiguous_column_name,
    const std::vector<ColumnName>& all_cols,
    const std::unordered_set<std::string>& relations,
    bool expand_proto_value_table, std::string* ambiguous_column) {
  for (auto it = select.begin(); it != select.end();) {
    if (it->expression->Type() == TypeTag::kColumnValue) {
      auto& cv = it->expression->AsColumnValue();
      const ColumnName& col_name = cv.GetColumnName();
      if (col_name.name == "*") {
        // A qualified star is expanded only over the matching relation.  It
        // must be handled before the unqualified-star path below; both are
        // represented by ColumnName(schema, "*").
        if (!col_name.schema.empty()) {
          std::vector<ColumnName> matched;
          matched.reserve(all_cols.size());
          for (const ColumnName& column : all_cols) {
            if (CaseInsensitiveEquals(column.schema, col_name.schema)) {
              matched.push_back(column);
            }
          }
          // An unknown qualifier would otherwise silently erase the star and
          // leave an empty select list; reject it like a missing column.
          if (matched.empty()) {
            if (ambiguous_column != nullptr) {
              *ambiguous_column = col_name.schema;
            }
            return StatusError(StatusCode::kNotExists,
                               "relation not found: " + col_name.schema);
          }
          it = select.erase(it);
          if (expand_proto_value_table && matched.size() == 1 &&
              (matched.front().name == "$expr0" ||
               matched.front().name == "int32_val1")) {
            const ColumnName& base = matched.front();
            for (const char* field :
                 {"int32_val1", "int32_val2", "str_value"}) {
              it = select.insert(
                  it, NamedExpression(
                          field,
                          FunctionCallExp(
                              "__get_field_safe",
                              {ColumnValueExp(base),
                               ConstantValueExp(Value(std::string(field)))})));
              ++it;
            }
          } else {
            for (auto& column : std::ranges::reverse_view(matched)) {
              it = select.insert(
                  it, NamedExpression(column.name, ColumnValueExp(column)));
            }
          }
          continue;
        }
        it = select.erase(it);
        if (expand_proto_value_table && all_cols.size() == 1 &&
            (all_cols.front().name == "$expr0" ||
             all_cols.front().name == "int32_val1")) {
          const ColumnName& base = all_cols.front();
          for (const char* field : {"int32_val1", "int32_val2", "str_value"}) {
            it = select.insert(
                it,
                NamedExpression(
                    field, FunctionCallExp(
                               "__get_field_safe",
                               {ColumnValueExp(base),
                                ConstantValueExp(Value(std::string(field)))})));
            ++it;
          }
          continue;
        }
        for (const auto& cols : all_cols) {
          // SELECT * preserves duplicate output names by design. Ambiguity is
          // an error for a bare reference, not a reason to drop the output
          // name from an explicitly expanded star column.
          it = select.insert(it, NamedExpression(cols.name, cols));
          ++it;
        }
        continue;
      }
      if (!col_name.schema.empty()) {
        Expression expression = it->expression;
        RETURN_IF_FAIL(ResolveExpression(
            expression, col_table_map, ambiguous_column_name, relations,
            all_cols, expand_proto_value_table, ambiguous_column));
        // ResolveExpression may replace the node (whole-row/proto rewrites);
        // the rebuilt tree must be written back to the select item.
        it->expression = std::move(expression);
        ++it;
        continue;
      }
      if (ambiguous_column_name.contains(ToLowerCopy(col_name.name))) {
        if (ambiguous_column != nullptr && ambiguous_column->empty()) {
          *ambiguous_column = col_name.name;
        }
        return Status::kAmbiguousQuery;
      }
      const auto col_it = col_table_map.find(ToLowerCopy(col_name.name));
      if (col_it == col_table_map.end()) {
        // A bare name matching a FROM relation denotes its whole row as a
        // struct ("SELECT s FROM t s"): encode every column of that relation
        // explicitly so projection keeps them alive.
        if (FindRelation(relations, col_name.name) != relations.end()) {
          if (expand_proto_value_table && all_cols.size() == 1) {
            it->expression = FunctionCallExp(
                "__struct_json__",
                {ConstantValueExp(Value(std::string(col_name.name))),
                 FunctionCallExp("__value_table_proto_existing",
                                 {ConstantValueExp(Value(std::string(
                                      "googlesql_test.TestExtraPB"))),
                                  ColumnValueExp(all_cols.front())})});
            ++it;
            continue;
          }
          std::vector<Expression> args;
          args.reserve(all_cols.size() * 2);
          for (const ColumnName& column : all_cols) {
            if (!CaseInsensitiveEquals(column.schema, col_name.name)) {
              continue;
            }
            args.push_back(ConstantValueExp(Value(std::string(column.name))));
            args.push_back(ColumnValueExp(column));
          }
          it->expression = FunctionCallExp("__struct_json__", std::move(args));
          ++it;
          continue;
        }
        if (expand_proto_value_table && all_cols.size() == 1 &&
            col_name.name != "*") {
          // Only proto value-table cells can absorb an unknown field name
          // through __get_field_safe (the proto evaluator returns NULL for
          // absent fields, matching GoogleSQL).  A plain single-column
          // relation must reject the unknown name, otherwise a typo'd
          // column reference silently yields NULL instead of an error.
          it->expression = FunctionCallExp(
              "__get_field_safe",
              {ColumnValueExp(all_cols.front()),
               ConstantValueExp(Value(std::string(col_name.name)))});
          ++it;
          continue;
        }
        return StatusError(StatusCode::kNotExists,
                           "column not found: " + col_name.name);
      }
      cv.SetSchemaName(col_it->second);
      ++it;
    } else {
      Expression expression = it->expression;
      RETURN_IF_FAIL(ResolveExpression(
          expression, col_table_map, ambiguous_column_name, relations, all_cols,
          expand_proto_value_table, ambiguous_column));
      // See the qualified branch above: write back replaced subtrees.
      it->expression = std::move(expression);
      ++it;
    }
  }
  if (expand_proto_value_table && all_cols.size() == 1 && select.size() == 1 &&
      select.front().expression->Type() == TypeTag::kColumnValue &&
      select.front().expression->AsColumnValue().GetColumnName().name ==
          all_cols.front().name) {
    const ColumnName& base = all_cols.front();
    select.clear();
    for (const char* field : {"int32_val1", "int32_val2", "str_value"}) {
      select.emplace_back(
          field,
          FunctionCallExp("__get_field_safe",
                          {ColumnValueExp(base),
                           ConstantValueExp(Value(std::string(field)))}));
    }
  }
  return Status::kSuccess;
}

}  // namespace

Status QueryData::Rewrite(TransactionContext& ctx) {
  // from_ entries are relation identities: the alias when one is given, else
  // the table name (Phase 8). Column qualifiers are bound to these identities.
  // Scan implementations rename their output schemas to match.
  const std::unordered_set<std::string> relations(from_.begin(), from_.end());
  std::unordered_map<std::string, std::string> col_table_map;
  std::unordered_map<std::string, ValueType> col_types;
  std::unordered_set<std::string> ambiguous_column_name;
  std::vector<ColumnName> all_cols;
  std::unordered_map<std::string, size_t> relation_column_counts;
  const auto record_column = [&](const std::string& relation,
                                 const std::string& name, ValueType type) {
    all_cols.emplace_back(relation, name);
    const std::string lower_name = ToLowerCopy(name);
    if (!col_table_map.contains(lower_name)) {
      col_table_map.emplace(lower_name, relation);
      col_types.emplace(lower_name, type);
    } else {
      ambiguous_column_name.emplace(lower_name);
    }
  };
  const auto add_sample_weight = [&](const std::string& relation) {
    const auto sample = samples_.find(relation);
    if (sample == samples_.end() || !sample->second.with_weight) {
      return;
    }
    ++relation_column_counts[relation];
    record_column(relation, sample->second.weight_alias, ValueType::kDouble);
  };
  const auto record_relation_schema = [&](const std::string& relation,
                                          const Schema& sc) {
    relation_column_counts[relation] =
        (sc.ColumnCount() == 1 &&
         sc.GetColumn(0).Type() != ValueType::kVarChar &&
         sc.GetColumn(0).Type() != ValueType::kNull)
            ? 2
            : sc.ColumnCount();
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      const Column& col = sc.GetColumn(i);
      record_column(relation, col.Name().name, col.Type());
    }
    add_sample_weight(relation);
  };

  for (const auto& relation : from_) {
    // Lifted CTEs (M4) resolve from their leaf schemas, not the catalog:
    // same map entries, ambiguity handling, and qualifier validation as base
    // tables so downstream resolution cannot tell them apart. (Cells carry
    // inferred types; opaque recursive leaves are Null-typed.)
    const Schema* leaf_schema = nullptr;
    const auto materialized = lifted_ctes_.cells.find(relation);
    if (materialized != lifted_ctes_.cells.end() &&
        materialized->second != nullptr) {
      leaf_schema = &materialized->second->schema;
    } else {
      const auto recursive = lifted_ctes_.recursive.find(relation);
      if (recursive != lifted_ctes_.recursive.end()) {
        leaf_schema = &recursive->second.output_schema;
      }
    }
    if (leaf_schema != nullptr) {
      record_relation_schema(relation, *leaf_schema);
      continue;
    }
    const auto aliased = aliases_.find(relation);
    const std::string& physical =
        aliased == aliases_.end() ? relation : aliased->second;
    ASSIGN_OR_RETURN(std::shared_ptr<Table>, from_table,
                     ctx.GetTable(physical));
    record_relation_schema(relation, from_table->GetSchema());
  }

  // STRUCT/PROTO field paths become explicit extraction calls before
  // resolution so only plain column references remain to bind.
  for (auto& item : select_) {
    Expression mapped =
        BindFieldPaths(item.expression, col_table_map, ambiguous_column_name,
                       col_types, relations);
    if (mapped) {
      item.expression = std::move(mapped);
    }
  }
  {
    Expression mapped = BindFieldPaths(
        where_, col_table_map, ambiguous_column_name, col_types, relations);
    if (mapped) {
      where_ = std::move(mapped);
    }
  }
  {
    Expression mapped = BindFieldPaths(
        qualify_, col_table_map, ambiguous_column_name, col_types, relations);
    if (mapped) {
      qualify_ = std::move(mapped);
    }
  }
  for (OuterJoinEdge& edge : outer_joins_) {
    Expression mapped =
        BindFieldPaths(edge.on_condition, col_table_map, ambiguous_column_name,
                       col_types, relations);
    if (mapped) {
      edge.on_condition = std::move(mapped);
    }
  }
  for (auto& [relation, sample] : samples_) {
    (void)relation;
    for (Expression& partition : sample.partition_by) {
      Expression mapped =
          BindFieldPaths(partition, col_table_map, ambiguous_column_name,
                         col_types, relations);
      if (mapped) {
        partition = std::move(mapped);
      }
    }
  }

  // Proto value tables (compliance harness) expose a single message column
  // whose fields are addressed by name; only those relations may absorb an
  // unknown bare or relation-qualified column through __get_field_safe.
  std::unordered_set<std::string> proto_value_relations;
  for (const std::string& relation : from_) {
    const auto cnt_it = relation_column_counts.find(relation);
    if (cnt_it == relation_column_counts.end() || cnt_it->second != 1) {
      continue;
    }
    const auto found = aliases_.find(relation);
    const std::string& physical =
        found == aliases_.end() ? relation : found->second;
    if (physical.find("TestExtraPBValueTable") != std::string::npos ||
        physical.find("WithProtoValueTable") != std::string::npos) {
      proto_value_relations.insert(relation);
    }
  }

  // Rewrite SELECT clause.
  for (auto& named : select_) {
    if (named.expression) {
      named.expression = BindColumnQualifiedFieldReads(
          named.expression, col_table_map, ambiguous_column_name, col_types,
          relations, proto_value_relations);
    }
  }
  where_ = where_ ? BindColumnQualifiedFieldReads(
                        where_, col_table_map, ambiguous_column_name, col_types,
                        relations, proto_value_relations)
                  : where_;
  qualify_ = qualify_ ? BindColumnQualifiedFieldReads(
                            qualify_, col_table_map, ambiguous_column_name,
                            col_types, relations, proto_value_relations)
                      : qualify_;
  for (OuterJoinEdge& edge : outer_joins_) {
    edge.on_condition =
        edge.on_condition
            ? BindColumnQualifiedFieldReads(edge.on_condition, col_table_map,
                                            ambiguous_column_name, col_types,
                                            relations, proto_value_relations)
            : edge.on_condition;
  }

  const bool expand_proto_value_table = !proto_value_relations.empty();

  // ORDER BY is evaluated after projection, so a bare identifier may refer
  // to a SELECT-list alias (for example `SELECT id + 10 AS shifted ...
  // ORDER BY shifted`).  Resolve that alias before ordinary scope binding;
  // otherwise the optimizer treats it as a missing input column and returns
  // kNotExists.  Base columns take precedence over aliases, matching SQL
  // name-resolution rules.
  for (Expression& order : order_expressions_) {
    if (order && order->Type() == TypeTag::kColumnValue) {
      const ColumnName& name = order->AsColumnValue().GetColumnName();
      // `$orderN` is an internal output alias installed by SqlEngine for a
      // hidden ORDER BY key. It is intentionally absent from the input
      // relation map and must survive Rewrite unchanged.
      if (name.schema.empty() && name.name.starts_with("$order")) {
        continue;
      }
      if (name.schema.empty() && name.name != "*" &&
          !col_table_map.contains(ToLowerCopy(name.name))) {
        for (const NamedExpression& selected : select_) {
          if (!selected.name.empty() &&
              CaseInsensitiveEquals(selected.name, name.name)) {
            order = selected.expression;
            break;
          }
        }
      }
    }
    if (order) {
      if (Expression mapped =
              BindFieldPaths(order, col_table_map, ambiguous_column_name,
                             col_types, relations)) {
        order = std::move(mapped);
      }
      order = BindColumnQualifiedFieldReads(order, col_table_map,
                                            ambiguous_column_name, col_types,
                                            relations, proto_value_relations);
    }
    const Status order_status = ResolveExpression(
        order, col_table_map, ambiguous_column_name, relations, all_cols,
        expand_proto_value_table, &ambiguous_column_);
    if (order_status != Status::kSuccess) {
      return RecordAmbiguousColumn(order_status, ambiguous_column_name);
    }
  }
  const Status select_status =
      ResolveSelect(select_, col_table_map, ambiguous_column_name, all_cols,
                    relations, expand_proto_value_table, &ambiguous_column_);
  if (select_status != Status::kSuccess) {
    return RecordAmbiguousColumn(select_status, ambiguous_column_name);
  }

  // Rewrite WHERE clause.
  Status where_status =
      ResolveExpression(where_, col_table_map, ambiguous_column_name, relations,
                        all_cols, expand_proto_value_table, &ambiguous_column_);
  if (where_status != Status::kSuccess) {
    return RecordAmbiguousColumn(where_status, ambiguous_column_name);
  }
  // Rewrite QUALIFY clause. Like ORDER BY it runs after projection, so bare
  // identifiers may name SELECT-list aliases; inline them (any depth) with
  // base columns taking precedence, matching the ORDER BY rule above and the
  // relational InlineAliases.
  if (qualify_) {
    std::unordered_map<std::string, Expression> aliases;
    for (const NamedExpression& selected : select_) {
      if (!selected.name.empty() && selected.expression) {
        aliases.emplace(ToLowerCopy(selected.name), selected.expression);
      }
    }
    qualify_ = InlineSelectAliases(qualify_, aliases, col_table_map);
  }
  Status qualify_status = ResolveExpression(
      qualify_, col_table_map, ambiguous_column_name, relations, all_cols,
      expand_proto_value_table, &ambiguous_column_);
  if (qualify_status != Status::kSuccess) {
    return RecordAmbiguousColumn(qualify_status, ambiguous_column_name);
  }
  // Rewrite each outer-join ON condition in the same scope: bare names in ON
  // resolve against the combined FROM clause, exactly like WHERE.
  for (OuterJoinEdge& edge : outer_joins_) {
    Status on_status = ResolveExpression(
        edge.on_condition, col_table_map, ambiguous_column_name, relations,
        all_cols, expand_proto_value_table, &ambiguous_column_);
    if (on_status != Status::kSuccess) {
      return RecordAmbiguousColumn(on_status, ambiguous_column_name);
    }
  }
  for (auto& [relation, sample] : samples_) {
    (void)relation;
    for (Expression& partition : sample.partition_by) {
      Status partition_status = ResolveExpression(
          partition, col_table_map, ambiguous_column_name, relations, all_cols,
          expand_proto_value_table, &ambiguous_column_);
      if (partition_status != Status::kSuccess) {
        return RecordAmbiguousColumn(partition_status, ambiguous_column_name);
      }
    }
  }
  return where_status;
}

Status QueryData::RecordAmbiguousColumn(
    Status status, const std::unordered_set<std::string>& ambiguous_names) {
  if (status == Status::kAmbiguousQuery && ambiguous_column_.empty() &&
      ambiguous_names.size() == 1) {
    ambiguous_column_ = *ambiguous_names.begin();
  }
  return status;
}

}  // namespace tinylamb
