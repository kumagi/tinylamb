/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "query/join_reduction.hpp"

#include <algorithm>
#include <cctype>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/log_message.hpp"
#include "common/set_operation.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/window_eval.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/bytecode.hpp"
#include "expression/cast_expression.hpp"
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
#include "expression/window_function_expression.hpp"
#include "query/select_rewrites.hpp"
#include "query/statement.hpp"
#include "table/table.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

bool RejectsNulls(const Expression& expression,
                  const std::unordered_set<std::string>& qualifiers);
bool NeverFalse(const Expression& expression,
                const std::unordered_set<std::string>& qualifiers);

struct JoinGroupingRelation {
  std::string name;
  const Schema* schema{nullptr};
};

bool ResolveJoinRelationColumn(const std::vector<JoinGroupingRelation>& rels,
                               const ColumnName& column,
                               JoinGroupingRelation* out_rel) {
  if (column.name.empty() || column.name == "*") {
    return false;
  }
  if (!column.schema.empty()) {
    for (const JoinGroupingRelation& cand : rels) {
      if (IdentifierEquals(cand.name, column.schema) &&
          cand.schema->Offset(ColumnName("", column.name)) >= 0) {
        if (out_rel != nullptr) {
          *out_rel = cand;
        }
        return true;
      }
    }
    return false;
  }
  const JoinGroupingRelation* found = nullptr;
  for (const JoinGroupingRelation& cand : rels) {
    if (cand.schema->Offset(ColumnName("", column.name)) < 0) {
      continue;
    }
    if (found != nullptr) {
      return false;
    }
    found = &cand;
  }
  if (found == nullptr) {
    return false;
  }
  if (out_rel != nullptr) {
    *out_rel = *found;
  }
  return true;
}

Expression SubstituteSelectAliasesStopComplex(  // NOLINT(misc-no-recursion)
    const Expression& expr,
    const std::unordered_map<std::string, Expression>& aliases) {
  if (!expr) {
    return expr;
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    const ColumnName& column = expr->AsColumnValue().GetColumnName();
    if (column.schema.empty()) {
      if (const auto found = aliases.find(column.name);
          found != aliases.end()) {
        return found->second;
      }
    }
    return expr;
  }
  if (expr->Type() == TypeTag::kAggregateExp ||
      expr->Type() == TypeTag::kWindowFunctionExp ||
      expr->Type() == TypeTag::kQueryExp) {
    return expr;
  }
  const std::vector<Expression> children = ExpressionChildren(expr);
  if (children.empty()) {
    return expr;
  }
  std::vector<Expression> mapped;
  mapped.reserve(children.size());
  for (const Expression& child : children) {
    mapped.push_back(SubstituteSelectAliasesStopComplex(child, aliases));
  }
  return WithExpressionChildren(expr, std::move(mapped));
}

bool ExprIsImmutableJoinCond(  // NOLINT(misc-no-recursion)
    const Expression& expr) {
  if (!expr) {
    return true;
  }
  switch (expr->Type()) {
    case TypeTag::kQueryExp:
    case TypeTag::kAggregateExp:
    case TypeTag::kWindowFunctionExp:
      return false;
    case TypeTag::kFunctionCallExp:
      if (GetFunctionVolatility(expr->AsFunctionCallExpression().FuncName()) !=
          Volatility::kImmutable) {
        return false;
      }
      break;
    default:
      break;
  }
  return std::ranges::all_of(ExpressionChildren(expr), ExprIsImmutableJoinCond);
}

bool SelectHasStarOrModifiers(const SelectStatement& stmt) {
  return std::ranges::any_of(
      stmt.SelectList(), [](const NamedExpression& item) {
        if (item.star_modifiers != nullptr || !item.expression) {
          return true;
        }
        if (item.expression->Type() == TypeTag::kColumnValue &&
            item.expression->AsColumnValue().GetColumnName().name == "*") {
          return true;
        }
        if (item.expression->Type() == TypeTag::kFunctionCallExp) {
          const auto& fn = item.expression->AsFunctionCallExpression();
          if (fn.FuncName() == "__value_table_value" ||
              fn.FuncName() == "__proto_new") {
            return true;
          }
        }
        return false;
      });
}

std::string OutputColumnNameOrCol(const NamedExpression& item) {
  if (!item.name.empty()) {
    return item.name;
  }
  if (item.expression && item.expression->Type() == TypeTag::kColumnValue) {
    const ColumnName& col = item.expression->AsColumnValue().GetColumnName();
    if (!col.name.empty() && col.name != "*") {
      return col.name;
    }
  }
  return {};
}

constexpr bool IsIdempotentAgg(AggregationType type) noexcept {
  switch (type) {
    case AggregationType::kMin:
    case AggregationType::kMax:
    case AggregationType::kLogicalAnd:
    case AggregationType::kLogicalOr:
    case AggregationType::kBitAnd:
    case AggregationType::kBitOr:
      return true;
    default:
      return false;
  }
}

bool PullInnerJoinsBeforeLeftJoinsOne(
    SelectStatement* stmt, TransactionContext& ctx,
    const std::unordered_map<std::string, std::shared_ptr<SelectStatement>>&
        ctes) {
  if (stmt == nullptr || stmt->Sources().size() < 3 ||
      !stmt->UnionAll().empty() || stmt->GetSetOperationTree() != nullptr ||
      SelectHasStarOrModifiers(*stmt)) {
    return false;
  }
  struct SourceInfo {
    std::string alias;
    std::string table;
    std::unordered_set<std::string> lowered_cols;
    std::vector<std::string> using_columns;
  };
  auto resolve_source_info =
      [&](const SelectSource& src) -> std::optional<SourceInfo> {
    if (src.is_lateral || src.unnest || src.sample || src.from_nested_join ||
        (src.join_type != JoinType::kCross &&
         src.join_type != JoinType::kInner &&
         src.join_type != JoinType::kLeft)) {
      return std::nullopt;
    }
    SourceInfo info;
    info.table = src.table;
    info.alias = src.alias.empty() ? src.table : src.alias;
    info.using_columns = src.using_columns;
    if (info.alias.empty()) {
      return std::nullopt;
    }
    const SelectStatement* sub = nullptr;
    if (src.query != nullptr) {
      sub = src.query.get();
    } else if (const auto cte_it = ctes.find(src.table); cte_it != ctes.end()) {
      sub = cte_it->second.get();
    }
    if (sub != nullptr) {
      if (SelectHasStarOrModifiers(*sub)) {
        return std::nullopt;
      }
      for (const NamedExpression& item : sub->SelectList()) {
        const std::string out_nm = OutputColumnNameOrCol(item);
        if (out_nm.empty()) {
          return std::nullopt;
        }
        info.lowered_cols.insert(AsciiToLower(out_nm));
      }
      return info;
    }
    StatusOr<std::shared_ptr<Table>> tbl = ctx.GetTable(src.table);
    if (!tbl.HasValue()) {
      return std::nullopt;
    }
    const Schema& schema = tbl.Value()->GetSchema();
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      info.lowered_cols.insert(AsciiToLower(schema.GetColumn(i).Name().name));
    }
    return info;
  };

  std::vector<SelectSource> sources = stmt->Sources();
  std::vector<SourceInfo> infos;
  infos.reserve(sources.size());
  for (const SelectSource& s : sources) {
    std::optional<SourceInfo> inf = resolve_source_info(s);
    if (!inf.has_value()) {
      return false;
    }
    infos.push_back(std::move(*inf));
  }

  bool any_swapped = false;
  bool progress = true;
  while (progress) {
    progress = false;
    for (size_t i = 1; i + 1 < sources.size(); ++i) {
      if (sources[i].join_type != JoinType::kLeft ||
          (sources[i + 1].join_type != JoinType::kInner &&
           sources[i + 1].join_type != JoinType::kCross)) {
        continue;
      }
      const SelectSource& c_src = sources[i + 1];
      const SourceInfo& b_info = infos[i];
      bool ok = true;
      if (c_src.join_condition) {
        if (!ExprIsImmutableJoinCond(c_src.join_condition)) {
          ok = false;
        } else {
          for (const ColumnName& col : c_src.join_condition->TouchedColumns()) {
            if (col.name == "*") {
              ok = false;
              break;
            }
            if (!col.schema.empty()) {
              if (IdentifierEquals(col.schema, b_info.alias) ||
                  (!b_info.table.empty() &&
                   IdentifierEquals(col.schema, b_info.table))) {
                ok = false;
                break;
              }
            } else if (b_info.lowered_cols.contains(AsciiToLower(col.name))) {
              ok = false;
              break;
            }
          }
        }
      }
      if (ok) {
        const auto using_reads = [](const std::vector<std::string>& cols,
                                    const SourceInfo& other) {
          return std::ranges::any_of(cols, [&](const std::string& col) {
            return other.lowered_cols.contains(AsciiToLower(col));
          });
        };
        if (using_reads(c_src.using_columns, b_info) ||
            using_reads(sources[i].using_columns, infos[i + 1])) {
          ok = false;
        }
      }
      if (!ok) {
        continue;
      }
      std::swap(sources[i], sources[i + 1]);
      std::swap(infos[i], infos[i + 1]);
      any_swapped = true;
      progress = true;
    }
  }
  if (any_swapped) {
    stmt->SetSources(std::move(sources));
  }
  return any_swapped;
}

// Lean proof: lean/TinylambOpt/NullRejectionAndGroupRewrites.lean
//   (repairedIsStrict_sound, cpp_empty_in_isFalse_bug)
bool IsStrictOnQualifiers(const Expression& expression,
                          const std::unordered_set<std::string>& qualifiers) {
  if (!expression) {
    return false;
  }
  switch (expression->Type()) {
    case TypeTag::kColumnValue: {
      const ColumnName& column = expression->AsColumnValue().GetColumnName();
      return !column.schema.empty() && qualifiers.contains(column.schema);
    }
    case TypeTag::kBinaryExp: {
      const auto& binary = expression->AsBinaryExpression();
      switch (binary.Op()) {
        case BinaryOperation::kAdd:
        case BinaryOperation::kSubtract:
        case BinaryOperation::kMultiply:
        case BinaryOperation::kDivide:
        case BinaryOperation::kModulo:
        case BinaryOperation::kShiftLeft:
        case BinaryOperation::kShiftRight:
        case BinaryOperation::kXor:
          return IsStrictOnQualifiers(binary.Left(), qualifiers) ||
                 IsStrictOnQualifiers(binary.Right(), qualifiers);
        default:
          return false;
      }
    }
    case TypeTag::kCastExp:
      return IsStrictOnQualifiers(expression->AsCastExpression().Child(),
                                  qualifiers);
    case TypeTag::kUnaryExp: {
      const auto& unary = expression->AsUnaryExpression();
      if (unary.Op() == UnaryOperation::kNot ||
          unary.Op() == UnaryOperation::kMinus ||
          unary.Op() == UnaryOperation::kBitwiseNot) {
        return IsStrictOnQualifiers(unary.Child(), qualifiers);
      }
      return false;
    }
    case TypeTag::kInExp: {
      const InExpression& in = expression->AsInExpression();
      // `NULL IN ()` evaluates to FALSE in SQL, not NULL, so an empty IN list
      // is NOT NULL-strict (`(r.a IN ()) IS FALSE` is TRUE on padded rows).
      // `x IN (padded.y)` is NULL on padded rows too: when every list element
      // is NULL the comparison set cannot produce a TRUE, so the list side
      // proves NULL-strictness just as the child side does.
      if (in.list_.empty()) {
        return false;
      }
      return IsStrictOnQualifiers(in.child_, qualifiers) ||
             std::ranges::all_of(in.list_, [&](const Expression& item) {
               return IsStrictOnQualifiers(item, qualifiers);
             });
    }
    case TypeTag::kFunctionCallExp: {
      const auto& function = expression->AsFunctionCallExpression();
      const std::string& name = function.FuncName();
      if (name != "abs" && name != "lower" && name != "upper" &&
          name != "length" && name != "trim") {
        return false;
      }
      return std::ranges::any_of(function.Args(), [&](const Expression& arg) {
        return IsStrictOnQualifiers(arg, qualifiers);
      });
    }
    default:
      return false;
  }
}

// True when evaluating `expression` with every column qualified by
// `qualifier` bound to NULL can only yield FALSE or NULL, never TRUE.
// NULL-padded rows of an outer join therefore never survive a WHERE conjunct
// with this property, which makes the outer join reducible to an inner join.
// Lean proof: lean/TinylambOpt/BagRel.lean (outer_to_inner_join_sound) &
//   lean/TinylambOpt/NullRejectionAndGroupRewrites.lean
//   (repairedRejectsAndNeverFalse_sound, cpp_empty_in_isFalse_bug,
//   cpp_neverFalse_sub_and_bitNot_bug)
bool RejectsNulls(const Expression& expression,
                  const std::unordered_set<std::string>& qualifiers) {
  if (!expression) {
    return false;
  }
  switch (expression->Type()) {
    case TypeTag::kColumnValue: {
      const ColumnName& column = expression->AsColumnValue().GetColumnName();
      return !column.schema.empty() && qualifiers.contains(column.schema);
    }
    case TypeTag::kConstantValue:
      // Constants do not depend on the padded columns, so a constant TRUE
      // keeps the padded rows alive.
      return false;
    case TypeTag::kBinaryExp: {
      const BinaryExpression& binary = expression->AsBinaryExpression();
      switch (binary.Op()) {
        case BinaryOperation::kAnd:
          // FALSE/NULL on either side rejects the row.
          return RejectsNulls(binary.Left(), qualifiers) ||
                 RejectsNulls(binary.Right(), qualifiers);
        case BinaryOperation::kOr:
          // Both sides must independently reject NULLs: `a IS NULL OR b > 1`
          // is satisfied by a padded row whose `b` is a real NULL.
          return RejectsNulls(binary.Left(), qualifiers) &&
                 RejectsNulls(binary.Right(), qualifiers);
        case BinaryOperation::kXor:
        case BinaryOperation::kAdd:
        case BinaryOperation::kSubtract:
        case BinaryOperation::kMultiply:
        case BinaryOperation::kDivide:
        case BinaryOperation::kModulo:
        case BinaryOperation::kShiftLeft:
        case BinaryOperation::kShiftRight:
          // Non-zero integer operands can combine to zero or non-zero (`0 - 1`
          // is truthy while `1 - 1` is falsy), so only a guaranteed NULL
          // operand makes the arithmetic/bitwise result provably NULL.
          return IsStrictOnQualifiers(binary.Left(), qualifiers) ||
                 IsStrictOnQualifiers(binary.Right(), qualifiers);
        case BinaryOperation::kEquals:
        case BinaryOperation::kNotEquals:
        case BinaryOperation::kLessThan:
        case BinaryOperation::kLessThanEquals:
        case BinaryOperation::kGreaterThan:
        case BinaryOperation::kGreaterThanEquals:
        case BinaryOperation::kLike:
        case BinaryOperation::kNotLike:
        case BinaryOperation::kIsDistinctFrom:
        case BinaryOperation::kIsNotDistinctFrom:
          // Any NULL operand makes the comparison NULL: one rejecting side
          // is enough.  Null-safe comparisons are two-valued and therefore
          // cannot prove that a NULL-padded outer row is rejected.
          if (binary.Op() == BinaryOperation::kIsDistinctFrom ||
              binary.Op() == BinaryOperation::kIsNotDistinctFrom) {
            return false;
          }
          return IsStrictOnQualifiers(binary.Left(), qualifiers) ||
                 IsStrictOnQualifiers(binary.Right(), qualifiers);
      }
      return false;
    }
    case TypeTag::kUnaryExp: {
      const UnaryExpression& unary = expression->AsUnaryExpression();
      switch (unary.Op()) {
        case UnaryOperation::kNot:
          // NOT flips the property: NOT(e) is FALSE or NULL exactly when e
          // is TRUE or NULL ("never false").  RejectsNulls(child) alone is
          // unsound: it also allows FALSE, and NOT FALSE = TRUE keeps a
          // padded row alive (`NOT (padded.a > 5 AND other.x > 100)`).
          return NeverFalse(unary.Child(), qualifiers);
        case UnaryOperation::kMinus:
        case UnaryOperation::kBitwiseNot:
          return IsStrictOnQualifiers(unary.Child(), qualifiers);
        case UnaryOperation::kIsNull:
        case UnaryOperation::kIsNotTrue:
        case UnaryOperation::kIsNotFalse:
          return false;
        case UnaryOperation::kIsNotNull:
        case UnaryOperation::kIsTrue:
        case UnaryOperation::kIsFalse:
          return IsStrictOnQualifiers(unary.Child(), qualifiers);
      }
      return false;
    }
    case TypeTag::kInExp: {
      const InExpression& in = expression->AsInExpression();
      if (!in.list_.empty()) {
        // `padded_col IN (1, 2)` is NULL for padded rows when the operand
        // rejects; the value list cannot resurrect a NULL operand. The dual
        // case `real_col IN (padded_col)` is also NULL-rejecting: every list
        // element becomes NULL, so no comparison can evaluate TRUE.
        return IsStrictOnQualifiers(in.child_, qualifiers) ||
               std::ranges::all_of(in.list_, [&](const Expression& item) {
                 return IsStrictOnQualifiers(item, qualifiers);
               });
      }
      return false;
    }
    default:
      // CASE, function calls, subqueries: no structural proof, stay
      // conservative and keep the outer join.
      return false;
  }
}

// True when evaluating `expression` with every column qualified by
// `qualifier` bound to NULL can only yield TRUE or NULL, never FALSE.  This
// is the dual property `NOT(...)` needs: NOT(e) is FALSE or NULL exactly
// when e never evaluates FALSE on a padded row.
bool NeverFalse(const Expression& expression,
                const std::unordered_set<std::string>& qualifiers) {
  if (!expression) {
    return false;
  }
  switch (expression->Type()) {
    case TypeTag::kColumnValue: {
      // A padded column evaluates to NULL in filter (boolean) context.
      const ColumnName& column = expression->AsColumnValue().GetColumnName();
      return !column.schema.empty() && qualifiers.contains(column.schema);
    }
    case TypeTag::kConstantValue: {
      // NULL is the third truth value, not FALSE, so a NULL constant never
      // evaluates FALSE. Only an explicit FALSE constant does.
      const Value& v = expression->AsConstantValue().GetValue();
      return v.IsNull() || v.Truthy();
    }
    case TypeTag::kBinaryExp: {
      const BinaryExpression& binary = expression->AsBinaryExpression();
      switch (binary.Op()) {
        case BinaryOperation::kAnd:
          // FALSE survives AND unless every operand is TRUE/NULL.
          return NeverFalse(binary.Left(), qualifiers) &&
                 NeverFalse(binary.Right(), qualifiers);
        case BinaryOperation::kOr:
          // FALSE OR NULL is NULL: one never-false side is enough.
          return NeverFalse(binary.Left(), qualifiers) ||
                 NeverFalse(binary.Right(), qualifiers);
        // NOLINTNEXTLINE(bugprone-branch-clone) distinct intent in each branch
        case BinaryOperation::kXor:
        case BinaryOperation::kAdd:
        case BinaryOperation::kSubtract:
        case BinaryOperation::kMultiply:
        case BinaryOperation::kDivide:
        case BinaryOperation::kModulo:
        case BinaryOperation::kShiftLeft:
        case BinaryOperation::kShiftRight:
          // Non-zero operands can cancel to 0 (`1 - 1 = 0`, `1 ^ 1 = 0`,
          // `1 / 2 = 0`), which is falsy under `NOT(...)`; only a guaranteed
          // NULL operand keeps the result NULL (never FALSE).
          return IsStrictOnQualifiers(binary.Left(), qualifiers) ||
                 IsStrictOnQualifiers(binary.Right(), qualifiers);
        case BinaryOperation::kEquals:
        case BinaryOperation::kNotEquals:
        case BinaryOperation::kLessThan:
        case BinaryOperation::kLessThanEquals:
        case BinaryOperation::kGreaterThan:
        case BinaryOperation::kGreaterThanEquals:
        case BinaryOperation::kLike:
        case BinaryOperation::kNotLike:
          // Any NULL operand makes the comparison NULL: the rejecting-side
          // proof carries over verbatim.
          return IsStrictOnQualifiers(binary.Left(), qualifiers) ||
                 IsStrictOnQualifiers(binary.Right(), qualifiers);
        case BinaryOperation::kIsDistinctFrom:
        case BinaryOperation::kIsNotDistinctFrom:
          // Two-valued: a padded NULL side yields a concrete FALSE too.
          return false;
      }
      return false;
    }
    case TypeTag::kUnaryExp: {
      const UnaryExpression& unary = expression->AsUnaryExpression();
      switch (unary.Op()) {
        case UnaryOperation::kNot:
          // NOT(e) is never false exactly when e never returns TRUE, which
          // is precisely RejectsNulls(e).
          return RejectsNulls(unary.Child(), qualifiers);
        case UnaryOperation::kMinus:
        case UnaryOperation::kBitwiseNot:
          // `~(-1) == 0` is falsy even though `-1` is truthy; require strict
          // NULL propagation rather than truthiness preservation.
          return IsStrictOnQualifiers(unary.Child(), qualifiers);
        default:
          // IS-family predicates return concrete FALSE for many padded-row
          // shapes (`padded.a IS NOT NULL`); no structural proof.
          return false;
      }
    }
    default:
      return false;
  }
}

bool ContainsQueryNode(const Expression& expression) {
  if (!expression) {
    return false;
  }
  if (expression->Type() == TypeTag::kQueryExp) {
    return true;
  }
  return std::ranges::any_of(ExpressionChildren(expression), ContainsQueryNode);
}

bool QualifyExpressionWithCatalog(  // NOLINT(misc-no-recursion)
    Expression* expr,
    const std::vector<std::pair<std::string, const Schema*>>& relations) {
  if (expr == nullptr || !*expr) {
    return true;
  }
  if ((*expr)->Type() == TypeTag::kWindowFunctionExp ||
      (*expr)->Type() == TypeTag::kQueryExp) {
    return false;
  }
  if ((*expr)->Type() == TypeTag::kColumnValue) {
    const ColumnName& col = (*expr)->AsColumnValue().GetColumnName();
    if (col.name == "*" || col.name.empty()) {
      return false;
    }
    if (!col.schema.empty()) {
      return true;
    }
    std::string matched_rel;
    for (const auto& [rel_name, schema] : relations) {
      if (schema != nullptr && schema->Offset(ColumnName("", col.name)) >= 0) {
        if (!matched_rel.empty() && matched_rel != rel_name) {
          return false;
        }
        matched_rel = rel_name;
      }
    }
    if (matched_rel.empty()) {
      return false;
    }
    *expr = ColumnValueExp(ColumnName(matched_rel, col.name));
    return true;
  }
  if ((*expr)->Type() == TypeTag::kAggregateExp) {
    const auto& agg = (*expr)->AsAggregateExpression();
    if (!agg.Child()) {
      return true;
    }
    // NeedsGroupContext() already rejects every aggregate carrying a HAVING
    // modifier, an inner ORDER BY / LIMIT, a secondary argument or trailing
    // arguments, so the copy below only ever handles a plain per-row fold.
    // Keep the check explicit: copying only Child/Distinct/IgnoreNulls/
    // ArrayElementSqlType would silently drop the group-context state if this
    // guard were ever relaxed.
    if (agg.NeedsGroupContext() || agg.HasWhereFilter() ||
        !agg.InnerGroupBy().empty() ||
        agg.Having() != AggregateHavingModifier::kNone ||
        !agg.InnerOrderBy().empty() || agg.InnerLimit().has_value() ||
        agg.SecondaryArg() || !agg.TrailingArgs().empty()) {
      return false;
    }
    Expression child = agg.Child();
    if (!QualifyExpressionWithCatalog(&child, relations)) {
      return false;
    }
    if (child.get() != agg.Child().get()) {
      auto copy = std::make_shared<AggregateExpression>(
          agg.GetType(), std::move(child), agg.Distinct());
      copy->SetNullHandling(agg.GetNullHandling());
      copy->SetArrayElementSqlType(agg.ArrayElementSqlType());
      *expr = std::move(copy);
    }
    return true;
  }
  const std::vector<Expression> children = ExpressionChildren(*expr);
  if (children.empty()) {
    return true;
  }
  bool changed = false;
  std::vector<Expression> updated;
  updated.reserve(children.size());
  for (Expression child : children) {
    const ExpressionBase* orig_ptr = child.get();
    if (!QualifyExpressionWithCatalog(&child, relations)) {
      return false;
    }
    if (child.get() != orig_ptr) {
      changed = true;
    }
    updated.push_back(std::move(child));
  }
  if (changed) {
    *expr = WithExpressionChildren(*expr, std::move(updated));
  }
  return true;
}

Expression SubstituteUnmatchedAggregates(  // NOLINT(misc-no-recursion)
    const Expression& expr) {
  if (!expr) {
    return expr;
  }
  if (expr->Type() == TypeTag::kAggregateExp) {
    const auto& agg = expr->AsAggregateExpression();
    if (agg.GetType() == AggregationType::kCount) {
      return ConstantValueExp(Value(int64_t{0}));
    }
    return ColumnValueExp(ColumnName("__unmatched_having__", "val"));
  }
  const std::vector<Expression> children = ExpressionChildren(expr);
  if (children.empty()) {
    return expr;
  }
  std::vector<Expression> mapped;
  mapped.reserve(children.size());
  for (const Expression& child : children) {
    mapped.push_back(SubstituteUnmatchedAggregates(child));
  }
  Expression rebuilt = WithExpressionChildren(expr, std::move(mapped));
  if (rebuilt && rebuilt->Type() == TypeTag::kBinaryExp) {
    const auto& bin = rebuilt->AsBinaryExpression();
    if (bin.Left() && bin.Right() &&
        bin.Left()->Type() == TypeTag::kConstantValue &&
        bin.Right()->Type() == TypeTag::kConstantValue) {
      const Value& lv = bin.Left()->AsConstantValue().GetValue();
      const Value& rv = bin.Right()->AsConstantValue().GetValue();
      if (!lv.IsNull() && !rv.IsNull() && lv.type == ValueType::kInt64 &&
          rv.type == ValueType::kInt64) {
        const int64_t l = lv.value.int_value;
        const int64_t r = rv.value.int_value;
        switch (bin.Op()) {
          case BinaryOperation::kEquals:
            return ConstantValueExp(Value(l == r));
          case BinaryOperation::kNotEquals:
            return ConstantValueExp(Value(l != r));
          case BinaryOperation::kLessThan:
            return ConstantValueExp(Value(l < r));
          case BinaryOperation::kLessThanEquals:
            return ConstantValueExp(Value(l <= r));
          case BinaryOperation::kGreaterThan:
            return ConstantValueExp(Value(l > r));
          case BinaryOperation::kGreaterThanEquals:
            return ConstantValueExp(Value(l >= r));
          default:
            break;
        }
      }
    }
  }
  return rebuilt;
}

// Lean proof: lean/TinylambOpt/AvgMinMaxHavingDistinct.lean
//   (having_null_rejecting_demotes_left_join_sound,
//    having_demote_breaks_count_star_on_coarse_group)
// Checks whether HAVING rejects groups whose padded-side (`qualifiers`) rows
// are all unmatched while ensuring unmatched rows contribute nothing to mixed
// groups (no COUNT(*), all aggregates are non-context
// SUM/AVG/MIN/MAX/COUNT(expr) strict on qualifiers, and GROUP BY / bare columns
// never touch qualifiers).
bool HavingRejectsNullsOnPaddedSide(
    const SelectStatement& statement,
    const std::vector<std::pair<std::string, const Schema*>>* catalog_rels,
    const std::unordered_set<std::string>& qualifiers) {
  if (!statement.Having() || qualifiers.empty() ||
      ContainsQueryNode(statement.Having()) || !statement.UnionAll().empty() ||
      statement.GetSetOperationTree() != nullptr || statement.Qualify() ||
      statement.HasDistinctOn()) {
    return false;
  }

  std::unordered_map<std::string, Expression> aliases;
  for (const NamedExpression& item : statement.SelectList()) {
    if (!item.name.empty() && item.expression) {
      // A duplicate output name is invalid SQL and the executor's alias
      // resolution falls back rather than picking one; prove nothing here
      // instead of rewriting HAVING with an arbitrarily chosen first match.
      if (!aliases.emplace(item.name, item.expression).second) {
        return false;
      }
    }
  }
  // Aliases may reference other aliases (`SELECT SUM(x) AS s, s + 1 AS t ...
  // HAVING t > 5`), so expand them transitively. The active set breaks cycles
  // such as `SELECT x AS x` instead of recursing forever.
  std::unordered_set<std::string> expanding_aliases;
  const std::function<Expression(const Expression&)> substitute_aliases =
      [&](const Expression& expr) -> Expression {
    if (!expr) {
      return expr;
    }
    if (expr->Type() == TypeTag::kColumnValue) {
      const ColumnName& col = expr->AsColumnValue().GetColumnName();
      if (col.schema.empty()) {
        const auto found = aliases.find(col.name);
        if (found != aliases.end() &&
            expanding_aliases.insert(col.name).second) {
          Expression expanded = substitute_aliases(found->second);
          expanding_aliases.erase(col.name);
          return expanded;
        }
      }
      return expr;
    }
    if (expr->Type() == TypeTag::kAggregateExp ||
        expr->Type() == TypeTag::kWindowFunctionExp ||
        expr->Type() == TypeTag::kQueryExp) {
      return expr;
    }
    const std::vector<Expression> children = ExpressionChildren(expr);
    if (children.empty()) {
      return expr;
    }
    std::vector<Expression> mapped;
    mapped.reserve(children.size());
    for (const Expression& child : children) {
      mapped.push_back(substitute_aliases(child));
    }
    return WithExpressionChildren(expr, std::move(mapped));
  };

  auto normalize = [&](Expression expr, bool apply_aliases) -> Expression {
    if (!expr) {
      return expr;
    }
    if (apply_aliases) {
      expr = substitute_aliases(expr);
    }
    if (catalog_rels != nullptr && !catalog_rels->empty()) {
      if (!QualifyExpressionWithCatalog(&expr, *catalog_rels)) {
        return {};
      }
    }
    return expr;
  };

  bool ok = true;
  std::vector<const AggregateExpression*> aggs;
  aggs.reserve(statement.SelectList().size());
  const std::function<void(const Expression&)> inspect_expr =
      [&](const Expression& expr) {
        if (!expr || !ok) {
          return;
        }
        if (expr->Type() == TypeTag::kWindowFunctionExp ||
            expr->Type() == TypeTag::kQueryExp) {
          ok = false;
          return;
        }
        if (expr->Type() == TypeTag::kAggregateExp) {
          aggs.push_back(&expr->AsAggregateExpression());
          return;
        }
        if (expr->Type() == TypeTag::kColumnValue) {
          const ColumnName& col = expr->AsColumnValue().GetColumnName();
          if (col.schema.empty() || col.name == "*" ||
              qualifiers.contains(col.schema)) {
            ok = false;
          }
          return;
        }
        for (const Expression& child : ExpressionChildren(expr)) {
          inspect_expr(child);
        }
      };

  std::vector<Expression> normalized_selects;
  normalized_selects.reserve(statement.SelectList().size());
  for (const NamedExpression& item : statement.SelectList()) {
    Expression norm = normalize(item.expression, false);
    if (!norm) {
      return false;
    }
    inspect_expr(norm);
    normalized_selects.push_back(std::move(norm));
  }
  std::vector<Expression> normalized_groups;
  normalized_groups.reserve(statement.GroupBy().size());
  if (!statement.IsGroupAll()) {
    for (const Expression& gk : statement.GroupBy()) {
      Expression norm = normalize(gk, true);
      if (!norm) {
        return false;
      }
      inspect_expr(norm);
      normalized_groups.push_back(std::move(norm));
    }
  }
  Expression normalized_having = normalize(statement.Having(), true);
  if (!normalized_having) {
    return false;
  }
  inspect_expr(normalized_having);

  std::vector<Expression> normalized_orders;
  normalized_orders.reserve(statement.OrderBy().size());
  for (const auto& term : statement.OrderBy()) {
    Expression norm = normalize(term.expression, true);
    if (!norm) {
      return false;
    }
    inspect_expr(norm);
    normalized_orders.push_back(std::move(norm));
  }
  if (!ok || aggs.empty()) {
    return false;
  }

  for (const AggregateExpression* agg : aggs) {
    if (agg->NeedsGroupContext() || agg->HasWhereFilter() ||
        !agg->InnerGroupBy().empty() || !agg->Child()) {
      return false;
    }
    switch (agg->GetType()) {
      case AggregationType::kSum:
      case AggregationType::kAvg:
      case AggregationType::kMin:
      case AggregationType::kMax:
      case AggregationType::kCount:
        break;
      default:
        return false;
    }
    if (!ExpressionCannotThrowForPlanner(agg->Child()) ||
        !IsStrictOnQualifiers(agg->Child(), qualifiers)) {
      return false;
    }
  }

  const std::unordered_set<std::string> synth_qual{"__unmatched_having__"};
  // NOLINTNEXTLINE(readability-use-anyofallof) explicit loop is clearer here
  for (const Expression& conj : SplitConjuncts(normalized_having)) {
    const Expression probe = SubstituteUnmatchedAggregates(conj);
    if (!probe) {
      continue;
    }
    if (probe->Type() == TypeTag::kConstantValue) {
      const Value& v = probe->AsConstantValue().GetValue();
      if (v.IsNull() || !v.Truthy()) {
        return true;
      }
      continue;
    }
    if (RejectsNulls(probe, synth_qual)) {
      return true;
    }
  }
  return false;
}

}  // namespace

bool ReduceOuterJoins(SelectStatement* statement, TransactionContext* ctx) {
  if (statement == nullptr) {
    return false;
  }
  const bool has_usable_where =
      statement->WhereClause() && !ContainsQueryNode(statement->WhereClause());
  const bool has_usable_having =
      statement->Having() && !ContainsQueryNode(statement->Having());
  if (!has_usable_where && !has_usable_having) {
    return false;
  }
  std::vector<SelectSource> sources = statement->Sources();
  if (sources.empty()) {
    return false;
  }
  bool has_outer_join = false;
  for (size_t i = 1; i < sources.size(); ++i) {
    const SelectSource& src = sources[i];
    if ((src.join_type == JoinType::kLeft ||
         src.join_type == JoinType::kRight ||
         src.join_type == JoinType::kFull) &&
        src.query == nullptr && src.unnest == nullptr &&
        !src.from_nested_join) {
      has_outer_join = true;
      break;
    }
  }
  if (!has_outer_join) {
    return false;
  }

  const auto source_name = [&](const SelectSource& source) {
    return source.alias.empty() ? source.table : source.alias;
  };
  std::vector<std::shared_ptr<Table>> table_holders;
  table_holders.reserve(sources.size());
  std::vector<std::pair<std::string, const Schema*>> catalog_rels;
  catalog_rels.reserve(sources.size());
  bool catalog_complete = ctx != nullptr;
  if (ctx != nullptr) {
    for (const SelectSource& src : sources) {
      if (src.table.empty() || src.query != nullptr || src.unnest != nullptr ||
          src.from_nested_join) {
        catalog_complete = false;
        break;
      }
      StatusOr<std::shared_ptr<Table>> tbl = ctx->GetTable(src.table);
      if (!tbl.HasValue()) {
        // This rewrite is best-effort (bool result), so it cannot fail the
        // statement. Do not swallow the diagnostic, though: a corrupt catalog
        // or an I/O error is a real failure that the later planning path must
        // report, and the log gives the operator a reason for the fallback.
        LOG(WARN) << "ReduceOuterJoins: GetTable(" << src.table
                  << ") failed: " << ToString(tbl.GetStatus()) << " ("
                  << tbl.GetStatus().GetMessage() << ")";
        catalog_complete = false;
        break;
      }
      table_holders.push_back(tbl.MoveValue());
      catalog_rels.emplace_back(source_name(src),
                                &table_holders.back()->GetSchema());
    }
  }
  const auto* rels_ptr = catalog_complete ? &catalog_rels : nullptr;
  Expression qualified_where = statement->WhereClause();
  if (has_usable_where && rels_ptr != nullptr) {
    Expression candidate = qualified_where;
    if (QualifyExpressionWithCatalog(&candidate, *rels_ptr)) {
      qualified_where = std::move(candidate);
    }
  }

  bool changed = false;
  for (size_t i = 1; i < sources.size(); ++i) {
    SelectSource& source = sources[i];
    if (source.join_type != JoinType::kLeft &&
        source.join_type != JoinType::kRight &&
        source.join_type != JoinType::kFull) {
      continue;
    }
    if (source.query != nullptr || source.unnest != nullptr ||
        source.from_nested_join) {
      continue;
    }
    std::unordered_set<std::string> prefix;
    prefix.reserve(i);
    for (size_t j = 0; j < i; ++j) {
      const std::string name = source_name(sources[j]);
      if (!name.empty()) {
        prefix.insert(name);
      }
    }
    std::unordered_set<std::string> right;
    const std::string right_name = source_name(source);
    if (!right_name.empty()) {
      right.insert(right_name);
    }
    const auto side_rejected =
        [&](const std::unordered_set<std::string>& quals) {
          if (has_usable_where && RejectsNulls(qualified_where, quals)) {
            return true;
          }
          if (has_usable_having &&
              HavingRejectsNullsOnPaddedSide(*statement, rels_ptr, quals)) {
            return true;
          }
          return false;
        };
    bool rejects = false;
    if (source.join_type == JoinType::kLeft) {
      rejects = side_rejected(right);
    } else if (source.join_type == JoinType::kRight) {
      rejects = side_rejected(prefix);
    } else {
      rejects = side_rejected(prefix) && side_rejected(right);
    }
    if (rejects) {
      source.join_type = JoinType::kInner;
      changed = true;
    }
  }
  if (changed) {
    statement->SetSources(std::move(sources));
  }
  return changed;
}

// Lean proof: lean/TinylambOpt/AvgMinMaxHavingDistinct.lean
//   (unused_left_join_elim_idempotent_aggs_sound)
bool EliminateUnusedOuterJoinsForIdempotentResult(SelectStatement* select,
                                                  TransactionContext& ctx) {
  if (select == nullptr || select->Sources().size() < 2 ||
      !select->UnionAll().empty() || select->GetSetOperationTree() != nullptr ||
      select->Qualify() || select->ForUpdate() || select->HasDistinctOn()) {
    return false;
  }
  std::vector<SelectSource> sources = select->Sources();
  std::vector<std::shared_ptr<Table>> table_holders;
  std::vector<JoinGroupingRelation> relations;
  table_holders.reserve(sources.size());
  relations.reserve(sources.size());
  std::unordered_set<std::string> seen_names;
  for (size_t i = 0; i < sources.size(); ++i) {
    const SelectSource& src = sources[i];
    if (src.table.empty() || src.query != nullptr || src.unnest ||
        src.is_lateral || src.from_nested_join || !src.using_columns.empty() ||
        src.sample.has_value() ||
        (i > 0 && (src.join_type == JoinType::kRight ||
                   src.join_type == JoinType::kFull))) {
      return false;
    }
    StatusOr<std::shared_ptr<Table>> table = ctx.GetTable(src.table);
    if (!table.HasValue()) {
      return false;
    }
    std::string rel_name = src.alias.empty() ? src.table : src.alias;
    if (!seen_names.insert(AsciiToLower(rel_name)).second) {
      return false;
    }
    table_holders.push_back(table.MoveValue());
    relations.push_back({.name = std::move(rel_name),
                         .schema = &table_holders.back()->GetSchema()});
  }

  std::unordered_map<std::string, Expression> aliases;
  for (const NamedExpression& item : select->SelectList()) {
    if (!item.name.empty() && item.expression) {
      aliases.emplace(item.name, item.expression);
    }
  }
  const auto substitute_aliases = [&](const Expression& expr) {
    return SubstituteSelectAliasesStopComplex(expr, aliases);
  };

  bool ok = true;
  std::vector<const AggregateExpression*> aggs;
  std::unordered_set<std::string> used_relations;
  const std::function<void(const Expression&)> collect_usage =
      [&](const Expression& expr) {
        if (!expr || !ok) {
          return;
        }
        if (expr->Type() == TypeTag::kWindowFunctionExp ||
            expr->Type() == TypeTag::kQueryExp) {
          ok = false;
          return;
        }
        if (expr->Type() == TypeTag::kAggregateExp) {
          const auto& agg = expr->AsAggregateExpression();
          aggs.push_back(&agg);
          if (agg.Child()) {
            collect_usage(agg.Child());
          }
          if (agg.HasWhereFilter()) {
            collect_usage(agg.WhereFilter());
          }
          return;
        }
        if (expr->Type() == TypeTag::kColumnValue) {
          const ColumnName& col = expr->AsColumnValue().GetColumnName();
          if (col.name == "*" || col.name.empty()) {
            ok = false;
            return;
          }
          JoinGroupingRelation resolved;
          if (!ResolveJoinRelationColumn(relations, col, &resolved)) {
            ok = false;
            return;
          }
          used_relations.insert(resolved.name);
          return;
        }
        for (const Expression& child : ExpressionChildren(expr)) {
          collect_usage(child);
        }
      };

  for (const NamedExpression& item : select->SelectList()) {
    collect_usage(item.expression);
  }
  if (!select->IsGroupAll()) {
    for (const Expression& gk : select->GroupBy()) {
      collect_usage(substitute_aliases(gk));
    }
  }
  collect_usage(substitute_aliases(select->Having()));
  for (const auto& term : select->OrderBy()) {
    collect_usage(substitute_aliases(term.expression));
  }
  collect_usage(select->WhereClause());
  if (!ok) {
    return false;
  }

  const bool multiplicity_insensitive = [&]() {
    if (aggs.empty()) {
      return select->Distinct() && select->GroupBy().empty() &&
             !select->Having();
    }
    return std::ranges::all_of(aggs, [](const AggregateExpression* agg) {
      if (agg->NeedsGroupContext() || !agg->InnerGroupBy().empty()) {
        return false;
      }
      if (IsIdempotentAgg(agg->GetType())) {
        return true;
      }
      return agg->Distinct() && agg->Child() != nullptr &&
             (agg->GetType() == AggregationType::kCount ||
              agg->GetType() == AggregationType::kSum ||
              agg->GetType() == AggregationType::kAvg);
    });
  }();
  if (!multiplicity_insensitive) {
    return false;
  }

  const auto resolve_scalar_type =
      [&](const Expression& expr,
          const std::vector<JoinGroupingRelation>& scope)
      -> std::optional<ValueType> {
    if (!expr) {
      return std::nullopt;
    }
    if (expr->Type() == TypeTag::kConstantValue) {
      return expr->AsConstantValue().GetValue().type;
    }
    if (expr->Type() == TypeTag::kColumnValue) {
      const ColumnName& col = expr->AsColumnValue().GetColumnName();
      JoinGroupingRelation rel;
      if (!ResolveJoinRelationColumn(scope, col, &rel) ||
          rel.schema == nullptr) {
        return std::nullopt;
      }
      const int off = rel.schema->Offset(ColumnName("", col.name));
      if (off < 0) {
        return std::nullopt;
      }
      return rel.schema->GetColumn(static_cast<size_t>(off)).Type();
    }
    return std::nullopt;
  };
  const std::function<bool(const Expression&,
                           const std::vector<JoinGroupingRelation>&)>
      on_cannot_throw =
          [&](const Expression& expr,
              const std::vector<JoinGroupingRelation>& scope) -> bool {
    if (!expr) {
      return false;
    }
    if (ExpressionCannotThrowForPlanner(expr)) {
      return true;
    }
    switch (expr->Type()) {
      case TypeTag::kBinaryExp: {
        const auto& bin = expr->AsBinaryExpression();
        if (!on_cannot_throw(bin.Left(), scope) ||
            !on_cannot_throw(bin.Right(), scope)) {
          return false;
        }
        switch (bin.Op()) {
          case BinaryOperation::kAnd:
          case BinaryOperation::kOr:
          case BinaryOperation::kXor:
            return true;
          case BinaryOperation::kEquals:
          case BinaryOperation::kNotEquals:
          case BinaryOperation::kLessThan:
          case BinaryOperation::kLessThanEquals:
          case BinaryOperation::kGreaterThan:
          case BinaryOperation::kGreaterThanEquals:
          case BinaryOperation::kIsDistinctFrom:
          case BinaryOperation::kIsNotDistinctFrom: {
            const auto lt = resolve_scalar_type(bin.Left(), scope);
            const auto rt = resolve_scalar_type(bin.Right(), scope);
            if (!lt || !rt || *lt == ValueType::kArray ||
                *rt == ValueType::kArray) {
              return false;
            }
            if (*lt == ValueType::kNull || *rt == ValueType::kNull ||
                *lt == *rt) {
              return true;
            }
            return (*lt == ValueType::kInt64 || *lt == ValueType::kDouble ||
                    *lt == ValueType::kNumeric) &&
                   (*rt == ValueType::kInt64 || *rt == ValueType::kDouble ||
                    *rt == ValueType::kNumeric);
          }
          default:
            return false;
        }
      }
      case TypeTag::kUnaryExp: {
        const auto& u = expr->AsUnaryExpression();
        switch (u.Op()) {
          case UnaryOperation::kNot:
          case UnaryOperation::kIsNull:
          case UnaryOperation::kIsNotNull:
          case UnaryOperation::kIsTrue:
          case UnaryOperation::kIsFalse:
          case UnaryOperation::kIsNotTrue:
          case UnaryOperation::kIsNotFalse:
            return on_cannot_throw(u.Child(), scope);
          default:
            return false;
        }
      }
      default:
        return false;
    }
  };

  std::vector<bool> keep(sources.size(), true);
  bool dropped_any = false;
  for (size_t idx = sources.size(); idx-- > 1;) {
    const SelectSource& cand = sources[idx];
    if (cand.join_type != JoinType::kLeft || !cand.join_condition ||
        ContainsQueryNode(cand.join_condition)) {
      continue;
    }
    const std::string& cand_name = relations[idx].name;
    if (used_relations.contains(cand_name)) {
      continue;
    }
    bool referenced_by_later_on = false;
    for (size_t j = idx + 1; j < sources.size(); ++j) {
      if (!keep[j] || !sources[j].join_condition) {
        continue;
      }
      if (ContainsQueryNode(sources[j].join_condition)) {
        referenced_by_later_on = true;
        break;
      }
      for (const ColumnName& col :
           sources[j].join_condition->TouchedColumns()) {
        JoinGroupingRelation res;
        if (!ResolveJoinRelationColumn(relations, col, &res) ||
            res.name == cand_name) {
          referenced_by_later_on = true;
          break;
        }
      }
      if (referenced_by_later_on) {
        break;
      }
    }
    if (referenced_by_later_on) {
      continue;
    }
    std::vector<JoinGroupingRelation> prefix_rels;
    for (size_t p = 0; p <= idx; ++p) {
      if (keep[p]) {
        prefix_rels.push_back(relations[p]);
      }
    }
    bool on_valid = on_cannot_throw(cand.join_condition, prefix_rels);
    if (on_valid) {
      for (const ColumnName& col : cand.join_condition->TouchedColumns()) {
        if (!ResolveJoinRelationColumn(prefix_rels, col, nullptr)) {
          on_valid = false;
          break;
        }
      }
    }
    if (!on_valid) {
      continue;
    }
    keep[idx] = false;
    dropped_any = true;
  }
  if (!dropped_any) {
    return false;
  }

  std::vector<SelectSource> remaining;
  remaining.reserve(sources.size());
  for (size_t i = 0; i < sources.size(); ++i) {
    if (keep[i]) {
      remaining.push_back(std::move(sources[i]));
    }
  }
  select->SetSources(std::move(remaining));
  return true;
}

// Lean proof: lean/TinylambOpt/UnionAndJoinRewrites.lean
//   (outer_join_intervening_inner_to_antijoin_sound,
//    inner_prefix_reorder_and_filter_under_left_joins_sound)
bool PullInnerJoinsBeforeLeftJoins(SelectStatement* select,
                                   TransactionContext& ctx) {
  if (select == nullptr) {
    return false;
  }
  bool changed = false;
  for (const auto& [name, body] : select->WithQueries()) {
    if (select->IsRecursiveWith(name) || body == nullptr) {
      continue;
    }
    changed |= PullInnerJoinsBeforeLeftJoinsOne(body.get(), ctx,
                                                select->WithQueries());
  }
  for (const SelectSource& src : select->Sources()) {
    if (src.query != nullptr && !src.is_lateral) {
      changed |= PullInnerJoinsBeforeLeftJoinsOne(src.query.get(), ctx,
                                                  select->WithQueries());
    }
  }
  changed |=
      PullInnerJoinsBeforeLeftJoinsOne(select, ctx, select->WithQueries());
  return changed;
}

namespace {

using select_rewrite_detail::ExplicitOrColumnOutputName;
using select_rewrite_detail::ExprAstEquals;
using select_rewrite_detail::FlattenGroupedDerivedJoinCore;
using select_rewrite_detail::InferSelectItemOutputName;
using select_rewrite_detail::LoweredStarName;
using select_rewrite_detail::MapExpression;
using select_rewrite_detail::SelectListHasStarOrModifiers;
using select_rewrite_detail::TpcdsExprHasParam;
using select_rewrite_detail::TpcdsStmtHasParam;
using select_rewrite_detail::TryMapExpression;

bool ExprHasParamOrSubqueryOrVolatile(  // NOLINT(misc-no-recursion)
    const Expression& expr) {
  if (!expr) {
    return false;
  }
  if (expr->Type() == TypeTag::kQueryExp ||
      expr->Type() == TypeTag::kWindowFunctionExp ||
      dynamic_cast<const ParameterSlot*>(expr.get()) != nullptr) {
    return true;
  }
  if (expr->Type() == TypeTag::kFunctionCallExp &&
      GetFunctionVolatility(expr->AsFunctionCallExpression().FuncName()) !=
          Volatility::kImmutable) {
    return true;
  }
  return std::ranges::any_of(ExpressionChildren(expr),
                             ExprHasParamOrSubqueryOrVolatile);
}

struct ResolvedBaseRel {
  size_t rel_idx{0};
  std::string table_name;
  std::string qualifier;
  bool has_explicit_alias{false};
  std::shared_ptr<Table> table;
  Schema schema;
};

struct ResolvedColRef {
  size_t rel_idx{0};
  slot_t slot{0};
  bool operator==(const ResolvedColRef& o) const noexcept {
    return rel_idx == o.rel_idx && slot == o.slot;
  }
};

std::optional<slot_t> FindColInSchema(const Schema& schema,
                                      std::string_view col_name) {
  std::optional<slot_t> found;
  for (slot_t c = 0; c < schema.ColumnCount(); ++c) {
    if (IdentifierEquals(schema.GetColumn(c).Name().name, col_name)) {
      if (found.has_value()) {
        return std::nullopt;
      }
      found = c;
    }
  }
  return found;
}

bool ResolvePlainBaseSources(const SelectStatement& stmt,
                             const std::unordered_set<std::string>& cte_names,
                             TransactionContext& ctx,
                             std::vector<ResolvedBaseRel>* out) {
  out->clear();
  if (stmt.Sources().empty()) {
    return false;
  }
  std::unordered_set<std::string> seen_quals;
  seen_quals.reserve(stmt.Sources().size());
  out->reserve(stmt.Sources().size());
  for (size_t i = 0; i < stmt.Sources().size(); ++i) {
    const SelectSource& src = stmt.Sources()[i];
    if (src.query != nullptr || src.unnest != nullptr || src.is_lateral ||
        src.table.empty() || src.sample.has_value() ||
        !src.using_columns.empty() || src.from_nested_join) {
      return false;
    }
    if (cte_names.contains(LoweredStarName(src.table)) ||
        stmt.WithQueries().contains(src.table)) {
      return false;
    }
    StatusOr<std::shared_ptr<Table>> tbl = ctx.GetTable(src.table);
    if (!tbl.HasValue() || tbl.Value() == nullptr) {
      return false;
    }
    const std::string qual = src.alias.empty() ? src.table : src.alias;
    if (!seen_quals.insert(LoweredStarName(qual)).second) {
      return false;
    }
    out->push_back(ResolvedBaseRel{
        .rel_idx = i,
        .table_name = src.table,
        .qualifier = qual,
        .has_explicit_alias =
            !src.alias.empty() && !IdentifierEquals(src.alias, src.table),
        .table = tbl.Value(),
        .schema = tbl.Value()->GetSchema(),
    });
  }
  return true;
}

std::optional<ResolvedColRef> ResolveColRef(
    const ColumnName& cn, const std::vector<ResolvedBaseRel>& rels) {
  if (cn.name.empty() || cn.name == "*") {
    return std::nullopt;
  }
  std::optional<ResolvedColRef> match;
  for (const ResolvedBaseRel& r : rels) {
    if (!cn.schema.empty() && !IdentifierEquals(r.qualifier, cn.schema) &&
        !(r.has_explicit_alias == false &&
          IdentifierEquals(r.table_name, cn.schema))) {
      continue;
    }
    const auto slot = FindColInSchema(r.schema, cn.name);
    if (!slot.has_value()) {
      if (!cn.schema.empty() && (IdentifierEquals(r.qualifier, cn.schema) ||
                                 (!r.has_explicit_alias &&
                                  IdentifierEquals(r.table_name, cn.schema)))) {
        return std::nullopt;
      }
      continue;
    }
    if (match.has_value()) {
      return std::nullopt;
    }
    match = ResolvedColRef{.rel_idx = r.rel_idx, .slot = *slot};
  }
  return match;
}

bool CollectResolvedExprRelations(const Expression& expr,
                                  const std::vector<ResolvedBaseRel>& rels,
                                  std::unordered_set<size_t>* touched_rels) {
  if (!expr) {
    return true;
  }
  for (const ColumnName& cn : expr->TouchedColumns()) {
    const auto res = ResolveColRef(cn, rels);
    if (!res.has_value()) {
      return false;
    }
    touched_rels->insert(res->rel_idx);
  }
  return true;
}

bool ComparableEquijoinColumns(const Column& a, const Column& b) noexcept {
  return !a.IsInterval() && !b.IsInterval() && a.Type() == b.Type() &&
         a.IsUnsigned() == b.IsUnsigned() &&
         a.GetTextDomain() == b.GetTextDomain() &&
         a.GetCollation() == b.GetCollation() &&
         (a.Type() == ValueType::kInt64 || a.Type() == ValueType::kDate ||
          a.Type() == ValueType::kDouble || a.Type() == ValueType::kVarChar);
}

void CollectCteNamesInScope(const SelectStatement& stmt,
                            std::unordered_set<std::string>* cte_names) {
  for (const auto& [name, body] : stmt.WithQueries()) {
    (void)body;
    cte_names->insert(LoweredStarName(name));
  }
}

std::string OutputColumnNameAt(const SelectStatement& stmt, size_t idx) {
  return ExplicitOrColumnOutputName(stmt.SelectList()[idx]);
}

bool IsSafeDisjointTagValue(const Value& val) noexcept {
  if (val.IsNull() || val.Collation() != 0) {
    return false;
  }
  return val.type == ValueType::kVarChar || val.type == ValueType::kInt64 ||
         val.type == ValueType::kDate;
}

bool ExtractPureUnionAllBranches(  // NOLINT(misc-no-recursion)
    const SelectStatement& union_stmt,
    std::vector<std::shared_ptr<SelectStatement>>* out_branches) {
  if (union_stmt.UnionDistinct() || union_stmt.UnionByName() ||
      union_stmt.HasLimit() || union_stmt.Offset() != 0 ||
      !union_stmt.OrderBy().empty() || !union_stmt.WithQueries().empty()) {
    return false;
  }
  if (union_stmt.UnionAll().empty() &&
      union_stmt.GetSetOperationTree() == nullptr &&
      union_stmt.GroupBy().empty() && !union_stmt.IsGroupAll() &&
      !union_stmt.Having() && !union_stmt.Distinct() &&
      !union_stmt.HasDistinctOn() && !union_stmt.WhereClause() &&
      !union_stmt.Qualify() && !union_stmt.ForUpdate() &&
      !union_stmt.AsStruct() && !union_stmt.WithTies() &&
      !SelectListHasStarOrModifiers(union_stmt) &&
      union_stmt.Sources().size() == 1) {
    const SelectSource& sq = union_stmt.Sources()[0];
    if (sq.query != nullptr && !sq.unnest && !sq.is_lateral && !sq.sample &&
        sq.using_columns.empty() && !sq.from_nested_join &&
        !sq.join_condition) {
      std::vector<std::shared_ptr<SelectStatement>> inner_branches;
      if (ExtractPureUnionAllBranches(*sq.query, &inner_branches) &&
          !inner_branches.empty() &&
          inner_branches[0]->SelectList().size() ==
              union_stmt.SelectList().size()) {
        bool passthrough = true;
        for (size_t c = 0; c < union_stmt.SelectList().size(); ++c) {
          const NamedExpression& outer_item = union_stmt.SelectList()[c];
          const std::string inner_nm =
              ExplicitOrColumnOutputName(inner_branches[0]->SelectList()[c]);
          const std::string outer_nm = ExplicitOrColumnOutputName(outer_item);
          if (inner_nm.empty() || outer_nm.empty() ||
              !IdentifierEquals(outer_nm, inner_nm) || !outer_item.expression ||
              outer_item.expression->Type() != TypeTag::kColumnValue) {
            passthrough = false;
            break;
          }
          const ColumnName& oc =
              outer_item.expression->AsColumnValue().GetColumnName();
          if ((!oc.schema.empty() &&
               (sq.alias.empty() || !IdentifierEquals(oc.schema, sq.alias))) ||
              !IdentifierEquals(oc.name, inner_nm)) {
            passthrough = false;
            break;
          }
        }
        if (passthrough) {
          *out_branches = std::move(inner_branches);
          return true;
        }
      }
    }
  }
  for (const SetOperationMatch& m : union_stmt.Matches()) {
    if (m.by_name || m.corresponding || !m.columns.empty()) {
      return false;
    }
  }
  if (const auto& tree = union_stmt.GetSetOperationTree(); tree != nullptr) {
    if (tree->first == nullptr || tree->branches.empty() ||
        tree->kinds.size() != tree->branches.size()) {
      return false;
    }
    for (SetOperationKind k : tree->kinds) {
      if (k != SetOperationKind::kUnionAll) {
        return false;
      }
    }
    out_branches->push_back(std::make_shared<SelectStatement>(*tree->first));
    for (const auto& br : tree->branches) {
      if (br == nullptr) {
        return false;
      }
      out_branches->push_back(std::make_shared<SelectStatement>(*br));
    }
    return out_branches->size() >= 2;
  }
  if (union_stmt.UnionAll().empty() ||
      union_stmt.SetOperationKinds().size() != union_stmt.UnionAll().size()) {
    return false;
  }
  for (SetOperationKind k : union_stmt.SetOperationKinds()) {
    if (k != SetOperationKind::kUnionAll) {
      return false;
    }
  }
  auto head = std::make_shared<SelectStatement>(union_stmt);
  head->ClearUnionAll();
  out_branches->push_back(std::move(head));
  for (const auto& br : union_stmt.UnionAll()) {
    if (br == nullptr) {
      return false;
    }
    out_branches->push_back(std::make_shared<SelectStatement>(*br));
  }
  return out_branches->size() >= 2;
}

bool ResolveInnerOuterScoped(const ColumnName& cn,
                             const std::vector<ResolvedBaseRel>& inner_rels,
                             const std::vector<ResolvedBaseRel>& outer_rels,
                             bool* is_inner_out, ResolvedColRef* ref_out) {
  if (cn.name.empty() || cn.name == "*") {
    return false;
  }
  if (!cn.schema.empty()) {
    if (const auto ir = ResolveColRef(cn, inner_rels)) {
      *is_inner_out = true;
      *ref_out = *ir;
      return true;
    }
    if (const auto or_ref = ResolveColRef(cn, outer_rels)) {
      *is_inner_out = false;
      *ref_out = *or_ref;
      return true;
    }
    return false;
  }
  if (const auto islot = FindColInSchema(inner_rels[0].schema, cn.name)) {
    *is_inner_out = true;
    *ref_out = ResolvedColRef{.rel_idx = 0, .slot = *islot};
    return true;
  }
  if (const auto or_ref = ResolveColRef(cn, outer_rels)) {
    *is_inner_out = false;
    *ref_out = *or_ref;
    return true;
  }
  return false;
}

std::optional<Expression> RewriteInnerColsOnly(
    const Expression& expr, const std::vector<ResolvedBaseRel>& inner_rels,
    const std::vector<ResolvedBaseRel>& outer_rels, bool with_qualifier) {
  const std::string& inner_qual = inner_rels[0].qualifier;
  return TryMapExpression(
      expr, [](const Expression&) { return true; },
      [&](const Expression& node, bool*) -> std::optional<Expression> {
        if (node->Type() == TypeTag::kColumnValue) {
          bool is_in = false;
          ResolvedColRef rr;
          if (!ResolveInnerOuterScoped(node->AsColumnValue().GetColumnName(),
                                       inner_rels, outer_rels, &is_in, &rr) ||
              !is_in) {
            return std::nullopt;
          }
          const std::string& cname =
              inner_rels[0].schema.GetColumn(rr.slot).Name().name;
          return ColumnValueExp(with_qualifier ? ColumnName(inner_qual, cname)
                                               : ColumnName(cname));
        }
        return node;
      });
}

bool SynthesizeTransitiveEquijoinsOneSelect(
    SelectStatement* stmt, const std::unordered_set<std::string>& ctes,
    TransactionContext& ctx) {
  if (stmt == nullptr || stmt->Sources().size() < 3 || !stmt->WhereClause()) {
    return false;
  }
  for (const SelectSource& s : stmt->Sources()) {
    if (s.join_type != JoinType::kCross && s.join_type != JoinType::kInner) {
      return false;
    }
  }
  std::vector<ResolvedBaseRel> rels;
  if (!ResolvePlainBaseSources(*stmt, ctes, ctx, &rels)) {
    return false;
  }

  std::vector<Expression> conjs = SplitConjuncts(stmt->WhereClause());
  std::vector<ResolvedColRef> nodes;
  std::vector<size_t> parent;
  nodes.reserve(conjs.size() * 2);
  parent.reserve(conjs.size() * 2);
  auto get_node = [&](const ResolvedColRef& r) -> size_t {
    for (size_t i = 0; i < nodes.size(); ++i) {
      if (nodes[i] == r) {
        return i;
      }
    }
    const size_t id = nodes.size();
    nodes.push_back(r);
    parent.push_back(id);
    return id;
  };
  auto find_root = [&](size_t x) {
    while (parent[x] != x) {
      parent[x] = parent[parent[x]];
      x = parent[x];
    }
    return x;
  };

  struct PairHash {
    size_t operator()(const std::pair<size_t, size_t>& p) const noexcept {
      const size_t a = std::hash<size_t>{}(p.first);
      const size_t b = std::hash<size_t>{}(p.second);
      return a ^ (b + static_cast<size_t>(0x9e3779b97f4a7c15ULL) + (a << 6) +
                  (a >> 2));
    }
  };
  std::unordered_set<std::pair<size_t, size_t>, PairHash> existing_pairs;

  auto ingest_eq = [&](const Expression& c) {
    if (!c || c->Type() != TypeTag::kBinaryExp ||
        c->AsBinaryExpression().Op() != BinaryOperation::kEquals) {
      return;
    }
    const auto& bin = c->AsBinaryExpression();
    if (!bin.Left() || bin.Left()->Type() != TypeTag::kColumnValue ||
        !bin.Right() || bin.Right()->Type() != TypeTag::kColumnValue) {
      return;
    }
    const auto lr =
        ResolveColRef(bin.Left()->AsColumnValue().GetColumnName(), rels);
    const auto rr =
        ResolveColRef(bin.Right()->AsColumnValue().GetColumnName(), rels);
    if (!lr.has_value() || !rr.has_value() || lr->rel_idx == rr->rel_idx) {
      return;
    }
    const Column& ca = rels[lr->rel_idx].schema.GetColumn(lr->slot);
    const Column& cb = rels[rr->rel_idx].schema.GetColumn(rr->slot);
    if (!ComparableEquijoinColumns(ca, cb)) {
      return;
    }
    const size_t na = get_node(*lr);
    const size_t nb = get_node(*rr);
    existing_pairs.insert({std::min(na, nb), std::max(na, nb)});
    const size_t ra = find_root(na);
    const size_t rb = find_root(nb);
    if (ra != rb) {
      parent[rb] = ra;
    }
  };

  for (const Expression& c : conjs) {
    ingest_eq(c);
  }
  for (const SelectSource& s : stmt->Sources()) {
    for (const Expression& jc : SplitConjuncts(s.join_condition)) {
      ingest_eq(jc);
    }
  }
  if (nodes.size() < 3) {
    return false;
  }

  std::unordered_map<size_t, std::vector<size_t>> classes;
  for (size_t i = 0; i < nodes.size(); ++i) {
    classes[find_root(i)].push_back(i);
  }

  bool added = false;
  for (auto& [root, members] : classes) {
    (void)root;
    if (members.size() < 3 || members.size() > 8) {
      continue;
    }
    for (size_t i = 0; i < members.size(); ++i) {
      for (size_t j = i + 1; j < members.size(); ++j) {
        const size_t na = members[i];
        const size_t nb = members[j];
        if (nodes[na].rel_idx == nodes[nb].rel_idx) {
          continue;
        }
        const auto key = std::make_pair(std::min(na, nb), std::max(na, nb));
        if (!existing_pairs.insert(key).second) {
          continue;
        }
        const ColumnName lhs_cn(rels[nodes[na].rel_idx].qualifier,
                                rels[nodes[na].rel_idx]
                                    .schema.GetColumn(nodes[na].slot)
                                    .Name()
                                    .name);
        const ColumnName rhs_cn(rels[nodes[nb].rel_idx].qualifier,
                                rels[nodes[nb].rel_idx]
                                    .schema.GetColumn(nodes[nb].slot)
                                    .Name()
                                    .name);
        conjs.push_back(BinaryExpressionExp(ColumnValueExp(lhs_cn),
                                            BinaryOperation::kEquals,
                                            ColumnValueExp(rhs_cn)));
        added = true;
      }
    }
  }

  if (added) {
    stmt->SetWhereClause(CombineConjuncts(conjs));
  }
  return added;
}

bool SynthesizeTransitiveEquijoinsRecursive(  // NOLINT(misc-no-recursion)
    SelectStatement* stmt, std::unordered_set<std::string> ctes,
    TransactionContext& ctx) {
  if (stmt == nullptr) {
    return false;
  }
  CollectCteNamesInScope(*stmt, &ctes);
  bool changed = false;
  for (const auto& [name, body] : stmt->WithQueries()) {
    if (!stmt->IsRecursiveWith(name) && body != nullptr) {
      changed |= SynthesizeTransitiveEquijoinsRecursive(body.get(), ctes, ctx);
    }
  }
  for (const SelectSource& src : stmt->Sources()) {
    if (src.query != nullptr && !src.is_lateral) {
      changed |=
          SynthesizeTransitiveEquijoinsRecursive(src.query.get(), ctes, ctx);
    }
  }
  changed |= SynthesizeTransitiveEquijoinsOneSelect(stmt, ctes, ctx);
  return changed;
}

bool IsStrictNullRejectingCompareOp(BinaryOperation op) noexcept {
  switch (op) {
    case BinaryOperation::kEquals:
    case BinaryOperation::kNotEquals:
    case BinaryOperation::kLessThan:
    case BinaryOperation::kLessThanEquals:
    case BinaryOperation::kGreaterThan:
    case BinaryOperation::kGreaterThanEquals:
      return true;
    default:
      return false;
  }
}

bool ExtractNullOnEmptyCorrelatedAggregate(const Expression& select_expr,
                                           const AggregateExpression** agg_out,
                                           Expression* scale_const_out,
                                           bool* const_on_left_out) {
  *agg_out = nullptr;
  *scale_const_out = nullptr;
  *const_on_left_out = true;
  if (!select_expr) {
    return false;
  }
  auto check_agg = [](const Expression& e) -> const AggregateExpression* {
    if (!e || e->Type() != TypeTag::kAggregateExp) {
      return nullptr;
    }
    const auto& agg = e->AsAggregateExpression();
    if (agg.Distinct() || agg.HasWhereFilter() || agg.NeedsGroupContext() ||
        !agg.Child()) {
      return nullptr;
    }
    switch (agg.GetType()) {
      case AggregationType::kSum:
      case AggregationType::kAvg:
      case AggregationType::kMin:
      case AggregationType::kMax:
        return &agg;
      default:
        return nullptr;
    }
  };
  if (const auto* direct = check_agg(select_expr)) {
    *agg_out = direct;
    return true;
  }
  if (select_expr->Type() == TypeTag::kBinaryExp &&
      select_expr->AsBinaryExpression().Op() == BinaryOperation::kMultiply) {
    const auto& bin = select_expr->AsBinaryExpression();
    if (bin.Left() && bin.Left()->Type() == TypeTag::kConstantValue &&
        dynamic_cast<const ParameterSlot*>(bin.Left().get()) == nullptr &&
        !bin.Left()->AsConstantValue().GetValue().IsNull()) {
      if (const auto* ragg = check_agg(bin.Right())) {
        *agg_out = ragg;
        *scale_const_out = bin.Left();
        *const_on_left_out = true;
        return true;
      }
    }
    if (bin.Right() && bin.Right()->Type() == TypeTag::kConstantValue &&
        dynamic_cast<const ParameterSlot*>(bin.Right().get()) == nullptr &&
        !bin.Right()->AsConstantValue().GetValue().IsNull()) {
      if (const auto* lagg = check_agg(bin.Left())) {
        *agg_out = lagg;
        *scale_const_out = bin.Right();
        *const_on_left_out = false;
        return true;
      }
    }
  }
  return false;
}

void CollectCorrSumAliasesInUse(  // NOLINT(misc-no-recursion)
    const SelectStatement& stmt, std::unordered_set<std::string>* used) {
  for (const SelectSource& src : stmt.Sources()) {
    if (!src.alias.empty()) {
      used->insert(LoweredStarName(src.alias));
    }
    if (!src.table.empty()) {
      used->insert(LoweredStarName(src.table));
    }
    if (src.query != nullptr) {
      CollectCorrSumAliasesInUse(*src.query, used);
    }
  }
  for (const auto& [name, body] : stmt.WithQueries()) {
    used->insert(LoweredStarName(name));
    if (body != nullptr) {
      CollectCorrSumAliasesInUse(*body, used);
    }
  }
  for (const NamedExpression& item : stmt.SelectList()) {
    if (!item.name.empty()) {
      used->insert(LoweredStarName(item.name));
    }
  }
}

bool DecorrelateCorrelatedSumOneSelect(
    SelectStatement* stmt, const std::unordered_set<std::string>& ctes,
    TransactionContext& ctx, size_t* alias_seq,
    std::unordered_set<std::string>* used_aliases) {
  if (stmt == nullptr || stmt->Sources().empty() || !stmt->WhereClause() ||
      stmt->ForUpdate() || SelectListHasStarOrModifiers(*stmt)) {
    return false;
  }
  for (const SelectSource& s : stmt->Sources()) {
    if (s.join_type != JoinType::kCross && s.join_type != JoinType::kInner) {
      return false;
    }
  }
  std::vector<ResolvedBaseRel> outer_rels;
  {
    std::unordered_set<std::string> seen_quals;
    outer_rels.reserve(stmt->Sources().size());
    for (size_t i = 0; i < stmt->Sources().size(); ++i) {
      const SelectSource& src = stmt->Sources()[i];
      if (src.unnest != nullptr || src.is_lateral || src.sample.has_value() ||
          !src.using_columns.empty() || src.from_nested_join ||
          src.join_condition != nullptr) {
        return false;
      }
      if (src.query != nullptr) {
        if (src.alias.empty() || src.query->SelectList().empty() ||
            SelectListHasStarOrModifiers(*src.query) ||
            !src.query->UnionAll().empty() ||
            src.query->GetSetOperationTree() != nullptr) {
          return false;
        }
        if (!seen_quals.insert(LoweredStarName(src.alias)).second) {
          return false;
        }
        std::vector<ResolvedBaseRel> sub_rels;
        const bool sub_has_rels =
            ResolvePlainBaseSources(*src.query, ctes, ctx, &sub_rels);
        std::vector<Column> d_cols;
        d_cols.reserve(src.query->SelectList().size());
        std::unordered_set<std::string> seen_dcols;
        for (size_t si = 0; si < src.query->SelectList().size(); ++si) {
          const std::string cname = OutputColumnNameAt(*src.query, si);
          if (cname.empty() ||
              !seen_dcols.insert(LoweredStarName(cname)).second) {
            return false;
          }
          Column dcol(cname, ValueType::kNull);
          const Expression& sexpr = src.query->SelectList()[si].expression;
          if (sub_has_rels && sexpr && sexpr->Type() == TypeTag::kColumnValue) {
            if (const auto sref = ResolveColRef(
                    sexpr->AsColumnValue().GetColumnName(), sub_rels)) {
              const Column& bc =
                  sub_rels[sref->rel_idx].schema.GetColumn(sref->slot);
              dcol = Column(cname, bc.Type());
              dcol.SetUnsigned(bc.IsUnsigned());
              dcol.SetInterval(bc.IsInterval());
            }
          }
          d_cols.push_back(std::move(dcol));
        }
        outer_rels.push_back(ResolvedBaseRel{
            .rel_idx = i,
            .table_name = "",
            .qualifier = src.alias,
            .has_explicit_alias = true,
            .table = nullptr,
            .schema = Schema(src.alias, std::move(d_cols)),
        });
        continue;
      }
      if (src.table.empty() || ctes.contains(LoweredStarName(src.table)) ||
          stmt->WithQueries().contains(src.table)) {
        return false;
      }
      StatusOr<std::shared_ptr<Table>> tbl = ctx.GetTable(src.table);
      if (!tbl.HasValue() || tbl.Value() == nullptr) {
        return false;
      }
      const std::string qual = src.alias.empty() ? src.table : src.alias;
      if (!seen_quals.insert(LoweredStarName(qual)).second) {
        return false;
      }
      outer_rels.push_back(ResolvedBaseRel{
          .rel_idx = i,
          .table_name = src.table,
          .qualifier = qual,
          .has_explicit_alias =
              !src.alias.empty() && !IdentifierEquals(src.alias, src.table),
          .table = tbl.Value(),
          .schema = tbl.Value()->GetSchema(),
      });
    }
  }

  std::vector<Expression> conjs = SplitConjuncts(stmt->WhereClause());
  std::vector<SelectSource> new_sources = stmt->Sources();
  for (SelectSource& s : new_sources) {
    if (s.query == nullptr && s.alias.empty()) {
      s.alias = s.table;
    }
  }
  std::vector<Expression> out_conjs;
  out_conjs.reserve(conjs.size() + 4);
  bool changed = false;

  for (const Expression& conj : conjs) {
    if (!conj || conj->Type() != TypeTag::kBinaryExp ||
        !IsStrictNullRejectingCompareOp(conj->AsBinaryExpression().Op())) {
      out_conjs.push_back(conj);
      continue;
    }
    const auto& cmp = conj->AsBinaryExpression();
    auto extract_outer_scaled_q =
        [](const Expression& side, const QueryExpression** q_out,
           Expression* oscale_out, bool* oconst_left_out) -> bool {
      if (!side) {
        return false;
      }
      if (side->Type() == TypeTag::kQueryExp) {
        *q_out = &side->AsQueryExpression();
        *oscale_out = nullptr;
        *oconst_left_out = true;
        return true;
      }
      if (side->Type() == TypeTag::kBinaryExp &&
          side->AsBinaryExpression().Op() == BinaryOperation::kMultiply) {
        const Expression& l = side->AsBinaryExpression().Left();
        const Expression& r = side->AsBinaryExpression().Right();
        auto is_nonnull_num_const = [](const Expression& c) {
          if (!c || c->Type() != TypeTag::kConstantValue) {
            return false;
          }
          const Value& v = c->AsConstantValue().GetValue();
          return !v.IsNull() &&
                 (v.type == ValueType::kInt64 || v.type == ValueType::kDouble);
        };
        if (is_nonnull_num_const(l) && r && r->Type() == TypeTag::kQueryExp) {
          *q_out = &r->AsQueryExpression();
          *oscale_out = l;
          *oconst_left_out = true;
          return true;
        }
        if (l && l->Type() == TypeTag::kQueryExp && is_nonnull_num_const(r)) {
          *q_out = &l->AsQueryExpression();
          *oscale_out = r;
          *oconst_left_out = false;
          return true;
        }
      }
      return false;
    };
    const QueryExpression* rhs_q = nullptr;
    Expression rhs_oscale;
    bool rhs_oconst_left = true;
    const QueryExpression* lhs_q = nullptr;
    Expression lhs_oscale;
    bool lhs_oconst_left = true;
    const bool rhs_is_q = extract_outer_scaled_q(cmp.Right(), &rhs_q,
                                                 &rhs_oscale, &rhs_oconst_left);
    const bool lhs_is_q = extract_outer_scaled_q(cmp.Left(), &lhs_q,
                                                 &lhs_oscale, &lhs_oconst_left);
    if (rhs_is_q == lhs_is_q) {
      out_conjs.push_back(conj);
      continue;
    }
    const Expression& outer_side = rhs_is_q ? cmp.Left() : cmp.Right();
    const QueryExpression& qexp = *(rhs_is_q ? rhs_q : lhs_q);
    const Expression& outer_scale = rhs_is_q ? rhs_oscale : lhs_oscale;
    const bool outer_const_left = rhs_is_q ? rhs_oconst_left : lhs_oconst_left;
    if (qexp.Exists() || qexp.Negated() || qexp.Test() != nullptr ||
        qexp.ArrayResult() || qexp.Query() == nullptr ||
        ExprHasParamOrSubqueryOrVolatile(outer_side) ||
        relational_detail::ContainsAggregate(outer_side)) {
      out_conjs.push_back(conj);
      continue;
    }
    std::unordered_set<size_t> outer_side_rels;
    if (!CollectResolvedExprRelations(outer_side, outer_rels,
                                      &outer_side_rels)) {
      out_conjs.push_back(conj);
      continue;
    }

    const SelectStatement& sub = *qexp.Query();
    if (sub.Sources().size() != 1 || !sub.WithQueries().empty() ||
        !sub.UnionAll().empty() || sub.GetSetOperationTree() != nullptr ||
        sub.Distinct() || sub.HasDistinctOn() || !sub.GroupBy().empty() ||
        sub.Having() != nullptr || sub.Qualify() != nullptr || sub.HasLimit() ||
        sub.Offset() != 0 || sub.SelectList().size() != 1 ||
        !sub.WhereClause()) {
      out_conjs.push_back(conj);
      continue;
    }
    std::vector<ResolvedBaseRel> inner_rels;
    if (!ResolvePlainBaseSources(sub, ctes, ctx, &inner_rels) ||
        inner_rels.size() != 1) {
      out_conjs.push_back(conj);
      continue;
    }
    const AggregateExpression* agg_ptr = nullptr;
    Expression scale_const;
    bool const_on_left = true;
    if (!ExtractNullOnEmptyCorrelatedAggregate(sub.SelectList()[0].expression,
                                               &agg_ptr, &scale_const,
                                               &const_on_left) ||
        ExprHasParamOrSubqueryOrVolatile(agg_ptr->Child()) ||
        relational_detail::ContainsAggregate(agg_ptr->Child())) {
      out_conjs.push_back(conj);
      continue;
    }

    std::optional<Expression> qualified_agg_child =
        RewriteInnerColsOnly(agg_ptr->Child(), inner_rels, outer_rels, true);
    if (!qualified_agg_child.has_value() ||
        (*qualified_agg_child)->TouchedColumns().empty()) {
      out_conjs.push_back(conj);
      continue;
    }

    struct CorrPair {
      slot_t inner_slot{0};
      ResolvedColRef outer_ref;
    };
    std::vector<CorrPair> corr_pairs;
    std::vector<Expression> inner_local_preds;
    bool sub_where_valid = true;

    for (const Expression& sc : SplitConjuncts(sub.WhereClause())) {
      if (ExprHasParamOrSubqueryOrVolatile(sc) ||
          relational_detail::ContainsAggregate(sc)) {
        sub_where_valid = false;
        break;
      }
      bool touches_in = false;
      bool touches_out = false;
      for (const ColumnName& cn : sc->TouchedColumns()) {
        bool is_in = false;
        ResolvedColRef rr;
        if (!ResolveInnerOuterScoped(cn, inner_rels, outer_rels, &is_in, &rr)) {
          sub_where_valid = false;
          break;
        }
        if (is_in) {
          touches_in = true;
        } else {
          touches_out = true;
        }
      }
      if (!sub_where_valid) {
        break;
      }
      if (touches_in && !touches_out) {
        auto qp = RewriteInnerColsOnly(sc, inner_rels, outer_rels, true);
        if (!qp.has_value()) {
          sub_where_valid = false;
          break;
        }
        inner_local_preds.push_back(std::move(*qp));
        continue;
      }
      if (touches_in && touches_out && sc->Type() == TypeTag::kBinaryExp &&
          sc->AsBinaryExpression().Op() == BinaryOperation::kEquals &&
          sc->AsBinaryExpression().Left()->Type() == TypeTag::kColumnValue &&
          sc->AsBinaryExpression().Right()->Type() == TypeTag::kColumnValue) {
        bool l_in = false;
        bool r_in = false;
        ResolvedColRef lr;
        ResolvedColRef rr;
        if (!ResolveInnerOuterScoped(sc->AsBinaryExpression()
                                         .Left()
                                         ->AsColumnValue()
                                         .GetColumnName(),
                                     inner_rels, outer_rels, &l_in, &lr) ||
            !ResolveInnerOuterScoped(sc->AsBinaryExpression()
                                         .Right()
                                         ->AsColumnValue()
                                         .GetColumnName(),
                                     inner_rels, outer_rels, &r_in, &rr) ||
            l_in == r_in) {
          sub_where_valid = false;
          break;
        }
        const ResolvedColRef in_side = l_in ? lr : rr;
        const ResolvedColRef out_side = l_in ? rr : lr;
        const Column& ic = inner_rels[0].schema.GetColumn(in_side.slot);
        const Column& oc =
            outer_rels[out_side.rel_idx].schema.GetColumn(out_side.slot);
        if (!ComparableEquijoinColumns(ic, oc)) {
          sub_where_valid = false;
          break;
        }
        corr_pairs.push_back(
            CorrPair{.inner_slot = in_side.slot, .outer_ref = out_side});
        continue;
      }
      sub_where_valid = false;
      break;
    }

    if (!sub_where_valid || corr_pairs.empty()) {
      out_conjs.push_back(conj);
      continue;
    }

    std::string cs_alias;
    do {
      cs_alias = "__tpch_corr_sum_" + std::to_string((*alias_seq)++);
    } while (used_aliases->contains(LoweredStarName(cs_alias)));
    used_aliases->insert(LoweredStarName(cs_alias));
    std::vector<slot_t> unique_inner_keys;
    unique_inner_keys.reserve(corr_pairs.size());
    for (const CorrPair& cp : corr_pairs) {
      if (std::ranges::find(unique_inner_keys, cp.inner_slot) ==
          unique_inner_keys.end()) {
        unique_inner_keys.push_back(cp.inner_slot);
      }
    }

    const std::string& inner_qual = inner_rels[0].qualifier;
    std::vector<Expression> cs_gb;
    std::vector<NamedExpression> cs_select;
    cs_gb.reserve(unique_inner_keys.size());
    cs_select.reserve(unique_inner_keys.size() + 1);
    for (size_t k = 0; k < unique_inner_keys.size(); ++k) {
      const ColumnName icn(
          inner_qual,
          inner_rels[0].schema.GetColumn(unique_inner_keys[k]).Name().name);
      cs_gb.push_back(ColumnValueExp(icn));
      cs_select.emplace_back("__cs_k" + std::to_string(k), ColumnValueExp(icn));
      inner_local_preds.push_back(
          UnaryExpressionExp(ColumnValueExp(icn), UnaryOperation::kIsNotNull));
    }
    cs_select.emplace_back(
        "__cs_agg",
        AggregateExpressionExp(agg_ptr->GetType(),
                               std::move(*qualified_agg_child), false));

    auto cs_stmt = std::make_shared<SelectStatement>();
    SelectSource inner_src = sub.Sources()[0];
    if (inner_src.alias.empty()) {
      inner_src.alias = inner_src.table;
    }
    inner_src.join_type = JoinType::kCross;
    inner_src.join_condition = nullptr;
    cs_stmt->SetSources({std::move(inner_src)});
    cs_stmt->SetWhereClause(CombineConjuncts(inner_local_preds));
    cs_stmt->SetGroupBy(std::move(cs_gb));
    cs_stmt->SetSelectList(std::move(cs_select));

    new_sources.emplace_back("", cs_alias, std::move(cs_stmt), JoinType::kCross,
                             nullptr);

    for (const CorrPair& cp : corr_pairs) {
      const auto kit = std::ranges::find(unique_inner_keys, cp.inner_slot);
      const auto k_idx =
          static_cast<size_t>(std::distance(unique_inner_keys.begin(), kit));
      const ColumnName ocn(outer_rels[cp.outer_ref.rel_idx].qualifier,
                           outer_rels[cp.outer_ref.rel_idx]
                               .schema.GetColumn(cp.outer_ref.slot)
                               .Name()
                               .name);
      out_conjs.push_back(BinaryExpressionExp(
          ColumnValueExp(ocn), BinaryOperation::kEquals,
          ColumnValueExp(
              ColumnName(cs_alias, "__cs_k" + std::to_string(k_idx)))));
    }

    Expression agg_val_ref = ColumnValueExp(ColumnName(cs_alias, "__cs_agg"));
    if (scale_const != nullptr) {
      agg_val_ref =
          const_on_left
              ? BinaryExpressionExp(scale_const, BinaryOperation::kMultiply,
                                    agg_val_ref)
              : BinaryExpressionExp(agg_val_ref, BinaryOperation::kMultiply,
                                    scale_const);
    }
    if (outer_scale != nullptr) {
      agg_val_ref =
          outer_const_left
              ? BinaryExpressionExp(outer_scale, BinaryOperation::kMultiply,
                                    agg_val_ref)
              : BinaryExpressionExp(agg_val_ref, BinaryOperation::kMultiply,
                                    outer_scale);
    }
    out_conjs.push_back(
        rhs_is_q ? BinaryExpressionExp(outer_side, cmp.Op(), agg_val_ref)
                 : BinaryExpressionExp(agg_val_ref, cmp.Op(), outer_side));
    changed = true;
  }

  if (changed) {
    stmt->SetSources(std::move(new_sources));
    stmt->SetWhereClause(CombineConjuncts(out_conjs));
  }
  return changed;
}

bool DecorrelateCorrelatedSumRecursive(  // NOLINT(misc-no-recursion)
    SelectStatement* stmt, std::unordered_set<std::string> ctes,
    TransactionContext& ctx, size_t* alias_seq,
    std::unordered_set<std::string>* used_aliases) {
  if (stmt == nullptr) {
    return false;
  }
  CollectCteNamesInScope(*stmt, &ctes);
  bool changed = false;
  for (const auto& [name, body] : stmt->WithQueries()) {
    if (!stmt->IsRecursiveWith(name) && body != nullptr) {
      changed |= DecorrelateCorrelatedSumRecursive(body.get(), ctes, ctx,
                                                   alias_seq, used_aliases);
    }
  }
  for (const SelectSource& src : stmt->Sources()) {
    if (src.query != nullptr && !src.is_lateral) {
      changed |= DecorrelateCorrelatedSumRecursive(src.query.get(), ctes, ctx,
                                                   alias_seq, used_aliases);
    }
  }
  changed |= DecorrelateCorrelatedSumOneSelect(stmt, ctes, ctx, alias_seq,
                                               used_aliases);
  return changed;
}

Expression FactorCommonConjunctsInOrTree(  // NOLINT(misc-no-recursion)
    const Expression& expr, size_t depth = 0) {
  if (!expr || depth > 64 || ExprHasParamOrSubqueryOrVolatile(expr) ||
      relational_detail::ContainsAggregate(expr) ||
      expr->Type() != TypeTag::kBinaryExp) {
    return expr;
  }
  const BinaryOperation op = expr->AsBinaryExpression().Op();
  if (op == BinaryOperation::kAnd) {
    std::vector<Expression> parts = SplitConjuncts(expr);
    bool any_changed = false;
    for (Expression& p : parts) {
      Expression np = FactorCommonConjunctsInOrTree(p, depth + 1);
      if (np.get() != p.get()) {
        any_changed = true;
        p = std::move(np);
      }
    }
    return any_changed ? CombineConjuncts(parts) : expr;
  }
  if (op != BinaryOperation::kOr) {
    return expr;
  }

  std::vector<Expression> branches = relational_detail::SplitDisjuncts(expr);
  if (branches.size() < 2) {
    return expr;
  }
  bool child_changed = false;
  for (Expression& b : branches) {
    Expression nb = FactorCommonConjunctsInOrTree(b, depth + 1);
    if (nb.get() != b.get()) {
      child_changed = true;
      b = std::move(nb);
    }
  }

  std::vector<std::vector<Expression>> branch_conjs(branches.size());
  for (size_t i = 0; i < branches.size(); ++i) {
    branch_conjs[i] = SplitConjuncts(branches[i]);
  }

  std::vector<Expression> hoisted;
  hoisted.reserve(branch_conjs[0].size());
  for (const Expression& cand : branch_conjs[0]) {
    bool in_all = true;
    for (size_t bi = 1; bi < branch_conjs.size(); ++bi) {
      if (std::ranges::none_of(branch_conjs[bi], [&](const Expression& other) {
            return ExprAstEquals(cand, other);
          })) {
        in_all = false;
        break;
      }
    }
    if (in_all && std::ranges::none_of(hoisted, [&](const Expression& prev) {
          return ExprAstEquals(cand, prev);
        })) {
      hoisted.push_back(cand);
    }
  }
  if (hoisted.empty()) {
    return child_changed ? relational_detail::CombineDisjuncts(branches) : expr;
  }

  bool any_empty_residual = false;
  std::vector<Expression> rebuilt_branches;
  rebuilt_branches.reserve(branch_conjs.size());
  for (const auto& bcs : branch_conjs) {
    std::vector<Expression> residual;
    residual.reserve(bcs.size());
    for (const Expression& item : bcs) {
      if (std::ranges::none_of(hoisted, [&](const Expression& h) {
            return ExprAstEquals(item, h);
          })) {
        residual.push_back(item);
      }
    }
    if (residual.empty()) {
      any_empty_residual = true;
      break;
    }
    Expression rb = CombineConjuncts(residual);
    if (std::ranges::none_of(rebuilt_branches, [&](const Expression& prev) {
          return ExprAstEquals(prev, rb);
        })) {
      rebuilt_branches.push_back(std::move(rb));
    }
  }

  if (any_empty_residual) {
    return CombineConjuncts(hoisted);
  }
  hoisted.push_back(relational_detail::CombineDisjuncts(rebuilt_branches));
  return CombineConjuncts(hoisted);
}

bool RewriteCorrelatedPositiveCountOneSelect(
    SelectStatement* stmt, const std::unordered_set<std::string>& ctes,
    TransactionContext& ctx) {
  if (stmt == nullptr || !stmt->WhereClause() || stmt->Sources().empty() ||
      !stmt->UnionAll().empty() || stmt->GetSetOperationTree() != nullptr ||
      stmt->ForUpdate()) {
    return false;
  }
  std::vector<ResolvedBaseRel> outer_rels;
  if (!ResolvePlainBaseSources(*stmt, ctes, ctx, &outer_rels) ||
      outer_rels.empty()) {
    return false;
  }

  auto match_positive_count_cmp = [](const Expression& conj,
                                     const QueryExpression** q_out) -> bool {
    if (!conj || conj->Type() != TypeTag::kBinaryExp) {
      return false;
    }
    const auto& bin = conj->AsBinaryExpression();
    const BinaryOperation op = bin.Op();
    const Expression& lhs = bin.Left();
    const Expression& rhs = bin.Right();
    auto is_int_const = [](const Expression& e, int64_t* val_out) -> bool {
      if (!e || e->Type() != TypeTag::kConstantValue ||
          dynamic_cast<const ParameterSlot*>(e.get()) != nullptr) {
        return false;
      }
      const Value& v = e->AsConstantValue().GetValue();
      if (v.IsNull() || v.IsUnsigned() || v.type != ValueType::kInt64) {
        return false;
      }
      *val_out = v.value.int_value;
      return true;
    };
    int64_t k = 0;
    if (lhs && lhs->Type() == TypeTag::kQueryExp && is_int_const(rhs, &k)) {
      if ((op == BinaryOperation::kGreaterThan && k == 0) ||
          (op == BinaryOperation::kGreaterThanEquals && k == 1)) {
        *q_out = &lhs->AsQueryExpression();
        return true;
      }
    }
    if (rhs && rhs->Type() == TypeTag::kQueryExp && is_int_const(lhs, &k)) {
      if ((op == BinaryOperation::kLessThan && k == 0) ||
          (op == BinaryOperation::kLessThanEquals && k == 1)) {
        *q_out = &rhs->AsQueryExpression();
        return true;
      }
    }
    return false;
  };

  const std::vector<Expression> conjs = SplitConjuncts(stmt->WhereClause());
  std::vector<Expression> out_conjs;
  out_conjs.reserve(conjs.size());
  bool changed = false;

  for (const Expression& conj : conjs) {
    const QueryExpression* qptr = nullptr;
    if (!match_positive_count_cmp(conj, &qptr) || qptr == nullptr ||
        qptr->Exists() || qptr->Negated() || qptr->Test() != nullptr ||
        qptr->ArrayResult() || qptr->Query() == nullptr) {
      out_conjs.push_back(conj);
      continue;
    }

    const SelectStatement& sub = *qptr->Query();
    if (sub.Sources().size() != 1 || sub.Sources()[0].sample.has_value() ||
        !sub.WithQueries().empty() || !sub.UnionAll().empty() ||
        sub.GetSetOperationTree() != nullptr || sub.Distinct() ||
        sub.HasDistinctOn() || !sub.GroupBy().empty() ||
        sub.Having() != nullptr || sub.Qualify() != nullptr || sub.HasLimit() ||
        sub.Offset() != 0 || sub.SelectList().size() != 1 ||
        !sub.WhereClause() || sub.ForUpdate()) {
      out_conjs.push_back(conj);
      continue;
    }

    const Expression& sel_expr = sub.SelectList()[0].expression;
    if (!sel_expr || sel_expr->Type() != TypeTag::kAggregateExp) {
      out_conjs.push_back(conj);
      continue;
    }
    const auto& agg = sel_expr->AsAggregateExpression();
    if (agg.GetType() != AggregationType::kCount || agg.Distinct() ||
        agg.IgnoreNulls() || agg.HasWhereFilter() || agg.NeedsGroupContext() ||
        agg.HasInnerGroupBy()) {
      out_conjs.push_back(conj);
      continue;
    }

    std::vector<ResolvedBaseRel> inner_rels;
    if (!ResolvePlainBaseSources(sub, ctes, ctx, &inner_rels) ||
        inner_rels.size() != 1) {
      out_conjs.push_back(conj);
      continue;
    }

    bool count_star_or_const = false;
    std::optional<slot_t> counted_inner_slot;
    if (!agg.Child() ||
        (agg.Child()->Type() == TypeTag::kColumnValue &&
         agg.Child()->AsColumnValue().GetColumnName().schema.empty() &&
         agg.Child()->AsColumnValue().GetColumnName().name == "*") ||
        (agg.Child()->Type() == TypeTag::kConstantValue &&
         dynamic_cast<const ParameterSlot*>(agg.Child().get()) == nullptr &&
         !agg.Child()->AsConstantValue().GetValue().IsNull())) {
      count_star_or_const = true;
    } else if (agg.Child()->Type() == TypeTag::kColumnValue) {
      bool is_in = false;
      ResolvedColRef rr;
      if (ResolveInnerOuterScoped(agg.Child()->AsColumnValue().GetColumnName(),
                                  inner_rels, outer_rels, &is_in, &rr) &&
          is_in) {
        counted_inner_slot = rr.slot;
      }
    }
    if (!count_star_or_const && !counted_inner_slot.has_value()) {
      out_conjs.push_back(conj);
      continue;
    }

    const Expression factored_where =
        FactorCommonConjunctsInOrTree(sub.WhereClause());
    struct CorrEq {
      slot_t inner_slot{0};
      ResolvedColRef outer_ref;
    };
    std::vector<CorrEq> corr_eqs;
    std::vector<Expression> inner_local_preds;
    bool sub_ok = true;

    for (const Expression& sc : SplitConjuncts(factored_where)) {
      if (!sc || ExprHasParamOrSubqueryOrVolatile(sc) ||
          relational_detail::ContainsAggregate(sc)) {
        sub_ok = false;
        break;
      }
      bool touches_in = false;
      bool touches_out = false;
      for (const ColumnName& cn : sc->TouchedColumns()) {
        bool is_in = false;
        ResolvedColRef rr;
        if (!ResolveInnerOuterScoped(cn, inner_rels, outer_rels, &is_in, &rr)) {
          sub_ok = false;
          break;
        }
        if (is_in) {
          touches_in = true;
        } else {
          touches_out = true;
        }
      }
      if (!sub_ok) {
        break;
      }
      if (!touches_out) {
        auto unqual = RewriteInnerColsOnly(sc, inner_rels, outer_rels, false);
        if (!unqual.has_value() || !SafeToReduceEvaluationCountWithSchema(
                                       *unqual, inner_rels[0].schema)) {
          sub_ok = false;
          break;
        }
        auto qual = RewriteInnerColsOnly(sc, inner_rels, outer_rels, true);
        if (!qual.has_value()) {
          sub_ok = false;
          break;
        }
        inner_local_preds.push_back(std::move(*qual));
        continue;
      }
      if (touches_in && touches_out && sc->Type() == TypeTag::kBinaryExp &&
          sc->AsBinaryExpression().Op() == BinaryOperation::kEquals &&
          sc->AsBinaryExpression().Left()->Type() == TypeTag::kColumnValue &&
          sc->AsBinaryExpression().Right()->Type() == TypeTag::kColumnValue) {
        bool l_in = false;
        bool r_in = false;
        ResolvedColRef lr;
        ResolvedColRef rr;
        if (!ResolveInnerOuterScoped(sc->AsBinaryExpression()
                                         .Left()
                                         ->AsColumnValue()
                                         .GetColumnName(),
                                     inner_rels, outer_rels, &l_in, &lr) ||
            !ResolveInnerOuterScoped(sc->AsBinaryExpression()
                                         .Right()
                                         ->AsColumnValue()
                                         .GetColumnName(),
                                     inner_rels, outer_rels, &r_in, &rr) ||
            l_in == r_in) {
          sub_ok = false;
          break;
        }
        const ResolvedColRef in_side = l_in ? lr : rr;
        const ResolvedColRef out_side = l_in ? rr : lr;
        const Column& ic = inner_rels[0].schema.GetColumn(in_side.slot);
        const Column& oc =
            outer_rels[out_side.rel_idx].schema.GetColumn(out_side.slot);
        if (!ComparableEquijoinColumns(ic, oc)) {
          sub_ok = false;
          break;
        }
        if (std::ranges::none_of(corr_eqs, [&](const CorrEq& prev) {
              return prev.inner_slot == in_side.slot &&
                     prev.outer_ref == out_side;
            })) {
          corr_eqs.push_back(
              CorrEq{.inner_slot = in_side.slot, .outer_ref = out_side});
        }
        continue;
      }
      sub_ok = false;
      break;
    }

    if (!sub_ok || corr_eqs.size() != 1) {
      out_conjs.push_back(conj);
      continue;
    }
    if (counted_inner_slot.has_value() &&
        *counted_inner_slot != corr_eqs[0].inner_slot) {
      out_conjs.push_back(conj);
      continue;
    }

    const std::string& inner_qual = inner_rels[0].qualifier;
    const ColumnName inner_key_cn(
        inner_qual,
        inner_rels[0].schema.GetColumn(corr_eqs[0].inner_slot).Name().name);
    const ColumnName outer_key_cn(
        outer_rels[corr_eqs[0].outer_ref.rel_idx].qualifier,
        outer_rels[corr_eqs[0].outer_ref.rel_idx]
            .schema.GetColumn(corr_eqs[0].outer_ref.slot)
            .Name()
            .name);
    inner_local_preds.push_back(UnaryExpressionExp(ColumnValueExp(inner_key_cn),
                                                   UnaryOperation::kIsNotNull));

    auto in_sub = std::make_shared<SelectStatement>();
    SelectSource inner_src = sub.Sources()[0];
    if (inner_src.alias.empty()) {
      inner_src.alias = inner_qual;
    }
    inner_src.join_type = JoinType::kCross;
    inner_src.join_condition = nullptr;
    in_sub->SetSources({std::move(inner_src)});
    in_sub->SetWhereClause(CombineConjuncts(inner_local_preds));
    in_sub->SetSelectList({NamedExpression("", ColumnValueExp(inner_key_cn))});

    out_conjs.push_back(
        QueryExpressionExp(std::move(in_sub), ColumnValueExp(outer_key_cn),
                           /*exists=*/false, /*negated=*/false));
    changed = true;
  }

  if (changed) {
    stmt->SetWhereClause(CombineConjuncts(out_conjs));
  }
  return changed;
}

bool RewriteCorrelatedPositiveCountRecursive(  // NOLINT(misc-no-recursion)
    SelectStatement* stmt, std::unordered_set<std::string> ctes,
    TransactionContext& ctx) {
  if (stmt == nullptr) {
    return false;
  }
  const std::unordered_set<std::string> outer_ctes = ctes;
  CollectCteNamesInScope(*stmt, &ctes);
  bool changed = false;
  for (const auto& [name, body] : stmt->WithQueries()) {
    if (body == nullptr || stmt->IsRecursiveWith(name)) {
      continue;
    }
    auto body_ctes = ctes;
    if (!outer_ctes.contains(LoweredStarName(name))) {
      body_ctes.erase(LoweredStarName(name));
    }
    changed |= RewriteCorrelatedPositiveCountRecursive(
        body.get(), std::move(body_ctes), ctx);
  }
  for (const SelectSource& src : stmt->Sources()) {
    if (src.query != nullptr && !src.is_lateral) {
      changed |=
          RewriteCorrelatedPositiveCountRecursive(src.query.get(), ctes, ctx);
    }
  }
  for (const auto& br : stmt->UnionAll()) {
    if (br != nullptr) {
      changed |= RewriteCorrelatedPositiveCountRecursive(br.get(), ctes, ctx);
    }
  }
  if (const auto& tree = stmt->GetSetOperationTree(); tree != nullptr) {
    if (tree->first != nullptr) {
      changed |=
          RewriteCorrelatedPositiveCountRecursive(tree->first.get(), ctes, ctx);
    }
    for (const auto& br : tree->branches) {
      if (br != nullptr) {
        changed |= RewriteCorrelatedPositiveCountRecursive(br.get(), ctes, ctx);
      }
    }
  }
  changed |= RewriteCorrelatedPositiveCountOneSelect(stmt, ctes, ctx);
  return changed;
}

struct ScalarBoundVal {
  ValueType type{ValueType::kNull};
  int64_t int_val{0};
  double dbl_val{0.0};
  bool inclusive{true};
};

// Evaluates constant scalar bounds for bounding-hull range synthesis.
bool EvalConstantBoundExpr(const Expression& expr, ValueType col_type,
                           ScalarBoundVal* out) {
  if (!expr || ExprHasParamOrSubqueryOrVolatile(expr) ||
      relational_detail::ContainsAggregate(expr) ||
      !expr->TouchedColumns().empty()) {
    return false;
  }
  StatusOr<Value> val_or = expr->TryEvaluate(Row(), Schema());
  if (!val_or.HasValue() || val_or.Value().IsNull() ||
      val_or.Value().IsUnsigned()) {
    return false;
  }
  const Value& v = val_or.Value();
  if (col_type == ValueType::kDate) {
    if (v.type != ValueType::kDate) {
      return false;
    }
    out->type = ValueType::kDate;
    out->int_val = v.DateDays();
    return true;
  }
  if (col_type == ValueType::kInt64) {
    if (v.type != ValueType::kInt64) {
      return false;
    }
    out->type = ValueType::kInt64;
    out->int_val = v.value.int_value;
    return true;
  }
  if (col_type == ValueType::kDouble) {
    if (v.type == ValueType::kDouble) {
      if (std::isnan(v.value.double_value)) {
        return false;
      }
      out->type = ValueType::kDouble;
      out->dbl_val = v.value.double_value;
      return true;
    }
    if (v.type == ValueType::kInt64) {
      out->type = ValueType::kDouble;
      out->dbl_val = static_cast<double>(v.value.int_value);
      return true;
    }
  }
  return false;
}

int CompareBoundValues(const ScalarBoundVal& a,
                       const ScalarBoundVal& b) noexcept {
  if (a.type == ValueType::kDouble || b.type == ValueType::kDouble) {
    return a.dbl_val < b.dbl_val ? -1 : (a.dbl_val > b.dbl_val ? 1 : 0);
  }
  return a.int_val < b.int_val ? -1 : (a.int_val > b.int_val ? 1 : 0);
}

Expression MakeBoundConstantExpr(const ScalarBoundVal& b) {
  if (b.type == ValueType::kDate) {
    return ConstantValueExp(Value::DateFromDays(b.int_val));
  }
  if (b.type == ValueType::kInt64) {
    return ConstantValueExp(Value(b.int_val));
  }
  return ConstantValueExp(Value(b.dbl_val));
}

bool ExtractColumnComparison(const Expression& expr,
                             const std::vector<ResolvedBaseRel>& rels,
                             ResolvedColRef* ref_out, BinaryOperation* op_out,
                             Expression* rhs_out) {
  if (!expr || expr->Type() != TypeTag::kBinaryExp) {
    return false;
  }
  const auto& bin = expr->AsBinaryExpression();
  BinaryOperation op = bin.Op();
  Expression lhs = bin.Left();
  Expression rhs = bin.Right();
  if (lhs && lhs->Type() == TypeTag::kColumnValue) {
    const auto r = ResolveColRef(lhs->AsColumnValue().GetColumnName(), rels);
    if (!r.has_value()) {
      return false;
    }
    *ref_out = *r;
    *op_out = op;
    *rhs_out = rhs;
    return true;
  }
  if (rhs && rhs->Type() == TypeTag::kColumnValue) {
    const auto r = ResolveColRef(rhs->AsColumnValue().GetColumnName(), rels);
    if (!r.has_value()) {
      return false;
    }
    switch (op) {
      case BinaryOperation::kEquals:
        break;
      case BinaryOperation::kLessThan:
        op = BinaryOperation::kGreaterThan;
        break;
      case BinaryOperation::kLessThanEquals:
        op = BinaryOperation::kGreaterThanEquals;
        break;
      case BinaryOperation::kGreaterThan:
        op = BinaryOperation::kLessThan;
        break;
      case BinaryOperation::kGreaterThanEquals:
        op = BinaryOperation::kLessThanEquals;
        break;
      default:
        return false;
    }
    *ref_out = *r;
    *op_out = op;
    *rhs_out = lhs;
    return true;
  }
  return false;
}

struct EndpointHullAccumulator {
  bool all_have{true};
  bool first{true};
  bool any_distinct{false};
  ScalarBoundVal val;
};

void UpdateBranchEndpointBound(ScalarBoundVal candidate, bool is_upper,
                               bool* has_bound, ScalarBoundVal* best) {
  const int sign = is_upper ? -1 : 1;
  if (!*has_bound) {
    *best = candidate;
    *has_bound = true;
    return;
  }
  const int cmp = CompareBoundValues(candidate, *best) * sign;
  if (cmp > 0 || (cmp == 0 && !candidate.inclusive)) {
    *best = candidate;
  }
}

void MergeGlobalHullBound(bool branch_has_bound,
                          const ScalarBoundVal& branch_val, bool is_upper,
                          EndpointHullAccumulator* acc) {
  if (!branch_has_bound) {
    acc->all_have = false;
    return;
  }
  if (acc->first) {
    acc->val = branch_val;
    acc->first = false;
    return;
  }
  const int cmp = CompareBoundValues(branch_val, acc->val);
  if (cmp != 0) {
    acc->any_distinct = true;
  }
  const int sign = is_upper ? -1 : 1;
  if (cmp * sign < 0) {
    acc->val = branch_val;
  } else if (cmp == 0) {
    // The hull over-approximates the disjunction: any branch attaining
    // the outer endpoint inclusively keeps it inclusive for the union.
    acc->val.inclusive = acc->val.inclusive || branch_val.inclusive;
  }
}

// Lean proof: lean/TinylambOpt/JoinAndAggregatePushdown.lean
//   (interval_hull_of_disjuncts_sound)
void AppendDisjunctiveIntervalHulls(
    const std::vector<std::vector<Expression>>& branch_conjs,
    const std::vector<ResolvedBaseRel>& rels,
    std::vector<Expression>* extra_conjuncts) {
  if (branch_conjs.size() < 2 || rels.empty()) {
    return;
  }
  std::vector<ResolvedColRef> candidates;
  candidates.reserve(branch_conjs[0].size());
  for (const Expression& c : branch_conjs[0]) {
    ResolvedColRef ref;
    BinaryOperation op = BinaryOperation::kEquals;
    Expression rhs;
    if (!ExtractColumnComparison(c, rels, &ref, &op, &rhs)) {
      continue;
    }
    const Column& col = rels[ref.rel_idx].schema.GetColumn(ref.slot);
    if (col.IsUnsigned() || col.IsInterval() ||
        (col.Type() != ValueType::kInt64 && col.Type() != ValueType::kDouble &&
         col.Type() != ValueType::kDate)) {
      continue;
    }
    if (std::ranges::find(candidates, ref) == candidates.end()) {
      candidates.push_back(ref);
    }
  }

  for (const ResolvedColRef& cand : candidates) {
    const Column& col = rels[cand.rel_idx].schema.GetColumn(cand.slot);
    EndpointHullAccumulator lo_acc;
    EndpointHullAccumulator hi_acc;
    for (const auto& bcs : branch_conjs) {
      bool has_lo = false;
      bool has_hi = false;
      ScalarBoundVal lo;
      ScalarBoundVal hi;
      for (const Expression& c : bcs) {
        ResolvedColRef ref;
        BinaryOperation op = BinaryOperation::kEquals;
        Expression rhs;
        if (!ExtractColumnComparison(c, rels, &ref, &op, &rhs) ||
            !(ref == cand)) {
          continue;
        }
        ScalarBoundVal v;
        if (!EvalConstantBoundExpr(rhs, col.Type(), &v)) {
          continue;
        }
        if (op == BinaryOperation::kEquals ||
            op == BinaryOperation::kGreaterThanEquals ||
            op == BinaryOperation::kGreaterThan) {
          v.inclusive = (op != BinaryOperation::kGreaterThan);
          UpdateBranchEndpointBound(v, /*is_upper=*/false, &has_lo, &lo);
        }
        if (op == BinaryOperation::kEquals ||
            op == BinaryOperation::kLessThanEquals ||
            op == BinaryOperation::kLessThan) {
          v.inclusive = (op != BinaryOperation::kLessThan);
          UpdateBranchEndpointBound(v, /*is_upper=*/true, &has_hi, &hi);
        }
      }
      MergeGlobalHullBound(has_lo, lo, /*is_upper=*/false, &lo_acc);
      MergeGlobalHullBound(has_hi, hi, /*is_upper=*/true, &hi_acc);
    }

    const ColumnName qcol(rels[cand.rel_idx].qualifier, col.Name().name);
    if (lo_acc.all_have && (lo_acc.any_distinct || hi_acc.all_have)) {
      extra_conjuncts->push_back(BinaryExpressionExp(
          ColumnValueExp(qcol),
          lo_acc.val.inclusive ? BinaryOperation::kGreaterThanEquals
                               : BinaryOperation::kGreaterThan,
          MakeBoundConstantExpr(lo_acc.val)));
    }
    if (hi_acc.all_have && (hi_acc.any_distinct || lo_acc.all_have)) {
      extra_conjuncts->push_back(BinaryExpressionExp(
          ColumnValueExp(qcol),
          hi_acc.val.inclusive ? BinaryOperation::kLessThanEquals
                               : BinaryOperation::kLessThan,
          MakeBoundConstantExpr(hi_acc.val)));
    }
  }
}

std::vector<Expression> CollectCommonOrConjuncts(
    const std::vector<std::vector<Expression>>& branch_conjs) {
  std::vector<Expression> hoisted;
  hoisted.reserve(branch_conjs[0].size());
  for (const Expression& cand : branch_conjs[0]) {
    const bool in_all = std::ranges::all_of(
        branch_conjs | std::views::drop(1),
        [&](const std::vector<Expression>& branch) {
          return std::ranges::any_of(branch, [&](const Expression& other) {
            return ExprAstEquals(cand, other);
          });
        });
    if (in_all && std::ranges::none_of(hoisted, [&](const Expression& h) {
          return ExprAstEquals(cand, h);
        })) {
      hoisted.push_back(cand);
    }
  }
  return hoisted;
}

template <typename PushFn>
void AppendSingleTableDisjunctiveEnvelopes(
    const std::vector<std::vector<Expression>>& res_branch_conjs,
    const std::vector<ResolvedBaseRel>& rels, size_t preserved_limit,
    const std::unordered_set<size_t>& or_touched_rels, PushFn&& push_conj) {
  for (size_t r = 0; r < preserved_limit; ++r) {
    if (!or_touched_rels.contains(r)) {
      continue;
    }
    std::vector<Expression> env_disjuncts;
    env_disjuncts.reserve(res_branch_conjs.size());
    bool every_branch_constrains_r = true;
    for (const auto& bcs : res_branch_conjs) {
      std::vector<Expression> r_only;
      r_only.reserve(bcs.size());
      for (const Expression& bc : bcs) {
        std::unordered_set<size_t> bc_rels;
        if (CollectResolvedExprRelations(bc, rels, &bc_rels) &&
            bc_rels.size() == 1 && bc_rels.contains(r)) {
          r_only.push_back(bc);
        }
      }
      if (r_only.empty()) {
        every_branch_constrains_r = false;
        break;
      }
      Expression r_and = CombineConjuncts(r_only);
      if (std::ranges::none_of(env_disjuncts, [&](const Expression& prev) {
            return ExprAstEquals(prev, r_and);
          })) {
        env_disjuncts.push_back(std::move(r_and));
      }
    }
    if (every_branch_constrains_r && !env_disjuncts.empty()) {
      push_conj(relational_detail::CombineDisjuncts(env_disjuncts));
    }
  }
}

bool FactorAndEnvelopeOneSelect(SelectStatement* stmt,
                                const std::unordered_set<std::string>& ctes,
                                TransactionContext& ctx) {
  if (stmt == nullptr || !stmt->WhereClause()) {
    return false;
  }
  const bool any_right_or_full =
      std::ranges::any_of(stmt->Sources(), [](const SelectSource& s) {
        return s.join_type == JoinType::kRight ||
               s.join_type == JoinType::kFull;
      });
  if (any_right_or_full) {
    return false;
  }
  std::vector<ResolvedBaseRel> rels;
  const bool all_base_rels = ResolvePlainBaseSources(*stmt, ctes, ctx, &rels);
  size_t preserved_limit = 0;
  if (all_base_rels) {
    while (preserved_limit < stmt->Sources().size()) {
      if (preserved_limit > 0 &&
          stmt->Sources()[preserved_limit].join_type != JoinType::kInner &&
          stmt->Sources()[preserved_limit].join_type != JoinType::kCross) {
        break;
      }
      ++preserved_limit;
    }
  }

  const std::vector<Expression> orig_conjuncts =
      SplitConjuncts(stmt->WhereClause());
  std::vector<Expression> seen_conjuncts;
  seen_conjuncts.reserve(orig_conjuncts.size() + 8);
  for (const Expression& c : orig_conjuncts) {
    if (c) {
      seen_conjuncts.push_back(c);
    }
  }

  std::vector<Expression> new_conjuncts;
  new_conjuncts.reserve(orig_conjuncts.size() + 8);
  bool changed = false;

  const auto push_unique_conj = [&](Expression e) {
    if (!e) {
      return;
    }
    if (std::ranges::none_of(seen_conjuncts, [&](const Expression& prev) {
          return ExprAstEquals(prev, e);
        })) {
      seen_conjuncts.push_back(e);
      new_conjuncts.push_back(std::move(e));
      changed = true;
    }
  };

  Schema combined_schema;
  if (all_base_rels) {
    std::vector<Column> combined_cols;
    for (const ResolvedBaseRel& rel : rels) {
      for (size_t ci = 0; ci < rel.schema.ColumnCount(); ++ci) {
        Column col = rel.schema.GetColumn(ci);
        col.Name() = ColumnName(rel.qualifier, col.Name().name);
        combined_cols.push_back(std::move(col));
      }
    }
    combined_schema = Schema("", std::move(combined_cols));
  }

  for (const Expression& conj : orig_conjuncts) {
    const std::vector<Expression> branches =
        relational_detail::SplitDisjuncts(conj);
    const bool error_free_for_factor =
        all_base_rels
            ? AuditIsErrorFreePredicateForOrdering(conj, combined_schema)
            : ExpressionCannotThrowForPlanner(conj);
    if (branches.size() < 2 || ExprHasParamOrSubqueryOrVolatile(conj) ||
        relational_detail::ContainsAggregate(conj) || !error_free_for_factor) {
      new_conjuncts.push_back(conj);
      continue;
    }

    std::vector<std::vector<Expression>> branch_conjs(branches.size());
    for (size_t i = 0; i < branches.size(); ++i) {
      branch_conjs[i] = SplitConjuncts(branches[i]);
    }

    const std::vector<Expression> hoisted =
        CollectCommonOrConjuncts(branch_conjs);
    bool any_branch_became_true = false;
    if (!hoisted.empty()) {
      changed = true;
      for (const Expression& h : hoisted) {
        seen_conjuncts.push_back(h);
        new_conjuncts.push_back(h);
      }
      for (auto& bcs : branch_conjs) {
        std::vector<Expression> residual;
        residual.reserve(bcs.size());
        for (const Expression& item : bcs) {
          const bool was_hoisted = std::ranges::any_of(
              hoisted,
              [&](const Expression& h) { return ExprAstEquals(item, h); });
          if (!was_hoisted) {
            residual.push_back(item);
          }
        }
        if (residual.empty()) {
          any_branch_became_true = true;
        }
        bcs = std::move(residual);
      }
    }

    if (any_branch_became_true) {
      continue;
    }

    std::vector<Expression> rebuilt_branches;
    rebuilt_branches.reserve(branch_conjs.size());
    for (const auto& bcs : branch_conjs) {
      Expression b_expr = CombineConjuncts(bcs);
      if (std::ranges::none_of(rebuilt_branches, [&](const Expression& prev) {
            return ExprAstEquals(prev, b_expr);
          })) {
        rebuilt_branches.push_back(std::move(b_expr));
      }
    }
    Expression residual_or =
        relational_detail::CombineDisjuncts(rebuilt_branches);
    new_conjuncts.push_back(residual_or);
    if (residual_or) {
      seen_conjuncts.push_back(residual_or);
    }

    if (!all_base_rels || rebuilt_branches.size() < 2) {
      continue;
    }

    std::vector<std::vector<Expression>> res_branch_conjs(
        rebuilt_branches.size());
    std::unordered_set<size_t> or_touched_rels;
    bool all_cols_resolved = true;
    for (size_t bi = 0; bi < rebuilt_branches.size(); ++bi) {
      res_branch_conjs[bi] = SplitConjuncts(rebuilt_branches[bi]);
      if (!CollectResolvedExprRelations(rebuilt_branches[bi], rels,
                                        &or_touched_rels)) {
        all_cols_resolved = false;
      }
    }

    if (all_cols_resolved && or_touched_rels.size() >= 2) {
      AppendSingleTableDisjunctiveEnvelopes(res_branch_conjs, rels,
                                            preserved_limit, or_touched_rels,
                                            push_unique_conj);
    }
    if (all_cols_resolved) {
      std::vector<Expression> hulls;
      AppendDisjunctiveIntervalHulls(res_branch_conjs, rels, &hulls);
      for (Expression& h : hulls) {
        push_unique_conj(std::move(h));
      }
    }
  }

  if (changed) {
    stmt->SetWhereClause(
        new_conjuncts.empty() ? Expression{} : CombineConjuncts(new_conjuncts));
  }
  return changed;
}

bool FactorAndEnvelopeRecursive(  // NOLINT(misc-no-recursion)
    SelectStatement* stmt, std::unordered_set<std::string> ctes,
    TransactionContext& ctx) {
  if (stmt == nullptr) {
    return false;
  }
  const std::unordered_set<std::string> outer_ctes = ctes;
  CollectCteNamesInScope(*stmt, &ctes);
  bool changed = false;
  for (const auto& [name, body] : stmt->WithQueries()) {
    if (body == nullptr || stmt->IsRecursiveWith(name)) {
      continue;
    }
    auto body_ctes = ctes;
    if (!outer_ctes.contains(LoweredStarName(name))) {
      body_ctes.erase(LoweredStarName(name));
    }
    changed |=
        FactorAndEnvelopeRecursive(body.get(), std::move(body_ctes), ctx);
  }
  for (const SelectSource& src : stmt->Sources()) {
    if (src.query != nullptr && !src.is_lateral) {
      changed |= FactorAndEnvelopeRecursive(src.query.get(), ctes, ctx);
    }
  }
  for (const auto& br : stmt->UnionAll()) {
    if (br != nullptr) {
      changed |= FactorAndEnvelopeRecursive(br.get(), ctes, ctx);
    }
  }
  if (const auto& tree = stmt->GetSetOperationTree(); tree != nullptr) {
    if (tree->first != nullptr) {
      changed |= FactorAndEnvelopeRecursive(tree->first.get(), ctes, ctx);
    }
    for (const auto& br : tree->branches) {
      if (br != nullptr) {
        changed |= FactorAndEnvelopeRecursive(br.get(), ctes, ctx);
      }
    }
  }
  changed |= FactorAndEnvelopeOneSelect(stmt, ctes, ctx);
  return changed;
}

}  // namespace

bool FactorAndEnvelopeDisjunctiveWhere(SelectStatement* select,
                                       TransactionContext& ctx) {
  return FactorAndEnvelopeRecursive(select, {}, ctx);
}

bool SynthesizeTransitiveEquijoins(SelectStatement* select,
                                   TransactionContext& ctx) {
  return SynthesizeTransitiveEquijoinsRecursive(select, {}, ctx);
}

bool DecorrelateCorrelatedSumComparisons(SelectStatement* select,
                                         TransactionContext& ctx) {
  size_t alias_seq = 0;
  std::unordered_set<std::string> used_aliases;
  if (select != nullptr) {
    CollectCorrSumAliasesInUse(*select, &used_aliases);
  }
  return DecorrelateCorrelatedSumRecursive(select, {}, ctx, &alias_seq,
                                           &used_aliases);
}

bool RewriteCorrelatedPositiveCountToInSubquery(SelectStatement* select,
                                                TransactionContext& ctx) {
  return RewriteCorrelatedPositiveCountRecursive(select, {}, ctx);
}

bool RewriteDistributeJoinOverUnionAll(  // NOLINT(misc-no-recursion)
    SelectStatement* stmt, TransactionContext& ctx) {
  if (stmt == nullptr) {
    return false;
  }
  bool changed = false;
  for (const std::string& wname : stmt->WithQueryOrder()) {
    auto it = stmt->WithQueries().find(wname);
    if (it != stmt->WithQueries().end() && it->second != nullptr &&
        RewriteDistributeJoinOverUnionAll(it->second.get(), ctx)) {
      changed = true;
    }
  }
  for (const auto& br : stmt->UnionAll()) {
    if (br != nullptr && RewriteDistributeJoinOverUnionAll(br.get(), ctx)) {
      changed = true;
    }
  }
  for (const auto& src : stmt->Sources()) {
    if (src.query != nullptr &&
        RewriteDistributeJoinOverUnionAll(src.query.get(), ctx)) {
      changed = true;
    }
  }
  if (stmt->Sources().size() < 2 || !stmt->GroupBy().empty() ||
      stmt->Having() != nullptr || stmt->Qualify() != nullptr ||
      stmt->HasLimit() || stmt->Offset() != 0 || !stmt->OrderBy().empty() ||
      !stmt->UnionAll().empty() || stmt->GetSetOperationTree() != nullptr ||
      stmt->AsStruct() || stmt->ForUpdate() || stmt->SelectList().empty()) {
    return changed;
  }
  auto has_agg_or_win = [&](const Expression& e) -> bool {
    bool found = false;
    std::function<void(const Expression&)> walk = [&](const Expression& node) {
      if (!node || found) {
        return;
      }
      if (node->Type() == TypeTag::kAggregateExp ||
          node->Type() == TypeTag::kWindowFunctionExp ||
          node->Type() == TypeTag::kQueryExp) {
        found = true;
        return;
      }
      for (const Expression& ch : ExpressionChildren(node)) {
        walk(ch);
      }
    };
    walk(e);
    return found;
  };
  for (const NamedExpression& item : stmt->SelectList()) {
    if (!item.expression || has_agg_or_win(item.expression)) {
      return changed;
    }
    if (item.expression->Type() == TypeTag::kColumnValue &&
        item.expression->AsColumnValue().GetColumnName().name == "*") {
      return changed;
    }
  }
  if (stmt->WhereClause() != nullptr && has_agg_or_win(stmt->WhereClause())) {
    return changed;
  }
  for (const SelectSource& src : stmt->Sources()) {
    if ((src.join_type != JoinType::kCross &&
         src.join_type != JoinType::kInner) ||
        src.unnest || src.sample || !src.using_columns.empty() ||
        (src.join_condition != nullptr && has_agg_or_win(src.join_condition))) {
      return changed;
    }
  }

  size_t u_idx = stmt->Sources().size();
  std::vector<const SelectStatement*> branches;
  for (size_t i = 0; i < stmt->Sources().size(); ++i) {
    const SelectSource& src = stmt->Sources()[i];
    if (src.query == nullptr || src.query->UnionByName() ||
        src.query->UnionDistinct() || !src.query->WithQueries().empty() ||
        src.query->HasLimit() || src.query->Offset() != 0 ||
        !src.query->OrderBy().empty()) {
      continue;
    }
    bool match_ok = true;
    for (const SetOperationMatch& m : src.query->Matches()) {
      if (m.by_name || m.corresponding || !m.columns.empty()) {
        match_ok = false;
        break;
      }
    }
    if (!match_ok) {
      continue;
    }
    std::vector<const SelectStatement*> cand;
    if (const auto& tree = src.query->GetSetOperationTree(); tree != nullptr) {
      if (tree->first == nullptr || tree->branches.empty() ||
          tree->branches.size() > 3 ||
          tree->kinds.size() != tree->branches.size()) {
        continue;
      }
      bool all_ua = std::ranges::all_of(tree->kinds, [](SetOperationKind k) {
        return k == SetOperationKind::kUnionAll;
      });
      if (!all_ua) {
        continue;
      }
      cand.push_back(tree->first.get());
      for (const auto& br : tree->branches) {
        if (br == nullptr) {
          all_ua = false;
          break;
        }
        cand.push_back(br.get());
      }
      if (!all_ua) {
        continue;
      }
    } else if (!src.query->UnionAll().empty() &&
               src.query->UnionAll().size() <= 3) {
      const auto& kinds = src.query->SetOperationKinds();
      bool all_ua = true;
      for (size_t k = 0; k < src.query->UnionAll().size(); ++k) {
        const SetOperationKind kind =
            k < kinds.size() ? kinds[k] : SetOperationKind::kUnionAll;
        if (kind != SetOperationKind::kUnionAll ||
            src.query->UnionAll()[k] == nullptr) {
          all_ua = false;
          break;
        }
      }
      if (!all_ua) {
        continue;
      }
      cand.push_back(src.query.get());
      for (const auto& br : src.query->UnionAll()) {
        cand.push_back(br.get());
      }
    } else {
      continue;
    }
    if (cand.size() >= 2) {
      u_idx = i;
      branches = std::move(cand);
      break;
    }
  }
  if (u_idx >= stmt->Sources().size() || branches.size() < 2) {
    return changed;
  }
  const std::string u_alias = stmt->Sources()[u_idx].alias;
  if (u_alias.empty()) {
    return changed;
  }
  const SelectStatement& head = *branches[0];
  const size_t n_cols = head.SelectList().size();
  if (n_cols == 0) {
    return changed;
  }
  std::vector<std::string> u_out_names;
  u_out_names.reserve(n_cols);
  std::unordered_map<std::string, size_t> u_out_index;
  for (size_t c = 0; c < n_cols; ++c) {
    const std::string nm = OutputColumnNameAt(head, c);
    if (nm.empty() || nm == "*") {
      return changed;
    }
    std::string low = LoweredStarName(nm);
    if (!u_out_index.emplace(low, c).second) {
      return changed;
    }
    u_out_names.push_back(std::move(low));
  }
  struct BranchInfo {
    std::string table;
    std::string orig_alias;
    std::vector<std::string> col_names;
    Expression where_clause;
  };
  std::vector<BranchInfo> b_infos;
  b_infos.reserve(branches.size());
  for (const SelectStatement* br : branches) {
    if (br->Sources().size() != 1 || br->Sources()[0].query != nullptr ||
        br->Sources()[0].unnest || br->Sources()[0].sample ||
        !br->GroupBy().empty() || br->Having() != nullptr || br->Distinct() ||
        br->HasLimit() || br->Offset() != 0 || !br->OrderBy().empty() ||
        !br->WithQueries().empty() || br->Qualify() != nullptr ||
        (br->WhereClause() != nullptr && has_agg_or_win(br->WhereClause())) ||
        br->SelectList().size() != n_cols) {
      return changed;
    }
    const SelectSource& bsrc = br->Sources()[0];
    if (bsrc.table.empty()) {
      return changed;
    }
    StatusOr<std::shared_ptr<Table>> tbl = ctx.GetTable(bsrc.table);
    if (!tbl.HasValue()) {
      return changed;
    }
    const Schema& bschema = tbl.Value()->GetSchema();
    BranchInfo info;
    info.table = bsrc.table;
    info.orig_alias = bsrc.alias.empty() ? bsrc.table : bsrc.alias;
    info.where_clause = br->WhereClause();
    info.col_names.reserve(n_cols);
    for (size_t c = 0; c < n_cols; ++c) {
      const Expression& e = br->SelectList()[c].expression;
      if (!e || e->Type() != TypeTag::kColumnValue) {
        return changed;
      }
      const ColumnName& cn = e->AsColumnValue().GetColumnName();
      if (cn.name.empty() || cn.name == "*") {
        return changed;
      }
      if (!cn.schema.empty() &&
          LoweredStarName(cn.schema) != LoweredStarName(info.orig_alias) &&
          LoweredStarName(cn.schema) != LoweredStarName(info.table)) {
        return changed;
      }
      bool exists = false;
      for (size_t sc = 0; sc < bschema.ColumnCount(); ++sc) {
        if (LoweredStarName(bschema.GetColumn(sc).Name().name) ==
            LoweredStarName(cn.name)) {
          exists = true;
          break;
        }
      }
      if (!exists) {
        return changed;
      }
      info.col_names.push_back(cn.name);
    }
    b_infos.push_back(std::move(info));
  }
  std::unordered_set<std::string> other_cols;
  for (size_t i = 0; i < stmt->Sources().size(); ++i) {
    if (i == u_idx) {
      continue;
    }
    const SelectSource& osrc = stmt->Sources()[i];
    if (osrc.query == nullptr && !osrc.table.empty()) {
      StatusOr<std::shared_ptr<Table>> ot = ctx.GetTable(osrc.table);
      if (ot.HasValue()) {
        const Schema& os = ot.Value()->GetSchema();
        for (size_t sc = 0; sc < os.ColumnCount(); ++sc) {
          other_cols.insert(LoweredStarName(os.GetColumn(sc).Name().name));
        }
      }
    } else if (osrc.query != nullptr) {
      for (size_t si = 0; si < osrc.query->SelectList().size(); ++si) {
        const std::string nm = OutputColumnNameAt(*osrc.query, si);
        if (!nm.empty() && nm != "*") {
          other_cols.insert(LoweredStarName(nm));
        }
      }
    }
  }
  std::unordered_set<std::string> used_aliases;
  for (const SelectSource& s : stmt->Sources()) {
    if (!s.alias.empty()) {
      used_aliases.insert(LoweredStarName(s.alias));
    }
    if (!s.table.empty()) {
      used_aliases.insert(LoweredStarName(s.table));
    }
  }
  if (used_aliases.contains("__du_union")) {
    return changed;
  }
  for (size_t bi = 0; bi < b_infos.size(); ++bi) {
    if (used_aliases.contains(LoweredStarName("__du_b" + std::to_string(bi)))) {
      return changed;
    }
  }
  const std::string u_alias_low = LoweredStarName(u_alias);
  bool rewrite_ok = true;
  auto always_descend = [](const Expression&) { return true; };
  auto rewrite_expr_for_branch = [&](const Expression& expr,
                                     const std::string& br_alias,
                                     const BranchInfo& bi) -> Expression {
    return MapExpression(
        expr, always_descend, [&](const Expression& node) -> Expression {
          if (node->Type() == TypeTag::kColumnValue) {
            const ColumnName& cn = node->AsColumnValue().GetColumnName();
            const std::string tlow = LoweredStarName(cn.schema);
            const std::string nlow = LoweredStarName(cn.name);
            if (tlow == u_alias_low) {
              auto it = u_out_index.find(nlow);
              if (it == u_out_index.end()) {
                rewrite_ok = false;
                return node;
              }
              return ColumnValueExp(
                  ColumnName(br_alias, bi.col_names[it->second]));
            }
            if (tlow.empty()) {
              auto it = u_out_index.find(nlow);
              if (it != u_out_index.end()) {
                if (other_cols.contains(nlow)) {
                  rewrite_ok = false;
                  return node;
                }
                return ColumnValueExp(
                    ColumnName(br_alias, bi.col_names[it->second]));
              }
            }
          }
          return node;
        });
  };
  auto rewrite_branch_where = [&](const Expression& expr,
                                  const std::string& br_alias,
                                  const BranchInfo& bi) -> Expression {
    const std::string oalow = LoweredStarName(bi.orig_alias);
    const std::string tlow_b = LoweredStarName(bi.table);
    return MapExpression(
        expr, always_descend, [&](const Expression& node) -> Expression {
          if (node->Type() == TypeTag::kColumnValue) {
            const ColumnName& cn = node->AsColumnValue().GetColumnName();
            const std::string tl = LoweredStarName(cn.schema);
            if (tl.empty() || tl == oalow || tl == tlow_b) {
              return ColumnValueExp(ColumnName(br_alias, cn.name));
            }
          }
          return node;
        });
  };

  std::vector<std::shared_ptr<SelectStatement>> built_branches;
  built_branches.reserve(b_infos.size());
  for (size_t bi = 0; bi < b_infos.size(); ++bi) {
    const BranchInfo& info = b_infos[bi];
    const std::string br_alias = "__du_b" + std::to_string(bi);
    auto br_stmt = std::make_shared<SelectStatement>();
    std::vector<NamedExpression> br_select;
    br_select.reserve(stmt->SelectList().size());
    for (size_t si = 0; si < stmt->SelectList().size(); ++si) {
      const NamedExpression& item = stmt->SelectList()[si];
      std::string alias = item.name;
      if (alias.empty() && item.expression->Type() == TypeTag::kColumnValue) {
        alias = item.expression->AsColumnValue().GetColumnName().name;
      }
      if (alias.empty()) {
        alias = "__du_c" + std::to_string(si);
      }
      br_select.emplace_back(
          alias, rewrite_expr_for_branch(item.expression, br_alias, info));
    }
    br_stmt->SetSelectList(std::move(br_select));
    std::vector<SelectSource> br_sources;
    br_sources.reserve(stmt->Sources().size());
    std::vector<Expression> extra_preds;
    for (size_t i = 0; i < stmt->Sources().size(); ++i) {
      if (i == u_idx) {
        br_sources.emplace_back(info.table, br_alias, nullptr, JoinType::kCross,
                                nullptr);
        if (stmt->Sources()[i].join_condition != nullptr) {
          extra_preds.push_back(rewrite_expr_for_branch(
              stmt->Sources()[i].join_condition, br_alias, info));
        }
      } else {
        SelectSource copy = stmt->Sources()[i];
        if (copy.join_condition != nullptr) {
          copy.join_condition =
              rewrite_expr_for_branch(copy.join_condition, br_alias, info);
        }
        br_sources.push_back(std::move(copy));
      }
    }
    br_stmt->SetSources(std::move(br_sources));
    std::vector<Expression> where_parts;
    if (stmt->WhereClause() != nullptr) {
      where_parts.push_back(
          rewrite_expr_for_branch(stmt->WhereClause(), br_alias, info));
    }
    if (info.where_clause != nullptr) {
      where_parts.push_back(
          rewrite_branch_where(info.where_clause, br_alias, info));
    }
    for (auto& ep : extra_preds) {
      where_parts.push_back(std::move(ep));
    }
    if (!where_parts.empty()) {
      br_stmt->SetWhereClause(CombineConjuncts(where_parts));
    }
    if (!rewrite_ok) {
      return changed;
    }
    built_branches.push_back(std::move(br_stmt));
  }

  auto union_sub = built_branches[0];
  for (size_t bi = 1; bi < built_branches.size(); ++bi) {
    union_sub->AddUnionAll(built_branches[bi]);
  }
  const std::string wrap_alias = "__du_union";
  std::vector<NamedExpression> outer_select;
  outer_select.reserve(stmt->SelectList().size());
  for (size_t si = 0; si < stmt->SelectList().size(); ++si) {
    const std::string& col_nm = built_branches[0]->SelectList()[si].name;
    const std::string& orig_alias = stmt->SelectList()[si].name;
    outer_select.emplace_back(orig_alias.empty() ? col_nm : orig_alias,
                              ColumnValueExp(ColumnName(wrap_alias, col_nm)));
  }
  stmt->SetSelectList(std::move(outer_select));
  stmt->SetSources({SelectSource("", wrap_alias, std::move(union_sub),
                                 JoinType::kCross, nullptr)});
  stmt->SetWhereClause(nullptr);
  return true;
}

bool BypassDisjointUnionGroupBy(SelectStatement* select) {
  if (select == nullptr || select->Sources().size() != 1 ||
      select->GroupBy().empty() || select->IsGroupAll() || select->Qualify() ||
      select->Distinct() || select->HasDistinctOn() || select->ForUpdate() ||
      select->AsStruct() || select->WithTies() ||
      !select->WithQueries().empty() || !select->UnionAll().empty() ||
      select->GetSetOperationTree() != nullptr ||
      relational_detail::HasWindowFunctions(*select) ||
      SelectListHasStarOrModifiers(*select) || TpcdsStmtHasParam(*select)) {
    return false;
  }
  const SelectSource& foo = select->Sources()[0];
  if (foo.query == nullptr || foo.alias.empty() || foo.is_lateral ||
      foo.unnest || foo.sample || foo.from_nested_join ||
      !foo.using_columns.empty() || foo.join_type != JoinType::kCross) {
    return false;
  }

  std::vector<std::shared_ptr<SelectStatement>> branches;
  if (!ExtractPureUnionAllBranches(*foo.query, &branches)) {
    return false;
  }
  const size_t arity = branches[0]->SelectList().size();
  if (arity == 0 || SelectListHasStarOrModifiers(*branches[0])) {
    return false;
  }
  std::vector<std::string> branch0_names;
  std::unordered_map<std::string, size_t> col_to_idx;
  col_to_idx.reserve(arity);
  for (size_t c = 0; c < arity; ++c) {
    const std::string nm =
        ExplicitOrColumnOutputName(branches[0]->SelectList()[c]);
    if (nm.empty() || !col_to_idx.emplace(LoweredStarName(nm), c).second) {
      return false;
    }
    branch0_names.push_back(nm);
  }
  for (size_t b = 1; b < branches.size(); ++b) {
    if (branches[b]->SelectList().size() != arity ||
        SelectListHasStarOrModifiers(*branches[b])) {
      return false;
    }
  }

  bool found_disjoint_key = false;
  for (const Expression& gk : select->GroupBy()) {
    if (!gk || gk->Type() != TypeTag::kColumnValue) {
      continue;
    }
    const ColumnName& gc = gk->AsColumnValue().GetColumnName();
    if (!gc.schema.empty() && !IdentifierEquals(gc.schema, foo.alias)) {
      continue;
    }
    const auto it = col_to_idx.find(LoweredStarName(gc.name));
    if (it == col_to_idx.end()) {
      continue;
    }
    const size_t cidx = it->second;
    std::vector<Value> tags;
    bool all_const = true;
    for (const auto& br : branches) {
      const Expression& bexpr = br->SelectList()[cidx].expression;
      if (!bexpr || bexpr->Type() != TypeTag::kConstantValue) {
        all_const = false;
        break;
      }
      const Value& v = bexpr->AsConstantValue().GetValue();
      if (!IsSafeDisjointTagValue(v) ||
          (!tags.empty() && v.type != tags.front().type)) {
        all_const = false;
        break;
      }
      tags.push_back(v);
    }
    if (!all_const) {
      continue;
    }
    bool distinct = true;
    for (size_t a = 0; a < tags.size() && distinct; ++a) {
      for (size_t b = a + 1; b < tags.size() && distinct; ++b) {
        distinct = !(tags[a] == tags[b]);
      }
    }
    if (distinct) {
      found_disjoint_key = true;
      break;
    }
  }
  if (!found_disjoint_key) {
    return false;
  }

  std::vector<std::string> outer_out_names;
  std::unordered_set<std::string> seen_outer_names;
  for (size_t i = 0; i < select->SelectList().size(); ++i) {
    std::string nm = InferSelectItemOutputName(select->SelectList()[i], i);
    if (!seen_outer_names.insert(LoweredStarName(nm)).second) {
      nm += "_" + std::to_string(i);
      seen_outer_names.insert(LoweredStarName(nm));
    }
    outer_out_names.push_back(std::move(nm));
  }

  std::vector<SelectStatement::OrderByTerm> merged_outer_order;
  for (const auto& term : select->OrderBy()) {
    SelectStatement::OrderByTerm mt = term;
    if (!term.expression) {
      return false;
    }
    if (term.expression->Type() == TypeTag::kConstantValue) {
      merged_outer_order.push_back(std::move(mt));
      continue;
    }
    std::optional<size_t> matched_out;
    for (size_t i = 0; i < select->SelectList().size(); ++i) {
      const NamedExpression& si = select->SelectList()[i];
      if (term.expression->Type() == TypeTag::kColumnValue) {
        const ColumnName& oc = term.expression->AsColumnValue().GetColumnName();
        if (oc.schema.empty() &&
            IdentifierEquals(outer_out_names[i], oc.name)) {
          matched_out = i;
          break;
        }
        if (si.expression && si.expression->Type() == TypeTag::kColumnValue) {
          const ColumnName& sc = si.expression->AsColumnValue().GetColumnName();
          if ((oc.schema.empty() || IdentifierEquals(oc.schema, foo.alias)) &&
              (sc.schema.empty() || IdentifierEquals(sc.schema, foo.alias)) &&
              IdentifierEquals(oc.name, sc.name)) {
            matched_out = i;
            break;
          }
        }
      }
      if (si.expression && ExprAstEquals(si.expression, term.expression)) {
        matched_out = i;
        break;
      }
    }
    if (!matched_out.has_value()) {
      return false;
    }
    mt.expression =
        ColumnValueExp(ColumnName("", outer_out_names[*matched_out]));
    merged_outer_order.push_back(std::move(mt));
  }

  const bool has_outer_limit = select->HasLimit();
  const size_t outer_limit = select->Limit();
  const size_t outer_offset = select->Offset();
  if (has_outer_limit &&
      outer_offset > std::numeric_limits<size_t>::max() - outer_limit) {
    return false;
  }
  const std::optional<size_t> branch_limit =
      has_outer_limit ? std::optional<size_t>(outer_limit + outer_offset)
                      : std::nullopt;

  std::vector<std::shared_ptr<SelectStatement>> flat_branches;
  flat_branches.reserve(branches.size());
  for (const auto& branch : branches) {
    auto aligned_b = std::make_shared<SelectStatement>(*branch);
    std::vector<NamedExpression> b_sel = aligned_b->SelectList();
    for (size_t c = 0; c < arity; ++c) {
      b_sel[c].name = branch0_names[c];
    }
    aligned_b->SetSelectList(std::move(b_sel));

    auto b_outer = std::make_shared<SelectStatement>(*select);
    std::vector<NamedExpression> named_sel = b_outer->SelectList();
    for (size_t i = 0; i < named_sel.size(); ++i) {
      named_sel[i].name = outer_out_names[i];
    }
    b_outer->SetSelectList(std::move(named_sel));
    if (!has_outer_limit) {
      b_outer->SetOrderBy({});
    }
    b_outer->SetLimit(branch_limit);
    b_outer->SetOffset(0);
    std::vector<SelectSource> b_srcs = b_outer->Sources();
    b_srcs[0].query = std::move(aligned_b);
    b_outer->SetSources(std::move(b_srcs));

    if (!FlattenGroupedDerivedJoinCore(b_outer.get())) {
      return false;
    }

    auto non_const_group = b_outer->GroupBy();
    std::erase_if(non_const_group, [](const Expression& g) {
      return !g || g->Type() == TypeTag::kConstantValue;
    });
    if (!non_const_group.empty() &&
        non_const_group.size() < b_outer->GroupBy().size()) {
      b_outer->SetGroupBy(std::move(non_const_group));
    }
    auto non_const_order = b_outer->OrderBy();
    std::erase_if(non_const_order, [](const SelectStatement::OrderByTerm& t) {
      const Expression& e = t.expression;
      if (!e || e->Type() != TypeTag::kConstantValue ||
          dynamic_cast<const ParameterSlot*>(e.get()) != nullptr) {
        return false;
      }
      const Value& cv = e->AsConstantValue().GetValue();
      return cv.type != ValueType::kInt64 || cv.IsNull();
    });
    if (non_const_order.size() < b_outer->OrderBy().size()) {
      b_outer->SetOrderBy(std::move(non_const_order));
    }
    flat_branches.push_back(std::move(b_outer));
  }

  bool disjoint_ordered_by_head = false;
  if (has_outer_limit && !merged_outer_order.empty()) {
    const Expression& lead_ord = merged_outer_order[0].expression;
    std::optional<size_t> lead_idx;
    if (lead_ord && lead_ord->Type() == TypeTag::kConstantValue) {
      const Value& ov = lead_ord->AsConstantValue().GetValue();
      if (!ov.IsNull() && ov.type == ValueType::kInt64 &&
          ov.value.int_value >= 1 &&
          static_cast<size_t>(ov.value.int_value) <= outer_out_names.size()) {
        lead_idx = static_cast<size_t>(ov.value.int_value) - 1;
      }
    } else if (lead_ord && lead_ord->Type() == TypeTag::kColumnValue) {
      const ColumnName& oc = lead_ord->AsColumnValue().GetColumnName();
      for (size_t i = 0; i < outer_out_names.size(); ++i) {
        if (oc.schema.empty() &&
            IdentifierEquals(outer_out_names[i], oc.name)) {
          lead_idx = i;
          break;
        }
      }
    }
    if (lead_idx.has_value()) {
      std::vector<std::pair<Value, std::shared_ptr<SelectStatement>>> keyed;
      bool all_lead_const = true;
      for (const auto& fb : flat_branches) {
        const Expression& e = fb->SelectList()[*lead_idx].expression;
        if (!e || e->Type() != TypeTag::kConstantValue ||
            TpcdsExprHasParam(e)) {
          all_lead_const = false;
          break;
        }
        const Value& v = e->AsConstantValue().GetValue();
        if (!IsSafeDisjointTagValue(v) ||
            (!keyed.empty() && v.type != keyed.front().first.type)) {
          all_lead_const = false;
          break;
        }
        keyed.emplace_back(v, fb);
      }
      if (all_lead_const) {
        bool distinct = true;
        for (size_t a = 0; a < keyed.size() && distinct; ++a) {
          for (size_t b = a + 1; b < keyed.size() && distinct; ++b) {
            distinct = !(keyed[a].first == keyed[b].first);
          }
        }
        if (distinct) {
          const bool asc = merged_outer_order[0].ascending;
          std::ranges::sort(keyed, [&](const auto& lhs, const auto& rhs) {
            return asc ? (lhs.first < rhs.first) : (rhs.first < lhs.first);
          });
          for (size_t i = 0; i < keyed.size(); ++i) {
            flat_branches[i] = std::move(keyed[i].second);
          }
          disjoint_ordered_by_head = true;
        }
      }
    }
  }

  auto tree = std::make_shared<SetOperationTree>();
  tree->grouped = true;
  tree->disjoint_ordered_by_head = disjoint_ordered_by_head;
  tree->first = flat_branches[0];
  for (size_t b = 1; b < flat_branches.size(); ++b) {
    tree->branches.push_back(flat_branches[b]);
    tree->kinds.push_back(SetOperationKind::kUnionAll);
  }

  *select = *flat_branches[0];
  select->ClearUnionAll();
  for (size_t b = 1; b < flat_branches.size(); ++b) {
    select->AddUnionAll(flat_branches[b]);
  }
  select->SetSetOperationTree(std::move(tree));
  select->SetOrderBy(std::move(merged_outer_order));
  select->SetLimit(has_outer_limit ? std::optional<size_t>(outer_limit)
                                   : std::nullopt);
  select->SetOffset(outer_offset);
  return true;
}

}  // namespace tinylamb
