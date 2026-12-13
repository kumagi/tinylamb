/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <exception>
#include <functional>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/exc_shim.hpp"
#include "common/platform/process.hpp"
#include "common/query_parallelism.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/aggregation.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/flat_int_key_map.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/typed_stream_aggregate.hpp"
#include "executor/detail/window_eval.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/bytecode.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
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
#include "query/statement.hpp"
#include "table/full_scan_iterator.hpp"
#include "table/iterator.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/date.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {

bool HavingReferencesOnlyKeysAndAggregates(
    const Expression& expression,  // NOLINT(misc-no-recursion)
    const Schema& schema, const std::vector<slot_t>& key_offsets) {
  if (!expression) {
    return true;
  }
  switch (expression->Type()) {
    case TypeTag::kColumnValue: {
      const auto offset = LocalColumnOffset(
          schema, expression->AsColumnValue().GetColumnName());
      if (!offset) {
        return false;
      }
      return std::find(key_offsets.begin(), key_offsets.end(),
                       static_cast<slot_t>(*offset)) != key_offsets.end();
    }
    case TypeTag::kAggregateExp:
      return true;
    default:
      break;
  }
  return std::ranges::all_of(ExpressionChildren(expression),
                             [&](const Expression& child) {
                               return HavingReferencesOnlyKeysAndAggregates(
                                   child, schema, key_offsets);
                             });
}

bool MatchTypedStringInList(std::string_view v,
                            const TypedInListCompare& list) noexcept {
  if (list.prefix_len != 0) {
    if (v.size() < list.prefix_len) {
      return false;
    }
    const std::string_view sub = v.substr(0, list.prefix_len);
    return std::ranges::any_of(list.strings, [&](const std::string& item) {
      return sub == std::string_view(item);
    });
  }
  return std::ranges::any_of(list.strings, [&](const std::string& item) {
    return v == std::string_view(item);
  });
}

namespace {

BinaryOperation FlipTypedCompare(BinaryOperation operation) {
  switch (operation) {
    case BinaryOperation::kLessThan:
      return BinaryOperation::kGreaterThan;
    case BinaryOperation::kLessThanEquals:
      return BinaryOperation::kGreaterThanEquals;
    case BinaryOperation::kGreaterThan:
      return BinaryOperation::kLessThan;
    case BinaryOperation::kGreaterThanEquals:
      return BinaryOperation::kLessThanEquals;
    default:
      return operation;
  }
}

}  // namespace

bool DecideTypedFilterCompare(const Value& left, const Value& right,
                              const TypedFilterCompare& compare) {
  if (compare.string_payload) {
    return MatchTypedStringCompare(left.value.varchar_value, compare);
  }
  if (compare.constant_payload) {
    if (compare.is_double) {
      const double a = left.value.double_value;
      switch (compare.op) {
        case BinaryOperation::kEquals:
          return a == compare.double_constant;
        case BinaryOperation::kNotEquals:
          return a != compare.double_constant;
        case BinaryOperation::kLessThan:
          return a < compare.double_constant;
        case BinaryOperation::kLessThanEquals:
          return a <= compare.double_constant;
        case BinaryOperation::kGreaterThan:
          return a > compare.double_constant;
        default:
          return a >= compare.double_constant;
      }
    }
    const int64_t a = left.value.int_value;
    switch (compare.op) {
      case BinaryOperation::kEquals:
        return a == compare.int_constant;
      case BinaryOperation::kNotEquals:
        return a != compare.int_constant;
      case BinaryOperation::kLessThan:
        return a < compare.int_constant;
      case BinaryOperation::kLessThanEquals:
        return a <= compare.int_constant;
      case BinaryOperation::kGreaterThan:
        return a > compare.int_constant;
      default:
        return a >= compare.int_constant;
    }
  }
  if (compare.is_double) {
    const double a = left.value.double_value;
    const double b = right.value.double_value;
    switch (compare.op) {
      case BinaryOperation::kEquals:
        return a == b;
      case BinaryOperation::kNotEquals:
        return a != b;
      case BinaryOperation::kLessThan:
        return a < b;
      case BinaryOperation::kLessThanEquals:
        return a <= b;
      case BinaryOperation::kGreaterThan:
        return a > b;
      default:
        return a >= b;
    }
  }
  const int64_t a = left.value.int_value;
  const int64_t b = right.value.int_value;
  switch (compare.op) {
    case BinaryOperation::kEquals:
      return a == b;
    case BinaryOperation::kNotEquals:
      return a != b;
    case BinaryOperation::kLessThan:
      return a < b;
    case BinaryOperation::kLessThanEquals:
      return a <= b;
    case BinaryOperation::kGreaterThan:
      return a > b;
    default:
      return a >= b;
  }
}

std::optional<TypedFilterCompare> TryCompileTypedFilterCompare(
    const Expression& predicate, const Schema& scan_schema,
    bool allow_const_fold) {
  if (!predicate || predicate->Type() != TypeTag::kBinaryExp) {
    return std::nullopt;
  }
  const BinaryExpression& binary = predicate->AsBinaryExpression();
  if (allow_const_fold &&
      (binary.Op() == BinaryOperation::kLike ||
       binary.Op() == BinaryOperation::kNotLike) &&
      binary.Left()->Type() == TypeTag::kColumnValue &&
      binary.Right()->Type() == TypeTag::kConstantValue &&
      !ContainsParameterSlot(predicate)) {
    const auto offset = LocalColumnOffset(
        scan_schema, binary.Left()->AsColumnValue().GetColumnName());
    const Value& pattern = binary.Right()->AsConstantValue().GetValue();
    if (!offset ||
        scan_schema.GetColumn(static_cast<slot_t>(*offset)).Type() !=
            ValueType::kVarChar ||
        scan_schema.GetColumn(static_cast<slot_t>(*offset)).IsInterval() ||
        pattern.type != ValueType::kVarChar || pattern.IsInterval() ||
        pattern.IsCaseInsensitive()) {
      return std::nullopt;
    }
    std::string_view literal = pattern.value.varchar_value;
    const bool leading = literal.starts_with('%');
    if (leading) {
      literal.remove_prefix(1);
    }
    const bool trailing = literal.ends_with('%');
    if (trailing) {
      literal.remove_suffix(1);
    }
    if (literal.find('\\') != std::string_view::npos) {
      return std::nullopt;
    }
    if (literal.find('_') != std::string_view::npos) {
      // Support SQL LIKE patterns containing '_' (e.g. '%cat_1%') without
      // backslash escapes, extracting the longest literal anchor substring
      // for fast SIMD pre-filtering.
      const std::string_view full_pat = pattern.value.varchar_value;
      std::string_view best_anchor;
      size_t run_start = 0;
      for (size_t i = 0; i <= full_pat.size(); ++i) {
        if (i == full_pat.size() || full_pat[i] == '%' || full_pat[i] == '_') {
          if (i - run_start > best_anchor.size()) {
            best_anchor = full_pat.substr(run_start, i - run_start);
          }
          run_start = i + 1;
        }
      }
      return TypedFilterCompare{
          .left = static_cast<slot_t>(*offset),
          .op = binary.Op(),
          .constant_payload = true,
          .string_payload = true,
          .string_constant = std::string(full_pat),
          .string_constant2 = std::string(best_anchor),
          .string_match = TypedFilterCompare::StringMatchKind::kLikePattern,
      };
    }
    const size_t mid_pct = literal.find('%');
    if (mid_pct != std::string_view::npos) {
      // Lean proof: lean/TinylambOpt/VectorizedJoinAndPruning.lean
      //   (two_segment_like_greedy_earliest_iff,
      //    two_segment_like_no_first_literal)
      // Support `%seg1%seg2%` (leading + trailing `%` with one interior `%`
      // and no other wildcards/escapes).
      if (!leading || !trailing) {
        return std::nullopt;
      }
      const std::string_view seg1 = literal.substr(0, mid_pct);
      std::string_view seg2 = literal.substr(mid_pct + 1);
      while (!seg2.empty() && seg2.front() == '%') {
        seg2.remove_prefix(1);
      }
      if (seg1.empty() || seg2.empty() ||
          seg2.find('%') != std::string_view::npos) {
        return std::nullopt;
      }
      return TypedFilterCompare{
          .left = static_cast<slot_t>(*offset),
          .op = binary.Op(),
          .constant_payload = true,
          .string_payload = true,
          .string_constant = std::string(seg1),
          .string_constant2 = std::string(seg2),
          .string_match = TypedFilterCompare::StringMatchKind::kContainsTwo,
      };
    }
    using Kind = TypedFilterCompare::StringMatchKind;
    TypedFilterCompare compiled{.left = static_cast<slot_t>(*offset),
                                .op = binary.Op(),
                                .constant_payload = true,
                                .string_payload = true,
                                .string_constant = std::string(literal)};
    compiled.string_match = leading && trailing ? Kind::kContains
                            : leading           ? Kind::kSuffix
                            : trailing          ? Kind::kPrefix
                                                : Kind::kExact;
    return compiled;
  }
  if (IsComparison(binary.Op()) &&
      binary.Left()->Type() == TypeTag::kColumnValue &&
      binary.Right()->Type() == TypeTag::kColumnValue) {
    const auto left_offset = LocalColumnOffset(
        scan_schema, binary.Left()->AsColumnValue().GetColumnName());
    const auto right_offset = LocalColumnOffset(
        scan_schema, binary.Right()->AsColumnValue().GetColumnName());
    if (left_offset && right_offset) {
      const Column& left_column =
          scan_schema.GetColumn(static_cast<slot_t>(*left_offset));
      const Column& right_column =
          scan_schema.GetColumn(static_cast<slot_t>(*right_offset));
      const ValueType left_type = left_column.Type();
      if (!left_column.IsUnsigned() && !right_column.IsUnsigned() &&
          left_type == right_column.Type() &&
          (left_type == ValueType::kInt64 || left_type == ValueType::kDate ||
           left_type == ValueType::kDouble)) {
        return TypedFilterCompare{.left = static_cast<slot_t>(*left_offset),
                                  .right = static_cast<slot_t>(*right_offset),
                                  .op = binary.Op(),
                                  .is_double = left_type == ValueType::kDouble};
      }
    }
  } else if (IsComparison(binary.Op()) && allow_const_fold &&
             (binary.Left()->Type() == TypeTag::kColumnValue ||
              binary.Right()->Type() == TypeTag::kColumnValue ||
              predicate->TouchedColumns().size() == 1)) {
    ExpressionRewriter rewriter(
        ContainsNotOfOrderedDoubleComparison(predicate, scan_schema)
            ? NotComparisonFreeRules()
            : ExpressionRuleSet::Default());
    rewriter.set_schema(&scan_schema);
    StatusOr<Expression> folded_or = rewriter.TryRewrite(predicate);
    if (folded_or.HasValue() && folded_or.Value() &&
        folded_or.Value()->Type() == TypeTag::kBinaryExp) {
      const BinaryExpression& folded = folded_or.Value()->AsBinaryExpression();
      if (IsComparison(folded.Op())) {
        Expression column = folded.Left();
        Expression constant = folded.Right();
        BinaryOperation op = folded.Op();
        auto try_fold_closed_constant = [](Expression* expr_ptr) {
          const Expression& expr = *expr_ptr;
          if (!expr || expr->Type() == TypeTag::kConstantValue ||
              expr->Type() == TypeTag::kColumnValue) {
            return;
          }
          if (!ContainsVolatileCall(expr) && !ContainsParameterSlot(expr) &&
              !ContainsQuery(expr) && expr->TouchedColumns().empty()) {
            StatusOr<Value> val = expr->TryEvaluate(Row(), Schema());
            if (val.HasValue()) {
              *expr_ptr = ConstantValueExp(val.MoveValue());
            }
          }
        };
        auto unwrap_identity_cast = [&](Expression* expr_ptr) {
          while (*expr_ptr && (*expr_ptr)->Type() == TypeTag::kCastExp) {
            const auto& cast = (*expr_ptr)->AsCastExpression();
            if (!cast.Child() ||
                cast.Child()->Type() != TypeTag::kColumnValue) {
              break;
            }
            const auto offset = LocalColumnOffset(
                scan_schema, cast.Child()->AsColumnValue().GetColumnName());
            if (!offset) {
              break;
            }
            const Column& col =
                scan_schema.GetColumn(static_cast<slot_t>(*offset));
            if (col.IsUnsigned()) {
              break;
            }
            std::string upper = cast.TargetTypeName();
            for (char& c : upper) {
              c = static_cast<char>(
                  std::toupper(static_cast<unsigned char>(c)));
            }
            const bool is_identity =
                (col.Type() == ValueType::kDate && upper == "DATE") ||
                (col.Type() == ValueType::kInt64 &&
                 (upper == "INT64" || upper == "BIGINT" || upper == "INT" ||
                  upper == "INTEGER")) ||
                (col.Type() == ValueType::kDouble &&
                 (upper == "FLOAT64" || upper == "DOUBLE"));
            if (!is_identity) {
              break;
            }
            *expr_ptr = cast.Child();
          }
        };
        try_fold_closed_constant(&column);
        try_fold_closed_constant(&constant);
        unwrap_identity_cast(&column);
        unwrap_identity_cast(&constant);
        if (column->Type() == TypeTag::kConstantValue &&
            constant->Type() == TypeTag::kColumnValue) {
          std::swap(column, constant);
          op = FlipTypedCompare(op);
        }
        if (column->Type() == TypeTag::kColumnValue &&
            constant->Type() == TypeTag::kConstantValue) {
          const auto offset = LocalColumnOffset(
              scan_schema, column->AsColumnValue().GetColumnName());
          const Value& constant_value = constant->AsConstantValue().GetValue();
          if (offset && !constant_value.IsNull()) {
            const Column& column_object =
                scan_schema.GetColumn(static_cast<slot_t>(*offset));
            const ValueType column_type = column_object.Type();
            TypedFilterCompare compiled{.left = static_cast<slot_t>(*offset),
                                        .op = op,
                                        .constant_payload = true};
            bool supported = false;
            if (!column_object.IsUnsigned() &&
                (column_type == ValueType::kInt64 ||
                 column_type == ValueType::kDate) &&
                constant_value.type == column_type &&
                !constant_value.IsUnsigned()) {
              compiled.is_double = false;
              compiled.int_constant = constant_value.value.int_value;
              supported = true;
            } else if (column_type == ValueType::kDate &&
                       constant_value.type == ValueType::kVarChar) {
              // Match the AST's DATE/string coercion, but parse a valid
              // constant once instead of parsing it for every input row.
              const auto days =
                  TryParseDateDays(constant_value.value.varchar_value);
              if (days.HasValue()) {
                compiled.int_constant = days.Value();
                supported = true;
              }
            } else if (!column_object.IsUnsigned() &&
                       column_type == ValueType::kInt64 &&
                       constant_value.type == ValueType::kDouble &&
                       std::isfinite(constant_value.value.double_value) &&
                       constant_value.value.double_value >=
                           -static_cast<double>(int64_t{1} << 52) &&
                       constant_value.value.double_value <=
                           static_cast<double>(int64_t{1} << 52)) {
              const double d = constant_value.value.double_value;
              const auto fl = static_cast<int64_t>(std::floor(d));
              const auto cl = static_cast<int64_t>(std::ceil(d));
              if (fl == cl) {
                compiled.is_double = false;
                compiled.int_constant = fl;
                supported = true;
              } else if (op == BinaryOperation::kGreaterThan ||
                         op == BinaryOperation::kGreaterThanEquals) {
                compiled.op = BinaryOperation::kGreaterThan;
                compiled.is_double = false;
                compiled.int_constant = fl;
                supported = true;
              } else if (op == BinaryOperation::kLessThan ||
                         op == BinaryOperation::kLessThanEquals) {
                compiled.op = BinaryOperation::kLessThanEquals;
                compiled.is_double = false;
                compiled.int_constant = fl;
                supported = true;
              }
            } else if (!column_object.IsUnsigned() &&
                       column_type == ValueType::kDouble &&
                       (constant_value.type == ValueType::kDouble ||
                        (constant_value.type == ValueType::kInt64 &&
                         !constant_value.IsUnsigned() &&
                         constant_value.value.int_value >=
                             -(int64_t{1} << 53) &&
                         constant_value.value.int_value <=
                             (int64_t{1} << 53)))) {
              compiled.is_double = true;
              compiled.double_constant =
                  constant_value.type == ValueType::kDouble
                      ? constant_value.value.double_value
                      : static_cast<double>(constant_value.value.int_value);
              supported = true;
            } else if (column_type == ValueType::kVarChar &&
                       constant_value.type == ValueType::kVarChar &&
                       !constant_value.IsCaseInsensitive() &&
                       PlainStringComparable(
                           constant_value.value.varchar_value) &&
                       (op == BinaryOperation::kEquals ||
                        op == BinaryOperation::kNotEquals)) {
              compiled.string_payload = true;
              compiled.string_constant =
                  std::string(constant_value.value.varchar_value);
              supported = true;
            }
            if (supported) {
              return compiled;
            }
          }
        }
      }
    }
  }
  return std::nullopt;
}

std::optional<TypedConditionalInput> TryCompileTypedConditionalInput(
    const Expression& expr, const Schema& scan_schema) {
  if (!expr || expr->Type() != TypeTag::kCaseExp) {
    return std::nullopt;
  }
  const CaseExpression& case_exp = expr->AsCaseExpression();
  if (case_exp.when_clauses_.size() != 1) {
    return std::nullopt;
  }
  bool has_else_constant = false;
  int64_t else_int_constant = 0;
  if (case_exp.else_clause_) {
    if (case_exp.else_clause_->Type() != TypeTag::kConstantValue) {
      return std::nullopt;
    }
    const Value& else_val = case_exp.else_clause_->AsConstantValue().GetValue();
    if (!else_val.IsNull()) {
      if (else_val.IsUnsigned() || else_val.type != ValueType::kInt64) {
        return std::nullopt;
      }
      has_else_constant = true;
      else_int_constant = else_val.value.int_value;
    }
  }
  const auto& when = case_exp.when_clauses_[0];
  std::optional<TypedFilterCompare> cond =
      TryCompileTypedFilterCompare(when.first, scan_schema, true);
  if (!cond.has_value() || !when.second) {
    return std::nullopt;
  }
  TypedConditionalInput compiled;
  compiled.condition = std::move(*cond);
  compiled.has_else_constant = has_else_constant;
  compiled.else_int_constant = else_int_constant;
  if (when.second->Type() == TypeTag::kColumnValue) {
    const auto offset = LocalColumnOffset(
        scan_schema, when.second->AsColumnValue().GetColumnName());
    if (!offset) {
      return std::nullopt;
    }
    const Column& col = scan_schema.GetColumn(static_cast<slot_t>(*offset));
    if (col.IsUnsigned() ||
        (col.Type() != ValueType::kInt64 && col.Type() != ValueType::kDate &&
         col.Type() != ValueType::kDouble)) {
      return std::nullopt;
    }
    if (has_else_constant && col.Type() != ValueType::kInt64) {
      return std::nullopt;
    }
    compiled.then_column = static_cast<slot_t>(*offset);
    compiled.result_type = col.Type();
    return compiled;
  }
  if (when.second->Type() == TypeTag::kConstantValue) {
    const Value& val = when.second->AsConstantValue().GetValue();
    if (val.IsNull() || val.IsUnsigned() ||
        (val.type != ValueType::kInt64 && val.type != ValueType::kDate)) {
      return std::nullopt;
    }
    if (has_else_constant && val.type != ValueType::kInt64) {
      return std::nullopt;
    }
    compiled.then_int_constant = val.value.int_value;
    compiled.result_type = val.type;
    return compiled;
  }
  return std::nullopt;
}

namespace {

bool TryBuildTypedDoubleExprOps(const Expression& expr,
                                const Schema& scan_schema,
                                std::vector<TypedDoubleExprOp>* ops,
                                bool* saw_double_col) {
  if (!expr || ops->size() >= 15) {
    return false;
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    const auto offset =
        LocalColumnOffset(scan_schema, expr->AsColumnValue().GetColumnName());
    if (!offset) {
      return false;
    }
    const Column& col = scan_schema.GetColumn(static_cast<slot_t>(*offset));
    if (col.IsUnsigned()) {
      return false;
    }
    if (col.Type() == ValueType::kDouble) {
      *saw_double_col = true;
      ops->push_back(
          TypedDoubleExprOp{.kind = TypedDoubleExprOp::Kind::kLoadDoubleCol,
                            .column = static_cast<slot_t>(*offset)});
      return true;
    }
    if (col.Type() == ValueType::kInt64) {
      ops->push_back(TypedDoubleExprOp{
          .kind = TypedDoubleExprOp::Kind::kLoadIntColAsDouble,
          .column = static_cast<slot_t>(*offset)});
      return true;
    }
    return false;
  }
  if (expr->Type() == TypeTag::kConstantValue) {
    const Value& val = expr->AsConstantValue().GetValue();
    if (val.IsNull() || val.IsUnsigned()) {
      return false;
    }
    if (val.type == ValueType::kDouble) {
      ops->push_back(
          TypedDoubleExprOp{.kind = TypedDoubleExprOp::Kind::kConstant,
                            .constant = val.value.double_value});
      return true;
    }
    if (val.type == ValueType::kInt64) {
      ops->push_back(TypedDoubleExprOp{
          .kind = TypedDoubleExprOp::Kind::kConstant,
          .constant = static_cast<double>(val.value.int_value)});
      return true;
    }
    return false;
  }
  if (expr->Type() == TypeTag::kBinaryExp) {
    const BinaryExpression& bin = expr->AsBinaryExpression();
    TypedDoubleExprOp::Kind kind = TypedDoubleExprOp::Kind::kConstant;
    if (bin.Op() == BinaryOperation::kAdd) {
      kind = TypedDoubleExprOp::Kind::kAdd;
    } else if (bin.Op() == BinaryOperation::kSubtract) {
      kind = TypedDoubleExprOp::Kind::kSub;
    } else if (bin.Op() == BinaryOperation::kMultiply) {
      kind = TypedDoubleExprOp::Kind::kMul;
    } else {
      return false;
    }
    if (!TryBuildTypedDoubleExprOps(bin.Left(), scan_schema, ops,
                                    saw_double_col) ||
        !TryBuildTypedDoubleExprOps(bin.Right(), scan_schema, ops,
                                    saw_double_col) ||
        ops->size() >= 16) {
      return false;
    }
    ops->push_back(TypedDoubleExprOp{.kind = kind});
    return true;
  }
  return false;
}

}  // namespace

std::optional<TypedDoubleExprInput> TryCompileTypedDoubleExpr(
    const Expression& expr, const Schema& scan_schema) {
  TypedDoubleExprInput compiled;
  bool saw_double_col = false;
  if (!TryBuildTypedDoubleExprOps(expr, scan_schema, &compiled.ops,
                                  &saw_double_col) ||
      !saw_double_col || compiled.ops.empty()) {
    return std::nullopt;
  }
  const auto& ops = compiled.ops;
  if (ops.size() == 1 &&
      ops[0].kind == TypedDoubleExprOp::Kind::kLoadDoubleCol) {
    compiled.shape = TypedDoubleExprInput::Shape::kSingleDoubleCol;
    compiled.col0 = ops[0].column;
  } else if (ops.size() == 3 &&
             ops[0].kind == TypedDoubleExprOp::Kind::kLoadDoubleCol &&
             ops[1].kind == TypedDoubleExprOp::Kind::kLoadDoubleCol &&
             ops[2].kind == TypedDoubleExprOp::Kind::kMul) {
    compiled.shape = TypedDoubleExprInput::Shape::kMulTwoDoubleCols;
    compiled.col0 = ops[0].column;
    compiled.col1 = ops[1].column;
  } else if (ops.size() == 5 &&
             ops[0].kind == TypedDoubleExprOp::Kind::kLoadDoubleCol &&
             ops[1].kind == TypedDoubleExprOp::Kind::kConstant &&
             ops[2].kind == TypedDoubleExprOp::Kind::kLoadDoubleCol &&
             ops[3].kind == TypedDoubleExprOp::Kind::kSub &&
             ops[4].kind == TypedDoubleExprOp::Kind::kMul) {
    compiled.shape = TypedDoubleExprInput::Shape::kMulConstMinusCol;
    compiled.col0 = ops[0].column;
    compiled.k0 = ops[1].constant;
    compiled.col1 = ops[2].column;
  } else if (ops.size() == 9 &&
             ops[0].kind == TypedDoubleExprOp::Kind::kLoadDoubleCol &&
             ops[1].kind == TypedDoubleExprOp::Kind::kConstant &&
             ops[2].kind == TypedDoubleExprOp::Kind::kLoadDoubleCol &&
             ops[3].kind == TypedDoubleExprOp::Kind::kSub &&
             ops[4].kind == TypedDoubleExprOp::Kind::kMul &&
             ops[5].kind == TypedDoubleExprOp::Kind::kConstant &&
             ops[6].kind == TypedDoubleExprOp::Kind::kLoadDoubleCol &&
             ops[7].kind == TypedDoubleExprOp::Kind::kAdd &&
             ops[8].kind == TypedDoubleExprOp::Kind::kMul) {
    compiled.shape =
        TypedDoubleExprInput::Shape::kMulConstMinusColMulConstPlusCol;
    compiled.col0 = ops[0].column;
    compiled.k0 = ops[1].constant;
    compiled.col1 = ops[2].column;
    compiled.k1 = ops[5].constant;
    compiled.col2 = ops[6].column;
  }
  return compiled;
}

std::optional<TypedCoalesceDoubleInput> TryCompileTypedCoalesceDouble(
    const Expression& expr, const Schema& scan_schema) {
  if (!expr || expr->Type() != TypeTag::kFunctionCallExp) {
    return std::nullopt;
  }
  const auto& fn = expr->AsFunctionCallExpression();
  if ((fn.FuncName() != "coalesce" && fn.FuncName() != "ifnull") ||
      fn.Args().size() != 2) {
    return std::nullopt;
  }
  Value fallback;
  const Expression& alt = fn.Args()[1];
  if (alt && alt->Type() == TypeTag::kConstantValue) {
    fallback = alt->AsConstantValue().GetValue();
  } else if (alt && alt->Type() == TypeTag::kCastExp) {
    const auto& cast = alt->AsCastExpression();
    if (cast.TargetValueType() == ValueType::kDouble && cast.Child() &&
        cast.Child()->Type() == TypeTag::kConstantValue) {
      const Value& cv = cast.Child()->AsConstantValue().GetValue();
      if (!cv.IsNull() && !cv.IsUnsigned()) {
        if (cv.type == ValueType::kDouble) {
          fallback = cv;
        } else if (cv.type == ValueType::kInt64) {
          fallback = Value(static_cast<double>(cv.value.int_value));
        }
      }
    }
  }
  if (fallback.IsNull() || fallback.IsUnsigned() ||
      (fallback.type != ValueType::kDouble &&
       fallback.type != ValueType::kInt64)) {
    return std::nullopt;
  }
  std::optional<TypedDoubleExprInput> inner =
      TryCompileTypedDoubleExpr(fn.Args()[0], scan_schema);
  if (!inner.has_value()) {
    return std::nullopt;
  }
  return TypedCoalesceDoubleInput{.expr = std::move(*inner),
                                  .fallback = std::move(fallback)};
}

namespace {

bool TryBuildTypedIntExprOps(const Expression& expr, const Schema& scan_schema,
                             std::vector<TypedIntExprOp>* ops) {
  if (!expr || ops->size() >= 15) {
    return false;
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    const auto offset =
        LocalColumnOffset(scan_schema, expr->AsColumnValue().GetColumnName());
    if (!offset) {
      return false;
    }
    const Column& col = scan_schema.GetColumn(static_cast<slot_t>(*offset));
    if (col.IsUnsigned() || col.Type() != ValueType::kInt64) {
      return false;
    }
    ops->push_back(TypedIntExprOp{.kind = TypedIntExprOp::Kind::kLoadIntCol,
                                  .column = static_cast<slot_t>(*offset)});
    return true;
  }
  if (expr->Type() == TypeTag::kConstantValue) {
    const Value& val = expr->AsConstantValue().GetValue();
    if (val.IsNull() || val.IsUnsigned() || val.type != ValueType::kInt64) {
      return false;
    }
    ops->push_back(TypedIntExprOp{.kind = TypedIntExprOp::Kind::kConstant,
                                  .constant = val.value.int_value});
    return true;
  }
  if (expr->Type() == TypeTag::kBinaryExp) {
    const BinaryExpression& bin = expr->AsBinaryExpression();
    TypedIntExprOp::Kind kind = TypedIntExprOp::Kind::kConstant;
    if (bin.Op() == BinaryOperation::kAdd) {
      kind = TypedIntExprOp::Kind::kAdd;
    } else if (bin.Op() == BinaryOperation::kSubtract) {
      kind = TypedIntExprOp::Kind::kSub;
    } else if (bin.Op() == BinaryOperation::kMultiply) {
      kind = TypedIntExprOp::Kind::kMul;
    } else {
      return false;
    }
    if (!TryBuildTypedIntExprOps(bin.Left(), scan_schema, ops) ||
        !TryBuildTypedIntExprOps(bin.Right(), scan_schema, ops) ||
        ops->size() >= 16) {
      return false;
    }
    ops->push_back(TypedIntExprOp{.kind = kind});
    return true;
  }
  return false;
}

}  // namespace

std::optional<TypedIntExprInput> TryCompileTypedIntExpr(
    const Expression& expr, const Schema& scan_schema) {
  TypedIntExprInput compiled;
  if (!TryBuildTypedIntExprOps(expr, scan_schema, &compiled.ops) ||
      compiled.ops.empty()) {
    return std::nullopt;
  }
  const auto& ops = compiled.ops;
  if (ops.size() == 1 && ops[0].kind == TypedIntExprOp::Kind::kLoadIntCol) {
    compiled.shape = TypedIntExprInput::Shape::kSingleIntCol;
    compiled.col0 = ops[0].column;
  } else if (ops.size() == 3 &&
             ops[0].kind == TypedIntExprOp::Kind::kLoadIntCol &&
             ops[1].kind == TypedIntExprOp::Kind::kLoadIntCol &&
             ops[2].kind == TypedIntExprOp::Kind::kMul) {
    compiled.shape = TypedIntExprInput::Shape::kMulTwoIntCols;
    compiled.col0 = ops[0].column;
    compiled.col1 = ops[1].column;
  } else if (ops.size() == 5 &&
             ops[0].kind == TypedIntExprOp::Kind::kLoadIntCol &&
             ops[1].kind == TypedIntExprOp::Kind::kLoadIntCol &&
             ops[2].kind == TypedIntExprOp::Kind::kMul &&
             ops[3].kind == TypedIntExprOp::Kind::kLoadIntCol &&
             ops[4].kind == TypedIntExprOp::Kind::kAdd) {
    compiled.shape = TypedIntExprInput::Shape::kMulTwoIntColsPlusCol;
    compiled.col0 = ops[0].column;
    compiled.col1 = ops[1].column;
    compiled.col2 = ops[3].column;
  }
  return compiled;
}

StatusOr<Value> EvaluateTypedIntExprOnRow(const TypedIntExprInput& expr,
                                          const Row& row) {
  std::array<int64_t, 16> stack{};
  size_t sp = 0;
  // Producers cap ops at 16 entries so pushes can never exceed the stack;
  // keep that bound explicit here instead of relying on the upstream
  // compiler invariant.
  if (expr.ops.size() > stack.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "typed INT expression operand stack overflow");
  }
  for (const TypedIntExprOp& op : expr.ops) {
    using Kind = TypedIntExprOp::Kind;
    if ((op.kind == Kind::kAdd || op.kind == Kind::kSub ||
         op.kind == Kind::kMul) &&
        sp < 2) {
      return StatusError(StatusCode::kInvalidArgument,
                         "typed INT expression stack underflow");
    }
    if (op.kind == Kind::kLoadIntCol && op.column >= row.Count()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "typed INT expression column out of bounds");
    }
    switch (op.kind) {
      case TypedIntExprOp::Kind::kLoadIntCol: {
        const Value& v = row[op.column];
        if (v.IsNull()) {
          return Value();
        }
        stack[sp++] = v.value.int_value;
        break;
      }
      case TypedIntExprOp::Kind::kConstant:
        stack[sp++] = op.constant;
        break;
      case TypedIntExprOp::Kind::kAdd: {
        int64_t out = 0;
        if (__builtin_add_overflow(stack[sp - 2], stack[sp - 1], &out)) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow on '+'");
        }
        stack[sp - 2] = out;
        --sp;
        break;
      }
      case TypedIntExprOp::Kind::kSub: {
        int64_t out = 0;
        if (__builtin_sub_overflow(stack[sp - 2], stack[sp - 1], &out)) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow on '-'");
        }
        stack[sp - 2] = out;
        --sp;
        break;
      }
      case TypedIntExprOp::Kind::kMul: {
        int64_t out = 0;
        if (__builtin_mul_overflow(stack[sp - 2], stack[sp - 1], &out)) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow on '*'");
        }
        stack[sp - 2] = out;
        --sp;
        break;
      }
    }
  }
  if (sp != 1) {
    return StatusError(StatusCode::kInvalidArgument,
                       "typed INT expression requires one result");
  }
  return Value(stack[0]);
}

Value EvaluateTypedConditionalOnRow(const TypedConditionalInput& cond,
                                    const Row& row) {
  if (cond.condition.left >= row.Count()) {
    return {};
  }
  const Value& left = row[cond.condition.left];
  bool matched = false;
  if (cond.condition.constant_payload) {
    matched =
        !left.IsNull() && DecideTypedFilterCompare(left, left, cond.condition);
  } else {
    if (cond.condition.right >= row.Count()) {
      return {};
    }
    const Value& right = row[cond.condition.right];
    matched = !left.IsNull() && !right.IsNull() &&
              DecideTypedFilterCompare(left, right, cond.condition);
  }
  if (!matched) {
    if (cond.has_else_constant) {
      return Value(cond.else_int_constant);
    }
    return {};
  }
  if (cond.then_column.has_value()) {
    if (*cond.then_column >= row.Count()) {
      return {};
    }
    return row[*cond.then_column];
  }
  Value v(cond.then_int_constant);
  v.type = cond.result_type;
  return v;
}

Value EvaluateTypedDoubleExprOnRow(const TypedDoubleExprInput& expr,
                                   const Row& row) {
  std::array<double, 16> stack{};
  size_t sp = 0;
  // Producers cap ops at 16 entries so pushes can never exceed the stack;
  // keep that bound explicit here instead of relying on the upstream
  // compiler invariant.
  if (expr.ops.size() > stack.size()) {
    return {};
  }
  for (const TypedDoubleExprOp& op : expr.ops) {
    using Kind = TypedDoubleExprOp::Kind;
    if ((op.kind == Kind::kAdd || op.kind == Kind::kSub ||
         op.kind == Kind::kMul) &&
        sp < 2) {
      return {};
    }
    if ((op.kind == Kind::kLoadDoubleCol ||
         op.kind == Kind::kLoadIntColAsDouble) &&
        op.column >= row.Count()) {
      return {};
    }
    switch (op.kind) {
      case TypedDoubleExprOp::Kind::kLoadDoubleCol: {
        const Value& v = row[op.column];
        if (v.IsNull()) {
          return {};
        }
        if (v.type == ValueType::kDouble) {
          stack[sp++] = v.value.double_value;
        } else if (v.type == ValueType::kInt64) {
          stack[sp++] = v.IsUnsigned()
                            ? static_cast<double>(
                                  static_cast<uint64_t>(v.value.int_value))
                            : static_cast<double>(v.value.int_value);
        } else {
          return {};
        }
        break;
      }
      case TypedDoubleExprOp::Kind::kLoadIntColAsDouble: {
        const Value& v = row[op.column];
        if (v.IsNull()) {
          return {};
        }
        if (v.type == ValueType::kInt64) {
          stack[sp++] = v.IsUnsigned()
                            ? static_cast<double>(
                                  static_cast<uint64_t>(v.value.int_value))
                            : static_cast<double>(v.value.int_value);
        } else if (v.type == ValueType::kDouble) {
          stack[sp++] = v.value.double_value;
        } else {
          return {};
        }
        break;
      }
      case TypedDoubleExprOp::Kind::kConstant:
        stack[sp++] = op.constant;
        break;
      case TypedDoubleExprOp::Kind::kAdd:
        stack[sp - 2] += stack[sp - 1];
        --sp;
        break;
      case TypedDoubleExprOp::Kind::kSub:
        stack[sp - 2] -= stack[sp - 1];
        --sp;
        break;
      case TypedDoubleExprOp::Kind::kMul:
        stack[sp - 2] *= stack[sp - 1];
        --sp;
        break;
    }
  }
  return sp == 1 ? Value(stack[0]) : Value();
}

Value EvaluateTypedCoalesceDoubleOnRow(const TypedCoalesceDoubleInput& coalesce,
                                       const Row& row) {
  Value value = EvaluateTypedDoubleExprOnRow(coalesce.expr, row);
  if (value.IsNull()) {
    return coalesce.fallback;
  }
  return value;
}

ValueType ValueTypeFromTypeTag(TypeTag tag) {
  switch (tag) {
    case TypeTag::kInteger:
    case TypeTag::kBigInt:
      return ValueType::kInt64;
    case TypeTag::kDouble:
      return ValueType::kDouble;
    case TypeTag::kNumeric:
      return ValueType::kNumeric;
    case TypeTag::kVarChar:
      return ValueType::kVarChar;
    case TypeTag::kBytes:
      return ValueType::kBytes;
    case TypeTag::kDate:
      return ValueType::kDate;
    case TypeTag::kArray:
      return ValueType::kArray;
    default:
      return ValueType::kNull;
  }
}

namespace {

std::shared_ptr<const PostAggExpr> BuildPostAggExpr(
    const Expression& expression, const Schema& scan_schema,
    const std::vector<slot_t>& key_offsets,
    const std::vector<const AggregateExpression*>& aggregate_expressions) {
  if (!expression || ContainsQuery(expression) ||
      ContainsParameterSlot(expression)) {
    return nullptr;
  }
  auto result = std::make_shared<PostAggExpr>();
  std::vector<Column> eval_columns;
  const auto add_slot = [&](bool is_key, size_t index,
                            const Column& template_col) -> Expression {
    for (size_t i = 0; i < result->slots.size(); ++i) {
      if (result->slots[i].is_key == is_key &&
          result->slots[i].index == index) {
        return ColumnValueExp(ColumnName("__ta_arg_" + std::to_string(i)));
      }
    }
    const size_t slot_idx = result->slots.size();
    const std::string arg_name = "__ta_arg_" + std::to_string(slot_idx);
    Column col(arg_name, template_col.Type(), Constraint(),
               template_col.Scale());
    col.SetUnsigned(template_col.IsUnsigned());
    col.SetInterval(template_col.IsInterval());
    col.SetIntegerBits(template_col.IntegerBits());
    result->slots.push_back(
        PostAggExpr::Slot{.is_key = is_key, .index = index});
    eval_columns.push_back(std::move(col));
    return ColumnValueExp(ColumnName(arg_name));
  };

  const auto rewrite = [&](const auto& self, const Expression& node,
                           Expression* out) -> bool {
    if (!node) {
      *out = nullptr;
      return true;
    }
    if (node->Type() == TypeTag::kLambdaExp ||
        node->Type() == TypeTag::kWindowFunctionExp ||
        node->Type() == TypeTag::kQueryExp) {
      return false;
    }
    if (node->Type() == TypeTag::kAggregateExp) {
      const auto& agg = node->AsAggregateExpression();
      const auto pos = std::find(aggregate_expressions.begin(),
                                 aggregate_expressions.end(), &agg);
      if (pos == aggregate_expressions.end()) {
        return false;
      }
      const auto agg_idx = static_cast<size_t>(
          std::distance(aggregate_expressions.begin(), pos));
      Type agg_type(TypeTag::kInvalid);
      try {
        agg_type = agg.ResultType(scan_schema);
      } catch (...) {
        return false;
      }
      Column col("", ValueTypeFromTypeTag(agg_type.GetType()));
      if ((agg.GetType() == AggregationType::kMin ||
           agg.GetType() == AggregationType::kMax ||
           agg.GetType() == AggregationType::kSum) &&
          agg.Child() && agg.Child()->Type() == TypeTag::kColumnValue) {
        if (const auto child_off = LocalColumnOffset(
                scan_schema, agg.Child()->AsColumnValue().GetColumnName())) {
          const Column& src = scan_schema.GetColumn(*child_off);
          col.SetUnsigned(src.IsUnsigned());
          col.SetInterval(src.IsInterval());
          col.SetScale(src.Scale());
          col.SetIntegerBits(src.IntegerBits());
        }
      }
      *out = add_slot(false, agg_idx, col);
      return true;
    }
    if (node->Type() == TypeTag::kColumnValue) {
      const ColumnName& col_name = node->AsColumnValue().GetColumnName();
      if (col_name.name == "*") {
        return false;
      }
      const auto offset = LocalColumnOffset(scan_schema, col_name);
      if (!offset) {
        return false;
      }
      const auto key_pos = std::find(key_offsets.begin(), key_offsets.end(),
                                     static_cast<slot_t>(*offset));
      if (key_pos == key_offsets.end()) {
        return false;
      }
      const auto key_idx =
          static_cast<size_t>(std::distance(key_offsets.begin(), key_pos));
      *out = add_slot(true, key_idx, scan_schema.GetColumn(*offset));
      return true;
    }
    const std::vector<Expression> children = ExpressionChildren(node);
    if (children.empty()) {
      *out = node;
      return true;
    }
    std::vector<Expression> rewritten;
    rewritten.reserve(children.size());
    bool changed = false;
    for (const Expression& child : children) {
      Expression out_child;
      if (!self(self, child, &out_child)) {
        return false;
      }
      if (out_child.get() != child.get()) {
        changed = true;
      }
      rewritten.push_back(std::move(out_child));
    }
    *out = changed ? WithExpressionChildren(node, rewritten) : node;
    return *out != nullptr;
  };

  if (!rewrite(rewrite, expression, &result->expr) || result->slots.empty()) {
    return nullptr;
  }
  result->eval_schema = Schema("", std::move(eval_columns));
  if (BytecodeEnabled()) {
    result->program = BytecodeCompiler::CompileRowCached(
        result->expr, result->eval_schema, BytecodeCompiler::Context::kValue);
  }
  return result;
}

}  // namespace

TypedAggregationPlan PlanTypedAggregation(
    const SelectStatement& stmt, const Expression& having_expr,
    const Schema& scan_schema,
    const std::vector<const AggregateExpression*>& aggregate_expressions,
    const std::vector<Expression>& scan_predicates,
    bool allow_composite_select) {
  TypedAggregationPlan plan;
  if (!BytecodeEnabled()) {
    return plan;
  }
  // Operational escape hatch: TINYLAMB_DISABLE_TYPED_AGG=1 routes every
  // statement back through the generic stream-aggregation loop.
  const bool typed_agg_disabled =
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_TYPED_AGG") != nullptr;
  if (typed_agg_disabled) {
    return plan;
  }
  if (stmt.Distinct()) {
    return plan;
  }
  // A deterministic integer expression adds no grouping information when
  // every input column is already a plain key. Keep its checked evaluation
  // for every group so removing it from the hash key cannot erase errors.
  std::vector<Expression> dependent_keys;
  dependent_keys.reserve(stmt.GroupBy().size());
  for (const Expression& key : stmt.GroupBy()) {
    if (key && key->Type() == TypeTag::kConstantValue &&
        !ContainsParameterSlot(key)) {
      continue;
    }
    if (!key || key->Type() != TypeTag::kColumnValue) {
      dependent_keys.push_back(key);
      continue;
    }
    const auto offset =
        LocalColumnOffset(scan_schema, key->AsColumnValue().GetColumnName());
    if (!offset) {
      return plan;
    }
    const Column& key_col = scan_schema.GetColumn(*offset);
    if (CollationOf(key_col.GetCollation()) == Collation::kCaseInsensitive ||
        key_col.IsInterval()) {
      return plan;
    }
    plan.key_offsets.push_back(static_cast<slot_t>(*offset));
  }
  std::vector<std::string> dependent_identities;
  dependent_identities.reserve(dependent_keys.size());
  if (!dependent_keys.empty()) {
    // HAVING reclamation can discard partial groups during the scan. Keep
    // that shape on the ordinary evaluator until it also validates keys.
    if (having_expr || plan.key_offsets.empty()) {
      return plan;
    }
    std::vector<Column> key_columns;
    key_columns.reserve(plan.key_offsets.size());
    for (const auto offset : plan.key_offsets) {
      const auto& column = scan_schema.GetColumn(offset);
      if (column.Type() != ValueType::kInt64 || column.IsUnsigned()) {
        return plan;
      }
      key_columns.push_back(column);
    }
    const Schema key_schema("", std::move(key_columns));
    for (const auto& key : dependent_keys) {
      if (!key || ContainsParameterSlot(key)) {
        return plan;
      }
      auto input = TryCompileTypedIntExpr(key, key_schema);
      if (!input) {
        return plan;
      }
      auto program = BytecodeCompiler::CompileRowCached(key, key_schema);
      auto identity = ScalarExpressionCacheKey({key}, scan_schema);
      if (!program || !identity) {
        return plan;
      }
      plan.dependent_key_programs.push_back(std::move(*program));
      plan.dependent_key_inputs.push_back(std::move(*input));
      dependent_identities.push_back(std::move(*identity));
    }
  }
  // WHERE: every conjunct must compile to context-free bytecode.
  const bool filter_peek_disabled =
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_AGG_FILTER_PEEK") !=
      nullptr;
  // A/B hatch: TINYLAMB_DISABLE_TYPED_CONST_PEEK=1 keeps col-vs-constant
  // conjuncts in the bytecode programs (col-vs-col peeling stays on).
  const bool const_peek_disabled =
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_TYPED_CONST_PEEK") !=
      nullptr;
  // Only a PREFIX of the conjunct list may peel to positional compares: the
  // typed path evaluates conjuncts in order and a raising program aborts the
  // aggregate, so reordering a peel past a raising conjunct could silently
  // swallow its error.
  bool peel_allowed = !filter_peek_disabled;
  bool seen_non_null_program = false;
  for (const Expression& predicate : scan_predicates) {
    if (!predicate) {
      continue;
    }
    if (ContainsQuery(predicate)) {
      return plan;
    }
    if (!ContainsVolatileCall(predicate) && !ContainsParameterSlot(predicate) &&
        predicate->TouchedColumns().empty()) {
      auto folded = predicate->TryEvaluate(Row(), Schema());
      if (folded.HasValue() && !folded.Value().IsNull() &&
          folded.Value().Truthy()) {
        // Drop tautological WHERE conjuncts such as `1 = 1` or `TRUE`.
        continue;
      }
    }
    bool peeled = false;
    if (peel_allowed && !const_peek_disabled &&
        predicate->Type() == TypeTag::kInExp) {
      // Constant IN-list peel (`col IN ('RAIL', 'SHIP', ...)`): plain
      // same-type constants only, so the per-row decision is a short linear
      // scan with no dispatch.  NULL cells and no-match both reject the row,
      // which is what the SQL semantics demand in a WHERE conjunct.
      const InExpression& membership = predicate->AsInExpression();
      if (!membership.list_.empty() && membership.list_.size() <= 64 &&
          membership.child_->Type() == TypeTag::kColumnValue) {
        const auto offset = LocalColumnOffset(
            scan_schema, membership.child_->AsColumnValue().GetColumnName());
        if (offset) {
          const Column& column_object =
              scan_schema.GetColumn(static_cast<slot_t>(*offset));
          const ValueType column_type = column_object.Type();
          TypedInListCompare compiled;
          compiled.column = static_cast<slot_t>(*offset);
          bool all_plain = !column_object.IsUnsigned();
          if (column_type == ValueType::kVarChar) {
            compiled.is_string = true;
          } else if (column_type == ValueType::kDouble) {
            compiled.is_double = true;
          } else if (column_type != ValueType::kInt64 &&
                     column_type != ValueType::kDate) {
            all_plain = false;
          }
          for (const Expression& item : membership.list_) {
            if (!all_plain || !item) {
              all_plain = false;
              break;
            }
            // A negative literal is represented by unary minus. Fold other
            // closed, deterministic constants too, but defer errors and all
            // row-, parameter- or query-dependent expressions to the normal
            // IN evaluator, which retains short-circuit semantics.
            if (ContainsVolatileCall(item) || ContainsParameterSlot(item) ||
                ContainsQuery(item) || !item->TouchedColumns().empty()) {
              all_plain = false;
              break;
            }
            auto folded = item->TryEvaluate(Row(), Schema());
            if (!folded.HasValue()) {
              all_plain = false;
              break;
            }
            const Value& item_value = folded.Value();
            if (item_value.IsNull() || item_value.IsUnsigned() ||
                (!compiled.is_string && item_value.type != column_type)) {
              all_plain = false;
              break;
            }
            if (compiled.is_string) {
              if (item_value.type != ValueType::kVarChar ||
                  item_value.IsCaseInsensitive() ||
                  !PlainStringComparable(item_value.value.varchar_value)) {
                all_plain = false;
                break;
              }
              compiled.strings.emplace_back(item_value.value.varchar_value);
            } else if (compiled.is_double) {
              compiled.double_values.push_back(item_value.value.double_value);
            } else {
              compiled.int_values.push_back(item_value.value.int_value);
            }
          }
          if (all_plain) {
            plan.inlist_compares.push_back(std::move(compiled));
            peeled = true;
          }
        }
      } else if (!membership.list_.empty() && membership.list_.size() <= 64) {
        const CompiledScanFilter cf =
            CompileScanFilter({predicate}, scan_schema);
        if (cf.prefix_in.size() == 1 && cf.residual.empty() &&
            !cf.prefix_in[0].prefixes.empty()) {
          TypedInListCompare compiled;
          compiled.column = cf.prefix_in[0].column;
          compiled.is_string = true;
          compiled.prefix_len = cf.prefix_in[0].prefixes[0].size();
          compiled.strings = cf.prefix_in[0].prefixes;
          plan.inlist_compares.push_back(std::move(compiled));
          peeled = true;
        }
      }
    }
    if (peel_allowed && !peeled) {
      auto compare = TryCompileTypedFilterCompare(predicate, scan_schema,
                                                  !const_peek_disabled);
      if (compare) {
        plan.filter_compares.push_back(std::move(*compare));
        peeled = true;
      }
    }
    if (!peeled && peel_allowed && !const_peek_disabled &&
        predicate->Type() == TypeTag::kBinaryExp &&
        predicate->AsBinaryExpression().Op() == BinaryOperation::kOr) {
      const auto branches = SplitDisjuncts(predicate);
      std::vector<std::vector<TypedFilterCompare>> disjunction;
      bool supported = branches.size() <= 16;
      for (const auto& branch : branches) {
        if (!supported) {
          break;
        }
        std::vector<TypedFilterCompare> conjunction;
        for (const auto& term : SplitConjuncts(branch)) {
          auto compare = TryCompileTypedFilterCompare(term, scan_schema, true);
          if (!compare) {
            supported = false;
            break;
          }
          conjunction.push_back(std::move(*compare));
        }
        disjunction.push_back(std::move(conjunction));
      }
      if (supported) {
        plan.filter_disjunctions.push_back(std::move(disjunction));
        peeled = true;
      }
    }
    if (!peeled) {
      bool compiled_as_null_filter = false;
      if (peel_allowed && !const_peek_disabled) {
        Expression inner = predicate;
        bool negated = false;
        while (inner && inner->Type() == TypeTag::kUnaryExp &&
               inner->AsUnaryExpression().Op() == UnaryOperation::kNot) {
          negated = !negated;
          inner = inner->AsUnaryExpression().Child();
        }
        if (inner && inner->Type() == TypeTag::kUnaryExp) {
          const auto& unary = inner->AsUnaryExpression();
          if ((unary.Op() == UnaryOperation::kIsNull ||
               unary.Op() == UnaryOperation::kIsNotNull) &&
              unary.Child() && unary.Child()->Type() == TypeTag::kColumnValue) {
            const auto offset = LocalColumnOffset(
                scan_schema, unary.Child()->AsColumnValue().GetColumnName());
            if (offset) {
              plan.null_filters.push_back(
                  {.column = static_cast<slot_t>(*offset),
                   .is_null =
                       (unary.Op() == UnaryOperation::kIsNull) != negated});
              compiled_as_null_filter = true;
            }
          }
        }
      }
      if (!compiled_as_null_filter) {
        peel_allowed = false;
        seen_non_null_program = true;
      }
      std::optional<BytecodeProgram> compiled =
          BytecodeCompiler::CompileRowCached(
              predicate, scan_schema, BytecodeCompiler::Context::kFilter);
      if (!compiled.has_value() || compiled->ResultType() == ValueType::kNull) {
        return plan;
      }
      plan.filter_programs.push_back(std::move(*compiled));
    }
  }
  plan.only_null_filter_programs =
      !plan.null_filters.empty() && !seen_non_null_program;
  // Aggregates: exactly the accumulator kinds whose partial states merge.
  for (const AggregateExpression* aggregate : aggregate_expressions) {
    const AggregationType type = aggregate->GetType();
    if (type != AggregationType::kCount && type != AggregationType::kSum &&
        type != AggregationType::kAvg && type != AggregationType::kMin &&
        type != AggregationType::kMax) {
      return plan;
    }
    if (aggregate->NeedsGroupContext() || aggregate->WhereFilter() ||
        aggregate->Having() != AggregateHavingModifier::kNone ||
        aggregate->HavingCondition() || !aggregate->InnerOrderBy().empty() ||
        aggregate->SecondaryArg() || !aggregate->TrailingArgs().empty()) {
      return plan;
    }
    if (aggregate->Distinct() && type != AggregationType::kCount) {
      return plan;
    }
    TypedAggregateInput input;
    input.aggregate = aggregate;
    if (!aggregate->Child() || IsCountStar(*aggregate)) {
      plan.aggregates.push_back(std::move(input));
      continue;
    }
    Expression child = aggregate->Child();
    if (type == AggregationType::kAvg && !aggregate->Distinct() &&
        child->Type() == TypeTag::kCastExp) {
      const auto& cast = child->AsCastExpression();
      // AVG already promotes each integer input to DOUBLE. Byte lengths
      // have the same signed integer domain on every row, including NULL.
      if (cast.TargetValueType() == ValueType::kDouble &&
          cast.Child()->Type() == TypeTag::kFunctionCallExp) {
        const auto& function = cast.Child()->AsFunctionCallExpression();
        if ((function.FuncName() == "byte_length" ||
             function.FuncName() == "octet_length" ||
             function.FuncName() == "length") &&
            function.Args().size() == 1) {
          child = cast.Child();
        }
      }
      if (cast.TargetValueType() == ValueType::kDouble &&
          cast.Child()->Type() == TypeTag::kColumnValue) {
        const auto offset = LocalColumnOffset(
            scan_schema, cast.Child()->AsColumnValue().GetColumnName());
        if (offset) {
          const auto& column =
              scan_schema.GetColumn(static_cast<size_t>(*offset));
          if (!column.IsUnsigned() && (column.Type() == ValueType::kInt64 ||
                                       column.Type() == ValueType::kDouble)) {
            child = cast.Child();
          }
        }
      }
    }
    if (child->Type() == TypeTag::kColumnValue) {
      const auto offset = LocalColumnOffset(
          scan_schema, child->AsColumnValue().GetColumnName());
      if (!offset) {
        return plan;
      }
      input.column = static_cast<slot_t>(*offset);
    } else if (std::optional<TypedConditionalInput> cond =
                   TryCompileTypedConditionalInput(child, scan_schema);
               cond.has_value()) {
      input.conditional = std::move(*cond);
    } else if (!aggregate->Distinct() &&
               (type == AggregationType::kSum ||
                type == AggregationType::kAvg) &&
               [&]() {
                 std::optional<TypedDoubleExprInput> dbl =
                     TryCompileTypedDoubleExpr(child, scan_schema);
                 if (dbl.has_value()) {
                   input.double_expr = std::move(*dbl);
                   return true;
                 }
                 std::optional<TypedIntExprInput> iexpr =
                     TryCompileTypedIntExpr(child, scan_schema);
                 if (iexpr.has_value()) {
                   input.int_expr = std::move(*iexpr);
                   return true;
                 }
                 return false;
               }()) {
      // Handled inline as TypedDoubleExprInput or TypedIntExprInput.
    } else {
      if (ContainsQuery(child)) {
        return plan;
      }
      std::optional<BytecodeProgram> compiled =
          BytecodeCompiler::CompileRowCached(child, scan_schema,
                                             BytecodeCompiler::Context::kValue);
      const bool dynamic_coalesce =
          child->Type() == TypeTag::kFunctionCallExp &&
          (child->AsFunctionCallExpression().FuncName() == "coalesce" ||
           child->AsFunctionCallExpression().FuncName() == "ifnull");
      if (!compiled.has_value() ||
          (compiled->ResultType() == ValueType::kNull && !dynamic_coalesce)) {
        return plan;
      }
      // A SUM/AVG over a computed child must not land in the unsigned
      // inference path: only exact int64/double results qualify.
      if ((type == AggregationType::kSum || type == AggregationType::kAvg) &&
          compiled->ResultType() != ValueType::kInt64 &&
          compiled->ResultType() != ValueType::kDouble &&
          (!dynamic_coalesce || compiled->ResultType() != ValueType::kNull)) {
        return plan;
      }
      input.child = std::move(*compiled);
      if (type == AggregationType::kSum || type == AggregationType::kAvg) {
        input.coalesce_double =
            TryCompileTypedCoalesceDouble(child, scan_schema);
      }
    }
    plan.aggregates.push_back(std::move(input));
  }
  // Slim-state classification: COUNT/SUM/AVG over signed INT64 or DOUBLE
  // inputs keep a packed count+total pair per group instead of the generic
  // ~300-byte accumulator.  One kNone anywhere keeps the whole plan on the
  // chunked-accumulator layout (MIN/MAX need the extreme Value, DISTINCT
  // needs the set, UINT64 needs the unsigned domain — none are slim).
  const bool slim_disabled =
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_SLIM_AGG") != nullptr;
  plan.slim_kinds.reserve(plan.aggregates.size());
  bool all_slim = !plan.aggregates.empty() && !slim_disabled;
  for (const TypedAggregateInput& input : plan.aggregates) {
    const AggregateExpression* aggregate = input.aggregate;
    const AggregationType type = aggregate->GetType();
    SlimAggKind kind = SlimAggKind::kNone;
    const bool distinct_free = !aggregate->Distinct();
    if (distinct_free && type == AggregationType::kCount) {
      kind = SlimAggKind::kCount;
    } else if (distinct_free && (type == AggregationType::kSum ||
                                 type == AggregationType::kAvg)) {
      ValueType input_type = ValueType::kNull;
      if (input.column.has_value()) {
        const Column& column =
            scan_schema.GetColumn(static_cast<slot_t>(*input.column));
        if (!column.IsUnsigned()) {
          input_type = column.Type();
        }
      } else if (input.conditional.has_value()) {
        input_type = input.conditional->result_type;
      } else if (input.double_expr.has_value()) {
        input_type = ValueType::kDouble;
      } else if (input.int_expr.has_value()) {
        input_type = ValueType::kInt64;
      } else if (input.child.has_value()) {
        input_type = input.child->ResultType();
      }
      if (type == AggregationType::kAvg) {
        if (input_type == ValueType::kInt64 ||
            input_type == ValueType::kDouble) {
          kind = SlimAggKind::kAvgDouble;
        }
      } else if (input_type == ValueType::kInt64) {
        kind = SlimAggKind::kSumInt64;
      } else if (input_type == ValueType::kDouble) {
        kind = SlimAggKind::kSumDouble;
      }
    } else if (!distinct_free && type == AggregationType::kCount) {
      // COUNT(DISTINCT ...) over a numeric/DATE input keeps the inline-slot
      // slim layout. The slim accumulator uses 8 inline slots for all
      // distinct kinds; the generic one uses 8 for INT64 and 4 for DOUBLE
      // (kInlineDistinctValueCapacity), so the thresholds differ for DOUBLE.
      ValueType input_type = ValueType::kNull;
      if (input.column.has_value()) {
        const Column& column =
            scan_schema.GetColumn(static_cast<slot_t>(*input.column));
        // The slim distinct set keys on the raw int64 bit pattern and cannot
        // distinguish signed -1 from unsigned UINT64_MAX. Leave unsigned
        // columns on the generic accumulator (same guard as MIN/MAX below).
        if (!column.IsUnsigned()) {
          input_type = column.Type();
        }
      } else if (input.conditional.has_value()) {
        input_type = input.conditional->result_type;
      } else if (input.child.has_value()) {
        input_type = input.child->ResultType();
      }
      if (input_type == ValueType::kInt64 || input_type == ValueType::kDate) {
        kind = SlimAggKind::kCountDistinctInt64;
      } else if (input_type == ValueType::kDouble) {
        kind = SlimAggKind::kCountDistinctDouble;
      }
    } else if (distinct_free && (type == AggregationType::kMin ||
                                 type == AggregationType::kMax)) {
      ValueType input_type = ValueType::kNull;
      if (input.column.has_value()) {
        const Column& column =
            scan_schema.GetColumn(static_cast<slot_t>(*input.column));
        if (!column.IsUnsigned()) {
          input_type = column.Type();
        }
      } else if (input.conditional.has_value() &&
                 input.conditional->then_column.has_value() &&
                 !input.conditional->has_else_constant) {
        const Column& column = scan_schema.GetColumn(
            static_cast<slot_t>(*input.conditional->then_column));
        if (!column.IsUnsigned() &&
            column.Type() == input.conditional->result_type) {
          input_type = column.Type();
        }
      } else if (input.double_expr.has_value()) {
        input_type = ValueType::kDouble;
      } else if (input.int_expr.has_value()) {
        input_type = ValueType::kInt64;
      }
      const bool is_min = type == AggregationType::kMin;
      if (input_type == ValueType::kInt64) {
        kind = is_min ? SlimAggKind::kMinInt64 : SlimAggKind::kMaxInt64;
      } else if (input_type == ValueType::kDate) {
        kind = is_min ? SlimAggKind::kMinDate : SlimAggKind::kMaxDate;
      } else if (input_type == ValueType::kDouble) {
        kind = is_min ? SlimAggKind::kMinDouble : SlimAggKind::kMaxDouble;
      }
    }
    plan.slim_kinds.push_back(kind);
    all_slim = all_slim && kind != SlimAggKind::kNone;
  }
  plan.slim = all_slim;
  // Classifies one output expression as a group-key column or a top-level
  // aggregate; `alias` names the select item it came from for ORDER BY
  // alias resolution (empty for direct select items).
  const auto classify = [&](const Expression& original, std::string_view alias,
                            TypedEmitItem* item,
                            bool allow_composite = false) -> bool {
    if (!original) {
      return false;
    }
    Expression expression = original;
    if ((original->Type() == TypeTag::kBinaryExp ||
         original->Type() == TypeTag::kUnaryExp ||
         original->Type() == TypeTag::kCaseExp) &&
        !ContainsParameterSlot(original) && !ContainsAggregate(original)) {
      // GROUPING SETS expansion creates constant arithmetic and CASE guards
      // after the SQL rewrite pass. Fold only those constant rules here so
      // their output can still use compact group-key/constant emission.
      static const ExpressionRuleSet constant_rules = [] {
        ExpressionRuleSet rules;
        for (const auto& rule : ExpressionRuleSet::Default().Rules()) {
          if (rule.Name() == "fold_binary" || rule.Name() == "fold_unary" ||
              rule.Name() == "simplify_case") {
            rules.Add(rule);
          }
        }
        return rules;
      }();
      auto simplified = ExpressionRewriter(constant_rules).TryRewrite(original);
      if (!simplified.HasValue()) {
        return false;
      }
      expression = simplified.MoveValue();
    }
    if (expression->Type() == TypeTag::kConstantValue &&
        !ContainsParameterSlot(expression)) {
      item->constant = expression->AsConstantValue().GetValue();
      return true;
    }
    if (!alias.empty() && expression->Type() == TypeTag::kAggregateExp) {
      const auto pos =
          std::find(aggregate_expressions.begin(), aggregate_expressions.end(),
                    &expression->AsAggregateExpression());
      if (pos != aggregate_expressions.end()) {
        *item = TypedEmitItem{.is_key = false,
                              .index = static_cast<size_t>(std::distance(
                                  aggregate_expressions.begin(), pos))};
        return true;
      }
      return false;
    }
    if (expression->Type() == TypeTag::kColumnValue &&
        expression->AsColumnValue().GetColumnName().name != "*") {
      const auto offset = LocalColumnOffset(
          scan_schema, expression->AsColumnValue().GetColumnName());
      if (offset) {
        const auto key_pos =
            std::find(plan.key_offsets.begin(), plan.key_offsets.end(),
                      static_cast<slot_t>(*offset));
        if (key_pos != plan.key_offsets.end()) {
          *item = TypedEmitItem{.is_key = true,
                                .index = static_cast<size_t>(std::distance(
                                    plan.key_offsets.begin(), key_pos))};
          return true;
        }
      }
    }
    if (expression->Type() == TypeTag::kAggregateExp) {
      const auto pos =
          std::find(aggregate_expressions.begin(), aggregate_expressions.end(),
                    &expression->AsAggregateExpression());
      if (pos != aggregate_expressions.end()) {
        *item = TypedEmitItem{.is_key = false,
                              .index = static_cast<size_t>(std::distance(
                                  aggregate_expressions.begin(), pos))};
        return true;
      }
    }
    if (!dependent_identities.empty()) {
      const auto identity = ScalarExpressionCacheKey({expression}, scan_schema);
      if (identity) {
        const auto found = std::ranges::find(dependent_identities, *identity);
        if (found != dependent_identities.end()) {
          item->dependent_key = static_cast<size_t>(
              std::distance(dependent_identities.begin(), found));
          return true;
        }
      }
    }
    if (allow_composite && ContainsAggregate(expression)) {
      if (auto post_agg =
              BuildPostAggExpr(expression, scan_schema, plan.key_offsets,
                               aggregate_expressions)) {
        item->post_agg = std::move(post_agg);
        return true;
      }
    }
    return false;
  };
  for (const NamedExpression& item : stmt.SelectList()) {
    TypedEmitItem emit_item;
    if (!classify(item.expression, "", &emit_item, allow_composite_select)) {
      return plan;
    }
    plan.emit_items.push_back(std::move(emit_item));
  }
  for (const auto& term : stmt.OrderBy()) {
    TypedEmitItem order_item;
    if (term.expression && term.expression->Type() == TypeTag::kColumnValue &&
        term.expression->AsColumnValue().GetColumnName().schema.empty()) {
      // ORDER BY terms may reference select-list aliases.
      const ColumnName& name = term.expression->AsColumnValue().GetColumnName();
      bool matched = false;
      for (const auto& item : stmt.SelectList()) {
        if (item.name.size() != name.name.size() ||
            !std::equal(
                item.name.begin(), item.name.end(), name.name.begin(),
                [](char left, char right) {
                  return std::tolower(static_cast<unsigned char>(left)) ==
                         std::tolower(static_cast<unsigned char>(right));
                })) {
          continue;
        }
        if (!classify(item.expression, item.name, &order_item)) {
          return plan;
        }
        matched = true;
        break;
      }
      if (matched) {
        plan.order_items.push_back(order_item);
        plan.order_ascending.push_back(term.ascending);
        plan.order_nulls_first.push_back(
            term.nulls_first.value_or(term.ascending));
        continue;
      }
    }
    if (!classify(term.expression, "", &order_item)) {
      return plan;
    }
    plan.order_items.push_back(order_item);
    plan.order_ascending.push_back(term.ascending);
    plan.order_nulls_first.push_back(term.nulls_first.value_or(term.ascending));
  }
  if (having_expr) {
    if (ContainsQuery(having_expr) ||
        !HavingReferencesOnlyKeysAndAggregates(having_expr, scan_schema,
                                               plan.key_offsets)) {
      return plan;
    }
  }
  plan.eligible = true;
  return plan;
}

namespace {

BinaryOperation FlipHavingCompare(BinaryOperation operation) {
  switch (operation) {
    case BinaryOperation::kLessThan:
      return BinaryOperation::kGreaterThan;
    case BinaryOperation::kLessThanEquals:
      return BinaryOperation::kGreaterThanEquals;
    case BinaryOperation::kGreaterThan:
      return BinaryOperation::kLessThan;
    case BinaryOperation::kGreaterThanEquals:
      return BinaryOperation::kLessThanEquals;
    default:
      return operation;
  }
}

}  // namespace

std::optional<PositionalHaving> TryCompilePositionalHaving(
    const Expression& having,
    const std::vector<TypedAggregateInput>& aggregates) {
  if (!having) {
    return std::nullopt;
  }
  const bool is_binary = having->Type() == TypeTag::kBinaryExp;
  if (!is_binary) {
    // Bare `HAVING AGG`: truthy test on the finished value.
    if (having->Type() != TypeTag::kAggregateExp) {
      return std::nullopt;
    }
    const AggregateExpression* aggregate = &having->AsAggregateExpression();
    for (size_t i = 0; i < aggregates.size(); ++i) {
      if (aggregates[i].aggregate == aggregate) {
        PositionalHaving compiled;
        compiled.agg_index = i;
        compiled.has_constant = false;
        return compiled;
      }
    }
    return std::nullopt;
  }
  const BinaryExpression& binary = having->AsBinaryExpression();
  if (!IsComparison(binary.Op())) {
    return std::nullopt;
  }
  const Expression lhs = binary.Left();
  const Expression rhs = binary.Right();
  const auto find_agg = [&](const Expression& expr) -> std::optional<size_t> {
    if (!expr || expr->Type() != TypeTag::kAggregateExp) {
      return std::nullopt;
    }
    const AggregateExpression* agg = &expr->AsAggregateExpression();
    for (size_t i = 0; i < aggregates.size(); ++i) {
      if (aggregates[i].aggregate == agg) {
        return i;
      }
    }
    return std::nullopt;
  };
  const std::optional<size_t> lhs_agg = find_agg(lhs);
  const std::optional<size_t> rhs_agg = find_agg(rhs);
  if (lhs_agg.has_value() && rhs_agg.has_value()) {
    PositionalHaving compiled;
    compiled.agg_index = *lhs_agg;
    compiled.op = binary.Op();
    compiled.has_constant = false;
    compiled.rhs_is_agg = true;
    compiled.rhs_agg_index = *rhs_agg;
    return compiled;
  }
  if (!lhs_agg.has_value() && !rhs_agg.has_value()) {
    return std::nullopt;
  }
  const bool agg_on_right = rhs_agg.has_value();
  const Expression& other = agg_on_right ? lhs : rhs;
  if (!other) {
    return std::nullopt;
  }
  Value const_val;
  if (other->Type() == TypeTag::kConstantValue) {
    const_val = other->AsConstantValue().GetValue();
  } else if (!ContainsVolatileCall(other) && !ContainsParameterSlot(other) &&
             !ContainsQuery(other) && !ContainsAggregate(other) &&
             other->TouchedColumns().empty()) {
    StatusOr<Value> eval_or = other->TryEvaluate(Row(), Schema());
    if (!eval_or.HasValue()) {
      return std::nullopt;
    }
    const_val = eval_or.MoveValue();
  } else {
    return std::nullopt;
  }
  PositionalHaving compiled;
  compiled.agg_index = agg_on_right ? *rhs_agg : *lhs_agg;
  compiled.op = agg_on_right ? FlipHavingCompare(binary.Op()) : binary.Op();
  compiled.constant = std::move(const_val);
  compiled.has_constant = true;
  return compiled;
}

bool TryCompilePositionalHavingConjuncts(
    const Expression& having,
    const std::vector<TypedAggregateInput>& aggregates,
    std::vector<PositionalHaving>* out) {
  if (!having) {
    return false;
  }
  if (having->Type() == TypeTag::kBinaryExp &&
      having->AsBinaryExpression().Op() == BinaryOperation::kAnd) {
    const BinaryExpression& bin = having->AsBinaryExpression();
    return TryCompilePositionalHavingConjuncts(bin.Left(), aggregates, out) &&
           TryCompilePositionalHavingConjuncts(bin.Right(), aggregates, out);
  }
  std::optional<PositionalHaving> single =
      TryCompilePositionalHaving(having, aggregates);
  if (!single.has_value()) {
    return false;
  }
  out->push_back(std::move(*single));
  return true;
}

// Statement-level classification for fusing the final join with this
// statement's grouping (see GroupedJoinFusionSpec).  Schema-dependent checks
// (bytecode compilability against the joined schema) run at the join step in
// BuildInput; this pass only decides whether the statement shape qualifies.
std::optional<ExactIntegerGroupingSets> PlanExactIntegerGroupingSets(
    const std::vector<const SelectStatement*>& sets) {
  const bool disabled =
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_EXACT_ROLLUP") != nullptr;
  if (disabled || sets.size() < 3 || sets.size() > 32 ||
      sets.front() == nullptr) {
    return std::nullopt;
  }
  const auto& head = *sets.front();
  if (head.Sources().size() < 2 || head.GroupBy().empty() ||
      head.IsGroupAll() ||
      !std::ranges::all_of(head.GroupBy(),
                           [](const auto& key) {
                             return key && key->Type() == TypeTag::kColumnValue;
                           }) ||
      std::ranges::any_of(sets, [](const auto* set) {
        return set == nullptr || set->Having() || set->Qualify() ||
               set->HasLimit() || set->Offset() != 0 || set->WithTies() ||
               !set->OrderBy().empty() || !set->UnionAll().empty() ||
               !set->WithQueries().empty() || set->Distinct() ||
               set->HasDistinctOn() || HasWindowFunctions(*set) ||
               StatementContainsVolatileFunction(*set);
      })) {
    return std::nullopt;
  }
  const auto input_shape = [](const SelectStatement& part) {
    SelectStatement shape(part);
    shape.SetSelectList({});
    shape.SetGroupBy({});
    shape.SetGroupAll(false);
    shape.SetSetOperationTree(nullptr);
    return std::string(shape.Fingerprint());
  };
  const auto shape = input_shape(head);
  if (std::ranges::any_of(
          sets, [&](const auto* set) { return input_shape(*set) != shape; })) {
    return std::nullopt;
  }
  std::optional<SelectStatement> partial;
  std::vector<SelectStatement> rewritten;
  rewritten.reserve(sets.size());
  struct PartialAggSpec {
    AggregationType type;
    Expression child;
  };
  std::vector<PartialAggSpec> arguments;
  // T4824: cache each argument child's ToString alongside the spec; the
  // match loop used to re-serialize the stored expression on every probe.
  std::vector<std::string> argument_child_strs;
  // Lean proof: lean/TinylambOpt/PredicateAndRelationalLowering.lean
  //   (rollup_sum_homomorphic_arbitrary_expr_sound)
  const auto valid_partial_agg_child = [](const Expression& ch) -> bool {
    if (!ch || ContainsQuery(ch) || ContainsAggregate(ch) ||
        ContainsParameterSlot(ch) || ContainsVolatileCall(ch)) {
      return false;
    }
    const auto has_win = [](auto&& self, const Expression& e) -> bool {
      if (!e) {  // NOLINT(clang-diagnostic-error)
        return false;
      }
      if (e->Type() == TypeTag::kWindowFunctionExp) {
        return true;
      }
      if (e->Type() == TypeTag::kQueryExp) {
        return false;
      }
      return std::ranges::any_of(
          ExpressionChildren(e),
          [&](const Expression& sub) { return self(self, sub); });
    };
    return !has_win(has_win, ch);
  };
  const auto find_or_add_agg =
      [&](const AggregateExpression& aggregate) -> std::optional<size_t> {
    if ((aggregate.GetType() != AggregationType::kAvg &&
         aggregate.GetType() != AggregationType::kSum) ||
        aggregate.Distinct() || aggregate.WhereFilter() ||
        aggregate.Having() != AggregateHavingModifier::kNone ||
        !aggregate.InnerOrderBy().empty() || aggregate.SecondaryArg() ||
        !aggregate.ExtraArgs().empty() || !aggregate.TrailingArgs().empty() ||
        aggregate.NeedsGroupContext() ||
        !valid_partial_agg_child(aggregate.Child())) {
      return std::nullopt;
    }
    const std::string child_str = aggregate.Child()->ToString();
    for (size_t i = 0; i < arguments.size(); ++i) {
      if (arguments[i].type == aggregate.GetType() &&
          argument_child_strs[i] == child_str) {
        return i;
      }
    }
    if (arguments.size() >= 4) {
      return std::nullopt;
    }
    arguments.push_back({aggregate.GetType(), aggregate.Child()});
    argument_child_strs.push_back(child_str);
    return arguments.size() - 1;
  };
  bool head_aggs_ok = true;
  bool any_avg = false;
  std::vector<const AggregateExpression*> head_aggs;
  std::unordered_set<const AggregateExpression*> seen_head_aggs;
  for (const auto& item : head.SelectList()) {
    CollectAggregates(item.expression, &head_aggs, &seen_head_aggs);
  }
  for (const AggregateExpression* agg : head_aggs) {
    if (!find_or_add_agg(*agg).has_value()) {
      head_aggs_ok = false;
      break;
    }
    any_avg = any_avg || agg->GetType() == AggregationType::kAvg;
  }
  const bool allow_float_sums = !any_avg;
  bool eligible = head_aggs_ok && !arguments.empty();
  // T4824: render each head GROUP BY key once for the per-set membership
  // checks below.
  std::vector<std::string> head_group_strs;
  head_group_strs.reserve(head.GroupBy().size());
  for (const auto& fine : head.GroupBy()) {
    head_group_strs.push_back(fine ? fine->ToString() : std::string());
  }
  std::string prefix = "__partial_total";
  while (std::ranges::any_of(head.GroupBy(), [&](const auto& key) {
    return AsciiToLower(key->AsColumnValue().GetColumnName().name)
        .starts_with(prefix);
  })) {
    prefix += '_';
  }
  const auto sum_name = [&](size_t a) {
    return prefix + "_sum_" + std::to_string(a);
  };
  const auto count_name = [&](size_t a) {
    return prefix + "_count_" + std::to_string(a);
  };
  for (const auto* set : sets) {
    if (!eligible) {
      break;
    }
    for (const auto& key : set->GroupBy()) {
      if (set->IsGroupAll()) {
        break;
      }
      // T4824: serialize the incoming key once and compare against the
      // pre-rendered head keys instead of head.GroupBy().size() ToString
      // calls per key.
      const std::string key_str = key ? key->ToString() : std::string();
      eligible = eligible && key &&
                 std::ranges::any_of(head_group_strs,
                                     [&](const std::string& fine_str) {
                                       return fine_str == key_str;
                                     });
    }
    const auto find_agg =
        [&](const AggregateExpression& aggregate) -> std::optional<size_t> {
      if ((aggregate.GetType() != AggregationType::kAvg &&
           aggregate.GetType() != AggregationType::kSum) ||
          aggregate.Distinct() || aggregate.WhereFilter() ||
          aggregate.Having() != AggregateHavingModifier::kNone ||
          !aggregate.InnerOrderBy().empty() || aggregate.SecondaryArg() ||
          !aggregate.ExtraArgs().empty() || !aggregate.TrailingArgs().empty() ||
          aggregate.NeedsGroupContext() ||
          !valid_partial_agg_child(aggregate.Child())) {
        return std::nullopt;
      }
      const std::string child_str = aggregate.Child()->ToString();
      for (size_t i = 0; i < arguments.size(); ++i) {
        if (arguments[i].type == aggregate.GetType() &&
            argument_child_strs[i] == child_str) {
          return i;
        }
      }
      return std::nullopt;
    };
    const std::function<bool(const Expression&, Expression*)> rewrite_expr =
        [&](const Expression& expression, Expression* out) -> bool {
      if (!expression) {
        return false;
      }
      if (expression->Type() == TypeTag::kQueryExp) {
        return false;
      }
      if (expression->Type() == TypeTag::kConstantValue) {
        *out = expression;
        return true;
      }
      if (expression->Type() == TypeTag::kColumnValue) {
        const bool in_group_by =
            !set->IsGroupAll() &&
            std::ranges::any_of(set->GroupBy(), [&](const auto& key) {
              // T4824: both sides are the narrow kColumnValue shape here
              // in practice; compare the qualified names structurally and
              // keep the string fallback for exotic key shapes.
              if (!key) {
                return false;
              }
              if (key->Type() == TypeTag::kColumnValue) {
                return key->AsColumnValue().GetColumnName() ==
                       expression->AsColumnValue().GetColumnName();
              }
              return key->ToString() == expression->ToString();
            });
        if (!in_group_by) {
          return false;
        }
        *out = expression;
        return true;
      }
      if (expression->Type() == TypeTag::kAggregateExp) {
        const auto& aggregate = expression->AsAggregateExpression();
        const auto agg_idx = find_agg(aggregate);
        if (!agg_idx) {
          return false;
        }
        const auto sum = std::make_shared<AggregateExpression>(
            AggregationType::kSum, ColumnValueExp(sum_name(*agg_idx)));
        if (aggregate.GetType() == AggregationType::kSum) {
          *out = sum;
        } else {
          const auto count = std::make_shared<AggregateExpression>(
              AggregationType::kSum, ColumnValueExp(count_name(*agg_idx)));
          const auto denominator =
              FunctionCallExp("nullif", {count, ConstantValueExp(Value(0))});
          const auto numerator = BinaryExpressionExp(
              sum, BinaryOperation::kMultiply, ConstantValueExp(Value(1.0)));
          *out = BinaryExpressionExp(numerator, BinaryOperation::kDivide,
                                     denominator);
        }
        return true;
      }
      std::vector<Expression> children = ExpressionChildren(expression);
      bool changed = false;
      for (Expression& child : children) {
        Expression next_child;
        if (!rewrite_expr(child, &next_child)) {
          return false;
        }
        // T4824: every rewrite arm either returns the SAME shared_ptr when
        // nothing changed (constant / group-key column / unchanged subtree)
        // or a freshly built node, so pointer identity answers "was it
        // rewritten" without serializing both trees.
        if (next_child.get() != child.get()) {
          child = std::move(next_child);
          changed = true;
        }
      }
      *out =
          changed ? WithExpressionChildren(expression, children) : expression;
      return true;
    };
    std::vector<NamedExpression> items;
    items.reserve(set->SelectList().size());
    for (const auto& item : set->SelectList()) {
      Expression rewritten_expr;
      if (!rewrite_expr(item.expression, &rewritten_expr)) {
        eligible = false;
        break;
      }
      items.emplace_back(item.name, std::move(rewritten_expr));
    }
    rewritten.emplace_back(*set);
    rewritten.back().SetSelectList(std::move(items));
  }
  if (eligible) {
    partial.emplace(head);
    std::vector<NamedExpression> items;
    items.reserve(head.GroupBy().size() + (2 * arguments.size()));
    for (size_t k = 0; k < head.GroupBy().size(); ++k) {
      items.emplace_back(prefix + "_key_" + std::to_string(k),
                         head.GroupBy()[k]);
    }
    for (size_t a = 0; a < arguments.size(); ++a) {
      items.emplace_back(sum_name(a),
                         std::make_shared<AggregateExpression>(
                             AggregationType::kSum, arguments[a].child));
      if (arguments[a].type == AggregationType::kAvg) {
        items.emplace_back(count_name(a),
                           std::make_shared<AggregateExpression>(
                               AggregationType::kCount, arguments[a].child));
      }
    }
    partial->SetSelectList(std::move(items));
    if (BuildGroupedJoinFusionSpec(*partial).eligible) {
      return ExactIntegerGroupingSets{.partial = std::move(*partial),
                                      .sets = std::move(rewritten),
                                      .allow_float_sums = allow_float_sums};
    }
  }
  return std::nullopt;
}

bool CanUseExactIntegerGroupingSets(TransactionContext& context,
                                    const SelectStatement& statement) {
  if (statement.UnionAll().size() < 2 || !statement.WithQueries().empty()) {
    return false;
  }
  for (size_t i = 0; i < statement.UnionAll().size(); ++i) {
    const auto match = statement.MatchFor(i);
    if (match.by_name || match.corresponding || !match.columns.empty() ||
        (i < statement.SetOperationKinds().size() &&
         statement.SetOperationKinds()[i] != SetOperationKind::kUnionAll)) {
      return false;
    }
  }
  SelectStatement head(statement);
  head.ClearUnionAll();
  head.SetSetOperationTree(nullptr);
  head.SetOrderBy({});
  head.SetLimit(std::nullopt);
  head.SetOffset(0);
  head.SetWithTies(false);
  std::vector<const SelectStatement*> sets{&head};
  for (const auto& branch : statement.UnionAll()) {
    sets.push_back(branch.get());
  }
  auto plan = PlanExactIntegerGroupingSets(sets);
  if (!plan) {
    return false;
  }
  std::vector<Column> columns;
  for (const auto& source : head.Sources()) {
    if (source.table.empty() || source.query || source.unnest ||
        source.is_lateral || source.sample || source.from_nested_join ||
        !source.using_columns.empty() ||
        (source.join_type != JoinType::kCross &&
         source.join_type != JoinType::kInner)) {
      return false;
    }
    auto table = context.GetTable(source.table);
    if (!table.HasValue()) {
      return false;
    }
    const auto& schema = table.Value()->GetSchema();
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      columns.push_back(schema.GetColumn(i));
      columns.back().Name().schema =
          source.alias.empty() ? source.table : source.alias;
    }
  }
  const Schema schema("", std::move(columns));
  std::vector<const AggregateExpression*> head_aggs;
  std::unordered_set<const AggregateExpression*> seen_head_aggs;
  for (const auto& item : head.SelectList()) {
    CollectAggregates(item.expression, &head_aggs, &seen_head_aggs);
  }
  return !head_aggs.empty() &&
         std::ranges::all_of(
             head_aggs, [&](const AggregateExpression* aggregate) {
               if (aggregate == nullptr || !aggregate->Child()) {
                 return false;
               }
               const Expression& child = aggregate->Child();
               // Exact SUM/AVG partials work for any immutable INT64-valued
               // expression (e.g. TPC-DS Q67's COALESCE(a*b, 0)), not just a
               // bare column -- PlanExactIntegerGroupingSets already accepts
               // that shape via valid_partial_agg_child().
               // Lean proof: lean/TinylambOpt/RollupAndJoinFilterRewrites.lean
               //   (rollup_two_level_state_combine_sound,
               //    rollup_three_level_state_combine_sound),
               //   lean/TinylambOpt/ProposedProofs/GroupingSetsReuse.lean
               //   (sound)
               if (ContainsQuery(child) || ContainsAggregate(child) ||
                   ContainsParameterSlot(child) ||
                   ContainsVolatileCall(child)) {
                 return false;
               }
               if (child->Type() == TypeTag::kColumnValue) {
                 const auto slot = LocalColumnOffset(
                     schema, child->AsColumnValue().GetColumnName());
                 return slot &&
                        schema.GetColumn(*slot).Type() == ValueType::kInt64 &&
                        !schema.GetColumn(*slot).IsUnsigned();
               }
               return child->ResultType(schema).GetType() == TypeTag::kBigInt;
             });
}

GroupedJoinFusionSpec BuildGroupedJoinFusionSpec(
    const SelectStatement& statement) {
  GroupedJoinFusionSpec spec;
  if (::tinylamb::platform::GetEnv("TINYLAMB_FUSION_DEBUG") != nullptr) {
    std::cerr << "[fusion] spec: sources=" << statement.Sources().size()
              << " group_by=" << statement.GroupBy().size()
              << " distinct=" << statement.Distinct()
              << " having=" << (statement.Having() != nullptr)
              << " order=" << statement.OrderBy().size() << "\n";
  }
  const bool disabled = ::tinylamb::platform::GetEnv(
                            "TINYLAMB_DISABLE_GROUPED_JOIN_FUSION") != nullptr;
  const bool debug_fusion =
      ::tinylamb::platform::GetEnv("TINYLAMB_FUSION_DEBUG") != nullptr;
  const auto bail = [&spec, debug_fusion](const char* reason) {
    if (debug_fusion) {
      std::cerr << "[fusion] spec bail: " << reason << "\n";
    }
    return spec;
  };
  if (disabled || statement.Sources().size() < 2 || statement.Distinct() ||
      ContainsQuery(statement.Having()) || HasWindowFunctions(statement) ||
      StatementContainsVolatileFunction(statement)) {
    return bail("shape head");
  }
  const bool grouped =
      !statement.GroupBy().empty() ||
      std::ranges::any_of(statement.SelectList(), [](const NamedExpression& e) {
        return ContainsAggregate(e.expression);
      });
  if (!grouped) {
    return bail("not grouped");
  }
  // GROUP BY must not lean on select-list alias resolution: the fused emit
  // evaluates keys against the joined schema before any projection exists.
  for (const Expression& key : statement.GroupBy()) {
    if (!key || key->Type() != TypeTag::kColumnValue ||
        ContainsAggregate(key)) {
      continue;
    }
    const ColumnName& column = key->AsColumnValue().GetColumnName();
    if (!column.schema.empty()) {
      continue;
    }
    for (const NamedExpression& item : statement.SelectList()) {
      // A select item whose expression IS this same column does not shadow
      // it; only an alias for a different expression does.
      if (!item.name.empty() && IdentifierEquals(item.name, column.name) &&
          (!item.expression ||
           item.expression->Type() != TypeTag::kColumnValue ||
           !IdentifierEquals(
               item.expression->AsColumnValue().GetColumnName().name,
               column.name))) {
        return bail("alias group by");  // keep the materializing path
      }
    }
  }
  const auto matches_group_column = [&](const ColumnName& col) {
    return std::ranges::any_of(statement.GroupBy(), [&](const Expression& key) {
      if (!key || key->Type() != TypeTag::kColumnValue) {
        return false;
      }
      const ColumnName& group_column = key->AsColumnValue().GetColumnName();
      return IdentifierEquals(group_column.name, col.name) &&
             (group_column.schema.empty() || col.schema.empty() ||
              IdentifierEquals(group_column.schema, col.schema));
    });
  };
  const std::function<bool(const Expression&)> has_ungrouped_bare_col =
      [&](const Expression& expr) -> bool {
    if (!expr || expr->Type() == TypeTag::kAggregateExp ||
        expr->Type() == TypeTag::kQueryExp) {
      return false;
    }
    for (const Expression& key : statement.GroupBy()) {
      // The common case is the very same Expression object; avoid building
      // two full ToString() trees per group-expression pair.
      if (key && (key == expr || key->ToString() == expr->ToString())) {
        return false;
      }
    }
    if (expr->Type() == TypeTag::kColumnValue) {
      const ColumnName& col = expr->AsColumnValue().GetColumnName();
      if (col.name.empty() || col.name == "*") {
        return false;
      }
      return !matches_group_column(col);
    }
    return std::ranges::any_of(ExpressionChildren(expr),
                               has_ungrouped_bare_col);
  };
  for (const NamedExpression& item : statement.SelectList()) {
    if (has_ungrouped_bare_col(item.expression)) {
      return bail("ungrouped bare column");
    }
  }
  // Alias-dependent or context-specific HAVING forms keep the ordinary
  // grouped evaluator. Comparisons and arithmetic over aggregate calls and
  // explicit group keys need only the representative and aggregate map.
  const std::function<bool(const Expression&)> simple_having =
      [&](const Expression& expression) {
        if (!expression || expression->Type() == TypeTag::kAggregateExp ||
            expression->Type() == TypeTag::kConstantValue ||
            expression->Type() == TypeTag::kColumnValue) {
          return true;
        }
        if (expression->Type() != TypeTag::kBinaryExp &&
            expression->Type() != TypeTag::kUnaryExp) {
          return false;
        }
        return std::ranges::all_of(ExpressionChildren(expression),
                                   simple_having);
      };
  if (has_ungrouped_bare_col(statement.Having()) ||
      !simple_having(statement.Having())) {
    return bail("having scope");
  }
  std::vector<const AggregateExpression*> aggregates;
  std::unordered_set<const AggregateExpression*> seen;
  for (const NamedExpression& item : statement.SelectList()) {
    CollectAggregates(item.expression, &aggregates, &seen);
  }
  CollectAggregates(statement.Having(), &aggregates, &seen);
  for (const AggregateExpression* aggregate : aggregates) {
    // Only mergeable streaming kinds fuse: the parallel build merges
    // thread-local accumulator states.  COUNT(DISTINCT plain column) merges
    // as an exact set union; DISTINCT on other kinds stays serial.  The
    // child may be an arbitrary expression (Q9's SUM of arithmetic): the
    // join-step gate compiles it against the joined schema and falls back to
    // the materializing join when compilation fails.
    const bool distinct_count = aggregate->Distinct() &&
                                aggregate->GetType() == AggregationType::kCount;
    const bool supported_kind =
        aggregate->GetType() == AggregationType::kCount ||
        aggregate->GetType() == AggregationType::kSum ||
        aggregate->GetType() == AggregationType::kMin ||
        aggregate->GetType() == AggregationType::kMax ||
        aggregate->GetType() == AggregationType::kAvg ||
        aggregate->GetType() == AggregationType::kStddevSamp ||
        aggregate->GetType() == AggregationType::kStddevPop ||
        aggregate->GetType() == AggregationType::kVarSamp ||
        aggregate->GetType() == AggregationType::kVarPop;
    if (!supported_kind || aggregate->WhereFilter() ||
        (!IsCountStar(*aggregate) &&
         (aggregate->Having() != AggregateHavingModifier::kNone ||
          !aggregate->InnerOrderBy().empty() || aggregate->SecondaryArg() ||
          !aggregate->ExtraArgs().empty() || aggregate->NeedsGroupContext() ||
          !aggregate->TrailingArgs().empty() ||
          (aggregate->Distinct() && !distinct_count)))) {
      return bail("aggregate kind");
    }
  }
  // Every ORDER BY term must resolve against the projected output (an
  // ordinal or a select-item alias): the fused path orders after emission.
  spec.output_order = statement.OrderBy();
  for (SelectStatement::OrderByTerm& term : spec.output_order) {
    if (!term.expression) {
      return spec;
    }
    if (term.expression->Type() == TypeTag::kConstantValue) {
      if (term.ordinal_resolved) {
        return spec;
      }
      const Value& value = term.expression->AsConstantValue().GetValue();
      if (value.type == ValueType::kInt64 && !value.IsNull() &&
          value.value.int_value >= 1) {
        continue;
      }
      return spec;
    }
    // Lean proof: lean/TinylambOpt/VectorizedJoinAndPruning.lean
    //   (order_by_projected_expr_ordinal_sound)
    if (term.expression->Type() != TypeTag::kColumnValue) {
      const std::string want = term.expression->ToString();
      size_t hits = 0;
      size_t match_pos = statement.SelectList().size();
      for (size_t pos = 0; pos < statement.SelectList().size(); ++pos) {
        const Expression& item = statement.SelectList()[pos].expression;
        if (item && item->ToString() == want) {
          match_pos = pos;
          ++hits;
        }
      }
      if (hits != 1) {
        return spec;
      }
      term.expression =
          ConstantValueExp(Value(static_cast<int64_t>(match_pos + 1)));
      term.ordinal_resolved = false;
      continue;
    }
    const ColumnName& column = term.expression->AsColumnValue().GetColumnName();
    if (!column.schema.empty()) {
      // A qualified grouping column projected verbatim is reachable by its
      // output ordinal after fusion, even when its output alias differs.
      size_t position = 0;
      for (; position < statement.SelectList().size(); ++position) {
        const Expression& item = statement.SelectList()[position].expression;
        if (item && item->Type() == TypeTag::kColumnValue &&
            item->AsColumnValue().GetColumnName() == column) {
          break;
        }
      }
      if (position == statement.SelectList().size()) {
        return spec;
      }
      term.expression =
          ConstantValueExp(Value(static_cast<int64_t>(position + 1)));
      term.ordinal_resolved = false;
      continue;
    }
    const bool matches_alias = std::ranges::any_of(
        statement.SelectList(), [&](const NamedExpression& item) {
          return !item.name.empty() && IdentifierEquals(item.name, column.name);
        });
    if (!matches_alias) {
      size_t hits = 0;
      size_t match_pos = statement.SelectList().size();
      for (size_t pos = 0; pos < statement.SelectList().size(); ++pos) {
        const NamedExpression& item = statement.SelectList()[pos];
        if (item.expression &&
            item.expression->Type() == TypeTag::kColumnValue &&
            IdentifierEquals(
                item.expression->AsColumnValue().GetColumnName().name,
                column.name)) {
          match_pos = pos;
          ++hits;
        }
      }
      if (hits != 1) {
        return spec;
      }
      term.expression =
          ConstantValueExp(Value(static_cast<int64_t>(match_pos + 1)));
      term.ordinal_resolved = false;
    }
  }
  // GROUP BY () and the grand-total ROLLUP branch carry a synthetic
  // constant key in the IR. Treat that marker as a keyless aggregate so an
  // empty join still emits its single group before HAVING is evaluated.
  if (!statement.IsGroupAll()) {
    spec.group_keys.assign(statement.GroupBy().begin(),
                           statement.GroupBy().end());
  }
  spec.aggregates = std::move(aggregates);
  spec.having = statement.Having();
  spec.count_star.reserve(spec.aggregates.size());
  for (const AggregateExpression* aggregate : spec.aggregates) {
    spec.count_star.push_back(IsCountStar(*aggregate));
  }
  spec.select_items.reserve(statement.SelectList().size());
  spec.select_names.reserve(statement.SelectList().size());
  for (const NamedExpression& item : statement.SelectList()) {
    spec.select_items.push_back(item.expression);
    spec.select_names.push_back(item.name);
  }
  if (!statement.Distinct() && statement.HasLimit() && !statement.WithTies() &&
      statement.Offset() <=
          std::numeric_limits<size_t>::max() - statement.Limit()) {
    spec.topn_limit = statement.Offset() + statement.Limit();
  }
  spec.eligible = true;
  return spec;
}

}  // namespace tinylamb::relational_detail
