/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/scan_filter.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/hash.hpp"
#include "common/literal_like_pattern.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/regex_guard.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/columnar_table.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/window_eval.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/bytecode.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "index/index_scan_iterator.hpp"
#include "query/statement.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/column_name.hpp"
#include "type/date.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {

StatusOr<bool> EvaluateConjunctsTolerant(
    const std::vector<Expression>& conjuncts,
    const std::function<StatusOr<Value>(const Expression&)>& eval) {
  Status first_error{Status::kSuccess};
  for (const Expression& conjunct : conjuncts) {
    if (!conjunct) {
      continue;
    }
    StatusOr<Value> res = eval(conjunct);
    if (!res.HasValue()) {
      if (first_error.ok()) {
        first_error = res.GetStatus();
      }
      continue;
    }
    const Value& value = res.Value();
    if (value.IsNull() || !value.Truthy()) {
      // In SQL, conjunction is commutative: if any conjunct cleanly
      // evaluates to FALSE or NULL, the row is discarded by the WHERE
      // filter. Any error in another conjunct on this row must not abort
      // the query.
      return false;
    }
  }
  if (!first_error.ok()) {
    return first_error;
  }
  return true;
}

namespace {

BinaryOperation FlipCompare(BinaryOperation operation) {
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

bool IsIntLike(const Value& value) {
  return value.type == ValueType::kInt64 || value.type == ValueType::kDate;
}

bool RecordExactEval(StatusOr<Value> cmp, Status* error) {
  if (!cmp.HasValue()) {
    if (error != nullptr && error->ok()) {
      *error = cmp.GetStatus();
    }
    return false;
  }
  return cmp.Value().Truthy();
}

bool IsConstantEvalSafe(const Expression& expr) {
  return expr && !ContainsVolatileCall(expr) && !ContainsParameterSlot(expr) &&
         !ContainsQuery(expr) && expr->TouchedColumns().empty();
}

}  // namespace

void PrefixInPredicate::Finalize() {
  if (prefixes.empty()) {
    return;
  }
  prefix_len = prefixes[0].size();
  if (prefixes.size() <= 8 || prefix_len == 0) {
    return;
  }
  if (prefix_len <= 8) {
    size_t cap = 16;
    while (cap < prefixes.size() * 2) {
      cap <<= 1U;
    }
    packed_table.assign(cap, kEmptySlot);
    packed_mask = cap - 1;
    for (const std::string& p : prefixes) {
      const uint64_t key = PackPrefix(p);
      size_t pos = static_cast<size_t>((key * 0x9e3779b97f4a7c15ULL) >> 32U) &
                   packed_mask;
      while (packed_table[pos] != kEmptySlot && packed_table[pos] != key) {
        pos = (pos + 1) & packed_mask;
      }
      packed_table[pos] = key;
    }
  } else {
    prefix_set.reserve(prefixes.size());
    for (const std::string& p : prefixes) {
      prefix_set.insert(p);
    }
  }
}

bool PrefixInPredicate::Matches(std::string_view text) const noexcept {
  if (text.size() < prefix_len) {
    return false;
  }
  if (!packed_table.empty()) {
    const uint64_t key = PackPrefix(text.substr(0, prefix_len));
    if (key == kEmptySlot) {
      return false;
    }
    size_t pos =
        static_cast<size_t>((key * 0x9e3779b97f4a7c15ULL) >> 32U) & packed_mask;
    while (true) {
      const uint64_t slot = packed_table[pos];
      if (slot == key) {
        return true;
      }
      if (slot == kEmptySlot) {
        return false;
      }
      pos = (pos + 1) & packed_mask;
    }
  }
  if (!prefix_set.empty()) {
    return prefix_set.contains(text.substr(0, prefix_len));
  }
  return std::ranges::any_of(
      prefixes, [text](const std::string& p) { return text.starts_with(p); });
}

bool FastLikeMatch(std::string_view value, std::string_view pattern) {
  return EscapedLikeMatch(value, pattern);
}

bool MatchSimpleCompare(const Row& row, const SimpleComparePredicate& pred,
                        Status* error) {
  if (pred.column_payload) {
    const Value& left = row[pred.column];
    const Value& right = row[pred.right_column];
    if (left.IsNull() || right.IsNull()) {
      return false;
    }
    if (IsIntLike(left) && IsIntLike(right)) {
      if (left.IsUnsigned() || right.IsUnsigned()) {
        return RecordExactEval(TryBinary(pred.op, left, right), error);
      }
      return ComparePositional(pred.op, left.value.int_value,
                               right.value.int_value);
    }
    if (left.type == ValueType::kVarChar && right.type == ValueType::kVarChar) {
      const std::string_view lhs = left.value.varchar_value;
      const std::string_view rhs = right.value.varchar_value;
      if (!left.IsCaseInsensitive() && !right.IsCaseInsensitive() &&
          !left.IsInterval() && !right.IsInterval() &&
          !(LooksLikeTimestampText(lhs) && LooksLikeTimestampText(rhs))) {
        return ComparePositional(pred.op, lhs, rhs);
      }
    }
    // Doubles (NaN unordered semantics) and off-schema cells route through
    // TryBinary.
    return RecordExactEval(TryBinary(pred.op, left, right), error);
  }
  if (pred.column >= row.Count()) {
    if (error != nullptr) {
      *error = StatusError(StatusCode::kInvalidArgument,
                           "scan filter column offset out of range");
    }
    return false;
  }
  const Value& value = row[pred.column];
  if (value.IsNull() || pred.constant.IsNull()) {
    return false;
  }
  if (pred.plain_string_payload && value.type == ValueType::kVarChar) {
    if (value.IsCaseInsensitive() || value.IsInterval()) {
      return RecordExactEval(TryBinary(pred.op, value, pred.constant), error);
    }
    return ComparePositional(pred.op, value.value.varchar_value,
                             pred.constant.value.varchar_value);
  }
  if (IsIntLike(value) && (value.IsUnsigned() || pred.constant.IsUnsigned())) {
    return RecordExactEval(TryBinary(pred.op, value, pred.constant), error);
  }
  if (value.type == ValueType::kDate &&
      pred.constant.type == ValueType::kVarChar) {
    if (pred.date_string_payload) {
      return ComparePositional(pred.op, value.value.int_value,
                               pred.int_constant);
    }
    try {
      return ComparePositional(
          pred.op, value.value.int_value,
          ParseDateDays(pred.constant.value.varchar_value));
    } catch (...) {
      return RecordExactEval(TryBinary(pred.op, value, pred.constant), error);
    }
  }
  if (value.type == ValueType::kVarChar &&
      pred.constant.type == ValueType::kVarChar) {
    if ((pred.op == BinaryOperation::kLike ||
         pred.op == BinaryOperation::kNotLike) &&
        !HasTrailingUnescapedBackslash(pred.constant.value.varchar_value)) {
      const std::string_view pattern = pred.constant.value.varchar_value;
      const bool ci =
          value.IsCaseInsensitive() || pred.constant.IsCaseInsensitive();
      if (!ci) {
        const bool matched = FastLikeMatch(value.value.varchar_value, pattern);
        return pred.op == BinaryOperation::kLike ? matched : !matched;
      }
      if (!HasUnescapedLikeUnderscore(pattern)) {
        const bool matched = FastLikeMatch(FoldCase(value.value.varchar_value),
                                           FoldCase(pattern));
        return pred.op == BinaryOperation::kLike ? matched : !matched;
      }
    }
    return RecordExactEval(TryBinary(pred.op, value, pred.constant), error);
  }
  if (pred.int_payload && IsIntLike(value)) {
    return ComparePositional(pred.op, value.value.int_value, pred.int_constant);
  }
  if (pred.double_payload && value.type == ValueType::kDouble) {
    return ComparePositional(pred.op, value.value.double_value,
                             pred.double_constant);
  }
  if (value.type == ValueType::kNumeric ||
      pred.constant.type == ValueType::kNumeric) {
    return RecordExactEval(TryBinary(pred.op, value, pred.constant), error);
  }
  const auto as_double = [](const Value& v) -> std::optional<double> {
    if (v.type == ValueType::kDouble) {
      return v.value.double_value;
    }
    if (IsIntLike(v)) {
      return static_cast<double>(v.value.int_value);
    }
    return std::nullopt;
  };
  const auto as_int = [](const Value& v) -> std::optional<int64_t> {
    return IsIntLike(v) ? std::optional<int64_t>(v.value.int_value)
                        : std::nullopt;
  };
  if (value.type == ValueType::kVarChar &&
      pred.constant.type == ValueType::kVarChar) {
    return ComparePositional(pred.op, value.value.varchar_value,
                             pred.constant.value.varchar_value);
  }
  if (const auto li = as_int(value), ri = as_int(pred.constant); li && ri) {
    return ComparePositional(pred.op, *li, *ri);
  }
  if (const auto ld = as_double(value), rd = as_double(pred.constant);
      ld && rd) {
    return ComparePositional(pred.op, *ld, *rd);
  }
  return false;
}

std::optional<SimpleComparePredicate> TryCompileSimpleCompare(
    const Expression& predicate, const Schema& schema) {
  if (!predicate || predicate->Type() != TypeTag::kBinaryExp) {
    return std::nullopt;
  }
  {
    const auto& head = predicate->AsBinaryExpression();
    if (!head.Left() || !head.Right()) {
      return std::nullopt;
    }
  }
  ExpressionRewriter rewriter(
      ContainsNotOfOrderedDoubleComparison(predicate, schema)
          ? NotComparisonFreeRules()
          : ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);
  StatusOr<Expression> folded_or = rewriter.TryRewrite(predicate);
  if (!folded_or.HasValue()) {
    return std::nullopt;
  }
  Expression folded = folded_or.MoveValue();
  if (!folded || folded->Type() != TypeTag::kBinaryExp) {
    return std::nullopt;
  }
  const BinaryExpression& binary = folded->AsBinaryExpression();
  const bool is_like = binary.Op() == BinaryOperation::kLike ||
                       binary.Op() == BinaryOperation::kNotLike;
  if ((!IsComparison(binary.Op()) && !is_like) ||
      EncodeBinaryCollationOverride(binary.Left().get(), binary.Right().get(),
                                    schema) != 0) {
    return std::nullopt;
  }
  Expression column = binary.Left();
  Expression constant = binary.Right();
  BinaryOperation op = binary.Op();
  const auto try_fold_const = [](Expression* expr_ptr) {
    const Expression& expr = *expr_ptr;
    if (!expr || expr->Type() == TypeTag::kConstantValue ||
        expr->Type() == TypeTag::kColumnValue || !IsConstantEvalSafe(expr)) {
      return;
    }
    StatusOr<Value> val = expr->TryEvaluate(Row(), Schema());
    if (val.HasValue()) {
      *expr_ptr = ConstantValueExp(val.MoveValue());
    }
  };
  try_fold_const(&column);
  try_fold_const(&constant);
  if (!column || !constant) {
    return std::nullopt;
  }
  if (!is_like && column->Type() == TypeTag::kConstantValue &&
      (constant->Type() == TypeTag::kColumnValue ||
       constant->Type() == TypeTag::kFunctionCallExp)) {
    std::swap(column, constant);
    op = FlipCompare(op);
  }
  if (!is_like && column->Type() == TypeTag::kFunctionCallExp &&
      constant->Type() == TypeTag::kConstantValue &&
      !ContainsParameterSlot(column) && !ContainsParameterSlot(constant)) {
    const auto& function = column->AsFunctionCallExpression();
    const auto& args = function.Args();
    if ((function.FuncName() == "coalesce" ||
         function.FuncName() == "ifnull") &&
        args.size() == 2 && args[0]->Type() == TypeTag::kColumnValue &&
        args[1]->Type() == TypeTag::kConstantValue) {
      const auto slot =
          LocalColumnOffset(schema, args[0]->AsColumnValue().GetColumnName());
      const auto& fallback = args[1]->AsConstantValue().GetValue();
      const auto& threshold = constant->AsConstantValue().GetValue();
      if (slot) {
        const auto& physical = schema.GetColumn(*slot);
        if (!physical.IsUnsigned() &&
            (physical.Type() == ValueType::kInt64 ||
             physical.Type() == ValueType::kDouble) &&
            (fallback.IsNull() ||
             (fallback.type == physical.Type() && !fallback.IsUnsigned())) &&
            !threshold.IsUnsigned() &&
            (threshold.type == ValueType::kInt64 ||
             threshold.type == ValueType::kDouble)) {
          auto verdict = TryBinary(op, fallback, threshold);
          if (verdict.HasValue() && !Truthy(verdict.Value())) {
            column = args[0];
          }
        }
      }
    }
  }
  if (!is_like &&
      !::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_COLCOL_COMPARE") &&
      column->Type() == TypeTag::kColumnValue &&
      constant->Type() == TypeTag::kColumnValue) {
    const auto left_offset =
        LocalColumnOffset(schema, column->AsColumnValue().GetColumnName());
    const auto right_offset =
        LocalColumnOffset(schema, constant->AsColumnValue().GetColumnName());
    if (!left_offset || !right_offset) {
      return std::nullopt;
    }
    const ValueType lt =
        schema.GetColumn(static_cast<size_t>(*left_offset)).Type();
    const ValueType rt =
        schema.GetColumn(static_cast<size_t>(*right_offset)).Type();
    const bool ok =
        ((lt == ValueType::kInt64 || lt == ValueType::kDate) && lt == rt) ||
        (lt == ValueType::kDouble && rt == ValueType::kDouble) ||
        (lt == ValueType::kVarChar && rt == ValueType::kVarChar);
    if (!ok) {
      return std::nullopt;
    }
    SimpleComparePredicate compiled;
    compiled.column = static_cast<slot_t>(*left_offset);
    compiled.op = op;
    compiled.column_payload = true;
    compiled.right_column = static_cast<slot_t>(*right_offset);
    return compiled;
  }
  if (column->Type() != TypeTag::kColumnValue ||
      constant->Type() != TypeTag::kConstantValue) {
    return std::nullopt;
  }
  const auto offset =
      LocalColumnOffset(schema, column->AsColumnValue().GetColumnName());
  if (!offset) {
    return std::nullopt;
  }
  SimpleComparePredicate compiled;
  compiled.column = static_cast<slot_t>(*offset);
  compiled.op = op;
  compiled.constant = constant->AsConstantValue().GetValue();
  const ValueType col_type =
      schema.GetColumn(static_cast<size_t>(*offset)).Type();
  const ValueType const_type = compiled.constant.type;
  const auto is_num = [](ValueType t) {
    return t == ValueType::kInt64 || t == ValueType::kDouble ||
           t == ValueType::kNumeric;
  };
  if ((col_type == ValueType::kDate && is_num(const_type)) ||
      (const_type == ValueType::kDate && is_num(col_type)) ||
      (is_num(col_type) && const_type == ValueType::kVarChar) ||
      (col_type == ValueType::kVarChar &&
       (is_num(const_type) || const_type == ValueType::kDate))) {
    return std::nullopt;
  }
  if (is_like && const_type == ValueType::kVarChar &&
      HasTrailingUnescapedBackslash(compiled.constant.value.varchar_value)) {
    return std::nullopt;
  }
  if (col_type == ValueType::kDate && const_type == ValueType::kVarChar) {
    const StatusOr<int64_t> parsed =
        TryParseDateDays(compiled.constant.value.varchar_value);
    if (!parsed.HasValue()) {
      return std::nullopt;
    }
    compiled.int_constant = parsed.Value();
    compiled.date_string_payload = true;
  }
  if (!is_like && compiled.constant.IsInterval() &&
      col_type == ValueType::kVarChar) {
    return std::nullopt;
  }
  if (is_like) {
    if (col_type != ValueType::kVarChar || const_type != ValueType::kVarChar ||
        HasUnescapedLikeUnderscore(compiled.constant.value.varchar_value)) {
      return std::nullopt;
    }
    return compiled;
  }
  const Column& target_col = schema.GetColumn(static_cast<size_t>(*offset));
  if (const_type == ValueType::kInt64 && col_type == ValueType::kDouble &&
      !target_col.IsUnsigned() && !compiled.constant.IsUnsigned() &&
      compiled.constant.value.int_value >= -(int64_t{1} << 53) &&
      compiled.constant.value.int_value <= (int64_t{1} << 53)) {
    compiled.double_payload = true;
    compiled.double_constant =
        static_cast<double>(compiled.constant.value.int_value);
  } else if (const_type == ValueType::kInt64 ||
             const_type == ValueType::kDate) {
    compiled.int_payload = true;
    compiled.int_constant = compiled.constant.value.int_value;
  } else if (const_type == ValueType::kDouble) {
    const double d = compiled.constant.value.double_value;
    bool translated = false;
    if (col_type == ValueType::kInt64 && !target_col.IsUnsigned() &&
        std::isfinite(d) && d >= -static_cast<double>(int64_t{1} << 52) &&
        d <= static_cast<double>(int64_t{1} << 52)) {
      const auto fl = static_cast<int64_t>(std::floor(d));
      const auto cl = static_cast<int64_t>(std::ceil(d));
      if (fl == cl || op == BinaryOperation::kGreaterThan ||
          op == BinaryOperation::kGreaterThanEquals ||
          op == BinaryOperation::kLessThan ||
          op == BinaryOperation::kLessThanEquals) {
        if (fl != cl) {
          compiled.op = (op == BinaryOperation::kGreaterThan ||
                         op == BinaryOperation::kGreaterThanEquals)
                            ? BinaryOperation::kGreaterThan
                            : BinaryOperation::kLessThanEquals;
        }
        compiled.int_payload = true;
        compiled.int_constant = fl;
        compiled.constant = Value(fl);
        translated = true;
      }
    }
    if (!translated) {
      compiled.double_payload = true;
      compiled.double_constant = d;
    }
  } else if (const_type == ValueType::kVarChar &&
             !compiled.constant.IsCaseInsensitive() &&
             PlainStringComparable(compiled.constant.value.varchar_value)) {
    compiled.plain_string_payload = true;
  }
  if (!compiled.int_payload && !compiled.double_payload &&
      !compiled.plain_string_payload && !compiled.date_string_payload &&
      !compiled.column_payload) {
    return std::nullopt;
  }
  return compiled;
}

namespace {

std::optional<ValueType> StaticOperandType(const Expression& operand,
                                           const Schema& schema) {
  if (!operand) {
    return std::nullopt;
  }
  if (operand->Type() == TypeTag::kConstantValue) {
    return operand->AsConstantValue().GetValue().type;
  }
  if (operand->Type() == TypeTag::kColumnValue) {
    const auto offset =
        LocalColumnOffset(schema, operand->AsColumnValue().GetColumnName());
    return offset ? std::optional<ValueType>(schema.GetColumn(*offset).Type())
                  : std::nullopt;
  }
  if (!ContainsAggregate(operand) && IsConstantEvalSafe(operand)) {
    StatusOr<Value> val = operand->TryEvaluate(Row(), Schema());
    if (val.HasValue()) {
      return val.Value().type;
    }
  }
  return std::nullopt;
}

}  // namespace

bool IsNonThrowingScanComparison(const Expression& predicate,
                                 const Schema& schema) {
  if (!predicate || predicate->Type() != TypeTag::kBinaryExp) {
    return false;
  }
  const BinaryExpression& binary = predicate->AsBinaryExpression();
  const auto left = StaticOperandType(binary.Left(), schema);
  const auto right = StaticOperandType(binary.Right(), schema);
  if (!left || !right) {
    return false;
  }
  const bool numeric_cross =
      (*left == ValueType::kInt64 && *right == ValueType::kDouble) ||
      (*left == ValueType::kDouble && *right == ValueType::kInt64);
  if (*left != *right && *left != ValueType::kNull &&
      *right != ValueType::kNull && !numeric_cross) {
    return false;
  }
  const auto scalar = [](ValueType type) {
    return type == ValueType::kNull || type == ValueType::kInt64 ||
           type == ValueType::kDate || type == ValueType::kDouble ||
           type == ValueType::kVarChar;
  };
  return scalar(*left) && scalar(*right) &&
         TryCompileSimpleCompare(predicate, schema).has_value();
}

namespace {
constexpr size_t kMaxDisjunctiveBranches = 128;
}  // namespace

bool MatchPrefixIn(const Row& row, const PrefixInPredicate& pred) {
  if (pred.column >= row.Count()) {
    return false;
  }
  const Value& cell = row[pred.column];
  return cell.type == ValueType::kVarChar && !cell.IsNull() &&
         pred.Matches(cell.value.varchar_value);
}

std::optional<PrefixInPredicate> TryCompilePrefixIn(const Expression& predicate,
                                                    const Schema& schema) {
  if (::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_PREFIX_IN") ||
      !predicate || predicate->Type() != TypeTag::kInExp) {
    return std::nullopt;
  }
  const InExpression& in = predicate->AsInExpression();
  if (in.list_.empty() || !in.child_ ||
      in.child_->Type() != TypeTag::kFunctionCallExp) {
    return std::nullopt;
  }
  const FunctionCallExpression& call = in.child_->AsFunctionCallExpression();
  if (call.FuncName() != "substr" && call.FuncName() != "substring") {
    return std::nullopt;
  }
  const auto& args = call.Args();
  if (args.size() != 3 || !args[0] || !args[1] || !args[2] ||
      args[0]->Type() != TypeTag::kColumnValue ||
      args[1]->Type() != TypeTag::kConstantValue ||
      args[2]->Type() != TypeTag::kConstantValue) {
    return std::nullopt;
  }
  const Value& start = args[1]->AsConstantValue().GetValue();
  const Value& length = args[2]->AsConstantValue().GetValue();
  if (start.type != ValueType::kInt64 || start.value.int_value != 1 ||
      length.type != ValueType::kInt64 || length.value.int_value <= 0) {
    return std::nullopt;
  }
  const auto offset =
      LocalColumnOffset(schema, args[0]->AsColumnValue().GetColumnName());
  if (!offset || schema.GetColumn(static_cast<size_t>(*offset)).Type() !=
                     ValueType::kVarChar) {
    return std::nullopt;
  }
  const auto k = static_cast<size_t>(length.value.int_value);
  PrefixInPredicate compiled;
  compiled.column = static_cast<slot_t>(*offset);
  compiled.prefixes.reserve(in.list_.size());
  for (const Expression& element : in.list_) {
    if (!element || element->Type() != TypeTag::kConstantValue) {
      return std::nullopt;
    }
    const Value& value = element->AsConstantValue().GetValue();
    if (value.type != ValueType::kVarChar || value.IsNull() ||
        value.value.varchar_value.size() != k) {
      return std::nullopt;
    }
    const std::string_view prefix = value.value.varchar_value;
    for (const char byte : prefix) {
      if ((static_cast<unsigned char>(byte) & 0x80) != 0) {
        return std::nullopt;  // Multi-byte UTF-8 diverges from byte prefixes.
      }
    }
    compiled.prefixes.emplace_back(prefix);
  }
  compiled.Finalize();
  return compiled;
}

namespace {

Expression ConjoinAll(const std::vector<Expression>& predicates);

void RetainSubqueryStatement(
    ExecutionRuntime* runtime,
    const std::shared_ptr<const SelectStatement>& statement) {
  auto& retained = runtime->retained_statements;
  if (std::ranges::find(retained, statement) == retained.end()) {
    retained.push_back(statement);
  }
}

void UpdateMinMax(int64_t v, int64_t* min_k, int64_t* max_k, bool* any_k) {
  *min_k = std::min(*min_k, v);
  *max_k = std::max(*max_k, v);
  *any_k = true;
}

bool PackInt32Pair(int64_t k0, int64_t k1, int64_t* out) {
  if (!std::in_range<int32_t>(k0) || !std::in_range<int32_t>(k1)) {
    return false;
  }
  const uint64_t packed =
      (static_cast<uint64_t>(static_cast<uint32_t>(static_cast<int32_t>(k0)))
       << 32U) |
      static_cast<uint32_t>(static_cast<int32_t>(k1));
  *out = std::bit_cast<int64_t>(packed);
  return true;
}

template <typename Fn>
bool ForEachColumnarIntCell(const Relation& rel, slot_t col_idx,
                            ValueType expected_t, bool allow_null, Fn&& fn) {
  Value tmp;
  for (const ColumnarChunk& ch : rel.columnar->chunks) {
    if (col_idx >= ch.columns.size()) {
      return false;
    }
    const ColumnarColumn& cc = ch.columns[col_idx];
    for (size_t r = 0; r < ch.rows; ++r) {
      if (cc.IsNull(r)) {
        if (!allow_null) {
          return false;
        }
        continue;
      }
      if (cc.is_uniform) {
        if (cc.type != expected_t || cc.is_unsigned) {
          return false;
        }
        fn(cc.IntAt(r));
      } else {
        cc.WriteValueInto(r, &tmp);
        if (tmp.IsNull()) {
          if (!allow_null) {
            return false;
          }
          continue;
        }
        if (tmp.type != expected_t || tmp.IsUnsigned()) {
          return false;
        }
        fn(tmp.value.int_value);
      }
    }
  }
  return true;
}

bool TryPopulateFlatIntSetColumnar(const Relation& members, FlatIntSet* values,
                                   ValueType* domain_type,
                                   bool* domain_unsigned, bool* has_domain,
                                   bool* contains_null) {
  if (members.HasSpill() || !members.HasColumnarOnly() ||
      members.columnar == nullptr || members.columnar->chunks.empty()) {
    return false;
  }
  int64_t min_k = std::numeric_limits<int64_t>::max();
  int64_t max_k = std::numeric_limits<int64_t>::min();
  bool any_k = false;
  ValueType col_type = ValueType::kNull;
  bool col_unsigned = false;
  bool local_has_domain = false;
  bool local_null = false;
  for (const ColumnarChunk& chunk : members.columnar->chunks) {
    if (chunk.rows == 0) {
      continue;
    }
    if (chunk.columns.empty()) {
      return false;
    }
    const ColumnarColumn& c0 = chunk.columns[0];
    if (c0.encoding != ColumnarColumn::Encoding::kFlat || !c0.is_uniform ||
        c0.is_interval ||
        (c0.type != ValueType::kInt64 && c0.type != ValueType::kDate) ||
        c0.ints.size() < chunk.rows) {
      return false;
    }
    if (!local_has_domain) {
      local_has_domain = true;
      col_type = c0.type;
      col_unsigned = c0.is_unsigned;
    } else if (c0.type != col_type || c0.is_unsigned != col_unsigned) {
      return false;
    }
    const int64_t* vals = c0.ints.data();
    const bool has_nulls = c0.has_null && c0.nulls.size() >= chunk.rows;
    const uint8_t* nulls = has_nulls ? c0.nulls.data() : nullptr;
    for (size_t r = 0; r < chunk.rows; ++r) {
      if (has_nulls && nulls[r] != 0) {
        local_null = true;
      } else {
        UpdateMinMax(vals[r], &min_k, &max_k, &any_k);
      }
    }
  }
  *has_domain = local_has_domain;
  *domain_type = col_type;
  *domain_unsigned = col_unsigned;
  *contains_null = local_null;
  if (!any_k) {
    values->Reserve(0);
    return true;
  }
  if (!values->TryReserveDense(min_k, max_k)) {
    values->Reserve(members.TotalRows());
  }
  for (const ColumnarChunk& chunk : members.columnar->chunks) {
    if (chunk.rows == 0) {
      continue;
    }
    const ColumnarColumn& c0 = chunk.columns[0];
    const int64_t* vals = c0.ints.data();
    const bool has_nulls = c0.has_null && c0.nulls.size() >= chunk.rows;
    const uint8_t* nulls = has_nulls ? c0.nulls.data() : nullptr;
    for (size_t r = 0; r < chunk.rows; ++r) {
      if (!has_nulls || nulls[r] == 0) {
        values->Insert(vals[r]);
      }
    }
  }
  return true;
}

std::optional<PrebuiltMembershipPredicate> TryCompilePrebuiltMembership(
    const Expression& predicate, const Schema& schema,
    TransactionContext& context, const CteMap& ctes,
    bool allow_grouped_override = false) {
  const bool disabled =
      ::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_PREBUILT_MEMBERSHIP");
  const bool debug =
      ::tinylamb::platform::EnvTruthy("TINYLAMB_PREBUILT_MEMBERSHIP_DEBUG");
  const auto mbail = [&](const char* why) {
    if (debug) {
      std::cerr << "[prebuilt-mem] not peeled: " << why << "\n";
    }
    return std::nullopt;
  };
  if (disabled || !predicate || predicate->Type() != TypeTag::kQueryExp) {
    return mbail("head");
  }
  const QueryExpression& query = predicate->AsQueryExpression();
  if (query.Exists() || query.ArrayResult() || !query.Test() ||
      query.Mode() != QuantifierMode::kIn) {
    return mbail("mode");
  }
  if (query.Test()->Type() != TypeTag::kColumnValue) {
    return mbail("test");
  }
  const auto offset =
      LocalColumnOffset(schema, query.Test()->AsColumnValue().GetColumnName());
  if (!offset) {
    return mbail("col");
  }
  const Column& probe_column = schema.GetColumn(static_cast<size_t>(*offset));
  const ValueType probe_type = probe_column.Type();
  if (probe_type != ValueType::kInt64 && probe_type != ValueType::kDate &&
      probe_type != ValueType::kVarChar) {
    return mbail("type");
  }
  const SelectStatement& statement = *query.Query();
  const bool grouped_subquery =
      !statement.GroupBy().empty() || statement.Having() != nullptr;
  ExecutionRuntime* runtime = context.execution_runtime();
  const bool allow_grouped_subquery =
      runtime != nullptr && runtime->root_statement != nullptr &&
      runtime->root_statement->Sources().size() > 1;
  if (statement.AsStruct() || statement.HasLimit() || statement.Offset() != 0 ||
      (grouped_subquery && !allow_grouped_subquery &&
       !allow_grouped_override) ||
      statement.SelectList().size() != 1) {
    return mbail("sub shape");
  }
  if (runtime == nullptr ||
      !ContainsOnlyUncorrelatedQueries(context, predicate, ctes)) {
    return mbail("correlated");
  }
  RetainSubqueryStatement(runtime, query.Query());
  const Relation* members =
      ExecuteCachedUncorrelated(context, statement, ctes, false);
  if (members == nullptr || members->schema.ColumnCount() != 1) {
    return mbail("exec");
  }
  PrebuiltMembershipPredicate compiled;
  compiled.column = static_cast<slot_t>(*offset);
  compiled.negated = query.Negated();
  compiled.domain_type = probe_type;
  if (probe_type == ValueType::kVarChar) {
    auto strings = std::make_shared<MembershipStringSet>();
    bool compatible = true;
    const Status status = members->ForEachRow([&](const Row& row) {
      const Value& value = row[0];
      if (value.IsNull()) {
        compiled.contains_null = true;
        return;
      }
      if (value.type != ValueType::kVarChar || value.Collation() != 0 ||
          !PlainStringComparable(value.AsStringView())) {
        compatible = false;
        return;
      }
      strings->emplace(value.AsStringView());
    });
    if (!compatible || status != Status::kSuccess) {
      return mbail("string domain");
    }
    compiled.string_values = std::move(strings);
    if (compiled.negated && compiled.contains_null) {
      runtime->null_aware_anti_build_contains_null = true;
    }
    return compiled;
  }
  auto values = std::make_shared<FlatIntSet>();
  bool contains_null = false;
  bool bail = false;
  bool has_domain = false;
  ValueType domain_type = ValueType::kNull;
  bool domain_unsigned = false;
  const bool columnar_filled = TryPopulateFlatIntSetColumnar(
      *members, values.get(), &domain_type, &domain_unsigned, &has_domain,
      &contains_null);
  if (!columnar_filled) {
    bool reserved_dense = false;
    const auto member_rows = members->InMemoryRows();
    if (!members->HasSpill() && !member_rows.empty()) {
      int64_t min_k = std::numeric_limits<int64_t>::max();
      int64_t max_k = std::numeric_limits<int64_t>::min();
      bool any_k = false;
      for (const Row& row : member_rows) {
        if (!row.values_.empty() && !row.values_[0].IsNull() &&
            IsIntLike(row.values_[0])) {
          UpdateMinMax(row.values_[0].value.int_value, &min_k, &max_k, &any_k);
        }
      }
      reserved_dense = any_k && values->TryReserveDense(min_k, max_k);
    }
    if (!reserved_dense) {
      values->Reserve(members->TotalRows());
    }
  }
  const Status iteration =
      columnar_filled ? Status::kSuccess
                      : members->ForEachRow([&](const Row& row) {
                          if (bail) {
                            return;
                          }
                          const Value member = ProjectSubqueryRow(row, false);
                          if (member.IsNull()) {
                            contains_null = true;
                            return;
                          }
                          if (!has_domain) {
                            has_domain = true;
                            domain_type = member.type;
                            domain_unsigned = member.IsUnsigned();
                          } else if (member.type != domain_type ||
                                     member.IsUnsigned() != domain_unsigned) {
                            bail = true;
                            return;
                          }
                          if (member.Collation() != 0) {
                            bail = true;
                            return;
                          }
                          values->Insert(member.value.int_value);
                        });
  if (bail || iteration != Status::kSuccess || values->DenseOverflowed()) {
    return mbail("build");
  }
  if (has_domain && (domain_type != probe_type ||
                     domain_unsigned != probe_column.IsUnsigned())) {
    return mbail("domain");
  }
  values->TryCompactToDense();
  compiled.values = std::move(values);
  compiled.contains_null = contains_null;
  if (compiled.negated && compiled.contains_null) {
    runtime->null_aware_anti_build_contains_null = true;
  }
  if (debug) {
    std::cerr << "[prebuilt-mem] peeled: members=" << compiled.values->Size()
              << " contains_null=" << contains_null << "\n";
  }
  return compiled;
}

// A selective equality-prefix index can supply just the matching heap rows.
// Recheck every local predicate against the MVCC-visible image: a prefix seek
// is an enclosure, not a proof of the WHERE clause. The read gate and stale-key
// test are the same contract as the physical index executors.
std::shared_ptr<const FlatIntSet> TryBuildIndexedExistsKeys(
    Table& table, const Schema& local_schema, slot_t key_column,
    const std::vector<Expression>& predicates,
    const TableStatistics& statistics, double build_rows,
    const FilterCompileEnv& env, bool* aborted_by_limit = nullptr) {
  if (table.IndexCount() == 0 || !(build_rows >= 0) ||
      build_rows > static_cast<double>(env.input_rows) * 2.0) {
    return nullptr;
  }
  std::vector<SimpleComparePredicate> comparisons;
  comparisons.reserve(predicates.size());
  for (const auto& predicate : predicates) {
    auto comparison = TryCompileSimpleCompare(predicate, local_schema);
    if (!comparison ||
        local_schema.GetColumn(comparison->column).IsUnsigned() ||
        (comparison->column_payload &&
         local_schema.GetColumn(comparison->right_column).IsUnsigned())) {
      return nullptr;
    }
    comparisons.push_back(std::move(*comparison));
  }
  const Index* selected = nullptr;
  const Value* equality = nullptr;
  for (size_t i = 0; i < table.IndexCount() && selected == nullptr; ++i) {
    const Index& index = table.GetIndex(i);
    if (index.sc_.key_.empty()) {
      continue;
    }
    for (size_t p = 0; p < comparisons.size(); ++p) {
      const auto& comparison = comparisons[p];
      const auto type = local_schema.GetColumn(comparison.column).Type();
      if (!comparison.column_payload &&
          comparison.op == BinaryOperation::kEquals &&
          comparison.column == index.sc_.key_.front() &&
          (type == ValueType::kInt64 || type == ValueType::kDate) &&
          comparison.constant.type == type &&
          !comparison.constant.IsUnsigned()) {
        // Cost the index prefix itself, not the more selective conjunction:
        // a different residual must not disguise an almost-full heap walk.
        const double prefix_rows =
            static_cast<double>(statistics.Rows()) *
            statistics.EstimateSelectivity(local_schema, predicates[p]);
        if (prefix_rows < 0 ||
            prefix_rows > static_cast<double>(env.input_rows) * 2.0 ||
            prefix_rows > static_cast<double>(statistics.Rows()) * 0.1) {
          continue;
        }
        selected = &index;
        equality = &comparison.constant;
        break;
      }
    }
  }
  if (selected == nullptr ||
      env.context->txn_.IndexKeysMayBeStale(selected->Root())) {
    return nullptr;
  }
  // Estimates choose capacity only. Actual distinct-key overflow abandons the
  // optimization, rather than truncating the answer or filling a full table.
  constexpr size_t kMaxExistsKeys = 65536;
  // ANALYZE's NDV is approximate. A small underestimate must not abandon a
  // 100-key build after almost finishing it, then pay for a full table scan.
  // Keep slack within the same charged bound; real overflow still falls back.
  const size_t reserve_keys = static_cast<size_t>(std::clamp(
      std::ceil(build_rows * 2.0), 128.0, static_cast<double>(kMaxExistsKeys)));
  auto charge =
      TryReserveQueryMemory(FlatIntSet::ReservationBytes(reserve_keys));
  if (charge == nullptr) {
    if (aborted_by_limit != nullptr) {
      *aborted_by_limit = true;
    }
    return nullptr;
  }
  struct ChargedSet {
    std::shared_ptr<QueryMemoryCharge> charge;
    FlatIntSet values;
  };
  auto owner = std::make_shared<ChargedSet>();
  owner->charge = std::move(charge);
  owner->values.Reserve(reserve_keys);
  auto& values = owner->values;
  auto guard = env.context->txn_.AcquireIndexReadGuard(selected->Root());
  if (env.context->txn_.IndexKeysMayBeStale(selected->Root())) {
    return nullptr;
  }
  size_t visited = 0;
  {
    IndexScanIterator iterator(
        table, *selected, env.context->txn_, std::vector<Value>{*equality},
        std::vector<Value>{*equality}, true, false, &guard);
    while (iterator.IsValid()) {
      ++visited;
      const Row& row = *iterator;
      if (std::ranges::all_of(comparisons, [&](const auto& comparison) {
            return MatchSimpleCompare(row, comparison);
          })) {
        const Value& key = row[key_column];
        if (!key.IsNull()) {
          if (values.Size() >= reserve_keys &&
              !values.Contains(key.value.int_value)) {
            if (aborted_by_limit != nullptr) {
              *aborted_by_limit = true;
            }
            return nullptr;
          }
          values.Insert(key.value.int_value);
        }
      }
      ++iterator;
    }
    if (!iterator.GetStatus().ok()) {
      return nullptr;
    }
  }
  if (auto* runtime = env.context->execution_runtime()) {
    ++runtime->prebuilt_exists_index_builds;
    runtime->prebuilt_exists_index_rows += visited;
    runtime->prebuilt_exists_keys += values.Size();
    runtime->scan_rows += visited;
    runtime->scan_values_available += visited * local_schema.ColumnCount();
    runtime->scan_values_decoded += visited * local_schema.ColumnCount();
  }
  return {owner, &owner->values};
}

// A selective, single-key EXISTS can build one row-independent membership
// set instead of re-entering the correlated runtime for every outer row.
// Keep the domain-pruned correlated build for large/nonselective inner inputs.
bool IsNonThrowingLocalFilter(  // NOLINT(misc-no-recursion)
    const Expression& expr, const Schema& local_schema, bool* simple_ok) {
  if (!expr) {
    return false;
  }
  if (IsNonThrowingScanComparison(expr, local_schema)) {
    return true;
  }
  if (simple_ok != nullptr) {
    *simple_ok = false;
  }
  if (expr->Type() == TypeTag::kUnaryExp) {
    const auto& unary = expr->AsUnaryExpression();
    if ((unary.Op() == UnaryOperation::kIsNull ||
         unary.Op() == UnaryOperation::kIsNotNull) &&
        unary.Child() && unary.Child()->Type() == TypeTag::kColumnValue) {
      return LocalColumnOffset(local_schema,
                               unary.Child()->AsColumnValue().GetColumnName())
          .has_value();
    }
    return false;
  }
  if (expr->Type() == TypeTag::kInExp) {
    const auto& in = expr->AsInExpression();
    if (!in.child_ || in.child_->Type() != TypeTag::kColumnValue ||
        in.list_.empty()) {
      return false;
    }
    const auto offset = LocalColumnOffset(
        local_schema, in.child_->AsColumnValue().GetColumnName());
    if (!offset) {
      return false;
    }
    const ValueType col_type = local_schema.GetColumn(*offset).Type();
    if (col_type != ValueType::kInt64 && col_type != ValueType::kDate &&
        col_type != ValueType::kDouble && col_type != ValueType::kVarChar) {
      return false;
    }
    return std::ranges::all_of(in.list_, [&](const Expression& item) {
      if (!item || item->Type() != TypeTag::kConstantValue) {
        return false;
      }
      const ValueType item_type = item->AsConstantValue().GetValue().type;
      return item_type == ValueType::kNull || item_type == col_type ||
             (col_type == ValueType::kDouble &&
              item_type == ValueType::kInt64) ||
             (col_type == ValueType::kInt64 && item_type == ValueType::kDouble);
    });
  }
  if (expr->Type() != TypeTag::kBinaryExp) {
    return false;
  }
  const auto& binary = expr->AsBinaryExpression();
  if (binary.Op() == BinaryOperation::kAnd ||
      binary.Op() == BinaryOperation::kOr) {
    return IsNonThrowingLocalFilter(binary.Left(), local_schema, nullptr) &&
           IsNonThrowingLocalFilter(binary.Right(), local_schema, nullptr);
  }
  if (binary.Op() == BinaryOperation::kLike ||
      binary.Op() == BinaryOperation::kNotLike) {
    if (!binary.Left() || binary.Left()->Type() != TypeTag::kColumnValue ||
        !binary.Right() || binary.Right()->Type() != TypeTag::kConstantValue) {
      return false;
    }
    const auto offset = LocalColumnOffset(
        local_schema, binary.Left()->AsColumnValue().GetColumnName());
    if (!offset) {
      return false;
    }
    const Column& col = local_schema.GetColumn(*offset);
    if (col.Type() != ValueType::kVarChar || col.IsInterval()) {
      return false;
    }
    const Value& pat = binary.Right()->AsConstantValue().GetValue();
    return pat.type == ValueType::kNull ||
           (pat.type == ValueType::kVarChar && !pat.IsCaseInsensitive() &&
            !HasTrailingUnescapedBackslash(pat.value.varchar_value));
  }
  switch (binary.Op()) {
    case BinaryOperation::kEquals:
    case BinaryOperation::kNotEquals:
    case BinaryOperation::kLessThan:
    case BinaryOperation::kLessThanEquals:
    case BinaryOperation::kGreaterThan:
    case BinaryOperation::kGreaterThanEquals:
      break;
    default:
      return false;
  }
  auto is_const_operand = [](const Expression& operand,
                             std::optional<ValueType>* out_type) -> bool {
    if (!operand) {
      return false;
    }
    if (operand->Type() == TypeTag::kConstantValue) {
      *out_type = operand->AsConstantValue().GetValue().type;
      return true;
    }
    if (!ContainsVolatileCall(operand) && !ContainsParameterSlot(operand) &&
        !ContainsQuery(operand) && !ContainsAggregate(operand) &&
        operand->TouchedColumns().empty()) {
      StatusOr<Value> evaluated = operand->TryEvaluate(Row(), Schema());
      if (evaluated.HasValue()) {
        *out_type = evaluated.Value().type;
        return true;
      }
    }
    return false;
  };
  const Expression* col_side = nullptr;
  const Expression* const_side = nullptr;
  if (binary.Left() && binary.Left()->Type() == TypeTag::kColumnValue) {
    col_side = &binary.Left();
    const_side = &binary.Right();
  } else if (binary.Right() &&
             binary.Right()->Type() == TypeTag::kColumnValue) {
    col_side = &binary.Right();
    const_side = &binary.Left();
  } else {
    return false;
  }
  const auto col_off = LocalColumnOffset(
      local_schema, (*col_side)->AsColumnValue().GetColumnName());
  std::optional<ValueType> const_type;
  if (!col_off.has_value() || !is_const_operand(*const_side, &const_type) ||
      !const_type.has_value()) {
    return false;
  }
  const ValueType col_type = local_schema.GetColumn(*col_off).Type();
  const ValueType rhs_type = *const_type;
  return rhs_type == col_type || rhs_type == ValueType::kNull ||
         (col_type == ValueType::kDouble && rhs_type == ValueType::kInt64) ||
         (col_type == ValueType::kInt64 && rhs_type == ValueType::kDouble);
}

PrebuiltMembershipPredicate MakeExistsPredicate(
    slot_t column, bool negated, ValueType domain_type,
    std::shared_ptr<const FlatIntSet> values, ExecutionRuntime* runtime) {
  if (runtime != nullptr && values != nullptr) {
    ++runtime->prebuilt_exists_index_builds;
    runtime->prebuilt_exists_keys += values->Size();
  }
  PrebuiltMembershipPredicate compiled;
  compiled.column = column;
  compiled.negated = negated;
  compiled.domain_type = domain_type;
  compiled.values = std::move(values);
  compiled.existence = true;
  compiled.contains_null = false;
  return compiled;
}

bool ValidateSignedIntPairColumns(const Schema& local_schema,
                                  const Schema& outer_schema,
                                  const ColumnName& local_name,
                                  const ColumnName& outer_name, slot_t* local,
                                  slot_t* outer, const Column** local_col,
                                  const Column** outer_col) {
  const auto l = LocalColumnOffset(local_schema, local_name);
  const auto o = LocalColumnOffset(outer_schema, outer_name);
  if (!l || !o) {
    return false;
  }
  *local = static_cast<slot_t>(*l);
  *outer = static_cast<slot_t>(*o);
  *local_col = &local_schema.GetColumn(*local);
  *outer_col = &outer_schema.GetColumn(*outer);
  return ((*local_col)->Type() == ValueType::kInt64 ||
          (*local_col)->Type() == ValueType::kDate) &&
         (*local_col)->Type() == (*outer_col)->Type() &&
         !(*local_col)->IsUnsigned() && !(*outer_col)->IsUnsigned();
}

std::shared_ptr<SelectStatement> BuildDomainRestrictedExistsStmt(
    const SelectStatement& sub, const Expression& local_key, ValueType key_type,
    const std::vector<int64_t>& domain_keys,
    const std::vector<Expression>& rest, std::vector<Expression> extra_preds,
    std::vector<NamedExpression> select_list, bool group_by_key) {
  const auto make_val = [&](int64_t k) {
    return key_type == ValueType::kDate ? Value::DateFromDays(k) : Value(k);
  };
  std::vector<Expression> preds = rest;
  preds.push_back(UnaryExpressionExp(local_key, UnaryOperation::kIsNotNull));
  for (Expression& e : extra_preds) {
    preds.push_back(std::move(e));
  }
  if (domain_keys.size() == 1) {
    preds.push_back(
        BinaryExpressionExp(local_key, BinaryOperation::kEquals,
                            ConstantValueExp(make_val(domain_keys[0]))));
  } else {
    preds.push_back(
        BinaryExpressionExp(local_key, BinaryOperation::kGreaterThanEquals,
                            ConstantValueExp(make_val(domain_keys.front()))));
    preds.push_back(
        BinaryExpressionExp(local_key, BinaryOperation::kLessThanEquals,
                            ConstantValueExp(make_val(domain_keys.back()))));
    std::vector<Expression> in_items;
    in_items.reserve(domain_keys.size());
    for (const int64_t k : domain_keys) {
      in_items.push_back(ConstantValueExp(make_val(k)));
    }
    preds.push_back(InExpressionExp(local_key, std::move(in_items)));
  }
  auto stmt = std::make_shared<SelectStatement>(sub);
  stmt->SetWhereClause(ConjoinAll(preds));
  stmt->SetSelectList(std::move(select_list));
  if (group_by_key) {
    stmt->SetGroupBy({local_key});
  }
  return stmt;
}

bool IsSimpleFlatSubquery(const SelectStatement& sub) {
  return !sub.Sources().empty() && sub.UnionAll().empty() &&
         sub.GetSetOperationTree() == nullptr && !sub.Qualify() &&
         !sub.HasLimit() && sub.Offset() == 0 && sub.GroupBy().empty() &&
         !sub.Having() && !sub.Distinct() && sub.OrderBy().empty() &&
         !sub.AsStruct() && !sub.HasDistinctOn();
}

template <typename T>
void SortUnique(std::vector<T>& v) {
  std::ranges::sort(v);
  v.erase(std::ranges::unique(v).begin(), v.end());
}

struct CorrelatedPair {
  BinaryOperation op{BinaryOperation::kEquals};
  Expression local_expr;
  ColumnName outer_name;
};

// Returns a correlated `local op outer` (or reversed) if `conj` is a
// column-vs-column comparison with exactly one side in `local_schema`.
// Sets `*both_outer = true` when neither side resolves locally.
std::optional<CorrelatedPair> ExtractCorrelatedPair(const Expression& conj,
                                                    const Schema& local_schema,
                                                    bool allow_ne,
                                                    bool* both_outer) {
  *both_outer = false;
  if (!conj || conj->Type() != TypeTag::kBinaryExp) {
    return std::nullopt;
  }
  const auto& bin = conj->AsBinaryExpression();
  const bool op_ok = bin.Op() == BinaryOperation::kEquals ||
                     (allow_ne && bin.Op() == BinaryOperation::kNotEquals);
  if (!op_ok || !bin.Left() || !bin.Right() ||
      bin.Left()->Type() != TypeTag::kColumnValue ||
      bin.Right()->Type() != TypeTag::kColumnValue) {
    return std::nullopt;
  }
  const auto& ln = bin.Left()->AsColumnValue().GetColumnName();
  const auto& rn = bin.Right()->AsColumnValue().GetColumnName();
  const bool ll = LocalColumnOffset(local_schema, ln).has_value();
  const bool rl = LocalColumnOffset(local_schema, rn).has_value();
  if (ll == rl) {
    *both_outer = !ll;
    return std::nullopt;
  }
  return CorrelatedPair{.op = bin.Op(),
                        .local_expr = ll ? bin.Left() : bin.Right(),
                        .outer_name = ll ? rn : ln};
}

template <typename Fn>
bool ForEachSignedIntCell(const Relation& rel, slot_t col, ValueType expected_t,
                          bool check_collation, Fn&& fn) {
  if (rel.HasColumnarOnly()) {
    return ForEachColumnarIntCell(rel, col, expected_t, /*allow_null=*/true,
                                  std::forward<Fn>(fn));
  }
  return std::ranges::all_of(rel.InMemoryRows(), [&](const Row& r) {
    if (col >= r.values_.size()) {
      return check_collation;
    }
    const Value& v = r.values_[col];
    if (v.IsNull()) {
      return true;
    }
    if (v.type != expected_t || v.IsUnsigned() ||
        (check_collation && v.Collation() != 0)) {
      return false;
    }
    fn(v.value.int_value);
    return true;
  });
}

template <typename Fn>
bool ForEachSignedIntPair(const Relation& rel, slot_t c0, ValueType t0,
                          slot_t c1, ValueType t1, Fn&& fn) {
  auto handle_vals = [&](const Value& v0, const Value& v1) {
    if (v0.IsNull() || v1.IsNull()) {
      return true;
    }
    if (v0.type != t0 || v0.IsUnsigned() || v1.type != t1 || v1.IsUnsigned()) {
      return false;
    }
    fn(v0.value.int_value, v1.value.int_value);
    return true;
  };
  if (rel.HasColumnarOnly() && rel.columnar != nullptr) {
    Value v0, v1;
    for (const ColumnarChunk& ch : rel.columnar->chunks) {
      if (c0 >= ch.columns.size() || c1 >= ch.columns.size()) {
        return false;
      }
      const ColumnarColumn& col0 = ch.columns[c0];
      const ColumnarColumn& col1 = ch.columns[c1];
      const bool fast = col0.is_uniform && !col0.is_unsigned &&
                        col0.type == t0 && col1.is_uniform &&
                        !col1.is_unsigned && col1.type == t1;
      for (size_t r = 0; r < ch.rows; ++r) {
        if (fast) {
          if (!col0.IsNull(r) && !col1.IsNull(r)) {
            fn(col0.IntAt(r), col1.IntAt(r));
          }
          continue;
        }
        col0.WriteValueInto(r, &v0);
        col1.WriteValueInto(r, &v1);
        if (!handle_vals(v0, v1)) {
          return false;
        }
      }
    }
    return true;
  }
  return std::ranges::all_of(rel.InMemoryRows(), [&](const Row& row) {
    return c0 < row.values_.size() && c1 < row.values_.size() &&
           handle_vals(row.values_[c0], row.values_[c1]);
  });
}

std::optional<slot_t> ResolveFullSlot(slot_t col,
                                      const std::vector<slot_t>* projection,
                                      const Schema& full_schema) {
  if (projection != nullptr && col >= projection->size()) {
    return std::nullopt;
  }
  const slot_t full = projection != nullptr ? (*projection)[col] : col;
  return full < full_schema.ColumnCount() ? std::optional<slot_t>(full)
                                          : std::nullopt;
}

std::optional<PrebuiltMembershipPredicate> TryCompilePrebuiltExists(
    const Expression& predicate, const Schema& schema,
    const FilterCompileEnv& env) {
  if (::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_PREBUILT_MEMBERSHIP") ||
      !predicate || predicate->Type() != TypeTag::kQueryExp ||
      env.input_rows == 0 || env.context == nullptr || env.ctes == nullptr ||
      env.context->execution_runtime() == nullptr) {
    return std::nullopt;
  }
  const auto& query = predicate->AsQueryExpression();
  if (!query.Exists() || query.Test() || query.ArrayResult()) {
    return std::nullopt;
  }
  const SelectStatement& sub = *query.Query();
  if (!IsSimpleFlatSubquery(sub) || !sub.WithQueries().empty() ||
      sub.ForUpdate()) {
    return std::nullopt;
  }
  Schema local_schema;
  std::shared_ptr<Table> single_table;
  std::shared_ptr<TableStatistics> single_stats;
  for (const auto& source : sub.Sources()) {
    if (source.query || source.unnest || source.sample ||
        source.join_condition ||
        (source.join_type != JoinType::kCross &&
         source.join_type != JoinType::kInner)) {
      return std::nullopt;
    }
    const std::string& qual =
        source.alias.empty() ? source.table : source.alias;
    const Schema* raw = nullptr;
    std::shared_ptr<Table> held_table;
    if (env.ctes->contains(source.table)) {
      const Relation* cte = env.ctes->at(source.table).get();
      if (cte == nullptr) {
        return std::nullopt;
      }
      raw = &cte->schema;
    } else {
      auto table = env.context->GetTable(source.table);
      auto stats = env.context->GetStats(source.table);
      if (!table.HasValue() || !stats.HasValue() ||
          stats.Value()->Rows() == 0 ||
          (sub.Sources().size() > 1 && env.input_rows < 64)) {
        return std::nullopt;
      }
      held_table = table.Value();
      raw = &held_table->GetSchema();
      if (sub.Sources().size() == 1) {
        single_table = held_table;
        single_stats = stats.Value();
      }
    }
    Schema part = qual.empty() ? *raw : QualifySchema(*raw, qual);
    local_schema = local_schema.ColumnCount() == 0 ? std::move(part)
                                                   : (local_schema + part);
  }
  for (const auto& item : sub.SelectList()) {
    const bool ok =
        item.expression &&
        (item.expression->Type() == TypeTag::kConstantValue ||
         (item.expression->Type() == TypeTag::kColumnValue &&
          (item.expression->AsColumnValue().GetColumnName().name == "*" ||
           LocalColumnOffset(local_schema,
                             item.expression->AsColumnValue().GetColumnName())
               .has_value())));
    if (!ok) {
      return std::nullopt;
    }
  }
  Expression local_key, local_key2, local_witness;
  ColumnName outer_key, outer_key2, outer_witness;
  const bool allow_cte_pair_key =
      sub.Sources().size() == 1 && !sub.Sources()[0].query &&
      !sub.Sources()[0].unnest && !sub.Sources()[0].sample &&
      env.ctes->contains(sub.Sources()[0].table);
  std::vector<Expression> rest;
  bool all_rest_simple = true;
  for (const auto& conjunct : SplitConjuncts(sub.WhereClause())) {
    if (!conjunct) {
      return std::nullopt;
    }
    bool both_outer = false;
    if (auto corr =
            ExtractCorrelatedPair(conjunct, local_schema, true, &both_outer)) {
      if (corr->op == BinaryOperation::kEquals) {
        if (!local_key) {
          local_key = std::move(corr->local_expr);
          outer_key = std::move(corr->outer_name);
        } else if (allow_cte_pair_key && !local_key2) {
          local_key2 = std::move(corr->local_expr);
          outer_key2 = std::move(corr->outer_name);
        } else {
          return std::nullopt;
        }
      } else if (!local_witness) {
        local_witness = std::move(corr->local_expr);
        outer_witness = std::move(corr->outer_name);
      } else {
        return std::nullopt;
      }
      continue;
    }
    if (!IsNonThrowingLocalFilter(conjunct, local_schema, &all_rest_simple)) {
      return std::nullopt;
    }
    rest.push_back(conjunct);
  }
  const auto probe = LocalColumnOffset(schema, outer_key);
  const auto local =
      local_key ? LocalColumnOffset(local_schema,
                                    local_key->AsColumnValue().GetColumnName())
                : std::nullopt;
  if (!probe || !local) {
    return std::nullopt;
  }
  const Column& inner_column = local_schema.GetColumn(*local);
  const Column& outer_column = schema.GetColumn(*probe);
  if ((inner_column.Type() != ValueType::kInt64 &&
       inner_column.Type() != ValueType::kDate) ||
      inner_column.Type() != outer_column.Type() ||
      inner_column.IsUnsigned() != outer_column.IsUnsigned()) {
    return std::nullopt;
  }
  ExecutionRuntime* runtime = env.context->execution_runtime();
  if (local_key2) {
    slot_t loc2 = 0, pr2 = 0;
    const Column* ic2 = nullptr;
    const Column* oc2 = nullptr;
    if (local_witness || outer_column.IsUnsigned() ||
        StatementContainsVolatileFunctionCached(runtime, sub) ||
        !ValidateSignedIntPairColumns(
            local_schema, schema, local_key2->AsColumnValue().GetColumnName(),
            outer_key2, &loc2, &pr2, &ic2, &oc2) ||
        loc2 == *local) {
      return std::nullopt;
    }
    const Relation* cte_rel = env.ctes->at(sub.Sources()[0].table).get();
    if (cte_rel == nullptr || cte_rel->HasSpill()) {
      return std::nullopt;
    }
    const size_t pair_reserve =
        std::min<size_t>(cte_rel->TotalRows(), size_t{262144});
    auto pair_set = std::make_shared<FlatIntSet>();
    pair_set->Reserve(pair_reserve);
    const ValueType t0 = outer_column.Type();
    const ValueType t1 = oc2->Type();
    bool pair_ok = true;
    const auto insert_pair = [&](int64_t k0, int64_t k1) {
      int64_t packed = 0;
      if (!pair_ok || !PackInt32Pair(k0, k1, &packed) ||
          (pair_set->Size() >= pair_reserve && !pair_set->Contains(packed))) {
        pair_ok = false;
        return;
      }
      pair_set->Insert(packed);
    };
    if (rest.empty()) {
      pair_ok &=
          ForEachSignedIntPair(*cte_rel, *local, t0, loc2, t1, insert_pair);
    } else {
      const CompiledScanFilter rest_filter =
          CompileScanFilter(rest, local_schema);
      Status eval_err = Status::kSuccess;
      const auto record_row = [&](const Row& r) {
        if (!pair_ok || *local >= r.values_.size() ||
            loc2 >= r.values_.size()) {
          pair_ok = false;
          return;
        }
        const Value& v0 = r.values_[*local];
        const Value& v1 = r.values_[loc2];
        if (v0.IsNull() || v1.IsNull()) {
          return;
        }
        if (!MatchScanFilter(r, local_schema, rest_filter, nullptr,
                             *env.context, *env.ctes, &eval_err)) {
          if (!eval_err.ok()) {
            pair_ok = false;
          }
          return;
        }
        if (v0.type != t0 || v0.IsUnsigned() || v1.type != t1 ||
            v1.IsUnsigned()) {
          pair_ok = false;
          return;
        }
        insert_pair(v0.value.int_value, v1.value.int_value);
      };
      if (cte_rel->HasColumnarOnly()) {
        Row scratch;
        for (const ColumnarChunk& ch : cte_rel->columnar->chunks) {
          if (*local >= ch.columns.size() || loc2 >= ch.columns.size()) {
            pair_ok = false;
            break;
          }
          for (size_t r = 0; r < ch.rows && pair_ok; ++r) {
            if (!ch.columns[*local].IsNull(r) && !ch.columns[loc2].IsNull(r)) {
              ch.MaterializeRowInto(r, &scratch);
              record_row(scratch);
            }
          }
        }
      } else {
        for (const Row& r : cte_rel->InMemoryRows()) {
          record_row(r);
          if (!pair_ok) {
            break;
          }
        }
      }
      pair_ok &= eval_err.ok();
    }
    if (!pair_ok) {
      return std::nullopt;
    }
    auto compiled = MakeExistsPredicate(*probe, query.Negated(), t0,
                                        std::move(pair_set), runtime);
    compiled.packed_pair_col2 = pr2;
    compiled.packed_pair_type2 = t1;
    return compiled;
  }
  slot_t witness_local = 0, witness_probe = 0;
  const Column* iw_col = nullptr;
  const Column* ow_col = nullptr;
  if (local_witness &&
      (outer_column.IsUnsigned() ||
       !ValidateSignedIntPairColumns(
           local_schema, schema, local_witness->AsColumnValue().GetColumnName(),
           outer_witness, &witness_local, &witness_probe, &iw_col, &ow_col))) {
    return std::nullopt;
  }
  std::vector<int64_t> outer_domain_keys;
  bool have_outer_domain = false;
  if (env.input_relation != nullptr && !env.input_relation->HasSpill() &&
      env.input_relation->TotalRows() <= 32768 &&
      *probe < env.input_relation->schema.ColumnCount() &&
      !outer_column.IsUnsigned()) {
    outer_domain_keys.reserve(env.input_relation->TotalRows());
    if (ForEachSignedIntCell(*env.input_relation, *probe, outer_column.Type(),
                             /*check_collation=*/false, [&](int64_t v) {
                               outer_domain_keys.push_back(v);
                             })) {
      SortUnique(outer_domain_keys);
      have_outer_domain = true;
    }
  }
  if (have_outer_domain && outer_domain_keys.empty()) {
    return MakeExistsPredicate(*probe, query.Negated(), outer_column.Type(),
                               std::make_shared<FlatIntSet>(), nullptr);
  }
  const Expression local_filter = rest.empty() ? nullptr : ConjoinAll(rest);
  if (!local_witness && single_table != nullptr && single_stats != nullptr &&
      !rest.empty() && all_rest_simple) {
    const double build_rows =
        static_cast<double>(single_stats->Rows()) *
        single_stats->EstimateSelectivity(local_schema, local_filter);
    bool aborted_by_limit = false;
    if (auto values = TryBuildIndexedExistsKeys(
            *single_table, local_schema, *local, rest, *single_stats,
            build_rows, env, &aborted_by_limit)) {
      return MakeExistsPredicate(*probe, query.Negated(), outer_column.Type(),
                                 std::move(values), nullptr);
    }
    if (aborted_by_limit) {
      return std::nullopt;
    }
  }
  if (StatementContainsVolatileFunctionCached(runtime, sub)) {
    return std::nullopt;
  }
  if (local_witness) {
    if (!have_outer_domain || outer_domain_keys.size() > 8192) {
      return std::nullopt;
    }
    const ValueType expected_k = outer_column.Type();
    const ValueType expected_w = ow_col->Type();
    using MinMaxMap = FlatIntKeyMap<std::pair<int64_t, int64_t>>;
    auto finish_witness = [&](std::shared_ptr<MinMaxMap> map) {
      if (runtime != nullptr) {
        ++runtime->prebuilt_exists_index_builds;
        runtime->prebuilt_exists_keys += map->Size();
      }
      auto compiled = MakeExistsPredicate(*probe, query.Negated(), expected_k,
                                          nullptr, nullptr);
      compiled.distinct_witness_minmax = std::move(map);
      compiled.witness_column = witness_probe;
      compiled.witness_type = expected_w;
      return compiled;
    };
    if (single_table != nullptr && sub.Sources().size() == 1 &&
        !sub.Sources()[0].sample) {
      std::vector<slot_t> proj = {static_cast<slot_t>(*local), witness_local};
      for (const Expression& rpred : rest) {
        for (const ColumnName& cn : rpred->TouchedColumns()) {
          if (const auto off = LocalColumnOffset(local_schema, cn)) {
            proj.push_back(*off);
          }
        }
      }
      SortUnique(proj);
      const auto proj_key = static_cast<slot_t>(
          std::distance(proj.begin(), std::ranges::lower_bound(proj, *local)));
      const auto proj_wit = static_cast<slot_t>(std::distance(
          proj.begin(), std::ranges::lower_bound(proj, witness_local)));
      RuntimeFilterBuilder rfb;
      for (int64_t k : outer_domain_keys) {
        rfb.Observe(k);
      }
      ScanRuntimeFilter domain_rf{
          .group = rfb.Build(false), .column = proj_key, .type = expected_k};
      auto loaded =
          LoadSource(*env.context, sub.Sources()[0], nullptr, *env.ctes, &proj,
                     rest.empty() ? nullptr : &rest,
                     domain_rf.group ? &domain_rf : nullptr, nullptr, true);
      if (loaded.HasValue() && loaded.Value().GetStatus().ok() &&
          !loaded.Value().HasSpill()) {
        auto map = std::make_shared<MinMaxMap>();
        map->Reserve(outer_domain_keys.size());
        const bool ok = ForEachSignedIntPair(
            loaded.Value(), proj_key, expected_k, proj_wit, expected_w,
            [&](int64_t kv, int64_t wv) {
              if (!std::ranges::binary_search(outer_domain_keys, kv)) {
                return;
              }
              bool ins = false;
              auto* slot = map->TryEmplace(kv, &ins);
              *slot = ins ? std::pair{wv, wv}
                          : std::pair{std::min(slot->first, wv),
                                      std::max(slot->second, wv)};
            });
        if (ok) {
          return finish_witness(std::move(map));
        }
      }
    }
    auto restricted_stmt = BuildDomainRestrictedExistsStmt(
        sub, local_key, expected_k, outer_domain_keys, rest,
        {UnaryExpressionExp(local_witness, UnaryOperation::kIsNotNull)},
        {NamedExpression("", local_key),
         NamedExpression("", std::make_shared<AggregateExpression>(
                                 AggregationType::kMin, local_witness, false)),
         NamedExpression("", std::make_shared<AggregateExpression>(
                                 AggregationType::kMax, local_witness, false))},
        /*group_by_key=*/true);
    if (!StatementUsesOnlyScopes(*env.context, *restricted_stmt, {},
                                 *env.ctes)) {
      return std::nullopt;
    }
    auto exec_res = ExecuteQuery(*env.context, *restricted_stmt, nullptr,
                                 *env.ctes, nullptr, false);
    if (!exec_res.HasValue() || !exec_res.Value().GetStatus().ok() ||
        exec_res.Value().schema.ColumnCount() != 3 ||
        exec_res.Value().HasSpill() ||
        (exec_res.Value().HasColumnarOnly() &&
         !exec_res.Value().EnsureRowsMaterialized().ok())) {
      return std::nullopt;
    }
    const auto member_rows = exec_res.Value().InMemoryRows();
    auto map = std::make_shared<MinMaxMap>();
    map->Reserve(member_rows.size());
    for (const Row& row : member_rows) {
      if (row.values_.size() < 3 || row.values_[0].IsNull() ||
          row.values_[1].IsNull() || row.values_[2].IsNull()) {
        continue;
      }
      if (row.values_[0].type != expected_k || row.values_[0].IsUnsigned() ||
          row.values_[1].type != expected_w || row.values_[1].IsUnsigned() ||
          row.values_[2].type != expected_w || row.values_[2].IsUnsigned()) {
        return std::nullopt;
      }
      bool ins = false;
      *map->TryEmplace(row.values_[0].value.int_value, &ins) = {
          row.values_[1].value.int_value, row.values_[2].value.int_value};
    }
    return finish_witness(std::move(map));
  }
  const bool group_keys = sub.Sources().size() > 1 || single_table == nullptr;
  if (have_outer_domain && outer_domain_keys.size() <= 8192) {
    auto restricted_stmt = BuildDomainRestrictedExistsStmt(
        sub, local_key, outer_column.Type(), outer_domain_keys, rest, {},
        {NamedExpression("", local_key)}, group_keys);
    if (StatementUsesOnlyScopes(*env.context, *restricted_stmt, {},
                                *env.ctes)) {
      auto exec_res = ExecuteQuery(*env.context, *restricted_stmt, nullptr,
                                   *env.ctes, nullptr, true);
      if (exec_res.HasValue() && exec_res.Value().GetStatus().ok() &&
          exec_res.Value().schema.ColumnCount() == 1 &&
          !exec_res.Value().HasSpill()) {
        const Relation& members = exec_res.Value();
        auto values = std::make_shared<FlatIntSet>();
        if (!values->TryReserveDense(outer_domain_keys.front(),
                                     outer_domain_keys.back())) {
          values->Reserve(
              std::min(outer_domain_keys.size(), members.TotalRows()));
        }
        const ValueType expected_t = outer_column.Type();
        if (ForEachSignedIntCell(members, 0, expected_t,
                                 /*check_collation=*/true,
                                 [&](int64_t v) { values->Insert(v); }) &&
            !values->DenseOverflowed()) {
          return MakeExistsPredicate(*probe, query.Negated(), expected_t,
                                     std::move(values), runtime);
        }
      }
    }
  }
  auto rewritten = std::make_shared<SelectStatement>(sub);
  if (group_keys) {
    rest.push_back(UnaryExpressionExp(local_key, UnaryOperation::kIsNotNull));
    rewritten->SetWhereClause(ConjoinAll(rest));
    rewritten->SetGroupBy({local_key});
  } else {
    rewritten->SetWhereClause(local_filter);
  }
  rewritten->SetSelectList({NamedExpression("", local_key)});
  if (!StatementUsesOnlyScopes(*env.context, *rewritten, {}, *env.ctes)) {
    return std::nullopt;
  }
  Expression membership = QueryExpressionExp(
      std::move(rewritten), ColumnValueExp(outer_key), false, query.Negated());
  auto compiled = TryCompilePrebuiltMembership(membership, schema, *env.context,
                                               *env.ctes, group_keys);
  if (compiled) {
    compiled->existence = true;
    compiled->contains_null = false;
  }
  return compiled;
}

// Compiles `col op (correlated scalar aggregate subquery)` into one
// key->value map by executing the subquery rewritten as GROUP BY
// correlation column (the pre-aggregated form of the per-key correlated
// apply).  Soundness: the rewrite runs once against this statement's
// snapshot and StatementUsesOnlyScopes verifies the rewritten statement
// references no outer scope, so every per-key value equals what a per-row
// apply would recompute; min/max/count/sum/avg are exactly the aggregates
// whose per-group value is independent of evaluation order.
std::optional<PrebuiltScalarComparePredicate> TryCompilePrebuiltScalarCompare(
    const Expression& predicate, const Schema& schema,
    TransactionContext& context, const CteMap& ctes) {
  const bool scalar_peel_enabled =
      ::tinylamb::platform::EnvTruthy("TINYLAMB_ENABLE_PREBUILT_SCALAR");
  const bool scalar_peel_debug =
      ::tinylamb::platform::EnvTruthy("TINYLAMB_PREBUILT_SCALAR_DEBUG");
  const auto bail = [&](const char* why) {
    if (scalar_peel_debug) {
      std::cerr << "[prebuilt-scalar] not peeled: " << why
                << " :: " << predicate->ToString().substr(0, 120) << "\n";
    }
    return std::nullopt;
  };
  if (!predicate || predicate->Type() != TypeTag::kBinaryExp) {
    return bail("head");
  }
  const BinaryExpression& binary = predicate->AsBinaryExpression();
  if (!binary.Left() || !binary.Right() || !IsComparison(binary.Op())) {
    return bail("head");
  }
  const Expression* column_side = nullptr;
  const Expression* query_side = nullptr;
  if (binary.Left()->Type() == TypeTag::kColumnValue &&
      binary.Right()->Type() == TypeTag::kQueryExp) {
    column_side = &binary.Left();
    query_side = &binary.Right();
  } else if (binary.Left()->Type() == TypeTag::kQueryExp &&
             binary.Right()->Type() == TypeTag::kColumnValue) {
    column_side = &binary.Right();
    query_side = &binary.Left();
  } else {
    return bail("shape");
  }
  const QueryExpression& query = (*query_side)->AsQueryExpression();
  if (query.Exists() || query.ArrayResult() || query.Test()) {
    return bail("not scalar");
  }
  const SelectStatement& sub = *query.Query();
  const bool materialized_cte = sub.Sources().size() == 1 &&
                                sub.WithQueries().empty() &&
                                ctes.contains(sub.Sources()[0].table);
  if (!scalar_peel_enabled && !materialized_cte) {
    return bail("cost");
  }
  if (!IsSimpleFlatSubquery(sub) || HasWindowFunctions(sub) ||
      sub.SelectList().size() != 1) {
    return bail("sub shape");
  }
  const Expression& item = sub.SelectList()[0].expression;
  Expression aggregate_item = item;
  if (materialized_cte && item && item->Type() == TypeTag::kBinaryExp &&
      item->AsBinaryExpression().Op() == BinaryOperation::kMultiply) {
    const auto& product = item->AsBinaryExpression();
    Expression constant;
    if (product.Left() && product.Right() &&
        product.Left()->Type() == TypeTag::kAggregateExp) {
      aggregate_item = product.Left();
      constant = product.Right();
    } else if (product.Left() && product.Right() &&
               product.Right()->Type() == TypeTag::kAggregateExp) {
      aggregate_item = product.Right();
      constant = product.Left();
    }
    if (!constant || constant->Type() != TypeTag::kConstantValue) {
      return bail("aggregate product");
    }
    const Value& value = constant->AsConstantValue().GetValue();
    if (value.type != ValueType::kDouble ||
        !std::isfinite(value.value.double_value)) {
      return bail("aggregate multiplier");
    }
  }
  if (!aggregate_item || aggregate_item->Type() != TypeTag::kAggregateExp) {
    return bail("not aggregate");
  }
  const AggregateExpression& aggregate =
      aggregate_item->AsAggregateExpression();
  if (aggregate.GetType() == AggregationType::kCount) {
    return bail("count empty semantics");
  }
  if (aggregate.Distinct() ||
      aggregate.Having() != AggregateHavingModifier::kNone ||
      (aggregate.GetType() != AggregationType::kSum &&
       aggregate.GetType() != AggregationType::kAvg &&
       aggregate.GetType() != AggregationType::kMin &&
       aggregate.GetType() != AggregationType::kMax)) {
    return bail("agg shape");
  }
  Schema local_schema;
  for (const SelectSource& source : sub.Sources()) {
    if (source.query || source.unnest || source.from_nested_join ||
        source.join_type != JoinType::kCross) {
      return bail("source shape");
    }
    Schema table_schema;
    if (materialized_cte) {
      table_schema = ctes.at(source.table)->schema;
    } else {
      StatusOr<std::shared_ptr<Table>> table = context.GetTable(source.table);
      if (!table.HasValue()) {
        return bail("table missing");
      }
      table_schema = table.Value()->GetSchema();
    }
    const std::string& qualifier =
        source.alias.empty() ? source.table : source.alias;
    if (!qualifier.empty()) {
      table_schema = QualifySchema(table_schema, qualifier);
    }
    local_schema = local_schema + table_schema;
  }
  std::optional<CorrelatedPair> correlation;
  std::vector<Expression> rest;
  for (const Expression& conjunct : SplitConjuncts(sub.WhereClause())) {
    bool both_outer = false;
    auto corr =
        ExtractCorrelatedPair(conjunct, local_schema, false, &both_outer);
    if (!corr) {
      if (both_outer) {
        return bail("outer ref");
      }
      rest.push_back(conjunct);
      continue;
    }
    if (correlation.has_value()) {
      return bail("second corr");
    }
    correlation = std::move(*corr);
  }
  if (!correlation.has_value()) {
    return bail("no corr");
  }
  const Expression& correlation_inner = correlation->local_expr;
  const ColumnName& correlation_outer = correlation->outer_name;
  const auto probe_offset = LocalColumnOffset(schema, correlation_outer);
  if (!probe_offset) {
    return bail("probe col");
  }
  const Column& probe_column =
      schema.GetColumn(static_cast<size_t>(*probe_offset));
  const ValueType probe_type = probe_column.Type();
  if (probe_type != ValueType::kInt64 && probe_type != ValueType::kDate) {
    return bail("probe type");
  }
  const auto inner_offset = LocalColumnOffset(
      local_schema, correlation_inner->AsColumnValue().GetColumnName());
  if (!inner_offset ||
      local_schema.GetColumn(static_cast<size_t>(*inner_offset)).Type() !=
          probe_type ||
      local_schema.GetColumn(static_cast<size_t>(*inner_offset)).IsUnsigned() !=
          probe_column.IsUnsigned()) {
    return bail("inner type");
  }
  auto rewritten = std::make_shared<SelectStatement>(sub);
  rewritten->SetWhereClause(rest.empty() ? Expression() : ConjoinAll(rest));
  std::vector<NamedExpression> select_list;
  select_list.emplace_back(std::string_view(""),
                           correlation_inner->AsColumnValue().GetColumnName());
  select_list.emplace_back(std::string_view(""), item);
  rewritten->SetSelectList(std::move(select_list));
  rewritten->SetGroupBy(
      {ColumnValueExp(correlation_inner->AsColumnValue().GetColumnName())});
  ExecutionRuntime* runtime = context.execution_runtime();
  if (runtime == nullptr ||
      !StatementUsesOnlyScopes(context, *rewritten, {}, ctes) ||
      StatementContainsVolatileFunctionCached(runtime, sub)) {
    return bail("scopes/volatile");
  }
  StatusOr<Relation> grouped = ExecuteQuery(context, *rewritten, nullptr, ctes);
  if (!grouped.HasValue() || grouped.Value().schema.ColumnCount() < 2) {
    return bail("grouped exec");
  }
  const auto compare_offset = LocalColumnOffset(
      schema, (*column_side)->AsColumnValue().GetColumnName());
  if (!compare_offset) {
    return bail("compare col");
  }
  const ValueType compare_type =
      schema.GetColumn(static_cast<size_t>(*compare_offset)).Type();
  if (compare_type != ValueType::kInt64 && compare_type != ValueType::kDate &&
      compare_type != ValueType::kDouble) {
    return bail("compare type");
  }
  auto values = std::make_shared<std::unordered_map<int64_t, Value>>();
  bool mixed = false;
  bool has_scalar_type = false;
  ValueType scalar_type = ValueType::kNull;
  bool scalar_unsigned = false;
  const Status iteration = grouped.Value().ForEachRow([&](const Row& row) {
    const Value& key = row[0];
    if (key.IsNull()) {
      return;
    }
    const Value& scalar = row[1];
    if (!scalar.IsNull()) {
      if (!has_scalar_type) {
        has_scalar_type = true;
        scalar_type = scalar.type;
        scalar_unsigned = scalar.IsUnsigned();
      } else if (scalar.type != scalar_type ||
                 scalar.IsUnsigned() != scalar_unsigned) {
        mixed = true;
      }
    }
    values->emplace(key.value.int_value, scalar);
  });
  if (mixed || iteration != Status::kSuccess ||
      (has_scalar_type && scalar_type != ValueType::kInt64 &&
       scalar_type != ValueType::kDate && scalar_type != ValueType::kDouble) ||
      (has_scalar_type && (compare_type == ValueType::kDate) !=
                              (scalar_type == ValueType::kDate))) {
    return bail("scalar domain");
  }
  PrebuiltScalarComparePredicate compiled;
  compiled.column = static_cast<slot_t>(*compare_offset);
  compiled.key_column = static_cast<slot_t>(*probe_offset);
  compiled.op =
      column_side == &binary.Left() ? binary.Op() : FlipCompare(binary.Op());
  compiled.key_type = probe_type;
  compiled.values = std::move(values);
  return compiled;
}

bool ExtractUnaryNotIn(const Expression& expr, const InExpression** in_ptr,
                       bool* negated) {
  if (!expr) {
    return false;
  }
  if (expr->Type() == TypeTag::kInExp) {
    *negated = false;
    *in_ptr = &expr->AsInExpression();
    return true;
  }
  if (expr->Type() == TypeTag::kUnaryExp &&
      expr->AsUnaryExpression().Op() == UnaryOperation::kNot &&
      expr->AsUnaryExpression().Child() &&
      expr->AsUnaryExpression().Child()->Type() == TypeTag::kInExp) {
    *negated = true;
    *in_ptr = &expr->AsUnaryExpression().Child()->AsInExpression();
    return true;
  }
  return false;
}

Expression TryExpandConstantInList(const Expression& expr) {
  bool negated = false;
  const InExpression* in_ptr = nullptr;
  constexpr size_t kMaxInListDisjunctiveExpansion = 8;
  if (!ExtractUnaryNotIn(expr, &in_ptr, &negated) || !in_ptr->child_ ||
      in_ptr->child_->Type() != TypeTag::kColumnValue ||
      in_ptr->list_.empty() ||
      in_ptr->list_.size() > kMaxInListDisjunctiveExpansion) {
    return expr;
  }
  std::vector<Expression> constants;
  constants.reserve(in_ptr->list_.size());
  for (const Expression& item : in_ptr->list_) {
    auto value = TryDecideConstantConjunct(item);
    if (!value || value->IsNull()) {
      return expr;
    }
    constants.push_back(ConstantValueExp(*value));
  }
  const BinaryOperation eq_op =
      negated ? BinaryOperation::kNotEquals : BinaryOperation::kEquals;
  const BinaryOperation join_op =
      negated ? BinaryOperation::kAnd : BinaryOperation::kOr;
  Expression acc = BinaryExpressionExp(in_ptr->child_, eq_op, constants[0]);
  for (size_t i = 1; i < constants.size(); ++i) {
    acc = BinaryExpressionExp(
        std::move(acc), join_op,
        BinaryExpressionExp(in_ptr->child_, eq_op, constants[i]));
  }
  return acc;
}

std::optional<PrebuiltMembershipPredicate> TryCompileConstantInMembership(
    const Expression& predicate, const Schema& schema) {
  bool negated = false;
  const InExpression* in_ptr = nullptr;
  if (!ExtractUnaryNotIn(predicate, &in_ptr, &negated) || !in_ptr->child_ ||
      in_ptr->child_->Type() != TypeTag::kColumnValue ||
      in_ptr->list_.size() < 2) {
    return std::nullopt;
  }
  const auto offset = LocalColumnOffset(
      schema, in_ptr->child_->AsColumnValue().GetColumnName());
  if (!offset) {
    return std::nullopt;
  }
  const Column& probe_col = schema.GetColumn(static_cast<size_t>(*offset));
  const ValueType probe_type = probe_col.Type();
  if (probe_col.IsInterval() || probe_col.IsUnsigned() ||
      (probe_type != ValueType::kInt64 && probe_type != ValueType::kDate &&
       probe_type != ValueType::kVarChar)) {
    return std::nullopt;
  }
  PrebuiltMembershipPredicate compiled;
  compiled.column = static_cast<slot_t>(*offset);
  compiled.negated = negated;
  compiled.domain_type = probe_type;
  compiled.existence = false;
  const auto extract_const_item =
      [](const Expression& item) -> std::optional<Value> {
    if (item && item->Type() == TypeTag::kConstantValue) {
      return item->AsConstantValue().GetValue();
    }
    return TryDecideConstantConjunct(item);
  };
  if (probe_type == ValueType::kVarChar) {
    auto strings = std::make_shared<MembershipStringSet>();
    strings->reserve(in_ptr->list_.size());
    for (const Expression& item : in_ptr->list_) {
      std::optional<Value> val = extract_const_item(item);
      if (!val.has_value()) {
        return std::nullopt;
      }
      if (val->IsNull()) {
        compiled.contains_null = true;
        continue;
      }
      if (val->type != ValueType::kVarChar || val->Collation() != 0 ||
          !PlainStringComparable(val->AsStringView())) {
        return std::nullopt;
      }
      strings->emplace(val->AsStringView());
    }
    compiled.string_values = std::move(strings);
    return compiled;
  }
  auto values = std::make_shared<FlatIntSet>();
  std::vector<int64_t> int_vals;
  int_vals.reserve(in_ptr->list_.size());
  int64_t min_v = std::numeric_limits<int64_t>::max();
  int64_t max_v = std::numeric_limits<int64_t>::min();
  bool any_k = false;
  for (const Expression& item : in_ptr->list_) {
    std::optional<Value> val = extract_const_item(item);
    if (!val.has_value()) {
      return std::nullopt;
    }
    if (val->IsNull()) {
      compiled.contains_null = true;
      continue;
    }
    if (val->type != probe_type || val->IsUnsigned()) {
      return std::nullopt;
    }
    int_vals.push_back(val->value.int_value);
    UpdateMinMax(val->value.int_value, &min_v, &max_v, &any_k);
  }
  if (!int_vals.empty()) {
    if (!values->TryReserveDense(min_v, max_v)) {
      values->Reserve(int_vals.size());
    }
    for (int64_t v : int_vals) {
      values->Insert(v);
    }
  }
  compiled.values = std::move(values);
  return compiled;
}

template <typename Target>
void CompileConjunctInto(const Expression& compile_expr,
                         const Expression& residual_expr, const Schema& schema,
                         const FilterCompileEnv* env, Target* target,
                         bool* seen_may_throw) {
  if (auto simple = TryCompileSimpleCompare(compile_expr, schema)) {
    target->simple.push_back(std::move(*simple));
    return;
  }
  if (auto prefix_in = TryCompilePrefixIn(residual_expr, schema)) {
    target->prefix_in.push_back(std::move(*prefix_in));
    return;
  }
  if (auto const_mem = TryCompileConstantInMembership(residual_expr, schema)) {
    target->prebuilt_membership.push_back(std::move(*const_mem));
    return;
  }
  if (env != nullptr) {
    if (!env->prebuild_only_exists) {
      if (auto membership = TryCompilePrebuiltMembership(
              residual_expr, schema, *env->context, *env->ctes)) {
        target->prebuilt_membership.push_back(std::move(*membership));
        return;
      }
    }
    if (auto existence =
            TryCompilePrebuiltExists(residual_expr, schema, *env)) {
      target->prebuilt_membership.push_back(std::move(*existence));
      return;
    }
    if constexpr (requires { target->prebuilt_scalar_compare; }) {
      if (!env->prebuild_only_exists) {
        if (auto scalar = TryCompilePrebuiltScalarCompare(
                residual_expr, schema, *env->context, *env->ctes)) {
          target->prebuilt_scalar_compare.push_back(std::move(*scalar));
          return;
        }
      }
    }
  }
  target->residual.push_back(residual_expr);
  if (!AuditIsErrorFreePredicateForOrdering(residual_expr, schema)) {
    *seen_may_throw = true;
  }
}

CompiledScanFilter::DisjunctiveBranch CompileAndBranch(
    const Expression& and_expr, const Schema& schema,
    const FilterCompileEnv* env) {
  CompiledScanFilter::DisjunctiveBranch branch;
  bool seen_may_throw = false;
  for (const Expression& raw_conjunct : SplitConjuncts(and_expr)) {
    const Expression expanded =
        (raw_conjunct && raw_conjunct->Type() == TypeTag::kUnaryExp &&
         raw_conjunct->AsUnaryExpression().Op() == UnaryOperation::kNot)
            ? TryExpandConstantInList(raw_conjunct)
            : raw_conjunct;
    for (const Expression& conjunct : SplitConjuncts(expanded)) {
      if (seen_may_throw) {
        branch.residual.push_back(conjunct);
        continue;
      }
      CompileConjunctInto(conjunct, conjunct, schema, env, &branch,
                          &seen_may_throw);
    }
  }
  return branch;
}

}  // namespace

std::optional<Value> TryDecideConstantConjunct(const Expression& predicate) {
  if (!predicate || !IsConstantEvalSafe(predicate)) {
    return std::nullopt;
  }
  StatusOr<Value> decided = predicate->TryEvaluate(Row(), Schema());
  return decided.HasValue() ? std::optional<Value>(decided.MoveValue())
                            : std::nullopt;
}

namespace {

bool CollectResidualColumnSlots(  // NOLINT(misc-no-recursion)
    const Expression& expression, const Schema& schema,
    std::unordered_set<slot_t>* slots) {
  if (!expression) {
    return true;
  }
  if (expression->Type() == TypeTag::kColumnValue) {
    const auto offset =
        LocalColumnOffset(schema, expression->AsColumnValue().GetColumnName());
    if (!offset) {
      return false;
    }
    slots->insert(*offset);
    return true;
  }
  return !std::ranges::any_of(ExpressionChildren(expression),
                              [&](const Expression& child) {  // NOLINT
                                return !CollectResidualColumnSlots(
                                    child, schema, slots);
                              });
}

template <typename T>
bool TryMergeContiguousIntervals(
    const std::vector<CompiledScanFilter::DisjunctiveBranch>& branches,
    std::vector<SimpleComparePredicate>* out_simple, auto&& extract_bounds) {
  struct Item {
    T lo{};
    T hi{};
    const SimpleComparePredicate* lo_pred{nullptr};
    const SimpleComparePredicate* hi_pred{nullptr};
  };
  std::vector<Item> items;
  items.reserve(branches.size());
  for (const auto& br : branches) {
    const SimpleComparePredicate& p0 = br.simple[0];
    const SimpleComparePredicate& p1 = br.simple[1];
    const SimpleComparePredicate* ge = nullptr;
    const SimpleComparePredicate* le = nullptr;
    if (p0.op == BinaryOperation::kGreaterThanEquals &&
        p1.op == BinaryOperation::kLessThanEquals) {
      ge = &p0;
      le = &p1;
    } else if (p1.op == BinaryOperation::kGreaterThanEquals &&
               p0.op == BinaryOperation::kLessThanEquals) {
      ge = &p1;
      le = &p0;
    } else {
      return false;
    }
    Item item{.lo_pred = ge, .hi_pred = le};
    if (!extract_bounds(*ge, *le, &item.lo, &item.hi)) {
      return false;
    }
    items.push_back(item);
  }
  std::ranges::sort(items, [](const Item& a, const Item& b) {
    return a.lo < b.lo || (a.lo == b.lo && a.hi < b.hi);
  });
  T cur_hi = items[0].hi;
  const SimpleComparePredicate* best_hi = items[0].hi_pred;
  for (size_t k = 1; k < items.size(); ++k) {
    if (items[k].lo > cur_hi) {
      return false;
    }
    if (items[k].hi > cur_hi) {
      cur_hi = items[k].hi;
      best_hi = items[k].hi_pred;
    }
  }
  out_simple->push_back(*items[0].lo_pred);
  out_simple->push_back(*best_hi);
  return true;
}

bool TryCollapseContiguousIntervals(
    const std::vector<CompiledScanFilter::DisjunctiveBranch>& branches,
    const Schema& schema, std::vector<SimpleComparePredicate>* out_simple) {
  if (branches.size() < 2) {
    return false;
  }
  slot_t common_col = 0;
  bool is_dbl = false;
  for (size_t bi = 0; bi < branches.size(); ++bi) {
    const auto& br = branches[bi];
    if (!br.prefix_in.empty() || !br.prebuilt_membership.empty() ||
        !br.residual.empty() || br.simple.size() != 2) {
      return false;
    }
    const auto& p0 = br.simple[0];
    const auto& p1 = br.simple[1];
    if (p0.column_payload || p1.column_payload || p0.column != p1.column ||
        p0.column >= schema.ColumnCount()) {
      return false;
    }
    if (bi == 0) {
      common_col = p0.column;
      const Column& cmeta = schema.GetColumn(common_col);
      if (cmeta.IsUnsigned() || cmeta.IsInterval()) {
        return false;
      }
      if (cmeta.Type() == ValueType::kDouble) {
        is_dbl = true;
      } else if (cmeta.Type() != ValueType::kInt64 &&
                 cmeta.Type() != ValueType::kDate) {
        return false;
      }
    } else if (p0.column != common_col) {
      return false;
    }
  }
  if (is_dbl) {
    return TryMergeContiguousIntervals<double>(
        branches, out_simple,
        [](const SimpleComparePredicate& ge, const SimpleComparePredicate& le,
           double* lo, double* hi) {
          if (!ge.double_payload || !le.double_payload ||
              std::isnan(ge.double_constant) ||
              std::isnan(le.double_constant) ||
              ge.double_constant > le.double_constant) {
            return false;
          }
          *lo = ge.double_constant;
          *hi = le.double_constant;
          return true;
        });
  }
  return TryMergeContiguousIntervals<int64_t>(
      branches, out_simple,
      [](const SimpleComparePredicate& ge, const SimpleComparePredicate& le,
         int64_t* lo, int64_t* hi) {
        if (!ge.int_payload || !le.int_payload ||
            ge.int_constant > le.int_constant) {
          return false;
        }
        *lo = ge.int_constant;
        *hi = le.int_constant;
        return true;
      });
}

bool SchemaHasDuplicateNames(const Schema& schema) {
  std::unordered_set<std::string> seen_names;
  seen_names.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    if (!seen_names.insert(schema.GetColumn(i).Name().name).second) {
      return true;
    }
  }
  return false;
}

template <typename Node>
void CollectComponentSlots(const Node& node, const Schema& schema,
                           std::unordered_set<slot_t>* referenced,
                           bool* conservative) {
  for (const SimpleComparePredicate& p : node.simple) {
    referenced->insert(p.column);
    if (p.column_payload) {
      referenced->insert(p.right_column);
    }
  }
  for (const PrefixInPredicate& p : node.prefix_in) {
    referenced->insert(p.column);
  }
  for (const PrebuiltMembershipPredicate& p : node.prebuilt_membership) {
    referenced->insert(p.column);
    if (p.distinct_witness_minmax != nullptr) {
      referenced->insert(p.witness_column);
    }
    if (p.packed_pair_col2.has_value()) {
      referenced->insert(*p.packed_pair_col2);
    }
  }
  if constexpr (requires { node.prebuilt_scalar_compare; }) {
    for (const PrebuiltScalarComparePredicate& p :
         node.prebuilt_scalar_compare) {
      referenced->insert(p.column);
      referenced->insert(p.key_column);
    }
  }
  for (const Expression& expression : node.residual) {
    *conservative |=
        !CollectResidualColumnSlots(expression, schema, referenced);
  }
}

void OrderResidualsByCost(std::vector<Expression>* residual,
                          const Schema& schema) {
  if (residual->size() < 2 ||
      ::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_FILTER_ORDER")) {
    return;
  }
  const auto error_free = [&](const Expression& expr) -> bool {
    if (IsNonThrowingLocalFilter(expr, schema, nullptr)) {
      return true;
    }
    if (expr && expr->Type() == TypeTag::kFunctionCallExp) {
      const auto& call = expr->AsFunctionCallExpression();
      if (call.FuncName() == "regexp_contains" && call.Args().size() == 2 &&
          call.Args()[0] && call.Args()[0]->Type() == TypeTag::kColumnValue &&
          LocalColumnOffset(schema,
                            call.Args()[0]->AsColumnValue().GetColumnName())
              .has_value() &&
          call.Args()[1] && call.Args()[1]->Type() == TypeTag::kConstantValue) {
        const Value& pat = call.Args()[1]->AsConstantValue().GetValue();
        return pat.IsNull() ||
               (pat.type == ValueType::kVarChar &&
                CompileCheckedRegex(std::string(pat.value.varchar_value))
                    .HasValue());
      }
    }
    return false;
  };
  if (!std::ranges::all_of(*residual, error_free)) {
    return;
  }
  const auto cost = [&](const auto& self, const Expression& expr) -> int {
    if (!expr) {
      return 100;
    }
    if (expr->Type() == TypeTag::kUnaryExp) {
      return 1;
    }
    if (expr->Type() == TypeTag::kFunctionCallExp &&
        expr->AsFunctionCallExpression().FuncName() == "regexp_contains") {
      return 60;
    }
    if (expr->Type() == TypeTag::kInExp) {
      return 8;
    }
    if (expr->Type() == TypeTag::kBinaryExp) {
      const auto& b = expr->AsBinaryExpression();
      if (!b.Left() || !b.Right()) {
        return 100;
      }
      if (b.Op() == BinaryOperation::kLike ||
          b.Op() == BinaryOperation::kNotLike) {
        return 25;
      }
      if (b.Op() == BinaryOperation::kOr || b.Op() == BinaryOperation::kAnd) {
        return std::min(55, self(self, b.Left()) + self(self, b.Right()));
      }
      const TypeTag lt = b.Left()->ResultType(schema).GetType();
      const TypeTag rt = b.Right()->ResultType(schema).GetType();
      if (lt == TypeTag::kInteger || lt == TypeTag::kBigInt ||
          lt == TypeTag::kDate || rt == TypeTag::kInteger ||
          rt == TypeTag::kBigInt || rt == TypeTag::kDate) {
        return 2;
      }
      return (lt == TypeTag::kDouble || rt == TypeTag::kDouble) ? 3 : 6;
    }
    return 10;
  };
  std::stable_sort(residual->begin(), residual->end(),
                   [&](const Expression& a, const Expression& b) {
                     return cost(cost, a) < cost(cost, b);
                   });
}

CompiledScanFilter CompileScanFilterUncached(
    const std::vector<Expression>& predicates, const Schema& schema,
    const FilterCompileEnv* env) {
  CompiledScanFilter compiled;
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    if (schema.GetColumn(i).IsInterval()) {
      compiled.residual = predicates;
      return compiled;
    }
  }
  std::vector<CompiledScanFilter::DisjunctiveBranch> branches;
  bool seen_may_throw = false;
  for (const Expression& predicate : predicates) {
    if (!predicate) {
      continue;
    }
    if (seen_may_throw) {
      compiled.residual.push_back(predicate);
      continue;
    }
    if (std::optional<Value> decided = TryDecideConstantConjunct(predicate);
        decided.has_value()) {
      if (decided->IsNull() || !decided->Truthy()) {
        compiled.compile_decided_reject = true;
        break;
      }
      continue;
    }
    Expression eff_predicate = TryExpandConstantInList(predicate);
    if (eff_predicate != predicate &&
        eff_predicate->Type() == TypeTag::kBinaryExp &&
        eff_predicate->AsBinaryExpression().Op() == BinaryOperation::kAnd) {
      std::vector<SimpleComparePredicate> expanded_simples;
      bool all_simple = true;
      for (const Expression& sub : SplitConjuncts(eff_predicate)) {
        if (auto sc = TryCompileSimpleCompare(sub, schema)) {
          expanded_simples.push_back(std::move(*sc));
        } else {
          all_simple = false;
          break;
        }
      }
      if (all_simple && !expanded_simples.empty()) {
        for (auto& sc : expanded_simples) {
          compiled.simple.push_back(std::move(sc));
        }
        continue;
      }
      eff_predicate = predicate;
    }
    if (eff_predicate->Type() == TypeTag::kBinaryExp &&
        eff_predicate->AsBinaryExpression().Op() == BinaryOperation::kOr) {
      std::vector<Expression> disjuncts = SplitDisjuncts(eff_predicate);
      const bool had_query = ContainsQuery(eff_predicate);
      if (disjuncts.size() >= 2 && (!had_query || env != nullptr)) {
        bool all_branches_usable = true;
        std::vector<CompiledScanFilter::DisjunctiveBranch> new_branches;
        new_branches.reserve(disjuncts.size());
        for (const Expression& disjunct : disjuncts) {
          auto branch = CompileAndBranch(disjunct, schema, env);
          if ((had_query && std::ranges::any_of(branch.residual,
                                                [](const Expression& expr) {
                                                  return ContainsQuery(expr);
                                                })) ||
              std::ranges::any_of(branch.residual, [&](const Expression& expr) {
                return !AuditIsErrorFreePredicateForOrdering(expr, schema);
              })) {
            all_branches_usable = false;
            break;
          }
          if (branch.residual.size() == 1 &&
              branch.residual[0]->Type() == TypeTag::kInExp) {
            const Expression expanded_in =
                TryExpandConstantInList(branch.residual[0]);
            if (expanded_in != branch.residual[0] &&
                expanded_in->Type() == TypeTag::kBinaryExp &&
                expanded_in->AsBinaryExpression().Op() ==
                    BinaryOperation::kOr) {
              const std::vector<Expression> in_disjuncts =
                  SplitDisjuncts(expanded_in);
              if (new_branches.size() + in_disjuncts.size() <=
                  kMaxDisjunctiveBranches) {
                std::vector<SimpleComparePredicate> in_simples;
                in_simples.reserve(in_disjuncts.size());
                bool all_in_simple = true;
                for (const Expression& id : in_disjuncts) {
                  if (auto sc = TryCompileSimpleCompare(id, schema)) {
                    in_simples.push_back(std::move(*sc));
                  } else {
                    all_in_simple = false;
                    break;
                  }
                }
                if (all_in_simple && !in_simples.empty()) {
                  for (SimpleComparePredicate& sc : in_simples) {
                    CompiledScanFilter::DisjunctiveBranch sub_b;
                    sub_b.simple = branch.simple;
                    sub_b.simple.push_back(std::move(sc));
                    sub_b.prefix_in = branch.prefix_in;
                    sub_b.prebuilt_membership = branch.prebuilt_membership;
                    new_branches.push_back(std::move(sub_b));
                  }
                  continue;
                }
              }
            }
          }
          if (branch.simple.empty() && branch.prefix_in.empty() &&
              branch.prebuilt_membership.empty()) {
            all_branches_usable = false;
            break;
          }
          new_branches.push_back(std::move(branch));
        }
        if (all_branches_usable &&
            TryCollapseContiguousIntervals(new_branches, schema,
                                           &compiled.simple)) {
          continue;
        }
        const bool too_wide =
            !branches.empty() &&
            branches.size() * new_branches.size() > kMaxDisjunctiveBranches;
        if (all_branches_usable && !too_wide) {
          if (branches.empty()) {
            branches = std::move(new_branches);
          } else {
            std::vector<CompiledScanFilter::DisjunctiveBranch> crossed;
            crossed.reserve(branches.size() * new_branches.size());
            const auto append_vec = [](auto& dst, const auto& src) {
              dst.insert(dst.end(), src.begin(), src.end());
            };
            for (const auto& left : branches) {
              for (const auto& right : new_branches) {
                CompiledScanFilter::DisjunctiveBranch merged = left;
                append_vec(merged.simple, right.simple);
                append_vec(merged.prefix_in, right.prefix_in);
                append_vec(merged.prebuilt_membership,
                           right.prebuilt_membership);
                append_vec(merged.residual, right.residual);
                crossed.push_back(std::move(merged));
              }
            }
            branches = std::move(crossed);
          }
          continue;
        }
      }
    }
    CompileConjunctInto(eff_predicate, predicate, schema, env, &compiled,
                        &seen_may_throw);
  }
  compiled.disjunctive_branches = std::move(branches);
  {
    std::unordered_set<slot_t> referenced;
    referenced.reserve(schema.ColumnCount());
    bool conservative = SchemaHasDuplicateNames(schema);
    CollectComponentSlots(compiled, schema, &referenced, &conservative);
    for (const auto& branch : compiled.disjunctive_branches) {
      CollectComponentSlots(branch, schema, &referenced, &conservative);
    }
    for (slot_t i = 0; i < schema.ColumnCount(); ++i) {
      if (schema.GetColumn(i).IsUnsigned() &&
          (conservative || referenced.contains(i))) {
        compiled.needs_unsigned_tagging = true;
        compiled.unsigned_columns.push_back(i);
      }
    }
  }
  OrderResidualsByCost(&compiled.residual, schema);
  if (!compiled.residual.empty() && !compiled.residual_bytecode &&
      BytecodeEnabled() && !SchemaHasDuplicateNames(schema)) {
    if (auto bytecode =
            BytecodeCompiler::Compile(ConjoinAll(compiled.residual), schema,
                                      BytecodeCompiler::Context::kFilter)) {
      compiled.residual_bytecode = std::move(*bytecode);
    }
  }
  return compiled;
}

}  // namespace

bool IsNonThrowingScanFilter(const Expression& predicate,
                             const Schema& schema) {
  return IsNonThrowingLocalFilter(predicate, schema, nullptr);
}

CompiledScanFilter CompileScanFilter(const std::vector<Expression>& predicates,
                                     const Schema& schema,
                                     const FilterCompileEnv* env) {
  if (predicates.empty()) {
    return CompileScanFilterUncached(predicates, schema, env);
  }
  auto key = ScalarExpressionCacheKey(predicates, schema);
  if (!key) {
    return CompileScanFilterUncached(predicates, schema, env);
  }
  key->push_back(BytecodeEnabled() ? char{1} : char{0});
  key->push_back(
      ::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_FILTER_ORDER")
          ? char{1}
          : char{0});
  constexpr size_t kNumShards = 16;
  struct CacheShard {
    std::mutex mu;
    uint64_t env_gen{0};
    ProcessMemoryCharge charge{MemoryPoolKind::kColumnar};
    std::unordered_map<std::string, CompiledScanFilter> entries;

    void Clear(std::atomic<size_t>& total_charged) {
      const size_t freed = charge.Bytes();
      entries.clear();
      charge.ReleaseAll();
      if (freed > 0) {
        total_charged.fetch_sub(freed, std::memory_order_relaxed);
      }
    }
  };
  struct ScanFilterCache {
    std::array<CacheShard, kNumShards> shards;
    std::atomic<size_t> total_charged{0};
    ScopedReclaimHook reclaim_hook;

    ScanFilterCache()
        : reclaim_hook(ReclaimStage::kColumnar, [this](size_t) -> size_t {
            size_t total_freed = 0;
            for (CacheShard& shard : shards) {
              std::unique_lock<std::mutex> lk(shard.mu, std::try_to_lock);
              if (!lk.owns_lock() || shard.entries.empty()) {
                continue;
              }
              total_freed += shard.charge.Bytes();
              shard.Clear(total_charged);
            }
            return total_freed;
          }) {}
  };
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory)
  static auto* const cache = new ScanFilterCache();
  ProcessMemoryBudget& proc_budget = ProcessMemoryBudget::Global();
  const size_t shard_idx =
      static_cast<size_t>(Fnv1a64(*key)) & (kNumShards - 1);
  CacheShard& shard = cache->shards[shard_idx];
  const uint64_t gen = ::tinylamb::platform::EnvGeneration();
  {
    std::lock_guard<std::mutex> lk(shard.mu);
    if (shard.env_gen != gen || proc_budget.UnderMemoryPressure()) {
      shard.Clear(cache->total_charged);
      shard.env_gen = gen;
    } else if (auto found = shard.entries.find(*key);
               found != shard.entries.end()) {
      return found->second;
    }
  }
  std::vector<Expression> frozen;
  frozen.reserve(predicates.size());
  for (const auto& predicate : predicates) {
    frozen.push_back(FreezeScalarBindings(predicate));
  }
  auto filter = CompileScanFilterUncached(frozen, schema, env);
  // Prebuilt membership / scalar-compare sets are evaluated against the
  // compiling transaction's MVCC snapshot and must never be reused from the
  // process cache across transactions.
  const bool has_prebuilt =
      !filter.prebuilt_membership.empty() ||
      !filter.prebuilt_scalar_compare.empty() ||
      std::ranges::any_of(
          filter.disjunctive_branches,
          [](const CompiledScanFilter::DisjunctiveBranch& branch) {
            return !branch.prebuilt_membership.empty();
          });
  if (has_prebuilt) {
    return filter;
  }
  // Overcharge AST ownership by the key size, then account the expanded OR
  // branches separately: their cross-product can exceed the input AST size.
  size_t bytes = (key->capacity() * 64) + sizeof(CompiledScanFilter);
  const auto comparisons_bytes = [](const auto& comparisons) {
    size_t total = comparisons.capacity() * sizeof(SimpleComparePredicate);
    for (const auto& comparison : comparisons) {
      if (comparison.constant.type == ValueType::kVarChar) {
        total += (2 * comparison.constant.value.varchar_value.size()) + 32;
      }
    }
    return total;
  };
  bytes += comparisons_bytes(filter.simple);
  for (const auto& branch : filter.disjunctive_branches) {
    bytes += sizeof(branch) + comparisons_bytes(branch.simple);
  }
  const size_t query_cap =
      proc_budget.EffectivePoolMaxBytes(MemoryPoolKind::kColumnar);
  const size_t pool_limit =
      (proc_budget.Unlimited() || query_cap == 0)
          ? (size_t{2} << 20)
          : std::min(query_cap,
                     std::max<size_t>(size_t{64} << 10, query_cap / 32));
  const size_t limit = std::min(size_t{2} << 20, pool_limit);
  if (bytes > limit) {
    return filter;
  }
  std::lock_guard<std::mutex> lk(shard.mu);
  if (shard.env_gen != gen || proc_budget.UnderMemoryPressure()) {
    shard.Clear(cache->total_charged);
    shard.env_gen = gen;
  }
  if (shard.entries.contains(*key)) {
    return filter;
  }
  if (shard.entries.size() >= 16 ||
      cache->total_charged.load(std::memory_order_relaxed) > limit - bytes ||
      !shard.charge.TryAdd(bytes, /*respect_soft_limit=*/true)) {
    shard.Clear(cache->total_charged);
    if (cache->total_charged.load(std::memory_order_relaxed) > limit - bytes ||
        !shard.charge.TryAdd(bytes, /*respect_soft_limit=*/true)) {
      return filter;
    }
  }
  cache->total_charged.fetch_add(bytes, std::memory_order_relaxed);
  shard.entries.emplace(std::move(*key), filter);
  return filter;
}

bool MatchPrebuiltMembership(const Row& row,
                             const PrebuiltMembershipPredicate& pred) {
  if (pred.packed_pair_col2.has_value()) {
    if (pred.values == nullptr ||
        (pred.values->Empty() && !pred.contains_null)) {
      return pred.negated;
    }
    const slot_t c2 = *pred.packed_pair_col2;
    if (pred.column >= row.values_.size() || c2 >= row.values_.size()) {
      return pred.negated;
    }
    const Value& p0 = row[pred.column];
    const Value& p1 = row[c2];
    int64_t packed = 0;
    if (p0.IsNull() || p1.IsNull() || p0.type != pred.domain_type ||
        p1.type != pred.packed_pair_type2 || p0.IsUnsigned() ||
        p1.IsUnsigned() ||
        !PackInt32Pair(p0.value.int_value, p1.value.int_value, &packed)) {
      return pred.negated;
    }
    const bool found = pred.values->Contains(packed);
    return pred.negated ? !found : found;
  }
  if (pred.distinct_witness_minmax != nullptr) {
    if (pred.column >= row.values_.size() ||
        pred.witness_column >= row.values_.size()) {
      return pred.negated;
    }
    const Value& pk = row[pred.column];
    const Value& pw = row[pred.witness_column];
    if (pk.IsNull() || pw.IsNull() || pk.type != pred.domain_type ||
        pw.type != pred.witness_type || pk.IsUnsigned() || pw.IsUnsigned()) {
      return pred.negated;
    }
    const auto* mm = pred.distinct_witness_minmax->Find(pk.value.int_value);
    const int64_t ow = pw.value.int_value;
    const bool found = (mm != nullptr) && (mm->first != ow || mm->second != ow);
    return pred.negated ? !found : found;
  }
  if (pred.runtime_filter != nullptr) {
    const Value& probe = row[pred.column];
    if (probe.IsNull() || probe.type != pred.domain_type) {
      return false;
    }
    return !pred.runtime_filter->Reject(probe.value.int_value);
  }
  if (pred.string_values) {
    if (pred.string_values->empty() && !pred.contains_null) {
      return pred.negated;
    }
    const Value& probe = row[pred.column];
    if (probe.IsNull() || probe.type != ValueType::kVarChar) {
      return false;
    }
    bool found = false;
    if (!probe.IsCaseInsensitive() &&
        PlainStringComparable(probe.AsStringView())) {
      found = pred.string_values->contains(probe.AsStringView());
    } else {
      for (const auto& member : *pred.string_values) {
        auto equal = TryBinary(BinaryOperation::kEquals, probe,
                               Value(std::string(member)));
        if (equal.HasValue() && equal.Value().Truthy()) {
          found = true;
          break;
        }
      }
    }
    return found ? !pred.negated : !pred.contains_null && pred.negated;
  }
  const FlatIntSet& values = *pred.values;
  if (values.Empty() && !pred.contains_null) {
    return pred.negated;
  }
  const Value& probe = row[pred.column];
  if (probe.IsNull()) {
    return pred.existence && pred.negated;
  }
  if (probe.type != pred.domain_type) {
    return false;
  }
  return values.Contains(probe.value.int_value)
             ? !pred.negated
             : (!pred.contains_null && pred.negated);
}

bool MatchPrebuiltScalarCompare(const Row& row,
                                const PrebuiltScalarComparePredicate& pred,
                                Status* error) {
  const Value& key = row[pred.key_column];
  if (key.IsNull() || key.type != pred.key_type) {
    return false;
  }
  const auto it = pred.values->find(key.value.int_value);
  if (it == pred.values->end() || it->second.IsNull()) {
    return false;
  }
  const Value& probe = row[pred.column];
  if (probe.IsNull()) {
    return false;
  }
  return RecordExactEval(TryBinary(pred.op, probe, it->second), error);
}

namespace {

Expression ConjoinAll(const std::vector<Expression>& predicates) {
  Expression combined = predicates[0];
  for (size_t i = 1; i < predicates.size(); ++i) {
    combined =
        BinaryExpressionExp(combined, BinaryOperation::kAnd, predicates[i]);
  }
  return combined;
}

const Row& TagUnsignedRow(const Row& row, const CompiledScanFilter& filter,
                          Row& scratch) {
  if (!filter.needs_unsigned_tagging) {
    return row;  // NOLINT(bugprone-return-const-ref-from-parameter)
  }
  scratch = row;
  for (slot_t i : filter.unsigned_columns) {
    if (i < static_cast<slot_t>(scratch.Count()) &&
        scratch[i].type == ValueType::kInt64 && !scratch[i].IsUnsigned()) {
      scratch[i] = scratch[i].WithUnsigned();
    }
  }
  return scratch;
}

// Returns 0 = reject, 1 = accept, 2 = raise occurred (error recorded when
// `!defer_on_error`? For top-level MatchScanFilter we want commutative error
// tolerance across `simple`/`scalar`, so `record_all_errors` accumulates into
// `out_error` without returning early!).
template <typename Node>
int MatchFixedNode(const Row& match_row, const Node& node,
                   bool continue_on_error, Status* out_error) {
  for (const SimpleComparePredicate& pred : node.simple) {
    Status pred_error{Status::kSuccess};
    if (!MatchSimpleCompare(match_row, pred, &pred_error)) {
      if (!pred_error.ok()) {
        if (out_error != nullptr && out_error->ok()) {
          *out_error = std::move(pred_error);
        }
        if (!continue_on_error) {
          return 2;
        }
        continue;
      }
      return 0;
    }
  }
  for (const PrefixInPredicate& pred : node.prefix_in) {
    if (!MatchPrefixIn(match_row, pred)) {
      return 0;
    }
  }
  for (const PrebuiltMembershipPredicate& pred : node.prebuilt_membership) {
    if (!MatchPrebuiltMembership(match_row, pred)) {
      return 0;
    }
  }
  if constexpr (requires { node.prebuilt_scalar_compare; }) {
    for (const PrebuiltScalarComparePredicate& pred :
         node.prebuilt_scalar_compare) {
      Status pred_error{Status::kSuccess};
      if (!MatchPrebuiltScalarCompare(match_row, pred, &pred_error)) {
        if (!pred_error.ok()) {
          if (out_error != nullptr && out_error->ok()) {
            *out_error = std::move(pred_error);
          }
          if (!continue_on_error) {
            return 2;
          }
          continue;
        }
        return 0;
      }
    }
  }
  return (out_error != nullptr && !out_error->ok()) ? 2 : 1;
}

}  // namespace

bool MatchScanFilter(const Row& row, const Schema& schema,
                     const CompiledScanFilter& filter, const Scope* outer,
                     TransactionContext& context, const CteMap& ctes,
                     Status* error, ColumnLookupCache* lookup_cache) {
  if (filter.compile_decided_reject) {
    return false;
  }
  Row tagged;
  const Row& match_row = TagUnsignedRow(row, filter, tagged);
  Status simple_error{Status::kSuccess};
  if (MatchFixedNode(match_row, filter, /*continue_on_error=*/true,
                     &simple_error) == 0) {
    return false;
  }
  const auto record_error = [&](Status status) {
    if (!status.ok() && error != nullptr && error->ok()) {
      *error = std::move(status);
    }
  };
  if (!filter.disjunctive_branches.empty()) {
    bool any_branch_passed = false;
    Status first_branch_error{Status::kSuccess};
    for (const auto& branch : filter.disjunctive_branches) {
      Status branch_error{Status::kSuccess};
      const int fixed =
          MatchFixedNode(match_row, branch,
                         /*continue_on_error=*/false, &branch_error);
      bool branch_ok = (fixed == 1);
      if (branch_ok && !branch.residual.empty()) {
        Scope scope{.row = &match_row,
                    .schema = &schema,
                    .outer = outer,
                    .lookup_cache = lookup_cache};
        Status branch_res_err{Status::kSuccess};
        for (const Expression& predicate : branch.residual) {
          StatusOr<Value> res =
              TryEvaluate(predicate, scope, nullptr, context, ctes);
          if (!res.HasValue()) {
            if (branch_res_err.ok()) {
              branch_res_err = res.GetStatus();
            }
            continue;
          }
          if (!Truthy(res.Value())) {
            branch_ok = false;
            branch_res_err = Status{Status::kSuccess};
            break;
          }
        }
        if (!branch_res_err.ok()) {
          branch_ok = false;
          if (first_branch_error.ok()) {
            first_branch_error = std::move(branch_res_err);
          }
        }
      }
      if (!branch_error.ok() && first_branch_error.ok()) {
        first_branch_error = std::move(branch_error);
      }
      if (branch_ok) {
        any_branch_passed = true;
        break;
      }
    }
    if (!any_branch_passed) {
      record_error(std::move(first_branch_error));
      return false;
    }
  }
  if (filter.residual.empty()) {
    if (!simple_error.ok()) {
      record_error(std::move(simple_error));
      return false;
    }
    return true;
  }
  Status residual_error{Status::kSuccess};
  if (filter.residual_bytecode) {
    StatusOr<Value> result =
        TryEvaluateRowAuto(*filter.residual_bytecode, match_row);
    if (result.HasValue()) {
      const bool matches = !result.Value().IsNull() && result.Value().Truthy();
      if (matches && !simple_error.ok()) {
        record_error(std::move(simple_error));
        return false;
      }
      return matches;
    }
    residual_error = result.GetStatus();
  }
  Scope scope{.row = &match_row,
              .schema = &schema,
              .outer = outer,
              .lookup_cache = lookup_cache};
  for (const Expression& predicate : filter.residual) {
    StatusOr<Value> res = TryEvaluate(predicate, scope, nullptr, context, ctes);
    if (!res.HasValue()) {
      if (residual_error.ok()) {
        residual_error = res.GetStatus();
      }
      continue;
    }
    if (!Truthy(res.Value())) {
      return false;
    }
  }
  if (!residual_error.ok()) {
    record_error(std::move(residual_error));
    return false;
  }
  if (!simple_error.ok()) {
    record_error(std::move(simple_error));
    return false;
  }
  return true;
}

std::vector<NullPeekCompare> BuildNullPeeks(
    const CompiledScanFilter& filter, const Schema& projected_schema,
    const std::vector<slot_t>* projection, const Schema& full_schema) {
  const auto collect = [&](const std::vector<Expression>& residuals) {
    std::vector<NullPeekCompare> out;
    out.reserve(residuals.size());
    for (const Expression& residual : residuals) {
      Expression expression = residual;
      bool negated = false;
      while (expression && expression->Type() == TypeTag::kUnaryExp &&
             expression->AsUnaryExpression().Op() == UnaryOperation::kNot) {
        negated = !negated;
        expression = expression->AsUnaryExpression().Child();
      }
      if (!expression || expression->Type() != TypeTag::kUnaryExp) {
        continue;
      }
      const auto& unary = expression->AsUnaryExpression();
      if ((unary.Op() != UnaryOperation::kIsNull &&
           unary.Op() != UnaryOperation::kIsNotNull) ||
          !unary.Child() || unary.Child()->Type() != TypeTag::kColumnValue) {
        continue;
      }
      const auto column = LocalColumnOffset(
          projected_schema, unary.Child()->AsColumnValue().GetColumnName());
      const auto full = column && *column < projected_schema.ColumnCount()
                            ? ResolveFullSlot(*column, projection, full_schema)
                            : std::nullopt;
      if (!full) {
        continue;
      }
      out.push_back(
          {*full, (unary.Op() == UnaryOperation::kIsNull) != negated});
    }
    return out;
  };
  std::vector<NullPeekCompare> null_tests = collect(filter.residual);
  const bool residual_fully_covered =
      null_tests.size() == filter.residual.size();
  // An OR-decomposed conjunct lives in one branch's residual, and a row may
  // survive through any other branch, so only a test carried by EVERY branch
  // is implied by the disjunction. Fold that intersection in to reject such
  // rows before decode; callers equate the returned size with
  // residual.size(), so restrict the fold to the already-fully-covered case
  // and let it opt out of the residual-skip shortcut instead of risking a
  // coincidental size match.
  if (residual_fully_covered && !filter.disjunctive_branches.empty()) {
    const auto same_test = [](const NullPeekCompare& a,
                              const NullPeekCompare& b) {
      return a.column == b.column && a.expect_null == b.expect_null;
    };
    std::vector<NullPeekCompare> common =
        collect(filter.disjunctive_branches.front().residual);
    for (size_t b = 1;
         b < filter.disjunctive_branches.size() && !common.empty(); ++b) {
      const auto branch_tests =
          collect(filter.disjunctive_branches[b].residual);
      std::erase_if(common, [&](const NullPeekCompare& t) {
        return !std::ranges::any_of(
            branch_tests,
            [&](const NullPeekCompare& o) { return same_test(t, o); });
      });
    }
    for (const NullPeekCompare& t : common) {
      if (!std::ranges::any_of(null_tests, [&](const NullPeekCompare& o) {
            return same_test(t, o);
          })) {
        null_tests.push_back(t);
      }
    }
  }
  return null_tests;
}

std::vector<IntegerPeekCompare> BuildIntegerPeeks(
    const CompiledScanFilter& filter, const std::vector<slot_t>* projection,
    const Schema& full_schema) {
  const auto signed_payload = [&](const SimpleComparePredicate& pred) {
    if (pred.constant.IsUnsigned()) {
      return false;
    }
    if (pred.int_payload) {
      return true;
    }
    if (!pred.date_string_payload) {
      return false;
    }
    const auto full = ResolveFullSlot(pred.column, projection, full_schema);
    return full && full_schema.GetColumn(*full).Type() == ValueType::kDate &&
           !full_schema.GetColumn(*full).IsUnsigned();
  };
  std::vector<IntegerPeekCompare> peeks;
  peeks.reserve(filter.simple.size());
  const auto push_peek = [&](slot_t col, BinaryOperation op, int64_t val) {
    const auto full = ResolveFullSlot(col, projection, full_schema);
    if (!full) {
      return;
    }
    const Column& sc = full_schema.GetColumn(*full);
    if (!sc.IsUnsigned() &&
        (sc.Type() == ValueType::kInt64 || sc.Type() == ValueType::kDate)) {
      peeks.push_back({*full, op, val});
    }
  };
  for (const SimpleComparePredicate& pred : filter.simple) {
    if (signed_payload(pred)) {
      push_peek(pred.column, pred.op, pred.int_constant);
    }
  }
  if (!filter.disjunctive_branches.empty()) {
    std::unordered_set<slot_t> visited;
    visited.reserve(filter.disjunctive_branches.front().simple.size());
    constexpr int64_t kMin = std::numeric_limits<int64_t>::min();
    constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
    for (const auto& candidate : filter.disjunctive_branches.front().simple) {
      if (!signed_payload(candidate) ||
          !visited.insert(candidate.column).second) {
        continue;
      }
      int64_t low = kMax;
      int64_t high = kMin;
      for (const auto& branch : filter.disjunctive_branches) {
        int64_t blow = kMin;
        int64_t bhigh = kMax;
        for (const auto& pred : branch.simple) {
          if (pred.column != candidate.column || !signed_payload(pred)) {
            continue;
          }
          if (pred.op == BinaryOperation::kEquals ||
              pred.op == BinaryOperation::kGreaterThan ||
              pred.op == BinaryOperation::kGreaterThanEquals) {
            blow = std::max(blow, pred.int_constant);
          }
          if (pred.op == BinaryOperation::kEquals ||
              pred.op == BinaryOperation::kLessThan ||
              pred.op == BinaryOperation::kLessThanEquals) {
            bhigh = std::min(bhigh, pred.int_constant);
          }
        }
        low = std::min(low, blow);
        high = std::max(high, bhigh);
      }
      if (low != kMin) {
        push_peek(candidate.column, BinaryOperation::kGreaterThanEquals, low);
      }
      if (high != kMax) {
        push_peek(candidate.column, BinaryOperation::kLessThanEquals, high);
      }
    }
  }
  return peeks;
}

WorkerScanFilterPrograms CompileWorkerFilter(const CompiledScanFilter& filter,
                                             const Schema& schema) {
  WorkerScanFilterPrograms programs;
  const bool has_branch_residual =
      std::ranges::any_of(filter.disjunctive_branches,
                          [](const auto& b) { return !b.residual.empty(); });
  if (filter.residual.empty() && !has_branch_residual) {
    programs.complete = true;
    return programs;
  }
  if (!BytecodeEnabled() || SchemaHasDuplicateNames(schema)) {
    return programs;
  }
  auto compile_res = [&](const std::vector<Expression>& exprs, auto& dst) {
    auto compiled = BytecodeCompiler::CompileRowCached(
        ConjoinAll(exprs), schema, BytecodeCompiler::Context::kFilter);
    if (!compiled) {
      return false;
    }
    dst = std::move(*compiled);
    return true;
  };
  if (!filter.residual.empty()) {
    if (filter.residual_bytecode) {
      programs.residual = *filter.residual_bytecode;
    } else if (!compile_res(filter.residual, programs.residual)) {
      return programs;
    }
  }
  if (!filter.disjunctive_branches.empty()) {
    programs.branch_residuals.resize(filter.disjunctive_branches.size());
    for (size_t b = 0; b < filter.disjunctive_branches.size(); ++b) {
      const auto& branch = filter.disjunctive_branches[b];
      if (!branch.residual.empty() &&
          !compile_res(branch.residual, programs.branch_residuals[b])) {
        return programs;
      }
    }
  }
  programs.complete = true;
  return programs;
}

int MatchScanFilterWorker(const Row& row, const Schema& /*schema*/,
                          const CompiledScanFilter& filter,
                          const WorkerScanFilterPrograms& programs) {
  if (filter.compile_decided_reject) {
    return 0;
  }
  Row tagged;
  const Row& match_row = TagUnsignedRow(row, filter, tagged);
  Status dummy_err{Status::kSuccess};
  const int top = MatchFixedNode(match_row, filter,
                                 /*continue_on_error=*/false, &dummy_err);
  if (top != 1) {
    return top;
  }
  auto eval_prog = [&](const auto& opt) {
    if (!opt.has_value()) {
      return 2;
    }
    StatusOr<Value> decided = TryEvaluateRowAuto(*opt, match_row);
    return decided.HasValue() ? (Truthy(decided.Value()) ? 1 : 0) : 2;
  };
  if (!filter.disjunctive_branches.empty()) {
    bool any_branch_passed = false;
    for (size_t b = 0; b < filter.disjunctive_branches.size(); ++b) {
      const auto& branch = filter.disjunctive_branches[b];
      Status branch_err{Status::kSuccess};
      const int fixed = MatchFixedNode(match_row, branch, false, &branch_err);
      if (fixed == 2) {
        return 2;
      }
      int verdict = fixed;
      if (verdict == 1 && !branch.residual.empty()) {
        verdict = b < programs.branch_residuals.size()
                      ? eval_prog(programs.branch_residuals[b])
                      : 2;
        if (verdict == 2) {
          return 2;
        }
      }
      if (verdict == 1) {
        any_branch_passed = true;
        break;
      }
    }
    if (!any_branch_passed) {
      return 0;
    }
  }
  return filter.residual.empty() ? 1 : eval_prog(programs.residual);
}

}  // namespace tinylamb::relational_detail
