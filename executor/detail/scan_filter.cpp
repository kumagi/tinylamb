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
#include <ranges>
#include <span>
#include <string>
#include <string_view>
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
#include "common/value_type.hpp"
#include "database/transaction_context.hpp"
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
#include "expression/proto_text.hpp"
#include "expression/rewrite.hpp"
#include "expression/statement.hpp"
#include "expression/unary_expression.hpp"
#include "index/index_scan_iterator.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "table/tlcs_file.hpp"
#include "type/column_name.hpp"
#include "type/date.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb::relational_detail {
bool ColumnarSnapshotGuard::Clean(const Transaction& txn) noexcept {
  return !txn.IsFailed() && (txn.IsReadOnly() || txn.WriteSetEmpty()) &&
         !txn.HasAnyPageVersionChains();
}

bool ColumnarSnapshotGuard::MatchesLayout(const Table& table) const noexcept {
  return generation == table.LayoutGeneration() &&
         first_pid == table.FirstPageId();
}

bool ColumnarSnapshotGuard::AllVisible(const Table& table,
                                       const Transaction& txn) const noexcept {
  return Clean(txn) && !table.RowsRewrittenInPlace() && MatchesLayout(table);
}

std::optional<uint64_t> SnapshotRowCount(const Table& table,
                                         const Transaction& txn) {
  const auto store = table.GetBackingTlcsStore();
  if (!store ||
      !ColumnarSnapshotGuard{store->LayoutGeneration(), store->FirstPageId()}
           .AllVisible(table, txn))
    return std::nullopt;
  return store->TotalRows();
}

namespace {

namespace rg = std::ranges;
using BO = BinaryOperation;
using Expr = Expression;
using Exprs = std::vector<Expression>;
using RT = ExecutionRuntime;
using Str = std::string;
using SV = std::string_view;
using TT = TypeTag;
using Txn = TransactionContext;
using VT = ValueType;
template <typename T>
using Opt = std::optional<T>;
template <typename T>
using Vec = std::vector<T>;

bool EnvOff(const char* name) { return ::tinylamb::platform::EnvTruthy(name); }

template <typename T, typename... Ts>
bool OneOf(T v, Ts... xs) {
  return ((v == xs) || ...);
}

BO FlipCompare(BO op) {
  switch (op) {
    case BO::kLessThan:
      return BO::kGreaterThan;
    case BO::kLessThanEquals:
      return BO::kGreaterThanEquals;
    case BO::kGreaterThan:
      return BO::kLessThan;
    case BO::kGreaterThanEquals:
      return BO::kLessThanEquals;
    default:
      return op;
  }
}

bool IsIntLike(const Value& v) {
  return v.type == VT::kInt64 || v.type == VT::kDate || v.type == VT::kTime;
}

bool IsNativeTemporal(VT t) {
  return OneOf(t, VT::kTimestamp, VT::kDatetime, VT::kTime, VT::kInterval);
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

bool IsConstantEvalSafe(const Expr& expr) {
  return expr && !ContainsVolatileCall(expr) && !ContainsParameterSlot(expr) &&
         !ContainsQuery(expr) && expr->TouchedColumns().empty();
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

Expr ConjoinAll(const Exprs& predicates) {
  Expr combined = predicates[0];
  for (size_t i = 1; i < predicates.size(); ++i) {
    combined = BinaryExpressionExp(combined, BO::kAnd, predicates[i]);
  }
  return combined;
}

std::shared_ptr<const BatchExpression> BindResidual(const Exprs& predicates,
                                                    const Schema& schema) {
  auto program =
      std::make_shared<const BatchExpression>(ConjoinAll(predicates), schema);
  return program->Empty() ? nullptr : program;
}

}  // namespace

StatusOr<bool> EvaluateConjunctsTolerant(
    const Exprs& conjuncts,
    const std::function<StatusOr<Value>(const Expr&)>& eval) {
  Status first_error{Status::kSuccess};
  for (const Expr& conjunct : conjuncts) {
    if (!conjunct) {
      continue;
    }
    StatusOr<Value> res = eval(conjunct);
    if (!res.HasValue()) {
      if (BatchExpression::MustAbort(res.GetStatus())) return res.GetStatus();
      if (first_error.ok()) {
        first_error = res.GetStatus();
      }
      continue;
    }
    if (res.Value().IsNull() || !res.Value().Truthy()) {
      return false;
    }
  }
  if (!first_error.ok()) {
    return first_error;
  }
  return true;
}

bool FastLikeMatch(SV value, SV pattern) {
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
    if (left.type == right.type && IsIntLike(left)) {
      if (left.IsUnsigned() || right.IsUnsigned()) {
        return RecordExactEval(TryBinary(pred.op, left, right), error);
      }
      return ComparePositional(pred.op, left.value.int_value,
                               right.value.int_value);
    }
    if (left.type == right.type &&
        OneOf(left.type, VT::kTimestamp, VT::kDatetime)) {
      return ComparePositional(pred.op, left.value.timestamp_value,
                               right.value.timestamp_value);
    }
    if (left.type == VT::kVarChar && right.type == VT::kVarChar &&
        !left.IsCaseInsensitive() && !right.IsCaseInsensitive() &&
        !left.IsInterval() && !right.IsInterval() &&
        !(LooksLikeTimestampText(left.value.varchar_value) &&
          LooksLikeTimestampText(right.value.varchar_value))) {
      return ComparePositional(pred.op, left.value.varchar_value,
                               right.value.varchar_value);
    }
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
  if (pred.plain_string_payload && value.type == VT::kVarChar) {
    if (value.IsCaseInsensitive() || value.IsInterval()) {
      return RecordExactEval(TryBinary(pred.op, value, pred.constant), error);
    }
    return ComparePositional(pred.op, value.value.varchar_value,
                             pred.constant.value.varchar_value);
  }
  if (IsIntLike(value) && (value.IsUnsigned() || pred.constant.IsUnsigned())) {
    return RecordExactEval(TryBinary(pred.op, value, pred.constant), error);
  }
  if (value.type == VT::kDate && pred.constant.type == VT::kVarChar) {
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
  if (value.type == VT::kVarChar && pred.constant.type == VT::kVarChar) {
    if (OneOf(pred.op, BO::kLike, BO::kNotLike) &&
        !HasTrailingUnescapedBackslash(pred.constant.value.varchar_value)) {
      const SV pattern = pred.constant.value.varchar_value;
      const bool ci =
          value.IsCaseInsensitive() || pred.constant.IsCaseInsensitive();
      if (!ci) {
        const bool matched = FastLikeMatch(value.value.varchar_value, pattern);
        return pred.op == BO::kLike ? matched : !matched;
      }
      if (!HasUnescapedLikeUnderscore(pattern)) {
        const bool matched = FastLikeMatch(FoldCase(value.value.varchar_value),
                                           FoldCase(pattern));
        return pred.op == BO::kLike ? matched : !matched;
      }
    }
    return RecordExactEval(TryBinary(pred.op, value, pred.constant), error);
  }
  if (pred.int_payload && value.type == pred.constant.type &&
      IsIntLike(value)) {
    return ComparePositional(pred.op, value.value.int_value, pred.int_constant);
  }
  if (pred.timestamp_payload && value.type == pred.constant.type &&
      OneOf(value.type, VT::kTimestamp, VT::kDatetime)) {
    return ComparePositional(pred.op, value.value.timestamp_value,
                             pred.constant.value.timestamp_value);
  }
  if (pred.double_payload && value.type == VT::kDouble) {
    return ComparePositional(pred.op, value.value.double_value,
                             pred.double_constant);
  }
  if (value.type == VT::kNumeric || pred.constant.type == VT::kNumeric) {
    return RecordExactEval(TryBinary(pred.op, value, pred.constant), error);
  }
  if (value.type == pred.constant.type && IsIntLike(value)) {
    return ComparePositional(pred.op, value.value.int_value,
                             pred.constant.value.int_value);
  }
  if (IsNativeTemporal(value.type) || IsNativeTemporal(pred.constant.type)) {
    return RecordExactEval(TryBinary(pred.op, value, pred.constant), error);
  }
  const auto as_double = [](const Value& v) -> Opt<double> {
    return v.type == VT::kDouble
               ? Opt<double>(v.value.double_value)
               : (v.type == VT::kInt64
                      ? Opt<double>(static_cast<double>(v.value.int_value))
                      : std::nullopt);
  };
  if (const auto ld = as_double(value), rd = as_double(pred.constant);
      ld && rd) {
    return ComparePositional(pred.op, *ld, *rd);
  }
  return false;
}

Opt<SimpleComparePredicate> TryCompileSimpleCompare(const Expr& predicate,
                                                    const Schema& schema) {
  if (!predicate || predicate->Type() != TT::kBinaryExp ||
      !predicate->AsBinaryExpression().Left() ||
      !predicate->AsBinaryExpression().Right()) {
    return std::nullopt;
  }
  ExpressionRewriter rewriter(
      ContainsNotOfOrderedDoubleComparison(predicate, schema)
          ? NotComparisonFreeRules()
          : ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);
  StatusOr<Expr> folded_or = rewriter.TryRewrite(predicate);
  if (!folded_or.HasValue()) {
    return std::nullopt;
  }
  Expr folded = folded_or.MoveValue();
  if (!folded || folded->Type() != TT::kBinaryExp) {
    return std::nullopt;
  }
  const BinaryExpression& binary = folded->AsBinaryExpression();
  const bool is_like = OneOf(binary.Op(), BO::kLike, BO::kNotLike);
  if ((!IsComparison(binary.Op()) && !is_like) ||
      EncodeBinaryCollationOverride(binary.Left().get(), binary.Right().get(),
                                    schema) != 0) {
    return std::nullopt;
  }
  Expr column = binary.Left();
  Expr constant = binary.Right();
  BO op = binary.Op();
  const auto try_fold_const = [](Expr* expr_ptr) {
    const Expr& expr = *expr_ptr;
    if (!expr || expr->Type() == TT::kConstantValue ||
        expr->Type() == TT::kColumnValue || !IsConstantEvalSafe(expr)) {
      return;
    }
    if (StatusOr<Value> val = expr->TryEvaluate(Row(), Schema());
        val.HasValue()) {
      *expr_ptr = ConstantValueExp(val.MoveValue());
    }
  };
  try_fold_const(&column);
  try_fold_const(&constant);
  if (!column || !constant) {
    return std::nullopt;
  }
  if (!is_like && column->Type() == TT::kConstantValue &&
      OneOf(constant->Type(), TT::kColumnValue, TT::kFunctionCallExp)) {
    std::swap(column, constant);
    op = FlipCompare(op);
  }
  if (!is_like && column->Type() == TT::kFunctionCallExp &&
      constant->Type() == TT::kConstantValue &&
      !ContainsParameterSlot(column) && !ContainsParameterSlot(constant)) {
    const auto& fn = column->AsFunctionCallExpression();
    const auto& args = fn.Args();
    if ((fn.FuncName() == "coalesce" || fn.FuncName() == "ifnull") &&
        args.size() == 2 && args[0]->Type() == TT::kColumnValue &&
        args[1]->Type() == TT::kConstantValue) {
      const auto slot =
          LocalColumnOffset(schema, args[0]->AsColumnValue().GetColumnName());
      const Value& fallback = args[1]->AsConstantValue().GetValue();
      const Value& threshold = constant->AsConstantValue().GetValue();
      if (slot) {
        const auto& physical = schema.GetColumn(*slot);
        if (!physical.IsUnsigned() &&
            OneOf(physical.Type(), VT::kInt64, VT::kDouble) &&
            (fallback.IsNull() ||
             (fallback.type == physical.Type() && !fallback.IsUnsigned())) &&
            !threshold.IsUnsigned() &&
            OneOf(threshold.type, VT::kInt64, VT::kDouble)) {
          auto verdict = TryBinary(op, fallback, threshold);
          if (verdict.HasValue() && !Truthy(verdict.Value())) {
            column = args[0];
          }
        }
      }
    }
  }
  if (!is_like && !EnvOff("TINYLAMB_DISABLE_COLCOL_COMPARE") &&
      column->Type() == TT::kColumnValue &&
      constant->Type() == TT::kColumnValue) {
    const auto l_off =
        LocalColumnOffset(schema, column->AsColumnValue().GetColumnName());
    const auto r_off =
        LocalColumnOffset(schema, constant->AsColumnValue().GetColumnName());
    if (!l_off || !r_off) {
      return std::nullopt;
    }
    const VT lt = schema.GetColumn(*l_off).Type();
    const VT rt = schema.GetColumn(*r_off).Type();
    if (lt != rt || !OneOf(lt, VT::kInt64, VT::kDate, VT::kTime, VT::kTimestamp,
                           VT::kDatetime, VT::kDouble, VT::kVarChar)) {
      return std::nullopt;
    }
    SimpleComparePredicate compiled;
    compiled.column = static_cast<slot_t>(*l_off);
    compiled.op = op;
    compiled.column_payload = true;
    compiled.right_column = static_cast<slot_t>(*r_off);
    return compiled;
  }
  if (column->Type() != TT::kColumnValue ||
      constant->Type() != TT::kConstantValue) {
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
  const Column& target_col = schema.GetColumn(*offset);
  const VT col_type = target_col.Type();
  const VT const_type = compiled.constant.type;
  const auto is_num = [](VT t) {
    return OneOf(t, VT::kInt64, VT::kDouble, VT::kNumeric);
  };
  if ((IsNativeTemporal(col_type) || IsNativeTemporal(const_type)) &&
      col_type != const_type) {
    return std::nullopt;
  }
  if ((col_type == VT::kDate && is_num(const_type)) ||
      (const_type == VT::kDate && is_num(col_type)) ||
      (is_num(col_type) && const_type == VT::kVarChar) ||
      (col_type == VT::kVarChar &&
       (is_num(const_type) || const_type == VT::kDate))) {
    return std::nullopt;
  }
  if (is_like && const_type == VT::kVarChar &&
      HasTrailingUnescapedBackslash(compiled.constant.value.varchar_value)) {
    return std::nullopt;
  }
  if (col_type == VT::kDate && const_type == VT::kVarChar) {
    const StatusOr<int64_t> parsed =
        TryParseDateDays(compiled.constant.value.varchar_value);
    if (!parsed.HasValue()) {
      return std::nullopt;
    }
    compiled.int_constant = parsed.Value();
    compiled.date_string_payload = true;
  }
  if (!is_like && compiled.constant.IsInterval() && col_type == VT::kVarChar) {
    return std::nullopt;
  }
  if (is_like) {
    if (col_type != VT::kVarChar || const_type != VT::kVarChar ||
        HasUnescapedLikeUnderscore(compiled.constant.value.varchar_value)) {
      return std::nullopt;
    }
    return compiled;
  }
  if (const_type == VT::kInt64 && col_type == VT::kDouble &&
      !target_col.IsUnsigned() && !compiled.constant.IsUnsigned() &&
      compiled.constant.value.int_value >= -(int64_t{1} << 53) &&
      compiled.constant.value.int_value <= (int64_t{1} << 53)) {
    compiled.double_payload = true;
    compiled.double_constant =
        static_cast<double>(compiled.constant.value.int_value);
    compiled.constant = Value(compiled.double_constant);
  } else if (OneOf(const_type, VT::kInt64, VT::kDate, VT::kTime)) {
    compiled.int_payload = true;
    compiled.int_constant = compiled.constant.value.int_value;
  } else if (OneOf(const_type, VT::kTimestamp, VT::kDatetime)) {
    compiled.timestamp_payload = true;
  } else if (const_type == VT::kDouble) {
    const double d = compiled.constant.value.double_value;
    bool translated = false;
    if (col_type == VT::kInt64 && !target_col.IsUnsigned() &&
        std::isfinite(d) && d >= -static_cast<double>(int64_t{1} << 52) &&
        d <= static_cast<double>(int64_t{1} << 52)) {
      const auto fl = static_cast<int64_t>(std::floor(d));
      const auto cl = static_cast<int64_t>(std::ceil(d));
      if (fl == cl || OneOf(op, BO::kGreaterThan, BO::kGreaterThanEquals,
                            BO::kLessThan, BO::kLessThanEquals)) {
        if (fl != cl) {
          compiled.op = OneOf(op, BO::kGreaterThan, BO::kGreaterThanEquals)
                            ? BO::kGreaterThan
                            : BO::kLessThanEquals;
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
  } else if (const_type == VT::kVarChar &&
             !compiled.constant.IsCaseInsensitive() &&
             PlainStringComparable(compiled.constant.value.varchar_value)) {
    compiled.plain_string_payload = true;
  }
  if (!compiled.int_payload && !compiled.double_payload &&
      !compiled.plain_string_payload && !compiled.date_string_payload &&
      !compiled.timestamp_payload && !compiled.column_payload) {
    return std::nullopt;
  }
  return compiled;
}

namespace {

Opt<VT> StaticOperandType(const Expr& operand, const Schema& schema) {
  if (!operand) {
    return std::nullopt;
  }
  if (operand->Type() == TT::kConstantValue) {
    return operand->AsConstantValue().GetValue().type;
  }
  if (operand->Type() == TT::kColumnValue) {
    const auto off =
        LocalColumnOffset(schema, operand->AsColumnValue().GetColumnName());
    return off ? Opt<VT>(schema.GetColumn(*off).Type()) : std::nullopt;
  }
  if (!ContainsAggregate(operand) && IsConstantEvalSafe(operand)) {
    if (StatusOr<Value> val = operand->TryEvaluate(Row(), Schema());
        val.HasValue()) {
      return val.Value().type;
    }
  }
  return std::nullopt;
}

constexpr size_t kMaxDisjunctiveBranches = 128;

}  // namespace

bool IsNonThrowingScanComparison(const Expr& predicate, const Schema& schema) {
  if (!predicate || predicate->Type() != TT::kBinaryExp) {
    return false;
  }
  const BinaryExpression& binary = predicate->AsBinaryExpression();
  const auto left = StaticOperandType(binary.Left(), schema);
  const auto right = StaticOperandType(binary.Right(), schema);
  if (!left || !right) {
    return false;
  }
  const bool numeric_cross = (*left == VT::kInt64 && *right == VT::kDouble) ||
                             (*left == VT::kDouble && *right == VT::kInt64);
  if (*left != *right && *left != VT::kNull && *right != VT::kNull &&
      !numeric_cross) {
    return false;
  }
  const auto scalar = [](VT t) {
    return OneOf(t, VT::kNull, VT::kInt64, VT::kDate, VT::kTime, VT::kTimestamp,
                 VT::kDatetime, VT::kDouble, VT::kVarChar);
  };
  return scalar(*left) && scalar(*right) &&
         TryCompileSimpleCompare(predicate, schema).has_value();
}

namespace {

void FinalizeIntSet(FlatIntSet* values, bool any_k, int64_t min_k,
                    int64_t max_k, size_t fallback_reserve) {
  if (!any_k || !values->TryReserveDense(min_k, max_k)) {
    values->Reserve(fallback_reserve);
  }
}

bool AddStringMember(const Value& v, MembershipStringSet* out,
                     bool* contains_null) {
  if (v.IsNull()) {
    *contains_null = true;
    return true;
  }
  if (v.type != VT::kVarChar || v.Collation() != 0 ||
      !PlainStringComparable(v.AsStringView())) {
    return false;
  }
  out->emplace(v.AsStringView());
  return true;
}

Opt<PrebuiltMembershipPredicate> TryCompilePrebuiltMembership(
    const Expr& /*predicate*/, const Schema& /*schema*/, Txn& /*context*/,
    const CteMap& /*ctes*/, bool /*allow_grouped_override*/ = false) {
  return std::nullopt;
}

bool IsNonThrowingLocalFilter(  // NOLINT(misc-no-recursion)
    const Expr& expr, const Schema& local_schema, bool* simple_ok) {
  if (!expr) {
    return false;
  }
  if (IsNonThrowingScanComparison(expr, local_schema)) {
    return true;
  }
  if (simple_ok != nullptr) {
    *simple_ok = false;
  }
  if (expr->Type() == TT::kUnaryExp) {
    const auto& unary = expr->AsUnaryExpression();
    return OneOf(unary.Op(), UnaryOperation::kIsNull,
                 UnaryOperation::kIsNotNull) &&
           unary.Child() && unary.Child()->Type() == TT::kColumnValue &&
           LocalColumnOffset(local_schema,
                             unary.Child()->AsColumnValue().GetColumnName())
               .has_value();
  }
  if (expr->Type() == TT::kInExp) {
    const auto& in = expr->AsInExpression();
    if (!in.child_ || in.child_->Type() != TT::kColumnValue ||
        in.list_.empty()) {
      return false;
    }
    const auto offset = LocalColumnOffset(
        local_schema, in.child_->AsColumnValue().GetColumnName());
    if (!offset) {
      return false;
    }
    const VT col_type = local_schema.GetColumn(*offset).Type();
    if (!OneOf(col_type, VT::kInt64, VT::kDate, VT::kTime, VT::kTimestamp,
               VT::kDatetime, VT::kInterval, VT::kDouble, VT::kVarChar)) {
      return false;
    }
    return rg::all_of(in.list_, [&](const Expr& item) {
      if (!item || item->Type() != TT::kConstantValue) {
        return false;
      }
      const VT it = item->AsConstantValue().GetValue().type;
      return it == VT::kNull || it == col_type ||
             (col_type == VT::kDouble && it == VT::kInt64) ||
             (col_type == VT::kInt64 && it == VT::kDouble);
    });
  }
  if (expr->Type() != TT::kBinaryExp) {
    return false;
  }
  const auto& binary = expr->AsBinaryExpression();
  if (OneOf(binary.Op(), BO::kAnd, BO::kOr)) {
    return IsNonThrowingLocalFilter(binary.Left(), local_schema, nullptr) &&
           IsNonThrowingLocalFilter(binary.Right(), local_schema, nullptr);
  }
  if (OneOf(binary.Op(), BO::kLike, BO::kNotLike)) {
    if (!binary.Left() || binary.Left()->Type() != TT::kColumnValue ||
        !binary.Right() || binary.Right()->Type() != TT::kConstantValue) {
      return false;
    }
    const auto offset = LocalColumnOffset(
        local_schema, binary.Left()->AsColumnValue().GetColumnName());
    if (!offset) {
      return false;
    }
    const Column& col = local_schema.GetColumn(*offset);
    if (col.Type() != VT::kVarChar || col.IsInterval()) {
      return false;
    }
    const Value& pat = binary.Right()->AsConstantValue().GetValue();
    return pat.type == VT::kNull ||
           (pat.type == VT::kVarChar && !pat.IsCaseInsensitive() &&
            !HasTrailingUnescapedBackslash(pat.value.varchar_value));
  }
  if (!IsComparison(binary.Op())) {
    return false;
  }
  const Expr* col_side = nullptr;
  const Expr* const_side = nullptr;
  if (binary.Left() && binary.Left()->Type() == TT::kColumnValue) {
    col_side = &binary.Left();
    const_side = &binary.Right();
  } else if (binary.Right() && binary.Right()->Type() == TT::kColumnValue) {
    col_side = &binary.Right();
    const_side = &binary.Left();
  } else {
    return false;
  }
  const auto col_off = LocalColumnOffset(
      local_schema, (*col_side)->AsColumnValue().GetColumnName());
  Opt<VT> const_type;
  if (*const_side) {
    if ((*const_side)->Type() == TT::kConstantValue) {
      const_type = (*const_side)->AsConstantValue().GetValue().type;
    } else if (!ContainsAggregate(*const_side) &&
               IsConstantEvalSafe(*const_side)) {
      if (StatusOr<Value> ev = (*const_side)->TryEvaluate(Row(), Schema());
          ev.HasValue()) {
        const_type = ev.Value().type;
      }
    }
  }
  if (!col_off.has_value() || !const_type.has_value()) {
    return false;
  }
  const VT col_type = local_schema.GetColumn(*col_off).Type();
  const VT rhs_type = *const_type;
  return rhs_type == col_type || rhs_type == VT::kNull ||
         (col_type == VT::kDouble && rhs_type == VT::kInt64) ||
         (col_type == VT::kInt64 && rhs_type == VT::kDouble);
}

template <typename T>
void SortUnique(Vec<T>& v) {
  rg::sort(v);
  v.erase(rg::unique(v).begin(), v.end());
}

struct CorrelatedPair {
  BO op{BO::kEquals};
  Expr local_expr;
  ColumnName outer_name;
};

template <typename Fn>
bool ForEachSignedIntCell(const Relation& rel, slot_t col, VT expected_t,
                          bool check_collation, Fn&& fn) {
  return rg::all_of(rel.InMemoryRows(), [&](const Row& r) {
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
bool ForEachSignedIntPair(const Relation& rel, slot_t c0, VT t0, slot_t c1,
                          VT t1, Fn&& fn) {
  return rg::all_of(rel.InMemoryRows(), [&](const Row& row) {
    if (c0 >= row.values_.size() || c1 >= row.values_.size()) {
      return false;
    }
    const Value& v0 = row.values_[c0];
    const Value& v1 = row.values_[c1];
    if (v0.IsNull() || v1.IsNull()) {
      return true;
    }
    if (v0.type != t0 || v0.IsUnsigned() || v1.type != t1 || v1.IsUnsigned()) {
      return false;
    }
    fn(v0.value.int_value, v1.value.int_value);
    return true;
  });
}

Opt<slot_t> ResolveFullSlot(slot_t col, const Vec<slot_t>* projection,
                            const Schema& full_schema) {
  if (projection != nullptr && col >= projection->size()) {
    return std::nullopt;
  }
  const slot_t full = projection != nullptr ? (*projection)[col] : col;
  return full < full_schema.ColumnCount() ? Opt<slot_t>(full) : std::nullopt;
}

Opt<PrebuiltMembershipPredicate> TryCompilePrebuiltExists(
    const Expr& /*predicate*/, const Schema& /*schema*/,
    const FilterCompileEnv& /*env*/) {
  return std::nullopt;
}

bool ExtractUnaryNotIn(const Expr& expr, const InExpression** in_ptr,
                       bool* negated) {
  if (!expr) {
    return false;
  }
  if (expr->Type() == TT::kInExp) {
    *negated = false;
    *in_ptr = &expr->AsInExpression();
    return true;
  }
  if (expr->Type() == TT::kUnaryExp &&
      expr->AsUnaryExpression().Op() == UnaryOperation::kNot &&
      expr->AsUnaryExpression().Child() &&
      expr->AsUnaryExpression().Child()->Type() == TT::kInExp) {
    *negated = true;
    *in_ptr = &expr->AsUnaryExpression().Child()->AsInExpression();
    return true;
  }
  return false;
}

Expr TryExpandConstantInList(const Expr& expr) {
  bool negated = false;
  const InExpression* in_ptr = nullptr;
  constexpr size_t kMaxInListDisjunctiveExpansion = 8;
  if (!ExtractUnaryNotIn(expr, &in_ptr, &negated) || !in_ptr->child_ ||
      in_ptr->child_->Type() != TT::kColumnValue || in_ptr->list_.empty() ||
      in_ptr->list_.size() > kMaxInListDisjunctiveExpansion) {
    return expr;
  }
  Exprs constants;
  constants.reserve(in_ptr->list_.size());
  for (const Expr& item : in_ptr->list_) {
    auto value = TryDecideConstantConjunct(item);
    if (!value || value->IsNull()) {
      return expr;
    }
    constants.push_back(ConstantValueExp(*value));
  }
  const BO eq_op = negated ? BO::kNotEquals : BO::kEquals;
  const BO join_op = negated ? BO::kAnd : BO::kOr;
  Expr acc = BinaryExpressionExp(in_ptr->child_, eq_op, constants[0]);
  for (size_t i = 1; i < constants.size(); ++i) {
    acc = BinaryExpressionExp(
        std::move(acc), join_op,
        BinaryExpressionExp(in_ptr->child_, eq_op, constants[i]));
  }
  return acc;
}

Opt<PrebuiltMembershipPredicate> TryCompileConstantInMembership(
    const Expr& predicate, const Schema& schema) {
  bool negated = false;
  const InExpression* in_ptr = nullptr;
  if (!ExtractUnaryNotIn(predicate, &in_ptr, &negated) || !in_ptr->child_ ||
      in_ptr->child_->Type() != TT::kColumnValue || in_ptr->list_.size() < 2) {
    return std::nullopt;
  }
  const auto offset = LocalColumnOffset(
      schema, in_ptr->child_->AsColumnValue().GetColumnName());
  if (!offset) {
    return std::nullopt;
  }
  const Column& probe_col = schema.GetColumn(*offset);
  const VT probe_type = probe_col.Type();
  if (probe_col.IsInterval() || probe_col.IsUnsigned() ||
      !OneOf(probe_type, VT::kInt64, VT::kDate, VT::kTime, VT::kVarChar)) {
    return std::nullopt;
  }
  PrebuiltMembershipPredicate compiled;
  compiled.column = static_cast<slot_t>(*offset);
  compiled.negated = negated;
  compiled.domain_type = probe_type;
  compiled.existence = false;
  const auto extract_const = [](const Expr& item) -> Opt<Value> {
    return (item && item->Type() == TT::kConstantValue)
               ? Opt<Value>(item->AsConstantValue().GetValue())
               : TryDecideConstantConjunct(item);
  };
  if (probe_type == VT::kVarChar) {
    auto strings = std::make_shared<MembershipStringSet>();
    strings->reserve(in_ptr->list_.size());
    for (const Expr& item : in_ptr->list_) {
      Opt<Value> val = extract_const(item);
      if (!val.has_value() ||
          !AddStringMember(*val, strings.get(), &compiled.contains_null)) {
        return std::nullopt;
      }
    }
    compiled.string_values = std::move(strings);
    return compiled;
  }
  auto values = std::make_shared<FlatIntSet>();
  Vec<int64_t> int_vals;
  int_vals.reserve(in_ptr->list_.size());
  int64_t min_v = std::numeric_limits<int64_t>::max();
  int64_t max_v = std::numeric_limits<int64_t>::min();
  bool any_k = false;
  for (const Expr& item : in_ptr->list_) {
    Opt<Value> val = extract_const(item);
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
    FinalizeIntSet(values.get(), any_k, min_v, max_v, int_vals.size());
    for (int64_t v : int_vals) {
      values->Insert(v);
    }
    if (!negated && any_k) {
      compiled.min_int = min_v;
      compiled.max_int = max_v;
    }
  }
  compiled.values = std::move(values);
  return compiled;
}

template <typename Target>
void CompileConjunctInto(const Expr& compile_expr, const Expr& residual_expr,
                         const Schema& schema, const FilterCompileEnv* env,
                         Target* target, bool* seen_may_throw) {
  if (auto simple = TryCompileSimpleCompare(compile_expr, schema)) {
    target->simple.push_back(std::move(*simple));
    return;
  }
  if (compile_expr && compile_expr->Type() == TT::kUnaryExp &&
      compile_expr->AsUnaryExpression().Op() == UnaryOperation::kIsNotNull &&
      compile_expr->AsUnaryExpression().Child() &&
      compile_expr->AsUnaryExpression().Child()->Type() == TT::kColumnValue) {
    if (const auto off =
            LocalColumnOffset(schema, compile_expr->AsUnaryExpression()
                                          .Child()
                                          ->AsColumnValue()
                                          .GetColumnName());
        off.has_value()) {
      target->not_null_columns.push_back(static_cast<slot_t>(*off));
      return;
    }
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
  }
  target->residual.push_back(residual_expr);
  if (!AuditIsErrorFreePredicateForOrdering(residual_expr, schema)) {
    *seen_may_throw = true;
  }
}

bool TryCompileAllSimple(const Exprs& exprs, const Schema& schema,
                         Vec<SimpleComparePredicate>* out) {
  out->reserve(exprs.size());
  for (const Expr& e : exprs) {
    auto sc = TryCompileSimpleCompare(e, schema);
    if (!sc) {
      return false;
    }
    out->push_back(std::move(*sc));
  }
  return !out->empty();
}

CompiledScanFilter::DisjunctiveBranch CompileAndBranch(
    const Expr& and_expr, const Schema& schema, const FilterCompileEnv* env) {
  CompiledScanFilter::DisjunctiveBranch branch;
  bool seen_may_throw = false;
  for (const Expr& raw : SplitConjuncts(and_expr)) {
    const Expr expanded =
        (raw && raw->Type() == TT::kUnaryExp &&
         raw->AsUnaryExpression().Op() == UnaryOperation::kNot)
            ? TryExpandConstantInList(raw)
            : raw;
    for (const Expr& conjunct : SplitConjuncts(expanded)) {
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

Opt<Value> TryDecideConstantConjunct(const Expr& predicate) {
  if (!predicate || !IsConstantEvalSafe(predicate)) {
    return std::nullopt;
  }
  StatusOr<Value> decided = predicate->TryEvaluate(Row(), Schema());
  return decided.HasValue() ? Opt<Value>(decided.MoveValue()) : std::nullopt;
}

namespace {

bool CollectResidualColumnSlots(  // NOLINT(misc-no-recursion)
    const Expr& expression, const Schema& schema,
    std::unordered_set<slot_t>* slots) {
  if (!expression) {
    return true;
  }
  if (expression->Type() == TT::kColumnValue) {
    const auto offset =
        LocalColumnOffset(schema, expression->AsColumnValue().GetColumnName());
    if (!offset) {
      return false;
    }
    slots->insert(*offset);
    return true;
  }
  return !rg::any_of(ExpressionChildren(expression), [&](const Expr& child) {
    return !CollectResidualColumnSlots(child, schema, slots);
  });
}

template <typename T>
bool TryMergeContiguousIntervals(
    const Vec<CompiledScanFilter::DisjunctiveBranch>& branches,
    slot_t common_col, Vec<SimpleComparePredicate>* out_simple,
    Vec<slot_t>* out_not_null, auto&& extract_value) {
  struct Item {
    bool has_lo{false};
    bool lo_inc{false};
    T lo{};
    const SimpleComparePredicate* lo_pred{nullptr};
    bool has_hi{false};
    bool hi_inc{false};
    T hi{};
    const SimpleComparePredicate* hi_pred{nullptr};
  };
  Vec<Item> items;
  items.reserve(branches.size());
  for (const auto& br : branches) {
    Item item;
    for (const SimpleComparePredicate& p : br.simple) {
      T val{};
      if (!extract_value(p, &val)) {
        return false;
      }
      if (p.op == BO::kGreaterThanEquals || p.op == BO::kGreaterThan) {
        if (item.has_lo) {
          return false;
        }
        item.has_lo = true;
        item.lo_inc = (p.op == BO::kGreaterThanEquals);
        item.lo = val;
        item.lo_pred = &p;
      } else if (p.op == BO::kLessThanEquals || p.op == BO::kLessThan) {
        if (item.has_hi) {
          return false;
        }
        item.has_hi = true;
        item.hi_inc = (p.op == BO::kLessThanEquals);
        item.hi = val;
        item.hi_pred = &p;
      } else {
        return false;
      }
    }
    if (item.has_lo && item.has_hi &&
        (item.lo > item.hi ||
         (item.lo == item.hi && (!item.lo_inc || !item.hi_inc)))) {
      return false;
    }
    items.push_back(item);
  }
  rg::sort(items, [](const Item& a, const Item& b) {
    if (a.has_lo != b.has_lo) {
      return !a.has_lo;
    }
    if (a.has_lo) {
      if (a.lo != b.lo) {
        return a.lo < b.lo;
      }
      if (a.lo_inc != b.lo_inc) {
        return a.lo_inc;
      }
    }
    if (a.has_hi != b.has_hi) {
      return a.has_hi;
    }
    if (a.has_hi && a.hi != b.hi) {
      return a.hi < b.hi;
    }
    return a.has_hi && !a.hi_inc && b.hi_inc;
  });
  Item cur = items[0];
  for (size_t k = 1; k < items.size(); ++k) {
    const Item& next = items[k];
    if (cur.has_hi && next.has_lo) {
      const bool touches = next.lo < cur.hi ||
                           (next.lo == cur.hi && (cur.hi_inc || next.lo_inc));
      if (!touches) {
        return false;
      }
    }
    if (!next.has_hi) {
      cur.has_hi = false;
      cur.hi_inc = false;
      cur.hi_pred = nullptr;
    } else if (cur.has_hi &&
               (next.hi > cur.hi ||
                (next.hi == cur.hi && next.hi_inc && !cur.hi_inc))) {
      cur.hi = next.hi;
      cur.hi_inc = next.hi_inc;
      cur.hi_pred = next.hi_pred;
    }
  }
  if (!cur.has_lo && !cur.has_hi) {
    // For DOUBLE, out_not_null is null because NaN fails every ordered
    // comparison and must not collapse to IS NOT NULL.
    if (out_not_null == nullptr) {
      return false;
    }
    if (rg::find(*out_not_null, common_col) == out_not_null->end()) {
      out_not_null->push_back(common_col);
    }
    return true;
  }
  if (cur.has_lo) {
    out_simple->push_back(*cur.lo_pred);
  }
  if (cur.has_hi) {
    out_simple->push_back(*cur.hi_pred);
  }
  return true;
}

bool TryCollapseContiguousIntervals(
    const Vec<CompiledScanFilter::DisjunctiveBranch>& branches,
    const Schema& schema, Vec<SimpleComparePredicate>* out_simple,
    Vec<slot_t>* out_not_null) {
  if (branches.size() < 2) {
    return false;
  }
  slot_t common_col = 0;
  bool is_dbl = false;
  for (size_t bi = 0; bi < branches.size(); ++bi) {
    const auto& br = branches[bi];
    if (!br.prebuilt_membership.empty() || !br.not_null_columns.empty() ||
        !br.residual.empty() || br.simple.empty() || br.simple.size() > 2) {
      return false;
    }
    for (size_t pi = 0; pi < br.simple.size(); ++pi) {
      const auto& p = br.simple[pi];
      if (p.column_payload || p.constant.IsNull() ||
          p.column >= schema.ColumnCount()) {
        return false;
      }
      if (bi == 0 && pi == 0) {
        common_col = p.column;
        const Column& cmeta = schema.GetColumn(common_col);
        if (cmeta.IsUnsigned() || cmeta.IsInterval()) {
          return false;
        }
        if (cmeta.Type() == VT::kDouble) {
          is_dbl = true;
        } else if (!OneOf(cmeta.Type(), VT::kInt64, VT::kDate, VT::kTime)) {
          return false;
        }
      } else if (p.column != common_col) {
        return false;
      }
    }
  }
  if (is_dbl) {
    return TryMergeContiguousIntervals<double>(
        branches, common_col, out_simple, /*out_not_null=*/nullptr,
        [](const SimpleComparePredicate& p, double* out) {
          if (!p.double_payload || std::isnan(p.double_constant)) {
            return false;
          }
          *out = p.double_constant;
          return true;
        });
  }
  return TryMergeContiguousIntervals<int64_t>(
      branches, common_col, out_simple, out_not_null,
      [](const SimpleComparePredicate& p, int64_t* out) {
        if (!p.int_payload || p.constant.IsUnsigned()) {
          return false;
        }
        *out = p.int_constant;
        return true;
      });
}

bool SchemaHasDuplicateNames(const Schema& schema) {
  std::unordered_set<Str> seen_names;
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
  for (const PrebuiltMembershipPredicate& p : node.prebuilt_membership) {
    referenced->insert(p.column);
    if (p.distinct_witness_minmax != nullptr) {
      referenced->insert(p.witness_column);
    }
    if (p.packed_pair_col2.has_value()) {
      referenced->insert(*p.packed_pair_col2);
    }
  }
  for (const Expr& e : node.residual) {
    *conservative |= !CollectResidualColumnSlots(e, schema, referenced);
  }
}

void OrderResidualsByCost(Exprs* residual, const Schema& schema) {
  if (residual->size() < 2 || EnvOff("TINYLAMB_DISABLE_FILTER_ORDER")) {
    return;
  }
  const auto error_free = [&](const Expr& expr) -> bool {
    if (IsNonThrowingLocalFilter(expr, schema, nullptr)) {
      return true;
    }
    if (expr && expr->Type() == TT::kFunctionCallExp) {
      const auto& call = expr->AsFunctionCallExpression();
      if (call.FuncName() == "regexp_contains" && call.Args().size() == 2 &&
          call.Args()[0] && call.Args()[0]->Type() == TT::kColumnValue &&
          LocalColumnOffset(schema,
                            call.Args()[0]->AsColumnValue().GetColumnName())
              .has_value() &&
          call.Args()[1] && call.Args()[1]->Type() == TT::kConstantValue) {
        const Value& pat = call.Args()[1]->AsConstantValue().GetValue();
        return pat.IsNull() ||
               (pat.type == VT::kVarChar &&
                CompileCheckedRegex(Str(pat.value.varchar_value)).HasValue());
      }
    }
    return false;
  };
  if (!rg::all_of(*residual, error_free)) {
    return;
  }
  const auto cost = [&](const auto& self, const Expr& expr) -> int {
    if (!expr) {
      return 100;
    }
    if (expr->Type() == TT::kUnaryExp) {
      return 1;
    }
    if (expr->Type() == TT::kFunctionCallExp &&
        expr->AsFunctionCallExpression().FuncName() == "regexp_contains") {
      return 60;
    }
    if (expr->Type() == TT::kInExp) {
      return 8;
    }
    if (expr->Type() == TT::kBinaryExp) {
      const auto& b = expr->AsBinaryExpression();
      if (!b.Left() || !b.Right()) {
        return 100;
      }
      if (OneOf(b.Op(), BO::kLike, BO::kNotLike)) {
        return 25;
      }
      if (OneOf(b.Op(), BO::kOr, BO::kAnd)) {
        return std::min(55, self(self, b.Left()) + self(self, b.Right()));
      }
      const TT lt = b.Left()->ResultType(schema).GetType();
      const TT rt = b.Right()->ResultType(schema).GetType();
      if (OneOf(lt, TT::kInteger, TT::kBigInt, TT::kDate, TT::kTime) ||
          OneOf(rt, TT::kInteger, TT::kBigInt, TT::kDate, TT::kTime)) {
        return 2;
      }
      return (OneOf(lt, TT::kDouble, TT::kTimestamp, TT::kDatetime) ||
              OneOf(rt, TT::kDouble, TT::kTimestamp, TT::kDatetime))
                 ? 3
                 : 6;
    }
    return 10;
  };
  std::stable_sort(residual->begin(), residual->end(),
                   [&](const Expr& a, const Expr& b) {
                     return cost(cost, a) < cost(cost, b);
                   });
}

CompiledScanFilter CompileScanFilterUncached(const Exprs& predicates,
                                             const Schema& schema,
                                             const FilterCompileEnv* env,
                                             bool compile_residual) {
  CompiledScanFilter compiled;
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    // Legacy kVarChar-tagged INTERVAL columns bail out to avoid string
    // predicate confusion; native kInterval is rejected per-predicate above.
    if (schema.GetColumn(i).IsInterval()) {
      compiled.residual = predicates;
      return compiled;
    }
  }
  Vec<CompiledScanFilter::DisjunctiveBranch> branches;
  bool seen_may_throw = false;
  for (const Expr& predicate : predicates) {
    if (!predicate) {
      continue;
    }
    if (seen_may_throw) {
      compiled.residual.push_back(predicate);
      continue;
    }
    if (Opt<Value> decided = TryDecideConstantConjunct(predicate);
        decided.has_value()) {
      if (decided->IsNull() || !decided->Truthy()) {
        compiled.compile_decided_reject = true;
        break;
      }
      continue;
    }
    Expr eff_predicate = TryExpandConstantInList(predicate);
    if (eff_predicate != predicate && eff_predicate->Type() == TT::kBinaryExp &&
        eff_predicate->AsBinaryExpression().Op() == BO::kAnd) {
      Vec<SimpleComparePredicate> expanded_simples;
      if (TryCompileAllSimple(SplitConjuncts(eff_predicate), schema,
                              &expanded_simples)) {
        for (auto& sc : expanded_simples) {
          compiled.simple.push_back(std::move(sc));
        }
        continue;
      }
      eff_predicate = predicate;
    }
    if (eff_predicate->Type() == TT::kBinaryExp &&
        eff_predicate->AsBinaryExpression().Op() == BO::kOr) {
      Exprs disjuncts = SplitDisjuncts(eff_predicate);
      const bool had_query = ContainsQuery(eff_predicate);
      if (disjuncts.size() >= 2 && (!had_query || env != nullptr)) {
        bool all_branches_usable = true;
        Vec<CompiledScanFilter::DisjunctiveBranch> new_branches;
        new_branches.reserve(disjuncts.size());
        for (const Expr& disjunct : disjuncts) {
          auto branch = CompileAndBranch(disjunct, schema, env);
          if ((had_query &&
               rg::any_of(branch.residual,
                          [](const Expr& e) { return ContainsQuery(e); })) ||
              rg::any_of(branch.residual, [&](const Expr& e) {
                return !AuditIsErrorFreePredicateForOrdering(e, schema);
              })) {
            all_branches_usable = false;
            break;
          }
          if (branch.residual.size() == 1 &&
              branch.residual[0]->Type() == TT::kInExp) {
            const Expr expanded_in =
                TryExpandConstantInList(branch.residual[0]);
            if (expanded_in != branch.residual[0] &&
                expanded_in->Type() == TT::kBinaryExp &&
                expanded_in->AsBinaryExpression().Op() == BO::kOr) {
              const Exprs in_disjuncts = SplitDisjuncts(expanded_in);
              Vec<SimpleComparePredicate> in_simples;
              if (new_branches.size() + in_disjuncts.size() <=
                      kMaxDisjunctiveBranches &&
                  TryCompileAllSimple(in_disjuncts, schema, &in_simples)) {
                for (SimpleComparePredicate& sc : in_simples) {
                  CompiledScanFilter::DisjunctiveBranch sub_b;
                  sub_b.simple = branch.simple;
                  sub_b.simple.push_back(std::move(sc));
                  sub_b.prebuilt_membership = branch.prebuilt_membership;
                  sub_b.not_null_columns = branch.not_null_columns;
                  new_branches.push_back(std::move(sub_b));
                }
                continue;
              }
            }
          }
          if (branch.simple.empty() && branch.prebuilt_membership.empty() &&
              branch.not_null_columns.empty()) {
            all_branches_usable = false;
            break;
          }
          new_branches.push_back(std::move(branch));
        }
        if (all_branches_usable && TryCollapseContiguousIntervals(
                                       new_branches, schema, &compiled.simple,
                                       &compiled.not_null_columns)) {
          continue;
        }
        if (eff_predicate != predicate) {
          if (auto const_mem =
                  TryCompileConstantInMembership(predicate, schema)) {
            compiled.prebuilt_membership.push_back(std::move(*const_mem));
            continue;
          }
        }
        const bool too_wide =
            !branches.empty() &&
            branches.size() * new_branches.size() > kMaxDisjunctiveBranches;
        if (all_branches_usable && !too_wide) {
          if (branches.empty()) {
            branches = std::move(new_branches);
          } else {
            Vec<CompiledScanFilter::DisjunctiveBranch> crossed;
            crossed.reserve(branches.size() * new_branches.size());
            const auto append_vec = [](auto& dst, const auto& src) {
              dst.insert(dst.end(), src.begin(), src.end());
            };
            for (const auto& left : branches) {
              for (const auto& right : new_branches) {
                CompiledScanFilter::DisjunctiveBranch merged = left;
                append_vec(merged.simple, right.simple);
                append_vec(merged.prebuilt_membership,
                           right.prebuilt_membership);
                append_vec(merged.not_null_columns, right.not_null_columns);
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
  if (compile_residual && !compiled.residual.empty() &&
      !SchemaHasDuplicateNames(schema))
    compiled.residual_program = BindResidual(compiled.residual, schema);
  return compiled;
}

}  // namespace

bool IsNonThrowingScanFilter(const Expr& predicate, const Schema& schema) {
  return IsNonThrowingLocalFilter(predicate, schema, nullptr);
}

CompiledScanFilter CompileScanFilter(const Exprs& predicates,
                                     const Schema& schema,
                                     const FilterCompileEnv* env,
                                     bool compile_residual) {
  compile_residual = compile_residual && BytecodeEnabled();
  if (predicates.empty()) {
    return CompileScanFilterUncached(predicates, schema, env, compile_residual);
  }
  auto key = ScalarExpressionCacheKey(predicates, schema);
  if (!key) {
    return CompileScanFilterUncached(predicates, schema, env, compile_residual);
  }
  key->push_back(compile_residual ? char{1} : char{0});
  key->push_back(EnvOff("TINYLAMB_DISABLE_FILTER_ORDER") ? char{1} : char{0});
  constexpr size_t kNumShards = 16;
  struct CacheShard {
    std::mutex mu;
    uint64_t env_gen{0};
    ProcessMemoryCharge charge{MemoryPoolKind::kColumnar};
    std::unordered_map<Str, CompiledScanFilter> entries;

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
    std::scoped_lock lk(shard.mu);
    if (shard.env_gen != gen || proc_budget.UnderMemoryPressure()) {
      shard.Clear(cache->total_charged);
      shard.env_gen = gen;
    } else if (auto found = shard.entries.find(*key);
               found != shard.entries.end()) {
      return found->second;
    }
  }
  Exprs frozen;
  frozen.reserve(predicates.size());
  for (const auto& predicate : predicates) {
    frozen.push_back(FreezeScalarBindings(predicate));
  }
  auto filter =
      CompileScanFilterUncached(frozen, schema, env, compile_residual);
  const bool has_prebuilt =
      !filter.prebuilt_membership.empty() ||
      rg::any_of(filter.disjunctive_branches,
                 [](const CompiledScanFilter::DisjunctiveBranch& b) {
                   return !b.prebuilt_membership.empty();
                 });
  if (has_prebuilt) {
    return filter;
  }
  size_t bytes = (key->capacity() * 64) + sizeof(CompiledScanFilter);
  const auto comparisons_bytes = [](const auto& comparisons) {
    size_t total = comparisons.capacity() * sizeof(SimpleComparePredicate);
    for (const auto& c : comparisons) {
      if (c.constant.type == VT::kVarChar) {
        total += (2 * c.constant.value.varchar_value.size()) + 32;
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
  std::scoped_lock lk(shard.mu);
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
    return !probe.IsNull() && probe.type == pred.domain_type &&
           !pred.runtime_filter->Reject(probe.value.int_value);
  }
  if (pred.string_values) {
    if (pred.string_values->empty() && !pred.contains_null) {
      return pred.negated;
    }
    const Value& probe = row[pred.column];
    if (probe.IsNull() || probe.type != VT::kVarChar) {
      return false;
    }
    bool found = false;
    if (!probe.IsCaseInsensitive() &&
        PlainStringComparable(probe.AsStringView())) {
      found = pred.string_values->contains(probe.AsStringView());
    } else {
      for (const auto& member : *pred.string_values) {
        auto equal = TryBinary(BO::kEquals, probe, Value(Str(member)));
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

namespace {

const Row& TagUnsignedRow(const Row& row, const CompiledScanFilter& filter,
                          Row& scratch) {
  if (!filter.needs_unsigned_tagging) {
    return row;  // NOLINT(bugprone-return-const-ref-from-parameter)
  }
  scratch = row;
  for (slot_t i : filter.unsigned_columns) {
    if (i < static_cast<slot_t>(scratch.Count()) &&
        scratch[i].type == VT::kInt64 && !scratch[i].IsUnsigned()) {
      scratch[i] = scratch[i].WithUnsigned();
    }
  }
  return scratch;
}

template <typename Node>
int MatchFixedNode(const Row& match_row, const Node& node,
                   bool continue_on_error, Status* out_error) {
  const auto check_pred = [&](auto&& fn) -> int {
    Status pred_error{Status::kSuccess};
    if (!fn(&pred_error)) {
      if (!pred_error.ok()) {
        if (out_error != nullptr && out_error->ok()) {
          *out_error = std::move(pred_error);
        }
        return continue_on_error ? 1 : 2;
      }
      return 0;
    }
    return -1;
  };
  for (slot_t col : node.not_null_columns) {
    if (col >= static_cast<slot_t>(match_row.Count()) ||
        match_row[col].IsNull()) {
      return 0;
    }
  }
  for (const SimpleComparePredicate& pred : node.simple) {
    const int rc = check_pred(
        [&](Status* err) { return MatchSimpleCompare(match_row, pred, err); });
    if (rc >= 0 && (!continue_on_error || rc == 0)) {
      return rc;
    }
  }
  for (const PrebuiltMembershipPredicate& pred : node.prebuilt_membership) {
    if (!MatchPrebuiltMembership(match_row, pred)) {
      return 0;
    }
  }
  return (out_error != nullptr && !out_error->ok()) ? 2 : 1;
}

}  // namespace

bool MatchScanFilter(const Row& row, const Schema& schema,
                     const CompiledScanFilter& filter, const Scope* outer,
                     Txn& context, const CteMap& ctes, Status* error,
                     ColumnLookupCache* lookup_cache) {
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
  const Scope scope{.row = &match_row,
                    .schema = &schema,
                    .outer = outer,
                    .lookup_cache = lookup_cache};
  const auto eval_residuals = [&](const Exprs& preds, Status* err) -> bool {
    for (const Expr& predicate : preds) {
      StatusOr<Value> res =
          TryEvaluate(predicate, scope, nullptr, context, ctes);
      if (!res.HasValue()) {
        if (err->ok()) {
          *err = res.GetStatus();
        }
        continue;
      }
      if (!Truthy(res.Value())) {
        *err = Status{Status::kSuccess};
        return false;
      }
    }
    return err->ok();
  };
  if (!filter.disjunctive_branches.empty()) {
    bool any_branch_passed = false;
    Status first_branch_error{Status::kSuccess};
    for (const auto& branch : filter.disjunctive_branches) {
      Status branch_error{Status::kSuccess};
      bool branch_ok =
          MatchFixedNode(match_row, branch, false, &branch_error) == 1;
      if (branch_ok && !branch.residual.empty()) {
        Status branch_res_err{Status::kSuccess};
        branch_ok = eval_residuals(branch.residual, &branch_res_err);
        if (!branch_res_err.ok() && first_branch_error.ok()) {
          first_branch_error = std::move(branch_res_err);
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
  if (filter.residual_program) {
    BatchExpression::RowEvaluator evaluator(filter.residual_program.get());
    auto result = evaluator.Match(match_row);
    if (result.HasValue() && result.Value()) {
      const bool matches = *result.Value();
      if (matches && !simple_error.ok()) {
        record_error(std::move(simple_error));
        return false;
      }
      return matches;
    }
    if (!result.HasValue()) {
      residual_error = result.GetStatus();
      if (BatchExpression::MustAbort(residual_error)) {
        record_error(std::move(residual_error));
        return false;
      }
    }
  }
  if (!eval_residuals(filter.residual, &residual_error)) {
    record_error(std::move(residual_error));
    return false;
  }
  if (!simple_error.ok()) {
    record_error(std::move(simple_error));
    return false;
  }
  return true;
}

Vec<IntegerPeekCompare> BuildIntegerPeeks(const CompiledScanFilter& filter,
                                          const Vec<slot_t>* projection,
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
    return full && full_schema.GetColumn(*full).Type() == VT::kDate &&
           !full_schema.GetColumn(*full).IsUnsigned();
  };
  Vec<IntegerPeekCompare> peeks;
  peeks.reserve(filter.simple.size());
  const auto push_peek = [&](slot_t col, BO op, int64_t val) {
    const auto full = ResolveFullSlot(col, projection, full_schema);
    if (!full) {
      return;
    }
    const Column& sc = full_schema.GetColumn(*full);
    if (!sc.IsUnsigned() && OneOf(sc.Type(), VT::kInt64, VT::kDate)) {
      peeks.push_back({*full, op, val});
    }
  };
  for (const SimpleComparePredicate& pred : filter.simple) {
    if (signed_payload(pred)) {
      push_peek(pred.column, pred.op, pred.int_constant);
    }
  }
  for (const PrebuiltMembershipPredicate& pred : filter.prebuilt_membership) {
    if (!pred.negated && !pred.existence && pred.min_int.has_value() &&
        pred.max_int.has_value()) {
      push_peek(pred.column, BO::kGreaterThanEquals, *pred.min_int);
      push_peek(pred.column, BO::kLessThanEquals, *pred.max_int);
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
      int64_t low = kMax, high = kMin;
      for (const auto& branch : filter.disjunctive_branches) {
        int64_t blow = kMin, bhigh = kMax;
        for (const auto& pred : branch.simple) {
          if (pred.column != candidate.column || !signed_payload(pred)) {
            continue;
          }
          if (OneOf(pred.op, BO::kEquals, BO::kGreaterThan,
                    BO::kGreaterThanEquals)) {
            blow = std::max(blow, pred.int_constant);
          }
          if (OneOf(pred.op, BO::kEquals, BO::kLessThan, BO::kLessThanEquals)) {
            bhigh = std::min(bhigh, pred.int_constant);
          }
        }
        low = std::min(low, blow);
        high = std::max(high, bhigh);
      }
      if (low != kMin) {
        push_peek(candidate.column, BO::kGreaterThanEquals, low);
      }
      if (high != kMax) {
        push_peek(candidate.column, BO::kLessThanEquals, high);
      }
    }
  }
  return peeks;
}

Vec<VarcharPeekCompare> BuildVarcharPeeks(const CompiledScanFilter& filter,
                                          const Vec<slot_t>* projection,
                                          const Schema& full_schema) {
  Vec<VarcharPeekCompare> peeks;
  for (const SimpleComparePredicate& pred : filter.simple) {
    if (pred.constant.type != VT::kVarChar || pred.constant.IsNull() ||
        pred.constant.IsCaseInsensitive()) {
      continue;
    }
    if (!OneOf(pred.op, BO::kEquals, BO::kLessThan, BO::kLessThanEquals,
               BO::kGreaterThan, BO::kGreaterThanEquals)) {
      continue;
    }
    const auto full = ResolveFullSlot(pred.column, projection, full_schema);
    if (!full) {
      continue;
    }
    const Column& sc = full_schema.GetColumn(*full);
    if (sc.Type() == VT::kVarChar &&
        CollationOf(sc.GetCollation()) != Collation::kCaseInsensitive) {
      peeks.push_back(VarcharPeekCompare{
          .column = *full,
          .op = pred.op,
          .constant = std::string(pred.constant.value.varchar_value)});
    }
  }
  return peeks;
}

WorkerScanFilterPrograms CompileWorkerFilter(const CompiledScanFilter& filter,
                                             const Schema& schema) {
  WorkerScanFilterPrograms programs;
  const bool has_branch_residual =
      rg::any_of(filter.disjunctive_branches,
                 [](const auto& b) { return !b.residual.empty(); });
  if (filter.residual.empty() && !has_branch_residual) {
    programs.complete = true;
    return programs;
  }
  if (!BytecodeEnabled() || SchemaHasDuplicateNames(schema)) {
    return programs;
  }
  if (!filter.residual.empty()) {
    programs.residual = filter.residual_program
                            ? filter.residual_program
                            : BindResidual(filter.residual, schema);
    if (!programs.residual) return programs;
  }
  if (has_branch_residual) {
    programs.branch_residuals.resize(filter.disjunctive_branches.size());
    for (size_t b = 0; b < filter.disjunctive_branches.size(); ++b) {
      const auto& branch = filter.disjunctive_branches[b];
      if (branch.residual.empty()) continue;
      auto& program = programs.branch_residuals[b];
      program = BindResidual(branch.residual, schema);
      if (!program) return programs;
    }
  }
  programs.complete = true;
  return programs;
}

WorkerScanFilterPrograms::Cursor::Cursor(
    const WorkerScanFilterPrograms& programs)
    : residual(programs.residual.get()) {
  branch_residuals.reserve(programs.branch_residuals.size());
  for (const auto& branch : programs.branch_residuals)
    branch_residuals.emplace_back(branch.get());
}

int MatchScanFilterWorker(const Row& row, const Schema& /*schema*/,
                          const CompiledScanFilter& filter,
                          WorkerScanFilterPrograms::Cursor& programs) {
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
  auto eval_prog = [&](BatchExpression::RowEvaluator& evaluator) {
    auto decided = evaluator.Match(match_row);
    if (!decided.HasValue()) {
      if (BatchExpression::MustAbort(decided.GetStatus()))
        programs.error = decided.GetStatus();
      return 2;
    }
    return decided.Value() ? static_cast<int>(*decided.Value()) : 2;
  };
  if (!filter.disjunctive_branches.empty()) {
    bool any_branch_passed = false;
    for (size_t b = 0; b < filter.disjunctive_branches.size(); ++b) {
      const auto& branch = filter.disjunctive_branches[b];
      Status branch_err{Status::kSuccess};
      int verdict = MatchFixedNode(match_row, branch, false, &branch_err);
      if (verdict == 2) {
        return 2;
      }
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

std::vector<Expression> SplitDisjuncts(const Expression& expression) {
  std::vector<Expression> out;
  if (!expression) {
    return out;
  }
  std::vector<Expression> stack{expression};
  while (!stack.empty()) {
    Expression cur = std::move(stack.back());
    stack.pop_back();
    if (!cur) {
      continue;
    }
    if (cur->Type() == TypeTag::kBinaryExp &&
        cur->AsBinaryExpression().Op() == BinaryOperation::kOr) {
      const auto& bin = cur->AsBinaryExpression();
      stack.push_back(bin.Right());
      stack.push_back(bin.Left());
    } else {
      out.push_back(std::move(cur));
    }
  }
  return out;
}

Expression CombineDisjuncts(const std::vector<Expression>& expressions) {
  Expression result;
  for (const Expression& expr : expressions) {
    if (!expr) {
      continue;
    }
    result = result ? BinaryExpressionExp(std::move(result),
                                          BinaryOperation::kOr, expr)
                    : expr;
  }
  return result;
}

namespace {
using Str = std::string;
using SV = std::string_view;
template <typename T>
using Vec = std::vector<T>;
using VT = ValueType;
namespace rg = std::ranges;
Vec<std::pair<Str, Str>> ParseDeclaredStructFields(SV elem_sql_type) {
  Vec<std::pair<Str, Str>> out;
  const size_t open = elem_sql_type.find('<');
  if (elem_sql_type.empty() || elem_sql_type.back() != '>' ||
      open == SV::npos) {
    return out;
  }
  const auto trim = [](SV s) {
    const size_t b = s.find_first_not_of(" \t");
    return b == SV::npos ? Str{}
                         : Str(s.substr(b, s.find_last_not_of(" \t") - b + 1));
  };
  int bracket = 0;
  Str current;
  current.reserve(elem_sql_type.size() - open - 1);
  const auto flush = [&]() {
    const Str t = trim(current);
    current.clear();
    if (t.empty()) {
      return;
    }
    const size_t sp = t.find_first_of(" \t");
    if (sp == Str::npos) {
      out.emplace_back(Str{}, t);
    } else {
      out.emplace_back(t.substr(0, sp), trim(SV(t).substr(sp + 1)));
    }
  };
  for (size_t i = open + 1; i < elem_sql_type.size(); ++i) {
    const char c = elem_sql_type[i];
    if (c == '<' || c == '(') {
      ++bracket;
    } else if (c == '>' || c == ')') {
      if (--bracket < 0) {
        break;
      }
    } else if (c == ',' && bracket == 0) {
      flush();
      continue;
    }
    current.push_back(c);
  }
  flush();
  return out;
}

Value CoerceUnnestJsonMember(const Str& member_text, SV declared_type) {
  Value parsed;
  if (!JsonTextToValue(member_text, &parsed)) {
    char* end = nullptr;
    const double number = std::strtod(member_text.c_str(), &end);
    parsed = (end != member_text.c_str() && *end == '\0')
                 ? Value(number)
                 : Value(Str(member_text));
  }
  if (!declared_type.empty() && parsed.type == VT::kVarChar) {
    Str text(parsed.value.varchar_value);
    int y = 0, m = 0, d = 0;
    // NOLINTNEXTLINE(cert-err34-c)
    const bool has_ymd = std::sscanf(text.c_str(), "%d-%d-%d", &y, &m, &d) == 3;
    if (has_ymd && (declared_type == "DATE" || declared_type == "date")) {
      if (StatusOr<Value> dv = Value::TryDate(text); dv.HasValue()) {
        return dv.MoveValue();
      }
    } else if (has_ymd &&
               (declared_type == "TIMESTAMP" || declared_type == "timestamp" ||
                declared_type == "DATETIME")) {
      return Value(std::move(text));
    }
  }
  return parsed;
}

Relation UnnestProtoElements(const SelectSource& source, const Str& col_name,
                             Vec<Value> elements) {
  Relation result;
  Vec<Column> cols{Column(col_name, VT::kVarChar)};
  Vec<Str> field_names;
  for (const Value& element : elements) {
    if (element.IsNull() || element.type != VT::kVarChar) {
      continue;
    }
    Vec<ProtoTextEntry> parsed;
    if (!ParseProtoTextEntries(Str(element.value.varchar_value), &parsed)) {
      continue;
    }
    for (const ProtoTextEntry& entry : parsed) {
      if (rg::find(field_names, entry.name) == field_names.end()) {
        field_names.push_back(entry.name);
      }
    }
  }
  Vec<Vec<Value>> field_values(elements.size(), Vec<Value>(field_names.size()));
  for (size_t f = 0; f < field_names.size(); ++f) {
    VT type = VT::kNull;
    for (size_t r = 0; r < elements.size(); ++r) {
      if (elements[r].IsNull() || elements[r].type != VT::kVarChar) {
        continue;
      }
      Value field;
      if (ProtoTextExtractField(elements[r].value.varchar_value, field_names[f],
                                &field)) {
        field_values[r][f] = field;
        if (!field.IsNull()) {
          type = field.type;
        }
      }
    }
    cols.emplace_back(col_name + "." + field_names[f], type);
  }
  if (!source.offset_alias.empty()) {
    cols.emplace_back(source.offset_alias, VT::kInt64);
  }
  result.schema = Schema("", std::move(cols));
  for (size_t r = 0; r < elements.size(); ++r) {
    Vec<Value> row_vals;
    row_vals.push_back(std::move(elements[r]));
    for (Value& fv : field_values[r]) {
      row_vals.push_back(std::move(fv));
    }
    if (!source.offset_alias.empty()) {
      row_vals.emplace_back(static_cast<int64_t>(r));
    }
    result.AddRow(Row(std::move(row_vals)));
  }
  return result;
}

Relation UnnestStructElements(const SelectSource& source, const Str& col_name,
                              VT elem_type, SV elem_sql_type,
                              Vec<Value> elements) {
  Relation result;
  const bool declared_struct = elem_sql_type.starts_with("STRUCT");
  const bool keep_element = !source.alias.empty() && source.alias != "unnest";
  const auto declared_fields = declared_struct
                                   ? ParseDeclaredStructFields(elem_sql_type)
                                   : Vec<std::pair<Str, Str>>{};
  const bool declared_named = declared_struct && !declared_fields.empty() &&
                              rg::none_of(declared_fields, [](const auto& f) {
                                return f.first.empty();
                              });
  Vec<std::pair<Str, VT>> fields;
  struct ParsedElement {
    Vec<std::pair<size_t, Value>> cells;
    bool null_row{false};
  };
  int align_mode = -1;
  Vec<ParsedElement> parsed_rows(elements.size());
  const auto resolve_alignment = [&](const auto& member_pairs) {
    const bool row_named =
        declared_named && rg::all_of(member_pairs, [&](const auto& member) {
          return rg::any_of(declared_fields, [&](const auto& field) {
            return field.first == member.first;
          });
        });
    if (align_mode < 0) {
      align_mode = row_named ? 1 : 0;
    }
    return (align_mode == 1) && row_named;
  };
  const auto find_declared = [&](const Str& key) {
    return static_cast<size_t>(
        rg::find(declared_fields, key, [](const auto& f) { return f.first; }) -
        declared_fields.begin());
  };
  const auto init_fields_from = [&](const auto& member_pairs) {
    if (align_mode == 1 || !fields.empty()) {
      return;
    }
    for (const auto& [key, unused_val] : member_pairs) {
      (void)unused_val;
      fields.emplace_back(key, VT::kNull);
    }
    if (declared_fields.size() == fields.size()) {
      for (size_t i = 0; i < declared_fields.size(); ++i) {
        if (!declared_fields[i].first.empty()) {
          fields[i].first = declared_fields[i].first;
        }
      }
    }
  };
  for (size_t r = 0; r < elements.size(); ++r) {
    const Value& element = elements[r];
    if (element.IsNull()) {
      parsed_rows[r].null_row = true;
      continue;
    }
    if (element.type == VT::kStruct) {
      const auto& sfields = element.StructFields();
      const bool aligned = resolve_alignment(sfields);
      for (const auto& [key, val] : sfields) {
        const size_t idx =
            aligned ? find_declared(key) : parsed_rows[r].cells.size();
        parsed_rows[r].cells.emplace_back(idx, val);
      }
      init_fields_from(sfields);
      continue;
    }
    if (element.type != VT::kVarChar) {
      parsed_rows[r].null_row = true;
      continue;
    }
    const Str text(element.value.varchar_value);
    if (text.size() < 2 || text.front() != '{' || text.back() != '}') {
      parsed_rows[r].null_row = true;
      continue;
    }
    const auto members =
        SplitJsonObjectMembers(text.substr(1, text.size() - 2));
    const bool aligned = resolve_alignment(members);
    for (const auto& [key, member_text] : members) {
      size_t idx = parsed_rows[r].cells.size();
      Str decl_type;
      if (aligned) {
        idx = find_declared(key);
        decl_type = declared_fields[idx].second;
      } else if (declared_fields.size() == members.size()) {
        decl_type = declared_fields[idx].second;
      }
      parsed_rows[r].cells.emplace_back(
          idx, CoerceUnnestJsonMember(member_text, decl_type));
    }
    init_fields_from(members);
  }
  if (align_mode == 1) {
    for (const auto& declared : declared_fields) {
      fields.emplace_back(declared.first, VT::kNull);
    }
  }
  for (const ParsedElement& pr : parsed_rows) {
    for (const auto& [idx, val] : pr.cells) {
      if (idx < fields.size() && !val.IsNull() &&
          fields[idx].second == VT::kNull) {
        fields[idx].second = val.type;
      }
    }
  }
  Vec<Column> cols;
  cols.reserve(fields.size() + (keep_element ? 1 : 0) +
               (!source.offset_alias.empty() ? 1 : 0));
  for (const auto& [fname, ftype] : fields) {
    cols.emplace_back(fname, ftype);
  }
  if (keep_element) {
    cols.emplace_back(col_name,
                      elem_type == VT::kStruct ? VT::kStruct : VT::kVarChar);
  }
  if (!source.offset_alias.empty()) {
    cols.emplace_back(source.offset_alias, VT::kInt64);
  }
  result.schema = Schema("", std::move(cols));
  for (size_t r = 0; r < parsed_rows.size(); ++r) {
    Vec<Value> row_vals(fields.size(), Value());
    if (!parsed_rows[r].null_row) {
      for (const auto& [idx, val] : parsed_rows[r].cells) {
        if (idx < fields.size()) {
          row_vals[idx] = val;
        }
      }
    }
    if (keep_element) {
      row_vals.push_back(elements[r]);
    }
    if (!source.offset_alias.empty()) {
      row_vals.emplace_back(static_cast<int64_t>(r));
    }
    result.AddRow(Row(std::move(row_vals)));
  }
  return result;
}

}  // namespace

Relation UnnestValueToRelation(const SelectSource& source,
                               const Value& array_val) {
  const Str col_name = source.alias.empty() ? "unnest" : source.alias;
  VT elem_type = VT::kNull;
  std::vector<Value> elements;
  if (array_val.IsArray()) {
    elements = array_val.ArrayElements();
    for (const Value& element : elements) {
      if (!element.IsNull()) {
        elem_type = element.type;
        break;
      }
    }
  } else if (!array_val.IsNull()) {
    elements.push_back(array_val);
    elem_type = array_val.type;
  }
  const Str elem_sql_type =
      array_val.IsArray() ? array_val.ArrayElementSqlType() : "";
  if (elem_sql_type == "PROTO") {
    return UnnestProtoElements(source, col_name, std::move(elements));
  }
  const bool declared_struct = elem_sql_type.starts_with("STRUCT");
  bool object_shaped = false;
  if (!declared_struct && (elem_sql_type.empty() || elem_sql_type == "INT64")) {
    for (const Value& element : elements) {
      if (element.IsNull()) {
        continue;
      }
      if (element.type == VT::kStruct) {
        object_shaped = true;
      } else if (element.type == VT::kVarChar) {
        const SV t(element.value.varchar_value);
        object_shaped = t.size() >= 2 && t.front() == '{' && t.back() == '}';
      }
      break;
    }
  }
  if (declared_struct || object_shaped) {
    return UnnestStructElements(source, col_name, elem_type, elem_sql_type,
                                std::move(elements));
  }
  Relation result;
  Vec<Column> cols{Column(col_name, elem_type)};
  if (!source.offset_alias.empty()) {
    cols.emplace_back(source.offset_alias, VT::kInt64);
  }
  result.schema = Schema("", std::move(cols));
  for (size_t r = 0; r < elements.size(); ++r) {
    if (!source.offset_alias.empty()) {
      result.AddRow(
          Row({std::move(elements[r]), Value(static_cast<int64_t>(r))}));
    } else {
      result.AddRow(Row({std::move(elements[r])}));
    }
  }
  return result;
}

}  // namespace tinylamb::relational_detail
