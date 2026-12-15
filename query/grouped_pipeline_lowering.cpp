/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "query/grouped_pipeline_lowering.hpp"

#include <algorithm>
#include <bit>
#include <cctype>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/hash.hpp"
#include "common/log_message.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/pipeline_lowering.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "plan/group_by_plan.hpp"
#include "type/column.hpp"
#include "type/type.hpp"

namespace tinylamb {
namespace {

bool AsciiEqualsIgnoreCase(std::string_view a, std::string_view b) {
  return a.size() == b.size() &&
         std::equal(a.begin(), a.end(), b.begin(), [](char c1, char c2) {
           return std::toupper(static_cast<unsigned char>(c1)) ==
                  std::toupper(static_cast<unsigned char>(c2));
         });
}

ValueType InferExprValueType(const Expression& expr, const Schema& schema) {
  if (!expr) {
    return ValueType::kVarChar;
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    const int off = schema.Offset(expr->AsColumnValue().GetColumnName());
    if (off >= 0 && std::cmp_less(off, schema.ColumnCount())) {
      return schema.GetColumn(static_cast<size_t>(off)).Type();
    }
  }
  if (expr->Type() == TypeTag::kConstantValue) {
    const Value& val = expr->AsConstantValue().GetValue();
    if (!val.IsNull()) {
      return val.type;
    }
  }
  if (expr->Type() == TypeTag::kCastExp) {
    return expr->AsCastExpression().TargetValueType();
  }
  if (expr->Type() == TypeTag::kFunctionCallExp) {
    const auto& fn = expr->AsFunctionCallExpression();
    if (AsciiEqualsIgnoreCase(fn.FuncName(), "STRUCT") ||
        AsciiEqualsIgnoreCase(fn.FuncName(), "NAMED_STRUCT") ||
        AsciiEqualsIgnoreCase(fn.FuncName(), "__struct_json__")) {
      return ValueType::kStruct;
    }
    if (AsciiEqualsIgnoreCase(fn.FuncName(), "IF") && fn.Args().size() >= 3) {
      if (InferExprValueType(fn.Args()[1], schema) == ValueType::kStruct ||
          InferExprValueType(fn.Args()[2], schema) == ValueType::kStruct) {
        return ValueType::kStruct;
      }
    } else if (AsciiEqualsIgnoreCase(fn.FuncName(), "COALESCE") ||
               AsciiEqualsIgnoreCase(fn.FuncName(), "IFNULL")) {
      for (const Expression& arg : fn.Args()) {
        if (InferExprValueType(arg, schema) == ValueType::kStruct) {
          return ValueType::kStruct;
        }
      }
    } else if (AsciiEqualsIgnoreCase(fn.FuncName(), "NULLIF") &&
               !fn.Args().empty()) {
      if (InferExprValueType(fn.Args()[0], schema) == ValueType::kStruct) {
        return ValueType::kStruct;
      }
    }
  }
  if (expr->Type() == TypeTag::kCaseExp) {
    const auto& ce = expr->AsCaseExpression();
    for (const auto& [cond, res] : ce.when_clauses_) {
      (void)cond;
      if (InferExprValueType(res, schema) == ValueType::kStruct) {
        return ValueType::kStruct;
      }
    }
    if (ce.else_clause_ &&
        InferExprValueType(ce.else_clause_, schema) == ValueType::kStruct) {
      return ValueType::kStruct;
    }
  }
  if (expr->Type() == TypeTag::kAggregateExp) {
    const auto& agg = expr->AsAggregateExpression();
    if ((agg.GetType() == AggregationType::kSum ||
         agg.GetType() == AggregationType::kAvg ||
         agg.GetType() == AggregationType::kMin ||
         agg.GetType() == AggregationType::kMax ||
         agg.GetType() == AggregationType::kAnyValue) &&
        agg.Child() != nullptr) {
      const ValueType child_vt = InferExprValueType(agg.Child(), schema);
      if (child_vt == ValueType::kNumeric) {
        return ValueType::kNumeric;
      }
      if ((agg.GetType() == AggregationType::kMin ||
           agg.GetType() == AggregationType::kMax ||
           agg.GetType() == AggregationType::kAnyValue) &&
          (child_vt == ValueType::kBytes || child_vt == ValueType::kStruct)) {
        return child_vt;
      }
    }
  }
  const StatusOr<Type> rt = RunExceptionSafe(
      [&]() -> StatusOr<Type> { return expr->ResultType(schema); });
  if (!rt.HasValue()) {
    // Keep the conservative VARCHAR fallback, but never hide the reason: a
    // schema/type bug would otherwise surface only as a wrong sort order.
    LOG(WARN) << "InferExprValueType: ResultType failed: " << rt.GetStatus();
    return ValueType::kVarChar;
  }
  switch (rt.Value().GetType()) {
    case TypeTag::kInteger:
    case TypeTag::kBigInt:
      return ValueType::kInt64;
    case TypeTag::kDouble:
      return ValueType::kDouble;
    case TypeTag::kDate:
      return ValueType::kDate;
    case TypeTag::kArray:
      return ValueType::kArray;
    case TypeTag::kBytes:
      return ValueType::kBytes;
    case TypeTag::kNumeric:
      return ValueType::kNumeric;
    // BOOL/TIMESTAMP/INTERVAL are not separate ValueTypes: they are stored
    // as kInt64/kVarChar, so their ResultType never needs another mapping.
    // The remaining tags are expression *node* kinds (or kInvalid), not
    // value types, and kVarChar is the conservative schema fallback.
    default:
      return ValueType::kVarChar;
  }
}

ValueType InferAggValueType(const AggregateExpression& agg,
                            const Schema& schema) {
  if (agg.GetType() == AggregationType::kAvg && agg.Child() != nullptr &&
      InferExprValueType(agg.Child(), schema) == ValueType::kNumeric) {
    return ValueType::kNumeric;
  }
  // P461/501: canonical result-kind table shared with
  // AggregateExpression::ResultType and the plan/executor schema sources.
  // (Differences vs. the old local table: PERCENTILE_DISC now follows the
  // input value type, statistical REGR_* helpers declare DOUBLE, sketch
  // inits/merges declare the serialized VARCHAR bytes, HLL_MERGE declares
  // its INT64 cardinality, and the approx array aggregates declare ARRAY.)
  if (const auto kind = CanonicalAggregateResultKind(agg.GetType());
      kind.has_value()) {
    return *kind;
  }
  if (!agg.Child()) {
    return ValueType::kInt64;
  }
  return InferExprValueType(agg.Child(), schema);
}

Expression MakeSynthCol(const std::string& name) {
  return ColumnValueExp(ColumnName("", name));
}

bool ValidateCoreExpr(const Expression& expr, const Schema& core_schema,
                      bool* all_ok) {
  if (!expr) {
    return true;
  }
  switch (expr->Type()) {
    case TypeTag::kConstantValue:
      return true;
    case TypeTag::kColumnValue: {
      const ColumnName& col = expr->AsColumnValue().GetColumnName();
      if (col.name == "*") {
        // A wildcard is not a resolvable group key column (SELECT-list '*'
        // is rejected elsewhere); keep the same guard for GROUP BY.
        *all_ok = false;
        return false;
      }
      if (core_schema.Offset(col) < 0) {
        *all_ok = false;
        return false;
      }
      return true;
    }
    case TypeTag::kBinaryExp:
      return ValidateCoreExpr(expr->AsBinaryExpression().Left(), core_schema,
                              all_ok) &&
             ValidateCoreExpr(expr->AsBinaryExpression().Right(), core_schema,
                              all_ok);
    case TypeTag::kUnaryExp:
      return ValidateCoreExpr(expr->AsUnaryExpression().Child(), core_schema,
                              all_ok);
    case TypeTag::kCastExp:
      return ValidateCoreExpr(expr->AsCastExpression().Child(), core_schema,
                              all_ok);
    case TypeTag::kCaseExp: {
      const auto& ce = expr->AsCaseExpression();
      for (const auto& [cond, res] : ce.when_clauses_) {
        if (!ValidateCoreExpr(cond, core_schema, all_ok) ||
            !ValidateCoreExpr(res, core_schema, all_ok)) {
          return false;
        }
      }
      return ValidateCoreExpr(ce.else_clause_, core_schema, all_ok);
    }
    case TypeTag::kInExp: {
      const auto& ie = expr->AsInExpression();
      if (!ValidateCoreExpr(ie.child_, core_schema, all_ok)) {
        return false;
      }
      return std::ranges::all_of(ie.list_, [&](const auto& item) {
        return ValidateCoreExpr(item, core_schema, all_ok);
      });
    }
    case TypeTag::kFunctionCallExp:
      for (const auto& arg : expr->AsFunctionCallExpression().Args()) {
        if (!ValidateCoreExpr(arg, core_schema, all_ok)) {
          return false;
        }
      }
      return true;
    case TypeTag::kArrayExp:
      for (const auto& el : expr->AsArrayExpression().Elements()) {
        if (!ValidateCoreExpr(el, core_schema, all_ok)) {
          return false;
        }
      }
      return true;
    default:
      *all_ok = false;
      return false;
  }
}

uint64_t HashExpressionAst(
    const Expression& expr);                  // NOLINT(misc-no-recursion)
bool EqualExpressionAst(const Expression& a,  // NOLINT(misc-no-recursion)
                        const Expression& b);

uint64_t HashConstantValue(const Value& v) {
  uint64_t h = HashCombine64(static_cast<uint64_t>(v.type), v.Collation());
  if (v.IsNull()) {
    return HashCombine64(h, 0x9e3779b97f4a7c15ULL);
  }
  if (v.type == ValueType::kDouble) {
    return HashCombine64(h, std::bit_cast<uint64_t>(v.value.double_value));
  }
  return HashCombine64(h, std::hash<Value>{}(v));
}

bool EqualConstantValue(const Value& a, const Value& b) {
  if (a.type != b.type || a.Collation() != b.Collation()) {
    return false;
  }
  if (a.IsNull() || b.IsNull()) {
    return a.IsNull() && b.IsNull();
  }
  if (a.type == ValueType::kDouble) {
    return std::bit_cast<uint64_t>(a.value.double_value) ==
           std::bit_cast<uint64_t>(b.value.double_value);
  }
  return a == b;
}

uint64_t HashExpressionAst(
    const Expression& expr) {  // NOLINT(misc-no-recursion)
  if (!expr) {
    return 0;
  }
  uint64_t h = SplitMix64(static_cast<uint64_t>(expr->Type()));
  switch (expr->Type()) {
    case TypeTag::kConstantValue:
      return HashCombine64(
          h, HashConstantValue(expr->AsConstantValue().GetValue()));
    case TypeTag::kColumnValue: {
      const ColumnName& col = expr->AsColumnValue().GetColumnName();
      h = HashCombine64(h, Fnv1a64(col.schema));
      return HashCombine64(h, Fnv1a64(col.name));
    }
    case TypeTag::kBinaryExp: {
      const auto& b = expr->AsBinaryExpression();
      h = HashCombine64(h, static_cast<uint64_t>(b.Op()));
      h = HashCombine64(h, HashExpressionAst(b.Left()));
      return HashCombine64(h, HashExpressionAst(b.Right()));
    }
    case TypeTag::kUnaryExp: {
      const auto& u = expr->AsUnaryExpression();
      h = HashCombine64(h, static_cast<uint64_t>(u.Op()));
      return HashCombine64(h, HashExpressionAst(u.Child()));
    }
    case TypeTag::kCastExp: {
      const auto& c = expr->AsCastExpression();
      h = HashCombine64(h, Fnv1a64(c.TargetTypeName()));
      h = HashCombine64(h, c.ReturnNullOnError() ? 1ULL : 0ULL);
      return HashCombine64(h, HashExpressionAst(c.Child()));
    }
    case TypeTag::kCaseExp: {
      const auto& ce = expr->AsCaseExpression();
      h = HashCombine64(h, ce.when_clauses_.size());
      for (const auto& [cond, res] : ce.when_clauses_) {
        h = HashCombine64(h, HashExpressionAst(cond));
        h = HashCombine64(h, HashExpressionAst(res));
      }
      return HashCombine64(h, HashExpressionAst(ce.else_clause_));
    }
    case TypeTag::kInExp: {
      const auto& ie = expr->AsInExpression();
      h = HashCombine64(h, HashExpressionAst(ie.child_));
      h = HashCombine64(h, ie.list_.size());
      for (const auto& item : ie.list_) {
        h = HashCombine64(h, HashExpressionAst(item));
      }
      return h;
    }
    case TypeTag::kFunctionCallExp: {
      const auto& fn = expr->AsFunctionCallExpression();
      h = HashCombine64(h, Fnv1a64(fn.FuncName()));
      h = HashCombine64(h, fn.Args().size());
      for (const auto& arg : fn.Args()) {
        h = HashCombine64(h, HashExpressionAst(arg));
      }
      return h;
    }
    case TypeTag::kArrayExp: {
      const auto& arr = expr->AsArrayExpression();
      h = HashCombine64(h, Fnv1a64(arr.ElementSqlType()));
      h = HashCombine64(h, arr.Elements().size());
      for (const auto& el : arr.Elements()) {
        h = HashCombine64(h, HashExpressionAst(el));
      }
      return h;
    }
    case TypeTag::kAggregateExp: {
      const auto& ae = expr->AsAggregateExpression();
      h = HashCombine64(h, static_cast<uint64_t>(ae.GetType()));
      h = HashCombine64(h, ae.Distinct() ? 1ULL : 0ULL);
      h = HashCombine64(h, static_cast<uint64_t>(ae.GetNullHandling()));
      h = HashCombine64(h, static_cast<uint64_t>(ae.Having()));
      h = HashCombine64(h, HashExpressionAst(ae.HavingCondition()));
      h = HashCombine64(h, HashExpressionAst(ae.Child()));
      h = HashCombine64(h, HashExpressionAst(ae.SecondaryArg()));
      h = HashCombine64(h, HashExpressionAst(ae.WhereFilter()));
      h = HashCombine64(h, Fnv1a64(ae.ArrayElementSqlType()));
      h = HashCombine64(
          h, ae.InnerLimit().has_value() ? (*ae.InnerLimit() + 1ULL) : 0ULL);
      h = HashCombine64(h, ae.TrailingArgs().size());
      for (const auto& arg : ae.TrailingArgs()) {
        h = HashCombine64(h, HashExpressionAst(arg));
      }
      h = HashCombine64(h, ae.InnerGroupBy().size());
      for (const auto& gk : ae.InnerGroupBy()) {
        h = HashCombine64(h, HashExpressionAst(gk));
      }
      h = HashCombine64(h, ae.InnerOrderBy().size());
      for (const auto& term : ae.InnerOrderBy()) {
        h = HashCombine64(h, HashExpressionAst(term.expression));
        h = HashCombine64(h, term.ascending ? 1ULL : 0ULL);
        h = HashCombine64(h, term.nulls_first.has_value()
                                 ? (*term.nulls_first ? 2ULL : 1ULL)
                                 : 0ULL);
      }
      return h;
    }
    default:
      return HashCombine64(
          h, static_cast<uint64_t>(reinterpret_cast<uintptr_t>(expr.get())));
  }
}

bool EqualExpressionAst(const Expression& a,  // NOLINT(misc-no-recursion)
                        const Expression& b) {
  if (a.get() == b.get()) {
    return true;
  }
  if (!a || !b || a->Type() != b->Type()) {
    return false;
  }
  switch (a->Type()) {
    case TypeTag::kConstantValue:
      return EqualConstantValue(a->AsConstantValue().GetValue(),
                                b->AsConstantValue().GetValue());
    case TypeTag::kColumnValue: {
      const ColumnName& ac = a->AsColumnValue().GetColumnName();
      const ColumnName& bc = b->AsColumnValue().GetColumnName();
      return ac.schema == bc.schema && ac.name == bc.name;
    }
    case TypeTag::kBinaryExp: {
      const auto& ab = a->AsBinaryExpression();
      const auto& bb = b->AsBinaryExpression();
      return ab.Op() == bb.Op() && EqualExpressionAst(ab.Left(), bb.Left()) &&
             EqualExpressionAst(ab.Right(), bb.Right());
    }
    case TypeTag::kUnaryExp: {
      const auto& au = a->AsUnaryExpression();
      const auto& bu = b->AsUnaryExpression();
      return au.Op() == bu.Op() && EqualExpressionAst(au.Child(), bu.Child());
    }
    case TypeTag::kCastExp: {
      const auto& ac = a->AsCastExpression();
      const auto& bc = b->AsCastExpression();
      return ac.TargetTypeName() == bc.TargetTypeName() &&
             ac.ReturnNullOnError() == bc.ReturnNullOnError() &&
             EqualExpressionAst(ac.Child(), bc.Child());
    }
    case TypeTag::kCaseExp: {
      const auto& ace = a->AsCaseExpression();
      const auto& bce = b->AsCaseExpression();
      if (ace.when_clauses_.size() != bce.when_clauses_.size() ||
          !EqualExpressionAst(ace.else_clause_, bce.else_clause_)) {
        return false;
      }
      for (size_t i = 0; i < ace.when_clauses_.size(); ++i) {
        if (!EqualExpressionAst(ace.when_clauses_[i].first,
                                bce.when_clauses_[i].first) ||
            !EqualExpressionAst(ace.when_clauses_[i].second,
                                bce.when_clauses_[i].second)) {
          return false;
        }
      }
      return true;
    }
    case TypeTag::kInExp: {
      const auto& aie = a->AsInExpression();
      const auto& bie = b->AsInExpression();
      if (aie.list_.size() != bie.list_.size() ||
          !EqualExpressionAst(aie.child_, bie.child_)) {
        return false;
      }
      for (size_t i = 0; i < aie.list_.size(); ++i) {
        if (!EqualExpressionAst(aie.list_[i], bie.list_[i])) {
          return false;
        }
      }
      return true;
    }
    case TypeTag::kFunctionCallExp: {
      const auto& afn = a->AsFunctionCallExpression();
      const auto& bfn = b->AsFunctionCallExpression();
      if (afn.FuncName() != bfn.FuncName() ||
          afn.Args().size() != bfn.Args().size()) {
        return false;
      }
      for (size_t i = 0; i < afn.Args().size(); ++i) {
        if (!EqualExpressionAst(afn.Args()[i], bfn.Args()[i])) {
          return false;
        }
      }
      return true;
    }
    case TypeTag::kArrayExp: {
      const auto& aarr = a->AsArrayExpression();
      const auto& barr = b->AsArrayExpression();
      if (aarr.ElementSqlType() != barr.ElementSqlType() ||
          aarr.Elements().size() != barr.Elements().size()) {
        return false;
      }
      for (size_t i = 0; i < aarr.Elements().size(); ++i) {
        if (!EqualExpressionAst(aarr.Elements()[i], barr.Elements()[i])) {
          return false;
        }
      }
      return true;
    }
    case TypeTag::kAggregateExp: {
      const auto& aag = a->AsAggregateExpression();
      const auto& bag = b->AsAggregateExpression();
      if (aag.GetType() != bag.GetType() || aag.Distinct() != bag.Distinct() ||
          aag.GetNullHandling() != bag.GetNullHandling() ||
          aag.Having() != bag.Having() ||
          aag.InnerLimit() != bag.InnerLimit() ||
          aag.ArrayElementSqlType() != bag.ArrayElementSqlType() ||
          aag.TrailingArgs().size() != bag.TrailingArgs().size() ||
          aag.InnerGroupBy().size() != bag.InnerGroupBy().size() ||
          aag.InnerOrderBy().size() != bag.InnerOrderBy().size() ||
          !EqualExpressionAst(aag.Child(), bag.Child()) ||
          !EqualExpressionAst(aag.HavingCondition(), bag.HavingCondition()) ||
          !EqualExpressionAst(aag.SecondaryArg(), bag.SecondaryArg()) ||
          !EqualExpressionAst(aag.WhereFilter(), bag.WhereFilter())) {
        return false;
      }
      for (size_t i = 0; i < aag.TrailingArgs().size(); ++i) {
        if (!EqualExpressionAst(aag.TrailingArgs()[i], bag.TrailingArgs()[i])) {
          return false;
        }
      }
      for (size_t i = 0; i < aag.InnerGroupBy().size(); ++i) {
        if (!EqualExpressionAst(aag.InnerGroupBy()[i], bag.InnerGroupBy()[i])) {
          return false;
        }
      }
      for (size_t i = 0; i < aag.InnerOrderBy().size(); ++i) {
        if (aag.InnerOrderBy()[i].ascending !=
                bag.InnerOrderBy()[i].ascending ||
            aag.InnerOrderBy()[i].nulls_first !=
                bag.InnerOrderBy()[i].nulls_first ||
            !EqualExpressionAst(aag.InnerOrderBy()[i].expression,
                                bag.InnerOrderBy()[i].expression)) {
          return false;
        }
      }
      return true;
    }
    default:
      return false;
  }
}

struct ExpressionAstHash {
  size_t operator()(const Expression& expr) const {
    return static_cast<size_t>(HashExpressionAst(expr));
  }
};

struct ExpressionAstEqual {
  bool operator()(const Expression& a, const Expression& b) const {
    return EqualExpressionAst(a, b);
  }
};

struct GroupedRewriter {
  const Schema& core_schema;
  std::vector<Expression> group_keys;
  std::unordered_map<Expression, size_t, ExpressionAstHash, ExpressionAstEqual>
      group_by_expr;
  std::unordered_map<slot_t, size_t> group_by_core_slot;
  std::vector<Expression> agg_exprs;
  std::unordered_map<Expression, size_t, ExpressionAstHash, ExpressionAstEqual>
      agg_by_expr;
  bool valid{true};

  void RegisterGroupKey(const Expression& expr) {
    if (group_by_expr.contains(expr)) {
      return;
    }
    const size_t idx = group_keys.size();
    bool ok = true;
    if (!ValidateCoreExpr(expr, core_schema, &ok) || !ok) {
      valid = false;
      return;
    }
    group_keys.push_back(expr);
    group_by_expr.emplace(expr, idx);
    if (expr->Type() == TypeTag::kColumnValue) {
      const int off = core_schema.Offset(expr->AsColumnValue().GetColumnName());
      if (off >= 0) {
        group_by_core_slot.emplace(static_cast<slot_t>(off), idx);
      }
    }
  }

  Expression Rewrite(const Expression& expr) {
    if (!valid || !expr) {
      return expr;
    }
    if (const auto it = group_by_expr.find(expr); it != group_by_expr.end()) {
      return MakeSynthCol("__tinylamb_grp_" + std::to_string(it->second));
    }
    if (expr->Type() == TypeTag::kColumnValue) {
      const ColumnName& col = expr->AsColumnValue().GetColumnName();
      const int off = core_schema.Offset(col);
      if (off >= 0) {
        if (const auto sit = group_by_core_slot.find(static_cast<slot_t>(off));
            sit != group_by_core_slot.end()) {
          return MakeSynthCol("__tinylamb_grp_" + std::to_string(sit->second));
        }
      }
      // Bare non-grouped column -> representative-row semantics not lowered in
      // P3a.
      valid = false;
      return {};
    }
    if (expr->Type() == TypeTag::kAggregateExp) {
      const auto& ae = expr->AsAggregateExpression();
      if (ae.NeedsGroupContext() || ae.HasInnerGroupBy() ||
          ae.Having() != AggregateHavingModifier::kNone ||
          !ae.InnerOrderBy().empty() || ae.InnerLimit().has_value() ||
          ae.SecondaryArg() || !ae.TrailingArgs().empty()) {
        valid = false;
        return {};
      }
      const bool is_count_star =
          ae.GetType() == AggregationType::kCount && !ae.Distinct() &&
          ae.Child() && ae.Child()->Type() == TypeTag::kColumnValue &&
          ae.Child()->AsColumnValue().GetColumnName().name == "*";
      if ((!is_count_star &&
           !ValidateCoreExpr(ae.Child(), core_schema, &valid)) ||
          !ValidateCoreExpr(ae.WhereFilter(), core_schema, &valid) || !valid) {
        valid = false;
        return {};
      }
      size_t idx = 0;
      if (const auto ait = agg_by_expr.find(expr); ait != agg_by_expr.end()) {
        idx = ait->second;
      } else {
        idx = agg_exprs.size();
        agg_exprs.push_back(expr);
        agg_by_expr.emplace(expr, idx);
      }
      return MakeSynthCol("__tinylamb_agg_" + std::to_string(idx));
    }
    if (expr->Type() == TypeTag::kConstantValue) {
      return expr;
    }
    switch (expr->Type()) {
      case TypeTag::kBinaryExp: {
        const auto& b = expr->AsBinaryExpression();
        return BinaryExpressionExp(Rewrite(b.Left()), b.Op(),
                                   Rewrite(b.Right()));
      }
      case TypeTag::kUnaryExp: {
        const auto& u = expr->AsUnaryExpression();
        return UnaryExpressionExp(Rewrite(u.Child()), u.Op());
      }
      case TypeTag::kCastExp: {
        const auto& c = expr->AsCastExpression();
        return CastExpressionExp(Rewrite(c.Child()), c.TargetTypeName(),
                                 c.ReturnNullOnError());
      }
      case TypeTag::kCaseExp: {
        const auto& c = expr->AsCaseExpression();
        std::vector<std::pair<Expression, Expression>> clauses;
        clauses.reserve(c.when_clauses_.size());
        for (const auto& [cond, res] : c.when_clauses_) {
          clauses.emplace_back(Rewrite(cond), Rewrite(res));
        }
        return CaseExpressionExp(std::move(clauses), Rewrite(c.else_clause_));
      }
      case TypeTag::kInExp: {
        const auto& in = expr->AsInExpression();
        std::vector<Expression> items;
        items.reserve(in.list_.size());
        for (const auto& item : in.list_) {
          items.push_back(Rewrite(item));
        }
        return InExpressionExp(Rewrite(in.child_), std::move(items));
      }
      case TypeTag::kFunctionCallExp: {
        const auto& fn = expr->AsFunctionCallExpression();
        std::vector<Expression> args;
        args.reserve(fn.Args().size());
        for (const auto& arg : fn.Args()) {
          args.push_back(Rewrite(arg));
        }
        return FunctionCallExp(fn.FuncName(), std::move(args));
      }
      case TypeTag::kArrayExp: {
        const auto& arr = expr->AsArrayExpression();
        std::vector<Expression> elems;
        elems.reserve(arr.Elements().size());
        for (const auto& el : arr.Elements()) {
          elems.push_back(Rewrite(el));
        }
        return ArrayExpressionExp(std::move(elems), arr.ElementSqlType());
      }
      default:
        valid = false;
        return {};
    }
  }
};

class GroupedAggregateReportingSink final : public PipelineSink {
 public:
  explicit GroupedAggregateReportingSink(std::shared_ptr<OocGroupAggSink> inner)
      : inner_(std::move(inner)) {}

  [[nodiscard]] bool SupportsParallelConsume() const noexcept override {
    return inner_->SupportsParallelConsume();
  }
  [[nodiscard]] size_t MinWorkerBudgetBytes() const noexcept override {
    return inner_->MinWorkerBudgetBytes();
  }
  Status Init(PipelineContext* ctx, size_t worker_count = 1) override {
    return inner_->Init(ctx, worker_count);
  }
  Status Consume(PipelineContext* ctx, size_t worker_id,
                 const DataChunk& input) override {
    return inner_->Consume(ctx, worker_id, input);
  }
  Status Combine(PipelineContext* ctx) override { return inner_->Combine(ctx); }
  Status OnSpillRequested(PipelineContext* ctx) override {
    return inner_->OnSpillRequested(ctx);
  }
  Status OnSpillRequested(PipelineContext* ctx, size_t worker_id) override {
    return inner_->OnSpillRequested(ctx, worker_id);
  }
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext* ctx) override {
    return inner_->Finalize(ctx);
  }
  StatusOr<std::shared_ptr<PipelineSource>> TryConsumeExactRowCount(
      PipelineContext* ctx, uint64_t row_count) override {
    return inner_->TryConsumeExactRowCount(ctx, row_count);
  }
  [[nodiscard]] std::string Describe() const override {
    return inner_->Describe();
  }
  void Explain(std::ostream& out, int indent) const override {
    inner_->Explain(out, indent);
  }
  void DumpExplain(std::ostream& out, int indent) const override {
    inner_->DumpExplain(out, indent);
    if (!inner_->Finalized()) {
      return;
    }
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
        << "Aggregate input_rows=" << inner_->TotalInputRows() << " groups=";
    if (inner_->HasDeferredGroupCount()) {
      out << "deferred";
    } else {
      out << inner_->OutputGroupsSnapshot();
    }
    out << "\n";
  }

 private:
  std::shared_ptr<OocGroupAggSink> inner_;
};

bool CanStreamGroupKeys(const std::vector<Expression>& group_keys,
                        const Schema& core_schema) {
  if (group_keys.empty()) {
    return false;
  }
  for (const Expression& key : group_keys) {
    if (!key || key->Type() != TypeTag::kColumnValue) {
      return false;
    }
    const int off = core_schema.Offset(key->AsColumnValue().GetColumnName());
    if (off < 0 || std::cmp_greater_equal(off, core_schema.ColumnCount())) {
      return false;
    }
    const Column& col = core_schema.GetColumn(static_cast<size_t>(off));
    if (col.IsInterval()) {
      return false;
    }
    switch (col.Type()) {
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kVarChar:
      case ValueType::kBytes:
      case ValueType::kNumeric:
        break;
      default:
        return false;
    }
  }
  return true;
}

struct PreparedGroupedPlan {
  std::vector<Expression> group_keys;
  std::vector<Expression> agg_exprs;
  Schema agg_schema;
  Expression having_rewritten;
  std::vector<NamedExpression> proj_items;
  Schema effective_proj_schema;
  std::vector<OocSortSink::KeySpec> order_keys;
  std::vector<NamedExpression> strip_items;
  std::optional<OocGroupAggSink::TopKHint> topk_hint;
  Schema final_schema;
  bool use_stream_agg{false};
  bool distinct{false};
  std::optional<size_t> opt_limit;
  size_t offset{0};
  bool has_limit{false};
  size_t limit{0};
};

std::optional<PreparedGroupedPlan> TryPrepareGroupedPlan(
    const SelectStatement& select, const Schema& core_schema,
    const std::function<Expression(const Expression&)>& resolve_alias,
    const Schema* override_output_schema = nullptr,
    const Plan& core_plan = nullptr) {
  if (!select.WithQueries().empty() || select.WithTies() ||
      select.Qualify() != nullptr || select.HasDistinctOn() ||
      select.AsStruct() || select.IsGroupByAll() || select.ForUpdate() ||
      !select.UnionAll().empty() || select.GetSetOperationTree() != nullptr ||
      relational_detail::HasWindowFunctions(select)) {
    return std::nullopt;
  }
  if (override_output_schema != nullptr &&
      override_output_schema->ColumnCount() != select.SelectList().size()) {
    return std::nullopt;
  }
  if (select.Distinct() && !select.OrderBy().empty()) {
    // DISTINCT before Sort on the OOC lane picks a different survivor
    // representative for groups sharing the visible prefix than the
    // relational lane's first-occurrence fold (the hidden __ord_ payload of
    // the survivor decides the final sort position), inverting the row
    // order between lanes. Delegate the combination to the relational path.
    return std::nullopt;
  }
  for (const NamedExpression& item : select.SelectList()) {
    if (!item.expression || item.star_modifiers != nullptr) {
      return std::nullopt;
    }
    if (item.expression->Type() == TypeTag::kColumnValue &&
        item.expression->AsColumnValue().GetColumnName().name == "*") {
      return std::nullopt;
    }
    if (item.expression->Type() == TypeTag::kFunctionCallExp) {
      const auto& call = item.expression->AsFunctionCallExpression();
      if ((call.FuncName() == "__value_table_value" ||
           call.FuncName() == "__proto_new") &&
          call.Args().size() == 1 && call.Args()[0] &&
          call.Args()[0]->Type() == TypeTag::kColumnValue &&
          call.Args()[0]->AsColumnValue().GetColumnName().name == "*") {
        return std::nullopt;
      }
    }
  }

  auto sub_alias = [&](const Expression& e) -> Expression {
    return resolve_alias ? resolve_alias(e) : e;
  };

  GroupedRewriter rewriter{
      .core_schema = core_schema,
      .group_keys = {},
      .group_by_expr = {},
      .group_by_core_slot = {},
      .agg_exprs = {},
      .agg_by_expr = {},
      .valid = true,
  };
  auto lower_name = [](const std::string& name) {
    std::string lowered = name;
    for (char& c : lowered) {
      c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
    return lowered;
  };
  std::unordered_map<std::string, Expression> select_aliases;
  for (const NamedExpression& item : select.SelectList()) {
    if (!item.name.empty() && item.expression) {
      if (!select_aliases.emplace(lower_name(item.name), item.expression)
               .second) {
        return std::nullopt;
      }
    }
  }
  bool alias_expand_overflow = false;
  auto expand_aliases = [&](const auto& self, const Expression& e,
                            int alias_depth) -> Expression {
    if (!e) {
      return e;
    }
    if (e->Type() == TypeTag::kColumnValue) {
      const ColumnName& col = e->AsColumnValue().GetColumnName();
      if (col.schema.empty() && !rewriter.group_by_expr.contains(e) &&
          core_schema.Offset(col) < 0) {
        if (const auto it = select_aliases.find(lower_name(col.name));
            it != select_aliases.end() && it->second != e) {
          if (alias_depth >= 8) {
            alias_expand_overflow = true;
            return e;
          }
          return self(self, it->second, alias_depth + 1);
        }
      }
      return e;
    }
    std::vector<Expression> children = ExpressionChildren(e);
    if (children.empty()) {
      return e;
    }
    bool changed = false;
    for (Expression& child : children) {
      Expression next = self(self, child, alias_depth);
      if (next != child) {
        changed = true;
        child = std::move(next);
      }
    }
    return changed ? WithExpressionChildren(e, std::move(children)) : e;
  };

  rewriter.agg_exprs.reserve(select.SelectList().size());
  if (!select.IsGroupAll()) {
    rewriter.group_keys.reserve(select.GroupBy().size());
    for (const Expression& g : select.GroupBy()) {
      Expression g_resolved = expand_aliases(expand_aliases, g, 0);
      if (alias_expand_overflow) {
        return std::nullopt;
      }
      rewriter.RegisterGroupKey(g_resolved);
      if (!rewriter.valid) {
        return std::nullopt;
      }
    }
  }

  std::vector<NamedExpression> proj_items;
  proj_items.reserve(select.SelectList().size() + select.OrderBy().size());
  for (size_t i = 0; i < select.SelectList().size(); ++i) {
    const NamedExpression& item = select.SelectList()[i];
    Expression rewritten = rewriter.Rewrite(item.expression);
    if (!rewriter.valid) {
      return std::nullopt;
    }
    std::string out_name = item.name;
    if (override_output_schema != nullptr && out_name.empty()) {
      out_name = override_output_schema->GetColumn(i).Name().name;
    }
    if (out_name.empty()) {
      out_name = "__tinylamb_sel_" + std::to_string(i);
    }
    proj_items.emplace_back(std::move(out_name), std::move(rewritten));
  }

  Expression having_rewritten;
  if (select.Having()) {
    having_rewritten =
        rewriter.Rewrite(expand_aliases(expand_aliases, select.Having(), 0));
    if (alias_expand_overflow || !rewriter.valid) {
      return std::nullopt;
    }
  }

  auto ascii_lower = [](std::string_view sv) {
    std::string out(sv);
    for (char& ch : out) {
      if (ch >= 'A' && ch <= 'Z') {
        ch = static_cast<char>(ch - 'A' + 'a');
      }
    }
    return out;
  };
  std::unordered_set<std::string> reserved_names;
  for (const auto& item : proj_items) {
    reserved_names.insert(ascii_lower(item.name));
  }
  for (const auto& name : select.GroupBy()) {
    reserved_names.insert(ascii_lower(name->ToString()));
  }
  std::vector<OocSortSink::KeySpec> order_keys;
  order_keys.reserve(select.OrderBy().size());
  std::vector<Expression> order_rewritten_exprs;
  order_rewritten_exprs.reserve(select.OrderBy().size());
  for (size_t i = 0; i < select.OrderBy().size(); ++i) {
    const auto& term = select.OrderBy()[i];
    Expression ord_source = term.expression;
    if (!term.ordinal_resolved && ord_source) {
      if (ord_source->Type() == TypeTag::kConstantValue) {
        const Value& val = ord_source->AsConstantValue().GetValue();
        if (val.type == ValueType::kInt64) {
          if (val.value.int_value < 1 ||
              static_cast<size_t>(val.value.int_value) >
                  select.SelectList().size() ||
              !select.SelectList()[static_cast<size_t>(val.value.int_value - 1)]
                   .expression) {
            return std::nullopt;
          }
          ord_source = ReapplyCollation(
              select.SelectList()[static_cast<size_t>(val.value.int_value - 1)]
                  .expression,
              ord_source);
        }
      } else if (const std::optional<CollatedOrdinal> collated =
                     AsCollatedOrdinal(ord_source);
                 collated.has_value()) {
        if (collated->ordinal < 1 ||
            static_cast<size_t>(collated->ordinal) >
                select.SelectList().size() ||
            !select.SelectList()[static_cast<size_t>(collated->ordinal - 1)]
                 .expression) {
          return std::nullopt;
        }
        ord_source = ApplyCollationSpec(
            select.SelectList()[static_cast<size_t>(collated->ordinal - 1)]
                .expression,
            collated->spec);
      }
    }
    Expression ord_rewritten = rewriter.Rewrite(
        expand_aliases(expand_aliases, sub_alias(ord_source), 0));
    if (alias_expand_overflow || !rewriter.valid) {
      return std::nullopt;
    }
    Collation ord_collation = CollationOfExpression(ord_rewritten);
    if (ord_collation == Collation::kNone) {
      ord_collation = CollationOfExpression(ord_source);
    }
    std::string col_name = "__tinylamb_ord_" + std::to_string(i);
    while (reserved_names.contains(ascii_lower(col_name))) {
      col_name.push_back('_');
    }
    reserved_names.insert(ascii_lower(col_name));
    order_rewritten_exprs.push_back(ord_rewritten);
    proj_items.emplace_back(col_name, std::move(ord_rewritten));
    order_keys.push_back(OocSortSink::KeySpec{
        .expression = MakeSynthCol(col_name),
        .ascending = term.ascending,
        .nulls_first = term.nulls_first,  // NOLINT(clang-diagnostic-error)
        .collation = ord_collation,
    });
  }

  if (rewriter.group_keys.empty() && rewriter.agg_exprs.empty()) {
    return std::nullopt;
  }

  // When the upstream core plan already delivers rows ordered by the group
  // keys (ASC NULLS FIRST, matching collation) AND ORDER BY matches a leading
  // prefix of those group keys, stream one group at a time through
  // OocStreamGroupAggSource and elide the downstream OocSortSink.
  bool use_stream_agg = false;
  if (core_plan != nullptr && !select.Distinct() &&
      !rewriter.group_keys.empty() && !order_keys.empty() &&
      order_keys.size() <= rewriter.group_keys.size() &&
      CanStreamGroupKeys(rewriter.group_keys, core_schema)) {
    bool order_matches_prefix = true;
    for (size_t i = 0; i < order_keys.size(); ++i) {
      const Expression& ord_expr = order_rewritten_exprs[i];
      if (!ord_expr || ord_expr->Type() != TypeTag::kColumnValue) {
        order_matches_prefix = false;
        break;
      }
      const std::string expected_col = "__tinylamb_grp_" + std::to_string(i);
      const ColumnName& ord_col = ord_expr->AsColumnValue().GetColumnName();
      if (!ord_col.schema.empty() || ord_col.name != expected_col ||
          !order_keys[i].ascending) {
        order_matches_prefix = false;
        break;
      }
      const int gk_off = core_schema.Offset(
          rewriter.group_keys[i]->AsColumnValue().GetColumnName());
      const Column& gk_col = core_schema.GetColumn(static_cast<size_t>(gk_off));
      if (!order_keys[i].nulls_first.value_or(true) && !gk_col.IsNotNull()) {
        order_matches_prefix = false;
        break;
      }
      const Collation gk_coll =
          CollationOfOrdering({rewriter.group_keys[i]}, core_schema);
      const Collation ord_coll = order_keys[i].collation;
      const bool ord_coll_ok = (gk_coll == Collation::kCaseInsensitive)
                                   ? (ord_coll == Collation::kCaseInsensitive ||
                                      ord_coll == Collation::kNone)
                                   : (ord_coll != Collation::kCaseInsensitive);
      if (!ord_coll_ok) {
        order_matches_prefix = false;
        break;
      }
    }
    if (order_matches_prefix) {
      std::vector<Expression> canonical_keys;
      canonical_keys.reserve(rewriter.group_keys.size());
      for (const Expression& gk : rewriter.group_keys) {
        const int off = core_schema.Offset(gk->AsColumnValue().GetColumnName());
        canonical_keys.push_back(ColumnValueExp(
            core_schema.GetColumn(static_cast<size_t>(off)).Name()));
      }
      const std::vector<bool> asc(canonical_keys.size(), true);
      const std::vector<std::optional<bool>> nulls_first(canonical_keys.size(),
                                                         true);
      const Collation grp_coll =
          CollationOfOrdering(canonical_keys, core_schema);
      const Collation child_coll = core_plan->OrderCollation();
      const bool coll_ok = (grp_coll == Collation::kCaseInsensitive)
                               ? (child_coll == Collation::kCaseInsensitive)
                               : (child_coll != Collation::kCaseInsensitive);
      if (coll_ok && core_plan->IsOrderedBy(canonical_keys, asc, nulls_first)) {
        use_stream_agg = true;
        proj_items.erase(proj_items.begin() + static_cast<std::ptrdiff_t>(
                                                  select.SelectList().size()),
                         proj_items.end());
        order_keys.clear();
        order_rewritten_exprs.clear();
      }
    }
  }

  std::vector<Column> agg_cols;
  agg_cols.reserve(rewriter.group_keys.size() + rewriter.agg_exprs.size());
  for (size_t i = 0; i < rewriter.group_keys.size(); ++i) {
    agg_cols.emplace_back(
        "__tinylamb_grp_" + std::to_string(i),
        InferExprValueType(rewriter.group_keys[i], core_schema));
  }
  for (size_t i = 0; i < rewriter.agg_exprs.size(); ++i) {
    agg_cols.emplace_back(
        "__tinylamb_agg_" + std::to_string(i),
        InferAggValueType(rewriter.agg_exprs[i]->AsAggregateExpression(),
                          core_schema));
  }
  const Schema agg_schema("group_agg", std::move(agg_cols));

  std::vector<Column> proj_cols;
  proj_cols.reserve(proj_items.size());
  for (const auto& item : proj_items) {
    proj_cols.emplace_back(item.name,
                           InferExprValueType(item.expression, agg_schema));
  }
  const Schema proj_schema("group_proj", std::move(proj_cols));

  std::vector<Column> final_cols;
  final_cols.reserve(select.SelectList().size());
  std::vector<NamedExpression> strip_items;
  if (!order_keys.empty()) {
    strip_items.reserve(select.SelectList().size());
    for (size_t i = 0; i < select.SelectList().size(); ++i) {
      final_cols.push_back(proj_schema.GetColumn(i));
      strip_items.emplace_back(proj_items[i].name,
                               MakeSynthCol(proj_items[i].name));
    }
  } else {
    for (size_t i = 0; i < proj_schema.ColumnCount(); ++i) {
      final_cols.push_back(proj_schema.GetColumn(i));
    }
  }

  bool has_dup_sel_names = false;
  if (!order_keys.empty() || select.Distinct()) {
    std::unordered_map<std::string, size_t> seen_names;
    for (size_t i = 0; i < select.SelectList().size(); ++i) {
      if (!seen_names.emplace(ascii_lower(proj_items[i].name), i).second) {
        has_dup_sel_names = true;
        break;
      }
    }
  }
  Schema effective_proj_schema = proj_schema;
  if (has_dup_sel_names) {
    std::vector<Column> uniq_cols;
    uniq_cols.reserve(proj_schema.ColumnCount());
    for (size_t i = 0; i < proj_schema.ColumnCount(); ++i) {
      uniq_cols.push_back(proj_schema.GetColumn(i));
    }
    for (size_t i = 0; i < select.SelectList().size(); ++i) {
      const std::string uname = "__tinylamb_sel_" + std::to_string(i);
      proj_items[i].name = uname;
      uniq_cols[i] = Column(uname, uniq_cols[i].Type());
      if (!order_keys.empty()) {
        strip_items[i] =
            NamedExpression(final_cols[i].Name().name, MakeSynthCol(uname));
      }
    }
    effective_proj_schema = Schema("group_proj", std::move(uniq_cols));
  }

  const std::optional<size_t> opt_limit =
      select.HasLimit() ? std::optional<size_t>(select.Limit()) : std::nullopt;
  std::optional<OocGroupAggSink::TopKHint> topk_hint;
  if (!rewriter.group_keys.empty() && !having_rewritten && !select.Distinct() &&
      !select.WithTies() && !order_keys.empty() && opt_limit.has_value()) {
    OocGroupAggSink::TopKHint candidate;
    candidate.keep_count =
        (*opt_limit <= std::numeric_limits<size_t>::max() - select.Offset())
            ? (*opt_limit + select.Offset())
            : std::numeric_limits<size_t>::max();
    candidate.keys.reserve(order_keys.size());
    bool hint_ok = true;
    for (size_t i = 0; i < order_keys.size(); ++i) {
      const Expression& ord_expr = order_rewritten_exprs[i];
      if (!ord_expr || ord_expr->Type() != TypeTag::kColumnValue) {
        hint_ok = false;
        break;
      }
      const int off =
          agg_schema.Offset(ord_expr->AsColumnValue().GetColumnName());
      if (off < 0 || std::cmp_greater_equal(off, agg_schema.ColumnCount())) {
        hint_ok = false;
        break;
      }
      candidate.keys.push_back(OocGroupAggSink::TopKHintKey{
          .agg_output_slot = static_cast<size_t>(off),
          .ascending = order_keys[i].ascending,
          .nulls_first =
              order_keys[i].nulls_first.value_or(order_keys[i].ascending),
          .collation = order_keys[i].collation,
      });
    }
    if (hint_ok) {
      topk_hint = std::move(candidate);
    }
  }

  Schema final_schema = override_output_schema != nullptr
                            ? *override_output_schema
                            : Schema("group_out", std::move(final_cols));
  return PreparedGroupedPlan{
      .group_keys = std::move(rewriter.group_keys),
      .agg_exprs = std::move(rewriter.agg_exprs),
      .agg_schema = std::move(agg_schema),
      .having_rewritten = std::move(having_rewritten),
      .proj_items = std::move(proj_items),
      .effective_proj_schema = std::move(effective_proj_schema),
      .order_keys = std::move(order_keys),
      .strip_items = std::move(strip_items),
      .topk_hint = std::move(topk_hint),
      .final_schema = std::move(final_schema),
      .use_stream_agg = use_stream_agg,
      .distinct = select.Distinct(),
      .opt_limit = opt_limit,
      .offset = select.Offset(),
      .has_limit = select.HasLimit(),
      .limit = select.Limit(),
  };
}

Status EmitPreparedGroupedStages(PreparedGroupedPlan* prep,
                                 const Schema& core_schema,
                                 PipelineGraph* graph, LoweredStream* stream) {
  if (auto* ptss =
          dynamic_cast<ParallelTableScanSource*>(stream->source.get())) {
    bool scan_ops_ok = true;
    for (const auto& op : stream->operators) {
      if (!op ||
          (dynamic_cast<const FilterOp*>(op.get()) == nullptr &&
           dynamic_cast<const ProjectOp*>(op.get()) == nullptr &&
           dynamic_cast<const FusedFilterProjectOp*>(op.get()) == nullptr &&
           dynamic_cast<const RenameOp*>(op.get()) == nullptr &&
           dynamic_cast<const LimitOp*>(op.get()) == nullptr)) {
        scan_ops_ok = false;
        break;
      }
    }
    if (scan_ops_ok) {
      ptss->SetCapturePositions(false);
    }
  }

  if (prep->use_stream_agg) {
    stream->source = std::make_shared<OocStreamGroupAggSource>(
        std::move(stream->source), std::move(stream->operators), core_schema,
        std::move(prep->group_keys), std::move(prep->agg_exprs), Expression{},
        prep->agg_schema, "StreamAggregate", /*explain_header=*/"",
        /*require_ordered_input=*/true);
    stream->operators.clear();
    stream->schema = prep->agg_schema;
    stream->scan_origin.reset();
  } else {
    auto inner_agg = std::make_shared<OocGroupAggSink>(
        core_schema, std::move(prep->group_keys), std::move(prep->agg_exprs),
        prep->agg_schema, "GroupAgg");
    if (prep->topk_hint.has_value()) {
      inner_agg->SetTopKHint(std::move(*prep->topk_hint));
    }
    if (!::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_FUSED_FILTER_AGG") &&
        !stream->operators.empty()) {
      if (const auto* filter_op =
              dynamic_cast<const FilterOp*>(stream->operators.back().get());
          filter_op != nullptr && filter_op->Predicate() != nullptr &&
          !relational_detail::ContainsQuery(filter_op->Predicate())) {
        const Schema& f_schema = filter_op->InputSchema();
        bool schema_matches =
            (f_schema.ColumnCount() == core_schema.ColumnCount());
        for (size_t i = 0; schema_matches && i < f_schema.ColumnCount(); ++i) {
          if (f_schema.GetColumn(i).Name() != core_schema.GetColumn(i).Name()) {
            schema_matches = false;
          }
        }
        if (schema_matches) {
          inner_agg->SetInputFilter(filter_op->Predicate());
          stream->operators.pop_back();
        }
      }
    }
    auto agg_sink =
        std::make_shared<GroupedAggregateReportingSink>(std::move(inner_agg));
    RETURN_IF_FAIL(PipelineLowering::BreakWithSink(
        graph, stream, std::move(agg_sink), "GroupAgg", prep->agg_schema));
  }

  if (prep->having_rewritten) {
    stream->operators.push_back(
        std::make_shared<FilterOp>(prep->having_rewritten, prep->agg_schema));
  }

  stream->operators.push_back(std::make_shared<ProjectOp>(
      std::move(prep->proj_items), prep->agg_schema));
  if (prep->distinct) {
    auto all_columns_distinct_sink = std::make_shared<OocDistinctSink>(
        prep->effective_proj_schema, std::vector<slot_t>{}, "Distinct");
    RETURN_IF_FAIL(PipelineLowering::BreakWithSink(
        graph, stream, std::move(all_columns_distinct_sink), "Distinct",
        prep->effective_proj_schema));
  }
  stream->schema = prep->effective_proj_schema;

  if (!prep->order_keys.empty()) {
    const std::string label = prep->opt_limit.has_value() ? "TopN" : "Sort";
    auto sort_sink = std::make_shared<OocSortSink>(
        std::move(prep->order_keys), stream->schema, prep->opt_limit,
        prep->offset, label);
    RETURN_IF_FAIL(PipelineLowering::BreakWithSink(
        graph, stream, std::move(sort_sink), label, stream->schema));
    stream->operators.push_back(std::make_shared<ProjectOp>(
        std::move(prep->strip_items), prep->effective_proj_schema));
  } else if (prep->opt_limit.has_value() || prep->offset > 0) {
    stream->operators.push_back(
        std::make_shared<LimitOp>(prep->limit, prep->offset, prep->has_limit));
  }
  stream->schema = prep->final_schema;
  stream->scan_origin.reset();
  return Status::kSuccess;
}

}  // namespace

StatusOr<bool> TryLowerGroupedPlanNode(const Plan& plan,
                                       TransactionContext& ctx,
                                       const CustomPlanLowerer& custom_hook,
                                       PipelineGraph* graph,
                                       LoweredStream* out) {
  if (!plan || plan->NodeKind() != PlanKind::kGroupBy || graph == nullptr ||
      out == nullptr) {
    return false;
  }
  const auto* gb = static_cast<const GroupByPlan*>(plan.get());
  if (!gb->Child() || !gb->Statement()) {
    return false;
  }
  const Schema& core_schema = gb->Child()->GetSchema();
  const Schema& expected_schema = gb->GetSchema();
  std::optional<PreparedGroupedPlan> prep =
      TryPrepareGroupedPlan(*gb->Statement(), core_schema, /*resolve_alias=*/{},
                            &expected_schema, gb->Child());
  if (!prep.has_value()) {
    return false;
  }
  LoweredStream child_stream;
  RETURN_IF_FAIL(PipelineLowering::LowerNode(gb->Child(), ctx, custom_hook,
                                             graph, &child_stream));
  RETURN_IF_FAIL(
      EmitPreparedGroupedStages(&*prep, core_schema, graph, &child_stream));
  *out = std::move(child_stream);
  return true;
}

CustomPlanLowerer MakeGroupedPlanLowerer(CustomPlanLowerer fallback) {
  auto hook_box = std::make_shared<CustomPlanLowerer>();
  std::weak_ptr<CustomPlanLowerer> weak_hook = hook_box;
  *hook_box = [weak_hook, fallback = std::move(fallback)](
                  const Plan& plan, TransactionContext& ctx,
                  PipelineGraph* graph, LoweredStream* out) -> StatusOr<bool> {
    const std::shared_ptr<CustomPlanLowerer> locked = weak_hook.lock();
    const CustomPlanLowerer& self_hook = locked ? *locked : CustomPlanLowerer{};
    ASSIGN_OR_RETURN(bool, handled,
                     TryLowerGroupedPlanNode(plan, ctx, self_hook, graph, out));
    if (handled) {
      return true;
    }
    if (fallback) {
      return fallback(plan, ctx, graph, out);
    }
    return false;
  };
  return
      [hook_box](const Plan& plan, TransactionContext& ctx,
                 PipelineGraph* graph, LoweredStream* out) -> StatusOr<bool> {
        return (*hook_box)(plan, ctx, graph, out);
      };
}

StatusOr<std::optional<PipelineGraph>> TryLowerGroupedStatementToPipeline(
    const SelectStatement& select, const Plan& core_plan,
    TransactionContext& ctx, std::function<std::string()> explain_text_producer,
    const std::function<Expression(const Expression&)>& resolve_alias,
    bool capture_explain) {
  if (!core_plan) {
    return std::optional<PipelineGraph>(std::nullopt);
  }
  const Schema& core_schema = core_plan->GetSchema();
  std::optional<PreparedGroupedPlan> prep =
      TryPrepareGroupedPlan(select, core_schema, resolve_alias,
                            /*override_output_schema=*/nullptr, core_plan);
  if (!prep.has_value()) {
    return std::optional<PipelineGraph>(std::nullopt);
  }

  PipelineGraph graph;
  graph.capture_explain = capture_explain;
  graph.plan_explain_producer = capture_explain
                                    ? std::move(explain_text_producer)
                                    : std::function<std::string()>{};
  LoweredStream stream;
  RETURN_IF_FAIL(PipelineLowering::LowerRootStream(
      core_plan, ctx, MakeGroupedPlanLowerer(), &graph, &stream));
  RETURN_IF_FAIL(
      EmitPreparedGroupedStages(&*prep, core_schema, &graph, &stream));

  const size_t root_id = graph.stages.size();
  graph.stages.push_back(PipelineStage{
      .id = root_id,
      .name = "Output",
      .source = std::move(stream.source),
      .operators = std::move(stream.operators),
      .sink = nullptr,
      .output_binding = nullptr,
  });
  graph.output_schema = std::move(stream.schema);

  // EmitRowCount()==0 also means "cardinality unknown" (no statistics,
  // subqueries), not necessarily an empty input. Request a sensible working-set
  // floor so the grant does not collapse to the 256 KiB clamp and thrash disk
  // spill when ample query memory is available; QueryMemoryCoordinator still
  // clamps to the active pool/per-query budget under memory pressure.
  const size_t raw_emit_rows = core_plan->EmitRowCount();
  const size_t core_rows = std::max<size_t>(raw_emit_rows, 1024);
  const size_t core_cols = std::max<size_t>(1, core_schema.ColumnCount());
  constexpr size_t kEstimatedBytesPerCell = 24;
  size_t est_bytes =
      // ~24 bytes per Value slot is an optimistic fixed-size estimate;
      // VARCHAR/PAX cells can be much larger. This guards size_t overflow,
      // not a real memory bound.
      core_rows > std::numeric_limits<size_t>::max() / kEstimatedBytesPerCell /
                      core_cols
          ? std::numeric_limits<size_t>::max()
          : core_rows * core_cols * kEstimatedBytesPerCell;
  if (raw_emit_rows == 0) {
    est_bytes = std::max<size_t>(est_bytes, size_t{64} << 20);
  } else {
    est_bytes = std::max<size_t>(est_bytes, size_t{4} << 20);
  }
  const size_t min_grant = std::clamp<size_t>(core_cols, 64, 256) << 10;
  PipelineLowering::FinalizeGraphPasses(core_plan, &graph, est_bytes, min_grant,
                                        /*force_blocking_grant=*/true);
  const auto& budget = ProcessMemoryBudget::Global();
  if (budget.AlwaysSpillEnabled()) {
    graph.requested_dop = 1;
  } else {
    const size_t work_rows =
        std::max(core_plan->AccessRowCount(), raw_emit_rows);
    const size_t dop_tasks = work_rows == 0
                                 ? std::numeric_limits<size_t>::max()
                                 : std::max<size_t>(1, work_rows / 4096);
    size_t requested = ParallelWorkerCount(dop_tasks);
    if (budget.OpMemoryOverrideBytes() > 0) {
      requested = QueryMemoryGrant::ComputeEffectiveDop(
          requested, budget.OpMemoryOverrideBytes(), graph.min_grant_bytes);
    }
    graph.requested_dop = std::max<size_t>(1, requested);
  }
  return std::optional<PipelineGraph>(std::move(graph));
}

}  // namespace tinylamb
