/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/rewrite.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <limits>
#include <memory>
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
#include "common/literal_like_pattern.hpp"
#include "common/log_message.hpp"
#include "common/string_util.hpp"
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
#include "expression/interval_expression.hpp"
#include "expression/json_doc.hpp"
#include "expression/lambda_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/query_expression.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "type/collation.hpp"
#include "type/column_name.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {

namespace {

using BO = BinaryOperation;
using UO = UnaryOperation;
using TT = TypeTag;
using VT = ValueType;
using E = Expression;
using EB = ExpressionBindings;
using VE = std::vector<E>;
using SV = std::string_view;
using SOV = StatusOr<Value>;
constexpr size_t kNpos = SV::npos;
const auto& AsBin(const E& e) { return e->AsBinaryExpression(); }
const auto& AsUn(const E& e) { return e->AsUnaryExpression(); }
const auto& AsFn(const E& e) { return e->AsFunctionCallExpression(); }
const auto& AsCase(const E& e) { return e->AsCaseExpression(); }
const auto& AsCast(const E& e) { return e->AsCastExpression(); }
const auto& AsIn(const E& e) { return e->AsInExpression(); }

bool IsCmpOrDistinct(BO op) {
  return IsComparison(op) || op == BO::kIsDistinctFrom ||
         op == BO::kIsNotDistinctFrom;
}
bool IsBoolBin(BO op) {
  return op == BO::kAnd || op == BO::kOr || op == BO::kXor;
}
bool IsArithOrShift(BO op) {
  return op == BO::kAdd || op == BO::kSubtract || op == BO::kMultiply ||
         op == BO::kDivide || op == BO::kModulo || op == BO::kShiftLeft ||
         op == BO::kShiftRight;
}
bool IsBoolUnary(UO op) {
  return op == UO::kNot || op == UO::kIsTrue || op == UO::kIsNotTrue ||
         op == UO::kIsFalse || op == UO::kIsNotFalse;
}
const Value& CVal(const E& e) { return e->AsConstantValue().GetValue(); }
bool HasType(const E& e, TT t) { return e && e->Type() == t; }
E Bin(Expression l, BO op, Expression r) {
  return BinaryExpressionExp(std::move(l), op, std::move(r));
}
E Un(Expression c, UO op) { return UnaryExpressionExp(std::move(c), op); }
E Lit(const Value& v = Value{}) { return ConstantValueExp(v); }
E CastExp(Expression c, std::string t, bool safe = false) {
  return CastExpressionExp(std::move(c), std::move(t), safe);
}
bool WordIn(SV space_padded, SV lower_word) {
  if (lower_word.empty() || lower_word.find(' ') != kNpos ||
      lower_word.size() + 2 > 64) {
    return false;
  }
  std::array<char, 64> needle{};
  needle[0] = ' ';
  std::copy(lower_word.begin(), lower_word.end(), needle.data() + 1);
  needle[lower_word.size() + 1] = ' ';
  return space_padded.find(SV(needle.data(), lower_word.size() + 2)) != kNpos;
}

}  // namespace

Volatility GetFunctionVolatility(SV func_name) {
  static constexpr size_t kMaxLowered = 64;
  if (func_name.size() > kMaxLowered) {
    return Volatility::kImmutable;
  }
  std::array<char, kMaxLowered> lowered{};
  for (size_t i = 0; i < func_name.size(); ++i) {
    lowered[i] = AsciiToLower(func_name[i]);
  }
  const SV name(lowered.data(), func_name.size());
  if (WordIn(" rand random uuid generate_uuid newid ", name)) {
    return Volatility::kVolatile;
  }
  return WordIn(
             " now current_timestamp current_date current_time "
             "current_datetime localtimestamp localtime utc_timestamp ",
             name)
             ? Volatility::kStable
             : Volatility::kImmutable;
}

namespace {

thread_local const Schema* g_active_rewrite_schema = nullptr;
const Schema* ActiveRewriteSchema() { return g_active_rewrite_schema; }
const Schema& ActiveOrEmptySchema() {
  static const Schema kEmpty;
  return g_active_rewrite_schema != nullptr ? *g_active_rewrite_schema : kEmpty;
}
TT SafeResultType(const E& expr, const Schema& schema) {
  if (!expr) {
    return TT::kInvalid;
  }
  try {
    return expr->ResultType(schema).GetType();
  } catch (const std::exception&) {
    return TT::kInvalid;
  }
}
[[nodiscard]] size_t ExpressionChildCount(const E& expr) {
  if (!expr) {
    return 0;
  }
  switch (expr->Type()) {
    case TT::kBinaryExp:
      return 2;
    case TT::kUnaryExp:
    case TT::kAggregateExp:
    case TT::kCastExp:
      return 1;
    case TT::kCaseExp: {
      const auto& c = AsCase(expr);
      return (c.when_clauses_.size() * 2) + (c.else_clause_ ? 1U : 0U);
    }
    case TT::kInExp:
      return 1U + AsIn(expr).list_.size();
    case TT::kFunctionCallExp:
      return AsFn(expr).Args().size();
    case TT::kArrayExp:
      return expr->AsArrayExpression().Elements().size();
    case TT::kQueryExp:
      return expr->AsQueryExpression().Test() ? 1U : 0U;
    case TT::kWindowFunctionExp: {
      const auto& w = expr->AsWindowFunctionCallExpression();
      return w.args.size() + (w.where_filter ? 1U : 0U) +
             w.inner_order_by.size() + w.partition_by.size() +
             w.order_by.size() + (w.frame_start.offset ? 1U : 0U) +
             (w.frame_end.offset ? 1U : 0U);
    }
    default:
      return 0;
  }
}

template <typename Fn>
bool ForEachExpressionChildWhile(  // NOLINT(misc-no-recursion)
    const E& expr, Fn&& fn) {
  if (!expr) {
    return true;
  }
  const auto all = [&fn](const auto& vec) {
    return std::ranges::all_of(vec, fn);
  };
  switch (expr->Type()) {
    case TT::kBinaryExp:
      return fn(AsBin(expr).Left()) && fn(AsBin(expr).Right());
    case TT::kUnaryExp:
      return fn(AsUn(expr).Child());
    case TT::kAggregateExp:
      return fn(expr->AsAggregateExpression().Child());
    case TT::kCaseExp: {
      const auto& c = AsCase(expr);
      for (const auto& [cond, res] : c.when_clauses_) {
        if (!fn(cond) || !fn(res)) {
          return false;
        }
      }
      return !c.else_clause_ || fn(c.else_clause_);
    }
    case TT::kInExp:
      return fn(AsIn(expr).child_) && all(AsIn(expr).list_);
    case TT::kFunctionCallExp:
      return all(AsFn(expr).Args());
    case TT::kArrayExp:
      return all(expr->AsArrayExpression().Elements());
    case TT::kCastExp:
      return fn(AsCast(expr).Child());
    case TT::kQueryExp:
      return !expr->AsQueryExpression().Test() ||
             fn(expr->AsQueryExpression().Test());
    case TT::kWindowFunctionExp: {
      const auto& w = expr->AsWindowFunctionCallExpression();
      const auto terms = [&fn](const std::vector<WindowOrderTerm>& ts) {
        return std::ranges::all_of(
            ts, [&fn](const auto& t) { return fn(t.expression); });
      };
      return all(w.args) && (!w.where_filter || fn(w.where_filter)) &&
             terms(w.inner_order_by) && all(w.partition_by) &&
             terms(w.order_by) &&
             (!w.frame_start.offset || fn(w.frame_start.offset)) &&
             (!w.frame_end.offset || fn(w.frame_end.offset));
    }
    default:  // kLambdaExp stays opaque to generic child walkers.
      return true;
  }
}

template <typename Fn>
bool ForEachAggregateAllSlotsWhile(const AggregateExpression& agg, Fn&& fn) {
  if (!fn(agg.Child()) || (agg.HasWhereFilter() && !fn(agg.WhereFilter())) ||
      (agg.HavingCondition() && !fn(agg.HavingCondition()))) {
    return false;
  }
  for (const auto& t : agg.InnerOrderBy()) {
    if (t.expression && !fn(t.expression)) {
      return false;
    }
  }
  return (!agg.SecondaryArg() || fn(agg.SecondaryArg())) &&
         std::ranges::all_of(agg.TrailingArgs(), fn) &&
         std::ranges::all_of(agg.InnerGroupBy(), fn);
}
template <typename Pred>
bool AllExpressionChildren(const E& e, Pred&& p) {
  return ForEachExpressionChildWhile(e, std::forward<Pred>(p));
}
template <typename Pred>
bool AnyExpressionChild(const E& e, Pred&& p) {
  return !ForEachExpressionChildWhile(e, [&p](const E& c) { return !p(c); });
}
E WithExpressionChildrenSpan(const E& expr, std::span<E> children,
                             VE* owned_vec = nullptr);

template <typename MapFn>
std::optional<E> MapExpressionChildren(const E& expr, MapFn&& map_fn) {
  const size_t n = ExpressionChildCount(expr);
  if (n == 0) {
    return expr;
  }
  std::array<E, 4> buf{};
  VE heap;
  if (n > buf.size()) {
    heap.resize(n);
  }
  std::span<E> out =
      heap.empty() ? std::span<E>(buf.data(), n) : std::span<E>(heap);
  size_t idx = 0;
  ForEachExpressionChildWhile(expr, [&](const E& c) {
    out[idx++] = c;
    return true;
  });
  bool changed = false;
  for (E& ch : out) {
    std::optional<E> mapped = map_fn(ch);
    if (!mapped) {
      return std::nullopt;
    }
    changed |= mapped->get() != ch.get();
    ch = std::move(*mapped);
  }
  return changed ? WithExpressionChildrenSpan(expr, out) : expr;
}
bool HasNestedWindowCall(const E& node) {  // NOLINT(misc-no-recursion)
  return node && !HasType(node, TT::kQueryExp) &&
         (HasType(node, TT::kWindowFunctionExp) ||
          AnyExpressionChild(node, HasNestedWindowCall));
}

}  // namespace

bool SafeToReduceEvaluationCount(  // NOLINT(misc-no-recursion)
    const E& expr) {
  if (!expr) {
    return false;
  }
  if ((ActiveRewriteSchema() != nullptr &&
       !ExpressionCannotThrowForPlanner(expr)) ||
      HasType(expr, TT::kQueryExp) || HasType(expr, TT::kAggregateExp)) {
    return false;
  }
  if (HasType(expr, TT::kFunctionCallExp) &&
      GetFunctionVolatility(AsFn(expr).FuncName()) != Volatility::kImmutable) {
    return false;
  }
  return AllExpressionChildren(expr, SafeToReduceEvaluationCount);
}

bool ContainsVolatileCall(  // NOLINT(misc-no-recursion)
    const E& expr) {
  if (!expr) {
    return false;
  }
  if (HasType(expr, TT::kFunctionCallExp) &&
      GetFunctionVolatility(AsFn(expr).FuncName()) == Volatility::kVolatile) {
    return true;
  }
  if (HasType(expr, TT::kAggregateExp)) {
    return !ForEachAggregateAllSlotsWhile(
        expr->AsAggregateExpression(),
        [](const E& s) { return !ContainsVolatileCall(s); });
  }
  return AnyExpressionChild(expr, ContainsVolatileCall);
}

namespace {

bool TimestampShapedConstant(SV s) {
  return s.size() >= 19 && s[4] == '-' && s[7] == '-' &&
         (s[10] == ' ' || s[10] == 'T') && s[13] == ':' && s[16] == ':';
}
bool JsonNestingExceedsDepth(SV text, int max_depth) {
  int depth = 0;
  bool in_str = false;
  bool esc = false;
  for (const char c : text) {
    if (in_str) {
      const bool was = esc;
      esc = !esc && c == '\\';
      if (!was && c == '"') {
        in_str = false;
      }
    } else if (c == '"') {
      in_str = true;
    } else if (c == '[' || c == '{') {
      if (++depth >= max_depth) {
        return true;
      }
    } else if ((c == ']' || c == '}') && depth > 0) {
      --depth;
    }
  }
  return false;
}

}  // namespace

SOV EvaluateJsonFunctionCall(SV func_name, SV json_str, SV path_str,
                             bool is_json_input) {
  using JV = json_doc::JVal;
  const std::string name = AsciiToLower(func_name);
  if (!json_doc::ParsePathSegments(path_str).has_value()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Invalid JSONPath: " + std::string(path_str));
  }
  if (!json_text::IsValid(json_str)) {
    return JsonNestingExceedsDepth(json_str, 256)
               ? SOV(StatusError(
                     StatusCode::kInvalidArgument,
                     "JSON parsing failed due to deeply nested array/object"))
               : SOV(Value{});
  }
  const JV root = json_doc::ParseJsonSimple(json_str);
  const JV* cur = json_doc::NavigateJsonPath(root, path_str);
  if (name == "json_exists") {
    return Value(cur != nullptr);
  }
  if (cur == nullptr) {
    return Value{};
  }
  if (WordIn(" json_extract_array json_query_array json_value_array "
             "json_extract_string_array ",
             name)) {
    if (cur->type != JV::kArr) {
      return Value{};
    }
    const bool scalar =
        name == "json_value_array" || name == "json_extract_string_array";
    std::vector<Value> elems;
    elems.reserve(cur->arr.size());
    for (const auto& it : cur->arr) {
      if (!it) {
        continue;
      }
      if (!scalar) {
        elems.emplace_back(std::string(it->canonical()));
      } else if (it->type == JV::kNull) {
        elems.emplace_back();
      } else {
        elems.emplace_back(
            std::string(it->type == JV::kStr ? it->str : it->raw));
      }
    }
    return Value::Array(std::move(elems), "STRING");
  }
  if (name == "json_value" || name == "json_extract_scalar") {
    return (cur->type == JV::kNull || cur->type == JV::kArr ||
            cur->type == JV::kObj)
               ? Value{}
               : Value(
                     std::string(cur->type == JV::kStr ? cur->str : cur->raw));
  }
  if (!is_json_input && cur->type == JV::kNull) {
    return Value{};
  }
  Value out(std::string(cur->canonical()));
  return is_json_input ? out.WithJson() : out;
}

namespace {

VE SplitBinaryChain(const E& expr, BO op) {
  VE parts;
  VE pending{expr};
  while (!pending.empty()) {
    const Expression node = std::move(pending.back());
    pending.pop_back();
    if (!node) {
      continue;
    }
    if (HasType(node, TT::kBinaryExp) && AsBin(node).Op() == op) {
      pending.push_back(AsBin(node).Right());
      pending.push_back(AsBin(node).Left());
    } else {
      parts.push_back(node);
    }
  }
  return parts;
}
E CombineBinaryChain(const VE& exprs, BO op, bool empty_default) {
  if (exprs.empty()) {
    return Lit(Value(empty_default));
  }
  Expression res = exprs.front();
  for (size_t i = 1; i < exprs.size(); ++i) {
    res = Bin(std::move(res), op, exprs[i]);
  }
  return res;
}
VE SplitDisjuncts(const E& expr) { return SplitBinaryChain(expr, BO::kOr); }
E CombineDisjuncts(const VE& exprs) {
  return CombineBinaryChain(exprs, BO::kOr, false);
}
bool ExtractRegexPrefix(SV pat, std::string& prefix, std::string& rem) {
  if (pat.empty() || pat.front() != '^') {
    return false;
  }
  constexpr SV kMeta = ".*+?^$[](){}|\\";
  prefix.clear();
  size_t i = 1;
  while (i < pat.size()) {
    if (pat[i] == '\\' && i + 1 < pat.size() &&
        kMeta.find(pat[i + 1]) != kNpos) {
      prefix.push_back(pat[i + 1]);
      i += 2;
    } else if (kMeta.find(pat[i]) != kNpos) {
      break;
    } else {
      prefix.push_back(pat[i++]);
    }
  }
  rem = std::string(pat.substr(i));
  return true;
}
bool Same(const E& l, const E& r) {
  return SamePrintedExpression(l, r) &&
         (!HasType(l, TT::kConstantValue) || !HasType(r, TT::kConstantValue) ||
          (CVal(l).type == CVal(r).type &&
           CVal(l).Collation() == CVal(r).Collation()));
}
bool IsConstant(const E& expr) {
  return HasType(expr, TT::kConstantValue) && !ContainsParameterSlot(expr);
}
bool IsNullConstant(const E& expr) {
  return IsConstant(expr) && CVal(expr).IsNull();
}
struct SchemaBoundExprType {
  VT type{VT::kNull};
  bool is_unsigned{false}, is_interval{false}, is_boolean{false};
  Collation collation{Collation::kNone};
  bool is_constant{false};
  Value const_val{};
};
using SB = SchemaBoundExprType;
using OSB = std::optional<SB>;

SB MakeSB(VT vt, bool b = false, bool u = false, bool iv = false,
          Collation col = Collation::kNone) {
  return {.type = vt,
          .is_unsigned = u,
          .is_interval = iv,
          .is_boolean = b,
          .collation = col};
}
SB BoolType() { return MakeSB(VT::kInt64, true); }
SB NullBoolType() { return MakeSB(VT::kNull, true); }

bool SchemaTypesComparableNonThrowing(const SB& a, const SB& b) {
  if (a.is_interval || b.is_interval ||
      (a.collation != Collation::kNone && b.collation != Collation::kNone &&
       a.collation != b.collation)) {
    return false;
  }
  if (a.type == VT::kNull || b.type == VT::kNull ||
      ((a.type == VT::kInt64 || a.type == VT::kDouble) &&
       (b.type == VT::kInt64 || b.type == VT::kDouble)) ||
      (a.type == VT::kDate && b.type == VT::kDate && !a.is_unsigned &&
       !b.is_unsigned) ||
      (a.type == VT::kVarChar && b.type == VT::kVarChar)) {
    return true;
  }
  const auto date_str = [](const SB& d, const SB& s) {
    return d.type == VT::kDate && !d.is_unsigned && s.is_constant &&
           s.type == VT::kVarChar &&
           TryEvaluateBinary(BO::kEquals, Value::DateFromDays(0), s.const_val)
               .HasValue();
  };
  return date_str(a, b) || date_str(b, a);
}

OSB MakeConstantSchemaBoundType(const Value& val) {
  if (!val.IsNull() && val.type != VT::kInt64 && val.type != VT::kDouble &&
      val.type != VT::kDate && val.type != VT::kVarChar) {
    return std::nullopt;
  }
  const bool n = val.IsNull();
  const bool is_bool =
      n || (val.type == VT::kInt64 && !val.IsUnsigned() &&
            (val.value.int_value == 0 || val.value.int_value == 1));
  SB r = MakeSB(
      n ? VT::kNull : val.type, is_bool, !n && val.IsUnsigned(),
      !n && val.IsInterval(),
      (!n && val.type == VT::kVarChar) ? CollationOf(val) : Collation::kNone);
  r.is_constant = true;
  r.const_val = val;
  return r;
}
OSB TryEvalClosedConstSchemaType(const E& expr) {
  if (ContainsParameterSlot(expr) || !expr->TouchedColumns().empty()) {
    return std::nullopt;
  }
  SOV ev = expr->TryEvaluate(Row{}, Schema{});
  return ev.HasValue() ? MakeConstantSchemaBoundType(ev.Value()) : std::nullopt;
}
bool MergeSchemaBoundBranch(std::optional<SB>& res, const SB& bt) {
  if (bt.type == VT::kNull) {
    return true;
  }
  if (!res.has_value()) {
    res = MakeSB(bt.type, bt.is_boolean, bt.is_unsigned, bt.is_interval,
                 bt.collation);
    return true;
  }
  if (res->type == bt.type && res->is_unsigned == bt.is_unsigned &&
      res->is_interval == bt.is_interval && res->collation == bt.collation) {
    res->is_boolean = res->is_boolean && bt.is_boolean;
    return true;
  }
  return false;
}

// Lean proof: lean/TinylambOpt/PredicateAndRelationalLowering.lean

OSB TryResolveSchemaBoundNonThrowingType(  // NOLINT(misc-no-recursion)
    const E& expr, const Schema& schema, size_t depth = 0) {
  if (!expr || depth > 128) {
    return std::nullopt;
  }
  const auto rec = [&](const E& x) {
    return TryResolveSchemaBoundNonThrowingType(x, schema, depth + 1);
  };
  const auto opt_if = [](bool ok, SB v) { return ok ? OSB(v) : std::nullopt; };
  const auto str_ok = [](const SB& t) {
    return !t.is_interval && (t.type == VT::kVarChar || t.type == VT::kNull);
  };
  const auto no_ci = [](const SB& t) {
    return t.collation != Collation::kCaseInsensitive;
  };
  switch (expr->Type()) {
    case TT::kConstantValue:
      return ContainsParameterSlot(expr)
                 ? std::nullopt
                 : MakeConstantSchemaBoundType(CVal(expr));
    case TT::kColumnValue: {
      const ColumnName& col = expr->AsColumnValue().GetColumnName();
      if (col.name.empty() || col.name == "*") {
        return std::nullopt;
      }
      const Column* hit = nullptr;
      for (size_t i = 0; i < schema.ColumnCount(); ++i) {
        const Column& c = schema.GetColumn(i);
        if (!IdentifierEquals(c.Name().name, col.name) ||
            (!col.schema.empty() &&
             !IdentifierEquals(c.Name().schema, col.schema))) {
          continue;
        }
        if (hit != nullptr) {
          return std::nullopt;
        }
        hit = &c;
      }
      if (hit == nullptr || hit->IsInterval() ||
          (hit->Type() != VT::kInt64 && hit->Type() != VT::kDouble &&
           hit->Type() != VT::kDate && hit->Type() != VT::kVarChar &&
           hit->Type() != VT::kArray)) {
        return std::nullopt;
      }
      return MakeSB(hit->Type(), false, hit->IsUnsigned());
    }
    case TT::kUnaryExp: {
      const auto& un = AsUn(expr);
      const auto ct = rec(un.Child());
      if (!ct) {
        return std::nullopt;
      }
      if (ct->is_constant) {
        SOV ev = TryEvaluateUnary(un.Op(), ct->const_val);
        return ev.HasValue() ? MakeConstantSchemaBoundType(ev.Value())
                             : std::nullopt;
      }
      const UO op = un.Op();
      if (op == UO::kIsNull || op == UO::kIsNotNull) {
        return BoolType();
      }
      return IsBoolUnary(op)
                 ? opt_if(ct->is_boolean || ct->type == VT::kNull, BoolType())
             : op == UO::kMinus
                 ? opt_if(ct->type == VT::kDouble || ct->type == VT::kNull,
                          MakeSB(ct->type))
             : op == UO::kBitwiseNot
                 ? opt_if(ct->type == VT::kInt64 || ct->type == VT::kNull,
                          MakeSB(ct->type, false, ct->is_unsigned))
                 : std::nullopt;
    }
    case TT::kBinaryExp: {
      const auto& bin = AsBin(expr);
      const auto lt = rec(bin.Left());
      const auto rt = rec(bin.Right());
      if (!lt || !rt) {
        return std::nullopt;
      }
      const BO op = bin.Op();
      if (lt->is_constant && rt->is_constant) {
        SOV ev = TryEvaluateBinary(op, lt->const_val, rt->const_val);
        return ev.HasValue() ? MakeConstantSchemaBoundType(ev.Value())
                             : std::nullopt;
      }
      if (IsBoolBin(op)) {
        return opt_if(lt->is_boolean && rt->is_boolean, BoolType());
      }
      if (IsCmpOrDistinct(op)) {
        return opt_if(SchemaTypesComparableNonThrowing(*lt, *rt), BoolType());
      }
      if (op == BO::kLike || op == BO::kNotLike) {
        if (!str_ok(*lt) || !no_ci(*lt) || !str_ok(*rt) || !no_ci(*rt)) {
          return std::nullopt;
        }
        if (HasType(bin.Right(), TT::kConstantValue)) {
          const Value& pat = CVal(bin.Right());
          return opt_if(pat.IsNull() || (pat.type == VT::kVarChar &&
                                         !HasTrailingUnescapedBackslash(
                                             pat.value.varchar_value)),
                        BoolType());
        }
        return opt_if(rt->type == VT::kNull, BoolType());
      }
      return opt_if(op == BO::kSubtract && lt->type == VT::kDate &&
                        rt->type == VT::kDate && !lt->is_unsigned &&
                        !rt->is_unsigned,
                    MakeSB(VT::kInt64));
    }
    case TT::kInExp: {
      const auto& in = AsIn(expr);
      const auto ct = rec(in.child_);
      if (!ct) {
        return std::nullopt;
      }
      for (const E& item : in.list_) {
        const auto it = rec(item);
        if (!it || !SchemaTypesComparableNonThrowing(*ct, *it)) {
          return std::nullopt;
        }
      }
      return BoolType();
    }
    case TT::kCaseExp: {
      const auto& c = AsCase(expr);
      OSB res;
      for (const auto& [cond, val] : c.when_clauses_) {
        const auto vt = rec(cond) ? rec(val) : std::nullopt;
        if (!vt || !MergeSchemaBoundBranch(res, *vt)) {
          return std::nullopt;
        }
      }
      if (c.else_clause_) {
        const auto et = rec(c.else_clause_);
        if (!et || !MergeSchemaBoundBranch(res, *et)) {
          return std::nullopt;
        }
      }
      return res.value_or(NullBoolType());
    }
    case TT::kFunctionCallExp: {
      const auto& fn = AsFn(expr);
      if (GetFunctionVolatility(fn.FuncName()) != Volatility::kImmutable) {
        return std::nullopt;
      }
      const std::string name = AsciiToLower(fn.FuncName());
      std::vector<SB> ats;
      ats.reserve(fn.Args().size());
      for (const E& arg : fn.Args()) {
        const auto at = rec(arg);
        if (!at) {
          return std::nullopt;
        }
        ats.push_back(*at);
      }
      if ((name == "coalesce" && !ats.empty()) ||
          (name == "ifnull" && ats.size() == 2)) {
        OSB res;
        for (const auto& at : ats) {
          if (!MergeSchemaBoundBranch(res, at)) {
            return std::nullopt;
          }
        }
        return res.value_or(NullBoolType());
      }
      if (name == "nullif" && ats.size() == 2) {
        return opt_if(SchemaTypesComparableNonThrowing(ats[0], ats[1]),
                      MakeSB(ats[0].type, ats[0].is_boolean, ats[0].is_unsigned,
                             ats[0].is_interval, ats[0].collation));
      }
      if ((name == "substr" || name == "substring") &&
          (ats.size() == 2 || ats.size() == 3)) {
        bool len_safe = (ats.size() == 2) || ats[2].type == VT::kNull;
        if (!len_safe && !ats[2].is_unsigned && ats[2].type == VT::kInt64 &&
            HasType(fn.Args()[2], TT::kConstantValue)) {
          const Value& v = CVal(fn.Args()[2]);
          len_safe = v.IsNull() || (v.type == VT::kInt64 && !v.IsUnsigned() &&
                                    v.value.int_value >= 0);
        }
        return opt_if(
            str_ok(ats[0]) && !ats[1].is_unsigned &&
                (ats[1].type == VT::kInt64 || ats[1].type == VT::kNull) &&
                len_safe,
            MakeSB(VT::kVarChar, false, false, false, ats[0].collation));
      }
      if (ats.size() == 1 && str_ok(ats[0])) {
        if (WordIn(" lower upper trim ltrim rtrim ", name)) {
          return MakeSB(VT::kVarChar, false, false, false, ats[0].collation);
        }
        if (WordIn(" length char_length character_length byte_length "
                   "octet_length ",
                   name)) {
          return MakeSB(VT::kInt64);
        }
      }
      if ((name == "starts_with" || name == "ends_with") && ats.size() == 2 &&
          str_ok(ats[0]) && str_ok(ats[1]) && no_ci(ats[0]) && no_ci(ats[1])) {
        return BoolType();
      }
      if (ats.size() == 1 &&
          (ats[0].type == VT::kDate || ats[0].type == VT::kNull) &&
          WordIn(" extract_year extract_month extract_day extract_quarter "
                 "extract_dayofweek extract_dayofyear ",
                 name)) {
        if (auto f = ats[0].is_constant ? TryEvalClosedConstSchemaType(expr)
                                        : std::nullopt) {
          return f;
        }
        return MakeSB(VT::kInt64);
      }
      return std::ranges::all_of(ats,
                                 [](const auto& a) { return a.is_constant; })
                 ? TryEvalClosedConstSchemaType(expr)
                 : std::nullopt;
    }
    case TT::kCastExp:
    case TT::kIntervalExp: {
      const bool all_c = AllExpressionChildren(expr, [&](const E& ch) {
        const auto cht = rec(ch);
        return cht && cht->is_constant;
      });
      return all_c ? TryEvalClosedConstSchemaType(expr) : std::nullopt;
    }
    case TT::kArrayExp:
      return MakeSB(VT::kArray);
    default:
      return std::nullopt;
  }
}

bool ExpressionCannotThrow(const E& expr) {  // NOLINT(misc-no-recursion)
  if (!expr) {
    return false;
  }
  if (const Schema* s = ActiveRewriteSchema();
      s != nullptr && s->ColumnCount() > 0 &&
      TryResolveSchemaBoundNonThrowingType(expr, *s).has_value()) {
    return true;
  }
  switch (expr->Type()) {
    case TT::kConstantValue:
    case TT::kColumnValue:
      return true;
    case TT::kBinaryExp: {
      const auto& bin = AsBin(expr);
      return (IsCmpOrDistinct(bin.Op()) || IsBoolBin(bin.Op())) &&
             ExpressionCannotThrow(bin.Left()) &&
             ExpressionCannotThrow(bin.Right()) && IsConstant(bin.Left()) &&
             IsConstant(bin.Right()) &&
             TryEvaluateBinary(bin.Op(), CVal(bin.Left()), CVal(bin.Right()))
                 .HasValue();
    }
    case TT::kUnaryExp: {
      const auto op = AsUn(expr).Op();
      return (op == UO::kIsNull || op == UO::kIsNotNull) &&
             ExpressionCannotThrow(AsUn(expr).Child());
    }
    case TT::kInExp: {
      const auto& in = AsIn(expr);
      if (!ExpressionCannotThrow(in.child_)) {
        return false;
      }
      if (!IsConstant(in.child_)) {
        return in.list_.empty();
      }
      const Value ch = CVal(in.child_);
      return std::ranges::all_of(in.list_, [&](const E& item) {
        if (!IsConstant(item)) {
          return false;
        }
        const Value& cand = CVal(item);
        return !HaveConflictingCollations(ch, cand) &&
               (ch.IsNull() || cand.IsNull() ||
                TryEvaluateBinary(BO::kEquals, ch, cand).HasValue());
      });
    }
    default:
      return false;
  }
}
bool IsInt64Constant(const E& expr, int64_t* out = nullptr) {
  if (!IsConstant(expr)) {
    return false;
  }
  const Value& c = CVal(expr);
  if (c.IsNull() || c.type != VT::kInt64 || c.IsUnsigned()) {
    return false;
  }
  if (out != nullptr) {
    *out = c.value.int_value;
  }
  return true;
}
bool ConstantBool(const E& expr, bool* value) {
  int64_t v = 0;
  if (!IsInt64Constant(expr, &v) || (v != 0 && v != 1)) {
    return false;
  }
  *value = v != 0;
  return true;
}
BO FlipComparison(BO op) {
  return op == BO::kLessThan            ? BO::kGreaterThan
         : op == BO::kLessThanEquals    ? BO::kGreaterThanEquals
         : op == BO::kGreaterThan       ? BO::kLessThan
         : op == BO::kGreaterThanEquals ? BO::kLessThanEquals
                                        : op;
}
BO NegateComparison(BO op) {
  return op == BO::kEquals              ? BO::kNotEquals
         : op == BO::kNotEquals         ? BO::kEquals
         : op == BO::kLessThan          ? BO::kGreaterThanEquals
         : op == BO::kLessThanEquals    ? BO::kGreaterThan
         : op == BO::kGreaterThan       ? BO::kLessThanEquals
         : op == BO::kGreaterThanEquals ? BO::kLessThan
                                        : op;
}
bool IsNumConst(const E& e, int64_t iv, double dv) {
  int64_t v = 0;
  return IsInt64Constant(e, &v)
             ? v == iv
             : (IsConstant(e) && CVal(e).type == VT::kDouble &&
                CVal(e).value.double_value == dv);
}
bool IsZero(const E& e) {
  return IsNumConst(e, 0, 0.0) && (CVal(e).type != VT::kDouble ||
                                   !std::signbit(CVal(e).value.double_value));
}
bool IsOne(const E& e) { return IsNumConst(e, 1, 1.0); }

std::optional<int64_t> NegativeInt64Constant(const E& expr) {
  int64_t v = 0;
  if (!IsInt64Constant(expr, &v) || v >= 0 ||
      v == std::numeric_limits<int64_t>::min()) {
    return std::nullopt;
  }
  return v;
}
bool HasLikeWildcard(SV p) {
  return p.find('%') != kNpos || p.find('_') != kNpos;
}
bool HasLikeEscape(SV p) { return p.find('\\') != kNpos; }

constexpr size_t kMaxRewriteDepth = 512;

TT ActType(const E& e) { return SafeResultType(e, ActiveOrEmptySchema()); }
bool StaticallyInt64(const E& e) { return ActType(e) == TT::kBigInt; }
bool StaticallyDouble(const E& e) { return ActType(e) == TT::kDouble; }
bool StaticallyNumericDecimal(const E& e) { return ActType(e) == TT::kNumeric; }
bool StaticallyNumeric(const E& e) {
  const TT t = ActType(e);
  return t == TT::kBigInt || t == TT::kDouble || t == TT::kNumeric;
}
bool StaticallyProvesNonDouble(const E& e) {
  const TT t = ActType(e);
  return e && t != TT::kDouble && t != TT::kInvalid;
}
template <typename Fn>
bool AnyWrapperBranch(const E& expr, Fn&& pred) {
  if (HasType(expr, TT::kCaseExp)) {
    const auto& c = AsCase(expr);
    return std::ranges::any_of(c.when_clauses_,
                               [&](const auto& w) { return pred(w.second); }) ||
           (c.else_clause_ && pred(c.else_clause_));
  }
  if (HasType(expr, TT::kFunctionCallExp)) {
    const auto& fn = AsFn(expr);
    const std::string& nm = fn.FuncName();
    const auto& args = fn.Args();
    if (WordIn(" coalesce ifnull greatest least iferror ", nm)) {
      return std::ranges::any_of(args, pred);
    }
    if ((nm == "nullif" || nm == "nulliferror") && !args.empty()) {
      return pred(args[0]);
    }
    if (nm == "if" && args.size() >= 3) {
      return pred(args[1]) || pred(args[2]);
    }
  }
  return false;
}

bool StaticallyNonNumeric(  // NOLINT(misc-no-recursion)
    const E& expr) {
  if (!expr) {
    return false;
  }
  if (HasType(expr, TT::kConstantValue)) {
    const Value& v = CVal(expr);
    return !v.IsNull() && v.type != VT::kInt64 && v.type != VT::kDouble;
  }
  if (AnyWrapperBranch(expr, StaticallyNonNumeric)) {
    return true;
  }
  const TT t = ActType(expr);
  return t != TT::kBigInt && t != TT::kDouble && t != TT::kNumeric &&
         t != TT::kInvalid;
}

bool ContainsUnsignedOperand(  // NOLINT(misc-no-recursion)
    const E& expr, const Schema& schema) {
  if (!expr) {
    return false;
  }
  switch (expr->Type()) {
    case TT::kColumnValue: {
      const int off = schema.Offset(expr->AsColumnValue().GetColumnName());
      return off >= 0 && schema.GetColumn(off).IsUnsigned();
    }
    case TT::kConstantValue:
      return CVal(expr).IsUnsigned();
    case TT::kCastExp:
      return AsciiToUpper(AsCast(expr).TargetTypeName()).starts_with("UINT");
    default:
      return AnyExpressionChild(expr, [&](const E& ch) {
        return ContainsUnsignedOperand(ch, schema);
      });
  }
}
bool MayBeUnsigned(const E& expr) {
  return ContainsUnsignedOperand(expr, ActiveOrEmptySchema());
}
E PreserveNumericIdentity(const E& input, const E& identity, BO op) {
  if (!StaticallyNumeric(input)) {
    return {};
  }
  const bool add = op == BO::kAdd;
  if (IsInt64Constant(identity)) {
    return (add && !StaticallyProvesNonDouble(input)) ? E{} : input;
  }
  if (StaticallyInt64(input)) {
    return CastExp(input, "FLOAT64");
  }
  return (!add && StaticallyDouble(input)) ? input : E{};
}
bool StaticallyNonBoolean(  // NOLINT(misc-no-recursion)
    const E& expr) {
  if (!expr) {
    return false;
  }
  if (StaticallyNonNumeric(expr) || StaticallyDouble(expr) ||
      StaticallyNumericDecimal(expr)) {
    return true;
  }
  switch (expr->Type()) {
    case TT::kColumnValue: {
      const Schema* s = ActiveRewriteSchema();
      if (s == nullptr) {
        return true;
      }
      const int off = s->Offset(expr->AsColumnValue().GetColumnName());
      return off < 0 || !s->GetColumn(static_cast<size_t>(off)).IsBool();
    }
    case TT::kConstantValue:
      return IsConstant(expr) && !CVal(expr).IsNull() &&
             CVal(expr).type == VT::kInt64 &&
             (CVal(expr).IsUnsigned() || (CVal(expr).value.int_value != 0 &&
                                          CVal(expr).value.int_value != 1));
    case TT::kBinaryExp:
      return IsArithOrShift(AsBin(expr).Op());
    case TT::kUnaryExp:
      return AsUn(expr).Op() == UO::kMinus ||
             AsUn(expr).Op() == UO::kBitwiseNot;
    case TT::kFunctionCallExp: {
      const auto& fn = AsFn(expr);
      const std::string& nm = fn.FuncName();
      if (WordIn(" coalesce ifnull greatest least iferror ", nm)) {
        return fn.Args().empty() ||
               std::ranges::any_of(fn.Args(), StaticallyNonBoolean);
      }
      if ((nm == "nullif" || nm == "nulliferror") && !fn.Args().empty()) {
        return StaticallyNonBoolean(fn.Args()[0]);
      }
      if (nm == "if" && fn.Args().size() >= 3) {
        return StaticallyNonBoolean(fn.Args()[1]) ||
               StaticallyNonBoolean(fn.Args()[2]);
      }
      return !WordIn(
          " regexp_contains starts_with ends_with contains_substr "
          "is_nan is_inf like ilike bool lax_bool ",
          nm);
    }
    case TT::kCastExp: {
      const std::string u = AsciiToUpper(AsCast(expr).TargetTypeName());
      return u != "BOOL" && u != "BOOLEAN";
    }
    case TT::kCaseExp:
      return AnyWrapperBranch(expr, StaticallyNonBoolean);
    default:
      return false;
  }
}

}  // namespace

bool ExpressionCannotThrowForPlanner(const E& expr) {
  return ExpressionCannotThrow(expr);
}
ExpressionPattern ExpressionPattern::Any(std::string capture) {
  ExpressionPattern p;
  p.capture_ = std::move(capture);
  return p;
}
ExpressionPattern ExpressionPattern::Type(TypeTag type, std::string capture) {
  ExpressionPattern p;
  p.type_ = type;
  p.capture_ = std::move(capture);
  return p;
}
ExpressionPattern ExpressionPattern::Binary(
    std::optional<BinaryOperation> operation, ExpressionPattern left,
    ExpressionPattern right, std::string capture) {
  ExpressionPattern p;
  p.type_ = TT::kBinaryExp;
  p.binary_operation_ = operation;
  p.children_.push_back(std::move(left));
  p.children_.push_back(std::move(right));
  p.capture_ = std::move(capture);
  return p;
}
ExpressionPattern ExpressionPattern::Unary(
    std::optional<UnaryOperation> operation, ExpressionPattern child,
    std::string capture) {
  ExpressionPattern p;
  p.type_ = TT::kUnaryExp;
  p.unary_operation_ = operation;
  p.children_.push_back(std::move(child));
  p.capture_ = std::move(capture);
  return p;
}
bool ExpressionPattern::Match(  // NOLINT(misc-no-recursion)
    const E& expr, ExpressionBindings* bindings) const {
  if (!expr || (type_ && expr->Type() != *type_) ||
      (binary_operation_ && AsBin(expr).Op() != *binary_operation_) ||
      (unary_operation_ && AsUn(expr).Op() != *unary_operation_)) {
    return false;
  }
  const auto bind = [&](EB& dst) {
    if (capture_.empty()) {
      return true;
    }
    const auto [it, inserted] = dst.emplace(capture_, expr);
    return inserted || Same(it->second, expr);
  };
  if (children_.empty()) {
    return bind(*bindings);
  }
  if (ExpressionChildCount(expr) != children_.size()) {
    return false;
  }
  EB local = *bindings;
  if (!bind(local)) {
    return false;
  }
  size_t idx = 0;
  if (!ForEachExpressionChildWhile(expr, [&](const E& ch) {
        return children_[idx++].Match(ch, &local);
      })) {
    return false;
  }
  *bindings = std::move(local);
  return true;
}
Expression ExpressionRule::Apply(const E& expr) const {
  ExpressionBindings bindings;
  return pattern_.Match(expr, &bindings) ? rewrite_(expr, bindings) : nullptr;
}
ExpressionRuleSet& ExpressionRuleSet::Add(ExpressionRule rule) {
  Remove(rule.Name());
  rules_.push_back(std::move(rule));
  return *this;
}
bool ExpressionRuleSet::Remove(SV name) {
  const auto old = rules_.size();
  std::erase_if(rules_,
                [&](const ExpressionRule& r) { return r.Name() == name; });
  return rules_.size() != old;
}
bool ExpressionRuleSet::Contains(SV name) const {
  return std::ranges::any_of(
      rules_, [&](const ExpressionRule& r) { return r.Name() == name; });
}
ScopedActiveRewriteSchema::ScopedActiveRewriteSchema(const Schema* schema)
    : saved_(g_active_rewrite_schema) {
  g_active_rewrite_schema = schema;
}
ScopedActiveRewriteSchema::~ScopedActiveRewriteSchema() {
  g_active_rewrite_schema = saved_;
}
bool SafeToReduceEvaluationCountWithSchema(const E& expr,
                                           const Schema& schema) {
  const ScopedActiveRewriteSchema scope(&schema);
  return SafeToReduceEvaluationCount(expr);
}

namespace {

bool SideCanBeDouble(  // NOLINT(misc-no-recursion)
    const E& side, const Schema& schema) {
  if (!side) {
    return false;
  }
  return (HasType(side, TT::kConstantValue) &&
          CVal(side).type == VT::kDouble) ||
         AnyExpressionChild(
             side, [&](const E& ch) { return SideCanBeDouble(ch, schema); }) ||
         SafeResultType(side, schema) == TT::kDouble;
}
E TypedNullCast(TT tag, E expr) {
  const char* name = (tag == TT::kBigInt || tag == TT::kInteger) ? "INT64"
                     : tag == TT::kDouble                        ? "FLOAT64"
                     : tag == TT::kNumeric                       ? "NUMERIC"
                     : tag == TT::kDate                          ? "DATE"
                     : tag == TT::kVarChar                       ? "VARCHAR"
                     : tag == TT::kBytes                         ? "BYTES"
                                                                 : nullptr;
  return name != nullptr ? CastExp(std::move(expr), name) : E{};
}
E FoldedConstant(const E& expr, const Value& value) {
  if (value.IsNull() && expr) {
    const TT t = SafeResultType(expr, ActiveOrEmptySchema());
    if (t == TT::kArray) {
      return {};
    }
    if (Expression typed = TypedNullCast(t, Lit())) {
      return typed;
    }
  }
  if (!value.IsNull() && value.IsInterval() &&
      IntervalValue::TryParse(value.value.varchar_value).HasValue()) {
    return IntervalExpressionExp(0, "", std::string(value.value.varchar_value));
  }
  return Lit(value);
}

bool IsProvenNonIntervalVarChar(const E& input) {
  if (!input) {
    return false;
  }
  if (HasType(input, TT::kConstantValue)) {
    if (ContainsParameterSlot(input)) {
      return false;
    }
    const Value& v = CVal(input);
    return v.IsNull() || (v.type == VT::kVarChar && !v.IsInterval());
  }
  const Schema* s = ActiveRewriteSchema();
  if (s == nullptr || s->ColumnCount() == 0) {
    return false;
  }
  const auto r = TryResolveSchemaBoundNonThrowingType(input, *s);
  return r && r->type == VT::kVarChar && !r->is_interval;
}

// ---- Rule helpers extracted from ExpressionRuleSet::Default() ---------------

E FoldClosedExpr(const E& expr, const EB& /*b*/) {
  if (ContainsParameterSlot(expr)) {
    return {};
  }
  SOV folded = expr->TryEvaluate(Row(), Schema());
  return folded.HasValue() ? FoldedConstant(expr, folded.MoveValue()) : E{};
}
E FoldInRule(const E& e, const EB& /*b*/) {
  if (!AllExpressionChildren(e, IsConstant) || ContainsParameterSlot(e)) {
    return {};
  }
  SOV folded = e->TryEvaluate(Row(), Schema());
  return folded.HasValue() ? Lit(folded.MoveValue()) : E{};
}
E FoldFunctionRule(const E& e, const EB& b) {
  const auto& fn = AsFn(e);
  if (GetFunctionVolatility(fn.FuncName()) != Volatility::kImmutable) {
    return {};
  }
  const bool vec_cast =
      fn.FuncName() == "__cast_vector" || fn.FuncName() == "__safe_cast_vector";
  const bool ok = AllExpressionChildren(e, [&](const E& a) {
    return HasType(a, TT::kConstantValue) || HasType(a, TT::kIntervalExp) ||
           (vec_cast && HasType(a, TT::kArrayExp) &&
            std::ranges::all_of(a->AsArrayExpression().Elements(), IsConstant));
  });
  return ok ? FoldClosedExpr(e, b) : E{};
}
E SingletonInRule(const E& e, const EB& /*b*/) {
  const auto& in = AsIn(e);
  const auto non_str_c = [](const E& op) {
    return IsConstant(op) && CVal(op).type != VT::kVarChar;
  };
  if (in.list_.size() != 1 || IsNullConstant(in.list_.front()) ||
      (!non_str_c(in.child_) && !non_str_c(in.list_.front()))) {
    return {};
  }
  return Bin(in.child_, BO::kEquals, in.list_.front());
}
E BooleanIdentityRule(const E& expr, const EB& b) {
  const auto op = AsBin(expr).Op();
  if (op != BO::kAnd && op != BO::kOr) {
    return {};
  }
  bool lv = false;
  bool rv = false;
  const bool has_l = ConstantBool(b.at("left"), &lv);
  const bool has_r = ConstantBool(b.at("right"), &rv);
  const bool absorb = (op == BO::kOr);
  if (has_l && lv != absorb) {
    return StaticallyNonBoolean(b.at("right")) ? E{} : b.at("right");
  }
  if (has_r && rv != absorb) {
    return StaticallyNonBoolean(b.at("left")) ? E{} : b.at("left");
  }
  if (has_l && lv == absorb) {
    return Lit(Value(absorb));
  }
  if (has_r && rv == absorb && !StaticallyNonBoolean(b.at("left")) &&
      ExpressionCannotThrow(b.at("left"))) {
    return Lit(Value(absorb));
  }
  return {};
}

bool AllBranchesNumericOrNull(const E& node, const Schema& ts) {
  if (!node) {
    return true;
  }
  const bool is_wrap =
      HasType(node, TT::kCaseExp) ||
      (HasType(node, TT::kFunctionCallExp) &&
       WordIn(" coalesce ifnull greatest least iferror nullif nulliferror if ",
              AsFn(node).FuncName()));
  if (is_wrap) {
    return !AnyWrapperBranch(
        node, [&](const E& sub) { return !AllBranchesNumericOrNull(sub, ts); });
  }
  if (HasType(node, TT::kBinaryExp) && IsArithOrShift(AsBin(node).Op())) {
    const auto& b = AsBin(node);
    return AllBranchesNumericOrNull(b.Left(), ts) &&
           AllBranchesNumericOrNull(b.Right(), ts);
  }
  if (HasType(node, TT::kUnaryExp) &&
      (AsUn(node).Op() == UO::kMinus || AsUn(node).Op() == UO::kBitwiseNot)) {
    return AllBranchesNumericOrNull(AsUn(node).Child(), ts);
  }
  const TT t = SafeResultType(node, ts);
  return t == TT::kBigInt || t == TT::kInteger || t == TT::kDouble ||
         t == TT::kNumeric || (t == TT::kInvalid && IsNullConstant(node));
}

// Lean proof: lean/TinylambOpt/ScalarOverflowAndCoreAlgebra.lean
E SimplifyCaseRule(const E& expr, const EB& /*b*/) {
  const auto& src = AsCase(expr);
  std::vector<std::pair<E, E>> clauses;
  clauses.reserve(src.when_clauses_.size());
  Expression otherwise = src.else_clause_;
  bool changed = false;
  for (const auto& [cond, res] : src.when_clauses_) {
    if (!IsConstant(cond)) {
      clauses.emplace_back(cond, res);
      continue;
    }
    changed = true;
    const Value& v = CVal(cond);
    if (v.IsNull() || !v.Truthy()) {
      continue;
    }
    otherwise = res;
    break;
  }
  if (!changed) {
    return {};
  }
  const Schema& ts = ActiveOrEmptySchema();
  const TT ot = SafeResultType(expr, ts);
  Expression simp = clauses.empty() ? (otherwise ? otherwise : Lit())
                                    : CaseExpressionExp(std::move(clauses),
                                                        std::move(otherwise));
  const TT st = SafeResultType(simp, ts);
  const bool null_c = IsNullConstant(simp);
  const bool simp_int = st == TT::kBigInt || st == TT::kInteger;
  if (ot == TT::kDouble && st != TT::kDouble) {
    return ((simp_int || st == TT::kNumeric || null_c) &&
            AllBranchesNumericOrNull(simp, ts))
               ? CastExp(std::move(simp), "FLOAT64")
               : E{};
  }
  if (ot == TT::kNumeric && st != TT::kNumeric) {
    return ((simp_int || null_c) && AllBranchesNumericOrNull(simp, ts))
               ? CastExp(std::move(simp), "NUMERIC")
               : E{};
  }
  if ((ot != TT::kDouble && st == TT::kDouble) ||
      (ot != TT::kNumeric && st == TT::kNumeric) ||
      (ot == TT::kInvalid && st != TT::kInvalid) ||
      (ot != TT::kInvalid && st == TT::kInvalid && !null_c)) {
    return {};
  }
  if (null_c && ot != TT::kInvalid) {
    return (ot == TT::kBigInt || ot == TT::kInteger || ot == TT::kVarChar ||
            ot == TT::kDate)
               ? TypedNullCast(ot, std::move(simp))
               : E{};
  }
  return simp;
}

E NotComparisonRule(const E& /*e*/, const EB& b) {
  const auto op = AsBin(b.at("binary")).Op();
  if (!IsComparison(op)) {
    return {};
  }
  if (op != BO::kEquals && op != BO::kNotEquals) {
    const Schema* s = ActiveRewriteSchema();
    if (s == nullptr) {
      return {};
    }
    const auto& bin = AsBin(b.at("binary"));
    const E& l = bin.Left();
    const E& r = bin.Right();
    if (SideCanBeDouble(l, *s) || SideCanBeDouble(r, *s) ||
        SafeResultType(l, *s) == TT::kArray ||
        SafeResultType(r, *s) == TT::kArray) {
      return {};
    }
  }
  return Bin(b.at("left"), NegateComparison(op), b.at("right"));
}
E MultiplyNeg1Rule(const E& /*e*/, const EB& b) {
  const auto try_s = [](const E& a, const E& o) {
    int64_t v = 0;
    return (IsInt64Constant(a, &v) && v == -1 && !IsConstant(o) &&
            StaticallyNumeric(o) && !MayBeUnsigned(o))
               ? Un(o, UO::kMinus)
               : E{};
  };
  if (E r = try_s(b.at("left"), b.at("right"))) {
    return r;
  }
  return try_s(b.at("right"), b.at("left"));
}
E DoubleNegArithRule(const E& /*e*/, const EB& b) {
  const E& c = b.at("child");
  return (!StaticallyNonNumeric(c) && StaticallyDouble(c)) ? c : E{};
}
E DedupeInRule(const E& e, const EB& /*b*/) {
  const auto& in = AsIn(e);
  VE items;
  items.reserve(in.list_.size());
  bool changed = false;
  for (const E& item : in.list_) {
    if (SafeToReduceEvaluationCount(item) &&
        std::ranges::any_of(items,
                            [&](const E& kept) { return Same(kept, item); })) {
      changed = true;
    } else {
      items.push_back(item);
    }
  }
  return changed ? InExpressionExp(in.child_, std::move(items)) : E{};
}

E UniformCaseRule(const E& e, const EB& /*b*/) {
  const auto& src = AsCase(e);
  if (!src.else_clause_) {
    return {};
  }
  for (const auto& [cond, res] : src.when_clauses_) {
    const bool const_mismatch =
        HasType(res, TT::kConstantValue) &&
        HasType(src.else_clause_, TT::kConstantValue) &&
        (CVal(res).IsUnsigned() != CVal(src.else_clause_).IsUnsigned() ||
         CVal(res).IsInterval() != CVal(src.else_clause_).IsInterval());
    if (!Same(res, src.else_clause_) || const_mismatch ||
        !ExpressionCannotThrow(cond) || !SafeToReduceEvaluationCount(cond)) {
      return {};
    }
  }
  return src.else_clause_;
}
E LikeToCmpRule(const E& l, const E& pat_exp, BO target_op) {
  if (!l || !HasType(pat_exp, TT::kConstantValue) ||
      ContainsParameterSlot(pat_exp) || !IsProvenNonIntervalVarChar(l)) {
    return {};
  }
  const Value& pat = CVal(pat_exp);
  if (pat.IsNull() || pat.type != VT::kVarChar || pat.IsInterval() ||
      HasLikeWildcard(pat.value.varchar_value) ||
      HasLikeEscape(pat.value.varchar_value) ||
      TimestampShapedConstant(pat.value.varchar_value)) {
    return {};
  }
  return Bin(l, target_op, pat_exp);
}
E NotInNullRule(const E& /*e*/, const EB& b) {
  const auto& in = AsIn(b.at("in"));
  bool has_null = false;
  VE non_null;
  non_null.reserve(in.list_.size());
  for (const auto& item : in.list_) {
    if (IsNullConstant(item)) {
      has_null = true;
    } else {
      non_null.push_back(item);
    }
  }
  if (!has_null) {
    return {};
  }
  if (non_null.empty()) {
    return ExpressionCannotThrow(in.child_) ? Lit() : E{};
  }
  Expression check = non_null.size() == 1
                         ? Bin(in.child_, BO::kEquals, non_null[0])
                         : InExpressionExp(in.child_, std::move(non_null));
  return CaseExpressionExp({{std::move(check), Lit(Value(false))}}, Lit());
}

E BoolEqRule(const E& e, const EB& b) {
  if (AsBin(e).Op() != BO::kEquals || !IsConstant(b.at("right"))) {
    return {};
  }
  const Value& v = CVal(b.at("right"));
  const E& l = b.at("left");
  if (v.IsNull() || v.type != VT::kInt64 ||
      (v.value.int_value != 0 && v.value.int_value != 1) ||
      !HasType(l, TT::kUnaryExp)) {
    return {};
  }
  const UO op = AsUn(l).Op();
  if (!IsBoolUnary(op) || op == UO::kNot) {
    return {};
  }
  const UO comp = op == UO::kIsTrue      ? UO::kIsNotTrue
                  : op == UO::kIsNotTrue ? UO::kIsTrue
                  : op == UO::kIsFalse   ? UO::kIsNotFalse
                                         : UO::kIsFalse;
  return v.value.int_value == 1 ? l : Un(AsUn(l).Child(), comp);
}

E SimplifyNullifPair(const E& expr, const E& a, const E& b,
                     bool lower_to_case) {
  if (IsConstant(a) && IsConstant(b)) {
    const Value& va = CVal(a);
    const Value& vb = CVal(b);
    if (va.IsNull()) {
      return FoldedConstant(expr, Value());
    }
    if (vb.IsNull()) {
      return a;
    }
    auto eq = TryEvaluateBinary(BO::kEquals, va, vb);
    return eq.HasValue()
               ? (eq.Value().Truthy() ? FoldedConstant(expr, Value()) : a)
               : E{};
  }
  if (Same(a, b)) {
    return (StaticallyProvesNonDouble(a) && ExpressionCannotThrow(a) &&
            SafeToReduceEvaluationCount(a))
               ? Lit()
               : E{};
  }
  if (IsNullConstant(a)) {
    return IsConstant(b) ? Lit() : E{};
  }
  if (IsNullConstant(b)) {
    return a;
  }
  if (!lower_to_case || !SafeToReduceEvaluationCount(a)) {
    return {};
  }
  return CaseExpressionExp({{Bin(a, BO::kEquals, b), Lit()}}, a);
}

E CoalesceNullifRule(const E& e, const EB& /*b*/) {
  const auto& fn = AsFn(e);
  if (IdentifierEquals(fn.FuncName(), "coalesce")) {
    if (fn.Args().empty()) {
      return {};
    }
    VE args;
    for (const auto& a : fn.Args()) {
      if (!IsNullConstant(a) || a->ResultType(Schema{}).IsValid()) {
        args.push_back(a);
      }
    }
    return args.empty()       ? Lit()
           : args.size() == 1 ? args.front()
           : args.size() != fn.Args().size()
               ? FunctionCallExp("coalesce", std::move(args))
               : E{};
  }
  return (IdentifierEquals(fn.FuncName(), "nullif") && fn.Args().size() == 2)
             ? SimplifyNullifPair(e, fn.Args()[0], fn.Args()[1], false)
             : E{};
}

E JsonPathFoldRule(const E& e, const EB& /*b*/) {
  const auto& fn = AsFn(e);
  const std::string name = AsciiToLower(fn.FuncName());
  if (!WordIn(" json_extract json_query json_value json_extract_scalar "
              "json_extract_array json_query_array json_value_array "
              "json_extract_string_array json_exists ",
              name) ||
      fn.Args().empty() || fn.Args().size() > 2 ||
      (name == "json_exists" && fn.Args().size() != 2)) {
    return {};
  }
  const auto str_arg = [&](size_t i) -> const Value* {
    if (!HasType(fn.Args()[i], TT::kConstantValue)) {
      return nullptr;
    }
    const Value& v = CVal(fn.Args()[i]);
    return (!v.IsNull() && v.type == VT::kVarChar) ? &v : nullptr;
  };
  const Value* jv = str_arg(0);
  const Value* pv = fn.Args().size() == 2 ? str_arg(1) : nullptr;
  if (jv == nullptr || (fn.Args().size() == 2 && pv == nullptr)) {
    return {};
  }
  auto res = EvaluateJsonFunctionCall(
      fn.FuncName(), jv->value.varchar_value,
      pv != nullptr ? SV(pv->value.varchar_value) : "$", jv->IsJson());
  return res.HasValue() ? Lit(res.MoveValue()) : E{};
}

E JsonFamilyFoldRule(const E& e, const EB& /*b*/) {
  const auto& fn = AsFn(e);
  if (!json_doc::family::IsJsonFamilyFunction(fn.FuncName())) {
    return {};
  }
  std::vector<Value> args;
  args.reserve(fn.Args().size());
  for (const E& a : fn.Args()) {
    if (!HasType(a, TT::kConstantValue)) {
      return {};
    }
    args.push_back(CVal(a));
  }
  SOV folded = json_doc::family::Evaluate(fn.FuncName(), args);
  return folded.HasValue() ? Lit(folded.MoveValue()) : E{};
}

E FlattenAssociativeFn(const FunctionCallExpression& fn, size_t min_n) {
  if (fn.Args().size() < min_n) {
    return {};
  }
  bool changed = false;
  VE args;
  for (const E& a : fn.Args()) {
    if (HasType(a, TT::kFunctionCallExp) &&
        AsFn(a).FuncName() == fn.FuncName() && !AsFn(a).Args().empty()) {
      const auto& inner = AsFn(a).Args();
      args.insert(args.end(), inner.begin(), inner.end());
      changed = true;
    } else {
      args.push_back(a);
    }
  }
  return (changed && args.size() >= 2)
             ? FunctionCallExp(fn.FuncName(), std::move(args))
             : E{};
}

E FactorCommonAndRule(const E& expr, const EB& /*b*/) {
  if (!HasType(expr, TT::kBinaryExp) || AsBin(expr).Op() != BO::kOr) {
    return {};
  }
  const auto& bin = AsBin(expr);
  const VE left = SplitConjuncts(bin.Left());
  const VE right = SplitConjuncts(bin.Right());
  if (left.empty() || right.empty()) {
    return {};
  }
  VE common, l_rest, r_rest;
  std::vector<size_t> matched_r;
  bool l_throw = false;
  for (const E& l : left) {
    bool found = false;
    if (!l_throw && SafeToReduceEvaluationCount(l)) {
      bool r_throw = false;
      for (size_t ri = 0; ri < right.size(); ++ri) {
        if (!r_throw && std::ranges::find(matched_r, ri) == matched_r.end() &&
            Same(l, right[ri])) {
          matched_r.push_back(ri);
          common.push_back(l);
          found = true;
          break;
        }
        r_throw |= !ExpressionCannotThrow(right[ri]);
      }
    }
    if (!found) {
      l_rest.push_back(l);
    }
    l_throw |= !ExpressionCannotThrow(l);
  }
  if (common.empty()) {
    return {};
  }
  for (size_t ri = 0; ri < right.size(); ++ri) {
    if (std::ranges::find(matched_r, ri) == matched_r.end()) {
      r_rest.push_back(right[ri]);
    }
  }
  if (l_rest.empty() || r_rest.empty()) {
    const auto& dropped = l_rest.empty() ? r_rest : l_rest;
    return (std::ranges::all_of(dropped, ExpressionCannotThrow) &&
            (common.size() != 1 || !StaticallyNonBoolean(common[0])))
               ? CombineConjuncts(common)
               : E{};
  }
  return Bin(CombineConjuncts(common), BO::kAnd,
             Bin(CombineConjuncts(l_rest), BO::kOr, CombineConjuncts(r_rest)));
}

E ArrayFlattenRule(const E& expr, const EB& /*b*/) {
  const auto merge = [](const VE& arrays) -> E {
    std::string et;
    VE merged;
    for (const E& el : arrays) {
      if (!HasType(el, TT::kArrayExp)) {
        return {};
      }
      const auto& arr = el->AsArrayExpression();
      if (!arr.ElementSqlType().empty()) {
        if (et.empty()) {
          et = arr.ElementSqlType();
        } else if (et != arr.ElementSqlType()) {
          return {};
        }
      }
      merged.insert(merged.end(), arr.Elements().begin(), arr.Elements().end());
    }
    return ArrayExpressionExp(std::move(merged), et);
  };
  const auto& fn = AsFn(expr);
  if (IdentifierEquals(fn.FuncName(), "array_flatten") &&
      fn.Args().size() == 1 && HasType(fn.Args()[0], TT::kArrayExp)) {
    const auto& outer = fn.Args()[0]->AsArrayExpression();
    return outer.Elements().empty()
               ? ArrayExpressionExp({}, outer.ElementSqlType())
               : merge(outer.Elements());
  }
  if (!IdentifierEquals(fn.FuncName(), "array_concat") || fn.Args().empty()) {
    return {};
  }
  bool changed = false;
  VE flat;
  for (const E& arg : fn.Args()) {
    if (HasType(arg, TT::kFunctionCallExp) &&
        IdentifierEquals(AsFn(arg).FuncName(), "array_concat")) {
      const auto& inner = AsFn(arg).Args();
      flat.insert(flat.end(), inner.begin(), inner.end());
      changed = true;
    } else {
      flat.push_back(arg);
    }
  }
  if (E m = merge(flat)) {
    return m;
  }
  const auto is_arr = [](const E& a) { return HasType(a, TT::kArrayExp); };
  if (flat.size() >= 2 && !std::ranges::all_of(flat, is_arr)) {
    VE non_empty;
    for (const E& a : flat) {
      if (!is_arr(a) || !a->AsArrayExpression().Elements().empty()) {
        non_empty.push_back(a);
      }
    }
    if (non_empty.size() != flat.size()) {
      if (non_empty.empty()) {
        return ArrayExpressionExp({}, "");
      }
      if (non_empty.size() > 1) {
        return FunctionCallExp("array_concat", std::move(non_empty));
      }
      const E& only = non_empty.front();
      const Schema* s = ActiveRewriteSchema();
      const auto r =
          s != nullptr ? TryResolveSchemaBoundNonThrowingType(only, *s) : OSB{};
      if (is_arr(only) || (r && r->type == VT::kArray)) {
        return only;
      }
    }
  }
  return changed ? FunctionCallExp("array_concat", std::move(flat)) : E{};
}

E OrOfRangesToInRule(const E& expr, const EB& /*b*/) {
  const VE disjuncts = SplitDisjuncts(expr);
  if (disjuncts.size() < 2) {
    return {};
  }
  struct Group {
    E target, orig;
    VE items;
    size_t merges{1};
  };
  VE kept;
  std::optional<Group> cur;
  bool changed = false;
  const auto seal = [&] {
    if (!cur) {
      return;
    }
    if (cur->merges > 1) {
      kept.push_back(cur->items.size() >= 2
                         ? InExpressionExp(cur->target, cur->items)
                         : Bin(cur->target, BO::kEquals, cur->items.front()));
      changed = true;
    } else {
      kept.push_back(cur->orig);
    }
    cur.reset();
  };
  const auto push_grp = [&](const E& tgt, const E& orig, const VE& new_items) {
    if (cur && Same(cur->target, tgt)) {
      ++cur->merges;
      for (const E& it : new_items) {
        if (std::ranges::none_of(cur->items,
                                 [&](const E& k) { return Same(k, it); })) {
          cur->items.push_back(it);
        }
      }
      return;
    }
    seal();
    cur = Group{.target = tgt, .orig = orig, .items = new_items, .merges = 1};
  };
  for (const E& d : disjuncts) {
    if (HasType(d, TT::kBinaryExp) && AsBin(d).Op() == BO::kEquals) {
      const auto& bin = AsBin(d);
      if (IsConstant(bin.Left()) != IsConstant(bin.Right())) {
        const E& tgt = IsConstant(bin.Right()) ? bin.Left() : bin.Right();
        const E& val = IsConstant(bin.Right()) ? bin.Right() : bin.Left();
        if (SafeToReduceEvaluationCount(tgt)) {
          push_grp(tgt, d, {val});
          continue;
        }
      }
    } else if (HasType(d, TT::kInExp)) {
      const auto& in = AsIn(d);
      if (!IsConstant(in.child_) && !in.list_.empty() &&
          std::ranges::all_of(in.list_, IsConstant) &&
          SafeToReduceEvaluationCount(in.child_)) {
        push_grp(in.child_, d, in.list_);
        continue;
      }
    }
    seal();
    kept.push_back(d);
  }
  seal();
  return changed ? CombineDisjuncts(kept) : E{};
}

E IntervalNormalizeRule(const E& expr, const EB& /*b*/) {
  const auto to_expr = [](StatusOr<IntervalValue> iv) -> E {
    if (!iv.HasValue()) {
      return {};
    }
    StatusOr<std::string> t = iv.Value().TryToString();
    return t.HasValue() ? IntervalExpressionExp(0, "", t.MoveValue()) : E{};
  };
  const auto scale_iv = [&](const IntervalExpression& iv, int64_t k) -> E {
    if (!iv.RawAmount().empty()) {
      return to_expr(iv.GetIntervalValue().TryMultiply(k));
    }
    int64_t scaled = 0;
    return __builtin_mul_overflow(iv.Amount(), k, &scaled)
               ? E{}
               : to_expr(IntervalValue::TryParse(std::to_string(scaled),
                                                 iv.Unit()));
  };
  if (HasType(expr, TT::kBinaryExp)) {
    const auto& bin = AsBin(expr);
    const E& l = bin.Left();
    const E& r = bin.Right();
    if (HasType(l, TT::kIntervalExp) && HasType(r, TT::kIntervalExp)) {
      const auto& li = l->AsIntervalExpression();
      const auto& ri = r->AsIntervalExpression();
      const bool add = bin.Op() == BO::kAdd;
      if (!add && bin.Op() != BO::kSubtract) {
        return {};
      }
      if (li.RawAmount().empty() && ri.RawAmount().empty() &&
          li.Unit() == ri.Unit()) {
        int64_t folded = 0;
        if (add ? __builtin_add_overflow(li.Amount(), ri.Amount(), &folded)
                : __builtin_sub_overflow(li.Amount(), ri.Amount(), &folded)) {
          return {};
        }
        struct US {
          SV u;
          int64_t ns, mo;
          constexpr US(SV unit, int64_t nanos_s, int64_t months_s)
              : u(unit), ns(nanos_s), mo(months_s) {}
        };
        static constexpr std::array<US, 6> kU = {{
            {"day", 0, 0},
            {"hour", 3600LL * 1000000000LL, 0},
            {"minute", 60LL * 1000000000LL, 0},
            {"second", 1000000000LL, 0},
            {"month", 0, 1},
            {"year", 0, 12},
        }};
        const std::string lu = AsciiToLower(li.Unit());
        for (const auto& us : kU) {
          if (lu != us.u) {
            continue;
          }
          IntervalValue probe{};
          if (us.u == "day") {
            probe.days = folded;
          } else if (us.ns != 0
                         ? __builtin_mul_overflow(folded, us.ns, &probe.nanos)
                         : __builtin_mul_overflow(folded, us.mo,
                                                  &probe.months)) {
            return {};
          }
          return probe.TryTotalNanos().HasValue()
                     ? IntervalExpressionExp(folded, li.Unit())
                     : E{};
        }
        return {};
      }
      const auto& iv1 = li.GetIntervalValue();
      const auto& iv2 = ri.GetIntervalValue();
      return to_expr(add ? iv1.TryPlus(iv2) : iv1.TryMinus(iv2));
    }
    int64_t k = 0;
    if (bin.Op() == BO::kMultiply &&
        ((HasType(l, TT::kIntervalExp) && IsInt64Constant(r, &k)) ||
         (IsInt64Constant(l, &k) && HasType(r, TT::kIntervalExp)))) {
      return scale_iv(
          (HasType(l, TT::kIntervalExp) ? l : r)->AsIntervalExpression(), k);
    }
  }
  if (HasType(expr, TT::kFunctionCallExp)) {
    const auto& fn = AsFn(expr);
    if (fn.Args().size() == 1 && HasType(fn.Args()[0], TT::kIntervalExp)) {
      const auto& iv = fn.Args()[0]->AsIntervalExpression().GetIntervalValue();
      return fn.FuncName() == "justify_hours"  ? to_expr(iv.TryJustifyHours())
             : fn.FuncName() == "justify_days" ? to_expr(iv.TryJustifyDays())
             : fn.FuncName() == "justify_interval"
                 ? to_expr(iv.TryJustifyInterval())
                 : E{};
    }
  }
  return {};
}

E PredicatePushdownCaseRule(const E& expr, const EB& /*b*/) {
  if (!expr) {
    return {};
  }
  const auto map_b = [](const CaseExpression& c, auto&& wrap) {
    std::vector<std::pair<E, E>> w;
    w.reserve(c.when_clauses_.size());
    for (const auto& [cond, res] : c.when_clauses_) {
      w.emplace_back(cond, wrap(res));
    }
    return CaseExpressionExp(std::move(w),
                             wrap(c.else_clause_ ? c.else_clause_ : Lit()));
  };
  const auto all_b = [](const CaseExpression& c, auto&& p) {
    return std::ranges::all_of(c.when_clauses_,
                               [&](const auto& w) { return p(w.second); }) &&
           (!c.else_clause_ || p(c.else_clause_));
  };
  const auto same_const = [&](const CaseExpression& c, bool no_param) {
    std::optional<VT> seen;
    return all_b(c, [&](const E& b) {
      if (!HasType(b, TT::kConstantValue) ||
          (no_param && ContainsParameterSlot(b))) {
        return false;
      }
      const Value& v = CVal(b);
      if (v.IsNull()) {
        return true;
      }
      if (!seen) {
        seen = v.type;
      }
      return *seen == v.type;
    });
  };
  const auto safe_push = [&](const CaseExpression& c, const E& other,
                             bool is_like) {
    const auto inv_const = [&] {
      if (is_like || !IsConstant(other)) {
        return false;
      }
      const Value& v = CVal(other);
      if (v.IsNull() || v.type == VT::kDouble) {
        return true;
      }
      if (v.type == VT::kInt64) {
        constexpr int64_t kE = int64_t{1} << 53;
        return v.IsUnsigned()
                   ? static_cast<uint64_t>(v.value.int_value) < uint64_t{kE}
                   : (v.value.int_value > -kE && v.value.int_value < kE);
      }
      return false;
    };
    if (const Schema* s = ActiveRewriteSchema();
        s != nullptr && s->ColumnCount() > 0) {
      try {
        const TT ct = c.ResultType(*s).GetType();
        if (ct == TT::kInvalid || ct == TT::kNumeric) {
          return false;
        }
        if (ct != TT::kDouble) {
          return true;
        }
        return all_b(c,
                     [&](const E& b) {
                       return !b || IsNullConstant(b) ||
                              b->ResultType(*s).GetType() == TT::kDouble;
                     }) ||
               (!is_like && other &&
                other->ResultType(*s).GetType() == TT::kDouble) ||
               inv_const();
      } catch (...) {
        return false;
      }
    }
    return inv_const() || same_const(c, true);
  };
  if (HasType(expr, TT::kUnaryExp)) {
    const auto& u = AsUn(expr);
    if (HasType(u.Child(), TT::kCaseExp) &&
        (u.Op() == UO::kIsNull || u.Op() == UO::kIsNotNull)) {
      return map_b(AsCase(u.Child()),
                   [op = u.Op()](const E& b) { return Un(b, op); });
    }
  }
  if (HasType(expr, TT::kBinaryExp)) {
    const auto& bin = AsBin(expr);
    const BO op = bin.Op();
    const bool is_like = op == BO::kLike || op == BO::kNotLike;
    if (!IsCmpOrDistinct(op) && !is_like) {
      return {};
    }
    const auto try_bin = [&](const E& ce, const E& o, bool lhs) -> E {
      if (!HasType(ce, TT::kCaseExp) || !o || HasType(o, TT::kCaseExp) ||
          !SafeToReduceEvaluationCount(o) ||
          (!lhs && !ExpressionCannotThrow(o)) ||
          !safe_push(AsCase(ce), o, is_like)) {
        return {};
      }
      return map_b(AsCase(ce), [&](const E& b) {
        return lhs ? Bin(b, op, o) : Bin(o, op, b);
      });
    };
    if (E r = try_bin(bin.Left(), bin.Right(), true)) {
      return r;
    }
    return try_bin(bin.Right(), bin.Left(), false);
  }
  if (HasType(expr, TT::kInExp)) {
    const auto& in = AsIn(expr);
    if (HasType(in.child_, TT::kCaseExp)) {
      const auto& c = AsCase(in.child_);
      if (std::ranges::all_of(in.list_, [&](const E& it) {
            return SafeToReduceEvaluationCount(it) && safe_push(c, it, false);
          })) {
        return map_b(c,
                     [&](const E& b) { return InExpressionExp(b, in.list_); });
      }
    }
  }
  if (HasType(expr, TT::kCastExp)) {
    const auto& cast = AsCast(expr);
    const std::string tlow = AsciiToLower(cast.TargetTypeName());
    if (HasType(cast.Child(), TT::kCaseExp) &&
        (tlow == "double" || tlow == "float64" ||
         same_const(AsCase(cast.Child()), false))) {
      return map_b(AsCase(cast.Child()), [&](const E& b) {
        return CastExp(b, cast.TargetTypeName(), cast.ReturnNullOnError());
      });
    }
  }
  return {};
}

E InnerJoinNotNullRule(const E& expr, const EB& /*b*/) {
  const VE conjuncts = SplitConjuncts(expr);
  bool changed = false;
  VE result;
  result.reserve(conjuncts.size());
  const auto has = [](const VE& list, const E& cand) {
    return std::ranges::any_of(list, [&](const E& e) {
      return Same(e, cand) ||
             std::ranges::any_of(SplitConjuncts(e),
                                 [&](const E& s) { return Same(s, cand); });
    });
  };
  for (const E& c : conjuncts) {
    if (HasType(c, TT::kBinaryExp) && AsBin(c).Op() == BO::kEquals) {
      const E& l = AsBin(c).Left();
      const E& r = AsBin(c).Right();
      if (l && r && !IsConstant(l) && !IsConstant(r) &&
          SafeToReduceEvaluationCount(l) && SafeToReduceEvaluationCount(r)) {
        E lnn = Un(l, UO::kIsNotNull);
        E rnn = Un(r, UO::kIsNotNull);
        const bool nl = !has(conjuncts, lnn) && !has(result, lnn);
        const bool nr = !has(conjuncts, rnn) && !has(result, rnn);
        if (nl || nr) {
          E extra = (nl && nr) ? Bin(std::move(lnn), BO::kAnd, std::move(rnn))
                               : std::move(nl ? lnn : rnn);
          result.push_back(Bin(c, BO::kAnd, std::move(extra)));
          changed = true;
          continue;
        }
      }
    }
    result.push_back(c);
  }
  return changed ? CombineConjuncts(result) : E{};
}

E RegexpPrefixRule(const E& expr, const EB& /*b*/) {
  if (!HasType(expr, TT::kFunctionCallExp)) {
    return {};
  }
  const auto& fn = AsFn(expr);
  const std::string& name = fn.FuncName();
  const bool full_match = name == "regexp_match";
  if ((!full_match && name != "regexp_contains" && name != "regexp_like") ||
      fn.Args().size() != 2 || !fn.Args()[0] || !IsConstant(fn.Args()[1])) {
    return {};
  }
  const Value& pat = CVal(fn.Args()[1]);
  const E& input = fn.Args()[0];
  if (pat.type != VT::kVarChar || !IsProvenNonIntervalVarChar(input) ||
      pat.IsCaseInsensitive() ||
      CollationOfExpression(input) == Collation::kCaseInsensitive ||
      (IsConstant(input) && CVal(input).IsCaseInsensitive())) {
    return {};
  }
  std::string prefix, rem;
  if (!ExtractRegexPrefix(pat.value.varchar_value, prefix, rem)) {
    return {};
  }
  if ((rem == "$" || (full_match && rem.empty())) &&
      !TimestampShapedConstant(prefix)) {
    return Bin(input, BO::kEquals, Lit(Value(std::string(prefix))));
  }
  if (!full_match && (rem == ".*" || rem.empty()) && !HasLikeWildcard(prefix) &&
      !HasLikeEscape(prefix)) {
    return Bin(input, BO::kLike, Lit(Value(std::string(prefix + "%"))));
  }
  return {};
}

E DeterministicCseRule(const E& expr, const EB& /*b*/) {
  if (HasType(expr, TT::kFunctionCallExp)) {
    const auto& fn = AsFn(expr);
    const std::string lower = AsciiToLower(fn.FuncName());
    if (GetFunctionVolatility(lower) == Volatility::kImmutable &&
        fn.Args().size() >= 2) {
      if ((lower == "coalesce" || lower == "greatest" || lower == "least" ||
           (lower == "ifnull" && fn.Args().size() == 2)) &&
          std::ranges::all_of(
              fn.Args(), [&](const E& a) { return Same(fn.Args()[0], a); }) &&
          SafeToReduceEvaluationCount(fn.Args()[0])) {
        return fn.Args()[0];
      }
      if (lower == "nullif" && fn.Args().size() == 2 &&
          !IsConstant(fn.Args()[0]) && Same(fn.Args()[0], fn.Args()[1])) {
        return SimplifyNullifPair(expr, fn.Args()[0], fn.Args()[1], false);
      }
    }
  }
  if (HasType(expr, TT::kCaseExp)) {
    const auto& c = AsCase(expr);
    if (HasType(c.else_clause_, TT::kFunctionCallExp) &&
        !c.when_clauses_.empty() &&
        GetFunctionVolatility(AsFn(c.else_clause_).FuncName()) ==
            Volatility::kImmutable &&
        std::ranges::all_of(c.when_clauses_, [&](const auto& w) {
          return Same(w.second, c.else_clause_) &&
                 ExpressionCannotThrow(w.first) &&
                 SafeToReduceEvaluationCount(w.first);
        })) {
      return c.else_clause_;
    }
  }
  return {};
}

E CanonicalizeBooleanRule(const E& expr, const EB& /*b*/) {
  if (!HasType(expr, TT::kBinaryExp)) {
    return {};
  }
  const auto& bin = AsBin(expr);
  if ((bin.Op() != BO::kEquals && bin.Op() != BO::kNotEquals) || !bin.Left() ||
      !bin.Right() ||
      (!HasType(bin.Right(), TT::kConstantValue) &&
       !HasType(bin.Left(), TT::kConstantValue))) {
    return {};
  }
  const bool rc = HasType(bin.Right(), TT::kConstantValue);
  const E& side = rc ? bin.Left() : bin.Right();
  const Value& c = CVal(rc ? bin.Right() : bin.Left());
  if (c.IsNull() || c.type != VT::kInt64 ||
      (c.value.int_value != 0 && c.value.int_value != 1)) {
    return {};
  }
  bool bv = HasType(side, TT::kInExp);
  if (HasType(side, TT::kBinaryExp)) {
    const auto op = AsBin(side).Op();
    bv = op == BO::kAnd || op == BO::kOr || IsComparison(op);
  } else if (HasType(side, TT::kUnaryExp)) {
    const auto op = AsUn(side).Op();
    bv = op == UO::kIsNull || op == UO::kIsNotNull || IsBoolUnary(op);
  }
  if (!bv) {
    return {};
  }
  return ((bin.Op() == BO::kEquals) == (c.value.int_value == 1))
             ? side
             : Un(side, UO::kNot);
}

E DistributeOrOverAndRule(const E& expr, const EB& /*b*/) {
  if (!HasType(expr, TT::kBinaryExp) || AsBin(expr).Op() != BO::kOr) {
    return {};
  }
  const auto& bin = AsBin(expr);
  const VE left = SplitConjuncts(bin.Left());
  const VE right = SplitConjuncts(bin.Right());
  const bool l_and = left.size() > 1 && right.size() == 1;
  const bool r_and = right.size() > 1 && left.size() == 1;
  if (!l_and && !r_and) {
    return {};
  }
  const VE& and_side = l_and ? left : right;
  const E& other = l_and ? bin.Right() : bin.Left();
  if (and_side.size() > 4 || !ExpressionCannotThrow(other) ||
      !SafeToReduceEvaluationCount(other) ||
      !std::ranges::all_of(and_side, ExpressionCannotThrow)) {
    return {};
  }
  VE dist;
  dist.reserve(and_side.size());
  for (const E& conj : and_side) {
    dist.push_back(Bin(conj, BO::kOr, other));
  }
  return CombineConjuncts(dist);
}

template <BO T>
E NotBinRule(const E& /*e*/, const EB& b) {
  return Bin(b.at("left"), T, b.at("right"));
}
template <UO T>
E NotUnRule(const E& /*e*/, const EB& b) {
  return Un(b.at("child"), T);
}
template <BO Op, bool (*IsId)(const E&)>
E CommIdRule(const E& /*e*/, const EB& b) {
  const E& l = b.at("left");
  const E& r = b.at("right");
  if (IsId(l)) {
    return PreserveNumericIdentity(r, l, Op);
  }
  return IsId(r) ? PreserveNumericIdentity(l, r, Op) : E{};
}
template <BO T>
E CanonNegRule(const E& /*e*/, const EB& b) {
  const E& l = b.at("left");
  if (IsConstant(l) || StaticallyNonNumeric(l) || MayBeUnsigned(l)) {
    return {};
  }
  const auto v = NegativeInt64Constant(b.at("right"));
  return v ? Bin(l, T, Lit(Value(-*v))) : E{};
}
template <bool ISub, bool OSub>
E ReassocRule(const E& /*e*/, const EB& b) {
  const E& inner = b.at("inner");
  int64_t av = 0, bv = 0;
  if (!StaticallyInt64(inner) || !IsInt64Constant(b.at("first"), &av) ||
      !IsInt64Constant(b.at("second"), &bv)) {
    return {};
  }
  const bool same = (ISub == OSub) ? ((av >= 0) == (bv >= 0))
                    : ISub         ? ((av <= 0) == (bv >= 0))
                                   : ((av >= 0) == (bv <= 0));
  if (!same) {
    return {};
  }
  const Value& va = CVal(b.at("first"));
  const Value& vb = CVal(b.at("second"));
  const bool swap = ISub && !OSub;
  SOV f = TryEvaluateBinary(ISub == OSub ? BO::kAdd : BO::kSubtract,
                            swap ? vb : va, swap ? va : vb);
  return f.HasValue() ? Bin(inner, (ISub && OSub) ? BO::kSubtract : BO::kAdd,
                            Lit(f.MoveValue()))
                      : E{};
}
E IdempRule(const E& /*e*/, const EB& b) {
  const E& x = b.at("x");
  return (StaticallyNonBoolean(x) || !SafeToReduceEvaluationCount(x)) ? E{} : x;
}
E AbsorbRule(const E& /*e*/, const EB& b) {
  const E& x = b.at("x");
  return (!ExpressionCannotThrow(b.at("y")) || StaticallyNonBoolean(x) ||
          !SafeToReduceEvaluationCount(x))
             ? E{}
             : x;
}
template <bool Res>
E NestedNullRule(const E& /*e*/, const EB& b) {
  const UO op = AsUn(b.at("inner")).Op();
  return ((op == UO::kIsNull || op == UO::kIsNotNull) &&
          ExpressionCannotThrow(b.at("inner")))
             ? Lit(Value(Res))
             : E{};
}
template <BO Op>
E LikeEqRule(const E& /*e*/, const EB& b) {
  return LikeToCmpRule(b.at("left"), b.at("pattern"), Op);
}
E CanonCmpRule(const E& e, const EB& b) {
  const BO op = AsBin(e).Op();
  return (IsComparison(op) && IsConstant(b.at("left")) &&
          !IsConstant(b.at("right")))
             ? Bin(b.at("right"), FlipComparison(op), b.at("left"))
             : E{};
}
E DoubleNegRule(const E& /*e*/, const EB& b) {
  return StaticallyNonBoolean(b.at("child")) ? E{} : b.at("child");
}
E DeMorganRule(const E& /*e*/, const EB& b) {
  const BO op = AsBin(b.at("binary")).Op();
  const E& l = b.at("left");
  const E& r = b.at("right");
  return ((op == BO::kAnd || op == BO::kOr) && !StaticallyNonBoolean(l) &&
          !StaticallyNonBoolean(r))
             ? Bin(Un(l, UO::kNot), op == BO::kAnd ? BO::kOr : BO::kAnd,
                   Un(r, UO::kNot))
             : E{};
}
E XorIdRule(const E& /*e*/, const EB& b) {
  bool v = false;
  for (bool right : {true, false}) {
    const E& c = b.at(right ? "right" : "left");
    const E& o = b.at(right ? "left" : "right");
    if (ConstantBool(c, &v)) {
      return StaticallyNonBoolean(o) ? E{} : (v ? Un(o, UO::kNot) : o);
    }
  }
  return {};
}
E SubZeroRule(const E& /*e*/, const EB& b) {
  return IsZero(b.at("right")) ? PreserveNumericIdentity(
                                     b.at("left"), b.at("right"), BO::kSubtract)
                               : E{};
}
E DivOneRule(const E& /*e*/, const EB& b) {
  return (IsOne(b.at("right")) && StaticallyDouble(b.at("left"))) ? b.at("left")
                                                                  : E{};
}
E CombineAddendRule(const E& /*e*/, const EB& b) {
  const E& l = b.at("left");
  return (Same(l, b.at("right")) && StaticallyNumeric(l) &&
          SafeToReduceEvaluationCount(l) &&
          (StaticallyDouble(l) || IsInt64Constant(l)))
             ? Bin(l, BO::kMultiply, Lit(Value(2)))
             : E{};
}
E DoubleBitNotRule(const E& /*e*/, const EB& b) {
  const E& ch = b.at("child");
  return (!StaticallyNonNumeric(ch) && !StaticallyDouble(ch) &&
          (IsInt64Constant(ch) || StaticallyInt64(ch)))
             ? ch
             : E{};
}
E CollapseCastRule(const E& e, const EB& /*b*/) {
  const auto& o = AsCast(e);
  if (!HasType(o.Child(), TT::kCastExp)) {
    return {};
  }
  const auto& in = AsCast(o.Child());
  return (in.TargetTypeName() == o.TargetTypeName() &&
          in.ReturnNullOnError() == o.ReturnNullOnError())
             ? o.Child()
             : E{};
}
E NullifToCaseRule(const E& e, const EB& /*b*/) {
  const auto& fn = AsFn(e);
  return (fn.FuncName() == "nullif" && fn.Args().size() == 2)
             ? SimplifyNullifPair(e, fn.Args()[0], fn.Args()[1], true)
             : E{};
}
E NullEqRule(const E& e, const EB& b) {
  const BO op = AsBin(e).Op();
  return ((op == BO::kEquals || op == BO::kNotEquals) &&
          IsNullConstant(b.at("right")) && ExpressionCannotThrow(b.at("left")))
             ? Lit()
             : E{};
}
E GreatestLeastRule(const E& e, const EB& /*b*/) {
  const auto& fn = AsFn(e);
  return (fn.FuncName() == "greatest" || fn.FuncName() == "least")
             ? FlattenAssociativeFn(fn, 1)
             : E{};
}
E InSingleNullRule(const E& e, const EB& /*b*/) {
  const auto& in = AsIn(e);
  return (in.list_.size() == 1 && IsNullConstant(in.list_.front()) &&
          ExpressionCannotThrow(in.child_))
             ? Lit()
             : E{};
}
E ConcatFlattenRule(const E& e, const EB& /*b*/) {
  const auto& fn = AsFn(e);
  return fn.FuncName() == "concat" ? FlattenAssociativeFn(fn, 2) : E{};
}
E XorExpandRule(const E& /*e*/, const EB& b) {
  const E& l = b.at("left");
  const E& r = b.at("right");
  return (SafeToReduceEvaluationCount(l) && SafeToReduceEvaluationCount(r) &&
          !StaticallyNonBoolean(l) && !StaticallyNonBoolean(r))
             ? Bin(Bin(l, BO::kOr, r), BO::kAnd,
                   Un(Bin(l, BO::kAnd, r), UO::kNot))
             : E{};
}
E StrFoldExtentRule(const E& e, const EB& /*b*/) {
  const auto& fn = AsFn(e);
  if (!WordIn(" substring substr instr strpos lpad rpad concat length "
              "char_length character_length octet_length byte_length ",
              AsciiToLower(fn.FuncName())) ||
      !std::ranges::all_of(fn.Args(), [](const E& a) {
        return HasType(a, TT::kConstantValue) || HasType(a, TT::kIntervalExp);
      })) {
    return {};
  }
  SOV f = e->TryEvaluate(Row(), Schema());
  return f.HasValue() ? Lit(f.MoveValue()) : E{};
}
E EmptyInRule(const E& e, const EB& /*b*/) {
  const auto& in = AsIn(e);
  return (in.list_.empty() && IsConstant(in.child_)) ? Lit(Value(false)) : E{};
}
E WideningCastRule(const E& e, const EB& /*b*/) {
  const auto& c = AsCast(e);
  if (!c.Child()) {
    return {};
  }
  if (HasType(c.Child(), TT::kConstantValue)) {
    SOV f = e->TryEvaluate(Row(), Schema());
    return (f.HasValue() && !f.Value().IsNull()) ? Lit(f.MoveValue()) : E{};
  }
  if (HasType(c.Child(), TT::kCastExp)) {
    const auto& in = AsCast(c.Child());
    if (AsciiToUpper(in.TargetTypeName()) == AsciiToUpper(c.TargetTypeName()) &&
        in.ReturnNullOnError() == c.ReturnNullOnError()) {
      return CastExp(in.Child(), c.TargetTypeName(), c.ReturnNullOnError());
    }
  }
  return {};
}
E AbsOfAbsRule(const E& e, const EB& /*b*/) {
  const auto& fn = AsFn(e);
  return (fn.FuncName() == "abs" && fn.Args().size() == 1 &&
          HasType(fn.Args()[0], TT::kFunctionCallExp) &&
          AsFn(fn.Args()[0]).FuncName() == "abs")
             ? fn.Args()[0]
             : E{};
}
E PowIdentitiesRule(const E& e, const EB& /*b*/) {
  if (!HasType(e, TT::kFunctionCallExp)) {
    return {};
  }
  const auto& fn = AsFn(e);
  if ((fn.FuncName() != "pow" && fn.FuncName() != "power") ||
      fn.Args().size() != 2 || !fn.Args()[0] ||
      !HasType(fn.Args()[1], TT::kConstantValue)) {
    return {};
  }
  const Value& exp = CVal(fn.Args()[1]);
  const bool one = !exp.IsNull() &&
                   ((exp.type == VT::kInt64 && exp.value.int_value == 1) ||
                    (exp.type == VT::kDouble && exp.value.double_value == 1.0));
  return (one && StaticallyNumeric(fn.Args()[0]))
             ? CastExp(fn.Args()[0], "FLOAT64")
             : E{};
}

}  // namespace

const ExpressionRuleSet& ExpressionRuleSet::Default() {
  static const ExpressionRuleSet rules = [] {
    using namespace expression_dsl;
    ExpressionRuleSet built;
    const auto add = [&](const char* n, ExpressionPattern p,
                         ExpressionRule::Rewrite fn, bool root = false) {
      built.Add(ExpressionRule(n, std::move(p), std::move(fn), root));
    };
    const auto ab = [&] { return AnyBinary(Any("left"), Any("right")); };
    const auto abb = [&] {
      return AnyBinary(Any("left"), Any("right"), "binary");
    };
    const auto lr = [](BO op) { return Binary(op, Any("left"), Any("right")); };
    const auto ic = [](const char* k) { return Is(TT::kConstantValue, k); };
    const auto lc = [&](BO op, const char* k) {
      return Binary(op, Any("left"), ic(k));
    };
    const auto u2 = [](UO op) { return Unary(op, Unary(op, Any("child"))); };
    const auto n_ = [](ExpressionPattern p) {
      return Unary(UO::kNot, std::move(p));
    };
    const auto abs_p = [](BO o, BO i, bool rev) {
      auto in = Binary(i, Any("x"), Any("y"));
      return rev ? Binary(o, std::move(in), Any("x"))
                 : Binary(o, Any("x"), std::move(in));
    };
    const auto fn = [&] { return Is(TT::kFunctionCallExp, "expr"); };
    const auto fn0 = [&] { return Is(TT::kFunctionCallExp); };
    const auto in0 = [&] { return Is(TT::kInExp); };
    const auto ca0 = [&] { return Is(TT::kCaseExp); };
    const auto cs0 = [&] { return Is(TT::kCastExp); };
    const auto reassoc = [&](bool isub, bool osub) {
      return Binary(
          osub ? BO::kSubtract : BO::kAdd,
          Binary(isub ? BO::kSubtract : BO::kAdd, Any("inner"), ic("first")),
          ic("second"));
    };
    add("fold_binary", AnyBinary(ic("left"), ic("right")), FoldClosedExpr);
    add("fold_unary", AnyUnary(ic("child")), FoldClosedExpr);
    add("fold_in", in0(), FoldInRule);
    add("fold_function", fn0(), FoldFunctionRule);
    add("singleton_in", in0(), SingletonInRule);
    add("canonicalize_comparison", ab(), CanonCmpRule);
    add("boolean_identity", ab(), BooleanIdentityRule);
    add("double_negation", u2(UO::kNot), DoubleNegRule);
    add("de_morgan", n_(abb()), DeMorganRule);
    add("simplify_case", ca0(), SimplifyCaseRule);
    add("not_comparison", n_(abb()), NotComparisonRule);
    add("not_like", n_(lr(BO::kLike)), NotBinRule<BO::kNotLike>);
    add("not_not_like", n_(lr(BO::kNotLike)), NotBinRule<BO::kLike>);
    add("not_is_null", n_(Unary(UO::kIsNull, Any("child"))),
        NotUnRule<UO::kIsNotNull>);
    add("not_is_not_null", n_(Unary(UO::kIsNotNull, Any("child"))),
        NotUnRule<UO::kIsNull>);
    add("xor_boolean_identity", lr(BO::kXor), XorIdRule);
    add("and_idempotent", Binary(BO::kAnd, Any("x"), Any("x")), IdempRule);
    add("or_idempotent", Binary(BO::kOr, Any("x"), Any("x")), IdempRule);
    add("absorption_and", abs_p(BO::kAnd, BO::kOr, false), AbsorbRule);
    add("absorption_and_reversed", abs_p(BO::kAnd, BO::kOr, true), AbsorbRule);
    add("absorption_or", abs_p(BO::kOr, BO::kAnd, false), AbsorbRule);
    add("absorption_or_reversed", abs_p(BO::kOr, BO::kAnd, true), AbsorbRule);
    add("identity_add_zero", lr(BO::kAdd), CommIdRule<BO::kAdd, IsZero>);
    add("identity_subtract_zero", lr(BO::kSubtract), SubZeroRule);
    add("identity_multiply_one", lr(BO::kMultiply),
        CommIdRule<BO::kMultiply, IsOne>);
    add("identity_divide_one", lr(BO::kDivide), DivOneRule);
    add("canonicalize_add_negative_constant", lc(BO::kAdd, "right"),
        CanonNegRule<BO::kSubtract>);
    add("canonicalize_subtract_negative_constant", lc(BO::kSubtract, "right"),
        CanonNegRule<BO::kAdd>);
    add("multiply_by_negative_one", lr(BO::kMultiply), MultiplyNeg1Rule);
    add("combine_repeated_addend", lr(BO::kAdd), CombineAddendRule);
    add("double_negation_arithmetic", u2(UO::kMinus), DoubleNegArithRule);
    add("double_bitwise_negation", u2(UO::kBitwiseNot), DoubleBitNotRule);
    add("reassociate_add_constants", reassoc(false, false),
        ReassocRule<false, false>);
    add("reassociate_subtract_constants", reassoc(true, true),
        ReassocRule<true, true>);
    add("dedupe_in_list", in0(), DedupeInRule);
    add("uniform_case_result", ca0(), UniformCaseRule);
    add("like_equality", lc(BO::kLike, "pattern"), LikeEqRule<BO::kEquals>);
    add("not_like_equality", lc(BO::kNotLike, "pattern"),
        LikeEqRule<BO::kNotEquals>);
    add("is_null_of_null_check", Unary(UO::kIsNull, Is(TT::kUnaryExp, "inner")),
        NestedNullRule<false>);
    add("is_not_null_of_null_check",
        Unary(UO::kIsNotNull, Is(TT::kUnaryExp, "inner")),
        NestedNullRule<true>);
    add("reassociate_subtract_add_constants", reassoc(true, false),
        ReassocRule<true, false>);
    add("collapse_nested_identical_cast", cs0(), CollapseCastRule);
    add("factor_or_common_and", ab(), FactorCommonAndRule);
    add("reassociate_add_subtract_constants", reassoc(false, true),
        ReassocRule<false, true>);
    add("nullif_to_case", fn(), NullifToCaseRule);
    add("contradiction_from_null_eq", ab(), NullEqRule);
    add("greatest_least_fold", fn(), GreatestLeastRule);
    add("in_single_null", in0(), InSingleNullRule);
    add("not_in_null_semantics", n_(Is(TT::kInExp, "in")), NotInNullRule);
    add("concat_flatten", fn(), ConcatFlattenRule);
    add("array_flatten_optimization", fn(), ArrayFlattenRule);
    add("xor_to_or_and_not", lr(BO::kXor), XorExpandRule);
    add("boolean_eq_true_false_three_valued", ab(), BoolEqRule);
    add("coalesce_and_nullif_simplification", fn(), CoalesceNullifRule);
    add("datetime_and_string_fold_extent", fn(), StrFoldExtentRule);
    add("empty_in_list", in0(), EmptyInRule);
    add("json_path_constant_fold", fn0(), JsonPathFoldRule);
    add("json_family_constant_fold", fn0(), JsonFamilyFoldRule);
    add("numeric_widening_cast", cs0(), WideningCastRule);
    add("or_of_ranges_to_in", lr(BO::kOr), OrOfRangesToInRule);
    add("interval_normalize", Any(), IntervalNormalizeRule);
    add("predicate_pushdown_case", Any(), PredicatePushdownCaseRule);
    add("inner_join_not_null_inference", lr(BO::kAnd), InnerJoinNotNullRule,
        true);
    add("regexp_prefix_extraction", Any(), RegexpPrefixRule);
    add("deterministic_function_cse", Any(), DeterministicCseRule);
    add("boolean_filter_pullup", ab(), FactorCommonAndRule);
    add("abs_of_abs", fn(), AbsOfAbsRule);
    add("canonicalize_boolean", Any(), CanonicalizeBooleanRule);
    add("distribute_or_over_and_budgeted", lr(BO::kOr),
        DistributeOrOverAndRule);
    add("pow_identities", Any(), PowIdentitiesRule);
    return built;
  }();
  return rules;
}

StatusOr<Expression> ExpressionRewriter::TryRewrite(const E& expression) const {
  const ScopedActiveRewriteSchema schema_scope(schema_);
  Expression current = expression;
  const size_t pass_limit = pass_limit_ == 0 ? 32 : pass_limit_;
  for (size_t pass = 0; pass < pass_limit; ++pass) {
    ASSIGN_OR_RETURN(Expression, next, TryRewriteOnce(current, 0));
    if (Same(current, next)) {
      return next;
    }
    current = std::move(next);
  }
  static std::atomic<uint64_t> occurrences{0};
  const uint64_t nth = occurrences.fetch_add(1, std::memory_order_relaxed) + 1;
  if (nth == 1 || nth % 1000 == 0) {
    LOG(ERROR) << "expression rewrite did not converge within " << pass_limit
               << " passes (occurrence " << nth
               << "); returning the last produced form after the pass limit "
                  "(D6)";
  }
  return current;
}
Expression ExpressionRewriter::Rewrite(const E& expression) const {
  return ExcShimUnwrap(TryRewrite(expression), "ExpressionRewriter::Rewrite");
}
Expression ExpressionRewriter::RewriteOnce(const E& expression,
                                           size_t depth) const {
  return ExcShimUnwrap(TryRewriteOnce(expression, depth),
                       "ExpressionRewriter::RewriteOnce");
}
StatusOr<Expression> ExpressionRewriter::TryRewriteOnce(
    const E& expression, size_t depth) const {  // NOLINT
  if (!expression) {
    return Expression{nullptr};
  }
  if (depth >= kMaxRewriteDepth) {
    return StatusError(StatusCode::kInvalidArgument, "expression too deep");
  }
  Status err = Status::kSuccess;
  std::optional<E> mapped = MapExpressionChildren(expression, [&](const E& ch) {
    auto r = TryRewriteOnce(ch, depth + 1);
    if (!r.HasValue()) {
      err = r.GetStatus();
      return std::optional<E>{};
    }
    return std::optional<E>(r.MoveValue());
  });
  if (!mapped.has_value()) {
    return err;
  }
  Expression current = std::move(*mapped);
  if (AnyExpressionChild(current, [](const E& ch) { return !ch; }) ||
      ContainsParameterSlot(current)) {
    return current;
  }
  for (const ExpressionRule& rule : rules_->Rules()) {
    if (rule.root_only() && depth != 0) {
      continue;
    }
    if (Expression replacement = rule.Apply(current)) {
      return replacement;
    }
  }
  return current;
}
VE ExpressionChildren(const E& expression) {
  const size_t n = ExpressionChildCount(expression);
  if (n == 0) {
    return {};
  }
  VE children;
  children.reserve(n);
  ForEachExpressionChildWhile(expression, [&children](const E& ch) {
    children.push_back(ch);
    return true;
  });
  return children;
}

namespace {
E WithExpressionChildrenSpan(const E& expr, std::span<E> children,
                             VE* owned_vec) {
  const auto check = [](bool ok, const char* msg) {
    if (!ok) {
      CHECK_MSG(false, msg);
    }
    return ok;
  };
  const auto check_arity = [&](size_t expected, const char* msg) {
    return check(children.size() == expected, msg);
  };
  const auto move_vec = [&]() {
    return owned_vec != nullptr ? std::move(*owned_vec)
                                : VE(std::make_move_iterator(children.begin()),
                                     std::make_move_iterator(children.end()));
  };
  switch (expr->Type()) {
    case TT::kBinaryExp:
      return check_arity(2, "binary arity")
                 ? Bin(std::move(children[0]), AsBin(expr).Op(),
                       std::move(children[1]))
                 : nullptr;
    case TT::kUnaryExp:
      return check_arity(1, "unary arity")
                 ? Un(std::move(children[0]), AsUn(expr).Op())
                 : nullptr;
    case TT::kAggregateExp: {
      if (!check_arity(1, "aggregate arity")) {
        return nullptr;
      }
      const auto& a = expr->AsAggregateExpression();
      auto r = std::make_shared<AggregateExpression>(
          a.GetType(), std::move(children[0]), a.Distinct());
      r->SetNullHandling(a.GetNullHandling());
      r->SetHaving(a.Having(), a.HavingCondition());
      r->SetInnerOrderBy(a.InnerOrderBy());
      r->SetInnerLimit(a.InnerLimit());
      r->SetSecondaryArg(a.SecondaryArg());
      r->SetTrailingArgs(a.TrailingArgs());
      r->SetWhereFilter(a.WhereFilter());
      r->SetArrayElementSqlType(a.ArrayElementSqlType());
      r->SetInnerGroupBy(a.InnerGroupBy());
      return r;
    }
    case TT::kCaseExp: {
      const auto& s = AsCase(expr);
      if (!check_arity(ExpressionChildCount(expr), "case arity")) {
        return nullptr;
      }
      std::vector<std::pair<E, E>> clauses;
      clauses.reserve(s.when_clauses_.size());
      for (size_t i = 0; i < s.when_clauses_.size(); ++i) {
        clauses.emplace_back(std::move(children[i * 2]),
                             std::move(children[(i * 2) + 1]));
      }
      return CaseExpressionExp(
          std::move(clauses),
          s.else_clause_ ? std::move(children.back()) : E{});
    }
    case TT::kInExp:
      return check(!children.empty(), "in arity")
                 ? InExpressionExp(
                       std::move(children[0]),
                       VE(std::make_move_iterator(children.begin() + 1),
                          std::make_move_iterator(children.end())))
                 : nullptr;
    case TT::kFunctionCallExp:
      return FunctionCallExp(AsFn(expr).FuncName(), move_vec());
    case TT::kArrayExp:
      return ArrayExpressionExp(move_vec(),
                                expr->AsArrayExpression().ElementSqlType());
    case TT::kCastExp: {
      if (!check_arity(1, "cast arity")) {
        return nullptr;
      }
      const auto& cast = AsCast(expr);
      return CastExp(std::move(children[0]), cast.TargetTypeName(),
                     cast.ReturnNullOnError());
    }
    case TT::kQueryExp: {
      const auto& q = expr->AsQueryExpression();
      if (!check(children.size() <= 1, "query arity")) {
        return nullptr;
      }
      auto r = std::make_shared<QueryExpression>(
          q.Query(), children.empty() ? nullptr : children.front(), q.Exists(),
          q.Negated(), q.Op(), q.Mode());
      r->SetArrayResult(q.ArrayResult());
      r->SetArrayElementSqlType(q.ArrayElementSqlType());
      return r;
    }
    case TT::kWindowFunctionExp: {
      const auto& w = expr->AsWindowFunctionCallExpression();
      if (!check_arity(ExpressionChildCount(expr), "window arity")) {
        return nullptr;
      }
      auto r = std::make_shared<WindowFunctionCallExpression>();
      std::tie(r->function, r->distinct, r->inner_limit, r->frame_unit,
               r->frame_start, r->frame_end, r->has_frame, r->exclusion,
               r->respect_nulls, r->ignore_nulls) =
          std::tie(w.function, w.distinct, w.inner_limit, w.frame_unit,
                   w.frame_start, w.frame_end, w.has_frame, w.exclusion,
                   w.respect_nulls, w.ignore_nulls);
      size_t next = 0;
      const auto take_vec = [&](VE& dst, const VE& src) {
        const auto beg = children.begin() + static_cast<ptrdiff_t>(next);
        dst.assign(
            std::make_move_iterator(beg),
            std::make_move_iterator(beg + static_cast<ptrdiff_t>(src.size())));
        next += src.size();
      };
      const auto take_terms = [&](std::vector<WindowOrderTerm>& dst,
                                  const std::vector<WindowOrderTerm>& src) {
        dst = src;
        for (WindowOrderTerm& t : dst) {
          t.expression = std::move(children[next++]);
        }
      };
      const auto take_opt = [&](E& dst, const E& src) {
        if (src) {
          dst = std::move(children[next++]);
        }
      };
      take_vec(r->args, w.args);
      take_opt(r->where_filter, w.where_filter);
      take_terms(r->inner_order_by, w.inner_order_by);
      take_vec(r->partition_by, w.partition_by);
      take_terms(r->order_by, w.order_by);
      take_opt(r->frame_start.offset, w.frame_start.offset);
      take_opt(r->frame_end.offset, w.frame_end.offset);
      return r;
    }
    default:
      return check(children.empty(), "leaf has children") ? expr : nullptr;
  }
}
}  // namespace

E WithExpressionChildren(const E& expression, VE children) {
  return WithExpressionChildrenSpan(expression, children, &children);
}

namespace {

bool IsMinusOne(const E& e) { return IsNumConst(e, -1, -1.0); }

bool IsInt64Column(const E& e, const Schema& s) {
  return HasType(e, TT::kColumnValue) && SafeResultType(e, s) == TT::kBigInt &&
         !ContainsUnsignedOperand(e, s);
}
bool IsNumericOperand(const E& e, const Schema& s) {
  const TT t = SafeResultType(e, s);
  return (t == TT::kBigInt || t == TT::kDouble) &&
         !ContainsUnsignedOperand(e, s);
}
bool AccumulateSameSignInt64Step(BO inner_op, int64_t inner_c, BO outer_op,
                                 int64_t outer_c, int64_t* acc) {
  if ((inner_op == BO::kSubtract &&
       inner_c == std::numeric_limits<int64_t>::min()) ||
      (outer_op == BO::kSubtract &&
       outer_c == std::numeric_limits<int64_t>::min())) {
    return false;
  }
  const int64_t is = inner_op == BO::kAdd ? inner_c : -inner_c;
  const int64_t os = outer_op == BO::kAdd ? outer_c : -outer_c;
  return (is >= 0) == (os >= 0) && !__builtin_add_overflow(is, os, acc);
}
bool ColumnPlusConstantChain(  // NOLINT(misc-no-recursion)
    const E& tree, const Schema& s, BO* root_op, Expression* col,
    int64_t* constant) {
  if (!HasType(tree, TT::kBinaryExp)) {
    return false;
  }
  const auto& bin = AsBin(tree);
  const BO op = bin.Op();
  if ((op != BO::kAdd && op != BO::kSubtract) || IsInt64Constant(bin.Left())) {
    return false;
  }
  int64_t rc = 0;
  if (IsInt64Constant(bin.Right(), &rc) && IsInt64Column(bin.Left(), s)) {
    *root_op = op;
    *col = bin.Left();
    *constant = rc;
    return true;
  }
  BO inner_op = BO::kAdd;
  Expression inner_col;
  int64_t ic = 0;
  int64_t acc = 0;
  if (!ColumnPlusConstantChain(bin.Left(), s, &inner_op, &inner_col, &ic) ||
      !IsInt64Constant(bin.Right(), &rc) ||
      !AccumulateSameSignInt64Step(inner_op, ic, op, rc, &acc)) {
    return false;
  }
  *root_op = BO::kAdd;
  *col = inner_col;
  *constant = acc;
  return IsInt64Column(*col, s);
}

}  // namespace

E RewriteTypedArithmetic(  // NOLINT(misc-no-recursion)
    const E& expression, const Schema& input_schema) {
  if (!expression) {
    return nullptr;
  }
  Expression current =
      MapExpressionChildren(expression, [&](const E& ch) {
        return std::optional<E>(RewriteTypedArithmetic(ch, input_schema));
      }).value_or(expression);
  if (AnyExpressionChild(current, [](const E& ch) { return !ch; }) ||
      ContainsParameterSlot(current) || !HasType(current, TT::kBinaryExp)) {
    return current;
  }
  const auto& bin = AsBin(current);
  const BO op = bin.Op();
  if (op == BO::kMultiply) {
    const auto match_pair = [&](auto&& pred) -> std::pair<const E*, const E*> {
      if (pred(bin.Left(), bin.Right())) {
        return {&bin.Left(), &bin.Right()};
      }
      if (pred(bin.Right(), bin.Left())) {
        return {&bin.Right(), &bin.Left()};
      }
      return {nullptr, nullptr};
    };
    const auto [m1, val] = match_pair(
        [](const E& a, const E& b) { return IsMinusOne(a) && !IsConstant(b); });
    const auto guaranteed_dbl = [&](const E& e) {
      if (StaticallyDouble(e)) {
        return true;
      }
      const auto r = TryResolveSchemaBoundNonThrowingType(e, input_schema);
      return r && r->type == VT::kDouble;
    };
    if (m1 != nullptr && IsNumericOperand(*val, input_schema) &&
        (CVal(*m1).type != VT::kDouble || guaranteed_dbl(*val))) {
      return Un(*val, UO::kMinus);
    }
    int64_t c2 = 0;
    if (IsInt64Constant(bin.Right(), &c2) && c2 > 0 &&
        HasType(bin.Left(), TT::kBinaryExp) &&
        AsBin(bin.Left()).Op() == BO::kMultiply) {
      const auto& inner = AsBin(bin.Left());
      int64_t c1 = 0, combined = 0;
      if (IsInt64Constant(inner.Right(), &c1) && c1 >= 0 &&
          IsInt64Column(inner.Left(), input_schema) &&
          !__builtin_mul_overflow(c1, c2, &combined)) {
        return Bin(inner.Left(), BO::kMultiply, Lit(Value(combined)));
      }
    }
    const auto [zero, zval] =
        match_pair([](const E& a, const E&) { return IsZero(a); });
    if (zero != nullptr &&
        SafeResultType(current, input_schema) == TT::kBigInt &&
        SafeResultType(*zval, input_schema) == TT::kBigInt &&
        !ContainsUnsignedOperand(*zval, input_schema) &&
        !ContainsUnsignedOperand(*zero, input_schema)) {
      return CaseExpressionExp(
          {{Un(*zval, UO::kIsNull), CastExp(Lit(), "INT64")}},
          CastExp(*zero, "INT64"));
    }
    return current;
  }
  if (op == BO::kAdd && Same(bin.Left(), bin.Right()) &&
      HasType(bin.Left(), TT::kColumnValue) &&
      IsNumericOperand(bin.Left(), input_schema)) {
    return Bin(bin.Left(), BO::kMultiply, Lit(Value(int64_t{2})));
  }
  if (op == BO::kAdd || op == BO::kSubtract) {
    int64_t oc = 0;
    const E* chain =
        IsInt64Constant(bin.Right(), &oc)
            ? &bin.Left()
            : (op == BO::kAdd && IsInt64Constant(bin.Left(), &oc) ? &bin.Right()
                                                                  : nullptr);
    BO inner_op = BO::kAdd;
    E col;
    int64_t ic = 0, acc = 0;
    if (chain != nullptr &&
        ColumnPlusConstantChain(*chain, input_schema, &inner_op, &col, &ic) &&
        AccumulateSameSignInt64Step(inner_op, ic, op, oc, &acc) &&
        acc != std::numeric_limits<int64_t>::min()) {
      return Bin(col, acc >= 0 ? BO::kAdd : BO::kSubtract,
                 Lit(Value(acc >= 0 ? acc : -acc)));
    }
  }
  return current;
}
VE SplitConjuncts(const E& expr) { return SplitBinaryChain(expr, BO::kAnd); }
E CombineConjuncts(const VE& expressions) {
  return CombineBinaryChain(expressions, BO::kAnd, true);
}
bool ReferencesOnly(const E& expression,
                    const std::unordered_set<std::string>& relation_names) {
  return !expression ||
         std::ranges::all_of(expression->TouchedColumns(),
                             [&](const ColumnName& col) {
                               return !col.schema.empty() &&
                                      relation_names.contains(col.schema);
                             });
}
bool ContainsNotOfOrderedDoubleComparison(  // NOLINT(misc-no-recursion)
    const E& expr, const Schema& schema) {
  if (!expr) {
    return false;
  }
  const auto ord_dbl = [&](const E& e) {
    if (!HasType(e, TT::kBinaryExp)) {
      return false;
    }
    const BO op = AsBin(e).Op();
    return (op == BO::kLessThan || op == BO::kLessThanEquals ||
            op == BO::kGreaterThan || op == BO::kGreaterThanEquals) &&
           (SideCanBeDouble(AsBin(e).Left(), schema) ||
            SideCanBeDouble(AsBin(e).Right(), schema));
  };
  if (HasType(expr, TT::kUnaryExp) && AsUn(expr).Op() == UO::kNot &&
      ord_dbl(AsUn(expr).Child())) {
    return true;
  }
  if (HasType(expr, TT::kBinaryExp)) {
    const auto& bin = AsBin(expr);
    if (bin.Op() == BO::kXor && (ord_dbl(bin.Left()) || ord_dbl(bin.Right()))) {
      return true;
    }
  } else if (HasType(expr, TT::kAggregateExp)) {
    return !ForEachAggregateAllSlotsWhile(
        expr->AsAggregateExpression(), [&](const E& s) {
          return !ContainsNotOfOrderedDoubleComparison(s, schema);
        });
  } else if (HasType(expr, TT::kLambdaExp)) {
    return ContainsNotOfOrderedDoubleComparison(
        expr->AsLambdaExpression().Body(), schema);
  }
  return AnyExpressionChild(expr, [&](const E& ch) {
    return ContainsNotOfOrderedDoubleComparison(ch, schema);
  });
}
const ExpressionRuleSet& NotComparisonFreeRules() {
  static const ExpressionRuleSet rules = [] {
    ExpressionRuleSet copy = ExpressionRuleSet::Default();
    copy.Remove("not_comparison");
    return copy;
  }();
  return rules;
}

namespace {
std::optional<E> ExtractWindowCallsIn(  // NOLINT(misc-no-recursion)
    const E& expr, size_t* counter,
    std::unordered_map<std::string, size_t>* dedup,
    std::vector<ExtractedWindow>* specs) {
  if (!expr || HasType(expr, TT::kQueryExp)) {
    return expr;
  }
  if (HasType(expr, TT::kWindowFunctionExp)) {
    if (AnyExpressionChild(expr, HasNestedWindowCall)) {
      return std::nullopt;
    }
    const auto& w = expr->AsWindowFunctionCallExpression();
    std::string key = expr->ToString();
    if (w.where_filter) {
      key += " WHERE " + w.where_filter->ToString();
    }
    if (w.respect_nulls) {
      key += " RESPECT NULLS";
    }
    if (w.ignore_nulls) {
      key += " IGNORE NULLS";
    }
    const bool safe_dedup =
        !ContainsParameterSlot(expr) &&
        std::ranges::none_of(
            std::array<SV, 6>{"SCALAR_SUBQUERY", "ARRAY_SUBQUERY", "EXISTS(",
                              "IN(", "ANY(", "ALL("},
            [&](SV t) { return key.find(t) != kNpos; });
    size_t index = 0;
    if (safe_dedup && dedup->contains(key)) {
      index = dedup->at(key);
    } else {
      index = (*counter)++;
      if (safe_dedup) {
        dedup->emplace(key, index);
      }
      specs->push_back({expr, ColumnName("", "$win" + std::to_string(index))});
    }
    return ColumnValueExp(ColumnName("", "$win" + std::to_string(index)));
  }
  return MapExpressionChildren(expr, [&](const E& ch) {
    return ExtractWindowCallsIn(ch, counter, dedup, specs);
  });
}
}  // namespace

std::optional<std::pair<Expression, std::vector<ExtractedWindow>>>
ExtractWindowCalls(const E& expression, size_t* counter,
                   std::unordered_map<std::string, size_t>* dedup) {
  if (counter == nullptr || dedup == nullptr) {
    return std::nullopt;
  }
  std::vector<ExtractedWindow> specs;
  auto rewritten = ExtractWindowCallsIn(expression, counter, dedup, &specs);
  return rewritten.has_value() ? std::make_optional(std::make_pair(
                                     std::move(*rewritten), std::move(specs)))
                               : std::nullopt;
}

// Lean proof: lean/TinylambOpt/NullRejectionAndGroupRewrites.lean
bool IsNullStrictWhere(
    const E& expr,  // NOLINT(misc-no-recursion)
    const std::function<bool(const ColumnName&)>& match_column,
    bool in_exp_is_strict) {
  if (!expr) {
    return false;
  }
  const auto rec = [&](const E& x) {
    return IsNullStrictWhere(x, match_column, in_exp_is_strict);
  };
  switch (expr->Type()) {
    case TT::kColumnValue:
      return match_column(expr->AsColumnValue().GetColumnName());
    case TT::kBinaryExp: {
      const auto& b = AsBin(expr);
      return (IsArithOrShift(b.Op()) || b.Op() == BO::kXor) &&
             (rec(b.Left()) || rec(b.Right()));
    }
    case TT::kCastExp:
      return rec(AsCast(expr).Child());
    case TT::kUnaryExp: {
      const UO op = AsUn(expr).Op();
      return (op == UO::kNot || op == UO::kMinus || op == UO::kBitwiseNot) &&
             rec(AsUn(expr).Child());
    }
    case TT::kInExp:
      return in_exp_is_strict && !AsIn(expr).list_.empty() &&
             rec(AsIn(expr).child_);
    case TT::kFunctionCallExp: {
      const auto& fn = AsFn(expr);
      return WordIn(" abs lower upper length trim ", fn.FuncName()) &&
             std::ranges::any_of(fn.Args(), rec);
    }
    default:
      return false;
  }
}

bool ExpressionRejectsNullsWhere(
    const E& expr,  // NOLINT(misc-no-recursion)
    const std::function<bool(const ColumnName&)>& match_column,
    bool bare_column_rejects_null) {
  if (!expr) {
    return false;
  }
  const auto rej = [&](const E& x) {
    return ExpressionRejectsNullsWhere(x, match_column,
                                       bare_column_rejects_null);
  };
  const auto strict = [&](const E& x) {
    return IsNullStrictWhere(x, match_column, bare_column_rejects_null);
  };
  switch (expr->Type()) {
    case TT::kColumnValue:
      return bare_column_rejects_null &&
             match_column(expr->AsColumnValue().GetColumnName());
    case TT::kBinaryExp: {
      const auto& b = AsBin(expr);
      const BO op = b.Op();
      if (op == BO::kIsDistinctFrom || op == BO::kIsNotDistinctFrom) {
        return false;
      }
      if (op == BO::kAnd) {
        return rej(b.Left()) || rej(b.Right());
      }
      if (op == BO::kOr || (op == BO::kXor && bare_column_rejects_null)) {
        return rej(b.Left()) && rej(b.Right());
      }
      return strict(b.Left()) || strict(b.Right());
    }
    case TT::kUnaryExp: {
      const UO op = AsUn(expr).Op();
      return (op == UO::kIsNotNull || op == UO::kIsTrue || op == UO::kIsFalse ||
              op == UO::kMinus || op == UO::kBitwiseNot) &&
             strict(AsUn(expr).Child());
    }
    case TT::kInExp:
      return strict(AsIn(expr).child_);
    default:
      return false;
  }
}

}  // namespace tinylamb
