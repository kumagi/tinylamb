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
#include <stdexcept>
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
#include "common/value_type.hpp"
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
#include "expression/function_registry.hpp"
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
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"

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
constexpr int64_t kI64Min = std::numeric_limits<int64_t>::min();
const auto& AsBin(const E& e) { return e->AsBinaryExpression(); }
const auto& AsUn(const E& e) { return e->AsUnaryExpression(); }
const auto& AsFn(const E& e) { return e->AsFunctionCallExpression(); }
const auto& AsCase(const E& e) { return e->AsCaseExpression(); }
const auto& AsCast(const E& e) { return e->AsCastExpression(); }
const auto& AsIn(const E& e) { return e->AsInExpression(); }
const auto& AsAgg(const E& e) { return e->AsAggregateExpression(); }
const auto& AsArr(const E& e) { return e->AsArrayExpression(); }
const auto& AsQry(const E& e) { return e->AsQueryExpression(); }
const auto& AsWin(const E& e) { return e->AsWindowFunctionCallExpression(); }
const auto& AsIv(const E& e) { return e->AsIntervalExpression(); }
const auto& AsCol(const E& e) { return e->AsColumnValue(); }
const Value& CVal(const E& e) { return e->AsConstantValue().GetValue(); }
bool HasType(const E& e, TT t) { return e && e->Type() == t; }
bool IsBinOp(const E& e, BO op) {
  return HasType(e, TT::kBinaryExp) && AsBin(e).Op() == op;
}
bool IdEq(SV a, SV b) { return IdentifierEquals(a, b); }
template <class R, class P>
bool AllOf(const R& r, P&& p) {
  return std::ranges::all_of(r, std::forward<P>(p));
}
template <class R, class P>
bool AnyOf(const R& r, P&& p) {
  return std::ranges::any_of(r, std::forward<P>(p));
}
template <class It>
auto MvIt(It it) {
  return std::make_move_iterator(it);
}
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
E Bin(E l, BO op, E r) {
  return BinaryExpressionExp(std::move(l), op, std::move(r));
}
E Un(E c, UO op) { return UnaryExpressionExp(std::move(c), op); }
E Lit(const Value& v = Value{}) { return ConstantValueExp(v); }
E CastExp(E c, std::string t, bool safe = false) {
  return CastExpressionExp(std::move(c), std::move(t), safe);
}
E CaseExp(std::vector<std::pair<E, E>> w, E e) {
  return CaseExpressionExp(std::move(w), std::move(e));
}
E InExp(E c, VE l) { return InExpressionExp(std::move(c), std::move(l)); }
E FnExp(std::string n, VE a) {
  return FunctionCallExp(std::move(n), std::move(a));
}
E ArrExp(VE e, std::string t = "") {
  return ArrayExpressionExp(std::move(e), std::move(t));
}
E IvExp(int64_t a, std::string u, std::string r = "") {
  return IntervalExpressionExp(a, std::move(u), std::move(r));
}
const E& BL(const EB& b) { return b.at("left"); }
const E& BR(const EB& b) { return b.at("right"); }
const E& BC(const EB& b) { return b.at("child"); }
SOV Eval0(const E& e) { return e->TryEvaluate(Row{}, Schema{}); }
E FoldLit(const E& e) {
  SOV f = Eval0(e);
  return f.HasValue() ? Lit(f.MoveValue()) : E{};
}
template <typename Pred>
std::pair<const E*, const E*> MatchPair(const E& l, const E& r, Pred&& pred) {
  return pred(l, r)   ? std::pair<const E*, const E*>{&l, &r}
         : pred(r, l) ? std::pair<const E*, const E*>{&r, &l}
                      : std::pair<const E*, const E*>{nullptr, nullptr};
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
  if (func_name.empty() || func_name.size() > kMaxLowered) {
    return Volatility::kVolatile;
  }
  std::array<char, kMaxLowered> lowered{};
  for (size_t i = 0; i < func_name.size(); ++i) {
    lowered[i] = AsciiToLower(func_name[i]);
  }
  const SV name(lowered.data(), func_name.size());
  if (WordIn(" rand random uuid generate_uuid gen_random_uuid newid "
             "random_bytes error clock_timestamp timeofday setseed "
             "nextval currval lastval ",
             name)) {
    return Volatility::kVolatile;
  }
  if (WordIn(" now current_timestamp current_date current_time "
             "current_datetime localtimestamp localtime utc_timestamp "
             "statement_timestamp transaction_timestamp current_user "
             "session_user user current_schema current_database version "
             "pg_backend_pid txid_current ",
             name)) {
    return Volatility::kStable;
  }
  const ScalarFunctionId id = LookupScalarFunctionId(name);
  if (id != ScalarFunctionId::kUnknown) {
    switch (id) {
      case ScalarFunctionId::kRand:
      case ScalarFunctionId::kGenerateUuid:
      case ScalarFunctionId::kError:
        return Volatility::kVolatile;
      case ScalarFunctionId::kCurrentDate:
      case ScalarFunctionId::kCurrentDatetime:
      case ScalarFunctionId::kCurrentTime:
      case ScalarFunctionId::kCurrentTimestamp:
      case ScalarFunctionId::kCurrentUser:
      case ScalarFunctionId::kSessionUser:
      case ScalarFunctionId::kUser:
        return Volatility::kStable;
      default:
        return Volatility::kImmutable;
    }
  }
  if (json_doc::family::IsJsonFamilyFunction(name) ||
      name.starts_with("kll_quantiles.extract_") ||
      WordIn(" regexp_like array_flatten like ilike ", name)) {
    return Volatility::kImmutable;
  }
  // Built-in window and aggregate names are also queried via
  // WindowFunctionCallExpression::function (e.g. plan_cache.hpp).
  if (WordIn(
          " row_number rank dense_rank percent_rank cume_dist ntile lead lag "
          "first_value last_value nth_value count countif sum avg min max "
          "logical_and logical_or array_agg string_agg any_value var_samp "
          "var_pop variance stddev_samp stddev_pop stddev covar_samp covar_pop "
          "corr approx_quantiles bit_and bit_or bit_xor array_concat_agg "
          "elementwise_sum elementwise_avg approx_top_count approx_top_sum "
          "hll_count.init hll_count.merge hll_count.merge_partial "
          "kll_quantiles.init_int64 kll_quantiles.init_uint64 "
          "kll_quantiles.init_double kll_quantiles.merge_partial "
          "percentile_cont percentile_disc approx_count_distinct mode "
          "regr_slope regr_intercept regr_count regr_r2 regr_avgx regr_avgy "
          "regr_sxx regr_syy regr_sxy ",
          name)) {
    return Volatility::kImmutable;
  }
  return Volatility::kVolatile;
}

namespace {

thread_local const Schema* g_active_rewrite_schema = nullptr;
const Schema* ActS() { return g_active_rewrite_schema; }
const Schema* NEmpS() {
  return (g_active_rewrite_schema != nullptr &&
          g_active_rewrite_schema->ColumnCount() > 0)
             ? g_active_rewrite_schema
             : nullptr;
}
const Schema& CurS() {
  static const Schema kEmpty;
  return g_active_rewrite_schema != nullptr ? *g_active_rewrite_schema : kEmpty;
}
TT ResType(const E& expr, const Schema& schema) {
  try {
    return expr ? expr->ResultType(schema).GetType() : TT::kInvalid;
  } catch (const std::exception&) {
    return TT::kInvalid;
  }
}
// Visits every child expression slot of an AggregateExpression in the same
// canonical order as RebuildAggregateAttributes (parameter_slot.hpp).
template <typename Fn>
bool EachAggSlot(const AggregateExpression& a, Fn&& fn) {
  return fn(a.Child()) && (!a.SecondaryArg() || fn(a.SecondaryArg())) &&
         AllOf(a.TrailingArgs(), [&fn](const E& e) { return !e || fn(e); }) &&
         (!a.HasWhereFilter() || fn(a.WhereFilter())) &&
         (!a.HavingCondition() || fn(a.HavingCondition())) &&
         AllOf(a.InnerOrderBy(),
               [&fn](const auto& t) {
                 return !t.expression || fn(t.expression);
               }) &&
         AllOf(a.InnerGroupBy(), [&fn](const E& e) { return !e || fn(e); });
}
[[nodiscard]] size_t AggKidCount(const AggregateExpression& a) {
  size_t n = 0;
  EachAggSlot(a, [&n](const E&) {
    ++n;
    return true;
  });
  return n;
}
[[nodiscard]] size_t KidCount(const E& expr) {
  if (!expr) {
    return 0;
  }
  switch (expr->Type()) {
    case TT::kBinaryExp:
      return 2;
    case TT::kUnaryExp:
    case TT::kCastExp:
      return 1;
    case TT::kAggregateExp:
      return AggKidCount(AsAgg(expr));
    case TT::kCaseExp: {
      const auto& c = AsCase(expr);
      return (c.when_clauses_.size() * 2) + (c.else_clause_ ? 1U : 0U);
    }
    case TT::kInExp:
      return 1U + AsIn(expr).list_.size();
    case TT::kFunctionCallExp:
      return AsFn(expr).Args().size();
    case TT::kArrayExp:
      return AsArr(expr).Elements().size();
    case TT::kQueryExp:
      return AsQry(expr).Test() ? 1U : 0U;
    case TT::kWindowFunctionExp: {
      const auto& w = AsWin(expr);
      return w.args.size() + w.inner_order_by.size() + w.partition_by.size() +
             w.order_by.size() + (w.where_filter ? 1U : 0U) +
             (w.frame_start.offset ? 1U : 0U) + (w.frame_end.offset ? 1U : 0U);
    }
    default:
      return 0;
  }
}

template <typename Fn>
bool EachKid(const E& expr, Fn&& fn) {  // NOLINT(misc-no-recursion)
  if (!expr) {
    return true;
  }
  const auto all = [&fn](const VE& v) { return AllOf(v, fn); };
  switch (expr->Type()) {
    case TT::kBinaryExp:
      return fn(AsBin(expr).Left()) && fn(AsBin(expr).Right());
    case TT::kUnaryExp:
      return fn(AsUn(expr).Child());
    case TT::kAggregateExp:
      return EachAggSlot(AsAgg(expr), fn);
    case TT::kCaseExp: {
      const auto& c = AsCase(expr);
      return AllOf(
                 c.when_clauses_,
                 [&](const auto& w) { return fn(w.first) && fn(w.second); }) &&
             (!c.else_clause_ || fn(c.else_clause_));
    }
    case TT::kInExp:
      return fn(AsIn(expr).child_) && all(AsIn(expr).list_);
    case TT::kFunctionCallExp:
      return all(AsFn(expr).Args());
    case TT::kArrayExp:
      return all(AsArr(expr).Elements());
    case TT::kCastExp:
      return fn(AsCast(expr).Child());
    case TT::kQueryExp:
      return !AsQry(expr).Test() || fn(AsQry(expr).Test());
    case TT::kWindowFunctionExp: {
      const auto& w = AsWin(expr);
      const auto terms = [&](const std::vector<WindowOrderTerm>& ts) {
        return AllOf(ts, [&](const auto& t) { return fn(t.expression); });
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

template <typename Pred>
bool AllKids(const E& e, Pred&& p) {
  return EachKid(e, std::forward<Pred>(p));
}
template <typename Pred>
bool AnyKid(const E& e, Pred&& p) {
  return !EachKid(e, [&p](const E& c) { return !p(c); });
}
E WithKidsSpan(const E& expr, std::span<E> children, VE* owned_vec = nullptr);

template <typename MapFn>
std::optional<E> MapKids(const E& expr, MapFn&& map_fn) {
  const size_t n = KidCount(expr);
  if (n == 0) {
    return expr;
  }
  std::array<E, 4> buf{};
  VE heap(n > buf.size() ? n : 0);
  std::span<E> out =
      heap.empty() ? std::span<E>(buf.data(), n) : std::span<E>(heap);
  size_t idx = 0;
  EachKid(expr, [&](const E& c) {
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
  return changed ? WithKidsSpan(expr, out) : expr;
}
bool HasNestedWindowCall(const E& node) {  // NOLINT(misc-no-recursion)
  return node && !HasType(node, TT::kQueryExp) &&
         (HasType(node, TT::kWindowFunctionExp) ||
          AnyKid(node, HasNestedWindowCall));
}

bool IsPureScalarExpr(const E& expr) {  // NOLINT(misc-no-recursion)
  return expr && !HasType(expr, TT::kQueryExp) &&
         !HasType(expr, TT::kAggregateExp) &&
         !HasType(expr, TT::kWindowFunctionExp) &&
         !HasType(expr, TT::kLambdaExp) &&
         (!HasType(expr, TT::kFunctionCallExp) ||
          GetFunctionVolatility(AsFn(expr).FuncName()) ==
              Volatility::kImmutable) &&
         AllKids(expr, IsPureScalarExpr);
}

}  // namespace

bool SafeToReduceEvaluationCount(const E& expr) {
  return IsPureScalarExpr(expr) && ExpressionCannotThrowForPlanner(expr);
}

bool ContainsVolatileCall(  // NOLINT(misc-no-recursion)
    const E& expr) {
  return expr && ((HasType(expr, TT::kFunctionCallExp) &&
                   GetFunctionVolatility(AsFn(expr).FuncName()) ==
                       Volatility::kVolatile) ||
                  (HasType(expr, TT::kLambdaExp)
                       ? ContainsVolatileCall(expr->AsLambdaExpression().Body())
                       : AnyKid(expr, ContainsVolatileCall)));
}

namespace {

bool JsonNestingExceedsDepth(SV text, int max_depth) {
  int depth = 0;
  bool in_str = false, esc = false;
  for (const char c : text) {
    if (in_str) {
      in_str = esc || c != '"';
      esc = in_str && !esc && c == '\\';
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
  if (!json_doc::ParsePathSegments(path_str)) {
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
  const auto jstr = [](const JV* v) {
    return std::string(v->type == JV::kStr ? v->str : v->raw);
  };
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
      if (it) {
        elems.push_back(!scalar ? Value(std::string(it->canonical()))
                        : it->type == JV::kNull ? Value{}
                                                : Value(jstr(it.get())));
      }
    }
    return Value::Array(std::move(elems), "STRING");
  }
  if (name == "json_value" || name == "json_extract_scalar") {
    return (cur->type == JV::kNull || cur->type == JV::kArr ||
            cur->type == JV::kObj)
               ? Value{}
               : Value(jstr(cur));
  }
  if (!is_json_input && cur->type == JV::kNull) {
    return Value{};
  }
  Value out(std::string(cur->canonical()));
  return is_json_input ? out.WithJson() : out;
}

namespace {

VE SplitBinaryChain(const E& expr, BO op) {
  VE parts, pending{expr};
  while (!pending.empty()) {
    const E node = std::move(pending.back());
    pending.pop_back();
    if (!node) {
      continue;
    }
    if (IsBinOp(node, op)) {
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
  E res = exprs.front();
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
bool HasParam(const E& e) { return ContainsParameterSlot(e); }
bool IsParamLeaf(const E& e) {
  return HasType(e, TT::kConstantValue) && HasParam(e);
}
bool IsConst(const E& e) {
  return HasType(e, TT::kConstantValue) && !HasParam(e);
}
bool IsNullC(const E& e) { return IsConst(e) && CVal(e).IsNull(); }
bool IsBoolInt64(const Value& v) {
  return !v.IsNull() && v.type == VT::kInt64 && !v.IsUnsigned() &&
         (v.value.int_value == 0 || v.value.int_value == 1);
}
bool IsSBBaseType(VT t) {
  return t == VT::kInt64 || t == VT::kDouble || t == VT::kDate ||
         t == VT::kVarChar || t == VT::kTimestamp || t == VT::kDatetime ||
         t == VT::kTime;
}
bool AsI64C(const E& expr, int64_t* out = nullptr) {
  if (!IsConst(expr) || CVal(expr).IsNull() || CVal(expr).type != VT::kInt64 ||
      CVal(expr).IsUnsigned()) {
    return false;
  }
  if (out != nullptr) {
    *out = CVal(expr).value.int_value;
  }
  return true;
}
struct SchemaBoundExprType {
  VT type{VT::kNull};
  bool is_unsigned{false}, is_boolean{false};
  bool is_json{false};
  Collation collation{Collation::kNone};
  bool is_constant{false};
  Value const_val{};
};
using SB = SchemaBoundExprType;
using OSB = std::optional<SB>;

SB MakeSB(VT vt, bool b = false, bool u = false,
          Collation col = Collation::kNone) {
  return {.type = vt, .is_unsigned = u, .is_boolean = b, .collation = col};
}
SB StrSB(Collation col) { return MakeSB(VT::kVarChar, false, false, col); }
SB BoolSB() { return MakeSB(VT::kInt64, true); }
SB NullBoolSB() { return MakeSB(VT::kNull, true); }

bool SBComparable(const SB& a, const SB& b) {
  if (a.is_json || b.is_json ||
      (a.collation != Collation::kNone && b.collation != Collation::kNone &&
       a.collation != b.collation)) {
    return false;
  }
  const auto num = [](VT t) { return t == VT::kInt64 || t == VT::kDouble; };
  const auto date_str = [](const SB& d, const SB& s) {
    return d.type == VT::kDate && !d.is_unsigned && s.is_constant &&
           s.type == VT::kVarChar && !s.is_json &&
           TryEvaluateBinary(BO::kEquals, Value::DateFromDays(0), s.const_val)
               .HasValue();
  };
  return a.type == VT::kNull || b.type == VT::kNull ||
         (num(a.type) && num(b.type)) ||
         (a.type == VT::kDate && b.type == VT::kDate && !a.is_unsigned &&
          !b.is_unsigned) ||
         (a.type == b.type &&
          (a.type == VT::kTimestamp || a.type == VT::kDatetime ||
           a.type == VT::kTime)) ||
         (a.type == VT::kVarChar && b.type == VT::kVarChar) || date_str(a, b) ||
         date_str(b, a);
}
OSB ConstSB(const Value& val) {
  const bool n = val.IsNull();
  if (!n && !IsSBBaseType(val.type)) {
    return std::nullopt;
  }
  const bool plain_vc = !n && val.type == VT::kVarChar && !val.IsJson();
  SB r = MakeSB(n ? VT::kNull : val.type, n || IsBoolInt64(val),
                !n && val.IsUnsigned(),
                plain_vc ? CollationOf(val) : Collation::kNone);
  r.is_json = !n && val.IsJson();
  r.is_constant = true;
  r.const_val = val;
  return r;
}
OSB FoldSB(SOV ev) {
  return ev.HasValue() ? ConstSB(ev.Value()) : std::nullopt;
}
OSB EvalConstSB(const E& expr) {
  return (HasParam(expr) || !expr->TouchedColumns().empty())
             ? std::nullopt
             : FoldSB(Eval0(expr));
}
bool MergeSB(OSB& res, const SB& bt) {
  if (bt.type == VT::kNull) {
    return true;
  }
  if (!res) {
    SB init = MakeSB(bt.type, bt.is_boolean, bt.is_unsigned, bt.collation);
    init.is_json = bt.is_json;
    res = std::move(init);
    return true;
  }
  if (res->type != bt.type || res->is_unsigned != bt.is_unsigned ||
      res->is_json != bt.is_json || res->collation != bt.collation) {
    return false;
  }
  res->is_boolean &= bt.is_boolean;
  return true;
}

bool IsStrSB(const SB& t) {
  return !t.is_json && (t.type == VT::kVarChar || t.type == VT::kNull);
}
bool NoCISB(const SB& t) { return t.collation != Collation::kCaseInsensitive; }
bool ValidLikePat(const Value& p) {
  return p.IsNull() || (p.type == VT::kVarChar &&
                        !HasTrailingUnescapedBackslash(p.value.varchar_value));
}
const Column* FindUniqueCol(const Schema& schema, const ColumnName& col) {
  if (col.name.empty() || col.name == "*") {
    return nullptr;
  }
  const Column* hit = nullptr;
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const Column& c = schema.GetColumn(i);
    if (!IdEq(c.Name().name, col.name) ||
        (!col.schema.empty() && !IdEq(c.Name().schema, col.schema))) {
      continue;
    }
    if (hit != nullptr) {
      return nullptr;
    }
    hit = &c;
  }
  return hit;
}
OSB ResolveUnSB(const UnaryExpression& un, const SB& ct) {
  const UO op = un.Op();
  if (ct.is_constant) {
    return FoldSB(TryEvaluateUnary(op, ct.const_val));
  }
  return (op == UO::kIsNull || op == UO::kIsNotNull) ? OSB(BoolSB())
         : IsBoolUnary(op)
             ? ((ct.is_boolean || ct.type == VT::kNull) ? OSB(BoolSB())
                                                        : std::nullopt)
         : op == UO::kMinus ? ((ct.type == VT::kDouble || ct.type == VT::kNull)
                                   ? OSB(MakeSB(ct.type))
                                   : std::nullopt)
         : (op == UO::kBitwiseNot &&
            (ct.type == VT::kInt64 || ct.type == VT::kNull))
             ? OSB(MakeSB(ct.type, false, ct.is_unsigned))
             : std::nullopt;
}
OSB ResolveBinSB(const BinaryExpression& bin, const SB& lt, const SB& rt) {
  const BO op = bin.Op();
  if (lt.is_constant && rt.is_constant) {
    return FoldSB(TryEvaluateBinary(op, lt.const_val, rt.const_val));
  }
  if (IsBoolBin(op)) {
    return (lt.is_boolean && rt.is_boolean) ? OSB(BoolSB()) : std::nullopt;
  }
  if (IsCmpOrDistinct(op)) {
    return SBComparable(lt, rt) ? OSB(BoolSB()) : std::nullopt;
  }
  return (op == BO::kLike || op == BO::kNotLike)
             ? ((IsStrSB(lt) && NoCISB(lt) && IsStrSB(rt) && NoCISB(rt) &&
                 (HasType(bin.Right(), TT::kConstantValue)
                      ? ValidLikePat(CVal(bin.Right()))
                      : rt.type == VT::kNull))
                    ? OSB(BoolSB())
                    : std::nullopt)
         : (op == BO::kSubtract && lt.type == VT::kDate &&
            rt.type == VT::kDate && !lt.is_unsigned && !rt.is_unsigned)
             ? OSB(MakeSB(VT::kInt64))
             : std::nullopt;
}
OSB ResolveFnSB(const E& expr, const FunctionCallExpression& fn,
                const std::vector<SB>& ats) {
  const std::string name = AsciiToLower(fn.FuncName());
  if ((name == "coalesce" && !ats.empty()) ||
      (name == "ifnull" && ats.size() == 2)) {
    OSB res;
    return AllOf(ats, [&](const SB& a) { return MergeSB(res, a); })
               ? OSB(res.value_or(NullBoolSB()))
               : std::nullopt;
  }
  if (name == "nullif" && ats.size() == 2) {
    if (!SBComparable(ats[0], ats[1])) {
      return std::nullopt;
    }
    SB out = ats[0];
    out.is_constant = false;
    out.const_val = Value{};
    return out;
  }
  if ((name == "substr" || name == "substring") &&
      (ats.size() == 2 || ats.size() == 3)) {
    int64_t len = 0;
    return (IsStrSB(ats[0]) && !ats[1].is_unsigned &&
            (ats[1].type == VT::kInt64 || ats[1].type == VT::kNull) &&
            (ats.size() == 2 || ats[2].type == VT::kNull ||
             (!ats[2].is_unsigned && ats[2].type == VT::kInt64 &&
              HasType(fn.Args()[2], TT::kConstantValue) &&
              AsI64C(fn.Args()[2], &len) && len >= 0)))
               ? OSB(StrSB(ats[0].collation))
               : std::nullopt;
  }
  if (ats.size() == 1 && IsStrSB(ats[0])) {
    if (WordIn(" lower upper trim ltrim rtrim ", name)) {
      return StrSB(ats[0].collation);
    }
    if (WordIn(" length char_length character_length byte_length octet_length ",
               name)) {
      return MakeSB(VT::kInt64);
    }
  }
  if ((name == "starts_with" || name == "ends_with") && ats.size() == 2 &&
      IsStrSB(ats[0]) && IsStrSB(ats[1]) && NoCISB(ats[0]) && NoCISB(ats[1])) {
    return BoolSB();
  }
  if (ats.size() == 1 &&
      (ats[0].type == VT::kDate || ats[0].type == VT::kNull) &&
      WordIn(" extract_year extract_month extract_day extract_quarter "
             "extract_dayofweek extract_dayofyear ",
             name)) {
    return ats[0].is_constant ? EvalConstSB(expr) : OSB(MakeSB(VT::kInt64));
  }
  return AllOf(ats, &SB::is_constant) ? EvalConstSB(expr) : std::nullopt;
}

// Lean proof: lean/TinylambOpt/Optimizer/PredicateAndRelationalLowering.lean

OSB ResolveSBType(const E& expr, const Schema& schema,  // NOLINT
                  size_t depth = 0) {
  if (!expr || depth > 128) {
    return std::nullopt;
  }
  const auto rec = [&](const E& x) {
    return ResolveSBType(x, schema, depth + 1);
  };
  switch (expr->Type()) {
    case TT::kConstantValue:
      return HasParam(expr) ? std::nullopt : ConstSB(CVal(expr));
    case TT::kColumnValue: {
      const Column* hit = FindUniqueCol(schema, AsCol(expr).GetColumnName());
      if (hit == nullptr ||
          (!IsSBBaseType(hit->Type()) && hit->Type() != VT::kArray)) {
        return std::nullopt;
      }
      return MakeSB(hit->Type(), hit->IsBool(), hit->IsUnsigned(),
                    hit->Type() == VT::kVarChar
                        ? CollationOf(hit->GetCollation())
                        : Collation::kNone);
    }
    case TT::kUnaryExp: {
      const auto ct = rec(AsUn(expr).Child());
      return ct ? ResolveUnSB(AsUn(expr), *ct) : std::nullopt;
    }
    case TT::kBinaryExp: {
      const auto& bin = AsBin(expr);
      const auto lt = rec(bin.Left());
      const auto rt = rec(bin.Right());
      return (lt && rt) ? ResolveBinSB(bin, *lt, *rt) : std::nullopt;
    }
    case TT::kInExp: {
      const auto& in = AsIn(expr);
      const auto ct = rec(in.child_);
      return (ct && AllOf(in.list_,
                          [&](const E& x) {
                            const auto it = rec(x);
                            return it && SBComparable(*ct, *it);
                          }))
                 ? OSB(BoolSB())
                 : std::nullopt;
    }
    case TT::kCaseExp: {
      const auto& c = AsCase(expr);
      OSB res;
      const auto add_b = [&](const E& v) {
        const auto vt = rec(v);
        return vt && MergeSB(res, *vt);
      };
      return (AllOf(c.when_clauses_,
                    [&](const auto& w) {
                      return rec(w.first) && add_b(w.second);
                    }) &&
              (!c.else_clause_ || add_b(c.else_clause_)))
                 ? OSB(res.value_or(NullBoolSB()))
                 : std::nullopt;
    }
    case TT::kFunctionCallExp: {
      const auto& fn = AsFn(expr);
      if (GetFunctionVolatility(fn.FuncName()) != Volatility::kImmutable) {
        return std::nullopt;
      }
      std::vector<SB> ats;
      ats.reserve(fn.Args().size());
      for (const E& arg : fn.Args()) {
        const auto at = rec(arg);
        if (!at) {
          return std::nullopt;
        }
        ats.push_back(*at);
      }
      return ResolveFnSB(expr, fn, ats);
    }
    case TT::kCastExp:
    case TT::kIntervalExp:
      return AllKids(expr,
                     [&](const E& ch) {
                       const auto cht = rec(ch);
                       return cht && cht->is_constant;
                     })
                 ? EvalConstSB(expr)
                 : std::nullopt;
    case TT::kArrayExp: {
      const auto& arr = AsArr(expr);
      OSB elem_type;
      bool all_const = true;
      bool same_elem_type = true;
      for (const E& el : arr.Elements()) {
        const auto et = rec(el);
        if (!et) {
          return std::nullopt;
        }
        all_const &= et->is_constant;
        if (et->type == VT::kArray || !MergeSB(elem_type, *et)) {
          same_elem_type = false;
        }
      }
      if (!arr.ElementSqlType().empty() || !same_elem_type) {
        return (all_const && !HasParam(expr) &&
                expr->TouchedColumns().empty() && Eval0(expr).HasValue())
                   ? OSB(MakeSB(VT::kArray))
                   : std::nullopt;
      }
      return MakeSB(VT::kArray);
    }
    default:
      return std::nullopt;
  }
}

bool NoThrow(const E& expr) {  // NOLINT(misc-no-recursion)
  if (!expr) {
    return false;
  }
  if (ResolveSBType(expr, CurS())) {
    return true;
  }
  switch (expr->Type()) {
    case TT::kConstantValue:
    case TT::kColumnValue:
      return true;
    case TT::kBinaryExp: {
      const auto& b = AsBin(expr);
      return (IsCmpOrDistinct(b.Op()) || IsBoolBin(b.Op())) &&
             NoThrow(b.Left()) && NoThrow(b.Right()) && IsConst(b.Left()) &&
             IsConst(b.Right()) &&
             TryEvaluateBinary(b.Op(), CVal(b.Left()), CVal(b.Right()))
                 .HasValue();
    }
    case TT::kUnaryExp:
      return (AsUn(expr).Op() == UO::kIsNull ||
              AsUn(expr).Op() == UO::kIsNotNull) &&
             NoThrow(AsUn(expr).Child());
    case TT::kInExp: {
      const auto& in = AsIn(expr);
      if (!NoThrow(in.child_) || !IsConst(in.child_)) {
        return NoThrow(in.child_) && in.list_.empty();
      }
      const Value& ch = CVal(in.child_);
      return AllOf(in.list_, [&](const E& item) {
        return IsConst(item) && !HaveConflictingCollations(ch, CVal(item)) &&
               (ch.IsNull() || CVal(item).IsNull() ||
                TryEvaluateBinary(BO::kEquals, ch, CVal(item)).HasValue());
      });
    }
    default:
      return false;
  }
}
bool ConstantBool(const E& expr, bool* value) {
  if (!IsConst(expr) || !IsBoolInt64(CVal(expr))) {
    return false;
  }
  *value = CVal(expr).value.int_value != 0;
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
  return AsI64C(e, &v) ? v == iv
                       : (IsConst(e) && CVal(e).type == VT::kDouble &&
                          CVal(e).value.double_value == dv);
}
bool IsZero(const E& e) {
  return IsNumConst(e, 0, 0.0) && (CVal(e).type != VT::kDouble ||
                                   !std::signbit(CVal(e).value.double_value));
}
bool IsOne(const E& e) { return IsNumConst(e, 1, 1.0); }

std::optional<int64_t> NegativeInt64Constant(const E& expr) {
  int64_t v = 0;
  return (AsI64C(expr, &v) && v < 0 && v != kI64Min) ? std::optional<int64_t>(v)
                                                     : std::nullopt;
}
bool HasLikeWildcard(SV p) {
  return p.find('%') != kNpos || p.find('_') != kNpos;
}
bool HasLikeEscape(SV p) { return p.find('\\') != kNpos; }

constexpr size_t kMaxRewriteDepth = 512;

TT ActType(const E& e) { return ResType(e, CurS()); }
bool IsI64(const E& e) { return ActType(e) == TT::kBigInt; }
bool IsDbl(const E& e) { return ActType(e) == TT::kDouble; }
bool IsNum(const E& e) {
  const TT t = ActType(e);
  return t == TT::kBigInt || t == TT::kDouble || t == TT::kNumeric;
}
bool NotDbl(const E& e) {
  const TT t = ActType(e);
  return e && t != TT::kDouble && t != TT::kInvalid;
}
template <typename Fn>
bool AnyWrapperBranch(const E& expr, Fn&& pred) {
  if (HasType(expr, TT::kCaseExp)) {
    const auto& c = AsCase(expr);
    return AnyOf(c.when_clauses_,
                 [&](const auto& w) { return pred(w.second); }) ||
           (c.else_clause_ && pred(c.else_clause_));
  }
  if (!HasType(expr, TT::kFunctionCallExp)) {
    return false;
  }
  const auto& fn = AsFn(expr);
  const std::string& nm = fn.FuncName();
  const auto& args = fn.Args();
  return WordIn(" coalesce ifnull greatest least iferror ", nm)
             ? AnyOf(args, pred)
         : ((nm == "nullif" || nm == "nulliferror") && !args.empty())
             ? pred(args[0])
             : (nm == "if" && args.size() >= 3 &&
                (pred(args[1]) || pred(args[2])));
}

bool NonNum(const E& expr) {  // NOLINT(misc-no-recursion)
  if (!expr) {
    return false;
  }
  if (HasType(expr, TT::kConstantValue)) {
    const Value& v = CVal(expr);
    return !v.IsNull() && v.type != VT::kInt64 && v.type != VT::kDouble;
  }
  const TT t = ActType(expr);
  return AnyWrapperBranch(expr, NonNum) ||
         (t != TT::kBigInt && t != TT::kDouble && t != TT::kNumeric &&
          t != TT::kInvalid);
}

bool HasUnsigned(const E& expr, const Schema& schema) {  // NOLINT
  if (!expr) {
    return false;
  }
  switch (expr->Type()) {
    case TT::kColumnValue: {
      const int off = schema.Offset(AsCol(expr).GetColumnName());
      return off >= 0 && schema.GetColumn(off).IsUnsigned();
    }
    case TT::kConstantValue:
      return CVal(expr).IsUnsigned();
    case TT::kCastExp:
      return AsciiToUpper(AsCast(expr).TargetTypeName()).starts_with("UINT");
    default:
      return AnyKid(expr, [&](const E& ch) { return HasUnsigned(ch, schema); });
  }
}
bool MayUnsigned(const E& e) { return HasUnsigned(e, CurS()); }
bool SideCanBeDouble(const E& side, const Schema& schema);
E KeepNumId(const E& input, const E& identity, BO op) {
  if (!IsNum(input) || MayUnsigned(input)) {
    return {};
  }
  const bool add = op == BO::kAdd;
  if (AsI64C(identity)) {
    // Reject `x + 0` when `x` may be DOUBLE (-0.0 + 0.0 == +0.0).
    return (add && (!NotDbl(input) || SideCanBeDouble(input, CurS()))) ? E{}
                                                                       : input;
  }
  if (IsI64(input) && !SideCanBeDouble(input, CurS())) {
    return CastExp(input, "FLOAT64");
  }
  return (!add && IsDbl(input)) ? input : E{};
}
bool NonBool(const E& expr) {  // NOLINT(misc-no-recursion)
  if (!expr) {
    return false;
  }
  if (NonNum(expr) || IsDbl(expr) || ActType(expr) == TT::kNumeric) {
    return true;
  }
  switch (expr->Type()) {
    case TT::kColumnValue: {
      const Schema* s = ActS();
      const int off =
          s != nullptr ? s->Offset(AsCol(expr).GetColumnName()) : -1;
      return off < 0 || !s->GetColumn(static_cast<size_t>(off)).IsBool();
    }
    case TT::kConstantValue:
      return !IsConst(expr) ||
             (!CVal(expr).IsNull() && !IsBoolInt64(CVal(expr)));
    case TT::kBinaryExp: {
      const BO op = AsBin(expr).Op();
      return !IsCmpOrDistinct(op) && !IsBoolBin(op) && op != BO::kLike &&
             op != BO::kNotLike;
    }
    case TT::kUnaryExp: {
      const UO op = AsUn(expr).Op();
      return !IsBoolUnary(op) && op != UO::kIsNull && op != UO::kIsNotNull;
    }
    case TT::kFunctionCallExp: {
      const auto& fn = AsFn(expr);
      const std::string& nm = fn.FuncName();
      if (WordIn(" coalesce ifnull greatest least iferror ", nm) ||
          ((nm == "nullif" || nm == "nulliferror") && !fn.Args().empty()) ||
          (nm == "if" && fn.Args().size() >= 3)) {
        return fn.Args().empty() || AnyWrapperBranch(expr, NonBool);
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
      return AnyWrapperBranch(expr, NonBool);
    case TT::kInExp:
      return false;
    default:
      return true;
  }
}

}  // namespace

bool ExpressionCannotThrowForPlanner(const E& expr) { return NoThrow(expr); }

void ExpressionBindings::Truncate(size_t new_size) noexcept {
  if (new_size >= size_) {
    return;
  }
  const size_t inline_end = std::min(size_, kInlineCapacity);
  for (size_t i = new_size; i < inline_end; ++i) {
    inline_[i].value.reset();
    inline_[i].key.clear();
  }
  if (size_ > kInlineCapacity) {
    overflow_.resize(new_size > kInlineCapacity ? new_size - kInlineCapacity
                                                : 0);
  }
  size_ = new_size;
}

const Expression* ExpressionBindings::Find(SV key) const noexcept {
  for (size_t i = 0; i < size_; ++i) {
    const Entry& entry = EntryAt(i);
    if (entry.key == key) {
      return &entry.value;
    }
  }
  return nullptr;
}

const Expression& ExpressionBindings::at(SV key) const {
  if (const Expression* hit = Find(key); hit != nullptr) {
    return *hit;
  }
  throw std::out_of_range("ExpressionBindings::at: missing capture");
}

std::pair<const Expression*, bool> ExpressionBindings::TryInsert(
    SV key, const Expression& value) {
  if (const Expression* hit = Find(key); hit != nullptr) {
    return {hit, false};
  }
  if (size_ < kInlineCapacity) {
    Entry& dst = inline_[size_++];
    dst.key.assign(key);
    dst.value = value;
    return {&dst.value, true};
  }
  Entry& dst = overflow_.emplace_back(Entry{std::string(key), value});
  ++size_;
  return {&dst.value, true};
}

namespace {
constexpr uint64_t TypeBit(TypeTag t) noexcept {
  const auto idx = static_cast<size_t>(t);
  return idx < 64 ? (uint64_t{1} << idx) : 0;
}
constexpr uint32_t BinOpBit(BinaryOperation op) noexcept {
  const auto idx = static_cast<size_t>(op);
  return idx < 32 ? (uint32_t{1} << idx) : 0;
}
constexpr uint32_t UnOpBit(UnaryOperation op) noexcept {
  const auto idx = static_cast<size_t>(op);
  return idx < 16 ? (uint32_t{1} << idx) : 0;
}
}  // namespace

ExpressionPattern ExpressionPattern::Any(std::string capture) {
  ExpressionPattern p;
  p.has_captures_ = !capture.empty();
  p.capture_ = std::move(capture);
  return p;
}
ExpressionPattern ExpressionPattern::Type(TypeTag type, std::string capture) {
  ExpressionPattern p;
  p.type_ = type;
  p.type_mask_ = TypeBit(type);
  p.has_captures_ = !capture.empty();
  p.capture_ = std::move(capture);
  return p;
}
ExpressionPattern ExpressionPattern::AnyOfTypes(
    std::initializer_list<TypeTag> types, std::string capture) {
  ExpressionPattern p;
  for (const TypeTag t : types) {
    p.type_mask_ |= TypeBit(t);
  }
  if (types.size() == 1) {
    p.type_ = *types.begin();
  }
  p.has_captures_ = !capture.empty();
  p.capture_ = std::move(capture);
  return p;
}
ExpressionPattern ExpressionPattern::Binary(
    std::optional<BinaryOperation> operation, ExpressionPattern left,
    ExpressionPattern right, std::string capture) {
  ExpressionPattern p;
  p.type_ = TT::kBinaryExp;
  p.type_mask_ = TypeBit(TT::kBinaryExp);
  p.binary_operation_ = operation;
  if (operation.has_value()) {
    p.binary_op_mask_ = BinOpBit(*operation);
  }
  p.has_captures_ =
      !capture.empty() || left.has_captures_ || right.has_captures_;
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
  p.type_mask_ = TypeBit(TT::kUnaryExp);
  p.unary_operation_ = operation;
  if (operation.has_value()) {
    p.unary_op_mask_ = UnOpBit(*operation);
  }
  p.has_captures_ = !capture.empty() || child.has_captures_;
  p.children_.push_back(std::move(child));
  p.capture_ = std::move(capture);
  return p;
}
ExpressionPattern& ExpressionPattern::WithBinaryOps(
    std::initializer_list<BinaryOperation> ops) noexcept {
  uint32_t mask = 0;
  for (const BinaryOperation op : ops) {
    mask |= BinOpBit(op);
  }
  binary_op_mask_ = mask;
  binary_operation_ = ops.size() == 1
                          ? std::optional<BinaryOperation>(*ops.begin())
                          : std::nullopt;
  return *this;
}
ExpressionPattern& ExpressionPattern::WithUnaryOps(
    std::initializer_list<UnaryOperation> ops) noexcept {
  uint32_t mask = 0;
  for (const UnaryOperation op : ops) {
    mask |= UnOpBit(op);
  }
  unary_op_mask_ = mask;
  unary_operation_ = ops.size() == 1
                         ? std::optional<UnaryOperation>(*ops.begin())
                         : std::nullopt;
  return *this;
}
bool ExpressionPattern::Match(  // NOLINT(misc-no-recursion)
    const E& expr, ExpressionBindings* bindings) const {
  if (!expr) {
    return false;
  }
  const TT et = expr->Type();
  if (type_ && et != *type_) {
    return false;
  }
  if (type_mask_ != 0 && (type_mask_ & TypeBit(et)) == 0) {
    return false;
  }
  if (et == TT::kBinaryExp) {
    const BO op = AsBin(expr).Op();
    if ((binary_operation_ && op != *binary_operation_) ||
        (binary_op_mask_ != 0 && (binary_op_mask_ & BinOpBit(op)) == 0)) {
      return false;
    }
  } else if (et == TT::kUnaryExp) {
    const UO op = AsUn(expr).Op();
    if ((unary_operation_ && op != *unary_operation_) ||
        (unary_op_mask_ != 0 && (unary_op_mask_ & UnOpBit(op)) == 0)) {
      return false;
    }
  }
  const auto bind = [&]() {
    if (bindings == nullptr || capture_.empty()) {
      return true;
    }
    const auto [existing, inserted] = bindings->TryInsert(capture_, expr);
    return inserted || Same(*existing, expr);
  };
  if (children_.empty()) {
    return bind();
  }
  if (KidCount(expr) != children_.size()) {
    return false;
  }
  const size_t saved = bindings != nullptr ? bindings->size() : 0;
  if (!bind()) {
    return false;
  }
  size_t idx = 0;
  if (!EachKid(expr, [&](const E& ch) {
        return children_[idx++].Match(ch, bindings);
      })) {
    if (bindings != nullptr) {
      bindings->Truncate(saved);
    }
    return false;
  }
  return true;
}
Expression ExpressionRule::Apply(const E& expr) const {
  if (!pattern_.HasCaptures()) {
    static const ExpressionBindings kEmpty;
    return pattern_.Match(expr, nullptr) ? rewrite_(expr, kEmpty) : nullptr;
  }
  ExpressionBindings bindings;
  return pattern_.Match(expr, &bindings) ? rewrite_(expr, bindings) : nullptr;
}
void ExpressionRuleSet::RebuildIndex() {
  for (auto& bucket : by_type_) {
    bucket.clear();
  }
  for (auto& bucket : by_binary_op_) {
    bucket.clear();
  }
  for (auto& bucket : by_unary_op_) {
    bucket.clear();
  }
  all_indices_.clear();
  all_indices_.reserve(rules_.size());
  const uint64_t bin_bit = TypeBit(TT::kBinaryExp);
  const uint64_t un_bit = TypeBit(TT::kUnaryExp);
  for (size_t i = 0; i < rules_.size(); ++i) {
    all_indices_.push_back(i);
    const uint64_t tmask = rules_[i].RootTypeMask();
    const bool matches_any_type = tmask == 0 && !rules_[i].RootType();
    if (matches_any_type) {
      for (auto& bucket : by_type_) {
        bucket.push_back(i);
      }
    } else if (tmask != 0) {
      for (size_t b = 0; b < kTypeBuckets; ++b) {
        if ((tmask & (uint64_t{1} << b)) != 0) {
          by_type_[b].push_back(i);
        }
      }
    }
    if (matches_any_type || (tmask & bin_bit) != 0) {
      const uint32_t omask = rules_[i].RootBinaryOpMask();
      for (size_t b = 0; b < kBinaryOpBuckets; ++b) {
        if (omask == 0 || (omask & (uint32_t{1} << b)) != 0) {
          by_binary_op_[b].push_back(i);
        }
      }
    }
    if (matches_any_type || (tmask & un_bit) != 0) {
      const uint32_t omask = rules_[i].RootUnaryOpMask();
      for (size_t b = 0; b < kUnaryOpBuckets; ++b) {
        if (omask == 0 || (omask & (uint32_t{1} << b)) != 0) {
          by_unary_op_[b].push_back(i);
        }
      }
    }
  }
}

const std::vector<size_t>& ExpressionRuleSet::CandidateIndices(
    TypeTag type) const noexcept {
  const auto idx = static_cast<size_t>(type);
  return idx < kTypeBuckets ? by_type_[idx] : all_indices_;
}

const std::vector<size_t>& ExpressionRuleSet::CandidateIndices(
    const Expression& expression) const noexcept {
  if (!expression) {
    return all_indices_;
  }
  const TT type = expression->Type();
  if (type == TT::kBinaryExp) {
    const auto op = static_cast<size_t>(AsBin(expression).Op());
    if (op < kBinaryOpBuckets) {
      return by_binary_op_[op];
    }
  } else if (type == TT::kUnaryExp) {
    const auto op = static_cast<size_t>(AsUn(expression).Op());
    if (op < kUnaryOpBuckets) {
      return by_unary_op_[op];
    }
  }
  return CandidateIndices(type);
}

ExpressionRuleSet ExpressionRuleSet::FilterValueContext() const {
  ExpressionRuleSet out;
  for (const ExpressionRule& r : rules_) {
    if (!r.predicate_only()) {
      out.rules_.push_back(r);
    }
  }
  out.RebuildIndex();
  return out;
}

const ExpressionRuleSet& ExpressionRuleSet::DefaultValueContext() {
  static const ExpressionRuleSet rules = Default().FilterValueContext();
  return rules;
}

ExpressionRuleSet& ExpressionRuleSet::Add(ExpressionRule rule) {
  Remove(rule.Name());
  rules_.push_back(std::move(rule));
  RebuildIndex();
  return *this;
}
bool ExpressionRuleSet::Remove(SV name) {
  const auto old = rules_.size();
  std::erase_if(rules_,
                [&](const ExpressionRule& r) { return r.Name() == name; });
  if (rules_.size() != old) {
    RebuildIndex();
    return true;
  }
  return false;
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

bool SafeDup(const E& e) { return SafeToReduceEvaluationCount(e); }

// Several built-ins default to ScalarResultKind::kVarChar in the registry (or
// are polymorphic) even though they can produce DOUBLE/NaN, ARRAY, or STRUCT.
bool FunctionMayReturnDoubleDespiteStaticType(ScalarFunctionId id) {
  using enum ScalarFunctionId;
  switch (id) {
    case kUnknown:
    case kError:
    case kArrayConcat:
    case kArrayElementOffset:
    case kArrayElementOrdinal:
    case kArrayElementSafeOffset:
    case kArrayElementSafeOrdinal:
    case kArrayFirst:
    case kArrayLast:
    case kArrayReverse:
    case kArraySlice:
    case kCosineDistance:
    case kElement:
    case kEuclideanDistance:
    case kGetField:
    case kIeeeDivide:
    case kInternalGetExtension:
    case kInternalGetFieldSafe:
    case kInternalPipeConcat:
    case kInternalProtoNew:
    case kInternalProtoSet:
    case kInternalRowStruct:
    case kInternalStructJson:
    case kInternalStructSet:
    case kInternalValueTableProto:
    case kInternalValueTableProtoExisting:
    case kInternalValueTableValue:
    case kOffset:
    case kOrdinal:
    case kProtoEnumGuard:
    case kProtoFieldGuard:
    case kProtoRepeatedGuard:
    case kSafeDivide:
      return true;
    default:
      return false;
  }
}

bool SideCanBeDouble(const E& side, const Schema& schema) {  // NOLINT
  if (!side || HasParam(side)) {
    return true;
  }
  switch (side->Type()) {
    case TT::kConstantValue: {
      const Value& v = CVal(side);
      return !v.IsNull() && (v.type == VT::kDouble || v.type == VT::kArray ||
                             v.type == VT::kStruct);
    }
    case TT::kColumnValue: {
      const Column* c = FindUniqueCol(schema, AsCol(side).GetColumnName());
      return c == nullptr ||
             (c->Type() != VT::kInt64 && c->Type() != VT::kDate &&
              c->Type() != VT::kTimestamp && c->Type() != VT::kDatetime &&
              c->Type() != VT::kTime && c->Type() != VT::kInterval &&
              c->Type() != VT::kNumeric && c->Type() != VT::kVarChar &&
              c->Type() != VT::kBytes);
    }
    case TT::kQueryExp:
    case TT::kLambdaExp:
    case TT::kWindowFunctionExp:
    case TT::kArrayExp:
      return true;
    case TT::kFunctionCallExp:
      if (FunctionMayReturnDoubleDespiteStaticType(AsFn(side).FuncId())) {
        return true;
      }
      break;
    case TT::kBinaryExp:
      if (AsBin(side).Op() == BO::kDivide &&
          ResType(side, schema) != TT::kNumeric) {
        return true;
      }
      break;
    default:
      break;
  }
  const TT t = ResType(side, schema);
  if (t != TT::kBigInt && t != TT::kInteger && t != TT::kNumeric &&
      t != TT::kDate && t != TT::kTimestamp && t != TT::kDatetime &&
      t != TT::kTime && t != TT::kInterval && t != TT::kVarChar &&
      t != TT::kBytes) {
    return true;
  }
  return AnyKid(side,
                [&](const E& ch) { return ch && SideCanBeDouble(ch, schema); });
}
E TypedNullCast(TT tag, E expr) {
  const char* name = (tag == TT::kBigInt || tag == TT::kInteger) ? "INT64"
                     : tag == TT::kDouble                        ? "FLOAT64"
                     : tag == TT::kNumeric                       ? "NUMERIC"
                     : tag == TT::kDate                          ? "DATE"
                     : tag == TT::kTimestamp                     ? "TIMESTAMP"
                     : tag == TT::kDatetime                      ? "DATETIME"
                     : tag == TT::kTime                          ? "TIME"
                     : tag == TT::kInterval                      ? "INTERVAL"
                     : tag == TT::kVarChar                       ? "VARCHAR"
                     : tag == TT::kBytes                         ? "BYTES"
                                                                 : nullptr;
  return name != nullptr ? CastExp(std::move(expr), name) : E{};
}
E FoldedConstant(const E& expr, const Value& value) {
  if (value.IsNull() && expr) {
    const TT t = ActType(expr);
    if (t == TT::kArray) {
      return {};
    }
    if (E typed = TypedNullCast(t, Lit())) {
      return typed;
    }
  }
  if (value.type == VT::kInterval) {
    if (auto text = value.AsInterval().TryToString(); text.HasValue()) {
      if (auto parsed = IntervalValue::TryParse(text.Value());
          parsed.HasValue() && parsed.Value() == value.AsInterval()) {
        return IvExp(0, "", text.MoveValue());
      }
    }
  }
  return Lit(value);
}

bool IsPlainStr(const E& input) {
  if (!input) {
    return false;
  }
  if (HasType(input, TT::kConstantValue)) {
    return !HasParam(input) &&
           (CVal(input).IsNull() ||
            (CVal(input).type == VT::kVarChar && !CVal(input).IsJson()));
  }
  const Schema* s = NEmpS();
  const auto r = s != nullptr ? ResolveSBType(input, *s) : OSB{};
  return r && r->type == VT::kVarChar && !r->is_json;
}

bool HasCaseInsensitiveCollation(const E& e) {
  if (!e) {
    return false;
  }
  if (IsConst(e) && CVal(e).IsCaseInsensitive()) {
    return true;
  }
  if (const Schema* s = ActS(); s != nullptr) {
    if (CollationOfExpression(e, *s) == Collation::kCaseInsensitive ||
        ImplicitSchemaCollation(e.get(), *s) == Collation::kCaseInsensitive) {
      return true;
    }
    if (const auto sb = ResolveSBType(e, *s);
        sb && sb->collation == Collation::kCaseInsensitive) {
      return true;
    }
    return false;
  }
  return CollationOfExpression(e) == Collation::kCaseInsensitive;
}

bool IsConstOrIv(const E& a) {
  return HasType(a, TT::kConstantValue) || HasType(a, TT::kIntervalExp);
}
template <typename Fn>
bool CaseAllBranches(const CaseExpression& c, Fn&& pred) {
  return AllOf(c.when_clauses_,
               [&](const auto& w) { return pred(w.second); }) &&
         (!c.else_clause_ || pred(c.else_clause_));
}
template <typename Fn>
E CaseMapBranches(const CaseExpression& c, Fn&& wrap) {
  std::vector<std::pair<E, E>> w;
  w.reserve(c.when_clauses_.size());
  for (const auto& [cond, res] : c.when_clauses_) {
    w.emplace_back(cond, wrap(res));
  }
  return CaseExp(std::move(w), wrap(c.else_clause_ ? c.else_clause_ : Lit()));
}
bool CaseMatchesElse(const CaseExpression& c) {
  return c.else_clause_ && AllOf(c.when_clauses_, [&](const auto& w) {
           const bool cm = HasType(w.second, TT::kConstantValue) &&
                           HasType(c.else_clause_, TT::kConstantValue) &&
                           (CVal(w.second).IsUnsigned() !=
                                CVal(c.else_clause_).IsUnsigned() ||
                            CVal(w.second).IsInterval() !=
                                CVal(c.else_clause_).IsInterval());
           return !cm && Same(w.second, c.else_clause_) && NoThrow(w.first) &&
                  SafeDup(w.first);
         });
}

E R_FoldClosed(const E& expr) {
  if (HasParam(expr)) {
    return {};
  }
  SOV folded = Eval0(expr);
  return folded.HasValue() ? FoldedConstant(expr, folded.MoveValue()) : E{};
}
E R_FoldIn(const E& e) {
  return (!HasParam(e) && AllKids(e, IsConst)) ? FoldLit(e) : E{};
}
E R_FoldFn(const E& e) {
  const auto& fn = AsFn(e);
  if (GetFunctionVolatility(fn.FuncName()) != Volatility::kImmutable) {
    return {};
  }
  const bool vc =
      fn.FuncName() == "__cast_vector" || fn.FuncName() == "__safe_cast_vector";
  const bool ok = AllKids(e, [&](const E& a) {
    return IsConstOrIv(a) || (vc && HasType(a, TT::kArrayExp) &&
                              AllOf(AsArr(a).Elements(), IsConst));
  });
  return ok ? R_FoldClosed(e) : E{};
}
E R_SingIn(const E& e) {
  const auto& in = AsIn(e);
  const auto nsc = [](const E& op) {
    return IsConst(op) && CVal(op).type != VT::kVarChar;
  };
  return (in.list_.size() == 1 && !IsNullC(in.list_.front()) &&
          (nsc(in.child_) || nsc(in.list_.front())))
             ? Bin(in.child_, BO::kEquals, in.list_.front())
             : E{};
}
E R_BoolId(const E& expr, const EB& b) {
  const BO op = AsBin(expr).Op();
  if (op != BO::kAnd && op != BO::kOr) {
    return {};
  }
  const bool absorb = op == BO::kOr;
  const E& l = BL(b);
  const E& r = BR(b);
  bool lv = false, rv = false;
  if (ConstantBool(l, &lv)) {
    return lv == absorb ? Lit(Value(absorb)) : (NonBool(r) ? E{} : r);
  }
  if (ConstantBool(r, &rv)) {
    return rv != absorb                  ? (NonBool(l) ? E{} : l)
           : (!NonBool(l) && NoThrow(l)) ? Lit(Value(absorb))
                                         : E{};
  }
  return {};
}

bool AllBranchesNumOrNull(const E& node, const Schema& ts) {  // NOLINT
  if (!node) {
    return true;
  }
  const auto rec = [&](const E& x) { return AllBranchesNumOrNull(x, ts); };
  if (HasType(node, TT::kCaseExp) ||
      (HasType(node, TT::kFunctionCallExp) &&
       WordIn(" coalesce ifnull greatest least iferror nullif nulliferror if ",
              AsFn(node).FuncName()))) {
    return !AnyWrapperBranch(node, [&](const E& s) { return !rec(s); });
  }
  return HasType(node, TT::kBinaryExp) && IsArithOrShift(AsBin(node).Op())
             ? (rec(AsBin(node).Left()) && rec(AsBin(node).Right()))
         : (HasType(node, TT::kUnaryExp) &&
            (AsUn(node).Op() == UO::kMinus ||
             AsUn(node).Op() == UO::kBitwiseNot))
             ? rec(AsUn(node).Child())
             : ([&] {
                 const TT t = ResType(node, ts);
                 return t == TT::kBigInt || t == TT::kInteger ||
                        t == TT::kDouble || t == TT::kNumeric ||
                        (t == TT::kInvalid && IsNullC(node));
               }());
}

// Lean proof: lean/TinylambOpt/Optimizer/ScalarOverflowAndCoreAlgebra.lean
E R_SimpCase(const E& expr) {
  const auto& src = AsCase(expr);
  std::vector<std::pair<E, E>> clauses;
  clauses.reserve(src.when_clauses_.size());
  E otherwise = src.else_clause_;
  bool changed = false;
  for (const auto& [cond, res] : src.when_clauses_) {
    if (!IsConst(cond)) {
      clauses.emplace_back(cond, res);
      continue;
    }
    changed = true;
    if (!CVal(cond).IsNull() && CVal(cond).Truthy()) {
      otherwise = res;
      break;
    }
  }
  if (!changed) {
    return {};
  }
  const Schema& ts = CurS();
  const TT ot = ResType(expr, ts);
  E simp = clauses.empty() ? (otherwise ? otherwise : Lit())
                           : CaseExp(std::move(clauses), std::move(otherwise));
  const TT st = ResType(simp, ts);
  const bool null_c = IsNullC(simp);
  if ((ot == TT::kDouble || ot == TT::kNumeric) && st != ot) {
    return ((st == TT::kBigInt || st == TT::kInteger || null_c ||
             (ot == TT::kDouble && st == TT::kNumeric)) &&
            AllBranchesNumOrNull(simp, ts))
               ? CastExp(std::move(simp),
                         ot == TT::kDouble ? "FLOAT64" : "NUMERIC")
               : E{};
  }
  const auto same_int = [](TT a, TT b) {
    return (a == TT::kBigInt || a == TT::kInteger) &&
           (b == TT::kBigInt || b == TT::kInteger);
  };
  if ((ot != TT::kDouble && st == TT::kDouble) ||
      (ot != TT::kNumeric && st == TT::kNumeric) ||
      (ot == TT::kInvalid && st != TT::kInvalid) ||
      (ot != TT::kInvalid && st == TT::kInvalid && !null_c) ||
      (ot != TT::kInvalid && !null_c && st != ot && !same_int(ot, st))) {
    return {};
  }
  return (null_c && ot != TT::kInvalid)
             ? ((ot == TT::kBigInt || ot == TT::kInteger ||
                 ot == TT::kVarChar || ot == TT::kDate ||
                 ot == TT::kTimestamp || ot == TT::kDatetime ||
                 ot == TT::kTime || ot == TT::kInterval)
                    ? TypedNullCast(ot, std::move(simp))
                    : E{})
             : simp;
}

E R_NotCmp(const EB& b) {
  const auto& bin = AsBin(b.at("binary"));
  const BO op = bin.Op();
  if (!IsComparison(op)) {
    return {};
  }
  const Schema* s = ActS();
  if (op != BO::kEquals && op != BO::kNotEquals &&
      (s == nullptr || SideCanBeDouble(bin.Left(), *s) ||
       SideCanBeDouble(bin.Right(), *s) ||
       ResType(bin.Left(), *s) == TT::kArray ||
       ResType(bin.Right(), *s) == TT::kArray)) {
    return {};
  }
  return Bin(BL(b), NegateComparison(op), BR(b));
}
E R_MulNeg1(const EB& b) {
  const auto [m1, o] = MatchPair(BL(b), BR(b), [](const E& a, const E& x) {
    int64_t v = 0;
    return AsI64C(a, &v) && v == -1 && !IsConst(x) && IsNum(x) &&
           !MayUnsigned(x);
  });
  return m1 != nullptr ? Un(*o, UO::kMinus) : E{};
}
E R_DblNeg(const EB& b) {
  const E& c = b.at("child");
  return (!NonNum(c) && IsDbl(c)) ? c : E{};
}
E R_DedupeIn(const E& e) {
  const auto& in = AsIn(e);
  VE items;
  items.reserve(in.list_.size());
  bool changed = false;
  for (const E& item : in.list_) {
    if (SafeDup(item) &&
        AnyOf(items, [&](const E& k) { return Same(k, item); })) {
      changed = true;
    } else {
      items.push_back(item);
    }
  }
  return changed ? InExp(in.child_, std::move(items)) : E{};
}
E R_UnifCase(const E& e) {
  return CaseMatchesElse(AsCase(e)) ? AsCase(e).else_clause_ : E{};
}
E LikeToCmp(const E& l, const E& pat_exp, BO target_op) {
  if (!l || !HasType(pat_exp, TT::kConstantValue) || HasParam(pat_exp) ||
      !IsPlainStr(l)) {
    return {};
  }
  const Value& p = CVal(pat_exp);
  return (!p.IsNull() && p.type == VT::kVarChar && !p.IsJson() &&
          !HasLikeWildcard(p.value.varchar_value) &&
          !HasLikeEscape(p.value.varchar_value))
             ? Bin(l, target_op, pat_exp)
             : E{};
}
E R_NotInNull(const EB& b) {
  const auto& in = AsIn(b.at("in"));
  VE nn;
  nn.reserve(in.list_.size());
  for (const E& item : in.list_) {
    if (!IsNullC(item)) {
      nn.push_back(item);
    }
  }
  return nn.size() == in.list_.size() ? E{}
         : nn.empty()
             ? (NoThrow(in.child_) ? Lit() : E{})
             : CaseExp({{nn.size() == 1 ? Bin(in.child_, BO::kEquals, nn[0])
                                        : InExp(in.child_, std::move(nn)),
                         Lit(Value(false))}},
                       Lit());
}
E R_BoolEq(const E& e, const EB& b) {
  const E& l = BL(b);
  const E& r = BR(b);
  if (AsBin(e).Op() != BO::kEquals || !IsConst(r) ||
      !HasType(l, TT::kUnaryExp)) {
    return {};
  }
  const Value& v = CVal(r);
  const UO op = AsUn(l).Op();
  if (v.IsNull() || v.type != VT::kInt64 ||
      (v.value.int_value != 0 && v.value.int_value != 1) || !IsBoolUnary(op) ||
      op == UO::kNot) {
    return {};
  }
  return v.value.int_value == 1
             ? l
             : Un(AsUn(l).Child(), op == UO::kIsTrue      ? UO::kIsNotTrue
                                   : op == UO::kIsNotTrue ? UO::kIsTrue
                                   : op == UO::kIsFalse   ? UO::kIsNotFalse
                                                          : UO::kIsFalse);
}

E SimpNullif(const E& expr, const E& a, const E& b, bool to_case) {
  if (IsConst(a) && IsConst(b)) {
    if (CVal(a).IsNull()) {
      return FoldedConstant(expr, Value());
    }
    if (CVal(b).IsNull()) {
      return a;
    }
    SOV eq = TryEvaluateBinary(BO::kEquals, CVal(a), CVal(b));
    return eq.HasValue()
               ? (eq.Value().Truthy() ? FoldedConstant(expr, Value()) : a)
               : E{};
  }
  return Same(a, b)   ? ((NotDbl(a) && NoThrow(a) && SafeDup(a)) ? Lit() : E{})
         : IsNullC(a) ? (IsConst(b) ? Lit() : E{})
         : IsNullC(b) ? a
         : (to_case && SafeDup(a))
             ? CaseExp({{Bin(a, BO::kEquals, b), Lit()}}, a)
             : E{};
}
E R_CoalNullif(const E& e) {
  const auto& fn = AsFn(e);
  if (IdEq(fn.FuncName(), "coalesce")) {
    if (fn.Args().empty()) {
      return {};
    }
    VE args;
    for (const E& a : fn.Args()) {
      if (!IsNullC(a) || a->ResultType(Schema{}).IsValid()) {
        args.push_back(a);
      }
    }
    return args.size() <= 1 ? (args.empty() ? Lit() : args[0])
           : args.size() != fn.Args().size()
               ? FnExp("coalesce", std::move(args))
               : E{};
  }
  return (IdEq(fn.FuncName(), "nullif") && fn.Args().size() == 2)
             ? SimpNullif(e, fn.Args()[0], fn.Args()[1], false)
             : E{};
}
E R_JsonPath(const E& e) {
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
    const E& a = fn.Args()[i];
    return (HasType(a, TT::kConstantValue) && !CVal(a).IsNull() &&
            CVal(a).type == VT::kVarChar)
               ? &CVal(a)
               : nullptr;
  };
  const Value* jv = str_arg(0);
  const Value* pv = fn.Args().size() == 2 ? str_arg(1) : nullptr;
  if (jv == nullptr || (fn.Args().size() == 2 && pv == nullptr)) {
    return {};
  }
  SOV res = EvaluateJsonFunctionCall(
      fn.FuncName(), jv->value.varchar_value,
      pv != nullptr ? SV(pv->value.varchar_value) : "$", jv->IsJson());
  return res.HasValue() ? Lit(res.MoveValue()) : E{};
}
E R_JsonFam(const E& e) {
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
  SOV f = json_doc::family::Evaluate(fn.FuncName(), args);
  return f.HasValue() ? Lit(f.MoveValue()) : E{};
}
E FlattenFn(const FunctionCallExpression& fn, size_t min_n) {
  if (fn.Args().size() < min_n) {
    return {};
  }
  bool changed = false;
  VE args;
  for (const E& a : fn.Args()) {
    if (HasType(a, TT::kFunctionCallExp) &&
        AsFn(a).FuncName() == fn.FuncName() && !AsFn(a).Args().empty()) {
      const auto& in = AsFn(a).Args();
      args.insert(args.end(), in.begin(), in.end());
      changed = true;
    } else {
      args.push_back(a);
    }
  }
  return (changed && args.size() >= 2) ? FnExp(fn.FuncName(), std::move(args))
                                       : E{};
}
// Moving a predicate across a short circuit can also skip its BOOL check.
bool SafeBooleanOperand(const E& e) { return !NonBool(e) && NoThrow(e); }

E R_FactorAnd(const E& expr) {
  const auto& bin = AsBin(expr);
  const VE left = SplitConjuncts(bin.Left());
  const VE right = SplitConjuncts(bin.Right());
  if (left.empty() || right.empty()) {
    return {};
  }
  VE common, l_rest, r_rest;
  std::vector<bool> used_r(right.size(), false);
  bool l_throw = false;
  for (const E& l : left) {
    bool found = false;
    if (!l_throw && SafeDup(l)) {
      bool r_throw = false;
      for (size_t ri = 0; ri < right.size(); ++ri) {
        if (!r_throw && !used_r[ri] && Same(l, right[ri])) {
          used_r[ri] = true;
          common.push_back(l);
          found = true;
          break;
        }
        r_throw |= !SafeBooleanOperand(right[ri]);
      }
    }
    if (!found) {
      l_rest.push_back(l);
    }
    l_throw |= !SafeBooleanOperand(l);
  }
  if (common.empty()) {
    return {};
  }
  for (size_t ri = 0; ri < right.size(); ++ri) {
    if (!used_r[ri]) {
      r_rest.push_back(right[ri]);
    }
  }
  if (l_rest.empty() || r_rest.empty()) {
    return (AllOf(l_rest.empty() ? r_rest : l_rest, SafeBooleanOperand) &&
            (common.size() != 1 || !NonBool(common[0])))
               ? CombineConjuncts(common)
               : E{};
  }
  return Bin(CombineConjuncts(common), BO::kAnd,
             Bin(CombineConjuncts(l_rest), BO::kOr, CombineConjuncts(r_rest)));
}
E MergeArrays(const VE& arrays) {
  std::string et;
  VE merged;
  for (const E& el : arrays) {
    if (!HasType(el, TT::kArrayExp)) {
      return {};
    }
    const auto& arr = AsArr(el);
    if (!arr.ElementSqlType().empty()) {
      if (!et.empty() && et != arr.ElementSqlType()) {
        return {};
      }
      et = arr.ElementSqlType();
    }
    merged.insert(merged.end(), arr.Elements().begin(), arr.Elements().end());
  }
  return ArrExp(std::move(merged), et);
}
E R_ArrFlat(const E& expr) {
  const auto& fn = AsFn(expr);
  if (IdEq(fn.FuncName(), "array_flatten") && fn.Args().size() == 1 &&
      HasType(fn.Args()[0], TT::kArrayExp)) {
    const auto& outer = AsArr(fn.Args()[0]);
    return outer.Elements().empty() ? ArrExp({}, outer.ElementSqlType())
                                    : MergeArrays(outer.Elements());
  }
  if (!IdEq(fn.FuncName(), "array_concat") || fn.Args().empty()) {
    return {};
  }
  bool changed = false;
  VE flat;
  for (const E& arg : fn.Args()) {
    if (HasType(arg, TT::kFunctionCallExp) &&
        IdEq(AsFn(arg).FuncName(), "array_concat")) {
      const auto& in = AsFn(arg).Args();
      flat.insert(flat.end(), in.begin(), in.end());
      changed = true;
    } else {
      flat.push_back(arg);
    }
  }
  if (E m = MergeArrays(flat)) {
    return m;
  }
  const auto is_arr = [](const E& a) { return HasType(a, TT::kArrayExp); };
  if (flat.size() >= 2 && !AllOf(flat, is_arr)) {
    VE ne;
    for (const E& a : flat) {
      if (!is_arr(a) || !AsArr(a).Elements().empty()) {
        ne.push_back(a);
      }
    }
    if (ne.size() != flat.size()) {
      if (ne.size() != 1) {
        return ne.empty() ? ArrExp({}) : FnExp("array_concat", std::move(ne));
      }
      const Schema* s = ActS();
      const auto r = s != nullptr ? ResolveSBType(ne[0], *s) : OSB{};
      if (is_arr(ne[0]) || (r && r->type == VT::kArray)) {
        return ne[0];
      }
    }
  }
  return changed ? FnExp("array_concat", std::move(flat)) : E{};
}
bool MatchOrTerm(const E& d, E* tgt, VE* items) {
  if (IsBinOp(d, BO::kEquals)) {
    const auto [t, v] = MatchPair(
        AsBin(d).Left(), AsBin(d).Right(),
        [](const E& a, const E& c) { return !IsConst(a) && IsConst(c); });
    if (t != nullptr && SafeDup(*t)) {
      *tgt = *t;
      *items = {*v};
      return true;
    }
    return false;
  }
  if (HasType(d, TT::kInExp) && !IsConst(AsIn(d).child_) &&
      !AsIn(d).list_.empty() && AllOf(AsIn(d).list_, IsConst) &&
      SafeDup(AsIn(d).child_)) {
    *tgt = AsIn(d).child_;
    *items = AsIn(d).list_;
    return true;
  }
  return false;
}
E R_OrToIn(const E& expr) {
  const VE disj = SplitDisjuncts(expr);
  if (disj.size() < 2) {
    return {};
  }
  std::vector<bool> consumed(disj.size(), false);
  VE kept;
  bool changed = false;
  for (size_t i = 0; i < disj.size(); ++i) {
    if (consumed[i]) {
      continue;
    }
    E tgt, t2;
    VE items, more;
    if (!MatchOrTerm(disj[i], &tgt, &items)) {
      kept.push_back(disj[i]);
      continue;
    }
    size_t merged_count = 1;
    for (size_t j = i + 1; j < disj.size(); ++j) {
      if (consumed[j]) {
        continue;
      }
      if (MatchOrTerm(disj[j], &t2, &more) && Same(tgt, t2)) {
        consumed[j] = true;
        ++merged_count;
        for (const E& it : more) {
          if (!AnyOf(items, [&](const E& k) { return Same(k, it); })) {
            items.push_back(it);
          }
        }
        continue;
      }
      // Only skip across non-matching disjuncts that cannot throw or have
      // volatile side effects, preserving SQL short-circuit error order.
      if (!ExpressionCannotThrowForPlanner(disj[j]) ||
          !SafeToReduceEvaluationCount(disj[j])) {
        break;
      }
    }
    changed |= merged_count > 1;
    kept.push_back(merged_count == 1  ? disj[i]
                   : items.size() > 1 ? InExp(tgt, items)
                                      : Bin(tgt, BO::kEquals, items[0]));
  }
  return changed ? CombineDisjuncts(kept) : E{};
}
E R_PruneInWithCompare(const E& expr) {
  const Schema* schema = NEmpS();
  if (schema == nullptr) {
    return {};
  }
  const VE conjs = SplitConjuncts(expr);
  if (conjs.size() < 2) {
    return {};
  }
  // Strictly fail-closed: only prune when the target and every literal share
  // an exact, non-coercing domain (signed INT64, DATE, or plain byte-ordered
  // VARCHAR). Rejects DOUBLE (2^53 rounding, NaN, -0.0), mixed INT64/DOUBLE,
  // DATE vs VARCHAR, JSON, INTERVAL, and und:ci.
  const auto resolve_prune_domain = [&](const E& target) -> OSB {
    if (!target || IsConst(target) || !SafeDup(target)) {
      return std::nullopt;
    }
    const OSB sb = ResolveSBType(target, *schema);
    if (!sb || sb->is_unsigned || sb->is_json) {
      return std::nullopt;
    }
    if (sb->type == VT::kInt64 || sb->type == VT::kDate ||
        sb->type == VT::kTimestamp || sb->type == VT::kDatetime ||
        sb->type == VT::kTime) {
      return sb;
    }
    if (sb->type == VT::kVarChar &&
        sb->collation != Collation::kCaseInsensitive &&
        !HasCaseInsensitiveCollation(target)) {
      return sb;
    }
    return std::nullopt;
  };
  const auto is_plain_domain_lit = [](const E& lit, const SB& dom) -> bool {
    if (!IsConst(lit)) {
      return false;
    }
    const Value& v = CVal(lit);
    if (v.IsNull() || v.type != dom.type || v.IsUnsigned() || v.IsJson() ||
        v.IsCaseInsensitive()) {
      return false;
    }
    if (dom.type == VT::kVarChar) {
      const Collation vc = CollationOf(v);
      if (vc != Collation::kNone && vc != dom.collation) {
        return false;
      }
    }
    return true;
  };
  const auto eval_cmp = [](const Value& lhs, BO op,
                           const Value& rhs) -> std::optional<bool> {
    const SOV r = TryEvaluateBinary(op, lhs, rhs);
    if (!r.HasValue() || r.Value().IsNull()) {
      return std::nullopt;
    }
    return r.Value().Truthy();
  };
  struct CmpConstraint {
    size_t conj_idx;
    E target;
    BO op;
    Value bound;
  };
  std::vector<CmpConstraint> cmps;
  for (size_t i = 0; i < conjs.size(); ++i) {
    if (!HasType(conjs[i], TT::kBinaryExp)) continue;
    const auto& bin = AsBin(conjs[i]);
    BO op = bin.Op();
    if (op != BO::kNotEquals && op != BO::kLessThan &&
        op != BO::kLessThanEquals && op != BO::kGreaterThan &&
        op != BO::kGreaterThanEquals) {
      continue;
    }
    const E* tgt = nullptr;
    const E* lit = nullptr;
    if (!IsConst(bin.Left()) && IsConst(bin.Right())) {
      tgt = &bin.Left();
      lit = &bin.Right();
    } else if (IsConst(bin.Left()) && !IsConst(bin.Right())) {
      tgt = &bin.Right();
      lit = &bin.Left();
      op = FlipComparison(op);
    } else {
      continue;
    }
    const OSB dom = resolve_prune_domain(*tgt);
    if (!dom || !is_plain_domain_lit(*lit, *dom)) {
      continue;
    }
    cmps.push_back({i, *tgt, op, CVal(*lit)});
  }
  const auto plain_const_in_domain = [&](const E& e) -> OSB {
    if (!HasType(e, TT::kInExp)) {
      return std::nullopt;
    }
    const auto& in_exp = AsIn(e);
    if (in_exp.list_.empty()) {
      return std::nullopt;
    }
    const OSB dom = resolve_prune_domain(in_exp.child_);
    if (!dom || !AllOf(in_exp.list_, [&](const E& item) {
          return is_plain_domain_lit(item, *dom);
        })) {
      return std::nullopt;
    }
    return dom;
  };
  auto span_is_safe = [&](size_t a, size_t b) -> bool {
    const size_t lo = std::min(a, b);
    const size_t hi = std::max(a, b);
    for (size_t k = lo; k <= hi; ++k) {
      if (!SafeBooleanOperand(conjs[k]) ||
          !SafeToReduceEvaluationCount(conjs[k])) {
        return false;
      }
    }
    return true;
  };
  VE out = conjs;
  std::vector<bool> drop(conjs.size(), false);
  bool changed = false;
  for (size_t i = 0; i < conjs.size(); ++i) {
    if (drop[i]) continue;
    const OSB dom_i = plain_const_in_domain(out[i]);
    if (!dom_i) continue;
    const E child_i = AsIn(out[i]).child_;
    VE cur = AsIn(out[i]).list_;
    bool merged_any = false;
    for (size_t j = i + 1; j < conjs.size(); ++j) {
      if (drop[j]) continue;
      const OSB dom_j = plain_const_in_domain(out[j]);
      if (!dom_j || dom_j->type != dom_i->type) continue;
      const auto& in_j = AsIn(out[j]);
      if (!Same(child_i, in_j.child_) || !span_is_safe(i, j)) continue;
      VE inter;
      bool cmp_ok = true;
      for (const E& item : cur) {
        const Value& iv = CVal(item);
        bool in_other = false;
        for (const E& o : in_j.list_) {
          const auto eq = eval_cmp(iv, BO::kEquals, CVal(o));
          if (!eq.has_value()) {
            cmp_ok = false;
            break;
          }
          if (*eq) {
            in_other = true;
            break;
          }
        }
        if (!cmp_ok) {
          break;
        }
        if (in_other) {
          inter.push_back(item);
        }
      }
      if (cmp_ok && !inter.empty()) {
        cur = std::move(inter);
        drop[j] = true;
        merged_any = true;
      }
    }
    if (merged_any) {
      out[i] = cur.size() == 1 ? Bin(child_i, BO::kEquals, cur[0])
                               : InExp(child_i, std::move(cur));
      changed = true;
    }
  }
  if (!cmps.empty()) {
    for (size_t i = 0; i < conjs.size(); ++i) {
      if (drop[i] || !plain_const_in_domain(out[i])) continue;
      const E child_i = AsIn(out[i]).child_;
      const VE list_i = AsIn(out[i]).list_;
      if (list_i.size() < 2) continue;
      VE kept;
      kept.reserve(list_i.size());
      for (const E& item : list_i) {
        const Value& iv = CVal(item);
        bool ok = true;
        for (const CmpConstraint& cc : cmps) {
          if (!Same(child_i, cc.target) || iv.type != cc.bound.type) continue;
          if (span_is_safe(i, cc.conj_idx)) {
            const auto sat = eval_cmp(iv, cc.op, cc.bound);
            if (sat.has_value() && !*sat) {
              ok = false;
              break;
            }
          }
        }
        if (ok) {
          kept.push_back(item);
        }
      }
      if (!kept.empty() && kept.size() < list_i.size()) {
        out[i] = kept.size() == 1 ? Bin(child_i, BO::kEquals, kept[0])
                                  : InExp(child_i, std::move(kept));
        changed = true;
      }
    }
  }
  if (!changed) {
    return {};
  }
  VE final_conjs;
  final_conjs.reserve(out.size());
  for (size_t i = 0; i < out.size(); ++i) {
    if (!drop[i]) {
      final_conjs.push_back(std::move(out[i]));
    }
  }
  return CombineConjuncts(final_conjs);
}
E ToIvExpr(StatusOr<IntervalValue> iv) {
  StatusOr<std::string> t = iv.HasValue()
                                ? iv.Value().TryToString()
                                : StatusOr<std::string>(iv.GetStatus());
  return t.HasValue() ? IvExp(0, "", t.MoveValue()) : E{};
}
E R_IvNorm(const E& expr) {
  if (HasType(expr, TT::kFunctionCallExp)) {
    const auto& fn = AsFn(expr);
    if (fn.Args().size() != 1 || !HasType(fn.Args()[0], TT::kIntervalExp)) {
      return {};
    }
    const auto& iv = AsIv(fn.Args()[0]).GetIntervalValue();
    const auto& nm = fn.FuncName();
    return nm == "justify_hours"      ? ToIvExpr(iv.TryJustifyHours())
           : nm == "justify_days"     ? ToIvExpr(iv.TryJustifyDays())
           : nm == "justify_interval" ? ToIvExpr(iv.TryJustifyInterval())
                                      : E{};
  }
  if (!HasType(expr, TT::kBinaryExp)) {
    return {};
  }
  const auto& bin = AsBin(expr);
  const E& l = bin.Left();
  const E& r = bin.Right();
  int64_t k = 0;
  if (bin.Op() == BO::kMultiply) {
    const E* iv_e = MatchPair(l, r, [&](const E& a, const E& b) {
                      return HasType(a, TT::kIntervalExp) && AsI64C(b, &k);
                    }).first;
    if (iv_e == nullptr) {
      return {};
    }
    const auto& iv = AsIv(*iv_e);
    int64_t sc = 0;
    return !iv.RawAmount().empty()
               ? ToIvExpr(iv.GetIntervalValue().TryMultiply(k))
           : __builtin_mul_overflow(iv.Amount(), k, &sc)
               ? E{}
               : ToIvExpr(
                     IntervalValue::TryParse(std::to_string(sc), iv.Unit()));
  }
  const bool add = bin.Op() == BO::kAdd;
  if ((!add && bin.Op() != BO::kSubtract) || !HasType(l, TT::kIntervalExp) ||
      !HasType(r, TT::kIntervalExp)) {
    return {};
  }
  const auto& li = AsIv(l);
  const auto& ri = AsIv(r);
  if (li.RawAmount().empty() && ri.RawAmount().empty() &&
      li.Unit() == ri.Unit()) {
    int64_t folded = 0;
    const std::string lu = AsciiToLower(li.Unit());
    if ((add ? __builtin_add_overflow(li.Amount(), ri.Amount(), &folded)
             : __builtin_sub_overflow(li.Amount(), ri.Amount(), &folded)) ||
        !WordIn(" day hour minute second month year ", lu)) {
      return {};
    }
    const auto p = IntervalValue::TryFromInteger(folded, lu);
    return (p.HasValue() && p.Value().TryTotalNanos().HasValue())
               ? IvExp(folded, li.Unit())
               : E{};
  }
  return ToIvExpr(add ? li.GetIntervalValue().TryPlus(ri.GetIntervalValue())
                      : li.GetIntervalValue().TryMinus(ri.GetIntervalValue()));
}

bool CaseSameConstType(const CaseExpression& c, bool no_param) {
  std::optional<VT> seen;
  return CaseAllBranches(c, [&](const E& b) {
    if (!HasType(b, TT::kConstantValue) || (no_param && HasParam(b))) {
      return false;
    }
    const Value& v = CVal(b);
    if (!v.IsNull() && !seen) {
      seen = v.type;
    }
    return v.IsNull() || *seen == v.type;
  });
}
bool CaseMayCoerceVarcharToDate(const CaseExpression& c) {
  const Schema& s = CurS();
  bool has_date = false;
  bool has_varchar = false;
  bool has_unknown = false;
  size_t non_null = 0;
  std::ignore = CaseAllBranches(c, [&](const E& b) {
    if (!b || IsNullC(b)) {
      return true;
    }
    ++non_null;
    const TT t = ResType(b, s);
    has_date |= (t == TT::kDate || t == TT::kTimestamp || t == TT::kDatetime ||
                 t == TT::kTime);
    has_varchar |= (t == TT::kVarChar);
    has_unknown |= (t == TT::kInvalid);
    return true;
  });
  return non_null >= 2 && ((has_date && has_varchar) || has_unknown);
}
bool SafePushCase(const CaseExpression& c, const E& other, bool is_like) {
  const auto inv_const = [&] {
    if (is_like || !IsConst(other)) {
      return false;
    }
    const Value& v = CVal(other);
    constexpr int64_t kE = int64_t{1} << 53;
    return v.IsNull() || v.type == VT::kDouble ||
           (v.type == VT::kInt64 &&
            (v.IsUnsigned()
                 ? static_cast<uint64_t>(v.value.int_value) < uint64_t{kE}
                 : (v.value.int_value > -kE && v.value.int_value < kE)));
  };
  const Schema* s = NEmpS();
  if (s == nullptr) {
    return CaseSameConstType(c, true);
  }
  try {
    const TT ct = c.ResultType(*s).GetType();
    if (ct == TT::kInvalid || ct == TT::kNumeric) {
      return false;
    }
    if (ct == TT::kDate || ct == TT::kTimestamp || ct == TT::kDatetime ||
        ct == TT::kTime) {
      return CaseAllBranches(c, [&](const E& b) {
        return !b || IsNullC(b) || ResType(b, *s) == ct;
      });
    }
    if (ct == TT::kDouble) {
      if (CaseAllBranches(c, [&](const E& b) {
            return !b || IsNullC(b) || ResType(b, *s) == TT::kDouble;
          })) {
        return true;
      }
      if (is_like) {
        return false;
      }
      // NUMERIC compares exactly against both INT64 and DOUBLE (via
      // CompareWithDouble), whereas CASE promotes NUMERIC branches with
      // ToDouble() first (e.g. NUMERIC '0.1' vs 0.1). Only push when every
      // non-null branch is INT64 or DOUBLE.
      const bool all_int_or_dbl = CaseAllBranches(c, [&](const E& b) {
        if (!b || IsNullC(b)) {
          return true;
        }
        const TT bt = ResType(b, *s);
        return bt == TT::kDouble || bt == TT::kBigInt || bt == TT::kInteger;
      });
      return all_int_or_dbl &&
             (inv_const() || ResType(other, *s) == TT::kDouble);
    }
    return true;
  } catch (...) {
    return false;
  }
}
E R_PushCase(const E& expr) {
  if (HasType(expr, TT::kUnaryExp)) {
    const auto& u = AsUn(expr);
    return (HasType(u.Child(), TT::kCaseExp) &&
            (u.Op() == UO::kIsNull || u.Op() == UO::kIsNotNull) &&
            !CaseMayCoerceVarcharToDate(AsCase(u.Child())))
               ? CaseMapBranches(
                     AsCase(u.Child()),
                     [op = u.Op()](const E& b) { return Un(b, op); })
               : E{};
  }
  if (HasType(expr, TT::kBinaryExp)) {
    const auto& bin = AsBin(expr);
    const BO op = bin.Op();
    const bool is_like = op == BO::kLike || op == BO::kNotLike;
    if (!IsCmpOrDistinct(op) && !is_like) {
      return {};
    }
    const auto try_bin = [&](const E& ce, const E& o, bool lhs) -> E {
      return (HasType(ce, TT::kCaseExp) && o && !HasType(o, TT::kCaseExp) &&
              SafeDup(o) && (lhs || NoThrow(o)) &&
              SafePushCase(AsCase(ce), o, is_like))
                 ? CaseMapBranches(AsCase(ce),
                                   [&](const E& b) {
                                     return lhs ? Bin(b, op, o) : Bin(o, op, b);
                                   })
                 : E{};
    };
    E r = try_bin(bin.Left(), bin.Right(), true);
    return r ? r : try_bin(bin.Right(), bin.Left(), false);
  }
  if (HasType(expr, TT::kInExp)) {
    const auto& in = AsIn(expr);
    return (HasType(in.child_, TT::kCaseExp) &&
            AllOf(in.list_,
                  [&](const E& it) {
                    return SafeDup(it) &&
                           SafePushCase(AsCase(in.child_), it, false);
                  }))
               ? CaseMapBranches(AsCase(in.child_),
                                 [&](const E& b) { return InExp(b, in.list_); })
               : E{};
  }
  if (!HasType(expr, TT::kCastExp)) {
    return {};
  }
  const auto& c = AsCast(expr);
  const std::string t = AsciiToLower(c.TargetTypeName());
  return (HasType(c.Child(), TT::kCaseExp) &&
          !CaseMayCoerceVarcharToDate(AsCase(c.Child())) &&
          (t == "double" || t == "float64" ||
           CaseSameConstType(AsCase(c.Child()), false)))
             ? CaseMapBranches(AsCase(c.Child()),
                               [&](const E& b) {
                                 return CastExp(b, c.TargetTypeName(),
                                                c.ReturnNullOnError());
                               })
             : E{};
}
E R_InnerJoinNN(const E& expr) {
  const VE conjuncts = SplitConjuncts(expr);
  bool changed = false;
  VE result;
  result.reserve(conjuncts.size());
  const auto has = [](const VE& list, const E& cand) {
    return AnyOf(list, [&](const E& e) {
      return Same(e, cand) || AnyOf(SplitConjuncts(e),
                                    [&](const E& s) { return Same(s, cand); });
    });
  };
  for (const E& c : conjuncts) {
    if (IsBinOp(c, BO::kEquals)) {
      const E& l = AsBin(c).Left();
      const E& r = AsBin(c).Right();
      if (l && r && !IsConst(l) && !IsConst(r) && SafeDup(l) && SafeDup(r)) {
        E lnn = Un(l, UO::kIsNotNull);
        E rnn = Un(r, UO::kIsNotNull);
        const bool nl = !has(conjuncts, lnn) && !has(result, lnn);
        const bool nr = !has(conjuncts, rnn) && !has(result, rnn);
        if (nl || nr) {
          result.push_back(
              Bin(c, BO::kAnd,
                  (nl && nr) ? Bin(std::move(lnn), BO::kAnd, std::move(rnn))
                             : std::move(nl ? lnn : rnn)));
          changed = true;
          continue;
        }
      }
    }
    result.push_back(c);
  }
  return changed ? CombineConjuncts(result) : E{};
}
E R_RegexPrefix(const E& expr) {
  const auto& fn = AsFn(expr);
  const std::string& name = fn.FuncName();
  const bool full = name == "regexp_match";
  if ((!full && name != "regexp_contains" && name != "regexp_like") ||
      fn.Args().size() != 2 || !fn.Args()[0] || !IsConst(fn.Args()[1])) {
    return {};
  }
  const Value& pat = CVal(fn.Args()[1]);
  const E& in = fn.Args()[0];
  std::string prefix, rem;
  if (pat.IsNull() || pat.type != VT::kVarChar || pat.IsJson() ||
      !IsPlainStr(in) || pat.IsCaseInsensitive() ||
      HasCaseInsensitiveCollation(in) ||
      !ExtractRegexPrefix(pat.value.varchar_value, prefix, rem)) {
    return {};
  }
  if (rem == "$" || (full && rem.empty())) {
    return Bin(in, BO::kEquals, Lit(Value(std::string(prefix))));
  }
  return (!full && (rem == ".*" || rem.empty()) && !HasLikeWildcard(prefix) &&
          !HasLikeEscape(prefix))
             ? Bin(in, BO::kLike, Lit(Value(prefix + "%")))
             : E{};
}
E R_IsDistinctSimplify(const E& expr) {
  const auto& bin = AsBin(expr);
  const BO op = bin.Op();
  if (op != BO::kIsDistinctFrom && op != BO::kIsNotDistinctFrom) {
    return {};
  }
  const E& l = bin.Left();
  const E& r = bin.Right();
  if (!l || !r) {
    return {};
  }
  const bool is_distinct = (op == BO::kIsDistinctFrom);
  if (IsConst(r) && CVal(r).IsNull()) {
    return Un(l, is_distinct ? UO::kIsNotNull : UO::kIsNull);
  }
  if (IsConst(l) && CVal(l).IsNull()) {
    return Un(r, is_distinct ? UO::kIsNotNull : UO::kIsNull);
  }
  // Folding removes both evaluations. Identical printed operands can
  // still throw, or refer to different parameter slots.
  const Schema* schema = NEmpS();
  if (schema && HasType(l, TT::kColumnValue) && HasType(r, TT::kColumnValue)) {
    const Column* col = FindUniqueCol(*schema, AsCol(l).GetColumnName());
    if (col && (col->Type() == VT::kInterval || IsSBBaseType(col->Type())) &&
        col == FindUniqueCol(*schema, AsCol(r).GetColumnName())) {
      return Lit(Value(int64_t{is_distinct ? 0 : 1}));
    }
  }
  return {};
}
E R_LikeMatchAll(const E& expr) {
  const auto& bin = AsBin(expr);
  if (bin.Op() != BO::kLike || !bin.Left() || !IsConst(bin.Right())) {
    return {};
  }
  const Value& pat = CVal(bin.Right());
  if (pat.IsNull() || pat.type != VT::kVarChar || pat.IsJson() ||
      !IsPlainStr(bin.Left()) || IsConst(bin.Left())) {
    return {};
  }
  if (const Schema* s = NEmpS(); s != nullptr) {
    const auto lsb = ResolveSBType(bin.Left(), *s);
    const Collation pc = CollationOf(pat);
    if (!lsb || (lsb->collation != Collation::kNone && pc != Collation::kNone &&
                 lsb->collation != pc)) {
      return {};
    }
  }
  const std::string_view sv = pat.value.varchar_value;
  if (sv.empty() || !std::ranges::all_of(sv, [](char c) { return c == '%'; })) {
    return {};
  }
  return Un(bin.Left(), UO::kIsNotNull);
}
E R_StartsWithToLike(const E& expr) {
  const auto& fn = AsFn(expr);
  if (AsciiToLower(fn.FuncName()) != "starts_with" || fn.Args().size() != 2 ||
      !fn.Args()[0] || !IsConst(fn.Args()[1])) {
    return {};
  }
  const Value& pat = CVal(fn.Args()[1]);
  const E& in = fn.Args()[0];
  if (pat.IsNull() || pat.type != VT::kVarChar || pat.IsJson() ||
      !IsPlainStr(in) || pat.IsCaseInsensitive() ||
      HasCaseInsensitiveCollation(in)) {
    return {};
  }
  const std::string_view prefix = pat.value.varchar_value;
  if (prefix.empty() || HasLikeWildcard(prefix) || HasLikeEscape(prefix)) {
    return {};
  }
  return Bin(in, BO::kLike, Lit(Value(std::string(prefix) + "%")));
}
E R_LeftOrSubstrPrefixToLike(const E& expr) {
  const auto& bin = AsBin(expr);
  if (bin.Op() != BO::kEquals) {
    return {};
  }
  const E* fn_side = nullptr;
  const E* lit_side = nullptr;
  if (HasType(bin.Left(), TT::kFunctionCallExp) && IsConst(bin.Right())) {
    fn_side = &bin.Left();
    lit_side = &bin.Right();
  } else if (HasType(bin.Right(), TT::kFunctionCallExp) &&
             IsConst(bin.Left())) {
    fn_side = &bin.Right();
    lit_side = &bin.Left();
  } else {
    return {};
  }
  const auto& fn = AsFn(*fn_side);
  const std::string low = AsciiToLower(fn.FuncName());
  const E* in_ptr = nullptr;
  const E* len_ptr = nullptr;
  if (low == "left" && fn.Args().size() == 2) {
    in_ptr = &fn.Args()[0];
    len_ptr = &fn.Args()[1];
  } else if ((low == "substr" || low == "substring") && fn.Args().size() == 3 &&
             IsConst(fn.Args()[1]) && CVal(fn.Args()[1]).type == VT::kInt64 &&
             !CVal(fn.Args()[1]).IsUnsigned() &&
             CVal(fn.Args()[1]).value.int_value == 1) {
    in_ptr = &fn.Args()[0];
    len_ptr = &fn.Args()[2];
  } else {
    return {};
  }
  if (!*in_ptr || !IsConst(*len_ptr) || CVal(*len_ptr).type != VT::kInt64 ||
      CVal(*len_ptr).IsUnsigned() || CVal(*len_ptr).value.int_value <= 0) {
    return {};
  }
  const Value& pat = CVal(*lit_side);
  const E& in = *in_ptr;
  if (pat.IsNull() || pat.type != VT::kVarChar || pat.IsJson() ||
      !IsPlainStr(in) || pat.IsCaseInsensitive() ||
      HasCaseInsensitiveCollation(in)) {
    return {};
  }
  const std::string_view prefix = pat.value.varchar_value;
  if (prefix.empty() ||
      prefix.size() != static_cast<size_t>(CVal(*len_ptr).value.int_value) ||
      HasLikeWildcard(prefix) || HasLikeEscape(prefix)) {
    return {};
  }
  for (const char ch : prefix) {
    if (static_cast<unsigned char>(ch) >= 0x80) {
      return {};
    }
  }
  return Bin(in, BO::kLike, Lit(Value(std::string(prefix) + "%")));
}
E R_ExtractYearToDateRange(const E& expr) {
  if (ActS() == nullptr) {
    return {};
  }
  const auto& bin = AsBin(expr);
  BO op = bin.Op();
  if (op != BO::kEquals && op != BO::kLessThan && op != BO::kLessThanEquals &&
      op != BO::kGreaterThan && op != BO::kGreaterThanEquals) {
    return {};
  }
  const E* fn_side = nullptr;
  const E* lit_side = nullptr;
  if (HasType(bin.Left(), TT::kFunctionCallExp) && IsConst(bin.Right())) {
    fn_side = &bin.Left();
    lit_side = &bin.Right();
  } else if (HasType(bin.Right(), TT::kFunctionCallExp) &&
             IsConst(bin.Left())) {
    fn_side = &bin.Right();
    lit_side = &bin.Left();
    op = FlipComparison(op);
  } else {
    return {};
  }
  const auto& fn = AsFn(*fn_side);
  if (AsciiToLower(fn.FuncName()) != "extract_year" || fn.Args().size() != 1 ||
      !fn.Args()[0]) {
    return {};
  }
  const E& d = fn.Args()[0];
  const auto dt = ResolveSBType(d, *ActS());
  if (!dt.has_value() || dt->type != VT::kDate) {
    return {};
  }
  const Value& yv = CVal(*lit_side);
  if (yv.IsNull() || yv.type != VT::kInt64 || yv.IsUnsigned()) {
    return {};
  }
  const int64_t year = yv.value.int_value;
  if (year < 1 || year > 9998) {
    return {};
  }
  auto jan1 = [](int64_t y) {
    char buf[16];
    std::snprintf(buf, sizeof(buf), "%04d-01-01", static_cast<int>(y));
    return Lit(Value::Date(buf));
  };
  switch (op) {
    case BO::kEquals:
      if (!SafeDup(d)) {
        return {};
      }
      return Bin(Bin(d, BO::kGreaterThanEquals, jan1(year)), BO::kAnd,
                 Bin(d, BO::kLessThan, jan1(year + 1)));
    case BO::kGreaterThanEquals:
      return Bin(d, BO::kGreaterThanEquals, jan1(year));
    case BO::kGreaterThan:
      return Bin(d, BO::kGreaterThanEquals, jan1(year + 1));
    case BO::kLessThan:
      return Bin(d, BO::kLessThan, jan1(year));
    case BO::kLessThanEquals:
      return Bin(d, BO::kLessThan, jan1(year + 1));
    default:
      return {};
  }
}
E R_DateTruncToDateRange(const E& expr) {
  if (ActS() == nullptr) {
    return {};
  }
  const auto& bin = AsBin(expr);
  BO op = bin.Op();
  if (op != BO::kEquals && op != BO::kLessThan && op != BO::kLessThanEquals &&
      op != BO::kGreaterThan && op != BO::kGreaterThanEquals) {
    return {};
  }
  const E* fn_side = nullptr;
  const E* lit_side = nullptr;
  if (HasType(bin.Left(), TT::kFunctionCallExp) && IsConst(bin.Right())) {
    fn_side = &bin.Left();
    lit_side = &bin.Right();
  } else if (HasType(bin.Right(), TT::kFunctionCallExp) &&
             IsConst(bin.Left())) {
    fn_side = &bin.Right();
    lit_side = &bin.Left();
    op = FlipComparison(op);
  } else {
    return {};
  }
  const auto& fn = AsFn(*fn_side);
  if (AsciiToLower(fn.FuncName()) != "date_trunc" || fn.Args().size() != 2 ||
      !fn.Args()[0] || !IsConst(fn.Args()[1])) {
    return {};
  }
  const E& d = fn.Args()[0];
  const auto dt = ResolveSBType(d, *ActS());
  if (!dt.has_value() || dt->type != VT::kDate) {
    return {};
  }
  const Value& part_v = CVal(fn.Args()[1]);
  const Value& dv = CVal(*lit_side);
  if (part_v.IsNull() || part_v.type != VT::kVarChar || dv.IsNull() ||
      dv.type != VT::kDate) {
    return {};
  }
  const StatusOr<std::string> fmt = TryFormatDateDays(dv.DateDays());
  if (!fmt.HasValue() || fmt.Value().size() != 10 || fmt.Value()[4] != '-' ||
      fmt.Value()[7] != '-') {
    return {};
  }
  const std::string& s = fmt.Value();
  int year = 0, month = 0, day = 0;
  try {
    year = std::stoi(s.substr(0, 4));
    month = std::stoi(s.substr(5, 2));
    day = std::stoi(s.substr(8, 2));
  } catch (...) {
    return {};
  }
  if (year < 1 || year > 9998 || month < 1 || month > 12 || day < 1 ||
      day > 31) {
    return {};
  }
  const std::string part = AsciiToUpper(part_v.value.varchar_value);
  int next_year = year, next_month = month;
  if (part == "YEAR") {
    if (month != 1 || day != 1) return {};
    next_year = year + 1;
    next_month = 1;
  } else if (part == "QUARTER") {
    if (day != 1 || (month != 1 && month != 4 && month != 7 && month != 10)) {
      return {};
    }
    next_month = month == 10 ? 1 : month + 3;
    next_year = month == 10 ? year + 1 : year;
  } else if (part == "MONTH") {
    if (day != 1) return {};
    next_month = month == 12 ? 1 : month + 1;
    next_year = month == 12 ? year + 1 : year;
  } else {
    return {};
  }
  auto mk_date = [](int y, int m) {
    char buf[16];
    std::snprintf(buf, sizeof(buf), "%04d-%02d-01", y, m);
    return Lit(Value::Date(buf));
  };
  switch (op) {
    case BO::kEquals:
      if (!SafeDup(d)) return {};
      return Bin(Bin(d, BO::kGreaterThanEquals, mk_date(year, month)), BO::kAnd,
                 Bin(d, BO::kLessThan, mk_date(next_year, next_month)));
    case BO::kGreaterThanEquals:
      return Bin(d, BO::kGreaterThanEquals, mk_date(year, month));
    case BO::kGreaterThan:
      return Bin(d, BO::kGreaterThanEquals, mk_date(next_year, next_month));
    case BO::kLessThan:
      return Bin(d, BO::kLessThan, mk_date(year, month));
    case BO::kLessThanEquals:
      return Bin(d, BO::kLessThan, mk_date(next_year, next_month));
    default:
      return {};
  }
}
E R_DetCse(const E& expr) {
  if (HasType(expr, TT::kFunctionCallExp)) {
    const auto& fn = AsFn(expr);
    const auto& a = fn.Args();
    const std::string low = AsciiToLower(fn.FuncName());
    if (GetFunctionVolatility(low) == Volatility::kImmutable && a.size() >= 2) {
      const bool is_coalesce_like =
          low == "coalesce" || (low == "ifnull" && a.size() == 2);
      const bool is_extremum = low == "greatest" || low == "least";
      // COALESCE/IFNULL always evaluate a[0] first and never compare values, so
      // collapsing identical pure operands (N -> 1) preserves any error from
      // a[0]. GREATEST/LEAST may raise on unorderable types, so require
      // SafeDup (NoThrow).
      if ((is_coalesce_like || is_extremum) &&
          AllOf(a, [&](const E& x) { return Same(a[0], x); }) &&
          (is_coalesce_like ? IsPureScalarExpr(a[0]) : SafeDup(a[0]))) {
        return a[0];
      }
      if (low == "nullif" && a.size() == 2 && !IsConst(a[0]) &&
          Same(a[0], a[1])) {
        return SimpNullif(expr, a[0], a[1], false);
      }
    }
  }
  return {};
}
E R_CanonBool(const E& expr) {
  const auto& bin = AsBin(expr);
  if ((bin.Op() != BO::kEquals && bin.Op() != BO::kNotEquals) || !bin.Left() ||
      !bin.Right()) {
    return {};
  }
  const auto [sp, cp] = MatchPair(
      bin.Left(), bin.Right(), [](const E&, const E& x) { return IsConst(x); });
  if (sp == nullptr) {
    return {};
  }
  const Value& c = CVal(*cp);
  if (c.IsNull() || c.type != VT::kInt64 ||
      (c.value.int_value != 0 && c.value.int_value != 1)) {
    return {};
  }
  const E& s = *sp;
  const bool bv =
      HasType(s, TT::kInExp) ||
      (HasType(s, TT::kBinaryExp) &&
       (AsBin(s).Op() == BO::kAnd || AsBin(s).Op() == BO::kOr ||
        IsComparison(AsBin(s).Op()))) ||
      (HasType(s, TT::kUnaryExp) &&
       (AsUn(s).Op() == UO::kIsNull || AsUn(s).Op() == UO::kIsNotNull ||
        IsBoolUnary(AsUn(s).Op())));
  return bv ? (((bin.Op() == BO::kEquals) == (c.value.int_value == 1))
                   ? s
                   : Un(s, UO::kNot))
            : E{};
}
E R_DistOrAnd(const E& expr) {
  const auto& bin = AsBin(expr);
  const VE l = SplitConjuncts(bin.Left()), r = SplitConjuncts(bin.Right());
  const bool la = l.size() > 1 && r.size() == 1;
  const bool ra = r.size() > 1 && l.size() == 1;
  if (!la && !ra) {
    return {};
  }
  const VE& and_s = la ? l : r;
  const E& o = la ? bin.Right() : bin.Left();
  if (and_s.size() > 4 || !SafeBooleanOperand(o) || !SafeDup(o) ||
      !AllOf(and_s, SafeBooleanOperand)) {
    return {};
  }
  VE dist;
  dist.reserve(and_s.size());
  for (const E& c : and_s) {
    dist.push_back(Bin(c, BO::kOr, o));
  }
  return CombineConjuncts(dist);
}

template <BO Op, bool (*IsId)(const E&)>
E Id2(const EB& b) {
  const auto [id, o] =
      MatchPair(BL(b), BR(b), [](const E& a, const E&) { return IsId(a); });
  return id != nullptr ? KeepNumId(*o, *id, Op) : E{};
}
template <BO T>
E NotBin(const EB& b) {
  return Bin(BL(b), T, BR(b));
}
template <UO T>
E NotUn(const EB& b) {
  return Un(BC(b), T);
}
template <BO T>
E LkEq(const EB& b) {
  return LikeToCmp(BL(b), b.at("pattern"), T);
}
template <bool R>
E NestNull(const EB& b) {
  const E& in = b.at("inner");
  const UO op = AsUn(in).Op();
  return ((op == UO::kIsNull || op == UO::kIsNotNull) && NoThrow(in))
             ? Lit(Value(R))
             : E{};
}
E Re(const EB& b, bool isub, bool osub) {
  const E& in = b.at("inner");
  int64_t av = 0, bv = 0;
  if (!IsI64(in) || MayUnsigned(in) || !AsI64C(b.at("first"), &av) ||
      !AsI64C(b.at("second"), &bv)) {
    return {};
  }
  const bool same = (isub == osub) ? ((av >= 0) == (bv >= 0))
                    : isub         ? ((av <= 0) == (bv >= 0))
                                   : ((av >= 0) == (bv <= 0));
  const bool swap = isub && !osub;
  const Value& va = CVal(b.at("first"));
  const Value& vb = CVal(b.at("second"));
  if (!same) {
    return {};
  }
  SOV f = TryEvaluateBinary(isub == osub ? BO::kAdd : BO::kSubtract,
                            swap ? vb : va, swap ? va : vb);
  return f.HasValue() ? Bin(in, (isub && osub) ? BO::kSubtract : BO::kAdd,
                            Lit(f.MoveValue()))
                      : E{};
}
E R_Idemp(const EB& b) {
  const E& x = b.at("x");
  // Same() matches ParameterSlot by Index(); collapsing 2 -> 1 evaluations of a
  // pure boolean-typed parameterized subtree preserves 3VL and any error.
  return (NonBool(x) || !(SafeDup(x) || (HasParam(x) && IsPureScalarExpr(x))))
             ? E{}
             : x;
}
E R_Absorb(const EB& b) {
  const E& x = b.at("x");
  const E& y = b.at("y");
  // Evaluating y may succeed while consuming it as a boolean still fails.
  return (!NoThrow(y) || NonBool(y) || NonBool(x) || !SafeDup(x)) ? E{} : x;
}
E R_CanonCmp(const E& e, const EB& b) {
  const BO op = AsBin(e).Op();
  const bool l_lit = IsConst(BL(b)) || IsParamLeaf(BL(b));
  const bool r_lit = IsConst(BR(b)) || IsParamLeaf(BR(b));
  return (IsComparison(op) && l_lit && !r_lit)
             ? Bin(BR(b), FlipComparison(op), BL(b))
             : E{};
}
E R_DblNot(const EB& b) { return NonBool(BC(b)) ? E{} : BC(b); }
E R_DeMorgan(const EB& b) {
  const BO op = AsBin(b.at("binary")).Op();
  const E& l = BL(b);
  const E& r = BR(b);
  return ((op == BO::kAnd || op == BO::kOr) && !NonBool(l) && !NonBool(r))
             ? Bin(Un(l, UO::kNot), op == BO::kAnd ? BO::kOr : BO::kAnd,
                   Un(r, UO::kNot))
             : E{};
}
E R_XorId(const EB& b) {
  bool v = false;
  const auto [c, o] = MatchPair(
      BL(b), BR(b), [&](const E& x, const E&) { return ConstantBool(x, &v); });
  return (c == nullptr || NonBool(*o)) ? E{} : (v ? Un(*o, UO::kNot) : *o);
}
E R_SubZero(const EB& b) {
  return IsZero(BR(b)) ? KeepNumId(BL(b), BR(b), BO::kSubtract) : E{};
}
E R_DivOne(const EB& b) { return (IsOne(BR(b)) && IsDbl(BL(b))) ? BL(b) : E{}; }
E R_CombAdd(const EB& b) {
  const E& l = BL(b);
  // Collapsing `l + l` to `l * 2` still evaluates `l` unconditionally once, so
  // any error raised by a pure `l` is preserved (2 -> 1, never 1 -> 0).
  return (Same(l, BR(b)) && IsNum(l) && IsPureScalarExpr(l) &&
          (IsDbl(l) || AsI64C(l)))
             ? Bin(l, BO::kMultiply, Lit(Value(2)))
             : E{};
}
E R_DblBitNot(const EB& b) {
  const E& ch = BC(b);
  return (!NonNum(ch) && !IsDbl(ch) && (AsI64C(ch) || IsI64(ch))) ? ch : E{};
}
template <bool Widen>
E ColCast(const E& e) {
  const auto& o = AsCast(e);
  const E& ch = o.Child();
  if (!ch) {
    return {};
  }
  if (Widen && IsConst(ch)) {
    SOV f = Eval0(e);
    return (f.HasValue() && !f.Value().IsNull()) ? Lit(f.MoveValue()) : E{};
  }
  if (!HasType(ch, TT::kCastExp)) {
    return {};
  }
  const auto& in = AsCast(ch);
  const bool eq = Widen ? AsciiToUpper(in.TargetTypeName()) ==
                              AsciiToUpper(o.TargetTypeName())
                        : in.TargetTypeName() == o.TargetTypeName();
  return (eq && in.ReturnNullOnError() == o.ReturnNullOnError())
             ? (Widen ? CastExp(in.Child(), o.TargetTypeName(),
                                o.ReturnNullOnError())
                      : ch)
             : E{};
}
E R_NullifCase(const E& e) {
  const auto& f = AsFn(e);
  return (f.FuncName() == "nullif" && f.Args().size() == 2)
             ? SimpNullif(e, f.Args()[0], f.Args()[1], true)
             : E{};
}
E R_NullEq(const E& e, const EB& b) {
  const BO op = AsBin(e).Op();
  return ((op == BO::kEquals || op == BO::kNotEquals) && IsNullC(BR(b)) &&
          NoThrow(BL(b)))
             ? Lit()
             : E{};
}
template <bool IsGL>
E R_FlatFn(const E& e) {
  const auto& fn = AsFn(e);
  return (IsGL ? (fn.FuncName() == "greatest" || fn.FuncName() == "least")
               : (fn.FuncName() == "concat"))
             ? FlattenFn(fn, IsGL ? 1 : 2)
             : E{};
}
E R_InNull(const E& e) {
  const auto& in = AsIn(e);
  return (in.list_.size() == 1 && IsNullC(in.list_[0]) && NoThrow(in.child_))
             ? Lit()
             : E{};
}
E R_XorExp(const EB& b) {
  const E& l = BL(b);
  const E& r = BR(b);
  return (SafeDup(l) && SafeDup(r) && !NonBool(l) && !NonBool(r))
             ? Bin(Bin(l, BO::kOr, r), BO::kAnd,
                   Un(Bin(l, BO::kAnd, r), UO::kNot))
             : E{};
}
E R_StrFold(const E& e) {
  const auto& f = AsFn(e);
  return (WordIn(" substring substr instr strpos lpad rpad concat length "
                 "char_length character_length octet_length byte_length ",
                 AsciiToLower(f.FuncName())) &&
          AllOf(f.Args(), IsConstOrIv))
             ? FoldLit(e)
             : E{};
}
E R_EmptyIn(const E& e) {
  const auto& in = AsIn(e);
  return (in.list_.empty() && IsConst(in.child_)) ? Lit(Value(false)) : E{};
}
E R_AbsAbs(const E& e) {
  const auto& a = AsFn(e).Args();
  return (AsFn(e).FuncName() == "abs" && a.size() == 1 &&
          HasType(a[0], TT::kFunctionCallExp) && AsFn(a[0]).FuncName() == "abs")
             ? a[0]
             : E{};
}
E R_PowId(const E& e) {
  const auto& f = AsFn(e);
  return ((f.FuncName() == "pow" || f.FuncName() == "power") &&
          f.Args().size() == 2 && f.Args()[0] && IsOne(f.Args()[1]) &&
          IsNum(f.Args()[0]))
             ? CastExp(f.Args()[0], "FLOAT64")
             : E{};
}
template <bool I, bool O>
E Re_(const EB& b) {
  return Re(b, I, O);
}

}  // namespace

const ExpressionRuleSet& ExpressionRuleSet::Default() {
  static const ExpressionRuleSet rules = [] {
    using namespace expression_dsl;
    ExpressionRuleSet built;
    using Rw = ExpressionRule::Rewrite;
    const auto add = [&](const char* n, ExpressionPattern p, Rw fn,
                         bool root = false, bool pred_only = false,
                         bool allows_param = false) {
      built.Add(ExpressionRule(n, std::move(p), std::move(fn), root, pred_only,
                               allows_param));
    };
    const auto a1 = [&](const char* n, ExpressionPattern p, E (*fn)(const E&),
                        bool root = false, bool pred_only = false,
                        bool allows_param = false) {
      add(
          n, std::move(p), [fn](const E& e, const EB&) { return fn(e); }, root,
          pred_only, allows_param);
    };
    const auto ab_f = [&](const char* n, ExpressionPattern p,
                          E (*fn)(const EB&), bool pred_only = false,
                          bool allows_param = false) {
      add(
          n, std::move(p), [fn](const E&, const EB& b) { return fn(b); }, false,
          pred_only, allows_param);
    };
    const auto ab = [&](const char* c = "") {
      return AnyBinary(Any("left"), Any("right"), c);
    };
    const auto bops = [](std::initializer_list<BO> ops) {
      ExpressionPattern p = Is(TT::kBinaryExp);
      p.WithBinaryOps(ops);
      return p;
    };
    const auto bops_lr = [](std::initializer_list<BO> ops) {
      ExpressionPattern p = AnyBinary(Any("left"), Any("right"));
      p.WithBinaryOps(ops);
      return p;
    };
    const auto lr = [](BO op) { return Binary(op, Any("left"), Any("right")); };
    const auto ic = [](const char* k) { return Is(TT::kConstantValue, k); };
    const auto lc = [&](BO op, const char* k) {
      return Binary(op, Any("left"), ic(k));
    };
    const auto un = [](UO op) { return Unary(op, Any("child")); };
    const auto ui = [](UO op) { return Unary(op, Is(TT::kUnaryExp, "inner")); };
    const auto u2 = [](UO op) { return Unary(op, Unary(op, Any("child"))); };
    const auto n_ = [](ExpressionPattern p) {
      return Unary(UO::kNot, std::move(p));
    };
    const auto fn = [&] { return Is(TT::kFunctionCallExp); };
    const auto in0 = [&] { return Is(TT::kInExp); };
    const auto cneg = [&](const char* nm, BO f, BO t) {
      add(nm, lc(f, "right"), [t](const E&, const EB& b) {
        const E& l = BL(b);
        const auto v = (!IsConst(l) && !NonNum(l) && !MayUnsigned(l))
                           ? NegativeInt64Constant(BR(b))
                           : std::nullopt;
        return v ? Bin(l, t, Lit(Value(-*v))) : E{};
      });
    };
    const auto re = [&](bool i, bool o) {
      return Binary(
          o ? BO::kSubtract : BO::kAdd,
          Binary(i ? BO::kSubtract : BO::kAdd, Any("inner"), ic("first")),
          ic("second"));
    };
    const auto absorb = [&](const char* nm, BO o, BO i, bool rev) {
      auto in = Binary(i, Any("x"), Any("y"));
      ab_f(nm,
           rev ? Binary(o, std::move(in), Any("x"))
               : Binary(o, Any("x"), std::move(in)),
           R_Absorb, true);
    };
    a1("fold_binary", AnyBinary(Is(TT::kConstantValue), Is(TT::kConstantValue)),
       R_FoldClosed);
    a1("fold_unary", AnyUnary(Is(TT::kConstantValue)), R_FoldClosed);
    a1("fold_in", in0(), R_FoldIn);
    a1("fold_function", fn(), R_FoldFn);
    a1("singleton_in", in0(), R_SingIn);
    add("canonicalize_comparison",
        bops_lr({BO::kEquals, BO::kNotEquals, BO::kLessThan,
                 BO::kLessThanEquals, BO::kGreaterThan,
                 BO::kGreaterThanEquals}),
        R_CanonCmp, false, false, true);
    add("boolean_identity", bops_lr({BO::kAnd, BO::kOr}), R_BoolId, false, true,
        true);
    ab_f("double_negation", u2(UO::kNot), R_DblNot, true, true);
    ab_f("de_morgan", n_(ab("binary")), R_DeMorgan, true, true);
    a1("simplify_case", Is(TT::kCaseExp), R_SimpCase);
    ab_f("not_comparison", n_(ab("binary")), R_NotCmp, false, true);
    ab_f("not_like", n_(lr(BO::kLike)), NotBin<BO::kNotLike>, false, true);
    ab_f("not_not_like", n_(lr(BO::kNotLike)), NotBin<BO::kLike>, false, true);
    ab_f("not_is_null", n_(un(UO::kIsNull)), NotUn<UO::kIsNotNull>, false,
         true);
    ab_f("not_is_not_null", n_(un(UO::kIsNotNull)), NotUn<UO::kIsNull>, false,
         true);
    ab_f("xor_boolean_identity", lr(BO::kXor), R_XorId, true);
    ab_f("and_idempotent", Binary(BO::kAnd, Any("x"), Any("x")), R_Idemp, true,
         true);
    ab_f("or_idempotent", Binary(BO::kOr, Any("x"), Any("x")), R_Idemp, true,
         true);
    absorb("absorption_and", BO::kAnd, BO::kOr, false);
    absorb("absorption_and_reversed", BO::kAnd, BO::kOr, true);
    absorb("absorption_or", BO::kOr, BO::kAnd, false);
    absorb("absorption_or_reversed", BO::kOr, BO::kAnd, true);
    ab_f("identity_add_zero", lr(BO::kAdd), Id2<BO::kAdd, IsZero>);
    ab_f("identity_subtract_zero", lr(BO::kSubtract), R_SubZero);
    ab_f("identity_multiply_one", lr(BO::kMultiply), Id2<BO::kMultiply, IsOne>);
    ab_f("identity_divide_one", lr(BO::kDivide), R_DivOne);
    cneg("canonicalize_add_negative_constant", BO::kAdd, BO::kSubtract);
    cneg("canonicalize_subtract_negative_constant", BO::kSubtract, BO::kAdd);
    ab_f("multiply_by_negative_one", lr(BO::kMultiply), R_MulNeg1);
    ab_f("combine_repeated_addend", lr(BO::kAdd), R_CombAdd);
    ab_f("double_negation_arithmetic", u2(UO::kMinus), R_DblNeg);
    ab_f("double_bitwise_negation", u2(UO::kBitwiseNot), R_DblBitNot);
    ab_f("reassociate_add_constants", re(false, false), Re_<false, false>);
    ab_f("reassociate_subtract_constants", re(true, true), Re_<true, true>);
    a1("dedupe_in_list", in0(), R_DedupeIn);
    a1("uniform_case_result", Is(TT::kCaseExp), R_UnifCase);
    ab_f("like_equality", lc(BO::kLike, "pattern"), LkEq<BO::kEquals>);
    ab_f("not_like_equality", lc(BO::kNotLike, "pattern"),
         LkEq<BO::kNotEquals>);
    ab_f("is_null_of_null_check", ui(UO::kIsNull), NestNull<false>);
    ab_f("is_not_null_of_null_check", ui(UO::kIsNotNull), NestNull<true>);
    ab_f("reassociate_subtract_add_constants", re(true, false),
         Re_<true, false>);
    a1("collapse_nested_identical_cast", Is(TT::kCastExp), ColCast<false>);
    a1("factor_or_common_and", bops({BO::kOr}), R_FactorAnd, false, true);
    ab_f("reassociate_add_subtract_constants", re(false, true),
         Re_<false, true>);
    a1("nullif_to_case", fn(), R_NullifCase);
    add("contradiction_from_null_eq", bops_lr({BO::kEquals, BO::kNotEquals}),
        R_NullEq);
    a1("greatest_least_fold", fn(), R_FlatFn<true>);
    a1("in_single_null", in0(), R_InNull);
    ab_f("not_in_null_semantics", n_(Is(TT::kInExp, "in")), R_NotInNull);
    a1("concat_flatten", fn(), R_FlatFn<false>);
    a1("array_flatten_optimization", fn(), R_ArrFlat);
    ab_f("xor_to_or_and_not", lr(BO::kXor), R_XorExp, true);
    add("boolean_eq_true_false_three_valued", bops_lr({BO::kEquals}), R_BoolEq);
    a1("coalesce_and_nullif_simplification", fn(), R_CoalNullif);
    a1("datetime_and_string_fold_extent", fn(), R_StrFold);
    a1("empty_in_list", in0(), R_EmptyIn);
    a1("json_path_constant_fold", fn(), R_JsonPath);
    a1("json_family_constant_fold", fn(), R_JsonFam);
    a1("numeric_widening_cast", Is(TT::kCastExp), ColCast<true>);
    a1("or_of_ranges_to_in", bops({BO::kOr}), R_OrToIn);
    a1("prune_in_with_compare", bops({BO::kAnd}), R_PruneInWithCompare);
    {
      ExpressionPattern p =
          ExpressionPattern::AnyOfTypes({TT::kBinaryExp, TT::kFunctionCallExp});
      p.WithBinaryOps({BO::kAdd, BO::kSubtract, BO::kMultiply});
      a1("interval_normalize", std::move(p), R_IvNorm);
    }
    {
      ExpressionPattern p = ExpressionPattern::AnyOfTypes(
          {TT::kUnaryExp, TT::kBinaryExp, TT::kInExp, TT::kCastExp});
      p.WithBinaryOps({BO::kEquals, BO::kNotEquals, BO::kLessThan,
                       BO::kLessThanEquals, BO::kGreaterThan,
                       BO::kGreaterThanEquals, BO::kIsDistinctFrom,
                       BO::kIsNotDistinctFrom, BO::kLike, BO::kNotLike});
      p.WithUnaryOps({UO::kIsNull, UO::kIsNotNull});
      a1("predicate_pushdown_case", std::move(p), R_PushCase);
    }
    a1("inner_join_not_null_inference", bops({BO::kAnd}), R_InnerJoinNN, true,
       true);
    a1("like_match_all_to_is_not_null",
       Binary(BO::kLike, Any(), Is(TT::kConstantValue)), R_LikeMatchAll, false,
       true);
    a1("is_distinct_from_simplify",
       bops({BO::kIsDistinctFrom, BO::kIsNotDistinctFrom}),
       R_IsDistinctSimplify);
    a1("regexp_prefix_extraction", fn(), R_RegexPrefix);
    a1("starts_with_to_like_prefix", fn(), R_StartsWithToLike);
    a1("left_or_substr_prefix_to_like", bops({BO::kEquals}),
       R_LeftOrSubstrPrefixToLike);
    a1("extract_year_to_date_range",
       bops({BO::kEquals, BO::kLessThan, BO::kLessThanEquals, BO::kGreaterThan,
             BO::kGreaterThanEquals}),
       R_ExtractYearToDateRange);
    a1("date_trunc_to_date_range",
       bops({BO::kEquals, BO::kLessThan, BO::kLessThanEquals, BO::kGreaterThan,
             BO::kGreaterThanEquals}),
       R_DateTruncToDateRange);
    a1("deterministic_function_cse", fn(), R_DetCse);
    a1("abs_of_abs", fn(), R_AbsAbs);
    a1("canonicalize_boolean", bops({BO::kEquals, BO::kNotEquals}),
       R_CanonBool);
    a1("distribute_or_over_and_budgeted", bops({BO::kOr}), R_DistOrAnd);
    a1("pow_identities", fn(), R_PowId);
    return built;
  }();
  return rules;
}

namespace {
RewriteContext ChildRewriteContext(const E& parent, size_t child_idx,
                                   RewriteContext parent_ctx) {
  switch (parent->Type()) {
    case TT::kBinaryExp: {
      if (parent_ctx != RewriteContext::kPredicate) {
        return RewriteContext::kValue;
      }
      const auto& bin = AsBin(parent);
      if (bin.Op() == BO::kOr) {
        return RewriteContext::kPredicate;
      }
      if (bin.Op() == BO::kAnd) {
        // Collapsing NULL -> FALSE on the left of AND could short-circuit away
        // a throwing or non-boolean RHS (NULL AND err == err, FALSE AND err ==
        // FALSE), so only propagate kPredicate left when RHS cannot throw.
        return (child_idx == 1 || SafeBooleanOperand(bin.Right()))
                   ? RewriteContext::kPredicate
                   : RewriteContext::kValue;
      }
      return RewriteContext::kValue;
    }
    case TT::kCaseExp: {
      const size_t when_end = AsCase(parent).when_clauses_.size() * 2;
      return (child_idx < when_end && (child_idx % 2) == 0)
                 ? RewriteContext::kPredicate
                 : RewriteContext::kValue;
    }
    case TT::kAggregateExp: {
      const auto& a = AsAgg(parent);
      if (!a.HasWhereFilter()) {
        return RewriteContext::kValue;
      }
      size_t where_idx = 1U + (a.SecondaryArg() ? 1U : 0U);
      for (const E& e : a.TrailingArgs()) {
        if (e) {
          ++where_idx;
        }
      }
      return child_idx == where_idx ? RewriteContext::kPredicate
                                    : RewriteContext::kValue;
    }
    case TT::kWindowFunctionExp: {
      const auto& w = AsWin(parent);
      return (w.where_filter && child_idx == w.args.size())
                 ? RewriteContext::kPredicate
                 : RewriteContext::kValue;
    }
    default:
      // NOT, IS [NOT] NULL/TRUE/FALSE, comparisons, XOR, IN, CAST, function
      // arguments, and all other nodes reset to kValue.
      return RewriteContext::kValue;
  }
}
}  // namespace

StatusOr<Expression> ExpressionRewriter::TryRewrite(
    const E& expression, RewriteContext context) const {
  const ScopedActiveRewriteSchema schema_scope(schema_);
  Expression current = expression;
  const size_t pass_limit = pass_limit_ == 0 ? 32 : pass_limit_;
  for (size_t pass = 0; pass < pass_limit; ++pass) {
    ASSIGN_OR_RETURN(Expression, next, TryRewriteOnce(current, 0, context));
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
Expression ExpressionRewriter::Rewrite(const E& expression,
                                       RewriteContext context) const {
  return ExcShimUnwrap(TryRewrite(expression, context),
                       "ExpressionRewriter::Rewrite");
}
Expression ExpressionRewriter::RewriteOnce(const E& expression, size_t depth,
                                           RewriteContext context) const {
  return ExcShimUnwrap(TryRewriteOnce(expression, depth, context),
                       "ExpressionRewriter::RewriteOnce");
}
StatusOr<Expression> ExpressionRewriter::TryRewriteOnce(
    const E& expression, size_t depth,
    RewriteContext context) const {  // NOLINT
  if (!expression) {
    return Expression{nullptr};
  }
  if (depth >= kMaxRewriteDepth) {
    return StatusError(StatusCode::kInvalidArgument, "expression too deep");
  }
  Status err = Status::kSuccess;
  size_t child_idx = 0;
  std::optional<E> mapped = MapKids(expression, [&](const E& ch) {
    const RewriteContext child_ctx =
        ChildRewriteContext(expression, child_idx++, context);
    auto r = TryRewriteOnce(ch, depth + 1, child_ctx);
    if (!r.HasValue()) {
      err = r.GetStatus();
      return std::optional<E>{};
    }
    return std::optional<E>(r.MoveValue());
  });
  if (!mapped) {
    return err;
  }
  E current = std::move(*mapped);
  if (AnyKid(current, [](const E& ch) { return !ch; })) {
    return current;
  }
  const bool has_param = HasParam(current);
  const auto& rules_vec = rules_->Rules();
  for (const size_t idx : rules_->CandidateIndices(current)) {
    const ExpressionRule& rule = rules_vec[idx];
    if (rule.root_only() && depth != 0) {
      continue;
    }
    if (rule.predicate_only() && context != RewriteContext::kPredicate) {
      continue;
    }
    if (has_param && !rule.allows_param()) {
      continue;
    }
    if (E replacement = rule.Apply(current)) {
      return replacement;
    }
  }
  return current;
}
VE ExpressionChildren(const E& expression) {
  const size_t n = KidCount(expression);
  if (n == 0) {
    return {};
  }
  VE children;
  children.reserve(n);
  EachKid(expression, [&children](const E& ch) {
    children.push_back(ch);
    return true;
  });
  return children;
}

namespace {
E WithKidsSpan(const E& expr, std::span<E> children, VE* owned_vec) {
  const auto mv_all = [&] {
    return owned_vec != nullptr
               ? std::move(*owned_vec)
               : VE(MvIt(children.begin()), MvIt(children.end()));
  };
  switch (expr->Type()) {
    case TT::kBinaryExp:
      CHECK_MSG(children.size() == 2, "binary arity");
      return Bin(std::move(children[0]), AsBin(expr).Op(),
                 std::move(children[1]));
    case TT::kUnaryExp:
      CHECK_MSG(children.size() == 1, "unary arity");
      return Un(std::move(children[0]), AsUn(expr).Op());
    case TT::kAggregateExp: {
      const auto& a = AsAgg(expr);
      CHECK_MSG(children.size() == AggKidCount(a), "aggregate arity");
      auto it = children.begin();
      auto r = std::make_shared<AggregateExpression>(
          a.GetType(), std::move(*it++), a.Distinct());
      r->SetNullHandling(a.GetNullHandling());
      if (a.SecondaryArg()) {
        r->SetSecondaryArg(std::move(*it++));
      }
      if (!a.TrailingArgs().empty()) {
        VE trailing = a.TrailingArgs();
        for (E& e : trailing) {
          if (e) {
            e = std::move(*it++);
          }
        }
        r->SetTrailingArgs(std::move(trailing));
      }
      if (a.HasWhereFilter()) {
        r->SetWhereFilter(std::move(*it++));
      }
      r->SetHaving(a.Having(),
                   a.HavingCondition() ? std::move(*it++) : Expression{});
      if (!a.InnerOrderBy().empty()) {
        auto order = a.InnerOrderBy();
        for (WindowOrderTerm& t : order) {
          if (t.expression) {
            t.expression = std::move(*it++);
          }
        }
        r->SetInnerOrderBy(std::move(order));
      }
      r->SetInnerLimit(a.InnerLimit());
      r->SetArrayElementSqlType(a.ArrayElementSqlType());
      if (!a.InnerGroupBy().empty()) {
        VE group_by = a.InnerGroupBy();
        for (E& e : group_by) {
          if (e) {
            e = std::move(*it++);
          }
        }
        r->SetInnerGroupBy(std::move(group_by));
      }
      return r;
    }
    case TT::kCaseExp: {
      const auto& s = AsCase(expr);
      CHECK_MSG(children.size() == KidCount(expr), "case arity");
      std::vector<std::pair<E, E>> clauses;
      clauses.reserve(s.when_clauses_.size());
      for (size_t i = 0; i < s.when_clauses_.size(); ++i) {
        clauses.emplace_back(std::move(children[i * 2]),
                             std::move(children[(i * 2) + 1]));
      }
      return CaseExp(std::move(clauses),
                     s.else_clause_ ? std::move(children.back()) : E{});
    }
    case TT::kInExp:
      CHECK_MSG(!children.empty(), "in arity");
      return InExp(std::move(children[0]),
                   VE(MvIt(children.begin() + 1), MvIt(children.end())));
    case TT::kFunctionCallExp:
      return FnExp(AsFn(expr).FuncName(), mv_all());
    case TT::kArrayExp:
      return ArrExp(mv_all(), AsArr(expr).ElementSqlType());
    case TT::kCastExp:
      CHECK_MSG(children.size() == 1, "cast arity");
      return CastExp(std::move(children[0]), AsCast(expr).TargetTypeName(),
                     AsCast(expr).ReturnNullOnError());
    case TT::kQueryExp: {
      CHECK_MSG(children.size() <= 1, "query arity");
      const auto& q = AsQry(expr);
      auto r = std::make_shared<QueryExpression>(
          q.Query(), children.empty() ? nullptr : children.front(), q.Exists(),
          q.Negated(), q.Op(), q.Mode());
      r->SetArrayResult(q.ArrayResult());
      r->SetArrayElementSqlType(q.ArrayElementSqlType());
      return r;
    }
    case TT::kWindowFunctionExp: {
      const auto& w = AsWin(expr);
      CHECK_MSG(children.size() == KidCount(expr), "window arity");
      auto r = std::make_shared<WindowFunctionCallExpression>();
      std::tie(r->function, r->distinct, r->inner_limit, r->frame_unit,
               r->frame_start, r->frame_end, r->has_frame, r->exclusion,
               r->respect_nulls, r->ignore_nulls) =
          std::tie(w.function, w.distinct, w.inner_limit, w.frame_unit,
                   w.frame_start, w.frame_end, w.has_frame, w.exclusion,
                   w.respect_nulls, w.ignore_nulls);
      auto it = children.begin();
      auto mv = [&](size_t n) {
        VE v(MvIt(it), MvIt(it + static_cast<ptrdiff_t>(n)));
        it += static_cast<ptrdiff_t>(n);
        return v;
      };
      auto terms = [&](const std::vector<WindowOrderTerm>& src) {
        auto dst = src;
        for (WindowOrderTerm& t : dst) {
          t.expression = std::move(*it++);
        }
        return dst;
      };
      auto opt = [&](const E& src, E& dst) {
        if (src) {
          dst = std::move(*it++);
        }
      };
      r->args = mv(w.args.size());
      opt(w.where_filter, r->where_filter);
      r->inner_order_by = terms(w.inner_order_by);
      r->partition_by = mv(w.partition_by.size());
      r->order_by = terms(w.order_by);
      opt(w.frame_start.offset, r->frame_start.offset);
      opt(w.frame_end.offset, r->frame_end.offset);
      return r;
    }
    default:
      CHECK_MSG(children.empty(), "leaf has children");
      return expr;
  }
}
}  // namespace

E WithExpressionChildren(const E& expression, VE children) {
  return WithKidsSpan(expression, children, &children);
}

namespace {

bool IsMinusOne(const E& e) { return IsNumConst(e, -1, -1.0); }
bool IsI64Col(const E& e, const Schema& s) {
  return HasType(e, TT::kColumnValue) && ResType(e, s) == TT::kBigInt &&
         !HasUnsigned(e, s);
}
bool IsNumOp(const E& e, const Schema& s) {
  const TT t = ResType(e, s);
  return (t == TT::kBigInt || t == TT::kDouble) && !HasUnsigned(e, s);
}
bool AccInt64Step(BO iop, int64_t ic, BO oop, int64_t oc, int64_t* acc) {
  if ((iop == BO::kSubtract && ic == kI64Min) ||
      (oop == BO::kSubtract && oc == kI64Min)) {
    return false;
  }
  const int64_t is = iop == BO::kAdd ? ic : -ic;
  const int64_t os = oop == BO::kAdd ? oc : -oc;
  return (is >= 0) == (os >= 0) && !__builtin_add_overflow(is, os, acc);
}
bool ColPlusConstChain(const E& tree, const Schema& s,  // NOLINT
                       BO* rop, E* col, int64_t* k) {
  if (!HasType(tree, TT::kBinaryExp)) {
    return false;
  }
  const auto& b = AsBin(tree);
  const BO op = b.Op();
  int64_t rc = 0;
  if ((op != BO::kAdd && op != BO::kSubtract) || AsI64C(b.Left()) ||
      !AsI64C(b.Right(), &rc)) {
    return false;
  }
  if (IsI64Col(b.Left(), s)) {
    *rop = op;
    *col = b.Left();
    *k = rc;
    return true;
  }
  BO iop = BO::kAdd;
  int64_t ic = 0;
  if (!ColPlusConstChain(b.Left(), s, &iop, col, &ic) ||
      !AccInt64Step(iop, ic, op, rc, k)) {
    return false;
  }
  *rop = BO::kAdd;
  return true;
}

}  // namespace

E RewriteTypedArithmetic(const E& expression,  // NOLINT(misc-no-recursion)
                         const Schema& schema) {
  if (!expression) {
    return nullptr;
  }
  E cur = MapKids(expression, [&](const E& ch) {
            return std::optional<E>(RewriteTypedArithmetic(ch, schema));
          }).value_or(expression);
  if (AnyKid(cur, [](const E& ch) { return !ch; }) || HasParam(cur) ||
      !HasType(cur, TT::kBinaryExp)) {
    return cur;
  }
  const auto& bin = AsBin(cur);
  const BO op = bin.Op();
  const E& l = bin.Left();
  const E& r = bin.Right();
  if (op == BO::kMultiply) {
    const auto [m1, val] = MatchPair(l, r, [](const E& a, const E& b) {
      return IsMinusOne(a) && !IsConst(b);
    });
    if (m1 != nullptr && IsNumOp(*val, schema) &&
        (CVal(*m1).type != VT::kDouble || IsDbl(*val) || [&] {
          const auto sb = ResolveSBType(*val, schema);
          return sb && sb->type == VT::kDouble;
        }())) {
      return Un(*val, UO::kMinus);
    }
    int64_t c2 = 0;
    if (AsI64C(r, &c2) && c2 > 0 && IsBinOp(l, BO::kMultiply)) {
      const auto& in = AsBin(l);
      int64_t c1 = 0, comb = 0;
      if (AsI64C(in.Right(), &c1) && c1 >= 0 && IsI64Col(in.Left(), schema) &&
          !__builtin_mul_overflow(c1, c2, &comb)) {
        return Bin(in.Left(), BO::kMultiply, Lit(Value(comb)));
      }
    }
    const auto [zero, zval] =
        MatchPair(l, r, [](const E& a, const E&) { return IsZero(a); });
    if (zero != nullptr && ResType(cur, schema) == TT::kBigInt &&
        ResType(*zval, schema) == TT::kBigInt && !HasUnsigned(*zval, schema) &&
        !HasUnsigned(*zero, schema)) {
      return CaseExp({{Un(*zval, UO::kIsNull), CastExp(Lit(), "INT64")}},
                     CastExp(*zero, "INT64"));
    }
    return cur;
  }
  if (op == BO::kAdd && Same(l, r) && HasType(l, TT::kColumnValue) &&
      IsNumOp(l, schema)) {
    return Bin(l, BO::kMultiply, Lit(Value(int64_t{2})));
  }
  if (op == BO::kAdd || op == BO::kSubtract) {
    int64_t oc = 0, ic = 0, acc = 0;
    const E* ch =
        AsI64C(r, &oc) ? &l : (op == BO::kAdd && AsI64C(l, &oc) ? &r : nullptr);
    BO iop = BO::kAdd;
    E col;
    if (ch != nullptr && ColPlusConstChain(*ch, schema, &iop, &col, &ic) &&
        AccInt64Step(iop, ic, op, oc, &acc) && acc != kI64Min) {
      return Bin(col, acc >= 0 ? BO::kAdd : BO::kSubtract,
                 Lit(Value(acc >= 0 ? acc : -acc)));
    }
  }
  return cur;
}
VE SplitConjuncts(const E& expr) { return SplitBinaryChain(expr, BO::kAnd); }
E CombineConjuncts(const VE& expressions) {
  return CombineBinaryChain(expressions, BO::kAnd, true);
}
bool ReferencesOnly(const E& expression,
                    const std::unordered_set<std::string>& relation_names) {
  return !expression ||
         AllOf(expression->TouchedColumns(), [&](const ColumnName& col) {
           return !col.schema.empty() && relation_names.contains(col.schema);
         });
}
bool ContainsNotOfOrderedDoubleComparison(const E& expr,  // NOLINT
                                          const Schema& schema) {
  if (!expr) {
    return false;
  }
  const auto ord_dbl = [&](const E& e) {
    if (!HasType(e, TT::kBinaryExp)) {
      return false;
    }
    const auto& b = AsBin(e);
    return (b.Op() == BO::kLessThan || b.Op() == BO::kLessThanEquals ||
            b.Op() == BO::kGreaterThan || b.Op() == BO::kGreaterThanEquals) &&
           (SideCanBeDouble(b.Left(), schema) ||
            SideCanBeDouble(b.Right(), schema));
  };
  const auto rec = [&](const E& x) {
    return ContainsNotOfOrderedDoubleComparison(x, schema);
  };
  return (HasType(expr, TT::kUnaryExp) && AsUn(expr).Op() == UO::kNot &&
          ord_dbl(AsUn(expr).Child())) ||
         (IsBinOp(expr, BO::kXor) &&
          (ord_dbl(AsBin(expr).Left()) || ord_dbl(AsBin(expr).Right()))) ||
         (HasType(expr, TT::kLambdaExp) ? rec(expr->AsLambdaExpression().Body())
                                        : AnyKid(expr, rec));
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
    if (AnyKid(expr, HasNestedWindowCall)) {
      return std::nullopt;
    }
    const auto& w = AsWin(expr);
    const std::string key =
        expr->ToString() +
        (w.where_filter ? " WHERE " + w.where_filter->ToString() : "") +
        (w.respect_nulls ? " RESPECT NULLS" : "") +
        (w.ignore_nulls ? " IGNORE NULLS" : "");
    const auto has_query = [](auto&& self, const E& n) -> bool {
      return n && (HasType(n, TT::kQueryExp) ||
                   AnyKid(n, [&](const E& c) { return self(self, c); }));
    };
    const bool safe_dedup = !HasParam(expr) && !ContainsVolatileCall(expr) &&
                            !has_query(has_query, expr);
    const bool hit = safe_dedup && dedup->contains(key);
    const size_t idx = hit ? dedup->at(key) : (*counter)++;
    ColumnName col("", "$win" + std::to_string(idx));
    if (!hit) {
      if (safe_dedup) {
        dedup->emplace(key, idx);
      }
      specs->push_back({expr, col});
    }
    return ColumnValueExp(col);
  }
  return MapKids(expr, [&](const E& ch) {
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
  auto rw = ExtractWindowCallsIn(expression, counter, dedup, &specs);
  return rw ? std::make_optional(
                  std::make_pair(std::move(*rw), std::move(specs)))
            : std::nullopt;
}

// Lean proof: lean/TinylambOpt/Optimizer/NullRejectionAndGroupRewrites.lean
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
      return match_column(AsCol(expr).GetColumnName());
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
    case TT::kFunctionCallExp:
      return WordIn(" abs lower upper length trim ", AsFn(expr).FuncName()) &&
             AnyOf(AsFn(expr).Args(), rec);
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
             match_column(AsCol(expr).GetColumnName());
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
