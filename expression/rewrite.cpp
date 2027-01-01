/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/rewrite.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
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
#include "expression/sarg_set.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "type/collation.hpp"
#include "type/column_name.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/numeric.hpp"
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
constexpr int64_t kI64Max = std::numeric_limits<int64_t>::max();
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
  return f.HasValue() ? FoldedConstantExp(e, f.MoveValue()) : E{};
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
    return GetScalarFunctionTraits(id).volatility;
  }
  if (json_doc::family::IsJsonFamilyFunction(name) ||
      WordIn(" kll_quantiles.extract_int64 kll_quantiles.extract_uint64 "
             "kll_quantiles.extract_double regexp_like array_flatten like "
             "ilike ",
             name)) {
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
thread_local bool g_active_trust_not_null = false;
thread_local std::unordered_set<std::string>* g_active_expr_rule_trace =
    nullptr;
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

void CollectEffectFlags(const E& expr,  // NOLINT(misc-no-recursion)
                        EffectSummary* out) {
  if (!expr) {
    return;
  }
  switch (expr->Type()) {
    case TT::kConstantValue:
      if (ContainsParameterSlot(expr)) {
        out->has_param_slot = true;
      }
      return;
    case TT::kQueryExp:
      out->has_query = true;
      if (!out->has_param_slot && ContainsParameterSlot(expr)) {
        out->has_param_slot = true;
      }
      break;
    case TT::kAggregateExp:
      out->has_aggregate = true;
      break;
    case TT::kWindowFunctionExp:
      out->has_window = true;
      out->volatility = JoinVolatility(
          out->volatility, GetFunctionVolatility(AsWin(expr).function));
      break;
    case TT::kLambdaExp:
      out->has_lambda = true;
      CollectEffectFlags(expr->AsLambdaExpression().Body(), out);
      return;
    case TT::kFunctionCallExp:
      out->volatility = JoinVolatility(
          out->volatility, GetFunctionVolatility(AsFn(expr).FuncName()));
      break;
    default:
      break;
  }
  (void)AllKids(expr, [&](const E& ch) {
    CollectEffectFlags(ch, out);
    return true;
  });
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

bool IsPureScalarExpression(const E& expr) { return IsPureScalarExpr(expr); }

bool ExpressionContainsQuery(const E& expr) {  // NOLINT(misc-no-recursion)
  return expr &&
         (HasType(expr, TT::kQueryExp) ||
          (HasType(expr, TT::kLambdaExp)
               ? ExpressionContainsQuery(expr->AsLambdaExpression().Body())
               : AnyKid(expr, ExpressionContainsQuery)));
}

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

// Single-pass RFC 8259 validating JSONPath extractor (E11/E13): validates the
// entire JSON document to EOF with bounded depth (256, matching
// json_text::Validator) while capturing the exact target value span without
// allocating JVal nodes for skipped sibling subtrees.
class StreamingJsonPathMatcher {
 public:
  using Kind = json_doc::JVal::Type;

  StreamingJsonPathMatcher(SV text, std::span<const json_doc::PathSegment> segs)
      : text_(text), segs_(segs) {}

  [[nodiscard]] bool Run() {
    if (!IsValidUtf8Text(text_)) {
      return false;
    }
    pos_ = 0;
    depth_ = 0;
    found_ = false;
    target_has_escape_ = false;
    SkipSpace();
    if (!ParseValue(/*active=*/true, /*seg_idx=*/0)) {
      return false;
    }
    SkipSpace();
    return pos_ == text_.size();
  }

  [[nodiscard]] bool Found() const noexcept { return found_; }
  [[nodiscard]] Kind TargetKind() const noexcept { return target_kind_; }
  [[nodiscard]] SV TargetSpan() const noexcept { return target_span_; }
  [[nodiscard]] bool TargetHasEscape() const noexcept {
    return target_has_escape_;
  }

 private:
  static constexpr int kMaxDepth = 256;

  void SkipSpace() noexcept {
    while (pos_ < text_.size() && json_text::IsJsonSpace(text_[pos_])) {
      ++pos_;
    }
  }

  [[nodiscard]] bool Take(char c) noexcept {
    if (pos_ < text_.size() && text_[pos_] == c) {
      ++pos_;
      return true;
    }
    return false;
  }

  [[nodiscard]] bool Literal(SV word) noexcept {
    if (text_.substr(pos_, word.size()) != word) {
      return false;
    }
    pos_ += word.size();
    return true;
  }

  [[nodiscard]] bool ConsumeHex4(uint32_t* out) noexcept {
    SV tail = text_.substr(pos_);
    if (!json_text::ConsumeHex(tail, 4, out)) {
      return false;
    }
    pos_ += 4;
    return true;
  }

  [[nodiscard]] bool ConsumeDigits() noexcept {
    const size_t start = pos_;
    while (pos_ < text_.size() &&
           std::isdigit(static_cast<unsigned char>(text_[pos_])) != 0) {
      ++pos_;
    }
    return pos_ > start;
  }

  [[nodiscard]] bool ParseString(bool* has_escape = nullptr) noexcept {
    bool esc_seen = false;
    ++pos_;  // opening quote
    while (pos_ < text_.size()) {
      const char c = text_[pos_];
      if (c == '"') {
        ++pos_;
        if (has_escape != nullptr) {
          *has_escape = esc_seen;
        }
        return true;
      }
      if (static_cast<unsigned char>(c) < 0x20) {
        return false;
      }
      if (c != '\\') {
        ++pos_;
        continue;
      }
      esc_seen = true;
      if (++pos_ >= text_.size()) {
        return false;
      }
      const char esc = text_[pos_++];
      if (SV("\"\\/bfnrt").find(esc) != SV::npos) {
        continue;
      }
      if (esc != 'u') {
        return false;
      }
      uint32_t code = 0;
      if (!ConsumeHex4(&code)) {
        return false;
      }
      if (code >= 0xD800 && code <= 0xDBFF) {
        uint32_t low = 0;
        if (!Literal("\\u") || !ConsumeHex4(&low) || low < 0xDC00 ||
            low > 0xDFFF) {
          return false;
        }
      } else if (code >= 0xDC00 && code <= 0xDFFF) {
        return false;
      }
    }
    return false;
  }

  [[nodiscard]] bool ParseNumber() noexcept {
    const size_t start = pos_;
    (void)Take('-');
    if (pos_ >= text_.size() ||
        std::isdigit(static_cast<unsigned char>(text_[pos_])) == 0) {
      return false;
    }
    if (!Take('0') && !ConsumeDigits()) {
      return false;
    }
    if (Take('.') && !ConsumeDigits()) {
      return false;
    }
    if (Take('e') || Take('E')) {
      (void)(Take('+') || Take('-'));
      if (!ConsumeDigits()) {
        return false;
      }
    }
    return pos_ > start;
  }

  [[nodiscard]] bool KeyEquals(SV raw_quoted, bool has_escape,
                               SV expected) const {
    if (!has_escape) {
      return raw_quoted.substr(1, raw_quoted.size() - 2) == expected;
    }
    SV tmp = raw_quoted;
    return json_doc::ParseJsonStringToken(tmp) == expected;
  }

  [[nodiscard]] bool ParseObject(bool active,
                                 size_t seg_idx) {  // NOLINT(misc-no-recursion)
    ++pos_;
    SkipSpace();
    if (Take('}')) {
      return true;
    }
    const bool match_here =
        active && seg_idx < segs_.size() && !segs_[seg_idx].is_index;
    bool matched_first_key = false;
    while (pos_ < text_.size()) {
      SkipSpace();
      if (pos_ >= text_.size() || text_[pos_] != '"') {
        return false;
      }
      const size_t key_start = pos_;
      bool key_has_esc = false;
      if (!ParseString(&key_has_esc)) {
        return false;
      }
      const SV raw_key = text_.substr(key_start, pos_ - key_start);
      SkipSpace();
      if (!Take(':')) {
        return false;
      }
      SkipSpace();
      bool child_active = false;
      if (match_here && !matched_first_key &&
          KeyEquals(raw_key, key_has_esc, segs_[seg_idx].key)) {
        matched_first_key = true;
        child_active = true;
      }
      if (!ParseValue(child_active, child_active ? (seg_idx + 1U) : seg_idx)) {
        return false;
      }
      SkipSpace();
      if (Take('}')) {
        return true;
      }
      if (!Take(',')) {
        return false;
      }
    }
    return false;
  }

  [[nodiscard]] bool ParseArray(bool active,
                                size_t seg_idx) {  // NOLINT(misc-no-recursion)
    ++pos_;
    SkipSpace();
    if (Take(']')) {
      return true;
    }
    const bool match_here =
        active && seg_idx < segs_.size() && segs_[seg_idx].is_index;
    const int64_t want_idx = match_here ? segs_[seg_idx].index : -1;
    int64_t elem_idx = 0;
    while (pos_ < text_.size()) {
      SkipSpace();
      const bool child_active = match_here && elem_idx == want_idx;
      if (!ParseValue(child_active, child_active ? (seg_idx + 1U) : seg_idx)) {
        return false;
      }
      ++elem_idx;
      SkipSpace();
      if (Take(']')) {
        return true;
      }
      if (!Take(',')) {
        return false;
      }
    }
    return false;
  }

  [[nodiscard]] bool ParseValue(bool active,
                                size_t seg_idx) {  // NOLINT(misc-no-recursion)
    if (depth_ >= kMaxDepth) {
      return false;
    }
    ++depth_;
    const size_t start = pos_;
    const bool capture = active && seg_idx == segs_.size();
    bool ok = false;
    Kind kind = Kind::kNull;
    bool str_esc = false;
    if (pos_ < text_.size()) {
      const char c = text_[pos_];
      if (c == '{') {
        kind = Kind::kObj;
        ok = ParseObject(active && !capture, seg_idx);
      } else if (c == '[') {
        kind = Kind::kArr;
        ok = ParseArray(active && !capture, seg_idx);
      } else if (c == '"') {
        kind = Kind::kStr;
        ok = ParseString(&str_esc);
      } else if (c == 't') {
        kind = Kind::kBool;
        ok = Literal("true");
      } else if (c == 'f') {
        kind = Kind::kBool;
        ok = Literal("false");
      } else if (c == 'n') {
        kind = Kind::kNull;
        ok = Literal("null");
      } else {
        kind = Kind::kNum;
        ok = ParseNumber();
      }
    }
    --depth_;
    if (ok && capture) {
      found_ = true;
      target_kind_ = kind;
      target_span_ = text_.substr(start, pos_ - start);
      target_has_escape_ = str_esc;
    }
    return ok;
  }

  SV text_;
  std::span<const json_doc::PathSegment> segs_;
  size_t pos_{0};
  int depth_{0};
  bool found_{false};
  Kind target_kind_{Kind::kNull};
  SV target_span_{};
  bool target_has_escape_{false};
};

}  // namespace

SOV EvaluateJsonFunctionCall(SV func_name, SV json_str, SV path_str,
                             bool is_json_input) {
  using JV = json_doc::JVal;
  const std::string name = AsciiToLower(func_name);
  const auto segments = json_doc::ParsePathSegments(path_str);
  if (!segments) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Invalid JSONPath: " + std::string(path_str));
  }
  StreamingJsonPathMatcher matcher(json_str, *segments);
  if (!matcher.Run()) {
    return JsonNestingExceedsDepth(json_str, 256)
               ? SOV(StatusError(
                     StatusCode::kInvalidArgument,
                     "JSON parsing failed due to deeply nested array/object"))
               : SOV(Value{});
  }
  if (name == "json_exists") {
    return Value(matcher.Found());
  }
  if (!matcher.Found()) {
    return Value{};
  }
  const JV::Type kind = matcher.TargetKind();
  const SV span = matcher.TargetSpan();
  if (WordIn(" json_extract_array json_query_array json_value_array "
             "json_extract_string_array ",
             name)) {
    if (kind != JV::kArr) {
      return Value{};
    }
    SV sub = span;
    const JV arr_val = json_doc::ParseJsonSimple(sub);
    const bool scalar =
        name == "json_value_array" || name == "json_extract_string_array";
    std::vector<Value> elems;
    elems.reserve(arr_val.arr.size());
    for (const auto& it : arr_val.arr) {
      if (it) {
        elems.push_back(!scalar ? Value(std::string(it->canonical()))
                        : it->type == JV::kNull ? Value{}
                        : it->type == JV::kStr  ? Value(std::string(it->str))
                                                : Value(std::string(it->raw)));
      }
    }
    return Value::Array(std::move(elems), "STRING");
  }
  if (name == "json_value" || name == "json_extract_scalar") {
    if (kind == JV::kNull || kind == JV::kArr || kind == JV::kObj) {
      return Value{};
    }
    if (kind == JV::kStr) {
      if (!matcher.TargetHasEscape()) {
        return Value(std::string(span.substr(1, span.size() - 2)));
      }
      SV sub = span;
      return Value(json_doc::ParseJsonStringToken(sub));
    }
    return Value(std::string(span));
  }
  if (!is_json_input && kind == JV::kNull) {
    return Value{};
  }
  if (kind == JV::kNull || kind == JV::kBool || kind == JV::kNum ||
      (kind == JV::kStr && !matcher.TargetHasEscape())) {
    Value out{std::string(span)};
    return is_json_input ? out.WithJson() : out;
  }
  SV sub = span;
  const JV parsed = json_doc::ParseJsonSimple(sub);
  Value out(std::string(parsed.canonical()));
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
  if (!SamePrintedExpression(l, r)) {
    return false;
  }
  if (HasType(l, TT::kConstantValue) && HasType(r, TT::kConstantValue)) {
    const Value& lv = CVal(l);
    const Value& rv = CVal(r);
    return lv.type == rv.type && lv.IsUnsigned() == rv.IsUnsigned() &&
           lv.IsJson() == rv.IsJson() && lv.Collation() == rv.Collation();
  }
  if (HasType(l, TT::kCaseExp) && HasType(r, TT::kCaseExp)) {
    return l->AsCaseExpression().IsFromIf() == r->AsCaseExpression().IsFromIf();
  }
  return true;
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
  return t == VT::kInt64 || t == VT::kDouble || t == VT::kNumeric ||
         t == VT::kDate || t == VT::kVarChar || t == VT::kBytes ||
         t == VT::kTimestamp || t == VT::kDatetime || t == VT::kTime ||
         t == VT::kInterval;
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
  const auto num = [](VT t) {
    return t == VT::kInt64 || t == VT::kDouble || t == VT::kNumeric;
  };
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
           a.type == VT::kTime || a.type == VT::kInterval ||
           a.type == VT::kBytes)) ||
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
enum class SBResolveMode : uint8_t {
  kTotal,       // Exact type AND proven non-throwing (safe for NoThrow).
  kStaticType,  // Pure static result type (may still throw at runtime).
};

OSB ResolveUnSB(const UnaryExpression& un, const SB& ct, SBResolveMode mode) {
  const UO op = un.Op();
  if (ct.is_constant) {
    if (auto folded = FoldSB(TryEvaluateUnary(op, ct.const_val));
        folded || mode == SBResolveMode::kTotal) {
      return folded;
    }
  }
  if (op == UO::kIsNull || op == UO::kIsNotNull) {
    return BoolSB();
  }
  if (IsBoolUnary(op)) {
    return (ct.is_boolean || ct.type == VT::kNull) ? OSB(BoolSB())
                                                   : std::nullopt;
  }
  if (op == UO::kMinus) {
    if (ct.type == VT::kDouble || ct.type == VT::kNull) {
      return MakeSB(ct.type);
    }
    if (mode == SBResolveMode::kStaticType &&
        ((ct.type == VT::kInt64 && !ct.is_unsigned) ||
         ct.type == VT::kNumeric)) {
      return MakeSB(ct.type);
    }
    return std::nullopt;
  }
  return (op == UO::kBitwiseNot &&
          (ct.type == VT::kInt64 || ct.type == VT::kNull))
             ? OSB(MakeSB(ct.type, false, ct.is_unsigned))
             : std::nullopt;
}
OSB ResolveBinSB(const BinaryExpression& bin, const SB& lt, const SB& rt,
                 SBResolveMode mode) {
  const BO op = bin.Op();
  if (lt.is_constant && rt.is_constant) {
    if (auto folded = FoldSB(TryEvaluateBinary(op, lt.const_val, rt.const_val));
        folded || mode == SBResolveMode::kTotal) {
      return folded;
    }
  }
  if (IsBoolBin(op)) {
    return (lt.is_boolean && rt.is_boolean) ? OSB(BoolSB()) : std::nullopt;
  }
  if (IsCmpOrDistinct(op)) {
    return SBComparable(lt, rt) ? OSB(BoolSB()) : std::nullopt;
  }
  if ((op == BO::kAdd || op == BO::kSubtract || op == BO::kMultiply) &&
      lt.type == VT::kInt64 && rt.type == VT::kInt64 && !lt.is_unsigned &&
      !rt.is_unsigned) {
    int64_t lv = 0, rv = 0;
    const bool has_l = lt.is_constant && AsI64C(bin.Left(), &lv);
    const bool has_r = rt.is_constant && AsI64C(bin.Right(), &rv);
    if ((op == BO::kAdd && ((has_l && lv == 0) || (has_r && rv == 0))) ||
        (op == BO::kSubtract && has_r && rv == 0) ||
        (op == BO::kMultiply && ((has_l && (lv == 0 || lv == 1)) ||
                                 (has_r && (rv == 0 || rv == 1))))) {
      return MakeSB(VT::kInt64);
    }
  }
  if (op == BO::kDivide &&
      (lt.type == VT::kNull ||
       (!lt.is_boolean && (lt.type == VT::kInt64 || lt.type == VT::kDouble))) &&
      !rt.is_boolean && rt.is_constant && !HasParam(bin.Right()) &&
      !rt.const_val.IsNull()) {
    // INT64/UINT64/DOUBLE `/` promotes to EvalDoubleArith (FLOAT64). A finite
    // divisor with |c| >= 1 (excluding signed -1 to preserve hard-throw guards
    // on integer-style `/ -1`) cannot divide by zero or overflow a finite LHS.
    const bool safe_int_div =
        rt.const_val.type == VT::kInt64 &&
        (rt.const_val.IsUnsigned()
             ? static_cast<uint64_t>(rt.const_val.value.int_value) != 0
             : (rt.const_val.value.int_value != 0 &&
                rt.const_val.value.int_value != -1));
    const bool safe_dbl_div = rt.const_val.type == VT::kDouble &&
                              std::isfinite(rt.const_val.value.double_value) &&
                              std::abs(rt.const_val.value.double_value) >= 1.0;
    if (safe_int_div || safe_dbl_div) {
      return MakeSB(VT::kDouble);
    }
  }
  if (mode == SBResolveMode::kStaticType) {
    const auto is_num = [](VT t) {
      return t == VT::kInt64 || t == VT::kDouble || t == VT::kNumeric ||
             t == VT::kNull;
    };
    const bool add_sub = op == BO::kAdd || op == BO::kSubtract;
    if (add_sub || op == BO::kMultiply) {
      if (lt.type == VT::kInt64 && rt.type == VT::kInt64 &&
          lt.is_unsigned == rt.is_unsigned) {
        return MakeSB(VT::kInt64, false, lt.is_unsigned);
      }
      if (is_num(lt.type) && is_num(rt.type)) {
        if (lt.type == VT::kDouble || rt.type == VT::kDouble) {
          return MakeSB(VT::kDouble);
        }
        if (lt.type == VT::kNumeric || rt.type == VT::kNumeric) {
          return MakeSB(VT::kNumeric);
        }
      }
      if (add_sub) {
        const auto is_signed_i64 = [](const SB& s) {
          return s.type == VT::kInt64 && !s.is_unsigned;
        };
        if ((lt.type == VT::kDate && is_signed_i64(rt)) ||
            (op == BO::kAdd && is_signed_i64(lt) && rt.type == VT::kDate) ||
            (lt.type == VT::kDate && rt.type == VT::kInterval) ||
            (op == BO::kAdd && lt.type == VT::kInterval &&
             rt.type == VT::kDate)) {
          return MakeSB(VT::kDate);
        }
        if (lt.type == VT::kInterval && rt.type == VT::kInterval) {
          return MakeSB(VT::kInterval);
        }
      } else {
        if ((lt.type == VT::kInterval && rt.type == VT::kInt64) ||
            (lt.type == VT::kInt64 && rt.type == VT::kInterval)) {
          return MakeSB(VT::kInterval);
        }
      }
    }
    if (op == BO::kDivide && is_num(lt.type) && is_num(rt.type)) {
      const bool has_dbl = lt.type == VT::kDouble || rt.type == VT::kDouble;
      const bool has_num = lt.type == VT::kNumeric || rt.type == VT::kNumeric;
      return MakeSB(has_num && !has_dbl ? VT::kNumeric : VT::kDouble);
    }
    if ((op == BO::kLike || op == BO::kNotLike) && IsStrSB(lt) && IsStrSB(rt)) {
      return BoolSB();
    }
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
OSB ResolveCastStaticSB(const CastExpression& cast, const SB* child_sb) {
  std::string u = AsciiToUpper(cast.TargetTypeName());
  if (u.starts_with("ARRAY<")) {
    return MakeSB(VT::kArray);
  }
  if (const size_t p = u.find('('); p != kNpos) {
    u.resize(p);
  }
  if (u == "BOOL" || u == "BOOLEAN") {
    return BoolSB();
  }
  if (WordIn(" int64 bigint int integer int32 smallint tinyint ",
             AsciiToLower(u))) {
    return MakeSB(VT::kInt64);
  }
  if (u == "UINT64" || u == "UINT32") {
    return MakeSB(VT::kInt64, false, true);
  }
  if (WordIn(" float64 double float float32 real ", AsciiToLower(u))) {
    return MakeSB(VT::kDouble);
  }
  if (WordIn(" numeric bignumeric decimal bigdecimal ", AsciiToLower(u))) {
    return MakeSB(VT::kNumeric);
  }
  if (u == "BYTES" || u == "BYTES FORMAT HEX" || u == "BYTES FORMAT BASE64") {
    return MakeSB(VT::kBytes);
  }
  if (u == "STRING" || u == "VARCHAR" || u == "CHAR" || u == "TEXT" ||
      u == "STRING FORMAT HEX" || u == "STRING FORMAT BASE64") {
    const Collation coll =
        (child_sb != nullptr && child_sb->type == VT::kVarChar &&
         !child_sb->is_json)
            ? child_sb->collation
            : Collation::kNone;
    return StrSB(coll);
  }
  if (u == "DATE") return MakeSB(VT::kDate);
  if (u == "TIMESTAMP") return MakeSB(VT::kTimestamp);
  if (u == "DATETIME") return MakeSB(VT::kDatetime);
  if (u == "TIME") return MakeSB(VT::kTime);
  if (u == "INTERVAL") return MakeSB(VT::kInterval);
  return std::nullopt;
}
OSB ResolveFnSB(const E& expr, const FunctionCallExpression& fn,
                const std::vector<SB>& ats, SBResolveMode mode) {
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
    if (mode == SBResolveMode::kStaticType && IsStrSB(ats[0]) &&
        (ats[1].type == VT::kInt64 || ats[1].type == VT::kNull) &&
        (ats.size() == 2 || ats[2].type == VT::kInt64 ||
         ats[2].type == VT::kNull)) {
      return StrSB(ats[0].collation);
    }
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
  if (ats.size() == 1 && ats[0].type == VT::kBytes &&
      WordIn(" length byte_length octet_length ", name)) {
    return MakeSB(VT::kInt64);
  }
  if (ats.size() == 2 && WordIn(" trim ltrim rtrim ", name)) {
    if (IsStrSB(ats[0]) && IsStrSB(ats[1]) &&
        (mode == SBResolveMode::kStaticType ||
         (NoCISB(ats[0]) && NoCISB(ats[1])))) {
      return StrSB(Collation::kNone);
    }
    const bool b0 = ats[0].type == VT::kBytes || ats[0].type == VT::kNull;
    const bool b1 = ats[1].type == VT::kBytes || ats[1].type == VT::kNull;
    if (b0 && b1) {
      return MakeSB(VT::kBytes);
    }
  }
  if (ats.size() == 1) {
    const VT t0 = ats[0].type;
    const bool num_or_null = t0 == VT::kInt64 || t0 == VT::kDouble ||
                             t0 == VT::kNumeric || t0 == VT::kNull;
    if (name == "abs" && (t0 == VT::kDouble || t0 == VT::kNull ||
                          (t0 == VT::kInt64 && ats[0].is_unsigned))) {
      return MakeSB(t0, false, ats[0].is_unsigned);
    }
    if (name == "sign" && num_or_null) {
      return MakeSB(t0);
    }
    if (name == "safe_negate" && num_or_null) {
      return t0 == VT::kNull ? NullBoolSB()
                             : MakeSB(t0, false, ats[0].is_unsigned);
    }
    if ((name == "is_nan" || name == "is_inf") && num_or_null) {
      return BoolSB();
    }
    if (name == "bit_count" && (t0 == VT::kInt64 || t0 == VT::kNull)) {
      return MakeSB(VT::kInt64);
    }
    if (WordIn(" floor ceil ceiling ", name) &&
        (t0 == VT::kDouble || t0 == VT::kInt64 || t0 == VT::kNull)) {
      return MakeSB(t0, false, ats[0].is_unsigned);
    }
  }
  if (name == "ieee_divide" && ats.size() == 2) {
    const auto fp_in = [](VT t) {
      return t == VT::kInt64 || t == VT::kDouble || t == VT::kNull;
    };
    if (fp_in(ats[0].type) && fp_in(ats[1].type)) {
      return MakeSB(VT::kDouble);
    }
  }
  if (ats.size() == 2 &&
      WordIn(" safe_add safe_subtract safe_multiply safe_divide ", name)) {
    const VT t0 = ats[0].type, t1 = ats[1].type;
    const auto num_or_null = [](VT t) {
      return t == VT::kInt64 || t == VT::kDouble || t == VT::kNumeric ||
             t == VT::kNull;
    };
    if (num_or_null(t0) && num_or_null(t1)) {
      if (t0 == VT::kNull || t1 == VT::kNull) {
        return NullBoolSB();
      }
      if (t0 == VT::kDouble || t1 == VT::kDouble || name == "safe_divide") {
        return (name == "safe_divide" && t0 != VT::kDouble &&
                t1 != VT::kDouble && (t0 == VT::kNumeric || t1 == VT::kNumeric))
                   ? MakeSB(VT::kNumeric)
                   : MakeSB(VT::kDouble);
      }
      if (t0 == VT::kNumeric || t1 == VT::kNumeric) {
        return MakeSB(VT::kNumeric);
      }
      // Mixed INT64/UINT64 sign depends on the runtime result value.
      if (ats[0].is_unsigned != ats[1].is_unsigned) {
        return std::nullopt;
      }
      return MakeSB(VT::kInt64, false, ats[0].is_unsigned);
    }
  }
  if ((name == "starts_with" || name == "ends_with") && ats.size() == 2 &&
      IsStrSB(ats[0]) && IsStrSB(ats[1]) && NoCISB(ats[0]) && NoCISB(ats[1])) {
    return BoolSB();
  }
  if (ats.size() == 1 &&
      (ats[0].type == VT::kDate || ats[0].type == VT::kDatetime ||
       ats[0].type == VT::kNull) &&
      WordIn(" extract_year extract_month extract_day extract_quarter "
             "extract_dayofweek extract_dayofyear ",
             name)) {
    return ats[0].is_constant ? EvalConstSB(expr) : OSB(MakeSB(VT::kInt64));
  }
  if (ats.size() == 1 &&
      (ats[0].type == VT::kDatetime || ats[0].type == VT::kNull) &&
      WordIn(" extract_hour extract_minute extract_second ", name)) {
    return ats[0].is_constant ? EvalConstSB(expr) : OSB(MakeSB(VT::kInt64));
  }
  // Internal bitwise ops (__bit_and/__bit_or/__bit_xor) are null-propagating
  // and total on INT64/UINT64 (preserving lhs signedness; do not reject
  // is_boolean since ConstSB marks 0/1 INT64 literals as is_boolean, matching
  // ResolveUnSB kBitwiseNot).
  if (ats.size() == 2 &&
      (ats[0].type == VT::kInt64 || ats[0].type == VT::kNull) &&
      (ats[1].type == VT::kInt64 || ats[1].type == VT::kNull) &&
      WordIn(" __bit_and __bit_or __bit_xor ", name)) {
    if (ats[0].is_constant && ats[1].is_constant) {
      return EvalConstSB(expr);
    }
    if (ats[0].type == VT::kNull || ats[1].type == VT::kNull) {
      return NullBoolSB();
    }
    return MakeSB(VT::kInt64, false, ats[0].is_unsigned);
  }
  if (AllOf(ats, &SB::is_constant)) {
    if (auto folded = EvalConstSB(expr);
        folded || mode == SBResolveMode::kTotal) {
      return folded;
    }
  }
  if (mode != SBResolveMode::kStaticType) {
    return std::nullopt;
  }
  if (name == "concat") {
    if (AnyOf(ats, [](const SB& a) { return a.is_json; })) {
      return std::nullopt;
    }
    bool any_arr = false;
    bool any_bytes = false;
    for (const SB& a : ats) {
      any_arr |= a.type == VT::kArray;
      any_bytes |= a.type == VT::kBytes;
    }
    if (any_arr) {
      return MakeSB(VT::kArray);
    }
    if (any_bytes) {
      return MakeSB(VT::kBytes);
    }
    return StrSB(Collation::kNone);
  }
  if (name == "if" && ats.size() == 3) {
    OSB res;
    return (MergeSB(res, ats[1]) && MergeSB(res, ats[2]))
               ? OSB(res.value_or(NullBoolSB()))
               : std::nullopt;
  }
  if (WordIn(" round trunc truncate abs ceil ceiling floor ", name) &&
      !ats.empty()) {
    const bool ok_arity = WordIn(" round trunc truncate ", name)
                              ? (ats.size() == 1 || ats.size() == 2)
                              : (ats.size() == 1);
    const VT t0 = ats[0].type;
    if (ok_arity && (t0 == VT::kInt64 || t0 == VT::kDouble ||
                     t0 == VT::kNumeric || t0 == VT::kNull)) {
      return MakeSB(t0, false, ats[0].is_unsigned);
    }
  }
  if (name == "div" && ats.size() == 2) {
    const auto num_or_null = [](VT t) {
      return t == VT::kInt64 || t == VT::kDouble || t == VT::kNumeric ||
             t == VT::kNull;
    };
    const VT t0 = ats[0].type;
    const VT t1 = ats[1].type;
    if (num_or_null(t0) && num_or_null(t1)) {
      const bool has_dbl = t0 == VT::kDouble || t1 == VT::kDouble;
      const bool has_num = t0 == VT::kNumeric || t1 == VT::kNumeric;
      if (has_num && !has_dbl) {
        return MakeSB(VT::kNumeric);
      }
      if (!has_dbl && ats[0].is_unsigned == ats[1].is_unsigned) {
        return MakeSB(VT::kInt64, false, ats[0].is_unsigned);
      }
    }
  }
  if ((name == "date_add" || name == "date_sub") &&
      (ats.size() == 2 || ats.size() == 3)) {
    const VT t0 = ats[0].type;
    if (t0 == VT::kDate || t0 == VT::kDatetime || t0 == VT::kTimestamp) {
      return MakeSB(t0);
    }
  }
  if (name == "date_trunc" && (ats.size() == 2 || ats.size() == 3)) {
    const VT t0 = ats[0].type;
    if (t0 == VT::kDate || t0 == VT::kDatetime || t0 == VT::kTimestamp) {
      return MakeSB(t0);
    }
  }
  if (name == "datetime_trunc" && (ats.size() == 2 || ats.size() == 3) &&
      (ats[0].type == VT::kDatetime || ats[0].type == VT::kTimestamp ||
       ats[0].type == VT::kDate)) {
    return MakeSB(VT::kDatetime);
  }
  if (name == "timestamp_trunc" && (ats.size() == 2 || ats.size() == 3) &&
      (ats[0].type == VT::kTimestamp || ats[0].type == VT::kDatetime ||
       ats[0].type == VT::kDate)) {
    return MakeSB(VT::kTimestamp);
  }
  if ((name == "date_diff" || name == "datetime_diff" ||
       name == "timestamp_diff") &&
      ats.size() == 3) {
    return MakeSB(VT::kInt64);
  }
  if (name.starts_with("extract_") && (ats.size() == 1 || ats.size() == 2)) {
    const VT t0 = ats[0].type;
    if (t0 == VT::kDate || t0 == VT::kDatetime || t0 == VT::kTimestamp ||
        t0 == VT::kTime || t0 == VT::kInterval || t0 == VT::kNull) {
      if (name == "extract_date") return MakeSB(VT::kDate);
      if (name == "extract_datetime") return MakeSB(VT::kDatetime);
      if (name == "extract_time") return MakeSB(VT::kTime);
      if (name.starts_with("extract_week(") ||
          WordIn(" extract_year extract_month extract_day extract_quarter "
                 "extract_dayofweek extract_dayofyear extract_hour "
                 "extract_minute extract_second extract_week extract_isoweek "
                 "extract_isoyear extract_weekday extract_microsecond "
                 "extract_millisecond extract_nanosecond ",
                 name)) {
        return MakeSB(VT::kInt64);
      }
    }
  }
  if (WordIn(" left right replace reverse lpad rpad repeat ", name) &&
      !ats.empty()) {
    if (ats[0].type == VT::kBytes) {
      return MakeSB(VT::kBytes);
    }
    if (IsStrSB(ats[0])) {
      return StrSB(Collation::kNone);
    }
  }
  return std::nullopt;
}

// Lean proof: lean/TinylambOpt/Optimizer/PredicateAndRelationalLowering.lean

struct ColLookupRef {
  const void* ctx{nullptr};
  const Column* (*fn)(const void*, const ColumnName&){nullptr};
  [[nodiscard]] const Column* operator()(const ColumnName& col) const {
    return fn != nullptr ? fn(ctx, col) : nullptr;
  }
  [[nodiscard]] static ColLookupRef FromSchema(const Schema& schema) noexcept {
    return {&schema, [](const void* p, const ColumnName& c) {
              return FindUniqueCol(*static_cast<const Schema*>(p), c);
            }};
  }
  [[nodiscard]] static ColLookupRef FromFn(const ColumnLookupFn& cb) noexcept {
    if (!cb) {
      return {};
    }
    return {&cb, [](const void* p, const ColumnName& c) {
              return (*static_cast<const ColumnLookupFn*>(p))(c);
            }};
  }
};

OSB ResolveSBTypeWithLookup(const E& expr, ColLookupRef lookup,  // NOLINT
                            size_t depth = 0,
                            SBResolveMode mode = SBResolveMode::kTotal) {
  if (!expr || depth > 128) {
    return std::nullopt;
  }
  const auto rec = [&](const E& x) {
    return ResolveSBTypeWithLookup(x, lookup, depth + 1, mode);
  };
  switch (expr->Type()) {
    case TT::kConstantValue:
      return HasParam(expr) ? std::nullopt : ConstSB(CVal(expr));
    case TT::kColumnValue: {
      const Column* hit = lookup(AsCol(expr).GetColumnName());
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
      return ct ? ResolveUnSB(AsUn(expr), *ct, mode) : std::nullopt;
    }
    case TT::kBinaryExp: {
      const auto& bin = AsBin(expr);
      const auto lt = rec(bin.Left());
      const auto rt = rec(bin.Right());
      return (lt && rt) ? ResolveBinSB(bin, *lt, *rt, mode) : std::nullopt;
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
                      return (mode == SBResolveMode::kStaticType ||
                              rec(w.first).has_value()) &&
                             add_b(w.second);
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
      return ResolveFnSB(expr, fn, ats, mode);
    }
    case TT::kCastExp: {
      const auto cht = rec(AsCast(expr).Child());
      if (cht && cht->is_constant) {
        if (auto folded = EvalConstSB(expr);
            folded || mode == SBResolveMode::kTotal) {
          return folded;
        }
      }
      return mode == SBResolveMode::kStaticType
                 ? ResolveCastStaticSB(AsCast(expr), cht ? &*cht : nullptr)
                 : std::nullopt;
    }
    case TT::kIntervalExp:
      if (AllKids(expr, [&](const E& ch) {
            const auto cht = rec(ch);
            return cht && cht->is_constant;
          })) {
        if (auto folded = EvalConstSB(expr);
            folded || mode == SBResolveMode::kTotal) {
          return folded;
        }
      }
      return mode == SBResolveMode::kStaticType ? OSB(MakeSB(VT::kInterval))
                                                : std::nullopt;
    case TT::kArrayExp: {
      const auto& arr = AsArr(expr);
      OSB elem_type;
      bool all_const = true;
      bool same_elem_type = true;
      for (const E& el : arr.Elements()) {
        const auto et = rec(el);
        if (!et) {
          return mode == SBResolveMode::kStaticType ? OSB(MakeSB(VT::kArray))
                                                    : std::nullopt;
        }
        all_const &= et->is_constant;
        if (et->type == VT::kArray || !MergeSB(elem_type, *et)) {
          same_elem_type = false;
        }
      }
      if (!arr.ElementSqlType().empty() || !same_elem_type) {
        if (all_const && !HasParam(expr) && expr->TouchedColumns().empty() &&
            Eval0(expr).HasValue()) {
          return MakeSB(VT::kArray);
        }
        return mode == SBResolveMode::kStaticType ? OSB(MakeSB(VT::kArray))
                                                  : std::nullopt;
      }
      return MakeSB(VT::kArray);
    }
    default:
      return std::nullopt;
  }
}

// Pure static result-type resolution (may still throw at runtime). Use ONLY
// in callers that never drop, duplicate, or reorder `expr` without checking
// SafeDup / NoThrow / ResolveSBType separately.
OSB ResolveStaticType(const E& expr, const Schema& schema, size_t depth = 0) {
  return ResolveSBTypeWithLookup(expr, ColLookupRef::FromSchema(schema), depth,
                                 SBResolveMode::kStaticType);
}

// Totality + exact-type proof: returns a value only when `expr` is proven free
// of catchable SQL errors under `schema`.
OSB ResolveSBType(const E& expr, const Schema& schema, size_t depth = 0) {
  return ResolveSBTypeWithLookup(expr, ColLookupRef::FromSchema(schema), depth,
                                 SBResolveMode::kTotal);
}

bool NoThrowWithLookup(const E& expr,  // NOLINT(misc-no-recursion)
                       ColLookupRef lookup) {
  if (!expr) {
    return false;
  }
  if (ResolveSBTypeWithLookup(expr, lookup)) {
    return true;
  }
  switch (expr->Type()) {
    case TT::kConstantValue:
    case TT::kColumnValue:
      return true;
    case TT::kBinaryExp: {
      const auto& b = AsBin(expr);
      return (IsCmpOrDistinct(b.Op()) || IsBoolBin(b.Op())) &&
             NoThrowWithLookup(b.Left(), lookup) &&
             NoThrowWithLookup(b.Right(), lookup) && IsConst(b.Left()) &&
             IsConst(b.Right()) &&
             TryEvaluateBinary(b.Op(), CVal(b.Left()), CVal(b.Right()))
                 .HasValue();
    }
    case TT::kUnaryExp:
      return (AsUn(expr).Op() == UO::kIsNull ||
              AsUn(expr).Op() == UO::kIsNotNull) &&
             NoThrowWithLookup(AsUn(expr).Child(), lookup);
    case TT::kInExp: {
      const auto& in = AsIn(expr);
      if (!NoThrowWithLookup(in.child_, lookup) || !IsConst(in.child_)) {
        return NoThrowWithLookup(in.child_, lookup) && in.list_.empty();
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
bool NoThrow(const E& expr) {
  return NoThrowWithLookup(expr, ColLookupRef::FromSchema(CurS()));
}
EffectSummary SummarizeEffectsWithLookup(const E& expr, ColLookupRef lookup) {
  EffectSummary out;
  if (!expr) {
    return out;
  }
  CollectEffectFlags(expr, &out);
  out.is_deterministic = out.volatility == Volatility::kImmutable &&
                         !out.has_query && !out.has_aggregate &&
                         !out.has_window && !out.has_lambda;
  const bool no_throw = NoThrowWithLookup(expr, lookup);
  out.may_throw = !no_throw;
  out.error_class = no_throw ? ErrorClass::kTotal : ErrorClass::kDataError;
  return out;
}
bool ConstantBool(const E& expr, bool* value) {
  if (!IsConst(expr) || !IsBoolInt64(CVal(expr))) {
    return false;
  }
  *value = CVal(expr).value.int_value != 0;
  return true;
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

EffectSummary SummarizeEffects(const E& expr, const Schema* schema) {
  return SummarizeEffectsWithLookup(
      expr, ColLookupRef::FromSchema(schema != nullptr ? *schema : CurS()));
}
EffectSummary SummarizeEffects(const E& expr, const ColumnLookupFn& lookup) {
  return SummarizeEffectsWithLookup(expr, ColLookupRef::FromFn(lookup));
}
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
ScopedActiveRewriteSchema::ScopedActiveRewriteSchema(const Schema* schema,
                                                     bool trust_not_null)
    : saved_(g_active_rewrite_schema),
      saved_trust_not_null_(g_active_trust_not_null) {
  g_active_rewrite_schema = schema;
  g_active_trust_not_null = trust_not_null;
}
ScopedActiveRewriteSchema::~ScopedActiveRewriteSchema() {
  g_active_rewrite_schema = saved_;
  g_active_trust_not_null = saved_trust_not_null_;
}
ScopedExpressionRuleTrace::ScopedExpressionRuleTrace(
    std::unordered_set<std::string>* out) noexcept
    : saved_(g_active_expr_rule_trace) {
  g_active_expr_rule_trace = out;
}
ScopedExpressionRuleTrace::~ScopedExpressionRuleTrace() noexcept {
  g_active_expr_rule_trace = saved_;
}
bool SafeToReduceEvaluationCountWithSchema(const E& expr,
                                           const Schema& schema) {
  const ScopedActiveRewriteSchema scope(&schema);
  return SafeToReduceEvaluationCount(expr);
}

namespace {

bool SafeDup(const E& e) { return SafeToReduceEvaluationCount(e); }

// True when `e` cannot evaluate to NULL (it may still throw; callers that drop
// evaluation must also check NoThrow/SafeDup). Column::IsNotNull() is trusted
// only when the caller opted in via trust_not_null=true, because outer-join
// schemas built with Schema::operator+ preserve NOT NULL / PRIMARY KEY bits on
// null-supplying columns.
bool IsProvenNotNull(const E& e, size_t depth = 0) {  // NOLINT
  if (!e || depth > 32) {
    return false;
  }
  switch (e->Type()) {
    case TT::kConstantValue:
      return IsConst(e) && !CVal(e).IsNull();
    case TT::kUnaryExp: {
      const UO op = AsUn(e).Op();
      return op == UO::kIsNull || op == UO::kIsNotNull || op == UO::kIsTrue ||
             op == UO::kIsNotTrue || op == UO::kIsFalse ||
             op == UO::kIsNotFalse;
    }
    case TT::kBinaryExp: {
      const BO op = AsBin(e).Op();
      return op == BO::kIsDistinctFrom || op == BO::kIsNotDistinctFrom;
    }
    case TT::kFunctionCallExp: {
      const auto& fn = AsFn(e);
      const auto& args = fn.Args();
      const bool is_coal = (IdEq(fn.FuncName(), "coalesce") && !args.empty()) ||
                           (IdEq(fn.FuncName(), "ifnull") && args.size() == 2);
      if (!is_coal) {
        return false;
      }
      return AnyOf(args,
                   [&](const E& a) { return IsProvenNotNull(a, depth + 1); });
    }
    case TT::kColumnValue: {
      if (!g_active_trust_not_null) {
        return false;
      }
      const Schema* s = NEmpS();
      const Column* col =
          s != nullptr ? FindUniqueCol(*s, AsCol(e).GetColumnName()) : nullptr;
      return col != nullptr && col->IsNotNull();
    }
    default:
      return false;
  }
}

bool CaseMayCoerceVarcharToDate(const CaseExpression& c);
std::optional<UO> ComplementUnaryPredicate(UO op) noexcept;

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
  return FoldedConstantExp(expr, value);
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
  const auto r = s != nullptr ? ResolveStaticType(input, *s) : OSB{};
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
    if (const auto sb = ResolveStaticType(e, *s);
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
                            CVal(w.second).type != CVal(c.else_clause_).type);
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
size_t CountAstNodesCapped(const E& expr,  // NOLINT(misc-no-recursion)
                           size_t cap) {
  if (!expr || cap == 0) {
    return 0;
  }
  size_t count = 1;
  (void)EachKid(expr, [&](const E& ch) {
    if (count >= cap) {
      return false;
    }
    count += CountAstNodesCapped(ch, cap - count);
    return count < cap;
  });
  return count;
}

E R_ExpandBetween(const E& e) {
  const auto& fn = AsFn(e);
  if (fn.FuncId() != ScalarFunctionId::kInternalBetween ||
      fn.Args().size() != 3) {
    return {};
  }
  const E& x = fn.Args()[0];
  const E& lo = fn.Args()[1];
  const E& hi = fn.Args()[2];
  if (!x || !lo || !hi || !SafeDup(x) || HasParam(x)) {
    return {};
  }
  // Bound probe duplication so nested BETWEEN cannot blow up AST size as 2^N.
  constexpr size_t kMaxExpandBetweenProbeNodes = 12;
  if (CountAstNodesCapped(x, kMaxExpandBetweenProbeNodes + 1) >
      kMaxExpandBetweenProbeNodes) {
    return {};
  }
  const auto all_cols_in_schema = [](const E& expr, const Schema& schema) {
    return AllOf(expr->TouchedColumns(), [&](const ColumnName& col) {
      return FindUniqueCol(schema, col) != nullptr;
    });
  };
  const Schema* s = NEmpS();
  // BinaryExpression resolves implicit-vs-explicit collation conflicts via
  // ResolveComparisonOperandCollations, whereas __between does not; fail
  // closed when expansion could change collation-override behavior, including
  // on empty or partial schemas missing referenced columns.
  if (s != nullptr && all_cols_in_schema(x, *s) && all_cols_in_schema(lo, *s) &&
      all_cols_in_schema(hi, *s)) {
    if (EncodeBinaryCollationOverride(x.get(), lo.get(), *s) != 0 ||
        EncodeBinaryCollationOverride(x.get(), hi.get(), *s) != 0) {
      return {};
    }
  } else if (HasExplicitCollation(x.get()) || HasExplicitCollation(lo.get()) ||
             HasExplicitCollation(hi.get())) {
    return {};
  }
  return Bin(Bin(x, BO::kGreaterThanEquals, lo), BO::kAnd,
             Bin(x, BO::kLessThanEquals, hi));
}
E R_SimpIn(const E& e) {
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
  if (items.size() == 1) {
    if (IsNullC(items.front())) {
      if (NoThrow(in.child_)) {
        return Lit();
      }
    } else {
      const auto nsc = [](const E& op) {
        return IsConst(op) && CVal(op).type != VT::kVarChar;
      };
      const auto compatible_str_singleton = [](const E& c_exp,
                                               const E& o_exp) -> bool {
        if (!IsConst(c_exp) || HasParam(c_exp) || HasParam(o_exp) ||
            CVal(c_exp).IsNull() || CVal(c_exp).type != VT::kVarChar ||
            CVal(c_exp).IsJson()) {
          return false;
        }
        const Schema* s = NEmpS();
        if (s == nullptr) {
          return false;
        }
        const OSB os = ResolveStaticType(o_exp, *s);
        if (!os || os->type != VT::kVarChar || os->is_json) {
          return false;
        }
        const Collation lc = CollationOf(CVal(c_exp));
        return lc == Collation::kNone && !CVal(c_exp).IsCaseInsensitive();
      };
      if (nsc(in.child_) || nsc(items.front()) ||
          compatible_str_singleton(items.front(), in.child_) ||
          compatible_str_singleton(in.child_, items.front())) {
        return Bin(in.child_, BO::kEquals, items.front());
      }
    }
  }
  return changed ? InExp(in.child_, std::move(items)) : E{};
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
      if (SafeDup(cond) &&
          AnyOf(clauses, [&](const auto& p) { return Same(p.first, cond); })) {
        changed = true;
        continue;
      }
      clauses.emplace_back(cond, res);
      continue;
    }
    changed = true;
    if (!CVal(cond).IsNull() && CVal(cond).Truthy()) {
      otherwise = res;
      break;
    }
  }
  const Schema& ts = CurS();
  const TT ot = ResType(expr, ts);
  // Flatten nested searched CASE inside ELSE when both share a concrete
  // non-NUMERIC result type and neither can trigger VARCHAR->temporal coercion.
  if (!clauses.empty() && otherwise && HasType(otherwise, TT::kCaseExp) &&
      ot != TT::kInvalid && ot != TT::kNumeric &&
      ResType(otherwise, ts) == ot && !CaseMayCoerceVarcharToDate(src) &&
      !CaseMayCoerceVarcharToDate(AsCase(otherwise))) {
    const E inner_holder = otherwise;
    const auto& inner = AsCase(inner_holder);
    for (const auto& [ic, ir] : inner.when_clauses_) {
      if (SafeDup(ic) &&
          AnyOf(clauses, [&](const auto& p) { return Same(p.first, ic); })) {
        continue;
      }
      clauses.emplace_back(ic, ir);
    }
    otherwise = inner.else_clause_;
    changed = true;
  }
  // CASE WHEN c THEN TRUE ELSE FALSE END -> c IS TRUE (and negated -> IS NOT
  // TRUE) for strictly boolean c with plain 0/1 literals.
  E bool_simp;
  if (clauses.size() == 1 && otherwise && clauses[0].first &&
      !NonBool(clauses[0].first)) {
    bool tv = false;
    bool ev = false;
    if (ConstantBool(clauses[0].second, &tv) && ConstantBool(otherwise, &ev) &&
        tv != ev && CVal(clauses[0].second).Collation() == 0 &&
        CVal(otherwise).Collation() == 0) {
      const E& c = clauses[0].first;
      if (HasType(c, TT::kUnaryExp)) {
        if (const auto comp = ComplementUnaryPredicate(AsUn(c).Op());
            comp.has_value()) {
          bool_simp = tv ? c : Un(AsUn(c).Child(), *comp);
        }
      }
      if (!bool_simp) {
        bool_simp = Un(c, tv ? UO::kIsTrue : UO::kIsNotTrue);
      }
      changed = true;
    }
  }
  if (!changed) {
    return {};
  }
  E simp = bool_simp ? std::move(bool_simp)
           : clauses.empty()
               ? (otherwise ? otherwise : Lit())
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
E R_DblNeg(const E& c) { return (c && !NonNum(c) && IsDbl(c)) ? c : E{}; }
E R_UnifCase(const E& e) {
  return CaseMatchesElse(AsCase(e)) ? AsCase(e).else_clause_ : E{};
}
bool IsTemporalType(TT t) {
  return t == TT::kDate || t == TT::kTimestamp || t == TT::kDatetime ||
         t == TT::kTime;
}
bool IsBranchWrapper(const E& node) {
  if (!node) {
    return false;
  }
  if (HasType(node, TT::kCaseExp)) {
    return true;
  }
  if (!HasType(node, TT::kFunctionCallExp)) {
    return false;
  }
  const auto& fn = AsFn(node);
  const std::string& nm = fn.FuncName();
  const auto& args = fn.Args();
  return (WordIn(" coalesce ifnull greatest least iferror nullif nulliferror ",
                 nm) &&
          !args.empty()) ||
         (nm == "if" && args.size() >= 3);
}
bool AllWrapperLeavesTemporalOrNull(const E& node,  // NOLINT(misc-no-recursion)
                                    TT target, const Schema& ts,
                                    size_t depth = 0) {
  if (!node || depth > 64) {
    return false;
  }
  if (IsBranchWrapper(node)) {
    return !AnyWrapperBranch(node, [&](const E& ch) {
      return !AllWrapperLeavesTemporalOrNull(ch, target, ts, depth + 1);
    });
  }
  return IsNullC(node) || ResType(node, ts) == target;
}
bool HasUnresolvedWrapperLeaf(const E& node,  // NOLINT(misc-no-recursion)
                              const Schema& ts, size_t depth = 0) {
  if (!node || depth > 64) {
    return true;
  }
  if (IsBranchWrapper(node)) {
    return AnyWrapperBranch(node, [&](const E& ch) {
      return HasUnresolvedWrapperLeaf(ch, ts, depth + 1);
    });
  }
  return !IsNullC(node) && ResType(node, ts) == TT::kInvalid;
}
bool IsExactSameBranch(const E& a, const E& b) {
  if (!Same(a, b)) {
    return false;
  }
  if (HasType(a, TT::kConstantValue) && HasType(b, TT::kConstantValue)) {
    const Value& av = CVal(a);
    const Value& bv = CVal(b);
    if (av.type == VT::kDouble && bv.type == VT::kDouble &&
        std::signbit(av.value.double_value) !=
            std::signbit(bv.value.double_value)) {
      return false;
    }
  }
  return true;
}
E R_SimpIf(const E& expr) {
  const auto& fn = AsFn(expr);
  if (fn.FuncId() != ScalarFunctionId::kIf || fn.Args().size() != 3) {
    return {};
  }
  const E& cond = fn.Args()[0];
  const E& then_e = fn.Args()[1];
  const E& else_e = fn.Args()[2];
  if (!cond || !then_e || !else_e) {
    return {};
  }
  // Identical branches: IF(c, x, x) -> x when `c` is pure and cannot throw.
  // Checked before constant-condition folding so IF(TRUE, x, x) still folds
  // without a schema; `x` is never compared to itself, preserving NULL, NaN,
  // and single-evaluation volatile/throwing branches.
  if (IsExactSameBranch(then_e, else_e) && NoThrow(cond) && SafeDup(cond)) {
    return then_e;
  }
  const Schema& ts = CurS();
  const auto is_int = [](TT t) {
    return t == TT::kBigInt || t == TT::kInteger;
  };
  const auto is_num = [&](TT t) {
    return is_int(t) || t == TT::kNumeric || t == TT::kDouble;
  };
  const TT ot = ResType(expr, ts);
  const TT tt = ResType(then_e, ts);
  const TT et = ResType(else_e, ts);
  // Constant condition: IF(truthy, a, b) -> a, IF(falsy/NULL, a, b) -> b,
  // preserving IfBranchesPromotedType / NormalizeIfBranch coercion and typed
  // NULLs without dropping an unknown-type sibling that may widen a numeric
  // branch when no schema is attached.
  if (IsConst(cond)) {
    const Value& cv = CVal(cond);
    const bool take_then = !cv.IsNull() && cv.Truthy();
    const E& taken = take_then ? then_e : else_e;
    const E& dropped = take_then ? else_e : then_e;
    const TT st = take_then ? tt : et;
    const TT dt = take_then ? et : tt;
    const bool null_c = IsNullC(taken);
    if (!IsNullC(dropped) && dt == TT::kInvalid) {
      return {};
    }
    if ((ot == TT::kDouble || ot == TT::kNumeric) && st != ot) {
      return ((is_int(st) || null_c ||
               (ot == TT::kDouble && st == TT::kNumeric)) &&
              AllBranchesNumOrNull(taken, ts))
                 ? CastExp(taken, ot == TT::kDouble ? "FLOAT64" : "NUMERIC")
                 : E{};
    }
    if (null_c && ot != TT::kInvalid) {
      return TypedNullCast(ot, Lit());
    }
    if (!null_c && ot != TT::kInvalid && st != ot &&
        !(is_int(ot) && is_int(st))) {
      return {};
    }
    return taken;
  }
  // Canonicalize to CASE WHEN cond THEN a ELSE b END so simplify_case and
  // predicate_pushdown_case apply. Unlike IF (NormalizeIfBranch only widens
  // INT64/NUMERIC/DOUBLE), CASE also parses VARCHAR against temporal types and
  // returns kInvalid for mismatched types, so only lower when the two branches
  // agree in type, are both numeric, or at least one is an untyped NULL.
  // Also walk conditional wrappers (e.g. unlowered IF/IFERROR, whose static
  // ResultType is their first non-kInvalid branch) so a nested VARCHAR leaf
  // cannot be coerced when the outer CASE resolves to a temporal type, either
  // now or later once a schema resolves a currently-unknown inner branch.
  const bool compatible_for_case = IsNullC(then_e) || IsNullC(else_e) ||
                                   (tt != TT::kInvalid && et != TT::kInvalid &&
                                    (tt == et || (is_num(tt) && is_num(et))));
  const auto branch_safe_for_case = [&](const E& branch) {
    if (IsBranchWrapper(branch) && HasUnresolvedWrapperLeaf(branch, ts)) {
      return false;
    }
    return !IsTemporalType(ot) ||
           AllWrapperLeavesTemporalOrNull(branch, ot, ts);
  };
  if (!compatible_for_case || !branch_safe_for_case(then_e) ||
      !branch_safe_for_case(else_e)) {
    return {};
  }
  return CaseExp({{cond, then_e}}, else_e);
}
E LikeToCmp(const E& l, const E& pat_exp, BO target_op) {
  if (!l || !HasType(pat_exp, TT::kConstantValue) || HasParam(pat_exp) ||
      !IsPlainStr(l)) {
    return {};
  }
  const Value& p = CVal(pat_exp);
  if (p.IsNull() || p.type != VT::kVarChar || p.IsJson()) {
    return {};
  }
  const SV sv = p.value.varchar_value;
  if (!HasLikeEscape(sv)) {
    return !HasLikeWildcard(sv) ? Bin(l, target_op, pat_exp) : E{};
  }
  if (HasTrailingUnescapedBackslash(sv)) {
    return {};
  }
  const Schema* s = NEmpS();
  if (s == nullptr) {
    return {};
  }
  const OSB ls = ResolveStaticType(l, *s);
  const Collation pc = CollationOf(p);
  if (!ls || ls->type != VT::kVarChar || ls->is_json ||
      (ls->collation != Collation::kNone && pc != Collation::kNone &&
       ls->collation != pc)) {
    return {};
  }
  std::string unescaped;
  unescaped.reserve(sv.size());
  for (size_t i = 0; i < sv.size(); ++i) {
    if (sv[i] == '\\') {
      unescaped.push_back(sv[++i]);
    } else if (sv[i] == '%' || sv[i] == '_') {
      return {};
    } else {
      unescaped.push_back(sv[i]);
    }
  }
  Value lit_v(std::move(unescaped));
  if (pc != Collation::kNone) {
    lit_v = ApplyCollation(lit_v, pc);
  }
  return Bin(l, target_op, Lit(std::move(lit_v)));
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
std::optional<UO> ComplementUnaryPredicate(UO op) noexcept {
  switch (op) {
    case UO::kIsNull:
      return UO::kIsNotNull;
    case UO::kIsNotNull:
      return UO::kIsNull;
    case UO::kIsTrue:
      return UO::kIsNotTrue;
    case UO::kIsNotTrue:
      return UO::kIsTrue;
    case UO::kIsFalse:
      return UO::kIsNotFalse;
    case UO::kIsNotFalse:
      return UO::kIsFalse;
    default:
      return std::nullopt;
  }
}
E R_NotPredFold(const E& e) {
  const E& ch = AsUn(e).Child();
  if (!ch) {
    return {};
  }
  if (HasType(ch, TT::kBinaryExp)) {
    const auto& bin = AsBin(ch);
    if (bin.Op() == BO::kLike) {
      return Bin(bin.Left(), BO::kNotLike, bin.Right());
    }
    if (bin.Op() == BO::kNotLike) {
      return Bin(bin.Left(), BO::kLike, bin.Right());
    }
    return {};
  }
  if (HasType(ch, TT::kUnaryExp)) {
    if (const auto comp = ComplementUnaryPredicate(AsUn(ch).Op());
        comp.has_value()) {
      return Un(AsUn(ch).Child(), *comp);
    }
  }
  return {};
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
bool SBTypeMatchesRuntimeType(const SB& sb, TT rt) {
  if (rt == TT::kInvalid) {
    return sb.type == VT::kNull;
  }
  switch (sb.type) {
    case VT::kNull:
      return false;
    case VT::kInt64:
      return rt == TT::kBigInt || rt == TT::kInteger;
    case VT::kDouble:
      return rt == TT::kDouble;
    case VT::kNumeric:
      return rt == TT::kNumeric;
    case VT::kDate:
      return rt == TT::kDate;
    case VT::kTimestamp:
      return rt == TT::kTimestamp;
    case VT::kDatetime:
      return rt == TT::kDatetime;
    case VT::kTime:
      return rt == TT::kTime;
    case VT::kInterval:
      return rt == TT::kInterval;
    case VT::kVarChar:
      return rt == TT::kVarChar;
    case VT::kBytes:
      return rt == TT::kBytes;
    case VT::kArray:
      return rt == TT::kArray;
    default:
      return false;
  }
}
bool AllArgsShareSBType(const VE& args, const Schema& schema) {
  OSB merged;
  for (const E& a : args) {
    const OSB sb = ResolveStaticType(a, schema);
    if (!sb || !MergeSB(merged, *sb) ||
        !SBTypeMatchesRuntimeType(*sb, ResType(a, schema))) {
      return false;
    }
  }
  return true;
}
E R_CoalNullif(const E& e) {
  const auto& fn = AsFn(e);
  const bool is_coalesce = IdEq(fn.FuncName(), "coalesce");
  const bool is_ifnull = IdEq(fn.FuncName(), "ifnull") && fn.Args().size() == 2;
  if (is_coalesce || is_ifnull) {
    if (fn.Args().empty()) {
      return {};
    }
    const Schema* s = NEmpS();
    const bool can_truncate = s != nullptr && AllArgsShareSBType(fn.Args(), *s);
    VE args;
    for (const E& a : fn.Args()) {
      if (IsNullC(a) && !a->ResultType(Schema{}).IsValid()) {
        continue;
      }
      args.push_back(a);
      if (can_truncate && IsProvenNotNull(a)) {
        break;
      }
    }
    if (args.size() <= 1) {
      return args.empty() ? Lit() : args[0];
    }
    if (args.size() != fn.Args().size()) {
      return FnExp("coalesce", std::move(args));
    }
    // COALESCE/IFNULL always evaluate a[0] first and never compare values, so
    // collapsing identical pure operands (N -> 1) preserves any error from
    // a[0].
    if (fn.Args().size() >= 2 &&
        AllOf(fn.Args(), [&](const E& x) { return Same(fn.Args()[0], x); }) &&
        IsPureScalarExpr(fn.Args()[0])) {
      return fn.Args()[0];
    }
    return {};
  }
  return (IdEq(fn.FuncName(), "nullif") && fn.Args().size() == 2)
             ? SimpNullif(e, fn.Args()[0], fn.Args()[1], true)
             : E{};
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
  bool has_nonempty_untyped = false;
  VE merged;
  for (const E& el : arrays) {
    if (!HasType(el, TT::kArrayExp)) {
      return {};
    }
    const auto& arr = AsArr(el);
    std::string elem_type = arr.ElementSqlType();
    if (elem_type.empty()) {
      if (arr.Elements().empty()) {
        // Bare [] evaluates to Value::Array({}, "INT64") in TryBuildArray.
        elem_type = "INT64";
      } else {
        has_nonempty_untyped = true;
      }
    }
    if (has_nonempty_untyped && arrays.size() > 1) {
      return {};
    }
    if (!elem_type.empty()) {
      if (!et.empty() && et != elem_type) {
        return {};
      }
      et = std::move(elem_type);
    }
    merged.insert(merged.end(), arr.Elements().begin(), arr.Elements().end());
  }
  return ArrExp(std::move(merged), et);
}
std::string StaticArrayElementSqlType(const E& e) {
  if (!e) {
    return {};
  }
  if (HasType(e, TT::kArrayExp)) {
    const auto& arr = AsArr(e);
    if (arr.ElementSqlType().empty()) {
      return arr.Elements().empty() ? "INT64" : std::string{};
    }
    return std::string(TrimAsciiWhitespace(arr.ElementSqlType()));
  }
  if (HasType(e, TT::kCastExp)) {
    // Match CastExpression::ParseType / TryCastValueCore, which do not trim
    // outer whitespace on TargetTypeName().
    const std::string u = AsciiToUpper(AsCast(e).TargetTypeName());
    if (u.starts_with("ARRAY<") && u.ends_with(">")) {
      return std::string(
          TrimAsciiWhitespace(std::string_view(u).substr(6, u.size() - 7)));
    }
  }
  return {};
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
    bool has_prior_typed_arr = false;
    for (size_t i = 0; i < flat.size(); ++i) {
      const E& a = flat[i];
      const std::string a_elem = StaticArrayElementSqlType(a);
      if (is_arr(a) && AsArr(a).Elements().empty()) {
        const std::string empty_elem = AsciiToUpper(a_elem);
        const bool next_matches =
            !empty_elem.empty() && i + 1 < flat.size() &&
            AsciiToUpper(StaticArrayElementSqlType(flat[i + 1])) == empty_elem;
        if (has_prior_typed_arr || next_matches) {
          continue;
        }
      }
      has_prior_typed_arr |= !a_elem.empty();
      ne.push_back(a);
    }
    if (ne.size() != flat.size()) {
      if (ne.size() != 1) {
        return ne.empty() ? ArrExp({}) : FnExp("array_concat", std::move(ne));
      }
      const Schema* s = ActS();
      const auto r = s != nullptr ? ResolveStaticType(ne[0], *s) : OSB{};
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
  // an exact, non-coercing domain (signed INT64, DATE, TIMESTAMP, DATETIME,
  // TIME, native INTERVAL, or plain byte-ordered VARCHAR). Rejects DOUBLE
  // (2^53 rounding, NaN, -0.0), unsigned, mixed INT64/DOUBLE, DATE vs VARCHAR,
  // JSON, and und:ci.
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
        sb->type == VT::kTime || sb->type == VT::kInterval) {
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
      const bool cross_table_single =
          conjuncts.size() > 1 ||
          (HasType(l, TT::kColumnValue) && HasType(r, TT::kColumnValue) &&
           !AsCol(l).GetColumnName().schema.empty() &&
           !AsCol(r).GetColumnName().schema.empty() &&
           !IdEq(AsCol(l).GetColumnName().schema,
                 AsCol(r).GetColumnName().schema));
      if (cross_table_single && l && r && !IsConst(l) && !IsConst(r) &&
          SafeDup(l) && SafeDup(r)) {
        E lnn = Un(l, UO::kIsNotNull);
        E rnn = Un(r, UO::kIsNotNull);
        const bool nl =
            !IsProvenNotNull(l) && !has(conjuncts, lnn) && !has(result, lnn);
        const bool nr =
            !IsProvenNotNull(r) && !has(conjuncts, rnn) && !has(result, rnn);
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
  // When both operands are proven non-NULL and cannot be DOUBLE (NaN is NOT
  // DISTINCT FROM NaN, yet NaN != NaN), IS [NOT] DISTINCT FROM reduces to !=/=.
  if (schema && IsProvenNotNull(l) && IsProvenNotNull(r) &&
      !SideCanBeDouble(l, *schema) && !SideCanBeDouble(r, *schema)) {
    const OSB ls = ResolveStaticType(l, *schema);
    const OSB rs = ResolveStaticType(r, *schema);
    if (ls && rs && SBComparable(*ls, *rs)) {
      return Bin(l, is_distinct ? BO::kNotEquals : BO::kEquals, r);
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
    const auto lsb = ResolveStaticType(bin.Left(), *s);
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
  const auto n = static_cast<size_t>(CVal(*len_ptr).value.int_value);
  for (const char ch : prefix) {
    if (static_cast<unsigned char>(ch) >= 0x80) {
      return {};
    }
  }
  if (prefix.size() < n) {
    return Bin(in, BO::kEquals, *lit_side);
  }
  if (prefix.empty() || prefix.size() != n || HasLikeWildcard(prefix) ||
      HasLikeEscape(prefix)) {
    return {};
  }
  return Bin(in, BO::kLike, Lit(Value(std::string(prefix) + "%")));
}
int64_t CivilYmdToDays(int year, int month, int day) {
  const std::chrono::year_month_day ymd{
      std::chrono::year{year}, std::chrono::month{static_cast<unsigned>(month)},
      std::chrono::day{static_cast<unsigned>(day)}};
  return std::chrono::sys_days{ymd}.time_since_epoch().count();
}
E MakeTemporalBoundaryLit(VT type, int year, int month, int day) {
  const int64_t days = CivilYmdToDays(year, month, day);
  if (type == VT::kDate) {
    return Lit(Value::DateFromDays(days));
  }
  if (type == VT::kDatetime) {
    return Lit(Value::Datetime(TimestampValue{days * kSecondsPerDay, 0, 0}));
  }
  return Lit(Value::Timestamp(TimestampValue{days * kSecondsPerDay, 0, 0}));
}
E R_ExtractYearToDateRange(const E& expr) {
  if (ActS() == nullptr) {
    return {};
  }
  const auto extract_target = [&](const E& fn_expr, VT* out_type) -> E {
    if (!HasType(fn_expr, TT::kFunctionCallExp)) {
      return {};
    }
    const auto& fn = AsFn(fn_expr);
    if (AsciiToLower(fn.FuncName()) != "extract_year" ||
        fn.Args().size() != 1 || !fn.Args()[0]) {
      return {};
    }
    const E& d = fn.Args()[0];
    const auto dt = ResolveStaticType(d, *ActS());
    if (!dt.has_value() ||
        (dt->type != VT::kDate && dt->type != VT::kDatetime)) {
      return {};
    }
    *out_type = dt->type;
    return d;
  };
  if (HasType(expr, TT::kInExp)) {
    const auto& in = AsIn(expr);
    if (in.list_.empty() || in.list_.size() > 8) {
      return {};
    }
    VT t = VT::kNull;
    const E d = extract_target(in.child_, &t);
    if (!d || !SafeDup(d)) {
      return {};
    }
    std::vector<int> years;
    years.reserve(in.list_.size());
    for (const E& item : in.list_) {
      int64_t y = 0;
      if (!AsI64C(item, &y) || y < 1 || y > 9998) {
        return {};
      }
      years.push_back(static_cast<int>(y));
    }
    std::ranges::sort(years);
    years.erase(std::ranges::unique(years).begin(), years.end());
    VE disj;
    for (size_t i = 0; i < years.size();) {
      size_t j = i;
      while (j + 1 < years.size() && years[j + 1] == years[j] + 1) {
        ++j;
      }
      disj.push_back(Bin(Bin(d, BO::kGreaterThanEquals,
                             MakeTemporalBoundaryLit(t, years[i], 1, 1)),
                         BO::kAnd,
                         Bin(d, BO::kLessThan,
                             MakeTemporalBoundaryLit(t, years[j] + 1, 1, 1))));
      i = j + 1;
    }
    return CombineDisjuncts(disj);
  }
  const auto& bin = AsBin(expr);
  BO op = bin.Op();
  if (!IsComparison(op)) {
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
  VT t = VT::kNull;
  const E d = extract_target(*fn_side, &t);
  if (!d) {
    return {};
  }
  int64_t year = 0;
  if (!AsI64C(*lit_side, &year) || year < 1 || year > 9998) {
    return {};
  }
  const int y = static_cast<int>(year);
  auto jan1 = [&](int yr) { return MakeTemporalBoundaryLit(t, yr, 1, 1); };
  switch (op) {
    case BO::kEquals:
      if (!SafeDup(d)) {
        return {};
      }
      return Bin(Bin(d, BO::kGreaterThanEquals, jan1(y)), BO::kAnd,
                 Bin(d, BO::kLessThan, jan1(y + 1)));
    case BO::kNotEquals:
      if (!SafeDup(d)) {
        return {};
      }
      return Bin(Bin(d, BO::kLessThan, jan1(y)), BO::kOr,
                 Bin(d, BO::kGreaterThanEquals, jan1(y + 1)));
    case BO::kGreaterThanEquals:
      return Bin(d, BO::kGreaterThanEquals, jan1(y));
    case BO::kGreaterThan:
      return Bin(d, BO::kGreaterThanEquals, jan1(y + 1));
    case BO::kLessThan:
      return Bin(d, BO::kLessThan, jan1(y));
    case BO::kLessThanEquals:
      return Bin(d, BO::kLessThan, jan1(y + 1));
    default:
      return {};
  }
}
int ParseWeekStartIsoUpper(SV part) {
  if (part == "WEEK" || part == "WEEKS" || part == "WEEK(SUNDAY)") return 7;
  if (part == "ISOWEEK" || part == "WEEK(MONDAY)") return 1;
  if (part == "WEEK(TUESDAY)") return 2;
  if (part == "WEEK(WEDNESDAY)") return 3;
  if (part == "WEEK(THURSDAY)") return 4;
  if (part == "WEEK(FRIDAY)") return 5;
  if (part == "WEEK(SATURDAY)") return 6;
  return -1;
}
struct TruncBucket {
  E target;
  Value lo;
  Value hi;
  bool on_boundary = false;
  bool is_date_day = false;
};
std::optional<TruncBucket> ComputeTruncBucket(const FunctionCallExpression& fn,
                                              const Value& lit,
                                              const Schema& schema) {
  if (lit.IsNull()) {
    return std::nullopt;
  }
  const std::string name = AsciiToLower(fn.FuncName());
  const auto& args = fn.Args();
  if (name == "date" && (args.size() == 1 || args.size() == 2) && args[0] &&
      lit.type == VT::kDate) {
    const int64_t days = lit.DateDays();
    if (days < kDateMinDays || days > kDateMaxDays) {
      return std::nullopt;
    }
    const auto dt = ResolveStaticType(args[0], schema);
    if (!dt) {
      return std::nullopt;
    }
    if (args.size() == 1 && dt->type == VT::kDate) {
      return TruncBucket{args[0], lit, lit, true, true};
    }
    if (days >= kDateMaxDays) {
      return std::nullopt;
    }
    if (args.size() == 1 && dt->type == VT::kDatetime) {
      const SOV lo_v = Value::TryDatetime(days * kSecondsPerDay, 0);
      const SOV hi_v = Value::TryDatetime((days + 1) * kSecondsPerDay, 0);
      if (lo_v.HasValue() && hi_v.HasValue()) {
        return TruncBucket{args[0], lo_v.Value(), hi_v.Value(), true, false};
      }
      return std::nullopt;
    }
    if (args.size() == 2 && dt->type == VT::kTimestamp && IsConst(args[1]) &&
        !CVal(args[1]).IsNull() && CVal(args[1]).type == VT::kVarChar) {
      // Match timestamp_trunc's exact UTC check; 1-arg DATE(ts) depends on
      // mutable thread-local default timezone and must not be folded here.
      const SV tz = CVal(args[1]).value.varchar_value;
      if (tz == "UTC" || tz == "utc") {
        const SOV lo_v = Value::TryTimestamp(days * kSecondsPerDay, 0);
        const SOV hi_v = Value::TryTimestamp((days + 1) * kSecondsPerDay, 0);
        if (lo_v.HasValue() && hi_v.HasValue()) {
          return TruncBucket{args[0], lo_v.Value(), hi_v.Value(), true, false};
        }
      }
    }
    return std::nullopt;
  }
  VT expect = VT::kNull;
  if (name == "date_trunc" && args.size() == 2) {
    expect = VT::kDate;
  } else if (name == "datetime_trunc" && args.size() == 2) {
    expect = VT::kDatetime;
  } else if (name == "timestamp_trunc" && args.size() == 3) {
    if (!IsConst(args[2]) || CVal(args[2]).IsNull() ||
        CVal(args[2]).type != VT::kVarChar) {
      return std::nullopt;
    }
    // Match the engine's exact case-sensitive UTC spellings (type/date.cpp);
    // mixed-case names like "Utc" fall through to tzfile lookup and error.
    const SV tz = CVal(args[2]).value.varchar_value;
    if (tz != "UTC" && tz != "utc") {
      return std::nullopt;
    }
    expect = VT::kTimestamp;
  } else {
    return std::nullopt;
  }
  if (!args[0] || !IsConst(args[1]) || lit.type != expect) {
    return std::nullopt;
  }
  const Value& part_v = CVal(args[1]);
  if (part_v.IsNull() || part_v.type != VT::kVarChar) {
    return std::nullopt;
  }
  const auto dt = ResolveStaticType(args[0], schema);
  if (!dt.has_value() || dt->type != expect) {
    return std::nullopt;
  }
  const std::string part = AsciiToUpper(part_v.value.varchar_value);
  int64_t days = 0;
  int64_t sod = 0;
  int32_t nanos = 0;
  if (expect == VT::kDate) {
    days = lit.DateDays();
    if (days < kDateMinDays || days > kDateMaxDays) {
      return std::nullopt;
    }
  } else {
    const TimestampValue tv =
        expect == VT::kDatetime ? lit.AsDatetime() : lit.AsTimestamp();
    if (!tv.IsValid()) {
      return std::nullopt;
    }
    days = tv.seconds / kSecondsPerDay;
    sod = tv.seconds % kSecondsPerDay;
    if (sod < 0) {
      sod += kSecondsPerDay;
      --days;
    }
    nanos = tv.nanos;
  }
  const std::chrono::sys_days sd{std::chrono::days{days}};
  const std::chrono::year_month_day ymd{sd};
  const int year = static_cast<int>(ymd.year());
  const int month = static_cast<int>(static_cast<unsigned>(ymd.month()));
  if (year < 1 || year > 9998) {
    return std::nullopt;
  }
  if (expect == VT::kDate) {
    int64_t lo_d = 0;
    int64_t hi_d = 0;
    bool is_day = false;
    if (part == "YEAR") {
      lo_d = CivilYmdToDays(year, 1, 1);
      hi_d = CivilYmdToDays(year + 1, 1, 1);
    } else if (part == "QUARTER") {
      const int qm = (((month - 1) / 3) * 3) + 1;
      lo_d = CivilYmdToDays(year, qm, 1);
      hi_d = qm == 10 ? CivilYmdToDays(year + 1, 1, 1)
                      : CivilYmdToDays(year, qm + 3, 1);
    } else if (part == "MONTH") {
      lo_d = CivilYmdToDays(year, month, 1);
      hi_d = month == 12 ? CivilYmdToDays(year + 1, 1, 1)
                         : CivilYmdToDays(year, month + 1, 1);
    } else if (part == "DAY") {
      lo_d = days;
      hi_d = days + 1;
      is_day = true;
    } else if (const int wk = ParseWeekStartIsoUpper(part); wk > 0) {
      const int iso_wd =
          static_cast<int>(std::chrono::weekday{sd}.iso_encoding());
      lo_d = days - ((iso_wd - wk + 7) % 7);
      hi_d = lo_d + 7;
    } else {
      return std::nullopt;
    }
    if (lo_d < kDateMinDays || hi_d > kDateMaxDays) {
      return std::nullopt;
    }
    return TruncBucket{args[0], Value::DateFromDays(lo_d),
                       Value::DateFromDays(hi_d), days == lo_d, is_day};
  }
  // WEEK is intentionally excluded for DATETIME/TIMESTAMP: truncating
  // 0001-01-01 can land in year 0000 and raise in
  // CivilTo{Datetime,Timestamp}Val.
  int64_t lo_s = 0;
  int64_t hi_s = 0;
  const int64_t day_s = days * kSecondsPerDay;
  if (part == "YEAR") {
    lo_s = CivilYmdToDays(year, 1, 1) * kSecondsPerDay;
    hi_s = CivilYmdToDays(year + 1, 1, 1) * kSecondsPerDay;
  } else if (part == "QUARTER") {
    const int qm = (((month - 1) / 3) * 3) + 1;
    lo_s = CivilYmdToDays(year, qm, 1) * kSecondsPerDay;
    hi_s = (qm == 10 ? CivilYmdToDays(year + 1, 1, 1)
                     : CivilYmdToDays(year, qm + 3, 1)) *
           kSecondsPerDay;
  } else if (part == "MONTH") {
    lo_s = CivilYmdToDays(year, month, 1) * kSecondsPerDay;
    hi_s = (month == 12 ? CivilYmdToDays(year + 1, 1, 1)
                        : CivilYmdToDays(year, month + 1, 1)) *
           kSecondsPerDay;
  } else if (part == "DAY") {
    lo_s = day_s;
    hi_s = day_s + kSecondsPerDay;
  } else if (part == "HOUR") {
    lo_s = day_s + (sod / 3600) * 3600;
    hi_s = lo_s + 3600;
  } else if (part == "MINUTE") {
    lo_s = day_s + (sod / 60) * 60;
    hi_s = lo_s + 60;
  } else if (part == "SECOND") {
    lo_s = day_s + sod;
    hi_s = lo_s + 1;
  } else {
    return std::nullopt;
  }
  const SOV lo_v = expect == VT::kDatetime ? Value::TryDatetime(lo_s, 0)
                                           : Value::TryTimestamp(lo_s, 0);
  const SOV hi_v = expect == VT::kDatetime ? Value::TryDatetime(hi_s, 0)
                                           : Value::TryTimestamp(hi_s, 0);
  if (!lo_v.HasValue() || !hi_v.HasValue()) {
    return std::nullopt;
  }
  return TruncBucket{args[0], lo_v.Value(), hi_v.Value(),
                     (day_s + sod) == lo_s && nanos == 0, false};
}
bool MatchExprCmpConst(const E& expr, const E** lhs_out, BO* op_out,
                       const E** lit_out) {
  if (!HasType(expr, TT::kBinaryExp)) {
    return false;
  }
  const auto& bin = AsBin(expr);
  if (!IsComparison(bin.Op()) || !bin.Left() || !bin.Right()) {
    return false;
  }
  if (!IsConst(bin.Left()) && IsConst(bin.Right())) {
    *lhs_out = &bin.Left();
    *op_out = bin.Op();
    *lit_out = &bin.Right();
    return true;
  }
  if (IsConst(bin.Left()) && !IsConst(bin.Right())) {
    *lhs_out = &bin.Right();
    *op_out = FlipComparison(bin.Op());
    *lit_out = &bin.Left();
    return true;
  }
  return false;
}
E R_DateTruncToDateRange(const E& expr) {
  if (ActS() == nullptr) {
    return {};
  }
  const E* fn_side = nullptr;
  const E* lit_side = nullptr;
  BO op = BO::kEquals;
  if (!MatchExprCmpConst(expr, &fn_side, &op, &lit_side) ||
      !HasType(*fn_side, TT::kFunctionCallExp)) {
    return {};
  }
  const auto tb = ComputeTruncBucket(AsFn(*fn_side), CVal(*lit_side), *ActS());
  if (!tb.has_value()) {
    return {};
  }
  const E& d = tb->target;
  if (tb->is_date_day) {
    return Bin(d, op, Lit(tb->lo));
  }
  if (!tb->on_boundary) {
    // Non-boundary = / != collapse NULL -> FALSE and live in the
    // predicate-only date_arith_and_extract_sargable rule; ordered ops are
    // strictly 3VL-exact because trunc(d) never falls in (lo, hi).
    if (op == BO::kLessThan || op == BO::kLessThanEquals) {
      return Bin(d, BO::kLessThan, Lit(tb->hi));
    }
    if (op == BO::kGreaterThan || op == BO::kGreaterThanEquals) {
      return Bin(d, BO::kGreaterThanEquals, Lit(tb->hi));
    }
    return {};
  }
  switch (op) {
    case BO::kEquals:
      if (!SafeDup(d)) return {};
      return Bin(Bin(d, BO::kGreaterThanEquals, Lit(tb->lo)), BO::kAnd,
                 Bin(d, BO::kLessThan, Lit(tb->hi)));
    case BO::kNotEquals:
      if (!SafeDup(d)) return {};
      return Bin(Bin(d, BO::kLessThan, Lit(tb->lo)), BO::kOr,
                 Bin(d, BO::kGreaterThanEquals, Lit(tb->hi)));
    case BO::kGreaterThanEquals:
      return Bin(d, BO::kGreaterThanEquals, Lit(tb->lo));
    case BO::kGreaterThan:
      return Bin(d, BO::kGreaterThanEquals, Lit(tb->hi));
    case BO::kLessThan:
      return Bin(d, BO::kLessThan, Lit(tb->lo));
    case BO::kLessThanEquals:
      return Bin(d, BO::kLessThan, Lit(tb->hi));
    default:
      return {};
  }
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
  if (!bv) {
    return {};
  }
  if ((bin.Op() == BO::kEquals) == (c.value.int_value == 1)) {
    return s;
  }
  if (HasType(s, TT::kUnaryExp)) {
    if (const auto comp = ComplementUnaryPredicate(AsUn(s).Op());
        comp.has_value()) {
      return Un(AsUn(s).Child(), *comp);
    }
  }
  return Un(s, UO::kNot);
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
  // Reject multi-arm OR operands (SplitConjuncts(D1 OR D2).size() == 1) so
  // 3+-arm DNF predicates are not duplicated across every conjunct into CNF
  // blowup, and bound duplicated/total AST node count.
  constexpr size_t kMaxDistributeOperandNodes = 12;
  constexpr size_t kMaxDistributeResultNodes = 48;
  if (and_s.size() > 4 || IsBinOp(o, BO::kOr) || !SafeBooleanOperand(o) ||
      !SafeDup(o) || !AllOf(and_s, SafeBooleanOperand)) {
    return {};
  }
  const size_t o_nodes = CountAstNodesCapped(o, kMaxDistributeOperandNodes + 1);
  if (o_nodes > kMaxDistributeOperandNodes) {
    return {};
  }
  const size_t added_nodes = (and_s.size() - 1) * (o_nodes + 1);
  if (added_nodes >= kMaxDistributeResultNodes ||
      CountAstNodesCapped(expr, kMaxDistributeResultNodes - added_nodes + 1) +
              added_nodes >
          kMaxDistributeResultNodes) {
    return {};
  }
  VE dist;
  dist.reserve(and_s.size());
  for (const E& c : and_s) {
    dist.push_back(Bin(c, BO::kOr, o));
  }
  return CombineConjuncts(dist);
}

E R_NumId(const E& e) {
  const auto& bin = AsBin(e);
  const BO op = bin.Op();
  const E& l = bin.Left();
  const E& r = bin.Right();
  if (op == BO::kAdd) {
    const auto [id, o] =
        MatchPair(l, r, [](const E& a, const E&) { return IsZero(a); });
    return id != nullptr ? KeepNumId(*o, *id, BO::kAdd) : E{};
  }
  if (op == BO::kSubtract) {
    return IsZero(r) ? KeepNumId(l, r, BO::kSubtract) : E{};
  }
  if (op == BO::kMultiply) {
    const auto [id, o] =
        MatchPair(l, r, [](const E& a, const E&) { return IsOne(a); });
    return id != nullptr ? KeepNumId(*o, *id, BO::kMultiply) : E{};
  }
  if (op == BO::kDivide) {
    return (IsOne(r) && IsDbl(l)) ? l : E{};
  }
  return {};
}
E R_NullCheckSimplify(const E& e) {
  const auto& un = AsUn(e);
  const UO op = un.Op();
  if (op != UO::kIsNull && op != UO::kIsNotNull) {
    return {};
  }
  const E& ch = un.Child();
  if (!ch) {
    return {};
  }
  if (IsProvenNotNull(ch) && NoThrow(ch)) {
    return Lit(Value(op == UO::kIsNotNull));
  }
  if (HasType(ch, TT::kFunctionCallExp)) {
    const auto& fn = AsFn(ch);
    const auto& args = fn.Args();
    const bool is_coal = (IdEq(fn.FuncName(), "coalesce") && !args.empty()) ||
                         (IdEq(fn.FuncName(), "ifnull") && args.size() == 2);
    const Schema* s = NEmpS();
    if (is_coal && s != nullptr && AllArgsShareSBType(args, *s)) {
      VE parts;
      parts.reserve(args.size());
      for (const E& a : args) {
        parts.push_back(Un(a, op));
      }
      return op == UO::kIsNull ? CombineConjuncts(parts)
                               : CombineDisjuncts(parts);
    }
  }
  return {};
}
E R_ReassocAddSub(const E& e) {
  const auto& outer = AsBin(e);
  const BO oop = outer.Op();
  if ((oop != BO::kAdd && oop != BO::kSubtract) ||
      !HasType(outer.Left(), TT::kBinaryExp)) {
    return {};
  }
  const auto& inner_bin = AsBin(outer.Left());
  const BO iop = inner_bin.Op();
  if (iop != BO::kAdd && iop != BO::kSubtract) {
    return {};
  }
  const E& in = inner_bin.Left();
  const E& first = inner_bin.Right();
  const E& second = outer.Right();
  int64_t av = 0, bv = 0;
  if (!IsI64(in) || MayUnsigned(in) || !AsI64C(first, &av) ||
      !AsI64C(second, &bv)) {
    return {};
  }
  const bool isub = iop == BO::kSubtract;
  const bool osub = oop == BO::kSubtract;
  const bool same = (isub == osub) ? ((av >= 0) == (bv >= 0))
                    : isub         ? ((av <= 0) == (bv >= 0))
                                   : ((av >= 0) == (bv <= 0));
  if (!same) {
    return {};
  }
  const bool swap = isub && !osub;
  const Value& va = CVal(first);
  const Value& vb = CVal(second);
  SOV f = TryEvaluateBinary(isub == osub ? BO::kAdd : BO::kSubtract,
                            swap ? vb : va, swap ? va : vb);
  return f.HasValue() ? Bin(in, (isub && osub) ? BO::kSubtract : BO::kAdd,
                            Lit(f.MoveValue()))
                      : E{};
}
E R_Idemp(const E& e) {
  const auto& bin = AsBin(e);
  const E& x = bin.Left();
  if (!Same(x, bin.Right())) {
    return {};
  }
  // Same() matches ParameterSlot by Index(); collapsing 2 -> 1 evaluations of a
  // pure boolean-typed parameterized subtree preserves 3VL and any error.
  return (NonBool(x) || !(SafeDup(x) || (HasParam(x) && IsPureScalarExpr(x))))
             ? E{}
             : x;
}
E R_Absorb(const E& e) {
  const auto& outer = AsBin(e);
  const BO oop = outer.Op();
  if (oop != BO::kAnd && oop != BO::kOr) {
    return {};
  }
  const BO iop = oop == BO::kAnd ? BO::kOr : BO::kAnd;
  const auto try_side = [&](const E& x, const E& other) -> E {
    if (!IsBinOp(other, iop)) {
      return {};
    }
    const auto& in = AsBin(other);
    const E* y = Same(x, in.Left())    ? &in.Right()
                 : Same(x, in.Right()) ? &in.Left()
                                       : nullptr;
    // Evaluating y may succeed while consuming it as a boolean still fails.
    if (y == nullptr || !NoThrow(*y) || NonBool(*y) || NonBool(x) ||
        !SafeDup(x)) {
      return {};
    }
    return x;
  };
  if (E hit = try_side(outer.Left(), outer.Right())) {
    return hit;
  }
  return try_side(outer.Right(), outer.Left());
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
E R_CombAdd(const EB& b) {
  const E& l = BL(b);
  // Collapsing `l + l` to `l * 2` still evaluates `l` unconditionally once, so
  // any error raised by a pure `l` is preserved (2 -> 1, never 1 -> 0).
  return (Same(l, BR(b)) && IsNum(l) && IsPureScalarExpr(l) &&
          (IsDbl(l) || AsI64C(l)))
             ? Bin(l, BO::kMultiply, Lit(Value(2)))
             : E{};
}
E R_DblBitNot(const E& ch) {
  return (ch && !NonNum(ch) && !IsDbl(ch) && (AsI64C(ch) || IsI64(ch))) ? ch
                                                                        : E{};
}
E R_ColCast(const E& e) {
  const auto& o = AsCast(e);
  const E& ch = o.Child();
  if (!ch) {
    return {};
  }
  if (IsConst(ch)) {
    SOV f = Eval0(e);
    return (f.HasValue() && !f.Value().IsNull()) ? Lit(f.MoveValue()) : E{};
  }
  if (!HasType(ch, TT::kCastExp)) {
    return {};
  }
  const auto& in = AsCast(ch);
  return (AsciiToUpper(in.TargetTypeName()) ==
              AsciiToUpper(o.TargetTypeName()) &&
          in.ReturnNullOnError() == o.ReturnNullOnError())
             ? CastExp(in.Child(), o.TargetTypeName(), o.ReturnNullOnError())
             : E{};
}
E R_NullEq(const E& e) {
  const auto& bin = AsBin(e);
  const BO op = bin.Op();
  if (!IsComparison(op) && op != BO::kLike && op != BO::kNotLike) {
    return {};
  }
  if (IsNullC(bin.Right()) && SafeDup(bin.Left())) {
    return Lit();
  }
  if (IsNullC(bin.Left()) && SafeDup(bin.Right())) {
    return Lit();
  }
  return {};
}
E R_FlatAssoc(const E& e) {
  const auto& fn = AsFn(e);
  if (fn.FuncName() == "greatest" || fn.FuncName() == "least") {
    if (E r = FlattenFn(fn, 1)) {
      return r;
    }
  } else if (fn.FuncName() == "concat") {
    return FlattenFn(fn, 2);
  }
  // GREATEST/LEAST may raise on unorderable types, so require SafeDup
  // (NoThrow) when collapsing identical operands.
  const auto& a = fn.Args();
  if ((IdEq(fn.FuncName(), "greatest") || IdEq(fn.FuncName(), "least")) &&
      a.size() >= 2 && AllOf(a, [&](const E& x) { return Same(a[0], x); }) &&
      SafeDup(a[0])) {
    return a[0];
  }
  return {};
}
E R_XorExp(const EB& b) {
  const E& l = BL(b);
  const E& r = BR(b);
  return (SafeDup(l) && SafeDup(r) && !NonBool(l) && !NonBool(r))
             ? Bin(Bin(l, BO::kOr, r), BO::kAnd,
                   Un(Bin(l, BO::kAnd, r), UO::kNot))
             : E{};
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

// --- Sound SARGable and null/self-comparison rules (C.0-expr-rw) ---

using I128 = __int128;

struct I64Range {
  int64_t lo = kI64Min;
  int64_t hi = kI64Max;
  bool empty = false;
};

I64Range IntersectI64(I64Range a, I64Range b) {
  if (a.empty || b.empty) {
    return {0, 0, true};
  }
  const int64_t lo = std::max(a.lo, b.lo);
  const int64_t hi = std::min(a.hi, b.hi);
  return lo <= hi ? I64Range{lo, hi, false} : I64Range{0, 0, true};
}

I64Range ClampI128Range(I128 lo, I128 hi) {
  lo = std::max<I128>(lo, kI64Min);
  hi = std::min<I128>(hi, kI64Max);
  return lo <= hi ? I64Range{static_cast<int64_t>(lo), static_cast<int64_t>(hi),
                             false}
                  : I64Range{0, 0, true};
}

I128 FloorDiv128(I128 n, I128 d) {
  const I128 q = n / d;
  return (n % d < 0) ? (q - 1) : q;
}

I128 CeilDiv128(I128 n, I128 d) {
  const I128 q = n / d;
  return (n % d > 0) ? (q + 1) : q;
}

// Solves m * x + k <op> b for x in [INT64_MIN, INT64_MAX] (op != kNotEquals).
I64Range SolveLinearI128(I128 m, I128 k, BO op, I128 b) {
  I128 rhs = b - k;
  if (m == 0) {
    bool ok = false;
    switch (op) {
      case BO::kEquals:
        ok = (0 == rhs);
        break;
      case BO::kLessThan:
        ok = (0 < rhs);
        break;
      case BO::kLessThanEquals:
        ok = (0 <= rhs);
        break;
      case BO::kGreaterThan:
        ok = (0 > rhs);
        break;
      case BO::kGreaterThanEquals:
        ok = (0 >= rhs);
        break;
      default:
        break;
    }
    return ok ? I64Range{} : I64Range{0, 0, true};
  }
  if (m < 0) {
    m = -m;
    rhs = -rhs;
    op = FlipComparison(op);
  }
  switch (op) {
    case BO::kEquals:
      return (rhs % m == 0) ? ClampI128Range(rhs / m, rhs / m)
                            : I64Range{0, 0, true};
    case BO::kLessThan:
      return ClampI128Range(kI64Min, FloorDiv128(rhs - 1, m));
    case BO::kLessThanEquals:
      return ClampI128Range(kI64Min, FloorDiv128(rhs, m));
    case BO::kGreaterThan:
      return ClampI128Range(CeilDiv128(rhs + 1, m), kI64Max);
    case BO::kGreaterThanEquals:
      return ClampI128Range(CeilDiv128(rhs, m), kI64Max);
    default:
      return {0, 0, true};
  }
}

E EmitNotNullOrTrue(const E& a) {
  return IsProvenNotNull(a) ? Lit(Value(true)) : Un(a, UO::kIsNotNull);
}

// Emits a predicate matching non-NULL signed INT64 `a` in `r`. If
// `allow_null_collapse` is false, returns {} when `a = NULL` would change from
// NULL to FALSE (or TRUE).
E EmitI64RangePred(const E& a, I64Range r, bool allow_null_collapse) {
  if (r.empty) {
    return allow_null_collapse ? Lit(Value(false)) : E{};
  }
  if (r.lo == kI64Min && r.hi == kI64Max) {
    return allow_null_collapse ? EmitNotNullOrTrue(a) : E{};
  }
  if (r.lo == r.hi) {
    return Bin(a, BO::kEquals, Lit(Value(r.lo)));
  }
  if (r.lo == kI64Min) {
    return Bin(a, BO::kLessThanEquals, Lit(Value(r.hi)));
  }
  if (r.hi == kI64Max) {
    return Bin(a, BO::kGreaterThanEquals, Lit(Value(r.lo)));
  }
  return Bin(Bin(a, BO::kGreaterThanEquals, Lit(Value(r.lo))), BO::kAnd,
             Bin(a, BO::kLessThanEquals, Lit(Value(r.hi))));
}

// Emits a predicate matching `a` in `dom \ excl`.
E EmitI64RangeMinus(const E& a, I64Range dom, I64Range excl,
                    bool allow_null_collapse) {
  const I64Range eq = IntersectI64(dom, excl);
  if (eq.empty) {
    return EmitI64RangePred(a, dom, allow_null_collapse);
  }
  const bool has_left = eq.lo > dom.lo;
  const bool has_right = eq.hi < dom.hi;
  if (!has_left && !has_right) {
    return allow_null_collapse ? Lit(Value(false)) : E{};
  }
  if (has_left && !has_right) {
    return EmitI64RangePred(a, {dom.lo, eq.lo - 1, false}, allow_null_collapse);
  }
  if (!has_left && has_right) {
    return EmitI64RangePred(a, {eq.hi + 1, dom.hi, false}, allow_null_collapse);
  }
  if (eq.lo == eq.hi) {
    E neq = Bin(a, BO::kNotEquals, Lit(Value(eq.lo)));
    if (dom.lo == kI64Min && dom.hi == kI64Max) {
      return neq;
    }
    E dp = EmitI64RangePred(a, dom, allow_null_collapse);
    return dp ? Bin(std::move(dp), BO::kAnd, std::move(neq)) : E{};
  }
  E lp = EmitI64RangePred(a, {dom.lo, eq.lo - 1, false}, allow_null_collapse);
  E rp = EmitI64RangePred(a, {eq.hi + 1, dom.hi, false}, allow_null_collapse);
  return (lp && rp) ? Bin(std::move(lp), BO::kOr, std::move(rp)) : E{};
}

std::optional<I64Range> ExtractPartRange(SV low_name, VT arg_type) {
  const bool is_date_or_dt = arg_type == VT::kDate || arg_type == VT::kDatetime;
  if (!is_date_or_dt) {
    return std::nullopt;
  }
  if (low_name == "extract_month") return I64Range{1, 12, false};
  if (low_name == "extract_day") return I64Range{1, 31, false};
  if (low_name == "extract_quarter") return I64Range{1, 4, false};
  if (low_name == "extract_dayofweek") return I64Range{1, 7, false};
  if (low_name == "extract_dayofyear") return I64Range{1, 366, false};
  if (low_name == "extract_year") return I64Range{-32768, 32767, false};
  if (arg_type == VT::kDatetime) {
    if (low_name == "extract_hour") return I64Range{0, 23, false};
    if (low_name == "extract_minute") return I64Range{0, 59, false};
    if (low_name == "extract_second") return I64Range{0, 59, false};
  }
  return std::nullopt;
}

I64Range ProvenInt64Range(const E& a, const SB& sb, const Schema& schema,
                          std::span<const E> preceding) {
  I64Range r;
  if (sb.is_boolean) {
    r = IntersectI64(r, {0, 1, false});
  }
  if (g_active_trust_not_null && HasType(a, TT::kColumnValue)) {
    if (const Column* col = FindUniqueCol(schema, AsCol(a).GetColumnName());
        col != nullptr && col->Type() == VT::kInt64 && !col->IsUnsigned() &&
        col->IntegerBits() > 0 && col->IntegerBits() < 64) {
      const int64_t half = int64_t{1} << (col->IntegerBits() - 1);
      r = IntersectI64(r, {-half, half - 1, false});
    }
  }
  if (HasType(a, TT::kFunctionCallExp)) {
    const auto& fn = AsFn(a);
    if (fn.Args().size() == 1 && fn.Args()[0]) {
      const std::string low = AsciiToLower(fn.FuncName());
      if (const OSB asb = ResolveStaticType(fn.Args()[0], schema)) {
        if (const auto er = ExtractPartRange(low, asb->type)) {
          r = IntersectI64(r, *er);
        } else if (IsStrSB(*asb) &&
                   WordIn(" length char_length character_length byte_length "
                          "octet_length ",
                          low)) {
          r = IntersectI64(r, {0, kI64Max, false});
        }
      }
    }
  }
  for (const E& c : preceding) {
    const E* lhs = nullptr;
    const E* lit = nullptr;
    BO op = BO::kEquals;
    int64_t kv = 0;
    if (!MatchExprCmpConst(c, &lhs, &op, &lit) || op == BO::kNotEquals ||
        !Same(*lhs, a) || !AsI64C(*lit, &kv)) {
      continue;
    }
    r = IntersectI64(r, SolveLinearI128(1, 0, op, kv));
  }
  return r;
}

struct LinearI64Cmp {
  E a;
  SB sb;
  I128 m{1};
  I128 k{0};
  BO op{BO::kEquals};
  int64_t bv{0};
  bool is_safe{false};
};

std::optional<LinearI64Cmp> MatchLinearI64Cmp(const E& cmp,
                                              const Schema& schema) {
  const E* lhs = nullptr;
  const E* lit = nullptr;
  BO op = BO::kEquals;
  int64_t bv = 0;
  if (!MatchExprCmpConst(cmp, &lhs, &op, &lit) || !AsI64C(*lit, &bv)) {
    return std::nullopt;
  }
  const E* a_ptr = nullptr;
  I128 m = 1;
  I128 k = 0;
  bool is_safe = false;
  int64_t cv = 0;
  if (HasType(*lhs, TT::kBinaryExp)) {
    const auto& b = AsBin(*lhs);
    const BO bop = b.Op();
    if (bop == BO::kAdd) {
      if (AsI64C(b.Right(), &cv)) {
        a_ptr = &b.Left();
        k = cv;
      } else if (AsI64C(b.Left(), &cv)) {
        a_ptr = &b.Right();
        k = cv;
      }
    } else if (bop == BO::kSubtract) {
      if (AsI64C(b.Right(), &cv)) {
        a_ptr = &b.Left();
        k = -static_cast<I128>(cv);
      } else if (AsI64C(b.Left(), &cv)) {
        a_ptr = &b.Right();
        m = -1;
        k = cv;
      }
    } else if (bop == BO::kMultiply) {
      if (AsI64C(b.Right(), &cv)) {
        a_ptr = &b.Left();
        m = cv;
      } else if (AsI64C(b.Left(), &cv)) {
        a_ptr = &b.Right();
        m = cv;
      }
    }
  } else if (HasType(*lhs, TT::kUnaryExp) && AsUn(*lhs).Op() == UO::kMinus) {
    a_ptr = &AsUn(*lhs).Child();
    m = -1;
  } else if (HasType(*lhs, TT::kFunctionCallExp)) {
    const auto& fn = AsFn(*lhs);
    const std::string low = AsciiToLower(fn.FuncName());
    const auto& args = fn.Args();
    if (low == "safe_negate" && args.size() == 1) {
      a_ptr = &args[0];
      m = -1;
      is_safe = true;
    } else if (args.size() == 2 &&
               (low == "safe_add" || low == "safe_subtract" ||
                low == "safe_multiply")) {
      is_safe = true;
      if (low == "safe_add") {
        if (AsI64C(args[1], &cv)) {
          a_ptr = &args[0];
          k = cv;
        } else if (AsI64C(args[0], &cv)) {
          a_ptr = &args[1];
          k = cv;
        }
      } else if (low == "safe_subtract") {
        if (AsI64C(args[1], &cv)) {
          a_ptr = &args[0];
          k = -static_cast<I128>(cv);
        } else if (AsI64C(args[0], &cv)) {
          a_ptr = &args[1];
          m = -1;
          k = cv;
        }
      } else {
        if (AsI64C(args[1], &cv)) {
          a_ptr = &args[0];
          m = cv;
        } else if (AsI64C(args[0], &cv)) {
          a_ptr = &args[1];
          m = cv;
        }
      }
    }
  }
  if (a_ptr == nullptr || !*a_ptr || IsConst(*a_ptr) || !SafeDup(*a_ptr)) {
    return std::nullopt;
  }
  if (!is_safe && m == 1 && k == 0) {
    return std::nullopt;
  }
  const OSB sb = ResolveSBType(*a_ptr, schema);
  if (!sb || sb->type != VT::kInt64 || sb->is_unsigned) {
    return std::nullopt;
  }
  return LinearI64Cmp{*a_ptr, *sb, m, k, op, bv, is_safe};
}

E TryRewriteArithCmp(const E& cmp, const Schema& schema,
                     std::span<const E> preceding, bool allow_null_collapse) {
  const auto lc = MatchLinearI64Cmp(cmp, schema);
  if (!lc) {
    return {};
  }
  const E& a = lc->a;
  const SB& sb = lc->sb;
  const I128 m = lc->m;
  const I128 k = lc->k;
  const BO op = lc->op;
  const int64_t bv = lc->bv;
  const bool is_safe = lc->is_safe;
  I64Range dom;
  if (is_safe) {
    // SAFE_* yields NULL on overflow; collapsing that NULL to FALSE is only
    // sound when no trailing AND conjunct can observe NULL vs FALSE.
    if (!allow_null_collapse) {
      return {};
    }
    dom = IntersectI64(SolveLinearI128(m, k, BO::kGreaterThanEquals, kI64Min),
                       SolveLinearI128(m, k, BO::kLessThanEquals, kI64Max));
  } else {
    const I64Range pr = ProvenInt64Range(a, sb, schema, preceding);
    if (pr.empty) {
      return allow_null_collapse ? Lit(Value(false)) : E{};
    }
    const I128 f_lo = m * static_cast<I128>(pr.lo) + k;
    const I128 f_hi = m * static_cast<I128>(pr.hi) + k;
    if (f_lo < kI64Min || f_lo > kI64Max || f_hi < kI64Min || f_hi > kI64Max) {
      return {};
    }
  }
  if (op == BO::kNotEquals) {
    const I64Range eq = SolveLinearI128(m, k, BO::kEquals, bv);
    return EmitI64RangeMinus(a, dom, eq, allow_null_collapse);
  }
  const I64Range sol = IntersectI64(dom, SolveLinearI128(m, k, op, bv));
  return EmitI64RangePred(a, sol, allow_null_collapse);
}

// DIV(a, c) <op> k for signed INT64 `a` and a non-zero signed INT64 constant
// `c` (truncation toward zero). For c > 0, q(a) = DIV(a, c) is non-decreasing
// and q(a) >= k <=> a >= First(k) with First(k) = k * c for k > 0 and
// k * c - (c - 1) for k <= 0 (e.g. DIV(a, 10) = -5 <=> a in [-59, -50]). For
// c < 0, DIV(a, c) = -DIV(a, -c), so the op flips and k negates (exact in
// I128, including c = INT64_MIN). The only DIV error with a constant non-zero
// divisor, DIV(INT64_MIN, -1), is preserved by refusing c = -1 unless the
// proven range of `a` excludes INT64_MIN. GoogleSQL `/` returns DOUBLE and is
// not rewritten here.
E TryRewriteDivCmp(const E& cmp, const Schema& schema,
                   std::span<const E> preceding, bool allow_null_collapse) {
  const E* lhs = nullptr;
  const E* lit = nullptr;
  BO op = BO::kEquals;
  int64_t kv = 0;
  int64_t cv = 0;
  if (!MatchExprCmpConst(cmp, &lhs, &op, &lit) || !AsI64C(*lit, &kv) ||
      !HasType(*lhs, TT::kFunctionCallExp)) {
    return {};
  }
  const auto& fn = AsFn(*lhs);
  if (!IdEq(fn.FuncName(), "div") || fn.Args().size() != 2 ||
      !AsI64C(fn.Args()[1], &cv) || cv == 0) {
    return {};
  }
  const E& a = fn.Args()[0];
  if (!a || IsConst(a) || !SafeDup(a)) {
    return {};
  }
  const OSB sb = ResolveSBType(a, schema);
  if (!sb || sb->type != VT::kInt64 || sb->is_unsigned || sb->is_boolean) {
    return {};
  }
  const I64Range pr = ProvenInt64Range(a, *sb, schema, preceding);
  if (pr.empty) {
    return allow_null_collapse ? Lit(Value(false)) : E{};
  }
  if (cv == -1 && pr.lo == kI64Min) {
    return {};
  }
  I128 c = cv;
  I128 k = kv;
  if (c < 0) {
    c = -c;
    k = -k;
    op = FlipComparison(op);
  }
  const auto first = [c](I128 q) { return q > 0 ? q * c : q * c - (c - 1); };
  const I64Range eq = ClampI128Range(first(k), first(k + 1) - 1);
  switch (op) {
    case BO::kEquals:
      return EmitI64RangePred(a, eq, allow_null_collapse);
    case BO::kNotEquals:
      return EmitI64RangeMinus(a, I64Range{}, eq, allow_null_collapse);
    case BO::kLessThan:
      return EmitI64RangePred(a, ClampI128Range(kI64Min, first(k) - 1),
                              allow_null_collapse);
    case BO::kLessThanEquals:
      return EmitI64RangePred(a, ClampI128Range(kI64Min, first(k + 1) - 1),
                              allow_null_collapse);
    case BO::kGreaterThan:
      return EmitI64RangePred(a, ClampI128Range(first(k + 1), kI64Max),
                              allow_null_collapse);
    case BO::kGreaterThanEquals:
      return EmitI64RangePred(a, ClampI128Range(first(k), kI64Max),
                              allow_null_collapse);
    default:
      return {};
  }
}

E TryRewriteArithOrDivCmp(const E& cmp, const Schema& schema,
                          std::span<const E> preceding,
                          bool allow_null_collapse) {
  if (E rw = TryRewriteDivCmp(cmp, schema, preceding, allow_null_collapse)) {
    return rw;
  }
  return TryRewriteArithCmp(cmp, schema, preceding, allow_null_collapse);
}

std::vector<bool> TrailingConjunctsSafe(const VE& conjs) {
  std::vector<bool> safe(conjs.size(), true);
  bool ok = true;
  for (size_t i = conjs.size(); i > 0; --i) {
    safe[i - 1] = ok;
    ok = ok && SafeBooleanOperand(conjs[i - 1]);
  }
  return safe;
}

E R_ArithInverseSargable(const E& expr) {
  const Schema* schema = NEmpS();
  if (schema == nullptr) {
    return {};
  }
  if (AsBin(expr).Op() != BO::kAnd) {
    return TryRewriteArithOrDivCmp(expr, *schema, {}, true);
  }
  VE conjs = SplitConjuncts(expr);
  const std::vector<bool> tail_safe = TrailingConjunctsSafe(conjs);
  bool changed = false;
  for (size_t i = 0; i < conjs.size(); ++i) {
    if (E rw = TryRewriteArithOrDivCmp(conjs[i], *schema,
                                       std::span<const E>(conjs.data(), i),
                                       tail_safe[i])) {
      conjs[i] = std::move(rw);
      changed = true;
    }
  }
  return changed ? CombineConjuncts(conjs) : E{};
}

// Binary-searches a monotone predicate `pred(int64_t)` (false...false,
// true...true) over [INT64_MIN, INT64_MAX], returning the first x where
// pred(x) is true, or nullopt if false for all int64_t.
template <typename Pred>
std::optional<int64_t> FirstI64Where(Pred&& pred) {
  constexpr uint64_t kBias = 1ULL << 63;
  const auto decode = [](uint64_t u) -> int64_t {
    return static_cast<int64_t>(u ^ kBias);
  };
  if (!pred(kI64Max)) {
    return std::nullopt;
  }
  uint64_t lo = 0;
  uint64_t hi = std::numeric_limits<uint64_t>::max();
  while (lo < hi) {
    const uint64_t mid = lo + ((hi - lo) >> 1);
    if (pred(decode(mid))) {
      hi = mid;
    } else {
      lo = mid + 1;
    }
  }
  return decode(lo);
}

E EmitMonotoneI64Cmp(const E& col, BO op, std::optional<int64_t> first_ge,
                     std::optional<int64_t> first_gt) {
  const auto ge_range = [](std::optional<int64_t> f) -> I64Range {
    return f ? I64Range{*f, kI64Max, false} : I64Range{0, 0, true};
  };
  const auto lt_range = [](std::optional<int64_t> f) -> I64Range {
    if (!f) return I64Range{};
    return *f == kI64Min ? I64Range{0, 0, true}
                         : I64Range{kI64Min, *f - 1, false};
  };
  switch (op) {
    case BO::kLessThan:
      return EmitI64RangePred(col, lt_range(first_ge), true);
    case BO::kLessThanEquals:
      return EmitI64RangePred(col, lt_range(first_gt), true);
    case BO::kGreaterThanEquals:
      return EmitI64RangePred(col, ge_range(first_ge), true);
    case BO::kGreaterThan:
      return EmitI64RangePred(col, ge_range(first_gt), true);
    case BO::kEquals:
      return EmitI64RangePred(
          col, IntersectI64(ge_range(first_ge), lt_range(first_gt)), true);
    case BO::kNotEquals:
      return EmitI64RangeMinus(
          col, I64Range{}, IntersectI64(ge_range(first_ge), lt_range(first_gt)),
          true);
    default:
      return {};
  }
}

E R_CastInverseSargable(const E& expr) {
  const Schema* schema = NEmpS();
  if (schema == nullptr) {
    return {};
  }
  const E* lhs = nullptr;
  const E* lit = nullptr;
  BO op = BO::kEquals;
  if (!MatchExprCmpConst(expr, &lhs, &op, &lit) ||
      !HasType(*lhs, TT::kCastExp)) {
    return {};
  }
  const Value& cv = CVal(*lit);
  if (cv.IsNull()) {
    return {};
  }
  const auto& cast = AsCast(*lhs);
  const E& col_expr = cast.Child();
  if (!HasType(col_expr, TT::kColumnValue)) {
    return {};
  }
  const Column* cm = FindUniqueCol(*schema, AsCol(col_expr).GetColumnName());
  if (cm == nullptr) {
    return {};
  }
  std::string target = AsciiToUpper(cast.TargetTypeName());
  while (!target.empty() && target.front() == ' ') target.erase(target.begin());
  while (!target.empty() && target.back() == ' ') target.pop_back();
  const VT src = cm->Type();

  // Same-type never-throwing identity casts (exact unparameterized names only).
  const auto is_identity = [&]() -> bool {
    if (cv.type != src || cv.IsUnsigned() != cm->IsUnsigned()) {
      return false;
    }
    switch (src) {
      case VT::kInt64:
        return !cm->IsUnsigned() &&
               (target == "INT64" || target == "INT" || target == "INTEGER");
      case VT::kDouble:
        return target == "FLOAT64" || target == "DOUBLE";
      case VT::kVarChar:
        return (target == "STRING" || target == "VARCHAR" ||
                target == "TEXT") &&
               IsPlainStr(col_expr) && IsPlainStr(*lit) &&
               CollationOf(cm->GetCollation()) == Collation::kNone &&
               cv.Collation() == 0;
      case VT::kDate:
        return target == "DATE";
      case VT::kTimestamp:
        return target == "TIMESTAMP";
      case VT::kDatetime:
        return target == "DATETIME";
      case VT::kTime:
        return target == "TIME";
      case VT::kInterval:
        return target == "INTERVAL";
      default:
        return false;
    }
  };
  if (is_identity()) {
    return Bin(col_expr, op, *lit);
  }

  // Signed INT64 -> FLOAT64 / DOUBLE: exact monotone inverse over int64_t,
  // preserving 2^53 / 2^63 rounding, -0.0, +-Inf, and NaN.
  if (src == VT::kInt64 && !cm->IsUnsigned() &&
      (target == "FLOAT64" || target == "DOUBLE") &&
      (cv.type == VT::kDouble || cv.type == VT::kInt64)) {
    const double d =
        cv.type == VT::kDouble
            ? cv.value.double_value
            : (cv.IsUnsigned() ? static_cast<double>(
                                     static_cast<uint64_t>(cv.value.int_value))
                               : static_cast<double>(cv.value.int_value));
    if (std::isnan(d)) {
      return op == BO::kNotEquals ? EmitNotNullOrTrue(col_expr)
                                  : Lit(Value(false));
    }
    const auto first_ge =
        FirstI64Where([d](int64_t x) { return static_cast<double>(x) >= d; });
    const auto first_gt =
        FirstI64Where([d](int64_t x) { return static_cast<double>(x) > d; });
    return EmitMonotoneI64Cmp(col_expr, op, first_ge, first_gt);
  }

  // Signed INT64 -> bare NUMERIC / DECIMAL (38, 9; 29 integer digits >= 19, so
  // TryFromInt64 never fails). Parameterized NUMERIC(p, s) is refused because
  // narrower precision can overflow.
  if (src == VT::kInt64 && !cm->IsUnsigned() &&
      (target == "NUMERIC" || target == "DECIMAL")) {
    if (cv.type == VT::kInt64 && !cv.IsUnsigned()) {
      return Bin(col_expr, op, *lit);
    }
    if (cv.type == VT::kNumeric) {
      const Numeric128 n = cv.AsNumeric();
      const auto first_ge =
          FirstI64Where([&n](int64_t x) { return n.CompareWithInt64(x) <= 0; });
      const auto first_gt =
          FirstI64Where([&n](int64_t x) { return n.CompareWithInt64(x) < 0; });
      return EmitMonotoneI64Cmp(col_expr, op, first_ge, first_gt);
    }
  }
  return {};
}

E EmitDateRangePred(const E& d, I64Range r, bool allow_null_collapse) {
  if (r.empty) {
    return allow_null_collapse ? Lit(Value(false)) : E{};
  }
  if (r.lo <= kDateMinDays && r.hi >= kDateMaxDays) {
    return allow_null_collapse ? EmitNotNullOrTrue(d) : E{};
  }
  if (r.lo == r.hi) {
    return Bin(d, BO::kEquals, Lit(Value::DateFromDays(r.lo)));
  }
  if (r.lo <= kDateMinDays) {
    return Bin(d, BO::kLessThanEquals, Lit(Value::DateFromDays(r.hi)));
  }
  if (r.hi >= kDateMaxDays) {
    return Bin(d, BO::kGreaterThanEquals, Lit(Value::DateFromDays(r.lo)));
  }
  return Bin(Bin(d, BO::kGreaterThanEquals, Lit(Value::DateFromDays(r.lo))),
             BO::kAnd,
             Bin(d, BO::kLessThanEquals, Lit(Value::DateFromDays(r.hi))));
}

E EmitDateRangeMinus(const E& d, I64Range dom, I64Range excl,
                     bool allow_null_collapse) {
  const I64Range eq = IntersectI64(dom, excl);
  if (eq.empty) {
    return EmitDateRangePred(d, dom, allow_null_collapse);
  }
  const bool has_left = eq.lo > dom.lo;
  const bool has_right = eq.hi < dom.hi;
  if (!has_left && !has_right) {
    return allow_null_collapse ? Lit(Value(false)) : E{};
  }
  if (has_left && !has_right) {
    return EmitDateRangePred(d, {dom.lo, eq.lo - 1, false},
                             allow_null_collapse);
  }
  if (!has_left && has_right) {
    return EmitDateRangePred(d, {eq.hi + 1, dom.hi, false},
                             allow_null_collapse);
  }
  if (eq.lo == eq.hi) {
    E neq = Bin(d, BO::kNotEquals, Lit(Value::DateFromDays(eq.lo)));
    if (dom.lo <= kDateMinDays && dom.hi >= kDateMaxDays) {
      return neq;
    }
    E dp = EmitDateRangePred(d, dom, allow_null_collapse);
    return dp ? Bin(std::move(dp), BO::kAnd, std::move(neq)) : E{};
  }
  E lp = EmitDateRangePred(d, {dom.lo, eq.lo - 1, false}, allow_null_collapse);
  E rp = EmitDateRangePred(d, {eq.hi + 1, dom.hi, false}, allow_null_collapse);
  return (lp && rp) ? Bin(std::move(lp), BO::kOr, std::move(rp)) : E{};
}

struct DateShiftExpr {
  E d;
  int64_t months{0};
  int64_t days{0};
};

std::optional<DateShiftExpr> ExtractDateShift(const E& expr,
                                              const Schema& schema) {
  constexpr int64_t kMaxMonthSpan = 1'000'000;
  constexpr int64_t kMaxDaySpan = kDateMaxDays - kDateMinDays;
  auto check_date_col = [&](const E& cand) -> bool {
    if (!cand || IsConst(cand) || !SafeDup(cand)) {
      return false;
    }
    const OSB dsb = ResolveSBType(cand, schema);
    return dsb && dsb->type == VT::kDate;
  };
  auto check_span = [&](I128 months, I128 days) -> bool {
    return months >= -kMaxMonthSpan && months <= kMaxMonthSpan &&
           days >= -kMaxDaySpan && days <= kMaxDaySpan;
  };
  if (HasType(expr, TT::kFunctionCallExp)) {
    const auto& fn = AsFn(expr);
    const std::string low = AsciiToLower(fn.FuncName());
    if ((low != "date_add" && low != "date_sub") || fn.Args().size() != 2 ||
        !check_date_col(fn.Args()[0]) ||
        !HasType(fn.Args()[1], TT::kIntervalExp)) {
      return std::nullopt;
    }
    const auto& iv = AsIv(fn.Args()[1]);
    if (!iv.RawAmount().empty() ||
        (low == "date_sub" && iv.Amount() == kI64Min)) {
      return std::nullopt;
    }
    const I128 amt = low == "date_sub" ? -static_cast<I128>(iv.Amount())
                                       : static_cast<I128>(iv.Amount());
    const std::string unit = AsciiToUpper(iv.Unit());
    I128 months = 0;
    I128 days = 0;
    if (unit == "DAY" || unit == "DAYS") {
      days = amt;
    } else if (unit == "WEEK" || unit == "WEEKS") {
      days = amt * 7;
    } else if (unit == "MONTH" || unit == "MONTHS") {
      months = amt;
    } else if (unit == "QUARTER" || unit == "QUARTERS") {
      months = amt * 3;
    } else if (unit == "YEAR" || unit == "YEARS") {
      months = amt * 12;
    } else {
      return std::nullopt;
    }
    if (!check_span(months, days)) {
      return std::nullopt;
    }
    return DateShiftExpr{fn.Args()[0], static_cast<int64_t>(months),
                         static_cast<int64_t>(days)};
  }
  if (!HasType(expr, TT::kBinaryExp)) {
    return std::nullopt;
  }
  const auto& b = AsBin(expr);
  if (b.Op() != BO::kAdd && b.Op() != BO::kSubtract) {
    return std::nullopt;
  }
  const bool sub = (b.Op() == BO::kSubtract);
  const auto extract_offset = [&](const E& off, I128* months,
                                  I128* days) -> bool {
    int64_t iv_days = 0;
    if (AsI64C(off, &iv_days)) {
      if (sub && iv_days == kI64Min) {
        return false;
      }
      *months = 0;
      *days = sub ? -static_cast<I128>(iv_days) : static_cast<I128>(iv_days);
      return check_span(*months, *days);
    }
    std::optional<IntervalValue> iv;
    if (HasType(off, TT::kIntervalExp)) {
      if (!AsIv(off).RawAmount().empty()) {
        return false;
      }
      iv = AsIv(off).GetIntervalValue();
    } else if (IsConst(off) && !CVal(off).IsNull() &&
               CVal(off).type == VT::kInterval) {
      iv = CVal(off).AsInterval();
    }
    if (!iv || iv->nanos != 0) {
      return false;
    }
    if (sub && (iv->months == kI64Min || iv->days == kI64Min)) {
      return false;
    }
    *months =
        sub ? -static_cast<I128>(iv->months) : static_cast<I128>(iv->months);
    *days = sub ? -static_cast<I128>(iv->days) : static_cast<I128>(iv->days);
    return check_span(*months, *days);
  };
  I128 months = 0;
  I128 days = 0;
  if (check_date_col(b.Left()) && extract_offset(b.Right(), &months, &days)) {
    return DateShiftExpr{b.Left(), static_cast<int64_t>(months),
                         static_cast<int64_t>(days)};
  }
  if (!sub && check_date_col(b.Right()) &&
      extract_offset(b.Left(), &months, &days)) {
    return DateShiftExpr{b.Right(), static_cast<int64_t>(months),
                         static_cast<int64_t>(days)};
  }
  return std::nullopt;
}

template <typename Pred>
std::optional<int64_t> FirstInClosedRange(int64_t lo, int64_t hi, Pred&& pred) {
  if (lo > hi || !pred(hi)) {
    return std::nullopt;
  }
  while (lo < hi) {
    const int64_t mid = lo + ((hi - lo) / 2);
    if (pred(mid)) {
      hi = mid;
    } else {
      lo = mid + 1;
    }
  }
  return lo;
}

E TryRewriteDateArithOrExtractCmp(const E& cmp, const Schema& schema,
                                  std::span<const E> preceding,
                                  bool allow_null_collapse) {
  const E* lhs = nullptr;
  const E* lit = nullptr;
  BO op = BO::kEquals;
  if (!MatchExprCmpConst(cmp, &lhs, &op, &lit)) {
    return {};
  }
  const Value& cv = CVal(*lit);
  if (cv.IsNull()) {
    return {};
  }
  if (HasType(*lhs, TT::kFunctionCallExp)) {
    const auto& fn = AsFn(*lhs);
    // 1. Non-boundary DATE_TRUNC/DATETIME_TRUNC/TIMESTAMP_TRUNC(..., 'UTC').
    if (allow_null_collapse && (op == BO::kEquals || op == BO::kNotEquals)) {
      if (const auto tb = ComputeTruncBucket(fn, cv, schema);
          tb.has_value() && !tb->on_boundary && SafeDup(tb->target)) {
        return op == BO::kEquals ? Lit(Value(false))
                                 : EmitNotNullOrTrue(tb->target);
      }
    }
    // 2. Out-of-range / tautological EXTRACT(part FROM d) <op> k.
    if (allow_null_collapse && fn.Args().size() == 1 && fn.Args()[0]) {
      int64_t kv = 0;
      const std::string low = AsciiToLower(fn.FuncName());
      if (low != "extract_year" && AsI64C(*lit, &kv) && SafeDup(fn.Args()[0])) {
        if (const OSB asb = ResolveStaticType(fn.Args()[0], schema)) {
          if (const auto pr = ExtractPartRange(low, asb->type)) {
            if (op == BO::kNotEquals) {
              if (kv < pr->lo || kv > pr->hi) {
                return EmitNotNullOrTrue(fn.Args()[0]);
              }
            } else {
              const I64Range hit =
                  IntersectI64(*pr, SolveLinearI128(1, 0, op, kv));
              if (hit.empty) {
                return Lit(Value(false));
              }
              if (hit.lo == pr->lo && hit.hi == pr->hi) {
                return EmitNotNullOrTrue(fn.Args()[0]);
              }
            }
          }
        }
      }
    }
    // 3. DATE_DIFF(d, c, 'DAY') <op> k and DATE_DIFF(c, d, 'DAY') <op> k.
    int64_t kv = 0;
    if (fn.Args().size() == 3 && IdEq(fn.FuncName(), "date_diff") &&
        AsI64C(*lit, &kv) && IsConst(fn.Args()[2]) &&
        !CVal(fn.Args()[2]).IsNull() &&
        CVal(fn.Args()[2]).type == VT::kVarChar &&
        IdEq(CVal(fn.Args()[2]).value.varchar_value, "day")) {
      const auto is_date_col = [&](const E& e) {
        if (!e || IsConst(e) || !SafeDup(e)) {
          return false;
        }
        const OSB sb = ResolveSBType(e, schema);
        return sb && sb->type == VT::kDate;
      };
      const auto is_date_lit = [](const E& e) {
        return IsConst(e) && !CVal(e).IsNull() && CVal(e).type == VT::kDate &&
               CVal(e).DateDays() >= kDateMinDays &&
               CVal(e).DateDays() <= kDateMaxDays;
      };
      const E* d_ptr = nullptr;
      int64_t c_days = 0;
      bool d_first = true;
      if (is_date_col(fn.Args()[0]) && is_date_lit(fn.Args()[1])) {
        d_ptr = &fn.Args()[0];
        c_days = CVal(fn.Args()[1]).DateDays();
        d_first = true;
      } else if (is_date_lit(fn.Args()[0]) && is_date_col(fn.Args()[1])) {
        d_ptr = &fn.Args()[1];
        c_days = CVal(fn.Args()[0]).DateDays();
        d_first = false;
      }
      if (d_ptr != nullptr) {
        const I64Range full{kDateMinDays, kDateMaxDays, false};
        const I128 m = d_first ? 1 : -1;
        const I128 off =
            d_first ? -static_cast<I128>(c_days) : static_cast<I128>(c_days);
        if (op == BO::kNotEquals) {
          return EmitDateRangeMinus(*d_ptr, full,
                                    SolveLinearI128(m, off, BO::kEquals, kv),
                                    allow_null_collapse);
        }
        return EmitDateRangePred(
            *d_ptr, IntersectI64(full, SolveLinearI128(m, off, op, kv)),
            allow_null_collapse);
      }
    }
  }
  // 4. DATE_ADD/DATE_SUB (DAY/WEEK/MONTH/QUARTER/YEAR), d +/- INTERVAL, and
  //    d +/- int when preceding bounds prove all shifted dates stay inside
  //    [kDateMinDays, kDateMaxDays] (never masks OOB date errors).
  if (cv.type == VT::kDate && cv.DateDays() >= kDateMinDays &&
      cv.DateDays() <= kDateMaxDays) {
    if (const auto sh = ExtractDateShift(*lhs, schema)) {
      I64Range dr{kDateMinDays, kDateMaxDays, false};
      for (const E& c : preceding) {
        const E* pl = nullptr;
        const E* pr_lit = nullptr;
        BO pop = BO::kEquals;
        if (!MatchExprCmpConst(c, &pl, &pop, &pr_lit) ||
            pop == BO::kNotEquals || !Same(*pl, sh->d) ||
            CVal(*pr_lit).IsNull() || CVal(*pr_lit).type != VT::kDate) {
          continue;
        }
        dr = IntersectI64(dr,
                          SolveLinearI128(1, 0, pop, CVal(*pr_lit).DateDays()));
      }
      if (sh->months == 0) {
        const I128 target_days =
            static_cast<I128>(cv.DateDays()) - static_cast<I128>(sh->days);
        if (target_days < kDateMinDays || target_days > kDateMaxDays) {
          return {};
        }
        if (sh->days == 0 ||
            (!dr.empty && static_cast<I128>(dr.lo) + sh->days >= kDateMinDays &&
             static_cast<I128>(dr.hi) + sh->days <= kDateMaxDays)) {
          return Bin(
              sh->d, op,
              Lit(Value::DateFromDays(static_cast<int64_t>(target_days))));
        }
      } else if (!dr.empty) {
        const auto apply_shift = [&](int64_t base) -> StatusOr<int64_t> {
          ASSIGN_OR_RETURN(int64_t, m,
                           TryAddDateIntervalDays(base, sh->months, "month"));
          return sh->days != 0 ? TryAddDateIntervalDays(m, sh->days, "day")
                               : StatusOr<int64_t>(m);
        };
        if (apply_shift(dr.lo).HasValue() && apply_shift(dr.hi).HasValue()) {
          const int64_t cv_days = cv.DateDays();
          const auto eval_ge = [&](int64_t x) {
            const auto r = apply_shift(x);
            return r.HasValue() && r.Value() >= cv_days;
          };
          const auto eval_gt = [&](int64_t x) {
            const auto r = apply_shift(x);
            return r.HasValue() && r.Value() > cv_days;
          };
          const auto f_ge = FirstInClosedRange(dr.lo, dr.hi, eval_ge);
          const auto f_gt = FirstInClosedRange(dr.lo, dr.hi, eval_gt);
          const auto ge_r = [&](std::optional<int64_t> f) -> I64Range {
            return f ? I64Range{*f, dr.hi, false} : I64Range{0, 0, true};
          };
          const auto lt_r = [&](std::optional<int64_t> f) -> I64Range {
            if (!f) return dr;
            return *f <= dr.lo ? I64Range{0, 0, true}
                               : I64Range{dr.lo, *f - 1, false};
          };
          if (op == BO::kNotEquals) {
            return EmitDateRangeMinus(sh->d, dr,
                                      IntersectI64(ge_r(f_ge), lt_r(f_gt)),
                                      allow_null_collapse);
          }
          I64Range sol{0, 0, true};
          switch (op) {
            case BO::kLessThan:
              sol = lt_r(f_ge);
              break;
            case BO::kLessThanEquals:
              sol = lt_r(f_gt);
              break;
            case BO::kGreaterThanEquals:
              sol = ge_r(f_ge);
              break;
            case BO::kGreaterThan:
              sol = ge_r(f_gt);
              break;
            case BO::kEquals:
              sol = IntersectI64(ge_r(f_ge), lt_r(f_gt));
              break;
            default:
              return {};
          }
          return EmitDateRangePred(sh->d, sol, allow_null_collapse);
        }
      }
    }
  }
  return {};
}

std::optional<std::pair<int, int>> MatchMonthStart(const Value& v, VT expect) {
  if (v.IsNull() || v.type != expect) {
    return std::nullopt;
  }
  int64_t days = 0;
  if (expect == VT::kDate) {
    days = v.DateDays();
  } else if (expect == VT::kDatetime) {
    const TimestampValue tv = v.AsDatetime();
    if (!tv.IsValid() || tv.nanos != 0 || tv.seconds % kSecondsPerDay != 0) {
      return std::nullopt;
    }
    days = tv.seconds / kSecondsPerDay;
  } else {
    return std::nullopt;
  }
  if (days < kDateMinDays || days > kDateMaxDays) {
    return std::nullopt;
  }
  const std::chrono::year_month_day ymd{
      std::chrono::sys_days{std::chrono::days{days}}};
  if (static_cast<unsigned>(ymd.day()) != 1) {
    return std::nullopt;
  }
  const int y = static_cast<int>(ymd.year());
  const int m = static_cast<int>(static_cast<unsigned>(ymd.month()));
  return (y >= 1 && y <= 9999 && m >= 1 && m <= 12)
             ? std::optional<std::pair<int, int>>({y, m})
             : std::nullopt;
}

std::optional<int> MatchJan1Year(const Value& v, VT expect) {
  const auto ym = MatchMonthStart(v, expect);
  return (ym && ym->second == 1) ? std::optional<int>(ym->first) : std::nullopt;
}

E R_DateArithAndExtractSargable(const E& expr) {
  const Schema* schema = NEmpS();
  if (schema == nullptr) {
    return {};
  }
  if (AsBin(expr).Op() != BO::kAnd) {
    return TryRewriteDateArithOrExtractCmp(expr, *schema, {}, true);
  }
  VE conjs = SplitConjuncts(expr);
  const std::vector<bool> tail_safe = TrailingConjunctsSafe(conjs);
  bool changed = false;
  for (size_t i = 0; i < conjs.size(); ++i) {
    if (E rw = TryRewriteDateArithOrExtractCmp(
            conjs[i], *schema, std::span<const E>(conjs.data(), i),
            tail_safe[i])) {
      conjs[i] = std::move(rw);
      changed = true;
    }
  }
  // Fuse d >= Y-01-01 AND d < (Y+1)-01-01 AND EXTRACT(MONTH FROM d) = M into a
  // single month range [Y-M-01, next_month(Y, M)) when intervening conjuncts
  // cannot throw (preserves short-circuit error order).
  for (size_t im = 0; im < conjs.size(); ++im) {
    if (!conjs[im]) continue;
    const E* ml = nullptr;
    const E* mlit = nullptr;
    BO mop = BO::kEquals;
    int64_t mv = 0;
    if (!MatchExprCmpConst(conjs[im], &ml, &mop, &mlit) || mop != BO::kEquals ||
        !HasType(*ml, TT::kFunctionCallExp) || !AsI64C(*mlit, &mv) || mv < 1 ||
        mv > 12) {
      continue;
    }
    const auto& fn = AsFn(*ml);
    if (AsciiToLower(fn.FuncName()) != "extract_month" ||
        fn.Args().size() != 1 || !fn.Args()[0] || !SafeDup(fn.Args()[0])) {
      continue;
    }
    const E& d = fn.Args()[0];
    const OSB dsb = ResolveSBType(d, *schema);
    if (!dsb || (dsb->type != VT::kDate && dsb->type != VT::kDatetime)) {
      continue;
    }
    std::optional<size_t> ilo;
    std::optional<size_t> ihi;
    int year = 0;
    for (size_t j = 0; j < conjs.size(); ++j) {
      if (j == im || !conjs[j]) continue;
      const E* jl = nullptr;
      const E* jlit = nullptr;
      BO jop = BO::kEquals;
      if (!MatchExprCmpConst(conjs[j], &jl, &jop, &jlit) || !Same(*jl, d)) {
        continue;
      }
      if (jop == BO::kGreaterThanEquals && !ilo) {
        if (const auto y = MatchJan1Year(CVal(*jlit), dsb->type);
            y && *y >= 1 && *y <= 9998) {
          ilo = j;
          year = *y;
        }
      }
    }
    if (!ilo) continue;
    for (size_t j = 0; j < conjs.size(); ++j) {
      if (j == im || j == *ilo || !conjs[j]) continue;
      const E* jl = nullptr;
      const E* jlit = nullptr;
      BO jop = BO::kEquals;
      if (!MatchExprCmpConst(conjs[j], &jl, &jop, &jlit) || !Same(*jl, d) ||
          jop != BO::kLessThan) {
        continue;
      }
      if (const auto y = MatchJan1Year(CVal(*jlit), dsb->type);
          y && *y == year + 1) {
        ihi = j;
        break;
      }
    }
    if (!ihi) continue;
    const size_t lo_idx = std::min({im, *ilo, *ihi});
    const size_t hi_idx = std::max({im, *ilo, *ihi});
    bool mid_safe = true;
    for (size_t k = lo_idx; k <= hi_idx; ++k) {
      if (k == im || k == *ilo || k == *ihi || !conjs[k]) continue;
      if (!SafeBooleanOperand(conjs[k])) {
        mid_safe = false;
        break;
      }
    }
    if (!mid_safe) continue;
    const int m = static_cast<int>(mv);
    const int ny = m == 12 ? year + 1 : year;
    const int nm = m == 12 ? 1 : m + 1;
    const E d_copy = d;
    conjs[*ilo] = Bin(d_copy, BO::kGreaterThanEquals,
                      MakeTemporalBoundaryLit(dsb->type, year, m, 1));
    conjs[*ihi] = Bin(d_copy, BO::kLessThan,
                      MakeTemporalBoundaryLit(dsb->type, ny, nm, 1));
    conjs[im].reset();
    changed = true;
  }
  // Fuse d >= Y-M-01 AND d < next_month(Y, M) AND EXTRACT(DAY FROM d) = D into
  // an exact day equality (DATE) or single-day half-open range (DATETIME), or
  // FALSE when D exceeds the month's last day (e.g. Feb 30).
  for (size_t id = 0; id < conjs.size(); ++id) {
    if (!conjs[id]) continue;
    const E* dl = nullptr;
    const E* dlit = nullptr;
    BO dop = BO::kEquals;
    int64_t dv = 0;
    if (!MatchExprCmpConst(conjs[id], &dl, &dop, &dlit) || dop != BO::kEquals ||
        !HasType(*dl, TT::kFunctionCallExp) || !AsI64C(*dlit, &dv) || dv < 1 ||
        dv > 31) {
      continue;
    }
    const auto& fn = AsFn(*dl);
    if (AsciiToLower(fn.FuncName()) != "extract_day" || fn.Args().size() != 1 ||
        !fn.Args()[0] || !SafeDup(fn.Args()[0])) {
      continue;
    }
    const E& d = fn.Args()[0];
    const OSB dsb = ResolveSBType(d, *schema);
    if (!dsb || (dsb->type != VT::kDate && dsb->type != VT::kDatetime)) {
      continue;
    }
    std::optional<size_t> ilo;
    std::optional<size_t> ihi;
    int year = 0;
    int month = 0;
    for (size_t j = 0; j < conjs.size(); ++j) {
      if (j == id || !conjs[j]) continue;
      const E* jl = nullptr;
      const E* jlit = nullptr;
      BO jop = BO::kEquals;
      if (!MatchExprCmpConst(conjs[j], &jl, &jop, &jlit) || !Same(*jl, d) ||
          jop != BO::kGreaterThanEquals) {
        continue;
      }
      if (const auto ym = MatchMonthStart(CVal(*jlit), dsb->type);
          ym && ym->first >= 1 && ym->first <= 9998) {
        ilo = j;
        year = ym->first;
        month = ym->second;
        break;
      }
    }
    if (!ilo) continue;
    const int ny = month == 12 ? year + 1 : year;
    const int nm = month == 12 ? 1 : month + 1;
    for (size_t j = 0; j < conjs.size(); ++j) {
      if (j == id || j == *ilo || !conjs[j]) continue;
      const E* jl = nullptr;
      const E* jlit = nullptr;
      BO jop = BO::kEquals;
      if (!MatchExprCmpConst(conjs[j], &jl, &jop, &jlit) || !Same(*jl, d) ||
          jop != BO::kLessThan) {
        continue;
      }
      if (const auto ym = MatchMonthStart(CVal(*jlit), dsb->type);
          ym && ym->first == ny && ym->second == nm) {
        ihi = j;
        break;
      }
    }
    if (!ihi) continue;
    const size_t lo_idx = std::min({id, *ilo, *ihi});
    const size_t hi_idx = std::max({id, *ilo, *ihi});
    bool mid_safe = true;
    for (size_t k = lo_idx; k <= hi_idx; ++k) {
      if (k == id || k == *ilo || k == *ihi || !conjs[k]) continue;
      if (!SafeBooleanOperand(conjs[k])) {
        mid_safe = false;
        break;
      }
    }
    if (!mid_safe) continue;
    const int day = static_cast<int>(dv);
    const int last_day =
        static_cast<int>(static_cast<unsigned>(std::chrono::year_month_day_last{
            std::chrono::year{year},
            std::chrono::month_day_last{std::chrono::month{
                static_cast<unsigned>(month)}}}.day()));
    if (day > last_day) {
      bool after_safe = true;
      for (size_t k = hi_idx + 1; k < conjs.size(); ++k) {
        if (conjs[k] && !SafeBooleanOperand(conjs[k])) {
          after_safe = false;
          break;
        }
      }
      if (!after_safe) continue;
      conjs[lo_idx] = Lit(Value(false));
      if (*ilo != lo_idx) conjs[*ilo].reset();
      if (*ihi != lo_idx) conjs[*ihi].reset();
      if (id != lo_idx) conjs[id].reset();
      changed = true;
      continue;
    }
    const E d_copy = d;
    if (dsb->type == VT::kDate) {
      conjs[*ilo] = Bin(d_copy, BO::kEquals,
                        MakeTemporalBoundaryLit(VT::kDate, year, month, day));
      conjs[*ihi].reset();
    } else {
      const int64_t next_days = CivilYmdToDays(year, month, day) + 1;
      conjs[*ilo] =
          Bin(d_copy, BO::kGreaterThanEquals,
              MakeTemporalBoundaryLit(VT::kDatetime, year, month, day));
      conjs[*ihi] = Bin(d_copy, BO::kLessThan,
                        Lit(Value::Datetime(
                            TimestampValue{next_days * kSecondsPerDay, 0, 0})));
    }
    conjs[id].reset();
    changed = true;
  }
  if (!changed) {
    return {};
  }
  VE out;
  out.reserve(conjs.size());
  for (E& c : conjs) {
    if (c) out.push_back(std::move(c));
  }
  return CombineConjuncts(out);
}

bool IsUncollatedPlainStrTarget(const E& e, const Schema& schema) {
  if (!e || IsConst(e) || !SafeDup(e) || !IsPlainStr(e) ||
      HasCaseInsensitiveCollation(e)) {
    return false;
  }
  const OSB sb = ResolveSBType(e, schema);
  return sb && sb->type == VT::kVarChar && sb->collation == Collation::kNone;
}

bool IsUncollatedPlainStrLit(const E& e) {
  return IsConst(e) && !CVal(e).IsNull() && CVal(e).type == VT::kVarChar &&
         IsPlainStr(e) && CollationOf(CVal(e)) == Collation::kNone &&
         !CVal(e).IsCaseInsensitive();
}

bool IsAllAscii(SV s) {
  return std::ranges::all_of(
      s, [](char c) { return static_cast<unsigned char>(c) < 0x80; });
}

bool RegexHasTopLevelAlt(SV rem) {
  // Reject POSIX character classes conservatively so nested `[:...:]` brackets
  // cannot confuse character-class / paren-depth tracking.
  if (rem.find("[:") != kNpos) {
    return true;
  }
  int depth = 0;
  bool in_class = false;
  size_t class_body_start = 0;
  for (size_t i = 0; i < rem.size(); ++i) {
    const char c = rem[i];
    if (c == '\\') {
      ++i;
      continue;
    }
    if (in_class) {
      if (c == ']' && i > class_body_start) in_class = false;
      continue;
    }
    if (c == '[') {
      in_class = true;
      class_body_start =
          (i + 1 < rem.size() && rem[i + 1] == '^') ? i + 2 : i + 1;
    } else if (c == '(') {
      ++depth;
    } else if (c == ')') {
      if (depth == 0) return true;
      --depth;
    } else if (c == '|' && depth == 0) {
      return true;
    }
  }
  return depth != 0 || in_class;
}

E R_LikeAndRegexPrefixEnvelope(const E& expr) {
  const Schema* schema = NEmpS();
  if (schema == nullptr) {
    return {};
  }
  const VE conjuncts = SplitConjuncts(expr);
  VE result;
  result.reserve(conjuncts.size());
  bool changed = false;

  const auto check_bounds = [](const VE& list, const E& target, SV lo,
                               const std::optional<std::string>& hi,
                               bool* has_lo, bool* has_hi) {
    const auto visit = [&](const E& item) {
      const E* lhs = nullptr;
      const E* lit = nullptr;
      BO op = BO::kEquals;
      if (!MatchExprCmpConst(item, &lhs, &op, &lit) || !Same(*lhs, target) ||
          !IsUncollatedPlainStrLit(*lit)) {
        return;
      }
      const SV v = CVal(*lit).value.varchar_value;
      if (op == BO::kEquals) {
        *has_lo = true;
        *has_hi = true;
      } else if ((op == BO::kGreaterThanEquals || op == BO::kGreaterThan) &&
                 v >= lo) {
        *has_lo = true;
      } else if (hi && ((op == BO::kLessThan && v <= *hi) ||
                        (op == BO::kLessThanEquals && v < *hi))) {
        *has_hi = true;
      }
    };
    for (const E& e : list) {
      visit(e);
    }
  };

  for (const E& c : conjuncts) {
    const E* target = nullptr;
    std::string prefix;
    if (IsBinOp(c, BO::kLike) &&
        IsUncollatedPlainStrTarget(AsBin(c).Left(), *schema) &&
        IsUncollatedPlainStrLit(AsBin(c).Right())) {
      const SV sv = CVal(AsBin(c).Right()).value.varchar_value;
      if (!HasTrailingUnescapedBackslash(sv)) {
        bool saw_escape = false;
        size_t i = 0;
        while (i < sv.size()) {
          if (sv[i] == '\\') {
            saw_escape = true;
            prefix.push_back(sv[i + 1]);
            i += 2;
          } else if (sv[i] == '%' || sv[i] == '_') {
            break;
          } else {
            prefix.push_back(sv[i++]);
          }
        }
        // Leave wildcard-free patterns to like_literal_equality and pure-ASCII
        // unescaped `prefix%` to plan/optimizer.cpp RewritePrefixLike (which
        // replaces the LIKE without keeping a residual).
        const bool pure_prefix_pct = !saw_escape && i + 1 == sv.size() &&
                                     sv[i] == '%' && IsAllAscii(prefix);
        if (!prefix.empty() && i < sv.size() && !pure_prefix_pct) {
          target = &AsBin(c).Left();
        }
      }
    } else if (HasType(c, TT::kFunctionCallExp)) {
      const auto& fn = AsFn(c);
      const std::string low = AsciiToLower(fn.FuncName());
      if ((low == "regexp_contains" || low == "regexp_like" ||
           low == "regexp_match") &&
          fn.Args().size() == 2 &&
          IsUncollatedPlainStrTarget(fn.Args()[0], *schema) &&
          IsUncollatedPlainStrLit(fn.Args()[1])) {
        const Value& pat = CVal(fn.Args()[1]);
        std::string rem;
        if (ExtractRegexPrefix(pat.value.varchar_value, prefix, rem) &&
            rem.find("(?") == kNpos && !RegexHasTopLevelAlt(rem)) {
          if (!rem.empty() &&
              (rem[0] == '?' || rem[0] == '*' || rem[0] == '{')) {
            if (prefix.empty() ||
                static_cast<unsigned char>(prefix.back()) >= 0x80) {
              prefix.clear();
            } else {
              prefix.pop_back();
            }
          }
          if (!prefix.empty() &&
              ExecuteFunction(low, {Value(std::string{}), pat}).HasValue()) {
            target = &fn.Args()[0];
          }
        }
      }
    }
    if (target != nullptr) {
      std::optional<std::string> hi = prefix;
      while (!hi->empty() && static_cast<unsigned char>(hi->back()) == 0xFF) {
        hi->pop_back();
      }
      if (hi->empty()) {
        hi.reset();
      } else {
        hi->back() =
            static_cast<char>(static_cast<unsigned char>(hi->back()) + 1U);
      }
      bool has_lo = false;
      bool has_hi = !hi.has_value();
      check_bounds(conjuncts, *target, prefix, hi, &has_lo, &has_hi);
      check_bounds(result, *target, prefix, hi, &has_lo, &has_hi);
      if (!has_lo) {
        result.push_back(Bin(*target, BO::kGreaterThanEquals,
                             Lit(Value(std::string(prefix)))));
        changed = true;
      }
      if (!has_hi) {
        result.push_back(
            Bin(*target, BO::kLessThan, Lit(Value(std::move(*hi)))));
        changed = true;
      }
    }
    result.push_back(c);
  }
  return changed ? CombineConjuncts(result) : E{};
}

E R_StringCaseAndPrefixSimplify(const E& expr) {
  const Schema* schema = NEmpS();
  if (schema == nullptr) {
    return {};
  }
  const E* lhs = nullptr;
  const E* lit = nullptr;
  BO op = BO::kEquals;
  if (!MatchExprCmpConst(expr, &lhs, &op, &lit) ||
      !HasType(*lhs, TT::kFunctionCallExp)) {
    return {};
  }
  const auto& fn = AsFn(*lhs);
  const std::string low = AsciiToLower(fn.FuncName());

  int64_t nv = 0;
  if (fn.Args().size() == 1 && fn.Args()[0] && !IsConst(fn.Args()[0]) &&
      SafeDup(fn.Args()[0]) && IsPlainStr(fn.Args()[0]) && AsI64C(*lit, &nv) &&
      WordIn(" length char_length character_length byte_length octet_length ",
             low)) {
    const E& x = fn.Args()[0];
    const OSB xs = ResolveSBType(x, *schema);
    if (xs && xs->type == VT::kVarChar && !xs->is_json) {
      if (op == BO::kNotEquals) {
        if (nv < 0) return EmitNotNullOrTrue(x);
        if (nv == 0) return Bin(x, BO::kNotEquals, Lit(Value(std::string{})));
        return {};
      }
      const I64Range hit =
          IntersectI64({0, kI64Max, false}, SolveLinearI128(1, 0, op, nv));
      if (hit.empty) return Lit(Value(false));
      if (hit.lo == 0 && hit.hi == kI64Max) return EmitNotNullOrTrue(x);
      if (hit.lo == 0 && hit.hi == 0) {
        return Bin(x, BO::kEquals, Lit(Value(std::string{})));
      }
      if (hit.lo == 1 && hit.hi == kI64Max) {
        return Bin(x, BO::kNotEquals, Lit(Value(std::string{})));
      }
    }
    return {};
  }

  if ((op != BO::kEquals && op != BO::kNotEquals) ||
      !IsUncollatedPlainStrLit(*lit)) {
    return {};
  }
  const SV sv = CVal(*lit).value.varchar_value;
  const bool is_eq = (op == BO::kEquals);

  if ((low == "lower" || low == "upper") && fn.Args().size() == 1) {
    const E& x = fn.Args()[0];
    const bool impossible =
        low == "lower" ? std::ranges::any_of(
                             sv, [](char c) { return c >= 'A' && c <= 'Z'; })
                       : std::ranges::any_of(
                             sv, [](char c) { return c >= 'a' && c <= 'z'; });
    if (IsUncollatedPlainStrTarget(x, *schema)) {
      if (impossible) {
        return is_eq ? Lit(Value(false)) : EmitNotNullOrTrue(x);
      }
      return {};
    }
    // SARGable UPPER/LOWER on und:ci collated columns (#upperidx):
    // under ASCII case-insensitive collation (`und:ci`), UPPER(x) = 'N42'
    // (for an all-ASCII literal with no lowercase letters) is identical to
    // `x = 'N42'`.
    const OSB xs = ResolveSBType(x, *schema);
    if (xs && xs->type == VT::kVarChar && !xs->is_json &&
        xs->collation == Collation::kCaseInsensitive && IsAllAscii(sv) &&
        !impossible) {
      return Bin(x, op, *lit);
    }
    return {};
  }

  const E* in_ptr = nullptr;
  int64_t n = -1;
  int64_t pos = 0;
  if (low == "left" && fn.Args().size() == 2 && AsI64C(fn.Args()[1], &n)) {
    in_ptr = &fn.Args()[0];
  } else if ((low == "substr" || low == "substring") && fn.Args().size() == 3 &&
             AsI64C(fn.Args()[1], &pos) && pos == 1 &&
             AsI64C(fn.Args()[2], &n)) {
    in_ptr = &fn.Args()[0];
  }
  if (in_ptr == nullptr || n < 0 ||
      !IsUncollatedPlainStrTarget(*in_ptr, *schema) || !IsAllAscii(sv)) {
    return {};
  }
  if (sv.size() > static_cast<uint64_t>(n)) {
    return is_eq ? Lit(Value(false)) : EmitNotNullOrTrue(*in_ptr);
  }
  if (n == 0 && sv.empty()) {
    return is_eq ? EmitNotNullOrTrue(*in_ptr) : Lit(Value(false));
  }
  return {};
}

E R_CoalesceSargable(const E& expr) {
  const Schema* schema = NEmpS();
  if (schema == nullptr) {
    return {};
  }
  const E* lhs = nullptr;
  const E* lit = nullptr;
  BO op = BO::kEquals;
  if (!MatchExprCmpConst(expr, &lhs, &op, &lit) ||
      !HasType(*lhs, TT::kFunctionCallExp) || CVal(*lit).IsNull()) {
    return {};
  }
  const auto& fn = AsFn(*lhs);
  if ((!IdEq(fn.FuncName(), "coalesce") && !IdEq(fn.FuncName(), "ifnull")) ||
      fn.Args().size() != 2) {
    return {};
  }
  const E& x = fn.Args()[0];
  const E& c = fn.Args()[1];
  if (!x || IsConst(x) || !SafeDup(x) || !IsConst(c) || CVal(c).IsNull()) {
    return {};
  }
  const OSB xs = ResolveSBType(x, *schema);
  const OSB cs = ResolveSBType(c, *schema);
  const OSB ks = ResolveSBType(*lit, *schema);
  OSB merged;
  if (!xs || !cs || !ks || !MergeSB(merged, *xs) || !MergeSB(merged, *cs) ||
      !merged || !SBComparable(*merged, *ks)) {
    return {};
  }
  const SOV ck = TryEvaluateBinary(op, CVal(c), CVal(*lit));
  if (!ck.HasValue() || ck.Value().IsNull()) {
    return {};
  }
  E cmp = Bin(x, op, *lit);
  if (!ck.Value().Truthy() || IsProvenNotNull(x)) {
    return cmp;
  }
  return Bin(Un(x, UO::kIsNull), BO::kOr, std::move(cmp));
}

E R_ComparisonSelfSimplify(const E& expr) {
  const Schema* schema = NEmpS();
  if (schema == nullptr) {
    return {};
  }
  const auto& bin = AsBin(expr);
  const BO op = bin.Op();
  const E& l = bin.Left();
  const E& r = bin.Right();
  if (!IsComparison(op) || !HasType(l, TT::kColumnValue) ||
      !HasType(r, TT::kColumnValue)) {
    return {};
  }
  const Column* col = FindUniqueCol(*schema, AsCol(l).GetColumnName());
  if (col == nullptr ||
      col != FindUniqueCol(*schema, AsCol(r).GetColumnName())) {
    return {};
  }
  // Exclude DOUBLE (NaN != NaN), ARRAY, STRUCT, and VECTOR bytes.
  const VT t = col->Type();
  const bool reflexive =
      t == VT::kInt64 || t == VT::kDate || t == VT::kTimestamp ||
      t == VT::kDatetime || t == VT::kTime || t == VT::kInterval ||
      t == VT::kNumeric || (t == VT::kVarChar && IsPlainStr(l)) ||
      (t == VT::kBytes && !col->IsVector());
  if (!reflexive) {
    return {};
  }
  if (op == BO::kEquals || op == BO::kLessThanEquals ||
      op == BO::kGreaterThanEquals) {
    return EmitNotNullOrTrue(l);
  }
  return Lit(Value(false));
}

std::optional<SargDomain> ResolveSargDomain(
    const E& target, const Schema& schema,
    Collation lit_coll = Collation::kNone, bool allow_ci = true);

E R_OrVarcharInEnvelope(const E& expr) {
  const Schema* schema = NEmpS();
  if (schema == nullptr) {
    return {};
  }
  constexpr size_t kMaxDisjuncts = 32;
  constexpr size_t kMaxUnionSize = 32;
  const VE conjuncts = SplitConjuncts(expr);
  VE result;
  result.reserve(conjuncts.size());
  bool changed = false;

  const auto is_envelope_lit = [](const E& e, const SargDomain& dom) -> bool {
    if (!IsConst(e) || HasParam(e) || !dom.IsValidValue(CVal(e))) {
      return false;
    }
    return dom.type != VT::kVarChar ||
           (IsPlainStr(e) && CollationOf(CVal(e)) == Collation::kNone &&
            !CVal(e).IsCaseInsensitive());
  };

  const auto extract_lits = [&](const E& atom, const E** tgt_out,
                                SargDomain* dom_out, VE* lits_out) -> bool {
    const E* lhs = nullptr;
    const E* lit = nullptr;
    BO op = BO::kEquals;
    if (MatchExprCmpConst(atom, &lhs, &op, &lit) && op == BO::kEquals) {
      const auto dom = ResolveSargDomain(*lhs, *schema, Collation::kNone,
                                         /*allow_ci=*/false);
      if (dom && is_envelope_lit(*lit, *dom)) {
        *tgt_out = lhs;
        *dom_out = *dom;
        lits_out->push_back(*lit);
        return true;
      }
      return false;
    }
    if (HasType(atom, TT::kInExp)) {
      const auto& in = AsIn(atom);
      if (in.list_.empty() || in.list_.size() > kMaxUnionSize) {
        return false;
      }
      const auto dom = ResolveSargDomain(in.child_, *schema, Collation::kNone,
                                         /*allow_ci=*/false);
      if (!dom || !AllOf(in.list_, [&](const E& item) {
            return is_envelope_lit(item, *dom);
          })) {
        return false;
      }
      *tgt_out = &in.child_;
      *dom_out = *dom;
      lits_out->insert(lits_out->end(), in.list_.begin(), in.list_.end());
      return true;
    }
    return false;
  };

  const auto already_covered = [&](const VE& list, const E& target,
                                   const SargDomain& dom,
                                   const VE& env) -> bool {
    const auto in_env = [&](const Value& v) {
      return AnyOf(env,
                   [&](const E& k) { return dom.Compare(CVal(k), v) == 0; });
    };
    for (const E& item : list) {
      const E* lhs = nullptr;
      const E* lit = nullptr;
      BO op = BO::kEquals;
      if (MatchExprCmpConst(item, &lhs, &op, &lit) && op == BO::kEquals &&
          Same(*lhs, target) && is_envelope_lit(*lit, dom)) {
        return true;
      }
      if (HasType(item, TT::kInExp) && Same(AsIn(item).child_, target)) {
        const auto& in = AsIn(item);
        const bool subset = AllOf(in.list_, [&](const E& it) {
          return is_envelope_lit(it, dom) && in_env(CVal(it));
        });
        if (subset) {
          return true;
        }
      }
    }
    return false;
  };

  for (const E& c : conjuncts) {
    if (IsBinOp(c, BO::kOr)) {
      const VE disjs = SplitDisjuncts(c);
      if (disjs.size() >= 2 && disjs.size() <= kMaxDisjuncts &&
          AllOf(disjs, SafeBooleanOperand)) {
        std::vector<VE> dconjs;
        dconjs.reserve(disjs.size());
        bool any_compound = false;
        for (const E& d : disjs) {
          VE sc = SplitConjuncts(d);
          any_compound |= sc.size() > 1;
          dconjs.push_back(std::move(sc));
        }
        if (any_compound) {
          VE seen_targets;
          for (const E& a0 : dconjs[0]) {
            const E* tgt = nullptr;
            SargDomain dom;
            VE init_lits;
            if (!extract_lits(a0, &tgt, &dom, &init_lits) ||
                AnyOf(seen_targets,
                      [&](const E& t) { return Same(t, *tgt); })) {
              continue;
            }
            seen_targets.push_back(*tgt);
            VE ordered;
            bool ok = true;
            const auto add_lits = [&](const VE& ls) {
              for (const E& le : ls) {
                if (!AnyOf(ordered, [&](const E& k) {
                      return dom.Compare(CVal(k), CVal(le)) == 0;
                    })) {
                  ordered.push_back(le);
                  if (ordered.size() > kMaxUnionSize) {
                    ok = false;
                    return;
                  }
                }
              }
            };
            add_lits(init_lits);
            for (size_t di = 1; di < dconjs.size() && ok; ++di) {
              bool found = false;
              for (const E& ad : dconjs[di]) {
                const E* dt = nullptr;
                SargDomain ddom;
                VE dl;
                if (extract_lits(ad, &dt, &ddom, &dl) && ddom == dom &&
                    Same(*dt, *tgt)) {
                  add_lits(dl);
                  found = true;
                  break;
                }
              }
              if (!found) {
                ok = false;
              }
            }
            if (!ok || ordered.size() < 2 ||
                already_covered(conjuncts, *tgt, dom, ordered) ||
                already_covered(result, *tgt, dom, ordered)) {
              continue;
            }
            result.push_back(InExp(*tgt, std::move(ordered)));
            changed = true;
          }
        }
      }
    }
    result.push_back(c);
  }
  return changed ? CombineConjuncts(result) : E{};
}

constexpr size_t kMaxSargAtomPoints = 256;

std::optional<SargDomain> ResolveSargDomain(const E& target,
                                            const Schema& schema,
                                            Collation lit_coll, bool allow_ci) {
  if (!target || IsConst(target) || !SafeDup(target) || HasParam(target)) {
    return std::nullopt;
  }
  const OSB sb = ResolveSBType(target, schema);
  if (!sb || sb->is_json || sb->is_boolean) {
    return std::nullopt;
  }
  if (sb->type == VT::kBytes) {
    if (!HasType(target, TT::kColumnValue) || lit_coll != Collation::kNone) {
      return std::nullopt;
    }
    const Column* col = FindUniqueCol(schema, AsCol(target).GetColumnName());
    if (col == nullptr || col->IsVector()) {
      return std::nullopt;
    }
    return SargDomain{VT::kBytes, false, Collation::kNone};
  }
  if (sb->type == VT::kVarChar) {
    if (!IsPlainStr(target)) {
      return std::nullopt;
    }
    Collation tc = sb->collation;
    if (HasCaseInsensitiveCollation(target)) {
      if (tc == Collation::kBinary) {
        return std::nullopt;
      }
      tc = Collation::kCaseInsensitive;
    }
    if (lit_coll != Collation::kNone && tc != lit_coll) {
      return std::nullopt;
    }
    const Collation eff = ResolveCollation(tc, lit_coll);
    if (!allow_ci && eff == Collation::kCaseInsensitive) {
      return std::nullopt;
    }
    const SargDomain dom{VT::kVarChar, false, eff};
    return dom.IsSupported() ? std::optional<SargDomain>(dom) : std::nullopt;
  }
  if (lit_coll != Collation::kNone) {
    return std::nullopt;
  }
  const SargDomain dom{sb->type, sb->is_unsigned, Collation::kNone};
  return dom.IsSupported() ? std::optional<SargDomain>(dom) : std::nullopt;
}

struct SargAtom {
  E target;
  SargDomain domain;
  SargSet set;
  bool is_eq{false};
  bool is_in{false};
  bool is_not_in{false};
  bool is_neq{false};
  VE in_items;

  SargAtom(E t, SargDomain d, SargSet s)
      : target(std::move(t)), domain(d), set(std::move(s)) {}
};

std::optional<Value> ExtractSargLiteral(const E& expr) {
  if (!expr || HasParam(expr)) {
    return std::nullopt;
  }
  if (IsConst(expr)) {
    return CVal(expr);
  }
  if (HasType(expr, TT::kIntervalExp) && expr->TouchedColumns().empty()) {
    const SOV v = Eval0(expr);
    if (v.HasValue() && v.Value().type == VT::kInterval) {
      return v.Value();
    }
  }
  return std::nullopt;
}

std::optional<SargAtom> ParseSargInList(const InExpression& in, bool negated,
                                        const Schema& schema,
                                        bool allow_ci = true) {
  if (in.list_.empty() || in.list_.size() > kMaxSargAtomPoints) {
    return std::nullopt;
  }
  const std::optional<Value> first_v = ExtractSargLiteral(in.list_.front());
  if (!first_v || first_v->IsNull()) {
    return std::nullopt;
  }
  const Collation first_lc =
      first_v->type == VT::kVarChar ? CollationOf(*first_v) : Collation::kNone;
  const auto dom = ResolveSargDomain(in.child_, schema, first_lc, allow_ci);
  if (!dom) {
    return std::nullopt;
  }
  std::vector<Value> vals;
  vals.reserve(in.list_.size());
  VE deduped;
  deduped.reserve(in.list_.size());
  for (const E& item : in.list_) {
    const std::optional<Value> v = ExtractSargLiteral(item);
    if (!v || v->IsNull() || !dom->IsValidValue(*v)) {
      return std::nullopt;
    }
    if (dom->type == VT::kVarChar && CollationOf(*v) != first_lc) {
      return std::nullopt;
    }
    if (!AnyOf(deduped, [&](const E& k) {
          const std::optional<Value> kv = ExtractSargLiteral(k);
          return kv && dom->Compare(*kv, *v) == 0;
        })) {
      deduped.push_back(item);
      vals.push_back(*v);
    }
  }
  auto ss = SargSet::FromPoints(*dom, vals);
  if (!ss) {
    return std::nullopt;
  }
  if (negated) {
    *ss = ss->Complement();
  }
  SargAtom atom(in.child_, *dom, std::move(*ss));
  atom.is_in = !negated;
  atom.is_not_in = negated;
  if (!negated) {
    atom.in_items = std::move(deduped);
  }
  return atom;
}

std::optional<SargAtom> ParseSargAtom(const E& expr, const Schema& schema) {
  if (!expr) {
    return std::nullopt;
  }
  const E* lhs = nullptr;
  const E* lit = nullptr;
  BO op = BO::kEquals;
  if (MatchExprCmpConst(expr, &lhs, &op, &lit)) {
    if (HasParam(*lit) || CVal(*lit).IsNull()) {
      return std::nullopt;
    }
    const Value& v = CVal(*lit);
    const Collation lc =
        v.type == VT::kVarChar ? CollationOf(v) : Collation::kNone;
    const auto dom = ResolveSargDomain(*lhs, schema, lc);
    if (!dom) {
      return std::nullopt;
    }
    auto ss = SargSet::FromComparison(*dom, op, v);
    if (!ss) {
      return std::nullopt;
    }
    SargAtom atom(*lhs, *dom, std::move(*ss));
    atom.is_eq = (op == BO::kEquals);
    atom.is_neq = (op == BO::kNotEquals);
    return atom;
  }
  // `target <op> INTERVAL n unit`: SQL INTERVAL literals stay IntervalExp
  // nodes; a parameter-free, column-free one is an exact constant INTERVAL.
  if (HasType(expr, TT::kBinaryExp) && IsComparison(AsBin(expr).Op())) {
    const auto& bin = AsBin(expr);
    const bool lit_right = HasType(bin.Right(), TT::kIntervalExp);
    const E& tgt = lit_right ? bin.Left() : bin.Right();
    const E& ivx = lit_right ? bin.Right() : bin.Left();
    if (!HasType(ivx, TT::kIntervalExp) || HasType(tgt, TT::kIntervalExp)) {
      return std::nullopt;
    }
    const std::optional<Value> v = ExtractSargLiteral(ivx);
    if (!v || v->type != VT::kInterval) {
      return std::nullopt;
    }
    const BO cmp_op = lit_right ? bin.Op() : FlipComparison(bin.Op());
    const auto dom = ResolveSargDomain(tgt, schema);
    if (!dom || dom->type != VT::kInterval) {
      return std::nullopt;
    }
    auto ss = SargSet::FromComparison(*dom, cmp_op, *v);
    if (!ss) {
      return std::nullopt;
    }
    SargAtom atom(tgt, *dom, std::move(*ss));
    atom.is_eq = (cmp_op == BO::kEquals);
    atom.is_neq = (cmp_op == BO::kNotEquals);
    return atom;
  }
  if (HasType(expr, TT::kInExp)) {
    return ParseSargInList(AsIn(expr), false, schema);
  }
  if (HasType(expr, TT::kUnaryExp) && AsUn(expr).Op() == UO::kNot &&
      HasType(AsUn(expr).Child(), TT::kInExp)) {
    return ParseSargInList(AsIn(AsUn(expr).Child()), true, schema);
  }
  return std::nullopt;
}

E EmitSargInterval(const E& target, const SargDomain& dom,
                   const SargInterval& iv) {
  if (iv.IsSingleton(dom)) {
    return Bin(target, BO::kEquals, Lit(iv.lo->value));
  }
  E lo_e =
      iv.lo ? Bin(target,
                  iv.lo->inclusive ? BO::kGreaterThanEquals : BO::kGreaterThan,
                  Lit(iv.lo->value))
            : E{};
  E hi_e = iv.hi ? Bin(target,
                       iv.hi->inclusive ? BO::kLessThanEquals : BO::kLessThan,
                       Lit(iv.hi->value))
                 : E{};
  if (lo_e && hi_e) {
    return Bin(std::move(lo_e), BO::kAnd, std::move(hi_e));
  }
  return lo_e ? std::move(lo_e) : std::move(hi_e);
}

E EmitSargExcluded(const E& target, const std::vector<Value>& excl) {
  if (excl.size() == 1) {
    return Bin(target, BO::kNotEquals, Lit(excl.front()));
  }
  VE items;
  items.reserve(excl.size());
  for (const Value& v : excl) {
    items.push_back(Lit(v));
  }
  return Un(InExp(target, std::move(items)), UO::kNot);
}

bool NotInNullAlwaysFalse(const InExpression& in, const Schema& schema) {
  if (in.list_.empty() || !in.child_ || !SafeDup(in.child_)) {
    return false;
  }
  bool has_null = false;
  for (const E& item : in.list_) {
    if (IsNullC(item)) {
      has_null = true;
    } else if (!SafeDup(item)) {
      return false;
    }
  }
  if (!has_null) {
    return false;
  }
  const OSB cs = ResolveSBType(in.child_, schema);
  if (!cs) {
    return false;
  }
  for (const E& item : in.list_) {
    if (IsNullC(item)) {
      continue;
    }
    const OSB is = ResolveSBType(item, schema);
    if (!is || !SBComparable(*cs, *is)) {
      return false;
    }
  }
  return true;
}

std::optional<SargSet> TryParseSingleTargetSarg(const E& expr, const E& target,
                                                SargDomain dom,
                                                const Schema& schema,
                                                bool* has_non_point = nullptr,
                                                bool* all_excluded = nullptr,
                                                size_t* source_ivs = nullptr) {
  const auto parse_conj = [&](const E& term) -> std::optional<SargSet> {
    const VE parts = SplitConjuncts(term);
    if (parts.empty()) {
      return std::nullopt;
    }
    std::optional<SargSet> acc;
    for (const E& p : parts) {
      const auto atom = ParseSargAtom(p, schema);
      if (!atom || !Same(atom->target, target) || atom->domain != dom) {
        return std::nullopt;
      }
      if (has_non_point != nullptr && (!atom->is_eq && !atom->is_in)) {
        *has_non_point = true;
      }
      if (all_excluded != nullptr && !(atom->is_neq || atom->is_not_in)) {
        *all_excluded = false;
      }
      acc = acc ? SargSet::Intersect(*acc, atom->set) : atom->set;
      if (acc->Intervals().size() > kMaxSargAtomPoints) {
        return std::nullopt;
      }
    }
    if (has_non_point != nullptr && parts.size() > 1) {
      *has_non_point = true;
    }
    if (source_ivs != nullptr && acc) {
      *source_ivs += acc->Intervals().size();
    }
    return acc;
  };
  if (IsBinOp(expr, BO::kOr)) {
    const VE disjs = SplitDisjuncts(expr);
    if (disjs.size() > 32) {
      return std::nullopt;
    }
    std::optional<SargSet> acc;
    for (const E& d : disjs) {
      auto ds = parse_conj(d);
      if (!ds) {
        return std::nullopt;
      }
      acc = acc ? SargSet::Union(*acc, *ds) : std::move(*ds);
      if (acc->Intervals().size() > kMaxSargAtomPoints) {
        return std::nullopt;
      }
    }
    return acc;
  }
  return parse_conj(expr);
}

// Order closure over column-vs-column comparisons in a predicate-context
// conjunction. Within one exact SargDomain (same type and signedness, no
// implicit coercion; VARCHAR only without a case-insensitive collation; DOUBLE
// is not a SargDomain), `x < y`, `x <= y` and `x = y` are edges of a strict /
// non-strict order (`!=` is not). Only safe conjuncts contribute edges and
// bounds. When `allow_destructive` is true (every conjunct in `conjs` is
// non-throwing, pure, and boolean), the closure also (a) folds the conjunction
// to FALSE on a strict cycle or when a derived constant bound empties a
// column's SargSet, and (b) replaces every weak cycle (a strongly connected
// component of the <=/= graph with at least one non-`=` edge, e.g.
// `a <= b AND b <= c AND c <= a`) by the spanning equality chain
// `a = b AND a = c`. Regardless of `allow_destructive`, (c) appends constant
// bounds implied through the chain (`x < y AND y <= 10` -> `x < 10`) after all
// original conjuncts only when they strictly shrink the column's existing
// SargSet (and do not contradict it when `!allow_destructive`), preserving
// left-to-right short-circuit order, volatility, and errors while bounding
// growth by 2 * kMaxOrderTerms^2 conjuncts per pass.
constexpr size_t kMaxOrderTerms = 16;
constexpr size_t kMaxOrderEdges = 64;

E SargInequalityClosure(const VE& conjs,
                        const std::vector<std::optional<SargAtom>>& atoms,
                        const std::vector<bool>& safe, bool allow_destructive,
                        const Schema& schema) {
  struct Term {
    E expr;
    SargDomain dom;
  };
  struct Edge {
    size_t from;
    size_t to;
    bool strict;
    bool eq;
    size_t conj;
  };
  std::vector<Term> terms;
  std::vector<Edge> edges;
  const auto term_of = [&](const E& e,
                           const SargDomain& dom) -> std::optional<size_t> {
    for (size_t t = 0; t < terms.size(); ++t) {
      if (Same(terms[t].expr, e)) {
        return terms[t].dom == dom ? std::optional<size_t>(t) : std::nullopt;
      }
    }
    if (terms.size() >= kMaxOrderTerms) {
      return std::nullopt;
    }
    terms.push_back({e, dom});
    return terms.size() - 1;
  };
  for (size_t i = 0; i < conjs.size() && edges.size() < kMaxOrderEdges; ++i) {
    if (!safe[i] || atoms[i] || !HasType(conjs[i], TT::kBinaryExp)) {
      continue;
    }
    const auto& bin = AsBin(conjs[i]);
    const BO op = bin.Op();
    if (!IsComparison(op) || op == BO::kNotEquals) {
      continue;
    }
    const E& l = bin.Left();
    const E& r = bin.Right();
    if (!HasType(l, TT::kColumnValue) || !HasType(r, TT::kColumnValue) ||
        Same(l, r)) {
      continue;
    }
    const auto dl = ResolveSargDomain(l, schema, Collation::kNone, false);
    const auto dr = ResolveSargDomain(r, schema, Collation::kNone, false);
    if (!dl || !dr || *dl != *dr) {
      continue;
    }
    const auto tl = term_of(l, *dl);
    const auto tr = tl ? term_of(r, *dr) : std::nullopt;
    if (!tl || !tr) {
      continue;
    }
    const bool swap = op == BO::kGreaterThan || op == BO::kGreaterThanEquals;
    edges.push_back({swap ? *tr : *tl, swap ? *tl : *tr,
                     op == BO::kLessThan || op == BO::kGreaterThan,
                     op == BO::kEquals, i});
  }
  if (edges.empty()) {
    return {};
  }
  const size_t n = terms.size();
  // rel[i * n + j]: 0 unknown, 1 terms[i] <= terms[j], 2 terms[i] < terms[j].
  std::vector<uint8_t> rel(n * n, 0);
  const auto raise = [&](size_t i, size_t j, uint8_t v) {
    rel[(i * n) + j] = std::max(rel[(i * n) + j], v);
  };
  for (const Edge& e : edges) {
    raise(e.from, e.to, e.strict ? 2 : 1);
    if (e.eq) {
      raise(e.to, e.from, 1);
    }
  }
  for (size_t k = 0; k < n; ++k) {
    for (size_t i = 0; i < n; ++i) {
      for (size_t j = 0; j < n; ++j) {
        if (rel[(i * n) + k] != 0 && rel[(k * n) + j] != 0) {
          raise(i, j, std::max(rel[(i * n) + k], rel[(k * n) + j]));
        }
      }
    }
  }
  for (size_t i = 0; i < n; ++i) {
    if (rel[(i * n) + i] == 2) {
      return allow_destructive ? Lit(Value(false)) : E{};
    }
  }
  std::vector<std::optional<SargSet>> sets(n);
  for (const auto& atom : atoms) {
    if (!atom) {
      continue;
    }
    for (size_t t = 0; t < n; ++t) {
      if (terms[t].dom == atom->domain && Same(terms[t].expr, atom->target)) {
        sets[t] = sets[t] ? SargSet::Intersect(*sets[t], atom->set) : atom->set;
      }
    }
  }
  struct Hull {
    std::optional<SargBound> lo;
    std::optional<SargBound> hi;
  };
  std::vector<Hull> hull(n);
  for (size_t t = 0; t < n; ++t) {
    if (sets[t] && sets[t]->IsEmpty()) {
      return allow_destructive ? Lit(Value(false)) : E{};
    }
    if (sets[t]) {
      hull[t] = {sets[t]->Intervals().front().lo,
                 sets[t]->Intervals().back().hi};
    }
  }
  VE out(conjs.begin(), conjs.end());
  std::vector<bool> dropped(conjs.size(), false);
  std::vector<VE> inject(conjs.size());
  bool changed = false;
  // Weak cycles: after the closure, distinct terms with rel set both ways lie
  // in one strongly connected component of the <=/= graph (strict cycles were
  // folded to FALSE above), so on every TRUE row they are all non-NULL and
  // equal. A component carrying at least one non-`=` edge has every conjunct
  // inside it replaced by the spanning chain `rep = t_k`; members are ordered
  // by first appearance as an edge endpoint, so a second pass (only `=` edges
  // remain) is a no-op. Restricted to `allow_destructive` because replacing
  // `a <= b AND b <= c AND c <= a` can turn NULL into FALSE and short-circuit
  // a later unsafe conjunct.
  if (allow_destructive) {
    std::vector<size_t> order;
    std::vector<bool> seen(n, false);
    for (const Edge& e : edges) {
      for (const size_t t : {e.from, e.to}) {
        if (!seen[t]) {
          seen[t] = true;
          order.push_back(t);
        }
      }
    }
    std::vector<bool> assigned(n, false);
    for (size_t oi = 0; oi < order.size(); ++oi) {
      const size_t t = order[oi];
      if (assigned[t]) {
        continue;
      }
      std::vector<size_t> members = {t};
      std::vector<bool> in_comp(n, false);
      in_comp[t] = true;
      for (size_t oj = oi + 1; oj < order.size(); ++oj) {
        const size_t u = order[oj];
        if (rel[(t * n) + u] != 0 && rel[(u * n) + t] != 0) {
          members.push_back(u);
          in_comp[u] = true;
        }
      }
      for (const size_t mbr : members) {
        assigned[mbr] = true;
      }
      if (members.size() < 2 || !AnyOf(edges, [&](const Edge& e) {
            return !e.eq && in_comp[e.from] && in_comp[e.to];
          })) {
        continue;
      }
      size_t anchor = conjs.size();
      for (const Edge& e : edges) {
        if (in_comp[e.from] && in_comp[e.to]) {
          dropped[e.conj] = true;
          anchor = std::min(anchor, e.conj);
        }
      }
      for (size_t k = 1; k < members.size(); ++k) {
        inject[anchor].push_back(Bin(terms[members.front()].expr, BO::kEquals,
                                     terms[members[k]].expr));
      }
      changed = true;
    }
  }
  // Appends `t op v` when it strictly shrinks t's SargSet; false if emptied.
  const auto tighten = [&](size_t t, BO op, const Value& v) {
    const auto d = SargSet::FromComparison(terms[t].dom, op, v);
    if (!d) {
      return true;
    }
    const SargSet base = sets[t] ? *sets[t] : SargSet::All(terms[t].dom);
    if (SargSet::Intersect(base, d->Complement()).IsEmpty()) {
      return true;
    }
    sets[t] = SargSet::Intersect(base, *d);
    out.push_back(Bin(terms[t].expr, op, Lit(v)));
    changed = true;
    return !sets[t]->IsEmpty();
  };
  for (size_t i = 0; i < n; ++i) {
    for (size_t j = 0; j < n; ++j) {
      const uint8_t r = rel[(i * n) + j];
      if (i == j || r == 0) {
        continue;
      }
      // terms[i] (<|<=) terms[j]: i's lower bound flows up to j, j's upper
      // bound flows down to i.
      if (const auto& lo = hull[i].lo;
          lo && !tighten(j,
                         (r == 2 || !lo->inclusive) ? BO::kGreaterThan
                                                    : BO::kGreaterThanEquals,
                         lo->value)) {
        return allow_destructive ? Lit(Value(false)) : E{};
      }
      if (const auto& hi = hull[j].hi;
          hi && !tighten(i,
                         (r == 2 || !hi->inclusive) ? BO::kLessThan
                                                    : BO::kLessThanEquals,
                         hi->value)) {
        return allow_destructive ? Lit(Value(false)) : E{};
      }
    }
  }
  if (!changed) {
    return {};
  }
  VE kept;
  kept.reserve(out.size());
  for (size_t i = 0; i < out.size(); ++i) {
    if (i < inject.size()) {
      for (E& eq : inject[i]) {
        kept.push_back(std::move(eq));
      }
    }
    if (i >= dropped.size() || !dropped[i]) {
      kept.push_back(std::move(out[i]));
    }
  }
  return CombineConjuncts(kept);
}

E R_SargSimplify(const E& expr) {
  const Schema* schema = NEmpS();
  if (schema == nullptr) {
    return {};
  }
  if (HasType(expr, TT::kUnaryExp) && AsUn(expr).Op() == UO::kNot) {
    const E& ch = AsUn(expr).Child();
    if (HasType(ch, TT::kInExp) && NotInNullAlwaysFalse(AsIn(ch), *schema)) {
      return Lit(Value(false));
    }
    return {};
  }
  if (!HasType(expr, TT::kBinaryExp)) {
    return {};
  }
  const BO root_op = AsBin(expr).Op();
  if (root_op == BO::kAnd) {
    VE conjs = SplitConjuncts(expr);
    if (conjs.size() < 2) {
      return {};
    }
    std::vector<std::optional<SargAtom>> atoms(conjs.size());
    std::vector<bool> safe(conjs.size(), false);
    for (size_t i = 0; i < conjs.size(); ++i) {
      safe[i] = SafeBooleanOperand(conjs[i]) && SafeDup(conjs[i]);
      if (safe[i]) {
        atoms[i] = ParseSargAtom(conjs[i], *schema);
      }
    }
    const bool all_conjs_safe = AllOf(safe, [](bool s) { return s; });
    std::vector<bool> dropped(conjs.size(), false);
    bool changed = false;
    const auto drop_rest = [&](const std::vector<size_t>& grp) {
      for (size_t k = 1; k < grp.size(); ++k) {
        dropped[grp[k]] = true;
      }
    };
    for (size_t i = 0; i < conjs.size(); ++i) {
      if (dropped[i] || !atoms[i]) {
        continue;
      }
      const E& target = atoms[i]->target;
      const SargDomain dom = atoms[i]->domain;
      std::vector<size_t> grp = {i};
      for (size_t j = i + 1; j < conjs.size(); ++j) {
        if (dropped[j]) {
          continue;
        }
        if (!safe[j]) {
          break;
        }
        if (atoms[j] && Same(atoms[j]->target, target) &&
            atoms[j]->domain == dom) {
          grp.push_back(j);
        }
      }
      if (grp.size() < 2) {
        continue;
      }
      SargSet merged = atoms[i]->set;
      bool overflowed = false;
      size_t first_in_idx = conjs.size();
      bool all_excluded = true;
      for (const size_t idx : grp) {
        if (idx != i) {
          merged = SargSet::Intersect(merged, atoms[idx]->set);
          if (merged.Intervals().size() > kMaxSargAtomPoints) {
            overflowed = true;
            break;
          }
        }
        if (atoms[idx]->is_in && first_in_idx == conjs.size()) {
          first_in_idx = idx;
        }
        all_excluded &= (atoms[idx]->is_neq || atoms[idx]->is_not_in);
      }
      if (overflowed) {
        continue;
      }
      if (merged.IsEmpty()) {
        if (all_conjs_safe) {
          conjs[i] = Lit(Value(false));
          drop_rest(grp);
          changed = true;
        }
        continue;
      }
      if (merged.IsAll()) {
        if (all_conjs_safe) {
          conjs[i] = EmitNotNullOrTrue(target);
          drop_rest(grp);
          changed = true;
        }
        continue;
      }
      if (const auto pt = merged.TryExtractPoints(1); pt && !pt->empty()) {
        conjs[i] = Bin(target, BO::kEquals, Lit(pt->front()));
        drop_rest(grp);
        changed = true;
        continue;
      }
      if (first_in_idx < conjs.size()) {
        VE kept;
        const VE& src = atoms[first_in_idx]->in_items;
        kept.reserve(src.size());
        for (const E& item : src) {
          const std::optional<Value> v = ExtractSargLiteral(item);
          if (v && merged.Contains(*v)) {
            kept.push_back(item);
          }
        }
        if (!kept.empty()) {
          conjs[i] = kept.size() == 1 ? Bin(target, BO::kEquals, kept.front())
                                      : InExp(target, std::move(kept));
          drop_rest(grp);
          changed = true;
        }
        continue;
      }
      if (all_excluded) {
        if (const auto excl =
                merged.TryExtractExcludedPoints(kMaxSargAtomPoints);
            excl && !excl->empty()) {
          conjs[i] = EmitSargExcluded(target, *excl);
          drop_rest(grp);
          changed = true;
        }
        continue;
      }
      if (merged.Intervals().size() == 1) {
        const SargInterval& iv = merged.Intervals().front();
        const size_t emitted = (iv.lo ? 1U : 0U) + (iv.hi ? 1U : 0U);
        if (emitted < grp.size()) {
          conjs[i] = EmitSargInterval(target, dom, iv);
          drop_rest(grp);
          changed = true;
        }
        continue;
      }
      // Keep range bounds separate from != / NOT IN holes so we never split a
      // contiguous index range into a disjunction.
      std::vector<size_t> range_grp;
      std::vector<size_t> hole_grp;
      for (const size_t idx : grp) {
        if (atoms[idx]->is_neq || atoms[idx]->is_not_in) {
          hole_grp.push_back(idx);
        } else {
          range_grp.push_back(idx);
        }
      }
      if (range_grp.size() >= 2) {
        SargSet r_merged = atoms[range_grp.front()]->set;
        for (size_t k = 1; k < range_grp.size(); ++k) {
          r_merged = SargSet::Intersect(r_merged, atoms[range_grp[k]]->set);
        }
        if (r_merged.Intervals().size() == 1) {
          const SargInterval& iv = r_merged.Intervals().front();
          const size_t emitted = (iv.lo ? 1U : 0U) + (iv.hi ? 1U : 0U);
          if (emitted < range_grp.size()) {
            conjs[range_grp.front()] = EmitSargInterval(target, dom, iv);
            drop_rest(range_grp);
            changed = true;
          }
        }
      }
      if (hole_grp.size() >= 2) {
        SargSet h_merged = atoms[hole_grp.front()]->set;
        for (size_t k = 1; k < hole_grp.size(); ++k) {
          h_merged = SargSet::Intersect(h_merged, atoms[hole_grp[k]]->set);
        }
        if (const auto excl =
                h_merged.TryExtractExcludedPoints(kMaxSargAtomPoints);
            excl && !excl->empty()) {
          conjs[hole_grp.front()] = EmitSargExcluded(target, *excl);
          drop_rest(hole_grp);
          changed = true;
        }
      }
    }
    if (!changed) {
      return SargInequalityClosure(conjs, atoms, safe, all_conjs_safe, *schema);
    }
    VE out;
    out.reserve(conjs.size());
    for (size_t i = 0; i < conjs.size(); ++i) {
      if (!dropped[i]) {
        out.push_back(std::move(conjs[i]));
      }
    }
    E rebuilt = CombineConjuncts(out);
    return Same(expr, rebuilt) ? E{} : rebuilt;
  }
  if (root_op != BO::kOr) {
    return {};
  }
  VE disjs = SplitDisjuncts(expr);
  if (disjs.size() < 2) {
    return {};
  }
  struct ParsedDisj {
    E target;
    SargDomain domain;
    SargSet set;
    bool has_non_point{false};
    bool all_excluded{true};
    size_t source_ivs{0};
    ParsedDisj(E t, SargDomain d, SargSet s)
        : target(std::move(t)), domain(d), set(std::move(s)) {}
  };
  std::vector<std::optional<ParsedDisj>> parsed(disjs.size());
  std::vector<bool> safe(disjs.size(), false);
  for (size_t i = 0; i < disjs.size(); ++i) {
    safe[i] = SafeBooleanOperand(disjs[i]) && SafeDup(disjs[i]);
    if (!safe[i]) {
      continue;
    }
    const VE parts = SplitConjuncts(disjs[i]);
    if (parts.empty()) {
      continue;
    }
    const auto first = ParseSargAtom(parts.front(), *schema);
    if (!first) {
      continue;
    }
    bool hnp = false;
    bool all_ex = true;
    size_t siv = 0;
    auto ss = TryParseSingleTargetSarg(disjs[i], first->target, first->domain,
                                       *schema, &hnp, &all_ex, &siv);
    if (!ss) {
      continue;
    }
    ParsedDisj pd(first->target, first->domain, std::move(*ss));
    pd.has_non_point = hnp;
    pd.all_excluded = all_ex;
    pd.source_ivs = siv;
    parsed[i] = std::move(pd);
  }
  std::vector<bool> dropped(disjs.size(), false);
  bool changed = false;
  for (size_t i = 0; i < disjs.size(); ++i) {
    if (dropped[i] || !parsed[i]) {
      continue;
    }
    const E& target = parsed[i]->target;
    const SargDomain dom = parsed[i]->domain;
    std::vector<size_t> grp = {i};
    for (size_t j = i + 1; j < disjs.size(); ++j) {
      if (dropped[j]) {
        continue;
      }
      if (!safe[j]) {
        break;
      }
      if (parsed[j] && Same(parsed[j]->target, target) &&
          parsed[j]->domain == dom) {
        grp.push_back(j);
      }
    }
    if (grp.size() < 2) {
      continue;
    }
    bool any_non_point = false;
    bool all_excl = true;
    size_t total_ivs = 0;
    for (const size_t idx : grp) {
      any_non_point |= parsed[idx]->has_non_point;
      all_excl &= parsed[idx]->all_excluded;
      total_ivs += parsed[idx]->source_ivs;
    }
    // Leave pure = / IN disjunctions to or_equalities_to_in so literal ordering
    // and point-set representation stay intact.
    if (!any_non_point) {
      continue;
    }
    SargSet merged = parsed[i]->set;
    bool overflowed = false;
    for (size_t k = 1; k < grp.size(); ++k) {
      merged = SargSet::Union(merged, parsed[grp[k]]->set);
      if (merged.Intervals().size() > kMaxSargAtomPoints) {
        overflowed = true;
        break;
      }
    }
    if (overflowed) {
      continue;
    }
    E repl;
    if (merged.IsAll()) {
      repl = EmitNotNullOrTrue(target);
    } else if (merged.IsEmpty()) {
      repl = Lit(Value(false));
    } else if (const auto pt = merged.TryExtractPoints(1); pt && !pt->empty()) {
      repl = Bin(target, BO::kEquals, Lit(pt->front()));
    } else if (const auto ex1 = merged.TryExtractExcludedPoints(1);
               ex1 && ex1->size() == 1) {
      repl = Bin(target, BO::kNotEquals, Lit(ex1->front()));
    } else if (all_excl) {
      if (const auto ex = merged.TryExtractExcludedPoints(kMaxSargAtomPoints);
          ex && !ex->empty() && merged.Intervals().size() <= total_ivs) {
        repl = EmitSargExcluded(target, *ex);
      }
    } else if (merged.Intervals().size() < total_ivs &&
               merged.Intervals().size() <= 32) {
      VE parts;
      parts.reserve(merged.Intervals().size());
      for (const SargInterval& iv : merged.Intervals()) {
        parts.push_back(EmitSargInterval(target, dom, iv));
      }
      repl = CombineDisjuncts(parts);
    }
    if (repl) {
      disjs[i] = std::move(repl);
      for (size_t k = 1; k < grp.size(); ++k) {
        dropped[grp[k]] = true;
      }
      changed = true;
    }
  }
  if (!changed) {
    return {};
  }
  VE out;
  out.reserve(disjs.size());
  for (size_t i = 0; i < disjs.size(); ++i) {
    if (!dropped[i]) {
      out.push_back(std::move(disjs[i]));
    }
  }
  E rebuilt = CombineDisjuncts(out);
  return Same(expr, rebuilt) ? E{} : rebuilt;
}

SargSet I64RangeToSarg(I64Range r) {
  const SargDomain dom{VT::kInt64, false, Collation::kNone};
  if (r.empty) {
    return SargSet::Empty(dom);
  }
  SargSet out = SargSet::All(dom);
  if (r.lo > kI64Min) {
    auto lo = SargSet::FromComparison(dom, BO::kGreaterThanEquals, Value(r.lo));
    if (!lo) {
      return SargSet::Empty(dom);
    }
    out = SargSet::Intersect(out, *lo);
  }
  if (r.hi < kI64Max) {
    auto hi = SargSet::FromComparison(dom, BO::kLessThanEquals, Value(r.hi));
    if (!hi) {
      return SargSet::Empty(dom);
    }
    out = SargSet::Intersect(out, *hi);
  }
  return out;
}

bool PrecedingImpliesSarg(std::span<const E> preceding, const E& target,
                          SargDomain dom, const SargSet& env,
                          const Schema& schema) {
  SargSet known = SargSet::All(dom);
  bool any = false;
  for (const E& c : preceding) {
    if (auto s = TryParseSingleTargetSarg(c, target, dom, schema)) {
      known = SargSet::Intersect(known, *s);
      any = true;
      if (known.Intervals().size() > kMaxSargAtomPoints) {
        return false;
      }
    }
  }
  return any && SargSet::Intersect(known, env.Complement()).IsEmpty();
}

// Root-only predicate envelope for unbounded signed INT64 unit-slope linear
// comparisons (`a + k <op> b`, `k - a <op> b`, `-a <op> b`) that may overflow:
// prepends a compact SARG covering `solution ∪ overflow_region` ahead of the
// original comparison so indexes can seek without masking overflow errors.
E R_ArithOverflowEnvelope(const E& expr) {
  const Schema* schema = NEmpS();
  if (schema == nullptr) {
    return {};
  }
  constexpr size_t kMaxEnvelopePoints = 16;
  const SargDomain i64_dom{VT::kInt64, false, Collation::kNone};
  const VE conjs = SplitConjuncts(expr);
  VE result;
  result.reserve(conjs.size());
  bool changed = false;
  for (size_t i = 0; i < conjs.size(); ++i) {
    const E& c = conjs[i];
    {
      const auto lc = MatchLinearI64Cmp(c, *schema);
      if (lc && !lc->is_safe && lc->op != BO::kNotEquals &&
          (lc->m == 1 || lc->m == -1)) {
        const std::span<const E> prec(result.data(), result.size());
        const I64Range pr = ProvenInt64Range(lc->a, lc->sb, *schema, prec);
        if (!pr.empty) {
          const I128 f_lo = lc->m * static_cast<I128>(pr.lo) + lc->k;
          const I128 f_hi = lc->m * static_cast<I128>(pr.hi) + lc->k;
          if (f_lo < kI64Min || f_lo > kI64Max || f_hi < kI64Min ||
              f_hi > kI64Max) {
            const I64Range safe_dom = IntersectI64(
                SolveLinearI128(lc->m, lc->k, BO::kGreaterThanEquals, kI64Min),
                SolveLinearI128(lc->m, lc->k, BO::kLessThanEquals, kI64Max));
            if (!safe_dom.empty) {
              const I64Range sol =
                  IntersectI64(IntersectI64(pr, safe_dom),
                               SolveLinearI128(lc->m, lc->k, lc->op, lc->bv));
              const I64Range ov_lo =
                  safe_dom.lo > pr.lo
                      ? I64Range{pr.lo, std::min(pr.hi, safe_dom.lo - 1), false}
                      : I64Range{0, 0, true};
              const I64Range ov_hi =
                  safe_dom.hi < pr.hi
                      ? I64Range{std::max(pr.lo, safe_dom.hi + 1), pr.hi, false}
                      : I64Range{0, 0, true};
              const SargSet env = SargSet::Union(
                  SargSet::Union(I64RangeToSarg(ov_lo), I64RangeToSarg(sol)),
                  I64RangeToSarg(ov_hi));
              const SargSet pr_set = I64RangeToSarg(pr);
              if (!env.IsEmpty() &&
                  !SargSet::Intersect(pr_set, env.Complement()).IsEmpty() &&
                  !PrecedingImpliesSarg(prec, lc->a, i64_dom, env, *schema)) {
                E env_pred;
                auto emit_env_iv = [&](const SargInterval& iv) -> E {
                  const int64_t lo =
                      !iv.lo ? kI64Min
                             : (iv.lo->inclusive
                                    ? iv.lo->value.value.int_value
                                    : iv.lo->value.value.int_value + 1);
                  const int64_t hi =
                      !iv.hi ? kI64Max
                             : (iv.hi->inclusive
                                    ? iv.hi->value.value.int_value
                                    : iv.hi->value.value.int_value - 1);
                  return EmitI64RangePred(lc->a, {lo, hi, false}, true);
                };
                if (const auto pts = env.TryExtractPoints(kMaxEnvelopePoints);
                    pts && !pts->empty() &&
                    (lc->op == BO::kEquals || env.Intervals().size() == 1)) {
                  if (pts->size() == 1) {
                    env_pred = Bin(lc->a, BO::kEquals, Lit(pts->front()));
                  } else {
                    VE items;
                    items.reserve(pts->size());
                    for (const Value& v : *pts) {
                      items.push_back(Lit(v));
                    }
                    env_pred = InExp(lc->a, std::move(items));
                  }
                } else if (env.Intervals().size() == 1) {
                  env_pred = emit_env_iv(env.Intervals().front());
                } else if (lc->op == BO::kEquals &&
                           env.Intervals().size() == 2) {
                  E l_iv = emit_env_iv(env.Intervals()[0]);
                  E r_iv = emit_env_iv(env.Intervals()[1]);
                  if (l_iv && r_iv) {
                    env_pred = Bin(std::move(l_iv), BO::kOr, std::move(r_iv));
                  }
                }
                if (env_pred) {
                  result.push_back(std::move(env_pred));
                  changed = true;
                }
              }
            }
          }
        }
      } else {
        // Cover unbounded ABS(x) = c on signed INT64 by including INT64_MIN
        // (where ABS overflows) in the seekable point envelope.
        const E* lhs = nullptr;
        const E* lit = nullptr;
        BO op = BO::kEquals;
        int64_t cv = 0;
        if (MatchExprCmpConst(c, &lhs, &op, &lit) && op == BO::kEquals &&
            AsI64C(*lit, &cv) && HasType(*lhs, TT::kFunctionCallExp)) {
          const auto& fn = AsFn(*lhs);
          if (IdEq(fn.FuncName(), "abs") && fn.Args().size() == 1 &&
              fn.Args()[0] && !IsConst(fn.Args()[0]) && SafeDup(fn.Args()[0])) {
            const E& x = fn.Args()[0];
            const OSB xsb = ResolveSBType(x, *schema);
            if (xsb && xsb->type == VT::kInt64 && !xsb->is_unsigned) {
              const std::span<const E> prec(result.data(), result.size());
              const I64Range pr = ProvenInt64Range(x, *xsb, *schema, prec);
              if (!pr.empty && pr.lo == kI64Min) {
                std::vector<Value> pts = {Value(kI64Min)};
                if (cv == 0) {
                  pts.push_back(Value(int64_t{0}));
                } else if (cv > 0) {
                  pts.push_back(Value(-cv));
                  pts.push_back(Value(cv));
                }
                if (auto env = SargSet::FromPoints(i64_dom, pts);
                    env &&
                    !PrecedingImpliesSarg(prec, x, i64_dom, *env, *schema)) {
                  if (pts.size() == 1) {
                    result.push_back(Bin(x, BO::kEquals, Lit(pts.front())));
                  } else {
                    VE items;
                    items.reserve(pts.size());
                    for (const Value& v : pts) {
                      items.push_back(Lit(v));
                    }
                    result.push_back(InExp(x, std::move(items)));
                  }
                  changed = true;
                }
              }
            }
          }
        }
      }
    }
    result.push_back(c);
  }
  return changed ? CombineConjuncts(result) : E{};
}

E TryRewriteMathCmp(const E& cmp, const Schema& schema,
                    std::span<const E> preceding, bool allow_null_collapse) {
  const E* lhs = nullptr;
  const E* lit = nullptr;
  BO op = BO::kEquals;
  if (!MatchExprCmpConst(cmp, &lhs, &op, &lit) ||
      !HasType(*lhs, TT::kFunctionCallExp) || CVal(*lit).IsNull()) {
    return {};
  }
  const auto& fn = AsFn(*lhs);
  if (fn.Args().size() != 1 || !fn.Args()[0] || IsConst(fn.Args()[0]) ||
      !SafeDup(fn.Args()[0])) {
    return {};
  }
  const E& x = fn.Args()[0];
  const OSB xsb = ResolveSBType(x, schema);
  if (!xsb) {
    return {};
  }
  const Value& cv = CVal(*lit);
  const std::string low = AsciiToLower(fn.FuncName());
  if (low == "abs") {
    if (xsb->type == VT::kInt64 && xsb->is_unsigned) {
      if (cv.type == VT::kInt64 && cv.IsUnsigned()) {
        return Bin(x, op, *lit);
      }
      return {};
    }
    int64_t iv = 0;
    if (xsb->type == VT::kInt64 && !xsb->is_unsigned && AsI64C(*lit, &iv)) {
      const I64Range pr = ProvenInt64Range(x, *xsb, schema, preceding);
      if (pr.empty) {
        return allow_null_collapse ? Lit(Value(false)) : E{};
      }
      if (pr.lo == kI64Min) {
        return {};
      }
      if (iv < 0) {
        if (op == BO::kEquals || op == BO::kLessThan ||
            op == BO::kLessThanEquals) {
          return allow_null_collapse ? Lit(Value(false)) : E{};
        }
        return allow_null_collapse ? EmitNotNullOrTrue(x) : E{};
      }
      if (iv == 0) {
        if (op == BO::kEquals || op == BO::kLessThanEquals) {
          return Bin(x, BO::kEquals, Lit(Value(int64_t{0})));
        }
        if (op == BO::kLessThan) {
          return allow_null_collapse ? Lit(Value(false)) : E{};
        }
        if (op == BO::kGreaterThan || op == BO::kNotEquals) {
          return Bin(x, BO::kNotEquals, Lit(Value(int64_t{0})));
        }
        return allow_null_collapse ? EmitNotNullOrTrue(x) : E{};
      }
      switch (op) {
        case BO::kEquals:
          return InExp(x, {Lit(Value(-iv)), Lit(Value(iv))});
        case BO::kNotEquals:
          return Un(InExp(x, {Lit(Value(-iv)), Lit(Value(iv))}), UO::kNot);
        case BO::kLessThanEquals:
          return EmitI64RangePred(x, {-iv, iv, false}, allow_null_collapse);
        case BO::kLessThan:
          return EmitI64RangePred(x, {-(iv - 1), iv - 1, false},
                                  allow_null_collapse);
        case BO::kGreaterThanEquals:
          return Bin(Bin(x, BO::kLessThanEquals, Lit(Value(-iv))), BO::kOr,
                     Bin(x, BO::kGreaterThanEquals, Lit(Value(iv))));
        case BO::kGreaterThan:
          if (iv == kI64Max) {
            return allow_null_collapse ? Lit(Value(false)) : E{};
          }
          return Bin(Bin(x, BO::kLessThan, Lit(Value(-iv))), BO::kOr,
                     Bin(x, BO::kGreaterThan, Lit(Value(iv))));
        default:
          return {};
      }
    }
    if (xsb->type == VT::kDouble && cv.type == VT::kDouble &&
        op != BO::kNotEquals && std::isfinite(cv.value.double_value)) {
      const double d =
          cv.value.double_value == 0.0 ? 0.0 : cv.value.double_value;
      if (d < 0.0) {
        if (op == BO::kEquals || op == BO::kLessThan ||
            op == BO::kLessThanEquals) {
          return allow_null_collapse ? Lit(Value(false)) : E{};
        }
        return {};
      }
      if (d == 0.0) {
        if (op == BO::kEquals || op == BO::kLessThanEquals) {
          return Bin(x, BO::kEquals, Lit(Value(0.0)));
        }
        if (op == BO::kLessThan) {
          return allow_null_collapse ? Lit(Value(false)) : E{};
        }
        if (op == BO::kGreaterThan) {
          return Bin(Bin(x, BO::kLessThan, Lit(Value(0.0))), BO::kOr,
                     Bin(x, BO::kGreaterThan, Lit(Value(0.0))));
        }
        return {};
      }
      switch (op) {
        case BO::kEquals:
          return Bin(Bin(x, BO::kEquals, Lit(Value(-d))), BO::kOr,
                     Bin(x, BO::kEquals, Lit(Value(d))));
        case BO::kLessThan:
          return Bin(Bin(x, BO::kGreaterThan, Lit(Value(-d))), BO::kAnd,
                     Bin(x, BO::kLessThan, Lit(Value(d))));
        case BO::kLessThanEquals:
          return Bin(Bin(x, BO::kGreaterThanEquals, Lit(Value(-d))), BO::kAnd,
                     Bin(x, BO::kLessThanEquals, Lit(Value(d))));
        case BO::kGreaterThan:
          return Bin(Bin(x, BO::kLessThan, Lit(Value(-d))), BO::kOr,
                     Bin(x, BO::kGreaterThan, Lit(Value(d))));
        case BO::kGreaterThanEquals:
          return Bin(Bin(x, BO::kLessThanEquals, Lit(Value(-d))), BO::kOr,
                     Bin(x, BO::kGreaterThanEquals, Lit(Value(d))));
        default:
          return {};
      }
    }
    if (xsb->type == VT::kNumeric && cv.type == VT::kNumeric) {
      const Numeric128 n = cv.AsNumeric();
      const int sgn = n.Sign();
      if (sgn < 0) {
        if (op == BO::kEquals || op == BO::kLessThan ||
            op == BO::kLessThanEquals) {
          return allow_null_collapse ? Lit(Value(false)) : E{};
        }
        return allow_null_collapse ? EmitNotNullOrTrue(x) : E{};
      }
      if (sgn == 0) {
        const E z = Lit(Value::Numeric(Numeric128::Zero(0)));
        if (op == BO::kEquals || op == BO::kLessThanEquals) {
          return Bin(x, BO::kEquals, z);
        }
        if (op == BO::kLessThan) {
          return allow_null_collapse ? Lit(Value(false)) : E{};
        }
        if (op == BO::kGreaterThan || op == BO::kNotEquals) {
          return Bin(x, BO::kNotEquals, z);
        }
        return allow_null_collapse ? EmitNotNullOrTrue(x) : E{};
      }
      const auto neg = n.Negate();
      if (!neg.HasValue()) {
        return {};
      }
      const E nl = Lit(Value::Numeric(neg.Value()));
      const E pl = *lit;
      switch (op) {
        case BO::kEquals:
          return InExp(x, {nl, pl});
        case BO::kNotEquals:
          return Un(InExp(x, {nl, pl}), UO::kNot);
        case BO::kLessThan:
          return Bin(Bin(x, BO::kGreaterThan, nl), BO::kAnd,
                     Bin(x, BO::kLessThan, pl));
        case BO::kLessThanEquals:
          return Bin(Bin(x, BO::kGreaterThanEquals, nl), BO::kAnd,
                     Bin(x, BO::kLessThanEquals, pl));
        case BO::kGreaterThan:
          return Bin(Bin(x, BO::kLessThan, nl), BO::kOr,
                     Bin(x, BO::kGreaterThan, pl));
        case BO::kGreaterThanEquals:
          return Bin(Bin(x, BO::kLessThanEquals, nl), BO::kOr,
                     Bin(x, BO::kGreaterThanEquals, pl));
        default:
          return {};
      }
    }
    return {};
  }
  const bool is_floor = (low == "floor");
  const bool is_ceil = (low == "ceil" || low == "ceiling");
  const bool is_round = (low == "round");
  if ((!is_floor && !is_ceil && !is_round) || op == BO::kNotEquals) {
    return {};
  }
  if (xsb->type == VT::kDouble && cv.type == VT::kDouble &&
      std::isfinite(cv.value.double_value)) {
    const double c = cv.value.double_value;
    // Keep c +/- 1.0 and c +/- 0.5 strictly exact in IEEE-754 binary64.
    constexpr double kExactHalfLimit = 4503599627370495.0;  // 2^52 - 1
    if (std::fabs(c) >= kExactHalfLimit) {
      return {};
    }
    const double fc = std::floor(c);
    const double cc = std::ceil(c);
    const bool is_int = (c == fc);
    if (op == BO::kEquals && !is_int) {
      return allow_null_collapse ? Lit(Value(false)) : E{};
    }
    auto emit_dbl = [&](double lo, bool has_lo, bool lo_inc, double hi,
                        bool has_hi, bool hi_inc) -> E {
      if (lo == 0.0) lo = 0.0;
      if (hi == 0.0) hi = 0.0;
      E le = has_lo ? Bin(x, lo_inc ? BO::kGreaterThanEquals : BO::kGreaterThan,
                          Lit(Value(lo)))
                    : E{};
      E he = has_hi ? Bin(x, hi_inc ? BO::kLessThanEquals : BO::kLessThan,
                          Lit(Value(hi)))
                    : E{};
      return (le && he) ? Bin(std::move(le), BO::kAnd, std::move(he))
                        : (le ? std::move(le) : std::move(he));
    };
    if (is_floor) {
      switch (op) {
        case BO::kEquals:
          return emit_dbl(fc, true, true, fc + 1.0, true, false);
        case BO::kGreaterThanEquals:
          return emit_dbl(cc, true, true, 0.0, false, false);
        case BO::kGreaterThan:
          return emit_dbl(fc + 1.0, true, true, 0.0, false, false);
        case BO::kLessThanEquals:
          return emit_dbl(0.0, false, false, fc + 1.0, true, false);
        case BO::kLessThan:
          return emit_dbl(0.0, false, false, cc, true, false);
        default:
          return {};
      }
    }
    if (is_ceil) {
      switch (op) {
        case BO::kEquals:
          return emit_dbl(fc - 1.0, true, false, fc, true, true);
        case BO::kGreaterThanEquals:
          return emit_dbl(cc - 1.0, true, false, 0.0, false, false);
        case BO::kGreaterThan:
          return emit_dbl(fc, true, false, 0.0, false, false);
        case BO::kLessThanEquals:
          return emit_dbl(0.0, false, false, fc, true, true);
        case BO::kLessThan:
          return emit_dbl(0.0, false, false, cc - 1.0, true, true);
        default:
          return {};
      }
    }
    // ROUND(x) rounds half away from zero:
    // n > 0 -> [n-0.5, n+0.5), n == 0 -> (-0.5, 0.5), n < 0 -> (n-0.5, n+0.5].
    auto round_lo = [&](double n) {
      return emit_dbl(n - 0.5, true, n > 0.0, 0.0, false, false);
    };
    auto round_hi = [&](double n) {
      return emit_dbl(0.0, false, false, n + 0.5, true, n < 0.0);
    };
    switch (op) {
      case BO::kEquals:
        return emit_dbl(fc - 0.5, true, fc > 0.0, fc + 0.5, true, fc < 0.0);
      case BO::kGreaterThanEquals:
        return round_lo(cc);
      case BO::kGreaterThan:
        return round_lo(fc + 1.0);
      case BO::kLessThanEquals:
        return round_hi(fc);
      case BO::kLessThan:
        return round_hi(cc - 1.0);
      default:
        return {};
    }
  }
  if (xsb->type == VT::kNumeric && cv.type == VT::kNumeric) {
    const Numeric128 c = cv.AsNumeric();
    const auto fc = c.Floor();
    const auto cc = c.Ceil();
    if (!fc.HasValue() || !cc.HasValue()) {
      return {};
    }
    const bool is_int = (c == fc.Value());
    if (op == BO::kEquals && !is_int) {
      return allow_null_collapse ? Lit(Value(false)) : E{};
    }
    const Numeric128 one = Numeric128::FromInt64(1, 0);
    const Numeric128 half = Numeric128::FromRaw(0, 5, 1);
    auto emit_num = [&](std::optional<Numeric128> lo, bool lo_inc,
                        std::optional<Numeric128> hi, bool hi_inc) -> E {
      E le = lo ? Bin(x, lo_inc ? BO::kGreaterThanEquals : BO::kGreaterThan,
                      Lit(Value::Numeric(*lo)))
                : E{};
      E he = hi ? Bin(x, hi_inc ? BO::kLessThanEquals : BO::kLessThan,
                      Lit(Value::Numeric(*hi)))
                : E{};
      return (le && he) ? Bin(std::move(le), BO::kAnd, std::move(he))
                        : (le ? std::move(le) : std::move(he));
    };
    if (is_floor) {
      if (op == BO::kEquals) {
        const auto fp1 = Numeric128::Add(fc.Value(), one);
        return fp1.HasValue() ? emit_num(fc.Value(), true, fp1.Value(), false)
                              : E{};
      }
      if (op == BO::kGreaterThanEquals) {
        return emit_num(cc.Value(), true, std::nullopt, false);
      }
      if (op == BO::kGreaterThan) {
        const auto fp1 = Numeric128::Add(fc.Value(), one);
        return fp1.HasValue() ? emit_num(fp1.Value(), true, std::nullopt, false)
                              : E{};
      }
      if (op == BO::kLessThanEquals) {
        const auto fp1 = Numeric128::Add(fc.Value(), one);
        return fp1.HasValue()
                   ? emit_num(std::nullopt, false, fp1.Value(), false)
                   : E{};
      }
      return emit_num(std::nullopt, false, cc.Value(), false);
    }
    if (is_ceil) {
      if (op == BO::kEquals) {
        const auto fm1 = Numeric128::Subtract(fc.Value(), one);
        return fm1.HasValue() ? emit_num(fm1.Value(), false, fc.Value(), true)
                              : E{};
      }
      if (op == BO::kGreaterThanEquals) {
        const auto cm1 = Numeric128::Subtract(cc.Value(), one);
        return cm1.HasValue()
                   ? emit_num(cm1.Value(), false, std::nullopt, false)
                   : E{};
      }
      if (op == BO::kGreaterThan) {
        return emit_num(fc.Value(), false, std::nullopt, false);
      }
      if (op == BO::kLessThanEquals) {
        return emit_num(std::nullopt, false, fc.Value(), true);
      }
      const auto cm1 = Numeric128::Subtract(cc.Value(), one);
      return cm1.HasValue() ? emit_num(std::nullopt, false, cm1.Value(), true)
                            : E{};
    }
    auto round_lo = [&](const Numeric128& n) -> E {
      const auto lo = Numeric128::Subtract(n, half);
      return lo.HasValue()
                 ? emit_num(lo.Value(), n.Sign() > 0, std::nullopt, false)
                 : E{};
    };
    auto round_hi = [&](const Numeric128& n) -> E {
      const auto hi = Numeric128::Add(n, half);
      return hi.HasValue()
                 ? emit_num(std::nullopt, false, hi.Value(), n.Sign() < 0)
                 : E{};
    };
    if (op == BO::kEquals) {
      const auto lo = Numeric128::Subtract(fc.Value(), half);
      const auto hi = Numeric128::Add(fc.Value(), half);
      return (lo.HasValue() && hi.HasValue())
                 ? emit_num(lo.Value(), fc.Value().Sign() > 0, hi.Value(),
                            fc.Value().Sign() < 0)
                 : E{};
    }
    if (op == BO::kGreaterThanEquals) return round_lo(cc.Value());
    if (op == BO::kGreaterThan) {
      const auto fp1 = Numeric128::Add(fc.Value(), one);
      return fp1.HasValue() ? round_lo(fp1.Value()) : E{};
    }
    if (op == BO::kLessThanEquals) return round_hi(fc.Value());
    const auto cm1 = Numeric128::Subtract(cc.Value(), one);
    return cm1.HasValue() ? round_hi(cm1.Value()) : E{};
  }
  return {};
}

E R_MathInverseSargable(const E& expr) {
  const Schema* schema = NEmpS();
  if (schema == nullptr) {
    return {};
  }
  if (AsBin(expr).Op() != BO::kAnd) {
    return TryRewriteMathCmp(expr, *schema, {}, true);
  }
  VE conjs = SplitConjuncts(expr);
  const std::vector<bool> tail_safe = TrailingConjunctsSafe(conjs);
  bool changed = false;
  for (size_t i = 0; i < conjs.size(); ++i) {
    if (E rw = TryRewriteMathCmp(conjs[i], *schema,
                                 std::span<const E>(conjs.data(), i),
                                 tail_safe[i])) {
      conjs[i] = std::move(rw);
      changed = true;
    }
  }
  return changed ? CombineConjuncts(conjs) : E{};
}

// Root-only predicate-context not-null range inference (#notnullrange):
// for `ABS(col) <op> const` on a nullable INT64 column where `ABS` cannot be
// removed (INT64_MIN overflow), prepend `col IS NOT NULL` once so index scans
// can skip NULLs while preserving INT64_MIN overflow behavior.
E R_MathNotNullEnvelope(const E& expr) {
  const Schema* schema = NEmpS();
  if (schema == nullptr) {
    return {};
  }
  const VE conjs = SplitConjuncts(expr);
  VE out;
  out.reserve(conjs.size() + 2);
  bool changed = false;
  const auto has_nn = [](const VE& list, const E& x) {
    return std::ranges::any_of(list, [&](const E& p) {
      if (HasType(p, TT::kUnaryExp) && AsUn(p).Op() == UO::kIsNotNull &&
          Same(AsUn(p).Child(), x)) {
        return true;
      }
      if (HasType(p, TT::kInExp) && Same(AsIn(p).child_, x)) {
        return true;
      }
      if (HasType(p, TT::kBinaryExp)) {
        const auto& b = AsBin(p);
        if (b.Op() == BO::kEquals || b.Op() == BO::kNotEquals ||
            b.Op() == BO::kLessThan || b.Op() == BO::kLessThanEquals ||
            b.Op() == BO::kGreaterThan || b.Op() == BO::kGreaterThanEquals) {
          if ((Same(b.Left(), x) && IsConst(b.Right()) &&
               !CVal(b.Right()).IsNull()) ||
              (Same(b.Right(), x) && IsConst(b.Left()) &&
               !CVal(b.Left()).IsNull())) {
            return true;
          }
        }
      }
      return false;
    });
  };
  for (const E& c : conjs) {
    const E* lhs = nullptr;
    const E* lit = nullptr;
    BO op = BO::kEquals;
    if (MatchExprCmpConst(c, &lhs, &op, &lit) && !CVal(*lit).IsNull() &&
        op != BO::kEquals && op != BO::kLessThan && op != BO::kLessThanEquals &&
        HasType(*lhs, TT::kFunctionCallExp)) {
      const auto& fn = AsFn(*lhs);
      if (AsciiToLower(fn.FuncName()) == "abs" && fn.Args().size() == 1 &&
          fn.Args()[0] && HasType(fn.Args()[0], TT::kColumnValue) &&
          !IsProvenNotNull(fn.Args()[0]) && !has_nn(conjs, fn.Args()[0]) &&
          !has_nn(out, fn.Args()[0])) {
        const OSB xsb = ResolveSBType(fn.Args()[0], *schema);
        int64_t iv = 0;
        if (xsb && xsb->type == VT::kInt64 && !xsb->is_unsigned &&
            AsI64C(*lit, &iv)) {
          out.push_back(Un(fn.Args()[0], UO::kIsNotNull));
          changed = true;
        }
      }
    }
    out.push_back(c);
  }
  return changed ? CombineConjuncts(out) : E{};
}

// In predicate context, `x IS NOT DISTINCT FROM c` with non-NULL, non-NaN `c`
// is equivalent to `x = c` even when `x` is nullable or DOUBLE (NULL collapses
// to FALSE in predicate context, and NaN != c for non-NaN c).
E R_IsNotDistinctFromToEq(const E& expr) {
  const Schema* schema = NEmpS();
  if (schema == nullptr) {
    return {};
  }
  const auto& bin = AsBin(expr);
  if (bin.Op() != BO::kIsNotDistinctFrom || !bin.Left() || !bin.Right()) {
    return {};
  }
  const E* x = nullptr;
  const E* c = nullptr;
  if (IsConst(bin.Right()) && !CVal(bin.Right()).IsNull()) {
    x = &bin.Left();
    c = &bin.Right();
  } else if (IsConst(bin.Left()) && !CVal(bin.Left()).IsNull()) {
    x = &bin.Right();
    c = &bin.Left();
  } else {
    return {};
  }
  if (CVal(*c).type == VT::kDouble && std::isnan(CVal(*c).value.double_value)) {
    return {};
  }
  const OSB xs = ResolveStaticType(*x, *schema);
  const OSB cs = ResolveStaticType(*c, *schema);
  if (!xs || !cs || !SBComparable(*xs, *cs)) {
    return {};
  }
  return Bin(*x, BO::kEquals, *c);
}

// In predicate context, `(a = b) OR (a IS NULL AND b IS NULL)` is equivalent to
// `a IS NOT DISTINCT FROM b` for non-DOUBLE comparable types (DOUBLE is
// excluded because `NaN = NaN` is FALSE while `NaN IS NOT DISTINCT FROM NaN` is
// TRUE). In value context one-sided NULL yields NULL vs FALSE, so this rule is
// predicate_only.
E R_OrNullSafeEquality(const E& expr) {
  const Schema* schema = NEmpS();
  if (schema == nullptr || !IsBinOp(expr, BO::kOr)) {
    return {};
  }
  VE disj = SplitDisjuncts(expr);
  if (disj.size() < 2) {
    return {};
  }
  const auto match_both_null = [](const E& d, const E& a, const E& b) {
    if (!IsBinOp(d, BO::kAnd)) {
      return false;
    }
    const VE cs = SplitConjuncts(d);
    if (cs.size() != 2 || !HasType(cs[0], TT::kUnaryExp) ||
        AsUn(cs[0]).Op() != UO::kIsNull || !HasType(cs[1], TT::kUnaryExp) ||
        AsUn(cs[1]).Op() != UO::kIsNull) {
      return false;
    }
    const E& u0 = AsUn(cs[0]).Child();
    const E& u1 = AsUn(cs[1]).Child();
    return (Same(u0, a) && Same(u1, b)) || (Same(u0, b) && Same(u1, a));
  };
  for (size_t i = 0; i < disj.size(); ++i) {
    if (!IsBinOp(disj[i], BO::kEquals)) {
      continue;
    }
    const E& a = AsBin(disj[i]).Left();
    const E& b = AsBin(disj[i]).Right();
    if (!a || !b || !SafeDup(a) || !SafeDup(b) || !NoThrow(a) || !NoThrow(b)) {
      continue;
    }
    const OSB as = ResolveSBType(a, *schema);
    const OSB bs = ResolveSBType(b, *schema);
    if (!as || !bs || !SBComparable(*as, *bs) || as->type == VT::kDouble ||
        bs->type == VT::kDouble) {
      continue;
    }
    for (size_t j = 0; j < disj.size(); ++j) {
      if (i == j || !match_both_null(disj[j], a, b)) {
        continue;
      }
      VE kept;
      kept.reserve(disj.size() - 1);
      for (size_t k = 0; k < disj.size(); ++k) {
        if (k == j) {
          continue;
        }
        kept.push_back(k == i ? Bin(a, BO::kIsNotDistinctFrom, b) : disj[k]);
      }
      return CombineDisjuncts(kept);
    }
  }
  return {};
}

// Extracts field expressions from a deferred row constructor
// `__struct_json__(name0, expr0, flag0, name1, expr1, flag1, ...)`.
bool ExtractRowConstructorFields(const E& e, VE* out) {
  if (!HasType(e, TT::kFunctionCallExp)) {
    return false;
  }
  const auto& fn = AsFn(e);
  if (AsciiToLower(fn.FuncName()) != "__struct_json__" ||
      fn.Args().size() < 6 || (fn.Args().size() % 3) != 0 ||
      fn.Args().size() > 12) {
    return false;
  }
  out->clear();
  out->reserve(fn.Args().size() / 3);
  for (size_t i = 0; i < fn.Args().size(); i += 3) {
    const E& val_e = fn.Args()[i + 1];
    if (!val_e || !SafeDup(val_e) || !NoThrow(val_e)) {
      return false;
    }
    out->push_back(val_e);
  }
  return true;
}

bool ValidateRowTupleValues(const VE& fields, const Value& tuple_val,
                            const Schema& schema, std::vector<Value>* vals) {
  if (tuple_val.IsNull() || tuple_val.type != VT::kStruct) {
    return false;
  }
  const auto& sfs = tuple_val.StructFields();
  if (sfs.size() != fields.size()) {
    return false;
  }
  vals->clear();
  vals->reserve(sfs.size());
  for (size_t i = 0; i < sfs.size(); ++i) {
    const Value& fv = sfs[i].second;
    if (fv.IsNull() || fv.type == VT::kDouble || fv.type == VT::kStruct ||
        fv.type == VT::kArray || fv.Collation() != 0 || fv.IsJson()) {
      return false;
    }
    const OSB fs = ResolveSBType(fields[i], schema);
    if (!fs || fs->type != fv.type || fs->is_unsigned != fv.IsUnsigned() ||
        fs->type == VT::kDouble || fs->collation != Collation::kNone ||
        fs->is_json) {
      return false;
    }
    vals->push_back(fv);
  }
  return true;
}

// Row constructor comparison expansion (#rowrange):
// `(a, b) = (c1, c2)` -> `a = c1 AND b = c2`
// `(a, b) > (c1, c2)` -> `(a >= c1) AND (a > c1 OR (a = c1 AND b > c2))`
// (and symmetrically for >=, <, <=, up to arity 4) so the leading column
// becomes SARGable for composite index range scans and zone maps.
E R_RowConstructorRangeExpand(const E& expr) {
  const Schema* schema = NEmpS();
  if (schema == nullptr || !HasType(expr, TT::kBinaryExp)) {
    return {};
  }
  const auto& bin = AsBin(expr);
  BO op = bin.Op();
  if (op != BO::kEquals && op != BO::kLessThan && op != BO::kLessThanEquals &&
      op != BO::kGreaterThan && op != BO::kGreaterThanEquals) {
    return {};
  }
  VE fields;
  const E* const_side = nullptr;
  if (ExtractRowConstructorFields(bin.Left(), &fields) &&
      IsConst(bin.Right()) && !HasParam(bin.Right())) {
    const_side = &bin.Right();
  } else if (ExtractRowConstructorFields(bin.Right(), &fields) &&
             IsConst(bin.Left()) && !HasParam(bin.Left())) {
    const_side = &bin.Left();
    op = FlipComparison(op);
  } else {
    return {};
  }
  std::vector<Value> vals;
  if (!ValidateRowTupleValues(fields, CVal(*const_side), *schema, &vals)) {
    return {};
  }
  if (op == BO::kEquals) {
    VE eqs;
    eqs.reserve(fields.size());
    for (size_t i = 0; i < fields.size(); ++i) {
      eqs.push_back(Bin(fields[i], BO::kEquals, Lit(vals[i])));
    }
    return CombineConjuncts(eqs);
  }
  const bool gt = (op == BO::kGreaterThan || op == BO::kGreaterThanEquals);
  const BO strict_op = gt ? BO::kGreaterThan : BO::kLessThan;
  const BO weak_op = gt ? BO::kGreaterThanEquals : BO::kLessThanEquals;
  E lex = Bin(fields.back(), op, Lit(vals.back()));
  for (size_t i = fields.size() - 1; i-- > 0;) {
    E strict_cmp = Bin(fields[i], strict_op, Lit(vals[i]));
    E eq_and_tail = Bin(Bin(fields[i], BO::kEquals, Lit(vals[i])), BO::kAnd,
                        std::move(lex));
    lex = Bin(std::move(strict_cmp), BO::kOr, std::move(eq_and_tail));
  }
  // Prepend leading-column weak bound `e0 >= v0` (or `<=`) so index range
  // extraction immediately sees a SARGable bound on the composite index lead.
  return Bin(Bin(fields[0], weak_op, Lit(vals[0])), BO::kAnd, std::move(lex));
}

// Row constructor IN expansion (#rowin):
// `(a, b) IN ((c1, d1), (c2, d2))` -> `(a = c1 AND b = d1) OR (a = c2 AND b =
// d2)` for 1..16 constant tuples, enabling `or_scalar_in_envelope` and
// composite index point lookups.
E R_RowConstructorInExpand(const E& expr) {
  const Schema* schema = NEmpS();
  if (schema == nullptr || !HasType(expr, TT::kInExp)) {
    return {};
  }
  const auto& in = AsIn(expr);
  if (in.list_.empty() || in.list_.size() > 16) {
    return {};
  }
  VE fields;
  if (!ExtractRowConstructorFields(in.child_, &fields)) {
    return {};
  }
  VE disj;
  disj.reserve(in.list_.size());
  std::vector<Value> vals;
  for (const E& item : in.list_) {
    if (!IsConst(item) || HasParam(item) ||
        !ValidateRowTupleValues(fields, CVal(item), *schema, &vals)) {
      return {};
    }
    VE eqs;
    eqs.reserve(fields.size());
    for (size_t i = 0; i < fields.size(); ++i) {
      eqs.push_back(Bin(fields[i], BO::kEquals, Lit(vals[i])));
    }
    disj.push_back(CombineConjuncts(eqs));
  }
  return CombineDisjuncts(disj);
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
    const auto uops = [](std::initializer_list<UO> ops) {
      ExpressionPattern p = Is(TT::kUnaryExp);
      p.WithUnaryOps(ops);
      return p;
    };
    const auto u2 = [](UO op) { return Unary(op, Unary(op, Any("child"))); };
    const auto n_ = [](ExpressionPattern p) {
      return Unary(UO::kNot, std::move(p));
    };
    const auto fn = [&] { return Is(TT::kFunctionCallExp); };
    const auto in0 = [&] { return Is(TT::kInExp); };
    a1("fold_constant_op",
       ExpressionPattern::AnyOfTypes({TT::kBinaryExp, TT::kUnaryExp}),
       [](const E& e) { return AllKids(e, IsConst) ? R_FoldClosed(e) : E{}; });
    a1("fold_in", in0(), R_FoldIn);
    a1("fold_function", fn(), R_FoldFn);
    a1("expand_between", fn(), R_ExpandBetween);
    a1("simplify_in_list", in0(), R_SimpIn);
    add("canonicalize_comparison",
        bops_lr({BO::kEquals, BO::kNotEquals, BO::kLessThan,
                 BO::kLessThanEquals, BO::kGreaterThan,
                 BO::kGreaterThanEquals}),
        R_CanonCmp, false, false, true);
    add("boolean_identity", bops_lr({BO::kAnd, BO::kOr}), R_BoolId, false, true,
        true);
    ab_f("double_negation", u2(UO::kNot), R_DblNot, true, true);
    ab_f("de_morgan", n_(ab("binary")), R_DeMorgan, true, true);
    a1("simplify_if", fn(), R_SimpIf);
    a1("simplify_case", Is(TT::kCaseExp), [](const E& e) {
      if (E r = R_SimpCase(e)) {
        return r;
      }
      return R_UnifCase(e);
    });
    ab_f("not_comparison", n_(ab("binary")), R_NotCmp, false, true);
    a1("not_predicate_fold", Unary(UO::kNot, Any()), R_NotPredFold, false,
       false, true);
    ab_f(
        "simplify_xor", lr(BO::kXor),
        [](const EB& b) {
          if (E r = R_XorId(b)) {
            return r;
          }
          return R_XorExp(b);
        },
        true);
    a1("boolean_idempotent", bops({BO::kAnd, BO::kOr}), R_Idemp, false, true,
       true);
    a1("boolean_absorption", bops({BO::kAnd, BO::kOr}), R_Absorb, false, true);
    a1("numeric_identity",
       bops({BO::kAdd, BO::kSubtract, BO::kMultiply, BO::kDivide}), R_NumId);
    a1("canonicalize_add_sub_negative_constant",
       bops({BO::kAdd, BO::kSubtract}), [](const E& e) {
         const auto& bin = AsBin(e);
         const E& l = bin.Left();
         const E& r = bin.Right();
         const auto v =
             (!IsConst(l) && IsConst(r) && !NonNum(l) && !MayUnsigned(l))
                 ? NegativeInt64Constant(r)
                 : std::nullopt;
         const BO t = bin.Op() == BO::kAdd ? BO::kSubtract : BO::kAdd;
         return v ? Bin(l, t, Lit(Value(-*v))) : E{};
       });
    ab_f("multiply_by_negative_one", lr(BO::kMultiply), R_MulNeg1);
    ab_f("combine_repeated_addend", lr(BO::kAdd), R_CombAdd);
    a1("double_unary_involution", uops({UO::kMinus, UO::kBitwiseNot}),
       [](const E& e) {
         const auto& un = AsUn(e);
         if (!un.Child() || !HasType(un.Child(), TT::kUnaryExp) ||
             AsUn(un.Child()).Op() != un.Op()) {
           return E{};
         }
         const E& c = AsUn(un.Child()).Child();
         return un.Op() == UO::kMinus ? R_DblNeg(c) : R_DblBitNot(c);
       });
    a1("reassociate_add_sub_constants", bops({BO::kAdd, BO::kSubtract}),
       R_ReassocAddSub);
    a1("like_literal_equality", bops({BO::kLike, BO::kNotLike}),
       [](const E& e) {
         const auto& bin = AsBin(e);
         return LikeToCmp(bin.Left(), bin.Right(),
                          bin.Op() == BO::kLike ? BO::kEquals : BO::kNotEquals);
       });
    a1("null_check_simplify", uops({UO::kIsNull, UO::kIsNotNull}),
       R_NullCheckSimplify);
    a1("factor_or_common_and", bops({BO::kOr}), R_FactorAnd, false, true);
    a1("coalesce_and_nullif_simplification", fn(), R_CoalNullif);
    a1("contradiction_from_null_eq",
       bops({BO::kEquals, BO::kNotEquals, BO::kLessThan, BO::kLessThanEquals,
             BO::kGreaterThan, BO::kGreaterThanEquals, BO::kLike,
             BO::kNotLike}),
       R_NullEq);
    a1("flatten_associative_call", fn(), R_FlatAssoc);
    {
      ExpressionPattern p =
          ExpressionPattern::AnyOfTypes({TT::kBinaryExp, TT::kUnaryExp});
      p.WithBinaryOps({BO::kAnd, BO::kOr});
      p.WithUnaryOps({UO::kNot});
      a1("sarg_simplify", std::move(p), R_SargSimplify, false, true);
    }
    ab_f("not_in_null_semantics", n_(Is(TT::kInExp, "in")), R_NotInNull);
    a1("array_flatten_optimization", fn(), R_ArrFlat);
    a1("simplify_cast", Is(TT::kCastExp), R_ColCast);
    a1("or_equalities_to_in", bops({BO::kOr}), R_OrToIn);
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
    a1("inner_join_not_null_inference", bops({BO::kAnd, BO::kEquals}),
       R_InnerJoinNN, true, true);
    a1("like_match_all_to_is_not_null",
       Binary(BO::kLike, Any(), Is(TT::kConstantValue)), R_LikeMatchAll, false,
       true);
    a1("is_distinct_from_simplify",
       bops({BO::kIsDistinctFrom, BO::kIsNotDistinctFrom}),
       R_IsDistinctSimplify);
    a1("is_not_distinct_from_to_eq", bops({BO::kIsNotDistinctFrom}),
       R_IsNotDistinctFromToEq, false, true);
    a1("or_null_safe_equality", bops({BO::kOr}), R_OrNullSafeEquality, false,
       true);
    a1("row_constructor_range_expand",
       bops({BO::kEquals, BO::kLessThan, BO::kLessThanEquals, BO::kGreaterThan,
             BO::kGreaterThanEquals}),
       R_RowConstructorRangeExpand, false, true);
    a1("row_constructor_in_expand", Is(TT::kInExp), R_RowConstructorInExpand,
       false, true);
    {
      ExpressionPattern p =
          ExpressionPattern::AnyOfTypes({TT::kFunctionCallExp, TT::kBinaryExp});
      p.WithBinaryOps({BO::kEquals});
      a1("prefix_predicate_to_like", std::move(p), [](const E& e) {
        if (HasType(e, TT::kBinaryExp)) {
          return R_LeftOrSubstrPrefixToLike(e);
        }
        if (E r = R_RegexPrefix(e)) {
          return r;
        }
        return R_StartsWithToLike(e);
      });
    }
    {
      // 3VL-exact temporal bucket/range rewrites only;
      // date_arith_and_extract_sargable stays a separate predicate_only rule so
      // NULL->FALSE collapses never leak into FilterValueContext().
      ExpressionPattern p =
          ExpressionPattern::AnyOfTypes({TT::kBinaryExp, TT::kInExp});
      p.WithBinaryOps({BO::kEquals, BO::kNotEquals, BO::kLessThan,
                       BO::kLessThanEquals, BO::kGreaterThan,
                       BO::kGreaterThanEquals});
      a1("temporal_sargable", std::move(p), [](const E& e) {
        if (E r = R_ExtractYearToDateRange(e)) {
          return r;
        }
        return HasType(e, TT::kBinaryExp) ? R_DateTruncToDateRange(e) : E{};
      });
    }
    a1("arith_inverse_sargable",
       bops({BO::kEquals, BO::kNotEquals, BO::kLessThan, BO::kLessThanEquals,
             BO::kGreaterThan, BO::kGreaterThanEquals, BO::kAnd}),
       R_ArithInverseSargable, false, true);
    a1("arith_overflow_envelope",
       bops({BO::kEquals, BO::kLessThan, BO::kLessThanEquals, BO::kGreaterThan,
             BO::kGreaterThanEquals, BO::kAnd}),
       R_ArithOverflowEnvelope, true, true);
    a1("math_inverse_sargable",
       bops({BO::kEquals, BO::kNotEquals, BO::kLessThan, BO::kLessThanEquals,
             BO::kGreaterThan, BO::kGreaterThanEquals, BO::kAnd}),
       R_MathInverseSargable, false, true);
    a1("math_not_null_envelope",
       bops({BO::kEquals, BO::kNotEquals, BO::kLessThan, BO::kLessThanEquals,
             BO::kGreaterThan, BO::kGreaterThanEquals, BO::kAnd}),
       R_MathNotNullEnvelope, true, true);
    a1("cast_inverse_sargable",
       bops({BO::kEquals, BO::kNotEquals, BO::kLessThan, BO::kLessThanEquals,
             BO::kGreaterThan, BO::kGreaterThanEquals}),
       R_CastInverseSargable, false, true);
    a1("date_arith_and_extract_sargable",
       bops({BO::kEquals, BO::kNotEquals, BO::kLessThan, BO::kLessThanEquals,
             BO::kGreaterThan, BO::kGreaterThanEquals, BO::kAnd}),
       R_DateArithAndExtractSargable, false, true);
    a1("string_case_and_prefix_simplify",
       bops({BO::kEquals, BO::kNotEquals, BO::kLessThan, BO::kLessThanEquals,
             BO::kGreaterThan, BO::kGreaterThanEquals}),
       R_StringCaseAndPrefixSimplify, false, true);
    a1("coalesce_sargable",
       bops({BO::kEquals, BO::kNotEquals, BO::kLessThan, BO::kLessThanEquals,
             BO::kGreaterThan, BO::kGreaterThanEquals}),
       R_CoalesceSargable, false, true);
    a1("comparison_self_simplify",
       bops({BO::kEquals, BO::kNotEquals, BO::kLessThan, BO::kLessThanEquals,
             BO::kGreaterThan, BO::kGreaterThanEquals}),
       R_ComparisonSelfSimplify, false, true);
    {
      ExpressionPattern p =
          ExpressionPattern::AnyOfTypes({TT::kBinaryExp, TT::kFunctionCallExp});
      p.WithBinaryOps({BO::kAnd, BO::kLike});
      a1("like_and_regex_prefix_envelope", std::move(p),
         R_LikeAndRegexPrefixEnvelope, true, true);
    }
    a1("abs_of_abs", fn(), R_AbsAbs);
    a1("canonicalize_boolean", bops({BO::kEquals, BO::kNotEquals}),
       R_CanonBool);
    a1("distribute_or_over_and_budgeted", bops({BO::kOr}), R_DistOrAnd);
    a1("or_scalar_in_envelope", bops({BO::kAnd, BO::kOr}),
       R_OrVarcharInEnvelope, true, true);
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
    case TT::kUnaryExp: {
      const UO op = AsUn(parent).Op();
      // IS TRUE and IS NOT TRUE observe only TRUE vs {FALSE, NULL} while still
      // propagating non-BOOL/child errors, so their operand is in predicate
      // context regardless of parent_ctx.
      return (op == UO::kIsTrue || op == UO::kIsNotTrue)
                 ? RewriteContext::kPredicate
                 : RewriteContext::kValue;
    }
    default:
      // NOT, IS [NOT] NULL/FALSE, comparisons, XOR, IN, CAST, function
      // arguments, and all other nodes reset to kValue.
      return RewriteContext::kValue;
  }
}
}  // namespace

StatusOr<Expression> ExpressionRewriter::TryRewrite(
    const E& expression, RewriteContext context) const {
  const ScopedActiveRewriteSchema schema_scope(schema_, trust_not_null_);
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
      if (g_active_expr_rule_trace != nullptr && !rule.Name().empty() &&
          !g_active_expr_rule_trace->contains(rule.Name()) &&
          !Same(current, replacement)) [[unlikely]] {
        g_active_expr_rule_trace->insert(rule.Name());
      }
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
      r->SetPartialMode(a.GetPartialMode());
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
          const auto sb = ResolveStaticType(*val, schema);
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
VE SplitDisjuncts(const E& expr) { return SplitBinaryChain(expr, BO::kOr); }
E CombineDisjuncts(const VE& expressions) {
  return CombineBinaryChain(expressions, BO::kOr, false);
}
bool ReferencesOnly(const E& expression,
                    const std::unordered_set<std::string>& relation_names) {
  return !expression ||
         AllOf(expression->TouchedColumns(), [&](const ColumnName& col) {
           return !col.schema.empty() && relation_names.contains(col.schema);
         });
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
