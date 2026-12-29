/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/normalize/decorrelate.hpp"

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/join_kind.hpp"
#include "common/string_util.hpp"
#include "common/value_type.hpp"
#include "executor/detail/cost_model.hpp"
#include "executor/detail/scan_filter.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/cascades_rules_internal.hpp"
#include "type/collation.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb::normalize {
namespace {

namespace rg = std::ranges;
namespace rd = cascades::rule_detail;
using LO = cascades::LogicalOperator;
using LE = cascades::LogicalExpression;
using TT = TypeTag;
using BO = BinaryOperation;
using UO = UnaryOperation;
using AT = AggregationType;
using Expr = Expression;
using Exprs = std::vector<Expr>;
using Col = ColumnName;
using Str = std::string;
using StrSet = std::unordered_set<Str>;
using StrVec = std::vector<Str>;
using NodePtr = std::unique_ptr<LogicalNode>;

constexpr size_t kMaxUnnestDepth = 64;

bool SameColCi(const Col& a, const Col& b) {
  return IdentifierEquals(a.schema, b.schema) &&
         IdentifierEquals(a.name, b.name);
}

bool ColMatchesSet(const Col& c, const StrSet& rels,
                   const StrSet& bare_synth_lower) {
  if (!c.schema.empty()) {
    return rels.contains(c.schema);
  }
  return !c.name.empty() && bare_synth_lower.contains(AsciiToLower(c.name));
}

bool ExprHasLambda(const Expr& e) {  // NOLINT(misc-no-recursion)
  if (!e) {
    return false;
  }
  if (e->Type() == TT::kLambdaExp) {
    return true;
  }
  return rg::any_of(ExpressionChildren(e), ExprHasLambda);
}

bool ExprTouchesScope(const Expr& e, const StrSet& rels,
                      const StrSet& bare_synth_lower) {
  if (!e || (rels.empty() && bare_synth_lower.empty())) {
    return false;
  }
  if (ExprHasLambda(e)) {
    return true;
  }
  return rg::any_of(e->TouchedColumns(), [&](const Col& c) {
    return ColMatchesSet(c, rels, bare_synth_lower);
  });
}

bool ExprTouchesRels(const Expr& e, const StrSet& rels) {
  static const StrSet kEmpty;
  return ExprTouchesScope(e, rels, kEmpty);
}

bool TargetsTouchScope(const std::vector<NamedExpression>& targets,
                       const StrSet& rels, const StrSet& bare_synth_lower) {
  return rg::any_of(targets, [&](const NamedExpression& t) {
    return ExprTouchesScope(t.expression, rels, bare_synth_lower);
  });
}

bool NodeRefsScope(const LogicalNode& node,  // NOLINT(misc-no-recursion)
                   const StrSet& rels, const StrSet& bare_synth_lower) {
  if (node.scan_filter &&
      ExprTouchesScope(node.scan_filter, rels, bare_synth_lower)) {
    return true;
  }
  const LE& e = node.expr;
  if (e.predicate && ExprTouchesScope(*e.predicate, rels, bare_synth_lower)) {
    return true;
  }
  if (e.demand_guard &&
      ExprTouchesScope(*e.demand_guard, rels, bare_synth_lower)) {
    return true;
  }
  if (TargetsTouchScope(e.target_list, rels, bare_synth_lower)) {
    return true;
  }
  for (const Expr& k : e.grouping_sets) {
    if (ExprTouchesScope(k, rels, bare_synth_lower)) {
      return true;
    }
  }
  for (const Expr& k : e.partition_by) {
    if (ExprTouchesScope(k, rels, bare_synth_lower)) {
      return true;
    }
  }
  if (e.sample_size &&
      ExprTouchesScope(e.sample_size, rels, bare_synth_lower)) {
    return true;
  }
  if (e.sample_seed &&
      ExprTouchesScope(*e.sample_seed, rels, bare_synth_lower)) {
    return true;
  }
  for (const Col& cc : e.correlated_columns) {
    if (ColMatchesSet(cc, rels, bare_synth_lower)) {
      return true;
    }
  }
  return rg::any_of(node.kids, [&](const NodePtr& k) {
    return k && NodeRefsScope(*k, rels, bare_synth_lower);
  });
}

bool ExprTouchesAnyCol(const Expr& e, const std::vector<Col>& cols) {
  if (!e || cols.empty()) {
    return false;
  }
  return rg::any_of(e->TouchedColumns(), [&](const Col& c) {
    return rg::any_of(cols,
                      [&](const Col& target) { return SameColCi(c, target); });
  });
}

bool NodeRefsAnyCol(const LogicalNode& node,  // NOLINT(misc-no-recursion)
                    const std::vector<Col>& cols) {
  if (node.scan_filter && ExprTouchesAnyCol(node.scan_filter, cols)) {
    return true;
  }
  const LE& e = node.expr;
  if (e.predicate && ExprTouchesAnyCol(*e.predicate, cols)) {
    return true;
  }
  if (e.demand_guard && ExprTouchesAnyCol(*e.demand_guard, cols)) {
    return true;
  }
  if (rg::any_of(e.target_list, [&](const NamedExpression& t) {
        return ExprTouchesAnyCol(t.expression, cols);
      })) {
    return true;
  }
  if (rg::any_of(e.grouping_sets,
                 [&](const Expr& g) { return ExprTouchesAnyCol(g, cols); }) ||
      rg::any_of(e.partition_by,
                 [&](const Expr& p) { return ExprTouchesAnyCol(p, cols); })) {
    return true;
  }
  if ((e.sample_size && ExprTouchesAnyCol(e.sample_size, cols)) ||
      (e.sample_seed && ExprTouchesAnyCol(*e.sample_seed, cols))) {
    return true;
  }
  if (rg::any_of(e.correlated_columns, [&](const Col& cc) {
        return rg::any_of(cols, [&](const Col& t) { return SameColCi(cc, t); });
      })) {
    return true;
  }
  return rg::any_of(node.kids, [&](const NodePtr& k) {
    return k && NodeRefsAnyCol(*k, cols);
  });
}

std::optional<JoinKind> DecodeApplyKind(uint8_t jt) {
  if (jt >= kJoinKindCount) {
    return std::nullopt;
  }
  const auto kind = static_cast<JoinKind>(jt);
  switch (kind) {
    case JoinKind::kInner:
    case JoinKind::kSemi:
    case JoinKind::kAnti:
    case JoinKind::kNullAwareAnti:
    case JoinKind::kLeftOuter:
    case JoinKind::kMark:
    case JoinKind::kSingle:
      return kind;
    case JoinKind::kRightOuter:
    case JoinKind::kFullOuter:
      return std::nullopt;
  }
  return std::nullopt;
}

std::optional<JoinKind> DecodeJoinOpKind(const LE& e) {
  switch (e.operation) {
    case LO::kCrossJoin:
      return JoinKind::kInner;
    case LO::kJoin:
      if (e.join_type == 0) {
        return JoinKind::kInner;
      }
      if (e.join_type == static_cast<uint8_t>(JoinKind::kMark)) {
        return JoinKind::kMark;
      }
      if (e.join_type == static_cast<uint8_t>(JoinKind::kSingle)) {
        return JoinKind::kSingle;
      }
      return std::nullopt;
    case LO::kOuterJoin:
      if (e.join_type == 0) {
        return JoinKind::kLeftOuter;
      }
      if (e.join_type == 1) {
        return JoinKind::kRightOuter;
      }
      if (e.join_type == 2) {
        return JoinKind::kFullOuter;
      }
      return std::nullopt;
    case LO::kSemiJoin:
      return JoinKind::kSemi;
    case LO::kAntiJoin:
      return e.join_type == static_cast<uint8_t>(JoinKind::kNullAwareAnti)
                 ? JoinKind::kNullAwareAnti
                 : JoinKind::kAnti;
    default:
      return std::nullopt;
  }
}

std::pair<LO, uint8_t> EncodeJoinOp(JoinKind kind, bool has_pred) {
  switch (kind) {
    case JoinKind::kInner:
      return {has_pred ? LO::kJoin : LO::kCrossJoin, 0};
    case JoinKind::kLeftOuter:
      return {LO::kOuterJoin, 0};
    case JoinKind::kRightOuter:
      return {LO::kOuterJoin, 1};
    case JoinKind::kFullOuter:
      return {LO::kOuterJoin, 2};
    case JoinKind::kSemi:
      return {LO::kSemiJoin, 0};
    case JoinKind::kAnti:
      return {LO::kAntiJoin, 0};
    case JoinKind::kNullAwareAnti:
      return {LO::kAntiJoin, static_cast<uint8_t>(JoinKind::kNullAwareAnti)};
    case JoinKind::kMark:
      return {LO::kJoin, static_cast<uint8_t>(JoinKind::kMark)};
    case JoinKind::kSingle:
      return {LO::kJoin, static_cast<uint8_t>(JoinKind::kSingle)};
    default:
      return {LO::kJoin, 0};
  }
}

bool IsTwoValuedPred(const Expr& e) {
  if (!e) {
    return false;
  }
  if (e->Type() == TT::kUnaryExp) {
    const UO op = e->AsUnaryExpression().Op();
    return op == UO::kIsTrue || op == UO::kIsNotTrue || op == UO::kIsFalse ||
           op == UO::kIsNotFalse || op == UO::kIsNull || op == UO::kIsNotNull;
  }
  if (e->Type() == TT::kBinaryExp) {
    const BO op = e->AsBinaryExpression().Op();
    return op == BO::kIsNotDistinctFrom || op == BO::kIsDistinctFrom;
  }
  return false;
}

// Wrap correlation conjuncts in IS TRUE when feeding 3VL kMark or
// kNullAwareAnti so residual UNKNOWN originates solely from the IN / NOT IN
// comparison itself.
Expr WrapIsTrue(const Expr& e) {
  if (!e || IsTwoValuedPred(e)) {
    return e;
  }
  return UnaryExpressionExp(e, UO::kIsTrue);
}

Expr WrapCorrList(const Exprs& corr_conjs, bool wrap_is_true) {
  if (corr_conjs.empty()) {
    return nullptr;
  }
  Exprs out;
  out.reserve(corr_conjs.size());
  for (const Expr& c : corr_conjs) {
    out.push_back(wrap_is_true ? WrapIsTrue(c) : c);
  }
  return CombineConjuncts(out);
}

Expr CombinePreds(const Expr& a, const Expr& b) {
  if (!a) {
    return b;
  }
  if (!b) {
    return a;
  }
  return BinaryExpressionExp(a, BO::kAnd, b);
}

Expr PairwiseNotDistinct(const std::vector<Col>& lhs,
                         const std::vector<Col>& rhs) {
  Exprs parts;
  parts.reserve(lhs.size());
  for (size_t i = 0; i < lhs.size() && i < rhs.size(); ++i) {
    parts.push_back(BinaryExpressionExp(ColumnValueExp(lhs[i]),
                                        BO::kIsNotDistinctFrom,
                                        ColumnValueExp(rhs[i])));
  }
  return parts.empty() ? nullptr : CombineConjuncts(parts);
}

bool ExprHasVolatile(const Expr& e) { return e && ContainsVolatileCall(e); }

bool ExprHasQueryOrParam(const Expr& e) {
  return e && (relational_detail::ContainsQuery(e) || ContainsParameterSlot(e));
}

bool ExprCannotThrow(const cascades::Memo* ctx_memo, const Expr& e) {
  if (!e) {
    return true;
  }
  if (ContainsParameterSlot(e) || ContainsVolatileCall(e) ||
      relational_detail::ContainsQuery(e)) {
    return false;
  }
  if (ctx_memo != nullptr) {
    return rd::SafePlannerExpression(*ctx_memo, e);
  }
  return ExpressionCannotThrowForPlanner(e);
}

bool AllSafeForPushdown(const cascades::Memo* ctx_memo, const Exprs& exprs) {
  return rg::all_of(
      exprs, [&](const Expr& e) { return e && ExprCannotThrow(ctx_memo, e); });
}

bool SubtreeHasVolatileOrSample(
    const LogicalNode& node) {  // NOLINT(misc-no-recursion)
  const LE& e = node.expr;
  if (node.sample_barrier || e.operation == LO::kSample) {
    return true;
  }
  if (ExprHasVolatile(node.scan_filter) ||
      (e.predicate && ExprHasVolatile(*e.predicate)) ||
      (e.demand_guard && ExprHasVolatile(*e.demand_guard)) ||
      ExprHasVolatile(e.sample_size) ||
      (e.sample_seed && ExprHasVolatile(*e.sample_seed)) ||
      (e.vector_search && ExprHasVolatile(e.vector_search->pushed_where))) {
    return true;
  }
  if (rg::any_of(e.target_list, [](const NamedExpression& ne) {
        return ExprHasVolatile(ne.expression);
      })) {
    return true;
  }
  if (rg::any_of(e.grouping_sets, ExprHasVolatile) ||
      rg::any_of(e.partition_by, ExprHasVolatile)) {
    return true;
  }
  return rg::any_of(node.kids, [](const NodePtr& k) {
    return k && SubtreeHasVolatileOrSample(*k);
  });
}

bool IsMaterializedCteConsumerLeaf(const LogicalNode& node) {
  return node.expr.operation == LO::kCteConsumer && node.kids.empty() &&
         node.expr.cte_id != plan_ir::kInvalidCteId;
}

bool SubtreeHasOpaqueOp(const LogicalNode& node) {  // NOLINT(misc-no-recursion)
  const LE& e = node.expr;
  if (e.operation == LO::kDerivedPlan || e.derived_plan != nullptr ||
      e.operation == LO::kRecursiveCte || e.operation == LO::kCteAnchor ||
      e.operation == LO::kCteProducer ||
      (e.operation == LO::kCteConsumer &&
       !IsMaterializedCteConsumerLeaf(node)) ||
      e.relational_statement != nullptr) {
    return true;
  }
  return rg::any_of(
      node.kids, [](const NodePtr& k) { return k && SubtreeHasOpaqueOp(*k); });
}

bool SubtreeHasQueryOrParam(
    const LogicalNode& node) {  // NOLINT(misc-no-recursion)
  const LE& e = node.expr;
  if (ExprHasQueryOrParam(node.scan_filter) ||
      (e.predicate && ExprHasQueryOrParam(*e.predicate)) ||
      (e.demand_guard && ExprHasQueryOrParam(*e.demand_guard)) ||
      ExprHasQueryOrParam(e.sample_size) ||
      (e.sample_seed && ExprHasQueryOrParam(*e.sample_seed)) ||
      (e.vector_search && ExprHasQueryOrParam(e.vector_search->pushed_where))) {
    return true;
  }
  if (rg::any_of(e.target_list, [](const NamedExpression& ne) {
        return ExprHasQueryOrParam(ne.expression);
      })) {
    return true;
  }
  if (rg::any_of(e.grouping_sets, ExprHasQueryOrParam) ||
      rg::any_of(e.partition_by, ExprHasQueryOrParam)) {
    return true;
  }
  return rg::any_of(node.kids, [](const NodePtr& k) {
    return k && SubtreeHasQueryOrParam(*k);
  });
}

bool SubtreeCannotThrow(const LogicalNode& node,  // NOLINT(misc-no-recursion)
                        const cascades::Memo* ctx_memo,
                        std::unordered_map<Str, Expr>* alias_map = nullptr) {
  const LE& e = node.expr;
  if (node.sample_barrier || e.operation == LO::kSample ||
      e.operation == LO::kDerivedPlan || e.derived_plan != nullptr ||
      e.operation == LO::kCteAnchor || e.operation == LO::kCteProducer ||
      e.operation == LO::kCteConsumer || e.operation == LO::kUnnest ||
      e.operation == LO::kRecursiveCte || e.operation == LO::kVectorSearch ||
      e.vector_search != nullptr || e.operation == LO::kApply ||
      (e.operation == LO::kJoin &&
       e.join_type == static_cast<uint8_t>(JoinKind::kSingle)) ||
      e.relational_statement != nullptr) {
    return false;
  }
  std::unordered_map<Str, Expr> local_aliases;
  for (const NodePtr& k : node.kids) {
    if (!k) {
      return false;
    }
    std::unordered_map<Str, Expr> kid_aliases;
    if (!SubtreeCannotThrow(*k, ctx_memo, &kid_aliases)) {
      return false;
    }
    for (auto& [nm, ex] : kid_aliases) {
      local_aliases.emplace(nm, std::move(ex));
    }
  }
  auto resolve = [&](auto& self, const Expr& ex,
                     size_t depth) -> Expr {  // NOLINT(misc-no-recursion)
    if (!ex || depth > 16 || local_aliases.empty()) {
      return ex;
    }
    if (ex->Type() == TT::kColumnValue) {
      const Col& c = ex->AsColumnValue().GetColumnName();
      if (c.schema.empty() && !c.name.empty()) {
        if (const auto it = local_aliases.find(AsciiToLower(c.name));
            it != local_aliases.end()) {
          return it->second;
        }
      }
      return ex;
    }
    auto kids = ExpressionChildren(ex);
    bool changed = false;
    for (Expr& ch : kids) {
      Expr nch = self(self, ch, depth + 1);
      if (nch.get() != ch.get()) {
        ch = std::move(nch);
        changed = true;
      }
    }
    return changed ? WithExpressionChildren(ex, std::move(kids)) : ex;
  };
  auto safe_expr = [&](const Expr& ex) {
    return !ex || ExprCannotThrow(ctx_memo, ex) ||
           (!local_aliases.empty() &&
            ExprCannotThrow(ctx_memo, resolve(resolve, ex, 0)));
  };
  if (!safe_expr(node.scan_filter) ||
      (e.predicate && !safe_expr(*e.predicate)) ||
      (e.demand_guard && !safe_expr(*e.demand_guard))) {
    return false;
  }
  for (const NamedExpression& ne : e.target_list) {
    if (!safe_expr(ne.expression)) {
      return false;
    }
  }
  for (const Expr& g : e.grouping_sets) {
    if (!safe_expr(g)) {
      return false;
    }
  }
  for (const Expr& p : e.partition_by) {
    if (!safe_expr(p)) {
      return false;
    }
  }
  if (alias_map != nullptr) {
    if (e.operation == LO::kProjection) {
      for (const NamedExpression& ne : e.target_list) {
        if (!ne.name.empty() && ne.expression) {
          alias_map->emplace(AsciiToLower(ne.name),
                             resolve(resolve, ne.expression, 0));
        }
      }
    } else if (rd::OneOf(e.operation, LO::kSelection, LO::kSort, LO::kTopN,
                         LO::kLimit, LO::kDistinct, LO::kWindow, LO::kJoin,
                         LO::kCrossJoin, LO::kOuterJoin, LO::kSemiJoin,
                         LO::kAntiJoin)) {
      *alias_map = std::move(local_aliases);
    }
  }
  return true;
}

// Ground-truth zero-row empty-group return value per aggregate_accumulator.cpp.
std::optional<Value> EmptyGroupAggregateValue(const AggregateExpression& agg) {
  if (agg.GetPartialMode() != PartialAggMode::kNone) {
    return std::nullopt;
  }
  switch (agg.GetType()) {
    case AT::kCount:
    case AT::kCountIf:
    case AT::kRegrCount:
    case AT::kApproxCountDistinct:
    case AT::kHllMerge:
      return Value(int64_t{0});
    case AT::kSum:
    case AT::kAvg:
    case AT::kMin:
    case AT::kMax:
    case AT::kLogicalAnd:
    case AT::kLogicalOr:
    case AT::kArrayAgg:
    case AT::kStringAgg:
    case AT::kAnyValue:
    case AT::kVarSamp:
    case AT::kVarPop:
    case AT::kStddevSamp:
    case AT::kStddevPop:
    case AT::kCovarSamp:
    case AT::kCovarPop:
    case AT::kCorr:
    case AT::kApproxQuantiles:
    case AT::kBitAnd:
    case AT::kBitOr:
    case AT::kBitXor:
    case AT::kArrayConcatAgg:
    case AT::kElementwiseSum:
    case AT::kElementwiseAvg:
    case AT::kApproxTopCount:
    case AT::kApproxTopSum:
    case AT::kPercentileCont:
    case AT::kPercentileDisc:
    case AT::kMode:
    case AT::kRegrSlope:
    case AT::kRegrIntercept:
    case AT::kRegrR2:
    case AT::kRegrAvgX:
    case AT::kRegrAvgY:
    case AT::kRegrSxx:
      return Value();
    default:
      return std::nullopt;
  }
}

bool IsZeroOnEmptyDirectAgg(const NamedExpression& item) {
  if (!item.expression || item.expression->Type() != TT::kAggregateExp) {
    return false;
  }
  const auto ev =
      EmptyGroupAggregateValue(item.expression->AsAggregateExpression());
  return ev.has_value() && !ev->IsNull() && ev->type == ValueType::kInt64 &&
         ev->value.int_value == 0;
}

bool IsNullOnEmptyDirectAgg(const NamedExpression& item) {
  if (!item.expression || item.expression->Type() != TT::kAggregateExp) {
    return false;
  }
  const auto ev =
      EmptyGroupAggregateValue(item.expression->AsAggregateExpression());
  return ev.has_value() && ev->IsNull();
}

std::optional<Expr> ReplaceAggsWithEmptyConsts(
    const Expr& e, size_t depth = 0) {  // NOLINT(misc-no-recursion)
  if (!e || depth > 64 || ContainsParameterSlot(e) || ContainsVolatileCall(e)) {
    return std::nullopt;
  }
  switch (e->Type()) {
    case TT::kAggregateExp: {
      const auto ev = EmptyGroupAggregateValue(e->AsAggregateExpression());
      if (!ev.has_value()) {
        return std::nullopt;
      }
      return ConstantValueExp(*ev);
    }
    case TT::kColumnValue:
    case TT::kWindowFunctionExp:
    case TT::kQueryExp:
      return std::nullopt;
    case TT::kConstantValue:
    case TT::kIntervalExp:
      return e;
    default:
      break;
  }
  auto kids = ExpressionChildren(e);
  if (kids.empty()) {
    return e;
  }
  for (Expr& ch : kids) {
    auto rep = ReplaceAggsWithEmptyConsts(ch, depth + 1);
    if (!rep.has_value()) {
      return std::nullopt;
    }
    ch = std::move(*rep);
  }
  return WithExpressionChildren(e, std::move(kids));
}

// Evaluates a wrapped global aggregate expression (e.g. `COUNT(*) + 1`,
// `COALESCE(SUM(v), -1)`) at the empty group. Fails closed on any expression
// that can throw on empty input (e.g. `1 / COUNT(*)`) or is volatile/param.
std::optional<Value> ComputeEmptyGroupValue(const Expr& e) {
  auto subst = ReplaceAggsWithEmptyConsts(e);
  if (!subst.has_value() || !(*subst)->TouchedColumns().empty()) {
    return std::nullopt;
  }
  auto res = (*subst)->TryEvaluate(Row{}, Schema{});
  if (!res.HasValue()) {
    return std::nullopt;
  }
  return res.MoveValue();
}

struct CorrEq {
  Expr outer_expr;
  Expr inner_expr;
  Col inner_col;
  Col outer_col;
  bool both_cols{false};
};

// Extracts a simple equality `outer_expr = inner_col` (or reversed).
std::optional<CorrEq> ExtractCorrEq(const Expr& conj, const StrSet& outer_set,
                                    const StrSet& outer_bare_synth,
                                    const StrSet& inner_set) {
  if (!conj || conj->Type() != TT::kBinaryExp ||
      conj->AsBinaryExpression().Op() != BO::kEquals) {
    return std::nullopt;
  }
  const auto& b = conj->AsBinaryExpression();
  const auto try_pair = [&](const Expr& o,
                            const Expr& i) -> std::optional<CorrEq> {
    if (!o || !i || i->Type() != TT::kColumnValue) {
      return std::nullopt;
    }
    const Col icol = i->AsColumnValue().GetColumnName();
    if (icol.schema.empty() || !inner_set.contains(icol.schema)) {
      return std::nullopt;
    }
    const auto ocols = o->TouchedColumns();
    if (ocols.empty() || !rg::all_of(ocols, [&](const Col& c) {
          return ColMatchesSet(c, outer_set, outer_bare_synth);
        })) {
      return std::nullopt;
    }
    CorrEq eq;
    eq.outer_expr = o;
    eq.inner_expr = i;
    eq.inner_col = icol;
    if (o->Type() == TT::kColumnValue) {
      eq.outer_col = o->AsColumnValue().GetColumnName();
      eq.both_cols = true;
    }
    return eq;
  };
  if (auto r = try_pair(b.Left(), b.Right())) {
    return r;
  }
  return try_pair(b.Right(), b.Left());
}

void SplitCorrelationConjuncts(const Expr& pred, const StrSet& outer_set,
                               const StrSet& outer_bare_synth,
                               const StrSet& inner_set, Exprs* corr_out,
                               Exprs* local_out) {
  if (!pred) {
    return;
  }
  for (const Expr& c : SplitConjuncts(pred)) {
    if (!c) {
      continue;
    }
    const bool touches_outer = ExprTouchesScope(c, outer_set, outer_bare_synth);
    const bool touches_inner = ExprTouchesRels(c, inner_set);
    if (touches_outer && touches_inner) {
      corr_out->push_back(c);
    } else if (!touches_outer) {
      local_out->push_back(c);
    } else {
      corr_out->push_back(c);
    }
  }
}

constexpr size_t kMaxSubExprDepth = 64;

bool ExprWithinDepth(const Expr& e,  // NOLINT(misc-no-recursion)
                     size_t max_depth, size_t depth = 0) {
  if (!e) {
    return true;
  }
  if (depth > max_depth) {
    return false;
  }
  for (const Expr& ch : ExpressionChildren(e)) {
    if (!ExprWithinDepth(ch, max_depth, depth + 1)) {
      return false;
    }
  }
  return true;
}

bool SubtreeWithinDepth(const LogicalNode& node,  // NOLINT(misc-no-recursion)
                        size_t max_node_depth, size_t max_expr_depth,
                        size_t depth = 0) {
  if (depth > max_node_depth) {
    return false;
  }
  if (!ExprWithinDepth(node.scan_filter, max_expr_depth)) {
    return false;
  }
  const LE& e = node.expr;
  if ((e.predicate && !ExprWithinDepth(*e.predicate, max_expr_depth)) ||
      (e.demand_guard && !ExprWithinDepth(*e.demand_guard, max_expr_depth)) ||
      !ExprWithinDepth(e.sample_size, max_expr_depth) ||
      (e.sample_seed && !ExprWithinDepth(*e.sample_seed, max_expr_depth))) {
    return false;
  }
  for (const NamedExpression& ne : e.target_list) {
    if (!ExprWithinDepth(ne.expression, max_expr_depth)) {
      return false;
    }
  }
  for (const Expr& g : e.grouping_sets) {
    if (!ExprWithinDepth(g, max_expr_depth)) {
      return false;
    }
  }
  for (const Expr& p : e.partition_by) {
    if (!ExprWithinDepth(p, max_expr_depth)) {
      return false;
    }
  }
  return rg::all_of(node.kids, [&](const NodePtr& k) {
    return k &&
           SubtreeWithinDepth(*k, max_node_depth, max_expr_depth, depth + 1);
  });
}

Expr RewriteExprRels(const Expr& e,  // NOLINT(misc-no-recursion)
                     const std::unordered_map<Str, Str>& rel_map,
                     size_t depth = 0) {
  if (!e || depth > kMaxSubExprDepth) {
    return e;
  }
  if (e->Type() == TT::kColumnValue) {
    Col c = e->AsColumnValue().GetColumnName();
    if (const auto it = rel_map.find(c.schema); it != rel_map.end()) {
      c.schema = it->second;
      return ColumnValueExp(std::move(c));
    }
    return e;
  }
  auto kids = ExpressionChildren(e);
  if (kids.empty()) {
    return e;
  }
  bool changed = false;
  for (Expr& ch : kids) {
    Expr rw = RewriteExprRels(ch, rel_map, depth + 1);
    if (rw.get() != ch.get()) {
      changed = true;
    }
    ch = std::move(rw);
  }
  return changed ? WithExpressionChildren(e, std::move(kids)) : e;
}

Expr SubstituteExprCols(const Expr& e,  // NOLINT(misc-no-recursion)
                        const std::vector<Col>& from_cols,
                        const std::vector<Col>& to_cols, size_t depth = 0) {
  if (!e || depth > kMaxSubExprDepth) {
    return e;
  }
  if (e->Type() == TT::kColumnValue) {
    const Col& c = e->AsColumnValue().GetColumnName();
    for (size_t i = 0; i < from_cols.size() && i < to_cols.size(); ++i) {
      if (SameColCi(c, from_cols[i])) {
        return ColumnValueExp(to_cols[i]);
      }
    }
    return e;
  }
  auto kids = ExpressionChildren(e);
  if (kids.empty()) {
    return e;
  }
  bool changed = false;
  for (Expr& ch : kids) {
    Expr rw = SubstituteExprCols(ch, from_cols, to_cols, depth + 1);
    if (rw.get() != ch.get()) {
      changed = true;
    }
    ch = std::move(rw);
  }
  return changed ? WithExpressionChildren(e, std::move(kids)) : e;
}

void SubstituteNodeCols(LogicalNode& node,  // NOLINT(misc-no-recursion)
                        const std::vector<Col>& from_cols,
                        const std::vector<Col>& to_cols, size_t depth = 0) {
  if (depth > kMaxUnnestDepth) {
    return;
  }
  if (node.scan_filter) {
    node.scan_filter = SubstituteExprCols(node.scan_filter, from_cols, to_cols);
  }
  LE& e = node.expr;
  if (e.predicate && *e.predicate) {
    e.predicate = SubstituteExprCols(*e.predicate, from_cols, to_cols);
  }
  if (e.demand_guard && *e.demand_guard) {
    e.demand_guard = SubstituteExprCols(*e.demand_guard, from_cols, to_cols);
  }
  for (NamedExpression& ne : e.target_list) {
    ne.expression = SubstituteExprCols(ne.expression, from_cols, to_cols);
  }
  for (Expr& g : e.grouping_sets) {
    g = SubstituteExprCols(g, from_cols, to_cols);
  }
  for (Expr& p : e.partition_by) {
    p = SubstituteExprCols(p, from_cols, to_cols);
  }
  if (e.sample_size) {
    e.sample_size = SubstituteExprCols(e.sample_size, from_cols, to_cols);
  }
  if (e.sample_seed && *e.sample_seed) {
    e.sample_seed = SubstituteExprCols(*e.sample_seed, from_cols, to_cols);
  }
  for (Col& cc : e.correlated_columns) {
    for (size_t i = 0; i < from_cols.size() && i < to_cols.size(); ++i) {
      if (SameColCi(cc, from_cols[i])) {
        cc = to_cols[i];
        break;
      }
    }
  }
  for (NodePtr& k : node.kids) {
    if (k) {
      SubstituteNodeCols(*k, from_cols, to_cols, depth + 1);
    }
  }
}

NodePtr CloneRenamedNode(const LogicalNode& src,  // NOLINT(misc-no-recursion)
                         const std::unordered_map<Str, Str>& rel_map) {
  auto out = std::make_unique<LogicalNode>();
  out->expr = src.expr;
  out->expr.children.clear();
  if (out->expr.predicate) {
    out->expr.predicate = RewriteExprRels(*out->expr.predicate, rel_map);
  }
  if (out->expr.demand_guard) {
    out->expr.demand_guard = RewriteExprRels(*out->expr.demand_guard, rel_map);
  }
  for (NamedExpression& ne : out->expr.target_list) {
    ne.expression = RewriteExprRels(ne.expression, rel_map);
  }
  for (Expr& g : out->expr.grouping_sets) {
    g = RewriteExprRels(g, rel_map);
  }
  for (Expr& p : out->expr.partition_by) {
    p = RewriteExprRels(p, rel_map);
  }
  // Keep `out->expr.table` pointing at the original physical/context table key
  // so `ScanAlternatives` resolves `ctx.tables[logical.table]` and renames the
  // output schema to the fresh disjoint alias in `out->relations`.
  if (out->expr.operation == LO::kScan && out->expr.table.empty() &&
      src.relations.size() == 1) {
    out->expr.table = src.relations[0];
  }
  if (out->expr.sample_size) {
    out->expr.sample_size = RewriteExprRels(out->expr.sample_size, rel_map);
  }
  if (out->expr.sample_seed && *out->expr.sample_seed) {
    out->expr.sample_seed = RewriteExprRels(*out->expr.sample_seed, rel_map);
  }
  for (Col& cc : out->expr.correlated_columns) {
    if (const auto it = rel_map.find(cc.schema); it != rel_map.end()) {
      cc.schema = it->second;
    }
  }
  if (out->expr.output_schema.ColumnCount() > 0) {
    std::vector<Column> cols;
    cols.reserve(out->expr.output_schema.ColumnCount());
    for (size_t i = 0; i < out->expr.output_schema.ColumnCount(); ++i) {
      Column c = out->expr.output_schema.GetColumn(i);
      if (const auto it = rel_map.find(c.Name().schema); it != rel_map.end()) {
        c.Name().schema = it->second;
      }
      cols.push_back(std::move(c));
    }
    Str sname(out->expr.output_schema.Name());
    if (const auto it = rel_map.find(sname); it != rel_map.end()) {
      sname = it->second;
    }
    out->expr.output_schema = Schema(std::move(sname), std::move(cols));
  }
  if (src.scan_filter) {
    out->scan_filter = RewriteExprRels(src.scan_filter, rel_map);
  }
  if (out->expr.operation == LO::kCteConsumer && !out->expr.table.empty()) {
    if (const auto it = rel_map.find(out->expr.table); it != rel_map.end()) {
      out->expr.table = it->second;
    }
  }
  out->relations.reserve(src.relations.size());
  for (const Str& r : src.relations) {
    const auto it = rel_map.find(r);
    out->relations.push_back(it != rel_map.end() ? it->second : r);
  }
  rg::sort(out->relations);
  out->relations.erase(
      std::unique(out->relations.begin(), out->relations.end()),
      out->relations.end());
  out->sample_barrier = src.sample_barrier;
  out->branch_local = src.branch_local;
  out->is_base_group = false;
  out->tag_hint = src.tag_hint;
  out->rbo_flags = src.rbo_flags;
  out->rbo_input_fingerprint = src.rbo_input_fingerprint;
  out->kids.reserve(src.kids.size());
  for (const NodePtr& k : src.kids) {
    out->kids.push_back(CloneRenamedNode(*k, rel_map));
  }
  return out;
}

std::string NextMagicTag(const Str& base_prefix) {
  static std::atomic<uint64_t> seq{0};
  return base_prefix +
         std::to_string(seq.fetch_add(1, std::memory_order_relaxed));
}

bool CanCloneForMagicDomainImpl(
    const LogicalNode& node,  // NOLINT(misc-no-recursion)
    size_t depth) {
  if (depth > kMaxUnnestDepth) {
    return false;
  }
  const LE& e = node.expr;
  if (node.sample_barrier || e.derived_plan != nullptr ||
      e.operation == LO::kDerivedPlan || e.operation == LO::kSample ||
      e.operation == LO::kApply || e.operation == LO::kRecursiveCte ||
      e.operation == LO::kCteAnchor || e.operation == LO::kCteProducer ||
      (e.operation == LO::kCteConsumer &&
       !IsMaterializedCteConsumerLeaf(node)) ||
      e.relational_statement != nullptr || !e.correlated_columns.empty()) {
    return false;
  }
  if (ExprHasVolatile(node.scan_filter) ||
      (e.predicate && ExprHasVolatile(*e.predicate)) ||
      (e.demand_guard && ExprHasVolatile(*e.demand_guard))) {
    return false;
  }
  if (rg::any_of(e.target_list, [](const NamedExpression& ne) {
        return ExprHasVolatile(ne.expression);
      })) {
    return false;
  }
  if (rg::any_of(e.grouping_sets, ExprHasVolatile) ||
      rg::any_of(e.partition_by, ExprHasVolatile)) {
    return false;
  }
  return rg::all_of(node.kids, [&](const NodePtr& k) {
    return k && CanCloneForMagicDomainImpl(*k, depth + 1);
  });
}

bool CanCloneForMagicDomain(const LogicalNode& node) {
  return CanCloneForMagicDomainImpl(node, 0) &&
         SubtreeWithinDepth(node, kMaxUnnestDepth, kMaxSubExprDepth);
}

bool DemandGuardSafeToDuplicate(const cascades::Memo* ctx_memo,
                                const Expr& guard) {
  return !guard || (ExprWithinDepth(guard, kMaxSubExprDepth) &&
                    ExprCannotThrow(ctx_memo, guard));
}

struct MagicDomain {
  NodePtr node;
  std::vector<Col> domain_cols;
  std::unordered_map<Str, Str> rel_map;
};

// Builds D = Distinct(Projection(exprs, [Selection(guard,)] Clone(outer)))
// with fresh disjoint relation aliases and unique synthetic column names. The
// Distinct is omitted when the domain expressions are bare columns forming a
// non-nullable candidate key of `outer` (the projection is then already
// duplicate-free, and the guard only removes rows).
MagicDomain BuildMagicDomainExprs(const LogicalNode& outer,
                                  const Exprs& domain_exprs,
                                  const Expr& demand_guard,
                                  const Str& tag_prefix, const Str& col_prefix,
                                  const cascades::Memo* ctx_memo = nullptr) {
  const Str prefix = NextMagicTag(tag_prefix);
  MagicDomain dom;
  for (const Str& r : outer.relations) {
    dom.rel_map.emplace(r, prefix + "_" + r);
  }
  NodePtr cur = CloneRenamedNode(outer, dom.rel_map);
  if (demand_guard) {
    Expr guard_d = RewriteExprRels(demand_guard, dom.rel_map);
    cur = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = std::move(guard_d)},
        std::move(cur), "magic_guard");
  }
  std::vector<NamedExpression> proj_targets;
  proj_targets.reserve(domain_exprs.size());
  dom.domain_cols.reserve(domain_exprs.size());
  for (size_t i = 0; i < domain_exprs.size(); ++i) {
    Expr oe_d = RewriteExprRels(domain_exprs[i], dom.rel_map);
    Str name = col_prefix + std::to_string(i);
    proj_targets.emplace_back(name, std::move(oe_d));
    dom.domain_cols.emplace_back("", std::move(name));
  }
  cur = MakeUnaryLogicalNode(
      LE{.operation = LO::kProjection, .target_list = std::move(proj_targets)},
      std::move(cur), "magic_proj");
  bool key_unique = false;
  if (ctx_memo != nullptr && !domain_exprs.empty() &&
      rg::all_of(domain_exprs, [](const Expr& de) { return rd::IsCol(de); })) {
    std::unordered_set<Str> key_cols;
    for (const Expr& de : domain_exprs) {
      key_cols.insert(rd::ColOf(de).ToString());
    }
    const auto props = ComputeLogicalTreeProperties(outer, *ctx_memo);
    const auto pit = props.find(&outer);
    key_unique = pit != props.end() && pit->second.IsUniqueOn(key_cols);
  }
  if (key_unique) {
    dom.node = std::move(cur);
    return dom;
  }
  std::vector<NamedExpression> dist_targets;
  dist_targets.reserve(dom.domain_cols.size());
  for (const Col& dc : dom.domain_cols) {
    dist_targets.emplace_back(dc.name, ColumnValueExp(dc));
  }
  dom.node = MakeUnaryLogicalNode(
      LE{.operation = LO::kDistinct, .target_list = std::move(dist_targets)},
      std::move(cur), "magic_distinct");
  return dom;
}

MagicDomain BuildSentinelDomain(const LogicalNode& outer,
                                const Expr& demand_guard, const Str& tag_prefix,
                                const Str& col_prefix) {
  const Str prefix = NextMagicTag(tag_prefix);
  MagicDomain dom;
  for (const Str& r : outer.relations) {
    dom.rel_map.emplace(r, prefix + "_" + r);
  }
  NodePtr cur = CloneRenamedNode(outer, dom.rel_map);
  if (demand_guard) {
    Expr guard_d = RewriteExprRels(demand_guard, dom.rel_map);
    cur = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = std::move(guard_d)},
        std::move(cur), "magic_guard");
  }
  cur = MakeUnaryLogicalNode(
      LE{.operation = LO::kLimit, .limit_count = size_t{1}, .limit_offset = 0},
      std::move(cur), "magic_guard_limit");
  Str name = col_prefix + "0";
  std::vector<NamedExpression> proj_targets;
  proj_targets.emplace_back(name, ConstantValueExp(Value(int64_t{1})));
  dom.domain_cols.emplace_back("", std::move(name));
  dom.node = MakeUnaryLogicalNode(
      LE{.operation = LO::kProjection, .target_list = std::move(proj_targets)},
      std::move(cur), "magic_guard_proj");
  return dom;
}

MagicDomain BuildMagicDomain(const LogicalNode& outer,
                             const std::vector<CorrEq>& eqs,
                             const Expr& demand_guard,
                             const cascades::Memo* ctx_memo) {
  Exprs exprs;
  exprs.reserve(eqs.size());
  for (const CorrEq& eq : eqs) {
    exprs.push_back(eq.outer_expr);
  }
  return BuildMagicDomainExprs(outer, exprs, demand_guard, "$magic_d_", "__d_",
                               ctx_memo);
}

std::vector<Col> CollectNodeOutputCols(
    const LogicalNode& node,  // NOLINT(misc-no-recursion)
    const cascades::Memo* ctx_memo) {
  const LE& e = node.expr;
  const LO op = e.operation;
  if (op == LO::kProjection || op == LO::kAggregation) {
    std::vector<Col> out;
    out.reserve(e.target_list.size());
    for (const NamedExpression& ne : e.target_list) {
      if (ne.name.empty() && ne.expression &&
          ne.expression->Type() == TT::kColumnValue) {
        out.push_back(ne.expression->AsColumnValue().GetColumnName());
      } else {
        out.emplace_back("", ne.name);
      }
    }
    if (op == LO::kAggregation) {
      for (const Expr& g : e.grouping_sets) {
        if (g && g->Type() == TT::kColumnValue) {
          const Col& gc = g->AsColumnValue().GetColumnName();
          const bool dup = rg::any_of(out, [&](const Col& c) {
            return c == gc || (c.schema.empty() && c.name == gc.name);
          });
          if (!dup) {
            out.push_back(gc);
          }
        }
      }
    }
    return out;
  }
  if (op == LO::kDistinct && !e.target_list.empty()) {
    std::vector<Col> out;
    out.reserve(e.target_list.size());
    for (const NamedExpression& ne : e.target_list) {
      if (ne.name.empty() && ne.expression &&
          ne.expression->Type() == TT::kColumnValue) {
        out.push_back(ne.expression->AsColumnValue().GetColumnName());
      } else {
        out.emplace_back("", ne.name);
      }
    }
    return out;
  }
  if (op == LO::kWindow && node.kids.size() == 1 && node.kids[0]) {
    std::vector<Col> out = CollectNodeOutputCols(*node.kids[0], ctx_memo);
    if (out.empty()) {
      return {};
    }
    for (const NamedExpression& ne : e.target_list) {
      out.emplace_back("", ne.name);
    }
    return out;
  }
  if (rd::OneOf(op, LO::kSelection, LO::kSort, LO::kLimit, LO::kTopN,
                LO::kDistinct, LO::kSample, LO::kEmpty) &&
      node.kids.size() == 1 && node.kids[0]) {
    return CollectNodeOutputCols(*node.kids[0], ctx_memo);
  }
  if (rd::IsSetOp(op) && !node.kids.empty() && node.kids[0]) {
    return CollectNodeOutputCols(*node.kids[0], ctx_memo);
  }
  if (op == LO::kCteAnchor && node.kids.size() == 2 && node.kids[1]) {
    return CollectNodeOutputCols(*node.kids[1], ctx_memo);
  }
  if (op == LO::kSemiJoin || op == LO::kAntiJoin) {
    return !node.kids.empty() && node.kids[0]
               ? CollectNodeOutputCols(*node.kids[0], ctx_memo)
               : std::vector<Col>{};
  }
  if ((op == LO::kJoin &&
       e.join_type == static_cast<uint8_t>(JoinKind::kMark)) ||
      (op == LO::kApply &&
       e.join_type == static_cast<uint8_t>(JoinKind::kMark))) {
    if (node.kids.empty() || !node.kids[0]) {
      return {};
    }
    std::vector<Col> out = CollectNodeOutputCols(*node.kids[0], ctx_memo);
    if (out.empty()) {
      return {};
    }
    out.push_back(e.mark_column.name.empty() ? Col("", "__mark")
                                             : e.mark_column);
    return out;
  }
  if (op == LO::kApply &&
      (e.join_type == static_cast<uint8_t>(JoinKind::kSemi) ||
       e.join_type == static_cast<uint8_t>(JoinKind::kAnti) ||
       e.join_type == static_cast<uint8_t>(JoinKind::kNullAwareAnti))) {
    return !node.kids.empty() && node.kids[0]
               ? CollectNodeOutputCols(*node.kids[0], ctx_memo)
               : std::vector<Col>{};
  }
  if (op == LO::kUnnest && node.kids.size() == 1 && node.kids[0]) {
    std::vector<Col> out = CollectNodeOutputCols(*node.kids[0], ctx_memo);
    if (e.output_schema.ColumnCount() > 0) {
      std::vector<Col> sc_out;
      sc_out.reserve(e.output_schema.ColumnCount());
      for (size_t i = 0; i < e.output_schema.ColumnCount(); ++i) {
        sc_out.push_back(e.output_schema.GetColumn(i).Name());
      }
      return sc_out;
    }
    if (!e.unnest_alias.empty()) {
      out.emplace_back("", e.unnest_alias);
    }
    if (!e.offset_alias.empty()) {
      out.emplace_back("", e.offset_alias);
    }
    return out;
  }
  if (e.output_schema.ColumnCount() > 0) {
    std::vector<Col> out;
    out.reserve(e.output_schema.ColumnCount());
    for (size_t i = 0; i < e.output_schema.ColumnCount(); ++i) {
      out.push_back(e.output_schema.GetColumn(i).Name());
    }
    return out;
  }
  if ((op == LO::kScan || IsMaterializedCteConsumerLeaf(node)) &&
      ctx_memo != nullptr) {
    const auto& schemas = ctx_memo->GetTableSchemas();
    const Str& alias = node.relations.size() == 1 ? node.relations[0] : e.table;
    auto it = schemas.find(alias);
    if (it == schemas.end()) {
      it = schemas.find(e.table);
    }
    if (it != schemas.end()) {
      std::vector<Col> out;
      out.reserve(it->second.ColumnCount());
      for (size_t i = 0; i < it->second.ColumnCount(); ++i) {
        Col c = it->second.GetColumn(i).Name();
        if (!alias.empty()) {
          c.schema = alias;
        }
        out.push_back(std::move(c));
      }
      return out;
    }
    return {};
  }
  if (rd::OneOf(op, LO::kJoin, LO::kCrossJoin, LO::kOuterJoin, LO::kApply) &&
      node.kids.size() == 2 && node.kids[0] && node.kids[1]) {
    std::vector<Col> l = CollectNodeOutputCols(*node.kids[0], ctx_memo);
    std::vector<Col> r = CollectNodeOutputCols(*node.kids[1], ctx_memo);
    if (l.empty() || r.empty()) {
      return {};
    }
    std::vector<Col> out;
    out.reserve(l.size() + r.size());
    out.insert(out.end(), std::make_move_iterator(l.begin()),
               std::make_move_iterator(l.end()));
    out.insert(out.end(), std::make_move_iterator(r.begin()),
               std::make_move_iterator(r.end()));
    return out;
  }
  return {};
}

bool IsDJoinSyntheticColName(std::string_view low) {
  return low.starts_with("__dj_") || low.starts_with("__djfo_") ||
         low.starts_with("__djset_");
}

// Collects lower-cased bare D-Join synthetic column names (`__dj_*`,
// `__djfo_*`, `__djset_*`) produced by `node` so nested `kApply` nodes
// recognize outer-domain columns pushed into their left child without ever
// capturing or shadowing user column aliases.
void CollectBareSyntheticCols(const LogicalNode& node,  // NOLINT
                              StrSet* out) {
  const auto maybe_insert = [&](std::string_view name) {
    if (name.empty()) {
      return;
    }
    Str low = AsciiToLower(name);
    if (IsDJoinSyntheticColName(low)) {
      out->insert(std::move(low));
    }
  };
  const LE& e = node.expr;
  const LO op = e.operation;
  if (op == LO::kProjection || op == LO::kAggregation ||
      (op == LO::kDistinct && !e.target_list.empty())) {
    for (const NamedExpression& ne : e.target_list) {
      maybe_insert(ne.name);
    }
    return;
  }
  if (op == LO::kWindow) {
    if (node.kids.size() == 1 && node.kids[0]) {
      CollectBareSyntheticCols(*node.kids[0], out);
    }
    for (const NamedExpression& ne : e.target_list) {
      maybe_insert(ne.name);
    }
    return;
  }
  if (rd::OneOf(op, LO::kSelection, LO::kSort, LO::kLimit, LO::kTopN,
                LO::kDistinct, LO::kSample, LO::kEmpty) &&
      node.kids.size() == 1 && node.kids[0]) {
    CollectBareSyntheticCols(*node.kids[0], out);
    return;
  }
  if (rd::IsSetOp(op) && !node.kids.empty() && node.kids[0]) {
    CollectBareSyntheticCols(*node.kids[0], out);
    return;
  }
  if (op == LO::kUnnest) {
    if (node.kids.size() == 1 && node.kids[0]) {
      CollectBareSyntheticCols(*node.kids[0], out);
    }
    maybe_insert(e.unnest_alias);
    maybe_insert(e.offset_alias);
    return;
  }
  if (op == LO::kCteAnchor && node.kids.size() == 2 && node.kids[1]) {
    CollectBareSyntheticCols(*node.kids[1], out);
    return;
  }
  if (op == LO::kSemiJoin || op == LO::kAntiJoin) {
    if (!node.kids.empty() && node.kids[0]) {
      CollectBareSyntheticCols(*node.kids[0], out);
    }
    return;
  }
  if ((op == LO::kJoin || op == LO::kApply) &&
      e.join_type == static_cast<uint8_t>(JoinKind::kMark)) {
    if (!node.kids.empty() && node.kids[0]) {
      CollectBareSyntheticCols(*node.kids[0], out);
    }
    maybe_insert(e.mark_column.name);
    return;
  }
  if (op == LO::kApply &&
      (e.join_type == static_cast<uint8_t>(JoinKind::kSemi) ||
       e.join_type == static_cast<uint8_t>(JoinKind::kAnti) ||
       e.join_type == static_cast<uint8_t>(JoinKind::kNullAwareAnti))) {
    if (!node.kids.empty() && node.kids[0]) {
      CollectBareSyntheticCols(*node.kids[0], out);
    }
    return;
  }
  if (rd::OneOf(op, LO::kJoin, LO::kCrossJoin, LO::kOuterJoin, LO::kApply)) {
    for (const NodePtr& k : node.kids) {
      if (k) {
        CollectBareSyntheticCols(*k, out);
      }
    }
  }
}

void CollectVisibleColNames(const LogicalNode& node,
                            const cascades::Memo* ctx_memo,
                            bool include_rel_schemas, StrSet* out) {
  for (const Col& c : CollectNodeOutputCols(node, ctx_memo)) {
    if (!c.name.empty()) {
      out->insert(AsciiToLower(c.name));
    }
  }
  if (include_rel_schemas && ctx_memo != nullptr) {
    const auto& schemas = ctx_memo->GetTableSchemas();
    for (const Str& r : node.relations) {
      if (const auto it = schemas.find(r); it != schemas.end()) {
        for (size_t i = 0; i < it->second.ColumnCount(); ++i) {
          out->insert(AsciiToLower(it->second.GetColumn(i).Name().name));
        }
      }
    }
  }
}

// Collects non-synthetic user column names exposed by `outer` so unqualified
// bare references inside `inner` matching an outer column/alias (and not
// locally defined in the inner expression's input scope) fail closed instead
// of being misclassified as uncorrelated or bypassing collation checks.
StrSet CollectOuterUserColNames(const LogicalNode& outer,
                                const cascades::Memo* ctx_memo) {
  StrSet raw;
  CollectVisibleColNames(outer, ctx_memo, /*include_rel_schemas=*/true, &raw);
  StrSet out;
  for (const Str& n : raw) {
    if (!IsDJoinSyntheticColName(n)) {
      out.insert(n);
    }
  }
  return out;
}

bool ExprHasAmbiguousOuterBareRef(const Expr& e, const StrSet& outer_user_names,
                                  const StrSet& outer_bare_synth,
                                  const StrSet& local_input_names) {
  if (!e) {
    return false;
  }
  for (const Col& c : e->TouchedColumns()) {
    if (!c.schema.empty() || c.name.empty()) {
      continue;
    }
    const Str low = AsciiToLower(c.name);
    if (outer_bare_synth.contains(low)) {
      continue;
    }
    if (outer_user_names.contains(low) && !local_input_names.contains(low)) {
      return true;
    }
  }
  return false;
}

bool NodeHasAmbiguousOuterBareRef(
    const LogicalNode& node,  // NOLINT(misc-no-recursion)
    const StrSet& outer_user_names, const StrSet& outer_bare_synth,
    const cascades::Memo* ctx_memo) {
  if (outer_user_names.empty()) {
    return false;
  }
  StrSet local_input_names;
  if (node.kids.empty()) {
    CollectVisibleColNames(node, ctx_memo, /*include_rel_schemas=*/false,
                           &local_input_names);
  } else {
    for (const NodePtr& k : node.kids) {
      if (k) {
        CollectVisibleColNames(*k, ctx_memo, /*include_rel_schemas=*/false,
                               &local_input_names);
      }
    }
  }
  const auto bad = [&](const Expr& x) {
    return ExprHasAmbiguousOuterBareRef(x, outer_user_names, outer_bare_synth,
                                        local_input_names);
  };
  const LE& e = node.expr;
  if (bad(node.scan_filter) || (e.predicate && bad(*e.predicate)) ||
      (e.demand_guard && bad(*e.demand_guard)) || bad(e.sample_size) ||
      (e.sample_seed && bad(*e.sample_seed))) {
    return true;
  }
  for (const NamedExpression& ne : e.target_list) {
    if (bad(ne.expression)) {
      return true;
    }
  }
  for (const Expr& g : e.grouping_sets) {
    if (bad(g)) {
      return true;
    }
  }
  for (const Expr& p : e.partition_by) {
    if (bad(p)) {
      return true;
    }
  }
  return rg::any_of(node.kids, [&](const NodePtr& k) {
    return k && NodeHasAmbiguousOuterBareRef(*k, outer_user_names,
                                             outer_bare_synth, ctx_memo);
  });
}

NamedExpression PassThroughTarget(const Col& col) {
  return NamedExpression(col.schema.empty() ? col.name : Str{},
                         ColumnValueExp(col));
}

// Builds empty-group-guarded projection targets for global aggregation
// decorrelation (`COUNT(*) -> COALESCE(cnt, 0)`, `SUM -> s`, wrapped
// expressions like `COUNT(*) + 1` or `COALESCE(SUM(v), -1)` ->
// `CASE WHEN __present IS NULL THEN empty_const ELSE col END`).
// Returns nullopt if any expression cannot be soundly evaluated at empty group.
std::optional<std::vector<NamedExpression>> BuildGlobalAggGuardedOutputs(
    const std::vector<Col>& pass_cols,
    const std::vector<NamedExpression>& agg_targets,
    const std::vector<Col>& group_cols, const Str& present_col,
    bool* need_present_out) {
  std::vector<NamedExpression> out;
  out.reserve(pass_cols.size() + group_cols.size() + agg_targets.size());
  for (const Col& pc : pass_cols) {
    out.push_back(PassThroughTarget(pc));
  }
  for (const Col& gc : group_cols) {
    out.emplace_back(gc.name, ColumnValueExp(gc));
  }
  for (const NamedExpression& a : agg_targets) {
    Expr ref = ColumnValueExp(Col("", a.name));
    if (IsZeroOnEmptyDirectAgg(a)) {
      out.emplace_back(
          a.name,
          FunctionCallExp("COALESCE", {std::move(ref),
                                       ConstantValueExp(Value(int64_t{0}))}));
    } else if (IsNullOnEmptyDirectAgg(a)) {
      out.emplace_back(a.name, std::move(ref));
    } else {
      const auto empty_val = ComputeEmptyGroupValue(a.expression);
      if (!empty_val.has_value()) {
        return std::nullopt;
      }
      if (empty_val->IsNull()) {
        out.emplace_back(a.name, std::move(ref));
      } else {
        *need_present_out = true;
        Expr cond = UnaryExpressionExp(ColumnValueExp(Col("", present_col)),
                                       UO::kIsNull);
        out.emplace_back(
            a.name,
            CaseExpressionExp({{std::move(cond), ConstantValueExp(*empty_val)}},
                              std::move(ref)));
      }
    }
  }
  return out;
}

std::optional<double> EstimateSubtreeRows(const LogicalNode& node,
                                          const cascades::Memo* ctx_memo) {
  if (ctx_memo == nullptr || node.relations.empty()) {
    return std::nullopt;
  }
  double rows = 1.0;
  for (const Str& r : node.relations) {
    const auto rr = ctx_memo->TryRelationRows(r);
    if (!rr.has_value() || !std::isfinite(*rr) || *rr <= 0.0) {
      return std::nullopt;
    }
    rows = std::min(1e12, rows * std::max(1.0, *rr));
  }
  return rows;
}

// Collects all outer-scope columns referenced anywhere inside `node`.
// Sets `*ambiguous_bare_out = true` if an unqualified column appears that is
// not a known bare synthetic column and could ambiguously refer to outer.
void CollectCorrelatedColsFromExpr(const Expr& e, const StrSet& outer_set,
                                   const StrSet& outer_bare_synth,
                                   const StrSet& inner_set,
                                   const cascades::Memo* ctx_memo,
                                   std::vector<Col>* out,
                                   bool* ambiguous_bare_out) {
  if (!e) {
    return;
  }
  if (ExprHasLambda(e)) {
    *ambiguous_bare_out = true;
    return;
  }
  for (const Col& c : e->TouchedColumns()) {
    if (!c.schema.empty()) {
      if (outer_set.contains(c.schema)) {
        if (!rg::any_of(*out, [&](const Col& x) { return SameColCi(x, c); })) {
          out->push_back(c);
        }
      }
      continue;
    }
    if (c.name.empty()) {
      continue;
    }
    const Str low = AsciiToLower(c.name);
    if (outer_bare_synth.contains(low)) {
      if (!rg::any_of(*out, [&](const Col& x) { return SameColCi(x, c); })) {
        out->push_back(c);
      }
      continue;
    }
    // Fail closed if an unqualified column matches an outer base-table column
    // (and wasn't explicitly qualified).
    if (ctx_memo != nullptr) {
      const auto& schemas = ctx_memo->GetTableSchemas();
      bool in_outer = false;
      bool in_inner = false;
      for (const Str& r : outer_set) {
        if (const auto it = schemas.find(r);
            it != schemas.end() &&
            rd::LookupSchemaCol(it->second, c.name) != nullptr) {
          in_outer = true;
          break;
        }
      }
      for (const Str& r : inner_set) {
        if (const auto it = schemas.find(r);
            it != schemas.end() &&
            rd::LookupSchemaCol(it->second, c.name) != nullptr) {
          in_inner = true;
          break;
        }
      }
      if (in_outer && !in_inner) {
        *ambiguous_bare_out = true;
      }
    }
  }
}

void CollectCorrelatedColsFromNode(
    const LogicalNode& node,  // NOLINT(misc-no-recursion)
    const StrSet& outer_set, const StrSet& outer_bare_synth,
    const StrSet& inner_set, const cascades::Memo* ctx_memo,
    std::vector<Col>* out, bool* ambiguous_bare_out) {
  auto scan = [&](const Expr& e) {
    CollectCorrelatedColsFromExpr(e, outer_set, outer_bare_synth, inner_set,
                                  ctx_memo, out, ambiguous_bare_out);
  };
  scan(node.scan_filter);
  const LE& e = node.expr;
  if (e.predicate) {
    scan(*e.predicate);
  }
  if (e.demand_guard) {
    scan(*e.demand_guard);
  }
  for (const NamedExpression& ne : e.target_list) {
    scan(ne.expression);
  }
  for (const Expr& g : e.grouping_sets) {
    scan(g);
  }
  for (const Expr& p : e.partition_by) {
    scan(p);
  }
  scan(e.sample_size);
  if (e.sample_seed) {
    scan(*e.sample_seed);
  }
  for (const NodePtr& k : node.kids) {
    if (k) {
      CollectCorrelatedColsFromNode(*k, outer_set, outer_bare_synth, inner_set,
                                    ctx_memo, out, ambiguous_bare_out);
    }
  }
}

std::optional<Collation> ExprOperandCollation(const Expr& e,
                                              const cascades::Memo* ctx_memo) {
  if (!e) {
    return std::nullopt;
  }
  const Collation exp = CollationOfExpression(e);
  if (exp != Collation::kNone) {
    return exp;
  }
  if (e->Type() == TT::kConstantValue) {
    const Value& v = e->AsConstantValue().GetValue();
    return (!v.IsNull() && v.type == ValueType::kVarChar) ? CollationOf(v)
                                                          : Collation::kNone;
  }
  if (e->Type() == TT::kColumnValue && ctx_memo != nullptr) {
    const Col& c = e->AsColumnValue().GetColumnName();
    if (!c.schema.empty()) {
      if (const auto it = ctx_memo->GetTableSchemas().find(c.schema);
          it != ctx_memo->GetTableSchemas().end()) {
        if (const Column* meta = rd::LookupSchemaCol(it->second, c.name)) {
          return CollationOf(meta->GetCollation());
        }
      }
    }
  }
  return std::nullopt;
}

// Verifies that an und:ci outer VARCHAR column is not observed with
// case-sensitive semantics inside `inner`, because `D = Distinct(A)` folds
// case-equivalent strings under the column's declared collation.
bool ExprObservesCaseOfCol(const Expr& e,  // NOLINT(misc-no-recursion)
                           const Col& col, const cascades::Memo* ctx_memo,
                           bool in_ci_cmp = false) {
  if (!e) {
    return false;
  }
  if (e->Type() == TT::kColumnValue) {
    return SameColCi(e->AsColumnValue().GetColumnName(), col) && !in_ci_cmp;
  }
  if (e->Type() == TT::kBinaryExp) {
    const auto& b = e->AsBinaryExpression();
    const BO op = b.Op();
    const bool is_cmp =
        op == BO::kEquals || op == BO::kNotEquals || op == BO::kLessThan ||
        op == BO::kLessThanEquals || op == BO::kGreaterThan ||
        op == BO::kGreaterThanEquals || op == BO::kIsDistinctFrom ||
        op == BO::kIsNotDistinctFrom;
    if (is_cmp) {
      auto is_known_non_varchar = [&](const Expr& side) {
        if (!side) {
          return false;
        }
        if (side->Type() == TT::kConstantValue) {
          const Value& v = side->AsConstantValue().GetValue();
          return !v.IsNull() && v.type != ValueType::kVarChar;
        }
        if (side->Type() == TT::kColumnValue && ctx_memo != nullptr) {
          const Col& sc = side->AsColumnValue().GetColumnName();
          if (!sc.schema.empty()) {
            if (const auto it = ctx_memo->GetTableSchemas().find(sc.schema);
                it != ctx_memo->GetTableSchemas().end()) {
              if (const Column* m = rd::LookupSchemaCol(it->second, sc.name)) {
                return m->Type() != ValueType::kVarChar;
              }
            }
          }
        }
        return false;
      };
      auto is_col_cmp_non_varchar = [&](const Expr& a, const Expr& b_side) {
        return a && a->Type() == TT::kColumnValue &&
               SameColCi(a->AsColumnValue().GetColumnName(), col) &&
               is_known_non_varchar(b_side);
      };
      if (is_col_cmp_non_varchar(b.Left(), b.Right()) ||
          is_col_cmp_non_varchar(b.Right(), b.Left())) {
        return false;
      }
      const auto lc = ExprOperandCollation(b.Left(), ctx_memo);
      const auto rc = ExprOperandCollation(b.Right(), ctx_memo);
      const bool ci_cmp = lc.has_value() && rc.has_value() &&
                          (*lc == Collation::kCaseInsensitive ||
                           *rc == Collation::kCaseInsensitive) &&
                          *lc != Collation::kBinary &&
                          *rc != Collation::kBinary;
      if (ci_cmp) {
        return ExprObservesCaseOfCol(b.Left(), col, ctx_memo, true) ||
               ExprObservesCaseOfCol(b.Right(), col, ctx_memo, true);
      }
    }
  }
  if (e->Type() == TT::kUnaryExp) {
    const auto& u = e->AsUnaryExpression();
    if (u.Op() == UO::kIsNull || u.Op() == UO::kIsNotNull) {
      return ExprObservesCaseOfCol(u.Child(), col, ctx_memo, true);
    }
  }
  if (e->Type() == TT::kLambdaExp) {
    return true;
  }
  for (const Expr& ch : ExpressionChildren(e)) {
    if (ExprObservesCaseOfCol(ch, col, ctx_memo, false)) {
      return true;
    }
  }
  return false;
}

bool NodeObservesCaseOfCol(
    const LogicalNode& node,  // NOLINT(misc-no-recursion)
    const Col& col, const cascades::Memo* ctx_memo) {
  if (ExprObservesCaseOfCol(node.scan_filter, col, ctx_memo)) {
    return true;
  }
  const LE& e = node.expr;
  if ((e.predicate && ExprObservesCaseOfCol(*e.predicate, col, ctx_memo)) ||
      (e.demand_guard &&
       ExprObservesCaseOfCol(*e.demand_guard, col, ctx_memo))) {
    return true;
  }
  for (const NamedExpression& ne : e.target_list) {
    if (ExprObservesCaseOfCol(ne.expression, col, ctx_memo)) {
      return true;
    }
  }
  for (const Expr& g : e.grouping_sets) {
    if (ExprObservesCaseOfCol(g, col, ctx_memo)) {
      return true;
    }
  }
  for (const Expr& p : e.partition_by) {
    if (ExprObservesCaseOfCol(p, col, ctx_memo)) {
      return true;
    }
  }
  return rg::any_of(node.kids, [&](const NodePtr& k) {
    return k && NodeObservesCaseOfCol(*k, col, ctx_memo);
  });
}

bool CorrEqGroupingCollationSafe(const CorrEq& eq,
                                 const cascades::Memo* ctx_memo) {
  if (!eq.both_cols) {
    return false;
  }
  const Collation outer_expr_coll =
      ExprOperandCollation(eq.outer_expr, ctx_memo)
          .value_or(CollationOfExpression(eq.outer_expr));
  const Collation inner_expr_coll =
      ExprOperandCollation(eq.inner_expr, ctx_memo)
          .value_or(CollationOfExpression(eq.inner_expr));
  if (outer_expr_coll != inner_expr_coll) {
    return false;
  }
  if (ctx_memo == nullptr) {
    return CollationOfExpression(eq.outer_expr) == Collation::kNone &&
           CollationOfExpression(eq.inner_expr) == Collation::kNone;
  }
  const auto& schemas = ctx_memo->GetTableSchemas();
  const auto iit = schemas.find(eq.inner_col.schema);
  const auto oit = schemas.find(eq.outer_col.schema);
  if (iit == schemas.end() || oit == schemas.end()) {
    return false;
  }
  const Column* imeta = rd::LookupSchemaCol(iit->second, eq.inner_col.name);
  const Column* ometa = rd::LookupSchemaCol(oit->second, eq.outer_col.name);
  if (imeta == nullptr || ometa == nullptr) {
    return false;
  }
  return imeta->Type() == ometa->Type() &&
         imeta->IsUnsigned() == ometa->IsUnsigned() &&
         imeta->IsBool() == ometa->IsBool() &&
         imeta->GetCollation() == ometa->GetCollation();
}

bool HasBareInnerOuterNameCollision(const LogicalNode& outer,
                                    const LogicalNode& inner,
                                    const cascades::Memo* ctx_memo) {
  const std::vector<Col> outer_cols = CollectNodeOutputCols(outer, ctx_memo);
  const std::vector<Col> inner_cols = CollectNodeOutputCols(inner, ctx_memo);
  if (outer_cols.empty() || inner_cols.empty()) {
    return ctx_memo != nullptr;
  }
  StrSet outer_names;
  for (const Col& oc : outer_cols) {
    outer_names.insert(AsciiToLower(oc.name));
  }
  return rg::any_of(inner_cols, [&](const Col& ic) {
    return ic.schema.empty() && outer_names.contains(AsciiToLower(ic.name));
  });
}

// Verifies that a FLOAT64/DOUBLE outer column is not observed with
// zero-sign-sensitive semantics inside `inner`, because `D = Distinct(A)`
// folds -0.0 and +0.0 into a single representative.
bool ExprObservesFloatZeroSignOfCol(const Expr& e,  // NOLINT(misc-no-recursion)
                                    const Col& col,
                                    bool in_sign_insensitive_cmp = false) {
  if (!e) {
    return false;
  }
  if (e->Type() == TT::kColumnValue) {
    return SameColCi(e->AsColumnValue().GetColumnName(), col) &&
           !in_sign_insensitive_cmp;
  }
  if (e->Type() == TT::kBinaryExp) {
    const BO op = e->AsBinaryExpression().Op();
    const bool is_cmp =
        op == BO::kEquals || op == BO::kNotEquals || op == BO::kLessThan ||
        op == BO::kLessThanEquals || op == BO::kGreaterThan ||
        op == BO::kGreaterThanEquals || op == BO::kIsDistinctFrom ||
        op == BO::kIsNotDistinctFrom;
    if (is_cmp) {
      const auto& b = e->AsBinaryExpression();
      return ExprObservesFloatZeroSignOfCol(b.Left(), col, true) ||
             ExprObservesFloatZeroSignOfCol(b.Right(), col, true);
    }
  }
  if (e->Type() == TT::kUnaryExp) {
    const auto& u = e->AsUnaryExpression();
    if (u.Op() == UO::kIsNull || u.Op() == UO::kIsNotNull) {
      return ExprObservesFloatZeroSignOfCol(u.Child(), col, true);
    }
  }
  if (e->Type() == TT::kLambdaExp) {
    return true;
  }
  for (const Expr& ch : ExpressionChildren(e)) {
    if (ExprObservesFloatZeroSignOfCol(ch, col, false)) {
      return true;
    }
  }
  return false;
}

bool NodeObservesFloatZeroSignOfCol(
    const LogicalNode& node,  // NOLINT(misc-no-recursion)
    const Col& col) {
  if (ExprObservesFloatZeroSignOfCol(node.scan_filter, col)) {
    return true;
  }
  const LE& e = node.expr;
  if ((e.predicate && ExprObservesFloatZeroSignOfCol(*e.predicate, col)) ||
      (e.demand_guard &&
       ExprObservesFloatZeroSignOfCol(*e.demand_guard, col))) {
    return true;
  }
  for (const NamedExpression& ne : e.target_list) {
    if (ExprObservesFloatZeroSignOfCol(ne.expression, col)) {
      return true;
    }
  }
  for (const Expr& g : e.grouping_sets) {
    if (ExprObservesFloatZeroSignOfCol(g, col)) {
      return true;
    }
  }
  for (const Expr& p : e.partition_by) {
    if (ExprObservesFloatZeroSignOfCol(p, col)) {
      return true;
    }
  }
  return rg::any_of(node.kids, [&](const NodePtr& k) {
    return k && NodeObservesFloatZeroSignOfCol(*k, col);
  });
}

bool DomainColsCollationSafe(const std::vector<Col>& corr_cols,
                             const LogicalNode& inner,
                             const cascades::Memo* ctx_memo) {
  auto col_unknown_safe = [&](const Col& c) {
    return !NodeObservesCaseOfCol(inner, c, ctx_memo) &&
           !NodeObservesFloatZeroSignOfCol(inner, c);
  };
  if (ctx_memo == nullptr) {
    return rg::all_of(corr_cols, col_unknown_safe);
  }
  const auto& schemas = ctx_memo->GetTableSchemas();
  for (const Col& c : corr_cols) {
    if (c.schema.empty()) {
      if (!col_unknown_safe(c)) {
        return false;
      }
      continue;
    }
    const auto it = schemas.find(c.schema);
    if (it == schemas.end()) {
      if (!col_unknown_safe(c)) {
        return false;
      }
      continue;
    }
    const Column* meta = rd::LookupSchemaCol(it->second, c.name);
    if (meta == nullptr) {
      if (!col_unknown_safe(c)) {
        return false;
      }
      continue;
    }
    if (meta->Type() == ValueType::kVarChar &&
        meta->GetCollation() ==
            static_cast<uint8_t>(Collation::kCaseInsensitive) &&
        NodeObservesCaseOfCol(inner, c, ctx_memo)) {
      return false;
    }
    if (meta->Type() == ValueType::kDouble &&
        NodeObservesFloatZeroSignOfCol(inner, c)) {
      return false;
    }
  }
  return true;
}

// ============================================================================
// Case 1: D-free fast paths (Selection, Projection(Selection), Agg, Limit/TopN)
// ============================================================================

bool TryDecorrelateSelection(NodePtr& node, JoinKind kind,
                             const cascades::Memo* ctx_memo,
                             const DecorrelateOptions& options,
                             const StrSet& outer_bare_synth) {
  if (kind == JoinKind::kNullAwareAnti ||
      (options.mark_null_aware && kind == JoinKind::kMark)) {
    return false;
  }
  const StrSet outer_set(node->kids[0]->relations.begin(),
                         node->kids[0]->relations.end());
  NodePtr& inner = node->kids[1];
  if (inner->expr.operation != LO::kSelection || inner->kids.size() != 1 ||
      !rd::HasPred(inner->expr) || inner->sample_barrier ||
      SubtreeHasVolatileOrSample(*inner)) {
    return false;
  }
  if (NodeRefsScope(*inner->kids[0], outer_set, outer_bare_synth)) {
    return false;
  }
  const StrSet inner_set(inner->kids[0]->relations.begin(),
                         inner->kids[0]->relations.end());
  Exprs corr_conjs;
  Exprs local_conjs;
  SplitCorrelationConjuncts(*inner->expr.predicate, outer_set, outer_bare_synth,
                            inner_set, &corr_conjs, &local_conjs);
  if (corr_conjs.empty() || !AllSafeForPushdown(ctx_memo, corr_conjs) ||
      !AllSafeForPushdown(ctx_memo, local_conjs)) {
    return false;
  }
  const bool exposes_rhs = kind == JoinKind::kInner ||
                           kind == JoinKind::kLeftOuter ||
                           kind == JoinKind::kSingle;
  if (exposes_rhs && HasBareInnerOuterNameCollision(
                         *node->kids[0], *inner->kids[0], ctx_memo)) {
    return false;
  }
  const bool wrap_is_true =
      (options.mark_null_aware && kind == JoinKind::kMark) ||
      kind == JoinKind::kNullAwareAnti;
  if (options.demand_guard) {
    if (kind == JoinKind::kInner || kind == JoinKind::kAnti ||
        kind == JoinKind::kNullAwareAnti ||
        !CanCloneForMagicDomain(*node->kids[0]) ||
        !DemandGuardSafeToDuplicate(ctx_memo, options.demand_guard)) {
      return false;
    }
    std::vector<CorrEq> eqs;
    for (const Expr& cc : corr_conjs) {
      if (auto eq = ExtractCorrEq(cc, outer_set, outer_bare_synth, inner_set)) {
        eqs.push_back(std::move(*eq));
      } else {
        return false;
      }
    }
    NodePtr e_local = std::move(inner->kids[0]);
    if (!local_conjs.empty()) {
      e_local =
          MakeUnaryLogicalNode(LE{.operation = LO::kSelection,
                                  .predicate = CombineConjuncts(local_conjs)},
                               std::move(e_local), "decorr_local");
    }
    MagicDomain dom =
        BuildMagicDomain(*node->kids[0], eqs, options.demand_guard, ctx_memo);
    Exprs dom_preds;
    for (size_t i = 0; i < eqs.size(); ++i) {
      dom_preds.push_back(BinaryExpressionExp(
          eqs[i].inner_expr, BO::kEquals, ColumnValueExp(dom.domain_cols[i])));
    }
    StrVec semi_rels = rd::UnionRels(e_local->relations, dom.node->relations);
    std::vector<NodePtr> semi_kids;
    semi_kids.push_back(std::move(e_local));
    semi_kids.push_back(std::move(dom.node));
    NodePtr guarded_inner = MakeLogicalNode(
        LE{.operation = LO::kSemiJoin,
           .predicate = CombineConjuncts(dom_preds)},
        std::move(semi_kids), std::move(semi_rels), "magic_semi");
    Expr combined = CombinePreds(
        CombinePreds(wrap_is_true ? WrapIsTrue(options.demand_guard)
                                  : options.demand_guard,
                     WrapCorrList(corr_conjs, wrap_is_true)),
        node->expr.predicate.value_or(nullptr));
    auto [op, jt] = EncodeJoinOp(kind, combined != nullptr);
    LE jle{.operation = op,
           .predicate = combined,
           .join_type = jt,
           .mark_column = node->expr.mark_column,
           .mark_null_aware = options.mark_null_aware};
    StrVec join_rels =
        rd::UnionRels(node->kids[0]->relations, guarded_inner->relations);
    std::vector<NodePtr> jkids;
    jkids.push_back(std::move(node->kids[0]));
    jkids.push_back(std::move(guarded_inner));
    node = MakeLogicalNode(std::move(jle), std::move(jkids),
                           std::move(join_rels), "decorr_guarded_sel");
    return true;
  }
  NodePtr new_inner = std::move(inner->kids[0]);
  if (!local_conjs.empty()) {
    new_inner =
        MakeUnaryLogicalNode(LE{.operation = LO::kSelection,
                                .predicate = CombineConjuncts(local_conjs)},
                             std::move(new_inner), "decorr_local");
  }
  const Expr combined = CombinePreds(WrapCorrList(corr_conjs, wrap_is_true),
                                     node->expr.predicate.value_or(nullptr));
  auto [op, jt] = EncodeJoinOp(kind, combined != nullptr);
  node->expr.operation = op;
  node->expr.join_type = jt;
  node->expr.predicate = combined;
  node->expr.demand_guard.reset();
  node->expr.mark_null_aware = options.mark_null_aware;
  node->expr.correlated_columns.clear();
  node->kids[1] = std::move(new_inner);
  node->is_base_group = false;
  return true;
}

bool TryDecorrelateProjectionOverSelection(NodePtr& node, JoinKind kind,
                                           const cascades::Memo* ctx_memo,
                                           const DecorrelateOptions& options,
                                           const StrSet& outer_bare_synth) {
  if (options.demand_guard || kind == JoinKind::kNullAwareAnti ||
      (options.mark_null_aware && kind == JoinKind::kMark)) {
    return false;
  }
  const StrSet outer_set(node->kids[0]->relations.begin(),
                         node->kids[0]->relations.end());
  NodePtr& inner = node->kids[1];
  if (inner->expr.operation != LO::kProjection || inner->kids.size() != 1 ||
      SubtreeHasVolatileOrSample(*inner) ||
      TargetsTouchScope(inner->expr.target_list, outer_set, outer_bare_synth)) {
    return false;
  }
  NodePtr& sel = inner->kids[0];
  if (!sel || sel->expr.operation != LO::kSelection || sel->kids.size() != 1 ||
      !rd::HasPred(sel->expr) || sel->sample_barrier ||
      NodeRefsScope(*sel->kids[0], outer_set, outer_bare_synth)) {
    return false;
  }
  const StrSet inner_set(sel->kids[0]->relations.begin(),
                         sel->kids[0]->relations.end());
  Exprs corr_conjs;
  Exprs local_conjs;
  SplitCorrelationConjuncts(*sel->expr.predicate, outer_set, outer_bare_synth,
                            inner_set, &corr_conjs, &local_conjs);
  if (corr_conjs.empty() || !AllSafeForPushdown(ctx_memo, corr_conjs) ||
      !AllSafeForPushdown(ctx_memo, local_conjs)) {
    return false;
  }
  Exprs target_exprs;
  target_exprs.reserve(inner->expr.target_list.size());
  for (const NamedExpression& ne : inner->expr.target_list) {
    if (ne.expression) {
      target_exprs.push_back(ne.expression);
    }
  }
  if (!AllSafeForPushdown(ctx_memo, target_exprs)) {
    return false;
  }
  StrSet projected_cols;
  for (const NamedExpression& ne : inner->expr.target_list) {
    if (ne.expression && ne.expression->Type() == TT::kColumnValue) {
      const Col c = ne.expression->AsColumnValue().GetColumnName();
      if (ne.name.empty() || IdentifierEquals(ne.name, c.name)) {
        projected_cols.insert(c.ToString());
      }
    }
  }
  const bool exposes_rhs = kind == JoinKind::kInner ||
                           kind == JoinKind::kLeftOuter ||
                           kind == JoinKind::kSingle;
  std::vector<Col> missing_inner_corr;
  for (const Expr& cc : corr_conjs) {
    for (const Col& c : cc->TouchedColumns()) {
      if (inner_set.contains(c.schema) &&
          !projected_cols.contains(c.ToString())) {
        projected_cols.insert(c.ToString());
        missing_inner_corr.push_back(c);
      }
    }
  }
  if (!missing_inner_corr.empty() && kind != JoinKind::kSemi &&
      kind != JoinKind::kAnti && kind != JoinKind::kNullAwareAnti &&
      kind != JoinKind::kMark && !exposes_rhs) {
    return false;
  }
  if (exposes_rhs &&
      HasBareInnerOuterNameCollision(*node->kids[0], *inner, ctx_memo)) {
    return false;
  }
  std::vector<Col> orig_outer_cols;
  std::vector<Col> orig_inner_cols;
  if (!missing_inner_corr.empty() && exposes_rhs) {
    orig_outer_cols = CollectNodeOutputCols(*node->kids[0], ctx_memo);
    orig_inner_cols = CollectNodeOutputCols(*inner, ctx_memo);
    if (orig_outer_cols.empty() || orig_inner_cols.empty()) {
      return false;
    }
  }
  std::vector<Col> hidden_src;
  std::vector<Col> hidden_dst;
  if (!missing_inner_corr.empty()) {
    // Drop any cached output schema before appending correlation keys so
    // downstream inference reflects the expanded target list.
    if (inner->expr.output_schema.ColumnCount() > 0) {
      inner->expr.output_schema = Schema{};
    }
    if (exposes_rhs) {
      hidden_src.reserve(missing_inner_corr.size());
      hidden_dst.reserve(missing_inner_corr.size());
      for (const Col& c : missing_inner_corr) {
        const Str hidden_name = NextMagicTag("__corr_key_");
        inner->expr.target_list.emplace_back(hidden_name, ColumnValueExp(c));
        hidden_src.push_back(c);
        hidden_dst.emplace_back("", hidden_name);
      }
      for (Expr& cc : corr_conjs) {
        cc = SubstituteExprCols(cc, hidden_src, hidden_dst);
      }
    } else {
      for (const Col& c : missing_inner_corr) {
        inner->expr.target_list.emplace_back(c.name, ColumnValueExp(c));
      }
    }
  }
  NodePtr base = std::move(sel->kids[0]);
  if (!local_conjs.empty()) {
    base = MakeUnaryLogicalNode(LE{.operation = LO::kSelection,
                                   .predicate = CombineConjuncts(local_conjs)},
                                std::move(base), "decorr_local");
  }
  inner->kids[0] = std::move(base);
  inner->is_base_group = false;
  const bool wrap_is_true =
      (options.mark_null_aware && kind == JoinKind::kMark) ||
      kind == JoinKind::kNullAwareAnti;
  const Expr combined = CombinePreds(WrapCorrList(corr_conjs, wrap_is_true),
                                     node->expr.predicate.value_or(nullptr));
  auto [op, jt] = EncodeJoinOp(kind, combined != nullptr);
  node->expr.operation = op;
  node->expr.join_type = jt;
  node->expr.predicate = combined;
  node->expr.demand_guard.reset();
  node->expr.mark_null_aware = options.mark_null_aware;
  node->expr.correlated_columns.clear();
  node->is_base_group = false;
  if (!hidden_src.empty()) {
    std::vector<NamedExpression> strip_targets;
    strip_targets.reserve(orig_outer_cols.size() + orig_inner_cols.size());
    for (const Col& oc : orig_outer_cols) {
      strip_targets.push_back(PassThroughTarget(oc));
    }
    for (const Col& ic : orig_inner_cols) {
      strip_targets.push_back(PassThroughTarget(ic));
    }
    node = MakeUnaryLogicalNode(LE{.operation = LO::kProjection,
                                   .target_list = std::move(strip_targets)},
                                std::move(node), "dproj_strip_corr");
  }
  return true;
}

bool TryDecorrelateAggregation(NodePtr& node, JoinKind kind,
                               const cascades::Memo* ctx_memo,
                               const DecorrelateOptions& options,
                               const StrSet& outer_bare_synth) {
  if (kind != JoinKind::kInner && kind != JoinKind::kLeftOuter &&
      kind != JoinKind::kSingle && kind != JoinKind::kSemi &&
      kind != JoinKind::kAnti) {
    return false;
  }
  const StrSet outer_set(node->kids[0]->relations.begin(),
                         node->kids[0]->relations.end());
  NodePtr& inner = node->kids[1];
  const LogicalNode* outer_proj = nullptr;
  std::vector<NamedExpression> outer_proj_targets;
  Expr having_pred;
  LogicalNode* agg = inner.get();
  if (inner->expr.operation == LO::kProjection && inner->kids.size() == 1 &&
      inner->kids[0] && !inner->sample_barrier &&
      !inner->expr.target_list.empty() &&
      (kind == JoinKind::kLeftOuter || kind == JoinKind::kSingle) &&
      options.demand_guard == nullptr && !rd::HasPred(node->expr) &&
      !TargetsTouchScope(inner->expr.target_list, outer_set,
                         outer_bare_synth)) {
    const bool proj_ok =
        rg::all_of(inner->expr.target_list, [](const NamedExpression& ne) {
          return !ne.name.empty() && ne.expression &&
                 !ExprHasVolatile(ne.expression) &&
                 !ExprHasQueryOrParam(ne.expression);
        });
    if (proj_ok) {
      outer_proj = inner.get();
      outer_proj_targets = inner->expr.target_list;
      agg = inner->kids[0].get();
    }
  } else if (inner->expr.operation == LO::kSelection &&
             inner->kids.size() == 1 && rd::HasPred(inner->expr) &&
             !inner->sample_barrier) {
    having_pred = *inner->expr.predicate;
    if (ExprTouchesScope(having_pred, outer_set, outer_bare_synth)) {
      return false;
    }
    agg = inner->kids[0].get();
  }
  if (outer_proj != nullptr &&
      (!agg || agg->expr.operation != LO::kAggregation ||
       !agg->expr.grouping_sets.empty() || !agg->expr.partition_by.empty())) {
    return false;
  }
  if (!agg || agg->expr.operation != LO::kAggregation ||
      agg->kids.size() != 1 || agg->sample_barrier ||
      agg->expr.target_list.empty() ||
      TargetsTouchScope(agg->expr.target_list, outer_set, outer_bare_synth) ||
      rg::any_of(agg->expr.grouping_sets,
                 [&](const Expr& g) {
                   return ExprTouchesScope(g, outer_set, outer_bare_synth);
                 }) ||
      rg::any_of(agg->expr.partition_by, [&](const Expr& p) {
        return ExprTouchesScope(p, outer_set, outer_bare_synth);
      })) {
    return false;
  }
  NodePtr& sel_or_base = agg->kids[0];
  if (!sel_or_base || sel_or_base->expr.operation != LO::kSelection ||
      sel_or_base->kids.size() != 1 || !rd::HasPred(sel_or_base->expr) ||
      sel_or_base->sample_barrier ||
      NodeRefsScope(*sel_or_base->kids[0], outer_set, outer_bare_synth)) {
    return false;
  }
  const StrSet inner_set(sel_or_base->kids[0]->relations.begin(),
                         sel_or_base->kids[0]->relations.end());
  Exprs corr_conjs;
  Exprs local_conjs;
  SplitCorrelationConjuncts(*sel_or_base->expr.predicate, outer_set,
                            outer_bare_synth, inner_set, &corr_conjs,
                            &local_conjs);
  if (corr_conjs.empty() || !AllSafeForPushdown(ctx_memo, corr_conjs) ||
      !AllSafeForPushdown(ctx_memo, local_conjs)) {
    return false;
  }
  std::vector<CorrEq> eqs;
  eqs.reserve(corr_conjs.size());
  for (const Expr& cc : corr_conjs) {
    auto eq = ExtractCorrEq(cc, outer_set, outer_bare_synth, inner_set);
    if (!eq.has_value() || !CorrEqGroupingCollationSafe(*eq, ctx_memo)) {
      return false;
    }
    eqs.push_back(std::move(*eq));
  }
  const bool use_part =
      agg->expr.grouping_sets.empty() && !agg->expr.partition_by.empty();
  const bool is_global =
      agg->expr.grouping_sets.empty() && agg->expr.partition_by.empty();
  if (is_global && kind != JoinKind::kLeftOuter && kind != JoinKind::kSingle) {
    return false;
  }
  // When a global agg Apply carries an Apply predicate (without HAVING), D2's
  // post-LEFT-JOIN COALESCE/CASE wrapper would overwrite NULL-padded rows
  // rejected by the Apply predicate and miss empty-group matches on the Apply
  // predicate. Hand off to TryPushDependentJoin so empty-group wrapping runs
  // beneath the outer rejoin.
  if (is_global && having_pred == nullptr && rd::HasPred(node->expr)) {
    return false;
  }
  if (options.demand_guard &&
      (kind == JoinKind::kInner || kind == JoinKind::kAnti)) {
    return false;
  }

  // Validate global agg empty-group behavior upfront (before mutating tree).
  const std::vector<NamedExpression> orig_aggs = agg->expr.target_list;
  const Str present_col = NextMagicTag("__corr_present_");
  bool need_empty_wrap = false;
  bool need_present_col = false;
  if (is_global) {
    for (const NamedExpression& a : orig_aggs) {
      if (a.name.empty()) {
        return false;
      }
      if (IsZeroOnEmptyDirectAgg(a)) {
        need_empty_wrap = true;
      } else if (!IsNullOnEmptyDirectAgg(a)) {
        const auto ev = ComputeEmptyGroupValue(a.expression);
        if (!ev.has_value()) {
          return false;
        }
        if (!ev->IsNull()) {
          need_empty_wrap = true;
          need_present_col = true;
        }
      }
    }
  }

  const bool need_magic_for_having = is_global && having_pred != nullptr;
  const bool need_magic_for_guard = options.demand_guard != nullptr;
  const bool inner_vol =
      options.inner_volatile || SubtreeHasVolatileOrSample(*inner);
  double dom_rows = options.domain_rows_hint;
  double outer_scan_rows = options.domain_rows_hint;
  double in_rows = options.inner_rows_hint;
  double in_cost = options.inner_cost_hint;
  double in_ndv = options.inner_ndv_hint;
  if (dom_rows <= 0.0 && in_rows <= 0.0 && in_cost <= 0.0 &&
      ctx_memo != nullptr) {
    const auto o_est = EstimateSubtreeRows(*node->kids[0], ctx_memo);
    const auto i_est = EstimateSubtreeRows(*sel_or_base->kids[0], ctx_memo);
    if (o_est.has_value() && i_est.has_value()) {
      dom_rows = *o_est;
      outer_scan_rows = *o_est;
      in_rows = *i_est;
      // Aggregation work over the inner rows: the part a magic semi-join
      // shrinks (the inner scan itself is paid either way).
      in_cost = in_rows * cost_model::kDefaultWeights.hash_build_row;
    }
  }
  if (options.domain_rows_hint <= 0.0 && dom_rows > 0.0 &&
      ctx_memo != nullptr && !eqs.empty()) {
    double outer_key_ndv = 1.0;
    bool all_outer_ndv = true;
    StrSet seen_outer_cols;
    for (const CorrEq& eq : eqs) {
      if (!eq.both_cols) {
        all_outer_ndv = false;
        break;
      }
      const Str key = AsciiToLower(eq.outer_col.schema) + "." +
                      AsciiToLower(eq.outer_col.name);
      if (!seen_outer_cols.insert(key).second) {
        continue;
      }
      const auto ndv =
          ctx_memo->TryColumnNdv(eq.outer_col.schema, eq.outer_col.name);
      if (!ndv.has_value() || !std::isfinite(*ndv) || *ndv <= 0.0) {
        all_outer_ndv = false;
        break;
      }
      outer_key_ndv = std::min(1e12, outer_key_ndv * std::max(1.0, *ndv));
    }
    if (all_outer_ndv) {
      dom_rows = std::min(dom_rows, outer_key_ndv);
    }
  }
  if (in_ndv <= 0.0 && in_rows > 0.0 && ctx_memo != nullptr) {
    double in_col_ndv = 1.0;
    bool all_in_col_ndv = !eqs.empty();
    StrSet seen_inner_cols;
    for (const CorrEq& eq : eqs) {
      const Str key = AsciiToLower(eq.inner_col.schema) + "." +
                      AsciiToLower(eq.inner_col.name);
      if (!seen_inner_cols.insert(key).second) {
        continue;
      }
      const auto ndv =
          ctx_memo->TryColumnNdv(eq.inner_col.schema, eq.inner_col.name);
      if (!ndv.has_value() || !std::isfinite(*ndv) || *ndv <= 0.0) {
        all_in_col_ndv = false;
        break;
      }
      in_col_ndv = std::min(1e12, in_col_ndv * std::max(1.0, *ndv));
    }
    if (all_in_col_ndv) {
      in_ndv = std::min(in_rows, in_col_ndv);
    } else {
      StrSet eq_inner_rels;
      for (const CorrEq& eq : eqs) {
        if (eq.inner_expr) {
          for (const Col& c : eq.inner_expr->TouchedColumns()) {
            if (!c.schema.empty()) {
              eq_inner_rels.insert(c.schema);
            }
          }
        }
      }
      if (!eq_inner_rels.empty()) {
        double key_rel_rows = 1.0;
        bool all_known = true;
        for (const Str& r : eq_inner_rels) {
          const auto rr = ctx_memo->TryRelationRows(r);
          if (!rr.has_value() || !std::isfinite(*rr) || *rr <= 0.0) {
            all_known = false;
            break;
          }
          key_rel_rows = std::min(1e12, key_rel_rows * std::max(1.0, *rr));
        }
        if (all_known) {
          in_ndv = std::min(in_rows, key_rel_rows);
        }
      }
    }
  }
  const bool use_magic_cost =
      options.enable_cost_based_magic_sets &&
      ShouldUseMagicSetDomain(dom_rows, in_rows, in_cost, inner_vol, in_ndv,
                              outer_scan_rows);
  const bool can_magic =
      CanCloneForMagicDomain(*node->kids[0]) &&
      DemandGuardSafeToDuplicate(ctx_memo, options.demand_guard);
  const bool use_magic =
      (need_magic_for_having || need_magic_for_guard || use_magic_cost) &&
      can_magic;
  if ((need_magic_for_having || need_magic_for_guard) && !use_magic) {
    return false;
  }

  const bool exposes_rhs = kind == JoinKind::kInner ||
                           kind == JoinKind::kLeftOuter ||
                           kind == JoinKind::kSingle;
  if (!is_global && exposes_rhs &&
      HasBareInnerOuterNameCollision(*node->kids[0], *agg, ctx_memo)) {
    return false;
  }
  // Subcase D2 precondition check before mutating `node`.
  std::vector<Col> d2_outer_cols;
  if (is_global && !need_magic_for_having &&
      (need_empty_wrap || outer_proj != nullptr)) {
    d2_outer_cols = CollectNodeOutputCols(*node->kids[0], ctx_memo);
    if (d2_outer_cols.empty()) {
      return false;
    }
    StrSet agg_names;
    for (const NamedExpression& a : orig_aggs) {
      agg_names.insert(AsciiToLower(a.name));
    }
    if (outer_proj != nullptr) {
      for (const NamedExpression& p : outer_proj_targets) {
        agg_names.insert(AsciiToLower(p.name));
      }
    }
    if (rg::any_of(d2_outer_cols, [&](const Col& c) {
          return agg_names.contains(AsciiToLower(c.name));
        })) {
      return false;
    }
  }

  NodePtr e_local = std::move(sel_or_base->kids[0]);
  if (!local_conjs.empty()) {
    e_local =
        MakeUnaryLogicalNode(LE{.operation = LO::kSelection,
                                .predicate = CombineConjuncts(local_conjs)},
                             std::move(e_local), "decorr_local");
  }

  std::vector<Expr> new_groups =
      use_part ? agg->expr.partition_by : agg->expr.grouping_sets;
  for (const CorrEq& eq : eqs) {
    const Str id = rd::ExpressionIdentity(eq.inner_expr);
    const bool already = rg::any_of(new_groups, [&](const Expr& g) {
      return rd::ExpressionIdentity(g) == id;
    });
    if (!already) {
      new_groups.push_back(eq.inner_expr);
    }
  }
  std::vector<NamedExpression> agg_targets = orig_aggs;
  if (need_present_col) {
    agg_targets.emplace_back(
        present_col, AggregateExpressionExp(
                         AT::kCount, ConstantValueExp(Value(int64_t{1}))));
  }

  // Subcase D1: Global aggregation with HAVING — preserve empty correlation
  // groups via Magic Set domain D.
  if (need_magic_for_having) {
    MagicDomain dom =
        BuildMagicDomain(*node->kids[0], eqs, options.demand_guard, ctx_memo);
    NodePtr agg_node =
        MakeUnaryLogicalNode(LE{.operation = LO::kAggregation,
                                .target_list = std::move(agg_targets),
                                .grouping_sets = std::move(new_groups)},
                             std::move(e_local), "decorr_agg_having");
    Exprs d_to_agg_preds;
    Exprs outer_to_d_preds;
    d_to_agg_preds.reserve(eqs.size());
    outer_to_d_preds.reserve(eqs.size());
    for (size_t i = 0; i < eqs.size(); ++i) {
      const Expr dref = ColumnValueExp(dom.domain_cols[i]);
      d_to_agg_preds.push_back(
          BinaryExpressionExp(dref, BO::kEquals, eqs[i].inner_expr));
      outer_to_d_preds.push_back(
          BinaryExpressionExp(eqs[i].outer_expr, BO::kIsNotDistinctFrom, dref));
    }
    StrVec lj_rels = rd::UnionRels(dom.node->relations, agg_node->relations);
    std::vector<NodePtr> lj_kids;
    lj_kids.push_back(std::move(dom.node));
    lj_kids.push_back(std::move(agg_node));
    NodePtr lj = MakeLogicalNode(
        LE{.operation = LO::kOuterJoin,
           .predicate = CombineConjuncts(d_to_agg_preds),
           .join_type = 0},
        std::move(lj_kids), std::move(lj_rels), "decorr_empty_grp_lj");
    bool unused_present = false;
    auto guarded_outs = BuildGlobalAggGuardedOutputs(
        {}, orig_aggs, dom.domain_cols, present_col, &unused_present);
    if (!guarded_outs.has_value()) {
      return false;
    }
    NodePtr proj =
        MakeUnaryLogicalNode(LE{.operation = LO::kProjection,
                                .target_list = std::move(*guarded_outs)},
                             std::move(lj), "decorr_coalesce_cnt");
    NodePtr filtered = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = having_pred},
        std::move(proj), "decorr_having");
    const Expr final_pred = CombinePreds(
        CombinePreds(options.demand_guard, CombineConjuncts(outer_to_d_preds)),
        node->expr.predicate.value_or(nullptr));
    auto [op, jt] = EncodeJoinOp(
        kind == JoinKind::kSingle ? JoinKind::kLeftOuter : kind, true);
    StrVec root_rels =
        rd::UnionRels(node->kids[0]->relations, filtered->relations);
    std::vector<NodePtr> rkids;
    rkids.push_back(std::move(node->kids[0]));
    rkids.push_back(std::move(filtered));
    node = MakeLogicalNode(
        LE{.operation = op, .predicate = final_pred, .join_type = jt},
        std::move(rkids), std::move(root_rels), "decorr_having_magic");
    return true;
  }

  // Optional Magic Set semi-join domain injection before Aggregation (D2/D3).
  if (use_magic) {
    MagicDomain dom =
        BuildMagicDomain(*node->kids[0], eqs, options.demand_guard, ctx_memo);
    Exprs dom_preds;
    dom_preds.reserve(eqs.size());
    for (size_t i = 0; i < eqs.size(); ++i) {
      dom_preds.push_back(BinaryExpressionExp(
          eqs[i].inner_expr, BO::kEquals, ColumnValueExp(dom.domain_cols[i])));
    }
    StrVec semi_rels = rd::UnionRels(e_local->relations, dom.node->relations);
    std::vector<NodePtr> skids;
    skids.push_back(std::move(e_local));
    skids.push_back(std::move(dom.node));
    e_local =
        MakeLogicalNode(LE{.operation = LO::kSemiJoin,
                           .predicate = CombineConjuncts(dom_preds)},
                        std::move(skids), std::move(semi_rels), "magic_semi");
  }

  NodePtr agg_node =
      MakeUnaryLogicalNode(LE{.operation = LO::kAggregation,
                              .target_list = std::move(agg_targets),
                              .grouping_sets = std::move(new_groups)},
                           std::move(e_local), "decorr_agg");
  if (having_pred != nullptr) {
    agg_node = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = having_pred},
        std::move(agg_node), "decorr_having");
  }

  // Subcase D2: Global agg without HAVING (COUNT-bug & wrapped-expr safe).
  if (is_global) {
    const Expr jpred = CombinePreds(
        CombinePreds(options.demand_guard, CombineConjuncts(corr_conjs)),
        node->expr.predicate.value_or(nullptr));
    StrVec root_rels =
        rd::UnionRels(node->kids[0]->relations, agg_node->relations);
    std::vector<NodePtr> rkids;
    rkids.push_back(std::move(node->kids[0]));
    rkids.push_back(std::move(agg_node));
    NodePtr joined = MakeLogicalNode(
        LE{.operation = LO::kOuterJoin, .predicate = jpred, .join_type = 0},
        std::move(rkids), std::move(root_rels), "decorr_global_agg_lj");
    if (need_empty_wrap) {
      bool unused_present = false;
      auto guarded_outs = BuildGlobalAggGuardedOutputs(
          d2_outer_cols, orig_aggs, {}, present_col, &unused_present);
      if (!guarded_outs.has_value()) {
        return false;
      }
      joined = MakeUnaryLogicalNode(LE{.operation = LO::kProjection,
                                       .target_list = std::move(*guarded_outs)},
                                    std::move(joined), "decorr_coalesce_cnt");
    }
    if (outer_proj != nullptr) {
      std::vector<NamedExpression> wrapped;
      wrapped.reserve(d2_outer_cols.size() + outer_proj_targets.size());
      for (const Col& oc : d2_outer_cols) {
        wrapped.push_back(PassThroughTarget(oc));
      }
      for (NamedExpression& ne : outer_proj_targets) {
        wrapped.push_back(std::move(ne));
      }
      joined = MakeUnaryLogicalNode(
          LE{.operation = LO::kProjection, .target_list = std::move(wrapped)},
          std::move(joined), "decorr_agg_proj");
    }
    node = std::move(joined);
    return true;
  }

  // Subcase D3: Grouped agg (no empty-group issue).
  const Expr jpred = CombinePreds(
      CombinePreds(options.demand_guard, CombineConjuncts(corr_conjs)),
      node->expr.predicate.value_or(nullptr));
  auto [op, jt] = EncodeJoinOp(kind, jpred != nullptr);
  StrVec root_rels =
      rd::UnionRels(node->kids[0]->relations, agg_node->relations);
  std::vector<NodePtr> rkids;
  rkids.push_back(std::move(node->kids[0]));
  rkids.push_back(std::move(agg_node));
  node = MakeLogicalNode(
      LE{.operation = op, .predicate = jpred, .join_type = jt},
      std::move(rkids), std::move(root_rels), "decorr_grouped_agg");
  return true;
}

bool IsUnboundedZeroOffsetLimit(const LE& le) {
  return le.operation == LO::kLimit && !le.limit_count.has_value() &&
         le.limit_offset == 0 && !le.with_ties;
}

bool CanRewriteLimitViaRankingWindow(std::optional<size_t> limit_count,
                                     size_t limit_offset, bool with_ties,
                                     bool has_order) {
  constexpr size_t kMaxInt64 =
      static_cast<size_t>(std::numeric_limits<int64_t>::max());
  if (with_ties && (!has_order || limit_offset > 0)) {
    return false;
  }
  if (limit_count.has_value()) {
    return *limit_count > 0 && limit_offset <= kMaxInt64 &&
           *limit_count <= kMaxInt64 - limit_offset;
  }
  return !with_ties && limit_offset > 0 && limit_offset <= kMaxInt64;
}

NodePtr WrapWithRankingWindowLimit(NodePtr child, Exprs part_exprs,
                                   std::vector<WindowOrderTerm> order_terms,
                                   std::optional<size_t> limit_count,
                                   size_t limit_offset, bool with_ties,
                                   const char* win_tag,
                                   const char* filter_tag) {
  const std::optional<size_t> keep =
      limit_count.has_value()
          ? std::optional<size_t>(limit_offset + *limit_count)
          : std::nullopt;
  auto win_fn = std::make_shared<WindowFunctionCallExpression>();
  win_fn->function = with_ties ? "RANK" : "ROW_NUMBER";
  win_fn->partition_by = std::move(part_exprs);
  win_fn->order_by = std::move(order_terms);
  const Str rn_name = NextMagicTag("__corr_rn_");
  NodePtr win_node = MakeUnaryLogicalNode(
      LE{.operation = LO::kWindow,
         .target_list = {NamedExpression(rn_name, std::move(win_fn))},
         .ranking_limit = keep,
         .ranking_limit_slot =
             keep.has_value() ? std::optional<size_t>{0} : std::nullopt},
      std::move(child), win_tag);
  Expr rn_pred;
  if (keep.has_value()) {
    rn_pred = BinaryExpressionExp(
        ColumnValueExp(Col("", rn_name)), BO::kLessThanEquals,
        ConstantValueExp(Value(static_cast<int64_t>(*keep))));
  }
  if (limit_offset > 0) {
    Expr gt_pred = BinaryExpressionExp(
        ColumnValueExp(Col("", rn_name)), BO::kGreaterThan,
        ConstantValueExp(Value(static_cast<int64_t>(limit_offset))));
    rn_pred = rn_pred ? BinaryExpressionExp(std::move(rn_pred), BO::kAnd,
                                            std::move(gt_pred))
                      : std::move(gt_pred);
  }
  return MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = std::move(rn_pred)},
      std::move(win_node), filter_tag);
}

bool TryDecorrelateLimitOrTopN(NodePtr& node, JoinKind kind,
                               const cascades::Memo* ctx_memo,
                               const DecorrelateOptions& options,
                               const StrSet& outer_bare_synth) {
  if (kind == JoinKind::kNullAwareAnti ||
      (options.mark_null_aware && kind == JoinKind::kMark)) {
    return false;
  }
  const StrSet outer_set(node->kids[0]->relations.begin(),
                         node->kids[0]->relations.end());
  NodePtr& inner = node->kids[1];
  const LO lop = inner->expr.operation;
  if ((lop != LO::kLimit && lop != LO::kTopN) || inner->kids.size() != 1 ||
      inner->sample_barrier) {
    return false;
  }
  const std::optional<size_t> limit_count = inner->expr.limit_count;
  const size_t limit_offset = inner->expr.limit_offset;
  const bool with_ties = inner->expr.with_ties;
  if (options.demand_guard != nullptr || inner->expr.prior_limit_offset != 0) {
    return false;
  }
  // LIMIT 0 -> kEmpty when inner child is uncorrelated and cannot throw.
  // Correlated children fall through to TryPushDependentJoin so D is pushed
  // beneath kEmpty (keeping ImplEmpty's child self-contained and optimizable).
  if (limit_count.has_value() && *limit_count == 0) {
    const bool exposes_rhs = kind == JoinKind::kInner ||
                             kind == JoinKind::kLeftOuter ||
                             kind == JoinKind::kSingle;
    if (NodeRefsScope(*inner->kids[0], outer_set, outer_bare_synth) ||
        !SubtreeCannotThrow(*inner->kids[0], ctx_memo) ||
        (exposes_rhs && HasBareInnerOuterNameCollision(
                            *node->kids[0], *inner->kids[0], ctx_memo))) {
      return false;
    }
    NodePtr empty_inner = MakeUnaryLogicalNode(
        LE{.operation = LO::kEmpty}, std::move(inner->kids[0]), "decorr_empty");
    const Expr jpred = node->expr.predicate.value_or(nullptr);
    auto [op, jt] = EncodeJoinOp(kind, jpred != nullptr);
    node->expr.operation = op;
    node->expr.join_type = jt;
    node->expr.predicate = jpred;
    node->expr.demand_guard.reset();
    node->expr.mark_null_aware = options.mark_null_aware;
    node->expr.correlated_columns.clear();
    node->kids[1] = std::move(empty_inner);
    node->is_base_group = false;
    return true;
  }
  std::vector<WindowOrderTerm> order_terms;
  NodePtr* below = &inner->kids[0];
  if (lop == LO::kTopN) {
    for (size_t i = 0; i < inner->expr.target_list.size(); ++i) {
      if (ExprTouchesScope(inner->expr.target_list[i].expression, outer_set,
                           outer_bare_synth)) {
        return false;
      }
      order_terms.push_back(
          WindowOrderTerm{.expression = inner->expr.target_list[i].expression,
                          .ascending = i < inner->expr.sort_ascending.size()
                                           ? inner->expr.sort_ascending[i]
                                           : true,
                          .nulls_first = i < inner->expr.sort_nulls_first.size()
                                             ? inner->expr.sort_nulls_first[i]
                                             : std::nullopt});
    }
  } else if (*below && (*below)->expr.operation == LO::kSort &&
             (*below)->kids.size() == 1) {
    for (size_t i = 0; i < (*below)->expr.target_list.size(); ++i) {
      if (ExprTouchesScope((*below)->expr.target_list[i].expression, outer_set,
                           outer_bare_synth)) {
        return false;
      }
      order_terms.push_back(WindowOrderTerm{
          .expression = (*below)->expr.target_list[i].expression,
          .ascending = i < (*below)->expr.sort_ascending.size()
                           ? (*below)->expr.sort_ascending[i]
                           : true,
          .nulls_first = i < (*below)->expr.sort_nulls_first.size()
                             ? (*below)->expr.sort_nulls_first[i]
                             : std::nullopt});
    }
    below = &(*below)->kids[0];
  }
  if (!*below || (*below)->expr.operation != LO::kSelection ||
      (*below)->kids.size() != 1 || !rd::HasPred((*below)->expr) ||
      (*below)->sample_barrier ||
      NodeRefsScope(*(*below)->kids[0], outer_set, outer_bare_synth)) {
    return false;
  }
  const StrSet inner_set((*below)->kids[0]->relations.begin(),
                         (*below)->kids[0]->relations.end());
  Exprs corr_conjs;
  Exprs local_conjs;
  SplitCorrelationConjuncts(*(*below)->expr.predicate, outer_set,
                            outer_bare_synth, inner_set, &corr_conjs,
                            &local_conjs);
  if (corr_conjs.empty() || !AllSafeForPushdown(ctx_memo, corr_conjs) ||
      !AllSafeForPushdown(ctx_memo, local_conjs)) {
    return false;
  }

  Exprs order_exprs;
  order_exprs.reserve(order_terms.size());
  for (const WindowOrderTerm& wt : order_terms) {
    order_exprs.push_back(wt.expression);
  }
  if (!AllSafeForPushdown(ctx_memo, order_exprs) ||
      !SubtreeCannotThrow(*(*below)->kids[0], ctx_memo) ||
      SubtreeHasVolatileOrSample(*inner) || SubtreeHasQueryOrParam(*inner)) {
    return false;
  }
  if ((kind == JoinKind::kSemi || kind == JoinKind::kAnti) &&
      !rd::HasPred(node->expr) && limit_offset == 0 &&
      (lop == LO::kLimit ? (!limit_count.has_value() || *limit_count >= 1)
                         : (limit_count.has_value() && *limit_count >= 1))) {
    NodePtr base = std::move((*below)->kids[0]);
    if (!local_conjs.empty()) {
      base =
          MakeUnaryLogicalNode(LE{.operation = LO::kSelection,
                                  .predicate = CombineConjuncts(local_conjs)},
                               std::move(base), "decorr_local");
    }
    const Expr jpred = CombineConjuncts(corr_conjs);
    auto [op, jt] = EncodeJoinOp(kind, jpred != nullptr);
    node->expr.operation = op;
    node->expr.join_type = jt;
    node->expr.predicate = jpred;
    node->expr.demand_guard.reset();
    node->expr.correlated_columns.clear();
    node->kids[1] = std::move(base);
    node->is_base_group = false;
    return true;
  }

  // Finite LIMIT/OFFSET (+ WITH TIES via RANK when OFFSET == 0) or unbounded
  // OFFSET (> 0, without WITH TIES) -> per-group ranking window.
  // WITH TIES + OFFSET > 0 cannot be expressed with RANK() alone (e.g.
  // [1,1,2] LIMIT 1 OFFSET 1 WITH TIES has RANK [1,1,3]).
  if (!CanRewriteLimitViaRankingWindow(limit_count, limit_offset, with_ties,
                                       !order_terms.empty()) ||
      (rd::HasPred(node->expr) &&
       !ExprCannotThrow(ctx_memo, *node->expr.predicate))) {
    return false;
  }
  const bool exposes_rhs = kind == JoinKind::kInner ||
                           kind == JoinKind::kLeftOuter ||
                           kind == JoinKind::kSingle;
  if (exposes_rhs && HasBareInnerOuterNameCollision(
                         *node->kids[0], *(*below)->kids[0], ctx_memo)) {
    return false;
  }
  std::vector<CorrEq> eqs;
  Exprs part_exprs;
  eqs.reserve(corr_conjs.size());
  part_exprs.reserve(corr_conjs.size());
  for (const Expr& cc : corr_conjs) {
    auto eq = ExtractCorrEq(cc, outer_set, outer_bare_synth, inner_set);
    if (!eq.has_value() || !CorrEqGroupingCollationSafe(*eq, ctx_memo)) {
      return false;
    }
    part_exprs.push_back(eq->inner_expr);
    eqs.push_back(std::move(*eq));
  }
  NodePtr base = std::move((*below)->kids[0]);
  if (!local_conjs.empty()) {
    base = MakeUnaryLogicalNode(LE{.operation = LO::kSelection,
                                   .predicate = CombineConjuncts(local_conjs)},
                                std::move(base), "decorr_local");
  }
  NodePtr filtered = WrapWithRankingWindowLimit(
      std::move(base), std::move(part_exprs), std::move(order_terms),
      limit_count, limit_offset, with_ties, "decorr_limit_win",
      "decorr_limit_filter");
  const bool wrap_is_true =
      (options.mark_null_aware && kind == JoinKind::kMark) ||
      kind == JoinKind::kNullAwareAnti;
  const Expr jpred = CombinePreds(WrapCorrList(corr_conjs, wrap_is_true),
                                  node->expr.predicate.value_or(nullptr));
  auto [op, jt] = EncodeJoinOp(kind, jpred != nullptr);
  node->expr.operation = op;
  node->expr.join_type = jt;
  node->expr.predicate = jpred;
  node->expr.demand_guard.reset();
  node->expr.mark_null_aware = options.mark_null_aware;
  node->expr.correlated_columns.clear();
  node->kids[1] = std::move(filtered);
  node->is_base_group = false;
  return true;
}

// ============================================================================
// Case 2: General Neumann (2015 / 2024 / 2025) recursive PushDependentJoin
// ============================================================================

bool SameSimpleColumnType(const Column& a, const Column& b) {
  if (a.Type() != b.Type() || a.IsUnsigned() != b.IsUnsigned() ||
      a.IntegerBits() != b.IntegerBits() || a.IsBool() != b.IsBool() ||
      a.IsVector() != b.IsVector() || a.GetCollation() != b.GetCollation() ||
      a.GetDeclaredNumericKind() != b.GetDeclaredNumericKind() ||
      a.MaxLength() != b.MaxLength() ||
      a.NumericPrecision() != b.NumericPrecision() ||
      a.NumericScale() != b.NumericScale()) {
    return false;
  }
  switch (a.Type()) {
    case ValueType::kInt64:
    case ValueType::kDouble:
    case ValueType::kDate:
    case ValueType::kBytes:
    case ValueType::kTimestamp:
    case ValueType::kDatetime:
    case ValueType::kTime:
    case ValueType::kInterval:
    case ValueType::kVarChar:
      return true;
    default:
      return false;
  }
}

std::optional<Column> LookupNodeOutputColumn(
    const LogicalNode& node,  // NOLINT(misc-no-recursion)
    const Col& col, const cascades::Memo* ctx_memo, size_t depth = 0) {
  if (depth > kMaxUnnestDepth || col.name.empty()) {
    return std::nullopt;
  }
  const LE& e = node.expr;
  const LO op = e.operation;
  if (!col.schema.empty()) {
    if (ctx_memo != nullptr) {
      const auto& schemas = ctx_memo->GetTableSchemas();
      if (const auto it = schemas.find(col.schema); it != schemas.end()) {
        if (const Column* meta = rd::LookupSchemaCol(it->second, col.name)) {
          return *meta;
        }
      }
    }
    if ((op == LO::kScan || IsMaterializedCteConsumerLeaf(node)) &&
        node.relations.size() == 1 &&
        IdentifierEquals(node.relations[0], col.schema)) {
      if (e.output_schema.ColumnCount() > 0) {
        if (const Column* meta =
                rd::LookupSchemaCol(e.output_schema, col.name)) {
          return *meta;
        }
      }
      if (ctx_memo != nullptr && !e.table.empty()) {
        const auto& schemas = ctx_memo->GetTableSchemas();
        if (const auto it = schemas.find(e.table); it != schemas.end()) {
          if (const Column* meta = rd::LookupSchemaCol(it->second, col.name)) {
            return *meta;
          }
        }
      }
      return std::nullopt;
    }
    for (const NodePtr& k : node.kids) {
      if (!k || (op == LO::kCteAnchor && k.get() == node.kids[0].get())) {
        continue;
      }
      if (rg::any_of(k->relations, [&](const Str& r) {
            return IdentifierEquals(r, col.schema);
          })) {
        if (auto found = LookupNodeOutputColumn(*k, col, ctx_memo, depth + 1)) {
          return found;
        }
      }
    }
    return std::nullopt;
  }

  const auto lookup_target_list =
      [&](const std::vector<NamedExpression>& targets,
          const LogicalNode* child) -> std::optional<Column> {
    size_t match_idx = targets.size();
    size_t matches = 0;
    for (size_t i = 0; i < targets.size(); ++i) {
      const NamedExpression& ne = targets[i];
      const std::string_view out_name =
          !ne.name.empty()
              ? std::string_view(ne.name)
              : (rd::IsCol(ne.expression)
                     ? std::string_view(rd::ColOf(ne.expression).name)
                     : std::string_view{});
      if (!out_name.empty() && IdentifierEquals(out_name, col.name)) {
        match_idx = i;
        ++matches;
      }
    }
    if (matches != 1) {
      return std::nullopt;
    }
    if (e.output_schema.ColumnCount() == targets.size()) {
      return e.output_schema.GetColumn(match_idx);
    }
    const Expr& expr = targets[match_idx].expression;
    if (child != nullptr && rd::IsCol(expr)) {
      return LookupNodeOutputColumn(*child, rd::ColOf(expr), ctx_memo,
                                    depth + 1);
    }
    if (child != nullptr && expr && expr->Type() == TT::kFunctionCallExp &&
        IdentifierEquals("COALESCE",
                         expr->AsFunctionCallExpression().FuncName())) {
      const auto& args = expr->AsFunctionCallExpression().Args();
      if (args.empty()) {
        return std::nullopt;
      }
      std::optional<Column> first;
      for (const Expr& arg : args) {
        if (!rd::IsCol(arg)) {
          return std::nullopt;
        }
        auto cur =
            LookupNodeOutputColumn(*child, rd::ColOf(arg), ctx_memo, depth + 1);
        if (!cur.has_value()) {
          return std::nullopt;
        }
        if (!first.has_value()) {
          first = std::move(cur);
        } else if (!SameSimpleColumnType(*first, *cur)) {
          return std::nullopt;
        }
      }
      return first;
    }
    return std::nullopt;
  };

  if (op == LO::kProjection || op == LO::kAggregation ||
      (op == LO::kDistinct && !e.target_list.empty())) {
    const LogicalNode* child =
        (node.kids.size() == 1 && node.kids[0]) ? node.kids[0].get() : nullptr;
    return lookup_target_list(e.target_list, child);
  }
  if (op == LO::kWindow && node.kids.size() == 1 && node.kids[0]) {
    if (rg::any_of(e.target_list, [&](const NamedExpression& ne) {
          return !ne.name.empty() && IdentifierEquals(ne.name, col.name);
        })) {
      return std::nullopt;
    }
    return LookupNodeOutputColumn(*node.kids[0], col, ctx_memo, depth + 1);
  }
  if (rd::OneOf(op, LO::kSelection, LO::kSort, LO::kLimit, LO::kTopN,
                LO::kDistinct, LO::kSample, LO::kEmpty) &&
      node.kids.size() == 1 && node.kids[0]) {
    return LookupNodeOutputColumn(*node.kids[0], col, ctx_memo, depth + 1);
  }
  if (op == LO::kCteAnchor && node.kids.size() == 2 && node.kids[1]) {
    return LookupNodeOutputColumn(*node.kids[1], col, ctx_memo, depth + 1);
  }
  if (rd::IsSetOp(op)) {
    // Set-op branches match positionally and may widen types/collations, so
    // prefer a uniquely matching entry in `output_schema` and fail closed on
    // multi-branch set ops without one rather than trusting branch 0 alone.
    if (e.output_schema.ColumnCount() > 0) {
      size_t match_idx = e.output_schema.ColumnCount();
      size_t matches = 0;
      for (size_t i = 0; i < e.output_schema.ColumnCount(); ++i) {
        if (IdentifierEquals(e.output_schema.GetColumn(i).Name().name,
                             col.name)) {
          match_idx = i;
          ++matches;
        }
      }
      return matches == 1
                 ? std::optional<Column>(e.output_schema.GetColumn(match_idx))
                 : std::nullopt;
    }
    return (node.kids.size() == 1 && node.kids[0])
               ? LookupNodeOutputColumn(*node.kids[0], col, ctx_memo, depth + 1)
               : std::nullopt;
  }
  if (op == LO::kSemiJoin || op == LO::kAntiJoin) {
    return (node.kids.size() == 2 && node.kids[0])
               ? LookupNodeOutputColumn(*node.kids[0], col, ctx_memo, depth + 1)
               : std::nullopt;
  }
  if ((op == LO::kJoin || op == LO::kApply) &&
      e.join_type == static_cast<uint8_t>(JoinKind::kMark)) {
    const std::string_view mk = e.mark_column.name.empty()
                                    ? std::string_view("__mark")
                                    : std::string_view(e.mark_column.name);
    if (IdentifierEquals(mk, col.name)) {
      Column c(Col("", col.name), ValueType::kInt64);
      c.SetBool(true);
      return c;
    }
    return (!node.kids.empty() && node.kids[0])
               ? LookupNodeOutputColumn(*node.kids[0], col, ctx_memo, depth + 1)
               : std::nullopt;
  }
  if (rd::OneOf(op, LO::kJoin, LO::kCrossJoin, LO::kOuterJoin, LO::kApply) &&
      node.kids.size() == 2 && node.kids[0] && node.kids[1]) {
    auto l = LookupNodeOutputColumn(*node.kids[0], col, ctx_memo, depth + 1);
    auto r = LookupNodeOutputColumn(*node.kids[1], col, ctx_memo, depth + 1);
    if (l.has_value() && r.has_value()) {
      return SameSimpleColumnType(*l, *r) ? l : std::nullopt;
    }
    return l.has_value() ? l : r;
  }
  if (e.output_schema.ColumnCount() > 0) {
    if (const Column* meta = rd::LookupSchemaCol(e.output_schema, col.name)) {
      return *meta;
    }
  }
  if ((op == LO::kScan || IsMaterializedCteConsumerLeaf(node)) &&
      ctx_memo != nullptr) {
    const auto& schemas = ctx_memo->GetTableSchemas();
    const Str& alias = node.relations.size() == 1 ? node.relations[0] : e.table;
    auto it = schemas.find(alias);
    if (it == schemas.end() && !e.table.empty()) {
      it = schemas.find(e.table);
    }
    if (it != schemas.end()) {
      if (const Column* meta = rd::LookupSchemaCol(it->second, col.name)) {
        return *meta;
      }
    }
  }
  return std::nullopt;
}

bool ExprCannotThrowWithNodes(const cascades::Memo* ctx_memo,
                              const LogicalNode& outer,
                              const LogicalNode& inner, const Expr& e) {
  if (!e) {
    return true;
  }
  if (ExprCannotThrow(ctx_memo, e)) {
    return true;
  }
  if (ContainsParameterSlot(e) || ContainsVolatileCall(e) ||
      relational_detail::ContainsQuery(e)) {
    return false;
  }
  // `std::unordered_map` values are pointer-stable across inserts, keeping the
  // `const Column*` returned to `SummarizeEffects` valid for the entire walk.
  std::unordered_map<Str, std::optional<Column>> cache;
  const EffectSummary eff =
      SummarizeEffects(e, [&](const ColumnName& col) -> const Column* {
        if (col.name.empty() || col.name == "*") {
          return nullptr;
        }
        if (ctx_memo != nullptr) {
          if (const Column* meta = rd::LookupMemoCol(*ctx_memo, col)) {
            return meta;
          }
        }
        Str key = AsciiToLower(col.schema);
        key.push_back('\0');
        key += AsciiToLower(col.name);
        if (const auto it = cache.find(key); it != cache.end()) {
          return it->second ? &*it->second : nullptr;
        }
        std::optional<Column> out_col =
            LookupNodeOutputColumn(outer, col, ctx_memo);
        std::optional<Column> in_col =
            LookupNodeOutputColumn(inner, col, ctx_memo);
        std::optional<Column> resolved;
        if (out_col.has_value() != in_col.has_value()) {
          resolved =
              out_col.has_value() ? std::move(out_col) : std::move(in_col);
        }
        auto [it, _] = cache.emplace(std::move(key), std::move(resolved));
        return it->second ? &*it->second : nullptr;
      });
  return eff.IsPure() && !eff.has_param_slot && !eff.may_throw;
}

Schema BuildDomainSchema(const LogicalNode* outer,
                         const std::vector<Col>& corr_cols, const Str& col_pfx,
                         const cascades::Memo* ctx_memo) {
  if (ctx_memo == nullptr || corr_cols.empty()) {
    return Schema{};
  }
  const auto& schemas = ctx_memo->GetTableSchemas();
  std::vector<Column> cols;
  cols.reserve(corr_cols.size());
  for (size_t i = 0; i < corr_cols.size(); ++i) {
    const Col& c = corr_cols[i];
    std::optional<Column> resolved;
    if (!c.schema.empty()) {
      if (const auto it = schemas.find(c.schema); it != schemas.end()) {
        if (const Column* meta = rd::LookupSchemaCol(it->second, c.name)) {
          resolved = *meta;
        }
      }
    }
    if (!resolved.has_value() && outer != nullptr) {
      resolved = LookupNodeOutputColumn(*outer, c, ctx_memo);
    }
    if (!resolved.has_value()) {
      return Schema{};
    }
    cols.push_back(resolved->Projected(Col("", col_pfx + std::to_string(i))));
  }
  return Schema("", std::move(cols));
}

struct DomainTemplate {
  const LogicalNode* outer{nullptr};
  std::vector<Col> corr_cols{};
  Expr demand_guard{};
  const cascades::Memo* ctx_memo{nullptr};
  plan_ir::CteRegistry* cte_registry{nullptr};
  // When set, a Selection leaf whose correlation conjuncts bind every domain
  // column by identity equality to a base column substitutes that column for
  // D instead of joining the magic domain (see TryEquiBoundDomainLeaf).
  bool eliminate_equi_bound{false};
  // When set (uncorrelated demand-guarded Apply), instantiates a 0-or-1-row
  // sentinel domain `Projection(1, Limit(1, Selection(demand_guard, outer)))`.
  bool sentinel_domain{false};
  mutable bool init_done{false};
  mutable bool can_share{false};
  mutable Str cte_name{};
  mutable Str shared_col_pfx{};
  mutable Schema prod_schema{};

  void EnsureInit() const {
    if (init_done) {
      return;
    }
    init_done = true;
    if (cte_registry == nullptr || ctx_memo == nullptr) {
      return;
    }
    if (sentinel_domain) {
      cte_name = NextMagicTag("$djoin_cte_");
      shared_col_pfx = NextMagicTag("__dj_") + "_";
      prod_schema = Schema(
          "", {Column(Col("", shared_col_pfx + "0"), ValueType::kInt64)});
      can_share = true;
      return;
    }
    if (corr_cols.empty()) {
      return;
    }
    cte_name = NextMagicTag("$djoin_cte_");
    shared_col_pfx = NextMagicTag("__dj_") + "_";
    prod_schema = BuildDomainSchema(outer, corr_cols, shared_col_pfx, ctx_memo);
    can_share = (prod_schema.ColumnCount() == corr_cols.size());
  }

  [[nodiscard]] size_t DomainArity() const {
    return sentinel_domain ? 1U : corr_cols.size();
  }

  [[nodiscard]] Exprs CorrExprs() const {
    Exprs exprs;
    exprs.reserve(corr_cols.size());
    for (const Col& c : corr_cols) {
      exprs.push_back(ColumnValueExp(c));
    }
    return exprs;
  }

  [[nodiscard]] MagicDomain InstantiateInline(const Str& col_pfx) const {
    if (sentinel_domain) {
      return BuildSentinelDomain(*outer, demand_guard, "$djoin_", col_pfx);
    }
    return BuildMagicDomainExprs(*outer, CorrExprs(), demand_guard, "$djoin_",
                                 col_pfx, ctx_memo);
  }

  [[nodiscard]] MagicDomain Instantiate() const {
    EnsureInit();
    if (!can_share) {
      const Str col_pfx = NextMagicTag("__dj_") + "_";
      return InstantiateInline(col_pfx);
    }
    const Str cons_rel = NextMagicTag("$djoin_c_");
    const Str col_pfx = NextMagicTag("__dj_") + "_";
    std::vector<Column> cons_cols;
    cons_cols.reserve(prod_schema.ColumnCount());
    std::vector<NamedExpression> rename_targets;
    rename_targets.reserve(prod_schema.ColumnCount());
    MagicDomain dom;
    dom.domain_cols.reserve(prod_schema.ColumnCount());
    for (size_t i = 0; i < prod_schema.ColumnCount(); ++i) {
      const Column& pc = prod_schema.GetColumn(i);
      const Str& src_name = pc.Name().name;
      cons_cols.push_back(pc.Projected(Col(cons_rel, src_name)));
      Str dst_name = col_pfx + std::to_string(i);
      rename_targets.emplace_back(dst_name,
                                  ColumnValueExp(Col(cons_rel, src_name)));
      dom.domain_cols.emplace_back("", std::move(dst_name));
    }
    Schema cons_sc(cons_rel, std::move(cons_cols));
    NodePtr cons = MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                      .table = cons_rel,
                                      .output_schema = std::move(cons_sc),
                                      .cte_name = cte_name,
                                      .cte_id = 0},
                                   {}, {cons_rel}, "djoin_cte_cons");
    dom.node =
        MakeUnaryLogicalNode(LE{.operation = LO::kProjection,
                                .target_list = std::move(rename_targets)},
                             std::move(cons), "djoin_cte_proj");
    return dom;
  }
};

void RefreshNodeRelations(LogicalNode& node);

size_t CountDjoinCteConsumers(
    const LogicalNode& node,  // NOLINT(misc-no-recursion)
    const Str& cte_name) {
  if (node.expr.operation == LO::kCteConsumer && node.kids.empty() &&
      node.expr.cte_name == cte_name) {
    return 1;
  }
  size_t total = 0;
  for (const NodePtr& k : node.kids) {
    if (k) {
      total += CountDjoinCteConsumers(*k, cte_name);
    }
  }
  return total;
}

void ReplaceDjoinCteLeafWithInline(NodePtr& node,  // NOLINT(misc-no-recursion)
                                   const DomainTemplate& tmpl) {
  if (!node) {
    return;
  }
  // `Instantiate()` wraps each `kCteConsumer` leaf in a rename projection
  // (`djoin_cte_proj`) referencing `$djoin_c_*`. Replace the enclosing
  // projection directly so no dangling `$djoin_c_*` qualifier survives.
  if (node->expr.operation == LO::kProjection && node->kids.size() == 1 &&
      node->kids[0] && node->kids[0]->expr.operation == LO::kCteConsumer &&
      node->kids[0]->kids.empty() &&
      node->kids[0]->expr.cte_name == tmpl.cte_name) {
    Str dst_pfx = tmpl.shared_col_pfx;
    if (!node->expr.target_list.empty() &&
        node->expr.target_list[0].name.ends_with("_0")) {
      dst_pfx = node->expr.target_list[0].name.substr(
          0, node->expr.target_list[0].name.size() - 1);
    }
    MagicDomain dom = tmpl.InstantiateInline(dst_pfx);
    node = std::move(dom.node);
    return;
  }
  if (node->expr.operation == LO::kCteConsumer && node->kids.empty() &&
      node->expr.cte_name == tmpl.cte_name) {
    MagicDomain dom = tmpl.InstantiateInline(tmpl.shared_col_pfx);
    node = std::move(dom.node);
    return;
  }
  for (NodePtr& k : node->kids) {
    ReplaceDjoinCteLeafWithInline(k, tmpl);
  }
  RefreshNodeRelations(*node);
}

void PatchDjoinCteId(LogicalNode& node,  // NOLINT(misc-no-recursion)
                     const Str& cte_name, plan_ir::CteId cid) {
  if (node.expr.operation == LO::kCteConsumer && node.kids.empty() &&
      node.expr.cte_name == cte_name) {
    node.expr.cte_id = cid;
    return;
  }
  for (NodePtr& k : node.kids) {
    if (k) {
      PatchDjoinCteId(*k, cte_name, cid);
    }
  }
}

struct PushResult {
  NodePtr node;
  std::vector<Col> d_cols;
};

// Column metadata for a relation-qualified column, or nullptr.
const Column* LookupRelationColumn(const cascades::Memo* ctx_memo,
                                   const Col& c) {
  if (ctx_memo == nullptr || c.schema.empty()) {
    return nullptr;
  }
  const auto& schemas = ctx_memo->GetTableSchemas();
  const auto it = schemas.find(c.schema);
  return it == schemas.end() ? nullptr
                             : rd::LookupSchemaCol(it->second, c.name);
}

// True when `a = b` (SQL equality) holds exactly when the two non-NULL values
// are identical, so a value equal to a domain value may stand in for it in
// every expression (no case-insensitive collation, no -0.0/NaN, no implicit
// coercion between differently typed operands).
bool EqualityIsIdentity(const Column& a, const Column& b) {
  if (a.Type() != b.Type() || a.IsUnsigned() != b.IsUnsigned() ||
      a.IntegerBits() != b.IntegerBits() || a.IsBool() != b.IsBool() ||
      a.IsVector() || b.IsVector() ||
      a.GetCollation() != static_cast<uint8_t>(Collation::kNone) ||
      b.GetCollation() != static_cast<uint8_t>(Collation::kNone)) {
    return false;
  }
  switch (a.Type()) {
    case ValueType::kInt64:
    case ValueType::kDate:
    case ValueType::kBytes:
    case ValueType::kTimestamp:
    case ValueType::kDatetime:
    case ValueType::kTime:
    case ValueType::kVarChar:
      return true;
    default:
      return false;
  }
}

// Neumann's D elimination at a dependent-join leaf: when the correlation
// conjuncts of `D JOIN base` bind every domain column c_i by identity
// equality to a base column x_i, the join keeps exactly the base rows with a
// non-NULL x_i that appears in D, each once (D is distinct). Emitting all base
// rows with non-NULL x_i, exposing x_i as the domain column, only adds rows
// for keys outside D; every operator PushDependentJoin builds above is
// per-domain-key and the final rejoin matches domain columns null-safely
// against the outer row, so those rows never surface. Callers must guarantee
// that nothing above the leaf can raise on the extra rows and that no demand
// guard restricts D (DomainTemplate::eliminate_equi_bound).
std::optional<PushResult> TryEquiBoundDomainLeaf(
    NodePtr& base, const Exprs& corr_conjs, const std::vector<Col>& corr_cols,
    const cascades::Memo* ctx_memo) {
  if (corr_cols.empty() || corr_conjs.empty()) {
    return std::nullopt;
  }
  const StrSet base_rels(base->relations.begin(), base->relations.end());
  std::vector<Col> bound(corr_cols.size());
  std::vector<bool> have(corr_cols.size(), false);
  std::vector<bool> consumed(corr_conjs.size(), false);
  for (size_t ci = 0; ci < corr_conjs.size(); ++ci) {
    const Expr& c = corr_conjs[ci];
    if (!c || c->Type() != TT::kBinaryExp ||
        c->AsBinaryExpression().Op() != BO::kEquals) {
      continue;
    }
    const auto& b = c->AsBinaryExpression();
    for (const auto& [dside, xside] :
         {std::pair{b.Left(), b.Right()}, std::pair{b.Right(), b.Left()}}) {
      if (!dside || !xside || !rd::IsCol(dside) || !rd::IsCol(xside)) {
        continue;
      }
      const Col& dc = rd::ColOf(dside);
      const Col& xc = rd::ColOf(xside);
      if (xc.schema.empty() || !base_rels.contains(xc.schema)) {
        continue;
      }
      for (size_t k = 0; k < corr_cols.size(); ++k) {
        if (have[k] || !SameColCi(dc, corr_cols[k])) {
          continue;
        }
        const Column* dmeta = LookupRelationColumn(ctx_memo, corr_cols[k]);
        const Column* xmeta = LookupRelationColumn(ctx_memo, xc);
        if (dmeta == nullptr || xmeta == nullptr ||
            !EqualityIsIdentity(*dmeta, *xmeta)) {
          continue;
        }
        bound[k] = xc;
        have[k] = true;
        consumed[ci] = true;
        break;
      }
      if (consumed[ci]) {
        break;
      }
    }
  }
  if (!rg::all_of(have, [](bool h) { return h; })) {
    return std::nullopt;
  }
  const std::vector<Col> base_cols = CollectNodeOutputCols(*base, ctx_memo);
  if (base_cols.empty()) {
    return std::nullopt;
  }
  Exprs filter;
  filter.reserve(corr_conjs.size() + bound.size());
  for (const Col& x : bound) {
    filter.push_back(UnaryExpressionExp(ColumnValueExp(x), UO::kIsNotNull));
  }
  for (size_t ci = 0; ci < corr_conjs.size(); ++ci) {
    if (!consumed[ci]) {
      filter.push_back(SubstituteExprCols(corr_conjs[ci], corr_cols, bound));
    }
  }
  const Str col_pfx = NextMagicTag("__dj_") + "_";
  std::vector<Col> d_cols;
  d_cols.reserve(bound.size());
  std::vector<NamedExpression> targets;
  targets.reserve(bound.size() + base_cols.size());
  for (size_t k = 0; k < bound.size(); ++k) {
    d_cols.emplace_back("", col_pfx + std::to_string(k));
    targets.emplace_back(d_cols.back().name, ColumnValueExp(bound[k]));
  }
  for (const Col& bc : base_cols) {
    targets.push_back(PassThroughTarget(bc));
  }
  NodePtr sel = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = CombineConjuncts(filter)},
      std::move(base), "djoin_equi_sel");
  NodePtr proj = MakeUnaryLogicalNode(
      LE{.operation = LO::kProjection, .target_list = std::move(targets)},
      std::move(sel), "djoin_equi_bound");
  return PushResult{.node = std::move(proj), .d_cols = std::move(d_cols)};
}

// Dry-run check verifying `PushDependentJoin` can succeed without mutating `e`
// so partial mutations never leak on fail-closed subtrees. When `guard_throws`
// is true, D is pushed past every operator that could raise so an empty
// demand-guarded domain prevents evaluating throwing expressions or kSingle
// cardinality checks.
bool CanPushDependentJoin(const LogicalNode& e,  // NOLINT(misc-no-recursion)
                          const std::vector<Col>& corr_cols,
                          const cascades::Memo* ctx_memo, size_t depth,
                          bool guard_throws = false) {
  if (depth > kMaxUnnestDepth) {
    return false;
  }
  const LE& le = e.expr;
  const LO op = le.operation;
  if (e.sample_barrier || op == LO::kSample || op == LO::kDerivedPlan ||
      le.derived_plan != nullptr || op == LO::kRecursiveCte ||
      op == LO::kCteAnchor || op == LO::kCteProducer ||
      (op == LO::kCteConsumer && !IsMaterializedCteConsumerLeaf(e)) ||
      le.relational_statement != nullptr) {
    return false;
  }
  if (!NodeRefsAnyCol(e, corr_cols) &&
      (!guard_throws || SubtreeCannotThrow(e, ctx_memo))) {
    return true;
  }
  switch (op) {
    case LO::kScan:
      return e.scan_filter != nullptr && e.kids.empty();
    case LO::kEmpty:
      return e.kids.size() == 1 && e.kids[0] &&
             CanPushDependentJoin(*e.kids[0], corr_cols, ctx_memo, depth + 1,
                                  guard_throws);
    case LO::kSelection:
      if (e.kids.size() != 1 || !e.kids[0] || !rd::HasPred(le)) {
        return false;
      }
      if (!NodeRefsAnyCol(*e.kids[0], corr_cols) &&
          (!guard_throws || SubtreeCannotThrow(*e.kids[0], ctx_memo))) {
        return true;
      }
      return CanPushDependentJoin(*e.kids[0], corr_cols, ctx_memo, depth + 1,
                                  guard_throws);
    case LO::kProjection:
      return e.kids.size() == 1 && e.kids[0] && !le.target_list.empty() &&
             CanPushDependentJoin(*e.kids[0], corr_cols, ctx_memo, depth + 1,
                                  guard_throws);
    case LO::kDistinct:
    case LO::kSort:
    case LO::kUnnest:
      return e.kids.size() == 1 && e.kids[0] &&
             CanPushDependentJoin(*e.kids[0], corr_cols, ctx_memo, depth + 1,
                                  guard_throws);
    case LO::kWindow:
      if (e.kids.size() != 1 || !e.kids[0] || le.target_list.empty()) {
        return false;
      }
      for (const NamedExpression& ne : le.target_list) {
        if (!ne.expression || ne.expression->Type() != TT::kWindowFunctionExp) {
          return false;
        }
      }
      return CanPushDependentJoin(*e.kids[0], corr_cols, ctx_memo, depth + 1,
                                  guard_throws);
    case LO::kLimit:
    case LO::kTopN: {
      if (e.kids.size() != 1 || !e.kids[0] || le.prior_limit_offset != 0) {
        return false;
      }
      if (le.limit_count.has_value() && *le.limit_count == 0) {
        return SubtreeCannotThrow(*e.kids[0], ctx_memo) &&
               CanPushDependentJoin(*e.kids[0], corr_cols, ctx_memo, depth + 1,
                                    guard_throws);
      }
      if (IsUnboundedZeroOffsetLimit(le)) {
        return CanPushDependentJoin(*e.kids[0], corr_cols, ctx_memo, depth + 1,
                                    guard_throws);
      }
      const LogicalNode* base = e.kids[0].get();
      bool has_order = (op == LO::kTopN && !le.target_list.empty());
      if (op == LO::kLimit && base->expr.operation == LO::kSort &&
          base->kids.size() == 1 && base->kids[0]) {
        has_order = !base->expr.target_list.empty();
        base = base->kids[0].get();
      }
      if (!CanRewriteLimitViaRankingWindow(le.limit_count, le.limit_offset,
                                           le.with_ties, has_order)) {
        return false;
      }
      return CanPushDependentJoin(*base, corr_cols, ctx_memo, depth + 1,
                                  guard_throws);
    }
    case LO::kAggregation: {
      if (e.kids.size() != 1 || !e.kids[0] || le.target_list.empty()) {
        return false;
      }
      const bool is_global =
          le.grouping_sets.empty() && le.partition_by.empty();
      if (is_global) {
        for (const NamedExpression& a : le.target_list) {
          if (a.name.empty()) {
            return false;
          }
          if (!IsZeroOnEmptyDirectAgg(a) && !IsNullOnEmptyDirectAgg(a) &&
              !ComputeEmptyGroupValue(a.expression).has_value()) {
            return false;
          }
        }
        bool unused_present = false;
        std::vector<Col> placeholder_d;
        placeholder_d.reserve(corr_cols.size());
        for (size_t i = 0; i < corr_cols.size(); ++i) {
          placeholder_d.emplace_back("", "__corr_d_check_" + std::to_string(i));
        }
        std::vector<NamedExpression> subst_check = le.target_list;
        for (NamedExpression& ne : subst_check) {
          ne.expression =
              SubstituteExprCols(ne.expression, corr_cols, placeholder_d);
        }
        if (!BuildGlobalAggGuardedOutputs({}, subst_check, placeholder_d,
                                          "__corr_present_check",
                                          &unused_present)
                 .has_value()) {
          return false;
        }
      }
      return CanPushDependentJoin(*e.kids[0], corr_cols, ctx_memo, depth + 1,
                                  guard_throws);
    }
    case LO::kJoin:
    case LO::kCrossJoin:
    case LO::kOuterJoin:
    case LO::kSemiJoin:
    case LO::kAntiJoin: {
      if (e.kids.size() != 2 || !e.kids[0] || !e.kids[1]) {
        return false;
      }
      const auto jk_opt = DecodeJoinOpKind(le);
      if (!jk_opt.has_value()) {
        return false;
      }
      const JoinKind jk = *jk_opt;
      const bool pred_may_throw = guard_throws && le.predicate &&
                                  *le.predicate &&
                                  !ExprCannotThrow(ctx_memo, *le.predicate);
      const bool lc =
          NodeRefsAnyCol(*e.kids[0], corr_cols) ||
          (guard_throws && !SubtreeCannotThrow(*e.kids[0], ctx_memo)) ||
          pred_may_throw;
      const bool rc =
          NodeRefsAnyCol(*e.kids[1], corr_cols) ||
          (guard_throws && !SubtreeCannotThrow(*e.kids[1], ctx_memo)) ||
          pred_may_throw;
      if (jk == JoinKind::kFullOuter) {
        if (CollectNodeOutputCols(*e.kids[0], ctx_memo).empty() ||
            CollectNodeOutputCols(*e.kids[1], ctx_memo).empty()) {
          return false;
        }
        return CanPushDependentJoin(*e.kids[0], corr_cols, ctx_memo, depth + 1,
                                    guard_throws) &&
               CanPushDependentJoin(*e.kids[1], corr_cols, ctx_memo, depth + 1,
                                    guard_throws);
      }
      if (jk == JoinKind::kInner) {
        if (lc && rc) {
          return CanPushDependentJoin(*e.kids[0], corr_cols, ctx_memo,
                                      depth + 1, guard_throws) &&
                 CanPushDependentJoin(*e.kids[1], corr_cols, ctx_memo,
                                      depth + 1, guard_throws);
        }
        if (rc) {
          return CanPushDependentJoin(*e.kids[1], corr_cols, ctx_memo,
                                      depth + 1, guard_throws);
        }
        return CanPushDependentJoin(*e.kids[0], corr_cols, ctx_memo, depth + 1,
                                    guard_throws);
      }
      if (jk == JoinKind::kRightOuter) {
        if (lc) {
          return CanPushDependentJoin(*e.kids[0], corr_cols, ctx_memo,
                                      depth + 1, guard_throws) &&
                 CanPushDependentJoin(*e.kids[1], corr_cols, ctx_memo,
                                      depth + 1, guard_throws);
        }
        return CanPushDependentJoin(*e.kids[1], corr_cols, ctx_memo, depth + 1,
                                    guard_throws);
      }
      // Left-preserving joins: kLeftOuter, kSemi, kAnti, kNullAwareAnti,
      // kMark, kSingle.
      if (rc) {
        if (jk == JoinKind::kNullAwareAnti ||
            (jk == JoinKind::kMark && le.mark_null_aware)) {
          return false;
        }
        return CanPushDependentJoin(*e.kids[0], corr_cols, ctx_memo, depth + 1,
                                    guard_throws) &&
               CanPushDependentJoin(*e.kids[1], corr_cols, ctx_memo, depth + 1,
                                    guard_throws);
      }
      return CanPushDependentJoin(*e.kids[0], corr_cols, ctx_memo, depth + 1,
                                  guard_throws);
    }
    case LO::kUnion:
    case LO::kUnionAll:
    case LO::kIntersect:
    case LO::kIntersectAll:
    case LO::kExcept:
    case LO::kExceptAll: {
      if (e.kids.size() < 2) {
        return false;
      }
      size_t expected_cols = 0;
      for (size_t i = 0; i < e.kids.size(); ++i) {
        if (!e.kids[i]) {
          return false;
        }
        const auto cols = CollectNodeOutputCols(*e.kids[i], ctx_memo);
        if (cols.empty() || (i > 0 && cols.size() != expected_cols)) {
          return false;
        }
        expected_cols = cols.size();
        if (!CanPushDependentJoin(*e.kids[i], corr_cols, ctx_memo, depth + 1,
                                  guard_throws)) {
          return false;
        }
      }
      return true;
    }
    case LO::kApply:
      if (guard_throws || e.kids.size() != 2 || !e.kids[0] || !e.kids[1] ||
          !DecodeApplyKind(le.join_type).has_value()) {
        return false;
      }
      return SubtreeWithinDepth(*e.kids[1], kMaxUnnestDepth,
                                kMaxSubExprDepth) &&
             CanPushDependentJoin(*e.kids[0], corr_cols, ctx_memo, depth + 1,
                                  guard_throws);
    default:
      return false;
  }
}

PushResult PushDependentJoin(const DomainTemplate& tmpl,  // NOLINT
                             NodePtr e, const std::vector<Col>& corr_cols,
                             const cascades::Memo* ctx_memo,
                             bool guard_throws = false) {
  // Base case: subtree does not reference any correlated column in `corr_cols`
  // (and cannot throw when `guard_throws` requires gating errors on D).
  if (!NodeRefsAnyCol(*e, corr_cols) &&
      (!guard_throws || SubtreeCannotThrow(*e, ctx_memo))) {
    MagicDomain dom = tmpl.Instantiate();
    if (e->expr.operation == LO::kDummyScan) {
      return PushResult{.node = std::move(dom.node),
                        .d_cols = std::move(dom.domain_cols)};
    }
    StrVec rels = rd::UnionRels(dom.node->relations, e->relations);
    std::vector<NodePtr> kids;
    kids.push_back(std::move(dom.node));
    kids.push_back(std::move(e));
    NodePtr cj = MakeLogicalNode(LE{.operation = LO::kCrossJoin},
                                 std::move(kids), std::move(rels), "djoin_x");
    return PushResult{.node = std::move(cj),
                      .d_cols = std::move(dom.domain_cols)};
  }

  const LO op = e->expr.operation;
  if (op == LO::kScan) {
    Expr sf = std::move(e->scan_filter);
    e->scan_filter = nullptr;
    e->is_base_group = false;
    NodePtr sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = std::move(sf)},
        std::move(e), "djoin_scan_sel");
    return PushDependentJoin(tmpl, std::move(sel), corr_cols, ctx_memo,
                             guard_throws);
  }

  if (op == LO::kEmpty) {
    PushResult ch = PushDependentJoin(tmpl, std::move(e->kids[0]), corr_cols,
                                      ctx_memo, guard_throws);
    if (!ch.node) {
      return {};
    }
    return PushResult{
        .node = MakeUnaryLogicalNode(LE{.operation = LO::kEmpty},
                                     std::move(ch.node), "djoin_empty"),
        .d_cols = std::move(ch.d_cols)};
  }

  if (op == LO::kSelection) {
    const bool kid_must_push =
        NodeRefsAnyCol(*e->kids[0], corr_cols) ||
        (guard_throws && !SubtreeCannotThrow(*e->kids[0], ctx_memo));
    if (!kid_must_push) {
      Exprs corr_conjs;
      Exprs local_conjs;
      for (const Expr& c : SplitConjuncts(*e->expr.predicate)) {
        if (!c) {
          continue;
        }
        if (ExprTouchesAnyCol(c, corr_cols)) {
          corr_conjs.push_back(c);
        } else {
          local_conjs.push_back(c);
        }
      }
      if (!local_conjs.empty() && !AllSafeForPushdown(ctx_memo, local_conjs)) {
        // Keep unsafe inner-only conjuncts in the D ⋈ base inner join
        // predicate so sibling rejection continues to suppress errors under
        // tolerant evaluation.
        for (Expr& lc : local_conjs) {
          corr_conjs.push_back(std::move(lc));
        }
        local_conjs.clear();
      }
      NodePtr base = std::move(e->kids[0]);
      if (!local_conjs.empty()) {
        base =
            MakeUnaryLogicalNode(LE{.operation = LO::kSelection,
                                    .predicate = CombineConjuncts(local_conjs)},
                                 std::move(base), "djoin_local_sel");
      }
      if (tmpl.eliminate_equi_bound) {
        if (auto eq_leaf =
                TryEquiBoundDomainLeaf(base, corr_conjs, corr_cols, ctx_memo)) {
          return std::move(*eq_leaf);
        }
      }
      MagicDomain dom = tmpl.Instantiate();
      Expr jpred = corr_conjs.empty()
                       ? nullptr
                       : SubstituteExprCols(CombineConjuncts(corr_conjs),
                                            corr_cols, dom.domain_cols);
      if (base->expr.operation == LO::kDummyScan) {
        NodePtr out =
            jpred ? MakeUnaryLogicalNode(LE{.operation = LO::kSelection,
                                            .predicate = std::move(jpred)},
                                         std::move(dom.node), "djoin_sel_dummy")
                  : std::move(dom.node);
        return PushResult{.node = std::move(out),
                          .d_cols = std::move(dom.domain_cols)};
      }
      StrVec rels = rd::UnionRels(dom.node->relations, base->relations);
      std::vector<NodePtr> kids;
      kids.push_back(std::move(dom.node));
      kids.push_back(std::move(base));
      NodePtr joined =
          MakeLogicalNode(LE{.operation = jpred ? LO::kJoin : LO::kCrossJoin,
                             .predicate = jpred},
                          std::move(kids), std::move(rels), "djoin_sel_join");
      return PushResult{.node = std::move(joined),
                        .d_cols = std::move(dom.domain_cols)};
    }
    PushResult ch = PushDependentJoin(tmpl, std::move(e->kids[0]), corr_cols,
                                      ctx_memo, guard_throws);
    if (!ch.node) {
      return {};
    }
    Expr pred = SubstituteExprCols(*e->expr.predicate, corr_cols, ch.d_cols);
    NodePtr sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = std::move(pred)},
        std::move(ch.node), "djoin_sel");
    return PushResult{.node = std::move(sel), .d_cols = std::move(ch.d_cols)};
  }

  if (op == LO::kProjection) {
    PushResult ch = PushDependentJoin(tmpl, std::move(e->kids[0]), corr_cols,
                                      ctx_memo, guard_throws);
    if (!ch.node) {
      return {};
    }
    std::vector<NamedExpression> targets;
    targets.reserve(ch.d_cols.size() + e->expr.target_list.size());
    for (const Col& dc : ch.d_cols) {
      targets.emplace_back(dc.name, ColumnValueExp(dc));
    }
    for (NamedExpression& ne : e->expr.target_list) {
      ne.expression = SubstituteExprCols(ne.expression, corr_cols, ch.d_cols);
      targets.push_back(std::move(ne));
    }
    NodePtr proj = MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection, .target_list = std::move(targets)},
        std::move(ch.node), "djoin_proj");
    return PushResult{.node = std::move(proj), .d_cols = std::move(ch.d_cols)};
  }

  if (op == LO::kDistinct) {
    PushResult ch = PushDependentJoin(tmpl, std::move(e->kids[0]), corr_cols,
                                      ctx_memo, guard_throws);
    if (!ch.node) {
      return {};
    }
    LE dle = std::move(e->expr);
    dle.output_schema = Schema{};
    if (!dle.target_list.empty()) {
      std::vector<NamedExpression> targets;
      targets.reserve(ch.d_cols.size() + dle.target_list.size());
      for (const Col& dc : ch.d_cols) {
        targets.emplace_back(dc.name, ColumnValueExp(dc));
      }
      for (NamedExpression& ne : dle.target_list) {
        ne.expression = SubstituteExprCols(ne.expression, corr_cols, ch.d_cols);
        targets.push_back(std::move(ne));
      }
      dle.target_list = std::move(targets);
    }
    NodePtr dist = MakeUnaryLogicalNode(std::move(dle), std::move(ch.node),
                                        "djoin_distinct");
    return PushResult{.node = std::move(dist), .d_cols = std::move(ch.d_cols)};
  }

  if (op == LO::kWindow) {
    PushResult ch = PushDependentJoin(tmpl, std::move(e->kids[0]), corr_cols,
                                      ctx_memo, guard_throws);
    if (!ch.node) {
      return {};
    }
    LE wle = std::move(e->expr);
    wle.output_schema = Schema{};
    for (NamedExpression& ne : wle.target_list) {
      Expr rw = SubstituteExprCols(ne.expression, corr_cols, ch.d_cols);
      const auto& w = rw->AsWindowFunctionCallExpression();
      auto cloned = std::make_shared<WindowFunctionCallExpression>();
      cloned->function = w.function;
      cloned->args = w.args;
      cloned->where_filter = w.where_filter;
      cloned->distinct = w.distinct;
      cloned->inner_order_by = w.inner_order_by;
      cloned->inner_limit = w.inner_limit;
      cloned->order_by = w.order_by;
      cloned->frame_unit = w.frame_unit;
      cloned->frame_start = w.frame_start;
      cloned->frame_end = w.frame_end;
      cloned->has_frame = w.has_frame;
      cloned->exclusion = w.exclusion;
      cloned->respect_nulls = w.respect_nulls;
      cloned->ignore_nulls = w.ignore_nulls;
      cloned->partition_by.reserve(ch.d_cols.size() + w.partition_by.size());
      for (const Col& dc : ch.d_cols) {
        cloned->partition_by.push_back(ColumnValueExp(dc));
      }
      for (const Expr& p : w.partition_by) {
        cloned->partition_by.push_back(p);
      }
      ne.expression = std::move(cloned);
    }
    NodePtr win =
        MakeUnaryLogicalNode(std::move(wle), std::move(ch.node), "djoin_win");
    return PushResult{.node = std::move(win), .d_cols = std::move(ch.d_cols)};
  }

  if (op == LO::kSort) {
    PushResult ch = PushDependentJoin(tmpl, std::move(e->kids[0]), corr_cols,
                                      ctx_memo, guard_throws);
    if (!ch.node) {
      return {};
    }
    LE sle = std::move(e->expr);
    sle.output_schema = Schema{};
    std::vector<NamedExpression> keys;
    std::vector<bool> asc;
    std::vector<std::optional<bool>> nf;
    keys.reserve(ch.d_cols.size() + sle.target_list.size());
    asc.reserve(ch.d_cols.size() + sle.sort_ascending.size());
    const bool track_nf = !sle.sort_nulls_first.empty();
    if (track_nf) {
      nf.reserve(ch.d_cols.size() + sle.sort_nulls_first.size());
    }
    for (const Col& dc : ch.d_cols) {
      keys.emplace_back(dc.name, ColumnValueExp(dc));
      asc.push_back(true);
      if (track_nf) {
        nf.push_back(true);
      }
    }
    for (size_t i = 0; i < sle.target_list.size(); ++i) {
      sle.target_list[i].expression = SubstituteExprCols(
          sle.target_list[i].expression, corr_cols, ch.d_cols);
      keys.push_back(std::move(sle.target_list[i]));
      asc.push_back(i < sle.sort_ascending.size() ? sle.sort_ascending[i]
                                                  : true);
      if (track_nf) {
        nf.push_back(i < sle.sort_nulls_first.size() ? sle.sort_nulls_first[i]
                                                     : std::nullopt);
      }
    }
    sle.target_list = std::move(keys);
    sle.sort_ascending = std::move(asc);
    sle.sort_nulls_first = std::move(nf);
    NodePtr sort_node =
        MakeUnaryLogicalNode(std::move(sle), std::move(ch.node), "djoin_sort");
    return PushResult{.node = std::move(sort_node),
                      .d_cols = std::move(ch.d_cols)};
  }

  if (op == LO::kLimit || op == LO::kTopN) {
    const std::optional<size_t> limit_count = e->expr.limit_count;
    const size_t limit_offset = e->expr.limit_offset;
    const bool with_ties = e->expr.with_ties;
    if (limit_count.has_value() && *limit_count == 0) {
      PushResult ch = PushDependentJoin(tmpl, std::move(e->kids[0]), corr_cols,
                                        ctx_memo, guard_throws);
      if (!ch.node) {
        return {};
      }
      return PushResult{
          .node = MakeUnaryLogicalNode(LE{.operation = LO::kEmpty},
                                       std::move(ch.node), "djoin_lim0_empty"),
          .d_cols = std::move(ch.d_cols)};
    }
    if (IsUnboundedZeroOffsetLimit(e->expr)) {
      return PushDependentJoin(tmpl, std::move(e->kids[0]), corr_cols, ctx_memo,
                               guard_throws);
    }
    std::vector<WindowOrderTerm> order_terms;
    NodePtr base = std::move(e->kids[0]);
    if (op == LO::kTopN) {
      for (size_t i = 0; i < e->expr.target_list.size(); ++i) {
        order_terms.push_back(
            WindowOrderTerm{.expression = e->expr.target_list[i].expression,
                            .ascending = i < e->expr.sort_ascending.size()
                                             ? e->expr.sort_ascending[i]
                                             : true,
                            .nulls_first = i < e->expr.sort_nulls_first.size()
                                               ? e->expr.sort_nulls_first[i]
                                               : std::nullopt});
      }
    } else if (base->expr.operation == LO::kSort && base->kids.size() == 1) {
      for (size_t i = 0; i < base->expr.target_list.size(); ++i) {
        order_terms.push_back(WindowOrderTerm{
            .expression = base->expr.target_list[i].expression,
            .ascending = i < base->expr.sort_ascending.size()
                             ? base->expr.sort_ascending[i]
                             : true,
            .nulls_first = i < base->expr.sort_nulls_first.size()
                               ? base->expr.sort_nulls_first[i]
                               : std::nullopt});
      }
      base = std::move(base->kids[0]);
    }
    PushResult ch = PushDependentJoin(tmpl, std::move(base), corr_cols,
                                      ctx_memo, guard_throws);
    if (!ch.node) {
      return {};
    }
    for (WindowOrderTerm& wt : order_terms) {
      wt.expression = SubstituteExprCols(wt.expression, corr_cols, ch.d_cols);
    }
    Exprs part_exprs;
    part_exprs.reserve(ch.d_cols.size());
    for (const Col& dc : ch.d_cols) {
      part_exprs.push_back(ColumnValueExp(dc));
    }
    NodePtr filtered = WrapWithRankingWindowLimit(
        std::move(ch.node), std::move(part_exprs), std::move(order_terms),
        limit_count, limit_offset, with_ties, "djoin_limit_win",
        "djoin_limit_filter");
    return PushResult{.node = std::move(filtered),
                      .d_cols = std::move(ch.d_cols)};
  }

  if (op == LO::kUnnest) {
    PushResult ch = PushDependentJoin(tmpl, std::move(e->kids[0]), corr_cols,
                                      ctx_memo, guard_throws);
    if (!ch.node) {
      return {};
    }
    LE ule = std::move(e->expr);
    ule.output_schema = Schema{};
    if (ule.predicate && *ule.predicate) {
      ule.predicate = SubstituteExprCols(*ule.predicate, corr_cols, ch.d_cols);
    }
    NodePtr unnest = MakeUnaryLogicalNode(std::move(ule), std::move(ch.node),
                                          "djoin_unnest");
    return PushResult{.node = std::move(unnest),
                      .d_cols = std::move(ch.d_cols)};
  }

  if (op == LO::kAggregation) {
    PushResult ch = PushDependentJoin(tmpl, std::move(e->kids[0]), corr_cols,
                                      ctx_memo, guard_throws);
    if (!ch.node) {
      return {};
    }
    const bool use_part =
        e->expr.grouping_sets.empty() && !e->expr.partition_by.empty();
    const bool is_global =
        e->expr.grouping_sets.empty() && e->expr.partition_by.empty();
    std::vector<NamedExpression> subst_aggs = std::move(e->expr.target_list);
    for (NamedExpression& ne : subst_aggs) {
      ne.expression = SubstituteExprCols(ne.expression, corr_cols, ch.d_cols);
    }
    if (!is_global) {
      Exprs groups = use_part ? std::move(e->expr.partition_by)
                              : std::move(e->expr.grouping_sets);
      for (Expr& g : groups) {
        g = SubstituteExprCols(g, corr_cols, ch.d_cols);
      }
      Exprs new_groups;
      new_groups.reserve(ch.d_cols.size() + groups.size());
      for (const Col& dc : ch.d_cols) {
        new_groups.push_back(ColumnValueExp(dc));
      }
      for (Expr& g : groups) {
        new_groups.push_back(std::move(g));
      }
      std::vector<NamedExpression> targets;
      targets.reserve(ch.d_cols.size() + subst_aggs.size());
      for (const Col& dc : ch.d_cols) {
        targets.emplace_back(dc.name, ColumnValueExp(dc));
      }
      for (NamedExpression& ne : subst_aggs) {
        targets.push_back(std::move(ne));
      }
      LE ale{.operation = LO::kAggregation, .target_list = std::move(targets)};
      if (use_part) {
        ale.partition_by = std::move(new_groups);
      } else {
        ale.grouping_sets = std::move(new_groups);
      }
      NodePtr agg = MakeUnaryLogicalNode(std::move(ale), std::move(ch.node),
                                         "djoin_grouped_agg");
      return PushResult{.node = std::move(agg), .d_cols = std::move(ch.d_cols)};
    }
    // Global aggregation: preserve empty groups via D_outer LEFT JOIN Agg.
    const Str present_col = NextMagicTag("__corr_present_");
    bool need_present = false;
    MagicDomain d_outer = tmpl.Instantiate();
    auto guarded = BuildGlobalAggGuardedOutputs(
        {}, subst_aggs, d_outer.domain_cols, present_col, &need_present);
    if (!guarded.has_value()) {
      return PushResult{};
    }
    Exprs d_groups;
    std::vector<NamedExpression> agg_targets;
    d_groups.reserve(ch.d_cols.size());
    agg_targets.reserve(ch.d_cols.size() + subst_aggs.size() +
                        (need_present ? 1U : 0U));
    for (const Col& dc : ch.d_cols) {
      d_groups.push_back(ColumnValueExp(dc));
      agg_targets.emplace_back(dc.name, ColumnValueExp(dc));
    }
    for (NamedExpression& ne : subst_aggs) {
      agg_targets.push_back(std::move(ne));
    }
    if (need_present) {
      agg_targets.emplace_back(
          present_col, AggregateExpressionExp(
                           AT::kCount, ConstantValueExp(Value(int64_t{1}))));
    }
    NodePtr agg = MakeUnaryLogicalNode(LE{.operation = LO::kAggregation,
                                          .target_list = std::move(agg_targets),
                                          .grouping_sets = std::move(d_groups)},
                                       std::move(ch.node), "djoin_global_agg");
    Expr lj_pred = PairwiseNotDistinct(d_outer.domain_cols, ch.d_cols);
    StrVec lj_rels = rd::UnionRels(d_outer.node->relations, agg->relations);
    std::vector<NodePtr> lj_kids;
    lj_kids.push_back(std::move(d_outer.node));
    lj_kids.push_back(std::move(agg));
    NodePtr lj = MakeLogicalNode(
        LE{.operation = LO::kOuterJoin, .predicate = lj_pred, .join_type = 0},
        std::move(lj_kids), std::move(lj_rels), "djoin_global_agg_lj");
    NodePtr proj = MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection, .target_list = std::move(*guarded)},
        std::move(lj), "djoin_global_agg_proj");
    return PushResult{.node = std::move(proj),
                      .d_cols = std::move(d_outer.domain_cols)};
  }

  if (rd::OneOf(op, LO::kJoin, LO::kCrossJoin, LO::kOuterJoin, LO::kSemiJoin,
                LO::kAntiJoin)) {
    const JoinKind jk = *DecodeJoinOpKind(e->expr);
    const bool pred_may_throw = guard_throws && e->expr.predicate &&
                                *e->expr.predicate &&
                                !ExprCannotThrow(ctx_memo, *e->expr.predicate);
    const bool lc =
        NodeRefsAnyCol(*e->kids[0], corr_cols) ||
        (guard_throws && !SubtreeCannotThrow(*e->kids[0], ctx_memo)) ||
        pred_may_throw;
    const bool rc =
        NodeRefsAnyCol(*e->kids[1], corr_cols) ||
        (guard_throws && !SubtreeCannotThrow(*e->kids[1], ctx_memo)) ||
        pred_may_throw;
    const Expr orig_pred = e->expr.predicate.value_or(nullptr);
    const Col mk_col = e->expr.mark_column;
    const bool mk_na = e->expr.mark_null_aware;

    if (jk == JoinKind::kFullOuter) {
      const std::vector<Col> l_orig =
          CollectNodeOutputCols(*e->kids[0], ctx_memo);
      const std::vector<Col> r_orig =
          CollectNodeOutputCols(*e->kids[1], ctx_memo);
      PushResult lr = PushDependentJoin(tmpl, std::move(e->kids[0]), corr_cols,
                                        ctx_memo, guard_throws);
      PushResult rr = PushDependentJoin(tmpl, std::move(e->kids[1]), corr_cols,
                                        ctx_memo, guard_throws);
      if (!lr.node || !rr.node) {
        return {};
      }
      Expr pred = orig_pred
                      ? SubstituteExprCols(orig_pred, corr_cols, lr.d_cols)
                      : nullptr;
      pred = CombinePreds(pred, PairwiseNotDistinct(lr.d_cols, rr.d_cols));
      StrVec rels = rd::UnionRels(lr.node->relations, rr.node->relations);
      std::vector<NodePtr> kids;
      kids.push_back(std::move(lr.node));
      kids.push_back(std::move(rr.node));
      NodePtr fo = MakeLogicalNode(
          LE{.operation = LO::kOuterJoin, .predicate = pred, .join_type = 2},
          std::move(kids), std::move(rels), "djoin_full");
      const Str d_pfx = NextMagicTag("__djfo_") + "_";
      std::vector<Col> d_out;
      std::vector<NamedExpression> targets;
      d_out.reserve(lr.d_cols.size());
      targets.reserve(lr.d_cols.size() + l_orig.size() + r_orig.size());
      for (size_t i = 0; i < lr.d_cols.size(); ++i) {
        Str dname = d_pfx + std::to_string(i);
        targets.emplace_back(
            dname, FunctionCallExp("COALESCE", {ColumnValueExp(lr.d_cols[i]),
                                                ColumnValueExp(rr.d_cols[i])}));
        d_out.emplace_back("", std::move(dname));
      }
      for (const Col& c : l_orig) {
        targets.push_back(PassThroughTarget(c));
      }
      for (const Col& c : r_orig) {
        targets.push_back(PassThroughTarget(c));
      }
      NodePtr proj = MakeUnaryLogicalNode(
          LE{.operation = LO::kProjection, .target_list = std::move(targets)},
          std::move(fo), "djoin_full_proj");
      return PushResult{.node = std::move(proj), .d_cols = std::move(d_out)};
    }

    const auto make_join = [&](NodePtr lnode, NodePtr rnode, Expr pred,
                               const char* tag) {
      auto [jop, jjt] = EncodeJoinOp(jk, pred != nullptr);
      LE jle{.operation = jop,
             .predicate = std::move(pred),
             .join_type = jjt,
             .mark_column = mk_col,
             .mark_null_aware = mk_na};
      StrVec rels = rd::UnionRels(lnode->relations, rnode->relations);
      std::vector<NodePtr> kids;
      kids.push_back(std::move(lnode));
      kids.push_back(std::move(rnode));
      return MakeLogicalNode(std::move(jle), std::move(kids), std::move(rels),
                             tag);
    };

    if (jk == JoinKind::kInner) {
      if (lc && rc) {
        PushResult lr = PushDependentJoin(tmpl, std::move(e->kids[0]),
                                          corr_cols, ctx_memo, guard_throws);
        PushResult rr = PushDependentJoin(tmpl, std::move(e->kids[1]),
                                          corr_cols, ctx_memo, guard_throws);
        if (!lr.node || !rr.node) {
          return {};
        }
        Expr pred = orig_pred
                        ? SubstituteExprCols(orig_pred, corr_cols, lr.d_cols)
                        : nullptr;
        pred = CombinePreds(pred, PairwiseNotDistinct(lr.d_cols, rr.d_cols));
        return PushResult{
            .node = make_join(std::move(lr.node), std::move(rr.node), pred,
                              "djoin_inner_both"),
            .d_cols = std::move(lr.d_cols)};
      }
      if (rc) {
        PushResult rr = PushDependentJoin(tmpl, std::move(e->kids[1]),
                                          corr_cols, ctx_memo, guard_throws);
        if (!rr.node) {
          return {};
        }
        Expr pred = orig_pred
                        ? SubstituteExprCols(orig_pred, corr_cols, rr.d_cols)
                        : nullptr;
        return PushResult{
            .node = make_join(std::move(e->kids[0]), std::move(rr.node), pred,
                              "djoin_inner_r"),
            .d_cols = std::move(rr.d_cols)};
      }
      PushResult lr = PushDependentJoin(tmpl, std::move(e->kids[0]), corr_cols,
                                        ctx_memo, guard_throws);
      if (!lr.node) {
        return {};
      }
      Expr pred = orig_pred
                      ? SubstituteExprCols(orig_pred, corr_cols, lr.d_cols)
                      : nullptr;
      return PushResult{
          .node = make_join(std::move(lr.node), std::move(e->kids[1]), pred,
                            "djoin_inner_l"),
          .d_cols = std::move(lr.d_cols)};
    }

    if (jk == JoinKind::kRightOuter) {
      if (lc) {
        PushResult lr = PushDependentJoin(tmpl, std::move(e->kids[0]),
                                          corr_cols, ctx_memo, guard_throws);
        PushResult rr = PushDependentJoin(tmpl, std::move(e->kids[1]),
                                          corr_cols, ctx_memo, guard_throws);
        if (!lr.node || !rr.node) {
          return {};
        }
        Expr pred = orig_pred
                        ? SubstituteExprCols(orig_pred, corr_cols, rr.d_cols)
                        : nullptr;
        pred = CombinePreds(pred, PairwiseNotDistinct(lr.d_cols, rr.d_cols));
        return PushResult{
            .node = make_join(std::move(lr.node), std::move(rr.node), pred,
                              "djoin_right_both"),
            .d_cols = std::move(rr.d_cols)};
      }
      PushResult rr = PushDependentJoin(tmpl, std::move(e->kids[1]), corr_cols,
                                        ctx_memo, guard_throws);
      if (!rr.node) {
        return {};
      }
      Expr pred = orig_pred
                      ? SubstituteExprCols(orig_pred, corr_cols, rr.d_cols)
                      : nullptr;
      return PushResult{
          .node = make_join(std::move(e->kids[0]), std::move(rr.node), pred,
                            "djoin_right_r"),
          .d_cols = std::move(rr.d_cols)};
    }

    // Left-preserving joins: kLeftOuter, kSemi, kAnti, kNullAwareAnti, kMark,
    // kSingle.
    if (rc) {
      PushResult lr = PushDependentJoin(tmpl, std::move(e->kids[0]), corr_cols,
                                        ctx_memo, guard_throws);
      PushResult rr = PushDependentJoin(tmpl, std::move(e->kids[1]), corr_cols,
                                        ctx_memo, guard_throws);
      if (!lr.node || !rr.node) {
        return {};
      }
      Expr pred = orig_pred
                      ? SubstituteExprCols(orig_pred, corr_cols, lr.d_cols)
                      : nullptr;
      pred = CombinePreds(pred, PairwiseNotDistinct(lr.d_cols, rr.d_cols));
      return PushResult{
          .node = make_join(std::move(lr.node), std::move(rr.node), pred,
                            "djoin_lp_both"),
          .d_cols = std::move(lr.d_cols)};
    }
    PushResult lr = PushDependentJoin(tmpl, std::move(e->kids[0]), corr_cols,
                                      ctx_memo, guard_throws);
    if (!lr.node) {
      return {};
    }
    Expr pred = orig_pred ? SubstituteExprCols(orig_pred, corr_cols, lr.d_cols)
                          : nullptr;
    return PushResult{
        .node = make_join(std::move(lr.node), std::move(e->kids[1]), pred,
                          "djoin_lp_l"),
        .d_cols = std::move(lr.d_cols)};
  }

  if (rd::IsSetOp(op)) {
    const Str d_pfx = NextMagicTag("__djset_") + "_";
    const size_t d_arity = tmpl.DomainArity();
    std::vector<Col> common_d;
    common_d.reserve(d_arity);
    for (size_t i = 0; i < d_arity; ++i) {
      common_d.emplace_back("", d_pfx + std::to_string(i));
    }
    std::vector<NodePtr> new_kids;
    new_kids.reserve(e->kids.size());
    StrVec rels;
    for (NodePtr& br : e->kids) {
      const std::vector<Col> orig_cols = CollectNodeOutputCols(*br, ctx_memo);
      PushResult pr = PushDependentJoin(tmpl, std::move(br), corr_cols,
                                        ctx_memo, guard_throws);
      if (!pr.node) {
        return {};
      }
      std::vector<NamedExpression> align_targets;
      align_targets.reserve(common_d.size() + orig_cols.size());
      for (size_t i = 0; i < common_d.size(); ++i) {
        align_targets.emplace_back(common_d[i].name,
                                   ColumnValueExp(pr.d_cols[i]));
      }
      for (const Col& oc : orig_cols) {
        align_targets.push_back(PassThroughTarget(oc));
      }
      NodePtr aligned =
          MakeUnaryLogicalNode(LE{.operation = LO::kProjection,
                                  .target_list = std::move(align_targets)},
                               std::move(pr.node), "djoin_setop_align");
      rels = rd::UnionRels(rels, aligned->relations);
      new_kids.push_back(std::move(aligned));
    }
    LE sle{.operation = op};
    NodePtr setop = MakeLogicalNode(std::move(sle), std::move(new_kids),
                                    std::move(rels), "djoin_setop");
    return PushResult{.node = std::move(setop), .d_cols = std::move(common_d)};
  }

  // Nested kApply: push outer D into L, rewrite A -> L'.d_cols in R and
  // predicate/guard, leaving the inner kApply ready for immediate top-down
  // unnesting in the same pass.
  PushResult lr =
      PushDependentJoin(tmpl, std::move(e->kids[0]), corr_cols, ctx_memo);
  if (!lr.node) {
    return {};
  }
  if (e->expr.predicate && *e->expr.predicate) {
    e->expr.predicate =
        SubstituteExprCols(*e->expr.predicate, corr_cols, lr.d_cols);
  }
  if (e->expr.demand_guard && *e->expr.demand_guard) {
    e->expr.demand_guard =
        SubstituteExprCols(*e->expr.demand_guard, corr_cols, lr.d_cols);
  }
  SubstituteNodeCols(*e->kids[1], corr_cols, lr.d_cols);
  for (Col& cc : e->expr.correlated_columns) {
    for (size_t i = 0; i < corr_cols.size() && i < lr.d_cols.size(); ++i) {
      if (SameColCi(cc, corr_cols[i])) {
        cc = lr.d_cols[i];
        break;
      }
    }
  }
  e->kids[0] = std::move(lr.node);
  e->relations = rd::UnionRels(e->kids[0]->relations, e->kids[1]->relations);
  e->is_base_group = false;
  return PushResult{.node = std::move(e), .d_cols = std::move(lr.d_cols)};
}

struct DeferredDjoinAnchor {
  plan_ir::CteId cte_id{plan_ir::kInvalidCteId};
  Str cte_name;
  NodePtr producer;
};

void WrapWithDjoinAnchor(NodePtr& target, plan_ir::CteId cid,
                         const Str& cte_name, NodePtr producer) {
  StrVec anchor_rels = target->relations;
  std::vector<NodePtr> akids;
  akids.push_back(std::move(producer));
  akids.push_back(std::move(target));
  target = MakeLogicalNode(
      LE{.operation = LO::kCteAnchor, .cte_name = cte_name, .cte_id = cid},
      std::move(akids), std::move(anchor_rels), "djoin_cte_anchor");
}

// Returns true if `node` contains a consumer of `cte_name` inside the inner
// side of a still-correlated `kApply` (so the caller must wrap above it).
bool ContainsConsumerInApplyInner(
    const LogicalNode& node,  // NOLINT(misc-no-recursion)
    const Str& cte_name, bool in_apply_inner) {
  if (node.expr.operation == LO::kCteConsumer &&
      node.expr.cte_name == cte_name) {
    return in_apply_inner;
  }
  if (node.expr.operation == LO::kApply && node.kids.size() == 2) {
    return (node.kids[0] && ContainsConsumerInApplyInner(
                                *node.kids[0], cte_name, in_apply_inner)) ||
           (node.kids[1] &&
            ContainsConsumerInApplyInner(*node.kids[1], cte_name, true));
  }
  return rg::any_of(node.kids, [&](const NodePtr& k) {
    return k && ContainsConsumerInApplyInner(*k, cte_name, in_apply_inner);
  });
}

void PlaceDeferredAnchor(NodePtr& cur,  // NOLINT(misc-no-recursion)
                         DeferredDjoinAnchor& anchor) {
  if (!cur) {
    return;
  }
  const size_t total = CountDjoinCteConsumers(*cur, anchor.cte_name);
  if (total == 0) {
    return;
  }
  if (cur->expr.operation == LO::kApply && cur->kids.size() == 2 &&
      cur->kids[1] &&
      CountDjoinCteConsumers(*cur->kids[1], anchor.cte_name) > 0) {
    WrapWithDjoinAnchor(cur, anchor.cte_id, anchor.cte_name,
                        std::move(anchor.producer));
    return;
  }
  for (NodePtr& kid : cur->kids) {
    if (!kid) {
      continue;
    }
    if (CountDjoinCteConsumers(*kid, anchor.cte_name) == total) {
      if (ContainsConsumerInApplyInner(*kid, anchor.cte_name, false)) {
        break;
      }
      PlaceDeferredAnchor(kid, anchor);
      return;
    }
  }
  WrapWithDjoinAnchor(cur, anchor.cte_id, anchor.cte_name,
                      std::move(anchor.producer));
}

bool TryPushDependentJoin(NodePtr& node, JoinKind kind,
                          const cascades::Memo* ctx_memo,
                          const DecorrelateOptions& options,
                          const StrSet& outer_bare_synth,
                          std::vector<DeferredDjoinAnchor>* deferred_anchors,
                          bool allow_uncorrelated_guard = false) {
  const LogicalNode& outer = *node->kids[0];
  const LogicalNode& inner = *node->kids[1];
  if (options.demand_guard &&
      (kind == JoinKind::kInner || kind == JoinKind::kAnti ||
       kind == JoinKind::kNullAwareAnti)) {
    return false;
  }
  if (!CanCloneForMagicDomain(outer) ||
      !DemandGuardSafeToDuplicate(ctx_memo, options.demand_guard) ||
      !SubtreeWithinDepth(inner, kMaxUnnestDepth, kMaxSubExprDepth) ||
      SubtreeHasVolatileOrSample(inner) || SubtreeHasQueryOrParam(inner) ||
      SubtreeHasOpaqueOp(inner)) {
    return false;
  }
  const StrSet outer_set(outer.relations.begin(), outer.relations.end());
  const StrSet inner_set(inner.relations.begin(), inner.relations.end());
  std::vector<Col> corr_cols;
  bool ambiguous_bare = false;
  CollectCorrelatedColsFromNode(inner, outer_set, outer_bare_synth, inner_set,
                                ctx_memo, &corr_cols, &ambiguous_bare);
  if (ambiguous_bare) {
    return false;
  }
  const bool uncorrelated_guard = allow_uncorrelated_guard &&
                                  corr_cols.empty() &&
                                  options.demand_guard != nullptr;
  if (corr_cols.empty() && !uncorrelated_guard) {
    return false;
  }
  if (uncorrelated_guard && rd::HasPred(node->expr) &&
      !ExprCannotThrowWithNodes(ctx_memo, outer, inner,
                                *node->expr.predicate)) {
    return false;
  }
  rg::sort(corr_cols, [](const Col& a, const Col& b) {
    const Str as = AsciiToLower(a.schema);
    const Str bs = AsciiToLower(b.schema);
    return as != bs ? as < bs : AsciiToLower(a.name) < AsciiToLower(b.name);
  });
  if (!DomainColsCollationSafe(corr_cols, inner, ctx_memo)) {
    return false;
  }

  const bool exposes_rhs = kind == JoinKind::kInner ||
                           kind == JoinKind::kLeftOuter ||
                           kind == JoinKind::kSingle;
  const bool naa_via_mark =
      kind == JoinKind::kNullAwareAnti && rd::HasPred(node->expr);
  std::vector<Col> outer_cols;
  std::vector<Col> inner_cols;
  if (exposes_rhs || naa_via_mark) {
    outer_cols = CollectNodeOutputCols(outer, ctx_memo);
    if (outer_cols.empty() &&
        !(uncorrelated_guard && outer.expr.operation == LO::kDummyScan)) {
      return false;
    }
    if (exposes_rhs) {
      inner_cols = CollectNodeOutputCols(inner, ctx_memo);
      if (inner_cols.empty() ||
          HasBareInnerOuterNameCollision(outer, inner, ctx_memo)) {
        return false;
      }
    }
  }
  const bool guard_throws = uncorrelated_guard;
  if (!CanPushDependentJoin(inner, corr_cols, ctx_memo, 0, guard_throws)) {
    return false;
  }

  DomainTemplate tmpl{
      .outer = &outer,
      .corr_cols = corr_cols,
      .demand_guard = options.demand_guard,
      .ctx_memo = ctx_memo,
      .cte_registry = options.cte_registry,
      .eliminate_equi_bound = options.demand_guard == nullptr &&
                              SubtreeCannotThrow(inner, ctx_memo),
      .sentinel_domain = uncorrelated_guard,
  };
  NodePtr work_inner = CloneRenamedNode(*node->kids[1], {});
  PushResult pr = PushDependentJoin(tmpl, std::move(work_inner), corr_cols,
                                    ctx_memo, guard_throws);
  if (!pr.node) {
    return false;
  }
  NodePtr shared_prod_node;
  plan_ir::CteId shared_cid = plan_ir::kInvalidCteId;
  if (tmpl.can_share) {
    const size_t consumer_count =
        CountDjoinCteConsumers(*pr.node, tmpl.cte_name);
    if (consumer_count == 1) {
      ReplaceDjoinCteLeafWithInline(pr.node, tmpl);
    } else if (consumer_count >= 2) {
      MagicDomain prod_dom = tmpl.InstantiateInline(tmpl.shared_col_pfx);
      plan_ir::CteMeta meta;
      meta.name = tmpl.cte_name;
      meta.output_schema = tmpl.prod_schema;
      shared_cid = tmpl.cte_registry->Register(std::move(meta));
      PatchDjoinCteId(*pr.node, tmpl.cte_name, shared_cid);
      shared_prod_node =
          MakeUnaryLogicalNode(LE{.operation = LO::kCteProducer,
                                  .output_schema = tmpl.prod_schema,
                                  .cte_name = tmpl.cte_name,
                                  .cte_id = shared_cid},
                               std::move(prod_dom.node), "djoin_cte_prod");
    }
  }
  Expr rejoin_pred = PairwiseNotDistinct(corr_cols, pr.d_cols);
  if (options.demand_guard) {
    rejoin_pred = CombinePreds(WrapIsTrue(options.demand_guard), rejoin_pred);
  }
  rejoin_pred =
      CombinePreds(rejoin_pred, node->expr.predicate.value_or(nullptr));
  StrVec root_rels =
      rd::UnionRels(node->kids[0]->relations, pr.node->relations);
  std::vector<NodePtr> rkids;
  rkids.push_back(std::move(node->kids[0]));
  rkids.push_back(std::move(pr.node));

  auto emit_anchor = [&](NodePtr& target) {
    if (!shared_prod_node) {
      return;
    }
    if (deferred_anchors != nullptr) {
      deferred_anchors->push_back(
          DeferredDjoinAnchor{.cte_id = shared_cid,
                              .cte_name = tmpl.cte_name,
                              .producer = std::move(shared_prod_node)});
      return;
    }
    WrapWithDjoinAnchor(target, shared_cid, tmpl.cte_name,
                        std::move(shared_prod_node));
  };

  // Correlated 3VL NOT IN (`kNullAwareAnti` with predicate) lowers through
  // 3VL `kMark` (all-null-safe correlation hash keys + residual IN predicate
  // tracking per-group UNKNOWN) -> `Selection(NOT mark)` -> `Projection(outer)`
  // so OocHashJoinSink executes exact 3VL semantics in O(N+M).
  if (naa_via_mark) {
    const Str mk_name = NextMagicTag("__naa_mk_");
    LE mle{.operation = LO::kJoin,
           .predicate = std::move(rejoin_pred),
           .join_type = static_cast<uint8_t>(JoinKind::kMark),
           .mark_column = Col("", mk_name),
           .mark_null_aware = true};
    NodePtr mark_join = MakeLogicalNode(std::move(mle), std::move(rkids),
                                        std::move(root_rels), "djoin_naa_mark");
    Expr not_mk =
        UnaryExpressionExp(ColumnValueExp(Col("", mk_name)), UO::kNot);
    NodePtr filtered = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = std::move(not_mk)},
        std::move(mark_join), "djoin_naa_filter");
    std::vector<NamedExpression> proj_targets;
    proj_targets.reserve(outer_cols.size());
    for (const Col& oc : outer_cols) {
      proj_targets.push_back(PassThroughTarget(oc));
    }
    node = MakeUnaryLogicalNode(LE{.operation = LO::kProjection,
                                   .target_list = std::move(proj_targets)},
                                std::move(filtered), "djoin_naa_proj");
    emit_anchor(node);
    return true;
  }

  auto [op, jt] = EncodeJoinOp(kind, rejoin_pred != nullptr);
  LE jle{.operation = op,
         .predicate = std::move(rejoin_pred),
         .join_type = jt,
         .mark_column = node->expr.mark_column,
         .mark_null_aware = options.mark_null_aware};
  NodePtr joined = MakeLogicalNode(std::move(jle), std::move(rkids),
                                   std::move(root_rels), "djoin_rejoin");
  if (exposes_rhs) {
    std::vector<NamedExpression> strip_targets;
    strip_targets.reserve(outer_cols.size() + inner_cols.size());
    for (const Col& oc : outer_cols) {
      strip_targets.push_back(PassThroughTarget(oc));
    }
    for (const Col& ic : inner_cols) {
      strip_targets.push_back(PassThroughTarget(ic));
    }
    joined = MakeUnaryLogicalNode(LE{.operation = LO::kProjection,
                                     .target_list = std::move(strip_targets)},
                                  std::move(joined), "djoin_strip_d");
  }
  emit_anchor(joined);
  node = std::move(joined);
  return true;
}

DecorrelateOptions MergeNodeOptions(const LE& expr,
                                    const DecorrelateOptions& caller_opts) {
  DecorrelateOptions eff = caller_opts;
  if (!eff.demand_guard && expr.demand_guard && *expr.demand_guard) {
    eff.demand_guard = *expr.demand_guard;
  }
  if (!eff.mark_null_aware && expr.mark_null_aware) {
    eff.mark_null_aware = true;
  }
  return eff;
}

void RefreshNodeRelations(LogicalNode& node) {
  if (node.kids.empty()) {
    return;
  }
  if (node.expr.operation == LO::kCteAnchor && node.kids.size() == 2 &&
      node.kids[1]) {
    node.relations = node.kids[1]->relations;
    return;
  }
  StrVec rels;
  for (const NodePtr& kid : node.kids) {
    if (kid) {
      rels = rd::UnionRels(rels, kid->relations);
    }
  }
  node.relations = std::move(rels);
}

bool DecorrelateApplyNodeImpl(
    NodePtr& node, const cascades::Memo* context_memo,
    const DecorrelateOptions& options,
    std::vector<DeferredDjoinAnchor>* deferred_anchors);

size_t DecorrelateTreeTopDown(
    NodePtr& root,  // NOLINT(misc-no-recursion)
    const cascades::Memo* context_memo, const DecorrelateOptions& options,
    size_t depth, std::vector<DeferredDjoinAnchor>* deferred_anchors) {
  if (!root || root->expr.operation == LO::kEmpty || depth > kMaxUnnestDepth) {
    return 0;
  }
  size_t rw = 0;
  if (root->expr.operation == LO::kApply && root->kids.size() == 2) {
    // Unnest any independent kApply inside the outer input first so the outer
    // subtree is D-cloneable before pushing D into the inner subtree.
    const size_t lhs_rw = DecorrelateTreeTopDown(
        root->kids[0], context_memo,
        DecorrelateOptions{.cte_registry = options.cte_registry}, depth + 1,
        deferred_anchors);
    if (lhs_rw > 0) {
      RefreshNodeRelations(*root);
      rw += lhs_rw;
    }
    const DecorrelateOptions eff = MergeNodeOptions(root->expr, options);
    if (DecorrelateApplyNodeImpl(root, context_memo, eff, deferred_anchors)) {
      ++rw;
      // Recurse into the rewritten subtree in the SAME top-down pass so any
      // nested kApply whose outer D was just pushed into its left child is
      // immediately unnested without a second pass.
      const size_t sub_rw = DecorrelateTreeTopDown(
          root, context_memo,
          DecorrelateOptions{.cte_registry = options.cte_registry}, depth + 1,
          deferred_anchors);
      if (sub_rw > 0) {
        RefreshNodeRelations(*root);
        rw += sub_rw;
      }
      return rw;
    }
    // Fail-closed outer kApply: keep any deferred D-join anchors created inside
    // kids[1] scoped strictly beneath root so they cannot hoist above root's
    // outer relation.
    std::vector<DeferredDjoinAnchor> inner_anchors;
    const size_t rhs_rw = DecorrelateTreeTopDown(
        root->kids[1], context_memo,
        DecorrelateOptions{.cte_registry = options.cte_registry}, depth + 1,
        &inner_anchors);
    for (size_t i = inner_anchors.size(); i > 0; --i) {
      PlaceDeferredAnchor(root->kids[1], inner_anchors[i - 1]);
    }
    if (rhs_rw > 0 || !inner_anchors.empty()) {
      RefreshNodeRelations(*root);
      rw += rhs_rw;
    }
    return rw;
  }
  // Do not forward root-specific demand_guard/mark_null_aware into descendants.
  size_t child_rw = 0;
  for (NodePtr& kid : root->kids) {
    child_rw += DecorrelateTreeTopDown(
        kid, context_memo,
        DecorrelateOptions{.cte_registry = options.cte_registry}, depth + 1,
        deferred_anchors);
  }
  if (child_rw > 0) {
    RefreshNodeRelations(*root);
    rw += child_rw;
  }
  return rw;
}

bool DecorrelateApplyNodeImpl(
    NodePtr& node, const cascades::Memo* context_memo,
    const DecorrelateOptions& options,
    std::vector<DeferredDjoinAnchor>* deferred_anchors) {
  if (!node || node->expr.operation != LO::kApply || node->kids.size() != 2 ||
      node->expr.derived_plan != nullptr ||
      node->expr.relational_statement != nullptr) {
    return false;
  }
  const auto& outer = *node->kids[0];
  const auto& inner = *node->kids[1];
  if (!rd::RelsDisjoint(outer.relations, inner.relations) ||
      rd::UnionRels(outer.relations, inner.relations) != node->relations) {
    return false;
  }
  const auto kind_opt = DecodeApplyKind(node->expr.join_type);
  if (!kind_opt.has_value()) {
    return false;
  }
  const JoinKind kind = *kind_opt;
  const DecorrelateOptions eff = MergeNodeOptions(node->expr, options);
  const StrSet outer_set(outer.relations.begin(), outer.relations.end());
  StrSet outer_bare_synth;
  CollectBareSyntheticCols(outer, &outer_bare_synth);
  const StrSet outer_user_names = CollectOuterUserColNames(outer, context_memo);
  if (NodeHasAmbiguousOuterBareRef(inner, outer_user_names, outer_bare_synth,
                                   context_memo)) {
    return false;
  }

  // Redundant LIMIT / TOPN inside EXISTS / NOT EXISTS: for kSemi / kAnti
  // without a demand guard, LIMIT k (k >= 1, OFFSET 0) does not affect
  // existence as long as dropped ORDER BY expressions and the inner subtree
  // cannot throw.
  if ((kind == JoinKind::kSemi || kind == JoinKind::kAnti) &&
      !eff.demand_guard && !rd::HasPred(node->expr) &&
      !node->kids[1]->sample_barrier) {
    LogicalNode& rhs = *node->kids[1];
    const LO rop = rhs.expr.operation;
    if ((rop == LO::kLimit || rop == LO::kTopN) && rhs.kids.size() == 1 &&
        rhs.kids[0] != nullptr && rhs.expr.limit_offset == 0 &&
        rhs.expr.prior_limit_offset == 0 &&
        (!rhs.expr.limit_count.has_value() || *rhs.expr.limit_count >= 1)) {
      Exprs dropped_order;
      NodePtr* base_slot = &rhs.kids[0];
      if (rop == LO::kTopN) {
        for (const auto& t : rhs.expr.target_list) {
          dropped_order.push_back(t.expression);
        }
      } else if ((*base_slot)->expr.operation == LO::kSort &&
                 (*base_slot)->kids.size() == 1 &&
                 (*base_slot)->kids[0] != nullptr) {
        for (const auto& t : (*base_slot)->expr.target_list) {
          dropped_order.push_back(t.expression);
        }
        base_slot = &(*base_slot)->kids[0];
      }
      if (AllSafeForPushdown(context_memo, dropped_order) &&
          SubtreeCannotThrow(**base_slot, context_memo) &&
          !SubtreeHasVolatileOrSample(rhs) && !SubtreeHasQueryOrParam(rhs)) {
        const bool bl = rhs.branch_local;
        const bool sb = rhs.sample_barrier;
        node->kids[1] = std::move(*base_slot);
        node->kids[1]->branch_local = node->kids[1]->branch_local || bl;
        node->kids[1]->sample_barrier = node->kids[1]->sample_barrier || sb;
        node->is_base_group = false;
      }
    }
  }

  // EXISTS / NOT EXISTS over an ungrouped scalar aggregate without HAVING:
  // an ungrouped aggregate always produces exactly 1 row, so EXISTS is
  // unconditionally TRUE and NOT EXISTS is unconditionally FALSE (when the
  // inner subtree cannot throw).
  if ((kind == JoinKind::kSemi || kind == JoinKind::kAnti) &&
      !eff.demand_guard && !rd::HasPred(node->expr) &&
      !node->kids[1]->sample_barrier) {
    const LogicalNode* cand = node->kids[1].get();
    if (cand->expr.operation == LO::kProjection && cand->kids.size() == 1 &&
        cand->kids[0] != nullptr) {
      cand = cand->kids[0].get();
    }
    if (cand->expr.operation == LO::kAggregation &&
        cand->expr.grouping_sets.empty() && cand->expr.partition_by.empty() &&
        !rd::HasPred(cand->expr) && cand->kids.size() == 1 &&
        cand->kids[0] != nullptr &&
        SubtreeCannotThrow(*cand->kids[0], context_memo)) {
      const bool aggs_safe =
          rg::all_of(cand->expr.target_list, [&](const NamedExpression& t) {
            if (!t.expression) {
              return true;
            }
            if (t.expression->Type() == TT::kAggregateExp) {
              const auto& agg = t.expression->AsAggregateExpression();
              return rd::SimpleAgg(agg) &&
                     rd::OneOf(agg.GetType(), AT::kCount, AT::kMin, AT::kMax,
                               AT::kAnyValue) &&
                     (!agg.Child() ||
                      AllSafeForPushdown(context_memo, {agg.Child()}));
            }
            return !rd::ContainsAggregate(t.expression) &&
                   AllSafeForPushdown(context_memo, {t.expression});
          });
      const bool proj_safe =
          cand == node->kids[1].get() ||
          rg::all_of(node->kids[1]->expr.target_list,
                     [&](const NamedExpression& t) {
                       return !t.expression ||
                              AllSafeForPushdown(context_memo, {t.expression});
                     });
      if (aggs_safe && proj_safe) {
        const StrVec rhs_rels = node->kids[1]->relations;
        auto dummy = std::make_unique<LogicalNode>();
        dummy->expr.operation = LO::kDummyScan;
        dummy->relations = rhs_rels;
        dummy->tag_hint = "exists_scalar_agg_dummy:";
        auto [op, jt] = EncodeJoinOp(kind, /*has_pred=*/true);
        node->expr.operation = op;
        node->expr.join_type = jt;
        node->expr.predicate = ConstantValueExp(Value(true));
        node->expr.demand_guard.reset();
        node->expr.mark_null_aware = eff.mark_null_aware;
        node->expr.correlated_columns.clear();
        node->kids[1] = std::move(dummy);
        node->is_base_group = false;
        return true;
      }
    }
  }

  // Case 0: Uncorrelated inner. When `demand_guard` is set, route through Case
  // 2's PushDependentJoin with a 0-or-1-row sentinel domain so empty outer /
  // FALSE-or-NULL guard skips inner evaluation and suppresses errors and >1-row
  // kSingle failures.
  if (!NodeRefsScope(*node->kids[1], outer_set, outer_bare_synth)) {
    if (eff.demand_guard) {
      return TryPushDependentJoin(node, kind, context_memo, eff,
                                  outer_bare_synth, deferred_anchors,
                                  /*allow_uncorrelated_guard=*/true);
    }
    const bool has_pred = rd::HasPred(node->expr);
    auto [op, jt] = EncodeJoinOp(kind, has_pred);
    node->expr.operation = op;
    node->expr.join_type = jt;
    node->expr.demand_guard.reset();
    node->expr.mark_null_aware = eff.mark_null_aware;
    node->expr.correlated_columns.clear();
    node->is_base_group = false;
    return true;
  }

  // Case 1: D-free fast paths.
  if (TryDecorrelateAggregation(node, kind, context_memo, eff,
                                outer_bare_synth)) {
    return true;
  }
  if (TryDecorrelateLimitOrTopN(node, kind, context_memo, eff,
                                outer_bare_synth)) {
    return true;
  }
  if (TryDecorrelateSelection(node, kind, context_memo, eff,
                              outer_bare_synth)) {
    return true;
  }
  if (TryDecorrelateProjectionOverSelection(node, kind, context_memo, eff,
                                            outer_bare_synth)) {
    return true;
  }

  // Case 2: General Neumann (2015 / 2024 / 2025) top-down PushDependentJoin.
  return TryPushDependentJoin(node, kind, context_memo, eff, outer_bare_synth,
                              deferred_anchors);
}

}  // namespace

bool ShouldUseMagicSetDomain(double domain_rows, double inner_rows,
                             double inner_cost, bool inner_volatile,
                             double inner_ndv, double outer_scan_rows) {
  if (inner_volatile || !std::isfinite(domain_rows) ||
      !std::isfinite(inner_rows) || !std::isfinite(inner_cost) ||
      domain_rows <= 0.0 || inner_rows <= 0.0 || inner_cost <= 0.0) {
    return false;
  }
  const double denom =
      (std::isfinite(inner_ndv) && inner_ndv > 0.0) ? inner_ndv : inner_rows;
  const double sel = std::clamp(domain_rows / std::max(1.0, denom), 0.001, 1.0);
  const auto& w = cost_model::kDefaultWeights;
  const double scan_rows =
      (std::isfinite(outer_scan_rows) && outer_scan_rows > 0.0)
          ? outer_scan_rows
          : domain_rows;
  // Extra work of the magic plan, charged with the physical hash weights the
  // implementation rules use: re-scan the outer input into DISTINCT(D),
  // build the semi-join table on D and probe it with every inner row.
  const double magic_extra = (scan_rows * (w.seq_row_scan + w.hash_build_row)) +
                             (domain_rows * w.hash_build_row) +
                             (inner_rows * w.hash_probe_row);
  // Work it saves: the aggregation (`inner_cost`) only sees the `sel` share
  // of inner rows that match D.
  const double saved = (1.0 - sel) * inner_cost;
  return saved > magic_extra;
}

bool DecorrelateApplyNode(NodePtr& node, const cascades::Memo* context_memo,
                          const DecorrelateOptions& options) {
  return DecorrelateApplyNodeImpl(node, context_memo, options, nullptr);
}

size_t DecorrelateTree(NodePtr& root, const cascades::Memo* context_memo,
                       const DecorrelateOptions& options) {
  std::vector<DeferredDjoinAnchor> deferred_anchors;
  const size_t rw =
      DecorrelateTreeTopDown(root, context_memo, options, 0, &deferred_anchors);
  // Place in reverse creation order so an outer anchor referenced inside a
  // later anchor's producer wraps strictly above it.
  for (size_t i = deferred_anchors.size(); i-- > 0;) {
    PlaceDeferredAnchor(root, deferred_anchors[i]);
  }
  return rw;
}

Expression RewriteExprRelsInTree(
    const Expression& expr,
    const std::unordered_map<std::string, std::string>& rel_map) {
  return RewriteExprRels(expr, rel_map);
}

std::unique_ptr<LogicalNode> CloneRenamedLogicalNode(
    const LogicalNode& src,
    const std::unordered_map<std::string, std::string>& rel_map) {
  return CloneRenamedNode(src, rel_map);
}

}  // namespace tinylamb::normalize
