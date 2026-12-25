/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#pragma once

#include <algorithm>
#include <initializer_list>
#include <iterator>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/string_util.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/op_traits.hpp"
#include "expression/rewrite.hpp"
#include "plan/cascades.hpp"

namespace tinylamb::cascades::rule_detail {

template <typename T, typename... Ts>
constexpr bool OneOf(const T& v, const Ts&... xs) {
  return ((v == xs) || ...);
}
template <typename R, typename T>
bool Has(const R& r, const T& v) {
  return std::ranges::find(r, v) != std::ranges::end(r);
}
inline bool HasPred(const LogicalExpression& e) {
  return e.predicate && *e.predicate;
}
inline bool IsCol(const Expression& e) {
  return e && e->Type() == TypeTag::kColumnValue;
}
inline bool IsConst(const Expression& e) {
  return e && e->Type() == TypeTag::kConstantValue;
}
inline const ColumnName& ColOf(const Expression& e) {
  return e->AsColumnValue().GetColumnName();
}
inline const Value& ValOf(const Expression& e) {
  return e->AsConstantValue().GetValue();
}
inline std::string ExprText(const Expression& e) {
  return e ? e->ToString() : std::string("<null>");
}
inline bool IsRangeCmp(BinaryOperation op) {
  return OneOf(op, BinaryOperation::kLessThan, BinaryOperation::kLessThanEquals,
               BinaryOperation::kGreaterThan,
               BinaryOperation::kGreaterThanEquals);
}
inline bool IsSetOp(LogicalOperator op) {
  return OneOf(op, LogicalOperator::kUnion, LogicalOperator::kUnionAll,
               LogicalOperator::kIntersect, LogicalOperator::kIntersectAll,
               LogicalOperator::kExcept, LogicalOperator::kExceptAll);
}
inline std::optional<std::pair<ColumnName, ColumnName>> MatchColEq(
    const Expression& e) {
  if (!e || e->Type() != TypeTag::kBinaryExp) {
    return std::nullopt;
  }
  const auto& b = e->AsBinaryExpression();
  return b.Op() == BinaryOperation::kEquals && IsCol(b.Left()) &&
                 IsCol(b.Right())
             ? std::optional(std::pair{ColOf(b.Left()), ColOf(b.Right())})
             : std::nullopt;
}
inline bool SimpleAgg(const AggregateExpression& a) {
  return !a.NeedsGroupContext() && !a.HasWhereFilter() &&
         !a.HasInnerGroupBy() && a.GetPartialMode() == PartialAggMode::kNone;
}
inline std::unordered_set<std::string> RelSet(
    const std::vector<std::string>& v) {
  return {v.begin(), v.end()};
}
inline bool AllIn(const std::unordered_set<std::string>& a,
                  const std::unordered_set<std::string>& b) {
  return std::ranges::all_of(
      a, [&](const std::string& s) { return b.contains(s); });
}
inline bool Tagged(const Memo& m, GroupId g, std::string_view pfx) {
  return m.Get(g).tag.starts_with(pfx);
}
inline bool OutputMatchesColumn(const NamedExpression& out,
                                const ColumnName& col) {
  if (!out.name.empty()) {
    return out.name == col.ToString();
  }
  return IsCol(out.expression) && ColOf(out.expression) == col;
}
inline bool HasOp(const Memo& m, GroupId gid, LogicalOperator op) {
  return std::ranges::any_of(
      m.Get(gid).expressions,
      [op](const LogicalExpression& e) { return e.operation == op; });
}
inline bool HasScanOf(const Memo& m, GroupId gid, const std::string& rel) {
  return std::ranges::any_of(
      m.Get(gid).expressions, [&](const LogicalExpression& e) {
        return e.operation == LogicalOperator::kScan && e.table == rel;
      });
}
inline void AppendLen(std::string& out, std::string_view text, char sep = ':') {
  AppendInteger(out, text.size());
  out.push_back(sep);
  out.append(text);
}
inline std::optional<bool> NullsAt(const std::vector<std::optional<bool>>& v,
                                   size_t i) {
  return i < v.size() ? v[i] : std::nullopt;
}
inline std::vector<std::string> NormalizeRels(std::vector<std::string> rels) {
  std::ranges::sort(rels);
  const auto [f, l] = std::ranges::unique(rels);
  rels.erase(f, l);
  return rels;
}
inline std::vector<std::string> UnionRels(const std::vector<std::string>& l,
                                          const std::vector<std::string>& r) {
  std::vector<std::string> out;
  std::ranges::set_union(l, r, std::back_inserter(out));
  return out;
}
inline bool RelsDisjoint(const std::vector<std::string>& a,
                         const std::vector<std::string>& b) {
  return std::ranges::none_of(a,
                              [&](const std::string& r) { return Has(b, r); });
}
inline const Column* LookupSchemaCol(const Schema& s, const std::string& name) {
  const int off = s.Offset(ColumnName("", name));
  return off >= 0 ? &s.GetColumn(static_cast<size_t>(off)) : nullptr;
}
inline const Column* LookupMemoCol(const Memo& m, const ColumnName& col) {
  if (col.schema.empty() || col.name.empty()) {
    return nullptr;
  }
  const auto& sc = m.GetTableSchemas();
  const auto it = sc.find(col.schema);
  return it != sc.end() ? LookupSchemaCol(it->second, col.name) : nullptr;
}
inline LogicalExpression MakeLE(LogicalOperator op, std::vector<GroupId> kids,
                                std::optional<Expression> pred = {},
                                std::vector<NamedExpression> tgt = {},
                                Schema sch = {}) {
  return {.operation = op,
          .children = std::move(kids),
          .predicate = std::move(pred),
          .target_list = std::move(tgt),
          .output_schema = std::move(sch)};
}
inline LogicalExpression WithChild(
    LogicalExpression e, GroupId c,
    std::optional<std::vector<NamedExpression>> tgt = std::nullopt) {
  e.children = {c};
  if (tgt) {
    e.target_list = std::move(*tgt);
  }
  return e;
}
inline LogicalExpression WithKids(LogicalExpression e,
                                  std::vector<GroupId> kids) {
  e.children = std::move(kids);
  return e;
}
inline LogicalExpression MakeBin(LogicalOperator op, GroupId l, GroupId r,
                                 std::optional<Expression> p = std::nullopt,
                                 std::vector<NamedExpression> tl = {},
                                 Schema sc = {}, uint8_t jt = 0) {
  return {.operation = op,
          .children = {l, r},
          .predicate = std::move(p),
          .target_list = std::move(tl),
          .join_type = jt,
          .output_schema = std::move(sc)};
}
template <bool NeedPred = false>
void ForEachOp(const Memo& m, GroupId gid, LogicalOperator op, size_t arity,
               auto&& fn) {
  const std::vector<LogicalExpression> cands = m.Get(gid).expressions;
  for (const LogicalExpression& e : cands) {
    if (e.operation == op && (arity == 0 || e.children.size() == arity) &&
        (!NeedPred || HasPred(e))) {
      fn(e);
    }
  }
}

void InsertColumnMatcherNames(std::unordered_set<std::string>& out,
                              const ColumnName& col);
std::string TargetListFingerprint(const std::vector<NamedExpression>& targets);
std::string GroupIdsTag(std::initializer_list<GroupId> ids);
std::string GroupIdsTag(const std::vector<GroupId>& ids);
std::shared_ptr<AggregateExpression> CloneAggregate(
    const AggregateExpression& source, bool distinct,
    const std::optional<Expression>& child_override = std::nullopt);
bool TreeContainsWindowCall(const Expression& expression);
Expression CanonicalizeConjuncts(const Expression& predicate);
void InheritBranchLocal(Memo& memo, GroupId derived, GroupId source);
// Attaches `predicate` (combined with `input`'s existing scan filter) directly
// to a CBO-created derived group `derived` and copies `kScan` expressions from
// `input` when safe (single-relation, no sample_barrier, no subquery). Avoids
// re-running push_selection_into_scan across the Memo.
bool AttachDerivedScanFilter(Memo& memo, GroupId derived, GroupId input,
                             const Expression& predicate);
bool ContainsAggregate(const Expression& expression);
bool ColumnsProvenDifferentType(const Memo& memo, const ColumnName& left,
                                const ColumnName& right);
// Fail-closed equivalence-class compatibility: both columns must resolve in
// `memo`'s registered schemas to the exact same non-composite scalar type,
// signedness, domain, and collation (prevents INT64=DOUBLE=INT64 and mixed
// binary/und:ci transitivity).
inline bool ColumnsProvenSameEcType(const Memo& memo, const ColumnName& left,
                                    const ColumnName& right) {
  const Column* lc = LookupMemoCol(memo, left);
  const Column* rc = LookupMemoCol(memo, right);
  if (lc == nullptr || rc == nullptr ||
      OneOf(lc->Type(), ValueType::kNull, ValueType::kArray,
            ValueType::kStruct)) {
    return false;
  }
  return !ColumnsProvenDifferentType(memo, left, right);
}
// Matches a single-column transferable predicate (ordered comparison, constant
// IN list, constant LIKE, or IS NOT NULL) and invokes `emit(col, is_eq, mk)`
// where `mk(target_col)` rebuilds the predicate on `target_col`. Skips
// predicates containing ParameterSlots.
void ForEachTransferableFilter(
    const Expression& conjunct, bool norm_eq_left,
    const std::function<
        void(const ColumnName&, bool,
             const std::function<Expression(const ColumnName&)>&)>& emit);
bool ColumnHasNonBinaryCollation(const Memo& memo, const ColumnName& col);
bool RelationHasNonBinaryCollation(const Memo& memo,
                                   const std::string& relation);
bool ColumnIsDeclaredNonNull(const Memo& memo, const std::string& relation,
                             const ColumnName& column);
std::string ExpressionIdentity(const Expression& expression);
bool IsMultiplicityInsensitiveAggregate(const AggregateExpression& agg);
Expression StripRedundantDistinctInExpr(  // NOLINT(misc-no-recursion)
    const Expression& expr, bool* changed);
void CollectAggregatesAndValidate(  // NOLINT(misc-no-recursion)
    const Expression& expr, std::vector<const AggregateExpression*>* out,
    bool* ok);
void CollectNonAggregateColumns(  // NOLINT(misc-no-recursion)
    const Expression& expr, std::vector<ColumnName>* cols, bool* ok);
std::optional<Expression> RewriteThroughOutputs(
    const Expression& expr, const std::vector<NamedExpression>& outputs);
std::optional<Expression> ResolveHavingThroughOutputs(
    const Expression& expr, const std::vector<NamedExpression>& outputs);
std::optional<std::string> SingleUniqueKeyEquality(const Memo& memo,
                                                   const Expression& pred,
                                                   const std::string& r1,
                                                   const std::string& r2,
                                                   const std::string& urel);
bool ValuesColumnCompatible(const Column& branch_col, const Column& first_col,
                            const Value* value);
bool HavingConjunctRejectsUnmatchedGroup(const Expression& resolved_conjunct);
bool SafePlannerExpression(const Memo& memo, const Expression& expression);
// Like SafePlannerExpression, but also permits typed ParameterSlots in pure
// comparisons/boolean/null-safe expressions that cannot throw for any runtime
// value matching each slot's validated (ExpectedType, IsUnsigned, IsJson,
// Collation) invariants. Use only for non-duplicating filter pushdown.
bool SafePlannerPushdownExpression(const Memo& memo,
                                   const Expression& expression);
bool GroupSubtreeHasVolatileOrSample(const Memo& memo, GroupId root);
// Extracts sound single-relation disjunctive envelope predicates from a
// cross-relation OR expression (2..64 branches) using exact original
// sub-conjuncts (preserving 3VL/NULL, NaN, and collation). Callers must verify
// `or_expr` itself is pure and non-throwing so dropping rows cannot suppress an
// error or alter volatile evaluation.
std::vector<std::pair<std::string, Expression>> ExtractOrLocalEnvelopes(
    const Expression& or_expr,
    const std::function<bool(const Expression&)>& is_safe_conjunct,
    const std::function<std::optional<std::string>(const Expression&)>&
        single_relation_of);
// Returns true when any conjunct of `filter` (e.g. `col IN (a, b)` produced by
// scalar common-factor extraction, or an equal/narrower `col = ...` OR)
// already enforces an eq-OR envelope `env` over non-null constants.
// `match_unqualified_name` is safe only for a single-relation scan filter.
bool FilterImpliesEqOr(const Expression& filter, const Expression& env,
                       bool match_unqualified_name = false);
std::optional<ValueType> ResolveMemoColumnType(const Memo& memo,
                                               const ColumnName& col);
std::string PredicateTag(const std::optional<Expression>& predicate);
std::optional<std::vector<NamedExpression>> ExprOutputColumns(
    const LogicalExpression& expr);
std::optional<std::vector<NamedExpression>> BranchOutputColumns(
    const Memo& memo, const Group& branch);
// Exact output columns (declared metadata, relation-qualified names) that
// every alternative of `gid` emits, in base-relation order: single-relation
// scan chains (honouring RuleContext scan projections) and inner / outer /
// cross join trees over them. nullopt for anything else (projections,
// aggregates, derived plans, samples). Rules that must pin a positional
// order over commutable joins (UNION ALL branches) project these columns.
std::optional<std::vector<Column>> ResolvePinnedOutputColumns(const Memo& memo,
                                                              GroupId gid);
// SetOperationPlan rebuilds every output column from (name, type, unsigned,
// collation) alone, so only columns carrying nothing else stay lossless
// through a rule-made UNION ALL (no BOOL / sized INT / FLOAT32 / NUMERIC
// precision / length / nested / vector metadata).
bool UnionLosslessColumn(const Column& column);
std::optional<std::vector<std::string>> UnionOutputColumnNames(
    const Memo& memo, const LogicalExpression& union_expr);
std::optional<Expression> RemapUnionExprToBranch(
    const Expression& node, const std::vector<std::string>& union_col_names,
    const std::vector<NamedExpression>& branch_cols, bool require_safe_eval,
    const std::vector<NamedExpression>* allowed_agg_aliases = nullptr);

inline Expression Canon(const auto& v) {
  return CanonicalizeConjuncts(CombineConjuncts(v));
}

struct RuleBuilder {
  Memo& m;
  GroupId g;
  [[nodiscard]] GroupId Derive(const std::vector<std::string>& rels,
                               std::string_view tag, LogicalExpression e,
                               std::initializer_list<GroupId> forbid = {},
                               bool inherit = true) const {
    const GroupId id = Has(e.children, kInvalidGroup)
                           ? kInvalidGroup
                           : m.EnsureDerivedGroup(rels, tag);
    const auto is_forbidden = [&](GroupId cand) {
      if (cand == kInvalidGroup || cand == m.FindGroup(g)) {
        return true;
      }
      for (GroupId f : forbid) {
        if (f != kInvalidGroup && m.FindGroup(f) == cand) {
          return true;
        }
      }
      return false;
    };
    if (is_forbidden(id)) {
      return kInvalidGroup;
    }
    if (inherit) {
      InheritBranchLocal(m, id, g);
    }
    m.AddExpression(id, std::move(e));
    const GroupId cid = m.FindGroup(id);
    return is_forbidden(cid) ? kInvalidGroup : cid;
  }
  [[nodiscard]] GroupId DeriveSel(const std::vector<std::string>& rels,
                                  std::string_view pfx, GroupId c,
                                  const Expression& p,
                                  std::initializer_list<GroupId> forbid = {},
                                  bool inherit = true) const {
    return Derive(rels, std::string(pfx) + GroupIdsTag({c}) + p->ToString(),
                  MakeLE(LogicalOperator::kSelection, {c}, p), forbid, inherit);
  }
  [[nodiscard]] GroupId DeriveBin(const std::vector<std::string>& rels,
                                  std::string_view pfx, LogicalOperator op,
                                  GroupId l, GroupId r,
                                  const std::optional<Expression>& pred,
                                  std::initializer_list<GroupId> forbid = {},
                                  bool inherit = true) const {
    return Derive(rels,
                  std::string(pfx) + GroupIdsTag({l, r}) + PredicateTag(pred),
                  MakeBin(op, l, r, pred), forbid, inherit);
  }
  void Emit(LogicalExpression e) const {
    if (!Has(e.children, kInvalidGroup)) {
      m.AddExpression(g, std::move(e));
    }
  }
};

void RegisterPredicateAndJoinRules(RuleSet& built);
void RegisterAggregateAndDistinctRules(RuleSet& built);

}  // namespace tinylamb::cascades::rule_detail
