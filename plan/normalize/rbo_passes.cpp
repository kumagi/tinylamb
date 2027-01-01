/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/normalize/rbo_passes.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/container_util.hpp"
#include "common/join_kind.hpp"
#include "common/platform/process.hpp"
#include "common/string_util.hpp"
#include "common/value_type.hpp"
#include "executor/detail/cost_model.hpp"
#include "executor/detail/high_utils.hpp"
#include "executor/detail/window_eval.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/op_traits.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/sarg_set.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/cascades_rules_internal.hpp"
#include "plan/normalize/decorrelate.hpp"
#include "plan/output_statistics.hpp"
#include "plan/projection_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/window_plan.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/value.hpp"

namespace tinylamb::normalize {
namespace {

namespace rg = std::ranges;
namespace rd = cascades::rule_detail;
using LO = cascades::LogicalOperator;
using LE = cascades::LogicalExpression;
using LP = cascades::LogicalProperties;
using Memo = cascades::Memo;
using TT = TypeTag;
using BO = BinaryOperation;
using UO = UnaryOperation;
using AT = AggregationType;
using VT = ValueType;
using Expr = Expression;
using OptExpr = std::optional<Expr>;
using Col = ColumnName;
using NE = NamedExpression;
using TVec = std::vector<NE>;
using Str = std::string;
using SV = std::string_view;
using StrVec = std::vector<Str>;
using StrSet = std::unordered_set<Str>;
using NodePtr = std::unique_ptr<LogicalNode>;
using AggVec = std::vector<const AggregateExpression*>;

// Keep larger constant UNNESTs on the lazy runtime path to avoid memo bloat.
enum class ConstTruth : uint8_t { kNotConst, kTrue, kFalseOrNull };
ConstTruth EvalConstPred(const OptExpr& p);

constexpr size_t kConstantUnnestValuesThreshold = 1024;
constexpr size_t kMaxRboExprCacheEntries = 4096;

uint64_t HashStringNonZero(SV s) noexcept {
  const uint64_t h = static_cast<uint64_t>(std::hash<SV>{}(s));
  return h == 0 ? uint64_t{1} : h;
}

const ExpressionRuleSet& Stage1bPredRules() {
  static const ExpressionRuleSet kRules = [] {
    ExpressionRuleSet rs = ExpressionRuleSet::Default();
    rs.Remove("inner_join_not_null_inference");
    // Keep Stage 1b re-simplification restricted to idempotent algebraic,
    // SARG, and constant-folding rules; re-running distribution, factoring, or
    // OR-envelope wrapping inside the loop inflates multi-arm DNF filters into
    // CNF and breaks flat DNF disjunction pushdown.
    rs.Remove("distribute_or_over_and_budgeted");
    rs.Remove("factor_or_common_and");
    rs.Remove("or_scalar_in_envelope");
    return rs;
  }();
  return kRules;
}

const ExpressionRuleSet& Stage1bValueRules() {
  static const ExpressionRuleSet kRules =
      Stage1bPredRules().FilterValueContext();
  return kRules;
}

// Per-PassManager state shared across Stage 1b fixed-point rounds so:
// - expression re-simplification is completely skipped when no prior pass
//   mutated the tree (`dirty == false`),
// - unchanged expression ASTs (under the same `trust_not_null` polarity) are
//   skipped in O(1) without pointer-reuse ABA,
// - rewritten canonical predicate pairs are recorded to prevent A -> B -> A
//   oscillation across rounds, and
// - re-armed one-shot RBO flags (`kRboCteDisjPushed`,
//   `kRboHavingExtremumPushed`) remember all previously pushed keys.
struct RboRoundState {
  bool dirty{false};
  const Memo* schema_memo{nullptr};
  size_t schema_memo_count{0};
  StrSet schema_rels{};
  Schema search_sc{};
  std::unordered_map<const ExpressionBase*, uint8_t> seen_ptrs{};
  std::vector<Expr> pinned_exprs{};
  std::unordered_set<Str> seen_pred_keys{};
  std::unordered_map<const LogicalNode*, StrSet> pushed_cte_disj{};
  std::unordered_map<const LogicalNode*, StrSet> pushed_having_bounds{};
  // RboOptions::snapshot_column_bounds / note_snapshot_proof.
  SnapshotBoundsFn snapshot_bounds{};
  std::function<void()> note_snapshot_proof{};

  void EnsureSchema(const Memo& m, const LogicalNode* root) {
    const auto& schemas = m.GetTableSchemas();
    if (schema_memo != &m || schema_memo_count != schemas.size()) {
      schema_memo = &m;
      schema_memo_count = schemas.size();
      schema_rels.clear();
      search_sc = Schema{};
      StrVec sorted_rels;
      sorted_rels.reserve(schemas.size());
      for (const auto& [rel, _] : schemas) {
        sorted_rels.push_back(rel);
      }
      rg::sort(sorted_rels);
      for (const Str& rel : sorted_rels) {
        const Schema& src = schemas.at(rel);
        std::vector<Column> cols;
        cols.reserve(src.ColumnCount());
        for (size_t i = 0; i < src.ColumnCount(); ++i) {
          Column c = src.GetColumn(i);
          c.Name().schema = rel;
          cols.push_back(std::move(c));
        }
        Schema rel_sc(rel, std::move(cols));
        search_sc = search_sc.ColumnCount() == 0 ? std::move(rel_sc)
                                                 : (search_sc + rel_sc);
        schema_rels.insert(rel);
      }
    }
    if (root == nullptr || schemas.empty()) {
      return;
    }
    // Also register cloned scan aliases (e.g. decorrelation's `$djoin_*`) so
    // newly synthesized predicates over them can be simplified with exact
    // column metadata.
    std::vector<std::pair<Str, Str>> extra;
    auto collect = [&](auto& self, const LogicalNode& n) -> void {
      if (n.expr.operation == LO::kScan && n.relations.size() == 1 &&
          !n.expr.table.empty() && !schema_rels.contains(n.relations[0]) &&
          schemas.contains(n.expr.table)) {
        extra.emplace_back(n.relations[0], n.expr.table);
        schema_rels.insert(n.relations[0]);
      }
      for (const NodePtr& k : n.kids) {
        if (k) {
          self(self, *k);
        }
      }
    };
    collect(collect, *root);
    if (extra.empty()) {
      return;
    }
    rg::sort(extra);
    for (const auto& [alias, base] : extra) {
      const Schema& src = schemas.at(base);
      std::vector<Column> cols;
      cols.reserve(src.ColumnCount());
      for (size_t i = 0; i < src.ColumnCount(); ++i) {
        Column c = src.GetColumn(i);
        c.Name().schema = alias;
        cols.push_back(std::move(c));
      }
      Schema rel_sc(alias, std::move(cols));
      search_sc = search_sc.ColumnCount() == 0 ? std::move(rel_sc)
                                               : (search_sc + rel_sc);
    }
  }

  void MarkSeenPtr(const Expr& e, uint8_t bit) {
    if (!e) {
      return;
    }
    auto it = seen_ptrs.find(e.get());
    if (it != seen_ptrs.end()) {
      it->second |= bit;
      return;
    }
    if (pinned_exprs.size() < kMaxRboExprCacheEntries) {
      pinned_exprs.push_back(e);
      seen_ptrs.emplace(e.get(), bit);
    }
  }

  void MarkSeenKey(const Str& key) {
    if (seen_pred_keys.size() < kMaxRboExprCacheEntries) {
      seen_pred_keys.insert(key);
    }
  }
};

bool Stage1bSubtreeHasNullableSource(
    const LogicalNode* node) {  // NOLINT(misc-no-recursion)
  if (node == nullptr) {
    return false;
  }
  const LO op = node->expr.operation;
  if (rd::OneOf(op, LO::kOuterJoin, LO::kApply, LO::kCteConsumer,
                LO::kDerivedPlan, LO::kValues, LO::kUnnest,
                LO::kRecursiveCte) ||
      rd::IsSetOp(op) ||
      (op == LO::kJoin &&
       (node->expr.join_type == static_cast<uint8_t>(JoinKind::kSingle) ||
        node->expr.join_type == static_cast<uint8_t>(JoinKind::kMark)))) {
    return true;
  }
  return rg::any_of(node->kids, [](const NodePtr& k) {
    return Stage1bSubtreeHasNullableSource(k.get());
  });
}

bool Stage1bSubtreeCanIntroduceOrRenameCols(
    const LogicalNode* node) {  // NOLINT(misc-no-recursion)
  if (node == nullptr) {
    return false;
  }
  const LO op = node->expr.operation;
  if (rd::OneOf(op, LO::kProjection, LO::kAggregation, LO::kWindow, LO::kUnnest,
                LO::kCteConsumer, LO::kDerivedPlan, LO::kValues,
                LO::kRecursiveCte, LO::kApply) ||
      rd::IsSetOp(op) ||
      (op == LO::kJoin &&
       (node->expr.join_type == static_cast<uint8_t>(JoinKind::kMark) ||
        node->expr.join_type == static_cast<uint8_t>(JoinKind::kSingle))) ||
      (op == LO::kDistinct && !node->expr.target_list.empty())) {
    return true;
  }
  return rg::any_of(node->kids, [](const NodePtr& k) {
    return Stage1bSubtreeCanIntroduceOrRenameCols(k.get());
  });
}

size_t SimplifyDirtyTreeExpressionsRec(
    LogicalNode* node,  // NOLINT(misc-no-recursion)
    const Schema& search_sc, bool inside_nullable, RboRoundState& state) {
  if (node == nullptr || node->sample_barrier ||
      node->expr.operation == LO::kEmpty) {
    return 0;
  }
  const LO op = node->expr.operation;
  const bool local_nullable =
      inside_nullable || Stage1bSubtreeHasNullableSource(node);
  const bool pred_trust_nn =
      !local_nullable && op != LO::kOuterJoin &&
      !(op == LO::kJoin &&
        (node->expr.join_type == static_cast<uint8_t>(JoinKind::kSingle) ||
         node->expr.join_type == static_cast<uint8_t>(JoinKind::kMark)));
  // Null-aware anti and 3VL mark joins observe FALSE vs UNKNOWN distinctly, so
  // their join predicates must be simplified under value-context rules only.
  const bool three_valued_join =
      (op == LO::kAntiJoin &&
       node->expr.join_type ==
           static_cast<uint8_t>(JoinKind::kNullAwareAnti)) ||
      (op == LO::kJoin &&
       node->expr.join_type == static_cast<uint8_t>(JoinKind::kMark) &&
       node->expr.mark_null_aware);
  std::optional<bool> can_rename_opt;
  auto can_rename = [&]() -> bool {
    if (!can_rename_opt.has_value()) {
      can_rename_opt = Stage1bSubtreeCanIntroduceOrRenameCols(node);
    }
    return *can_rename_opt;
  };
  // An unqualified column is safe to rewrite against `search_sc` only when no
  // operator in this subtree can introduce/rename columns, every relation in
  // `node->relations` is present in `search_sc`, and the name uniquely matches
  // a single column in `search_sc` belonging to `node->relations` (preventing
  // alias shadowing and first-match lookup against unrelated tables).
  auto unqualified_in_scope = [&](const Str& name) -> bool {
    if (name.empty() || node->relations.empty() || can_rename()) {
      return false;
    }
    if (!rg::all_of(node->relations, [&](const Str& r) {
          return state.schema_rels.contains(r);
        })) {
      return false;
    }
    size_t matches = 0;
    SV matched_rel{};
    for (size_t i = 0; i < search_sc.ColumnCount(); ++i) {
      const Col& sc_col = search_sc.GetColumn(i).Name();
      if (IdentifierEquals(sc_col.name, name)) {
        matched_rel = sc_col.schema;
        if (++matches > 1) {
          return false;
        }
      }
    }
    return matches == 1 && !matched_rel.empty() &&
           rg::any_of(node->relations, [&](const Str& r) {
             return IdentifierEquals(r, matched_rel);
           });
  };

  auto rewrite_pred = [&](Expr& e, bool preserve_base_group,
                          bool value_ctx) -> bool {
    if (!e || ExpressionContainsQuery(e) || rd::TreeContainsWindowCall(e) ||
        rd::ContainsAggregate(e)) {
      return false;
    }
    const uint8_t ctx_bit = static_cast<uint8_t>((pred_trust_nn ? 2U : 1U)
                                                 << (value_ctx ? 2U : 0U));
    const SV key_prefix = value_ctx ? (pred_trust_nn ? "v1:" : "v0:")
                                    : (pred_trust_nn ? "p1:" : "p0:");
    if (const auto it = state.seen_ptrs.find(e.get());
        it != state.seen_ptrs.end() && (it->second & ctx_bit) != 0) {
      return false;
    }
    for (const Col& c : e->TouchedColumns()) {
      if (c.name == "*") {
        state.MarkSeenPtr(e, ctx_bit);
        return false;
      }
      if (c.schema.empty()) {
        if (!unqualified_in_scope(c.name)) {
          // Do not memoize `e`: rejection depends on local scope/aliasing, and
          // the same Expr pointer may appear elsewhere without shadowing.
          return false;
        }
        continue;
      }
      if (search_sc.Offset(c) < 0) {
        return false;
      }
    }
    const Expr before_canon = rd::CanonicalizeConjuncts(e);
    const Str before_id =
        rd::ExpressionIdentity(before_canon ? before_canon : e);
    const Str before_key = Str(key_prefix) + before_id;
    if (state.seen_pred_keys.contains(before_key)) {
      state.MarkSeenPtr(e, ctx_bit);
      return false;
    }
    const ScopedActiveRewriteSchema guard(&search_sc, pred_trust_nn);
    const ExpressionRuleSet& rules =
        value_ctx ? Stage1bValueRules() : Stage1bPredRules();
    ExpressionRewriter pred_rw(rules);
    pred_rw.set_schema(&search_sc, pred_trust_nn);
    auto rw_or = pred_rw.TryRewrite(
        e, value_ctx ? RewriteContext::kValue : RewriteContext::kPredicate);
    if (!rw_or.HasValue() || !rw_or.Value()) {
      state.MarkSeenPtr(e, ctx_bit);
      state.MarkSeenKey(before_key);
      return false;
    }
    Expr typed = RewriteTypedArithmetic(rw_or.Value(), search_sc);
    if (!typed) {
      state.MarkSeenPtr(e, ctx_bit);
      state.MarkSeenKey(before_key);
      return false;
    }
    const Expr after_canon = rd::CanonicalizeConjuncts(typed);
    const Str after_id =
        rd::ExpressionIdentity(after_canon ? after_canon : typed);
    state.MarkSeenPtr(e, ctx_bit);
    state.MarkSeenKey(before_key);
    if (after_id == before_id) {
      return false;
    }
    state.MarkSeenPtr(typed, ctx_bit);
    state.MarkSeenKey(Str(key_prefix) + after_id);
    e = std::move(typed);
    if (!preserve_base_group) {
      node->is_base_group = false;
    }
    return true;
  };

  size_t rw = 0;
  // Preserve `is_base_group` when simplifying a non-empty `scan_filter` on a
  // non-branch-local leaf (matching `MergeFilterIntoScanSlot`) so
  // `ImportLogicalTreeIntoMemo` can still merge strengthened filters into the
  // untagged base scan group when `allow_strengthen_base_scans` is set.
  if (node->scan_filter &&
      rewrite_pred(node->scan_filter,
                   !node->branch_local &&
                       (op == LO::kScan ||
                        (op == LO::kDerivedPlan && node->expr.derived_plan)),
                   /*value_ctx=*/false)) {
    if (EvalConstPred(node->scan_filter) == ConstTruth::kTrue) {
      node->scan_filter.reset();
      node->is_base_group = false;
    }
    ++rw;
  }
  if (node->expr.predicate && *node->expr.predicate &&
      rd::OneOf(op, LO::kSelection, LO::kJoin, LO::kOuterJoin, LO::kSemiJoin,
                LO::kAntiJoin) &&
      rewrite_pred(*node->expr.predicate, /*preserve_base_group=*/false,
                   three_valued_join)) {
    ++rw;
  }
  for (size_t i = 0; i < node->kids.size(); ++i) {
    const bool kid_nullable =
        inside_nullable ||
        (op == LO::kOuterJoin && ((node->expr.join_type == 0 && i == 1) ||
                                  (node->expr.join_type == 1 && i == 0) ||
                                  node->expr.join_type == 2)) ||
        (op == LO::kJoin &&
         (node->expr.join_type == static_cast<uint8_t>(JoinKind::kSingle) ||
          node->expr.join_type == static_cast<uint8_t>(JoinKind::kMark)) &&
         i == 1);
    rw += SimplifyDirtyTreeExpressionsRec(node->kids[i].get(), search_sc,
                                          kid_nullable, state);
  }
  return rw;
}

size_t SimplifyDirtyTreeExpressions(const Memo& m, LogicalNode* root,
                                    RboRoundState& state) {
  if (root == nullptr || m.GetTableSchemas().empty()) {
    return 0;
  }
  state.EnsureSchema(m, root);
  if (state.search_sc.ColumnCount() == 0) {
    return 0;
  }
  return SimplifyDirtyTreeExpressionsRec(root, state.search_sc,
                                         /*inside_nullable=*/false, state);
}

const Memo& ContextMemo(const LogicalTree& tree) {
  static const Memo kEmptyMemo;
  return tree.context_memo != nullptr ? *tree.context_memo : kEmptyMemo;
}

// Lazy per-pass cache of LogicalProperties computed through the single
// canonical Memo::DeriveLogicalProperties implementation.
class PropCache {
 public:
  PropCache(const LogicalTree& tree, const Memo& memo)
      : tree_(tree), memo_(memo) {}

  const LP& Get(const LogicalNode& node) {
    if (!valid_) {
      props_ = tree_.root != nullptr
                   ? ComputeLogicalTreeProperties(*tree_.root, memo_)
                   : std::unordered_map<const LogicalNode*, LP>{};
      valid_ = true;
    }
    const auto it = props_.find(&node);
    return it != props_.end() ? it->second : kEmpty_;
  }

  void Invalidate() {
    props_.clear();
    valid_ = false;
  }

 private:
  static inline const LP kEmpty_{};
  const LogicalTree& tree_;
  const Memo& memo_;
  std::unordered_map<const LogicalNode*, LP> props_{};
  bool valid_{false};
};

ConstTruth EvalConstPred(const OptExpr& p) {
  if (!p || ContainsParameterSlot(*p)) {
    return ConstTruth::kNotConst;
  }
  const Expr* cur = &*p;
  bool saw_cast = false;
  while (*cur && (*cur)->Type() == TT::kCastExp) {
    saw_cast = true;
    cur = &(*cur)->AsCastExpression().Child();
  }
  if (!*cur || !rd::IsConst(*cur)) {
    return ConstTruth::kNotConst;
  }
  const Value& v = rd::ValOf(*cur);
  // CAST/SAFE_CAST of SQL NULL unconditionally yields NULL (never throws).
  if (saw_cast) {
    return v.IsNull() ? ConstTruth::kFalseOrNull : ConstTruth::kNotConst;
  }
  return (!v.IsNull() && v.Truthy()) ? ConstTruth::kTrue
                                     : ConstTruth::kFalseOrNull;
}

bool SameColRef(const Col& a, const Col& b) {
  return (a.schema.empty() || b.schema.empty()
              ? (a.schema.empty() && b.schema.empty())
              : IdentifierEquals(a.schema, b.schema)) &&
         IdentifierEquals(a.name, b.name);
}

// Like `rd::SafePlannerExpression`, but resolves columns strictly through `m`
// without falling back to the thread-local active rewrite schema (`CurS()`),
// which concatenates all base tables and can mis-type bare output columns or
// shadowed aliases (e.g. `__gw_agg_0` or `MAX(s) AS d`).
bool SafeMemoExpression(const Memo& m, const Expr& e) {
  if (!e) {
    return false;
  }
  const EffectSummary eff =
      SummarizeEffects(e, [&](const Col& col) -> const Column* {
        return col.name == "*" ? nullptr : rd::LookupMemoCol(m, col);
      });
  return eff.IsPure() && !eff.has_param_slot && !eff.may_throw;
}

bool ExprHasBareColumn(const Expr& e) {
  return e && rg::any_of(e->TouchedColumns(),
                         [](const Col& c) { return c.schema.empty(); });
}

bool SafeMemoPushdownExpression(const Memo& m, const Expr& e) {
  return SafeMemoExpression(m, e) ||
         (e && ContainsParameterSlot(e) && !ExprHasBareColumn(e) &&
          rd::SafePlannerPushdownExpression(m, e));
}

std::vector<Col> ExtractCols(const std::vector<Expr>& exprs) {
  std::vector<Col> out;
  for (const Expr& e : exprs) {
    if (rd::IsCol(e)) {
      out.push_back(rd::ColOf(e));
    }
  }
  return out;
}

bool HasColRef(const std::vector<Col>& cols, const Col& tgt) {
  return rg::any_of(cols, [&](const Col& c) { return SameColRef(tgt, c); });
}

bool MatchesGroupKey(const Expr& k, const Expr& p) {
  if (!k || !p) {
    return false;
  }
  if (rd::IsCol(k) && rd::IsCol(p)) {
    const Col& kc = rd::ColOf(k);
    const Col& pc = rd::ColOf(p);
    return kc == pc ||
           ((kc.schema.empty() || pc.schema.empty()) && kc.name == pc.name);
  }
  return k.get() == p.get() || k->ToString() == p->ToString();
}

void PropagateFlags(LogicalNode& dst, bool branch_local, bool sample_barrier) {
  if (branch_local) {
    dst.branch_local = true;
    dst.is_base_group = false;
  }
  if (sample_barrier) {
    dst.sample_barrier = true;
  }
}

NodePtr MakeEmpty(NodePtr child, bool branch_local = false,
                  bool sample_barrier = false) {
  const bool bl = branch_local || (child != nullptr && child->branch_local);
  const bool sb = sample_barrier || (child != nullptr && child->sample_barrier);
  NodePtr out = MakeUnaryLogicalNode(LE{.operation = LO::kEmpty},
                                     std::move(child), "empty");
  out->branch_local = bl;
  out->sample_barrier = sb;
  return out;
}

NodePtr MakeSelNode(NodePtr child, Expr pred, Str tag_hint = "sel",
                    bool branch_local = false, TVec tl = {}, Schema sc = {}) {
  const bool bl = branch_local || (child != nullptr && child->branch_local);
  NodePtr out =
      MakeUnaryLogicalNode(rd::MakeLE(LO::kSelection, {}, std::move(pred),
                                      std::move(tl), std::move(sc)),
                           std::move(child), std::move(tag_hint));
  out->branch_local = bl;
  return out;
}

NodePtr MakeLimitNode(NodePtr child, std::optional<size_t> count, size_t offset,
                      Str tag_hint = "limit", bool branch_local = false,
                      size_t prior_offset = 0) {
  const bool bl = branch_local || (child != nullptr && child->branch_local);
  LE le{.operation = LO::kLimit,
        .limit_count = count,
        .limit_offset = offset,
        .prior_limit_offset = prior_offset};
  NodePtr out = MakeUnaryLogicalNode(std::move(le), std::move(child),
                                     std::move(tag_hint));
  out->branch_local = bl;
  return out;
}

LE MakeTopNExpr(const LE& src, std::optional<size_t> count, size_t offset,
                bool ties, size_t prior = 0, Schema sc = {},
                std::optional<TVec> keys = std::nullopt) {
  return {.operation = LO::kTopN,
          .target_list = std::move(keys).value_or(src.target_list),
          .sort_ascending = src.sort_ascending,
          .sort_nulls_first = src.sort_nulls_first,
          .limit_count = count,
          .limit_offset = offset,
          .prior_limit_offset = prior,
          .with_ties = ties,
          .output_schema = std::move(sc)};
}

std::vector<NodePtr> PairKids(NodePtr a, NodePtr b) {
  std::vector<NodePtr> kids;
  kids.reserve(2);
  kids.push_back(std::move(a));
  kids.push_back(std::move(b));
  return kids;
}

const Schema* FindSchemaByKeyOrName(const Memo& m, const Str& rel) {
  const auto& schemas = m.GetTableSchemas();
  if (const auto it = schemas.find(rel); it != schemas.end()) {
    return &it->second;
  }
  const auto it = rg::find_if(
      schemas, [&](const auto& kv) { return kv.second.Name() == rel; });
  return it == schemas.end() ? nullptr : &it->second;
}

TVec SchemaToTargets(const Schema& s, SV def_schema = {}) {
  TVec cols;
  cols.reserve(s.ColumnCount());
  for (size_t i = 0; i < s.ColumnCount(); ++i) {
    Col cn = s.GetColumn(i).Name();
    if (cn.schema.empty() && !def_schema.empty()) {
      cn.schema = Str(def_schema);
    }
    cols.emplace_back(cn.name, ColumnValueExp(cn));
  }
  return cols;
}

std::optional<TVec> NodeOutputColumns(const Memo& m, const LogicalNode& node,
                                      bool allow_schema_name_fallback = false) {
  if (auto out = rd::ExprOutputColumns(node.expr)) {
    return out;
  }
  if (node.relations.size() == 1) {
    const auto& sc = m.GetTableSchemas();
    if (const auto it = sc.find(node.relations[0]); it != sc.end()) {
      return SchemaToTargets(it->second, node.relations[0]);
    }
    if (allow_schema_name_fallback) {
      if (const Schema* s = FindSchemaByKeyOrName(m, node.relations[0])) {
        return SchemaToTargets(*s, node.relations[0]);
      }
    }
  }
  return std::nullopt;
}

std::optional<StrVec> NodeUnionOutputNames(
    const Memo& m, const LogicalNode& setop,
    bool allow_schema_name_fallback = false) {
  std::optional<TVec> src;
  if (setop.expr.output_schema.ColumnCount() > 0) {
    src = SchemaToTargets(setop.expr.output_schema);
  } else if (!setop.expr.target_list.empty()) {
    src = setop.expr.target_list;
  } else if (!setop.kids.empty() && setop.kids[0] != nullptr) {
    src = NodeOutputColumns(m, *setop.kids[0], allow_schema_name_fallback);
  }
  if (!src) {
    return std::nullopt;
  }
  StrVec out;
  out.reserve(src->size());
  for (const NE& t : *src) {
    out.push_back(t.name);
  }
  return out;
}

// Mirrors implementation_rules.cpp CollectAntiRelations: walks only through
// kSelection to find right-side relations of an immediately underlying
// kAntiJoin whose dropped columns rely on TryFoldAntiTargets in an enclosing
// kProjection/kAggregation.
void CollectDirectAntiRightRels(const LogicalNode& node, StrSet* out) {
  const LogicalNode* cur = &node;
  while (cur != nullptr && cur->expr.operation == LO::kSelection &&
         cur->kids.size() == 1) {
    cur = cur->kids[0].get();
  }
  if (cur != nullptr && cur->expr.operation == LO::kAntiJoin &&
      cur->kids.size() == 2 && cur->kids[1] != nullptr) {
    for (const Str& r : cur->kids[1]->relations) {
      out->insert(r);
    }
  }
}

bool ExprTouchesRels(const Expr& e, const StrSet& rels) {
  if (!e || rels.empty()) {
    return false;
  }
  return rg::any_of(e->TouchedColumns(), [&](const Col& c) {
    return !c.schema.empty() && rels.contains(c.schema);
  });
}

bool TargetsTouchRels(const TVec& targets, const StrSet& rels) {
  return !rels.empty() && rg::any_of(targets, [&](const NE& t) {
    return ExprTouchesRels(t.expression, rels);
  });
}

bool SubtreeBlocksScanPush(
    const LogicalNode& node) {  // NOLINT(misc-no-recursion)
  if (node.sample_barrier) {
    return true;
  }
  const LO op = node.expr.operation;
  if (rd::OneOf(op, LO::kOuterJoin, LO::kAntiJoin, LO::kWindow,
                LO::kAggregation, LO::kLimit, LO::kTopN, LO::kSample,
                LO::kVectorSearch, LO::kUnion, LO::kUnionAll, LO::kIntersect,
                LO::kIntersectAll, LO::kExcept, LO::kExceptAll,
                LO::kRecursiveCte, LO::kApply, LO::kUnnest, LO::kEmpty,
                LO::kCteAnchor, LO::kCteProducer) ||
      (op == LO::kCteConsumer && !node.kids.empty()) ||
      (op == LO::kJoin && node.expr.join_type != 0)) {
    return true;
  }
  for (const auto& kid : node.kids) {
    if (kid != nullptr && SubtreeBlocksScanPush(*kid)) {
      return true;
    }
  }
  return false;
}

// Only shared-CTE kDerivedPlan leaves apply Group::filter (via SelectionPlan
// in plan/implementation_rules.cpp); non-shared derived plans ignore it.
bool IsSharedCteDerivedPlan(const LE& e) {
  return e.operation == LO::kDerivedPlan && e.derived_plan &&
         e.derived_plan->NodeKind() == PlanKind::kRelationRename &&
         static_cast<const RelationRenamePlan*>(e.derived_plan.get())
             ->IsSharedCte();
}

bool IsFilterableLeaf(const LogicalNode& n) {
  return n.expr.operation == LO::kScan || IsSharedCteDerivedPlan(n.expr) ||
         (n.expr.operation == LO::kCteConsumer && n.kids.empty());
}

// Finds the unique single-relation kScan (or shared-CTE kDerivedPlan /
// kCteConsumer leaf) node for `rel` reachable purely through
// row-preserving/filtering inner operators (never through kProjection or the
// right side of kSemiJoin). Returns nullptr if absent or ambiguous.
void FindScanNodeSlot(NodePtr& node,
                      const Str& rel,  // NOLINT(misc-no-recursion)
                      NodePtr** found, bool* ambiguous) {
  if (!node || *ambiguous || node->sample_barrier) {
    return;
  }
  const LO op = node->expr.operation;
  if (IsFilterableLeaf(*node)) {
    if (node->relations.size() == 1 && node->relations[0] == rel) {
      if (*found != nullptr) {
        *ambiguous = true;
      } else {
        *found = &node;
      }
    }
    return;
  }
  if (rd::OneOf(op, LO::kJoin, LO::kCrossJoin)) {
    if (op == LO::kJoin && node->expr.join_type != 0) {
      return;
    }
    for (auto& kid : node->kids) {
      FindScanNodeSlot(kid, rel, found, ambiguous);
    }
  } else if (op == LO::kSemiJoin && !node->kids.empty()) {
    FindScanNodeSlot(node->kids[0], rel, found, ambiguous);
  } else if (rd::OneOf(op, LO::kSelection, LO::kSort, LO::kDistinct) &&
             node->kids.size() == 1) {
    FindScanNodeSlot(node->kids[0], rel, found, ambiguous);
  }
}

NodePtr* LookupUniqueScanSlot(NodePtr& root, const Str& rel) {
  NodePtr* found = nullptr;
  bool ambiguous = false;
  FindScanNodeSlot(root, rel, &found, &ambiguous);
  return ambiguous ? nullptr : found;
}

enum class MergeScanResult : uint8_t {
  kRejected,
  kUnchanged,
  kMerged,
  kFoldedFalse,
};

Expr QualifyConjunct(const Memo& m, const StrVec& rels, const Expr& conjunct);

struct ConstEqSet {
  Str col_key;
  StrSet vals;
  uint8_t rank{2};  // 0 = single '=', 1 = IN, 2 = multi-branch OR.
};

// Matches `col = c1 [OR col = c2 ...]` or `col IN (c1, c2, ...)` when every
// constant is non-null and not a ParameterSlot. Excluding NULL preserves exact
// 3VL (FALSE vs NULL) even if a throwing conjunct follows this safe run.
std::optional<ConstEqSet> ExtractNonNullConstEqSet(const Expr& e) {
  if (!e) {
    return std::nullopt;
  }
  const auto col_name = [](const Expr& c) -> Str {
    return (c && c->Type() == TT::kColumnValue)
               ? c->AsColumnValue().GetColumnName().name
               : Str{};
  };
  const auto is_non_null_const = [](const Expr& v) {
    return v && v->Type() == TT::kConstantValue && !ContainsParameterSlot(v) &&
           !v->AsConstantValue().GetValue().IsNull();
  };
  if (e->Type() == TT::kInExp) {
    const auto& in = e->AsInExpression();
    const Str ck = col_name(in.child_);
    if (ck.empty() || in.list_.empty()) {
      return std::nullopt;
    }
    ConstEqSet out{.col_key = ck, .vals = {}, .rank = 1};
    out.vals.reserve(in.list_.size());
    for (const Expr& item : in.list_) {
      if (!is_non_null_const(item)) {
        return std::nullopt;
      }
      out.vals.insert(rd::ExpressionIdentity(item));
    }
    return out;
  }
  const auto disjs = SplitDisjuncts(e);
  if (disjs.empty()) {
    return std::nullopt;
  }
  ConstEqSet out{.col_key = {},
                 .vals = {},
                 .rank = static_cast<uint8_t>(disjs.size() == 1 ? 0 : 2)};
  out.vals.reserve(disjs.size());
  for (const Expr& d : disjs) {
    if (!d || d->Type() != TT::kBinaryExp ||
        d->AsBinaryExpression().Op() != BO::kEquals) {
      return std::nullopt;
    }
    const auto& b = d->AsBinaryExpression();
    Str ck;
    const Expr* val = nullptr;
    if (b.Left() && b.Left()->Type() == TT::kColumnValue &&
        is_non_null_const(b.Right())) {
      ck = col_name(b.Left());
      val = &b.Right();
    } else if (b.Right() && b.Right()->Type() == TT::kColumnValue &&
               is_non_null_const(b.Left())) {
      ck = col_name(b.Right());
      val = &b.Left();
    } else {
      return std::nullopt;
    }
    if (ck.empty() || (!out.col_key.empty() && out.col_key != ck)) {
      return std::nullopt;
    }
    out.col_key = std::move(ck);
    out.vals.insert(rd::ExpressionIdentity(*val));
  }
  return out;
}

// Drops subsumed single-column `=` / `IN` / eq-`OR` conjuncts within each
// contiguous non-throwing, pure run of a single-relation scan filter (keeping
// the stricter set, or `=` > `IN` > multi-branch `OR` on equal literal sets).
Expr DropSubsumedScanEqOr(const Memo& m, const StrVec& rels, const Expr& pred) {
  auto cs = SplitConjuncts(pred);
  if (cs.size() < 2) {
    return pred;
  }
  const auto is_safe = [&](const Expr& c) {
    if (!c) {
      return false;
    }
    const bool unqual = rg::any_of(
        c->TouchedColumns(), [](const Col& x) { return x.schema.empty(); });
    const Expr q = unqual ? QualifyConjunct(m, rels, c) : c;
    return q != nullptr && rd::SafePlannerPushdownExpression(m, q);
  };
  std::vector<uint8_t> drop(cs.size(), 0);
  bool any_dropped = false;
  for (size_t lo = 0; lo < cs.size();) {
    if (!is_safe(cs[lo])) {
      ++lo;
      continue;
    }
    size_t hi = lo + 1;
    while (hi < cs.size() && is_safe(cs[hi])) {
      ++hi;
    }
    if (hi - lo >= 2) {
      std::vector<std::optional<ConstEqSet>> sets(hi - lo);
      size_t count = 0;
      for (size_t k = lo; k < hi; ++k) {
        sets[k - lo] = ExtractNonNullConstEqSet(cs[k]);
        if (sets[k - lo].has_value()) {
          ++count;
        }
      }
      if (count >= 2) {
        for (size_t i = lo; i < hi; ++i) {
          const auto& si = sets[i - lo];
          if (!si.has_value()) {
            continue;
          }
          for (size_t j = lo; j < hi; ++j) {
            if (i == j || drop[j] != 0 || !sets[j - lo].has_value()) {
              continue;
            }
            const auto& sj = *sets[j - lo];
            if (sj.col_key != si->col_key || sj.vals.size() > si->vals.size() ||
                !rg::all_of(sj.vals, [&](const Str& v) {
                  return si->vals.contains(v);
                })) {
              continue;
            }
            if (sj.vals.size() < si->vals.size() || sj.rank < si->rank ||
                (sj.rank == si->rank && j < i)) {
              drop[i] = 1;
              any_dropped = true;
              break;
            }
          }
        }
      }
    }
    lo = hi;
  }
  if (!any_dropped) {
    return pred;
  }
  std::vector<Expr> kept;
  kept.reserve(cs.size());
  for (size_t i = 0; i < cs.size(); ++i) {
    if (drop[i] == 0) {
      kept.push_back(std::move(cs[i]));
    }
  }
  return rd::CanonicalizeConjuncts(CombineConjuncts(kept));
}

using CteBodyMap = std::unordered_map<plan_ir::CteId, const LogicalNode*>;

bool SubtreeSafeToDrop(const Memo& m, const LogicalNode& n, size_t depth = 0);
bool RejectsEveryRow(const Memo& m, const LogicalNode& input, const Expr& pred,
                     CteBodyMap* cte_bodies = nullptr);

MergeScanResult MergeFilterIntoScanSlot(const Memo& m, NodePtr& slot,
                                        const Expr& pred, bool branch_local) {
  if (!slot || !IsFilterableLeaf(*slot) || slot->relations.size() != 1 ||
      slot->sample_barrier || !pred || ExpressionContainsQuery(pred)) {
    return MergeScanResult::kRejected;
  }
  // Beside a contradiction, an unsafe filter or derived body would never raise.
  if (!SubtreeSafeToDrop(m, *slot) && RejectsEveryRow(m, *slot, pred)) {
    return MergeScanResult::kRejected;
  }
  Expr next = rd::CanonicalizeConjuncts(
      slot->scan_filter ? BinaryExpressionExp(slot->scan_filter, BO::kAnd, pred)
                        : pred);
  if (!next) {
    return MergeScanResult::kRejected;
  }
  next = DropSubsumedScanEqOr(m, slot->relations, next);
  const ConstTruth ct = EvalConstPred(next);
  if (ct == ConstTruth::kFalseOrNull) {
    if (!SubtreeSafeToDrop(m, *slot)) {
      return MergeScanResult::kRejected;
    }
    // Leave scan_filter intact inside kEmpty's schema-bearing child.
    slot = MakeEmpty(std::move(slot), branch_local, false);
    return MergeScanResult::kFoldedFalse;
  }
  if (ct == ConstTruth::kTrue) {
    return MergeScanResult::kUnchanged;
  }
  if (slot->scan_filter && rd::ExpressionIdentity(slot->scan_filter) ==
                               rd::ExpressionIdentity(next)) {
    return MergeScanResult::kUnchanged;
  }
  slot->scan_filter = next;
  if (branch_local) {
    slot->branch_local = true;
    slot->is_base_group = false;
  }
  return MergeScanResult::kMerged;
}

size_t PushOrEnvelopesIntoSubtree(const Memo& m, NodePtr& subtree,
                                  const Expr& or_expr, bool branch_local) {
  if (!or_expr) {
    return 0;
  }
  StrSet all_rels;
  for (const Col& col : or_expr->TouchedColumns()) {
    if (!col.schema.empty()) {
      all_rels.insert(col.schema);
    }
  }
  if (all_rels.size() < 2) {
    return 0;
  }
  const StrVec& scope = subtree->relations;
  const auto envs = rd::ExtractOrLocalEnvelopes(
      or_expr, [&](const Expr& c) { return SafeMemoExpression(m, c); },
      [&](const Expr& c) -> std::optional<Str> {
        const auto cols = c->TouchedColumns();
        if (cols.empty()) {
          return std::nullopt;
        }
        const Str& first = cols.begin()->schema;
        if (first.empty() || !rd::Has(scope, first) ||
            !rg::all_of(cols,
                        [&](const Col& x) { return x.schema == first; })) {
          return std::nullopt;
        }
        return first;
      });
  size_t rewrites = 0;
  for (const auto& [tbl, env] : envs) {
    if (NodePtr* slot = LookupUniqueScanSlot(subtree, tbl)) {
      if ((*slot)->scan_filter &&
          rd::FilterImpliesEqOr((*slot)->scan_filter, env,
                                /*match_unqualified_name=*/true)) {
        continue;
      }
      const auto r = MergeFilterIntoScanSlot(m, *slot, env, branch_local);
      if (r == MergeScanResult::kMerged || r == MergeScanResult::kFoldedFalse) {
        ++rewrites;
      }
    }
  }
  return rewrites;
}

OptExpr RewriteColumnsWithMap(const Expr& e, const auto& map_col,
                              size_t depth = 0) {
  if (!e || depth > 64) {
    return std::nullopt;
  }
  const TT t = e->Type();
  if (t == TT::kConstantValue) {
    return e;
  }
  if (t == TT::kColumnValue) {
    return map_col(rd::ColOf(e));
  }
  if (!rd::OneOf(t, TT::kUnaryExp, TT::kBinaryExp, TT::kInExp,
                 TT::kFunctionCallExp)) {
    return std::nullopt;
  }
  auto kids = ExpressionChildren(e);
  if (kids.empty()) {
    return e;
  }
  for (Expr& k : kids) {
    auto rk = RewriteColumnsWithMap(k, map_col, depth + 1);
    if (!rk) {
      return std::nullopt;
    }
    k = std::move(*rk);
  }
  return WithExpressionChildren(e, std::move(kids));
}

Expr QualifyConjunct(const Memo& m, const StrVec& rels, const Expr& conjunct) {
  const auto& schemas = m.GetTableSchemas();
  auto rw = RewriteColumnsWithMap(conjunct, [&](const Col& col) -> OptExpr {
    if (!col.schema.empty()) {
      return ColumnValueExp(col);
    }
    std::optional<Str> owner;
    for (const Str& rel : rels) {
      const auto it = schemas.find(rel);
      if (it == schemas.end()) {
        return std::nullopt;
      }
      if (it->second.Offset(Col("", col.name)) >= 0) {
        if (owner && *owner != rel) {
          return std::nullopt;
        }
        owner = rel;
      }
    }
    return owner ? OptExpr(ColumnValueExp(Col(*owner, col.name)))
                 : std::nullopt;
  });
  return rw ? *rw : Expr{};
}

struct HavingAggInfo {
  Expr resolved{};
  AggVec aggs{};
  std::vector<Col> bare{};
};

std::optional<HavingAggInfo> AnalyzeHavingAgg(const LE& sel, const LE& agg,
                                              bool with_keys) {
  if (!rd::HasPred(sel) || rd::HasPred(agg)) {
    return std::nullopt;
  }
  auto res = rd::ResolveHavingThroughOutputs(*sel.predicate, agg.target_list);
  if (!res || !*res) {
    return std::nullopt;
  }
  HavingAggInfo info;
  info.resolved = std::move(*res);
  bool ok = true;
  const auto visit = [&](const Expr& e) {
    rd::CollectAggregatesAndValidate(e, &info.aggs, &ok);
    rd::CollectNonAggregateColumns(e, &info.bare, &ok);
  };
  rg::for_each(agg.target_list, visit, &NE::expression);
  visit(info.resolved);
  const auto keys = ExtractCols(agg.grouping_sets);
  const bool in_keys =
      ok && rg::all_of(info.bare, [&](const Col& uc) {
        return rg::any_of(keys, [&](const Col& gk) {
          return uc == gk || ((uc.schema.empty() || gk.schema.empty()) &&
                              IdentifierEquals(uc.name, gk.name));
        });
      });
  if (in_keys && with_keys) {
    rg::for_each(agg.grouping_sets, visit);
    rg::for_each(agg.partition_by, visit);
  }
  if (!in_keys || !ok || info.aggs.empty()) {
    return std::nullopt;
  }
  return info;
}

std::optional<size_t> ValidTotalLimit(const Memo& m, const LE& e,
                                      bool is_topn) {
  if (!e.limit_count.has_value() || *e.limit_count == 0 ||
      e.prior_limit_offset != 0 || e.with_ties ||
      e.limit_offset > std::numeric_limits<size_t>::max() - *e.limit_count) {
    return std::nullopt;
  }
  const size_t total = *e.limit_count + e.limit_offset;
  const bool bad_topn =
      is_topn && (e.target_list.empty() ||
                  e.target_list.size() != e.sort_ascending.size() ||
                  rg::any_of(e.target_list, [&](const NE& k) {
                    return !k.expression ||
                           !rd::SafePlannerExpression(m, k.expression);
                  }));
  return (total == 0 || bad_topn) ? std::nullopt : std::optional(total);
}

// Pass 1: apply_decorrelate delegates to DecorrelateTree (decorrelate.cpp).

// ============================================================================
// Pass 2: simplify_selections_and_joins (9 rules)
// ============================================================================

bool ExprMayRefNullRels(const Memo& m, const Expr& e, const StrSet& null_rels);

bool EnclosingFoldRefsAnti(const Memo& m, const LogicalNode* enclosing_fold,
                           const LogicalNode& node) {
  if (enclosing_fold == nullptr) {
    return false;
  }
  StrSet anti_rels;
  CollectDirectAntiRightRels(node, &anti_rels);
  if (anti_rels.empty()) {
    return false;
  }
  const LE& fe = enclosing_fold->expr;
  return (rd::HasPred(fe) && ExprMayRefNullRels(m, *fe.predicate, anti_rels)) ||
         rg::any_of(fe.target_list,
                    [&](const NE& t) {
                      return ExprMayRefNullRels(m, t.expression, anti_rels);
                    }) ||
         rg::any_of(fe.grouping_sets,
                    [&](const Expr& x) {
                      return ExprMayRefNullRels(m, x, anti_rels);
                    }) ||
         rg::any_of(fe.partition_by, [&](const Expr& x) {
           return ExprMayRefNullRels(m, x, anti_rels);
         });
}

struct AntiAncestor {
  LogicalNode* node{nullptr};
  size_t child_idx{0};
};

bool HasAnyKey(const LP& lp) {
  return lp.max_1_row || lp.is_empty || !lp.candidate_keys.empty() ||
         !lp.nullable_candidate_keys.empty();
}

bool ExprRefsMarkCol(const Expr& e, SV mk_name) {
  if (!e || mk_name.empty()) {
    return false;
  }
  return rg::any_of(e->TouchedColumns(), [&](const Col& c) {
    return c.name == "*" || IdentifierEquals(c.name, mk_name);
  });
}

bool AncestorsAllowDropMarkCol(const std::vector<AntiAncestor>& ancestors,
                               SV mk_name) {
  for (size_t i = ancestors.size(); i-- > 0;) {
    const LogicalNode& an = *ancestors[i].node;
    const LE& ae = an.expr;
    const LO op = ae.operation;
    if (rd::OneOf(op, LO::kDerivedPlan, LO::kVectorSearch, LO::kApply,
                  LO::kRecursiveCte, LO::kSample, LO::kCteAnchor,
                  LO::kCteProducer, LO::kCteConsumer) ||
        rd::IsSetOp(op)) {
      return false;
    }
    const bool refs =
        (an.scan_filter && ExprRefsMarkCol(an.scan_filter, mk_name)) ||
        (rd::HasPred(ae) && ExprRefsMarkCol(*ae.predicate, mk_name)) ||
        rg::any_of(ae.target_list,
                   [&](const NE& t) {
                     return ExprRefsMarkCol(t.expression, mk_name);
                   }) ||
        rg::any_of(
            ae.grouping_sets,
            [&](const Expr& x) { return ExprRefsMarkCol(x, mk_name); }) ||
        rg::any_of(ae.partition_by,
                   [&](const Expr& x) { return ExprRefsMarkCol(x, mk_name); });
    if (refs) {
      return false;
    }
    if (rd::OneOf(op, LO::kProjection, LO::kAggregation) &&
        !ae.target_list.empty()) {
      return true;
    }
    if (op == LO::kDistinct && ae.target_list.empty()) {
      return false;
    }
  }
  return false;
}

bool IsSinglePlainEquiPred(const OptExpr& pred, const StrSet& lrels,
                           const StrSet& rrels) {
  if (!pred || !*pred || ContainsParameterSlot(*pred) ||
      ContainsVolatileCall(*pred) || ExpressionContainsQuery(*pred)) {
    return false;
  }
  const auto conjs = SplitConjuncts(*pred);
  if (conjs.size() != 1 || !conjs[0] || conjs[0]->Type() != TT::kBinaryExp) {
    return false;
  }
  const auto& b = conjs[0]->AsBinaryExpression();
  if (b.Op() != BO::kEquals || !rd::IsCol(b.Left()) || !rd::IsCol(b.Right())) {
    return false;
  }
  const Col& c1 = rd::ColOf(b.Left());
  const Col& c2 = rd::ColOf(b.Right());
  const bool c1l = !c1.schema.empty() && lrels.contains(c1.schema);
  const bool c1r = !c1.schema.empty() && rrels.contains(c1.schema);
  const bool c2l = !c2.schema.empty() && lrels.contains(c2.schema);
  const bool c2r = !c2.schema.empty() && rrels.contains(c2.schema);
  return (c1l && c2r) || (c1r && c2l);
}

std::optional<JoinKind> ClassifyMarkSelectionConjunct(const Expr& conj,
                                                      SV mk_name, bool mk_na,
                                                      const OptExpr& join_pred,
                                                      const StrSet& lrels,
                                                      const StrSet& rrels) {
  if (!conj) {
    return std::nullopt;
  }
  const auto is_mk = [&](const Expr& x) {
    return rd::IsCol(x) && rd::ColOf(x).schema.empty() &&
           IdentifierEquals(rd::ColOf(x).name, mk_name);
  };
  if (is_mk(conj)) {
    return JoinKind::kSemi;
  }
  if (conj->Type() == TT::kUnaryExp) {
    const auto& u = conj->AsUnaryExpression();
    if (!is_mk(u.Child())) {
      return std::nullopt;
    }
    if (u.Op() == UO::kIsTrue) {
      return JoinKind::kSemi;
    }
    if (u.Op() == UO::kIsNotTrue) {
      return JoinKind::kAnti;
    }
    if (u.Op() == UO::kNot || u.Op() == UO::kIsFalse) {
      if (!mk_na) {
        return JoinKind::kAnti;
      }
      return IsSinglePlainEquiPred(join_pred, lrels, rrels)
                 ? std::optional<JoinKind>(JoinKind::kNullAwareAnti)
                 : std::nullopt;
    }
  }
  return std::nullopt;
}

// True when SQL `=` on two non-NULL values of this column type is guaranteed
// reflexive and two-valued (excludes NULL, DOUBLE due to NaN, ARRAY/STRUCT due
// to nested NULL/NaN 3VL equality, and VECTOR embeddings).
bool IsReflexiveScalarEqColumn(const Column* col) noexcept {
  return col != nullptr &&
         !rd::OneOf(col->Type(), VT::kNull, VT::kDouble, VT::kArray,
                    VT::kStruct) &&
         !col->IsVector();
}

bool SingleJoinRhsDomainCompatible(const Memo& m, const Col& rcol,
                                   const Expr& other, const StrSet& lrels,
                                   bool is_null_safe) {
  const Column* rmeta = rd::LookupMemoCol(m, rcol);
  if (!IsReflexiveScalarEqColumn(rmeta)) {
    return false;
  }
  if (other && other->Type() == TT::kConstantValue) {
    if (ContainsParameterSlot(other)) {
      return false;
    }
    const Value& cv = other->AsConstantValue().GetValue();
    if (!is_null_safe && cv.IsNull()) {
      return false;
    }
    if (cv.IsNull()) {
      return true;
    }
    if (cv.IsJson() || cv.IsVector() ||
        rd::OneOf(cv.type, VT::kNull, VT::kDouble, VT::kArray, VT::kStruct)) {
      return false;
    }
    return rmeta->Type() == cv.type && rmeta->IsUnsigned() == cv.IsUnsigned() &&
           rmeta->GetCollation() == cv.Collation() &&
           (rmeta->Type() != VT::kNumeric ||
            rmeta->NumericScale() != Column::kUnspecifiedNumericScale);
  }
  if (!rd::IsCol(other)) {
    return false;
  }
  const Col& lcol = rd::ColOf(other);
  if (lcol.schema.empty() || !lrels.contains(lcol.schema)) {
    return false;
  }
  const Column* lmeta = rd::LookupMemoCol(m, lcol);
  if (!IsReflexiveScalarEqColumn(lmeta)) {
    return false;
  }
  return lmeta->Type() == rmeta->Type() &&
         lmeta->IsUnsigned() == rmeta->IsUnsigned() &&
         lmeta->GetCollation() == rmeta->GetCollation() &&
         (rmeta->Type() != VT::kNumeric ||
          (lmeta->NumericScale() == rmeta->NumericScale() &&
           rmeta->NumericScale() != Column::kUnspecifiedNumericScale));
}

bool NullAwareAntiPredAlwaysTwoValued(const Memo& m, const Expr& pred,
                                      const LP& lp, const LP& rp,
                                      const StrSet& lrels,
                                      const StrSet& rrels) {
  if (!pred) {
    return false;
  }
  const auto conjs = SplitConjuncts(pred);
  if (conjs.empty()) {
    return false;
  }
  const auto col_not_null = [&](const Col& c) {
    if (c.schema.empty()) {
      return false;
    }
    const bool in_l = lrels.contains(c.schema);
    const bool in_r = rrels.contains(c.schema);
    if (in_l == in_r) {
      return false;
    }
    // ARRAY/STRUCT comparisons can evaluate to NULL even when both columns are
    // declared NOT NULL (e.g. `STRUCT(NULL) = STRUCT(1)` or `[1, NULL] = [1,
    // 2]`), so only non-composite scalar columns guarantee two-valued results.
    const Column* meta = rd::LookupMemoCol(m, c);
    if (meta == nullptr ||
        rd::OneOf(meta->Type(), VT::kNull, VT::kArray, VT::kStruct)) {
      return false;
    }
    return in_l ? lp.IsNotNull(c.ToString()) : rp.IsNotNull(c.ToString());
  };
  for (const Expr& c : conjs) {
    if (!c || ContainsParameterSlot(c) || ContainsVolatileCall(c) ||
        ExpressionContainsQuery(c)) {
      return false;
    }
    if (c->Type() == TT::kUnaryExp) {
      const UO uop = c->AsUnaryExpression().Op();
      if (rd::OneOf(uop, UO::kIsTrue, UO::kIsNotTrue, UO::kIsFalse,
                    UO::kIsNotFalse, UO::kIsNull, UO::kIsNotNull)) {
        continue;
      }
      return false;
    }
    if (c->Type() == TT::kBinaryExp) {
      const auto& b = c->AsBinaryExpression();
      const BO bop = b.Op();
      if (bop == BO::kIsNotDistinctFrom || bop == BO::kIsDistinctFrom) {
        continue;
      }
      if (rd::OneOf(bop, BO::kEquals, BO::kNotEquals, BO::kLessThan,
                    BO::kLessThanEquals, BO::kGreaterThan,
                    BO::kGreaterThanEquals)) {
        const auto operand_non_null = [&](const Expr& e) {
          if (rd::IsCol(e)) {
            return col_not_null(rd::ColOf(e));
          }
          if (!e || e->Type() != TT::kConstantValue) {
            return false;
          }
          const Value& cv = e->AsConstantValue().GetValue();
          return !cv.IsNull() &&
                 !rd::OneOf(cv.type, VT::kNull, VT::kArray, VT::kStruct);
        };
        if (operand_non_null(b.Left()) && operand_non_null(b.Right())) {
          continue;
        }
      }
    }
    return false;
  }
  return true;
}

bool ColMayRefNullRels(const Memo& m, const Col& c, const StrSet& null_rels) {
  if (c.name == "*") {
    return c.schema.empty() || null_rels.contains(c.schema);
  }
  if (!c.schema.empty()) {
    return null_rels.contains(c.schema);
  }
  const auto& sc = m.GetTableSchemas();
  if (sc.empty()) {
    return true;
  }
  return rg::any_of(null_rels, [&](const Str& r) {
    const auto it = sc.find(r);
    return it == sc.end() || it->second.Offset(Col("", c.name)) >= 0;
  });
}

bool ExprMayRefNullRels(const Memo& m, const Expr& e, const StrSet& null_rels) {
  if (!e) {
    return false;
  }
  if (ExpressionContainsQuery(e)) {
    return true;
  }
  return rg::any_of(e->TouchedColumns(), [&](const Col& c) {
    return ColMayRefNullRels(m, c, null_rels);
  });
}

bool NodeMayRefNullRelsOrOpaque(
    const Memo& m,
    const LogicalNode& n,  // NOLINT(misc-no-recursion)
    const StrSet& null_rels) {
  const LE& e = n.expr;
  if (e.operation == LO::kDerivedPlan || e.operation == LO::kVectorSearch ||
      (n.scan_filter && ExprMayRefNullRels(m, n.scan_filter, null_rels)) ||
      (rd::HasPred(e) && ExprMayRefNullRels(m, *e.predicate, null_rels)) ||
      (e.demand_guard && *e.demand_guard &&
       ExprMayRefNullRels(m, *e.demand_guard, null_rels)) ||
      rg::any_of(e.target_list,
                 [&](const NE& t) {
                   return ExprMayRefNullRels(m, t.expression, null_rels);
                 }) ||
      rg::any_of(
          e.grouping_sets,
          [&](const Expr& x) { return ExprMayRefNullRels(m, x, null_rels); }) ||
      rg::any_of(
          e.partition_by,
          [&](const Expr& x) { return ExprMayRefNullRels(m, x, null_rels); }) ||
      rg::any_of(e.correlated_columns, [&](const Col& cc) {
        return ColMayRefNullRels(m, cc, null_rels);
      })) {
    return true;
  }
  return rg::any_of(n.kids, [&](const NodePtr& k) {
    return k != nullptr && NodeMayRefNullRelsOrOpaque(m, *k, null_rels);
  });
}

bool SchemaMentionsRels(const Schema& sc, const StrSet& rels) {
  for (size_t i = 0; i < sc.ColumnCount(); ++i) {
    const Col& cn = sc.GetColumn(i).Name();
    if (!cn.schema.empty() && rels.contains(cn.schema)) {
      return true;
    }
    if (cn.schema.empty() && !sc.Name().empty() &&
        rels.contains(Str(sc.Name()))) {
      return true;
    }
  }
  return false;
}

std::optional<std::vector<Column>> ResolveSetBranchColumns(
    const Memo& m, const LogicalNode& n,  // NOLINT(misc-no-recursion)
    size_t depth = 0) {
  if (depth > 64) {
    return std::nullopt;
  }
  const auto cols_of = [](const Schema& sc) {
    std::vector<Column> out;
    out.reserve(sc.ColumnCount());
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      out.push_back(sc.GetColumn(i));
    }
    return out;
  };
  const LE& e = n.expr;
  const LO op = e.operation;
  if (rd::IsSetOp(op)) {
    if (n.kids.size() < 2) {
      return std::nullopt;
    }
    std::optional<std::vector<Column>> ref;
    if (e.output_schema.ColumnCount() > 0) {
      ref = cols_of(e.output_schema);
    }
    for (const NodePtr& k : n.kids) {
      if (!k) {
        return std::nullopt;
      }
      const auto bcols = ResolveSetBranchColumns(m, *k, depth + 1);
      if (!bcols) {
        return std::nullopt;
      }
      if (!ref) {
        ref = *bcols;
      }
      if (bcols->size() != ref->size()) {
        return std::nullopt;
      }
      for (size_t c = 0; c < ref->size(); ++c) {
        if (!high_detail::SameSetDomain((*bcols)[c], (*ref)[c])) {
          return std::nullopt;
        }
      }
    }
    return ref;
  }
  if (e.output_schema.ColumnCount() > 0) {
    return cols_of(e.output_schema);
  }
  if (op == LO::kDummyScan) {
    return std::vector<Column>{};
  }
  if (op == LO::kEmpty) {
    return (n.kids.size() == 1 && n.kids[0])
               ? ResolveSetBranchColumns(m, *n.kids[0], depth + 1)
               : std::nullopt;
  }
  if (rd::OneOf(op, LO::kScan, LO::kValues) && n.relations.size() == 1) {
    const Schema* sc = FindSchemaByKeyOrName(m, n.relations[0]);
    return sc != nullptr ? std::optional(cols_of(*sc)) : std::nullopt;
  }
  if ((rd::OneOf(op, LO::kSelection, LO::kSort, LO::kTopN, LO::kLimit) ||
       (op == LO::kDistinct && e.target_list.empty())) &&
      n.kids.size() == 1 && n.kids[0]) {
    return ResolveSetBranchColumns(m, *n.kids[0], depth + 1);
  }
  if (op == LO::kProjection && n.kids.size() == 1 && n.kids[0] &&
      !e.target_list.empty()) {
    const auto child = ResolveSetBranchColumns(m, *n.kids[0], depth + 1);
    std::vector<Column> out;
    out.reserve(e.target_list.size());
    for (const NE& ne : e.target_list) {
      if (!ne.expression || !rd::IsCol(ne.expression)) {
        return std::nullopt;
      }
      const Col& target = rd::ColOf(ne.expression);
      if (target.name.empty() || target.name == "*") {
        return std::nullopt;
      }
      const Column* hit = nullptr;
      if (child) {
        for (const Column& cc : *child) {
          const Col& cn = cc.Name();
          const bool ok = target.schema.empty()
                              ? IdentifierEquals(cn.name, target.name)
                              : (IdentifierEquals(cn.schema, target.schema) &&
                                 IdentifierEquals(cn.name, target.name));
          if (!ok) {
            continue;
          }
          if (hit != nullptr) {
            return std::nullopt;
          }
          hit = &cc;
        }
      }
      if (hit == nullptr) {
        hit = rd::LookupMemoCol(m, target);
      }
      if (hit == nullptr) {
        return std::nullopt;
      }
      out.push_back(
          hit->Projected(ne.name.empty() ? target : Col("", ne.name)));
    }
    return out;
  }
  if (rd::OneOf(op, LO::kJoin, LO::kCrossJoin, LO::kOuterJoin) &&
      n.kids.size() == 2 && n.kids[0] && n.kids[1] && e.target_list.empty() &&
      (op != LO::kJoin || e.join_type == 0)) {
    auto lhs = ResolveSetBranchColumns(m, *n.kids[0], depth + 1);
    auto rhs = ResolveSetBranchColumns(m, *n.kids[1], depth + 1);
    if (!lhs || !rhs) {
      return std::nullopt;
    }
    lhs->insert(lhs->end(), std::make_move_iterator(rhs->begin()),
                std::make_move_iterator(rhs->end()));
    return lhs;
  }
  if (rd::OneOf(op, LO::kSemiJoin, LO::kAntiJoin) && n.kids.size() == 2 &&
      n.kids[0] && e.target_list.empty()) {
    return ResolveSetBranchColumns(m, *n.kids[0], depth + 1);
  }
  return std::nullopt;
}

// ============================================================================
// Statically proven column domains (error-preserving aggregate elimination)
// ============================================================================

// What is proven about every value of a column or expression over one node's
// output.
struct ValueDomain {
  // NOLINTNEXTLINE(google-explicit-constructor)
  ValueDomain(VT t)
      : type(t),
        uniform_scalar(rd::OneOf(t, VT::kInt64, VT::kVarChar, VT::kDouble,
                                 VT::kDate, VT::kBytes, VT::kNumeric,
                                 VT::kTimestamp, VT::kDatetime, VT::kTime,
                                 VT::kInterval)) {}
  ValueDomain(VT t, bool uniform) : type(t), uniform_scalar(uniform) {}

  VT type;  // kNull when unproven
  // Never a STRUCT or ARRAY, and all text carries one collation. This may hold
  // where the exact type stays unproven.
  bool uniform_scalar;
};

// nullopt when the node has no such column.
using ProvenDomain = std::optional<ValueDomain>;

ProvenDomain MergeProvenDomains(const ProvenDomain& a, const ProvenDomain& b) {
  if (!a || !b) {
    return a ? a : b;
  }
  return ValueDomain(a->type == b->type ? a->type : VT::kNull,
                     a->uniform_scalar && b->uniform_scalar);
}

// `ctes` holds the producer bodies in scope; without it a childless
// kCteConsumer stays unproven.
ProvenDomain ProveColumnDomain(const Memo& m, const LogicalNode& node,
                               const Col& col, const CteBodyMap* ctes,
                               size_t depth);

// Only columns and literals prove a type. The planner types any other computed
// expression best-effort: unknown builtins default to VARCHAR even when they
// return an ARRAY, a branch reports only one of its arms, and a CAST reports
// VARCHAR for STRUCT targets and INT64 for names it does not know.
ValueDomain ProveExprDomain(const Memo& m,  // NOLINT(misc-no-recursion)
                            const LogicalNode& input, const Expr& e,
                            const CteBodyMap* ctes = nullptr,
                            size_t depth = 0) {
  if (!e || ContainsParameterSlot(e)) {
    return VT::kNull;
  }
  if (rd::IsConst(e)) {
    const Value& v = rd::ValOf(e);
    if (v.IsNull()) {
      return {VT::kNull, /*uniform=*/true};
    }
    return v.IsJson() || v.IsVector() ? VT::kNull : v.type;
  }
  if (rd::IsCol(e)) {
    return ProveColumnDomain(m, input, rd::ColOf(e), ctes, depth + 1)
        .value_or(VT::kNull);
  }
  // Operators yield numbers, booleans, temporal values or uncollated text.
  if (rd::OneOf(e->Type(), TT::kBinaryExp, TT::kUnaryExp)) {
    return {VT::kNull, /*uniform=*/true};
  }
  // COLLATE restamps a scalar but leaves text inside a container alone.
  if (e->Type() == TT::kFunctionCallExp) {
    const auto& f = e->AsFunctionCallExpression();
    if (f.Args().size() == 2 && IdentifierEquals(f.FuncName(), "collate")) {
      return {VT::kNull, ProveExprDomain(m, input, f.Args()[0], ctes, depth + 1)
                             .uniform_scalar};
    }
  }
  return VT::kNull;
}

// Resolves `col` against the output of `node` itself rather than the global
// table schemas, because a projected alias may shadow a stored column of a
// different type.
ProvenDomain ProveColumnDomain(const Memo& m,  // NOLINT(misc-no-recursion)
                               const LogicalNode& node, const Col& col,
                               const CteBodyMap* ctes, size_t depth) {
  const LE& e = node.expr;
  const LO op = e.operation;
  if (depth > 64 || col.name.empty() || col.name == "*" ||
      rg::any_of(node.kids, [](const NodePtr& k) { return !k; })) {
    return VT::kNull;
  }
  const auto from_kid = [&](size_t i, const Col& c) {
    return ProveColumnDomain(m, *node.kids[i], c, ctes, depth + 1);
  };
  const auto from_expr = [&](const Expr& x) {
    return ProvenDomain(ProveExprDomain(m, *node.kids[0], x, ctes, depth));
  };
  if (op == LO::kScan && node.relations.size() == 1) {
    if (!col.schema.empty() &&
        !IdentifierEquals(col.schema, node.relations[0])) {
      return std::nullopt;
    }
    const auto it = m.GetTableSchemas().find(node.relations[0]);
    if (it == m.GetTableSchemas().end()) {
      return VT::kNull;
    }
    ProvenDomain out;
    for (size_t i = 0; i < it->second.ColumnCount(); ++i) {
      const Column& c = it->second.GetColumn(i);
      if (IdentifierEquals(c.Name().name, col.name)) {
        out = MergeProvenDomains(out, c.IsVector() ? VT::kNull : c.Type());
      }
    }
    return out;
  }
  if (rd::OneOf(op, LO::kSelection, LO::kSort, LO::kTopN, LO::kLimit) ||
      (op == LO::kDistinct && e.target_list.empty())) {
    return node.kids.size() == 1 && e.output_schema.ColumnCount() == 0
               ? from_kid(0, col)
               : VT::kNull;
  }
  if (op == LO::kCteConsumer && node.kids.empty() && ctes != nullptr) {
    // A consumer maps to its producer by position, which only a projection's
    // target list states reliably.
    const auto it = ctes->find(e.cte_id);
    const LogicalNode* body = it != ctes->end() ? it->second : nullptr;
    while (body != nullptr && body->kids.size() == 1 &&
           rd::OneOf(body->expr.operation, LO::kSelection, LO::kSort, LO::kTopN,
                     LO::kLimit)) {
      body = body->kids[0].get();
    }
    const auto* meta = m.Ctes().Find(e.cte_id);
    if (body == nullptr || meta == nullptr ||
        body->expr.operation != LO::kProjection || body->kids.size() != 1 ||
        !body->kids[0]) {
      return VT::kNull;
    }
    const Schema& sc = e.output_schema.ColumnCount() > 0 ? e.output_schema
                                                         : meta->output_schema;
    const TVec& targets = body->expr.target_list;
    const Expr* source = nullptr;
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      if (IdentifierEquals(sc.GetColumn(i).Name().name, col.name)) {
        if (source != nullptr || targets.size() != sc.ColumnCount()) {
          return VT::kNull;
        }
        source = &targets[i].expression;
      }
    }
    return source != nullptr
               ? ProveExprDomain(m, *body->kids[0], *source, ctes, depth + 1)
               : VT::kNull;
  }
  if (op == LO::kCteConsumer && node.kids.size() == 1 &&
      node.relations.size() == 1 && e.output_schema.ColumnCount() == 0) {
    return col.schema.empty() || IdentifierEquals(col.schema, node.relations[0])
               ? from_kid(0, Col("", col.name))
               : std::nullopt;
  }
  if (rd::OneOf(op, LO::kSemiJoin, LO::kAntiJoin) && node.kids.size() == 2 &&
      e.target_list.empty() && e.output_schema.ColumnCount() == 0) {
    return from_kid(0, col);
  }
  if ((rd::OneOf(op, LO::kCrossJoin, LO::kOuterJoin) ||
       (op == LO::kJoin &&
        (e.join_type == 0 ||
         e.join_type == static_cast<uint8_t>(JoinKind::kSingle)))) &&
      node.kids.size() == 2 && e.target_list.empty() &&
      e.output_schema.ColumnCount() == 0) {
    return MergeProvenDomains(from_kid(0, col), from_kid(1, col));
  }
  if (node.kids.size() != 1 ||
      !rd::OneOf(op, LO::kProjection, LO::kWindow, LO::kAggregation)) {
    return VT::kNull;
  }

  // An output answers to its alias, to a bare column's own name, and to its
  // recorded output column.
  const auto add_output = [&](const NE& t, const Column* recorded,
                              const auto& prove, ProvenDomain* out) {
    const auto names = [&](const Col& c) {
      return IdentifierEquals(c.name, col.name) &&
             (col.schema.empty() || IdentifierEquals(c.schema, col.schema));
    };
    const Col own = !t.name.empty()           ? Col("", t.name)
                    : rd::IsCol(t.expression) ? rd::ColOf(t.expression)
                                              : Col();
    if (names(own) || (recorded != nullptr && names(recorded->Name()))) {
      *out = MergeProvenDomains(*out, prove());
    } else if (own.schema.empty() && IdentifierEquals(own.name, col.name)) {
      // `x.a` may still mean this output through an alias recorded elsewhere.
      *out = VT::kNull;
    }
  };
  if (op == LO::kWindow) {
    if (e.output_schema.ColumnCount() > 0) {
      return VT::kNull;
    }
    ProvenDomain out = from_kid(0, col);
    if (!col.schema.empty()) {
      return out;  // Window outputs carry no qualifier.
    }
    for (const NE& t : e.target_list) {
      add_output(
          t, nullptr,
          [&] {
            if (!t.expression ||
                t.expression->Type() != TT::kWindowFunctionExp) {
              return VT::kNull;
            }
            const Str fn = AsciiToUpper(
                t.expression->AsWindowFunctionCallExpression().function);
            return rd::OneOf(SV(fn), "ROW_NUMBER", "RANK", "DENSE_RANK",
                             "COUNT")
                       ? VT::kInt64
                       : VT::kNull;
          },
          &out);
    }
    return out;
  }
  ProvenDomain out;
  if (op == LO::kProjection) {
    const size_t recorded = e.output_schema.ColumnCount();
    if (recorded != 0 && recorded != e.target_list.size()) {
      return VT::kNull;
    }
    for (size_t i = 0; i < e.target_list.size(); ++i) {
      const NE& t = e.target_list[i];
      if (rd::IsCol(t.expression) && rd::ColOf(t.expression).name == "*") {
        return VT::kNull;
      }
      add_output(
          t, recorded != 0 ? &e.output_schema.GetColumn(i) : nullptr,
          [&] { return from_expr(t.expression); }, &out);
    }
    return out;
  }
  // kAggregation: group keys first, then the target list. A key-only grouping
  // emits just its targets, which repeat the keys.
  const auto& keys = e.grouping_sets.empty() ? e.partition_by : e.grouping_sets;
  const size_t nk = keys.size();
  const size_t recorded = e.output_schema.ColumnCount();
  if (recorded != 0 && recorded != nk + e.target_list.size()) {
    return VT::kNull;
  }
  const auto recorded_col = [&](size_t i) {
    return recorded != 0 ? &e.output_schema.GetColumn(i) : nullptr;
  };
  for (size_t i = 0; i < nk; ++i) {
    add_output(
        NE("", keys[i]), recorded_col(i), [&] { return from_expr(keys[i]); },
        &out);
  }
  for (size_t i = 0; i < e.target_list.size(); ++i) {
    const NE& t = e.target_list[i];
    add_output(
        t, recorded_col(nk + i),
        [&]() -> ProvenDomain {
          if (!t.expression || t.expression->Type() != TT::kAggregateExp) {
            return from_expr(t.expression);
          }
          const auto& a = t.expression->AsAggregateExpression();
          if (a.GetPartialMode() != PartialAggMode::kNone) {
            return VT::kNull;
          }
          if (a.GetType() == AT::kCount) {
            return VT::kInt64;
          }
          if (rd::OneOf(a.GetType(), AT::kSum, AT::kAvg)) {
            return ValueDomain(VT::kNull, /*uniform=*/true);
          }
          return rd::OneOf(a.GetType(), AT::kMin, AT::kMax, AT::kAnyValue)
                     ? from_expr(a.Child())
                     : VT::kNull;
        },
        &out);
  }
  return out;
}

// MIN/MAX raise on ARRAY and on incomparable STRUCT contents. Every scalar
// domain (including JSON text and mixed collations) compares without error.
bool ExtremumCannotRaise(const Memo& m, const LogicalNode& input,
                         const Expr& arg, const CteBodyMap* ctes = nullptr) {
  const ValueDomain domain = ProveExprDomain(m, input, arg, ctes);
  return domain.type != VT::kNull && domain.uniform_scalar;
}

// BIT_AND/BIT_OR/BIT_XOR raise unless every value is INT64 (UINT64 and BOOL
// share that representation).
bool BitAggregateCannotRaise(const Memo& m, const LogicalNode& input,
                             const Expr& arg, const CteBodyMap* ctes) {
  return ProveExprDomain(m, input, arg, ctes).type == VT::kInt64;
}

// Sorting raises on a key whose rows bring different collations, whether as
// text or inside a STRUCT or ARRAY.
bool SortKeyCannotRaise(const Memo& m, const LogicalNode& input,
                        const Expr& key, const CteBodyMap* ctes = nullptr) {
  return SafeMemoExpression(m, key) &&
         ProveExprDomain(m, input, key, ctes).uniform_scalar;
}

bool AggTargetSafeToDrop(const Memo& m, const LogicalNode& input, const NE& t);

// Snapshot overflow proof context for CteExprHasHardThrow: `input` is the node
// whose output rows the expression reads (the scan itself for its filter, a
// join for its ON predicate, the only child otherwise). `used` is set once the
// verdict relied on the snapshot bounds.
struct OverflowProof {
  const SnapshotBoundsFn* bounds{nullptr};
  const LogicalNode* input{nullptr};
  bool* used{nullptr};
};

bool CteExprHasHardThrow(const Memo& m, const Expr& e, size_t depth = 0,
                         const OverflowProof* proof = nullptr,
                         const LogicalNode* scope = nullptr);

// True when no operator below `n`, including `n`, can raise, so that folding it
// away unread hides no error.
bool SubtreeSafeToDrop(const Memo& m,
                       const LogicalNode& n,  // NOLINT(misc-no-recursion)
                       size_t depth) {
  if (depth > 64 || n.sample_barrier) {
    return false;
  }
  const LE& e = n.expr;
  const LO op = e.operation;
  if (op == LO::kEmpty) {
    return true;
  }
  if (rd::IsSetOp(op)) {
    const auto cols = ResolveSetBranchColumns(m, n, depth);
    if (!cols || cols->empty()) {
      return false;
    }
  }
  if (op == LO::kCteConsumer && n.kids.size() == 1 && n.kids[0] != nullptr) {
    if ((n.scan_filter && !SafeMemoPushdownExpression(m, n.scan_filter)) ||
        (e.demand_guard && *e.demand_guard &&
         !SafeMemoExpression(m, *e.demand_guard))) {
      return false;
    }
    return SubtreeSafeToDrop(m, *n.kids[0], depth + 1);
  }
  if (rd::OneOf(op, LO::kDerivedPlan, LO::kVectorSearch, LO::kSample,
                LO::kRecursiveCte, LO::kApply, LO::kWindow, LO::kUnnest,
                LO::kCteAnchor, LO::kCteProducer, LO::kCteConsumer) ||
      e.relational_statement != nullptr) {
    return false;
  }
  if (op == LO::kJoin &&
      e.join_type == static_cast<uint8_t>(JoinKind::kSingle)) {
    return false;
  }
  if ((n.scan_filter && !SafeMemoPushdownExpression(m, n.scan_filter)) ||
      (rd::HasPred(e) && !SafeMemoPushdownExpression(m, *e.predicate)) ||
      (e.demand_guard && *e.demand_guard &&
       !SafeMemoExpression(m, *e.demand_guard))) {
    return false;
  }
  const bool sorts = rd::OneOf(op, LO::kSort, LO::kTopN);
  if ((sorts || op == LO::kAggregation) &&
      (n.kids.size() != 1 || n.kids[0] == nullptr)) {
    return false;
  }
  for (const NE& t : e.target_list) {
    if (op == LO::kAggregation ? !AggTargetSafeToDrop(m, *n.kids[0], t)
        : sorts ? !SortKeyCannotRaise(m, *n.kids[0], t.expression)
                : t.expression && !rd::IsCol(t.expression) &&
                      !SafeMemoExpression(m, t.expression)) {
      return false;
    }
  }
  for (const Expr& g : e.grouping_sets) {
    if (g && !SafeMemoExpression(m, g)) {
      return false;
    }
  }
  for (const Expr& p : e.partition_by) {
    if (p && !SafeMemoExpression(m, p)) {
      return false;
    }
  }
  return rg::all_of(n.kids, [&](const NodePtr& k) {
    return k != nullptr && SubtreeSafeToDrop(m, *k, depth + 1);
  });
}

bool KidsSafeToDrop(const Memo& m, const LogicalNode& n) {
  return rg::all_of(n.kids, [&](const NodePtr& k) {
    return k != nullptr && SubtreeSafeToDrop(m, *k);
  });
}

bool ExprRefsBareNames(const Expr& e, const StrSet& names) {
  if (!e || names.empty()) {
    return false;
  }
  return rg::any_of(e->TouchedColumns(), [&](const Col& c) {
    return c.schema.empty() && !c.name.empty() &&
           names.contains(AsciiToLower(c.name));
  });
}

void CollectBareOutputNames(const LogicalNode& n,  // NOLINT(misc-no-recursion)
                            StrSet* out, size_t depth = 0) {
  if (depth > 64) {
    return;
  }
  const LE& e = n.expr;
  if (e.operation == LO::kJoin &&
      e.join_type == static_cast<uint8_t>(JoinKind::kMark) &&
      e.mark_column.schema.empty() && !e.mark_column.name.empty()) {
    out->insert(AsciiToLower(e.mark_column.name));
  }
  if (rd::OneOf(e.operation, LO::kProjection, LO::kAggregation, LO::kWindow,
                LO::kDistinct)) {
    for (const NE& ne : e.target_list) {
      if (!ne.name.empty()) {
        out->insert(AsciiToLower(ne.name));
      }
    }
  }
  for (size_t i = 0; i < e.output_schema.ColumnCount(); ++i) {
    const Col& c = e.output_schema.GetColumn(i).Name();
    if (c.schema.empty() && !c.name.empty()) {
      out->insert(AsciiToLower(c.name));
    }
  }
  for (const auto& k : n.kids) {
    if (k != nullptr) {
      CollectBareOutputNames(*k, out, depth + 1);
    }
  }
}

bool NodeSubtreeRefsBareNames(
    const LogicalNode& n,  // NOLINT(misc-no-recursion)
    const StrSet& names, size_t depth = 0) {
  if (depth > 64 || names.empty()) {
    return false;
  }
  const LE& e = n.expr;
  if (ExprRefsBareNames(n.scan_filter, names) ||
      (rd::HasPred(e) && ExprRefsBareNames(*e.predicate, names)) ||
      (e.demand_guard && ExprRefsBareNames(*e.demand_guard, names)) ||
      rg::any_of(e.target_list,
                 [&](const NE& t) {
                   return ExprRefsBareNames(t.expression, names);
                 }) ||
      rg::any_of(e.grouping_sets,
                 [&](const Expr& x) { return ExprRefsBareNames(x, names); }) ||
      rg::any_of(e.partition_by,
                 [&](const Expr& x) { return ExprRefsBareNames(x, names); })) {
    return true;
  }
  return rg::any_of(n.kids, [&](const NodePtr& k) {
    return k != nullptr && NodeSubtreeRefsBareNames(*k, names, depth + 1);
  });
}

bool AncestorsRefBareNames(const std::vector<AntiAncestor>& ancestors,
                           const StrSet& names) {
  if (names.empty()) {
    return false;
  }
  for (const AntiAncestor& anc : ancestors) {
    const LogicalNode& an = *anc.node;
    const LE& ae = an.expr;
    if ((rd::HasPred(ae) && ExprRefsBareNames(*ae.predicate, names)) ||
        (ae.demand_guard && ExprRefsBareNames(*ae.demand_guard, names)) ||
        rg::any_of(ae.target_list,
                   [&](const NE& t) {
                     return ExprRefsBareNames(t.expression, names);
                   }) ||
        rg::any_of(
            ae.grouping_sets,
            [&](const Expr& x) { return ExprRefsBareNames(x, names); }) ||
        rg::any_of(ae.partition_by, [&](const Expr& x) {
          return ExprRefsBareNames(x, names);
        })) {
      return true;
    }
    if (ae.operation == LO::kApply && anc.child_idx == 0 &&
        an.kids.size() == 2 && an.kids[1] != nullptr &&
        NodeSubtreeRefsBareNames(*an.kids[1], names)) {
      return true;
    }
  }
  return false;
}

bool AncestorsDropRelations(const Memo& m,
                            const std::vector<AntiAncestor>& ancestors,
                            const StrSet& dropped_rels) {
  if (dropped_rels.empty()) {
    return false;
  }
  for (size_t i = ancestors.size(); i-- > 0;) {
    const LogicalNode& an = *ancestors[i].node;
    const LE& ae = an.expr;
    const LO op = ae.operation;
    if (rd::OneOf(op, LO::kDerivedPlan, LO::kVectorSearch, LO::kSample,
                  LO::kRecursiveCte, LO::kDistinct, LO::kCteAnchor,
                  LO::kCteProducer, LO::kCteConsumer) ||
        rd::IsSetOp(op)) {
      return false;
    }
    if ((rd::HasPred(ae) &&
         ExprMayRefNullRels(m, *ae.predicate, dropped_rels)) ||
        (ae.demand_guard && *ae.demand_guard &&
         ExprMayRefNullRels(m, *ae.demand_guard, dropped_rels)) ||
        rg::any_of(ae.target_list,
                   [&](const NE& t) {
                     return ExprMayRefNullRels(m, t.expression, dropped_rels);
                   }) ||
        rg::any_of(ae.grouping_sets,
                   [&](const Expr& x) {
                     return ExprMayRefNullRels(m, x, dropped_rels);
                   }) ||
        rg::any_of(ae.partition_by, [&](const Expr& x) {
          return ExprMayRefNullRels(m, x, dropped_rels);
        })) {
      return false;
    }
    if (op == LO::kApply) {
      if (rg::any_of(ae.correlated_columns, [&](const Col& cc) {
            return ColMayRefNullRels(m, cc, dropped_rels);
          })) {
        return false;
      }
      if (ancestors[i].child_idx == 0 && an.kids.size() == 2 &&
          an.kids[1] != nullptr &&
          NodeMayRefNullRelsOrOpaque(m, *an.kids[1], dropped_rels)) {
        return false;
      }
    }
    if (ae.output_schema.ColumnCount() > 0 &&
        SchemaMentionsRels(ae.output_schema, dropped_rels)) {
      return false;
    }
    if (rd::OneOf(op, LO::kProjection, LO::kAggregation) &&
        !ae.target_list.empty()) {
      return true;
    }
  }
  return false;
}

void RefreshAncestorRelations(const std::vector<AntiAncestor>& ancestors) {
  for (size_t i = ancestors.size(); i-- > 0;) {
    LogicalNode& an = *ancestors[i].node;
    const LO op = an.expr.operation;
    if (op == LO::kCteConsumer) {
      break;
    }
    if (op == LO::kCteProducer) {
      if (an.kids.size() == 1 && an.kids[0] != nullptr) {
        an.relations = an.kids[0]->relations;
        an.is_base_group = false;
      }
      break;
    }
    if (op == LO::kCteAnchor) {
      if (ancestors[i].child_idx == 1 && an.kids.size() == 2 &&
          an.kids[1] != nullptr) {
        an.relations = an.kids[1]->relations;
        an.is_base_group = false;
        continue;
      }
      break;
    }
    if (an.kids.size() == 1 && an.kids[0] != nullptr && op != LO::kApply) {
      an.relations = an.kids[0]->relations;
      an.is_base_group = false;
    } else if (rd::OneOf(op, LO::kJoin, LO::kOuterJoin, LO::kCrossJoin,
                         LO::kSemiJoin, LO::kAntiJoin) &&
               an.kids.size() == 2 && an.kids[0] != nullptr &&
               an.kids[1] != nullptr) {
      an.relations =
          rd::UnionRels(an.kids[0]->relations, an.kids[1]->relations);
      an.is_base_group = false;
    } else if (rd::IsSetOp(op) && an.kids.size() >= 2) {
      StrVec u;
      for (const NodePtr& k : an.kids) {
        if (k != nullptr) {
          u = rd::UnionRels(u, k->relations);
        }
      }
      an.relations = std::move(u);
      an.is_base_group = false;
    } else if (op == LO::kApply && !an.kids.empty() && an.kids[0] != nullptr) {
      an.relations =
          (an.kids.size() == 2 && an.kids[1] != nullptr)
              ? rd::UnionRels(an.kids[0]->relations, an.kids[1]->relations)
              : an.kids[0]->relations;
      an.is_base_group = false;
    }
  }
}

// Verifies that `rel`'s column values inside `n` come verbatim from `rel`'s
// base table scan without projection/aggregation/window/unnest redefinition
// or outer-join null padding.
bool RelationValuesDirectFromBaseScan(
    const LogicalNode& n, const Str& rel,  // NOLINT(misc-no-recursion)
    size_t depth = 0) {
  if (depth > 64) {
    return false;
  }
  const LO op = n.expr.operation;
  if (op == LO::kScan) {
    return n.relations.size() == 1 && n.relations[0] == rel &&
           !n.sample_barrier;
  }
  if (rd::OneOf(op, LO::kSelection, LO::kSort, LO::kDistinct, LO::kLimit,
                LO::kTopN) &&
      n.kids.size() == 1 && n.kids[0] != nullptr) {
    return RelationValuesDirectFromBaseScan(*n.kids[0], rel, depth + 1);
  }
  if (n.kids.size() == 2 && n.kids[0] != nullptr && n.kids[1] != nullptr) {
    const bool in_l = rd::Has(n.kids[0]->relations, rel);
    const bool in_r = rd::Has(n.kids[1]->relations, rel);
    if (in_l == in_r) {
      return false;
    }
    if ((op == LO::kJoin && n.expr.join_type == 0) || op == LO::kCrossJoin) {
      return RelationValuesDirectFromBaseScan(*(in_l ? n.kids[0] : n.kids[1]),
                                              rel, depth + 1);
    }
    if (rd::OneOf(op, LO::kSemiJoin, LO::kAntiJoin) && in_l) {
      return RelationValuesDirectFromBaseScan(*n.kids[0], rel, depth + 1);
    }
    if (op == LO::kOuterJoin &&
        ((n.expr.join_type == 0 && in_l) || (n.expr.join_type == 1 && in_r))) {
      return RelationValuesDirectFromBaseScan(*(in_l ? n.kids[0] : n.kids[1]),
                                              rel, depth + 1);
    }
  }
  return false;
}

bool AncestorsAreMultiplicityInsensitive(
    const Memo& m, const std::vector<AntiAncestor>& ancestors) {
  for (size_t i = ancestors.size(); i-- > 0;) {
    const AntiAncestor& anc = ancestors[i];
    const LogicalNode& an = *anc.node;
    const LE& ae = an.expr;
    const LO op = ae.operation;
    if (op == LO::kDistinct) {
      if (ae.target_list.empty()) {
        return true;
      }
      return false;
    }
    if (op == LO::kAggregation) {
      bool ok = true;
      AggVec aggs;
      for (const NE& t : ae.target_list) {
        if (!t.expression) {
          return false;
        }
        rd::CollectAggregatesAndValidate(t.expression, &aggs, &ok);
        if (!ok) {
          return false;
        }
      }
      if (rd::HasPred(ae)) {
        rd::CollectAggregatesAndValidate(*ae.predicate, &aggs, &ok);
        if (!ok) {
          return false;
        }
      }
      if (aggs.empty()) {
        return !ae.grouping_sets.empty() || !ae.partition_by.empty();
      }
      return rg::all_of(aggs, [](const AggregateExpression* a) {
        return rd::IsMultiplicityInsensitiveAggregate(*a);
      });
    }
    if (rd::OneOf(op, LO::kSemiJoin, LO::kAntiJoin)) {
      if (anc.child_idx == 1) {
        return true;
      }
      continue;
    }
    if (op == LO::kSelection) {
      if (rd::HasPred(ae) && ExpressionContainsQuery(*ae.predicate)) {
        return false;
      }
      continue;
    }
    if (op == LO::kProjection) {
      const bool safe_proj = rg::all_of(ae.target_list, [&](const NE& t) {
        return t.expression && !ExpressionContainsQuery(t.expression) &&
               !rd::TreeContainsWindowCall(t.expression) &&
               !ContainsVolatileCall(t.expression);
      });
      if (!safe_proj) {
        return false;
      }
      continue;
    }
    if ((op == LO::kJoin && ae.join_type == 0) || op == LO::kCrossJoin ||
        op == LO::kOuterJoin) {
      if (rd::HasPred(ae) && ExpressionContainsQuery(*ae.predicate)) {
        return false;
      }
      continue;
    }
    if (op == LO::kCteAnchor && anc.child_idx == 1) {
      continue;
    }
    (void)m;
    return false;
  }
  return false;
}

Str ResolvePhysicalTableName(const Memo& m, const LogicalNode& scan_node,
                             const Str& rel) {
  if (const auto sit = m.GetTableSchemas().find(rel);
      sit != m.GetTableSchemas().end() && !sit->second.Name().empty()) {
    return Str(sit->second.Name());
  }
  if (!scan_node.expr.output_schema.Name().empty()) {
    return Str(scan_node.expr.output_schema.Name());
  }
  if (!scan_node.expr.table.empty()) {
    return scan_node.expr.table;
  }
  return rel;
}

bool SelfJoinKeyColValid(const Memo& m, const Col& col) {
  const Column* cm = rd::LookupMemoCol(m, col);
  return IsReflexiveScalarEqColumn(cm) && cm->GetCollation() == 0;
}

std::optional<Expr> RemapRelationInExpr(  // NOLINT(misc-no-recursion)
    const Expr& expr, const Str& from_rel, const Str& to_rel,
    const StrSet& drop_bare) {
  if (!expr) {
    return expr;
  }
  if (expr->Type() == TT::kQueryExp) {
    return std::nullopt;
  }
  if (rd::IsCol(expr)) {
    const Col& c = rd::ColOf(expr);
    if (c.name == "*") {
      return std::nullopt;
    }
    if (!c.schema.empty()) {
      if (IdentifierEquals(c.schema, from_rel)) {
        return ColumnValueExp(Col(to_rel, c.name));
      }
      return expr;
    }
    if (!c.name.empty() && drop_bare.contains(AsciiToLower(c.name))) {
      return std::nullopt;
    }
    return expr;
  }
  auto kids = ExpressionChildren(expr);
  if (kids.empty()) {
    return expr;
  }
  bool changed = false;
  for (Expr& k : kids) {
    auto rk = RemapRelationInExpr(k, from_rel, to_rel, drop_bare);
    if (!rk) {
      return std::nullopt;
    }
    if (rk->get() != k.get()) {
      k = std::move(*rk);
      changed = true;
    }
  }
  return changed ? WithExpressionChildren(expr, std::move(kids)) : expr;
}

bool ValidateAndRemapSelfJoinAncestors(
    const Memo& m, const std::vector<AntiAncestor>& ancestors,
    const Str& r_drop, const Str& r_kept, const StrSet& drop_bare) {
  const StrSet drels{r_drop};
  size_t boundary_idx = 0;
  bool found_boundary = false;
  for (size_t i = ancestors.size(); i-- > 0;) {
    const LogicalNode& an = *ancestors[i].node;
    const LE& ae = an.expr;
    const LO op = ae.operation;
    if (found_boundary) {
      if (rd::OneOf(op, LO::kDerivedPlan, LO::kVectorSearch, LO::kSample,
                    LO::kRecursiveCte, LO::kCteAnchor, LO::kCteProducer,
                    LO::kCteConsumer) ||
          rd::IsSetOp(op)) {
        return false;
      }
      if ((rd::HasPred(ae) && ExprMayRefNullRels(m, *ae.predicate, drels)) ||
          (ae.demand_guard && *ae.demand_guard &&
           ExprMayRefNullRels(m, *ae.demand_guard, drels)) ||
          rg::any_of(ae.target_list,
                     [&](const NE& t) {
                       return ExprMayRefNullRels(m, t.expression, drels);
                     }) ||
          rg::any_of(
              ae.grouping_sets,
              [&](const Expr& x) { return ExprMayRefNullRels(m, x, drels); }) ||
          rg::any_of(ae.partition_by, [&](const Expr& x) {
            return ExprMayRefNullRels(m, x, drels);
          })) {
        return false;
      }
      if (op == LO::kApply) {
        if (rg::any_of(ae.correlated_columns, [&](const Col& cc) {
              return ColMayRefNullRels(m, cc, drels);
            })) {
          return false;
        }
        if (ancestors[i].child_idx == 0 && an.kids.size() == 2 &&
            an.kids[1] != nullptr &&
            NodeMayRefNullRelsOrOpaque(m, *an.kids[1], drels)) {
          return false;
        }
      }
      if (ae.output_schema.ColumnCount() > 0 &&
          SchemaMentionsRels(ae.output_schema, drels)) {
        return false;
      }
      continue;
    }
    if (rd::OneOf(op, LO::kApply, LO::kDerivedPlan, LO::kVectorSearch,
                  LO::kSample, LO::kRecursiveCte, LO::kCteAnchor,
                  LO::kCteProducer, LO::kCteConsumer, LO::kUnnest,
                  LO::kValues) ||
        rd::IsSetOp(op)) {
      return false;
    }
    if (ae.output_schema.ColumnCount() > 0 &&
        SchemaMentionsRels(ae.output_schema, drels)) {
      return false;
    }
    const auto expr_ok = [&](const Expr& e) {
      return RemapRelationInExpr(e, r_drop, r_kept, drop_bare).has_value();
    };
    if ((rd::HasPred(ae) && !expr_ok(*ae.predicate)) ||
        (ae.demand_guard && !expr_ok(*ae.demand_guard)) ||
        (an.scan_filter && !expr_ok(an.scan_filter)) ||
        !rg::all_of(ae.target_list,
                    [&](const NE& t) { return expr_ok(t.expression); }) ||
        !rg::all_of(ae.grouping_sets, expr_ok) ||
        !rg::all_of(ae.partition_by, expr_ok)) {
      return false;
    }
    if (op == LO::kProjection && !ae.target_list.empty()) {
      found_boundary = true;
      boundary_idx = i;
    }
  }
  if (!found_boundary) {
    return false;
  }
  for (size_t i = ancestors.size(); i-- > boundary_idx;) {
    LogicalNode& an = *ancestors[i].node;
    LE& ae = an.expr;
    const auto rewrite = [&](Expr& slot) {
      if (slot) {
        slot = *RemapRelationInExpr(slot, r_drop, r_kept, drop_bare);
      }
    };
    if (rd::HasPred(ae)) {
      rewrite(*ae.predicate);
    }
    if (ae.demand_guard) {
      rewrite(*ae.demand_guard);
    }
    rewrite(an.scan_filter);
    for (NE& t : ae.target_list) {
      if (ae.operation == LO::kProjection && t.name.empty() &&
          rd::IsCol(t.expression) &&
          IdentifierEquals(rd::ColOf(t.expression).schema, r_drop)) {
        t.name = rd::ColOf(t.expression).ToString();
      }
      rewrite(t.expression);
    }
    for (Expr& g : ae.grouping_sets) {
      rewrite(g);
    }
    for (Expr& p : ae.partition_by) {
      rewrite(p);
    }
    an.is_base_group = false;
  }
  return true;
}

bool HasPredicateLessCrossJoin(  // NOLINT(misc-no-recursion)
    const LogicalNode& n) {
  const LO op = n.expr.operation;
  if (op == LO::kCrossJoin && n.kids.size() == 2 && !rd::HasPred(n.expr)) {
    return true;
  }
  if (op == LO::kJoin && n.expr.join_type == 0 && !n.is_base_group &&
      n.kids.size() == 2) {
    return (n.kids[0] && HasPredicateLessCrossJoin(*n.kids[0])) ||
           (n.kids[1] && HasPredicateLessCrossJoin(*n.kids[1]));
  }
  if (op == LO::kOuterJoin && n.kids.size() == 2) {
    if (n.expr.join_type == 0 && n.kids[0]) {
      return HasPredicateLessCrossJoin(*n.kids[0]);
    }
    if (n.expr.join_type == 1 && n.kids[1]) {
      return HasPredicateLessCrossJoin(*n.kids[1]);
    }
  }
  if (op == LO::kSelection && n.kids.size() == 1 && n.kids[0]) {
    return HasPredicateLessCrossJoin(*n.kids[0]);
  }
  return false;
}

bool SpansMultipleRelations(const Expr& c) {
  Str first;
  for (const Col& col : c->TouchedColumns()) {
    if (col.schema.empty()) {
      return false;
    }
    if (first.empty()) {
      first = col.schema;
    } else if (col.schema != first) {
      return true;
    }
  }
  return false;
}

void ClassifyInnerJoinConjuncts(const Expr& expr, const StrSet& lset,
                                const StrSet& rset, std::vector<Expr>* lpush,
                                std::vector<Expr>* rpush,
                                std::vector<Expr>* jpred,
                                std::vector<Expr>* unknown_dst) {
  for (const Expr& c : SplitConjuncts(expr)) {
    if (!c) {
      continue;
    }
    bool in_l = false;
    bool in_r = false;
    bool unknown = false;
    for (const Col& col : c->TouchedColumns()) {
      const bool hl = !col.schema.empty() && lset.contains(col.schema);
      const bool hr = !col.schema.empty() && rset.contains(col.schema);
      if (hl == hr) {
        unknown = true;
        break;
      }
      in_l |= hl;
      in_r |= hr;
    }
    if (unknown || (!in_l && !in_r)) {
      unknown_dst->push_back(c);
    } else if (in_l && !in_r) {
      lpush->push_back(c);
    } else if (in_r && !in_l) {
      rpush->push_back(c);
    } else {
      jpred->push_back(c);
    }
  }
}

bool ShouldDeferCrossToInnerForPushdown(const Memo& m, const LogicalNode& cj,
                                        const Expr& pred) {
  if (cj.expr.operation != LO::kCrossJoin || cj.kids.size() != 2 ||
      rd::HasPred(cj.expr) || !rd::SafePlannerExpression(m, pred)) {
    return false;
  }
  const bool l_cross = cj.kids[0] && HasPredicateLessCrossJoin(*cj.kids[0]);
  const bool r_cross = cj.kids[1] && HasPredicateLessCrossJoin(*cj.kids[1]);
  if (!l_cross && !r_cross) {
    return false;
  }
  const StrSet lset = rd::RelSet(cj.kids[0]->relations);
  const StrSet rset = rd::RelSet(cj.kids[1]->relations);
  if (lset.empty() || rset.empty()) {
    return false;
  }
  std::vector<Expr> lpush, rpush, jpred, rem;
  ClassifyInnerJoinConjuncts(pred, lset, rset, &lpush, &rpush, &jpred, &rem);
  return (l_cross && !lpush.empty()) || (r_cross && !rpush.empty());
}

using SnapshotFkProofFn =
    std::function<bool(const Str&, const Str&, const Str&, const Str&)>;

// `child.col = parent.col` equalities of a join predicate between the single
// base relation `pnode` (unfiltered scan) and one relation of `cnode`.
struct FkEqualities {
  Str c_rel;
  Str p_rel;
  Str p_phys;
  std::vector<std::pair<Col, Col>> pairs;  // (child col, parent col)
};

std::optional<FkEqualities> CollectFkEqualities(
    const Memo& m, const LogicalNode& cnode, const LogicalNode& pnode,
    const std::vector<Expr>& conjs) {
  if (pnode.expr.operation != LO::kScan || pnode.scan_filter ||
      rd::HasPred(pnode.expr) ||
      (pnode.expr.demand_guard && *pnode.expr.demand_guard) ||
      pnode.sample_barrier || pnode.relations.size() != 1 || conjs.empty()) {
    return std::nullopt;
  }
  FkEqualities out;
  out.p_rel = pnode.relations[0];
  const StrSet crels = rd::RelSet(cnode.relations);
  if (crels.contains(out.p_rel)) {
    return std::nullopt;
  }
  out.pairs.reserve(conjs.size());
  for (const Expr& c : conjs) {
    const auto eq = rd::MatchColEq(c);
    if (!eq || eq->first.schema.empty() || eq->second.schema.empty()) {
      return std::nullopt;
    }
    Col ccol;
    Col pcol;
    if (eq->second.schema == out.p_rel && crels.contains(eq->first.schema)) {
      ccol = eq->first;
      pcol = eq->second;
    } else if (eq->first.schema == out.p_rel &&
               crels.contains(eq->second.schema)) {
      ccol = eq->second;
      pcol = eq->first;
    } else {
      return std::nullopt;
    }
    if (out.c_rel.empty()) {
      out.c_rel = ccol.schema;
    } else if (out.c_rel != ccol.schema) {
      return std::nullopt;
    }
    if (!SingleJoinRhsDomainCompatible(m, pcol, ColumnValueExp(ccol), crels,
                                       /*is_null_safe=*/false)) {
      return std::nullopt;
    }
    out.pairs.emplace_back(std::move(ccol), std::move(pcol));
  }
  if (out.c_rel.empty() ||
      !RelationValuesDirectFromBaseScan(cnode, out.c_rel)) {
    return std::nullopt;
  }
  if (const auto sit = m.GetTableSchemas().find(out.p_rel);
      sit != m.GetTableSchemas().end() && !sit->second.Name().empty()) {
    out.p_phys = Str(sit->second.Name());
  } else if (!pnode.expr.output_schema.Name().empty()) {
    out.p_phys = Str(pnode.expr.output_schema.Name());
  } else {
    out.p_phys = pnode.expr.table;
  }
  if (out.p_phys.empty()) {
    return std::nullopt;
  }
  return out;
}

// Enforced FKs of `eqs.c_rel` onto `eqs.p_phys` whose column pairs are exactly
// `eqs.pairs` (in any order); child columns are returned in FK order.
std::vector<std::vector<Str>> MatchingEnforcedFks(const Memo& m,
                                                  const FkEqualities& eqs) {
  std::vector<std::vector<Str>> out;
  const auto fk_it = m.GetTableForeignKeys().find(eqs.c_rel);
  if (fk_it == m.GetTableForeignKeys().end()) {
    return out;
  }
  for (const TableForeignKey& fk : fk_it->second) {
    if (!fk.enforced || fk.child_columns.empty() ||
        fk.child_columns.size() != fk.parent_columns.size() ||
        !IdentifierEquals(fk.parent_table, eqs.p_phys)) {
      continue;
    }
    std::vector<bool> matched(fk.child_columns.size(), false);
    bool all_conjs_match_fk = true;
    for (const auto& [ccol, pcol] : eqs.pairs) {
      bool pair_hit = false;
      for (size_t k = 0; k < fk.child_columns.size(); ++k) {
        if (IdentifierEquals(ccol.name, fk.child_columns[k]) &&
            IdentifierEquals(pcol.name, fk.parent_columns[k])) {
          matched[k] = true;
          pair_hit = true;
          break;
        }
      }
      if (!pair_hit) {
        all_conjs_match_fk = false;
        break;
      }
    }
    if (all_conjs_match_fk && rg::all_of(matched, [](bool v) { return v; })) {
      out.push_back(fk.child_columns);
    }
  }
  return out;
}

// Declared column metadata for the unqualified output names a pulled-up
// predicate may reference (projection aliases, UNION ALL outputs), keyed by
// PulledColKey. Every entry points at the memo metadata of the base column
// the name passes through unchanged; nullptr marks an ambiguous name.
using PulledColMetas = std::unordered_map<Str, const Column*>;

Str PulledColKey(const Col& c) {
  return AsciiToLower(c.schema) + '\x1f' + AsciiToLower(c.name);
}

// Memo metadata for qualified columns, else the recorded alias metadata;
// nullptr (fail closed) for anything unresolvable or ambiguous.
const Column* ResolvePulledColMeta(const Memo& m, const PulledColMetas& metas,
                                   const Col& c) {
  if (const Column* meta = rd::LookupMemoCol(m, c)) {
    return meta;
  }
  const auto it = metas.find(PulledColKey(c));
  return it == metas.end() ? nullptr : it->second;
}

void NotePulledColMeta(PulledColMetas* metas, const Str& key,
                       const Column* meta) {
  if (metas == nullptr) {
    return;
  }
  const auto [it, ins] = metas->emplace(key, meta);
  if (!ins && it->second != meta) {
    it->second = nullptr;
  }
}

// One predicate over `col` that holds on every row whose value is non-NULL
// and inside `set`: `=` / `IN` for at most 32 points, an OR of interval
// conjunctions for at most 16 intervals, else the (weaker) hull bounds.
// nullptr when nothing narrower than "any value" can be stated.
Expr SargGuaranteeExpr(const Col& col, const SargDomain& dom,
                       const SargSet& set) {
  if (set.IsEmpty() || set.IsAll()) {
    return {};
  }
  const Expr ce = ColumnValueExp(col);
  if (const auto pts = set.TryExtractPoints(32); pts && !pts->empty()) {
    if (pts->size() == 1) {
      return BinaryExpressionExp(ce, BO::kEquals,
                                 ConstantValueExp(pts->front()));
    }
    std::vector<Expr> items;
    items.reserve(pts->size());
    for (const Value& v : *pts) {
      items.push_back(ConstantValueExp(v));
    }
    return InExpressionExp(ce, std::move(items));
  }
  const auto interval_expr = [&](const std::optional<SargBound>& lo,
                                 const std::optional<SargBound>& hi) -> Expr {
    Expr lo_e =
        lo ? BinaryExpressionExp(
                 ce, lo->inclusive ? BO::kGreaterThanEquals : BO::kGreaterThan,
                 ConstantValueExp(lo->value))
           : Expr{};
    Expr hi_e =
        hi ? BinaryExpressionExp(
                 ce, hi->inclusive ? BO::kLessThanEquals : BO::kLessThan,
                 ConstantValueExp(hi->value))
           : Expr{};
    if (lo_e && hi_e) {
      return BinaryExpressionExp(std::move(lo_e), BO::kAnd, std::move(hi_e));
    }
    return lo_e ? lo_e : hi_e;
  };
  const auto& ivs = set.Intervals();
  if (ivs.size() > 16) {
    return interval_expr(ivs.front().lo, ivs.back().hi);
  }
  Expr acc;
  for (const SargInterval& iv : ivs) {
    Expr e = iv.IsSingleton(dom)
                 ? BinaryExpressionExp(ce, BO::kEquals,
                                       ConstantValueExp(iv.lo->value))
                 : interval_expr(iv.lo, iv.hi);
    acc = acc ? BinaryExpressionExp(std::move(acc), BO::kOr, std::move(e))
              : std::move(e);
  }
  return acc;
}

// Pulls pure non-throwing predicate conjuncts guaranteed to hold on every
// output row of `node` (up to `depth` operators), rewriting column references
// through `kProjection` target aliases and keeping only conjuncts whose columns
// are exposed as grouping keys of `kAggregation` (or non-null-preserving sides
// of `kJoin`/`kOuterJoin`/`kSemiJoin`/`kAntiJoin`). Filterable leaves
// (`kScan`, shared-CTE `kDerivedPlan`, leaf `kCteConsumer`) contribute their
// scan filter; `kUnion`/`kUnionAll` contribute, per output column, the union of
// the branches' SargSets (every branch must constrain that column in one exact
// domain). `metas` records the declared metadata of unqualified output names
// so callers can resolve SargDomains (see ResolvePulledColMeta).
bool ResolveCteProducerOutputCols(const Memo& m, const LogicalNode& prod,
                                  std::vector<Col>* out, size_t depth = 0);

void CollectPulledUpPredicates(
    const Memo& m,
    const LogicalNode& node,  // NOLINT(misc-no-recursion)
    std::vector<Expr>* out, size_t depth = 0, PulledColMetas* metas = nullptr,
    bool* saw_param_slot = nullptr, CteBodyMap* cte_bodies = nullptr) {
  if (depth > 16 || node.sample_barrier) {
    return;
  }
  constexpr size_t kMaxPulled = 32;
  auto push_pred = [&](const Expr& e) {
    if (!e || out->size() >= kMaxPulled) {
      return;
    }
    for (const Expr& c : SplitConjuncts(e)) {
      if (out->size() >= kMaxPulled) {
        return;
      }
      if (!c) {
        continue;
      }
      if (ContainsParameterSlot(c)) {
        if (saw_param_slot != nullptr) {
          *saw_param_slot = true;
        }
        continue;
      }
      if (rd::SafePlannerExpression(m, c)) {
        out->push_back(c);
      }
    }
  };
  const LO op = node.expr.operation;
  if (op == LO::kCteAnchor && node.kids.size() == 2 && node.kids[1]) {
    CteBodyMap local_bodies;
    CteBodyMap* bodies = cte_bodies != nullptr ? cte_bodies : &local_bodies;
    const plan_ir::CteId cid = node.expr.cte_id;
    const auto* meta = m.Ctes().Find(cid);
    const bool register_body =
        cid != plan_ir::kInvalidCteId &&
        (meta == nullptr || !meta->is_recursive) && node.kids[0] &&
        node.kids[0]->expr.operation == LO::kCteProducer &&
        node.kids[0]->kids.size() == 1 && node.kids[0]->kids[0] != nullptr;
    const auto prev = bodies->find(cid);
    const bool had_prev = prev != bodies->end();
    const LogicalNode* prev_ptr = had_prev ? prev->second : nullptr;
    if (register_body) {
      (*bodies)[cid] = node.kids[0]->kids[0].get();
    }
    CollectPulledUpPredicates(m, *node.kids[1], out, depth + 1, metas,
                              saw_param_slot, bodies);
    if (register_body) {
      if (had_prev) {
        (*bodies)[cid] = prev_ptr;
      } else {
        bodies->erase(cid);
      }
    }
    return;
  }
  if (op == LO::kCteConsumer) {
    if (node.kids.empty()) {
      push_pred(node.scan_filter);
    }
    const LogicalNode* body = nullptr;
    if (node.kids.size() == 1 && node.kids[0]) {
      body = node.kids[0].get();
    } else if (node.kids.empty() && cte_bodies != nullptr &&
               node.expr.cte_id != plan_ir::kInvalidCteId) {
      const auto it = cte_bodies->find(node.expr.cte_id);
      if (it != cte_bodies->end()) {
        body = it->second;
      }
    }
    if (body == nullptr || node.relations.size() != 1) {
      return;
    }
    std::vector<Expr> child_preds;
    PulledColMetas child_metas;
    CollectPulledUpPredicates(m, *body, &child_preds, depth + 1, &child_metas,
                              saw_param_slot, cte_bodies);
    if (child_preds.empty()) {
      return;
    }
    std::vector<Col> prod_cols;
    if (!ResolveCteProducerOutputCols(m, *body, &prod_cols) ||
        prod_cols.empty()) {
      return;
    }
    const Str& alias = node.relations[0];
    std::unordered_map<Str, size_t> name_counts;
    for (const Col& pc : prod_cols) {
      if (!pc.name.empty()) {
        ++name_counts[AsciiToLower(pc.name)];
      }
    }
    std::unordered_map<Str, Col> map;
    for (const Col& pc : prod_cols) {
      if (pc.name.empty() || name_counts[AsciiToLower(pc.name)] != 1) {
        continue;
      }
      const Col dst(alias, pc.name);
      map.emplace(PulledColKey(pc), dst);
      map.emplace(Str(1, '\x1f') + AsciiToLower(pc.name), dst);
      const Column* meta = ResolvePulledColMeta(m, child_metas, pc);
      if (meta == nullptr && !pc.schema.empty()) {
        meta = ResolvePulledColMeta(m, child_metas, Col("", pc.name));
      }
      NotePulledColMeta(metas, PulledColKey(dst), meta);
    }
    auto remap = [&](auto& self, const Expr& e,
                     bool* ok) -> Expr {  // NOLINT(misc-no-recursion)
      if (!*ok || !e) {
        return e;
      }
      if (e->Type() == TT::kColumnValue) {
        const Col& c = rd::ColOf(e);
        const auto it = map.find(PulledColKey(c));
        if (it == map.end()) {
          *ok = false;
          return {};
        }
        return ColumnValueExp(it->second);
      }
      auto kids = ExpressionChildren(e);
      bool changed = false;
      for (Expr& ch : kids) {
        Expr nch = self(self, ch, ok);
        if (!*ok) {
          return {};
        }
        if (nch.get() != ch.get()) {
          ch = std::move(nch);
          changed = true;
        }
      }
      return changed ? WithExpressionChildren(e, std::move(kids)) : e;
    };
    for (const Expr& cp : child_preds) {
      bool ok = true;
      Expr rp = remap(remap, cp, &ok);
      if (ok && rp && out->size() < kMaxPulled) {
        out->push_back(std::move(rp));
      }
    }
    return;
  }
  if (IsFilterableLeaf(node)) {
    push_pred(node.scan_filter);
    return;
  }
  if (op == LO::kSelection && node.kids.size() == 1 && node.kids[0]) {
    CollectPulledUpPredicates(m, *node.kids[0], out, depth + 1, metas,
                              saw_param_slot, cte_bodies);
    if (rd::HasPred(node.expr)) {
      push_pred(*node.expr.predicate);
    }
    return;
  }
  if (rd::OneOf(op, LO::kSort, LO::kDistinct, LO::kLimit, LO::kTopN,
                LO::kWindow) &&
      node.kids.size() == 1 && node.kids[0]) {
    CollectPulledUpPredicates(m, *node.kids[0], out, depth + 1, metas,
                              saw_param_slot, cte_bodies);
    return;
  }
  if (op == LO::kProjection && node.kids.size() == 1 && node.kids[0]) {
    std::vector<Expr> child_preds;
    PulledColMetas child_metas;
    CollectPulledUpPredicates(m, *node.kids[0], &child_preds, depth + 1,
                              &child_metas, saw_param_slot, cte_bodies);
    if (child_preds.empty()) {
      return;
    }
    // Map each projected bare column to its unambiguous output column name.
    std::unordered_map<Str, size_t> out_counts;
    for (const NE& ne : node.expr.target_list) {
      if (!ne.name.empty()) {
        ++out_counts[AsciiToLower(ne.name)];
      }
    }
    std::unordered_map<Str, Col> map;
    std::unordered_map<Str, size_t> bare_src_counts;
    for (const NE& ne : node.expr.target_list) {
      if (ne.expression && rd::IsCol(ne.expression)) {
        ++bare_src_counts[AsciiToLower(rd::ColOf(ne.expression).name)];
      }
    }
    for (const NE& ne : node.expr.target_list) {
      if (!ne.expression || !rd::IsCol(ne.expression)) {
        continue;
      }
      const Col& src = rd::ColOf(ne.expression);
      if (!ne.name.empty() && out_counts[AsciiToLower(ne.name)] > 1) {
        continue;
      }
      Col dst = ne.name.empty() ? src : Col("", ne.name);
      const bool fresh = map.emplace(AsciiToLower(src.schema) + '\x1f' +
                                         AsciiToLower(src.name),
                                     dst)
                             .second;
      if (fresh) {
        NotePulledColMeta(metas, PulledColKey(dst),
                          ResolvePulledColMeta(m, child_metas, src));
      }
      if (ne.name.empty() && bare_src_counts[AsciiToLower(src.name)] == 1) {
        map.emplace(Str(1, '\x1f') + AsciiToLower(src.name), src);
      }
    }
    auto remap = [&](auto& self, const Expr& e,
                     bool* ok) -> Expr {  // NOLINT(misc-no-recursion)
      if (!*ok || !e) {
        return e;
      }
      if (e->Type() == TT::kColumnValue) {
        const Col& c = rd::ColOf(e);
        const auto it =
            map.find(AsciiToLower(c.schema) + '\x1f' + AsciiToLower(c.name));
        if (it == map.end()) {
          *ok = false;
          return {};
        }
        return ColumnValueExp(it->second);
      }
      auto kids = ExpressionChildren(e);
      bool changed = false;
      for (Expr& ch : kids) {
        Expr nch = self(self, ch, ok);
        if (!*ok) {
          return {};
        }
        if (nch.get() != ch.get()) {
          ch = std::move(nch);
          changed = true;
        }
      }
      return changed ? WithExpressionChildren(e, std::move(kids)) : e;
    };
    for (const Expr& cp : child_preds) {
      bool ok = true;
      Expr rp = remap(remap, cp, &ok);
      if (ok && rp && out->size() < kMaxPulled) {
        out->push_back(std::move(rp));
      }
    }
    return;
  }
  if (op == LO::kAggregation && node.kids.size() == 1 && node.kids[0] &&
      !node.expr.grouping_sets.empty()) {
    std::vector<Expr> child_preds;
    PulledColMetas child_metas;
    CollectPulledUpPredicates(m, *node.kids[0], &child_preds, depth + 1,
                              &child_metas, saw_param_slot, cte_bodies);
    if (child_preds.empty()) {
      return;
    }
    // Only grouped aggregations preserve predicates over their grouping keys
    // (a global agg emits 1 row even on empty input).
    std::unordered_set<Str> gkeys;
    for (const Expr& gk : node.expr.grouping_sets) {
      if (gk && rd::IsCol(gk)) {
        const Col& c = rd::ColOf(gk);
        gkeys.insert(PulledColKey(c));
        NotePulledColMeta(metas, PulledColKey(c),
                          ResolvePulledColMeta(m, child_metas, c));
      }
    }
    for (const Expr& cp : child_preds) {
      const auto touched = cp->TouchedColumns();
      if (touched.empty()) {
        continue;
      }
      const bool all_keys = rg::all_of(touched, [&](const Col& c) {
        return gkeys.contains(AsciiToLower(c.schema) + '\x1f' +
                              AsciiToLower(c.name));
      });
      if (all_keys && out->size() < kMaxPulled) {
        out->push_back(cp);
      }
    }
    return;
  }
  if (rd::OneOf(op, LO::kUnion, LO::kUnionAll) && node.kids.size() >= 2 &&
      rg::all_of(node.kids, [](const NodePtr& k) { return k != nullptr; })) {
    const auto names =
        NodeUnionOutputNames(m, node, /*allow_schema_name_fallback=*/true);
    if (!names || names->empty()) {
      return;
    }
    std::unordered_map<Str, size_t> name_counts;
    for (const Str& n : *names) {
      ++name_counts[AsciiToLower(n)];
    }
    struct ColAcc {
      bool ok{true};
      std::optional<SargDomain> dom;
      const Column* meta{nullptr};
      std::optional<SargSet> set;
    };
    std::vector<ColAcc> acc(names->size());
    for (const NodePtr& k : node.kids) {
      const auto bo =
          NodeOutputColumns(m, *k, /*allow_schema_name_fallback=*/true);
      if (!bo || bo->size() != names->size()) {
        return;
      }
      std::vector<Expr> bpreds;
      PulledColMetas bmetas;
      CollectPulledUpPredicates(m, *k, &bpreds, depth + 1, &bmetas,
                                saw_param_slot, cte_bodies);
      const auto meta_of = [&](const Col& c) {
        return ResolvePulledColMeta(m, bmetas, c);
      };
      std::vector<std::optional<ColumnSargAtom>> atoms;
      atoms.reserve(bpreds.size());
      for (const Expr& bp : bpreds) {
        atoms.push_back(ParseColumnSargPredicate(bp, meta_of));
      }
      for (size_t i = 0; i < names->size(); ++i) {
        ColAcc& a = acc[i];
        if (!a.ok) {
          continue;
        }
        // The branch scope names output i by its bare source column or by
        // its output alias.
        const NE& ne = (*bo)[i];
        std::vector<Col> refs;
        if (ne.expression && rd::IsCol(ne.expression)) {
          refs.push_back(rd::ColOf(ne.expression));
        }
        if (!ne.name.empty()) {
          refs.emplace_back("", ne.name);
        }
        const Column* meta = nullptr;
        for (const Col& r : refs) {
          if ((meta = meta_of(r)) != nullptr) {
            break;
          }
        }
        const auto dom = SargDomainOfColumn(meta);
        std::optional<SargSet> bset;
        for (const auto& at : atoms) {
          if (!at || !dom || at->domain != *dom ||
              !rg::any_of(refs, [&](const Col& r) {
                return PulledColKey(r) == PulledColKey(at->column);
              })) {
            continue;
          }
          bset = bset ? SargSet::Intersect(*bset, at->set) : at->set;
        }
        if (!bset || (a.dom && *a.dom != *dom)) {
          a.ok = false;
          continue;
        }
        if (!a.dom) {
          a.dom = dom;
          a.meta = meta;
        }
        a.set = a.set ? SargSet::Union(*a.set, *bset) : std::move(bset);
      }
    }
    for (size_t i = 0; i < names->size() && out->size() < kMaxPulled; ++i) {
      const ColAcc& a = acc[i];
      if (!a.ok || !a.set || (*names)[i].empty() ||
          name_counts[AsciiToLower((*names)[i])] != 1) {
        continue;
      }
      // The parent scope may name output i bare or qualified by the set
      // operation's derived-table alias (a qualifier that is none of the
      // union's own base relations; SQL keeps FROM aliases unique).
      std::vector<Col> ocs = {Col("", (*names)[i])};
      if (node.expr.output_schema.ColumnCount() == names->size()) {
        const Str& q = node.expr.output_schema.GetColumn(i).Name().schema;
        if (!q.empty() && !rd::Has(node.relations, q)) {
          ocs.emplace_back(q, (*names)[i]);
        }
      }
      for (const Col& oc : ocs) {
        if (Expr g = SargGuaranteeExpr(oc, *a.dom, *a.set);
            g && out->size() < kMaxPulled) {
          NotePulledColMeta(metas, PulledColKey(oc), a.meta);
          out->push_back(std::move(g));
        }
      }
    }
    return;
  }
  if (node.kids.size() == 2 && node.kids[0] && node.kids[1]) {
    if ((op == LO::kJoin && node.expr.join_type == 0) || op == LO::kCrossJoin) {
      // Both sides are visible: an unqualified name exposed by both sides is
      // ambiguous and stays unresolvable.
      PulledColMetas lm;
      PulledColMetas rm;
      CollectPulledUpPredicates(m, *node.kids[0], out, depth + 1, &lm,
                                saw_param_slot, cte_bodies);
      CollectPulledUpPredicates(m, *node.kids[1], out, depth + 1, &rm,
                                saw_param_slot, cte_bodies);
      for (const auto& [key, meta] : lm) {
        NotePulledColMeta(metas, key, rm.contains(key) ? nullptr : meta);
      }
      for (const auto& [key, meta] : rm) {
        NotePulledColMeta(metas, key, lm.contains(key) ? nullptr : meta);
      }
      if (op == LO::kJoin && rd::HasPred(node.expr)) {
        push_pred(*node.expr.predicate);
      }
    } else if (op == LO::kOuterJoin && node.expr.join_type == 0) {
      // LEFT OUTER preserves left-side predicates; right side may be NULL.
      CollectPulledUpPredicates(m, *node.kids[0], out, depth + 1, metas,
                                saw_param_slot, cte_bodies);
    } else if (op == LO::kOuterJoin && node.expr.join_type == 1) {
      // RIGHT OUTER preserves right-side predicates.
      CollectPulledUpPredicates(m, *node.kids[1], out, depth + 1, metas,
                                saw_param_slot, cte_bodies);
    } else if (op == LO::kSemiJoin) {
      CollectPulledUpPredicates(m, *node.kids[0], out, depth + 1, metas,
                                saw_param_slot, cte_bodies);
    } else if (op == LO::kAntiJoin) {
      CollectPulledUpPredicates(m, *node.kids[0], out, depth + 1, metas,
                                saw_param_slot, cte_bodies);
    }
  }
}

size_t SimplifySelAndJoinsRec(
    const Memo& m, PropCache& props,
    NodePtr& node,  // NOLINT(misc-no-recursion)
    bool sample_safe, std::vector<AntiAncestor>& ancestors,
    bool defer_cross_for_pushdown = false,
    const LogicalNode* enclosing_fold = nullptr,
    const SnapshotFkProofFn* snapshot_fk_proof = nullptr) {
  if (!node || node->expr.operation == LO::kEmpty) {
    return 0;
  }
  const LogicalNode* child_fold =
      rd::OneOf(node->expr.operation, LO::kProjection, LO::kAggregation)
          ? node.get()
          : (node->expr.operation == LO::kSelection ? enclosing_fold : nullptr);
  size_t rw = 0;
  for (size_t i = 0; i < node->kids.size(); ++i) {
    ancestors.push_back(AntiAncestor{.node = node.get(), .child_idx = i});
    rw += SimplifySelAndJoinsRec(m, props, node->kids[i], sample_safe,
                                 ancestors, defer_cross_for_pushdown,
                                 child_fold, snapshot_fk_proof);
    ancestors.pop_back();
  }
  if (rw > 0) {
    props.Invalidate();
  }
  // Fold a kScan whose scan_filter is already a constant FALSE/NULL to kEmpty.
  if (!sample_safe && node->expr.operation == LO::kScan && node->scan_filter &&
      !node->sample_barrier &&
      EvalConstPred(node->scan_filter) == ConstTruth::kFalseOrNull &&
      SubtreeSafeToDrop(m, *node) &&
      !EnclosingFoldRefsAnti(m, enclosing_fold, *node)) {
    const bool bl = node->branch_local;
    node = MakeEmpty(std::move(node), bl, false);
    props.Invalidate();
    return rw + 1;
  }
  // Propagate kEmpty upward through row-preserving unary operators: when the
  // input produces 0 rows, no per-row expressions execute and output is 0 rows.
  if (!sample_safe && node->kids.size() == 1 && node->kids[0] &&
      node->kids[0]->expr.operation == LO::kEmpty && !node->sample_barrier &&
      !node->kids[0]->sample_barrier &&
      !EnclosingFoldRefsAnti(m, enclosing_fold, *node) &&
      rd::OneOf(node->expr.operation, LO::kSelection, LO::kProjection,
                LO::kSort, LO::kTopN, LO::kLimit, LO::kDistinct, LO::kWindow)) {
    const bool bl = node->branch_local;
    node = MakeEmpty(std::move(node), bl, false);
    props.Invalidate();
    return rw + 1;
  }
  if (node->expr.operation == LO::kSelection && node->kids.size() == 1) {
    // count_gt_zero_to_semijoin (#existscount):
    // Selection(sq > 0) -> Projection([..., COALESCE(agg, 0) AS sq])
    //   -> LeftOuterJoin(L, Aggregation(R, group_by=R_keys, [agg: COUNT(*)]))
    // rewrites to SemiJoin(L, R, join_pred) when `sq` is unreferenced above
    // and the outer join has only equi-join predicates on `R_keys`.
    if (!sample_safe && rd::HasPred(node->expr) && !node->sample_barrier &&
        node->kids[0] && node->kids[0]->expr.operation == LO::kProjection &&
        node->kids[0]->kids.size() == 1 && !node->kids[0]->sample_barrier &&
        node->kids[0]->kids[0] &&
        node->kids[0]->kids[0]->expr.operation == LO::kOuterJoin &&
        node->kids[0]->kids[0]->expr.join_type == 0 &&
        node->kids[0]->kids[0]->kids.size() == 2 &&
        !node->kids[0]->kids[0]->sample_barrier &&
        rd::HasPred(node->kids[0]->kids[0]->expr)) {
      const auto match_pos_count_pred =
          [](const Expr& c) -> std::optional<Col> {
        if (!c || c->Type() != TT::kBinaryExp) {
          return std::nullopt;
        }
        const auto& b = c->AsBinaryExpression();
        const auto is_i64 = [](const Expr& e, int64_t v) {
          return e && e->Type() == TT::kConstantValue &&
                 !e->AsConstantValue().GetValue().IsNull() &&
                 e->AsConstantValue().GetValue().type == VT::kInt64 &&
                 e->AsConstantValue().GetValue().value.int_value == v;
        };
        const BO bop = b.Op();
        if ((bop == BO::kGreaterThan && is_i64(b.Right(), 0)) ||
            (bop == BO::kGreaterThanEquals && is_i64(b.Right(), 1)) ||
            (bop == BO::kNotEquals && is_i64(b.Right(), 0))) {
          if (rd::IsCol(b.Left())) {
            return rd::ColOf(b.Left());
          }
        }
        if ((bop == BO::kLessThan && is_i64(b.Left(), 0)) ||
            (bop == BO::kLessThanEquals && is_i64(b.Left(), 1)) ||
            (bop == BO::kNotEquals && is_i64(b.Left(), 0))) {
          if (rd::IsCol(b.Right())) {
            return rd::ColOf(b.Right());
          }
        }
        return std::nullopt;
      };
      const auto conjs = SplitConjuncts(*node->expr.predicate);
      if (conjs.size() == 1) {
        if (const auto sq_col = match_pos_count_pred(conjs[0])) {
          LogicalNode& proj = *node->kids[0];
          LogicalNode& oj = *proj.kids[0];
          LogicalNode& rhs = *oj.kids[1];
          const LogicalNode* agg_ptr = nullptr;
          if (rhs.expr.operation == LO::kAggregation && rhs.kids.size() == 1 &&
              !rhs.sample_barrier && !rd::HasPred(rhs.expr)) {
            agg_ptr = &rhs;
          }
          if (agg_ptr != nullptr &&
              !AncestorsRefBareNames(ancestors, {AsciiToLower(sq_col->name)}) &&
              AncestorsDropRelations(m, ancestors, rd::RelSet(rhs.relations))) {
            // Find `sq_col` in proj.target_list as COALESCE(agg_col, 0) or
            // bare agg_col, and ensure no other proj target references rhs.
            const StrSet rrels = rd::RelSet(rhs.relations);
            std::optional<Str> agg_col_name;
            size_t sq_idx = proj.expr.target_list.size();
            bool proj_ok = true;
            for (size_t ti = 0; ti < proj.expr.target_list.size(); ++ti) {
              const NE& t = proj.expr.target_list[ti];
              const Str out_nm =
                  !t.name.empty()
                      ? t.name
                      : (rd::IsCol(t.expression) ? rd::ColOf(t.expression).name
                                                 : Str{});
              if (!out_nm.empty() && IdentifierEquals(out_nm, sq_col->name)) {
                sq_idx = ti;
                if (t.expression &&
                    t.expression->Type() == TT::kFunctionCallExp) {
                  const auto& fn = t.expression->AsFunctionCallExpression();
                  if (AsciiToLower(fn.FuncName()) == "coalesce" &&
                      fn.Args().size() == 2 && rd::IsCol(fn.Args()[0]) &&
                      fn.Args()[1] &&
                      fn.Args()[1]->Type() == TT::kConstantValue &&
                      !fn.Args()[1]->AsConstantValue().GetValue().IsNull() &&
                      fn.Args()[1]->AsConstantValue().GetValue().type ==
                          VT::kInt64 &&
                      fn.Args()[1]
                              ->AsConstantValue()
                              .GetValue()
                              .value.int_value == 0) {
                    agg_col_name = rd::ColOf(fn.Args()[0]).name;
                  }
                } else if (rd::IsCol(t.expression)) {
                  agg_col_name = rd::ColOf(t.expression).name;
                }
              } else if (t.expression) {
                for (const Col& tc : t.expression->TouchedColumns()) {
                  if (!tc.schema.empty() && rrels.contains(tc.schema)) {
                    proj_ok = false;
                    break;
                  }
                }
              }
            }
            if (proj_ok && agg_col_name.has_value() &&
                sq_idx < proj.expr.target_list.size()) {
              // Verify agg_ptr has a single COUNT(*) / COUNT(const) target
              // matching agg_col_name, and all oj predicates are equi-joins.
              bool is_plain_count = false;
              for (const NE& at : agg_ptr->expr.target_list) {
                if (IdentifierEquals(at.name, *agg_col_name) && at.expression &&
                    at.expression->Type() == TT::kAggregateExp) {
                  const auto& ae = at.expression->AsAggregateExpression();
                  if (ae.GetType() == AT::kCount && !ae.Distinct() &&
                      !ae.HasWhereFilter() && !ae.NeedsGroupContext() &&
                      (!ae.Child() ||
                       (rd::IsCol(ae.Child()) &&
                        rd::ColOf(ae.Child()).name == "*") ||
                       (ae.Child()->Type() == TT::kConstantValue &&
                        !ae.Child()->AsConstantValue().GetValue().IsNull()))) {
                    is_plain_count = true;
                  }
                }
              }
              if (is_plain_count) {
                const bool bl = node->branch_local;
                const bool sb = node->sample_barrier;
                NodePtr semi_rhs = std::move(rhs.kids[0]);
                oj.expr.operation = LO::kSemiJoin;
                oj.expr.join_type = 0;
                oj.kids[1] = std::move(semi_rhs);
                oj.relations =
                    rd::UnionRels(oj.kids[0]->relations, oj.kids[1]->relations);
                oj.is_base_group = false;
                oj.tag_hint = "count_to_exists_semi:";
                proj.expr.target_list.erase(
                    proj.expr.target_list.begin() +
                    static_cast<std::ptrdiff_t>(sq_idx));
                proj.expr.output_schema = Schema{};
                proj.relations = oj.relations;
                proj.is_base_group = false;
                node = std::move(node->kids[0]);
                PropagateFlags(*node, bl, sb);
                RefreshAncestorRelations(ancestors);
                props.Invalidate();
                return rw + 1;
              }
            }
          }
        }
      }
    }
    // merge_selections
    while (node->kids[0]->expr.operation == LO::kSelection &&
           node->kids[0]->kids.size() == 1 && rd::HasPred(node->expr) &&
           rd::HasPred(node->kids[0]->expr) &&
           EvalConstPred(node->expr.predicate) != ConstTruth::kFalseOrNull) {
      NodePtr inner = std::move(node->kids[0]);
      node->expr.predicate = rd::CanonicalizeConjuncts(BinaryExpressionExp(
          *inner->expr.predicate, BO::kAnd, *node->expr.predicate));
      PropagateFlags(*node, inner->branch_local, inner->sample_barrier);
      node->kids[0] = std::move(inner->kids[0]);
      node->is_base_group = false;
      props.Invalidate();
      ++rw;
    }
    const ConstTruth ct = EvalConstPred(node->expr.predicate);
    if (ct == ConstTruth::kFalseOrNull && KidsSafeToDrop(m, *node) &&
        !EnclosingFoldRefsAnti(m, enclosing_fold, *node)) {
      // eliminate_false_selection
      node = MakeEmpty(std::move(node->kids[0]), node->branch_local,
                       node->sample_barrier);
      props.Invalidate();
      return rw + 1;
    }
    if (ct == ConstTruth::kTrue) {
      // eliminate_true_selection
      const bool bl = node->branch_local;
      const bool sb = node->sample_barrier;
      node = std::move(node->kids[0]);
      PropagateFlags(*node, bl, sb);
      props.Invalidate();
      return rw + 1;
    }
    // predicate_pullup_redundancy: drop pure non-throwing conjuncts already
    // guaranteed by a descendant filter pulled up through projections, grouped
    // aggregations, UNION ALL, CTE leaves, and non-null-supplying join sides —
    // exactly, or by SargSet containment (pulled set of a column inside the
    // conjunct's set). A conjunct whose set is disjoint from the pulled set is
    // FALSE on every row, so the selection folds to empty when every conjunct
    // is non-throwing.
    if (rd::HasPred(node->expr) && node->expr.target_list.empty()) {
      std::vector<Expr> pulled;
      PulledColMetas metas;
      CollectPulledUpPredicates(m, *node->kids[0], &pulled, 0, &metas);
      if (!pulled.empty()) {
        const auto meta_of = [&](const Col& c) {
          return ResolvePulledColMeta(m, metas, c);
        };
        struct PulledSarg {
          SargDomain dom;
          SargSet set;
          bool ok{true};
        };
        std::unordered_map<Str, PulledSarg> sargs;
        for (const Expr& pe : pulled) {
          auto at = ParseColumnSargPredicate(pe, meta_of);
          if (!at) {
            continue;
          }
          const Str key = PulledColKey(at->column);
          auto it = sargs.find(key);
          if (it == sargs.end()) {
            sargs.emplace(
                key, PulledSarg{.dom = at->domain, .set = std::move(at->set)});
          } else if (it->second.dom != at->domain) {
            it->second.ok = false;
          } else {
            it->second.set = SargSet::Intersect(it->second.set, at->set);
          }
        }
        auto pred_key = [&](const Expr& e) -> Str {
          const Expr canon = rd::CanonicalizeConjuncts(e);
          return rd::ExpressionIdentity(canon ? canon : e);
        };
        std::unordered_set<Str> guaranteed;
        guaranteed.reserve(pulled.size());
        for (const Expr& pe : pulled) {
          guaranteed.insert(pred_key(pe));
        }
        const auto conjs = SplitConjuncts(*node->expr.predicate);
        std::vector<Expr> kept;
        kept.reserve(conjs.size());
        size_t dropped = 0;
        bool contradicted = false;
        for (const Expr& c : conjs) {
          if (c && !ContainsParameterSlot(c) &&
              guaranteed.contains(pred_key(c))) {
            ++dropped;
            continue;
          }
          if (const auto at = sargs.empty() || !c
                                  ? std::nullopt
                                  : ParseColumnSargPredicate(c, meta_of)) {
            const auto it = sargs.find(PulledColKey(at->column));
            if (it != sargs.end() && it->second.ok &&
                it->second.dom == at->domain) {
              const SargSet& g = it->second.set;
              if (SargSet::Intersect(g, at->set.Complement()).IsEmpty()) {
                ++dropped;
                continue;
              }
              contradicted |= SargSet::Intersect(g, at->set).IsEmpty();
            }
          }
          kept.push_back(c);
        }
        if (contradicted &&
            rg::all_of(conjs,
                       [&](const Expr& c) {
                         return c && !ContainsParameterSlot(c) &&
                                rd::SafePlannerExpression(m, c);
                       }) &&
            SubtreeSafeToDrop(m, *node->kids[0]) &&
            !EnclosingFoldRefsAnti(m, enclosing_fold, *node)) {
          node = MakeEmpty(std::move(node->kids[0]), node->branch_local,
                           node->sample_barrier);
          props.Invalidate();
          return rw + 1;
        }
        if (dropped > 0) {
          if (kept.empty()) {
            const bool bl = node->branch_local;
            const bool sb = node->sample_barrier;
            node = std::move(node->kids[0]);
            PropagateFlags(*node, bl, sb);
          } else {
            node->expr.predicate = CombineConjuncts(std::move(kept));
            node->is_base_group = false;
          }
          props.Invalidate();
          return rw + dropped;
        }
      }
    }
    // cross_to_inner_with_predicate: defer when a child still contains a
    // predicate-less kCrossJoin and `pred` has a single-side conjunct heading
    // into it, so push_filter_through_ops splits the chain top-down before
    // folding (e.g. (A LOJ B), C, D with WHERE join predicates).
    if (node->kids[0]->expr.operation == LO::kCrossJoin &&
        node->kids[0]->kids.size() == 2 && rd::HasPred(node->expr) &&
        !(defer_cross_for_pushdown &&
          ShouldDeferCrossToInnerForPushdown(m, *node->kids[0],
                                             *node->expr.predicate))) {
      NodePtr cj = std::move(node->kids[0]);
      cj->expr.operation = LO::kJoin;
      cj->expr.join_type = 0;
      cj->expr.predicate = std::move(node->expr.predicate);
      cj->is_base_group = false;
      PropagateFlags(*cj, node->branch_local, node->sample_barrier);
      node = std::move(cj);
      props.Invalidate();
      ++rw;
    }
    // Post-unnest MarkJoin -> SemiJoin / AntiJoin / NullAwareAnti when the
    // mark column is dropped by an enclosing Projection/Aggregation and only
    // consumed as a single top-level Selection conjunct.
    if (node->expr.operation == LO::kSelection && node->kids.size() == 1 &&
        rd::HasPred(node->expr) && node->kids[0]->expr.operation == LO::kJoin &&
        node->kids[0]->expr.join_type ==
            static_cast<uint8_t>(JoinKind::kMark) &&
        node->kids[0]->kids.size() == 2) {
      LogicalNode& mkj = *node->kids[0];
      const Str mk_name = mkj.expr.mark_column.name.empty()
                              ? "__mark"
                              : mkj.expr.mark_column.name;
      if (AncestorsAllowDropMarkCol(ancestors, mk_name) &&
          !rg::any_of(node->expr.target_list, [&](const NE& t) {
            return ExprRefsMarkCol(t.expression, mk_name);
          })) {
        const StrSet lrels = rd::RelSet(mkj.kids[0]->relations);
        const StrSet rrels = rd::RelSet(mkj.kids[1]->relations);
        const auto conjs = SplitConjuncts(*node->expr.predicate);
        std::optional<JoinKind> reduced_kind;
        bool valid_mark_use = true;
        std::vector<Expr> rem;
        rem.reserve(conjs.size());
        for (const Expr& c : conjs) {
          if (!ExprRefsMarkCol(c, mk_name)) {
            rem.push_back(c);
            continue;
          }
          if (reduced_kind.has_value()) {
            valid_mark_use = false;
            break;
          }
          reduced_kind = ClassifyMarkSelectionConjunct(
              c, mk_name, mkj.expr.mark_null_aware, mkj.expr.predicate, lrels,
              rrels);
          if (!reduced_kind.has_value()) {
            valid_mark_use = false;
            break;
          }
        }
        if (valid_mark_use && reduced_kind.has_value()) {
          if (*reduced_kind == JoinKind::kSemi) {
            mkj.expr.operation = LO::kSemiJoin;
            mkj.expr.join_type = 0;
          } else if (*reduced_kind == JoinKind::kAnti) {
            mkj.expr.operation = LO::kAntiJoin;
            mkj.expr.join_type = 0;
          } else {
            mkj.expr.operation = LO::kAntiJoin;
            mkj.expr.join_type = static_cast<uint8_t>(JoinKind::kNullAwareAnti);
          }
          mkj.expr.mark_column = Col{};
          mkj.expr.mark_null_aware = false;
          mkj.expr.output_schema = Schema{};
          mkj.is_base_group = false;
          mkj.tag_hint = "mark_reduce:";
          if (rem.empty()) {
            const bool bl = node->branch_local;
            const bool sb = node->sample_barrier;
            TVec st = std::move(node->expr.target_list);
            NodePtr unwrapped = std::move(node->kids[0]);
            if (!st.empty()) {
              unwrapped->expr.target_list = std::move(st);
            }
            PropagateFlags(*unwrapped, bl, sb);
            node = std::move(unwrapped);
          } else {
            node->expr.predicate = rd::Canon(rem);
            node->is_base_group = false;
          }
          props.Invalidate();
          ++rw;
        }
      }
    }
    // count_gt_zero_to_semijoin (#existscount):
    // Selection(LeftOuterJoin(L, Agg(R, GROUP BY rkeys, [COUNT(*) AS cnt])),
    //           COALESCE(cnt, 0) > 0)  ->  SemiJoin(L, R, join_pred)
    // (and COALESCE(cnt, 0) = 0 -> AntiJoin(L, R, join_pred))
    // when neither `cnt` nor `R` is referenced above and `Agg` has no HAVING.
    if (node->expr.operation == LO::kSelection && node->kids.size() == 1 &&
        rd::HasPred(node->expr) && node->expr.target_list.empty() &&
        node->expr.output_schema.ColumnCount() == 0 &&
        node->kids[0]->expr.operation == LO::kOuterJoin &&
        node->kids[0]->expr.join_type == 0 && node->kids[0]->kids.size() == 2 &&
        rd::HasPred(node->kids[0]->expr) &&
        node->kids[0]->expr.target_list.empty() &&
        node->kids[0]->expr.output_schema.ColumnCount() == 0 &&
        !node->kids[0]->sample_barrier &&
        node->kids[0]->kids[1]->expr.operation == LO::kAggregation &&
        node->kids[0]->kids[1]->kids.size() == 1 &&
        !node->kids[0]->kids[1]->sample_barrier &&
        !node->kids[0]->kids[1]->expr.grouping_sets.empty() &&
        !rd::HasPred(node->kids[0]->kids[1]->expr)) {
      LogicalNode& loj = *node->kids[0];
      LogicalNode& agg = *loj.kids[1];
      Str cnt_name;
      bool agg_safe = true;
      for (const NE& t : agg.expr.target_list) {
        if (!t.expression) {
          continue;
        }
        if (t.expression->Type() == TT::kAggregateExp) {
          const auto& ae = t.expression->AsAggregateExpression();
          const bool is_count_star =
              ae.GetType() == AT::kCount && !ae.Distinct() &&
              !ae.HasWhereFilter() &&
              ae.GetPartialMode() == PartialAggMode::kNone &&
              (!ae.Child() ||
               (rd::IsConst(ae.Child()) && !rd::ValOf(ae.Child()).IsNull()));
          if (is_count_star && !t.name.empty() && cnt_name.empty()) {
            cnt_name = t.name;
          } else if (!rd::SimpleAgg(ae) ||
                     !rd::OneOf(ae.GetType(), AT::kCount, AT::kMin, AT::kMax,
                                AT::kAnyValue) ||
                     (ae.Child() &&
                      !rd::SafePlannerExpression(m, ae.Child()))) {
            agg_safe = false;
            break;
          }
        } else if (rd::ContainsAggregate(t.expression) ||
                   !rd::SafePlannerExpression(m, t.expression)) {
          agg_safe = false;
          break;
        }
      }
      if (agg_safe && !cnt_name.empty() &&
          rg::all_of(agg.expr.grouping_sets, [&](const Expr& g) {
            return g && rd::IsCol(g) && rd::SafePlannerExpression(m, g);
          })) {
        const StrSet rrels = rd::RelSet(agg.relations);
        StrSet rhs_bare;
        CollectBareOutputNames(agg, &rhs_bare);
        rhs_bare.insert(AsciiToLower(cnt_name));
        const StrSet lrels = rd::RelSet(loj.kids[0]->relations);
        StrSet gcol_names;
        for (const Expr& g : agg.expr.grouping_sets) {
          gcol_names.insert(AsciiToLower(rd::ColOf(g).name));
        }
        const bool jpred_ok =
            rd::SafePlannerExpression(m, *loj.expr.predicate) &&
            rg::all_of(
                (*loj.expr.predicate)->TouchedColumns(), [&](const Col& c) {
                  if (!c.schema.empty() && lrels.contains(c.schema)) {
                    return true;
                  }
                  return (!c.schema.empty() && rrels.contains(c.schema) &&
                          gcol_names.contains(AsciiToLower(c.name)));
                });
        const auto match_cnt_ref = [&](const Expr& e, bool* coalesced) -> bool {
          if (!e) {
            return false;
          }
          if (rd::IsCol(e) && IdentifierEquals(rd::ColOf(e).name, cnt_name)) {
            *coalesced = false;
            return true;
          }
          if (e->Type() == TT::kFunctionCallExp) {
            const auto& fn = e->AsFunctionCallExpression();
            const Str low = AsciiToLower(fn.FuncName());
            if ((low == "coalesce" || low == "ifnull") &&
                fn.Args().size() == 2 && rd::IsCol(fn.Args()[0]) &&
                IdentifierEquals(rd::ColOf(fn.Args()[0]).name, cnt_name) &&
                rd::IsConst(fn.Args()[1]) &&
                !ContainsParameterSlot(fn.Args()[1])) {
              const Value& v = rd::ValOf(fn.Args()[1]);
              if (!v.IsNull() && v.type == VT::kInt64 && !v.IsUnsigned() &&
                  v.value.int_value == 0) {
                *coalesced = true;
                return true;
              }
            }
          }
          return false;
        };
        const auto classify_conj = [&](const Expr& c) -> std::optional<bool> {
          if (!c || c->Type() != TT::kBinaryExp) {
            return std::nullopt;
          }
          const auto& b = c->AsBinaryExpression();
          bool coalesced = false;
          BO op = b.Op();
          const Expr* lit = nullptr;
          if (match_cnt_ref(b.Left(), &coalesced) && rd::IsConst(b.Right()) &&
              !ContainsParameterSlot(b.Right())) {
            lit = &b.Right();
          } else if (match_cnt_ref(b.Right(), &coalesced) &&
                     rd::IsConst(b.Left()) &&
                     !ContainsParameterSlot(b.Left())) {
            lit = &b.Left();
            if (op == BO::kLessThan) {
              op = BO::kGreaterThan;
            } else if (op == BO::kLessThanEquals) {
              op = BO::kGreaterThanEquals;
            } else if (op == BO::kGreaterThan) {
              op = BO::kLessThan;
            } else if (op == BO::kGreaterThanEquals) {
              op = BO::kLessThanEquals;
            }
          } else {
            return std::nullopt;
          }
          const Value& v = rd::ValOf(*lit);
          if (v.IsNull() || v.type != VT::kInt64 || v.IsUnsigned()) {
            return std::nullopt;
          }
          const int64_t k = v.value.int_value;
          if ((op == BO::kGreaterThan && k == 0) ||
              (op == BO::kGreaterThanEquals && k == 1) ||
              (op == BO::kNotEquals && k == 0)) {
            return true;
          }
          if (coalesced && ((op == BO::kEquals && k == 0) ||
                            (op == BO::kLessThanEquals && k == 0) ||
                            (op == BO::kLessThan && k == 1))) {
            return false;
          }
          return std::nullopt;
        };
        if (jpred_ok && (ancestors.empty() ||
                         (AncestorsDropRelations(m, ancestors, rrels) &&
                          !AncestorsRefBareNames(ancestors, rhs_bare)))) {
          const auto conjs = SplitConjuncts(*node->expr.predicate);
          std::optional<bool> is_semi;
          std::vector<Expr> rem;
          bool ok = true;
          for (const Expr& c : conjs) {
            if (!is_semi.has_value()) {
              if (const auto cls = classify_conj(c); cls.has_value()) {
                is_semi = cls;
                continue;
              }
            }
            if (ExprTouchesRels(c, rrels) ||
                rg::any_of(c->TouchedColumns(), [&](const Col& tc) {
                  return IdentifierEquals(tc.name, cnt_name);
                })) {
              ok = false;
              break;
            }
            rem.push_back(c);
          }
          if (ok && is_semi.has_value()) {
            const bool agg_bl = agg.branch_local;
            const bool agg_sb = agg.sample_barrier;
            loj.kids[1] = std::move(agg.kids[0]);
            PropagateFlags(*loj.kids[1], agg_bl, agg_sb);
            loj.expr.operation = *is_semi ? LO::kSemiJoin : LO::kAntiJoin;
            loj.expr.join_type = 0;
            loj.is_base_group = false;
            loj.tag_hint = *is_semi ? "count_gt0_semi:" : "count_eq0_anti:";
            if (rem.empty()) {
              const bool bl = node->branch_local;
              const bool sb = node->sample_barrier;
              node = std::move(node->kids[0]);
              PropagateFlags(*node, bl, sb);
            } else {
              node->expr.predicate = CombineConjuncts(rem);
              node->is_base_group = false;
            }
            props.Invalidate();
            return rw + 1;
          }
        }
      }
    }
  }

  // Post-unnest SingleJoin -> LeftOuter when RHS is proven max_1_row / empty
  // or unique on domain-compatible equi-join keys.
  if (node->expr.operation == LO::kJoin &&
      node->expr.join_type == static_cast<uint8_t>(JoinKind::kSingle) &&
      node->kids.size() == 2) {
    const LP& rp = props.Get(*node->kids[1]);
    bool rhs_at_most_one = rp.max_1_row || rp.is_empty;
    if (!rhs_at_most_one && rd::HasPred(node->expr)) {
      const StrSet lrels = rd::RelSet(node->kids[0]->relations);
      const StrSet rrels = rd::RelSet(node->kids[1]->relations);
      StrSet rhs_eq_cols;
      StrSet rhs_ns_cols;
      for (const Expr& c : SplitConjuncts(*node->expr.predicate)) {
        if (!c || c->Type() != TT::kBinaryExp) {
          continue;
        }
        const auto& b = c->AsBinaryExpression();
        if (b.Op() != BO::kEquals && b.Op() != BO::kIsNotDistinctFrom) {
          continue;
        }
        const bool is_ns = (b.Op() == BO::kIsNotDistinctFrom);
        for (const auto& [x, other] :
             std::array<std::pair<const Expr&, const Expr&>, 2>{
                 {{b.Left(), b.Right()}, {b.Right(), b.Left()}}}) {
          if (rd::IsCol(x) && !rd::ColOf(x).schema.empty() &&
              rrels.contains(rd::ColOf(x).schema) &&
              SingleJoinRhsDomainCompatible(m, rd::ColOf(x), other, lrels,
                                            is_ns)) {
            if (is_ns) {
              rhs_ns_cols.insert(rd::ColOf(x).ToString());
            } else {
              rhs_eq_cols.insert(rd::ColOf(x).ToString());
            }
          }
        }
      }
      StrSet both_cols = rhs_eq_cols;
      both_cols.insert(rhs_ns_cols.begin(), rhs_ns_cols.end());
      rhs_at_most_one = (!rhs_eq_cols.empty() &&
                         rp.IsUniqueOn(rhs_eq_cols, /*null_rejecting=*/true)) ||
                        (!both_cols.empty() &&
                         rp.IsUniqueOn(both_cols, /*null_rejecting=*/false));
    }
    if (rhs_at_most_one) {
      node->expr.operation = LO::kOuterJoin;
      node->expr.join_type = 0;
      if (!rd::HasPred(node->expr)) {
        node->expr.predicate = ConstantValueExp(Value(true));
      }
      node->is_base_group = false;
      node->tag_hint = "single_to_left:";
      props.Invalidate();
      ++rw;
    }
  }

  // Post-unnest NullAwareAnti -> Anti when every join conjunct is guaranteed
  // non-NULL (both sides proven NOT NULL or two-valued predicates).
  if (node->expr.operation == LO::kAntiJoin &&
      node->expr.join_type == static_cast<uint8_t>(JoinKind::kNullAwareAnti) &&
      node->kids.size() == 2 && rd::HasPred(node->expr)) {
    const LP& lp = props.Get(*node->kids[0]);
    const LP& rp = props.Get(*node->kids[1]);
    const StrSet lrels = rd::RelSet(node->kids[0]->relations);
    const StrSet rrels = rd::RelSet(node->kids[1]->relations);
    if (NullAwareAntiPredAlwaysTwoValued(m, *node->expr.predicate, lp, rp,
                                         lrels, rrels)) {
      node->expr.join_type = 0;
      node->is_base_group = false;
      node->tag_hint = "naa_to_anti:";
      props.Invalidate();
      ++rw;
    }
  }

  const LO op = node->expr.operation;
  // join_to_cross_if_no_predicate
  if (op == LO::kJoin && node->expr.join_type == 0 &&
      !rd::HasPred(node->expr) && node->kids.size() == 2) {
    node->expr.operation = LO::kCrossJoin;
    node->expr.predicate.reset();
    node->is_base_group = false;
    ++rw;
  }
  // join_identity_dummy
  if (node->expr.operation == LO::kCrossJoin && node->kids.size() == 2) {
    const bool ld = node->kids[0]->expr.operation == LO::kDummyScan;
    const bool rd_ = node->kids[1]->expr.operation == LO::kDummyScan;
    if (ld != rd_) {
      NodePtr& surv = ld ? node->kids[1] : node->kids[0];
      if (surv->relations == node->relations) {
        const bool bl = node->branch_local;
        const bool sb = node->sample_barrier;
        node = std::move(surv);
        PropagateFlags(*node, bl, sb);
        return rw + 1;
      }
    }
  }
  // semi/anti join with a guaranteed 1-row kDummyScan RHS and TRUE predicate:
  // L ⋉_{TRUE} Dummy ≡ L;  L ▷_{TRUE} Dummy ≡ ∅.
  if (!sample_safe && node->kids.size() == 2 &&
      node->kids[1]->expr.operation == LO::kDummyScan &&
      !node->kids[1]->sample_barrier && node->expr.target_list.empty() &&
      node->expr.output_schema.ColumnCount() == 0 &&
      (node->expr.operation == LO::kSemiJoin ||
       (node->expr.operation == LO::kAntiJoin && node->expr.join_type == 0)) &&
      (!rd::HasPred(node->expr) ||
       EvalConstPred(node->expr.predicate) == ConstTruth::kTrue)) {
    const bool is_semi = node->expr.operation == LO::kSemiJoin;
    const bool bl = node->branch_local;
    const bool sb = node->sample_barrier;
    if (is_semi) {
      node = std::move(node->kids[0]);
      PropagateFlags(*node, bl, sb);
      RefreshAncestorRelations(ancestors);
    } else {
      node = MakeEmpty(std::move(node));
    }
    props.Invalidate();
    return rw + 1;
  }
  if (!sample_safe && node->kids.size() == 2) {
    // join_on_false_to_empty
    if (node->expr.operation == LO::kJoin && node->expr.join_type == 0 &&
        EvalConstPred(node->expr.predicate) == ConstTruth::kFalseOrNull &&
        KidsSafeToDrop(m, *node)) {
      node = MakeEmpty(std::move(node));
      return rw + 1;
    }
    // join_empty_simplification
    if (rd::OneOf(node->expr.operation, LO::kJoin, LO::kCrossJoin,
                  LO::kSemiJoin, LO::kAntiJoin) &&
        !EnclosingFoldRefsAnti(m, enclosing_fold, *node)) {
      const bool preserves_left =
          node->expr.operation == LO::kAntiJoin ||
          (node->expr.operation == LO::kJoin && node->expr.join_type != 0);
      if ((node->kids[0]->expr.operation == LO::kEmpty ||
           (!preserves_left && node->kids[1]->expr.operation == LO::kEmpty)) &&
          KidsSafeToDrop(m, *node)) {
        node = MakeEmpty(std::move(node));
        return rw + 1;
      }
    }
    // Empty-RHS AntiJoin / NullAwareAnti fold: L ▷ ∅ ≡ L (even for NULL keys).
    if (node->expr.operation == LO::kAntiJoin &&
        node->kids[1]->expr.operation == LO::kEmpty &&
        !node->kids[1]->sample_barrier && node->expr.target_list.empty() &&
        node->expr.output_schema.ColumnCount() == 0 &&
        AncestorsDropRelations(m, ancestors,
                               rd::RelSet(node->kids[1]->relations))) {
      const bool bl = node->branch_local;
      const bool sb = node->sample_barrier;
      node = std::move(node->kids[0]);
      PropagateFlags(*node, bl, sb);
      RefreshAncestorRelations(ancestors);
      props.Invalidate();
      return rw + 1;
    }
    // Generalized OUTER JOIN elimination (LEFT dropping RHS, RIGHT dropping
    // LHS) when the discarded side is unreferenced, pure/non-throwing, and
    // proven at-most-1-row per preserved row (max_1_row, empty, or composite/
    // single unique equi-join keys).
    if (node->expr.operation == LO::kOuterJoin &&
        (node->expr.join_type == 0 || node->expr.join_type == 1) &&
        node->expr.target_list.empty() &&
        node->expr.output_schema.ColumnCount() == 0 &&
        (!rd::HasPred(node->expr) ||
         rd::SafePlannerExpression(m, *node->expr.predicate))) {
      const size_t kept_idx = node->expr.join_type == 0 ? 0U : 1U;
      const size_t drop_idx = 1U - kept_idx;
      const LogicalNode& kept = *node->kids[kept_idx];
      const LogicalNode& drop = *node->kids[drop_idx];
      const StrSet drels = rd::RelSet(drop.relations);
      const StrSet krels = rd::RelSet(kept.relations);
      const bool rels_disjoint =
          rg::none_of(drels, [&](const Str& r) { return krels.contains(r); });
      StrSet drop_bare;
      CollectBareOutputNames(drop, &drop_bare);
      if (rels_disjoint && SubtreeSafeToDrop(m, drop) &&
          AncestorsDropRelations(m, ancestors, drels) &&
          !AncestorsRefBareNames(ancestors, drop_bare)) {
        const LP& dp = props.Get(drop);
        bool drop_at_most_one = dp.max_1_row || dp.is_empty;
        if (!drop_at_most_one && rd::HasPred(node->expr)) {
          StrSet drop_eq_cols;
          StrSet drop_ns_cols;
          for (const Expr& c : SplitConjuncts(*node->expr.predicate)) {
            if (!c || c->Type() != TT::kBinaryExp) {
              continue;
            }
            const auto& b = c->AsBinaryExpression();
            if (b.Op() != BO::kEquals && b.Op() != BO::kIsNotDistinctFrom) {
              continue;
            }
            const bool is_ns = (b.Op() == BO::kIsNotDistinctFrom);
            for (const auto& [x, other] :
                 std::array<std::pair<const Expr&, const Expr&>, 2>{
                     {{b.Left(), b.Right()}, {b.Right(), b.Left()}}}) {
              if (rd::IsCol(x) && !rd::ColOf(x).schema.empty() &&
                  drels.contains(rd::ColOf(x).schema) &&
                  SingleJoinRhsDomainCompatible(m, rd::ColOf(x), other, krels,
                                                is_ns)) {
                if (is_ns) {
                  drop_ns_cols.insert(rd::ColOf(x).ToString());
                } else {
                  drop_eq_cols.insert(rd::ColOf(x).ToString());
                }
              }
            }
          }
          StrSet both_cols = drop_eq_cols;
          both_cols.insert(drop_ns_cols.begin(), drop_ns_cols.end());
          drop_at_most_one =
              (!drop_eq_cols.empty() &&
               dp.IsUniqueOn(drop_eq_cols, /*null_rejecting=*/true)) ||
              (!both_cols.empty() &&
               dp.IsUniqueOn(both_cols, /*null_rejecting=*/false));
        }
        if (drop_at_most_one ||
            AncestorsAreMultiplicityInsensitive(m, ancestors)) {
          const bool bl = node->branch_local;
          const bool sb = node->sample_barrier;
          node = std::move(node->kids[kept_idx]);
          PropagateFlags(*node, bl, sb);
          RefreshAncestorRelations(ancestors);
          props.Invalidate();
          return rw + 1;
        }
      }
    }
    // Generalized INNER JOIN FK elimination (single & composite enforced FKs):
    // C ⋈_{c.fk = p.pk} P ≡ C when P is an unfiltered base scan unreferenced
    // above, FK is enforced, all child FK columns are NOT NULL & unmodified
    // from C's scan, and P is unique on the referenced key columns.
    if (node->expr.operation == LO::kJoin && node->expr.join_type == 0 &&
        rd::HasPred(node->expr) && node->expr.target_list.empty() &&
        node->expr.output_schema.ColumnCount() == 0 &&
        rd::SafePlannerExpression(m, *node->expr.predicate)) {
      const auto conjs = SplitConjuncts(*node->expr.predicate);
      for (size_t parent_idx : {size_t{0}, size_t{1}}) {
        const size_t child_idx = 1U - parent_idx;
        const LogicalNode& pnode = *node->kids[parent_idx];
        const LogicalNode& cnode = *node->kids[child_idx];
        const auto eqs = CollectFkEqualities(m, cnode, pnode, conjs);
        if (!eqs.has_value()) {
          continue;
        }
        const Str& prel = eqs->p_rel;
        const Str& c_rel = eqs->c_rel;
        const StrSet prels{prel};
        if (!AncestorsDropRelations(m, ancestors, prels)) {
          continue;
        }
        const bool has_snap_proof = !sample_safe &&
                                    snapshot_fk_proof != nullptr &&
                                    static_cast<bool>(*snapshot_fk_proof);
        const std::vector<std::vector<Str>> fks = MatchingEnforcedFks(m, *eqs);
        if (fks.empty() && !has_snap_proof) {
          continue;
        }
        const LP& clp = props.Get(cnode);
        const LP& plp = props.Get(pnode);
        bool fk_eliminable = false;
        for (const std::vector<Str>& child_cols : fks) {
          StrSet pkey_set;
          bool all_child_not_null = true;
          for (const Str& cc : child_cols) {
            if (!clp.IsNotNull(c_rel + "." + cc)) {
              all_child_not_null = false;
              break;
            }
          }
          for (const auto& [ccol, pcol] : eqs->pairs) {
            pkey_set.insert(prel + "." + pcol.name);
          }
          if (all_child_not_null &&
              plp.IsUniqueOn(pkey_set, /*null_rejecting=*/true)) {
            fk_eliminable = true;
            break;
          }
        }
        if (!fk_eliminable && has_snap_proof && eqs->pairs.size() == 1) {
          const auto& [ccol, pcol] = eqs->pairs[0];
          const StrSet pkey_set{prel + "." + pcol.name};
          if (plp.IsUniqueOn(pkey_set, /*null_rejecting=*/true) &&
              (*snapshot_fk_proof)(c_rel, ccol.name, prel, pcol.name)) {
            fk_eliminable = true;
          }
        }
        if (fk_eliminable) {
          const bool bl = node->branch_local;
          const bool sb = node->sample_barrier;
          node = std::move(node->kids[child_idx]);
          PropagateFlags(*node, bl, sb);
          RefreshAncestorRelations(ancestors);
          props.Invalidate();
          return rw + 1;
        }
      }
    }
    // fk_semi_anti_elimination: for C ⋉ P / C ▷ P (NOT EXISTS anti) whose
    // predicate is exactly `c.k_i = p.k'_i` against an unfiltered base scan P,
    // every row of C whose keys are all non-NULL has a partner in P when
    //  - an enforced FK (MATCH SIMPLE) maps C's keys onto P's, or
    //  - P scans C's own table and each pair compares a column with itself
    //    (the row is its own partner; DOUBLE is excluded since NaN != NaN),
    // because both scans read the same statement snapshot and C's key values
    // come unmodified from its base scan. So the semi-join keeps exactly the
    // rows with all keys non-NULL and the anti-join exactly the others.
    if ((node->expr.operation == LO::kSemiJoin ||
         (node->expr.operation == LO::kAntiJoin &&
          node->expr.join_type == 0)) &&
        node->kids.size() == 2 && rd::HasPred(node->expr) &&
        node->expr.target_list.empty() &&
        node->expr.output_schema.ColumnCount() == 0 &&
        rd::SafePlannerExpression(m, *node->expr.predicate)) {
      const auto conjs = SplitConjuncts(*node->expr.predicate);
      const auto eqs =
          CollectFkEqualities(m, *node->kids[0], *node->kids[1], conjs);
      bool eliminable = false;
      if (eqs.has_value()) {
        eliminable = !MatchingEnforcedFks(m, *eqs).empty();
        if (!eliminable) {
          const auto cit = m.GetTableSchemas().find(eqs->c_rel);
          const bool same_table =
              cit != m.GetTableSchemas().end() && !cit->second.Name().empty() &&
              IdentifierEquals(Str(cit->second.Name()), eqs->p_phys);
          eliminable =
              same_table &&
              rg::all_of(eqs->pairs, [&](const std::pair<Col, Col>& pr) {
                return IdentifierEquals(pr.first.name, pr.second.name) &&
                       IsReflexiveScalarEqColumn(
                           rd::LookupMemoCol(m, pr.first));
              });
        }
        if (!eliminable && eqs->pairs.size() == 1 && !sample_safe &&
            snapshot_fk_proof != nullptr &&
            static_cast<bool>(*snapshot_fk_proof)) {
          const auto& [ccol, pcol] = eqs->pairs[0];
          eliminable = (*snapshot_fk_proof)(eqs->c_rel, ccol.name, eqs->p_rel,
                                            pcol.name);
        }
      }
      if (eliminable) {
        const bool semi = node->expr.operation == LO::kSemiJoin;
        std::vector<Expr> key_tests;
        key_tests.reserve(eqs->pairs.size());
        for (const auto& [ccol, pcol] : eqs->pairs) {
          key_tests.push_back(UnaryExpressionExp(
              ColumnValueExp(ccol), semi ? UO::kIsNotNull : UO::kIsNull));
        }
        Expr pred = key_tests.front();
        for (size_t i = 1; i < key_tests.size(); ++i) {
          pred = BinaryExpressionExp(std::move(pred), semi ? BO::kAnd : BO::kOr,
                                     key_tests[i]);
        }
        const bool bl = node->branch_local;
        const bool sb = node->sample_barrier;
        node = MakeSelNode(std::move(node->kids[0]), std::move(pred),
                           semi ? "fk_semi_elim" : "fk_anti_elim", bl);
        PropagateFlags(*node, bl, sb);
        RefreshAncestorRelations(ancestors);
        props.Invalidate();
        return rw + 1;
      }
    }
    // self_semijoin_elimination: for L ⋉_{l.pk = r.pk AND P(r)} R where R is a
    // (possibly filtered) base scan of the same physical table as a direct scan
    // l in L and r.pk is unique (PK/UNIQUE), the only row in R matching l is l
    // itself. Rewrite to Selection(L, l.pk IS NOT NULL AND P(l)).
    if (node->expr.operation == LO::kSemiJoin && node->kids.size() == 2 &&
        rd::HasPred(node->expr) && node->expr.target_list.empty() &&
        node->expr.output_schema.ColumnCount() == 0 && !node->sample_barrier &&
        rd::SafePlannerExpression(m, *node->expr.predicate)) {
      const LogicalNode* dcur = node->kids[1].get();
      std::vector<Expr> rhs_filters;
      bool rhs_ok = true;
      while (dcur != nullptr && dcur->expr.operation == LO::kSelection &&
             dcur->kids.size() == 1 && !dcur->sample_barrier) {
        if (rd::HasPred(dcur->expr)) {
          if (!rd::SafePlannerExpression(m, *dcur->expr.predicate)) {
            rhs_ok = false;
            break;
          }
          rhs_filters.push_back(*dcur->expr.predicate);
        }
        dcur = dcur->kids[0].get();
      }
      if (rhs_ok && dcur != nullptr && dcur->expr.operation == LO::kScan &&
          !dcur->sample_barrier &&
          !(dcur->expr.demand_guard && *dcur->expr.demand_guard) &&
          dcur->relations.size() == 1 &&
          (!dcur->scan_filter ||
           rd::SafePlannerExpression(m, dcur->scan_filter))) {
        const LogicalNode& dnode = *dcur;
        const LogicalNode& knode = *node->kids[0];
        const Str& r_drop = dnode.relations[0];
        const Str p_drop = ResolvePhysicalTableName(m, dnode, r_drop);
        const StrSet krels = rd::RelSet(knode.relations);
        if (!p_drop.empty() && !krels.contains(r_drop)) {
          const auto conjs = SplitConjuncts(*node->expr.predicate);
          struct SemiCand {
            std::vector<size_t> conj_indices;
            std::vector<Str> col_names;
            StrSet drop_key_set;
          };
          std::unordered_map<Str, SemiCand> by_kept;
          for (size_t ci = 0; ci < conjs.size(); ++ci) {
            const auto eq = rd::MatchColEq(conjs[ci]);
            if (!eq || eq->first.schema.empty() || eq->second.schema.empty() ||
                !IdentifierEquals(eq->first.name, eq->second.name)) {
              continue;
            }
            Col kcol, dcol;
            if (eq->second.schema == r_drop &&
                krels.contains(eq->first.schema)) {
              kcol = eq->first;
              dcol = eq->second;
            } else if (eq->first.schema == r_drop &&
                       krels.contains(eq->second.schema)) {
              kcol = eq->second;
              dcol = eq->first;
            } else {
              continue;
            }
            if (!SelfJoinKeyColValid(m, kcol) ||
                !SelfJoinKeyColValid(m, dcol)) {
              continue;
            }
            auto& cm = by_kept[kcol.schema];
            cm.conj_indices.push_back(ci);
            cm.col_names.push_back(dcol.name);
            cm.drop_key_set.insert(r_drop + "." + dcol.name);
          }
          if (!by_kept.empty()) {
            const LP& dlp = props.Get(dnode);
            const LP& klp = props.Get(knode);
            StrSet drop_bare;
            CollectBareOutputNames(dnode, &drop_bare);
            if (const Schema* dsc = FindSchemaByKeyOrName(m, r_drop)) {
              for (size_t ci = 0; ci < dsc->ColumnCount(); ++ci) {
                drop_bare.insert(AsciiToLower(dsc->GetColumn(ci).Name().name));
              }
            }
            for (const auto& [r_kept, cm] : by_kept) {
              if (r_kept == r_drop ||
                  !RelationValuesDirectFromBaseScan(knode, r_kept)) {
                continue;
              }
              const Schema* ksc = FindSchemaByKeyOrName(m, r_kept);
              const Str p_kept = (ksc != nullptr && !ksc->Name().empty())
                                     ? Str(ksc->Name())
                                     : Str{};
              if (p_kept.empty() || !IdentifierEquals(p_kept, p_drop) ||
                  !dlp.IsUniqueOn(cm.drop_key_set, /*null_rejecting=*/true)) {
                continue;
              }
              std::unordered_set<size_t> matched_idx(cm.conj_indices.begin(),
                                                     cm.conj_indices.end());
              std::vector<Expr> extra;
              bool res_ok = true;
              for (size_t ci = 0; ci < conjs.size(); ++ci) {
                if (matched_idx.contains(ci)) {
                  continue;
                }
                auto remapped =
                    RemapRelationInExpr(conjs[ci], r_drop, r_kept, drop_bare);
                if (!remapped || !*remapped) {
                  res_ok = false;
                  break;
                }
                extra.push_back(std::move(*remapped));
              }
              if (res_ok && dnode.scan_filter) {
                auto remapped = RemapRelationInExpr(dnode.scan_filter, r_drop,
                                                    r_kept, drop_bare);
                if (!remapped || !*remapped) {
                  res_ok = false;
                } else {
                  extra.push_back(std::move(*remapped));
                }
              }
              for (const Expr& rf : rhs_filters) {
                if (!res_ok) {
                  break;
                }
                auto remapped =
                    RemapRelationInExpr(rf, r_drop, r_kept, drop_bare);
                if (!remapped || !*remapped) {
                  res_ok = false;
                  break;
                }
                extra.push_back(std::move(*remapped));
              }
              if (!res_ok) {
                continue;
              }
              for (const Str& cname : cm.col_names) {
                const Col kc(r_kept, cname);
                if (!klp.IsNotNull(kc.ToString())) {
                  extra.push_back(
                      UnaryExpressionExp(ColumnValueExp(kc), UO::kIsNotNull));
                }
              }
              const bool bl = node->branch_local;
              const bool sb = node->sample_barrier;
              NodePtr kept_tree = std::move(node->kids[0]);
              if (!extra.empty()) {
                kept_tree =
                    MakeSelNode(std::move(kept_tree), CombineConjuncts(extra),
                                "self_semi_elim:", bl);
              }
              node = std::move(kept_tree);
              PropagateFlags(*node, bl, sb);
              RefreshAncestorRelations(ancestors);
              props.Invalidate();
              return rw + 1;
            }
          }
        }
      }
    }
    // self_join_elimination: single- and composite-PK self-join elimination
    // with column remapping (including arbitrary join/scan filters and
    // nullable UNIQUE keys). A join carrying its own target list is its own
    // projection boundary: only that list is remapped and re-emitted by a
    // projection over the kept side; otherwise the ancestors up to the
    // nearest projection are remapped.
    const bool own_tl = !node->expr.target_list.empty();
    if (node->expr.operation == LO::kJoin && node->expr.join_type == 0 &&
        rd::HasPred(node->expr) &&
        (own_tl || node->expr.output_schema.ColumnCount() == 0) &&
        !node->sample_barrier &&
        rd::SafePlannerExpression(m, *node->expr.predicate)) {
      const auto conjs = SplitConjuncts(*node->expr.predicate);
      for (size_t drop_idx : {size_t{1}, size_t{0}}) {
        const size_t kept_idx = 1U - drop_idx;
        const LogicalNode& dnode = *node->kids[drop_idx];
        const LogicalNode& knode = *node->kids[kept_idx];
        if (dnode.expr.operation != LO::kScan || dnode.sample_barrier ||
            (dnode.expr.demand_guard && *dnode.expr.demand_guard) ||
            dnode.relations.size() != 1) {
          continue;
        }
        if (dnode.scan_filter &&
            !rd::SafePlannerExpression(m, dnode.scan_filter)) {
          continue;
        }
        const Str& r_drop = dnode.relations[0];
        const Str p_drop = ResolvePhysicalTableName(m, dnode, r_drop);
        if (p_drop.empty()) {
          continue;
        }
        const StrSet krels = rd::RelSet(knode.relations);
        if (krels.contains(r_drop)) {
          continue;
        }
        // Group same-column equi-join conjuncts by candidate kept relation.
        struct CandMatch {
          std::vector<size_t> conj_indices;
          std::vector<Str> col_names;
          StrSet drop_key_set;
        };
        std::unordered_map<Str, CandMatch> by_kept;
        for (size_t ci = 0; ci < conjs.size(); ++ci) {
          const auto eq = rd::MatchColEq(conjs[ci]);
          if (!eq || eq->first.schema.empty() || eq->second.schema.empty() ||
              !IdentifierEquals(eq->first.name, eq->second.name)) {
            continue;
          }
          Col kcol, dcol;
          if (eq->second.schema == r_drop && krels.contains(eq->first.schema)) {
            kcol = eq->first;
            dcol = eq->second;
          } else if (eq->first.schema == r_drop &&
                     krels.contains(eq->second.schema)) {
            kcol = eq->second;
            dcol = eq->first;
          } else {
            continue;
          }
          if (!SelfJoinKeyColValid(m, kcol) || !SelfJoinKeyColValid(m, dcol)) {
            continue;
          }
          auto& cm = by_kept[kcol.schema];
          cm.conj_indices.push_back(ci);
          cm.col_names.push_back(dcol.name);
          cm.drop_key_set.insert(r_drop + "." + dcol.name);
        }
        if (by_kept.empty()) {
          continue;
        }
        const LP& dlp = props.Get(dnode);
        const LP& klp = props.Get(knode);
        StrSet drop_bare;
        CollectBareOutputNames(dnode, &drop_bare);
        if (const Schema* dsc = FindSchemaByKeyOrName(m, r_drop)) {
          for (size_t ci = 0; ci < dsc->ColumnCount(); ++ci) {
            drop_bare.insert(AsciiToLower(dsc->GetColumn(ci).Name().name));
          }
        }
        bool eliminated = false;
        for (const auto& [r_kept, cm] : by_kept) {
          if (r_kept == r_drop ||
              !RelationValuesDirectFromBaseScan(knode, r_kept)) {
            continue;
          }
          const Schema* ksc = FindSchemaByKeyOrName(m, r_kept);
          const Str p_kept = (ksc != nullptr && !ksc->Name().empty())
                                 ? Str(ksc->Name())
                                 : Str{};
          if (p_kept.empty() || !IdentifierEquals(p_kept, p_drop)) {
            continue;
          }
          if (!dlp.IsUniqueOn(cm.drop_key_set, /*null_rejecting=*/true)) {
            continue;
          }
          // Remap residual join conjuncts and drop_scan's scan_filter first
          // (read-only) before mutating ancestors.
          std::unordered_set<size_t> matched_idx(cm.conj_indices.begin(),
                                                 cm.conj_indices.end());
          std::vector<Expr> extra;
          bool res_ok = true;
          for (size_t ci = 0; ci < conjs.size(); ++ci) {
            if (matched_idx.contains(ci)) {
              continue;
            }
            auto remapped =
                RemapRelationInExpr(conjs[ci], r_drop, r_kept, drop_bare);
            if (!remapped || !*remapped) {
              res_ok = false;
              break;
            }
            extra.push_back(std::move(*remapped));
          }
          if (res_ok && dnode.scan_filter) {
            auto remapped = RemapRelationInExpr(dnode.scan_filter, r_drop,
                                                r_kept, drop_bare);
            if (!remapped || !*remapped) {
              res_ok = false;
            } else {
              extra.push_back(std::move(*remapped));
            }
          }
          if (!res_ok) {
            continue;
          }
          TVec kept_tl;
          if (own_tl) {
            kept_tl.reserve(node->expr.target_list.size());
            for (const NE& t : node->expr.target_list) {
              auto remapped =
                  RemapRelationInExpr(t.expression, r_drop, r_kept, drop_bare);
              if (!remapped || !*remapped) {
                res_ok = false;
                break;
              }
              NE kept_t = t;
              kept_t.expression = std::move(*remapped);
              kept_tl.push_back(std::move(kept_t));
            }
            if (!res_ok) {
              continue;
            }
          } else if (!ValidateAndRemapSelfJoinAncestors(m, ancestors, r_drop,
                                                        r_kept, drop_bare)) {
            continue;
          }
          // Preserve NULL rejection for nullable UNIQUE keys (`NULL = NULL` is
          // UNKNOWN).
          StrSet added_nn;
          for (const Str& col_name : cm.col_names) {
            const Str kq = r_kept + "." + col_name;
            if (!klp.IsNotNull(kq) &&
                added_nn.insert(AsciiToLower(col_name)).second) {
              extra.push_back(UnaryExpressionExp(
                  ColumnValueExp(Col(r_kept, col_name)), UO::kIsNotNull));
            }
          }
          const bool bl = node->branch_local;
          const bool sb = node->sample_barrier;
          NodePtr kept_ptr = std::move(node->kids[kept_idx]);
          PropagateFlags(*kept_ptr, bl, sb);
          if (!extra.empty()) {
            kept_ptr = MakeSelNode(std::move(kept_ptr), rd::Canon(extra),
                                   "self_join_elim:", bl);
            PropagateFlags(*kept_ptr, bl, sb);
          }
          if (own_tl) {
            kept_ptr = MakeUnaryLogicalNode(
                rd::MakeLE(LO::kProjection, {}, {}, std::move(kept_tl),
                           std::move(node->expr.output_schema)),
                std::move(kept_ptr), "self_join_proj:");
            PropagateFlags(*kept_ptr, bl, sb);
          }
          node = std::move(kept_ptr);
          RefreshAncestorRelations(ancestors);
          props.Invalidate();
          eliminated = true;
          break;
        }
        if (eliminated) {
          return rw + 1;
        }
      }
    }
  }
  return rw;
}

// ============================================================================
// Pass 3: outer_join_reduce_tree (multi-turn top-down outer-to-inner +
// FULL -> LEFT/RIGHT + HAVING null-rejection)
// ============================================================================

bool IsBasicAgg(AT t) {
  return rd::OneOf(t, AT::kSum, AT::kAvg, AT::kMin, AT::kMax, AT::kCount);
}

bool PredsRejectNullsOnRels(const Memo& m, const StrVec& scope_rels,
                            const std::vector<Expr>& preds,
                            const StrVec& target_rels) {
  if (preds.empty() || target_rels.empty()) {
    return false;
  }
  const auto& schemas = m.GetTableSchemas();
  const auto matches = [&](const Col& c) -> bool {
    if (!c.schema.empty()) {
      return rd::Has(target_rels, c.schema);
    }
    if (c.name.empty() || c.name == "*" || schemas.empty()) {
      return false;
    }
    std::optional<Str> owner;
    for (const Str& rel : scope_rels) {
      const auto it = schemas.find(rel);
      if (it == schemas.end()) {
        return false;
      }
      if (it->second.Offset(Col("", c.name)) >= 0) {
        if (owner && *owner != rel) {
          return false;
        }
        owner = rel;
      }
    }
    return owner.has_value() && rd::Has(target_rels, *owner);
  };
  return rg::any_of(preds, [&](const Expr& p) {
    return p && !ExpressionContainsQuery(p) && !rd::TreeContainsWindowCall(p) &&
           ExpressionRejectsNullsWhere(p, matches, false);
  });
}

std::vector<Expr> AppendFilterPreds(std::vector<Expr> base,
                                    const OptExpr& pred) {
  if (pred && *pred && !ExpressionContainsQuery(*pred) &&
      !rd::TreeContainsWindowCall(*pred)) {
    for (const Expr& c : SplitConjuncts(*pred)) {
      if (c) {
        base.push_back(c);
      }
    }
  }
  return base;
}

size_t OuterJoinReduceRec(const Memo& m,
                          NodePtr& node,  // NOLINT(misc-no-recursion)
                          const std::vector<Expr>& above = {}) {
  if (!node || node->expr.operation == LO::kEmpty) {
    return 0;
  }
  size_t rw = 0;
  const LO op = node->expr.operation;

  if (op == LO::kSelection && node->kids.size() == 1 &&
      rd::HasPred(node->expr)) {
    LogicalNode& child = *node->kids[0];
    if (child.expr.operation == LO::kAggregation && child.kids.size() == 1 &&
        child.kids[0]->expr.operation == LO::kOuterJoin &&
        child.kids[0]->kids.size() == 2 && child.kids[0]->expr.join_type <= 2) {
      // outer_to_inner_join_on_null_rejecting_having
      if (const auto info =
              AnalyzeHavingAgg(node->expr, child.expr, /*with_keys=*/true);
          info && rg::any_of(SplitConjuncts(info->resolved),
                             rd::HavingConjunctRejectsUnmatchedGroup)) {
        LogicalNode& oj = *child.kids[0];
        const auto strict_on_side = [&](const StrVec& side_rels) {
          const auto bad = [&](const Col& c) {
            return c.schema.empty() || c.name == "*" ||
                   rd::Has(side_rels, c.schema);
          };
          return !side_rels.empty() && !rg::any_of(info->bare, bad) &&
                 rg::all_of(info->aggs, [&](const AggregateExpression* a) {
                   return rd::SimpleAgg(*a) && a->Child() &&
                          IsBasicAgg(a->GetType()) &&
                          rd::SafePlannerExpression(m, a->Child()) &&
                          cascades::IsStrictOnRelations(a->Child(), side_rels);
                 });
        };
        const uint8_t jt = oj.expr.join_type;
        const bool rej_l = jt != 0 && strict_on_side(oj.kids[0]->relations);
        const bool rej_r = jt != 1 && strict_on_side(oj.kids[1]->relations);
        if ((jt == 0 && rej_r) || (jt == 1 && rej_l) ||
            (jt == 2 && rej_l && rej_r)) {
          const bool hp = rd::HasPred(oj.expr);
          oj.expr.operation = hp ? LO::kJoin : LO::kCrossJoin;
          oj.expr.join_type = 0;
          if (!hp) {
            oj.expr.predicate.reset();
          }
          oj.is_base_group = false;
          oj.tag_hint = "demoted_outer_having:";
          child.is_base_group = false;
          child.tag_hint = "agg-over-demoted-outer:";
          ++rw;
        } else if (jt == 2 && rej_l) {
          oj.expr.join_type = 0;
          oj.is_base_group = false;
          oj.tag_hint = "full_to_left_having:";
          child.is_base_group = false;
          ++rw;
        } else if (jt == 2 && rej_r) {
          oj.expr.join_type = 1;
          oj.is_base_group = false;
          oj.tag_hint = "full_to_right_having:";
          child.is_base_group = false;
          ++rw;
        }
      }
    }
    const std::vector<Expr> child_above =
        AppendFilterPreds(above, node->expr.predicate);
    rw += OuterJoinReduceRec(m, node->kids[0], child_above);
    return rw;
  }

  if (op == LO::kOuterJoin && node->kids.size() == 2 &&
      node->expr.join_type <= 2) {
    const uint8_t jt = node->expr.join_type;
    const bool rej_l =
        jt != 0 && PredsRejectNullsOnRels(m, node->relations, above,
                                          node->kids[0]->relations);
    const bool rej_r =
        jt != 1 && PredsRejectNullsOnRels(m, node->relations, above,
                                          node->kids[1]->relations);
    bool demoted_inner = false;
    if ((jt == 0 && rej_r) || (jt == 1 && rej_l) ||
        (jt == 2 && rej_l && rej_r)) {
      node->expr.operation =
          rd::HasPred(node->expr) ? LO::kJoin : LO::kCrossJoin;
      node->expr.join_type = 0;
      node->is_base_group = false;
      node->tag_hint = "outer_to_inner:";
      demoted_inner = true;
      ++rw;
    } else if (jt == 2 && rej_l) {
      node->expr.join_type = 0;  // FULL -> LEFT
      node->is_base_group = false;
      node->tag_hint = "full_to_left:";
      ++rw;
    } else if (jt == 2 && rej_r) {
      node->expr.join_type = 1;  // FULL -> RIGHT
      node->is_base_group = false;
      node->tag_hint = "full_to_right:";
      ++rw;
    }
    std::vector<Expr> l_above;
    std::vector<Expr> r_above;
    if (demoted_inner) {
      l_above = AppendFilterPreds(above, node->expr.predicate);
      r_above = l_above;
    } else if (node->expr.join_type == 0) {
      l_above = above;
      r_above = AppendFilterPreds({}, node->expr.predicate);
    } else if (node->expr.join_type == 1) {
      l_above = AppendFilterPreds({}, node->expr.predicate);
      r_above = above;
    }
    rw += OuterJoinReduceRec(m, node->kids[0], l_above);
    rw += OuterJoinReduceRec(m, node->kids[1], r_above);
    return rw;
  }

  if (op == LO::kJoin && node->expr.join_type == 0 && node->kids.size() == 2) {
    const std::vector<Expr> child_above =
        AppendFilterPreds(above, node->expr.predicate);
    rw += OuterJoinReduceRec(m, node->kids[0], child_above);
    rw += OuterJoinReduceRec(m, node->kids[1], child_above);
    return rw;
  }
  if (op == LO::kCrossJoin && node->kids.size() == 2) {
    rw += OuterJoinReduceRec(m, node->kids[0], above);
    rw += OuterJoinReduceRec(m, node->kids[1], above);
    return rw;
  }
  if (op == LO::kSemiJoin && node->kids.size() == 2) {
    const std::vector<Expr> l_above =
        AppendFilterPreds(above, node->expr.predicate);
    const std::vector<Expr> r_above =
        AppendFilterPreds({}, node->expr.predicate);
    rw += OuterJoinReduceRec(m, node->kids[0], l_above);
    rw += OuterJoinReduceRec(m, node->kids[1], r_above);
    return rw;
  }
  if (op == LO::kAntiJoin && node->kids.size() == 2) {
    const std::vector<Expr> r_above =
        node->expr.join_type == 0 ? AppendFilterPreds({}, node->expr.predicate)
                                  : std::vector<Expr>{};
    rw += OuterJoinReduceRec(m, node->kids[0], above);
    rw += OuterJoinReduceRec(m, node->kids[1], r_above);
    return rw;
  }
  if (op == LO::kCteAnchor && node->kids.size() == 2) {
    rw += OuterJoinReduceRec(m, node->kids[0], {});
    rw += OuterJoinReduceRec(m, node->kids[1], above);
    return rw;
  }
  for (auto& kid : node->kids) {
    rw += OuterJoinReduceRec(m, kid, {});
  }
  return rw;
}

size_t NormalizeRightOuterJoinRec(  // NOLINT(misc-no-recursion)
    NodePtr& node) {
  if (!node || node->expr.operation == LO::kEmpty) {
    return 0;
  }
  size_t rw = 0;
  for (auto& kid : node->kids) {
    rw += NormalizeRightOuterJoinRec(kid);
  }
  if (node->expr.operation == LO::kOuterJoin && node->kids.size() == 2 &&
      node->expr.join_type == 1) {
    std::swap(node->kids[0], node->kids[1]);
    node->expr.join_type = 0;
    node->is_base_group = false;
    node->tag_hint = "right_to_left_outer:";
    ++rw;
  }
  return rw;
}

// ============================================================================
// Pass 4: outer_to_anti (2 rules)
// ============================================================================

bool ClassifyOuterToAnti(const Memo& m, const Expr& sel_pred, const LE& oj,
                         const LP& null_props, size_t null_rel_count,
                         const StrSet& kept_rels, const StrSet& null_rels,
                         const StrSet* excluded_residual_rels,
                         std::vector<Expr>* residuals_out) {
  size_t null_checks = 0;
  residuals_out->clear();
  for (const Expr& conj : SplitConjuncts(sel_pred)) {
    if (!conj) {
      return false;
    }
    if (conj->Type() == TT::kUnaryExp &&
        conj->AsUnaryExpression().Op() == UO::kIsNull &&
        rd::IsCol(conj->AsUnaryExpression().Child())) {
      const Col& col = rd::ColOf(conj->AsUnaryExpression().Child());
      if (!col.schema.empty() && null_rels.contains(col.schema) &&
          (null_props.IsNotNull(col.ToString()) ||
           (null_rel_count == 1 &&
            rd::ColumnIsDeclaredNonNull(m, col.schema, col)) ||
           (rd::HasPred(oj) && cascades::ExpressionRejectsNullsOnColumn(
                                   *oj.predicate, col.ToString())))) {
        ++null_checks;
        continue;
      }
    }
    if (rd::ContainsAggregate(conj) || rd::TreeContainsWindowCall(conj) ||
        !rd::SafePlannerExpression(m, conj)) {
      return false;
    }
    const auto touched = conj->TouchedColumns();
    if (touched.empty() || !rg::all_of(touched, [&](const Col& c) {
          return !c.schema.empty() && kept_rels.contains(c.schema) &&
                 (excluded_residual_rels == nullptr ||
                  !excluded_residual_rels->contains(c.schema));
        })) {
      return false;
    }
    residuals_out->push_back(conj);
  }
  return null_checks > 0;
}

// Mirrors implementation_rules.cpp FoldAntiColsToNull: verifies that every
// reference to `null_rels` in a kProjection/kAggregation target or key can be
// folded to a typed NULL once the LEFT/RIGHT JOIN is replaced with kAntiJoin.
bool CanFoldAntiExpr(const Memo& m, const Expr& e,  // NOLINT(misc-no-recursion)
                     const StrSet& null_rels) {
  if (!e) {
    return true;
  }
  if (e->Type() == TT::kColumnValue) {
    const Col& c = rd::ColOf(e);
    if (!ColMayRefNullRels(m, c, null_rels)) {
      return true;
    }
    if (c.name == "*" || c.schema.empty()) {
      return false;
    }
    return rd::LookupMemoCol(m, c) != nullptr;
  }
  if (e->Type() == TT::kAggregateExp) {
    const auto& agg = e->AsAggregateExpression();
    if (!agg.Child() || agg.NeedsGroupContext() || agg.HasWhereFilter() ||
        !agg.InnerGroupBy().empty()) {
      return !ExprMayRefNullRels(m, e, null_rels);
    }
    return CanFoldAntiExpr(m, agg.Child(), null_rels);
  }
  if (rd::OneOf(e->Type(), TT::kWindowFunctionExp, TT::kQueryExp)) {
    return !ExprMayRefNullRels(m, e, null_rels);
  }
  return rg::all_of(ExpressionChildren(e), [&](const Expr& ch) {
    return CanFoldAntiExpr(m, ch, null_rels);
  });
}

bool AncestorsAllowAntiJoin(const Memo& m,
                            const std::vector<AntiAncestor>& ancestors,
                            const StrSet& null_rels) {
  // CollectAntiRelations only walks through kSelection into kAntiJoin.
  bool direct_for_fold = true;
  for (size_t i = ancestors.size(); i-- > 0;) {
    const LogicalNode& an = *ancestors[i].node;
    const LE& ae = an.expr;
    const LO op = ae.operation;
    if (op == LO::kSelection) {
      if (rd::HasPred(ae) && ExprMayRefNullRels(m, *ae.predicate, null_rels)) {
        return false;
      }
      continue;
    }
    if (rd::OneOf(op, LO::kProjection, LO::kAggregation)) {
      if (rd::HasPred(ae) && ExprMayRefNullRels(m, *ae.predicate, null_rels)) {
        return false;
      }
      const auto ok_expr = [&](const Expr& x) {
        if (!ExprMayRefNullRels(m, x, null_rels)) {
          return true;
        }
        return direct_for_fold && CanFoldAntiExpr(m, x, null_rels);
      };
      if (!rg::all_of(ae.target_list, ok_expr, &NE::expression) ||
          !rg::all_of(ae.grouping_sets, ok_expr) ||
          !rg::all_of(ae.partition_by, ok_expr)) {
        return false;
      }
      // This Projection/Aggregation defines the output schema for all higher
      // ancestors (folding any referenced null_rels columns to typed NULL).
      return true;
    }
    if (op == LO::kApply) {
      if (rg::any_of(ae.correlated_columns, [&](const Col& cc) {
            return ColMayRefNullRels(m, cc, null_rels);
          })) {
        return false;
      }
      if (ancestors[i].child_idx == 0 && an.kids.size() == 2 &&
          an.kids[1] != nullptr &&
          NodeMayRefNullRelsOrOpaque(m, *an.kids[1], null_rels)) {
        return false;
      }
    }
    direct_for_fold = false;
    if ((rd::HasPred(ae) && ExprMayRefNullRels(m, *ae.predicate, null_rels)) ||
        rg::any_of(ae.target_list,
                   [&](const NE& t) {
                     return ExprMayRefNullRels(m, t.expression, null_rels);
                   }) ||
        rg::any_of(ae.grouping_sets,
                   [&](const Expr& x) {
                     return ExprMayRefNullRels(m, x, null_rels);
                   }) ||
        rg::any_of(ae.partition_by, [&](const Expr& x) {
          return ExprMayRefNullRels(m, x, null_rels);
        })) {
      return false;
    }
  }
  return true;
}

size_t OuterToAntiRec(const Memo& m, PropCache& props,
                      NodePtr& node,  // NOLINT(misc-no-recursion)
                      std::vector<AntiAncestor>& ancestors) {
  if (!node || node->expr.operation == LO::kEmpty) {
    return 0;
  }
  size_t rw = 0;
  for (size_t i = 0; i < node->kids.size(); ++i) {
    ancestors.push_back(AntiAncestor{.node = node.get(), .child_idx = i});
    rw += OuterToAntiRec(m, props, node->kids[i], ancestors);
    ancestors.pop_back();
  }

  if (node->expr.operation != LO::kSelection || node->kids.size() != 1 ||
      !rd::HasPred(node->expr)) {
    return rw;
  }
  LogicalNode& child = *node->kids[0];
  const Expr sp = *node->expr.predicate;
  const bool bl = node->branch_local;

  // outer_to_anti_join: Selection(LeftJoin(l, r)) or Selection(RightJoin(l, r))
  if (child.expr.operation == LO::kOuterJoin && child.kids.size() == 2 &&
      (child.expr.join_type == 0 || child.expr.join_type == 1) &&
      rd::HasPred(child.expr) &&
      !ExpressionContainsQuery(*child.expr.predicate)) {
    const bool is_right = (child.expr.join_type == 1);
    const size_t kept_idx = is_right ? 1U : 0U;
    const size_t null_idx = 1U - kept_idx;
    const StrSet kept_rels = rd::RelSet(child.kids[kept_idx]->relations);
    const StrSet null_rels = rd::RelSet(child.kids[null_idx]->relations);
    const LP& null_props = props.Get(*child.kids[null_idx]);
    std::vector<Expr> res;
    const bool schema_ok =
        !is_right || node->expr.output_schema.ColumnCount() == 0 ||
        !SchemaMentionsRels(node->expr.output_schema, null_rels);
    if (schema_ok &&
        ClassifyOuterToAnti(m, sp, child.expr, null_props,
                            child.kids[null_idx]->relations.size(), kept_rels,
                            null_rels, nullptr, &res) &&
        AncestorsAllowAntiJoin(m, ancestors, null_rels)) {
      const TVec& at = node->expr.target_list.empty() ? child.expr.target_list
                                                      : node->expr.target_list;
      if (!TargetsTouchRels(at, null_rels)) {
        TVec st = std::move(node->expr.target_list);
        Schema ss = std::move(node->expr.output_schema);
        NodePtr oj = std::move(node->kids[0]);
        if (is_right) {
          std::swap(oj->kids[0], oj->kids[1]);
        }
        if (res.empty()) {
          oj->expr.operation = LO::kAntiJoin;
          oj->expr.join_type = 0;
          if (!st.empty()) {
            oj->expr.target_list = std::move(st);
          }
          oj->expr.output_schema = std::move(ss);
          oj->is_base_group = false;
          oj->tag_hint = "outer_to_anti_base:";
          PropagateFlags(*oj, bl, node->sample_barrier);
          node = std::move(oj);
        } else {
          oj->expr.operation = LO::kAntiJoin;
          oj->expr.join_type = 0;
          oj->expr.output_schema = Schema{};
          oj->is_base_group = false;
          oj->tag_hint = "outer_to_anti_base:";
          node = MakeSelNode(std::move(oj), rd::Canon(res), "outer_to_anti_sel",
                             bl, std::move(st), std::move(ss));
        }
        props.Invalidate();
        return rw + 1;
      }
    }
  }

  // outer_to_anti_join_through_inner_join: Selection(Join(LeftJoin(a, b), c))
  if (child.expr.operation == LO::kJoin && child.expr.join_type == 0 &&
      child.kids.size() == 2 &&
      !(node->expr.output_schema.ColumnCount() > 0 &&
        node->expr.target_list.empty())) {
    const auto safe_scalar = [&](const Expr& x) {
      return x && !rd::ContainsAggregate(x) && !rd::TreeContainsWindowCall(x) &&
             rd::SafePlannerExpression(m, x);
    };
    for (int side : {0, 1}) {
      LogicalNode& oj_ref = *child.kids[static_cast<size_t>(side)];
      LogicalNode& c_ref = *child.kids[static_cast<size_t>(1 - side)];
      if (oj_ref.expr.operation != LO::kOuterJoin || oj_ref.kids.size() != 2 ||
          oj_ref.expr.join_type != 0 || !rd::HasPred(oj_ref.expr) ||
          ExpressionContainsQuery(*oj_ref.expr.predicate)) {
        continue;
      }
      const StrVec ac_rels =
          rd::UnionRels(oj_ref.kids[0]->relations, c_ref.relations);
      const StrSet acr = rd::RelSet(ac_rels);
      const StrSet br = rd::RelSet(oj_ref.kids[1]->relations);
      const auto in_ac = [&](const Col& c) {
        return !c.schema.empty() && acr.contains(c.schema) &&
               !br.contains(c.schema);
      };
      if (rd::HasPred(child.expr) &&
          (!safe_scalar(*child.expr.predicate) ||
           !rg::all_of((*child.expr.predicate)->TouchedColumns(), in_ac))) {
        continue;
      }
      if (TargetsTouchRels(node->expr.target_list, br) ||
          !AncestorsAllowAntiJoin(m, ancestors, br)) {
        continue;
      }
      const LP& bprops = props.Get(*oj_ref.kids[1]);
      std::vector<Expr> res;
      if (!ClassifyOuterToAnti(m, sp, oj_ref.expr, bprops,
                               oj_ref.kids[1]->relations.size(), acr, br, &br,
                               &res)) {
        continue;
      }
      TVec st = std::move(node->expr.target_list);
      Schema ss = std::move(node->expr.output_schema);
      const StrVec all_rels = node->relations;
      NodePtr jnode = std::move(node->kids[0]);
      NodePtr oj_node = std::move(jnode->kids[static_cast<size_t>(side)]);
      NodePtr c_node = std::move(jnode->kids[static_cast<size_t>(1 - side)]);
      NodePtr a_node = std::move(oj_node->kids[0]);
      NodePtr b_node = std::move(oj_node->kids[1]);
      const bool jbl = bl || jnode->branch_local || oj_node->branch_local;
      NodePtr ac = MakeLogicalNode(
          rd::MakeLE(rd::HasPred(jnode->expr) ? LO::kJoin : LO::kCrossJoin, {},
                     jnode->expr.predicate),
          PairKids(std::move(a_node), std::move(c_node)), ac_rels,
          "anti_thru_inner_ac:");
      ac->branch_local = jbl;
      if (res.empty()) {
        NodePtr anti = MakeLogicalNode(
            rd::MakeLE(LO::kAntiJoin, {}, oj_node->expr.predicate,
                       std::move(st), std::move(ss)),
            PairKids(std::move(ac), std::move(b_node)), all_rels,
            "outer_to_anti_base_thru:");
        anti->branch_local = jbl;
        node = std::move(anti);
      } else {
        NodePtr anti = MakeLogicalNode(
            rd::MakeLE(LO::kAntiJoin, {}, oj_node->expr.predicate),
            PairKids(std::move(ac), std::move(b_node)), all_rels,
            "outer_to_anti_base_thru:");
        anti->branch_local = jbl;
        node = MakeSelNode(std::move(anti), rd::Canon(res),
                           "outer_to_anti_thru_sel", jbl, std::move(st),
                           std::move(ss));
      }
      props.Invalidate();
      return rw + 1;
    }
  }
  return rw;
}

// ============================================================================
// Pass 5: push_filter_through_ops (9 rules)
// ============================================================================

bool ExprHasNonBinaryCollation(const Memo& m, const StrVec& rels,
                               const Expr& x) {
  if (!x) {
    return false;
  }
  std::vector<Expr> stack{x};
  while (!stack.empty()) {
    Expr cur = std::move(stack.back());
    stack.pop_back();
    if (!cur) {
      continue;
    }
    if (CollationOfExpression(cur) != Collation::kNone ||
        HasExplicitCollation(cur.get())) {
      return true;
    }
    if (cur->Type() == TT::kConstantValue &&
        rd::ValOf(cur).Collation() != static_cast<uint8_t>(Collation::kNone)) {
      return true;
    }
    if (cur->Type() == TT::kFunctionCallExp &&
        AsciiToLower(cur->AsFunctionCallExpression().FuncName()) == "collate") {
      return true;
    }
    for (const Expr& ch : ExpressionChildren(cur)) {
      stack.push_back(ch);
    }
  }
  return rg::any_of(x->TouchedColumns(), [&](const Col& col) {
    return !col.schema.empty()
               ? rd::ColumnHasNonBinaryCollation(m, col)
               : rg::any_of(rels, [&](const Str& r) {
                   return rd::ColumnHasNonBinaryCollation(m, Col(r, col.name));
                 });
  });
}

// Collects the output ColumnNames produced by `prod` (qualified as they appear
// in `prod`'s output schema) so a predicate written against a kCteConsumer
// alias can be translated to a kSelection immediately above `prod`.
bool ResolveCteProducerOutputCols(  // NOLINT(misc-no-recursion)
    const Memo& m, const LogicalNode& prod, std::vector<Col>* out,
    size_t depth) {
  if (depth > 64) {
    return false;
  }
  const LO op = prod.expr.operation;
  if (op == LO::kProjection) {
    if (prod.expr.target_list.empty()) {
      return false;
    }
    for (const NE& t : prod.expr.target_list) {
      if (!t.name.empty()) {
        out->emplace_back("", t.name);
      } else if (rd::IsCol(t.expression)) {
        out->push_back(rd::ColOf(t.expression));
      } else {
        return false;
      }
    }
    return true;
  }
  if (op == LO::kAggregation) {
    StrSet seen;
    for (const NE& t : prod.expr.target_list) {
      Col c;
      if (!t.name.empty()) {
        c = Col("", t.name);
      } else if (rd::IsCol(t.expression)) {
        c = rd::ColOf(t.expression);
      } else {
        continue;
      }
      if (seen.insert(AsciiToLower(c.name)).second) {
        out->push_back(std::move(c));
      }
    }
    for (const Expr& g : prod.expr.grouping_sets) {
      if (rd::IsCol(g)) {
        const Col& gc = rd::ColOf(g);
        if (seen.insert(AsciiToLower(gc.name)).second) {
          out->push_back(gc);
        }
      }
    }
    return !out->empty();
  }
  if (rd::OneOf(op, LO::kSelection, LO::kSort, LO::kTopN, LO::kLimit,
                LO::kDistinct, LO::kSample, LO::kCteProducer) &&
      prod.kids.size() == 1 && prod.kids[0] != nullptr) {
    return ResolveCteProducerOutputCols(m, *prod.kids[0], out, depth + 1);
  }
  if (prod.expr.output_schema.ColumnCount() > 0) {
    for (size_t i = 0; i < prod.expr.output_schema.ColumnCount(); ++i) {
      out->push_back(prod.expr.output_schema.GetColumn(i).Name());
    }
    return true;
  }
  if (op == LO::kScan && prod.relations.size() == 1) {
    const Str& rel = prod.relations[0];
    const Schema* sc = FindSchemaByKeyOrName(m, rel);
    if (sc == nullptr || sc->ColumnCount() == 0) {
      return false;
    }
    for (size_t i = 0; i < sc->ColumnCount(); ++i) {
      out->emplace_back(rel, sc->GetColumn(i).Name().name);
    }
    return true;
  }
  if (op == LO::kCteConsumer && prod.relations.size() == 1) {
    const Str& rel = prod.relations[0];
    if (const auto* meta = m.Ctes().Find(prod.expr.cte_id);
        meta != nullptr && meta->output_schema.ColumnCount() > 0) {
      for (size_t i = 0; i < meta->output_schema.ColumnCount(); ++i) {
        out->emplace_back(rel, meta->output_schema.GetColumn(i).Name().name);
      }
      return true;
    }
    if (const Schema* sc = FindSchemaByKeyOrName(m, rel);
        sc != nullptr && sc->ColumnCount() > 0) {
      for (size_t i = 0; i < sc->ColumnCount(); ++i) {
        out->emplace_back(rel, sc->GetColumn(i).Name().name);
      }
      return true;
    }
    if (prod.kids.size() == 1 && prod.kids[0] != nullptr) {
      std::vector<Col> inner;
      if (!ResolveCteProducerOutputCols(m, *prod.kids[0], &inner, depth + 1)) {
        return false;
      }
      for (const Col& ic : inner) {
        out->emplace_back(rel, ic.name);
      }
      return true;
    }
    return false;
  }
  if (op == LO::kCteAnchor && prod.kids.size() == 2 &&
      prod.kids[1] != nullptr) {
    return ResolveCteProducerOutputCols(m, *prod.kids[1], out, depth + 1);
  }
  if (rd::OneOf(op, LO::kSemiJoin, LO::kAntiJoin) && prod.kids.size() == 2 &&
      prod.kids[0] != nullptr) {
    return ResolveCteProducerOutputCols(m, *prod.kids[0], out, depth + 1);
  }
  if (rd::OneOf(op, LO::kJoin, LO::kOuterJoin, LO::kCrossJoin) &&
      prod.kids.size() == 2 && prod.kids[0] != nullptr &&
      prod.kids[1] != nullptr) {
    return ResolveCteProducerOutputCols(m, *prod.kids[0], out, depth + 1) &&
           ResolveCteProducerOutputCols(m, *prod.kids[1], out, depth + 1);
  }
  if (rd::IsSetOp(op) && !prod.kids.empty() && prod.kids[0] != nullptr) {
    return ResolveCteProducerOutputCols(m, *prod.kids[0], out, depth + 1);
  }
  return false;
}

Expr TranslateConsumerExprToProducer(const Memo& m, const Expr& expr,
                                     const Str& cons_alias,
                                     const LogicalNode& prod_body) {
  if (!expr || cons_alias.empty() || ExpressionContainsQuery(expr)) {
    return nullptr;
  }
  std::vector<Col> prod_cols;
  if (!ResolveCteProducerOutputCols(m, prod_body, &prod_cols) ||
      prod_cols.empty()) {
    return nullptr;
  }
  bool ok = true;
  auto rw = [&](auto&& self, const Expr& cur) -> Expr {
    if (!cur || !ok) {
      return cur;
    }
    if (cur->Type() == TT::kColumnValue) {
      const Col& c = rd::ColOf(cur);
      if (c.name == "*" ||
          (!c.schema.empty() && !IdentifierEquals(c.schema, cons_alias))) {
        ok = false;
        return cur;
      }
      const Col* match = nullptr;
      for (const Col& pc : prod_cols) {
        if (IdentifierEquals(pc.name, c.name)) {
          if (match != nullptr) {
            ok = false;
            return cur;
          }
          match = &pc;
        }
      }
      if (match == nullptr) {
        ok = false;
        return cur;
      }
      return ColumnValueExp(*match);
    }
    auto kids = ExpressionChildren(cur);
    if (kids.empty()) {
      return cur;
    }
    bool changed = false;
    for (Expr& k : kids) {
      Expr nk = self(self, k);
      if (!ok) {
        return cur;
      }
      if (nk != k) {
        k = std::move(nk);
        changed = true;
      }
    }
    return changed ? WithExpressionChildren(cur, std::move(kids)) : cur;
  };
  Expr translated = rw(rw, expr);
  return ok ? translated : nullptr;
}

// Folds pure, column-free, parameter-free scalar subexpressions on the sides
// of a comparison (e.g. `DATE '2000-08-26' + INTERVAL 30 day` or `1999 + 1` in
// OptimizeLogical) when TryEvaluate succeeds without error so
// SafePlannerExpression and scan-range extraction see a plain constant.
Expr FoldPureConstCmpOperands(const Expr& expr) {  // NOLINT(misc-no-recursion)
  if (!expr) {
    return expr;
  }
  if (expr->Type() != TT::kBinaryExp) {
    return expr;
  }
  const auto& bin = expr->AsBinaryExpression();
  const BO op = bin.Op();
  if (op == BO::kAnd) {
    const Expr nl = FoldPureConstCmpOperands(bin.Left());
    const Expr nr = FoldPureConstCmpOperands(bin.Right());
    return (nl.get() == bin.Left().get() && nr.get() == bin.Right().get())
               ? expr
               : BinaryExpressionExp(nl, op, nr);
  }
  if (!rd::OneOf(op, BO::kEquals, BO::kNotEquals, BO::kLessThan,
                 BO::kLessThanEquals, BO::kGreaterThan, BO::kGreaterThanEquals,
                 BO::kIsDistinctFrom, BO::kIsNotDistinctFrom)) {
    return expr;
  }
  auto fold_side = [](const Expr& side) -> Expr {
    if (!side || side->Type() == TT::kConstantValue ||
        side->Type() == TT::kColumnValue ||
        !rd::OneOf(side->Type(), TT::kBinaryExp, TT::kCastExp, TT::kUnaryExp)) {
      return side;
    }
    if (!side->TouchedColumns().empty() || ContainsParameterSlot(side)) {
      return side;
    }
    const EffectSummary eff = SummarizeEffects(side);
    if (eff.volatility != Volatility::kImmutable || eff.has_query ||
        eff.has_aggregate || eff.has_window || eff.has_lambda ||
        eff.has_param_slot) {
      return side;
    }
    const StatusOr<Value> ev = side->TryEvaluate(Row{}, Schema{});
    if (!ev.HasValue()) {
      return side;
    }
    const Value& v = ev.Value();
    if (!v.IsNull() && !rd::OneOf(v.type, VT::kInt64, VT::kDouble, VT::kNumeric,
                                  VT::kDate, VT::kTimestamp, VT::kDatetime,
                                  VT::kTime, VT::kVarChar, VT::kBytes)) {
      return side;
    }
    return ConstantValueExp(v);
  };
  const Expr nl = fold_side(bin.Left());
  const Expr nr = fold_side(bin.Right());
  return (nl.get() == bin.Left().get() && nr.get() == bin.Right().get())
             ? expr
             : BinaryExpressionExp(nl, op, nr);
}

// True when `pred` provably keeps no row of `input`. Conjuncts that may raise
// prove nothing, but neither do they hide a contradiction among the others.
// Runtime parameter slots may bind to NULL or contradict another predicate, so
// they are treated conservatively when the input may raise.
bool RejectsEveryRow(const Memo& m, const LogicalNode& input, const Expr& pred,
                     CteBodyMap* cte_bodies) {
  if (ContainsParameterSlot(pred)) {
    return true;
  }
  std::vector<Expr> held;
  PulledColMetas metas;
  bool saw_param_slot = false;
  CollectPulledUpPredicates(m, input, &held, 0, &metas, &saw_param_slot,
                            cte_bodies);
  if (saw_param_slot) {
    return true;
  }
  held.push_back(pred);
  std::vector<Expr> safe;
  std::vector<Column> cols;
  StrSet seen_cols;
  StrSet ids;
  const auto meta_of = [&](const Col& col) -> const Column* {
    const auto it = rg::find(
        cols, col, [](const Column& c) -> const Col& { return c.Name(); });
    return it != cols.end() ? &*it : nullptr;
  };
  for (const Expr& h : held) {
    for (const Expr& raw : SplitConjuncts(h)) {
      if (!raw) {
        continue;
      }
      // One spelling per column, so `g = 1` and `t.g = 2` can meet.
      const Expr q = QualifyConjunct(m, input.relations, raw);
      const Expr c = q ? q : raw;
      for (const Col& col : c->TouchedColumns()) {
        if (col.name == "*" || !seen_cols.insert(col.ToString()).second) {
          continue;
        }
        if (const Column* meta = ResolvePulledColMeta(m, metas, col)) {
          Column typed = *meta;
          typed.Name() = col;
          cols.push_back(std::move(typed));
        } else if (const VT type =
                       ProveExprDomain(m, input, ColumnValueExp(col)).type;
                   type != VT::kNull) {
          cols.emplace_back(col, type);
        }
      }
      const EffectSummary eff = SummarizeEffects(c, meta_of);
      if (!eff.IsPure() || eff.has_param_slot ||
          (eff.may_throw && SummarizeEffects(c).may_throw)) {
        continue;
      }
      if (EvalConstPred(c) == ConstTruth::kFalseOrNull) {
        return true;
      }
      ids.insert(rd::ExpressionIdentity(c));
      safe.push_back(c);
    }
  }
  // `p AND NOT p` is never TRUE, whatever `p` is.
  if (rg::any_of(safe, [&](const Expr& c) {
        return c->Type() == TT::kUnaryExp &&
               c->AsUnaryExpression().Op() == UO::kNot &&
               ids.contains(
                   rd::ExpressionIdentity(c->AsUnaryExpression().Child()));
      })) {
    return true;
  }
  // `x = v` and `x IS NULL` decide every conjunct that reads only x. Likewise
  // when `x < w` fails at v, no x > v passes it.
  struct Bound {
    Col col;
    BO op;
    Value value;
  };
  const auto bound_of = [&](const Expr& c) -> std::optional<Bound> {
    if (c->Type() == TT::kUnaryExp) {
      const auto& un = c->AsUnaryExpression();
      return un.Op() == UO::kIsNull && rd::IsCol(un.Child())
                 ? std::optional(Bound{.col = rd::ColOf(un.Child()),
                                       .op = BO::kEquals,
                                       .value = Value()})
                 : std::nullopt;
    }
    if (c->Type() != TT::kBinaryExp ||
        ExprHasNonBinaryCollation(m, input.relations, c)) {
      return std::nullopt;
    }
    const auto& cmp = c->AsBinaryExpression();
    const bool flip = rd::IsConst(cmp.Left());
    const Expr& key = flip ? cmp.Right() : cmp.Left();
    const Expr& value = flip ? cmp.Left() : cmp.Right();
    const BO op = flip ? FlipComparison(cmp.Op()) : cmp.Op();
    return rd::IsCol(key) && rd::IsConst(value) &&
                   rd::OneOf(op, BO::kEquals, BO::kLessThan,
                             BO::kLessThanEquals, BO::kGreaterThan,
                             BO::kGreaterThanEquals)
               ? std::optional(Bound{.col = rd::ColOf(key),
                                     .op = op,
                                     .value = rd::ValOf(value)})
               : std::nullopt;
  };
  const auto is_upper = [](BO op) {
    return rd::OneOf(op, BO::kLessThan, BO::kLessThanEquals);
  };
  for (const Expr& c : safe) {
    const auto at = bound_of(c);
    const Column* meta = at ? meta_of(at->col) : nullptr;
    if (meta == nullptr) {
      continue;
    }
    const Schema one("", {*meta});
    const Row row({at->value});
    for (const Expr& other : safe) {
      const auto touched = other->TouchedColumns();
      if (touched.size() != 1 || *touched.begin() != at->col) {
        continue;
      }
      if (at->op != BO::kEquals) {
        const auto opposite = bound_of(other);
        if (!opposite || opposite->op == BO::kEquals ||
            is_upper(opposite->op) == is_upper(at->op)) {
          continue;
        }
      }
      const StatusOr<Value> v = other->TryEvaluate(row, one);
      if (v.HasValue() && (v.Value().IsNull() || !v.Value().Truthy())) {
        return true;
      }
    }
  }
  if (safe.empty()) {
    return false;
  }
  const Schema schema("", std::move(cols));
  ExpressionRewriter rewriter(Stage1bPredRules());
  rewriter.set_schema(&schema, !Stage1bSubtreeHasNullableSource(&input));
  const auto folded =
      rewriter.TryRewrite(rd::CanonicalizeConjuncts(
                              FoldPureConstCmpOperands(CombineConjuncts(safe))),
                          RewriteContext::kPredicate);
  return folded.HasValue() && folded.Value() &&
         EvalConstPred(folded.Value()) == ConstTruth::kFalseOrNull;
}

bool TryPushFilterOnce(const Memo& m, NodePtr& node,
                       CteBodyMap* cte_bodies = nullptr) {
  if (!node) {
    return false;
  }
  // Push safe RHS-only ON conjuncts from LEFT JOIN, SEMI JOIN, and standard
  // ANTI JOIN (never NullAwareAnti) into the right child.
  if (node->kids.size() == 2 && rd::HasPred(node->expr) &&
      !node->sample_barrier &&
      !(node->expr.demand_guard && *node->expr.demand_guard) &&
      ((node->expr.operation == LO::kOuterJoin && node->expr.join_type == 0) ||
       node->expr.operation == LO::kSemiJoin ||
       (node->expr.operation == LO::kAntiJoin && node->expr.join_type == 0))) {
    const Expr folded_on = FoldPureConstCmpOperands(*node->expr.predicate);
    if (folded_on.get() != node->expr.predicate->get()) {
      node->expr.predicate = folded_on;
    }
    const Expr& on_pred = *node->expr.predicate;
    if (rd::SafePlannerPushdownExpression(m, on_pred)) {
      const StrSet lset = rd::RelSet(node->kids[0]->relations);
      const StrSet rset = rd::RelSet(node->kids[1]->relations);
      const bool disjoint =
          !lset.empty() && !rset.empty() &&
          rg::none_of(lset, [&](const Str& r) { return rset.contains(r); });
      if (disjoint) {
        std::vector<Expr> rpush, rem;
        for (const Expr& raw : SplitConjuncts(on_pred)) {
          if (!raw) {
            continue;
          }
          const Expr q = QualifyConjunct(m, node->relations, raw);
          const Expr cand = q ? q : raw;
          if (!cand->TouchedColumns().empty() && ReferencesOnly(cand, rset) &&
              rd::SafePlannerPushdownExpression(m, cand)) {
            rpush.push_back(cand);
          } else {
            rem.push_back(raw);
          }
        }
        if (!rpush.empty()) {
          node->kids[1] =
              MakeSelNode(std::move(node->kids[1]), CombineConjuncts(rpush),
                          "join-on-rhs:", node->branch_local);
          node->expr.predicate = rem.empty() ? ConstantValueExp(Value(true))
                                             : CombineConjuncts(rem);
          node->is_base_group = false;
          node->tag_hint = "join-on-rhs-pushed:";
          return true;
        }
      }
    }
  }
  if (node->expr.operation != LO::kSelection || node->kids.size() != 1 ||
      !rd::HasPred(node->expr)) {
    return false;
  }
  const Expr folded_pred = FoldPureConstCmpOperands(*node->expr.predicate);
  if (folded_pred.get() != node->expr.predicate->get()) {
    node->expr.predicate = folded_pred;
  }
  const Expr pred = *node->expr.predicate;
  const bool bl = node->branch_local;
  LogicalNode& child = *node->kids[0];
  const LO cop = child.expr.operation;
  // Below `child`, a filter that keeps no row would hide the child's errors.
  std::optional<bool> child_safe;
  const auto hides_error = [&](const LogicalNode& input, const Expr& filter) {
    if (!child_safe) {
      child_safe = SubtreeSafeToDrop(m, child);
    }
    return !*child_safe && RejectsEveryRow(m, input, filter, cte_bodies);
  };
  if (hides_error(child, pred)) {
    return false;
  }

  // push_selection_through_projection
  if (cop == LO::kProjection && child.kids.size() == 1) {
    if (!rg::all_of(child.expr.target_list, [&](const NE& ne) {
          return ne.expression && (rd::IsCol(ne.expression) ||
                                   rd::SafePlannerExpression(m, ne.expression));
        })) {
      return false;
    }
    auto rw = rd::RewriteThroughOutputs(pred, child.expr.target_list);
    if (!rw || !*rw || !rd::SafePlannerPushdownExpression(m, *rw)) {
      return false;
    }
    StrSet anti_rels;
    CollectDirectAntiRightRels(*child.kids[0], &anti_rels);
    if (ExprTouchesRels(*rw, anti_rels)) {
      return false;
    }
    NodePtr proj = std::move(node->kids[0]);
    proj->kids[0] = MakeSelNode(std::move(proj->kids[0]), std::move(*rw),
                                "sel-below-proj:", bl);
    proj->is_base_group = false;
    PropagateFlags(*proj, bl, node->sample_barrier);
    node = std::move(proj);
    return true;
  }

  // Unified push_selection_through_aggregation +
  // push_extended_selection_through_aggregation
  if (cop == LO::kAggregation && child.kids.size() == 1 &&
      !child.expr.grouping_sets.empty()) {
    const LE& agg = child.expr;
    const auto gcols = ExtractCols(agg.grouping_sets);
    if (gcols.empty()) {
      return false;
    }
    const auto col_matches = [](const Col& a, const Col& b) {
      return a.name == b.name &&
             (a.schema.empty() || b.schema.empty() || a.schema == b.schema);
    };
    TVec grouping;
    for (const NE& out : agg.target_list) {
      if (!out.expression || rd::ContainsAggregate(out.expression)) {
        continue;
      }
      const auto tc = out.expression->TouchedColumns();
      if (!tc.empty() && rg::all_of(tc, [&](const Col& c) {
            return HasColRef(gcols, c) || rg::any_of(gcols, [&](const Col& k) {
                     return col_matches(k, c);
                   });
          })) {
        grouping.push_back(out);
      }
    }
    ReserveGeometric(grouping, gcols.size() * 2);
    for (const Expr& k : agg.grouping_sets) {
      if (!rd::IsCol(k)) {
        continue;
      }
      const Col& kc = rd::ColOf(k);
      if (rg::none_of(grouping, [&](const NE& o) {
            return rd::OutputMatchesColumn(o, kc);
          })) {
        grouping.emplace_back(kc.ToString(), k);
      }
      if (!kc.schema.empty() &&
          rg::count_if(
              gcols, [&](const Col& gc) { return gc.name == kc.name; }) == 1 &&
          rg::none_of(agg.target_list,
                      [&](const NE& o) { return o.name == kc.name; }) &&
          rg::none_of(grouping, [&](const NE& o) {
            return rd::OutputMatchesColumn(o, Col("", kc.name));
          })) {
        grouping.emplace_back(kc.name, k);
      }
    }
    const auto map_col = [&](const Col& col) -> OptExpr {
      const auto it = rg::find_if(grouping, [&](const NE& o) {
        return rd::OutputMatchesColumn(o, col);
      });
      if (it != grouping.end()) {
        return it->expression;
      }
      if (!col.schema.empty()) {
        return std::nullopt;
      }
      // Do not shadow an aggregate output alias with a same-named group key.
      if (rg::any_of(agg.target_list, [&](const NE& o) {
            return !o.name.empty() && o.name == col.name &&
                   rd::ContainsAggregate(o.expression);
          })) {
        return std::nullopt;
      }
      OptExpr uniq;
      for (const NE& o : grouping) {
        if ((!o.name.empty() && o.name == col.name) ||
            (rd::IsCol(o.expression) &&
             rd::ColOf(o.expression).name == col.name)) {
          if (uniq && (*uniq)->ToString() != o.expression->ToString()) {
            return std::nullopt;
          }
          uniq = o.expression;
        }
      }
      return uniq;
    };
    StrSet anti_rels;
    CollectDirectAntiRightRels(*child.kids[0], &anti_rels);
    const StrVec& arels = child.kids[0]->relations;
    std::vector<Expr> pushed, residual;
    for (const Expr& c : SplitConjuncts(pred)) {
      OptExpr rw;
      if (c && IsPureScalarExpression(c)) {
        rw = rd::RewriteThroughOutputs(c, grouping);
        if (!rw) {
          rw = RewriteColumnsWithMap(c, map_col);
        }
      }
      if (rw && *rw && !rd::ContainsAggregate(*rw) &&
          !ExprTouchesRels(*rw, anti_rels) &&
          !ExprHasNonBinaryCollation(m, arels, *rw) &&
          rd::SafePlannerPushdownExpression(m, *rw)) {
        pushed.push_back(std::move(*rw));
      } else {
        residual.push_back(c);
      }
    }
    if (pushed.empty()) {
      return false;
    }
    // Aliases of one key only contradict each other once rewritten to it.
    const Expr below = CombineConjuncts(pushed);
    if (hides_error(*child.kids[0], below)) {
      return false;
    }
    child.kids[0] =
        MakeSelNode(std::move(child.kids[0]), below, "sel-below-agg:", bl);
    child.is_base_group = false;
    if (residual.empty()) {
      const bool sb = node->sample_barrier;
      node = std::move(node->kids[0]);
      PropagateFlags(*node, bl, sb);
    } else {
      child.tag_hint = "agg-after-sel-push:";
      node->expr.predicate = CombineConjuncts(residual);
      node->is_base_group = false;
    }
    return true;
  }

  // push_selection_through_window
  if (cop == LO::kWindow && child.kids.size() == 1 &&
      !platform::EnvTruthy("TINYLAMB_DISABLE_QUALIFY_PUSHDOWN")) {
    const LE& win = child.expr;
    const StrVec& wrels = child.kids[0]->relations;
    const auto win_col_eq = [&](const Col& x, const Col& y) {
      return SameColRef(x, y) ||
             (wrels.size() == 1 && (x.schema.empty() || y.schema.empty()) &&
              (x.schema.empty() || IdentifierEquals(x.schema, wrels[0])) &&
              (y.schema.empty() || IdentifierEquals(y.schema, wrels[0])) &&
              IdentifierEquals(x.name, y.name));
    };
    const auto has_win_col = [&](const std::vector<Col>& cols, const Col& tgt) {
      return rg::any_of(cols, [&](const Col& c) { return win_col_eq(tgt, c); });
    };
    bool seeded = !win.partition_by.empty();
    auto pcols = seeded ? ExtractCols(win.partition_by) : std::vector<Col>{};
    auto intersect = [&](auto& self,
                         const Expr& x) -> void {  // NOLINT(misc-no-recursion)
      if (!x) {
        return;
      }
      if (x->Type() == TT::kWindowFunctionExp) {
        const auto cc =
            ExtractCols(x->AsWindowFunctionCallExpression().partition_by);
        if (!seeded) {
          pcols = cc;
          seeded = true;
        } else {
          std::erase_if(pcols,
                        [&](const Col& c) { return !has_win_col(cc, c); });
        }
        return;
      }
      for (const Expr& ch : ExpressionChildren(x)) {
        self(self, ch);
      }
    };
    StrSet outs;
    if (!rg::all_of(win.target_list,
                    [&](const NE& t) {
                      if (!t.expression) {
                        return false;
                      }
                      intersect(intersect, t.expression);
                      outs.insert(AsciiToLower(t.name));
                      return true;
                    }) ||
        !seeded || pcols.empty()) {
      return false;
    }
    std::vector<Expr> push, rem;
    for (const Expr& c : SplitConjuncts(pred)) {
      if (!c) {
        continue;
      }
      const auto tc = c->TouchedColumns();
      const bool ok = rd::SafePlannerPushdownExpression(m, c) &&
                      !ExprHasNonBinaryCollation(m, wrels, c) && !tc.empty() &&
                      rg::all_of(tc, [&](const Col& col) {
                        return !outs.contains(AsciiToLower(col.name)) &&
                               has_win_col(pcols, col);
                      });
      (ok ? push : rem).push_back(c);
    }
    if (push.empty()) {
      return false;
    }
    const Expr below = CombineConjuncts(push);
    if (hides_error(*child.kids[0], below)) {
      return false;
    }
    child.kids[0] =
        MakeSelNode(std::move(child.kids[0]), below, "win_part_push:", bl);
    child.is_base_group = false;
    if (rem.empty()) {
      const bool sb = node->sample_barrier;
      node = std::move(node->kids[0]);
      PropagateFlags(*node, bl, sb);
    } else {
      child.tag_hint = "win_pushed:";
      node->expr.predicate = CombineConjuncts(rem);
      node->is_base_group = false;
    }
    return true;
  }

  // push_filter_through_distinct
  if (cop == LO::kDistinct && child.kids.size() == 1) {
    bool safe = rd::SafePlannerPushdownExpression(m, pred);
    if (!safe && child.kids[0] != nullptr &&
        child.kids[0]->expr.operation == LO::kProjection &&
        !child.kids[0]->expr.target_list.empty()) {
      if (auto rw =
              rd::RewriteThroughOutputs(pred, child.kids[0]->expr.target_list);
          rw && *rw && rd::SafePlannerPushdownExpression(m, *rw)) {
        safe = true;
      }
    }
    if (!safe) {
      return false;
    }
    NodePtr dist = std::move(node->kids[0]);
    dist->kids[0] = MakeSelNode(std::move(dist->kids[0]), pred,
                                "filter-before-distinct:", bl);
    dist->is_base_group = false;
    PropagateFlags(*dist, bl, node->sample_barrier);
    node = std::move(dist);
    return true;
  }

  // push_filter_through_sort
  if (cop == LO::kSort && child.kids.size() == 1) {
    if (hides_error(*child.kids[0], pred)) {
      return false;
    }
    NodePtr srt = std::move(node->kids[0]);
    srt->kids[0] =
        MakeSelNode(std::move(srt->kids[0]), pred, "filter-before-sort:", bl);
    srt->is_base_group = false;
    PropagateFlags(*srt, bl, node->sample_barrier);
    node = std::move(srt);
    return true;
  }

  // push_filter_past_setop
  if (rd::IsSetOp(cop) && !child.kids.empty()) {
    if (!IsPureScalarExpression(pred)) {
      return false;
    }
    const auto names =
        NodeUnionOutputNames(m, child, /*allow_schema_name_fallback=*/true);
    const bool pos = names && rg::all_of(child.kids, [&](const NodePtr& k) {
                       const auto bo = NodeOutputColumns(
                           m, *k, /*allow_schema_name_fallback=*/true);
                       return bo && bo->size() == names->size();
                     });
    const auto resolves = [&](const LogicalNode& br, const Col& col) {
      const auto has_col = [&](const Str& rel) {
        const Schema* s = FindSchemaByKeyOrName(m, rel);
        return s != nullptr && s->Offset(Col("", col.name)) >= 0;
      };
      return !col.schema.empty()
                 ? (rd::Has(br.relations, col.schema) && has_col(col.schema))
                 : (!m.GetTableSchemas().empty() &&
                    rg::count_if(br.relations, has_col) == 1);
    };
    const auto touched = pred->TouchedColumns();
    std::vector<Expr> bpreds;
    bpreds.reserve(child.kids.size());
    for (const NodePtr& k : child.kids) {
      if (pos && names.has_value()) {
        const auto bo =
            NodeOutputColumns(m, *k, /*allow_schema_name_fallback=*/true);
        auto rm = bo ? rd::RemapUnionExprToBranch(pred, *names, *bo, false)
                     : std::nullopt;
        bool safe = false;
        if (rm) {
          if (k->expr.operation == LO::kProjection &&
              !k->expr.target_list.empty()) {
            const auto rw = rd::RewriteThroughOutputs(*rm, k->expr.target_list);
            safe = rw.has_value() && *rw && rd::SafePlannerExpression(m, *rw);
          } else {
            safe = rd::SafePlannerExpression(m, *rm);
          }
        }
        if (!safe) {
          return false;
        }
        bpreds.push_back(std::move(*rm));
      } else {
        if (!rd::SafePlannerExpression(m, pred) ||
            !rg::all_of(touched,
                        [&](const Col& x) { return resolves(*k, x); })) {
          return false;
        }
        bpreds.push_back(pred);
      }
    }
    NodePtr setop = std::move(node->kids[0]);
    for (size_t i = 0; i < setop->kids.size(); ++i) {
      setop->kids[i] =
          MakeSelNode(std::move(setop->kids[i]), std::move(bpreds[i]),
                      "setop-filter:", /*branch_local=*/true);
    }
    setop->is_base_group = false;
    PropagateFlags(*setop, bl, node->sample_barrier);
    node = std::move(setop);
    return true;
  }

  // push_filter_through_inner_join: when PushFilterToScanRec cannot flatten an
  // inner kJoin because a descendant blocks scan pushdown (e.g., kOuterJoin in
  // TPC-DS q49/q80), push safe single-side conjuncts below the join so they
  // reach base scans and let OuterJoinReduceRec demote outer joins on
  // null-rejecting predicates.
  if (cop == LO::kJoin && child.expr.join_type == 0 && child.kids.size() == 2 &&
      !child.sample_barrier && SubtreeBlocksScanPush(child) &&
      node->expr.target_list.empty() &&
      node->expr.output_schema.ColumnCount() == 0 &&
      (!child.expr.demand_guard || !*child.expr.demand_guard)) {
    if (!rd::SafePlannerPushdownExpression(m, pred) ||
        (rd::HasPred(child.expr) &&
         !rd::SafePlannerPushdownExpression(m, *child.expr.predicate))) {
      return false;
    }
    const StrSet lset = rd::RelSet(child.kids[0]->relations);
    const StrSet rset = rd::RelSet(child.kids[1]->relations);
    const bool disjoint =
        !lset.empty() && !rset.empty() &&
        rg::none_of(lset, [&](const Str& r) { return rset.contains(r); });
    if (!disjoint) {
      return false;
    }
    std::vector<Expr> lpush, rpush, jpred, rem;
    for (const Expr& raw : SplitConjuncts(pred)) {
      if (!raw) {
        continue;
      }
      const Expr c = QualifyConjunct(m, child.relations, raw);
      if (!c) {
        rem.push_back(raw);
        continue;
      }
      ClassifyInnerJoinConjuncts(c, lset, rset, &lpush, &rpush, &jpred, &rem);
    }
    if (lpush.empty() && rpush.empty() && jpred.empty()) {
      return false;
    }
    if (!lpush.empty()) {
      child.kids[0] =
          MakeSelNode(std::move(child.kids[0]), CombineConjuncts(lpush),
                      "inner-join-filter:", bl);
    }
    if (!rpush.empty()) {
      child.kids[1] =
          MakeSelNode(std::move(child.kids[1]), CombineConjuncts(rpush),
                      "inner-join-filter:", bl);
    }
    if (!jpred.empty()) {
      if (rd::HasPred(child.expr)) {
        jpred.insert(jpred.begin(), *child.expr.predicate);
      }
      child.expr.predicate = CombineConjuncts(jpred);
    }
    child.is_base_group = false;
    child.tag_hint = "inner-join-filtered:";
    if (rem.empty()) {
      const bool sb = node->sample_barrier;
      node = std::move(node->kids[0]);
      PropagateFlags(*node, bl, sb);
    } else {
      node->expr.predicate = CombineConjuncts(rem);
      node->is_base_group = false;
    }
    return true;
  }

  // push_filter_through_cross_join: push single-side conjuncts below the join
  // and promote spanning conjuncts onto an inner kJoin (#717). Also push
  // multi-relation single-side conjuncts past an explicit non-base inner kJoin
  // when a child still holds a predicate-less kCrossJoin.
  const bool is_bare_cross = cop == LO::kCrossJoin && !rd::HasPred(child.expr);
  const bool is_join_over_cross =
      cop == LO::kJoin && child.expr.join_type == 0 && !child.is_base_group &&
      node->expr.target_list.empty() &&
      node->expr.output_schema.ColumnCount() == 0 &&
      HasPredicateLessCrossJoin(child);
  if (is_bare_cross || is_join_over_cross) {
    if (child.kids.size() != 2 || !rd::SafePlannerPushdownExpression(m, pred) ||
        (rd::HasPred(child.expr) &&
         !rd::SafePlannerPushdownExpression(m, *child.expr.predicate))) {
      return false;
    }
    const StrSet lset = rd::RelSet(child.kids[0]->relations);
    const StrSet rset = rd::RelSet(child.kids[1]->relations);
    if (lset.empty() || rset.empty()) {
      return false;
    }
    std::vector<Expr> lpush, rpush, jpred, rem;
    ClassifyInnerJoinConjuncts(pred, lset, rset, &lpush, &rpush, &jpred, &rem);
    if (is_join_over_cross) {
      const bool l_cross =
          child.kids[0] && HasPredicateLessCrossJoin(*child.kids[0]);
      const bool r_cross =
          child.kids[1] && HasPredicateLessCrossJoin(*child.kids[1]);
      auto filter_side = [&](std::vector<Expr>* side, bool allow) {
        std::vector<Expr> keep;
        for (Expr& c : *side) {
          if (allow && SpansMultipleRelations(c)) {
            keep.push_back(std::move(c));
          } else {
            rem.push_back(std::move(c));
          }
        }
        *side = std::move(keep);
      };
      filter_side(&lpush, l_cross);
      filter_side(&rpush, r_cross);
      if (lpush.empty() && rpush.empty()) {
        return false;
      }
      if (rd::HasPred(child.expr)) {
        jpred.insert(jpred.begin(), *child.expr.predicate);
      }
    } else if (lpush.empty() && rpush.empty() && jpred.empty()) {
      return false;
    }
    if (!lpush.empty()) {
      child.kids[0] =
          MakeSelNode(std::move(child.kids[0]), CombineConjuncts(lpush),
                      "cross-join-filter:", bl);
    }
    if (!rpush.empty()) {
      child.kids[1] =
          MakeSelNode(std::move(child.kids[1]), CombineConjuncts(rpush),
                      "cross-join-filter:", bl);
    }
    if (!jpred.empty()) {
      child.expr.operation = LO::kJoin;
      child.expr.join_type = 0;
      child.expr.predicate = CombineConjuncts(jpred);
    }
    child.is_base_group = false;
    child.tag_hint = "cross-join-filtered:";
    if (rem.empty()) {
      const bool sb = node->sample_barrier;
      node = std::move(node->kids[0]);
      PropagateFlags(*node, bl, sb);
    } else {
      node->expr.predicate = CombineConjuncts(rem);
      node->is_base_group = false;
    }
    return true;
  }

  // push_filter_through_left_join_left_side (removes pushed L-only conjuncts)
  if (cop == LO::kOuterJoin && child.kids.size() == 2 &&
      child.expr.join_type == 0) {
    if (!rd::SafePlannerPushdownExpression(m, pred) ||
        (rd::HasPred(child.expr) &&
         !rd::SafePlannerPushdownExpression(m, *child.expr.predicate))) {
      return false;
    }
    const StrSet lset = rd::RelSet(child.kids[0]->relations);
    if (lset.empty()) {
      return false;
    }
    std::vector<Expr> push, rem;
    for (const Expr& c : SplitConjuncts(pred)) {
      if (c && ReferencesOnly(c, lset)) {
        push.push_back(c);
      } else {
        rem.push_back(c);
      }
    }
    if (push.empty()) {
      return false;
    }
    child.kids[0] =
        MakeSelNode(std::move(child.kids[0]), CombineConjuncts(push),
                    "left-join-filter:", bl);
    child.is_base_group = false;
    child.tag_hint = "left-join-filtered-join:";
    if (rem.empty()) {
      const bool sb = node->sample_barrier;
      node = std::move(node->kids[0]);
      PropagateFlags(*node, bl, sb);
    } else {
      node->expr.predicate = CombineConjuncts(rem);
      node->is_base_group = false;
    }
    return true;
  }

  // push_filter_through_semi_anti_join_left_side
  if (rd::OneOf(cop, LO::kSemiJoin, LO::kAntiJoin) && child.kids.size() == 2 &&
      !child.sample_barrier &&
      !(child.expr.demand_guard && *child.expr.demand_guard) &&
      node->expr.target_list.empty() &&
      node->expr.output_schema.ColumnCount() == 0) {
    if (!rd::SafePlannerPushdownExpression(m, pred) ||
        (rd::HasPred(child.expr) &&
         !rd::SafePlannerPushdownExpression(m, *child.expr.predicate))) {
      return false;
    }
    const StrSet lset = rd::RelSet(child.kids[0]->relations);
    const StrSet rset = rd::RelSet(child.kids[1]->relations);
    const bool disjoint = !lset.empty() && rg::none_of(lset, [&](const Str& r) {
      return rset.contains(r);
    });
    if (!disjoint) {
      return false;
    }
    std::vector<Expr> push, rem;
    for (const Expr& raw : SplitConjuncts(pred)) {
      if (!raw) {
        continue;
      }
      const Expr q = QualifyConjunct(m, child.kids[0]->relations, raw);
      const Expr cand = q ? q : raw;
      if (!cand->TouchedColumns().empty() && ReferencesOnly(cand, lset)) {
        push.push_back(cand);
      } else {
        rem.push_back(raw);
      }
    }
    if (push.empty()) {
      return false;
    }
    child.kids[0] =
        MakeSelNode(std::move(child.kids[0]), CombineConjuncts(push),
                    "semi-anti-filter:", bl);
    child.is_base_group = false;
    child.tag_hint = "semi-anti-filtered:";
    if (rem.empty()) {
      const bool sb = node->sample_barrier;
      node = std::move(node->kids[0]);
      PropagateFlags(*node, bl, sb);
    } else {
      node->expr.predicate = CombineConjuncts(rem);
      node->is_base_group = false;
    }
    return true;
  }

  // push_filter_through_cte_anchor
  if (cop == LO::kCteAnchor && child.kids.size() == 2) {
    NodePtr anc = std::move(node->kids[0]);
    anc->kids[1] = MakeSelNode(std::move(anc->kids[1]), pred,
                               "filter-below-cte-anchor:", bl);
    anc->is_base_group = false;
    PropagateFlags(*anc, bl, node->sample_barrier);
    node = std::move(anc);
    return true;
  }

  // push_filter_through_inlined_cte_consumer
  if (cop == LO::kCteConsumer && child.kids.size() == 1 &&
      child.relations.size() == 1 && child.kids[0] != nullptr) {
    const Str& alias = child.relations[0];
    if (const Expr tr =
            TranslateConsumerExprToProducer(m, pred, alias, *child.kids[0])) {
      NodePtr cons = std::move(node->kids[0]);
      cons->kids[0] =
          MakeSelNode(std::move(cons->kids[0]), tr, "filter-inlined-cte:", bl);
      cons->is_base_group = false;
      PropagateFlags(*cons, bl, node->sample_barrier);
      node = std::move(cons);
      return true;
    }
  }

  // unnest_filter_pushdown
  if (cop == LO::kUnnest && child.kids.size() == 1) {
    if (!rd::SafePlannerPushdownExpression(m, pred)) {
      return false;
    }
    const Str alias =
        child.expr.unnest_alias.empty() ? "unnest" : child.expr.unnest_alias;
    const auto touched = pred->TouchedColumns();
    if (rg::any_of(touched, [&](const Col& c) {
          return c.name == "*" || IdentifierEquals(c.name, alias) ||
                 (!c.schema.empty() && IdentifierEquals(c.schema, alias)) ||
                 (!child.expr.offset_alias.empty() &&
                  IdentifierEquals(c.name, child.expr.offset_alias));
        })) {
      return false;
    }
    NodePtr un = std::move(node->kids[0]);
    Schema csc = un->kids[0]->expr.output_schema;
    un->kids[0] = MakeSelNode(std::move(un->kids[0]), pred,
                              "sel_unnest_child:", bl, {}, std::move(csc));
    un->is_base_group = false;
    PropagateFlags(*un, bl, node->sample_barrier);
    node = std::move(un);
    return true;
  }

  return false;
}

size_t PushFilterThroughOpsRec(const Memo& m,
                               NodePtr& node,  // NOLINT(misc-no-recursion)
                               CteBodyMap* cte_bodies = nullptr) {
  if (!node || node->expr.operation == LO::kEmpty) {
    return 0;
  }
  size_t rw = 0;
  if (TryPushFilterOnce(m, node, cte_bodies)) {
    ++rw;
  }
  if (node->expr.operation == LO::kCteAnchor && node->kids.size() == 2 &&
      node->kids[1]) {
    rw += PushFilterThroughOpsRec(m, node->kids[0], cte_bodies);
    CteBodyMap local_bodies;
    CteBodyMap* bodies = cte_bodies != nullptr ? cte_bodies : &local_bodies;
    const plan_ir::CteId cid = node->expr.cte_id;
    const auto* meta = m.Ctes().Find(cid);
    const bool register_body =
        cid != plan_ir::kInvalidCteId &&
        (meta == nullptr || !meta->is_recursive) && node->kids[0] &&
        node->kids[0]->expr.operation == LO::kCteProducer &&
        node->kids[0]->kids.size() == 1 && node->kids[0]->kids[0] != nullptr;
    const auto prev = bodies->find(cid);
    const bool had_prev = prev != bodies->end();
    const LogicalNode* prev_ptr = had_prev ? prev->second : nullptr;
    if (register_body) {
      (*bodies)[cid] = node->kids[0]->kids[0].get();
    }
    rw += PushFilterThroughOpsRec(m, node->kids[1], bodies);
    if (register_body) {
      if (had_prev) {
        (*bodies)[cid] = prev_ptr;
      } else {
        bodies->erase(cid);
      }
    }
    return rw;
  }
  for (auto& kid : node->kids) {
    rw += PushFilterThroughOpsRec(m, kid, cte_bodies);
  }
  return rw;
}

// ============================================================================
// Pass 6: push_filter_to_scan (2 rules)
// ============================================================================

void PushSingleRelConjunctsIntoJoin(const Memo& m, NodePtr& join,
                                    const Expr& pred, bool bl,
                                    std::vector<Expr>* residual,
                                    bool* changed) {
  for (const Expr& c : SplitConjuncts(pred)) {
    if (!c) {
      continue;
    }
    const auto cols = c->TouchedColumns();
    const bool unqual =
        rg::any_of(cols, [](const Col& x) { return x.schema.empty(); });
    const Expr cand = unqual ? QualifyConjunct(m, join->relations, c) : c;
    if (cand) {
      StrSet touched;
      for (const Col& x : unqual ? cand->TouchedColumns() : cols) {
        touched.insert(x.schema);
      }
      if (touched.size() == 1 && rd::Has(join->relations, *touched.begin()) &&
          rd::SafePlannerPushdownExpression(m, cand)) {
        if (NodePtr* slot = LookupUniqueScanSlot(join, *touched.begin())) {
          const auto res = MergeFilterIntoScanSlot(m, *slot, cand, bl);
          if (res != MergeScanResult::kRejected) {
            *changed = true;
            continue;
          }
        }
      } else if (!unqual && touched.size() > 1 && c->Type() == TT::kBinaryExp &&
                 c->AsBinaryExpression().Op() == BO::kOr &&
                 rd::SafePlannerExpression(m, c)) {
        if (PushOrEnvelopesIntoSubtree(m, join, c, bl) > 0) {
          *changed = true;
        }
      }
    }
    residual->push_back(c);
  }
}

size_t PushFilterToScanRec(const Memo& m,
                           NodePtr& node) {  // NOLINT(misc-no-recursion)
  if (!node || node->expr.operation == LO::kEmpty) {
    return 0;
  }
  size_t rw = 0;
  if (node->expr.operation == LO::kSelection && node->kids.size() == 1 &&
      rd::HasPred(node->expr) && !node->sample_barrier) {
    const Expr pred = *node->expr.predicate;
    const bool bl = node->branch_local;
    NodePtr& child = node->kids[0];

    // push_selection_into_scan
    if (IsFilterableLeaf(*child) && child->relations.size() == 1 &&
        !child->sample_barrier && !ExpressionContainsQuery(pred)) {
      const Str& rel = child->relations[0];
      const bool within = rg::all_of(pred->TouchedColumns(), [&](const Col& c) {
        return c.schema.empty() || c.schema == rel;
      });
      if (within) {
        const auto res = MergeFilterIntoScanSlot(m, child, pred, bl);
        if (res != MergeScanResult::kRejected) {
          Str hint = std::move(node->tag_hint);
          node = std::move(child);
          if (node->tag_hint.empty() && !hint.empty()) {
            node->tag_hint = std::move(hint);
          }
          if (bl) {
            PropagateFlags(*node, true, false);
          }
          return rw + 1;
        }
      }
    }

    // split_selection_over_join
    if (child->expr.operation == LO::kJoin && child->expr.join_type == 0 &&
        child->kids.size() == 2 && !SubtreeBlocksScanPush(*child)) {
      std::vector<Expr> residual;
      bool changed = false;
      PushSingleRelConjunctsIntoJoin(m, child, pred, bl, &residual, &changed);
      if (changed) {
        ++rw;
        if (residual.empty()) {
          node = std::move(child);
          if (bl) {
            PropagateFlags(*node, true, false);
          }
        } else {
          node->expr.predicate = CombineConjuncts(residual);
          node->is_base_group = false;
        }
      }
    }
  } else if (!node->is_base_group && node->expr.operation == LO::kJoin &&
             node->expr.join_type == 0 && node->kids.size() == 2 &&
             rd::HasPred(node->expr) && !node->sample_barrier &&
             !SubtreeBlocksScanPush(*node)) {
    // Also split single-relation conjuncts out of non-base inner join
    // predicates (e.g. after simplify_selections_and_joins absorbs a Selection
    // into CrossJoin, or after outer_join_reduce_tree demotes an outer join).
    std::vector<Expr> residual;
    bool changed = false;
    PushSingleRelConjunctsIntoJoin(m, node, *node->expr.predicate,
                                   node->branch_local, &residual, &changed);
    if (changed) {
      ++rw;
      if (residual.empty()) {
        node->expr.operation = LO::kCrossJoin;
        node->expr.predicate.reset();
      } else {
        node->expr.predicate = CombineConjuncts(residual);
      }
    }
  }
  if (node->expr.operation == LO::kEmpty) {
    return rw;
  }
  for (auto& kid : node->kids) {
    rw += PushFilterToScanRec(m, kid);
  }
  return rw;
}

// ============================================================================
// Pass 7: tree_equivalence_propagate (filter transfer, OR envelope,
// redundant-join-predicate elimination, and transitive equi-join edge
// synthesis; fail-closed on schema/type)
// ============================================================================

bool CanTransferConjunct(const Memo& m, const Expr& fc, const Col& from,
                         const Col& to) {
  if (!fc || !rd::ColumnsProvenSameEcType(m, from, to)) {
    return false;
  }
  if (fc->Type() == TT::kUnaryExp &&
      fc->AsUnaryExpression().Op() == UO::kIsNotNull &&
      rd::ColumnIsDeclaredNonNull(m, to.schema, to)) {
    return false;
  }
  if (fc->Type() == TT::kBinaryExp &&
      fc->AsBinaryExpression().Op() == BO::kLike) {
    const Column* cm = rd::LookupMemoCol(m, from);
    const Expr& rhs = fc->AsBinaryExpression().Right();
    if (cm == nullptr || cm->GetCollation() != 0 || !rd::IsConst(rhs) ||
        rd::ValOf(rhs).Collation() != 0) {
      return false;
    }
  }
  return true;
}

bool IsPureInnerJoinNode(const LogicalNode& n) {
  return !n.sample_barrier && n.kids.size() == 2 && n.kids[0] != nullptr &&
         n.kids[1] != nullptr &&
         ((n.expr.operation == LO::kJoin && n.expr.join_type == 0) ||
          n.expr.operation == LO::kCrossJoin);
}

bool SubtreeHasInnerJoinPred(
    const LogicalNode& n) {  // NOLINT(misc-no-recursion)
  if (!IsPureInnerJoinNode(n)) {
    return false;
  }
  if (n.expr.operation == LO::kJoin && rd::HasPred(n.expr)) {
    return true;
  }
  return SubtreeHasInnerJoinPred(*n.kids[0]) ||
         SubtreeHasInnerJoinPred(*n.kids[1]);
}

// One qualified cross-relation column equality `left = right`, tagged with
// the join node (or nullptr for a flat conjunct list) that carries it.
struct TransitiveEquiEdge {
  Col left;
  Col right;
  const void* owner{nullptr};
};

// A closable equivalence class: 3..kMaxTransitiveEcSize members of one exact
// EC type, sorted by (relation, column), plus how many distinct owners
// contributed its edges.
struct TransitiveEquiClass {
  std::vector<Col> members;
  size_t owners{0};
};

constexpr size_t kMaxTransitiveEcSize = 8;

Str CanonColPair(const Col& a, const Col& b) {
  const Str sa = a.ToString(), sb = b.ToString();
  return sa <= sb ? (sa + '\0' + sb) : (sb + '\0' + sa);
}

// Union-find over the same-typed cross-relation equalities in `edges`, shared
// by `tree_equivalence_propagate` and `TransitiveEquiJoinClosure` so both
// close exactly the same classes. Every accepted edge's pair is recorded in
// `seen_pairs`.
std::vector<TransitiveEquiClass> BuildTransitiveEquiClasses(
    const std::vector<TransitiveEquiEdge>& edges,
    const std::function<bool(const Col&, const Col&)>& same_ec_type,
    StrSet* seen_pairs) {
  std::vector<Col> cols;
  std::unordered_map<Str, size_t> col_id;
  std::vector<size_t> parent;
  const auto id_of = [&](const Col& c) -> size_t {
    const auto [it, ins] = col_id.emplace(c.ToString(), cols.size());
    if (ins) {
      cols.push_back(c);
      parent.push_back(parent.size());
    }
    return it->second;
  };
  const auto find_root = [&](size_t x) {
    while (parent[x] != x) {
      x = parent[x] = parent[parent[x]];
    }
    return x;
  };
  std::vector<std::pair<size_t, const void*>> raw_edges;
  for (const TransitiveEquiEdge& e : edges) {
    if (e.left.schema.empty() || e.right.schema.empty() ||
        e.left.schema == e.right.schema || !same_ec_type(e.left, e.right)) {
      continue;
    }
    const size_t ia = id_of(e.left);
    const size_t ib = id_of(e.right);
    seen_pairs->insert(CanonColPair(e.left, e.right));
    const size_t ra = find_root(ia);
    const size_t rb = find_root(ib);
    if (ra != rb) {
      parent[rb] = ra;
    }
    raw_edges.emplace_back(ia, e.owner);
  }
  if (cols.size() < 3) {
    return {};
  }
  std::unordered_map<size_t, std::unordered_set<const void*>> owners;
  for (const auto& [idx, owner] : raw_edges) {
    owners[find_root(idx)].insert(owner);
  }
  std::unordered_map<size_t, std::vector<Col>> groups;
  for (size_t i = 0; i < cols.size(); ++i) {
    groups[find_root(i)].push_back(cols[i]);
  }
  const auto col_less = [](const Col& a, const Col& b) {
    return a.schema != b.schema ? a.schema < b.schema : a.name < b.name;
  };
  std::vector<TransitiveEquiClass> out;
  for (auto& [rep, members] : groups) {
    if (members.size() < 3 || members.size() > kMaxTransitiveEcSize) {
      continue;
    }
    rg::sort(members, col_less);
    const Col& c0 = members[0];
    if (!rg::all_of(members,
                    [&](const Col& c) { return same_ec_type(c0, c); })) {
      continue;
    }
    out.push_back(TransitiveEquiClass{.members = std::move(members),
                                      .owners = owners[rep].size()});
  }
  rg::sort(out,
           [&](const TransitiveEquiClass& a, const TransitiveEquiClass& b) {
             return col_less(a.members[0], b.members[0]);
           });
  return out;
}

size_t SynthesizeTransitiveInnerJoinEdges(const Memo& m, LogicalNode& root) {
  if (!IsPureInnerJoinNode(root)) {
    return 0;
  }
  std::vector<TransitiveEquiEdge> edges;
  auto collect_edges = [&](auto& self, const LogicalNode& n) -> void {
    if (!IsPureInnerJoinNode(n)) {
      return;
    }
    if (n.expr.operation == LO::kJoin && rd::HasPred(n.expr)) {
      for (const Expr& c : SplitConjuncts(*n.expr.predicate)) {
        if (const auto eq = rd::MatchColEq(c)) {
          edges.push_back(TransitiveEquiEdge{
              .left = eq->first, .right = eq->second, .owner = &n});
        }
      }
    }
    self(self, *n.kids[0]);
    self(self, *n.kids[1]);
  };
  collect_edges(collect_edges, root);
  StrSet seen_pairs;
  std::vector<TransitiveEquiClass> classes = BuildTransitiveEquiClasses(
      edges,
      [&](const Col& l, const Col& r) {
        return rd::ColumnsProvenSameEcType(m, l, r);
      },
      &seen_pairs);
  auto find_lca = [&](auto& self, LogicalNode& n, const Str& r1,
                      const Str& r2) -> LogicalNode* {
    if (!IsPureInnerJoinNode(n)) {
      return nullptr;
    }
    const bool l1 = rd::Has(n.kids[0]->relations, r1);
    const bool l2 = rd::Has(n.kids[0]->relations, r2);
    const bool r_1 = rd::Has(n.kids[1]->relations, r1);
    const bool r_2 = rd::Has(n.kids[1]->relations, r2);
    if ((l1 && r_2) || (l2 && r_1)) {
      return &n;
    }
    if (l1 && l2) {
      return self(self, *n.kids[0], r1, r2);
    }
    if (r_1 && r_2) {
      return self(self, *n.kids[1], r1, r2);
    }
    return nullptr;
  };
  size_t added = 0;
  for (const TransitiveEquiClass& cls : classes) {
    if (cls.owners < 2) {
      continue;
    }
    const std::vector<Col>& members = cls.members;
    for (size_t i = 0; i < members.size(); ++i) {
      for (size_t j = i + 1; j < members.size(); ++j) {
        if (members[i].schema == members[j].schema) {
          continue;
        }
        const Str pair_key = CanonColPair(members[i], members[j]);
        if (seen_pairs.contains(pair_key)) {
          continue;
        }
        LogicalNode* lca =
            find_lca(find_lca, root, members[i].schema, members[j].schema);
        if (lca == nullptr || lca->is_base_group) {
          continue;
        }
        seen_pairs.insert(pair_key);
        const Expr edge =
            BinaryExpressionExp(ColumnValueExp(members[i]), BO::kEquals,
                                ColumnValueExp(members[j]));
        if (lca->expr.operation == LO::kCrossJoin || !rd::HasPred(lca->expr)) {
          lca->expr.operation = LO::kJoin;
          lca->expr.join_type = 0;
          lca->expr.predicate = edge;
        } else {
          lca->expr.predicate = BinaryExpressionExp(
              std::move(*lca->expr.predicate), BO::kAnd, edge);
        }
        lca->is_base_group = false;
        ++added;
      }
    }
  }
  return added;
}

// The SargSet the conjuncts of a unique scan slot's filter guarantee for
// `col` (nullopt: unconstrained). Only atoms over `col` in `dom` count.
std::optional<SargSet> ScanSlotColumnSarg(const Memo& m,
                                          const LogicalNode& slot,
                                          const Col& col,
                                          const SargDomain& dom) {
  if (!slot.scan_filter) {
    return std::nullopt;
  }
  const auto meta_of = [&](const Col& c) { return rd::LookupMemoCol(m, c); };
  std::optional<SargSet> acc;
  for (const Expr& fc : SplitConjuncts(slot.scan_filter)) {
    const auto atom = ParseColumnSargAtom(fc, meta_of);
    if (atom && atom->column == col && atom->domain == dom) {
      acc = acc ? SargSet::Intersect(*acc, atom->set) : atom->set;
    }
  }
  return acc;
}

// Inequality bound transfer across one inner-join conjunct `lo (<|<=) hi`
// over columns of two different relations sharing one exact SargDomain
// (SargDomainOfColumn: no DOUBLE, no collation, same signedness). Every join
// output row has a non-NULL `lo` below `hi`, so the upper hull bound `hi`'s
// unique scan slot filter guarantees flows down to `lo`, and `lo`'s lower
// hull bound flows up to `hi` (strict when the edge is strict or the bound
// is exclusive). A derived bound only lands when it strictly shrinks the
// target's own SargSet, so repeated passes reach a fixpoint over the finite
// set of literal endpoints.
size_t TransferInequalityBounds(const Memo& m, PropCache& props, NodePtr& node,
                                const Expr& c, bool bl) {
  if (!c || c->Type() != TT::kBinaryExp) {
    return 0;
  }
  const auto& bin = c->AsBinaryExpression();
  const BO op = bin.Op();
  if (!rd::OneOf(op, BO::kLessThan, BO::kLessThanEquals, BO::kGreaterThan,
                 BO::kGreaterThanEquals) ||
      !rd::IsCol(bin.Left()) || !rd::IsCol(bin.Right())) {
    return 0;
  }
  const bool flip = rd::OneOf(op, BO::kGreaterThan, BO::kGreaterThanEquals);
  const Expr& lo_e = flip ? bin.Right() : bin.Left();
  const Expr& hi_e = flip ? bin.Left() : bin.Right();
  const Col& lo = rd::ColOf(lo_e);
  const Col& hi = rd::ColOf(hi_e);
  const bool strict = rd::OneOf(op, BO::kLessThan, BO::kGreaterThan);
  if (lo.schema.empty() || hi.schema.empty() || lo.schema == hi.schema ||
      !rd::ColumnsProvenSameEcType(m, lo, hi)) {
    return 0;
  }
  const auto dom = SargDomainOfColumn(rd::LookupMemoCol(m, lo));
  if (!dom || SargDomainOfColumn(rd::LookupMemoCol(m, hi)) != dom) {
    return 0;
  }
  NodePtr* ls = LookupUniqueScanSlot(node, lo.schema);
  NodePtr* hs = LookupUniqueScanSlot(node, hi.schema);
  if (ls == nullptr || hs == nullptr || *ls == nullptr || *hs == nullptr) {
    return 0;
  }
  const std::optional<SargSet> lo_set = ScanSlotColumnSarg(m, **ls, lo, *dom);
  const std::optional<SargSet> hi_set = ScanSlotColumnSarg(m, **hs, hi, *dom);
  // Builds `target <op> bound` when it strictly shrinks `base`.
  const auto derive = [&](const Expr& target,
                          const std::optional<SargSet>& base,
                          const SargBound& bound, bool upper) -> Expr {
    const BO dop = (strict || !bound.inclusive)
                       ? (upper ? BO::kLessThan : BO::kGreaterThan)
                       : (upper ? BO::kLessThanEquals : BO::kGreaterThanEquals);
    const auto cand = SargSet::FromComparison(*dom, dop, bound.value);
    if (!cand) {
      return {};
    }
    const SargSet cur = base ? *base : SargSet::All(*dom);
    if (SargSet::Intersect(cur, cand->Complement()).IsEmpty()) {
      return {};
    }
    return BinaryExpressionExp(target, dop, ConstantValueExp(bound.value));
  };
  Expr to_lo;
  Expr to_hi;
  if (hi_set && !hi_set->IsEmpty() && hi_set->Intervals().back().hi) {
    to_lo = derive(lo_e, lo_set, *hi_set->Intervals().back().hi, true);
  }
  if (lo_set && !lo_set->IsEmpty() && lo_set->Intervals().front().lo) {
    to_hi = derive(hi_e, hi_set, *lo_set->Intervals().front().lo, false);
  }
  size_t rw = 0;
  for (const auto& [slot, pred] :
       {std::pair{ls, to_lo}, std::pair{hs, to_hi}}) {
    if (!pred) {
      continue;
    }
    const auto res = MergeFilterIntoScanSlot(m, *slot, pred, bl);
    if (res == MergeScanResult::kMerged ||
        res == MergeScanResult::kFoldedFalse) {
      ++rw;
      props.Invalidate();
    }
  }
  return rw;
}

// Propagates transferable single-column filters on `src_col` from a unique scan
// (or filterable shared-CTE) leaf in `src_side` to the matching leaf for
// `dst_col` inside `dst_side`, walking through unary Selection, Projection,
// Distinct, and Aggregation (when `dst_col` resolves to a grouping key). Never
// descends into kOuterJoin. When `require_safe_dst_ops` is true, guards every
// crossed operator and the destination leaf's existing scan_filter so dropping
// non-matching rows on `dst_side` cannot suppress a runtime error.
size_t PropagateEquiFilterIntoSubtree(const Memo& m, NodePtr& src_side,
                                      NodePtr& dst_side, const Col& src_col,
                                      const Col& dst_col, bool bl,
                                      bool require_safe_dst_ops,
                                      PropCache& props) {
  if (src_col.schema.empty() || !src_side || !dst_side) {
    return 0;
  }
  NodePtr* fs = LookupUniqueScanSlot(src_side, src_col.schema);
  if (fs == nullptr || !(*fs)->scan_filter) {
    return 0;
  }
  NodePtr* rhs_target = &dst_side;
  bool rhs_walk_ok = true;
  bool crossed_agg = false;
  Col cur_rcol = dst_col;
  while (*rhs_target != nullptr &&
         rd::OneOf((*rhs_target)->expr.operation, LO::kAggregation,
                   LO::kDistinct, LO::kProjection, LO::kSelection) &&
         (*rhs_target)->kids.size() == 1 && !(*rhs_target)->sample_barrier) {
    const LE& re = (*rhs_target)->expr;
    // path_safe below only starts at the destination subtree, so check the
    // guard and filter of every crossed unary operator here.
    if (require_safe_dst_ops &&
        ((re.demand_guard && *re.demand_guard &&
          !SafeMemoExpression(m, *re.demand_guard)) ||
         ((*rhs_target)->scan_filter &&
          !SafeMemoExpression(m, (*rhs_target)->scan_filter)))) {
      rhs_walk_ok = false;
      break;
    }
    if (re.operation == LO::kSelection) {
      if (require_safe_dst_ops && rd::HasPred(re) &&
          !SafeMemoExpression(m, *re.predicate)) {
        rhs_walk_ok = false;
        break;
      }
    } else if (re.operation == LO::kDistinct) {
      if (!re.target_list.empty()) {
        rhs_walk_ok = false;
        break;
      }
    } else if (re.operation == LO::kProjection) {
      if (require_safe_dst_ops &&
          (re.target_list.empty() ||
           rg::any_of(re.target_list, [&](const NE& t) {
             return !t.expression || (!rd::IsCol(t.expression) &&
                                      !SafeMemoExpression(m, t.expression));
           }))) {
        rhs_walk_ok = false;
        break;
      }
      if (!re.target_list.empty()) {
        std::optional<Col> mapped_col;
        size_t alias_hits = 0;
        for (const NE& t : re.target_list) {
          const Str out_name =
              !t.name.empty()
                  ? t.name
                  : (rd::IsCol(t.expression) ? rd::ColOf(t.expression).name
                                             : Str{});
          if (!out_name.empty() && IdentifierEquals(out_name, cur_rcol.name)) {
            ++alias_hits;
            if (!t.expression || !rd::IsCol(t.expression)) {
              mapped_col.reset();
              break;
            }
            mapped_col = rd::ColOf(t.expression);
          }
        }
        if (alias_hits != 1 || !mapped_col.has_value()) {
          rhs_walk_ok = false;
          break;
        }
        cur_rcol = *mapped_col;
      }
    } else if (re.operation == LO::kAggregation) {
      if (!(*rhs_target)->kids[0]) {
        rhs_walk_ok = false;
        break;
      }
      if (require_safe_dst_ops) {
        if (rd::HasPred(re) && !SafeMemoExpression(m, *re.predicate)) {
          rhs_walk_ok = false;
          break;
        }
        // Grouping keys are evaluated on every input row, so a key that can
        // raise (`GROUP BY k, 1 / v`) must not lose rows to the filter.
        const auto unsafe_key = [&](const Expr& g) {
          return g && !rd::IsCol(g) && !SafeMemoExpression(m, g);
        };
        if (rg::any_of(re.grouping_sets, unsafe_key) ||
            rg::any_of(re.partition_by, unsafe_key)) {
          rhs_walk_ok = false;
          break;
        }
        const LogicalNode& agg_in = *(*rhs_target)->kids[0];
        // The propagated filter drops whole groups the join would only have
        // left unmatched, so every aggregate must be total. AVG over
        // INT64/UINT64/DOUBLE accumulates in Int128 / ExactF64Sum and never
        // raises; SUM raises on INT64/UINT64 overflow and on a DOUBLE total
        // that overflows to +-Inf (FinalizeInt64Sum / TryFinishTotal).
        const bool targets_ok = rg::all_of(re.target_list, [&](const NE& t) {
          if (AggTargetSafeToDrop(m, agg_in, t)) {
            return true;
          }
          if (!t.expression || t.expression->Type() != TT::kAggregateExp) {
            return false;
          }
          const auto& a = t.expression->AsAggregateExpression();
          if (!rd::SimpleAgg(a) ||
              a.GetNullHandling() != NullHandling::kDefault ||
              a.GetType() != AT::kAvg || !a.Child() || !rd::IsCol(a.Child()) ||
              CteExprHasHardThrow(m, a.Child())) {
            return false;
          }
          const Column* cm = rd::LookupMemoCol(m, rd::ColOf(a.Child()));
          return cm != nullptr && !cm->IsBool() && !cm->IsVector() &&
                 rd::OneOf(cm->Type(), VT::kInt64, VT::kDouble);
        });
        if (!targets_ok) {
          rhs_walk_ok = false;
          break;
        }
      }
      if (!re.target_list.empty()) {
        std::optional<Col> mapped_col;
        size_t alias_hits = 0;
        bool shadowed_non_col = false;
        for (const NE& t : re.target_list) {
          const Str out_name =
              !t.name.empty()
                  ? t.name
                  : (rd::IsCol(t.expression) ? rd::ColOf(t.expression).name
                                             : Str{});
          if (out_name.empty() || !IdentifierEquals(out_name, cur_rcol.name)) {
            continue;
          }
          if (!cur_rcol.schema.empty() && t.name.empty() &&
              rd::IsCol(t.expression) &&
              !rd::ColOf(t.expression).schema.empty() &&
              !IdentifierEquals(rd::ColOf(t.expression).schema,
                                cur_rcol.schema)) {
            continue;
          }
          ++alias_hits;
          if (!t.expression || !rd::IsCol(t.expression)) {
            shadowed_non_col = true;
            break;
          }
          mapped_col = rd::ColOf(t.expression);
        }
        if (shadowed_non_col || alias_hits > 1) {
          rhs_walk_ok = false;
          break;
        }
        if (mapped_col.has_value()) {
          if (!cur_rcol.schema.empty() && !mapped_col->schema.empty() &&
              !IdentifierEquals(mapped_col->schema, cur_rcol.schema)) {
            rhs_walk_ok = false;
            break;
          }
          cur_rcol = *mapped_col;
        }
      }
      const auto& gkeys =
          re.grouping_sets.empty() ? re.partition_by : re.grouping_sets;
      // An unqualified name may match grouping keys of several relations;
      // propagate only through a single (possibly repeated) key.
      std::optional<Col> g_hit;
      bool g_ambiguous = false;
      for (const Expr& g : gkeys) {
        if (!rd::IsCol(g)) {
          continue;
        }
        const Col& gc = rd::ColOf(g);
        if (!IdentifierEquals(gc.name, cur_rcol.name) ||
            !(cur_rcol.schema.empty() || gc.schema.empty() ||
              IdentifierEquals(gc.schema, cur_rcol.schema))) {
          continue;
        }
        if (g_hit.has_value() && !IdentifierEquals(g_hit->schema, gc.schema)) {
          // A qualified `cur_rcol` only matches keys of its own relation or
          // bare keys, so prefer the qualified spelling; an unqualified one
          // cannot tell `k` from `b.k`.
          if (cur_rcol.schema.empty()) {
            g_ambiguous = true;
            break;
          }
          if (g_hit->schema.empty()) {
            g_hit = gc;
          }
          continue;
        }
        g_hit = gc;
      }
      if (!g_hit.has_value() || g_ambiguous) {
        rhs_walk_ok = false;
        break;
      }
      if (!g_hit->schema.empty()) {
        cur_rcol = *g_hit;
      }
      crossed_agg = true;
    }
    rhs_target = &(*rhs_target)->kids[0];
  }
  if (!rhs_walk_ok || *rhs_target == nullptr) {
    return 0;
  }
  if (cur_rcol.schema.empty() && (*rhs_target)->relations.size() == 1) {
    cur_rcol.schema = (*rhs_target)->relations[0];
  }
  if (cur_rcol.schema.empty() ||
      !rd::ColumnsProvenSameEcType(m, src_col, cur_rcol)) {
    return 0;
  }
  NodePtr* ts = LookupUniqueScanSlot(*rhs_target, cur_rcol.schema);
  if (ts == nullptr || ts == fs) {
    return 0;
  }
  if (require_safe_dst_ops) {
    const auto contains_node = [](auto&& self, const LogicalNode& n,
                                  const LogicalNode* target,
                                  size_t depth = 0) -> bool {
      if (depth > 64) {
        return false;
      }
      if (&n == target) {
        return true;
      }
      return rg::any_of(n.kids, [&](const NodePtr& k) {
        return k && self(self, *k, target, depth + 1);
      });
    };
    const auto path_safe = [&](auto&& self, const LogicalNode& n,
                               const LogicalNode* target,
                               size_t depth = 0) -> bool {
      if (depth > 64 || n.sample_barrier) {
        return false;
      }
      const LE& e = n.expr;
      if ((e.demand_guard && *e.demand_guard &&
           !SafeMemoExpression(m, *e.demand_guard)) ||
          (n.scan_filter && !SafeMemoExpression(m, n.scan_filter))) {
        return false;
      }
      if (&n == target) {
        return true;
      }
      const LO op = e.operation;
      if (rd::OneOf(op, LO::kJoin, LO::kCrossJoin)) {
        if ((op == LO::kJoin && e.join_type != 0) || n.kids.size() != 2 ||
            !n.kids[0] || !n.kids[1] ||
            (rd::HasPred(e) && !SafeMemoExpression(m, *e.predicate))) {
          return false;
        }
        const bool in0 = contains_node(contains_node, *n.kids[0], target);
        const bool in1 = contains_node(contains_node, *n.kids[1], target);
        if (in0 == in1) {
          return false;
        }
        const size_t t_idx = in0 ? 0U : 1U;
        return self(self, *n.kids[t_idx], target, depth + 1) &&
               SubtreeSafeToDrop(m, *n.kids[1U - t_idx], 0);
      }
      if (op == LO::kSemiJoin) {
        if (n.kids.size() != 2 || !n.kids[0] || !n.kids[1] ||
            (rd::HasPred(e) && !SafeMemoExpression(m, *e.predicate))) {
          return false;
        }
        return contains_node(contains_node, *n.kids[0], target) &&
               self(self, *n.kids[0], target, depth + 1) &&
               SubtreeSafeToDrop(m, *n.kids[1], 0);
      }
      if (op == LO::kSelection) {
        return n.kids.size() == 1 && n.kids[0] &&
               (!rd::HasPred(e) || SafeMemoExpression(m, *e.predicate)) &&
               self(self, *n.kids[0], target, depth + 1);
      }
      if (op == LO::kDistinct) {
        return e.target_list.empty() && n.kids.size() == 1 && n.kids[0] &&
               self(self, *n.kids[0], target, depth + 1);
      }
      if (op == LO::kSort) {
        return n.kids.size() == 1 && n.kids[0] &&
               rg::all_of(e.target_list,
                          [&](const NE& t) {
                            return SortKeyCannotRaise(m, *n.kids[0],
                                                      t.expression);
                          }) &&
               self(self, *n.kids[0], target, depth + 1);
      }
      return false;
    };
    if (!path_safe(path_safe, **rhs_target, ts->get())) {
      return 0;
    }
  }
  size_t rw = 0;
  const Expr f = (*fs)->scan_filter;
  bool inferred_eq = false;
  for (const Expr& fc : SplitConjuncts(f)) {
    rd::ForEachTransferableFilter(
        fc, /*norm_eq_left=*/true,
        [&](const Col& col, bool is_eq, const auto& mk) {
          if (col == src_col && !(is_eq && inferred_eq) &&
              CanTransferConjunct(m, fc, src_col, cur_rcol)) {
            const Expr pushed = mk(cur_rcol);
            if (require_safe_dst_ops && crossed_agg &&
                ExprHasNonBinaryCollation(m, (*ts)->relations, pushed)) {
              return;
            }
            if (SafeMemoPushdownExpression(m, pushed)) {
              const auto res = MergeFilterIntoScanSlot(m, *ts, pushed, bl);
              if (res == MergeScanResult::kMerged ||
                  res == MergeScanResult::kFoldedFalse) {
                inferred_eq |= is_eq;
                ++rw;
                props.Invalidate();
              } else if (res == MergeScanResult::kUnchanged) {
                inferred_eq |= is_eq;
              }
            }
          }
        });
  }
  return rw;
}

size_t TreeEquivPropRec(const Memo& m,
                        PropCache& props,  // NOLINT(misc-no-recursion)
                        NodePtr& node, bool parent_is_pure_inner = false) {
  if (!node || node->expr.operation == LO::kEmpty) {
    return 0;
  }
  size_t rw = 0;
  const bool self_pure_inner = IsPureInnerJoinNode(*node);
  for (auto& kid : node->kids) {
    rw += TreeEquivPropRec(m, props, kid, self_pure_inner);
  }

  const auto match_cross_eq =
      [](const Expr& c, const StrSet& src_rels,
         const StrSet& dst_rels) -> std::optional<std::pair<Col, Col>> {
    const auto eq = rd::MatchColEq(c);
    if (!eq) {
      return std::nullopt;
    }
    const auto fits = [](const Col& s, const Col& d, const StrSet& sr,
                         const StrSet& dr) {
      return !s.schema.empty() && sr.contains(s.schema) &&
             (d.schema.empty() ||
              (dr.contains(d.schema) && !sr.contains(d.schema)));
    };
    if (fits(eq->first, eq->second, src_rels, dst_rels)) {
      return std::pair{eq->first, eq->second};
    }
    if (fits(eq->second, eq->first, src_rels, dst_rels)) {
      return std::pair{eq->second, eq->first};
    }
    return std::nullopt;
  };

  // infer_join_predicates + OR envelope + redundant_join_predicate_elimination
  if (node->expr.operation == LO::kJoin && node->expr.join_type == 0 &&
      rd::HasPred(node->expr)) {
    const bool bl = node->branch_local;
    const bool blocked = node->sample_barrier || SubtreeBlocksScanPush(*node);
    if (!blocked) {
      const auto transfer = [&](const Col& from, const Col& to) {
        if (from.schema.empty() || to.schema.empty() ||
            !rd::ColumnsProvenSameEcType(m, from, to)) {
          return;
        }
        NodePtr* fs = LookupUniqueScanSlot(node, from.schema);
        NodePtr* ts = LookupUniqueScanSlot(node, to.schema);
        if (fs == nullptr || ts == nullptr || !(*fs)->scan_filter) {
          return;
        }
        const Expr f = (*fs)->scan_filter;
        bool inferred_eq = false;
        for (const Expr& fc : SplitConjuncts(f)) {
          rd::ForEachTransferableFilter(
              fc, /*norm_eq_left=*/true,
              [&](const Col& col, bool is_eq, const auto& mk) {
                if (col == from && !(is_eq && inferred_eq) &&
                    CanTransferConjunct(m, fc, from, to)) {
                  const auto res = MergeFilterIntoScanSlot(m, *ts, mk(to), bl);
                  if (res == MergeScanResult::kMerged ||
                      res == MergeScanResult::kFoldedFalse) {
                    inferred_eq |= is_eq;
                    ++rw;
                    props.Invalidate();
                  } else if (res == MergeScanResult::kUnchanged) {
                    inferred_eq |= is_eq;
                  }
                }
              });
        }
      };
      for (const Expr& c : SplitConjuncts(*node->expr.predicate)) {
        if (const auto eq = rd::MatchColEq(c);
            eq && rd::ColumnsProvenSameEcType(m, eq->first, eq->second)) {
          transfer(eq->first, eq->second);
          transfer(eq->second, eq->first);
        } else if (c && c->Type() == TT::kBinaryExp &&
                   c->AsBinaryExpression().Op() == BO::kOr &&
                   SafeMemoExpression(m, c)) {
          const size_t env_rw = PushOrEnvelopesIntoSubtree(m, node, c, bl);
          if (env_rw > 0) {
            rw += env_rw;
            props.Invalidate();
          }
        } else {
          rw += TransferInequalityBounds(m, props, node, c, bl);
        }
      }
    }
    if (!node->sample_barrier && node->kids.size() == 2) {
      const StrSet lrels = rd::RelSet(node->kids[0]->relations);
      const StrSet rrels = rd::RelSet(node->kids[1]->relations);
      for (const Expr& c : SplitConjuncts(*node->expr.predicate)) {
        if (const auto lr = match_cross_eq(c, lrels, rrels)) {
          if (blocked || lr->second.schema.empty() ||
              LookupUniqueScanSlot(node->kids[1], lr->second.schema) ==
                  nullptr) {
            rw += PropagateEquiFilterIntoSubtree(
                m, node->kids[0], node->kids[1], lr->first, lr->second, bl,
                /*require_safe_dst_ops=*/true, props);
          }
        }
        if (const auto rl = match_cross_eq(c, rrels, lrels)) {
          if (blocked || rl->second.schema.empty() ||
              LookupUniqueScanSlot(node->kids[0], rl->second.schema) ==
                  nullptr) {
            rw += PropagateEquiFilterIntoSubtree(
                m, node->kids[1], node->kids[0], rl->first, rl->second, bl,
                /*require_safe_dst_ops=*/true, props);
          }
        }
      }
    }
  }

  // Preserved -> nullable equi-filter propagation for LEFT/RIGHT outer joins
  // (never FULL OUTER, never nullable -> preserved). Because `=` is
  // null-rejecting, rows on the nullable side failing a filter on the
  // preserved key can never match; unmatched preserved rows keep their NULL
  // padding.
  if (node->expr.operation == LO::kOuterJoin &&
      (node->expr.join_type == 0 || node->expr.join_type == 1) &&
      node->kids.size() == 2 && rd::HasPred(node->expr) &&
      !node->sample_barrier) {
    const size_t src_idx = node->expr.join_type == 0 ? 0U : 1U;
    const size_t dst_idx = 1U - src_idx;
    const StrSet srels = rd::RelSet(node->kids[src_idx]->relations);
    const StrSet drels = rd::RelSet(node->kids[dst_idx]->relations);
    for (const Expr& c : SplitConjuncts(*node->expr.predicate)) {
      if (const auto sd = match_cross_eq(c, srels, drels)) {
        rw += PropagateEquiFilterIntoSubtree(
            m, node->kids[src_idx], node->kids[dst_idx], sd->first, sd->second,
            node->branch_local, /*require_safe_dst_ops=*/true, props);
      }
    }
  }

  // semi_join_rhs_predicate_pushdown (#inpush): for L ⋉_{l.k = r.k} R, any
  // transferable filter on l.k in L's scan can be pushed into R's scan (even
  // beneath Selection/HAVING, GROUP BY, DISTINCT, or Projection when r.k is a
  // grouping key), because rows in R failing the filter can never match L.
  if (node->expr.operation == LO::kSemiJoin && node->kids.size() == 2 &&
      rd::HasPred(node->expr) && !node->sample_barrier) {
    const StrSet lrels = rd::RelSet(node->kids[0]->relations);
    const StrSet rrels = rd::RelSet(node->kids[1]->relations);
    for (const Expr& c : SplitConjuncts(*node->expr.predicate)) {
      if (const auto lr = match_cross_eq(c, lrels, rrels)) {
        rw += PropagateEquiFilterIntoSubtree(
            m, node->kids[0], node->kids[1], lr->first, lr->second,
            node->branch_local, /*require_safe_dst_ops=*/true, props);
      }
    }
  }

  if (node->expr.operation == LO::kJoin && node->expr.join_type == 0 &&
      rd::HasPred(node->expr)) {
    // Only prune redundant equalities on non-base joins so untagged base joins
    // preserve HasCanonicalStoredJoinPred for EnumerateJoinGroup. When a child
    // subtree already carries inner-join predicates, keep distinct cross-side
    // edges (so transitive edges synthesized for DP-Hyp are not ping-ponged)
    // while still dropping exact/mirrored duplicates and constrained self-eqs.
    if (!node->is_base_group) {
      const bool preserve_cross_edges =
          node->kids.size() == 2 && (SubtreeHasInnerJoinPred(*node->kids[0]) ||
                                     SubtreeHasInnerJoinPred(*node->kids[1]));
      const auto conjs = SplitConjuncts(*node->expr.predicate);
      if (conjs.size() >= 2) {
        std::unordered_map<Str, Str> parent;
        StrSet constrained;
        StrSet seen_pairs;
        auto root = [&](auto& self, const Str& x) -> Str {
          auto it = parent.find(x);
          return (it == parent.end() || it->second == x)
                     ? x
                     : (it->second = self(self, it->second));
        };
        // SQL `=` is not reflexive on NULL/NaN; keep self-eq unless
        // constrained.
        auto unite = [&](const Str& a, const Str& b) {
          if (a == b) {
            return constrained.insert(a).second;
          }
          const Str pair_key = a <= b ? (a + '\0' + b) : (b + '\0' + a);
          if (!seen_pairs.insert(pair_key).second) {
            return false;
          }
          const Str ra = root(root, a), rb = root(root, b);
          constrained.insert(a);
          constrained.insert(b);
          if (ra != rb) {
            parent[ra] = rb;
            return true;
          }
          return preserve_cross_edges;
        };
        std::vector<Expr> kept;
        kept.reserve(conjs.size());
        bool removed = false;
        for (const Expr& c : conjs) {
          const auto eq = rd::MatchColEq(c);
          if (eq && rd::ColumnsProvenSameEcType(m, eq->first, eq->second) &&
              !unite(eq->first.ToString(), eq->second.ToString())) {
            removed = true;
          } else {
            kept.push_back(c);
          }
        }
        if (removed && !kept.empty()) {
          node->expr.predicate = rd::Canon(kept);
          ++rw;
          props.Invalidate();
        }
      }
    }
  }

  // Synthesize missing transitive equi-join edges once at the root of each
  // maximal pure-inner join block so DP-Hyp can explore dimension-to-dimension
  // join orders directly.
  if (self_pure_inner && !parent_is_pure_inner) {
    if (const size_t syn = SynthesizeTransitiveInnerJoinEdges(m, *node);
        syn > 0) {
      rw += syn;
      props.Invalidate();
    }
  }

  // infer_filter_from_equivalence_class
  if (node->expr.operation == LO::kSelection && node->kids.size() == 1 &&
      rd::HasPred(node->expr)) {
    const auto& ecs = props.Get(*node->kids[0]).equivalence_classes;
    if (!ecs.empty()) {
      std::unordered_map<Str, size_t> nodes;
      std::vector<Str> names;
      std::vector<size_t> parent;
      const auto root = [&](size_t n) {
        while (parent[n] != n) {
          n = parent[n] = parent[parent[n]];
        }
        return n;
      };
      const auto id_of = [&](const Str& s) {
        const auto [it, ins] = nodes.emplace(s, parent.size());
        if (ins) {
          names.push_back(s);
          parent.push_back(parent.size());
        }
        return it->second;
      };
      for (const auto& ec : ecs) {
        if (ec.size() < 2) {
          continue;
        }
        StrVec sorted(ec.begin(), ec.end());
        rg::sort(sorted);
        const Col c0(sorted[0]);
        // Require the entire class to share one exact EC type so two compatible
        // columns can never be bridged through a lossy or untyped member.
        if (!rg::all_of(sorted, [&](const Str& s) {
              return rd::ColumnsProvenSameEcType(m, c0, Col(s));
            })) {
          continue;
        }
        const size_t first = id_of(sorted[0]);
        for (size_t j = 1; j < sorted.size(); ++j) {
          const size_t ri = root(first);
          const size_t rj = root(id_of(sorted[j]));
          if (ri != rj) {
            parent[ri] = rj;
          }
        }
      }
      if (!names.empty()) {
        StrVec sorted_names = names;
        rg::sort(sorted_names);
        auto existing = SplitConjuncts(*node->expr.predicate);
        StrSet known;
        for (const Expr& x : existing) {
          if (x) {
            known.insert(rd::ExpressionIdentity(x));
          }
        }
        std::vector<Expr> inf;
        for (const Expr& c : existing) {
          rd::ForEachTransferableFilter(
              c, /*norm_eq_left=*/false,
              [&](const Col& col, bool, const auto& mk) {
                const Str cs = col.ToString();
                const auto it = nodes.find(cs);
                if (it == nodes.end()) {
                  return;
                }
                const size_t r = root(it->second);
                for (const Str& mem : sorted_names) {
                  if (mem == cs || root(nodes.at(mem)) != r) {
                    continue;
                  }
                  const Col to(mem);
                  if (!CanTransferConjunct(m, c, col, to)) {
                    continue;
                  }
                  Expr cand = mk(to);
                  if (!cand) {
                    continue;
                  }
                  const Str cand_id = rd::ExpressionIdentity(cand);
                  if (!known.insert(cand_id).second) {
                    continue;
                  }
                  if (!to.schema.empty()) {
                    if (NodePtr* slot =
                            LookupUniqueScanSlot(node->kids[0], to.schema);
                        slot != nullptr && *slot != nullptr &&
                        (*slot)->scan_filter) {
                      const bool on_scan = rg::any_of(
                          SplitConjuncts((*slot)->scan_filter),
                          [&](const Expr& sc) {
                            return sc && rd::ExpressionIdentity(sc) == cand_id;
                          });
                      if (on_scan) {
                        continue;
                      }
                    }
                  }
                  inf.push_back(std::move(cand));
                }
              });
        }
        if (!inf.empty()) {
          ReserveGeometric(existing, inf.size());
          existing.insert(existing.end(), std::make_move_iterator(inf.begin()),
                          std::make_move_iterator(inf.end()));
          node->expr.predicate = CombineConjuncts(existing);
          node->is_base_group = false;
          ++rw;
          props.Invalidate();
        }
      }
    }
  }
  return rw;
}

// ============================================================================
// Pass 8: simplify_projections (3 rules)
// ============================================================================

bool CanMergeProjections(const Memo& m, const LE& outer, const LE& inner) {
  std::vector<uint8_t> in_safe(inner.target_list.size(), 0);
  bool all_in_safe = true;
  for (size_t i = 0; i < inner.target_list.size(); ++i) {
    const bool s =
        inner.target_list[i].expression &&
        rd::SafePlannerExpression(m, inner.target_list[i].expression);
    in_safe[i] = s ? 1U : 0U;
    all_in_safe = all_in_safe && s;
  }
  if (all_in_safe) {
    return true;
  }
  // Any volatile or potentially-throwing inner output may only be merged when
  // every such output is evaluated strictly (not under a short-circuiting or
  // conditional branch), exactly once, in its original left-to-right order, and
  // before any volatile or potentially-throwing outer operation (preserving
  // evaluation count and first-error order).
  const auto advance = [&](size_t from) {
    while (from < in_safe.size() && in_safe[from] != 0) {
      ++from;
    }
    return from;
  };
  size_t next_unsafe = advance(0);
  bool seen_outer_unsafe = false;
  bool order_ok = true;
  const auto outer_safe = [&](const Expr& x) {
    const auto rw = rd::RewriteThroughOutputs(x, inner.target_list);
    return rw.has_value() && rd::SafePlannerExpression(m, *rw);
  };
  auto visit = [&](auto& self, const Expr& x, bool strict) -> void {
    if (!order_ok || !x) {
      order_ok = false;
      return;
    }
    if (rd::IsCol(x)) {
      const auto it = rg::find_if(inner.target_list, [&](const NE& o) {
        return rd::OutputMatchesColumn(o, rd::ColOf(x));
      });
      if (it == inner.target_list.end()) {
        return;
      }
      if (rg::find_if(it + 1, inner.target_list.end(), [&](const NE& o) {
            return rd::OutputMatchesColumn(o, rd::ColOf(x));
          }) != inner.target_list.end()) {
        order_ok = false;
        return;
      }
      const auto idx = static_cast<size_t>(it - inner.target_list.begin());
      if (in_safe[idx] == 0) {
        if (!strict || seen_outer_unsafe || idx != next_unsafe) {
          order_ok = false;
          return;
        }
        next_unsafe = advance(idx + 1);
      }
      return;
    }
    if (x->Type() == TT::kConstantValue) {
      return;
    }
    if (x->Type() == TT::kUnaryExp) {
      const auto& u = x->AsUnaryExpression();
      self(self, u.Child(), strict);
      if (!rd::OneOf(u.Op(), UO::kIsNull, UO::kIsNotNull) && !outer_safe(x)) {
        seen_outer_unsafe = true;
      }
      return;
    }
    if (x->Type() == TT::kBinaryExp) {
      const auto& bin = x->AsBinaryExpression();
      const bool sc = rd::OneOf(bin.Op(), BO::kAnd, BO::kOr);
      self(self, bin.Left(), strict);
      if (sc && !outer_safe(x)) {
        seen_outer_unsafe = true;
      }
      self(self, bin.Right(), strict && !sc);
      if (!outer_safe(x)) {
        seen_outer_unsafe = true;
      }
      return;
    }
    for (const Expr& ch : ExpressionChildren(x)) {
      self(self, ch, false);
    }
    if (!outer_safe(x)) {
      seen_outer_unsafe = true;
    }
  };
  for (const NE& out : outer.target_list) {
    visit(visit, out.expression, true);
    if (!order_ok) {
      return false;
    }
  }
  return next_unsafe == in_safe.size();
}

size_t MergeProjectionChild(const Memo& m, NodePtr& node) {
  if (!node || node->expr.operation != LO::kProjection ||
      node->kids.size() != 1) {
    return 0;
  }
  size_t rw = 0;
  while (node->kids[0]->expr.operation == LO::kProjection &&
         node->kids[0]->kids.size() == 1 &&
         CanMergeProjections(m, node->expr, node->kids[0]->expr)) {
    TVec comp;
    comp.reserve(node->expr.target_list.size());
    bool ok = true;
    for (const NE& out : node->expr.target_list) {
      auto mapped = rd::RewriteThroughOutputs(out.expression,
                                              node->kids[0]->expr.target_list);
      if (!mapped) {
        ok = false;
        break;
      }
      Str out_name = out.name;
      if (out_name.empty() && rd::IsCol(out.expression) &&
          (!rd::IsCol(*mapped) ||
           !IdentifierEquals(rd::ColOf(*mapped).name,
                             rd::ColOf(out.expression).name))) {
        out_name = rd::ColOf(out.expression).name;
      }
      comp.emplace_back(std::move(out_name), std::move(*mapped));
    }
    if (!ok || comp.empty()) {
      break;
    }
    NodePtr inner = std::move(node->kids[0]);
    node->expr.target_list = std::move(comp);
    PropagateFlags(*node, inner->branch_local, inner->sample_barrier);
    node->kids[0] = std::move(inner->kids[0]);
    node->is_base_group = false;
    ++rw;
  }
  return rw;
}

size_t MergeAdjacentProjectionsRec(
    const Memo& m, NodePtr& node) {  // NOLINT(misc-no-recursion)
  if (!node || node->expr.operation == LO::kEmpty) {
    return 0;
  }
  size_t rw = 0;
  for (auto& kid : node->kids) {
    rw += MergeAdjacentProjectionsRec(m, kid);
  }
  rw += MergeProjectionChild(m, node);
  return rw;
}

// True when `n` is a tree of base-table scans combined only by filters and
// joins. Every column such a tree emits is already narrowed by the scan
// projections (`BuildLogicalScanProjections`) and by join output pruning, so a
// bare pass-through projection above it prunes nothing and only adds a
// pipeline operator between the scan/probe source and the consuming sink.
bool IsFilteredBaseJoinTree(const LogicalNode& n,  // NOLINT(misc-no-recursion)
                            size_t depth = 0) {
  if (depth > 64 || n.sample_barrier) {
    return false;
  }
  switch (n.expr.operation) {
    case LO::kScan:
      return n.kids.empty();
    case LO::kSelection:
    case LO::kJoin:
    case LO::kOuterJoin:
    case LO::kSemiJoin:
    case LO::kAntiJoin:
    case LO::kCrossJoin:
      if (n.kids.empty() || !n.expr.target_list.empty() ||
          n.expr.output_schema.ColumnCount() != 0) {
        return false;
      }
      return rg::all_of(n.kids, [&](const NodePtr& k) {
        return k != nullptr && IsFilteredBaseJoinTree(*k, depth + 1);
      });
    default:
      return false;
  }
}

size_t SimplifyProjectionsRec(const Memo& m,
                              NodePtr& node) {  // NOLINT(misc-no-recursion)
  if (!node || node->expr.operation == LO::kEmpty) {
    return 0;
  }
  size_t rw = 0;
  for (auto& kid : node->kids) {
    rw += SimplifyProjectionsRec(m, kid);
  }
  // agg_avg_from_sum_count (#ch-sumcount):
  // When a kProjection sits over a kAggregation that computes SUM(x),
  // COUNT(x), and AVG(x) on the exact same pure INT64/DOUBLE expression `x`,
  // derive AVG(x) in the projection as
  //   CASE WHEN cnt = 0 THEN NULL ELSE CAST(sum AS DOUBLE) / CAST(cnt AS
  //   DOUBLE) END
  // and drop the duplicate AVG(x) aggregate from kAggregation.
  if (node->expr.operation == LO::kProjection && node->kids.size() == 1 &&
      node->kids[0] && node->kids[0]->expr.operation == LO::kAggregation &&
      !node->sample_barrier && !node->kids[0]->sample_barrier &&
      node->kids[0]->expr.target_list.size() >= 3 &&
      node->kids[0]->expr.output_schema.ColumnCount() == 0) {
    LogicalNode& agg = *node->kids[0];
    auto simple_arg_key = [&](const NE& ne, AT* kind_out) -> Str {
      if (ne.name.empty() || !ne.expression ||
          ne.expression->Type() != TT::kAggregateExp) {
        return {};
      }
      const auto& a = ne.expression->AsAggregateExpression();
      if (!rd::OneOf(a.GetType(), AT::kSum, AT::kCount, AT::kAvg) ||
          a.Distinct() || a.HasWhereFilter() || a.NeedsGroupContext() ||
          a.GetPartialMode() != PartialAggMode::kNone ||
          a.GetNullHandling() != NullHandling::kDefault ||
          a.SecondaryArg() != nullptr || !a.TrailingArgs().empty() ||
          !a.Child() ||
          (rd::IsCol(a.Child()) && rd::ColOf(a.Child()).name == "*") ||
          !rd::SafePlannerExpression(m, a.Child())) {
        return {};
      }
      // Only rewrite when the argument is a known INT64 or DOUBLE column so
      // AVG(x)'s result type is unambiguously DOUBLE.
      if (!rd::IsCol(a.Child())) {
        return {};
      }
      const Column* cm = rd::LookupMemoCol(m, rd::ColOf(a.Child()));
      if (cm == nullptr || !rd::OneOf(cm->Type(), VT::kInt64, VT::kDouble)) {
        return {};
      }
      *kind_out = a.GetType();
      return rd::ExpressionIdentity(a.Child());
    };
    struct SumCnt {
      Str sum_name;
      Str cnt_name;
    };
    std::unordered_map<Str, SumCnt> by_arg;
    for (const NE& ne : agg.expr.target_list) {
      AT k = AT::kCount;
      Str key = simple_arg_key(ne, &k);
      if (key.empty()) {
        continue;
      }
      if (k == AT::kSum && by_arg[key].sum_name.empty()) {
        by_arg[key].sum_name = ne.name;
      } else if (k == AT::kCount && by_arg[key].cnt_name.empty()) {
        by_arg[key].cnt_name = ne.name;
      }
    }
    StrSet having_cols;
    if (rd::HasPred(agg.expr)) {
      for (const Col& hc : (*agg.expr.predicate)->TouchedColumns()) {
        having_cols.insert(AsciiToLower(hc.name));
      }
    }
    std::unordered_map<Str, Expr> avg_repl;
    std::vector<bool> drop_idx(agg.expr.target_list.size(), false);
    for (size_t i = 0; i < agg.expr.target_list.size(); ++i) {
      const NE& ne = agg.expr.target_list[i];
      AT k = AT::kCount;
      Str key = simple_arg_key(ne, &k);
      if (key.empty() || k != AT::kAvg) {
        continue;
      }
      if (having_cols.contains(AsciiToLower(ne.name))) {
        continue;
      }
      const auto it = by_arg.find(key);
      if (it == by_arg.end() || it->second.sum_name.empty() ||
          it->second.cnt_name.empty()) {
        continue;
      }
      Expr sum_ref = ColumnValueExp(Col("", it->second.sum_name));
      Expr cnt_ref = ColumnValueExp(Col("", it->second.cnt_name));
      Expr is_zero = BinaryExpressionExp(cnt_ref, BO::kEquals,
                                         ConstantValueExp(Value(int64_t{0})));
      Expr num = std::make_shared<CastExpression>(std::move(sum_ref), "DOUBLE");
      Expr den = std::make_shared<CastExpression>(std::move(cnt_ref), "DOUBLE");
      Expr ratio =
          BinaryExpressionExp(std::move(num), BO::kDivide, std::move(den));
      std::vector<std::pair<Expr, Expr>> whens;
      whens.emplace_back(std::move(is_zero), ConstantValueExp(Value()));
      Expr repl =
          std::make_shared<CaseExpression>(std::move(whens), std::move(ratio));
      avg_repl.emplace(AsciiToLower(ne.name), std::move(repl));
      drop_idx[i] = true;
    }
    if (!avg_repl.empty()) {
      auto subst_avg = [&](auto&& self, const Expr& cur) -> Expr {
        if (!cur) {
          return cur;
        }
        if (cur->Type() == TT::kColumnValue) {
          const Col& c = rd::ColOf(cur);
          if (c.schema.empty()) {
            if (const auto it = avg_repl.find(AsciiToLower(c.name));
                it != avg_repl.end()) {
              return it->second;
            }
          }
          return cur;
        }
        auto kids = ExpressionChildren(cur);
        if (kids.empty()) {
          return cur;
        }
        bool ch = false;
        for (Expr& k : kids) {
          Expr nk = self(self, k);
          if (nk != k) {
            k = std::move(nk);
            ch = true;
          }
        }
        return ch ? WithExpressionChildren(cur, std::move(kids)) : cur;
      };
      for (NE& pne : node->expr.target_list) {
        if (pne.expression) {
          pne.expression = subst_avg(subst_avg, pne.expression);
        }
      }
      TVec kept;
      kept.reserve(agg.expr.target_list.size());
      for (size_t i = 0; i < agg.expr.target_list.size(); ++i) {
        if (!drop_idx[i]) {
          kept.push_back(std::move(agg.expr.target_list[i]));
        }
      }
      agg.expr.target_list = std::move(kept);
      agg.is_base_group = false;
      node->is_base_group = false;
      ++rw;
    }
  }
  // Prune unused bare pass-through columns from a kProjection sitting beneath
  // kAggregation (optionally separated by kSelection filters), e.g. wide
  // pass-through lists emitted by decorr_agg_proj.
  if (node->expr.operation == LO::kAggregation && node->kids.size() == 1 &&
      node->kids[0]) {
    LogicalNode* cur = node->kids[0].get();
    std::vector<const Expr*> sel_preds;
    while (cur != nullptr && cur->expr.operation == LO::kSelection &&
           cur->kids.size() == 1 && cur->kids[0] &&
           cur->expr.target_list.empty() &&
           cur->expr.output_schema.ColumnCount() == 0) {
      if (rd::HasPred(cur->expr)) {
        sel_preds.push_back(&*cur->expr.predicate);
      }
      cur = cur->kids[0].get();
    }
    if (cur != nullptr && cur->expr.operation == LO::kProjection &&
        cur->kids.size() == 1 && cur->expr.target_list.size() > 1 &&
        cur->expr.output_schema.ColumnCount() == 0) {
      const LE& agg = node->expr;
      const TVec& ptl = cur->expr.target_list;
      std::vector<bool> keep(ptl.size(), false);
      size_t kept = 0;
      for (size_t i = 0; i < ptl.size(); ++i) {
        if (!rd::IsCol(ptl[i].expression)) {
          keep[i] = true;
          ++kept;
        }
      }
      bool ok = true;
      const auto mark_col = [&](const Col& c, bool skip_agg_alias) {
        if (c.name.empty() || c.name == "*") {
          return;
        }
        if (skip_agg_alias && rg::any_of(agg.target_list, [&](const NE& t) {
              return !t.name.empty() && rd::ContainsAggregate(t.expression) &&
                     (t.name == c.ToString() ||
                      (c.schema.empty() && IdentifierEquals(t.name, c.name)));
            })) {
          return;
        }
        bool matched = false;
        for (size_t i = 0; i < ptl.size(); ++i) {
          const NE& ne = ptl[i];
          const bool name_hit =
              !ne.name.empty() &&
              (ne.name == c.ToString() ||
               (c.schema.empty() && IdentifierEquals(ne.name, c.name)));
          const bool col_hit =
              rd::IsCol(ne.expression) &&
              (rd::ColOf(ne.expression) == c ||
               (c.schema.empty() &&
                IdentifierEquals(rd::ColOf(ne.expression).name, c.name)));
          if (name_hit || col_hit) {
            if (!keep[i]) {
              keep[i] = true;
              ++kept;
            }
            matched = true;
          }
        }
        if (!matched) {
          ok = false;
        }
      };
      const auto mark_expr = [&](const Expr& e, bool skip_agg_alias) {
        if (!e || !ok) {
          return;
        }
        if (ExpressionContainsQuery(e)) {
          ok = false;
          return;
        }
        for (const Col& c : e->TouchedColumns()) {
          mark_col(c, skip_agg_alias);
          if (!ok) {
            return;
          }
        }
      };
      for (const Expr& e : agg.grouping_sets) {
        mark_expr(e, false);
      }
      for (const Expr& e : agg.partition_by) {
        mark_expr(e, false);
      }
      for (const NE& t : agg.target_list) {
        mark_expr(t.expression, false);
      }
      if (rd::HasPred(agg)) {
        mark_expr(*agg.predicate, true);
      }
      for (const Expr* sp : sel_preds) {
        mark_expr(*sp, false);
      }
      if (ok && kept > 0 && kept < ptl.size()) {
        TVec narrowed;
        narrowed.reserve(kept);
        for (size_t i = 0; i < ptl.size(); ++i) {
          if (keep[i]) {
            narrowed.push_back(ptl[i]);
          }
        }
        cur->expr.target_list = std::move(narrowed);
        cur->is_base_group = false;
        ++rw;
      }
    }
  }
  if (node->expr.operation != LO::kProjection || node->kids.size() != 1) {
    return rw;
  }

  // merge_projections
  rw += MergeProjectionChild(m, node);

  LogicalNode& child = *node->kids[0];

  // push_projection_through_aggregation
  if (child.expr.operation == LO::kAggregation && child.kids.size() == 1 &&
      !node->expr.target_list.empty() &&
      (child.rbo_flags & kRboProjBelowAggPushed) == 0 &&
      !child.kids[0]->tag_hint.starts_with("proj_below_agg:") &&
      !IsFilteredBaseJoinTree(*child.kids[0]) &&
      rg::all_of(node->expr.target_list,
                 [](const NE& t) { return rd::IsCol(t.expression); })) {
    const LE& agg = child.expr;
    const StrVec& arels = child.kids[0]->relations;
    bool having_ok = true;
    if (rd::HasPred(agg)) {
      const auto& schemas = m.GetTableSchemas();
      for (const Col& c : (*agg.predicate)->TouchedColumns()) {
        if (c.name == "*") {
          continue;
        }
        const bool is_agg_alias = rg::any_of(agg.target_list, [&](const NE& t) {
          return !t.name.empty() && rd::ContainsAggregate(t.expression) &&
                 (t.name == c.ToString() ||
                  (c.schema.empty() && IdentifierEquals(t.name, c.name)));
        });
        if (is_agg_alias) {
          having_ok = false;
          break;
        }
        if (!schemas.empty()) {
          const bool resolved =
              !c.schema.empty()
                  ? (rd::LookupMemoCol(m, c) != nullptr)
                  : rg::any_of(arels, [&](const Str& r) {
                      return rd::LookupMemoCol(m, Col(r, c.name)) != nullptr;
                    });
          if (!resolved) {
            having_ok = false;
            break;
          }
        }
      }
    }
    if (having_ok) {
      std::unordered_set<Col> needed;
      const auto collect = [&](const Expr& x) {
        if (x) {
          for (const Col& c : x->TouchedColumns()) {
            if (c.name != "*") {
              needed.insert(c);
            }
          }
        }
      };
      rg::for_each(agg.grouping_sets, collect);
      rg::for_each(agg.partition_by, collect);
      for (const NE& t : agg.target_list) {
        collect(t.expression);
      }
      if (rd::HasPred(agg)) {
        collect(*agg.predicate);
      }
      StrSet anti_rels;
      CollectDirectAntiRightRels(*child.kids[0], &anti_rels);
      const bool touches_anti = rg::any_of(needed, [&](const Col& c) {
        return !c.schema.empty() && anti_rels.contains(c.schema);
      });
      if (!needed.empty() && !touches_anti) {
        std::vector<Col> sorted(needed.begin(), needed.end());
        rg::sort(sorted, [](const Col& x, const Col& y) {
          return x.schema != y.schema ? x.schema < y.schema : x.name < y.name;
        });
        TVec below;
        below.reserve(sorted.size());
        for (const Col& c : sorted) {
          below.emplace_back("", ColumnValueExp(c));
        }
        const bool bl = node->branch_local || child.branch_local;
        NodePtr pb = MakeUnaryLogicalNode(
            rd::MakeLE(LO::kProjection, {}, {}, std::move(below)),
            std::move(child.kids[0]), "proj_below_agg:");
        pb->branch_local = pb->branch_local || bl;
        child.kids[0] = std::move(pb);
        child.rbo_flags |= kRboProjBelowAggPushed;
        child.is_base_group = false;
        return rw + 1;
      }
    }
  }

  // push_projection_through_union
  if (child.expr.operation == LO::kUnionAll && !child.kids.empty()) {
    const auto names = NodeUnionOutputNames(m, child);
    std::vector<TVec> branch_tls;
    branch_tls.reserve(child.kids.size());
    bool ok = true;
    for (const NodePtr& k : child.kids) {
      TVec tl = node->expr.target_list;
      if (names) {
        const auto bo = NodeOutputColumns(m, *k);
        if (!bo || bo->size() != names->size()) {
          ok = false;
          break;
        }
        for (NE& t : tl) {
          const Str fallback_name = t.name.empty() && rd::IsCol(t.expression)
                                        ? rd::ColOf(t.expression).name
                                        : Str{};
          auto rm =
              rd::RemapUnionExprToBranch(t.expression, *names, *bo, false);
          if (!rm) {
            ok = false;
            break;
          }
          if (t.name.empty() && !fallback_name.empty()) {
            t.name = fallback_name;
          }
          t.expression = std::move(*rm);
        }
        if (!ok) {
          break;
        }
      }
      branch_tls.push_back(std::move(tl));
    }
    if (ok) {
      const bool bl = node->branch_local;
      const bool sb = node->sample_barrier;
      Schema out_sc = std::move(node->expr.output_schema);
      NodePtr setop = std::move(node->kids[0]);
      for (size_t i = 0; i < setop->kids.size(); ++i) {
        NodePtr p = MakeUnaryLogicalNode(
            rd::MakeLE(LO::kProjection, {}, {}, std::move(branch_tls[i])),
            std::move(setop->kids[i]), "setop-projection:");
        p->branch_local = p->branch_local || bl;
        setop->kids[i] = std::move(p);
      }
      setop->expr.output_schema = std::move(out_sc);
      setop->is_base_group = false;
      PropagateFlags(*setop, bl, sb);
      node = std::move(setop);
      return rw + 1;
    }
  }
  return rw;
}

// ============================================================================
// One-sided expression equi-join promotion (`col_a = expr(b)`)
// ============================================================================

struct EquiSideCol {
  Col col{};
  std::optional<Column> meta{};
  std::optional<int64_t> min_int{};
};

// Recovers proven signed-INT64 lower bounds (e.g. RANK()/ROW_NUMBER() >= 1)
// across pure, positional physical Plan wrappers for materialized/derived CTE
// leaves (LO::kDerivedPlan).
std::optional<int64_t> PlanOutputColMinInt(
    const PlanBase* plan, size_t col_idx,  // NOLINT(misc-no-recursion)
    size_t depth = 0) {
  if (plan == nullptr || depth > 32) {
    return std::nullopt;
  }
  const Schema& sc = plan->GetSchema();
  if (col_idx >= sc.ColumnCount()) {
    return std::nullopt;
  }
  const Column& out_col = sc.GetColumn(col_idx);
  if (out_col.Type() != VT::kInt64 || out_col.IsUnsigned() ||
      out_col.IsBool()) {
    return std::nullopt;
  }
  const auto same_int = [&](const Column& src_col) {
    return src_col.Type() == out_col.Type() &&
           src_col.IsUnsigned() == out_col.IsUnsigned() &&
           src_col.IsBool() == out_col.IsBool() &&
           src_col.IntegerBits() == out_col.IntegerBits();
  };
  const PlanKind kind = plan->NodeKind();
  if (rd::OneOf(kind, PlanKind::kRelationRename, PlanKind::kSelection,
                PlanKind::kLimit, PlanKind::kSort, PlanKind::kIncrementalSort,
                PlanKind::kTopN, PlanKind::kDistinct,
                PlanKind::kSortDistinct)) {
    const auto kids = plan->PlanChildren();
    if (kids.size() != 1 || kids[0] == nullptr) {
      return std::nullopt;
    }
    const Schema& csc = kids[0]->GetSchema();
    if (col_idx >= csc.ColumnCount() || !same_int(csc.GetColumn(col_idx))) {
      return std::nullopt;
    }
    return PlanOutputColMinInt(kids[0], col_idx, depth + 1);
  }
  if (kind == PlanKind::kProjection) {
    const auto* proj = static_cast<const ProjectionPlan*>(plan);
    const auto& cols = proj->Columns();
    if (col_idx >= cols.size() || !cols[col_idx].expression ||
        !rd::IsCol(cols[col_idx].expression) || !proj->GetSource()) {
      return std::nullopt;
    }
    const Schema& csc = proj->GetSource()->GetSchema();
    const int off = csc.Offset(rd::ColOf(cols[col_idx].expression));
    if (off < 0 || std::cmp_greater_equal(off, csc.ColumnCount()) ||
        !same_int(csc.GetColumn(static_cast<size_t>(off)))) {
      return std::nullopt;
    }
    return PlanOutputColMinInt(proj->GetSource().get(),
                               static_cast<size_t>(off), depth + 1);
  }
  if (kind == PlanKind::kWindow) {
    const auto* win = static_cast<const WindowPlan*>(plan);
    if (!win->GetSource()) {
      return std::nullopt;
    }
    const Schema& csc = win->GetSource()->GetSchema();
    if (col_idx < csc.ColumnCount()) {
      return same_int(csc.GetColumn(col_idx))
                 ? PlanOutputColMinInt(win->GetSource().get(), col_idx,
                                       depth + 1)
                 : std::nullopt;
    }
    const size_t widx = col_idx - csc.ColumnCount();
    const auto& wouts = win->WindowOutputs();
    if (widx >= wouts.size() || !wouts[widx].expression ||
        wouts[widx].expression->Type() != TT::kWindowFunctionExp) {
      return std::nullopt;
    }
    const auto& call = wouts[widx].expression->AsWindowFunctionCallExpression();
    const Str fn = AsciiToUpper(call.function);
    if (rd::OneOf(SV(fn), "ROW_NUMBER", "RANK", "DENSE_RANK", "NTILE") &&
        call.where_filter == nullptr && !call.distinct && !call.ignore_nulls) {
      return int64_t{1};
    }
  }
  return std::nullopt;
}

std::optional<std::vector<EquiSideCol>> CollectEquiSideCols(
    const Memo& m, const LogicalNode& node,  // NOLINT(misc-no-recursion)
    const CteBodyMap& cte_bodies, size_t depth = 0) {
  if (depth > 32) {
    return std::nullopt;
  }
  const auto from_schema = [](const Schema& sc, SV def_schema) {
    std::vector<EquiSideCol> out;
    out.reserve(sc.ColumnCount());
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      Column cm = sc.GetColumn(i);
      Col cn = cm.Name();
      if (!def_schema.empty()) {
        cn.schema = Str(def_schema);
        cm.Name() = cn;
      }
      out.push_back(EquiSideCol{.col = std::move(cn), .meta = std::move(cm)});
    }
    return out;
  };
  const auto find_unique = [](const std::vector<EquiSideCol>& cols,
                              const Col& target) -> const EquiSideCol* {
    if (target.name.empty() || target.name == "*") {
      return nullptr;
    }
    const EquiSideCol* hit = nullptr;
    for (const EquiSideCol& ec : cols) {
      const bool ok = target.schema.empty()
                          ? IdentifierEquals(ec.col.name, target.name)
                          : (IdentifierEquals(ec.col.schema, target.schema) &&
                             IdentifierEquals(ec.col.name, target.name));
      if (!ok) {
        continue;
      }
      if (hit != nullptr) {
        return nullptr;
      }
      hit = &ec;
    }
    return hit;
  };

  const LE& e = node.expr;
  const LO op = e.operation;
  if (op == LO::kDummyScan) {
    return std::vector<EquiSideCol>{};
  }
  if ((op == LO::kScan || op == LO::kValues || op == LO::kDerivedPlan) &&
      node.relations.size() == 1) {
    const Str& rel = node.relations[0];
    std::optional<std::vector<EquiSideCol>> out;
    if (e.output_schema.ColumnCount() > 0) {
      out = from_schema(e.output_schema, rel);
    } else if (op == LO::kDerivedPlan && e.derived_plan != nullptr) {
      out = from_schema(e.derived_plan->GetSchema(), rel);
    } else {
      const auto& schemas = m.GetTableSchemas();
      if (const auto it = schemas.find(rel); it != schemas.end()) {
        out = from_schema(it->second, rel);
      }
    }
    if (out && op == LO::kDerivedPlan && e.derived_plan != nullptr &&
        e.derived_plan->GetSchema().ColumnCount() == out->size()) {
      const Schema& psc = e.derived_plan->GetSchema();
      for (size_t i = 0; i < out->size(); ++i) {
        const Column& pc = psc.GetColumn(i);
        if ((*out)[i].meta && pc.Type() == (*out)[i].meta->Type() &&
            pc.IsUnsigned() == (*out)[i].meta->IsUnsigned() &&
            pc.IsBool() == (*out)[i].meta->IsBool() &&
            pc.IntegerBits() == (*out)[i].meta->IntegerBits()) {
          (*out)[i].min_int =
              PlanOutputColMinInt(e.derived_plan.get(), i, /*depth=*/0);
        }
      }
    }
    return out;
  }
  if (op == LO::kCteAnchor && node.kids.size() == 2 && node.kids[1]) {
    if (node.kids[0] && node.kids[0]->expr.operation == LO::kCteProducer &&
        node.kids[0]->kids.size() == 1 && node.kids[0]->kids[0] &&
        e.cte_id != plan_ir::kInvalidCteId) {
      const auto* meta = m.Ctes().Find(e.cte_id);
      if (meta == nullptr || !meta->is_recursive) {
        CteBodyMap inner = cte_bodies;
        inner[e.cte_id] = node.kids[0]->kids[0].get();
        return CollectEquiSideCols(m, *node.kids[1], inner, depth + 1);
      }
    }
    return CollectEquiSideCols(m, *node.kids[1], cte_bodies, depth + 1);
  }
  if (op == LO::kCteConsumer) {
    const Str alias = node.relations.size() == 1
                          ? node.relations[0]
                          : (!e.table.empty() ? e.table : e.cte_name);
    const LogicalNode* body = nullptr;
    if (node.kids.size() == 1 && node.kids[0]) {
      body = node.kids[0].get();
    } else if (node.kids.empty() && e.cte_id != plan_ir::kInvalidCteId) {
      if (const auto it = cte_bodies.find(e.cte_id); it != cte_bodies.end()) {
        body = it->second;
      }
    }
    auto child = body != nullptr
                     ? CollectEquiSideCols(m, *body, cte_bodies, depth + 1)
                     : std::nullopt;
    const auto apply_schema = [&](const Schema& sc) {
      auto out = from_schema(sc, alias);
      if (child && child->size() == out.size()) {
        for (size_t i = 0; i < out.size(); ++i) {
          const EquiSideCol& src = (*child)[i];
          if (src.min_int.has_value() && src.meta && out[i].meta &&
              out[i].meta->Type() == src.meta->Type() &&
              out[i].meta->IsUnsigned() == src.meta->IsUnsigned() &&
              out[i].meta->IsBool() == src.meta->IsBool() &&
              out[i].meta->IntegerBits() == src.meta->IntegerBits()) {
            out[i].min_int = src.min_int;
          }
        }
      }
      return out;
    };
    if (e.output_schema.ColumnCount() > 0) {
      return apply_schema(e.output_schema);
    }
    if (child) {
      if (!alias.empty()) {
        for (EquiSideCol& c : *child) {
          c.col.schema = alias;
          if (c.meta) {
            c.meta->Name().schema = alias;
          }
        }
      }
      return child;
    }
    if (node.kids.empty() && node.relations.size() == 1) {
      const auto& schemas = m.GetTableSchemas();
      if (const auto it = schemas.find(node.relations[0]);
          it != schemas.end()) {
        return apply_schema(it->second);
      }
    }
    return std::nullopt;
  }
  if ((op == LO::kSelection || op == LO::kSort || op == LO::kTopN ||
       op == LO::kLimit || (op == LO::kDistinct && e.target_list.empty())) &&
      node.kids.size() == 1 && node.kids[0] &&
      e.output_schema.ColumnCount() == 0) {
    return CollectEquiSideCols(m, *node.kids[0], cte_bodies, depth + 1);
  }
  if (op == LO::kProjection && node.kids.size() == 1 && node.kids[0] &&
      !e.target_list.empty() &&
      (e.output_schema.ColumnCount() == 0 ||
       e.output_schema.ColumnCount() == e.target_list.size())) {
    const auto child =
        CollectEquiSideCols(m, *node.kids[0], cte_bodies, depth + 1);
    const bool has_out_sc = e.output_schema.ColumnCount() > 0;
    if (!child) {
      return has_out_sc ? std::optional(from_schema(e.output_schema, {}))
                        : std::nullopt;
    }
    std::vector<EquiSideCol> out;
    out.reserve(e.target_list.size());
    for (size_t i = 0; i < e.target_list.size(); ++i) {
      const NE& ne = e.target_list[i];
      if (!ne.expression) {
        return std::nullopt;
      }
      EquiSideCol item;
      const EquiSideCol* src = nullptr;
      if (ne.name.empty()) {
        if (!rd::IsCol(ne.expression)) {
          return std::nullopt;
        }
        item.col = rd::ColOf(ne.expression);
        src = find_unique(*child, item.col);
        if (src != nullptr) {
          item.col = src->col;
          item.meta = src->meta;
          item.min_int = src->min_int;
        }
      } else {
        item.col = Col(ne.name);
        if (rd::IsCol(ne.expression)) {
          src = find_unique(*child, rd::ColOf(ne.expression));
          if (src != nullptr) {
            if (src->meta) {
              item.meta = src->meta->Projected(item.col);
            }
            item.min_int = src->min_int;
          }
        }
      }
      if (!item.meta && rd::IsCol(ne.expression)) {
        if (const Column* mc = rd::LookupMemoCol(m, rd::ColOf(ne.expression))) {
          item.meta = mc->Projected(item.col);
        }
      }
      if (has_out_sc) {
        const Column& oc = e.output_schema.GetColumn(i);
        if (!oc.Name().name.empty()) {
          item.col = oc.Name();
        }
        if (oc.Type() != VT::kNull) {
          if (item.min_int.has_value() &&
              (src == nullptr || !src->meta || oc.Type() != src->meta->Type() ||
               oc.IsUnsigned() != src->meta->IsUnsigned() ||
               oc.IsBool() != src->meta->IsBool() ||
               oc.IntegerBits() != src->meta->IntegerBits())) {
            item.min_int.reset();
          }
          item.meta = oc;
        }
      }
      out.push_back(std::move(item));
    }
    return out;
  }
  if (op == LO::kAggregation && node.kids.size() == 1 && node.kids[0]) {
    if (e.output_schema.ColumnCount() > 0) {
      return from_schema(e.output_schema, {});
    }
    const auto child =
        CollectEquiSideCols(m, *node.kids[0], cte_bodies, depth + 1);
    const auto& gkeys =
        e.grouping_sets.empty() ? e.partition_by : e.grouping_sets;
    const bool has_agg = rg::any_of(e.target_list, [](const NE& t) {
      return t.expression && rd::ContainsAggregate(t.expression);
    });
    const auto lookup_meta = [&](const Col& ec, const Col& out_name,
                                 bool keep_min, EquiSideCol* dst) {
      if (child) {
        if (const EquiSideCol* src = find_unique(*child, ec)) {
          if (src->meta) {
            dst->meta = src->meta->Projected(out_name);
          }
          if (keep_min) {
            dst->min_int = src->min_int;
          }
        }
      }
      if (!dst->meta) {
        if (const Column* mc = rd::LookupMemoCol(m, ec)) {
          dst->meta = mc->Projected(out_name);
        }
      }
    };
    if (!has_agg) {
      // Mirrors ImplAggregation's key-only DistinctPlan(targets) path.
      if (gkeys.empty() || e.target_list.empty() ||
          (e.predicate && *e.predicate) || !child) {
        return std::nullopt;
      }
      StrSet gset;
      for (const Expr& k : gkeys) {
        if (!k) {
          return std::nullopt;
        }
        gset.insert(k->ToString());
      }
      StrSet tset;
      std::vector<EquiSideCol> out;
      out.reserve(e.target_list.size());
      for (const NE& ne : e.target_list) {
        if (!ne.expression) {
          return std::nullopt;
        }
        tset.insert(ne.expression->ToString());
        EquiSideCol item;
        if (ne.name.empty()) {
          if (!rd::IsCol(ne.expression)) {
            return std::nullopt;
          }
          item.col = rd::ColOf(ne.expression);
          if (const EquiSideCol* src = find_unique(*child, item.col)) {
            item.col = src->col;
            item.meta = src->meta;
            item.min_int = src->min_int;
          }
        } else {
          item.col = Col("", ne.name);
        }
        if (rd::IsCol(ne.expression)) {
          lookup_meta(rd::ColOf(ne.expression), item.col, /*keep_min=*/true,
                      &item);
        }
        out.push_back(std::move(item));
      }
      return gset == tset ? std::optional(std::move(out)) : std::nullopt;
    }
    // Mirrors ImplAggregation + AggregationPlan::GenerateSchema(): group keys
    // first, followed by target_list aggregate outputs.
    std::vector<EquiSideCol> out;
    out.reserve(gkeys.size() + e.target_list.size());
    for (size_t i = 0; i < gkeys.size(); ++i) {
      const Expr& k = gkeys[i];
      if (!k) {
        return std::nullopt;
      }
      EquiSideCol item;
      if (rd::IsCol(k)) {
        const Col& ec = rd::ColOf(k);
        if (ec.name.empty() || ec.name == "*") {
          return std::nullopt;
        }
        item.col = ec;
        lookup_meta(ec, item.col, /*keep_min=*/true, &item);
      } else {
        item.col = Col("", "group_key_" + std::to_string(i));
      }
      out.push_back(std::move(item));
    }
    const bool grouped = !gkeys.empty();
    for (const NE& ne : e.target_list) {
      if (!ne.expression || ne.name.empty()) {
        return std::nullopt;
      }
      EquiSideCol item{.col = Col("", ne.name)};
      if (rd::IsCol(ne.expression)) {
        lookup_meta(rd::ColOf(ne.expression), item.col, grouped, &item);
      } else if (ne.expression->Type() == TT::kAggregateExp) {
        const auto& agg = ne.expression->AsAggregateExpression();
        if (agg.GetPartialMode() == PartialAggMode::kNone) {
          if (agg.GetType() == AT::kCount) {
            item.meta = Column(item.col, VT::kInt64);
            item.min_int = int64_t{0};
          } else if (agg.GetType() == AT::kAnyValue && agg.Child() &&
                     rd::IsCol(agg.Child())) {
            lookup_meta(rd::ColOf(agg.Child()), item.col, grouped, &item);
          }
        }
      }
      out.push_back(std::move(item));
    }
    return out;
  }
  if (op == LO::kWindow && node.kids.size() == 1 && node.kids[0] &&
      e.output_schema.ColumnCount() == 0) {
    auto out = CollectEquiSideCols(m, *node.kids[0], cte_bodies, depth + 1);
    if (!out) {
      return std::nullopt;
    }
    for (const NE& ne : e.target_list) {
      if (ne.name.empty() || !ne.expression) {
        return std::nullopt;
      }
      EquiSideCol item{.col = Col(ne.name)};
      if (ne.expression->Type() == TT::kWindowFunctionExp) {
        const auto& call = ne.expression->AsWindowFunctionCallExpression();
        const Str fn = AsciiToUpper(call.function);
        if (rd::OneOf(SV(fn), "ROW_NUMBER", "RANK", "DENSE_RANK", "NTILE") &&
            call.where_filter == nullptr && !call.distinct &&
            !call.ignore_nulls) {
          item.meta = Column(item.col, VT::kInt64);
          item.min_int = int64_t{1};
        }
      }
      out->push_back(std::move(item));
    }
    return out;
  }
  if (rd::OneOf(op, LO::kJoin, LO::kCrossJoin, LO::kOuterJoin) &&
      node.kids.size() == 2 && node.kids[0] && node.kids[1] &&
      e.target_list.empty() && e.output_schema.ColumnCount() == 0 &&
      (op != LO::kJoin || e.join_type == 0)) {
    auto lhs = CollectEquiSideCols(m, *node.kids[0], cte_bodies, depth + 1);
    auto rhs = CollectEquiSideCols(m, *node.kids[1], cte_bodies, depth + 1);
    if (!lhs || !rhs) {
      return std::nullopt;
    }
    const bool null_lhs = op == LO::kOuterJoin && e.join_type != 0;
    const bool null_rhs = op == LO::kOuterJoin && e.join_type != 1;
    if (null_lhs) {
      for (EquiSideCol& c : *lhs) {
        c.min_int.reset();
        if (c.meta) {
          c.meta->SetNotNull(false);
        }
      }
    }
    if (null_rhs) {
      for (EquiSideCol& c : *rhs) {
        c.min_int.reset();
        if (c.meta) {
          c.meta->SetNotNull(false);
        }
      }
    }
    lhs->insert(lhs->end(), std::make_move_iterator(rhs->begin()),
                std::make_move_iterator(rhs->end()));
    return lhs;
  }
  if (rd::OneOf(op, LO::kSemiJoin, LO::kAntiJoin) && node.kids.size() == 2 &&
      node.kids[0] && e.target_list.empty() &&
      e.output_schema.ColumnCount() == 0) {
    return CollectEquiSideCols(m, *node.kids[0], cte_bodies, depth + 1);
  }
  return std::nullopt;
}

bool EquiSideColsLossless(const std::vector<EquiSideCol>& cols) {
  StrSet seen_full;
  StrSet seen_bare;
  std::vector<Str> unqual;
  seen_full.reserve(cols.size());
  seen_bare.reserve(cols.size());
  for (const EquiSideCol& ec : cols) {
    if (ec.col.name.empty() || ec.col.name == "*") {
      return false;
    }
    const Str full = AsciiToLower(ec.col.ToString());
    if (!seen_full.insert(full).second) {
      return false;
    }
    const Str bare = AsciiToLower(ec.col.name);
    if (ec.col.schema.empty()) {
      if (seen_bare.contains(bare)) {
        return false;
      }
      unqual.push_back(bare);
    }
    seen_bare.insert(bare);
  }
  for (const Str& u : unqual) {
    if (rg::count_if(cols, [&](const EquiSideCol& ec) {
          return AsciiToLower(ec.col.name) == u;
        }) != 1) {
      return false;
    }
  }
  return true;
}

bool IsPromotableScalarKeyMeta(const Column& c) {
  if (c.IsBool() || c.IsUnsigned() || c.IsVector() ||
      c.GetCollation() != static_cast<uint8_t>(Collation::kNone)) {
    return false;
  }
  return rd::OneOf(c.Type(), VT::kInt64, VT::kDouble, VT::kNumeric,
                   VT::kVarChar, VT::kBytes, VT::kDate, VT::kTimestamp,
                   VT::kDatetime, VT::kTime);
}

VT StaticExprValueTypeForProj(const Expr& expr, const Schema& sc) {
  try {
    switch (expr->ResultType(sc).GetType()) {
      case TT::kInteger:
      case TT::kBigInt:
        return VT::kInt64;
      case TT::kDouble:
        return VT::kDouble;
      case TT::kNumeric:
        return VT::kNumeric;
      case TT::kVarChar:
        return VT::kVarChar;
      case TT::kBytes:
        return VT::kBytes;
      case TT::kDate:
        return VT::kDate;
      case TT::kTimestamp:
        return VT::kTimestamp;
      case TT::kDatetime:
        return VT::kDatetime;
      case TT::kTime:
        return VT::kTime;
      default:
        return VT::kNull;
    }
  } catch (const std::exception&) {
    return VT::kNull;
  }
}

bool IsOverflowSafeSignedIntAddSub(
    const Memo& m, const Expr& expr, const LogicalNode& side_node,
    const std::vector<EquiSideCol>& side_cols,
    const std::function<std::optional<size_t>(const Col&)>& resolve_side_idx,
    const CteBodyMap& cte_bodies) {
  if (!expr || expr->Type() != TT::kBinaryExp) {
    return false;
  }
  const auto& bin = expr->AsBinaryExpression();
  if (!rd::OneOf(bin.Op(), BO::kAdd, BO::kSubtract)) {
    return false;
  }
  const bool is_sub = bin.Op() == BO::kSubtract;
  const bool fwd = rd::IsCol(bin.Left()) && rd::IsConst(bin.Right());
  const bool rev = !is_sub && rd::IsConst(bin.Left()) && rd::IsCol(bin.Right());
  if (!fwd && !rev) {
    return false;
  }
  const Col& bcol = rd::ColOf(fwd ? bin.Left() : bin.Right());
  const Value& cv = rd::ValOf(fwd ? bin.Right() : bin.Left());
  if (cv.IsNull() || cv.type != VT::kInt64 || cv.IsUnsigned()) {
    return false;
  }
  const auto idx = resolve_side_idx(bcol);
  if (!idx || !side_cols[*idx].meta) {
    return false;
  }
  const Column& bmeta = *side_cols[*idx].meta;
  if (bmeta.Type() != VT::kInt64 || bmeta.IsUnsigned() || bmeta.IsBool()) {
    return false;
  }
  const int64_t c = cv.value.int_value;
  if (c == 0) {
    return true;
  }
  constexpr int64_t kMin = std::numeric_limits<int64_t>::min();
  constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
  int64_t lo = kMin;
  int64_t hi = kMax;
  if (bmeta.IntegerBits() == 8 || bmeta.IntegerBits() == 16 ||
      bmeta.IntegerBits() == 32) {
    const int64_t half = int64_t{1} << (bmeta.IntegerBits() - 1);
    lo = -half;
    hi = half - 1;
  }
  if (side_cols[*idx].min_int.has_value()) {
    lo = std::max(lo, *side_cols[*idx].min_int);
  }
  const auto fits = [&]() {
    if (!is_sub) {
      return c > 0 ? (hi <= kMax - c) : (lo >= kMin - c);
    }
    if (c > 0) {
      return lo >= kMin + c;
    }
    // For c == kMin, kMax + kMin == -1, so b - kMin fits iff b <= -1.
    return hi <= kMax + c;
  };
  if (fits()) {
    return true;
  }
  // Check pulled-up SargSet bounds on `bcol` from `side_node` (e.g. WHERE
  // predicates pushed onto the child subtree), also unwrapping inlined or
  // anchor-backed kCteConsumer wrappers via strict positional column mapping.
  const auto resolve_in_scope = [](const std::vector<EquiSideCol>& cols,
                                   const Col& qcol) -> std::optional<size_t> {
    if (qcol.name.empty() || qcol.name == "*") {
      return std::nullopt;
    }
    std::optional<size_t> hit;
    for (size_t i = 0; i < cols.size(); ++i) {
      const Col& ec = cols[i].col;
      const bool ok = qcol.schema.empty()
                          ? IdentifierEquals(ec.name, qcol.name)
                          : (IdentifierEquals(ec.schema, qcol.schema) &&
                             IdentifierEquals(ec.name, qcol.name));
      if (!ok) {
        continue;
      }
      if (hit.has_value()) {
        return std::nullopt;
      }
      hit = i;
    }
    return hit;
  };
  const auto bare_name_unique = [](const std::vector<EquiSideCol>& cols,
                                   SV name) -> bool {
    return rg::count_if(cols, [&](const EquiSideCol& ec) {
             return IdentifierEquals(ec.col.name, name);
           }) == 1;
  };
  const auto same_int_domain = [](const Column& a, const Column& b) {
    return a.Type() == b.Type() && a.IsUnsigned() == b.IsUnsigned() &&
           a.IsBool() == b.IsBool() && a.IntegerBits() == b.IntegerBits();
  };
  std::optional<SargSet> combined;
  const auto absorb_pulled = [&](const LogicalNode& root, const Col& want_col,
                                 const std::vector<EquiSideCol>& scope_cols) {
    if (want_col.name.empty() || want_col.name == "*") {
      return;
    }
    std::vector<Expr> pulled;
    PulledColMetas metas;
    CollectPulledUpPredicates(m, root, &pulled, 0, &metas);
    const auto meta_of = [&](const Col& qcol) -> const Column* {
      if (const auto qi = resolve_in_scope(scope_cols, qcol);
          qi && scope_cols[*qi].meta) {
        return &*scope_cols[*qi].meta;
      }
      return ResolvePulledColMeta(m, metas, qcol);
    };
    const bool unique_bare = bare_name_unique(scope_cols, want_col.name);
    for (const Expr& pe : pulled) {
      const auto at = ParseColumnSargPredicate(pe, meta_of);
      if (!at || at->domain.type != VT::kInt64 || at->domain.is_unsigned ||
          !IdentifierEquals(at->column.name, want_col.name)) {
        continue;
      }
      const bool schema_ok =
          (at->column.schema.empty() && unique_bare) ||
          (want_col.schema.empty() && unique_bare) ||
          IdentifierEquals(at->column.schema, want_col.schema) ||
          (root.expr.operation == LO::kScan && !root.expr.table.empty() &&
           IdentifierEquals(at->column.schema, root.expr.table));
      if (!schema_ok) {
        continue;
      }
      combined = combined ? SargSet::Intersect(*combined, at->set) : at->set;
    }
  };
  const size_t cur_idx = *idx;
  const std::vector<EquiSideCol>* cur_cols = &side_cols;
  std::optional<std::vector<EquiSideCol>> owned_cols;
  absorb_pulled(side_node, (*cur_cols)[cur_idx].col, *cur_cols);
  const LogicalNode* pull_root = &side_node;
  for (size_t hops = 0; hops < 8 && pull_root != nullptr; ++hops) {
    if (pull_root->sample_barrier) {
      break;
    }
    const LogicalNode* next = nullptr;
    if (pull_root->expr.operation == LO::kCteConsumer) {
      if (pull_root->kids.size() == 1 && pull_root->kids[0]) {
        next = pull_root->kids[0].get();
      } else if (pull_root->kids.empty() &&
                 pull_root->expr.cte_id != plan_ir::kInvalidCteId) {
        if (const auto it = cte_bodies.find(pull_root->expr.cte_id);
            it != cte_bodies.end()) {
          next = it->second;
        }
      }
    }
    if (next == nullptr) {
      break;
    }
    auto next_cols = CollectEquiSideCols(m, *next, cte_bodies);
    if (!next_cols || next_cols->size() != cur_cols->size() ||
        cur_idx >= next_cols->size()) {
      break;
    }
    const EquiSideCol& mapped = (*next_cols)[cur_idx];
    if (mapped.col.name.empty() || mapped.col.name == "*" || !mapped.meta ||
        !same_int_domain(*mapped.meta, bmeta) ||
        !resolve_in_scope(*next_cols, mapped.col).has_value() ||
        (mapped.col.schema.empty() &&
         !bare_name_unique(*next_cols, mapped.col.name))) {
      break;
    }
    owned_cols = std::move(next_cols);
    cur_cols = &*owned_cols;
    pull_root = next;
    absorb_pulled(*pull_root, (*cur_cols)[cur_idx].col, *cur_cols);
  }
  if (combined && !combined->IsEmpty()) {
    const auto& ivs = combined->Intervals();
    if (ivs.front().lo) {
      int64_t lv = ivs.front().lo->value.value.int_value;
      if (!ivs.front().lo->inclusive && lv < kMax) {
        ++lv;
      }
      lo = std::max(lo, lv);
    }
    if (ivs.back().hi) {
      int64_t hv = ivs.back().hi->value.value.int_value;
      if (!ivs.back().hi->inclusive && hv > kMin) {
        --hv;
      }
      hi = std::min(hi, hv);
    }
  }
  return fits();
}

bool IsSafeSignedIntArithFunc(const Expr& expr, const Schema& sc) {
  if (!expr || expr->Type() != TT::kFunctionCallExp) {
    return false;
  }
  const auto& fn = expr->AsFunctionCallExpression();
  const Str name = AsciiToLower(fn.FuncName());
  if (!rd::OneOf(SV(name), "safe_add", "safe_subtract", "safe_multiply") ||
      fn.Args().size() != 2) {
    return false;
  }
  for (const Expr& arg : fn.Args()) {
    if (!arg || ContainsParameterSlot(arg)) {
      return false;
    }
    const EffectSummary eff = SummarizeEffects(arg, &sc);
    if (!eff.IsPure() || eff.may_throw) {
      return false;
    }
    if (StaticExprValueTypeForProj(arg, sc) != VT::kInt64) {
      return false;
    }
    if (arg->Type() == TT::kConstantValue && rd::ValOf(arg).IsUnsigned()) {
      return false;
    }
  }
  return true;
}

size_t PromoteOneSidedExprEquiJoinRec(
    const Memo& m, NodePtr& node,  // NOLINT(misc-no-recursion)
    size_t* seq, CteBodyMap* cte_bodies) {
  if (!node || node->expr.operation == LO::kEmpty || node->sample_barrier) {
    return 0;
  }
  size_t rw = 0;
  if (node->expr.operation == LO::kCteAnchor && node->kids.size() == 2 &&
      node->kids[0] && node->kids[0]->expr.operation == LO::kCteProducer &&
      node->kids[0]->kids.size() == 1 && node->kids[0]->kids[0] &&
      node->expr.cte_id != plan_ir::kInvalidCteId) {
    rw += PromoteOneSidedExprEquiJoinRec(m, node->kids[0], seq, cte_bodies);
    const plan_ir::CteId cid = node->expr.cte_id;
    const auto* meta = m.Ctes().Find(cid);
    const bool register_body = (meta == nullptr || !meta->is_recursive) &&
                               node->kids[0]->kids.size() == 1 &&
                               node->kids[0]->kids[0] != nullptr;
    const auto prev = cte_bodies->find(cid);
    const bool had_prev = prev != cte_bodies->end();
    const LogicalNode* prev_ptr = had_prev ? prev->second : nullptr;
    if (register_body) {
      (*cte_bodies)[cid] = node->kids[0]->kids[0].get();
    }
    rw += PromoteOneSidedExprEquiJoinRec(m, node->kids[1], seq, cte_bodies);
    if (register_body) {
      if (had_prev) {
        (*cte_bodies)[cid] = prev_ptr;
      } else {
        cte_bodies->erase(cid);
      }
    }
    return rw;
  }
  for (auto& kid : node->kids) {
    rw += PromoteOneSidedExprEquiJoinRec(m, kid, seq, cte_bodies);
  }
  if (node->kids.size() != 2 || !node->kids[0] || !node->kids[1] ||
      !rd::HasPred(node->expr) || !node->expr.target_list.empty() ||
      node->expr.output_schema.ColumnCount() != 0 ||
      node->kids[0]->sample_barrier || node->kids[1]->sample_barrier ||
      node->kids[0]->expr.operation == LO::kEmpty ||
      node->kids[1]->expr.operation == LO::kEmpty) {
    return rw;
  }
  const LO op = node->expr.operation;
  const uint8_t jt = node->expr.join_type;
  bool allow_lhs = false;
  bool allow_rhs = false;
  bool is_inner = false;
  bool emits_rhs = true;
  if (op == LO::kJoin && jt == 0) {
    allow_lhs = true;
    allow_rhs = true;
    is_inner = true;
  } else if (op == LO::kOuterJoin && jt == 0) {
    // Only pre-project on the preserved side of an outer join to avoid
    // NULL-supplying-side hazards.
    allow_lhs = true;
  } else if (op == LO::kOuterJoin && jt == 1) {
    allow_rhs = true;
  } else if (op == LO::kSemiJoin || (op == LO::kAntiJoin && jt == 0)) {
    allow_lhs = true;
    allow_rhs = true;
    emits_rhs = false;
  } else {
    return rw;
  }

  const auto is_eq_bin = [](const Expr& c) {
    return c && c->Type() == TT::kBinaryExp &&
           c->AsBinaryExpression().Op() == BO::kEquals;
  };
  auto conjs = SplitConjuncts(*node->expr.predicate);
  const auto has_candidate = rg::any_of(conjs, [&](const Expr& c) {
    if (!is_eq_bin(c)) {
      return false;
    }
    const auto& b = c->AsBinaryExpression();
    return b.Left() && b.Right() &&
           (rd::IsCol(b.Left()) != rd::IsCol(b.Right()));
  });
  if (!has_candidate) {
    return rw;
  }

  const auto lhs_cols_opt = CollectEquiSideCols(m, *node->kids[0], *cte_bodies);
  const auto rhs_cols_opt = CollectEquiSideCols(m, *node->kids[1], *cte_bodies);
  if (!lhs_cols_opt || !rhs_cols_opt) {
    return rw;
  }
  const auto& lhs_cols = *lhs_cols_opt;
  const auto& rhs_cols = *rhs_cols_opt;
  if (!EquiSideColsLossless(lhs_cols) || !EquiSideColsLossless(rhs_cols)) {
    return rw;
  }
  std::vector<EquiSideCol> emitted_cols = lhs_cols;
  if (emits_rhs) {
    emitted_cols.insert(emitted_cols.end(), rhs_cols.begin(), rhs_cols.end());
    if (!EquiSideColsLossless(emitted_cols)) {
      return rw;
    }
  }

  const auto resolve_in = [](const std::vector<EquiSideCol>& cols,
                             const Col& target) -> std::optional<size_t> {
    if (target.name.empty() || target.name == "*") {
      return std::nullopt;
    }
    std::optional<size_t> hit;
    for (size_t i = 0; i < cols.size(); ++i) {
      const Col& ec = cols[i].col;
      const bool ok = target.schema.empty()
                          ? IdentifierEquals(ec.name, target.name)
                          : (IdentifierEquals(ec.schema, target.schema) &&
                             IdentifierEquals(ec.name, target.name));
      if (!ok) {
        continue;
      }
      if (hit.has_value()) {
        return std::nullopt;
      }
      hit = i;
    }
    return hit;
  };
  const auto resolve_lhs = [&](const Col& c) {
    return resolve_in(lhs_cols, c);
  };
  const auto resolve_rhs = [&](const Col& c) {
    return resolve_in(rhs_cols, c);
  };

  StrSet used_names;
  CollectBareOutputNames(*node, &used_names);
  for (const EquiSideCol& ec : lhs_cols) {
    used_names.insert(AsciiToLower(ec.col.name));
  }
  for (const EquiSideCol& ec : rhs_cols) {
    used_names.insert(AsciiToLower(ec.col.name));
  }
  const auto alloc_syn = [&]() -> Str {
    while (true) {
      Str name = "$ejk_" + std::to_string((*seq)++);
      if (used_names.insert(AsciiToLower(name)).second) {
        return name;
      }
    }
  };

  std::vector<NE> added_lhs;
  std::vector<NE> added_rhs;
  size_t promoted = 0;
  for (Expr& conj : conjs) {
    bool did_promote = false;
    if (is_eq_bin(conj)) {
      const auto& b = conj->AsBinaryExpression();
      const bool col_left = rd::IsCol(b.Left()) && !rd::IsCol(b.Right());
      const bool col_right = !rd::IsCol(b.Left()) && rd::IsCol(b.Right());
      if (col_left || col_right) {
        const Expr& col_e = col_left ? b.Left() : b.Right();
        const Expr& expr_e = col_left ? b.Right() : b.Left();
        const Col& acol = rd::ColOf(col_e);
        const auto al = resolve_lhs(acol);
        const auto ar = resolve_rhs(acol);
        if (al.has_value() != ar.has_value() && expr_e &&
            !ContainsParameterSlot(expr_e) && !ContainsVolatileCall(expr_e) &&
            !ExpressionContainsQuery(expr_e) &&
            !rd::ContainsAggregate(expr_e) &&
            !rd::TreeContainsWindowCall(expr_e) &&
            CollationOfExpression(col_e) == Collation::kNone &&
            CollationOfExpression(expr_e) == Collation::kNone) {
          const bool expr_on_rhs = al.has_value();
          if ((expr_on_rhs && allow_rhs) || (!expr_on_rhs && allow_lhs)) {
            const auto& a_cols = expr_on_rhs ? lhs_cols : rhs_cols;
            const auto& b_cols = expr_on_rhs ? rhs_cols : lhs_cols;
            const size_t a_idx = expr_on_rhs ? *al : *ar;
            const auto resolve_a = [&](const Col& c) {
              return expr_on_rhs ? resolve_lhs(c) : resolve_rhs(c);
            };
            const auto resolve_b = [&](const Col& c) {
              return expr_on_rhs ? resolve_rhs(c) : resolve_lhs(c);
            };
            const LogicalNode& b_node = *node->kids[expr_on_rhs ? 1 : 0];
            if (a_cols[a_idx].meta &&
                IsPromotableScalarKeyMeta(*a_cols[a_idx].meta) &&
                !ExprHasNonBinaryCollation(m, b_node.relations, expr_e)) {
              const auto touched = expr_e->TouchedColumns();
              std::vector<Column> b_sc_cols;
              StrSet b_sc_seen;
              bool b_ok = !touched.empty();
              for (const Col& tc : touched) {
                const auto bi = resolve_b(tc);
                const auto ai = resolve_a(tc);
                if (!bi || ai.has_value() || !b_cols[*bi].meta ||
                    !IsPromotableScalarKeyMeta(*b_cols[*bi].meta)) {
                  b_ok = false;
                  break;
                }
                const Str key = AsciiToLower(b_cols[*bi].col.ToString());
                if (b_sc_seen.insert(key).second) {
                  b_sc_cols.push_back(*b_cols[*bi].meta);
                }
              }
              if (b_ok) {
                const Schema b_sc("", std::move(b_sc_cols));
                const VT want_vt = a_cols[a_idx].meta->Type();
                const VT got_vt = StaticExprValueTypeForProj(expr_e, b_sc);
                if (got_vt == want_vt && got_vt != VT::kNull) {
                  const EffectSummary eff = SummarizeEffects(expr_e, &b_sc);
                  bool expr_safe = eff.IsPure() && !eff.may_throw;
                  if (!expr_safe && want_vt == VT::kInt64) {
                    expr_safe =
                        IsSafeSignedIntArithFunc(expr_e, b_sc) ||
                        IsOverflowSafeSignedIntAddSub(m, expr_e, b_node, b_cols,
                                                      resolve_b, *cte_bodies);
                  }
                  // Reject expressions containing unsigned/collated/json
                  // literals, CASTs outside signed uncollated promotable
                  // scalars (e.g. UINT*, BOOL, JSON, BIGNUMERIC, composites),
                  // nested COLLATE(...) calls, boolean value branches, or
                  // constant sub-expressions that evaluate to
                  // unsigned/collated/json values (ProjectionPlan::CalcSchema
                  // constructs signed, binary output columns for expressions).
                  if (expr_safe) {
                    const auto is_signed_scalar_cast_target = [](SV tn) {
                      return rd::OneOf(
                          tn, "INT64", "INT32", "INT16", "INT8", "INTEGER",
                          "BIGINT", "SMALLINT", "TINYINT", "FLOAT64", "FLOAT32",
                          "DOUBLE", "NUMERIC", "DECIMAL", "STRING", "BYTES",
                          "DATE", "TIMESTAMP", "DATETIME", "TIME");
                    };
                    auto value_branch_may_be_bool =
                        [](auto&& self, const Expr& cur, size_t depth) -> bool {
                      if (!cur || depth > 128) {
                        return true;
                      }
                      const TT tt = cur->Type();
                      if (tt == TT::kInExp) {
                        return true;
                      }
                      if (tt == TT::kUnaryExp) {
                        return rd::OneOf(cur->AsUnaryExpression().Op(),
                                         UO::kNot, UO::kIsNull, UO::kIsNotNull,
                                         UO::kIsTrue, UO::kIsNotTrue,
                                         UO::kIsFalse, UO::kIsNotFalse);
                      }
                      if (tt == TT::kBinaryExp) {
                        const BO bop = cur->AsBinaryExpression().Op();
                        return IsRelationalComparison(bop) ||
                               rd::OneOf(bop, BO::kIsDistinctFrom,
                                         BO::kIsNotDistinctFrom, BO::kAnd,
                                         BO::kOr, BO::kLike);
                      }
                      if (tt == TT::kCaseExp) {
                        const auto& ce = cur->AsCaseExpression();
                        return rg::any_of(ce.when_clauses_,
                                          [&](const auto& w) {
                                            return self(self, w.second,
                                                        depth + 1);
                                          }) ||
                               (ce.else_clause_ &&
                                self(self, ce.else_clause_, depth + 1));
                      }
                      if (tt == TT::kFunctionCallExp) {
                        const auto& fn = cur->AsFunctionCallExpression();
                        const Str name = AsciiToLower(fn.FuncName());
                        if (rd::OneOf(SV(name), "is_nan", "is_inf",
                                      "starts_with", "ends_with", "iserror",
                                      "regexp_contains", "contains_substr",
                                      "logical_and", "logical_or")) {
                          return true;
                        }
                        if (rd::OneOf(SV(name), "coalesce", "ifnull",
                                      "iferror")) {
                          return rg::any_of(fn.Args(), [&](const Expr& a) {
                            return self(self, a, depth + 1);
                          });
                        }
                        if (name == "nullif" && !fn.Args().empty()) {
                          return self(self, fn.Args()[0], depth + 1);
                        }
                        if (name == "if" && fn.Args().size() >= 3) {
                          return self(self, fn.Args()[1], depth + 1) ||
                                 self(self, fn.Args()[2], depth + 1);
                        }
                      }
                      return false;
                    };
                    if (value_branch_may_be_bool(value_branch_may_be_bool,
                                                 expr_e, 0)) {
                      expr_safe = false;
                    }
                    std::vector<Expr> stack;
                    if (expr_safe) {
                      stack.push_back(expr_e);
                    }
                    const Row empty_row;
                    while (!stack.empty()) {
                      Expr cur = std::move(stack.back());
                      stack.pop_back();
                      if (!cur) {
                        continue;
                      }
                      const TT tt = cur->Type();
                      if (tt == TT::kConstantValue) {
                        const Value& cv = rd::ValOf(cur);
                        if (cv.IsUnsigned() ||
                            cv.Collation() !=
                                static_cast<uint8_t>(Collation::kNone) ||
                            cv.IsJson()) {
                          expr_safe = false;
                          break;
                        }
                        continue;
                      }
                      if (tt == TT::kCastExp) {
                        const Str tn = AsciiToUpper(
                            cur->AsCastExpression().TargetTypeName());
                        if (!is_signed_scalar_cast_target(tn)) {
                          expr_safe = false;
                          break;
                        }
                      }
                      if (tt == TT::kFunctionCallExp &&
                          AsciiToLower(
                              cur->AsFunctionCallExpression().FuncName()) ==
                              "collate") {
                        expr_safe = false;
                        break;
                      }
                      if (cur->TouchedColumns().empty() &&
                          !ContainsParameterSlot(cur) &&
                          !ContainsVolatileCall(cur) &&
                          !ExpressionContainsQuery(cur)) {
                        const auto ev = cur->TryEvaluate(empty_row, b_sc);
                        if (!ev.HasValue() || ev.Value().IsUnsigned() ||
                            ev.Value().Collation() !=
                                static_cast<uint8_t>(Collation::kNone) ||
                            ev.Value().IsJson()) {
                          expr_safe = false;
                          break;
                        }
                      }
                      for (const Expr& ch : ExpressionChildren(cur)) {
                        stack.push_back(ch);
                      }
                    }
                  }
                  if (expr_safe) {
                    const Str syn = alloc_syn();
                    (expr_on_rhs ? added_rhs : added_lhs)
                        .emplace_back(syn, expr_e);
                    const Expr syn_ref = ColumnValueExp(Col("", syn));
                    conj =
                        col_left
                            ? BinaryExpressionExp(col_e, BO::kEquals, syn_ref)
                            : BinaryExpressionExp(syn_ref, BO::kEquals, col_e);
                    ++promoted;
                    did_promote = true;
                  }
                }
              }
            }
          }
        }
      }
    }
    if (!is_inner && !did_promote &&
        (!conj || !rd::SafePlannerExpression(m, conj))) {
      break;
    }
  }
  if (promoted == 0) {
    return rw;
  }

  const auto wrap_side = [](NodePtr& kid, const std::vector<EquiSideCol>& cols,
                            std::vector<NE>& added, const char* tag) {
    if (added.empty()) {
      return;
    }
    TVec tl;
    tl.reserve(cols.size() + added.size());
    for (const EquiSideCol& ec : cols) {
      tl.emplace_back("", ColumnValueExp(ec.col));
    }
    for (NE& ne : added) {
      tl.push_back(std::move(ne));
    }
    const bool bl = kid->branch_local;
    NodePtr p =
        MakeUnaryLogicalNode(rd::MakeLE(LO::kProjection, {}, {}, std::move(tl)),
                             std::move(kid), tag);
    p->branch_local = bl;
    kid = std::move(p);
  };
  wrap_side(node->kids[0], lhs_cols, added_lhs, "ejk_lhs:");
  wrap_side(node->kids[1], rhs_cols, added_rhs, "ejk_rhs:");
  node->expr.predicate = CombineConjuncts(std::move(conjs));
  node->is_base_group = false;

  const bool need_outer_proj =
      !added_lhs.empty() || (!added_rhs.empty() && emits_rhs);
  if (need_outer_proj) {
    TVec outer_tl;
    outer_tl.reserve(emitted_cols.size());
    for (const EquiSideCol& ec : emitted_cols) {
      outer_tl.emplace_back("", ColumnValueExp(ec.col));
    }
    const bool bl = node->branch_local;
    const bool sb = node->sample_barrier;
    NodePtr wrapped = MakeUnaryLogicalNode(
        rd::MakeLE(LO::kProjection, {}, {}, std::move(outer_tl)),
        std::move(node), "ejk_outer:");
    PropagateFlags(*wrapped, bl, sb);
    node = std::move(wrapped);
  }
  return rw + promoted;
}

// ============================================================================
// Pass 9: simplify_aggregates (3 rules)
// ============================================================================

bool ScalarExtremumDom(VT t) {
  // Excludes kDouble because NaN breaks extremum bound equivalence.
  return rd::OneOf(t, VT::kInt64, VT::kDate, VT::kVarChar, VT::kTimestamp,
                   VT::kDatetime, VT::kTime, VT::kInterval);
}

// Resolves a column reference to its canonical `rel.col` key string for
// LogicalProperties uniqueness / FD queries when its equality semantics match
// exact binary equality (excludes kDouble -0.0/NaN and und:ci collation).
std::optional<Str> ResolveStrictKeyCol(const Memo& m, const LogicalNode& child,
                                       const Expr& e) {
  if (!rd::IsCol(e) || CollationOfExpression(e) != Collation::kNone) {
    return std::nullopt;
  }
  Col col = rd::ColOf(e);
  if (col.name.empty() || col.name == "*") {
    return std::nullopt;
  }
  if (col.schema.empty()) {
    if (child.relations.size() != 1) {
      return std::nullopt;
    }
    col.schema = child.relations[0];
  }
  const Column* meta = rd::LookupMemoCol(m, col);
  if (!IsReflexiveScalarEqColumn(meta) ||
      meta->GetCollation() ==
          static_cast<uint8_t>(Collation::kCaseInsensitive)) {
    return std::nullopt;
  }
  return col.ToString();
}

bool SameColCI(Col c, const Col& target_col, const Str& child_single_rel) {
  if (c.schema.empty() && !child_single_rel.empty()) {
    c.schema = child_single_rel;
  }
  return IdentifierEquals(c.schema, target_col.schema) &&
         IdentifierEquals(c.name, target_col.name);
}

Expr ReplaceColInExpr(const Expr& e,  // NOLINT(misc-no-recursion)
                      const Col& target_col, const Str& child_single_rel,
                      const Expr& replacement) {
  if (!e) {
    return e;
  }
  if (rd::IsCol(e)) {
    if (SameColCI(rd::ColOf(e), target_col, child_single_rel)) {
      return replacement;
    }
    return e;
  }
  auto kids = ExpressionChildren(e);
  if (kids.empty()) {
    return e;
  }
  bool changed = false;
  for (Expr& ch : kids) {
    Expr rw = ReplaceColInExpr(ch, target_col, child_single_rel, replacement);
    if (rw.get() != ch.get()) {
      changed = true;
    }
    ch = std::move(rw);
  }
  return changed ? WithExpressionChildren(e, std::move(kids)) : e;
}

bool ExprRefsTargetCol(const Expr& e, const Col& target_col,
                       const Str& child_single_rel) {
  if (!e) {
    return false;
  }
  for (const Col& c : e->TouchedColumns()) {
    if (c.name == "*" || SameColCI(c, target_col, child_single_rel)) {
      return true;
    }
  }
  return false;
}

bool ExprHasBareColName(const Expr& e, SV col_name) {
  if (!e) {
    return false;
  }
  return rg::any_of(e->TouchedColumns(), [&](const Col& c) {
    return c.name == "*" ||
           (c.schema.empty() && IdentifierEquals(c.name, col_name));
  });
}

bool ExprRefsColOutsideAgg(const Expr& e,  // NOLINT(misc-no-recursion)
                           const Col& target_col, const Str& child_single_rel) {
  if (!e || e->Type() == TT::kAggregateExp) {
    return false;
  }
  if (rd::IsCol(e)) {
    const Col& c = rd::ColOf(e);
    if (c.name == "*") {
      return true;
    }
    if (child_single_rel.empty() && c.schema.empty() &&
        IdentifierEquals(c.name, target_col.name)) {
      return true;
    }
    return SameColCI(c, target_col, child_single_rel);
  }
  auto kids = ExpressionChildren(e);
  if (kids.empty() && ExpressionContainsQuery(e)) {
    return true;
  }
  return rg::any_of(kids, [&](const Expr& ch) {
    return ExprRefsColOutsideAgg(ch, target_col, child_single_rel);
  });
}

std::optional<Expr> FoldSingleRowAggregate(const Memo& m,
                                           const LogicalNode& child,
                                           const LP& lp,
                                           const AggregateExpression& a) {
  if (!rd::SimpleAgg(a) || a.GetNullHandling() != NullHandling::kDefault ||
      !a.ArrayElementSqlType().empty()) {
    return std::nullopt;
  }
  const Expr& arg = a.Child();
  if (arg && (ContainsVolatileCall(arg) || ExpressionContainsQuery(arg))) {
    return std::nullopt;
  }
  const bool arg_is_star = arg && rd::IsCol(arg) && rd::ColOf(arg).name == "*";
  switch (a.GetType()) {
    case AT::kMin:
    case AT::kMax:
    case AT::kAnyValue:
      return (arg && !arg_is_star) ? std::optional<Expr>(arg) : std::nullopt;
    case AT::kSum: {
      if (!arg || arg_is_star || !rd::IsCol(arg)) {
        return std::nullopt;
      }
      Col c = rd::ColOf(arg);
      if (c.schema.empty() && child.relations.size() == 1) {
        c.schema = child.relations[0];
      }
      const Column* meta = rd::LookupMemoCol(m, c);
      if (meta == nullptr) {
        return std::nullopt;
      }
      const bool exact_sum_type =
          (meta->Type() == VT::kInt64 && meta->IntegerBits() == 64 &&
           !meta->IsBool()) ||
          (meta->Type() == VT::kDouble && !meta->IsFloat32()) ||
          (meta->Type() == VT::kNumeric &&
           meta->GetDeclaredNumericKind() != DeclaredNumericKind::kBigNumeric);
      return exact_sum_type ? std::optional<Expr>(arg) : std::nullopt;
    }
    case AT::kCount: {
      if (!arg || arg_is_star) {
        return ConstantValueExp(Value(int64_t{1}));
      }
      if (rd::IsCol(arg)) {
        Col c = rd::ColOf(arg);
        if (c.schema.empty() && child.relations.size() == 1) {
          c.schema = child.relations[0];
        }
        if (lp.IsNotNull(c.ToString())) {
          return ConstantValueExp(Value(int64_t{1}));
        }
      }
      return CaseExpressionExp({{UnaryExpressionExp(arg, UO::kIsNull),
                                 ConstantValueExp(Value(int64_t{0}))}},
                               ConstantValueExp(Value(int64_t{1})));
    }
    default:
      return std::nullopt;
  }
}

std::optional<Value> BranchConstantValueForCol(  // NOLINT(misc-no-recursion)
    const Memo& m, const LogicalNode& branch, size_t col_idx,
    size_t depth = 0) {
  if (depth > 16) {
    return std::nullopt;
  }
  const LO op = branch.expr.operation;
  if (rd::OneOf(op, LO::kSelection, LO::kSort, LO::kTopN, LO::kLimit,
                LO::kDistinct, LO::kCteConsumer) &&
      branch.kids.size() == 1 && branch.kids[0] != nullptr) {
    return BranchConstantValueForCol(m, *branch.kids[0], col_idx, depth + 1);
  }
  const auto trace_col = [&](const Expr& e,
                             const LogicalNode& child) -> std::optional<Value> {
    if (!e || ContainsParameterSlot(e)) {
      return std::nullopt;
    }
    if (rd::IsConst(e)) {
      return rd::ValOf(e);
    }
    if (!rd::IsCol(e)) {
      return std::nullopt;
    }
    const auto child_cols = NodeOutputColumns(m, child);
    if (!child_cols) {
      return std::nullopt;
    }
    const Col& col = rd::ColOf(e);
    std::optional<size_t> hit;
    for (size_t i = 0; i < child_cols->size(); ++i) {
      const NE& co = (*child_cols)[i];
      const Str cname = !co.name.empty() ? co.name
                                         : (rd::IsCol(co.expression)
                                                ? rd::ColOf(co.expression).name
                                                : Str{});
      if (!cname.empty() && IdentifierEquals(cname, col.name)) {
        if (hit.has_value()) {
          return std::nullopt;
        }
        hit = i;
      }
    }
    return hit ? BranchConstantValueForCol(m, child, *hit, depth + 1)
               : std::nullopt;
  };
  if (op == LO::kProjection && branch.kids.size() == 1 &&
      branch.kids[0] != nullptr && col_idx < branch.expr.target_list.size()) {
    return trace_col(branch.expr.target_list[col_idx].expression,
                     *branch.kids[0]);
  }
  if (op == LO::kAggregation && branch.kids.size() == 1 &&
      branch.kids[0] != nullptr) {
    const auto& gkeys = branch.expr.grouping_sets.empty()
                            ? branch.expr.partition_by
                            : branch.expr.grouping_sets;
    const bool has_agg = rg::any_of(branch.expr.target_list, [](const NE& t) {
      return t.expression && rd::ContainsAggregate(t.expression);
    });
    if (has_agg) {
      if (col_idx < gkeys.size()) {
        return trace_col(gkeys[col_idx], *branch.kids[0]);
      }
      return std::nullopt;
    }
    if (col_idx < branch.expr.target_list.size()) {
      return trace_col(branch.expr.target_list[col_idx].expression,
                       *branch.kids[0]);
    }
  }
  return std::nullopt;
}

bool HasDisjointBranchTags(const Memo& m, const std::vector<NodePtr>& kids,
                           size_t col_idx,
                           std::vector<Value>* out_tags = nullptr) {
  if (kids.size() < 2) {
    return false;
  }
  std::vector<Value> tags;
  tags.reserve(kids.size());
  for (const NodePtr& k : kids) {
    if (!k) {
      return false;
    }
    const auto v = BranchConstantValueForCol(m, *k, col_idx);
    if (!v || v->IsNull() || v->Collation() != 0 ||
        !ScalarExtremumDom(v->type) ||
        (!tags.empty() && (v->type != tags.front().type ||
                           v->IsUnsigned() != tags.front().IsUnsigned()))) {
      return false;
    }
    if (rg::any_of(tags, [&](const Value& prev) { return prev == *v; })) {
      return false;
    }
    tags.push_back(*v);
  }
  if (out_tags != nullptr) {
    *out_tags = std::move(tags);
  }
  return true;
}

// The row condition without which an aggregate target consumes nothing from
// a row: `AGG(...) FILTER (WHERE p)` -> `p`; a NULL-ignoring basic aggregate
// over `CASE WHEN p1 THEN x1 [WHEN p2 THEN x2 ...] [ELSE NULL] END` (also the
// normalized form of FILTER) -> `p1 OR p2 ...`. Every condition must be a pure
// non-throwing planner expression so evaluating it once below the aggregate
// neither adds nor hides errors. nullopt when the target may consume any row.
OptExpr AggregateRowCondition(const Memo& m, const Expr& e) {
  if (!e || e->Type() != TT::kAggregateExp) {
    return std::nullopt;
  }
  const auto& a = e->AsAggregateExpression();
  if (a.NeedsGroupContext() || a.HasInnerGroupBy() ||
      a.GetPartialMode() != PartialAggMode::kNone) {
    return std::nullopt;
  }
  if (a.HasWhereFilter()) {
    const Expr& p = a.WhereFilter();
    return (!ContainsParameterSlot(p) && rd::SafePlannerExpression(m, p))
               ? OptExpr(p)
               : std::nullopt;
  }
  if (!rd::OneOf(a.GetType(), AT::kCount, AT::kSum, AT::kAvg, AT::kMin,
                 AT::kMax) ||
      a.GetNullHandling() != NullHandling::kDefault || a.SecondaryArg() ||
      !a.TrailingArgs().empty() || !a.Child() ||
      a.Child()->Type() != TT::kCaseExp) {
    return std::nullopt;
  }
  const auto& cs = static_cast<const CaseExpression&>(*a.Child());
  if (cs.when_clauses_.empty() ||
      (cs.else_clause_ &&
       !(rd::IsConst(cs.else_clause_) && rd::ValOf(cs.else_clause_).IsNull() &&
         !ContainsParameterSlot(cs.else_clause_)))) {
    return std::nullopt;
  }
  std::vector<Expr> conds;
  conds.reserve(cs.when_clauses_.size());
  for (const auto& [cond, result] : cs.when_clauses_) {
    if (!cond || !result || ContainsParameterSlot(cond) ||
        !rd::SafePlannerExpression(m, cond)) {
      return std::nullopt;
    }
    conds.push_back(cond);
  }
  return CombineDisjuncts(conds);
}

// Value an aggregate returns over an empty group (aggregate_accumulator.cpp),
// restricted to the aggregates AggregateRowCondition accepts with a known
// result; nullopt otherwise.
std::optional<Value> EmptyGroupValueForRowCondition(const Expr& e) {
  if (!e || e->Type() != TT::kAggregateExp) {
    return std::nullopt;
  }
  switch (e->AsAggregateExpression().GetType()) {
    case AT::kCount:
    case AT::kCountIf:
      return Value(int64_t{0});
    case AT::kSum:
    case AT::kAvg:
    case AT::kMin:
    case AT::kMax:
      return Value();
    default:
      return std::nullopt;
  }
}

// True when `having` (a selection directly above `agg`) can never be TRUE for
// a group whose aggregates all hold their empty-group values without changing
// exception behavior: every non-aggregate output expression in `agg` must be
// non-throwing, and scanning `AND` conjuncts left-to-right (matching
// `EvaluateMaybeShortCircuited`), all preceding conjuncts must be proven
// non-throwing on an empty group before either (a) a conjunct folds to strict
// FALSE (short-circuiting trailing conjuncts) or (b) every conjunct is proven
// non-throwing on an empty group and some conjunct folds to NULL.
bool HavingRejectsEmptyGroups(const Memo& m, const LE& agg,
                              const Expr& having) {
  std::unordered_map<Str, Value> empty_vals;
  std::unordered_map<Str, Expr> group_out_exprs;
  StrSet ambiguous;
  StrSet ambiguous_group;
  for (const NE& t : agg.target_list) {
    if (!t.expression) {
      continue;
    }
    if (t.expression->Type() != TT::kAggregateExp) {
      if (ContainsParameterSlot(t.expression) ||
          rd::ContainsAggregate(t.expression) ||
          !rd::SafePlannerExpression(m, t.expression)) {
        return false;
      }
      if (!t.name.empty()) {
        const Str key = AsciiToLower(t.name);
        if (!group_out_exprs.emplace(key, t.expression).second) {
          ambiguous_group.insert(key);
        }
        ambiguous.insert(key);
      }
      continue;
    }
    if (t.name.empty()) {
      continue;
    }
    const auto v = EmptyGroupValueForRowCondition(t.expression);
    const Str key = AsciiToLower(t.name);
    if (!v || !empty_vals.emplace(key, *v).second ||
        group_out_exprs.contains(key)) {
      ambiguous.insert(key);
    }
  }
  if (empty_vals.empty()) {
    return false;
  }
  const auto subst_empty = [&](const Expr& e) -> OptExpr {
    return RewriteColumnsWithMap(e, [&](const Col& col) -> OptExpr {
      const Str key = AsciiToLower(col.name);
      const auto it = empty_vals.find(key);
      if (!col.schema.empty() || it == empty_vals.end() ||
          ambiguous.contains(key)) {
        return std::nullopt;
      }
      return ConstantValueExp(it->second);
    });
  };
  const auto resolve_group_outs = [&](const Expr& e) -> OptExpr {
    return RewriteColumnsWithMap(e, [&](const Col& col) -> OptExpr {
      if (!col.schema.empty()) {
        return std::nullopt;
      }
      const Str key = AsciiToLower(col.name);
      if (ambiguous_group.contains(key) || empty_vals.contains(key)) {
        return std::nullopt;
      }
      const auto it = group_out_exprs.find(key);
      return it != group_out_exprs.end() ? OptExpr(it->second) : std::nullopt;
    });
  };
  const auto is_conj_safe_on_empty = [&](const Expr& e) -> bool {
    if (!e || ContainsParameterSlot(e) || ContainsVolatileCall(e) ||
        ExpressionContainsQuery(e)) {
      return false;
    }
    if (rd::SafePlannerExpression(m, e)) {
      return true;
    }
    const OptExpr sub = subst_empty(e);
    const Expr cur = (sub && *sub) ? *sub : e;
    if (rd::SafePlannerExpression(m, cur)) {
      return true;
    }
    if (const OptExpr rew = resolve_group_outs(cur);
        rew && *rew && !ContainsParameterSlot(*rew) &&
        rd::SafePlannerExpression(m, *rew)) {
      return true;
    }
    if (cur->TouchedColumns().empty()) {
      return cur->TryEvaluate(Row{}, Schema{}).HasValue();
    }
    return false;
  };
  const auto conjs = SplitConjuncts(having);
  bool all_safe =
      !ContainsParameterSlot(having) && rd::SafePlannerExpression(m, having);
  if (!all_safe) {
    all_safe = rg::all_of(conjs, is_conj_safe_on_empty);
  }
  for (const Expr& c : conjs) {
    if (!c || ContainsParameterSlot(c) || ContainsVolatileCall(c) ||
        ExpressionContainsQuery(c)) {
      break;
    }
    const OptExpr sub = subst_empty(c);
    bool empty_eval_ok = false;
    if (sub && *sub && (*sub)->TouchedColumns().empty()) {
      const StatusOr<Value> v = (*sub)->TryEvaluate(Row{}, Schema{});
      if (v.HasValue()) {
        empty_eval_ok = true;
        if (!v.Value().IsNull() && !v.Value().Truthy()) {
          return true;
        }
        if (all_safe && v.Value().IsNull()) {
          return true;
        }
      }
    }
    if (!empty_eval_ok && !is_conj_safe_on_empty(c)) {
      break;
    }
  }
  return false;
}

// aggregate_filter_disjunction_pushdown: when every aggregate of `agg` only
// consumes rows satisfying its row condition p_i, rows failing every p_i
// contribute nothing, so `OR_i p_i` may filter the input -- for a global
// aggregate (exactly one output row either way), or for a grouped one only
// when `having` rejects groups left at empty-group values (otherwise a group
// whose rows all fail must still be emitted, e.g. with COUNT 0). Grouping
// keys must not throw (dropped rows would hide their errors). Idempotent:
// skipped once the child already guarantees the disjunction.
size_t PushAggregateRowConditionDisjunction(const Memo& m, LogicalNode& agg,
                                            const Expr* having) {
  if (agg.expr.operation != LO::kAggregation || agg.kids.size() != 1 ||
      !agg.kids[0] || agg.sample_barrier || agg.kids[0]->sample_barrier ||
      agg.kids[0]->expr.operation == LO::kEmpty ||
      agg.expr.target_list.empty()) {
    return 0;
  }
  const auto& gkeys = agg.expr.grouping_sets.empty() ? agg.expr.partition_by
                                                     : agg.expr.grouping_sets;
  if (!gkeys.empty()) {
    if (having == nullptr || !*having ||
        !rg::all_of(gkeys,
                    [&](const Expr& k) {
                      return k && !ContainsParameterSlot(k) &&
                             rd::SafePlannerExpression(m, k);
                    }) ||
        !HavingRejectsEmptyGroups(m, agg.expr, *having)) {
      return 0;
    }
  }
  std::vector<Expr> conds;
  StrSet seen;
  for (const NE& t : agg.expr.target_list) {
    if (!t.expression) {
      return 0;
    }
    if (t.expression->Type() != TT::kAggregateExp) {
      if (!rg::any_of(gkeys, [&](const Expr& k) {
            return MatchesGroupKey(k, t.expression);
          })) {
        return 0;
      }
      continue;
    }
    const OptExpr p = AggregateRowCondition(m, t.expression);
    if (!p) {
      return 0;
    }
    for (const Expr& d : SplitDisjuncts(*p)) {
      if (EvalConstPred(d) == ConstTruth::kTrue) {
        return 0;
      }
      if (seen.insert(rd::ExpressionIdentity(d)).second) {
        conds.push_back(d);
      }
    }
  }
  if (conds.empty()) {
    return 0;
  }
  std::vector<Expr> pulled;
  PulledColMetas metas;
  CollectPulledUpPredicates(m, *agg.kids[0], &pulled, 0, &metas);
  for (const Expr& g : pulled) {
    if (rg::all_of(SplitDisjuncts(g), [&](const Expr& d) {
          return d && seen.contains(rd::ExpressionIdentity(d));
        })) {
      return 0;
    }
  }
  Expr disj = CombineDisjuncts(conds);
  // Also skip when the child already guarantees a single-column disjunction
  // by SargSet containment (predicate_pullup_redundancy would otherwise drop
  // a re-inserted selection every round).
  const auto meta_of = [&](const Col& c) {
    return ResolvePulledColMeta(m, metas, c);
  };
  if (const auto want = ParseColumnSargPredicate(disj, meta_of)) {
    std::optional<SargSet> have;
    for (const Expr& g : pulled) {
      const auto at = ParseColumnSargPredicate(g, meta_of);
      if (at && PulledColKey(at->column) == PulledColKey(want->column) &&
          at->domain == want->domain) {
        have = have ? SargSet::Intersect(*have, at->set) : at->set;
      }
    }
    if (have && SargSet::Intersect(*have, want->set.Complement()).IsEmpty()) {
      return 0;
    }
  }
  agg.kids[0] = MakeSelNode(std::move(agg.kids[0]), std::move(disj),
                            "agg_row_condition", agg.branch_local);
  agg.is_base_group = false;
  return 1;
}

size_t SimplifyAggregatesRec(const Memo& m,
                             PropCache& props,  // NOLINT(misc-no-recursion)
                             NodePtr& node, bool is_root,
                             bool* converted_to_proj, RboRoundState& state) {
  if (!node || node->expr.operation == LO::kEmpty) {
    return 0;
  }
  size_t rw = 0;
  for (auto& kid : node->kids) {
    rw += SimplifyAggregatesRec(m, props, kid, /*is_root=*/false,
                                converted_to_proj, state);
  }

  // aggregate_filter_disjunction_pushdown (global aggregate, or a grouped
  // aggregate directly under a HAVING selection that rejects empty groups).
  if (node->expr.operation == LO::kAggregation) {
    if (const size_t n =
            PushAggregateRowConditionDisjunction(m, *node,
                                                 /*having=*/nullptr);
        n > 0) {
      rw += n;
      props.Invalidate();
    }
  } else if (node->expr.operation == LO::kSelection && node->kids.size() == 1 &&
             node->kids[0] && rd::HasPred(node->expr) &&
             !node->sample_barrier &&
             node->kids[0]->expr.operation == LO::kAggregation) {
    if (const size_t n = PushAggregateRowConditionDisjunction(
            m, *node->kids[0], &*node->expr.predicate);
        n > 0) {
      rw += n;
      props.Invalidate();
    }
  }

  if (node->expr.operation == LO::kAggregation && node->kids.size() == 1 &&
      !node->expr.target_list.empty()) {
    // distinct_idempotent_aggregate_elimination
    bool dchanged = false;
    for (NE& t : node->expr.target_list) {
      t.expression = rd::StripRedundantDistinctInExpr(t.expression, &dchanged);
    }
    if (rd::HasPred(node->expr)) {
      node->expr.predicate =
          rd::StripRedundantDistinctInExpr(*node->expr.predicate, &dchanged);
    }
    if (dchanged) {
      node->is_base_group = false;
      ++rw;
      props.Invalidate();
    }

    // sum_case_one_zero_to_count_if (#ch-conditionalcount):
    // For grouped aggregations (every group has >= 1 row, so SUM never returns
    // NULL on empty input), SUM(CASE WHEN cond THEN 1 ELSE 0 END) is equivalent
    // to COUNT_IF(cond) and avoids INT64 overflow.
    const bool has_group_keys =
        !node->expr.grouping_sets.empty() || !node->expr.partition_by.empty();
    if (has_group_keys) {
      bool cchanged = false;
      for (NE& t : node->expr.target_list) {
        if (!t.expression || t.expression->Type() != TT::kAggregateExp) {
          continue;
        }
        const auto& a = t.expression->AsAggregateExpression();
        if (a.GetType() != AT::kSum || a.Distinct() || a.HasWhereFilter() ||
            a.NeedsGroupContext() ||
            a.GetPartialMode() != PartialAggMode::kNone ||
            a.GetNullHandling() != NullHandling::kDefault ||
            a.SecondaryArg() != nullptr || !a.TrailingArgs().empty() ||
            !a.Child()) {
          continue;
        }
        Expr cond;
        if (a.Child()->Type() == TT::kUnaryExp &&
            a.Child()->AsUnaryExpression().Op() == UO::kIsTrue) {
          cond = a.Child()->AsUnaryExpression().Child();
        } else if (a.Child()->Type() == TT::kCaseExp) {
          const auto& ce = a.Child()->AsCaseExpression();
          const auto is_int_lit = [](const Expr& e, int64_t val) {
            return e && e->Type() == TT::kConstantValue &&
                   !e->AsConstantValue().GetValue().IsNull() &&
                   e->AsConstantValue().GetValue().type == VT::kInt64 &&
                   e->AsConstantValue().GetValue().value.int_value == val;
          };
          if (ce.when_clauses_.size() == 1 && ce.when_clauses_[0].first &&
              is_int_lit(ce.when_clauses_[0].second, 1) &&
              is_int_lit(ce.else_clause_, 0)) {
            cond = ce.when_clauses_[0].first;
          }
        }
        if (cond && rd::SafePlannerExpression(m, cond)) {
          t.expression = AggregateExpressionExp(AT::kCountIf, std::move(cond));
          cchanged = true;
        }
      }
      if (cchanged) {
        node->is_base_group = false;
        ++rw;
        props.Invalidate();
      }
    }

    // prune_redundant_group_by_keys: drop constant (literal or filter-implied
    // `col = const`) and duplicate grouping keys when >= 2 keys exist (keeping
    // at least 1 key for empty-table safety and avoiding group_key_<idx> index
    // shifts when non-column/non-const keys are present).
    {
      const bool use_part =
          node->expr.grouping_sets.empty() && !node->expr.partition_by.empty();
      auto& gkeys =
          use_part ? node->expr.partition_by : node->expr.grouping_sets;
      if (gkeys.size() >= 2 && !rd::HasPred(node->expr) &&
          rg::all_of(gkeys, [](const Expr& k) {
            return k && (rd::IsCol(k) || rd::IsConst(k));
          })) {
        // Collect proven `col = non-NULL non-DOUBLE uncollated const` bindings
        // from child kSelection / kScan filters so constant GROUP BY keys can
        // be pruned when not referenced by target_list.
        std::unordered_map<Str, Value> const_cols;
        auto collect_const_eqs = [&](const Expr& f) {
          if (!f) {
            return;
          }
          for (const Expr& conj : SplitConjuncts(f)) {
            if (!conj || conj->Type() != TT::kBinaryExp) {
              continue;
            }
            const auto& b = conj->AsBinaryExpression();
            if (b.Op() != BO::kEquals) {
              continue;
            }
            const Expr* c_exp = nullptr;
            const Expr* v_exp = nullptr;
            if (rd::IsCol(b.Left()) && rd::IsConst(b.Right()) &&
                !ContainsParameterSlot(b.Right())) {
              c_exp = &b.Left();
              v_exp = &b.Right();
            } else if (rd::IsConst(b.Left()) && rd::IsCol(b.Right()) &&
                       !ContainsParameterSlot(b.Left())) {
              c_exp = &b.Right();
              v_exp = &b.Left();
            } else {
              continue;
            }
            const Value& v = rd::ValOf(*v_exp);
            if (v.IsNull() || v.type == VT::kDouble || v.Collation() != 0) {
              continue;
            }
            const Col& col = rd::ColOf(*c_exp);
            if (rd::ColumnHasNonBinaryCollation(m, col)) {
              continue;
            }
            const_cols.emplace(rd::ExpressionIdentity(*c_exp), v);
            if (!col.schema.empty()) {
              const_cols.emplace(
                  rd::ExpressionIdentity(ColumnValueExp(Col("", col.name))), v);
            }
          }
        };
        for (const LogicalNode* cur = node->kids[0].get(); cur != nullptr;) {
          if (cur->expr.operation == LO::kSelection && cur->kids.size() == 1) {
            if (rd::HasPred(cur->expr)) {
              collect_const_eqs(*cur->expr.predicate);
            }
            cur = cur->kids[0].get();
          } else if (cur->expr.operation == LO::kScan) {
            collect_const_eqs(cur->scan_filter);
            break;
          } else {
            break;
          }
        }
        const bool has_agg_in_tl = rg::any_of(
            node->expr.target_list,
            [](const NE& t) { return rd::ContainsAggregate(t.expression); });
        std::vector<Expr> reduced;
        StrSet seen_ids;
        std::vector<std::pair<Col, Value>> dropped_const_cols;
        reduced.reserve(gkeys.size());
        for (const Expr& k : gkeys) {
          if (rd::IsConst(k) && !ContainsParameterSlot(k)) {
            continue;
          }
          const Str kid = rd::ExpressionIdentity(k);
          if (!ContainsParameterSlot(k) && !seen_ids.insert(kid).second) {
            continue;
          }
          if (has_agg_in_tl && rd::IsCol(k)) {
            auto cit = const_cols.find(kid);
            if (cit == const_cols.end() && !rd::ColOf(k).schema.empty()) {
              cit = const_cols.find(rd::ExpressionIdentity(
                  ColumnValueExp(Col("", rd::ColOf(k).name))));
            }
            if (cit != const_cols.end()) {
              const Col& kc = rd::ColOf(k);
              const bool ref_in_tl =
                  rg::any_of(node->expr.target_list, [&](const NE& t) {
                    if (!t.expression) {
                      return false;
                    }
                    for (const Col& tc : t.expression->TouchedColumns()) {
                      if (IdentifierEquals(tc.name, kc.name) &&
                          (tc.schema.empty() || kc.schema.empty() ||
                           IdentifierEquals(tc.schema, kc.schema))) {
                        return true;
                      }
                    }
                    return false;
                  });
              if (!ref_in_tl && node->expr.output_schema.ColumnCount() == 0) {
                dropped_const_cols.emplace_back(kc, cit->second);
                continue;
              }
            }
          }
          reduced.push_back(k);
        }
        if (reduced.empty()) {
          reduced.push_back(gkeys.front());
          dropped_const_cols.clear();
        }
        if (reduced.size() < gkeys.size()) {
          if (!dropped_const_cols.empty()) {
            // Re-emit dropped constant group keys as literals in a wrapping
            // kProjection so any ancestor referencing them keeps working.
            const std::vector<Expr> orig_gkeys = gkeys;
            gkeys = std::move(reduced);
            node->expr.output_schema = Schema{};
            node->is_base_group = false;
            TVec proj_tl;
            proj_tl.reserve(orig_gkeys.size() + node->expr.target_list.size());
            for (const Expr& ok : orig_gkeys) {
              if (!rd::IsCol(ok)) {
                continue;
              }
              const Col& oc = rd::ColOf(ok);
              auto dit = rg::find_if(dropped_const_cols, [&](const auto& kv) {
                return kv.first == oc;
              });
              if (dit != dropped_const_cols.end()) {
                proj_tl.emplace_back(oc.name, ConstantValueExp(dit->second));
              } else {
                proj_tl.emplace_back(oc.name, ColumnValueExp(Col("", oc.name)));
              }
            }
            for (size_t ti = 0; ti < node->expr.target_list.size(); ++ti) {
              const NE& t = node->expr.target_list[ti];
              const Str aname =
                  !t.name.empty() ? t.name : ("agg_" + std::to_string(ti));
              proj_tl.emplace_back(aname, ColumnValueExp(Col("", aname)));
            }
            const bool bl = node->branch_local;
            const bool sb = node->sample_barrier;
            node =
                MakeUnaryLogicalNode(LE{.operation = LO::kProjection,
                                        .target_list = std::move(proj_tl)},
                                     std::move(node), "const_group_key_proj");
            PropagateFlags(*node, bl, sb);
          } else {
            gkeys = std::move(reduced);
            node->expr.output_schema = Schema{};
            node->is_base_group = false;
          }
          ++rw;
          props.Invalidate();
        }
      }
    }

    // disjoint_union_group_by_bypass: when kAggregation sits over kUnionAll
    // and a grouping key carries pairwise-distinct non-NULL constant tags
    // across every branch, push kAggregation directly into every branch without
    // outer re-aggregation.
    if (!node->expr.grouping_sets.empty() &&
        node->kids[0]->expr.operation == LO::kUnionAll &&
        node->kids[0]->kids.size() >= 2 && !node->kids[0]->sample_barrier) {
      LogicalNode& u = *node->kids[0];
      if (const auto ucols = NodeUnionOutputNames(m, u)) {
        const bool has_disjoint_tag =
            rg::any_of(node->expr.grouping_sets, [&](const Expr& gk) {
              if (!rd::IsCol(gk)) {
                return false;
              }
              const Str& kname = rd::ColOf(gk).name;
              auto eq = [&](const Str& s) {
                return IdentifierEquals(s, kname);
              };
              const auto it = rg::find_if(*ucols, eq);
              if (it == ucols->end() ||
                  rg::find_if(it + 1, ucols->end(), eq) != ucols->end()) {
                return false;
              }
              return HasDisjointBranchTags(
                  m, u.kids, static_cast<size_t>(it - ucols->begin()));
            });
        if (has_disjoint_tag) {
          std::vector<LE> branch_aggs;
          branch_aggs.reserve(u.kids.size());
          bool ok = true;
          for (const NodePtr& br : u.kids) {
            const auto bouts = NodeOutputColumns(m, *br);
            if (!bouts || bouts->size() != ucols->size()) {
              ok = false;
              break;
            }
            auto remap = [&](Expr& slot) {
              auto r = rd::RemapUnionExprToBranch(slot, *ucols, *bouts,
                                                  /*require_safe_eval=*/true,
                                                  &node->expr.target_list);
              if (!r) {
                return false;
              }
              slot = std::move(*r);
              return true;
            };
            LE be = node->expr;
            be.children.clear();
            be.output_schema = Schema{};
            if (!rg::all_of(be.grouping_sets, remap) ||
                !rg::all_of(be.partition_by, remap) ||
                !rg::all_of(be.target_list, remap, &NE::expression) ||
                (rd::HasPred(be) && !remap(*be.predicate))) {
              ok = false;
              break;
            }
            branch_aggs.push_back(std::move(be));
          }
          if (ok) {
            auto agg_outs = rd::ExprOutputColumns(node->expr);
            const bool bl = node->branch_local || u.branch_local;
            const bool sb = node->sample_barrier;
            NodePtr u_ptr = std::move(node->kids[0]);
            for (size_t i = 0; i < u_ptr->kids.size(); ++i) {
              NodePtr ba = MakeUnaryLogicalNode(std::move(branch_aggs[i]),
                                                std::move(u_ptr->kids[i]),
                                                "disjoint-union-agg:");
              ba->branch_local = ba->branch_local || bl;
              u_ptr->kids[i] = std::move(ba);
            }
            u_ptr->expr.output_schema = Schema{};
            if (agg_outs) {
              u_ptr->expr.target_list = std::move(*agg_outs);
            } else {
              u_ptr->expr.target_list.clear();
            }
            u_ptr->is_base_group = false;
            PropagateFlags(*u_ptr, bl, sb);
            node = std::move(u_ptr);
            props.Invalidate();
            return rw + 1;
          }
        }
      }
    }

    // unique_key_distinct_agg_strip: strip DISTINCT inside an aggregate when
    // (group_keys U {arg}) is already unique on child (using NOT-NULL group
    // keys + ignores_nulls_default so COUNT/SUM/AVG/STRING_AGG(DISTINCT x) can
    // rely on null-rejection only for arg, while nullable group keys or
    // ARRAY_AGG(DISTINCT x) require non-null uniqueness).
    const bool has_distinct_agg =
        rg::any_of(node->expr.target_list, [](const NE& t) {
          return t.expression && t.expression->Type() == TT::kAggregateExp &&
                 t.expression->AsAggregateExpression().Distinct();
        });
    if (has_distinct_agg) {
      const LP& lp = props.Get(*node->kids[0]);
      if (HasAnyKey(lp)) {
        const auto& gkeys = node->expr.grouping_sets.empty()
                                ? node->expr.partition_by
                                : node->expr.grouping_sets;
        StrSet gcols;
        StrSet nn_gcols;
        for (const Expr& k : gkeys) {
          if (const auto ks = ResolveStrictKeyCol(m, *node->kids[0], k)) {
            gcols.insert(*ks);
            if (lp.IsNotNull(*ks)) {
              nn_gcols.insert(*ks);
            }
          }
        }
        bool uchanged = false;
        for (NE& t : node->expr.target_list) {
          if (!t.expression || t.expression->Type() != TT::kAggregateExp) {
            continue;
          }
          const auto& a = t.expression->AsAggregateExpression();
          if (!a.Distinct() || !a.Child() || !rd::SimpleAgg(a) ||
              a.GetNullHandling() != NullHandling::kDefault ||
              !a.ArrayElementSqlType().empty()) {
            continue;
          }
          const auto arg_col =
              ResolveStrictKeyCol(m, *node->kids[0], a.Child());
          if (!arg_col) {
            continue;
          }
          StrSet combined = gcols;
          combined.insert(*arg_col);
          const bool ignores_nulls =
              GetAggregateTraits(a.GetType()).ignores_nulls_default;
          bool can_strip = lp.IsUniqueOn(combined, /*null_rejecting=*/false);
          if (!can_strip && ignores_nulls) {
            StrSet nn_combined = nn_gcols;
            nn_combined.insert(*arg_col);
            can_strip = lp.IsUniqueOn(nn_combined, /*null_rejecting=*/true);
          }
          if (can_strip) {
            t.expression = AggregateExpressionExp(a.GetType(), a.Child(),
                                                  /*distinct=*/false);
            uchanged = true;
          }
        }
        if (uchanged) {
          node->is_base_group = false;
          ++rw;
          props.Invalidate();
        }
      }
    }

    // count_star_rewrite_on_not_null
    const bool has_count_col =
        rg::any_of(node->expr.target_list, [](const NE& t) {
          if (!t.expression || t.expression->Type() != TT::kAggregateExp) {
            return false;
          }
          const auto& a = t.expression->AsAggregateExpression();
          return a.GetType() == AT::kCount && !a.Distinct() &&
                 rd::SimpleAgg(a) && rd::IsCol(a.Child());
        });
    if (has_count_col) {
      const LP& lp = props.Get(*node->kids[0]);
      bool cchanged = false;
      for (NE& t : node->expr.target_list) {
        if (!t.expression || t.expression->Type() != TT::kAggregateExp) {
          continue;
        }
        const auto& a = t.expression->AsAggregateExpression();
        if (a.GetType() == AT::kCount && !a.Distinct() && rd::SimpleAgg(a) &&
            rd::IsCol(a.Child()) &&
            (!rd::ColOf(a.Child()).schema.empty() || lp.single_relation) &&
            lp.IsNotNull(rd::ColOf(a.Child()).ToString())) {
          t.expression = AggregateExpressionExp(AT::kCount, nullptr, false);
          cchanged = true;
        }
      }
      if (cchanged) {
        node->is_base_group = false;
        ++rw;
        props.Invalidate();
      }
    }

    // UniqueAggElim: when non-empty grouping keys cover a proven NOT-NULL
    // binary candidate key of child, every group has exact size 1; fold simple
    // single-row aggregates and replace kAggregation with kProjection
    // preserving AggregationPlan's exact [group_keys..., target_list...]
    // schema.
    const auto& gkeys = node->expr.grouping_sets.empty()
                            ? node->expr.partition_by
                            : node->expr.grouping_sets;
    const bool has_any_agg =
        rg::any_of(node->expr.target_list, [](const NE& t) {
          return t.expression && rd::ContainsAggregate(t.expression);
        });
    if (!gkeys.empty() && has_any_agg && !rd::HasPred(node->expr) &&
        node->expr.output_schema.ColumnCount() == 0) {
      const LP& lp = props.Get(*node->kids[0]);
      if (HasAnyKey(lp)) {
        StrSet key_cols;
        for (const Expr& k : gkeys) {
          if (const auto ks = ResolveStrictKeyCol(m, *node->kids[0], k)) {
            key_cols.insert(*ks);
          }
        }
        if (!key_cols.empty() &&
            lp.IsUniqueOn(key_cols, /*null_rejecting=*/false)) {
          TVec proj_targets;
          proj_targets.reserve(gkeys.size() + node->expr.target_list.size());
          bool all_ok = true;
          for (size_t i = 0; i < gkeys.size(); ++i) {
            const Expr& k = gkeys[i];
            if (!k) {
              all_ok = false;
              break;
            }
            if (rd::IsCol(k)) {
              proj_targets.emplace_back("", k);
            } else {
              proj_targets.emplace_back("group_key_" + std::to_string(i), k);
            }
          }
          for (const NE& t : node->expr.target_list) {
            if (!all_ok || !t.expression) {
              all_ok = false;
              break;
            }
            if (!rd::ContainsAggregate(t.expression)) {
              if (t.name.empty()) {
                all_ok = false;
                break;
              }
              proj_targets.push_back(t);
              continue;
            }
            if (t.name.empty() || t.expression->Type() != TT::kAggregateExp) {
              all_ok = false;
              break;
            }
            auto folded = FoldSingleRowAggregate(
                m, *node->kids[0], lp, t.expression->AsAggregateExpression());
            if (!folded) {
              all_ok = false;
              break;
            }
            proj_targets.emplace_back(t.name, std::move(*folded));
          }
          if (all_ok) {
            node->expr.operation = LO::kProjection;
            node->expr.grouping_sets.clear();
            node->expr.partition_by.clear();
            node->expr.target_list = std::move(proj_targets);
            node->tag_hint = "unique_agg_elim:";
            node->is_base_group = false;
            if (converted_to_proj != nullptr) {
              *converted_to_proj = true;
            }
            props.Invalidate();
            return rw + 1;
          }
        }
      }
    }
  }

  // fd_group_by_key_pruning: under an enclosing kProjection (optionally with a
  // kSelection HAVING between them), drop grouping keys functionally
  // determined by the remaining NOT-NULL grouping keys via
  // LogicalProperties::Determines, replacing any parent references with
  // ANY_VALUE(k) while preserving exact enclosing Projection output schema.
  if (node->expr.operation == LO::kProjection && node->kids.size() == 1 &&
      !node->expr.target_list.empty() &&
      node->expr.output_schema.ColumnCount() == 0) {
    LogicalNode* having_node = nullptr;
    LogicalNode* agg_node = node->kids[0].get();
    if (agg_node->expr.operation == LO::kSelection &&
        agg_node->kids.size() == 1 && rd::HasPred(agg_node->expr)) {
      if (agg_node->expr.target_list.empty() &&
          agg_node->expr.output_schema.ColumnCount() == 0) {
        having_node = agg_node;
        agg_node = agg_node->kids[0].get();
      } else {
        agg_node = nullptr;
      }
    }
    const auto has_star_or_query = [](const Expr& e) {
      return e && (ExpressionContainsQuery(e) ||
                   rg::any_of(e->TouchedColumns(),
                              [](const Col& c) { return c.name == "*"; }));
    };
    const bool unsafe_above =
        (having_node != nullptr &&
         has_star_or_query(*having_node->expr.predicate)) ||
        rg::any_of(node->expr.target_list, [&](const NE& t) {
          return has_star_or_query(t.expression);
        });
    if (!unsafe_above && agg_node != nullptr &&
        agg_node->expr.operation == LO::kAggregation &&
        agg_node->kids.size() == 1 && !agg_node->expr.target_list.empty() &&
        !rd::HasPred(agg_node->expr)) {
      const bool use_part = agg_node->expr.grouping_sets.empty() &&
                            !agg_node->expr.partition_by.empty();
      auto& gkeys =
          use_part ? agg_node->expr.partition_by : agg_node->expr.grouping_sets;
      const bool has_any_agg =
          rg::any_of(agg_node->expr.target_list, [](const NE& t) {
            return t.expression && rd::ContainsAggregate(t.expression);
          });
      if (gkeys.size() >= 2 && has_any_agg) {
        const LP& lp = props.Get(*agg_node->kids[0]);
        const Str single_rel = agg_node->kids[0]->relations.size() == 1
                                   ? agg_node->kids[0]->relations[0]
                                   : Str{};
        StrSet used_aliases;
        for (const NE& t : agg_node->expr.target_list) {
          if (!t.name.empty()) {
            used_aliases.insert(AsciiToLower(t.name));
          }
        }
        for (size_t k = 0; k < gkeys.size(); ++k) {
          used_aliases.insert("group_key_" + std::to_string(k));
          if (rd::IsCol(gkeys[k])) {
            const Col& gc = rd::ColOf(gkeys[k]);
            used_aliases.insert(AsciiToLower(gc.name));
            used_aliases.insert(AsciiToLower(gc.ToString()));
          }
        }
        const Schema& child_sc = agg_node->kids[0]->expr.output_schema;
        for (size_t c = 0; c < child_sc.ColumnCount(); ++c) {
          used_aliases.insert(AsciiToLower(child_sc.GetColumn(c).Name().name));
        }
        for (const Str& rel : agg_node->kids[0]->relations) {
          if (const auto it = m.GetTableSchemas().find(rel);
              it != m.GetTableSchemas().end()) {
            for (size_t c = 0; c < it->second.ColumnCount(); ++c) {
              used_aliases.insert(
                  AsciiToLower(it->second.GetColumn(c).Name().name));
            }
          }
        }
        bool fd_changed = false;
        for (size_t idx = gkeys.size(); idx > 0 && gkeys.size() >= 2; --idx) {
          const size_t i = idx - 1;
          const auto ki_str =
              ResolveStrictKeyCol(m, *agg_node->kids[0], gkeys[i]);
          if (!ki_str) {
            continue;
          }
          StrSet det;
          for (size_t j = 0; j < gkeys.size(); ++j) {
            if (j == i) {
              continue;
            }
            if (const auto kj =
                    ResolveStrictKeyCol(m, *agg_node->kids[0], gkeys[j]);
                kj && lp.IsNotNull(*kj)) {
              det.insert(*kj);
            }
          }
          if (det.empty() || !lp.Determines(det, {*ki_str})) {
            continue;
          }
          Col target_col = rd::ColOf(gkeys[i]);
          if (target_col.schema.empty() && !single_rel.empty()) {
            target_col.schema = single_rel;
          }
          const bool shadowed_by_agg_alias =
              rg::any_of(agg_node->expr.target_list, [&](const NE& t) {
                return !t.name.empty() &&
                       IdentifierEquals(t.name, target_col.name);
              });
          if (shadowed_by_agg_alias) {
            continue;
          }
          if (single_rel.empty() &&
              ((having_node != nullptr &&
                ExprHasBareColName(*having_node->expr.predicate,
                                   target_col.name)) ||
               rg::any_of(node->expr.target_list, [&](const NE& t) {
                 return ExprHasBareColName(t.expression, target_col.name);
               }))) {
            continue;
          }
          const bool used_in_agg_outside =
              rg::any_of(agg_node->expr.target_list, [&](const NE& t) {
                return t.expression &&
                       ExprRefsColOutsideAgg(t.expression, target_col,
                                             single_rel);
              });
          if (used_in_agg_outside) {
            continue;
          }
          const bool used_above =
              (having_node != nullptr &&
               ExprRefsTargetCol(*having_node->expr.predicate, target_col,
                                 single_rel)) ||
              rg::any_of(node->expr.target_list, [&](const NE& t) {
                return ExprRefsTargetCol(t.expression, target_col, single_rel);
              });
          if (!is_root && used_above &&
              rg::any_of(node->expr.target_list, [&](const NE& pt) {
                return pt.name.empty() && rd::IsCol(pt.expression) &&
                       !rd::ColOf(pt.expression).schema.empty() &&
                       ExprRefsTargetCol(pt.expression, target_col, single_rel);
              })) {
            continue;
          }
          if (used_above) {
            Str alias = "$fd_any_" + target_col.name;
            size_t suffix = 0;
            while (used_aliases.contains(AsciiToLower(alias))) {
              alias =
                  "$fd_any_" + target_col.name + "_" + std::to_string(++suffix);
            }
            used_aliases.insert(AsciiToLower(alias));
            const Expr repl = ColumnValueExp(Col("", alias));
            agg_node->expr.target_list.emplace_back(
                alias, AggregateExpressionExp(AT::kAnyValue, gkeys[i], false));
            if (having_node != nullptr) {
              having_node->expr.predicate = ReplaceColInExpr(
                  *having_node->expr.predicate, target_col, single_rel, repl);
              having_node->is_base_group = false;
            }
            for (NE& pt : node->expr.target_list) {
              if (pt.name.empty() && rd::IsCol(pt.expression) &&
                  ExprRefsTargetCol(pt.expression, target_col, single_rel)) {
                pt.name = rd::ColOf(pt.expression).name;
              }
              pt.expression =
                  ReplaceColInExpr(pt.expression, target_col, single_rel, repl);
            }
            node->is_base_group = false;
          }
          gkeys.erase(gkeys.begin() + static_cast<std::ptrdiff_t>(i));
          agg_node->expr.output_schema = Schema{};
          agg_node->is_base_group = false;
          fd_changed = true;
        }
        if (fd_changed) {
          ++rw;
          props.Invalidate();
        }
      }
    }
  }

  // having_extremum_bound_pushdown (re-arms when canonical bounds change,
  // e.g. after merge_selections or expression simplification).
  if (node->expr.operation == LO::kSelection && node->kids.size() == 1 &&
      node->kids[0]->expr.operation == LO::kAggregation &&
      node->kids[0]->kids.size() == 1 &&
      ((node->kids[0]->rbo_flags & kRboHavingExtremumPushed) != 0 ||
       !node->kids[0]->kids[0]->tag_hint.starts_with("sel-having-extremum:"))) {
    LogicalNode& agg_node = *node->kids[0];
    if (const auto info =
            AnalyzeHavingAgg(node->expr, agg_node.expr, /*with_keys=*/false)) {
      const AT ext = info->aggs[0]->GetType();
      if ((ext == AT::kMax || ext == AT::kMin) &&
          rd::IsCol(info->aggs[0]->Child())) {
        const Col col = rd::ColOf(info->aggs[0]->Child());
        StrSet anti_rels;
        CollectDirectAntiRightRels(*agg_node.kids[0], &anti_rels);
        const Column* cm = rd::LookupMemoCol(m, col);
        const auto dom = rd::ResolveMemoColumnType(m, col);
        if (!ColMayRefNullRels(m, col, anti_rels) && dom &&
            ScalarExtremumDom(*dom) &&
            rg::all_of(info->aggs, [&](const AggregateExpression* a) {
              return a->GetType() == ext && rd::SimpleAgg(*a) &&
                     rd::IsCol(a->Child()) && rd::ColOf(a->Child()) == col;
            })) {
          std::vector<Expr> bounds;
          for (const Expr& conj : SplitConjuncts(info->resolved)) {
            if (!conj || conj->Type() != TT::kBinaryExp) {
              continue;
            }
            const auto& bin = conj->AsBinaryExpression();
            const bool sw = rd::IsConst(bin.Left());
            const Expr& lhs = sw ? bin.Right() : bin.Left();
            const Expr& rhs = sw ? bin.Left() : bin.Right();
            const BO op = sw ? FlipComparison(bin.Op()) : bin.Op();
            const bool ok_b =
                (ext == AT::kMax &&
                 (op == BO::kGreaterThan || op == BO::kGreaterThanEquals)) ||
                (ext == AT::kMin &&
                 (op == BO::kLessThan || op == BO::kLessThanEquals));
            if (ok_b && lhs && lhs->Type() == TT::kAggregateExp &&
                rd::IsConst(rhs) && !ContainsParameterSlot(rhs)) {
              const Value& cv = rd::ValOf(rhs);
              if (!cv.IsNull() && cv.type == *dom && cv.Collation() == 0 &&
                  (cm == nullptr || cm->IsUnsigned() == cv.IsUnsigned()) &&
                  CollationOfExpression(lhs) == Collation::kNone &&
                  CollationOfExpression(rhs) == Collation::kNone) {
                bounds.push_back(
                    BinaryExpressionExp(ColumnValueExp(col), op, rhs));
              }
            }
          }
          if (!bounds.empty()) {
            const Expr canon_bounds = rd::Canon(bounds);
            const Str bkey = rd::ExpressionIdentity(canon_bounds);
            const uint64_t fp = HashStringNonZero(bkey);
            const bool already_pushed =
                (agg_node.rbo_flags & kRboHavingExtremumPushed) != 0 &&
                (agg_node.rbo_input_fingerprint == fp ||
                 (state.pushed_having_bounds.contains(&agg_node) &&
                  state.pushed_having_bounds.at(&agg_node).contains(bkey)));
            if (!already_pushed) {
              const bool bl = node->branch_local || agg_node.branch_local;
              agg_node.kids[0] =
                  MakeSelNode(std::move(agg_node.kids[0]), canon_bounds,
                              "sel-having-extremum:", bl);
              agg_node.tag_hint = "agg-having-extremum-pushed:";
              agg_node.rbo_flags |= kRboHavingExtremumPushed;
              agg_node.rbo_input_fingerprint = fp;
              state.pushed_having_bounds[&agg_node].insert(bkey);
              agg_node.is_base_group = false;
              ++rw;
              props.Invalidate();
            }
          }
        }
      }
    }
  }
  return rw;
}

// ============================================================================
// Pass 10: eliminate_redundant_distinct (3 rules)
// ============================================================================

size_t ElimRedundantDistinctRec(const Memo& m,
                                PropCache& props,  // NOLINT(misc-no-recursion)
                                NodePtr& node) {
  if (!node || node->expr.operation == LO::kEmpty) {
    return 0;
  }
  size_t rw = 0;
  for (auto& kid : node->kids) {
    rw += ElimRedundantDistinctRec(m, props, kid);
  }
  // distinct_join_merge (#distinctmerge):
  // InnerJoin(Distinct(L), R, P) -> Distinct(InnerJoin(L, R, P)) (and
  // symmetric) when the non-Distinct side is unique on its equi-join key(s),
  // so join filtering reduces rows before deduplication while preserving exact
  // bag semantics.
  if (node->expr.operation == LO::kJoin && node->expr.join_type == 0 &&
      node->kids.size() == 2 && rd::HasPred(node->expr) &&
      !node->sample_barrier && node->expr.target_list.empty() &&
      node->expr.output_schema.ColumnCount() == 0 &&
      rd::SafePlannerExpression(m, *node->expr.predicate)) {
    for (size_t di : {size_t{0}, size_t{1}}) {
      const size_t oi = 1U - di;
      LogicalNode& dchild = *node->kids[di];
      LogicalNode& ochild = *node->kids[oi];
      LogicalNode* dist_node = nullptr;
      NodePtr* dist_slot = nullptr;
      if (dchild.expr.operation == LO::kDistinct &&
          dchild.expr.target_list.empty() && dchild.kids.size() == 1 &&
          !dchild.sample_barrier) {
        dist_node = &dchild;
        dist_slot = &node->kids[di];
      } else if (dchild.expr.operation == LO::kCteConsumer &&
                 dchild.kids.size() == 1 && dchild.kids[0] &&
                 !dchild.sample_barrier && !dchild.scan_filter &&
                 dchild.kids[0]->expr.operation == LO::kDistinct &&
                 dchild.kids[0]->expr.target_list.empty() &&
                 dchild.kids[0]->kids.size() == 1 &&
                 !dchild.kids[0]->sample_barrier) {
        dist_node = dchild.kids[0].get();
        dist_slot = &dchild.kids[0];
      }
      if (dist_node == nullptr || ochild.expr.operation == LO::kDistinct) {
        continue;
      }
      const StrSet orels = rd::RelSet(ochild.relations);
      const StrSet drels = rd::RelSet(dchild.relations);
      StrSet other_eq_cols;
      for (const Expr& c : SplitConjuncts(*node->expr.predicate)) {
        const auto eq = rd::MatchColEq(c);
        if (!eq) {
          continue;
        }
        if (orels.contains(eq->first.schema) &&
            drels.contains(eq->second.schema)) {
          other_eq_cols.insert(eq->first.ToString());
        } else if (orels.contains(eq->second.schema) &&
                   drels.contains(eq->first.schema)) {
          other_eq_cols.insert(eq->second.ToString());
        }
      }
      if (!other_eq_cols.empty() &&
          props.Get(ochild).IsUniqueOn(other_eq_cols,
                                       /*null_rejecting=*/true)) {
        const bool dbl = dist_node->branch_local;
        const bool dsb = dist_node->sample_barrier;
        *dist_slot = std::move(dist_node->kids[0]);
        PropagateFlags(**dist_slot, dbl, dsb);
        dchild.is_base_group = false;
        node->is_base_group = false;
        const bool bl = node->branch_local;
        const bool sb = node->sample_barrier;
        node = MakeUnaryLogicalNode(LE{.operation = LO::kDistinct},
                                    std::move(node), "distinct_join_merge");
        PropagateFlags(*node, bl, sb);
        props.Invalidate();
        return rw + 1;
      }
    }
  }

  if (node->expr.operation != LO::kDistinct || node->kids.size() != 1) {
    return rw;
  }

  // distinct_over_distinct
  while (node->kids[0]->expr.operation == LO::kDistinct &&
         node->kids[0]->kids.size() == 1) {
    const bool bl = node->branch_local;
    const bool sb = node->sample_barrier;
    node = std::move(node->kids[0]);
    PropagateFlags(*node, bl, sb);
    ++rw;
    props.Invalidate();
  }

  LogicalNode& child = *node->kids[0];

  // distinct_inner_join_to_semijoin: DISTINCT(Projection(InnerJoin(L, R, P)))
  // where the projection references only columns from L (or only from R) is
  // equivalent to DISTINCT(Projection(SemiJoin(L, R, P))) (or swapped).
  if (node->expr.target_list.empty() &&
      child.expr.operation == LO::kProjection && child.kids.size() == 1 &&
      child.kids[0] != nullptr && !child.expr.target_list.empty() &&
      child.kids[0]->expr.operation == LO::kJoin &&
      child.kids[0]->expr.join_type == 0 && child.kids[0]->kids.size() == 2 &&
      !child.kids[0]->sample_barrier &&
      child.kids[0]->expr.target_list.empty() &&
      child.kids[0]->expr.output_schema.ColumnCount() == 0 &&
      rd::HasPred(child.kids[0]->expr)) {
    LogicalNode& jn = *child.kids[0];
    const StrSet lset = rd::RelSet(jn.kids[0]->relations);
    const StrSet rset = rd::RelSet(jn.kids[1]->relations);
    const bool disjoint =
        !lset.empty() && !rset.empty() &&
        rg::none_of(lset, [&](const Str& r) { return rset.contains(r); });
    if (disjoint && rg::all_of(child.expr.target_list, [&](const NE& ne) {
          return ne.expression && rd::SafePlannerExpression(m, ne.expression);
        })) {
      const bool only_l = rg::all_of(child.expr.target_list, [&](const NE& ne) {
        return ReferencesOnly(ne.expression, lset);
      });
      const bool only_r =
          !only_l && rg::all_of(child.expr.target_list, [&](const NE& ne) {
            return ReferencesOnly(ne.expression, rset);
          });
      if (only_l || only_r) {
        const LogicalNode& kept = only_l ? *jn.kids[0] : *jn.kids[1];
        StrSet proj_cols;
        for (const NE& ne : child.expr.target_list) {
          if (rd::IsCol(ne.expression)) {
            proj_cols.insert(rd::ColOf(ne.expression).ToString());
          }
        }
        // Only rewrite InnerJoin -> SemiJoin when the kept side is provably
        // unique on the projected columns so the enclosing DISTINCT is
        // eliminated; otherwise SemiHashJoin loses InnerJoin column pruning
        // and cardinality accuracy while still requiring HashDistinct.
        if (!proj_cols.empty() && props.Get(kept).IsUniqueOn(proj_cols)) {
          if (only_r) {
            std::swap(jn.kids[0], jn.kids[1]);
          }
          jn.expr.operation = LO::kSemiJoin;
          jn.expr.join_type = 0;
          jn.is_base_group = false;
          jn.tag_hint = "distinct_inner_to_semi:";
          props.Invalidate();
          ++rw;
        }
      }
    }
  }

  // distinct_over_group_by
  if (child.expr.operation == LO::kAggregation) {
    const LE& agg = child.expr;
    const auto& keys =
        agg.grouping_sets.empty() ? agg.partition_by : agg.grouping_sets;
    if (!keys.empty()) {
      std::vector<bool> used(agg.target_list.size(), false);
      const bool all = rg::all_of(keys, [&](const Expr& k) {
        if (!k) {
          return false;
        }
        for (size_t j = 0; j < agg.target_list.size(); ++j) {
          if (!used[j] && MatchesGroupKey(k, agg.target_list[j].expression)) {
            used[j] = true;
            return true;
          }
        }
        return false;
      });
      if (all) {
        const bool bl = node->branch_local;
        const bool sb = node->sample_barrier;
        node = std::move(node->kids[0]);
        PropagateFlags(*node, bl, sb);
        props.Invalidate();
        return rw + 1;
      }
    }
  }

  // pk_unique_distinct_elimination
  const LogicalNode* prop_node = &child;
  StrSet cols;
  if (child.expr.operation == LO::kProjection && child.kids.size() == 1) {
    prop_node = child.kids[0].get();
    for (const NE& t : child.expr.target_list) {
      if (rd::IsCol(t.expression)) {
        cols.insert(rd::ColOf(t.expression).ToString());
      }
    }
  } else {
    const auto& sc = m.GetTableSchemas();
    const Schema* sch = &child.expr.output_schema;
    if (child.expr.operation == LO::kScan && sch->ColumnCount() == 0) {
      auto it = sc.find(child.expr.table);
      if (it == sc.end() && child.relations.size() == 1) {
        it = sc.find(child.relations[0]);
      }
      if (it != sc.end()) {
        sch = &it->second;
      }
    }
    for (size_t i = 0; i < sch->ColumnCount(); ++i) {
      cols.insert(sch->GetColumn(i).Name().ToString());
    }
  }
  if (!cols.empty() && props.Get(*prop_node).IsUniqueOn(cols)) {
    const bool bl = node->branch_local;
    const bool sb = node->sample_barrier;
    node = std::move(node->kids[0]);
    PropagateFlags(*node, bl, sb);
    props.Invalidate();
    return rw + 1;
  }
  return rw;
}

// ============================================================================
// Pass 11: simplify_sorts_and_limits (4 rules)
// ============================================================================

bool ExprOrderInsensitive(const Expr& e) {  // NOLINT(misc-no-recursion)
  static constexpr std::array<AT, 29> kSafe{AT::kCount,
                                            AT::kSum,
                                            AT::kAvg,
                                            AT::kMin,
                                            AT::kMax,
                                            AT::kLogicalAnd,
                                            AT::kLogicalOr,
                                            AT::kCountIf,
                                            AT::kVarSamp,
                                            AT::kVarPop,
                                            AT::kStddevSamp,
                                            AT::kStddevPop,
                                            AT::kCovarSamp,
                                            AT::kCovarPop,
                                            AT::kCorr,
                                            AT::kBitAnd,
                                            AT::kBitOr,
                                            AT::kBitXor,
                                            AT::kApproxCountDistinct,
                                            AT::kMode,
                                            AT::kRegrSlope,
                                            AT::kRegrIntercept,
                                            AT::kRegrCount,
                                            AT::kRegrR2,
                                            AT::kRegrAvgX,
                                            AT::kRegrAvgY,
                                            AT::kRegrSxx,
                                            AT::kRegrSyy,
                                            AT::kRegrSxy};
  if (!e) {
    return true;
  }
  if (e->Type() == TT::kAggregateExp) {
    const auto& a = e->AsAggregateExpression();
    const AggregateTraits traits = GetAggregateTraits(a.GetType());
    if (!a.InnerOrderBy().empty() || a.InnerLimit().has_value() ||
        traits.order_sensitive || !traits.is_deterministic ||
        !rd::Has(kSafe, a.GetType())) {
      return false;
    }
  }
  return rg::all_of(ExpressionChildren(e), ExprOrderInsensitive);
}

bool SortKeysSafeToDrop(const Memo& m, const LE& sort_expr) {
  return rg::all_of(sort_expr.target_list, [&](const NE& t) {
    return !t.expression || rd::SafePlannerExpression(m, t.expression);
  });
}

bool SortDeliversWindowSpec(const LE& sort,
                            const WindowFunctionCallExpression& call) {
  const size_t np = call.partition_by.size();
  if (sort.target_list.size() != sort.sort_ascending.size() ||
      sort.target_list.size() != np + call.order_by.size()) {
    return false;
  }
  for (size_t i = 0; i < np; ++i) {
    if (!sort.target_list[i].expression ||
        sort.target_list[i].expression->ToString() !=
            rd::ExprText(call.partition_by[i])) {
      return false;
    }
  }
  for (size_t j = 0; j < call.order_by.size(); ++j) {
    const auto& t = call.order_by[j];
    const size_t i = np + j;
    if (!t.expression || !sort.target_list[i].expression ||
        t.expression->ToString() !=
            sort.target_list[i].expression->ToString() ||
        t.ascending != sort.sort_ascending[i] ||
        t.nulls_first.value_or(t.ascending) !=
            rd::NullsAt(sort.sort_nulls_first, i)
                .value_or(sort.sort_ascending[i])) {
      return false;
    }
  }
  return true;
}

bool WindowCallIgnoresInputOrder(const WindowFunctionCallExpression& call,
                                 const LE& child_sort) {
  if (!call.order_by.empty()) {
    // Keep child sort when it already delivers the exact window order so
    // `limit_prefix_ordered_window` can fold `Limit(Window(Sort))` to TopN.
    return !SortDeliversWindowSpec(child_sort, call);
  }
  const Str fn = AsciiToUpper(call.function);
  if (!rd::OneOf(SV(fn), "COUNT", "SUM", "AVG", "MIN", "MAX", "LOGICAL_AND",
                 "LOGICAL_OR", "BIT_AND", "BIT_OR", "BIT_XOR")) {
    return false;
  }
  return !call.has_frame ||
         (call.frame_start.type == WindowFrameBoundType::kUnboundedPreceding &&
          call.frame_end.type == WindowFrameBoundType::kUnboundedFollowing);
}

bool IsSortPrefix(const LE& p, const LE& f) {
  if (p.target_list.size() > f.target_list.size()) {
    return false;
  }
  for (size_t i = 0; i < p.target_list.size(); ++i) {
    if (!p.target_list[i].expression || !f.target_list[i].expression ||
        p.target_list[i].expression->ToString() !=
            f.target_list[i].expression->ToString() ||
        p.sort_ascending[i] != f.sort_ascending[i] ||
        rd::NullsAt(p.sort_nulls_first, i) !=
            rd::NullsAt(f.sort_nulls_first, i)) {
      return false;
    }
  }
  return true;
}

size_t SimplifySortsAndLimitsRec(const Memo& m, PropCache& props,
                                 NodePtr& node) {  // NOLINT(misc-no-recursion)
  if (!node || node->expr.operation == LO::kEmpty) {
    return 0;
  }
  size_t rw = 0;
  for (auto& kid : node->kids) {
    rw += SimplifySortsAndLimitsRec(m, props, kid);
  }

  // OrderDemandDrop: eliminate redundant non-limited kSort beneath unordered
  // consumers (joins, set ops, standard DISTINCT, order-insensitive agg).
  const LO op = node->expr.operation;
  if (rd::OneOf(op, LO::kJoin, LO::kCrossJoin, LO::kOuterJoin, LO::kSemiJoin,
                LO::kAntiJoin) ||
      rd::IsSetOp(op)) {
    for (NodePtr& kid : node->kids) {
      while (kid && kid->expr.operation == LO::kSort && kid->kids.size() == 1 &&
             SortKeysSafeToDrop(m, kid->expr)) {
        NodePtr srt = std::move(kid);
        PropagateFlags(*srt->kids[0], srt->branch_local, srt->sample_barrier);
        kid = std::move(srt->kids[0]);
        node->is_base_group = false;
        ++rw;
      }
    }
  }

  if (node->kids.size() != 1) {
    return rw;
  }

  // Drop constant sort keys, deduplicate repeated sort keys, and prune trailing
  // sort keys once a prefix uniquely determines every row of the child (e.g.
  // `ORDER BY 1, b` -> `ORDER BY b`, `ORDER BY pk, col` -> `ORDER BY pk`, and
  // `ORDER BY id, id` -> `ORDER BY id`), preserving throwing expressions and
  // WITH TIES tie semantics.
  if (rd::OneOf(node->expr.operation, LO::kSort, LO::kTopN) &&
      !node->expr.with_ties && !node->expr.target_list.empty() &&
      node->expr.target_list.size() == node->expr.sort_ascending.size()) {
    const LE& e = node->expr;
    const LogicalNode* prop_src = node->kids[0].get();
    const TVec* proj_map = nullptr;
    if (prop_src->expr.operation == LO::kProjection &&
        prop_src->kids.size() == 1 && prop_src->kids[0] != nullptr) {
      proj_map = &prop_src->expr.target_list;
      prop_src = prop_src->kids[0].get();
    }
    const LP& lp = props.Get(*prop_src);
    auto resolve_unique_col = [&](const Expr& ke) -> std::optional<Col> {
      if (!ke || CollationOfExpression(ke) != Collation::kNone) {
        return std::nullopt;
      }
      Expr resolved = ke;
      if (proj_map != nullptr) {
        auto mapped = rd::RewriteThroughOutputs(ke, *proj_map);
        if (!mapped || !*mapped) {
          return std::nullopt;
        }
        resolved = std::move(*mapped);
      }
      if (!rd::IsCol(resolved) ||
          CollationOfExpression(resolved) != Collation::kNone) {
        return std::nullopt;
      }
      Col c = rd::ColOf(resolved);
      if (c.name.empty() || c.name == "*") {
        return std::nullopt;
      }
      if (c.schema.empty() && prop_src->relations.size() == 1) {
        c.schema = prop_src->relations[0];
      }
      if (c.schema.empty()) {
        return std::nullopt;
      }
      const Column* meta = rd::LookupMemoCol(m, c);
      if (meta == nullptr ||
          rd::OneOf(meta->Type(), VT::kNull, VT::kDouble, VT::kArray,
                    VT::kStruct) ||
          CollationOf(meta->GetCollation()) != Collation::kNone) {
        return std::nullopt;
      }
      if (!lp.IsNotNull(c.ToString())) {
        return std::nullopt;
      }
      return c;
    };
    StrSet seen_exprs;
    StrSet prefix_cols;
    std::vector<size_t> keep_idx;
    keep_idx.reserve(e.target_list.size());
    bool unique_reached = false;
    for (size_t i = 0; i < e.target_list.size(); ++i) {
      const Expr& ke = e.target_list[i].expression;
      const bool safe = !ke || rd::SafePlannerExpression(m, ke);
      if (ke && rd::IsConst(ke) && !ContainsParameterSlot(ke)) {
        continue;
      }
      if (unique_reached && safe) {
        continue;
      }
      const Str txt = ke ? ke->ToString() : Str{};
      if (!txt.empty() && safe && !seen_exprs.insert(txt).second) {
        continue;
      }
      keep_idx.push_back(i);
      if (!unique_reached) {
        if (const auto uc = resolve_unique_col(ke)) {
          prefix_cols.insert(uc->ToString());
          if (lp.IsUniqueOn(prefix_cols)) {
            unique_reached = true;
          }
        }
      }
    }
    if (keep_idx.empty()) {
      const bool bl = node->branch_local;
      const bool sb = node->sample_barrier;
      if (node->expr.operation == LO::kTopN &&
          node->expr.limit_count.has_value()) {
        node =
            MakeLimitNode(std::move(node->kids[0]), *node->expr.limit_count,
                          node->expr.limit_offset, "const-topn-to-limit:", bl);
        PropagateFlags(*node, bl, sb);
      } else {
        node = std::move(node->kids[0]);
        PropagateFlags(*node, bl, sb);
      }
      return rw + 1;
    }
    if (keep_idx.size() < e.target_list.size()) {
      TVec new_tl;
      std::vector<bool> new_asc;
      std::vector<std::optional<bool>> new_nf;
      new_tl.reserve(keep_idx.size());
      new_asc.reserve(keep_idx.size());
      if (!e.sort_nulls_first.empty()) {
        new_nf.reserve(keep_idx.size());
      }
      for (const size_t idx : keep_idx) {
        new_tl.push_back(e.target_list[idx]);
        new_asc.push_back(e.sort_ascending[idx]);
        if (!e.sort_nulls_first.empty()) {
          new_nf.push_back(idx < e.sort_nulls_first.size()
                               ? e.sort_nulls_first[idx]
                               : std::nullopt);
        }
      }
      node->expr.target_list = std::move(new_tl);
      node->expr.sort_ascending = std::move(new_asc);
      node->expr.sort_nulls_first = std::move(new_nf);
      node->is_base_group = false;
      ++rw;
    }
  }

  // sort_merge_of_compatible_orders
  if (node->expr.operation == LO::kSort &&
      node->kids[0]->expr.operation == LO::kSort &&
      node->kids[0]->kids.size() == 1 &&
      node->expr.target_list.size() == node->expr.sort_ascending.size() &&
      node->kids[0]->expr.target_list.size() ==
          node->kids[0]->expr.sort_ascending.size()) {
    if (IsSortPrefix(node->expr, node->kids[0]->expr)) {
      const bool bl = node->branch_local;
      const bool sb = node->sample_barrier;
      node = std::move(node->kids[0]);
      PropagateFlags(*node, bl, sb);
      return rw + 1;
    }
    if (IsSortPrefix(node->kids[0]->expr, node->expr)) {
      NodePtr inner = std::move(node->kids[0]);
      PropagateFlags(*node, inner->branch_local, inner->sample_barrier);
      node->kids[0] = std::move(inner->kids[0]);
      node->is_base_group = false;
      return rw + 1;
    }
  }

  // eliminate_sort_under_unordered_consumer (kAggregation & standard kDistinct)
  if (node->expr.operation == LO::kDistinct && node->expr.target_list.empty() &&
      node->kids[0]->expr.operation == LO::kSort &&
      node->kids[0]->kids.size() == 1 &&
      SortKeysSafeToDrop(m, node->kids[0]->expr)) {
    NodePtr srt = std::move(node->kids[0]);
    PropagateFlags(*node, srt->branch_local, srt->sample_barrier);
    node->kids[0] = std::move(srt->kids[0]);
    node->is_base_group = false;
    return rw + 1;
  }
  if (node->expr.operation == LO::kAggregation &&
      node->kids[0]->expr.operation == LO::kSort &&
      node->kids[0]->kids.size() == 1 &&
      SortKeysSafeToDrop(m, node->kids[0]->expr)) {
    const LE& e = node->expr;
    if ((!rd::HasPred(e) || ExprOrderInsensitive(*e.predicate)) &&
        rg::all_of(e.target_list, [](const NE& t) {
          return ExprOrderInsensitive(t.expression);
        })) {
      NodePtr srt = std::move(node->kids[0]);
      PropagateFlags(*node, srt->branch_local, srt->sample_barrier);
      node->kids[0] = std::move(srt->kids[0]);
      node->is_base_group = false;
      return rw + 1;
    }
  }
  if (node->expr.operation == LO::kWindow &&
      node->kids[0]->expr.operation == LO::kSort &&
      node->kids[0]->kids.size() == 1 &&
      SortKeysSafeToDrop(m, node->kids[0]->expr) &&
      !node->expr.target_list.empty() &&
      rg::all_of(node->expr.target_list, [&](const NE& t) {
        return t.expression && t.expression->Type() == TT::kWindowFunctionExp &&
               WindowCallIgnoresInputOrder(
                   t.expression->AsWindowFunctionCallExpression(),
                   node->kids[0]->expr);
      })) {
    NodePtr srt = std::move(node->kids[0]);
    PropagateFlags(*node, srt->branch_local, srt->sample_barrier);
    node->kids[0] = std::move(srt->kids[0]);
    node->is_base_group = false;
    return rw + 1;
  }

  if (node->expr.operation == LO::kLimit) {
    // merge_limits
    while (node->kids[0]->expr.operation == LO::kLimit &&
           node->kids[0]->kids.size() == 1 &&
           node->expr.prior_limit_offset == 0 && !node->expr.with_ties &&
           node->kids[0]->expr.prior_limit_offset == 0 &&
           !node->kids[0]->expr.with_ties) {
      const LE& in = node->kids[0]->expr;
      size_t off = 0;
      if (__builtin_add_overflow(in.limit_offset, node->expr.limit_offset,
                                 &off)) {
        break;
      }
      const bool skips_all = in.limit_count.has_value() &&
                             node->expr.limit_offset >= *in.limit_count;
      if (skips_all && !KidsSafeToDrop(m, *node->kids[0])) {
        break;
      }
      NodePtr inner = std::move(node->kids[0]);
      const bool bl = node->branch_local || inner->branch_local;
      const bool sb = node->sample_barrier || inner->sample_barrier;
      if (skips_all) {
        node = MakeEmpty(std::move(inner->kids[0]), bl, sb);
        return rw + 1;
      }
      const std::optional<size_t> rem =
          inner->expr.limit_count.has_value()
              ? std::optional<size_t>(*inner->expr.limit_count -
                                      node->expr.limit_offset)
              : std::nullopt;
      const std::optional<size_t> cnt =
          !rem.has_value() ? node->expr.limit_count
                           : (!node->expr.limit_count.has_value()
                                  ? rem
                                  : std::optional<size_t>(std::min(
                                        *node->expr.limit_count, *rem)));
      node->expr.limit_count = cnt;
      node->expr.limit_offset = off;
      constexpr uint32_t kLimitPushFlags = kRboUnionLimitPushed |
                                           kRboLeftJoinLimitPushed |
                                           kRboOneToOneLimitPushed;
      const uint32_t inner_push_flags = inner->rbo_flags & kLimitPushFlags;
      node->rbo_flags = (node->rbo_flags & ~kLimitPushFlags) | inner_push_flags;
      node->rbo_input_fingerprint =
          (inner_push_flags &
           (kRboUnionLimitPushed | kRboLeftJoinLimitPushed)) != 0
              ? inner->rbo_input_fingerprint
              : 0U;
      node->kids[0] = std::move(inner->kids[0]);
      node->is_base_group = false;
      PropagateFlags(*node, bl, sb);
      ++rw;
    }

    // limit_push_through_sort
    if (node->expr.limit_count.has_value() && *node->expr.limit_count != 0 &&
        node->expr.limit_offset == 0 && node->expr.prior_limit_offset == 0 &&
        node->kids[0]->expr.operation == LO::kSort &&
        node->kids[0]->kids.size() == 1) {
      NodePtr srt = std::move(node->kids[0]);
      const bool bl = node->branch_local || srt->branch_local;
      const bool sb = node->sample_barrier || srt->sample_barrier;
      LE topn = MakeTopNExpr(srt->expr, node->expr.limit_count, 0,
                             node->expr.with_ties, 0, srt->expr.output_schema);
      node = MakeUnaryLogicalNode(std::move(topn), std::move(srt->kids[0]),
                                  "topn");
      PropagateFlags(*node, bl, sb);
      return rw + 1;
    }
  }
  return rw;
}

// ============================================================================
// Pass 12: push_limit_topn_through_proj (2 rules)
// ============================================================================

size_t PushLimitTopNThroughProjRec(
    const Memo& m, NodePtr& node) {  // NOLINT(misc-no-recursion)
  if (!node || node->expr.operation == LO::kEmpty) {
    return 0;
  }
  size_t rw = 0;
  if (node->kids.size() == 1 &&
      node->kids[0]->expr.operation == LO::kProjection &&
      node->kids[0]->kids.size() == 1) {
    const LogicalNode& proj_ref = *node->kids[0];
    StrSet anti_rels;
    CollectDirectAntiRightRels(*proj_ref.kids[0], &anti_rels);
    const bool proj_needs_anti_fold =
        TargetsTouchRels(proj_ref.expr.target_list, anti_rels);

    // push_limit_through_projection
    if (node->expr.operation == LO::kLimit && !node->expr.with_ties &&
        !proj_needs_anti_fold) {
      const bool bl = node->branch_local;
      const bool sb = node->sample_barrier;
      const std::optional<size_t> cnt = node->expr.limit_count;
      const size_t off = node->expr.limit_offset;
      const size_t prior = node->expr.prior_limit_offset;
      NodePtr proj = std::move(node->kids[0]);
      proj->kids[0] = MakeLimitNode(std::move(proj->kids[0]), cnt, off,
                                    "lim-below-proj:", bl, prior);
      proj->is_base_group = false;
      PropagateFlags(*proj, bl, sb);
      node = std::move(proj);
      ++rw;
    } else if (node->expr.operation == LO::kTopN && !proj_needs_anti_fold &&
               rg::all_of(proj_ref.expr.target_list, [&](const NE& ne) {
                 return ne.expression &&
                        rd::SafePlannerExpression(m, ne.expression);
               })) {
      // topn_push_through_projection
      TVec keys;
      keys.reserve(node->expr.target_list.size());
      bool ok = true;
      for (const NE& k : node->expr.target_list) {
        auto t =
            rd::RewriteThroughOutputs(k.expression, proj_ref.expr.target_list);
        if (!t || !*t || !rd::SafePlannerExpression(m, *t) ||
            ExprTouchesRels(*t, anti_rels)) {
          ok = false;
          break;
        }
        keys.emplace_back("", std::move(*t));
      }
      if (ok && !keys.empty()) {
        const bool bl = node->branch_local;
        const bool sb = node->sample_barrier;
        LE topn =
            MakeTopNExpr(node->expr, node->expr.limit_count,
                         node->expr.limit_offset, node->expr.with_ties,
                         node->expr.prior_limit_offset, {}, std::move(keys));
        NodePtr proj = std::move(node->kids[0]);
        NodePtr tn = MakeUnaryLogicalNode(
            std::move(topn), std::move(proj->kids[0]), "topn-below-proj:");
        tn->branch_local = tn->branch_local || bl;
        proj->kids[0] = std::move(tn);
        proj->is_base_group = false;
        PropagateFlags(*proj, bl, sb);
        node = std::move(proj);
        ++rw;
      }
    }
  }
  for (auto& kid : node->kids) {
    rw += PushLimitTopNThroughProjRec(m, kid);
  }
  return rw;
}

// ============================================================================
// Pass 13: push_limit_topn_through_union_all (2 rules)
// ============================================================================

size_t PushLimitTopNThroughUnionAllRec(
    const Memo& m,  // NOLINT(misc-no-recursion)
    NodePtr& node) {
  if (!node || node->expr.operation == LO::kEmpty) {
    return 0;
  }
  size_t rw = 0;
  if (node->kids.size() == 1 &&
      node->kids[0]->expr.operation == LO::kUnionAll &&
      node->kids[0]->kids.size() >= 2) {
    LogicalNode& u = *node->kids[0];
    // union_all_push_limit (re-arms when cap strictly tightens).
    if (node->expr.operation == LO::kLimit && !node->expr.with_ties &&
        node->expr.limit_count.has_value() && *node->expr.limit_count != 0) {
      size_t cap = 0;
      if (!__builtin_add_overflow(node->expr.limit_offset,
                                  *node->expr.limit_count, &cap)) {
        const bool was_pushed = (node->rbo_flags & kRboUnionLimitPushed) != 0;
        const bool can_push =
            was_pushed ? (cap < node->rbo_input_fingerprint)
                       : !u.tag_hint.starts_with("union-limit-setop:");
        const bool all_capped =
            can_push && rg::all_of(u.kids, [&](const NodePtr& k) {
              return k->expr.operation == LO::kLimit &&
                     k->expr.limit_offset == 0 &&
                     k->expr.limit_count.has_value() &&
                     *k->expr.limit_count <= cap;
            });
        if (can_push && !all_capped) {
          for (auto& k : u.kids) {
            if (k->expr.operation == LO::kLimit && k->expr.limit_offset == 0 &&
                !k->expr.with_ties && k->expr.limit_count.has_value()) {
              if (*k->expr.limit_count > cap) {
                k->expr.limit_count = cap;
                k->is_base_group = false;
              }
            } else {
              k = MakeLimitNode(std::move(k), cap, 0,
                                "union-limit:", node->branch_local);
            }
          }
          u.tag_hint = "union-limit-setop:";
          u.is_base_group = false;
          node->rbo_flags |= kRboUnionLimitPushed;
          node->rbo_input_fingerprint = cap;
          ++rw;
        }
      }
    } else if (node->expr.operation == LO::kTopN &&
               (node->rbo_flags & kRboUnionTopNPushed) == 0 &&
               !u.tag_hint.starts_with("topn_union_pushed:")) {
      // disjoint_union_topn_branch_order: when the leading TopN key has
      // pairwise-distinct non-NULL constant tags across every UNION ALL
      // branch, sort the branches in leading-key order, push the remaining
      // TopN/Limit into each branch, and replace the outer TopN with kLimit
      // so later branches are never opened once the limit is satisfied.
      if (!u.sample_barrier &&
          ValidTotalLimit(m, node->expr, /*is_topn=*/true).has_value() &&
          !node->expr.target_list.empty() &&
          rd::IsCol(node->expr.target_list[0].expression) &&
          CollationOfExpression(node->expr.target_list[0].expression) ==
              Collation::kNone) {
        const size_t total = *ValidTotalLimit(m, node->expr, /*is_topn=*/true);
        const auto ucols = NodeUnionOutputNames(m, u);
        if (ucols) {
          const Str& lead_name =
              rd::ColOf(node->expr.target_list[0].expression).name;
          auto eq = [&](const Str& s) {
            return IdentifierEquals(s, lead_name);
          };
          const auto lit = rg::find_if(*ucols, eq);
          std::vector<Value> tags;
          if (lit != ucols->end() &&
              rg::find_if(lit + 1, ucols->end(), eq) == ucols->end() &&
              HasDisjointBranchTags(m, u.kids,
                                    static_cast<size_t>(lit - ucols->begin()),
                                    &tags)) {
            const bool has_tail = node->expr.target_list.size() > 1;
            std::vector<TVec> tail_keys;
            bool tail_ok = true;
            if (has_tail) {
              tail_keys.reserve(u.kids.size());
              for (const NodePtr& k : u.kids) {
                const auto bo = NodeOutputColumns(m, *k);
                if (!bo || bo->size() != ucols->size()) {
                  tail_ok = false;
                  break;
                }
                TVec bkeys(node->expr.target_list.begin() + 1,
                           node->expr.target_list.end());
                for (NE& bk : bkeys) {
                  auto rm = rd::RemapUnionExprToBranch(bk.expression, *ucols,
                                                       *bo, false);
                  if (!rm) {
                    tail_ok = false;
                    break;
                  }
                  bk.expression = std::move(*rm);
                }
                if (!tail_ok) {
                  break;
                }
                tail_keys.push_back(std::move(bkeys));
              }
            }
            if (tail_ok) {
              std::vector<size_t> order(u.kids.size());
              for (size_t i = 0; i < order.size(); ++i) {
                order[i] = i;
              }
              const bool lead_asc = node->expr.sort_ascending[0];
              rg::sort(order, [&](size_t a, size_t b) {
                return lead_asc ? (tags[a] < tags[b]) : (tags[b] < tags[a]);
              });
              const bool bl = node->branch_local || u.branch_local;
              const bool sb = node->sample_barrier;
              const size_t out_limit = *node->expr.limit_count;
              const size_t out_offset = node->expr.limit_offset;
              std::vector<bool> tail_asc;
              std::vector<std::optional<bool>> tail_nf;
              if (has_tail) {
                tail_asc.assign(node->expr.sort_ascending.begin() + 1,
                                node->expr.sort_ascending.end());
                if (node->expr.sort_nulls_first.size() > 1) {
                  tail_nf.assign(node->expr.sort_nulls_first.begin() + 1,
                                 node->expr.sort_nulls_first.end());
                }
              }
              std::vector<NodePtr> reordered;
              reordered.reserve(order.size());
              for (const size_t idx : order) {
                if (has_tail) {
                  LE tn{.operation = LO::kTopN,
                        .target_list = std::move(tail_keys[idx]),
                        .sort_ascending = tail_asc,
                        .sort_nulls_first = tail_nf,
                        .limit_count = total,
                        .limit_offset = 0,
                        .with_ties = false};
                  reordered.push_back(MakeUnaryLogicalNode(
                      std::move(tn), std::move(u.kids[idx]),
                      "disjoint-union-topn-child:"));
                } else {
                  reordered.push_back(
                      MakeLimitNode(std::move(u.kids[idx]), total, 0,
                                    "disjoint-union-limit-child:", bl));
                }
              }
              u.kids = std::move(reordered);
              u.tag_hint = "disjoint_union_ordered:";
              u.is_base_group = false;
              node =
                  MakeLimitNode(std::move(node->kids[0]), out_limit, out_offset,
                                "disjoint-union-outer-limit:", bl);
              node->rbo_flags |= kRboUnionLimitPushed;
              node->rbo_input_fingerprint = total;
              PropagateFlags(*node, bl, sb);
              return rw + 1;
            }
          }
        }
      }
      // topn_push_through_union_all
      if (const auto total = ValidTotalLimit(m, node->expr, /*is_topn=*/true)) {
        const auto ucols = NodeUnionOutputNames(m, u);
        const auto& asc = node->expr.sort_ascending;
        const auto& nf = node->expr.sort_nulls_first;
        const auto keys_match = [&](const LE& c, const TVec& expected) {
          return c.sort_ascending == asc && c.sort_nulls_first == nf &&
                 rg::equal(c.target_list, expected,
                           [](const NE& a, const NE& b) {
                             return a.name == b.name &&
                                    rd::ExprText(a.expression) ==
                                        rd::ExprText(b.expression);
                           });
        };
        std::vector<TVec> all_bkeys;
        all_bkeys.reserve(u.kids.size());
        bool ok = true;
        for (const NodePtr& k : u.kids) {
          TVec bkeys = node->expr.target_list;
          const auto bo = ucols ? NodeOutputColumns(m, *k) : std::nullopt;
          if (bo) {
            if (bo->size() != ucols->size()) {
              ok = false;
              break;
            }
            for (NE& bk : bkeys) {
              auto rm =
                  rd::RemapUnionExprToBranch(bk.expression, *ucols, *bo, false);
              if (!rm) {
                ok = false;
                break;
              }
              bk.expression = std::move(*rm);
            }
            if (!ok) {
              break;
            }
          }
          if (k->expr.operation == LO::kTopN && k->expr.limit_offset == 0 &&
              k->expr.limit_count.has_value() &&
              *k->expr.limit_count <= *total && keys_match(k->expr, bkeys)) {
            ok = false;
            break;
          }
          all_bkeys.push_back(std::move(bkeys));
        }
        if (ok) {
          for (size_t i = 0; i < u.kids.size(); ++i) {
            LE tn = MakeTopNExpr(node->expr, *total, 0, false, 0, {},
                                 std::move(all_bkeys[i]));
            u.kids[i] = MakeUnaryLogicalNode(
                std::move(tn), std::move(u.kids[i]), "topn_union_child:");
          }
          u.tag_hint = "topn_union_pushed:";
          u.is_base_group = false;
          node->rbo_flags |= kRboUnionTopNPushed;
          ++rw;
        }
      }
    }
  }
  for (auto& kid : node->kids) {
    rw += PushLimitTopNThroughUnionAllRec(m, kid);
  }
  return rw;
}

// ============================================================================
// Pass 14: push_limit_topn_through_join (4 rules)
// ============================================================================

bool IsProvenOneToOneSide(const Memo& m, PropCache& props,
                          const LogicalNode& pnode, const LogicalNode& onode,
                          const Str& prel, const Str& orel, const Expr& jpred,
                          const SnapshotFkProofFn* snapshot_fk_proof) {
  if (onode.expr.operation != LO::kScan || onode.scan_filter ||
      onode.sample_barrier) {
    return false;
  }
  const auto conjs = SplitConjuncts(jpred);
  StrSet pcols, ocols;
  size_t eq_cnt = 0;
  for (const Expr& c : conjs) {
    const auto eq = rd::MatchColEq(c);
    if (!eq) {
      continue;
    }
    const bool l2r = eq->first.schema == prel && eq->second.schema == orel;
    if (!l2r && !(eq->first.schema == orel && eq->second.schema == prel)) {
      continue;
    }
    rd::InsertColumnMatcherNames(pcols, l2r ? eq->first : eq->second);
    rd::InsertColumnMatcherNames(ocols, l2r ? eq->second : eq->first);
    ++eq_cnt;
  }
  if (pcols.empty() || ocols.empty() || eq_cnt != conjs.size()) {
    return false;
  }
  const LP& olp = props.Get(onode);
  if (!olp.IsUniqueOn(ocols) ||
      !rg::all_of(ocols, [&](const Str& c) { return olp.IsNotNull(c); })) {
    return false;
  }
  if (m.IsProvenOneToOne(prel, orel)) {
    return true;
  }
  Str o_phys = !onode.expr.output_schema.Name().empty()
                   ? Str(onode.expr.output_schema.Name())
                   : onode.expr.table;
  if (o_phys.empty()) {
    return false;
  }
  if (conjs.size() != 1) {
    return false;
  }
  // Base-table FK metadata holds only while column values come directly from
  // `prel`'s scan; stop before any operator that can redefine or synthesize
  // columns (e.g. kProjection, kAggregation, kWindow, kUnnest).
  const LogicalNode* base = &pnode;
  while (rd::OneOf(base->expr.operation, LO::kSelection, LO::kSort,
                   LO::kDistinct) &&
         base->kids.size() == 1 && base->kids[0] != nullptr) {
    base = base->kids[0].get();
  }
  if (base->expr.operation != LO::kScan || base->relations.size() != 1 ||
      base->relations[0] != prel) {
    return false;
  }
  const LP& plp = props.Get(pnode);
  // Without an enforced catalog FK, a snapshot inclusion proof over the base
  // tables (non-null child values, each present in the unique parent key)
  // gives the same guarantee for this statement; the optimizer marks the plan
  // DependsOnSnapshotProof so it is never cached past a later write.
  const auto snapshot_proves = [&]() {
    if (snapshot_fk_proof == nullptr || !*snapshot_fk_proof) {
      return false;
    }
    const auto eq = rd::MatchColEq(conjs[0]);
    if (!eq) {
      return false;
    }
    const bool l2r = eq->first.schema == prel;
    const Col& ccol = l2r ? eq->first : eq->second;
    const Col& pcol = l2r ? eq->second : eq->first;
    return (*snapshot_fk_proof)(prel, ccol.name, orel, pcol.name);
  };
  const auto fk_it = m.GetTableForeignKeys().find(prel);
  if (fk_it == m.GetTableForeignKeys().end()) {
    return snapshot_proves();
  }
  for (const TableForeignKey& fk : fk_it->second) {
    if (!fk.enforced || fk.child_columns.size() != 1 ||
        fk.parent_columns.size() != 1 ||
        !IdentifierEquals(fk.parent_table, o_phys)) {
      continue;
    }
    const Str& ccol = fk.child_columns[0];
    const Str& pcol = fk.parent_columns[0];
    const bool child_matches = pcols.contains(ccol) ||
                               pcols.contains(prel + "." + ccol) ||
                               rg::any_of(pcols, [&](const Str& pc) {
                                 return IdentifierEquals(pc, ccol) ||
                                        IdentifierEquals(pc, prel + "." + ccol);
                               });
    const bool parent_matches =
        ocols.contains(pcol) || rg::any_of(ocols, [&](const Str& oc) {
          return IdentifierEquals(oc, pcol);
        });
    if (child_matches && parent_matches &&
        (plp.IsNotNull(prel + "." + ccol) || plp.IsNotNull(ccol))) {
      return true;
    }
  }
  return snapshot_proves();
}

size_t PushLimitTopNThroughJoinRec(
    const Memo& m, PropCache& props,  // NOLINT(misc-no-recursion)
    NodePtr& node, bool sample_safe,
    const SnapshotFkProofFn* snapshot_fk_proof) {
  if (!node || node->expr.operation == LO::kEmpty) {
    return 0;
  }
  size_t rw = 0;
  if (node->kids.size() == 1 && node->kids[0]->kids.size() == 2) {
    LogicalNode& j = *node->kids[0];
    const LE& e = node->expr;

    // push_limit_through_left_join: every left row yields >= 1 output row in
    // L LEFT JOIN R, so capping L to (count + offset) while retaining the outer
    // Limit is sound without a 1:1 or right-uniqueness proof whenever ON is
    // pure and non-throwing. Re-arms when `total` strictly tightens.
    if (e.operation == LO::kLimit && j.expr.operation == LO::kOuterJoin &&
        j.expr.join_type == 0 && !e.with_ties && e.limit_count.has_value() &&
        *e.limit_count != 0 && e.prior_limit_offset == 0 &&
        e.sort_ascending.empty() && e.sort_nulls_first.empty() &&
        e.target_list.empty()) {
      size_t total = 0;
      const bool was_pushed = (node->rbo_flags & kRboLeftJoinLimitPushed) != 0;
      if (!__builtin_add_overflow(*e.limit_count, e.limit_offset, &total) &&
          total != 0 && (!was_pushed || total < node->rbo_input_fingerprint) &&
          (!rd::HasPred(j.expr) ||
           rd::SafePlannerExpression(m, *j.expr.predicate))) {
        LogicalNode& l = *j.kids[0];
        const bool already =
            l.expr.operation == LO::kLimit && l.expr.limit_offset == 0 &&
            l.expr.limit_count.has_value() && *l.expr.limit_count <= total;
        if (!already) {
          if (l.expr.operation == LO::kLimit && l.expr.limit_offset == 0 &&
              !l.expr.with_ties && l.expr.limit_count.has_value()) {
            l.expr.limit_count = total;
            l.is_base_group = false;
          } else {
            j.kids[0] = MakeLimitNode(std::move(j.kids[0]), total, 0,
                                      "ojoin_limit_left:", node->branch_local);
          }
          j.tag_hint = "ojoin_limited_left:";
          j.is_base_group = false;
          node->rbo_flags |= kRboLeftJoinLimitPushed;
          node->rbo_input_fingerprint = total;
          ++rw;
          props.Invalidate();
        }
      }
    }

    // push_topn_with_ties_through_left_join
    if (e.operation == LO::kTopN && j.expr.operation == LO::kOuterJoin &&
        j.expr.join_type == 0 &&
        (node->rbo_flags & kRboLeftJoinTopNPushed) == 0 &&
        !j.tag_hint.starts_with("ojoin_topn_ties_join:") &&
        !platform::EnvTruthy("TINYLAMB_DISABLE_OUTER_FETCH_TIES") &&
        e.limit_count.has_value() && *e.limit_count != 0 &&
        e.prior_limit_offset == 0 && !e.target_list.empty() &&
        e.target_list.size() == e.sort_ascending.size() &&
        rd::HasPred(j.expr) &&
        rd::SafePlannerExpression(m, *j.expr.predicate)) {
      size_t total = 0;
      if (!__builtin_add_overflow(*e.limit_count, e.limit_offset, &total) &&
          total != 0) {
        const LogicalNode& l = *j.kids[0];
        const bool already =
            l.tag_hint.starts_with("ojoin_topn_ties_left:") ||
            (l.expr.limit_offset == 0 && l.expr.limit_count.has_value() &&
             *l.expr.limit_count <= total &&
             (l.expr.operation == LO::kLimit ||
              (l.expr.operation == LO::kTopN && l.expr.with_ties)));
        const auto has_ci = [](const StrVec& rels, const Str& s) {
          return rg::any_of(
              rels, [&](const Str& r) { return IdentifierEquals(r, s); });
        };
        const StrVec& lr = l.relations;
        const StrVec& rr = j.kids[1]->relations;
        bool any = false;
        const bool left_only =
            !already && rg::all_of(e.target_list, [&](const NE& k) {
              return rd::SafePlannerExpression(m, k.expression) &&
                     rg::all_of(
                         k.expression->TouchedColumns(), [&](const Col& c) {
                           any = true;
                           return !c.schema.empty() && has_ci(lr, c.schema) &&
                                  !has_ci(rr, c.schema);
                         });
            });
        if (left_only && any) {
          NodePtr tl = MakeUnaryLogicalNode(MakeTopNExpr(e, total, 0, true),
                                            std::move(j.kids[0]),
                                            "ojoin_topn_ties_left:");
          tl->branch_local = tl->branch_local || node->branch_local;
          j.kids[0] = std::move(tl);
          j.tag_hint = "ojoin_topn_ties_join:";
          j.is_base_group = false;
          node->rbo_flags |= kRboLeftJoinTopNPushed;
          ++rw;
          props.Invalidate();
        }
      }
    }

    // limit_push_through_proven_one_to_one_join &
    // topn_push_through_proven_one_to_one_join
    if (!sample_safe && rd::OneOf(e.operation, LO::kLimit, LO::kTopN) &&
        j.expr.operation == LO::kJoin && j.expr.join_type == 0 &&
        rd::HasPred(j.expr) && j.kids[0]->relations.size() == 1 &&
        j.kids[1]->relations.size() == 1) {
      const bool is_topn = e.operation == LO::kTopN;
      const uint32_t flag =
          is_topn ? kRboOneToOneTopNPushed : kRboOneToOneLimitPushed;
      const SV in_pfx = is_topn ? "topn_proven_join:" : "limit_proven_join:";
      const SV s_pfx =
          is_topn ? "topn_proven_one_to_one:" : "limit_proven_one_to_one:";
      const auto total =
          ((node->rbo_flags & flag) == 0 && !j.tag_hint.starts_with(in_pfx) &&
           (is_topn ||
            (!j.kids[0]->sample_barrier && !j.kids[1]->sample_barrier)))
              ? ValidTotalLimit(m, e, is_topn)
              : std::nullopt;
      if (total) {
        for (int s : {0, 1}) {
          const auto si = static_cast<size_t>(s);
          const auto oi = static_cast<size_t>(1 - s);
          const LogicalNode& pn = *j.kids[si];
          const LogicalNode& on = *j.kids[oi];
          const Str& pr = pn.relations[0];
          const Str& or_ = on.relations[0];
          const auto local = [&](const NE& k) {
            return k.expression && rg::all_of(k.expression->TouchedColumns(),
                                              [&](const Col& c) {
                                                return !c.schema.empty() &&
                                                       c.schema == pr;
                                              });
          };
          if (pn.tag_hint.starts_with(s_pfx) ||
              (is_topn && !rg::all_of(e.target_list, local)) ||
              !IsProvenOneToOneSide(m, props, pn, on, pr, or_,
                                    *j.expr.predicate, snapshot_fk_proof)) {
            continue;
          }
          if (is_topn) {
            NodePtr pl =
                MakeUnaryLogicalNode(MakeTopNExpr(e, *total, 0, false),
                                     std::move(j.kids[si]), Str(s_pfx));
            pl->branch_local = pl->branch_local || node->branch_local;
            j.kids[si] = std::move(pl);
          } else {
            j.kids[si] = MakeLimitNode(std::move(j.kids[si]), *total, 0,
                                       Str(s_pfx), node->branch_local);
          }
          j.tag_hint = Str(in_pfx);
          j.is_base_group = false;
          node->rbo_flags |= flag;
          ++rw;
          props.Invalidate();
          break;
        }
      }
    }
  }
  for (auto& kid : node->kids) {
    rw += PushLimitTopNThroughJoinRec(m, props, kid, sample_safe,
                                      snapshot_fk_proof);
  }
  return rw;
}

// ============================================================================
// Pass 15: simplify_and_schedule_windows (6 rules)
// ============================================================================

std::optional<size_t> TryNonNegInt64Const(const Expr& e) {
  if (!rd::IsConst(e) || ContainsParameterSlot(e)) {
    return std::nullopt;
  }
  const Value& v = rd::ValOf(e);
  return (!v.IsNull() && v.type == VT::kInt64 && !v.IsUnsigned() &&
          v.value.int_value >= 0)
             ? std::optional(static_cast<size_t>(v.value.int_value))
             : std::nullopt;
}

// Signed INT64 constants in {-1, 0, 1}: SUM(c) is bounded by row count (the
// same 64-bit invariant as COUNT(*)) and can neither overflow nor fail type
// checks, regardless of input schema.
bool IsUnitSignedInt64Const(const Expr& e) {
  if (!rd::IsConst(e) || ContainsParameterSlot(e)) {
    return false;
  }
  const Value& v = rd::ValOf(e);
  return !v.IsNull() && v.type == VT::kInt64 && !v.IsUnsigned() &&
         v.value.int_value >= -1 && v.value.int_value <= 1;
}

Str WindowSpecSig(const WindowFunctionCallExpression& call) {
  Str sig = std::to_string(call.partition_by.size()) + ":";
  for (const Expr& k : call.partition_by) {
    rd::AppendLen(sig, rd::ExprText(k), '/');
    sig.push_back(';');
  }
  sig += std::to_string(call.order_by.size()) + ":";
  for (const auto& t : call.order_by) {
    rd::AppendLen(sig, rd::ExprText(t.expression), '/');
    sig += t.ascending ? "/a1/n" : "/a0/n";
    sig += !t.nulls_first ? "d;" : (*t.nulls_first ? "1;" : "0;");
  }
  sig += (call.has_frame ? "frame:1:" : "frame:0:") +
         std::to_string(static_cast<int>(call.frame_unit)) + ":";
  for (const auto* b : {&call.frame_start, &call.frame_end}) {
    sig += std::to_string(static_cast<int>(b->type)) + "/";
    rd::AppendLen(sig, rd::ExprText(b->offset), '/');
    sig.push_back(';');
  }
  return sig + std::to_string(static_cast<int>(call.exclusion)) + ":";
}

bool WindowStableUnderTrunc(const WindowFunctionCallExpression& call) {
  const Str fn = AsciiToUpper(call.function);
  if (rd::OneOf(SV(fn), "ROW_NUMBER", "RANK", "DENSE_RANK", "LAG")) {
    return true;
  }
  if (rd::OneOf(SV(fn), "NTILE", "PERCENT_RANK", "CUME_DIST", "LEAD",
                "PERCENTILE_CONT", "PERCENTILE_DISC") ||
      !call.has_frame || call.frame_unit != WindowFrameUnit::kRows) {
    return false;
  }
  const auto ok = [](const WindowFrameBound& b) {
    return rd::OneOf(b.type, WindowFrameBoundType::kUnboundedPreceding,
                     WindowFrameBoundType::kCurrentRow) ||
           (b.type == WindowFrameBoundType::kOffsetPreceding &&
            TryNonNegInt64Const(b.offset).has_value());
  };
  return ok(call.frame_start) && ok(call.frame_end);
}

struct WindowPrefixGateInfo {
  size_t order_terms{0};
  bool stable{true};
};

std::optional<WindowPrefixGateInfo> CheckWindowPrefixGate(const LE& win) {
  if (win.target_list.empty()) {
    return std::nullopt;
  }
  WindowPrefixGateInfo gate;
  Str first_spec;
  for (const NE& t : win.target_list) {
    if (!t.expression || t.expression->Type() != TT::kWindowFunctionExp) {
      return std::nullopt;
    }
    const auto& call = t.expression->AsWindowFunctionCallExpression();
    const Str spec = WindowSpecSig(call);
    if (first_spec.empty()) {
      first_spec = spec;
      gate.order_terms = call.order_by.size();
    } else if (first_spec != spec) {
      return std::nullopt;
    }
    gate.stable = gate.stable && WindowStableUnderTrunc(call);
  }
  return gate;
}

bool SubtreeHasWindow(const LogicalNode& node) {  // NOLINT(misc-no-recursion)
  if (node.expr.operation == LO::kWindow) {
    return true;
  }
  return rg::any_of(node.kids, [](const NodePtr& k) {
    return k != nullptr && SubtreeHasWindow(*k);
  });
}

std::optional<std::vector<std::pair<Str, TVec>>> PartitionWindowRuns(
    const TVec& targets) {
  if (targets.size() < 2) {
    return std::nullopt;
  }
  std::vector<std::pair<Str, TVec>> runs;
  for (const NE& t : targets) {
    if (!t.expression || t.expression->Type() != TT::kWindowFunctionExp) {
      return std::nullopt;
    }
    const auto& call = t.expression->AsWindowFunctionCallExpression();
    Str spec = IntegerToString(call.partition_by.size()) + ':';
    for (const Expr& p : call.partition_by) {
      const Str text = rd::ExprText(p);
      spec += IntegerToString(text.size()) + '/' + text + ';';
    }
    if (runs.empty() || runs.back().first != spec) {
      runs.emplace_back(std::move(spec), TVec{t});
    } else {
      runs.back().second.push_back(t);
    }
  }
  return runs.size() >= 2 ? std::optional(std::move(runs)) : std::nullopt;
}

bool IsUnorderedPeerInvDirectWindow(const WindowFunctionCallExpression& call) {
  if (!call.order_by.empty() || !call.inner_order_by.empty() ||
      call.inner_limit.has_value()) {
    return false;
  }
  if (!rg::all_of(call.partition_by, rd::IsCol)) {
    return false;
  }
  const Str fn = AsciiToUpper(call.function);
  if (rd::OneOf(SV(fn), "RANK", "DENSE_RANK", "PERCENT_RANK", "CUME_DIST")) {
    return true;
  }
  const bool commutative_agg =
      rd::OneOf(SV(fn), "COUNT", "COUNTIF", "SUM", "AVG", "MIN", "MAX",
                "BIT_AND", "BIT_OR", "BIT_XOR", "LOGICAL_AND", "LOGICAL_OR",
                "BOOL_AND", "BOOL_OR", "EVERY", "VARIANCE", "VAR_SAMP",
                "VAR_POP", "STDDEV", "STDDEV_SAMP", "STDDEV_POP");
  if (!commutative_agg) {
    return false;
  }
  if (!call.has_frame) {
    return true;
  }
  return call.frame_unit != WindowFrameUnit::kRows &&
         call.frame_start.type == WindowFrameBoundType::kUnboundedPreceding &&
         call.frame_end.type == WindowFrameBoundType::kUnboundedFollowing;
}

// Mirrors OocWindowSink's R17 prefix-reuse condition: returns true when
// `targets` are pure window calls whose distinct PARTITION BY sets form a
// subset chain with every non-leading group unordered, peer-order-invariant,
// and direct-column-only so one WindowPlan can reuse a single sorted stream.
bool IsPrefixReusableWindowSet(const TVec& targets) {
  if (targets.size() < 2) {
    return false;
  }
  struct PartGroup {
    std::vector<Str> tokens;
    bool peer_inv_direct{true};
    bool has_order{false};
  };
  std::vector<PartGroup> groups;
  for (const NE& t : targets) {
    if (!t.expression || t.expression->Type() != TT::kWindowFunctionExp) {
      return false;
    }
    const auto& call = t.expression->AsWindowFunctionCallExpression();
    std::vector<Str> toks;
    toks.reserve(call.partition_by.size());
    for (const Expr& p : call.partition_by) {
      toks.push_back(rd::ExprText(p));
    }
    rg::sort(toks);
    toks.erase(std::unique(toks.begin(), toks.end()), toks.end());
    const bool ok = IsUnorderedPeerInvDirectWindow(call);
    const bool ordered = !call.order_by.empty();
    auto it = rg::find_if(groups,
                          [&](const PartGroup& g) { return g.tokens == toks; });
    if (it == groups.end()) {
      groups.push_back(PartGroup{std::move(toks), ok, ordered});
    } else {
      it->peer_inv_direct = it->peer_inv_direct && ok;
      it->has_order = it->has_order || ordered;
    }
  }
  if (groups.size() < 2) {
    return false;
  }
  const size_t ng = groups.size();
  size_t cur = 0;
  for (size_t i = 1; i < ng; ++i) {
    const bool better =
        groups[i].tokens.size() != groups[cur].tokens.size()
            ? groups[i].tokens.size() > groups[cur].tokens.size()
            : (groups[i].has_order && !groups[cur].has_order);
    if (better) {
      cur = i;
    }
  }
  std::vector<bool> used(ng, false);
  used[cur] = true;
  for (size_t step = 1; step < ng; ++step) {
    size_t best = ng;
    for (size_t cand = 0; cand < ng; ++cand) {
      if (used[cand] || !groups[cand].peer_inv_direct ||
          groups[cand].tokens.size() > groups[cur].tokens.size() ||
          !rg::includes(groups[cur].tokens, groups[cand].tokens)) {
        continue;
      }
      if (best == ng ||
          groups[cand].tokens.size() > groups[best].tokens.size()) {
        best = cand;
      }
    }
    if (best == ng) {
      return false;
    }
    used[best] = true;
    cur = best;
  }
  return true;
}

bool WindowNodePartitionMatchesCalls(const LE& win) {
  if (win.partition_by.empty()) {
    return true;
  }
  return rg::all_of(win.target_list, [&](const NE& t) {
    return t.expression && t.expression->Type() == TT::kWindowFunctionExp &&
           rg::equal(
               t.expression->AsWindowFunctionCallExpression().partition_by,
               win.partition_by, {}, rd::ExprText, rd::ExprText);
  });
}

// `input` is the child of the kWindow node that computes `t`.
bool WindowTargetSafeToDrop(const Memo& m, const LogicalNode& input,
                            const NE& t, const CteBodyMap* ctes = nullptr) {
  if (t.name.empty() || !t.expression) {
    return false;
  }
  if (t.expression->Type() != TT::kWindowFunctionExp) {
    return rd::SafePlannerExpression(m, t.expression);
  }
  const auto& call = t.expression->AsWindowFunctionCallExpression();
  const Str fn = AsciiToUpper(call.function);
  const bool lead_lag = rd::OneOf(SV(fn), "LEAD", "LAG");
  const bool needs_order = rd::OneOf(
      SV(fn), "RANK", "DENSE_RANK", "PERCENT_RANK", "CUME_DIST", "LAG", "LEAD");
  if (needs_order && call.order_by.empty()) {
    return false;
  }
  const bool safe_fn =
      rd::OneOf(SV(fn), "ROW_NUMBER", "RANK", "DENSE_RANK", "PERCENT_RANK",
                "CUME_DIST", "COUNT", "ANY_VALUE", "LOGICAL_AND",
                "LOGICAL_OR") ||
      (rd::OneOf(SV(fn), "FIRST_VALUE", "LAST_VALUE") &&
       call.args.size() == 1 && call.args[0] != nullptr) ||
      (rd::OneOf(SV(fn), "MIN", "MAX") && call.args.size() == 1 &&
       ExtremumCannotRaise(m, input, call.args[0], ctes)) ||
      (rd::OneOf(SV(fn), "BIT_AND", "BIT_OR", "BIT_XOR") &&
       call.args.size() == 1 &&
       BitAggregateCannotRaise(m, input, call.args[0], ctes)) ||
      (fn == "SUM" && call.args.size() == 1 &&
       IsUnitSignedInt64Const(call.args[0])) ||
      (lead_lag && (call.args.size() == 1 ||
                    (call.args.size() >= 2 && call.args.size() <= 3 &&
                     TryNonNegInt64Const(call.args[1]).has_value())));
  if (!safe_fn || !call.inner_order_by.empty() || call.inner_limit) {
    return false;
  }
  const auto expr_ok = [&](const Expr& x) {
    return rd::SafePlannerExpression(m, x);
  };
  // PARTITION BY only groups peers, so it accepts mixed collations.
  const auto order_ok = [&](const Expr& x) {
    return SortKeyCannotRaise(m, input, x, ctes);
  };
  const auto bound_ok = [&](const WindowFrameBound& fb) {
    if (!fb.offset) {
      return fb.type != WindowFrameBoundType::kOffsetPreceding &&
             fb.type != WindowFrameBoundType::kOffsetFollowing;
    }
    return call.frame_unit == WindowFrameUnit::kRows &&
           TryNonNegInt64Const(fb.offset).has_value();
  };
  return relational_detail::ValidateWindowFunctionCall(call).ok() &&
         !(call.has_frame && call.frame_unit == WindowFrameUnit::kGroups &&
           call.order_by.empty()) &&
         rg::all_of(call.args, expr_ok) &&
         rg::all_of(call.partition_by, expr_ok) &&
         rg::all_of(call.order_by, order_ok, &WindowOrderTerm::expression) &&
         (!call.where_filter || expr_ok(call.where_filter)) &&
         (!call.has_frame ||
          (bound_ok(call.frame_start) && bound_ok(call.frame_end)));
}

std::shared_ptr<WindowFunctionCallExpression> CloneWindowCallWithPartBy(
    const WindowFunctionCallExpression& w, std::vector<Expr> part_by) {
  auto cloned = std::make_shared<WindowFunctionCallExpression>();
  cloned->function = w.function;
  cloned->args = w.args;
  cloned->where_filter = w.where_filter;
  cloned->distinct = w.distinct;
  cloned->inner_order_by = w.inner_order_by;
  cloned->inner_limit = w.inner_limit;
  cloned->partition_by = std::move(part_by);
  cloned->order_by = w.order_by;
  cloned->frame_unit = w.frame_unit;
  cloned->frame_start = w.frame_start;
  cloned->frame_end = w.frame_end;
  cloned->has_frame = w.has_frame;
  cloned->exclusion = w.exclusion;
  cloned->respect_nulls = w.respect_nulls;
  cloned->ignore_nulls = w.ignore_nulls;
  return cloned;
}

bool FrameIncludesOnlyCurrentRowOnSingleton(
    const WindowFunctionCallExpression& call) {
  if (!call.has_frame) {
    return true;
  }
  if (call.exclusion != WindowFrameExclusion::kNone) {
    return false;
  }
  const bool start_ok = rd::OneOf(call.frame_start.type,
                                  WindowFrameBoundType::kUnboundedPreceding,
                                  WindowFrameBoundType::kCurrentRow);
  const bool end_ok =
      rd::OneOf(call.frame_end.type, WindowFrameBoundType::kCurrentRow,
                WindowFrameBoundType::kUnboundedFollowing);
  return start_ok && end_ok;
}

struct LagLeadScalarType {
  VT vt{VT::kNull};
  bool is_unsigned{false};
  bool is_bool{false};
  bool is_float32{false};
  uint8_t int_bits{64};
  uint8_t collation{0};
  DeclaredNumericKind numeric_kind{DeclaredNumericKind::kNone};
  uint8_t numeric_precision{0};
  uint8_t numeric_scale{0};
  Str cast_type_name;

  bool operator==(const LagLeadScalarType& o) const {
    return vt == o.vt && is_unsigned == o.is_unsigned && is_bool == o.is_bool &&
           is_float32 == o.is_float32 && int_bits == o.int_bits &&
           collation == o.collation && numeric_kind == o.numeric_kind &&
           numeric_precision == o.numeric_precision &&
           numeric_scale == o.numeric_scale;
  }
};

std::optional<LagLeadScalarType> ResolveLagLeadScalarType(
    const Memo& m, const LogicalNode& child, const Expr& e) {
  if (!e || HasExplicitCollation(e.get())) {
    return std::nullopt;
  }
  const auto scalar_vt_ok = [](VT vt) {
    return rd::OneOf(vt, VT::kInt64, VT::kDouble, VT::kNumeric, VT::kVarChar,
                     VT::kBytes, VT::kDate, VT::kTimestamp, VT::kDatetime,
                     VT::kTime, VT::kInterval);
  };
  if (rd::IsCol(e)) {
    Col c = rd::ColOf(e);
    if (c.schema.empty() && child.relations.size() == 1) {
      c.schema = child.relations[0];
    }
    const Column* meta = rd::LookupMemoCol(m, c);
    if (meta == nullptr || !scalar_vt_ok(meta->Type()) || meta->IsBool() ||
        meta->IsVector() || meta->GetCollation() != 0) {
      return std::nullopt;
    }
    const Str cast_name = meta->CastTargetTypeName();
    if (cast_name.empty()) {
      return std::nullopt;
    }
    return LagLeadScalarType{
        .vt = meta->Type(),
        .is_unsigned = meta->Type() == VT::kInt64 && meta->IsUnsigned(),
        .is_bool = meta->Type() == VT::kInt64 && meta->IsBool(),
        .is_float32 = meta->Type() == VT::kDouble && meta->IsFloat32(),
        .int_bits =
            meta->Type() == VT::kInt64 ? meta->IntegerBits() : uint8_t{64},
        .collation = meta->GetCollation(),
        .numeric_kind = meta->Type() == VT::kNumeric
                            ? meta->GetDeclaredNumericKind()
                            : DeclaredNumericKind::kNone,
        .numeric_precision = meta->Type() == VT::kNumeric
                                 ? meta->NumericPrecision()
                                 : uint8_t{0},
        .numeric_scale =
            meta->Type() == VT::kNumeric ? meta->NumericScale() : uint8_t{0},
        .cast_type_name = cast_name,
    };
  }
  if (rd::IsConst(e) && !ContainsParameterSlot(e)) {
    const Value& v = rd::ValOf(e);
    if (v.IsNull() || !scalar_vt_ok(v.type) || v.Collation() != 0) {
      return std::nullopt;
    }
    Str cast_name;
    DeclaredNumericKind nk = DeclaredNumericKind::kNone;
    uint8_t nscale = 0;
    switch (v.type) {
      case VT::kInt64:
        cast_name = v.IsUnsigned() ? "UINT64" : "INT64";
        break;
      case VT::kDouble:
        cast_name = "FLOAT64";
        break;
      case VT::kNumeric:
        nk = DeclaredNumericKind::kNumeric;
        nscale = v.AsNumeric().Scale();
        cast_name = "NUMERIC";
        break;
      case VT::kVarChar:
        cast_name = "STRING";
        break;
      case VT::kBytes:
        cast_name = "BYTES";
        break;
      case VT::kDate:
        cast_name = "DATE";
        break;
      case VT::kTimestamp:
        cast_name = "TIMESTAMP";
        break;
      case VT::kDatetime:
        cast_name = "DATETIME";
        break;
      case VT::kTime:
        cast_name = "TIME";
        break;
      case VT::kInterval:
        cast_name = "INTERVAL";
        break;
      default:
        return std::nullopt;
    }
    return LagLeadScalarType{
        .vt = v.type,
        .is_unsigned = v.IsUnsigned(),
        .collation = v.Collation(),
        .numeric_kind = nk,
        .numeric_scale = nscale,
        .cast_type_name = std::move(cast_name),
    };
  }
  return std::nullopt;
}

// Folds a window function whose PARTITION BY covers a proven NOT-NULL binary
// candidate key of child (every partition has exact size 1).
std::optional<Expr> TryFoldSingletonPartitionWindow(
    const Memo& m, const LogicalNode& child, const LP& lp,
    const WindowFunctionCallExpression& call) {
  if (call.partition_by.empty() || !HasAnyKey(lp) || call.where_filter ||
      !call.inner_order_by.empty() || call.inner_limit || call.ignore_nulls ||
      call.distinct) {
    return std::nullopt;
  }
  StrSet part_cols;
  for (const Expr& p : call.partition_by) {
    if (const auto ps = ResolveStrictKeyCol(m, child, p)) {
      part_cols.insert(*ps);
    }
  }
  if (part_cols.empty() ||
      !lp.IsUniqueOn(part_cols, /*null_rejecting=*/false)) {
    return std::nullopt;
  }
  const auto expr_safe = [&](const Expr& e) {
    return !e || rd::SafePlannerExpression(m, e);
  };
  if (!rg::all_of(call.args, expr_safe) ||
      !rg::all_of(call.partition_by, expr_safe) ||
      !rg::all_of(call.order_by,
                  [&](const auto& o) { return expr_safe(o.expression); })) {
    return std::nullopt;
  }
  const Str fn = AsciiToUpper(call.function);
  if (rd::OneOf(SV(fn), "ROW_NUMBER", "RANK", "DENSE_RANK")) {
    if (call.has_frame || (fn != "ROW_NUMBER" && call.order_by.empty())) {
      return std::nullopt;
    }
    return ConstantValueExp(Value(int64_t{1}));
  }
  if (rd::OneOf(SV(fn), "LAG", "LEAD")) {
    if (call.has_frame || call.order_by.empty() || call.args.empty() ||
        call.args.size() > 3) {
      return std::nullopt;
    }
    size_t off = 1;
    if (call.args.size() >= 2) {
      const auto parsed = TryNonNegInt64Const(call.args[1]);
      if (!parsed.has_value()) {
        return std::nullopt;
      }
      off = *parsed;
    }
    if (off == 0) {
      return call.args[0];
    }
    const auto arg0_ty = ResolveLagLeadScalarType(m, child, call.args[0]);
    if (!arg0_ty.has_value()) {
      return std::nullopt;
    }
    if (call.args.size() < 3 ||
        (rd::IsConst(call.args[2]) && !ContainsParameterSlot(call.args[2]) &&
         rd::ValOf(call.args[2]).IsNull())) {
      return std::make_shared<CastExpression>(ConstantValueExp(Value()),
                                              arg0_ty->cast_type_name);
    }
    const auto arg2_ty = ResolveLagLeadScalarType(m, child, call.args[2]);
    if (!arg2_ty.has_value() || *arg2_ty != *arg0_ty) {
      return std::nullopt;
    }
    return call.args[2];
  }
  if (!FrameIncludesOnlyCurrentRowOnSingleton(call)) {
    return std::nullopt;
  }
  if (fn == "COUNT") {
    if (call.args.empty() ||
        (call.args.size() == 1 && call.args[0] && rd::IsCol(call.args[0]) &&
         rd::ColOf(call.args[0]).name == "*")) {
      return ConstantValueExp(Value(int64_t{1}));
    }
    if (call.args.size() != 1 || !call.args[0]) {
      return std::nullopt;
    }
    if (rd::IsCol(call.args[0])) {
      Col c = rd::ColOf(call.args[0]);
      if (c.schema.empty() && child.relations.size() == 1) {
        c.schema = child.relations[0];
      }
      if (lp.IsNotNull(c.ToString())) {
        return ConstantValueExp(Value(int64_t{1}));
      }
    }
    return CaseExpressionExp({{UnaryExpressionExp(call.args[0], UO::kIsNull),
                               ConstantValueExp(Value(int64_t{0}))}},
                             ConstantValueExp(Value(int64_t{1})));
  }
  if (call.args.size() != 1 || !call.args[0]) {
    return std::nullopt;
  }
  if (rd::OneOf(SV(fn), "MIN", "MAX", "ANY_VALUE", "FIRST_VALUE",
                "LAST_VALUE")) {
    return call.args[0];
  }
  if (fn == "SUM" && rd::IsCol(call.args[0])) {
    Col c = rd::ColOf(call.args[0]);
    if (c.schema.empty() && child.relations.size() == 1) {
      c.schema = child.relations[0];
    }
    const Column* meta = rd::LookupMemoCol(m, c);
    if (meta != nullptr &&
        ((meta->Type() == VT::kInt64 && meta->IntegerBits() == 64 &&
          !meta->IsBool()) ||
         (meta->Type() == VT::kDouble && !meta->IsFloat32()) ||
         (meta->Type() == VT::kNumeric &&
          meta->GetDeclaredNumericKind() !=
              DeclaredNumericKind::kBigNumeric))) {
      return call.args[0];
    }
  }
  return std::nullopt;
}

Str WindowPartitionOrderKey(const WindowFunctionCallExpression& call) {
  Str key = IntegerToString(call.partition_by.size()) + ':';
  for (const Expr& p : call.partition_by) {
    const Str text = rd::ExprText(p);
    key += IntegerToString(text.size()) + '/' + text + ';';
  }
  key += IntegerToString(call.order_by.size()) + ':';
  for (const auto& t : call.order_by) {
    const Str text = rd::ExprText(t.expression);
    key += IntegerToString(text.size()) + '/' + text;
    key += t.ascending ? "/a1/n" : "/a0/n";
    key += !t.nulls_first ? "d;" : (*t.nulls_first ? "1;" : "0;");
  }
  return key;
}

size_t WindowSortPrefixOverlap(const WindowFunctionCallExpression& call,
                               const LE& sort_le) {
  if (sort_le.target_list.size() != sort_le.sort_ascending.size()) {
    return 0;
  }
  size_t matched = 0;
  const size_t np = call.partition_by.size();
  for (size_t i = 0; i < np && matched < sort_le.target_list.size(); ++i) {
    if (!sort_le.target_list[matched].expression ||
        sort_le.target_list[matched].expression->ToString() !=
            rd::ExprText(call.partition_by[i])) {
      return matched;
    }
    ++matched;
  }
  for (size_t j = 0;
       j < call.order_by.size() && matched < sort_le.target_list.size(); ++j) {
    const auto& wt = call.order_by[j];
    if (!wt.expression || !sort_le.target_list[matched].expression ||
        wt.expression->ToString() !=
            sort_le.target_list[matched].expression->ToString() ||
        wt.ascending != sort_le.sort_ascending[matched] ||
        wt.nulls_first.value_or(wt.ascending) !=
            rd::NullsAt(sort_le.sort_nulls_first, matched)
                .value_or(sort_le.sort_ascending[matched])) {
      return matched;
    }
    ++matched;
  }
  return matched;
}

// Computes the set of columns referenced above `node`'s children so that
// `no_op_window_elimination` does not re-introduce base columns pruned out of
// narrowed scans (`RuleContext::scan_projections`). Returns `std::nullopt`
// whenever full child width must be preserved.
std::optional<std::vector<Col>> ChildRequiredColsForWindowElim(
    const LogicalNode& node, const std::optional<std::vector<Col>>& above) {
  if (node.expr.output_schema.ColumnCount() > 0) {
    return std::nullopt;
  }
  const LO op = node.expr.operation;
  bool abort_prune = false;
  auto add_expr = [&](const Expr& e, std::vector<Col>* dst) {
    if (!e || abort_prune) {
      return;
    }
    if (ExpressionContainsQuery(e)) {
      abort_prune = true;
      return;
    }
    for (const Col& c : e->TouchedColumns()) {
      if (c.name == "*") {
        abort_prune = true;
        return;
      }
      dst->push_back(c);
    }
  };
  if (op == LO::kProjection) {
    if (node.expr.target_list.empty()) {
      return std::nullopt;
    }
    std::vector<Col> req;
    for (const NE& t : node.expr.target_list) {
      add_expr(t.expression, &req);
    }
    return abort_prune ? std::nullopt : std::optional(std::move(req));
  }
  if (op == LO::kAggregation) {
    if (node.expr.target_list.empty()) {
      return std::nullopt;
    }
    std::vector<Col> req;
    for (const Expr& e : node.expr.grouping_sets) {
      add_expr(e, &req);
    }
    for (const Expr& e : node.expr.partition_by) {
      add_expr(e, &req);
    }
    for (const NE& t : node.expr.target_list) {
      add_expr(t.expression, &req);
    }
    if (rd::HasPred(node.expr)) {
      add_expr(*node.expr.predicate, &req);
    }
    return abort_prune ? std::nullopt : std::optional(std::move(req));
  }
  if (op == LO::kLimit) {
    return above;
  }
  if (!above.has_value()) {
    return std::nullopt;
  }
  if (rd::OneOf(op, LO::kSelection, LO::kSort, LO::kTopN, LO::kWindow,
                LO::kJoin, LO::kOuterJoin, LO::kSemiJoin, LO::kAntiJoin,
                LO::kCrossJoin, LO::kUnnest)) {
    std::vector<Col> req = *above;
    add_expr(node.scan_filter, &req);
    if (rd::HasPred(node.expr)) {
      add_expr(*node.expr.predicate, &req);
    }
    if (node.expr.demand_guard) {
      add_expr(*node.expr.demand_guard, &req);
    }
    for (const NE& t : node.expr.target_list) {
      add_expr(t.expression, &req);
    }
    for (const Expr& e : node.expr.partition_by) {
      add_expr(e, &req);
    }
    for (const Expr& e : node.expr.grouping_sets) {
      add_expr(e, &req);
    }
    return abort_prune ? std::nullopt : std::optional(std::move(req));
  }
  return std::nullopt;
}

size_t SimplifyWindowsRec(const Memo& m,
                          PropCache& props,  // NOLINT(misc-no-recursion)
                          NodePtr& node,
                          const std::optional<std::vector<Col>>& req_above,
                          bool* eliminated_window, CteBodyMap* ctes) {
  if (!node || node->expr.operation == LO::kEmpty) {
    return 0;
  }
  const std::optional<std::vector<Col>> child_req =
      ChildRequiredColsForWindowElim(*node, req_above);
  size_t rw = 0;
  std::optional<CteBodyMap> outer_ctes;
  if (node->expr.operation == LO::kCteAnchor) {
    outer_ctes = *ctes;
  }
  for (auto& kid : node->kids) {
    rw += SimplifyWindowsRec(m, props, kid, child_req, eliminated_window, ctes);
    // The producer comes first, so its consumers see the rewritten body.
    if (kid && kid->expr.operation == LO::kCteProducer &&
        kid->kids.size() == 1 && kid->kids[0]) {
      const auto* meta = m.Ctes().Find(node->expr.cte_id);
      if (meta != nullptr && !meta->is_recursive) {
        (*ctes)[node->expr.cte_id] = kid->kids[0].get();
      }
    }
  }
  if (outer_ctes) {
    *ctes = std::move(*outer_ctes);
  }
  if (node->kids.size() != 1) {
    return rw;
  }

  // logical_window_topk: Selection(rn <= K) over [simple kProjection ->]
  // kWindow attaches ranking_limit for Cascades cost estimation, and pushes
  // TopN(K) beneath unpartitioned ROW_NUMBER windows so IndexScan can
  // early-stop.
  if (node->expr.operation == LO::kSelection && rd::HasPred(node->expr)) {
    std::vector<const LogicalNode*> projs;
    LogicalNode* cur = node->kids[0].get();
    bool proj_ok = true;
    while (cur != nullptr && cur->expr.operation == LO::kProjection) {
      if (cur->sample_barrier || cur->kids.size() != 1 || !cur->kids[0] ||
          cur->expr.target_list.empty() || projs.size() >= 8) {
        proj_ok = false;
        break;
      }
      // Require every projected item to be a non-star column ref or a pure
      // non-throwing expression so pruning rows via ranking_limit / TopN never
      // suppresses a projection error or alters volatile evaluation order.
      for (const NE& pt : cur->expr.target_list) {
        if (!pt.expression) {
          proj_ok = false;
          break;
        }
        if (rd::IsCol(pt.expression)) {
          if (rd::ColOf(pt.expression).name == "*") {
            proj_ok = false;
            break;
          }
          continue;
        }
        if (!rd::SafePlannerExpression(m, pt.expression)) {
          proj_ok = false;
          break;
        }
      }
      if (!proj_ok) {
        break;
      }
      projs.push_back(cur);
      cur = cur->kids[0].get();
    }
    if (!proj_ok || cur == nullptr || cur->expr.operation != LO::kWindow ||
        cur->kids.size() != 1 || cur->expr.target_list.empty()) {
      return rw;
    }
    auto resolve_win_col = [&](const Col& col) -> std::optional<Str> {
      if (col.name.empty()) {
        return std::nullopt;
      }
      Col cur_col = col;
      for (const LogicalNode* p : projs) {
        const auto& tls = p->expr.target_list;
        const bool has_sc = p->expr.output_schema.ColumnCount() == tls.size();
        size_t match_idx = tls.size();
        size_t matches = 0;
        for (size_t i = 0; i < tls.size(); ++i) {
          const NE& pt = tls[i];
          bool matched = false;
          if (cur_col.schema.empty()) {
            const SV out_name = !pt.name.empty()
                                    ? SV(pt.name)
                                    : (rd::IsCol(pt.expression)
                                           ? SV(rd::ColOf(pt.expression).name)
                                           : SV{});
            matched =
                !out_name.empty() && IdentifierEquals(out_name, cur_col.name);
          } else if (has_sc) {
            const Col& sc_col = p->expr.output_schema.GetColumn(i).Name();
            matched = IdentifierEquals(sc_col.schema, cur_col.schema) &&
                      IdentifierEquals(sc_col.name, cur_col.name);
          }
          if (matched) {
            match_idx = i;
            ++matches;
          }
        }
        if (matches != 1 || !rd::IsCol(tls[match_idx].expression)) {
          return std::nullopt;
        }
        cur_col = rd::ColOf(tls[match_idx].expression);
      }
      if (!cur_col.schema.empty() || cur_col.name.empty()) {
        return std::nullopt;
      }
      return cur_col.name;
    };
    LogicalNode& win_node = *cur;
    std::optional<size_t> best_cap;
    std::optional<size_t> best_slot;
    const WindowFunctionCallExpression* best_call = nullptr;
    for (const Expr& conj : SplitConjuncts(*node->expr.predicate)) {
      if (conj && conj->Type() == TT::kBinaryExp) {
        const auto& bin = conj->AsBinaryExpression();
        const bool flipped = rd::IsConst(bin.Left()) && rd::IsCol(bin.Right());
        const bool normal =
            !flipped && rd::IsCol(bin.Left()) && rd::IsConst(bin.Right());
        if (flipped || normal) {
          const Expr& lit = flipped ? bin.Left() : bin.Right();
          const Col& col = rd::ColOf(flipped ? bin.Right() : bin.Left());
          const BO bop = bin.Op();
          const bool strict =
              bop == (flipped ? BO::kGreaterThan : BO::kLessThan);
          const bool cmp_ok =
              strict || bop == BO::kEquals ||
              bop == (flipped ? BO::kGreaterThanEquals : BO::kLessThanEquals);
          const std::optional<Str> win_col_name =
              (cmp_ok && !ContainsParameterSlot(lit)) ? resolve_win_col(col)
                                                      : std::nullopt;
          if (win_col_name.has_value()) {
            const Value& v = rd::ValOf(lit);
            if (!v.IsNull() && v.type == VT::kInt64 && !v.IsUnsigned()) {
              const int64_t bound = v.value.int_value;
              const size_t cap = bound <= 0 ? 0U
                                            : static_cast<size_t>(bound) -
                                                  static_cast<size_t>(strict);
              for (size_t wi = 0; wi < win_node.expr.target_list.size(); ++wi) {
                const NE& wt = win_node.expr.target_list[wi];
                if (!wt.expression ||
                    wt.expression->Type() != TT::kWindowFunctionExp ||
                    !IdentifierEquals(wt.name, *win_col_name)) {
                  continue;
                }
                const auto& call =
                    wt.expression->AsWindowFunctionCallExpression();
                const Str fn = AsciiToUpper(call.function);
                if (!rd::OneOf(SV(fn), "ROW_NUMBER", "RANK", "DENSE_RANK") ||
                    (fn != "ROW_NUMBER" && call.order_by.empty()) ||
                    call.where_filter != nullptr || call.distinct ||
                    call.ignore_nulls) {
                  continue;
                }
                const Str expected_key = WindowPartitionOrderKey(call);
                const bool all_compat =
                    rg::all_of(win_node.expr.target_list, [&](const NE& other) {
                      if (!other.expression ||
                          other.expression->Type() != TT::kWindowFunctionExp ||
                          !WindowTargetSafeToDrop(m, *win_node.kids[0], other,
                                                  ctes)) {
                        return false;
                      }
                      const auto& oc =
                          other.expression->AsWindowFunctionCallExpression();
                      if (WindowPartitionOrderKey(oc) != expected_key ||
                          oc.exclusion != WindowFrameExclusion::kNone) {
                        return false;
                      }
                      const Str ofn = AsciiToUpper(oc.function);
                      if (rd::OneOf(SV(ofn), "ROW_NUMBER", "RANK",
                                    "DENSE_RANK")) {
                        return (ofn == "ROW_NUMBER" || !oc.order_by.empty()) &&
                               oc.args.empty() && !oc.has_frame &&
                               oc.where_filter == nullptr && !oc.distinct &&
                               !oc.ignore_nulls;
                      }
                      return WindowStableUnderTrunc(oc);
                    });
                if (all_compat && (!best_cap || cap < *best_cap)) {
                  best_cap = cap;
                  best_slot = wi;
                  best_call = &call;
                }
              }
            }
          }
        }
      }
      // Preserve error short-circuit order: stop scanning later conjuncts if
      // this conjunct may throw.
      if (!rd::SafePlannerExpression(m, conj)) {
        break;
      }
    }
    if (best_cap.has_value() && best_slot.has_value() && best_call != nullptr) {
      const bool tighter = !win_node.expr.ranking_limit.has_value() ||
                           *best_cap < *win_node.expr.ranking_limit;
      const bool fill_missing_slot =
          win_node.expr.ranking_limit.has_value() &&
          *best_cap == *win_node.expr.ranking_limit &&
          !win_node.expr.ranking_limit_slot.has_value();
      if (tighter || fill_missing_slot) {
        win_node.expr.ranking_limit = *best_cap;
        win_node.expr.ranking_limit_slot = *best_slot;
        win_node.is_base_group = false;
        ++rw;
        props.Invalidate();
      }
      // Unpartitioned ordered ROW_NUMBER() <= K: push TopN(K) below kWindow so
      // Cascades can choose an ordered IndexScan early stop. If already pushed
      // and K strictly tightened, tighten the pushed TopN limit in place.
      const Str fn = AsciiToUpper(best_call->function);
      if (fn == "ROW_NUMBER" && *best_cap >= 1 &&
          best_call->partition_by.empty() && !best_call->order_by.empty() &&
          (win_node.rbo_flags & kRboWindowPrefixPushed) != 0 &&
          *best_cap < win_node.rbo_input_fingerprint &&
          win_node.kids[0]->expr.operation == LO::kTopN &&
          win_node.kids[0]->tag_hint.starts_with("window-topk-push:") &&
          win_node.kids[0]->expr.limit_offset == 0 &&
          win_node.kids[0]->expr.limit_count.has_value() &&
          *best_cap < *win_node.kids[0]->expr.limit_count) {
        win_node.kids[0]->expr.limit_count = *best_cap;
        win_node.kids[0]->is_base_group = false;
        win_node.rbo_input_fingerprint = *best_cap;
        win_node.is_base_group = false;
        ++rw;
        props.Invalidate();
      } else if (fn == "ROW_NUMBER" && *best_cap >= 1 &&
                 best_call->partition_by.empty() &&
                 !best_call->order_by.empty() &&
                 (win_node.rbo_flags & kRboWindowPrefixPushed) == 0 &&
                 !win_node.tag_hint.starts_with("window-prefix-window:") &&
                 !SubtreeHasWindow(*win_node.kids[0]) &&
                 rg::all_of(win_node.expr.target_list, [&](const NE& t) {
                   if (!t.expression ||
                       t.expression->Type() != TT::kWindowFunctionExp) {
                     return false;
                   }
                   const auto& oc =
                       t.expression->AsWindowFunctionCallExpression();
                   return !oc.where_filter &&
                          oc.exclusion == WindowFrameExclusion::kNone &&
                          oc.inner_order_by.empty() && !oc.inner_limit &&
                          WindowStableUnderTrunc(oc) &&
                          WindowTargetSafeToDrop(m, *win_node.kids[0], t, ctes);
                 })) {
        TVec topn_keys;
        std::vector<bool> asc;
        std::vector<std::optional<bool>> nf;
        topn_keys.reserve(best_call->order_by.size());
        asc.reserve(best_call->order_by.size());
        nf.reserve(best_call->order_by.size());
        for (const auto& ot : best_call->order_by) {
          topn_keys.emplace_back("", ot.expression);
          asc.push_back(ot.ascending);
          nf.push_back(ot.nulls_first);
        }
        LE topn_le{.operation = LO::kTopN,
                   .target_list = std::move(topn_keys),
                   .sort_ascending = std::move(asc),
                   .sort_nulls_first = std::move(nf),
                   .limit_count = *best_cap,
                   .limit_offset = 0};
        NodePtr tn = MakeUnaryLogicalNode(std::move(topn_le),
                                          std::move(win_node.kids[0]),
                                          "window-topk-push:");
        bool topn_bl = node->branch_local || win_node.branch_local;
        for (const LogicalNode* p : projs) {
          topn_bl = topn_bl || p->branch_local;
        }
        tn->branch_local = tn->branch_local || topn_bl;
        win_node.kids[0] = std::move(tn);
        win_node.tag_hint = "window-prefix-window:";
        win_node.rbo_flags |= kRboWindowPrefixPushed;
        win_node.rbo_input_fingerprint = *best_cap;
        win_node.is_base_group = false;
        ++rw;
        props.Invalidate();
      }
    }
    return rw;
  }

  // window_partition_normalize & singleton_partition_fold &
  // no_op_window_elimination (kWindow)
  if (node->expr.operation == LO::kWindow) {
    if (node->expr.target_list.empty()) {
      const bool bl = node->branch_local;
      const bool sb = node->sample_barrier;
      node = std::move(node->kids[0]);
      PropagateFlags(*node, bl, sb);
      props.Invalidate();
      return rw + 1;
    }

    // 1. Fold 1-row partitions only when ALL targets in kWindow fold cleanly
    //    (so no_op_window_elimination immediately replaces kWindow with
    //    kProjection, never leaving a mixed scalar+window kWindow node).
    {
      const LP& lp = props.Get(*node->kids[0]);
      bool all_foldable = !node->expr.target_list.empty();
      size_t folded_win_count = 0;
      std::vector<Expr> folded_exprs;
      folded_exprs.reserve(node->expr.target_list.size());
      for (const NE& t : node->expr.target_list) {
        if (!t.expression) {
          all_foldable = false;
          break;
        }
        if (t.expression->Type() != TT::kWindowFunctionExp) {
          if (rd::TreeContainsWindowCall(t.expression)) {
            all_foldable = false;
            break;
          }
          folded_exprs.push_back(t.expression);
          continue;
        }
        if (t.name.empty()) {
          all_foldable = false;
          break;
        }
        auto folded = TryFoldSingletonPartitionWindow(
            m, *node->kids[0], lp,
            t.expression->AsWindowFunctionCallExpression());
        if (!folded) {
          all_foldable = false;
          break;
        }
        ++folded_win_count;
        folded_exprs.push_back(std::move(*folded));
      }
      const bool can_elim_noop =
          NodeOutputColumns(m, *node->kids[0]).has_value() ||
          rd::OneOf(node->expr.output_schema.ColumnCount(), size_t{0},
                    node->expr.target_list.size());
      const bool did_fold_all =
          all_foldable && folded_win_count > 0 && can_elim_noop;
      bool wchanged = false;
      if (did_fold_all) {
        for (size_t i = 0; i < node->expr.target_list.size(); ++i) {
          node->expr.target_list[i].expression = std::move(folded_exprs[i]);
        }
        wchanged = true;
      }
      // 2. Normalize PARTITION BY (strip constants/dedup/FD) when kWindow
      // stays.
      for (NE& t : node->expr.target_list) {
        if (did_fold_all || !t.expression ||
            t.expression->Type() != TT::kWindowFunctionExp) {
          continue;
        }
        const auto& call = t.expression->AsWindowFunctionCallExpression();
        if (call.partition_by.empty()) {
          continue;
        }
        // Strip constant literals/columns and duplicates from PARTITION BY.
        std::vector<Expr> norm_pb;
        StrSet seen_pb;
        bool pb_changed = false;
        for (const Expr& p : call.partition_by) {
          if (!p) {
            pb_changed = true;
            continue;
          }
          if (rd::IsConst(p) && !ContainsParameterSlot(p)) {
            pb_changed = true;
            continue;
          }
          if (const auto ps = ResolveStrictKeyCol(m, *node->kids[0], p);
              ps && lp.IsConstant(*ps)) {
            pb_changed = true;
            continue;
          }
          if (!ContainsVolatileCall(p) &&
              !seen_pb.insert(rd::ExprText(p)).second) {
            pb_changed = true;
            continue;
          }
          norm_pb.push_back(p);
        }
        // Drop FD-determined columns from PARTITION BY via Determines().
        for (size_t idx = norm_pb.size(); idx > 0 && norm_pb.size() >= 2;
             --idx) {
          const size_t i = idx - 1;
          const auto pi = ResolveStrictKeyCol(m, *node->kids[0], norm_pb[i]);
          if (!pi) {
            continue;
          }
          StrSet det;
          for (size_t j = 0; j < norm_pb.size(); ++j) {
            if (j == i) {
              continue;
            }
            if (const auto pj =
                    ResolveStrictKeyCol(m, *node->kids[0], norm_pb[j]);
                pj && lp.IsNotNull(*pj)) {
              det.insert(*pj);
            }
          }
          if (!det.empty() && lp.Determines(det, {*pi})) {
            norm_pb.erase(norm_pb.begin() + static_cast<std::ptrdiff_t>(i));
            pb_changed = true;
          }
        }
        if (pb_changed) {
          t.expression = CloneWindowCallWithPartBy(call, std::move(norm_pb));
          wchanged = true;
        }
      }
      if (wchanged) {
        // Keep node->expr.partition_by synced when all remaining window calls
        // share one partition_by list.
        std::optional<std::vector<Expr>> shared_pb;
        bool all_win_same = true;
        for (const NE& t : node->expr.target_list) {
          if (!t.expression || t.expression->Type() != TT::kWindowFunctionExp) {
            all_win_same = false;
            break;
          }
          const auto& pb =
              t.expression->AsWindowFunctionCallExpression().partition_by;
          if (!shared_pb) {
            shared_pb = pb;
          } else if (!rg::equal(*shared_pb, pb, {}, rd::ExprText,
                                rd::ExprText)) {
            all_win_same = false;
            break;
          }
        }
        if (all_win_same && shared_pb) {
          node->expr.partition_by = std::move(*shared_pb);
        }
        node->is_base_group = false;
        ++rw;
        props.Invalidate();
      }
    }
    if (rg::none_of(node->expr.target_list, [](const NE& t) {
          return t.expression && rd::TreeContainsWindowCall(t.expression);
        })) {
      auto cc = NodeOutputColumns(m, *node->kids[0]);
      if (cc || rd::OneOf(node->expr.output_schema.ColumnCount(), size_t{0},
                          node->expr.target_list.size())) {
        TVec pt;
        if (cc) {
          auto normalize_passthrough = [](NE col) {
            if (rd::IsCol(col.expression) &&
                !rd::ColOf(col.expression).schema.empty() &&
                col.name == rd::ColOf(col.expression).name) {
              col.name.clear();
            }
            return col;
          };
          if (req_above.has_value() &&
              node->expr.output_schema.ColumnCount() == 0) {
            for (NE& col : *cc) {
              const Col col_id = rd::IsCol(col.expression)
                                     ? rd::ColOf(col.expression)
                                     : Col("", col.name);
              const bool needed = rg::any_of(*req_above, [&](const Col& r) {
                if (!IdentifierEquals(r.name, col_id.name) &&
                    (col.name.empty() || !IdentifierEquals(r.name, col.name))) {
                  return false;
                }
                return r.schema.empty() || col_id.schema.empty() ||
                       IdentifierEquals(r.schema, col_id.schema);
              });
              if (needed) {
                pt.push_back(normalize_passthrough(std::move(col)));
              }
            }
          } else {
            pt.reserve(cc->size());
            for (NE& col : *cc) {
              pt.push_back(normalize_passthrough(std::move(col)));
            }
          }
        }
        ReserveGeometric(pt, node->expr.target_list.size());
        pt.insert(pt.end(), node->expr.target_list.begin(),
                  node->expr.target_list.end());
        node->expr = rd::MakeLE(LO::kProjection, {}, {}, std::move(pt),
                                std::move(node->expr.output_schema));
        node->is_base_group = false;
        if (eliminated_window != nullptr) {
          *eliminated_window = true;
        }
        props.Invalidate();
        return rw + 1;
      }
    }

    // split_window (homogeneous call.partition_by runs; keep prefix-reusable
    // PARTITION BY subset chains in one kWindow node for R17 single-pass reuse)
    if (auto runs = PartitionWindowRuns(node->expr.target_list)) {
      if (!node->expr.ranking_limit.has_value() &&
          IsPrefixReusableWindowSet(node->expr.target_list)) {
        if (!node->expr.partition_by.empty()) {
          node->expr.partition_by.clear();
          node->is_base_group = false;
          ++rw;
          props.Invalidate();
        }
      } else {
        const bool bl = node->branch_local;
        const bool sb = node->sample_barrier;
        LE outer_tmpl = std::move(node->expr);
        outer_tmpl.ranking_limit.reset();
        outer_tmpl.ranking_limit_slot.reset();
        NodePtr cur = std::move(node->kids[0]);
        for (size_t s = 0; s < runs->size(); ++s) {
          TVec& lt = (*runs)[s].second;
          auto lp =
              lt[0].expression->AsWindowFunctionCallExpression().partition_by;
          if (s + 1 == runs->size()) {
            outer_tmpl.target_list = std::move(lt);
            outer_tmpl.partition_by = std::move(lp);
            cur = MakeUnaryLogicalNode(std::move(outer_tmpl), std::move(cur),
                                       "window-split-outer:");
          } else {
            cur = MakeUnaryLogicalNode(LE{.operation = LO::kWindow,
                                          .target_list = std::move(lt),
                                          .partition_by = std::move(lp)},
                                       std::move(cur), "window-split:");
          }
          cur->branch_local = cur->branch_local || bl;
        }
        PropagateFlags(*cur, bl, sb);
        node = std::move(cur);
        ++rw;
        props.Invalidate();
      }
    }

    // merge_adjacent_windows (non-oscillating: merge same-partition runs that
    // won't re-split, or R17 prefix-reusable PARTITION BY subset chains)
    while (node->kids[0]->expr.operation == LO::kWindow &&
           node->kids[0]->kids.size() == 1) {
      const LE& in = node->kids[0]->expr;
      const LE& e = node->expr;
      if (e.sort_ascending != in.sort_ascending ||
          e.sort_nulls_first != in.sort_nulls_first ||
          e.ranking_limit.has_value() || in.ranking_limit.has_value()) {
        break;
      }
      const bool same_part = rg::equal(e.partition_by, in.partition_by, {},
                                       rd::ExprText, rd::ExprText);
      const bool allow_prefix_merge =
          (!same_part || e.partition_by.empty()) &&
          !e.ranking_limit.has_value() && !in.ranking_limit.has_value() &&
          e.output_schema.ColumnCount() == 0 &&
          in.output_schema.ColumnCount() == 0 && !node->sample_barrier &&
          !node->kids[0]->sample_barrier &&
          WindowNodePartitionMatchesCalls(e) &&
          WindowNodePartitionMatchesCalls(in);
      if (!same_part && !allow_prefix_merge) {
        break;
      }
      StrSet outs;
      for (const NE& t : in.target_list) {
        if (!t.name.empty()) {
          outs.insert(AsciiToLower(t.name));
        }
      }
      if (rg::any_of(e.target_list, [&](const NE& t) {
            return t.expression &&
                   rg::any_of(t.expression->TouchedColumns(),
                              [&](const Col& c) {
                                return outs.contains(AsciiToLower(c.name));
                              });
          })) {
        break;
      }
      TVec combined = in.target_list;
      ReserveGeometric(combined, e.target_list.size());
      combined.insert(combined.end(), e.target_list.begin(),
                      e.target_list.end());
      const bool prefix_reusable =
          allow_prefix_merge && IsPrefixReusableWindowSet(combined);
      if (PartitionWindowRuns(combined).has_value() && !prefix_reusable) {
        break;
      }
      NodePtr inner = std::move(node->kids[0]);
      node->expr.target_list = std::move(combined);
      if (prefix_reusable) {
        node->expr.partition_by.clear();
      }
      node->rbo_flags |=
          (inner->rbo_flags & (kRboWindowPrefixPushed | kRboWindowHaloPushed));
      if ((inner->rbo_flags & kRboWindowPrefixPushed) != 0) {
        node->rbo_input_fingerprint = inner->rbo_input_fingerprint;
      }
      PropagateFlags(*node, inner->branch_local, inner->sample_barrier);
      node->kids[0] = std::move(inner->kids[0]);
      node->is_base_group = false;
      ++rw;
      props.Invalidate();
    }

    return rw;
  }

  // no_op_window_elimination (kProjection over unused safe kWindow) &
  // window_min_sort_schedule (Projection -> Sort/TopN -> W2 -> W1: swap
  // independent W1/W2 when W1 aligns better with the enclosing Sort/TopN).
  if (node->expr.operation == LO::kProjection &&
      !node->expr.target_list.empty()) {
    const bool has_star = rg::any_of(node->expr.target_list, [](const NE& t) {
      return t.expression &&
             rg::any_of(t.expression->TouchedColumns(),
                        [](const Col& c) { return c.name == "*"; });
    });
    if (!has_star && node->expr.output_schema.ColumnCount() == 0 &&
        rd::OneOf(node->kids[0]->expr.operation, LO::kSort, LO::kTopN) &&
        node->kids[0]->expr.output_schema.ColumnCount() == 0 &&
        node->kids[0]->kids.size() == 1 &&
        node->kids[0]->kids[0]->expr.operation == LO::kWindow &&
        node->kids[0]->kids[0]->kids.size() == 1 &&
        node->kids[0]->kids[0]->kids[0]->expr.operation == LO::kWindow &&
        node->kids[0]->kids[0]->kids[0]->kids.size() == 1) {
      LogicalNode& srt = *node->kids[0];
      NodePtr& w_outer = srt.kids[0];
      NodePtr& w_inner = w_outer->kids[0];
      const auto single_win_call =
          [](const LE& wle) -> const WindowFunctionCallExpression* {
        if (wle.target_list.empty() || !wle.target_list[0].expression ||
            wle.target_list[0].expression->Type() != TT::kWindowFunctionExp) {
          return nullptr;
        }
        const auto& c0 =
            wle.target_list[0].expression->AsWindowFunctionCallExpression();
        const Str k0 = WindowPartitionOrderKey(c0);
        for (const NE& t : wle.target_list) {
          if (!t.expression || t.expression->Type() != TT::kWindowFunctionExp ||
              WindowPartitionOrderKey(
                  t.expression->AsWindowFunctionCallExpression()) != k0) {
            return nullptr;
          }
        }
        return &c0;
      };
      const auto* co = single_win_call(w_outer->expr);
      const auto* ci = single_win_call(w_inner->expr);
      if (co != nullptr && ci != nullptr &&
          !w_outer->expr.ranking_limit.has_value() &&
          !w_inner->expr.ranking_limit.has_value() &&
          !w_outer->sample_barrier && !w_inner->sample_barrier) {
        bool names_and_safe_ok = true;
        StrSet inner_outs;
        StrSet outer_outs;
        for (const NE& t : w_inner->expr.target_list) {
          if (t.name.empty() ||
              !WindowTargetSafeToDrop(m, *w_inner->kids[0], t, ctes)) {
            names_and_safe_ok = false;
            break;
          }
          inner_outs.insert(AsciiToLower(t.name));
        }
        for (const NE& t : w_outer->expr.target_list) {
          if (!names_and_safe_ok || t.name.empty() ||
              !WindowTargetSafeToDrop(m, *w_outer->kids[0], t, ctes)) {
            names_and_safe_ok = false;
            break;
          }
          const Str low = AsciiToLower(t.name);
          if (inner_outs.contains(low)) {
            names_and_safe_ok = false;
            break;
          }
          outer_outs.insert(low);
        }
        const auto touches_any = [](const TVec& targets, const StrSet& names) {
          return rg::any_of(targets, [&](const NE& t) {
            return t.expression &&
                   rg::any_of(t.expression->TouchedColumns(),
                              [&](const Col& c) {
                                return c.name == "*" ||
                                       names.contains(AsciiToLower(c.name));
                              });
          });
        };
        if (names_and_safe_ok &&
            !touches_any(w_outer->expr.target_list, inner_outs) &&
            !touches_any(w_inner->expr.target_list, outer_outs) &&
            WindowSortPrefixOverlap(*ci, srt.expr) >
                WindowSortPrefixOverlap(*co, srt.expr)) {
          NodePtr base = std::move(w_inner->kids[0]);
          NodePtr old_inner = std::move(w_inner);
          NodePtr old_outer = std::move(w_outer);
          const bool bl = old_outer->branch_local || old_inner->branch_local;
          old_outer->kids[0] = std::move(base);
          old_outer->expr.output_schema = Schema{};
          old_outer->branch_local = bl;
          old_outer->is_base_group = false;
          old_inner->kids[0] = std::move(old_outer);
          old_inner->expr.output_schema = Schema{};
          old_inner->branch_local = bl;
          old_inner->is_base_group = false;
          srt.kids[0] = std::move(old_inner);
          srt.is_base_group = false;
          props.Invalidate();
          ++rw;
        }
      }
    }
    while (node->kids[0]->expr.operation == LO::kWindow &&
           node->kids[0]->kids.size() == 1) {
      const LE& win = node->kids[0]->expr;
      if (!rg::all_of(win.target_list, [&](const NE& t) {
            return WindowTargetSafeToDrop(m, *node->kids[0]->kids[0], t, ctes);
          })) {
        break;
      }
      StrSet outs;
      for (const NE& t : win.target_list) {
        if (!t.name.empty()) {
          outs.insert(AsciiToLower(t.name));
        }
      }
      const bool used = rg::any_of(node->expr.target_list, [&](const NE& t) {
        return t.expression &&
               (rd::TreeContainsWindowCall(t.expression) ||
                rg::any_of(t.expression->TouchedColumns(), [&](const Col& c) {
                  return c.name == "*" || outs.contains(AsciiToLower(c.name));
                }));
      });
      if (used) {
        break;
      }
      NodePtr wn = std::move(node->kids[0]);
      PropagateFlags(*node, wn->branch_local, wn->sample_barrier);
      node->kids[0] = std::move(wn->kids[0]);
      node->is_base_group = false;
      ++rw;
      props.Invalidate();
    }
    return rw;
  }

  // limit_prefix_unordered_window & limit_prefix_ordered_window
  if (node->expr.operation == LO::kLimit && !node->expr.with_ties &&
      node->expr.limit_count.has_value() && *node->expr.limit_count != 0 &&
      node->kids[0]->expr.operation == LO::kWindow &&
      node->kids[0]->kids.size() == 1) {
    LogicalNode& win_node = *node->kids[0];
    size_t prefix = 0;
    if (!__builtin_add_overflow(*node->expr.limit_count,
                                node->expr.limit_offset, &prefix)) {
      if ((win_node.rbo_flags & kRboWindowPrefixPushed) != 0 && prefix >= 1 &&
          prefix < win_node.rbo_input_fingerprint &&
          rd::OneOf(win_node.kids[0]->expr.operation, LO::kLimit, LO::kTopN) &&
          win_node.kids[0]->tag_hint.starts_with("window-prefix-limit:") &&
          win_node.kids[0]->expr.limit_offset == 0 &&
          win_node.kids[0]->expr.limit_count.has_value() &&
          prefix < *win_node.kids[0]->expr.limit_count) {
        win_node.kids[0]->expr.limit_count = prefix;
        win_node.kids[0]->is_base_group = false;
        win_node.rbo_input_fingerprint = prefix;
        win_node.is_base_group = false;
        props.Invalidate();
        return rw + 1;
      }
      if ((win_node.rbo_flags & kRboWindowPrefixPushed) == 0 &&
          !win_node.tag_hint.starts_with("window-prefix-window:")) {
        const auto gate = CheckWindowPrefixGate(win_node.expr);
        LogicalNode& in_node = *win_node.kids[0];
        if (gate && gate->stable &&
            !in_node.tag_hint.starts_with("window-prefix-limit:") &&
            !SubtreeHasWindow(in_node)) {
          const bool bl = node->branch_local || win_node.branch_local;
          if (gate->order_terms == 0) {
            win_node.kids[0] =
                MakeLimitNode(std::move(win_node.kids[0]), prefix, 0,
                              "window-prefix-limit:", bl);
            win_node.tag_hint = "window-prefix-window:";
            win_node.rbo_flags |= kRboWindowPrefixPushed;
            win_node.rbo_input_fingerprint = prefix;
            win_node.is_base_group = false;
            props.Invalidate();
            return rw + 1;
          }
          if (in_node.expr.operation == LO::kSort && in_node.kids.size() == 1) {
            const auto rit = rg::find_if(
                win_node.expr.target_list,
                [](const NE& t) { return t.expression != nullptr; });
            if (rit != win_node.expr.target_list.end() &&
                SortDeliversWindowSpec(
                    in_node.expr,
                    rit->expression->AsWindowFunctionCallExpression())) {
              NodePtr srt = std::move(win_node.kids[0]);
              NodePtr tn = MakeUnaryLogicalNode(
                  MakeTopNExpr(srt->expr, prefix, 0, false),
                  std::move(srt->kids[0]), "window-prefix-limit:");
              tn->branch_local = tn->branch_local || bl;
              win_node.kids[0] = std::move(tn);
              win_node.tag_hint = "window-prefix-window:";
              win_node.rbo_flags |= kRboWindowPrefixPushed;
              win_node.rbo_input_fingerprint = prefix;
              win_node.is_base_group = false;
              props.Invalidate();
              return rw + 1;
            }
          }
        }
      }
    }
    return rw;
  }

  // window_halo_topn
  if (node->expr.operation == LO::kTopN &&
      !platform::EnvTruthy("TINYLAMB_DISABLE_WINDOW_HALO") &&
      !node->expr.with_ties && node->expr.limit_count.has_value() &&
      *node->expr.limit_count != 0 && node->expr.prior_limit_offset == 0 &&
      !node->expr.target_list.empty() &&
      node->expr.target_list.size() == node->expr.sort_ascending.size() &&
      node->kids[0]->expr.operation == LO::kWindow &&
      node->kids[0]->kids.size() == 1) {
    LogicalNode& win_node = *node->kids[0];
    size_t end_excl = 0;
    if ((win_node.rbo_flags &
         (kRboWindowHaloPushed | kRboWindowPrefixPushed)) != 0 ||
        win_node.tag_hint.starts_with("window-halo-window:") ||
        win_node.tag_hint.starts_with("window-prefix-window:") ||
        !win_node.expr.partition_by.empty() ||
        win_node.expr.target_list.empty() ||
        __builtin_add_overflow(node->expr.limit_offset, *node->expr.limit_count,
                               &end_excl)) {
      return rw;
    }
    LogicalNode& in_node = *win_node.kids[0];
    if (in_node.tag_hint.starts_with("window-halo-topn:") ||
        SubtreeHasWindow(in_node)) {
      return rw;
    }
    const StrVec& rels = in_node.relations;
    const auto cmatch = [&](const Col& x, const Col& y) {
      return SameColRef(x, y) ||
             (rels.size() == 1 && (x.schema.empty() || y.schema.empty()) &&
              (x.schema.empty() || IdentifierEquals(x.schema, rels[0])) &&
              (y.schema.empty() || IdentifierEquals(y.schema, rels[0])) &&
              IdentifierEquals(x.name, y.name));
    };
    size_t max_p = 0, max_f = 0;
    const auto bound_ok = [&](const WindowFrameBound& fb) {
      if (fb.type == WindowFrameBoundType::kCurrentRow) {
        return true;
      }
      if (!rd::OneOf(fb.type, WindowFrameBoundType::kOffsetPreceding,
                     WindowFrameBoundType::kOffsetFollowing)) {
        return false;
      }
      const auto off = TryNonNegInt64Const(fb.offset);
      if (!off) {
        return false;
      }
      size_t& dst =
          fb.type == WindowFrameBoundType::kOffsetPreceding ? max_p : max_f;
      dst = std::max(dst, *off);
      return true;
    };
    const LE& topn = node->expr;
    const bool ok = rg::all_of(win_node.expr.target_list, [&](const NE& t) {
      if (!t.expression || t.expression->Type() != TT::kWindowFunctionExp) {
        return false;
      }
      const auto& call = t.expression->AsWindowFunctionCallExpression();
      const Str fn = AsciiToUpper(call.function);
      if (!call.partition_by.empty() || !call.has_frame ||
          call.frame_unit != WindowFrameUnit::kRows ||
          call.exclusion != WindowFrameExclusion::kNone || call.where_filter ||
          !call.inner_order_by.empty() || call.inner_limit ||
          !rd::OneOf(SV(fn), "SUM", "COUNT", "AVG", "MIN", "MAX") ||
          call.order_by.size() != topn.target_list.size() ||
          !rg::all_of(call.args,
                      [&](const Expr& a) {
                        return a && rd::SafePlannerExpression(m, a);
                      }) ||
          !bound_ok(call.frame_start) || !bound_ok(call.frame_end)) {
        return false;
      }
      for (size_t j = 0; j < call.order_by.size(); ++j) {
        const auto& wt = call.order_by[j];
        const Expr& tk = topn.target_list[j].expression;
        if (!wt.expression || !tk) {
          return false;
        }
        const bool eq = (rd::IsCol(wt.expression) && rd::IsCol(tk))
                            ? cmatch(rd::ColOf(wt.expression), rd::ColOf(tk))
                            : wt.expression->ToString() == tk->ToString();
        if (!eq || wt.ascending != topn.sort_ascending[j] ||
            wt.nulls_first.value_or(wt.ascending) !=
                rd::NullsAt(topn.sort_nulls_first, j).value_or(wt.ascending) ||
            CollationOfExpression(wt.expression) != CollationOfExpression(tk)) {
          return false;
        }
      }
      return true;
    });
    if (!ok || !rg::all_of(topn.target_list, [&](const NE& tk) {
          return tk.expression && rd::SafePlannerExpression(m, tk.expression);
        })) {
      return rw;
    }
    const size_t lo = topn.limit_offset > max_p ? topn.limit_offset - max_p : 0;
    size_t hi = 0;
    if (__builtin_add_overflow(end_excl, max_f, &hi) || hi == lo) {
      return rw;
    }
    // When boundary halo rows exist, require proven uniqueness of the sort
    // keys (non-null, no explicit COLLATE override, no DOUBLE -0.0/NaN ties)
    // so an outer TopN cannot reorder ties and promote a frame-truncated halo
    // row into the output slice.
    if (lo < topn.limit_offset || max_f > 0) {
      const LP& lp = props.Get(in_node);
      if (!lp.max_1_row) {
        StrSet uniq_cols;
        for (const NE& tk : topn.target_list) {
          if (!rd::IsCol(tk.expression) ||
              CollationOfExpression(tk.expression) != Collation::kNone) {
            continue;
          }
          Col col = rd::ColOf(tk.expression);
          if (col.schema.empty() && rels.size() == 1) {
            col.schema = rels[0];
          }
          if (!IsReflexiveScalarEqColumn(rd::LookupMemoCol(m, col))) {
            continue;
          }
          const Str cs = col.ToString();
          if (lp.IsNotNull(cs)) {
            uniq_cols.insert(cs);
          }
        }
        if (!lp.IsUniqueOn(uniq_cols)) {
          return rw;
        }
      }
    }
    const bool bl = node->branch_local || win_node.branch_local;
    NodePtr ht =
        MakeUnaryLogicalNode(MakeTopNExpr(topn, hi - lo, lo, false),
                             std::move(win_node.kids[0]), "window-halo-topn:");
    ht->branch_local = ht->branch_local || bl;
    win_node.kids[0] = std::move(ht);
    win_node.tag_hint = "window-halo-window:";
    win_node.rbo_flags |= kRboWindowHaloPushed;
    win_node.is_base_group = false;
    node->expr.limit_offset = topn.limit_offset - lo;
    node->expr.prior_limit_offset = lo;
    node->is_base_group = false;
    props.Invalidate();
    return rw + 1;
  }
  return rw;
}

// ============================================================================
// Pass 16: simplify_setops_unnest_cte (6 rules)
// ============================================================================

bool IsSmallConstScalarArg(const Expr& e,
                           size_t depth = 0) {  // NOLINT(misc-no-recursion)
  if (!e || depth > 8 || ContainsParameterSlot(e)) {
    return false;
  }
  const TT t = e->Type();
  if (t == TT::kConstantValue) {
    return true;
  }
  if (t == TT::kUnaryExp || t == TT::kBinaryExp) {
    return rg::all_of(ExpressionChildren(e), [&](const Expr& c) {
      return IsSmallConstScalarArg(c, depth + 1);
    });
  }
  return false;
}

bool GenerateSeriesWithinThreshold(const FunctionCallExpression& fn,
                                   size_t limit) {
  const auto& args = fn.Args();
  if (args.size() < 2 || args.size() > 3 ||
      !rg::all_of(args,
                  [](const Expr& a) { return IsSmallConstScalarArg(a); })) {
    return false;
  }
  std::vector<Value> vals;
  vals.reserve(args.size());
  for (const Expr& a : args) {
    const StatusOr<Value> ev = a->TryEvaluate(Row(), Schema());
    if (!ev.HasValue() || ev.Value().IsNull() ||
        !rd::OneOf(ev.Value().type, VT::kInt64, VT::kDouble)) {
      return false;
    }
    vals.push_back(ev.Value());
  }
  const bool all_int =
      rg::all_of(vals, [](const Value& v) { return v.type == VT::kInt64; });
  if (all_int) {
    const Value step_v = vals.size() == 3 ? vals[2] : Value(int64_t{1});
    const bool any_u =
        rg::any_of(vals, [](const Value& v) { return v.IsUnsigned(); });
    const auto is_neg = [](const Value& v) {
      return !v.IsUnsigned() && v.value.int_value < 0;
    };
    const bool desc = is_neg(step_v);
    if (any_u) {
      if (is_neg(vals[0]) || is_neg(vals[1])) {
        return false;
      }
      const auto s = static_cast<uint64_t>(vals[0].value.int_value);
      const auto e = static_cast<uint64_t>(vals[1].value.int_value);
      const auto raw_st = static_cast<uint64_t>(step_v.value.int_value);
      if (raw_st == 0) {
        return false;
      }
      const uint64_t abs_st = desc ? (uint64_t{0} - raw_st) : raw_st;
      if (desc ? (s < e) : (e < s)) {
        return true;
      }
      const uint64_t diff = desc ? (s - e) : (e - s);
      return diff / abs_st < limit;
    }
    const int64_t s = vals[0].value.int_value;
    const int64_t e = vals[1].value.int_value;
    const int64_t st = step_v.value.int_value;
    if (st == 0) {
      return false;
    }
    if (desc ? (s < e) : (e < s)) {
      return true;
    }
    const uint64_t diff =
        desc ? (static_cast<uint64_t>(s) - static_cast<uint64_t>(e))
             : (static_cast<uint64_t>(e) - static_cast<uint64_t>(s));
    const uint64_t abs_st = desc ? (uint64_t{0} - static_cast<uint64_t>(st))
                                 : static_cast<uint64_t>(st);
    return diff / abs_st < limit;
  }
  const auto as_dbl = [](const Value& v) -> double {
    if (v.type == VT::kDouble) {
      return v.value.double_value;
    }
    return v.IsUnsigned()
               ? static_cast<double>(static_cast<uint64_t>(v.value.int_value))
               : static_cast<double>(v.value.int_value);
  };
  const double s = as_dbl(vals[0]);
  const double e = as_dbl(vals[1]);
  const double st = vals.size() == 3 ? as_dbl(vals[2]) : 1.0;
  if (!std::isfinite(s) || !std::isfinite(e) || !std::isfinite(st) ||
      st == 0.0) {
    return false;
  }
  if ((st > 0.0 && e < s) || (st < 0.0 && s < e)) {
    return true;
  }
  const long double span =
      std::fabsl(static_cast<long double>(e) - static_cast<long double>(s));
  const long double abs_st = std::fabsl(static_cast<long double>(st));
  return std::isfinite(span) && abs_st > 0.0L &&
         (span / abs_st) < static_cast<long double>(limit);
}

void InspectCteSubtreeBarriers(  // NOLINT(misc-no-recursion)
    const Memo& m, const LogicalNode& n, bool* is_recursive, bool* is_volatile,
    bool* has_sample, bool* may_throw) {
  const LO op = n.expr.operation;
  if (op == LO::kRecursiveCte) {
    *is_recursive = true;
  }
  if (n.sample_barrier || op == LO::kSample) {
    *has_sample = true;
  }
  const auto check_expr = [&](const Expr& e) {
    if (!e) {
      return;
    }
    if (ContainsVolatileCall(e)) {
      *is_volatile = true;
    }
    if (ExpressionContainsQuery(e)) {
      *may_throw = true;
      return;
    }
    if (e->Type() == TT::kAggregateExp) {
      for (const Expr& child : ExpressionChildren(e)) {
        if (child != nullptr && !ExpressionCannotThrowForPlanner(child)) {
          *may_throw = true;
          break;
        }
      }
      return;
    }
    if (!ExpressionCannotThrowForPlanner(e)) {
      *may_throw = true;
    }
  };
  check_expr(n.scan_filter);
  if (rd::HasPred(n.expr)) {
    check_expr(*n.expr.predicate);
  }
  if (n.expr.demand_guard && *n.expr.demand_guard) {
    check_expr(*n.expr.demand_guard);
  }
  for (const NE& t : n.expr.target_list) {
    check_expr(t.expression);
  }
  for (const Expr& g : n.expr.grouping_sets) {
    check_expr(g);
  }
  for (const Expr& p : n.expr.partition_by) {
    check_expr(p);
  }
  if (op == LO::kCteConsumer && n.kids.empty()) {
    if (const auto* cm = m.Ctes().Find(n.expr.cte_id)) {
      *is_recursive = *is_recursive || cm->is_recursive;
      *is_volatile = *is_volatile || cm->is_volatile;
      *has_sample = *has_sample || cm->has_sample;
      *may_throw = *may_throw || cm->may_throw_must_preserve;
    }
  }
  for (const NodePtr& k : n.kids) {
    if (k != nullptr) {
      InspectCteSubtreeBarriers(m, *k, is_recursive, is_volatile, has_sample,
                                may_throw);
    }
  }
}

void CollectCteConsumerSlots(  // NOLINT(misc-no-recursion)
    NodePtr& node, plan_ir::CteId target_id, std::vector<NodePtr*>* out) {
  if (!node) {
    return;
  }
  if (node->expr.operation == LO::kCteConsumer && node->kids.empty() &&
      node->expr.cte_id == target_id) {
    out->push_back(&node);
    return;
  }
  for (NodePtr& k : node->kids) {
    CollectCteConsumerSlots(k, target_id, out);
  }
}

bool SubtreeContainsCteConsumer(  // NOLINT(misc-no-recursion)
    const LogicalNode& node, plan_ir::CteId target_id) {
  if (node.expr.operation == LO::kCteConsumer && node.kids.empty() &&
      node.expr.cte_id == target_id) {
    return true;
  }
  return rg::any_of(node.kids, [&](const NodePtr& k) {
    return k != nullptr && SubtreeContainsCteConsumer(*k, target_id);
  });
}

bool RecordCteReferencedCol(const Col& c, const StrSet& consumer_aliases,
                            bool require_alias, StrSet* used_lower) {
  if (c.name == "*") {
    return false;
  }
  const auto record_name = [&](const Str& nm) -> bool {
    const size_t ndot = nm.find('.');
    const Str lead = ndot == Str::npos ? nm : nm.substr(0, ndot);
    if (lead.empty() || lead == "*") {
      return false;
    }
    used_lower->insert(AsciiToLower(lead));
    return true;
  };
  if (c.schema.empty()) {
    return record_name(c.name);
  }
  const Str sc_low = AsciiToLower(c.schema);
  if (const size_t dot = sc_low.find('.'); dot != Str::npos) {
    const Str head = sc_low.substr(0, dot);
    const Str rest = sc_low.substr(dot + 1);
    const size_t dot2 = rest.find('.');
    const Str top_col = dot2 == Str::npos ? rest : rest.substr(0, dot2);
    const bool is_alias = consumer_aliases.contains(head);
    if (!is_alias) {
      if (head == "*") {
        return false;
      }
      if (!head.empty()) {
        // Unqualified struct/proto path (e.g. s.a.field): retain `s`.
        used_lower->insert(head);
      }
    }
    if (!require_alias || is_alias) {
      if (top_col.empty() || top_col == "*") {
        return false;
      }
      used_lower->insert(top_col);
    }
    return true;
  }
  const bool is_alias = consumer_aliases.contains(sc_low);
  if (!is_alias) {
    if (sc_low == "*") {
      return false;
    }
    // Unqualified struct/proto path (e.g. s.field): retain `s`.
    used_lower->insert(sc_low);
  }
  if (!require_alias || is_alias) {
    return record_name(c.name);
  }
  return true;
}

// Walks `scope` to collect all column names referenced against any alias in
// `consumer_aliases` (or unqualified). Returns false (fail closed) if any
// consumer's full schema is implicitly exposed (root, set-op, bare distinct,
// unprojected inner CTE producer, `*`, subquery, opaque node).
bool CollectCteReferencedColumns(  // NOLINT(misc-no-recursion)
    const LogicalNode& node, plan_ir::CteId target_id,
    const StrSet& consumer_aliases, bool exposed, StrSet* used_lower) {
  const LO op = node.expr.operation;
  if (op == LO::kCteConsumer && node.kids.empty() &&
      node.expr.cte_id == target_id) {
    if (exposed) {
      return false;
    }
    if (node.scan_filter) {
      if (ExpressionContainsQuery(node.scan_filter)) {
        return false;
      }
      for (const Col& c : node.scan_filter->TouchedColumns()) {
        if (!RecordCteReferencedCol(c, consumer_aliases,
                                    /*require_alias=*/false, used_lower)) {
          return false;
        }
      }
    }
    return true;
  }
  if (rd::OneOf(op, LO::kDerivedPlan, LO::kVectorSearch, LO::kApply,
                LO::kSample, LO::kRecursiveCte)) {
    return false;
  }
  const bool exposes_all_cols =
      rd::IsSetOp(op) || (op == LO::kDistinct && node.expr.target_list.empty());
  const bool stops_exposure =
      (op == LO::kProjection && !node.expr.target_list.empty()) ||
      op == LO::kAggregation;
  if (exposed && !stops_exposure && !exposes_all_cols &&
      !rd::OneOf(op, LO::kSort, LO::kTopN, LO::kLimit, LO::kSelection,
                 LO::kCteAnchor, LO::kCteProducer, LO::kJoin, LO::kOuterJoin,
                 LO::kCrossJoin, LO::kSemiJoin, LO::kAntiJoin, LO::kDistinct,
                 LO::kCteConsumer)) {
    return false;
  }
  const auto scan_expr = [&](const Expr& e) -> bool {
    if (!e) {
      return true;
    }
    if (ExpressionContainsQuery(e)) {
      return false;
    }
    for (const Col& c : e->TouchedColumns()) {
      if (!RecordCteReferencedCol(c, consumer_aliases,
                                  /*require_alias=*/true, used_lower)) {
        return false;
      }
    }
    return true;
  };
  if (!scan_expr(node.scan_filter) ||
      (rd::HasPred(node.expr) && !scan_expr(*node.expr.predicate)) ||
      (node.expr.demand_guard && *node.expr.demand_guard &&
       !scan_expr(*node.expr.demand_guard))) {
    return false;
  }
  for (const NE& t : node.expr.target_list) {
    if (!scan_expr(t.expression)) {
      return false;
    }
  }
  for (const Expr& g : node.expr.grouping_sets) {
    if (!scan_expr(g)) {
      return false;
    }
  }
  for (const Expr& p : node.expr.partition_by) {
    if (!scan_expr(p)) {
      return false;
    }
  }
  const bool pass_exposed = exposes_all_cols || (exposed && !stops_exposure);
  for (size_t i = 0; i < node.kids.size(); ++i) {
    if (!node.kids[i]) {
      continue;
    }
    bool kid_exposed = pass_exposed;
    if (op == LO::kCteAnchor) {
      kid_exposed = (i == 0)
                        ? SubtreeContainsCteConsumer(*node.kids[0], target_id)
                        : pass_exposed;
    } else if (op == LO::kCteProducer) {
      kid_exposed = exposed;
    } else if (rd::OneOf(op, LO::kSemiJoin, LO::kAntiJoin) && i == 1) {
      kid_exposed = false;
    }
    if (!CollectCteReferencedColumns(*node.kids[i], target_id, consumer_aliases,
                                     kid_exposed, used_lower)) {
      return false;
    }
  }
  return true;
}

bool TryUnwrapSingleRefCteConsumer(const Memo& m,
                                   const std::vector<AntiAncestor>& ancestors,
                                   NodePtr& anchor, NodePtr* cslot,
                                   NodePtr& prod_body, const Expr& cfilter) {
  if (!anchor || !cslot || !*cslot || !prod_body ||
      prod_body->relations.empty() || prod_body->sample_barrier) {
    return false;
  }
  const LogicalNode& cons = **cslot;
  if (cons.relations.size() != 1) {
    return false;
  }
  const Str alias = cons.relations[0];
  if (alias.empty() || anchor->kids[1]->relations.size() != 1 ||
      anchor->kids[1]->relations[0] != alias) {
    return false;
  }
  // Only unwrap when ancestors up to the enclosing kCteProducer (or root)
  // inherit relations without sibling disjointness hazards or outer alias refs.
  for (size_t i = ancestors.size(); i-- > 0;) {
    const LogicalNode& an = *ancestors[i].node;
    const LO aop = an.expr.operation;
    if (aop == LO::kCteProducer) {
      break;
    }
    if (aop == LO::kCteAnchor && ancestors[i].child_idx == 1) {
      continue;
    }
    if (rd::IsSetOp(aop)) {
      continue;
    }
    return false;
  }
  std::vector<Col> prod_cols;
  if (!ResolveCteProducerOutputCols(m, *prod_body, &prod_cols) ||
      prod_cols.empty()) {
    return false;
  }
  if (rd::IsSetOp(prod_body->expr.operation)) {
    for (Col& pc : prod_cols) {
      pc.schema.clear();
    }
  }
  std::unordered_map<Str, Col> by_name;
  by_name.reserve(prod_cols.size());
  for (const Col& pc : prod_cols) {
    if (pc.name.empty() || pc.name == "*") {
      return false;
    }
    if (!by_name.emplace(AsciiToLower(pc.name), pc).second) {
      return false;
    }
  }
  Expr translated_cfilter;
  if (cfilter) {
    translated_cfilter =
        TranslateConsumerExprToProducer(m, cfilter, alias, *prod_body);
    if (!translated_cfilter) {
      return false;
    }
  }
  // Collect the unary spine from anchor->kids[1] down to cons (exclusive).
  std::vector<LogicalNode*> spine;
  for (LogicalNode* cur = anchor->kids[1].get(); cur != &cons;) {
    if (cur == nullptr || cur->kids.size() != 1 || !cur->kids[0] ||
        cur->relations.size() != 1 || cur->relations[0] != alias) {
      return false;
    }
    const LO op = cur->expr.operation;
    if (!rd::OneOf(op, LO::kSelection, LO::kProjection, LO::kAggregation,
                   LO::kSort, LO::kTopN, LO::kLimit, LO::kDistinct,
                   LO::kWindow)) {
      return false;
    }
    if (cur->expr.output_schema.ColumnCount() > 0 &&
        SchemaMentionsRels(cur->expr.output_schema, StrSet{alias})) {
      return false;
    }
    spine.push_back(cur);
    cur = cur->kids[0].get();
  }
  auto rewrite_expr = [&](const Expr& root_e) -> std::optional<Expr> {
    if (!root_e) {
      return root_e;
    }
    if (ExpressionContainsQuery(root_e)) {
      return std::nullopt;
    }
    bool ok = true;
    auto walk = [&](auto&& self, const Expr& cur,
                    bool allow_count_star) -> Expr {
      if (!cur || !ok) {
        return cur;
      }
      if (cur->Type() == TT::kColumnValue) {
        const Col& c = rd::ColOf(cur);
        if (c.name == "*") {
          if (allow_count_star && c.schema.empty()) {
            return cur;
          }
          ok = false;
          return cur;
        }
        if (!c.schema.empty() && IdentifierEquals(c.schema, alias)) {
          const auto it = by_name.find(AsciiToLower(c.name));
          if (it == by_name.end()) {
            ok = false;
            return cur;
          }
          return ColumnValueExp(it->second);
        }
        return cur;
      }
      auto kids = ExpressionChildren(cur);
      if (kids.empty()) {
        return cur;
      }
      const bool is_count_agg =
          cur->Type() == TT::kAggregateExp &&
          cur->AsAggregateExpression().GetType() == AT::kCount;
      bool changed = false;
      for (size_t ki = 0; ki < kids.size(); ++ki) {
        Expr nk = self(self, kids[ki], is_count_agg && ki == 0);
        if (!ok) {
          return cur;
        }
        if (nk.get() != kids[ki].get()) {
          kids[ki] = std::move(nk);
          changed = true;
        }
      }
      return changed ? WithExpressionChildren(cur, std::move(kids)) : cur;
    };
    Expr out = walk(walk, root_e, /*allow_count_star=*/false);
    return ok ? std::optional<Expr>(std::move(out)) : std::nullopt;
  };
  // Validate all expressions in the spine before mutating anything.
  const auto is_expandable_star = [&](const LE& e, const NE& t) -> bool {
    if (e.operation != LO::kProjection || !t.name.empty() ||
        !rd::IsCol(t.expression)) {
      return false;
    }
    const Col& c = rd::ColOf(t.expression);
    return c.name == "*" &&
           (c.schema.empty() || IdentifierEquals(c.schema, alias));
  };
  for (const LogicalNode* sp : spine) {
    const LE& e = sp->expr;
    if ((sp->scan_filter && !rewrite_expr(sp->scan_filter)) ||
        (rd::HasPred(e) && !rewrite_expr(*e.predicate)) ||
        (e.demand_guard && !rewrite_expr(*e.demand_guard))) {
      return false;
    }
    for (const NE& t : e.target_list) {
      if (is_expandable_star(e, t)) {
        continue;
      }
      if (!rewrite_expr(t.expression)) {
        return false;
      }
    }
    for (const Expr& g : e.grouping_sets) {
      if (!rewrite_expr(g)) {
        return false;
      }
    }
    for (const Expr& p : e.partition_by) {
      if (!rewrite_expr(p)) {
        return false;
      }
    }
  }
  // Commit: attach translated filter, rewrite spine expressions, swap *cslot
  // with prod_body, and refresh relations up through ancestors.
  if (translated_cfilter) {
    prod_body = MakeSelNode(std::move(prod_body), std::move(translated_cfilter),
                            "cte-1ref-filter:", cons.branch_local);
  }
  PropagateFlags(*prod_body, cons.branch_local, cons.sample_barrier);
  const StrVec new_rels = prod_body->relations;
  for (LogicalNode* sp : spine) {
    LE& e = sp->expr;
    const auto apply = [&](Expr& slot) {
      if (slot) {
        slot = *rewrite_expr(slot);
      }
    };
    apply(sp->scan_filter);
    if (rd::HasPred(e)) {
      apply(*e.predicate);
    }
    if (e.demand_guard) {
      apply(*e.demand_guard);
    }
    TVec new_tl;
    bool expanded_any = false;
    for (NE& t : e.target_list) {
      if (is_expandable_star(e, t)) {
        if (!expanded_any) {
          new_tl.reserve(e.target_list.size() + prod_cols.size());
          for (const NE& prev : e.target_list) {
            if (&prev == &t) {
              break;
            }
            new_tl.push_back(prev);
          }
          expanded_any = true;
        }
        for (const Col& pc : prod_cols) {
          new_tl.emplace_back(pc.name, ColumnValueExp(pc));
        }
        continue;
      }
      const Str orig_col_name =
          (e.operation == LO::kProjection && t.name.empty() &&
           rd::IsCol(t.expression) &&
           IdentifierEquals(rd::ColOf(t.expression).schema, alias))
              ? rd::ColOf(t.expression).name
              : Str{};
      apply(t.expression);
      if (!orig_col_name.empty() && t.name.empty() &&
          (!rd::IsCol(t.expression) ||
           !IdentifierEquals(rd::ColOf(t.expression).name, orig_col_name))) {
        t.name = orig_col_name;
      }
      if (expanded_any) {
        new_tl.push_back(std::move(t));
      }
    }
    if (expanded_any) {
      e.target_list = std::move(new_tl);
    }
    for (Expr& g : e.grouping_sets) {
      apply(g);
    }
    for (Expr& p : e.partition_by) {
      apply(p);
    }
    sp->relations = new_rels;
    sp->is_base_group = false;
  }
  *cslot = std::move(prod_body);
  const bool bl = anchor->branch_local;
  const bool sb = anchor->sample_barrier;
  anchor = std::move(anchor->kids[1]);
  PropagateFlags(*anchor, bl, sb);
  for (size_t i = ancestors.size(); i-- > 0;) {
    LogicalNode& an = *ancestors[i].node;
    const LO aop = an.expr.operation;
    if (aop == LO::kCteProducer) {
      an.relations = an.kids[0]->relations;
      an.is_base_group = false;
      break;
    }
    if (aop == LO::kCteAnchor && ancestors[i].child_idx == 1) {
      an.relations = an.kids[1]->relations;
      an.is_base_group = false;
    } else if (rd::IsSetOp(aop)) {
      StrVec u;
      for (const auto& k : an.kids) {
        if (k) {
          u = rd::UnionRels(u, k->relations);
        }
      }
      an.relations = std::move(u);
      an.is_base_group = false;
    }
  }
  return true;
}

// Static scalar type the hard-throw gate needs to classify arithmetic,
// aggregates, comparisons and boolean operators; `type == kNull` is an untyped
// NULL literal. `collation` is the VARCHAR collation tag (0 none, 1 binary,
// 2 und:ci); `is_json` marks a JSON-tagged VARCHAR literal (a column schema
// cannot record JSON, matching the planner's SafePlannerExpression typing).
struct CteArgType {
  VT type{VT::kNull};
  bool is_unsigned{false};
  bool is_bool{false};
  bool is_container{false};
  uint8_t collation{0};
  bool is_json{false};
};

// Comparison operands the engine compares without raising: mirrors the
// SafePlannerExpression `comparable` rule (plan/cascades.cpp) — numbers with
// numbers, or one matching scalar type, with no JSON and no two different
// explicit collations ("Collation conflict between comparison operands").
bool CteArgsComparable(const CteArgType& a, const CteArgType& b) {
  constexpr auto kMaxCollation =
      static_cast<uint8_t>(Collation::kCaseInsensitive);
  if (a.is_json || b.is_json || a.is_container || b.is_container ||
      a.collation > kMaxCollation || b.collation > kMaxCollation ||
      (a.collation != 0 && b.collation != 0 && a.collation != b.collation)) {
    return false;
  }
  const auto is_num = [](VT t) {
    return rd::OneOf(t, VT::kInt64, VT::kDouble, VT::kNumeric);
  };
  return a.type == VT::kNull || b.type == VT::kNull ||
         (is_num(a.type) && is_num(b.type)) ||
         (a.type == b.type &&
          (a.type != VT::kDate || (!a.is_unsigned && !b.is_unsigned)) &&
          rd::OneOf(a.type, VT::kDate, VT::kTimestamp, VT::kDatetime, VT::kTime,
                    VT::kInterval, VT::kBytes, VT::kVarChar));
}

bool IsBoolOrNullArg(const std::optional<CteArgType>& t) {
  return t.has_value() && (t->is_bool || t->type == VT::kNull);
}

bool IsSignedNumberArg(const CteArgType& t) {
  return (t.type == VT::kInt64 && !t.is_unsigned && !t.is_bool) ||
         t.type == VT::kDouble || t.type == VT::kNull;
}

// Proves the type of columns (Memo schemas, or the target list / grouping key
// of `scope`, the node whose output the expression reads), literals,
// INT64/DOUBLE `+ - * /`, boolean operators, CASE and COALESCE/IFNULL; nullopt
// for everything else.
std::optional<CteArgType> CteExprArgType(  // NOLINT(misc-no-recursion)
    const Memo& m, const Expr& e, size_t depth = 0,
    const LogicalNode* scope = nullptr) {
  if (!e || depth > 64 || ContainsParameterSlot(e)) {
    return std::nullopt;
  }
  const auto merge = [](std::optional<CteArgType>& acc,
                        const std::optional<CteArgType>& t) {
    if (!t) {
      return false;
    }
    if (t->type == VT::kNull) {
      return true;
    }
    if (acc && acc->type != VT::kNull &&
        (acc->type != t->type || acc->is_unsigned != t->is_unsigned ||
         acc->is_bool != t->is_bool || acc->is_container != t->is_container ||
         acc->collation != t->collation || acc->is_json != t->is_json)) {
      return false;
    }
    acc = t;
    return true;
  };
  switch (e->Type()) {
    case TT::kConstantValue: {
      const Value& v = e->AsConstantValue().GetValue();
      if (v.IsNull()) {
        return CteArgType{};
      }
      if (v.IsVector()) {
        return std::nullopt;
      }
      return CteArgType{
          .type = v.type,
          .is_unsigned = v.IsUnsigned(),
          .is_bool = v.type == VT::kInt64 && v.Collation() == 4,
          .is_container = v.IsArray() || v.IsStruct(),
          .collation = static_cast<uint8_t>(
              v.type == VT::kVarChar && !v.IsJson() ? v.Collation() : 0U),
          .is_json = v.IsJson()};
    }
    case TT::kColumnValue: {
      // A bare name read from a projection or aggregation output binds to its
      // unique grouping key or target of that name (e.g. the `__gw_agg_0`
      // holding SUM(amt) in a HAVING filter); two candidates, one of which
      // could shadow the other, fail closed.
      const Col& col = rd::ColOf(e);
      if (col.name.empty() || col.name == "*") {
        return std::nullopt;
      }
      if (col.schema.empty()) {
        const LogicalNode* s = scope;
        while (s != nullptr && s->kids.size() == 1 && s->kids[0] &&
               !s->sample_barrier && s->expr.derived_plan == nullptr &&
               s->expr.relational_statement == nullptr &&
               s->expr.output_schema.ColumnCount() == 0 &&
               (rd::OneOf(s->expr.operation, LO::kSelection, LO::kSort,
                          LO::kTopN, LO::kLimit) ||
                (s->expr.operation == LO::kDistinct &&
                 s->expr.target_list.empty()))) {
          s = s->kids[0].get();
        }
        if (s == nullptr || s->sample_barrier ||
            s->expr.derived_plan != nullptr ||
            s->expr.relational_statement != nullptr ||
            !rd::OneOf(s->expr.operation, LO::kProjection, LO::kAggregation)) {
          return std::nullopt;
        }
        const Str& name = col.name;
        const bool is_agg = s->expr.operation == LO::kAggregation;
        std::vector<const Expr*> defs;
        // Match AggregationPlan::GenerateSchema() slot order: grouping keys
        // (grouping_sets, or partition_by when empty) before target_list.
        if (is_agg) {
          const auto& gkeys = s->expr.grouping_sets.empty()
                                  ? s->expr.partition_by
                                  : s->expr.grouping_sets;
          for (size_t i = 0; i < gkeys.size(); ++i) {
            const Expr& g = gkeys[i];
            if (!g || (rd::IsCol(g) && rd::ColOf(g).name == "*")) {
              return std::nullopt;
            }
            if (rd::IsCol(g)) {
              if (IdentifierEquals(rd::ColOf(g).name, name)) {
                defs.push_back(&g);
              }
            } else if (IdentifierEquals("group_key_" + std::to_string(i),
                                        name)) {
              return std::nullopt;
            }
          }
        }
        for (size_t i = 0; i < s->expr.target_list.size(); ++i) {
          const NE& t = s->expr.target_list[i];
          if (!t.expression || (rd::IsCol(t.expression) &&
                                rd::ColOf(t.expression).name == "*")) {
            return std::nullopt;
          }
          if (!t.name.empty()) {
            if (t.name.find('.') != Str::npos) {
              if (IdentifierEquals(t.name, name) ||
                  IdentifierEquals(Col(t.name).name, name)) {
                return std::nullopt;
              }
            } else if (IdentifierEquals(t.name, name)) {
              defs.push_back(&t.expression);
            }
            continue;
          }
          const Str eff_name = rd::IsCol(t.expression)
                                   ? rd::ColOf(t.expression).name
                                   : "$col" + std::to_string(i);
          if (!IdentifierEquals(eff_name, name)) {
            continue;
          }
          // AggregationPlan::GenerateSchema leaves unnamed targets unnamed
          // (only a matching pass-through grouping key already in `defs`
          // exposes the name); fail closed otherwise.
          if (is_agg && (!rd::IsCol(t.expression) || defs.empty())) {
            return std::nullopt;
          }
          defs.push_back(&t.expression);
        }
        if (defs.size() > 1 && rd::IsCol(*defs.front()) &&
            rg::all_of(defs, [&](const Expr* d) {
              return rd::IsCol(*d) && rd::ColOf(*d) == rd::ColOf(*defs.front());
            })) {
          defs.resize(1);  // A pass-through grouping key listed twice.
        }
        if (defs.size() != 1) {
          return std::nullopt;
        }
        const LogicalNode* in =
            s->kids.size() == 1 && s->kids[0] ? s->kids[0].get() : nullptr;
        return CteExprArgType(m, *defs.front(), depth + 1, in);
      }
      const Column* cm = rd::LookupMemoCol(m, col);
      if (cm == nullptr || cm->IsVector()) {
        return std::nullopt;
      }
      return CteArgType{
          .type = cm->Type(),
          .is_unsigned = cm->IsUnsigned(),
          .is_bool = cm->IsBool(),
          .is_container = rd::OneOf(cm->Type(), VT::kArray, VT::kStruct),
          .collation = static_cast<uint8_t>(
              cm->Type() == VT::kVarChar ? cm->GetCollation() : 0U)};
    }
    case TT::kAggregateExp: {
      // Result types of the aggregates the hard-throw gate admits; grouped
      // modifiers and partial states (BYTES) stay unproven.
      const auto& a = e->AsAggregateExpression();
      if (a.NeedsGroupContext() || a.HasInnerGroupBy() || a.HavingCondition() ||
          a.GetPartialMode() != PartialAggMode::kNone) {
        return std::nullopt;
      }
      const bool star =
          rd::IsCol(a.Child()) && rd::ColOf(a.Child()).name == "*";
      if (a.GetType() == AT::kCount) {
        if ((!a.Child() || star) &&
            (a.Distinct() || (star && !rd::ColOf(a.Child()).schema.empty()))) {
          return std::nullopt;
        }
        return CteArgType{.type = VT::kInt64};
      }
      if (!a.Child() || star) {
        return std::nullopt;
      }
      if (a.GetType() == AT::kCountIf) {
        return CteArgType{.type = VT::kInt64};
      }
      const auto ct = CteExprArgType(m, a.Child(), depth + 1, scope);
      if (!ct) {
        return std::nullopt;
      }
      switch (a.GetType()) {
        case AT::kMin:
        case AT::kMax:
        case AT::kAnyValue:
          return ct;
        case AT::kLogicalAnd:
        case AT::kLogicalOr:
          return CteArgType{.type = VT::kInt64, .is_bool = true};
        case AT::kSum:
        case AT::kAvg:
          if (ct->type == VT::kDouble ||
              (a.GetType() == AT::kAvg && ct->type == VT::kInt64 &&
               !ct->is_unsigned && !ct->is_bool)) {
            return CteArgType{.type = VT::kDouble};
          }
          if (a.GetType() == AT::kSum && ct->type == VT::kInt64 &&
              !ct->is_unsigned && !ct->is_bool) {
            return CteArgType{.type = VT::kInt64};
          }
          return std::nullopt;
        default:
          return std::nullopt;
      }
    }
    case TT::kUnaryExp: {
      const UO op = e->AsUnaryExpression().Op();
      return rd::OneOf(op, UO::kNot, UO::kIsNull, UO::kIsNotNull)
                 ? std::optional<CteArgType>(
                       CteArgType{.type = VT::kInt64, .is_bool = true})
                 : std::nullopt;
    }
    case TT::kBinaryExp: {
      const auto& b = e->AsBinaryExpression();
      const BO op = b.Op();
      if (rd::OneOf(op, BO::kEquals, BO::kNotEquals, BO::kLessThan,
                    BO::kLessThanEquals, BO::kGreaterThan,
                    BO::kGreaterThanEquals, BO::kIsDistinctFrom,
                    BO::kIsNotDistinctFrom, BO::kAnd, BO::kOr)) {
        return CteArgType{.type = VT::kInt64, .is_bool = true};
      }
      if (!rd::OneOf(op, BO::kAdd, BO::kSubtract, BO::kMultiply, BO::kDivide)) {
        return std::nullopt;
      }
      const auto l = CteExprArgType(m, b.Left(), depth + 1, scope);
      const auto r = CteExprArgType(m, b.Right(), depth + 1, scope);
      if (!l || !r || !IsSignedNumberArg(*l) || !IsSignedNumberArg(*r) ||
          (l->type == VT::kNull && r->type == VT::kNull)) {
        return std::nullopt;
      }
      const bool dbl =
          op == BO::kDivide || l->type == VT::kDouble || r->type == VT::kDouble;
      return CteArgType{.type = dbl ? VT::kDouble : VT::kInt64};
    }
    case TT::kCaseExp: {
      const auto& c = e->AsCaseExpression();
      std::optional<CteArgType> acc;
      for (const auto& [cond, val] : c.when_clauses_) {
        if (!merge(acc, CteExprArgType(m, val, depth + 1, scope))) {
          return std::nullopt;
        }
      }
      if (c.else_clause_ &&
          !merge(acc, CteExprArgType(m, c.else_clause_, depth + 1, scope))) {
        return std::nullopt;
      }
      return acc ? acc : std::optional<CteArgType>(CteArgType{});
    }
    case TT::kFunctionCallExp: {
      const auto& fn = e->AsFunctionCallExpression();
      if (!IdentifierEquals(fn.FuncName(), "coalesce") &&
          !IdentifierEquals(fn.FuncName(), "ifnull")) {
        return std::nullopt;
      }
      std::optional<CteArgType> acc;
      for (const Expr& arg : fn.Args()) {
        if (!merge(acc, CteExprArgType(m, arg, depth + 1, scope))) {
          return std::nullopt;
        }
      }
      return acc;
    }
    default:
      return std::nullopt;
  }
}

// An AND/OR/NOT operand or CASE WHEN condition the engine accepts as BOOL
// (IsValidBoolOperand): a proven BOOL/NULL expression or an INT64 0/1 literal.
bool CteBoolOperand(const Memo& m, const Expr& e,
                    const LogicalNode* scope = nullptr) {
  if (rd::IsConst(e)) {
    const Value& v = rd::ValOf(e);
    return v.IsNull() || (v.type == VT::kInt64 && !v.IsUnsigned() &&
                          (v.value.int_value == 0 || v.value.int_value == 1));
  }
  return IsBoolOrNullArg(CteExprArgType(m, e, 0, scope));
}

// ---------------------------------------------------------------------------
// Snapshot overflow proof (RboOptions::snapshot_column_bounds): interval
// bounds of INT64/DOUBLE expressions over snapshot-exact base-table columns
// and exact row bounds of subtrees, so the hard-throw gate can prove `+ - *`,
// `/ c`, unary `-` and SUM never overflow on the rows this snapshot holds.
// ---------------------------------------------------------------------------

enum class BoundKind : uint8_t { kAbsent, kUnproven, kBound };

// A column's bound over one node's output: kAbsent when the node has no such
// column, kUnproven when it cannot be bounded.
struct ColumnBound {
  BoundKind kind{BoundKind::kUnproven};
  ValueInterval iv{};
};

// Either candidate may be the one a reference binds to, so their hull bounds
// it.
ColumnBound MergeColumnBounds(const ColumnBound& a, const ColumnBound& b) {
  if (a.kind == BoundKind::kAbsent) {
    return b;
  }
  if (b.kind == BoundKind::kAbsent) {
    return a;
  }
  if (a.kind == BoundKind::kUnproven || b.kind == BoundKind::kUnproven) {
    return {};
  }
  const auto hull = IntervalHull(a.iv, b.iv);
  return hull ? ColumnBound{.kind = BoundKind::kBound, .iv = *hull}
              : ColumnBound{};
}

std::optional<ValueInterval> ProveExprBound(const Memo& m,
                                            const LogicalNode& input,
                                            const Expr& e,
                                            const SnapshotBoundsFn& fn,
                                            size_t depth = 0);

// Mirrors ProveColumnDomain's name resolution. Values reach `node` unchanged
// from a base-table scan (outer joins only add NULLs) or from a projection
// target whose expression is bounded in turn.
ColumnBound ProveColumnBound(  // NOLINT(misc-no-recursion)
    const Memo& m, const LogicalNode& node, const Col& col,
    const SnapshotBoundsFn& fn, size_t depth) {
  const LE& e = node.expr;
  const LO op = e.operation;
  if (depth > 64 || col.name.empty() || col.name == "*" ||
      node.sample_barrier || e.derived_plan != nullptr ||
      e.relational_statement != nullptr ||
      rg::any_of(node.kids, [](const NodePtr& k) { return !k; })) {
    return {};
  }
  const auto from_kid = [&](size_t i) {
    return ProveColumnBound(m, *node.kids[i], col, fn, depth + 1);
  };
  if (op == LO::kScan) {
    if (node.relations.size() != 1 || e.vector_search != nullptr ||
        e.output_schema.ColumnCount() != 0) {
      return {};
    }
    const Str& rel = node.relations[0];
    if (!col.schema.empty() && !IdentifierEquals(col.schema, rel)) {
      return {.kind = BoundKind::kAbsent};
    }
    const auto it = m.GetTableSchemas().find(rel);
    if (it == m.GetTableSchemas().end()) {
      return {};
    }
    const Column* hit = nullptr;
    for (size_t i = 0; i < it->second.ColumnCount(); ++i) {
      const Column& c = it->second.GetColumn(i);
      if (IdentifierEquals(c.Name().name, col.name)) {
        if (hit != nullptr) {
          return {};
        }
        hit = &c;
      }
    }
    if (hit == nullptr) {
      return {.kind = BoundKind::kAbsent};
    }
    if (hit->IsBool() || hit->IsUnsigned() || hit->IsVector() ||
        !rd::OneOf(hit->Type(), VT::kInt64, VT::kDouble)) {
      return {};
    }
    const auto b = fn(rel, hit->Name().name);
    if (!b) {
      return {};
    }
    if (b->type == VT::kNull) {
      return {.kind = BoundKind::kBound, .iv = ValueInterval::Null()};
    }
    if (b->type != hit->Type()) {
      return {};
    }
    if (b->type == VT::kInt64) {
      return {.kind = BoundKind::kBound,
              .iv = ValueInterval::Int(b->int_lo, b->int_hi)};
    }
    const auto iv = ValueInterval::Double(b->dbl_lo, b->dbl_hi);
    return iv ? ColumnBound{.kind = BoundKind::kBound, .iv = *iv}
              : ColumnBound{};
  }
  if (rd::OneOf(op, LO::kSelection, LO::kSort, LO::kTopN, LO::kLimit) ||
      (op == LO::kDistinct && e.target_list.empty())) {
    return node.kids.size() == 1 && e.output_schema.ColumnCount() == 0
               ? from_kid(0)
               : ColumnBound{};
  }
  if (rd::OneOf(op, LO::kSemiJoin, LO::kAntiJoin) && node.kids.size() == 2 &&
      e.target_list.empty() && e.output_schema.ColumnCount() == 0) {
    return from_kid(0);
  }
  if ((rd::OneOf(op, LO::kCrossJoin, LO::kOuterJoin) ||
       (op == LO::kJoin &&
        (e.join_type == 0 ||
         e.join_type == static_cast<uint8_t>(JoinKind::kSingle)))) &&
      node.kids.size() == 2 && e.target_list.empty() &&
      e.output_schema.ColumnCount() == 0) {
    return MergeColumnBounds(from_kid(0), from_kid(1));
  }
  if (op != LO::kProjection || node.kids.size() != 1) {
    return {};
  }
  // An output answers to its alias, to a bare column's own name, and to its
  // recorded output column (ProveColumnDomain's add_output).
  const size_t recorded = e.output_schema.ColumnCount();
  if (recorded != 0 && recorded != e.target_list.size()) {
    return {};
  }
  ColumnBound out{.kind = BoundKind::kAbsent};
  const auto names = [&](const Col& c) {
    return IdentifierEquals(c.name, col.name) &&
           (col.schema.empty() || IdentifierEquals(c.schema, col.schema));
  };
  for (size_t i = 0; i < e.target_list.size(); ++i) {
    const NE& t = e.target_list[i];
    if (!t.expression ||
        (rd::IsCol(t.expression) && rd::ColOf(t.expression).name == "*")) {
      return {};
    }
    const Col own = !t.name.empty()           ? Col("", t.name)
                    : rd::IsCol(t.expression) ? rd::ColOf(t.expression)
                                              : Col();
    if (names(own) ||
        (recorded != 0 && names(e.output_schema.GetColumn(i).Name()))) {
      const auto iv =
          ProveExprBound(m, *node.kids[0], t.expression, fn, depth + 1);
      out = MergeColumnBounds(
          out, iv ? ColumnBound{.kind = BoundKind::kBound, .iv = *iv}
                  : ColumnBound{});
    } else if (own.schema.empty() && IdentifierEquals(own.name, col.name)) {
      // `x.a` may still mean this output through an alias recorded elsewhere.
      return {};
    }
  }
  return out;
}

// Every non-NULL value `e` takes over `input`'s rows lies in the returned
// interval, and evaluating `e` never raises. Covers literals, bounded
// columns, INT64/DOUBLE `+ - *`, `/` by a finite non-zero literal (DOUBLE
// division; INT64 -1 excluded like the strict gate), unary `-`, COALESCE /
// IFNULL and CASE whose conditions pass the strict gate.
std::optional<ValueInterval> ProveExprBound(  // NOLINT(misc-no-recursion)
    const Memo& m, const LogicalNode& input, const Expr& e,
    const SnapshotBoundsFn& fn, size_t depth) {
  if (!e || depth > 64 || ContainsParameterSlot(e)) {
    return std::nullopt;
  }
  const auto sub = [&](const Expr& x) {
    return ProveExprBound(m, input, x, fn, depth + 1);
  };
  switch (e->Type()) {
    case TT::kConstantValue: {
      const Value& v = e->AsConstantValue().GetValue();
      if (v.IsNull()) {
        return ValueInterval::Null();
      }
      if (v.type == VT::kInt64 && !v.IsUnsigned() && v.Collation() != 4) {
        return ValueInterval::Int(v.value.int_value, v.value.int_value);
      }
      if (v.type == VT::kDouble) {
        return ValueInterval::Double(v.value.double_value,
                                     v.value.double_value);
      }
      return std::nullopt;
    }
    case TT::kColumnValue: {
      const ColumnBound cb =
          ProveColumnBound(m, input, rd::ColOf(e), fn, depth + 1);
      return cb.kind == BoundKind::kBound ? std::optional(cb.iv) : std::nullopt;
    }
    case TT::kUnaryExp: {
      const auto& u = e->AsUnaryExpression();
      if (u.Op() != UO::kMinus) {
        return std::nullopt;
      }
      const auto c = sub(u.Child());
      return c ? IntervalNeg(*c) : std::nullopt;
    }
    case TT::kBinaryExp: {
      const auto& b = e->AsBinaryExpression();
      const auto l = sub(b.Left());
      if (!l) {
        return std::nullopt;
      }
      if (b.Op() == BO::kDivide) {
        if (!rd::IsConst(b.Right()) || ContainsParameterSlot(b.Right())) {
          return std::nullopt;
        }
        const Value& rv = b.Right()->AsConstantValue().GetValue();
        if (rv.type == VT::kInt64 && !rv.IsUnsigned() && rv.Collation() != 4 &&
            rv.value.int_value != 0 && rv.value.int_value != -1) {
          return IntervalDivConst(*l, static_cast<double>(rv.value.int_value));
        }
        return rv.type == VT::kDouble
                   ? IntervalDivConst(*l, rv.value.double_value)
                   : std::nullopt;
      }
      const auto r = sub(b.Right());
      if (!r) {
        return std::nullopt;
      }
      switch (b.Op()) {
        case BO::kAdd:
          return IntervalAdd(*l, *r);
        case BO::kSubtract:
          return IntervalSub(*l, *r);
        case BO::kMultiply:
          return IntervalMul(*l, *r);
        default:
          return std::nullopt;
      }
    }
    case TT::kCaseExp: {
      const auto& c = e->AsCaseExpression();
      std::optional<ValueInterval> acc =
          c.else_clause_ ? sub(c.else_clause_) : ValueInterval::Null();
      for (const auto& [cond, val] : c.when_clauses_) {
        if (!acc || !cond ||
            CteExprHasHardThrow(m, cond, depth + 1, nullptr, &input)) {
          return std::nullopt;
        }
        const auto v = sub(val);
        acc = v ? IntervalHull(*acc, *v) : std::nullopt;
      }
      return acc;
    }
    case TT::kFunctionCallExp: {
      const auto& fc = e->AsFunctionCallExpression();
      if ((!IdentifierEquals(fc.FuncName(), "coalesce") &&
           !IdentifierEquals(fc.FuncName(), "ifnull")) ||
          fc.Args().empty()) {
        return std::nullopt;
      }
      std::optional<ValueInterval> acc = ValueInterval::Null();
      for (const Expr& arg : fc.Args()) {
        const auto v = sub(arg);
        acc = (acc && v) ? IntervalHull(*acc, *v) : std::nullopt;
      }
      return acc;
    }
    default:
      return std::nullopt;
  }
}

// Exact upper bound on the rows `n` can produce on this snapshot: scans
// report their exact row count; joins are bounded by (L + 1) * (R + 1),
// covering inner, outer, cross, single and mark joins; set operations by the
// sum of their inputs. Aggregations (grouping sets may multiply rows) and
// every other operator fail closed.
std::optional<uint64_t> ProveRowBound(  // NOLINT(misc-no-recursion)
    const Memo& m, const LogicalNode& n, const SnapshotBoundsFn& fn,
    size_t depth = 0) {
  const LE& e = n.expr;
  const LO op = e.operation;
  if (depth > 64 || n.sample_barrier || e.derived_plan != nullptr ||
      e.relational_statement != nullptr ||
      rg::any_of(n.kids, [](const NodePtr& k) { return !k; })) {
    return std::nullopt;
  }
  const auto kid = [&](size_t i) {
    return ProveRowBound(m, *n.kids[i], fn, depth + 1);
  };
  switch (op) {
    case LO::kScan: {
      if (n.relations.size() != 1 || e.vector_search != nullptr) {
        return std::nullopt;
      }
      const auto b = fn(n.relations[0], "");
      return b ? std::optional<uint64_t>(b->rows) : std::nullopt;
    }
    case LO::kSelection:
    case LO::kProjection:
    case LO::kSort:
    case LO::kTopN:
    case LO::kLimit:
    case LO::kDistinct:
      return n.kids.size() == 1 ? kid(0) : std::nullopt;
    case LO::kSemiJoin:
    case LO::kAntiJoin:
      return n.kids.size() == 2 ? kid(0) : std::nullopt;
    case LO::kJoin:
    case LO::kOuterJoin:
    case LO::kCrossJoin: {
      if (n.kids.size() != 2) {
        return std::nullopt;
      }
      const auto l = kid(0);
      const auto r = kid(1);
      const auto l1 = l ? RowBoundAdd(*l, 1) : std::nullopt;
      const auto r1 = r ? RowBoundAdd(*r, 1) : std::nullopt;
      return (l1 && r1) ? RowBoundMul(*l1, *r1) : std::nullopt;
    }
    case LO::kUnion:
    case LO::kUnionAll:
    case LO::kIntersect:
    case LO::kIntersectAll:
    case LO::kExcept:
    case LO::kExceptAll: {
      std::optional<uint64_t> acc = uint64_t{0};
      for (size_t i = 0; i < n.kids.size() && acc; ++i) {
        const auto k = kid(i);
        acc = k ? RowBoundAdd(*acc, *k) : std::nullopt;
      }
      return acc;
    }
    case LO::kEmpty:
      return uint64_t{0};
    default:
      return std::nullopt;
  }
}

// Proves `e` (an INT64/DOUBLE arithmetic subtree) never raises over
// `proof->input`'s rows and records the reliance.
bool ProvenNoOverflow(const Memo& m, const Expr& e,
                      const OverflowProof* proof) {
  if (proof == nullptr || proof->bounds == nullptr || !*proof->bounds ||
      proof->input == nullptr ||
      !ProveExprBound(m, *proof->input, e, *proof->bounds)) {
    return false;
  }
  if (proof->used != nullptr) {
    *proof->used = true;
  }
  return true;
}

// Proves SUM(arg) never overflows: every group holds at most all of
// `proof->input`'s rows, each inside arg's interval.
bool ProvenSumNoOverflow(const Memo& m, const AggregateExpression& a,
                         const OverflowProof* proof) {
  if (proof == nullptr || proof->bounds == nullptr || !*proof->bounds ||
      proof->input == nullptr || !a.Child() ||
      a.GetPartialMode() != PartialAggMode::kNone) {
    return false;
  }
  const auto iv = ProveExprBound(m, *proof->input, a.Child(), *proof->bounds);
  const auto rows = ProveRowBound(m, *proof->input, *proof->bounds);
  if (!iv || !rows || !SumCannotOverflow(*iv, *rows)) {
    return false;
  }
  if (proof->used != nullptr) {
    *proof->used = true;
  }
  return true;
}

// Conservative hard-throw gate shared by CTE branch specialization (Step 2.5),
// multi-ref CTE disjunctive pushdown (Step 4), and cross-GROUP-BY equi-filter
// propagation. Matches g3's SpecializeDiscriminatedUnionAllCtes /
// PushSharedCteRestrictions contract: rejects subqueries, parameter slots,
// volatile calls, CAST, unknown functions, variable divisors, divisor 0 or
// signed -1, DOUBLE divisors with |c| < 1 (or non-finite), and throwing
// aggregate sub-clauses. Overflowing operators raise too (AGENTS.md 2.2(2)):
// INT64/UINT64 `+ - *` raise on integer overflow, DOUBLE `+ - *` raise
// kIsInfinity when finite operands overflow (EvalDoubleArith), SUM raises on
// INT64/UINT64 overflow and on an infinite DOUBLE total (TryFinishTotal), and
// DATE/TIMESTAMP/INTERVAL/NUMERIC arithmetic, SUM/AVG(NUMERIC) and MIN/MAX
// over ARRAY/STRUCT raise as well. So `+ - *` is admitted only where
// SafePlannerExpression proves it total, SUM never, and aggregates need a
// proven argument type: AVG over INT64/UINT64/DOUBLE (Int128 / ExactF64Sum),
// MIN/MAX over a non-container, BIT_* over INT64, LOGICAL_*/COUNTIF over BOOL,
// and none may carry grouped modifiers (HAVING MAX/MIN, inner ORDER BY/LIMIT/
// GROUP BY, trailing arguments) or a partial aggregation mode.
// With `proof`, `+ - * /` and unary `-` that interval arithmetic over
// snapshot-exact column bounds proves in range, and SUM whose every group
// total provably stays in range, are admitted as well (OverflowProof).
bool CteExprHasHardThrow(  // NOLINT(misc-no-recursion)
    const Memo& m, const Expr& e, size_t depth, const OverflowProof* proof,
    const LogicalNode* scope) {
  if (!e) {
    return false;
  }
  if (depth > 64 || ExpressionContainsQuery(e) || ContainsParameterSlot(e) ||
      ContainsVolatileCall(e)) {
    return true;
  }
  if (SafeMemoExpression(m, e)) {
    return false;
  }
  const auto hard = [&](const Expr& ch) {
    return CteExprHasHardThrow(m, ch, depth + 1, proof, scope);
  };
  switch (e->Type()) {
    case TT::kConstantValue:
    case TT::kColumnValue:
      return false;
    case TT::kBinaryExp: {
      const auto& b = e->AsBinaryExpression();
      const BO op = b.Op();
      // `+ - *` reach here only when SafeMemoExpression could not prove
      // them total, so they may overflow.
      const bool ok_op = rd::OneOf(
          op, BO::kEquals, BO::kNotEquals, BO::kLessThan, BO::kLessThanEquals,
          BO::kGreaterThan, BO::kGreaterThanEquals, BO::kIsDistinctFrom,
          BO::kIsNotDistinctFrom, BO::kAnd, BO::kOr);
      bool ok_div_const = false;
      if (op == BO::kDivide && rd::IsConst(b.Right()) &&
          !b.Right()->AsConstantValue().GetValue().IsNull() &&
          CteExprArgType(m, e, 0, scope).has_value()) {
        const Value& rv = b.Right()->AsConstantValue().GetValue();
        // Matches the SafePlannerExpression divisor rule (rewrite.cpp): a
        // finite DOUBLE divisor below 1 can still overflow a finite dividend.
        ok_div_const =
            (rv.type == VT::kInt64 &&
             (rv.IsUnsigned()
                  ? static_cast<uint64_t>(rv.value.int_value) != 0
                  : (rv.value.int_value != 0 && rv.value.int_value != -1))) ||
            (rv.type == VT::kDouble && std::isfinite(rv.value.double_value) &&
             std::abs(rv.value.double_value) >= 1.0);
      }
      if (!ok_op && !ok_div_const) {
        // ProveExprBound covers the whole subtree, so nothing below can raise.
        return !rd::OneOf(op, BO::kAdd, BO::kSubtract, BO::kMultiply,
                          BO::kDivide) ||
               !ProvenNoOverflow(m, e, proof);
      }
      if (rd::OneOf(op, BO::kAnd, BO::kOr)) {
        // "AND/OR requires BOOL operands" (NeedsBooleanRight).
        if (!CteBoolOperand(m, b.Left(), scope) ||
            !CteBoolOperand(m, b.Right(), scope)) {
          return true;
        }
      } else if (ok_op) {
        // Cross-type operands raise "type mismatch" and two different
        // collations raise a collation conflict.
        const auto lt = CteExprArgType(m, b.Left(), 0, scope);
        const auto rt = CteExprArgType(m, b.Right(), 0, scope);
        if (!lt || !rt || !CteArgsComparable(*lt, *rt)) {
          return true;
        }
      }
      return hard(b.Left()) || hard(b.Right());
    }
    case TT::kUnaryExp: {
      const auto& u = e->AsUnaryExpression();
      if (u.Op() == UO::kMinus) {
        return !ProvenNoOverflow(m, e, proof);
      }
      return !rd::OneOf(u.Op(), UO::kNot, UO::kIsNull, UO::kIsNotNull) ||
             (u.Op() == UO::kNot && !CteBoolOperand(m, u.Child(), scope)) ||
             hard(u.Child());
    }
    case TT::kAggregateExp: {
      const auto& a = e->AsAggregateExpression();
      // Grouped modifiers (HAVING MAX/MIN compares incomparable values via
      // TryLess, inner ORDER BY/LIMIT, trailing arguments), multi-level
      // aggregation and partial states are not proven total.
      if (a.NeedsGroupContext() || a.HasInnerGroupBy() || a.HavingCondition() ||
          a.GetPartialMode() != PartialAggMode::kNone) {
        return true;
      }
      if (!rd::OneOf(a.GetType(), AT::kSum, AT::kAvg, AT::kMin, AT::kMax,
                     AT::kCount, AT::kAnyValue, AT::kBitAnd, AT::kBitOr,
                     AT::kBitXor, AT::kLogicalAnd, AT::kLogicalOr,
                     AT::kCountIf)) {
        return true;
      }
      const bool star_child =
          a.Child() && rd::IsCol(a.Child()) && rd::ColOf(a.Child()).name == "*";
      if ((!a.Child() || star_child) &&
          (a.GetType() != AT::kCount || a.Distinct() ||
           (star_child && !rd::ColOf(a.Child()).schema.empty()))) {
        return true;
      }
      if (!star_child && a.GetType() != AT::kCount &&
          a.GetType() != AT::kAnyValue) {
        const auto at = CteExprArgType(m, a.Child(), 0, scope);
        if (!at || at->type == VT::kNull) {
          return true;
        }
        switch (a.GetType()) {
          case AT::kSum:
            if (!ProvenSumNoOverflow(m, a, proof)) {
              return true;
            }
            break;
          case AT::kAvg:
            if (!(at->type == VT::kDouble ||
                  (at->type == VT::kInt64 && !at->is_bool))) {
              return true;
            }
            break;
          case AT::kMin:
          case AT::kMax:
            if (at->is_container) {
              return true;
            }
            break;
          case AT::kBitAnd:
          case AT::kBitOr:
          case AT::kBitXor:
            if (at->type != VT::kInt64) {
              return true;
            }
            break;
          default:
            if (at->type != VT::kInt64 || !at->is_bool) {
              return true;
            }
            break;
        }
      }
      return (a.Child() && hard(a.Child())) ||
             (a.WhereFilter() && hard(a.WhereFilter()));
    }
    case TT::kCaseExp: {
      // WHEN conditions must be BOOL, and the THEN/ELSE values must share one
      // type so no branch needs a (possibly raising) result coercion.
      const auto& c = e->AsCaseExpression();
      if (!CteExprArgType(m, e, 0, scope).has_value()) {
        return true;
      }
      for (const auto& [cond, val] : c.when_clauses_) {
        if (!CteBoolOperand(m, cond, scope) || hard(cond) || hard(val)) {
          return true;
        }
      }
      return hard(c.else_clause_);
    }
    case TT::kInExp: {
      // Every list item is compared with the probe value.
      const auto& in = e->AsInExpression();
      const auto ct = CteExprArgType(m, in.child_, 0, scope);
      if (!ct || !rg::all_of(in.list_, [&](const Expr& item) {
            const auto it = CteExprArgType(m, item, 0, scope);
            return it.has_value() && CteArgsComparable(*ct, *it);
          })) {
        return true;
      }
      return rg::any_of(ExpressionChildren(e), hard);
    }
    default:
      return true;
  }
}

// True when `x` reads a column (or a subquery or lambda that might) outside an
// aggregate; on an aggregation that is the node's own output, whose aliases
// may shadow input columns.
bool ReadsOutsideAggregate(const Expr& x) {  // NOLINT(misc-no-recursion)
  if (!x || x->Type() == TT::kAggregateExp) {
    return false;
  }
  return rd::OneOf(x->Type(), TT::kColumnValue, TT::kQueryExp,
                   TT::kLambdaExp) ||
         rg::any_of(ExpressionChildren(x), ReadsOutsideAggregate);
}

// Scope typing the columns of an aggregation's HAVING predicate: the node's
// own output when the predicate reads only output columns, its input when it
// reads only aggregate arguments; a mix of both stays untyped.
const LogicalNode* HavingScope(const LogicalNode& agg, const Expr& pred) {
  if (!ReadsOutsideAggregate(pred)) {
    return agg.kids.size() == 1 && agg.kids[0] ? agg.kids[0].get() : nullptr;
  }
  return rd::ContainsAggregate(pred) ? nullptr : &agg;
}

bool CteSubtreeHasHardThrow(  // NOLINT(misc-no-recursion)
    const Memo& m, const LogicalNode& n, size_t depth = 0,
    const SnapshotBoundsFn* bounds = nullptr, bool* used = nullptr) {
  if (depth > 64 || n.sample_barrier || n.expr.derived_plan != nullptr ||
      n.expr.relational_statement != nullptr ||
      rd::OneOf(n.expr.operation, LO::kDerivedPlan, LO::kVectorSearch,
                LO::kCteAnchor, LO::kCteProducer, LO::kCteConsumer,
                LO::kRecursiveCte, LO::kSample, LO::kApply, LO::kWindow,
                LO::kUnnest, LO::kSort, LO::kTopN, LO::kLimit)) {
    return true;
  }
  // Rows the node's expressions read: a scan filters its own rows, a join's ON
  // predicate sees both inputs, every other operator reads its only child.
  const LogicalNode* input = nullptr;
  if (bounds != nullptr) {
    if (rd::OneOf(n.expr.operation, LO::kScan, LO::kJoin, LO::kOuterJoin,
                  LO::kCrossJoin, LO::kSemiJoin, LO::kAntiJoin)) {
      input = &n;
    } else if (n.kids.size() == 1 && n.kids[0]) {
      input = n.kids[0].get();
    }
  }
  const OverflowProof proof{.bounds = bounds, .input = input, .used = used};
  const OverflowProof* pp = input != nullptr ? &proof : nullptr;
  // The node whose output names the expressions read, so output columns such
  // as a projection alias or an aggregate's `__gw_agg_N` get a type; scans
  // and joins read base columns.
  const LogicalNode* scope =
      !rd::OneOf(n.expr.operation, LO::kScan, LO::kJoin, LO::kOuterJoin,
                 LO::kCrossJoin, LO::kSemiJoin, LO::kAntiJoin) &&
              n.kids.size() == 1 && n.kids[0]
          ? n.kids[0].get()
          : nullptr;
  const auto hard = [&](const Expr& x) {
    return CteExprHasHardThrow(m, x, 0, pp, scope);
  };
  // An aggregation's HAVING predicate reads the node's own output, where an
  // output alias may shadow a base column of `input`, so a column read outside
  // an aggregate takes the strict gate rather than `input`'s column bounds.
  // Aggregate arguments always read `input` rows (HAVING SUM(amt) > 0 keeps
  // the snapshot proof).
  const bool having =
      n.expr.operation == LO::kAggregation && rd::HasPred(n.expr);
  const bool pred_reads_output =
      having && ReadsOutsideAggregate(*n.expr.predicate);
  const LogicalNode* pred_scope =
      having ? HavingScope(n, *n.expr.predicate) : scope;
  if (hard(n.scan_filter) ||
      (rd::HasPred(n.expr) &&
       CteExprHasHardThrow(m, *n.expr.predicate, 0,
                           pred_reads_output ? nullptr : pp, pred_scope)) ||
      (n.expr.demand_guard && *n.expr.demand_guard &&
       hard(*n.expr.demand_guard))) {
    return true;
  }
  for (const NE& t : n.expr.target_list) {
    if (hard(t.expression)) {
      return true;
    }
  }
  for (const Expr& g : n.expr.grouping_sets) {
    if (hard(g)) {
      return true;
    }
  }
  for (const Expr& pb : n.expr.partition_by) {
    if (hard(pb)) {
      return true;
    }
  }
  return rg::any_of(n.kids, [&](const NodePtr& k) {
    return !k || CteSubtreeHasHardThrow(m, *k, depth + 1, bounds, used);
  });
}

// The strict gate, retried with the snapshot overflow proof only where it
// rejects; a subtree admitted solely by that proof reports the reliance.
bool CteSubtreeHasHardThrowOnSnapshot(const Memo& m, const LogicalNode& n,
                                      const RboRoundState& state) {
  if (!CteSubtreeHasHardThrow(m, n)) {
    return false;
  }
  if (!state.snapshot_bounds) {
    return true;
  }
  bool used = false;
  if (CteSubtreeHasHardThrow(m, n, 0, &state.snapshot_bounds, &used) || !used) {
    return true;
  }
  if (state.note_snapshot_proof) {
    state.note_snapshot_proof();
  }
  return false;
}

// Splits `pred` into conjuncts that refer solely to grouping keys of an
// immediate `kProjection -> kAggregation` or bare `kAggregation` `prod_body`
// (even when the projection carries synthetic aggregate aliases like
// `__gw_agg_6` absent from Memo base schemas). When `rewrite_to_agg_input` is
// true, `push_out` receives expressions rewritten to the aggregation's input;
// otherwise it receives the original producer-level conjuncts.
bool SplitProjAggGroupKeyConjuncts(const Memo& m, const Expr& pred,
                                   const LogicalNode& prod_body,
                                   bool rewrite_to_agg_input,
                                   std::vector<Expr>* push_out,
                                   std::vector<Expr>* keep_out) {
  const LogicalNode* sp = nullptr;
  const LogicalNode* sa = nullptr;
  if (prod_body.expr.operation == LO::kProjection &&
      prod_body.kids.size() == 1 && prod_body.kids[0] &&
      !prod_body.sample_barrier &&
      prod_body.kids[0]->expr.operation == LO::kAggregation) {
    sp = &prod_body;
    sa = prod_body.kids[0].get();
  } else if (prod_body.expr.operation == LO::kAggregation) {
    sa = &prod_body;
  }
  if (sa == nullptr || sa->kids.size() != 1 || !sa->kids[0] ||
      sa->expr.grouping_sets.empty() || sa->sample_barrier) {
    return false;
  }
  if (sp != nullptr && (sp->expr.target_list.empty() ||
                        rg::any_of(sp->expr.target_list, [&](const NE& t) {
                          return t.expression &&
                                 CteExprHasHardThrow(m, t.expression, 0,
                                                     nullptr, sa);
                        }))) {
    return false;
  }
  if (rd::HasPred(sa->expr) &&
      CteExprHasHardThrow(m, *sa->expr.predicate, 0, nullptr,
                          HavingScope(*sa, *sa->expr.predicate))) {
    return false;
  }
  for (const Expr& sc : SplitConjuncts(pred)) {
    if (!sc) {
      continue;
    }
    Expr cur = sc;
    if (sp != nullptr) {
      auto rw_p = rd::RewriteThroughOutputs(cur, sp->expr.target_list);
      if (!rw_p || !*rw_p) {
        if (keep_out != nullptr) {
          keep_out->push_back(sc);
        }
        continue;
      }
      cur = *rw_p;
    }
    const auto map_agg_col = [&](const Col& tc) -> OptExpr {
      size_t alias_hits = 0;
      const NE* hit = nullptr;
      for (const NE& t : sa->expr.target_list) {
        const Str out_name =
            !t.name.empty()
                ? t.name
                : (rd::IsCol(t.expression) ? rd::ColOf(t.expression).name
                                           : Str{});
        if (out_name.empty() || !IdentifierEquals(out_name, tc.name)) {
          continue;
        }
        if (!tc.schema.empty() && t.name.empty() && rd::IsCol(t.expression) &&
            !rd::ColOf(t.expression).schema.empty() &&
            !IdentifierEquals(rd::ColOf(t.expression).schema, tc.schema)) {
          continue;
        }
        ++alias_hits;
        hit = &t;
      }
      if (alias_hits > 1) {
        return std::nullopt;
      }
      Col resolved = tc;
      if (alias_hits == 1) {
        if (!hit->expression || !rd::IsCol(hit->expression)) {
          return std::nullopt;
        }
        resolved = rd::ColOf(hit->expression);
        if (!tc.schema.empty() && !resolved.schema.empty() &&
            !IdentifierEquals(resolved.schema, tc.schema)) {
          return std::nullopt;
        }
      }
      size_t g_hits = 0;
      Col g_match;
      for (const Expr& g : sa->expr.grouping_sets) {
        if (!rd::IsCol(g)) {
          continue;
        }
        const Col& gc = rd::ColOf(g);
        if (IdentifierEquals(gc.name, resolved.name) &&
            (gc.schema.empty() || resolved.schema.empty() ||
             IdentifierEquals(gc.schema, resolved.schema))) {
          ++g_hits;
          g_match = !gc.schema.empty() ? gc : resolved;
        }
      }
      if (g_hits != 1) {
        return std::nullopt;
      }
      return ColumnValueExp(g_match);
    };
    const OptExpr rw_a = RewriteColumnsWithMap(cur, map_agg_col);
    if (rw_a && *rw_a && !(*rw_a)->TouchedColumns().empty() &&
        !rd::ContainsAggregate(*rw_a) &&
        !ExprHasNonBinaryCollation(m, sa->relations, *rw_a) &&
        SafeMemoExpression(m, *rw_a)) {
      push_out->push_back(rewrite_to_agg_input ? *rw_a : sc);
    } else if (keep_out != nullptr) {
      keep_out->push_back(sc);
    }
  }
  return true;
}

void PushGroupKeyConjunctsThroughProjAgg(const Memo& m, NodePtr& node,
                                         bool branch_local,
                                         const char* tag_hint) {
  if (!node || node->expr.operation != LO::kSelection ||
      node->kids.size() != 1 || !node->kids[0] || !rd::HasPred(node->expr)) {
    return;
  }
  std::vector<Expr> push_down;
  std::vector<Expr> keep_up;
  if (!SplitProjAggGroupKeyConjuncts(m, *node->expr.predicate, *node->kids[0],
                                     /*rewrite_to_agg_input=*/true, &push_down,
                                     &keep_up) ||
      push_down.empty()) {
    return;
  }
  LogicalNode& sa = (node->kids[0]->expr.operation == LO::kProjection)
                        ? *node->kids[0]->kids[0]
                        : *node->kids[0];
  sa.kids[0] = MakeSelNode(std::move(sa.kids[0]), CombineConjuncts(push_down),
                           tag_hint, branch_local);
  sa.is_base_group = false;
  if (keep_up.empty()) {
    node = std::move(node->kids[0]);
  } else {
    node->expr.predicate = CombineConjuncts(keep_up);
    node->is_base_group = false;
  }
}

// Returns false when sharing a `kProjection(kAggregation)` UNION ALL branch
// across `consumer_residuals.size() >= 2` consumers whose group-key predicates
// are all pairwise disjoint costs more in spool materialization, re-filtering,
// and enlarged hash-table/spill working set than the `(K - 1)` base scans it
// saves. When unpinned group keys lack measured NDV, returns true so sharing
// remains available to Cascades' per-site `cte_inline_consumer` choice.
bool ShouldShareDisjointAggBranch(const Memo& m, const LogicalNode& br,
                                  const StrVec& names,
                                  const Schema& orig_cte_schema,
                                  bool orig_schema_matches,
                                  const std::vector<Expr>& consumer_residuals,
                                  const StrSet& keep_out) {
  if (consumer_residuals.size() < 2 || br.expr.operation != LO::kProjection ||
      br.kids.size() != 1 || !br.kids[0] ||
      br.kids[0]->expr.operation != LO::kAggregation ||
      br.kids[0]->kids.size() != 1 || !br.kids[0]->kids[0] ||
      br.kids[0]->expr.grouping_sets.empty() || br.sample_barrier ||
      br.kids[0]->sample_barrier) {
    return true;
  }
  const LogicalNode& agg = *br.kids[0];
  struct ScanInfo {
    Str alias;
    Str phys;
    double rows{0.0};
  };
  std::vector<ScanInfo> scans;
  std::unordered_map<Str, size_t> scan_idx;
  double scan_rows = 0.0;
  double max_scan_rows = 0.0;
  const auto collect_scans = [&](auto&& self,  // NOLINT(misc-no-recursion)
                                 const LogicalNode& n) -> void {
    if (n.expr.operation == LO::kScan && n.relations.size() == 1) {
      const Str& alias = n.relations[0];
      const Str low = AsciiToLower(alias);
      if (!scan_idx.contains(low)) {
        const double raw = m.UnfilteredRelationRows(alias);
        const double rows = (std::isfinite(raw) && raw > 0.0) ? raw : 0.0;
        scan_idx.emplace(low, scans.size());
        scans.push_back(
            ScanInfo{.alias = alias, .phys = n.expr.table, .rows = rows});
        scan_rows += rows;
        max_scan_rows = std::max(max_scan_rows, rows);
      }
      return;
    }
    for (const NodePtr& k : n.kids) {
      if (k) {
        self(self, *k);
      }
    }
  };
  collect_scans(collect_scans, *agg.kids[0]);
  if (!(scan_rows > 0.0) || !(max_scan_rows > 0.0)) {
    return true;
  }
  struct ResolvedCol {
    Str alias;
    const Column* meta{nullptr};
  };
  const auto resolve_col = [&](const Col& c) -> ResolvedCol {
    if (c.name.empty()) {
      return {};
    }
    if (!c.schema.empty()) {
      if (const Column* meta = rd::LookupMemoCol(m, c)) {
        const auto it = scan_idx.find(AsciiToLower(c.schema));
        return ResolvedCol{
            .alias = it != scan_idx.end() ? scans[it->second].alias : c.schema,
            .meta = meta};
      }
      return {};
    }
    ResolvedCol hit;
    for (const ScanInfo& si : scans) {
      if (const Column* meta = rd::LookupMemoCol(m, Col(si.alias, c.name))) {
        if (hit.meta != nullptr) {
          return {};
        }
        hit = ResolvedCol{.alias = si.alias, .meta = meta};
      }
    }
    return hit;
  };
  const auto meta_of = [&](const Col& c) -> const Column* {
    return resolve_col(c).meta;
  };
  struct ColSarg {
    SargDomain domain;
    SargSet set;
    bool ok{true};
  };
  using SargMap = std::unordered_map<Str, ColSarg>;
  std::vector<SargMap> cons_sargs(consumer_residuals.size());
  for (size_t i = 0; i < consumer_residuals.size(); ++i) {
    if (!consumer_residuals[i]) {
      return true;
    }
    std::vector<Expr> gk;
    if (!SplitProjAggGroupKeyConjuncts(m, consumer_residuals[i], br,
                                       /*rewrite_to_agg_input=*/true, &gk,
                                       nullptr) ||
        gk.empty()) {
      return true;
    }
    for (const Expr& gc : gk) {
      auto at = ParseColumnSargPredicate(gc, meta_of);
      if (!at) {
        continue;
      }
      const ResolvedCol rc = resolve_col(at->column);
      const Col canon =
          rc.meta != nullptr ? Col(rc.alias, rc.meta->Name().name) : at->column;
      const Str key = PulledColKey(canon);
      SargSet pred_set = std::move(at->set);
      if (const auto it = cons_sargs[i].find(key); it == cons_sargs[i].end()) {
        cons_sargs[i].emplace(
            key, ColSarg{.domain = at->domain, .set = std::move(pred_set)});
      } else if (it->second.domain != at->domain) {
        it->second.ok = false;
      } else {
        it->second.set = SargSet::Intersect(it->second.set, pred_set);
      }
    }
    if (cons_sargs[i].empty()) {
      return true;
    }
  }
  StrSet disjoint_witness_cols;
  for (size_t i = 0; i < cons_sargs.size(); ++i) {
    for (size_t j = i + 1; j < cons_sargs.size(); ++j) {
      bool pair_disjoint = false;
      for (const auto& [ck, si] : cons_sargs[i]) {
        if (!si.ok) {
          continue;
        }
        const auto it = cons_sargs[j].find(ck);
        if (it == cons_sargs[j].end() || !it->second.ok ||
            it->second.domain != si.domain) {
          continue;
        }
        if (SargSet::Intersect(si.set, it->second.set).IsEmpty()) {
          pair_disjoint = true;
          disjoint_witness_cols.insert(ck);
        }
      }
      if (!pair_disjoint) {
        return true;
      }
    }
  }
  // Only drop a disjoint-witness column from unpinned NDV when every consumer
  // constrains that column (so an unconstrained consumer is not masked).
  StrSet all_constrained_disjoint;
  for (const Str& ck : disjoint_witness_cols) {
    const bool in_all = rg::all_of(cons_sargs, [&](const SargMap& sm) {
      const auto it = sm.find(ck);
      return it != sm.end() && it->second.ok;
    });
    if (in_all) {
      all_constrained_disjoint.insert(ck);
    }
  }
  const auto max_finite_points = [&](const Str& ck) -> std::optional<double> {
    size_t max_pts = 0;
    for (const SargMap& sm : cons_sargs) {
      const auto it = sm.find(ck);
      if (it == sm.end() || !it->second.ok) {
        return std::nullopt;
      }
      const auto pts = it->second.set.TryExtractPoints(64);
      if (!pts) {
        return std::nullopt;
      }
      max_pts = std::max(max_pts, std::max<size_t>(1, pts->size()));
    }
    return static_cast<double>(max_pts);
  };
  bool has_unpinned_key = false;
  std::unordered_map<Str, double> rel_max_ndv;
  for (const Expr& g : agg.expr.grouping_sets) {
    if (!rd::IsCol(g)) {
      has_unpinned_key = true;
      continue;
    }
    const ResolvedCol rc = resolve_col(rd::ColOf(g));
    const Col canon =
        rc.meta != nullptr ? Col(rc.alias, rc.meta->Name().name) : rd::ColOf(g);
    const Str ck = PulledColKey(canon);
    if (all_constrained_disjoint.contains(ck)) {
      continue;
    }
    has_unpinned_key = true;
    std::optional<double> ndv;
    if (!canon.schema.empty()) {
      ndv = m.TryColumnNdv(canon.schema, canon.name);
      if (!ndv) {
        if (const auto sit = scan_idx.find(AsciiToLower(canon.schema));
            sit != scan_idx.end() && !scans[sit->second].phys.empty() &&
            !IdentifierEquals(scans[sit->second].phys, canon.schema)) {
          ndv = m.TryColumnNdv(scans[sit->second].phys, canon.name);
        }
      }
    }
    if (const auto pts = max_finite_points(ck)) {
      ndv = ndv ? std::min(*ndv, *pts) : *pts;
    }
    if (!ndv || !std::isfinite(*ndv) || !(*ndv >= 1.0)) {
      continue;
    }
    double bounded = *ndv;
    const Str rel_key = AsciiToLower(canon.schema);
    if (const auto sit = scan_idx.find(rel_key);
        sit != scan_idx.end() && scans[sit->second].rows > 0.0) {
      bounded = std::min(bounded, scans[sit->second].rows);
    }
    auto [it, ins] = rel_max_ndv.emplace(rel_key, bounded);
    if (!ins) {
      it->second = std::max(it->second, bounded);
    }
  }
  const double kb = static_cast<double>(consumer_residuals.size());
  double unpinned_groups = 1.0;
  if (has_unpinned_key) {
    if (rel_max_ndv.empty()) {
      return true;
    }
    for (const auto& [rel_key, ndv] : rel_max_ndv) {
      unpinned_groups = std::min(max_scan_rows, unpinned_groups * ndv);
    }
  }
  const double shared_groups = std::min(max_scan_rows, kb * unpinned_groups);
  size_t shared_row_bytes = 16;
  const Schema* row_sc =
      br.expr.output_schema.ColumnCount() == names.size()
          ? &br.expr.output_schema
          : (orig_schema_matches ? &orig_cte_schema : nullptr);
  for (size_t j = 0; j < names.size(); ++j) {
    if (!keep_out.empty() && !keep_out.contains(AsciiToLower(names[j]))) {
      continue;
    }
    shared_row_bytes +=
        row_sc != nullptr
            ? plan_detail::EstimateColumnBytes(row_sc->GetColumn(j))
            : size_t{8};
  }
  const auto& w = cost_model::kDefaultWeights;
  const double saved_scan = (kb - 1.0) * scan_rows * w.tlcs_column_decode;
  const double width_scale =
      std::max(1.0, static_cast<double>(shared_row_bytes) / 32.0);
  const double spool_cost =
      ((1.0 + kb) * shared_groups * w.seq_row_scan * width_scale) +
      (kb * shared_groups * w.expr_eval_unit);
  const double ht_growth_cost =
      shared_groups * w.hash_build_row * std::log2(kb) * width_scale;
  const size_t budget_bytes =
      cascades::DefaultPlannerOperatorMemoryBudgetBytes(1);
  const double shared_bytes =
      shared_groups * static_cast<double>(shared_row_bytes);
  const double spill_cost =
      (budget_bytes > 0 && std::isfinite(shared_bytes) &&
       shared_bytes > static_cast<double>(budget_bytes))
          ? (1.0 + kb) * (shared_bytes - static_cast<double>(budget_bytes)) *
                w.spill_byte_factor
          : 0.0;
  const double extra_cost = spool_cost + ht_growth_cost + spill_cost;
  return std::isfinite(extra_cost) && saved_scan > extra_cost;
}

size_t OptimizeCteAnchorNode(const Memo& m,
                             const std::vector<AntiAncestor>& ancestors,
                             NodePtr& node, RboRoundState& state,
                             plan_ir::CteRegistry* cte_registry = nullptr) {
  if (!node || node->expr.operation != LO::kCteAnchor ||
      node->kids.size() != 2 || !node->kids[0] || !node->kids[1] ||
      node->kids[0]->expr.operation != LO::kCteProducer ||
      node->kids[0]->kids.size() != 1 || !node->kids[0]->kids[0]) {
    return 0;
  }
  const plan_ir::CteId cid = node->expr.cte_id;
  bool is_recursive = false;
  bool is_volatile = false;
  bool has_sample = false;
  bool may_throw = false;
  bool meta_may_throw = false;
  if (const auto* meta = m.Ctes().Find(cid)) {
    is_recursive = meta->is_recursive;
    is_volatile = meta->is_volatile;
    has_sample = meta->has_sample;
    meta_may_throw = meta->may_throw_must_preserve;
    may_throw = meta_may_throw;
  }
  InspectCteSubtreeBarriers(m, *node->kids[0]->kids[0], &is_recursive,
                            &is_volatile, &has_sample, &may_throw);

  std::vector<NodePtr*> consumers;
  CollectCteConsumerSlots(node->kids[1], cid, &consumers);

  // 1. Dead CTE pruning (0 references). Pure/non-DML SQL CTEs are lazy in
  // GoogleSQL and ImplCteAnchor also drops 0-use producers, so Stage 1b and
  // lowering agree unconditionally when ref_count == 0.
  if (consumers.empty()) {
    const bool bl = node->branch_local;
    const bool sb = node->sample_barrier;
    node = std::move(node->kids[1]);
    PropagateFlags(*node, bl, sb);
    return 1;
  }

  // 2. Mandatory single-use inlining (ref_count == 1).
  if (consumers.size() == 1 && !is_recursive && !is_volatile && !has_sample &&
      !meta_may_throw) {
    NodePtr* cslot = consumers[0];
    NodePtr& cons = *cslot;
    NodePtr prod_body = std::move(node->kids[0]->kids[0]);
    const Expr cfilter = std::move(cons->scan_filter);
    cons->scan_filter.reset();
    cons->is_base_group = false;
    if (TryUnwrapSingleRefCteConsumer(m, ancestors, node, cslot, prod_body,
                                      cfilter)) {
      return 1;
    }
    bool keep_outer_sel = false;
    if (cfilter) {
      const Str alias =
          cons->relations.size() == 1 ? cons->relations[0] : cons->expr.table;
      if (const Expr tr =
              TranslateConsumerExprToProducer(m, cfilter, alias, *prod_body)) {
        prod_body = MakeSelNode(std::move(prod_body), tr,
                                "cte-1ref-filter:", cons->branch_local);
      } else {
        keep_outer_sel = true;
      }
    }
    cons->kids.push_back(std::move(prod_body));
    if (keep_outer_sel) {
      const bool cbl = cons->branch_local;
      cons =
          MakeSelNode(std::move(cons), cfilter, "cte-1ref-outer-filter:", cbl);
    }
    const bool bl = node->branch_local;
    const bool sb = node->sample_barrier;
    node = std::move(node->kids[1]);
    PropagateFlags(*node, bl, sb);
    return 1;
  }

  size_t rw = 0;

  // 2.5. Multi-ref kUnionAll CTE branch specialization: if every consumer's
  // translated scan_filter eliminates all but <= 1 branch of a pure kUnionAll
  // producer via constant folding, inline each surviving branch with fresh
  // disjoint aliases, push its residual filter, and prune unused outputs and
  // PK-functionally-determined unused GROUP BY keys.
  constexpr size_t kMaxDisjConsumers = 16;
  if (consumers.size() >= 2 && consumers.size() <= kMaxDisjConsumers &&
      !is_recursive && !is_volatile && !has_sample &&
      node->kids[0]->kids[0]->expr.operation == LO::kUnionAll &&
      node->kids[0]->kids[0]->kids.size() >= 2 &&
      node->kids[0]->kids[0]->kids.size() <= kMaxDisjConsumers) {
    const LogicalNode& prod_body = *node->kids[0]->kids[0];
    const auto safe_to_clone = [](auto&& self, const LogicalNode& n,
                                  size_t depth) -> bool {
      if (depth > 64 || n.sample_barrier) {
        return false;
      }
      if (rd::OneOf(n.expr.operation, LO::kDerivedPlan, LO::kVectorSearch,
                    LO::kCteAnchor, LO::kCteProducer, LO::kCteConsumer,
                    LO::kRecursiveCte, LO::kSample, LO::kApply)) {
        return false;
      }
      return rg::all_of(n.kids, [&](const NodePtr& k) {
        return k && self(self, *k, depth + 1);
      });
    };
    const auto collect_rels = [](auto&& self, const LogicalNode& n,
                                 StrSet* out) -> void {
      for (const Str& r : n.relations) {
        out->insert(r);
      }
      for (const NodePtr& k : n.kids) {
        if (k) {
          self(self, *k, out);
        }
      }
    };
    const auto is_bool_const = [](const Expr& e, bool want) -> bool {
      return e && e->Type() == TT::kConstantValue &&
             !ContainsParameterSlot(e) &&
             !e->AsConstantValue().GetValue().IsNull() &&
             e->AsConstantValue().GetValue().Truthy() == want;
    };
    const auto is_false_or_null_const = [](const Expr& e) -> bool {
      return e && e->Type() == TT::kConstantValue &&
             !ContainsParameterSlot(e) &&
             (e->AsConstantValue().GetValue().IsNull() ||
              !e->AsConstantValue().GetValue().Truthy());
    };
    const auto collect_inner_pk_rels = [&](auto&& self, const LogicalNode& n,
                                           std::unordered_map<Str, Str>* out) {
      const LO op = n.expr.operation;
      if (n.sample_barrier) {
        return;
      }
      if (op == LO::kScan && n.relations.size() == 1) {
        const Str& alias = n.relations[0];
        const Str& key = n.expr.table.empty() ? alias : n.expr.table;
        if (const Schema* sc = FindSchemaByKeyOrName(m, key)) {
          std::optional<Str> pk_name;
          for (size_t i = 0; i < sc->ColumnCount(); ++i) {
            const Column& col = sc->GetColumn(i);
            if (col.GetConstraint().ctype == Constraint::kPrimaryKey &&
                IsReflexiveScalarEqColumn(&col) && col.GetCollation() == 0) {
              if (pk_name.has_value()) {
                pk_name.reset();
                break;
              }
              pk_name = col.Name().name;
            }
          }
          if (pk_name.has_value()) {
            out->emplace(AsciiToLower(alias), AsciiToLower(*pk_name));
          }
        }
        return;
      }
      if (op == LO::kSelection || op == LO::kCrossJoin ||
          (op == LO::kJoin && n.expr.join_type == 0)) {
        for (const NodePtr& k : n.kids) {
          if (k) {
            self(self, *k, out);
          }
        }
      }
    };
    const auto names =
        NodeUnionOutputNames(m, prod_body, /*allow_schema_name_fallback=*/true);
    std::vector<std::optional<TVec>> branch_outs;
    bool branches_ok = names.has_value() && !names->empty();
    if (branches_ok) {
      branch_outs.reserve(prod_body.kids.size());
      for (const NodePtr& br : prod_body.kids) {
        if (!br || !safe_to_clone(safe_to_clone, *br, 0) ||
            (meta_may_throw &&
             CteSubtreeHasHardThrowOnSnapshot(m, *br, state))) {
          branches_ok = false;
          break;
        }
        auto bo =
            NodeOutputColumns(m, *br, /*allow_schema_name_fallback=*/true);
        if (!bo || bo->size() != names->size()) {
          branches_ok = false;
          break;
        }
        branch_outs.push_back(std::move(bo));
      }
    }
    struct SpecDecision {
      int surviving_branch{-1};  // -1 = empty (0 branches survive)
      Expr residual_pred{};
      Expr consumer_residual{};
      Expr orig_filter{};
      Str alias{};
      bool aligned{false};
    };
    std::vector<SpecDecision> decisions;
    bool all_specialized = branches_ok;
    if (all_specialized) {
      decisions.reserve(consumers.size());
      ExpressionRewriter rw_fold(ExpressionRuleSet::Default());
      for (NodePtr* cslot : consumers) {
        const LogicalNode& cons = **cslot;
        if (!cons.kids.empty() || !cons.scan_filter || cons.sample_barrier ||
            cons.relations.size() != 1 ||
            ExpressionContainsQuery(cons.scan_filter) ||
            ContainsParameterSlot(cons.scan_filter)) {
          all_specialized = false;
          break;
        }
        const Expr cfilter = FoldPureConstCmpOperands(cons.scan_filter);
        const std::vector<Expr> orig_conjs = SplitConjuncts(cfilter);
        const Expr tr = TranslateConsumerExprToProducer(
            m, cfilter, cons.relations[0], prod_body);
        if (!tr || ExpressionContainsQuery(tr) || ContainsParameterSlot(tr)) {
          all_specialized = false;
          break;
        }
        int surv = -1;
        Expr surv_pred;
        Expr surv_orig_pred;
        bool surv_aligned = false;
        bool multi = false;
        for (size_t bi = 0; bi < prod_body.kids.size(); ++bi) {
          const LogicalNode& br = *prod_body.kids[bi];
          auto rm = rd::RemapUnionExprToBranch(tr, *names, *branch_outs[bi],
                                               /*unwrap_proj=*/false);
          if (!rm || !*rm) {
            all_specialized = false;
            break;
          }
          const std::vector<Expr> rm_conjs = SplitConjuncts(*rm);
          const bool aligned = (rm_conjs.size() == orig_conjs.size());
          bool eliminated = false;
          std::vector<Expr> kept_conjs;
          std::vector<Expr> kept_orig_conjs;
          for (size_t k = 0; k < rm_conjs.size(); ++k) {
            const Expr& raw_c = rm_conjs[k];
            if (!raw_c) {
              continue;
            }
            const auto keep_one = [&]() {
              kept_conjs.push_back(raw_c);
              if (aligned && orig_conjs[k]) {
                kept_orig_conjs.push_back(orig_conjs[k]);
              }
            };
            Expr eval_c = raw_c;
            if (br.expr.operation == LO::kProjection &&
                !br.expr.target_list.empty()) {
              if (auto rw_c =
                      rd::RewriteThroughOutputs(raw_c, br.expr.target_list);
                  rw_c && *rw_c) {
                eval_c = *rw_c;
              } else {
                keep_one();
                continue;
              }
            }
            eval_c = FoldPureConstCmpOperands(eval_c);
            if (!SafeMemoExpression(m, eval_c)) {
              keep_one();
              continue;
            }
            if (auto simp =
                    rw_fold.TryRewrite(eval_c, RewriteContext::kPredicate);
                simp.HasValue() && simp.Value() != nullptr) {
              eval_c = simp.MoveValue();
            }
            if (is_false_or_null_const(eval_c)) {
              eliminated = true;
              break;
            }
            if (!is_bool_const(eval_c, true)) {
              keep_one();
            }
          }
          if (eliminated) {
            continue;
          }
          if (surv != -1) {
            multi = true;
            break;
          }
          surv = static_cast<int>(bi);
          surv_aligned = aligned;
          if (!kept_conjs.empty()) {
            surv_pred = CombineConjuncts(kept_conjs);
          }
          if (aligned) {
            if (!kept_orig_conjs.empty()) {
              surv_orig_pred = CombineConjuncts(kept_orig_conjs);
            }
          } else {
            surv_orig_pred = cons.scan_filter;
          }
        }
        if (!all_specialized || multi) {
          all_specialized = false;
          break;
        }
        decisions.push_back(
            SpecDecision{.surviving_branch = surv,
                         .residual_pred = std::move(surv_pred),
                         .consumer_residual = std::move(surv_orig_pred),
                         .orig_filter = cons.scan_filter,
                         .alias = cons.relations[0],
                         .aligned = surv_aligned});
      }
    }
    if (all_specialized && meta_may_throw) {
      std::vector<uint8_t> covered(prod_body.kids.size(), 0);
      for (const SpecDecision& dec : decisions) {
        if (dec.surviving_branch >= 0) {
          covered[static_cast<size_t>(dec.surviving_branch)] = 1;
        }
      }
      if (rg::any_of(covered, [](uint8_t v) { return v == 0; })) {
        all_specialized = false;
      }
    }
    if (all_specialized) {
      // Clear scan_filter before collecting each consumer's externally used
      // columns so pushed discriminator/year filters don't keep dead columns
      // alive.
      for (NodePtr* cslot : consumers) {
        (*cslot)->scan_filter.reset();
      }
      std::vector<StrSet> per_consumer_used(consumers.size());
      bool used_ok = true;
      for (size_t ci = 0; ci < consumers.size(); ++ci) {
        if (decisions[ci].surviving_branch < 0) {
          const LogicalNode& cons = **consumers[ci];
          Schema cons_sc = cons.expr.output_schema;
          if (cons_sc.ColumnCount() == 0) {
            if (const auto* meta = m.Ctes().Find(cid);
                meta != nullptr && meta->output_schema.ColumnCount() > 0) {
              std::vector<Column> qcols;
              qcols.reserve(meta->output_schema.ColumnCount());
              for (size_t i = 0; i < meta->output_schema.ColumnCount(); ++i) {
                Column col = meta->output_schema.GetColumn(i);
                col.Name() = Col(decisions[ci].alias, col.Name().name);
                qcols.push_back(std::move(col));
              }
              cons_sc = Schema(decisions[ci].alias, std::move(qcols));
            }
          }
          if (cons_sc.ColumnCount() == 0) {
            used_ok = false;
            break;
          }
          continue;
        }
        StrSet one_alias{AsciiToLower(decisions[ci].alias)};
        if (!CollectCteReferencedColumns(*node->kids[1], cid, one_alias,
                                         /*exposed=*/true,
                                         &per_consumer_used[ci])) {
          used_ok = false;
          break;
        }
      }
      if (!used_ok) {
        // Restore scan_filters if any consumer's column set wasn't closed.
        for (size_t ci = 0; ci < consumers.size(); ++ci) {
          (*consumers[ci])->scan_filter = std::move(decisions[ci].orig_filter);
        }
      } else {
        // Snapshot original CTE metadata before any `cte_registry->Register`
        // call, which may reallocate `m.Ctes()`.
        Str orig_cte_name = node->expr.cte_name;
        Schema orig_cte_schema;
        if (const auto* meta = m.Ctes().Find(cid)) {
          if (orig_cte_name.empty()) {
            orig_cte_name = meta->name;
          }
          orig_cte_schema = meta->output_schema;
        }
        if (orig_cte_name.empty()) {
          orig_cte_name = "$cte_" + std::to_string(cid);
        }
        const auto prune_and_push_branch =
            [&](NodePtr& cloned, const Expr& push_pred, StrSet keep_out,
                bool branch_local, const Schema* seed_schema) -> bool {
          if (seed_schema != nullptr &&
              seed_schema->ColumnCount() == names->size() && cloned &&
              cloned->expr.operation == LO::kProjection &&
              cloned->expr.target_list.size() == names->size() &&
              cloned->expr.output_schema.ColumnCount() !=
                  cloned->expr.target_list.size()) {
            cloned->expr.output_schema = *seed_schema;
          }
          if (push_pred) {
            Expr rpred = FoldPureConstCmpOperands(push_pred);
            cloned = MakeSelNode(std::move(cloned), std::move(rpred),
                                 "cte-spec-filter:", branch_local);
          }
          PushGroupKeyConjunctsThroughProjAgg(m, cloned, branch_local,
                                              "cte-spec-gcol:");
          for (size_t round = 0; round < 4; ++round) {
            const size_t pushed = OuterJoinReduceRec(m, cloned) +
                                  NormalizeRightOuterJoinRec(cloned) +
                                  PushFilterThroughOpsRec(m, cloned) +
                                  PushFilterToScanRec(m, cloned);
            if (pushed == 0) {
              break;
            }
          }

          // Prune unused output columns of `cloned` and any PK-determined
          // unused GROUP BY columns on an immediate kProjection ->
          // kAggregation.
          bool prune_ok = true;
          NodePtr* pslot = &cloned;
          while (*pslot && (*pslot)->expr.operation == LO::kSelection &&
                 (*pslot)->kids.size() == 1) {
            if (rd::HasPred((*pslot)->expr)) {
              if (ExpressionContainsQuery(*(*pslot)->expr.predicate)) {
                prune_ok = false;
                break;
              }
              for (const Col& tc :
                   (*(*pslot)->expr.predicate)->TouchedColumns()) {
                keep_out.insert(AsciiToLower(tc.name));
              }
            }
            pslot = &(*pslot)->kids[0];
          }
          bool pruned = false;
          if (prune_ok && *pslot &&
              (*pslot)->expr.operation == LO::kProjection &&
              (*pslot)->expr.target_list.size() >= 2 &&
              !(*pslot)->sample_barrier) {
            LogicalNode& pnode = **pslot;
            TVec kept;
            std::vector<Column> kept_sc;
            const bool has_sc = pnode.expr.output_schema.ColumnCount() ==
                                pnode.expr.target_list.size();
            for (size_t i = 0; i < pnode.expr.target_list.size(); ++i) {
              const NE& t = pnode.expr.target_list[i];
              Str out_name =
                  !t.name.empty()
                      ? t.name
                      : (rd::IsCol(t.expression) ? rd::ColOf(t.expression).name
                                                 : Str{});
              const bool need = out_name.empty() ||
                                keep_out.contains(AsciiToLower(out_name)) ||
                                !t.expression ||
                                !SafeMemoExpression(m, t.expression);
              if (need) {
                kept.push_back(t);
                if (has_sc) {
                  kept_sc.push_back(pnode.expr.output_schema.GetColumn(i));
                }
              }
            }
            if (kept.empty()) {
              kept.push_back(pnode.expr.target_list.front());
              if (has_sc) {
                kept_sc.push_back(pnode.expr.output_schema.GetColumn(0));
              }
            }
            if (kept.size() < pnode.expr.target_list.size()) {
              pnode.expr.target_list = std::move(kept);
              if (has_sc) {
                pnode.expr.output_schema = Schema(
                    Str(pnode.expr.output_schema.Name()), std::move(kept_sc));
              }
              pnode.is_base_group = false;
              pruned = true;
            }
            // If immediately over kAggregation, drop unused non-PK GROUP BY
            // columns belonging to inner-joined relations whose single-column
            // binary-collated PRIMARY KEY stays in GROUP BY.
            if (pnode.kids.size() == 1 && pnode.kids[0] &&
                pnode.kids[0]->expr.operation == LO::kAggregation &&
                pnode.kids[0]->kids.size() == 1 && pnode.kids[0]->kids[0] &&
                !pnode.kids[0]->expr.grouping_sets.empty() &&
                !pnode.kids[0]->sample_barrier) {
              LogicalNode& agg = *pnode.kids[0];
              std::unordered_map<Str, Str> pk_rels;
              collect_inner_pk_rels(collect_inner_pk_rels, *agg.kids[0],
                                    &pk_rels);
              if (!pk_rels.empty()) {
                std::unordered_set<Str> gset_pk_rels;
                for (const Expr& g : agg.expr.grouping_sets) {
                  if (rd::IsCol(g)) {
                    const Col& gc = rd::ColOf(g);
                    const Str rlow = AsciiToLower(gc.schema);
                    if (const auto pit = pk_rels.find(rlow);
                        pit != pk_rels.end() &&
                        AsciiToLower(gc.name) == pit->second) {
                      gset_pk_rels.insert(rlow);
                    }
                  }
                }
                if (!gset_pk_rels.empty()) {
                  StrSet agg_needed;
                  bool agg_prune_ok = true;
                  const auto collect_needed = [&](const Expr& ex) {
                    if (!ex || !agg_prune_ok) {
                      return;
                    }
                    if (ExpressionContainsQuery(ex)) {
                      agg_prune_ok = false;
                      return;
                    }
                    for (const Col& tc : ex->TouchedColumns()) {
                      agg_needed.insert(AsciiToLower(tc.name));
                    }
                  };
                  for (const NE& pt : pnode.expr.target_list) {
                    collect_needed(pt.expression);
                  }
                  if (rd::HasPred(agg.expr)) {
                    collect_needed(*agg.expr.predicate);
                  }
                  for (const Expr& pb : agg.expr.partition_by) {
                    collect_needed(pb);
                  }
                  if (agg.expr.demand_guard && *agg.expr.demand_guard) {
                    collect_needed(*agg.expr.demand_guard);
                  }
                  const auto is_droppable_fd_col = [&](const Col& c) -> bool {
                    const Str rlow = AsciiToLower(c.schema);
                    if (!gset_pk_rels.contains(rlow)) {
                      return false;
                    }
                    const auto pit = pk_rels.find(rlow);
                    return pit != pk_rels.end() &&
                           AsciiToLower(c.name) != pit->second;
                  };
                  StrSet agg_expr_refs;
                  StrSet agg_bare_refs;
                  TVec next_tl;
                  std::vector<Column> next_sc;
                  const bool agg_has_sc =
                      agg.expr.output_schema.ColumnCount() ==
                      agg.expr.target_list.size();
                  bool agg_changed = false;
                  if (agg_prune_ok) {
                    for (size_t i = 0; i < agg.expr.target_list.size(); ++i) {
                      const NE& at = agg.expr.target_list[i];
                      if (at.expression &&
                          ExpressionContainsQuery(at.expression)) {
                        agg_prune_ok = false;
                        break;
                      }
                      const bool plain_fd =
                          at.expression && rd::IsCol(at.expression) &&
                          !rd::ContainsAggregate(at.expression) &&
                          is_droppable_fd_col(rd::ColOf(at.expression));
                      bool any_val_fd = false;
                      if (at.expression &&
                          at.expression->Type() == TT::kAggregateExp) {
                        const auto& ae = at.expression->AsAggregateExpression();
                        any_val_fd =
                            ae.GetType() == AT::kAnyValue && ae.Child() &&
                            rd::IsCol(ae.Child()) && !ae.HasWhereFilter() &&
                            !ae.HavingCondition() &&
                            ae.InnerOrderBy().empty() && !ae.SecondaryArg() &&
                            ae.TrailingArgs().empty() &&
                            ae.InnerGroupBy().empty() &&
                            is_droppable_fd_col(rd::ColOf(ae.Child()));
                      }
                      const Str aname =
                          !at.name.empty()
                              ? at.name
                              : (rd::IsCol(at.expression)
                                     ? rd::ColOf(at.expression).name
                                     : Str{});
                      if ((plain_fd || any_val_fd) && !aname.empty() &&
                          !agg_needed.contains(AsciiToLower(aname))) {
                        agg_changed = true;
                        continue;
                      }
                      if (at.expression) {
                        for (const Col& tc : at.expression->TouchedColumns()) {
                          if (tc.schema.empty()) {
                            agg_bare_refs.insert(AsciiToLower(tc.name));
                          } else {
                            agg_expr_refs.insert(AsciiToLower(tc.schema) + "." +
                                                 AsciiToLower(tc.name));
                          }
                        }
                      }
                      next_tl.push_back(at);
                      if (agg_has_sc) {
                        next_sc.push_back(agg.expr.output_schema.GetColumn(i));
                      }
                    }
                  }
                  if (agg_prune_ok) {
                    const auto collect_refs = [&](const Expr& ex) {
                      if (!ex) {
                        return;
                      }
                      for (const Col& tc : ex->TouchedColumns()) {
                        if (tc.schema.empty()) {
                          agg_bare_refs.insert(AsciiToLower(tc.name));
                        } else {
                          agg_expr_refs.insert(AsciiToLower(tc.schema) + "." +
                                               AsciiToLower(tc.name));
                        }
                      }
                    };
                    if (rd::HasPred(agg.expr)) {
                      collect_refs(*agg.expr.predicate);
                    }
                    for (const Expr& pb : agg.expr.partition_by) {
                      collect_refs(pb);
                    }
                    if (agg.expr.demand_guard && *agg.expr.demand_guard) {
                      collect_refs(*agg.expr.demand_guard);
                    }
                    std::vector<Expr> next_gs;
                    for (const Expr& g : agg.expr.grouping_sets) {
                      if (rd::IsCol(g)) {
                        const Col& gc = rd::ColOf(g);
                        const Str key = AsciiToLower(gc.schema) + "." +
                                        AsciiToLower(gc.name);
                        if (is_droppable_fd_col(gc) &&
                            !agg_expr_refs.contains(key) &&
                            !agg_bare_refs.contains(AsciiToLower(gc.name))) {
                          agg_changed = true;
                          continue;
                        }
                      }
                      next_gs.push_back(g);
                    }
                    if (agg_changed && !next_gs.empty() && !next_tl.empty()) {
                      agg.expr.target_list = std::move(next_tl);
                      agg.expr.grouping_sets = std::move(next_gs);
                      if (agg_has_sc) {
                        agg.expr.output_schema =
                            Schema(Str(agg.expr.output_schema.Name()),
                                   std::move(next_sc));
                      }
                      agg.is_base_group = false;
                      pruned = true;
                    }
                  }
                }
              }
            }
          }
          return pruned;
        };

        const auto branch_has_expensive_op = [](auto&& self,
                                                const LogicalNode& n) -> bool {
          const LO op = n.expr.operation;
          if (rd::IsSetOp(op) ||
              rd::OneOf(op, LO::kAggregation, LO::kJoin, LO::kOuterJoin,
                        LO::kSemiJoin, LO::kAntiJoin, LO::kCrossJoin,
                        LO::kDistinct, LO::kWindow, LO::kSort, LO::kTopN)) {
            return true;
          }
          return rg::any_of(
              n.kids, [&](const NodePtr& k) { return k && self(self, *k); });
        };
        const auto branch_base_scan_rows = [&](auto&& self,
                                               const LogicalNode& n,
                                               StrSet* seen_rels) -> double {
          if (n.expr.operation == LO::kScan && n.relations.size() == 1) {
            if (seen_rels->insert(n.relations[0]).second) {
              const double r = m.UnfilteredRelationRows(n.relations[0]);
              return (std::isfinite(r) && r > 0.0) ? r : 0.0;
            }
            return 0.0;
          }
          double sum = 0.0;
          for (const NodePtr& k : n.kids) {
            if (k) {
              sum += self(self, *k, seen_rels);
            }
          }
          return sum;
        };
        constexpr double kMinSharedBranchRows = 1024.0;
        const bool orig_schema_matches =
            orig_cte_schema.ColumnCount() == names->size() && [&]() {
              for (size_t i = 0; i < names->size(); ++i) {
                if (!IdentifierEquals(orig_cte_schema.GetColumn(i).Name().name,
                                      (*names)[i])) {
                  return false;
                }
              }
              return true;
            }();
        std::vector<std::vector<size_t>> branch_consumers(
            prod_body.kids.size());
        for (size_t ci = 0; ci < consumers.size(); ++ci) {
          if (decisions[ci].surviving_branch >= 0) {
            branch_consumers[static_cast<size_t>(
                                 decisions[ci].surviving_branch)]
                .push_back(ci);
          }
        }
        std::vector<uint8_t> share_branch(prod_body.kids.size(), 0);
        for (size_t bi = 0; bi < prod_body.kids.size(); ++bi) {
          if (cte_registry == nullptr || branch_consumers[bi].size() < 2) {
            continue;
          }
          const LogicalNode& br = *prod_body.kids[bi];
          if (br.expr.operation != LO::kProjection ||
              br.expr.target_list.size() != names->size() ||
              (br.expr.output_schema.ColumnCount() != names->size() &&
               !orig_schema_matches) ||
              !branch_has_expensive_op(branch_has_expensive_op, br)) {
            continue;
          }
          bool names_match = true;
          for (size_t j = 0; j < names->size(); ++j) {
            const NE& bo = (*branch_outs[bi])[j];
            const Str bn =
                !bo.name.empty()
                    ? bo.name
                    : (rd::IsCol(bo.expression) ? rd::ColOf(bo.expression).name
                                                : Str{});
            if (!IdentifierEquals(bn, (*names)[j])) {
              names_match = false;
              break;
            }
          }
          if (!names_match) {
            continue;
          }
          StrSet seen_scan_rels;
          if (branch_base_scan_rows(branch_base_scan_rows, br,
                                    &seen_scan_rels) >= kMinSharedBranchRows) {
            share_branch[bi] = 1;
          }
        }

        static std::atomic<uint64_t> spec_seq{0};
        StrSet used_branch_rels;
        collect_rels(collect_rels, *node->kids[1], &used_branch_rels);
        struct SharedBranchAnchor {
          plan_ir::CteId cid{plan_ir::kInvalidCteId};
          Str name{};
          NodePtr prod{};
          Str disj_key{};
          bool pruned{false};
        };
        std::vector<SharedBranchAnchor> created_anchors;
        for (size_t bi = 0; bi < prod_body.kids.size(); ++bi) {
          if (share_branch[bi] == 0) {
            continue;
          }
          const LogicalNode& br = *prod_body.kids[bi];
          const auto& bcons = branch_consumers[bi];
          std::vector<std::pair<Str, Expr>> unique_res;
          StrSet seen_res;
          bool all_have_res = true;
          bool all_res_safe = true;
          bool all_aligned = true;
          for (const size_t ci : bcons) {
            const SpecDecision& dec = decisions[ci];
            all_aligned &= dec.aligned;
            if (!dec.residual_pred) {
              all_have_res = false;
              break;
            }
            const bool res_safe =
                SafeMemoExpression(m, dec.residual_pred) ||
                (dec.consumer_residual &&
                 SafeMemoExpression(m, dec.consumer_residual));
            all_res_safe &= res_safe;
            const Expr canon = rd::CanonicalizeConjuncts(dec.residual_pred);
            Str rid = rd::ExpressionIdentity(canon ? canon : dec.residual_pred);
            if (seen_res.insert(rid).second) {
              unique_res.emplace_back(std::move(rid), dec.residual_pred);
            }
          }
          Expr disj_pred;
          bool exact_single_residual = false;
          if (all_have_res && !unique_res.empty()) {
            rg::sort(unique_res, [](const auto& a, const auto& b) {
              return a.first < b.first;
            });
            if (unique_res.size() == 1 && all_res_safe) {
              disj_pred = unique_res[0].second;
              exact_single_residual = true;
            } else if (unique_res.size() >= 2) {
              std::vector<Expr> gk_terms;
              gk_terms.reserve(unique_res.size());
              bool all_have_gk = true;
              bool any_dropped = false;
              for (const auto& [rid, r] : unique_res) {
                std::vector<Expr> gk;
                std::vector<Expr> keep;
                if (!SplitProjAggGroupKeyConjuncts(
                        m, r, br, /*rewrite_to_agg_input=*/false, &gk, &keep) ||
                    gk.empty()) {
                  all_have_gk = false;
                  break;
                }
                any_dropped |= !keep.empty();
                gk_terms.push_back(CombineConjuncts(gk));
              }
              if (all_have_gk && any_dropped && !gk_terms.empty()) {
                disj_pred = gk_terms[0];
                for (size_t i = 1; i < gk_terms.size(); ++i) {
                  disj_pred = BinaryExpressionExp(std::move(disj_pred), BO::kOr,
                                                  gk_terms[i]);
                }
              } else if (all_res_safe) {
                disj_pred = unique_res[0].second;
                for (size_t i = 1; i < unique_res.size(); ++i) {
                  disj_pred = BinaryExpressionExp(std::move(disj_pred), BO::kOr,
                                                  unique_res[i].second);
                }
              }
            }
            if (disj_pred) {
              ExpressionRewriter rw_or(ExpressionRuleSet::Default());
              if (auto simp =
                      rw_or.TryRewrite(disj_pred, RewriteContext::kPredicate);
                  simp.HasValue() && simp.Value() != nullptr) {
                disj_pred = simp.MoveValue();
              }
              if (EvalConstPred(disj_pred) == ConstTruth::kTrue) {
                disj_pred.reset();
              }
            }
          }
          const bool clear_consumer_filters =
              exact_single_residual && all_aligned;
          StrSet keep_out;
          for (const size_t ci : bcons) {
            keep_out.insert(per_consumer_used[ci].begin(),
                            per_consumer_used[ci].end());
            if (!clear_consumer_filters && decisions[ci].consumer_residual) {
              for (const Col& tc :
                   decisions[ci].consumer_residual->TouchedColumns()) {
                keep_out.insert(AsciiToLower(tc.name));
              }
            }
          }
          if (all_have_res && unique_res.size() >= 2) {
            std::vector<Expr> cons_res;
            cons_res.reserve(bcons.size());
            for (const size_t ci : bcons) {
              cons_res.push_back(decisions[ci].residual_pred);
            }
            if (!ShouldShareDisjointAggBranch(m, br, *names, orig_cte_schema,
                                              orig_schema_matches, cons_res,
                                              keep_out)) {
              share_branch[bi] = 0;
              continue;
            }
          }
          NodePtr shared_body = CloneRenamedLogicalNode(br, {});
          const Schema* seed_ptr =
              orig_schema_matches ? &orig_cte_schema : nullptr;
          bool shared_pruned =
              prune_and_push_branch(shared_body, disj_pred, std::move(keep_out),
                                    /*branch_local=*/false, seed_ptr);
          StrSet br_rels;
          collect_rels(collect_rels, *shared_body, &br_rels);
          const bool collides = rg::any_of(br_rels, [&](const Str& r) {
            return used_branch_rels.contains(r);
          });
          if (collides) {
            const uint64_t tag_id =
                spec_seq.fetch_add(1, std::memory_order_relaxed);
            std::unordered_map<Str, Str> rel_map;
            rel_map.reserve(br_rels.size() * 2);
            for (const Str& r : br_rels) {
              const Str renamed =
                  "__cte_sp_" + std::to_string(tag_id) + "_" + r;
              used_branch_rels.insert(renamed);
              rel_map.emplace(r, renamed);
            }
            shared_body = CloneRenamedLogicalNode(*shared_body, rel_map);
          } else {
            used_branch_rels.insert(br_rels.begin(), br_rels.end());
          }
          Schema shared_schema;
          const LogicalNode* snode = shared_body.get();
          while (snode != nullptr && snode->expr.operation == LO::kSelection &&
                 snode->kids.size() == 1) {
            snode = snode->kids[0].get();
          }
          if (snode != nullptr && snode->expr.output_schema.ColumnCount() > 0) {
            shared_schema = snode->expr.output_schema;
          } else if (orig_schema_matches) {
            shared_schema = orig_cte_schema;
            if (shared_body->expr.output_schema.ColumnCount() == 0) {
              shared_body->expr.output_schema = shared_schema;
            }
            shared_pruned = false;
          } else if (br.expr.output_schema.ColumnCount() > 0) {
            shared_schema = br.expr.output_schema;
            if (shared_body->expr.output_schema.ColumnCount() == 0) {
              shared_body->expr.output_schema = shared_schema;
            }
            shared_pruned = false;
          }
          Str new_name = orig_cte_name + "$br_" + std::to_string(bi);
          const auto name_taken = [&](const Str& cand) {
            for (plan_ir::CteId id = 0; id < cte_registry->Count(); ++id) {
              if (const auto* existing = cte_registry->Find(id);
                  existing != nullptr &&
                  IdentifierEquals(existing->name, cand)) {
                return true;
              }
            }
            return false;
          };
          while (name_taken(new_name)) {
            new_name = orig_cte_name + "$br_" + std::to_string(bi) + "_" +
                       std::to_string(
                           spec_seq.fetch_add(1, std::memory_order_relaxed));
          }
          plan_ir::CteMeta new_meta;
          new_meta.name = new_name;
          new_meta.is_recursive = is_recursive;
          new_meta.is_volatile = is_volatile;
          new_meta.has_sample = has_sample;
          new_meta.may_throw_must_preserve = meta_may_throw;
          new_meta.output_schema = shared_schema;
          const plan_ir::CteId new_cid =
              cte_registry->Register(std::move(new_meta));
          StrVec prod_rels = shared_body->relations;
          std::vector<NodePtr> pkids;
          pkids.push_back(std::move(shared_body));
          NodePtr new_prod = MakeLogicalNode(
              LE{.operation = LO::kCteProducer,
                 .output_schema = shared_schema,
                 .cte_name = new_name,
                 .cte_id = new_cid},
              std::move(pkids), std::move(prod_rels), "cte-spec-shared-prod:");
          for (const size_t ci : bcons) {
            NodePtr& cons = *consumers[ci];
            cons->expr.cte_id = new_cid;
            cons->expr.cte_name = new_name;
            cons->scan_filter = clear_consumer_filters
                                    ? Expr{}
                                    : decisions[ci].consumer_residual;
            cons->is_base_group = false;
            if (shared_pruned) {
              cons->expr.output_schema = Schema{};
              cons->rbo_flags |= kRboCteColPruned;
            }
          }
          Str seeded_disj_key;
          if (disj_pred && !clear_consumer_filters) {
            std::vector<Str> tids;
            StrSet seen_tids;
            bool key_ok = true;
            for (const size_t ci : bcons) {
              const LogicalNode& cons = **consumers[ci];
              if (!cons.scan_filter || cons.relations.size() != 1) {
                key_ok = false;
                break;
              }
              const Expr tr = TranslateConsumerExprToProducer(
                  m, cons.scan_filter, cons.relations[0], *new_prod->kids[0]);
              if (!tr) {
                key_ok = false;
                break;
              }
              const Expr tr_canon = rd::CanonicalizeConjuncts(tr);
              Str tid = rd::ExpressionIdentity(tr_canon ? tr_canon : tr);
              if (seen_tids.insert(tid).second) {
                tids.push_back(std::move(tid));
              }
            }
            if (key_ok && !tids.empty()) {
              rg::sort(tids);
              for (size_t i = 0; i < tids.size(); ++i) {
                if (i > 0) {
                  seeded_disj_key.push_back('\n');
                }
                seeded_disj_key += tids[i];
              }
            }
          }
          created_anchors.push_back(
              SharedBranchAnchor{.cid = new_cid,
                                 .name = std::move(new_name),
                                 .prod = std::move(new_prod),
                                 .disj_key = std::move(seeded_disj_key),
                                 .pruned = shared_pruned});
        }

        for (size_t ci = 0; ci < consumers.size(); ++ci) {
          NodePtr& cons = *consumers[ci];
          const SpecDecision& dec = decisions[ci];
          if (dec.surviving_branch < 0) {
            Schema cons_sc = cons->expr.output_schema;
            if (cons_sc.ColumnCount() == 0 &&
                orig_cte_schema.ColumnCount() > 0) {
              std::vector<Column> qcols;
              qcols.reserve(orig_cte_schema.ColumnCount());
              for (size_t i = 0; i < orig_cte_schema.ColumnCount(); ++i) {
                Column col = orig_cte_schema.GetColumn(i);
                col.Name() = Col(dec.alias, col.Name().name);
                qcols.push_back(std::move(col));
              }
              cons_sc = Schema(dec.alias, std::move(qcols));
            }
            NodePtr empty_src = MakeLogicalNode(
                LE{.operation = LO::kValues, .output_schema = cons_sc}, {},
                {dec.alias}, "cte-spec-empty-src:");
            NodePtr empty_node = MakeEmpty(
                std::move(empty_src), cons->branch_local, cons->sample_barrier);
            empty_node->expr.output_schema = std::move(cons_sc);
            cons = std::move(empty_node);
            continue;
          }
          if (share_branch[static_cast<size_t>(dec.surviving_branch)] != 0) {
            continue;
          }
          const LogicalNode& br =
              *prod_body.kids[static_cast<size_t>(dec.surviving_branch)];
          StrSet br_rels;
          collect_rels(collect_rels, br, &br_rels);
          const uint64_t tag_id =
              spec_seq.fetch_add(1, std::memory_order_relaxed);
          std::unordered_map<Str, Str> rel_map;
          rel_map.reserve(br_rels.size() * 2);
          for (const Str& r : br_rels) {
            const Str renamed = "__cte_sp_" + std::to_string(tag_id) + "_" + r;
            used_branch_rels.insert(renamed);
            rel_map.emplace(r, renamed);
          }
          // Keep original relation aliases while pushing residual filters and
          // pruning outputs so Memo-backed schema checks (SafePlannerExpression
          // / SafePlannerPushdownExpression / OuterJoinReduceRec) resolve every
          // table occurrence; the fresh `__cte_sp_*` aliases are not registered
          // in `m` until ImportLogicalTreeIntoMemo runs after Stage 1b.
          NodePtr cloned = CloneRenamedLogicalNode(br, {});
          const bool cons_pruned = prune_and_push_branch(
              cloned, dec.residual_pred, per_consumer_used[ci],
              cons->branch_local, /*seed_schema=*/nullptr);
          cloned = CloneRenamedLogicalNode(*cloned, rel_map);
          cons->kids.push_back(std::move(cloned));
          cons->is_base_group = false;
          if (cons_pruned) {
            cons->expr.output_schema = Schema{};
            cons->rbo_flags |= kRboCteColPruned;
          }
        }
        const bool bl = node->branch_local;
        const bool sb = node->sample_barrier;
        NodePtr wrapped = std::move(node->kids[1]);
        for (size_t i = created_anchors.size(); i-- > 0;) {
          SharedBranchAnchor& sba = created_anchors[i];
          StrVec scope_rels = wrapped->relations;
          std::vector<NodePtr> akids;
          akids.push_back(std::move(sba.prod));
          akids.push_back(std::move(wrapped));
          NodePtr new_anchor =
              MakeLogicalNode(LE{.operation = LO::kCteAnchor,
                                 .cte_name = std::move(sba.name),
                                 .cte_id = sba.cid},
                              std::move(akids), std::move(scope_rels),
                              "cte-spec-shared-anchor:");
          if (sba.pruned) {
            new_anchor->rbo_flags |= kRboCteColPruned;
          }
          if (!sba.disj_key.empty()) {
            new_anchor->rbo_flags |= kRboCteDisjPushed;
            new_anchor->rbo_input_fingerprint = HashStringNonZero(sba.disj_key);
            state.pushed_cte_disj[new_anchor.get()].insert(
                std::move(sba.disj_key));
          }
          wrapped = std::move(new_anchor);
        }
        node = std::move(wrapped);
        PropagateFlags(*node, bl, sb);
        return 1;
      }
    }
  }

  // 3. Multi-ref CTE column pruning on a top kProjection producer. Because
  // pruning strictly shrinks `prod_body.expr.target_list`, re-running when
  // consumers drop further references in later rounds is monotonic; keep
  // `kRboCteColPruned` set so `RefreshPrunedCteMetadata` still triggers.
  if (consumers.size() >= 2) {
    LogicalNode& prod_body = *node->kids[0]->kids[0];
    if (prod_body.expr.operation == LO::kProjection &&
        prod_body.expr.target_list.size() >= 2 && !prod_body.sample_barrier) {
      StrSet aliases;
      for (NodePtr* cslot : consumers) {
        if (*cslot && (*cslot)->relations.size() == 1) {
          aliases.insert(AsciiToLower((*cslot)->relations[0]));
        }
      }
      StrSet used_lower;
      if (!aliases.empty() &&
          CollectCteReferencedColumns(*node->kids[1], cid, aliases,
                                      /*is_scope_root=*/true, &used_lower)) {
        TVec kept;
        std::vector<Column> kept_sc;
        const bool has_sc = prod_body.expr.output_schema.ColumnCount() ==
                            prod_body.expr.target_list.size();
        kept.reserve(prod_body.expr.target_list.size());
        for (size_t i = 0; i < prod_body.expr.target_list.size(); ++i) {
          const NE& t = prod_body.expr.target_list[i];
          Str out_name = !t.name.empty() ? t.name
                                         : (rd::IsCol(t.expression)
                                                ? rd::ColOf(t.expression).name
                                                : Str{});
          const bool needed =
              out_name.empty() || used_lower.contains(AsciiToLower(out_name)) ||
              !t.expression || !SafeMemoExpression(m, t.expression);
          if (needed) {
            kept.push_back(t);
            if (has_sc) {
              kept_sc.push_back(prod_body.expr.output_schema.GetColumn(i));
            }
          }
        }
        if (kept.empty()) {
          kept.push_back(prod_body.expr.target_list.front());
          if (has_sc) {
            kept_sc.push_back(prod_body.expr.output_schema.GetColumn(0));
          }
        }
        if (kept.size() < prod_body.expr.target_list.size()) {
          prod_body.expr.target_list = std::move(kept);
          if (has_sc) {
            prod_body.expr.output_schema = Schema(
                Str(prod_body.expr.output_schema.Name()), std::move(kept_sc));
            node->kids[0]->expr.output_schema = prod_body.expr.output_schema;
          } else {
            node->kids[0]->expr.output_schema = Schema{};
          }
          prod_body.is_base_group = false;
          node->kids[0]->is_base_group = false;
          node->rbo_flags |= kRboCteColPruned;
          ++rw;
        }
      }
    }
  }

  // 3.5. Disjoint-filter UNION ALL collapse over a shared CTE/CSE:
  // `SELECT cols FROM C WHERE P1 UNION ALL SELECT cols FROM C WHERE P2`
  // -> `SELECT cols FROM C WHERE P1 OR P2` when `P1 AND P2` folds to FALSE/NULL
  // (so bag multiplicity is preserved and the shared CTE/CSE collapses to 1
  // ref). Also unwrap enclosing bag-order-independent `kSort` nodes (e.g.
  // `... UNION ALL ... ORDER BY x`).
  NodePtr* union_slot = &node->kids[1];
  std::vector<LogicalNode*> union_wrappers;
  while (*union_slot && (*union_slot)->kids.size() == 1 &&
         (*union_slot)->kids[0] != nullptr && !(*union_slot)->sample_barrier &&
         !((*union_slot)->expr.demand_guard &&
           *(*union_slot)->expr.demand_guard) &&
         (*union_slot)->expr.operation == LO::kSort) {
    union_wrappers.push_back(union_slot->get());
    union_slot = &(*union_slot)->kids[0];
  }
  if (consumers.size() == 2 && !is_recursive && !is_volatile && !has_sample &&
      !meta_may_throw && *union_slot &&
      (*union_slot)->expr.operation == LO::kUnionAll &&
      (*union_slot)->kids.size() == 2 && (*union_slot)->kids[0] != nullptr &&
      (*union_slot)->kids[1] != nullptr && !(*union_slot)->sample_barrier) {
    const LogicalNode& prod_body = *node->kids[0]->kids[0];
    auto unwrap_branch_cons = [&](const LogicalNode& br) -> const LogicalNode* {
      if (br.expr.operation == LO::kCteConsumer && br.kids.empty() &&
          br.expr.cte_id == cid) {
        return &br;
      }
      if (br.expr.operation == LO::kProjection && br.kids.size() == 1 &&
          br.kids[0] && !br.sample_barrier &&
          br.kids[0]->expr.operation == LO::kCteConsumer &&
          br.kids[0]->kids.empty() && br.kids[0]->expr.cte_id == cid) {
        return br.kids[0].get();
      }
      return nullptr;
    };
    const LogicalNode& br0 = *(*union_slot)->kids[0];
    const LogicalNode& br1 = *(*union_slot)->kids[1];
    const LogicalNode* c0 = unwrap_branch_cons(br0);
    const LogicalNode* c1 = unwrap_branch_cons(br1);
    bool proj_compat =
        (c0 != nullptr && c1 != nullptr && (c0 == &br0) == (c1 == &br1) &&
         !c0->sample_barrier && !c1->sample_barrier &&
         c0->relations.size() == 1 && c1->relations.size() == 1 &&
         c0->scan_filter && c1->scan_filter &&
         !ExpressionContainsQuery(c0->scan_filter) &&
         !ExpressionContainsQuery(c1->scan_filter) &&
         !ContainsParameterSlot(c0->scan_filter) &&
         !ContainsParameterSlot(c1->scan_filter) &&
         !(c0->expr.demand_guard && *c0->expr.demand_guard) &&
         !(c1->expr.demand_guard && *c1->expr.demand_guard));
    if (proj_compat && c0 != &br0) {
      const auto& tl0 = br0.expr.target_list;
      const auto& tl1 = br1.expr.target_list;
      if (tl0.size() != tl1.size() || tl0.empty()) {
        proj_compat = false;
      } else {
        for (size_t i = 0; i < tl0.size(); ++i) {
          if (!rd::IsCol(tl0[i].expression) || !rd::IsCol(tl1[i].expression)) {
            proj_compat = false;
            break;
          }
          const Col& col0 = rd::ColOf(tl0[i].expression);
          const Col& col1 = rd::ColOf(tl1[i].expression);
          if (!IdentifierEquals(col0.name, col1.name) ||
              (!col0.schema.empty() &&
               !IdentifierEquals(col0.schema, c0->relations[0])) ||
              (!col1.schema.empty() &&
               !IdentifierEquals(col1.schema, c1->relations[0]))) {
            proj_compat = false;
            break;
          }
        }
      }
    }
    if (proj_compat && !union_wrappers.empty() &&
        !IdentifierEquals(c0->relations[0], c1->relations[0])) {
      for (const LogicalNode* wrap : union_wrappers) {
        for (const NE& sk : wrap->expr.target_list) {
          if (!sk.expression) {
            continue;
          }
          if (ExpressionContainsQuery(sk.expression)) {
            proj_compat = false;
            break;
          }
          for (const Col& sc : sk.expression->TouchedColumns()) {
            if (!sc.schema.empty() &&
                IdentifierEquals(sc.schema, c1->relations[0])) {
              proj_compat = false;
              break;
            }
          }
          if (!proj_compat) {
            break;
          }
        }
        if (!proj_compat) {
          break;
        }
      }
    }
    if (proj_compat) {
      const Expr tr0 = TranslateConsumerExprToProducer(
          m, c0->scan_filter, c0->relations[0], prod_body);
      const Expr tr1 = TranslateConsumerExprToProducer(
          m, c1->scan_filter, c1->relations[0], prod_body);
      if (tr0 && tr1 &&
          (SafeMemoExpression(m, tr0) ||
           SafeMemoExpression(m, c0->scan_filter)) &&
          (SafeMemoExpression(m, tr1) ||
           SafeMemoExpression(m, c1->scan_filter))) {
        const Str& a0 = c0->relations[0];
        const Str& a1 = c1->relations[0];
        auto retarget = [&](auto&& self, const Expr& cur) -> Expr {
          if (!cur) {
            return cur;
          }
          if (cur->Type() == TT::kColumnValue) {
            const Col& cc = rd::ColOf(cur);
            if (!cc.schema.empty() && IdentifierEquals(cc.schema, a1)) {
              return ColumnValueExp(Col(a0, cc.name));
            }
            return cur;
          }
          auto kids = ExpressionChildren(cur);
          if (kids.empty()) {
            return cur;
          }
          bool ch = false;
          for (Expr& k : kids) {
            Expr nk = self(self, k);
            if (nk != k) {
              k = std::move(nk);
              ch = true;
            }
          }
          return ch ? WithExpressionChildren(cur, std::move(kids)) : cur;
        };
        const Expr c1_ret = retarget(retarget, c1->scan_filter);
        Expr conj = BinaryExpressionExp(c0->scan_filter, BO::kAnd, c1_ret);
        ExpressionRewriter rw_conj(ExpressionRuleSet::Default());
        if (auto simp = rw_conj.TryRewrite(conj, RewriteContext::kPredicate);
            simp.HasValue() && simp.Value() != nullptr) {
          conj = simp.MoveValue();
        }
        bool disjoint = (EvalConstPred(conj) == ConstTruth::kFalseOrNull);
        if (!disjoint) {
          // Direct contradictory equality check (e.g. `col = 1` vs `col = 2`)
          // when CSE aliases are absent from ScopedActiveRewriteSchema.
          auto extract_eq = [](const Expr& e, Col* col_out,
                               Value* val_out) -> bool {
            if (!e || e->Type() != TT::kBinaryExp) {
              return false;
            }
            const auto& b = e->AsBinaryExpression();
            if (b.Op() != BO::kEquals) {
              return false;
            }
            if (rd::IsCol(b.Left()) && rd::IsConst(b.Right()) &&
                !ContainsParameterSlot(b.Right())) {
              *col_out = rd::ColOf(b.Left());
              *val_out = rd::ValOf(b.Right());
              return !val_out->IsNull();
            }
            if (rd::IsCol(b.Right()) && rd::IsConst(b.Left()) &&
                !ContainsParameterSlot(b.Left())) {
              *col_out = rd::ColOf(b.Right());
              *val_out = rd::ValOf(b.Left());
              return !val_out->IsNull();
            }
            return false;
          };
          // Two distinct literals only prove `col = v0 AND col = v1`
          // unsatisfiable when `col` compares exactly in the literals' domain:
          // same type and signedness, no BOOL flag, binary text. A DOUBLE
          // column matches both 2^53 and 2^53 + 1 after coercion, and an
          // und:ci column matches both 'a' and 'A', so every metadata source
          // that resolves `col` (the consumer/CTE output schema and the
          // producer's base column) must agree, and an unresolved column
          // fails closed.
          const auto* cte_meta = m.Ctes().Find(cid);
          const Schema* cons_sc =
              c0->expr.output_schema.ColumnCount() > 0
                  ? &c0->expr.output_schema
                  : (cte_meta != nullptr ? &cte_meta->output_schema : nullptr);
          const auto col_compares_exactly = [&](const Col& col,
                                                const Value& v) -> bool {
            if (col.name.empty() || col.name == "*" ||
                (!col.schema.empty() && !IdentifierEquals(col.schema, a0))) {
              return false;
            }
            const auto exact = [&](const Column& cm) {
              return cm.Type() == v.type && cm.IsUnsigned() == v.IsUnsigned() &&
                     !cm.IsBool() && !cm.IsVector() && cm.GetCollation() == 0;
            };
            bool resolved = false;
            if (cons_sc != nullptr) {
              const Column* hit = nullptr;
              for (size_t i = 0; i < cons_sc->ColumnCount(); ++i) {
                if (IdentifierEquals(cons_sc->GetColumn(i).Name().name,
                                     col.name)) {
                  if (hit != nullptr) {
                    return false;
                  }
                  hit = &cons_sc->GetColumn(i);
                }
              }
              if (hit != nullptr) {
                if (!exact(*hit)) {
                  return false;
                }
                resolved = true;
              }
            }
            if (const Expr pc = TranslateConsumerExprToProducer(
                    m, ColumnValueExp(Col(a0, col.name)), a0, prod_body);
                pc && rd::IsCol(pc)) {
              if (const Column* pm = rd::LookupMemoCol(m, rd::ColOf(pc))) {
                if (!exact(*pm)) {
                  return false;
                }
                resolved = true;
              }
            }
            return resolved;
          };
          for (const Expr& e0 : SplitConjuncts(c0->scan_filter)) {
            Col col0;
            Value v0;
            if (!extract_eq(e0, &col0, &v0)) {
              continue;
            }
            for (const Expr& e1 : SplitConjuncts(c1_ret)) {
              Col col1;
              Value v1;
              if (!extract_eq(e1, &col1, &v1)) {
                continue;
              }
              if (SameColRef(col0, col1) && v0.type == v1.type &&
                  v0.IsUnsigned() == v1.IsUnsigned() &&
                  v0.Collation() == v1.Collation() &&
                  rd::OneOf(v0.type, VT::kInt64, VT::kDate, VT::kTimestamp,
                            VT::kDatetime, VT::kTime, VT::kVarChar) &&
                  v0.Collation() == 0 && !(v0 == v1) &&
                  col_compares_exactly(col0, v0)) {
                disjoint = true;
                break;
              }
            }
            if (disjoint) {
              break;
            }
          }
        }
        if (disjoint) {
          Expr combined = BinaryExpressionExp(c0->scan_filter, BO::kOr, c1_ret);
          if (auto simp =
                  rw_conj.TryRewrite(combined, RewriteContext::kPredicate);
              simp.HasValue() && simp.Value() != nullptr) {
            combined = simp.MoveValue();
          }
          NodePtr kept = std::move((*union_slot)->kids[0]);
          LogicalNode* kc = (c0 == &br0) ? kept.get() : kept->kids[0].get();
          kc->scan_filter = std::move(combined);
          kc->is_base_group = false;
          kept->is_base_group = false;
          const bool ubl = (*union_slot)->branch_local;
          const bool usb = (*union_slot)->sample_barrier;
          *union_slot = std::move(kept);
          PropagateFlags(**union_slot, ubl, usb);
          for (auto it = union_wrappers.rbegin(); it != union_wrappers.rend();
               ++it) {
            (*it)->relations = (*it)->kids[0]->relations;
            (*it)->is_base_group = false;
          }
          node->relations = node->kids[1]->relations;
          node->is_base_group = false;
          RefreshAncestorRelations(ancestors);
          return rw + 1;
        }
      }
    }
  }

  // 4. Multi-ref safe disjunctive predicate pushdown (reverse-topological
  // because SimplifySetopsUnnestCteRec runs post-order on children first).
  // Re-arms when the sorted canonical set of consumer filters changes and has
  // not previously been pushed onto this anchor.
  if (consumers.size() >= 2 && consumers.size() <= kMaxDisjConsumers &&
      !is_recursive && !has_sample &&
      (!meta_may_throw ||
       (!is_volatile && !CteSubtreeHasHardThrowOnSnapshot(
                            m, *node->kids[0]->kids[0], state)))) {
    const LogicalNode& prod_body = *node->kids[0]->kids[0];
    std::vector<std::pair<Str, Expr>> unique_trs;
    StrSet seen_ids;
    bool all_pushable = true;
    for (NodePtr* cslot : consumers) {
      const LogicalNode& cons = **cslot;
      if (!cons.scan_filter || cons.sample_barrier ||
          cons.relations.size() != 1 ||
          ExpressionContainsQuery(cons.scan_filter) ||
          ContainsParameterSlot(cons.scan_filter)) {
        all_pushable = false;
        break;
      }
      const Expr tr = TranslateConsumerExprToProducer(
          m, cons.scan_filter, cons.relations[0], prod_body);
      if (!tr || (!SafeMemoExpression(m, tr) &&
                  !SafeMemoExpression(m, cons.scan_filter))) {
        all_pushable = false;
        break;
      }
      const Expr tr_canon = rd::CanonicalizeConjuncts(tr);
      Str tid = rd::ExpressionIdentity(tr_canon ? tr_canon : tr);
      if (seen_ids.insert(tid).second) {
        unique_trs.emplace_back(std::move(tid), tr);
      }
    }
    if (all_pushable && !unique_trs.empty()) {
      rg::sort(unique_trs,
               [](const auto& a, const auto& b) { return a.first < b.first; });
      Str disj_key;
      for (size_t i = 0; i < unique_trs.size(); ++i) {
        if (i > 0) {
          disj_key.push_back('\n');
        }
        disj_key += unique_trs[i].first;
      }
      const uint64_t fp = HashStringNonZero(disj_key);
      const bool already_pushed =
          (node->rbo_flags & kRboCteDisjPushed) != 0 &&
          (node->rbo_input_fingerprint == fp ||
           (state.pushed_cte_disj.contains(node.get()) &&
            state.pushed_cte_disj.at(node.get()).contains(disj_key)));
      if (!already_pushed) {
        Expr disj;
        bool weakened_gkeys = false;
        if (unique_trs.size() >= 2) {
          std::vector<Expr> gk_terms;
          gk_terms.reserve(unique_trs.size());
          bool all_have_gk = true;
          bool any_dropped = false;
          for (const auto& [tid, tr] : unique_trs) {
            std::vector<Expr> gk;
            std::vector<Expr> keep;
            if (!SplitProjAggGroupKeyConjuncts(m, tr, prod_body,
                                               /*rewrite_to_agg_input=*/false,
                                               &gk, &keep) ||
                gk.empty()) {
              all_have_gk = false;
              break;
            }
            any_dropped |= !keep.empty();
            gk_terms.push_back(CombineConjuncts(gk));
          }
          if (all_have_gk && any_dropped && !gk_terms.empty()) {
            disj = gk_terms[0];
            for (size_t i = 1; i < gk_terms.size(); ++i) {
              disj = BinaryExpressionExp(std::move(disj), BO::kOr, gk_terms[i]);
            }
            weakened_gkeys = true;
          }
        }
        if (!disj) {
          disj = unique_trs[0].second;
          for (size_t i = 1; i < unique_trs.size(); ++i) {
            disj = BinaryExpressionExp(std::move(disj), BO::kOr,
                                       unique_trs[i].second);
          }
        }
        ExpressionRewriter rw_or(ExpressionRuleSet::Default());
        if (auto simp = rw_or.TryRewrite(disj, RewriteContext::kPredicate);
            simp.HasValue() && simp.Value() != nullptr) {
          disj = simp.MoveValue();
        }
        if (EvalConstPred(disj) != ConstTruth::kTrue) {
          node->kids[0]->kids[0] = MakeSelNode(
              std::move(node->kids[0]->kids[0]), disj, "cte-disj-push:", false);
          PushGroupKeyConjunctsThroughProjAgg(m, node->kids[0]->kids[0], false,
                                              "cte-disj-gcol:");
          (void)PushFilterThroughOpsRec(m, node->kids[0]->kids[0]);
          (void)PushFilterToScanRec(m, node->kids[0]->kids[0]);
          node->kids[0]->is_base_group = false;
          node->rbo_flags |= kRboCteDisjPushed;
          node->rbo_input_fingerprint = fp;
          state.pushed_cte_disj[node.get()].insert(std::move(disj_key));
          if (unique_trs.size() == 1 && !weakened_gkeys) {
            for (NodePtr* cslot : consumers) {
              (*cslot)->scan_filter.reset();
            }
          }
          ++rw;
        }
      }
    }
  }

  return rw;
}

size_t SimplifySetopsUnnestCteRec(const Memo& m, NodePtr& node,
                                  bool sample_safe,
                                  std::vector<AntiAncestor>& ancestors,
                                  RboRoundState& state,
                                  plan_ir::CteRegistry* cte_registry =
                                      nullptr) {  // NOLINT(misc-no-recursion)
  if (!node || node->expr.operation == LO::kEmpty) {
    return 0;
  }
  size_t rw = 0;
  for (size_t i = 0; i < node->kids.size(); ++i) {
    ancestors.push_back(AntiAncestor{.node = node.get(), .child_idx = i});
    rw += SimplifySetopsUnnestCteRec(m, node->kids[i], sample_safe, ancestors,
                                     state, cte_registry);
    ancestors.pop_back();
  }
  const LO op = node->expr.operation;

  // union_all_merge
  if (op == LO::kUnionAll && node->kids.size() >= 2 &&
      rg::any_of(node->kids, [](const NodePtr& k) {
        return k->expr.operation == LO::kUnionAll;
      })) {
    std::vector<NodePtr> flat;
    for (auto& k : node->kids) {
      if (k->expr.operation == LO::kUnionAll) {
        for (auto& gk : k->kids) {
          flat.push_back(std::move(gk));
        }
      } else {
        flat.push_back(std::move(k));
      }
    }
    node->kids = std::move(flat);
    node->is_base_group = false;
    ++rw;
  }

  // union_all_empty_branch_prune (#branchprune): drop kEmpty branches from
  // kUnionAll when output column names are preserved.
  if (!sample_safe && node->expr.operation == LO::kUnionAll &&
      node->kids.size() >= 2 && !node->sample_barrier &&
      rg::any_of(node->kids, [](const NodePtr& k) {
        return k && k->expr.operation == LO::kEmpty && !k->sample_barrier;
      })) {
    const auto first_names =
        NodeUnionOutputNames(m, *node, /*allow_schema_name_fallback=*/true);
    std::vector<size_t> live_idx;
    live_idx.reserve(node->kids.size());
    for (size_t i = 0; i < node->kids.size(); ++i) {
      const auto& k = node->kids[i];
      if (!k || (k->expr.operation == LO::kEmpty && !k->sample_barrier)) {
        continue;
      }
      live_idx.push_back(i);
    }
    if (live_idx.empty()) {
      const bool bl = node->branch_local;
      node = MakeEmpty(std::move(node), bl, false);
      return rw + 1;
    }
    bool names_ok = (live_idx[0] == 0);
    bool needs_rename = false;
    if (!names_ok && first_names && !first_names->empty()) {
      const auto surv_cols = NodeOutputColumns(
          m, *node->kids[live_idx[0]], /*allow_schema_name_fallback=*/true);
      if (surv_cols && surv_cols->size() == first_names->size()) {
        names_ok = true;
        for (size_t ci = 0; ci < first_names->size(); ++ci) {
          if (!IdentifierEquals((*surv_cols)[ci].name, (*first_names)[ci])) {
            needs_rename = true;
            break;
          }
        }
        if (needs_rename) {
          const LogicalNode& surv = *node->kids[live_idx[0]];
          if (surv.expr.operation != LO::kProjection ||
              surv.expr.target_list.size() != first_names->size()) {
            names_ok = false;
          }
        }
      }
    }
    if (names_ok) {
      if (needs_rename) {
        LogicalNode& surv = *node->kids[live_idx[0]];
        for (size_t ci = 0; ci < first_names->size(); ++ci) {
          surv.expr.target_list[ci].name = (*first_names)[ci];
        }
        if (surv.expr.output_schema.ColumnCount() == first_names->size()) {
          std::vector<Column> rcols;
          rcols.reserve(first_names->size());
          for (size_t ci = 0; ci < first_names->size(); ++ci) {
            Column col = surv.expr.output_schema.GetColumn(ci);
            col.Name() = Col("", (*first_names)[ci]);
            rcols.push_back(std::move(col));
          }
          surv.expr.output_schema =
              Schema(Str(surv.expr.output_schema.Name()), std::move(rcols));
        }
        surv.is_base_group = false;
      }
      if (live_idx.size() == 1) {
        const bool bl = node->branch_local;
        const bool sb = node->sample_barrier;
        node = std::move(node->kids[live_idx[0]]);
        PropagateFlags(*node, bl, sb);
      } else {
        std::vector<NodePtr> live;
        live.reserve(live_idx.size());
        StrVec u;
        for (size_t idx : live_idx) {
          u = rd::UnionRels(u, node->kids[idx]->relations);
          live.push_back(std::move(node->kids[idx]));
        }
        node->kids = std::move(live);
        node->relations = std::move(u);
        node->is_base_group = false;
      }
      RefreshAncestorRelations(ancestors);
      return rw + 1;
    }
  }

  // redundant_distinct_under_union: UNION (distinct) already deduplicates its
  // inputs, so a direct kDistinct child with empty target_list is redundant.
  if (node->expr.operation == LO::kUnion && node->kids.size() >= 2) {
    for (auto& k : node->kids) {
      if (k && k->expr.operation == LO::kDistinct &&
          k->expr.target_list.empty() && k->kids.size() == 1 && k->kids[0]) {
        const bool bl = k->branch_local;
        const bool sb = k->sample_barrier;
        k = std::move(k->kids[0]);
        PropagateFlags(*k, bl, sb);
        node->is_base_group = false;
        ++rw;
      }
    }
  }

  // union_all_join_factorization (#joinfactor):
  // (A ⋈_{a.k = s0.sk} S0) ∪_all (B ⋈_{b.k = s1.sk} S1)
  // -> (A ∪_all B) ⋈_{a.k = s0.sk} S0
  // (with optional matching column-only kProjection wrappers and shared scan
  // on either join side) when S0 and S1 scan the exact same physical table
  // with identical scan_filter and join on the same column name `sk`.
  if (!sample_safe && node->expr.operation == LO::kUnionAll &&
      node->kids.size() == 2 && !node->sample_barrier) {
    const auto is_factorizable_join = [](const LogicalNode& k) {
      return k.expr.operation == LO::kJoin && k.expr.join_type == 0 &&
             k.kids.size() == 2 && !k.sample_barrier &&
             k.expr.target_list.empty() &&
             k.expr.output_schema.ColumnCount() == 0 && rd::HasPred(k.expr);
    };
    const auto is_plain_col_proj = [](const LogicalNode& p) {
      return p.expr.operation == LO::kProjection && p.kids.size() == 1 &&
             p.kids[0] != nullptr && !p.sample_barrier &&
             !p.expr.target_list.empty() &&
             rg::all_of(p.expr.target_list,
                        [](const NE& t) { return rd::IsCol(t.expression); });
    };
    const bool both_proj =
        is_plain_col_proj(*node->kids[0]) && is_plain_col_proj(*node->kids[1]);
    const bool both_bare = !both_proj &&
                           node->expr.output_schema.ColumnCount() == 0 &&
                           is_factorizable_join(*node->kids[0]) &&
                           is_factorizable_join(*node->kids[1]);
    if (both_bare || (both_proj &&
                      node->kids[0]->expr.target_list.size() ==
                          node->kids[1]->expr.target_list.size() &&
                      is_factorizable_join(*node->kids[0]->kids[0]) &&
                      is_factorizable_join(*node->kids[1]->kids[0]))) {
      LogicalNode& j0 = both_proj ? *node->kids[0]->kids[0] : *node->kids[0];
      LogicalNode& j1 = both_proj ? *node->kids[1]->kids[0] : *node->kids[1];
      const auto is_shared_scan = [](const LogicalNode& s) {
        return s.expr.operation == LO::kScan && !s.sample_barrier &&
               s.relations.size() == 1 &&
               !(s.expr.demand_guard && *s.expr.demand_guard);
      };
      const auto eq0 = rd::MatchColEq(*j0.expr.predicate);
      const auto eq1 = rd::MatchColEq(*j1.expr.predicate);
      const bool can_shrink = rg::all_of(ancestors, [](const AntiAncestor& af) {
        const LO aop = af.node->expr.operation;
        return rd::OneOf(aop, LO::kSelection, LO::kProjection, LO::kAggregation,
                         LO::kSort, LO::kTopN, LO::kDistinct, LO::kLimit,
                         LO::kWindow, LO::kUnnest, LO::kSample,
                         LO::kCteProducer, LO::kCteAnchor) ||
               rd::IsSetOp(aop);
      });
      if (eq0 && eq1 && can_shrink) {
        const auto split_eq =
            [](const std::pair<Col, Col>& eq, const Str& srel,
               const StrSet& brels) -> std::optional<std::pair<Col, Col>> {
          if (eq.second.schema == srel && brels.contains(eq.first.schema)) {
            return std::pair{eq.first, eq.second};
          }
          if (eq.first.schema == srel && brels.contains(eq.second.schema)) {
            return std::pair{eq.second, eq.first};
          }
          return std::nullopt;
        };
        for (size_t si0 : {size_t{1}, size_t{0}}) {
          for (size_t si1 : {size_t{1}, size_t{0}}) {
            const LogicalNode& s0 = *j0.kids[si0];
            const LogicalNode& s1 = *j1.kids[si1];
            const LogicalNode& b0 = *j0.kids[1U - si0];
            const LogicalNode& b1 = *j1.kids[1U - si1];
            if (!is_shared_scan(s0) || !is_shared_scan(s1)) {
              continue;
            }
            const Str p0 = ResolvePhysicalTableName(m, s0, s0.relations[0]);
            const Str p1 = ResolvePhysicalTableName(m, s1, s1.relations[0]);
            const bool same_filter =
                (!s0.scan_filter && !s1.scan_filter) ||
                (s0.scan_filter && s1.scan_filter &&
                 rd::ExpressionIdentity(s0.scan_filter) ==
                     rd::ExpressionIdentity(s1.scan_filter));
            if (p0.empty() || !IdentifierEquals(p0, p1) || !same_filter) {
              continue;
            }
            const Str& r0 = s0.relations[0];
            const Str& r1 = s1.relations[0];
            const StrSet b0_rels = rd::RelSet(b0.relations);
            const StrSet b1_rels = rd::RelSet(b1.relations);
            const auto sp0 = split_eq(*eq0, r0, b0_rels);
            const auto sp1 = split_eq(*eq1, r1, b1_rels);
            if (!sp0 || !sp1 ||
                !IdentifierEquals(sp0->second.name, sp1->second.name) ||
                !IdentifierEquals(sp0->first.name, sp1->first.name) ||
                b0_rels.contains(r0) || b1_rels.contains(r0)) {
              continue;
            }
            // If both branches are wrapped in projections, verify every target
            // maps identically to either the shared scan or the varying side.
            if (both_proj) {
              const auto& tl0 = node->kids[0]->expr.target_list;
              const auto& tl1 = node->kids[1]->expr.target_list;
              bool proj_match = true;
              for (size_t ti = 0; ti < tl0.size(); ++ti) {
                const Col& c0 = rd::ColOf(tl0[ti].expression);
                const Col& c1 = rd::ColOf(tl1[ti].expression);
                const bool c0_s = (c0.schema == r0);
                const bool c1_s = (c1.schema == r1);
                const bool c0_b = !c0_s && b0_rels.contains(c0.schema);
                const bool c1_b = !c1_s && b1_rels.contains(c1.schema);
                if (!IdentifierEquals(c0.name, c1.name) ||
                    !((c0_s && c1_s) || (c0_b && c1_b))) {
                  proj_match = false;
                  break;
                }
              }
              if (!proj_match) {
                continue;
              }
              // Varying sides must have identical physical table / schema so
              // UNION ALL preserves column positions for the outer projection.
              if (b0.expr.operation != LO::kScan ||
                  b1.expr.operation != LO::kScan || b0.relations.size() != 1 ||
                  b1.relations.size() != 1) {
                continue;
              }
              const Str bp0 = ResolvePhysicalTableName(m, b0, b0.relations[0]);
              const Str bp1 = ResolvePhysicalTableName(m, b1, b1.relations[0]);
              if (bp0.empty() || !IdentifierEquals(bp0, bp1)) {
                continue;
              }
            }
            const StrVec union_rels = rd::UnionRels(b0.relations, b1.relations);
            if (!rd::RelsDisjoint(union_rels, s0.relations)) {
              continue;
            }
            std::vector<NodePtr> ukids;
            ukids.push_back(std::move(j0.kids[1U - si0]));
            ukids.push_back(std::move(j1.kids[1U - si1]));
            NodePtr ua = MakeLogicalNode(LE{.operation = LO::kUnionAll},
                                         std::move(ukids), union_rels,
                                         "join_factor_union_all:");
            NodePtr shared = std::move(j0.kids[si0]);
            const StrVec new_rels =
                rd::UnionRels(union_rels, shared->relations);
            std::vector<NodePtr> jkids;
            jkids.push_back(std::move(ua));
            jkids.push_back(std::move(shared));
            const bool bl = node->branch_local;
            const bool sb = node->sample_barrier;
            NodePtr fact =
                MakeLogicalNode(LE{.operation = LO::kJoin,
                                   .predicate = BinaryExpressionExp(
                                       ColumnValueExp(sp0->first), BO::kEquals,
                                       ColumnValueExp(sp0->second)),
                                   .join_type = 0},
                                std::move(jkids), new_rels, "join_factorized:");
            if (both_proj) {
              NodePtr pwrap = std::move(node->kids[0]);
              pwrap->kids[0] = std::move(fact);
              pwrap->relations = new_rels;
              pwrap->is_base_group = false;
              node = std::move(pwrap);
            } else {
              node = std::move(fact);
            }
            PropagateFlags(*node, bl, sb);
            for (size_t ai = ancestors.size(); ai-- > 0;) {
              LogicalNode& an = *ancestors[ai].node;
              const LO aop = an.expr.operation;
              if (aop == LO::kCteAnchor) {
                if (ancestors[ai].child_idx == 0) {
                  break;
                }
                an.relations = an.kids[1]->relations;
              } else if (rd::IsSetOp(aop)) {
                StrVec u;
                for (const auto& ak : an.kids) {
                  u = rd::UnionRels(u, ak->relations);
                }
                an.relations = std::move(u);
              } else if (!an.kids.empty()) {
                an.relations = an.kids[0]->relations;
              }
              an.is_base_group = false;
            }
            return rw + 1;
          }
        }
      }
    }
  }

  // setop_empty_simplification + setop_empty_identity
  if (!sample_safe && rd::IsSetOp(node->expr.operation) &&
      node->kids.size() >= 2) {
    const LO sop = node->expr.operation;
    const auto is_empty = [](const NodePtr& k) {
      return k->expr.operation == LO::kEmpty;
    };
    if (rd::OneOf(sop, LO::kIntersect, LO::kIntersectAll)) {
      if (rg::any_of(node->kids, is_empty) && KidsSafeToDrop(m, *node)) {
        node = MakeEmpty(std::move(node));
        return rw + 1;
      }
    } else if (rd::OneOf(sop, LO::kExcept, LO::kExceptAll)) {
      if (is_empty(node->kids.front()) && KidsSafeToDrop(m, *node)) {
        node = MakeEmpty(std::move(node));
        return rw + 1;
      }
      // Drop only empty RHS branches so A EXCEPT B EXCEPT EMPTY becomes
      // A EXCEPT B rather than discarding B.
      StrVec srels = node->kids.front()->relations;
      size_t keep_cnt = 1;
      for (size_t i = 1; i < node->kids.size(); ++i) {
        if (!is_empty(node->kids[i])) {
          ++keep_cnt;
          srels = rd::UnionRels(srels, node->kids[i]->relations);
        }
      }
      if (keep_cnt < node->kids.size() && srels == node->relations) {
        std::vector<NodePtr> surv;
        surv.reserve(keep_cnt);
        surv.push_back(std::move(node->kids.front()));
        for (size_t i = 1; i < node->kids.size(); ++i) {
          if (!is_empty(node->kids[i])) {
            surv.push_back(std::move(node->kids[i]));
          }
        }
        const bool bl = node->branch_local;
        const bool sb = node->sample_barrier;
        if (surv.size() == 1) {
          node = sop == LO::kExceptAll
                     ? std::move(surv[0])
                     : MakeUnaryLogicalNode(LE{.operation = LO::kDistinct},
                                            std::move(surv[0]),
                                            "setop-empty-distinct");
          PropagateFlags(*node, bl, sb);
        } else {
          node->kids = std::move(surv);
          node->is_base_group = false;
        }
        return rw + 1;
      }
    } else if (rd::OneOf(sop, LO::kUnion, LO::kUnionAll) &&
               rg::any_of(node->kids, is_empty)) {
      StrVec srels;
      size_t keep_cnt = 0;
      for (const auto& k : node->kids) {
        if (!is_empty(k)) {
          ++keep_cnt;
          srels = rd::UnionRels(srels, k->relations);
        }
      }
      if (keep_cnt == 0) {
        node = MakeEmpty(std::move(node));
        return rw + 1;
      }
      const bool rels_match = (srels == node->relations);
      const bool can_shrink_ancestors =
          !rels_match && rg::all_of(ancestors, [](const AntiAncestor& af) {
            const LO aop = af.node->expr.operation;
            return rd::OneOf(aop, LO::kSelection, LO::kProjection,
                             LO::kAggregation, LO::kSort, LO::kTopN,
                             LO::kDistinct, LO::kLimit, LO::kWindow,
                             LO::kUnnest, LO::kSample, LO::kCteProducer,
                             LO::kCteAnchor, LO::kJoin, LO::kOuterJoin,
                             LO::kCrossJoin, LO::kSemiJoin, LO::kAntiJoin) ||
                   rd::IsSetOp(aop);
          });
      const bool first_survived = !is_empty(node->kids.front());
      const bool schema_ok =
          first_survived || node->expr.output_schema.ColumnCount() == 0;
      if ((rels_match || can_shrink_ancestors) && schema_ok) {
        std::vector<NodePtr> surv;
        surv.reserve(keep_cnt);
        for (auto& k : node->kids) {
          if (!is_empty(k)) {
            surv.push_back(std::move(k));
          }
        }
        const bool bl = node->branch_local;
        const bool sb = node->sample_barrier;
        const auto refresh_ancestors = [&]() {
          if (rels_match) {
            return;
          }
          for (size_t i = ancestors.size(); i-- > 0;) {
            LogicalNode& an = *ancestors[i].node;
            const LO aop = an.expr.operation;
            if (aop == LO::kCteAnchor) {
              if (ancestors[i].child_idx == 0) {
                break;
              }
              an.relations = an.kids[1]->relations;
              an.is_base_group = false;
            } else if (rd::IsSetOp(aop) ||
                       rd::OneOf(aop, LO::kJoin, LO::kOuterJoin, LO::kCrossJoin,
                                 LO::kSemiJoin, LO::kAntiJoin)) {
              StrVec u;
              for (const auto& ak : an.kids) {
                u = rd::UnionRels(u, ak->relations);
              }
              an.relations = std::move(u);
              an.is_base_group = false;
            } else if (!an.kids.empty()) {
              an.relations = an.kids[0]->relations;
              an.is_base_group = false;
            }
          }
        };
        if (surv.size() == 1) {
          node = sop == LO::kUnionAll
                     ? std::move(surv[0])
                     : MakeUnaryLogicalNode(LE{.operation = LO::kDistinct},
                                            std::move(surv[0]),
                                            "setop-empty-distinct");
          PropagateFlags(*node, bl, sb);
          refresh_ancestors();
          return rw + 1;
        }
        if (sop == LO::kUnionAll) {
          node->kids = std::move(surv);
          node->relations = std::move(srels);
          node->is_base_group = false;
          refresh_ancestors();
          ++rw;
        } else {
          NodePtr ua = MakeLogicalNode(
              LE{.operation = LO::kUnionAll,
                 .output_schema = std::move(node->expr.output_schema)},
              std::move(surv), std::move(srels), "setop-empty-union-all:");
          node = MakeUnaryLogicalNode(LE{.operation = LO::kDistinct},
                                      std::move(ua), "setop-empty-distinct");
          PropagateFlags(*node, bl, sb);
          refresh_ancestors();
          return rw + 1;
        }
      }
    }
  }

  // values_fold_into_union
  if (node->expr.operation == LO::kUnionAll && node->kids.size() >= 2 &&
      rg::all_of(node->kids, [](const NodePtr& k) {
        return k->expr.operation == LO::kValues;
      })) {
    std::vector<Row> folded;
    folded.reserve(node->kids.size());
    Schema fsch = node->kids[0]->expr.output_schema;
    const size_t w = fsch.ColumnCount();
    bool ok = true;
    for (const NodePtr& k : node->kids) {
      const auto& rows = k->expr.ValuesRows();
      if (k->expr.output_schema.ColumnCount() != w || rows.size() != 1) {
        ok = false;
        break;
      }
      for (size_t c = 0; c < w; ++c) {
        const Value* vp = c < rows[0].Count() ? &rows[0][c] : nullptr;
        if (!rd::ValuesColumnCompatible(k->expr.output_schema.GetColumn(c),
                                        fsch.GetColumn(c), vp)) {
          ok = false;
          break;
        }
      }
      if (!ok) {
        break;
      }
      folded.push_back(rows[0]);
    }
    if (ok) {
      node->expr.operation = LO::kValues;
      node->expr.shared_values.reset();
      node->expr.values = std::move(folded);
      node->expr.output_schema = std::move(fsch);
      node->kids.clear();
      node->is_base_group = false;
      return rw + 1;
    }
  }

  // constant_unnest_to_values
  if (node->expr.operation == LO::kUnnest && node->kids.size() == 1 &&
      node->expr.join_type == 0 &&
      node->kids[0]->expr.operation == LO::kDummyScan &&
      rd::HasPred(node->expr) &&
      !ContainsParameterSlot(*node->expr.predicate)) {
    const Expr& pred = *node->expr.predicate;
    const TT pt = pred->Type();
    bool ok_shape = false;
    if (pt == TT::kConstantValue) {
      ok_shape = true;
    } else if (pt == TT::kFunctionCallExp &&
               IdentifierEquals("GENERATE_SERIES",
                                pred->AsFunctionCallExpression().FuncName())) {
      // Bound output cardinality and require pure constant scalar args BEFORE
      // TryEvaluate to prevent plan-time OOM or freezing volatile calls.
      ok_shape = GenerateSeriesWithinThreshold(pred->AsFunctionCallExpression(),
                                               kConstantUnnestValuesThreshold);
    } else if (pt == TT::kArrayExp) {
      const auto kids = ExpressionChildren(pred);
      ok_shape = kids.size() <= kConstantUnnestValuesThreshold &&
                 rg::all_of(kids, rd::IsConst);
    }
    if (ok_shape) {
      const StatusOr<Value> eval = pred->TryEvaluate(Row(), Schema());
      if (eval.HasValue() && eval.Value().IsArray() &&
          eval.Value().ArrayElements().size() <=
              kConstantUnnestValuesThreshold &&
          rg::none_of(eval.Value().ArrayElements(),
                      [](const Value& v) { return v.IsArray(); })) {
        const auto& elems = eval.Value().ArrayElements();
        const bool with_off = !node->expr.offset_alias.empty();
        const Str rel = node->expr.unnest_alias.empty()
                            ? "unnest"
                            : node->expr.unnest_alias;
        Schema sec = node->expr.output_schema;
        bool schema_ok = false;
        if (sec.ColumnCount() == (with_off ? 2U : 1U)) {
          schema_ok = true;
          for (size_t i = 0; i < sec.ColumnCount(); ++i) {
            if (!IdentifierEquals(sec.GetColumn(i).Name().schema, rel)) {
              schema_ok = false;
              break;
            }
          }
        } else if (sec.ColumnCount() == 0) {
          const auto it =
              rg::find_if(elems, [](const Value& v) { return !v.IsNull(); });
          std::vector<Column> cols{
              Column(Col(rel, rel), it != elems.end() ? it->type : VT::kNull)};
          if (with_off) {
            cols.emplace_back(Col(rel, node->expr.offset_alias), VT::kInt64);
          }
          sec = Schema(rel, std::move(cols));
          schema_ok = true;
        }
        if (schema_ok) {
          std::vector<Row> folded;
          folded.reserve(elems.size());
          for (size_t i = 0; i < elems.size(); ++i) {
            folded.emplace_back(
                with_off ? Row({elems[i], Value(static_cast<int64_t>(i))})
                         : Row({elems[i]}));
          }
          node->expr = LE{.operation = LO::kValues,
                          .values = std::move(folded),
                          .output_schema = std::move(sec)};
          node->kids.clear();
          node->is_base_group = false;
          return rw + 1;
        }
      }
    }
  }

  // recursive_termination_predicate_pushdown
  if (node->expr.operation == LO::kSelection && node->kids.size() == 1 &&
      rd::HasPred(node->expr) &&
      node->kids[0]->expr.operation == LO::kRecursiveCte &&
      node->kids[0]->kids.empty() && node->kids[0]->expr.depth_spec) {
    const LE& cte = node->kids[0]->expr;
    const RecursiveDepthSpec& spec = *cte.depth_spec;
    int64_t lo = spec.lower, hi = spec.upper;
    bool empty_range = (lo > hi || hi < 0);
    bool any_depth = false;
    std::vector<Expr> rem;
    const auto conjs = SplitConjuncts(*node->expr.predicate);
    rem.reserve(conjs.size());
    for (const Expr& c : conjs) {
      bool is_depth = false;
      if (c && c->Type() == TT::kBinaryExp && !ContainsParameterSlot(c)) {
        const auto& bin = c->AsBinaryExpression();
        const bool l = rd::IsCol(bin.Left()) && rd::IsConst(bin.Right());
        const bool r = !l && rd::IsCol(bin.Right()) && rd::IsConst(bin.Left());
        if (l || r) {
          const Col& col = rd::ColOf(l ? bin.Left() : bin.Right());
          const Value& val = rd::ValOf(l ? bin.Right() : bin.Left());
          const BO bop = l ? bin.Op() : FlipComparison(bin.Op());
          if ((rd::IsRangeCmp(bop) || bop == BO::kEquals) &&
              IdentifierEquals(col.name, spec.column) &&
              (col.schema.empty() ||
               IdentifierEquals(col.schema, cte.cte_name)) &&
              !val.IsNull() && val.type == VT::kInt64 && !val.IsUnsigned()) {
            is_depth = true;
            any_depth = true;
            const int64_t n = val.value.int_value;
            if (bop == BO::kEquals) {
              lo = std::max(lo, n);
              hi = std::min(hi, n);
            } else {
              const bool is_lt =
                  rd::OneOf(bop, BO::kLessThan, BO::kLessThanEquals);
              const bool strict =
                  rd::OneOf(bop, BO::kLessThan, BO::kGreaterThan);
              const int64_t lim = is_lt ? std::numeric_limits<int64_t>::min()
                                        : std::numeric_limits<int64_t>::max();
              if (strict && n == lim) {
                empty_range = true;
              } else {
                const int64_t b = strict ? (is_lt ? n - 1 : n + 1) : n;
                if (is_lt) {
                  hi = std::min(hi, b);
                } else {
                  lo = std::max(lo, b);
                }
              }
            }
            if (lo > hi || hi < 0) {
              empty_range = true;
            }
          }
        }
      }
      if (!is_depth) {
        rem.push_back(c);
      }
    }
    const bool rem_safe = rg::all_of(
        rem, [&](const Expr& e) { return rd::SafePlannerExpression(m, e); });
    if (any_depth && rem_safe && (empty_range || (lo <= hi && hi >= 0))) {
      const RecursiveDepthSpec next_spec =
          empty_range ? RecursiveDepthSpec{.column = spec.column,
                                           .lower = 1,
                                           .upper = 0}
                      : RecursiveDepthSpec{
                            .column = spec.column, .lower = lo, .upper = hi};
      if (rem.empty()) {
        const bool bl = node->branch_local;
        const bool sb = node->sample_barrier;
        NodePtr cn = std::move(node->kids[0]);
        cn->expr.depth_spec = next_spec;
        cn->is_base_group = false;
        PropagateFlags(*cn, bl, sb);
        node = std::move(cn);
        return rw + 1;
      }
      node->kids[0]->expr.depth_spec = next_spec;
      node->kids[0]->is_base_group = false;
      node->expr.predicate = rd::Canon(rem);
      node->is_base_group = false;
      return rw + 1;
    }
  }

  // Reverse-topological Orca CTE RBO (dead prune, 1-ref inline, column prune,
  // safe disjunctive predicate pushdown).
  if (node->expr.operation == LO::kCteAnchor) {
    rw += OptimizeCteAnchorNode(m, ancestors, node, state, cte_registry);
  }
  return rw;
}

// ============================================================================
// Top-down required-column pruning (R2-P1-25)
// ============================================================================

struct RequiredCols {
  bool need_all{false};
  // Lowercased bare column names (e.g. "a" from `a` or `a.field`).
  StrSet bare{};
  // Lowercased qualified names (e.g. "t.a" from `t.a` or `t.a.field`).
  StrSet qualified{};
  // Lowercased column-name suffixes of entries in `qualified`.
  StrSet qualified_names{};

  static RequiredCols All() { return RequiredCols{.need_all = true}; }
  static RequiredCols None() { return RequiredCols{}; }

  void MarkAll() {
    need_all = true;
    bare.clear();
    qualified.clear();
    qualified_names.clear();
  }

  void AddBare(Str name_low) {
    if (!need_all && !name_low.empty()) {
      bare.insert(std::move(name_low));
    }
  }

  void AddQualified(const Str& qual_low, const Str& name_low) {
    if (!need_all && !qual_low.empty() && !name_low.empty()) {
      qualified.insert(qual_low + "." + name_low);
      qualified_names.insert(name_low);
    }
  }

  void MergeFrom(const RequiredCols& o) {
    if (need_all) {
      return;
    }
    if (o.need_all) {
      MarkAll();
      return;
    }
    bare.insert(o.bare.begin(), o.bare.end());
    qualified.insert(o.qualified.begin(), o.qualified.end());
    qualified_names.insert(o.qualified_names.begin(), o.qualified_names.end());
  }

  [[nodiscard]] bool MentionsDollarCol() const {
    const auto has_pfx = [](const Str& s) { return s.starts_with("$col"); };
    return rg::any_of(bare, has_pfx) || rg::any_of(qualified_names, has_pfx);
  }
};

constexpr size_t kMaxColPruneDepth = 256;

bool IsUnqualifiedCountStar(const Expr& e) {
  return e != nullptr && rd::IsCol(e) && rd::ColOf(e).schema.empty() &&
         rd::ColOf(e).name == "*";
}

void AddRequiredExpr(const Expr& e, const StrSet& known_quals,
                     RequiredCols* req, size_t depth = 0);

bool HasNonCountStar(const Expr& e) {
  if (!e) {
    return false;
  }
  RequiredCols tmp;
  const StrSet empty_quals;
  AddRequiredExpr(e, empty_quals, &tmp, 0);
  return tmp.need_all;
}

void CollectVisibleQualifiersRec(  // NOLINT(misc-no-recursion)
    const LogicalNode& n, StrSet* out, size_t depth) {
  if (depth > 64) {
    return;
  }
  const auto add_low = [&](SV s) {
    if (!s.empty()) {
      out->insert(AsciiToLower(s));
    }
  };
  for (const Str& r : n.relations) {
    add_low(r);
  }
  const LE& e = n.expr;
  add_low(e.table);
  add_low(e.cte_name);
  add_low(e.unnest_alias);
  add_low(e.offset_alias);
  add_low(e.mark_column.schema);
  add_low(e.output_schema.Name());
  if (e.operation == LO::kCteAnchor) {
    if (n.kids.size() == 2 && n.kids[1]) {
      CollectVisibleQualifiersRec(*n.kids[1], out, depth + 1);
    }
    return;
  }
  if (e.operation == LO::kCteConsumer && n.kids.size() == 1) {
    return;
  }
  for (const NodePtr& k : n.kids) {
    if (k) {
      CollectVisibleQualifiersRec(*k, out, depth + 1);
    }
  }
}

StrSet CollectVisibleQualifiers(const LogicalNode& n) {
  StrSet out;
  CollectVisibleQualifiersRec(n, &out, 0);
  return out;
}

StrSet CollectConsumerAliasesLower(const LogicalNode& n) {
  StrSet out;
  if (!n.expr.table.empty()) {
    out.insert(AsciiToLower(n.expr.table));
  }
  if (n.relations.size() == 1 && !n.relations[0].empty()) {
    out.insert(AsciiToLower(n.relations[0]));
  }
  if (!n.expr.cte_name.empty()) {
    out.insert(AsciiToLower(n.expr.cte_name));
  }
  return out;
}

void AddRequiredCol(const Col& c, const StrSet& known_quals,
                    RequiredCols* req) {
  if (req->need_all) {
    return;
  }
  if (c.name.empty() || c.name == "*" || c.schema == "*" ||
      c.name.find('*') != Str::npos || c.schema.find('*') != Str::npos) {
    req->MarkAll();
    return;
  }
  const size_t ndot = c.name.find('.');
  const Str lead =
      AsciiToLower(ndot == Str::npos ? SV(c.name) : SV(c.name).substr(0, ndot));
  if (lead.empty() || lead == "*") {
    req->MarkAll();
    return;
  }
  if (c.schema.empty()) {
    req->AddBare(lead);
    return;
  }
  const Str sc_low = AsciiToLower(c.schema);
  if (const size_t sdot = sc_low.find('.'); sdot != Str::npos) {
    const Str head = sc_low.substr(0, sdot);
    const Str rest = sc_low.substr(sdot + 1);
    const size_t sdot2 = rest.find('.');
    const Str top = sdot2 == Str::npos ? rest : rest.substr(0, sdot2);
    if (head.empty() || head == "*" || top.empty() || top == "*") {
      req->MarkAll();
      return;
    }
    req->AddQualified(head, top);
    if (!known_quals.contains(head)) {
      req->AddBare(head);
    }
    return;
  }
  req->AddQualified(sc_low, lead);
  if (!known_quals.contains(sc_low)) {
    req->AddBare(sc_low);
  }
}

void AddRequiredExpr(const Expr& e, const StrSet& known_quals,
                     RequiredCols* req,  // NOLINT(misc-no-recursion)
                     size_t depth) {
  if (!e || req->need_all) {
    return;
  }
  if (depth > kMaxColPruneDepth) {
    req->MarkAll();
    return;
  }
  const TT tt = e->Type();
  if (tt == TT::kQueryExp || tt == TT::kLambdaExp) {
    req->MarkAll();
    return;
  }
  if (tt == TT::kColumnValue) {
    AddRequiredCol(rd::ColOf(e), known_quals, req);
    return;
  }
  if (tt == TT::kAggregateExp) {
    const auto& a = e->AsAggregateExpression();
    const bool count_star = a.GetType() == AT::kCount && !a.Distinct() &&
                            IsUnqualifiedCountStar(a.Child());
    if (!count_star) {
      AddRequiredExpr(a.Child(), known_quals, req, depth + 1);
    }
    AddRequiredExpr(a.HavingCondition(), known_quals, req, depth + 1);
    AddRequiredExpr(a.WhereFilter(), known_quals, req, depth + 1);
    AddRequiredExpr(a.SecondaryArg(), known_quals, req, depth + 1);
    for (const Expr& x : a.TrailingArgs()) {
      AddRequiredExpr(x, known_quals, req, depth + 1);
    }
    for (const Expr& x : a.InnerGroupBy()) {
      AddRequiredExpr(x, known_quals, req, depth + 1);
    }
    for (const auto& o : a.InnerOrderBy()) {
      AddRequiredExpr(o.expression, known_quals, req, depth + 1);
    }
    return;
  }
  if (tt == TT::kWindowFunctionExp) {
    const auto& w = e->AsWindowFunctionCallExpression();
    const bool count_star = AsciiToUpper(w.function) == "COUNT" &&
                            !w.distinct && w.args.size() == 1 &&
                            IsUnqualifiedCountStar(w.args[0]);
    if (!count_star) {
      for (const Expr& arg : w.args) {
        AddRequiredExpr(arg, known_quals, req, depth + 1);
      }
    }
    AddRequiredExpr(w.where_filter, known_quals, req, depth + 1);
    AddRequiredExpr(w.frame_start.offset, known_quals, req, depth + 1);
    AddRequiredExpr(w.frame_end.offset, known_quals, req, depth + 1);
    for (const Expr& p : w.partition_by) {
      AddRequiredExpr(p, known_quals, req, depth + 1);
    }
    for (const auto& o : w.order_by) {
      AddRequiredExpr(o.expression, known_quals, req, depth + 1);
    }
    for (const auto& o : w.inner_order_by) {
      AddRequiredExpr(o.expression, known_quals, req, depth + 1);
    }
    return;
  }
  for (const Expr& ch : ExpressionChildren(e)) {
    AddRequiredExpr(ch, known_quals, req, depth + 1);
    if (req->need_all) {
      return;
    }
  }
}

void AddNodeLocalGuardExprs(const LogicalNode& n, const StrSet& known_quals,
                            RequiredCols* req) {
  AddRequiredExpr(n.scan_filter, known_quals, req);
  if (rd::HasPred(n.expr)) {
    AddRequiredExpr(*n.expr.predicate, known_quals, req);
  }
  if (n.expr.demand_guard) {
    AddRequiredExpr(*n.expr.demand_guard, known_quals, req);
  }
}

void CollectSubtreeColumnRefs(  // NOLINT(misc-no-recursion)
    const LogicalNode& n, RequiredCols* req, size_t depth = 0) {
  if (req->need_all) {
    return;
  }
  if (depth > kMaxColPruneDepth || n.sample_barrier ||
      n.expr.relational_statement != nullptr) {
    req->MarkAll();
    return;
  }
  const LO op = n.expr.operation;
  if (rd::OneOf(op, LO::kDerivedPlan, LO::kVectorSearch, LO::kRecursiveCte,
                LO::kSample, LO::kApply, LO::kCteConsumer)) {
    req->MarkAll();
    return;
  }
  const StrSet empty_quals;
  AddNodeLocalGuardExprs(n, empty_quals, req);
  for (const NE& t : n.expr.target_list) {
    AddRequiredExpr(t.expression, empty_quals, req);
  }
  for (const Expr& g : n.expr.grouping_sets) {
    AddRequiredExpr(g, empty_quals, req);
  }
  for (const Expr& p : n.expr.partition_by) {
    AddRequiredExpr(p, empty_quals, req);
  }
  for (const Col& cc : n.expr.correlated_columns) {
    AddRequiredCol(cc, empty_quals, req);
  }
  for (const NodePtr& k : n.kids) {
    if (k) {
      CollectSubtreeColumnRefs(*k, req, depth + 1);
      if (req->need_all) {
        return;
      }
    }
  }
}

struct TargetCands {
  // Lowercased (qualifier, name) pairs that may refer to this output slot.
  std::vector<std::pair<Str, Str>> pairs{};
  // True when `t.name.empty()` and `t.expression` is an unqualified column,
  // whose runtime qualifier is inherited from the child schema.
  bool bare_unaliased_col{false};
  bool force_keep{false};

  void AddPair(Str q_low, Str n_low) {
    if (n_low.empty() || n_low == "*" || q_low == "*" ||
        n_low.find('*') != Str::npos || n_low.find('.') != Str::npos ||
        q_low.find('*') != Str::npos) {
      force_keep = true;
      return;
    }
    for (const auto& [eq, en] : pairs) {
      if (eq == q_low && en == n_low) {
        return;
      }
    }
    pairs.emplace_back(std::move(q_low), std::move(n_low));
  }

  [[nodiscard]] bool MatchesBare(const Str& b_low) const {
    return rg::any_of(pairs, [&](const auto& p) { return p.second == b_low; });
  }

  [[nodiscard]] bool MatchesQualified(const Str& q_low,
                                      const Str& n_low) const {
    return rg::any_of(pairs, [&](const auto& p) {
      if (p.second != n_low) {
        return false;
      }
      return p.first == q_low || (bare_unaliased_col && p.first.empty());
    });
  }
};

void AddSchemaColToCands(const Column* sc_col, const Str& sc_name_low,
                         TargetCands* out) {
  if (sc_col == nullptr) {
    return;
  }
  const Col& sn = sc_col->Name();
  if (sn.name.empty()) {
    return;
  }
  const Str sq = AsciiToLower(sn.schema);
  const Str snm = AsciiToLower(sn.name);
  out->AddPair(sq, snm);
  if (sq.empty() && !sc_name_low.empty()) {
    out->AddPair(sc_name_low, snm);
  }
}

TargetCands BuildNamedTargetCands(const NE& t, size_t idx, const Column* sc_col,
                                  const Str& sc_name_low) {
  TargetCands out;
  if (!t.name.empty()) {
    const Col cn(t.name);
    out.AddPair(AsciiToLower(cn.schema), AsciiToLower(cn.name));
    if (rd::IsCol(t.expression)) {
      const Col& ec = rd::ColOf(t.expression);
      if (cn.schema.empty() && !ec.schema.empty() &&
          IdentifierEquals(cn.name, ec.name)) {
        out.AddPair(AsciiToLower(ec.schema), AsciiToLower(ec.name));
      }
    }
  } else if (rd::IsCol(t.expression)) {
    const Col& ec = rd::ColOf(t.expression);
    const Str eq = AsciiToLower(ec.schema);
    out.AddPair(eq, AsciiToLower(ec.name));
    if (eq.empty()) {
      out.bare_unaliased_col = true;
    }
  } else {
    out.AddPair("", "$col" + std::to_string(idx));
  }
  AddSchemaColToCands(sc_col, sc_name_low, &out);
  return out;
}

// Returns false (fail closed) if any required name is ambiguous (>= 2 matching
// slots) or if `require_all_matched` is true and a required name matches 0.
bool MatchRequiredAgainstSlots(const std::vector<TargetCands>& slots,
                               const RequiredCols& req,
                               bool require_all_matched,
                               std::vector<bool>* matched_out) {
  if (req.need_all) {
    return false;
  }
  for (const Str& b : req.bare) {
    size_t hits = 0;
    size_t last = 0;
    for (size_t i = 0; i < slots.size(); ++i) {
      if (slots[i].MatchesBare(b)) {
        ++hits;
        last = i;
        if (hits >= 2) {
          return false;
        }
      }
    }
    if (hits == 1 && matched_out != nullptr && last < matched_out->size()) {
      (*matched_out)[last] = true;
    } else if (hits == 0 && require_all_matched) {
      return false;
    }
  }
  for (const Str& qn : req.qualified) {
    const size_t dot = qn.find('.');
    if (dot == Str::npos || dot == 0 || dot + 1 >= qn.size()) {
      return false;
    }
    const Str rq = qn.substr(0, dot);
    const Str rn = qn.substr(dot + 1);
    size_t hits = 0;
    size_t last = 0;
    for (size_t i = 0; i < slots.size(); ++i) {
      if (slots[i].MatchesQualified(rq, rn)) {
        ++hits;
        last = i;
        if (hits >= 2) {
          return false;
        }
      }
    }
    if (hits == 1 && matched_out != nullptr && last < matched_out->size()) {
      (*matched_out)[last] = true;
    } else if (hits == 0 && require_all_matched) {
      return false;
    }
  }
  return true;
}

bool HasAnonComputedTarget(const TVec& targets) {
  return rg::any_of(targets, [](const NE& t) {
    return t.name.empty() && !rd::IsCol(t.expression);
  });
}

bool ProjTargetSafeToDrop(const Memo& m, const NE& t) {
  return t.expression != nullptr && !HasNonCountStar(t.expression) &&
         SafeMemoExpression(m, t.expression);
}

// `input` is the child of the kAggregation node that computes `t`. COUNT and
// ANY_VALUE accept every domain, so only MIN/MAX need a proven one.
bool AggTargetSafeToDrop(const Memo& m, const LogicalNode& input, const NE& t) {
  if (!t.expression || HasNonCountStar(t.expression)) {
    return false;
  }
  if (t.expression->Type() == TT::kAggregateExp) {
    const auto& a = t.expression->AsAggregateExpression();
    if (!rd::SimpleAgg(a) || a.GetNullHandling() != NullHandling::kDefault) {
      return false;
    }
    if (!rd::OneOf(a.GetType(), AT::kCount, AT::kMin, AT::kMax,
                   AT::kAnyValue)) {
      return false;
    }
    if (a.GetType() == AT::kCount && !a.Distinct() &&
        (!a.Child() || IsUnqualifiedCountStar(a.Child()))) {
      return true;
    }
    if (rd::OneOf(a.GetType(), AT::kMin, AT::kMax) &&
        !ExtremumCannotRaise(m, input, a.Child())) {
      return false;
    }
    return a.Child() != nullptr && SafeMemoExpression(m, a.Child());
  }
  if (rd::ContainsAggregate(t.expression)) {
    return false;
  }
  return SafeMemoExpression(m, t.expression);
}

Schema FilterSchemaByMask(const Schema& sc, const std::vector<bool>& keep) {
  std::vector<Column> cols;
  cols.reserve(keep.size());
  for (size_t i = 0; i < keep.size() && i < sc.ColumnCount(); ++i) {
    if (keep[i]) {
      cols.push_back(sc.GetColumn(i));
    }
  }
  return Schema(Str(sc.Name()), std::move(cols));
}

template <typename T>
std::vector<T> FilterVecByMask(const std::vector<T>& v,
                               const std::vector<bool>& keep) {
  std::vector<T> out;
  out.reserve(keep.size());
  for (size_t i = 0; i < keep.size() && i < v.size(); ++i) {
    if (keep[i]) {
      out.push_back(v[i]);
    }
  }
  return out;
}

// True when `n` produces an explicit, self-contained output list (projection,
// aggregation, or aligned union-all, optionally wrapped in unary/CTE
// pass-through nodes) so shrinking an inner child cannot silently alter `n`'s
// output schema without propagating `kept_mask`. When `expected_cols` is set,
// also checks that `n`'s output arity equals `*expected_cols`.
bool CanShrinkWrapperOutputSchema(  // NOLINT(misc-no-recursion)
    const LogicalNode& n, std::optional<size_t> expected_cols,
    size_t depth = 0) {
  if (depth > 64 || n.sample_barrier ||
      n.expr.relational_statement != nullptr) {
    return false;
  }
  const auto matches_cols = [&](size_t cnt) {
    return !expected_cols.has_value() || cnt == *expected_cols;
  };
  const LO op = n.expr.operation;
  if (op == LO::kProjection && n.kids.size() == 1 && n.kids[0] &&
      !n.expr.target_list.empty()) {
    const size_t nt = n.expr.target_list.size();
    return matches_cols(nt) && (n.expr.output_schema.ColumnCount() == 0 ||
                                n.expr.output_schema.ColumnCount() == nt);
  }
  if (op == LO::kAggregation && n.kids.size() == 1 && n.kids[0] &&
      !n.expr.target_list.empty()) {
    const auto& gkeys = n.expr.grouping_sets.empty() ? n.expr.partition_by
                                                     : n.expr.grouping_sets;
    const size_t total = gkeys.size() + n.expr.target_list.size();
    return matches_cols(total) && (n.expr.output_schema.ColumnCount() == 0 ||
                                   n.expr.output_schema.ColumnCount() == total);
  }
  if (op == LO::kUnionAll && n.kids.size() >= 2) {
    const size_t sc = n.expr.output_schema.ColumnCount();
    const std::optional<size_t> next_exp =
        sc > 0 ? std::optional<size_t>(sc) : expected_cols;
    return (sc == 0 || matches_cols(sc)) && n.kids[0] != nullptr &&
           CanShrinkWrapperOutputSchema(*n.kids[0], next_exp, depth + 1);
  }
  if (rd::OneOf(op, LO::kSelection, LO::kLimit, LO::kSort, LO::kTopN) &&
      n.kids.size() == 1 && n.kids[0]) {
    const size_t sc = n.expr.output_schema.ColumnCount();
    const std::optional<size_t> next_exp =
        sc > 0 ? std::optional<size_t>(sc) : expected_cols;
    return (sc == 0 || matches_cols(sc)) &&
           CanShrinkWrapperOutputSchema(*n.kids[0], next_exp, depth + 1);
  }
  if (op == LO::kCteAnchor && n.kids.size() == 2 && n.kids[1]) {
    return CanShrinkWrapperOutputSchema(*n.kids[1], expected_cols, depth + 1);
  }
  if (op == LO::kCteConsumer && n.kids.size() == 1 && n.kids[0]) {
    const size_t sc = n.expr.output_schema.ColumnCount();
    const std::optional<size_t> next_exp =
        sc > 0 ? std::optional<size_t>(sc) : expected_cols;
    return (sc == 0 || matches_cols(sc)) &&
           CanShrinkWrapperOutputSchema(*n.kids[0], next_exp, depth + 1);
  }
  return false;
}

RequiredCols TranslateConsumerReqToProducer(const RequiredCols& local_req,
                                            const StrSet& aliases) {
  if (local_req.need_all || aliases.empty()) {
    return RequiredCols::All();
  }
  RequiredCols out;
  for (const Str& b : local_req.bare) {
    out.AddBare(b);
  }
  for (const Str& qn : local_req.qualified) {
    const size_t dot = qn.find('.');
    if (dot == Str::npos || dot == 0 || dot + 1 >= qn.size()) {
      return RequiredCols::All();
    }
    const Str q = qn.substr(0, dot);
    const Str n = qn.substr(dot + 1);
    if (aliases.contains(q)) {
      out.AddBare(n);
    }
  }
  return out;
}

struct CteDemandEntry {
  RequiredCols demand{RequiredCols::None()};
  size_t seen_consumers{0};
};

using CteDemandScope = std::unordered_map<plan_ir::CteId, CteDemandEntry*>;

void MarkAllActiveCtesNeedAll(CteDemandScope* scope) {
  for (auto& [cid, entry] : *scope) {
    (void)cid;
    if (entry != nullptr) {
      entry->demand.MarkAll();
    }
  }
}

struct UnionBranchWrapperReq {
  LogicalNode* proj{nullptr};
  RequiredCols req{};
};

bool CollectUnionBranchPrunables(  // NOLINT(misc-no-recursion)
    LogicalNode& n, size_t ncols, std::vector<LogicalNode*>* projs,
    std::vector<LogicalNode*>* inner_unions,
    std::vector<LogicalNode*>* wrappers,
    std::vector<UnionBranchWrapperReq>* wrapper_reqs, RequiredCols wreq,
    size_t depth) {
  if (depth > 64 || n.sample_barrier ||
      n.expr.relational_statement != nullptr ||
      n.tag_hint.starts_with("or_union_branch:")) {
    return false;
  }
  const LO op = n.expr.operation;
  if (rd::OneOf(op, LO::kSelection, LO::kLimit, LO::kSort, LO::kTopN) &&
      n.kids.size() == 1 && n.kids[0] &&
      n.expr.output_schema.ColumnCount() == 0) {
    const StrSet known = CollectVisibleQualifiers(*n.kids[0]);
    AddNodeLocalGuardExprs(n, known, &wreq);
    for (const NE& t : n.expr.target_list) {
      AddRequiredExpr(t.expression, known, &wreq);
    }
    for (const Expr& p : n.expr.partition_by) {
      AddRequiredExpr(p, known, &wreq);
    }
    for (const Expr& g : n.expr.grouping_sets) {
      AddRequiredExpr(g, known, &wreq);
    }
    if (wreq.need_all) {
      return false;
    }
    wrappers->push_back(&n);
    return CollectUnionBranchPrunables(*n.kids[0], ncols, projs, inner_unions,
                                       wrappers, wrapper_reqs, std::move(wreq),
                                       depth + 1);
  }
  if (op == LO::kUnionAll && n.kids.size() >= 2 && wreq.bare.empty() &&
      wreq.qualified.empty() && !n.scan_filter && !rd::HasPred(n.expr) &&
      !n.expr.demand_guard &&
      (n.expr.output_schema.ColumnCount() == 0 ||
       n.expr.output_schema.ColumnCount() == ncols) &&
      (n.expr.target_list.empty() || n.expr.target_list.size() == ncols)) {
    inner_unions->push_back(&n);
    return rg::all_of(n.kids, [&](const NodePtr& k) {
      return k != nullptr && CollectUnionBranchPrunables(
                                 *k, ncols, projs, inner_unions, wrappers,
                                 wrapper_reqs, RequiredCols::None(), depth + 1);
    });
  }
  if (op == LO::kProjection && n.kids.size() == 1 && n.kids[0] &&
      !n.scan_filter && n.expr.target_list.size() == ncols &&
      (n.expr.output_schema.ColumnCount() == 0 ||
       n.expr.output_schema.ColumnCount() == ncols)) {
    projs->push_back(&n);
    if (!wreq.bare.empty() || !wreq.qualified.empty()) {
      wrapper_reqs->push_back(
          UnionBranchWrapperReq{.proj = &n, .req = std::move(wreq)});
    }
    return true;
  }
  return false;
}

std::vector<TargetCands> BuildProjectionSlotCands(const LE& e,
                                                  const Schema* eff_sc) {
  const bool has_sc =
      eff_sc != nullptr && eff_sc->ColumnCount() == e.target_list.size();
  const Str sc_name_low = has_sc ? AsciiToLower(eff_sc->Name()) : Str{};
  std::vector<TargetCands> slots;
  slots.reserve(e.target_list.size());
  for (size_t i = 0; i < e.target_list.size(); ++i) {
    const Column* sc_col = has_sc ? &eff_sc->GetColumn(i) : nullptr;
    slots.push_back(
        BuildNamedTargetCands(e.target_list[i], i, sc_col, sc_name_low));
  }
  return slots;
}

struct ColPruneResult {
  size_t rewrites{0};
  bool schema_changed{false};
  std::vector<bool> kept_mask{};
};

ColPruneResult PruneUnusedColumnsRec(  // NOLINT(misc-no-recursion)
    const Memo& m, NodePtr& node, const RequiredCols& req,
    const Schema* inherited_sc, CteDemandScope* cte_scope, size_t depth) {
  if (!node) {
    return {};
  }
  if (depth > kMaxColPruneDepth) {
    MarkAllActiveCtesNeedAll(cte_scope);
    return {};
  }
  LE& e = node->expr;
  const LO op = e.operation;

  const auto recurse_all_kids = [&]() -> ColPruneResult {
    size_t rw = 0;
    for (NodePtr& k : node->kids) {
      if (k) {
        rw += PruneUnusedColumnsRec(m, k, RequiredCols::All(), nullptr,
                                    cte_scope, depth + 1)
                  .rewrites;
      }
    }
    return {.rewrites = rw, .schema_changed = false};
  };

  if (e.relational_statement != nullptr) {
    if (op == LO::kApply) {
      MarkAllActiveCtesNeedAll(cte_scope);
    }
    return recurse_all_kids();
  }
  if (node->sample_barrier || op == LO::kSample) {
    return recurse_all_kids();
  }

  switch (op) {
    case LO::kScan:
    case LO::kValues:
    case LO::kDummyScan:
    case LO::kRecursiveCte:
    case LO::kDerivedPlan:
    case LO::kVectorSearch:
      return {};

    case LO::kEmpty:
    case LO::kSample:
      return recurse_all_kids();

    case LO::kCteConsumer: {
      const StrSet aliases = CollectConsumerAliasesLower(*node);
      RequiredCols local_req = req;
      AddNodeLocalGuardExprs(*node, aliases, &local_req);
      RequiredCols prod_req =
          TranslateConsumerReqToProducer(local_req, aliases);
      if (node->kids.empty()) {
        if (const auto it = cte_scope->find(e.cte_id);
            it != cte_scope->end() && it->second != nullptr) {
          it->second->demand.MergeFrom(prod_req);
          ++it->second->seen_consumers;
        }
        return {};
      }
      if (node->kids.size() != 1 || !node->kids[0]) {
        return recurse_all_kids();
      }
      const size_t sc_cnt = e.output_schema.ColumnCount();
      if (sc_cnt > 0 && !CanShrinkWrapperOutputSchema(*node->kids[0], sc_cnt)) {
        prod_req.MarkAll();
      }
      const Schema* pass_sc = sc_cnt > 0 ? &e.output_schema : nullptr;
      ColPruneResult cres = PruneUnusedColumnsRec(
          m, node->kids[0], prod_req, pass_sc, cte_scope, depth + 1);
      if (cres.schema_changed) {
        if (sc_cnt > 0) {
          e.output_schema =
              cres.kept_mask.size() == sc_cnt
                  ? FilterSchemaByMask(e.output_schema, cres.kept_mask)
                  : Schema{};
        }
        node->rbo_flags |= kRboCteColPruned;
        node->is_base_group = false;
      }
      return cres;
    }

    case LO::kCteAnchor: {
      if (node->kids.size() != 2 || !node->kids[0] || !node->kids[1]) {
        return recurse_all_kids();
      }
      const plan_ir::CteId cid = e.cte_id;
      std::vector<NodePtr*> consumers;
      CollectCteConsumerSlots(node->kids[1], cid, &consumers);
      const size_t expected_consumers = consumers.size();

      CteDemandEntry entry;
      CteDemandEntry* prev_entry = nullptr;
      bool had_prev = false;
      if (const auto it = cte_scope->find(cid); it != cte_scope->end()) {
        prev_entry = it->second;
        had_prev = true;
      }
      (*cte_scope)[cid] = &entry;
      ColPruneResult body_res = PruneUnusedColumnsRec(
          m, node->kids[1], req, inherited_sc, cte_scope, depth + 1);
      if (had_prev) {
        (*cte_scope)[cid] = prev_entry;
      } else {
        cte_scope->erase(cid);
      }

      LogicalNode& prod = *node->kids[0];
      if (prod.expr.operation != LO::kCteProducer || prod.kids.size() != 1 ||
          !prod.kids[0]) {
        const size_t prw =
            PruneUnusedColumnsRec(m, node->kids[0], RequiredCols::All(),
                                  nullptr, cte_scope, depth + 1)
                .rewrites;
        body_res.rewrites += prw;
        return body_res;
      }
      RequiredCols prod_req = entry.demand;
      bool cte_blocked = expected_consumers == 0 ||
                         entry.seen_consumers != expected_consumers ||
                         prod.sample_barrier ||
                         prod.expr.relational_statement != nullptr;
      Schema meta_sc_copy;
      if (const auto* meta = m.Ctes().Find(cid)) {
        if (meta->is_recursive || meta->has_sample) {
          cte_blocked = true;
        }
        if (meta->output_schema.ColumnCount() > 0) {
          meta_sc_copy = meta->output_schema;
        }
      }
      LogicalNode& prod_body = *prod.kids[0];
      const size_t prod_sc_cnt = prod.expr.output_schema.ColumnCount();
      const size_t ref_sc_cnt =
          prod_sc_cnt > 0 ? prod_sc_cnt : meta_sc_copy.ColumnCount();
      const std::optional<size_t> ref_sc_opt =
          ref_sc_cnt > 0 ? std::optional<size_t>(ref_sc_cnt) : std::nullopt;
      // Require an explicit fixed-output producer (projection/agg/union-all) so
      // an unprojected pass-through CTE (e.g. `kCteProducer(kCteConsumer(ia))`)
      // cannot silently lose columns when an outer CTE is narrowed without
      // setting `kRboCteColPruned` on this anchor.
      if (!CanShrinkWrapperOutputSchema(prod_body, ref_sc_opt)) {
        cte_blocked = true;
      }
      if (cte_blocked) {
        prod_req.MarkAll();
      }
      const Schema* prod_pass_sc =
          prod_sc_cnt > 0
              ? &prod.expr.output_schema
              : (meta_sc_copy.ColumnCount() > 0 ? &meta_sc_copy : nullptr);
      ColPruneResult prod_res = PruneUnusedColumnsRec(
          m, prod.kids[0], prod_req, prod_pass_sc, cte_scope, depth + 1);
      if (prod_res.schema_changed) {
        LogicalNode& new_body = *prod.kids[0];
        if (prod_sc_cnt > 0 && prod_res.kept_mask.size() == prod_sc_cnt) {
          prod.expr.output_schema =
              FilterSchemaByMask(prod.expr.output_schema, prod_res.kept_mask);
          if (new_body.expr.output_schema.ColumnCount() == 0) {
            new_body.expr.output_schema = prod.expr.output_schema;
          }
        } else if (meta_sc_copy.ColumnCount() > 0 &&
                   prod_res.kept_mask.size() == meta_sc_copy.ColumnCount()) {
          Schema filtered =
              FilterSchemaByMask(meta_sc_copy, prod_res.kept_mask);
          if (new_body.expr.output_schema.ColumnCount() == 0) {
            new_body.expr.output_schema = filtered;
          }
          prod.expr.output_schema = std::move(filtered);
        } else if (new_body.expr.output_schema.ColumnCount() > 0) {
          prod.expr.output_schema = new_body.expr.output_schema;
        } else {
          prod.expr.output_schema = Schema{};
        }
        prod.is_base_group = false;
        node->rbo_flags |= kRboCteColPruned;
        if (!prod_res.kept_mask.empty()) {
          std::vector<NodePtr*> live_consumers;
          CollectCteConsumerSlots(node->kids[1], cid, &live_consumers);
          for (NodePtr* cslot : live_consumers) {
            if (*cslot && (*cslot)->expr.output_schema.ColumnCount() ==
                              prod_res.kept_mask.size()) {
              (*cslot)->expr.output_schema = FilterSchemaByMask(
                  (*cslot)->expr.output_schema, prod_res.kept_mask);
              (*cslot)->is_base_group = false;
            }
          }
        }
      }
      body_res.rewrites += prod_res.rewrites;
      return body_res;
    }

    case LO::kCteProducer:
      return recurse_all_kids();

    case LO::kProjection: {
      if (node->kids.size() != 1 || !node->kids[0] || e.target_list.empty()) {
        return recurse_all_kids();
      }
      const size_t n = e.target_list.size();
      const size_t own_sc_cnt = e.output_schema.ColumnCount();
      const bool own_has_sc = own_sc_cnt == n;
      const bool own_sc_ok = own_sc_cnt == 0 || own_has_sc;
      const Schema* eff_sc =
          own_has_sc ? &e.output_schema
                     : ((own_sc_cnt == 0 && inherited_sc != nullptr &&
                         inherited_sc->ColumnCount() == n)
                            ? inherited_sc
                            : nullptr);
      const bool any_star = rg::any_of(e.target_list, [](const NE& t) {
        return !t.expression || HasNonCountStar(t.expression);
      });
      size_t rw = 0;
      bool self_changed = false;
      std::vector<bool> kept_mask;
      if (!req.need_all && n >= 2 && own_sc_ok && !any_star &&
          !(req.MentionsDollarCol() && HasAnonComputedTarget(e.target_list))) {
        const std::vector<TargetCands> slots =
            BuildProjectionSlotCands(e, eff_sc);
        std::vector<bool> keep(n, false);
        if (MatchRequiredAgainstSlots(slots, req,
                                      /*require_all_matched=*/false, &keep)) {
          size_t kept = 0;
          for (size_t i = 0; i < n; ++i) {
            if (slots[i].force_keep ||
                !ProjTargetSafeToDrop(m, e.target_list[i])) {
              keep[i] = true;
            }
            if (keep[i]) {
              ++kept;
            }
          }
          if (kept == 0) {
            keep[0] = true;
            kept = 1;
          }
          if (kept < n) {
            e.target_list = FilterVecByMask(e.target_list, keep);
            if (own_has_sc) {
              e.output_schema = FilterSchemaByMask(e.output_schema, keep);
            }
            node->is_base_group = false;
            rw += 1;
            self_changed = true;
            kept_mask = std::move(keep);
          }
        }
      }
      RequiredCols child_req =
          any_star ? RequiredCols::All() : RequiredCols::None();
      if (!child_req.need_all) {
        const StrSet known = CollectVisibleQualifiers(*node->kids[0]);
        AddNodeLocalGuardExprs(*node, known, &child_req);
        for (const NE& t : e.target_list) {
          AddRequiredExpr(t.expression, known, &child_req);
        }
      }
      const ColPruneResult cres = PruneUnusedColumnsRec(
          m, node->kids[0], child_req, nullptr, cte_scope, depth + 1);
      return {.rewrites = rw + cres.rewrites,
              .schema_changed = self_changed,
              .kept_mask = std::move(kept_mask)};
    }

    case LO::kSelection:
    case LO::kLimit:
    case LO::kSort:
    case LO::kTopN: {
      if (node->kids.size() != 1 || !node->kids[0]) {
        return recurse_all_kids();
      }
      const size_t sc_cnt = e.output_schema.ColumnCount();
      RequiredCols child_req = req;
      if (sc_cnt > 0 && !CanShrinkWrapperOutputSchema(*node->kids[0], sc_cnt)) {
        child_req.MarkAll();
      }
      if (!child_req.need_all) {
        const StrSet known = CollectVisibleQualifiers(*node->kids[0]);
        AddNodeLocalGuardExprs(*node, known, &child_req);
        for (const NE& t : e.target_list) {
          AddRequiredExpr(t.expression, known, &child_req);
        }
        for (const Expr& p : e.partition_by) {
          AddRequiredExpr(p, known, &child_req);
        }
        for (const Expr& g : e.grouping_sets) {
          AddRequiredExpr(g, known, &child_req);
        }
      }
      const Schema* pass_sc = sc_cnt > 0 ? &e.output_schema : inherited_sc;
      ColPruneResult cres = PruneUnusedColumnsRec(
          m, node->kids[0], child_req, pass_sc, cte_scope, depth + 1);
      if (cres.schema_changed) {
        if (sc_cnt > 0) {
          e.output_schema =
              cres.kept_mask.size() == sc_cnt
                  ? FilterSchemaByMask(e.output_schema, cres.kept_mask)
                  : Schema{};
        }
        node->is_base_group = false;
      }
      return cres;
    }

    case LO::kDistinct:
      return recurse_all_kids();

    case LO::kAggregation: {
      if (node->kids.size() != 1 || !node->kids[0] || e.target_list.empty()) {
        return recurse_all_kids();
      }
      const auto& gkeys =
          e.grouping_sets.empty() ? e.partition_by : e.grouping_sets;
      const size_t ng = gkeys.size();
      const size_t nt = e.target_list.size();
      const bool has_agg = rg::any_of(e.target_list, [](const NE& t) {
        return t.expression && rd::ContainsAggregate(t.expression);
      });
      const size_t own_sc_cnt = e.output_schema.ColumnCount();
      const bool own_has_sc = has_agg && own_sc_cnt == ng + nt;
      const bool own_sc_ok = own_sc_cnt == 0 || own_has_sc;
      const Schema* eff_sc =
          own_has_sc ? &e.output_schema
                     : ((own_sc_cnt == 0 && inherited_sc != nullptr &&
                         inherited_sc->ColumnCount() == ng + nt)
                            ? inherited_sc
                            : nullptr);
      size_t rw = 0;
      bool self_changed = false;
      std::vector<bool> kept_mask;
      const StrSet known = CollectVisibleQualifiers(*node->kids[0]);
      if (!req.need_all && has_agg && nt >= 2 && own_sc_ok &&
          !(req.MentionsDollarCol() && HasAnonComputedTarget(e.target_list))) {
        RequiredCols agg_req = req;
        AddNodeLocalGuardExprs(*node, known, &agg_req);
        if (!agg_req.need_all) {
          const Str sc_name_low =
              eff_sc != nullptr ? AsciiToLower(eff_sc->Name()) : Str{};
          std::vector<TargetCands> slots;
          slots.reserve(ng + nt);
          bool gkeys_ok = true;
          for (size_t i = 0; i < ng; ++i) {
            if (!gkeys[i]) {
              gkeys_ok = false;
              break;
            }
            TargetCands gc;
            if (rd::IsCol(gkeys[i])) {
              const Col& c = rd::ColOf(gkeys[i]);
              gc.AddPair(AsciiToLower(c.schema), AsciiToLower(c.name));
              if (!c.schema.empty()) {
                gc.AddPair("", AsciiToLower(c.name));
              }
            } else {
              gc.AddPair("", "group_key_" + std::to_string(i));
            }
            if (eff_sc != nullptr) {
              AddSchemaColToCands(&eff_sc->GetColumn(i), sc_name_low, &gc);
            }
            slots.push_back(std::move(gc));
          }
          for (size_t i = 0; i < nt; ++i) {
            const Column* sc_col =
                eff_sc != nullptr ? &eff_sc->GetColumn(ng + i) : nullptr;
            slots.push_back(BuildNamedTargetCands(e.target_list[i], i, sc_col,
                                                  sc_name_low));
          }
          std::vector<bool> keep_all(ng + nt, false);
          if (gkeys_ok && MatchRequiredAgainstSlots(
                              slots, agg_req,
                              /*require_all_matched=*/false, &keep_all)) {
            for (size_t i = 0; i < ng; ++i) {
              keep_all[i] = true;
            }
            size_t kept_t = 0;
            size_t kept_agg_t = 0;
            size_t first_agg_idx = nt;
            for (size_t i = 0; i < nt; ++i) {
              const bool is_agg_t =
                  e.target_list[i].expression &&
                  rd::ContainsAggregate(e.target_list[i].expression);
              if (is_agg_t && first_agg_idx == nt) {
                first_agg_idx = i;
              }
              if (slots[ng + i].force_keep ||
                  !AggTargetSafeToDrop(m, *node->kids[0], e.target_list[i])) {
                keep_all[ng + i] = true;
              }
              if (keep_all[ng + i]) {
                ++kept_t;
                if (is_agg_t) {
                  ++kept_agg_t;
                }
              }
            }
            // ImplAggregation requires at least one aggregate target when
            // lowering through AggregationPlan (and non-empty target_list).
            if (kept_agg_t == 0 && first_agg_idx < nt) {
              keep_all[ng + first_agg_idx] = true;
              ++kept_t;
            } else if (kept_t == 0) {
              keep_all[ng] = true;
              kept_t = 1;
            }
            if (kept_t < nt) {
              std::vector<bool> keep_t(
                  keep_all.begin() + static_cast<std::ptrdiff_t>(ng),
                  keep_all.end());
              e.target_list = FilterVecByMask(e.target_list, keep_t);
              if (own_has_sc) {
                e.output_schema = FilterSchemaByMask(e.output_schema, keep_all);
              }
              node->is_base_group = false;
              rw += 1;
              self_changed = true;
              kept_mask = std::move(keep_all);
            }
          }
        }
      }
      RequiredCols child_req = RequiredCols::None();
      AddNodeLocalGuardExprs(*node, known, &child_req);
      for (const Expr& g : e.grouping_sets) {
        AddRequiredExpr(g, known, &child_req);
      }
      for (const Expr& p : e.partition_by) {
        AddRequiredExpr(p, known, &child_req);
      }
      for (const NE& t : e.target_list) {
        AddRequiredExpr(t.expression, known, &child_req);
      }
      const ColPruneResult cres = PruneUnusedColumnsRec(
          m, node->kids[0], child_req, nullptr, cte_scope, depth + 1);
      return {.rewrites = rw + cres.rewrites,
              .schema_changed = self_changed,
              .kept_mask = std::move(kept_mask)};
    }

    case LO::kWindow: {
      if (node->kids.size() != 1 || !node->kids[0] || e.target_list.empty()) {
        return recurse_all_kids();
      }
      // WindowPlan appends `target_list` onto child schema; tests occasionally
      // store child-only `output_schema` on kWindow, so fail closed when set.
      if (e.output_schema.ColumnCount() > 0) {
        return recurse_all_kids();
      }
      const size_t n = e.target_list.size();
      const bool has_rank_limit = e.ranking_limit.has_value();
      const bool rank_slot_valid =
          !has_rank_limit ||
          (e.ranking_limit_slot.has_value() && *e.ranking_limit_slot < n);
      size_t rw = 0;
      bool self_changed = false;
      if (!req.need_all && rank_slot_valid &&
          !(req.MentionsDollarCol() && HasAnonComputedTarget(e.target_list))) {
        const std::vector<TargetCands> slots =
            BuildProjectionSlotCands(e, nullptr);
        std::vector<bool> keep(n, false);
        if (MatchRequiredAgainstSlots(slots, req,
                                      /*require_all_matched=*/false, &keep)) {
          size_t kept = 0;
          for (size_t i = 0; i < n; ++i) {
            const bool must_rank = has_rank_limit && i == *e.ranking_limit_slot;
            // Match SimplifyWindowsRec's no_op_window_elimination: keep a
            // window output whose bare alias collides with any required
            // column's unqualified name (including qualified `t.a`).
            const bool name_used_qualified =
                !e.target_list[i].name.empty() &&
                req.qualified_names.contains(
                    AsciiToLower(e.target_list[i].name));
            if (must_rank || name_used_qualified || slots[i].force_keep ||
                !WindowTargetSafeToDrop(m, *node->kids[0], e.target_list[i]) ||
                ContainsParameterSlot(e.target_list[i].expression)) {
              keep[i] = true;
            }
            if (keep[i]) {
              ++kept;
            }
          }
          const bool can_eliminate_node =
              kept == 0 && !has_rank_limit && !node->scan_filter &&
              !rd::HasPred(e) && !e.demand_guard &&
              (node->rbo_flags &
               (kRboWindowPrefixPushed | kRboWindowHaloPushed)) == 0;
          if (can_eliminate_node) {
            NodePtr wn = std::move(node);
            const bool bl = wn->branch_local;
            const bool sb = wn->sample_barrier;
            node = std::move(wn->kids[0]);
            PropagateFlags(*node, bl, sb);
            const ColPruneResult cres = PruneUnusedColumnsRec(
                m, node, req, nullptr, cte_scope, depth + 1);
            return {.rewrites = 1 + cres.rewrites,
                    .schema_changed = true,
                    .kept_mask = {}};
          }
          if (kept == 0) {
            keep[0] = true;
            kept = 1;
          }
          if (kept < n) {
            if (has_rank_limit) {
              size_t new_slot = 0;
              for (size_t i = 0; i < *e.ranking_limit_slot; ++i) {
                if (keep[i]) {
                  ++new_slot;
                }
              }
              e.ranking_limit_slot = new_slot;
            }
            e.target_list = FilterVecByMask(e.target_list, keep);
            node->is_base_group = false;
            rw += 1;
            self_changed = true;
          }
        }
      }
      RequiredCols child_req = req;
      if (!child_req.need_all) {
        const StrSet known = CollectVisibleQualifiers(*node->kids[0]);
        AddNodeLocalGuardExprs(*node, known, &child_req);
        for (const NE& t : e.target_list) {
          AddRequiredExpr(t.expression, known, &child_req);
        }
        for (const Expr& p : e.partition_by) {
          AddRequiredExpr(p, known, &child_req);
        }
      }
      const ColPruneResult cres = PruneUnusedColumnsRec(
          m, node->kids[0], child_req, nullptr, cte_scope, depth + 1);
      if (cres.schema_changed) {
        node->is_base_group = false;
      }
      return {.rewrites = rw + cres.rewrites,
              .schema_changed = self_changed || cres.schema_changed,
              .kept_mask = {}};
    }

    case LO::kJoin:
    case LO::kOuterJoin:
    case LO::kCrossJoin:
    case LO::kSemiJoin:
    case LO::kAntiJoin: {
      if (node->kids.size() != 2 || !node->kids[0] || !node->kids[1] ||
          e.output_schema.ColumnCount() > 0) {
        return recurse_all_kids();
      }
      const StrSet left_quals = CollectVisibleQualifiers(*node->kids[0]);
      const StrSet right_quals = CollectVisibleQualifiers(*node->kids[1]);
      StrSet all_quals = left_quals;
      all_quals.insert(right_quals.begin(), right_quals.end());
      RequiredCols local_req = RequiredCols::None();
      AddNodeLocalGuardExprs(*node, all_quals, &local_req);
      for (const NE& t : e.target_list) {
        AddRequiredExpr(t.expression, all_quals, &local_req);
      }
      for (const Col& cc : e.correlated_columns) {
        AddRequiredCol(cc, all_quals, &local_req);
      }
      RequiredCols left_req = RequiredCols::None();
      RequiredCols right_req = RequiredCols::None();
      const auto route_req = [&](const RequiredCols& src, bool bare_to_right) {
        if (src.need_all) {
          left_req.MarkAll();
          right_req.MarkAll();
          return;
        }
        for (const Str& b : src.bare) {
          left_req.AddBare(b);
          if (bare_to_right) {
            right_req.AddBare(b);
          }
        }
        for (const Str& qn : src.qualified) {
          const size_t dot = qn.find('.');
          if (dot == Str::npos || dot == 0 || dot + 1 >= qn.size()) {
            left_req.MarkAll();
            right_req.MarkAll();
            return;
          }
          const Str q = qn.substr(0, dot);
          const Str n = qn.substr(dot + 1);
          const bool in_l = left_quals.contains(q);
          const bool in_r = right_quals.contains(q);
          if (in_l && !in_r) {
            left_req.AddQualified(q, n);
          } else if (in_r && !in_l) {
            right_req.AddQualified(q, n);
          } else {
            left_req.AddQualified(q, n);
            if (bare_to_right) {
              right_req.AddQualified(q, n);
            }
          }
        }
      };
      // kSemiJoin never emits right-side columns to its parent. Keep bare
      // parent references flowing to kAntiJoin's right side for
      // TryFoldAntiTargets safety.
      route_req(req, /*bare_to_right=*/op != LO::kSemiJoin);
      route_req(local_req, /*bare_to_right=*/true);
      const ColPruneResult lres = PruneUnusedColumnsRec(
          m, node->kids[0], left_req, nullptr, cte_scope, depth + 1);
      const ColPruneResult rres = PruneUnusedColumnsRec(
          m, node->kids[1], right_req, nullptr, cte_scope, depth + 1);
      const bool ch = lres.schema_changed || rres.schema_changed;
      if (ch) {
        node->is_base_group = false;
      }
      return {.rewrites = lres.rewrites + rres.rewrites,
              .schema_changed = ch,
              .kept_mask = {}};
    }

    case LO::kApply: {
      if (node->kids.size() != 2 || !node->kids[0] || !node->kids[1] ||
          e.output_schema.ColumnCount() > 0 || req.need_all) {
        return recurse_all_kids();
      }
      const StrSet left_quals = CollectVisibleQualifiers(*node->kids[0]);
      RequiredCols left_req = req;
      AddNodeLocalGuardExprs(*node, left_quals, &left_req);
      for (const Col& cc : e.correlated_columns) {
        AddRequiredCol(cc, left_quals, &left_req);
      }
      // LogicalPlanBuilder::Apply leaves `correlated_columns` empty, so also
      // collect every column touched anywhere inside the inner subtree.
      CollectSubtreeColumnRefs(*node->kids[1], &left_req);
      const ColPruneResult lres = PruneUnusedColumnsRec(
          m, node->kids[0], left_req, nullptr, cte_scope, depth + 1);
      const ColPruneResult rres = PruneUnusedColumnsRec(
          m, node->kids[1], RequiredCols::All(), nullptr, cte_scope, depth + 1);
      if (lres.schema_changed) {
        node->is_base_group = false;
      }
      return {.rewrites = lres.rewrites + rres.rewrites,
              .schema_changed = lres.schema_changed,
              .kept_mask = {}};
    }

    case LO::kUnnest: {
      if (node->kids.size() != 1 || !node->kids[0]) {
        return recurse_all_kids();
      }
      RequiredCols child_req = req;
      if (!child_req.need_all) {
        const StrSet known = CollectVisibleQualifiers(*node->kids[0]);
        AddNodeLocalGuardExprs(*node, known, &child_req);
        for (const NE& t : e.target_list) {
          AddRequiredExpr(t.expression, known, &child_req);
        }
        for (const Expr& p : e.partition_by) {
          AddRequiredExpr(p, known, &child_req);
        }
      }
      // BuildUnnestSchema concatenates `child->GetSchema() + e.output_schema`,
      // so `e.output_schema` holds only the unnest section and remains valid.
      const ColPruneResult cres = PruneUnusedColumnsRec(
          m, node->kids[0], child_req, nullptr, cte_scope, depth + 1);
      if (cres.schema_changed) {
        node->is_base_group = false;
      }
      return {.rewrites = cres.rewrites,
              .schema_changed = cres.schema_changed,
              .kept_mask = {}};
    }

    case LO::kUnionAll: {
      if (node->kids.size() < 2) {
        return recurse_all_kids();
      }
      size_t rw = 0;
      bool self_changed = false;
      std::vector<bool> kept_mask;
      if (!req.need_all && !node->scan_filter && !rd::HasPred(e) &&
          !e.demand_guard) {
        const auto names = NodeUnionOutputNames(m, *node);
        const size_t ncols = names ? names->size() : 0;
        const size_t own_sc_cnt = e.output_schema.ColumnCount();
        const bool own_has_sc = ncols > 0 && own_sc_cnt == ncols;
        const bool own_sc_ok = own_sc_cnt == 0 || own_has_sc;
        const bool tl_ok =
            e.target_list.empty() || e.target_list.size() == ncols;
        if (ncols >= 2 && own_sc_ok && tl_ok) {
          std::vector<LogicalNode*> projs;
          std::vector<LogicalNode*> inner_unions;
          std::vector<LogicalNode*> wrappers;
          std::vector<UnionBranchWrapperReq> wrapper_reqs;
          const bool all_prunable =
              rg::all_of(node->kids, [&](const NodePtr& k) {
                return k != nullptr &&
                       CollectUnionBranchPrunables(
                           *k, ncols, &projs, &inner_unions, &wrappers,
                           &wrapper_reqs, RequiredCols::None(), 0);
              });
          if (all_prunable && !projs.empty()) {
            const Schema* eff_sc =
                own_has_sc ? &e.output_schema
                           : ((own_sc_cnt == 0 && inherited_sc != nullptr &&
                               inherited_sc->ColumnCount() == ncols)
                                  ? inherited_sc
                                  : nullptr);
            const Str sc_name_low =
                eff_sc != nullptr ? AsciiToLower(eff_sc->Name()) : Str{};
            const LE& b0 = projs[0]->expr;
            const bool b0_has_sc = b0.output_schema.ColumnCount() == ncols;
            std::vector<TargetCands> pos_cands(ncols);
            for (size_t i = 0; i < ncols; ++i) {
              if (!(*names)[i].empty()) {
                const Col cn((*names)[i]);
                pos_cands[i].AddPair(AsciiToLower(cn.schema),
                                     AsciiToLower(cn.name));
              }
              if (eff_sc != nullptr) {
                AddSchemaColToCands(&eff_sc->GetColumn(i), sc_name_low,
                                    &pos_cands[i]);
              }
              if (e.target_list.size() == ncols &&
                  !e.target_list[i].name.empty()) {
                const Col cn(e.target_list[i].name);
                pos_cands[i].AddPair(AsciiToLower(cn.schema),
                                     AsciiToLower(cn.name));
              }
              const TargetCands bc0 = BuildNamedTargetCands(
                  b0.target_list[i], i,
                  b0_has_sc ? &b0.output_schema.GetColumn(i) : nullptr,
                  b0_has_sc ? AsciiToLower(b0.output_schema.Name()) : Str{});
              for (const auto& [q, nm] : bc0.pairs) {
                pos_cands[i].AddPair(q, nm);
              }
              pos_cands[i].bare_unaliased_col =
                  pos_cands[i].bare_unaliased_col || bc0.bare_unaliased_col;
              pos_cands[i].force_keep =
                  pos_cands[i].force_keep || bc0.force_keep;
            }
            const bool dollar_ok = !(req.MentionsDollarCol() &&
                                     HasAnonComputedTarget(b0.target_list));
            std::vector<bool> keep_pos(ncols, false);
            bool ok = dollar_ok &&
                      MatchRequiredAgainstSlots(pos_cands, req,
                                                /*require_all_matched=*/false,
                                                &keep_pos);
            for (const UnionBranchWrapperReq& wr : wrapper_reqs) {
              if (!ok) {
                break;
              }
              const LE& pe = wr.proj->expr;
              if (wr.req.MentionsDollarCol() &&
                  HasAnonComputedTarget(pe.target_list)) {
                ok = false;
                break;
              }
              const Schema* psc = pe.output_schema.ColumnCount() == ncols
                                      ? &pe.output_schema
                                      : nullptr;
              const std::vector<TargetCands> bslots =
                  BuildProjectionSlotCands(pe, psc);
              if (!MatchRequiredAgainstSlots(bslots, wr.req,
                                             /*require_all_matched=*/true,
                                             &keep_pos)) {
                ok = false;
                break;
              }
            }
            if (ok) {
              for (const LogicalNode* bp : projs) {
                for (size_t i = 0; i < ncols; ++i) {
                  const NE& bt = bp->expr.target_list[i];
                  if (!bt.expression || HasNonCountStar(bt.expression)) {
                    ok = false;
                    break;
                  }
                  if (!keep_pos[i] && !ProjTargetSafeToDrop(m, bt)) {
                    keep_pos[i] = true;
                  }
                }
                if (!ok) {
                  break;
                }
              }
            }
            if (ok) {
              size_t kept = 0;
              for (size_t i = 0; i < ncols; ++i) {
                if (pos_cands[i].force_keep) {
                  keep_pos[i] = true;
                }
                if (keep_pos[i]) {
                  ++kept;
                }
              }
              if (kept == 0) {
                keep_pos[0] = true;
                kept = 1;
              }
              if (kept < ncols) {
                for (LogicalNode* bp : projs) {
                  bp->expr.target_list =
                      FilterVecByMask(bp->expr.target_list, keep_pos);
                  if (bp->expr.output_schema.ColumnCount() == ncols) {
                    bp->expr.output_schema =
                        FilterSchemaByMask(bp->expr.output_schema, keep_pos);
                  }
                  bp->is_base_group = false;
                }
                for (LogicalNode* wn : wrappers) {
                  wn->is_base_group = false;
                }
                for (LogicalNode* iu : inner_unions) {
                  if (iu->expr.output_schema.ColumnCount() == ncols) {
                    iu->expr.output_schema =
                        FilterSchemaByMask(iu->expr.output_schema, keep_pos);
                  }
                  if (iu->expr.target_list.size() == ncols) {
                    iu->expr.target_list =
                        FilterVecByMask(iu->expr.target_list, keep_pos);
                  }
                  iu->is_base_group = false;
                }
                if (own_has_sc) {
                  e.output_schema =
                      FilterSchemaByMask(e.output_schema, keep_pos);
                }
                if (e.target_list.size() == ncols) {
                  e.target_list = FilterVecByMask(e.target_list, keep_pos);
                }
                node->is_base_group = false;
                rw += 1;
                self_changed = true;
                kept_mask = std::move(keep_pos);
              }
            }
          }
        }
      }
      const ColPruneResult kres = recurse_all_kids();
      return {.rewrites = rw + kres.rewrites,
              .schema_changed = self_changed,
              .kept_mask = std::move(kept_mask)};
    }

    case LO::kUnion:
    case LO::kIntersect:
    case LO::kIntersectAll:
    case LO::kExcept:
    case LO::kExceptAll:
      // Distinct and bag set-ops depend on every output column of each branch.
      return recurse_all_kids();
  }
  return recurse_all_kids();
}

size_t PruneUnusedColumnsTopDown(const Memo& m, NodePtr& root) {
  if (!root) {
    return 0;
  }
  CteDemandScope cte_scope;
  return PruneUnusedColumnsRec(m, root, RequiredCols::All(), nullptr,
                               &cte_scope, 0)
      .rewrites;
}

}  // namespace

const std::vector<std::string>& DefaultLogicalRboPassNames() {
  static const std::vector<std::string> kNames = {
      "apply_decorrelate",
      "simplify_selections_and_joins",
      "outer_join_reduce_tree",
      "normalize_right_outer_join",
      "outer_to_anti",
      "push_filter_through_ops",
      "push_filter_to_scan",
      "tree_equivalence_propagate",
      "simplify_projections",
      "simplify_aggregates",
      "eliminate_redundant_distinct",
      "simplify_sorts_and_limits",
      "push_limit_topn_through_proj",
      "push_limit_topn_through_union_all",
      "push_limit_topn_through_join",
      "simplify_and_schedule_windows",
      "simplify_setops_unnest_cte",
  };
  return kNames;
}

PassManager<LogicalTree> BuildLogicalTreePassManager(
    const RboOptions& options) {
  PassManager<LogicalTree> pm;
  pm.SetVerifier(&VerifyLogicalTree);
  auto state = std::make_shared<RboRoundState>();
  state->snapshot_bounds = options.snapshot_column_bounds;
  state->note_snapshot_proof = options.note_snapshot_proof;
  const bool sample_safe = options.sample_safe;
  const auto add = [&](const char* name, PassManager<LogicalTree>::PassFn fn) {
    if (!options.disabled_passes.contains(name)) {
      pm.AddPass(
          name,
          [state, inner = std::move(fn)](LogicalTree& t) -> StatusOr<size_t> {
            ASSIGN_OR_RETURN(size_t, rw, inner(t));
            if (rw > 0) {
              state->dirty = true;
            }
            return rw;
          });
    }
  };
  add("apply_decorrelate",
      [cte_registry =
           options.cte_registry](LogicalTree& t) -> StatusOr<size_t> {
        DecorrelateOptions dopts;
        dopts.cte_registry = cte_registry;
        return DecorrelateTree(t.root, &ContextMemo(t), dopts);
      });
  const bool defer_cross_for_pushdown =
      !options.disabled_passes.contains("push_filter_through_ops");
  add("simplify_selections_and_joins",
      [state, sample_safe, defer_cross_for_pushdown,
       snapshot_fk_proof =
           options.snapshot_fk_proof](LogicalTree& t) -> StatusOr<size_t> {
        const Memo& m = ContextMemo(t);
        size_t simp_rw = 0;
        if (state->dirty) {
          state->dirty = false;
          simp_rw = SimplifyDirtyTreeExpressions(m, t.root.get(), *state);
        }
        PropCache props(t, m);
        std::vector<AntiAncestor> ancestors;
        return simp_rw + SimplifySelAndJoinsRec(
                             m, props, t.root, sample_safe, ancestors,
                             defer_cross_for_pushdown, nullptr,
                             snapshot_fk_proof ? &snapshot_fk_proof : nullptr);
      });
  add("outer_join_reduce_tree", [](LogicalTree& t) -> StatusOr<size_t> {
    return OuterJoinReduceRec(ContextMemo(t), t.root);
  });
  add("normalize_right_outer_join", [](LogicalTree& t) -> StatusOr<size_t> {
    return NormalizeRightOuterJoinRec(t.root);
  });
  add("outer_to_anti", [](LogicalTree& t) -> StatusOr<size_t> {
    const Memo& m = ContextMemo(t);
    PropCache props(t, m);
    std::vector<AntiAncestor> ancestors;
    return OuterToAntiRec(m, props, t.root, ancestors);
  });
  add("push_filter_through_ops", [](LogicalTree& t) -> StatusOr<size_t> {
    return PushFilterThroughOpsRec(ContextMemo(t), t.root);
  });
  add("push_filter_to_scan", [](LogicalTree& t) -> StatusOr<size_t> {
    return PushFilterToScanRec(ContextMemo(t), t.root);
  });
  add("tree_equivalence_propagate", [](LogicalTree& t) -> StatusOr<size_t> {
    const Memo& m = ContextMemo(t);
    PropCache props(t, m);
    return TreeEquivPropRec(m, props, t.root);
  });
  add("simplify_projections", [](LogicalTree& t) -> StatusOr<size_t> {
    const Memo& m = ContextMemo(t);
    size_t rw = SimplifyProjectionsRec(m, t.root);
    const size_t pruned = PruneUnusedColumnsTopDown(m, t.root);
    if (pruned > 0) {
      rw += pruned + MergeAdjacentProjectionsRec(m, t.root);
    }
    size_t ejk_seq = 0;
    CteBodyMap cte_bodies;
    const size_t promoted =
        PromoteOneSidedExprEquiJoinRec(m, t.root, &ejk_seq, &cte_bodies);
    if (promoted > 0) {
      rw += promoted + MergeAdjacentProjectionsRec(m, t.root);
    }
    return rw;
  });
  add("simplify_aggregates", [state](LogicalTree& t) -> StatusOr<size_t> {
    const Memo& m = ContextMemo(t);
    PropCache props(t, m);
    bool converted_to_proj = false;
    size_t rw = SimplifyAggregatesRec(m, props, t.root, /*is_root=*/true,
                                      &converted_to_proj, *state);
    if (converted_to_proj) {
      rw += MergeAdjacentProjectionsRec(m, t.root);
    }
    return rw;
  });
  add("eliminate_redundant_distinct", [](LogicalTree& t) -> StatusOr<size_t> {
    const Memo& m = ContextMemo(t);
    PropCache props(t, m);
    return ElimRedundantDistinctRec(m, props, t.root);
  });
  add("simplify_sorts_and_limits", [](LogicalTree& t) -> StatusOr<size_t> {
    const Memo& m = ContextMemo(t);
    PropCache props(t, m);
    return SimplifySortsAndLimitsRec(m, props, t.root);
  });
  add("push_limit_topn_through_proj", [](LogicalTree& t) -> StatusOr<size_t> {
    return PushLimitTopNThroughProjRec(ContextMemo(t), t.root);
  });
  add("push_limit_topn_through_union_all",
      [](LogicalTree& t) -> StatusOr<size_t> {
        return PushLimitTopNThroughUnionAllRec(ContextMemo(t), t.root);
      });
  add("push_limit_topn_through_join",
      [sample_safe, snapshot_fk_proof = options.snapshot_fk_proof](
          LogicalTree& t) -> StatusOr<size_t> {
        const Memo& m = ContextMemo(t);
        PropCache props(t, m);
        return PushLimitTopNThroughJoinRec(
            m, props, t.root, sample_safe,
            snapshot_fk_proof ? &snapshot_fk_proof : nullptr);
      });
  add("simplify_and_schedule_windows", [](LogicalTree& t) -> StatusOr<size_t> {
    const Memo& m = ContextMemo(t);
    PropCache props(t, m);
    bool eliminated_window = false;
    CteBodyMap cte_bodies;
    size_t rw = SimplifyWindowsRec(m, props, t.root, std::nullopt,
                                   &eliminated_window, &cte_bodies);
    if (eliminated_window) {
      rw += MergeAdjacentProjectionsRec(m, t.root);
    }
    return rw;
  });
  add("simplify_setops_unnest_cte",
      [state, sample_safe, cte_registry = options.cte_registry](
          LogicalTree& t) -> StatusOr<size_t> {
        std::vector<AntiAncestor> ancestors;
        return SimplifySetopsUnnestCteRec(ContextMemo(t), t.root, sample_safe,
                                          ancestors, *state, cte_registry);
      });
  return pm;
}

std::vector<Expression> TransitiveEquiJoinClosure(
    const std::vector<Expression>& conjuncts,
    const std::unordered_map<std::string, Schema>& rel_schemas) {
  // Mirrors rd::ColumnsProvenSameEcType over `rel_schemas` (the map a Memo
  // keeps in GetTableSchemas()).
  const auto lookup = [&](const Col& c) -> const Column* {
    if (c.schema.empty() || c.name.empty()) {
      return nullptr;
    }
    const auto it = rel_schemas.find(c.schema);
    return it != rel_schemas.end() ? rd::LookupSchemaCol(it->second, c.name)
                                   : nullptr;
  };
  const auto same_ec_type = [&](const Col& l, const Col& r) {
    const Column* lc = lookup(l);
    const Column* rc = lookup(r);
    return lc != nullptr && rc != nullptr &&
           !rd::OneOf(lc->Type(), ValueType::kNull, ValueType::kArray,
                      ValueType::kStruct) &&
           lc->Type() == rc->Type() &&
           lc->GetCollation() == rc->GetCollation() &&
           lc->IsUnsigned() == rc->IsUnsigned() &&
           lc->IsVector() == rc->IsVector();
  };
  std::vector<TransitiveEquiEdge> edges;
  for (const Expression& c : conjuncts) {
    if (const auto eq = rd::MatchColEq(c)) {
      edges.push_back(
          TransitiveEquiEdge{.left = eq->first, .right = eq->second});
    }
  }
  StrSet seen_pairs;
  std::vector<Expression> out;
  for (const TransitiveEquiClass& cls :
       BuildTransitiveEquiClasses(edges, same_ec_type, &seen_pairs)) {
    const std::vector<Col>& members = cls.members;
    for (size_t i = 0; i < members.size(); ++i) {
      for (size_t j = i + 1; j < members.size(); ++j) {
        if (members[i].schema != members[j].schema &&
            seen_pairs.insert(CanonColPair(members[i], members[j])).second) {
          out.push_back(BinaryExpressionExp(ColumnValueExp(members[i]),
                                            BO::kEquals,
                                            ColumnValueExp(members[j])));
        }
      }
    }
  }
  return out;
}

StatusOr<std::vector<PassStats>> NormalizeLogicalTree(
    LogicalTree& tree, const RboOptions& options) {
  const PassManager<LogicalTree> pm = BuildLogicalTreePassManager(options);
  return pm.Run(tree, options.max_rounds);
}

StatusOr<NormalizedMemoRoot> NormalizeMemoRoot(
    cascades::Memo& memo, cascades::GroupId root, const RboOptions& options,
    bool allow_strengthen_base_scans) {
  ASSIGN_OR_RETURN(LogicalTree, tree, ExportLogicalTreeFromMemo(memo, root));
  tree.allow_strengthen_base_scans = allow_strengthen_base_scans;
  ASSIGN_OR_RETURN(std::vector<PassStats>, stats,
                   NormalizeLogicalTree(tree, options));
  size_t total = 0;
  for (const PassStats& ps : stats) {
    total += ps.rewrites;
  }
  NormalizedMemoRoot out;
  out.root = root;
  out.total_rewrites = total;
  out.stats = std::move(stats);
  if (total > 0) {
    ASSIGN_OR_RETURN(cascades::GroupId, imported,
                     ImportLogicalTreeIntoMemo(tree, memo));
    out.root = imported;
  }
  return out;
}

Expression TranslateCteConsumerExprToProducer(const cascades::Memo& memo,
                                              const Expression& expr,
                                              const std::string& cons_alias,
                                              const LogicalNode& prod_body) {
  return TranslateConsumerExprToProducer(memo, expr, cons_alias, prod_body);
}

bool LogicalSubtreeSafeToDrop(const cascades::Memo& memo,
                              const LogicalNode& node) {
  return SubtreeSafeToDrop(memo, node);
}

}  // namespace tinylamb::normalize
