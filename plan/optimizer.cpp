/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/optimizer.hpp"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <exception>
#include <iterator>
#include <limits>
#include <map>
#include <optional>
#include <set>
#include <sstream>
#include <string_view>
#include <unordered_map>
#include <utility>

#include "common/log_message.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/query_parallelism.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/check_constraint_codec.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/interval_expression.hpp"
#include "expression/op_traits.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/query_expression.hpp"
#include "expression/sarg_set.hpp"
#include "expression/statement.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/cascades_rules_internal.hpp"
#include "plan/distinct_plan.hpp"
#include "plan/empty_plan.hpp"
#include "plan/implementation_rules.hpp"
#include "plan/limit_plan.hpp"
#include "plan/matview_match.hpp"
#include "plan/normalize/logical_tree.hpp"
#include "plan/normalize/pass_manager.hpp"
#include "plan/normalize/rbo_passes.hpp"
#include "plan/output_statistics.hpp"
#include "plan/product_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/query_data.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/values_plan.hpp"
#include "plan/window_plan.hpp"
#include "table/lstable_bridge.hpp"
#include "table/scan_options.hpp"
#include "table/stats/lp_bound.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "table/tlcs_file.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"

namespace tinylamb {
namespace {

namespace rg = std::ranges;
namespace rd = cascades::rule_detail;
using std::nullopt;
using AT = AggregationType;
using BO = BinaryOperation;
using UO = UnaryOperation;
using TT = TypeTag;
using VT = ValueType;
using LE = cascades::LogicalExpression;
using Op = cascades::LogicalOperator;

// Matches PlanMemorySettings::ConfiguredEffectiveDop(): resolves 0 ("auto") to
// the configured worker cap (TINYLAMB_MAX_THREADS, CPU affinity/cgroup quota,
// and any scoped coordinator `cpu_slots` ceiling) without dividing by transient
// in-flight `outstanding` or `snapshot_reads` counts.
[[nodiscard]] size_t ConfiguredJoinCostDop(size_t effective_dop) noexcept {
  if (effective_dop > 0) {
    return effective_dop;
  }
  const auto budget = query_parallelism_budget;
  size_t cap = 1;
  if (budget.outstanding != nullptr) {
    const ScopedQueryParallelismBudget uncontended(nullptr, 1);
    cap = ParallelWorkerCount(std::numeric_limits<size_t>::max());
    cap = std::min(cap, std::max<size_t>(1, budget.cpu_slots));
  } else {
    cap = ParallelWorkerCount(std::numeric_limits<size_t>::max());
  }
  return std::max<size_t>(1, cap);
}
using GroupId = cascades::GroupId;
using Expr = Expression;
using Exprs = std::vector<Expr>;
using Named = NamedExpression;
using Nameds = std::vector<Named>;
using Col = ColumnName;
using Cols = std::vector<Col>;
using Str = std::string;
using Strs = std::vector<Str>;
using StrSet = std::unordered_set<Str>;
using StrMap = std::unordered_map<Str, Str>;
using Tables = std::unordered_map<Str, std::shared_ptr<Table>>;
template <typename T>
using Opt = std::optional<T>;

constexpr size_t kMaxProofRows = 256;
constexpr size_t kMaxDecorrelationDepth = 8;
thread_local size_t tls_decorrelation_depth = 0;

using rd::ColOf;
using rd::ExprText;
using rd::IsCol;
using rd::IsConst;
using rd::ValOf;
const BinaryExpression& BinOf(const Expr& e) { return e->AsBinaryExpression(); }
const UnaryExpression& UnOf(const Expr& e) { return e->AsUnaryExpression(); }
bool IsBin(const Expr& e, BO op) {
  return e && e->Type() == TT::kBinaryExp && BinOf(e).Op() == op;
}
bool IsUn(const Expr& e, UO op) {
  return e && e->Type() == TT::kUnaryExp && UnOf(e).Op() == op;
}
bool IsStar(const Named& n) {
  return IsCol(n.expression) && ColOf(n.expression).name == "*";
}
bool IsLo(BO o) { return o == BO::kGreaterThan || o == BO::kGreaterThanEquals; }
bool IsHi(BO o) { return o == BO::kLessThan || o == BO::kLessThanEquals; }
bool IsCmp(BO o) { return IsRelationalComparison(o); }
bool IsUniqueOrPk(const Column& c) {
  return c.GetConstraint().ctype == Constraint::kPrimaryKey ||
         c.GetConstraint().IsUnique();
}
bool TouchesAny(const StrSet& rels, const StrSet& target) {
  return rg::any_of(rels, [&](const Str& r) { return target.contains(r); });
}
Expr True() { return ConstantValueExp(Value(true)); }
Expr False() { return ConstantValueExp(Value(false)); }
Expr And(const Exprs& v) { return v.empty() ? True() : CombineConjuncts(v); }
Str LenTag(const Str& s) { return std::to_string(s.size()) + "/" + s; }

bool LookupNonTableSchema(const QueryData& q, const Str& rel,
                          const Schema** schema_out,
                          Plan* derived_out = nullptr) {
  const auto& lc = q.lifted_ctes_;
  if (const auto ri = lc.recursive.find(rel); ri != lc.recursive.end()) {
    *schema_out = &ri->second.output_schema;
    return true;
  }
  if (const auto di = q.derived_plans_.find(rel);
      di != q.derived_plans_.end()) {
    *schema_out = di->second ? &di->second->GetSchema() : nullptr;
    if (derived_out != nullptr) {
      *derived_out = di->second;
    }
    return true;
  }
  return false;
}
const Str& PhysName(const StrMap& aliases, const Str& rel) {
  const auto it = aliases.find(rel);
  return it == aliases.end() ? rel : it->second;
}
const Column* FindBareCol(const Table& tbl, const Str& name,
                          int* off_out = nullptr) {
  const int off = tbl.GetSchema().Offset(Col("", name));
  if (off < 0) {
    return nullptr;
  }
  if (off_out != nullptr) {
    *off_out = off;
  }
  return &tbl.GetSchema().GetColumn(static_cast<size_t>(off));
}
Opt<Tables> LoadTables(const QueryData& q, TransactionContext& ctx) {
  Tables tables;
  for (const Str& rel : q.from_) {
    auto found = ctx.GetTable(PhysName(q.aliases_, rel));
    if (!found.HasValue()) {
      return nullopt;
    }
    tables.emplace(rel, found.Value());
  }
  return tables;
}
Strs SortedAppliedRules(const cascades::SearchEngine& s) {
  Strs names(s.AppliedRuleNames().begin(), s.AppliedRuleNames().end());
  rg::sort(names);
  return names;
}
void WrapPlan(Plan& cur, Plan next, bool preserves_rows = true) {
  if (next != nullptr && cur != nullptr) {
    PlanExplainInfo info = cur->ExplainInfo();
    if (!preserves_rows || (next->NodeKind() != PlanKind::kProjection &&
                            next->NodeKind() != PlanKind::kRelationRename &&
                            next->NodeKind() != PlanKind::kSort &&
                            next->NodeKind() != PlanKind::kIncrementalSort)) {
      info.estimated_rows.reset();
    }
    next->SetExplainInfo(std::move(info));
    if (cur->SearchIncomplete()) {
      next->MarkSearchIncomplete();
    }
    if (cur->DependsOnSnapshotProof()) {
      next->MarkDependsOnSnapshotProof();
    }
    if (next->NodeKind() == PlanKind::kProjection) {
      next->CopyProvenOrderFrom(*cur);
    }
  }
  cur = std::move(next);
}
GroupId WrapUnary(cascades::Memo& memo, const Strs& rels, const Str& tag,
                  GroupId child, LE expr) {
  const GroupId g = memo.EnsureDerivedGroup(rels, tag);
  expr.children = {child};
  memo.AddExpression(g, std::move(expr));
  return g;
}
bool ContainsTag(const Expr& e, TT tag, bool stop_q) {
  return e && (!stop_q || e->Type() != TT::kQueryExp) &&
         (e->Type() == tag ||
          rg::any_of(ExpressionChildren(e), [&](const Expr& ch) {
            return ContainsTag(ch, tag, stop_q);
          }));
}
// Excludes rules that bypass sample_barrier, duplicate samples, or assume
// unsampled 1:1 containment across TABLESAMPLE relations.
cascades::RuleSet BuildSampleSafeRuleSet(const cascades::RuleSet& base) {
  cascades::RuleSet safe = base;
  for (const std::string_view name :
       {"join_enumeration", "or_to_union", "full_outer_join_decomposition",
        "self_join_agg_to_window"}) {
    safe.Remove(name);
  }
  return safe;
}

cascades::RuleSet AttachMatViewRule(
    const cascades::RuleSet& base,
    const std::vector<plan_ir::MatViewCandidate>* candidates) {
  using LO = cascades::LogicalOperator;
  cascades::RuleSet rs = base;
  rs.Add(cascades::Rule(
      "matview_match", cascades::Pattern::Any(),
      [candidates](const cascades::Bindings&, cascades::Memo& m,
                   cascades::GroupId g, const cascades::LogicalExpression& e) {
        if (auto* rc = m.ActiveRuleContext(); rc != nullptr) {
          (void)InjectMatViewAlternativesForExpr(m, g, e, *candidates, *rc);
        }
      },
      {LO::kAggregation, LO::kProjection, LO::kJoin, LO::kScan}));
  return rs;
}

// Conservative pre-check used by `HoistImplicitCse`: returns false only when
// `mv` cannot possibly match any site in `root` (so unrelated queries over the
// same base table still get implicit CSE hoisting).
bool MatViewCouldMatchLogicalTree(
    const plan_ir::MatViewCandidate& mv, const normalize::LogicalNode& root,
    const std::unordered_map<Str, Str>& rel_to_phys) {
  using LO = cascades::LogicalOperator;
  if (mv.mv_name.empty() || mv.base_tables.empty()) {
    return false;
  }
  const Str mv_low = AsciiToLower(mv.mv_name);
  std::unordered_map<Str, size_t> req_counts;
  for (const auto& [alias, phys] : mv.base_tables) {
    (void)alias;
    ++req_counts[AsciiToLower(phys)];
  }
  const auto phys_of = [&](const Str& rel) -> Str {
    const auto it = rel_to_phys.find(rel);
    return AsciiToLower(it != rel_to_phys.end() ? it->second : rel);
  };
  bool references_mv = false;
  const auto scan_refs_mv = [&](auto&& self,
                                const normalize::LogicalNode& n) -> void {
    if (references_mv) {
      return;
    }
    if (n.expr.operation == LO::kScan && !n.relations.empty() &&
        phys_of(n.relations[0]) == mv_low) {
      references_mv = true;
      return;
    }
    for (const auto& k : n.kids) {
      if (k != nullptr) {
        self(self, *k);
      }
    }
  };
  scan_refs_mv(scan_refs_mv, root);
  if (references_mv) {
    return false;
  }

  auto has_agg_type = [&](AggregationType t) {
    return rg::any_of(mv.agg_outputs,
                      [&](const auto& o) { return o.agg_type == t; });
  };
  auto collect_col_names = [&](auto&& self, const Expr& e,
                               StrSet* out) -> void {
    if (!e) {
      return;
    }
    if (e->Type() == TT::kColumnValue) {
      out->insert(AsciiToLower(e->AsColumnValue().GetColumnName().name));
      return;
    }
    for (const Expr& ch : ExpressionChildren(e)) {
      self(self, ch, out);
    }
  };
  std::vector<StrSet> mv_pred_cols;
  mv_pred_cols.reserve(mv.residual_preds.size());
  for (const Expr& mp : mv.residual_preds) {
    StrSet cs;
    collect_col_names(collect_col_names, mp, &cs);
    mv_pred_cols.push_back(std::move(cs));
  }
  const bool single_table_no_eq =
      mv.base_tables.size() == 1 && mv.equi_join_preds.empty();

  struct SpjSummary {
    bool is_spj{false};
    std::unordered_map<Str, size_t> tables;
    bool has_filter{false};
    StrSet pred_cols;
  };
  auto covers_req = [&](const std::unordered_map<Str, size_t>& got) {
    for (const auto& [phys, cnt] : req_counts) {
      const auto it = got.find(phys);
      if (it == got.end() || it->second < cnt) {
        return false;
      }
    }
    return true;
  };
  auto preds_plausible = [&](const SpjSummary& s) {
    if (mv.residual_preds.empty()) {
      return true;
    }
    if (!s.has_filter) {
      return false;
    }
    if (single_table_no_eq && s.tables.size() == 1 &&
        s.tables.begin()->second == 1) {
      for (const StrSet& req_c : mv_pred_cols) {
        if (!req_c.empty() && rg::none_of(req_c, [&](const Str& c) {
              return s.pred_cols.contains(c);
            })) {
          return false;
        }
      }
    }
    return true;
  };

  bool could_match = false;
  const auto walk = [&](auto&& self,
                        const normalize::LogicalNode& n) -> SpjSummary {
    std::vector<SpjSummary> kids;
    kids.reserve(n.kids.size());
    for (const auto& k : n.kids) {
      kids.push_back(k != nullptr ? self(self, *k) : SpjSummary{});
    }
    if (could_match || n.sample_barrier || n.branch_local) {
      return {};
    }
    const LO op = n.expr.operation;
    if (mv.is_grouped && op == LO::kAggregation && kids.size() == 1 &&
        kids[0].is_spj && covers_req(kids[0].tables) &&
        preds_plausible(kids[0]) && (!n.expr.predicate || !*n.expr.predicate) &&
        !n.expr.target_list.empty()) {
      bool aggs_ok = true;
      for (const auto& ne : n.expr.target_list) {
        if (!ne.expression || ne.expression->Type() != TT::kAggregateExp) {
          aggs_ok = false;
          break;
        }
        const AggregationType at =
            ne.expression->AsAggregateExpression().GetType();
        if (at == AggregationType::kAvg) {
          if (!has_agg_type(AggregationType::kSum) ||
              !has_agg_type(AggregationType::kCount)) {
            aggs_ok = false;
            break;
          }
        } else if (!has_agg_type(at)) {
          aggs_ok = false;
          break;
        }
      }
      if (aggs_ok) {
        could_match = true;
      }
      return {};
    }
    SpjSummary cur;
    if (op == LO::kScan && !n.relations.empty()) {
      cur.is_spj = true;
      ++cur.tables[phys_of(n.relations[0])];
      if (n.scan_filter) {
        cur.has_filter = true;
        collect_col_names(collect_col_names, n.scan_filter, &cur.pred_cols);
      }
    } else if (op == LO::kSelection && kids.size() == 1 && kids[0].is_spj) {
      cur = std::move(kids[0]);
      if (n.expr.predicate && *n.expr.predicate) {
        cur.has_filter = true;
        collect_col_names(collect_col_names, *n.expr.predicate, &cur.pred_cols);
      }
    } else if ((op == LO::kCrossJoin ||
                (op == LO::kJoin && n.expr.join_type == 0)) &&
               kids.size() == 2 && kids[0].is_spj && kids[1].is_spj) {
      cur = std::move(kids[0]);
      for (const auto& [phys, cnt] : kids[1].tables) {
        cur.tables[phys] += cnt;
      }
      cur.has_filter = cur.has_filter || kids[1].has_filter;
      cur.pred_cols.insert(kids[1].pred_cols.begin(), kids[1].pred_cols.end());
      if (n.expr.predicate && *n.expr.predicate) {
        cur.has_filter = true;
        collect_col_names(collect_col_names, *n.expr.predicate, &cur.pred_cols);
      }
    } else if (op == LO::kProjection && kids.size() == 1 && kids[0].is_spj) {
      if (!mv.is_grouped && covers_req(kids[0].tables) &&
          preds_plausible(kids[0])) {
        could_match = true;
      }
      const bool pass_through =
          !n.expr.target_list.empty() &&
          rg::all_of(n.expr.target_list, [](const auto& ne) {
            return ne.expression && ne.expression->Type() == TT::kColumnValue;
          });
      if (pass_through) {
        cur = std::move(kids[0]);
      }
    }
    if (!mv.is_grouped && cur.is_spj && covers_req(cur.tables) &&
        preds_plausible(cur)) {
      could_match = true;
    }
    return cur;
  };
  (void)walk(walk, root);
  return could_match;
}

StatusOr<Nameds> ExpandSelect(const QueryData& q, TransactionContext& ctx) {
  if (!rg::any_of(q.select_, IsStar)) {
    return q.select_;
  }
  Nameds out;
  for (const Named& sel : q.select_) {
    if (!IsStar(sel)) {
      out.push_back(sel);
      continue;
    }
    const Col& req = ColOf(sel.expression);
    bool matched = false;
    for (const Str& rel : q.from_) {
      const Str& phys = PhysName(q.aliases_, rel);
      if (!req.schema.empty() && req.schema != rel && req.schema != phys) {
        continue;
      }
      const Schema* sc = nullptr;
      const bool lifted = LookupNonTableSchema(q, rel, &sc);
      if (!lifted) {
        const auto found = ctx.GetTable(phys);
        if (UNLIKELY(!found.HasValue())) {
          return StatusError(found.GetStatus().GetCode(),
                             found.GetStatus().GetMessage());
        }
        sc = &found.Value()->GetSchema();
      }
      if (lifted && (sc == nullptr || sc->ColumnCount() == 0)) {
        return StatusError(
            StatusCode::kNotImplemented,
            "cannot expand '*' over lifted CTE relation without schema: " +
                rel);
      }
      matched = true;
      for (size_t i = 0; i < sc->ColumnCount(); ++i) {
        out.emplace_back(Col(rel, sc->GetColumn(i).Name().name));
      }
      if (const auto s = q.samples_.find(rel);
          s != q.samples_.end() && s->second.with_weight) {
        const Col wn(rel, s->second.weight_alias);
        out.emplace_back(wn.ToString(), ColumnValueExp(wn));
      }
    }
    if (!matched) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "unknown relation in select list: " +
              (req.schema.empty() ? Str("*") : req.schema + ".*"));
    }
  }
  return out;
}

StrSet ColumnRelations(const Col& col, const Tables& tables) {
  StrSet res;
  if (const auto it =
          col.schema.empty() ? tables.end() : tables.find(col.schema);
      it != tables.end() && FindBareCol(*it->second, col.name) != nullptr) {
    return {col.schema};
  }
  for (const auto& [rel, tbl] : tables) {
    if ((col.schema.empty() || tbl->GetSchema().Name() == col.schema) &&
        FindBareCol(*tbl, col.name) != nullptr) {
      res.insert(rel);
    }
  }
  return res;
}

Nameds RewriteNotNullCounts(Nameds out, const Tables& tables) {
  for (Named& item : out) {
    if (!item.expression || item.expression->Type() != TT::kAggregateExp) {
      continue;
    }
    const auto& a = item.expression->AsAggregateExpression();
    if (a.GetType() != AT::kCount || a.Distinct() || a.HasInnerGroupBy() ||
        a.NeedsGroupContext() || !IsCol(a.Child()) ||
        ColOf(a.Child()).name == "*" || ColOf(a.Child()).name.empty()) {
      continue;
    }
    const Col& col = ColOf(a.Child());
    const StrSet rels = ColumnRelations(col, tables);
    const Column* def = rels.size() == 1
                            ? FindBareCol(*tables.at(*rels.begin()), col.name)
                            : nullptr;
    if (def == nullptr || !def->IsNotNull()) {
      continue;
    }
    item.expression = rd::CloneAggregate(a, false, Expr{});
  }
  return out;
}

struct CrossEq {
  Col left, right;
  Str left_rel, right_rel;
};
using CrossEqKey = std::pair<Col, Col>;

Opt<CrossEq> TryResolveCrossEq(const Expr& e, const Tables& tables) {
  if (!IsBin(e, BO::kEquals) || !IsCol(BinOf(e).Left()) ||
      !IsCol(BinOf(e).Right())) {
    return nullopt;
  }
  const Col& lc = ColOf(BinOf(e).Left());
  const Col& rc = ColOf(BinOf(e).Right());
  const StrSet lr = ColumnRelations(lc, tables),
               rr = ColumnRelations(rc, tables);
  return (lr.size() == 1 && rr.size() == 1 && *lr.begin() != *rr.begin())
             ? Opt<CrossEq>(CrossEq{.left = lc,
                                    .right = rc,
                                    .left_rel = *lr.begin(),
                                    .right_rel = *rr.begin()})
             : nullopt;
}

Opt<CrossEq> DirectCrossEq(const Expr& e, const Tables& tables,
                           const StrSet& blocked) {
  auto eq = TryResolveCrossEq(e, tables);
  if (!eq || blocked.contains(eq->left_rel) ||
      blocked.contains(eq->right_rel)) {
    return nullopt;
  }
  const Column* lc = FindBareCol(*tables.at(eq->left_rel), eq->left.name);
  const Column* rc = FindBareCol(*tables.at(eq->right_rel), eq->right.name);
  if (lc == nullptr || rc == nullptr || lc->Type() != rc->Type()) {
    return nullopt;
  }
  if (eq->right < eq->left) {
    std::swap(eq->left, eq->right);
    std::swap(eq->left_rel, eq->right_rel);
  }
  return eq;
}

bool PredCannotThrow(const Expr& e, const Tables& tables) {
  if (!e) {
    return false;
  }
  const EffectSummary eff =
      SummarizeEffects(e, [&](const ColumnName& col) -> const Column* {
        const StrSet rels = ColumnRelations(col, tables);
        if (rels.size() != 1) {
          return nullptr;
        }
        const auto it = tables.find(*rels.begin());
        return (it != tables.end() && it->second)
                   ? FindBareCol(*it->second, col.name)
                   : nullptr;
      });
  return !eff.may_throw || !SummarizeEffects(e).may_throw;
}

std::vector<CrossEq> InferCommonOrJoinEqs(const Exprs& conjs,
                                          const Tables& tables,
                                          const StrSet& blocked,
                                          const cascades::Memo& memo) {
  std::set<CrossEqKey> known;
  for (const Expr& c : conjs) {
    if (const auto eq = DirectCrossEq(c, tables, blocked)) {
      known.emplace(eq->left, eq->right);
    }
  }
  std::vector<CrossEq> inferred;
  for (const Expr& c : conjs) {
    if (!IsBin(c, BO::kOr) ||
        !(rd::SafePlannerExpression(memo, c) ||
          (IsPureScalarExpression(c) && PredCannotThrow(c, tables)))) {
      continue;
    }
    const Exprs brs = ::tinylamb::SplitDisjuncts(c);
    if (brs.size() < 2 || brs.size() > 64) {
      continue;
    }
    std::map<CrossEqKey, CrossEq> common;
    for (size_t bi = 0; bi < brs.size(); ++bi) {
      std::map<CrossEqKey, CrossEq> bk;
      for (const Expr& term : SplitConjuncts(brs[bi])) {
        if (const auto eq = DirectCrossEq(term, tables, blocked)) {
          bk.emplace(CrossEqKey{eq->left, eq->right}, *eq);
        }
      }
      if (bi == 0) {
        common = std::move(bk);
      } else {
        std::erase_if(common,
                      [&](const auto& p) { return !bk.contains(p.first); });
      }
    }
    for (const auto& [k, eq] : common) {
      if (known.insert(k).second) {
        inferred.push_back(eq);
      }
    }
  }
  return inferred;
}

bool CollectTouchedRels(const Expr& e, const Tables& tables, StrSet* out) {
  if (!e || e->Type() == TT::kQueryExp || e->Type() == TT::kAggregateExp) {
    return !e;
  }
  for (const Col& col : e->TouchedColumns()) {
    if (col.name == "*") {
      return false;
    }
    out->merge(ColumnRelations(col, tables));
  }
  return rg::all_of(ExpressionChildren(e), [&](const Expr& ch) {
    return CollectTouchedRels(ch, tables, out);
  });
}

// Rejects NULL and NaN (including inside arrays): SQL `=` is IEEE-unordered.
bool SelfMatchesInEquiJoin(const Value& v) {
  return v.type == VT::kNull ? false
         : v.type == VT::kDouble
             ? !std::isnan(v.value.double_value)
             : v.type != VT::kArray ||
                   rg::all_of(v.ArrayElements(), SelfMatchesInEquiJoin);
}

bool ProvenBySnapshot(const Table& outer, int o_off, std::string_view o_phys,
                      const Table& inner, int i_off, std::string_view i_phys,
                      TransactionContext& ctx, const char* tag) {
  const auto rows_of = [&](std::string_view phys) -> size_t {
    const auto st = ctx.GetStats(phys);
    if (!st.HasValue()) {
      LOG(WARN) << tag << ": GetStats failed for " << phys << ": "
                << st.GetStatus().GetMessage();
      return kMaxProofRows + 1;
    }
    return st.Value()->LiveRows();
  };
  const size_t a = rows_of(o_phys), b = rows_of(i_phys);
  if (a > kMaxProofRows || b > kMaxProofRows - a) {
    return false;
  }
  const auto scan = [&](const Table& tbl, int off, auto&& visit) {
    auto it = tbl.BeginFullScan(
        ctx.txn_, TableScanOptions{.projection = std::vector<slot_t>{
                                       static_cast<slot_t>(off)}});
    for (size_t n = 0; it.IsValid(); ++it) {
      if (++n > kMaxProofRows || !visit((*it)[0])) {
        return false;
      }
    }
    return it.GetStatus().ok();
  };
  std::unordered_set<Value> vals;
  return scan(inner, i_off,
              [&](const Value& v) {
                if (SelfMatchesInEquiJoin(v)) {
                  vals.insert(v);
                }
                return true;
              }) &&
         scan(outer, o_off, [&](const Value& v) {
           return SelfMatchesInEquiJoin(v) && vals.contains(v);
         });
}

// Snapshot-exact bounds of `column` of base table `tbl` (only its row count
// when `column` is empty) for the Stage 1b overflow proof
// (normalize::RboOptions::snapshot_column_bounds). The statistics describe
// exactly the rows this transaction sees only when they are a measured,
// unsampled full ANALYZE that no row mutation has followed: every mutation
// start and every commit bumps Table::LayoutGeneration, ModificationCount and
// the unanalyzed-mutation bound stay zero, and nothing was rewritten in place.
// Statistics are read at the transaction's MVCC snapshot, so an older snapshot
// sees the statistics of its own time, whose LayoutGeneration no longer
// matches once rows changed afterwards. A transaction with its own writes or
// an uncommitted ANALYZE fails closed, as do NaN, +-Inf (kept in min/max),
// inexact or truncated extremes, BOOL, UINT64 and non-INT64/DOUBLE columns.
std::optional<normalize::SnapshotColumnBounds> SnapshotExactColumnBounds(
    TransactionContext& ctx, const Table& tbl, std::string_view phys,
    const Str& column) {
  if (phys.empty() || ctx.HasUncommittedStatsUpdate() ||
      !ctx.txn_.WriteSetEmpty()) {
    return std::nullopt;
  }
  const auto st_or = ctx.GetStats(phys);
  if (!st_or.HasValue() || st_or.Value() == nullptr) {
    return std::nullopt;
  }
  const TableStatistics& st = *st_or.Value();
  const Schema& sc = tbl.GetSchema();
  const uint64_t gen = st.LayoutGeneration();
  const std::optional<uint64_t> delta = tbl.UnanalyzedMutationUpperBound(gen);
  if (!st.IsMeasured() || st.IsSampled() || st.ModificationCount() != 0 ||
      st.DeletedModificationCount() != 0 || gen == 0 ||
      gen != tbl.LayoutGeneration() || tbl.RowsRewrittenInPlace() ||
      !delta.has_value() || *delta != 0 || st.Columns() != sc.ColumnCount()) {
    return std::nullopt;
  }
  normalize::SnapshotColumnBounds out{.rows = st.Rows()};
  if (column.empty()) {
    return out;
  }
  std::optional<size_t> idx;
  for (size_t i = 0; i < sc.ColumnCount(); ++i) {
    if (IdentifierEquals(sc.GetColumn(i).Name().name, column)) {
      if (idx.has_value()) {
        return std::nullopt;
      }
      idx = i;
    }
  }
  if (!idx.has_value()) {
    return std::nullopt;
  }
  const Column& col = sc.GetColumn(*idx);
  const ColumnStats& cs = st.Column(*idx);
  const VT t = col.Type();
  if (col.IsBool() || col.IsUnsigned() || col.IsVector() ||
      !rd::OneOf(t, VT::kInt64, VT::kDouble) || cs.Type() != t ||
      cs.IsUnsigned() || cs.IsBool() || cs.NanCount() != 0) {
    return std::nullopt;
  }
  const auto& mm = cs.MinMax();
  if (cs.NonNullCount() == 0) {
    if (mm.has_value()) {
      return std::nullopt;
    }
    return out;  // Every value is NULL.
  }
  if (!mm.has_value() || !mm->min_exact || !mm->max_exact ||
      mm->min_truncated || mm->max_truncated || mm->min_value.type != t ||
      mm->max_value.type != t || mm->min_value.IsUnsigned() ||
      mm->max_value.IsUnsigned()) {
    return std::nullopt;
  }
  out.type = t;
  if (t == VT::kInt64) {
    out.int_lo = mm->min_value.value.int_value;
    out.int_hi = mm->max_value.value.int_value;
    return out.int_lo <= out.int_hi ? std::optional(out) : std::nullopt;
  }
  out.dbl_lo = mm->min_value.value.double_value;
  out.dbl_hi = mm->max_value.value.double_value;
  return std::isfinite(out.dbl_lo) && std::isfinite(out.dbl_hi) &&
                 out.dbl_lo <= out.dbl_hi
             ? std::optional(out)
             : std::nullopt;
}

bool ProvenByFk(const Column& oc, const Str& o_rel, const Str& o_name,
                const Table& o_tbl, const Str& /*i_rel*/,
                std::string_view i_phys, const Table& i_tbl, const Str& i_name,
                const Exprs& conjs) {
  const std::string_view catalog_name = i_tbl.GetSchema().Name();
  auto target_matches = [&](std::string_view ref_tbl) {
    return !catalog_name.empty()
               ? IdentifierEquals(ref_tbl, catalog_name)
               : (!i_phys.empty() && IdentifierEquals(ref_tbl, i_phys));
  };
  bool matched = false;
  for (const TableForeignKey& fk : o_tbl.EnforcedForeignKeys()) {
    if (fk.child_columns.size() == 1 && fk.parent_columns.size() == 1 &&
        IdentifierEquals(fk.child_columns[0], o_name) &&
        target_matches(fk.parent_table) &&
        IdentifierEquals(fk.parent_columns[0], i_name)) {
      matched = true;
      break;
    }
  }
  if (!matched) {
    return false;
  }
  return oc.IsNotNull() || rg::any_of(conjs, [&](const Expr& c) {
           if (!IsUn(c, UO::kIsNotNull) || !IsCol(UnOf(c).Child())) {
             return false;
           }
           const Col& t = ColOf(UnOf(c).Child());
           if (t.name != o_name) {
             return false;
           }
           if (!t.schema.empty()) {
             return t.schema == o_rel;
           }
           return FindBareCol(i_tbl, o_name) == nullptr;
         });
}

bool CheckUniqueJoinPair(const Table& dt, const Str& dn, const Table& kt,
                         const Str& kn, int* d_off = nullptr,
                         int* k_off = nullptr, const Column** k_out = nullptr) {
  const Column* dc = FindBareCol(dt, dn, d_off);
  const Column* kc = FindBareCol(kt, kn, k_off);
  if (dc == nullptr || kc == nullptr || dc->Type() != kc->Type() ||
      dc->IsUnsigned() != kc->IsUnsigned() ||
      dc->GetCollation() != kc->GetCollation() ||
      CollationOf(dc->GetCollation()) == Collation::kCaseInsensitive ||
      !IsUniqueOrPk(*dc)) {
    return false;
  }
  if (k_out != nullptr) {
    *k_out = kc;
  }
  return true;
}

enum class ProofKind : uint8_t { kNone, kFk, kSnap };

ProofKind ProvenFkOrSnap(const Column& oc, const Str& o_rel, const Str& o_name,
                         int o_off, const Table& ot, std::string_view o_phys,
                         const Str& i_rel, const Str& i_name, int i_off,
                         const Table& it, std::string_view i_phys,
                         const Exprs& conjs, TransactionContext& ctx,
                         bool allow_snap, const char* tag) {
  if (ProvenByFk(oc, o_rel, o_name, ot, i_rel, i_phys, it, i_name, conjs)) {
    return ProofKind::kFk;
  }
  return (allow_snap &&
          ProvenBySnapshot(ot, o_off, o_phys, it, i_off, i_phys, ctx, tag))
             ? ProofKind::kSnap
             : ProofKind::kNone;
}

void MarkProvenOneToOneJoins(const QueryData& q, TransactionContext& ctx,
                             cascades::Memo& memo, bool allow_snap) {
  if (q.order_expressions_.empty() || !q.limit_count_.has_value() ||
      *q.limit_count_ == 0 || q.from_.size() != 2) {
    return;
  }
  auto tables_opt = LoadTables(q, ctx);
  if (!tables_opt) {
    return;
  }
  const Tables& tables = *tables_opt;
  const Exprs conjs = SplitConjuncts(q.where_);
  Opt<CrossEq> edge;
  Cols nn_cols;
  for (const Expr& c : conjs) {
    if (IsBin(c, BO::kEquals)) {
      if (edge) {
        return;
      }
      edge = TryResolveCrossEq(c, tables);
      if (!edge) {
        return;
      }
    } else if (IsUn(c, UO::kIsNotNull) && IsCol(UnOf(c).Child())) {
      nn_cols.push_back(ColOf(UnOf(c).Child()));
    } else {
      return;
    }
  }
  if (!edge || !rg::all_of(nn_cols, [&](const Col& t) {
        const StrSet rels = ColumnRelations(t, tables);
        return rels.size() == 1 && ((*rels.begin() == edge->left_rel &&
                                     t.name == edge->left.name) ||
                                    (*rels.begin() == edge->right_rel &&
                                     t.name == edge->right.name));
      })) {
    return;
  }
  for (int dir = 0; dir < 2; ++dir) {
    const Str& o_rel = dir == 0 ? edge->left_rel : edge->right_rel;
    const Str& i_rel = dir == 0 ? edge->right_rel : edge->left_rel;
    const Str& on = (dir == 0 ? edge->left : edge->right).name;
    const Str& in = (dir == 0 ? edge->right : edge->left).name;
    const Table& ot = *tables.at(o_rel);
    const Table& it = *tables.at(i_rel);
    int o_off = 0, i_off = 0;
    const Column* oc = FindBareCol(ot, on, &o_off);
    const Column* ic = FindBareCol(it, in, &i_off);
    if (oc == nullptr || ic == nullptr || !IsUniqueOrPk(*ic) ||
        !ic->IsNotNull()) {
      continue;
    }
    const ProofKind pk =
        ProvenFkOrSnap(*oc, o_rel, on, o_off, ot, PhysName(q.aliases_, o_rel),
                       i_rel, in, i_off, it, PhysName(q.aliases_, i_rel), conjs,
                       ctx, allow_snap, "TopN 1:1 proof");
    if (pk != ProofKind::kNone) {
      memo.MarkProvenOneToOne(o_rel, i_rel, pk == ProofKind::kSnap);
    }
  }
}

Exprs NormalizeOrdering(const Exprs& ordering, const Nameds& outputs) {
  Exprs out;
  for (const Expr& e : ordering) {
    const auto it =
        !e ? outputs.end() : rg::find_if(outputs, [&](const Named& o) {
          return !o.name.empty() && o.expression &&
                 o.expression->ToString() == e->ToString();
        });
    out.push_back((it != outputs.end() && !it->name.empty())
                      ? ColumnValueExp(it->name)
                      : e);
  }
  return out;
}

bool SafeDet(const Expr& e) {
  return e && e->Type() != TT::kQueryExp && e->Type() != TT::kAggregateExp &&
         (e->Type() != TT::kFunctionCallExp ||
          GetFunctionVolatility(e->AsFunctionCallExpression().FuncName()) ==
              Volatility::kImmutable) &&
         rg::all_of(ExpressionChildren(e), SafeDet);
}
bool SafeNoThrow(const Expr& e) {
  return SafeDet(e) && ExpressionCannotThrowForPlanner(e);
}

Schema BuildRelSchema(const Schema& src, const Str& rel, bool qualify,
                      const QueryData* q) {
  const auto s = q != nullptr ? q->samples_.find(rel)
                              : decltype(q->samples_)::const_iterator{};
  const bool wt =
      q != nullptr && s != q->samples_.end() && s->second.with_weight;
  if (!qualify && !wt) {
    return src;
  }
  std::vector<Column> cols;
  cols.reserve(src.ColumnCount() + (wt ? 1U : 0U));
  for (size_t i = 0; i < src.ColumnCount(); ++i) {
    Column c = src.GetColumn(i);
    if (qualify) {
      c.Name().schema = rel;
    }
    cols.push_back(std::move(c));
  }
  if (wt) {
    cols.emplace_back(Col(rel, s->second.weight_alias), VT::kDouble);
  }
  return {qualify ? rel : "", std::move(cols)};
}

Opt<TT> TryTypeTag(const Expr& e, const Schema& sc, bool allow_empty = false) {
  if (!e || (!allow_empty && sc.ColumnCount() == 0)) {
    return nullopt;
  }
  try {
    const TT tag = e->ResultType(sc).GetType();
    return tag == TT::kInvalid ? nullopt : Opt<TT>(tag);
  } catch (const std::exception& ex) {
    LOG(WARN) << "TryResolveExpressionTypeTag: ResultType failed: "
              << ex.what();
    return nullopt;
  }
}

bool ConstMatchesDomain(const Expr& key, const Value& c, const Schema& sc) {
  const auto kt = TryTypeTag(key, sc);
  if (!kt) {
    return true;
  }
  switch (*kt) {
    case TT::kBigInt:
      return c.type == VT::kInt64 && !c.IsUnsigned();
    case TT::kDouble:
      return c.type == VT::kDouble;
    case TT::kNumeric:
      return c.type == VT::kNumeric;
    case TT::kVarChar:
      return c.type == VT::kVarChar;
    case TT::kDate:
      return c.type == VT::kDate;
    case TT::kTimestamp:
      return c.type == VT::kTimestamp;
    case TT::kDatetime:
      return c.type == VT::kDatetime;
    case TT::kTime:
      return c.type == VT::kTime;
    case TT::kInterval:
      return c.type == VT::kInterval;
    default:
      return true;
  }
}

Opt<Value> NormConstCollation(const Expr& key, const Value& c,
                              const Schema& sc) {
  if (CollationOfExpression(key, sc) != Collation::kCaseInsensitive ||
      c.type != VT::kVarChar) {
    return c;
  }
  return c.Collation() == static_cast<uint8_t>(Collation::kBinary)
             ? nullopt
             : Opt<Value>(c.WithCollation(
                   static_cast<uint8_t>(Collation::kCaseInsensitive)));
}

Collation ValColl(const Value& v) {
  return v.type == VT::kVarChar ? CollationOf(v) : Collation::kNone;
}
bool HasCollation(const Expr& e) {
  return e && ((e->Type() == TT::kFunctionCallExp &&
                e->AsFunctionCallExpression().FuncName() == "collate") ||
               (IsConst(e) && ValColl(ValOf(e)) != Collation::kNone) ||
               rg::any_of(ExpressionChildren(e), HasCollation));
}

Opt<Collation> EffectiveCollation(const Expr& e, const Schema& sc) {
  if (!e) {
    return nullopt;
  }
  if (const auto t = TryTypeTag(e, sc); t && *t != TT::kVarChar) {
    return Collation::kNone;
  }
  if (IsConst(e)) {
    return ValColl(ValOf(e));
  }
  if (const Collation ec = CollationOfExpression(e); ec != Collation::kNone) {
    return ec;
  }
  const auto col_coll = [&](const Col& c) -> Opt<Collation> {
    const int off = sc.Offset(c);
    return off < 0
               ? nullopt
               : Opt<Collation>(CollationOf(
                     sc.GetColumn(static_cast<size_t>(off)).GetCollation()));
  };
  if (IsCol(e)) {
    return sc.ColumnCount() == 0 ? Opt<Collation>(Collation::kNone)
                                 : col_coll(ColOf(e));
  }
  const bool cols_ok = sc.ColumnCount() == 0 ||
                       rg::all_of(e->TouchedColumns(), [&](const Col& c) {
                         return col_coll(c) == Collation::kNone;
                       });
  return (cols_ok && !HasCollation(e)) ? Opt<Collation>(Collation::kNone)
                                       : nullopt;
}

Expr RewritePrefixLike(const Expr& e, const Schema& sc) {
  if (!IsBin(e, BO::kLike) || !IsConst(BinOf(e).Right()) ||
      ContainsParameterSlot(e)) {
    return e;
  }
  const auto& b = BinOf(e);
  const Value pat = ValOf(b.Right());
  const bool col_ci =
      CollationOfExpression(b.Left(), sc) == Collation::kCaseInsensitive;
  if (pat.IsNull() || pat.type != VT::kVarChar ||
      (col_ci ? pat.Collation() == static_cast<uint8_t>(Collation::kBinary)
              : pat.IsCaseInsensitive())) {
    return e;
  }
  const std::string_view text = pat.value.varchar_value;
  if (text.size() < 2 || text.back() != '%' ||
      text.find_first_of("%_\\", 0) != text.size() - 1 ||
      rg::any_of(
          text, [](char c) { return static_cast<unsigned char>(c) >= 0x80; }) ||
      (IsConst(b.Left()) && ValOf(b.Left()).IsCaseInsensitive()) ||
      !SafeToReduceEvaluationCountWithSchema(b.Left(), sc)) {
    return e;
  }
  const std::string_view pfx = text.substr(0, text.size() - 1);
  Str lo = col_ci ? FoldCaseForCollation(pfx) : Str(pfx);
  Str hi = lo;
  while (!hi.empty() && static_cast<unsigned char>(hi.back()) == 0xffU) {
    hi.pop_back();
  }
  if (hi.empty()) {
    return e;
  }
  if (col_ci) {
    const auto last = static_cast<unsigned char>(hi.back());
    if (last >= 0x7fU) {
      return e;
    }
    // Under ASCII lowercase folding, 'A'..'Z' (0x41..0x5A) fold to 'a'..'z'
    // (0x61..0x7A), so the smallest folded byte strictly greater than '@'
    // (0x40) is '[' (0x5B), not 'A'.
    hi.back() = (last == '@') ? '[' : static_cast<char>(last + 1);
    if (FoldCaseForCollation(hi) != hi || hi <= lo) {
      return e;
    }
  } else {
    const auto last = static_cast<unsigned char>(hi.back());
    // Avoid signed-char overflow UB and producing an invalid UTF-8 0x80 byte.
    if (last >= 0x7fU) {
      return e;
    }
    hi.back() = static_cast<char>(last + 1);
  }
  return BinaryExpressionExp(
      BinaryExpressionExp(b.Left(), BO::kGreaterThanEquals,
                          ConstantValueExp(Value(std::move(lo)))),
      BO::kAnd,
      BinaryExpressionExp(b.Left(), BO::kLessThan,
                          ConstantValueExp(Value(std::move(hi)))));
}

struct SimpleCmp {
  Expr key;
  BO op;
  Value val;
};

Opt<SimpleCmp> ExtractSimpleCmp(const Expr& e, bool mirror_eq = false) {
  if (!e || e->Type() != TT::kBinaryExp) {
    return nullopt;
  }
  const auto& b = BinOf(e);
  if (!IsCmp(b.Op()) || !b.Left() || !b.Right()) {
    return nullopt;
  }
  const bool rhs_c = !IsConst(b.Left()) && IsConst(b.Right());
  const bool lhs_eq = mirror_eq && b.Op() == BO::kEquals && IsConst(b.Left()) &&
                      !IsConst(b.Right());
  if (!rhs_c && !lhs_eq) {
    return nullopt;
  }
  const Expr& key = rhs_c ? b.Left() : b.Right();
  const Expr& val = rhs_c ? b.Right() : b.Left();
  return (SafeNoThrow(key) && !ValOf(val).IsNull())
             ? Opt<SimpleCmp>(
                   SimpleCmp{.key = key, .op = b.Op(), .val = ValOf(val)})
             : nullopt;
}

Opt<SimpleCmp> NormStaticCmp(const Expr& e, const Schema& sc) {
  auto cmp = ContainsParameterSlot(e) ? nullopt : ExtractSimpleCmp(e);
  if (!cmp || !ConstMatchesDomain(cmp->key, cmp->val, sc)) {
    return nullopt;
  }
  auto norm = NormConstCollation(cmp->key, cmp->val, sc);
  return norm ? Opt<SimpleCmp>(SimpleCmp{
                    .key = cmp->key, .op = cmp->op, .val = std::move(*norm)})
              : nullopt;
}

Opt<bool> EvalConst(BO op, const Value& l, const Value& r) {
  auto res = TryEvaluateBinary(op, l, r);
  return (!res.HasValue() || res.Value().IsNull())
             ? nullopt
             : Opt<bool>(res.Value().Truthy());
}

// Lean proof: lean/TinylambOpt/Optimizer/ScalarOverflowAndCoreAlgebra.lean
bool PropagateEqConsts(Exprs* conjs, const Schema& sc,
                       bool* safe_to_fold_false = nullptr) {
  struct EqClass {
    Exprs members;
    Opt<Value> val;
    Expr node;
  };
  std::vector<EqClass> cls;
  const auto find_cls = [&](const Expr& m) -> size_t {
    for (size_t i = 0; i < cls.size(); ++i) {
      if (rg::any_of(cls[i].members, [&](const Expr& c) {
            return SamePrintedExpression(c, m);
          })) {
        return i;
      }
    }
    cls.push_back({{m}, nullopt, {}});
    return cls.size() - 1;
  };
  const auto compat = [&](const BinaryExpression& b) {
    if (IsConst(b.Left()) || IsConst(b.Right())) {
      return false;
    }
    const auto norm_tt = [](TT t) {
      return t == TT::kInteger ? TT::kBigInt : t;
    };
    const auto is_ec_scalar = [](TT t) {
      return rd::OneOf(t, TT::kBigInt, TT::kDouble, TT::kNumeric, TT::kVarChar,
                       TT::kBytes, TT::kDate, TT::kTimestamp, TT::kDatetime,
                       TT::kTime, TT::kInterval);
    };
    const auto lt = TryTypeTag(b.Left(), sc), rt = TryTypeTag(b.Right(), sc);
    const auto lc = EffectiveCollation(b.Left(), sc);
    const auto rc = EffectiveCollation(b.Right(), sc);
    // Fail closed when either type or collation is unknown, non-scalar, or
    // mismatched (prevents INT64=DOUBLE=INT64 and mixed binary/und:ci ECs).
    if (!lt || !rt || norm_tt(*lt) != norm_tt(*rt) ||
        !is_ec_scalar(norm_tt(*lt)) || !lc || !rc ||
        (*lc == Collation::kCaseInsensitive) !=
            (*rc == Collation::kCaseInsensitive)) {
      return false;
    }
    if (IsCol(b.Left()) && IsCol(b.Right())) {
      const int lo = sc.Offset(ColOf(b.Left()));
      const int ro = sc.Offset(ColOf(b.Right()));
      if (lo < 0 || ro < 0) {
        return false;
      }
      const Column& lcol = sc.GetColumn(static_cast<size_t>(lo));
      const Column& rcol = sc.GetColumn(static_cast<size_t>(ro));
      if (lcol.Type() != rcol.Type() ||
          lcol.IsUnsigned() != rcol.IsUnsigned() ||
          lcol.IsVector() != rcol.IsVector() ||
          lcol.GetCollation() != rcol.GetCollation()) {
        return false;
      }
    }
    return true;
  };
  for (const Expr& c : *conjs) {
    if (!IsBin(c, BO::kEquals) || !SafeNoThrow(BinOf(c).Left()) ||
        !SafeNoThrow(BinOf(c).Right()) || !compat(BinOf(c))) {
      continue;
    }
    const auto& b = BinOf(c);
    const size_t l = find_cls(b.Left()), r = find_cls(b.Right());
    if (l != r) {
      cls[l].members.insert(cls[l].members.end(), cls[r].members.begin(),
                            cls[r].members.end());
      cls.erase(cls.begin() + static_cast<std::ptrdiff_t>(r));
    }
  }
  constexpr size_t kNoIdx = std::numeric_limits<size_t>::max();
  std::vector<char> absorbed(conjs->size(), 0);
  std::vector<size_t> absorbed_cls(conjs->size(), kNoIdx);
  std::vector<Expr> absorbed_key(conjs->size());
  std::vector<size_t> first_absorbed_pos(cls.size(), kNoIdx);
  for (size_t i = 0; i < conjs->size(); ++i) {
    const Expr& c = (*conjs)[i];
    Opt<SimpleCmp> cmp = ExtractSimpleCmp(c, /*mirror_eq=*/true);
    Expr cnode =
        cmp ? (IsConst(BinOf(c).Right()) ? BinOf(c).Right() : BinOf(c).Left())
            : Expr{};
    if (!cmp || cmp->op != BO::kEquals ||
        !ConstMatchesDomain(cmp->key, cmp->val, sc)) {
      continue;
    }
    const auto kc = EffectiveCollation(cmp->key, sc);
    const auto norm = (kc && (*kc == Collation::kCaseInsensitive ||
                              ValColl(cmp->val) != Collation::kCaseInsensitive))
                          ? NormConstCollation(cmp->key, cmp->val, sc)
                          : nullopt;
    if (!norm) {
      continue;
    }
    const size_t ci = find_cls(cmp->key);
    if (ci >= first_absorbed_pos.size()) {
      first_absorbed_pos.resize(cls.size(), kNoIdx);
    }
    EqClass& ec = cls[ci];
    if ((ContainsParameterSlot(cnode) && (ec.members.size() > 1 || ec.val)) ||
        (ec.val && ec.node && ContainsParameterSlot(ec.node))) {
      continue;
    }
    if (ec.val && EvalConst(BO::kEquals, *ec.val, *norm) == false) {
      if (safe_to_fold_false != nullptr) {
        const size_t prev_i = first_absorbed_pos[ci];
        bool ok = true;
        for (size_t k = 0; k < conjs->size(); ++k) {
          if (k != i && k != prev_i && !SafeNoThrow((*conjs)[k])) {
            ok = false;
            break;
          }
        }
        *safe_to_fold_false = ok;
      }
      return false;
    }
    if (!ec.val) {
      first_absorbed_pos[ci] = i;
    }
    ec.val = *norm;
    ec.node = cnode;
    absorbed[i] = 1;
    absorbed_cls[i] = ci;
    absorbed_key[i] = cmp->key;
  }
  // Emit each `member = const` in place at its earliest justifying conjunct so
  // guards like `a = 1 AND DIV(10, b) > 1` are never moved past throwing or
  // volatile siblings, and later equalities are never hoisted ahead of them.
  const size_t init_cls_count = cls.size();
  std::vector<std::vector<char>> member_emitted(init_cls_count);
  std::vector<std::vector<char>> member_seen(init_cls_count);
  for (size_t ci = 0; ci < init_cls_count; ++ci) {
    if (cls[ci].val) {
      member_emitted[ci].assign(cls[ci].members.size(), 0);
      member_seen[ci].assign(cls[ci].members.size(), 0);
    }
  }
  const auto has_unsafe_between = [&](size_t from, size_t to) {
    for (size_t k = from + 1; k < to; ++k) {
      if (!SafeNoThrow((*conjs)[k])) {
        return true;
      }
    }
    return false;
  };
  const auto mark_seen = [&](size_t ci, const Expr& m) {
    if (ci >= init_cls_count || !cls[ci].val) {
      return;
    }
    for (size_t mi = 0; mi < cls[ci].members.size(); ++mi) {
      if (SamePrintedExpression(cls[ci].members[mi], m)) {
        member_seen[ci][mi] = 1;
        return;
      }
    }
  };
  const auto emit_member = [&](size_t ci, size_t mi, Exprs& dst) {
    if (member_emitted[ci][mi] != 0) {
      return;
    }
    member_emitted[ci][mi] = 1;
    // Reuse original node so ParameterSlots stay bound across replays.
    const Expr rhs =
        cls[ci].node ? cls[ci].node : Expr(ConstantValueExp(*cls[ci].val));
    dst.push_back(BinaryExpressionExp(cls[ci].members[mi], BO::kEquals, rhs));
  };
  const auto emit_seen = [&](size_t ci, Exprs& dst) {
    if (ci >= init_cls_count || !cls[ci].val) {
      return;
    }
    for (size_t mi = 0; mi < cls[ci].members.size(); ++mi) {
      if (member_seen[ci][mi] != 0) {
        emit_member(ci, mi, dst);
      }
    }
  };
  Exprs out;
  out.reserve(conjs->size() + init_cls_count);
  for (size_t i = 0; i < conjs->size(); ++i) {
    const Expr& c = (*conjs)[i];
    if (absorbed[i] != 0) {
      const size_t ci = absorbed_cls[i];
      mark_seen(ci, absorbed_key[i]);
      emit_seen(ci, out);
      continue;
    }
    bool rep = false;
    size_t eq_ci = kNoIdx;
    if (IsBin(c, BO::kEquals) && compat(BinOf(c))) {
      const auto& b = BinOf(c);
      // Preserve cross-relation column equalities so joins (including outer
      // join ON clauses) keep their equijoin key instead of degrading to a
      // cross/nested-loop join.
      const bool cross_rel_eq =
          IsCol(b.Left()) && IsCol(b.Right()) &&
          !ColOf(b.Left()).schema.empty() && !ColOf(b.Right()).schema.empty() &&
          !IdentifierEquals(ColOf(b.Left()).schema, ColOf(b.Right()).schema);
      const size_t lg = find_cls(b.Left());
      if (lg < init_cls_count && lg == find_cls(b.Right()) &&
          cls[lg].val.has_value()) {
        eq_ci = lg;
        mark_seen(lg, b.Left());
        mark_seen(lg, b.Right());
        if (!cross_rel_eq) {
          const size_t pos = first_absorbed_pos[lg];
          rep = pos <= i || !has_unsafe_between(i, pos);
        }
      }
    }
    if (!rep) {
      out.push_back(c);
    }
    if (eq_ci != kNoIdx && first_absorbed_pos[eq_ci] <= i) {
      emit_seen(eq_ci, out);
    }
  }
  for (size_t ci = 0; ci < init_cls_count; ++ci) {
    if (cls[ci].val) {
      for (size_t mi = 0; mi < cls[ci].members.size(); ++mi) {
        emit_member(ci, mi, out);
      }
    }
  }
  *conjs = std::move(out);
  return true;
}

bool CmpContradicts(const SimpleCmp& l, const SimpleCmp& r) {
  if (l.op == BO::kEquals || r.op == BO::kEquals) {
    const SimpleCmp& eq = l.op == BO::kEquals ? l : r;
    const SimpleCmp& ot = l.op == BO::kEquals ? r : l;
    return EvalConst(ot.op, eq.val, ot.val) == false;
  }
  const bool lr = IsLo(l.op) && IsHi(r.op);
  if (!lr && !(IsHi(l.op) && IsLo(r.op))) {
    return false;
  }
  const SimpleCmp& lo = lr ? l : r;
  const SimpleCmp& hi = lr ? r : l;
  return EvalConst(BO::kGreaterThan, lo.val, hi.val).value_or(false) ||
         (EvalConst(BO::kEquals, lo.val, hi.val).value_or(false) &&
          (lo.op == BO::kGreaterThan || hi.op == BO::kLessThan));
}

Opt<std::pair<const InExpression*, bool>> ExtractIn(const Expr& e) {
  const bool neg = IsUn(e, UO::kNot);
  const Expr t = neg ? UnOf(e).Child() : e;
  return (t && t->Type() == TT::kInExp)
             ? Opt<std::pair<const InExpression*, bool>>(
                   {&t->AsInExpression(), neg})
             : nullopt;
}

Expr SimplifyFilter(const Expr& pred, const Schema& sc) {
  Exprs conjs;
  for (const Expr& p : SplitConjuncts(pred)) {
    Exprs rw = SplitConjuncts(RewritePrefixLike(p, sc));
    conjs.insert(conjs.end(), rw.begin(), rw.end());
  }
  const auto siblings_safe = [&](size_t skip_a, size_t skip_b) {
    for (size_t k = 0; k < conjs.size(); ++k) {
      if (k != skip_a && k != skip_b && !SafeNoThrow(conjs[k])) {
        return false;
      }
    }
    return true;
  };
  for (size_t ci = 0; ci < conjs.size(); ++ci) {
    Expr& c = conjs[ci];
    if (!c || c->Type() != TT::kBinaryExp) {
      continue;
    }
    const auto& b = BinOf(c);
    const auto t =
        (SamePrintedExpression(b.Left(), b.Right()) && SafeNoThrow(b.Left()))
            ? TryTypeTag(b.Left(), sc, true)
            : nullopt;
    if (!t || (*t != TT::kBigInt && *t != TT::kVarChar && *t != TT::kDate &&
               *t != TT::kTimestamp && *t != TT::kDatetime && *t != TT::kTime &&
               *t != TT::kInterval)) {
      continue;
    }
    if (b.Op() == BO::kEquals || b.Op() == BO::kLessThanEquals ||
        b.Op() == BO::kGreaterThanEquals) {
      c = UnaryExpressionExp(b.Left(), UO::kIsNotNull);
    } else if ((b.Op() == BO::kNotEquals || b.Op() == BO::kLessThan ||
                b.Op() == BO::kGreaterThan) &&
               siblings_safe(ci, ci)) {
      return False();
    }
  }
  const auto opp = [](const Expr& a, const Expr& b, UO o1, UO o2) {
    return ((IsUn(a, o1) && IsUn(b, o2)) || (IsUn(a, o2) && IsUn(b, o1))) &&
           SafeNoThrow(UnOf(a).Child()) &&
           SamePrintedExpression(UnOf(a).Child(), UnOf(b).Child());
  };
  const auto in_subset = [&sc](const InExpression& sub_in,
                               const InExpression& sup_in) {
    if (sub_in.list_.empty() || sup_in.list_.empty() ||
        !rg::all_of(sup_in.list_, SafeNoThrow)) {
      return false;
    }
    Collation coll = Collation::kNone;
    if (IsCol(sub_in.child_)) {
      const int off = sc.Offset(ColOf(sub_in.child_));
      if (off >= 0) {
        coll =
            CollationOf(sc.GetColumn(static_cast<size_t>(off)).GetCollation());
      }
    }
    return rg::all_of(sub_in.list_, [&](const Expr& a) {
      if (!IsConst(a) || ContainsParameterSlot(a) || ValOf(a).IsNull()) {
        return false;
      }
      return rg::any_of(sup_in.list_, [&](const Expr& b) {
        if (!IsConst(b) || ContainsParameterSlot(b) || ValOf(b).IsNull()) {
          return false;
        }
        const Value& va = ValOf(a);
        const Value& vb = ValOf(b);
        return va.type == vb.type && va.IsUnsigned() == vb.IsUnsigned() &&
               CompareUnderCollation(va, vb, coll) == 0;
      });
    });
  };
  for (size_t i = 0; i < conjs.size(); ++i) {
    const auto li = ExtractIn(conjs[i]);
    for (size_t j = i + 1; j < conjs.size(); ++j) {
      const auto ri = li ? ExtractIn(conjs[j]) : nullopt;
      if ((opp(conjs[i], conjs[j], UO::kIsTrue, UO::kIsFalse) ||
           opp(conjs[i], conjs[j], UO::kIsNull, UO::kIsNotNull) ||
           (ri && li->second != ri->second && SafeNoThrow(li->first->child_) &&
            SamePrintedExpression(li->first->child_, ri->first->child_) &&
            in_subset(li->second ? *ri->first : *li->first,
                      li->second ? *li->first : *ri->first))) &&
          siblings_safe(i, j)) {
        return False();
      }
    }
  }
  bool eq_safe_to_fold = false;
  if (!PropagateEqConsts(&conjs, sc, &eq_safe_to_fold) && eq_safe_to_fold) {
    return False();
  }
  std::vector<Opt<SimpleCmp>> cmps;
  for (const Expr& c : conjs) {
    cmps.push_back(NormStaticCmp(c, sc));
  }
  std::vector<bool> keep(conjs.size(), true);
  for (size_t i = 0; i < cmps.size(); ++i) {
    if (!cmps[i].has_value()) {
      continue;
    }
    const SimpleCmp& l = *cmps[i];
    for (size_t j = i + 1; j < cmps.size(); ++j) {
      if (!cmps[j].has_value()) {
        continue;
      }
      const SimpleCmp& r = *cmps[j];
      if (!SamePrintedExpression(l.key, r.key)) {
        continue;
      }
      if (CmpContradicts(l, r)) {
        if (siblings_safe(i, j)) {
          return False();
        }
        continue;
      }
      if (l.val.IsCaseInsensitive() != r.val.IsCaseInsensitive()) {
        continue;
      }
      if (l.op == BO::kEquals || r.op == BO::kEquals) {
        keep[l.op == BO::kEquals ? j : i] = false;
        continue;
      }
      const bool both_lo = IsLo(l.op) && IsLo(r.op);
      if (!both_lo && !(IsHi(l.op) && IsHi(r.op))) {
        continue;
      }
      const auto lg = EvalConst(BO::kGreaterThan, l.val, r.val);
      const auto rg_v = EvalConst(BO::kGreaterThan, r.val, l.val);
      if (lg && rg_v) {
        if (*lg || *rg_v) {
          keep[(*lg == both_lo) ? j : i] = false;
        } else if (const auto eq = EvalConst(BO::kEquals, l.val, r.val);
                   eq && *eq) {
          // Only fold equal bounds when `=` is true; for IEEE NaN both `>`
          // comparisons are false and dropping the NaN bound would widen the
          // predicate.
          const bool ls = l.op == BO::kGreaterThan || l.op == BO::kLessThan;
          const bool rs = r.op == BO::kGreaterThan || r.op == BO::kLessThan;
          keep[(ls != rs && !ls) ? i : j] = false;
        }
      }
    }
  }
  Exprs reduced;
  for (size_t i = 0; i < conjs.size(); ++i) {
    if (!keep[i]) {
      continue;
    }
    const Exprs brs = IsBin(conjs[i], BO::kOr)
                          ? ::tinylamb::SplitDisjuncts(conjs[i])
                          : Exprs{};
    if (!brs.empty() && siblings_safe(i, i) &&
        rg::all_of(brs, [&](const Expr& br) {
          const Expr f = SimplifyFilter(br, sc);
          return IsConst(f) && !ContainsParameterSlot(f) &&
                 !ValOf(f).Truthy() && !ValOf(f).IsNull();
        })) {
      return False();
    }
    reduced.push_back(conjs[i]);
  }
  return CombineConjuncts(reduced);
}

bool ConjunctRels(const Expr& c, const Tables& tables, const StrSet& opaque,
                  StrSet* rels) {
  for (const Col& col : c->TouchedColumns()) {
    if (!col.schema.empty()) {
      if (!tables.contains(col.schema) && !opaque.contains(col.schema)) {
        return false;
      }
      rels->insert(col.schema);
      continue;
    }
    bool hit = false;
    for (const auto& [rel, tbl] : tables) {
      if (tbl->GetSchema().Offset(col) >= 0) {
        rels->insert(rel);
        hit = true;
      }
    }
    if (!hit) {
      return false;
    }
  }
  return true;
}

bool CollationAtLeastAsFine(Collation a, Collation b) {
  const auto is_bin = [](Collation c) {
    return c == Collation::kNone || c == Collation::kBinary;
  };
  return a == b ||
         (is_bin(a) && (is_bin(b) || b == Collation::kCaseInsensitive));
}

bool LeftDeepLeftJoinSpine(const QueryData& q);

// Stage 1a: rewrite ORDER BY expressions and drop redundant keys (constants,
// WHERE-proven EC constants, duplicate/same-EC keys, and keys functionally
// determined by a preceding unique prefix / GROUP BY / exact-key FD).
StatusOr<size_t> NormalizeOrderBy(const QueryData& qd, const Tables& tables,
                                  const Schema& in_sc,
                                  const ExpressionRewriter& val_rw,
                                  Opt<QueryData>* out, bool* shortened_out) {
  if (qd.order_expressions_.empty()) {
    return size_t{0};
  }
  const bool can_reduce_keys =
      qd.order_ascending_.size() == qd.order_expressions_.size();
  const bool is_outer = !qd.outer_joins_.empty() || qd.join_tree_ != nullptr;
  const bool has_opaque =
      !qd.derived_plans_.empty() || !qd.lifted_ctes_.recursive.empty();
  const bool has_agg =
      !qd.grouping_keys_.empty() || rg::any_of(qd.select_, [](const Named& n) {
        return rd::ContainsAggregate(n.expression);
      });

  const auto qualify_col = [&](const Col& c) -> Opt<Col> {
    if (c.name.empty() || c.name == "*") {
      return nullopt;
    }
    if (!c.schema.empty()) {
      const auto it = tables.find(c.schema);
      return (it != tables.end() && it->second &&
              FindBareCol(*it->second, c.name) != nullptr)
                 ? Opt<Col>(c)
                 : nullopt;
    }
    const StrSet hits = ColumnRelations(c, tables);
    return hits.size() == 1 ? Opt<Col>(Col(*hits.begin(), c.name)) : nullopt;
  };
  const auto lookup_col = [&](const Col& qc) -> const Column* {
    const auto it = tables.find(qc.schema);
    return (it != tables.end() && it->second)
               ? FindBareCol(*it->second, qc.name)
               : nullptr;
  };
  const auto is_proven_non_null = [&](const Col& qc, const Column& col,
                                      bool null_supplied) {
    if (!null_supplied && col.IsNotNull()) {
      return true;
    }
    if (!qd.where_ || ExpressionContainsQuery(qd.where_) ||
        rd::TreeContainsWindowCall(qd.where_)) {
      return false;
    }
    return ExpressionRejectsNullsWhere(
        qd.where_,
        [&](const Col& c) {
          const auto rc = qualify_col(c);
          return rc.has_value() && *rc == qc;
        },
        false);
  };

  // Collect WHERE-proven constant columns (with comparison collation) and
  // column equalities (with comparison collation) for EC/FD reasoning.
  std::unordered_map<Str, Collation> const_cols;
  struct EqEdge {
    Str a;
    Str b;
    Collation coll{Collation::kNone};
  };
  std::vector<EqEdge> eq_edges;
  if (can_reduce_keys && qd.where_ && !rd::TreeContainsWindowCall(qd.where_)) {
    for (const Expr& c : SplitConjuncts(qd.where_)) {
      if (!IsBin(c, BO::kEquals) || ContainsParameterSlot(c)) {
        continue;
      }
      const auto& b = BinOf(c);
      if (IsCol(b.Left()) && IsCol(b.Right())) {
        const auto qa = qualify_col(ColOf(b.Left()));
        const auto qb = qualify_col(ColOf(b.Right()));
        const Column* ca = qa ? lookup_col(*qa) : nullptr;
        const Column* cb = qb ? lookup_col(*qb) : nullptr;
        if (ca && cb && ca->Type() == cb->Type() &&
            ca->IsUnsigned() == cb->IsUnsigned() &&
            ca->GetCollation() == cb->GetCollation() &&
            !rd::OneOf(ca->Type(), VT::kNull, VT::kArray, VT::kStruct)) {
          eq_edges.push_back({qa->ToString(), qb->ToString(),
                              CollationOf(ca->GetCollation())});
        }
        continue;
      }
      const bool rhs_c = IsCol(b.Left()) && IsConst(b.Right());
      const bool lhs_c = IsConst(b.Left()) && IsCol(b.Right());
      if (!rhs_c && !lhs_c) {
        continue;
      }
      const Expr& ce = rhs_c ? b.Left() : b.Right();
      const Value& cv = ValOf(rhs_c ? b.Right() : b.Left());
      if (cv.IsNull() ||
          (cv.type == VT::kDouble && std::isnan(cv.value.double_value))) {
        continue;
      }
      const auto qc = qualify_col(ColOf(ce));
      const Column* col = qc ? lookup_col(*qc) : nullptr;
      if (!col || !ConstMatchesDomain(ce, cv, in_sc)) {
        continue;
      }
      const Collation cc = CollationOf(col->GetCollation());
      const Collation vc = ValColl(cv);
      const Collation eq_coll = (cc == Collation::kCaseInsensitive ||
                                 vc == Collation::kCaseInsensitive)
                                    ? Collation::kCaseInsensitive
                                    : Collation::kNone;
      const Str key = qc->ToString();
      if (const auto it = const_cols.find(key);
          it == const_cols.end() ||
          CollationAtLeastAsFine(eq_coll, it->second)) {
        const_cols.insert_or_assign(key, eq_coll);
      }
    }
  }

  // Track which relations are eligible for catalog PK/UNIQUE FD closure.
  // Only pure inner joins (or a left-deep LEFT JOIN spine) over base tables
  // participate; RIGHT/FULL/join_tree_/opaque/SAMPLES stay conservative.
  const bool left_only_spine =
      is_outer && qd.join_tree_ == nullptr &&
      (LeftDeepLeftJoinSpine(qd) ||
       (qd.outer_joins_.size() == 1 && qd.from_.size() == 2 &&
        qd.outer_joins_[0].join_kind == 0 &&
        qd.outer_joins_[0].right_index == 1));
  const bool allow_fd =
      can_reduce_keys && !has_agg && !has_opaque && !qd.from_.empty() &&
      (!is_outer || left_only_spine) &&
      rg::all_of(qd.from_, [&](const Str& r) { return tables.contains(r); });
  StrSet preserved_rels;
  if (allow_fd) {
    const size_t pc =
        is_outer ? qd.outer_joins_.front().right_index : qd.from_.size();
    preserved_rels.insert(qd.from_.begin(),
                          qd.from_.begin() + static_cast<std::ptrdiff_t>(pc));
  }
  // Map: determined column (canonical "rel.col") -> finest collation under
  // which its value is fixed within any tie group of the already-kept ORDER BY
  // keys.
  std::unordered_map<Str, Collation> det_cols = const_cols;
  StrSet det_rels;
  const auto record_det = [&](const Str& key, Collation coll) -> bool {
    const auto it = det_cols.find(key);
    if (it == det_cols.end()) {
      det_cols.emplace(key, coll);
      return true;
    }
    if (!CollationAtLeastAsFine(it->second, coll)) {
      it->second = coll;
      return true;
    }
    return false;
  };
  const auto rel_key_determined = [&](const Str& rel, const Table& tbl,
                                      bool null_supplied) -> bool {
    const Schema& tsc = tbl.GetSchema();
    const auto col_ok = [&](const Column& c) {
      if (rd::OneOf(c.Type(), VT::kNull, VT::kDouble, VT::kArray,
                    VT::kStruct)) {
        return false;
      }
      const Col qc(rel, c.Name().name);
      if (!is_proven_non_null(qc, c, null_supplied)) {
        return false;
      }
      const auto it = det_cols.find(qc.ToString());
      return it != det_cols.end() &&
             CollationAtLeastAsFine(it->second, CollationOf(c.GetCollation()));
    };
    for (size_t i = 0; i < tsc.ColumnCount(); ++i) {
      const Column& c = tsc.GetColumn(i);
      if (IsUniqueOrPk(c) && col_ok(c)) {
        return true;
      }
    }
    for (size_t ii = 0; ii < tbl.IndexCount(); ++ii) {
      const Index& idx = tbl.GetIndex(ii);
      if (!idx.IsUnique() || idx.sc_.key_.empty()) {
        continue;
      }
      if (rg::all_of(idx.sc_.key_, [&](slot_t s) {
            return s < tsc.ColumnCount() && col_ok(tsc.GetColumn(s));
          })) {
        return true;
      }
    }
    return false;
  };
  const auto close_fds = [&]() {
    bool changed = true;
    while (changed) {
      changed = false;
      for (const EqEdge& e : eq_edges) {
        const auto prop = [&](const Str& src, const Str& dst) {
          const auto it = det_cols.find(src);
          if (it == det_cols.end()) {
            return;
          }
          const Collation eff = (it->second == Collation::kCaseInsensitive ||
                                 e.coll == Collation::kCaseInsensitive)
                                    ? Collation::kCaseInsensitive
                                    : Collation::kNone;
          if (record_det(dst, eff)) {
            changed = true;
          }
        };
        prop(e.a, e.b);
        prop(e.b, e.a);
      }
      if (!allow_fd) {
        continue;
      }
      for (const Str& rel : preserved_rels) {
        if (det_rels.contains(rel)) {
          continue;
        }
        const Table& tbl = *tables.at(rel);
        if (rel_key_determined(rel, tbl, /*null_supplied=*/false)) {
          det_rels.insert(rel);
          const Schema& tsc = tbl.GetSchema();
          for (size_t i = 0; i < tsc.ColumnCount(); ++i) {
            (void)record_det(Col(rel, tsc.GetColumn(i).Name().name).ToString(),
                             Collation::kNone);
          }
          changed = true;
        }
      }
      if (left_only_spine) {
        for (const auto& oj : qd.outer_joins_) {
          const Str& rrel = qd.from_[oj.right_index];
          if (det_rels.contains(rrel) || !oj.on_condition) {
            continue;
          }
          const Table& rtbl = *tables.at(rrel);
          // A LEFT JOIN right row is uniquely determined (at most 1 match, or
          // all-NULL) when an ON equi-join binds a unique non-DOUBLE key of
          // `rrel` to already-determined left columns (and `=` rejects NULL),
          // and every remaining ON conjunct is deterministic and references
          // only `rrel` or already-determined binary non-DOUBLE columns.
          const Exprs on_conjs = SplitConjuncts(oj.on_condition);
          const auto extra_on_ok = [&](size_t skip_idx) {
            for (size_t oi = 0; oi < on_conjs.size(); ++oi) {
              if (oi == skip_idx) {
                continue;
              }
              const Expr& extra = on_conjs[oi];
              if (!SafeDet(extra)) {
                return false;
              }
              for (const Col& tc : extra->TouchedColumns()) {
                const auto qtc = qualify_col(tc);
                if (!qtc) {
                  return false;
                }
                if (qtc->schema == rrel) {
                  continue;
                }
                const Column* tcol = lookup_col(*qtc);
                const auto dit = det_cols.find(qtc->ToString());
                if (!tcol || tcol->Type() == VT::kDouble ||
                    dit == det_cols.end() ||
                    !CollationAtLeastAsFine(dit->second, Collation::kNone)) {
                  return false;
                }
              }
            }
            return true;
          };
          for (size_t oi = 0; oi < on_conjs.size(); ++oi) {
            const Expr& oc = on_conjs[oi];
            const auto eq = TryResolveCrossEq(oc, tables);
            if (!eq || (eq->left_rel != rrel && eq->right_rel != rrel)) {
              continue;
            }
            const Str& lrel =
                eq->left_rel == rrel ? eq->right_rel : eq->left_rel;
            const Str& ln = (eq->left_rel == rrel ? eq->right : eq->left).name;
            const Str& rn = (eq->left_rel == rrel ? eq->left : eq->right).name;
            const Column* lc = nullptr;
            if (!CheckUniqueJoinPair(rtbl, rn, *tables.at(lrel), ln, nullptr,
                                     nullptr, &lc) ||
                lc == nullptr || lc->Type() == VT::kDouble) {
              continue;
            }
            const auto lit = det_cols.find(Col(lrel, ln).ToString());
            if (lit != det_cols.end() &&
                CollationAtLeastAsFine(lit->second, Collation::kNone) &&
                extra_on_ok(oi)) {
              det_rels.insert(rrel);
              const Schema& rsc = rtbl.GetSchema();
              for (size_t i = 0; i < rsc.ColumnCount(); ++i) {
                (void)record_det(
                    Col(rrel, rsc.GetColumn(i).Name().name).ToString(),
                    Collation::kNone);
              }
              changed = true;
              break;
            }
          }
        }
      }
    }
  };
  if (can_reduce_keys) {
    close_fds();
  }
  const auto all_rows_unique = [&]() {
    if (allow_fd && det_rels.size() == qd.from_.size()) {
      return true;
    }
    if (has_agg && !qd.grouping_keys_.empty() && can_reduce_keys) {
      return rg::all_of(qd.grouping_keys_, [&](const Expr& gk) {
        if (!IsCol(gk)) {
          return false;
        }
        const auto qc = qualify_col(ColOf(gk));
        const Column* col = qc ? lookup_col(*qc) : nullptr;
        if (!col) {
          return false;
        }
        const auto it = det_cols.find(qc->ToString());
        return it != det_cols.end() &&
               CollationAtLeastAsFine(it->second,
                                      CollationOf(col->GetCollation()));
      });
    }
    return false;
  };

  struct SeenExpr {
    Str base_text;
    Collation coll{Collation::kNone};
  };
  std::vector<SeenExpr> seen_exprs;
  Exprs new_ord;
  std::vector<bool> new_asc;
  std::vector<Opt<bool>> new_nf;
  size_t rewrites = 0;
  bool stripped = false;
  Expr first_rw;
  for (size_t i = 0; i < qd.order_expressions_.size(); ++i) {
    Expr e = qd.order_expressions_[i];
    if (e && !rd::TreeContainsWindowCall(e)) {
      ASSIGN_OR_RETURN(Expr, rw, (val_rw.TryRewrite(e)));
      if (!rw) {
        return StatusError(StatusCode::kRuntimeError,
                           "ORDER BY rewrite returned an empty expression");
      }
      if (rw->ToString() != e->ToString()) {
        e = std::move(rw);
        ++rewrites;
      }
    }
    if (i == 0) {
      first_rw = e;
    }
    if (IsConst(e)) {
      stripped = true;
      ++rewrites;
      continue;
    }
    if (can_reduce_keys && e && !rd::TreeContainsWindowCall(e) &&
        !ExpressionContainsQuery(e) && !ContainsParameterSlot(e) &&
        SafeToReduceEvaluationCountWithSchema(e, in_sc)) {
      const ExpressionBase* base = plan_detail::UnwrapCollateKey(e);
      const Str base_text = base != nullptr ? base->ToString() : e->ToString();
      const Collation ord_coll = CollationOfExpression(e, in_sc);
      const Opt<Col> qc =
          (base != nullptr && base->Type() == TT::kColumnValue)
              ? qualify_col(base->AsColumnValue().GetColumnName())
              : nullopt;
      bool redundant = all_rows_unique();
      if (!redundant && rg::any_of(seen_exprs, [&](const SeenExpr& se) {
            return se.base_text == base_text &&
                   CollationAtLeastAsFine(se.coll, ord_coll);
          })) {
        redundant = true;
      }
      if (!redundant && qc.has_value()) {
        if (const auto it = det_cols.find(qc->ToString());
            it != det_cols.end() &&
            CollationAtLeastAsFine(it->second, ord_coll)) {
          redundant = true;
        }
      }
      if (!redundant && !qc.has_value() && SafeDet(e)) {
        // Deterministic function f(seen): exact only when every referenced
        // column is determined under binary collation and is not DOUBLE
        // (avoids -0.0 vs +0.0 representation differences in f).
        const auto tc = e->TouchedColumns();
        if (!tc.empty() && rg::all_of(tc, [&](const Col& c) {
              const auto rc = qualify_col(c);
              const Column* col = rc ? lookup_col(*rc) : nullptr;
              if (!col || col->Type() == VT::kDouble) {
                return false;
              }
              const auto it = det_cols.find(rc->ToString());
              return it != det_cols.end() &&
                     CollationAtLeastAsFine(it->second, Collation::kNone);
            })) {
          redundant = true;
        }
      }
      if (redundant) {
        stripped = true;
        ++rewrites;
        continue;
      }
      seen_exprs.push_back({base_text, ord_coll});
      if (qc.has_value() && record_det(qc->ToString(), ord_coll)) {
        close_fds();
      }
    }
    new_ord.push_back(std::move(e));
    if (i < qd.order_ascending_.size()) {
      new_asc.push_back(qd.order_ascending_[i]);
    }
    if (i < qd.order_nulls_first_.size()) {
      new_nf.push_back(qd.order_nulls_first_[i]);
    }
  }
  // Preserve at least one key for WITH TIES so all-tied rows are not truncated
  // to a plain LIMIT.
  if (qd.with_ties_ && new_ord.empty() && first_rw) {
    new_ord.push_back(std::move(first_rw));
    if (!qd.order_ascending_.empty()) {
      new_asc.push_back(qd.order_ascending_[0]);
    }
    if (!qd.order_nulls_first_.empty()) {
      new_nf.push_back(qd.order_nulls_first_[0]);
    }
    if (rewrites > 0) {
      --rewrites;
    }
    stripped = new_ord.size() < qd.order_expressions_.size();
  }
  if (rewrites > 0) {
    if (!out->has_value()) {
      *out = qd;
    }
    (*out)->order_expressions_ = std::move(new_ord);
    if (stripped) {
      (*out)->order_ascending_ = std::move(new_asc);
      (*out)->order_nulls_first_ = std::move(new_nf);
      if (shortened_out != nullptr) {
        *shortened_out = true;
      }
    }
  }
  return rewrites;
}

// Stage 1a: unified recursive 4-case outer-join WHERE/ON predicate pushdown
// across both flat `outer_joins_` (incl. 3+ table left chains & RIGHT/mixed)
// and parenthesized `join_tree_`.
size_t PushOuterJoinPredicates(
    const QueryData& q, bool has_join_tree, const Exprs& pred_conjs,
    const Tables& tables, const StrSet& opaque, const StrSet& blocked,
    const Schema& in_sc, Exprs* outer_ons,
    std::unordered_map<const QueryData::JoinTreeNode*, Expr>* join_tree_ons,
    std::vector<cascades::ConjunctInfo>* conjs, Exprs* unpushed_where,
    std::vector<StrSet>* envelope_scopes, bool* invalid_on) {
  *invalid_on = false;
  struct OjNode {
    uint8_t kind{5};  // 0=L, 1=R, 2=F, 3=I, 4=C, 5=leaf, 6=inner_prefix
    StrSet rels{};
    Expr* on_slot{nullptr};
    int left{-1};
    int right{-1};
  };
  std::vector<OjNode> nodes;
  int root_id = -1;
  if (has_join_tree) {
    auto build = [&](auto& self, const QueryData::JoinTreeNode& n) -> int {
      if (!n.left && !n.right) {
        const int id = static_cast<int>(nodes.size());
        nodes.push_back(OjNode{.kind = 5, .rels = {q.from_.at(n.from_index)}});
        return id;
      }
      const int l = self(self, *n.left);
      const int r = self(self, *n.right);
      StrSet rels = nodes[static_cast<size_t>(l)].rels;
      rels.insert(nodes[static_cast<size_t>(r)].rels.begin(),
                  nodes[static_cast<size_t>(r)].rels.end());
      const auto it = join_tree_ons->find(&n);
      Expr* slot = it != join_tree_ons->end() ? &it->second : nullptr;
      const int id = static_cast<int>(nodes.size());
      nodes.push_back(OjNode{.kind = n.join_kind,
                             .rels = std::move(rels),
                             .on_slot = slot,
                             .left = l,
                             .right = r});
      return id;
    };
    root_id = build(build, *q.join_tree_);
  } else {
    const size_t pc = q.outer_joins_.front().right_index;
    StrSet pref(q.from_.begin(),
                q.from_.begin() + static_cast<std::ptrdiff_t>(pc));
    int acc = static_cast<int>(nodes.size());
    nodes.push_back(OjNode{.kind = pc == 1 ? uint8_t{5} : uint8_t{6},
                           .rels = std::move(pref)});
    size_t oi = 0;
    for (size_t fi = pc; fi < q.from_.size(); ++fi) {
      const int r = static_cast<int>(nodes.size());
      nodes.push_back(OjNode{.kind = 5, .rels = {q.from_[fi]}});
      StrSet rels = nodes[static_cast<size_t>(acc)].rels;
      rels.insert(q.from_[fi]);
      uint8_t kind = 4;
      Expr* slot = nullptr;
      if (oi < q.outer_joins_.size() && q.outer_joins_[oi].right_index == fi) {
        kind = q.outer_joins_[oi].join_kind;
        slot = &(*outer_ons)[oi];
        ++oi;
      }
      const int p = static_cast<int>(nodes.size());
      nodes.push_back(OjNode{.kind = kind,
                             .rels = std::move(rels),
                             .on_slot = slot,
                             .left = acc,
                             .right = r});
      acc = p;
    }
    root_id = acc;
  }

  const bool strict_two_table_on =
      !has_join_tree && q.outer_joins_.size() == 1 && q.from_.size() == 2;
  const bool distinct_from =
      StrSet(q.from_.begin(), q.from_.end()).size() == q.from_.size();
  const auto is_true = [](const Expr& c) {
    return IsConst(c) && ValOf(c).Truthy();
  };
  const auto is_subset = [](const StrSet& a, const StrSet& b) {
    return rg::all_of(a, [&](const Str& r) { return b.contains(r); });
  };
  const auto add_conj = [&](const Expr& c, const StrSet& rels) -> bool {
    const Str id = rd::ExpressionIdentity(c);
    const Strs rvec(rels.begin(), rels.end());
    if (rg::any_of(*conjs, [&](const auto& ci) {
          return ci.relations == rvec &&
                 rd::ExpressionIdentity(ci.conjunct) == id;
        })) {
      return false;
    }
    conjs->push_back({c, rvec});
    return true;
  };

  size_t rewrites = 0;
  auto push = [&](auto& self, int nid, const Exprs& above,
                  bool from_root_where) -> std::vector<uint8_t> {
    std::vector<uint8_t> placed(above.size(), 0);
    const OjNode& nd = nodes[static_cast<size_t>(nid)];
    if (nd.kind == 5 || nd.kind == 6) {
      if (from_root_where && nd.kind == 6) {
        envelope_scopes->push_back(nd.rels);
      }
      if (!distinct_from) {
        return placed;
      }
      for (size_t i = 0; i < above.size(); ++i) {
        const Expr& c = above[i];
        StrSet rels;
        if (is_true(c) || ExpressionContainsQuery(c) ||
            !ConjunctRels(c, tables, opaque, &rels) || rels.empty() ||
            !is_subset(rels, nd.rels) || TouchesAny(rels, blocked) ||
            !SafeToReduceEvaluationCountWithSchema(c, in_sc)) {
          continue;
        }
        if (add_conj(c, rels)) {
          ++rewrites;
        }
        placed[i] = 1;
      }
      return placed;
    }
    const StrSet& lrels = nodes[static_cast<size_t>(nd.left)].rels;
    const StrSet& rrels = nodes[static_cast<size_t>(nd.right)].rels;
    const Exprs on_conjs = (nd.on_slot != nullptr && *nd.on_slot)
                               ? SplitConjuncts(*nd.on_slot)
                               : Exprs{};
    if (strict_two_table_on) {
      for (const Expr& c : on_conjs) {
        StrSet rels;
        if (!is_true(c) && !ConjunctRels(c, tables, opaque, &rels)) {
          *invalid_on = true;
          return placed;
        }
      }
    }
    struct Item {
      bool from_on{false};
      size_t idx{0};
    };
    Exprs to_l, to_r;
    std::vector<Item> meta_l, meta_r;
    const auto route = [&](const Expr& c, bool from_on, size_t idx,
                           bool allow_l, bool allow_r) {
      if ((!allow_l && !allow_r) || is_true(c) || ExpressionContainsQuery(c)) {
        return;
      }
      StrSet rels;
      if (!ConjunctRels(c, tables, opaque, &rels) || rels.empty() ||
          TouchesAny(rels, blocked) ||
          !SafeToReduceEvaluationCountWithSchema(c, in_sc)) {
        return;
      }
      if (allow_l && is_subset(rels, lrels)) {
        to_l.push_back(c);
        meta_l.push_back({from_on, idx});
      } else if (allow_r && is_subset(rels, rrels)) {
        to_r.push_back(c);
        meta_r.push_back({from_on, idx});
      }
    };
    const bool above_l = nd.kind == 0 || nd.kind == 3 || nd.kind == 4;
    const bool above_r = nd.kind == 1 || nd.kind == 3 || nd.kind == 4;
    // LEFT pushes ON's R-only (never L-only); RIGHT pushes ON's L-only (never
    // R-only); FULL pushes nothing from either above or ON.
    const bool on_l = nd.kind == 1 || nd.kind == 3 || nd.kind == 4;
    const bool on_r = nd.kind == 0 || nd.kind == 3 || nd.kind == 4;
    for (size_t i = 0; i < above.size(); ++i) {
      route(above[i], false, i, above_l, above_r);
    }
    for (size_t i = 0; i < on_conjs.size(); ++i) {
      route(on_conjs[i], true, i, on_l, on_r);
    }
    const auto pl = self(self, nd.left, to_l, from_root_where && above_l);
    const auto pr = self(self, nd.right, to_r, from_root_where && above_r);
    std::vector<uint8_t> on_removed(on_conjs.size(), 0);
    bool any_on_removed = false;
    const auto apply = [&](const std::vector<Item>& meta,
                           const std::vector<uint8_t>& ok) {
      for (size_t i = 0; i < meta.size(); ++i) {
        if (ok[i] == 0) {
          continue;
        }
        if (meta[i].from_on) {
          on_removed[meta[i].idx] = 1;
          any_on_removed = true;
        } else {
          placed[meta[i].idx] = 1;
        }
      }
    };
    apply(meta_l, pl);
    apply(meta_r, pr);
    if (any_on_removed && nd.on_slot != nullptr) {
      Exprs kept;
      for (size_t i = 0; i < on_conjs.size(); ++i) {
        if (on_removed[i] == 0) {
          kept.push_back(on_conjs[i]);
        }
      }
      *nd.on_slot = And(kept);
      ++rewrites;
    }
    return placed;
  };

  const auto placed = push(push, root_id, pred_conjs, /*from_root_where=*/true);
  for (size_t i = 0; i < pred_conjs.size(); ++i) {
    if (!is_true(pred_conjs[i]) && placed[i] == 0) {
      unpushed_where->push_back(pred_conjs[i]);
    }
  }
  return rewrites;
}

bool LeftDeepLeftJoinSpine(const QueryData& q) {
  if (q.outer_joins_.empty() || q.from_.size() < 2 ||
      (q.outer_joins_.size() == 1 && q.from_.size() == 2)) {
    return false;
  }
  size_t expect = q.outer_joins_.front().right_index;
  if (expect == 0 || expect >= q.from_.size()) {
    return false;
  }
  for (const auto& e : q.outer_joins_) {
    if (e.join_kind != 0 || e.right_index != expect || !e.on_condition) {
      return false;
    }
    ++expect;
  }
  return expect == q.from_.size();
}

bool SupportsOuterSlice(const QueryData& q, bool has_agg, const Expr& pred,
                        const Exprs& ons, const Nameds& /*sel*/) {
  (void)pred;
  if (has_agg || q.require_row_position_ ||
      ons.size() != q.outer_joins_.size() || q.outer_joins_.empty() ||
      q.from_.size() < 2) {
    return false;
  }
  size_t prev_idx = 0;
  for (size_t i = 0; i < q.outer_joins_.size(); ++i) {
    const auto& oj = q.outer_joins_[i];
    if (oj.join_kind > 3 || oj.right_index == 0 ||
        oj.right_index >= q.from_.size() || oj.right_index <= prev_idx) {
      return false;
    }
    if (!ons[i] || rd::TreeContainsWindowCall(ons[i])) {
      return false;
    }
    prev_idx = oj.right_index;
  }
  return true;
}

enum class Side : uint8_t { kOuter, kInner };

struct ScopeMaps {
  StrSet rels, ambig;
  StrMap by_name, phys_of;

  void Add(const Str& rel, const Schema& sc) {
    rels.insert(rel);
    phys_of.emplace(rel, sc.Name());
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      const Str& name = sc.GetColumn(i).Name().name;
      if (!by_name.emplace(name, rel).second) {
        ambig.insert(name);
      }
    }
  }
  [[nodiscard]] Opt<Col> Resolve(const Col& c) const {
    if (!c.schema.empty()) {
      return rels.contains(c.schema) ? Opt<Col>(c) : nullopt;
    }
    const auto it =
        ambig.contains(c.name) ? by_name.end() : by_name.find(c.name);
    return it == by_name.end() ? nullopt : Opt<Col>(Col(it->second, c.name));
  }
};

Opt<std::pair<Side, Col>> ResolveScoped(const Col& c, const ScopeMaps& in,
                                        const ScopeMaps& out) {
  if (c.name == "*") {
    return nullopt;
  }
  if (const auto r = in.Resolve(c)) {
    return std::make_pair(Side::kInner, *r);
  }
  const auto r = out.Resolve(c);
  return r ? Opt<std::pair<Side, Col>>({Side::kOuter, *r}) : nullopt;
}

Opt<Expr> QualifyExpr(const Expr& e, const ScopeMaps& in,
                      const ScopeMaps& out) {
  if (!e) {
    return e;
  }
  if (IsCol(e)) {
    const auto r = ResolveScoped(ColOf(e), in, out);
    return r ? Opt<Expr>(ColumnValueExp(r->second)) : nullopt;
  }
  Exprs kids;
  for (const Expr& ch : ExpressionChildren(e)) {
    auto rw = QualifyExpr(ch, in, out);
    if (!rw) {
      return nullopt;
    }
    kids.push_back(std::move(*rw));
  }
  return WithExpressionChildren(e, std::move(kids));
}

struct DecorrSpec {
  JoinKind kind{};
  Exprs outer_keys, inner_keys, inner_conjs, residual_conjs;
  Exprs inner_group_by;
  Expr inner_having;
  Cols extra_outer_cols, extra_inner_cols;
  Strs from;
  StrMap aliases;
};

bool SameDecorr(const DecorrSpec& l, const DecorrSpec& r) {
  const bool same_having =
      (l.inner_having == nullptr && r.inner_having == nullptr) ||
      (l.inner_having != nullptr && r.inner_having != nullptr &&
       SamePrintedExpression(l.inner_having, r.inner_having));
  return l.kind == r.kind && l.from == r.from && l.aliases == r.aliases &&
         same_having &&
         rg::equal(l.outer_keys, r.outer_keys, SamePrintedExpression) &&
         rg::equal(l.inner_keys, r.inner_keys, SamePrintedExpression) &&
         rg::equal(l.inner_conjs, r.inner_conjs, SamePrintedExpression) &&
         rg::equal(l.residual_conjs, r.residual_conjs, SamePrintedExpression) &&
         rg::equal(l.inner_group_by, r.inner_group_by, SamePrintedExpression);
}

const Column* LookupScopeCol(const ScopeMaps& sc, const Col& col,
                             TransactionContext& ctx) {
  const auto it = sc.phys_of.find(col.schema);
  if (it == sc.phys_of.end()) {
    return nullptr;
  }
  const auto tbl = ctx.GetTable(it->second);
  return tbl.HasValue() ? FindBareCol(*tbl.Value(), col.name) : nullptr;
}

bool ColIsCompositeOrUnknown(const ScopeMaps& sc, const Col& col,
                             TransactionContext& ctx) {
  const Column* c = LookupScopeCol(sc, col, ctx);
  return c == nullptr ||
         rd::OneOf(c->Type(), VT::kStruct, VT::kArray, VT::kNull);
}

bool ColNonNull(const ScopeMaps& sc, const Col& col, TransactionContext& ctx) {
  const Column* c = LookupScopeCol(sc, col, ctx);
  return c != nullptr && c->IsNotNull();
}

}  // namespace

bool SamePhysicalJoinColumn(const Column& a,
                            const Column& b,  // NOLINT(misc-no-recursion)
                            int depth, bool nested,
                            bool require_equal_top_collation) {
  if (depth < 0 || std::cmp_greater(depth, Column::kMaxNestingDepth) ||
      a.Type() != b.Type() || a.IsUnsigned() != b.IsUnsigned() ||
      a.IsBool() != b.IsBool() || a.IsVector() != b.IsVector()) {
    return false;
  }
  if ((nested || require_equal_top_collation) &&
      a.GetCollation() != b.GetCollation()) {
    return false;
  }
  // Reject any nested collation (hash/merge join key encoding only normalizes
  // top-level collation) and nested sub-type widths (e.g. ARRAY<INT32> vs
  // ARRAY<INT64> encode distinct runtime element type names).
  if (nested &&
      (a.GetCollation() != static_cast<uint8_t>(Collation::kNone) ||
       a.IntegerBits() != b.IntegerBits() || a.IsFloat32() != b.IsFloat32() ||
       a.GetDeclaredNumericKind() != b.GetDeclaredNumericKind())) {
    return false;
  }
  if (a.Type() == ValueType::kStruct || a.Type() == ValueType::kArray) {
    if (a.GetCollation() != static_cast<uint8_t>(Collation::kNone) ||
        b.GetCollation() != static_cast<uint8_t>(Collation::kNone) ||
        !a.HasNestedType() || !b.HasNestedType()) {
      return false;
    }
    const auto& an = a.NestedColumns();
    const auto& bn = b.NestedColumns();
    if (an.empty() || an.size() != bn.size() ||
        (a.Type() == ValueType::kArray && an.size() != 1)) {
      return false;
    }
    for (size_t i = 0; i < an.size(); ++i) {
      if (!SamePhysicalJoinColumn(an[i], bn[i], depth + 1, /*nested=*/true,
                                  require_equal_top_collation)) {
        return false;
      }
    }
  }
  return true;
}

namespace {

bool SamePhysicalJoinColType(const ScopeMaps& osc, const Col& oc,
                             const ScopeMaps& isc, const Col& ic,
                             TransactionContext& ctx) {
  const Column* ocol = LookupScopeCol(osc, oc, ctx);
  const Column* icol = LookupScopeCol(isc, ic, ctx);
  return ocol != nullptr && icol != nullptr &&
         SamePhysicalJoinColumn(*ocol, *icol);
}

bool ScopeHasRelCi(const ScopeMaps& sc, std::string_view rel) {
  return rg::any_of(sc.rels,
                    [&](const Str& r) { return IdentifierEquals(r, rel); });
}

bool ScopeHasColCi(const ScopeMaps& sc, std::string_view name) {
  if (rg::any_of(sc.ambig,
                 [&](const Str& a) { return IdentifierEquals(a, name); })) {
    return false;
  }
  return rg::any_of(sc.by_name, [&](const auto& kv) {
    return IdentifierEquals(kv.first, name);
  });
}

bool StmtMayReferenceOutside(  // NOLINT(misc-no-recursion)
    const SelectStatement& stmt, std::vector<ScopeMaps>* allowed_scopes,
    const QueryData& q, TransactionContext& ctx, size_t depth);

bool ExprSubqueriesMayReferenceOutside(  // NOLINT(misc-no-recursion)
    const Expr& e, std::vector<ScopeMaps>* allowed_scopes, const QueryData& q,
    TransactionContext& ctx, size_t depth) {
  if (!e) {
    return false;
  }
  if (e->Type() == TT::kQueryExp) {
    const auto& qe = e->AsQueryExpression();
    if (qe.Test() && ExprSubqueriesMayReferenceOutside(
                         qe.Test(), allowed_scopes, q, ctx, depth)) {
      return true;
    }
    return qe.Query() != nullptr &&
           StmtMayReferenceOutside(*qe.Query(), allowed_scopes, q, ctx,
                                   depth + 1);
  }
  return rg::any_of(ExpressionChildren(e), [&](const Expr& ch) {
    return ExprSubqueriesMayReferenceOutside(ch, allowed_scopes, q, ctx, depth);
  });
}

bool StmtMayReferenceOutside(  // NOLINT(misc-no-recursion)
    const SelectStatement& stmt, std::vector<ScopeMaps>* allowed_scopes,
    const QueryData& q, TransactionContext& ctx, size_t depth) {
  if (depth > kMaxDecorrelationDepth || !stmt.WithQueries().empty() ||
      !stmt.UnionAll().empty() || stmt.GetSetOperationTree() != nullptr ||
      stmt.IsGroupAll() || stmt.IsGroupByAll() ||
      !stmt.GroupingSets().empty() || !stmt.GroupingSetKeys().empty()) {
    return true;
  }
  ScopeMaps local;
  for (const SelectSource& src : stmt.Sources()) {
    if (src.query != nullptr || src.unnest != nullptr ||
        src.sample.has_value() || src.vector_search.has_value() ||
        src.is_lateral || src.from_nested_join || !src.nested_sources.empty() ||
        !src.using_columns.empty() || src.table.empty() ||
        q.IsShadowedCte(src.table)) {
      return true;
    }
    const auto tbl = ctx.GetTable(src.table);
    if (!tbl.HasValue() || !tbl.Value()) {
      return true;
    }
    local.Add(src.alias.empty() ? src.table : src.alias,
              tbl.Value()->GetSchema());
  }
  allowed_scopes->push_back(std::move(local));
  const auto pop_scope = [](std::vector<ScopeMaps>* s) { s->pop_back(); };
  const std::unique_ptr<std::vector<ScopeMaps>, decltype(pop_scope)> guard(
      allowed_scopes, pop_scope);

  const auto col_allowed = [&](const Col& c) {
    if (!c.schema.empty()) {
      return rg::any_of(*allowed_scopes, [&](const ScopeMaps& sc) {
        return ScopeHasRelCi(sc, c.schema);
      });
    }
    if (c.name == "*") {
      return !stmt.Sources().empty();
    }
    const size_t dot = c.name.find('.');
    const std::string_view root = dot == Str::npos
                                      ? std::string_view(c.name)
                                      : std::string_view(c.name).substr(0, dot);
    for (size_t si = allowed_scopes->size(); si > 0; --si) {
      const ScopeMaps& sc = (*allowed_scopes)[si - 1];
      if (rg::any_of(sc.ambig,
                     [&](const Str& a) { return IdentifierEquals(a, root); })) {
        return false;
      }
      if (ScopeHasColCi(sc, root)) {
        return true;
      }
    }
    return false;
  };
  const auto expr_escapes = [&](const Expr& e) {
    if (!e) {
      return false;
    }
    return !rg::all_of(e->TouchedColumns(), col_allowed) ||
           ExprSubqueriesMayReferenceOutside(e, allowed_scopes, q, ctx, depth);
  };
  if (expr_escapes(stmt.WhereClause()) || expr_escapes(stmt.Having()) ||
      expr_escapes(stmt.Qualify()) ||
      rg::any_of(stmt.SelectList(),
                 [&](const Named& n) { return expr_escapes(n.expression); }) ||
      rg::any_of(stmt.GroupBy(), expr_escapes) ||
      rg::any_of(stmt.DistinctOn(), expr_escapes) ||
      rg::any_of(stmt.OrderBy(),
                 [&](const auto& t) { return expr_escapes(t.expression); }) ||
      rg::any_of(stmt.Sources(), [&](const SelectSource& s) {
        return expr_escapes(s.join_condition);
      })) {
    return true;
  }
  return false;
}

enum class ConjClass : uint8_t { kInner, kCross, kReject };

ConjClass ClassifySubConj(const Expr& c, const ScopeMaps& in,
                          const ScopeMaps& out, const QueryData& q,
                          TransactionContext& ctx, Expr* ok, Expr* ik) {
  const auto res_op = [&](const Expr& op) {
    return (IsCol(op) && op->TouchedColumns().size() == 1)
               ? ResolveScoped(ColOf(op), in, out)
               : nullopt;
  };
  if (IsBin(c, BO::kEquals)) {
    const auto lr = res_op(BinOf(c).Left()), rr = res_op(BinOf(c).Right());
    if (lr && rr) {
      if (lr->first == rr->first) {
        return lr->first == Side::kInner ? ConjClass::kInner
                                         : ConjClass::kReject;
      }
      const bool lo = lr->first == Side::kOuter;
      *ok = ColumnValueExp(lo ? lr->second : rr->second);
      *ik = ColumnValueExp(lo ? rr->second : lr->second);
      return ConjClass::kCross;
    }
  }
  // QueryExpression::TouchedColumns() omits columns inside the subquery body,
  // so verify nested subqueries cannot reference `out` (or any enclosing scope)
  // before treating `c` as purely inner and detaching it onto a join RHS.
  if (ExpressionContainsQuery(c)) {
    std::vector<ScopeMaps> allowed{in};
    if (ExprSubqueriesMayReferenceOutside(c, &allowed, q, ctx, 0)) {
      return ConjClass::kReject;
    }
  }
  return rg::all_of(c->TouchedColumns(),
                    [&](const Col& col) {
                      const auto r = ResolveScoped(col, in, out);
                      return r && r->first == Side::kInner;
                    })
             ? ConjClass::kInner
             : ConjClass::kReject;
}

// Lean proof: lean/TinylambOpt/Optimizer/WindowTopNDecorrelate.lean
// `q` is the enclosing query: its shadowed CTE names must never resolve to
// catalog tables.
Opt<DecorrSpec> TryDecorrelate(const Expr& conj, const ScopeMaps& outer_sc,
                               const Schema& outer_schema, const QueryData& q,
                               TransactionContext& ctx) {
  Expr cur = conj;
  bool neg = false;
  for (; IsUn(cur, UO::kNot); cur = UnOf(cur).Child()) {
    neg = !neg;
  }
  if (!cur || cur->Type() != TT::kQueryExp) {
    return nullopt;
  }
  const auto& qe = cur->AsQueryExpression();
  const bool exists = qe.Exists();
  neg = neg != qe.Negated();
  const SelectStatement& sub = *qe.Query();
  const bool limit_ok =
      !sub.HasLimit() || (exists && sub.Offset() == 0 && sub.Limit() > 0);
  const bool grouped_exists = exists && !sub.GroupBy().empty();
  const bool having_ok =
      !sub.Having() ||
      (grouped_exists && !ExpressionContainsQuery(sub.Having()));
  const bool select_agg_ok =
      grouped_exists || rg::none_of(sub.SelectList(), [](const Named& i) {
        return rd::ContainsAggregate(i.expression);
      });
  if (!sub.WithQueries().empty() || !sub.UnionAll().empty() ||
      sub.GetSetOperationTree() != nullptr || sub.Qualify() != nullptr ||
      rg::any_of(sub.SelectList(),
                 [](const Named& i) {
                   return rd::TreeContainsWindowCall(i.expression) ||
                          ExpressionContainsQuery(i.expression);
                 }) ||
      rg::any_of(sub.GroupBy(), ExpressionContainsQuery) || sub.IsGroupAll() ||
      sub.IsGroupByAll() || !sub.GroupingSets().empty() ||
      !sub.GroupingSetKeys().empty() || sub.HasDistinctOn() || sub.WithTies() ||
      (!exists && !sub.GroupBy().empty()) || !having_ok || !limit_ok ||
      sub.Offset() != 0 || sub.Sources().empty() || (exists && qe.Test()) ||
      (!exists && (sub.SelectList().size() != 1 ||
                   !IsCol(sub.SelectList().front().expression))) ||
      !select_agg_ok) {
    return nullopt;
  }
  DecorrSpec spec;
  spec.kind = neg ? AntiJoinKind() : SemiJoinKind();
  ScopeMaps inner_sc;
  Schema inner_schema;
  Exprs jconds;
  for (const SelectSource& src : sub.Sources()) {
    if (src.query != nullptr || src.sample.has_value() ||
        src.vector_search.has_value() || src.unnest != nullptr ||
        src.is_lateral || src.from_nested_join || !src.nested_sources.empty() ||
        !src.using_columns.empty() || src.join_type == JoinType::kLeft ||
        src.join_type == JoinType::kRight || src.join_type == JoinType::kFull ||
        q.IsShadowedCte(src.table)) {
      return nullopt;
    }
    const Str rel = src.alias.empty() ? src.table : src.alias;
    spec.from.push_back(rel);
    if (!src.alias.empty() && src.alias != src.table) {
      spec.aliases.emplace(src.alias, src.table);
    }
    if (src.join_condition) {
      for (Expr& jc : SplitConjuncts(src.join_condition)) {
        jconds.push_back(std::move(jc));
      }
    }
    const auto tbl = ctx.GetTable(PhysName(spec.aliases, rel));
    if (!tbl.HasValue()) {
      return nullopt;
    }
    inner_sc.Add(rel, tbl.Value()->GetSchema());
    inner_schema = inner_schema +
                   BuildRelSchema(tbl.Value()->GetSchema(), rel, true, nullptr);
  }
  const auto absorb = [&](const Exprs& list) {
    for (const Expr& e : list) {
      Expr ok, ik;
      const ConjClass cc =
          ClassifySubConj(e, inner_sc, outer_sc, q, ctx, &ok, &ik);
      if (cc == ConjClass::kReject) {
        if (!exists || ExpressionContainsQuery(e)) {
          return false;
        }
        bool has_inner = false;
        bool has_outer = false;
        Cols e_in, e_out;
        for (const Col& col : e->TouchedColumns()) {
          const auto resolved = ResolveScoped(col, inner_sc, outer_sc);
          if (!resolved) {
            return false;
          }
          if (resolved->first == Side::kInner) {
            if (outer_sc.rels.contains(resolved->second.schema)) {
              return false;
            }
            has_inner = true;
            e_in.push_back(resolved->second);
          } else {
            if (inner_sc.rels.contains(resolved->second.schema)) {
              return false;
            }
            has_outer = true;
            e_out.push_back(resolved->second);
          }
        }
        if (!has_inner || !has_outer) {
          return false;
        }
        auto qe_res = QualifyExpr(e, inner_sc, outer_sc);
        if (!qe_res) {
          return false;
        }
        spec.residual_conjs.push_back(std::move(*qe_res));
        for (const Col& c : e_in) {
          if (rg::find(spec.extra_inner_cols, c) ==
              spec.extra_inner_cols.end()) {
            spec.extra_inner_cols.push_back(c);
          }
        }
        for (const Col& c : e_out) {
          if (rg::find(spec.extra_outer_cols, c) ==
              spec.extra_outer_cols.end()) {
            spec.extra_outer_cols.push_back(c);
          }
        }
        continue;
      }
      if (cc == ConjClass::kCross && !exists && neg) {
        return false;
      }
      if (cc == ConjClass::kInner) {
        auto qe_in = QualifyExpr(e, inner_sc, outer_sc);
        if (!qe_in) {
          return false;
        }
        spec.inner_conjs.push_back(std::move(*qe_in));
      } else {
        if (!SamePhysicalJoinColType(outer_sc, ColOf(ok), inner_sc, ColOf(ik),
                                     ctx)) {
          return false;
        }
        spec.outer_keys.push_back(std::move(ok));
        spec.inner_keys.push_back(std::move(ik));
      }
    }
    return true;
  };
  if (!absorb(jconds) || !absorb(SplitConjuncts(sub.WhereClause()))) {
    return nullopt;
  }
  auto safe_inner_conj = [&](auto&& self, const Expr& e, const Schema& sc,
                             int depth) -> bool {
    if (!e || depth > 4) {
      return false;
    }
    Expr cur = e;
    while (IsUn(cur, UO::kNot)) {
      cur = UnOf(cur).Child();
    }
    if (!cur) {
      return false;
    }
    if (cur->Type() != TT::kQueryExp) {
      const ScopedActiveRewriteSchema guard(&sc);
      return SafeNoThrow(cur);
    }
    const auto& nqe = cur->AsQueryExpression();
    if (!nqe.Exists() || nqe.Test() != nullptr || nqe.ArrayResult() ||
        !nqe.Query()) {
      return false;
    }
    const SelectStatement& nested = *nqe.Query();
    if (!nested.WithQueries().empty() || !nested.UnionAll().empty() ||
        nested.GetSetOperationTree() != nullptr ||
        nested.Qualify() != nullptr || nested.Having() != nullptr ||
        !nested.GroupBy().empty() || nested.IsGroupAll() ||
        nested.IsGroupByAll() || !nested.GroupingSets().empty() ||
        !nested.GroupingSetKeys().empty() || nested.HasDistinctOn() ||
        nested.WithTies() || !nested.OrderBy().empty() || nested.ForUpdate() ||
        nested.Sources().empty()) {
      return false;
    }
    Schema nested_sc;
    Exprs nested_jconds;
    for (const SelectSource& nsrc : nested.Sources()) {
      if (nsrc.query != nullptr || nsrc.sample.has_value() ||
          nsrc.vector_search.has_value() || nsrc.unnest != nullptr ||
          nsrc.is_lateral || nsrc.from_nested_join ||
          !nsrc.nested_sources.empty() || !nsrc.using_columns.empty() ||
          nsrc.join_type == JoinType::kLeft ||
          nsrc.join_type == JoinType::kRight ||
          nsrc.join_type == JoinType::kFull || q.IsShadowedCte(nsrc.table)) {
        return false;
      }
      const Str nrel = nsrc.alias.empty() ? nsrc.table : nsrc.alias;
      const auto ntbl = ctx.GetTable(nsrc.table);
      if (!ntbl.HasValue() || ntbl.Value() == nullptr) {
        return false;
      }
      nested_sc = nested_sc + BuildRelSchema(ntbl.Value()->GetSchema(), nrel,
                                             true, nullptr);
      if (nsrc.join_condition) {
        for (Expr& jc : SplitConjuncts(nsrc.join_condition)) {
          nested_jconds.push_back(std::move(jc));
        }
      }
    }
    // Place inner tables ahead of outer columns so unqualified names resolve
    // to the inner scope first.
    const Schema nested_combined = nested_sc + sc;
    for (const Named& ne : nested.SelectList()) {
      if (!ne.expression || ne.star_modifiers != nullptr ||
          rd::ContainsAggregate(ne.expression) ||
          rd::TreeContainsWindowCall(ne.expression) ||
          ContainsVolatileCall(ne.expression) ||
          !self(self, ne.expression, nested_combined, depth + 1)) {
        return false;
      }
    }
    for (const Expr& jc : nested_jconds) {
      if (rd::ContainsAggregate(jc) || rd::TreeContainsWindowCall(jc) ||
          ContainsVolatileCall(jc) ||
          !self(self, jc, nested_combined, depth + 1)) {
        return false;
      }
    }
    if (nested.WhereClause()) {
      for (const Expr& wc : SplitConjuncts(nested.WhereClause())) {
        if (rd::ContainsAggregate(wc) || rd::TreeContainsWindowCall(wc) ||
            ContainsVolatileCall(wc) ||
            !self(self, wc, nested_combined, depth + 1)) {
          return false;
        }
      }
    }
    return true;
  };
  if (!spec.inner_conjs.empty()) {
    const Schema combined = outer_schema + inner_schema;
    if (!rg::all_of(spec.inner_conjs, [&](const Expr& e) {
          return safe_inner_conj(safe_inner_conj, e, combined, 0);
        })) {
      return nullopt;
    }
  }
  if (exists) {
    if (spec.outer_keys.empty()) {
      return nullopt;
    }
    if (!spec.residual_conjs.empty()) {
      // A semi/anti join evaluates residuals over hash-bucket matches in an
      // order that may differ from nested-loop evaluation, and building the
      // inner side once may change which pairs raise. Require SafeNoThrow for
      // ALL residual conjuncts (both positive EXISTS and NOT EXISTS).
      if (neg && (sub.Qualify() || !sub.UnionAll().empty() || grouped_exists)) {
        return nullopt;
      }
      const Schema combined = outer_schema + inner_schema;
      const ScopedActiveRewriteSchema guard(&combined);
      if (!rg::all_of(spec.residual_conjs, SafeNoThrow)) {
        return nullopt;
      }
    }
    if (sub.Having()) {
      if (!spec.residual_conjs.empty() || sub.GroupBy().empty()) {
        return nullopt;
      }
      const ScopeMaps empty_outer;
      for (const Expr& g : sub.GroupBy()) {
        if (g == nullptr || g->Type() == TT::kConstantValue ||
            ExpressionContainsQuery(g)) {
          return nullopt;
        }
        auto qg = QualifyExpr(g, inner_sc, empty_outer);
        if (!qg) {
          return nullopt;
        }
        spec.inner_group_by.push_back(std::move(*qg));
      }
      auto qh = QualifyExpr(sub.Having(), inner_sc, empty_outer);
      if (!qh) {
        return nullopt;
      }
      spec.inner_having = std::move(*qh);
    }
    return Opt<DecorrSpec>(std::move(spec));
  }
  if (!IsCol(qe.Test()) || qe.Test()->TouchedColumns().size() != 1 ||
      (qe.Mode() != QuantifierMode::kIn &&
       (qe.Mode() != QuantifierMode::kAny || qe.Op() != BO::kEquals))) {
    return nullopt;
  }
  const auto probe = outer_sc.Resolve(ColOf(qe.Test()));
  const auto member = ResolveScoped(ColOf(sub.SelectList().front().expression),
                                    inner_sc, outer_sc);
  if (!probe || !member || member->first != Side::kInner ||
      !SamePhysicalJoinColType(outer_sc, *probe, inner_sc, member->second,
                               ctx)) {
    return nullopt;
  }
  spec.outer_keys.insert(spec.outer_keys.begin(), ColumnValueExp(*probe));
  spec.inner_keys.insert(spec.inner_keys.begin(),
                         ColumnValueExp(member->second));
  if (spec.kind == AntiJoinKind() &&
      (!ColNonNull(outer_sc, *probe, ctx) ||
       !ColNonNull(inner_sc, member->second, ctx) ||
       ColIsCompositeOrUnknown(outer_sc, *probe, ctx) ||
       ColIsCompositeOrUnknown(inner_sc, member->second, ctx))) {
    // Non-NULL STRUCT/ARRAY columns can still contain NULL fields/elements
    // where `=` yields UNKNOWN (e.g. `STRUCT(1) = STRUCT(NULL)`), so never
    // downgrade composite NOT IN to plain kAnti; keep kNullAwareAnti (which
    // `NullAwareAntiPredAlwaysTwoValued` preserves and `CanHashMarkNullAware`
    // routes to exact per-pair 3VL `OocLazyCrossJoinSource`).
    spec.kind = NullAwareAntiJoinKind();
  }
  return spec;
}

GroupId BuildOuterChain(cascades::Memo& memo, const QueryData& q,
                        const Exprs& ons,
                        const std::unordered_map<Str, GroupId>* leaves) {
  const size_t pc = q.outer_joins_.front().right_index;
  Strs cov(q.from_.begin(), q.from_.begin() + static_cast<std::ptrdiff_t>(pc));
  GroupId acc = 0;
  if (leaves != nullptr) {
    acc = leaves->at(cov.front());
    Strs pref{cov.front()};
    for (size_t i = 1; i < pc; ++i) {
      pref.push_back(cov[i]);
      const GroupId r = leaves->at(cov[i]);
      LE j = memo.NewJoin(acc, r);
      const bool hp = j.predicate && *j.predicate;
      j.operation = hp ? j.operation : Op::kCrossJoin;
      acc = memo.EnsureDerivedGroup(
          pref, "sample_outer_prefix|" + std::to_string(acc) + "|" +
                    std::to_string(r) + "|" +
                    (hp ? LenTag(ExprText(*j.predicate)) : Str("cross")));
      memo.AddExpression(acc, std::move(j));
    }
  } else {
    acc = memo.EnsureGroup(cov);
  }
  size_t oi = 0;
  for (size_t fi = pc; fi < q.from_.size(); ++fi) {
    const Str& rn = q.from_[fi];
    cov.push_back(rn);
    const GroupId r =
        leaves != nullptr ? leaves->at(rn) : memo.EnsureGroup({rn});
    if (oi < q.outer_joins_.size() && q.outer_joins_[oi].right_index == fi) {
      const auto& e = q.outer_joins_[oi];
      const Str tag = leaves != nullptr
                          ? "sample_outer_join|" + std::to_string(acc) + "|" +
                                std::to_string(r) + "|" +
                                std::to_string(static_cast<int>(e.join_kind)) +
                                "|" + LenTag(ExprText(ons[oi]))
                          : Str("outer_join|") + std::to_string(fi);
      const GroupId o = memo.EnsureDerivedGroup(cov, tag);
      if (e.join_kind == 3) {
        memo.AddExpression(o, memo.NewJoin(acc, r, ons[oi]));
      } else {
        memo.AddExpression(
            o, cascades::Memo::NewOuterJoin(acc, r, ons[oi], e.join_kind));
      }
      acc = o;
      ++oi;
    } else {
      const Str tag = "outer_inner_join|" + std::to_string(fi);
      const GroupId o = memo.EnsureDerivedGroup(cov, tag);
      memo.AddExpression(o,
                         LE{.operation = Op::kCrossJoin, .children = {acc, r}});
      acc = o;
    }
  }
  return acc;
}

struct LiftedLeaf {
  Str alias;
  LE expr;
  Opt<double> rows;
};

std::vector<LiftedLeaf> CollectLiftedLeaves(const QueryData& q) {
  std::vector<LiftedLeaf> out;
  for (const auto& [a, ref] : q.lifted_ctes_.recursive) {
    if (ref.body != nullptr) {
      out.push_back({a,
                     {.operation = Op::kRecursiveCte,
                      .relational_statement = ref.body,
                      .output_schema = ref.output_schema,
                      .cte_name = a,
                      .depth_spec = ref.depth_spec},
                     nullopt});
    } else {
      out.push_back({a, {}, nullopt});
    }
  }
  for (const auto& [a, der] : q.derived_plans_) {
    if (der != nullptr) {
      out.push_back({a,
                     {.operation = Op::kDerivedPlan,
                      .table = a,
                      .derived_plan = der,
                      .output_schema = der->GetSchema()},
                     static_cast<double>(der->EmitRowCount())});
    }
  }
  return out;
}

StatusOr<Plan> OptimizeNoFrom(const QueryData& q, const Nameds& exp_sel,
                              const OptimizerOptions& opts) {
  Plan src = std::make_shared<DummyScanPlan>();
  Expr pred = True();
  if (q.where_) {
    ASSIGN_OR_RETURN(Expr, rw,
                     (ExpressionRewriter(opts.expression_rules)
                          .TryRewrite(q.where_, RewriteContext::kPredicate)));
    pred = std::move(rw);
  }
  if (IsConst(pred) && (ValOf(pred).IsNull() || !ValOf(pred).Truthy())) {
    src = std::make_shared<EmptyPlan>(std::move(src));
  } else if (pred && !IsConst(pred)) {
    return Status::kNotImplemented;
  }
  Plan plan = std::make_shared<ProjectionPlan>(std::move(src), exp_sel);
  if (q.distinct_) {
    plan = std::make_shared<DistinctPlan>(std::move(plan));
  }
  if (q.limit_count_.has_value() || q.limit_offset_ != 0) {
    plan = std::make_shared<LimitPlan>(std::move(plan), q.limit_count_,
                                       q.limit_offset_);
  }
  cascades::PlanAlternative trace{.plan = std::move(plan),
                                  .rule_name = "no_from_projection"};
  cascades::AttachPlanExplainInfo(trace, {}, {});
  return std::move(trace.plan);
}

GroupId BuildJoinTree(
    cascades::Memo& memo, const QueryData& q,
    const QueryData::JoinTreeNode& root,
    const std::unordered_map<const QueryData::JoinTreeNode*, Expr>& on_map,
    const std::unordered_map<Str, GroupId>* leaves) {
  size_t seq = 0;
  auto rec = [&](auto& self,
                 const QueryData::JoinTreeNode& n) -> std::pair<GroupId, Strs> {
    if (!n.left && !n.right) {
      const Str& rel = q.from_.at(n.from_index);
      const GroupId g =
          leaves != nullptr ? leaves->at(rel) : memo.EnsureGroup({rel});
      return {g, Strs{rel}};
    }
    auto [lg, lrels] = self(self, *n.left);
    auto [rg, rrels] = self(self, *n.right);
    Strs cov = std::move(lrels);
    cov.insert(cov.end(), rrels.begin(), rrels.end());
    const auto it = on_map.find(&n);
    const Expr on = it != on_map.end() ? it->second : n.on_condition;
    const Str tag = "join_tree|" + std::to_string(seq++) + "|" +
                    std::to_string(static_cast<int>(n.join_kind));
    const GroupId o = memo.EnsureDerivedGroup(cov, tag);
    if (n.join_kind <= 2) {
      memo.AddExpression(o,
                         cascades::Memo::NewOuterJoin(lg, rg, on, n.join_kind));
    } else if (n.join_kind == 3 && on) {
      memo.AddExpression(o, memo.NewJoin(lg, rg, on));
    } else {
      memo.AddExpression(o,
                         LE{.operation = Op::kCrossJoin, .children = {lg, rg}});
    }
    return {o, std::move(cov)};
  };
  return rec(rec, root).first;
}

GroupId BuildSampleRoot(cascades::Memo& memo, const QueryData& q,
                        const Exprs& outer_ons,
                        const std::unordered_map<const QueryData::JoinTreeNode*,
                                                 Expr>& join_tree_ons,
                        bool is_outer) {
  std::unordered_map<Str, GroupId> leaves;
  for (const Str& rel : q.from_) {
    const GroupId base = memo.EnsureGroup({rel});
    leaves.emplace(rel, base);
    const auto s = q.samples_.find(rel);
    if (s == q.samples_.end()) {
      continue;
    }
    memo.Get(base).sample_barrier = true;
    const GroupId src = memo.EnsureDerivedGroup({rel}, "sample_scan|" + rel);
    for (const LE& be : memo.Get(base).expressions) {
      memo.AddExpression(src, be);
    }
    LE se{.operation = Op::kSample, .partition_by = s->second.partition_by};
    se.sample_method = s->second.method;
    se.sample_unit = s->second.unit;
    se.sample_size = s->second.size;
    se.sample_seed = s->second.repeatable_seed;
    se.sample_with_weight = s->second.with_weight;
    se.sample_weight_alias = s->second.weight_alias;
    leaves[rel] = WrapUnary(memo, {rel}, "sample|" + rel, src, std::move(se));
  }
  if (q.join_tree_ != nullptr) {
    return BuildJoinTree(memo, q, *q.join_tree_, join_tree_ons, &leaves);
  }
  if (is_outer) {
    return BuildOuterChain(memo, q, outer_ons, &leaves);
  }
  GroupId acc = leaves.at(q.from_.front());
  Strs cov{q.from_.front()};
  for (size_t i = 1; i < q.from_.size(); ++i) {
    cov.push_back(q.from_[i]);
    const GroupId r = leaves.at(q.from_[i]);
    LE j = memo.NewJoin(acc, r);
    const bool hp = j.predicate && *j.predicate;
    j.operation = hp ? j.operation : Op::kCrossJoin;
    acc = memo.EnsureDerivedGroup(
        cov, "sample_join|" + std::to_string(acc) + "|" + std::to_string(r) +
                 "|" + LenTag(hp ? (*j.predicate)->ToString() : Str("<null>")));
    memo.AddExpression(acc, std::move(j));
  }
  return acc;
}

const ExpressionRuleSet& DefaultValueContextRules() {
  return ExpressionRuleSet::DefaultValueContext();
}

}  // namespace

StatusOr<Plan> Optimizer::Optimize(const QueryData& query,
                                   TransactionContext& ctx) {
  return Optimize(query, ctx, OptimizerOptions::Default());
}

namespace {
bool IsSupportedGroupingAgg(const AggregateExpression& a) {
  const AT t = a.GetType();
  return !a.Distinct() && !a.NeedsGroupContext() && !a.WhereFilter() &&
         a.InnerGroupBy().empty() &&
         (t == AT::kCount || t == AT::kSum || t == AT::kMin || t == AT::kMax ||
          t == AT::kAvg || t == AT::kAnyValue);
}

bool SupportsGroupingOutputExpr(const Expr& e, bool* saw_agg) {
  if (!e || ExpressionContainsQuery(e) || rd::TreeContainsWindowCall(e)) {
    return false;
  }
  if (e->Type() == TT::kAggregateExp) {
    if (!IsSupportedGroupingAgg(e->AsAggregateExpression())) {
      return false;
    }
    if (saw_agg != nullptr) {
      *saw_agg = true;
    }
    return true;
  }
  for (const Expr& ch : ExpressionChildren(e)) {
    if (!SupportsGroupingOutputExpr(ch, saw_agg)) {
      return false;
    }
  }
  return true;
}
}  // namespace

bool Optimizer::SupportsGrouping(const Exprs& keys, const Nameds& outputs) {
  if (outputs.empty()) {
    return false;
  }
  for (const Expr& k : keys) {
    if (!k || ExpressionContainsQuery(k) || rd::TreeContainsWindowCall(k) ||
        rd::ContainsAggregate(k)) {
      return false;
    }
  }
  bool saw_agg = false;
  for (const Named& o : outputs) {
    if (!SupportsGroupingOutputExpr(o.expression, &saw_agg)) {
      return false;
    }
  }
  // Global (keyless) aggregation requires at least one aggregate expression.
  return !keys.empty() || saw_agg;
}

StatusOr<Plan> Optimizer::OptimizeGrouping(const QueryData& core,
                                           const Plan& input, const Exprs& keys,
                                           const Nameds& outputs,
                                           TransactionContext& ctx,
                                           const OptimizerOptions& options,
                                           const Expression& having,
                                           const GroupingTailSpec& tail) {
  const Expression eff_having = tail.having ? tail.having : having;
  if (!SupportsGrouping(keys, outputs) ||
      ExpressionContainsQuery(core.where_) ||
      ExpressionContainsQuery(eff_having)) {
    return Status::kNotImplemented;
  }
  if (!tail.order_expressions.empty() &&
      tail.order_expressions.size() != tail.order_ascending.size()) {
    return Status::kNotImplemented;
  }
  Schema computed_sc;
  const Schema* in_sc_ptr = nullptr;
  if (input != nullptr) {
    in_sc_ptr = &input->GetSchema();
  } else {
    for (const Str& rel : core.from_) {
      if (const auto dit = core.derived_plans_.find(rel);
          dit != core.derived_plans_.end() && dit->second != nullptr) {
        computed_sc = computed_sc + BuildRelSchema(dit->second->GetSchema(),
                                                   rel, true, &core);
        continue;
      }
      if (const auto rit = core.lifted_ctes_.recursive.find(rel);
          rit != core.lifted_ctes_.recursive.end()) {
        computed_sc = computed_sc + BuildRelSchema(rit->second.output_schema,
                                                   rel, true, &core);
        continue;
      }
      auto tbl_or = ctx.GetTable(PhysName(core.aliases_, rel));
      if (!tbl_or.HasValue()) {
        return Status::kNotImplemented;
      }
      computed_sc = computed_sc + BuildRelSchema(tbl_or.Value()->GetSchema(),
                                                 rel, true, &core);
    }
    in_sc_ptr = &computed_sc;
  }
  const Schema& in_sc = *in_sc_ptr;
  Exprs res_keys;
  std::unordered_map<int, Col> key_cols;
  std::unordered_map<Str, Col> key_text_to_col;
  StrSet names;
  StrSet used_unqual;
  for (const Expr& key : keys) {
    if (IsCol(key)) {
      const int off = in_sc.Offset(ColOf(key));
      if (off < 0) {
        return Status::kNotImplemented;
      }
      if (key_cols.contains(off)) {
        continue;
      }
      const Col& cn = in_sc.GetColumn(static_cast<size_t>(off)).Name();
      // Deduplicate on the qualified name (e.g. n1.n_name vs n2.n_name in
      // TPC-H Q7); AggregationPlan::GenerateSchema preserves the qualifier
      // whenever the key is a qualified ColumnValue.
      if ((!cn.schema.empty() && names.contains(cn.name)) ||
          !names.insert(cn.ToString()).second) {
        return Status::kNotImplemented;
      }
      used_unqual.insert(cn.name);
      key_cols.emplace(off, cn);
      key_text_to_col.emplace(ExprText(key), cn);
      res_keys.push_back(ColumnValueExp(cn));
    } else {
      if (rg::any_of(key->TouchedColumns(),
                     [&](const Col& c) { return in_sc.Offset(c) < 0; })) {
        return Status::kNotImplemented;
      }
      const Str ktext = ExprText(key);
      if (key_text_to_col.contains(ktext)) {
        continue;
      }
      const Str synthetic = "group_key_" + std::to_string(res_keys.size());
      if (used_unqual.contains(synthetic) || !names.insert(synthetic).second) {
        return Status::kNotImplemented;
      }
      used_unqual.insert(synthetic);
      key_text_to_col.emplace(ktext, Col("", synthetic));
      res_keys.push_back(key);
    }
  }
  Nameds aggs, proj;
  std::unordered_map<Str, Str> agg_text_to_name;
  auto register_agg = [&](const Expr& agg_expr) -> Opt<Str> {
    if (!agg_expr || agg_expr->Type() != TT::kAggregateExp) {
      return nullopt;
    }
    const auto& a = agg_expr->AsAggregateExpression();
    const AT at = a.GetType();
    if (!IsSupportedGroupingAgg(a)) {
      return nullopt;
    }
    if (rg::any_of(agg_expr->TouchedColumns(), [&](const Col& c) {
          return (at != AT::kCount || c.name != "*") && in_sc.Offset(c) < 0;
        })) {
      return nullopt;
    }
    const Str text = ExprText(agg_expr);
    if (const auto it = agg_text_to_name.find(text);
        it != agg_text_to_name.end()) {
      return it->second;
    }
    Str name = "$group_aggregate_" + std::to_string(aggs.size());
    while (used_unqual.contains(name) || !names.insert(name).second) {
      name += "_";
    }
    used_unqual.insert(name);
    aggs.emplace_back(name, agg_expr);
    agg_text_to_name.emplace(text, name);
    return name;
  };
  auto bind_post_agg = [&](const Expr& root_expr, bool* ok) -> Expr {
    auto walk = [&](auto& self, const Expr& e) -> Expr {
      if (!e || !*ok) {
        return e;
      }
      if (ExpressionContainsQuery(e) || rd::TreeContainsWindowCall(e)) {
        *ok = false;
        return e;
      }
      if (const auto kit = key_text_to_col.find(ExprText(e));
          kit != key_text_to_col.end()) {
        return ColumnValueExp(kit->second);
      }
      if (e->Type() == TT::kAggregateExp) {
        Opt<Str> aname = register_agg(e);
        if (!aname) {
          *ok = false;
          return e;
        }
        return ColumnValueExp(*aname);
      }
      if (IsCol(e)) {
        const auto it = key_cols.find(in_sc.Offset(ColOf(e)));
        if (it == key_cols.end()) {
          *ok = false;
          return e;
        }
        return ColumnValueExp(it->second);
      }
      Exprs ch = ExpressionChildren(e);
      bool changed_ch = false;
      for (Expr& c : ch) {
        Expr nc = self(self, c);
        if (nc != c) {
          c = std::move(nc);
          changed_ch = true;
        }
      }
      return changed_ch ? WithExpressionChildren(e, std::move(ch)) : e;
    };
    return walk(walk, root_expr);
  };
  for (const Named& o : outputs) {
    bool out_ok = true;
    Expr bound = bind_post_agg(o.expression, &out_ok);
    if (!out_ok || !bound) {
      return Status::kNotImplemented;
    }
    proj.emplace_back(o.name, std::move(bound));
  }
  Expr rw_having;
  if (eff_having) {
    bool having_ok = true;
    rw_having = bind_post_agg(eff_having, &having_ok);
    if (!having_ok) {
      return Status::kNotImplemented;
    }
  }
  Exprs rw_order;
  if (!tail.order_expressions.empty()) {
    rw_order.reserve(tail.order_expressions.size());
    for (const Expr& ord : tail.order_expressions) {
      if (!ord || ExpressionContainsQuery(ord) ||
          rd::TreeContainsWindowCall(ord)) {
        return Status::kNotImplemented;
      }
      Expr bound_ord;
      if (IsCol(ord) && ColOf(ord).schema.empty()) {
        int alias_match = -1;
        size_t alias_hits = 0;
        for (size_t i = 0; i < outputs.size(); ++i) {
          if (!outputs[i].name.empty() &&
              IdentifierEquals(outputs[i].name, ColOf(ord).name)) {
            alias_match = static_cast<int>(i);
            ++alias_hits;
          }
        }
        if (alias_hits == 1 && (in_sc.Offset(ColOf(ord)) < 0 ||
                                !key_cols.contains(in_sc.Offset(ColOf(ord))))) {
          bound_ord = proj[static_cast<size_t>(alias_match)].expression;
        }
      }
      if (!bound_ord) {
        bool ord_ok = true;
        bound_ord = bind_post_agg(ord, &ord_ok);
        if (!ord_ok || !bound_ord) {
          return Status::kNotImplemented;
        }
      }
      rw_order.push_back(std::move(bound_ord));
    }
  }
  if (aggs.empty()) {
    if (input == nullptr || rw_having || !rw_order.empty() || tail.has_limit ||
        tail.limit_count != 0 || tail.limit_offset != 0 || tail.distinct ||
        !rg::all_of(res_keys, IsCol)) {
      return Status::kNotImplemented;
    }
    Nameds key_outs;
    for (const Expr& k : res_keys) {
      key_outs.emplace_back(ColOf(k));
    }
    Plan dist = std::make_shared<DistinctPlan>(
        std::make_shared<ProjectionPlan>(input, key_outs));
    Plan result = input;
    WrapPlan(result, std::make_shared<ProjectionPlan>(dist, proj),
             /*preserves_rows=*/false);
    return result;
  }
  // AggregationPlan always outputs (grouping_keys..., aggs...), so DISTINCT
  // inside the Memo deduplicates on the full grouped tuple (which is already
  // unique). When SELECT drops any grouping key or computes new expressions,
  // DISTINCT must run after ProjectionPlan.
  const bool all_gkeys_projected = rg::all_of(res_keys, [&](const Expr& gk) {
    if (!IsCol(gk)) {
      return false;
    }
    const Col& gc = ColOf(gk);
    return rg::any_of(proj, [&](const Named& p) {
      return p.expression && IsCol(p.expression) && ColOf(p.expression) == gc;
    });
  });
  const bool distinct_needs_post_proj =
      tail.distinct &&
      (!all_gkeys_projected || !rg::all_of(proj, [](const Named& p) {
        return p.expression && IsCol(p.expression);
      }));
  if (distinct_needs_post_proj &&
      (!rw_order.empty() || (tail.has_limit && tail.limit_count != 0) ||
       tail.limit_offset != 0)) {
    return Status::kNotImplemented;
  }
  QueryData grouped = core;
  grouped.select_ = std::move(aggs);
  grouped.grouping_keys_ = std::move(res_keys);
  grouped.having_ = std::move(rw_having);
  if (tail.distinct && !distinct_needs_post_proj) {
    grouped.distinct_ = true;
  }
  if (!rw_order.empty()) {
    grouped.order_expressions_ = std::move(rw_order);
    grouped.order_ascending_ = tail.order_ascending;
    grouped.order_nulls_first_ = tail.order_nulls_first;
  }
  grouped.limit_count_ = (tail.has_limit && tail.limit_count != 0)
                             ? std::optional<size_t>(tail.limit_count)
                             : std::nullopt;
  grouped.limit_offset_ = tail.limit_offset;
  grouped.with_ties_ = tail.with_ties && !grouped.order_expressions_.empty() &&
                       grouped.limit_count_.has_value();
  ASSIGN_OR_RETURN(Plan, agg_plan, Optimize(grouped, ctx, options));
  WrapPlan(agg_plan, std::make_shared<ProjectionPlan>(agg_plan, proj));
  if (distinct_needs_post_proj) {
    WrapPlan(agg_plan, std::make_shared<DistinctPlan>(agg_plan));
  }
  if (tail.has_limit && tail.limit_count == 0) {
    WrapPlan(agg_plan, std::make_shared<EmptyPlan>(agg_plan));
  }
  return agg_plan;
}

namespace {

struct DphypCeConj {
  plan_ir::RelBitSet bits;
  Expr expr;  // Non-null only when ce_feedback is enabled and not const-true.
  bool is_col_eq{false};
  bool has_measured{false};
  double sel{0.33};
  int32_t ec_id{-1};
};

struct NonInnerCeJoin {
  JoinKind kind{JoinKind::kLeftOuter};
  Strs lhs_rels;
  Strs rhs_rels;
  Exprs conjs;
};

struct DphypNonInnerEdge {
  JoinKind kind{JoinKind::kLeftOuter};
  plan_ir::RelBitSet lhs_scope;
  plan_ir::RelBitSet rhs_scope;
  plan_ir::RelBitSet pred_bits;
  double sel{0.33};
  bool has_measured{false};
};

struct DphypCeContext {
  std::vector<Str> idx_to_rel;
  std::vector<Opt<feedback::RelationInstance>> idx_instances;
  std::vector<DphypCeConj> conjs;
  std::vector<DphypNonInnerEdge> non_inner_edges;
  std::function<Opt<double>(const Strs&)> cardinality_oracle;
  const feedback::CeFeedbackCache* ce_feedback{nullptr};
  std::shared_ptr<JoinCeCache> ce_cache;
  bool want_lp{true};
  bool has_samples{false};
  bool is_pure_inner{true};
};

join_order::JoinCardinalityFn BuildDphypCardinalityCallback(
    const cascades::Memo& memo, const Strs& from_rels,
    const std::vector<cascades::ConjunctInfo>& conjs,
    const cascades::RuleContext& rctx, bool has_samples,
    bool allow_shared_ce_cache = true, bool shared_ce_preprimed = false,
    const std::vector<NonInnerCeJoin>* non_inner_joins = nullptr,
    bool is_pure_inner = true) {
  auto ctx = std::make_shared<DphypCeContext>();
  ctx->cardinality_oracle = rctx.cardinality_oracle;
  ctx->ce_feedback = rctx.ce_feedback;
  ctx->has_samples = has_samples;
  ctx->is_pure_inner = is_pure_inner;
  ctx->want_lp =
      is_pure_inner && !platform::EnvTruthy("TINYLAMB_DISABLE_LPBOUND");
  const bool want_fb = is_pure_inner && ctx->ce_feedback != nullptr &&
                       !has_samples &&
                       !static_cast<bool>(ctx->cardinality_oracle);
  if (is_pure_inner && !has_samples &&
      !static_cast<bool>(ctx->cardinality_oracle) && from_rels.size() >= 2 &&
      from_rels.size() <= stats::kMaxLpQueryRels) {
    if (shared_ce_preprimed && allow_shared_ce_cache &&
        rctx.ce_cache != nullptr) {
      ctx->ce_cache = rctx.ce_cache;
    } else {
      Exprs lp_exprs;
      lp_exprs.reserve(conjs.size());
      for (const auto& ci : conjs) {
        if (ci.conjunct) {
          lp_exprs.push_back(ci.conjunct);
        }
      }
      auto cache = (allow_shared_ce_cache && rctx.ce_cache != nullptr)
                       ? rctx.ce_cache
                       : MakeJoinCeCache();
      if (PrimeJoinCeCache(*cache, memo, from_rels, lp_exprs, rctx,
                           ctx->want_lp)) {
        ctx->ce_cache = std::move(cache);
      }
    }
  }

  for (const Str& rel : from_rels) {
    if (!memo.ContainsRelation({rel})) {
      continue;
    }
    const auto bit = memo.RelBits({rel}).MinBit();
    if (!bit.has_value()) {
      continue;
    }
    if (*bit >= ctx->idx_to_rel.size()) {
      ctx->idx_to_rel.resize(*bit + 1);
      if (want_fb) {
        ctx->idx_instances.resize(*bit + 1);
      }
    }
    ctx->idx_to_rel[*bit] = rel;
    if (want_fb) {
      if (const auto tit = rctx.tables.find(rel);
          tit != rctx.tables.end() && tit->second != nullptr) {
        ctx->idx_instances[*bit] = feedback::RelationInstance{
            .alias = rel,
            .physical_table = Str(tit->second->GetSchema().Name()),
            .layout_generation =
                rctx.transaction != nullptr
                    ? rctx.transaction->TableLayoutEpoch(*tit->second)
                    : tit->second->LayoutGeneration()};
      }
    }
  }

  const auto is_single_unique = [&](const Str& rel, const Schema& tsc,
                                    const Column& col) -> bool {
    if (col.GetConstraint().ctype == Constraint::kPrimaryKey) {
      size_t pk_cols = 0;
      for (size_t i = 0; i < tsc.ColumnCount(); ++i) {
        if (tsc.GetColumn(i).GetConstraint().ctype == Constraint::kPrimaryKey) {
          ++pk_cols;
        }
      }
      if (pk_cols == 1) {
        return true;
      }
    } else if (col.GetConstraint().IsUnique() && col.IsNotNull()) {
      return true;
    }
    if (col.IsNotNull()) {
      const auto& uks = memo.GetTableUniqueKeys();
      if (const auto uit = uks.find(rel); uit != uks.end()) {
        for (const auto& kc : uit->second) {
          if (kc.size() == 1 && IdentifierEquals(kc[0], col.Name().name)) {
            return true;
          }
        }
      }
    }
    return false;
  };

  struct ColSide {
    Str rel;
    const Column* meta{nullptr};
    double base_r{1.0};
    double ndv{0.0};
    double nn_frac{1.0};
    bool measured{false};
    bool unique{false};
  };
  const auto resolve_side = [&](const Col& col,
                                const Strs& cand_rels) -> Opt<ColSide> {
    Str rel;
    if (!col.schema.empty()) {
      if (rctx.tables.contains(col.schema)) {
        rel = col.schema;
      } else {
        for (const Str& cr : cand_rels) {
          if (IdentifierEquals(cr, col.schema) && rctx.tables.contains(cr)) {
            rel = cr;
            break;
          }
        }
      }
    } else {
      for (const Str& cr : cand_rels) {
        const auto tit = rctx.tables.find(cr);
        if (tit == rctx.tables.end() || tit->second == nullptr) {
          continue;
        }
        if (tit->second->GetSchema().Offset(Col("", col.name)) >= 0) {
          if (!rel.empty()) {
            return nullopt;
          }
          rel = cr;
        }
      }
    }
    if (rel.empty()) {
      return nullopt;
    }
    const auto tit = rctx.tables.find(rel);
    if (tit == rctx.tables.end() || tit->second == nullptr) {
      return nullopt;
    }
    const Schema& tsc = tit->second->GetSchema();
    const int off = tsc.Offset(Col("", col.name));
    if (off < 0 || static_cast<size_t>(off) >= tsc.ColumnCount()) {
      return nullopt;
    }
    ColSide out;
    out.rel = rel;
    out.meta = &tsc.GetColumn(static_cast<size_t>(off));
    out.unique = is_single_unique(rel, tsc, *out.meta);
    if (const auto sit = rctx.statistics.find(rel);
        sit != rctx.statistics.end() && sit->second != nullptr) {
      out.base_r = std::max(1.0, static_cast<double>(sit->second->LiveRows()));
      if (static_cast<size_t>(off) < sit->second->Columns()) {
        const ColumnStats& cs = sit->second->Column(static_cast<size_t>(off));
        if (cs.IsMeasured()) {
          out.measured = true;
          const double tot =
              static_cast<double>(cs.NonNullCount() + cs.NullCount());
          out.nn_frac =
              tot > 0.0 ? static_cast<double>(cs.NonNullCount()) / tot : 0.0;
          out.ndv = static_cast<double>(
              cs.BaseDomainNdv() > 0 ? cs.BaseDomainNdv() : cs.Distinct());
        }
      }
    } else {
      const double ur = memo.UnfilteredRelationRows(rel);
      out.base_r = (std::isfinite(ur) && ur >= 1.0) ? ur : 1.0;
    }
    return out;
  };

  std::unordered_map<Str, size_t> col_ids;
  std::vector<size_t> dsu;
  const auto get_col_id = [&](const Str& rel, const Str& name) -> size_t {
    Str key = rel;
    key.push_back('\0');
    key.append(name);
    const auto [it, ins] = col_ids.emplace(std::move(key), dsu.size());
    if (ins) {
      dsu.push_back(it->second);
    }
    return it->second;
  };
  const auto dsu_find = [&](size_t x) -> size_t {
    while (dsu[x] != x) {
      dsu[x] = dsu[dsu[x]];
      x = dsu[x];
    }
    return x;
  };
  std::vector<size_t> conj_dsu_node;
  bool any_measured_conj = false;

  for (const auto& ci : conjs) {
    if (!ci.conjunct || ci.relations.empty() ||
        !memo.ContainsRelation(ci.relations)) {
      continue;
    }
    const plan_ir::RelBitSet bits = memo.RelBits(ci.relations);
    const bool is_multi = bits.PopCount() >= 2;
    if (!is_multi && !want_fb) {
      continue;
    }
    for (const Expr& part : SplitConjuncts(ci.conjunct)) {
      if (!part) {
        continue;
      }
      DphypCeConj dc;
      dc.bits = bits;
      if (want_fb) {
        bool skip_text = false;
        if (part->Type() == TT::kConstantValue &&
            !ContainsParameterSlot(part)) {
          const Value& v = part->AsConstantValue().GetValue();
          skip_text = !v.IsNull() && v.Truthy();
        }
        if (!skip_text) {
          dc.expr = part;
        }
      }
      size_t ec_node = std::numeric_limits<size_t>::max();
      if (is_multi) {
        if (IsBin(part, BO::kEquals) && IsCol(BinOf(part).Left()) &&
            IsCol(BinOf(part).Right())) {
          dc.is_col_eq = true;
          const auto s1 = resolve_side(ColOf(BinOf(part).Left()), ci.relations);
          const auto s2 =
              resolve_side(ColOf(BinOf(part).Right()), ci.relations);
          if (s1 && s2) {
            if (s1->measured || s2->measured) {
              const double d1 = (s1->measured && s1->ndv > 0.0)
                                    ? s1->ndv
                                    : (s1->unique ? s1->base_r : 0.0);
              const double d2 = (s2->measured && s2->ndv > 0.0)
                                    ? s2->ndv
                                    : (s2->unique ? s2->base_r : 0.0);
              const double denom = std::max({1.0, d1, d2});
              dc.sel =
                  std::clamp((s1->nn_frac * s2->nn_frac) / denom, 0.0, 1.0);
              dc.has_measured = true;
              any_measured_conj = true;
            } else if (s1->unique && s2->unique) {
              dc.sel = 1.0 / std::max(s1->base_r, s2->base_r);
            } else if (s1->unique) {
              dc.sel = 1.0 / s1->base_r;
            } else if (s2->unique) {
              dc.sel = 1.0 / s2->base_r;
            } else {
              dc.sel =
                  std::clamp(1.0 / std::sqrt(std::min(s1->base_r, s2->base_r)),
                             1e-6, 0.25);
            }
            if (s1->meta->Type() == s2->meta->Type() &&
                s1->meta->IsUnsigned() == s2->meta->IsUnsigned() &&
                s1->meta->GetCollation() == s2->meta->GetCollation()) {
              const size_t a =
                  dsu_find(get_col_id(s1->rel, s1->meta->Name().name));
              const size_t b =
                  dsu_find(get_col_id(s2->rel, s2->meta->Name().name));
              if (a != b) {
                dsu[b] = a;
              }
              ec_node = a;
            }
          } else {
            dc.sel = 0.1;
          }
        } else if (IsBin(part, BO::kEquals)) {
          dc.sel = 0.1;
        } else {
          dc.sel = 0.33;
        }
      }
      conj_dsu_node.push_back(ec_node);
      ctx->conjs.push_back(std::move(dc));
    }
  }

  bool any_measured_non_inner = false;
  if (non_inner_joins != nullptr) {
    const auto rels_to_bits = [&](const Strs& rs) -> plan_ir::RelBitSet {
      plan_ir::RelBitSet out;
      for (const Str& r : rs) {
        if (memo.ContainsRelation({r})) {
          out = out.Union(memo.RelBits({r}));
        }
      }
      return out;
    };
    const StrSet empty_opaque;
    for (const NonInnerCeJoin& nj : *non_inner_joins) {
      if (!rd::OneOf(nj.kind, JoinKind::kLeftOuter, JoinKind::kRightOuter,
                     JoinKind::kSemi, JoinKind::kAnti)) {
        continue;
      }
      JoinKind canon_kind = nj.kind;
      plan_ir::RelBitSet lb = rels_to_bits(nj.lhs_rels);
      plan_ir::RelBitSet rb = rels_to_bits(nj.rhs_rels);
      if (lb.Empty() || rb.Empty()) {
        continue;
      }
      // Canonicalize A RIGHT OUTER JOIN B into B LEFT OUTER JOIN A to match
      // `GenerateCdc`. Direct `kRightOuter` lookups swap back on query.
      if (canon_kind == JoinKind::kRightOuter) {
        canon_kind = JoinKind::kLeftOuter;
        std::swap(lb, rb);
      }
      Strs both_rels = nj.lhs_rels;
      both_rels.insert(both_rels.end(), nj.rhs_rels.begin(), nj.rhs_rels.end());
      std::unordered_map<Str, size_t> edge_col_ids;
      std::vector<size_t> edge_dsu;
      const auto edge_get_col = [&](const Str& rel, const Str& name) -> size_t {
        Str key = rel;
        key.push_back('\0');
        key.append(name);
        const auto [it, ins] =
            edge_col_ids.emplace(std::move(key), edge_dsu.size());
        if (ins) {
          edge_dsu.push_back(it->second);
        }
        return it->second;
      };
      const auto edge_dsu_find = [&](size_t x) -> size_t {
        while (edge_dsu[x] != x) {
          edge_dsu[x] = edge_dsu[edge_dsu[x]];
          x = edge_dsu[x];
        }
        return x;
      };
      std::vector<std::pair<size_t, double>> edge_eqs;
      double non_eq_sel = 1.0;
      bool edge_meas = false;
      plan_ir::RelBitSet pred_bits;
      for (const Expr& raw : nj.conjs) {
        for (const Expr& part : SplitConjuncts(raw)) {
          if (!part) {
            continue;
          }
          StrSet crels;
          if (ConjunctRels(part, rctx.tables, empty_opaque, &crels)) {
            for (const Str& cr : crels) {
              if (memo.ContainsRelation({cr})) {
                pred_bits = pred_bits.Union(memo.RelBits({cr}));
              }
            }
          }
          if (IsBin(part, BO::kEquals) && IsCol(BinOf(part).Left()) &&
              IsCol(BinOf(part).Right())) {
            const auto s1 = resolve_side(ColOf(BinOf(part).Left()), both_rels);
            const auto s2 = resolve_side(ColOf(BinOf(part).Right()), both_rels);
            double psel = 0.1;
            size_t ec_node = std::numeric_limits<size_t>::max();
            if (s1 && s2) {
              if (s1->measured || s2->measured) {
                const double d1 = (s1->measured && s1->ndv > 0.0)
                                      ? s1->ndv
                                      : (s1->unique ? s1->base_r : 0.0);
                const double d2 = (s2->measured && s2->ndv > 0.0)
                                      ? s2->ndv
                                      : (s2->unique ? s2->base_r : 0.0);
                const double denom = std::max({1.0, d1, d2});
                psel =
                    std::clamp((s1->nn_frac * s2->nn_frac) / denom, 0.0, 1.0);
                edge_meas = true;
              } else if (s1->unique && s2->unique) {
                psel = 1.0 / std::max(s1->base_r, s2->base_r);
              } else if (s1->unique) {
                psel = 1.0 / s1->base_r;
              } else if (s2->unique) {
                psel = 1.0 / s2->base_r;
              } else {
                psel = std::clamp(
                    1.0 / std::sqrt(std::min(s1->base_r, s2->base_r)), 1e-6,
                    0.25);
              }
              if (s1->meta->Type() == s2->meta->Type() &&
                  s1->meta->IsUnsigned() == s2->meta->IsUnsigned() &&
                  s1->meta->GetCollation() == s2->meta->GetCollation()) {
                const size_t a =
                    edge_dsu_find(edge_get_col(s1->rel, s1->meta->Name().name));
                const size_t b =
                    edge_dsu_find(edge_get_col(s2->rel, s2->meta->Name().name));
                if (a != b) {
                  edge_dsu[b] = a;
                }
                ec_node = a;
              }
            }
            edge_eqs.emplace_back(ec_node, psel);
          } else if (IsBin(part, BO::kEquals)) {
            non_eq_sel *= 0.1;
          } else {
            non_eq_sel *= 0.33;
          }
        }
      }
      if (!pred_bits.Empty() && edge_meas) {
        std::vector<double> eq_sels;
        eq_sels.reserve(edge_eqs.size());
        std::vector<std::pair<size_t, size_t>> seen_edge_ec;
        for (const auto& [ec_node, psel] : edge_eqs) {
          if (ec_node != std::numeric_limits<size_t>::max()) {
            const size_t root = edge_dsu_find(ec_node);
            const auto it = rg::find_if(
                seen_edge_ec, [&](const auto& kv) { return kv.first == root; });
            if (it != seen_edge_ec.end()) {
              eq_sels[it->second] = std::min(eq_sels[it->second], psel);
              continue;
            }
            seen_edge_ec.emplace_back(root, eq_sels.size());
          }
          eq_sels.push_back(psel);
        }
        const double esel = std::clamp(
            cascades::EstimateEquijoinSelectivity(eq_sels) * non_eq_sel, 0.0,
            1.0);
        ctx->non_inner_edges.push_back(DphypNonInnerEdge{
            .kind = canon_kind,
            .lhs_scope = lb,
            .rhs_scope = rb,
            .pred_bits = std::move(pred_bits),
            .sel = esel,
            .has_measured = true,
        });
        any_measured_non_inner = true;
      }
    }
  }

  if (!ctx->cardinality_oracle && !want_fb && !any_measured_conj &&
      !any_measured_non_inner && !ctx->ce_cache) {
    return {};
  }

  std::unordered_map<size_t, int32_t> root_to_ec;
  int32_t next_ec = 0;
  for (size_t i = 0; i < ctx->conjs.size(); ++i) {
    if (conj_dsu_node[i] == std::numeric_limits<size_t>::max()) {
      continue;
    }
    const size_t r = dsu_find(conj_dsu_node[i]);
    const auto [it, ins] = root_to_ec.emplace(r, next_ec);
    if (ins) {
      ++next_ec;
    }
    ctx->conjs[i].ec_id = it->second;
  }

  return [ctx = std::shared_ptr<const DphypCeContext>(std::move(ctx))](
             const join_order::JoinCardinalityInput& in) -> double {
    const plan_ir::RelBitSet all = in.lhs_rels.Union(in.rhs_rels);
    bool all_known = true;
    all.ForEachBit([&](size_t b) {
      if (b >= ctx->idx_to_rel.size() || ctx->idx_to_rel[b].empty()) {
        all_known = false;
      }
    });
    Opt<double> template_mult;
    if (all_known && ctx->cardinality_oracle) {
      Strs rels;
      rels.reserve(all.PopCount());
      all.ForEachBit([&](size_t b) { rels.push_back(ctx->idx_to_rel[b]); });
      rg::sort(rels);
      if (const auto ov = ctx->cardinality_oracle(rels);
          ov && std::isfinite(*ov) && *ov >= 0.0) {
        return *ov;
      }
    } else if (all_known && ctx->is_pure_inner && ctx->ce_feedback != nullptr &&
               !ctx->has_samples && in.kind == JoinKind::kInner &&
               (ctx->ce_feedback->Size() > 0 ||
                ctx->ce_feedback->TemplateSize() > 0)) {
      std::vector<feedback::RelationInstance> instances;
      instances.reserve(all.PopCount());
      bool all_tables = true;
      all.ForEachBit([&](size_t b) {
        if (b >= ctx->idx_instances.size() || !ctx->idx_instances[b]) {
          all_tables = false;
          return;
        }
        instances.push_back(*ctx->idx_instances[b]);
      });
      if (all_tables) {
        std::vector<Expr> conjs;
        for (const DphypCeConj& dc : ctx->conjs) {
          if (dc.expr && dc.bits.IsSubsetOf(all)) {
            conjs.push_back(dc.expr);
          }
        }
        if (ctx->ce_feedback->Size() > 0) {
          if (const auto key = feedback::BuildCanonicalFeedbackKey(
                  static_cast<uint8_t>(Op::kJoin), instances, conjs)) {
            if (const auto obs = ctx->ce_feedback->Lookup(*key);
                obs.has_value() && std::isfinite(obs->observed_rows) &&
                obs->observed_rows >= 0.0) {
              return obs->observed_rows;
            }
          }
        }
        if (ctx->ce_feedback->TemplateSize() > 0) {
          if (const auto tkey = feedback::BuildTemplateFeedbackKey(
                  static_cast<uint8_t>(Op::kJoin), instances, conjs)) {
            template_mult = ctx->ce_feedback->LookupTemplateMultiplier(*tkey);
          }
        }
      }
    }

    double sel = std::clamp(in.combined_selectivity, 0.0, 1.0);
    const bool is_mixed_cross = !ctx->is_pure_inner &&
                                in.edge_indices.empty() &&
                                in.combined_selectivity >= 1.0;
    if (all_known && in.kind == JoinKind::kInner && !is_mixed_cross) {
      bool any_meas = false;
      std::vector<double> eq_sels;
      std::vector<std::pair<int32_t, size_t>> seen_ec;
      double non_eq_sel = 1.0;
      for (const DphypCeConj& dc : ctx->conjs) {
        if (!dc.bits.IsSubsetOf(all) || !dc.bits.Intersects(in.lhs_rels) ||
            !dc.bits.Intersects(in.rhs_rels)) {
          continue;
        }
        any_meas |= dc.has_measured;
        if (dc.is_col_eq) {
          if (dc.ec_id >= 0) {
            auto it = rg::find_if(
                seen_ec, [&](const auto& kv) { return kv.first == dc.ec_id; });
            if (it != seen_ec.end()) {
              eq_sels[it->second] = std::min(eq_sels[it->second], dc.sel);
              continue;
            }
            seen_ec.emplace_back(dc.ec_id, eq_sels.size());
          }
          eq_sels.push_back(dc.sel);
        } else {
          non_eq_sel *= dc.sel;
        }
      }
      if (any_meas) {
        sel = std::clamp(
            cascades::EstimateEquijoinSelectivity(eq_sels) * non_eq_sel, 0.0,
            1.0);
      }
    } else if (all_known && !ctx->non_inner_edges.empty() &&
               rd::OneOf(in.kind, JoinKind::kLeftOuter, JoinKind::kRightOuter,
                         JoinKind::kSemi, JoinKind::kAnti)) {
      const bool is_right = in.kind == JoinKind::kRightOuter;
      const JoinKind match_kind = is_right ? JoinKind::kLeftOuter : in.kind;
      const plan_ir::RelBitSet& match_l = is_right ? in.rhs_rels : in.lhs_rels;
      const plan_ir::RelBitSet& match_r = is_right ? in.lhs_rels : in.rhs_rels;
      bool matched = false;
      double prod = 1.0;
      for (const DphypNonInnerEdge& ne : ctx->non_inner_edges) {
        if (ne.kind == match_kind && ne.has_measured &&
            ne.pred_bits.IsSubsetOf(all) &&
            ne.pred_bits.Intersects(in.lhs_rels) &&
            ne.pred_bits.Intersects(in.rhs_rels) &&
            ne.lhs_scope.Intersects(match_l) &&
            ne.rhs_scope.Intersects(match_r)) {
          prod *= ne.sel;
          matched = true;
        }
      }
      if (matched) {
        sel = std::clamp(prod, 0.0, 1.0);
      }
    }
    const double log_l = std::log(std::max(1.0, in.lhs_rows));
    const double log_r = std::log(std::max(1.0, in.rhs_rows));
    const double log_s = sel > 0.0 ? std::log(sel) : -1e9;
    double est = std::max(1.0, join_order::detail::SafeExp(
                                   join_order::detail::EstimateJoinLogRows(
                                       log_l, log_r, log_s, in.kind)));
    Opt<double> lp_bound;
    if (all_known && in.kind == JoinKind::kInner && ctx->ce_cache != nullptr) {
      const JoinCeOutcome outcome = EvalCachedJoinCeAndLpBound(
          *ctx->ce_cache, all, /*want_ce=*/true, ctx->want_lp);
      if (outcome.ce.source != JoinCeSource::kNone &&
          std::isfinite(outcome.ce.rows) && outcome.ce.rows >= 0.0) {
        est = std::max(1.0, outcome.ce.rows);
      }
      if (ctx->want_lp && outcome.lp_bound.has_value() &&
          std::isfinite(*outcome.lp_bound) && *outcome.lp_bound >= 0.0) {
        lp_bound = std::max(1.0, *outcome.lp_bound);
        est = std::min(est, *lp_bound);
      }
    }
    if (template_mult.has_value() && std::isfinite(*template_mult) &&
        *template_mult > 0.0) {
      est = std::max(1.0, est * *template_mult);
      if (lp_bound.has_value()) {
        est = std::min(est, *lp_bound);
      }
    }
    return est;
  };
}

void ApplyOptimizerOptionsToRuleContext(const OptimizerOptions& opts,
                                        size_t blocking_ops,
                                        cascades::RuleContext* rctx) {
  const size_t ops = std::max<size_t>(1, blocking_ops);
  rctx->concurrent_blocking_ops = ops;
  if (opts.operator_memory_budget_bytes > 0) {
    rctx->operator_memory_budget_bytes = opts.operator_memory_budget_bytes;
  } else if (opts.query_memory_budget_bytes > 0) {
    const auto& pb = ProcessMemoryBudget::Global();
    const size_t ov = pb.OpMemoryOverrideBytes();
    const size_t split = std::max<size_t>(size_t{256} << 10,
                                          opts.query_memory_budget_bytes / ops);
    if (pb.AlwaysSpillEnabled()) {
      constexpr size_t kSpill = size_t{256} << 10;
      rctx->operator_memory_budget_bytes =
          ov > 0 ? std::min({ov, kSpill, split}) : std::min(kSpill, split);
    } else {
      rctx->operator_memory_budget_bytes = ov > 0 ? std::min(ov, split) : split;
    }
  } else {
    rctx->operator_memory_budget_bytes =
        cascades::DefaultPlannerOperatorMemoryBudgetBytes(ops);
  }
  rctx->effective_dop = opts.effective_dop;
  rctx->cardinality_oracle = opts.cardinality_oracle;
  rctx->ce_feedback = opts.ce_feedback;
  if (!opts.cardinality_oracle && rctx->ce_cache == nullptr) {
    rctx->ce_cache = MakeJoinCeCache();
  }
  if (rctx->stats_filter_cache == nullptr) {
    rctx->stats_filter_cache = MakeStatsFilterCache();
  }
}

Expr QualifyCheckExprForRel(const Expr& e,  // NOLINT(misc-no-recursion)
                            const Str& rel) {
  if (!e) {
    return e;
  }
  if (e->Type() == TT::kColumnValue) {
    const Col& cn = e->AsColumnValue().GetColumnName();
    return ColumnValueExp(Col(rel, cn.name));
  }
  auto kids = ExpressionChildren(e);
  if (kids.empty()) {
    return e;
  }
  for (Expr& ch : kids) {
    ch = QualifyCheckExprForRel(ch, rel);
  }
  return WithExpressionChildren(e, std::move(kids));
}

Expr SubstituteColWithNull(const Expr& e,  // NOLINT(misc-no-recursion)
                           const Col& target) {
  if (!e) {
    return e;
  }
  if (e->Type() == TT::kColumnValue &&
      e->AsColumnValue().GetColumnName() == target) {
    return ConstantValueExp(Value());
  }
  auto kids = ExpressionChildren(e);
  if (kids.empty()) {
    return e;
  }
  for (Expr& ch : kids) {
    ch = SubstituteColWithNull(ch, target);
  }
  return WithExpressionChildren(e, std::move(kids));
}

bool CollectNullCauseCols(const Expr& e,  // NOLINT(misc-no-recursion)
                          const Schema& sc, std::vector<Col>* out) {
  if (!e) {
    return false;
  }
  switch (e->Type()) {
    case TT::kColumnValue: {
      const Col& cn = e->AsColumnValue().GetColumnName();
      const int off = sc.Offset(cn);
      if (off < 0) {
        return false;
      }
      const Column& col = sc.GetColumn(static_cast<size_t>(off));
      // Non-NULL STRUCT/ARRAY values can still contain NULL elements/fields and
      // make comparisons (e.g. STRUCT(1, NULL) = STRUCT(1, 1)) return NULL.
      if (rd::OneOf(col.Type(), VT::kStruct, VT::kArray, VT::kNull) ||
          col.IsVector()) {
        return false;
      }
      if (rg::find(*out, cn) == out->end()) {
        out->push_back(cn);
      }
      return true;
    }
    case TT::kConstantValue: {
      const Value& v = ValOf(e);
      return !v.IsNull() &&
             !rd::OneOf(v.type, VT::kStruct, VT::kArray, VT::kNull) &&
             !v.IsJson();
    }
    case TT::kUnaryExp: {
      const UO op = e->AsUnaryExpression().Op();
      if (rd::OneOf(op, UO::kIsNull, UO::kIsNotNull, UO::kIsTrue,
                    UO::kIsNotTrue, UO::kIsFalse, UO::kIsNotFalse)) {
        return true;
      }
      if (rd::OneOf(op, UO::kNot, UO::kMinus, UO::kBitwiseNot)) {
        return CollectNullCauseCols(e->AsUnaryExpression().Child(), sc, out);
      }
      return false;
    }
    case TT::kBinaryExp: {
      const auto& b = e->AsBinaryExpression();
      const BO op = b.Op();
      if (op == BO::kIsDistinctFrom || op == BO::kIsNotDistinctFrom) {
        return true;
      }
      if (rd::OneOf(op, BO::kAnd, BO::kOr, BO::kXor, BO::kEquals,
                    BO::kNotEquals, BO::kLessThan, BO::kLessThanEquals,
                    BO::kGreaterThan, BO::kGreaterThanEquals, BO::kLike,
                    BO::kNotLike, BO::kAdd, BO::kSubtract, BO::kMultiply,
                    BO::kDivide, BO::kModulo, BO::kShiftLeft,
                    BO::kShiftRight)) {
        return CollectNullCauseCols(b.Left(), sc, out) &&
               CollectNullCauseCols(b.Right(), sc, out);
      }
      return false;
    }
    default:
      return false;
  }
}

bool IsAlwaysNonTruthy(const Expr& e) {  // NOLINT(misc-no-recursion)
  if (!e) {
    return false;
  }
  if (e->Type() == TT::kConstantValue) {
    return ValOf(e).IsNull() || !ValOf(e).Truthy();
  }
  if (e->Type() == TT::kCastExp) {
    const auto kids = ExpressionChildren(e);
    return kids.size() == 1 && kids[0] &&
           kids[0]->Type() == TT::kConstantValue && ValOf(kids[0]).IsNull();
  }
  if (e->Type() == TT::kBinaryExp) {
    const auto& b = e->AsBinaryExpression();
    if (b.Op() == BO::kAnd) {
      return IsAlwaysNonTruthy(b.Left()) || IsAlwaysNonTruthy(b.Right());
    }
    if (b.Op() == BO::kOr) {
      return IsAlwaysNonTruthy(b.Left()) && IsAlwaysNonTruthy(b.Right());
    }
  }
  return false;
}

bool IsAlwaysTrueStrict(const Expr& e);  // NOLINT(misc-no-recursion)

bool IsAlwaysFalseStrict(const Expr& e) {  // NOLINT(misc-no-recursion)
  if (!e) {
    return false;
  }
  if (e->Type() == TT::kConstantValue) {
    return !ValOf(e).IsNull() && !ValOf(e).Truthy();
  }
  if (e->Type() == TT::kUnaryExp) {
    const auto& u = e->AsUnaryExpression();
    if (u.Op() == UO::kNot) {
      return IsAlwaysTrueStrict(u.Child());
    }
    if (u.Op() == UO::kIsNotNull && u.Child() &&
        u.Child()->Type() == TT::kConstantValue) {
      return ValOf(u.Child()).IsNull();
    }
    if (rd::OneOf(u.Op(), UO::kIsTrue, UO::kIsFalse) && u.Child() &&
        u.Child()->Type() == TT::kConstantValue && ValOf(u.Child()).IsNull()) {
      return true;
    }
    return false;
  }
  if (e->Type() == TT::kBinaryExp) {
    const auto& b = e->AsBinaryExpression();
    if (b.Op() == BO::kAnd) {
      return IsAlwaysFalseStrict(b.Left()) || IsAlwaysFalseStrict(b.Right());
    }
    if (b.Op() == BO::kOr) {
      return IsAlwaysFalseStrict(b.Left()) && IsAlwaysFalseStrict(b.Right());
    }
  }
  return false;
}

bool IsAlwaysTrueStrict(const Expr& e) {  // NOLINT(misc-no-recursion)
  if (!e) {
    return false;
  }
  if (e->Type() == TT::kConstantValue) {
    return !ValOf(e).IsNull() && ValOf(e).Truthy();
  }
  if (e->Type() == TT::kUnaryExp) {
    const auto& u = e->AsUnaryExpression();
    if (u.Op() == UO::kNot) {
      return IsAlwaysFalseStrict(u.Child());
    }
    if (u.Op() == UO::kIsNull && u.Child() &&
        u.Child()->Type() == TT::kConstantValue) {
      return ValOf(u.Child()).IsNull();
    }
    if (rd::OneOf(u.Op(), UO::kIsNotTrue, UO::kIsNotFalse) && u.Child() &&
        u.Child()->Type() == TT::kConstantValue && ValOf(u.Child()).IsNull()) {
      return true;
    }
    return false;
  }
  if (e->Type() == TT::kBinaryExp) {
    const auto& b = e->AsBinaryExpression();
    if (b.Op() == BO::kAnd) {
      return IsAlwaysTrueStrict(b.Left()) && IsAlwaysTrueStrict(b.Right());
    }
    if (b.Op() == BO::kOr) {
      return IsAlwaysTrueStrict(b.Left()) || IsAlwaysTrueStrict(b.Right());
    }
  }
  return false;
}

bool ExprAllPureNoThrow(const Expr& e, const Schema& sc) {
  if (!e || ContainsParameterSlot(e) || ExpressionContainsQuery(e)) {
    return false;
  }
  const EffectSummary eff = SummarizeEffects(e, &sc);
  return eff.is_deterministic && !eff.has_param_slot && !eff.may_throw;
}

bool LogicalSubtreeHasNullableSource(
    const normalize::LogicalNode* node) {  // NOLINT(misc-no-recursion)
  if (!node) {
    return false;
  }
  const Op op = node->expr.operation;
  if (rd::OneOf(op, Op::kOuterJoin, Op::kApply, Op::kCteConsumer,
                Op::kDerivedPlan, Op::kValues, Op::kUnnest,
                Op::kRecursiveCte) ||
      rd::IsSetOp(op) ||
      (op == Op::kJoin &&
       (node->expr.join_type == static_cast<uint8_t>(JoinKind::kSingle) ||
        node->expr.join_type == static_cast<uint8_t>(JoinKind::kMark)))) {
    return true;
  }
  return rg::any_of(node->kids, [](const auto& k) {
    return LogicalSubtreeHasNullableSource(k.get());
  });
}

void SimplifyLogicalTreeExpressions(
    normalize::LogicalNode* node,  // NOLINT(misc-no-recursion)
    const Schema& search_sc, const ExpressionRuleSet& base_rules,
    bool inside_nullable, const ExpressionRuleSet& val_rules,
    const ExpressionRuleSet& pred_rules) {
  if (!node || node->sample_barrier || node->expr.operation == Op::kEmpty) {
    return;
  }
  const Op op = node->expr.operation;
  const bool local_nullable =
      inside_nullable || LogicalSubtreeHasNullableSource(node);
  const bool trust_nn = !local_nullable;

  const auto all_cols_in_schema = [&](const Expr& e) {
    if (!e) {
      return false;
    }
    for (const Col& c : e->TouchedColumns()) {
      if (c.name == "*" || search_sc.Offset(c) < 0) {
        return false;
      }
    }
    return true;
  };

  const auto rewrite_value_expr =
      [&](Expr& e, std::optional<bool> trust_override = std::nullopt) {
        if (!e || ExpressionContainsQuery(e) || rd::TreeContainsWindowCall(e) ||
            rd::ContainsAggregate(e) || !all_cols_in_schema(e)) {
          return;
        }
        const bool val_trust_nn = trust_override.value_or(trust_nn);
        const ScopedActiveRewriteSchema guard(&search_sc, val_trust_nn);
        ExpressionRewriter val_rw(val_rules);
        val_rw.set_schema(&search_sc, val_trust_nn);
        auto rw1 = val_rw.TryRewrite(e, RewriteContext::kValue);
        if (!rw1.HasValue() || !rw1.Value()) {
          return;
        }
        Expr typed1 = RewriteTypedArithmetic(rw1.Value(), search_sc);
        if (!typed1) {
          return;
        }
        if (typed1.get() != rw1.Value().get()) {
          auto rw2 = val_rw.TryRewrite(typed1, RewriteContext::kValue);
          if (rw2.HasValue() && rw2.Value()) {
            Expr typed2 = RewriteTypedArithmetic(rw2.Value(), search_sc);
            if (typed2) {
              typed1 = std::move(typed2);
            }
          }
        }
        if (typed1.get() != e.get()) {
          e = std::move(typed1);
          node->is_base_group = false;
        }
      };

  const auto rewrite_pred_expr = [&](Expr& e, bool pred_trust_nn) {
    if (!e || ExpressionContainsQuery(e) || rd::TreeContainsWindowCall(e) ||
        rd::ContainsAggregate(e) || !all_cols_in_schema(e)) {
      return;
    }
    const ScopedActiveRewriteSchema guard(&search_sc, pred_trust_nn);
    ExpressionRewriter pred_rw(pred_rules);
    pred_rw.set_schema(&search_sc, pred_trust_nn);
    auto rw_or = pred_rw.TryRewrite(e, RewriteContext::kPredicate);
    if (!rw_or.HasValue() || !rw_or.Value()) {
      return;
    }
    Expr typed = RewriteTypedArithmetic(rw_or.Value(), search_sc);
    if (!typed) {
      return;
    }
    Expr simp = SimplifyFilter(typed, search_sc);
    if (simp && simp.get() != e.get()) {
      e = std::move(simp);
      node->is_base_group = false;
    }
  };

  const bool pred_trust_nn =
      trust_nn && op != Op::kOuterJoin &&
      !(op == Op::kJoin &&
        (node->expr.join_type == static_cast<uint8_t>(JoinKind::kSingle) ||
         node->expr.join_type == static_cast<uint8_t>(JoinKind::kMark)));
  const bool three_valued_join =
      (op == Op::kAntiJoin &&
       node->expr.join_type ==
           static_cast<uint8_t>(JoinKind::kNullAwareAnti)) ||
      (op == Op::kJoin &&
       node->expr.join_type == static_cast<uint8_t>(JoinKind::kMark) &&
       node->expr.mark_null_aware);
  if (node->scan_filter) {
    rewrite_pred_expr(node->scan_filter, pred_trust_nn);
  }
  if (node->expr.predicate && *node->expr.predicate &&
      rd::OneOf(op, Op::kSelection, Op::kJoin, Op::kOuterJoin, Op::kSemiJoin,
                Op::kAntiJoin)) {
    if (three_valued_join) {
      rewrite_value_expr(*node->expr.predicate, pred_trust_nn);
    } else {
      rewrite_pred_expr(*node->expr.predicate, pred_trust_nn);
    }
  }
  if (rd::OneOf(op, Op::kProjection, Op::kSort, Op::kTopN)) {
    for (Named& t : node->expr.target_list) {
      rewrite_value_expr(t.expression);
    }
  }
  if (op == Op::kAggregation) {
    // Value-context rules also apply to each aggregate's primary argument
    // (e.g. `SUM(CASE WHEN p THEN 0 ELSE 1 END)` folds to a never-NULL {0, 1}
    // unary predicate that conditional-aggregate masks recognize), matching
    // the argument simplification of the QueryData optimizer path.
    const auto rewrite_agg_args = [&](auto& self, Expr& e) -> void {
      if (!e || ExpressionContainsQuery(e) || rd::TreeContainsWindowCall(e)) {
        return;
      }
      std::vector<Expr> kids = ExpressionChildren(e);
      if (kids.empty()) {
        return;
      }
      bool changed = false;
      if (e->Type() == TT::kAggregateExp) {
        Expr& arg = kids[0];
        if (!arg || (IsCol(arg) && ColOf(arg).name == "*")) {
          return;
        }
        const Expr before = arg;
        rewrite_value_expr(arg);
        changed = arg.get() != before.get();
      } else {
        for (Expr& k : kids) {
          const Expr before = k;
          self(self, k);
          changed = changed || k.get() != before.get();
        }
      }
      if (changed) {
        e = WithExpressionChildren(e, std::move(kids));
        node->is_base_group = false;
      }
    };
    for (Named& t : node->expr.target_list) {
      rewrite_agg_args(rewrite_agg_args, t.expression);
    }
  }
  for (size_t i = 0; i < node->kids.size(); ++i) {
    const bool kid_nullable =
        inside_nullable ||
        (op == Op::kOuterJoin && ((node->expr.join_type == 0 && i == 1) ||
                                  (node->expr.join_type == 1 && i == 0) ||
                                  node->expr.join_type == 2)) ||
        (op == Op::kJoin &&
         (node->expr.join_type == static_cast<uint8_t>(JoinKind::kSingle) ||
          node->expr.join_type == static_cast<uint8_t>(JoinKind::kMark)) &&
         i == 1);
    SimplifyLogicalTreeExpressions(node->kids[i].get(), search_sc, base_rules,
                                   kid_nullable, val_rules, pred_rules);
  }
}

struct CheckConjunctInfo {
  Expr qck;
  bool null_cols_known{false};
  std::vector<Col> null_cols;
  std::vector<Col> residual_null_cols;
  bool touches_double_or_ci{false};
};

bool ExprTouchesDoubleOrCi(const Expr& e, const Schema& sc) {
  if (!e) {
    return false;
  }
  for (const Col& cn : e->TouchedColumns()) {
    const int off = sc.Offset(cn);
    if (off >= 0) {
      const Column& c = sc.GetColumn(static_cast<size_t>(off));
      if (c.Type() == VT::kDouble ||
          c.GetCollation() ==
              static_cast<uint8_t>(Collation::kCaseInsensitive)) {
        return true;
      }
    }
  }
  return false;
}

bool CheckColsEquiCompatible(const Column& a, const Column& b) {
  if (a.Type() != b.Type() || a.IsUnsigned() != b.IsUnsigned() ||
      a.IsBool() != b.IsBool() || a.IntegerBits() != b.IntegerBits() ||
      a.GetCollation() != b.GetCollation() ||
      a.NumericPrecision() != b.NumericPrecision() ||
      a.NumericScale() != b.NumericScale() || a.IsVector() || b.IsVector()) {
    return false;
  }
  return !rd::OneOf(a.Type(), VT::kNull, VT::kDouble, VT::kArray, VT::kStruct);
}

Expr ReplaceSingleRelCol(const Expr& e, const Col& from,
                         const Col& to) {  // NOLINT(misc-no-recursion)
  if (!e) {
    return e;
  }
  if (e->Type() == TT::kColumnValue) {
    const Col& cn = ColOf(e);
    if (IdentifierEquals(cn.name, from.name) &&
        (cn.schema.empty() || IdentifierEquals(cn.schema, from.schema))) {
      return ColumnValueExp(to);
    }
    return e;
  }
  std::vector<Expr> kids = ExpressionChildren(e);
  bool changed = false;
  for (Expr& k : kids) {
    Expr nk = ReplaceSingleRelCol(k, from, to);
    if (nk.get() != k.get()) {
      k = std::move(nk);
      changed = true;
    }
  }
  return changed ? WithExpressionChildren(e, std::move(kids)) : e;
}

bool IsSimpleConstCmpOnCol(const Expr& e, const Col& col,
                           const Column& col_meta) {
  if (!e || e->Type() != TT::kBinaryExp || ContainsParameterSlot(e)) {
    return false;
  }
  const auto& b = e->AsBinaryExpression();
  if (!rd::OneOf(b.Op(), BO::kEquals, BO::kNotEquals, BO::kLessThan,
                 BO::kLessThanEquals, BO::kGreaterThan,
                 BO::kGreaterThanEquals)) {
    return false;
  }
  const std::optional<SargDomain> dom = SargDomainOfColumn(&col_meta);
  if (!dom) {
    return false;
  }
  const auto extract_lit = [](const Expr& rhs) -> std::optional<Value> {
    if (!rhs) {
      return std::nullopt;
    }
    if (rhs->Type() == TT::kConstantValue) {
      return ValOf(rhs);
    }
    if (rhs->Type() == TT::kIntervalExp && rhs->TouchedColumns().empty()) {
      return Value::Interval(rhs->AsIntervalExpression().GetIntervalValue());
    }
    return std::nullopt;
  };
  const auto matches = [&](const Expr& lhs, const Expr& rhs) {
    if (!IsCol(lhs)) {
      return false;
    }
    const std::optional<Value> v = extract_lit(rhs);
    if (!v) {
      return false;
    }
    const Col& cn = ColOf(lhs);
    return IdentifierEquals(cn.name, col.name) &&
           (cn.schema.empty() || IdentifierEquals(cn.schema, col.schema)) &&
           SargLiteralInDomain(*v, *dom);
  };
  return matches(b.Left(), b.Right()) || matches(b.Right(), b.Left());
}

StatusOr<size_t>
FoldCheckConstraintContradictionsImpl(  // NOLINT(misc-no-recursion)
    const cascades::Memo& memo,
    std::unique_ptr<normalize::LogicalNode>* node_ptr,
    const std::unordered_map<Str, std::shared_ptr<Table>>& tables,
    const ExpressionRuleSet& expr_rules,
    const std::unordered_map<Str, std::vector<CheckConstraintCheck>>& decoded,
    bool inside_inner_block) {
  constexpr size_t kMaxJointCheckConjuncts = 32;
  constexpr size_t kMaxPropagatedPerScan = 8;
  if (node_ptr == nullptr || !*node_ptr) {
    return size_t{0};
  }
  normalize::LogicalNode& node = **node_ptr;
  if (node.expr.operation == Op::kEmpty || node.sample_barrier) {
    return size_t{0};
  }
  const auto collect_rel_checks =
      [&](const Str& rel, const Schema& phys_sc, const Schema& rel_sc,
          std::vector<bool>* col_not_null,
          std::vector<CheckConjunctInfo>* out) -> Status {
    col_not_null->assign(rel_sc.ColumnCount(), false);
    for (size_t ci = 0; ci < rel_sc.ColumnCount(); ++ci) {
      (*col_not_null)[ci] = rel_sc.GetColumn(ci).IsNotNull();
    }
    const auto ck_it = decoded.find(rel);
    if (ck_it == decoded.end() || ck_it->second.empty()) {
      return Status::kSuccess;
    }
    const ExpressionRuleSet val_rules = expr_rules.FilterValueContext();
    ExpressionRewriter val_rw(val_rules);
    val_rw.set_schema(&rel_sc, /*trust_not_null=*/false);
    auto rejects_null_strict = [&](const Expr& qck,
                                   const Col& col) -> StatusOr<bool> {
      const Expr sub = SubstituteColWithNull(qck, col);
      if (IsAlwaysFalseStrict(sub)) {
        return true;
      }
      auto rw_or = val_rw.TryRewrite(sub, RewriteContext::kValue);
      if (!rw_or.HasValue()) {
        if (rw_or.GetStatus().GetCode() == StatusCode::kInvalidArgument) {
          return false;
        }
        return rw_or.GetStatus();
      }
      return IsAlwaysFalseStrict(rw_or.Value());
    };
    for (const CheckConstraintCheck& ck : ck_it->second) {
      if (!ck.expr || !ExprAllPureNoThrow(ck.expr, phys_sc)) {
        continue;
      }
      // In SQL 3VL, (a AND b) IS NOT FALSE iff (a IS NOT FALSE) AND
      // (b IS NOT FALSE), so each conjunct is independently enforceable.
      for (const Expr& raw_conj : SplitConjuncts(ck.expr)) {
        Expr qck = QualifyCheckExprForRel(raw_conj, rel);
        CheckConjunctInfo info;
        info.touches_double_or_ci = ExprTouchesDoubleOrCi(qck, rel_sc);
        info.null_cols_known =
            CollectNullCauseCols(qck, rel_sc, &info.null_cols);
        for (const Col& tc : qck->TouchedColumns()) {
          const int off = rel_sc.Offset(tc);
          if (off >= 0 && !(*col_not_null)[static_cast<size_t>(off)]) {
            ASSIGN_OR_RETURN(
                bool, rej,
                rejects_null_strict(
                    qck, rel_sc.GetColumn(static_cast<size_t>(off)).Name()));
            if (rej) {
              (*col_not_null)[static_cast<size_t>(off)] = true;
            }
          }
        }
        info.qck = std::move(qck);
        out->push_back(std::move(info));
      }
    }
    for (CheckConjunctInfo& info : *out) {
      if (!info.null_cols_known) {
        continue;
      }
      for (const Col& c : info.null_cols) {
        const int off = rel_sc.Offset(c);
        if (off >= 0 && !(*col_not_null)[static_cast<size_t>(off)]) {
          info.residual_null_cols.push_back(c);
        }
      }
    }
    return Status::kSuccess;
  };

  if (node.expr.operation == Op::kScan && node.scan_filter &&
      !node.relations.empty() && node.relations.size() == 1) {
    const Str& rel = node.relations[0];
    const auto ck_it = decoded.find(rel);
    const auto tbl_it = tables.find(rel);
    if (ck_it != decoded.end() && tbl_it != tables.end() &&
        !ck_it->second.empty()) {
      const Schema& phys_sc = tbl_it->second->GetSchema();
      const Schema rel_sc =
          BuildRelSchema(phys_sc, rel, /*qualify=*/true, nullptr);
      bool filter_safe = true;
      for (const Expr& conj : SplitConjuncts(node.scan_filter)) {
        if (!ExprAllPureNoThrow(conj, rel_sc)) {
          filter_safe = false;
          break;
        }
      }
      if (filter_safe) {
        ExpressionRewriter rw(expr_rules);
        rw.set_schema(&rel_sc, /*trust_not_null=*/false);
        const auto branch_impossible = [&](const Expr& cond) -> StatusOr<bool> {
          auto rw_or = rw.TryRewrite(cond, RewriteContext::kPredicate);
          if (!rw_or.HasValue()) {
            // Wrapping a near-limit scan_filter in `qck AND ...` can exceed
            // ExpressionRewriter's depth limit; skip folding instead of failing
            // optimization.
            if (rw_or.GetStatus().GetCode() == StatusCode::kInvalidArgument) {
              return false;
            }
            return rw_or.GetStatus();
          }
          const Expr rewritten = rw_or.MoveValue();
          if (IsAlwaysNonTruthy(rewritten)) {
            return true;
          }
          const Expr simplified =
              SimplifyFilter(rewritten ? rewritten : cond, rel_sc);
          return IsAlwaysNonTruthy(simplified);
        };
        std::vector<bool> col_not_null;
        std::vector<CheckConjunctInfo> check_infos;
        RETURN_IF_FAIL(collect_rel_checks(rel, phys_sc, rel_sc, &col_not_null,
                                          &check_infos));
        auto fold_scan_empty = [&]() {
          const bool bl = node.branch_local;
          const bool sb = node.sample_barrier;
          *node_ptr = normalize::MakeUnaryLogicalNode(
              LE{.operation = Op::kEmpty}, std::move(*node_ptr), "check_empty");
          (*node_ptr)->branch_local = bl;
          (*node_ptr)->sample_barrier = sb;
          return size_t{1};
        };
        // Cache whether `node.scan_filter` rejects NULL for each nullable col.
        std::vector<int8_t> filter_rej_null(rel_sc.ColumnCount(), -1);
        auto filter_rejects_null_col = [&](const Col& col) -> StatusOr<bool> {
          const int off = rel_sc.Offset(col);
          if (off < 0) {
            return false;
          }
          const auto idx = static_cast<size_t>(off);
          if (col_not_null[idx]) {
            return true;
          }
          if (filter_rej_null[idx] < 0) {
            ASSIGN_OR_RETURN(bool, dead,
                             branch_impossible(
                                 SubstituteColWithNull(node.scan_filter, col)));
            filter_rej_null[idx] = dead ? 1 : 0;
          }
          return filter_rej_null[idx] == 1;
        };
        // Single-conjunct contradiction check (also handles disjunctive CHECKs
        // and respects CHECK-proven NOT NULL columns from sibling conjuncts).
        std::vector<Expr> active_qcks;
        for (const CheckConjunctInfo& info : check_infos) {
          if (!info.null_cols_known) {
            continue;
          }
          bool null_dead = true;
          for (const Col& col : info.residual_null_cols) {
            ASSIGN_OR_RETURN(bool, dead, filter_rejects_null_col(col));
            if (!dead) {
              null_dead = false;
              break;
            }
          }
          if (!null_dead) {
            continue;
          }
          ASSIGN_OR_RETURN(bool, true_dead,
                           branch_impossible(BinaryExpressionExp(
                               info.qck, BO::kAnd, node.scan_filter)));
          if (true_dead) {
            return fold_scan_empty();
          }
          if (active_qcks.size() < kMaxJointCheckConjuncts) {
            active_qcks.push_back(info.qck);
          }
        }
        // Joint contradiction check across all CHECK conjuncts that must hold
        // TRUE on every row surviving `node.scan_filter`.
        if (active_qcks.size() >= 2) {
          Expr combined = BinaryExpressionExp(CombineConjuncts(active_qcks),
                                              BO::kAnd, node.scan_filter);
          ASSIGN_OR_RETURN(bool, joint_dead,
                           branch_impossible(std::move(combined)));
          if (joint_dead) {
            return fold_scan_empty();
          }
        }
        // Tautology removal: drop any conjunct `f` of `scan_filter` implied by
        // the enforced CHECK conjuncts (jointly or individually), accounting
        // for columns proven NOT NULL by sibling CHECK conjuncts.
        const auto conjs = SplitConjuncts(node.scan_filter);
        auto is_always_truthy = [&](const Expr& cond) -> StatusOr<bool> {
          auto rw_or = rw.TryRewrite(cond, RewriteContext::kPredicate);
          if (!rw_or.HasValue()) {
            if (rw_or.GetStatus().GetCode() == StatusCode::kInvalidArgument) {
              return false;
            }
            return rw_or.GetStatus();
          }
          const Expr rewritten = rw_or.MoveValue();
          const Expr simplified =
              SimplifyFilter(rewritten ? rewritten : cond, rel_sc);
          const Expr target = simplified ? simplified : rewritten;
          return target && target->Type() == TT::kConstantValue &&
                 !ValOf(target).IsNull() && ValOf(target).Truthy();
        };
        std::vector<Expr> definite_taut_qcks;
        for (const CheckConjunctInfo& info : check_infos) {
          if (!info.touches_double_or_ci && info.null_cols_known &&
              info.residual_null_cols.empty() &&
              definite_taut_qcks.size() < kMaxJointCheckConjuncts) {
            definite_taut_qcks.push_back(info.qck);
          }
        }
        const Expr joint_definite = definite_taut_qcks.empty()
                                        ? Expr{}
                                        : CombineConjuncts(definite_taut_qcks);
        std::vector<Expr> kept;
        kept.reserve(conjs.size());
        size_t dropped = 0;
        auto col_is_not_null = [&](const Col& c) {
          const int off = rel_sc.Offset(c);
          return off >= 0 && col_not_null[static_cast<size_t>(off)];
        };
        for (const Expr& f : conjs) {
          if (ExprTouchesDoubleOrCi(f, rel_sc)) {
            kept.push_back(f);
            continue;
          }
          std::vector<Col> f_null_cols;
          const bool f_nc_ok = CollectNullCauseCols(f, rel_sc, &f_null_cols);
          bool tautology = false;
          if (f_nc_ok && joint_definite &&
              rg::all_of(f_null_cols, col_is_not_null)) {
            const Expr neg_f = UnaryExpressionExp(f, UO::kNot);
            ASSIGN_OR_RETURN(bool, neg_dead,
                             branch_impossible(BinaryExpressionExp(
                                 joint_definite, BO::kAnd, neg_f)));
            tautology = neg_dead;
          }
          if (!tautology && f_nc_ok) {
            for (const CheckConjunctInfo& info : check_infos) {
              if (info.touches_double_or_ci || !info.null_cols_known) {
                continue;
              }
              bool null_ok = true;
              for (const Col& col : info.residual_null_cols) {
                ASSIGN_OR_RETURN(
                    bool, f_true_on_null,
                    is_always_truthy(SubstituteColWithNull(f, col)));
                if (!f_true_on_null) {
                  null_ok = false;
                  break;
                }
              }
              if (!null_ok) {
                continue;
              }
              bool f_null_possible = false;
              for (const Col& col : f_null_cols) {
                if (col_is_not_null(col) ||
                    rg::find(info.residual_null_cols, col) !=
                        info.residual_null_cols.end()) {
                  continue;
                }
                f_null_possible = true;
                break;
              }
              if (f_null_possible) {
                continue;
              }
              const Expr neg_f = UnaryExpressionExp(f, UO::kNot);
              ASSIGN_OR_RETURN(bool, neg_dead,
                               branch_impossible(BinaryExpressionExp(
                                   info.qck, BO::kAnd, neg_f)));
              if (neg_dead) {
                tautology = true;
                break;
              }
            }
          }
          if (tautology) {
            ++dropped;
          } else {
            kept.push_back(f);
          }
        }
        if (dropped > 0) {
          node.scan_filter =
              kept.empty() ? Expr{} : CombineConjuncts(std::move(kept));
          node.is_base_group = false;
          return dropped;
        }
      }
    }
    return size_t{0};
  }
  const auto is_inner_join_node = [](const normalize::LogicalNode& n) {
    return (n.expr.operation == Op::kJoin && n.expr.join_type == 0) ||
           n.expr.operation == Op::kCrossJoin;
  };
  const bool is_inner_join_op = is_inner_join_node(node);
  bool is_top_sel_over_inner = false;
  if (!inside_inner_block && !node.branch_local &&
      node.expr.operation == Op::kSelection && node.kids.size() == 1 &&
      node.kids[0] != nullptr) {
    const normalize::LogicalNode* cur = node.kids[0].get();
    while (cur != nullptr && !cur->sample_barrier && !cur->branch_local &&
           cur->expr.operation == Op::kSelection && cur->kids.size() == 1) {
      cur = cur->kids[0].get();
    }
    is_top_sel_over_inner = cur != nullptr && !cur->sample_barrier &&
                            !cur->branch_local && is_inner_join_node(*cur);
  }
  const bool is_block_root =
      !inside_inner_block && (is_inner_join_op || is_top_sel_over_inner);
  const bool child_in_inner =
      is_inner_join_op || is_top_sel_over_inner ||
      (inside_inner_block && node.expr.operation == Op::kSelection);
  size_t folded = 0;
  for (auto& kid : node.kids) {
    ASSIGN_OR_RETURN(
        size_t, sub,
        FoldCheckConstraintContradictionsImpl(memo, &kid, tables, expr_rules,
                                              decoded, child_in_inner));
    folded += sub;
  }
  // At the root of a maximal pure inner-join block (including a top-level
  // Selection chain over an inner/cross join), propagate single-column CHECK
  // bounds and fold contradictions across inner equi-join equivalence classes
  // (inner `a.x = b.y` rejects NULL on both sides).
  if (is_block_root && !decoded.empty()) {
    struct ScanEntry {
      normalize::LogicalNode* node{nullptr};
      Schema phys_sc;
      Schema rel_sc;
      std::vector<bool> col_not_null;
      std::vector<CheckConjunctInfo> checks;
      bool has_checks{false};
      bool filter_safe{true};
    };
    std::unordered_map<Str, ScanEntry> scans;
    bool dup_rel = false;
    bool any_checks = false;
    bool all_preds_safe = true;
    std::vector<std::pair<Col, Col>> eq_pairs;
    auto collect_block = [&](auto& self, normalize::LogicalNode* cur) -> void {
      if (cur == nullptr || dup_rel || cur->expr.operation == Op::kEmpty) {
        return;
      }
      if (cur->sample_barrier) {
        all_preds_safe = false;
        return;
      }
      if (cur->branch_local) {
        if (!normalize::LogicalSubtreeSafeToDrop(memo, *cur)) {
          all_preds_safe = false;
        }
        return;
      }
      const Op op = cur->expr.operation;
      if (op == Op::kScan && cur->relations.size() == 1) {
        const Str& rel = cur->relations[0];
        const auto tit = tables.find(rel);
        if (tit == tables.end() || tit->second == nullptr) {
          all_preds_safe = false;
          return;
        }
        const Schema& psc = tit->second->GetSchema();
        Schema rsc = BuildRelSchema(psc, rel, /*qualify=*/true, nullptr);
        bool fsafe = true;
        if (cur->scan_filter) {
          for (const Expr& c : SplitConjuncts(cur->scan_filter)) {
            if (!ExprAllPureNoThrow(c, rsc)) {
              fsafe = false;
              all_preds_safe = false;
              break;
            }
          }
        }
        if (cur->expr.relational_statement != nullptr ||
            (cur->expr.predicate && *cur->expr.predicate &&
             !ExprAllPureNoThrow(*cur->expr.predicate, rsc)) ||
            (cur->expr.demand_guard && *cur->expr.demand_guard &&
             !ExprAllPureNoThrow(*cur->expr.demand_guard, rsc)) ||
            rg::any_of(cur->expr.target_list, [&](const Named& t) {
              return t.expression && !ExprAllPureNoThrow(t.expression, rsc);
            })) {
          all_preds_safe = false;
        }
        const bool hc = decoded.contains(rel) && !decoded.at(rel).empty();
        any_checks = any_checks || hc;
        auto [it, ins] = scans.emplace(rel, ScanEntry{.node = cur,
                                                      .phys_sc = psc,
                                                      .rel_sc = std::move(rsc),
                                                      .has_checks = hc,
                                                      .filter_safe = fsafe});
        if (!ins) {
          dup_rel = true;
        }
        return;
      }
      const bool cur_inner =
          (op == Op::kJoin && cur->expr.join_type == 0) || op == Op::kCrossJoin;
      if (!cur_inner && op != Op::kSelection) {
        if (!normalize::LogicalSubtreeSafeToDrop(memo, *cur)) {
          all_preds_safe = false;
        }
        return;
      }
      if (cur->expr.demand_guard && *cur->expr.demand_guard &&
          !rd::SafePlannerExpression(memo, *cur->expr.demand_guard)) {
        all_preds_safe = false;
      }
      if (cur->expr.predicate && *cur->expr.predicate) {
        for (const Expr& c : SplitConjuncts(*cur->expr.predicate)) {
          if (c && !rd::SafePlannerExpression(memo, c)) {
            all_preds_safe = false;
          }
          if (IsBin(c, BO::kEquals) && IsCol(BinOf(c).Left()) &&
              IsCol(BinOf(c).Right())) {
            eq_pairs.emplace_back(ColOf(BinOf(c).Left()),
                                  ColOf(BinOf(c).Right()));
          }
        }
      }
      for (auto& k : cur->kids) {
        self(self, k.get());
      }
    };
    collect_block(collect_block, &node);
    if (!dup_rel && any_checks && !eq_pairs.empty()) {
      for (auto& [rel, entry] : scans) {
        if (entry.has_checks) {
          RETURN_IF_FAIL(collect_rel_checks(rel, entry.phys_sc, entry.rel_sc,
                                            &entry.col_not_null,
                                            &entry.checks));
        }
      }
      std::unordered_map<Str, size_t> col_ids;
      std::vector<Col> id_cols;
      std::vector<size_t> dsu;
      auto get_col = [&](const Col& c) -> size_t {
        const Str key = AsciiToLower(c.schema) + "." + AsciiToLower(c.name);
        const auto [it, ins] = col_ids.emplace(key, dsu.size());
        if (ins) {
          dsu.push_back(it->second);
          id_cols.push_back(c);
        }
        return it->second;
      };
      auto dsu_find = [&](size_t x) {
        while (dsu[x] != x) {
          dsu[x] = dsu[dsu[x]];
          x = dsu[x];
        }
        return x;
      };
      auto resolve_member = [&](const Col& raw) -> Opt<std::pair<Col, Column>> {
        if (raw.name.empty() || raw.name == "*") {
          return nullopt;
        }
        if (!raw.schema.empty()) {
          const auto sit = scans.find(raw.schema);
          if (sit == scans.end()) {
            return nullopt;
          }
          const int off = sit->second.rel_sc.Offset(Col("", raw.name));
          if (off < 0) {
            return nullopt;
          }
          const Column& cm =
              sit->second.rel_sc.GetColumn(static_cast<size_t>(off));
          return std::pair{Col(sit->first, cm.Name().name), cm};
        }
        Opt<std::pair<Col, Column>> hit;
        for (const auto& [rel, entry] : scans) {
          const int off = entry.rel_sc.Offset(Col("", raw.name));
          if (off >= 0) {
            if (hit.has_value()) {
              return nullopt;
            }
            const Column& cm = entry.rel_sc.GetColumn(static_cast<size_t>(off));
            hit = std::pair{Col(rel, cm.Name().name), cm};
          }
        }
        return hit;
      };
      for (const auto& [lc, rc] : eq_pairs) {
        const auto lm = resolve_member(lc);
        const auto rm = resolve_member(rc);
        if (!lm || !rm || !CheckColsEquiCompatible(lm->second, rm->second)) {
          continue;
        }
        const size_t a = dsu_find(get_col(lm->first));
        const size_t b = dsu_find(get_col(rm->first));
        if (a != b) {
          dsu[b] = a;
        }
      }
      std::unordered_map<size_t, std::vector<Col>> classes;
      for (size_t i = 0; i < dsu.size(); ++i) {
        classes[dsu_find(i)].push_back(id_cols[i]);
      }
      auto touches_only_col = [](const Expr& e, const Col& c) {
        const auto cols = e->TouchedColumns();
        return !cols.empty() && rg::all_of(cols, [&](const Col& tc) {
          return IdentifierEquals(tc.name, c.name) &&
                 (tc.schema.empty() || IdentifierEquals(tc.schema, c.schema));
        });
      };
      for (const auto& [root_id, members] : classes) {
        (void)root_id;
        if (members.size() < 2) {
          continue;
        }
        const bool class_has_check = rg::any_of(members, [&](const Col& m) {
          return scans.at(m.schema).has_checks;
        });
        if (!class_has_check) {
          continue;
        }
        const Col& rep = members.front();
        const ScanEntry& rep_entry = scans.at(rep.schema);
        const int rep_off = rep_entry.rel_sc.Offset(Col("", rep.name));
        if (rep_off < 0) {
          continue;
        }
        const Column rep_col_meta =
            rep_entry.rel_sc.GetColumn(static_cast<size_t>(rep_off));
        const Schema ec_sc(rep.schema, {rep_col_meta});
        ExpressionRewriter ec_rw(expr_rules);
        ec_rw.set_schema(&ec_sc, /*trust_not_null=*/false);
        auto ec_impossible = [&](const Expr& cond) -> StatusOr<bool> {
          auto rw_or = ec_rw.TryRewrite(cond, RewriteContext::kPredicate);
          if (!rw_or.HasValue()) {
            if (rw_or.GetStatus().GetCode() == StatusCode::kInvalidArgument) {
              return false;
            }
            return rw_or.GetStatus();
          }
          const Expr rewritten = rw_or.MoveValue();
          if (IsAlwaysNonTruthy(rewritten)) {
            return true;
          }
          const Expr simp = SimplifyFilter(rewritten ? rewritten : cond, ec_sc);
          return IsAlwaysNonTruthy(simp);
        };
        std::vector<Expr> ec_conds;
        std::vector<std::pair<Str, Expr>> simple_check_bounds;
        for (const Col& m : members) {
          const ScanEntry& me = scans.at(m.schema);
          for (const CheckConjunctInfo& ci : me.checks) {
            if (!ci.null_cols_known || ci.touches_double_or_ci ||
                !touches_only_col(ci.qck, m)) {
              continue;
            }
            const bool nulls_covered =
                rg::all_of(ci.residual_null_cols, [&](const Col& nc) {
                  return IdentifierEquals(nc.name, m.name) &&
                         (nc.schema.empty() ||
                          IdentifierEquals(nc.schema, m.schema));
                });
            if (!nulls_covered) {
              continue;
            }
            Expr mapped = ReplaceSingleRelCol(ci.qck, m, rep);
            if (ec_conds.size() < kMaxJointCheckConjuncts) {
              ec_conds.push_back(mapped);
            }
            if (IsSimpleConstCmpOnCol(ci.qck, m, rep_col_meta) &&
                simple_check_bounds.size() < kMaxJointCheckConjuncts) {
              simple_check_bounds.emplace_back(m.schema, std::move(mapped));
            }
          }
          if (me.filter_safe && me.node->scan_filter) {
            for (const Expr& fc : SplitConjuncts(me.node->scan_filter)) {
              if (fc && !ExprTouchesDoubleOrCi(fc, me.rel_sc) &&
                  touches_only_col(fc, m) &&
                  ec_conds.size() < kMaxJointCheckConjuncts) {
                ec_conds.push_back(ReplaceSingleRelCol(fc, m, rep));
              }
            }
          }
        }
        if (all_preds_safe && ec_conds.size() >= 2) {
          ASSIGN_OR_RETURN(bool, dead,
                           ec_impossible(CombineConjuncts(ec_conds)));
          if (dead) {
            const bool bl = node.branch_local;
            const bool sb = node.sample_barrier;
            *node_ptr = normalize::MakeUnaryLogicalNode(
                LE{.operation = Op::kEmpty}, std::move(*node_ptr),
                "check_join_empty");
            (*node_ptr)->branch_local = bl;
            (*node_ptr)->sample_barrier = sb;
            return folded + 1;
          }
        }
        // Propagate simple single-column CHECK bounds to peer scans in the EC
        // when all block predicates/children are safe (so narrowing a scan
        // cannot hide an exception in a sibling or enclosing Selection) and the
        // bound is not already implied by the peer's CHECKs and scan_filter.
        if (!all_preds_safe) {
          continue;
        }
        for (const auto& [src_rel, rep_bound] : simple_check_bounds) {
          for (const Col& dst : members) {
            if (IdentifierEquals(dst.schema, src_rel)) {
              continue;
            }
            ScanEntry& de = scans.at(dst.schema);
            if (!de.filter_safe) {
              continue;
            }
            const Expr dst_bound = ReplaceSingleRelCol(rep_bound, rep, dst);
            ExpressionRewriter drw(expr_rules);
            drw.set_schema(&de.rel_sc, /*trust_not_null=*/false);
            std::vector<Expr> existing;
            if (de.node->scan_filter) {
              for (const Expr& fc : SplitConjuncts(de.node->scan_filter)) {
                if (fc && touches_only_col(fc, dst)) {
                  existing.push_back(fc);
                }
              }
            }
            if (existing.size() >= kMaxPropagatedPerScan) {
              continue;
            }
            for (const CheckConjunctInfo& ci : de.checks) {
              if (ci.null_cols_known && touches_only_col(ci.qck, dst) &&
                  existing.size() < kMaxJointCheckConjuncts) {
                existing.push_back(ci.qck);
              }
            }
            bool implied = false;
            if (!existing.empty()) {
              const Expr test =
                  BinaryExpressionExp(CombineConjuncts(existing), BO::kAnd,
                                      UnaryExpressionExp(dst_bound, UO::kNot));
              auto rw_or = drw.TryRewrite(test, RewriteContext::kPredicate);
              if (rw_or.HasValue()) {
                const Expr r = rw_or.MoveValue();
                implied =
                    IsAlwaysNonTruthy(r) ||
                    IsAlwaysNonTruthy(SimplifyFilter(r ? r : test, de.rel_sc));
              }
            }
            if (!implied) {
              de.node->scan_filter =
                  de.node->scan_filter
                      ? BinaryExpressionExp(de.node->scan_filter, BO::kAnd,
                                            dst_bound)
                      : dst_bound;
              de.node->is_base_group = false;
              ++folded;
            }
          }
        }
      }
    }
  }
  return folded;
}

StatusOr<size_t> FoldCheckConstraintContradictions(
    const cascades::Memo& memo,
    std::unique_ptr<normalize::LogicalNode>* node_ptr,
    const std::unordered_map<Str, std::shared_ptr<Table>>& tables,
    const ExpressionRuleSet& expr_rules,
    const std::unordered_map<Str, std::vector<CheckConstraintCheck>>& decoded) {
  return FoldCheckConstraintContradictionsImpl(memo, node_ptr, tables,
                                               expr_rules, decoded,
                                               /*inside_inner_block=*/false);
}

Status MaybeLoadFreshTlcsStats(const Table& tbl,
                               std::shared_ptr<TableStatistics>* st) {
  const uint64_t gen = tbl.LayoutGeneration();
  if ((*st)->IsMeasured() && (gen == 0 || (*st)->LayoutGeneration() == gen)) {
    return Status::kSuccess;
  }
  const Schema& tsc = tbl.GetSchema();
  const auto try_load_tlcs = [&](std::string_view encoded,
                                 uint64_t total_rows) -> StatusOr<bool> {
    if (encoded.empty() || gen == 0 || tbl.RowsRewrittenInPlace()) {
      return false;
    }
    ASSIGN_OR_RETURN(TlcsStatsBundle, decoded,
                     DecodeTlcsStatsV9(encoded, tsc.ColumnCount()));
    if (!decoded.is_measured || tbl.LayoutGeneration() != gen) {
      return false;
    }
    for (size_t i = 0; i < tsc.ColumnCount(); ++i) {
      if (tsc.GetColumn(i).IsVector() && total_rows > 0 &&
          !decoded.columns[i].VectorStats().has_value()) {
        return false;
      }
    }
    auto live = std::make_shared<TableStatistics>(tsc);
    live->Assign(static_cast<size_t>(total_rows), std::move(decoded.columns),
                 gen, decoded.is_measured, std::move(decoded.row_sample),
                 std::move(decoded.functional_deps),
                 std::move(decoded.extended_stats));
    *st = std::move(live);
    return true;
  };
  bool loaded = false;
  if (const auto lstable = tbl.GetLSTableStore();
      lstable != nullptr && lstable->is_persistent_tlcs &&
      lstable->layout_generation == gen &&
      lstable->first_pid == tbl.FirstPageId()) {
    ASSIGN_OR_RETURN(
        bool, ok,
        try_load_tlcs(lstable->serialized_column_stats, lstable->total_rows));
    loaded = ok;
  }
  if (!loaded) {
    if (const auto tlcs = tbl.GetBackingTlcsStore();
        tlcs != nullptr && tlcs->LayoutGeneration() == gen &&
        tlcs->FirstPageId() == tbl.FirstPageId()) {
      ASSIGN_OR_RETURN(
          bool, ok,
          try_load_tlcs(tlcs->SerializedColumnStats(), tlcs->TotalRows()));
      (void)ok;
    }
  }
  return Status::kSuccess;
}

// Collects all FROM aliases appearing on a null-supplying side of any outer
// join in `q`. Returns false when a join descriptor is malformed so callers
// fail closed and keep `trust_not_null = false`.
bool CollectOuterNullableRelations(const QueryData& q, StrSet* out) {
  out->clear();
  for (const auto& edge : q.outer_joins_) {
    if (edge.right_index >= q.from_.size() || edge.join_kind > 2) {
      return false;
    }
    if (edge.join_kind == 0 || edge.join_kind == 2) {
      out->insert(q.from_[edge.right_index]);
    }
    if (edge.join_kind == 1 || edge.join_kind == 2) {
      for (size_t i = 0; i < edge.right_index; ++i) {
        out->insert(q.from_[i]);
      }
    }
  }
  if (q.join_tree_ != nullptr) {
    bool ok = true;
    const auto mark_all = [&](auto& self,
                              const QueryData::JoinTreeNode& n) -> void {
      if (!n.left && !n.right) {
        if (n.from_index >= q.from_.size()) {
          ok = false;
        } else {
          out->insert(q.from_[n.from_index]);
        }
        return;
      }
      if (!n.left || !n.right) {
        ok = false;
        return;
      }
      self(self, *n.left);
      self(self, *n.right);
    };
    const auto walk = [&](auto& self,
                          const QueryData::JoinTreeNode& n) -> void {
      if (!n.left && !n.right) {
        if (n.from_index >= q.from_.size()) {
          ok = false;
        }
        return;
      }
      if (!n.left || !n.right || n.join_kind > 4) {
        ok = false;
        return;
      }
      if (n.join_kind == 0 || n.join_kind == 2) {
        mark_all(mark_all, *n.right);
      }
      if (n.join_kind == 1 || n.join_kind == 2) {
        mark_all(mark_all, *n.left);
      }
      self(self, *n.left);
      self(self, *n.right);
    };
    walk(walk, *q.join_tree_);
    if (!ok) {
      return false;
    }
  }
  return true;
}

// Returns true when a derived Plan subtree may expose unvalidated NOT NULL bits
// (e.g. a ValuesPlan or RecursiveCtePlan, including when wrapped in
// RelationRename/Selection/Projection/Sort/Limit/TopN/Window/Distinct/Agg/Join,
// or an opaque DerivedInputPlan/Apply/Unnest/MinMaxIndex).
bool DerivedPlanMayCarryUnvalidatedNotNull(const PlanBase* root) {
  if (root == nullptr) {
    return false;
  }
  std::vector<const PlanBase*> stack{root};
  std::unordered_set<const PlanBase*> seen;
  while (!stack.empty()) {
    const PlanBase* cur = stack.back();
    stack.pop_back();
    if (!seen.insert(cur).second) {
      continue;
    }
    switch (cur->NodeKind()) {
      case PlanKind::kValues:
      case PlanKind::kRecursiveCte:
      case PlanKind::kDerivedInput:
      case PlanKind::kUnnest:
      case PlanKind::kApply:
      case PlanKind::kMinMaxIndex:
      case PlanKind::kOther:
        return true;
      case PlanKind::kFullScan:
      case PlanKind::kIndexScan:
      case PlanKind::kIndexOnlyScan:
      case PlanKind::kBitmapScan:
      case PlanKind::kMultiIndexCoveringScan:
      case PlanKind::kSkipScanDistinct:
      case PlanKind::kDummyScan:
      case PlanKind::kEmpty:
      case PlanKind::kSetOperation:
        break;
      case PlanKind::kProduct:
      case PlanKind::kMergeJoin:
      case PlanKind::kSelection:
      case PlanKind::kProjection:
      case PlanKind::kRelationRename:
      case PlanKind::kLimit:
      case PlanKind::kSort:
      case PlanKind::kIncrementalSort:
      case PlanKind::kTopN:
      case PlanKind::kDistinct:
      case PlanKind::kSortDistinct:
      case PlanKind::kAggregation:
      case PlanKind::kWindow:
      case PlanKind::kBandJoin:
      case PlanKind::kFreeJoin:
      case PlanKind::kLateMaterializationJoin:
      case PlanKind::kSample:
      case PlanKind::kGroupBy:
        for (const PlanBase* c : cur->PlanChildren()) {
          if (c != nullptr) {
            stack.push_back(c);
          }
        }
        break;
    }
  }
  return false;
}

Schema BuildOptimizerInputSchema(const QueryData& cur, const Tables& tables,
                                 bool* trust_not_null_out) {
  StrSet outer_nullable;
  const bool trust_nn = CollectOuterNullableRelations(cur, &outer_nullable);
  Schema base_sc, lifted_sc;
  for (const Str& rel : cur.from_) {
    const bool is_nullable = outer_nullable.contains(rel);
    const Schema* ls = nullptr;
    Plan der;
    if (LookupNonTableSchema(cur, rel, &ls, &der)) {
      if (der != nullptr) {
        const bool strip =
            is_nullable || DerivedPlanMayCarryUnvalidatedNotNull(der.get());
        lifted_sc = lifted_sc +
                    (strip ? plan_detail::MakeNullableSchema(der->GetSchema())
                           : der->GetSchema());
      } else if (ls != nullptr) {
        // Recursive CTE terms may introduce NULLs beyond the anchor schema.
        lifted_sc = lifted_sc + plan_detail::MakeNullableSchema(
                                    BuildRelSchema(*ls, rel, false, &cur));
      }
      continue;
    }
    if (const auto it = tables.find(rel); it != tables.end()) {
      Schema rsc = BuildRelSchema(it->second->GetSchema(), rel, true, &cur);
      if (is_nullable) {
        rsc = plan_detail::MakeNullableSchema(rsc);
      }
      base_sc = base_sc + rsc;
    }
  }
  *trust_not_null_out = trust_nn;
  return base_sc + lifted_sc;
}
void PopulateTableCatalogMetadata(
    const Tables& tables, std::unordered_map<Str, Schema>* schemas,
    std::unordered_map<Str, std::vector<std::vector<Str>>>* unique_keys,
    std::unordered_map<Str, std::vector<TableForeignKey>>* foreign_keys) {
  for (const auto& [rel, tbl] : tables) {
    if (tbl == nullptr) {
      continue;
    }
    const Schema& tsc = tbl->GetSchema();
    schemas->emplace(rel, tsc);
    if (!tbl->EnforcedForeignKeys().empty()) {
      foreign_keys->emplace(rel, tbl->EnforcedForeignKeys());
    }
    std::vector<std::vector<Str>> ukeys;
    for (size_t ii = 0; ii < tbl->IndexCount(); ++ii) {
      const Index& idx = tbl->GetIndex(ii);
      if (!idx.IsUnique()) {
        continue;
      }
      std::vector<Str> cols;
      bool all_valid = !idx.sc_.key_.empty();
      for (slot_t s : idx.sc_.key_) {
        if (s >= tsc.ColumnCount()) {
          all_valid = false;
          break;
        }
        cols.push_back(tsc.GetColumn(s).Name().name);
      }
      if (all_valid && !cols.empty()) {
        ukeys.push_back(std::move(cols));
      }
    }
    if (!ukeys.empty()) {
      unique_keys->emplace(rel, std::move(ukeys));
    }
  }
}

void RegisterTreeSyntheticColumns(  // NOLINT(misc-no-recursion)
    const normalize::LogicalNode* node,
    const std::unordered_map<Str, Schema>& schemas,
    plan_ir::ColumnRegistry* col_reg, StrSet* seen_synth) {
  if (node == nullptr) {
    return;
  }
  for (const auto& kid : node->kids) {
    RegisterTreeSyntheticColumns(kid.get(), schemas, col_reg, seen_synth);
  }
  if (node->expr.operation == Op::kProjection ||
      node->expr.operation == Op::kAggregation ||
      node->expr.operation == Op::kWindow) {
    for (const Named& t : node->expr.target_list) {
      if (t.name.empty()) {
        continue;
      }
      const Str low = AsciiToLower(t.name);
      if (seen_synth->contains(low) ||
          col_reg->FindColumn("", t.name).has_value()) {
        continue;
      }
      const bool matches_base_col = rg::any_of(schemas, [&](const auto& kv) {
        return kv.second.Offset(Col("", t.name)) >= 0;
      });
      if (!matches_base_col) {
        seen_synth->insert(low);
        (void)col_reg->RegisterSynthetic(t.name);
      }
    }
  }
}

void SyncMemoColumnRegistry(cascades::Memo& memo,
                            const std::unordered_map<Str, Schema>& schemas,
                            const std::unordered_map<Str, Str>& rel_to_phys,
                            const normalize::LogicalNode* root,
                            StrSet* seen_synth) {
  plan_ir::ColumnRegistry& col_reg = memo.MutableColumns();
  Strs rels;
  rels.reserve(schemas.size());
  for (const auto& [rel, _] : schemas) {
    rels.push_back(rel);
  }
  rg::sort(rels);
  for (const Str& rel : rels) {
    const Schema& sc = schemas.at(rel);
    plan_ir::TableOccId occ = plan_ir::TableOccId::Invalid();
    if (const auto existing = col_reg.FindTableByAlias(rel);
        existing.has_value()) {
      occ = *existing;
    } else {
      const auto pit = rel_to_phys.find(rel);
      const Str phys = (pit != rel_to_phys.end() && !pit->second.empty())
                           ? pit->second
                           : (!sc.Name().empty() ? Str(sc.Name()) : rel);
      occ = col_reg.RegisterTable(phys, rel);
    }
    for (size_t ci = 0; ci < sc.ColumnCount(); ++ci) {
      const Column& col = sc.GetColumn(ci);
      if (!col.Name().name.empty()) {
        (void)col_reg.RegisterColumn(occ, col.Name().name, rel,
                                     plan_ir::ColumnMeta::FromColumn(col));
      }
    }
  }
  RegisterTreeSyntheticColumns(root, schemas, &col_reg, seen_synth);
}

void BackfillLeafOutputSchemas(  // NOLINT(misc-no-recursion)
    normalize::LogicalNode* node,
    const std::unordered_map<Str, Schema>& schemas) {
  if (node == nullptr) {
    return;
  }
  if ((node->expr.operation == Op::kValues ||
       node->expr.operation == Op::kRecursiveCte) &&
      node->relations.size() == 1 &&
      node->expr.output_schema.ColumnCount() == 0) {
    if (const auto sit = schemas.find(node->relations[0]);
        sit != schemas.end() && sit->second.ColumnCount() > 0) {
      node->expr.output_schema = sit->second;
    }
  }
  for (auto& kid : node->kids) {
    BackfillLeafOutputSchemas(kid.get(), schemas);
  }
}

void HydrateLogicalTreeLeaves(  // NOLINT(misc-no-recursion)
    normalize::LogicalNode& node, const LogicalQuery& query,
    const StrSet& base_rel_set, bool inside_sample, bool* has_samples,
    size_t* blocking_ops, Strs* seen_rels, StrSet* seen_rel_set,
    std::unordered_map<Str, Schema>* inferred_schemas) {
  const Op op = node.expr.operation;
  if (op == Op::kJoin || op == Op::kCrossJoin || op == Op::kOuterJoin ||
      op == Op::kSemiJoin || op == Op::kAntiJoin || op == Op::kApply ||
      op == Op::kAggregation || op == Op::kWindow || op == Op::kSort ||
      op == Op::kTopN || op == Op::kDistinct || op == Op::kUnion ||
      op == Op::kIntersect || op == Op::kIntersectAll || op == Op::kExcept ||
      op == Op::kExceptAll || op == Op::kCteProducer) {
    ++(*blocking_ops);
  }
  if (node.sample_barrier || op == Op::kSample) {
    *has_samples = true;
  }
  for (const Str& rel : node.relations) {
    if (seen_rel_set->insert(rel).second) {
      seen_rels->push_back(rel);
    }
  }
  if (op == Op::kSample && node.relations.size() == 1) {
    if (const auto sit = query.samples.find(node.relations[0]);
        sit != query.samples.end() && node.expr.sample_size == nullptr) {
      node.expr.sample_method = sit->second.method;
      node.expr.sample_unit = sit->second.unit;
      node.expr.sample_size = sit->second.size;
      node.expr.sample_seed = sit->second.repeatable_seed;
      node.expr.sample_with_weight = sit->second.with_weight;
      node.expr.sample_weight_alias = sit->second.weight_alias;
      if (node.expr.partition_by.empty()) {
        node.expr.partition_by = sit->second.partition_by;
      }
    }
    node.sample_barrier = true;
  } else if (op == Op::kScan && node.relations.size() == 1) {
    const Str& rel = node.relations[0];
    if (node.expr.table.empty()) {
      node.expr.table = rel;
    }
    if (inside_sample) {
      node.is_base_group = false;
    } else if (base_rel_set.contains(rel) && !node.branch_local &&
               !node.sample_barrier && !node.expr.predicate &&
               !node.expr.demand_guard && node.expr.target_list.empty() &&
               !query.samples.contains(rel)) {
      node.is_base_group = true;
    }
  } else if (op == Op::kDerivedPlan && node.relations.size() == 1) {
    const Str& rel = node.relations[0];
    if (node.expr.derived_plan == nullptr) {
      if (const auto dit = query.derived_plans.find(rel);
          dit != query.derived_plans.end()) {
        node.expr.derived_plan = dit->second;
      }
    }
    if (node.expr.derived_plan != nullptr &&
        node.expr.output_schema.ColumnCount() == 0) {
      node.expr.output_schema = node.expr.derived_plan->GetSchema();
    }
    if (node.expr.output_schema.ColumnCount() > 0) {
      inferred_schemas->try_emplace(rel, node.expr.output_schema);
    }
  } else if (op == Op::kVectorSearch && node.relations.size() == 1) {
    if (node.expr.output_schema.ColumnCount() > 0) {
      inferred_schemas->insert_or_assign(node.relations[0],
                                         node.expr.output_schema);
    }
  } else if (op == Op::kRecursiveCte && node.relations.size() == 1) {
    const Str& rel = node.relations[0];
    if (node.expr.cte_name.empty()) {
      node.expr.cte_name = rel;
    }
    if (const auto rit = query.recursive_ctes.find(rel);
        rit != query.recursive_ctes.end()) {
      if (node.expr.relational_statement == nullptr) {
        node.expr.relational_statement = rit->second.body;
      }
      if (node.expr.output_schema.ColumnCount() == 0) {
        node.expr.output_schema = rit->second.output_schema;
      }
      if (!node.expr.depth_spec.has_value()) {
        node.expr.depth_spec = rit->second.depth_spec;
      }
    }
    if (node.expr.output_schema.ColumnCount() > 0) {
      inferred_schemas->try_emplace(rel, node.expr.output_schema);
    }
  } else if (op == Op::kValues && node.relations.size() == 1 &&
             node.expr.output_schema.ColumnCount() > 0) {
    inferred_schemas->try_emplace(node.relations[0], node.expr.output_schema);
  } else if (op == Op::kCteConsumer && node.relations.size() == 1) {
    if (node.expr.table.empty()) {
      node.expr.table = node.relations[0];
    }
    if (node.expr.output_schema.ColumnCount() > 0) {
      inferred_schemas->try_emplace(node.relations[0], node.expr.output_schema);
    }
  }
  const bool child_in_sample = inside_sample || op == Op::kSample;
  for (auto& kid : node.kids) {
    if (kid != nullptr) {
      HydrateLogicalTreeLeaves(*kid, query, base_rel_set, child_in_sample,
                               has_samples, blocking_ops, seen_rels,
                               seen_rel_set, inferred_schemas);
    }
  }
}

struct LogicalPureInnerBlock {
  Strs rels;
  std::vector<cascades::ConjunctInfo> conjs;
  bool canonical_memo_inner{false};
};

// Identifies maximal pure inner-join subtrees over single-use base scans so
// each block gets untagged Memo inner-join enumeration and a scoped DPhyp CE
// callback even when unrelated outer/semi/anti/CTE/SetOp boundaries exist
// elsewhere in the query.
void CollectLogicalTreePureInnerBlocks(
    const normalize::LogicalNode& root, const cascades::Memo& memo,
    const Tables& tables, const StrSet& base_rel_set,
    const StrSet& sampled_rels, bool allow_strengthen_base_scans,
    std::vector<LogicalPureInnerBlock>* out) {
  std::unordered_map<Str, size_t> leaf_counts;
  auto count_leaves = [&](auto& self, const normalize::LogicalNode& n) -> void {
    const Op op = n.expr.operation;
    if ((op == Op::kScan || op == Op::kValues || op == Op::kDummyScan ||
         op == Op::kRecursiveCte || op == Op::kDerivedPlan ||
         op == Op::kVectorSearch ||
         (op == Op::kCteConsumer && n.kids.empty())) &&
        n.relations.size() == 1) {
      ++leaf_counts[n.relations[0]];
    }
    for (const auto& kid : n.kids) {
      if (kid != nullptr) {
        self(self, *kid);
      }
    }
  };
  count_leaves(count_leaves, root);

  const StrSet empty_opaque;
  const auto& schemas = memo.GetTableSchemas();
  const auto pred_is_pure_non_throwing = [&](const Expr& e,
                                             const Strs& scope) -> bool {
    if (!e) {
      return true;
    }
    const EffectSummary eff =
        SummarizeEffects(e, [&](const Col& col) -> const Column* {
          if (col.name == "*") {
            return nullptr;
          }
          if (!col.schema.empty()) {
            const auto sit = schemas.find(col.schema);
            if (sit == schemas.end()) {
              return nullptr;
            }
            const int off = sit->second.Offset(Col("", col.name));
            return off >= 0 ? &sit->second.GetColumn(static_cast<size_t>(off))
                            : nullptr;
          }
          const Column* hit = nullptr;
          for (const Str& r : scope) {
            const auto sit = schemas.find(r);
            if (sit == schemas.end()) {
              return nullptr;
            }
            const int off = sit->second.Offset(Col("", col.name));
            if (off >= 0) {
              if (hit != nullptr) {
                return nullptr;
              }
              hit = &sit->second.GetColumn(static_cast<size_t>(off));
            }
          }
          return hit;
        });
    if (!eff.IsPure()) {
      return false;
    }
    return !eff.may_throw;
  };

  struct WalkRes {
    bool is_pure_inner{false};
    bool canonical_memo_inner{false};
    Strs rels;
    std::vector<cascades::ConjunctInfo> conjs;
  };
  auto emit_if_block = [&](WalkRes& r) {
    if (r.is_pure_inner && r.rels.size() >= 2) {
      rg::sort(r.rels);
      out->push_back(LogicalPureInnerBlock{
          .rels = std::move(r.rels),
          .conjs = std::move(r.conjs),
          .canonical_memo_inner = r.canonical_memo_inner,
      });
    }
  };

  auto walk = [&](auto& self, const normalize::LogicalNode& node) -> WalkRes {
    const Op op = node.expr.operation;
    if (op == Op::kScan && node.relations.size() == 1) {
      const Str& rel = node.relations[0];
      const auto cit = leaf_counts.find(rel);
      const bool single_use = cit != leaf_counts.end() && cit->second == 1;
      if (!single_use || !base_rel_set.contains(rel) ||
          sampled_rels.contains(rel) || node.branch_local ||
          node.sample_barrier) {
        return {};
      }
      WalkRes res;
      res.is_pure_inner = true;
      res.rels = {rel};
      bool all_scan_conjs_collected = true;
      if (node.scan_filter) {
        for (const Expr& c : SplitConjuncts(node.scan_filter)) {
          if (!c || (IsConst(c) && ValOf(c).Truthy()) ||
              ExpressionContainsQuery(c)) {
            all_scan_conjs_collected = false;
            continue;
          }
          StrSet crels;
          if (!ConjunctRels(c, tables, empty_opaque, &crels) ||
              crels.size() != 1 || !crels.contains(rel)) {
            all_scan_conjs_collected = false;
            continue;
          }
          res.conjs.push_back({c, {rel}});
        }
      }
      const bool reusable_scan =
          node.is_base_group && !node.expr.predicate &&
          !node.expr.demand_guard && node.expr.target_list.empty() &&
          (!node.scan_filter || allow_strengthen_base_scans);
      res.canonical_memo_inner = reusable_scan && all_scan_conjs_collected;
      return res;
    }

    if (((op == Op::kJoin && node.expr.join_type == 0) ||
         op == Op::kCrossJoin) &&
        node.kids.size() == 2 && node.kids[0] != nullptr &&
        node.kids[1] != nullptr) {
      WalkRes lhs = self(self, *node.kids[0]);
      WalkRes rhs = self(self, *node.kids[1]);
      if (node.branch_local || node.sample_barrier || node.scan_filter ||
          !lhs.is_pure_inner || !rhs.is_pure_inner) {
        emit_if_block(lhs);
        emit_if_block(rhs);
        return {};
      }
      StrSet lhs_set(lhs.rels.begin(), lhs.rels.end());
      StrSet rhs_set(rhs.rels.begin(), rhs.rels.end());
      Strs merged_rels = lhs.rels;
      merged_rels.insert(merged_rels.end(), rhs.rels.begin(), rhs.rels.end());
      rg::sort(merged_rels);
      StrSet merged_set(merged_rels.begin(), merged_rels.end());

      bool canonical_edge = lhs.canonical_memo_inner &&
                            rhs.canonical_memo_inner &&
                            node.expr.target_list.empty() &&
                            node.expr.output_schema.ColumnCount() == 0;
      std::vector<cascades::ConjunctInfo> merged_conjs = std::move(lhs.conjs);
      merged_conjs.insert(merged_conjs.end(),
                          std::make_move_iterator(rhs.conjs.begin()),
                          std::make_move_iterator(rhs.conjs.end()));
      if (op == Op::kJoin && node.expr.predicate && *node.expr.predicate) {
        for (const Expr& c : SplitConjuncts(*node.expr.predicate)) {
          if (!c || (IsConst(c) && ValOf(c).Truthy()) ||
              ExpressionContainsQuery(c)) {
            canonical_edge = false;
            continue;
          }
          StrSet crels;
          if (!ConjunctRels(c, tables, empty_opaque, &crels) || crels.empty() ||
              !rg::all_of(crels, [&](const Str& r) {
                return merged_set.contains(r);
              })) {
            canonical_edge = false;
            continue;
          }
          const bool crosses_sides =
              rg::any_of(crels,
                         [&](const Str& r) { return lhs_set.contains(r); }) &&
              rg::any_of(crels,
                         [&](const Str& r) { return rhs_set.contains(r); });
          if (crels.size() < 2 || !crosses_sides ||
              !pred_is_pure_non_throwing(c, merged_rels)) {
            canonical_edge = false;
          }
          Strs rel_vec(crels.begin(), crels.end());
          rg::sort(rel_vec);
          merged_conjs.push_back({c, std::move(rel_vec)});
        }
      }
      return WalkRes{
          .is_pure_inner = true,
          .canonical_memo_inner = canonical_edge,
          .rels = std::move(merged_rels),
          .conjs = std::move(merged_conjs),
      };
    }

    for (const auto& kid : node.kids) {
      if (kid != nullptr) {
        WalkRes kr = self(self, *kid);
        emit_if_block(kr);
      }
    }
    return {};
  };

  WalkRes top = walk(walk, root);
  emit_if_block(top);
}

void InstallDphypJoinCardinalityCallback(
    cascades::Memo& memo, const normalize::LogicalNode& root,
    const Strs& base_rels, const StrSet& base_rel_set,
    const StrSet& sampled_rels,
    const std::vector<LogicalPureInnerBlock>& pure_inner_blocks,
    const cascades::RuleContext& rctx, bool has_samples) {
  std::vector<NonInnerCeJoin> non_inner_ce_joins;
  std::vector<cascades::ConjunctInfo> mixed_inner_conjs;
  bool has_uncovered_inner = false;
  if (base_rels.size() >= 2) {
    std::unordered_map<Str, size_t> leaf_counts;
    auto count_leaves = [&](auto& self,
                            const normalize::LogicalNode& n) -> void {
      const Op op = n.expr.operation;
      if ((op == Op::kScan || op == Op::kValues || op == Op::kDummyScan ||
           op == Op::kRecursiveCte || op == Op::kDerivedPlan ||
           op == Op::kVectorSearch ||
           (op == Op::kCteConsumer && n.kids.empty())) &&
          n.relations.size() == 1) {
        ++leaf_counts[n.relations[0]];
      }
      for (const auto& kid : n.kids) {
        if (kid != nullptr) {
          self(self, *kid);
        }
      }
    };
    count_leaves(count_leaves, root);

    std::vector<StrSet> pure_sets;
    pure_sets.reserve(pure_inner_blocks.size());
    for (const LogicalPureInnerBlock& blk : pure_inner_blocks) {
      pure_sets.emplace_back(blk.rels.begin(), blk.rels.end());
    }
    const auto covered_by_pure = [&](const StrSet& rs) {
      return rg::any_of(pure_sets, [&](const StrSet& ps) {
        return rg::all_of(rs, [&](const Str& r) { return ps.contains(r); });
      });
    };
    const StrSet empty_opaque;
    StrSet seen_inner_conjs;

    auto collect_edges = [&](auto& self, const normalize::LogicalNode& n,
                             bool in_apply, bool in_branch_local) -> void {
      if (n.sample_barrier) {
        return;
      }
      const bool bl = in_branch_local || n.branch_local;
      const Op op = n.expr.operation;
      if (n.kids.size() == 2 && n.kids[0] && n.kids[1] && n.expr.predicate &&
          *n.expr.predicate) {
        Opt<JoinKind> jk;
        if (op == Op::kOuterJoin && n.expr.join_type == 0) {
          jk = JoinKind::kLeftOuter;
        } else if (op == Op::kOuterJoin && n.expr.join_type == 1) {
          jk = JoinKind::kRightOuter;
        } else if (op == Op::kSemiJoin) {
          jk = JoinKind::kSemi;
        } else if (op == Op::kAntiJoin) {
          jk = JoinKind::kAnti;
        } else if (op == Op::kApply && !in_apply &&
                   !(n.expr.demand_guard && *n.expr.demand_guard) &&
                   !ExpressionContainsQuery(*n.expr.predicate)) {
          const auto ajk = static_cast<JoinKind>(n.expr.join_type);
          if (rd::OneOf(ajk, JoinKind::kLeftOuter, JoinKind::kRightOuter,
                        JoinKind::kSemi, JoinKind::kAnti)) {
            jk = ajk;
          }
        }
        if (jk.has_value()) {
          Strs lr;
          Strs rr;
          for (const Str& r : n.kids[0]->relations) {
            if (base_rel_set.contains(r)) {
              lr.push_back(r);
            }
          }
          for (const Str& r : n.kids[1]->relations) {
            if (base_rel_set.contains(r)) {
              rr.push_back(r);
            }
          }
          const bool closed_in_base =
              lr.size() == n.kids[0]->relations.size() &&
              rr.size() == n.kids[1]->relations.size();
          if (!lr.empty() && !rr.empty() &&
              (op != Op::kApply || closed_in_base)) {
            non_inner_ce_joins.push_back(NonInnerCeJoin{
                .kind = *jk,
                .lhs_rels = std::move(lr),
                .rhs_rels = std::move(rr),
                .conjs = SplitConjuncts(*n.expr.predicate),
            });
          }
        } else if (op == Op::kJoin && n.expr.join_type == 0 && !bl &&
                   !in_apply) {
          const StrSet lset(n.kids[0]->relations.begin(),
                            n.kids[0]->relations.end());
          const StrSet rset(n.kids[1]->relations.begin(),
                            n.kids[1]->relations.end());
          for (const Expr& part : SplitConjuncts(*n.expr.predicate)) {
            if (!part || (IsConst(part) && ValOf(part).Truthy()) ||
                ExpressionContainsQuery(part)) {
              continue;
            }
            StrSet crels;
            if (!ConjunctRels(part, rctx.tables, empty_opaque, &crels) ||
                crels.size() < 2) {
              continue;
            }
            const bool valid_single = rg::all_of(crels, [&](const Str& r) {
              const auto cit = leaf_counts.find(r);
              return base_rel_set.contains(r) && !sampled_rels.contains(r) &&
                     cit != leaf_counts.end() && cit->second == 1 &&
                     memo.ContainsRelation({r});
            });
            const bool crosses =
                rg::any_of(crels,
                           [&](const Str& r) { return lset.contains(r); }) &&
                rg::any_of(crels,
                           [&](const Str& r) { return rset.contains(r); });
            if (!valid_single || !crosses) {
              continue;
            }
            if (!covered_by_pure(crels)) {
              has_uncovered_inner = true;
            }
            if (seen_inner_conjs.insert(rd::ExpressionIdentity(part)).second) {
              Strs rvec(crels.begin(), crels.end());
              rg::sort(rvec);
              mixed_inner_conjs.push_back({part, std::move(rvec)});
            }
          }
        }
      }
      for (size_t i = 0; i < n.kids.size(); ++i) {
        if (n.kids[i] != nullptr) {
          const bool kid_apply = in_apply || (op == Op::kApply && i == 1);
          self(self, *n.kids[i], kid_apply, bl);
        }
      }
    };
    collect_edges(collect_edges, root, /*in_apply=*/false,
                  /*in_branch_local=*/false);
  }
  const bool need_mixed = !non_inner_ce_joins.empty() || has_uncovered_inner;
  if (pure_inner_blocks.empty() && !need_mixed) {
    return;
  }
  bool use_shared_ce_cache = true;
  bool shared_ce_preprimed = false;
  if (pure_inner_blocks.size() >= 2 && !has_samples &&
      !static_cast<bool>(rctx.cardinality_oracle) && rctx.ce_cache != nullptr) {
    Strs union_rels;
    StrSet union_seen;
    Exprs union_conjs;
    bool disjoint_blocks = true;
    for (const LogicalPureInnerBlock& blk : pure_inner_blocks) {
      for (const Str& r : blk.rels) {
        if (!union_seen.insert(r).second) {
          disjoint_blocks = false;
          break;
        }
        union_rels.push_back(r);
      }
      if (!disjoint_blocks) {
        break;
      }
      for (const auto& ci : blk.conjs) {
        if (ci.conjunct) {
          union_conjs.push_back(ci.conjunct);
        }
      }
    }
    if (disjoint_blocks && union_rels.size() >= 2 &&
        union_rels.size() <= stats::kMaxLpQueryRels) {
      const bool want_lp = !platform::EnvTruthy("TINYLAMB_DISABLE_LPBOUND");
      shared_ce_preprimed = PrimeJoinCeCache(*rctx.ce_cache, memo, union_rels,
                                             union_conjs, rctx, want_lp);
      use_shared_ce_cache = shared_ce_preprimed;
    } else {
      use_shared_ce_cache = false;
    }
  }
  struct ScopedBlockCb {
    plan_ir::RelBitSet bits;
    join_order::JoinCardinalityFn fn;
  };
  auto scoped_cbs = std::make_shared<std::vector<ScopedBlockCb>>();
  scoped_cbs->reserve(pure_inner_blocks.size());
  for (const LogicalPureInnerBlock& blk : pure_inner_blocks) {
    if (auto cb = BuildDphypCardinalityCallback(
            memo, blk.rels, blk.conjs, rctx, has_samples, use_shared_ce_cache,
            shared_ce_preprimed)) {
      scoped_cbs->push_back(ScopedBlockCb{
          .bits = memo.RelBits(blk.rels),
          .fn = std::move(cb),
      });
    }
  }
  join_order::JoinCardinalityFn mixed_cb;
  if (need_mixed) {
    const std::vector<cascades::ConjunctInfo> empty_inner;
    mixed_cb = BuildDphypCardinalityCallback(
        memo, base_rels, has_uncovered_inner ? mixed_inner_conjs : empty_inner,
        rctx, has_samples, /*allow_shared_ce_cache=*/false,
        /*shared_ce_preprimed=*/false, &non_inner_ce_joins,
        /*is_pure_inner=*/false);
  }
  if (!scoped_cbs->empty() || mixed_cb) {
    memo.SetJoinCardinalityCallback(
        [scoped_cbs = std::move(scoped_cbs), mixed_cb = std::move(mixed_cb)](
            const join_order::JoinCardinalityInput& in) -> double {
          const plan_ir::RelBitSet all = in.lhs_rels.Union(in.rhs_rels);
          if (in.kind == JoinKind::kInner) {
            for (const ScopedBlockCb& blk : *scoped_cbs) {
              if (all.IsSubsetOf(blk.bits)) {
                return blk.fn(in);
              }
            }
            if (mixed_cb) {
              return mixed_cb(in);
            }
          } else if (mixed_cb && rd::OneOf(in.kind, JoinKind::kLeftOuter,
                                           JoinKind::kRightOuter,
                                           JoinKind::kSemi, JoinKind::kAnti)) {
            return mixed_cb(in);
          }
          const double sel =
              join_order::detail::SanitizeSelectivity(in.combined_selectivity);
          const double log_l = join_order::detail::SafeLog(in.lhs_rows);
          const double log_r = join_order::detail::SafeLog(in.rhs_rows);
          return std::max(1.0, join_order::detail::SafeExp(
                                   join_order::detail::EstimateJoinLogRows(
                                       log_l, log_r, std::log(sel), in.kind)));
        });
  }
}

void BuildLogicalScanProjections(const normalize::LogicalNode& root,
                                 const cascades::PhysicalProperties& req,
                                 const Tables& tables,
                                 std::unordered_map<Str, Nameds>* out,
                                 bool zero_width_untouched = false) {
  if (tables.empty() || req.require_row_position) {
    return;
  }
  // Only narrow scan projections when the root explicitly projects/aggregates
  // outputs (including set-ops whose branches each explicitly project or
  // aggregate); bare scans/selections/joins implicitly emit full schemas.
  auto is_set_op = [](Op op) {
    return op == Op::kUnion || op == Op::kUnionAll || op == Op::kIntersect ||
           op == Op::kIntersectAll || op == Op::kExcept || op == Op::kExceptAll;
  };
  auto unwrap_to_proj_or_agg =
      [](const normalize::LogicalNode* n) -> const normalize::LogicalNode* {
    while (n != nullptr) {
      if (n->expr.operation == Op::kCteAnchor && n->kids.size() == 2) {
        n = n->kids[1].get();
        continue;
      }
      if (n->kids.size() == 1 &&
          (n->expr.operation == Op::kSort || n->expr.operation == Op::kTopN ||
           n->expr.operation == Op::kLimit ||
           n->expr.operation == Op::kSelection ||
           (n->expr.operation == Op::kDistinct &&
            n->expr.target_list.empty()))) {
        n = n->kids[0].get();
        continue;
      }
      break;
    }
    return (n != nullptr && ((n->expr.operation == Op::kProjection &&
                              !n->expr.target_list.empty()) ||
                             n->expr.operation == Op::kAggregation))
               ? n
               : nullptr;
  };
  auto unwrap_to_projected_set_op =
      [&](auto& self,
          const normalize::LogicalNode* n) -> const normalize::LogicalNode* {
    while (n != nullptr) {
      if (n->expr.operation == Op::kCteAnchor && n->kids.size() == 2) {
        n = n->kids[1].get();
        continue;
      }
      if (n->kids.size() == 1 &&
          (n->expr.operation == Op::kSort || n->expr.operation == Op::kTopN ||
           n->expr.operation == Op::kLimit ||
           n->expr.operation == Op::kSelection ||
           (n->expr.operation == Op::kDistinct &&
            n->expr.target_list.empty()))) {
        n = n->kids[0].get();
        continue;
      }
      break;
    }
    if (n == nullptr || n->sample_barrier || !is_set_op(n->expr.operation) ||
        n->kids.empty()) {
      return nullptr;
    }
    for (const auto& kid : n->kids) {
      if (kid == nullptr) {
        return nullptr;
      }
      if (unwrap_to_proj_or_agg(kid.get()) == nullptr &&
          self(self, kid.get()) == nullptr) {
        return nullptr;
      }
    }
    return n;
  };
  const normalize::LogicalNode* core = unwrap_to_proj_or_agg(&root);
  if (core == nullptr) {
    core = unwrap_to_projected_set_op(unwrap_to_projected_set_op, &root);
  }
  if (core == nullptr) {
    return;
  }
  std::unordered_set<Col> touched;
  bool abort_narrow = false;
  StrSet unnarrowable_rels;
  std::unordered_set<plan_ir::CteId> unnarrowable_ctes;
  std::unordered_map<plan_ir::CteId, StrSet> cte_consumer_aliases;
  std::unordered_map<plan_ir::CteId, std::vector<plan_ir::CteId>> cte_feeds_cte;
  std::unordered_map<Str, std::vector<plan_ir::CteId>> rel_passthrough_ctes;
  std::unordered_map<Str, StrSet> rel_extra_aliases;
  const auto touch_col = [&](const Col& c) {
    if (c.name == "*") {
      abort_narrow = true;
      return;
    }
    touched.insert(c);
    if (const size_t dot = c.name.find('.'); dot != Str::npos) {
      touched.insert(Col(c.schema, c.name.substr(0, dot)));
    }
    if (const size_t dot = c.schema.find('.'); dot != Str::npos) {
      // Dotted proto/struct path (e.g. `t.a.b.field` -> `(t, a)` and
      // unqualified `a.b.field` -> `("", a)`).
      const Str head = c.schema.substr(0, dot);
      const Str rest = c.schema.substr(dot + 1);
      const size_t dot2 = rest.find('.');
      touched.insert(
          Col(head, dot2 == Str::npos ? rest : rest.substr(0, dot2)));
      touched.insert(Col("", head));
    } else if (!c.schema.empty() && !tables.contains(c.schema)) {
      // Unqualified `struct_col.field` stores the column name in `schema`.
      touched.insert(Col("", c.schema));
    }
  };
  auto touch_expr = [&](auto&& self, const Expr& e) -> void {
    if (!e || abort_narrow) {
      return;
    }
    const TT tt = e->Type();
    if (tt == TT::kQueryExp) {
      abort_narrow = true;
      return;
    }
    if (tt == TT::kColumnValue) {
      touch_col(ColOf(e));
      return;
    }
    if (tt == TT::kAggregateExp) {
      const auto& a = e->AsAggregateExpression();
      const bool count_star = a.GetType() == AT::kCount && !a.Distinct() &&
                              a.Child() != nullptr && IsCol(a.Child()) &&
                              ColOf(a.Child()).name == "*";
      if (!count_star) {
        self(self, a.Child());
      }
      self(self, a.SecondaryArg());
      self(self, a.WhereFilter());
      for (const Expr& t : a.TrailingArgs()) {
        self(self, t);
      }
      for (const Expr& g : a.InnerGroupBy()) {
        self(self, g);
      }
      for (const auto& o : a.InnerOrderBy()) {
        self(self, o.expression);
      }
      return;
    }
    for (const Expr& k : ExpressionChildren(e)) {
      self(self, k);
      if (abort_narrow) {
        return;
      }
    }
  };
  const auto touch = [&](const Expr& e) { touch_expr(touch_expr, e); };
  const auto touch_node_exprs = [&](const normalize::LogicalNode& n) {
    touch(n.scan_filter);
    if (n.expr.predicate) {
      touch(*n.expr.predicate);
    }
    if (n.expr.demand_guard) {
      touch(*n.expr.demand_guard);
    }
    for (const Named& t : n.expr.target_list) {
      touch(t.expression);
    }
    for (const Expr& e : n.expr.grouping_sets) {
      touch(e);
    }
    for (const Expr& e : n.expr.partition_by) {
      touch(e);
    }
  };
  const auto collect_consumer_aliases = [&](const normalize::LogicalNode& n,
                                            StrSet* dst) {
    if (!n.expr.table.empty()) {
      dst->insert(n.expr.table);
    }
    if (n.relations.size() == 1 && !n.relations[0].empty()) {
      dst->insert(n.relations[0]);
    }
    if (!n.expr.cte_name.empty()) {
      dst->insert(n.expr.cte_name);
    }
  };
  auto mark_unnarrowable_subtree =
      [&](auto& self, const normalize::LogicalNode& n) -> void {
    if (abort_narrow) {
      return;
    }
    const Op op = n.expr.operation;
    if (op == Op::kApply) {
      abort_narrow = true;
      return;
    }
    touch_node_exprs(n);
    if (abort_narrow) {
      return;
    }
    if (op == Op::kScan) {
      if (!n.expr.table.empty()) {
        unnarrowable_rels.insert(n.expr.table);
      }
      for (const Str& r : n.relations) {
        if (!r.empty()) {
          unnarrowable_rels.insert(r);
        }
      }
    } else if (op == Op::kCteConsumer && n.kids.empty() &&
               n.expr.cte_id != plan_ir::kInvalidCteId) {
      unnarrowable_ctes.insert(n.expr.cte_id);
    }
    for (const auto& kid : n.kids) {
      if (kid != nullptr) {
        self(self, *kid);
      }
    }
  };
  auto walk = [&](auto& self, const normalize::LogicalNode& n,
                  const normalize::LogicalNode* scope_core, bool below_core,
                  bool in_cte_body, bool is_cte_prod_root,
                  plan_ir::CteId pt_cid, const StrSet& pt_aliases) -> void {
    if (abort_narrow) {
      return;
    }
    const Op op = n.expr.operation;
    if (op == Op::kApply) {
      abort_narrow = true;
      return;
    }
    if (is_set_op(op) && !n.sample_barrier &&
        unwrap_to_projected_set_op(unwrap_to_projected_set_op, &n) == &n) {
      touch_node_exprs(n);
      if (abort_narrow) {
        return;
      }
      const StrSet empty_aliases;
      for (const auto& kid : n.kids) {
        if (kid == nullptr) {
          continue;
        }
        const normalize::LogicalNode* kid_core =
            unwrap_to_proj_or_agg(kid.get());
        if (kid_core == nullptr) {
          kid_core =
              unwrap_to_projected_set_op(unwrap_to_projected_set_op, kid.get());
        }
        self(self, *kid, kid_core, /*below_core=*/false, in_cte_body,
             /*is_cte_prod_root=*/false, plan_ir::kInvalidCteId, empty_aliases);
      }
      return;
    }
    const bool cte_root_passthrough_op =
        is_cte_prod_root &&
        (op == Op::kSelection || op == Op::kSort || op == Op::kTopN ||
         op == Op::kLimit || op == Op::kWindow || op == Op::kJoin ||
         op == Op::kOuterJoin || op == Op::kSemiJoin || op == Op::kAntiJoin ||
         op == Op::kCrossJoin || op == Op::kAggregation);
    const bool output_schema_blocks =
        n.expr.output_schema.ColumnCount() > 0 && op != Op::kValues &&
        op != Op::kDerivedPlan && op != Op::kVectorSearch &&
        op != Op::kRecursiveCte && op != Op::kCteProducer &&
        op != Op::kCteConsumer && op != Op::kScan &&
        !(op == Op::kProjection && !n.expr.target_list.empty()) &&
        !cte_root_passthrough_op;
    const bool local_block =
        op == Op::kSample || op == Op::kUnion || op == Op::kUnionAll ||
        op == Op::kIntersect || op == Op::kIntersectAll || op == Op::kExcept ||
        op == Op::kExceptAll || (below_core && op == Op::kDistinct) ||
        output_schema_blocks || n.sample_barrier;
    if (local_block) {
      if (in_cte_body) {
        mark_unnarrowable_subtree(mark_unnarrowable_subtree, n);
        if (pt_cid != plan_ir::kInvalidCteId) {
          unnarrowable_ctes.insert(pt_cid);
        }
        return;
      }
      abort_narrow = true;
      return;
    }
    if (op == Op::kCteProducer ||
        (op == Op::kCteConsumer && n.kids.size() == 1)) {
      touch(n.scan_filter);
      if (n.expr.predicate) {
        touch(*n.expr.predicate);
      }
      if (n.expr.demand_guard) {
        touch(*n.expr.demand_guard);
      }
      if (abort_narrow) {
        return;
      }
      if (n.kids.size() != 1 || n.kids[0] == nullptr) {
        abort_narrow = true;
        return;
      }
      const normalize::LogicalNode* prod_core =
          unwrap_to_proj_or_agg(n.kids[0].get());
      if (prod_core == nullptr) {
        prod_core = unwrap_to_projected_set_op(unwrap_to_projected_set_op,
                                               n.kids[0].get());
      }
      if (prod_core != nullptr) {
        const StrSet empty_aliases;
        self(self, *n.kids[0], prod_core, /*below_core=*/false,
             /*in_cte_body=*/true, /*is_cte_prod_root=*/true,
             plan_ir::kInvalidCteId, empty_aliases);
        return;
      }
      // Scan-rooted / pass-through CTE producer (e.g. `$cse_*` from
      // `HoistImplicitCse`) or 1-child inlined consumer without a top
      // Projection/Aggregation: propagate consumer aliases into its
      // pass-through scans instead of aborting narrowing query-wide.
      plan_ir::CteId next_pt_cid = plan_ir::kInvalidCteId;
      StrSet next_pt_aliases;
      if (op == Op::kCteProducer) {
        if (n.expr.cte_id == plan_ir::kInvalidCteId) {
          mark_unnarrowable_subtree(mark_unnarrowable_subtree, *n.kids[0]);
          return;
        }
        next_pt_cid = n.expr.cte_id;
      } else {
        next_pt_cid = pt_cid;
        next_pt_aliases = pt_aliases;
        collect_consumer_aliases(n, &next_pt_aliases);
      }
      self(self, *n.kids[0], /*scope_core=*/nullptr, /*below_core=*/true,
           /*in_cte_body=*/true, /*is_cte_prod_root=*/true, next_pt_cid,
           next_pt_aliases);
      return;
    }
    if (op == Op::kCteConsumer && n.kids.empty() &&
        n.expr.cte_id != plan_ir::kInvalidCteId) {
      StrSet& dst = cte_consumer_aliases[n.expr.cte_id];
      collect_consumer_aliases(n, &dst);
      for (const Str& alias : pt_aliases) {
        dst.insert(alias);
      }
      if (pt_cid != plan_ir::kInvalidCteId) {
        cte_feeds_cte[n.expr.cte_id].push_back(pt_cid);
      }
    }
    if (op == Op::kScan) {
      const auto record_rel = [&](const Str& rel) {
        if (rel.empty()) {
          return;
        }
        if (pt_cid != plan_ir::kInvalidCteId) {
          rel_passthrough_ctes[rel].push_back(pt_cid);
        }
        if (!pt_aliases.empty()) {
          StrSet& dst = rel_extra_aliases[rel];
          dst.insert(pt_aliases.begin(), pt_aliases.end());
        }
      };
      if (n.relations.size() == 1) {
        record_rel(n.relations[0]);
      }
      if (!n.expr.table.empty() &&
          (n.relations.size() != 1 || n.expr.table != n.relations[0])) {
        record_rel(n.expr.table);
      }
    }
    touch_node_exprs(n);
    const bool clears_passthrough =
        (op == Op::kProjection && !n.expr.target_list.empty()) ||
        op == Op::kAggregation;
    const plan_ir::CteId kid_pt_cid =
        clears_passthrough ? plan_ir::kInvalidCteId : pt_cid;
    const StrSet empty_aliases;
    const StrSet& kid_pt_aliases =
        clears_passthrough ? empty_aliases : pt_aliases;
    const bool kid_below =
        below_core || (&n == scope_core) || clears_passthrough;
    for (const auto& kid : n.kids) {
      if (kid != nullptr) {
        self(self, *kid, scope_core, kid_below, in_cte_body,
             /*is_cte_prod_root=*/false, kid_pt_cid, kid_pt_aliases);
      }
    }
  };
  const StrSet root_empty_aliases;
  walk(walk, root, core, /*below_core=*/false, /*in_cte_body=*/false,
       /*is_cte_prod_root=*/false, plan_ir::kInvalidCteId, root_empty_aliases);
  for (const Col& oc : req.ordering) {
    touched.insert(oc);
  }
  if (abort_narrow) {
    return;
  }
  if (!cte_feeds_cte.empty()) {
    bool changed = true;
    while (changed) {
      changed = false;
      for (const auto& [inner_cid, outer_cids] : cte_feeds_cte) {
        for (const plan_ir::CteId outer_cid : outer_cids) {
          if (unnarrowable_ctes.contains(outer_cid) &&
              unnarrowable_ctes.insert(inner_cid).second) {
            changed = true;
          }
          if (const auto oit = cte_consumer_aliases.find(outer_cid);
              oit != cte_consumer_aliases.end()) {
            StrSet& dst = cte_consumer_aliases[inner_cid];
            for (const Str& alias : oit->second) {
              if (dst.insert(alias).second) {
                changed = true;
              }
            }
          }
        }
      }
    }
  }
  for (const auto& [rel, cids] : rel_passthrough_ctes) {
    for (const plan_ir::CteId cid : cids) {
      if (unnarrowable_ctes.contains(cid)) {
        unnarrowable_rels.insert(rel);
      } else if (const auto cit = cte_consumer_aliases.find(cid);
                 cit != cte_consumer_aliases.end()) {
        StrSet& dst = rel_extra_aliases[rel];
        dst.insert(cit->second.begin(), cit->second.end());
      }
    }
  }
  for (const auto& [rel, tbl] : tables) {
    if (tbl == nullptr || unnarrowable_rels.contains(rel)) {
      continue;
    }
    const auto extra_it = rel_extra_aliases.find(rel);
    const Schema& sc = tbl->GetSchema();
    const Str phys{sc.Name()};
    Nameds proj;
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      const Col& tc = sc.GetColumn(i).Name();
      if (rg::any_of(touched, [&](const Col& c) {
            return IdentifierEquals(tc.name, c.name) &&
                   (c.schema.empty() || IdentifierEquals(c.schema, rel) ||
                    IdentifierEquals(c.schema, phys) ||
                    (extra_it != rel_extra_aliases.end() &&
                     rg::any_of(extra_it->second, [&](const Str& alias) {
                       return IdentifierEquals(c.schema, alias);
                     })));
          })) {
        proj.emplace_back(tc);
      }
    }
    bool allow_zero_col_count_scan = proj.empty() && zero_width_untouched;
    if (proj.empty() && !allow_zero_col_count_scan && tables.size() == 1 &&
        tbl->IndexCount() == 0) {
      const normalize::LogicalNode* cur = &root;
      while (cur != nullptr && cur->kids.size() == 1 &&
             (cur->expr.operation == Op::kProjection ||
              cur->expr.operation == Op::kSelection ||
              cur->expr.operation == Op::kSort ||
              cur->expr.operation == Op::kTopN ||
              cur->expr.operation == Op::kLimit)) {
        cur = cur->kids[0].get();
      }
      allow_zero_col_count_scan =
          cur != nullptr && cur->expr.operation == Op::kAggregation &&
          cur->expr.grouping_sets.empty() && cur->expr.partition_by.empty();
    }
    if (proj.empty() && sc.ColumnCount() > 0 && !allow_zero_col_count_scan) {
      // Pure row-count / constant scans: pick one indexed key column
      // (preferring a single-column non-search index so IndexOnlyScan +
      // visibility map can cover it) rather than emitting a zero-column scan
      // schema (only scalar COUNT(*) over a single unindexed table uses a
      // zero-column FullScan).
      slot_t pick = 0;
      bool found_single_idx = false;
      for (size_t ii = 0; ii < tbl->IndexCount(); ++ii) {
        const Index& idx = tbl->GetIndex(ii);
        if (!idx.sc_.IsSearch() && idx.sc_.key_.size() == 1 &&
            idx.sc_.key_[0] < sc.ColumnCount()) {
          pick = idx.sc_.key_[0];
          found_single_idx = true;
          break;
        }
      }
      if (!found_single_idx) {
        for (size_t ii = 0; ii < tbl->IndexCount(); ++ii) {
          const Index& idx = tbl->GetIndex(ii);
          if (!idx.sc_.IsSearch() && !idx.sc_.key_.empty() &&
              idx.sc_.key_[0] < sc.ColumnCount()) {
            pick = idx.sc_.key_[0];
            break;
          }
        }
      }
      proj.emplace_back(sc.GetColumn(pick).Name());
    }
    if (!proj.empty() || allow_zero_col_count_scan) {
      out->emplace(rel, std::move(proj));
    }
  }
}

std::unique_ptr<normalize::LogicalNode>
CloneLogicalNode(  // NOLINT(misc-no-recursion)
    const normalize::LogicalNode& src) {
  auto dst = std::make_unique<normalize::LogicalNode>();
  dst->expr = src.expr;
  dst->expr.children.clear();
  dst->relations = src.relations;
  dst->scan_filter = src.scan_filter;
  dst->sample_barrier = src.sample_barrier;
  dst->branch_local = src.branch_local;
  dst->is_base_group = false;
  dst->tag_hint = src.tag_hint;
  dst->rbo_flags = normalize::kRboNone;
  dst->kids.reserve(src.kids.size());
  for (const auto& kid : src.kids) {
    if (kid != nullptr) {
      dst->kids.push_back(CloneLogicalNode(*kid));
    }
  }
  return dst;
}

const Str* LookupAliasCi(const std::unordered_map<Str, Str>& alias_map,
                         std::string_view key) {
  for (const auto& [k, v] : alias_map) {
    if (IdentifierEquals(k, key)) {
      return &v;
    }
  }
  return nullptr;
}

Expr RewriteExprQualifiersByMap(  // NOLINT(misc-no-recursion)
    const Expr& expr, const std::unordered_map<Str, Str>& alias_map) {
  if (!expr || alias_map.empty()) {
    return expr;
  }
  if (expr->Type() == TT::kColumnValue) {
    const Col& c = ColOf(expr);
    if (!c.schema.empty()) {
      if (const Str* hit = LookupAliasCi(alias_map, c.schema)) {
        return ColumnValueExp(Col(*hit, c.name));
      }
      if (const size_t dot = c.schema.find('.'); dot != Str::npos) {
        const std::string_view head(c.schema.data(), dot);
        if (const Str* hit = LookupAliasCi(alias_map, head)) {
          return ColumnValueExp(Col(*hit + c.schema.substr(dot), c.name));
        }
      }
    }
    return expr;
  }
  auto kids = ExpressionChildren(expr);
  if (kids.empty()) {
    return expr;
  }
  bool changed = false;
  for (Expr& k : kids) {
    Expr nk = RewriteExprQualifiersByMap(k, alias_map);
    if (nk != k) {
      k = std::move(nk);
      changed = true;
    }
  }
  return changed ? WithExpressionChildren(expr, std::move(kids)) : expr;
}

void RewriteLogicalNodeAliases(  // NOLINT(misc-no-recursion)
    normalize::LogicalNode& node,
    const std::unordered_map<Str, Str>& alias_map) {
  if (alias_map.empty()) {
    return;
  }
  for (Str& r : node.relations) {
    if (const Str* hit = LookupAliasCi(alias_map, r)) {
      r = *hit;
    }
  }
  rg::sort(node.relations);
  const auto dup = rg::unique(node.relations);
  node.relations.erase(dup.begin(), dup.end());
  if (!node.expr.table.empty()) {
    if (const Str* hit = LookupAliasCi(alias_map, node.expr.table)) {
      node.expr.table = *hit;
    }
  }
  node.scan_filter = RewriteExprQualifiersByMap(node.scan_filter, alias_map);
  if (node.expr.predicate && *node.expr.predicate) {
    node.expr.predicate =
        RewriteExprQualifiersByMap(*node.expr.predicate, alias_map);
  }
  if (node.expr.demand_guard && *node.expr.demand_guard) {
    node.expr.demand_guard =
        RewriteExprQualifiersByMap(*node.expr.demand_guard, alias_map);
  }
  for (Named& t : node.expr.target_list) {
    t.expression = RewriteExprQualifiersByMap(t.expression, alias_map);
  }
  for (Expr& g : node.expr.grouping_sets) {
    g = RewriteExprQualifiersByMap(g, alias_map);
  }
  for (Expr& p : node.expr.partition_by) {
    p = RewriteExprQualifiersByMap(p, alias_map);
  }
  for (Col& cc : node.expr.correlated_columns) {
    if (!cc.schema.empty()) {
      if (const auto it = alias_map.find(cc.schema); it != alias_map.end()) {
        cc.schema = it->second;
      }
    }
  }
  for (auto& kid : node.kids) {
    if (kid != nullptr) {
      RewriteLogicalNodeAliases(*kid, alias_map);
    }
  }
}

Schema InferLogicalNodeSchema(  // NOLINT(misc-no-recursion)
    const normalize::LogicalNode& n, const std::unordered_map<Str, Schema>& scs,
    const plan_ir::CteRegistry& ctes, size_t depth = 0) {
  if (depth > 64) {
    return {};
  }
  if (n.expr.output_schema.ColumnCount() > 0) {
    return n.expr.output_schema;
  }
  const Op op = n.expr.operation;
  if (op == Op::kScan && n.relations.size() == 1) {
    if (const auto it = scs.find(n.relations[0]); it != scs.end()) {
      return BuildRelSchema(it->second, n.relations[0], true, nullptr);
    }
    return {};
  }
  if (op == Op::kCteConsumer && n.relations.size() == 1) {
    if (const auto* meta = ctes.Find(n.expr.cte_id);
        meta != nullptr && meta->output_schema.ColumnCount() > 0) {
      return BuildRelSchema(meta->output_schema, n.relations[0], true, nullptr);
    }
    if (const auto it = scs.find(n.relations[0]); it != scs.end()) {
      return BuildRelSchema(it->second, n.relations[0], true, nullptr);
    }
    if (n.kids.size() == 1 && n.kids[0] != nullptr) {
      const Schema inner =
          InferLogicalNodeSchema(*n.kids[0], scs, ctes, depth + 1);
      return inner.ColumnCount() > 0
                 ? BuildRelSchema(inner, n.relations[0], true, nullptr)
                 : Schema{};
    }
    return {};
  }
  if (op == Op::kProjection && n.kids.size() == 1 && n.kids[0] != nullptr &&
      !n.expr.target_list.empty()) {
    const Schema child_sc =
        InferLogicalNodeSchema(*n.kids[0], scs, ctes, depth + 1);
    std::vector<Column> cols;
    cols.reserve(n.expr.target_list.size());
    for (const Named& t : n.expr.target_list) {
      if (!t.expression) {
        return {};
      }
      if (IsCol(t.expression)) {
        const Col& src = ColOf(t.expression);
        if (src.name == "*") {
          return {};
        }
        const Str out_name = !t.name.empty() ? t.name : src.name;
        const int off = child_sc.ColumnCount() > 0 ? child_sc.Offset(src) : -1;
        if (off >= 0) {
          cols.push_back(plan_ir::ColumnMeta::FromColumn(
                             child_sc.GetColumn(static_cast<size_t>(off)))
                             .ToColumn(ColumnName("", out_name)));
          continue;
        }
        return {};
      }
      return {};
    }
    return Schema("", std::move(cols));
  }
  if (op == Op::kCteAnchor && n.kids.size() == 2 && n.kids[1] != nullptr) {
    return InferLogicalNodeSchema(*n.kids[1], scs, ctes, depth + 1);
  }
  if ((op == Op::kSelection || op == Op::kSort || op == Op::kTopN ||
       op == Op::kLimit || op == Op::kDistinct || op == Op::kSample ||
       op == Op::kCteProducer || op == Op::kSemiJoin || op == Op::kAntiJoin ||
       op == Op::kUnion || op == Op::kUnionAll || op == Op::kIntersect ||
       op == Op::kIntersectAll || op == Op::kExcept || op == Op::kExceptAll) &&
      !n.kids.empty() && n.kids[0] != nullptr) {
    return InferLogicalNodeSchema(*n.kids[0], scs, ctes, depth + 1);
  }
  if ((op == Op::kJoin || op == Op::kOuterJoin || op == Op::kCrossJoin) &&
      n.kids.size() == 2 && n.kids[0] != nullptr && n.kids[1] != nullptr) {
    const Schema ls = InferLogicalNodeSchema(*n.kids[0], scs, ctes, depth + 1);
    const Schema rs = InferLogicalNodeSchema(*n.kids[1], scs, ctes, depth + 1);
    if (ls.ColumnCount() > 0 && rs.ColumnCount() > 0) {
      return ls + rs;
    }
  }
  return {};
}

void InferCteProducerBarriers(  // NOLINT(misc-no-recursion)
    const normalize::LogicalNode& n, const plan_ir::CteRegistry& ctes,
    bool* is_recursive, bool* is_volatile, bool* has_sample, size_t depth = 0) {
  if (depth > 128) {
    *is_volatile = true;
    return;
  }
  const Op op = n.expr.operation;
  if (op == Op::kRecursiveCte) {
    *is_recursive = true;
  }
  if (n.sample_barrier || op == Op::kSample) {
    *has_sample = true;
  }
  const auto check_vol = [&](const Expr& e) {
    if (e && ContainsVolatileCall(e)) {
      *is_volatile = true;
    }
  };
  check_vol(n.scan_filter);
  if (n.expr.predicate && *n.expr.predicate) {
    check_vol(*n.expr.predicate);
  }
  if (n.expr.demand_guard && *n.expr.demand_guard) {
    check_vol(*n.expr.demand_guard);
  }
  for (const Named& t : n.expr.target_list) {
    check_vol(t.expression);
  }
  for (const Expr& g : n.expr.grouping_sets) {
    check_vol(g);
  }
  for (const Expr& p : n.expr.partition_by) {
    check_vol(p);
  }
  if (op == Op::kCteConsumer && n.kids.empty() &&
      n.expr.cte_id != plan_ir::kInvalidCteId) {
    if (const auto* cm = ctes.Find(n.expr.cte_id)) {
      *is_recursive = *is_recursive || cm->is_recursive;
      *is_volatile = *is_volatile || cm->is_volatile;
      *has_sample = *has_sample || cm->has_sample;
    }
  }
  for (const auto& kid : n.kids) {
    if (kid != nullptr) {
      InferCteProducerBarriers(*kid, ctes, is_recursive, is_volatile,
                               has_sample, depth + 1);
    }
  }
}

void PopulateCteProducerCols(cascades::Memo& memo, plan_ir::CteId cid,
                             plan_ir::CteMeta* meta) {
  if (meta == nullptr || !meta->producer_cols.empty() ||
      meta->output_schema.ColumnCount() == 0) {
    return;
  }
  plan_ir::ColumnRegistry& reg = memo.MutableColumns();
  const Str occ_alias = "$cte_prod_" + std::to_string(cid);
  const auto existing_occ = reg.FindTableByAlias(occ_alias);
  const plan_ir::TableOccId occ =
      existing_occ.has_value() ? *existing_occ
                               : reg.RegisterTable(meta->name, occ_alias);
  meta->producer_cols.reserve(meta->output_schema.ColumnCount());
  for (size_t i = 0; i < meta->output_schema.ColumnCount(); ++i) {
    const Column& col = meta->output_schema.GetColumn(i);
    if (!col.Name().name.empty()) {
      meta->producer_cols.push_back(
          reg.RegisterColumn(occ, col.Name().name, occ_alias,
                             plan_ir::ColumnMeta::FromColumn(col)));
    }
  }
}

void SyncLogicalCteRegistry(  // NOLINT(misc-no-recursion)
    normalize::LogicalNode& node, cascades::Memo& memo,
    std::unordered_map<Str, Schema>* schemas,
    bool overwrite_consumers = false) {
  const Op op = node.expr.operation;
  if (op == Op::kCteAnchor && node.kids.size() == 2 &&
      node.kids[0] != nullptr && node.expr.cte_id != plan_ir::kInvalidCteId) {
    SyncLogicalCteRegistry(*node.kids[0], memo, schemas, overwrite_consumers);
    const plan_ir::CteId cid = node.expr.cte_id;
    plan_ir::CteMeta* meta = memo.MutableCtes().MutableFind(cid);
    if (meta == nullptr) {
      plan_ir::CteMeta m_init;
      m_init.id = cid;
      m_init.name = !node.expr.cte_name.empty()
                        ? node.expr.cte_name
                        : (!node.kids[0]->expr.cte_name.empty()
                               ? node.kids[0]->expr.cte_name
                               : ("$cte_" + std::to_string(cid)));
      if (node.kids[0]->expr.output_schema.ColumnCount() > 0) {
        m_init.output_schema = node.kids[0]->expr.output_schema;
      }
      (void)memo.MutableCtes().Register(std::move(m_init));
      meta = memo.MutableCtes().MutableFind(cid);
    }
    if (meta != nullptr) {
      if (meta->name.empty()) {
        meta->name = !node.expr.cte_name.empty()
                         ? node.expr.cte_name
                         : ("$cte_" + std::to_string(cid));
      }
      InferCteProducerBarriers(*node.kids[0], memo.Ctes(), &meta->is_recursive,
                               &meta->is_volatile, &meta->has_sample);
      if (meta->output_schema.ColumnCount() == 0 &&
          !meta->producer_cols.empty()) {
        const plan_ir::ColumnRegistry& reg = memo.Columns();
        std::vector<Column> cols;
        cols.reserve(meta->producer_cols.size());
        for (const plan_ir::ColumnId col_id : meta->producer_cols) {
          if (const auto* info = reg.LookupColumn(col_id)) {
            cols.push_back(info->meta.ToColumn(info->ToColumnName()));
          }
        }
        if (!cols.empty()) {
          meta->output_schema = Schema(meta->name, std::move(cols));
        }
      }
      if (meta->output_schema.ColumnCount() == 0 &&
          node.kids[0]->kids.size() == 1 && node.kids[0]->kids[0] != nullptr) {
        Schema inferred = InferLogicalNodeSchema(*node.kids[0]->kids[0],
                                                 *schemas, memo.Ctes());
        if (inferred.ColumnCount() > 0) {
          meta->output_schema = std::move(inferred);
        }
      } else if (meta->output_schema.ColumnCount() > 0 &&
                 node.kids[0]->kids.size() == 1 &&
                 node.kids[0]->kids[0] != nullptr &&
                 node.kids[0]->kids[0]->expr.output_schema.ColumnCount() == 0) {
        node.kids[0]->kids[0]->expr.output_schema = meta->output_schema;
      }
      PopulateCteProducerCols(memo, cid, meta);
    }
    if (node.kids[1] != nullptr) {
      SyncLogicalCteRegistry(*node.kids[1], memo, schemas, overwrite_consumers);
    }
    return;
  }
  if (op == Op::kCteConsumer && node.kids.empty() &&
      node.relations.size() == 1 &&
      node.expr.cte_id != plan_ir::kInvalidCteId) {
    if (const auto* meta = memo.Ctes().Find(node.expr.cte_id);
        meta != nullptr && meta->output_schema.ColumnCount() > 0) {
      Schema cons_sc =
          BuildRelSchema(meta->output_schema, node.relations[0], true, nullptr);
      if (overwrite_consumers) {
        node.expr.output_schema = cons_sc;
        schemas->insert_or_assign(node.relations[0], std::move(cons_sc));
      } else {
        schemas->try_emplace(node.relations[0], std::move(cons_sc));
      }
    }
  }
  for (auto& kid : node.kids) {
    if (kid != nullptr) {
      SyncLogicalCteRegistry(*kid, memo, schemas, overwrite_consumers);
    }
  }
}

void RefreshPrunedCteMetadata(normalize::LogicalNode& root,
                              cascades::Memo& memo,
                              std::unordered_map<Str, Schema>* schemas) {
  std::unordered_set<plan_ir::CteId> pruned_ids;
  bool any_pruned_specialized_consumer = false;
  auto collect = [&](auto& self, const normalize::LogicalNode& n) -> void {
    if (n.expr.operation == Op::kCteAnchor &&
        (n.rbo_flags & normalize::kRboCteColPruned) != 0 &&
        n.expr.cte_id != plan_ir::kInvalidCteId) {
      pruned_ids.insert(n.expr.cte_id);
    }
    if (n.expr.operation == Op::kCteConsumer &&
        (n.rbo_flags & normalize::kRboCteColPruned) != 0 && !n.kids.empty()) {
      any_pruned_specialized_consumer = true;
    }
    for (const auto& kid : n.kids) {
      if (kid != nullptr) {
        self(self, *kid);
      }
    }
  };
  collect(collect, root);
  if (pruned_ids.empty() && !any_pruned_specialized_consumer) {
    return;
  }
  for (const plan_ir::CteId cid : pruned_ids) {
    if (auto* meta = memo.MutableCtes().MutableFind(cid)) {
      meta->output_schema = Schema{};
      meta->producer_cols.clear();
    }
  }
  auto clear_consumers = [&](auto& self, normalize::LogicalNode& n) -> void {
    const bool pruned_specialized =
        n.expr.operation == Op::kCteConsumer &&
        (n.rbo_flags & normalize::kRboCteColPruned) != 0 && !n.kids.empty();
    if (n.expr.operation == Op::kCteConsumer &&
        (pruned_ids.contains(n.expr.cte_id) || pruned_specialized)) {
      n.expr.output_schema = Schema{};
      if (n.relations.size() == 1) {
        schemas->erase(n.relations[0]);
      }
    }
    for (auto& kid : n.kids) {
      if (kid != nullptr) {
        self(self, *kid);
      }
    }
  };
  clear_consumers(clear_consumers, root);
  if (!pruned_ids.empty()) {
    SyncLogicalCteRegistry(root, memo, schemas, /*overwrite_consumers=*/true);
  }
  BackfillLeafOutputSchemas(&root, *schemas);
  memo.SetTableSchemas(*schemas);
}

Str AllocateUniquePlanAlias(const Str& prefix, size_t* seq,
                            const cascades::Memo& memo,
                            const cascades::RuleContext& rc,
                            const std::unordered_map<Str, Schema>* schemas) {
  const auto has_ci = [](const auto& map, std::string_view cand) {
    return rg::any_of(
        map, [&](const auto& kv) { return IdentifierEquals(kv.first, cand); });
  };
  for (;;) {
    Str cand = prefix + std::to_string((*seq)++);
    if (!has_ci(rc.tables, cand) && !has_ci(rc.statistics, cand) &&
        !has_ci(memo.GetTableSchemas(), cand) &&
        !has_ci(memo.GetTableUniqueKeys(), cand) &&
        !has_ci(memo.GetTableForeignKeys(), cand) &&
        !memo.Columns().FindTableByAlias(cand).has_value() &&
        (schemas == nullptr || !has_ci(*schemas, cand))) {
      return cand;
    }
  }
}

void CollectSurvivingCteTemplates(  // NOLINT(misc-no-recursion)
    const normalize::LogicalNode& node,
    std::unordered_map<plan_ir::CteId,
                       std::shared_ptr<const normalize::LogicalNode>>* out) {
  if (node.expr.operation == Op::kCteAnchor && node.kids.size() == 2 &&
      node.kids[0] != nullptr &&
      node.kids[0]->expr.operation == Op::kCteProducer &&
      node.kids[0]->kids.size() == 1 && node.kids[0]->kids[0] != nullptr &&
      node.expr.cte_id != plan_ir::kInvalidCteId) {
    out->emplace(node.expr.cte_id,
                 std::shared_ptr<const normalize::LogicalNode>(
                     CloneLogicalNode(*node.kids[0]->kids[0])));
  }
  for (const auto& kid : node.kids) {
    if (kid != nullptr) {
      CollectSurvivingCteTemplates(*kid, out);
    }
  }
}

void RefreshLogicalNodeRelations(  // NOLINT(misc-no-recursion)
    normalize::LogicalNode& n) {
  if (n.kids.empty()) {
    return;
  }
  for (auto& kid : n.kids) {
    if (kid) {
      RefreshLogicalNodeRelations(*kid);
    }
  }
  if (n.expr.operation == Op::kCteAnchor && n.kids.size() == 2 && n.kids[1]) {
    n.relations = n.kids[1]->relations;
    return;
  }
  if (n.expr.operation == Op::kCteConsumer && !n.relations.empty()) {
    return;
  }
  Strs rels;
  for (const auto& kid : n.kids) {
    if (kid) {
      rels.insert(rels.end(), kid->relations.begin(), kid->relations.end());
    }
  }
  rg::sort(rels);
  const auto dup = rg::unique(rels);
  rels.erase(dup.begin(), dup.end());
  n.relations = std::move(rels);
}

// Detects structurally identical disjoint single-relation or multi-table join
// subtrees (modulo base-scan alias alpha-renaming) and hoists them into
// candidate Orca kCteAnchor/kCteProducer/kCteConsumer nodes at their LCA BEFORE
// Stage 1b so hoisted CTEs benefit from column pruning, disjunctive predicate
// pushdown, and Cascades cost comparison against inlining. Subtrees reading a
// physical table in `mv_base_tables` (lowercase) are left in place so
// materialized-view matching still sees their original scan/join shape.
size_t HoistImplicitCse(std::unique_ptr<normalize::LogicalNode>& root,
                        cascades::Memo& memo, cascades::RuleContext& rctx,
                        std::unordered_map<Str, Str>* rel_to_phys,
                        std::unordered_map<Str, Schema>* schemas,
                        const StrSet& mv_base_tables) {
  if (!root || rel_to_phys == nullptr || schemas == nullptr) {
    return 0;
  }
  // Fast exit: hoisting a CSE requires at least two disjoint scans of the same
  // physical table; skip tree/signature walks when every physical table is
  // referenced at most once.
  {
    StrSet seen_phys;
    seen_phys.reserve(rel_to_phys->size());
    bool has_dup_phys = false;
    for (const auto& [_, phys] : *rel_to_phys) {
      if (!seen_phys.insert(AsciiToLower(phys)).second) {
        has_dup_phys = true;
        break;
      }
    }
    if (!has_dup_phys) {
      return 0;
    }
  }
  constexpr size_t kMaxImplicitCseGroups = 8;
  constexpr size_t kMaxMultiTableCseRels = 8;

  const auto rel_in_set_ci = [](const StrSet& set, std::string_view rel) {
    return rg::any_of(set,
                      [&](const Str& s) { return IdentifierEquals(s, rel); });
  };

  const auto expr_cse_safe = [&](const Expr& e,
                                 const StrSet& root_rels) -> bool {
    if (!e) {
      return true;
    }
    if (ContainsVolatileCall(e) || ExpressionContainsQuery(e) ||
        ContainsParameterSlot(e)) {
      return false;
    }
    for (const Col& c : e->TouchedColumns()) {
      if (c.name == "*") {
        return false;
      }
      if (!c.schema.empty() && !rel_in_set_ci(root_rels, c.schema)) {
        return false;
      }
    }
    if (e->Type() == TT::kAggregateExp) {
      for (const Expr& child : ExpressionChildren(e)) {
        if (child != nullptr && !rd::SafePlannerExpression(memo, child)) {
          return false;
        }
      }
      return true;
    }
    return rd::SafePlannerExpression(memo, e);
  };

  auto subtree_cse_eligible =
      [&](auto& self, const normalize::LogicalNode& n, const StrSet& root_rels,
          bool* has_nontrivial_work, bool* has_outer_join,
          double* sum_base_rows, Strs* scan_rels_out, size_t depth) -> bool {
    if (depth > 64 || n.sample_barrier || n.branch_local) {
      return false;
    }
    const Op op = n.expr.operation;
    if (op == Op::kSample || op == Op::kApply || op == Op::kRecursiveCte ||
        op == Op::kDerivedPlan || op == Op::kVectorSearch ||
        op == Op::kCteAnchor || op == Op::kCteProducer ||
        op == Op::kCteConsumer || op == Op::kValues || op == Op::kDummyScan ||
        op == Op::kEmpty || op == Op::kUnnest || op == Op::kUnion ||
        op == Op::kUnionAll || op == Op::kIntersect ||
        op == Op::kIntersectAll || op == Op::kExcept || op == Op::kExceptAll) {
      return false;
    }
    if (op == Op::kScan) {
      if (n.relations.size() != 1 ||
          !rel_in_set_ci(root_rels, n.relations[0]) ||
          !rctx.tables.contains(n.relations[0]) ||
          !rel_to_phys->contains(n.relations[0])) {
        return false;
      }
      const double rows = memo.UnfilteredRelationRows(n.relations[0]);
      *sum_base_rows += rows;
      scan_rels_out->push_back(n.relations[0]);
      if (root_rels.size() == 1 && n.scan_filter != nullptr && rows >= 256.0) {
        *has_nontrivial_work = true;
      }
    } else if (op == Op::kJoin || op == Op::kOuterJoin ||
               op == Op::kCrossJoin || op == Op::kSemiJoin ||
               op == Op::kAntiJoin) {
      if (n.kids.size() != 2 || !n.kids[0] || !n.kids[1] ||
          n.kids[0]->relations.empty() || n.kids[1]->relations.empty()) {
        return false;
      }
      const StrSet lset(n.kids[0]->relations.begin(),
                        n.kids[0]->relations.end());
      if (rg::any_of(n.kids[1]->relations,
                     [&](const Str& r) { return rel_in_set_ci(lset, r); })) {
        return false;
      }
      if (op == Op::kOuterJoin) {
        *has_outer_join = true;
      }
    } else if (op == Op::kAggregation || op == Op::kWindow ||
               op == Op::kDistinct || op == Op::kSort || op == Op::kTopN) {
      *has_nontrivial_work = true;
    } else if (op == Op::kSelection && root_rels.size() == 1 &&
               n.relations.size() == 1 &&
               memo.UnfilteredRelationRows(n.relations[0]) >= 256.0) {
      *has_nontrivial_work = true;
    }
    if (!expr_cse_safe(n.scan_filter, root_rels) ||
        (n.expr.predicate && !expr_cse_safe(*n.expr.predicate, root_rels)) ||
        (n.expr.demand_guard &&
         !expr_cse_safe(*n.expr.demand_guard, root_rels))) {
      return false;
    }
    for (const Named& t : n.expr.target_list) {
      if (!expr_cse_safe(t.expression, root_rels)) {
        return false;
      }
    }
    for (const Expr& g : n.expr.grouping_sets) {
      if (!expr_cse_safe(g, root_rels)) {
        return false;
      }
    }
    for (const Expr& p : n.expr.partition_by) {
      if (!expr_cse_safe(p, root_rels)) {
        return false;
      }
    }
    for (const auto& kid : n.kids) {
      if (!kid ||
          !self(self, *kid, root_rels, has_nontrivial_work, has_outer_join,
                sum_base_rows, scan_rels_out, depth + 1)) {
        return false;
      }
    }
    return true;
  };

  auto build_canonical_sig = [&](const normalize::LogicalNode& sub,
                                 Str* sig_out) -> bool {
    std::unordered_map<Str, Str> alpha;
    Str sig;
    auto walk = [&](auto& self, const normalize::LogicalNode& n) -> bool {
      const Op op = n.expr.operation;
      sig += std::to_string(static_cast<unsigned>(op));
      sig.push_back('(');
      if (op == Op::kScan && n.relations.size() == 1) {
        const Str& rel = n.relations[0];
        const auto pit = rel_to_phys->find(rel);
        if (pit == rel_to_phys->end()) {
          return false;
        }
        auto [it, ins] =
            alpha.emplace(rel, "$r" + std::to_string(alpha.size()));
        sig += pit->second;
        sig.push_back('=');
        sig += it->second;
      }
      for (const auto& kid : n.kids) {
        if (!kid || !self(self, *kid)) {
          return false;
        }
        sig.push_back(',');
      }
      const auto append_agg_elem_types = [&](auto& self,
                                             const Expr& cur) -> void {
        if (!cur) {
          return;
        }
        if (cur->Type() == TT::kAggregateExp) {
          const Str& et = cur->AsAggregateExpression().ArrayElementSqlType();
          if (!et.empty()) {
            sig += "|ae:" + std::to_string(et.size()) + ":" + et;
          }
        }
        for (const Expr& ck : ExpressionChildren(cur)) {
          self(self, ck);
        }
      };
      const auto append_expr = [&](const Expr& e) {
        if (!e) {
          sig += "<n>";
          return;
        }
        const Expr rw = RewriteExprQualifiersByMap(e, alpha);
        sig += rw->ToString();
        append_agg_elem_types(append_agg_elem_types, rw);
      };
      sig += "|f:";
      append_expr(n.scan_filter);
      sig += "|p:";
      append_expr(n.expr.predicate.value_or(nullptr));
      sig += "|t:";
      for (const Named& t : n.expr.target_list) {
        sig += std::to_string(t.name.size());
        sig.push_back(':');
        sig += t.name;
        sig.push_back('=');
        append_expr(t.expression);
        sig.push_back(';');
      }
      sig += "|g:";
      for (const Expr& g : n.expr.grouping_sets) {
        append_expr(g);
        sig.push_back(';');
      }
      sig += "|pb:";
      for (const Expr& p : n.expr.partition_by) {
        append_expr(p);
        sig.push_back(';');
      }
      if (n.expr.limit_count.has_value()) {
        sig += "|lc:" + std::to_string(*n.expr.limit_count);
      }
      if (n.expr.limit_offset != 0) {
        sig += "|lo:" + std::to_string(n.expr.limit_offset);
      }
      if (n.expr.with_ties) {
        sig += "|wt";
      }
      if (n.expr.join_type != 0) {
        sig += "|jt:" + std::to_string(n.expr.join_type);
      }
      if (n.expr.ranking_limit.has_value()) {
        sig += "|rl:" + std::to_string(*n.expr.ranking_limit);
        if (n.expr.ranking_limit_slot.has_value()) {
          sig += "|rls:" + std::to_string(*n.expr.ranking_limit_slot);
        }
      }
      for (bool asc : n.expr.sort_ascending) {
        sig.push_back(asc ? 'A' : 'D');
      }
      sig += "|nf:";
      for (const auto& nf : n.expr.sort_nulls_first) {
        sig.push_back(nf.has_value() ? (*nf ? 'F' : 'L') : '?');
      }
      sig.push_back(')');
      return true;
    };
    if (!walk(walk, sub)) {
      return false;
    }
    *sig_out = std::move(sig);
    return true;
  };

  struct CseOcc {
    std::unique_ptr<normalize::LogicalNode>* slot{nullptr};
    std::vector<std::unique_ptr<normalize::LogicalNode>*> path{};
    size_t node_count{0};
    Strs scan_rels{};
    bool has_outer_join{false};
  };
  auto count_nodes = [](auto& self, const normalize::LogicalNode& n) -> size_t {
    size_t c = 1;
    for (const auto& k : n.kids) {
      if (k) {
        c += self(self, *k);
      }
    }
    return c;
  };

  std::unordered_map<Str, std::vector<CseOcc>> groups;
  std::vector<Str> group_order;
  std::vector<std::unique_ptr<normalize::LogicalNode>*> cur_path;
  auto collect = [&](auto& self,
                     std::unique_ptr<normalize::LogicalNode>& slot) -> void {
    if (!slot) {
      return;
    }
    cur_path.push_back(&slot);
    const Op op = slot->expr.operation;
    const bool is_cand_op = op == Op::kAggregation || op == Op::kWindow ||
                            op == Op::kSelection || op == Op::kProjection ||
                            op == Op::kJoin || op == Op::kOuterJoin ||
                            op == Op::kSemiJoin || op == Op::kAntiJoin ||
                            (op == Op::kScan && slot->scan_filter != nullptr);
    if (cur_path.size() > 1 && !slot->relations.empty() &&
        slot->relations.size() <= kMaxMultiTableCseRels && is_cand_op) {
      const StrSet root_rels(slot->relations.begin(), slot->relations.end());
      bool nontrivial = false;
      bool has_oj = false;
      double sum_rows = 0.0;
      Strs scan_rels;
      if (subtree_cse_eligible(subtree_cse_eligible, *slot, root_rels,
                               &nontrivial, &has_oj, &sum_rows, &scan_rels,
                               0)) {
        // Require distinct base scans matching `slot->relations` exactly.
        StrSet scan_set;
        bool scans_unique = scan_rels.size() == slot->relations.size();
        for (const Str& sr : scan_rels) {
          if (!scan_set.insert(AsciiToLower(sr)).second) {
            scans_unique = false;
            break;
          }
        }
        // Cost guard for multi-table join subtrees: require either nontrivial
        // blocking work (agg/window/distinct/sort) or meaningful table size.
        if (scan_rels.size() >= 2 && sum_rows >= 32.0) {
          nontrivial = true;
        }
        if (scans_unique && nontrivial) {
          Str sig;
          if (build_canonical_sig(*slot, &sig)) {
            auto& vec = groups[sig];
            if (vec.empty()) {
              group_order.push_back(sig);
            }
            vec.push_back(CseOcc{.slot = &slot,
                                 .path = cur_path,
                                 .node_count = count_nodes(count_nodes, *slot),
                                 .scan_rels = std::move(scan_rels),
                                 .has_outer_join = has_oj});
          }
        }
      }
    }
    for (auto& kid : slot->kids) {
      self(self, kid);
    }
    cur_path.pop_back();
  };
  collect(collect, root);

  // Process largest matching subtrees first so outer common subtrees win over
  // their nested sub-expressions.
  std::vector<Str> cands;
  for (const Str& sig : group_order) {
    if (groups[sig].size() >= 2) {
      cands.push_back(sig);
    }
  }
  rg::stable_sort(cands, [&](const Str& a, const Str& b) {
    return groups[a].front().node_count > groups[b].front().node_count;
  });

  // Helper to remap columns belonging to a hoisted multi-table join occurrence
  // onto its new single-alias kCteConsumer. Returns nullopt if any expression
  // has `*`, ambiguous bare references, or unmapped columns.
  struct MultiColMap {
    // key: lower(orig_rel) + "\0" + lower(col_name) -> cte_out_name
    std::unordered_map<Str, Str> qualified;
    // key: lower(col_name) -> cte_out_name (only when unambiguous in occ)
    std::unordered_map<Str, Str> bare_unique;
    StrSet bare_ambig;
    StrSet occ_rels_low;
  };
  const auto remap_expr_for_multi =
      [](auto& self, const Expr& e, const MultiColMap& cmap,
         const Str& cons_rel, bool* touched_occ) -> Opt<Expr> {
    if (!e) {
      return e;
    }
    if (e->Type() == TT::kColumnValue) {
      const Col& c = ColOf(e);
      if (c.name == "*") {
        return nullopt;
      }
      const Str nlow = AsciiToLower(c.name);
      if (!c.schema.empty()) {
        const Str slow = AsciiToLower(c.schema);
        if (!cmap.occ_rels_low.contains(slow)) {
          return e;
        }
        Str k = slow;
        k.push_back('\0');
        k += nlow;
        const auto it = cmap.qualified.find(k);
        if (it == cmap.qualified.end()) {
          return nullopt;
        }
        if (touched_occ != nullptr) {
          *touched_occ = true;
        }
        return ColumnValueExp(Col(cons_rel, it->second));
      }
      if (cmap.bare_ambig.contains(nlow)) {
        return nullopt;
      }
      if (const auto it = cmap.bare_unique.find(nlow);
          it != cmap.bare_unique.end()) {
        if (touched_occ != nullptr) {
          *touched_occ = true;
        }
        return ColumnValueExp(Col(cons_rel, it->second));
      }
      return e;
    }
    auto kids = ExpressionChildren(e);
    if (kids.empty()) {
      return e;
    }
    bool ch = false;
    for (Expr& kid : kids) {
      auto rk = self(self, kid, cmap, cons_rel, touched_occ);
      if (!rk) {
        return nullopt;
      }
      if (rk->get() != kid.get()) {
        kid = std::move(*rk);
        ch = true;
      }
    }
    return ch ? WithExpressionChildren(e, std::move(kids)) : e;
  };

  std::unordered_set<std::unique_ptr<normalize::LogicalNode>*> claimed_slots;
  size_t hoisted = 0;
  size_t cse_seq = 0;
  auto uks = memo.GetTableUniqueKeys();
  auto fks = memo.GetTableForeignKeys();
  bool keys_dirty = false;
  for (const Str& sig : cands) {
    if (hoisted >= kMaxImplicitCseGroups) {
      break;
    }
    const auto& raw = groups[sig];
    std::vector<const CseOcc*> chosen;
    StrSet chosen_rels;
    for (const CseOcc& occ : raw) {
      bool overlaps = false;
      for (auto* anc : occ.path) {
        if (claimed_slots.contains(anc)) {
          overlaps = true;
          break;
        }
      }
      if (!overlaps) {
        for (const CseOcc* prev : chosen) {
          if (rg::find(occ.path, prev->slot) != occ.path.end() ||
              rg::find(prev->path, occ.slot) != prev->path.end()) {
            overlaps = true;
            break;
          }
        }
      }
      if (!overlaps && rg::any_of(occ.scan_rels, [&](const Str& r) {
            return chosen_rels.contains(AsciiToLower(r));
          })) {
        overlaps = true;
      }
      if (!overlaps && !chosen.empty() &&
          occ.scan_rels.size() != chosen[0]->scan_rels.size()) {
        overlaps = true;
      }
      if (!overlaps) {
        for (const Str& r : occ.scan_rels) {
          chosen_rels.insert(AsciiToLower(r));
        }
        chosen.push_back(&occ);
      }
    }
    if (chosen.size() < 2) {
      continue;
    }
    if (!mv_base_tables.empty() &&
        rg::any_of(chosen[0]->scan_rels, [&](const Str& r) {
          const auto pit = rel_to_phys->find(r);
          return mv_base_tables.contains(
              AsciiToLower(pit != rel_to_phys->end() ? pit->second : r));
        })) {
      continue;
    }

    const bool is_multi = chosen[0]->scan_rels.size() >= 2;

    // For multi-table occurrences, pre-validate producer schema uniqueness &
    // ancestor remappability read-only before mutating any state or CTE IDs.
    const Schema raw_occ0_sc =
        InferLogicalNodeSchema(**chosen[0]->slot, *schemas, memo.Ctes());
    if (is_multi && raw_occ0_sc.ColumnCount() == 0) {
      continue;
    }
    struct MultiColSpec {
      int scan_idx{-1};  // index into scan_rels, or -1 if unqualified output
      Str orig_name{};
      Str out_name{};
    };
    std::vector<MultiColSpec> multi_specs;
    bool need_wrap_proj = false;
    if (is_multi) {
      std::unordered_map<Str, size_t> name_cnt;
      bool schema_ok = true;
      for (size_t ci = 0; ci < raw_occ0_sc.ColumnCount(); ++ci) {
        const Col& cn = raw_occ0_sc.GetColumn(ci).Name();
        if (cn.name.empty()) {
          schema_ok = false;
          break;
        }
        ++name_cnt[AsciiToLower(cn.name)];
      }
      if (!schema_ok) {
        continue;
      }
      const bool already_unique_proj =
          (*chosen[0]->slot)->expr.operation == Op::kProjection &&
          rg::all_of(name_cnt, [](const auto& kv) { return kv.second == 1; });
      need_wrap_proj = !already_unique_proj;
      StrSet used_out_names;
      multi_specs.reserve(raw_occ0_sc.ColumnCount());
      for (size_t ci = 0; ci < raw_occ0_sc.ColumnCount(); ++ci) {
        const Col& cn = raw_occ0_sc.GetColumn(ci).Name();
        int sidx = -1;
        if (!cn.schema.empty()) {
          for (size_t ri = 0; ri < chosen[0]->scan_rels.size(); ++ri) {
            if (IdentifierEquals(cn.schema, chosen[0]->scan_rels[ri])) {
              sidx = static_cast<int>(ri);
              break;
            }
          }
          if (sidx < 0) {
            schema_ok = false;
            break;
          }
        }
        Str out_name = cn.name;
        if (name_cnt[AsciiToLower(cn.name)] > 1 ||
            used_out_names.contains(AsciiToLower(out_name))) {
          const Str pfx = sidx >= 0 ? ("$cse_r" + std::to_string(sidx) + "_")
                                    : "$cse_c" + std::to_string(ci) + "_";
          out_name = pfx + cn.name;
          size_t dup_n = 0;
          while (used_out_names.contains(AsciiToLower(out_name))) {
            out_name = pfx + cn.name + "_" + std::to_string(++dup_n);
          }
        }
        used_out_names.insert(AsciiToLower(out_name));
        multi_specs.push_back(MultiColSpec{
            .scan_idx = sidx, .orig_name = cn.name, .out_name = out_name});
      }
      if (!schema_ok) {
        continue;
      }
    }

    auto build_occ_cmap = [&](const CseOcc& occ) {
      MultiColMap cmap;
      for (const Str& r : occ.scan_rels) {
        cmap.occ_rels_low.insert(AsciiToLower(r));
      }
      for (const MultiColSpec& sp : multi_specs) {
        const Str nlow = AsciiToLower(sp.orig_name);
        if (sp.scan_idx >= 0) {
          Str k = AsciiToLower(occ.scan_rels[static_cast<size_t>(sp.scan_idx)]);
          k.push_back('\0');
          k += nlow;
          cmap.qualified.emplace(std::move(k), sp.out_name);
        }
        if (cmap.bare_ambig.contains(nlow)) {
          continue;
        }
        if (auto it = cmap.bare_unique.find(nlow);
            it != cmap.bare_unique.end()) {
          if (!IdentifierEquals(it->second, sp.out_name)) {
            cmap.bare_unique.erase(it);
            cmap.bare_ambig.insert(nlow);
          }
        } else {
          cmap.bare_unique.emplace(nlow, sp.out_name);
        }
      }
      return cmap;
    };

    // Validate multi-table occurrences' ancestors up to their projection/agg
    // boundary and verify no ancestor above that boundary mentions occ's rels.
    struct ValidatedMultiOcc {
      const CseOcc* occ{nullptr};
      MultiColMap cmap{};
      size_t boundary_path_idx{0};
    };
    std::vector<ValidatedMultiOcc> valid_multi;
    if (is_multi) {
      const auto expr_mentions_occ_rels = [](const Expr& e,
                                             const StrSet& occ_low) -> bool {
        if (!e) {
          return false;
        }
        for (const Col& c : e->TouchedColumns()) {
          if (c.name == "*" ||
              (!c.schema.empty() && occ_low.contains(AsciiToLower(c.schema)))) {
            return true;
          }
        }
        return false;
      };
      for (const CseOcc* occ : chosen) {
        MultiColMap cmap = build_occ_cmap(*occ);
        bool ok_occ = true;
        bool found_boundary = false;
        size_t boundary_idx = 0;
        const Str probe_rel = "$probe";
        for (size_t pi = occ->path.size() - 1; pi-- > 0;) {
          const auto* anc = occ->path[pi] ? occ->path[pi]->get() : nullptr;
          if (anc == nullptr) {
            ok_occ = false;
            break;
          }
          const Op aop = anc->expr.operation;
          if (found_boundary) {
            if (aop == Op::kApply || aop == Op::kRecursiveCte ||
                aop == Op::kDerivedPlan || aop == Op::kVectorSearch ||
                aop == Op::kSample || aop == Op::kCteAnchor ||
                aop == Op::kCteProducer || aop == Op::kCteConsumer) {
              // Above a boundary kProjection, only reject if expressions or
              // output_schema still mention the replaced relations.
            }
            if ((anc->scan_filter &&
                 expr_mentions_occ_rels(anc->scan_filter, cmap.occ_rels_low)) ||
                (anc->expr.predicate &&
                 expr_mentions_occ_rels(*anc->expr.predicate,
                                        cmap.occ_rels_low)) ||
                (anc->expr.demand_guard &&
                 expr_mentions_occ_rels(*anc->expr.demand_guard,
                                        cmap.occ_rels_low)) ||
                rg::any_of(anc->expr.target_list,
                           [&](const Named& t) {
                             return expr_mentions_occ_rels(t.expression,
                                                           cmap.occ_rels_low);
                           }) ||
                rg::any_of(anc->expr.grouping_sets,
                           [&](const Expr& g) {
                             return expr_mentions_occ_rels(g,
                                                           cmap.occ_rels_low);
                           }) ||
                rg::any_of(anc->expr.partition_by, [&](const Expr& p) {
                  return expr_mentions_occ_rels(p, cmap.occ_rels_low);
                })) {
              ok_occ = false;
              break;
            }
            for (size_t ci = 0; ci < anc->expr.output_schema.ColumnCount();
                 ++ci) {
              const Col& cn = anc->expr.output_schema.GetColumn(ci).Name();
              if (!cn.schema.empty() &&
                  cmap.occ_rels_low.contains(AsciiToLower(cn.schema))) {
                ok_occ = false;
                break;
              }
            }
            if (!ok_occ) {
              break;
            }
            continue;
          }
          if (aop == Op::kApply || aop == Op::kRecursiveCte ||
              aop == Op::kDerivedPlan || aop == Op::kVectorSearch ||
              aop == Op::kSample || aop == Op::kCteAnchor ||
              aop == Op::kCteProducer || aop == Op::kCteConsumer ||
              aop == Op::kUnion || aop == Op::kUnionAll ||
              aop == Op::kIntersect || aop == Op::kIntersectAll ||
              aop == Op::kExcept || aop == Op::kExceptAll) {
            ok_occ = false;
            break;
          }
          if (anc->expr.output_schema.ColumnCount() > 0) {
            for (size_t ci = 0; ci < anc->expr.output_schema.ColumnCount();
                 ++ci) {
              const Col& cn = anc->expr.output_schema.GetColumn(ci).Name();
              if (!cn.schema.empty() &&
                  cmap.occ_rels_low.contains(AsciiToLower(cn.schema))) {
                ok_occ = false;
                break;
              }
            }
            if (!ok_occ) {
              break;
            }
          }
          auto check_e = [&](const Expr& e) {
            return remap_expr_for_multi(remap_expr_for_multi, e, cmap,
                                        probe_rel, nullptr)
                .has_value();
          };
          if (!check_e(anc->scan_filter) ||
              (anc->expr.predicate && !check_e(*anc->expr.predicate)) ||
              (anc->expr.demand_guard && !check_e(*anc->expr.demand_guard)) ||
              !rg::all_of(
                  anc->expr.target_list,
                  [&](const Named& t) { return check_e(t.expression); }) ||
              !rg::all_of(anc->expr.grouping_sets, check_e) ||
              !rg::all_of(anc->expr.partition_by, check_e)) {
            ok_occ = false;
            break;
          }
          if (aop == Op::kProjection && !anc->expr.target_list.empty()) {
            found_boundary = true;
            boundary_idx = pi;
          }
        }
        if (ok_occ && found_boundary) {
          valid_multi.push_back(
              ValidatedMultiOcc{.occ = occ,
                                .cmap = std::move(cmap),
                                .boundary_path_idx = boundary_idx});
        }
      }
      if (valid_multi.size() < 2) {
        continue;
      }
      chosen.clear();
      chosen.reserve(valid_multi.size());
      for (const ValidatedMultiOcc& vm : valid_multi) {
        chosen.push_back(vm.occ);
      }
    }

    // Find LCA slot across all chosen occurrences' paths.
    size_t lca_idx = 0;
    const size_t min_depth = rg::min(chosen, {}, [](const CseOcc* o) {
                               return o->path.size();
                             })->path.size();
    while (lca_idx + 1 < min_depth) {
      auto* cand_slot = chosen[0]->path[lca_idx + 1];
      const bool all_same = rg::all_of(chosen, [&](const CseOcc* o) {
        return o->path[lca_idx + 1] == cand_slot;
      });
      if (!all_same) {
        break;
      }
      ++lca_idx;
    }
    std::unique_ptr<normalize::LogicalNode>* lca_slot =
        chosen[0]->path[lca_idx];
    if (lca_slot == nullptr || !*lca_slot) {
      continue;
    }
    // Ensure LCA is not itself one of the replaced occurrence slots and no
    // ancestor between LCA and an occurrence introduces a barrier scope.
    if (rg::any_of(chosen, [&](const CseOcc* o) {
          if (o->slot == lca_slot) {
            return true;
          }
          for (size_t pi = lca_idx; pi + 1 < o->path.size(); ++pi) {
            const auto* anc = o->path[pi] ? o->path[pi]->get() : nullptr;
            if (anc == nullptr || anc->expr.operation == Op::kApply ||
                anc->expr.operation == Op::kRecursiveCte ||
                anc->expr.operation == Op::kSample) {
              return true;
            }
          }
          return false;
        })) {
      continue;
    }

    // Clone base relation metadata for every scan inside the hoisted subtree.
    std::unordered_map<Str, Str> prod_alias_map;
    Strs prod_scan_rels;
    prod_scan_rels.reserve(chosen[0]->scan_rels.size());
    bool cloned_all = true;
    for (const Str& src_rel : chosen[0]->scan_rels) {
      const Str prod_rel = AllocateUniquePlanAlias(src_rel + "$cse", &cse_seq,
                                                   memo, rctx, schemas);
      if (!memo.CloneBaseRelationMeta(src_rel, prod_rel)) {
        cloned_all = false;
        break;
      }
      if (const auto tit = rctx.tables.find(src_rel);
          tit != rctx.tables.end()) {
        rctx.tables.try_emplace(prod_rel, tit->second);
      }
      if (const auto sit = rctx.statistics.find(src_rel);
          sit != rctx.statistics.end()) {
        rctx.statistics.try_emplace(prod_rel, sit->second);
      }
      if (const auto scit = schemas->find(src_rel); scit != schemas->end()) {
        schemas->try_emplace(prod_rel, scit->second);
      }
      if (const auto pit = rel_to_phys->find(src_rel);
          pit != rel_to_phys->end()) {
        rel_to_phys->try_emplace(prod_rel, pit->second);
      }
      prod_alias_map.emplace(src_rel, prod_rel);
      prod_scan_rels.push_back(prod_rel);
    }
    if (!cloned_all) {
      break;
    }

    const plan_ir::CteId cid = memo.MutableCtes().Register(plan_ir::CteMeta{
        .name = "$cse_" + std::to_string(memo.Ctes().Count()),
    });
    const Str cte_name = memo.Ctes().Find(cid)->name;

    auto prod_body = CloneLogicalNode(**chosen[0]->slot);
    RewriteLogicalNodeAliases(*prod_body, prod_alias_map);
    const bool keeps_scan_keys =
        !is_multi && prod_body->expr.operation == Op::kScan;
    Schema prod_sc = InferLogicalNodeSchema(*prod_body, *schemas, memo.Ctes());
    if (is_multi && need_wrap_proj) {
      if (prod_sc.ColumnCount() != multi_specs.size()) {
        continue;
      }
      Nameds wrap_tl;
      std::vector<Column> wrap_cols;
      wrap_tl.reserve(multi_specs.size());
      wrap_cols.reserve(multi_specs.size());
      for (size_t ci = 0; ci < multi_specs.size(); ++ci) {
        const Column& src_c = prod_sc.GetColumn(ci);
        Column out_c = src_c.Projected(Col("", multi_specs[ci].out_name));
        if (chosen[0]->has_outer_join) {
          out_c = out_c.WithNotNull(false);
        }
        wrap_tl.emplace_back(multi_specs[ci].out_name,
                             ColumnValueExp(src_c.Name()));
        wrap_cols.push_back(std::move(out_c));
      }
      prod_sc = Schema("", std::move(wrap_cols));
      prod_body = normalize::MakeUnaryLogicalNode(
          LE{.operation = Op::kProjection,
             .target_list = std::move(wrap_tl),
             .output_schema = prod_sc},
          std::move(prod_body), "cse_join_proj");
    }
    if (auto* meta = memo.MutableCtes().MutableFind(cid)) {
      if (prod_sc.ColumnCount() > 0) {
        meta->output_schema = prod_sc;
        PopulateCteProducerCols(memo, cid, meta);
      }
    }
    auto prod_node =
        normalize::MakeUnaryLogicalNode(LE{.operation = Op::kCteProducer,
                                           .output_schema = prod_sc,
                                           .cte_name = cte_name,
                                           .cte_id = cid},
                                        std::move(prod_body), "cse_prod");

    if (!is_multi) {
      for (const CseOcc* occ : chosen) {
        const Str& rel = occ->scan_rels[0];
        claimed_slots.insert(occ->slot);
        Schema cons_sc;
        if (prod_sc.ColumnCount() > 0) {
          cons_sc = BuildRelSchema(prod_sc, rel, true, nullptr);
          schemas->insert_or_assign(rel, cons_sc);
          plan_ir::ColumnRegistry& reg = memo.MutableColumns();
          if (const auto to = reg.FindTableByAlias(rel); to.has_value()) {
            for (size_t ci = 0; ci < prod_sc.ColumnCount(); ++ci) {
              const Column& col = prod_sc.GetColumn(ci);
              if (!col.Name().name.empty()) {
                (void)reg.RegisterColumn(*to, col.Name().name, rel,
                                         plan_ir::ColumnMeta::FromColumn(col));
              }
            }
          }
        } else {
          schemas->erase(rel);
        }
        if (!keeps_scan_keys) {
          if (uks.erase(rel) > 0) {
            keys_dirty = true;
          }
          if (fks.erase(rel) > 0) {
            keys_dirty = true;
          }
          rctx.statistics.erase(rel);
        }
        *occ->slot =
            normalize::MakeLogicalNode(LE{.operation = Op::kCteConsumer,
                                          .table = rel,
                                          .output_schema = cons_sc,
                                          .cte_name = cte_name,
                                          .cte_id = cid},
                                       {}, {rel}, "cse_cons");
      }
    } else {
      for (const ValidatedMultiOcc& vm : valid_multi) {
        const CseOcc* occ = vm.occ;
        const Str cons_rel = AllocateUniquePlanAlias(
            occ->scan_rels[0] + "$cse_j", &cse_seq, memo, rctx, schemas);
        if (!memo.RegisterAuxRelation(cons_rel)) {
          continue;
        }
        claimed_slots.insert(occ->slot);
        const Schema cons_sc = BuildRelSchema(prod_sc, cons_rel, true, nullptr);
        schemas->insert_or_assign(cons_rel, cons_sc);
        // Rewrite expressions on ancestors from occ up to its projection
        // boundary so every reference to occ's joined relations points to
        // cons_rel.
        for (size_t pi = occ->path.size() - 1; pi-- > vm.boundary_path_idx;) {
          normalize::LogicalNode& an = **occ->path[pi];
          auto rw = [&](Expr& slot) {
            if (slot) {
              slot = *remap_expr_for_multi(remap_expr_for_multi, slot, vm.cmap,
                                           cons_rel, nullptr);
            }
          };
          rw(an.scan_filter);
          if (an.expr.predicate) {
            rw(*an.expr.predicate);
          }
          if (an.expr.demand_guard) {
            rw(*an.expr.demand_guard);
          }
          for (Named& t : an.expr.target_list) {
            if (an.expr.operation == Op::kProjection && t.name.empty() &&
                IsCol(t.expression) &&
                vm.cmap.occ_rels_low.contains(
                    AsciiToLower(ColOf(t.expression).schema))) {
              t.name = ColOf(t.expression).name;
            }
            rw(t.expression);
          }
          for (Expr& g : an.expr.grouping_sets) {
            rw(g);
          }
          for (Expr& p : an.expr.partition_by) {
            rw(p);
          }
          an.is_base_group = false;
        }
        for (const Str& old_rel : occ->scan_rels) {
          if (uks.erase(old_rel) > 0) {
            keys_dirty = true;
          }
          if (fks.erase(old_rel) > 0) {
            keys_dirty = true;
          }
        }
        *occ->slot =
            normalize::MakeLogicalNode(LE{.operation = Op::kCteConsumer,
                                          .table = cons_rel,
                                          .output_schema = cons_sc,
                                          .cte_name = cte_name,
                                          .cte_id = cid},
                                       {}, {cons_rel}, "cse_cons");
      }
      RefreshLogicalNodeRelations(*root);
    }
    claimed_slots.insert(lca_slot);
    Strs lca_rels = (*lca_slot)->relations;
    std::vector<std::unique_ptr<normalize::LogicalNode>> anchor_kids;
    anchor_kids.reserve(2);
    anchor_kids.push_back(std::move(prod_node));
    anchor_kids.push_back(std::move(*lca_slot));
    *lca_slot = normalize::MakeLogicalNode(
        LE{.operation = Op::kCteAnchor, .cte_name = cte_name, .cte_id = cid},
        std::move(anchor_kids), std::move(lca_rels), "cse_anchor");
    ++hoisted;
  }
  if (hoisted > 0) {
    RefreshLogicalNodeRelations(*root);
    memo.SetTableSchemas(*schemas);
    if (keys_dirty) {
      memo.SetTableUniqueKeys(std::move(uks));
      memo.SetTableForeignKeys(std::move(fks));
    }
  }
  return hoisted;
}

std::unordered_map<Str, double> CollectMeasuredColumnNdvs(
    const cascades::RuleContext& rctx) {
  std::unordered_map<Str, double> col_ndvs;
  for (const auto& [rel, st] : rctx.statistics) {
    if (!st->IsMeasured()) {
      continue;
    }
    const auto tit = rctx.tables.find(rel);
    if (tit == rctx.tables.end() || tit->second == nullptr) {
      continue;
    }
    const Schema& tsc = tit->second->GetSchema();
    const size_t ncols =
        std::min(static_cast<size_t>(tsc.ColumnCount()), st->Columns());
    const Str rel_low = AsciiToLower(rel);
    for (size_t ci = 0; ci < ncols; ++ci) {
      const size_t ndv = st->Column(ci).Distinct();
      if (ndv > 0) {
        col_ndvs.emplace(
            rel_low + "." + AsciiToLower(tsc.GetColumn(ci).Name().name),
            static_cast<double>(ndv));
      }
    }
  }
  return col_ndvs;
}

}  // namespace

StatusOr<LogicalOptimizeResult> Optimizer::OptimizeLogical(
    LogicalQuery query, TransactionContext& ctx, const OptimizerOptions& opts) {
  if (query.tree.root == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "OptimizeLogical: empty LogicalTree");
  }
  RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
  RETURN_IF_FAIL(normalize::VerifyLogicalTree(query.tree));

  std::unordered_set<std::string> expr_rules_fired;
  const ScopedExpressionRuleTrace expr_trace(&expr_rules_fired);

  cascades::RuleContext rctx;
  rctx.transaction = &ctx;

  Strs base_rels;
  StrSet base_rel_set;
  std::unordered_map<Str, Str> rel_to_phys;
  Strs physical_tables;
  StrSet physical_table_set;
  base_rels.reserve(query.base_tables.size());
  for (const auto& [rel, phys] : query.base_tables) {
    if (rel.empty() || phys.empty()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "OptimizeLogical: empty base_tables alias or table");
    }
    if (!base_rel_set.insert(rel).second) {
      return StatusError(StatusCode::kAmbiguousQuery,
                         "duplicate relation identity: " + rel);
    }
    ASSIGN_OR_RETURN(std::shared_ptr<Table>, tbl, ctx.GetTable(phys));
    ASSIGN_OR_RETURN(std::shared_ptr<TableStatistics>, st, ctx.GetStats(phys));
    RETURN_IF_FAIL(MaybeLoadFreshTlcsStats(*tbl, &st));
    const Str canon =
        !tbl->GetSchema().Name().empty() ? Str(tbl->GetSchema().Name()) : phys;
    base_rels.push_back(rel);
    rel_to_phys.emplace(rel, canon);
    if (physical_table_set.insert(canon).second) {
      physical_tables.push_back(canon);
    }
    rctx.tables.emplace(rel, std::move(tbl));
    rctx.statistics.emplace(rel, std::move(st));
  }
  rg::sort(physical_tables);

  bool has_samples = !query.samples.empty();
  size_t blocking_ops = 0;
  Strs seen_rels;
  StrSet seen_rel_set;
  std::unordered_map<Str, Schema> inferred_schemas;
  HydrateLogicalTreeLeaves(*query.tree.root, query, base_rel_set,
                           /*inside_sample=*/false, &has_samples, &blocking_ops,
                           &seen_rels, &seen_rel_set, &inferred_schemas);
  ApplyOptimizerOptionsToRuleContext(opts, std::max<size_t>(1, blocking_ops),
                                     &rctx);

  std::unordered_map<Str, Schema> schemas;
  std::unordered_map<Str, std::vector<std::vector<Str>>> unique_keys;
  std::unordered_map<Str, std::vector<TableForeignKey>> foreign_keys;
  PopulateTableCatalogMetadata(rctx.tables, &schemas, &unique_keys,
                               &foreign_keys);
  for (const auto& [rel, der] : query.derived_plans) {
    if (der != nullptr && der->GetSchema().ColumnCount() > 0) {
      schemas.try_emplace(rel, der->GetSchema());
    }
  }
  for (const auto& [rel, rref] : query.recursive_ctes) {
    if (rref.output_schema.ColumnCount() > 0) {
      schemas.try_emplace(rel, rref.output_schema);
    }
  }
  for (const auto& [rel, sc] : inferred_schemas) {
    schemas.try_emplace(rel, sc);
  }
  for (const auto& [rel, sc] : query.aux_relations) {
    schemas.insert_or_assign(rel, sc);
  }

  cascades::Memo memo;
  memo.SetGroupCap(opts.max_memo_groups);
  memo.SetTotalExpressionCap(opts.max_memo_exprs);
  memo.MutableCtes() = std::move(query.ctes);
  if (query.columns.ColumnCount() > 0 || query.columns.TableCount() > 0) {
    memo.MutableColumns() = std::move(query.columns);
    // Reconstruct any missing aux/synthetic relation schema directly from the
    // caller's ColumnRegistry via ColumnMeta::ToColumn.
    const plan_ir::ColumnRegistry& reg = memo.Columns();
    for (const Str& rel : seen_rels) {
      if (schemas.contains(rel)) {
        continue;
      }
      const auto occ = reg.FindTableByAlias(rel);
      if (!occ.has_value()) {
        continue;
      }
      std::vector<Column> cols;
      for (uint32_t ci = 0; ci < reg.ColumnCount(); ++ci) {
        const auto* info = reg.LookupColumn(plan_ir::ColumnId{ci});
        if (info != nullptr && info->table_occ == *occ) {
          cols.push_back(info->meta.ToColumn(info->ToColumnName()));
        }
      }
      if (!cols.empty()) {
        schemas.emplace(rel, Schema(rel, std::move(cols)));
      }
    }
  }
  SyncLogicalCteRegistry(*query.tree.root, memo, &schemas);
  BackfillLeafOutputSchemas(query.tree.root.get(), schemas);

  memo.SetTableSchemas(schemas);
  for (const Str& rel : base_rels) {
    if (!memo.RegisterBaseRelation(rel)) {
      return Status::kNotImplemented;
    }
  }
  for (const Str& rel : seen_rels) {
    if (!base_rel_set.contains(rel) && !memo.RegisterAuxRelation(rel)) {
      return Status::kNotImplemented;
    }
  }
  for (const auto& [rel, _] : query.derived_plans) {
    if (!base_rel_set.contains(rel) && !memo.RegisterAuxRelation(rel)) {
      return Status::kNotImplemented;
    }
  }
  for (const auto& [rel, _] : query.recursive_ctes) {
    if (!base_rel_set.contains(rel) && !memo.RegisterAuxRelation(rel)) {
      return Status::kNotImplemented;
    }
  }
  for (const auto& [rel, _] : query.aux_relations) {
    if (!base_rel_set.contains(rel) && !memo.RegisterAuxRelation(rel)) {
      return Status::kNotImplemented;
    }
  }

  if (!unique_keys.empty()) {
    memo.SetTableUniqueKeys(std::move(unique_keys));
  }
  if (!foreign_keys.empty()) {
    memo.SetTableForeignKeys(std::move(foreign_keys));
  }
  StrSet seen_synth;
  SyncMemoColumnRegistry(memo, schemas, rel_to_phys, query.tree.root.get(),
                         &seen_synth);

  std::unordered_map<Str, double> rel_rows;
  std::unordered_map<Str, double> unfiltered_rows;
  for (const auto& [rel, st] : rctx.statistics) {
    const size_t live_rows = st->LiveRows();
    const double base_rows =
        (st->IsMeasured() || live_rows > 0)
            ? static_cast<double>(live_rows)
            : static_cast<double>(plan_detail::EstimateUnmeasuredTableRows(
                  *rctx.tables.at(rel)));
    unfiltered_rows.emplace(rel, base_rows);
    rel_rows.emplace(rel, base_rows);
  }
  std::unordered_map<Str, double> col_ndvs = CollectMeasuredColumnNdvs(rctx);
  for (const auto& [rel, der] : query.derived_plans) {
    if (der != nullptr) {
      rel_rows.try_emplace(rel, static_cast<double>(der->EmitRowCount()));
    }
  }
  memo.SetRelationRows(std::move(rel_rows));
  memo.SetUnfilteredRelationRows(std::move(unfiltered_rows));
  memo.SetColumnNdvs(std::move(col_ndvs));
  memo.SetJoinCostBudget(rctx.operator_memory_budget_bytes,
                         ConfiguredJoinCostDop(rctx.effective_dop));

  Schema search_sc;
  {
    Strs sorted_rels;
    sorted_rels.reserve(schemas.size());
    for (const auto& [rel, _] : schemas) {
      sorted_rels.push_back(rel);
    }
    rg::sort(sorted_rels);
    for (const Str& rel : sorted_rels) {
      const Schema& sc = schemas.at(rel);
      const bool qualify_base = base_rel_set.contains(rel);
      Schema rel_sc =
          qualify_base ? BuildRelSchema(sc, rel, true, nullptr) : sc;
      search_sc = search_sc.ColumnCount() == 0 ? std::move(rel_sc)
                                               : (search_sc + rel_sc);
    }
  }

  query.tree.context_memo = &memo;
  query.tree.allow_strengthen_base_scans =
      query.allow_strengthen_base_scans && !has_samples;

  if (search_sc.ColumnCount() > 0) {
    Opt<ExpressionRuleSet> custom_vr;
    const ExpressionRuleSet* vr = &opts.expression_rules;
    const bool is_default_rules = rg::equal(
        opts.expression_rules.Rules(), ExpressionRuleSet::Default().Rules(), {},
        &ExpressionRule::Name, &ExpressionRule::Name);
    if (is_default_rules) {
      vr = &DefaultValueContextRules();
    } else {
      custom_vr = opts.expression_rules.FilterValueContext();
      vr = &*custom_vr;
    }
    Opt<ExpressionRuleSet> custom_pred_rules;
    const ExpressionRuleSet* pr = &opts.expression_rules;
    if (opts.expression_rules.Contains("inner_join_not_null_inference")) {
      custom_pred_rules = opts.expression_rules;
      custom_pred_rules->Remove("inner_join_not_null_inference");
      pr = &*custom_pred_rules;
    }
    SimplifyLogicalTreeExpressions(query.tree.root.get(), search_sc,
                                   opts.expression_rules,
                                   /*inside_nullable=*/false, *vr, *pr);
  }
  // Hoist identical disjoint single-relation or multi-table join subtrees into
  // candidate Orca CTEs BEFORE Stage 1b so hoisted CTEs benefit from column
  // pruning, disjunctive predicate pushdown, and Cascades sharing vs inlining.
  StrSet mv_base_tables;
  if (query.tree.root != nullptr) {
    for (const plan_ir::MatViewCandidate& mv : opts.matview_candidates) {
      if (!MatViewCouldMatchLogicalTree(mv, *query.tree.root, rel_to_phys)) {
        continue;
      }
      for (const auto& [alias, phys] : mv.base_tables) {
        (void)alias;
        mv_base_tables.insert(AsciiToLower(phys));
      }
    }
  }
  const auto run_implicit_cse = [&]() -> size_t {
    if (has_samples ||
        opts.disabled_rbo_passes.contains("simplify_setops_unnest_cte")) {
      return 0;
    }
    const size_t hoisted = HoistImplicitCse(
        query.tree.root, memo, rctx, &rel_to_phys, &schemas, mv_base_tables);
    if (hoisted > 0) {
      SyncMemoColumnRegistry(memo, schemas, rel_to_phys, query.tree.root.get(),
                             &seen_synth);
      search_sc = Schema{};
      Strs sorted_rels;
      sorted_rels.reserve(schemas.size());
      for (const auto& [rel, _] : schemas) {
        sorted_rels.push_back(rel);
      }
      rg::sort(sorted_rels);
      for (const Str& rel : sorted_rels) {
        const Schema& sc = schemas.at(rel);
        const bool qualify_base = rctx.tables.contains(rel);
        Schema rel_sc =
            qualify_base ? BuildRelSchema(sc, rel, true, nullptr) : sc;
        search_sc = search_sc.ColumnCount() == 0 ? std::move(rel_sc)
                                                 : (search_sc + rel_sc);
      }
    }
    return hoisted;
  };
  (void)run_implicit_cse();
  bool used_snapshot_proof = false;
  auto make_rbo_opts = [&]() {
    normalize::RboOptions rbo_opts;
    rbo_opts.sample_safe = has_samples;
    rbo_opts.disabled_passes = opts.disabled_rbo_passes;
    rbo_opts.cte_registry = &memo.MutableCtes();
    if (opts.allow_snapshot_proof_scans && !has_samples &&
        !query.root_required.require_row_position) {
      rbo_opts.snapshot_fk_proof =
          [&](const Str& child_rel, const Str& child_col, const Str& parent_rel,
              const Str& parent_col) -> bool {
        const auto cit = rctx.tables.find(child_rel);
        const auto pit = rctx.tables.find(parent_rel);
        if (cit == rctx.tables.end() || pit == rctx.tables.end() ||
            cit->second == nullptr || pit->second == nullptr) {
          return false;
        }
        int p_off = 0;
        int c_off = 0;
        if (!CheckUniqueJoinPair(*pit->second, parent_col, *cit->second,
                                 child_col, &p_off, &c_off)) {
          return false;
        }
        const Str& c_phys = rel_to_phys.contains(child_rel)
                                ? rel_to_phys.at(child_rel)
                                : Str(cit->second->GetSchema().Name());
        const Str& p_phys = rel_to_phys.contains(parent_rel)
                                ? rel_to_phys.at(parent_rel)
                                : Str(pit->second->GetSchema().Name());
        if (ProvenBySnapshot(*cit->second, c_off, c_phys, *pit->second, p_off,
                             p_phys, ctx, "join elimination")) {
          used_snapshot_proof = true;
          return true;
        }
        return false;
      };
      rbo_opts.snapshot_column_bounds = [&](const Str& rel, const Str& column)
          -> std::optional<normalize::SnapshotColumnBounds> {
        const auto it = rctx.tables.find(rel);
        if (it == rctx.tables.end() || it->second == nullptr) {
          return std::nullopt;
        }
        const auto pit = rel_to_phys.find(rel);
        const Str phys = pit != rel_to_phys.end()
                             ? pit->second
                             : Str(it->second->GetSchema().Name());
        return SnapshotExactColumnBounds(ctx, *it->second, phys, column);
      };
      rbo_opts.note_snapshot_proof = [&]() { used_snapshot_proof = true; };
    }
    return rbo_opts;
  };
  const size_t ctes_before_rbo = memo.Ctes().Count();
  std::vector<normalize::PassStats> rbo_stats;
  {
    Opt<ScopedActiveRewriteSchema> rbo_schema_guard;
    if (search_sc.ColumnCount() > 0) {
      rbo_schema_guard.emplace(&search_sc);
    }
    normalize::RboOptions rbo_opts = make_rbo_opts();
    ASSIGN_OR_RETURN(std::vector<normalize::PassStats>, s1b_stats,
                     normalize::NormalizeLogicalTree(query.tree, rbo_opts));
    rbo_stats.insert(rbo_stats.end(), s1b_stats.begin(), s1b_stats.end());
  }
  if (!rctx.tables.empty()) {
    std::unordered_map<Str, std::vector<CheckConstraintCheck>> decoded_checks;
    for (const auto& [rel, tbl] : rctx.tables) {
      if (tbl != nullptr && !tbl->EnforcedCheckConstraints().empty()) {
        ASSIGN_OR_RETURN(std::vector<CheckConstraintCheck>, checks,
                         DecodeTableCheckConstraints(*tbl));
        if (!checks.empty()) {
          decoded_checks.emplace(rel, std::move(checks));
        }
      }
    }
    if (!decoded_checks.empty()) {
      ASSIGN_OR_RETURN(size_t, folded,
                       FoldCheckConstraintContradictions(
                           memo, &query.tree.root, rctx.tables,
                           opts.expression_rules, decoded_checks));
      if (folded > 0) {
        Opt<ScopedActiveRewriteSchema> rbo_schema_guard;
        if (search_sc.ColumnCount() > 0) {
          rbo_schema_guard.emplace(&search_sc);
        }
        normalize::RboOptions rbo_opts = make_rbo_opts();
        ASSIGN_OR_RETURN(std::vector<normalize::PassStats>, s1b_stats,
                         normalize::NormalizeLogicalTree(query.tree, rbo_opts));
        rbo_stats.insert(rbo_stats.end(), s1b_stats.begin(), s1b_stats.end());
      }
    }
  }

  // Refresh CteMeta / consumer schemas for any CTE pruned by Stage 1b RBO so
  // Memo table schemas never retain dropped projection columns.
  RefreshPrunedCteMetadata(*query.tree.root, memo, &schemas);

  // If Stage 1b decorrelated Apply subqueries, re-run implicit CSE hoisting to
  // catch repeated subtrees newly exposed outside kApply barriers, then run
  // Stage 1b so those hoisted CTEs also benefit from CTE optimization.
  if (rg::any_of(rbo_stats,
                 [](const normalize::PassStats& ps) {
                   return ps.rewrites > 0 && ps.name == "apply_decorrelate";
                 }) &&
      run_implicit_cse() > 0) {
    Opt<ScopedActiveRewriteSchema> rbo_schema_guard;
    if (search_sc.ColumnCount() > 0) {
      rbo_schema_guard.emplace(&search_sc);
    }
    normalize::RboOptions rbo_opts = make_rbo_opts();
    ASSIGN_OR_RETURN(std::vector<normalize::PassStats>, s1b_stats,
                     normalize::NormalizeLogicalTree(query.tree, rbo_opts));
    rbo_stats.insert(rbo_stats.end(), s1b_stats.begin(), s1b_stats.end());
    RefreshPrunedCteMetadata(*query.tree.root, memo, &schemas);
  }

  // Register any Orca CTEs newly emitted by Stage 1b RBO (e.g. shared D-join
  // CTEs from S7) without touching pre-existing CTE metadata.
  if (memo.Ctes().Count() > ctes_before_rbo) {
    SyncLogicalCteRegistry(*query.tree.root, memo, &schemas);
    memo.SetTableSchemas(schemas);
  }

  // Re-sync synthetic columns created by Stage 1b RBO (e.g. $fd_any_*,
  // $djoin_*, $magic_d_*).
  RegisterTreeSyntheticColumns(query.tree.root.get(), schemas,
                               &memo.MutableColumns(), &seen_synth);

  // Bind per-site Orca CTE inlining callback for surviving multi-ref / CSE
  // kCteAnchor nodes when `cte_inline_consumer` is enabled.
  {
    std::unordered_map<plan_ir::CteId,
                       std::shared_ptr<const normalize::LogicalNode>>
        cte_templates;
    CollectSurvivingCteTemplates(*query.tree.root, &cte_templates);
    if (!cte_templates.empty() &&
        opts.relational_rules.Contains("cte_inline_consumer")) {
      struct CteInlineState {
        std::unordered_map<plan_ir::CteId,
                           std::shared_ptr<const normalize::LogicalNode>>
            templates;
        normalize::RboOptions rbo_opts;
        size_t seq{0};
        size_t active_depth{0};
        size_t total_inlines{0};
      };
      auto state = std::make_shared<CteInlineState>();
      state->templates = std::move(cte_templates);
      state->rbo_opts.sample_safe = has_samples;
      state->rbo_opts.disabled_passes = opts.disabled_rbo_passes;
      memo.SetCteInlineCallback([state](cascades::Memo& m, GroupId g,
                                        const LE& e) {
        constexpr size_t kMaxCteInlineDepth = 8;
        constexpr size_t kMaxTotalCteInlines = 32;
        if (!e.children.empty() || e.cte_id == plan_ir::kInvalidCteId ||
            state->active_depth >= kMaxCteInlineDepth ||
            state->total_inlines >= kMaxTotalCteInlines || m.LimitReached() ||
            m.Degraded()) {
          return;
        }
        ++state->total_inlines;
        const auto tit = state->templates.find(e.cte_id);
        if (tit == state->templates.end() || !tit->second) {
          return;
        }
        cascades::RuleContext* live_rc = m.ActiveRuleContext();
        if (live_rc == nullptr) {
          return;
        }
        struct DepthGuard {
          size_t& d;
          ~DepthGuard() { --d; }
        };
        ++state->active_depth;
        DepthGuard dg{state->active_depth};

        auto clone = CloneLogicalNode(*tit->second);
        std::unordered_map<Str, Str> alias_map;
        auto collect_renames = [&](auto& self,
                                   const normalize::LogicalNode& n) -> bool {
          const Op op = n.expr.operation;
          if (op == Op::kScan && n.relations.size() == 1) {
            const Str& src = n.relations[0];
            if (!alias_map.contains(src)) {
              const Str dst = AllocateUniquePlanAlias(src + "$ci", &state->seq,
                                                      m, *live_rc, nullptr);
              // RBO-renamed scans (e.g. Step 2.5's colliding shared-branch
              // `__cte_sp_*` aliases) are only auxiliary Memo aliases of the
              // context key kept in `expr.table`, with no RuleContext table
              // or statistics; clone the base metadata from that key so the
              // inlined copy is a complete base relation.
              const bool src_has_ctx = live_rc->tables.contains(src) &&
                                       live_rc->statistics.contains(src);
              const Str& meta_src =
                  !src_has_ctx && !n.expr.table.empty() &&
                          live_rc->tables.contains(n.expr.table) &&
                          live_rc->statistics.contains(n.expr.table)
                      ? n.expr.table
                      : src;
              if (!m.CloneBaseRelationMeta(meta_src, dst)) {
                return false;
              }
              if (const auto t = live_rc->tables.find(meta_src);
                  t != live_rc->tables.end()) {
                live_rc->tables.try_emplace(dst, t->second);
              }
              if (const auto s = live_rc->statistics.find(meta_src);
                  s != live_rc->statistics.end()) {
                live_rc->statistics.try_emplace(dst, s->second);
              }
              alias_map.emplace(src, dst);
            }
          } else if (op == Op::kCteConsumer && n.relations.size() == 1) {
            const Str& src = n.relations[0];
            if (!alias_map.contains(src)) {
              const Str dst = AllocateUniquePlanAlias(src + "$ci", &state->seq,
                                                      m, *live_rc, nullptr);
              if (!m.RegisterAuxTableAlias(dst, src)) {
                return false;
              }
              alias_map.emplace(src, dst);
            }
          }
          for (const auto& kid : n.kids) {
            if (kid != nullptr && !self(self, *kid)) {
              return false;
            }
          }
          return true;
        };
        if (!collect_renames(collect_renames, *clone)) {
          return;
        }
        RewriteLogicalNodeAliases(*clone, alias_map);
        // A renamed scan keeps its old context key in `expr.table` (or a
        // different `$ci` alias of it); re-key each cloned scan to the fresh
        // relation registered above so the Memo scan resolves to the clone.
        StrSet fresh_rels;
        for (const auto& [src, dst] : alias_map) {
          if (live_rc->tables.contains(dst) &&
              live_rc->statistics.contains(dst)) {
            fresh_rels.insert(dst);
          }
        }
        auto rekey_scans = [&](auto& self, normalize::LogicalNode& n) -> void {
          if (n.expr.operation == Op::kScan && n.relations.size() == 1 &&
              fresh_rels.contains(n.relations[0])) {
            n.expr.table = n.relations[0];
          }
          for (auto& kid : n.kids) {
            if (kid != nullptr) {
              self(self, *kid);
            }
          }
        };
        rekey_scans(rekey_scans, *clone);

        const Expr gfilter = m.Get(g).filter;
        if (gfilter && !(IsConst(gfilter) && ValOf(gfilter).Truthy())) {
          const Str cons_alias =
              !e.table.empty()
                  ? e.table
                  : (m.Get(g).relations.size() == 1 ? m.Get(g).relations[0]
                                                    : Str{});
          const Expr tr = normalize::TranslateCteConsumerExprToProducer(
              m, gfilter, cons_alias, *clone);
          if (!tr) {
            return;
          }
          clone = normalize::MakeUnaryLogicalNode(
              LE{.operation = Op::kSelection, .predicate = tr},
              std::move(clone), "cte_inline_sel");
        }
        normalize::LogicalTree clone_tree;
        clone_tree.root = std::move(clone);
        clone_tree.context_memo = &m;
        clone_tree.allow_strengthen_base_scans = false;
        auto norm_or =
            normalize::NormalizeLogicalTree(clone_tree, state->rbo_opts);
        if (!norm_or.HasValue()) {
          return;
        }
        auto imp_or = normalize::ImportLogicalTreeIntoMemo(clone_tree, m);
        if (!imp_or.HasValue()) {
          return;
        }
        LE inlined = e;
        inlined.children = {imp_or.Value()};
        (void)m.TryAddExpression(g, std::move(inlined));
      });
    }
  }

  std::vector<LogicalPureInnerBlock> pure_inner_blocks;
  StrSet sampled_rels;
  for (const auto& [rel, _] : query.samples) {
    sampled_rels.insert(rel);
  }
  if (base_rels.size() >= 2) {
    CollectLogicalTreePureInnerBlocks(
        *query.tree.root, memo, rctx.tables, base_rel_set, sampled_rels,
        query.tree.allow_strengthen_base_scans, &pure_inner_blocks);
  }

  cascades::PhysicalProperties req = std::move(query.root_required);
  if (req.access_method == cascades::AccessMethod::kAny) {
    req.access_method = opts.access_method;
  }
  BuildLogicalScanProjections(*query.tree.root, req, rctx.tables,
                              &rctx.scan_projections);

  // Materialize canonical untagged base groups only for base relations that
  // ImportLogicalTreeIntoMemo will actually reuse (avoiding orphan base
  // groups on sampled or un-strengthenable filtered scans), and register
  // conjuncts for canonical pure inner-join blocks so ImportLogicalTreeIntoMemo
  // places them in untagged base join groups for pure-inner join enumeration.
  {
    std::unordered_map<Str, size_t> scan_counts;
    auto count_scans = [&](auto& self,
                           const normalize::LogicalNode& n) -> void {
      if (n.expr.operation == Op::kScan && n.relations.size() == 1) {
        ++scan_counts[n.relations[0]];
      }
      for (const auto& kid : n.kids) {
        if (kid != nullptr) {
          self(self, *kid);
        }
      }
    };
    count_scans(count_scans, *query.tree.root);
    StrSet ensure_base;
    auto mark_reusable = [&](auto& self,
                             const normalize::LogicalNode& n) -> void {
      if (n.expr.operation == Op::kScan && n.relations.size() == 1 &&
          n.is_base_group && !n.branch_local && !n.sample_barrier) {
        const Str& rel = n.relations[0];
        if (base_rel_set.contains(rel) && !query.samples.contains(rel)) {
          const auto cit = scan_counts.find(rel);
          const bool single_use = cit != scan_counts.end() && cit->second == 1;
          if (!n.scan_filter ||
              (single_use && query.tree.allow_strengthen_base_scans)) {
            ensure_base.insert(rel);
          }
        }
      }
      for (const auto& kid : n.kids) {
        if (kid != nullptr) {
          self(self, *kid);
        }
      }
    };
    mark_reusable(mark_reusable, *query.tree.root);
    std::vector<cascades::ConjunctInfo> memo_inner_conjs;
    for (const LogicalPureInnerBlock& blk : pure_inner_blocks) {
      if (!blk.canonical_memo_inner) {
        continue;
      }
      memo_inner_conjs.insert(memo_inner_conjs.end(), blk.conjs.begin(),
                              blk.conjs.end());
    }
    bool installed_memo_conjs = false;
    for (const Str& rel : base_rels) {
      if (ensure_base.contains(rel)) {
        if (!installed_memo_conjs && !memo_inner_conjs.empty()) {
          ASSIGN_OR_RETURN(GroupId, bg, memo.TryBuild({rel}, memo_inner_conjs));
          (void)bg;
          installed_memo_conjs = true;
        } else {
          ASSIGN_OR_RETURN(GroupId, bg, memo.TryEnsureGroup({rel}));
          (void)bg;
        }
      }
    }
  }

  ASSIGN_OR_RETURN(GroupId, root,
                   normalize::ImportLogicalTreeIntoMemo(query.tree, memo));

  // Prime the shared JoinCeCache and wire scoped DPhyp cardinality callbacks
  // AFTER ImportLogicalTreeIntoMemo so every base relation group and its
  // scan_filter already exist in `memo`.
  if (query.tree.root != nullptr) {
    InstallDphypJoinCardinalityCallback(memo, *query.tree.root, base_rels,
                                        base_rel_set, sampled_rels,
                                        pure_inner_blocks, rctx, has_samples);
  }

  const cascades::ImplementationRuleSet* impl = &DefaultImplementationRules();
  cascades::ImplementationRuleSet custom_impl;
  if (!opts.disabled_implementation_rules.empty() ||
      !opts.extra_implementation_rules.empty()) {
    custom_impl = DefaultImplementationRules();
    rg::for_each(opts.disabled_implementation_rules,
                 [&](const Str& d) { custom_impl.Remove(d); });
    rg::for_each(opts.extra_implementation_rules,
                 [&](const auto& ex) { custom_impl.Add(ex); });
    impl = &custom_impl;
  }
  const cascades::RuleSet* active_rules = &opts.relational_rules;
  cascades::RuleSet custom_rules;
  if (has_samples) {
    custom_rules = BuildSampleSafeRuleSet(*active_rules);
    active_rules = &custom_rules;
  }
  if (!opts.matview_candidates.empty() && !req.require_row_position) {
    custom_rules = AttachMatViewRule(*active_rules, &opts.matview_candidates);
    active_rules = &custom_rules;
  }
  cascades::SearchEngine search(std::move(memo), *active_rules);
  search.SetStepBudget(opts.search_step_budget);
  rctx.implementation_rules = impl;
  Opt<ScopedActiveRewriteSchema> search_schema_guard;
  if (search_sc.ColumnCount() > 0) {
    search_schema_guard.emplace(&search_sc);
  }
  auto best = search.Optimize(root, req, *impl, rctx);
  RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  if (!best || !best->plan) {
    RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
    return Status::kNotImplemented;
  }
  RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());

  Strs names = SortedAppliedRules(search);
  for (const auto& ps : rbo_stats) {
    if (ps.rewrites > 0) {
      names.push_back("rbo:" + ps.name);
    }
  }
  for (const std::string& er : expr_rules_fired) {
    names.push_back("expr:" + er);
  }
  rg::sort(names);
  const auto dup = rg::unique(names);
  names.erase(dup.begin(), dup.end());
  PlanExplainInfo info = best->plan->ExplainInfo();
  info.applied_rules.clear();
  for (size_t i = 0; i < names.size(); ++i) {
    info.applied_rules += (i > 0 ? "," : "") + names[i];
  }
  best->plan->SetExplainInfo(info);
  auto any_snapshot_proof = [](const Plan& root_plan) {
    bool found = false;
    std::vector<const PlanBase*> st;
    if (root_plan != nullptr) {
      st.push_back(root_plan.get());
    }
    while (!st.empty() && !found) {
      const PlanBase* cur = st.back();
      st.pop_back();
      if (cur->DependsOnSnapshotProof()) {
        found = true;
        break;
      }
      for (const PlanBase* ch : cur->PlanChildren()) {
        if (ch != nullptr) {
          st.push_back(ch);
        }
      }
    }
    return found;
  };
  if (search.GetMemo().HasSnapshotProof() || used_snapshot_proof ||
      any_snapshot_proof(best->plan)) {
    best->plan->MarkDependsOnSnapshotProof();
  }
  if (search.BudgetExhausted() || search.ExploreLimitReached()) {
    best->plan->MarkSearchIncomplete();
  }
  if (opts.dump_memo) {
    std::ostringstream dump;
    search.GetMemo().Dump(dump);
    dump << "applied rules:";
    for (const Str& name : SortedAppliedRules(search)) {
      dump << ' ' << name;
    }
    dump << "\nchosen plan:\n" << *best->plan;
    LOG(INFO) << "cascades memo (OptimizeLogical):\n" << dump.str();
  }

  LogicalOptimizeResult out;
  out.plan = best->plan;
  out.depends_on_snapshot_proof = best->plan->DependsOnSnapshotProof();
  out.depends_on_clustered_order = best->plan->DependsOnClusteredOrder();
  out.order_is_measured = best->plan->OrderIsMeasured();
  out.search_incomplete = best->plan->SearchIncomplete();
  out.physical_tables_touched = std::move(physical_tables);
  out.explain_info = std::move(info);
  return out;
}

StatusOr<Plan> Optimizer::Optimize(const QueryData& input_query,
                                   TransactionContext& ctx,
                                   const OptimizerOptions& opts) {
  std::unordered_set<std::string> expr_rules_fired;
  const ScopedExpressionRuleTrace expr_trace(&expr_rules_fired);

  cascades::RuleContext rctx;
  rctx.transaction = &ctx;
  rctx.query = &input_query;
  const size_t blocking_ops = std::max<size_t>(
      1, (input_query.from_.size() > 1 ? input_query.from_.size() - 1 : 0) +
             (!input_query.grouping_keys_.empty() ? 1U : 0U) +
             (!input_query.order_expressions_.empty() ? 1U : 0U) +
             (input_query.distinct_ ? 1U : 0U));
  ApplyOptimizerOptionsToRuleContext(opts, blocking_ops, &rctx);

  std::set<Str> rel_ids;
  for (const Str& rel : input_query.from_) {
    if (!rel_ids.insert(rel).second) {
      return StatusError(StatusCode::kAmbiguousQuery,
                         "duplicate relation identity: " + rel);
    }
    const Schema* ls = nullptr;
    if (LookupNonTableSchema(input_query, rel, &ls, nullptr)) {
      continue;
    }
    const Str& phys = PhysName(input_query.aliases_, rel);
    ASSIGN_OR_RETURN(std::shared_ptr<Table>, tbl, ctx.GetTable(phys));
    ASSIGN_OR_RETURN(std::shared_ptr<TableStatistics>, st, ctx.GetStats(phys));
    RETURN_IF_FAIL(MaybeLoadFreshTlcsStats(*tbl, &st));
    rctx.tables.emplace(rel, std::move(tbl));
    rctx.statistics.emplace(rel, std::move(st));
  }
  bool trust_nn = false;
  Schema in_sc = BuildOptimizerInputSchema(input_query, rctx.tables, &trust_nn);

  // Strip filter-only NOT NULL inference from value contexts (SELECT/ORDER BY).
  Opt<ExpressionRuleSet> custom_vr;
  const ExpressionRuleSet* vr = &opts.expression_rules;
  if (rg::equal(opts.expression_rules.Rules(),
                ExpressionRuleSet::Default().Rules(), {}, &ExpressionRule::Name,
                &ExpressionRule::Name)) {
    vr = &DefaultValueContextRules();
  } else {
    custom_vr = opts.expression_rules.FilterValueContext();
    vr = &*custom_vr;
  }
  ExpressionRewriter val_rw(*vr);
  val_rw.set_schema(&in_sc, trust_nn);

  const bool prof =
      ::tinylamb::platform::GetEnv("TINYLAMB_PLAN_PROFILE") != nullptr;
  auto prof_t0 = std::chrono::steady_clock::now();
  const auto log_prof = [&](const char* label) {
    const auto now = std::chrono::steady_clock::now();
    if (prof) {
      LOG(INFO)
          << "plan-profile: " << label << "="
          << std::chrono::duration<double, std::milli>(now - prof_t0).count()
          << "ms";
    }
    prof_t0 = now;
  };
  std::vector<normalize::PassStats> rbo_stats;
  const auto record_rbo_stats =
      [&](const std::vector<normalize::PassStats>& stats) {
        for (const auto& ps : stats) {
          if (prof && ps.rewrites > 0) {
            LOG(INFO) << "plan-profile: rbo." << ps.name
                      << " rewrites=" << ps.rewrites
                      << " iters=" << ps.iterations
                      << " elapsed_us=" << ps.elapsed_us;
          }
          rbo_stats.push_back(ps);
        }
      };

  // Stage 1a: deterministic QueryData RBO PassManager (lazy copy-on-write so
  // unchanged queries do not clone `input_query`).
  struct Stage1aState {
    const QueryData* orig{nullptr};
    Opt<QueryData> owned{};
    bool order_shortened{false};
    bool used_snapshot_proof{false};
    [[nodiscard]] const QueryData& Get() const {
      return owned ? *owned : *orig;
    }
    QueryData& Mut() {
      if (!owned) {
        owned = *orig;
      }
      return *owned;
    }
  };
  const auto rw_bool = [&](const Expr& raw, bool simp) -> StatusOr<Expr> {
    if (!raw || rd::TreeContainsWindowCall(raw)) {
      return raw;
    }
    const ScopedActiveRewriteSchema guard(&in_sc, trust_nn);
    ExpressionRewriter rewriter(opts.expression_rules);
    rewriter.set_schema(&in_sc, trust_nn);
    ASSIGN_OR_RETURN(Expr, rw,
                     (rewriter.TryRewrite(raw, RewriteContext::kPredicate)));
    return simp ? SimplifyFilter(RewriteTypedArithmetic(rw, in_sc), in_sc) : rw;
  };
  Stage1aState s1a{.orig = &input_query};
  {
    normalize::PassManager<Stage1aState> pm;
    pm.AddPass(
        "scalar_and_filter_simplify",
        [&](Stage1aState& st) -> StatusOr<size_t> {
          const QueryData& cur = st.Get();
          if (cur.from_.empty()) {
            return size_t{0};
          }
          size_t rewrites = 0;
          if (cur.where_ && !rd::TreeContainsWindowCall(cur.where_)) {
            ASSIGN_OR_RETURN(Expr, rw1, rw_bool(cur.where_, false));
            ASSIGN_OR_RETURN(Expr, rw2, rw_bool(rw1, true));
            if (rd::ExpressionIdentity(rw2) !=
                rd::ExpressionIdentity(cur.where_)) {
              st.Mut().where_ = std::move(rw2);
              ++rewrites;
            }
          }
          const size_t n_oj = st.Get().outer_joins_.size();
          for (size_t i = 0; i < n_oj; ++i) {
            const Expr orig_on = st.Get().outer_joins_[i].on_condition;
            if (!orig_on || rd::TreeContainsWindowCall(orig_on)) {
              continue;
            }
            ASSIGN_OR_RETURN(Expr, rw, rw_bool(orig_on, true));
            if (rd::ExpressionIdentity(rw) != rd::ExpressionIdentity(orig_on)) {
              st.Mut().outer_joins_[i].on_condition = std::move(rw);
              ++rewrites;
            }
          }
          if (st.Get().join_tree_ != nullptr) {
            auto rw_node =
                [&](auto& self,
                    const std::shared_ptr<QueryData::JoinTreeNode>& n)
                -> StatusOr<std::shared_ptr<QueryData::JoinTreeNode>> {
              if (!n || (!n->left && !n->right) || !n->left || !n->right ||
                  n->join_kind > 4) {
                return n;
              }
              Expr new_on = n->on_condition;
              bool on_chg = false;
              if (new_on && !rd::TreeContainsWindowCall(new_on)) {
                ASSIGN_OR_RETURN(Expr, rw, rw_bool(new_on, true));
                if (rd::ExpressionIdentity(rw) !=
                    rd::ExpressionIdentity(new_on)) {
                  new_on = std::move(rw);
                  on_chg = true;
                  ++rewrites;
                }
              }
              using JtPtr = std::shared_ptr<QueryData::JoinTreeNode>;
              ASSIGN_OR_RETURN(JtPtr, nl, self(self, n->left));
              ASSIGN_OR_RETURN(JtPtr, nr, self(self, n->right));
              if (!on_chg && nl == n->left && nr == n->right) {
                return n;
              }
              auto cp = std::make_shared<QueryData::JoinTreeNode>(*n);
              cp->on_condition = std::move(new_on);
              cp->left = std::move(nl);
              cp->right = std::move(nr);
              return cp;
            };
            ASSIGN_OR_RETURN(std::shared_ptr<QueryData::JoinTreeNode>, nt,
                             rw_node(rw_node, st.Get().join_tree_));
            if (nt != st.Get().join_tree_) {
              st.Mut().join_tree_ = std::move(nt);
            }
          }
          return rewrites;
        });
    pm.AddPass("order_by_normalize", [&](Stage1aState& st) -> StatusOr<size_t> {
      return NormalizeOrderBy(st.Get(), rctx.tables, in_sc, val_rw, &st.owned,
                              &st.order_shortened);
    });
    pm.SetVerifier([](const Stage1aState& st) -> Status {
      const QueryData& qd = st.Get();
      if (!qd.order_ascending_.empty() &&
          qd.order_ascending_.size() > qd.order_expressions_.size()) {
        return StatusError(StatusCode::kRuntimeError,
                           "ORDER BY direction vector exceeds expressions");
      }
      if (!qd.order_nulls_first_.empty() &&
          qd.order_nulls_first_.size() > qd.order_expressions_.size()) {
        return StatusError(StatusCode::kRuntimeError,
                           "ORDER BY nulls-first vector exceeds expressions");
      }
      return Status::kSuccess;
    });
    auto pass_stats = pm.Run(s1a, /*max_rounds=*/4);
    RETURN_IF_FAIL(pass_stats.GetStatus());
    record_rbo_stats(pass_stats.Value());
  }
  const QueryData& q = s1a.Get();
  rctx.query = &q;

  ASSIGN_OR_RETURN(Nameds, exp_sel, (ExpandSelect(q, ctx)));
  for (Named& sel : exp_sel) {
    if (sel.expression && !rd::TreeContainsWindowCall(sel.expression)) {
      ASSIGN_OR_RETURN(Expr, rw, (val_rw.TryRewrite(sel.expression)));
      sel.expression = std::move(rw);
    }
  }

  std::vector<ExtractedWindow> win_specs;
  std::unordered_map<Str, size_t> win_dedup;
  size_t win_ctr = 0;
  const auto ext_win = [&](Expr* e) {
    if (!*e) {
      return true;
    }
    auto ext = ExtractWindowCalls(*e, &win_ctr, &win_dedup);
    if (!ext) {
      return false;
    }
    *e = std::move(ext->first);
    rg::move(ext->second, std::back_inserter(win_specs));
    return true;
  };
  Exprs eff_order = q.order_expressions_;
  Expr win_qual = q.qualify_;
  if (!rg::all_of(exp_sel, [&](Named& s) { return ext_win(&s.expression); }) ||
      !rg::all_of(eff_order, [&](Expr& o) { return ext_win(&o); }) ||
      !ext_win(&win_qual)) {
    return Status::kNotImplemented;
  }
  const bool has_win = !win_specs.empty();

  const bool has_agg = rg::any_of(exp_sel, [](const Named& i) {
    return rd::ContainsAggregate(i.expression);
  });
  if (has_agg && !rg::all_of(exp_sel, [](const Named& i) {
        return ContainsTag(i.expression, TT::kAggregateExp, true);
      })) {
    return Status::kNotImplemented;
  }

  if (q.from_.empty()) {
    return (has_agg || exp_sel.empty() || has_win)
               ? StatusOr<Plan>(Status::kNotImplemented)
               : OptimizeNoFrom(q, exp_sel, opts);
  }

  const ScopedActiveRewriteSchema schema_guard(&in_sc, trust_nn);
  for (Named& sel : exp_sel) {
    sel.expression = RewriteTypedArithmetic(sel.expression, in_sc);
  }
  for (Expr& ord : eff_order) {
    if (ord) {
      ord = RewriteTypedArithmetic(ord, in_sc);
    }
  }
  Expr pred = q.where_ ? q.where_ : True();

  const bool has_join_tree = q.join_tree_ != nullptr;
  const bool is_outer = !q.outer_joins_.empty() || has_join_tree;
  Exprs outer_ons;
  outer_ons.reserve(q.outer_joins_.size());
  for (const auto& edge : q.outer_joins_) {
    outer_ons.push_back(edge.on_condition);
  }
  std::unordered_map<const QueryData::JoinTreeNode*, Expr> join_tree_ons;
  if (has_join_tree) {
    if (has_agg || q.require_row_position_ || q.from_.size() < 2) {
      return Status::kNotImplemented;
    }
    auto rw_tree = [&](auto& self, const QueryData::JoinTreeNode& n) -> Status {
      if (!n.left && !n.right) {
        return n.from_index < q.from_.size() ? Status::kSuccess
                                             : Status::kInvalidArgument;
      }
      if (!n.left || !n.right || n.join_kind > 4) {
        return Status::kInvalidArgument;
      }
      if (n.join_kind <= 2 && !n.on_condition) {
        return Status::kNotImplemented;
      }
      if (n.on_condition) {
        if (rd::TreeContainsWindowCall(n.on_condition)) {
          return Status::kNotImplemented;
        }
        join_tree_ons.emplace(&n, n.on_condition);
      }
      RETURN_IF_FAIL(self(self, *n.left));
      return self(self, *n.right);
    };
    RETURN_IF_FAIL(rw_tree(rw_tree, *q.join_tree_));
  } else if (is_outer &&
             !SupportsOuterSlice(q, has_agg, pred, outer_ons, exp_sel)) {
    return Status::kNotImplemented;
  }
  if (has_win && (has_agg || q.require_row_position_ ||
                  rg::any_of(win_specs, [&](const ExtractedWindow& s) {
                    return rg::any_of(
                        s.call->TouchedColumns(), [&](const Col& col) {
                          return col.name != "*" && in_sc.Offset(col) < 0;
                        });
                  }))) {
    return Status::kNotImplemented;
  }

  Nameds proj_items = RewriteNotNullCounts(exp_sel, rctx.tables);
  bool hid_ord = false;
  const bool valid_ord =
      !q.order_expressions_.empty() &&
      q.order_expressions_.size() == q.order_ascending_.size();
  if (!has_agg && !q.distinct_ && valid_ord) {
    const auto covered = [&](const Expr& ord) {
      const auto tc = ord ? ord->TouchedColumns() : std::unordered_set<Col>{};
      return tc.empty() ||
             rg::any_of(proj_items,
                        [&](const Named& i) {
                          return !i.name.empty() && i.expression &&
                                 i.expression->ToString() == ord->ToString();
                        }) ||
             rg::all_of(tc, [&](const Col& col) {
               return rg::any_of(proj_items, [&](const Named& i) {
                 if (!i.name.empty()) {
                   const Col on(i.name);
                   return on == col || (col.schema.empty() &&
                                        IdentifierEquals(on.name, col.name));
                 }
                 return IsCol(i.expression) &&
                        IdentifierEquals(ColOf(i.expression).name, col.name) &&
                        (col.schema.empty() ||
                         ColOf(i.expression).schema.empty() ||
                         IdentifierEquals(ColOf(i.expression).schema,
                                          col.schema));
               });
             });
    };
    size_t idx = 0;
    for (const Expr& ord : eff_order) {
      if (!covered(ord)) {
        proj_items.emplace_back("$opt_order" + std::to_string(idx++), ord);
        hid_ord = true;
      }
    }
  }

  std::vector<DecorrSpec> decorrs;
  Expr eff_pred = pred;
  if (!is_outer && !q.limit_count_.has_value() && q.limit_offset_ == 0 &&
      tls_decorrelation_depth < kMaxDecorrelationDepth && !IsConst(pred)) {
    ScopeMaps outer_sc;
    for (const auto& [rel, tbl] : rctx.tables) {
      outer_sc.Add(rel, tbl->GetSchema());
    }
    for (const auto& [rel, dp] : q.derived_plans_) {
      if (dp) {
        outer_sc.Add(rel, dp->GetSchema());
      }
    }
    std::vector<std::pair<DecorrSpec, Expr>> cands;
    Exprs kept;
    for (const Expr& c : SplitConjuncts(pred)) {
      if (auto spec = TryDecorrelate(c, outer_sc, in_sc, q, ctx)) {
        if (rg::none_of(cands, [&](const auto& e) {
              return SameDecorr(e.first, *spec) ||
                     SamePrintedExpression(e.second, c);
            })) {
          cands.emplace_back(std::move(*spec), c);
        }
      } else {
        kept.push_back(c);
      }
    }
    for (auto& [spec, orig] : cands) {
      (void)orig;
      decorrs.push_back(std::move(spec));
    }
    if (!decorrs.empty()) {
      eff_pred = And(kept);
    }
  }

  bool any_query_expr = ExpressionContainsQuery(eff_pred);
  std::unordered_set<Col> touched = eff_pred->TouchedColumns();
  const auto touch = [&](const Expr& e) {
    if (e) {
      if (ExpressionContainsQuery(e)) {
        any_query_expr = true;
      }
      touched.merge(e->TouchedColumns());
    }
  };
  rg::for_each(q.grouping_keys_, touch);
  rg::for_each(outer_ons, touch);
  rg::for_each(eff_order, touch);
  rg::for_each(proj_items, [&](const Named& s) { touch(s.expression); });
  rg::for_each(win_specs, [&](const auto& s) { touch(s.call); });
  for (const auto& [_, smp] : q.samples_) {
    rg::for_each(smp.partition_by, touch);
  }
  for (const DecorrSpec& spec : decorrs) {
    rg::for_each(spec.outer_keys, touch);
    for (const Col& col : spec.extra_outer_cols) {
      touched.insert(col);
    }
  }
  for (const auto& [_, on_e] : join_tree_ons) {
    touch(on_e);
  }
  touch(win_qual);

  if (!any_query_expr) {
    for (const auto& [rel, tbl] : rctx.tables) {
      const Schema& sc = tbl->GetSchema();
      const Str phys{sc.Name()};
      Nameds proj;
      for (size_t i = 0; i < sc.ColumnCount(); ++i) {
        const Col& tc = sc.GetColumn(i).Name();
        if (rg::any_of(touched, [&](const Col& c) {
              return IdentifierEquals(tc.name, c.name) &&
                     (c.schema.empty() || IdentifierEquals(c.schema, rel) ||
                      IdentifierEquals(c.schema, phys));
            })) {
          proj.emplace_back(tc);
        }
      }
      rctx.scan_projections.emplace(rel, std::move(proj));
    }
  }

  const auto lifted = CollectLiftedLeaves(q);
  StrSet opaque;
  std::unordered_map<Str, double> rel_rows;
  for (const auto& lf : lifted) {
    opaque.insert(lf.alias);
    if (lf.rows) {
      rel_rows.emplace(lf.alias, *lf.rows);
    }
  }
  StrSet blocked = opaque;
  for (const auto& [rel, _] : q.samples_) {
    blocked.insert(rel);
  }

  const auto is_true = [](const Expr& c) {
    return IsConst(c) && ValOf(c).Truthy();
  };
  std::vector<cascades::ConjunctInfo> conjs;
  std::vector<std::pair<Str, Expr>> or_envelopes;
  bool need_root_sel = false;
  const Exprs pred_conjs = SplitConjuncts(eff_pred);
  // Build a schema-only view once so SafePlannerExpression can prove
  // single-table OR envelopes safe for VARCHAR/IN/NUMERIC as well as INT64/
  // DOUBLE/DATE without restoring `rels.size() == 1` to `need_root_sel`.
  std::unordered_map<Str, Schema> schemas;
  std::unordered_map<Str, std::vector<std::vector<Str>>> unique_keys;
  std::unordered_map<Str, std::vector<TableForeignKey>> foreign_keys;
  PopulateTableCatalogMetadata(rctx.tables, &schemas, &unique_keys,
                               &foreign_keys);
  for (const auto& [rel, der] : q.derived_plans_) {
    if (der != nullptr && der->NodeKind() == PlanKind::kRelationRename &&
        static_cast<const RelationRenamePlan*>(der.get())->IsSharedCte()) {
      schemas.emplace(rel, der->GetSchema());
    }
  }
  cascades::Memo memo;
  memo.SetGroupCap(opts.max_memo_groups);
  memo.SetTotalExpressionCap(opts.max_memo_exprs);
  memo.SetTableSchemas(schemas);
  const auto collect_or_envelopes = [&](const Exprs& list,
                                        const StrSet* allowed_rels) {
    for (const Expr& c : list) {
      if (!IsBin(c, BO::kOr) || ExpressionContainsQuery(c) ||
          !rd::SafePlannerExpression(memo, c)) {
        continue;
      }
      StrSet crels;
      if (!ConjunctRels(c, rctx.tables, opaque, &crels) || crels.size() < 2) {
        continue;
      }
      if (allowed_rels != nullptr && !rg::all_of(crels, [&](const Str& r) {
            return allowed_rels->contains(r);
          })) {
        continue;
      }
      const auto envs = rd::ExtractOrLocalEnvelopes(
          c,
          [&](const Expr& term) {
            return rd::SafePlannerExpression(memo, term);
          },
          [&](const Expr& term) -> Opt<Str> {
            StrSet trels;
            if (!ConjunctRels(term, rctx.tables, opaque, &trels) ||
                trels.size() != 1) {
              return nullopt;
            }
            const Str& rel = *trels.begin();
            if (blocked.contains(rel) ||
                (allowed_rels != nullptr && !allowed_rels->contains(rel))) {
              return nullopt;
            }
            return rel;
          });
      for (const auto& [rel, env] : envs) {
        const Str env_id = rd::ExpressionIdentity(env);
        const bool dup_conj = rg::any_of(conjs, [&](const auto& ci) {
          return ci.relations.size() == 1 && ci.relations[0] == rel &&
                 (rd::ExpressionIdentity(ci.conjunct) == env_id ||
                  rd::FilterImpliesEqOr(ci.conjunct, env));
        });
        const bool dup_env = rg::any_of(or_envelopes, [&](const auto& kv) {
          return kv.first == rel &&
                 (rd::ExpressionIdentity(kv.second) == env_id ||
                  rd::FilterImpliesEqOr(kv.second, env));
        });
        if (!dup_conj && !dup_env) {
          or_envelopes.emplace_back(rel, env);
        }
      }
    }
  };
  Expr root_sel_pred = eff_pred;
  {
    struct PlacementState {
      std::vector<StrSet> envelope_scopes{};
      bool invalid_on{false};
    } pstate;
    if (!is_outer) {
      const StrSet from_set(q.from_.begin(), q.from_.end());
      Exprs unpushed_where;
      for (const Expr& c : pred_conjs) {
        if (is_true(c)) {
          continue;
        }
        StrSet rels;
        const bool all_in_from =
            !ExpressionContainsQuery(c) &&
            ConjunctRels(c, rctx.tables, opaque, &rels) && !rels.empty() &&
            rg::all_of(rels,
                       [&](const Str& r) { return from_set.contains(r); });
        // Single-relation predicates on opaque/sampled leaves stay above the
        // leaf because their implementation rules do not read Group::filter.
        // Multi-relation predicates over q.from_ are placed on kJoin via
        // Memo::JoinConditionFor (and enforced by every join implementation
        // rule), so do not re-wrap them at the root and double-count
        // selectivity.
        if (!all_in_from || (rels.size() == 1 && TouchesAny(rels, blocked))) {
          unpushed_where.push_back(c);
          continue;
        }
        conjs.push_back({c, {rels.begin(), rels.end()}});
      }
      if (!unpushed_where.empty()) {
        need_root_sel = true;
        root_sel_pred = And(unpushed_where);
      }
    }
    normalize::PassManager<PlacementState> ppm;
    ppm.AddPass("outer_join_on_pushdown",
                [&](PlacementState& ps) -> StatusOr<size_t> {
                  if (!is_outer) {
                    return size_t{0};
                  }
                  Exprs unpushed_where;
                  const size_t rw = PushOuterJoinPredicates(
                      q, has_join_tree, pred_conjs, rctx.tables, opaque,
                      blocked, in_sc, &outer_ons, &join_tree_ons, &conjs,
                      &unpushed_where, &ps.envelope_scopes, &ps.invalid_on);
                  if (!unpushed_where.empty()) {
                    need_root_sel = true;
                    root_sel_pred = And(unpushed_where);
                  }
                  return rw;
                });
    ppm.AddPass(
        "disjunctive_envelope", [&](PlacementState& ps) -> StatusOr<size_t> {
          const size_t before_c = conjs.size();
          const size_t before_e = or_envelopes.size();
          if (!is_outer) {
            for (const CrossEq& eq :
                 InferCommonOrJoinEqs(pred_conjs, rctx.tables, blocked, memo)) {
              conjs.push_back(
                  {BinaryExpressionExp(ColumnValueExp(eq.left), BO::kEquals,
                                       ColumnValueExp(eq.right)),
                   {eq.left_rel, eq.right_rel}});
            }
            collect_or_envelopes(pred_conjs, nullptr);
          } else {
            for (const StrSet& scope : ps.envelope_scopes) {
              collect_or_envelopes(pred_conjs, &scope);
            }
          }
          return (conjs.size() - before_c) + (or_envelopes.size() - before_e);
        });
    auto pstats = ppm.Run(pstate, /*max_rounds=*/1);
    RETURN_IF_FAIL(pstats.GetStatus());
    if (pstate.invalid_on) {
      return Status::kNotImplemented;
    }
    record_rbo_stats(pstats.Value());
  }
  const bool custom_rel_rules =
      opts.relational_rules.Names() != cascades::RuleSet::Default().Names();
  if (custom_rel_rules) {
    need_root_sel = true;
    root_sel_pred = eff_pred;
  }
  std::unordered_map<Str, double> unfiltered_rows;
  unfiltered_rows.reserve(rctx.statistics.size());
  for (const auto& [rel, st] : rctx.statistics) {
    const Schema sc =
        BuildRelSchema(rctx.tables.at(rel)->GetSchema(), rel, true, nullptr);
    Exprs local;
    for (const auto& ci : conjs) {
      if (ci.relations.size() == 1 && ci.relations[0] == rel) {
        local.push_back(ci.conjunct);
      }
    }
    for (const auto& [erel, env] : or_envelopes) {
      if (erel == rel) {
        local.push_back(env);
      }
    }
    const double base_rows = static_cast<double>(st->LiveRows());
    unfiltered_rows.emplace(rel, base_rows);
    rel_rows.emplace(rel, local.empty()
                              ? base_rows
                              : plan_detail::EstimateLiveFilteredRows(
                                    *st, sc, CombineConjuncts(local)));
  }
  std::unordered_map<Str, double> col_ndvs = CollectMeasuredColumnNdvs(rctx);
  memo.SetRelationRows(std::move(rel_rows));
  memo.SetUnfilteredRelationRows(std::move(unfiltered_rows));
  memo.SetColumnNdvs(std::move(col_ndvs));
  memo.SetJoinCostBudget(rctx.operator_memory_budget_bytes,
                         ConfiguredJoinCostDop(rctx.effective_dop));
  log_prof("stats+schema+rewrites (pre memo.Build)");
  GroupId root = cascades::kInvalidGroup;
  if (!is_outer) {
    ASSIGN_OR_RETURN(GroupId, built_root, memo.TryBuild(q.from_, conjs));
    root = built_root;
  } else {
    ASSIGN_OR_RETURN(GroupId, unused, memo.TryBuild(q.from_, conjs));
    (void)unused;
    root = has_join_tree
               ? BuildJoinTree(memo, q, *q.join_tree_, join_tree_ons, nullptr)
               : BuildOuterChain(memo, q, outer_ons, nullptr);
  }
  // Merge extracted cross-table OR envelopes directly into base scan filters
  // (keeping memo.conjuncts_ aligned with the original WHERE conjuncts for
  // CeFeedbackCache kJoin keys and avoiding root-selection double counting).
  for (const auto& [rel, env] : or_envelopes) {
    if (memo.ContainsRelation({rel})) {
      (void)memo.MergeScanFilter(memo.EnsureGroup({rel}), env);
    }
  }
  for (const auto& lf : lifted) {
    if (lf.expr.operation != Op::kScan && memo.ContainsRelation({lf.alias})) {
      memo.AddExpression(memo.EnsureGroup({lf.alias}), lf.expr);
    }
  }
  if (!unique_keys.empty()) {
    memo.SetTableUniqueKeys(std::move(unique_keys));
  }
  if (!foreign_keys.empty()) {
    memo.SetTableForeignKeys(std::move(foreign_keys));
  }
  if (!is_outer && q.from_.size() >= 2) {
    if (auto cb = BuildDphypCardinalityCallback(memo, q.from_, conjs, rctx,
                                                !q.samples_.empty())) {
      memo.SetJoinCardinalityCallback(std::move(cb));
    }
  }

  if (!q.samples_.empty()) {
    root = BuildSampleRoot(memo, q, outer_ons, join_tree_ons, is_outer);
  } else if (!is_outer) {
    MarkProvenOneToOneJoins(q, ctx, memo, opts.allow_snapshot_proof_scans);
  }

  ASSIGN_OR_RETURN(normalize::LogicalTree, ltree,
                   normalize::ExportLogicalTreeFromMemo(memo, root));
  ltree.allow_strengthen_base_scans = q.samples_.empty() && !is_outer;
  Strs root_rels = q.from_;
  const auto wrap = [&](const Str& tag, LE e) {
    ltree.root = normalize::MakeUnaryLogicalNode(std::move(e),
                                                 std::move(ltree.root), tag);
  };
  Expr post_decorr_sel;
  Exprs usq_post_sel;
  bool any_usq_lowered = false;
  Opt<Schema> search_sc;
  if (need_root_sel && root_sel_pred &&
      ExpressionContainsQuery(root_sel_pred) && q.from_.size() >= 2 &&
      q.samples_.empty() && !q.require_row_position_ && !custom_rel_rules &&
      tls_decorrelation_depth < kMaxDecorrelationDepth &&
      !opts.disabled_rbo_passes.contains("apply_decorrelate") &&
      !opts.disabled_rbo_passes.contains("push_filter_through_ops") &&
      ltree.root != nullptr) {
    using NodePtr = std::unique_ptr<normalize::LogicalNode>;
    const auto count_leaf_occ = [&](auto&& self,
                                    const normalize::LogicalNode* n,
                                    std::string_view rel) -> size_t {
      if (n == nullptr) {
        return 0;
      }
      size_t cnt = (n->kids.empty() && n->relations.size() == 1 &&
                    n->relations[0] == rel)
                       ? 1
                       : 0;
      for (const NodePtr& k : n->kids) {
        cnt += self(self, k.get(), rel);
      }
      return cnt;
    };
    // The leaf filter drops rows before every operator on the path above it, so
    // (as in TryPushFilterOnce) each predicate it bypasses must be pure and
    // non-throwing. Joins this pass inserted carry a non-throwing `pre_filter`
    // over synthetic columns the memo does not know, so they are exempt.
    const auto bypassable = [&](const normalize::LogicalNode& n) {
      return !rd::HasPred(n.expr) || n.tag_hint.starts_with("usq_join:") ||
             rd::SafePlannerPushdownExpression(memo, *n.expr.predicate);
    };
    const auto find_preserved_leaf =
        [&](auto&& self, NodePtr& n, std::string_view rel, NodePtr** out_slot,
            size_t* matches) -> void {
      if (!n || n->sample_barrier || n->branch_local) {
        return;
      }
      const Op op = n->expr.operation;
      if (op == Op::kScan && n->kids.empty() && n->relations.size() == 1 &&
          n->relations[0] == rel) {
        *out_slot = &n;
        ++(*matches);
        return;
      }
      if (!bypassable(*n)) {
        return;
      }
      if (((op == Op::kJoin && n->expr.join_type == 0) ||
           op == Op::kCrossJoin) &&
          n->kids.size() == 2) {
        self(self, n->kids[0], rel, out_slot, matches);
        self(self, n->kids[1], rel, out_slot, matches);
        return;
      }
      if (op == Op::kOuterJoin && n->kids.size() == 2) {
        if (n->expr.join_type == 0) {
          self(self, n->kids[0], rel, out_slot, matches);
        } else if (n->expr.join_type == 1) {
          self(self, n->kids[1], rel, out_slot, matches);
        }
        return;
      }
      if ((op == Op::kSemiJoin || op == Op::kAntiJoin || op == Op::kApply) &&
          n->kids.size() == 2) {
        self(self, n->kids[0], rel, out_slot, matches);
        return;
      }
      if (op == Op::kSelection && n->kids.size() == 1) {
        self(self, n->kids[0], rel, out_slot, matches);
      }
    };
    const auto refresh_rels = [&](auto&& self, normalize::LogicalNode& cur,
                                  const normalize::LogicalNode* stop) -> bool {
      if (&cur == stop) {
        return true;
      }
      bool hit = false;
      for (NodePtr& k : cur.kids) {
        if (k && self(self, *k, stop)) {
          hit = true;
        }
      }
      if (hit) {
        Strs merged;
        for (const NodePtr& k : cur.kids) {
          merged = rd::UnionRels(merged, k->relations);
        }
        cur.relations = std::move(merged);
        cur.is_base_group = false;
      }
      return hit;
    };
    StrSet used_bare;
    for (size_t i = 0; i < in_sc.ColumnCount(); ++i) {
      used_bare.insert(AsciiToLower(in_sc.GetColumn(i).Name().name));
    }
    const auto alloc_bare = [&](const Str& prefix) -> Str {
      for (size_t n = 0;; ++n) {
        Str cand = prefix + (n == 0 ? "" : "_" + std::to_string(n));
        if (used_bare.insert(AsciiToLower(cand)).second) {
          return cand;
        }
      }
    };
    const auto rewrite_cols_by_fn = [&](const Expr& e, const auto& map_fn,
                                        bool* ok) -> Expr {
      auto walk = [&](auto&& self, const Expr& cur) -> Expr {
        if (!cur || !*ok) {
          return cur;
        }
        if (IsCol(cur)) {
          const Opt<Col> mapped = map_fn(ColOf(cur));
          if (!mapped) {
            *ok = false;
            return cur;
          }
          return *mapped == ColOf(cur) ? cur : ColumnValueExp(*mapped);
        }
        auto kids = ExpressionChildren(cur);
        bool changed = false;
        for (Expr& k : kids) {
          Expr nk = self(self, k);
          if (!*ok) {
            return cur;
          }
          if (nk != k) {
            k = std::move(nk);
            changed = true;
          }
        }
        return changed ? WithExpressionChildren(cur, std::move(kids)) : cur;
      };
      return walk(walk, e);
    };

    size_t usq_seq = 0;
    Exprs kept_root;
    const StrSet from_set(q.from_.begin(), q.from_.end());
    for (const Expr& c : SplitConjuncts(root_sel_pred)) {
      bool lowered = false;
      do {
        if (!c || c->Type() != TT::kBinaryExp) {
          break;
        }
        const auto& bin = c->AsBinaryExpression();
        const BO cmp_op = bin.Op();
        if (!IsRelationalComparison(cmp_op) || !bin.Left() || !bin.Right()) {
          break;
        }
        const bool q_right = bin.Right()->Type() == TT::kQueryExp &&
                             !ExpressionContainsQuery(bin.Left());
        const bool q_left = bin.Left()->Type() == TT::kQueryExp &&
                            !ExpressionContainsQuery(bin.Right());
        if (q_right == q_left) {
          break;
        }
        const Expr& outer_e = q_right ? bin.Left() : bin.Right();
        const auto& qe =
            (q_right ? bin.Right() : bin.Left())->AsQueryExpression();
        if (qe.Exists() || qe.Test() != nullptr || qe.ArrayResult() ||
            qe.Query() == nullptr || ContainsParameterSlot(outer_e) ||
            ContainsVolatileCall(outer_e) || rd::ContainsAggregate(outer_e) ||
            rd::TreeContainsWindowCall(outer_e)) {
          break;
        }
        StrSet orels;
        if (!ConjunctRels(outer_e, rctx.tables, opaque, &orels) ||
            orels.size() != 1) {
          break;
        }
        const Str target_rel = *orels.begin();
        if (!from_set.contains(target_rel) || blocked.contains(target_rel) ||
            !rctx.tables.contains(target_rel) ||
            rctx.tables.at(target_rel) == nullptr) {
          break;
        }
        const Schema& target_raw_sc = rctx.tables.at(target_rel)->GetSchema();
        const Str target_phys{target_raw_sc.Name()};
        const Schema target_sc =
            BuildRelSchema(target_raw_sc, target_rel, true, nullptr);
        bool outer_map_ok = true;
        const Expr q_outer_e = rewrite_cols_by_fn(
            outer_e,
            [&](const Col& col) -> Opt<Col> {
              if (col.name.empty() || col.name == "*") {
                return nullopt;
              }
              if (!col.schema.empty() &&
                  !IdentifierEquals(col.schema, target_rel) &&
                  !IdentifierEquals(col.schema, target_phys)) {
                return nullopt;
              }
              for (size_t i = 0; i < target_raw_sc.ColumnCount(); ++i) {
                const Str& cn = target_raw_sc.GetColumn(i).Name().name;
                if (IdentifierEquals(cn, col.name)) {
                  return Col(target_rel, cn);
                }
              }
              return nullopt;
            },
            &outer_map_ok);
        if (!outer_map_ok ||
            !SafeToReduceEvaluationCountWithSchema(q_outer_e, target_sc)) {
          break;
        }
        const SelectStatement& sub = *qe.Query();
        if (sub.SelectList().size() != 1 ||
            sub.SelectList()[0].expression == nullptr || sub.AsStruct() ||
            sub.Distinct() || !sub.DistinctOn().empty() ||
            !sub.GroupBy().empty() || sub.IsGroupAll() || sub.IsGroupByAll() ||
            !sub.GroupingSets().empty() || !sub.GroupingSetKeys().empty() ||
            sub.Having() != nullptr || sub.Qualify() != nullptr ||
            sub.HasLimit() || sub.Offset() != 0 || !sub.OrderBy().empty() ||
            !sub.WithQueries().empty() || !sub.UnionAll().empty() ||
            sub.GetSetOperationTree() != nullptr || sub.Sources().size() != 1) {
          break;
        }
        const SelectSource& src = sub.Sources()[0];
        if (src.table.empty() || src.query != nullptr ||
            src.unnest != nullptr || src.sample.has_value() ||
            src.vector_search.has_value() || src.is_lateral ||
            src.from_nested_join || !src.nested_sources.empty() ||
            !src.using_columns.empty() || src.join_condition != nullptr ||
            q.IsShadowedCte(src.table)) {
          break;
        }
        std::vector<ScopeMaps> allowed_scopes;
        if (StmtMayReferenceOutside(sub, &allowed_scopes, q, ctx, 0)) {
          break;
        }
        auto tbl_or = ctx.GetTable(src.table);
        auto st_or = tbl_or.HasValue()
                         ? ctx.GetStats(src.table)
                         : StatusOr<std::shared_ptr<TableStatistics>>(
                               tbl_or.GetStatus());
        if (!tbl_or.HasValue() || !tbl_or.Value() || !st_or.HasValue() ||
            !st_or.Value()) {
          break;
        }
        std::shared_ptr<Table> sub_tbl = std::move(tbl_or).MoveValue();
        std::shared_ptr<TableStatistics> sub_st = std::move(st_or).MoveValue();
        RETURN_IF_FAIL(MaybeLoadFreshTlcsStats(*sub_tbl, &sub_st));

        size_t usq_id = usq_seq;
        Str sub_rel;
        do {
          sub_rel = "$usq_" + std::to_string(usq_id++);
        } while (rctx.tables.contains(sub_rel) || schemas.contains(sub_rel) ||
                 memo.ContainsRelation({sub_rel}) ||
                 from_set.contains(sub_rel) ||
                 rg::find(root_rels, sub_rel) != root_rels.end());
        const Str src_alias = src.alias.empty() ? src.table : src.alias;
        const Schema& sub_raw_sc = sub_tbl->GetSchema();
        const Str sub_phys{sub_raw_sc.Name()};
        const Schema sub_sc =
            BuildRelSchema(sub_raw_sc, sub_rel, true, nullptr);
        const auto resolve_inner = [&](const Col& col) -> Opt<Col> {
          if (col.name.empty() || col.name == "*") {
            return nullopt;
          }
          if (!col.schema.empty() && !IdentifierEquals(col.schema, src_alias) &&
              !IdentifierEquals(col.schema, src.table) &&
              !IdentifierEquals(col.schema, sub_phys)) {
            return nullopt;
          }
          for (size_t i = 0; i < sub_raw_sc.ColumnCount(); ++i) {
            const Str& cn = sub_raw_sc.GetColumn(i).Name().name;
            if (IdentifierEquals(cn, col.name)) {
              return Col(sub_rel, cn);
            }
          }
          return nullopt;
        };

        Expr rw_where;
        if (sub.WhereClause() != nullptr) {
          const Expr& sw = sub.WhereClause();
          if (ExpressionContainsQuery(sw) || ContainsParameterSlot(sw) ||
              ContainsVolatileCall(sw) || rd::ContainsAggregate(sw) ||
              rd::TreeContainsWindowCall(sw)) {
            break;
          }
          bool w_ok = true;
          rw_where = rewrite_cols_by_fn(sw, resolve_inner, &w_ok);
          if (!w_ok || !rw_where) {
            break;
          }
          const ScopedActiveRewriteSchema sub_guard(&sub_sc, /*trust_nn=*/true);
          ExpressionRewriter sub_rw(opts.expression_rules);
          sub_rw.set_schema(&sub_sc, /*trust_nn=*/true);
          auto rwed = sub_rw.TryRewrite(rw_where, RewriteContext::kPredicate);
          if (!rwed.HasValue() || !rwed.Value() ||
              ExpressionContainsQuery(rwed.Value()) ||
              !SafeToReduceEvaluationCountWithSchema(rwed.Value(), sub_sc)) {
            break;
          }
          rw_where = std::move(rwed).MoveValue();
        }

        const Expr& sub_expr = sub.SelectList()[0].expression;
        if (ExpressionContainsQuery(sub_expr) ||
            ContainsParameterSlot(sub_expr) || ContainsVolatileCall(sub_expr) ||
            rd::ContainsAggregate(sub_expr) ||
            rd::TreeContainsWindowCall(sub_expr)) {
          break;
        }
        bool s_ok = true;
        const Expr rw_sub_expr =
            rewrite_cols_by_fn(sub_expr, resolve_inner, &s_ok);
        if (!s_ok || !rw_sub_expr) {
          break;
        }
        const auto touched_set = rw_sub_expr->TouchedColumns();
        if (touched_set.size() > 8) {
          break;
        }
        Cols touched_cols(touched_set.begin(), touched_set.end());
        rg::sort(touched_cols, [](const Col& a, const Col& b) {
          return a.ToString() < b.ToString();
        });
        if (count_leaf_occ(count_leaf_occ, ltree.root.get(), target_rel) != 1) {
          break;
        }
        NodePtr* target_slot = nullptr;
        size_t matches = 0;
        find_preserved_leaf(find_preserved_leaf, ltree.root, target_rel,
                            &target_slot, &matches);
        if (matches != 1 || target_slot == nullptr) {
          break;
        }

        Nameds agg_targets;
        agg_targets.reserve(touched_cols.size() + 1);
        std::unordered_map<Str, Col> lift_map;
        std::vector<Column> val_cols;
        val_cols.reserve(touched_cols.size());
        bool cols_resolved = true;
        for (size_t vi = 0; vi < touched_cols.size(); ++vi) {
          const Col& tc = touched_cols[vi];
          const int off = sub_sc.Offset(tc);
          if (off < 0 || std::cmp_greater_equal(off, sub_sc.ColumnCount())) {
            cols_resolved = false;
            break;
          }
          const Str val_alias = alloc_bare("$usq_v" + std::to_string(usq_id) +
                                           "_" + std::to_string(vi));
          agg_targets.emplace_back(
              val_alias, std::make_shared<AggregateExpression>(
                             AT::kAnyValue, ColumnValueExp(tc), false));
          lift_map.emplace(tc.ToString(), Col("", val_alias));
          val_cols.push_back(sub_sc.GetColumn(static_cast<size_t>(off))
                                 .Projected(Col("", val_alias)));
        }
        if (!cols_resolved) {
          break;
        }
        const Str cnt_alias = alloc_bare("$usq_c" + std::to_string(usq_id));
        agg_targets.emplace_back(
            cnt_alias,
            std::make_shared<AggregateExpression>(
                AT::kCount, ConstantValueExp(Value(int64_t{1})), false));

        bool lift_ok = true;
        const Expr lifted_sub_expr = rewrite_cols_by_fn(
            rw_sub_expr,
            [&](const Col& col) -> Opt<Col> {
              const auto it = lift_map.find(col.ToString());
              return it != lift_map.end() ? Opt<Col>(it->second) : nullopt;
            },
            &lift_ok);
        if (!lift_ok || !lifted_sub_expr) {
          break;
        }
        const Expr rewritten_c =
            q_right ? BinaryExpressionExp(q_outer_e, cmp_op, lifted_sub_expr)
                    : BinaryExpressionExp(lifted_sub_expr, cmp_op, q_outer_e);
        if (!IsPureScalarExpression(rewritten_c)) {
          break;
        }
        std::vector<Column> cmp_cols;
        cmp_cols.reserve(target_sc.ColumnCount() + val_cols.size());
        for (size_t i = 0; i < target_sc.ColumnCount(); ++i) {
          cmp_cols.push_back(target_sc.GetColumn(i));
        }
        cmp_cols.insert(cmp_cols.end(), val_cols.begin(), val_cols.end());
        const Schema cmp_sc("", std::move(cmp_cols));
        const bool cmp_safe =
            SafeToReduceEvaluationCountWithSchema(rewritten_c, cmp_sc);
        const bool sub_expr_is_col = IsCol(rw_sub_expr);

        const Expr cnt_ref = ColumnValueExp(Col("", cnt_alias));
        const Expr too_many = BinaryExpressionExp(
            cnt_ref, BO::kGreaterThan, ConstantValueExp(Value(int64_t{1})));
        const Expr err_expr = FunctionCallExp(
            "error", {ConstantValueExp(Value(
                         Str("Scalar subquery produced more than one row")))});
        Expr pre_filter;
        Expr post_filter;
        if (sub_expr_is_col && cmp_safe) {
          pre_filter = BinaryExpressionExp(too_many, BO::kOr, rewritten_c);
          post_filter = Expr(std::make_shared<CaseExpression>(
              std::vector<std::pair<Expr, Expr>>{{too_many, err_expr}},
              ConstantValueExp(Value(true))));
        } else {
          const Expr cnt_eq_1 = BinaryExpressionExp(
              cnt_ref, BO::kEquals, ConstantValueExp(Value(int64_t{1})));
          // For signed INT64 `col +/- const`, guard overflow explicitly and use
          // `safe_add`/`safe_subtract` instead of `iferror` so the leaf filter
          // stays pure and non-throwing without paying exception-trap overhead.
          Expr ovf_guard;
          Expr safe_cmp;
          if (!cmp_safe && lifted_sub_expr->Type() == TT::kBinaryExp &&
              val_cols.size() == 1 && val_cols[0].Type() == VT::kInt64 &&
              !val_cols[0].IsUnsigned() && !val_cols[0].IsBool()) {
            const auto& sb = lifted_sub_expr->AsBinaryExpression();
            if (sb.Op() == BO::kAdd || sb.Op() == BO::kSubtract) {
              const bool is_sub = sb.Op() == BO::kSubtract;
              const bool fwd = IsCol(sb.Left()) && IsConst(sb.Right());
              const bool rev =
                  !is_sub && IsConst(sb.Left()) && IsCol(sb.Right());
              if (fwd || rev) {
                const Expr& vref = fwd ? sb.Left() : sb.Right();
                const Expr& cref = fwd ? sb.Right() : sb.Left();
                const Value& cv = ValOf(cref);
                const Expr plain_cmp =
                    q_right ? BinaryExpressionExp(q_outer_e, cmp_op, vref)
                            : BinaryExpressionExp(vref, cmp_op, q_outer_e);
                if (!cv.IsNull() && cv.type == VT::kInt64 && !cv.IsUnsigned() &&
                    SafeToReduceEvaluationCountWithSchema(plain_cmp, cmp_sc)) {
                  const int64_t cv_i = cv.value.int_value;
                  constexpr int64_t kMinI = std::numeric_limits<int64_t>::min();
                  constexpr int64_t kMaxI = std::numeric_limits<int64_t>::max();
                  if (!is_sub) {
                    if (cv_i > 0) {
                      ovf_guard = BinaryExpressionExp(
                          vref, BO::kGreaterThan,
                          ConstantValueExp(Value(kMaxI - cv_i)));
                    } else if (cv_i < 0) {
                      ovf_guard = BinaryExpressionExp(
                          vref, BO::kLessThan,
                          ConstantValueExp(Value(kMinI - cv_i)));
                    }
                  } else {
                    if (cv_i > 0) {
                      ovf_guard = BinaryExpressionExp(
                          vref, BO::kLessThan,
                          ConstantValueExp(Value(kMinI + cv_i)));
                    } else if (cv_i < 0) {
                      ovf_guard = BinaryExpressionExp(
                          vref, BO::kGreaterThan,
                          ConstantValueExp(Value(kMaxI + cv_i)));
                    }
                  }
                  const Expr safe_val = FunctionCallExp(
                      is_sub ? "safe_subtract" : "safe_add", {vref, cref});
                  const Expr s_cmp =
                      q_right
                          ? BinaryExpressionExp(q_outer_e, cmp_op, safe_val)
                          : BinaryExpressionExp(safe_val, cmp_op, q_outer_e);
                  safe_cmp =
                      ovf_guard ? BinaryExpressionExp(ovf_guard, BO::kOr, s_cmp)
                                : s_cmp;
                }
              }
            }
          }
          const bool pure_safe_cmp = static_cast<bool>(safe_cmp) && !ovf_guard;
          if (!safe_cmp) {
            safe_cmp = cmp_safe
                           ? rewritten_c
                           : FunctionCallExp(
                                 "iferror",
                                 {rewritten_c, ConstantValueExp(Value(true))});
          }
          pre_filter = BinaryExpressionExp(
              too_many, BO::kOr,
              BinaryExpressionExp(cnt_eq_1, BO::kAnd, safe_cmp));
          if (ovf_guard) {
            const Expr cnt1_and_ovf =
                BinaryExpressionExp(cnt_eq_1, BO::kAnd, ovf_guard);
            post_filter = Expr(std::make_shared<CaseExpression>(
                std::vector<std::pair<Expr, Expr>>{
                    {too_many, err_expr},
                    {cnt1_and_ovf, rewritten_c},
                    {cnt_eq_1, ConstantValueExp(Value(true))}},
                ConstantValueExp(Value(false))));
          } else {
            const Expr post_arm = (cmp_safe || pure_safe_cmp)
                                      ? ConstantValueExp(Value(true))
                                      : rewritten_c;
            post_filter = Expr(std::make_shared<CaseExpression>(
                std::vector<std::pair<Expr, Expr>>{{too_many, err_expr},
                                                   {cnt_eq_1, post_arm}},
                ConstantValueExp(Value(false))));
          }
        }

        if (!memo.RegisterAuxRelation(sub_rel)) {
          break;
        }
        usq_seq = usq_id;
        if (!search_sc.has_value()) {
          search_sc = in_sc;
        }
        *search_sc = *search_sc + sub_sc;
        std::vector<Column> synth_cols = val_cols;
        synth_cols.emplace_back(Col("", cnt_alias), VT::kInt64);
        *search_sc = *search_sc + Schema("", std::move(synth_cols));
        schemas.emplace(sub_rel, sub_sc);
        rctx.tables.emplace(sub_rel, std::move(sub_tbl));
        rctx.statistics.emplace(sub_rel, std::move(sub_st));

        NodePtr sub_node = normalize::MakeLogicalNode(
            LE{.operation = Op::kScan, .table = sub_rel}, {}, {sub_rel},
            "usq_scan:" + std::to_string(usq_id));
        if (rw_where) {
          sub_node = normalize::MakeUnaryLogicalNode(
              LE{.operation = Op::kSelection, .predicate = rw_where},
              std::move(sub_node), "usq_sel:" + std::to_string(usq_id));
        }
        NodePtr agg_node = normalize::MakeUnaryLogicalNode(
            LE{.operation = Op::kAggregation,
               .target_list = std::move(agg_targets)},
            std::move(sub_node), "usq_agg:" + std::to_string(usq_id));
        const Strs joined_rels =
            rd::UnionRels((*target_slot)->relations, {sub_rel});
        std::vector<NodePtr> jkids;
        jkids.reserve(2);
        jkids.push_back(std::move(*target_slot));
        jkids.push_back(std::move(agg_node));
        NodePtr joined = normalize::MakeLogicalNode(
            LE{.operation = Op::kJoin, .predicate = pre_filter, .join_type = 0},
            std::move(jkids), joined_rels,
            "usq_join:" + std::to_string(usq_id));
        joined->is_base_group = false;
        const normalize::LogicalNode* joined_ptr = joined.get();
        *target_slot = std::move(joined);
        (void)refresh_rels(refresh_rels, *ltree.root, joined_ptr);
        root_rels = rd::UnionRels(root_rels, {sub_rel});
        usq_post_sel.push_back(std::move(post_filter));
        any_usq_lowered = true;
        lowered = true;
      } while (false);
      if (!lowered) {
        kept_root.push_back(c);
      }
    }
    if (any_usq_lowered) {
      memo.SetTableSchemas(schemas);
      if (kept_root.empty()) {
        need_root_sel = false;
        root_sel_pred.reset();
      } else {
        root_sel_pred = And(kept_root);
      }
      auto has_q = [](const Expr& e) {
        return e && ExpressionContainsQuery(e);
      };
      any_query_expr =
          has_q(root_sel_pred) || has_q(q.having_) || has_q(win_qual) ||
          rg::any_of(usq_post_sel, has_q) ||
          rg::any_of(q.grouping_keys_, has_q) || rg::any_of(outer_ons, has_q) ||
          rg::any_of(eff_order, has_q) ||
          rg::any_of(proj_items,
                     [&](const Named& s) { return has_q(s.expression); }) ||
          rg::any_of(win_specs, [&](const auto& s) { return has_q(s.call); }) ||
          rg::any_of(join_tree_ons,
                     [&](const auto& kv) { return has_q(kv.second); });
      for (const auto& [_, smp] : q.samples_) {
        if (rg::any_of(smp.partition_by, has_q)) {
          any_query_expr = true;
        }
      }
    }
  }
  if (need_root_sel && root_sel_pred) {
    if (decorrs.empty()) {
      wrap("selection",
           {.operation = Op::kSelection, .predicate = root_sel_pred});
    } else {
      // Evaluate non-raising decorrelated EXISTS/NOT EXISTS/IN applies before
      // residual query-bearing or potentially throwing WHERE conjuncts (such as
      // correlated scalar subqueries), matching logical_plan_builder's ordering
      // so R13 strict probe-side error preservation never raises on rows
      // eliminated by the semi/anti join.
      Exprs pre_sel;
      Exprs post_sel;
      for (const Expr& c : SplitConjuncts(root_sel_pred)) {
        if (ExpressionContainsQuery(c) || !rd::SafePlannerExpression(memo, c)) {
          post_sel.push_back(c);
        } else {
          pre_sel.push_back(c);
        }
      }
      if (!pre_sel.empty()) {
        wrap("selection",
             {.operation = Op::kSelection, .predicate = And(pre_sel)});
      }
      if (!post_sel.empty()) {
        post_decorr_sel = And(post_sel);
      }
    }
  }
  bool any_decorr_snapshot_proof = false;
  if (!decorrs.empty()) {
    const auto dec_depth = [](size_t* p) { --(*p); };
    std::unique_ptr<size_t, decltype(dec_depth)> depth_guard(
        &(++tls_decorrelation_depth), dec_depth);
    struct PreparedDecorr {
      DecorrSpec spec;
      Plan plan;
      Str sub_rel;
      std::unordered_map<Str, Col> inner_col_map;
      std::shared_ptr<Table> raw_table;
      std::shared_ptr<TableStatistics> raw_stats;
      Exprs raw_inner_conjs;
      double est_rows{0.0};
    };
    const auto rewrite_inner_cols =
        [](const Expr& e, const std::unordered_map<Str, Col>& cmap) -> Expr {
      auto walk = [&](auto& self, const Expr& cur) -> Expr {
        if (!cur) {
          return cur;
        }
        if (IsCol(cur)) {
          if (const auto it = cmap.find(ColOf(cur).ToString());
              it != cmap.end()) {
            return ColumnValueExp(it->second);
          }
          return cur;
        }
        auto kids = ExpressionChildren(cur);
        bool rchanged = false;
        for (Expr& k : kids) {
          Expr nk = self(self, k);
          if (nk != k) {
            k = std::move(nk);
            rchanged = true;
          }
        }
        return rchanged ? WithExpressionChildren(cur, std::move(kids)) : cur;
      };
      return walk(walk, e);
    };
    std::vector<PreparedDecorr> prepared;
    prepared.reserve(decorrs.size());
    for (size_t di = 0; di < decorrs.size(); ++di) {
      DecorrSpec& spec = decorrs[di];
      const Str sub_rel = "$sub_" + std::to_string(di);
      // Single-base-table decorrelated subqueries without HAVING emit raw
      // kScan (+ kSelection) subtrees directly in the same Memo instead of an
      // opaque kDerivedPlan fence so apply_decorrelate and physical rules see
      // the base table, indexes, and statistics directly.
      if (spec.inner_having == nullptr && spec.from.size() == 1 &&
          !rctx.tables.contains(sub_rel) &&
          rg::find(q.from_, spec.from[0]) == q.from_.end() &&
          rg::find(root_rels, spec.from[0]) == root_rels.end() &&
          !rg::any_of(spec.inner_conjs, ExpressionContainsQuery) &&
          !rg::any_of(spec.residual_conjs, ExpressionContainsQuery)) {
        const Str& rel = spec.from[0];
        const Str& phys = PhysName(spec.aliases, rel);
        auto tbl_or = ctx.GetTable(phys);
        auto st_or = tbl_or.HasValue()
                         ? ctx.GetStats(phys)
                         : StatusOr<std::shared_ptr<TableStatistics>>(
                               tbl_or.GetStatus());
        if (tbl_or.HasValue() && st_or.HasValue()) {
          std::shared_ptr<Table> tbl = std::move(tbl_or).MoveValue();
          std::shared_ptr<TableStatistics> st = std::move(st_or).MoveValue();
          RETURN_IF_FAIL(MaybeLoadFreshTlcsStats(*tbl, &st));
          std::unordered_map<Str, Col> inner_col_map;
          std::unordered_map<Str, Col> inner_only_col_map;
          const Schema& tsc = tbl->GetSchema();
          for (size_t ci = 0; ci < tsc.ColumnCount(); ++ci) {
            const Str& cname = tsc.GetColumn(ci).Name().name;
            const Col target(sub_rel, cname);
            inner_col_map.emplace(Col(rel, cname).ToString(), target);
            inner_only_col_map.emplace(Col(rel, cname).ToString(), target);
            inner_only_col_map.emplace(Col("", cname).ToString(), target);
          }
          const bool all_keys_mapped =
              rg::all_of(spec.inner_keys, [&](const Expr& ik) {
                return IsCol(ik) &&
                       inner_col_map.contains(ColOf(ik).ToString());
              });
          if (all_keys_mapped) {
            Exprs rw_inner;
            rw_inner.reserve(spec.inner_conjs.size());
            for (const Expr& ic : spec.inner_conjs) {
              rw_inner.push_back(rewrite_inner_cols(ic, inner_only_col_map));
            }
            const size_t live_rows = st->LiveRows();
            double est = static_cast<double>(live_rows);
            if (!rw_inner.empty()) {
              const Schema rel_sc = BuildRelSchema(tsc, sub_rel, true, nullptr);
              const Expr inner_pred = And(rw_inner);
              est = live_rows == st->Rows()
                        ? static_cast<double>(
                              st->Filter(rel_sc, inner_pred).Rows())
                        : plan_detail::EstimateLiveFilteredRows(*st, rel_sc,
                                                                inner_pred);
            }
            prepared.push_back(PreparedDecorr{
                .spec = std::move(spec),
                .plan = nullptr,
                .sub_rel = sub_rel,
                .inner_col_map = std::move(inner_col_map),
                .raw_table = std::move(tbl),
                .raw_stats = std::move(st),
                .raw_inner_conjs = std::move(rw_inner),
                .est_rows = est,
            });
            continue;
          }
        }
      }
      // Always qualify decorrelated subquery outputs under `$sub_N` so join
      // predicate qualifiers match `sub_g.relations` (enabling
      // push_semi_join_through_inner_join) and never collide with outer
      // relations or columns.
      QueryData iq;
      iq.from_ = spec.from;
      iq.aliases_ = spec.aliases;
      iq.where_ = And(spec.inner_conjs);
      iq.shadowed_cte_names_ = q.shadowed_cte_names_;
      Cols seen;
      std::unordered_map<Str, Col> inner_col_map;
      const auto add_inner_col = [&](const Col& col) {
        if (rg::find(seen, col) == seen.end()) {
          const Str alias =
              "$s" + std::to_string(di) + "_" + std::to_string(seen.size());
          seen.push_back(col);
          if (spec.inner_having != nullptr) {
            iq.select_.emplace_back(col);
          } else {
            iq.select_.emplace_back(alias, ColumnValueExp(col));
            inner_col_map.emplace(col.ToString(), Col(sub_rel, alias));
          }
        }
      };
      for (const Expr& ik : spec.inner_keys) {
        add_inner_col(ColOf(ik));
      }
      for (const Col& col : spec.extra_inner_cols) {
        add_inner_col(col);
      }
      if (spec.inner_having != nullptr) {
        const auto add_delim_cols = [&](const Expr& e) {
          if (!e) {
            return;
          }
          for (const Col& col : e->TouchedColumns()) {
            add_inner_col(col);
          }
        };
        for (const Expr& g : spec.inner_group_by) {
          add_delim_cols(g);
        }
        add_delim_cols(spec.inner_having);
      }
      ASSIGN_OR_RETURN(Plan, ip, Optimize(iq, ctx, opts));
      if (spec.inner_having != nullptr) {
        Nameds delim_aggs;
        std::function<Expr(const Expr&)> lift_aggs =
            [&](const Expr& e) -> Expr {
          if (!e) {
            return e;
          }
          if (e->Type() == TT::kAggregateExp) {
            const Str alias =
                "__delim_agg_" + std::to_string(delim_aggs.size());
            delim_aggs.emplace_back(alias, e);
            return ColumnValueExp(alias);
          }
          auto kids = ExpressionChildren(e);
          if (kids.empty()) {
            return e;
          }
          bool lchanged = false;
          for (Expr& k : kids) {
            Expr nk = lift_aggs(k);
            if (nk != k) {
              lchanged = true;
              k = std::move(nk);
            }
          }
          return lchanged ? WithExpressionChildren(e, std::move(kids)) : e;
        };
        Expr rewritten_having = lift_aggs(spec.inner_having);
        AggregatePayload payload;
        std::vector<Str> added_keys;
        StrSet used_knames;
        std::unordered_map<Str, Col> having_key_map;
        const auto add_group_key = [&](const Expr& k) {
          const Str printed = k->ToString();
          if (rg::find(added_keys, printed) == added_keys.end()) {
            added_keys.push_back(printed);
            Str kname =
                (IsCol(k) && !used_knames.contains(ColOf(k).name))
                    ? ColOf(k).name
                    : ("__delim_k_" + std::to_string(added_keys.size()));
            while (!used_knames.insert(kname).second) {
              kname += "_";
            }
            payload.group_keys.emplace_back(kname, k);
            if (IsCol(k)) {
              inner_col_map.emplace(ColOf(k).ToString(), Col(sub_rel, kname));
              if (kname != ColOf(k).name) {
                having_key_map.emplace(ColOf(k).ToString(), Col("", kname));
              }
            }
          }
        };
        for (const Expr& ik : spec.inner_keys) {
          add_group_key(ik);
        }
        for (const Expr& ig : spec.inner_group_by) {
          add_group_key(ig);
        }
        if (!having_key_map.empty() && rewritten_having) {
          auto remap_having = [&](auto& self, const Expr& cur) -> Expr {
            if (!cur || cur->Type() == TT::kAggregateExp ||
                cur->Type() == TT::kQueryExp) {
              return cur;
            }
            if (IsCol(cur)) {
              if (const auto it = having_key_map.find(ColOf(cur).ToString());
                  it != having_key_map.end()) {
                return ColumnValueExp(it->second);
              }
              return cur;
            }
            auto kids = ExpressionChildren(cur);
            bool hchanged = false;
            for (Expr& ch : kids) {
              Expr nc = self(self, ch);
              if (nc != ch) {
                ch = std::move(nc);
                hchanged = true;
              }
            }
            return hchanged ? WithExpressionChildren(cur, std::move(kids))
                            : cur;
          };
          rewritten_having = remap_having(remap_having, rewritten_having);
        }
        payload.aggregates = std::move(delim_aggs);
        payload.having = std::move(rewritten_having);
        payload.estimated_groups = std::max(1.0, ip->EmitRowCount() * 0.5);
        if (opts.operator_memory_budget_bytes > 0) {
          payload.memory.memory_budget_bytes =
              opts.operator_memory_budget_bytes;
        }
        ip = std::make_shared<HashAggregatePlan>(std::move(ip),
                                                 std::move(payload));
      }
      if (ip != nullptr && ip->DependsOnSnapshotProof()) {
        any_decorr_snapshot_proof = true;
      }
      ip = std::make_shared<RelationRenamePlan>(std::move(ip), sub_rel, "");
      prepared.push_back(PreparedDecorr{
          .spec = std::move(spec),
          .plan = std::move(ip),
          .sub_rel = sub_rel,
          .inner_col_map = std::move(inner_col_map),
          .raw_table = nullptr,
          .raw_stats = nullptr,
          .raw_inner_conjs = {},
          .est_rows = 0.0,
      });
      prepared.back().est_rows =
          static_cast<double>(prepared.back().plan->EmitRowCount());
    }
    rg::stable_sort(prepared, [](const auto& a, const auto& b) {
      return a.est_rows < b.est_rows;
    });
    if (!search_sc.has_value()) {
      search_sc = in_sc;
    }
    for (size_t pi = 0; pi < prepared.size(); ++pi) {
      auto& item = prepared[pi];
      if (!memo.RegisterAuxRelation(item.sub_rel)) {
        return Status::kNotImplemented;
      }
      std::unique_ptr<normalize::LogicalNode> sub_node;
      if (item.raw_table != nullptr) {
        Schema rel_sc = BuildRelSchema(item.raw_table->GetSchema(),
                                       item.sub_rel, true, nullptr);
        *search_sc = *search_sc + rel_sc;
        schemas.emplace(item.sub_rel, std::move(rel_sc));
        rctx.tables.emplace(item.sub_rel, std::move(item.raw_table));
        rctx.statistics.emplace(item.sub_rel, std::move(item.raw_stats));
        sub_node = normalize::MakeLogicalNode(
            LE{.operation = Op::kScan, .table = item.sub_rel}, {},
            {item.sub_rel}, "decorr_sub:" + std::to_string(pi));
        if (!item.raw_inner_conjs.empty()) {
          sub_node = normalize::MakeUnaryLogicalNode(
              LE{.operation = Op::kSelection,
                 .predicate = And(item.raw_inner_conjs)},
              std::move(sub_node), "decorr_sub_sel:" + std::to_string(pi));
        }
      } else {
        // Register `$sub_N`'s output schema (without PK/UNIQUE constraints,
        // since an inner join inside the subquery may duplicate key values) so
        // SafePlannerExpression / ExpressionCannotThrowForPlanner can verify
        // semi-join predicates during exploration.
        const Schema& psc = item.plan->GetSchema();
        std::vector<Column> scols;
        scols.reserve(psc.ColumnCount());
        for (size_t ci = 0; ci < psc.ColumnCount(); ++ci) {
          const Column& src_c = psc.GetColumn(ci);
          scols.push_back(
              src_c.Projected(src_c.Name()).WithNotNull(src_c.IsNotNull()));
        }
        Schema stripped("", std::move(scols));
        *search_sc = *search_sc + stripped;
        schemas.emplace(item.sub_rel, std::move(stripped));
        sub_node = normalize::MakeLogicalNode(
            LE{.operation = Op::kDerivedPlan, .derived_plan = item.plan}, {},
            {item.sub_rel}, "decorr_sub:" + std::to_string(pi));
      }
      Exprs join_preds;
      Cols corr_cols;
      for (size_t ki = 0;
           ki < item.spec.outer_keys.size() && ki < item.spec.inner_keys.size();
           ++ki) {
        corr_cols.push_back(ColOf(item.spec.outer_keys[ki]));
        const Expr ik =
            rewrite_inner_cols(item.spec.inner_keys[ki], item.inner_col_map);
        join_preds.push_back(
            BinaryExpressionExp(item.spec.outer_keys[ki], BO::kEquals, ik));
      }
      for (const Expr& rc : item.spec.residual_conjs) {
        join_preds.push_back(rewrite_inner_cols(rc, item.inner_col_map));
      }
      root_rels.push_back(item.sub_rel);
      const uint8_t apply_jt = static_cast<uint8_t>(item.spec.kind);
      std::vector<std::unique_ptr<normalize::LogicalNode>> apply_kids;
      apply_kids.reserve(2);
      apply_kids.push_back(std::move(ltree.root));
      apply_kids.push_back(std::move(sub_node));
      ltree.root = normalize::MakeLogicalNode(
          LE{.operation = Op::kApply,
             .predicate = join_preds.empty()
                              ? std::optional<Expr>(std::nullopt)
                              : std::optional<Expr>(And(join_preds)),
             .join_type = apply_jt,
             .correlated_columns = std::move(corr_cols)},
          std::move(apply_kids), root_rels,
          "decorr_apply:" + std::to_string(pi));
    }
    memo.SetTableSchemas(schemas);
  }
  if (!usq_post_sel.empty()) {
    if (post_decorr_sel) {
      usq_post_sel.insert(usq_post_sel.begin(), post_decorr_sel);
    }
    post_decorr_sel = And(usq_post_sel);
  }
  if (post_decorr_sel) {
    wrap("post_decorr_selection",
         {.operation = Op::kSelection, .predicate = post_decorr_sel});
  }
  {
    if (has_win) {
      Strs pord;
      std::unordered_map<Str, Nameds> tgts;
      std::unordered_map<Str, Exprs> pkeys;
      for (const ExtractedWindow& s : win_specs) {
        if (s.call->Type() != TT::kWindowFunctionExp) {
          return Status::kNotImplemented;
        }
        const auto& call = s.call->AsWindowFunctionCallExpression();
        Str sig = std::to_string(call.partition_by.size()) + ":";
        for (const Expr& k : call.partition_by) {
          sig += LenTag(ExprText(k));
        }
        if (!tgts.contains(sig)) {
          pord.push_back(sig);
          pkeys.emplace(sig, call.partition_by);
        }
        tgts[sig].emplace_back(s.output.name, s.call);
      }
      for (const Str& sig : pord) {
        wrap("window|" + sig, {.operation = Op::kWindow,
                               .target_list = std::move(tgts[sig]),
                               .partition_by = std::move(pkeys[sig])});
      }
    }
    if (win_qual) {
      wrap("qualify", {.operation = Op::kSelection, .predicate = win_qual});
    }
    if (!has_agg && q.having_) {
      wrap("having", {.operation = Op::kSelection, .predicate = q.having_});
    }
    wrap(has_agg ? "aggregation" : "projection",
         has_agg ? LE{.operation = Op::kAggregation,
                      .target_list = proj_items,
                      .grouping_sets = q.grouping_keys_}
                 : LE{.operation = Op::kProjection, .target_list = proj_items});
    if (has_agg && q.having_) {
      wrap("having", {.operation = Op::kSelection, .predicate = q.having_});
    }
    if (q.distinct_) {
      wrap("distinct", {.operation = Op::kDistinct});
    }
    if (valid_ord) {
      Nameds keys;
      for (const Expr& e : NormalizeOrdering(eff_order, proj_items)) {
        keys.emplace_back("", e);
      }
      const bool topn = q.limit_count_.has_value() && *q.limit_count_ != 0;
      LE ord{.operation = topn ? Op::kTopN : Op::kSort,
             .target_list = std::move(keys),
             .sort_ascending = q.order_ascending_,
             .sort_nulls_first = q.order_nulls_first_};
      if (topn) {
        ord.limit_count = q.limit_count_;
        ord.limit_offset = q.limit_offset_;
        ord.with_ties = q.with_ties_;
      }
      wrap(topn ? "topn" : "sort", std::move(ord));
    }
    if ((q.limit_count_.has_value() || q.limit_offset_ != 0) &&
        (!valid_ord || !q.limit_count_.has_value() || *q.limit_count_ == 0)) {
      wrap("limit", {.operation = Op::kLimit,
                     .limit_count = q.limit_count_,
                     .limit_offset = q.limit_offset_});
    }
  }
  auto make_rbo_opts = [&]() {
    normalize::RboOptions rbo_opts;
    rbo_opts.sample_safe = !q.samples_.empty();
    rbo_opts.disabled_passes = opts.disabled_rbo_passes;
    if (opts.allow_snapshot_proof_scans && q.samples_.empty() &&
        !q.require_row_position_) {
      rbo_opts.snapshot_fk_proof =
          [&](const Str& child_rel, const Str& child_col, const Str& parent_rel,
              const Str& parent_col) -> bool {
        const auto cit = rctx.tables.find(child_rel);
        const auto pit = rctx.tables.find(parent_rel);
        if (cit == rctx.tables.end() || pit == rctx.tables.end() ||
            cit->second == nullptr || pit->second == nullptr) {
          return false;
        }
        int p_off = 0;
        int c_off = 0;
        if (!CheckUniqueJoinPair(*pit->second, parent_col, *cit->second,
                                 child_col, &p_off, &c_off)) {
          return false;
        }
        const Str& c_phys = PhysName(q.aliases_, child_rel);
        const Str& p_phys = PhysName(q.aliases_, parent_rel);
        if (ProvenBySnapshot(*cit->second, c_off, c_phys, *pit->second, p_off,
                             p_phys, ctx, "join elimination")) {
          s1a.used_snapshot_proof = true;
          return true;
        }
        return false;
      };
      rbo_opts.snapshot_column_bounds = [&](const Str& rel, const Str& column)
          -> std::optional<normalize::SnapshotColumnBounds> {
        const auto it = rctx.tables.find(rel);
        if (it == rctx.tables.end() || it->second == nullptr) {
          return std::nullopt;
        }
        return SnapshotExactColumnBounds(ctx, *it->second,
                                         PhysName(q.aliases_, rel), column);
      };
      rbo_opts.note_snapshot_proof = [&]() { s1a.used_snapshot_proof = true; };
    }
    return rbo_opts;
  };
  {
    Opt<ScopedActiveRewriteSchema> rbo_schema_guard;
    if (search_sc.has_value()) {
      rbo_schema_guard.emplace(&*search_sc);
    }
    normalize::RboOptions rbo_opts = make_rbo_opts();
    ASSIGN_OR_RETURN(std::vector<normalize::PassStats>, s1b_stats,
                     normalize::NormalizeLogicalTree(ltree, rbo_opts));
    record_rbo_stats(s1b_stats);
  }
  {
    std::unordered_map<Str, std::vector<CheckConstraintCheck>> decoded_checks;
    for (const auto& [rel, tbl] : rctx.tables) {
      if (tbl != nullptr && !tbl->EnforcedCheckConstraints().empty()) {
        ASSIGN_OR_RETURN(std::vector<CheckConstraintCheck>, checks,
                         DecodeTableCheckConstraints(*tbl));
        if (!checks.empty()) {
          decoded_checks.emplace(rel, std::move(checks));
        }
      }
    }
    if (!decoded_checks.empty()) {
      ASSIGN_OR_RETURN(size_t, folded,
                       FoldCheckConstraintContradictions(
                           memo, &ltree.root, rctx.tables,
                           opts.expression_rules, decoded_checks));
      if (folded > 0) {
        Opt<ScopedActiveRewriteSchema> rbo_schema_guard;
        if (search_sc.has_value()) {
          rbo_schema_guard.emplace(&*search_sc);
        }
        normalize::RboOptions rbo_opts = make_rbo_opts();
        ASSIGN_OR_RETURN(std::vector<normalize::PassStats>, s1b_stats,
                         normalize::NormalizeLogicalTree(ltree, rbo_opts));
        record_rbo_stats(s1b_stats);
      }
    }
  }
  if (!any_query_expr && ltree.root != nullptr) {
    rctx.scan_projections.clear();
    cascades::PhysicalProperties scan_req;
    scan_req.require_row_position = q.require_row_position_;
    BuildLogicalScanProjections(*ltree.root, scan_req, rctx.tables,
                                &rctx.scan_projections,
                                /*zero_width_untouched=*/true);
  }
  ASSIGN_OR_RETURN(GroupId, imported_root,
                   normalize::ImportLogicalTreeIntoMemo(ltree, memo));
  root = imported_root;
  if ((is_outer || !decorrs.empty() || any_usq_lowered) &&
      ltree.root != nullptr && rctx.tables.size() >= 2) {
    Strs qd_base_rels;
    StrSet qd_base_rel_set;
    qd_base_rels.reserve(rctx.tables.size());
    for (const auto& [rel, tbl] : rctx.tables) {
      if (tbl != nullptr) {
        qd_base_rels.push_back(rel);
        qd_base_rel_set.insert(rel);
      }
    }
    rg::sort(qd_base_rels);
    StrSet qd_sampled_rels;
    for (const auto& [rel, _] : q.samples_) {
      qd_sampled_rels.insert(rel);
    }
    std::vector<LogicalPureInnerBlock> qd_pure_inner;
    CollectLogicalTreePureInnerBlocks(
        *ltree.root, memo, rctx.tables, qd_base_rel_set, qd_sampled_rels,
        ltree.allow_strengthen_base_scans, &qd_pure_inner);
    InstallDphypJoinCardinalityCallback(
        memo, *ltree.root, qd_base_rels, qd_base_rel_set, qd_sampled_rels,
        qd_pure_inner, rctx, !q.samples_.empty());
  }

  cascades::PhysicalProperties props;
  props.require_row_position = q.require_row_position_;
  props.wait_for_write_intent = q.wait_for_write_intent_;
  props.access_method = opts.access_method;
  if (valid_ord) {
    // Match kSort/kTopN's normalized output names (e.g. SELECT key AS __in_k
    // ORDER BY key) so root ordering_required and the Sort enforcer resolve
    // against the root output schema instead of a renamed source column.
    const Exprs norm_order =
        has_agg ? Exprs{} : NormalizeOrdering(eff_order, proj_items);
    const Exprs& prop_order =
        (!has_agg && norm_order.size() == q.order_expressions_.size())
            ? norm_order
            : q.order_expressions_;
    Cols ordering;
    std::vector<Str> sort_collations;
    for (size_t oi = 0; oi < q.order_expressions_.size(); ++oi) {
      const Expr& ord = q.order_expressions_[oi];
      const Expr& prop_ord = prop_order[oi];
      const ExpressionBase* key =
          CollationOfExpression(prop_ord) != Collation::kNone
              ? plan_detail::UnwrapCollateKey(prop_ord)
              : prop_ord.get();
      if (key == nullptr || key->Type() != TT::kColumnValue) {
        break;
      }
      const Col& kc = key->AsColumnValue().GetColumnName();
      if (has_agg && in_sc.Offset(kc) < 0) {
        // Synthetic post-aggregation output (e.g. $group_aggregate_k from
        // ANY_VALUE on a collated column): let kSort/kTopN resolve its
        // collation against AggregationPlan's output schema instead of
        // recording a binary default in props.ordering.
        break;
      }
      ordering.push_back(kc);
      sort_collations.emplace_back(
          CollationName(CollationOfOrdering({ord}, in_sc)));
    }
    if (ordering.size() == q.order_expressions_.size()) {
      props.ordering = std::move(ordering);
      props.sort_ascending = q.order_ascending_;
      props.sort_nulls_first = q.order_nulls_first_;
      props.sort_collations = std::move(sort_collations);
      props.collation =
          Str(CollationName(CollationOfOrdering(q.order_expressions_, in_sc)));
      props.ordering_required = (!q.limit_count_.has_value() && !hid_ord);
    }
  }
  if (q.limit_count_.has_value()) {
    constexpr size_t kMax = std::numeric_limits<size_t>::max();
    props.limit_hint = *q.limit_count_ == 0
                           ? size_t{0}
                           : (q.limit_offset_ > kMax - *q.limit_count_
                                  ? kMax
                                  : q.limit_offset_ + *q.limit_count_);
  }

  log_prof("memo.Build");
  const cascades::ImplementationRuleSet* impl = &DefaultImplementationRules();
  cascades::ImplementationRuleSet custom_impl;
  if (!opts.disabled_implementation_rules.empty() ||
      !opts.extra_implementation_rules.empty()) {
    custom_impl = DefaultImplementationRules();
    rg::for_each(opts.disabled_implementation_rules,
                 [&](const Str& d) { custom_impl.Remove(d); });
    rg::for_each(opts.extra_implementation_rules,
                 [&](const auto& ex) { custom_impl.Add(ex); });
    impl = &custom_impl;
  }
  const cascades::RuleSet* active_rules = &opts.relational_rules;
  cascades::RuleSet custom_rules;
  if (!q.samples_.empty()) {
    custom_rules = BuildSampleSafeRuleSet(*active_rules);
    active_rules = &custom_rules;
  }
  if (!opts.matview_candidates.empty() && !q.require_row_position_) {
    custom_rules = AttachMatViewRule(*active_rules, &opts.matview_candidates);
    active_rules = &custom_rules;
  }
  cascades::SearchEngine search(std::move(memo), *active_rules);
  search.SetStepBudget(opts.search_step_budget);
  rctx.implementation_rules = impl;
  Opt<ScopedActiveRewriteSchema> search_schema_guard;
  if (search_sc.has_value()) {
    search_schema_guard.emplace(&*search_sc);
  }
  auto best = search.Optimize(root, props, *impl, rctx);
  log_prof("search.Optimize");
  // A deadline can stop Cascades before it finds any implementation.
  RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  if (!best) {
    RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
    return Status::kNotImplemented;
  }
  if (best->plan != nullptr) {
    Strs names = SortedAppliedRules(search);
    for (const auto& ps : rbo_stats) {
      if (ps.rewrites > 0) {
        names.push_back("rbo:" + ps.name);
      }
    }
    for (const std::string& er : expr_rules_fired) {
      names.push_back("expr:" + er);
    }
    rg::sort(names);
    const auto dup = rg::unique(names);
    names.erase(dup.begin(), dup.end());
    PlanExplainInfo info = best->plan->ExplainInfo();
    info.applied_rules.clear();
    for (size_t i = 0; i < names.size(); ++i) {
      info.applied_rules += (i > 0 ? "," : "") + names[i];
    }
    best->plan->SetExplainInfo(std::move(info));
    auto any_snapshot_proof = [](const Plan& root_plan) {
      std::vector<const PlanBase*> st;
      if (root_plan != nullptr) {
        st.push_back(root_plan.get());
      }
      while (!st.empty()) {
        const PlanBase* cur = st.back();
        st.pop_back();
        if (cur->DependsOnSnapshotProof()) {
          return true;
        }
        for (const PlanBase* ch : cur->PlanChildren()) {
          if (ch != nullptr) {
            st.push_back(ch);
          }
        }
      }
      return false;
    };
    if (search.GetMemo().HasSnapshotProof() || any_decorr_snapshot_proof ||
        s1a.used_snapshot_proof || any_snapshot_proof(best->plan)) {
      best->plan->MarkDependsOnSnapshotProof();
    }
    if (s1a.order_shortened && !input_query.order_expressions_.empty() &&
        input_query.order_expressions_.size() ==
            input_query.order_ascending_.size()) {
      const bool delivered =
          q.order_expressions_.empty() ||
          best->plan->IsOrderedBy(q.order_expressions_, q.order_ascending_,
                                  q.order_nulls_first_) ||
          best->plan->IsOrderedBy(NormalizeOrdering(eff_order, proj_items),
                                  q.order_ascending_, q.order_nulls_first_);
      if (delivered) {
        best->plan->SetProvenOrder(input_query.order_expressions_,
                                   input_query.order_ascending_,
                                   input_query.order_nulls_first_);
      }
    }
  }

  if (!has_agg) {
    const Schema& act = best->plan->GetSchema();
    bool same = proj_items.size() == act.ColumnCount();
    for (size_t i = 0; same && i < proj_items.size(); ++i) {
      const Named& it = proj_items[i];
      const Col& an = act.GetColumn(i).Name();
      if (!it.name.empty()) {
        same = an == Col(it.name);
      } else {
        const int off =
            IsCol(it.expression) ? act.Offset(ColOf(it.expression)) : -1;
        same = off >= 0 && act.GetColumn(static_cast<size_t>(off)).Name() == an;
      }
    }
    if (!same) {
      Plan proj = std::make_shared<ProjectionPlan>(best->plan, proj_items);
      const Schema& psc = proj->GetSchema();
      bool exact = psc.ColumnCount() == act.ColumnCount();
      for (size_t i = 0; exact && i < psc.ColumnCount(); ++i) {
        exact = psc.GetColumn(i).Name() == act.GetColumn(i).Name();
      }
      if (!exact) {
        WrapPlan(best->plan, std::move(proj));
      }
    }
  }

  if (!has_agg && hid_ord) {
    // Trim positionally so already-evaluated SELECT expressions do not rerun.
    const Schema& csc = best->plan->GetSchema();
    Nameds trim;
    for (size_t i = 0; i < exp_sel.size() && i < csc.ColumnCount(); ++i) {
      trim.emplace_back(exp_sel[i].name,
                        ColumnValueExp(csc.GetColumn(i).Name()));
    }
    WrapPlan(best->plan, std::make_shared<ProjectionPlan>(best->plan, trim));
  }

  if (opts.dump_memo) {
    std::ostringstream dump;
    search.GetMemo().Dump(dump);
    dump << "applied rules:";
    for (const Str& name : SortedAppliedRules(search)) {
      dump << ' ' << name;
    }
    dump << (search.BudgetExhausted()
                 ? "\n[exploration budget exhausted: best-so-far plan]"
                 : "")
         << (search.ExploreLimitReached()
                 ? "\n[exploration worklist limit reached: best-so-far plan]"
                 : "")
         << "\nchosen plan:\n"
         << *best->plan;
    LOG(INFO) << "cascades memo:\n" << dump.str();
  }
  return best->plan;
}

}  // namespace tinylamb
