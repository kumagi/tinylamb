/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/plan_memo_fuzzer_oracle.hpp"

#include <algorithm>
#include <exception>
#include <unordered_set>
#include <utility>

#include "common/value_type.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/expression.hpp"
#include "type/column.hpp"
#include "type/constraint.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

using BO = BinaryOperation;
using LE = cascades::LogicalExpression;
using Op = cascades::LogicalOperator;
using UO = UnaryOperation;

Expression ColEq(const std::string& l, const std::string& r) {
  return BinaryExpressionExp(ColumnValueExp(l), BO::kEquals, ColumnValueExp(r));
}

Expression ColInt(const std::string& c, BO op, int64_t v) {
  return BinaryExpressionExp(ColumnValueExp(c), op, ConstantValueExp(Value(v)));
}

std::string PredText(const std::optional<Expression>& p) {
  return (!p.has_value() || !(*p)) ? "<null>" : (*p)->ToString();
}

bool BitsPartition(const plan_ir::RelBitSet& parent,
                   const plan_ir::RelBitSet& l, const plan_ir::RelBitSet& r) {
  return !l.Empty() && !r.Empty() && l.Disjoint(r) && l.Union(r) == parent;
}

void FillRandomGraph(std::mt19937& rng, int min_r, int max_r, int max_c,
                     bool complex, std::vector<std::string>* rels,
                     std::vector<cascades::ConjunctInfo>* conjs) {
  const int span = std::max(1, max_r - min_r + 1);
  const int n = min_r + static_cast<int>(rng() % static_cast<uint32_t>(span));
  for (int i = 0; i < n; ++i) {
    rels->push_back("t" + std::to_string(i));
  }
  const int nc = static_cast<int>(rng() % static_cast<uint32_t>(max_c + 1));
  for (int i = 0; i < nc; ++i) {
    if (n >= 2 && rng() % 2 == 0) {
      const size_t li = static_cast<size_t>(rng()) % rels->size();
      size_t ri = static_cast<size_t>(rng()) % (rels->size() - 1);
      if (ri >= li) {
        ++ri;
      }
      const char* lc = complex ? ((rng() % 2 == 0) ? ".c0" : ".c1") : ".c0";
      const char* rc = complex ? ((rng() % 2 == 0) ? ".c3" : ".c1") : ".c0";
      const std::string& l = (*rels)[li];
      const std::string& r = (*rels)[ri];
      conjs->push_back({ColEq(l + lc, r + rc), {l, r}});
      continue;
    }
    const std::string& rel = (*rels)[static_cast<size_t>(rng()) % rels->size()];
    Expression pred;
    if (!complex) {
      pred = ColInt(rel + (i % 2 == 0 ? ".c0" : ".c1"), BO::kEquals,
                    static_cast<int64_t>(rng() % 3));
    } else if (const uint32_t k = rng() % 4; k < 2) {
      pred = k == 0 ? ColInt(rel + ".c1", BO::kEquals,
                             static_cast<int64_t>(rng() % 5))
                    : ColInt(rel + ".c0", BO::kGreaterThan, 0);
    } else {
      pred = UnaryExpressionExp(ColumnValueExp(rel + (k == 2 ? ".c2" : ".c3")),
                                k == 2 ? UO::kIsNotNull : UO::kIsNull);
    }
    conjs->push_back({std::move(pred), {rel}});
  }
}

std::string JoinCsv(const std::vector<std::string>& items) {
  std::string out;
  for (size_t i = 0; i < items.size(); ++i) {
    out += (i > 0 ? "," : "") + items[i];
  }
  return out;
}

std::string Describe(const GeneratedJoinGraph& g) {
  std::string out = "relations{" + JoinCsv(g.relations) + "} conjuncts{";
  for (size_t i = 0; i < g.conjuncts.size(); ++i) {
    out += (i > 0 ? ";" : "") + g.conjuncts[i].conjunct->ToString() + " over[" +
           JoinCsv(g.conjuncts[i].relations) + "]";
  }
  return out + "}";
}

struct ExploreStats {
  size_t roots{0};
  size_t groups{0};
  bool degraded{false};
  std::string err;
};

template <typename Builder>
ExploreStats RunExplore(Builder&& build, const cascades::RuleSet& rules,
                        std::optional<size_t> cap, bool check) {
  cascades::Memo memo = cap ? cascades::Memo(*cap) : cascades::Memo();
  const cascades::GroupId root = build(memo);
  cascades::SearchEngine search(std::move(memo), rules);
  search.ExploreForTest(root);
  const auto& m = search.GetMemo();
  return {.roots = m.ExpressionCount(root),
          .groups = m.GroupCount(),
          .degraded = m.Degraded(),
          .err = check ? CheckMemoInvariants(m, false) : std::string{}};
}

template <typename Builder>
std::string CheckOracle(Builder&& build, size_t n_rels,
                        const std::string& where, std::optional<size_t> cap,
                        bool check_fresh, bool strict_mono) {
  {
    cascades::Memo memo = cap ? cascades::Memo(*cap) : cascades::Memo();
    cascades::GroupId root = 0;
    try {
      root = build(memo);
    } catch (const std::exception& e) {
      return "build threw for " + where + ": " + e.what();
    }
    if (auto err = CheckMemoInvariants(memo, check_fresh); !err.empty()) {
      return "fresh-build invariant failed for " + where + ": " + err;
    }
    if (memo.Get(root).relations.size() != n_rels) {
      return "root covers wrong relation set for " + where;
    }
  }
  const auto& defs = cascades::RuleSet::Default();
  const ExploreStats a = RunExplore(build, defs, cap, true);
  if (!a.err.empty() || a.roots == 0) {
    return (a.err.empty()
                ? "explore left root empty for " + where
                : "post-explore invariant failed for " + where + ": " + a.err);
  }
  const ExploreStats b = RunExplore(build, defs, cap, false);
  if (b.roots != a.roots || b.groups != a.groups) {
    return "determinism failed for " + where;
  }
  cascades::RuleSet reduced = defs;
  reduced.Remove("join_associativity_left");
  reduced.Remove("join_associativity_right");
  const ExploreStats r = RunExplore(build, reduced, cap, strict_mono);
  if (strict_mono) {
    if (!r.err.empty()) {
      return "subset-explore invariant failed for " + where + ": " + r.err;
    }
    if (!a.degraded && !r.degraded && r.roots > a.roots) {
      return "rule-subset monotonicity failed for " + where;
    }
  } else if (r.roots == 0 || (r.roots == 1 && a.roots > 1)) {
    return "reduced rule set collapsed for " + where;
  }
  return "";
}

}  // namespace

GeneratedJoinGraph GenerateJoinGraph(std::mt19937& rng,
                                     const PlanMemoGenConfig& config) {
  GeneratedJoinGraph g;
  FillRandomGraph(rng, config.min_relations, config.max_relations,
                  config.max_conjuncts, false, &g.relations, &g.conjuncts);
  return g;
}

std::string CheckMemoInvariants(const cascades::Memo& memo,
                                bool check_conjunct_attachment) {
  for (size_t id = 0; id < memo.GroupCount(); ++id) {
    const auto& g = memo.Get(id);
    const std::string gid = "group " + std::to_string(id);
    const std::unordered_set<std::string> seen(g.relations.begin(),
                                               g.relations.end());
    if (g.relations.empty() || seen.size() != g.relations.size()) {
      return gid + (g.relations.empty() ? " has no relations"
                                        : " has duplicate relations");
    }
    if (!memo.ContainsRelation(g.relations)) {
      return gid + " references relations outside the join graph";
    }
    if (g.rel_bits != memo.RelBits(g.relations)) {
      return gid + " rel_bits mismatch";
    }
    std::unordered_set<std::string> fps;
    for (const LE& e : g.expressions) {
      if (const std::string fp = e.Fingerprint(); !fps.insert(fp).second) {
        std::string msg = gid;
        msg += " has duplicate expression fingerprint: ";
        msg += fp;
        return msg;
      }
      for (cascades::GroupId ch : e.children) {
        if (ch >= memo.GroupCount()) {
          return gid + " references unknown child group " + std::to_string(ch);
        }
      }
      switch (e.operation) {
        case Op::kScan:
          if (!e.children.empty() || g.relations.size() != 1) {
            return "scan in " + gid + " has invalid arity or relation count";
          }
          break;
        case Op::kJoin:
        case Op::kCrossJoin:
        case Op::kOuterJoin:
        case Op::kSemiJoin:
        case Op::kAntiJoin: {
          const bool semi =
              e.operation == Op::kSemiJoin || e.operation == Op::kAntiJoin;
          const std::string tag =
              (semi ? "semi/anti join in " : "join in ") + gid;
          if (e.children.size() != 2) {
            return tag + " must have two children";
          }
          const auto& lg = memo.Get(e.children[0]);
          const auto& rg = memo.Get(e.children[1]);
          const plan_ir::RelBitSet& l = lg.rel_bits;
          const plan_ir::RelBitSet& r = rg.rel_bits;
          if (semi) {
            if (l.Empty() || r.Empty()) {
              return tag + " has an empty " + (l.Empty() ? "left" : "right") +
                     " relation set";
            }
            if (l == g.rel_bits ? l.Intersects(r)
                                : !BitsPartition(g.rel_bits, l, r)) {
              return tag + " does not match parent relation set";
            }
          } else if (!BitsPartition(g.rel_bits, l, r)) {
            return tag + " does not partition the parent relation set";
          } else if (check_conjunct_attachment && e.operation == Op::kJoin) {
            const std::string want = PredText(memo.JoinConditionFor(lg, rg));
            if (PredText(e.predicate) != want) {
              std::string msg = tag;
              msg += " condition diverges: got ";
              msg += PredText(e.predicate);
              msg += " want ";
              msg += want;
              return msg;
            }
          }
          break;
        }
        default:
          if (e.children.size() == 1 &&
              memo.Get(e.children[0]).rel_bits != g.rel_bits) {
            return "unary operator in " + gid + " changes the relation set";
          }
          break;
      }
    }
    if (check_conjunct_attachment && g.relations.size() == 1 && g.tag.empty()) {
      const std::string want = PredText(memo.ScanFilterFor(g));
      if (PredText(g.filter) != want) {
        std::string msg = "scan filter in ";
        msg += gid;
        msg += " diverges: got ";
        msg += PredText(g.filter);
        msg += " want ";
        msg += want;
        return msg;
      }
    }
  }
  return "";
}

std::string CheckExploreEquivalence(const GeneratedJoinGraph& graph) {
  return CheckOracle(
      [&](cascades::Memo& m) {
        return m.Build(graph.relations, graph.conjuncts);
      },
      graph.relations.size(), Describe(graph), std::nullopt, true, false);
}

GeneratedJoinGraph ShrinkJoinGraph(const GeneratedJoinGraph& graph) {
  return ShrinkJoinGraph(graph, [](const GeneratedJoinGraph& c) {
    return !CheckExploreEquivalence(c).empty();
  });
}

GeneratedJoinGraph ShrinkJoinGraph(const GeneratedJoinGraph& graph,
                                   const GraphMismatchPredicate& is_mismatch) {
  if (!is_mismatch(graph)) {
    return graph;
  }
  GeneratedJoinGraph cur = graph;
  auto try_step = [&](GeneratedJoinGraph cand, size_t* i) {
    if (is_mismatch(cand)) {
      cur = std::move(cand);
    } else {
      ++(*i);
    }
  };
  for (size_t i = 0; i < cur.conjuncts.size();) {
    GeneratedJoinGraph cand = cur;
    cand.conjuncts.erase(cand.conjuncts.begin() + static_cast<ptrdiff_t>(i));
    try_step(std::move(cand), &i);
  }
  for (size_t i = 0; i < cur.relations.size() && cur.relations.size() > 2;) {
    GeneratedJoinGraph cand = cur;
    const std::string dropped = cand.relations[i];
    cand.relations.erase(cand.relations.begin() + static_cast<ptrdiff_t>(i));
    std::erase_if(cand.conjuncts, [&](const cascades::ConjunctInfo& ci) {
      return std::ranges::find(ci.relations, dropped) != ci.relations.end();
    });
    try_step(std::move(cand), &i);
  }
  return cur;
}

GeneratedComplexMemo GenerateComplexMemo(std::mt19937& rng,
                                         const ComplexMemoGenConfig& config) {
  GeneratedComplexMemo gen;
  FillRandomGraph(rng, config.min_relations, config.max_relations,
                  config.max_conjuncts, true, &gen.relations, &gen.conjuncts);
  for (const std::string& rel : gen.relations) {
    using C = Constraint;
    gen.schemas.emplace(
        rel, Schema(rel, {Column("c0", ValueType::kInt64, C(C::kPrimaryKey)),
                          Column("c1", ValueType::kInt64, C(C::kUnique)),
                          Column("c2", ValueType::kInt64, C(C::kNotNull)),
                          Column("c3", ValueType::kInt64, C(C::kNothing))}));
  }
  const int depth =
      1 + static_cast<int>(rng() % static_cast<uint32_t>(
                                       std::max(1, config.max_operator_depth)));
  std::vector<int> ops(static_cast<size_t>(depth));
  gen.description =
      "relations{" + std::to_string(gen.relations.size()) + "} ops[";
  for (int& op : ops) {
    op = static_cast<int>(rng() % 9);
    gen.description += std::to_string(op) + ",";
  }
  const bool outer_root = gen.relations.size() >= 2 && rng() % 3 == 0;
  const auto outer_type = static_cast<uint8_t>(rng() % 3);
  gen.description += "] outer_root=" + std::to_string(outer_root ? 1 : 0);

  gen.builder = [rels = gen.relations, conjs = gen.conjuncts,
                 schemas = gen.schemas, ops = std::move(ops), outer_root,
                 outer_type](cascades::Memo& memo) -> cascades::GroupId {
    memo.SetTableSchemas(schemas);
    cascades::GroupId cur = memo.Build(rels, conjs);
    if (outer_root && rels.size() >= 2) {
      const auto lg = memo.EnsureGroup({rels[0]});
      const auto rg = memo.EnsureGroup({rels.begin() + 1, rels.end()});
      cur = memo.EnsureDerivedGroup(rels, "root_outer_join");
      memo.AddExpression(
          cur, LE{.operation = Op::kOuterJoin,
                  .children = {lg, rg},
                  .predicate = ColEq(rels[0] + ".c0", rels[1] + ".c3"),
                  .join_type = outer_type});
    }
    const std::string c0 = rels[0] + ".c0", c1 = rels[0] + ".c1";
    int step = 0;
    for (int op : ops) {
      const std::string tag = "op_" + std::to_string(step++) + "_";
      auto push = [&](const char* suffix, LE e) {
        e.children = {cur};
        cur = memo.EnsureDerivedGroup(rels, tag + suffix);
        memo.AddExpression(cur, std::move(e));
      };
      switch (op) {
        case 0:
          push("selection",
               {.operation = Op::kSelection,
                .predicate = (rels.size() >= 2 && step % 2 == 0)
                                 ? BinaryExpressionExp(
                                       ColInt(c1, BO::kEquals, 1), BO::kOr,
                                       ColInt(rels[1] + ".c1", BO::kEquals, 2))
                                 : ColInt(c1, BO::kGreaterThan, 0)});
          break;
        case 1:
          push("projection",
               {.operation = Op::kProjection,
                .target_list = {NamedExpression(c0), NamedExpression(c1)}});
          break;
        case 2:
          push("aggregation",
               {.operation = Op::kAggregation,
                .target_list = {
                    NamedExpression(c0),
                    NamedExpression(
                        "cnt", AggregateExpressionExp(AggregationType::kCount,
                                                      ColumnValueExp(c1)))},
                .grouping_sets = {ColumnValueExp(c0)}});
          break;
        case 3:
          push("distinct", {.operation = Op::kDistinct});
          break;
        case 4:
        case 7: {
          LE e{.operation = op == 4 ? Op::kSort : Op::kTopN,
               .target_list = {NamedExpression(c0)},
               .sort_ascending = {true},
               .sort_nulls_first = {std::nullopt}};
          if (op == 7) {
            e.limit_count = 5;
          }
          push(op == 4 ? "sort" : "topn", std::move(e));
          break;
        }
        case 5:
          push("limit", {.operation = Op::kLimit, .limit_count = 5});
          break;
        case 6:
          push("window", {.operation = Op::kWindow,
                          .partition_by = {ColumnValueExp(c0)}});
          break;
        default:
          push("unnest", {.operation = Op::kUnnest, .unnest_alias = "elem"});
          break;
      }
    }
    return cur;
  };
  return gen;
}

std::string CheckComplexMemoEquivalence(const GeneratedComplexMemo& gen) {
  return CheckOracle(gen.builder, gen.relations.size(), gen.description, 128,
                     false, true);
}

}  // namespace tinylamb
