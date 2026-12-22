// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include "plan/distribution.hpp"

#include <algorithm>
#include <cmath>
#include <limits>
#include <map>
#include <ostream>

#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "plan/cascades.hpp"
#include "table/table_statistics.hpp"

namespace tinylamb::cascades {
namespace {
using D = Distribution;
using Alternatives = std::vector<PlanAlternative>;

struct Delivery {
  Motion motion{Motion::kLocal};
  double bytes{}, cost{};
};
// The coordinator consumes these physical nodes before local execution.
// Their schema is the distribution key; payload columns contribute width.
class DistributedPlan final : public PlanBase {
 public:
  DistributedPlan(const DistributedInput& in, size_t key_domain, D delivered)
      : schema_(in.alias, {Column(in.key, in.key_type)}),
        stats_(plan_detail::MakeSchemaStats(schema_,
                                            static_cast<size_t>(in.rows))),
        domain(key_domain),
        data(in),
        distribution(delivered) {}
  PlanKind NodeKind() const noexcept override { return PlanKind::kOther; }
  const Table* ScanSource() const override { return nullptr; }
  const Schema& GetSchema() const override { return schema_; }
  const TableStatistics& GetStats() const override { return stats_; }
  size_t AccessRowCount() const override { return stats_.Rows(); }
  size_t EmitRowCount() const override { return stats_.Rows(); }
  [[nodiscard]] std::vector<const PlanBase*> PlanChildren() const override {
    std::vector<const PlanBase*> out;
    for (const Plan& c : children) {
      if (c != nullptr) {
        out.push_back(c.get());
      }
    }
    return out;
  }
  std::string ToString() const override { return choice.rule; }
  void Dump(std::ostream& out, int indent) const override {
    out << std::string(indent, ' ') << ToString();
  }

 private:
  Schema schema_;
  TableStatistics stats_;

 public:
  size_t domain;
  DistributedInput data;
  Delivery delivery;
  size_t edge{}, scan_index{}, factors{};
  std::vector<ColumnName> grouping;
  std::vector<AggregateOperand> folds;
  double logical_rows{};
  std::array<Plan, 2> children{};
  D distribution;
  ExchangeChoice choice;
};

using PP = PhysicalProperties;
struct Cut {
  size_t index;
  bool reverse;
};

// Only connected splits of the bound inner-join tree have an implementation.
std::optional<Cut> Crossing(const Memo& m, const LogicalExpression& e,
                            const DistributedStage& stage) {
  const auto& left = m.Get(e.children[0]).relations;
  const auto& right = m.Get(e.children[1]).relations;
  auto has = [&](const auto& side, size_t i) {
    return std::ranges::find(side, stage.inputs[i].alias) != side.end();
  };
  std::optional<Cut> result;
  for (size_t i = 0; i < stage.edges.size(); ++i) {
    const auto& edge = stage.edges[i];
    bool reverse = has(left, edge.right) && has(right, edge.left);
    if (!reverse && !(has(left, edge.left) && has(right, edge.right))) continue;
    if (result) return std::nullopt;
    result = Cut{i, reverse};
  }
  return result;
}

// A node carries its natural layout and the exchange requested by its
// consumer. Charge that exchange exactly once, as part of the child's cost.
std::optional<Delivery> Deliver(const DistributedStage& stage,
                                const DistributedInput& in, size_t domain,
                                const PP& req) {
  const double n = stage.ranks;
  const bool replicated = in.placement == D::kReplicated;
  auto move = [&](Motion motion, double copies, double streams) {
    double bytes = copies * in.rows * in.row_bytes;
    return Delivery{motion, bytes, bytes + streams * stage.stream_cost};
  };
  switch (req.distribution) {
    case D::kAny:
      break;
    case D::kSingle:
      if (!replicated && in.placement != D::kSingle)
        return move(Motion::kGather, (n - 1) / n, n - 1);
      break;
    case D::kPartitioned:
      if (replicated || in.placement == D::kSingle ||
          (req.distribution_key &&
           (in.placement != D::kHash || domain != req.distribution_key)))
        return std::nullopt;
      break;
    case D::kHash:
      if (replicated || !in.hashable) return std::nullopt;
      if (in.placement != D::kHash || domain != req.distribution_key)
        return move(Motion::kShuffle, (n - 1) / n, n * (n - 1));
      break;
    case D::kReplicated:
      if (!replicated) {
        if (n == 1 || !stage.broadcast_budget ||
            in.rows * in.row_bytes >
                static_cast<double>(stage.broadcast_budget))
          return std::nullopt;
        return move(Motion::kBroadcast, n - 1,
                    in.placement == D::kSingle ? n - 1 : n * (n - 1));
      }
      break;
  }
  return Delivery{};
}

// For a connected inner-join subtree S only the columns on its cut and
// the aggregate operands in S remain observable. Equal live tuples have
// identical matches in every possible continuation. Keep existing count
// factors as additional keys: multiplying counts or evaluating SUM before
// a later join rejects a tuple could raise an otherwise unobservable error.
struct Grouping {
  std::vector<ColumnName> keys;
  std::vector<AggregateOperand> folds;
  double cost{};
};

Grouping GroupBeforeExchange(const Group& group, const DistributedStage& stage,
                             size_t domain, DistributedInput& data,
                             size_t factors) {
  std::map<ColumnName, double> keys;
  auto inside = [&](const std::string& alias) {
    return std::ranges::find(group.relations, alias) != group.relations.end();
  };
  bool local = data.placement == D::kSingle || data.placement == D::kReplicated;
  for (const auto& e : stage.edges) {
    const auto& l = stage.inputs[e.left];
    const auto& r = stage.inputs[e.right];
    const bool left = inside(l.alias);
    if (left == inside(r.alias)) continue;
    ColumnName col = left ? ColumnName(l.alias, e.left_key)
                          : ColumnName(r.alias, e.right_key);
    double ndv = left ? e.left_ndv : e.right_ndv;
    if (!ndv) ndv = std::sqrt(left ? l.rows : r.rows);
    keys.emplace(std::move(col), ndv);
    local |= data.placement == D::kHash && domain == e.domain;
  }
  // An idempotent state may replace a column only when no other consumer
  // (including an equality on the cut) needs its individual values.
  std::map<ColumnName, AggregateOperand> folds;
  for (const auto& op : *stage.aggregate_operands) {
    if (!inside(op.column.schema) || keys.contains(op.column)) continue;
    if (op.use == AggregateUse::kMin || op.use == AggregateUse::kMax) {
      auto [it, added] = folds.emplace(op.column, op);
      if (added || it->second.use == op.use) continue;
    }
    folds.erase(op.column);
    keys.emplace(op.column, op.ndv ? op.ndv : data.rows);
  }
  Grouping result;
  for (const auto& [name, op] : folds) result.folds.push_back(op);
  double groups = local ? 1 : stage.ranks;
  for (const auto& [key, ndv] : keys) {
    result.keys.push_back(key);
    groups = std::min(data.rows, groups * std::max(1., ndv));
  }
  // Counts are separate axes, not logical payload. Discount the expected
  // collapse when earlier grouping can introduce different counts.
  groups = std::min(data.rows, groups * (1 + factors));
  const double workers =
      data.placement == D::kPartitioned || data.placement == D::kHash
          ? stage.ranks
          : 1;
  const double width = 8. * (keys.size() + folds.size() + 1 + factors);
  const double spill = EstimateMemorySpillCost(
      OperatorCostKind::kHashJoin, groups / workers,
      {.max_memory_bytes =
           static_cast<double>(DefaultPlannerOperatorMemoryBudgetBytes()),
       .row_size_bytes = width + 96});
  result.cost = stage.row_cost * ((data.rows + groups) / workers + spill) +
                stage.stream_cost;
  data.rows = groups;
  data.row_bytes = width;
  data.build_row_bytes =
      width + 96 + 32. * (keys.size() + folds.size() + 1 + factors);
  return result;
}

Alternatives Scan(GroupId id, const Memo& memo, const Bindings&,
                  const LogicalExpression& expr, const std::vector<BestPlan>&,
                  const PP& req, const RuleContext& ctx) {
  const auto& stage = *ctx.distribution;
  auto it =
      std::ranges::find(stage.inputs, expr.table, &DistributedInput::alias);
  if (it == stage.inputs.end()) return {};
  size_t index = it - stage.inputs.begin(), domain = 0;
  auto input = *it;
  input.rows = stage.estimates[static_cast<size_t>(req.transfer)].rows[index];
  // All layouts have the same row count and width. Use a matching one
  // whenever the parent requests a particular equality class.
  if (input.placement != D::kReplicated && input.placement != D::kSingle) {
    for (const auto& edge : stage.edges) {
      if (edge.left != index && edge.right != index) continue;
      const auto& key = edge.left == index ? edge.left_key : edge.right_key;
      if ((it->placement == D::kHash && it->key == key) ||
          std::ranges::find(it->hash_keys, key) != it->hash_keys.end()) {
        input.placement = D::kHash;
        input.key = key;
        domain = edge.domain;
        if (domain == req.distribution_key) break;
      }
    }
  }
  input.hash_keys.clear();
  double logical = input.rows;
  Grouping grouping;
  if (req.bag == BagForm::kGrouped)
    grouping = GroupBeforeExchange(memo.Get(id), stage, domain, input, 0);
  auto delivery = Deliver(stage, input, domain, req);
  if (!delivery) return {};
  auto plan =
      std::make_shared<DistributedPlan>(input, domain, req.distribution);
  plan->logical_rows = logical;
  plan->grouping = std::move(grouping.keys);
  plan->folds = std::move(grouping.folds);
  plan->factors = !plan->grouping.empty();
  plan->scan_index = index;
  plan->choice.transfer = req.transfer;
  plan->delivery = *delivery;
  plan->delivery.cost += grouping.cost;
  return {{.plan = plan,
           .local_cost = plan->delivery.cost,
           .estimated_rows = input.rows}};
}

Alternatives Join(GroupId id, const Memo& m, const Bindings&,
                  const LogicalExpression& expr,
                  const std::vector<BestPlan>& children, const PP& req,
                  const RuleContext& ctx) {
  const auto& stage = *ctx.distribution;
  auto cut = Crossing(m, expr, stage);
  if (!cut) return {};
  const auto& edge = stage.edges[cut->index];
  // Orient motions by the original equality, independent of memo commutation.
  const auto& a =
      static_cast<const DistributedPlan&>(*children[cut->reverse].plan);
  const auto& b =
      static_cast<const DistributedPlan&>(*children[!cut->reverse].plan);
  bool gather = a.distribution == D::kSingle,
       shuffle = a.distribution == D::kHash;
  const auto& l = a.data;
  const auto& r = b.data;
  size_t build =
      gather || shuffle
          ? (l.rows * l.build_row_bytes <= r.rows * r.build_row_bytes ? 0 : 1)
          : (a.distribution == D::kReplicated ? 0 : 1);
  const auto& probe = build ? a : b;
  const auto& small = build ? r : l;
  double workers = gather ? 1 : stage.ranks;
  double build_rows = small.rows / (gather || shuffle ? workers : 1);
  double spill = EstimateMemorySpillCost(
      OperatorCostKind::kHashJoin, build_rows,
      {.max_memory_bytes =
           static_cast<double>(DefaultPlannerOperatorMemoryBudgetBytes()),
       .row_size_bytes = small.build_row_bytes});
  auto output = probe.data;
  output.placement = gather    ? D::kSingle
                     : shuffle ? D::kHash
                               : probe.data.placement;
  // Use one selectivity for both the logical bag and its encoding.
  const double distinct = std::max(std::min(edge.left_ndv, a.logical_rows),
                                   std::min(edge.right_ndv, b.logical_rows));
  const double denominator = std::max(
      1., distinct ? distinct : std::min(a.logical_rows, b.logical_rows));
  auto joined = [&](double x, double y) {
    return std::min(0x1p53, x * y / denominator);
  };
  const double logical = joined(a.logical_rows, b.logical_rows);
  output.rows = joined(l.rows, r.rows);
  output.row_bytes = l.row_bytes + r.row_bytes;
  output.build_row_bytes = l.build_row_bytes + r.build_row_bytes;
  size_t domain = shuffle ? edge.domain : gather ? 0 : probe.domain;
  Grouping grouping;
  if (req.bag == BagForm::kGrouped)
    grouping = GroupBeforeExchange(m.Get(id), stage, domain, output,
                                   a.factors + b.factors);
  auto delivery = Deliver(stage, output, domain, req);
  if (!delivery) return {};
  auto plan =
      std::make_shared<DistributedPlan>(output, domain, req.distribution);
  plan->delivery = *delivery;
  plan->delivery.cost += grouping.cost;
  plan->logical_rows = logical;
  plan->grouping = std::move(grouping.keys);
  plan->folds = std::move(grouping.folds);
  plan->factors = a.factors + b.factors + !plan->grouping.empty();
  auto& choice = plan->choice;
  choice.output = output.placement;
  choice.build = build;
  choice.motion = {a.delivery.motion, b.delivery.motion};
  choice.group_by = {a.grouping, b.grouping};
  choice.folds = {a.folds, b.folds};
  choice.network_bytes = a.delivery.bytes + b.delivery.bytes;
  choice.rule = gather ? "gather" : shuffle ? "shuffle" : "broadcast";
  if (!gather && choice.motion[0] == Motion::kLocal &&
      choice.motion[1] == Motion::kLocal)
    choice.rule = "colocated";
  double work =
      (probe.data.rows / workers + build_rows + spill) * stage.row_cost;
  choice.transfer = a.choice.transfer;
  if (req.distribution == D::kAny) {
    const auto& transfer =
        stage.estimates[static_cast<size_t>(choice.transfer)];
    work += transfer.cost;
    if ((a.factors || b.factors) && stage.aggregate_operands &&
        std::ranges::any_of(*stage.aggregate_operands, [](const auto& op) {
          return op.use == AggregateUse::kSum;
        }))
      work += logical / workers * stage.row_cost;
    choice.network_bytes += transfer.bytes;
  }
  plan->edge = cut->index;
  plan->children = {children[0].plan, children[1].plan};
  Alternatives alternatives;
  auto emit = [&](std::shared_ptr<DistributedPlan> node, Reduction reduction,
                  double bytes, double extra) {
    node->choice.reduction = reduction;
    node->choice.network_bytes += bytes;
    node->choice.cost = work + extra + a.delivery.cost + b.delivery.cost;
    alternatives.push_back(
        {.plan = node,
         .local_cost = work + extra + delivery->cost + grouping.cost,
         .estimated_rows = output.rows});
  };
  if (!stage.aggregates || req.distribution != D::kAny) {
    emit(plan, Reduction::kNone, 0, 0);
  } else if (gather) {
    emit(plan, Reduction::kFinal, 0, output.rows * stage.row_cost);
  } else {
    // Carry either joined rows or one mergeable state per rank to the root.
    // Both alternatives compete with a join performed entirely on rank 0.
    double setup = (workers - 1) * stage.stream_cost;
    double states = (workers - 1) * stage.aggregates * 8;
    double raw = output.rows * output.row_bytes * (workers - 1) / workers;
    auto partial =
        std::make_shared<DistributedPlan>(output, domain, req.distribution);
    partial->edge = plan->edge;
    partial->children = plan->children;
    partial->choice = choice;
    emit(partial, Reduction::kPartial, states,
         states + setup + (output.rows / workers + workers) * stage.row_cost);
    emit(plan, Reduction::kFinal, raw,
         raw + setup + output.rows * stage.row_cost);
  }
  return alternatives;
}
// Cost a complete reduction, including any second exchange of local winners.
// Only the binder decides which algebraic rewrites are legal.
Alternatives Reduce(GroupId, const Memo&, const Bindings&,
                    const LogicalExpression&,
                    const std::vector<BestPlan>& children, const PP&,
                    const RuleContext& ctx) {
  const auto& stage = *ctx.distribution;
  const auto& in =
      static_cast<const DistributedPlan&>(*children.front().plan).data;
  const auto& spec = stage.reduction;
  const double n = stage.ranks, rows = in.rows,
               k = static_cast<double>(spec.prefix);
  const double groups = spec.groups, states = std::min(rows, n * groups);
  const double winners = std::min(groups, n * k);
  const double cpu = stage.row_cost;
  auto order = [&](double count) {
    return k ? count * std::log2(1 + std::min(k, count)) * cpu / 4 : 0.;
  };
  Alternatives result;
  auto add = [&](Reduction kind, Motion motion, const char* rule, double bytes,
                 double streams, double work) {
    auto plan = std::make_shared<DistributedPlan>(in, 0, D::kAny);
    auto& choice = plan->choice;
    choice.motion[0] = motion;
    choice.output =
        motion == Motion::kGather || k || spec.fragment ? D::kSingle : D::kHash;
    choice.rule = rule;
    choice.reduction =
        spec.rows_only && kind == Reduction::kFinal ? Reduction::kNone : kind;
    choice.network_bytes = bytes;
    result.push_back({.plan = plan,
                      .local_cost = bytes + streams * stage.stream_cost + work,
                      .estimated_rows = k ? std::min(k, groups) : groups});
  };
  const double remote = (n - 1) / n;
  const double gather = n - 1, shuffle = n * gather;
  const double width = spec.state_bytes;
  if (spec.fragment) {
    const auto& block = *spec.fragment;
    // Whole-query execution on a verified snapshot competes with evaluating
    // one outer partition per rank. A nested input is never partitioned by
    // its caller: each rank needs the complete domain for EXISTS/NOT IN and
    // scalar subqueries, even when correlations use the same table twice.
    const double total = block.input_rows + block.nested_rows;
    const double base = total * cpu + order(groups);
    add(Reduction::kFinal, Motion::kLocal, "snapshot-local", 0, 0, base);
    for (const auto& owner : block.owners) {
      // Charge duplicate scans/builds plus the final merge on rank zero.
      // A grouped result sends at most one state per group per rank.
      const double repeated = total - owner.rows;
      const double work = (owner.rows / n + repeated * (1 + remote)) * cpu;
      auto emit = [&](Reduction kind, const char* rule, double count,
                      double bytes) {
        add(kind, Motion::kGather, rule, count * bytes * remote, gather,
            work + count * cpu + order(groups));
        auto& physical = static_cast<DistributedPlan&>(*result.back().plan);
        physical.choice.owner = owner.source;
      };
      if (block.partial)
        emit(Reduction::kPartial, "partitioned-aggregate",
             std::min(owner.rows, n * groups), width);
      if (block.projected_bytes > 0)
        emit(Reduction::kFinal, "partitioned-project", block.projected_rows,
             block.projected_bytes);
    }
    return result;
  }
  if (spec.rows_only) {
    add(Reduction::kFinal, Motion::kGather, "gather",
        rows * in.row_bytes * remote, gather, order(rows));
    const double kept = std::min(rows, n * k);
    if (kept < rows)
      add(Reduction::kLocalTopK, Motion::kGather, "local-top-k",
          kept * in.row_bytes * remote, gather, order(rows / n) + order(kept));
    return result;
  }
  const bool colocated = spec.partitionable && in.placement == D::kHash;
  const bool force_shuffle = spec.force_shuffle && !spec.force_threshold;
  const double local = rows / n * cpu;
  if (!spec.force_threshold && !force_shuffle) {
    add(Reduction::kFinal, Motion::kGather, "gather",
        rows * in.row_bytes * remote, gather, rows * cpu + order(groups));
    add(Reduction::kPartial, Motion::kGather, "partial",
        states * width * remote, gather, local + states * cpu + order(groups));
    if (colocated)
      add(Reduction::kPartial, Motion::kLocal, "colocated",
          winners * width * remote, k ? gather : 0,
          local + order(groups / n) + order(winners));
  }
  if (spec.partitionable && in.hashable && !spec.force_threshold &&
      (!colocated || force_shuffle)) {
    if (!k && !force_shuffle)
      add(Reduction::kFinal, Motion::kShuffle, "shuffle-final",
          rows * in.row_bytes * remote, shuffle, local);
    add(Reduction::kPartial, Motion::kShuffle, "shuffle",
        (states + winners) * width * remote, shuffle + (k ? gather : 0),
        local + states / n * cpu + order(groups / n) + order(winners));
  }
  if (spec.threshold && !force_shuffle) {
    // The threshold protocol broadcasts bounds and candidate keys. When
    // most counts are one, budget for ties and the full gather fallback.
    double candidates = rows <= 2 * states ? states : std::min(states, n * k);
    double exact = std::min(states, candidates * n);
    double bytes = shuffle * 8 +
                   std::min(candidates, 2049 * n) * in.row_bytes * gather +
                   exact * width * remote;
    add(Reduction::kThreshold, Motion::kGather, "threshold", bytes,
        2 * shuffle + gather,
        local + order(states / n) + states / n * cpu + exact * cpu +
            order(candidates));
  }
  return result;
}

// Estimate domain propagation in the same bottom-up / top-down order as
// the worker. Unknown key overlap without statistics gives no pruning credit.
void EstimateTransfers(DistributedStage& stage) {
  double n = stage.ranks;
  for (size_t mode = 0; mode < stage.estimates.size(); ++mode) {
    auto& est = stage.estimates[mode];
    est = {};
    for (const auto& input : stage.inputs)
      est.rows.push_back(input.rows * input.selectivity);
    for (size_t pass = 0; pass < mode; ++pass) {
      for (size_t j = 0; j < stage.edges.size(); ++j) {
        const auto& e = stage.edges[pass ? j : stage.edges.size() - 1 - j];
        size_t src = pass ? e.left : e.right, dst = pass ? e.right : e.left;
        double ndv = pass ? e.left_ndv : e.right_ndv,
               target = pass ? e.right_ndv : e.left_ndv;
        double keys = ndv ? std::min(ndv, est.rows[src]) : est.rows[src];
        double local = std::min(keys, est.rows[src] / n);
        double bytes = n * (n - 1) * (local > 2048 ? 65536 : 8 * local);
        est.bytes += bytes;
        est.cost += bytes + n * (n - 1) * stage.stream_cost +
                    (est.rows[src] + est.rows[dst]) / n * stage.row_cost / 4;
        if (target > 0 && (ndv > 0 || est.rows[src] < target)) {
          double fraction = std::min(1., keys / target);
          if (local > 2048) fraction += 0.05 * (1 - fraction);
          est.rows[dst] *= fraction;
        }
      }
    }
  }
}
StatusOr<BestPlan> OptimizeStage(DistributedStage& stage,
                                 const std::vector<NamedExpression>* group) {
  if (!stage.ranks || stage.inputs.empty() ||
      stage.edges.size() + 1 != stage.inputs.size() ||
      !std::isfinite(stage.stream_cost) || !std::isfinite(stage.row_cost) ||
      stage.stream_cost < 0 || stage.row_cost < 0)
    return Status::kInvalidArgument;
  std::vector<std::string> aliases;
  for (const auto& in : stage.inputs) {
    if (in.alias.empty() || in.key.empty() || in.placement == D::kAny ||
        !(in.selectivity >= 0 && in.selectivity <= 1) || !(in.rows >= 0) ||
        in.rows >= static_cast<double>(std::numeric_limits<size_t>::max()) ||
        !std::isfinite(in.row_bytes) || in.row_bytes <= 0 ||
        !std::isfinite(in.build_row_bytes) || in.build_row_bytes <= 0)
      return Status::kInvalidArgument;
    aliases.push_back(in.alias);
  }
  // Each edge adds one relation. Repeated references to a column carry
  // the same hash domain, including through transitive equalities.
  std::vector<ConjunctInfo> conjuncts;
  std::map<std::pair<size_t, std::string>, size_t> domains;
  for (size_t i = 0; i < stage.edges.size(); ++i) {
    auto& e = stage.edges[i];
    if (e.left > i || e.right != i + 1 || e.left_key.empty() ||
        e.right_key.empty())
      return Status::kInvalidArgument;
    e.domain = domains.try_emplace({e.left, e.left_key}, i + 1).first->second;
    domains.emplace(std::pair{e.right, e.right_key}, e.domain);
    auto on = BinaryExpressionExp(
        ColumnValueExp(ColumnName(aliases[e.left], e.left_key)),
        BinaryOperation::kEquals,
        ColumnValueExp(ColumnName(aliases[e.right], e.right_key)));
    conjuncts.push_back({on, {aliases[e.left], aliases[e.right]}});
  }
  EstimateTransfers(stage);
  Memo memo;
  ASSIGN_OR_RETURN(GroupId, root, memo.TryBuild(aliases, conjuncts));
  ImplementationRuleSet rules;
  rules.Add({"distributed_scan", dsl::Scan(), Scan, LogicalOperator::kScan});
  if (group) {
    auto scan = root;
    const bool project =
        stage.reduction.rows_only && stage.reduction.fragment.has_value();
    const bool top = stage.reduction.rows_only && !project;
    auto op = project ? LogicalOperator::kProjection
              : top   ? LogicalOperator::kTopN
                      : LogicalOperator::kAggregation;
    root = memo.EnsureDerivedGroup(aliases, project ? "project"
                                            : top   ? "topn"
                                                    : "group");
    LogicalExpression expr{
        .operation = op, .children = {scan}, .target_list = *group};
    if (top) {
      expr.limit_count = stage.reduction.prefix;
      expr.sort_ascending = stage.reduction.ascending;
    } else if (stage.reduction.partitionable)
      expr.grouping_sets = {ColumnValueExp(
          ColumnName(aliases.front(), stage.inputs.front().key))};
    ASSIGN_OR_RETURN(bool, added, memo.TryAddExpression(root, std::move(expr)));
    if (!added) return Status::kInvalidArgument;
    rules.Add({"distributed_reduce",
               project ? dsl::Projection()
               : top   ? dsl::TopN()
                       : dsl::Aggregation(),
               Reduce, op});
  } else {
    rules.Add({"distributed_join", dsl::Join(), Join, LogicalOperator::kJoin});
  }
  RuleContext context;
  context.distribution = &stage;
  // Phase 7C: use a minimal distributed join/aggregate RuleSet instead of all
  // 100+ single-node logical rules.
  static const RuleSet kDistributedRules = [] {
    RuleSet filtered;
    for (const Rule& r : RuleSet::Default().Rules()) {
      const std::string& n = r.Name();
      if (n == "join_commutativity" || n == "join_enumeration" ||
          n == "join_associativity_left" || n == "join_associativity_right" ||
          n == "eager_aggregation_over_join") {
        filtered.Add(r);
      }
    }
    return filtered;
  }();
  SearchEngine search(std::move(memo), kDistributedRules);
  auto best = search.Optimize(root, {}, rules, context);
  if (!best || search.RuleFailureCount())
    return StatusError(StatusCode::kRuntimeError,
                       "no feasible distributed implementation");
  return *best;
}
void EmitSteps(const Plan& plan, DistributedTree& tree) {
  const auto& p = static_cast<const DistributedPlan&>(*plan);
  if (!p.children[0]) {
    tree.scan_keys[p.scan_index] = p.data.key;
    return;
  }
  for (const auto& child : p.children) EmitSteps(child, tree);
  tree.steps.push_back({p.edge, p.choice});
}
}  // namespace
std::vector<std::vector<PP>> DistributedJoinRequirements(
    const Memo& m, const LogicalExpression& e, const PP& req,
    const DistributedStage& stage) {
  auto cut = Crossing(m, e, stage);
  if (!cut) return {};
  const auto& edge = stage.edges[cut->index];
  std::vector<std::vector<PP>> result;
  auto add = [&](D l, D r, size_t key = 0) {
    PP a, b;
    a.distribution = l;
    b.distribution = r;
    if (l != D::kReplicated) a.distribution_key = key;
    if (r != D::kReplicated) b.distribution_key = key;
    // A single transfer policy covers the entire logical tree. Its
    // selectivity changes the cost of every join and exchange below it.
    auto policy = req.distribution == D::kAny ? stage.transfer : req.transfer;
    for (auto mode :
         {TransferMode::kOff, TransferMode::kForward, TransferMode::kBoth}) {
      if (policy != TransferMode::kAuto && mode != policy) continue;
      a.transfer = b.transfer = mode;
      const bool root = req.distribution == D::kAny;
      if (!stage.aggregate_operands || (!root && req.bag == BagForm::kRows)) {
        result.push_back({a, b});
        continue;
      }
      // Keep the ordinary, newly grouped and already weighted variants
      // separate in the memo. Neither side needs to be a base table.
      auto possible = [&](size_t side, BagForm form) {
        return form != BagForm::kCarried ||
               m.Get(e.children[side]).relations.size() > 1;
      };
      constexpr std::array forms{BagForm::kRows, BagForm::kGrouped,
                                 BagForm::kCarried};
      for (auto x : forms)
        for (auto y : forms) {
          if (!possible(0, x) || !possible(1, y)) continue;
          if (req.bag == BagForm::kCarried && x == BagForm::kRows &&
              y == BagForm::kRows)
            continue;
          a.bag = x;
          b.bag = y;
          result.push_back({a, b});
        }
    }
  };
  if (stage.inputs[edge.left].key_type == stage.inputs[edge.right].key_type)
    add(D::kHash, D::kHash, edge.domain);
  // Preserve an interesting partition from below a broadcast, even if
  // a cheaper arbitrary partition exists for the same group.
  for (size_t key : {size_t{0}, req.distribution_key}) {
    add(D::kPartitioned, D::kReplicated, key);
    add(D::kReplicated, D::kPartitioned, key);
    if (!req.distribution_key) break;
  }
  add(D::kSingle, D::kSingle);
  return result;
}
StatusOr<DistributedTree> OptimizeDistributedTree(DistributedStage stage) {
  if (stage.inputs.size() < 2 ||
      (stage.aggregate_operands && !stage.aggregates))
    return Status::kInvalidArgument;
  if (stage.aggregate_operands)
    for (const auto& operand : *stage.aggregate_operands) {
      if (operand.column.name.empty() || !std::isfinite(operand.ndv) ||
          operand.ndv < 0 ||
          std::ranges::find(stage.inputs, operand.column.schema,
                            &DistributedInput::alias) == stage.inputs.end())
        return Status::kInvalidArgument;
    }
  ASSIGN_OR_RETURN(BestPlan, best, OptimizeStage(stage, nullptr));
  DistributedTree tree;
  tree.scan_keys.resize(stage.inputs.size());
  tree.cost = best.cost;
  EmitSteps(best.plan, tree);
  if (tree.steps.size() != stage.edges.size()) return Status::kRuntimeError;
  return tree;
}
StatusOr<ExchangeChoice> OptimizeDistributedJoin(DistributedStage stage) {
  if (stage.inputs.size() != 2) return Status::kInvalidArgument;
  stage.edges = {{0, 1, stage.inputs[0].key, stage.inputs[1].key}};
  ASSIGN_OR_RETURN(DistributedTree, tree,
                   OptimizeDistributedTree(std::move(stage)));
  return tree.steps.front().exchange;
}
StatusOr<ExchangeChoice> OptimizeDistributedReduction(
    const DistributedInput& input, uint32_t ranks,
    const ReductionSpec& reduction,
    const std::vector<NamedExpression>& targets) {
  if (!(reduction.groups >= 0) || !std::isfinite(reduction.groups) ||
      !(reduction.state_bytes > 0) || !std::isfinite(reduction.state_bytes))
    return Status::kInvalidArgument;
  if (reduction.fragment) {
    const auto& f = *reduction.fragment;
    if (!(f.input_rows >= 0 && f.nested_rows >= 0 && f.projected_rows >= 0 &&
          f.projected_bytes >= 0) ||
        !std::isfinite(f.projected_rows * f.projected_bytes) ||
        !std::isfinite(f.input_rows + f.nested_rows) ||
        std::ranges::any_of(f.owners, [&](const auto& o) {
          return !(o.rows >= 0 && o.rows <= f.input_rows);
        }))
      return Status::kInvalidArgument;
  }
  DistributedStage stage{{input}, ranks, 0};
  stage.reduction = reduction;
  ASSIGN_OR_RETURN(BestPlan, best, OptimizeStage(stage, &targets));
  auto choice = static_cast<const DistributedPlan&>(*best.plan).choice;
  choice.cost = best.cost;
  return choice;
}
}  // namespace tinylamb::cascades
