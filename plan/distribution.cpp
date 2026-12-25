// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include "plan/distribution.hpp"

#include <algorithm>
#include <cmath>
#include <limits>
#include <map>
#include <numeric>
#include <ostream>
#include <queue>
#include <set>

#include "common/hash.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "plan/cascades.hpp"
#include "plan/incremental_sort_plan.hpp"
#include "plan/sort_plan.hpp"
#include "table/table_statistics.hpp"

namespace tinylamb::cascades {
namespace {
using D = Distribution;
using Alternatives = std::vector<PlanAlternative>;

struct Delivery {
  Motion motion{Motion::kLocal};
  double bytes{}, cost{};
};

std::vector<std::string> EdgeLeftKeys(const DistributedEdge& e) {
  std::vector<std::string> keys;
  keys.reserve(1 + e.extra_left_keys.size());
  if (!e.left_key.empty()) keys.push_back(e.left_key);
  keys.insert(keys.end(), e.extra_left_keys.begin(), e.extra_left_keys.end());
  return keys;
}

std::vector<std::string> EdgeRightKeys(const DistributedEdge& e) {
  std::vector<std::string> keys;
  keys.reserve(1 + e.extra_right_keys.size());
  if (!e.right_key.empty()) keys.push_back(e.right_key);
  keys.insert(keys.end(), e.extra_right_keys.begin(), e.extra_right_keys.end());
  return keys;
}

// Equivalence-class union-find over `(rel_idx, col_name)` pairs using K14
// `HashSpec`-compatible signatures so composite and cyclic cuts agree
// regardless of edge ordering or orientation.
struct ColumnEquivalence {
  std::map<std::pair<size_t, std::string>, size_t> ids;
  std::vector<size_t> parent;
  std::vector<std::string> rep_label;

  size_t Ensure(size_t rel, const std::string& col) {
    auto key = std::pair{rel, col};
    if (auto it = ids.find(key); it != ids.end()) return it->second;
    const size_t id = parent.size();
    ids.emplace(std::move(key), id);
    parent.push_back(id);
    rep_label.push_back(std::to_string(rel) + "." + col);
    return id;
  }
  size_t Find(size_t x) {
    while (parent[x] != x) {
      parent[x] = parent[parent[x]];
      x = parent[x];
    }
    return x;
  }
  void Unite(size_t a, size_t b) {
    a = Find(a);
    b = Find(b);
    if (a == b) return;
    if (rep_label[b] < rep_label[a]) std::swap(a, b);
    parent[b] = a;
  }
  std::optional<size_t> Lookup(size_t rel, const std::string& col) {
    auto it = ids.find({rel, col});
    if (it == ids.end()) return std::nullopt;
    return Find(it->second);
  }
};

DistributionHashSpec MakeHashSpec(const DistributedStage& stage,
                                  const std::vector<size_t>& raw_ec_ids,
                                  const std::vector<std::string>& rep_labels) {
  std::vector<std::string> canon;
  canon.reserve(raw_ec_ids.size());
  for (size_t id : raw_ec_ids) {
    canon.push_back(rep_labels[id]);
  }
  std::ranges::sort(canon);
  canon.erase(std::unique(canon.begin(), canon.end()), canon.end());
  uint64_t sig = HashUint64(stage.hash_seed, 0xD157BEEF5A5A1234ULL);
  sig = HashCombine64(sig, static_cast<uint64_t>(canon.size()));
  for (const std::string& label : canon) {
    sig = HashCombine64(sig, HashBytes64(label, stage.hash_seed));
  }
  if (sig == 0) sig = 1;
  return DistributionHashSpec{
      .canonical_keys = std::move(canon),
      .seed = stage.hash_seed,
      .radix_bits = HashSpec::kRadixBits,
      .partition_count =
          stage.partition_count == 0 ? 1U : stage.partition_count,
      .signature = sig,
  };
}

bool IsCrossEdge(const DistributedEdge& e) noexcept {
  return e.kind == JoinKind::kInner && e.left_key.empty() &&
         e.right_key.empty() && e.extra_left_keys.empty() &&
         e.extra_right_keys.empty();
}

bool PreservesLeftOnly(JoinKind k) noexcept {
  return k == JoinKind::kLeftOuter || IsSemiOrAntiJoinKind(k) ||
         IsMarkOrSingleJoinKind(k);
}

bool ForbidsFlip(JoinKind k) noexcept {
  return IsSemiOrAntiJoinKind(k) || IsMarkOrSingleJoinKind(k);
}

JoinKind DecodeExprJoinKind(const LogicalExpression& e) noexcept {
  if (e.operation == LogicalOperator::kOuterJoin) {
    return e.join_type == 0   ? JoinKind::kLeftOuter
           : e.join_type == 1 ? JoinKind::kRightOuter
                              : JoinKind::kFullOuter;
  }
  if (e.operation == LogicalOperator::kSemiJoin) {
    return JoinKind::kSemi;
  }
  if (e.operation == LogicalOperator::kAntiJoin) {
    return e.join_type == 0 ? JoinKind::kAnti : JoinKind::kNullAwareAnti;
  }
  if (e.operation == LogicalOperator::kJoin) {
    if (e.join_type == static_cast<uint8_t>(JoinKind::kMark)) {
      return JoinKind::kMark;
    }
    if (e.join_type == static_cast<uint8_t>(JoinKind::kSingle)) {
      return JoinKind::kSingle;
    }
  }
  return JoinKind::kInner;
}

std::pair<LogicalOperator, uint8_t> EncodeCanonicalJoinOp(
    const DistributedEdge& e) noexcept {
  if (IsCrossEdge(e)) {
    return {LogicalOperator::kCrossJoin, 0};
  }
  switch (e.kind) {
    case JoinKind::kLeftOuter:
      return {LogicalOperator::kOuterJoin, 0};
    case JoinKind::kRightOuter:
      return {LogicalOperator::kOuterJoin, 1};
    case JoinKind::kFullOuter:
      return {LogicalOperator::kOuterJoin, 2};
    case JoinKind::kSemi:
      return {LogicalOperator::kSemiJoin, 0};
    case JoinKind::kAnti:
      return {LogicalOperator::kAntiJoin, 0};
    case JoinKind::kNullAwareAnti:
      return {LogicalOperator::kAntiJoin, 1};
    case JoinKind::kMark:
      return {LogicalOperator::kJoin, static_cast<uint8_t>(JoinKind::kMark)};
    case JoinKind::kSingle:
      return {LogicalOperator::kJoin, static_cast<uint8_t>(JoinKind::kSingle)};
    case JoinKind::kInner:
      return {LogicalOperator::kJoin, 0};
  }
  return {LogicalOperator::kJoin, 0};
}

ColumnEquivalence BuildColumnEquivalence(const DistributedStage& stage) {
  ColumnEquivalence eq;
  for (const auto& e : stage.edges) {
    if (IsCrossEdge(e)) continue;
    const auto lk = EdgeLeftKeys(e);
    const auto rk = EdgeRightKeys(e);
    for (size_t k = 0; k < lk.size() && k < rk.size(); ++k) {
      const size_t a = eq.Ensure(e.left, lk[k]);
      const size_t b = eq.Ensure(e.right, rk[k]);
      if (e.kind == JoinKind::kInner) {
        eq.Unite(a, b);
      }
    }
  }
  return eq;
}

DistributionHashSpec EdgeHashSpec(const DistributedStage& stage,
                                  const DistributedEdge& e,
                                  ColumnEquivalence& eq) {
  if (IsCrossEdge(e)) return {};
  const auto lk = EdgeLeftKeys(e);
  const auto rk = EdgeRightKeys(e);
  std::vector<size_t> ids;
  ids.reserve(lk.size() + rk.size());
  for (size_t k = 0; k < lk.size() && k < rk.size(); ++k) {
    ids.push_back(eq.Find(eq.Ensure(e.left, lk[k])));
    ids.push_back(eq.Find(eq.Ensure(e.right, rk[k])));
  }
  if (ids.empty()) return {};
  return MakeHashSpec(stage, ids, eq.rep_label);
}

bool SameKeyTypes(const DistributedStage& stage,
                  const std::vector<size_t>& edge_indices) {
  for (size_t ei : edge_indices) {
    const auto& e = stage.edges[ei];
    if (IsCrossEdge(e)) return false;
    if (stage.inputs[e.left].key_type != stage.inputs[e.right].key_type) {
      return false;
    }
  }
  return !edge_indices.empty();
}

JoinKind FlipJoinKind(JoinKind kind) noexcept {
  switch (kind) {
    case JoinKind::kLeftOuter:
      return JoinKind::kRightOuter;
    case JoinKind::kRightOuter:
      return JoinKind::kLeftOuter;
    default:
      return kind;
  }
}

bool HasNonInnerEdge(const DistributedStage& stage) noexcept {
  return std::ranges::any_of(stage.edges, [](const DistributedEdge& e) {
    return e.kind != JoinKind::kInner;
  });
}

bool GraphIsConnected(size_t n, const std::vector<DistributedEdge>& edges) {
  if (n <= 1) return true;
  std::vector<std::vector<size_t>> adj(n);
  for (const auto& e : edges) {
    if (e.left >= n || e.right >= n || e.left == e.right) return false;
    adj[e.left].push_back(e.right);
    adj[e.right].push_back(e.left);
  }
  std::vector<uint8_t> seen(n, 0);
  std::queue<size_t> q;
  seen[0] = 1;
  q.push(0);
  size_t visited = 1;
  while (!q.empty()) {
    const size_t u = q.front();
    q.pop();
    for (size_t v : adj[u]) {
      if (!seen[v]) {
        seen[v] = 1;
        ++visited;
        q.push(v);
      }
    }
  }
  return visited == n;
}
// The coordinator consumes these physical nodes before local execution.
// Their schema is the distribution key; payload columns contribute width.
class DistributedPlan final : public PlanBase {
 public:
  DistributedPlan(const DistributedInput& in, size_t key_domain, D delivered)
      : DistributedPlan(Schema(in.alias, {Column(ColumnName(in.alias, in.key),
                                                 in.key_type)}),
                        in, key_domain, delivered) {}
  DistributedPlan(Schema schema, const DistributedInput& in, size_t key_domain,
                  D delivered)
      : schema_(std::move(schema)),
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
  std::vector<size_t> extra_edges{};
  std::vector<ColumnName> grouping;
  std::vector<AggregateOperand> folds;
  double logical_rows{};
  std::array<Plan, 2> children{};
  D distribution;
  ExchangeChoice choice;
};

// Explicit Exchange enforcer node wrapping a child plan whenever its
// delivered Distribution differs from the child's natural layout.
class DistributedExchangePlan final : public PlanBase {
 public:
  DistributedExchangePlan(Plan child, Delivery delivery, D target_dist)
      : child_(std::move(child)),
        delivery_(delivery),
        distribution_(target_dist) {}
  PlanKind NodeKind() const noexcept override { return PlanKind::kOther; }
  const Table* ScanSource() const override { return nullptr; }
  const Schema& GetSchema() const override { return child_->GetSchema(); }
  const TableStatistics& GetStats() const override {
    return child_->GetStats();
  }
  size_t AccessRowCount() const override { return child_->AccessRowCount(); }
  size_t EmitRowCount() const override { return child_->EmitRowCount(); }
  // Network motion (shuffle/gather/broadcast) breaks sort order; only kLocal
  // preserves child ordering across the exchange boundary.
  bool IsOrderedBy(const std::vector<Expression>& expressions,
                   const std::vector<bool>& ascending) const override {
    return delivery_.motion == Motion::kLocal && child_ != nullptr &&
           child_->IsOrderedBy(expressions, ascending);
  }
  bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending,
      const std::vector<std::optional<bool>>& nulls_first) const override {
    return delivery_.motion == Motion::kLocal && child_ != nullptr &&
           child_->IsOrderedBy(expressions, ascending, nulls_first);
  }
  Collation OrderCollation() const override {
    return (delivery_.motion == Motion::kLocal && child_ != nullptr)
               ? child_->OrderCollation()
               : Collation::kNone;
  }
  Collation OrderCollationAt(size_t key_index) const override {
    return (delivery_.motion == Motion::kLocal && child_ != nullptr)
               ? child_->OrderCollationAt(key_index)
               : Collation::kNone;
  }
  size_t PinnedOrderSkip(
      const std::vector<Expression>& expressions) const override {
    return (delivery_.motion == Motion::kLocal && child_ != nullptr)
               ? child_->PinnedOrderSkip(expressions)
               : 0;
  }
  [[nodiscard]] std::vector<const PlanBase*> PlanChildren() const override {
    return child_ ? std::vector<const PlanBase*>{child_.get()}
                  : std::vector<const PlanBase*>{};
  }
  std::string ToString() const override {
    switch (delivery_.motion) {
      case Motion::kGather:
        return "Exchange(gather)";
      case Motion::kShuffle:
        return "Exchange(shuffle)";
      case Motion::kBroadcast:
        return "Exchange(broadcast)";
      case Motion::kLocal:
        return "Exchange(local)";
    }
    return "Exchange";
  }
  void Dump(std::ostream& out, int indent) const override {
    out << std::string(indent, ' ') << ToString() << "\n";
    if (child_) child_->Dump(out, indent + 2);
  }
  const Delivery& GetDelivery() const noexcept { return delivery_; }
  D GetDistribution() const noexcept { return distribution_; }
  const Plan& Child() const noexcept { return child_; }

 private:
  Plan child_;
  Delivery delivery_;
  D distribution_;
};

const PlanBase* PeelSortWrappers(const PlanBase* p) noexcept {
  while (p != nullptr) {
    if (p->NodeKind() == PlanKind::kSort) {
      p = static_cast<const SortPlan*>(p)->Child().get();
      continue;
    }
    if (p->NodeKind() == PlanKind::kIncrementalSort) {
      p = static_cast<const IncrementalSortPlan*>(p)->Child().get();
      continue;
    }
    break;
  }
  return p;
}

const DistributedPlan& UnwrapDistributed(const Plan& plan) noexcept {
  const PlanBase* cur = PeelSortWrappers(plan.get());
  while (const auto* ex = dynamic_cast<const DistributedExchangePlan*>(cur)) {
    cur = PeelSortWrappers(ex->Child().get());
  }
  return static_cast<const DistributedPlan&>(*cur);
}

Delivery DeliveryOf(const Plan& plan) noexcept {
  const PlanBase* cur = PeelSortWrappers(plan.get());
  if (const auto* ex = dynamic_cast<const DistributedExchangePlan*>(cur);
      ex != nullptr) {
    return ex->GetDelivery();
  }
  return static_cast<const DistributedPlan&>(*cur).delivery;
}

D DistributionOf(const Plan& plan) noexcept {
  const PlanBase* cur = PeelSortWrappers(plan.get());
  if (const auto* ex = dynamic_cast<const DistributedExchangePlan*>(cur);
      ex != nullptr) {
    return ex->GetDistribution();
  }
  return static_cast<const DistributedPlan&>(*cur).distribution;
}

Plan EnforceExchange(std::shared_ptr<DistributedPlan> node,
                     const Delivery& delivery, D target_dist) {
  node->delivery = delivery;
  node->distribution = target_dist;
  if (delivery.motion == Motion::kLocal) {
    return node;
  }
  return std::make_shared<DistributedExchangePlan>(std::move(node), delivery,
                                                   target_dist);
}

using PP = PhysicalProperties;
struct Cut {
  std::vector<size_t> edges;
  std::vector<bool> reverse;
  JoinKind kind{JoinKind::kInner};
  size_t domain{};
  DistributionHashSpec hash_spec{};
};

// Collects all edges crossing the split `(left, right)`, supporting composite
// keys, cyclic multi-edge cuts (all `kInner`), and non-inner single-edge cuts.
std::optional<Cut> Crossing(const Memo& m, const LogicalExpression& e,
                            const DistributedStage& stage) {
  const auto& left = m.Get(e.children[0]).relations;
  const auto& right = m.Get(e.children[1]).relations;
  auto has = [&](const auto& side, size_t i) {
    return std::ranges::find(side, stage.inputs[i].alias) != side.end();
  };
  Cut result;
  for (size_t i = 0; i < stage.edges.size(); ++i) {
    const auto& edge = stage.edges[i];
    bool reverse = has(left, edge.right) && has(right, edge.left);
    if (!reverse && !(has(left, edge.left) && has(right, edge.right))) continue;
    const JoinKind oriented = reverse ? FlipJoinKind(edge.kind) : edge.kind;
    if (reverse && ForbidsFlip(edge.kind)) {
      return std::nullopt;
    }
    result.edges.push_back(i);
    result.reverse.push_back(reverse);
    result.kind = oriented;
  }
  if (result.edges.empty()) return std::nullopt;
  if (result.edges.size() > 1) {
    for (size_t ei : result.edges) {
      if (stage.edges[ei].kind != JoinKind::kInner) return std::nullopt;
    }
    result.kind = JoinKind::kInner;
    ColumnEquivalence eq = BuildColumnEquivalence(stage);
    std::vector<size_t> ids;
    for (size_t ei : result.edges) {
      const auto& edge = stage.edges[ei];
      const auto lk = EdgeLeftKeys(edge);
      const auto rk = EdgeRightKeys(edge);
      for (size_t k = 0; k < lk.size() && k < rk.size(); ++k) {
        ids.push_back(eq.Find(eq.Ensure(edge.left, lk[k])));
        ids.push_back(eq.Find(eq.Ensure(edge.right, rk[k])));
      }
    }
    result.hash_spec = MakeHashSpec(stage, ids, eq.rep_label);
    result.domain = static_cast<size_t>(result.hash_spec.signature);
  } else {
    const auto& edge = stage.edges[result.edges[0]];
    if (DecodeExprJoinKind(e) != result.kind) return std::nullopt;
    result.hash_spec = edge.hash_spec;
    result.domain = edge.domain;
  }
  return result;
}

// Explicit Exchange cost model; `network_byte_factor` scales byte cost while
// preserving raw `bytes` for observability.
std::optional<Delivery> Deliver(const DistributedStage& stage,
                                const DistributedInput& in, size_t domain,
                                const PP& req) {
  const double n = stage.ranks;
  const bool replicated = in.placement == D::kReplicated;
  auto move = [&](Motion motion, double copies, double streams) {
    double bytes = copies * in.rows * in.row_bytes;
    return Delivery{
        motion, bytes,
        bytes * stage.network_byte_factor + streams * stage.stream_cost};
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
  const size_t transfer_idx =
      static_cast<size_t>(req.transfer) < stage.estimates.size()
          ? static_cast<size_t>(req.transfer)
          : 0U;
  input.rows = stage.estimates[transfer_idx].rows[index];
  // All layouts have the same row count and width. Use a matching one
  // whenever the parent requests a particular equality class.
  if (input.placement != D::kReplicated && input.placement != D::kSingle) {
    for (const auto& edge : stage.edges) {
      if (edge.left != index && edge.right != index) continue;
      if (!edge.extra_left_keys.empty() || IsCrossEdge(edge)) {
        continue;
      }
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
  if (req.bag == BagForm::kGrouped && !HasNonInnerEdge(stage))
    grouping = GroupBeforeExchange(memo.Get(id), stage, domain, input, 0);
  auto delivery = Deliver(stage, input, domain, req);
  if (!delivery) return {};
  Schema scan_schema;
  if (const auto sit = memo.GetTableSchemas().find(input.alias);
      sit != memo.GetTableSchemas().end() && sit->second.ColumnCount() > 0) {
    scan_schema = sit->second;
  } else {
    std::vector<Column> cols;
    std::set<std::string> seen;
    auto add_col = [&](const std::string& name, ValueType vt) {
      if (!name.empty() && seen.insert(name).second) {
        cols.emplace_back(ColumnName(input.alias, name), vt);
      }
    };
    add_col(input.key, input.key_type);
    for (const auto& edge : stage.edges) {
      if (edge.left == index) {
        for (const auto& k : EdgeLeftKeys(edge)) add_col(k, input.key_type);
      }
      if (edge.right == index) {
        for (const auto& k : EdgeRightKeys(edge)) add_col(k, input.key_type);
      }
    }
    scan_schema = Schema(input.alias, std::move(cols));
  }
  auto plan = std::make_shared<DistributedPlan>(std::move(scan_schema), input,
                                                domain, req.distribution);
  plan->logical_rows = logical;
  plan->grouping = std::move(grouping.keys);
  plan->folds = std::move(grouping.folds);
  plan->factors = !plan->grouping.empty();
  plan->scan_index = index;
  plan->choice.transfer = req.transfer;
  Delivery child_delivery = *delivery;
  child_delivery.cost += grouping.cost;
  Plan wrapped = EnforceExchange(plan, child_delivery, req.distribution);
  return {{.plan = std::move(wrapped),
           .local_cost = child_delivery.cost,
           .estimated_rows = input.rows}};
}

Alternatives Join(GroupId id, const Memo& m, const Bindings&,
                  const LogicalExpression& expr,
                  const std::vector<BestPlan>& children, const PP& req,
                  const RuleContext& ctx) {
  const auto& stage = *ctx.distribution;
  auto cut = Crossing(m, expr, stage);
  if (!cut) return {};
  const size_t primary_edge = cut->edges.front();
  // Orient motions and join semantics by the logical edge (edge.left/right).
  const bool rev = cut->edges.size() == 1 ? cut->reverse.front() : false;
  const JoinKind orig_kind = rev ? FlipJoinKind(cut->kind) : cut->kind;
  const auto& a = UnwrapDistributed(children[rev].plan);
  const auto& b = UnwrapDistributed(children[!rev].plan);
  const Delivery ad = DeliveryOf(children[rev].plan);
  const Delivery bd = DeliveryOf(children[!rev].plan);
  const D a_dist = DistributionOf(children[rev].plan);
  const D b_dist = DistributionOf(children[!rev].plan);
  const bool gather = a_dist == D::kSingle && b_dist == D::kSingle;
  const bool shuffle = a_dist == D::kHash && b_dist == D::kHash;
  const bool both_replicated =
      a_dist == D::kReplicated && b_dist == D::kReplicated;
  const auto& l = a.data;
  const auto& r = b.data;
  size_t build = 1;
  if (ForbidsFlip(orig_kind)) {
    build = 1;
  } else if (gather || shuffle || both_replicated) {
    build = (l.rows * l.build_row_bytes <= r.rows * r.build_row_bytes ? 0 : 1);
  } else {
    build = (a_dist == D::kReplicated ? 0 : 1);
  }
  const auto& probe = build ? a : b;
  const auto& small = build ? r : l;
  const double workers = (gather || both_replicated) ? 1 : stage.ranks;
  const double build_rows = small.rows / (gather || shuffle ? workers : 1);
  const double spill = EstimateMemorySpillCost(
      OperatorCostKind::kHashJoin, build_rows,
      {.max_memory_bytes =
           static_cast<double>(DefaultPlannerOperatorMemoryBudgetBytes()),
       .row_size_bytes = small.build_row_bytes});
  auto output = probe.data;
  output.placement = gather            ? D::kSingle
                     : shuffle         ? D::kHash
                     : both_replicated ? D::kReplicated
                                       : probe.data.placement;
  // Combine selectivity across all crossing edges on the cut (handles cyclic
  // multi-edge cuts without ignoring extra predicates).
  const bool is_cross =
      cut->edges.size() == 1 && IsCrossEdge(stage.edges[primary_edge]);
  auto joined = [&](double x, double y, double lx, double ly) {
    if (is_cross) {
      return std::min(0x1p53, x * y);
    }
    if (IsMarkOrSingleJoinKind(orig_kind)) {
      return x;
    }
    double denom = 1.0;
    for (size_t ei : cut->edges) {
      const auto& ce = stage.edges[ei];
      const double distinct =
          std::max(std::min(ce.left_ndv, lx), std::min(ce.right_ndv, ly));
      const double d = std::max(1., distinct ? distinct : std::min(lx, ly));
      denom = std::max(denom, d);
    }
    const double inner = std::min(0x1p53, x * y / denom);
    if (IsSemiOrAntiJoinKind(orig_kind)) {
      return std::min(x, inner);
    }
    if (orig_kind == JoinKind::kLeftOuter) return std::max(x, inner);
    if (orig_kind == JoinKind::kRightOuter) return std::max(y, inner);
    if (orig_kind == JoinKind::kFullOuter) return std::max(x + y, inner);
    return inner;
  };
  const double logical =
      joined(a.logical_rows, b.logical_rows, a.logical_rows, b.logical_rows);
  output.rows = joined(l.rows, r.rows, a.logical_rows, b.logical_rows);
  output.row_bytes =
      IsSemiOrAntiJoinKind(orig_kind) ? l.row_bytes : l.row_bytes + r.row_bytes;
  output.build_row_bytes = IsSemiOrAntiJoinKind(orig_kind)
                               ? l.build_row_bytes
                               : l.build_row_bytes + r.build_row_bytes;
  const size_t domain = shuffle ? cut->domain : gather ? 0 : probe.domain;
  Grouping grouping;
  if (req.bag == BagForm::kGrouped && orig_kind == JoinKind::kInner &&
      !HasNonInnerEdge(stage))
    grouping = GroupBeforeExchange(m.Get(id), stage, domain, output,
                                   a.factors + b.factors);
  auto delivery = Deliver(stage, output, domain, req);
  if (!delivery) return {};
  Delivery child_delivery = *delivery;
  child_delivery.cost += grouping.cost;
  Schema joined_schema = IsSemiOrAntiJoinKind(orig_kind)
                             ? a.GetSchema()
                             : (a.GetSchema() + b.GetSchema());
  auto plan = std::make_shared<DistributedPlan>(
      std::move(joined_schema), output, domain, req.distribution);
  plan->logical_rows = logical;
  plan->grouping = std::move(grouping.keys);
  plan->folds = std::move(grouping.folds);
  plan->factors = a.factors + b.factors + !plan->grouping.empty();
  auto& choice = plan->choice;
  choice.output = output.placement;
  choice.build = build;
  choice.motion = {ad.motion, bd.motion};
  choice.group_by = {a.grouping, b.grouping};
  choice.folds = {a.folds, b.folds};
  choice.network_bytes = ad.bytes + bd.bytes;
  choice.hash_spec = cut->hash_spec;
  choice.kind = orig_kind;
  choice.rule = gather            ? "gather"
                : shuffle         ? "shuffle"
                : both_replicated ? "replicated"
                                  : "broadcast";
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
  plan->edge = primary_edge;
  if (cut->edges.size() > 1) {
    plan->extra_edges.assign(cut->edges.begin() + 1, cut->edges.end());
  }
  plan->children = {children[0].plan, children[1].plan};
  Alternatives alternatives;
  auto emit = [&](std::shared_ptr<DistributedPlan> node, Reduction reduction,
                  double bytes, double extra) {
    node->choice.reduction = reduction;
    node->choice.network_bytes += bytes;
    node->choice.cost = work + extra + ad.cost + bd.cost;
    const double total_local = work + extra + child_delivery.cost;
    Plan wrapped = EnforceExchange(node, child_delivery, req.distribution);
    alternatives.push_back({.plan = std::move(wrapped),
                            .local_cost = total_local,
                            .estimated_rows = output.rows});
  };
  if (!stage.aggregates || req.distribution != D::kAny) {
    emit(plan, Reduction::kNone, 0, 0);
  } else if (gather || both_replicated) {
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
    partial->extra_edges = plan->extra_edges;
    partial->children = plan->children;
    partial->choice = choice;
    emit(partial, Reduction::kPartial, states,
         states * stage.network_byte_factor + setup +
             (output.rows / workers + workers) * stage.row_cost);
    emit(
        plan, Reduction::kFinal, raw,
        raw * stage.network_byte_factor + setup + output.rows * stage.row_cost);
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
  const auto& in = UnwrapDistributed(children.front().plan).data;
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
                      .local_cost = bytes * stage.network_byte_factor +
                                    streams * stage.stream_cost + work,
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
        if (e.kind != JoinKind::kInner) continue;
        size_t src = pass ? e.left : e.right, dst = pass ? e.right : e.left;
        double ndv = pass ? e.left_ndv : e.right_ndv,
               target = pass ? e.right_ndv : e.left_ndv;
        double keys = ndv ? std::min(ndv, est.rows[src]) : est.rows[src];
        double local = std::min(keys, est.rows[src] / n);
        double bytes = n * (n - 1) * (local > 2048 ? 65536 : 8 * local);
        est.bytes += bytes;
        est.cost += bytes * stage.network_byte_factor +
                    n * (n - 1) * stage.stream_cost +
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

void AssignEdgeDomains(DistributedStage* stage) {
  ColumnEquivalence eq = BuildColumnEquivalence(*stage);
  for (auto& e : stage->edges) {
    e.hash_spec = EdgeHashSpec(*stage, e, eq);
    e.domain = static_cast<size_t>(e.hash_spec.signature);
  }
}

bool ValidateStage(const DistributedStage& stage) {
  if (!stage.ranks || stage.inputs.empty() ||
      !std::isfinite(stage.stream_cost) || !std::isfinite(stage.row_cost) ||
      !std::isfinite(stage.network_byte_factor) || stage.stream_cost < 0 ||
      stage.row_cost < 0 || stage.network_byte_factor < 0) {
    return false;
  }
  const size_t n = stage.inputs.size();
  for (const auto& in : stage.inputs) {
    if (in.alias.empty() || in.key.empty() || in.placement == D::kAny ||
        !(in.selectivity >= 0 && in.selectivity <= 1) || !(in.rows >= 0) ||
        in.rows >= static_cast<double>(std::numeric_limits<size_t>::max()) ||
        !std::isfinite(in.row_bytes) || in.row_bytes <= 0 ||
        !std::isfinite(in.build_row_bytes) || in.build_row_bytes <= 0) {
      return false;
    }
  }
  for (const auto& e : stage.edges) {
    if (e.left >= n || e.right >= n || e.left == e.right ||
        e.extra_left_keys.size() != e.extra_right_keys.size()) {
      return false;
    }
    if (e.kind != JoinKind::kInner &&
        (e.left_key.empty() || e.right_key.empty())) {
      return false;
    }
    if (e.kind == JoinKind::kInner &&
        (e.left_key.empty() != e.right_key.empty())) {
      return false;
    }
    if (!e.extra_left_keys.empty() &&
        (e.left_key.empty() || e.right_key.empty())) {
      return false;
    }
    for (size_t k = 0; k < e.extra_left_keys.size(); ++k) {
      if (e.extra_left_keys[k].empty() || e.extra_right_keys[k].empty()) {
        return false;
      }
    }
  }
  return GraphIsConnected(n, stage.edges);
}

StatusOr<BestPlan> OptimizeInMemoImpl(
    Memo memo, GroupId root, DistributedStage& stage,
    const PhysicalProperties& required,
    const std::vector<NamedExpression>* group_targets) {
  AssignEdgeDomains(&stage);
  EstimateTransfers(stage);
  ImplementationRuleSet rules;
  const bool is_reduction = group_targets != nullptr;
  const bool project = is_reduction && stage.reduction.rows_only &&
                       stage.reduction.fragment.has_value();
  const bool top = is_reduction && stage.reduction.rows_only && !project;
  InstallDistributedRules(&rules, is_reduction, project, top);
  RuleContext context;
  context.distribution = &stage;
  // Use the canonical RuleSet::Default() directly on the main Memo (no
  // forked mini-Memo rule subset). For >16 tables, SearchEngine's standard
  // memo/step limits keep planning bounded.
  const RuleSet& canonical_rules = RuleSet::Default();
  SearchEngine search(std::move(memo), canonical_rules);
  auto best = search.Optimize(root, required, rules, context);
  if (!best || search.RuleFailureCount())
    return StatusError(StatusCode::kRuntimeError,
                       "no feasible distributed implementation");
  return *best;
}

StatusOr<BestPlan> OptimizeStage(DistributedStage& stage,
                                 const std::vector<NamedExpression>* group) {
  if (!ValidateStage(stage)) return Status::kInvalidArgument;
  std::vector<std::string> aliases;
  aliases.reserve(stage.inputs.size());
  for (const auto& in : stage.inputs) {
    aliases.push_back(in.alias);
  }
  std::vector<ConjunctInfo> conjuncts;
  for (const auto& e : stage.edges) {
    if (IsCrossEdge(e)) continue;
    const auto lk = EdgeLeftKeys(e);
    const auto rk = EdgeRightKeys(e);
    for (size_t k = 0; k < lk.size() && k < rk.size(); ++k) {
      auto on = BinaryExpressionExp(
          ColumnValueExp(ColumnName(aliases[e.left], lk[k])),
          BinaryOperation::kEquals,
          ColumnValueExp(ColumnName(aliases[e.right], rk[k])));
      conjuncts.push_back({on, {aliases[e.left], aliases[e.right]}});
    }
  }
  Memo memo;
  GroupId root = kInvalidGroup;
  if (!HasNonInnerEdge(stage) || stage.inputs.size() == 1) {
    ASSIGN_OR_RETURN(GroupId, built, memo.TryBuild(aliases, conjuncts));
    root = built;
  } else {
    // Preserve exact join_type for non-inner edges in the main Memo tree.
    if (stage.edges.size() + 1 != stage.inputs.size()) {
      return Status::kInvalidArgument;
    }
    std::vector<GroupId> rel_groups(stage.inputs.size(), kInvalidGroup);
    std::vector<std::vector<std::string>> rel_names(stage.inputs.size());
    for (size_t i = 0; i < stage.inputs.size(); ++i) {
      if (!memo.RegisterBaseRelation(aliases[i])) {
        return Status::kInvalidArgument;
      }
      ASSIGN_OR_RETURN(GroupId, g, memo.TryEnsureGroup({aliases[i]}));
      rel_groups[i] = g;
      rel_names[i] = {aliases[i]};
    }
    // Union components along edges in order, building explicit join nodes.
    std::vector<size_t> comp(stage.inputs.size());
    std::iota(comp.begin(), comp.end(), 0);
    auto find = [&](size_t x) {
      while (comp[x] != x) {
        comp[x] = comp[comp[x]];
        x = comp[x];
      }
      return x;
    };
    for (const auto& e : stage.edges) {
      const size_t ca = find(e.left);
      const size_t cb = find(e.right);
      if (ca == cb) return Status::kInvalidArgument;
      std::vector<std::string> merged = rel_names[ca];
      merged.insert(merged.end(), rel_names[cb].begin(), rel_names[cb].end());
      GroupId parent = memo.EnsureDerivedGroup(merged, "");
      const auto [jop, jtype] = EncodeCanonicalJoinOp(e);
      LogicalExpression jexpr{.operation = jop,
                              .children = {rel_groups[ca], rel_groups[cb]},
                              .join_type = jtype};
      if (!IsCrossEdge(e)) {
        const auto lk = EdgeLeftKeys(e);
        const auto rk = EdgeRightKeys(e);
        Expression pred;
        for (size_t k = 0; k < lk.size() && k < rk.size(); ++k) {
          Expression eq = BinaryExpressionExp(
              ColumnValueExp(ColumnName(aliases[e.left], lk[k])),
              BinaryOperation::kEquals,
              ColumnValueExp(ColumnName(aliases[e.right], rk[k])));
          pred =
              pred ? BinaryExpressionExp(pred, BinaryOperation::kAnd, eq) : eq;
        }
        jexpr.predicate = std::move(pred);
      }
      ASSIGN_OR_RETURN(bool, added,
                       memo.TryAddExpression(parent, std::move(jexpr)));
      if (!added) return Status::kInvalidArgument;
      rel_groups[ca] = parent;
      rel_names[ca] = std::move(merged);
      comp[cb] = ca;
      root = parent;
    }
  }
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
  }
  return OptimizeInMemoImpl(std::move(memo), root, stage, {}, group);
}

void EmitSteps(const Plan& plan, DistributedTree& tree) {
  const auto& p = UnwrapDistributed(plan);
  if (!p.children[0]) {
    tree.scan_keys[p.scan_index] = p.data.key;
    return;
  }
  for (const auto& child : p.children) EmitSteps(child, tree);
  tree.steps.push_back({p.edge, p.choice, p.extra_edges});
}
}  // namespace

void InstallDistributedRules(ImplementationRuleSet* rules,
                             bool include_reduction, bool reduction_project,
                             bool reduction_top) {
  if (rules == nullptr) return;
  rules->Add({"distributed_scan", dsl::Scan(), Scan, LogicalOperator::kScan});
  if (include_reduction) {
    auto op = reduction_project ? LogicalOperator::kProjection
              : reduction_top   ? LogicalOperator::kTopN
                                : LogicalOperator::kAggregation;
    rules->Add({"distributed_reduce",
                reduction_project ? dsl::Projection()
                : reduction_top   ? dsl::TopN()
                                  : dsl::Aggregation(),
                Reduce, op});
  } else {
    rules->Add({"distributed_join", dsl::Join(), Join, LogicalOperator::kJoin});
    rules->Add({"distributed_outer_join", dsl::OuterJoin(), Join,
                LogicalOperator::kOuterJoin});
    rules->Add({"distributed_cross_join", dsl::CrossJoin(), Join,
                LogicalOperator::kCrossJoin});
    rules->Add({"distributed_semi_join", dsl::SemiJoin(), Join,
                LogicalOperator::kSemiJoin});
    rules->Add({"distributed_anti_join", dsl::AntiJoin(), Join,
                LogicalOperator::kAntiJoin});
  }
}

StatusOr<DistributedTree> OptimizeDistributedInMemo(
    Memo memo, GroupId root, DistributedStage stage,
    const PhysicalProperties& required,
    const std::vector<NamedExpression>* group_targets) {
  if (!ValidateStage(stage)) return Status::kInvalidArgument;
  if (stage.aggregate_operands) {
    for (const auto& operand : *stage.aggregate_operands) {
      if (operand.column.name.empty() || !std::isfinite(operand.ndv) ||
          operand.ndv < 0 ||
          std::ranges::find(stage.inputs, operand.column.schema,
                            &DistributedInput::alias) == stage.inputs.end()) {
        return Status::kInvalidArgument;
      }
    }
  }
  ASSIGN_OR_RETURN(BestPlan, best,
                   OptimizeInMemoImpl(std::move(memo), root, stage, required,
                                      group_targets));
  DistributedTree tree;
  tree.scan_keys.resize(stage.inputs.size());
  tree.cost = best.cost;
  EmitSteps(best.plan, tree);
  return tree;
}

std::vector<std::vector<PP>> DistributedJoinRequirements(
    const Memo& m, const LogicalExpression& e, const PP& req,
    const DistributedStage& stage) {
  auto cut = Crossing(m, e, stage);
  if (!cut) return {};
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
      const bool allow_bag =
          stage.aggregate_operands && cut->kind == JoinKind::kInner &&
          !HasNonInnerEdge(stage) && (root || req.bag != BagForm::kRows);
      if (!allow_bag) {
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
  const JoinKind kind = cut->kind;
  const bool can_hash = SameKeyTypes(stage, cut->edges);
  const bool can_bcast_left =
      kind == JoinKind::kInner || kind == JoinKind::kRightOuter;
  const bool can_bcast_right =
      kind == JoinKind::kInner || PreservesLeftOnly(kind);
  if (can_hash) add(D::kHash, D::kHash, cut->domain);
  // Preserve an interesting partition from below a broadcast, even if
  // a cheaper arbitrary partition exists for the same group.
  for (size_t key : {size_t{0}, req.distribution_key}) {
    if (can_bcast_right) add(D::kPartitioned, D::kReplicated, key);
    if (can_bcast_left) add(D::kReplicated, D::kPartitioned, key);
    if (!req.distribution_key) break;
  }
  add(D::kReplicated, D::kReplicated);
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
  size_t covered = 0;
  for (const auto& step : tree.steps) covered += 1 + step.extra_edges.size();
  if (covered != stage.edges.size()) return Status::kRuntimeError;
  return tree;
}
StatusOr<ExchangeChoice> OptimizeDistributedJoin(DistributedStage stage) {
  if (stage.inputs.size() != 2) return Status::kInvalidArgument;
  if (stage.edges.empty()) {
    stage.edges = {{0, 1, stage.inputs[0].key, stage.inputs[1].key}};
  }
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
  auto choice = UnwrapDistributed(best.plan).choice;
  choice.cost = best.cost;
  return choice;
}
}  // namespace tinylamb::cascades
