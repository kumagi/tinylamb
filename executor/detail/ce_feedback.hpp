/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_CE_FEEDBACK_HPP
#define TINYLAMB_EXECUTOR_DETAIL_CE_FEEDBACK_HPP

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/hash.hpp"
#include "common/string_util.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "table/table_statistics.hpp"
#include "type/value.hpp"

namespace tinylamb::feedback {

inline constexpr uint64_t kFeedbackHashSeed = 0x4345464256393031ULL;
inline constexpr size_t kDefaultCeFeedbackCapacity = 4096;

enum class ObservationKind : uint8_t {
  kPartial = 0,
  kSampled = 1,
  kComplete = 2,
};

struct FeedbackKey {
  uint64_t plan_signature{0};
  uint64_t layout_generation{0};

  bool operator==(const FeedbackKey&) const noexcept = default;
};

struct RelationInstance {
  std::string alias;
  std::string physical_table;
  uint64_t layout_generation{0};
};

[[nodiscard]] inline uint64_t MixHash64(uint64_t seed,
                                        uint64_t value) noexcept {
  return HashCombine64(seed, SplitMix64Finalizer(value));
}

namespace detail {

inline constexpr uint32_t kMaxExprDepth = 64;

[[nodiscard]] inline uint64_t HashStr(std::string_view s) noexcept {
  return MixHash64(static_cast<uint64_t>(s.size()),
                   StatsHash64V9(s, kFeedbackHashSeed));
}

[[nodiscard]] inline uint64_t HashTypedValue(const Value& v) {
  const uint8_t coll = static_cast<uint8_t>(v.Collation());
  uint64_t h = StatsHashValueV9(v, coll, kFeedbackHashSeed);
  h = MixHash64(h, static_cast<uint64_t>(v.type));
  const uint64_t flags =
      (v.IsUnsigned() ? 1ULL : 0ULL) | (v.IsJson() ? 2ULL : 0ULL) |
      (v.IsVector() ? 4ULL : 0ULL) | (static_cast<uint64_t>(coll) << 8U);
  h = MixHash64(h, flags);
  if (v.type == ValueType::kNumeric) {
    h = MixHash64(h, static_cast<uint64_t>(v.value.numeric_value.Scale()));
  }
  return h;
}

inline void CollectTouchedLowerAliases(const Expression& expr,
                                       std::unordered_set<std::string>* out) {
  if (!expr) {
    return;
  }
  for (const ColumnName& cn : expr->TouchedColumns()) {
    if (!cn.schema.empty()) {
      out->insert(AsciiToLower(cn.schema));
    }
  }
}

[[nodiscard]] inline std::optional<uint64_t>
HashFeedbackExpr(  // NOLINT(misc-no-recursion)
    const Expression& expr,
    const std::unordered_map<std::string, std::string>& alias_map,
    std::string_view sole_canon_rel, uint32_t depth) {
  if (!expr || depth > kMaxExprDepth) {
    return std::nullopt;
  }
  switch (expr->NodeKind()) {
    case TypeTag::kConstantValue: {
      if (const auto* ps = dynamic_cast<const ParameterSlot*>(expr.get());
          ps != nullptr && ps->UsesPreparedValues()) {
        return std::nullopt;
      }
      return MixHash64(0x101ULL,
                       HashTypedValue(expr->AsConstantValue().GetValue()));
    }
    case TypeTag::kColumnValue: {
      const ColumnName& cn = expr->AsColumnValue().GetColumnName();
      std::string rel_label;
      if (!cn.schema.empty()) {
        const std::string lower_s = AsciiToLower(cn.schema);
        if (const auto it = alias_map.find(lower_s); it != alias_map.end()) {
          rel_label = it->second;
        } else {
          rel_label = lower_s;
        }
      } else if (!sole_canon_rel.empty()) {
        rel_label = std::string(sole_canon_rel);
      }
      uint64_t h = MixHash64(0x202ULL, HashStr(rel_label));
      return MixHash64(h, HashStr(AsciiToLower(cn.name)));
    }
    case TypeTag::kUnaryExp: {
      const UnaryExpression& u = expr->AsUnaryExpression();
      auto ch =
          HashFeedbackExpr(u.Child(), alias_map, sole_canon_rel, depth + 1);
      if (!ch.has_value()) {
        return std::nullopt;
      }
      return MixHash64(0x303ULL ^ static_cast<uint64_t>(u.Op()), *ch);
    }
    case TypeTag::kBinaryExp: {
      const BinaryExpression& b = expr->AsBinaryExpression();
      auto lh =
          HashFeedbackExpr(b.Left(), alias_map, sole_canon_rel, depth + 1);
      auto rh =
          HashFeedbackExpr(b.Right(), alias_map, sole_canon_rel, depth + 1);
      if (!lh.has_value() || !rh.has_value()) {
        return std::nullopt;
      }
      BinaryOperation op = b.Op();
      uint64_t l = *lh;
      uint64_t r = *rh;
      auto flip_if_greater = [&](BinaryOperation flipped_op) {
        if (l > r) {
          std::swap(l, r);
          op = flipped_op;
        }
      };
      switch (op) {
        case BinaryOperation::kEquals:
        case BinaryOperation::kNotEquals:
        case BinaryOperation::kIsDistinctFrom:
        case BinaryOperation::kIsNotDistinctFrom:
        case BinaryOperation::kAdd:
        case BinaryOperation::kMultiply:
        case BinaryOperation::kAnd:
        case BinaryOperation::kOr:
        case BinaryOperation::kXor:
          flip_if_greater(op);
          break;
        case BinaryOperation::kLessThan:
          flip_if_greater(BinaryOperation::kGreaterThan);
          break;
        case BinaryOperation::kGreaterThan:
          flip_if_greater(BinaryOperation::kLessThan);
          break;
        case BinaryOperation::kLessThanEquals:
          flip_if_greater(BinaryOperation::kGreaterThanEquals);
          break;
        case BinaryOperation::kGreaterThanEquals:
          flip_if_greater(BinaryOperation::kLessThanEquals);
          break;
        default:
          break;
      }
      uint64_t h = MixHash64(0x404ULL, static_cast<uint64_t>(op));
      h = MixHash64(h, l);
      return MixHash64(h, r);
    }
    case TypeTag::kInExp: {
      const InExpression& in = expr->AsInExpression();
      auto ch =
          HashFeedbackExpr(in.child_, alias_map, sole_canon_rel, depth + 1);
      if (!ch.has_value()) {
        return std::nullopt;
      }
      std::vector<uint64_t> item_hashes;
      item_hashes.reserve(in.list_.size());
      for (const Expression& item : in.list_) {
        auto ih = HashFeedbackExpr(item, alias_map, sole_canon_rel, depth + 1);
        if (!ih.has_value()) {
          return std::nullopt;
        }
        item_hashes.push_back(*ih);
      }
      std::ranges::sort(item_hashes);
      item_hashes.erase(std::unique(item_hashes.begin(), item_hashes.end()),
                        item_hashes.end());
      uint64_t h = MixHash64(0x505ULL, *ch);
      h = MixHash64(h, static_cast<uint64_t>(item_hashes.size()));
      for (uint64_t ih : item_hashes) {
        h = MixHash64(h, ih);
      }
      return h;
    }
    case TypeTag::kCaseExp: {
      const CaseExpression& cs = expr->AsCaseExpression();
      uint64_t h =
          MixHash64(0x606ULL, static_cast<uint64_t>(cs.when_clauses_.size()));
      for (const auto& [cond, res] : cs.when_clauses_) {
        auto ch = HashFeedbackExpr(cond, alias_map, sole_canon_rel, depth + 1);
        auto rh = HashFeedbackExpr(res, alias_map, sole_canon_rel, depth + 1);
        if (!ch.has_value() || !rh.has_value()) {
          return std::nullopt;
        }
        h = MixHash64(h, *ch);
        h = MixHash64(h, *rh);
      }
      if (cs.else_clause_) {
        auto eh = HashFeedbackExpr(cs.else_clause_, alias_map, sole_canon_rel,
                                   depth + 1);
        if (!eh.has_value()) {
          return std::nullopt;
        }
        h = MixHash64(h, 1ULL);
        h = MixHash64(h, *eh);
      } else {
        h = MixHash64(h, 0ULL);
      }
      return h;
    }
    case TypeTag::kCastExp: {
      const CastExpression& ca = expr->AsCastExpression();
      auto ch =
          HashFeedbackExpr(ca.Child(), alias_map, sole_canon_rel, depth + 1);
      if (!ch.has_value()) {
        return std::nullopt;
      }
      uint64_t h =
          MixHash64(0x707ULL, HashStr(AsciiToLower(ca.TargetTypeName())));
      h = MixHash64(h, ca.ReturnNullOnError() ? 1ULL : 0ULL);
      return MixHash64(h, *ch);
    }
    case TypeTag::kFunctionCallExp: {
      const FunctionCallExpression& fn = expr->AsFunctionCallExpression();
      if (GetFunctionVolatility(fn.FuncName()) == Volatility::kVolatile) {
        return std::nullopt;
      }
      uint64_t h = MixHash64(0x808ULL, HashStr(AsciiToLower(fn.FuncName())));
      h = MixHash64(h, static_cast<uint64_t>(fn.Args().size()));
      for (const Expression& arg : fn.Args()) {
        auto ah = HashFeedbackExpr(arg, alias_map, sole_canon_rel, depth + 1);
        if (!ah.has_value()) {
          return std::nullopt;
        }
        h = MixHash64(h, *ah);
      }
      return h;
    }
    case TypeTag::kArrayExp: {
      const ArrayExpression& arr = expr->AsArrayExpression();
      uint64_t h =
          MixHash64(0x909ULL, HashStr(AsciiToLower(arr.ElementSqlType())));
      h = MixHash64(h, static_cast<uint64_t>(arr.Elements().size()));
      for (const Expression& elem : arr.Elements()) {
        auto eh = HashFeedbackExpr(elem, alias_map, sole_canon_rel, depth + 1);
        if (!eh.has_value()) {
          return std::nullopt;
        }
        h = MixHash64(h, *eh);
      }
      return h;
    }
    default:
      return std::nullopt;
  }
}

[[nodiscard]] inline bool IsConstTrueLiteral(const Expression& c) noexcept {
  if (!c || c->NodeKind() != TypeTag::kConstantValue) {
    return false;
  }
  if (dynamic_cast<const ParameterSlot*>(c.get()) != nullptr) {
    return false;
  }
  const Value& v = c->AsConstantValue().GetValue();
  return !v.IsNull() && v.Truthy();
}

}  // namespace detail

// Builds an alias-independent, self-join-safe, deterministically hashed
// FeedbackKey (StatsHash64V9 + SplitMix64Finalizer + HashCombine64) for an
// INNER/CROSS/SCAN/SELECTION subplan. Each base-table instance is mapped to a
// canonical `lower_phys#k` ordered by (lower_phys, local_pred_fp, join_degree,
// lower_alias). Returns std::nullopt if any conjunct is volatile, contains an
// unbound PreparedValues ParameterSlot, or includes unsupported node kinds
// (subqueries, aggregates, windows).
[[nodiscard]] inline std::optional<FeedbackKey> BuildCanonicalFeedbackKey(
    uint8_t op_tag, std::span<const RelationInstance> instances,
    std::span<const Expression> conjuncts,
    std::vector<std::string>* canon_phys_tables_out = nullptr) {
  if (instances.empty()) {
    return std::nullopt;
  }
  struct Node {
    std::string lower_alias;
    std::string lower_phys;
    uint64_t layout_generation{0};
    uint64_t local_pred_fp{0};
    uint64_t join_degree{0};
    std::vector<uint64_t> local_hashes;
  };
  std::vector<Node> nodes;
  nodes.reserve(instances.size());
  std::unordered_map<std::string, size_t> alias_idx;
  for (const RelationInstance& inst : instances) {
    const std::string la = AsciiToLower(inst.alias);
    const std::string lp = AsciiToLower(inst.physical_table);
    if (la.empty() || lp.empty() || alias_idx.contains(la)) {
      continue;
    }
    alias_idx.emplace(la, nodes.size());
    nodes.push_back(Node{
        .lower_alias = la,
        .lower_phys = lp,
        .layout_generation = inst.layout_generation,
        .local_pred_fp = 0,
        .join_degree = 0,
        .local_hashes = {},
    });
  }
  if (nodes.empty()) {
    return std::nullopt;
  }

  // Track columns already implied NOT NULL by a strict null-rejecting binary
  // comparison against another column or constant, so optimizer-injected
  // `IS NOT NULL col` conjuncts (which may be omitted on ParameterSlot plans)
  // do not split feedback keys for equivalent conjunctions.
  std::unordered_set<std::string> strict_non_null_cols;
  const std::string sole_lower_alias =
      nodes.size() == 1 ? nodes[0].lower_alias : std::string{};
  const auto col_key = [&](const Expression& e) -> std::string {
    const ColumnName& cn = e->AsColumnValue().GetColumnName();
    const std::string schema =
        cn.schema.empty() ? sole_lower_alias : AsciiToLower(cn.schema);
    return schema + '\x1f' + AsciiToLower(cn.name);
  };
  const auto is_simple_leaf = [](const Expression& e) noexcept {
    return e && (e->NodeKind() == TypeTag::kColumnValue ||
                 e->NodeKind() == TypeTag::kConstantValue);
  };
  for (const Expression& c : conjuncts) {
    if (!c || c->NodeKind() != TypeTag::kBinaryExp) {
      continue;
    }
    const BinaryExpression& b = c->AsBinaryExpression();
    switch (b.Op()) {
      case BinaryOperation::kEquals:
      case BinaryOperation::kNotEquals:
      case BinaryOperation::kLessThan:
      case BinaryOperation::kLessThanEquals:
      case BinaryOperation::kGreaterThan:
      case BinaryOperation::kGreaterThanEquals:
        if (is_simple_leaf(b.Left()) && is_simple_leaf(b.Right())) {
          if (b.Left()->NodeKind() == TypeTag::kColumnValue) {
            strict_non_null_cols.insert(col_key(b.Left()));
          }
          if (b.Right()->NodeKind() == TypeTag::kColumnValue) {
            strict_non_null_cols.insert(col_key(b.Right()));
          }
        }
        break;
      default:
        break;
    }
  }

  std::vector<Expression> active;
  active.reserve(conjuncts.size());
  for (const Expression& c : conjuncts) {
    if (!c || detail::IsConstTrueLiteral(c)) {
      continue;
    }
    if (!strict_non_null_cols.empty() && c->NodeKind() == TypeTag::kUnaryExp) {
      const UnaryExpression& u = c->AsUnaryExpression();
      if (u.Op() == UnaryOperation::kIsNotNull && u.Child() &&
          u.Child()->NodeKind() == TypeTag::kColumnValue &&
          strict_non_null_cols.contains(col_key(u.Child()))) {
        continue;
      }
    }
    active.push_back(c);
    std::unordered_set<std::string> touched;
    detail::CollectTouchedLowerAliases(c, &touched);
    if (touched.size() == 1) {
      const std::string& only = *touched.begin();
      if (const auto it = alias_idx.find(only); it != alias_idx.end()) {
        std::unordered_map<std::string, std::string> self_map{{only, "$self"}};
        auto fp = detail::HashFeedbackExpr(c, self_map, "$self", 0);
        if (!fp.has_value()) {
          return std::nullopt;
        }
        nodes[it->second].local_hashes.push_back(*fp);
      }
    } else if (touched.size() > 1) {
      for (const std::string& a : touched) {
        if (const auto it = alias_idx.find(a); it != alias_idx.end()) {
          ++nodes[it->second].join_degree;
        }
      }
    }
  }
  for (Node& n : nodes) {
    std::ranges::sort(n.local_hashes);
    n.local_hashes.erase(
        std::unique(n.local_hashes.begin(), n.local_hashes.end()),
        n.local_hashes.end());
    uint64_t fp = static_cast<uint64_t>(n.local_hashes.size());
    for (uint64_t lh : n.local_hashes) {
      fp = MixHash64(fp, lh);
    }
    n.local_pred_fp = SplitMix64Finalizer(fp);
  }
  std::ranges::sort(nodes, [](const Node& a, const Node& b) {
    if (a.lower_phys != b.lower_phys) return a.lower_phys < b.lower_phys;
    if (a.local_pred_fp != b.local_pred_fp) {
      return a.local_pred_fp < b.local_pred_fp;
    }
    if (a.join_degree != b.join_degree) return a.join_degree < b.join_degree;
    return a.lower_alias < b.lower_alias;
  });

  std::unordered_map<std::string, size_t> phys_ordinal;
  std::unordered_map<std::string, std::string> alias_to_canon;
  std::vector<std::string> canon_rels;
  canon_rels.reserve(nodes.size());
  for (const Node& n : nodes) {
    const size_t ord = phys_ordinal[n.lower_phys]++;
    std::string label = n.lower_phys + "#" + std::to_string(ord);
    alias_to_canon.emplace(n.lower_alias, label);
    canon_rels.push_back(std::move(label));
  }
  const std::string_view sole_canon = canon_rels.size() == 1
                                          ? std::string_view(canon_rels[0])
                                          : std::string_view{};

  std::vector<uint64_t> conj_hashes;
  conj_hashes.reserve(active.size());
  for (const Expression& c : active) {
    auto ch = detail::HashFeedbackExpr(c, alias_to_canon, sole_canon, 0);
    if (!ch.has_value()) {
      return std::nullopt;
    }
    conj_hashes.push_back(*ch);
  }
  std::ranges::sort(conj_hashes);
  conj_hashes.erase(std::unique(conj_hashes.begin(), conj_hashes.end()),
                    conj_hashes.end());

  uint64_t sig = SplitMix64(static_cast<uint64_t>(op_tag));
  sig = MixHash64(sig, static_cast<uint64_t>(canon_rels.size()));
  for (const std::string& cr : canon_rels) {
    sig = MixHash64(sig, detail::HashStr(cr));
  }
  sig = MixHash64(sig, static_cast<uint64_t>(conj_hashes.size()));
  for (uint64_t ch : conj_hashes) {
    sig = MixHash64(sig, ch);
  }

  std::vector<std::pair<std::string, uint64_t>> layout_pairs;
  layout_pairs.reserve(nodes.size());
  for (const Node& n : nodes) {
    layout_pairs.emplace_back(n.lower_phys, n.layout_generation);
  }
  std::ranges::sort(layout_pairs);
  uint64_t layout_hash = 0;
  for (const auto& [lp, gen] : layout_pairs) {
    layout_hash = MixHash64(layout_hash, MixHash64(detail::HashStr(lp), gen));
  }

  if (canon_phys_tables_out != nullptr) {
    canon_phys_tables_out->clear();
    canon_phys_tables_out->reserve(layout_pairs.size());
    for (const auto& [lp, gen] : layout_pairs) {
      (void)gen;
      if (canon_phys_tables_out->empty() ||
          canon_phys_tables_out->back() != lp) {
        canon_phys_tables_out->push_back(lp);
      }
    }
  }
  return FeedbackKey{.plan_signature = SplitMix64Finalizer(sig),
                     .layout_generation = SplitMix64Finalizer(layout_hash)};
}

struct FeedbackKeyHash {
  size_t operator()(const FeedbackKey& k) const noexcept {
    return static_cast<size_t>(
        HashCombine64(SplitMix64Finalizer(k.plan_signature),
                      SplitMix64Finalizer(k.layout_generation)));
  }
};

struct CardinalityObservation {
  double observed_rows{0.0};
  double estimated_rows{0.0};
  uint64_t sample_count{0};
};

// Bounded, session-scoped, LayoutGeneration-keyed LRU cardinality feedback
// cache (docs/ir/74-lambir.md §4.12):
//   - Strictly session-scoped; never mutates shared catalog TableStatistics or
//     cached LambPrograms.
//   - Accepts ONLY complete, untruncated observations (kComplete) that were
//     not pruned by an external runtime filter.
//   - Keyed by (plan_signature, layout_generation) and cleared on session
//     DML/DDL/ANALYZE or SchemaEpoch change (bumping `generation_` so
//     in-flight observers from before an invalidation cannot re-populate it).
//   - Bounded fixed LRU capacity; Lookup() refreshes recency.
class CeFeedbackCache {
 public:
  explicit CeFeedbackCache(size_t max_entries = kDefaultCeFeedbackCapacity)
      : max_entries_(max_entries == 0 ? 1 : max_entries) {}

  void Record(FeedbackKey key, double estimated_rows, double observed_rows,
              ObservationKind kind = ObservationKind::kComplete,
              std::span<const std::string> tables = {}) {
    RecordImpl(key, estimated_rows, observed_rows, kind, std::nullopt, tables);
  }

  // Records a complete observation only if no Clear()/epoch invalidation has
  // occurred since `expected_generation` was captured.
  void RecordIfGeneration(FeedbackKey key, double estimated_rows,
                          double observed_rows, uint64_t expected_generation,
                          ObservationKind kind = ObservationKind::kComplete,
                          std::span<const std::string> tables = {}) {
    RecordImpl(key, estimated_rows, observed_rows, kind, expected_generation,
               tables);
  }

  [[nodiscard]] std::optional<CardinalityObservation> Lookup(
      FeedbackKey key) const {
    std::scoped_lock lock(mu_);
    auto it = index_.find(key);
    if (it == index_.end()) {
      ++misses_;
      return std::nullopt;
    }
    lru_.splice(lru_.begin(), lru_, it->second);
    ++hits_;
    return it->second->obs;
  }

  // Read-only lookup without mutating hit/miss counters or LRU order (used by
  // PSP hysteresis checks in ServeFromPlanCache).
  [[nodiscard]] std::optional<CardinalityObservation> Peek(
      FeedbackKey key) const {
    std::scoped_lock lock(mu_);
    auto it = index_.find(key);
    return it == index_.end()
               ? std::nullopt
               : std::optional<CardinalityObservation>(it->second->obs);
  }

  // Clears cached observations whenever the observed database SchemaEpoch
  // changes. Returns true if an epoch change triggered invalidation.
  bool SyncSchemaEpoch(uint64_t epoch) {
    std::scoped_lock lock(mu_);
    if (!has_schema_epoch_) {
      schema_epoch_ = epoch;
      has_schema_epoch_ = true;
      return false;
    }
    if (schema_epoch_ == epoch) {
      return false;
    }
    schema_epoch_ = epoch;
    lru_.clear();
    index_.clear();
    table_stats_epochs_.clear();
    ++generation_;
    return true;
  }

  // Removes only observations referencing `canonical` (already lowercase),
  // preserving unrelated tables' cached feedback.
  bool InvalidateTable(std::string_view canonical) {
    std::scoped_lock lock(mu_);
    bool removed = false;
    for (auto it = lru_.begin(); it != lru_.end();) {
      const bool match = std::find(it->tables.begin(), it->tables.end(),
                                   canonical) != it->tables.end();
      if (match) {
        index_.erase(it->key);
        it = lru_.erase(it);
        removed = true;
      } else {
        ++it;
      }
    }
    // Always advance generation_ (even when no stored entry matched) so
    // in-flight observations begun before this invalidation are discarded.
    ++generation_;
    return removed;
  }

  // Tracks per-table TableStatsEpoch and invalidates only entries referencing
  // `canonical` when its committed stats epoch changes.
  bool SyncTableStatsEpoch(std::string_view canonical, uint64_t epoch) {
    std::scoped_lock lock(mu_);
    auto it = table_stats_epochs_.find(std::string(canonical));
    if (it == table_stats_epochs_.end()) {
      bool evicted = false;
      if (table_stats_epochs_.size() >= kMaxTrackedTableEpochs) {
        evicted = !lru_.empty();
        lru_.clear();
        index_.clear();
        table_stats_epochs_.clear();
        ++generation_;
      }
      table_stats_epochs_.emplace(std::string(canonical), epoch);
      return evicted;
    }
    if (it->second == epoch) {
      return false;
    }
    it->second = epoch;
    bool removed = false;
    for (auto lit = lru_.begin(); lit != lru_.end();) {
      const bool match = std::find(lit->tables.begin(), lit->tables.end(),
                                   canonical) != lit->tables.end();
      if (match) {
        index_.erase(lit->key);
        lit = lru_.erase(lit);
        removed = true;
      } else {
        ++lit;
      }
    }
    ++generation_;
    return removed;
  }

  void Clear() {
    std::scoped_lock lock(mu_);
    lru_.clear();
    index_.clear();
    table_stats_epochs_.clear();
    ++generation_;
  }

  [[nodiscard]] uint64_t Generation() const {
    std::scoped_lock lock(mu_);
    return generation_;
  }

  [[nodiscard]] size_t Size() const {
    std::scoped_lock lock(mu_);
    return lru_.size();
  }

  [[nodiscard]] uint64_t HitCount() const {
    std::scoped_lock lock(mu_);
    return hits_;
  }

  [[nodiscard]] uint64_t MissCount() const {
    std::scoped_lock lock(mu_);
    return misses_;
  }

 private:
  void RecordImpl(FeedbackKey key, double estimated_rows, double observed_rows,
                  ObservationKind kind,
                  std::optional<uint64_t> expected_generation,
                  std::span<const std::string> tables) {
    if (kind != ObservationKind::kComplete || !std::isfinite(observed_rows) ||
        observed_rows < 0.0 || !std::isfinite(estimated_rows) ||
        estimated_rows < 0.0) {
      return;
    }
    std::scoped_lock lock(mu_);
    if (expected_generation.has_value() &&
        generation_ != *expected_generation) {
      return;
    }
    if (auto it = index_.find(key); it != index_.end()) {
      auto& entry = it->second->obs;
      // Exponential moving average so noisy outliers dampen smoothly.
      entry.observed_rows = 0.5 * entry.observed_rows + 0.5 * observed_rows;
      entry.estimated_rows = estimated_rows;
      entry.sample_count += 1;
      if (it->second->tables.empty() && !tables.empty()) {
        it->second->tables.assign(tables.begin(), tables.end());
      }
      lru_.splice(lru_.begin(), lru_, it->second);
      return;
    }
    if (lru_.size() >= max_entries_) {
      index_.erase(lru_.back().key);
      lru_.pop_back();
    }
    lru_.push_front(Entry{
        .key = key,
        .obs = CardinalityObservation{.observed_rows = observed_rows,
                                      .estimated_rows = estimated_rows,
                                      .sample_count = 1},
        .tables = std::vector<std::string>(tables.begin(), tables.end()),
    });
    index_[key] = lru_.begin();
  }

  struct Entry {
    FeedbackKey key{};
    CardinalityObservation obs{};
    std::vector<std::string> tables;
  };
  static constexpr size_t kMaxTrackedTableEpochs = 4096;
  size_t max_entries_;
  mutable std::mutex mu_;
  mutable std::list<Entry> lru_;
  std::unordered_map<FeedbackKey, std::list<Entry>::iterator, FeedbackKeyHash>
      index_;
  std::unordered_map<std::string, uint64_t> table_stats_epochs_;
  mutable uint64_t hits_{0};
  mutable uint64_t misses_{0};
  uint64_t generation_{0};
  uint64_t schema_epoch_{0};
  bool has_schema_epoch_{false};
};

}  // namespace tinylamb::feedback

#endif  // TINYLAMB_EXECUTOR_DETAIL_CE_FEEDBACK_HPP
