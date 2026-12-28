/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_CE_FEEDBACK_HPP
#define TINYLAMB_EXECUTOR_DETAIL_CE_FEEDBACK_HPP

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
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

// Hashes a non-null, non-boolean literal's type/domain shape without its
// specific value payload so LEO-style template feedback generalizes safely
// across literals (e.g. `a = 10` -> `a = 11`) while separating NULL, NaN,
// unsigned, JSON, vector, collation, and NUMERIC scale domains.
[[nodiscard]] inline uint64_t HashLiteralShape(const Value& v) noexcept {
  const uint8_t coll = static_cast<uint8_t>(v.Collation());
  const bool is_nan =
      v.type == ValueType::kDouble && std::isnan(v.value.double_value);
  uint64_t h = MixHash64(0x111ULL, static_cast<uint64_t>(v.type));
  const uint64_t flags = (v.IsUnsigned() ? 1ULL : 0ULL) |
                         (v.IsJson() ? 2ULL : 0ULL) |
                         (v.IsVector() ? 4ULL : 0ULL) | (is_nan ? 8ULL : 0ULL) |
                         (static_cast<uint64_t>(coll) << 8U);
  h = MixHash64(h, flags);
  if (v.type == ValueType::kNumeric) {
    h = MixHash64(h, static_cast<uint64_t>(v.value.numeric_value.Scale()));
  }
  return h;
}

[[nodiscard]] inline uint64_t BucketInListSize(size_t n) noexcept {
  if (n <= 8) {
    return static_cast<uint64_t>(n);
  }
  return 8ULL + static_cast<uint64_t>(64 - std::countl_zero(n));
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
    std::string_view sole_canon_rel, uint32_t depth,
    bool generalize_literals = false, bool* generalized_any = nullptr) {
  if (!expr || depth > kMaxExprDepth) {
    return std::nullopt;
  }
  switch (expr->NodeKind()) {
    case TypeTag::kConstantValue: {
      if (const auto* ps = dynamic_cast<const ParameterSlot*>(expr.get());
          ps != nullptr && ps->UsesPreparedValues()) {
        return std::nullopt;
      }
      const Value& v = expr->AsConstantValue().GetValue();
      const bool is_bool_marker =
          v.type == ValueType::kInt64 && v.Collation() == 4;
      if (generalize_literals && !v.IsNull() && !is_bool_marker) {
        if (generalized_any != nullptr) {
          *generalized_any = true;
        }
        return MixHash64(0x111ULL, HashLiteralShape(v));
      }
      return MixHash64(0x101ULL, HashTypedValue(v));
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
          HashFeedbackExpr(u.Child(), alias_map, sole_canon_rel, depth + 1,
                           generalize_literals, generalized_any);
      if (!ch.has_value()) {
        return std::nullopt;
      }
      return MixHash64(0x303ULL ^ static_cast<uint64_t>(u.Op()), *ch);
    }
    case TypeTag::kBinaryExp: {
      const BinaryExpression& b = expr->AsBinaryExpression();
      auto lh = HashFeedbackExpr(b.Left(), alias_map, sole_canon_rel, depth + 1,
                                 generalize_literals, generalized_any);
      auto rh =
          HashFeedbackExpr(b.Right(), alias_map, sole_canon_rel, depth + 1,
                           generalize_literals, generalized_any);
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
          HashFeedbackExpr(in.child_, alias_map, sole_canon_rel, depth + 1,
                           generalize_literals, generalized_any);
      if (!ch.has_value()) {
        return std::nullopt;
      }
      if (generalize_literals && !in.list_.empty()) {
        bool all_gen_const = true;
        std::vector<uint64_t> shape_hashes;
        shape_hashes.reserve(in.list_.size());
        for (const Expression& item : in.list_) {
          if (!item || item->NodeKind() != TypeTag::kConstantValue) {
            all_gen_const = false;
            break;
          }
          if (const auto* ps = dynamic_cast<const ParameterSlot*>(item.get());
              ps != nullptr && ps->UsesPreparedValues()) {
            return std::nullopt;
          }
          const Value& v = item->AsConstantValue().GetValue();
          if (v.IsNull() ||
              (v.type == ValueType::kInt64 && v.Collation() == 4)) {
            all_gen_const = false;
            break;
          }
          shape_hashes.push_back(HashLiteralShape(v));
        }
        if (all_gen_const) {
          if (generalized_any != nullptr) {
            *generalized_any = true;
          }
          std::ranges::sort(shape_hashes);
          shape_hashes.erase(
              std::unique(shape_hashes.begin(), shape_hashes.end()),
              shape_hashes.end());
          uint64_t h = MixHash64(0x515ULL, *ch);
          h = MixHash64(h, BucketInListSize(in.list_.size()));
          for (uint64_t sh : shape_hashes) {
            h = MixHash64(h, sh);
          }
          return h;
        }
      }
      std::vector<uint64_t> item_hashes;
      item_hashes.reserve(in.list_.size());
      for (const Expression& item : in.list_) {
        auto ih = HashFeedbackExpr(item, alias_map, sole_canon_rel, depth + 1,
                                   generalize_literals, generalized_any);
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
        auto ch = HashFeedbackExpr(cond, alias_map, sole_canon_rel, depth + 1,
                                   generalize_literals, generalized_any);
        auto rh = HashFeedbackExpr(res, alias_map, sole_canon_rel, depth + 1,
                                   generalize_literals, generalized_any);
        if (!ch.has_value() || !rh.has_value()) {
          return std::nullopt;
        }
        h = MixHash64(h, *ch);
        h = MixHash64(h, *rh);
      }
      if (cs.else_clause_) {
        auto eh =
            HashFeedbackExpr(cs.else_clause_, alias_map, sole_canon_rel,
                             depth + 1, generalize_literals, generalized_any);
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
          HashFeedbackExpr(ca.Child(), alias_map, sole_canon_rel, depth + 1,
                           generalize_literals, generalized_any);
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
        auto ah = HashFeedbackExpr(arg, alias_map, sole_canon_rel, depth + 1,
                                   generalize_literals, generalized_any);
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
        auto eh = HashFeedbackExpr(elem, alias_map, sole_canon_rel, depth + 1,
                                   generalize_literals, generalized_any);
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

namespace detail {

[[nodiscard]] inline std::optional<FeedbackKey> BuildCanonicalFeedbackKeyImpl(
    uint8_t op_tag, std::span<const RelationInstance> instances,
    std::span<const Expression> conjuncts, bool generalize_literals,
    std::vector<std::string>* canon_phys_tables_out) {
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
        auto fp = detail::HashFeedbackExpr(c, self_map, "$self", 0,
                                           generalize_literals, nullptr);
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

  bool generalized_any = false;
  std::vector<uint64_t> conj_hashes;
  conj_hashes.reserve(active.size());
  for (const Expression& c : active) {
    auto ch = detail::HashFeedbackExpr(c, alias_to_canon, sole_canon, 0,
                                       generalize_literals, &generalized_any);
    if (!ch.has_value()) {
      return std::nullopt;
    }
    conj_hashes.push_back(*ch);
  }
  if (generalize_literals && !generalized_any) {
    return std::nullopt;
  }
  std::ranges::sort(conj_hashes);
  conj_hashes.erase(std::unique(conj_hashes.begin(), conj_hashes.end()),
                    conj_hashes.end());

  uint64_t sig = SplitMix64(static_cast<uint64_t>(op_tag));
  if (generalize_literals) {
    sig = MixHash64(sig, 0x544D504C5F5631ULL);
  }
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
  return FeedbackKey{
      .plan_signature = SplitMix64Finalizer(sig),
      .layout_generation =
          generalize_literals ? uint64_t{0} : SplitMix64Finalizer(layout_hash)};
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
  return detail::BuildCanonicalFeedbackKeyImpl(op_tag, instances, conjuncts,
                                               /*generalize_literals=*/false,
                                               canon_phys_tables_out);
}

// Builds a LEO-style template FeedbackKey that abstracts non-null, non-boolean
// literal values into type/domain shapes (preserving NULL, NaN, boolean,
// collation, unsigned, JSON, vector, NUMERIC scale, and bucketed IN-list size).
// Template keys omit per-row `layout_generation` (set to 0) because template
// selectivity multipliers remain valid across small DML below the drift
// threshold and are invalidated explicitly via SchemaEpoch, TableStatsEpoch,
// drift-thresholded RecordTableDml / SyncTableDriftEpoch, or InvalidateTable.
// Returns std::nullopt when no literal was generalized (so literal-free shapes
// rely solely on their exact canonical key).
[[nodiscard]] inline std::optional<FeedbackKey> BuildTemplateFeedbackKey(
    uint8_t op_tag, std::span<const RelationInstance> instances,
    std::span<const Expression> conjuncts,
    std::vector<std::string>* canon_phys_tables_out = nullptr) {
  return detail::BuildCanonicalFeedbackKeyImpl(op_tag, instances, conjuncts,
                                               /*generalize_literals=*/true,
                                               canon_phys_tables_out);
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

// LEO / SQL Server-style template-level selectivity correction summary.
// Tracks an exponential moving average of log((observed + 1) / (estimated + 1))
// with Bayesian shrinkage toward 1.0 so literal-generalized adjustments dampen
// safely across skewed values.
struct TemplateObservation {
  double log_ratio_ema{0.0};
  uint64_t sample_count{0};
};

struct CeFeedbackSnapshot {
  struct ExactEntry {
    FeedbackKey key{};
    CardinalityObservation obs{};
    std::vector<std::string> tables;
  };
  struct TemplateEntry {
    FeedbackKey key{};
    TemplateObservation obs{};
    std::vector<std::string> tables;
  };
  bool has_schema_epoch{false};
  uint64_t schema_epoch{0};
  std::vector<ExactEntry> exact_entries;
  std::vector<TemplateEntry> template_entries;
};

// Bounded, session-scoped, LayoutGeneration-keyed LRU cardinality feedback
// cache (docs/ir/74-lambir.md §4.12):
//   - Strictly session-scoped; never mutates shared catalog TableStatistics or
//     cached LambPrograms.
//   - Accepts ONLY complete, untruncated observations (kComplete) that were
//     not pruned by an external runtime filter.
//   - Keyed by (plan_signature, layout_generation) for both exact literal keys
//     and LEO-style generalized template correction multipliers, and cleared on
//     session DML/DDL/ANALYZE or SchemaEpoch change (bumping `generation_` so
//     in-flight observers from before an invalidation cannot re-populate it).
//   - Bounded fixed LRU capacity; Lookup() refreshes recency.
class CeFeedbackCache {
 public:
  static constexpr double kTemplateMinRawRatio = 1e-3;
  static constexpr double kTemplateMaxRawRatio = 1e3;
  static constexpr double kTemplateMinMultiplier = 0.01;
  static constexpr double kTemplateMaxMultiplier = 100.0;
  static constexpr double kTemplatePriorWeight = 1.0;
  static constexpr double kTemplateNoiseLow = 0.75;
  static constexpr double kTemplateNoiseHigh = 4.0 / 3.0;
  static constexpr uint64_t kDmlDriftMinRows = 64;
  static constexpr uint64_t kDmlDriftDenominator = 10;

  [[nodiscard]] static constexpr uint64_t DmlDriftThreshold(
      uint64_t baseline_rows) noexcept {
    return std::max<uint64_t>(kDmlDriftMinRows,
                              baseline_rows / kDmlDriftDenominator);
  }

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

  void RecordTemplate(FeedbackKey template_key, double estimated_rows,
                      double observed_rows,
                      ObservationKind kind = ObservationKind::kComplete,
                      std::span<const std::string> tables = {}) {
    RecordTemplateImpl(template_key, estimated_rows, observed_rows, kind,
                       std::nullopt, tables);
  }

  void RecordTemplateIfGeneration(
      FeedbackKey template_key, double estimated_rows, double observed_rows,
      uint64_t expected_generation,
      ObservationKind kind = ObservationKind::kComplete,
      std::span<const std::string> tables = {}) {
    RecordTemplateImpl(template_key, estimated_rows, observed_rows, kind,
                       expected_generation, tables);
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

  [[nodiscard]] std::optional<double> LookupTemplateMultiplier(
      FeedbackKey template_key) const {
    std::scoped_lock lock(mu_);
    auto it = template_index_.find(template_key);
    if (it == template_index_.end()) {
      ++template_misses_;
      return std::nullopt;
    }
    template_lru_.splice(template_lru_.begin(), template_lru_, it->second);
    ++template_hits_;
    return ComputeShrunkMultiplier(it->second->obs);
  }

  [[nodiscard]] std::optional<double> PeekTemplateMultiplier(
      FeedbackKey template_key) const {
    std::scoped_lock lock(mu_);
    auto it = template_index_.find(template_key);
    if (it == template_index_.end()) {
      return std::nullopt;
    }
    return ComputeShrunkMultiplier(it->second->obs);
  }

  [[nodiscard]] std::optional<TemplateObservation> PeekTemplateObservation(
      FeedbackKey template_key) const {
    std::scoped_lock lock(mu_);
    auto it = template_index_.find(template_key);
    return it == template_index_.end()
               ? std::nullopt
               : std::optional<TemplateObservation>(it->second->obs);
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
    template_lru_.clear();
    template_index_.clear();
    table_stats_epochs_.clear();
    table_drift_epochs_.clear();
    table_dml_deltas_.clear();
    ++generation_;
    return true;
  }

  // Removes all observations (exact and template) referencing `canonical`
  // (already lowercase), preserving unrelated tables' cached feedback.
  bool InvalidateTable(std::string_view canonical) {
    std::scoped_lock lock(mu_);
    bool removed = EraseExactForTableLocked(canonical);
    removed |= EraseTemplateForTableLocked(canonical);
    table_dml_deltas_.erase(std::string(canonical));
    // Always advance generation_ (even when no stored entry matched) so
    // in-flight observations begun before this invalidation are discarded.
    ++generation_;
    return removed;
  }

  // Removes only exact absolute-count observations referencing `canonical`
  // (already lowercase), preserving template selectivity-ratio entries and
  // cumulative DML drift counters until the drift threshold is reached.
  bool InvalidateTableExact(std::string_view canonical) {
    std::scoped_lock lock(mu_);
    const bool removed = EraseExactForTableLocked(canonical);
    ++generation_;
    return removed;
  }

  // Records `mutated_rows` of DML against `canonical` (already lowercase).
  // Exact absolute-count entries are invalidated immediately; template
  // selectivity-ratio entries survive small DML until cumulative delta reaches
  // `DmlDriftThreshold(baseline_rows)` or a delete wipes `>= baseline_rows`.
  bool RecordTableDml(std::string_view canonical, uint64_t mutated_rows,
                      uint64_t baseline_rows, bool is_delete = false) {
    std::scoped_lock lock(mu_);
    bool removed = EraseExactForTableLocked(canonical);
    if (mutated_rows > 0 && !canonical.empty() &&
        HasTemplateForTableLocked(canonical)) {
      const std::string key(canonical);
      if (!table_dml_deltas_.contains(key) &&
          table_dml_deltas_.size() >= kMaxTrackedTableEpochs) {
        removed |= !template_lru_.empty();
        template_lru_.clear();
        template_index_.clear();
        table_dml_deltas_.clear();
      } else {
        TableDmlDelta& delta = table_dml_deltas_[key];
        delta.total = SaturatingAdd(delta.total, mutated_rows);
        if (is_delete) {
          delta.deleted = SaturatingAdd(delta.deleted, mutated_rows);
        }
        const bool wiped_all =
            is_delete && baseline_rows > 0 && delta.deleted >= baseline_rows;
        if (delta.total >= DmlDriftThreshold(baseline_rows) || wiped_all) {
          removed |= EraseTemplateForTableLocked(canonical);
          table_dml_deltas_.erase(key);
        }
      }
    }
    if (mutated_rows > 0 || removed) {
      ++generation_;
    }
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
        evicted = !lru_.empty() || !template_lru_.empty();
        lru_.clear();
        index_.clear();
        template_lru_.clear();
        template_index_.clear();
        table_stats_epochs_.clear();
        table_drift_epochs_.clear();
        table_dml_deltas_.clear();
        ++generation_;
      }
      table_stats_epochs_.emplace(std::string(canonical), epoch);
      return evicted;
    }
    if (it->second == epoch) {
      return false;
    }
    it->second = epoch;
    bool removed = EraseExactForTableLocked(canonical);
    removed |= EraseTemplateForTableLocked(canonical);
    table_dml_deltas_.erase(std::string(canonical));
    ++generation_;
    return removed;
  }

  // Tracks per-table committed template-drift epochs (bumped when another
  // session's DML crosses the drift threshold or TRUNCATEs the table).
  bool SyncTableDriftEpoch(std::string_view canonical, uint64_t epoch) {
    std::scoped_lock lock(mu_);
    const std::string key(canonical);
    auto it = table_drift_epochs_.find(key);
    if (it == table_drift_epochs_.end()) {
      bool removed = false;
      if (epoch != 0 && HasTemplateForTableLocked(canonical)) {
        removed = EraseTemplateForTableLocked(canonical);
        table_dml_deltas_.erase(key);
        ++generation_;
      }
      if (table_drift_epochs_.size() >= kMaxTrackedTableEpochs) {
        removed |= !template_lru_.empty();
        template_lru_.clear();
        template_index_.clear();
        table_dml_deltas_.clear();
        table_drift_epochs_.clear();
        ++generation_;
      }
      table_drift_epochs_.emplace(key, epoch);
      return removed;
    }
    if (it->second == epoch) {
      return false;
    }
    it->second = epoch;
    const bool removed = EraseTemplateForTableLocked(canonical);
    table_dml_deltas_.erase(key);
    ++generation_;
    return removed;
  }

  void Clear() {
    std::scoped_lock lock(mu_);
    lru_.clear();
    index_.clear();
    template_lru_.clear();
    template_index_.clear();
    table_stats_epochs_.clear();
    table_drift_epochs_.clear();
    table_dml_deltas_.clear();
    ++generation_;
  }

  // Explicit opt-in session snapshot export/import hook. Shared catalog
  // TableStatistics remain immutable; imported entries remain scoped by
  // LayoutGeneration and SchemaEpoch and bounded by max_entries_.
  [[nodiscard]] CeFeedbackSnapshot ExportSnapshot() const {
    std::scoped_lock lock(mu_);
    CeFeedbackSnapshot snap;
    snap.has_schema_epoch = has_schema_epoch_;
    snap.schema_epoch = schema_epoch_;
    snap.exact_entries.reserve(lru_.size());
    for (const Entry& e : lru_) {
      snap.exact_entries.push_back(CeFeedbackSnapshot::ExactEntry{
          .key = e.key, .obs = e.obs, .tables = e.tables});
    }
    snap.template_entries.reserve(template_lru_.size());
    for (const TemplateEntry& e : template_lru_) {
      snap.template_entries.push_back(CeFeedbackSnapshot::TemplateEntry{
          .key = e.key, .obs = e.obs, .tables = e.tables});
    }
    return snap;
  }

  bool ImportSnapshot(const CeFeedbackSnapshot& snap) {
    std::scoped_lock lock(mu_);
    if (has_schema_epoch_ && snap.has_schema_epoch &&
        schema_epoch_ != snap.schema_epoch) {
      return false;
    }
    if (!has_schema_epoch_ && snap.has_schema_epoch) {
      schema_epoch_ = snap.schema_epoch;
      has_schema_epoch_ = true;
    }
    // Insert from oldest to newest so MRU order is preserved within capacity.
    for (auto it = snap.exact_entries.rbegin(); it != snap.exact_entries.rend();
         ++it) {
      if (!std::isfinite(it->obs.observed_rows) ||
          it->obs.observed_rows < 0.0 ||
          !std::isfinite(it->obs.estimated_rows) ||
          it->obs.estimated_rows < 0.0 || it->obs.sample_count == 0) {
        continue;
      }
      if (auto ex = index_.find(it->key); ex != index_.end()) {
        ex->second->obs = it->obs;
        ex->second->tables = it->tables;
        lru_.splice(lru_.begin(), lru_, ex->second);
        continue;
      }
      if (lru_.size() >= max_entries_) {
        index_.erase(lru_.back().key);
        lru_.pop_back();
      }
      lru_.push_front(
          Entry{.key = it->key, .obs = it->obs, .tables = it->tables});
      index_[it->key] = lru_.begin();
    }
    for (auto it = snap.template_entries.rbegin();
         it != snap.template_entries.rend(); ++it) {
      if (!std::isfinite(it->obs.log_ratio_ema) || it->obs.sample_count == 0) {
        continue;
      }
      if (auto ex = template_index_.find(it->key);
          ex != template_index_.end()) {
        ex->second->obs = it->obs;
        ex->second->tables = it->tables;
        template_lru_.splice(template_lru_.begin(), template_lru_, ex->second);
        continue;
      }
      if (template_lru_.size() >= max_entries_) {
        std::vector<std::string> evicted_tables;
        if (!table_dml_deltas_.empty()) {
          evicted_tables = std::move(template_lru_.back().tables);
        }
        template_index_.erase(template_lru_.back().key);
        template_lru_.pop_back();
        PruneUnusedDmlDeltasLocked(evicted_tables);
      }
      template_lru_.push_front(
          TemplateEntry{.key = it->key, .obs = it->obs, .tables = it->tables});
      template_index_[it->key] = template_lru_.begin();
    }
    return true;
  }

  [[nodiscard]] uint64_t Generation() const {
    std::scoped_lock lock(mu_);
    return generation_;
  }

  [[nodiscard]] size_t Size() const {
    std::scoped_lock lock(mu_);
    return lru_.size();
  }

  [[nodiscard]] size_t TemplateSize() const {
    std::scoped_lock lock(mu_);
    return template_lru_.size();
  }

  [[nodiscard]] size_t TrackedDmlDeltaCount() const {
    std::scoped_lock lock(mu_);
    return table_dml_deltas_.size();
  }

  [[nodiscard]] uint64_t HitCount() const {
    std::scoped_lock lock(mu_);
    return hits_;
  }

  [[nodiscard]] uint64_t MissCount() const {
    std::scoped_lock lock(mu_);
    return misses_;
  }

  [[nodiscard]] uint64_t TemplateHitCount() const {
    std::scoped_lock lock(mu_);
    return template_hits_;
  }

  [[nodiscard]] uint64_t TemplateMissCount() const {
    std::scoped_lock lock(mu_);
    return template_misses_;
  }

 private:
  [[nodiscard]] static constexpr uint64_t SaturatingAdd(uint64_t a,
                                                        uint64_t b) noexcept {
    constexpr uint64_t kMax = std::numeric_limits<uint64_t>::max();
    return a > kMax - b ? kMax : a + b;
  }

  bool EraseExactForTableLocked(std::string_view canonical) {
    bool removed = false;
    for (auto it = lru_.begin(); it != lru_.end();) {
      if (std::find(it->tables.begin(), it->tables.end(), canonical) !=
          it->tables.end()) {
        index_.erase(it->key);
        it = lru_.erase(it);
        removed = true;
      } else {
        ++it;
      }
    }
    return removed;
  }

  bool EraseTemplateForTableLocked(std::string_view canonical) {
    bool removed = false;
    for (auto it = template_lru_.begin(); it != template_lru_.end();) {
      if (std::find(it->tables.begin(), it->tables.end(), canonical) !=
          it->tables.end()) {
        template_index_.erase(it->key);
        it = template_lru_.erase(it);
        removed = true;
      } else {
        ++it;
      }
    }
    return removed;
  }

  [[nodiscard]] bool HasTemplateForTableLocked(
      std::string_view canonical) const {
    return std::ranges::any_of(template_lru_, [&](const auto& entry) {
      return std::find(entry.tables.begin(), entry.tables.end(), canonical) !=
             entry.tables.end();
    });
  }

  void PruneUnusedDmlDeltasLocked(std::span<const std::string> tables) {
    if (table_dml_deltas_.empty() || tables.empty()) {
      return;
    }
    for (const std::string& t : tables) {
      if (table_dml_deltas_.contains(t) && !HasTemplateForTableLocked(t)) {
        table_dml_deltas_.erase(t);
      }
    }
  }
  [[nodiscard]] static std::optional<double> ComputeShrunkMultiplier(
      const TemplateObservation& obs) noexcept {
    if (obs.sample_count == 0 || !std::isfinite(obs.log_ratio_ema)) {
      return std::nullopt;
    }
    const double n = static_cast<double>(obs.sample_count);
    const double weight = n / (n + kTemplatePriorWeight);
    const double mult =
        std::clamp(std::exp(weight * obs.log_ratio_ema), kTemplateMinMultiplier,
                   kTemplateMaxMultiplier);
    if (!std::isfinite(mult) ||
        (mult >= kTemplateNoiseLow && mult <= kTemplateNoiseHigh)) {
      return std::nullopt;
    }
    return mult;
  }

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

  void RecordTemplateImpl(FeedbackKey template_key, double estimated_rows,
                          double observed_rows, ObservationKind kind,
                          std::optional<uint64_t> expected_generation,
                          std::span<const std::string> tables) {
    if (kind != ObservationKind::kComplete || !std::isfinite(observed_rows) ||
        observed_rows < 0.0 || !std::isfinite(estimated_rows) ||
        estimated_rows < 0.0) {
      return;
    }
    const double raw_ratio =
        std::clamp((observed_rows + 1.0) / (estimated_rows + 1.0),
                   kTemplateMinRawRatio, kTemplateMaxRawRatio);
    const double log_ratio = std::log(raw_ratio);
    if (!std::isfinite(log_ratio)) {
      return;
    }
    std::scoped_lock lock(mu_);
    if (expected_generation.has_value() &&
        generation_ != *expected_generation) {
      return;
    }
    if (auto it = template_index_.find(template_key);
        it != template_index_.end()) {
      auto& entry = it->second->obs;
      entry.log_ratio_ema = 0.5 * entry.log_ratio_ema + 0.5 * log_ratio;
      entry.sample_count += 1;
      if (it->second->tables.empty() && !tables.empty()) {
        it->second->tables.assign(tables.begin(), tables.end());
      }
      template_lru_.splice(template_lru_.begin(), template_lru_, it->second);
      return;
    }
    if (template_lru_.size() >= max_entries_) {
      std::vector<std::string> evicted_tables;
      if (!table_dml_deltas_.empty()) {
        evicted_tables = std::move(template_lru_.back().tables);
      }
      template_index_.erase(template_lru_.back().key);
      template_lru_.pop_back();
      PruneUnusedDmlDeltasLocked(evicted_tables);
    }
    template_lru_.push_front(TemplateEntry{
        .key = template_key,
        .obs =
            TemplateObservation{.log_ratio_ema = log_ratio, .sample_count = 1},
        .tables = std::vector<std::string>(tables.begin(), tables.end()),
    });
    template_index_[template_key] = template_lru_.begin();
  }

  struct Entry {
    FeedbackKey key{};
    CardinalityObservation obs{};
    std::vector<std::string> tables;
  };
  struct TemplateEntry {
    FeedbackKey key{};
    TemplateObservation obs{};
    std::vector<std::string> tables;
  };
  struct TableDmlDelta {
    uint64_t total{0};
    uint64_t deleted{0};
  };
  static constexpr size_t kMaxTrackedTableEpochs = 4096;
  size_t max_entries_;
  mutable std::mutex mu_;
  mutable std::list<Entry> lru_;
  std::unordered_map<FeedbackKey, std::list<Entry>::iterator, FeedbackKeyHash>
      index_;
  mutable std::list<TemplateEntry> template_lru_;
  std::unordered_map<FeedbackKey, std::list<TemplateEntry>::iterator,
                     FeedbackKeyHash>
      template_index_;
  std::unordered_map<std::string, uint64_t> table_stats_epochs_;
  std::unordered_map<std::string, uint64_t> table_drift_epochs_;
  std::unordered_map<std::string, TableDmlDelta> table_dml_deltas_;
  mutable uint64_t hits_{0};
  mutable uint64_t misses_{0};
  mutable uint64_t template_hits_{0};
  mutable uint64_t template_misses_{0};
  uint64_t generation_{0};
  uint64_t schema_epoch_{0};
  bool has_schema_epoch_{false};
};

}  // namespace tinylamb::feedback

#endif  // TINYLAMB_EXECUTOR_DETAIL_CE_FEEDBACK_HPP
