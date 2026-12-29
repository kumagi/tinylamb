/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_SEARCH_ORDER_FSM_HPP
#define TINYLAMB_PLAN_SEARCH_ORDER_FSM_HPP

#include <algorithm>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/flat_hash_map.hpp"
#include "common/hash.hpp"
#include "plan/ir/column_id.hpp"
#include "type/collation.hpp"

namespace tinylamb::cascades {

namespace detail {

// Normalizes equality/determination collation strength: kNone and kBinary are
// both exact byte order, whereas kCaseInsensitive is strictly coarser.
[[nodiscard]] constexpr Collation CanonicalEqCollation(Collation c) noexcept {
  return c == Collation::kCaseInsensitive ? Collation::kCaseInsensitive
                                          : Collation::kBinary;
}

template <typename ColT>
struct ColCollKey {
  ColT col{};
  Collation coll{Collation::kBinary};

  constexpr bool operator==(const ColCollKey&) const noexcept = default;
};

template <typename ColT, typename ColHash = std::hash<ColT>>
struct ColCollKeyHash {
  size_t operator()(const ColCollKey<ColT>& k) const noexcept {
    const size_t h1 = ColHash{}(k.col);
    const size_t h2 = std::hash<uint8_t>{}(static_cast<uint8_t>(k.coll));
    return h1 ^ (h2 + 0x9e3779b97f4a7c15ULL + (h1 << 6) + (h1 >> 2));
  }
};

}  // namespace detail

template <typename ColT>
struct BasicOrderKeySpec {
  ColT column{};
  bool ascending{true};
  std::optional<bool> nulls_first{std::nullopt};
  Collation collation{Collation::kNone};

  // Default NULL ordering matches SortKeyOrder (nulls_first = ascending).
  // `not_null` relaxes nulls_first mismatch when the key cannot contain NULL.
  // Collation requires exact match for ordering direction: binary sort order
  // (e.g. "A" < "Z" < "a") does NOT satisfy und:ci sort order ("A" < "a" <
  // "Z").
  [[nodiscard]] bool DirectionMatches(const BasicOrderKeySpec& req,
                                      bool not_null = false) const noexcept {
    if (ascending != req.ascending || collation != req.collation) {
      return false;
    }
    if (!not_null) {
      const bool prov_nf = nulls_first.value_or(ascending);
      const bool req_nf = req.nulls_first.value_or(req.ascending);
      if (prov_nf != req_nf) {
        return false;
      }
    }
    return true;
  }
};

template <typename ColT>
struct BasicFunctionalDep {
  std::vector<ColT> determinant;
  std::vector<ColT> dependent;
  Collation det_collation{Collation::kNone};
  Collation dep_collation{Collation::kNone};
};

// Neumann-Moerkotte (2004) ordering equivalence & functional-dependency
// satisfaction engine. Proves whether a provided physical ordering satisfies
// a required ordering modulo:
//   1. Constant columns (col = literal) — trivially ordered anywhere.
//   2. Equivalence classes (col_a = col_b) — interchangeable ordering keys.
//   3. Functional dependencies (LHS -> RHS) — once every LHS column is
//      determined by constants or earlier provided keys, RHS is determined.
//
// Equivalence, constancy, and determination are tracked per (column, collation)
// where binary/byte-order (kNone/kBinary) is strictly finer than und:ci
// (kCaseInsensitive): binary equality/constancy/determination implies und:ci,
// never the reverse.
template <typename ColT>
class BasicOrderingEquivalenceSet {
 public:
  using KeySpec = BasicOrderKeySpec<ColT>;
  using Dep = BasicFunctionalDep<ColT>;
  using Key = detail::ColCollKey<ColT>;
  using KeyHash = detail::ColCollKeyHash<ColT>;

  void AddConstant(ColT col, Collation collation = Collation::kNone) {
    const Collation c = detail::CanonicalEqCollation(collation);
    constants_.insert(FindKey(Key{col, c}));
    if (c == Collation::kBinary) {
      constants_.insert(
          FindKey(Key{std::move(col), Collation::kCaseInsensitive}));
    }
  }

  void AddEquivalence(const ColT& a, const ColT& b,
                      Collation collation = Collation::kNone) {
    const Collation c = detail::CanonicalEqCollation(collation);
    UnionAt(a, b, c);
    if (c == Collation::kBinary) {
      UnionAt(a, b, Collation::kCaseInsensitive);
    }
  }

  void AddFunctionalDep(Dep fd) { fds_.push_back(std::move(fd)); }

  [[nodiscard]] ColT Find(const ColT& col,
                          Collation collation = Collation::kNone) const {
    return FindKey(Key{col, detail::CanonicalEqCollation(collation)}).col;
  }

  [[nodiscard]] bool IsConstant(const ColT& col,
                                Collation collation = Collation::kNone) const {
    return constants_.contains(
        FindKey(Key{col, detail::CanonicalEqCollation(collation)}));
  }

  [[nodiscard]] bool Equivalent(const ColT& a, const ColT& b,
                                Collation collation = Collation::kNone) const {
    if (a == b) {
      return true;
    }
    const Collation c = detail::CanonicalEqCollation(collation);
    return FindKey(Key{a, c}).col == FindKey(Key{b, c}).col;
  }

  [[nodiscard]] bool Satisfies(
      const std::vector<KeySpec>& provided,
      const std::vector<KeySpec>& required,
      const plan_ir::IdBitSet& not_null_cols = {}) const
    requires std::same_as<ColT, plan_ir::ColumnId>
  {
    std::unordered_set<Key, KeyHash> determined;
    auto mark_determined = [&](const ColT& col, Collation c) -> bool {
      const bool added = determined.insert(FindKey(Key{col, c})).second;
      if (c == Collation::kBinary) {
        return determined.insert(FindKey(Key{col, Collation::kCaseInsensitive}))
                   .second ||
               added;
      }
      return added;
    };
    auto is_determined = [&](const ColT& col, Collation c) -> bool {
      return determined.contains(FindKey(Key{col, c}));
    };

    for (const Key& ck : constants_) {
      mark_determined(ck.col, ck.coll);
    }

    auto close_under_fds = [&]() {
      bool changed = true;
      while (changed) {
        changed = false;
        for (const Dep& fd : fds_) {
          if (fd.determinant.empty()) continue;
          const Collation det_c =
              detail::CanonicalEqCollation(fd.det_collation);
          const Collation dep_c =
              detail::CanonicalEqCollation(fd.dep_collation);
          const bool lhs_ready = std::ranges::all_of(
              fd.determinant,
              [&](const ColT& d) { return is_determined(d, det_c); });
          if (!lhs_ready) continue;
          for (const ColT& rhs : fd.dependent) {
            if (mark_determined(rhs, dep_c)) {
              changed = true;
            }
          }
        }
      }
    };
    close_under_fds();

    size_t pi = 0;
    for (const KeySpec& req : required) {
      const Collation rc = detail::CanonicalEqCollation(req.collation);
      if (is_determined(req.column, rc)) {
        continue;
      }
      while (pi < provided.size() &&
             is_determined(provided[pi].column, detail::CanonicalEqCollation(
                                                    provided[pi].collation))) {
        ++pi;
      }
      if (pi >= provided.size()) {
        return false;
      }
      const KeySpec& prov = provided[pi];
      const bool not_null =
          (prov.column.Valid() && not_null_cols.Test(prov.column.value)) ||
          (req.column.Valid() && not_null_cols.Test(req.column.value));
      if (FindKey(Key{prov.column, rc}).col !=
              FindKey(Key{req.column, rc}).col ||
          !prov.DirectionMatches(req, not_null)) {
        return false;
      }
      mark_determined(req.column, rc);
      close_under_fds();
      ++pi;
    }
    return true;
  }

 private:
  [[nodiscard]] Key FindKey(const Key& k) const {
    auto it = parent_.find(k);
    if (it == parent_.end() || it->second == k) {
      return k;
    }
    Key cur = it->second;
    while (true) {
      auto next = parent_.find(cur);
      if (next == parent_.end() || next->second == cur) {
        return cur;
      }
      cur = next->second;
    }
  }

  void UnionAt(const ColT& a, const ColT& b, Collation c) {
    const Key ra = FindKey(Key{a, c});
    const Key rb = FindKey(Key{b, c});
    if (ra != rb) {
      parent_[rb] = ra;
      if (constants_.contains(rb)) {
        constants_.insert(ra);
      }
    }
  }

  std::unordered_map<Key, Key, KeyHash> parent_;
  std::unordered_set<Key, KeyHash> constants_;
  std::vector<Dep> fds_;
};

using ColumnOrderKeySpec = BasicOrderKeySpec<plan_ir::ColumnId>;
using ColumnFunctionalDep = BasicFunctionalDep<plan_ir::ColumnId>;
using ColumnOrderingEquivalenceSet =
    BasicOrderingEquivalenceSet<plan_ir::ColumnId>;

// Canonical resolved ordering key atom for OrderDfsa. `nulls_first` is always
// resolved (default = ascending), and `collation` is normalized to kBinary or
// kCaseInsensitive.
struct OrderAtom {
  plan_ir::ColumnId column{};
  bool ascending{true};
  bool nulls_first{true};
  Collation collation{Collation::kBinary};

  constexpr bool operator==(const OrderAtom&) const noexcept = default;
  constexpr auto operator<=>(const OrderAtom&) const noexcept = default;
};

// Neumann-Moerkotte (2004) interned ordering DFSA.
// Assigns compact uint32_t state IDs to canonical interesting orderings and
// all of their non-empty prefixes, and caches per-group state reduction,
// satisfaction, and longest-prefix transitions modulo constants, equivalence
// classes, functional dependencies, and NOT NULL constraints under the
// collation lattice (kBinary strictly finer than kCaseInsensitive).
class OrderDfsa {
 public:
  static constexpr uint32_t kAnyOrder = 0;
  static constexpr uint32_t kOverflowState =
      std::numeric_limits<uint32_t>::max();
  static constexpr size_t kMaxStates = 4096;

  struct GroupContext {
    ColumnOrderingEquivalenceSet oeq{};
    plan_ir::IdBitSet not_null{};
    std::vector<ColumnOrderingEquivalenceSet::Key> constants_seed{};
    std::vector<ColumnFunctionalDep> fds{};
    FlatHashMap<uint32_t, uint32_t> reduced_cache{};
    FlatHashMap<uint64_t, uint8_t> satisfies_cache{};

    void AddConstant(plan_ir::ColumnId col,
                     Collation coll = Collation::kBinary) {
      const Collation c = detail::CanonicalEqCollation(coll);
      oeq.AddConstant(col, c);
      constants_seed.push_back(ColumnOrderingEquivalenceSet::Key{col, c});
      reduced_cache.clear();
      satisfies_cache.clear();
    }

    void AddEquivalence(plan_ir::ColumnId a, plan_ir::ColumnId b,
                        Collation coll = Collation::kBinary) {
      oeq.AddEquivalence(a, b, detail::CanonicalEqCollation(coll));
      reduced_cache.clear();
      satisfies_cache.clear();
    }

    void AddFunctionalDep(ColumnFunctionalDep fd) {
      fds.push_back(fd);
      oeq.AddFunctionalDep(std::move(fd));
      reduced_cache.clear();
      satisfies_cache.clear();
    }
  };

  OrderDfsa() { states_.push_back(StateEntry{}); }

  void Clear() {
    states_.clear();
    hash_buckets_.clear();
    states_.push_back(StateEntry{});
  }

  [[nodiscard]] size_t StateCountForTest() const noexcept {
    return states_.size();
  }

  [[nodiscard]] uint32_t Intern(std::span<const OrderAtom> keys) {
    if (keys.empty()) {
      return kAnyOrder;
    }
    OrderAtom stack_buf[8];
    std::vector<OrderAtom> heap_buf;
    std::span<const OrderAtom> canon = keys;
    const bool needs_norm = std::ranges::any_of(keys, [](const OrderAtom& a) {
      return a.collation == Collation::kNone;
    });
    if (needs_norm) {
      OrderAtom* dst = stack_buf;
      if (keys.size() > std::size(stack_buf)) {
        heap_buf.resize(keys.size());
        dst = heap_buf.data();
      }
      for (size_t i = 0; i < keys.size(); ++i) {
        dst[i] = keys[i];
        dst[i].collation = detail::CanonicalEqCollation(keys[i].collation);
      }
      canon = std::span<const OrderAtom>(dst, keys.size());
    }
    if (const auto hit = FindExact(canon); hit != kOverflowState) {
      return hit;
    }
    size_t missing = 0;
    for (size_t len = 1; len <= canon.size(); ++len) {
      if (FindExact(canon.subspan(0, len)) == kOverflowState) {
        ++missing;
      }
    }
    if (states_.size() + missing > kMaxStates) {
      return kOverflowState;
    }
    uint32_t cur_state = kAnyOrder;
    std::vector<uint32_t> pfx;
    pfx.reserve(canon.size());
    for (size_t len = 1; len <= canon.size(); ++len) {
      const std::span<const OrderAtom> sub = canon.subspan(0, len);
      uint32_t id = FindExact(sub);
      if (id == kOverflowState) {
        id = static_cast<uint32_t>(states_.size());
        StateEntry entry;
        entry.keys.assign(sub.begin(), sub.end());
        entry.prefixes = pfx;
        entry.prefixes.push_back(id);
        const uint64_t h = HashAtoms(sub);
        states_.push_back(std::move(entry));
        hash_buckets_[h].push_back(id);
      }
      pfx.push_back(id);
      cur_state = id;
    }
    return cur_state;
  }

  [[nodiscard]] std::span<const OrderAtom> Keys(uint32_t state) const noexcept {
    return state < states_.size()
               ? std::span<const OrderAtom>(states_[state].keys)
               : std::span<const OrderAtom>{};
  }

  [[nodiscard]] uint32_t PrefixOf(uint32_t state, size_t len) const noexcept {
    if (len == 0 || state >= states_.size()) {
      return kAnyOrder;
    }
    const auto& pfx = states_[state].prefixes;
    return len <= pfx.size() ? pfx[len - 1] : state;
  }

  // Canonicalizes `req_state` modulo `ctx`'s constants, ECs, FDs, and NOT NULL
  // constraints so logically equivalent required orderings map to one state ID.
  [[nodiscard]] uint32_t ReduceRequired(GroupContext& ctx, uint32_t req_state) {
    if (req_state == kAnyOrder || req_state >= states_.size()) {
      return req_state;
    }
    if (const auto it = ctx.reduced_cache.find(req_state);
        it != ctx.reduced_cache.end()) {
      return it->second;
    }
    using Key = detail::ColCollKey<plan_ir::ColumnId>;
    using KeyHash = detail::ColCollKeyHash<plan_ir::ColumnId>;
    std::unordered_set<Key, KeyHash> determined;
    auto mark_det = [&](plan_ir::ColumnId col, Collation c) -> bool {
      const Collation cc = detail::CanonicalEqCollation(c);
      const bool added =
          determined.insert(Key{ctx.oeq.Find(col, cc), cc}).second;
      if (cc == Collation::kBinary) {
        return determined
                   .insert(Key{ctx.oeq.Find(col, Collation::kCaseInsensitive),
                               Collation::kCaseInsensitive})
                   .second ||
               added;
      }
      return added;
    };
    auto is_det = [&](plan_ir::ColumnId col, Collation c) -> bool {
      const Collation cc = detail::CanonicalEqCollation(c);
      return determined.contains(Key{ctx.oeq.Find(col, cc), cc});
    };
    for (const auto& ck : ctx.constants_seed) {
      mark_det(ck.col, ck.coll);
    }
    auto close_fds = [&]() {
      bool changed = true;
      while (changed) {
        changed = false;
        for (const ColumnFunctionalDep& fd : ctx.fds) {
          if (fd.determinant.empty()) {
            continue;
          }
          const Collation det_c =
              detail::CanonicalEqCollation(fd.det_collation);
          const Collation dep_c =
              detail::CanonicalEqCollation(fd.dep_collation);
          if (!std::ranges::all_of(fd.determinant, [&](plan_ir::ColumnId d) {
                return is_det(d, det_c);
              })) {
            continue;
          }
          for (plan_ir::ColumnId dep : fd.dependent) {
            if (mark_det(dep, dep_c)) {
              changed = true;
            }
          }
        }
      }
    };
    close_fds();

    std::vector<OrderAtom> reduced;
    const auto& src = states_[req_state].keys;
    reduced.reserve(src.size());
    for (const OrderAtom& a : src) {
      const Collation rc = detail::CanonicalEqCollation(a.collation);
      if (is_det(a.column, rc)) {
        continue;
      }
      OrderAtom out = a;
      out.collation = rc;
      if (a.column.Valid()) {
        const plan_ir::ColumnId rep = ctx.oeq.Find(a.column, rc);
        const bool col_nn = ctx.not_null.Test(a.column.value);
        const bool rep_nn = rep.Valid() && ctx.not_null.Test(rep.value);
        // Only substitute `rep` when NOT NULL polarity matches so arbitrary
        // per-column NOT NULL bitmasks preserve exact Satisfies parity.
        if (rep.Valid() && col_nn == rep_nn) {
          out.column = rep;
        }
        if (out.column.Valid() && ctx.not_null.Test(out.column.value)) {
          // Canonicalize NOT NULL keys to the SQL default NULL placement for
          // their direction (ASC -> NULLS FIRST, DESC -> NULLS LAST).
          out.nulls_first = out.ascending;
        }
      }
      reduced.push_back(out);
      mark_det(a.column, rc);
      close_fds();
    }
    const uint32_t red_id = Intern(reduced);
    const uint32_t final_id = (red_id == kOverflowState) ? req_state : red_id;
    ctx.reduced_cache.emplace(req_state, final_id);
    return final_id;
  }

  [[nodiscard]] bool Satisfies(GroupContext& ctx, uint32_t prov_state,
                               uint32_t req_state) {
    if (req_state == kAnyOrder) {
      return true;
    }
    if (prov_state >= states_.size() || req_state >= states_.size()) {
      return false;
    }
    if (prov_state == req_state) {
      return true;
    }
    const auto& pkeys = states_[prov_state].keys;
    const auto& rkeys = states_[req_state].keys;
    if (pkeys.size() >= rkeys.size() &&
        PrefixOf(prov_state, rkeys.size()) == req_state) {
      return true;
    }
    const uint64_t cache_key =
        (static_cast<uint64_t>(prov_state) << 32U) | req_state;
    if (const auto it = ctx.satisfies_cache.find(cache_key);
        it != ctx.satisfies_cache.end()) {
      return it->second != 0;
    }
    bool ok = false;
    if (rkeys.size() == 1 && !pkeys.empty() &&
        !ctx.oeq.IsConstant(rkeys[0].column, rkeys[0].collation) &&
        !ctx.oeq.IsConstant(pkeys[0].column, pkeys[0].collation) &&
        ctx.fds.empty()) {
      const OrderAtom& pa = pkeys[0];
      const OrderAtom& ra = rkeys[0];
      const bool nn =
          (pa.column.Valid() && ctx.not_null.Test(pa.column.value)) ||
          (ra.column.Valid() && ctx.not_null.Test(ra.column.value));
      ok = ctx.oeq.Equivalent(pa.column, ra.column, ra.collation) &&
           pa.ascending == ra.ascending && pa.collation == ra.collation &&
           (nn || pa.nulls_first == ra.nulls_first);
    } else {
      std::vector<ColumnOrderKeySpec> ps;
      ps.reserve(pkeys.size());
      for (const OrderAtom& a : pkeys) {
        ps.push_back(ColumnOrderKeySpec{a.column, a.ascending, a.nulls_first,
                                        a.collation});
      }
      std::vector<ColumnOrderKeySpec> rs;
      rs.reserve(rkeys.size());
      for (const OrderAtom& a : rkeys) {
        rs.push_back(ColumnOrderKeySpec{a.column, a.ascending, a.nulls_first,
                                        a.collation});
      }
      ok = ctx.oeq.Satisfies(ps, rs, ctx.not_null);
    }
    ctx.satisfies_cache.emplace(cache_key, static_cast<uint8_t>(ok ? 1 : 0));
    return ok;
  }

  [[nodiscard]] uint16_t LongestPrefix(GroupContext& ctx, uint32_t prov_state,
                                       uint32_t req_state) {
    if (req_state == kAnyOrder || req_state >= states_.size() ||
        prov_state >= states_.size()) {
      return 0;
    }
    const size_t n = states_[req_state].keys.size();
    for (size_t k = n; k > 0; --k) {
      if (Satisfies(ctx, prov_state, PrefixOf(req_state, k))) {
        return static_cast<uint16_t>(k);
      }
    }
    return 0;
  }

 private:
  struct StateEntry {
    std::vector<OrderAtom> keys;
    std::vector<uint32_t> prefixes;
  };

  [[nodiscard]] static uint64_t HashAtoms(
      std::span<const OrderAtom> keys) noexcept {
    uint64_t h = SplitMix64(0x4f52444552444653ULL ^ keys.size());
    for (const OrderAtom& a : keys) {
      const uint64_t word =
          (static_cast<uint64_t>(a.column.value) << 16U) |
          (static_cast<uint64_t>(a.ascending ? 1U : 0U) << 8U) |
          (static_cast<uint64_t>(a.nulls_first ? 1U : 0U) << 9U) |
          static_cast<uint64_t>(a.collation);
      h = HashCombine64(h, SplitMix64(word));
    }
    return h;
  }

  [[nodiscard]] uint32_t FindExact(
      std::span<const OrderAtom> keys) const noexcept {
    const auto it = hash_buckets_.find(HashAtoms(keys));
    if (it == hash_buckets_.end()) {
      return kOverflowState;
    }
    for (uint32_t id : it->second) {
      const auto& existing = states_[id].keys;
      if (existing.size() == keys.size() &&
          std::equal(existing.begin(), existing.end(), keys.begin())) {
        return id;
      }
    }
    return kOverflowState;
  }

  std::vector<StateEntry> states_;
  FlatHashMap<uint64_t, std::vector<uint32_t>> hash_buckets_;
};

}  // namespace tinylamb::cascades

#endif  // TINYLAMB_PLAN_SEARCH_ORDER_FSM_HPP
