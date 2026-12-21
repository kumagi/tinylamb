/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_SEARCH_ORDER_FSM_HPP
#define TINYLAMB_PLAN_SEARCH_ORDER_FSM_HPP

#include <algorithm>
#include <cstddef>
#include <functional>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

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
  Collation collation{Collation::kNone};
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

  [[nodiscard]] bool Satisfies(const std::vector<KeySpec>& provided,
                               const std::vector<KeySpec>& required) const {
    static const std::unordered_set<ColT> kEmpty;
    return Satisfies(provided, required, kEmpty);
  }

  [[nodiscard]] bool Satisfies(
      const std::vector<KeySpec>& provided,
      const std::vector<KeySpec>& required,
      const std::unordered_set<ColT>& not_null_cols) const {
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
          const Collation fc = detail::CanonicalEqCollation(fd.collation);
          const bool lhs_ready = std::ranges::all_of(
              fd.determinant,
              [&](const ColT& d) { return is_determined(d, fc); });
          if (!lhs_ready) continue;
          for (const ColT& rhs : fd.dependent) {
            if (mark_determined(rhs, fc)) {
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
      const bool not_null = not_null_cols.contains(prov.column) ||
                            not_null_cols.contains(req.column);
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

using OrderKeySpec = BasicOrderKeySpec<std::string>;
using FunctionalDep = BasicFunctionalDep<std::string>;
using OrderingEquivalenceSet = BasicOrderingEquivalenceSet<std::string>;

using ColumnOrderKeySpec = BasicOrderKeySpec<plan_ir::ColumnId>;
using ColumnFunctionalDep = BasicFunctionalDep<plan_ir::ColumnId>;
using ColumnOrderingEquivalenceSet =
    BasicOrderingEquivalenceSet<plan_ir::ColumnId>;

}  // namespace tinylamb::cascades

#endif  // TINYLAMB_PLAN_SEARCH_ORDER_FSM_HPP
