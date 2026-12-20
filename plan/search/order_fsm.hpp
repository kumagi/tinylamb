/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_SEARCH_ORDER_FSM_HPP
#define TINYLAMB_PLAN_SEARCH_ORDER_FSM_HPP

#include <algorithm>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "type/collation.hpp"

namespace tinylamb::cascades {

struct OrderKeySpec {
  std::string column{};
  bool ascending{true};
  std::optional<bool> nulls_first{std::nullopt};
  Collation collation{Collation::kNone};

  [[nodiscard]] bool DirectionMatches(const OrderKeySpec& req) const noexcept {
    if (ascending != req.ascending || collation != req.collation) {
      return false;
    }
    if (req.nulls_first.has_value()) {
      const bool prov_nf = nulls_first.value_or(ascending);
      if (prov_nf != *req.nulls_first) {
        return false;
      }
    }
    return true;
  }
};

struct FunctionalDep {
  std::vector<std::string> determinant;
  std::vector<std::string> dependent;
};

// Neumann-Moerkotte (2004) ordering equivalence & functional-dependency
// satisfaction engine. Proves whether a provided physical ordering satisfies
// a required ordering modulo:
//   1. Constant columns (col = literal) — trivially ordered anywhere.
//   2. Equivalence classes (col_a = col_b) — interchangeable ordering keys.
//   3. Functional dependencies (LHS -> RHS) — once every LHS column is
//      determined by constants or earlier provided keys, RHS is determined.
class OrderingEquivalenceSet {
 public:
  void AddConstant(std::string col) { constants_.insert(std::move(col)); }

  void AddEquivalence(const std::string& a, const std::string& b) {
    const std::string ra = Find(a);
    const std::string rb = Find(b);
    if (ra != rb) {
      parent_[rb] = ra;
      if (constants_.contains(rb)) {
        constants_.insert(ra);
      }
    }
  }

  void AddFunctionalDep(FunctionalDep fd) { fds_.push_back(std::move(fd)); }

  [[nodiscard]] std::string Find(const std::string& col) const {
    auto it = parent_.find(col);
    if (it == parent_.end() || it->second == col) {
      return col;
    }
    std::string cur = it->second;
    while (true) {
      auto next = parent_.find(cur);
      if (next == parent_.end() || next->second == cur) {
        return cur;
      }
      cur = next->second;
    }
  }

  [[nodiscard]] bool IsConstant(const std::string& col) const {
    return constants_.contains(col) || constants_.contains(Find(col));
  }

  [[nodiscard]] bool Equivalent(const std::string& a,
                                const std::string& b) const {
    return a == b || Find(a) == Find(b);
  }

  [[nodiscard]] bool Satisfies(
      const std::vector<OrderKeySpec>& provided,
      const std::vector<OrderKeySpec>& required) const {
    // Track equivalence-class representatives determined so far (starts with
    // all constant columns).
    std::unordered_set<std::string> determined;
    for (const std::string& c : constants_) {
      determined.insert(Find(c));
    }
    auto close_under_fds = [&]() {
      bool changed = true;
      while (changed) {
        changed = false;
        for (const FunctionalDep& fd : fds_) {
          if (fd.determinant.empty()) continue;
          const bool lhs_ready =
              std::ranges::all_of(fd.determinant, [&](const std::string& d) {
                return determined.contains(Find(d));
              });
          if (!lhs_ready) continue;
          for (const std::string& rhs : fd.dependent) {
            if (determined.insert(Find(rhs)).second) {
              changed = true;
            }
          }
        }
      }
    };
    close_under_fds();

    size_t pi = 0;
    for (const OrderKeySpec& req : required) {
      const std::string req_rep = Find(req.column);
      if (determined.contains(req_rep)) {
        // Already constant or functionally determined by earlier keys.
        continue;
      }
      // Advance past any provided keys that are already determined (constants
      // or FD-redundant).
      while (pi < provided.size() &&
             determined.contains(Find(provided[pi].column))) {
        ++pi;
      }
      if (pi >= provided.size()) {
        return false;
      }
      const OrderKeySpec& prov = provided[pi];
      if (Find(prov.column) != req_rep || !prov.DirectionMatches(req)) {
        return false;
      }
      determined.insert(req_rep);
      close_under_fds();
      ++pi;
    }
    return true;
  }

 private:
  std::unordered_map<std::string, std::string> parent_;
  std::unordered_set<std::string> constants_;
  std::vector<FunctionalDep> fds_;
};

}  // namespace tinylamb::cascades

#endif  // TINYLAMB_PLAN_SEARCH_ORDER_FSM_HPP
