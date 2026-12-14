/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_SPLIT_JOIN_HPP
#define TINYLAMB_EXECUTOR_DETAIL_SPLIT_JOIN_HPP

#include <cstddef>
#include <cstdint>
#include <optional>
#include <vector>

#include "common/status_or.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/relation.hpp"
#include "expression/expression.hpp"

namespace tinylamb {
class TransactionContext;
}

namespace tinylamb::relational_detail {

// Telemetry for VLDB'26 SplitJoin (cyclic light/heavy degree-split joins and
// VLDB'26 Per-Split Query Plans with specialized physical plans per skew
// split).
struct SplitJoinStats {
  size_t triangles_executed{0};
  size_t chain_joins_executed{0};
  size_t per_split_plans_executed{0};
  size_t light_s_probes{0};
  size_t light_t_probes{0};
  size_t heavy_heavy_probes{0};
  size_t heavy_cache_hits{0};
  size_t split_plan_left_first_rows{0};
  size_t split_plan_right_first_rows{0};
  size_t output_rows{0};
  size_t peak_intermediate_rows{0};
  size_t degree_threshold_used{0};
};

struct SplitJoinOptions {
  // Degree threshold Delta separating Light (deg <= Delta) and Heavy
  // (deg > Delta) keys. When 0, defaults to max(16,
  // ceil(sqrt(max(|R|,|S|,|T|)))).
  size_t degree_threshold{0};
};

// Opt-in gate: returns true only when TINYLAMB_ENABLE_SPLIT_JOIN is set to a
// truthy value and TINYLAMB_DISABLE_SPLIT_JOIN is not set to a truthy value.
[[nodiscard]] bool IsSplitJoinEnabled();

// Opt-in gate: returns true only when TINYLAMB_ENABLE_PER_SPLIT_PLAN is set to
// a truthy value and TINYLAMB_DISABLE_PER_SPLIT_PLAN is not set to a truthy
// value.
[[nodiscard]] bool IsPerSplitPlanEnabled();

// Fast syntactic check: true when a SelectStatement has >= 3 all-INNER/CROSS
// sources whose equality join predicates form a 3-clique (triangle) across
// 3 distinct source qualifiers/aliases. Used by SqlEngine to route cyclic
// triangle queries to RelationalExecutor where SplitJoin executes them without
// O(N^2) pairwise intermediate blowup.
[[nodiscard]] bool HasCyclicTriangleInStatement(
    const SelectStatement& statement);

// Fast syntactic check: true when a SelectStatement has exactly 3 all-INNER/
// CROSS base-table sources whose equality join predicates form a 2-edge chain
// R - S - T, eligible for VLDB'26 Per-Split Query Plans.
[[nodiscard]] bool HasThreeWayChainInStatement(
    const SelectStatement& statement);

// Returns the thread-local stats recorded by the most recent SplitJoin call.
[[nodiscard]] const SplitJoinStats& LastSplitJoinStats();
void ResetLastSplitJoinStats();

// Detects cyclic 3-cliques (triangles) in an all-INNER multi-way equi-join
// graph and executes them with VLDB'26 SplitJoin + Per-Split Query Plans
// (partitioning R into degree-classified splits and executing a specialized
// branch-free physical plan per split over flat CSR hash indexes).
//
// - When `non_absorbed_count == 3` and the 3 active relations form a triangle,
//   returns the complete joined `Relation` and removes consumed equality
//   predicates from `join_residual`.
// - When `non_absorbed_count > 3` and a triangle `{r, s, t}` exists, folds the
//   triangle into `relations[r]`, marks `absorbed[s] = 1` and `absorbed[t] =
//   1`, remaps `predicates` referencing `s` or `t` to `r`, and returns
//   `std::nullopt` so the caller continues joining the remaining relations.
// - Returns `std::nullopt` without modifying inputs if no eligible cyclic
//   triangle exists or SplitJoin is disabled.
StatusOr<std::optional<Relation>> TryCyclicSplitJoin(
    TransactionContext& context, std::vector<Relation>& relations,
    std::vector<uint8_t>& absorbed, std::vector<PredicateInfo>& predicates,
    std::vector<Expression>& join_residual, bool all_inner_equi_sources,
    size_t non_absorbed_count, SplitJoinStats* stats = nullptr,
    const SplitJoinOptions& options = {});

// VLDB'26 Per-Split Query Plans for 3-way chain equi-joins R(a) ⋈ S(a,b) ⋈
// T(b). Partitions the bridge relation S into disjoint skew splits based on
// (deg_R(a), deg_T(b)), immediately pruning non-matching splits and executing
// opposite physical join orders per split:
//   - Split A (deg_R(a) <= deg_T(b)): (S_A ⋈ R) ⋈ T
//   - Split B (deg_T(b) <  deg_R(a)): (S_B ⋈ T) ⋈ R
// Avoids intermediate blowup when both R and T have heavy skewed keys that
// defeat any single monolithic binary join order.
StatusOr<std::optional<Relation>> TryPerSplitChainJoin(
    TransactionContext& context, std::vector<Relation>& relations,
    std::vector<uint8_t>& absorbed, std::vector<PredicateInfo>& predicates,
    std::vector<Expression>& join_residual, bool all_inner_equi_sources,
    size_t non_absorbed_count, SplitJoinStats* stats = nullptr);

}  // namespace tinylamb::relational_detail

#endif  // TINYLAMB_EXECUTOR_DETAIL_SPLIT_JOIN_HPP
