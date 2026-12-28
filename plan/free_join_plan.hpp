/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_FREE_JOIN_PLAN_HPP
#define TINYLAMB_FREE_JOIN_PLAN_HPP

#include <cstddef>
#include <cstdint>
#include <optional>
#include <ostream>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "common/value_type.hpp"
#include "expression/expression.hpp"
#include "plan/plan.hpp"
#include "table/table_statistics.hpp"
#include "type/collation.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"

namespace tinylamb {
namespace cascades {
struct RuleContext;
}  // namespace cascades

// One base/derived input relation (atom) participating in a multi-way cyclic
// Free Join. `key_vars`, `key_cols`, `key_types`, and `key_is_unsigned` are
// aligned and ordered in the exact global trie-level binding order so the
// runtime can build one K14-hashed level-by-level trie per atom.
struct FreeJoinAtom {
  Plan input;
  std::vector<size_t> key_vars;
  std::vector<ColumnName> key_cols;
  std::vector<ValueType> key_types;
  std::vector<uint8_t> key_is_unsigned;
  // Originating Cascades memo GroupId when constructed during physical
  // implementation (`std::nullopt` outside memo costing).
  std::optional<size_t> source_group{};
};

// One level in the Free Join intersection schedule. At level `t`, iterate the
// active sub-trie of `cover_atom` (prefixed by previously bound vars in that
// atom), intersect `vars` against each `probe_atoms[i]`, and descend.
struct FreeJoinLevel {
  std::vector<size_t> vars;
  size_t cover_atom{0};
  std::vector<size_t> probe_atoms;
};

// Maps each output column of `FreeJoinPlan::GetSchema()` directly to its
// originating `(atom, col)` slot, avoiding fragile name lookup on self-joins.
struct FreeJoinOutputRef {
  size_t atom{0};
  size_t col{0};
};

// Returns true iff a join key of `(type, collation)` supports exact
// NULL-rejecting binary K14 hashing in Free Join.
[[nodiscard]] bool IsFreeJoinHashableKeyType(ValueType type,
                                             Collation collation) noexcept;

// Multi-way equi-inner cyclic join physical node (Wang, Willsey & Suciu,
// SIGMOD 2023). Always NULL-rejecting (`null_safe == false`).
class FreeJoinPlan final : public PlanBase {
 public:
  FreeJoinPlan(std::vector<FreeJoinAtom> atoms,
               std::vector<FreeJoinLevel> levels,
               std::vector<FreeJoinOutputRef> output_map, size_t num_vars,
               Expression residual, Schema output_schema,
               TableStatistics stats);

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kFreeJoin;
  }
  [[nodiscard]] bool ContainsParameterSlots() const override;
  bool InstallParameterSlots(const std::vector<Value>& parameters,
                             size_t* cursor,
                             std::vector<Expression>* slots) override;
  [[nodiscard]] const Table* ScanSource() const override { return nullptr; }
  [[nodiscard]] const Schema& GetSchema() const override { return schema_; }
  [[nodiscard]] const TableStatistics& GetStats() const override {
    return stats_;
  }
  [[nodiscard]] size_t AccessRowCount() const override;
  [[nodiscard]] size_t EmitRowCount() const override;
  [[nodiscard]] std::vector<const PlanBase*> PlanChildren() const override;
  void Dump(std::ostream& o, int indent) const override;
  [[nodiscard]] std::string ToString() const override;

  [[nodiscard]] const std::vector<FreeJoinAtom>& Atoms() const noexcept {
    return atoms_;
  }
  [[nodiscard]] const std::vector<FreeJoinLevel>& Levels() const noexcept {
    return levels_;
  }
  [[nodiscard]] const std::vector<FreeJoinOutputRef>& OutputMap()
      const noexcept {
    return output_map_;
  }
  [[nodiscard]] size_t NumVars() const noexcept { return num_vars_; }
  [[nodiscard]] const Expression& Residual() const noexcept {
    return residual_;
  }

 private:
  std::vector<FreeJoinAtom> atoms_;
  std::vector<FreeJoinLevel> levels_;
  std::vector<FreeJoinOutputRef> output_map_;
  size_t num_vars_{0};
  Expression residual_;
  Schema schema_;
  TableStatistics stats_;
};

struct FreeJoinBuildResult {
  Plan plan;
  double estimated_rows{0.0};
  double free_join_cost{0.0};
  double binary_inter_cost{0.0};
  double sum_atom_cost{0.0};
  double cpu_cost{0.0};
  double mem_bw_cost{0.0};
  double spill_io_cost{0.0};
};

// Attempts to build a cost-selected `FreeJoinPlan` from a binary equi-inner
// `ProductPlan` pair `(left, right)` plus root `root_predicate`.
// Returns `std::nullopt` unless the decomposed graph has >= 3 atoms, is
// strictly alpha-cyclic under GYO reduction, satisfies all key/residual safety
// guards, and passes a loose cost sanity filter against the binary join
// estimate (final winner selection, including DF/Parachute/RPT/IndexJoin, is
// left to Cascades).
[[nodiscard]] std::optional<FreeJoinBuildResult> TryBuildFreeJoinPlan(
    const Plan& left, const Plan& right, const Expression& root_predicate,
    double root_estimated_rows,
    std::optional<double> external_full_lp_ub = std::nullopt,
    std::optional<double> external_binary_inter_ub = std::nullopt,
    double binary_dop_factor = 1.0, bool has_cached_distinct_trie_ub = false,
    std::optional<double> cached_distinct_trie_ub = std::nullopt,
    std::optional<double>* computed_distinct_trie_ub = nullptr,
    double operator_memory_budget_bytes = 0.0,
    std::span<const std::pair<const PlanBase*, size_t>> atom_groups = {},
    const cascades::RuleContext* rule_ctx = nullptr);

}  // namespace tinylamb

#endif  // TINYLAMB_FREE_JOIN_PLAN_HPP
