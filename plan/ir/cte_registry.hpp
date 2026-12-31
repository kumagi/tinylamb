/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_IR_CTE_REGISTRY_HPP
#define TINYLAMB_PLAN_IR_CTE_REGISTRY_HPP

#include <cstddef>
#include <cstdint>
#include <limits>
#include <string>
#include <utility>
#include <vector>

#include "plan/ir/column_id.hpp"
#include "type/schema.hpp"

namespace tinylamb::plan_ir {

using CteId = uint32_t;
inline constexpr CteId kInvalidCteId = std::numeric_limits<uint32_t>::max();

struct CteMeta {
  CteId id{kInvalidCteId};
  std::string name{};
  bool is_recursive{false};
  bool is_volatile{false};
  bool has_sample{false};
  // Prevents inlining a referenced CTE (ref_count >= 1) and blocks disjunctive
  // predicate pushdown into its producer so a single materialized evaluation
  // preserves runtime errors. Unreferenced CTEs (ref_count == 0) are pure/lazy
  // in GoogleSQL SELECT/WITH and are not executed by Stage 1b or ImplCteAnchor.
  // Narrow exceptions: OptimizeCteAnchorNode Step 2.5 (discriminated UNION ALL
  // CTE specialization, when every branch is covered by at least one surviving
  // consumer) and Step 4 (cte-disj-push, when non-volatile) may optimize a
  // multi-ref CTE whose producer passes the tightened CteSubtreeHasHardThrow
  // gate (no opaque/nested-CTE op, kQueryExp, ParameterSlot, volatile call,
  // CAST, unknown function, variable divisor, divisor 0/-1, or throwing
  // aggregate sub-clause/PARTITION BY). This matches g3's
  // SpecializeDiscriminatedUnionAllCtes, PushSharedCteRestrictions, and
  // 1-ref CTE/derived-table semantics; CanInline(), Step 2 (1-ref inlining),
  // Step 3.5, and cte_inline_consumer continue to require
  // !may_throw_must_preserve.
  bool may_throw_must_preserve{false};
  Schema output_schema{};
  std::vector<ColumnId> producer_cols{};

  [[nodiscard]] bool CanInline() const noexcept {
    return !is_recursive && !is_volatile && !has_sample &&
           !may_throw_must_preserve;
  }
};

class CteRegistry {
 public:
  CteId Register(CteMeta meta) {
    if (meta.id == kInvalidCteId) {
      meta.id = static_cast<CteId>(ctes_.size());
    }
    if (meta.id >= ctes_.size()) {
      ctes_.resize(static_cast<size_t>(meta.id) + 1U);
    }
    const CteId id = meta.id;
    ctes_[id] = std::move(meta);
    return id;
  }

  [[nodiscard]] const CteMeta* Find(CteId id) const noexcept {
    if (id >= ctes_.size() || ctes_[id].id == kInvalidCteId) {
      return nullptr;
    }
    return &ctes_[id];
  }

  [[nodiscard]] CteMeta* MutableFind(CteId id) noexcept {
    if (id >= ctes_.size() || ctes_[id].id == kInvalidCteId) {
      return nullptr;
    }
    return &ctes_[id];
  }

  [[nodiscard]] size_t Count() const noexcept { return ctes_.size(); }
  [[nodiscard]] bool Empty() const noexcept { return ctes_.empty(); }

 private:
  std::vector<CteMeta> ctes_{};
};

}  // namespace tinylamb::plan_ir

#endif  // TINYLAMB_PLAN_IR_CTE_REGISTRY_HPP
