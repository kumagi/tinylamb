/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_ORDER_UTIL_HPP
#define TINYLAMB_PLAN_ORDER_UTIL_HPP

#include <optional>
#include <string_view>
#include <vector>

#include "plan/cascades.hpp"
#include "plan/plan.hpp"
#include "plan/search/order_fsm.hpp"
#include "type/collation.hpp"
#include "type/column_name.hpp"

namespace tinylamb::cascades {

[[nodiscard]] constexpr Collation CanonicalOrderCollation(
    Collation coll) noexcept {
  return coll == Collation::kNone ? Collation::kBinary : coll;
}

[[nodiscard]] std::optional<plan_ir::ColumnId> ResolveOrderColumnId(
    const Memo& memo, const Group& grp, const ColumnName& col,
    std::string_view schema_hint,
    std::optional<std::string_view> rel_hint = std::nullopt);

bool ExtractProvidedOrderAtoms(
    const Memo& memo, const Group& grp, const PlanBase& plan,
    std::vector<OrderAtom>* out,
    std::optional<std::string_view> rel_hint = std::nullopt);

[[nodiscard]] bool OrderCollationFastPathSafe(const PlanBase& plan) noexcept;

}  // namespace tinylamb::cascades

#endif  // TINYLAMB_PLAN_ORDER_UTIL_HPP
