/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_RELATIONAL_FAST_PATHS_HPP
#define TINYLAMB_EXECUTOR_DETAIL_RELATIONAL_FAST_PATHS_HPP

#include <optional>
#include <span>
#include <vector>

#include "common/status_or.hpp"
#include "executor/detail/subquery_runtime.hpp"

namespace tinylamb::relational_detail {

size_t FlattenableProjectionDepth(const SelectStatement& statement);

StatusOr<std::optional<std::vector<Relation>>> TryExecuteBranchesParallel(
    TransactionContext& context,
    std::span<const SelectStatement* const> branches, const CteMap& ctes,
    bool columnar_output = false);

}  // namespace tinylamb::relational_detail

#endif  // TINYLAMB_EXECUTOR_DETAIL_RELATIONAL_FAST_PATHS_HPP
