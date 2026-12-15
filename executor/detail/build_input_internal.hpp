/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#pragma once

#include <cstddef>
#include <memory>
#include <vector>

#include "common/status_or.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/statement.hpp"
#include "type/schema.hpp"

namespace tinylamb::relational_detail {

Schema ConcatRelationSchemas(const std::vector<Relation>& relations);

StatusOr<Relation> LateralExpandRelation(TransactionContext& context,
                                         const SelectSource& source,
                                         Relation& prefix, const Scope* outer,
                                         const CteMap& ctes);

std::shared_ptr<SelectStatement> RestrictUnionInput(
    TransactionContext& context, const SelectStatement& parent, size_t target,
    const CteMap& ctes);

}  // namespace tinylamb::relational_detail
