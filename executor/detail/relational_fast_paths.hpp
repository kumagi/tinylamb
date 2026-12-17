/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_RELATIONAL_FAST_PATHS_HPP
#define TINYLAMB_EXECUTOR_DETAIL_RELATIONAL_FAST_PATHS_HPP

#include <cstddef>

#include "expression/statement.hpp"

namespace tinylamb::relational_detail {

size_t FlattenableProjectionDepth(const SelectStatement& statement);

}  // namespace tinylamb::relational_detail

#endif  // TINYLAMB_EXECUTOR_DETAIL_RELATIONAL_FAST_PATHS_HPP
