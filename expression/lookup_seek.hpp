/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_LOOKUP_SEEK_HPP
#define TINYLAMB_EXPRESSION_LOOKUP_SEEK_HPP
#include <optional>
#include <vector>

#include "common/constants.hpp"
#include "type/column_name.hpp"
namespace tinylamb {
// Logical probe descriptor for lookup join aligned with right index key order.
struct LookupSeek {
  std::vector<ColumnName> left_columns;
  std::vector<ColumnName> right_columns;
  std::optional<size_t> range_position;
  BinaryOperation range_operation{BinaryOperation::kLessThan};
  std::optional<ColumnName> second_range_left_column;
  std::optional<BinaryOperation> second_range_operation;
};

}  // namespace tinylamb
#endif
