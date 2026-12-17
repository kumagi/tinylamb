/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <gtest/gtest.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "common/query_parallelism.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/explain_format.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/relation.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/unary_expression.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/date.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

Expression MakeCol(const char* table, const char* name) {
  return std::make_shared<ColumnValue>(ColumnName(table, name));
}

Expression MakeConstInt(int64_t val) {
  return std::make_shared<ConstantValue>(Value(val));
}

Expression MakeBin(Expression lhs, BinaryOperation op, Expression rhs) {
  return std::make_shared<BinaryExpression>(std::move(lhs), op, std::move(rhs));
}

Expression MakeUnaryMinusInt(int64_t val) {
  return std::make_shared<UnaryExpression>(MakeConstInt(val),
                                           UnaryOperation::kMinus);
}

relational_detail::Relation MakeIntPairRel(
    const char* table_name, const std::vector<std::pair<int64_t, bool>>& keys,
    const std::vector<int64_t>& ids) {
  relational_detail::Relation rel;
  rel.schema = Schema(
      table_name, {Column(ColumnName(table_name, "k"), ValueType::kInt64),
                   Column(ColumnName(table_name, "id"), ValueType::kInt64)});
  for (size_t i = 0; i < keys.size(); ++i) {
    rel.AddRow(
        Row({keys[i].second ? Value() : Value(keys[i].first), Value(ids[i])}));
  }
  return rel;
}

// T996: these tests pin the EXPLAIN byte formatter, whose unit cutoffs
// silently shift EXPLAIN ANALYZE / spill diagnostics text when touched.
TEST(ExecutorOpsExtraTest, FormatBytesUsesBinaryUnitsAtExactCutoffs) {
  EXPECT_EQ(relational_detail::FormatBytes(0), "0B");
  EXPECT_EQ(relational_detail::FormatBytes(1), "1B");
  EXPECT_EQ(relational_detail::FormatBytes(1023), "1023B");
  EXPECT_EQ(relational_detail::FormatBytes(1024), "1.0KiB");
  EXPECT_EQ(relational_detail::FormatBytes((1U << 20) - 1), "1024.0KiB");
  EXPECT_EQ(relational_detail::FormatBytes(1U << 20), "1.0MiB");
  EXPECT_EQ(relational_detail::FormatBytes((1U << 30) - 1), "1024.0MiB");
  EXPECT_EQ(relational_detail::FormatBytes(1U << 30), "1.0GiB");
  EXPECT_EQ(relational_detail::FormatBytes(size_t{3} * (size_t{1} << 30) / 2),
            "1.5GiB");
}

TEST(ExecutorOpsExtraTest, FormatBytesKeepsLargestUnitPastGibibyteScale) {
  const size_t four_gib = size_t{4} * (size_t{1} << 30);
  EXPECT_EQ(relational_detail::FormatBytes(four_gib), "4.0GiB");
  EXPECT_EQ(relational_detail::FormatBytes(four_gib * 1024), "4096.0GiB");
}

}  // namespace
}  // namespace tinylamb
