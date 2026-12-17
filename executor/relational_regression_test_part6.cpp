/**
 * Copyright 2026 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <algorithm>
#include <cstddef>

#include "common/memory_budget.hpp"
#include "common/test_util.hpp"
#include "executor/detail/relational_sort_limit.hpp"
#include "executor/relational_regression_test.hpp"

namespace tinylamb {
namespace {

TEST_F(RelationalRegressionTest,
       DictionaryDistinctWideCodesAndWorkspaceFallback) {
  RelationalRun(*rs_, "CREATE TABLE WideDistinctCodes(k INT64,v INT64)");
  {
    auto setup = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                          setup.GetTable("WideDistinctCodes"));
    for (int64_t i = 0; i < 180000; ++i) {
      ASSERT_SUCCESS(
          table
              ->Insert(setup.txn_, Row({Value((i % 4099) * 10000001),
                                        Value((i % 70001) * 1000000001)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (rs_->TransactionStats().version_chains != 0) {
    ASSERT_LT(std::chrono::steady_clock::now(), deadline);
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  {
    auto context = rs_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                          context.GetTable("WideDistinctCodes"));
    const auto store = GetOrBuildLSTableStore(context.txn_, *table, true);
    ASSERT_NE(store, nullptr);
    EXPECT_EQ(store->dictionaries[0].wide_code_bytes, 2);
    EXPECT_EQ(store->dictionaries[1].wide_code_bytes, 4);
    const size_t words = (store->dictionaries[1].int_entries.size() + 63) / 64;
    const size_t bytes = (store->dictionaries[0].int_entries.size() + 1) *
                         words * sizeof(uint64_t);
    EXPECT_LT(bytes, size_t{64} * 1024 * 1024);
    EXPECT_GT(bytes * 2, size_t{64} * 1024 * 1024);
    ASSERT_SUCCESS(context.PreCommit());
  }
  const std::string prefix =
      "SELECT k,COUNT(DISTINCT v) d FROM WideDistinctCodes GROUP BY k";
  const std::string tail = " ORDER BY d DESC,k LIMIT 23 OFFSET 5";
  const auto expected =
      RelationalRun(*rs_, prefix + ",CAST(k AS STRING)" + tail);
  // A four-byte argument code works with one worker. With two workers the
  // exact bitmap product exceeds the cap and sparse code pairs are used.
  for (const size_t workers : {size_t{1}, size_t{2}}) {
    std::atomic<size_t> active{0};
    ScopedQueryParallelismBudget parallelism(&active, workers);
    EXPECT_EQ(RelationalRun(*rs_, prefix + tail), expected);
  }
  const size_t old_limit = QueryMemoryBudget::Global().Limit();
  std::atomic<size_t> active{0};
  ScopedQueryParallelismBudget parallelism(&active, 1);
  QueryMemoryBudget::Global().ResetForTest(size_t{1024} * 1024);
  const auto constrained = RelationalRun(*rs_, prefix + tail);
  QueryMemoryBudget::Global().ResetForTest(old_limit);
  EXPECT_EQ(constrained, expected);
}

TEST_F(RelationalRegressionTest, MoreThanEightSlimAggregatesFoldCorrectly) {
  // The cell-streaming folds index a fixed std::array<Value, 8> scratch by
  // aggregate slot.  A slim plan with 9+ aggregates must take the generic
  // path instead of writing past the array (both the LSTable-direct fold
  // and the typed-fill fold_cell_row path).
  const Schema schema("ManySlimAggs", {Column("k", ValueType::kInt64),
                                       Column("a", ValueType::kInt64),
                                       Column("b", ValueType::kInt64)});
  {
    auto setup = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, rs_->CreateTable(setup, schema));
    // >16384 rows makes the LSTable snapshot skip the relation cache and
    // select the direct column-store fold.
    for (int64_t i = 0; i < 20000; ++i) {
      ASSERT_SUCCESS(
          table.Insert(setup.txn_, Row({Value(i % 4), Value(i), Value(i * 2)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (rs_->TransactionStats().version_chains != 0) {
    ASSERT_LT(std::chrono::steady_clock::now(), deadline);
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  const std::string wide =
      "SELECT k, COUNT(*), SUM(a), MIN(a), MAX(a), SUM(b), MIN(b), MAX(b),"
      " AVG(a), COUNT(DISTINCT a) FROM ManySlimAggs GROUP BY k ORDER BY k";
  const std::vector<Row> expected = {
      Row({Value(0), Value(5000), Value(49990000), Value(0), Value(19996),
           Value(99980000), Value(0), Value(39992), Value(9998.0),
           Value(5000)}),
      Row({Value(1), Value(5000), Value(49995000), Value(1), Value(19997),
           Value(99990000), Value(2), Value(39994), Value(9999.0),
           Value(5000)}),
      Row({Value(2), Value(5000), Value(50000000), Value(2), Value(19998),
           Value(100000000), Value(4), Value(39996), Value(10000.0),
           Value(5000)}),
      Row({Value(3), Value(5000), Value(50005000), Value(3), Value(19999),
           Value(100010000), Value(6), Value(39998), Value(10001.0),
           Value(5000)})};
  // Generic morsel fold before the column store exists.
  EXPECT_EQ(RelationalRun(*rs_, wide), expected);
  {
    auto context = rs_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                          context.GetTable("ManySlimAggs"));
    ASSERT_NE(GetOrBuildLSTableStore(context.txn_, *table, true), nullptr);
    ASSERT_SUCCESS(context.PreCommit());
  }
  // LSTable-direct fold over the column store.
  EXPECT_EQ(RelationalRun(*rs_, wide), expected);
}

}  // namespace
}  // namespace tinylamb
