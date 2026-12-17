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

#include <cstdlib>

#include "common/platform/process.hpp"
#include "common/test_util.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/relational_regression_test.hpp"
#include "expression/bytecode.hpp"
#include "table/tlcs_file.hpp"

namespace tinylamb {
namespace {
TEST_F(RelationalRegressionTest, ScalarSubqueryReadsEachInheritedCteBinding) {
  auto subquery = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression("n", ColumnValueExp("n"))},
      std::vector<std::string>{}, nullptr);
  SelectSource source;
  source.table = "work";
  subquery->SetSources({source});
  const Expression expression = QueryExpressionExp(subquery);
  auto context = rs_->BeginReadOnlyContext();
  relational_detail::ExecutionRuntime runtime;
  context.set_execution_runtime(&runtime);
  relational_detail::CteMap ctes;
  for (int n : {1, 2, 3}) {
    auto input = std::make_shared<relational_detail::Relation>();
    input->schema = Schema("work", {Column("n", ValueType::kInt64)});
    input->AddRow(Row({Value(n)}));
    ctes["work"] = std::move(input);
    // Give the outer scope a same-named column holding a different value.
    // A correlated scalar subquery must resolve `n` from its inherited CTE
    // binding (the local `work` source), never from the outer row; the
    // assertion below would then observe 1000+n instead of n.
    const Row outer_row({Value(1000 + n)});
    const Schema outer_schema("outer", {Column("n", ValueType::kInt64)});
    const relational_detail::Scope outer{.row = &outer_row,
                                         .schema = &outer_schema};
    ASSIGN_OR_ASSERT_FAIL(Value, result,
                          relational_detail::TryEvaluate(
                              expression, outer, nullptr, context, ctes));
    EXPECT_EQ(result, Value(n));
  }
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(RelationalRegressionTest,
       FlatMembershipColumnComparisonsKeepNullsAndDuplicates) {
  RelationalRun(*rs_, "CREATE TABLE MembershipProbe(k INT64)");
  RelationalRun(*rs_, "CREATE TABLE MembershipFlat(k INT64,a INT64,b INT64)");
  RelationalRun(*rs_,
                "CREATE TABLE MembershipNullable(k INT64,a INT64,b INT64)");
  std::array<std::array<std::array<bool, 33>, 6>, 2> matches{};
  {
    auto ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, probe,
                          ctx.GetTable("MembershipProbe"));
    for (int64_t k = 0; k < 33; ++k) {
      ASSERT_SUCCESS(
          // NOLINTNEXTLINE(readability-math-missing-parentheses) precedence is
          // unambiguous
          probe->Insert(ctx.txn_, Row({Value((k * 1800000) - 28800000)}))
              .GetStatus());
    }
    for (size_t nullable = 0; nullable < 2; ++nullable) {
      ASSIGN_OR_ASSERT_FAIL(
          std::shared_ptr<Table>, build,
          ctx.GetTable(nullable ? "MembershipNullable" : "MembershipFlat"));
      for (int64_t k = 0; k < 33; ++k) {
        for (int64_t repeat = 0; repeat < 1024; ++repeat) {
          const int64_t a = k % 5 == 0 && repeat == 1023 ? 1 : (k % 3) - 1;
          const bool is_null = (nullable != 0U) && k % 7 == 0;
          ASSERT_SUCCESS(
              build
                  ->Insert(
                      ctx.txn_,
                      // NOLINTNEXTLINE(readability-math-missing-parentheses)
                      // precedence is unambiguous
                      Row({Value((k * 1800000) - 28800000),
                           is_null ? Value() : Value(a), Value(0)}))
                  .GetStatus());
          if (!is_null) {
            const std::array<bool, 6> passed = {a == 0, a != 0, a < 0,
                                                a <= 0, a > 0,  a >= 0};
            for (size_t op = 0; op < 6; ++op) {
              matches[nullable][op][k] |= passed[op];
            }
          }
        }
      }
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  for (const auto* name :
       {"MembershipProbe", "MembershipFlat", "MembershipNullable"}) {
    RelationalRun(*rs_, std::string("ANALYZE ") + name);
  }
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (rs_->TransactionStats().version_chains != 0) {
    ASSERT_LT(std::chrono::steady_clock::now(), deadline);
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  const std::array<std::string, 6> operators = {"=",  "!=", "<",
                                                "<=", ">",  ">="};
  for (size_t workers : {size_t{1}, size_t{3}}) {
    std::atomic<size_t> active{1};
    ScopedQueryParallelismBudget budget(&active, workers);
    for (size_t nullable = 0; nullable < 2; ++nullable) {
      for (size_t op = 0; op < operators.size(); ++op) {
        int64_t expected = 0;
        for (bool found : matches[nullable][op]) {
          expected += static_cast<int64_t>(found);
        }
        const std::string table =
            (nullable != 0U) ? "MembershipNullable" : "MembershipFlat";
        const std::string body = "EXISTS (SELECT 1 FROM " + table +
                                 " b WHERE b.k=p.k AND b.a " + operators[op] +
                                 " b.b)";
        EXPECT_EQ(
            RelationalRun(
                *rs_, "SELECT COUNT(*) FROM MembershipProbe p WHERE " + body),
            std::vector<Row>{Row({Value(expected)})});
        EXPECT_EQ(
            RelationalRun(
                *rs_,
                "SELECT COUNT(*) FROM MembershipProbe p WHERE NOT " + body),
            std::vector<Row>{Row({Value(33 - expected)})});
      }
    }
  }
}

TEST_F(RelationalRegressionTest, GroupedJoinUsesProjectedFactStore) {
  RelationalRun(*rs_,
                "CREATE TABLE ProjectedFact(k INT64,x INT64,unused STRING)");
  RelationalRun(
      *rs_,
      "CREATE TABLE ProjectedDim(k INT64,v INT64,flag INT64,unused STRING)");
  RelationalRun(*rs_,
                "CREATE TABLE ProjectedOther(k INT64,v INT64,unused STRING)");
  {
    auto ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fact,
                          ctx.GetTable("ProjectedFact"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, dim,
                          ctx.GetTable("ProjectedDim"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, other,
                          ctx.GetTable("ProjectedOther"));
    for (int64_t k = 0; k < 31; ++k) {
      ASSERT_SUCCESS(
          dim->Insert(
                 ctx.txn_,
                 Row({Value(k), Value(k + 10), Value(k % 2),
                      k % 3 == 0 ? Value() : Value(std::string(128, 'a'))}))
              .GetStatus());
      ASSERT_SUCCESS(
          other
              ->Insert(
                  ctx.txn_,
                  Row({Value(k), Value(k + 20),
                       k % 5 == 0 ? Value() : Value(std::string(128, 'b'))}))
              .GetStatus());
    }
    for (int64_t i = 0; i < 33000; ++i) {
      ASSERT_SUCCESS(
          fact->Insert(
                  ctx.txn_,
                  Row({i % 37 == 0 ? Value() : Value(i % 31),
                       // NOLINTNEXTLINE(readability-math-missing-parentheses)
                       // precedence is unambiguous
                       i % 19 == 0 ? Value() : Value((i % 7) - 2),
                       Value(std::string(64, 'x'))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  const std::string sql =
      "SELECT f.k,d.v,e.v,SUM(f.x) FROM ProjectedDim d, "
      "ProjectedOther e,ProjectedFact f WHERE d.k=e.k AND e.k=f.k AND "
      "d.flag=1 AND f.x>0 GROUP BY f.k,d.v,e.v ORDER BY f.k";
  const auto expected = RelationalRun(*rs_, sql, /*force_relational=*/true);
  ASSERT_FALSE(expected.empty());
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (rs_->TransactionStats().version_chains != 0) {
    ASSERT_LT(std::chrono::steady_clock::now(), deadline);
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  for (size_t workers : {size_t{1}, size_t{3}}) {
    auto ctx = rs_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fact,
                          ctx.GetTable("ProjectedFact"));
    fact->SetLSTableStore(nullptr);
    fact->SetProjectedLSTableStore(nullptr);
    fact->RejectLSTableCapacity(fact->LayoutGeneration());
    std::atomic<size_t> active{1};
    ScopedQueryParallelismBudget budget(&active, workers);
    EXPECT_EQ(RelationalRun(*rs_, sql, /*force_relational=*/true), expected);
    EXPECT_EQ(fact->GetLSTableStore(), nullptr);
    ASSERT_NE(fact->GetProjectedLSTableStore(), nullptr);
    EXPECT_FALSE(fact->GetProjectedLSTableStore()->HasColumn(2));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

TEST_F(RelationalRegressionTest, ColumnarSetOperationsKeepEmptyRightSide) {
  RelationalRun(*rs_, "CREATE TABLE EmptySetProbe(k INT64)");
  {
    auto ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                          ctx.GetTable("EmptySetProbe"));
    for (int64_t i = 0; i < 9000; ++i) {
      ASSERT_SUCCESS(
          table->Insert(ctx.txn_, Row({i % 7 == 0 ? Value() : Value(i % 3)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  for (const std::string op : {"UNION DISTINCT", "EXCEPT DISTINCT"}) {
    SCOPED_TRACE(op);
    const auto rows = RelationalRun(
        *rs_,
        "SELECT k FROM EmptySetProbe " + op +
            " SELECT k FROM EmptySetProbe WHERE k < 0 ORDER BY k NULLS FIRST");
    EXPECT_EQ(rows, std::vector<Row>({Row({Value()}), Row({Value(0)}),
                                      Row({Value(1)}), Row({Value(2)})}));
  }
}

TEST_F(RelationalRegressionTest,
       TypedUnsignedGroupsKeepTagsOnScanAndArenaReuse) {
  RelationalRun(*rs_, "CREATE TABLE UnsignedGroups (g UINT64, u UINT64)");
  RelationalRun(*rs_,
                "INSERT INTO UnsignedGroups VALUES "
                "(18446744073709551615,18446744073709551610),"
                "(18446744073709551615,5),(0,0),(NULL,NULL)");
  const std::string branch =
      "SELECT g,MIN(u) AS lo,MAX(u) AS hi FROM UnsignedGroups GROUP BY g";
  for (bool reuse : {false, true}) {
    SCOPED_TRACE(reuse);
    std::string sql = branch;
    if (reuse) {
      sql += " UNION ALL ";
      sql += branch;
    }
    sql += " ORDER BY g NULLS FIRST";
    const auto rows = RelationalRun(*rs_, sql);
    const size_t copies = reuse ? 2 : 1;
    ASSERT_EQ(rows.size(), 3 * copies);
    for (size_t i = 0; i < copies; ++i) {
      EXPECT_TRUE(rows[i][0].IsNull());
      EXPECT_TRUE(rows[i][1].IsNull());
      EXPECT_TRUE(rows[i][2].IsNull());
      const Row& zero = rows[copies + i];
      for (size_t c = 0; c < 3; ++c) {
        EXPECT_TRUE(zero[c].IsUnsigned());
        EXPECT_EQ(zero[c].AsString(), "0");
      }
      const Row& large = rows[(2 * copies) + i];
      for (size_t c = 0; c < 3; ++c) {
        EXPECT_TRUE(large[c].IsUnsigned());
      }
      EXPECT_EQ(large[0].AsString(), "18446744073709551615");
      EXPECT_EQ(large[1].AsString(), "5");
      EXPECT_EQ(large[2].AsString(), "18446744073709551610");
    }
  }
}

TEST_F(RelationalRegressionTest, ScanFilterCacheOwnsFrozenResidualBindings) {
  const Schema schema("cached_filter", {Column("k", ValueType::kInt64)});
  // A computed operand keeps this a residual after singleton IN lowering.
  const Expression key = FunctionCallExp("abs", {ColumnValueExp("k")});
  auto slot = std::make_shared<ParameterSlot>(0, Value(1));
  const Expression first = InExpressionExp(key, {slot});
  auto compiled = relational_detail::CompileScanFilter({first}, schema);
  ASSERT_EQ(compiled.residual.size(), 1U);
  slot->Bind(Value(9));
  const Expression same_values =
      InExpressionExp(key, {ConstantValueExp(Value(1))});
  auto reused = relational_detail::CompileScanFilter({same_values}, schema);
  ASSERT_EQ(reused.residual.size(), 1U);
  EXPECT_EQ(reused.residual[0]->Evaluate(Row({Value(1)}), schema), Value(true));
  EXPECT_EQ(reused.residual[0]->Evaluate(Row({Value(9)}), schema),
            Value(false));
  auto rebound = relational_detail::CompileScanFilter({first}, schema);
  ASSERT_EQ(rebound.residual.size(), 1U);
  EXPECT_EQ(rebound.residual[0]->Evaluate(Row({Value(9)}), schema),
            Value(true));
  EXPECT_EQ(compiled.residual[0]->Evaluate(Row({Value(1)}), schema),
            Value(true));
}

TEST_F(RelationalRegressionTest,
       FilteredScalarCountKeepsNullAndUnionSemantics) {
  RelationalRun(*rs_, "CREATE TABLE CountFilter (k INT64, v INT64)");
  RelationalRun(*rs_,
                "INSERT INTO CountFilter VALUES "
                "(NULL,1),(0,1),(1,NULL),(2,1),(9,1),(10,1)");
  EXPECT_EQ(RelationalRun(*rs_, "SELECT COUNT(*) FROM CountFilter WHERE k < 2"),
            std::vector<Row>({Row({Value(2)})}));
  EXPECT_EQ(
      RelationalRun(*rs_,
                    "SELECT COUNT(*), COUNT(*) FROM CountFilter WHERE k >= 9"),
      std::vector<Row>({Row({Value(2), Value(2)})}));
  EXPECT_EQ(RelationalRun(*rs_, "SELECT COUNT(*) FROM CountFilter WHERE k < 0"),
            std::vector<Row>({Row({Value(0)})}));
  EXPECT_EQ(
      RelationalRun(
          *rs_,
          "SELECT SUM(n) FROM (SELECT COUNT(*) AS n FROM CountFilter WHERE k<2 "
          "UNION ALL SELECT COUNT(*) AS n FROM CountFilter WHERE k>=9) u"),
      std::vector<Row>({Row({Value(4)})}));
}

TEST_F(RelationalRegressionTest, ScalarFloatingFiltersKeepAllComparisons) {
  RelationalRun(
      *rs_, "CREATE TABLE FloatSelection(k INT64,v DOUBLE,n DOUBLE NOT NULL)");
  std::vector<Row> rows;
  rows.reserve(32769);
  {
    auto ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                          ctx.GetTable("FloatSelection"));
    for (int64_t i = 0; i < 32769; ++i) {
      double v = static_cast<double>((i % 11) - 5) * 0.5;
      if (i % 97 == 0) {
        v = std::numeric_limits<double>::quiet_NaN();
      } else if (i % 101 == 0) {
        v = std::numeric_limits<double>::infinity();
      } else if (i % 103 == 0) {
        v = -std::numeric_limits<double>::infinity();
      } else if (i % 107 == 0) {
        v = -0.0;
      }
      rows.emplace_back(std::vector<Value>{
          Value(i % 17), i % 13 == 0 ? Value() : Value(v), Value(v)});
      ASSERT_SUCCESS(table->Insert(ctx.txn_, rows.back()).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (rs_->TransactionStats().version_chains != 0) {
    ASSERT_LT(std::chrono::steady_clock::now(), deadline);
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  for (const std::string op : {"=", "<>", "<", "<=", ">", ">="}) {
    for (bool selected : {false, true}) {
      for (size_t column : {size_t{1}, size_t{2}}) {
        int64_t count = 0, sum = 0;
        for (const auto& row : rows) {
          const int64_t k = row[0].value.int_value;
          if (selected && (k < 3 || k > 9)) {
            continue;
          }
          if (row[column].IsNull()) {
            continue;
          }
          const double v = row[column].value.double_value;
          const bool hit = op == "="    ? v == 0.0
                           : op == "<>" ? v != 0.0
                           : op == "<"  ? v < 0.0
                           : op == "<=" ? v <= 0.0
                           : op == ">"  ? v > 0.0
                                        : v >= 0.0;
          if (hit) {
            ++count;
            sum += (k * k) + 1;
          }
        }
        const std::string sql =
            "SELECT SUM(k*k+1),COUNT(*) FROM FloatSelection WHERE " +
            std::string(selected ? "k BETWEEN 3 AND 9 AND " : "") +
            (column == 1 ? "v" : "n") + " " + op + " 0.0";
        EXPECT_EQ(RelationalRun(*rs_, sql),
                  std::vector<Row>{
                      Row({count ? Value(sum) : Value(), Value(count)})});
      }
    }
  }
  for (const auto [lo, hi] :
       std::vector<std::pair<double, double>>{{-1, 1}, {2, 1}, {-0.0, 0.0}}) {
    for (size_t column : {size_t{1}, size_t{2}}) {
      int64_t count = 0, sum = 0;
      double product = 0;
      for (const auto& row : rows) {
        const int64_t k = row[0].value.int_value;
        if (k < 3 || k > 9 || row[column].IsNull()) {
          continue;
        }
        const double value = row[column].value.double_value;
        if (value >= lo && value <= hi) {
          ++count;
          sum += (k * k) + 1;
          product += value * value;
        }
      }
      const std::string name = column == 1 ? "v" : "n";
      for (bool reversed : {false, true}) {
        const std::string lower = name + ">=" + std::to_string(lo);
        const std::string upper = name + "<=" + std::to_string(hi);
        std::string sql = "SELECT SUM(k*k+1),COUNT(*),SUM(";
        sql += name;
        sql += '*';
        sql += name;
        sql += ") FROM FloatSelection WHERE k BETWEEN 3 AND 9 AND ";
        if (reversed) {
          sql += upper;
          sql += " AND ";
          sql += lower;
        } else {
          sql += lower;
          sql += " AND ";
          sql += upper;
        }
        EXPECT_EQ(
            RelationalRun(*rs_, sql),
            std::vector<Row>{Row({count ? Value(sum) : Value(), Value(count),
                                  count ? Value(product) : Value()})});
      }
    }
  }
}

TEST_F(RelationalRegressionTest, ScalarRangeSelectionKeepsNullsAndInt64Bounds) {
  RelationalRun(
      *rs_, "CREATE TABLE RangeSelection(k INT64, j INT64 NOT NULL, v DOUBLE)");
  const std::vector<Value> keys = {
      Value(),   Value(std::numeric_limits<int64_t>::min()),
      Value(-2), Value(-1),
      Value(0),  Value(1),
      Value(2),  Value(std::numeric_limits<int64_t>::max())};
  std::vector<Row> input;
  input.reserve(18000);
  {
    auto ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                          ctx.GetTable("RangeSelection"));
    for (int64_t i = 0; i < 18000; ++i) {
      Value v(static_cast<double>(i % 7));
      if (i % 11 == 0) {
        v = Value();
      } else if (i % 97 == 0) {
        v = Value(std::numeric_limits<double>::quiet_NaN());
      } else if (i % 101 == 0) {
        v = Value(std::numeric_limits<double>::infinity());
      } else if (i % 103 == 0) {
        v = Value(-std::numeric_limits<double>::infinity());
      }
      input.emplace_back(
          std::vector<Value>{keys[i % keys.size()], Value(i % 5), v});
      ASSERT_SUCCESS(table->Insert(ctx.txn_, input.back()).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (rs_->TransactionStats().version_chains != 0) {
    ASSERT_LT(std::chrono::steady_clock::now(), deadline);
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  for (const auto [lo, hi] : std::vector<std::pair<int64_t, int64_t>>{
           {std::numeric_limits<int64_t>::min(),
            std::numeric_limits<int64_t>::max()},
           {std::numeric_limits<int64_t>::min(), -1},
           {-1, 1},
           {2, std::numeric_limits<int64_t>::max()},
           {3, 4},
           {1, -1}}) {
    SCOPED_TRACE(std::to_string(lo) + ".." + std::to_string(hi));
    int64_t count = 0;
    double sum = 0;
    std::set<double> distinct;
    for (const Row& row : input) {
      if (row[0].IsNull() || row[0].value.int_value < lo ||
          row[0].value.int_value > hi || row[1].value.int_value < 1 ||
          row[1].value.int_value > 3 || row[2].IsNull()) {
        continue;
      }
      const double v = row[2].value.double_value;
      // SQL comparisons with NaN are false, so NaN fails both BETWEENs; the
      // negated form `(v < 0 || v > 1) && ...` would wrongly admit it.
      const bool in_range = (v >= 0 && v <= 1) || (v >= 4 && v <= 6);
      if (!in_range) {
        continue;
      }
      ++count;
      sum += v;
      distinct.insert(v);
    }
    const std::string branch =
        "SELECT AVG(v),COUNT(v),COUNT(DISTINCT v) FROM RangeSelection WHERE "
        "k BETWEEN " +
        std::to_string(lo) + " AND " + std::to_string(hi) +
        " AND j BETWEEN 1 AND 3 AND (v BETWEEN 0 AND 1 OR v BETWEEN 4 AND 6)";
    const Row expected(
        {(count != 0) ? Value(sum / static_cast<double>(count)) : Value(),
         Value(count), Value(static_cast<int64_t>(distinct.size()))});
    EXPECT_EQ(RelationalRun(*rs_, branch), std::vector<Row>({expected}));
    std::string reversed = branch;
    const auto pos = reversed.find("v BETWEEN 0 AND 1");
    ASSERT_NE(pos, std::string::npos);
    reversed.replace(pos, std::string("v BETWEEN 0 AND 1").size(),
                     "(v <= 1 AND v >= 0)");
    std::string union_sql = branch;
    union_sql += " UNION ALL ";
    union_sql += reversed;
    EXPECT_EQ(RelationalRun(*rs_, union_sql),
              std::vector<Row>({expected, expected}));
  }
}

TEST_F(RelationalRegressionTest,
       StageJitFusedFilterProjectPreservesRowPositions) {
  const Schema schema("t", {Column("a", ValueType::kInt64)});
  const Expression pred =
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{1})));
  const std::vector<NamedExpression> exprs{
      NamedExpression("a", ColumnValueExp("a"))};
  DataChunk input;
  input.Initialize(schema, 2);
  input.Append(Row({Value(int64_t{1})}), RowPosition(11, 3));
  input.Append(Row({Value(int64_t{2})}), RowPosition(22, 4));

  FusedFilterProjectOp op(pred, exprs, std::vector<size_t>{0}, schema, schema);
  DataChunk output;
  bool exhausted = false;
  ASSERT_EQ(op.Process(nullptr, input, &output, &exhausted), Status::kSuccess);

  ASSERT_EQ(output.Size(), 1U);
  EXPECT_EQ(output.RowAt(0), Row({Value(int64_t{2})}));
  EXPECT_EQ(output.PositionAt(0), RowPosition(22, 4));
}

TEST_F(RelationalRegressionTest,
       RankLimitGuardDoesNotLeakIntoScalarSubqueryRollup) {
  RelationalRun(*rs_,
                "CREATE TABLE rank_leak_t (cat INT64, sub INT64, d DOUBLE)");
  RelationalRun(*rs_,
                "INSERT INTO rank_leak_t VALUES "
                "(1,1,10.0),(1,2,30.0),(1,3,20.0),(2,1,5.0),(2,2,7.0)");

  const std::vector<Row> rows =
      RelationalRun(*rs_,
                    "SELECT cat, sub, amt, "
                    "RANK() OVER (PARTITION BY cat ORDER BY amt DESC) AS rnk, "
                    "(SELECT SUM(amt) FROM (SELECT cat, sub, SUM(d) AS amt "
                    "FROM rank_leak_t GROUP BY ROLLUP(cat, sub))) AS leak_sum "
                    "FROM (SELECT cat, sub, SUM(d) AS amt "
                    "FROM rank_leak_t GROUP BY ROLLUP(cat, sub)) "
                    "QUALIFY rnk <= 1 ORDER BY cat, amt DESC");

  ASSERT_FALSE(rows.empty());
  for (const Row& row : rows) {
    EXPECT_DOUBLE_EQ(row[4].value.double_value, 216.0);
  }
}

TEST_F(RelationalRegressionTest,
       ByNameSetOperationAlignsIntersectSegmentAgainstBackTerm) {
  const std::vector<Row> valid =
      RelationalRun(*rs_,
                    "SELECT 1 AS a, 10 AS b UNION ALL SELECT 2 AS x, 20 AS y "
                    "INTERSECT DISTINCT BY NAME SELECT 20 AS y, 2 AS x");

  ASSERT_EQ(valid.size(), 2U);
  EXPECT_EQ(valid[0], Row({Value(int64_t{1}), Value(int64_t{10})}));
  EXPECT_EQ(valid[1], Row({Value(int64_t{2}), Value(int64_t{20})}));

  TransactionContext ctx = rs_->BeginContext();
  SqlEngine engine(*rs_);
  StatusOr<Executor> invalid =
      engine.Prepare(ctx,
                     "SELECT 1 AS a, 0 AS b UNION ALL SELECT 2 AS x, 20 AS y "
                     "INTERSECT DISTINCT BY NAME SELECT 2 AS a, 20 AS b");
  bool failed = !invalid.HasValue();
  if (!failed) {
    Row row;
    while (invalid.Value()->Next(&row, nullptr)) {
    }
    failed = invalid.Value()->GetStatus() != Status::kSuccess;
  }
  EXPECT_TRUE(failed);
  EXPECT_EQ(ctx.Abort(), Status::kSuccess);
}

TEST_F(RelationalRegressionTest, GroupedHavingUnknownColumnFailsOnEmptyTable) {
  RelationalRun(
      *rs_, "CREATE TABLE empty_having_t (id INT64, val INT64, mask INT64)");

  for (std::string_view sql : {
           "SELECT mgr, SUM(mask) FROM empty_having_t GROUP BY mgr HAVING "
           "SUM(mask) > 0",
           "SELECT id, SUM(mask) FROM empty_having_t GROUP BY id HAVING "
           "SUM(mgr) > 0",
           "SELECT id, SUM(mask) FROM empty_having_t GROUP BY id HAVING "
           "mgr > 0",
           "SELECT SUM(mask) FROM empty_having_t HAVING SUM(mgr) > 0",
       }) {
    TransactionContext ctx = rs_->BeginContext();
    SqlEngine engine(*rs_);
    StatusOr<Executor> prep = engine.Prepare(ctx, sql);
    bool failed = !prep.HasValue();
    if (!failed) {
      Row row;
      while (prep.Value()->Next(&row, nullptr)) {
      }
      failed = prep.Value()->GetStatus() != Status::kSuccess;
    }
    EXPECT_TRUE(failed) << sql;
    EXPECT_EQ(ctx.Abort(), Status::kSuccess);
  }
}

}  // namespace
}  // namespace tinylamb
