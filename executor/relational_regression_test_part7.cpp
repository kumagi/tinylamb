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

#include "common/test_util.hpp"
#include "executor/relational_regression_test.hpp"

namespace tinylamb {
namespace {
TEST_F(RelationalRegressionTest,
       LargeOrderedFilterPreservesDuplicatesAndNulls) {
  RelationalRun(*rs_, "CREATE TABLE OrderedFilterDim(k INT64,keep INT64)");
  RelationalRun(*rs_, "CREATE TABLE OrderedFilterFact(k INT64,p INT64)");
  RelationalRun(*rs_, "CREATE TABLE OrderedFilterPad(k INT64)");
  constexpr int64_t kDimension = 40000;
  constexpr int64_t kFact = 160000;
  int64_t expected_count = 0, expected_matched = 0;
  {
    auto context = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, dim,
                          context.GetTable("OrderedFilterDim"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fact,
                          context.GetTable("OrderedFilterFact"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, pad,
                          context.GetTable("OrderedFilterPad"));
    for (int64_t k = 0; k < kDimension; ++k) {
      ASSERT_SUCCESS(
          dim->Insert(context.txn_, Row({Value(k), Value(k % 8 == 7 ? 1 : 0)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(
        dim->Insert(context.txn_, Row({Value(7), Value(1)})).GetStatus());
    ASSERT_SUCCESS(
        dim->Insert(context.txn_, Row({Value(), Value(1)})).GetStatus());
    for (int64_t k = 0; k < 8; ++k) {
      ASSERT_SUCCESS(pad->Insert(context.txn_, Row({Value(k)})).GetStatus());
    }
    for (int64_t i = 0; i < kFact; ++i) {
      const bool null_key = i % 101 == 0;
      const bool missing = i % 127 == 0;
      const bool null_pad = i % 107 == 0;
      const int64_t key = missing ? kDimension + 1000 : i % kDimension;
      ASSERT_SUCCESS(
          fact->Insert(context.txn_, Row({null_key ? Value() : Value(key),
                                          null_pad ? Value() : Value(i % 17)}))
              .GetStatus());
      if (!null_key && !missing && key % 8 == 7) {
        const int64_t copies = key == 7 ? 2 : 1;
        expected_count += copies;
        if (!null_pad && i % 17 < 8) {
          expected_matched += copies;
        }
      }
    }
    ASSERT_SUCCESS(context.PreCommit());
  }
  RelationalRun(*rs_, "ANALYZE");
  const std::string sql =
      "SELECT COUNT(*),COUNT(p.k) FROM OrderedFilterFact f "
      "JOIN OrderedFilterDim d ON f.k=d.k LEFT JOIN OrderedFilterPad p ON "
      "f.p=p.k "
      "WHERE d.keep=1";
  for (const size_t workers : {size_t{1}, size_t{4}}) {
    std::atomic<size_t> active{0};
    ScopedQueryParallelismBudget budget(&active, workers);
    EXPECT_EQ(RelationalRun(*rs_, sql),
              std::vector<Row>(
                  {Row({Value(expected_count), Value(expected_matched)})}));
    const auto profile = ExplainAnalyze(*rs_, sql, /*force_relational=*/true);
    const std::string field = "scan_output_rows=";
    const auto position = profile.find(field);
    ASSERT_NE(position, std::string::npos) << profile;
    EXPECT_LT(std::stoull(profile.substr(position + field.size())), 100000U)
        << profile;
  }
}

TEST_F(RelationalRegressionTest, RelativeDimensionPreloadKeepsDeferredFact) {
  RelationalRun(*rs_,
                "CREATE TABLE PreloadDim (k INT64,g INT64,label STRING(MAX))");
  RelationalRun(*rs_, "CREATE TABLE PreloadDate (k INT64,y INT64,z INT64)");
  RelationalRun(*rs_, "CREATE TABLE PreloadFact (dk INT64,dt INT64,v INT64)");
  constexpr int64_t kDim = 40000;
  constexpr int64_t kFact = kDim * 4;
  constexpr std::array<std::string_view, 3> kLabels{"0", "1", "2"};
  std::map<std::pair<int64_t, std::string_view>, int64_t> counts;
  std::map<std::tuple<int64_t, std::string_view, int64_t>, int64_t> wide_counts;
  {
    auto context = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, dim,
                          context.GetTable("PreloadDim"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, date,
                          context.GetTable("PreloadDate"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fact,
                          context.GetTable("PreloadFact"));
    for (int64_t i = 0; i < kDim; ++i) {
      ASSERT_TRUE(dim->Insert(context.txn_, Row({Value(i), Value(i % 7),
                                                 Value(std::to_string(i % 3))}))
                      .HasValue());
    }
    for (int64_t i = 0; i < 100; ++i) {
      ASSERT_TRUE(
          date->Insert(context.txn_, Row({Value(i), Value(i / 10),
                                          i % 3 == 0 ? Value() : Value(i % 3)}))
              .HasValue());
    }
    for (int64_t i = 0; i < kFact; ++i) {
      const bool null_key = i % 101 == 0;
      const int64_t key = i % kDim;
      ASSERT_TRUE(
          fact->Insert(context.txn_, Row({null_key ? Value() : Value(key),
                                          Value(i % 100), Value(1)}))
              .HasValue());
      if (!null_key && (i % 100) / 10 == 1) {
        const auto label = kLabels[static_cast<size_t>(key % 3)];
        ++counts[{key % 7, label}];
        ++wide_counts[{key % 7, label,
                       ((i % 100) % 3 == 0 ? -1 : (i % 100) % 3)}];
      }
    }
    ASSERT_SUCCESS(context.PreCommit());
  }
  RelationalRun(*rs_, "ANALYZE");
  const std::string sql =
      "SELECT d.g,d.label,t.y,SUM(f.v) FROM PreloadDim d,PreloadFact "
      "f,PreloadDate t "
      "WHERE d.k=f.dk AND t.k=f.dt AND t.y=1 GROUP BY d.g,d.label,t.y "
      "ORDER BY d.g,d.label,t.y";
  std::vector<Row> expected;
  expected.reserve(counts.size());
  for (const auto& [key, count] : counts) {
    expected.emplace_back(Row({Value(key.first), Value(std::string(key.second)),
                               Value(1), Value(count)}));
  }
  const std::string wide_sql =
      "SELECT d.g,d.label,t.y,t.z,SUM(f.v) FROM PreloadDim d,PreloadFact "
      "f,PreloadDate t "
      "WHERE d.k=f.dk AND t.k=f.dt AND t.y=1 GROUP BY d.g,d.label,t.y,t.z "
      "ORDER BY d.g,d.label,t.y,t.z";
  const auto wide_expected = [&] {
    std::vector<Row> rows;
    rows.reserve(wide_counts.size());
    for (const auto& [key, count] : wide_counts) {
      rows.emplace_back(Row(
          {Value(std::get<0>(key)), Value(std::string(std::get<1>(key))),
           Value(1), std::get<2>(key) == -1 ? Value() : Value(std::get<2>(key)),
           Value(count)}));
    }
    return rows;
  };
  for (const size_t workers : {size_t{1}, size_t{4}}) {
    std::atomic<size_t> active{1};
    ScopedQueryParallelismBudget budget(&active, workers);
    EXPECT_EQ(RelationalRun(*rs_, sql), expected);
    EXPECT_EQ(RelationalRun(*rs_, wide_sql), wide_expected());
  }
  // A duplicate dimension key must retain join multiplicity via fallback.
  RelationalRun(*rs_, "INSERT INTO PreloadDate VALUES (10,1,1)");
  for (int64_t i = 10; i < kFact; i += 100) {
    if (i % 101 != 0) {
      const int64_t key = i % kDim;
      ++wide_counts[{key % 7, std::to_string(key % 3), 1}];
    }
  }
  EXPECT_EQ(RelationalRun(*rs_, wide_sql), wide_expected());
}

TEST_F(RelationalRegressionTest, FusedCountHavingKeepsAllComparisonsAndNulls) {
  for (const std::string op : {"=", "!=", "<", "<=", ">", ">="}) {
    const std::string join =
        " FROM SmallKeys d LEFT JOIN AggTable a ON d.k=a.k AND a.k<3 ";
    std::string reference = "SELECT * FROM (SELECT d.k,COUNT(a.k) AS n";
    reference.append(join)
        .append("GROUP BY d.k) t WHERE n ")
        .append(op)
        .append(" 10 ORDER BY k");
    std::string fused = "SELECT d.k,COUNT(a.k) AS n";
    fused.append(join)
        .append("GROUP BY d.k HAVING COUNT(a.k) ")
        .append(op)
        .append(" 10 ORDER BY d.k");
    const auto expected = RelationalRun(*rs_, reference);
    EXPECT_EQ(RelationalRun(*rs_, fused), expected);
    EXPECT_EQ(
        RelationalRun(*rs_,
                      "SELECT d.k,COUNT(*) AS n FROM SmallKeys d,AggTable a "
                      "WHERE d.k=a.k GROUP BY d.k HAVING COUNT(*) " +
                          op + " 20 ORDER BY d.k"),
        RelationalRun(*rs_,
                      "SELECT * FROM (SELECT d.k,COUNT(*) AS n FROM SmallKeys "
                      "d,AggTable a "
                      "WHERE d.k=a.k GROUP BY d.k) t WHERE n " +
                          op + " 20 ORDER BY k"));
  }
}

TEST_F(RelationalRegressionTest, CompactGroupingWithoutAggregatesKeepsPeers) {
  EXPECT_EQ(
      RelationalRun(*rs_, R"sql(
    SELECT k,v FROM (
      SELECT k,v FROM (SELECT 1 AS k,'a' AS v UNION ALL SELECT 1,'a'
                       UNION ALL SELECT 2,NULL UNION ALL SELECT 2,NULL
                       UNION ALL SELECT NULL,'b') t GROUP BY k,v
    ) g ORDER BY k NULLS FIRST
  )sql"),
      std::vector<Row>({Row({Value(), Value("b")}), Row({Value(1), Value("a")}),
                        Row({Value(2), Value()})}));
  EXPECT_TRUE(
      RelationalRun(
          *rs_, "SELECT k FROM (SELECT k FROM AggTable WHERE k<0 GROUP BY k) g")
          .empty());
}

TEST(RelationalPlanningTest, JoinKeyEncodingMatchesValueEncoding) {
  const std::vector<Value> values = {
      Value(),
      Value(std::numeric_limits<int64_t>::min()),
      Value(std::numeric_limits<int64_t>::max()),
      Value(std::numeric_limits<int64_t>::max()).WithUnsigned(),
      Value::DateFromDays(42),
      Value(""),
      Value("a"),
      Value("abcdefgh"),
      Value("abcdefghi"),
      Value("abcdefghijklmnop"),
      Value(1.25),
      Value(-1.25),
      Value(0.0),
      Value(std::numeric_limits<double>::quiet_NaN()),
      Value::Array({Value(int64_t{1}), Value()}, "INT64")};
  for (const Value& value : values) {
    const Row input({value, Value("tail")});
    const Row expected({value, Value("tail")});
    EXPECT_EQ(relational_detail::EncodeJoinKey(input, {0, 1}),
              expected.EncodeMemcomparableFormat());
  }
  const Row negative_zero({Value(-0.0), Value("tail")});
  const Row positive_zero({Value(0.0), Value("tail")});
  EXPECT_EQ(relational_detail::EncodeJoinKey(negative_zero, {0, 1}),
            positive_zero.EncodeMemcomparableFormat());
}

TEST(RelationalPlanningTest, EstimateJoinRowsHandlesScalarKeyDomains) {
  const std::vector<Expression> int_keys = {BinaryExpressionExp(
      ColumnValueExp("key"), BinaryOperation::kEquals, ColumnValueExp("key"))};
  relational_detail::Relation int_left;
  int_left.schema = Schema("left", {Column("key", ValueType::kInt64)});
  int_left.AddRow(Row({Value(int64_t{1})}));
  int_left.AddRow(Row({Value(int64_t{2})}));
  int_left.AddRow(Row({Value(int64_t{2})}));
  int_left.AddRow(Row({Value()}));
  relational_detail::Relation int_right;
  int_right.schema = Schema("right", {Column("key", ValueType::kInt64)});
  int_right.AddRow(Row({Value(int64_t{2})}));
  int_right.AddRow(Row({Value(int64_t{2})}));
  int_right.AddRow(Row({Value(int64_t{3})}));
  int_right.AddRow(Row({Value()}));
  EXPECT_EQ(relational_detail::EstimateJoinRows(int_left, int_right, int_keys),
            4U);

  const std::vector<Expression> string_keys = {BinaryExpressionExp(
      ColumnValueExp("key"), BinaryOperation::kEquals, ColumnValueExp("key"))};
  relational_detail::Relation string_left;
  string_left.schema = Schema("left", {Column("key", ValueType::kVarChar)});
  string_left.AddRow(Row({Value("a")}));
  string_left.AddRow(Row({Value("b")}));
  string_left.AddRow(Row({Value("b")}));
  string_left.AddRow(Row({Value()}));
  relational_detail::Relation string_right;
  string_right.schema = Schema("right", {Column("key", ValueType::kVarChar)});
  string_right.AddRow(Row({Value("b")}));
  string_right.AddRow(Row({Value("b")}));
  string_right.AddRow(Row({Value("c")}));
  string_right.AddRow(Row({Value()}));
  EXPECT_EQ(relational_detail::EstimateJoinRows(string_left, string_right,
                                                string_keys),
            4U);
}

TEST_F(RelationalRegressionTest, ScalarIntervalFoldKeepsNullsAndBoundaries) {
  auto setup = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, table,
      rs_->CreateTable(
          setup, Schema("IntervalFold", {Column("k", ValueType::kInt64),
                                         Column("v", ValueType::kDouble)})));
  const std::vector<Row> pattern{
      Row({Value(), Value(100.0)}),
      Row({Value(-2), Value(1.5)}),
      Row({Value(0), Value()}),
      Row({Value(1), Value(-2.0)}),
      Row({Value(2), Value(4.5)}),
      Row({Value(std::numeric_limits<int64_t>::min()), Value(8.0)}),
      Row({Value(std::numeric_limits<int64_t>::max()), Value(16.0)})};
  constexpr int kRepeats = 512;
  for (int i = 0; i < kRepeats; ++i) {
    for (const Row& row : pattern) {
      ASSERT_SUCCESS(table.Insert(setup.txn_, row).GetStatus());
    }
  }
  ASSERT_SUCCESS(setup.PreCommit());
  const auto run = [&](const std::string& predicate) {
    std::string sql = "SELECT ";
    for (const auto* aggregate : {"COUNT(*)", "SUM(v)", "AVG(v)"}) {
      if (sql != "SELECT ") {
        sql += ", ";
      }
      sql += "(SELECT ";
      sql += aggregate;
      sql += " FROM IntervalFold WHERE ";
      sql += predicate;
      sql += ")";
    }
    sql += " FROM KeyTable WHERE k = 0";
    return RelationalRun(*rs_, sql);
  };
  for (size_t worker_count : {1U, 2U}) {
    std::atomic<size_t> active{0};
    ScopedQueryParallelismBudget budget(&active, worker_count);
    EXPECT_EQ(run("k >= -2 AND k <= 2"),
              std::vector<Row>({Row({Value(kRepeats * 4), Value(kRepeats * 4.0),
                                     Value(4.0 / 3.0)})}));
    EXPECT_EQ(run("k > -2 AND k < 2"),
              std::vector<Row>({Row({Value(kRepeats * 2),
                                     Value(kRepeats * -2.0), Value(-2.0)})}));
    EXPECT_EQ(run("k = 0"),
              std::vector<Row>({Row({Value(kRepeats), Value(), Value()})}));
    for (const auto* predicate :
         {"k > 9223372036854775807", "k < -9223372036854775808",
          "k >= 2 AND k < 1"}) {
      EXPECT_EQ(run(predicate),
                std::vector<Row>({Row({Value(0), Value(), Value()})}));
    }
    EXPECT_EQ(run("k >= 1 AND k <= 2 AND v > 0"),
              std::vector<Row>(
                  {Row({Value(kRepeats), Value(kRepeats * 4.5), Value(4.5)})}));
  }
  RelationalRun(*rs_,
                "INSERT INTO IntervalFold VALUES (1, CAST('inf' AS FLOAT64))");
  const auto infinite = run("k = 1");
  ASSERT_EQ(infinite.size(), 1U);
  EXPECT_TRUE(std::isinf(infinite[0][1].value.double_value));
  EXPECT_TRUE(std::isinf(infinite[0][2].value.double_value));
  RelationalRun(*rs_,
                "INSERT INTO IntervalFold VALUES (1, CAST('nan' AS FLOAT64))");
  const auto nan = run("k = 1");
  ASSERT_EQ(nan.size(), 1U);
  EXPECT_TRUE(std::isnan(nan[0][1].value.double_value));
  EXPECT_TRUE(std::isnan(nan[0][2].value.double_value));
}

TEST_F(RelationalRegressionTest, NarrowScalarAggregatesKeepNullAndEmptyInput) {
  RelationalRun(*rs_,
                "CREATE TABLE narrow_scalar (padding STRING, a INT64, "
                "b FLOAT64, unused STRING)");
  RelationalRun(*rs_,
                "INSERT INTO narrow_scalar VALUES "
                "('x', NULL, NULL, 'y'), ('x', 3, 2.5, 'y'), "
                "('x', 5, NULL, 'y')");
  EXPECT_EQ(
      RelationalRun(*rs_,
                    "SELECT COUNT(*), COUNT(a), SUM(a), SUM(b) "
                    "FROM narrow_scalar"),
      std::vector<Row>({Row({Value(3), Value(2), Value(8), Value(2.5)})}));
  EXPECT_EQ(RelationalRun(*rs_, "SELECT COUNT(*) FROM narrow_scalar"),
            std::vector<Row>({Row({Value(3)})}));
  RelationalRun(*rs_, "DELETE FROM narrow_scalar");
  EXPECT_EQ(RelationalRun(*rs_,
                          "SELECT COUNT(*), SUM(a), SUM(b) "
                          "FROM narrow_scalar"),
            std::vector<Row>({Row({Value(0), Value(), Value()})}));
}

}  // namespace
}  // namespace tinylamb
