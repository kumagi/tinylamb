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

#include "common/scope_exit.hpp"
#include "common/test_util.hpp"
#include "executor/relational_regression_test.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/selection_plan.hpp"

namespace tinylamb {
namespace {
TEST_F(RelationalRegressionTest, StringSubqueryMembershipKeepsNullAndNotIn) {
  RelationalRun(*rs_, "CREATE TABLE StringMembers (s STRING)");
  RelationalRun(*rs_,
                "INSERT INTO StringMembers VALUES ('a'),('a'),('b'),(NULL)");
  RelationalRun(*rs_, "CREATE TABLE StringProbes (s STRING)");
  RelationalRun(*rs_,
                "INSERT INTO StringProbes VALUES ('a'),('b'),('c'),(NULL)");
  EXPECT_EQ(RelationalRun(*rs_,
                          "SELECT s FROM StringProbes WHERE s IN (SELECT s "
                          "FROM StringMembers) ORDER BY s"),
            std::vector<Row>({Row({Value("a")}), Row({Value("b")})}));
  EXPECT_TRUE(RelationalRun(*rs_,
                            "SELECT s FROM StringProbes WHERE s NOT IN (SELECT "
                            "s FROM StringMembers)")
                  .empty());
  EXPECT_EQ(RelationalRun(*rs_,
                          "SELECT s FROM StringProbes WHERE s NOT IN "
                          "(SELECT s FROM StringMembers WHERE s IS NOT NULL)"),
            std::vector<Row>({Row({Value("c")})}));
  EXPECT_EQ(RelationalRun(*rs_,
                          "SELECT COUNT(*) FROM StringProbes WHERE s NOT IN "
                          "(SELECT s FROM StringMembers WHERE FALSE)"),
            std::vector<Row>({Row({Value(4)})}));
  // Spaced/structured members keep the canonical evaluator fallback.
  RelationalRun(*rs_, "INSERT INTO StringMembers VALUES ('two words')");
  RelationalRun(*rs_, "INSERT INTO StringProbes VALUES ('two words')");
  EXPECT_EQ(RelationalRun(*rs_,
                          "SELECT COUNT(*) FROM StringProbes WHERE s IN "
                          "(SELECT s FROM StringMembers)"),
            std::vector<Row>({Row({Value(3)})}));
}

TEST_F(RelationalRegressionTest, CrossedPrefixDisjunctionKeepsBothFilters) {
  RelationalRun(*rs_, "CREATE TABLE PrefixCross (k INT64,s STRING,t STRING)");
  RelationalRun(*rs_,
                "INSERT INTO PrefixCross VALUES "
                "(1,'ABx','CDx'),(2,'bad','CDx'),(3,'ABx','bad'),(4,NULL,'CDx')"
                ",(5,'ABx',NULL)");
  EXPECT_EQ(RelationalRun(*rs_,
                          "SELECT k FROM PrefixCross WHERE "
                          "(SUBSTR(s,1,2) IN ('AB','XY') OR k=99) AND "
                          "(SUBSTR(t,1,2) IN ('CD','ZZ') OR k=98) ORDER BY k"),
            std::vector<Row>({Row({Value(1)})}));
}

TEST_F(RelationalRegressionTest, StreamHavingFoldsUncorrelatedScalar) {
  EXPECT_EQ(RelationalRun(
                *rs_,
                "SELECT k,SUM(v) FROM AggTable GROUP BY k "
                "HAVING SUM(v) > (SELECT COUNT(*) FROM SmallKeys) ORDER BY k"),
            RelationalRun(*rs_,
                          "SELECT k,SUM(v) FROM AggTable GROUP BY k HAVING "
                          "SUM(v)>4 ORDER BY k"));
}

TEST_F(RelationalRegressionTest, SameTableHavingThresholdFollowsSnapshot) {
  RelationalRun(
      *rs_, "CREATE TABLE Profit (k INT64, store INT64, v INT64, addr INT64)");
  RelationalRun(
      *rs_, "INSERT INTO Profit VALUES (1,4,10,NULL),(2,4,20,1),(3,5,80,NULL)");
  {
    auto writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, profit, rs_->GetTable(writer, "Profit"));
    for (int i = 0; i < 16400; ++i) {
      ASSERT_SUCCESS(
          profit
              .Insert(writer.txn_, Row({Value(3), Value(5), Value(i), Value()}))
              .GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
    auto ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CompactTableToTlcs(ctx, "Profit"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  constexpr auto sql =
      "SELECT k FROM Profit WHERE store=4 GROUP BY k "
      "HAVING AVG(v) > (SELECT AVG(v) FROM Profit "
      "WHERE store=4 AND addr IS NULL GROUP BY store)";

  const auto first = RelationalRun(*rs_, sql, true);
  RelationalRun(*rs_, "INSERT INTO Profit VALUES (1,4,40,NULL)");
  const auto second = RelationalRun(*rs_, sql, true);

  EXPECT_EQ(first, std::vector<Row>({Row({Value(2)})}));
  EXPECT_TRUE(second.empty());
}

TEST_F(RelationalRegressionTest, DisjunctiveDimensionsKeepFactMultiplicity) {
  RelationalRun(*rs_, "CREATE TABLE Places (pk INT64, zip STRING)");
  RelationalRun(*rs_, "CREATE TABLE Buyers (bk INT64, addr INT64)");
  RelationalRun(*rs_, "CREATE TABLE Products (ik INT64, model STRING)");
  RelationalRun(*rs_, "INSERT INTO Places VALUES (1,'AB1'),(2,NULL),(3,'XY1')");
  RelationalRun(*rs_, "INSERT INTO Buyers VALUES (1,1),(2,2),(3,3)");
  RelationalRun(*rs_,
                "INSERT INTO Products VALUES (1,'m'),(2,'m'),(3,'n'),(4,NULL)");
  RelationalRun(
      *rs_, "CREATE TABLE Purchased (buyer INT64, item INT64, price INT64)");
  RelationalRun(*rs_,
                "INSERT INTO Purchased VALUES "
                "(1,2,10),(1,2,10),(2,2,20),(1,4,30),(3,4,40),(99,2,50)");
  {
    auto writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, fact, rs_->GetTable(writer, "Purchased"));
    for (int i = 0; i < 2048; ++i) {
      ASSERT_SUCCESS(
          fact.Insert(writer.txn_, Row({Value(3), Value(3), Value(1)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }
  for (const char* name : {"Places", "Buyers", "Products", "Purchased"}) {
    auto ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CompactTableToTlcs(ctx, name));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  const auto result = RelationalRun(
      *rs_,
      "SELECT buyer, SUM(price) FROM Purchased,Buyers,Places,Products "
      "WHERE buyer=bk AND addr=pk AND item=ik AND "
      "(SUBSTR(zip,1,2) IN ('AB','CD') OR model IN (SELECT model FROM Products "
      "WHERE ik IN (1,4))) "
      "GROUP BY buyer ORDER BY buyer",
      true);

  EXPECT_EQ(result, std::vector<Row>({Row({Value(1), Value(50)}),
                                      Row({Value(2), Value(20)})}));
}

TEST_F(RelationalRegressionTest,
       OrderedGroupBoundaryRequiresPassingDistinctGroups) {
  RelationalRun(*rs_,
                "CREATE TABLE Visits (id INT64, region INT64, category INT64)");
  RelationalRun(*rs_, "CREATE TABLE Seen (sid INT64)");
  RelationalRun(*rs_, "INSERT INTO Seen VALUES (0),(1),(3)");
  {
    auto writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, visits, rs_->GetTable(writer, "Visits"));
    for (int i = 0; i < 20000; ++i) {
      ASSERT_SUCCESS(
          visits
              .Insert(writer.txn_,
                      Row({Value(i % 4), i % 4 == 3 ? Value(1) : Value(),
                           Value(i % 4)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
    auto ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CompactTableToTlcs(ctx, "Visits"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  const std::string sql =
      "SELECT region,category,COUNT(*) FROM Visits WHERE "
      "EXISTS (SELECT 1 FROM Seen WHERE sid=id) GROUP BY region,category ORDER "
      "BY region ";

  const auto first =
      RelationalRun(*rs_, sql + "NULLS FIRST,category LIMIT 2", true);
  const auto insufficient =
      RelationalRun(*rs_, sql + "NULLS FIRST,category LIMIT 3", true);
  const auto last =
      RelationalRun(*rs_, sql + "NULLS LAST,category LIMIT 1", true);

  const Row a({Value(), Value(0), Value(5000)});
  const Row b({Value(), Value(1), Value(5000)});
  const Row c({Value(1), Value(3), Value(5000)});
  EXPECT_EQ(first, std::vector<Row>({a, b}));
  EXPECT_EQ(insufficient, std::vector<Row>({a, b, c}));
  EXPECT_EQ(last, std::vector<Row>({c}));
}

TEST_F(RelationalRegressionTest, DerivedCrossJoinStarPreservesFromOrder) {
  const auto rows =
      RelationalRun(*rs_,
                    "SELECT * FROM (SELECT 1 AS a) x, (SELECT 2 AS b) y, "
                    "(SELECT 3 AS c) z");
  ASSERT_EQ(rows.size(), 1);
  EXPECT_EQ(rows[0], Row({Value(1), Value(2), Value(3)}));
  const auto mixed =
      RelationalRun(*rs_,
                    "SELECT z.*, * EXCEPT(b), y.* FROM (SELECT 1 AS a) x, "
                    "(SELECT 2 AS b) y, (SELECT 3 AS c) z");
  ASSERT_EQ(mixed.size(), 1);
  EXPECT_EQ(mixed[0], Row({Value(3), Value(1), Value(3), Value(2)}));
}

TEST_F(RelationalRegressionTest, CorrelatedCteIndexTracksBindingAndNullKeys) {
  auto context = rs_->BeginContext();
  relational_detail::ExecutionRuntime runtime;
  context.set_execution_runtime(&runtime);
  SelectSource source;
  source.table = "materialized";
  source.alias = "m";
  auto avg = std::make_shared<AggregateExpression>(
      AggregationType::kAvg, ColumnValueExp(ColumnName("m", "v")));
  auto equal = BinaryExpressionExp(ColumnValueExp(ColumnName("m", "k")),
                                   BinaryOperation::kEquals,
                                   ColumnValueExp(ColumnName("o", "k")));
  SelectStatement statement({NamedExpression("average", avg)}, {}, equal);
  statement.SetSources({source});
  const Schema outer_schema("o", {Column("k", ValueType::kInt64)});
  relational_detail::CteMap ctes;
  auto bind = [&](int value) {
    auto relation = std::make_shared<relational_detail::Relation>();
    relation->schema = Schema("materialized", {Column("k", ValueType::kInt64),
                                               Column("v", ValueType::kInt64)});
    relation->AddRow(Row({Value(1), Value(value)}));
    relation->AddRow(Row({Value(1), Value(value + 2)}));
    relation->AddRow(Row({Value(1), Value()}));
    relation->AddRow(Row({Value(), Value(999)}));
    ctes["materialized"] = relation;
  };
  auto probe = [&](Value key, Value expected) {
    const Row row({std::move(key)});
    const relational_detail::Scope scope{.row = &row, .schema = &outer_schema};
    auto result = relational_detail::ExecuteCorrelatedSingleSource(
        context, statement, scope, ctes);
    ASSERT_TRUE(result.has_value());
    const auto res_rows = result->InMemoryRows();
    ASSERT_EQ(res_rows.size(), 1U);
    EXPECT_EQ(res_rows[0], Row({std::move(expected)}));
    ASSERT_TRUE(runtime.correlated_indexes.contains(&statement));
    EXPECT_EQ(runtime.correlated_indexes.at(&statement)->source_cte,
              ctes.at("materialized"));
  };
  bind(10);
  probe(Value(1), Value(11.0));
  probe(Value(1), Value(11.0));
  probe(Value(2), Value());
  probe(Value(), Value());
  // Same AST and outer key, new WITH/recursive binding: rebuild the index.
  bind(40);
  probe(Value(1), Value(41.0));
  context.set_execution_runtime(nullptr);
  EXPECT_EQ(tinylamb::Status::kSuccess, context.Abort());
}

TEST_F(RelationalRegressionTest, StringCorrelationDomainTracksGeneration) {
  auto context = rs_->BeginContext();
  relational_detail::ExecutionRuntime runtime;
  context.set_execution_runtime(&runtime);
  SelectSource source;
  source.table = "materialized";
  source.alias = "m";
  SelectStatement statement;
  statement.SetSources({source});
  statement.SetSelectList({NamedExpression(
      "n", std::make_shared<AggregateExpression>(
               AggregationType::kSum, ColumnValueExp(ColumnName("m", "v"))))});
  statement.SetWhereClause(BinaryExpressionExp(
      ColumnValueExp(ColumnName("m", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("o", "k"))));
  auto input = std::make_shared<relational_detail::Relation>();
  input->schema = Schema("materialized", {Column("k", ValueType::kVarChar),
                                          Column("v", ValueType::kInt64)});
  input->AddRow(Row({Value("alpha group"), Value(3)}));
  input->AddRow(Row({Value("beta group"), Value(7)}));
  input->AddRow(Row({Value("beta group"), Value(9)}));
  relational_detail::CteMap ctes{{"materialized", input}};
  relational_detail::Relation domain;
  domain.schema = Schema("o", {Column("k", ValueType::kVarChar)});
  auto probe = [&](const char* key, int expected) {
    Row row({Value(key)});
    const relational_detail::Scope scope{.row = &row, .schema = &domain.schema};
    auto result = relational_detail::ExecuteCorrelatedSingleSource(
        context, statement, scope, ctes);
    ASSERT_TRUE(result.has_value());
    const auto res_rows = result->InMemoryRows();
    ASSERT_EQ(res_rows.size(), 1U);
    EXPECT_EQ(res_rows[0], Row({Value(expected)}));
  };
  domain.AddRow(Row({Value("alpha group")}));
  runtime.correlated_outer_relation = &domain;
  runtime.correlated_outer_serial = 1;
  probe("alpha group", 3);
  // Same domain object and AST, but a new generation must rebuild the index.
  domain.rows[0] = Row({Value("beta group")});
  runtime.correlated_outer_serial = 2;
  probe("beta group", 16);
  runtime.correlated_outer_relation = nullptr;
  probe("alpha group", 3);
  context.set_execution_runtime(nullptr);
  EXPECT_EQ(tinylamb::Status::kSuccess, context.Abort());
}

TEST_F(RelationalRegressionTest,
       ParallelGroupedFinishMergesMinMaxAcrossWorkers) {
  constexpr size_t kRowCount = 262144;
  TransactionContext context = rs_->BeginContext();
  relational_detail::Relation input;
  input.schema = Schema("parallel_group", {Column("g", ValueType::kInt64),
                                           Column("v", ValueType::kInt64)});
  input.rows.reserve(kRowCount);
  for (size_t i = 0; i < kRowCount; ++i) {
    int64_t value = 1;
    if (i == 0) {
      value = -100;
    } else if (i + 1 == kRowCount) {
      value = 100;
    }
    input.AddRow(Row({Value(int64_t{1}), Value(value)}));
  }

  const auto make_aggregate = [](AggregationType type, bool distinct) {
    return std::make_shared<AggregateExpression>(type, ColumnValueExp("v"),
                                                 distinct);
  };
  SelectStatement statement(
      {NamedExpression("g", ColumnValueExp("g")),
       NamedExpression("min_v", make_aggregate(AggregationType::kMin, false)),
       NamedExpression("max_v", make_aggregate(AggregationType::kMax, false)),
       NamedExpression("distinct_v",
                       make_aggregate(AggregationType::kCount, true))},
      {}, nullptr);
  statement.SetGroupBy({ColumnValueExp("g")});

  StatusOr<relational_detail::Relation> finished =
      relational_detail::FinishQuery(context, statement, std::move(input),
                                     nullptr, {}, false);
  ASSERT_TRUE(finished.HasValue()) << finished.GetStatus();
  relational_detail::Relation output = finished.MoveValue();
  ASSERT_EQ(output.rows.size(), 1U);
  EXPECT_EQ(output.rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(output.rows[0][1], Value(int64_t{-100}));
  EXPECT_EQ(output.rows[0][2], Value(int64_t{100}));
  EXPECT_EQ(output.rows[0][3], Value(int64_t{3}));
  EXPECT_EQ(tinylamb::Status::kSuccess, context.Abort());
}

TEST_F(RelationalRegressionTest,
       ParallelGroupedFinishRejectsUnmergeableStatisticalStates) {
  constexpr size_t kRowCount = 32768;
  constexpr int64_t kNonNullPerGroup = 12288;
  for (const size_t workers : {size_t{1}, size_t{2}, size_t{8}}) {
    std::atomic<size_t> active{1};
    ScopedQueryParallelismBudget parallelism(&active, workers);
    for (const bool composite : {false, true}) {
      SCOPED_TRACE(::testing::Message()
                   << workers << " workers, composite=" << composite);
      auto context = rs_->BeginContext();
      relational_detail::Relation input;
      input.schema = Schema("stat_groups", {Column("g", ValueType::kInt64),
                                            Column("h", ValueType::kVarChar),
                                            Column("v", ValueType::kInt64)});
      for (size_t i = 0; i < kRowCount; ++i) {
        const int64_t value = static_cast<int64_t>((i / 2) % 4) * 10;
        input.AddRow(Row({Value(static_cast<int64_t>(i % 2)), Value("all"),
                          value == 0 ? Value() : Value(value)}));
      }
      const auto aggregate = [](AggregationType type) {
        return AggregateExpressionExp(type, ColumnValueExp("v"));
      };
      SelectStatement statement(
          {NamedExpression("g", ColumnValueExp("g")),
           NamedExpression("n", aggregate(AggregationType::kCount)),
           NamedExpression("mean", aggregate(AggregationType::kAvg)),
           NamedExpression("vp", aggregate(AggregationType::kVarPop)),
           NamedExpression("vs", aggregate(AggregationType::kVarSamp)),
           NamedExpression("sp", aggregate(AggregationType::kStddevPop)),
           NamedExpression("ss", aggregate(AggregationType::kStddevSamp))},
          {}, nullptr);
      statement.SetGroupBy(composite
                               ? std::vector<Expression>{ColumnValueExp("g"),
                                                         ColumnValueExp("h")}
                               : std::vector<Expression>{ColumnValueExp("g")});
      ASSIGN_OR_ASSERT_FAIL(
          relational_detail::Relation, output,
          relational_detail::FinishQuery(context, statement, std::move(input),
                                         nullptr, {}, false));
      ASSERT_EQ(output.rows.size(), 2U);
      const double variance = 200.0 / 3.0;
      const double sample =
          variance * kNonNullPerGroup / (kNonNullPerGroup - 1);
      for (const Row& row : output.rows) {
        EXPECT_EQ(row[1], Value(kNonNullPerGroup));
        EXPECT_DOUBLE_EQ(row[2].value.double_value, 20.0);
        EXPECT_NEAR(row[3].value.double_value, variance, 1e-10);
        EXPECT_NEAR(row[4].value.double_value, sample, 1e-10);
        EXPECT_NEAR(row[5].value.double_value, std::sqrt(variance), 1e-10);
        EXPECT_NEAR(row[6].value.double_value, std::sqrt(sample), 1e-10);
      }
      EXPECT_EQ(tinylamb::Status::kSuccess, context.Abort());
    }
  }
}

TEST_F(RelationalRegressionTest, CompactStatisticsKeepSequentialMoments) {
  const std::vector<AggregationType> kinds{
      AggregationType::kCount,     AggregationType::kAvg,
      AggregationType::kVarPop,    AggregationType::kVarSamp,
      AggregationType::kStddevPop, AggregationType::kStddevSamp};
  std::vector<std::shared_ptr<AggregateExpression>> owned;
  owned.reserve(kinds.size());
  std::vector<const AggregateExpression*> aggregates;
  aggregates.reserve(kinds.size());
  std::vector<NamedExpression> items{NamedExpression("g", ColumnValueExp("g"))};
  items.reserve(kinds.size() + 2);
  for (size_t i = 0; i < kinds.size(); ++i) {
    owned.push_back(std::make_shared<AggregateExpression>(
        kinds[i], ColumnValueExp(i == 0 ? "*" : "v")));
    aggregates.push_back(owned.back().get());
    items.emplace_back("a" + std::to_string(i), owned.back());
  }
  items.emplace_back(
      "twice", BinaryExpressionExp(owned.back(), BinaryOperation::kMultiply,
                                   ConstantValueExp(Value(2.0))));
  SelectStatement statement(std::move(items), {}, nullptr);
  statement.SetGroupBy({ColumnValueExp("g")});
  statement.SetHaving(BinaryExpressionExp(owned.front(),
                                          BinaryOperation::kGreaterThan,
                                          ConstantValueExp(Value(0))));
  relational_detail::Relation input;
  input.schema = Schema("input", {Column("g", ValueType::kVarChar),
                                  Column("v", ValueType::kDouble)});
  std::array<std::vector<relational_detail::AggregateAccumulator>, 4> ground;
  for (auto& group : ground) {
    group.reserve(aggregates.size());
    for (const auto* aggregate : aggregates) {
      group.emplace_back(aggregate);
    }
  }
  constexpr size_t kRows = 32768;
  const std::array<Value, 5> cancellation{Value(1e16), Value(1.0), Value(-1e16),
                                          Value(0.25), Value()};
  input.rows.reserve(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    const size_t group = i % ground.size();
    Value value;
    if (group == 0) {
      value = cancellation[(i / ground.size()) % cancellation.size()];
    } else if (group == 1) {
      value =
          i == 1 ? Value(std::numeric_limits<double>::infinity()) : Value(1.0);
    } else if (group == 2 && i == 2) {
      value = Value(2.0);
    }
    for (size_t a = 0; a < aggregates.size(); ++a) {
      ASSERT_SUCCESS(ground[group][a].Add(a == 0 ? Value(1) : value));
    }
    input.AddRow(
        Row({group == 3 ? Value() : Value(std::to_string(group)), value}));
  }
  std::array<std::vector<Value>, 4> expected;
  for (size_t g = 0; g < ground.size(); ++g) {
    for (auto& accumulator : ground[g]) {
      ASSIGN_OR_ASSERT_FAIL(Value, value, accumulator.TryFinish());
      expected[g].push_back(std::move(value));
    }
    ASSIGN_OR_ASSERT_FAIL(
        Value, twice,
        relational_detail::TryBinary(BinaryOperation::kMultiply,
                                     expected[g].back(), Value(2.0)));
    expected[g].push_back(std::move(twice));
  }
  for (const size_t workers : {size_t{1}, size_t{4}}) {
    std::atomic<size_t> active{1};
    ScopedQueryParallelismBudget budget(&active, workers);
    auto context = rs_->BeginContext();
    relational_detail::ExecutionRuntime runtime;
    context.set_execution_runtime(&runtime);
    ASSIGN_OR_ASSERT_FAIL(std::optional<relational_detail::Relation>, output,
                          relational_detail::TryCompactStatisticalAggregate(
                              context, statement, input, aggregates, {}));
    if (!output) {
      FAIL() << "expected compact moments";
    }
    ASSERT_EQ(output->rows.size(), ground.size());
    EXPECT_EQ(runtime.typed_parallel_aggregations, workers == 1 ? 0U : 1U);
    for (size_t g = 0; g < ground.size(); ++g) {
      const auto& row = output->rows[g];
      EXPECT_EQ(row[0], g == 3 ? Value() : Value(std::to_string(g)));
      ASSERT_EQ(row.Count(), expected[g].size() + 1);
      for (size_t a = 0; a < expected[g].size(); ++a) {
        EXPECT_TRUE(relational_detail::DistinctValueEqual{}(row[a + 1],
                                                            expected[g][a]));
      }
    }
    // A modifier must retain the ordinary aggregate's filtering semantics.
    owned.back()->SetWhereFilter(ConstantValueExp(Value(false)));
    ASSIGN_OR_ASSERT_FAIL(std::optional<relational_detail::Relation>, declined,
                          relational_detail::TryCompactStatisticalAggregate(
                              context, statement, input, aggregates, {}));
    EXPECT_FALSE(declined.has_value());
    owned.back()->SetWhereFilter(nullptr);
    context.set_execution_runtime(nullptr);
    EXPECT_EQ(tinylamb::Status::kSuccess, context.Abort());
  }
}

TEST_F(RelationalRegressionTest, ParallelProbePadsNullAndNaNLeftKeys) {
  constexpr size_t kRowCount = 65536;
  TransactionContext context = rs_->BeginContext();
  relational_detail::Relation left;
  left.schema = Schema("parallel_left", {Column("lk", ValueType::kDouble)});
  for (size_t i = 0; i < kRowCount; ++i) {
    Value key(1.0);
    if (i == 0) {
      key = Value(std::numeric_limits<double>::quiet_NaN());
    } else if (i == 1) {
      key = Value();
    }
    left.AddRow(Row({std::move(key)}));
  }
  relational_detail::Relation right;
  right.schema = Schema("parallel_right", {Column("rk", ValueType::kDouble)});
  right.AddRow(Row({Value(1.0)}));

  SelectSource source;
  source.join_type = JoinType::kLeft;
  source.join_condition = BinaryExpressionExp(
      ColumnValueExp("lk"), BinaryOperation::kEquals, ColumnValueExp("rk"));
  StatusOr<relational_detail::Relation> joined = relational_detail::Join(
      context, std::move(left), std::move(right), source, nullptr, {});
  ASSERT_TRUE(joined.HasValue()) << joined.GetStatus();
  ASSERT_EQ(joined.Value().rows.size(), kRowCount);
  size_t padded = 0;
  for (const Row& row : joined.Value().rows) {
    if (row[1].IsNull()) {
      ++padded;
    }
  }
  EXPECT_EQ(padded, 2U);
  EXPECT_EQ(tinylamb::Status::kSuccess, context.Abort());
}

TEST_F(RelationalRegressionTest,
       ParallelFilteredCountStarUsesSerialAccumulation) {
  constexpr size_t kRowCount = 262144;
  TransactionContext context = rs_->BeginContext();
  relational_detail::Relation input;
  input.schema =
      Schema("parallel_filtered_count", {Column("v", ValueType::kInt64)});
  input.rows.reserve(kRowCount);
  for (size_t i = 0; i < kRowCount; ++i) {
    input.AddRow(Row({Value(static_cast<int64_t>(i + 1))}));
  }
  auto count = std::make_shared<AggregateExpression>(AggregationType::kCount,
                                                     ColumnValueExp("*"));
  count->SetWhereFilter(
      BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{kRowCount / 2}))));
  SelectStatement statement({NamedExpression("count", count)}, {}, nullptr);

  StatusOr<relational_detail::Relation> finished =
      relational_detail::FinishQuery(context, statement, std::move(input),
                                     nullptr, {}, false);
  ASSERT_TRUE(finished.HasValue()) << finished.GetStatus();
  relational_detail::Relation output = finished.MoveValue();
  ASSERT_EQ(output.rows.size(), 1U);
  EXPECT_EQ(output.rows[0][0], Value(int64_t{kRowCount / 2}));
  EXPECT_EQ(tinylamb::Status::kSuccess, context.Abort());
}

TEST_F(RelationalRegressionTest,
       GroupingSetsPreserveDynamicSumTypesAndOverflow) {
  auto context = rs_->BeginContext();
  const auto k = ColumnValueExp("k");
  const auto h = ColumnValueExp("h");
  const auto nil = ConstantValueExp(Value());
  const auto argument = FunctionCallExp(
      "coalesce", {ColumnValueExp("v"), ConstantValueExp(Value(0))});
  const auto sum =
      std::make_shared<AggregateExpression>(AggregationType::kSum, argument);
  SelectStatement fine({NamedExpression("k", k), NamedExpression("h", h),
                        NamedExpression("s", sum)},
                       {}, nullptr);
  fine.SetGroupBy({k, h});
  SelectStatement coarse({NamedExpression("k", k), NamedExpression("h", nil),
                          NamedExpression("s", sum)},
                         {}, nullptr);
  coarse.SetGroupBy({k});
  SelectStatement total({NamedExpression("k", nil), NamedExpression("h", nil),
                         NamedExpression("s", sum)},
                        {}, nullptr);
  total.SetGroupAll(true);
  const std::vector<const SelectStatement*> sets{&fine, &coarse, &total};
  relational_detail::Relation input;
  input.schema = Schema(
      "", {Column("k", ValueType::kInt64), Column("h", ValueType::kInt64),
           Column("v", ValueType::kDouble)});
  input.AddRow(Row({Value(1), Value(1), Value(1.25)}));
  input.AddRow(Row({Value(1), Value(2), Value()}));
  input.AddRow(Row({Value(2), Value(1), Value()}));
  input.AddRow(Row({Value(2), Value(2), Value()}));
  auto computed =
      relational_detail::TryCompactGroupingSets(context, sets, input);
  ASSERT_TRUE(computed.HasValue()) << computed.GetStatus();
  auto output = computed.MoveValue();
  if (!output) {
    FAIL() << "grouping sets did not use the compact path";
  }
  ASSERT_EQ(output->size(), 3U);
  ASSERT_EQ((*output)[0].rows.size(), 4U);
  ASSERT_EQ((*output)[1].rows.size(), 2U);
  ASSERT_EQ((*output)[2].rows.size(), 1U);
  EXPECT_EQ((*output)[0].rows[0][2], Value(1.25));
  EXPECT_EQ((*output)[0].rows[1][2].type, ValueType::kInt64);
  EXPECT_EQ((*output)[1].rows[1][2].type, ValueType::kInt64);
  EXPECT_EQ((*output)[2].rows[0][2].type, ValueType::kDouble);
  EXPECT_EQ((*output)[2].rows[0][2], Value(1.25));
  // A dynamic row whose type differs from the declared schema keeps the
  // ordinary accumulator; both types remain observable after COALESCE.
  input.AddRow(Row({Value(1), Value(3), Value(2)}));
  auto mixed = relational_detail::TryCompactGroupingSets(context, sets, input);
  ASSERT_TRUE(mixed.HasValue()) << mixed.GetStatus();
  auto mixed_output = mixed.MoveValue();
  if (!mixed_output) {
    FAIL() << "missing mixed-type output";
  }
  EXPECT_EQ((*mixed_output)[2].rows[0][2], Value(3.25));
  input.rows.pop_back();
  relational_detail::Relation repeated;
  repeated.schema = input.schema;
  for (size_t i = 0; i < 8192; ++i) {
    repeated.rows.insert(repeated.rows.end(), input.rows.begin(),
                         input.rows.end());
  }
  repeated.rows.emplace_back(Row({Value(), Value(1), Value(-0.0)}));
  // Fine and coarse groups must each keep their input's floating-point order.
  repeated.rows.emplace_back(Row({Value(3), Value(1), Value(1e16)}));
  repeated.rows.emplace_back(Row({Value(3), Value(2), Value(1.0)}));
  repeated.rows.emplace_back(Row({Value(3), Value(1), Value(-1e16)}));
  relational_detail::ExecutionRuntime runtime;
  context.set_execution_runtime(&runtime);
  std::vector<std::vector<Row>> reference;
  for (const size_t workers : {size_t{1}, size_t{2}}) {
    std::atomic<size_t> active{0};
    ScopedQueryParallelismBudget budget(&active, workers);
    auto grouped =
        relational_detail::TryCompactGroupingSets(context, sets, repeated);
    ASSERT_TRUE(grouped.HasValue()) << grouped.GetStatus();
    auto relations = grouped.MoveValue();
    if (!relations) {
      FAIL() << "parallel grouping sets declined";
    }
    if (workers == 1) {
      for (const auto& relation : *relations) {
        reference.push_back(relation.rows);
      }
    } else {
      ASSERT_EQ(relations->size(), reference.size());
      for (size_t s = 0; s < reference.size(); ++s) {
        EXPECT_EQ((*relations)[s].rows, reference[s]);
        for (size_t r = 0; r < reference[s].size(); ++r) {
          EXPECT_EQ((*relations)[s].rows[r][2].type, reference[s][r][2].type);
        }
      }
      EXPECT_EQ(runtime.typed_parallel_aggregations, 1U);
    }
  }
  const auto nullable_sum = std::make_shared<AggregateExpression>(
      AggregationType::kSum, ColumnValueExp("v"));
  for (auto* statement : {&fine, &coarse, &total}) {
    auto projection = statement->SelectList();
    projection.back().expression = nullable_sum;
    statement->SetSelectList(std::move(projection));
  }
  reference.clear();
  for (const size_t workers : {size_t{1}, size_t{2}}) {
    std::atomic<size_t> active{0};
    ScopedQueryParallelismBudget budget(&active, workers);
    auto grouped =
        relational_detail::TryCompactGroupingSets(context, sets, repeated);
    ASSERT_TRUE(grouped.HasValue()) << grouped.GetStatus();
    auto relations = grouped.MoveValue();
    if (!relations) {
      FAIL() << "parallel nullable grouping sets declined";
    }
    ASSERT_TRUE((*relations)[1].rows[1][2].IsNull());
    if (workers == 1) {
      for (const auto& relation : *relations) {
        reference.push_back(relation.rows);
      }
    } else {
      ASSERT_EQ(relations->size(), reference.size());
      for (size_t set = 0; set < reference.size(); ++set) {
        EXPECT_EQ((*relations)[set].rows, reference[set]);
      }
    }
  }
  const auto overflow_sum = std::make_shared<AggregateExpression>(
      AggregationType::kSum,
      FunctionCallExp(
          "coalesce",
          {ColumnValueExp("v"),
           ConstantValueExp(Value(std::numeric_limits<int64_t>::max()))}));
  for (auto* statement : {&fine, &coarse, &total}) {
    auto projection = statement->SelectList();
    projection.back().expression = overflow_sum;
    statement->SetSelectList(std::move(projection));
  }
  const auto overflow =
      relational_detail::TryCompactGroupingSets(context, sets, input);
  EXPECT_EQ(overflow.GetStatus(), Status::kIsInfinity);
  for (const size_t workers : {size_t{1}, size_t{2}}) {
    std::atomic<size_t> active{0};
    ScopedQueryParallelismBudget budget(&active, workers);
    const auto parallel_overflow =
        relational_detail::TryCompactGroupingSets(context, sets, repeated);
    EXPECT_EQ(parallel_overflow.GetStatus(), Status::kIsInfinity);
  }
  EXPECT_EQ(tinylamb::Status::kSuccess, context.Abort());
}

TEST_F(RelationalRegressionTest, CompactGroupingFoldsExpandedConstantOutputs) {
  auto context = rs_->BeginContext();
  relational_detail::Relation input;
  input.schema = Schema(
      "", {Column("k", ValueType::kInt64), Column("v", ValueType::kDouble)});
  input.rows = {Row({Value(1), Value(2.5)}), Row({Value(1), Value()}),
                Row({Value(2), Value(3.0)})};
  const auto key = ColumnValueExp("k");
  const auto one = ConstantValueExp(Value(1));
  const auto zero = ConstantValueExp(Value(0));
  const auto sum = std::make_shared<AggregateExpression>(AggregationType::kSum,
                                                         ColumnValueExp("v"));
  const auto projected_key = CaseExpressionExp(
      {{BinaryExpressionExp(zero, BinaryOperation::kEquals, zero), key}},
      BinaryExpressionExp(one, BinaryOperation::kDivide, zero));
  SelectStatement statement(
      {NamedExpression("k", projected_key), NamedExpression("s", sum),
       NamedExpression("level",
                       BinaryExpressionExp(one, BinaryOperation::kAdd, zero))},
      {}, nullptr);
  statement.SetGroupBy({key});
  auto computed = relational_detail::TryCompactRelationAggregate(
      context, statement, input, {sum.get()});
  ASSERT_TRUE(computed.HasValue()) << computed.GetStatus();
  auto output = computed.MoveValue();
  if (!output) {
    FAIL() << "expanded constants did not use compact grouping";
  }
  EXPECT_EQ(output->rows,
            std::vector<Row>({Row({Value(1), Value(2.5), Value(1)}),
                              Row({Value(2), Value(3.0), Value(1)})}));
  auto projection = statement.SelectList();
  projection[0].expression = CaseExpressionExp(
      {{BinaryExpressionExp(key, BinaryOperation::kGreaterThan, zero), key}},
      ConstantValueExp(Value()));
  statement.SetSelectList(std::move(projection));
  auto conditional = relational_detail::TryCompactRelationAggregate(
      context, statement, input, {sum.get()});
  ASSERT_TRUE(conditional.HasValue()) << conditional.GetStatus();
  EXPECT_FALSE(conditional.Value().has_value());
}

std::vector<SelectStatement> MakeGroupingSetStatements(
    std::initializer_list<std::initializer_list<const char*>> key_sets,
    std::initializer_list<std::pair<const char*, Expression>> agg_selects) {
  std::vector<SelectStatement> statements;
  statements.reserve(key_sets.size());
  for (const auto keys : key_sets) {
    std::vector<Expression> group;
    std::vector<NamedExpression> projection;
    group.reserve(keys.size());
    projection.reserve(keys.size() + agg_selects.size());
    for (const char* name : keys) {
      group.push_back(ColumnValueExp(name));
      projection.emplace_back(name, group.back());
    }
    for (const auto& [alias, expr] : agg_selects) {
      projection.emplace_back(alias, expr);
    }
    statements.emplace_back(std::move(projection), std::vector<std::string>{},
                            nullptr);
    statements.back().SetGroupBy(std::move(group));
    statements.back().SetGroupAll(std::empty(keys));
  }
  return statements;
}

TEST_F(RelationalRegressionTest, GroupingSetParentMapsKeepOrderAndSubsets) {
  auto context = rs_->BeginContext();
  relational_detail::Relation input;
  input.schema = Schema(
      "", {Column("a", ValueType::kVarChar), Column("b", ValueType::kInt64),
           Column("c", ValueType::kInt64), Column("v", ValueType::kDouble)});
  const std::vector<double> values{1.0e16, 1.0, -1.0e16, -0.0};
  for (int64_t i = 0; i < 65536; ++i) {
    input.AddRow(Row({i % 11 == 0 ? Value() : Value(std::to_string(i % 3)),
                      Value(i % 17), Value(i % 509),
                      Value(values[static_cast<size_t>(i % 4)])}));
  }
  const auto sum = std::make_shared<AggregateExpression>(AggregationType::kSum,
                                                         ColumnValueExp("v"));
  std::vector<SelectStatement> statements = MakeGroupingSetStatements(
      {{"a", "b", "c"}, {"a", "b"}, {"a"}, {"b"}, {}}, {{"s", sum}});
  std::vector<const SelectStatement*> sets;
  sets.reserve(statements.size());
  for (const auto& statement : statements) {
    sets.push_back(&statement);
  }
  // The finest set spans multiple output morsels; compare exact row order
  // and cancellation-sensitive sums against the serial route.
  std::vector<std::vector<Row>> reference;
  for (const size_t workers : {size_t{1}, size_t{2}, size_t{4}}) {
    std::atomic<size_t> active{0};
    ScopedQueryParallelismBudget budget(&active, workers);
    auto grouped =
        relational_detail::TryCompactGroupingSets(context, sets, input);
    ASSERT_TRUE(grouped.HasValue()) << grouped.GetStatus();
    auto optional = grouped.MoveValue();
    if (!optional) {
      FAIL() << "grouping sets declined";
    }
    const auto& relations = *optional;
    for (size_t s = 0; s < relations.size(); ++s) {
      if (workers == 1) {
        reference.push_back(relations[s].rows);
      } else {
        EXPECT_EQ(relations[s].rows, reference[s]);
      }
    }
  }
}

TEST_F(RelationalRegressionTest, GroupingSetUniqueFinestKeysKeepSumsAndOrder) {
  auto context = rs_->BeginContext();
  relational_detail::Relation input;
  input.schema = Schema(
      "", {Column("a", ValueType::kVarChar), Column("b", ValueType::kInt64),
           Column("v", ValueType::kDouble)});
  for (int64_t i = 0; i < 8192; ++i) {
    const double value = i % 3 == 0 ? 1.0e16 : i % 3 == 1 ? 1.0 : -1.0e16;
    input.AddRow(Row({i % 7 == 0 ? Value() : Value("a"), Value(i),
                      i % 11 == 0 ? Value() : Value(value)}));
  }
  const auto sum = std::make_shared<AggregateExpression>(AggregationType::kSum,
                                                         ColumnValueExp("v"));
  auto statements =
      MakeGroupingSetStatements({{"a", "b"}, {"a"}, {}}, {{"s", sum}});
  std::vector<const SelectStatement*> sets;
  sets.reserve(statements.size());
  for (const auto& statement : statements) {
    sets.push_back(&statement);
  }
  std::atomic<size_t> active{0};
  ScopedQueryParallelismBudget budget(&active, 4);
  auto reference =
      relational_detail::TryCompactGroupingSets(context, sets, input);
  auto unique =
      relational_detail::TryCompactGroupingSets(context, sets, input,
                                                /*finest_keys_unique=*/true);
  ASSERT_TRUE(reference.HasValue()) << reference.GetStatus();
  ASSERT_TRUE(unique.HasValue()) << unique.GetStatus();
  const auto& reference_rows = reference.Value();
  const auto& unique_rows = unique.Value();
  if (!reference_rows.has_value() || !unique_rows.has_value()) {
    ADD_FAILURE() << "expected grouping set results";
    return;
  }
  ASSERT_EQ(unique_rows->size(), reference_rows->size());
  for (size_t s = 0; s < unique_rows->size(); ++s) {
    EXPECT_EQ(unique_rows->at(s).rows, reference_rows->at(s).rows);
  }
}

TEST_F(RelationalRegressionTest, RankedRollupFitsPackedGroupingBudget) {
  struct RestoreBudget {
    RestoreBudget() = default;
    RestoreBudget(const RestoreBudget&) = delete;
    RestoreBudget& operator=(const RestoreBudget&) = delete;
    RestoreBudget(RestoreBudget&&) = delete;
    RestoreBudget& operator=(RestoreBudget&&) = delete;
    ~RestoreBudget() { QueryMemoryBudget::Global().ResetForTest(limit); }
    const size_t limit = QueryMemoryBudget::Global().Limit();
  } restore;
  QueryMemoryBudget::Global().ResetForTest(size_t{5} << 20);

  relational_detail::ExecutionRuntime runtime;
  runtime.grouping_rank_limit = {
      .partition_name = "a", .order_name = "s", .limit = 2};
  auto context = rs_->BeginReadOnlyContext();
  context.set_execution_runtime(&runtime);
  relational_detail::Relation input;
  input.schema = Schema(
      "", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
           Column("v", ValueType::kDouble)});
  constexpr int64_t kRows = 8192;
  std::vector<Row> rows;
  rows.reserve(static_cast<size_t>(kRows));
  for (int64_t i = 0; i < kRows; ++i) {
    const int64_t sum_value = i / 4;
    rows.emplace_back(
        Row({Value(i % 2), Value(i), Value(static_cast<double>(sum_value))}));
  }
  ASSIGN_OR_ASSERT_FAIL(
      std::shared_ptr<relational_detail::ColumnarTable>, columnar,
      relational_detail::BuildColumnarTableFromRows(input.schema, rows));
  input.SetColumnarTable(std::move(columnar), false);
  auto statements = MakeGroupingSetStatements(
      {{"a", "b"}, {"a"}, {}},
      {{"s",
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"))}});
  auto& total = statements.back();
  auto projection = total.SelectList();
  projection.emplace_back("a", ConstantValueExp(Value()));
  total.SetSelectList(std::move(projection));
  const std::vector<const SelectStatement*> sets{
      statements.data(), &statements[1], &statements[2]};

  std::atomic<size_t> active{0};
  ScopedQueryParallelismBudget budget(&active, 4);
  // Isolate the accounting to the packed grouping: building the columnar
  // input above is not part of the path whose budget compliance we pin.
  QueryMemoryBudget::Global().ResetForTest(size_t{5} << 20);
  ASSIGN_OR_ASSERT_FAIL(
      std::optional<std::vector<relational_detail::Relation>>, grouped,
      relational_detail::TryCompactGroupingSets(context, sets, input,
                                                /*finest_keys_unique=*/true));
  if (!grouped) {
    FAIL() << "ranked rollup declined the packed grouping budget";
  }
  ASSERT_EQ(grouped->size(), 3U);
  // Checking only the grouped values would pass even if the packed path
  // ignored the limit and kept the whole input resident. Pin the OOC
  // invariant directly: the grouping's charges must fit its own budget.
  EXPECT_LE(QueryMemoryBudget::Global().Used(), size_t{5} << 20);
  std::vector<Row> finest;
  for (int64_t i = kRows - 4; i < kRows; ++i) {
    finest.emplace_back(Row({Value(i % 2), Value(i), Value(2047.0)}));
  }
  constexpr double kPartitionTotal = 4192256.0;
  EXPECT_EQ(grouped->at(0).rows, finest);
  EXPECT_EQ(grouped->at(1).rows,
            (std::vector<Row>{Row({Value(0), Value(kPartitionTotal)}),
                              Row({Value(1), Value(kPartitionTotal)})}));
  EXPECT_EQ(grouped->at(2).rows,
            (std::vector<Row>{Row({Value(2 * kPartitionTotal), Value()})}));
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(RelationalRegressionTest, GroupingSetBorrowedKeysBecomeOwnedOutputs) {
  auto context = rs_->BeginContext();
  const auto sum = std::make_shared<AggregateExpression>(AggregationType::kSum,
                                                         ColumnValueExp("v"));
  std::vector<SelectStatement> statements =
      MakeGroupingSetStatements({{"a", "b"}, {"a"}, {}}, {{"s", sum}});
  std::vector<const SelectStatement*> sets;
  sets.reserve(statements.size());
  for (const auto& statement : statements) {
    sets.push_back(&statement);
  }
  const std::string label =
      "a shared long grouping key that outlives its input";
  const std::vector<Row> pattern{
      Row({Value(std::string(label)), Value("x"), Value(1)}),
      Row({Value(std::string(label)), Value("x"), Value(2)}),
      Row({Value(), Value("x"), Value(3)}),
      Row({Value("other"), Value(), Value(4)})};
  for (const size_t workers : {size_t{1}, size_t{2}}) {
    std::atomic<size_t> active{0};
    ScopedQueryParallelismBudget budget(&active, workers);
    relational_detail::Relation input;
    input.schema = Schema(
        "", {Column("a", ValueType::kVarChar), Column("b", ValueType::kVarChar),
             Column("v", ValueType::kInt64)});
    input.rows.reserve(40960);
    for (size_t i = 0; i < 40960; ++i) {
      input.rows.push_back(pattern[i % pattern.size()]);
    }
    auto result =
        relational_detail::TryCompactGroupingSets(context, sets, input);
    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto output = result.MoveValue();
    if (!output) {
      FAIL() << "grouping sets declined";
    }
    input.ResetContents();
    EXPECT_EQ((*output)[0].rows,
              std::vector<Row>(
                  {Row({Value(std::string(label)), Value("x"), Value(30720)}),
                   Row({Value(), Value("x"), Value(30720)}),
                   Row({Value("other"), Value(), Value(40960)})}));
    EXPECT_EQ((*output)[1].rows,
              std::vector<Row>({Row({Value(std::string(label)), Value(30720)}),
                                Row({Value(), Value(30720)}),
                                Row({Value("other"), Value(40960)})}));
    EXPECT_EQ((*output)[2].rows, std::vector<Row>({Row({Value(102400)})}));
  }
}

TEST_F(RelationalRegressionTest, GroupingSetExactPartialsKeepNumericBounds) {
  auto context = rs_->BeginContext();
  const auto sum = std::make_shared<AggregateExpression>(AggregationType::kSum,
                                                         ColumnValueExp("v"));
  const auto avg = std::make_shared<AggregateExpression>(AggregationType::kAvg,
                                                         ColumnValueExp("v"));
  const auto count = std::make_shared<AggregateExpression>(
      AggregationType::kCount, ColumnValueExp("v"));
  std::vector<SelectStatement> statements = MakeGroupingSetStatements(
      {{"a", "b"}, {"a"}, {}}, {{"s", sum}, {"a", avg}, {"n", count}});
  std::vector<const SelectStatement*> sets;
  sets.reserve(statements.size());
  for (const auto& statement : statements) {
    sets.push_back(&statement);
  }
  for (const bool large : {false, true}) {
    relational_detail::Relation input;
    input.schema = Schema(
        "", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
             Column("v", ValueType::kInt64)});
    const std::array<int64_t, 4> pattern{large ? 10000000000000000LL : 9, 1,
                                         large ? -10000000000000000LL : -9, 1};
    for (size_t r = 0; r < 32768; ++r) {
      input.rows.emplace_back(std::vector<Value>{
          Value(static_cast<int64_t>((r / 8) % 5)),
          Value(static_cast<int64_t>(r % 2)),
          r % 8 >= 4 ? Value() : Value(pattern[r % pattern.size()])});
    }
    std::vector<std::vector<Row>> reference;
    for (const size_t workers : {size_t{1}, size_t{2}}) {
      std::atomic<size_t> active{0};
      ScopedQueryParallelismBudget budget(&active, workers);
      auto grouped =
          relational_detail::TryCompactGroupingSets(context, sets, input);
      ASSERT_TRUE(grouped.HasValue()) << grouped.GetStatus();
      auto output = grouped.MoveValue();
      if (!output) {
        FAIL() << "grouping sets declined";
      }
      for (size_t s = 0; s < output->size(); ++s) {
        if (workers == 1) {
          reference.push_back((*output)[s].rows);
        } else {
          EXPECT_EQ((*output)[s].rows, reference[s]);
        }
      }
    }
    // A later negative value must not conceal a checked prefix overflow.
    input.rows[0].values_[2] = Value(INT64_MAX);
    input.rows[1].values_[2] = Value(1);
    input.rows[1].values_[1] = input.rows[0].values_[1];
    for (const size_t workers : {size_t{1}, size_t{2}}) {
      std::atomic<size_t> active{0};
      ScopedQueryParallelismBudget budget(&active, workers);
      const auto grouped =
          relational_detail::TryCompactGroupingSets(context, sets, input);
      EXPECT_FALSE(grouped.HasValue());
      EXPECT_EQ(grouped.GetStatus(), Status::kIsInfinity);
    }
  }
}

TEST_F(RelationalRegressionTest,
       SlimDoubleDistinctKeepsCanonicalPeersAcrossWorkers) {
  const Schema schema("FloatDistinct", {Column("k", ValueType::kInt64),
                                        Column("v", ValueType::kDouble)});
  {
    auto setup = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, rs_->CreateTable(setup, schema));
    for (int64_t i = 0; i < 49152; ++i) {
      const int64_t slot = i % 24;
      Value value;
      if (slot < 16) {
        value = Value(static_cast<double>(slot));
      } else if (slot < 18) {
        value = Value(slot == 16 ? std::numeric_limits<double>::quiet_NaN()
                                 : -std::numeric_limits<double>::quiet_NaN());
      } else if (slot == 18) {
        value = Value(-0.0);
      } else if (slot == 19) {
        value = Value(std::numeric_limits<double>::infinity());
      } else if (slot == 20) {
        value = Value(-std::numeric_limits<double>::infinity());
      }
      ASSERT_TRUE(
          table.Insert(setup.txn_, Row({Value(i % 3), value})).HasValue());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }
  auto context = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                        context.GetTable("FloatDistinct"));
  auto distinct = std::make_shared<AggregateExpression>(
      AggregationType::kCount, ColumnValueExp("v"), true);
  auto count = std::make_shared<AggregateExpression>(AggregationType::kCount,
                                                     ColumnValueExp("v"));
  const std::vector<const AggregateExpression*> aggregates{distinct.get(),
                                                           count.get()};
  SelectStatement statement(
      {NamedExpression("n", distinct), NamedExpression("c", count)}, {},
      nullptr);
  SelectSource source;
  source.table = "FloatDistinct";
  statement.SetSources({source});
  std::atomic<size_t> active{1};
  for (size_t workers : {size_t{1}, size_t{2}}) {
    ScopedQueryParallelismBudget budget(&active, workers);
    auto plan = relational_detail::PlanTypedAggregation(statement, nullptr,
                                                        schema, aggregates, {});
    ASSERT_TRUE(plan.eligible);
    ASSERT_TRUE(plan.slim);
    ASSERT_EQ(plan.slim_kinds[0],
              relational_detail::SlimAggKind::kCountDistinctDouble);
    ASSIGN_OR_ASSERT_FAIL(
        relational_detail::Relation, result,
        relational_detail::RunTypedParallelStreamAggregate(
            context, statement, nullptr, *table, "FloatDistinct", false, {0, 1},
            schema, schema, {}, aggregates, {}, std::move(plan)));
    EXPECT_EQ(result.rows, std::vector<Row>({Row({Value(19), Value(43008)})}));
  }
  for (const int64_t boundary : {(int64_t{1} << 53), (int64_t{1} << 53) + 1}) {
    const auto compare = relational_detail::TryCompileTypedFilterCompare(
        BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(boundary))),
        schema, true);
    EXPECT_EQ(compare.has_value(), boundary == (int64_t{1} << 53));
  }
  EXPECT_FALSE(relational_detail::TryCompileTypedFilterCompare(
                   BinaryExpressionExp(
                       ColumnValueExp("k"), BinaryOperation::kGreaterThan,
                       ConstantValueExp(Value(-1).WithUnsigned())),
                   schema, true)
                   .has_value());
  const auto disjunction = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(0))),
      BinaryOperation::kOr,
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("v"),
                              BinaryOperation::kGreaterThanEquals,
                              ConstantValueExp(Value(10))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(ColumnValueExp("v"),
                              BinaryOperation::kLessThanEquals,
                              ConstantValueExp(Value(12)))));
  for (const bool residual : {false, true}) {
    ScopedQueryParallelismBudget budget(&active, 2);
    std::vector<Expression> predicates{disjunction};
    if (residual) {
      predicates.push_back(
          UnaryExpressionExp(ColumnValueExp("v"), UnaryOperation::kIsNotNull));
    }
    statement.SetWhereClause(CombineConjuncts(predicates));
    auto filtered_plan = relational_detail::PlanTypedAggregation(
        statement, nullptr, schema, aggregates, predicates);
    ASSERT_TRUE(filtered_plan.eligible);
    ASSERT_EQ(filtered_plan.filter_disjunctions.size(), 1U);
    EXPECT_EQ(filtered_plan.filter_programs.empty(), !residual);
    ASSIGN_OR_ASSERT_FAIL(
        relational_detail::Relation, filtered,
        relational_detail::RunTypedParallelStreamAggregate(
            context, statement, nullptr, *table, "FloatDistinct", false, {0, 1},
            schema, schema, {}, aggregates, {}, std::move(filtered_plan)));
    EXPECT_EQ(filtered.rows, std::vector<Row>({Row({Value(8), Value(18432)})}));
  }
  statement.SetWhereClause(nullptr);
  statement.SetGroupBy({ColumnValueExp("k")});
  statement.SetSelectList({NamedExpression("k", ColumnValueExp("k")),
                           NamedExpression("n", distinct),
                           NamedExpression("c", count)});
  ScopedQueryParallelismBudget budget(&active, 2);
  auto plan = relational_detail::PlanTypedAggregation(statement, nullptr,
                                                      schema, aggregates, {});
  ASSERT_TRUE(plan.slim);
  ASSIGN_OR_ASSERT_FAIL(
      relational_detail::Relation, grouped,
      relational_detail::RunTypedParallelStreamAggregate(
          context, statement, nullptr, *table, "FloatDistinct", false, {0, 1},
          schema, schema, {}, aggregates, {}, std::move(plan)));
  ASSERT_EQ(grouped.TotalRows(), 3U);
  for (const Row& row : grouped.rows) {
    EXPECT_EQ(row[1], Value(row[0] == Value(0) ? 6 : 7));
    EXPECT_EQ(row[2], Value(14336));
  }
  EXPECT_EQ(context.PreCommit(), Status::kSuccess);
}

TEST_F(RelationalRegressionTest, NullLeadingProjectionRetainsUniformTypes) {
  auto context = rs_->BeginContext();
  for (const size_t width : {size_t{1}, size_t{3}}) {
    for (const bool computed : {false, true}) {
      for (const int domain : {0, 1, 2, 3}) {
        relational_detail::Relation input;
        input.schema = Schema("", {Column("v", ValueType::kDouble),
                                   Column("unused", ValueType::kInt64)});
        input.rows.emplace_back(Row({Value(), Value(0)}));
        if (domain == 0) {
          input.rows.emplace_back(Row({Value(2.5), Value(1)}));
          input.rows.emplace_back(Row({Value(3.5), Value(2)}));
        } else if (domain == 1) {
          input.rows.emplace_back(Row({Value(-1).WithUnsigned(), Value(1)}));
        } else if (domain == 2) {
          input.rows.emplace_back(Row({Value(2), Value(1)}));
          input.rows.emplace_back(Row({Value(2.5), Value(2)}));
        }
        const auto original = input.rows;
        std::vector<NamedExpression> items;
        items.reserve(width);
        for (size_t i = 0; i < width; ++i) {
          Expression value = ColumnValueExp("v");
          if (computed) {
            value =
                FunctionCallExp("coalesce", {value, ConstantValueExp(Value())});
          }
          items.emplace_back("v" + std::to_string(i), value);
        }
        SelectStatement statement(std::move(items), {}, nullptr);
        auto result = relational_detail::FinishQuery(
            context, statement, std::move(input), nullptr, {}, false);
        ASSERT_TRUE(result.HasValue()) << result.GetStatus();
        const auto& output = result.Value();
        ASSERT_EQ(output.rows.size(), original.size());
        for (size_t i = 0; i < width; ++i) {
          EXPECT_EQ(output.schema.GetColumn(i).Type(),
                    domain == 0 || (domain == 3 && !computed)
                        ? ValueType::kDouble
                    : domain == 1 ? ValueType::kInt64
                                  : ValueType::kNull);
          EXPECT_EQ(output.schema.GetColumn(i).IsUnsigned(), domain == 1);
          for (size_t r = 0; r < original.size(); ++r) {
            EXPECT_EQ(output.rows[r][i], original[r][0]);
            EXPECT_EQ(output.rows[r][i].IsUnsigned(),
                      original[r][0].IsUnsigned());
          }
        }
      }
    }
  }
}

TEST_F(RelationalRegressionTest, CompactMaterializedGroupsPreserveBoundaries) {
  auto context = rs_->BeginContext();
  auto key = ColumnValueExp("k");
  auto value = ColumnValueExp("v");
  auto sum =
      std::make_shared<AggregateExpression>(AggregationType::kSum, value);
  auto count =
      std::make_shared<AggregateExpression>(AggregationType::kCount, value);
  auto avg =
      std::make_shared<AggregateExpression>(AggregationType::kAvg, value);
  SelectStatement statement(
      {NamedExpression("k", key), NamedExpression("s", sum),
       NamedExpression("n", count), NamedExpression("a", avg)},
      {}, nullptr);
  statement.SetGroupBy({key});
  relational_detail::Relation input;
  input.schema = Schema(
      "", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  input.AddRow(Row({Value(1), Value(2)}));
  input.AddRow(Row({Value(1), Value()}));
  input.AddRow(Row({Value(1), Value(4)}));
  input.AddRow(Row({Value(), Value()}));
  const std::vector<const AggregateExpression*> aggregates{
      sum.get(), count.get(), avg.get()};
  auto compact = relational_detail::TryCompactRelationAggregate(
      context, statement, input, aggregates);
  ASSERT_TRUE(compact.HasValue()) << compact.GetStatus();
  auto grouped0 = compact.MoveValue();
  if (!grouped0) {
    FAIL() << "compact aggregation declined";
  }
  EXPECT_EQ(grouped0->rows,
            std::vector<Row>({Row({Value(1), Value(6), Value(2), Value(3.0)}),
                              Row({Value(), Value(), Value(0), Value()})}));
  input.ResetContents();
  compact = relational_detail::TryCompactRelationAggregate(context, statement,
                                                           input, aggregates);
  ASSERT_TRUE(compact.HasValue());
  auto grouped1 = compact.MoveValue();
  if (!grouped1) {
    FAIL() << "compact aggregation declined";
  }
  EXPECT_TRUE(grouped1->rows.empty());
  statement.SetGroupBy({});
  statement.SetSelectList({NamedExpression("s", sum),
                           NamedExpression("n", count),
                           NamedExpression("a", avg)});
  compact = relational_detail::TryCompactRelationAggregate(context, statement,
                                                           input, aggregates);
  ASSERT_TRUE(compact.HasValue());
  auto grouped2 = compact.MoveValue();
  if (!grouped2) {
    FAIL() << "compact aggregation declined";
  }
  EXPECT_EQ(grouped2->rows,
            std::vector<Row>({Row({Value(), Value(0), Value()})}));
  input.AddRow(Row({Value(1), Value()}));
  input.AddRow(Row({Value(1), Value(2)}));
  input.AddRow(Row({Value(1), Value(4)}));
  compact = relational_detail::TryCompactRelationAggregate(context, statement,
                                                           input, aggregates);
  ASSERT_TRUE(compact.HasValue());
  auto scalar = compact.MoveValue();
  if (!scalar) {
    FAIL() << "compact scalar aggregation declined";
  }
  EXPECT_EQ(scalar->rows,
            std::vector<Row>({Row({Value(6), Value(2), Value(3.0)})}));
  input.ResetContents();
  input.AddRow(Row({Value(1), Value(std::numeric_limits<int64_t>::max())}));
  input.AddRow(Row({Value(1), Value(1)}));
  compact = relational_detail::TryCompactRelationAggregate(context, statement,
                                                           input, aggregates);
  EXPECT_FALSE(compact.HasValue());
  EXPECT_EQ(compact.GetStatus().GetCode(), StatusCode::kIsInfinity);
  // Rejecting this shape for memory pressure lets the existing spilling
  // implementation take over before any partial group has been emitted.
  const size_t limit = QueryMemoryBudget::Global().Limit();
  QueryMemoryBudget::Global().ResetForTest(1);
  compact = relational_detail::TryCompactRelationAggregate(context, statement,
                                                           input, aggregates);
  QueryMemoryBudget::Global().ResetForTest(limit);
  ASSERT_TRUE(compact.HasValue());
  EXPECT_FALSE(compact.Value().has_value());
  EXPECT_EQ(tinylamb::Status::kSuccess, context.Abort());
}

TEST_F(RelationalRegressionTest, CompactBorrowedKeysPreserveCanonicalPeers) {
  auto context = rs_->BeginContext();
  auto text = ColumnValueExp("s"), number = ColumnValueExp("d");
  auto count = std::make_shared<AggregateExpression>(
      AggregationType::kCount, ConstantValueExp(Value(1)));
  SelectStatement statement(
      {NamedExpression("s", text), NamedExpression("d", number),
       NamedExpression("n", count)},
      {}, nullptr);
  statement.SetGroupBy({text, number});
  relational_detail::Relation input;
  input.schema = Schema(
      "", {Column("s", ValueType::kVarChar), Column("d", ValueType::kDouble)});
  const double nan = std::numeric_limits<double>::quiet_NaN();
  input.AddRow(Row({Value("long text repeated across rows"), Value(nan)}));
  input.AddRow(Row({Value("long text repeated across rows"), Value(-nan)}));
  input.AddRow(Row({Value("zero"), Value(-0.0)}));
  input.AddRow(Row({Value("zero"), Value(0.0)}));
  input.AddRow(Row({Value("UPPER").WithCollation(2), Value(1.0)}));
  input.AddRow(Row({Value("upper").WithCollation(2), Value(1.0)}));
  input.AddRow(Row({Value(), Value()}));
  input.AddRow(Row({Value(), Value()}));
  // Repeated join images share text storage, while the first two peers own
  // independent buffers. Both forms must coalesce, including NaNs, signed
  // zero, collated text and NULLs.
  for (size_t i = 8; i < 8192; ++i) {
    input.AddRow(Row(input.rows[i % 8]));
  }
  auto result = relational_detail::TryCompactRelationAggregate(
      context, statement, input, {count.get()});
  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto output = result.MoveValue();
  if (!output) {
    FAIL() << "compact grouping declined";
  }
  input.ResetContents();  // Grouped output must own its strings.
  ASSERT_EQ(output->rows.size(), 4U);
  for (const auto& row : output->rows) {
    EXPECT_EQ(row[2], Value(2048));
  }
  EXPECT_EQ(output->rows[0][0], Value("long text repeated across rows"));
  EXPECT_TRUE(std::isnan(output->rows[0][1].value.double_value));
  EXPECT_FALSE(std::signbit(output->rows[1][1].value.double_value));
  EXPECT_EQ(tinylamb::Status::kSuccess, context.Abort());
}

// Computed GROUP BY keys and aggregate arguments join the parallel fold
// through bytecode programs (workers cannot run the contextual evaluator;
// a program that fails to compile keeps the serial loop).  The row count
// keeps the fold above kParallelGroupMinRows; a machine below the worker
// floor declines the parallel path and the serial loop must produce the
// same groups.
TEST_F(RelationalRegressionTest,
       ParallelGroupedFinishEvaluatesExpressionKeysAndArgs) {
  constexpr size_t kRowCount = 262144;
  TransactionContext context = rs_->BeginContext();
  relational_detail::Relation input;
  input.schema = Schema("parallel_expr_keys", {Column("g", ValueType::kInt64),
                                               Column("v", ValueType::kInt64)});
  input.rows.reserve(kRowCount);
  for (size_t i = 0; i < kRowCount; ++i) {
    input.AddRow(Row(
        {Value(static_cast<int64_t>(i)), Value(static_cast<int64_t>(i % 8))}));
  }
  const Expression key =
      BinaryExpressionExp(ColumnValueExp("g"), BinaryOperation::kModulo,
                          ConstantValueExp(Value(int64_t{4})));
  auto count = std::make_shared<AggregateExpression>(AggregationType::kCount,
                                                     ColumnValueExp("*"));
  auto sum = std::make_shared<AggregateExpression>(
      AggregationType::kSum,
      BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(int64_t{2}))),
      false);
  SelectStatement statement(
      {NamedExpression("k", key), NamedExpression("c", count),
       NamedExpression("s", sum)},
      {}, nullptr);
  statement.SetGroupBy({key});

  StatusOr<relational_detail::Relation> finished =
      relational_detail::FinishQuery(context, statement, std::move(input),
                                     nullptr, {}, false);
  ASSERT_TRUE(finished.HasValue()) << finished.GetStatus();
  relational_detail::Relation output = finished.MoveValue();
  ASSERT_EQ(output.rows.size(), 4U);
  std::map<int64_t, std::pair<int64_t, int64_t>> by_key;
  for (const Row& row : output.rows) {
    by_key.emplace(
        row[0].value.int_value,
        std::make_pair(row[1].value.int_value, row[2].value.int_value));
  }
  // Group q holds the 65536 rows with i ≡ q (mod 4); their v = i % 8 splits
  // evenly between q and q + 4, so SUM(v * 2) = 65536 * (2q + 4).
  for (const int64_t q : {int64_t{0}, int64_t{1}, int64_t{2}, int64_t{3}}) {
    const auto iter = by_key.find(q);
    ASSERT_TRUE(iter != by_key.end()) << "missing group " << q;
    EXPECT_EQ(iter->second.first, 65536) << "group " << q;
    EXPECT_EQ(iter->second.second, 65536 * (2 * q + 4)) << "group " << q;
  }
  EXPECT_EQ(tinylamb::Status::kSuccess, context.Abort());
}

// A single statement that first narrows AggTable through an uncorrelated IN
// list pushdown (BuildInput stores table_key_filters["AggTable"]) and then
// aggregates the same table in an uncorrelated scalar subquery. The subquery's
// stream_agg cache fill must stay unfiltered; only its own read may filter.
TEST_F(RelationalRegressionTest,
       Execute_StreamAggWithInListFilter_IgnoresStashedFilterInSubquery) {
  const auto rows =
      RelationalRun(*rs_,
                    "SELECT COUNT(*), (SELECT SUM(k + v) FROM AggTable) "
                    "FROM AggTable WHERE k IN (SELECT k FROM SmallKeys);");
  ASSERT_EQ(rows.size(), 1U);
  // Outer aggregation sees exactly the IN-narrowed rows.
  EXPECT_EQ(rows[0][0], Value(80));
  // Inner aggregation must cover ALL 200 rows (1100), not the stashed subset
  // with k in {1,2,3,4} which would aggregate to 280.
  EXPECT_EQ(rows[0][1], Value(1100));
}

// Same invariant with a join-derived semi-join stash: loading the selective
// driver pushes its keys into the joined table's scan and stores the same key
// set for that table. Because every reference of a reusable table shares one
// projected cache entry, the driver below is a DIFFERENT table so the stash
// exists before AggTable's first (and only) cache fill.
TEST_F(RelationalRegressionTest,
       Execute_StreamAggWithJoinDerivedFilter_IgnoresStashedFilterInSubquery) {
  const auto rows = RelationalRun(
      *rs_,
      "SELECT COUNT(*), (SELECT SUM(k + v) FROM AggTable) "
      "FROM KeyTable AS s JOIN AggTable AS b ON s.k = b.k WHERE s.k < 5;");
  ASSERT_EQ(rows.size(), 1U);
  // Keys {0..4} of the driver meet 20 AggTable rows each.
  EXPECT_EQ(rows[0][0], Value(100));
  // Full-table aggregation again; the stash {0..4} would yield 300.
  EXPECT_EQ(rows[0][1], Value(1100));
}

// Two stream_agg consumers share one BaseRelationCacheKey entry because their
// required columns match. The first fills the cache while reading with
// `k < 3`; the second must observe rows outside that predicate, proving the
// cached content is not narrowed by the first consumer.
TEST_F(RelationalRegressionTest,
       Execute_SharedBaseRelationCache_StaysUnfilteredAcrossConsumers) {
  const auto rows =
      RelationalRun(*rs_,
                    "SELECT (SELECT SUM(v) FROM AggTable WHERE k < 3), "
                    "       (SELECT SUM(v) FROM AggTable WHERE k >= 8) "
                    "FROM SmallKeys;");
  ASSERT_EQ(rows.size(), 4U);
  for (const Row& row : rows) {
    EXPECT_EQ(row[0], Value(60));
    // Would be NULL if the cache had been filled with the first consumer's
    // k < 3 subset: no remaining row could satisfy k >= 8.
    EXPECT_EQ(row[1], Value(40));
  }
}

// MIN/MAX accumulators never incremented `count`, so the parallel merge's
// empty-partial skip (`count == 0`) dropped every worker's MIN/MAX partial.
// A second uncorrelated scalar subquery re-aggregates the shared
// base-relation cache over row-sliced workers; before the fix it returned
// the first worker slice's row value instead of the true aggregate.
TEST_F(RelationalRegressionTest,
       Execute_SharedBaseRelationCache_MinMaxMergesAcrossWorkers) {
  const auto rows =
      RelationalRun(*rs_,
                    "SELECT (SELECT MAX(k) FROM SmallKeys) AS a, "
                    "       (SELECT MAX(k) FROM SmallKeys) + 1 AS b, "
                    "       (SELECT MIN(k) FROM SmallKeys) AS c, "
                    "       (SELECT MIN(-k) FROM SmallKeys) - 10 AS d;");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(4));
  EXPECT_EQ(rows[0][1], Value(5));
  EXPECT_EQ(rows[0][2], Value(1));
  // MIN(-k) over {1,2,3,4} is -4; before the fix the cache-hit merge kept
  // only the first worker slice (k = 1), producing -1 - 10 = -11.
  EXPECT_EQ(rows[0][3], Value(-14));
}

TEST_F(RelationalRegressionTest, WindowAvgInt64PrefixDoesNotOverflow) {
  const auto rows = RelationalRun(
      *rs_,
      "SELECT AVG(v) OVER () FROM UNNEST([9223372036854775807, 1]) AS v;");

  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0][0].type, ValueType::kDouble);
  EXPECT_NEAR(rows[0][0].value.double_value, 4.611686018427388e18, 1e12);
}

TEST_F(RelationalRegressionTest, WindowApproxCountDistinctAndModeFoldCiPeers) {
  const auto rows = RelationalRun(
      *rs_,
      "SELECT APPROX_COUNT_DISTINCT(COLLATE(s, 'und:ci')) OVER () AS acd, "
      "       MODE(COLLATE(s, 'und:ci')) OVER () AS m "
      "FROM UNNEST(['a', 'A', 'b']) AS s;");

  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0][0], Value(int64_t{2}));
  EXPECT_TRUE(rows[0][1].AsStringView() == "a" ||
              rows[0][1].AsStringView() == "A");
}

TEST_F(RelationalRegressionTest, UnionAllLimitCapRespectsDerivedOrderBy) {
  const auto rows = RelationalRun(*rs_,
                                  "SELECT v FROM ("
                                  "  SELECT v FROM UNNEST([100, 99, 1]) AS v "
                                  "  UNION ALL "
                                  "  SELECT v FROM UNNEST([50, 51]) AS v "
                                  "  ORDER BY v"
                                  ") s LIMIT 2;");

  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows[1][0], Value(int64_t{50}));
}

TEST_F(RelationalRegressionTest,
       IdentityDerivedFlattenDoesNotExposeHavingAliasToBaseColumn) {
  {
    auto setup = rs_->BeginContext();
    const Schema sc("HavingBase", {Column("k", ValueType::kInt64),
                                   Column("v", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->CreateTable(setup, sc));
    ASSERT_TRUE(tbl.Insert(setup.txn_, Row({Value(10), Value(0)})).HasValue());
    ASSERT_TRUE(tbl.Insert(setup.txn_, Row({Value(1), Value(100)})).HasValue());
    ASSERT_SUCCESS(setup.PreCommit());
  }

  const auto rows = RelationalRun(
      *rs_,
      "SELECT k AS v, COUNT(*) AS c FROM (SELECT k FROM HavingBase) s "
      "GROUP BY k HAVING v > 5;");

  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{10}));
  EXPECT_EQ(rows[0][1], Value(int64_t{1}));
}

TEST_F(RelationalRegressionTest,
       ProjectionDerivedFlattenPreservesOrderBySelectAlias) {
  {
    auto setup = rs_->BeginContext();
    const Schema sc("OrderAliasBase", {Column("a", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->CreateTable(setup, sc));
    ASSERT_TRUE(tbl.Insert(setup.txn_, Row({Value(1)})).HasValue());
    ASSERT_TRUE(tbl.Insert(setup.txn_, Row({Value(2)})).HasValue());
    ASSERT_SUCCESS(setup.PreCommit());
  }

  const auto rows = RelationalRun(
      *rs_,
      "SELECT -s.b AS b FROM (SELECT t.a AS b FROM OrderAliasBase t) s "
      "ORDER BY b LIMIT 1;");

  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{-2}));
}

TEST_F(RelationalRegressionTest,
       GenericDerivedPushdownDoesNotPushBelowImplicitAggregate) {
  {
    auto setup = rs_->BeginContext();
    const Schema sc("ImpAggBase", {Column("k", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->CreateTable(setup, sc));
    ASSERT_TRUE(tbl.Insert(setup.txn_, Row({Value(1)})).HasValue());
    ASSERT_TRUE(tbl.Insert(setup.txn_, Row({Value(1)})).HasValue());
    ASSERT_TRUE(tbl.Insert(setup.txn_, Row({Value(2)})).HasValue());
    ASSERT_SUCCESS(setup.PreCommit());
  }

  const auto rows = RelationalRun(
      *rs_,
      "SELECT c FROM (SELECT MIN(k) AS k, COUNT(*) AS c FROM ImpAggBase) s "
      "WHERE s.k = 1;");

  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{3}));
}

TEST_F(RelationalRegressionTest,
       PreProjectionDistinctOnHandlesExprAliasShadowing) {
  {
    auto setup = rs_->BeginContext();
    const Schema sc("DistOnBase", {Column("k", ValueType::kInt64),
                                   Column("v", ValueType::kInt64),
                                   Column("x", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->CreateTable(setup, sc));
    ASSERT_TRUE(tbl.Insert(setup.txn_, Row({Value(1), Value(10), Value(100)}))
                    .HasValue());
    ASSERT_TRUE(tbl.Insert(setup.txn_, Row({Value(1), Value(20), Value(100)}))
                    .HasValue());
    ASSERT_TRUE(tbl.Insert(setup.txn_, Row({Value(2), Value(30), Value(200)}))
                    .HasValue());
    ASSERT_SUCCESS(setup.PreCommit());
  }

  const auto rows = RelationalRun(
      *rs_,
      "SELECT DISTINCT ON (x + 1) k, -v AS x FROM DistOnBase ORDER BY k, x;");

  ASSERT_EQ(rows.size(), 3U);
}

TEST_F(RelationalRegressionTest,
       RecursiveCteInvalidatesSharedExistsBuildsAcrossRounds) {
  const auto rows =
      RelationalRun(*rs_,
                    "WITH RECURSIVE r AS ("
                    "  SELECT 1 AS x, 5000 AS y, 0 AS w "
                    "  UNION ALL SELECT 3, 100, 0 "
                    "  UNION ALL SELECT 5, 100, 0 "
                    "  UNION ALL "
                    "  SELECT r.x + 2, 100, 0 FROM r "
                    "  WHERE r.x <= 7 AND EXISTS ("
                    "    SELECT 1 FROM r s WHERE s.x = r.x AND s.y > r.w"
                    "  )"
                    ") SELECT x FROM r ORDER BY x;");

  ASSERT_FALSE(rows.empty());
  EXPECT_EQ(rows.back()[0], Value(int64_t{9}));
}

TEST_F(RelationalRegressionTest,
       NumericSortTopNAndWindowWorkInLegacyAndPipeline) {
  auto num = [](std::string_view s) {
    auto parsed = Numeric128::Parse(s);
    EXPECT_TRUE(parsed.HasValue());
    return Value::Numeric(parsed.MoveValue());
  };

  {
    auto setup = rs_->BeginContext();
    const Schema sc(
        "NumericSortTbl",
        {Column("id", ValueType::kInt64), Column("grp", ValueType::kInt64),
         Column("v", ValueType::kNumeric), Column("w", ValueType::kNumeric)});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->CreateTable(setup, sc));
    ASSERT_TRUE(
        tbl.Insert(setup.txn_, Row({Value(int64_t{3}), Value(int64_t{1}),
                                    num("10.00"), num("4.00")}))
            .HasValue());
    ASSERT_TRUE(
        tbl.Insert(setup.txn_, Row({Value(int64_t{1}), Value(int64_t{1}),
                                    num("3.50"), num("2.00")}))
            .HasValue());
    ASSERT_TRUE(
        tbl.Insert(setup.txn_, Row({Value(int64_t{2}), Value(int64_t{2}),
                                    num("9.00"), num("3.00")}))
            .HasValue());
    ASSERT_SUCCESS(setup.PreCommit());
  }

  const std::vector<std::string> queries{
      "SELECT id, v / w FROM NumericSortTbl WHERE w != 0 ORDER BY id;",
      "SELECT id, CAST(v AS NUMERIC) FROM NumericSortTbl ORDER BY id LIMIT 2;",
      "SELECT id, CASE WHEN id > 1 THEN v ELSE w END FROM NumericSortTbl "
      "ORDER BY id;",
      "SELECT id, SUM(v) OVER (PARTITION BY grp), "
      "AVG(v) OVER (PARTITION BY grp) FROM NumericSortTbl ORDER BY id;",
  };

  for (const std::string& sql : queries) {
    std::vector<Row> pipeline_rows;
    std::vector<Row> legacy_rows;
    {
      const ScopedEnvVar mode("TINYLAMB_EXEC_ENGINE", nullptr);
      pipeline_rows = RelationalRun(*rs_, sql);
    }
    {
      const ScopedEnvVar mode("TINYLAMB_EXEC_ENGINE", "legacy");
      legacy_rows = RelationalRun(*rs_, sql);
    }
    ASSERT_EQ(pipeline_rows.size(), legacy_rows.size()) << sql;
    for (size_t i = 0; i < pipeline_rows.size(); ++i) {
      EXPECT_EQ(pipeline_rows[i], legacy_rows[i]) << sql << " row=" << i;
    }
  }

  const auto win_rows = RelationalRun(
      *rs_,
      "SELECT id, SUM(v) OVER (PARTITION BY grp), "
      "AVG(v) OVER (PARTITION BY grp) FROM NumericSortTbl ORDER BY id;");
  ASSERT_EQ(win_rows.size(), 3U);
  EXPECT_EQ(win_rows[0][1], num("13.50"));
  EXPECT_EQ(win_rows[0][2], num("6.75"));
  EXPECT_EQ(win_rows[1][1], num("9.00"));
  EXPECT_EQ(win_rows[1][2], num("9.00"));
  EXPECT_EQ(win_rows[2][1], num("13.50"));
  EXPECT_EQ(win_rows[2][2], num("6.75"));
}

TEST_F(RelationalRegressionTest,
       OnConflictDoUpdateReverseForeignKeyRejectsRekey) {
  RelationalRun(*rs_, "CREATE TABLE p_oc_fk (id INT64 PRIMARY KEY, v STRING);");
  RelationalRun(
      *rs_,
      "CREATE TABLE c_oc_fk (cid INT64 PRIMARY KEY, pid INT64 REFERENCES "
      "p_oc_fk(id));");
  RelationalRun(*rs_, "INSERT INTO p_oc_fk VALUES (1, 'a');");
  RelationalRun(*rs_, "INSERT INTO c_oc_fk VALUES (10, 1);");

  {
    auto ctx = rs_->BeginContext();
    SqlEngine engine(*rs_);
    auto prepared = engine.Prepare(ctx,
                                   "INSERT INTO p_oc_fk VALUES (1, 'x') "
                                   "ON CONFLICT(id) DO UPDATE SET id = 2;");
    ASSERT_TRUE(prepared.HasValue()) << prepared.GetStatus().GetMessage();
    Row row;
    EXPECT_FALSE(prepared.Value()->Next(&row, nullptr));
    EXPECT_EQ(prepared.Value()->GetStatus().GetCode(), StatusCode::kConflicts);
    ASSERT_SUCCESS(ctx.txn_.Abort());
  }

  const auto parent_after_reject =
      RelationalRun(*rs_, "SELECT id, v FROM p_oc_fk ORDER BY id;");
  ASSERT_EQ(parent_after_reject.size(), 1U);
  EXPECT_EQ(parent_after_reject[0], Row({Value(int64_t{1}), Value("a")}));

  RelationalRun(*rs_,
                "INSERT INTO p_oc_fk VALUES (1, 'x') "
                "ON CONFLICT(id) DO UPDATE SET id = 2 WHERE p_oc_fk.v = 'no';");

  RelationalRun(*rs_,
                "INSERT INTO p_oc_fk VALUES (1, 'b') "
                "ON CONFLICT(id) DO UPDATE SET v = excluded.v;");

  const auto parent_after_non_rekey =
      RelationalRun(*rs_, "SELECT id, v FROM p_oc_fk ORDER BY id;");
  ASSERT_EQ(parent_after_non_rekey.size(), 1U);
  EXPECT_EQ(parent_after_non_rekey[0], Row({Value(int64_t{1}), Value("b")}));

  RelationalRun(*rs_,
                "INSERT INTO p_oc_fk VALUES (1, 'moved'), (1, 'resupplied') "
                "ON CONFLICT(id) DO UPDATE SET id = 2, v = excluded.v;");

  const auto parent_after_resupply =
      RelationalRun(*rs_, "SELECT id, v FROM p_oc_fk ORDER BY id;");
  ASSERT_EQ(parent_after_resupply.size(), 2U);
  EXPECT_EQ(parent_after_resupply[0],
            Row({Value(int64_t{1}), Value("resupplied")}));
  EXPECT_EQ(parent_after_resupply[1], Row({Value(int64_t{2}), Value("moved")}));
}

TEST_F(RelationalRegressionTest,
       CorrelatedApplyCacheIncludesWithBodyUnqualifiedOuterRef) {
  RelationalRun(*rs_, "CREATE TABLE t_with_cache (id INT64, thresh INT64);");
  RelationalRun(*rs_, "CREATE TABLE u_with_cache (id INT64, v INT64);");
  RelationalRun(*rs_, "INSERT INTO t_with_cache VALUES (1, 5), (1, 100);");
  RelationalRun(*rs_, "INSERT INTO u_with_cache VALUES (1, 50), (1, 150);");

  const auto rows =
      RelationalRun(*rs_,
                    "SELECT t.id, t.thresh, "
                    "       (WITH c AS (SELECT v FROM u_with_cache u "
                    "                   WHERE u.id = t.id AND v > thresh) "
                    "        SELECT SUM(v) FROM c) "
                    "FROM t_with_cache t "
                    "ORDER BY t.thresh;");

  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0],
            Row({Value(int64_t{1}), Value(int64_t{5}), Value(int64_t{200})}));
  EXPECT_EQ(rows[1],
            Row({Value(int64_t{1}), Value(int64_t{100}), Value(int64_t{150})}));
}

TEST_F(RelationalRegressionTest,
       DateIntervalRangeWindowIncludesNullCandidates) {
  RelationalRun(*rs_, "CREATE TABLE w_date_null (d DATE, v INT64);");
  RelationalRun(*rs_,
                "INSERT INTO w_date_null VALUES "
                "(NULL, 100), (DATE '2024-01-10', 1), (DATE '2024-01-20', 2);");

  const auto rows = RelationalRun(
      *rs_,
      "SELECT v, "
      "       COUNT(*) OVER (ORDER BY d RANGE BETWEEN UNBOUNDED PRECEDING "
      "                      AND INTERVAL 1 DAY PRECEDING) AS cnt, "
      "       SUM(v) OVER (ORDER BY d RANGE BETWEEN UNBOUNDED PRECEDING "
      "                    AND INTERVAL 1 DAY PRECEDING) AS sm "
      "FROM w_date_null "
      "ORDER BY d NULLS FIRST;");

  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0],
            Row({Value(int64_t{100}), Value(int64_t{1}), Value(int64_t{100})}));
  EXPECT_EQ(rows[1],
            Row({Value(int64_t{1}), Value(int64_t{1}), Value(int64_t{100})}));
  EXPECT_EQ(rows[2],
            Row({Value(int64_t{2}), Value(int64_t{2}), Value(int64_t{101})}));
}

TEST_F(RelationalRegressionTest,
       GroupedCteJoinDomainsDoesNotPushPastDistinctOn) {
  RelationalRun(*rs_, "CREATE TABLE cte_fact_do (a INT64, k INT64, v INT64);");
  RelationalRun(*rs_, "CREATE TABLE cte_dim_do (k INT64);");
  RelationalRun(*rs_,
                "INSERT INTO cte_fact_do VALUES (1, 100, 10), (1, 1, 1);");
  RelationalRun(*rs_, "INSERT INTO cte_dim_do VALUES (1);");
  RelationalRun(*rs_, "ANALYZE TABLE cte_dim_do;");

  const auto rows =
      RelationalRun(*rs_,
                    "WITH g AS ("
                    "  SELECT DISTINCT ON (a) a, k, SUM(v) AS s "
                    "  FROM cte_fact_do GROUP BY a, k ORDER BY a, k DESC"
                    ") "
                    "SELECT g1.a, g1.k, g1.s "
                    "FROM g g1 "
                    "JOIN cte_dim_do d1 ON g1.k = d1.k "
                    "JOIN g g2 ON g2.a = g1.a "
                    "JOIN cte_dim_do d2 ON g2.k = d2.k "
                    "WHERE d1.k > 0 AND d2.k > 0;");

  EXPECT_TRUE(rows.empty());
}

TEST_F(RelationalRegressionTest,
       SharedGroupedCteSubPushDoesNotPushPastDerivedDistinctOn) {
  RelationalRun(*rs_, "CREATE TABLE cte_sub_do (a INT64, k INT64, y INT64);");
  RelationalRun(*rs_,
                "INSERT INTO cte_sub_do VALUES "
                "(1, 100, 10), (1, 1, 111), (2, 200, 20), (2, 2, 222);");

  const auto rows =
      RelationalRun(*rs_,
                    "WITH g AS ("
                    "  SELECT d.k, SUM(d.y) AS sy "
                    "  FROM (SELECT DISTINCT ON (a) a, k, y "
                    "        FROM cte_sub_do ORDER BY a, k DESC) d "
                    "  GROUP BY d.k"
                    ") "
                    "SELECT g1.k, g2.k "
                    "FROM g g1, g g2 "
                    "WHERE g1.k = 1 AND g2.k = 2;");

  EXPECT_TRUE(rows.empty());
}

TEST_F(RelationalRegressionTest, HavingTransposeDoesNotLiftVolatileConjunct) {
  RelationalRun(*rs_, "CREATE TABLE t_hav_vol (k INT64, v INT64);");
  std::string ins = "INSERT INTO t_hav_vol VALUES ";
  for (int i = 0; i < 120; ++i) {
    if (i > 0) {
      ins += ", ";
    }
    ins += "(1, 1)";
  }
  ins += ";";
  RelationalRun(*rs_, ins);

  for (int trial = 0; trial < 10; ++trial) {
    const auto rows =
        RelationalRun(*rs_,
                      "SELECT k, COUNT(*) AS n, SUM(v) AS s "
                      "FROM t_hav_vol GROUP BY k HAVING RAND() > 0.5;");
    ASSERT_LE(rows.size(), 1U);
    if (!rows.empty()) {
      EXPECT_EQ(rows[0], Row({Value(int64_t{1}), Value(int64_t{120}),
                              Value(int64_t{120})}));
    }
  }
}

TEST_F(RelationalRegressionTest, RecursiveCteShadowedByInnerWithTerminates) {
  const auto rows =
      RelationalRun(*rs_,
                    "WITH RECURSIVE q1 AS ("
                    "  SELECT 1 AS x "
                    "  UNION ALL "
                    "  (WITH q1 AS (SELECT 2 AS x), a AS (SELECT x FROM q1) "
                    "   SELECT x FROM a)"
                    ") "
                    "SELECT x FROM q1 ORDER BY x;");

  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0], Row({Value(int64_t{1})}));
  EXPECT_EQ(rows[1], Row({Value(int64_t{2})}));
}

TEST_F(RelationalRegressionTest,
       ParallelScanDeferredRowErrorSurfacesUnderLimit) {
  RelationalRun(*rs_, "CREATE TABLE t_pscan_div0 (x INT64);");
  RelationalRun(*rs_, "INSERT INTO t_pscan_div0 VALUES (0);");
  std::string batch = "INSERT INTO t_pscan_div0 VALUES ";
  for (int i = 0; i < 1024; ++i) {
    if (i > 0) {
      batch += ',';
    }
    batch += "(1)";
  }
  batch += ';';
  for (int b = 0; b < 9; ++b) {
    RelationalRun(*rs_, batch);
  }

  auto ctx = rs_->BeginContext();
  SqlEngine eng(*rs_);
  auto prepared =
      eng.Prepare(ctx, "SELECT x FROM t_pscan_div0 WHERE 10 / x > 2 LIMIT 1;");
  ASSERT_TRUE(prepared.HasValue()) << prepared.GetStatus().GetMessage();
  Row row;
  EXPECT_FALSE(prepared.Value()->Next(&row, nullptr));
  EXPECT_NE(prepared.Value()->GetStatus(), Status::kSuccess)
      << "plan:\n"
      << *prepared.Value();
  ASSERT_SUCCESS(ctx.txn_.Abort());
}

TEST_F(RelationalRegressionTest,
       SelectionPlanCosineFastPathRespectsLockRowsForUpdate) {
  RelationalRun(*rs_,
                "CREATE TABLE t_cos_lock (id INT64 PRIMARY KEY, v VECTOR(2));");
  RelationalRun(*rs_,
                "INSERT INTO t_cos_lock VALUES (1, '[1.0, 0.0]'), "
                "(2, '[0.0, 1.0]');");

  const Value q_vec =
      RelationalRun(*rs_, "SELECT v FROM t_cos_lock WHERE id = 1;")[0][0];

  auto ctx1 = rs_->BeginContext();
  SqlEngine eng(*rs_);
  auto held =
      eng.Prepare(ctx1, "SELECT id FROM t_cos_lock WHERE id = 1 FOR UPDATE;");
  ASSERT_TRUE(held.HasValue()) << eng.LastError();
  {
    Row r;
    while (held.Value()->Next(&r, nullptr)) {
    }
    ASSERT_TRUE(held.Value()->ok()) << held.Value()->GetStatus().GetMessage();
  }

  auto ctx2 = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl,
                        ctx2.GetTable("t_cos_lock"));
  TableStatistics stats(tbl->GetSchema());
  const Plan scan = std::make_shared<FullScanPlan>(
      *tbl, stats, std::numeric_limits<size_t>::max(), /*lock_rows=*/true,
      /*wait_for_write_intent=*/false);
  const Expression pred = BinaryExpressionExp(
      FunctionCallExp("cosine_distance",
                      {ColumnValueExp("v"), ConstantValueExp(q_vec)}),
      BinaryOperation::kLessThanEquals, ConstantValueExp(Value(0.2)));
  const Plan sel = std::make_shared<SelectionPlan>(scan, pred, stats);
  Executor exec = sel->EmitExecutor(ctx2);
  Row row;
  while (exec->Next(&row, nullptr)) {
  }
  EXPECT_EQ(exec->GetStatus().GetCode(), StatusCode::kConflicts);
  ASSERT_SUCCESS(ctx2.txn_.Abort());
  ASSERT_SUCCESS(ctx1.txn_.Abort());
}

TEST_F(RelationalRegressionTest, SpillJoinAndSortWithValuesLargerThan64KiB) {
  RelationalRun(*rs_, "CREATE TABLE t_big_l (k INT64, body STRING);");
  RelationalRun(*rs_, "CREATE TABLE t_big_r (k INT64, body STRING);");
  const std::string big_a(size_t{100} * 1024, 'a');
  const std::string big_b(size_t{100} * 1024, 'b');
  {
    auto ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tl, ctx.GetTable("t_big_l"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tr, ctx.GetTable("t_big_r"));
    for (int64_t i = 0; i < 6; ++i) {
      ASSERT_SUCCESS(
          tl->Insert(
                ctx.txn_,
                Row({Value(i), Value(std::string(i % 2 == 0 ? big_a : big_b))}))
              .GetStatus());
      ASSERT_SUCCESS(
          tr->Insert(
                ctx.txn_,
                Row({Value(i), Value(std::string(i % 2 == 0 ? big_b : big_a))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Force relational spill path with a tiny memory budget so both partitioned
  // hash join and sort spill rows containing 100 KiB resolved values (#38861).
  auto& qmb = QueryMemoryBudget::Global();
  const size_t prev_limit = qmb.Limit();
  const ScopeExit restore_qmb([&] { qmb.ResetForTest(prev_limit); });
  qmb.ResetForTest(256ULL << 10, /*isolate_from_process=*/true);
  const auto rows = RelationalRun(*rs_,
                                  "SELECT l.k, LENGTH(l.body), LENGTH(r.body) "
                                  "FROM t_big_l l JOIN t_big_r r ON l.k = r.k "
                                  "ORDER BY l.k DESC;",
                                  /*force_relational=*/true);

  ASSERT_EQ(rows.size(), 6U);
  for (size_t i = 0; i < 6; ++i) {
    EXPECT_EQ(rows[i][0], Value(static_cast<int64_t>(5 - i)));
    EXPECT_EQ(rows[i][1], Value(int64_t{100} * 1024));
    EXPECT_EQ(rows[i][2], Value(int64_t{100} * 1024));
  }
}

TEST_F(RelationalRegressionTest,
       SharedRowBufferZeroCopyCloneAndSingleBudgetRelease) {
  auto& qmb = QueryMemoryBudget::Global();
  const size_t prev_limit = qmb.Limit();
  const ScopeExit restore_qmb([&] { qmb.ResetForTest(prev_limit); });
  qmb.ResetForTest(size_t{64} << 20, /*isolate_from_process=*/true);
  const size_t baseline_used = qmb.Used();

  constexpr size_t kRowCount = 256;
  const relational_detail::SharedRowBuffer* shared_ptr_addr = nullptr;
  size_t frozen_used = 0;
  std::optional<relational_detail::Relation> survivor;

  {
    relational_detail::Relation src;
    src.schema = Schema("shared_src", {Column("k", ValueType::kInt64),
                                       Column("s", ValueType::kVarChar)});
    for (size_t i = 0; i < kRowCount; ++i) {
      src.AddRow(Row({Value(static_cast<int64_t>(i)),
                      Value("payload-" + std::to_string(i))}));
    }
    src.FreezeSharedRows();

    ASSERT_TRUE(src.HasSharedRows());
    ASSERT_TRUE(src.HasSharedRowsOnly());
    EXPECT_TRUE(src.rows.empty());
    EXPECT_EQ(src.TotalRows(), kRowCount);
    EXPECT_EQ(src.InMemoryRows().size(), kRowCount);
    EXPECT_EQ(src.ChargedBytes(), 0U);
    shared_ptr_addr = src.shared_rows.get();
    ASSERT_NE(shared_ptr_addr, nullptr);
    frozen_used = qmb.Used();
    EXPECT_GT(frozen_used, baseline_used);

    ASSIGN_OR_ASSERT_FAIL(relational_detail::Relation, clone1,
                          relational_detail::MaterializeRelation(src));
    ASSIGN_OR_ASSERT_FAIL(relational_detail::Relation, clone2,
                          relational_detail::MaterializeRelation(src));

    EXPECT_TRUE(clone1.HasSharedRowsOnly());
    EXPECT_TRUE(clone2.HasSharedRowsOnly());
    EXPECT_EQ(clone1.shared_rows.get(), shared_ptr_addr);
    EXPECT_EQ(clone2.shared_rows.get(), shared_ptr_addr);
    EXPECT_EQ(qmb.Used(), frozen_used);
    EXPECT_EQ(clone1.TotalRows(), kRowCount);
    EXPECT_EQ(clone2.InMemoryRows()[42][0], Value(int64_t{42}));

    survivor.emplace(std::move(clone2));
  }

  EXPECT_EQ(qmb.Used(), frozen_used);
  ASSERT_TRUE(survivor.has_value());
  EXPECT_EQ(survivor->shared_rows.get(), shared_ptr_addr);

  survivor.reset();

  EXPECT_EQ(qmb.Used(), baseline_used);
}

TEST_F(RelationalRegressionTest,
       SharedRowBufferCopyOnWriteDetachPreservesOriginal) {
  relational_detail::Relation src;
  src.schema = Schema("cow_src", {Column("k", ValueType::kInt64),
                                  Column("v", ValueType::kVarChar)});
  src.AddRow(Row({Value(int64_t{1}), Value("one")}));
  src.AddRow(Row({Value(int64_t{2}), Value("two")}));
  src.FreezeSharedRows();
  const auto* original_buf = src.shared_rows.get();

  ASSIGN_OR_ASSERT_FAIL(relational_detail::Relation, clone_add,
                        relational_detail::MaterializeRelation(src));
  ASSIGN_OR_ASSERT_FAIL(relational_detail::Relation, clone_mat,
                        relational_detail::MaterializeRelation(src));
  ASSERT_EQ(clone_add.shared_rows.get(), original_buf);
  ASSERT_EQ(clone_mat.shared_rows.get(), original_buf);

  EXPECT_FALSE(clone_add.ForEachMutableRow([](Row&) {}));
  clone_add.AddRow(Row({Value(int64_t{3}), Value("three")}));
  ASSERT_SUCCESS(clone_mat.EnsureRowsMaterialized());
  clone_mat.rows[0][1] = Value("mutated");

  EXPECT_FALSE(clone_add.HasSharedRowsOnly());
  EXPECT_EQ(clone_add.shared_rows, nullptr);
  ASSERT_EQ(clone_add.rows.size(), 3U);
  EXPECT_EQ(clone_add.rows[2][0], Value(int64_t{3}));

  EXPECT_FALSE(clone_mat.HasSharedRowsOnly());
  EXPECT_EQ(clone_mat.shared_rows, nullptr);
  ASSERT_EQ(clone_mat.rows.size(), 2U);
  EXPECT_EQ(clone_mat.rows[0][1], Value("mutated"));

  EXPECT_TRUE(src.HasSharedRowsOnly());
  EXPECT_EQ(src.shared_rows.get(), original_buf);
  ASSERT_EQ(src.InMemoryRows().size(), 2U);
  EXPECT_EQ(src.InMemoryRows()[0], Row({Value(int64_t{1}), Value("one")}));
  EXPECT_EQ(src.InMemoryRows()[1], Row({Value(int64_t{2}), Value("two")}));
}

TEST_F(RelationalRegressionTest,
       SharedRowBufferSoleOwnerDetachMovesWithoutDoublingBudget) {
  auto& qmb = QueryMemoryBudget::Global();
  const size_t prev_limit = qmb.Limit();
  const ScopeExit restore_qmb([&] { qmb.ResetForTest(prev_limit); });
  qmb.ResetForTest(size_t{64} << 20, /*isolate_from_process=*/true);
  const size_t baseline_used = qmb.Used();

  constexpr size_t kRowCount = 512;
  const Row* frozen_data = nullptr;
  size_t frozen_used = 0;
  {
    relational_detail::Relation src;
    src.schema = Schema("sole_owner", {Column("k", ValueType::kInt64),
                                       Column("v", ValueType::kVarChar)});
    for (size_t i = 0; i < kRowCount; ++i) {
      src.AddRow(Row({Value(static_cast<int64_t>(i)),
                      Value("sole-owner-payload-" + std::to_string(i))}));
    }
    src.FreezeSharedRows();
    ASSERT_TRUE(src.HasSharedRowsOnly());
    ASSERT_EQ(src.shared_rows.use_count(), 1L);
    frozen_data = src.shared_rows->rows.data();
    frozen_used = qmb.Used();
    ASSERT_GT(frozen_used, baseline_used);

    const Status st = src.EnsureRowsMaterialized();

    ASSERT_EQ(st, Status::kSuccess);
    EXPECT_FALSE(src.HasSpill());
    EXPECT_EQ(src.shared_rows, nullptr);
    ASSERT_EQ(src.rows.size(), kRowCount);
    EXPECT_EQ(src.rows.data(), frozen_data);
    EXPECT_EQ(qmb.Used(), frozen_used);
    EXPECT_EQ(src.ChargedBytes(), frozen_used - baseline_used);
    EXPECT_EQ(src.rows[100][0], Value(int64_t{100}));
  }

  EXPECT_EQ(qmb.Used(), baseline_used);
}

TEST_F(RelationalRegressionTest,
       SharedRowBufferEndToEndCteRecursiveAndCorrelatedReplay) {
  RelationalRun(*rs_,
                "CREATE TABLE srb_items (id INT64, grp INT64, label STRING);");
  RelationalRun(*rs_,
                "INSERT INTO srb_items VALUES "
                "(1, 10, 'a'), (2, 10, 'b'), (3, 20, 'c'), "
                "(4, 20, 'd'), (5, 30, 'e');");

  const auto cte_join = RelationalRun(
      *rs_,
      "WITH base AS (SELECT id, grp, label FROM srb_items WHERE id <= 4) "
      "SELECT l.id, r.id, l.label "
      "FROM base l JOIN base r ON l.grp = r.grp AND l.id < r.id "
      "ORDER BY l.id, r.id;",
      /*force_relational=*/true);
  EXPECT_EQ(cte_join,
            std::vector<Row>({Row({Value(1), Value(2), Value("a")}),
                              Row({Value(3), Value(4), Value("c")})}));

  const auto cte_limit =
      RelationalRun(*rs_,
                    "WITH base AS (SELECT id, grp FROM srb_items) "
                    "SELECT id FROM base ORDER BY id DESC LIMIT 2 OFFSET 1;",
                    /*force_relational=*/true);
  EXPECT_EQ(cte_limit, std::vector<Row>({Row({Value(4)}), Row({Value(3)})}));

  const auto recursive = RelationalRun(
      *rs_,
      "WITH RECURSIVE seq AS ("
      "  SELECT 1 AS n "
      "  UNION ALL "
      "  SELECT n + 1 FROM seq WHERE n < 5"
      ") "
      "SELECT a.n, b.n FROM seq a JOIN seq b ON a.n = b.n ORDER BY a.n;",
      /*force_relational=*/true);
  EXPECT_EQ(
      recursive,
      std::vector<Row>({Row({Value(1), Value(1)}), Row({Value(2), Value(2)}),
                        Row({Value(3), Value(3)}), Row({Value(4), Value(4)}),
                        Row({Value(5), Value(5)})}));

  const auto correlated = RelationalRun(
      *rs_,
      "SELECT o.id, "
      "  (SELECT COUNT(*) FROM srb_items i WHERE i.grp = o.grp) AS cnt "
      "FROM srb_items o "
      "WHERE EXISTS (SELECT 1 FROM srb_items i WHERE i.grp = o.grp AND i.id > "
      "1) "
      "ORDER BY o.id;",
      /*force_relational=*/true);
  EXPECT_EQ(
      correlated,
      std::vector<Row>({Row({Value(1), Value(2)}), Row({Value(2), Value(2)}),
                        Row({Value(3), Value(2)}), Row({Value(4), Value(2)}),
                        Row({Value(5), Value(1)})}));
}

TEST_F(RelationalRegressionTest, CorrelatedSingleSourceColumnarSpillNoOob) {
  RelationalRun(
      *rs_,
      "CREATE TABLE Rel01R (a INT64, b INT64, k INT64, v INT64, pad STRING)");
  RelationalRun(*rs_, "CREATE TABLE Rel01S (b INT64, c INT64)");
  RelationalRun(*rs_, "CREATE TABLE Rel01T (a INT64, c INT64)");
  const std::string pad_value(400, 'x');
  {
    auto writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl_r, rs_->GetTable(writer, "Rel01R"));
    for (int64_t i = 0; i < 20; ++i) {
      ASSERT_SUCCESS(
          tbl_r
              .Insert(writer.txn_,
                      Row({Value(int64_t{1}), Value(int64_t{1}), Value(i % 4),
                           Value(i + 1), Value(std::string(pad_value))}))
              .GetStatus());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, tbl_s, rs_->GetTable(writer, "Rel01S"));
    for (int64_t i = 0; i < 40; ++i) {
      ASSERT_SUCCESS(
          tbl_s.Insert(writer.txn_, Row({Value(int64_t{1}), Value(int64_t{1})}))
              .GetStatus());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, tbl_t, rs_->GetTable(writer, "Rel01T"));
    for (int64_t i = 0; i < 25; ++i) {
      ASSERT_SUCCESS(
          tbl_t.Insert(writer.txn_, Row({Value(int64_t{1}), Value(int64_t{1})}))
              .GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }

  auto context = rs_->BeginContext();
  relational_detail::ExecutionRuntime runtime;
  context.set_execution_runtime(&runtime);

  SelectSource src_r;
  src_r.table = "Rel01R";
  src_r.alias = "r";
  SelectSource src_s;
  src_s.table = "Rel01S";
  src_s.alias = "s";
  src_s.join_type = JoinType::kInner;
  src_s.join_condition = BinaryExpressionExp(
      ColumnValueExp(ColumnName("r", "b")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("s", "b")));
  SelectSource src_t;
  src_t.table = "Rel01T";
  src_t.alias = "t";
  src_t.join_type = JoinType::kInner;
  src_t.join_condition = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("s", "c")),
                          BinaryOperation::kEquals,
                          ColumnValueExp(ColumnName("t", "c"))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("t", "a")),
                          BinaryOperation::kEquals,
                          ColumnValueExp(ColumnName("r", "a"))));
  auto sum_expr = std::make_shared<AggregateExpression>(
      AggregationType::kSum, ColumnValueExp(ColumnName("r", "v")));
  auto min_pad_expr = std::make_shared<AggregateExpression>(
      AggregationType::kMin, ColumnValueExp(ColumnName("r", "pad")));
  auto equal = BinaryExpressionExp(ColumnValueExp(ColumnName("r", "k")),
                                   BinaryOperation::kEquals,
                                   ColumnValueExp(ColumnName("o", "k")));
  SelectStatement statement(
      {NamedExpression("s", sum_expr), NamedExpression("pmin", min_pad_expr)},
      {}, equal);
  statement.SetSources({src_r, src_s, src_t});
  const Schema outer_schema("o", {Column("k", ValueType::kInt64)});
  const relational_detail::CteMap ctes;

  const size_t saved_limit = QueryMemoryBudget::Global().Limit();
  const ScopeExit restore_budget([saved_limit]() {
    QueryMemoryBudget::Global().ResetForTest(saved_limit);
  });
  QueryMemoryBudget::Global().ResetForTest(size_t{2} << 20);
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget parallelism(&active, 4);

  const Row outer_row({Value(int64_t{3})});
  const relational_detail::Scope scope{.row = &outer_row,
                                       .schema = &outer_schema};
  auto result = relational_detail::ExecuteCorrelatedSingleSource(
      context, statement, scope, ctes);

  EXPECT_FALSE(result.has_value());
  EXPECT_GE(runtime.relation_spills, 1U);
  EXPECT_EQ(runtime.correlated_index_builds, 0U);

  context.set_execution_runtime(nullptr);
  EXPECT_EQ(tinylamb::Status::kSuccess, context.Abort());
}

}  // namespace
}  // namespace tinylamb
