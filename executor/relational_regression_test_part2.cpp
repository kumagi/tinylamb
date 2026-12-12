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
#include "executor/detail/relational_fast_paths.hpp"
#include "executor/detail/relational_set_ops.hpp"
#include "executor/relational_regression_test.hpp"

namespace tinylamb {
namespace {
TEST_F(RelationalRegressionTest, TypedAggregateUsesResolvedOrderNodes) {
  // The ORDER aggregate is intentionally a different AST object. The generic
  // stream resolver already binds it to the SELECT aggregate; typed planning
  // must use that resolved node too, including aggregates absent from SELECT.
  for (const bool hidden : {false, true}) {
    for (const bool descending : {false, true}) {
      const auto count =
          AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*"));
      const auto order_count =
          AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*"));
      std::vector<NamedExpression> projection{
          NamedExpression("key", ColumnValueExp("k"))};
      if (!hidden) {
        projection.emplace_back("c", count);
      }
      SelectStatement statement(projection, {}, nullptr);
      SelectSource source;
      source.table = "AggTable";
      statement.SetSources({source});
      statement.SetGroupBy({ColumnValueExp("k")});
      statement.SetOrderBy({{order_count, !descending, std::nullopt},
                            {ColumnValueExp("k"), true, std::nullopt}});
      statement.SetLimit(3);
      statement.SetOffset(2);
      auto context = rs_->BeginReadOnlyContext();
      relational_detail::ExecutionRuntime runtime;
      context.set_execution_runtime(&runtime);
      ASSIGN_OR_ASSERT_FAIL(
          relational_detail::Relation, result,
          relational_detail::ExecuteQuery(context, statement, nullptr, {}));
      std::vector<Row> expected;
      expected.reserve(3);
      for (int64_t k = 2; k < 5; ++k) {
        expected.emplace_back(hidden ? Row({Value(k)})
                                     : Row({Value(k), Value(20)}));
      }
      EXPECT_EQ(result.rows, expected);
      EXPECT_EQ(runtime.typed_parallel_aggregations, 1U);
      ASSERT_SUCCESS(context.PreCommit());
    }
  }
  EXPECT_EQ(RelationalRun(*rs_,
                          "SELECT k,COUNT(*) FROM AggTable GROUP BY k "
                          "ORDER BY COUNT(*) DESC,k LIMIT 3 OFFSET 2"),
            RelationalRun(*rs_,
                          "SELECT k,COUNT(*) c FROM AggTable GROUP BY k "
                          "ORDER BY c DESC,k LIMIT 3 OFFSET 2"));
  EXPECT_EQ(RelationalRun(*rs_,
                          "SELECT k,SUM(v) FROM AggTable GROUP BY k "
                          "ORDER BY SUM(v) DESC,k LIMIT 3"),
            RelationalRun(*rs_,
                          "SELECT k,SUM(v) s FROM AggTable GROUP BY k "
                          "ORDER BY s DESC,k LIMIT 3"));
}

namespace {

void RunWideIntegerCodesKeepGroupingAndDistinct(Database& db,
                                                int64_t cardinality) {
  const std::string name = "IntCodeInput" + std::to_string(cardinality);
  RelationalRun(db, "CREATE TABLE " + name + "(n INT64,k INT64,d DATE)");
  const int64_t rows = cardinality == 300 ? 12000 : cardinality * 3;
  {
    auto setup = db.BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table, setup.GetTable(name));
    for (int64_t i = 0; i < rows; ++i) {
      int64_t key = ((i % cardinality) - (cardinality / 2)) * 1000000001;
      if (i == 0) {
        key = std::numeric_limits<int64_t>::min();
      } else if (i == 1) {
        key = std::numeric_limits<int64_t>::max();
      }
      const Value value = i > 1 && i % 17 == 0 ? Value() : Value(key);
      const Value date =
          i % 19 == 0 ? Value() : Value::DateFromDays((i % 300) - 150);
      ASSERT_SUCCESS(
          table->Insert(setup.txn_, Row({Value(i), value, date})).GetStatus());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }
  RelationalRun(db, "ANALYZE " + name);
  const std::vector<size_t> worker_counts =
      cardinality == 300 ? std::vector<size_t>{1, 2} : std::vector<size_t>{2};
  const std::vector<std::string> predicates =
      cardinality == 300
          ? std::vector<std::string>{"", " WHERE k<>0", " WHERE k>=0",
                                     " WHERE k=9223372036854775807"}
          : std::vector<std::string>{"", " WHERE k<>0"};
  for (const size_t workers : worker_counts) {
    std::atomic<size_t> active{0};
    ScopedQueryParallelismBudget budget(&active, workers);
    for (const std::string& predicate : predicates) {
      std::string actual = "SELECT k,COUNT(*) c FROM ";
      actual += name;
      actual += predicate;
      actual += " GROUP BY k ORDER BY c DESC,k NULLS FIRST LIMIT 19";
      std::string reference = "SELECT MIN(k) AS k,COUNT(*) c FROM ";
      reference += name;
      reference += predicate;
      reference +=
          " GROUP BY CAST(k AS STRING) ORDER BY c DESC,k NULLS FIRST LIMIT "
          "19";
      EXPECT_EQ(RelationalRun(db, actual), RelationalRun(db, reference));
    }
    EXPECT_EQ(
        RelationalRun(db, "SELECT k,d,COUNT(*) c FROM " + name +
                              " GROUP BY k,d ORDER BY c DESC,k NULLS "
                              "FIRST,d NULLS LAST LIMIT 19"),
        RelationalRun(db, "SELECT MIN(k) k,d,COUNT(*) c FROM " + name +
                              " GROUP BY CAST(k AS STRING),d ORDER BY c "
                              "DESC,k NULLS FIRST,d NULLS LAST LIMIT 19"));
    EXPECT_EQ(RelationalRun(db, "SELECT COUNT(DISTINCT k) FROM " + name),
              RelationalRun(
                  db, "SELECT COUNT(DISTINCT CAST(k AS STRING)) FROM " + name));
    std::string distinct_query = "SELECT COUNT(DISTINCT k) FROM ";
    distinct_query += name;
    distinct_query += " WHERE k<>0";
    std::string distinct_reference =
        "SELECT COUNT(DISTINCT CAST(k AS STRING)) FROM ";
    distinct_reference += name;
    distinct_reference += " WHERE k<>0";
    EXPECT_EQ(RelationalRun(db, distinct_query),
              RelationalRun(db, distinct_reference));
    EXPECT_EQ(RelationalRun(db, "SELECT COUNT(DISTINCT d) FROM " + name),
              RelationalRun(
                  db, "SELECT COUNT(DISTINCT CAST(d AS STRING)) FROM " + name));
    EXPECT_EQ(
        RelationalRun(
            db, "SELECT n FROM " + name + " WHERE k<0 AND n<50 ORDER BY n"),
        RelationalRun(db, "SELECT n FROM " + name +
                              " WHERE CAST(k AS STRING) LIKE '-%' AND n<50 "
                              "ORDER BY n"));
    EXPECT_EQ(
        RelationalRun(db, "SELECT d,COUNT(*) c FROM " + name +
                              " GROUP BY d ORDER BY d NULLS LAST LIMIT 11 "
                              "OFFSET 3"),
        RelationalRun(db, "SELECT d,COUNT(*) c FROM " + name +
                              " GROUP BY d,BYTE_LENGTH(CAST(d AS STRING)) "
                              "ORDER BY d NULLS LAST LIMIT 11 OFFSET 3"));
  }
  auto reader = db.BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table, reader.GetTable(name));
  const auto store = table->GetLSTableStore();
  ASSERT_NE(store, nullptr);
  EXPECT_EQ(store->dictionaries[1].wide_code_bytes, cardinality == 300 ? 2 : 4);
  EXPECT_EQ(store->dictionaries[2].wide_code_bytes, 2);
  for (const auto& block : store->blocks) {
    const auto& column = block.columns[1];
    for (size_t row = 0; row < block.row_count; ++row) {
      if (!column.IsNull(row)) {
        EXPECT_EQ(
            store->dictionaries[1].int_entries[column.DictionaryCodeAt(row)],
            column.int_cells[row]);
      }
    }
  }
  ASSERT_SUCCESS(reader.PreCommit());
}

}  // namespace

TEST_F(RelationalRegressionTest, WideIntegerCodesKeepGroupingAndDistinctSmall) {
  RunWideIntegerCodesKeepGroupingAndDistinct(*rs_, 300);
}

TEST_F(RelationalRegressionTest, WideIntegerCodesKeepGroupingAndDistinctLarge) {
  RunWideIntegerCodesKeepGroupingAndDistinct(*rs_, 65536);
}

TEST_F(RelationalRegressionTest, DateStringFiltersCompileOnce) {
  const Schema schema("input", {Column("d", ValueType::kDate)});
  const auto count = std::make_shared<AggregateExpression>(
      AggregationType::kCount, ConstantValueExp(Value(1)));
  const SelectStatement statement({NamedExpression("n", count)}, {}, nullptr);
  for (const std::string literal : {"1970-01-16", "1970-1-16"}) {
    const auto predicate = BinaryExpressionExp(
        ColumnValueExp("d"), BinaryOperation::kGreaterThanEquals,
        ConstantValueExp(Value(std::string(literal))));
    const auto plan = relational_detail::PlanTypedAggregation(
        statement, nullptr, schema, {count.get()}, {predicate});
    ASSERT_TRUE(plan.eligible);
    ASSERT_EQ(plan.filter_compares.size(), 1);
    EXPECT_TRUE(plan.filter_programs.empty());
    EXPECT_EQ(plan.filter_compares.front().int_constant, 15);
  }
  for (const std::string literal : {"1970-02-30", "1970-01-16suffix", ""}) {
    EXPECT_FALSE(relational_detail::TryCompileTypedFilterCompare(
        BinaryExpressionExp(ColumnValueExp("d"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(std::string(literal)))),
        schema, true));
  }
}

TEST_F(RelationalRegressionTest,
       IntegerMembershipPreservesSnapshotAndCandidates) {
  RelationalRun(*rs_, "CREATE TABLE MembershipInput(k INT64,v INT64)");
  {
    auto setup = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                          setup.GetTable("MembershipInput"));
    for (int64_t i = 0; i < 40000; ++i) {
      const Value key = i % 29 == 0 ? Value() : Value((i % 10003) * 3);
      ASSERT_SUCCESS(
          table->Insert(setup.txn_, Row({key, Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(table
                       ->Insert(setup.txn_,
                                Row({Value(std::numeric_limits<int64_t>::min()),
                                     Value(-2)}))
                       .GetStatus());
    ASSERT_SUCCESS(table
                       ->Insert(setup.txn_,
                                Row({Value(std::numeric_limits<int64_t>::max()),
                                     Value(-1)}))
                       .GetStatus());
    ASSERT_SUCCESS(setup.PreCommit());
  }
  RelationalRun(*rs_, "ANALYZE MembershipInput");
  for (int64_t target = 0; target < 20; ++target) {
    const std::string value = std::to_string(target);
    std::vector<Row> expected;
    expected.reserve(40000);
    for (int64_t i = 0; i < 40000; ++i) {
      if (i % 29 != 0 && (i % 10003) * 3 == target) {
        expected.emplace_back(std::vector<Value>{Value(target), Value(i)});
      }
    }
    const std::string sql = "SELECT k,v FROM MembershipInput WHERE k=" + value;
    EXPECT_EQ(RelationalRun(*rs_, sql + " ORDER BY v"), expected);
  }
  auto old = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                        old.GetTable("MembershipInput"));
  const auto store = table->GetLSTableStore();
  ASSERT_NE(store, nullptr);
  EXPECT_TRUE(store->MayContainInteger(0, std::numeric_limits<int64_t>::min()));
  EXPECT_TRUE(store->MayContainInteger(0, std::numeric_limits<int64_t>::max()));
  int64_t absent = 1;
  while (store->MayContainInteger(0, absent)) {
    absent += 3;
    ASSERT_LT(absent, 30000);
  }
  const std::string literal = std::to_string(absent);
  std::string insert = "INSERT INTO MembershipInput VALUES (" + literal;
  insert += ",-3)";
  RelationalRun(*rs_, insert);
  const std::string sql = "SELECT v FROM MembershipInput WHERE k=" + literal;
  SqlEngine engine(*rs_);
  ASSIGN_OR_ASSERT_FAIL(QueryResult, result, engine.Execute(old, sql));
  EXPECT_TRUE(result.Collect().empty());
  ASSERT_SUCCESS(result.GetStatus());
  EXPECT_EQ(RelationalRun(*rs_, sql), std::vector<Row>{Row({Value(-3)})});
  ASSERT_SUCCESS(old.PreCommit());
}

TEST_F(RelationalRegressionTest,
       DependentDictionaryKeysKeepOrderErrorsAndSnapshots) {
  RelationalRun(*rs_, "CREATE TABLE DictionaryDependent(v INT64,k INT64)");
  {
    auto setup = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                          setup.GetTable("DictionaryDependent"));
    for (int64_t i = 0; i < 90000; ++i) {
      ASSERT_SUCCESS(
          table
              ->Insert(
                  setup.txn_,
                  Row({Value(i % 5),
                       i % 19 == 0 ? Value() : Value((i % 20011) * 10000001)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }
  const auto await_gc = [&] {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (rs_->TransactionStats().version_chains != 0) {
      ASSERT_LT(std::chrono::steady_clock::now(), deadline);
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  };
  await_gc();
  const auto key = ColumnValueExp("k");
  const auto minus = BinaryExpressionExp(key, BinaryOperation::kSubtract,
                                         ConstantValueExp(Value(1)));
  const auto twice = BinaryExpressionExp(key, BinaryOperation::kMultiply,
                                         ConstantValueExp(Value(2)));
  const auto count =
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*"));
  SelectStatement statement(
      {NamedExpression("k", key), NamedExpression("d", minus),
       NamedExpression("e", twice), NamedExpression("c", count)},
      {}, nullptr);
  SelectSource source;
  source.table = "DictionaryDependent";
  statement.SetSources({source});
  statement.SetGroupBy({twice, key, minus});
  statement.SetOrderBy({{minus, false, true}, {count, false, std::nullopt}});
  statement.SetLimit(11);
  statement.SetOffset(3);
  for (const size_t workers : {size_t{1}, size_t{2}, size_t{8}}) {
    std::atomic<size_t> active{0};
    ScopedQueryParallelismBudget budget(&active, workers);
    auto context = rs_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                          context.GetTable("DictionaryDependent"));
    const auto store = GetOrBuildLSTableStore(context.txn_, *table, true);
    ASSERT_NE(store, nullptr);
    ASSERT_EQ(store->dictionaries[1].wide_code_bytes, 2);
    relational_detail::ExecutionRuntime runtime;
    context.set_execution_runtime(&runtime);
    ASSIGN_OR_ASSERT_FAIL(
        relational_detail::Relation, result,
        relational_detail::ExecuteQuery(context, statement, nullptr, {}));
    EXPECT_EQ(runtime.typed_parallel_aggregations, 1U);
    EXPECT_EQ(runtime.scan_values_decoded, 0U);
    EXPECT_EQ(result.rows,
              RelationalRun(
                  *rs_,
                  "SELECT k,k-1 d,k*2 e,COUNT(*) c FROM DictionaryDependent "
                  "GROUP BY k*2,k,k-1,CAST(k AS STRING) "
                  "ORDER BY d DESC NULLS FIRST,c DESC LIMIT 11 OFFSET 3",
                  /*force_relational=*/true));
    ASSERT_SUCCESS(context.PreCommit());
    EXPECT_EQ(RelationalRun(*rs_,
                            "SELECT k,((k+3)*7)-k d,COUNT(*) c FROM "
                            "DictionaryDependent GROUP BY k,((k+3)*7)-k "
                            "ORDER BY d DESC NULLS FIRST LIMIT 11 OFFSET 2",
                            /*force_relational=*/true),
              RelationalRun(*rs_,
                            "SELECT k,((k+3)*7)-k d,COUNT(*) c FROM "
                            "DictionaryDependent GROUP BY k,((k+3)*7)-k,"
                            "CAST(k AS STRING) "
                            "ORDER BY d DESC NULLS FIRST LIMIT 11 OFFSET 2",
                            /*force_relational=*/true));
    for (const std::string_view tail :
         {" ORDER BY k-1 NULLS FIRST LIMIT 13 OFFSET 2",
          " ORDER BY c DESC LIMIT 17", " ORDER BY c DESC LIMIT 3 WITH TIES",
          " LIMIT 0"}) {
      for (const std::string_view selected :
           {"k,k-1,COUNT(*) c", "COUNT(*) c"}) {
        const std::string query = "SELECT " + std::string(selected) +
                                  " FROM DictionaryDependent GROUP BY k,k-1";
        EXPECT_EQ(RelationalRun(*rs_, query + std::string(tail),
                                /*force_relational=*/true),
                  RelationalRun(
                      *rs_, query + ",CAST(k AS STRING)" + std::string(tail),
                      /*force_relational=*/true));
      }
    }
  }
  const std::string snapshot_query =
      "SELECT k,k-1,COUNT(*) c FROM DictionaryDependent "
      "GROUP BY k,k-1 ORDER BY c DESC,k NULLS FIRST LIMIT 7";
  const auto expected =
      RelationalRun(*rs_, snapshot_query, /*force_relational=*/true);
  auto old = rs_->BeginReadOnlyContext();
  RelationalRun(*rs_,
                "INSERT INTO DictionaryDependent VALUES "
                "(0,-9223372036854775808)");
  SqlEngine engine(*rs_);
  engine.SetForceRelationalFallback(true);
  ASSIGN_OR_ASSERT_FAIL(QueryResult, old_result,
                        engine.Execute(old, snapshot_query));
  EXPECT_EQ(old_result.Collect(), expected);
  ASSERT_SUCCESS(old_result.GetStatus());
  ASSERT_SUCCESS(old.PreCommit());
  await_gc();
  // Force the fresh dictionary snapshot: the invalid key must still be
  // evaluated even though its count cannot win the LIMIT below.
  {
    auto context = rs_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                          context.GetTable("DictionaryDependent"));
    ASSERT_NE(BuildLSTableStore(context.txn_, *table), nullptr);
    ASSERT_SUCCESS(context.PreCommit());
  }
  const Schema key_schema("", {Column("k", ValueType::kInt64)});
  const auto expected_error = minus->TryEvaluate(
      Row({Value(std::numeric_limits<int64_t>::min())}), key_schema);
  ASSERT_FALSE(expected_error.HasValue());
  for (const std::string_view selected : {"k,k-1,COUNT(*) c", "COUNT(*) c"}) {
    auto context = rs_->BeginReadOnlyContext();
    auto result =
        engine.Execute(context, "SELECT " + std::string(selected) +
                                    " FROM DictionaryDependent GROUP BY k,k-1 "
                                    "ORDER BY c DESC LIMIT 1");
    if (result.HasValue()) {
      result.Value().Drain();
      EXPECT_EQ(result.Value().GetStatus(), expected_error.GetStatus());
    } else {
      EXPECT_EQ(result.GetStatus(), expected_error.GetStatus());
    }
  }
  for (const std::string_view predicate : {"k>0", "k=-1"}) {
    const std::string query =
        "SELECT k,k-1,COUNT(*) c FROM DictionaryDependent WHERE " +
        std::string(predicate) + " GROUP BY k,k-1";
    EXPECT_EQ(RelationalRun(*rs_, query + " ORDER BY c DESC,k LIMIT 7",
                            /*force_relational=*/true),
              RelationalRun(*rs_,
                            query + ",CAST(k AS STRING) "
                                    "ORDER BY c DESC,k LIMIT 7",
                            /*force_relational=*/true));
  }
}

TEST_F(RelationalRegressionTest, DependentIntegerGroupKeysKeepErrorsAndNulls) {
  const auto key = ColumnValueExp("k");
  const auto dependent = BinaryExpressionExp(key, BinaryOperation::kSubtract,
                                             ConstantValueExp(Value(1)));
  auto count = std::make_shared<AggregateExpression>(AggregationType::kCount,
                                                     ColumnValueExp("*"));
  SelectStatement statement(
      {NamedExpression("k", key), NamedExpression("d", dependent),
       NamedExpression("c", count)},
      {}, nullptr);
  statement.SetGroupBy({dependent, key});
  const Schema schema("input", {Column("k", ValueType::kInt64)});
  const auto plan = relational_detail::PlanTypedAggregation(
      statement, nullptr, schema, {count.get()}, {});
  ASSERT_TRUE(plan.eligible);
  ASSERT_EQ(plan.key_offsets.size(), 1U);
  ASSERT_EQ(plan.dependent_key_programs.size(), 1U);
  ASSERT_EQ(plan.dependent_key_inputs.size(), 1U);
  ASSERT_EQ(plan.emit_items[1].dependent_key, size_t{0});
  Column unsigned_key("k", ValueType::kInt64);
  unsigned_key.SetUnsigned(true);
  EXPECT_FALSE(relational_detail::PlanTypedAggregation(
                   statement, nullptr, Schema("input", {unsigned_key}),
                   {count.get()}, {})
                   .eligible);
  RelationalRun(*rs_, "CREATE TABLE DependentKeys(k INT64,v INT64)");
  {
    auto setup = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                          setup.GetTable("DependentKeys"));
    for (int64_t i = 0; i < 40000; ++i) {
      ASSERT_SUCCESS(table
                         ->Insert(setup.txn_,
                                  Row({i % 19 == 0 ? Value() : Value(i % 10003),
                                       Value(i % 7)}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }
  RelationalRun(*rs_, "ANALYZE DependentKeys");
  for (const size_t workers : {size_t{1}, size_t{2}}) {
    std::atomic<size_t> active{0};
    ScopedQueryParallelismBudget budget(&active, workers);
    for (const std::string tail :
         {" ORDER BY k", " ORDER BY k-1 DESC LIMIT 17 OFFSET 3",
          " HAVING COUNT(*)>2 ORDER BY k LIMIT 7"}) {
      const std::string base =
          "SELECT k,k-1,k-2,k-3,COUNT(*) FROM DependentKeys "
          "GROUP BY k-2,k,k-1,k-3";
      std::string reference = base + ",CAST(k AS STRING)";
      reference += tail;
      EXPECT_EQ(RelationalRun(*rs_, base + tail),
                RelationalRun(*rs_, reference));
    }
    const std::string multi =
        "SELECT k,v,k+v,COUNT(*) FROM DependentKeys GROUP BY k,v,k+v";
    EXPECT_EQ(RelationalRun(*rs_, multi + " ORDER BY k,v LIMIT 23"),
              RelationalRun(
                  *rs_, multi + ",CAST(k AS STRING) ORDER BY k,v LIMIT 23"));
  }
  RelationalRun(*rs_,
                "INSERT INTO DependentKeys VALUES (-9223372036854775808,0)");
  const auto expected_error = dependent->TryEvaluate(
      Row({Value(std::numeric_limits<int64_t>::min())}), schema);
  ASSERT_FALSE(expected_error.HasValue());
  for (const std::string output : {"k,k-1,COUNT(*) c", "COUNT(*) c"}) {
    auto context = rs_->BeginContext();
    SqlEngine engine(*rs_);
    auto result = engine.Execute(
        context,
        "SELECT " + output +
            " FROM DependentKeys GROUP BY k,k-1 ORDER BY c DESC LIMIT 1");
    if (result.HasValue()) {
      result.Value().Drain();
      EXPECT_EQ(result.Value().GetStatus(), expected_error.GetStatus());
    } else {
      EXPECT_EQ(result.GetStatus(), expected_error.GetStatus());
    }
    EXPECT_EQ(tinylamb::Status::kSuccess, context.Abort());
  }
}

TEST_F(RelationalRegressionTest, UnionAggregateArgumentsKeepPromotionAndOrder) {
  RelationalRun(*rs_, "CREATE TABLE UnionArgumentA(x INT64,y DOUBLE)");
  RelationalRun(*rs_, "CREATE TABLE UnionArgumentB(a INT64,b DOUBLE)");
  RelationalRun(*rs_,
                "INSERT INTO UnionArgumentA VALUES "
                "(1,1e16),(1,1),(1,-1e16),(1,1),(NULL,9),(2,NULL)");
  RelationalRun(*rs_, "INSERT INTO UnionArgumentB VALUES (1,3),(1,3),(2,4)");
  const std::string terms =
      "SELECT x,y FROM UnionArgumentA UNION ALL SELECT a,b FROM UnionArgumentB";
  for (const std::string aggregate : {"SUM", "AVG", "MIN", "MAX"}) {
    const std::string prefix = "SELECT " + aggregate + "(u.x*u.y) FROM (";
    // A derived LIMIT keeps the reference arithmetic above the append.
    EXPECT_EQ(RelationalRun(*rs_, prefix + terms + ") u"),
              RelationalRun(*rs_, prefix + terms + " LIMIT 1000) u"));
    EXPECT_EQ(RelationalRun(*rs_, prefix + terms + " WHERE a<0) u"),
              RelationalRun(*rs_, prefix + terms + " WHERE a<0 LIMIT 1000) u"));
  }
  EXPECT_EQ(RelationalRun(*rs_, "SELECT SUM(x*y) FROM (" + terms + ") u"),
            std::vector<Row>{Row({Value(15.0)})});
  EXPECT_EQ(
      RelationalRun(*rs_,
                    "SELECT AVG(x*y) FROM (SELECT x,y FROM UnionArgumentA "
                    "WHERE x<0 UNION ALL SELECT a,b FROM UnionArgumentB "
                    "WHERE a<0) u"),
      std::vector<Row>{Row({Value()})});
  // Promotion must precede multiplication: doing INT64 arithmetic in the
  // first branch would overflow, while the original UNION produces DOUBLE.
  RelationalRun(*rs_, "CREATE TABLE UnionArgumentInt(a INT64,b INT64)");
  RelationalRun(*rs_, "CREATE TABLE UnionArgumentDouble(a DOUBLE,b INT64)");
  RelationalRun(*rs_,
                "INSERT INTO UnionArgumentInt VALUES (9223372036854775807,2)");
  RelationalRun(*rs_, "INSERT INTO UnionArgumentDouble VALUES (1.0,2)");
  const std::string promoted =
      "SELECT a,b FROM UnionArgumentInt UNION ALL "
      "SELECT a,b FROM UnionArgumentDouble";
  const std::vector<Row> promoted_sum{Row({Value(std::ldexp(1.0, 64))})};
  EXPECT_EQ(RelationalRun(*rs_, "SELECT SUM(a*b) FROM (" + promoted + ") u"),
            promoted_sum);
  EXPECT_EQ(RelationalRun(
                *rs_, "SELECT SUM(a*b) FROM (" + promoted + " LIMIT 1000) u"),
            promoted_sum);
  const std::string distinct =
      "SELECT x,y FROM UnionArgumentA UNION DISTINCT SELECT a,b FROM "
      "UnionArgumentB";
  EXPECT_EQ(RelationalRun(*rs_, "SELECT SUM(x*y) FROM (" + distinct + ") u"),
            RelationalRun(
                *rs_, "SELECT SUM(x*y) FROM (" + distinct + " LIMIT 1000) u"));
}

TEST_F(RelationalRegressionTest, ParallelWindowPrefixesKeepArithmeticOrder) {
  auto context = rs_->BeginContext();
  Schema schema("",
                {Column("p", ValueType::kInt64), Column("k", ValueType::kInt64),
                 Column("v", ValueType::kDouble)});
  std::vector<Row> rows;
  rows.reserve(32768);
  const std::array<Value, 8> values{Value(1.0e16), Value(1.0), Value(-1.0e16),
                                    Value(1.0),    Value(),    Value(-0.0),
                                    Value(0.0),    Value(2.5)};
  for (size_t i = 0; i < 32768; ++i) {
    rows.emplace_back(std::vector<Value>{Value(i % 64), Value((i / 64) / 2),
                                         values[(i / 64) % values.size()]});
  }
  for (const std::string function : {"SUM", "AVG", "MIN", "MAX", "COUNT"}) {
    for (const bool whole : {false, true}) {
      for (const WindowFrameUnit unit :
           {WindowFrameUnit::kRows, WindowFrameUnit::kRange}) {
        WindowFunctionCallExpression window;
        window.function = function;
        window.args = {ColumnValueExp("v")};
        window.partition_by = {ColumnValueExp("p")};
        if (!whole) {
          window.order_by = {{ColumnValueExp("k"), true, false}};
          window.has_frame = true;
          window.frame_unit = unit;
          window.frame_start.type = WindowFrameBoundType::kUnboundedPreceding;
          window.frame_end.type = WindowFrameBoundType::kCurrentRow;
        }
        std::vector<Value> reference;
        for (const size_t workers : {size_t{1}, size_t{2}}) {
          std::atomic<size_t> active{0};
          ScopedQueryParallelismBudget budget(&active, workers);
          std::vector<Value> output;
          ASSERT_SUCCESS(relational_detail::ComputeOneWindow(
              context, window, rows, schema, nullptr, {}, &output));
          if (workers == 1) {
            reference = std::move(output);
          } else {
            EXPECT_EQ(output, reference) << function << ' ' << whole;
          }
        }
      }
    }
  }
  // Parallel workers must propagate the same checked integer prefix error.
  for (auto& row : rows) {
    row.values_[2] = Value(1);
  }
  rows.front().values_[2] = Value(INT64_MAX);
  WindowFunctionCallExpression window;
  window.function = "SUM";
  window.args = {ColumnValueExp("v")};
  window.partition_by = {ColumnValueExp("p")};
  for (const size_t workers : {size_t{1}, size_t{2}}) {
    std::atomic<size_t> active{0};
    ScopedQueryParallelismBudget budget(&active, workers);
    std::vector<Value> output;
    EXPECT_EQ(relational_detail::ComputeOneWindow(context, window, rows, schema,
                                                  nullptr, {}, &output),
              Status::kIsInfinity);
  }
}

TEST_F(RelationalRegressionTest, GroupedLeftInputsKeepMultiplicityAndLimits) {
  RelationalRun(*rs_, "CREATE TABLE DomainLeft(id INT64,a INT64,b INT64)");
  RelationalRun(*rs_,
                "INSERT INTO DomainLeft VALUES "
                "(1,1,10),(1,1,10),(2,1,10),(3,NULL,10),(4,9,99),(5,2,20)");
  RelationalRun(*rs_,
                "CREATE TABLE DomainRight(a INT64,b INT64,v INT64,"
                "__TINYlamb_group_domain0 INT64)");
  RelationalRun(*rs_,
                "INSERT INTO DomainRight VALUES "
                "(1,10,2,0),(1,10,3,0),(1,99,999,0),(2,20,NULL,0),"
                "(8,80,7,0),(NULL,10,4,0)");
  const auto query = [](std::string_view barrier) {
    const std::string body =
        "SELECT a,b,SUM(v+__TINYlamb_group_domain0) s FROM DomainRight "
        "GROUP BY a,b " +
        std::string(barrier);
    return "SELECT p.id,p.a,p.b,r.s,t.s FROM "
           "(SELECT id,a,b,COUNT(*) n FROM DomainLeft GROUP BY id,a,b) p "
           "LEFT JOIN (" +
           body +
           ") r ON p.a=r.a AND p.b=r.b "
           "LEFT JOIN (" +
           body + ") t ON p.a=t.a AND p.b=t.b ORDER BY p.id";
  };
  const auto rows = RelationalRun(*rs_, query(""));
  EXPECT_EQ(rows, RelationalRun(*rs_, query("HAVING COUNT(*)>=0")));
  EXPECT_EQ(rows,
            std::vector<Row>(
                {Row({Value(1), Value(1), Value(10), Value(5), Value(5)}),
                 Row({Value(2), Value(1), Value(10), Value(5), Value(5)}),
                 Row({Value(3), Value(), Value(10), Value(), Value()}),
                 Row({Value(4), Value(9), Value(99), Value(), Value()}),
                 Row({Value(5), Value(2), Value(20), Value(), Value()})}));
  // LIMIT selects an unmatched group before the outer join. It is a barrier
  // even though removing that group first would produce a matching one.
  const auto limited = RelationalRun(*rs_, query("ORDER BY b DESC,a LIMIT 1"));
  ASSERT_EQ(limited.size(), 5U);
  for (const auto& row : limited) {
    EXPECT_TRUE(row[3].IsNull());
    EXPECT_TRUE(row[4].IsNull());
  }
  const std::string bare_join =
      "SELECT id,pa,pb,s FROM "
      "(SELECT id,a pa,b pb,COUNT(*) n FROM DomainLeft GROUP BY id,a,b) p "
      "LEFT JOIN (SELECT a ra,b rb,SUM(v) s FROM DomainRight GROUP BY a,b) r ";
  const auto bare =
      RelationalRun(*rs_, bare_join + "ON pa=ra AND pb=rb ORDER BY id");
  EXPECT_EQ(bare,
            RelationalRun(
                *rs_, bare_join + "ON p.pa=r.ra AND p.pb=r.rb ORDER BY p.id"));
  ASSERT_EQ(bare.size(), 5U);
  EXPECT_EQ(bare[0][3], Value(5));
  EXPECT_EQ(bare[1][3], Value(5));
}

TEST_F(RelationalRegressionTest,
       OwnedProjectionPreservesReorderingAndDuplicates) {
  RelationalRun(*rs_,
                "CREATE TABLE OwnedProjection (k INT64, s STRING, v INT64)");
  RelationalRun(*rs_,
                "INSERT INTO OwnedProjection VALUES "
                "(1, 'long string payload for ownership transfer', 9), "
                "(2, NULL, 8)");
  const auto reordered =
      RelationalRun(*rs_,
                    "WITH c AS (SELECT v, s, k FROM OwnedProjection LIMIT 10) "
                    "SELECT k, s, v FROM c ORDER BY k");
  ASSERT_EQ(reordered.size(), 2U);
  EXPECT_EQ(reordered[0],
            Row({Value(1), Value("long string payload for ownership transfer"),
                 Value(9)}));
  EXPECT_EQ(reordered[1], Row({Value(2), Value(), Value(8)}));
  const auto duplicate = RelationalRun(
      *rs_,
      "WITH c AS (SELECT s, k, s AS t FROM OwnedProjection LIMIT 10) "
      "SELECT k, s, t FROM c ORDER BY k");
  ASSERT_EQ(duplicate.size(), 2U);
  EXPECT_EQ(duplicate[0][1], duplicate[0][2]);
  EXPECT_EQ(duplicate[0][1], reordered[0][1]);
  EXPECT_TRUE(duplicate[1][1].IsNull());
  EXPECT_TRUE(duplicate[1][2].IsNull());
  const auto narrowed = RelationalRun(
      *rs_,
      "SELECT * FROM (SELECT v FROM OwnedProjection LIMIT 10) c ORDER BY v");
  ASSERT_EQ(narrowed.size(), 2U);
  EXPECT_EQ(narrowed[0], Row({Value(8)}));
  EXPECT_EQ(narrowed[1], Row({Value(9)}));
}

TEST_F(RelationalRegressionTest, BoundedProjectionSelectsPositionsBeforeRows) {
  const std::string from =
      " FROM (SELECT 3 AS k,'b' AS s UNION ALL SELECT 1,'a' "
      "UNION ALL SELECT 2,NULL UNION ALL SELECT 4,'a' "
      "UNION ALL SELECT 5,'z' UNION ALL SELECT 6,'b') t ";
  const std::vector<std::string> queries{
      "SELECT *" + from + "ORDER BY s DESC NULLS LAST,k ASC",
      "SELECT s AS k,k AS s,k AS duplicate" + from +
          "ORDER BY k DESC NULLS LAST,t.k ASC",
      "SELECT s,k,s AS duplicate" + from + "ORDER BY 1 NULLS FIRST,2 DESC",
      "SELECT s" + from + "ORDER BY t.k DESC",
      "SELECT s,k" + from + "ORDER BY s COLLATE 'und:ci',k DESC"};
  for (const auto& query : queries) {
    SCOPED_TRACE(query);
    const auto all = RelationalRun(*rs_, query);
    ASSERT_EQ(all.size(), 6U);
    EXPECT_EQ(RelationalRun(*rs_, query + " LIMIT 3 OFFSET 1"),
              std::vector<Row>(all.begin() + 1, all.begin() + 4));
    EXPECT_EQ(RelationalRun(*rs_, query + " LIMIT 20"), all);
    EXPECT_TRUE(RelationalRun(*rs_, query + " LIMIT 0").empty());
    EXPECT_TRUE(RelationalRun(*rs_, query + " LIMIT 3 OFFSET 20").empty());
  }
}

TEST_F(RelationalRegressionTest, BoundRoundProjectionKeepsNullsAndPrecision) {
  EXPECT_EQ(
      RelationalRun(*rs_, R"sql(
    SELECT ROUND(x / 2.0, p) FROM (
      SELECT 15 AS x, 0 AS p UNION ALL SELECT -15,0
      UNION ALL SELECT NULL,0 UNION ALL SELECT 15,NULL
      UNION ALL SELECT 15,1
    ) t
  )sql"),
      std::vector<Row>({Row({Value(8.0)}), Row({Value(-8.0)}), Row({Value()}),
                        Row({Value()}), Row({Value(7.5)})}));
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT ROUND(k, -9223372036854775807-1)
    FROM (SELECT k FROM SmallKeys LIMIT 1) t
  )sql"),
            std::vector<Row>({Row({Value(0)})}));
}

TEST_F(RelationalRegressionTest,
       BoundProjectionReusesBuffersAfterReadingAllInputs) {
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT k+v,k*2,k FROM (
      SELECT k,v,k AS extra FROM AggTable WHERE k=2 LIMIT 2
    ) t
  )sql"),
            std::vector<Row>({Row({Value(3), Value(4), Value(2)}),
                              Row({Value(3), Value(4), Value(2)})}));
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT COALESCE(a,b),a,a FROM (
      SELECT CAST(NULL AS STRING) AS a,'payload' AS b,0 AS spare
      UNION ALL SELECT 'second','unused',0
    ) t
  )sql"),
            std::vector<Row>(
                {Row({Value("payload"), Value(), Value()}),
                 Row({Value("second"), Value("second"), Value("second")})}));
  auto context = rs_->BeginContext();
  SqlEngine engine(*rs_);
  auto prepared = engine.Prepare(context, R"sql(
    SELECT k/(v-v),k FROM (SELECT k,v FROM AggTable LIMIT 1) t
  )sql");
  ASSERT_TRUE(prepared.HasValue());
  Row row;
  while (prepared.Value()->Next(&row, nullptr)) {
  }
  EXPECT_EQ(prepared.Value()->GetStatus(), Status::kIsInfinity);
  EXPECT_EQ(tinylamb::Status::kSuccess, context.Abort());
}

TEST_F(RelationalRegressionTest, NumericProjectionAccountsForLateTextValues) {
  auto context = rs_->BeginContext();
  for (const bool text : {false, true}) {
    relational_detail::Relation input;
    input.schema = Schema(
        "", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
             Column("s1", ValueType::kInt64), Column("s2", ValueType::kInt64),
             Column("s3", ValueType::kInt64)});
    input.AddRow(Row({Value(1), Value(), Value(), Value(), Value()}));
    input.AddRow(Row({Value(2), Value(), Value(), Value(), Value()}));
    const Value fallback = text ? Value(std::string(4096, 'x')) : Value(3);
    input.AddRow(Row({Value(), fallback, Value(), Value(), Value()}));
    input.AddRow(Row({Value(4), Value(), Value(), Value(), Value()}));
    const size_t original_charge = input.charged_bytes_;
    SelectStatement statement(
        {NamedExpression(
             "v", FunctionCallExp("coalesce",
                                  {ColumnValueExp("a"), ColumnValueExp("b")})),
         NamedExpression("a", ColumnValueExp("a"))},
        {}, nullptr);
    auto result = relational_detail::FinishQuery(
        context, statement, std::move(input), nullptr, {}, false);
    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    EXPECT_EQ(result.Value().rows,
              std::vector<Row>(
                  {Row({Value(1), Value(1)}), Row({Value(2), Value(2)}),
                   Row({fallback, Value()}), Row({Value(4), Value(4)})}));
    if (!text) {
      EXPECT_EQ(result.Value().charged_bytes_, original_charge);
    } else {
      size_t expected_charge = 0;
      for (const auto& row : result.Value().rows) {
        expected_charge += EstimateRowBytes(row);
      }
      EXPECT_EQ(result.Value().charged_bytes_, expected_charge);
    }
  }
}

TEST_F(RelationalRegressionTest, SharedGroupedCteResolvesQualifiedGroupKeys) {
  const std::string sql = R"sql(
    WITH c AS (SELECT a.k AS key, SUM(a.v) AS n FROM AggTable a GROUP BY k)
    SELECT SUM(x.n+y.n) FROM c x,c y WHERE x.key=1 AND y.key=2
  )sql";
  EXPECT_EQ(RelationalRun(*rs_, sql), std::vector<Row>({Row({Value(40)})}));
  const std::string profile = ExplainAnalyze(*rs_, sql);
  EXPECT_NE(profile.find("input_rows=40"), std::string::npos) << profile;
}

TEST_F(RelationalRegressionTest, SharedGroupedCteWrapperKeepsDomainsAndLimits) {
  const std::string body =
      "SELECT key,n FROM (SELECT k AS key, SUM(v) AS n FROM AggTable "
      "GROUP BY k) g WHERE n > 0";
  const std::string consumers =
      " SELECT SUM(x.n+y.n) FROM c x,c y WHERE x.key=1 AND y.key=2";
  EXPECT_EQ(RelationalRun(*rs_, "WITH c AS (" + body + ")" + consumers),
            std::vector<Row>({Row({Value(40)})}));
  // A LIMIT applies before the outer restriction, even when the projected
  // columns themselves are direct group keys.
  EXPECT_EQ(RelationalRun(*rs_, "WITH c AS (" + body +
                                    " ORDER BY key DESC LIMIT 2)" + consumers),
            std::vector<Row>({Row({Value()})}));
  EXPECT_EQ(RelationalRun(*rs_, "WITH c AS (" + body + R"sql(
    ) SELECT SUM(x.n+y.n) FROM c x,c y WHERE x.key=1
  )sql"),
            std::vector<Row>({Row({Value(400)})}));
}

TEST_F(RelationalRegressionTest, DerivedGroupFiltersRespectWindowAndRollup) {
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT g.key,g.n FROM (
      SELECT a.k AS key,SUM(a.v) AS n FROM AggTable a,SmallKeys d
      WHERE a.k=d.k GROUP BY a.k
    ) g WHERE (g.key=1 OR g.key=2) AND g.n>10 ORDER BY g.key
  )sql"),
            std::vector<Row>(
                {Row({Value(1), Value(20)}), Row({Value(2), Value(20)})}));
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT g.n FROM (
      SELECT k AS key,SUM(v) AS n FROM AggTable GROUP BY ROLLUP(k)
    ) g WHERE g.key IS NULL
  )sql"),
            std::vector<Row>({Row({Value(200)})}));
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT g.running FROM (
      SELECT k AS key,SUM(SUM(v)) OVER (ORDER BY k
          ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running
      FROM AggTable GROUP BY k
    ) g WHERE g.key=2
  )sql"),
            std::vector<Row>({Row({Value(60)})}));
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT g.n FROM (
      SELECT k AS key,SUM(v) AS n FROM AggTable GROUP BY k ORDER BY k LIMIT 1
    ) g WHERE g.key=2
  )sql"),
            std::vector<Row>());
}

TEST_F(RelationalRegressionTest,
       UnionJoinProjectionFiltersKeepOwnersAndWindows) {
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT key,SUM(v) FROM (
      SELECT a.k AS key,d.k AS v FROM AggTable a
      LEFT JOIN SmallKeys d ON a.k=d.k
      UNION DISTINCT
      SELECT a.k AS key,d.k AS v FROM AggTable a
      LEFT JOIN SmallKeys d ON a.k=d.k
    ) u WHERE key=2 GROUP BY key
  )sql"),
            std::vector<Row>({Row({Value(2), Value(2)})}));
  // The selected key belongs to the second source, not the first one.
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT key,COUNT(*) FROM (
      SELECT d.k AS key,a.v AS v FROM AggTable a
      LEFT JOIN SmallKeys d ON a.k=d.k
      UNION ALL
      SELECT d.k AS key,a.v AS v FROM AggTable a
      LEFT JOIN SmallKeys d ON a.k=d.k
    ) u WHERE key=2 GROUP BY key
  )sql"),
            std::vector<Row>({Row({Value(2), Value(40)})}));
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT COUNT(*) FROM (
      SELECT d.k AS key,a.v AS v FROM AggTable a
      LEFT JOIN SmallKeys d ON a.k=d.k
      UNION ALL
      SELECT d.k AS key,a.v AS v FROM AggTable a
      LEFT JOIN SmallKeys d ON a.k=d.k
    ) u WHERE key IS NULL
  )sql"),
            std::vector<Row>({Row({Value(240)})}));
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT rn FROM (
      SELECT k,ROW_NUMBER() OVER (ORDER BY k) AS rn FROM SmallKeys
    ) u WHERE k=3
  )sql"),
            std::vector<Row>({Row({Value(3)})}));
}

TEST_F(RelationalRegressionTest,
       SharedGroupedDerivedCtePreservesUnionAndLimit) {
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    WITH c AS (SELECT key, SUM(v) AS n FROM
      (SELECT k AS key, v FROM AggTable
       UNION DISTINCT SELECT k AS other,1 AS v FROM SmallKeys) u GROUP BY key)
    SELECT a.key,b.key,a.n,b.n FROM c a,c b WHERE a.key=1 AND b.key=2
  )sql"),
            std::vector<Row>({Row({Value(1), Value(2), Value(1), Value(1)})}));
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    WITH c AS (SELECT key, SUM(v) AS n FROM
      (SELECT k AS key, v FROM AggTable ORDER BY k LIMIT 1) u GROUP BY key)
    SELECT COUNT(*) FROM c a,c b WHERE a.key=1 AND b.key=2
  )sql"),
            std::vector<Row>({Row({Value(0)})}));
}

TEST_F(RelationalRegressionTest, SharedGroupingInputPreservesSetsAndFilters) {
  const std::string sql = R"sql(
    SELECT a.k, b.k AS other, SUM(a.v) AS n FROM AggTable a, SmallKeys b
    WHERE a.k=b.k AND a.k<=2
    GROUP BY ROLLUP(a.k,b.k) ORDER BY a.k NULLS FIRST, other NULLS FIRST
  )sql";
  EXPECT_EQ(RelationalRun(*rs_, sql),
            std::vector<Row>({Row({Value(), Value(), Value(40)}),
                              Row({Value(1), Value(), Value(20)}),
                              Row({Value(1), Value(1), Value(20)}),
                              Row({Value(2), Value(), Value(20)}),
                              Row({Value(2), Value(2), Value(20)})}));
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT a.k,b.k,SUM(a.v),COUNT(*) FROM AggTable a, SmallKeys b
    WHERE a.k=b.k AND a.k=99 GROUP BY ROLLUP(a.k,b.k)
  )sql"),
            std::vector<Row>({Row({Value(), Value(), Value(), Value(0)})}));
  EXPECT_EQ(
      RelationalRun(*rs_, R"sql(
    SELECT k, SUM(v) FROM AggTable WHERE k=1 GROUP BY k
    UNION ALL SELECT k,SUM(v) FROM AggTable WHERE k=2 GROUP BY k
    UNION ALL SELECT k,SUM(v) FROM AggTable WHERE k=3 GROUP BY k
    ORDER BY k
  )sql"),
      std::vector<Row>({Row({Value(1), Value(20)}), Row({Value(2), Value(20)}),
                        Row({Value(3), Value(20)})}));
}

TEST_F(RelationalRegressionTest,
       SharedGroupingWindowsAndMembershipKeepSemantics) {
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT k,v,SUM(v),RANK() OVER (PARTITION BY GROUPING(k)+GROUPING(v)
                                    ORDER BY SUM(v) DESC)
    FROM AggTable WHERE k IN (
      SELECT key FROM (SELECT k AS key, RANK() OVER (ORDER BY k) AS r
                       FROM SmallKeys) d WHERE r<=2)
    GROUP BY ROLLUP(k,v) ORDER BY k NULLS FIRST,v NULLS FIRST
  )sql"),
            std::vector<Row>({Row({Value(), Value(), Value(40), Value(1)}),
                              Row({Value(1), Value(), Value(20), Value(1)}),
                              Row({Value(1), Value(1), Value(20), Value(1)}),
                              Row({Value(2), Value(), Value(20), Value(1)}),
                              Row({Value(2), Value(1), Value(20), Value(1)})}));
}

TEST_F(RelationalRegressionTest, UnionTransferPreservesTypeCoercionAndNulls) {
  EXPECT_EQ(
      RelationalRun(*rs_,
                    "SELECT 1 AS n UNION ALL SELECT 2.5 UNION ALL SELECT NULL "
                    "ORDER BY n NULLS LAST"),
      std::vector<Row>({Row({Value(1.0)}), Row({Value(2.5)}), Row({Value()})}));
  EXPECT_EQ(
      RelationalRun(*rs_,
                    "SELECT NULL AS n UNION ALL SELECT 2 UNION ALL SELECT 2 "
                    "ORDER BY n NULLS FIRST"),
      std::vector<Row>({Row({Value()}), Row({Value(2)}), Row({Value(2)})}));
}

TEST_F(RelationalRegressionTest, ParallelRelationCleanupKeepsOwnersAndCharges) {
  const Value retained(std::string(128, 'x'));
  const size_t initial = QueryMemoryBudget::Global().Used();
  const auto fill = [&](relational_detail::Relation& relation) {
    relation.rows.reserve(65536);
    for (int64_t i = 0; i < 65536; ++i) {
      relation.AddRow(Row({Value(i), retained}));
    }
  };
  for (const size_t workers : {size_t{1}, size_t{4}}) {
    std::atomic<size_t> active{0};
    ScopedQueryParallelismBudget budget(&active, workers);
    {
      relational_detail::Relation relation;
      fill(relation);
      ASSERT_GT(QueryMemoryBudget::Global().Used(), initial);
      relation.ResetContents();
      EXPECT_TRUE(relation.rows.empty());
      EXPECT_EQ(QueryMemoryBudget::Global().Used(), initial);
      fill(relation);
      relation = relational_detail::Relation();
      EXPECT_TRUE(relation.rows.empty());
      EXPECT_EQ(QueryMemoryBudget::Global().Used(), initial);
      fill(relation);
    }
    EXPECT_EQ(QueryMemoryBudget::Global().Used(), initial);
    // A worker may destroy its own intermediate; nested cleanup must not
    // wait for the helper team that is already running this outer batch.
    ASSERT_SUCCESS(RunParallelTasks(2, [&](size_t) {
      relational_detail::Relation relation;
      fill(relation);
    }));
    EXPECT_EQ(QueryMemoryBudget::Global().Used(), initial);
    EXPECT_EQ(retained, Value(std::string(128, 'x')));
  }
}

TEST_F(RelationalRegressionTest, ParallelUnionTransferPromotesAcrossShards) {
  RelationalRun(*rs_, "CREATE TABLE UnionParallel(x INT64)");
  {
    auto setup = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                          setup.GetTable("UnionParallel"));
    for (int64_t i = 0; i < 65536; ++i) {
      ASSERT_SUCCESS(
          table->Insert(setup.txn_, Row({i % 31 == 0 ? Value() : Value(i)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }
  for (const std::string tail :
       {" UNION ALL SELECT 0.5", " UNION ALL SELECT NULL",
        " UNION DISTINCT SELECT 0.5"}) {
    std::vector<Row> reference;
    for (const size_t workers : {size_t{1}, size_t{4}}) {
      std::atomic<size_t> active{0};
      ScopedQueryParallelismBudget budget(&active, workers);
      auto rows = RelationalRun(*rs_, "SELECT x FROM UnionParallel" + tail +
                                          " ORDER BY x NULLS FIRST");
      if (workers == 1) {
        reference = std::move(rows);
      } else {
        EXPECT_EQ(rows, reference);
      }
    }
  }
}

TEST_F(RelationalRegressionTest, BoundProjectionPreservesDynamicTypesAndScope) {
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT k, COALESCE(v, 0), CASE WHEN k=1 THEN v ELSE k+2 END
    FROM (SELECT 1 AS k, 1.5 AS v UNION ALL SELECT 2,NULL
          UNION ALL SELECT 3,4.5) source ORDER BY k
  )sql"),
            std::vector<Row>({Row({Value(1), Value(1.5), Value(1.5)}),
                              Row({Value(2), Value(0.0), Value(4.0)}),
                              Row({Value(3), Value(4.5), Value(5.0)})}));
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT k,a.k AS ak,b.k AS bk FROM (SELECT 1 AS k UNION ALL SELECT 2) a
    FULL JOIN (SELECT 2 AS k UNION ALL SELECT 3) b USING(k)
    ORDER BY k
  )sql"),
            std::vector<Row>({Row({Value(1), Value(1), Value()}),
                              Row({Value(2), Value(2), Value(2)}),
                              Row({Value(3), Value(), Value(3)})}));
}

TEST_F(RelationalRegressionTest,
       DistinctSetOperationsGroupEveryInputAndKeepAllMultiplicity) {
  for (const auto kind :
       {SetOperationKind::kIntersect, SetOperationKind::kExcept,
        SetOperationKind::kUnion, SetOperationKind::kIntersectAll,
        SetOperationKind::kExceptAll, SetOperationKind::kUnionAll}) {
    auto context = rs_->BeginContext();
    relational_detail::ExecutionRuntime runtime;
    context.set_execution_runtime(&runtime);
    const auto ak = ColumnValueExp(ColumnName("a", "k"));
    const auto dk = ColumnValueExp(ColumnName("d", "k"));
    SelectStatement leaf({NamedExpression("ak", ak), NamedExpression("dk", dk)},
                         {},
                         BinaryExpressionExp(ak, BinaryOperation::kEquals, dk));
    SelectSource fact;
    fact.table = "AggTable";
    fact.alias = "a";
    SelectSource dim;
    dim.table = "SmallKeys";
    dim.alias = "d";
    leaf.SetSources({fact, dim});
    SelectStatement statement(leaf);
    auto tree = std::make_shared<SetOperationTree>();
    tree->first = std::make_shared<SelectStatement>(leaf);
    for (size_t i = 0; i < 2; ++i) {
      auto branch = std::make_shared<SelectStatement>(leaf);
      statement.AddSetOperation(kind, branch);
      tree->branches.push_back(branch);
      tree->kinds.push_back(kind);
    }
    statement.SetSetOperationTree(tree);
    ASSIGN_OR_ASSERT_FAIL(
        relational_detail::Relation, result,
        relational_detail::ExecuteQuery(context, statement, nullptr, {}));
    const bool distinct = kind == SetOperationKind::kIntersect ||
                          kind == SetOperationKind::kExcept ||
                          kind == SetOperationKind::kUnion;
    const size_t expected = (kind == SetOperationKind::kExcept ||
                             kind == SetOperationKind::kExceptAll)
                                ? 0
                            : kind == SetOperationKind::kUnionAll     ? 240
                            : kind == SetOperationKind::kIntersectAll ? 80
                                                                      : 4;
    EXPECT_EQ(result.TotalRows(), expected);
    EXPECT_EQ(runtime.grouped_join_fusions, distinct ? 3U : 0U);
    EXPECT_EQ(context.PreCommit(), Status::kSuccess);
  }
}

TEST_F(RelationalRegressionTest, DistinctIntersectionFusesJoinGroups) {
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT a.k FROM AggTable a,KeyTable d WHERE a.k=d.k
    INTERSECT DISTINCT
    SELECT a.k FROM AggTable a,SmallKeys d WHERE a.k=d.k
    INTERSECT DISTINCT
    SELECT a.k FROM AggTable a,SmallKeys d WHERE a.k=d.k AND d.k<3
    ORDER BY k
  )sql"),
            std::vector<Row>({Row({Value(1)}), Row({Value(2)})}));
  // ALL still carries multiplicity; a branch LIMIT is applied before set
  // membership, and LEFT null extension must survive grouping-only fusion.
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT COUNT(*) FROM (
      SELECT a.k FROM AggTable a,SmallKeys d WHERE a.k=d.k
      INTERSECT ALL SELECT a.k FROM AggTable a,SmallKeys d WHERE a.k=d.k
    ) t
  )sql"),
            std::vector<Row>({Row({Value(80)})}));
  EXPECT_EQ(
      RelationalRun(*rs_, R"sql(
    SELECT a.k,d.k AS dk FROM AggTable a LEFT JOIN SmallKeys d ON a.k=d.k
    GROUP BY a.k,d.k ORDER BY a.k LIMIT 2
  )sql"),
      std::vector<Row>({Row({Value(0), Value()}), Row({Value(1), Value(1)})}));
}

TEST_F(RelationalRegressionTest, ResidentSetOperationsPreserveMultiplicities) {
  const std::string left =
      "(SELECT 1.0 AS n UNION ALL SELECT 1.0 UNION ALL SELECT 2.0 "
      "UNION ALL SELECT NULL UNION ALL SELECT NULL)";
  const std::string right =
      "(SELECT 1 AS n UNION ALL SELECT 3 UNION ALL SELECT NULL)";
  for (const auto& [operation, expected] :
       std::vector<std::pair<std::string, std::vector<Row>>>{
           {" UNION DISTINCT ",
            {Row({Value()}), Row({Value(1.0)}), Row({Value(2.0)}),
             Row({Value(3.0)})}},
           {" INTERSECT DISTINCT ", {Row({Value()}), Row({Value(1.0)})}},
           {" INTERSECT ALL ", {Row({Value()}), Row({Value(1.0)})}},
           {" EXCEPT DISTINCT ", {Row({Value(2.0)})}},
           {" EXCEPT ALL ",
            {Row({Value()}), Row({Value(1.0)}), Row({Value(2.0)})}}}) {
    std::string query = left;
    query.append(operation).append(right).append(" ORDER BY n NULLS FIRST");
    EXPECT_EQ(RelationalRun(*rs_, query), expected) << operation;
  }
}

TEST(ResidentSetOperationTest,
     ParallelPartitionsPreserveNullAndDuplicateCounts) {
  using relational_detail::Relation;
  constexpr int64_t kKeys = 6000;
  constexpr int64_t kFirstSharedKey = kKeys / 2;
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  const auto make_input = [&](int64_t first_key, int copies) {
    Relation result;
    result.schema = schema;
    for (int copy = 0; copy < copies; ++copy) {
      for (int64_t i = 0; i < kKeys; ++i) {
        const int64_t key = first_key + ((i * 13) % kKeys);
        result.rows.push_back(Row({Value(key)}));
      }
      result.rows.push_back(Row({Value()}));
    }
    return result;
  };
  const Relation right = make_input(kFirstSharedKey, 2);
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget parallelism(&active, 4);
  struct Case {
    SetOperationKind kind;
    size_t left_only_count;
    size_t shared_count;
  };
  const std::array cases{Case{.kind = SetOperationKind::kIntersect,
                              .left_only_count = 0,
                              .shared_count = 1},
                         Case{.kind = SetOperationKind::kIntersectAll,
                              .left_only_count = 0,
                              .shared_count = 2},
                         Case{.kind = SetOperationKind::kExcept,
                              .left_only_count = 1,
                              .shared_count = 0},
                         Case{.kind = SetOperationKind::kExceptAll,
                              .left_only_count = 7,
                              .shared_count = 5}};

  for (const auto& [kind, left_only_count, shared_count] : cases) {
    SCOPED_TRACE(static_cast<int>(kind));
    Relation left = make_input(0, 7);

    const Status status =
        relational_detail::ReduceResidentRows(left, right, kind);

    ASSERT_SUCCESS(status);
    std::vector<size_t> counts(kKeys + 1);
    for (const Row& row : left.rows) {
      const int64_t key = row[0].IsNull() ? kKeys : row[0].AsInt64();
      ASSERT_GE(key, 0);
      ASSERT_LE(key, kKeys);
      ++counts[static_cast<size_t>(key)];
    }
    std::vector<size_t> expected(kKeys + 1, shared_count);
    std::fill_n(expected.begin(), kFirstSharedKey, left_only_count);
    EXPECT_EQ(counts, expected);
  }
}

TEST(ResidentSetOperationTest, MultiUnionDeduplicatesFullRowsAcrossSlices) {
  using relational_detail::Relation;
  Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  std::array inputs{Relation{}, Relation{}, Relation{}};
  std::vector<Relation*> batch;
  for (int i = 0; i < 3; ++i) {
    std::vector<Row> rows(4096, Row({Value(1), Value()}));
    rows[100] = Row({Value(1), Value(i)});
    rows.back() = Row({Value(2), Value()});
    ASSIGN_OR_ASSERT_FAIL(
        std::shared_ptr<relational_detail::ColumnarTable>, table,
        relational_detail::BuildColumnarTableFromRows(schema, rows));
    inputs[i].schema = schema;
    inputs[i].SetColumnarTable(std::move(table), true);
    batch.push_back(&inputs[i]);
  }

  const bool applied = relational_detail::TryColumnarMultiUnion(batch);

  ASSERT_TRUE(applied);
  ASSERT_SUCCESS(inputs[0].EnsureRowsMaterialized());
  const std::vector<Row> expected{
      Row({Value(1), Value()}), Row({Value(2), Value()}),
      Row({Value(1), Value(0)}), Row({Value(1), Value(1)}),
      Row({Value(1), Value(2)})};
  EXPECT_TRUE(std::ranges::is_permutation(inputs[0].rows, expected));
}

TEST(ResidentSetOperationTest,
     ColumnarSetOperationsMaterializeNullableDoubles) {
  using relational_detail::Relation;
  constexpr int64_t kRows = 5200;
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kDouble)});
  const auto make_row = [](int64_t key) {
    return Row({Value(key), key % 3 == 0
                                ? Value()
                                : Value(static_cast<double>(key) * 0.5)});
  };
  std::vector<Row> rows;
  rows.reserve(kRows);
  for (int64_t key = 0; key < kRows; ++key) {
    rows.push_back(make_row(key));
  }
  ASSIGN_OR_ASSERT_FAIL(
      std::shared_ptr<relational_detail::ColumnarTable>, input,
      relational_detail::BuildColumnarTableFromRows(schema, rows));
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget parallelism(&active, 4);
  for (const auto op :
       {SetOperationKind::kIntersectAll, SetOperationKind::kExceptAll}) {
    SCOPED_TRACE(static_cast<int>(op));
    Relation left, right;
    left.schema = schema;
    right.schema = schema;
    left.SetColumnarTable(input, true);
    const bool intersect = op == SetOperationKind::kIntersectAll;
    if (intersect) {
      right.SetColumnarTable(input, true);
    }

    const bool applied =
        relational_detail::TryColumnarSetOperation(left, right, op);

    ASSERT_TRUE(applied);
    ASSERT_TRUE(left.HasColumnarOnly());
    ASSERT_SUCCESS(left.EnsureRowsMaterialized());
    std::ranges::sort(left.rows, {},
                      [](const Row& row) { return row[0].AsInt64(); });
    EXPECT_EQ(left.rows, rows);
  }
}

TEST(ResidentSetOperationTest, ParallelDistinctKeepsFirstOccurrence) {
  constexpr int64_t kKeys = 6000;
  relational_detail::Relation relation;
  relation.schema = Schema("t", {Column("k", ValueType::kInt64)});
  for (int64_t i = 0; i < kKeys; ++i) {
    relation.rows.push_back(Row({Value((i * 13) % kKeys)}));
  }
  relation.rows.insert(relation.rows.begin() + 1, Row({Value()}));
  const auto expected = relation.rows;
  for (size_t copy = 0; copy < 6; ++copy) {
    relation.rows.insert(relation.rows.end(), expected.begin(), expected.end());
  }
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget parallelism(&active, 4);

  const Status status = relational_detail::DistinctResidentRows(relation);

  ASSERT_SUCCESS(status);
  EXPECT_EQ(relation.rows, expected);
}

TEST_F(RelationalRegressionTest,
       PackedJoinCountPreservesPairsAndRejectsWideKeys) {
  using relational_detail::Relation;
  const Schema schema(
      "", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  constexpr int64_t kCopies = 6000;
  constexpr int64_t kLow = std::numeric_limits<int32_t>::min();
  constexpr int64_t kHigh = std::numeric_limits<int32_t>::max();
  auto reader = rs_->BeginReadOnlyContext();
  std::vector<Row> left_rows;
  std::vector<Row> right_rows;
  for (int64_t i = 0; i < kCopies; ++i) {
    left_rows.insert(
        left_rows.end(),
        {Row({Value(kLow), Value(kHigh)}), Row({Value(kLow), Value(kHigh)}),
         Row({Value(kHigh), Value(kLow)}), Row({Value(kLow), Value()})});
    right_rows.insert(right_rows.end(), {Row({Value(kLow), Value(kHigh)}),
                                         Row({Value(kHigh), Value(kHigh)}),
                                         Row({Value(), Value(kLow)})});
  }
  ASSIGN_OR_ASSERT_FAIL(
      std::shared_ptr<relational_detail::ColumnarTable>, lcols,
      relational_detail::BuildColumnarTableFromRows(schema, left_rows));
  ASSIGN_OR_ASSERT_FAIL(
      std::shared_ptr<relational_detail::ColumnarTable>, rcols,
      relational_detail::BuildColumnarTableFromRows(schema, right_rows));
  auto left = std::make_shared<Relation>();
  left->schema = schema;
  left->SetColumnarTable(std::move(lcols), true);
  auto right = std::make_shared<Relation>();
  right->schema = schema;
  right->SetColumnarTable(std::move(rcols), true);
  const relational_detail::CteMap inputs{{"l", left}, {"r", right}};
  const auto eq = [](const ColumnName& lhs, const ColumnName& rhs) {
    return BinaryExpressionExp(ColumnValueExp(lhs), BinaryOperation::kEquals,
                               ColumnValueExp(rhs));
  };
  SelectSource l;
  l.table = "l";
  SelectSource r;
  r.table = "r";
  r.join_type = JoinType::kInner;
  r.join_condition = eq(ColumnName("r", "b"), ColumnName("l", "b"));
  SelectStatement statement(
      {NamedExpression(
          "matches", AggregateExpressionExp(AggregationType::kCount, nullptr))},
      {}, eq(ColumnName("l", "a"), ColumnName("r", "a")));
  statement.SetSources({l, r});

  ASSIGN_OR_ASSERT_FAIL(std::optional<Relation>, packed,
                        relational_detail::TryExecuteRadixPacked2x32JoinCount(
                            reader, statement, inputs));

  if (!packed.has_value()) {
    FAIL();
  }
  EXPECT_EQ(packed->rows,
            (std::vector<Row>{Row({Value(2 * kCopies * kCopies)})}));

  right_rows.back() = Row({Value(kHigh + 1), Value(0)});
  ASSIGN_OR_ASSERT_FAIL(
      std::shared_ptr<relational_detail::ColumnarTable>, wide_cols,
      relational_detail::BuildColumnarTableFromRows(schema, right_rows));
  right->SetColumnarTable(std::move(wide_cols), true);

  ASSIGN_OR_ASSERT_FAIL(std::optional<Relation>, declined,
                        relational_detail::TryExecuteRadixPacked2x32JoinCount(
                            reader, statement, inputs));

  EXPECT_FALSE(declined);
}

TEST_F(RelationalRegressionTest, GroupAverageThresholdHonorsMixedBounds) {
  using relational_detail::Relation;
  auto input = std::make_shared<Relation>();
  input->schema = Schema(
      "", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  input->rows = {Row({Value(1), Value(0)}), Row({Value(1), Value(2)}),
                 Row({Value(1), Value(4)}), Row({Value(1), Value()}),
                 Row({Value(2), Value(8)}), Row({Value(2), Value(16)}),
                 Row({Value(3), Value()}),  Row({Value(), Value(5)})};
  const relational_detail::CteMap ctes{{"threshold_input", input}};
  const auto k = ColumnValueExp("k");
  const auto v = ColumnValueExp("v");
  auto body = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{{"k", k}, {"v", v}},
      std::vector<std::string>{"threshold_input"}, nullptr);
  auto means = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{
          {"k", ColumnValueExp(ColumnName("base", "k"))},
          {"mean",
           AggregateExpressionExp(AggregationType::kAvg,
                                  ColumnValueExp(ColumnName("base", "v")))}},
      std::vector<std::string>{}, nullptr);
  SelectSource base;
  base.alias = "base";
  base.query = body;
  means->SetSources({base});
  means->SetGroupBy({ColumnValueExp(ColumnName("base", "k"))});
  SelectSource m;
  m.alias = "m";
  m.query = means;
  SelectSource d;
  d.alias = "d";
  d.query = body;
  d.join_type = JoinType::kCross;
  const auto data_key = ColumnValueExp(ColumnName("d", "k"));
  const auto data_value = ColumnValueExp(ColumnName("d", "v"));
  const auto join = BinaryExpressionExp(ColumnValueExp(ColumnName("m", "k")),
                                        BinaryOperation::kEquals, data_key);
  const auto mean = ColumnValueExp(ColumnName("m", "mean"));
  const auto times_two = BinaryExpressionExp(mean, BinaryOperation::kMultiply,
                                             ConstantValueExp(Value(2.0)));
  auto reader = rs_->BeginReadOnlyContext();
  struct Case {
    Expression predicate;
    std::vector<Row> expected;
  };
  const std::vector<Case> cases{
      {BinaryExpressionExp(data_value, BinaryOperation::kLessThan, mean),
       {Row({Value(1), Value(0)}), Row({Value(2), Value(8)})}},
      {BinaryExpressionExp(mean, BinaryOperation::kLessThanEquals, data_value),
       {Row({Value(1), Value(2)}), Row({Value(1), Value(4)}),
        Row({Value(2), Value(16)})}},
      {BinaryExpressionExp(data_value, BinaryOperation::kGreaterThan, mean),
       {Row({Value(1), Value(4)}), Row({Value(2), Value(16)})}},
      {BinaryExpressionExp(times_two, BinaryOperation::kGreaterThanEquals,
                           data_value),
       {Row({Value(1), Value(0)}), Row({Value(1), Value(2)}),
        Row({Value(1), Value(4)}), Row({Value(2), Value(8)}),
        Row({Value(2), Value(16)})}},
  };

  for (const auto& [predicate, expected] : cases) {
    SCOPED_TRACE(predicate->ToString());
    SelectStatement statement(
        {NamedExpression("k", data_key), NamedExpression("v", data_value)}, {},
        BinaryExpressionExp(join, BinaryOperation::kAnd, predicate));
    statement.SetSources({m, d});

    ASSIGN_OR_ASSERT_FAIL(std::optional<Relation>, result,
                          relational_detail::TryExecuteTwoPassGroupAvgThreshold(
                              reader, statement, ctes, false));

    if (!result.has_value()) {
      FAIL();
    }
    ASSERT_SUCCESS(result->EnsureRowsMaterialized());
    std::ranges::sort(result->rows, [](const Row& lhs, const Row& rhs) {
      return lhs[0] == rhs[0] ? lhs[1] < rhs[1] : lhs[0] < rhs[0];
    });
    EXPECT_EQ(result->rows, expected);
  }
}

TEST_F(RelationalRegressionTest, WindowProjectionTransfersVisibleColumns) {
  std::vector<Row> expected;
  expected.reserve(60);
  for (int64_t key = 0; key < 3; ++key) {
    for (int64_t duplicate = 0; duplicate < 20; ++duplicate) {
      expected.emplace_back(Row({Value(key), Value(1), Value((key * 20) + 1)}));
    }
  }
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT * FROM (
      SELECT *, RANK() OVER (ORDER BY k) AS rk FROM AggTable
      QUALIFY rk <= 41
    ) q ORDER BY k
  )sql"),
            expected);
  for (Row& row : expected) {
    row = Row({row[2], row[0], row[0]});
  }
  // Repeated source columns must survive the fallback, and a hidden result
  // selected before its source must not be consumed by in-place reordering.
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT * FROM (
      SELECT RANK() OVER (ORDER BY k) AS rk, k AS a, k AS b FROM AggTable
      QUALIFY rk <= 41
    ) q ORDER BY a
  )sql"),
            expected);
  for (Row& row : expected) {
    row.values_.resize(2);
  }
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT * FROM (
      SELECT RANK() OVER (ORDER BY k) AS rk, k FROM AggTable
      QUALIFY rk <= 41
    ) q ORDER BY k
  )sql"),
            expected);
}

TEST_F(RelationalRegressionTest, OuterMatchUnionKeepsNullsAndMultiplicity) {
  RelationalRun(*rs_,
                "CREATE TABLE MatchProbe(id INT64,a INT64,b INT64,c INT64)");
  RelationalRun(*rs_, "CREATE TABLE MatchA(a INT64,b INT64,v INT64)");
  RelationalRun(*rs_, "CREATE TABLE MatchB(a INT64,b INT64,v INT64)");
  RelationalRun(
      *rs_, "INSERT INTO MatchA VALUES (1,1,1),(1,1,2),(2,2,-1),(NULL,1,4)");
  RelationalRun(*rs_,
                "INSERT INTO MatchB VALUES (1,1,3),(3,3,5),(3,3,5),(NULL,1,4)");
  std::vector<Row> probes;
  probes.reserve(8192);
  {
    auto setup = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                          setup.GetTable("MatchProbe"));
    for (int64_t i = 0; i < 8192; ++i) {
      probes.emplace_back(Row({Value(i), i % 23 == 0 ? Value() : Value(i % 97),
                               Value(i % 5), Value(i % 7)}));
      ASSERT_TRUE(table->Insert(setup.txn_, probes.back()).HasValue());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }
  RelationalRun(*rs_, "ANALYZE");
  const std::vector<Row> a_rows{Row({Value(1), Value(1), Value(1)}),
                                Row({Value(1), Value(1), Value(2)}),
                                Row({Value(2), Value(2), Value(-1)})};
  const std::vector<Row> b_rows{Row({Value(1), Value(1), Value(3)}),
                                Row({Value(3), Value(3), Value(5)}),
                                Row({Value(3), Value(3), Value(5)})};
  const Row padded({Value(), Value(), Value()});
  for (const bool different_key : {false, true}) {
    for (const bool accepts_null : {false, true}) {
      std::array<int64_t, 4> expected{};
      for (const Row& probe : probes) {
        std::vector<const Row*> a_matches, b_matches;
        if (!probe[1].IsNull()) {
          for (const auto& row : a_rows) {
            if (probe[1] == row[0] && probe[2] == row[1]) {
              a_matches.push_back(&row);
            }
          }
          for (const auto& row : b_rows) {
            if (probe[1] == row[0] && probe[different_key ? 3 : 2] == row[1]) {
              b_matches.push_back(&row);
            }
          }
        }
        if (a_matches.empty()) {
          a_matches.push_back(&padded);
        }
        if (b_matches.empty()) {
          b_matches.push_back(&padded);
        }
        for (const Row* a : a_matches) {
          for (const Row* b : b_matches) {
            const bool a_pass =
                accepts_null ? (*a)[2].IsNull()
                             : !(*a)[2].IsNull() && (*a)[2].value.int_value > 0;
            const bool b_pass =
                !(*b)[2].IsNull() && (*b)[2].value.int_value > 0;
            if (a_pass || b_pass) {
              ++expected[0];
              expected[1] += probe[0].value.int_value;
              expected[2] += static_cast<int64_t>(!(*a)[2].IsNull());
              expected[3] += static_cast<int64_t>(!(*b)[2].IsNull());
            }
          }
        }
      }
      const std::string sql =
          "SELECT COUNT(*),SUM(f.id),COUNT(a.v),COUNT(b.v) FROM MatchProbe f "
          "LEFT JOIN MatchA a ON f.a=a.a AND f.b=a.b "
          "LEFT JOIN MatchB b ON b.b=f." +
          std::string(different_key ? "c" : "b") + " AND f.a=b.a WHERE (" +
          std::string(accepts_null ? "a.v IS NULL" : "COALESCE(a.v,0)>0") +
          " OR COALESCE(b.v,0)>0)";
      for (const size_t workers : {size_t{1}, size_t{2}}) {
        std::atomic<size_t> active{0};
        ScopedQueryParallelismBudget budget(&active, workers);
        EXPECT_EQ(
            RelationalRun(*rs_, sql),
            std::vector<Row>({Row({Value(expected[0]), Value(expected[1]),
                                   Value(expected[2]), Value(expected[3])})}));
      }
    }
  }
}

TEST_F(RelationalRegressionTest, PreservedDimensionFiltersOrderedFactScan) {
  RelationalRun(*rs_, "ANALYZE SmallKeys");
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT COUNT(*),SUM(a.v) FROM AggTable a
    LEFT JOIN KeyTable b ON a.k=b.k AND b.k<>2, SmallKeys d
    WHERE a.k=d.k AND d.k<=2 AND b.k IS NULL
  )sql"),
            std::vector<Row>({Row({Value(20), Value(20)})}));
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT COUNT(*) FROM AggTable a LEFT JOIN SmallKeys d ON a.k=d.k
    WHERE d.k IS NULL
  )sql"),
            std::vector<Row>({Row({Value(120)})}));
}

TEST_F(RelationalRegressionTest, OrderedPostJoinFilterWaitsForNullExtension) {
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT d.k,COUNT(*) AS n FROM AggTable a
    LEFT JOIN SmallKeys b ON a.k=b.k JOIN KeyTable d ON a.k=d.k
    WHERE b.k IS NULL AND d.k<6 GROUP BY d.k ORDER BY d.k
  )sql"),
            std::vector<Row>(
                {Row({Value(0), Value(20)}), Row({Value(5), Value(20)})}));
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT COUNT(*) FROM SmallKeys a LEFT JOIN AggTable b ON a.k=b.k
    RIGHT JOIN KeyTable c ON a.k=c.k WHERE b.k IS NULL
  )sql"),
            std::vector<Row>({Row({Value(6)})}));
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT COUNT(*) FROM SmallKeys a LEFT JOIN AggTable b ON a.k=b.k
    FULL JOIN KeyTable c ON a.k=c.k WHERE b.k IS NULL AND a.k IS NULL
  )sql"),
            std::vector<Row>({Row({Value(6)})}));
}

TEST_F(RelationalRegressionTest,
       EmptyInnerInputPreservesAggregateAndOuterJoin) {
  EXPECT_EQ(
      RelationalRun(*rs_,
                    "SELECT COUNT(*), SUM(a.v) FROM AggTable a, SmallKeys d "
                    "WHERE a.k=d.k AND d.k=99"),
      std::vector<Row>({Row({Value(0), Value()})}));
  EXPECT_EQ(
      RelationalRun(
          *rs_,
          "SELECT COUNT(*), COUNT(a.k) FROM SmallKeys d LEFT JOIN AggTable a "
          "ON a.k=d.k AND a.k=99"),
      std::vector<Row>({Row({Value(4), Value(0)})}));
}

TEST_F(RelationalRegressionTest,
       MaterializedCteScalarMapKeepsMissingAndNullGroups) {
  const std::string cte =
      "WITH m AS (SELECT 1 AS k,1.0 AS v UNION ALL SELECT 1,3.0 "
      "UNION ALL SELECT 2,1.0 UNION ALL SELECT 3,NULL) ";
  EXPECT_EQ(
      RelationalRun(
          *rs_, cte + "SELECT d.k FROM SmallKeys d WHERE d.k > "
                      "(SELECT AVG(v)*1.2 FROM m WHERE m.k=d.k) ORDER BY d.k"),
      std::vector<Row>({Row({Value(2)})}));
  EXPECT_EQ(
      RelationalRun(
          *rs_,
          cte + "SELECT d.k FROM SmallKeys d WHERE "
                "(SELECT AVG(v)*1.2 FROM m WHERE m.k=d.k) < d.k ORDER BY d.k"),
      std::vector<Row>({Row({Value(2)})}));
  EXPECT_EQ(
      RelationalRun(
          *rs_, cte + "SELECT d.k FROM SmallKeys d WHERE 0 = "
                      "(SELECT COUNT(*) FROM m WHERE m.k=d.k) ORDER BY d.k"),
      std::vector<Row>({Row({Value(4)})}));
}

}  // namespace
}  // namespace tinylamb
