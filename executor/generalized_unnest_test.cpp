/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// BTW 2025: "Improving Unnesting of Complex Queries" (Thomas Neumann)
// Tests and microbenchmark for generalized correlated subquery unnesting:
// - Correlated aggregates / scalars with non-equality residual outer predicates
// - Correlated subqueries referencing outer columns in SELECT/HAVING
// - Correlated subqueries over uncorrelated derived tables / UNION ALL

#include <gtest/gtest.h>

#include <chrono>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/constant_executor.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/unnest.hpp"
#include "expression/constant_value.hpp"
#include "expression/data_chunk.hpp"
#include "expression/statement.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

std::vector<Row> RunSql(Database& db, TransactionContext& ctx,
                        const std::string& sql) {
  SqlEngine engine(db);
  StatusOr<QueryResult> result = engine.Execute(ctx, sql);
  if (!result.HasValue()) {
    throw std::runtime_error(engine.LastError());
  }
  std::vector<Row> rows;
  QueryResult drained = result.MoveValue();
  Row row;
  while (drained.Next(&row)) {
    rows.push_back(row);
    row = Row();
  }
  if (drained.GetStatus() != Status::kSuccess) {
    throw std::runtime_error(drained.GetStatus().GetMessage());
  }
  return rows;
}

class GeneralizedUnnestTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "GoogleSQL frontend unavailable";
    }
    db_ = Database::Create("generalized_unnest_test-" + RandomString())
              .MoveValue();
    ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
  }
  void TearDown() override {
    ctx_.reset();
    if (db_ != nullptr) {
      db_->DeleteAll();
    }
    db_.reset();
  }
  std::unique_ptr<Database> db_;
  std::unique_ptr<TransactionContext> ctx_;
};

TEST_F(GeneralizedUnnestTest, ParityResidualPredicatesNullsAndDerivedUnion) {
  RunSql(
      *db_, *ctx_,
      "CREATE TABLE outer_t(id INT64, grp INT64, thresh INT64, bonus INT64)");
  RunSql(*db_, *ctx_, "CREATE TABLE inner_a(grp INT64, val INT64)");
  RunSql(*db_, *ctx_, "CREATE TABLE inner_b(grp INT64, val INT64)");

  RunSql(*db_, *ctx_,
         "INSERT INTO outer_t VALUES "
         "(1, 10, 5, 100), (2, 10, 50, 200), (3, 20, 0, 300), "
         "(4, 30, 10, 400), (5, NULL, 5, 500), (6, 10, NULL, 600)");
  RunSql(*db_, *ctx_,
         "INSERT INTO inner_a VALUES "
         "(10, 3), (10, 10), (10, 20), (20, 5), (20, NULL), (NULL, 99)");
  RunSql(*db_, *ctx_, "INSERT INTO inner_b VALUES (10, 25), (30, 15)");

  const std::vector<std::string> queries = {
      // 1. Correlated COUNT(*) and SUM with non-equality residual outer
      // predicate
      "SELECT o.id, "
      "(SELECT COUNT(*) FROM inner_a i WHERE i.grp = o.grp AND i.val > "
      "o.thresh), "
      "(SELECT SUM(i.val) FROM inner_a i WHERE i.grp = o.grp AND i.val > "
      "o.thresh) "
      "FROM outer_t o ORDER BY o.id",

      // 2. Correlated aggregate referencing outer column in SELECT + HAVING
      "SELECT o.id, "
      "(SELECT MAX(i.val) + o.bonus FROM inner_a i WHERE i.grp = o.grp "
      " HAVING COUNT(*) >= 1) "
      "FROM outer_t o ORDER BY o.id",

      // 3. Correlated subquery over uncorrelated derived UNION ALL table
      "SELECT o.id, "
      "(SELECT SUM(d.val) FROM (SELECT grp, val FROM inner_a UNION ALL "
      "                         SELECT grp, val FROM inner_b) d "
      " WHERE d.grp = o.grp AND d.val > o.thresh) "
      "FROM outer_t o ORDER BY o.id",
  };

  for (const std::string& sql : queries) {
    SCOPED_TRACE(sql);
    std::vector<Row> baseline;
    std::vector<Row> unnested;
    {
      const ScopedEnvVar off("TINYLAMB_DISABLE_GENERALIZED_UNNEST", "1");
      baseline = RunSql(*db_, *ctx_, sql);
    }
    {
      const ScopedEnvVar on("TINYLAMB_DISABLE_GENERALIZED_UNNEST", nullptr);
      unnested = RunSql(*db_, *ctx_, sql);
    }
    EXPECT_EQ(unnested, baseline);
  }
}

TEST_F(GeneralizedUnnestTest, MicrobenchmarkResidualAggregateAndDerived) {
  RunSql(*db_, *ctx_,
         "CREATE TABLE bench_outer(id INT64, k INT64, thresh INT64)");
  RunSql(*db_, *ctx_, "CREATE TABLE bench_inner(k INT64, val INT64)");

  // 400 outer rows x 4,000 inner rows (10 inner rows per key).
  // Baseline O(|Outer| * |Inner|) scans 1.6M rows; generalized unnesting
  // indexes inner once (4k rows) and probes 10-row buckets (4k rows total).
  {
    std::string sql = "INSERT INTO bench_outer VALUES ";
    for (int i = 0; i < 400; ++i) {
      if (i > 0) {
        sql += ',';
      }
      sql += '(' + std::to_string(i) + ',' + std::to_string(i % 200) + ',' +
             std::to_string((i % 10) * 10) + ')';
    }
    RunSql(*db_, *ctx_, sql);
  }
  for (int batch = 0; batch < 8; ++batch) {
    std::string sql = "INSERT INTO bench_inner VALUES ";
    for (int j = 0; j < 500; ++j) {
      const int idx = (batch * 500) + j;
      if (j > 0) {
        sql += ',';
      }
      sql += '(' + std::to_string(idx % 200) + ',' +
             std::to_string((idx * 17) % 100) + ')';
    }
    RunSql(*db_, *ctx_, sql);
  }

  const std::string q_residual =
      "SELECT SUM(cnt) FROM ("
      "  SELECT (SELECT COUNT(*) FROM bench_inner i "
      "          WHERE i.k = o.k AND i.val > o.thresh) AS cnt "
      "  FROM bench_outer o"
      ")";

  const std::string q_derived =
      "SELECT SUM(s) FROM ("
      "  SELECT (SELECT SUM(d.val) FROM "
      "            (SELECT k, val FROM bench_inner WHERE val >= 20) d "
      "          WHERE d.k = o.k) AS s "
      "  FROM bench_outer o"
      ")";

  auto bench = [&](const char* label, const std::string& sql) {
    std::vector<Row> base_rows;
    std::vector<Row> opt_rows;
    double base_ms = 0.0;
    double opt_ms = 0.0;
    {
      const ScopedEnvVar off("TINYLAMB_DISABLE_GENERALIZED_UNNEST", "1");
      const auto t0 = std::chrono::steady_clock::now();
      base_rows = RunSql(*db_, *ctx_, sql);
      const auto t1 = std::chrono::steady_clock::now();
      base_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    }
    {
      const ScopedEnvVar on("TINYLAMB_DISABLE_GENERALIZED_UNNEST", nullptr);
      const auto t0 = std::chrono::steady_clock::now();
      opt_rows = RunSql(*db_, *ctx_, sql);
      const auto t1 = std::chrono::steady_clock::now();
      opt_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    }
    ASSERT_EQ(opt_rows, base_rows);
    std::cout << "[BENCH GeneralizedUnnest " << label
              << "] baseline=" << base_ms << " ms, unnested=" << opt_ms
              << " ms, speedup=" << (base_ms / opt_ms) << "x\n";
  };

  bench("ResidualAgg", q_residual);
  bench("DerivedTable", q_derived);
}

TEST(UnnestExecutorSlotIsolationTest,
     CollidingAliasAndOffsetPreserveElementAndOffset) {
  const std::string name = "unnest_slot_iso_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(name));
  TransactionContext tx = db->BeginContext();

  const Value s0 = Value::Struct({{"k", Value(7)}, {"v", Value(8)}});
  const Value s1 = Value::Struct({{"k", Value(9)}, {"v", Value(10)}});
  const Value arr = Value::Array({s0, s1}, "STRUCT<k INT64, v INT64>");
  const Expression arr_expr = ConstantValueExp(arr);

  SelectSource src;
  src.alias = "k";
  src.offset_alias = "v";
  const relational_detail::Relation rel =
      relational_detail::UnnestValueToRelation(src, arr);

  ASSERT_EQ(rel.schema.ColumnCount(), 4U);
  EXPECT_EQ(rel.schema.GetColumn(0).Name().name, "k");
  EXPECT_EQ(rel.schema.GetColumn(1).Name().name, "v");
  EXPECT_NE(rel.schema.GetColumn(2).Name().name, "k");
  EXPECT_NE(rel.schema.GetColumn(3).Name().name, "v");

  auto drain = [&](const Schema& plan_schema) {
    auto child = std::make_shared<ConstantExecutor>(std::vector<Row>{Row({})});
    UnnestExecutor exec(tx, Schema(), child, arr_expr, "k", "v",
                        /*left_outer=*/false, plan_schema);
    std::vector<Row> out;
    DataChunk batch;
    while (exec.NextBatch(&batch) > 0) {
      for (size_t i = 0; i < batch.Size(); ++i) {
        out.push_back(batch.RowAt(i));
      }
    }
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
    return out;
  };

  const Schema correlated_written(
      "k", {Column(ColumnName("k", "k"), ValueType::kNull),
            Column(ColumnName("k", "v"), ValueType::kInt64)});
  const Schema correlated_renamed(
      "k", {Column(ColumnName("k", rel.schema.GetColumn(2).Name().name),
                   ValueType::kNull),
            Column(ColumnName("k", rel.schema.GetColumn(3).Name().name),
                   ValueType::kInt64)});
  const Schema constant_shape(
      "k", {Column(ColumnName("k", "k"), ValueType::kInt64),
            Column(ColumnName("k", "v"), ValueType::kInt64),
            Column(ColumnName("k", rel.schema.GetColumn(2).Name().name),
                   ValueType::kStruct),
            Column(ColumnName("k", rel.schema.GetColumn(3).Name().name),
                   ValueType::kInt64)});

  const std::vector<Row> expected_pair{Row({s0, Value(0)}),
                                       Row({s1, Value(1)})};
  EXPECT_EQ(drain(correlated_written), expected_pair);
  EXPECT_EQ(drain(correlated_renamed), expected_pair);
  EXPECT_EQ(drain(constant_shape),
            (std::vector<Row>{Row({Value(7), Value(8), s0, Value(0)}),
                              Row({Value(9), Value(10), s1, Value(1)})}));

  // A literal `$elem` field pushes the element slot to `$elem2`.
  const Value tricky = Value::Struct({{"k", Value(1)}, {"k$elem", Value(2)}});
  const Value tricky_arr =
      Value::Array({tricky}, "STRUCT<k INT64, k$elem INT64>");
  const relational_detail::Relation tricky_rel =
      relational_detail::UnnestValueToRelation(src, tricky_arr);
  ASSERT_EQ(tricky_rel.schema.ColumnCount(), 4U);
  EXPECT_EQ(tricky_rel.schema.GetColumn(2).Name().name, "k$elem2");

  // NULL-only array still aligns the renamed element and offset slots.
  auto null_child =
      std::make_shared<ConstantExecutor>(std::vector<Row>{Row({})});
  UnnestExecutor null_exec(
      tx, Schema(), null_child,
      ConstantValueExp(Value::Array({Value()}, "STRUCT<k INT64, v INT64>")),
      "k", "v", /*left_outer=*/false, correlated_renamed);
  DataChunk null_batch;
  ASSERT_EQ(null_exec.NextBatch(&null_batch), 1U);
  EXPECT_TRUE(null_batch.RowAt(0)[0].IsNull());
  EXPECT_EQ(null_batch.RowAt(0)[1], Value(0));

  // Unnamed unknown-shape struct UNNEST (`alias == "unnest"`, planned schema
  // `[unnest]` or `[unnest, o]`) synthesizes the STRUCT element rather than
  // NULL even when UnnestStructElements omits `keep_element` (including a
  // 1-field struct whose field happens to be named "unnest").
  for (const Value& test_arr : {
           arr,
           Value::Array({Value::Struct({{"unnest", Value(77)}})},
                        "STRUCT<unnest INT64>"),
       }) {
    auto u_child =
        std::make_shared<ConstantExecutor>(std::vector<Row>{Row({})});
    const Schema unnamed_plan(
        "unnest", {Column(ColumnName("unnest", "unnest"), ValueType::kNull),
                   Column(ColumnName("unnest", "o"), ValueType::kInt64)});
    UnnestExecutor u_exec(tx, Schema(), u_child, ConstantValueExp(test_arr),
                          "unnest", "o", /*left_outer=*/false, unnamed_plan);
    DataChunk u_batch;
    ASSERT_EQ(u_exec.NextBatch(&u_batch), test_arr.ArrayElements().size());
    for (size_t i = 0; i < test_arr.ArrayElements().size(); ++i) {
      EXPECT_EQ(u_batch.RowAt(i)[0], test_arr.ArrayElements()[i]);
      EXPECT_EQ(u_batch.RowAt(i)[1], Value(static_cast<int64_t>(i)));
    }
  }

  // Scalar and proto UNNEST self-colliding WITH OFFSET get a unique `$offset`
  // slot rather than duplicating `u`.
  {
    SelectSource scalar_src;
    scalar_src.alias = "u";
    scalar_src.offset_alias = "U";
    const relational_detail::Relation scalar_rel =
        relational_detail::UnnestValueToRelation(
            scalar_src, Value::Array({Value(10), Value(20)}, "INT64"));
    ASSERT_EQ(scalar_rel.schema.ColumnCount(), 2U);
    EXPECT_EQ(scalar_rel.schema.GetColumn(0).Name().name, "u");
    EXPECT_EQ(scalar_rel.schema.GetColumn(1).Name().name, "U$offset");

    SelectSource proto_src;
    proto_src.alias = "p";
    proto_src.offset_alias = "p";
    const relational_detail::Relation proto_rel =
        relational_detail::UnnestValueToRelation(
            proto_src, Value::Array({Value("x: 1")}, "PROTO"));
    ASSERT_GE(proto_rel.schema.ColumnCount(), 2U);
    EXPECT_EQ(proto_rel.schema.GetColumn(0).Name().name, "p");
    EXPECT_EQ(proto_rel.schema.GetColumn(proto_rel.schema.ColumnCount() - 1)
                  .Name()
                  .name,
              "p$offset");
  }

  ASSERT_SUCCESS(tx.Abort());
  db->DeleteAll();
}

}  // namespace
}  // namespace tinylamb
