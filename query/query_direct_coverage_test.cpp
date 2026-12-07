/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <gtest/gtest.h>

#include <cstdlib>
#include <memory>
#include <optional>
#include <random>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/random_string.hpp"
#include "common/set_operation.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/query_expression.hpp"
#include "expression/table_sample_spec.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "query/fuzz_scoped_db.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/join_reduction.hpp"
#include "query/plan_cache.hpp"
#include "query/select_rewrites.hpp"
#include "query/sql_engine.hpp"
#include "query/sql_oracle_checks.hpp"
#include "query/sql_session_fuzzer.hpp"
#include "query/statement.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

Expression Col(std::string_view schema, std::string_view name) {
  return ColumnValueExp(ColumnName(schema, name));
}

std::shared_ptr<SelectStatement> ParseSelect(std::string_view sql) {
  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
  if (!parsed.ok) {
    ADD_FAILURE() << sql << ": " << parsed.error;
    return nullptr;
  }
  auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  if (!ast.HasValue()) {
    ADD_FAILURE() << sql << ": " << ast.GetStatus();
    return nullptr;
  }
  auto stmt = GoogleSqlAstVisitor::Visit(*ast.Value(), sql);
  if (!stmt.HasValue()) {
    ADD_FAILURE() << sql << ": " << stmt.GetStatus();
    return nullptr;
  }
  auto select = std::dynamic_pointer_cast<SelectStatement>(
      std::shared_ptr(stmt.MoveValue()));
  EXPECT_NE(select, nullptr) << sql;
  return select;
}

TEST(QueryDirectCoverageTest, SelectStatementFingerprintAndDumpCoverage) {
  auto child_q = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression("x", Col("t", "x"))},
      std::vector<std::string>{"t"}, nullptr);

  auto agg = std::make_shared<AggregateExpression>(AggregationType::kStringAgg,
                                                   Col("t", "s"), true);
  agg->SetIgnoreNulls(true);
  agg->SetHaving(AggregateHavingModifier::kMax, Col("t", "w"));
  agg->SetWhereFilter(BinaryExpressionExp(Col("t", "id"),
                                          BinaryOperation::kGreaterThan,
                                          ConstantValueExp(Value(0))));
  agg->SetSecondaryArg(ConstantValueExp(Value(",")));
  agg->SetTrailingArgs({ConstantValueExp(Value(10))});
  agg->SetInnerOrderBy({WindowOrderTerm{.expression = Col("t", "id"),
                                        .ascending = false,
                                        .nulls_first = true},
                        WindowOrderTerm{.expression = Col("t", "w"),
                                        .ascending = true,
                                        .nulls_first = std::nullopt}});
  agg->SetInnerLimit(5);
  agg->SetArrayElementSqlType("STRING");
  agg->SetInnerGroupBy({Col("t", "g")});

  auto win = std::make_shared<WindowFunctionCallExpression>();
  win->function = "FIRST_VALUE";
  win->args = {Col("t", "s")};
  win->partition_by = {Col("t", "g")};
  win->order_by = {WindowOrderTerm{
      .expression = Col("t", "id"), .ascending = true, .nulls_first = false}};
  win->respect_nulls = true;
  win->ignore_nulls = false;
  win->where_filter = BinaryExpressionExp(
      Col("t", "w"), BinaryOperation::kNotEquals, ConstantValueExp(Value(0)));

  auto q_exp = std::make_shared<QueryExpression>(
      child_q, Col("t", "id"), true, false, BinaryOperation::kEquals,
      QuantifierMode::kIn);
  q_exp->SetArrayResult(true);
  q_exp->SetArrayElementSqlType("INT64");

  auto star_mod = std::make_shared<StarModifiers>();
  star_mod->except_columns = {"secret"};
  star_mod->replace_items = {StarReplaceItem{
      .column = "v", .expression = ConstantValueExp(Value(42))}};
  NamedExpression star_item("*", ColumnValueExp("*"));
  star_item.star_modifiers = star_mod;

  NamedExpression null_item("nul", Expression{});

  SelectStatement stmt;
  stmt.SetSelectList({
      star_item,
      NamedExpression("sa", agg),
      NamedExpression("fv", win),
      NamedExpression("qe", q_exp),
      null_item,
  });

  SelectSource src1("base_tbl", "b");
  TableSampleSpec sample;
  sample.method = TableSampleMethod::kBernoulli;
  sample.unit = TableSampleUnit::kPercent;
  sample.size = ConstantValueExp(Value(10));
  sample.repeatable_seed = ConstantValueExp(Value(7));
  sample.partition_by = {Col("b", "g")};
  src1.sample = sample;
  src1.using_columns = {"id"};
  src1.is_lateral = true;
  src1.from_nested_join = true;
  src1.offset_alias = "off";
  src1.unnest = FunctionCallExp("GENERATE_ARRAY", {ConstantValueExp(Value(1)),
                                                   ConstantValueExp(Value(3))});

  SelectSource src2(
      "", "sub", child_q, JoinType::kLeft,
      BinaryExpressionExp(Col("b", "id"), BinaryOperation::kEquals,
                          Col("sub", "x")));
  stmt.SetSources({src1, src2});
  stmt.SetWhereClause(BinaryExpressionExp(Col("b", "id"),
                                          BinaryOperation::kGreaterThan,
                                          ConstantValueExp(Value(0))));
  stmt.SetOrderBy({SelectStatement::OrderByTerm{.expression = Col("b", "id"),
                                                .ascending = true,
                                                .nulls_first = true},
                   SelectStatement::OrderByTerm{.expression = Col("b", "x"),
                                                .ascending = false,
                                                .nulls_first = false},
                   SelectStatement::OrderByTerm{.expression = Expression{},
                                                .ascending = true,
                                                .nulls_first = std::nullopt}});
  stmt.SetLimit(10);
  stmt.SetOffset(2);
  stmt.SetDistinctOn({Col("b", "id"), Expression{}});
  stmt.SetWithTies(true);
  stmt.SetForUpdate(true);
  stmt.SetAsStruct(true);
  stmt.SetGroupAll(true);
  stmt.SetGroupBy({Col("b", "g"), Expression{}});
  stmt.SetHaving(BinaryExpressionExp(Col("b", "g"),
                                     BinaryOperation::kGreaterThanEquals,
                                     ConstantValueExp(Value(0))));
  stmt.SetQualify(BinaryExpressionExp(Col("b", "id"),
                                      BinaryOperation::kLessThan,
                                      ConstantValueExp(Value(100))));
  stmt.AddAlias("b", "base_tbl");
  stmt.AddAlias("sub", "sub_tbl");

  stmt.AddRecursiveWithQuery("rcte", child_q);
  stmt.SetRecursiveDepth("rcte", RecursiveDepthSpec{.column = "depth",
                                                    .lower = 1,
                                                    .upper = 5,
                                                    .lower_is_literal = true,
                                                    .upper_is_literal = true});
  stmt.AddWithQuery("plain_cte", nullptr);

  auto u1 = std::make_shared<SelectStatement>(*child_q);
  stmt.AddSetOperation(
      SetOperationKind::kUnion, u1,
      SetOperationMatch{
          .corresponding = true, .by_name = true, .columns = {"x"}});
  stmt.AddSetOperation(SetOperationKind::kIntersect, nullptr);
  stmt.MarkUnionDistinct(true);

  const std::string fp = stmt.Fingerprint();
  std::ostringstream oss;
  stmt.Dump(oss);

  EXPECT_FALSE(fp.empty());
  EXPECT_FALSE(oss.str().empty());
  EXPECT_NE(fp.find("star_mod"), std::string::npos);
  EXPECT_NE(oss.str().find("for_update=true"), std::string::npos);
  EXPECT_NE(oss.str().find("RECURSIVE"), std::string::npos);
}

TEST(QueryDirectCoverageTest, JoinReductionOuterAndHavingCoverage) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL frontend binary unavailable";
  }

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("q_jred_" + RandomString()));
  SqlEngine engine(*db);
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("l_t", {Column("id", ValueType::kInt64),
                                            Column("a", ValueType::kInt64),
                                            Column("s", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("r_t", {Column("id", ValueType::kInt64),
                                            Column("b", ValueType::kInt64),
                                            Column("t", ValueType::kVarChar)}))
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, lt, db->GetTable(ctx, "l_t"));
    ASSIGN_OR_ASSERT_FAIL(Table, rt, db->GetTable(ctx, "r_t"));
    for (int64_t i = 0; i < 16; ++i) {
      ASSERT_TRUE(
          lt.Insert(ctx.txn_, Row({Value(i), Value(i % 4), Value("ls")}))
              .HasValue());
      ASSERT_TRUE(
          rt.Insert(ctx.txn_, Row({Value(i * 2), Value(i + 1), Value("rs")}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  for (std::string_view sql : {
           "SELECT l.id FROM l_t l LEFT JOIN r_t r ON l.id = r.id "
           "WHERE r.b = 1",
           "SELECT l.id FROM l_t l LEFT JOIN r_t r ON l.id = r.id "
           "WHERE r.b IN (1, 2, 3)",
           "SELECT l.id FROM l_t l LEFT JOIN r_t r ON l.id = r.id "
           "WHERE r.b + 1 > 2",
           "SELECT l.id FROM l_t l LEFT JOIN r_t r ON l.id = r.id "
           "WHERE NOT (r.b IS NULL)",
           "SELECT l.id FROM l_t l LEFT JOIN r_t r ON l.id = r.id "
           "WHERE -r.b < 0 AND r.b IS NOT NULL",
           "SELECT l.id FROM l_t l LEFT JOIN r_t r ON l.id = r.id "
           "WHERE r.b IS DISTINCT FROM 1",
           "SELECT l.id FROM l_t l LEFT JOIN r_t r ON l.id = r.id "
           "WHERE l.a = 1 OR r.b = 2",
           "SELECT l.id FROM l_t l RIGHT JOIN r_t r ON l.id = r.id "
           "WHERE l.a > 0",
           "SELECT l.id FROM l_t l FULL OUTER JOIN r_t r ON l.id = r.id "
           "WHERE l.a = 1 AND r.b = 2",
           "SELECT l.a, SUM(r.b) AS agg_s FROM l_t l "
           "LEFT JOIN r_t r ON l.id = r.id GROUP BY l.a HAVING agg_s > 5",
           "SELECT l.a, COUNT(r.b) AS c FROM l_t l "
           "LEFT JOIN r_t r ON l.id = r.id GROUP BY l.a HAVING c > 0",
           "SELECT l.a, AVG(r.b) FROM l_t l "
           "LEFT JOIN r_t r ON l.id = r.id GROUP BY l.a "
           "HAVING MIN(r.b) < 10 AND MAX(r.b) > 0",
           "SELECT l.a, COUNT(*) AS c FROM l_t l "
           "LEFT JOIN r_t r ON l.id = r.id GROUP BY l.a HAVING COUNT(*) > 1",
       }) {
    auto stmt = ParseSelect(sql);
    SelectStatement copy_no_ctx = *stmt;
    (void)ReduceOuterJoins(stmt.get(), &ro);
    (void)ReduceOuterJoins(&copy_no_ctx, nullptr);

    auto res = engine.Execute(ro, std::string(sql));
    ASSERT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    (void)res.Value().Collect();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
  }

  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(QueryDirectCoverageTest,
     GroupedRewritesUnwrapStarPushUnionAndDualTxnSessionCoverage) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL frontend binary unavailable";
  }

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("q_rew_" + RandomString()));
  SqlEngine engine(*db);
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("base_u", {Column("id", ValueType::kInt64),
                                          Column("x", ValueType::kInt64),
                                          Column("v", ValueType::kInt64),
                                          Column("s", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("fact_u1", {Column("id", ValueType::kInt64),
                                           Column("fk", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("fact_u2", {Column("id", ValueType::kInt64),
                                           Column("fk", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("dim_u", {Column("id", ValueType::kInt64),
                                         Column("k", ValueType::kInt64),
                                         Column("tag", ValueType::kVarChar)}))
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, bu, db->GetTable(ctx, "base_u"));
    ASSIGN_OR_ASSERT_FAIL(Table, fu1, db->GetTable(ctx, "fact_u1"));
    ASSIGN_OR_ASSERT_FAIL(Table, fu2, db->GetTable(ctx, "fact_u2"));
    ASSIGN_OR_ASSERT_FAIL(Table, du, db->GetTable(ctx, "dim_u"));
    for (int64_t i = 0; i < 40; ++i) {
      ASSERT_TRUE(
          bu.Insert(ctx.txn_, Row({Value(i), Value(i % 5), Value(i * 3),
                                   Value("s_" + std::to_string(i % 7))}))
              .HasValue());
      ASSERT_TRUE(
          fu1.Insert(ctx.txn_, Row({Value(i), Value(i % 10)})).HasValue());
      ASSERT_TRUE(
          fu2.Insert(ctx.txn_, Row({Value(i), Value(i % 10)})).HasValue());
      ASSERT_TRUE(du.Insert(ctx.txn_, Row({Value(i), Value(i % 6),
                                           Value(i % 2 == 0 ? "A" : "B")}))
                      .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  for (std::string_view sql : {
           "SELECT a.c1, SUM(a.v), "
           "STRING_AGG(IF(a.v > 0, a.s, NULL), ',' ORDER BY a.s) "
           "FROM (SELECT x + 1 AS c1, base_u.* FROM base_u) a GROUP BY a.c1",
           "SELECT d.k, COUNT(*) FROM "
           "(SELECT id, fk FROM fact_u1 UNION ALL SELECT id, fk FROM fact_u2) "
           "u "
           "JOIN dim_u d ON u.id = d.id WHERE d.tag = 'A' GROUP BY d.k",
           "SELECT x, COUNT(*) AS cnt, MAX(MAX(v)) OVER (PARTITION BY x) "
           "FROM base_u GROUP BY x HAVING cnt > 1 ORDER BY x",
       }) {
    auto res = engine.Execute(ro, std::string(sql));
    ASSERT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    auto rows = res.Value().Collect();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    EXPECT_FALSE(rows.empty()) << sql;
  }
  ASSERT_SUCCESS(ro.PreCommit());

  // Run enough seeded sessions to exercise both single-txn and dual-txn
  // (30% chance) drivers in sql_session_fuzzer.cpp.
  for (uint64_t seed = 0; seed < 4; ++seed) {
    std::mt19937 rng(static_cast<uint32_t>(seed));
    SessionStats stats;
    SessionTrace trace;
    const std::string err = RunSessionIteration(rng, false, &stats, &trace);
    ASSERT_EQ(err, "") << "seed=" << seed << ": " << err;
  }
}

namespace {

class ScopedEnvOverride {
 public:
  ScopedEnvOverride(const char* name, const char* value) : name_(name) {
    // NOLINTNEXTLINE(concurrency-mt-unsafe)
    if (const char* old = std::getenv(name)) {
      had_old_ = true;
      old_ = old;
    }
    // NOLINTNEXTLINE(concurrency-mt-unsafe)
    ::setenv(name_, value, 1);
  }
  ~ScopedEnvOverride() {
    if (had_old_) {
      // NOLINTNEXTLINE(concurrency-mt-unsafe)
      ::setenv(name_, old_.c_str(), 1);
    } else {
      // NOLINTNEXTLINE(concurrency-mt-unsafe)
      ::unsetenv(name_);
    }
  }
  ScopedEnvOverride(const ScopedEnvOverride&) = delete;
  ScopedEnvOverride& operator=(const ScopedEnvOverride&) = delete;
  ScopedEnvOverride(ScopedEnvOverride&&) = delete;
  ScopedEnvOverride& operator=(ScopedEnvOverride&&) = delete;

 private:
  const char* name_;
  bool had_old_{false};
  std::string old_;
};

}  // namespace

TEST(QueryDirectCoverageTest,
     SqlStatementsAliasesUnpivotTvfDatetimeAndSkipScanCoverage) {
  for (StatementType st :
       {StatementType::kCreateTable, StatementType::kDropTable,
        StatementType::kSelect, StatementType::kInsert, StatementType::kUpdate,
        StatementType::kDelete, StatementType::kMerge, StatementType::kAnalyze,
        StatementType::kAlterTable, StatementType::kCreateMaterializedView,
        StatementType::kDropMaterializedView, StatementType::kCreateView,
        StatementType::kDropView, StatementType::kCreateIndex,
        StatementType::kCreateFunction, StatementType::kCreateConstant}) {
    EXPECT_FALSE(StatementTypeName(st).empty());
  }

  for (InsertMode mode : {InsertMode::kDefault, InsertMode::kIgnore,
                          InsertMode::kUpdate, InsertMode::kReplace}) {
    std::vector<std::vector<Expression>> vals = {
        {ConstantValueExp(Value(1)), Expression{}},
        {ConstantValueExp(Value(2)), ConstantValueExp(Value("ok"))},
    };
    InsertStatement ins("ins_tbl", std::move(vals), {"id", "name"});
    ins.SetMode(mode);
    ins.SetAssertRowsModified(2);
    auto q = std::make_shared<SelectStatement>();
    q->SetSources({SelectSource("src_tbl", "s")});
    q->SetSelectList({NamedExpression("*", ColumnValueExp("*"))});
    ins.SetQuery(q);
    std::ostringstream oss;
    ins.Dump(oss);
    EXPECT_NE(oss.str().find("ins_tbl"), std::string::npos);
  }

  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL frontend binary unavailable";
  }

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("q_stmt_" + RandomString()));
  SqlEngine engine(*db);
  auto exec_ok = [&](TransactionContext& c, std::string_view sql) {
    auto res = engine.Execute(c, std::string(sql));
    ASSERT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    (void)res.Value().Collect();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
  };
  {
    TransactionContext ctx = db->BeginContext();
    exec_ok(ctx,
            "CREATE TABLE items (id INT64 PRIMARY KEY, "
            "x INT64, v INT64, extra STRING)");
    exec_ok(ctx, "CREATE TABLE ref_items (k INT64, id INT64)");
    exec_ok(ctx, "CREATE TABLE skip_t (c INT64, pad STRING)");
    std::string items_ins = "INSERT INTO items VALUES ";
    for (int64_t i = 0; i < 12; ++i) {
      if (i > 0) {
        items_ins += ", ";
      }
      items_ins += "(" + std::to_string(i) + ", " + std::to_string(i % 4) +
                   ", " + std::to_string(i * 10) + ", 'ex_" +
                   std::to_string(i) + "')";
    }
    exec_ok(ctx, items_ins);
    exec_ok(ctx, "INSERT INTO ref_items VALUES (1, 1), (2, 2)");
    ASSIGN_OR_ASSERT_FAIL(Table, stbl, db->GetTable(ctx, "skip_t"));
    for (int64_t i = 0; i < 150; ++i) {
      ASSERT_TRUE(
          stbl.Insert(ctx.txn_, Row({Value(i % 15), Value("p")})).HasValue());
    }
    exec_ok(ctx, "CREATE INDEX idx_skip_c ON skip_t(c)");
    exec_ok(ctx, "ANALYZE TABLE skip_t");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext w = db->BeginContext();
    exec_ok(w, "UPDATE items AS u SET u.v = u.v + 1 WHERE u.id > 2");
    exec_ok(w, "DELETE FROM items AS d WHERE d.id >= 10");
    ASSERT_SUCCESS(w.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  for (std::string_view sql : {
           "SELECT * EXCEPT(extra) FROM (SELECT id, x, v, extra FROM items) "
           "UNPIVOT(val FOR col IN (x AS 'x_col', v AS 'v_col'))",
           "SELECT * FROM (SELECT * FROM items) "
           "UNPIVOT(val FOR col IN (x, v))",
           "SELECT DATETIME '2024-06-30T23:59:60', DATETIME '2024-06-30 "
           "12:30:00', TIME '12:34:56', TIMESTAMP '2024-06-30 12:34:56 UTC'",
           "SELECT id FROM items WHERE (x, id) IN (SELECT k, id FROM "
           "ref_items)",
       }) {
    auto res = engine.Execute(ro, std::string(sql));
    ASSERT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    auto rows = res.Value().Collect();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    EXPECT_FALSE(rows.empty()) << sql;
  }

  for (std::string_view bad_sql : {
           "SELECT id FROM items WHERE x IN (SELECT k, id FROM ref_items)",
           "SELECT DATETIME '2024-13-01 00:00:00'",
           "SELECT TIME '25:00:00'",
       }) {
    auto res = engine.Execute(ro, std::string(bad_sql));
    if (res.HasValue()) {
      (void)res.Value().Collect();
      EXPECT_NE(res.Value().GetStatus(), Status::kSuccess) << bad_sql;
    }
  }

  {
    TransactionContext tvf_ctx = db->BeginContext();
    auto ctf = engine.Execute(
        tvf_ctx,
        "CREATE TABLE FUNCTION filter_items(a INT64, b INT64 DEFAULT 10) AS "
        "SELECT id, v FROM items WHERE x = a AND v > b");
    ASSERT_TRUE(ctf.HasValue()) << ctf.GetStatus();
    (void)ctf.Value().Collect();
    ASSERT_EQ(ctf.Value().GetStatus(), Status::kSuccess);
    auto r1 = engine.Execute(tvf_ctx, "SELECT * FROM filter_items(1)");
    ASSERT_TRUE(r1.HasValue()) << r1.GetStatus();
    (void)r1.Value().Collect();
    ASSERT_EQ(r1.Value().GetStatus(), Status::kSuccess);
    auto r_bad = engine.Execute(tvf_ctx, "SELECT * FROM filter_items()");
    if (r_bad.HasValue()) {
      (void)r_bad.Value().Collect();
    }
    EXPECT_EQ(tvf_ctx.Abort(), Status::kSuccess);
  }

  {
    const ScopedEnvOverride legacy_guard("TINYLAMB_EXEC_ENGINE", "legacy");
    auto res = engine.Execute(
        ro, "SELECT DISTINCT c FROM skip_t ORDER BY c DESC LIMIT 5");
    ASSERT_TRUE(res.HasValue()) << res.GetStatus();
    auto rows = res.Value().Collect();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess);
    EXPECT_EQ(rows.size(), 5U);
  }
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(QueryDirectCoverageTest,
     GroupedPipelineScalarSubqDeferDimPkJoinReductionAndOracleChecksCoverage) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL frontend binary unavailable";
  }

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("q_grp_" + RandomString()));
  SqlEngine engine(*db);
  auto exec_ok = [&](TransactionContext& c, std::string_view sql) {
    auto res = engine.Execute(c, std::string(sql));
    ASSERT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    (void)res.Value().Collect();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
  };
  {
    TransactionContext ctx = db->BeginContext();
    exec_ok(ctx,
            "CREATE TABLE fact_a (id INT64, k INT64, fk1 INT64, "
            "fk2 INT64, v INT64, d DOUBLE, dt DATE, s STRING)");
    exec_ok(ctx, "CREATE TABLE dim_p1 (id INT64 PRIMARY KEY, tag STRING)");
    exec_ok(ctx, "CREATE TABLE dim_p2 (id INT64 PRIMARY KEY, tag STRING)");
    exec_ok(ctx, "CREATE TABLE jr_l (id INT64, a INT64, s STRING)");
    exec_ok(ctx, "CREATE TABLE jr_r (id INT64, b INT64, t STRING)");
    std::string dp1_ins = "INSERT INTO dim_p1 VALUES ";
    std::string dp2_ins = "INSERT INTO dim_p2 VALUES ";
    std::string fa_ins = "INSERT INTO fact_a VALUES ";
    std::string jl_ins = "INSERT INTO jr_l VALUES ";
    std::string jr_ins = "INSERT INTO jr_r VALUES ";
    for (int64_t i = 1; i <= 12; ++i) {
      if (i > 1) {
        dp1_ins += ", ";
        dp2_ins += ", ";
        fa_ins += ", ";
        jl_ins += ", ";
        jr_ins += ", ";
      }
      dp1_ins +=
          "(" + std::to_string(i) + ", '" + (i % 2 == 0 ? "A" : "B") + "')";
      dp2_ins +=
          "(" + std::to_string(i) + ", '" + (i % 3 == 0 ? "X" : "Y") + "')";
      fa_ins += "(" + std::to_string(i) + ", " + std::to_string((i % 4) + 1) +
                ", " + std::to_string((i % 5) + 1) + ", " +
                std::to_string((i % 6) + 1) + ", " + std::to_string(i * 2) +
                ", " + std::to_string(static_cast<double>(i) * 1.5) +
                ", DATE '2026-01-01', 's_" + std::to_string(i % 3) + "')";
      jl_ins +=
          "(" + std::to_string(i) + ", " + std::to_string(i % 3) + ", 'l')";
      jr_ins +=
          "(" + std::to_string(i * 2) + ", " + std::to_string(i) + ", 'r')";
    }
    exec_ok(ctx, dp1_ins);
    exec_ok(ctx, dp2_ins);
    exec_ok(ctx, fa_ins);
    exec_ok(ctx, jl_ins);
    exec_ok(ctx, jr_ins);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  for (std::string_view sql : {
           "SELECT l.id FROM jr_l l LEFT JOIN jr_r r ON l.id = r.id "
           "WHERE CAST(r.b AS DOUBLE) = 1.0",
           "SELECT l.id FROM jr_l l LEFT JOIN jr_r r ON l.id = r.id "
           "WHERE ABS(r.b) = 1 AND LENGTH(r.t) > 0",
           "SELECT l.id FROM jr_l l LEFT JOIN jr_r r ON l.id = r.id "
           "WHERE LOWER(r.t) = 'r' AND (-r.b) < 0 AND (~r.b) < 0",
           "SELECT l.id FROM jr_l l LEFT JOIN jr_r r ON l.id = r.id "
           "WHERE 1 IN (r.b, r.id)",
           "SELECT l.id FROM jr_l l LEFT JOIN jr_r r ON l.id = r.id "
           "WHERE (r.b * 2) > 0 AND (r.b / 1) > 0 AND MOD(r.b, 2) >= 0",
           "SELECT l.id FROM jr_l l LEFT JOIN jr_r r ON l.id = r.id "
           "WHERE (r.b << 1) > 0 AND (r.b >> 0) > 0 AND (r.b ^ 1) >= 0",
           "SELECT l.id FROM jr_l l LEFT JOIN jr_r r ON l.id = r.id "
           "WHERE NOT (r.b - 1 = 0) AND NOT (r.b = 1 AND r.b = 2) "
           "AND NOT (r.b = 1 OR r.b = 2)",
           "SELECT k, dt, SUM(CASE WHEN v IN (2, 4, 6) THEN -v ELSE ~v END), "
           "AVG(CAST(v AS DOUBLE)) FROM fact_a GROUP BY k, dt ORDER BY k",
           "SELECT k, ARRAY[k, k + 1] AS arr FROM fact_a GROUP BY k",
           "WITH sc AS (SELECT MAX(id) AS m FROM dim_p1) "
           "SELECT b.k, MIN(sc.m), MAX(sc.m) + 1 FROM fact_a b, sc "
           "GROUP BY b.k HAVING MIN(sc.m) > 0 ORDER BY MIN(sc.m)",
           "SELECT DISTINCT ON (b.k) b.k, MIN(sc.m) FROM fact_a b, "
           "(SELECT MAX(id) AS m FROM dim_p1) sc GROUP BY b.k",
           "SELECT j1.tag1, j2.tag2, COUNT(*) FROM "
           "(SELECT p1.id AS pid, d1.tag AS tag1 FROM "
           "(SELECT id, fk1 FROM fact_a) p1 JOIN dim_p1 d1 ON p1.fk1 = d1.id) "
           "j1, "
           "(SELECT p2.id AS pid, d2.tag AS tag2 FROM "
           "(SELECT id, fk2 FROM fact_a) p2 JOIN dim_p2 d2 ON p2.fk2 = d2.id) "
           "j2 "
           "WHERE j1.pid = j2.pid GROUP BY j1.tag1, j2.tag2",
           "SELECT f1.id, d.tag FROM fact_a f1 JOIN dim_p1 d ON f1.fk1 = d.id "
           "EXCEPT DISTINCT "
           "SELECT f2.id, d2.tag FROM fact_a f2 JOIN dim_p1 d2 ON f2.fk2 = "
           "d2.id",
           "SELECT f1.id, d.tag FROM fact_a f1 JOIN dim_p1 d ON f1.fk1 = d.id "
           "INTERSECT DISTINCT "
           "SELECT f2.id, d2.tag FROM fact_a f2 JOIN dim_p1 d2 ON f2.fk2 = "
           "d2.id",
           "SELECT g.fk1, d.tag, SUM(g.sv) FROM "
           "(SELECT a.fk1, SUM(b.v) AS sv FROM fact_a a JOIN fact_a b "
           "ON a.id = b.id GROUP BY a.fk1) g "
           "JOIN dim_p1 d ON g.fk1 = d.id WHERE d.tag = 'A' "
           "GROUP BY g.fk1, d.tag",
       }) {
    auto res = engine.Execute(ro, std::string(sql));
    ASSERT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    (void)res.Value().Collect();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
  }

  std::string report;
  EXPECT_FALSE(
      CheckTlp(*db, ro, {"SELECT id FROM fact_a WHERE v > 4"}, &report, true));
  EXPECT_TRUE(
      CheckTlp(*db, ro,
               {"SELECT id FROM fact_a", "SELECT id FROM fact_a WHERE v > 100",
                "SELECT id FROM fact_a WHERE v <= 100",
                "SELECT id FROM fact_a WHERE v IS NULL"},
               &report, true));
  EXPECT_TRUE(
      CheckTlp(*db, ro,
               {"SELECT id FROM fact_a", "SELECT id FROM fact_a WHERE v > 100",
                "SELECT id FROM fact_a WHERE v <= 10",
                "SELECT id FROM fact_a WHERE v IS NULL"},
               &report, true));
  EXPECT_TRUE(
      CheckTlpAgg(*db, ro,
                  {"SELECT k, SUM(v) FROM fact_a GROUP BY k",
                   "SELECT k, SUM(v) FROM fact_a WHERE v > 0 GROUP BY k",
                   "SELECT k, SUM(v) FROM fact_a WHERE NOT (v > 0) GROUP BY k",
                   "SELECT k, SUM(v) FROM fact_a WHERE v IS NULL GROUP BY k"},
                  &report, true));
  EXPECT_TRUE(CheckUnionAll(
      *db, ro,
      {"SELECT id FROM fact_a WHERE k = 1 UNION ALL SELECT id FROM fact_a "
       "WHERE k = 2"},
      &report, true));
  EXPECT_TRUE(CheckSubq(
      *db, ro,
      {"SELECT id FROM fact_a WHERE fk1 IN (SELECT id FROM dim_p1)",
       "SELECT id FROM fact_a f WHERE EXISTS (SELECT 1 FROM dim_p1 d WHERE "
       "d.id = f.fk1)"},
      &report, true));
  EXPECT_TRUE(CheckExpected(*db, ro, {"SELECT COUNT(*) FROM dim_p1"}, {"12"},
                            false, "cnt", &report, true));
  EXPECT_TRUE(CheckExpected(*db, ro, {"SELECT COUNT(*) FROM dim_p1"}, {"999"},
                            true, "cnt_bad", &report, true));
  EXPECT_FALSE(CheckExpected(*db, ro, {"SELECT no_such_col FROM dim_p1"}, {"1"},
                             false, "cnt_err", &report, true));
  EXPECT_TRUE(CheckPair(*db, ro,
                        {"SELECT id FROM dim_p1 ORDER BY id LIMIT 3",
                         "SELECT id FROM dim_p1 ORDER BY id LIMIT 3"},
                        "pair_ok", &report, true));
  EXPECT_TRUE(CheckPair(*db, ro,
                        {"SELECT id FROM dim_p1 ORDER BY id LIMIT 2",
                         "SELECT id FROM dim_p1 ORDER BY id LIMIT 3"},
                        "pair_bad", &report, true));
  EXPECT_FALSE(CheckPair(*db, ro,
                         {"SELECT no_such_col FROM dim_p1",
                          "SELECT id FROM dim_p1 ORDER BY id LIMIT 3"},
                         "pair_err", &report, true));
  EXPECT_NE(report.find("cnt_bad MISMATCH"), std::string::npos);
  EXPECT_NE(report.find("pair_bad MISMATCH"), std::string::npos);
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(QueryDirectCoverageTest,
     TvfParamTypesUnwrapStarSharedDimUnionBridgePipelineAndLegacySortCoverage) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL frontend binary unavailable";
  }

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("q_ext_" + RandomString()));
  SqlEngine engine(*db);
  auto exec_ok = [&](TransactionContext& c, std::string_view sql) {
    auto res = engine.Execute(c, std::string(sql));
    ASSERT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    (void)res.Value().Collect();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
  };
  {
    TransactionContext ctx = db->BeginContext();
    exec_ok(ctx,
            "CREATE TABLE t_main (id INT64, k INT64, fk1 INT64, fk2 INT64, "
            "v INT64, d DOUBLE, s STRING)");
    exec_ok(ctx, "CREATE TABLE dim_s (id INT64 PRIMARY KEY, tag STRING)");
    exec_ok(ctx, "CREATE TABLE j_tbl (id INT64, payload JSON)");
    std::string m_ins = "INSERT INTO t_main VALUES ";
    std::string d_ins = "INSERT INTO dim_s VALUES ";
    std::string j_ins = "INSERT INTO j_tbl VALUES ";
    for (int64_t i = 1; i <= 12; ++i) {
      if (i > 1) {
        m_ins += ", ";
        d_ins += ", ";
        j_ins += ", ";
      }
      m_ins += "(" + std::to_string(i) + ", " + std::to_string(i % 4) + ", " +
               std::to_string((i % 5) + 1) + ", " +
               std::to_string(((i + 1) % 5) + 1) + ", " +
               std::to_string(i * 3) + ", " +
               std::to_string(static_cast<double>(i) * 1.25) + ", 's_" +
               std::to_string(i % 3) + "')";
      d_ins +=
          "(" + std::to_string(i) + ", '" + (i % 2 == 0 ? "A" : "B") + "')";
      j_ins += "(" + std::to_string(i) +
               ", JSON '{\"a\":" + std::to_string(i * 2) +
               R"(,"nested":{"k":)" + std::to_string(i) + "}}')";
    }
    exec_ok(ctx, m_ins);
    exec_ok(ctx, d_ins);
    exec_ok(ctx, j_ins);
    exec_ok(ctx,
            "CREATE TABLE FUNCTION rich_tvf(a INT64, b INT64 DEFAULT 10) AS "
            "SELECT id, -a AS neg_a, ~a AS inv_a, CAST(a AS DOUBLE) AS da, "
            "CASE WHEN k = a THEN b ELSE 0 END AS c_ab, "
            "ABS(v) AS av, (a BETWEEN 1 AND b) AS bt, "
            "(SELECT MAX(v) FROM t_main) AS mx, "
            "ARRAY[a, b] AS arr, "
            "SUM(v) OVER (PARTITION BY k ORDER BY id) AS wsum "
            "FROM t_main WHERE (NOT (k = 99)) AND (k IN (a, b))");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  for (std::string_view sql : {
           "SELECT * FROM rich_tvf(1)",
           "SELECT JSON '{\"a\":1}', NUMERIC '12.5', BIGNUMERIC '99.25', b'hi'",
           "SELECT a.c1, COUNT(*) FROM (SELECT k + 1 AS c1, * FROM t_main) a "
           "GROUP BY a.c1",
           "SELECT j1.tag1, j2.tag2, COUNT(*) FROM "
           "(SELECT p1.id AS pid, d1.id AS did, d1.tag AS tag1 FROM "
           "(SELECT id, fk1 FROM t_main) p1 JOIN dim_s d1 ON p1.fk1 = d1.id) "
           "j1, "
           "(SELECT p2.id AS pid, d2.id AS did, d2.tag AS tag2 FROM "
           "(SELECT id, fk2 FROM t_main) p2 JOIN dim_s d2 ON p2.fk2 = d2.id) "
           "j2 "
           "WHERE j1.pid = j2.pid AND j1.did = j2.did GROUP BY j1.tag1, "
           "j2.tag2",
           "SELECT b.k, COUNT(*) FROM "
           "(SELECT id, fk1 AS fk FROM t_main UNION DISTINCT "
           "SELECT id, fk2 AS fk FROM t_main) u "
           "JOIN dim_s d ON u.fk = d.id "
           "JOIN t_main b ON u.id = b.id "
           "WHERE d.tag = 'A' GROUP BY b.k",
           "SELECT u.uid, d.tag FROM "
           "(SELECT id AS uid, fk1 FROM "
           "(SELECT id, fk1 FROM t_main UNION ALL "
           "SELECT id, fk2 FROM t_main)) u "
           "JOIN dim_s d ON u.uid = d.id WHERE d.id BETWEEN 1 AND 3",
           "SELECT t_main.k, "
           "CASE WHEN SUM(v) > 5 THEN CAST(COUNT(*) AS DOUBLE) ELSE 0.0 END, "
           "ABS(SUM(v)), -COUNT(*), ARRAY[t_main.k, SUM(v)] "
           "FROM t_main GROUP BY k "
           "HAVING (NOT (-COUNT(*) > 0)) AND (SUM(v) IN (3, 6, 9, 12, 15, 18, "
           "21, 24, 27, 30, 33, 36, 39, 42, 45)) "
           "ORDER BY SUM(v) DESC",
           "SELECT k, COUNT(DISTINCT v), STRING_AGG(s, ',' ORDER BY s), "
           "CORR(d, CAST(v AS DOUBLE)) FROM t_main GROUP BY k",
           "SELECT payload.a, payload.nested.k FROM j_tbl WHERE payload.a > 5",
       }) {
    auto res = engine.Execute(ro, std::string(sql));
    ASSERT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    (void)res.Value().Collect();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
  }

  {
    const ScopedEnvOverride legacy_guard("TINYLAMB_EXEC_ENGINE", "legacy");
    for (std::string_view sql : {
             "SELECT DISTINCT k FROM t_main",
             "SELECT k, v FROM t_main ORDER BY v DESC LIMIT 3",
             "SELECT k, v FROM t_main ORDER BY k LIMIT 2 WITH TIES",
         }) {
      auto res = engine.Execute(ro, std::string(sql));
      ASSERT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
      (void)res.Value().Collect();
      ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    }
  }
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(QueryDirectCoverageTest,
     DumpToggleBitsPipelineCoreUnwrapStarAndSelectAsCoverage) {
  {
    std::ostringstream oss;
    SelectStatement sel;
    sel.SetSelectList({NamedExpression("a", Col("t", "id"))});
    SelectSource s("t", "t");
    TableSampleSpec smp;
    smp.method = TableSampleMethod::kSystem;
    smp.unit = TableSampleUnit::kRows;
    smp.size = ConstantValueExp(Value(5));
    s.sample = smp;
    sel.SetSources({s});
    sel.SetForUpdate(true);
    sel.SetDistinct(true);
    sel.SetDistinctOn({Col("t", "k"), Expression{}});
    sel.SetGroupAll(true);
    sel.SetGroupBy({Col("t", "k"), Expression{}});
    sel.SetHaving(BinaryExpressionExp(Col("t", "k"), BinaryOperation::kEquals,
                                      ConstantValueExp(Value(1))));
    sel.SetQualify(BinaryExpressionExp(Col("t", "id"), BinaryOperation::kEquals,
                                       ConstantValueExp(Value(1))));
    sel.SetOrderBy(
        {{Col("t", "id"), true, false}, {Expression{}, false, true}});
    sel.SetLimit(10);
    sel.SetOffset(2);
    auto cte = std::make_shared<SelectStatement>();
    cte->SetSources({SelectSource("t", "t")});
    cte->SetSelectList({NamedExpression("id", Col("t", "id"))});
    sel.AddRecursiveWithQuery("r_cte", cte);
    sel.Dump(oss);
    sel.SetWhereClause(BinaryExpressionExp(
        Col("t", "id"), BinaryOperation::kEquals, ConstantValueExp(Value(1))));
    sel.Dump(oss);
    EXPECT_NE(oss.str().find("RECURSIVE"), std::string::npos);

    UpdateStatement upd("t",
                        {{ColumnName("", "v"), ConstantValueExp(Value(1))},
                         {ColumnName("", "k"), Expression{}}},
                        Expression{});
    upd.SetAlias("tu");
    upd.SetAssertRowsModified(1);
    upd.SetNestedItems({NestedDmlItem{.kind = NestedDmlItem::Kind::kUpdate,
                                      .target_path = "arr",
                                      .predicate = nullptr,
                                      .set_value = Expression{},
                                      .insert_values = {},
                                      .insert_query = {},
                                      .assert_rows_modified = 1}});
    std::ostringstream upd_oss;
    upd.Dump(upd_oss);
    UpdateStatement upd2(
        "t", {{ColumnName("", "v"), ConstantValueExp(Value(2))}},
        BinaryExpressionExp(Col("t", "id"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(1))));
    upd2.Dump(upd_oss);
    EXPECT_NE(upd_oss.str().find("nested_dml=1"), std::string::npos);

    MergeStatement mrg(
        "t", cte, "s",
        BinaryExpressionExp(Col("t", "id"), BinaryOperation::kEquals,
                            Col("s", "id")));
    mrg.SetTargetAlias("tt");
    mrg.SetDesugaredFromUpdate(true);
    std::ostringstream mrg_oss;
    mrg.Dump(mrg_oss);
    EXPECT_NE(mrg_oss.str().find("desugared_from_update=true"),
              std::string::npos);

    DeleteStatement del("t", Expression{});
    del.SetAlias("dt");
    del.SetAssertRowsModified(1);
    std::ostringstream del_oss;
    del.Dump(del_oss);
    DeleteStatement del2(
        "t", BinaryExpressionExp(Col("t", "id"), BinaryOperation::kEquals,
                                 ConstantValueExp(Value(1))));
    del2.Dump(del_oss);
    EXPECT_NE(del_oss.str().find("assert_rows_modified=1"), std::string::npos);
  }

  {
    const uint64_t base_bits = CurrentPlanOptToggleBits();
    std::vector<std::unique_ptr<ScopedEnvOverride>> guards;
    for (const char* name : {
             "TINYLAMB_DISABLE_BYTECODE",
             "TINYLAMB_DISABLE_QUALIFY_PUSHDOWN",
             "TINYLAMB_DISABLE_DISTINCT_ON_TOP1",
             "TINYLAMB_DISABLE_OUTER_OR_BRANCHES",
             "TINYLAMB_DISABLE_OUTER_FETCH_TIES",
             "TINYLAMB_DISABLE_OUTER_JOIN_COUNTS",
             "TINYLAMB_DISABLE_WINDOW_DISTINCT_INVERSE",
             "TINYLAMB_DISABLE_NTH_NON_NULL_FRAME",
             "TINYLAMB_DISABLE_RANGE_DISTINCT_INDEX",
             "TINYLAMB_DISABLE_QUANTIFIED_RANGE_SUMMARY",
             "TINYLAMB_DISABLE_DEMAND_SCALAR",
             "TINYLAMB_DISABLE_SKYLINE_ANTIJOIN",
             "TINYLAMB_DISABLE_INTERVAL_COUNT_SWEEP",
             "TINYLAMB_DISABLE_PACKED_ORDER_KEY",
             "TINYLAMB_DISABLE_WINDOW_HALO",
             "TINYLAMB_DISABLE_GROUPED_JOIN_FUSION",
             "TINYLAMB_DISABLE_BLOCK_KLEENE",
         }) {
      guards.push_back(std::make_unique<ScopedEnvOverride>(name, "1"));
    }
    const uint64_t toggled_bits = CurrentPlanOptToggleBits();
    EXPECT_NE(toggled_bits, base_bits);
    const std::string key = PlanCacheKeyWithOptBits("fp", toggled_bits);
    EXPECT_FALSE(key.empty());
  }

  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL frontend binary unavailable";
  }

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("q_pipe_" + RandomString()));
  SqlEngine engine(*db);
  auto exec_ok = [&](TransactionContext& c, std::string_view sql) {
    auto res = engine.Execute(c, std::string(sql));
    ASSERT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    (void)res.Value().Collect();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
  };
  {
    TransactionContext ctx = db->BeginContext();
    exec_ok(ctx, "CREATE TABLE gp_t (id INT64, k INT64, v INT64, d DOUBLE)");
    exec_ok(ctx,
            "INSERT INTO gp_t VALUES (1, 1, 10, 1.5), (2, 1, 20, 2.5), "
            "(3, 2, 30, 3.5), (4, 2, 40, 4.5)");
    exec_ok(ctx, "CREATE TABLE v_tbl (doc JSON)");
    exec_ok(ctx,
            "INSERT INTO v_tbl VALUES (JSON '{\"a\": 1, \"b\": \"hi\"}'), "
            "(JSON '{\"a\": 2, \"b\": \"yo\"}')");
    exec_ok(ctx, "CREATE TABLE st_tbl (id INT64, st JSON)");
    exec_ok(ctx,
            R"(INSERT INTO st_tbl VALUES (1, JSON '{"a": 10, "b": "x"}'))");
    exec_ok(ctx,
            "CREATE VIEW v_cmt AS SELECT /* blk */ 1 AS a, '-- not' AS b, "
            "\"# ok\" AS c -- line\n");
    exec_ok(ctx,
            "CREATE TABLE FUNCTION tvf_clauses(a INT64) AS "
            "SELECT k, COUNT(*) AS cnt FROM gp_t WHERE k >= a "
            "GROUP BY k HAVING COUNT(*) > 0 "
            "UNION ALL SELECT k, v FROM gp_t WHERE k = a");
    exec_ok(ctx,
            "CREATE TABLE FUNCTION tvf_dq(a INT64) AS "
            "SELECT DISTINCT ON (k) k, id FROM gp_t WHERE k >= a "
            "QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY id) = 1 "
            "ORDER BY k DESC");
    exec_ok(ctx,
            "UPDATE v_tbl AS u SET u.doc = JSON '{\"a\": 3}' WHERE "
            "JSON_VALUE(u.doc, '$.a') = '1'");
    for (std::string_view maybe_upd : {
             "UPDATE v_tbl SET doc = JSON '{\"a\": 4}' WHERE a = 2",
             "UPDATE st_tbl AS u SET u.id = 2 WHERE u.st.a > 0",
         }) {
      auto r = engine.Execute(ctx, std::string(maybe_upd));
      if (r.HasValue()) {
        (void)r.Value().Collect();
      }
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  {
    auto inner = std::make_shared<SelectStatement>();
    inner->SetSources({SelectSource("gp_t", "g")});
    inner->SetSelectList({
        NamedExpression(
            "c1", BinaryExpressionExp(Col("g", "k"), BinaryOperation::kAdd,
                                      ConstantValueExp(Value(1)))),
        NamedExpression("", ColumnValueExp("*")),
    });
    SelectStatement outer;
    outer.SetSources(
        {SelectSource("", "sq1", inner, JoinType::kCross, nullptr)});
    outer.SetSelectList({NamedExpression("c1", Col("sq1", "c1")),
                         NamedExpression("id", Col("sq1", "id"))});
    (void)DeferUniqueDimJoinPastGroupBy(&outer, ro);
  }

  {
    auto& budget = ProcessMemoryBudget::Global();
    const size_t prev_op = budget.OpMemoryOverrideBytes();
    budget.SetTestOpMemoryBytes(1024ULL * 1024ULL);
    for (std::string_view sql : {
             "SELECT k, "
             "CASE WHEN SUM(v) > 5 THEN CAST(COUNT(*) AS DOUBLE) ELSE 0.0 "
             "END AS cs, "
             "ABS(SUM(v)), -COUNT(*), ~COUNT(*), "
             "ARRAY[k, SUM(v)] AS arr, "
             "(SUM(v) IN (30, 70)) AS in_hit "
             "FROM gp_t GROUP BY k "
             "HAVING (NOT (-COUNT(*) > 0)) AND "
             "(CASE WHEN SUM(v) > 0 THEN 1 ELSE 0 END = 1) "
             "ORDER BY (SUM(v) + 1) DESC",
         }) {
      auto res = engine.Execute(ro, std::string(sql));
      ASSERT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
      (void)res.Value().Collect();
      ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    }
    budget.SetTestOpMemoryBytes(prev_op);
  }

  for (std::string_view sql : {
           "SELECT AS STRUCT id, k FROM gp_t ORDER BY id LIMIT 2",
           "SELECT (k = 1) IS TRUE, (k = 1) IS FALSE, (k = 1) IS UNKNOWN, "
           "(k = 1) IS NOT UNKNOWN FROM gp_t",
           "SELECT * FROM tvf_clauses(1)",
           "SELECT * FROM tvf_dq(1)",
           "SELECT * FROM v_cmt",
           "WITH w1 AS (SELECT id FROM gp_t), w2 AS (SELECT id FROM w1) "
           "SELECT * FROM w2",
       }) {
    auto res = engine.Execute(ro, std::string(sql));
    ASSERT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    (void)res.Value().Collect();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
  }
  {
    engine.SetForceRelationalFallback(true);
    for (std::string_view sql : {
             "SELECT k, v FROM gp_t ORDER BY k LIMIT 2 WITH TIES",
             "SELECT k, v FROM gp_t ORDER BY v DESC LIMIT 3",
         }) {
      auto res = engine.Execute(ro, std::string(sql));
      ASSERT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
      (void)res.Value().Collect();
      ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    }
    engine.SetForceRelationalFallback(false);
  }
  {
    auto bad_null_arith = engine.Execute(ro, "SELECT NULL + 1");
    if (bad_null_arith.HasValue()) {
      (void)bad_null_arith.Value().Collect();
    }
  }

  std::string report;
  EXPECT_TRUE(CheckTlpAgg(
      *db, ro,
      {"SELECT k, COUNT(*), SUM(v) FROM gp_t GROUP BY k",
       "SELECT k, COUNT(*), SUM(v) FROM gp_t WHERE v > 100 GROUP BY k",
       "SELECT k, COUNT(*), SUM(v) FROM gp_t WHERE v <= 10 GROUP BY k",
       "SELECT k, COUNT(*), SUM(v) FROM gp_t WHERE v IS NULL GROUP BY k"},
      &report, true));
  OracleTrace rec_trace;
  rec_trace.recursive = "SELECT COUNT(*) FROM gp_t";
  rec_trace.recursive_expect = "[999]";
  EXPECT_TRUE(CheckRecursive(*db, ro, rec_trace, &report, true));
  EXPECT_NE(report.find("AGG-TLP MISMATCH"), std::string::npos);
  EXPECT_NE(report.find("RECURSIVE MISMATCH"), std::string::npos);
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(QueryDirectCoverageTest,
     FuzzScopedDbIndexSpecAndLargeRewritePathsCoverage) {
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db_idx,
                          Database::Create("q_idx_" + RandomString()));
    TransactionContext ctx = db_idx->BeginContext();
    ASSERT_SUCCESS(
        db_idx
            ->CreateTable(ctx,
                          Schema("t_idx", {Column("a", ValueType::kInt64),
                                           Column("b", ValueType::kInt64),
                                           Column("c", ValueType::kVarChar)}))
            .GetStatus());
    EXPECT_TRUE(ApplyIndexSpec(
        *db_idx, ctx, "CREATE UNIQUE INDEX ui ON t_idx(a, b) INCLUDE(c)"));
    EXPECT_TRUE(ApplyIndexSpec(*db_idx, ctx, "CREATE INDEX ni ON  t_idx(b)"));
    EXPECT_FALSE(ApplyIndexSpec(*db_idx, ctx, "DROP INDEX ui"));
    EXPECT_FALSE(ApplyIndexSpec(*db_idx, ctx, "CREATE INDEX bad(a)"));
    EXPECT_FALSE(ApplyIndexSpec(*db_idx, ctx, "CREATE INDEX bad ON t_idx"));
    EXPECT_FALSE(ApplyIndexSpec(*db_idx, ctx, "CREATE INDEX bad ON t_idx(a"));
    EXPECT_FALSE(
        ApplyIndexSpec(*db_idx, ctx, "CREATE INDEX bad ON t_idx(a) INCLUDE(b"));
    EXPECT_FALSE(ApplyIndexSpec(*db_idx, ctx, "CREATE INDEX bad ON none(a)"));
    EXPECT_FALSE(
        ApplyIndexSpec(*db_idx, ctx, "CREATE INDEX bad ON t_idx(missing)"));
    EXPECT_FALSE(ApplyIndexSpec(
        *db_idx, ctx, "CREATE INDEX bad ON t_idx(a) INCLUDE(missing)"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL frontend binary unavailable";
  }

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("q_lrw_" + RandomString()));
  SqlEngine engine(*db);
  auto exec_ok = [&](TransactionContext& c, std::string_view sql) {
    auto res = engine.Execute(c, std::string(sql));
    ASSERT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    (void)res.Value().Collect();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
  };
  {
    TransactionContext ctx = db->BeginContext();
    exec_ok(ctx,
            "CREATE TABLE big_fact (id INT64, k INT64, fk1 INT64, fk2 INT64, "
            "v INT64)");
    exec_ok(ctx, "CREATE TABLE dim_u (id INT64 PRIMARY KEY, tag STRING)");
    ASSIGN_OR_ASSERT_FAIL(Table, bf, db->GetTable(ctx, "big_fact"));
    ASSIGN_OR_ASSERT_FAIL(Table, du, db->GetTable(ctx, "dim_u"));
    for (int64_t i = 1; i <= 12; ++i) {
      ASSERT_TRUE(
          du.Insert(ctx.txn_, Row({Value(i), Value(i % 2 == 0 ? "A" : "B")}))
              .HasValue());
    }
    for (int64_t i = 1; i <= 240; ++i) {
      ASSERT_TRUE(
          bf.Insert(ctx.txn_, Row({Value(i), Value(i % 6), Value((i % 12) + 1),
                                   Value(((i + 3) % 12) + 1), Value(i * 5)}))
              .HasValue());
    }
    exec_ok(ctx, "ANALYZE TABLE big_fact");
    exec_ok(ctx, "ANALYZE TABLE dim_u");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  for (std::string_view sql : {
           "SELECT DISTINCT b.k FROM "
           "(SELECT id, fk1 AS fk FROM big_fact UNION ALL "
           "SELECT id, fk2 AS fk FROM big_fact) u "
           "JOIN dim_u d ON u.fk = d.id "
           "JOIN big_fact b ON u.id = b.id "
           "WHERE d.tag = 'A'",
           "SELECT DISTINCT b.k, d.tag FROM "
           "(SELECT id, fk1 AS fk FROM big_fact UNION ALL "
           "SELECT id, fk2 AS fk FROM big_fact) u "
           "JOIN dim_u d ON u.fk = d.id "
           "JOIN big_fact b ON u.id = b.id "
           "WHERE d.tag = 'A'",
           "SELECT DISTINCT f.fk2, d.tag FROM big_fact f, dim_u d "
           "WHERE f.fk1 = d.id "
           "INTERSECT ALL "
           "SELECT DISTINCT f.fk2, d.tag FROM big_fact f, dim_u d "
           "WHERE f.fk1 = d.id",
           "SELECT j1.tag1, j2.tag2, COUNT(*) FROM "
           "(SELECT p1.id AS pid, d1.id AS did, d1.tag AS tag1 FROM "
           "(SELECT id, fk1 FROM big_fact GROUP BY id, fk1) p1, dim_u d1 "
           "WHERE p1.fk1 = d1.id) j1, "
           "(SELECT p2.id AS pid, d2.id AS did, d2.tag AS tag2 FROM "
           "(SELECT id, fk2 FROM big_fact GROUP BY id, fk2) p2, dim_u d2 "
           "WHERE p2.fk2 = d2.id) j2 "
           "WHERE j1.pid = j2.pid AND j1.did = j2.did "
           "GROUP BY j1.tag1, j2.tag2",
       }) {
    auto res = engine.Execute(ro, std::string(sql));
    ASSERT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    (void)res.Value().Collect();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
  }
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(QueryDirectCoverageTest, DdlAlterMergeAndMaterializedViewCoverage) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL frontend binary unavailable";
  }

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("q_ddl_" + RandomString()));
  SqlEngine engine(*db);
  auto exec_ok = [&](TransactionContext& c, std::string_view sql) {
    auto res = engine.Execute(c, std::string(sql));
    ASSERT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    (void)res.Value().Collect();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
  };
  {
    TransactionContext ctx = db->BeginContext();
    exec_ok(ctx, "CREATE TABLE m_tgt (id INT64, v INT64, tag STRING)");
    exec_ok(ctx, "CREATE TABLE m_src (id INT64, v INT64, tag STRING)");
    exec_ok(
        ctx,
        "INSERT INTO m_tgt VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c')");
    exec_ok(
        ctx,
        "INSERT INTO m_src VALUES (1, 100, 'au'), (2, -1, 'bd'), (4, 40, 'd')");
    exec_ok(
        ctx,
        "MERGE INTO m_tgt USING m_src AS s ON m_tgt.id = s.id "
        "WHEN MATCHED AND s.v < 0 THEN DELETE "
        "WHEN MATCHED THEN UPDATE SET v = s.v, tag = s.tag "
        "WHEN NOT MATCHED THEN INSERT (id, v, tag) VALUES (s.id, s.v, s.tag) "
        "WHEN NOT MATCHED BY SOURCE AND m_tgt.id = 3 THEN DELETE");
    exec_ok(ctx, "ALTER TABLE m_tgt RENAME COLUMN tag TO tag2");
    exec_ok(ctx, "ALTER TABLE m_tgt RENAME COLUMN tag2 TO tag");
    exec_ok(ctx, "ALTER TABLE m_tgt RENAME TO m_tgt2");
    exec_ok(ctx,
            "CREATE MATERIALIZED VIEW IF NOT EXISTS mv_m AS "
            "SELECT id, SUM(v) AS sv FROM m_tgt2 GROUP BY id");
    exec_ok(ctx, "SELECT * FROM mv_m");
    exec_ok(ctx, "DROP MATERIALIZED VIEW IF EXISTS mv_m");
    exec_ok(ctx, "CREATE VIEW IF NOT EXISTS v_m AS SELECT id, tag FROM m_tgt2");
    exec_ok(ctx, "SELECT * FROM v_m");
    exec_ok(ctx, "DROP VIEW IF EXISTS v_m");
    exec_ok(ctx, "DROP TABLE IF EXISTS m_tgt2");
    exec_ok(ctx, "DROP TABLE IF EXISTS nonexistent_tbl");
    exec_ok(ctx, "CREATE TABLE m_ctas AS SELECT id, v FROM m_src");
    exec_ok(ctx, "UPDATE m_src SET v = 99 WHERE id = 1 ASSERT_ROWS_MODIFIED 1");
    exec_ok(ctx, "DELETE FROM m_src WHERE id = 999 ASSERT_ROWS_MODIFIED 0");
    exec_ok(ctx, "CREATE TABLE m_updf (id INT64, v INT64, tag STRING)");
    exec_ok(ctx, "INSERT INTO m_updf VALUES (1, 10, 'x'), (4, 10, 'y')");
    exec_ok(ctx,
            "UPDATE m_updf SET v = s.v FROM m_src s WHERE m_updf.id = s.id");
    exec_ok(ctx, "EXPLAIN SELECT id FROM m_src");
    exec_ok(ctx, "EXPLAIN ANALYZE SELECT id FROM m_src");
    exec_ok(ctx, "DROP TABLE m_ctas");
    exec_ok(ctx, "DROP TABLE m_updf");
    exec_ok(ctx, "CREATE INDEX idx_msrc ON m_src(id)");

    const bool prev_pk_mode = SqlEngine::CompliancePrimaryKeyMode();
    SqlEngine::SetCompliancePrimaryKeyMode(true);
    exec_ok(ctx, "CREATE TABLE pk_c (id INT64, v INT64, s STRING)");
    exec_ok(ctx, "INSERT INTO pk_c VALUES (1, 10, 'a')");
    exec_ok(ctx, "INSERT OR IGNORE INTO pk_c VALUES (1, 20, 'b')");
    exec_ok(ctx, "INSERT OR REPLACE INTO pk_c VALUES (1, 30, 'c')");
    exec_ok(ctx, "INSERT OR UPDATE INTO pk_c VALUES (1, 40, 'd')");
    SqlEngine::SetCompliancePrimaryKeyMode(prev_pk_mode);

    for (std::string_view err_sql : {
             "DROP TABLE missing_no_if",
             "DROP VIEW missing_v",
             "DROP MATERIALIZED VIEW missing_mv",
             "CREATE INDEX bad_i ON missing_t(id)",
             "MERGE INTO m_src USING m_src AS s ON m_src.id = s.id "
             "WHEN NOT MATCHED THEN INSERT (id, v, tag) VALUES (s.id, s.v, "
             "s.tag) WHEN NOT MATCHED THEN INSERT (id, v, tag) VALUES (s.id, "
             "s.v, s.tag)",
         }) {
      auto r = engine.Execute(ctx, std::string(err_sql));
      if (r.HasValue()) {
        (void)r.Value().Collect();
      }
    }
    ASSERT_SUCCESS(ctx.PreCommit());

    TransactionContext xctx = db->BeginContext();
    OracleTrace xtrace;
    xtrace.table = "m_src";
    xtrace.setup = {"CREATE TABLE m_src (id INT64, v INT64, tag STRING);"};
    xtrace.xmode_probes = {
        "SELECT id, SUM(v) FROM m_src GROUP BY id ORDER BY id",
        "SELECT id FROM m_src WHERE v > 10 ORDER BY id",
    };
    std::string xreport;
    EXPECT_TRUE(CheckXMode(*db, xctx, xtrace, &xreport, true));
    ASSERT_SUCCESS(xctx.PreCommit());
  }

  {
    std::ostringstream doss;
    AlterTableStatement alt1(
        "t1", AlterTableAction{.kind = AlterTableAction::Kind::kRenameTo,
                               .new_name = "t2",
                               .old_column = "",
                               .if_exists = false});
    AlterTableStatement alt2(
        "t1", AlterTableAction{.kind = AlterTableAction::Kind::kRenameColumn,
                               .new_name = "c2",
                               .old_column = "c1",
                               .if_exists = false});
    alt1.Dump(doss);
    alt2.Dump(doss);

    CreateIndexStatement cidx("idx1", "t1", {"a", "b"}, {"c", "d"}, true, true);
    cidx.Dump(doss);

    auto q_ct = std::make_shared<SelectStatement>();
    q_ct->SetSources({SelectSource("t1", "t1")});
    q_ct->SetSelectList({NamedExpression("a", Col("t1", "a"))});
    CreateTableStatement ct(
        "t_new",
        {Column("a", ValueType::kInt64), Column("b", ValueType::kVarChar)}, {},
        q_ct, true, true);
    ct.SetEngine("lstable");
    ct.SetPrimaryKeyColumns({"a"});
    ct.Dump(doss);
    EXPECT_NE(doss.str().find("idx1"), std::string::npos);
  }
}

}  // namespace
}  // namespace tinylamb
