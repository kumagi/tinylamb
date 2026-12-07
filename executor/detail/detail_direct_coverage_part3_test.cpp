/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <cstdint>
#include <limits>
#include <memory>
#include <span>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/columnar_join.hpp"
#include "executor/detail/columnar_table.hpp"
#include "executor/detail/columnar_tlcs_fast_path.hpp"
#include "executor/detail/columnar_tlcs_internal.hpp"
#include "executor/detail/explain_format.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/relational.hpp"
#include "expression/expression.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "query/statement.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

std::shared_ptr<SelectStatement> ParseSelectStmt(std::string_view sql) {
  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
  EXPECT_TRUE(parsed.ok) << parsed.error << "\nSQL: " << sql;
  if (!parsed.ok) {
    return nullptr;
  }
  auto ast_or = GoogleSqlAstParser::Parse(parsed.ast);
  EXPECT_EQ(ast_or.GetStatus(), Status::kSuccess);
  if (!ast_or.HasValue()) {
    return nullptr;
  }
  auto stmt_or = GoogleSqlAstVisitor::Visit(*ast_or.Value(), sql);
  EXPECT_EQ(stmt_or.GetStatus(), Status::kSuccess);
  if (!stmt_or.HasValue()) {
    return nullptr;
  }
  auto stmt = stmt_or.MoveValue();
  auto sel = std::dynamic_pointer_cast<SelectStatement>(
      std::shared_ptr(std::move(stmt)));
  EXPECT_NE(sel, nullptr);
  return sel;
}

void ExecSql(SqlEngine& engine, TransactionContext& ctx, std::string_view sql) {
  ASSIGN_OR_ASSERT_FAIL(QueryResult, res, engine.Execute(ctx, sql));
  (void)res.Collect();
  ASSERT_EQ(res.GetStatus(), Status::kSuccess) << sql;
}

std::vector<Row> RunRelationalSql(TransactionContext& ctx,
                                  std::string_view sql) {
  auto stmt = ParseSelectStmt(sql);
  EXPECT_NE(stmt, nullptr) << sql;
  RelationalExecutor rel(ctx, stmt);
  std::vector<Row> rows;
  DataChunk batch;
  while (rel.NextBatch(&batch) != 0) {
    for (size_t i = 0; i < batch.Size(); ++i) {
      rows.push_back(batch.RowAt(i));
    }
  }
  EXPECT_EQ(rel.GetStatus(), Status::kSuccess)
      << sql << ": " << rel.GetStatus();
  return rows;
}

TEST(ExecutorDetailDirectPart3Test, ColumnarJoinAndWindowFallbackCoverage) {
  using relational_detail::ApplyWindows;
  using relational_detail::BuildColumnarTableFromRows;
  using relational_detail::ColumnarTable;
  using relational_detail::Relation;
  using relational_detail::TryColumnarCrossOrNullJoin;
  using relational_detail::TryColumnarHashJoin;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3_cw_" + RandomString()));
  TransactionContext ctx = db->BeginContext();

  const Schema ls(
      "l", {Column("a", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  const Schema rs(
      "r", {Column("b", ValueType::kInt64), Column("t", ValueType::kVarChar)});
  const Schema js = ls + rs;
  std::vector<Row> one_row{Row({Value(int64_t{7}), Value("only")})};
  std::vector<Row> many_rows;
  many_rows.reserve(64);
  for (int64_t i = 0; i < 64; ++i) {
    many_rows.push_back(Row({Value(i), Value("val_" + std::to_string(i % 9))}));
  }
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<ColumnarTable>, col_one,
                        BuildColumnarTableFromRows(ls, one_row));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<ColumnarTable>, col_many_r,
                        BuildColumnarTableFromRows(rs, many_rows));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<ColumnarTable>, col_many_l,
                        BuildColumnarTableFromRows(ls, many_rows));

  auto make_col_rel = [&](const Schema& sc,
                          std::shared_ptr<const ColumnarTable> tbl) {
    Relation r(ctx.execution_runtime());
    r.schema = sc;
    if (tbl != nullptr) {
      r.SetColumnarTable(std::move(tbl), true);
    }
    return r;
  };

  {
    Relation l_empty(ctx.execution_runtime());
    l_empty.schema = ls;
    Relation r_full = make_col_rel(rs, col_many_r);
    Relation seed(ctx.execution_runtime());
    auto res = TryColumnarCrossOrNullJoin(ctx, l_empty, r_full, false, true, js,
                                          {}, nullptr, seed);
    ASSERT_TRUE(res.HasValue());
    const auto& opt = res.Value();
    if (!opt.has_value()) {
      FAIL();
    }
    EXPECT_EQ(opt->TotalRows(), 64U);
  }
  {
    Relation l_full = make_col_rel(ls, col_many_l);
    Relation r_empty(ctx.execution_runtime());
    r_empty.schema = rs;
    Relation seed(ctx.execution_runtime());
    auto res = TryColumnarCrossOrNullJoin(ctx, l_full, r_empty, true, false, js,
                                          {}, nullptr, seed);
    ASSERT_TRUE(res.HasValue());
    const auto& opt = res.Value();
    if (!opt.has_value()) {
      FAIL();
    }
    EXPECT_EQ(opt->TotalRows(), 64U);
  }
  {
    Relation l_single = make_col_rel(ls, col_one);
    Relation r_full = make_col_rel(rs, col_many_r);
    Relation seed(ctx.execution_runtime());
    auto res = TryColumnarCrossOrNullJoin(ctx, l_single, r_full, false, false,
                                          js, {}, nullptr, seed);
    ASSERT_TRUE(res.HasValue());
    const auto& opt = res.Value();
    if (!opt.has_value()) {
      FAIL();
    }
    EXPECT_EQ(opt->TotalRows(), 64U);
  }
  {
    Relation l_full = make_col_rel(ls, col_many_l);
    Relation r_full = make_col_rel(rs, col_many_r);
    Relation seed(ctx.execution_runtime());
    auto res = TryColumnarHashJoin(ctx, l_full, r_full, false, true, true,
                                   false, false, {0}, {0}, {0}, {0}, {},
                                   std::nullopt, nullptr, seed);
    ASSERT_TRUE(res.HasValue());
  }

  const Schema ws(
      "w", {Column("id", ValueType::kInt64), Column("p", ValueType::kInt64),
            Column("dt", ValueType::kDate), Column("s", ValueType::kVarChar),
            Column("ovf", ValueType::kInt64)});
  auto make_untyped_rel = [&](bool overflow) {
    Relation rel(ctx.execution_runtime());
    rel.schema = ws;
    rel.uniform_cell_types = false;
    for (int64_t i = 0; i < 40; ++i) {
      const Value ovf =
          overflow ? Value(std::numeric_limits<int64_t>::max() - 10) : Value(i);
      rel.AddRow(
          Row({Value(i), Value(i % 4),
               i % 5 == 0 ? Value() : Value::DateFromDays(19000 + i),
               i % 7 == 0 ? Value() : Value("txt_" + std::to_string(i)), ovf}));
    }
    return rel;
  };

  for (std::string_view sql : {
           "SELECT id, MIN(dt) OVER (PARTITION BY p ORDER BY id ROWS BETWEEN "
           "UNBOUNDED PRECEDING AND CURRENT ROW) FROM w",
           "SELECT id, MAX(s) OVER (PARTITION BY p ORDER BY id RANGE BETWEEN "
           "UNBOUNDED PRECEDING AND CURRENT ROW) FROM w",
           "SELECT id, MAX(s) OVER (PARTITION BY p) FROM w",
       }) {
    auto stmt = ParseSelectStmt(sql);
    ASSERT_NE(stmt, nullptr);
    auto out =
        ApplyWindows(ctx, *stmt, make_untyped_rel(false), nullptr, {}, false);
    ASSERT_TRUE(out.HasValue()) << sql << ": " << out.GetStatus();
    EXPECT_EQ(out.Value().input.TotalRows(), 40U);
  }

  auto ovf_stmt = ParseSelectStmt(
      "SELECT id, SUM(ovf) OVER (PARTITION BY p ORDER BY id) FROM w");
  ASSERT_NE(ovf_stmt, nullptr);
  auto ovf_out =
      ApplyWindows(ctx, *ovf_stmt, make_untyped_rel(true), nullptr, {}, false);
  EXPECT_EQ(ovf_out.GetStatus(), Status::kIsInfinity);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST(ExecutorDetailDirectPart3Test, ColumnarTlcsBlockAndFilterRangesCoverage) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3_tlcs_" + RandomString()));
  SqlEngine engine(*db);
  const Schema schema(
      "metrics",
      {Column("id", ValueType::kInt64), Column("a", ValueType::kInt64),
       Column("b", ValueType::kInt64), Column("d", ValueType::kDouble),
       Column("tag", ValueType::kVarChar)});
  {
    TransactionContext w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, schema));
    for (int64_t i = 0; i < 6000; ++i) {
      const double dv = (i == 0)
                            ? -0.0
                            : (i == 1 ? std::numeric_limits<double>::quiet_NaN()
                                      : static_cast<double>(i % 100));
      std::string tag = (i % 19 == 0) ? "" : "tg_" + std::to_string(i % 23);
      ASSERT_SUCCESS(
          tbl.Insert(w.txn_,
                     Row({Value(i), Value(i % 50), Value((i * 7) % 100),
                          (i % 29 == 0) ? Value() : Value(dv),
                          (i % 23 == 0) ? Value() : Value(std::move(tag))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "metrics",
                                          /*write_checkpoint=*/false,
                                          /*refresh_statistics=*/false));
    ASSERT_SUCCESS(c.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, m_tbl, db->GetTable(ro, "metrics"));
  ASSERT_NE(m_tbl.RebuildLSTableStore(ro.txn_), nullptr);
  for (std::string_view sql : {
           "SELECT COUNT(*) FROM metrics WHERE d >= 10.0 AND d <= 50.0",
           "SELECT COUNT(*) FROM metrics WHERE d >= 10.0 AND d < 50.0",
           "SELECT COUNT(*) FROM metrics WHERE d > 10.0 AND d <= 50.0",
           "SELECT COUNT(*) FROM metrics WHERE d > 10.0 AND d < 50.0",
           "SELECT COUNT(*) FROM metrics WHERE d < 15.0 AND b > 20",
           "SELECT COUNT(*) FROM metrics WHERE d <= 15.0 AND b >= 20",
           "SELECT COUNT(*) FROM metrics WHERE d > 85.0 AND a < 25",
           "SELECT COUNT(*) FROM metrics WHERE d >= 85.0 AND a <= 25",
           "SELECT id, a, b, d, tag FROM metrics WHERE a = 3 AND b > 70 AND "
           "d >= 20.0 AND d <= 90.0",
           "SELECT a, COUNT(DISTINCT d), SUM(d) FROM metrics "
           "GROUP BY a ORDER BY a LIMIT 10",
       }) {
    auto rows = RunRelationalSql(ro, sql);
    EXPECT_FALSE(rows.empty()) << sql;
  }
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart3Test,
     FusedGroupedJoinProfitAndDenseSplitsCoverage) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3_fuse_" + RandomString()));
  SqlEngine engine(*db);
  {
    TransactionContext ctx = db->BeginContext();
    ExecSql(engine, ctx,
            "CREATE TABLE dim_r (rk INT64 PRIMARY KEY, tag VARCHAR, "
            "dval DOUBLE, r_int INT64)");
    ExecSql(engine, ctx,
            "CREATE TABLE dim_2k (rk1 INT64, rk2 INT64, p_tag VARCHAR, "
            "PRIMARY KEY (rk1, rk2))");
    ExecSql(engine, ctx,
            "CREATE TABLE dim_sparse (dk INT64 PRIMARY KEY, pay INT64)");
    ExecSql(engine, ctx,
            "CREATE TABLE s_d1 (k1 INT64 PRIMARY KEY, v1 VARCHAR)");
    ExecSql(engine, ctx,
            "CREATE TABLE s_d2 (k2 INT64 PRIMARY KEY, v2 VARCHAR)");
    ExecSql(engine, ctx, "CREATE TABLE s_f (k1 INT64, k2 INT64, amt INT64)");
    ExecSql(engine, ctx,
            "CREATE TABLE fact (id INT64, fk1 INT64, fk2 INT64, dt DATE, "
            "yr INT64, qty DOUBLE, disc DOUBLE, scost DOUBLE, tax DOUBLE)");
    ExecSql(engine, ctx,
            "CREATE TABLE fact_row (id INT64, fk1 INT64, yr INT64)");

    std::string r_sql = "INSERT INTO dim_r VALUES ";
    for (int64_t i = 0; i < 80; ++i) {
      if (i > 0) {
        r_sql += ", ";
      }
      r_sql += "(" + std::to_string(i) + ", 'grp_" + std::to_string(i % 12) +
               "', " + std::to_string(static_cast<double>(i) * 0.5) + ", " +
               std::to_string(i * 3) + ")";
    }
    ExecSql(engine, ctx, r_sql);

    std::string d2_sql = "INSERT INTO dim_2k VALUES ";
    for (int64_t i = 0; i < 80; ++i) {
      if (i > 0) {
        d2_sql += ", ";
      }
      d2_sql += "(" + std::to_string(i) + ", " + std::to_string(i % 15) +
                ", 'ptag_" + std::to_string(i % 6) + "')";
    }
    ExecSql(engine, ctx, d2_sql);

    ExecSql(engine, ctx,
            "INSERT INTO s_d1 VALUES (0, 'a'), (1, 'b'), (2, 'c'), (3, 'd')");
    ExecSql(engine, ctx,
            "INSERT INTO s_d2 VALUES (0, 'x'), (1, 'y'), (2, 'z')");
    std::string sf_sql = "INSERT INTO s_f VALUES ";
    for (int64_t i = 0; i < 120; ++i) {
      if (i > 0) {
        sf_sql += ", ";
      }
      sf_sql += "(" + std::to_string(i % 4) + ", " + std::to_string(i % 3) +
                ", " + std::to_string(i) + ")";
    }
    ExecSql(engine, ctx, sf_sql);

    std::string sp_sql = "INSERT INTO dim_sparse VALUES ";
    for (int64_t i = 0; i < 100; ++i) {
      if (i > 0) {
        sp_sql += ", ";
      }
      sp_sql +=
          "(" + std::to_string(i * 25000) + ", " + std::to_string(i + 10) + ")";
    }
    ExecSql(engine, ctx, sp_sql);

    ASSIGN_OR_ASSERT_FAIL(Table, fact_tbl, db->GetTable(ctx, "fact"));
    ASSIGN_OR_ASSERT_FAIL(Table, fact_row_tbl, db->GetTable(ctx, "fact_row"));
    for (int64_t i = 0; i < 33000; ++i) {
      const int64_t yr = 1992 + (i / 5000);
      const std::string ds =
          std::to_string(yr) + "-0" + std::to_string(1 + (i % 9)) + "-15";
      ASSERT_SUCCESS(
          fact_tbl
              .Insert(ctx.txn_,
                      Row({Value(i), Value(i % 80), Value((i % 80) % 15),
                           Value::Date(ds), Value(yr),
                           Value(1.0 + static_cast<double>(i % 20)),
                           Value(0.05), Value(0.4), Value(0.03)}))
              .GetStatus());
      if (i < 17000) {
        const Value rkey = (i % 101 == 0)
                               ? Value()
                               : (i % 17 == 0 ? Value(int64_t{99999999})
                                              : Value((i % 100) * 25000));
        ASSERT_SUCCESS(
            fact_row_tbl.Insert(ctx.txn_, Row({Value(i), rkey, Value(yr)}))
                .GetStatus());
      }
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "dim_r", false, false));
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "dim_2k", false, false));
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "fact", false, false));
    ASSERT_SUCCESS(c.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, dim_r_tbl, db->GetTable(ro, "dim_r"));
  ASSIGN_OR_ASSERT_FAIL(Table, dim_2k_tbl, db->GetTable(ro, "dim_2k"));
  ASSIGN_OR_ASSERT_FAIL(Table, fact_col_tbl, db->GetTable(ro, "fact"));
  ASSERT_NE(dim_r_tbl.RebuildLSTableStore(ro.txn_), nullptr);
  ASSERT_NE(dim_2k_tbl.RebuildLSTableStore(ro.txn_), nullptr);
  ASSERT_NE(fact_col_tbl.RebuildLSTableStore(ro.txn_), nullptr);
  for (std::string_view sql : {
           "SELECT d2.p_tag, EXTRACT(YEAR FROM f.dt) AS dt_yr, "
           "SUM(f.qty * (1.0 - f.disc) - f.scost * f.tax) "
           "FROM fact f JOIN dim_2k d2 "
           "ON f.fk1 = d2.rk1 AND f.fk2 = d2.rk2 GROUP BY d2.p_tag, dt_yr",
           "SELECT f.yr, SUM(f.qty * (1.0 - f.disc)) "
           "FROM fact f JOIN dim_r r ON f.fk1 = r.rk WHERE r.r_int >= 0 "
           "GROUP BY f.yr",
           "SELECT r.tag, f.yr, SUM(f.qty) "
           "FROM fact f JOIN dim_r r ON f.fk1 = r.rk GROUP BY r.tag, f.yr",
           "SELECT r.rk, COUNT(*) FROM fact f JOIN dim_r r "
           "ON f.fk1 = r.rk AND (r.r_int + 1) > 10 GROUP BY r.rk",
           "SELECT f.fk2, SUM(r.r_int) FROM fact f JOIN dim_r r "
           "ON f.fk1 = r.rk GROUP BY f.fk2",
           "SELECT f.yr, d.tag, d.dval, d.r_int FROM fact f JOIN dim_r d "
           "ON f.fk1 = d.rk WHERE d.r_int >= 0",
           "SELECT d.tag, SUM(f.qty), COUNT(*) FROM fact f JOIN dim_r d "
           "ON f.fk1 = d.rk GROUP BY d.tag",
           "SELECT f.yr, d.pay FROM fact_row f JOIN dim_sparse d "
           "ON f.fk1 = d.dk",
           "SELECT s_d1.v1, s_d2.v2, s_f.amt FROM s_f, s_d1, s_d2 "
           "WHERE s_f.k1 = s_d1.k1 AND s_f.k2 = s_d2.k2",
           "SELECT fk1, fk2, SUM(qty), COUNT(*) FROM fact "
           "GROUP BY CUBE(fk1, fk2)",
           "SELECT r.tag, COUNT(*) FROM fact_row f JOIN dim_r r "
           "ON f.fk1 = r.rk GROUP BY r.tag",
           "SELECT r.tag, SUM(f.yr) FROM fact f JOIN dim_r r "
           "ON f.fk1 = r.rk GROUP BY r.tag",
       }) {
    auto rows = RunRelationalSql(ro, sql);
    EXPECT_FALSE(rows.empty()) << sql;
  }
  for (std::string_view ex_sql : {
           "EXPLAIN SELECT d2.p_tag, SUM(f.qty) FROM fact f JOIN dim_2k d2 "
           "ON f.fk1 = d2.rk1 AND f.fk2 = d2.rk2 WHERE f.yr > 1993 "
           "GROUP BY d2.p_tag",
           "EXPLAIN SELECT s_d1.v1, s_d2.v2, s_f.amt FROM s_f, s_d1, s_d2 "
           "WHERE s_f.k1 = s_d1.k1 AND s_f.k2 = s_d2.k2",
       }) {
    ASSIGN_OR_ASSERT_FAIL(QueryResult, ex_res, engine.Execute(ro, ex_sql));
    auto ex_rows = ex_res.Collect();
    ASSERT_EQ(ex_res.GetStatus(), Status::kSuccess) << ex_sql;
    EXPECT_FALSE(ex_rows.empty()) << ex_sql;
  }
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart3Test,
     ExistsWitnessConditionalAggAndJsonFieldCoverage) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3_ex_" + RandomString()));
  SqlEngine engine(*db);
  {
    TransactionContext ctx = db->BeginContext();
    ExecSql(engine, ctx,
            "CREATE TABLE out_t (id INT64, k INT64, w INT64, x DOUBLE)");
    ExecSql(engine, ctx, "CREATE TABLE sub_t (k INT64, w INT64)");
    ExecSql(engine, ctx, "CREATE TABLE js_t (id INT64, payload VARCHAR)");
    std::string o_sql = "INSERT INTO out_t VALUES ";
    std::string s_sql = "INSERT INTO sub_t VALUES ";
    for (int64_t i = 0; i < 80; ++i) {
      if (i > 0) {
        o_sql += ", ";
        s_sql += ", ";
      }
      o_sql += "(" + std::to_string(i) + ", " + std::to_string(i % 15) + ", " +
               std::to_string(i % 10) + ", " +
               std::to_string(static_cast<double>(i) * 1.25) + ")";
      s_sql +=
          "(" + std::to_string(i % 12) + ", " + std::to_string(i % 12) + ")";
    }
    ExecSql(engine, ctx, o_sql);
    ExecSql(engine, ctx, s_sql);
    ExecSql(engine, ctx,
            "INSERT INTO js_t VALUES (1, '{\"a\": 12, \"b\": \"ok\"}'), "
            "(2, '{42, 99}')");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  for (std::string_view sql : {
           "SELECT COUNT(*) FROM out_t o WHERE EXISTS ("
           "SELECT 1 FROM sub_t s WHERE s.k = o.k AND s.w >= o.w)",
           "SELECT COUNT(*) FROM out_t o WHERE NOT EXISTS ("
           "SELECT 1 FROM sub_t s WHERE s.k = o.k AND s.w <= o.w)",
           "SELECT k, SUM(CASE WHEN w > 4 THEN x ELSE 0.0 END), "
           "SUM(x * 1.5), SUM(w + 1), COUNT(*) FROM out_t GROUP BY k",
           "SELECT GET_FIELD(STRUCT('hi' AS value, 7 AS count), 'value')",
       }) {
    auto rows = RunRelationalSql(ro, sql);
    EXPECT_FALSE(rows.empty()) << sql;
  }
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart3Test, PipelineOocAlwaysSpillMatrixCoverage) {
  struct KnobsRestore {
    KnobsRestore() = default;
    KnobsRestore(const KnobsRestore&) = delete;
    KnobsRestore& operator=(const KnobsRestore&) = delete;
    KnobsRestore(KnobsRestore&&) = delete;
    KnobsRestore& operator=(KnobsRestore&&) = delete;
    ~KnobsRestore() { ProcessMemoryBudget::Global().ResetTestKnobs(); }
  } restore_knobs;

  ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
  ProcessMemoryBudget::Global().SetTestOpMemoryBytes(8192);

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3_ooc_" + RandomString()));
  SqlEngine engine(*db);
  {
    TransactionContext ctx = db->BeginContext();
    ExecSql(
        engine, ctx,
        "CREATE TABLE a (id INT64, k INT64, grp INT64, s VARCHAR, v DOUBLE)");
    ExecSql(engine, ctx, "CREATE TABLE b (id INT64, k INT64, tag VARCHAR)");
    std::string a_sql = "INSERT INTO a VALUES ";
    std::string b_sql = "INSERT INTO b VALUES ";
    for (int64_t i = 0; i < 320; ++i) {
      if (i > 0) {
        a_sql += ", ";
      }
      a_sql += "(" + std::to_string(i) + ", " + std::to_string(i % 40) + ", " +
               std::to_string(i % 12) + ", 's_" + std::to_string(i % 25) +
               "', " + std::to_string(static_cast<double>(i % 50)) + ")";
      if (i < 120) {
        if (i > 0) {
          b_sql += ", ";
        }
        b_sql += "(" + std::to_string(i) + ", " + std::to_string((i * 2) % 45) +
                 ", 't_" + std::to_string(i % 8) + "')";
      }
    }
    ExecSql(engine, ctx, a_sql);
    ExecSql(engine, ctx, b_sql);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  for (std::string_view sql : {
           "SELECT a.k, b.tag, COUNT(*) FROM a JOIN b ON a.k = b.k "
           "GROUP BY a.k, b.tag ORDER BY a.k LIMIT 20",
           "SELECT a.id, b.id FROM a LEFT JOIN b ON a.k = b.k "
           "ORDER BY a.id LIMIT 30",
           "SELECT a.id, b.id FROM a FULL JOIN b ON a.k = b.k "
           "ORDER BY a.id NULLS FIRST LIMIT 30",
           "SELECT grp, COUNT(DISTINCT s), SUM(v) FROM a "
           "GROUP BY grp HAVING SUM(v) > 50.0 ORDER BY grp",
           "SELECT DISTINCT grp, s FROM a ORDER BY grp, s LIMIT 20 OFFSET 5",
           "SELECT id, grp, NTILE(4) OVER (PARTITION BY grp ORDER BY id), "
           "LAST_VALUE(s) OVER (PARTITION BY grp ORDER BY id ROWS BETWEEN "
           "1 PRECEDING AND 1 FOLLOWING) FROM a ORDER BY id LIMIT 20",
           "SELECT id, ROW_NUMBER() OVER (ORDER BY v), "
           "RANK() OVER (ORDER BY v), DENSE_RANK() OVER (ORDER BY v), "
           "PERCENT_RANK() OVER (ORDER BY v), CUME_DIST() OVER (ORDER BY v), "
           "NTILE(4) OVER (ORDER BY v), FIRST_VALUE(s) OVER (ORDER BY v), "
           "LAST_VALUE(s) OVER (ORDER BY v), NTH_VALUE(s, 2) OVER (ORDER BY "
           "v), "
           "LAG(v, 1, -1.0) OVER (ORDER BY v), LEAD(v, 1, -1.0) OVER (ORDER BY "
           "v), "
           "SUM(v) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING) "
           "FROM a ORDER BY id LIMIT 30",
           "SELECT k, s FROM a UNION DISTINCT SELECT k, tag AS s FROM b",
           "SELECT k FROM a INTERSECT DISTINCT SELECT k FROM b",
           "SELECT k FROM b EXCEPT DISTINCT SELECT grp AS k FROM a",
           "WITH RECURSIVE rec AS ("
           "  SELECT 1 AS n, 'x' AS s "
           "  UNION DISTINCT "
           "  SELECT n + 1, s FROM rec WHERE n < 15"
           ") SELECT n, s FROM rec ORDER BY n",
       }) {
    ASSIGN_OR_ASSERT_FAIL(QueryResult, res, engine.Execute(ro, sql));
    auto rows = res.Collect();
    ASSERT_EQ(res.GetStatus(), Status::kSuccess) << sql;
    EXPECT_FALSE(rows.empty()) << sql;
  }
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart3Test, DirectFunctionEvalEdgeAndErrorPaths) {
  using relational_detail::Scope;
  using relational_detail::TryEvaluateFunction;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3_fn_" + RandomString()));
  TransactionContext ctx = db->BeginContext();
  Row empty_row;
  Schema empty_schema("e", {});
  Scope scope{.row = &empty_row, .schema = &empty_schema, .outer = nullptr};

  auto call_fn = [&](std::string name,
                     const std::vector<Value>& vals) -> StatusOr<Value> {
    std::vector<Expression> args;
    args.reserve(vals.size());
    for (const Value& v : vals) {
      args.push_back(ConstantValueExp(v));
    }
    Expression e = FunctionCallExp(std::move(name), std::move(args));
    return TryEvaluateFunction(e->AsFunctionCallExpression(), scope, nullptr,
                               ctx, {});
  };

  // datetime: 0,1,2,3,6,7 args + out-of-range error
  EXPECT_EQ(call_fn("datetime", {}).GetStatus(), Status::kInvalidArgument);
  EXPECT_TRUE(call_fn("datetime", {Value()}).Value().IsNull());
  EXPECT_TRUE(call_fn("datetime", {Value::DateFromDays(19723)}).HasValue());
  EXPECT_TRUE(
      call_fn("datetime", {Value("2024-03-15T12:34:56+02:00")}).HasValue());
  EXPECT_TRUE(
      call_fn("datetime", {Value("2024-03-15"), Value("12:34:56")}).HasValue());
  EXPECT_TRUE(
      call_fn("datetime", {Value("2024-03-15 12:34:56+00:00"), Value("+05:30")})
          .HasValue());
  EXPECT_EQ(call_fn("datetime", {Value("bad"), Value("bad"), Value("UTC")})
                .GetStatus(),
            Status::kInvalidArgument);
  EXPECT_TRUE(call_fn("datetime", {Value(2024), Value(3), Value(15), Value(12),
                                   Value(34), Value(56), Value(123456000)})
                  .HasValue());
  EXPECT_TRUE(
      call_fn("datetime", {Value("2024"), Value("3"), Value("15"), Value("12"),
                           Value("34"), Value("56"), Value("500")})
          .HasValue());
  EXPECT_EQ(call_fn("datetime", {Value(0), Value(13), Value(1), Value(0),
                                 Value(0), Value(0)})
                .GetStatus(),
            Status::kInvalidArgument);

  // time: 0,1,2 args + subsecond formats
  EXPECT_EQ(call_fn("time", {}).GetStatus(), Status::kInvalidArgument);
  EXPECT_TRUE(call_fn("time", {Value()}).Value().IsNull());
  for (std::string_view ts : {
           "2024-03-15 12:34:56",
           "2024-03-15 12:34:56.123",
           "2024-03-15 12:34:56.123456",
           "2024-03-15 12:34:56.123456789",
           "2024-03-15T08:09:10Z",
       }) {
    EXPECT_TRUE(call_fn("time", {Value(std::string(ts))}).HasValue()) << ts;
    EXPECT_TRUE(
        call_fn("time", {Value(std::string(ts) + "+00"), Value("+02:00")})
            .HasValue())
        << ts;
  }

  // get_field / __get_field_safe / __value_table_proto_existing / __proto_set
  EXPECT_TRUE(call_fn("get_field", {Value(), Value("a")}).Value().IsNull());
  EXPECT_EQ(call_fn("get_field", {Value(int64_t{7}), Value("a")}).GetStatus(),
            Status::kInvalidArgument);
  EXPECT_EQ(call_fn("get_field", {Value("{\"x\": [}"), Value("x")}).GetStatus(),
            Status::kInvalidArgument);
  (void)call_fn("get_field",
                {Value(R"({"value": "42", "count": 99})"), Value("value")});
  (void)call_fn("get_field", {Value("{42, 99}"), Value("value")});
  (void)call_fn("get_field", {Value("{42, 99}"), Value("count")});
  (void)call_fn("get_field", {Value("{42, 99}"), Value("sum")});
  (void)call_fn(
      "get_field",
      {Value::Array({Value(), Value("{\"a\": 7}"), Value("{\"a\": 9}")},
                    "STRUCT<a INT64>"),
       Value("a")});
  EXPECT_EQ(
      call_fn("get_field", {Value("{42, 99}"), Value("other")}).GetStatus(),
      Status::kInvalidArgument);
  EXPECT_TRUE(call_fn("__get_field_safe", {Value("{42, 99}"), Value("other")})
                  .Value()
                  .IsNull());
  EXPECT_EQ(
      call_fn("__value_table_proto_existing", {Value("Other")}).GetStatus(),
      Status::kInvalidArgument);
  EXPECT_TRUE(
      call_fn("__value_table_proto_existing", {Value("TestExtraPB"), Value()})
          .Value()
          .IsNull());
  EXPECT_TRUE(call_fn("__value_table_proto_existing",
                      {Value("OtherProto"), Value("raw")})
                  .HasValue());
  EXPECT_TRUE(
      call_fn("__value_table_proto_existing",
              {Value("TestExtraPB"),
               Value("int32_val1: 7\nint32_val2: 8\nstr_value: \"hi\"")})
          .HasValue());
  (void)call_fn("__proto_set",
                {Value("a: 1"), Value("sub.field"), Value(int64_t{5})});

  // months_between / add_months / last_day / generate_date_array
  EXPECT_EQ(call_fn("months_between", {Value("2024-01-01")}).GetStatus(),
            Status::kInvalidArgument);
  EXPECT_TRUE(call_fn("months_between", {Value(), Value("2024-01-01")})
                  .Value()
                  .IsNull());
  EXPECT_TRUE(call_fn("months_between",
                      {Value::DateFromDays(19782), Value::DateFromDays(19753)})
                  .HasValue());
  EXPECT_TRUE(call_fn("months_between",
                      {Value::DateFromDays(19797), Value::DateFromDays(19732)})
                  .HasValue());
  EXPECT_TRUE(
      call_fn("add_months", {Value::DateFromDays(19753), Value(1)}).HasValue());
  EXPECT_TRUE(call_fn("last_day", {Value::DateFromDays(19753)}).HasValue());
  EXPECT_TRUE(call_fn("generate_date_array",
                      {Value::DateFromDays(19723), Value::DateFromDays(19730)})
                  .HasValue());

  // date_bucket / timestamp_bucket / parse_timestamp / normalize
  for (std::string_view iv_str :
       {"1000 nanosecond", "5 microsecond", "10 millisecond", "30 second",
        "15 minute", "2 hour", "7 day", "1 week", "1 month"}) {
    std::string amt(iv_str.substr(0, iv_str.find(' ')));
    std::string unit(iv_str.substr(iv_str.find(' ') + 1));
    Value iv = Value("0-0 0 0:0:0").WithInterval();
    (void)iv;
    Expression bucket_ts = FunctionCallExp(
        "timestamp_bucket", {ConstantValueExp(Value("2024-03-15 12:34:56+00")),
                             IntervalExpressionExp(std::stoll(amt), unit)});
    EXPECT_TRUE(TryEvaluateFunction(bucket_ts->AsFunctionCallExpression(),
                                    scope, nullptr, ctx, {})
                    .HasValue())
        << iv_str;
    Expression bucket_dt = FunctionCallExp(
        "date_bucket", {ConstantValueExp(Value::DateFromDays(19797)),
                        IntervalExpressionExp(std::stoll(amt), unit)});
    (void)TryEvaluateFunction(bucket_dt->AsFunctionCallExpression(), scope,
                              nullptr, ctx, {});
  }
  Expression zero_bucket = FunctionCallExp(
      "date_bucket", {ConstantValueExp(Value::DateFromDays(19797)),
                      IntervalExpressionExp(0, "day")});
  EXPECT_EQ(TryEvaluateFunction(zero_bucket->AsFunctionCallExpression(), scope,
                                nullptr, ctx, {})
                .GetStatus(),
            Status::kInvalidArgument);

  EXPECT_TRUE(call_fn("parse_timestamp", {Value("%Y-%m-%d %H:%M:%S %Ez"),
                                          Value("2024-03-15 12:34:56 +02:00")})
                  .HasValue());
  EXPECT_EQ(call_fn("parse_timestamp",
                    {Value("%Y-%m-%d"), Value("2024-03-15 trailing")})
                .GetStatus(),
            Status::kInvalidArgument);
  EXPECT_EQ(call_fn("parse_timestamp", {Value("%Y-%m-%d"), Value("2024-02-31")})
                .GetStatus(),
            Status::kInvalidArgument);
  EXPECT_TRUE(call_fn("parse_timestamp",
                      {Value("%s"), Value("1700000000"), Value("UTC")})
                  .HasValue());

  // trunc / from_hex / from_base64 / bit_cast / pow / normalize
  EXPECT_EQ(call_fn("trunc", {}).GetStatus(), Status::kInvalidArgument);
  EXPECT_TRUE(call_fn("trunc", {Value()}).Value().IsNull());
  EXPECT_EQ(call_fn("trunc", {Value(123), Value("bad")}).GetStatus(),
            Status::kInvalidArgument);
  EXPECT_EQ(call_fn("trunc", {Value(12345), Value(-2)}).Value(), Value(12300));
  EXPECT_EQ(call_fn("trunc",
                    {Value(12345), Value(std::numeric_limits<int64_t>::min())})
                .Value(),
            Value(0));
  EXPECT_EQ(call_fn("trunc", {Value(int64_t{12345}).WithUnsigned(), Value(-2)})
                .Value(),
            Value(int64_t{12300}).WithUnsigned());
  EXPECT_EQ(call_fn("trunc", {Value(int64_t{12345}).WithUnsigned(),
                              Value(std::numeric_limits<int64_t>::min())})
                .Value(),
            Value(int64_t{0}).WithUnsigned());
  EXPECT_TRUE(std::isnan(
      call_fn("trunc", {Value(std::numeric_limits<double>::quiet_NaN())})
          .Value()
          .AsDouble()));
  EXPECT_EQ(call_fn("trunc", {Value("str")}).GetStatus(),
            Status::kInvalidArgument);

  EXPECT_EQ(call_fn("from_hex", {}).GetStatus(), Status::kInvalidArgument);
  EXPECT_TRUE(call_fn("from_hex", {Value()}).Value().IsNull());
  EXPECT_TRUE(call_fn("from_hex", {Value("abc")}).HasValue());
  EXPECT_TRUE(call_fn("from_hex", {Value("4142")}).HasValue());
  EXPECT_EQ(call_fn("from_hex", {Value("zz")}).GetStatus(),
            Status::kInvalidArgument);
  EXPECT_EQ(call_fn("from_hex", {Value("!")}).GetStatus(),
            Status::kInvalidArgument);

  EXPECT_TRUE(call_fn("from_base64", {Value("aGVsbG8=")}).HasValue());
  EXPECT_EQ(call_fn("from_base64", {Value("!!!")}).GetStatus(),
            Status::kInvalidArgument);
  EXPECT_TRUE(call_fn("normalize", {Value("abc")}).HasValue());
  EXPECT_TRUE(call_fn("normalize_and_casefold", {Value("AbC")}).HasValue());
  EXPECT_TRUE(call_fn("pow", {Value(2.0), Value(3.0)}).HasValue());

  EXPECT_EQ(call_fn("bit_cast_to_int64", {}).GetStatus(),
            Status::kInvalidArgument);
  EXPECT_TRUE(call_fn("bit_cast_to_int64", {Value()}).Value().IsNull());
  EXPECT_TRUE(call_fn("bit_cast_to_int64", {Value(int64_t{42})}).HasValue());
  EXPECT_TRUE(call_fn("bit_cast_to_int64", {Value(3.5)}).HasValue());
  EXPECT_TRUE(call_fn("bit_cast_to_uint64", {Value("abcd")}).HasValue());
  EXPECT_EQ(call_fn("bit_cast_to_uint64", {Value("too_long_str")}).GetStatus(),
            Status::kInvalidArgument);
  EXPECT_EQ(
      call_fn("bit_cast_to_int64", {Value::DateFromDays(19000)}).GetStatus(),
      Status::kInvalidArgument);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST(ExecutorDetailDirectPart3Test, DirectDecodeAndFilterBlockAndFastNumeric) {
  using relational_detail::BlockDecodeScratch;
  using relational_detail::BuildColumnarStageSchedule;
  using relational_detail::ColGroupKeySpec;
  using relational_detail::ColKeyKind;
  using relational_detail::ColumnarPredicateSet;
  using relational_detail::ColumnarStageSchedule;
  using relational_detail::CompilePredicatesFromExpressions;
  using relational_detail::DecodeAndFilterBlock;
  using relational_detail::TypedFilterCompare;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3_blk_" + RandomString()));
  const Schema schema(
      "blk", {Column("an", ValueType::kInt64), Column("dn", ValueType::kDouble),
              Column("sn", ValueType::kVarChar),
              Column("extra", ValueType::kVarChar)});
  {
    TransactionContext w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, schema));
    for (int64_t i = 0; i < 4096; ++i) {
      std::string sn = (i % 10 == 0) ? "" : "s_" + std::to_string(i % 20);
      std::string ex = "e_" + std::to_string(i % 7);
      ASSERT_SUCCESS(
          tbl.Insert(w.txn_,
                     Row({Value(i % 200), Value(static_cast<double>(i % 100)),
                          Value(std::move(sn)), Value(std::move(ex))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "blk", false, false));
    ASSERT_SUCCESS(c.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "blk"));
  const auto tlcs = tbl.GetBackingTlcsStore();
  ASSERT_NE(tlcs, nullptr);
  ASSERT_GE(tlcs->BlockCount(), 1U);

  const std::array<slot_t, 4> slots{0, 1, 2, 3};
  ColGroupKeySpec cond_spec;
  cond_spec.kind = ColKeyKind::kCaseWhenVarChar;
  cond_spec.full_col = 3;
  cond_spec.case_else_str = "else";
  TypedFilterCompare cond_tc;
  cond_tc.left = 0;
  cond_tc.op = BinaryOperation::kEquals;
  cond_tc.int_constant = 1;
  cond_tc.constant_payload = true;
  cond_spec.case_conditions.push_back(std::move(cond_tc));

  const std::array<std::vector<Expression>, 8> filter_sets = {{
      // Int IN small (<64 span) + Double closed range [10, 50]
      {InExpressionExp(ColumnValueExp("an"), {ConstantValueExp(Value(15)),
                                              ConstantValueExp(Value(25)),
                                              ConstantValueExp(Value(35))}),
       BinaryExpressionExp(ColumnValueExp("dn"),
                           BinaryOperation::kGreaterThanEquals,
                           ConstantValueExp(Value(10.0))),
       BinaryExpressionExp(ColumnValueExp("dn"),
                           BinaryOperation::kLessThanEquals,
                           ConstantValueExp(Value(50.0)))},
      // Int IN wide (>=64 span) + Double [10, 50)
      {InExpressionExp(ColumnValueExp("an"), {ConstantValueExp(Value(15)),
                                              ConstantValueExp(Value(25)),
                                              ConstantValueExp(Value(120))}),
       BinaryExpressionExp(ColumnValueExp("dn"),
                           BinaryOperation::kGreaterThanEquals,
                           ConstantValueExp(Value(10.0))),
       BinaryExpressionExp(ColumnValueExp("dn"), BinaryOperation::kLessThan,
                           ConstantValueExp(Value(50.0)))},
      // Double (10, 50]
      {BinaryExpressionExp(ColumnValueExp("dn"), BinaryOperation::kGreaterThan,
                           ConstantValueExp(Value(10.0))),
       BinaryExpressionExp(ColumnValueExp("dn"),
                           BinaryOperation::kLessThanEquals,
                           ConstantValueExp(Value(50.0)))},
      // Double (10, 50)
      {BinaryExpressionExp(ColumnValueExp("dn"), BinaryOperation::kGreaterThan,
                           ConstantValueExp(Value(10.0))),
       BinaryExpressionExp(ColumnValueExp("dn"), BinaryOperation::kLessThan,
                           ConstantValueExp(Value(50.0)))},
      // Double single compares + non-empty string fastpath
      {BinaryExpressionExp(ColumnValueExp("dn"), BinaryOperation::kEquals,
                           ConstantValueExp(Value(25.0)))},
      {BinaryExpressionExp(ColumnValueExp("dn"), BinaryOperation::kNotEquals,
                           ConstantValueExp(Value(25.0)))},
      {BinaryExpressionExp(ColumnValueExp("sn"), BinaryOperation::kNotEquals,
                           ConstantValueExp(Value("")))},
      // Stage1a + Stage1b LIKE/CONTAINS split
      {BinaryExpressionExp(ColumnValueExp("an"), BinaryOperation::kEquals,
                           ConstantValueExp(Value(1))),
       BinaryExpressionExp(ColumnValueExp("sn"), BinaryOperation::kEquals,
                           ConstantValueExp(Value("s_1")))},
  }};

  for (const auto& fexprs : filter_sets) {
    ColumnarPredicateSet preds;
    ASSERT_TRUE(CompilePredicatesFromExpressions(fexprs, {}, *tlcs, schema,
                                                 slots, schema, &preds));
    const ColumnarStageSchedule sched =
        BuildColumnarStageSchedule(schema, preds, {cond_spec}, {});
    BlockDecodeScratch scratch;
    std::vector<const TlcsFile::DecodedColumnChunk*> col_ptrs(4, nullptr);
    std::vector<uint32_t> cand_rows;
    uint64_t scanned = 0;
    auto ok = DecodeAndFilterBlock(*tlcs, 0, schema, preds, sched, &scratch,
                                   &col_ptrs, &cand_rows, &scanned);
    ASSERT_TRUE(ok.HasValue());
    EXPECT_TRUE(ok.Value());
  }
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart3Test, RowJoinStreamIsRightAndResidualsCoverage) {
  using relational_detail::Join;
  using relational_detail::Relation;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3_rj_" + RandomString()));
  TransactionContext ctx = db->BeginContext();

  const Schema ls(
      "l", {Column("id", ValueType::kInt64), Column("d", ValueType::kDouble)});
  const Schema rs(
      "r", {Column("id", ValueType::kInt64), Column("d", ValueType::kDouble)});
  std::vector<Row> small_rows;
  std::vector<Row> big_rows;
  small_rows.reserve(400);
  for (int64_t i = 0; i < 400; ++i) {
    small_rows.push_back(Row({i % 37 == 0 ? Value() : Value(i % 250),
                              Value(static_cast<double>(i))}));
  }
  big_rows.reserve(17000);
  for (int64_t i = 0; i < 17000; ++i) {
    big_rows.push_back(Row({i % 97 == 0 ? Value() : Value(i % 350),
                            Value(static_cast<double>(i % 80))}));
  }
  auto make_rel = [&](const Schema& sc, const std::vector<Row>& src) {
    Relation rel(ctx.execution_runtime());
    rel.schema = sc;
    for (const Row& r : src) {
      rel.AddRow(r);
    }
    return rel;
  };

  const Expression eq = BinaryExpressionExp(
      ColumnValueExp(ColumnName("l", "id")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("r", "id")));
  const Expression eq_with_res = BinaryExpressionExp(
      eq, BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("r", "d")),
                          BinaryOperation::kLessThan,
                          ConstantValueExp(Value(40.0))));

  for (JoinType jt :
       {JoinType::kInner, JoinType::kLeft, JoinType::kRight, JoinType::kFull}) {
    for (const Expression& cond : {eq, eq_with_res}) {
      SelectSource src;
      src.join_type = jt;
      src.join_condition = cond;
      auto res = Join(ctx, make_rel(ls, small_rows), make_rel(rs, big_rows),
                      src, nullptr, {});
      ASSERT_TRUE(res.HasValue()) << res.GetStatus();
      EXPECT_GT(res.Value().TotalRows(), 0U);
    }
  }
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST(ExecutorDetailDirectPart3Test,
     TryLookupDottedBareReferencePrefersLongestBaseSplit) {
  using relational_detail::Scope;
  using relational_detail::TryLookup;

  const Schema multi_schema("",
                            {Column(ColumnName("s2", "a"), ValueType::kInt64),
                             Column(ColumnName("s", "a"), ValueType::kInt64)});
  const Row multi_row({Value(int64_t{20}), Value(int64_t{10})});
  const Scope multi_scope{.row = &multi_row, .schema = &multi_schema};

  const auto multi_res = TryLookup(ColumnName("", "s.a"), multi_scope);

  ASSERT_TRUE(multi_res.HasValue()) << multi_res.GetStatus();
  EXPECT_EQ(multi_res.Value(), Value(int64_t{10}));

  const Schema single_schema("",
                             {Column(ColumnName("s", "a"), ValueType::kInt64)});
  const Row single_row({Value(int64_t{10})});
  const Scope single_scope{.row = &single_row, .schema = &single_schema};

  const auto single_res = TryLookup(ColumnName("", "s.a"), single_scope);

  ASSERT_TRUE(single_res.HasValue()) << single_res.GetStatus();
  EXPECT_EQ(single_res.Value(), Value(int64_t{10}));

  const Schema struct_schema(
      "", {Column(ColumnName("s", "info"), ValueType::kStruct)});
  const Row struct_row({Value::Struct({{"a", Value(int64_t{42})}})});
  const Scope struct_scope{.row = &struct_row, .schema = &struct_schema};

  const auto struct_res = TryLookup(ColumnName("", "s.info.a"), struct_scope);

  ASSERT_TRUE(struct_res.HasValue()) << struct_res.GetStatus();
  EXPECT_EQ(struct_res.Value(), Value(int64_t{42}));
}

TEST(ExecutorDetailDirectPart3Test,
     ExplainDerivedPushdownRetainsResidualWhereConjuncts) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3_exp_der_" + RandomString()));
  TransactionContext ctx = db->BeginContext();
  SqlEngine engine(*db);
  ExecSql(engine, ctx, "CREATE TABLE v (a INT64, b INT64)");
  auto partial_stmt = ParseSelectStmt(
      "SELECT a FROM (SELECT a, b FROM v WHERE b > 0 ORDER BY a LIMIT 10) d "
      "WHERE d.a > 1 AND RAND() > 0.5");
  ASSERT_NE(partial_stmt, nullptr);
  auto full_stmt = ParseSelectStmt(
      "SELECT a FROM (SELECT a, b FROM v WHERE b > 0 ORDER BY a LIMIT 10) d "
      "WHERE d.a > 1");
  ASSERT_NE(full_stmt, nullptr);

  std::ostringstream partial_plan;
  relational_detail::WriteEstimatedPhysicalPlan(ctx, *partial_stmt,
                                                partial_plan, 0);
  std::ostringstream full_plan;
  relational_detail::WriteEstimatedPhysicalPlan(ctx, *full_stmt, full_plan, 0);

  const std::string partial_text = partial_plan.str();
  EXPECT_NE(partial_text.find("below SubqueryScan"), std::string::npos)
      << partial_text;
  EXPECT_NE(partial_text.find("Filter "), std::string::npos) << partial_text;
  EXPECT_NE(partial_text.find("rand"), std::string::npos) << partial_text;
  const std::string full_text = full_plan.str();
  EXPECT_NE(full_text.find("below SubqueryScan"), std::string::npos)
      << full_text;
  EXPECT_EQ(full_text.find("Filter d.a > 1\n"), std::string::npos) << full_text;
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST(ExecutorDetailDirectPart3Test,
     ExplainHavingAndOrderByOnlyAggregatesEmitAggregateNode) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3_exp_hav_" + RandomString()));
  TransactionContext ctx = db->BeginContext();
  SqlEngine engine(*db);
  ExecSql(engine, ctx, "CREATE TABLE v (a INT64, b INT64)");
  auto having_stmt = ParseSelectStmt("SELECT 1 FROM v HAVING COUNT(*) > 0");
  ASSERT_NE(having_stmt, nullptr);
  auto order_stmt = ParseSelectStmt("SELECT 1 FROM v ORDER BY MAX(b)");
  ASSERT_NE(order_stmt, nullptr);

  std::ostringstream having_plan;
  relational_detail::WriteEstimatedPhysicalPlan(ctx, *having_stmt, having_plan,
                                                0);
  std::ostringstream order_plan;
  relational_detail::WriteEstimatedPhysicalPlan(ctx, *order_stmt, order_plan,
                                                0);

  const std::string having_text = having_plan.str();
  EXPECT_NE(having_text.find("Aggregate "), std::string::npos) << having_text;
  EXPECT_NE(having_text.find("strategy=scalar"), std::string::npos)
      << having_text;
  EXPECT_NE(having_text.find("having=true"), std::string::npos) << having_text;
  EXPECT_NE(having_text.find("Project columns=1"), std::string::npos)
      << having_text;
  const std::string order_text = order_plan.str();
  EXPECT_NE(order_text.find("Aggregate "), std::string::npos) << order_text;
  EXPECT_NE(order_text.find("strategy=scalar"), std::string::npos)
      << order_text;
  EXPECT_NE(order_text.find("Project columns=1"), std::string::npos)
      << order_text;
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST(ExecutorDetailDirectPart3Test,
     ExplainPkGroupAggregateEliminationKeepsProjectLine) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3_exp_pk_" + RandomString()));
  TransactionContext ctx = db->BeginContext();
  SqlEngine engine(*db);
  ExecSql(engine, ctx, "CREATE TABLE pk1 (a INT64 PRIMARY KEY, v INT64)");
  auto pk_stmt = ParseSelectStmt("SELECT a, MAX(v) FROM pk1 GROUP BY a");
  ASSERT_NE(pk_stmt, nullptr);
  auto pk_distinct_stmt =
      ParseSelectStmt("SELECT DISTINCT a, MAX(v) FROM pk1 GROUP BY a");
  ASSERT_NE(pk_distinct_stmt, nullptr);

  std::ostringstream pk_plan;
  relational_detail::WriteEstimatedPhysicalPlan(ctx, *pk_stmt, pk_plan, 0);
  std::ostringstream pk_distinct_plan;
  relational_detail::WriteEstimatedPhysicalPlan(ctx, *pk_distinct_stmt,
                                                pk_distinct_plan, 0);

  const std::string pk_text = pk_plan.str();
  EXPECT_EQ(pk_text.find("HashAggregate"), std::string::npos) << pk_text;
  EXPECT_EQ(pk_text.find("StreamAggregate"), std::string::npos) << pk_text;
  EXPECT_NE(pk_text.find("Project columns=2 distinct=false"), std::string::npos)
      << pk_text;
  const std::string pk_distinct_text = pk_distinct_plan.str();
  EXPECT_EQ(pk_distinct_text.find("HashAggregate"), std::string::npos)
      << pk_distinct_text;
  EXPECT_NE(pk_distinct_text.find("HashDistinct"), std::string::npos)
      << pk_distinct_text;
  EXPECT_NE(pk_distinct_text.find("Project columns=2 distinct=false"),
            std::string::npos)
      << pk_distinct_text;
  ASSERT_SUCCESS(ctx.PreCommit());
}

}  // namespace
}  // namespace tinylamb
