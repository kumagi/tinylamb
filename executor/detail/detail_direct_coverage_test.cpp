/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <gtest/gtest.h>

#include <atomic>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/query_parallelism.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/relational_sort_limit.hpp"
#include "executor/detail/rpt_transfer_graph.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/detail/window_eval_internal.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/statement.hpp"
#include "expression/window_function_expression.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "table/table.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

void ExecOk(SqlEngine& engine, TransactionContext& ctx, std::string_view sql) {
  auto res = engine.Execute(ctx, std::string(sql));
  ASSERT_TRUE(res.HasValue()) << sql << " (" << res.GetStatus() << ")";
  (void)res.Value().Collect();
}

void ExecExpectError(SqlEngine& engine, TransactionContext& ctx,
                     std::string_view sql) {
  auto res = engine.Execute(ctx, std::string(sql));
  if (res.HasValue()) {
    auto rows = res.Value().Collect();
    EXPECT_NE(res.Value().GetStatus(), Status::kSuccess) << sql;
  } else {
    EXPECT_NE(res.GetStatus(), Status::kSuccess) << sql;
  }
}

TEST(DetailDirectCoverageTest, WindowEvalPrefixAllModesTypesAndHaloCoverage) {
  const std::string db_name = "det_win_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));

  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecOk(engine, ctx,
           "CREATE TABLE w_tbl (grp INT64, ord INT64, iv INT64, dv FLOAT64, "
           "dt DATE, sv STRING) USING LSTABLE");
    ExecOk(engine, ctx,
           "CREATE TABLE w_ov (grp INT64, ord INT64, iv INT64) USING LSTABLE");
    {
      ASSIGN_OR_ASSERT_FAIL(Table, wt, db->GetTable(ctx, "w_tbl"));
      for (int64_t i = 0; i < 48; ++i) {
        const int64_t grp = i % 4;
        const int64_t ord = (i / 4) / 2;  // Duplicate peers in ORDER BY.
        const Value iv = (i % 7 == 0) ? Value() : Value((i + 1) * 3);
        Value dv;
        if (i % 6 == 0) {
          dv = Value();
        } else if (i == 11) {
          dv = Value(std::numeric_limits<double>::quiet_NaN());
        } else {
          dv = Value((static_cast<double>(i) * 1.25) - 10.0);
        }
        const Value dt =
            (i % 8 == 0) ? Value() : Value::DateFromDays(19000 + (i % 20));
        const Value sv =
            (i % 5 == 0) ? Value() : Value("str_" + std::to_string(i % 13));
        ASSERT_SUCCESS(
            wt.Insert(ctx.txn_, Row({Value(grp), Value(ord), iv, dv, dt, sv}))
                .GetStatus());
      }
      // Single all-NULL partition exercises empty-best / cnt == 0 branch.
      ASSERT_SUCCESS(
          wt.Insert(ctx.txn_, Row({Value(int64_t{99}), Value(int64_t{0}),
                                   Value(), Value(), Value(), Value()}))
              .GetStatus());

      ASSIGN_OR_ASSERT_FAIL(Table, wo, db->GetTable(ctx, "w_ov"));
      ASSERT_SUCCESS(
          wo.Insert(ctx.txn_, Row({Value(int64_t{1}), Value(int64_t{1}),
                                   Value(std::numeric_limits<int64_t>::max())}))
              .GetStatus());
      ASSERT_SUCCESS(
          wo.Insert(ctx.txn_, Row({Value(int64_t{1}), Value(int64_t{2}),
                                   Value(int64_t{1})}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  auto run_window_suite = [&](TransactionContext& ctx) {
    SqlEngine engine(*db);
    // 1. All 5 prefix ops x 3 frame modes (WholePartition, Rows, Peer) x
    // INT64 + FLOAT64 + DATE + STRING MIN/MAX, plus Halo LIMIT/OFFSET.
    for (std::string_view sql : {
             "SELECT grp, ord, "
             "  SUM(iv) OVER (PARTITION BY grp), "
             "  AVG(iv) OVER (PARTITION BY grp), "
             "  MIN(iv) OVER (PARTITION BY grp), "
             "  MAX(iv) OVER (PARTITION BY grp), "
             "  COUNT(iv) OVER (PARTITION BY grp), "
             "  SUM(dv) OVER (PARTITION BY grp), "
             "  AVG(dv) OVER (PARTITION BY grp), "
             "  MIN(dv) OVER (PARTITION BY grp), "
             "  MAX(dv) OVER (PARTITION BY grp), "
             "  COUNT(dv) OVER (PARTITION BY grp), "
             "  MIN(dt) OVER (PARTITION BY grp), "
             "  MAX(dt) OVER (PARTITION BY grp), "
             "  MIN(sv) OVER (PARTITION BY grp), "
             "  MAX(sv) OVER (PARTITION BY grp) "
             "FROM w_tbl",
             "SELECT grp, ord, "
             "  SUM(iv) OVER (PARTITION BY grp ORDER BY ord "
             "                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT "
             "ROW), "
             "  AVG(iv) OVER (PARTITION BY grp ORDER BY ord "
             "                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT "
             "ROW), "
             "  MIN(iv) OVER (PARTITION BY grp ORDER BY ord "
             "                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT "
             "ROW), "
             "  MAX(iv) OVER (PARTITION BY grp ORDER BY ord "
             "                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT "
             "ROW), "
             "  COUNT(iv) OVER (PARTITION BY grp ORDER BY ord "
             "                  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT "
             "ROW), "
             "  SUM(dv) OVER (PARTITION BY grp ORDER BY ord "
             "                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT "
             "ROW), "
             "  AVG(dv) OVER (PARTITION BY grp ORDER BY ord "
             "                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT "
             "ROW), "
             "  MIN(dv) OVER (PARTITION BY grp ORDER BY ord "
             "                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT "
             "ROW), "
             "  MAX(dv) OVER (PARTITION BY grp ORDER BY ord "
             "                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT "
             "ROW), "
             "  COUNT(dv) OVER (PARTITION BY grp ORDER BY ord "
             "                  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT "
             "ROW), "
             "  MIN(sv) OVER (PARTITION BY grp ORDER BY ord "
             "                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT "
             "ROW), "
             "  MAX(dt) OVER (PARTITION BY grp ORDER BY ord "
             "                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT "
             "ROW) "
             "FROM w_tbl",
             "SELECT grp, ord, "
             "  SUM(iv) OVER (PARTITION BY grp ORDER BY ord), "
             "  AVG(iv) OVER (PARTITION BY grp ORDER BY ord), "
             "  MIN(iv) OVER (PARTITION BY grp ORDER BY ord), "
             "  MAX(iv) OVER (PARTITION BY grp ORDER BY ord), "
             "  COUNT(iv) OVER (PARTITION BY grp ORDER BY ord), "
             "  SUM(dv) OVER (PARTITION BY grp ORDER BY ord), "
             "  AVG(dv) OVER (PARTITION BY grp ORDER BY ord), "
             "  MIN(dv) OVER (PARTITION BY grp ORDER BY ord), "
             "  MAX(dv) OVER (PARTITION BY grp ORDER BY ord), "
             "  COUNT(dv) OVER (PARTITION BY grp ORDER BY ord), "
             "  MIN(sv) OVER (PARTITION BY grp ORDER BY ord), "
             "  MAX(dt) OVER (PARTITION BY grp ORDER BY ord) "
             "FROM w_tbl",
             // Window Halo with non-zero OFFSET & LIMIT.
             "SELECT grp, ord, ROW_NUMBER() OVER (ORDER BY grp, ord), "
             "  SUM(iv) OVER (ORDER BY grp, ord) "
             "FROM w_tbl ORDER BY 1, 2 LIMIT 10 OFFSET 5",
             // Non-uniform cell types (kUniform = false via VALUES / UNION).
             "WITH m AS ("
             "  SELECT 1 AS grp, 1 AS ord, 10 AS iv, 1.5 AS dv "
             "  UNION ALL SELECT 1, 2, NULL, NULL "
             "  UNION ALL SELECT 1, 2, 20, 2.5 "
             "  UNION ALL SELECT 2, 1, 30, 3.5) "
             "SELECT "
             "  SUM(iv) OVER (PARTITION BY grp), "
             "  AVG(iv) OVER (PARTITION BY grp ORDER BY ord "
             "                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT "
             "ROW), "
             "  MIN(iv) OVER (PARTITION BY grp ORDER BY ord), "
             "  MAX(iv) OVER (PARTITION BY grp ORDER BY ord), "
             "  SUM(dv) OVER (PARTITION BY grp), "
             "  AVG(dv) OVER (PARTITION BY grp ORDER BY ord "
             "                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT "
             "ROW), "
             "  MIN(dv) OVER (PARTITION BY grp ORDER BY ord), "
             "  MAX(dv) OVER (PARTITION BY grp ORDER BY ord) "
             "FROM m",
         }) {
      ExecOk(engine, ctx, sql);
    }

    // Integer overflow inside ComputeInt64Prefix across all 3 modes.
    for (std::string_view err_sql : {
             "SELECT SUM(iv) OVER (PARTITION BY grp) FROM w_ov",
             "SELECT SUM(iv) OVER (PARTITION BY grp ORDER BY ord "
             "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM w_ov",
             "SELECT SUM(iv) OVER (PARTITION BY grp ORDER BY ord) FROM w_ov",
         }) {
      ExecExpectError(engine, ctx, err_sql);
    }
  };

  // Run first on row/heap/dirty table -> window_eval.cpp.
  {
    TransactionContext wctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecOk(engine, wctx,
           "INSERT INTO w_tbl VALUES (0, 9, 1, 0.5, DATE '2025-01-01', 'z')");
    run_window_suite(wctx);
    ASSERT_SUCCESS(wctx.PreCommit());
  }

  // Compact to LSTableStore/TLCS -> window_eval_columnar.cpp & columnar halo.
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "w_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    run_window_suite(ro);
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST(DetailDirectCoverageTest,
     FusedGroupedJoinStreamTlcsBlockScanAndFunctionsCoverage) {
  const std::string db_name = "det_fjs_" + RandomString();
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);

    // 1. Multi-block compacted table for FusedGroupedJoinStream bitmask loops
    // (64-row batches with full-pass, >= 24 popcount, < 24 popcount, & NULLs)
    // and FastNumericPred (kIntInMask64, kIntInList, kDoubleSingle/Range) and
    // 3-stage parallel scan.
    ExecOk(engine, ctx,
           "CREATE TABLE fg_dim (pk INT64 PRIMARY KEY, flt INT64) "
           "USING LSTABLE");
    ExecOk(engine, ctx,
           "CREATE TABLE fg_fact (fk INT64, gk INT64, dv FLOAT64, "
           "dt DATE, tag STRING, pad STRING) USING LSTABLE");
    {
      ASSIGN_OR_ASSERT_FAIL(Table, dim, db->GetTable(ctx, "fg_dim"));
      for (int64_t pk = 0; pk < 32; ++pk) {
        ASSERT_SUCCESS(
            dim.Insert(ctx.txn_, Row({Value(pk), Value(pk % 8)})).GetStatus());
      }
      ASSIGN_OR_ASSERT_FAIL(Table, fact, db->GetTable(ctx, "fg_fact"));
      const std::string pad(80, 'f');
      for (int64_t i = 0; i < 640; ++i) {
        const Value gk = (i % 31 == 0) ? Value() : Value(i % 200);
        const Value dv =
            (i % 19 == 0) ? Value() : Value(static_cast<double>(i % 100) * 0.5);
        const Value dt = Value::DateFromDays(19000 + (i % 30));
        const Value tag = (i % 2 == 0)
                              ? Value("tag_hit_" + std::to_string(i % 5))
                              : Value("miss_" + std::to_string(i % 5));
        ASSERT_SUCCESS(
            fact.Insert(ctx.txn_, Row({Value(i % 32), gk, dv, dt, tag,
                                       Value(std::string(pad))}))
                .GetStatus());
      }
    }
    ASSERT_SUCCESS(ctx.PreCommit());

    {
      TransactionContext cctx = db->BeginContext();
      ASSERT_SUCCESS(db->CompactTableToTlcs(cctx, "fg_dim"));
      ASSERT_SUCCESS(db->CompactTableToTlcs(cctx, "fg_fact"));
      ASSERT_SUCCESS(cctx.PreCommit());
    }
    ASSERT_SUCCESS(db->WriteCheckpoint().GetStatus());
  }

  // Reopen cleanly with TlcsFile backing.
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    TransactionContext ro = db->BeginReadOnlyContext();
    SqlEngine engine(*db);

    for (std::string_view sql : {
             // Grouped join stream (high/mid/low selectivities over >= 64 row
             // chunks):
             "SELECT f.gk, COUNT(*), SUM(f.dv), COUNT(DISTINCT f.fk) "
             "FROM fg_fact f JOIN fg_dim d ON f.fk = d.pk "
             "WHERE d.flt >= 0 GROUP BY f.gk",
             "SELECT f.gk, COUNT(*), SUM(f.dv) "
             "FROM fg_fact f JOIN fg_dim d ON f.fk = d.pk "
             "WHERE d.flt < 5 AND f.gk IS NOT NULL GROUP BY f.gk",
             "SELECT f.gk, COUNT(*) "
             "FROM fg_fact f JOIN fg_dim d ON f.fk = d.pk "
             "WHERE d.flt = 0 GROUP BY f.gk",
             // TLCS FastNumericPred: IN<=64 mask, wide IN list, DOUBLE single &
             // range bounds, and 3-stage parallel scan projection:
             "SELECT f.fk, f.dv, f.dt, f.tag FROM fg_fact f "
             "WHERE f.fk IN (1, 3, 5, 7, 9, 11, 13, 15, 17, 19) "
             "  AND f.dv >= 1.5 AND f.dv <= 35.0 AND f.tag LIKE '%hit%'",
             "SELECT f.gk, f.dv, f.tag FROM fg_fact f "
             "WHERE f.gk IN (1, 10, 50, 100, 150, 199) "
             "  AND f.dv > 2.0 AND f.dv < 40.0",
             "SELECT f.fk, f.dv FROM fg_fact f "
             "WHERE f.dv = 2.5 OR f.dv != 0.0 AND f.dv <= 10.0 AND f.dv >= 1.0",
             // Right & Full JOIN LATERAL (uncorrelated) with USING / ON:
             "SELECT a.pk, b.v "
             "FROM (SELECT pk FROM fg_dim WHERE pk < 3) a "
             "RIGHT JOIN LATERAL (SELECT 1 AS pk, 100 AS v "
             "                    UNION ALL SELECT 50, 200) b USING (pk)",
             "SELECT a.pk, b.pk2, b.v "
             "FROM (SELECT pk FROM fg_dim WHERE pk = 999) a "
             "FULL JOIN LATERAL (SELECT 1 AS pk2, 100 AS v) b ON a.pk = b.pk2",
             // ARRAY CONCAT / || & scalar ops:
             "SELECT ARRAY[1, 2] || ARRAY[3, 4], "
             "       CONCAT(ARRAY['a'], ARRAY['b']), "
             "       CONCAT(ARRAY[1], CAST(NULL AS ARRAY<INT64>))",
         }) {
      ExecOk(engine, ro, sql);
    }

    for (std::string_view err_sql : {
             "SELECT CONCAT(ARRAY[1], 2)",
             "SELECT CONCAT(ARRAY[1], ARRAY['a'])",
             "SELECT ARRAY_FIRST(ARRAY[])",
         }) {
      ExecExpectError(engine, ro, err_sql);
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

std::vector<Row> RunCollectRows(SqlEngine& engine, TransactionContext& ctx,
                                std::string_view sql) {
  auto res = engine.Execute(ctx, std::string(sql));
  EXPECT_TRUE(res.HasValue()) << sql << " (" << res.GetStatus() << ")";
  if (!res.HasValue()) {
    return {};
  }
  std::vector<Row> rows = res.Value().Collect();
  EXPECT_SUCCESS(res.Value().GetStatus()) << sql;
  return rows;
}

TEST(DetailDirectCoverageTest, GroupedLowCardOrderedAggregateScalesWorkers) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "execute_query binary unavailable";
  }

  const std::string db_name = "det_lo_card_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  constexpr size_t kFactRows = 70000;
  constexpr size_t kNullRows = 10000;
  std::map<int64_t, std::pair<int64_t, int64_t>> expected_cnt_sum;
  std::map<int64_t, double> expected_dbl_sum;
  std::map<std::optional<int64_t>, std::pair<int64_t, int64_t>>
      expected_null_cnt_sum;
  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecOk(engine, ctx,
           "CREATE TABLE fact (lo_key INT64, val1 INT64, val2 FLOAT64) "
           "USING LSTABLE");
    ExecOk(engine, ctx,
           "CREATE TABLE fact_null (lo_key INT64, val1 INT64) USING LSTABLE");
    ASSIGN_OR_ASSERT_FAIL(Table, ft, db->GetTable(ctx, "fact"));
    for (size_t i = 0; i < kFactRows; ++i) {
      const auto k = static_cast<int64_t>((i * 7 + (i / 1024)) % 16);
      const int64_t v1 = 900 + static_cast<int64_t>(i % 500);
      const double v2 = (static_cast<double>((i % 251) + 1) * 0.125) + 1e-7;
      ASSERT_SUCCESS(ft.Insert(ctx.txn_, Row({Value(k), Value(v1), Value(v2)}))
                         .GetStatus());
      if (v1 >= 1000) {
        auto& entry = expected_cnt_sum[k];
        ++entry.first;
        entry.second += v1;
        expected_dbl_sum[k] += v2;
      }
    }
    ASSIGN_OR_ASSERT_FAIL(Table, nt, db->GetTable(ctx, "fact_null"));
    for (size_t i = 0; i < kNullRows; ++i) {
      const std::optional<int64_t> k =
          (i % 7 == 0)
              ? std::nullopt
              : std::optional<int64_t>(static_cast<int64_t>(i % 9) - 3);
      const auto v1 = static_cast<int64_t>((i % 100) + 1);
      ASSERT_SUCCESS(
          nt.Insert(ctx.txn_, Row({k ? Value(*k) : Value(), Value(v1)}))
              .GetStatus());
      auto& entry = expected_null_cnt_sum[k];
      ++entry.first;
      entry.second += v1;
    }
    ASSERT_SUCCESS(ctx.PreCommit());
    for (std::string_view tbl : {"fact", "fact_null"}) {
      TransactionContext compact_ctx = db->BeginContext();
      ASSERT_SUCCESS(db->CompactTableToTlcs(compact_ctx, tbl));
      ASSERT_SUCCESS(compact_ctx.PreCommit());
    }
  }

  constexpr std::string_view kSqlAsc =
      "SELECT lo_key, COUNT(*) AS c, SUM(val1) AS s1, AVG(val2) AS a2 "
      "FROM fact WHERE val1 >= 1000 GROUP BY lo_key ORDER BY lo_key ASC";
  constexpr std::string_view kSqlDesc =
      "SELECT lo_key, COUNT(*) AS c, SUM(val1) AS s1, AVG(val2) AS a2 "
      "FROM fact WHERE val1 >= 1000 GROUP BY lo_key ORDER BY lo_key DESC";
  constexpr std::string_view kSqlLimit =
      "SELECT lo_key, COUNT(*) AS c, SUM(val1) AS s1, AVG(val2) AS a2 "
      "FROM fact WHERE val1 >= 1000 GROUP BY lo_key "
      "HAVING SUM(val1) > 0 ORDER BY lo_key ASC LIMIT 12";
  std::atomic<size_t> active{1};
  std::vector<Row> rows_1t;
  std::vector<Row> rows_4t_a;
  std::vector<Row> rows_4t_b;
  std::vector<Row> rows_strict;
  std::vector<Row> rows_desc_4t;
  std::vector<Row> rows_limit_4t;
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    SqlEngine engine(*db);
    {
      ScopedQueryParallelismBudget budget(&active, 1);
      rows_1t = RunCollectRows(engine, ro, kSqlAsc);
    }
    {
      ScopedQueryParallelismBudget budget(&active, 4);
      rows_4t_a = RunCollectRows(engine, ro, kSqlAsc);
      rows_4t_b = RunCollectRows(engine, ro, kSqlAsc);
      rows_desc_4t = RunCollectRows(engine, ro, kSqlDesc);
      rows_limit_4t = RunCollectRows(engine, ro, kSqlLimit);
      ScopedEnvVar strict("TINYLAMB_STRICT_SERIAL_DOUBLE_AGG", "1");
      rows_strict = RunCollectRows(engine, ro, kSqlAsc);
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }

  ASSERT_EQ(rows_1t.size(), expected_cnt_sum.size());
  ASSERT_EQ(rows_4t_a.size(), expected_cnt_sum.size());
  ASSERT_EQ(rows_4t_b.size(), expected_cnt_sum.size());
  ASSERT_EQ(rows_strict.size(), expected_cnt_sum.size());
  ASSERT_EQ(rows_desc_4t.size(), expected_cnt_sum.size());
  ASSERT_EQ(rows_limit_4t.size(), 12U);
  for (size_t idx = 0; idx < rows_4t_a.size(); ++idx) {
    const auto expected_k = static_cast<int64_t>(idx);
    const auto [exp_cnt, exp_sum] = expected_cnt_sum.at(expected_k);
    const double exp_avg =
        expected_dbl_sum.at(expected_k) / static_cast<double>(exp_cnt);
    EXPECT_EQ(rows_4t_a[idx][0], Value(expected_k));
    EXPECT_EQ(rows_4t_a[idx][1], Value(exp_cnt));
    EXPECT_EQ(rows_4t_a[idx][2], Value(exp_sum));
    EXPECT_EQ(rows_1t[idx][0], Value(expected_k));
    EXPECT_EQ(rows_1t[idx][1], Value(exp_cnt));
    EXPECT_EQ(rows_1t[idx][2], Value(exp_sum));
    EXPECT_EQ(rows_strict[idx][2], Value(exp_sum));
    ASSERT_EQ(rows_4t_a[idx][3].type, ValueType::kDouble);
    ASSERT_EQ(rows_4t_b[idx][3].type, ValueType::kDouble);
    ASSERT_EQ(rows_1t[idx][3].type, ValueType::kDouble);
    ASSERT_EQ(rows_strict[idx][3].type, ValueType::kDouble);
    EXPECT_NEAR(rows_4t_a[idx][3].value.double_value,
                rows_4t_b[idx][3].value.double_value, 1e-9);
    EXPECT_NEAR(rows_4t_a[idx][3].value.double_value,
                rows_1t[idx][3].value.double_value, 1e-9);
    EXPECT_NEAR(rows_4t_a[idx][3].value.double_value,
                rows_strict[idx][3].value.double_value, 1e-9);
    EXPECT_NEAR(rows_4t_a[idx][3].value.double_value, exp_avg, 1e-9);
    const size_t desc_idx = rows_desc_4t.size() - 1 - idx;
    EXPECT_EQ(rows_desc_4t[desc_idx][0], Value(expected_k));
    EXPECT_EQ(rows_desc_4t[desc_idx][1], Value(exp_cnt));
    EXPECT_EQ(rows_desc_4t[desc_idx][2], Value(exp_sum));
    ASSERT_EQ(rows_desc_4t[desc_idx][3].type, ValueType::kDouble);
    EXPECT_NEAR(rows_desc_4t[desc_idx][3].value.double_value, exp_avg, 1e-9);
    if (idx < rows_limit_4t.size()) {
      EXPECT_EQ(rows_limit_4t[idx][0], Value(expected_k));
      EXPECT_EQ(rows_limit_4t[idx][2], Value(exp_sum));
    }
  }

  for (const auto& [sql, asc, nulls_first] :
       std::vector<std::tuple<std::string_view, bool, bool>>{
           {"SELECT lo_key, COUNT(*), SUM(val1) FROM fact_null "
            "GROUP BY lo_key ORDER BY lo_key ASC",
            true, true},
           {"SELECT lo_key, COUNT(*), SUM(val1) FROM fact_null "
            "GROUP BY lo_key ORDER BY lo_key ASC NULLS LAST",
            true, false},
           {"SELECT lo_key, COUNT(*), SUM(val1) FROM fact_null "
            "GROUP BY lo_key ORDER BY lo_key DESC",
            false, false},
           {"SELECT lo_key, COUNT(*), SUM(val1) FROM fact_null "
            "GROUP BY lo_key ORDER BY lo_key DESC NULLS FIRST",
            false, true},
       }) {
    std::vector<std::optional<int64_t>> expected_order;
    if (nulls_first) {
      expected_order.emplace_back(std::nullopt);
    }
    if (asc) {
      for (int64_t k = -3; k <= 5; ++k) {
        expected_order.emplace_back(k);
      }
    } else {
      for (int64_t k = 5; k >= -3; --k) {
        expected_order.emplace_back(k);
      }
    }
    if (!nulls_first) {
      expected_order.emplace_back(std::nullopt);
    }

    TransactionContext ro = db->BeginReadOnlyContext();
    SqlEngine engine(*db);
    ScopedQueryParallelismBudget budget(&active, 4);
    const std::vector<Row> rows = RunCollectRows(engine, ro, sql);
    ASSERT_SUCCESS(ro.PreCommit());

    ASSERT_EQ(rows.size(), expected_order.size()) << sql;
    for (size_t i = 0; i < rows.size(); ++i) {
      if (expected_order[i].has_value()) {
        ASSERT_FALSE(rows[i][0].IsNull()) << sql << " row=" << i;
        EXPECT_EQ(rows[i][0], Value(*expected_order[i]));
      } else {
        EXPECT_TRUE(rows[i][0].IsNull()) << sql << " row=" << i;
      }
      const auto [cnt, sum] = expected_null_cnt_sum.at(expected_order[i]);
      EXPECT_EQ(rows[i][1], Value(cnt));
      EXPECT_EQ(rows[i][2], Value(sum));
    }
  }
}

TEST(DetailDirectCoverageTest,
     SignedSumAndDistinctSurviveCancellationAndSpill) {
  if (!GoogleSqlFrontend::Available())
    GTEST_SKIP() << "execute_query binary unavailable";
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("signed_sum_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginContext();
  SqlEngine engine(*db);
  ExecOk(engine, ctx, "CREATE TABLE r(v INT64)");
  ExecOk(engine, ctx,
         "INSERT INTO r VALUES (9223372036854775807), (NULL), (1), (-1), (-1)");
  auto& budget = ProcessMemoryBudget::Global();
  const bool forced = budget.AlwaysSpillEnabled();
  const ScopeExit reset([&] { budget.SetTestAlwaysSpill(forced); });

  for (bool spill : {false, true}) {
    SCOPED_TRACE(spill);
    budget.SetTestAlwaysSpill(spill);
    const auto bulk = RunCollectRows(engine, ctx, "SELECT SUM(v) FROM r");
    const auto distinct =
        RunCollectRows(engine, ctx, "SELECT SUM(DISTINCT v), COUNT(v) FROM r");

    EXPECT_EQ(bulk, std::vector<Row>{Row({Value(INT64_MAX - 1)})});
    EXPECT_EQ(distinct, std::vector<Row>{Row({Value(INT64_MAX), Value(4)})});
    ExecExpectError(engine, ctx, "SELECT SUM(v) FROM r WHERE v > 0");
  }
}

TEST(DetailDirectCoverageTest, ParallelSumInt64FinalRangeIsOrderIndependent) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "execute_query binary unavailable";
  }

  const std::string db_name = "det_sum64_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  constexpr size_t kLargeRows = 70000;
  constexpr size_t kSensitiveRows = 12000;
  constexpr int64_t kMaxInt = std::numeric_limits<int64_t>::max();
  std::map<int64_t, int64_t> expected_mixed_safe;
  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecOk(engine, ctx,
           "CREATE TABLE t_mixed_safe (k INT64, v INT64) USING LSTABLE");
    ExecOk(engine, ctx,
           "CREATE TABLE t_same_sign_ov (k INT64, v INT64) USING LSTABLE");
    ExecOk(engine, ctx,
           "CREATE TABLE t_ov_early (k INT64, v INT64) USING LSTABLE");
    ExecOk(engine, ctx,
           "CREATE TABLE t_ov_recover (k INT64, v INT64) USING LSTABLE");
    ASSIGN_OR_ASSERT_FAIL(Table, ms, db->GetTable(ctx, "t_mixed_safe"));
    ASSIGN_OR_ASSERT_FAIL(Table, ss, db->GetTable(ctx, "t_same_sign_ov"));
    for (size_t i = 0; i < kLargeRows; ++i) {
      const auto k = static_cast<int64_t>(i % 8);
      const int64_t v =
          ((i % 2 == 0) ? 1 : -1) * static_cast<int64_t>(1000 + (i % 500));
      ASSERT_SUCCESS(
          ms.Insert(ctx.txn_, Row({Value(k), Value(v)})).GetStatus());
      expected_mixed_safe[k] += v;
      auto sv = static_cast<int64_t>(i % 100);
      if (k == 3 && i == 3) {
        sv = kMaxInt - 10;
      } else if (k == 3 && i == kLargeRows - 5) {
        sv = 20;
      }
      ASSERT_SUCCESS(
          ss.Insert(ctx.txn_, Row({Value(k % 4), Value(sv)})).GetStatus());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, oe, db->GetTable(ctx, "t_ov_early"));
    ASSIGN_OR_ASSERT_FAIL(Table, orv, db->GetTable(ctx, "t_ov_recover"));
    for (size_t i = 0; i < kSensitiveRows; ++i) {
      int64_t ve = 0;
      if (i == 0) {
        ve = kMaxInt;
      } else if (i == 9000) {
        ve = 5;
      } else if (i == kSensitiveRows - 1) {
        ve = -10;
      }
      ASSERT_SUCCESS(
          oe.Insert(ctx.txn_, Row({Value(int64_t{0}), Value(ve)})).GetStatus());
      int64_t vr = 0;
      if (i == 0) {
        vr = -10;
      } else if (i == 9000) {
        vr = kMaxInt;
      } else if (i == kSensitiveRows - 1) {
        vr = 5;
      }
      ASSERT_SUCCESS(orv.Insert(ctx.txn_, Row({Value(int64_t{0}), Value(vr)}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
    for (std::string_view tbl :
         {"t_mixed_safe", "t_same_sign_ov", "t_ov_early", "t_ov_recover"}) {
      TransactionContext compact_ctx = db->BeginContext();
      ASSERT_SUCCESS(db->CompactTableToTlcs(compact_ctx, tbl));
      ASSERT_SUCCESS(compact_ctx.PreCommit());
    }
  }

  std::atomic<size_t> active{1};
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    SqlEngine engine(*db);
    ScopedQueryParallelismBudget budget(&active, 4);

    for (std::string_view sql : {
             "SELECT k, SUM(v) FROM t_mixed_safe GROUP BY k ORDER BY k ASC",
             "SELECT k, SUM(v) FROM t_mixed_safe GROUP BY k "
             "ORDER BY k ASC LIMIT 8",
         }) {
      const std::vector<Row> rows = RunCollectRows(engine, ro, sql);
      ASSERT_EQ(rows.size(), expected_mixed_safe.size()) << sql;
      for (size_t i = 0; i < rows.size(); ++i) {
        EXPECT_EQ(rows[i][0], Value(static_cast<int64_t>(i)));
        EXPECT_EQ(rows[i][1],
                  Value(expected_mixed_safe.at(static_cast<int64_t>(i))));
      }
    }

    for (std::string_view err_sql : {
             "SELECT k, SUM(v) FROM t_same_sign_ov GROUP BY k ORDER BY k ASC",
             "SELECT k, SUM(v) FROM t_same_sign_ov GROUP BY k "
             "ORDER BY k ASC LIMIT 4",
         }) {
      ExecExpectError(engine, ro, err_sql);
    }

    for (std::string_view ok_sql : {
             "SELECT k, SUM(v) FROM t_ov_early GROUP BY k ORDER BY k ASC",
             "SELECT k, SUM(v) FROM t_ov_early GROUP BY k "
             "ORDER BY k ASC LIMIT 4",
             "SELECT k, SUM(v) FROM t_ov_recover GROUP BY k ORDER BY k ASC",
             "SELECT k, SUM(v) FROM t_ov_recover GROUP BY k "
             "ORDER BY k ASC LIMIT 4",
         }) {
      const std::vector<Row> rows = RunCollectRows(engine, ro, ok_sql);
      ASSERT_EQ(rows.size(), 1U) << ok_sql;
      EXPECT_EQ(rows[0][0], Value(int64_t{0}));
      EXPECT_EQ(rows[0][1], Value(kMaxInt - 5));
    }

    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST(RptTransferGraphTest, SkipsBackwardIntoBuildAttachedLeafWithoutExternal) {
  const std::vector<RptGraphNode> two_nodes = {
      {.est_rows = 20000, .has_selective_pred = true},
      {.est_rows = 1200, .has_selective_pred = true},
  };
  RptGraphEdge covered_edge{
      .u = 0,
      .v = 1,
      .u_slots = {0},
      .v_slots = {0},
      .key_types = {ValueType::kInt64},
      .can_piggyback_v_to_u = true,
      .covered_by_existing_df_v_to_u = true,
  };
  RptGraphEdge piggy_edge = covered_edge;
  piggy_edge.covered_by_existing_df_v_to_u = false;

  const auto covered = SolveRptTransferGraph(two_nodes, {covered_edge});
  const auto piggy = SolveRptTransferGraph(two_nodes, {piggy_edge});

  EXPECT_EQ(covered.forward_edges, 0U);
  EXPECT_EQ(covered.backward_edges, 0U);
  EXPECT_EQ(piggy.backward_edges, 0U);
  ASSERT_EQ(piggy.forward_edges, 1U);
  EXPECT_TRUE(piggy.edges[0].piggyback);
}

TEST(RptTransferGraphTest, KeepsBackwardForStarChainAndSmallerSource) {
  // Star: d2 (50, selective) -> fact (20000, selective) -> d1 (2000,
  // build-attached). External pruning from d2 keeps fact -> d1.
  const std::vector<RptGraphNode> star_nodes = {
      {.est_rows = 20000, .has_selective_pred = true},
      {.est_rows = 2000, .has_selective_pred = false},
      {.est_rows = 50, .has_selective_pred = true},
  };
  const std::vector<RptGraphEdge> star_edges = {
      {.u = 0,
       .v = 1,
       .u_slots = {0},
       .v_slots = {0},
       .key_types = {ValueType::kInt64},
       .can_piggyback_v_to_u = true,
       .covered_by_existing_df_v_to_u = true},
      {.u = 0,
       .v = 2,
       .u_slots = {1},
       .v_slots = {0},
       .key_types = {ValueType::kInt64},
       .can_piggyback_v_to_u = true},
  };
  // Smaller parent p (2000, selective) -> larger leaf u (5000, selective)
  // under an unselective root (100000).
  const std::vector<RptGraphNode> smaller_src_nodes = {
      {.est_rows = 100000, .has_selective_pred = false},
      {.est_rows = 2000, .has_selective_pred = true},
      {.est_rows = 5000, .has_selective_pred = true},
  };
  const std::vector<RptGraphEdge> smaller_src_edges = {
      {.u = 0,
       .v = 1,
       .u_slots = {0},
       .v_slots = {0},
       .key_types = {ValueType::kInt64}},
      {.u = 1,
       .v = 2,
       .u_slots = {1},
       .v_slots = {0},
       .key_types = {ValueType::kInt64},
       .can_piggyback_v_to_u = true,
       .covered_by_existing_df_v_to_u = true},
  };

  const auto star = SolveRptTransferGraph(star_nodes, star_edges);
  const auto smaller_src =
      SolveRptTransferGraph(smaller_src_nodes, smaller_src_edges);

  EXPECT_EQ(star.backward_edges, 1U);
  EXPECT_EQ(smaller_src.backward_edges, 1U);
}

TEST(RptTransferGraphTest, SolvesAllComponentsCyclePassAndBudgetNdvGate) {
  // Two disconnected components: (0: 10000 -- 1: 100) and (2: 5000 -- 3: 50).
  const std::vector<RptGraphNode> two_comp_nodes = {
      {.est_rows = 10000},
      {.est_rows = 100, .has_selective_pred = true},
      {.est_rows = 5000},
      {.est_rows = 50, .has_selective_pred = true},
  };
  const std::vector<RptGraphEdge> two_comp_edges = {
      {.u = 0,
       .v = 1,
       .u_slots = {0},
       .v_slots = {0},
       .key_types = {ValueType::kInt64}},
      {.u = 2,
       .v = 3,
       .u_slots = {0},
       .v_slots = {0},
       .key_types = {ValueType::kInt64}},
  };
  const auto two_comp = SolveRptTransferGraph(two_comp_nodes, two_comp_edges);

  EXPECT_EQ(two_comp.edges.size(), 2U);
  EXPECT_EQ(two_comp.forward_edges, 2U);

  // Triangle: 0 (5000) -- 1 (200) -- 2 (20) -- 0 (5000).
  const std::vector<RptGraphNode> tri_nodes = {
      {.est_rows = 5000},
      {.est_rows = 200},
      {.est_rows = 20, .has_selective_pred = true},
  };
  const std::vector<RptGraphEdge> tri_edges = {
      {.u = 0,
       .v = 1,
       .u_slots = {0},
       .v_slots = {0},
       .key_types = {ValueType::kInt64}},
      {.u = 0,
       .v = 2,
       .u_slots = {1},
       .v_slots = {0},
       .key_types = {ValueType::kInt64}},
      {.u = 1,
       .v = 2,
       .u_slots = {1},
       .v_slots = {0},
       .key_types = {ValueType::kInt64}},
  };
  const auto tri = SolveRptTransferGraph(tri_nodes, tri_edges);

  EXPECT_EQ(tri.forward_edges, 2U);
  EXPECT_EQ(tri.cycle_edges, 1U);
  ASSERT_EQ(tri.edges.back().direction, RptTransferDirection::kCycle);
  EXPECT_EQ(tri.edges.back().src_node, 2U);
  EXPECT_EQ(tri.edges.back().dst_node, 1U);

  RptGraphSolveOptions no_cycle;
  no_cycle.enable_cycle_pass = false;
  const auto tri_no_cycle =
      SolveRptTransferGraph(tri_nodes, tri_edges, no_cycle);
  EXPECT_EQ(tri_no_cycle.cycle_edges, 0U);

  // Large (> 2097152 rows) source is allowed when bloom_budget_bytes fits and
  // NDV proves savings > scan cost; blocked when budget saturates or NDV has
  // no domain reduction.
  const std::vector<RptGraphNode> big_nodes = {
      {.est_rows = 50'000'000, .est_ndv = 50'000'000},
      {.est_rows = 3'000'000, .has_selective_pred = true, .est_ndv = 3'000'000},
  };
  const std::vector<RptGraphEdge> big_edges = {
      {.u = 0,
       .v = 1,
       .u_slots = {0},
       .v_slots = {0},
       .key_types = {ValueType::kInt64}},
  };
  RptGraphSolveOptions generous;
  generous.bloom_budget_bytes = size_t{8} << 20;
  const auto big_ok = SolveRptTransferGraph(big_nodes, big_edges, generous);
  EXPECT_EQ(big_ok.forward_edges, 1U);

  RptGraphSolveOptions tight;
  tight.bloom_budget_bytes = 4096;
  const auto big_blocked = SolveRptTransferGraph(big_nodes, big_edges, tight);
  EXPECT_EQ(big_blocked.forward_edges, 0U);

  const std::vector<RptGraphNode> full_overlap_nodes = {
      {.est_rows = 100'000, .est_ndv = 10'000},
      {.est_rows = 50'000, .has_selective_pred = true, .est_ndv = 10'000},
  };
  const auto no_gain =
      SolveRptTransferGraph(full_overlap_nodes, big_edges, generous);
  EXPECT_EQ(no_gain.forward_edges, 0U);
  EXPECT_GE(no_gain.edges_pruned_unselective, 1U);
}

TEST(RptTransferGraphTest, R7aRoiGatePreventsStarBackwardRescanAndUnfiltered) {
  const std::vector<RptGraphNode> star_nodes = {
      {.est_rows = 200'000, .has_selective_pred = false},
      {.est_rows = 3'200, .has_selective_pred = true},
      {.est_rows = 1'500, .has_selective_pred = true},
      {.est_rows = 750, .has_selective_pred = true},
  };
  const std::vector<RptGraphEdge> star_edges = {
      {.u = 0,
       .v = 1,
       .u_slots = {0},
       .v_slots = {0},
       .key_types = {ValueType::kInt64},
       .can_piggyback_v_to_u = true,
       .covered_by_existing_df_v_to_u = true,
       .u_est_ndv = 4'000,
       .v_est_ndv = 3'200},
      {.u = 0,
       .v = 2,
       .u_slots = {1},
       .v_slots = {0},
       .key_types = {ValueType::kInt64},
       .can_piggyback_v_to_u = true,
       .covered_by_existing_df_v_to_u = true,
       .u_est_ndv = 2'000,
       .v_est_ndv = 1'500},
      {.u = 0,
       .v = 3,
       .u_slots = {2},
       .v_slots = {0},
       .key_types = {ValueType::kInt64},
       .can_piggyback_v_to_u = true,
       .covered_by_existing_df_v_to_u = true,
       .u_est_ndv = 1'000,
       .v_est_ndv = 750},
  };
  const std::vector<RptGraphNode> small_gain_nodes = {
      {.est_rows = 200'000, .has_selective_pred = true, .est_ndv = 10},
      {.est_rows = 4'000, .has_selective_pred = false, .est_ndv = 4'000},
  };
  const std::vector<RptGraphEdge> small_gain_edges = {
      {.u = 0,
       .v = 1,
       .u_slots = {0},
       .v_slots = {0},
       .key_types = {ValueType::kInt64},
       .can_piggyback_v_to_u = true},
  };
  const std::vector<RptGraphNode> profitable_bwd_nodes = {
      {.est_rows = 100'000, .has_selective_pred = false, .est_ndv = 100'000},
      {.est_rows = 2'000, .has_selective_pred = true, .est_ndv = 100},
      {.est_rows = 20'000, .has_selective_pred = false, .est_ndv = 20'000},
  };
  const std::vector<RptGraphEdge> profitable_bwd_edges = {
      {.u = 0,
       .v = 1,
       .u_slots = {0},
       .v_slots = {0},
       .key_types = {ValueType::kInt64}},
      {.u = 1,
       .v = 2,
       .u_slots = {1},
       .v_slots = {0},
       .key_types = {ValueType::kInt64}},
  };
  const std::vector<RptGraphNode> build_cost_nodes = {
      {.est_rows = 10'000, .est_ndv = 10'000},
      {.est_rows = 4'800, .has_selective_pred = true, .est_ndv = 4'800},
  };
  const std::vector<RptGraphEdge> build_cost_edges = {
      {.u = 0,
       .v = 1,
       .u_slots = {0},
       .v_slots = {0},
       .key_types = {ValueType::kInt64}},
  };

  const auto star = SolveRptTransferGraph(star_nodes, star_edges);
  const auto small_gain =
      SolveRptTransferGraph(small_gain_nodes, small_gain_edges);
  const auto profitable =
      SolveRptTransferGraph(profitable_bwd_nodes, profitable_bwd_edges);
  const auto build_cost =
      SolveRptTransferGraph(build_cost_nodes, build_cost_edges);

  EXPECT_EQ(star.forward_edges, 0U);
  EXPECT_EQ(star.backward_edges, 0U);
  EXPECT_EQ(small_gain.forward_edges, 0U);
  EXPECT_EQ(small_gain.backward_edges, 0U);
  EXPECT_EQ(profitable.backward_edges, 1U);
  EXPECT_EQ(build_cost.forward_edges, 0U);
}

TEST(RptTransferGraphTest, WeightedMstSequentialRowsAndBackwardPiggyback) {
  // Triangle where direct edge 0-2 is unselective (100/100) while 0-1 (0.1) and
  // 1-2 (0.01) form a selective chain; Prim's weighted MST must attach 2 under
  // 1 (unlike unweighted BFS which attached 2 directly to root 0).
  const std::vector<RptGraphNode> mst_nodes = {
      {.est_rows = 100'000},
      {.est_rows = 10'000},
      {.est_rows = 100, .has_selective_pred = true},
  };
  const std::vector<RptGraphEdge> mst_edges = {
      {.u = 0,
       .v = 1,
       .u_slots = {0},
       .v_slots = {0},
       .key_types = {ValueType::kInt64},
       .u_est_ndv = 100'000,
       .v_est_ndv = 10'000},
      {.u = 0,
       .v = 2,
       .u_slots = {1},
       .v_slots = {0},
       .key_types = {ValueType::kInt64},
       .u_est_ndv = 100,
       .v_est_ndv = 100},
      {.u = 1,
       .v = 2,
       .u_slots = {1},
       .v_slots = {0},
       .key_types = {ValueType::kInt64},
       .u_est_ndv = 10'000,
       .v_est_ndv = 100},
  };
  RptGraphSolveOptions no_bwd;
  no_bwd.enable_backward = false;
  no_bwd.enable_cycle_pass = false;

  // Cascading chain: 2 -> 1 shrinks 1 from 100k to ~100, unlocking 1 -> 0 even
  // though 1's unreduced base NDV (100k) equals 0's NDV (100k).
  const std::vector<RptGraphNode> chain_nodes = {
      {.est_rows = 1'000'000},
      {.est_rows = 100'000},
      {.est_rows = 100, .has_selective_pred = true},
  };
  const std::vector<RptGraphEdge> chain_edges = {
      {.u = 0,
       .v = 1,
       .u_slots = {0},
       .v_slots = {0},
       .key_types = {ValueType::kInt64},
       .u_est_ndv = 100'000,
       .v_est_ndv = 100'000},
      {.u = 1,
       .v = 2,
       .u_slots = {1},
       .v_slots = {0},
       .key_types = {ValueType::kInt64},
       .u_est_ndv = 100'000,
       .v_est_ndv = 100},
  };

  // Sibling redundancy: 1 -> 0 shrinks 0 from 10k to ~10, so the costlier
  // second standalone pre-scan 2 -> 0 (1000 rows) is skipped.
  const std::vector<RptGraphNode> sib_nodes = {
      {.est_rows = 10'000},
      {.est_rows = 10, .has_selective_pred = true},
      {.est_rows = 1'000, .has_selective_pred = true},
  };
  const std::vector<RptGraphEdge> sib_edges = {
      {.u = 0,
       .v = 1,
       .u_slots = {0},
       .v_slots = {0},
       .key_types = {ValueType::kInt64},
       .u_est_ndv = 10'000,
       .v_est_ndv = 10},
      {.u = 0,
       .v = 2,
       .u_slots = {1},
       .v_slots = {0},
       .key_types = {ValueType::kInt64},
       .u_est_ndv = 10'000,
       .v_est_ndv = 1'000},
  };

  // Backward piggyback: root 0 (200k, selective, ndv=50) is the HashBuild side
  // of (0, 1); 0 -> 1 piggybacks with zero standalone scan and does not promote
  // sibling 2 -> 0 (already covered by DF).
  const std::vector<RptGraphNode> bwd_pb_nodes = {
      {.est_rows = 200'000, .has_selective_pred = true},
      {.est_rows = 4'000},
      {.est_rows = 100, .has_selective_pred = true},
  };
  const std::vector<RptGraphEdge> bwd_pb_edges = {
      {.u = 0,
       .v = 1,
       .u_slots = {0},
       .v_slots = {0},
       .key_types = {ValueType::kInt64},
       .can_piggyback_u_to_v = true,
       .u_est_ndv = 50,
       .v_est_ndv = 4'000},
      {.u = 0,
       .v = 2,
       .u_slots = {1},
       .v_slots = {0},
       .key_types = {ValueType::kInt64},
       .can_piggyback_v_to_u = true,
       .covered_by_existing_df_v_to_u = true,
       .u_est_ndv = 10'000,
       .v_est_ndv = 100},
  };

  const auto mst = SolveRptTransferGraph(mst_nodes, mst_edges, no_bwd);
  const auto chain = SolveRptTransferGraph(chain_nodes, chain_edges, no_bwd);
  const auto sib = SolveRptTransferGraph(sib_nodes, sib_edges, no_bwd);
  const auto bwd_pb = SolveRptTransferGraph(bwd_pb_nodes, bwd_pb_edges);

  ASSERT_EQ(mst.forward_edges, 2U);
  EXPECT_EQ(mst.edges[0].src_node, 2U);
  EXPECT_EQ(mst.edges[0].dst_node, 1U);
  EXPECT_EQ(mst.edges[1].src_node, 1U);
  EXPECT_EQ(mst.edges[1].dst_node, 0U);
  EXPECT_LE(mst.edges[1].src_est_rows, 150U);

  ASSERT_EQ(chain.forward_edges, 2U);
  EXPECT_EQ(chain.edges[0].src_node, 2U);
  EXPECT_EQ(chain.edges[0].dst_node, 1U);
  EXPECT_EQ(chain.edges[1].src_node, 1U);
  EXPECT_EQ(chain.edges[1].dst_node, 0U);
  EXPECT_LE(chain.edges[1].src_est_rows, 150U);

  ASSERT_EQ(sib.forward_edges, 1U);
  EXPECT_EQ(sib.edges[0].src_node, 1U);
  EXPECT_EQ(sib.edges[0].dst_node, 0U);

  EXPECT_EQ(bwd_pb.forward_edges, 0U);
  ASSERT_EQ(bwd_pb.backward_edges, 1U);
  EXPECT_EQ(bwd_pb.edges[0].src_node, 0U);
  EXPECT_EQ(bwd_pb.edges[0].dst_node, 1U);
  EXPECT_TRUE(bwd_pb.edges[0].piggyback);

  // A piggybacked backward edge p (0) -> u (1) runs during the main join
  // build, after standalone pre-scans, so it must not credit pruning or row
  // reduction to u for a standalone backward edge u -> w (2) or cycle u -> z.
  const std::vector<RptGraphNode> bwd_pb_chain_nodes = {
      {.est_rows = 200'000, .has_selective_pred = true},
      {.est_rows = 20'000},
      {.est_rows = 100'000},
  };
  const std::vector<RptGraphEdge> bwd_pb_chain_edges = {
      {.u = 0,
       .v = 1,
       .u_slots = {0},
       .v_slots = {0},
       .key_types = {ValueType::kInt64},
       .can_piggyback_u_to_v = true,
       .u_est_ndv = 50,
       .v_est_ndv = 20'000},
      {.u = 1,
       .v = 2,
       .u_slots = {1},
       .v_slots = {0},
       .key_types = {ValueType::kInt64},
       .u_est_ndv = 20'000,
       .v_est_ndv = 20'000},
  };
  const std::vector<RptGraphEdge> bwd_pb_cycle_edges = {
      bwd_pb_chain_edges[0],
      {.u = 0,
       .v = 2,
       .u_slots = {1},
       .v_slots = {1},
       .key_types = {ValueType::kInt64},
       .covered_by_existing_df_u_to_v = true,
       .u_est_ndv = 100'000,
       .v_est_ndv = 100'000},
      bwd_pb_chain_edges[1],
  };

  const auto bwd_pb_chain =
      SolveRptTransferGraph(bwd_pb_chain_nodes, bwd_pb_chain_edges);
  const auto bwd_pb_cycle =
      SolveRptTransferGraph(bwd_pb_chain_nodes, bwd_pb_cycle_edges);

  EXPECT_EQ(bwd_pb_chain.forward_edges, 0U);
  ASSERT_EQ(bwd_pb_chain.backward_edges, 1U);
  EXPECT_EQ(bwd_pb_chain.cycle_edges, 0U);
  EXPECT_EQ(bwd_pb_chain.edges[0].src_node, 0U);
  EXPECT_EQ(bwd_pb_chain.edges[0].dst_node, 1U);
  EXPECT_TRUE(bwd_pb_chain.edges[0].piggyback);

  EXPECT_EQ(bwd_pb_cycle.forward_edges, 0U);
  ASSERT_EQ(bwd_pb_cycle.backward_edges, 1U);
  EXPECT_EQ(bwd_pb_cycle.cycle_edges, 0U);
  EXPECT_EQ(bwd_pb_cycle.edges[0].src_node, 0U);
  EXPECT_EQ(bwd_pb_cycle.edges[0].dst_node, 1U);
  EXPECT_TRUE(bwd_pb_cycle.edges[0].piggyback);
}

TEST(RptTransferGraphTest, BushyBuildDfCoversOnlyInSubtreePruningDescendants) {
  RptGraphSolveOptions no_bwd;
  no_bwd.enable_backward = false;
  // 0 = lineitem, 1 = supplier, 2 = nation (filtered 2/25).
  const std::vector<RptGraphNode> nodes3 = {
      {.est_rows = 200'000, .has_selective_pred = false},
      {.est_rows = 2'000, .has_selective_pred = false},
      {.est_rows = 2, .has_selective_pred = true},
  };
  const RptGraphEdge n_to_s{
      .u = 1,
      .v = 2,
      .u_slots = {1},
      .v_slots = {0},
      .key_types = {ValueType::kInt64},
      .can_piggyback_v_to_u = true,
      .covered_by_existing_df_v_to_u = true,
      .u_est_ndv = 25,
      .v_est_ndv = 2,
      .df_build_begin = 2,
      .df_build_end = 3,
  };
  RptGraphEdge s_to_l_bushy{
      .u = 0,
      .v = 1,
      .u_slots = {0},
      .v_slots = {0},
      .key_types = {ValueType::kInt64},
      .covered_by_existing_df_v_to_u = true,
      .u_est_ndv = 2'000,
      .v_est_ndv = 2'000,
      .df_build_begin = 1,
      .df_build_end = 3,
  };
  RptGraphEdge s_to_l_left_deep = s_to_l_bushy;
  s_to_l_left_deep.df_build_end = 2;

  // 4-node chain: 3 = region (filtered 1/5) outside supplier⋈nation [1, 3).
  const std::vector<RptGraphNode> nodes4 = {
      {.est_rows = 200'000, .has_selective_pred = false},
      {.est_rows = 2'000, .has_selective_pred = false},
      {.est_rows = 25, .has_selective_pred = false},
      {.est_rows = 1, .has_selective_pred = true},
  };
  RptGraphEdge n_to_s_full = n_to_s;
  n_to_s_full.v_est_ndv = 25;
  const RptGraphEdge r_to_n{
      .u = 2,
      .v = 3,
      .u_slots = {1},
      .v_slots = {0},
      .key_types = {ValueType::kInt64},
      .can_piggyback_v_to_u = true,
      .covered_by_existing_df_v_to_u = true,
      .u_est_ndv = 5,
      .v_est_ndv = 1,
      .df_build_begin = 3,
      .df_build_end = 4,
  };

  const auto bushy =
      SolveRptTransferGraph(nodes3, {s_to_l_bushy, n_to_s}, no_bwd);
  const auto left_deep =
      SolveRptTransferGraph(nodes3, {s_to_l_left_deep, n_to_s}, no_bwd);
  const auto outside_grandchild = SolveRptTransferGraph(
      nodes4, {s_to_l_bushy, n_to_s_full, r_to_n}, no_bwd);

  EXPECT_EQ(bushy.forward_edges, 0U);
  EXPECT_EQ(left_deep.forward_edges, 2U);
  EXPECT_GE(outside_grandchild.forward_edges, 2U);
  EXPECT_TRUE(std::ranges::any_of(outside_grandchild.edges, [](const auto& e) {
    return e.src_node == 1U && e.dst_node == 0U && !e.piggyback;
  }));
}

TEST(RptTransferGraphTest, YannakakisFullReducerSelectsAcyclicMultiHopOnly) {
  const std::vector<RptGraphNode> chain_nodes = {
      {.est_rows = 100, .has_selective_pred = true, .est_ndv = 100},
      {.est_rows = 1600, .has_selective_pred = false, .est_ndv = 400},
      {.est_rows = 1600, .has_selective_pred = false, .est_ndv = 400},
      {.est_rows = 1600, .has_selective_pred = false, .est_ndv = 400},
      {.est_rows = 100, .has_selective_pred = true, .est_ndv = 100},
  };
  const auto mk_edge = [](size_t u, size_t v, size_t u_ndv, size_t v_ndv) {
    return RptGraphEdge{.u = u,
                        .v = v,
                        .u_slots = {0},
                        .v_slots = {0},
                        .key_types = {ValueType::kInt64},
                        .u_est_ndv = u_ndv,
                        .v_est_ndv = v_ndv};
  };
  const std::vector<RptGraphEdge> chain_edges = {
      mk_edge(0, 1, 100, 400),
      mk_edge(1, 2, 400, 400),
      mk_edge(2, 3, 400, 400),
      mk_edge(3, 4, 400, 100),
  };

  const auto fr = SolveRptTransferGraph(chain_nodes, chain_edges);
  EXPECT_EQ(fr.full_reducer_components, 1U);
  EXPECT_EQ(fr.forward_edges, 4U);
  EXPECT_EQ(fr.backward_edges, 4U);
  EXPECT_EQ(fr.cycle_edges, 0U);
  EXPECT_TRUE(std::ranges::all_of(fr.edges, [](const RptSolvedEdge& e) {
    return e.full_reducer && !e.piggyback;
  }));

  RptGraphSolveOptions no_fr;
  no_fr.enable_full_reducer = false;
  EXPECT_EQ(SolveRptTransferGraph(chain_nodes, chain_edges, no_fr)
                .full_reducer_components,
            0U);

  RptGraphSolveOptions no_bwd;
  no_bwd.enable_backward = false;
  EXPECT_EQ(SolveRptTransferGraph(chain_nodes, chain_edges, no_bwd)
                .full_reducer_components,
            0U);

  const std::vector<RptGraphNode> star_nodes = {
      {.est_rows = 10000, .has_selective_pred = false, .est_ndv = 1000},
      {.est_rows = 50, .has_selective_pred = true, .est_ndv = 50},
      {.est_rows = 50, .has_selective_pred = true, .est_ndv = 50},
  };
  const std::vector<RptGraphEdge> star_edges = {
      mk_edge(0, 1, 1000, 50),
      mk_edge(0, 2, 1000, 50),
  };
  EXPECT_EQ(
      SolveRptTransferGraph(star_nodes, star_edges).full_reducer_components,
      0U);

  const std::vector<RptGraphNode> unselective_chain = {
      {.est_rows = 400, .has_selective_pred = false, .est_ndv = 400},
      {.est_rows = 1600, .has_selective_pred = false, .est_ndv = 400},
      {.est_rows = 1600, .has_selective_pred = false, .est_ndv = 400},
      {.est_rows = 400, .has_selective_pred = false, .est_ndv = 400},
  };
  const std::vector<RptGraphEdge> unselective_edges = {
      mk_edge(0, 1, 400, 400),
      mk_edge(1, 2, 400, 400),
      mk_edge(2, 3, 400, 400),
  };
  EXPECT_EQ(SolveRptTransferGraph(unselective_chain, unselective_edges)
                .full_reducer_components,
            0U);

  std::vector<RptGraphEdge> cyclic_edges = chain_edges;
  cyclic_edges.push_back(mk_edge(0, 4, 100, 100));
  EXPECT_EQ(
      SolveRptTransferGraph(chain_nodes, cyclic_edges).full_reducer_components,
      0U);
}

TEST(RptTransferGraphTest, YannakakisFullReducerPiggybacksAndAppliesStageRoi) {
  const std::vector<RptGraphNode> chain_nodes = {
      {.est_rows = 100, .has_selective_pred = true, .est_ndv = 100},
      {.est_rows = 1600, .has_selective_pred = false, .est_ndv = 400},
      {.est_rows = 1600, .has_selective_pred = false, .est_ndv = 400},
      {.est_rows = 1600, .has_selective_pred = false, .est_ndv = 400},
      {.est_rows = 100, .has_selective_pred = true, .est_ndv = 100},
  };
  // Mutually exclusive can_piggyback_u_to_v / can_piggyback_v_to_u matching
  // plan/rpt_transfer_pass.cpp:516-517 (root 0 -> 1 -> 2 -> 3 -> 4).
  const auto mk_pb_edge = [](size_t u, size_t v, size_t u_ndv, size_t v_ndv,
                             bool pb_uv, bool pb_vu) {
    return RptGraphEdge{.u = u,
                        .v = v,
                        .u_slots = {0},
                        .v_slots = {0},
                        .key_types = {ValueType::kInt64},
                        .can_piggyback_u_to_v = pb_uv,
                        .can_piggyback_v_to_u = pb_vu,
                        .u_est_ndv = u_ndv,
                        .v_est_ndv = v_ndv};
  };
  // Rootward build-left chain (largest est_rows root is node 1, tree edges
  // directed 1->0, 1->2, 2->3, 3->4): all 4 bwd edges piggyback while fwd edges
  // run standalone.
  const std::vector<RptGraphEdge> bwd_pb_edges = {
      mk_pb_edge(0, 1, 100, 400, false, true),
      mk_pb_edge(1, 2, 400, 400, true, false),
      mk_pb_edge(2, 3, 400, 400, true, false),
      mk_pb_edge(3, 4, 400, 100, true, false),
  };

  const auto fr_pb = SolveRptTransferGraph(chain_nodes, bwd_pb_edges);

  EXPECT_EQ(fr_pb.full_reducer_components, 1U);
  EXPECT_EQ(fr_pb.forward_edges, 4U);
  EXPECT_EQ(fr_pb.backward_edges, 4U);
  size_t fwd_pb = 0;
  size_t bwd_pb = 0;
  for (const RptSolvedEdge& e : fr_pb.edges) {
    EXPECT_TRUE(e.full_reducer);
    if (e.direction == RptTransferDirection::kForward && e.piggyback) ++fwd_pb;
    if (e.direction == RptTransferDirection::kBackward && e.piggyback) ++bwd_pb;
  }
  EXPECT_EQ(fwd_pb, 0U);
  EXPECT_EQ(bwd_pb, 4U);

  // Mixed chain (root 1): standalone backward edge (2->3) promotes its
  // ancestor backward edge (1->2) and incoming forward edges while keeping
  // sibling (1->0) and leaf-ward (3->4) backward edges piggybacked.
  const std::vector<RptGraphEdge> mixed_edges = {
      mk_pb_edge(0, 1, 100, 400, false, true),
      mk_pb_edge(1, 2, 400, 400, true, false),
      mk_pb_edge(2, 3, 400, 400, false, true),
      mk_pb_edge(3, 4, 400, 100, true, false),
  };

  const auto fr_mixed = SolveRptTransferGraph(chain_nodes, mixed_edges);

  EXPECT_EQ(fr_mixed.full_reducer_components, 1U);
  size_t mixed_bwd_pb = 0;
  size_t mixed_fwd_pb = 0;
  for (const RptSolvedEdge& e : fr_mixed.edges) {
    EXPECT_TRUE(e.full_reducer);
    if (e.direction == RptTransferDirection::kForward && e.piggyback) {
      ++mixed_fwd_pb;
    }
    if (e.direction == RptTransferDirection::kBackward && e.piggyback) {
      ++mixed_bwd_pb;
    }
  }
  EXPECT_EQ(mixed_fwd_pb, 0U);
  EXPECT_EQ(mixed_bwd_pb, 2U);

  const std::vector<RptGraphNode> tiny_nodes = {
      {.est_rows = 10, .has_selective_pred = true, .est_ndv = 10},
      {.est_rows = 160, .has_selective_pred = false, .est_ndv = 40},
      {.est_rows = 160, .has_selective_pred = false, .est_ndv = 40},
      {.est_rows = 160, .has_selective_pred = false, .est_ndv = 40},
      {.est_rows = 10, .has_selective_pred = true, .est_ndv = 10},
  };
  const std::vector<RptGraphEdge> tiny_standalone = {
      mk_pb_edge(0, 1, 10, 40, false, false),
      mk_pb_edge(1, 2, 40, 40, false, false),
      mk_pb_edge(2, 3, 40, 40, false, false),
      mk_pb_edge(3, 4, 40, 10, false, false),
  };

  const auto fr_tiny = SolveRptTransferGraph(tiny_nodes, tiny_standalone);

  EXPECT_EQ(fr_tiny.full_reducer_components, 0U);
}

TEST(DetailDirectCoverageTest, NativeTemporalAggregatesSketchesAndTrackers) {
  using relational_detail::AggregateAccumulator;
  using relational_detail::AggregateInput;
  using relational_detail::CanonicalDistinctValue;
  using relational_detail::ColumnTypeTracker;
  using relational_detail::DistinctValueEqual;
  using relational_detail::DistinctValueHash;
  using relational_detail::GroupKeyEqual;
  using relational_detail::GroupKeyTransparentHash;
  using relational_detail::TryExtractSketchQuantilesStatic;
  using relational_detail::WindowColTypeSummary;

  const struct Sample {
    ValueType type;
    const char* sql_name;
    Value lo;
    Value hi;
  } samples[] = {
      {ValueType::kTimestamp, "TIMESTAMP", Value::Timestamp({-1, 0, 0}),
       Value::Timestamp({-1, 999'999'999, 0})},
      {ValueType::kDatetime, "DATETIME", Value::Datetime({-1, 999'999'999, 0}),
       Value::Datetime({0, 0, 0})},
      {ValueType::kTime, "TIME", Value::TimeFromNanos(kTimeMinNanos),
       Value::TimeFromNanos(kTimeMaxNanos)},
      {ValueType::kInterval, "INTERVAL", Value::Interval({-2, 5, -1}),
       Value::Interval({1, -3, 999})},
  };

  std::vector<Value> hll_sketches;
  for (const Sample& s : samples) {
    const Schema sc("s", {Column("x", s.type)});

    // MIN / MAX + partial state serialization round-trip.
    for (const bool is_min : {true, false}) {
      const AggregateExpression expr(
          is_min ? AggregationType::kMin : AggregationType::kMax,
          ColumnValueExp("x"));
      AggregateAccumulator a(&expr), b(&expr);
      ASSERT_SUCCESS(a.Add(Value()));
      ASSERT_SUCCESS(a.Add(s.hi));
      ASSERT_SUCCESS(b.Add(s.lo));
      std::string buf;
      ASSERT_SUCCESS(b.SerializePartialState(&buf));
      std::string_view sv(buf);
      ASSERT_SUCCESS(a.MergeSerializedPartialState(&sv));
      ASSIGN_OR_ASSERT_FAIL(Value, res, a.TryFinish());
      EXPECT_EQ(res, is_min ? s.lo : s.hi) << s.sql_name;
    }

    // COUNT(DISTINCT) + partial state serialization round-trip.
    {
      const AggregateExpression expr(AggregationType::kCount,
                                     ColumnValueExp("x"), /*distinct=*/true);
      AggregateAccumulator a(&expr), b(&expr);
      ASSERT_SUCCESS(a.Add(s.lo));
      ASSERT_SUCCESS(a.Add(s.lo));
      ASSERT_SUCCESS(a.Add(Value()));
      ASSERT_SUCCESS(b.Add(s.lo));
      ASSERT_SUCCESS(b.Add(s.hi));
      std::string buf;
      ASSERT_SUCCESS(b.SerializePartialState(&buf));
      std::string_view sv(buf);
      ASSERT_SUCCESS(a.MergeSerializedPartialState(&sv));
      ASSIGN_OR_ASSERT_FAIL(Value, res, a.TryFinish());
      EXPECT_EQ(res, Value(int64_t{2})) << s.sql_name;
    }

    // ARRAY_AGG preserves element SQL type (including all-NULL with schema).
    {
      const AggregateExpression expr(AggregationType::kArrayAgg,
                                     ColumnValueExp("x"));
      const auto shape = AggregateAccumulator::AnalyzeShape(&expr, &sc);
      AggregateAccumulator acc(&expr, shape);
      ASSERT_SUCCESS(acc.Add(Value()));
      ASSIGN_OR_ASSERT_FAIL(Value, all_null, acc.TryFinish());
      ASSERT_TRUE(all_null.IsArray());
      EXPECT_EQ(all_null.ArrayElementSqlType(), s.sql_name);

      AggregateAccumulator acc_vals(&expr);
      ASSERT_SUCCESS(acc_vals.Add(s.lo));
      ASSERT_SUCCESS(acc_vals.Add(s.hi));
      ASSIGN_OR_ASSERT_FAIL(Value, arr, acc_vals.TryFinish());
      EXPECT_EQ(arr.ArrayElementSqlType(), s.sql_name);
    }

    // APPROX_QUANTILES element type from both AnalyzeShape and runtime KLL.
    {
      const AggregateExpression expr(AggregationType::kApproxQuantiles,
                                     ColumnValueExp("x"));
      const auto shape = AggregateAccumulator::AnalyzeShape(&expr, &sc);
      EXPECT_EQ(shape.resolved_element_type, s.sql_name);

      AggregateAccumulator acc(&expr);
      for (const Value& v : {s.hi, s.lo, Value()}) {
        AggregateInput in;
        in.value = v;
        in.trailing_values = {Value(int64_t{1})};
        ASSERT_SUCCESS(acc.Add(std::move(in)));
      }
      ASSIGN_OR_ASSERT_FAIL(Value, q, acc.TryFinish());
      ASSERT_TRUE(q.IsArray());
      EXPECT_EQ(q.ArrayElementSqlType(), s.sql_name);
      ASSERT_EQ(q.ArrayElements().size(), 2U);
      EXPECT_EQ(q.ArrayElements()[0], s.lo);
      EXPECT_EQ(q.ArrayElements()[1], s.hi);
    }

    // APPROX_TOP_COUNT JSON-quotes native temporal values.
    {
      const AggregateExpression expr(AggregationType::kApproxTopCount,
                                     ColumnValueExp("x"));
      AggregateAccumulator acc(&expr);
      AggregateInput in;
      in.value = s.lo;
      in.trailing_values = {Value(int64_t{1})};
      ASSERT_SUCCESS(acc.Add(std::move(in)));
      ASSIGN_OR_ASSERT_FAIL(Value, top, acc.TryFinish());
      ASSERT_TRUE(top.IsArray());
      ASSERT_EQ(top.ArrayElements().size(), 1U);
      const std::string expected =
          "{\"value\":\"" + s.lo.AsString() + "\",\"count\":1}";
      EXPECT_EQ(top.ArrayElements()[0].AsStringView(), expected) << s.sql_name;
    }

    // HLL_COUNT.INIT / MERGE and TryExtractSketchQuantilesStatic round-trip.
    {
      const AggregateExpression init_expr(AggregationType::kHllInit,
                                          ColumnValueExp("x"));
      AggregateAccumulator h1(&init_expr), h2(&init_expr);
      ASSERT_SUCCESS(h1.Add(s.lo));
      ASSERT_SUCCESS(h1.Add(s.lo));
      ASSERT_SUCCESS(h2.Add(s.lo));
      ASSERT_SUCCESS(h2.Add(s.hi));
      EXPECT_NE(h1.Add(Value("mismatch")), Status::kSuccess);
      ASSIGN_OR_ASSERT_FAIL(Value, sk1, h1.TryFinish());
      ASSIGN_OR_ASSERT_FAIL(Value, sk2, h2.TryFinish());

      const AggregateExpression merge_expr(AggregationType::kHllMerge,
                                           ColumnValueExp("x"));
      AggregateAccumulator hm(&merge_expr);
      ASSERT_SUCCESS(hm.Add(sk1));
      ASSERT_SUCCESS(hm.Add(sk2));
      ASSIGN_OR_ASSERT_FAIL(Value, cnt, hm.TryFinish());
      EXPECT_EQ(cnt, Value(int64_t{2})) << s.sql_name;

      ASSIGN_OR_ASSERT_FAIL(Value, ext,
                            TryExtractSketchQuantilesStatic(sk2, 1));
      ASSERT_TRUE(ext.IsArray());
      EXPECT_EQ(ext.ArrayElementSqlType(), s.sql_name);
      ASSERT_EQ(ext.ArrayElements().size(), 2U);
      EXPECT_EQ(ext.ArrayElements()[0], s.lo);
      EXPECT_EQ(ext.ArrayElements()[1], s.hi);
      hll_sketches.push_back(std::move(sk1));
    }

    // CanonicalDistinctValue and GroupKey contract.
    EXPECT_EQ(CanonicalDistinctValue(s.lo), s.lo);
    EXPECT_TRUE(DistinctValueEqual{}(s.lo, s.lo));
    EXPECT_FALSE(DistinctValueEqual{}(s.lo, s.hi));
    EXPECT_EQ(DistinctValueHash{}(s.lo), DistinctValueHash{}(s.lo));
    EXPECT_TRUE(GroupKeyEqual{}(Row({s.lo}), Row({s.lo})));
    EXPECT_EQ(GroupKeyTransparentHash{}(std::vector<Value>{s.lo}),
              GroupKeyTransparentHash{}(std::vector<Value>{s.lo}));
  }

  // Cross-type HLL sketch merges must fail (including TIMESTAMP vs STRING and
  // TIMESTAMP vs DATETIME).
  const AggregateExpression str_init(AggregationType::kHllInit,
                                     ColumnValueExp("x"));
  AggregateAccumulator hs(&str_init);
  ASSERT_SUCCESS(hs.Add(Value("abc")));
  ASSIGN_OR_ASSERT_FAIL(Value, str_sk, hs.TryFinish());
  const AggregateExpression merge_expr(AggregationType::kHllMerge,
                                       ColumnValueExp("x"));
  for (const Value& other : {hll_sketches[1], str_sk}) {
    AggregateAccumulator hm(&merge_expr);
    ASSERT_SUCCESS(hm.Add(hll_sketches[0]));
    EXPECT_NE(hm.Add(other), Status::kSuccess);
  }
  EXPECT_FALSE(
      TryExtractSketchQuantilesStatic(Value("deadbeef"), 1).HasValue());
  for (const int64_t bad_num :
       {int64_t{0}, int64_t{-1}, std::numeric_limits<int64_t>::min(),
        int64_t{100'001}, int64_t{1'000'000'000'000LL},
        std::numeric_limits<int64_t>::max()}) {
    EXPECT_EQ(TryExtractSketchQuantilesStatic(hll_sketches[0], bad_num)
                  .GetStatus()
                  .GetCode(),
              StatusCode::kInvalidArgument)
        << bad_num;
  }

  // ColumnTypeTracker & WindowColTypeSummary treat kInterval as non-uniform.
  std::vector<std::vector<ColumnTypeTracker>> per_worker(1);
  per_worker[0].resize(3);
  per_worker[0][0].Observe(samples[0].lo);
  per_worker[0][1].Observe(samples[1].lo);
  per_worker[0][2].Observe(samples[2].lo);
  std::vector<Column> flat_cols{Column("ts", ValueType::kNull),
                                Column("dt", ValueType::kNull),
                                Column("tm", ValueType::kNull)};
  EXPECT_TRUE(ColumnTypeTracker::FinalizeColumns(per_worker, flat_cols));
  EXPECT_EQ(flat_cols[0].Type(), ValueType::kTimestamp);
  EXPECT_EQ(flat_cols[1].Type(), ValueType::kDatetime);
  EXPECT_EQ(flat_cols[2].Type(), ValueType::kTime);

  std::vector<std::vector<ColumnTypeTracker>> iv_worker(1);
  iv_worker[0].resize(1);
  iv_worker[0][0].Observe(samples[3].lo);
  std::vector<Column> iv_cols{Column("iv", ValueType::kNull)};
  EXPECT_FALSE(ColumnTypeTracker::FinalizeColumns(iv_worker, iv_cols));
  EXPECT_EQ(iv_cols[0].Type(), ValueType::kInterval);

  WindowColTypeSummary ws;
  ws.Observe(samples[3].lo);
  Column wcol("iv", ValueType::kNull);
  bool all_uniform = true;
  ws.ApplyToColumn(&wcol, &all_uniform);
  EXPECT_FALSE(all_uniform);
  EXPECT_EQ(wcol.Type(), ValueType::kInterval);
}

TEST(DetailDirectCoverageTest, NativeTemporalSortPrefixAndWindowEval) {
  using relational_detail::ApplyOrderBy;
  using relational_detail::ComputeOneWindow;
  using relational_detail::CteMap;
  using relational_detail::EstimateKeyedRowBytes;
  using relational_detail::KeyedRow;
  using relational_detail::Relation;

  const std::string db_name = "det_nt_sw_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  TransactionContext ctx = db->BeginContext();
  const CteMap ctes;

  // EstimateKeyedRowBytes includes kInterval payload bytes.
  KeyedRow kr_int{.keys = {Value(int64_t{1})}, .row = Row(), .sequence = 0};
  KeyedRow kr_iv{
      .keys = {Value::Interval({1, 2, 3})}, .row = Row(), .sequence = 0};
  EXPECT_EQ(EstimateKeyedRowBytes(kr_iv) - EstimateKeyedRowBytes(kr_int),
            kIntervalSerializedSize);

  // 1100 rows exercises both EncKeyPfx (>= 256) and radix sort (>= 1024).
  const Schema sort_sc(
      "st",
      {Column("ts", ValueType::kTimestamp), Column("dt", ValueType::kDatetime),
       Column("tm", ValueType::kTime), Column("iv", ValueType::kInterval),
       Column("id", ValueType::kInt64)});
  auto make_rel = [&](size_t n) {
    Relation rel;
    rel.schema = sort_sc;
    for (size_t i = 0; i < n; ++i) {
      const auto idx = static_cast<int64_t>((i * 73U + 19U) % n);
      if (i % 50 == 0) {
        rel.AddRow(Row({Value(), Value(), Value(), Value(),
                        Value(static_cast<int64_t>(i))}));
        continue;
      }
      const int64_t sec = (idx / 10) - 20;  // includes pre-1970 and ties
      const int32_t ns = static_cast<int32_t>((idx % 10) * 100'000'000);
      const int64_t tm =
          idx == 1 ? kTimeMaxNanos : (idx * 10'000'000'000LL) % kTimeMaxNanos;
      rel.AddRow(Row({Value::Timestamp({sec, ns, 0}),
                      Value::Datetime({sec, ns, 0}), Value::TimeFromNanos(tm),
                      Value::Interval({sec % 3, idx % 5 - 2, ns}),
                      Value(static_cast<int64_t>(i))}));
    }
    return rel;
  };
  auto check_sorted = [](const Relation& rel, size_t col, bool asc) {
    for (size_t i = 1; i < rel.rows.size(); ++i) {
      const Value& a = rel.rows[i - 1][col];
      const Value& b = rel.rows[i][col];
      if (a.IsNull() || b.IsNull()) {
        if (asc) {
          EXPECT_FALSE(!a.IsNull() && b.IsNull());
        } else {
          EXPECT_FALSE(a.IsNull() && !b.IsNull());
        }
        continue;
      }
      const int c = CompareForOrderBy(a, b);
      EXPECT_TRUE(asc ? c <= 0 : c >= 0) << "row " << i << " col " << col;
    }
  };
  for (const auto& [col, name, n] :
       std::vector<std::tuple<size_t, const char*, size_t>>{
           {0, "ts", 300}, {1, "dt", 300}, {2, "tm", 1100}, {3, "iv", 300}}) {
    for (const bool asc : {true, false}) {
      Relation rel = make_rel(n);
      SelectStatement stmt;
      stmt.SetOrderBy(
          {SelectStatement::OrderByTerm{.expression = ColumnValueExp(name),
                                        .ascending = asc,
                                        .nulls_first = std::nullopt}});
      ASSERT_SUCCESS(ApplyOrderBy(ctx, stmt, &rel, nullptr, ctes));
      check_sorted(rel, col, asc);
    }
  }
  // 3-key sort with kTime in slot 2 exercises the wide_only guard.
  {
    Relation rel = make_rel(300);
    SelectStatement stmt;
    stmt.SetOrderBy(
        {SelectStatement::OrderByTerm{.expression = ColumnValueExp("id"),
                                      .ascending = true,
                                      .nulls_first = std::nullopt},
         SelectStatement::OrderByTerm{.expression = ColumnValueExp("ts"),
                                      .ascending = false,
                                      .nulls_first = std::nullopt},
         SelectStatement::OrderByTerm{.expression = ColumnValueExp("tm"),
                                      .ascending = true,
                                      .nulls_first = std::nullopt}});
    ASSERT_SUCCESS(ApplyOrderBy(ctx, stmt, &rel, nullptr, ctes));
    check_sorted(rel, 4, true);
  }

  // Window RANGE BETWEEN with native kInterval constant offsets on DATE.
  {
    const Schema dsc(
        "d", {Column("d", ValueType::kDate), Column("v", ValueType::kInt64)});
    std::vector<Row> drows{
        Row({Value::DateFromDays(10), Value(int64_t{1})}),
        Row({Value::DateFromDays(12), Value(int64_t{10})}),
        Row({Value::DateFromDays(20), Value(int64_t{100})}),
    };
    WindowFunctionCallExpression win;
    win.function = "SUM";
    win.args = {ColumnValueExp("v")};
    win.order_by = {
        WindowOrderTerm{.expression = ColumnValueExp("d"), .ascending = true}};
    win.has_frame = true;
    win.frame_unit = WindowFrameUnit::kRange;
    win.frame_start = {WindowFrameBoundType::kOffsetPreceding,
                       ConstantValueExp(Value::Interval({0, 2, 0}))};
    win.frame_end = {WindowFrameBoundType::kOffsetFollowing,
                     ConstantValueExp(Value::Interval({0, 0, 0}))};
    std::vector<Value> out;
    ASSERT_SUCCESS(ComputeOneWindow(ctx, win, drows, dsc, nullptr, ctes, &out));
    ASSERT_EQ(out.size(), 3U);
    EXPECT_EQ(out[0], Value(int64_t{1}));
    EXPECT_EQ(out[1], Value(int64_t{11}));
    EXPECT_EQ(out[2], Value(int64_t{100}));

    win.frame_start.offset = ConstantValueExp(Value::Interval({0, -1, 0}));
    EXPECT_NE(ComputeOneWindow(ctx, win, drows, dsc, nullptr, ctes, &out),
              Status::kSuccess);
  }

  // Window PARTITION BY / ORDER BY kTime + sliding MIN/MAX preserves kTime.
  {
    const Schema wsc(
        "w", {Column("p", ValueType::kTime), Column("tm", ValueType::kTime),
              Column("ts", ValueType::kTimestamp),
              Column("iv", ValueType::kInterval)});
    const Value p0 = Value::TimeFromNanos(100);
    const Value t0 = Value::TimeFromNanos(kTimeMinNanos);
    const Value t1 = Value::TimeFromNanos(500);
    const Value t2 = Value::TimeFromNanos(kTimeMaxNanos);
    const Value ts0 = Value::Timestamp({-1, 0, 0});
    const Value ts1 = Value::Timestamp({-1, 999'999'999, 0});
    const Value ts2 = Value::Timestamp({0, 0, 0});
    const Value iv0 = Value::Interval({-1, 0, 0});
    const Value iv1 = Value::Interval({0, 1, 0});
    const Value iv2 = Value::Interval({0, 1, 5});
    std::vector<Row> wrows{
        Row({p0, t2, ts1, iv2}),
        Row({p0, t0, ts2, iv0}),
        Row({p0, t1, ts0, iv1}),
        Row({p0, Value(), Value(), Value()}),
    };

    WindowFunctionCallExpression slide;
    slide.function = "MAX";
    slide.args = {ColumnValueExp("tm")};
    slide.partition_by = {ColumnValueExp("p")};
    slide.order_by = {
        WindowOrderTerm{.expression = ColumnValueExp("tm"), .ascending = true}};
    slide.has_frame = true;
    slide.frame_unit = WindowFrameUnit::kRows;
    slide.frame_start = {WindowFrameBoundType::kOffsetPreceding,
                         ConstantValueExp(Value(int64_t{1}))};
    slide.frame_end = {WindowFrameBoundType::kCurrentRow, nullptr};
    std::vector<Value> slide_out;
    ASSERT_SUCCESS(
        ComputeOneWindow(ctx, slide, wrows, wsc, nullptr, ctes, &slide_out));
    // Sorted order: NULL (row 3), t0 (row 1), t1 (row 2), t2 (row 0).
    EXPECT_TRUE(slide_out[3].IsNull());
    EXPECT_EQ(slide_out[1], t0);
    EXPECT_EQ(slide_out[1].type, ValueType::kTime);
    EXPECT_EQ(slide_out[2], t1);
    EXPECT_EQ(slide_out[0], t2);

    // Prefix MIN over kTimestamp and kInterval ordered by kTimestamp.
    WindowFunctionCallExpression pfx;
    pfx.function = "MIN";
    pfx.args = {ColumnValueExp("iv")};
    pfx.order_by = {
        WindowOrderTerm{.expression = ColumnValueExp("ts"), .ascending = true}};
    std::vector<Value> pfx_out;
    ASSERT_SUCCESS(
        ComputeOneWindow(ctx, pfx, wrows, wsc, nullptr, ctes, &pfx_out));
    // Sorted by ts: NULL (row 3), ts0 (row 2, iv1), ts1 (row 0, iv2), ts2 (row
    // 1, iv0).
    EXPECT_TRUE(pfx_out[3].IsNull());
    EXPECT_EQ(pfx_out[2], iv1);
    EXPECT_EQ(pfx_out[0], iv1);
    EXPECT_EQ(pfx_out[1], iv0);
  }
}

TEST(DetailDirectCoverageTest, PartialSumAvgExactness) {
  using relational_detail::AggregateAccumulator;
  auto make_agg = [](AggregationType at, Expression child, PartialAggMode mode,
                     const std::string& elem = "") {
    auto a = std::make_shared<AggregateExpression>(at, std::move(child), false);
    a->SetPartialMode(mode);
    a->SetArrayElementSqlType(elem);
    return a;
  };
  auto run_partial = [&](const AggregateExpression& pre_expr,
                         std::span<const Value> vals) {
    AggregateAccumulator acc(&pre_expr);
    for (const Value& v : vals) {
      EXPECT_EQ(acc.Add(v), Status::kSuccess);
    }
    return acc.TryFinish();
  };

  // INT64 SUM: unmatched [INT64_MAX, 1] emits kBytes without overflowing;
  // cancelling with [-1] yields exact INT64_MAX in kFinal.
  const auto pre_si = make_agg(AggregationType::kSum, ColumnValueExp("v"),
                               PartialAggMode::kPartial, "INT64");
  const auto fin_si = make_agg(AggregationType::kSum, ColumnValueExp("p"),
                               PartialAggMode::kFinal, "INT64");
  const std::vector<Value> ovf_rows{Value(INT64_MAX), Value(int64_t{1})};
  const std::vector<Value> cancel_rows{Value(int64_t{-1})};
  ASSIGN_OR_ASSERT_FAIL(Value, p_ovf, run_partial(*pre_si, ovf_rows));
  ASSERT_EQ(p_ovf.type, ValueType::kBytes);
  ASSIGN_OR_ASSERT_FAIL(Value, p_cancel, run_partial(*pre_si, cancel_rows));
  AggregateAccumulator f_si(fin_si.get());
  ASSERT_SUCCESS(f_si.Add(Value()));  // LEFT OUTER NULL skipped
  ASSERT_SUCCESS(f_si.Add(p_ovf));
  ASSERT_SUCCESS(f_si.Add(p_cancel));
  ASSIGN_OR_ASSERT_FAIL(Value, si_res, f_si.TryFinish());
  EXPECT_EQ(si_res, Value(INT64_MAX));

  // Empty/unmatched LEFT OUTER group yields NULL.
  AggregateAccumulator empty_fin(fin_si.get());
  ASSERT_SUCCESS(empty_fin.Add(Value()));
  ASSIGN_OR_ASSERT_FAIL(Value, empty_res, empty_fin.TryFinish());
  EXPECT_TRUE(empty_res.IsNull());

  // UINT64 SUM: pre_agg defers overflow; surviving overflow fails in kFinal;
  // valid UINT64 SUM preserves IsUnsigned().
  const auto pre_su = make_agg(AggregationType::kSum, ColumnValueExp("u"),
                               PartialAggMode::kPartial, "UINT64");
  const auto fin_su = make_agg(AggregationType::kSum, ColumnValueExp("p"),
                               PartialAggMode::kFinal, "UINT64");
  const Value umax = Value(static_cast<int64_t>(UINT64_MAX)).WithUnsigned();
  const std::vector<Value> u_ovf_rows{umax, Value(int64_t{1}).WithUnsigned()};
  ASSIGN_OR_ASSERT_FAIL(Value, pu_ovf, run_partial(*pre_su, u_ovf_rows));
  AggregateAccumulator f_su_bad(fin_su.get());
  EXPECT_NE(f_su_bad.Add(pu_ovf), Status::kSuccess);
  const std::vector<Value> u_ok_rows{umax};
  ASSIGN_OR_ASSERT_FAIL(Value, pu_ok, run_partial(*pre_su, u_ok_rows));
  AggregateAccumulator f_su_ok(fin_su.get());
  ASSERT_SUCCESS(f_su_ok.Add(pu_ok));
  ASSIGN_OR_ASSERT_FAIL(Value, su_res, f_su_ok.TryFinish());
  EXPECT_TRUE(su_res.IsUnsigned());
  EXPECT_EQ(su_res, umax);

  // DOUBLE SUM: exact cancellation across partials and DBL_MAX without Inf err.
  const auto pre_sd = make_agg(AggregationType::kSum, ColumnValueExp("d"),
                               PartialAggMode::kPartial, "FLOAT64");
  const auto fin_sd = make_agg(AggregationType::kSum, ColumnValueExp("p"),
                               PartialAggMode::kFinal, "FLOAT64");
  const double dmax = std::numeric_limits<double>::max();
  ASSIGN_OR_ASSERT_FAIL(
      Value, pd1,
      run_partial(*pre_sd, std::vector<Value>{Value(1e20), Value(1.0)}));
  ASSIGN_OR_ASSERT_FAIL(Value, pd2,
                        run_partial(*pre_sd, std::vector<Value>{Value(-1e20)}));
  AggregateAccumulator f_sd(fin_sd.get());
  ASSERT_SUCCESS(f_sd.Add(pd1));
  ASSERT_SUCCESS(f_sd.Add(pd2));
  ASSIGN_OR_ASSERT_FAIL(Value, sd_res, f_sd.TryFinish());
  EXPECT_EQ(sd_res.value.double_value, 1.0);

  ASSIGN_OR_ASSERT_FAIL(
      Value, pm1,
      run_partial(*pre_sd, std::vector<Value>{Value(dmax), Value(dmax)}));
  ASSIGN_OR_ASSERT_FAIL(Value, pm2,
                        run_partial(*pre_sd, std::vector<Value>{Value(-dmax)}));
  AggregateAccumulator f_sm(fin_sd.get());
  ASSERT_SUCCESS(f_sm.Add(pm1));
  ASSERT_SUCCESS(f_sm.Add(pm2));
  ASSIGN_OR_ASSERT_FAIL(Value, sm_res, f_sm.TryFinish());
  EXPECT_EQ(sm_res.value.double_value, dmax);

  // AVG(INT64) single-division exactness across partials.
  const auto pre_ai = make_agg(AggregationType::kAvg, ColumnValueExp("v"),
                               PartialAggMode::kPartial, "INT64");
  const auto fin_ai = make_agg(AggregationType::kAvg, ColumnValueExp("p"),
                               PartialAggMode::kFinal, "INT64");
  ASSIGN_OR_ASSERT_FAIL(
      Value, pa1,
      run_partial(*pre_ai,
                  std::vector<Value>{Value(int64_t{9007199254740993LL}),
                                     Value(int64_t{1})}));
  ASSIGN_OR_ASSERT_FAIL(
      Value, pa2,
      run_partial(*pre_ai,
                  std::vector<Value>{Value(int64_t{-9007199254740992LL})}));
  AggregateAccumulator f_ai(fin_ai.get());
  ASSERT_SUCCESS(f_ai.Add(pa1));
  ASSERT_SUCCESS(f_ai.Add(pa2));
  ASSIGN_OR_ASSERT_FAIL(Value, ai_res, f_ai.TryFinish());
  EXPECT_DOUBLE_EQ(ai_res.value.double_value, 2.0 / 3.0);

  // Reject non-BYTES and trailing bytes in kFinal.
  AggregateAccumulator bad_type(fin_si.get());
  EXPECT_NE(bad_type.Add(Value(int64_t{1})), Status::kSuccess);
  std::string with_tail(p_cancel.value.varchar_value);
  with_tail.push_back('x');
  EXPECT_NE(bad_type.Add(Value::Bytes(with_tail)), Status::kSuccess);
}

TEST(DetailDirectCoverageTest, PartialNumericSumAvgDeferredOverflowAndCorrupt) {
  using relational_detail::AggregateAccumulator;
  auto make_agg = [](AggregationType at, PartialAggMode mode) {
    auto a =
        std::make_shared<AggregateExpression>(at, ColumnValueExp("n"), false);
    a->SetPartialMode(mode);
    a->SetArrayElementSqlType("NUMERIC");
    return a;
  };
  const auto pre_sum =
      make_agg(AggregationType::kSum, PartialAggMode::kPartial);
  const auto fin_sum = make_agg(AggregationType::kSum, PartialAggMode::kFinal);
  const auto pre_avg =
      make_agg(AggregationType::kAvg, PartialAggMode::kPartial);
  const auto fin_avg = make_agg(AggregationType::kAvg, PartialAggMode::kFinal);
  const auto plain_sum = make_agg(AggregationType::kSum, PartialAggMode::kNone);
  ASSIGN_OR_ASSERT_FAIL(
      Numeric128, huge,
      Numeric128::Parse("90000000000000000000000000000000000000", 38, 0));
  ASSIGN_OR_ASSERT_FAIL(Numeric128, neg_huge, huge.Negate());
  ASSIGN_OR_ASSERT_FAIL(Numeric128, frac, Numeric128::Parse("1.25", 38, 2));
  ASSIGN_OR_ASSERT_FAIL(Numeric128, tiny,
                        Numeric128::Parse("0.000000001", 38, 9));

  // kPartial defers overflow above 10^38 (so a dropped join group never throws)
  // and cancels accurately across partitions in either merge order, including
  // mixed scales.
  AggregateAccumulator p_pos(pre_sum.get());
  ASSERT_SUCCESS(p_pos.Add(Value::Numeric(huge)));
  ASSERT_SUCCESS(p_pos.Add(Value::Numeric(huge)));
  ASSERT_SUCCESS(p_pos.Add(Value::Numeric(frac)));
  ASSIGN_OR_ASSERT_FAIL(Value, b_pos, p_pos.TryFinish());
  ASSERT_EQ(b_pos.type, ValueType::kBytes);

  AggregateAccumulator p_neg(pre_sum.get());
  ASSERT_SUCCESS(p_neg.Add(Value::Numeric(neg_huge)));
  ASSERT_SUCCESS(p_neg.Add(Value::Numeric(neg_huge)));
  ASSERT_SUCCESS(p_neg.Add(Value::Numeric(tiny)));
  ASSIGN_OR_ASSERT_FAIL(Value, b_neg, p_neg.TryFinish());

  AggregateAccumulator f_cancel(fin_sum.get());
  ASSERT_SUCCESS(f_cancel.Add(b_pos));
  ASSERT_SUCCESS(f_cancel.Add(b_neg));
  ASSIGN_OR_ASSERT_FAIL(Value, cancel_v, f_cancel.TryFinish());
  ASSIGN_OR_ASSERT_FAIL(Numeric128, want_cancel,
                        Numeric128::Parse("1.250000001", 38, 9));
  EXPECT_EQ(cancel_v.AsNumeric(), want_cancel);

  // Uncancelled overflow surfaces once at kFinal::TryFinish().
  AggregateAccumulator f_ovf(fin_sum.get());
  ASSERT_SUCCESS(f_ovf.Add(b_pos));
  EXPECT_FALSE(f_ovf.TryFinish().HasValue());

  // Single-stage kNone keeps immediate overflow checking.
  AggregateAccumulator s_plain(plain_sum.get());
  ASSERT_SUCCESS(s_plain.Add(Value::Numeric(huge)));
  EXPECT_FALSE(s_plain.Add(Value::Numeric(huge)).ok());

  // Exact single-division AVG(NUMERIC) across kPartial -> kFinal, plus
  // all-NULL -> NULL and intermediate cancellation.
  AggregateAccumulator pa1(pre_avg.get()), pa2(pre_avg.get());
  ASSERT_SUCCESS(pa1.Add(Value::Numeric(Numeric128::FromInt64(1, 0))));
  ASSERT_SUCCESS(pa1.Add(Value::Numeric(Numeric128::FromInt64(1, 0))));
  ASSERT_SUCCESS(pa2.Add(Value::Numeric(Numeric128::FromInt64(0, 0))));
  ASSIGN_OR_ASSERT_FAIL(Value, ba1, pa1.TryFinish());
  ASSIGN_OR_ASSERT_FAIL(Value, ba2, pa2.TryFinish());
  AggregateAccumulator fa(fin_avg.get());
  ASSERT_SUCCESS(fa.Add(ba1));
  ASSERT_SUCCESS(fa.Add(ba2));
  ASSIGN_OR_ASSERT_FAIL(Value, avg_v, fa.TryFinish());
  ASSIGN_OR_ASSERT_FAIL(Numeric128, want_avg,
                        Numeric128::Divide(Numeric128::FromInt64(2, 0),
                                           Numeric128::FromInt64(3, 0)));
  EXPECT_EQ(avg_v.AsNumeric(), want_avg);

  AggregateAccumulator pa_empty(pre_avg.get());
  ASSERT_SUCCESS(pa_empty.Add(Value()));
  ASSIGN_OR_ASSERT_FAIL(Value, ba_empty, pa_empty.TryFinish());
  EXPECT_TRUE(ba_empty.IsNull());

  // Corrupt serialized blobs: wide flag without numeric flag, invalid scale,
  // invalid neg byte, and out-of-range narrow scale/magnitude.
  const size_t flags_off = sizeof(int64_t) + sizeof(platform::Int128);
  std::string bad_wide_flag(b_pos.value.varchar_value);
  ASSERT_GT(bad_wide_flag.size(), flags_off);
  bad_wide_flag[flags_off] = static_cast<char>(32U);  // missing bit 8
  AggregateAccumulator fc1(fin_sum.get());
  EXPECT_EQ(fc1.Add(Value::Bytes(bad_wide_flag)), Status::kCorrupt);

  std::string bad_wide_neg(b_pos.value.varchar_value);
  bad_wide_neg.back() = static_cast<char>(2U);
  AggregateAccumulator fc2(fin_sum.get());
  EXPECT_EQ(fc2.Add(Value::Bytes(bad_wide_neg)), Status::kCorrupt);

  std::string bad_wide_scale(b_pos.value.varchar_value);
  bad_wide_scale[bad_wide_scale.size() - 2] =
      static_cast<char>(Numeric128::kMaxScale + 1);
  AggregateAccumulator fc3(fin_sum.get());
  EXPECT_EQ(fc3.Add(Value::Bytes(bad_wide_scale)), Status::kCorrupt);

  AggregateAccumulator p_small(pre_sum.get());
  ASSERT_SUCCESS(p_small.Add(Value::Numeric(frac)));
  ASSIGN_OR_ASSERT_FAIL(Value, b_small, p_small.TryFinish());
  std::string bad_narrow_scale(b_small.value.varchar_value);
  bad_narrow_scale.back() = static_cast<char>(Numeric128::kMaxScale + 1);
  AggregateAccumulator fc4(fin_sum.get());
  EXPECT_EQ(fc4.Add(Value::Bytes(bad_narrow_scale)), Status::kCorrupt);

  std::string bad_narrow_mag(b_small.value.varchar_value);
  const int64_t over_hi = INT64_MAX;
  std::memcpy(bad_narrow_mag.data() + flags_off + 1, &over_hi, sizeof(over_hi));
  AggregateAccumulator fc5(fin_sum.get());
  EXPECT_EQ(fc5.Add(Value::Bytes(bad_narrow_mag)), Status::kCorrupt);
}

TEST(DetailDirectCoverageTest, PartialAggModeCombineChainsExactness) {
  using relational_detail::AggregateAccumulator;
  auto make_agg = [](AggregationType at, PartialAggMode mode,
                     const std::string& elem) {
    auto a =
        std::make_shared<AggregateExpression>(at, ColumnValueExp("x"), false);
    a->SetPartialMode(mode);
    a->SetArrayElementSqlType(elem);
    return a;
  };
  auto fold = [](const AggregateExpression& expr,
                 std::initializer_list<Value> vals) -> StatusOr<Value> {
    AggregateAccumulator acc(&expr);
    for (const Value& v : vals) RETURN_IF_FAIL(acc.Add(v));
    return acc.TryFinish();
  };

  // INT64 SUM: kPartial -> kCombine -> kCombine -> kFinal (plus non-BYTES err).
  const auto si_p =
      make_agg(AggregationType::kSum, PartialAggMode::kPartial, "INT64");
  const auto si_c =
      make_agg(AggregationType::kSum, PartialAggMode::kCombine, "INT64");
  const auto si_f =
      make_agg(AggregationType::kSum, PartialAggMode::kFinal, "INT64");
  ASSIGN_OR_ASSERT_FAIL(Value, i1, fold(*si_p, {Value(INT64_MAX)}));
  ASSIGN_OR_ASSERT_FAIL(Value, i2, fold(*si_p, {Value(int64_t{5})}));
  ASSIGN_OR_ASSERT_FAIL(Value, i3, fold(*si_p, {Value(int64_t{-10})}));
  ASSIGN_OR_ASSERT_FAIL(Value, ic1, fold(*si_c, {i1, i2}));
  ASSERT_EQ(ic1.type, ValueType::kBytes);
  ASSIGN_OR_ASSERT_FAIL(Value, ic2, fold(*si_c, {ic1, Value(), i3}));
  ASSIGN_OR_ASSERT_FAIL(Value, i_out, fold(*si_f, {ic2}));
  EXPECT_EQ(i_out, Value(INT64_MAX - 5));
  EXPECT_FALSE(fold(*si_c, {Value(int64_t{1})}).HasValue());
  ASSIGN_OR_ASSERT_FAIL(Value, ic_null, fold(*si_c, {Value(), Value()}));
  EXPECT_TRUE(ic_null.IsNull());

  // UINT64 SUM: kCombine defers UINT64_MAX overflow until kFinal.
  const auto su_p =
      make_agg(AggregationType::kSum, PartialAggMode::kPartial, "UINT64");
  const auto su_c =
      make_agg(AggregationType::kSum, PartialAggMode::kCombine, "UINT64");
  const auto su_f =
      make_agg(AggregationType::kSum, PartialAggMode::kFinal, "UINT64");
  const Value umax = Value(static_cast<int64_t>(UINT64_MAX)).WithUnsigned();
  ASSIGN_OR_ASSERT_FAIL(Value, u1, fold(*su_p, {umax}));
  ASSIGN_OR_ASSERT_FAIL(Value, u2, fold(*su_p, {umax}));
  ASSIGN_OR_ASSERT_FAIL(Value, uc, fold(*su_c, {u1, u2}));
  ASSERT_EQ(uc.type, ValueType::kBytes);
  EXPECT_FALSE(fold(*su_f, {uc}).HasValue());

  // FLOAT64 AVG: exact cancellation across kPartial -> kCombine -> kFinal.
  const auto ad_p =
      make_agg(AggregationType::kAvg, PartialAggMode::kPartial, "FLOAT64");
  const auto ad_c =
      make_agg(AggregationType::kAvg, PartialAggMode::kCombine, "FLOAT64");
  const auto ad_f =
      make_agg(AggregationType::kAvg, PartialAggMode::kFinal, "FLOAT64");
  ASSIGN_OR_ASSERT_FAIL(Value, d1, fold(*ad_p, {Value(1e20), Value(3.0)}));
  ASSIGN_OR_ASSERT_FAIL(Value, d2, fold(*ad_p, {Value(-1e20)}));
  ASSIGN_OR_ASSERT_FAIL(Value, dc, fold(*ad_c, {d1, d2}));
  ASSIGN_OR_ASSERT_FAIL(Value, d_out, fold(*ad_f, {dc}));
  EXPECT_DOUBLE_EQ(d_out.AsDouble(), 1.0);

  // NUMERIC SUM: wide > 10^38 state survives kCombine and cancels in kFinal.
  const auto sn_p =
      make_agg(AggregationType::kSum, PartialAggMode::kPartial, "NUMERIC");
  const auto sn_c =
      make_agg(AggregationType::kSum, PartialAggMode::kCombine, "NUMERIC");
  const auto sn_f =
      make_agg(AggregationType::kSum, PartialAggMode::kFinal, "NUMERIC");
  ASSIGN_OR_ASSERT_FAIL(
      Numeric128, huge,
      Numeric128::Parse("90000000000000000000000000000000000000", 38, 0));
  ASSIGN_OR_ASSERT_FAIL(Numeric128, neg_huge, huge.Negate());
  ASSIGN_OR_ASSERT_FAIL(Value, n1, fold(*sn_p, {Value::Numeric(huge)}));
  ASSIGN_OR_ASSERT_FAIL(Value, n2, fold(*sn_p, {Value::Numeric(huge)}));
  ASSIGN_OR_ASSERT_FAIL(Value, n3, fold(*sn_p, {Value::Numeric(neg_huge)}));
  ASSIGN_OR_ASSERT_FAIL(Value, nc, fold(*sn_c, {n1, n2}));
  ASSERT_EQ(nc.type, ValueType::kBytes);
  ASSIGN_OR_ASSERT_FAIL(Value, n_out, fold(*sn_f, {nc, n3}));
  EXPECT_EQ(n_out.AsNumeric(), huge);
  EXPECT_FALSE(fold(*sn_f, {nc}).HasValue());
}

TEST(DetailDirectCoverageTest,
     SumAndElementwisePreserveNegativeZeroWithoutIntegerInput) {
  using relational_detail::AggregateAccumulator;
  auto sum_expr = std::make_shared<AggregateExpression>(AggregationType::kSum,
                                                        ColumnValueExp("x"));
  auto ew_sum_expr = std::make_shared<AggregateExpression>(
      AggregationType::kElementwiseSum, ColumnValueExp("a"));
  auto ew_avg_expr = std::make_shared<AggregateExpression>(
      AggregationType::kElementwiseAvg, ColumnValueExp("a"));

  AggregateAccumulator neg_only(sum_expr.get());
  ASSERT_SUCCESS(neg_only.Add(Value(-0.0)));
  ASSERT_SUCCESS(neg_only.Add(Value(-0.0)));
  ASSIGN_OR_ASSERT_FAIL(Value, neg_res, neg_only.TryFinish());

  AggregateAccumulator neg_then_int0(sum_expr.get());
  ASSERT_SUCCESS(neg_then_int0.Add(Value(-0.0)));
  ASSERT_SUCCESS(neg_then_int0.Add(Value(int64_t{0})));
  ASSIGN_OR_ASSERT_FAIL(Value, nti_res, neg_then_int0.TryFinish());

  AggregateAccumulator int0_then_neg(sum_expr.get());
  ASSERT_SUCCESS(int0_then_neg.Add(Value(int64_t{0})));
  ASSERT_SUCCESS(int0_then_neg.Add(Value(-0.0)));
  ASSIGN_OR_ASSERT_FAIL(Value, itn_res, int0_then_neg.TryFinish());

  AggregateAccumulator cancel_then_neg(sum_expr.get());
  ASSERT_SUCCESS(cancel_then_neg.Add(Value(int64_t{5})));
  ASSERT_SUCCESS(cancel_then_neg.Add(Value(int64_t{-5})));
  ASSERT_SUCCESS(cancel_then_neg.Add(Value(-0.0)));
  ASSIGN_OR_ASSERT_FAIL(Value, ctn_res, cancel_then_neg.TryFinish());

  AggregateAccumulator merge_neg_a(sum_expr.get());
  AggregateAccumulator merge_neg_b(sum_expr.get());
  AggregateAccumulator merge_int0(sum_expr.get());
  ASSERT_SUCCESS(merge_neg_a.Add(Value(-0.0)));
  ASSERT_SUCCESS(merge_neg_b.Add(Value(-0.0)));
  ASSERT_SUCCESS(merge_int0.Add(Value(int64_t{0})));
  ASSERT_SUCCESS(merge_neg_a.Merge(merge_neg_b));
  ASSIGN_OR_ASSERT_FAIL(Value, mnn_res, merge_neg_a.TryFinish());
  ASSERT_SUCCESS(merge_neg_a.Merge(merge_int0));
  ASSIGN_OR_ASSERT_FAIL(Value, mni_res, merge_neg_a.TryFinish());

  AggregateAccumulator ew_sum(ew_sum_expr.get());
  AggregateAccumulator ew_avg(ew_avg_expr.get());
  const Value neg_arr = Value::Array({Value(-0.0)}, "FLOAT64");
  ASSERT_SUCCESS(ew_sum.Add(neg_arr));
  ASSERT_SUCCESS(ew_avg.Add(neg_arr));
  ASSIGN_OR_ASSERT_FAIL(Value, ews_res, ew_sum.TryFinish());
  ASSIGN_OR_ASSERT_FAIL(Value, ewa_res, ew_avg.TryFinish());

  EXPECT_EQ(neg_res.AsDouble(), 0.0);
  EXPECT_TRUE(std::signbit(neg_res.AsDouble()));
  EXPECT_FALSE(std::signbit(nti_res.AsDouble()));
  EXPECT_FALSE(std::signbit(itn_res.AsDouble()));
  EXPECT_FALSE(std::signbit(ctn_res.AsDouble()));
  EXPECT_TRUE(std::signbit(mnn_res.AsDouble()));
  EXPECT_FALSE(std::signbit(mni_res.AsDouble()));
  ASSERT_EQ(ews_res.ArrayElements().size(), 1U);
  ASSERT_EQ(ewa_res.ArrayElements().size(), 1U);
  EXPECT_TRUE(std::signbit(ews_res.ArrayElements()[0].AsDouble()));
  EXPECT_TRUE(std::signbit(ewa_res.ArrayElements()[0].AsDouble()));

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("negzero_win_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  TransactionContext ctx = db->BeginContext();
  SqlEngine engine(*db);
  ExecOk(engine, ctx, "CREATE TABLE nz (id INT64, d FLOAT64);");
  ExecOk(engine, ctx, "INSERT INTO nz VALUES (1, -0.0), (2, -0.0);");
  ASSIGN_OR_ASSERT_FAIL(
      Executor, win_exec,
      engine.Prepare(ctx,
                     "SELECT SUM(d) OVER (), SUM(d) OVER (ORDER BY id) FROM nz "
                     "ORDER BY id;"));
  DataChunk batch;
  size_t seen = 0;
  while (win_exec->NextBatch(&batch) > 0) {
    for (size_t r = 0; r < batch.Size(); ++r) {
      const Row row = batch.RowAt(r);
      EXPECT_TRUE(std::signbit(row[0].AsDouble()));
      EXPECT_TRUE(std::signbit(row[1].AsDouble()));
      ++seen;
    }
  }
  ASSERT_SUCCESS(win_exec->GetStatus());
  EXPECT_EQ(seen, 2U);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST(DetailDirectCoverageTest,
     K10InMemoryDistinctBitsetPromotesMergesSerializesAndFallsBack) {
  using relational_detail::AggregateAccumulator;
  AggregateExpression count_distinct(AggregationType::kCount,
                                     ColumnValueExp("x"), /*distinct=*/true);
  AggregateAccumulator a(&count_distinct);

  // Insert 300 narrow INT64 values (with duplicates) -> promotes at 256 to an
  // 8 KiB bitset instead of ~40B/entry hash nodes.
  for (int64_t v = 1000; v < 1300; ++v) {
    ASSERT_SUCCESS(a.Add(Value(v)));
    ASSERT_SUCCESS(a.Add(Value(v)));
  }
  EXPECT_EQ(a.DistinctIntCount(), 300U);
  EXPECT_EQ(a.DistinctRetainedBytes(), 8192U);

  // Merge bitset -> fresh accumulator, and serialize/deserialize round-trip.
  AggregateAccumulator b(&count_distinct);
  for (int64_t v = 1200; v < 1500; ++v) {
    ASSERT_SUCCESS(b.Add(Value(v)));
  }
  EXPECT_EQ(b.DistinctRetainedBytes(), 8192U);
  ASSERT_SUCCESS(a.Merge(b));
  EXPECT_EQ(a.DistinctIntCount(), 500U);
  EXPECT_EQ(a.DistinctRetainedBytes(), 8192U);

  std::string encoded;
  ASSERT_SUCCESS(a.SerializePartialState(&encoded));
  std::string_view wire(encoded);
  AggregateAccumulator c(&count_distinct);
  ASSERT_SUCCESS(c.MergeSerializedPartialState(&wire));
  EXPECT_TRUE(wire.empty());
  EXPECT_EQ(c.DistinctIntCount(), 500U);
  EXPECT_EQ(c.TryFinish().Value().AsInt64(), 500);

  // Range miss drains set bits cleanly into the hash set without losing any.
  ASSERT_SUCCESS(a.Add(Value(int64_t{1000000})));
  ASSERT_SUCCESS(a.Add(Value(int64_t{1000000})));
  ASSERT_SUCCESS(a.Add(Value(int64_t{1100})));
  EXPECT_EQ(a.DistinctIntCount(), 501U);
  EXPECT_GT(a.DistinctRetainedBytes(), 8192U);
  EXPECT_EQ(a.TryFinish().Value().AsInt64(), 501);

  // Signed boundary range near INT64_MIN promotes without signed overflow.
  AggregateAccumulator d(&count_distinct);
  const int64_t lo = std::numeric_limits<int64_t>::min();
  for (int64_t i = 0; i < 260; ++i) {
    ASSERT_SUCCESS(d.Add(Value(lo + i)));
  }
  EXPECT_EQ(d.DistinctIntCount(), 260U);
  EXPECT_EQ(d.DistinctRetainedBytes(), 8192U);
  EXPECT_EQ(d.TryFinish().Value().AsInt64(), 260);

  // Full span (65535) with min_v > 65536 (regression for #1088 OOB write),
  // plus span 60000 in [100000, 160000] and extremes near INT64_MIN/MAX.
  for (const int64_t base_min :
       {int64_t{100000}, std::numeric_limits<int64_t>::min(),
        std::numeric_limits<int64_t>::max() - 65535}) {
    AggregateAccumulator e(&count_distinct);
    for (int64_t i = 0; i < 255; ++i) {
      ASSERT_SUCCESS(e.Add(Value(base_min + i)));
    }
    ASSERT_SUCCESS(e.Add(Value(base_min + 65535)));
    EXPECT_EQ(e.DistinctIntCount(), 256U);
    EXPECT_EQ(e.DistinctRetainedBytes(), 8192U);
    ASSERT_SUCCESS(e.Add(Value(base_min)));
    ASSERT_SUCCESS(e.Add(Value(base_min + 65535)));
    ASSERT_SUCCESS(e.Add(Value(base_min + 32768)));
    EXPECT_EQ(e.DistinctIntCount(), 257U);
    EXPECT_EQ(e.DistinctRetainedBytes(), 8192U);
    EXPECT_EQ(e.TryFinish().Value().AsInt64(), 257);
  }
  {
    AggregateAccumulator f(&count_distinct);
    for (int64_t i = 0; i < 255; ++i) {
      ASSERT_SUCCESS(f.Add(Value(int64_t{100000} + i)));
    }
    ASSERT_SUCCESS(f.Add(Value(int64_t{160000})));
    EXPECT_EQ(f.DistinctIntCount(), 256U);
    EXPECT_EQ(f.DistinctRetainedBytes(), 8192U);
    ASSERT_SUCCESS(f.Add(Value(int64_t{100000})));
    ASSERT_SUCCESS(f.Add(Value(int64_t{160000})));
    EXPECT_EQ(f.TryFinish().Value().AsInt64(), 256);
  }
}

TEST(DetailDirectCoverageTest,
     WindowR2SuffixMinMaxAndExactWideDoubleSumPreserveSemantics) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("xc03a_win_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  TransactionContext ctx = db->BeginContext();
  SqlEngine engine(*db);
  ExecOk(engine, ctx, "CREATE TABLE ws (id INT64, x INT64, d FLOAT64);");
  ExecOk(engine, ctx,
         "INSERT INTO ws VALUES "
         "(1, 5, 1e200), (2, NULL, 1.0), (3, -2, -1e200), "
         "(4, 7, 2.5), (5, NULL, NULL), (6, 3, -0.5);");

  const std::string q_suffix =
      "SELECT id, "
      "MIN(x) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED "
      "FOLLOWING), "
      "MAX(x) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED "
      "FOLLOWING), "
      "MIN(d) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED "
      "FOLLOWING), "
      "MAX(d) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED "
      "FOLLOWING), "
      "SUM(d) OVER () "
      "FROM ws ORDER BY id;";
  const std::vector<Row> expected = {
      Row({Value(1), Value(-2), Value(7), Value(-1e200), Value(1e200),
           Value(3.0)}),
      Row({Value(2), Value(-2), Value(7), Value(-1e200), Value(2.5),
           Value(3.0)}),
      Row({Value(3), Value(-2), Value(7), Value(-1e200), Value(2.5),
           Value(3.0)}),
      Row({Value(4), Value(3), Value(7), Value(-0.5), Value(2.5), Value(3.0)}),
      Row({Value(5), Value(3), Value(3), Value(-0.5), Value(-0.5), Value(3.0)}),
      Row({Value(6), Value(3), Value(3), Value(-0.5), Value(-0.5), Value(3.0)}),
  };

  for (const bool always_spill : {false, true}) {
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(always_spill);
    const ScopeExit reset_spill(
        [] { ProcessMemoryBudget::Global().SetTestAlwaysSpill(false); });
    ASSIGN_OR_ASSERT_FAIL(Executor, exec, engine.Prepare(ctx, q_suffix));
    DataChunk batch;
    std::vector<Row> actual;
    while (exec->NextBatch(&batch) > 0) {
      for (size_t r = 0; r < batch.Size(); ++r) {
        actual.push_back(batch.RowAt(r));
      }
    }
    ASSERT_SUCCESS(exec->GetStatus());
    EXPECT_EQ(actual, expected) << "always_spill=" << always_spill;
  }

  // Also check NaN fallback path on suffix MIN/MAX.
  ExecOk(engine, ctx, "INSERT INTO ws VALUES (7, 9, CAST('NaN' AS FLOAT64));");
  ASSIGN_OR_ASSERT_FAIL(
      Executor, nan_exec,
      engine.Prepare(
          ctx,
          "SELECT id, "
          "MIN(d) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED "
          "FOLLOWING), "
          "MAX(d) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED "
          "FOLLOWING) "
          "FROM ws WHERE id >= 6 ORDER BY id;"));
  DataChunk nan_batch;
  std::vector<Row> nan_rows;
  while (nan_exec->NextBatch(&nan_batch) > 0) {
    for (size_t r = 0; r < nan_batch.Size(); ++r) {
      nan_rows.push_back(nan_batch.RowAt(r));
    }
  }
  ASSERT_SUCCESS(nan_exec->GetStatus());
  ASSERT_EQ(nan_rows.size(), 2U);
  EXPECT_EQ(nan_rows[0][0].AsInt64(), 6);
  EXPECT_TRUE(std::isnan(nan_rows[0][1].AsDouble()));
  EXPECT_TRUE(std::isnan(nan_rows[0][2].AsDouble()));
  EXPECT_EQ(nan_rows[1][0].AsInt64(), 7);
  EXPECT_TRUE(std::isnan(nan_rows[1][1].AsDouble()));
  EXPECT_TRUE(std::isnan(nan_rows[1][2].AsDouble()));

  // Verify leftmost tie-break on suffix MIN/MAX between +0.0 and -0.0.
  ExecOk(engine, ctx, "CREATE TABLE wsz (id INT64, d FLOAT64);");
  ExecOk(engine, ctx, "INSERT INTO wsz VALUES (1, 0.0), (2, -0.0);");
  ASSIGN_OR_ASSERT_FAIL(
      Executor, zero_exec,
      engine.Prepare(
          ctx,
          "SELECT id, "
          "MIN(d) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED "
          "FOLLOWING), "
          "MAX(d) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED "
          "FOLLOWING) "
          "FROM wsz ORDER BY id;"));
  DataChunk zero_batch;
  std::vector<Row> zero_rows;
  while (zero_exec->NextBatch(&zero_batch) > 0) {
    for (size_t r = 0; r < zero_batch.Size(); ++r) {
      zero_rows.push_back(zero_batch.RowAt(r));
    }
  }
  ASSERT_SUCCESS(zero_exec->GetStatus());
  ASSERT_EQ(zero_rows.size(), 2U);
  EXPECT_FALSE(std::signbit(zero_rows[0][1].AsDouble()));
  EXPECT_FALSE(std::signbit(zero_rows[0][2].AsDouble()));
  EXPECT_TRUE(std::signbit(zero_rows[1][1].AsDouble()));
  EXPECT_TRUE(std::signbit(zero_rows[1][2].AsDouble()));
  ASSERT_SUCCESS(ctx.Abort());
}

TEST(DetailDirectCoverageTest,
     R17WindowMinSortPrefixChainMatchesReferenceInMemoryAndSpill) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("r17_chain_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  TransactionContext ctx = db->BeginContext();
  SqlEngine engine(*db);
  ExecOk(engine, ctx, "CREATE TABLE w (id INT64, a INT64, b INT64, x INT64);");
  ExecOk(engine, ctx,
         "INSERT INTO w VALUES "
         "(1,1,10,5),(2,1,10,7),(3,1,20,3),(4,1,20,NULL),"
         "(5,2,10,11),(6,NULL,10,13),(7,NULL,20,17),(8,2,10,19);");
  const std::string q3 =
      "SELECT id, "
      "SUM(x) OVER () AS s_all, "
      "SUM(x) OVER (PARTITION BY a) AS s_a, "
      "SUM(x) OVER (PARTITION BY b, a ORDER BY id) AS s_ba "
      "FROM w ORDER BY id;";
  const std::vector<Row> expected3 = {
      Row({Value(1), Value(75), Value(15), Value(5)}),
      Row({Value(2), Value(75), Value(15), Value(12)}),
      Row({Value(3), Value(75), Value(15), Value(3)}),
      Row({Value(4), Value(75), Value(15), Value(3)}),
      Row({Value(5), Value(75), Value(30), Value(11)}),
      Row({Value(6), Value(75), Value(30), Value(13)}),
      Row({Value(7), Value(75), Value(30), Value(17)}),
      Row({Value(8), Value(75), Value(30), Value(30)}),
  };
  // Two-group case exercises final_restore_sorter (last_evaluated=true).
  const std::string q2 =
      "SELECT id, "
      "SUM(x) OVER (PARTITION BY a) AS s_a, "
      "SUM(x) OVER (PARTITION BY b, a ORDER BY id) AS s_ba "
      "FROM w ORDER BY id;";
  const std::vector<Row> expected2 = {
      Row({Value(1), Value(15), Value(5)}),
      Row({Value(2), Value(15), Value(12)}),
      Row({Value(3), Value(15), Value(3)}),
      Row({Value(4), Value(15), Value(3)}),
      Row({Value(5), Value(30), Value(11)}),
      Row({Value(6), Value(30), Value(13)}),
      Row({Value(7), Value(30), Value(17)}),
      Row({Value(8), Value(30), Value(30)}),
  };

  for (const bool always_spill : {false, true}) {
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(always_spill);
    const ScopeExit reset_spill(
        [] { ProcessMemoryBudget::Global().SetTestAlwaysSpill(false); });
    for (const auto& [q, expected] :
         {std::pair{&q3, &expected3}, std::pair{&q2, &expected2}}) {
      ASSIGN_OR_ASSERT_FAIL(Executor, exec, engine.Prepare(ctx, *q));
      DataChunk batch;
      std::vector<Row> actual;
      while (exec->NextBatch(&batch) > 0) {
        for (size_t r = 0; r < batch.Size(); ++r) {
          actual.push_back(batch.RowAt(r));
        }
      }
      ASSERT_SUCCESS(exec->GetStatus());
      EXPECT_EQ(actual, *expected) << "always_spill=" << always_spill;
    }
  }

  // Direct OocWindowSink cases with always_spill=false and OnSpillRequested
  // force ooc_mode_=true so DrainPrefixReusedPairIntoSorter executes both:
  // (i) in-memory outer_rows reuse (1 MiB budget), and
  // (ii) non-empty outer_rows mid-partition overflow to outer_fallback (16 KiB
  //      budget with 3.5 KiB padding per row in partition a=1).
  {
    const Schema in_schema(
        "wd", {Column("id", ValueType::kInt64), Column("a", ValueType::kInt64),
               Column("b", ValueType::kInt64), Column("x", ValueType::kInt64),
               Column("pad", ValueType::kVarChar)});
    const Schema out_schema =
        in_schema + Schema("wo", {Column("s_all", ValueType::kInt64),
                                  Column("s_a", ValueType::kInt64),
                                  Column("s_ba", ValueType::kInt64)});
    auto make_sum = [](std::vector<Expression> pb,
                       std::vector<WindowOrderTerm> ob) {
      auto call = std::make_shared<WindowFunctionCallExpression>();
      call->function = "SUM";
      call->args = {ColumnValueExp("x")};
      call->partition_by = std::move(pb);
      call->order_by = std::move(ob);
      return call;
    };
    const std::vector<NamedExpression> outputs{
        NamedExpression("s_all", make_sum({}, {})),
        NamedExpression("s_a", make_sum({ColumnValueExp("a")}, {})),
        NamedExpression(
            "s_ba",
            make_sum({ColumnValueExp("b"), ColumnValueExp("a")},
                     {WindowOrderTerm{.expression = ColumnValueExp("id"),
                                      .ascending = true}})),
    };
    const std::string wide_pad(3500, 'p');
    std::vector<Row> in_rows;
    std::vector<Row> expected_rows;
    for (int64_t i = 1; i <= 8; ++i) {
      in_rows.push_back(Row({Value(i), Value(int64_t{1}), Value(i * 10),
                             Value(i), Value(std::string(wide_pad))}));
      expected_rows.push_back(
          Row({Value(i), Value(int64_t{1}), Value(i * 10), Value(i),
               Value(std::string(wide_pad)), Value(int64_t{71}),
               Value(int64_t{36}), Value(i)}));
    }
    in_rows.push_back(Row({Value(int64_t{9}), Value(int64_t{2}),
                           Value(int64_t{10}), Value(int64_t{10}), Value("")}));
    in_rows.push_back(Row({Value(int64_t{10}), Value(int64_t{2}),
                           Value(int64_t{10}), Value(int64_t{20}), Value("")}));
    in_rows.push_back(Row({Value(int64_t{11}), Value(), Value(int64_t{10}),
                           Value(int64_t{5}), Value("")}));
    in_rows.push_back(Row(
        {Value(int64_t{12}), Value(), Value(int64_t{20}), Value(), Value("")}));
    expected_rows.push_back(
        Row({Value(int64_t{9}), Value(int64_t{2}), Value(int64_t{10}),
             Value(int64_t{10}), Value(""), Value(int64_t{71}),
             Value(int64_t{30}), Value(int64_t{10})}));
    expected_rows.push_back(
        Row({Value(int64_t{10}), Value(int64_t{2}), Value(int64_t{10}),
             Value(int64_t{20}), Value(""), Value(int64_t{71}),
             Value(int64_t{30}), Value(int64_t{30})}));
    expected_rows.push_back(Row(
        {Value(int64_t{11}), Value(), Value(int64_t{10}), Value(int64_t{5}),
         Value(""), Value(int64_t{71}), Value(int64_t{5}), Value(int64_t{5})}));
    expected_rows.push_back(
        Row({Value(int64_t{12}), Value(), Value(int64_t{20}), Value(),
             Value(""), Value(int64_t{71}), Value(int64_t{5}), Value()}));

    ProcessMemoryBudget::Global().SetTestAlwaysSpill(false);
    const ScopeExit reset_spill(
        [] { ProcessMemoryBudget::Global().SetTestAlwaysSpill(false); });
    for (const size_t plan_budget : {size_t{1ULL << 20}, size_t{16384}}) {
      OocWindowSink sink(in_schema, out_schema, outputs,
                         /*preserve_input_order=*/true,
                         /*spill_capable_plan=*/true, plan_budget);
      PipelineContext pctx(&ctx, QueryMemoryGrant(), 1);
      ASSERT_SUCCESS(sink.Init(&pctx, 1));
      DataChunk chunk(in_schema, in_rows.size());
      for (const Row& r : in_rows) {
        chunk.Append(r);
      }
      TileArena in_arena(nullptr, TileArenaBilling::kExternallyAccounted);
      TileView in_tile;
      ASSERT_SUCCESS(TileViewFromDataChunk(chunk, in_arena, &in_tile));
      ASSERT_SUCCESS(sink.ConsumeTile(&pctx, 0, in_tile));
      ASSERT_SUCCESS(sink.OnSpillRequested(&pctx));
      ASSERT_SUCCESS(sink.Combine(&pctx));
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                            sink.Finalize(&pctx));
      ASSERT_SUCCESS(src->Open(&pctx));
      std::vector<Row> actual_rows;
      TileArena out_arena(nullptr, TileArenaBilling::kExternallyAccounted);
      while (true) {
        TileView out_tile;
        ASSIGN_OR_ASSERT_FAIL(bool, got,
                              src->NextTile(&pctx, out_arena, &out_tile, 4));
        if (!got) {
          break;
        }
        DataChunk out_chunk;
        ASSERT_SUCCESS(MaterializeTileToDataChunk(out_tile, &out_chunk));
        for (size_t r = 0; r < out_chunk.Size(); ++r) {
          actual_rows.push_back(out_chunk.RowAt(r));
        }
      }
      EXPECT_EQ(actual_rows, expected_rows) << "plan_budget=" << plan_budget;
    }
  }
  ASSERT_SUCCESS(ctx.Abort());
}

}  // namespace
}  // namespace tinylamb
