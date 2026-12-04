/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <gtest/gtest.h>

#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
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

}  // namespace
}  // namespace tinylamb
