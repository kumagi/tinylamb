/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/query_parallelism.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/columnar_table.hpp"
#include "executor/detail/columnar_tlcs_fast_path.hpp"
#include "executor/detail/columnar_tlcs_internal.hpp"
#include "executor/detail/fused_group_dictionary.hpp"
#include "executor/detail/partitioned_aggregate_internal.hpp"
#include "executor/detail/planning_columnar_keys.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/relational_sort_limit.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/typed_stream_aggregate.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/query_memory.hpp"
#include "executor/relational.hpp"
#include "expression/bytecode.hpp"
#include "expression/expression.hpp"
#include "page/row_page.hpp"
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

std::vector<Row> DrainRelational(RelationalExecutor* rel) {
  std::vector<Row> rows;
  DataChunk batch;
  while (rel->NextBatch(&batch) != 0) {
    for (size_t i = 0; i < batch.Size(); ++i) {
      rows.push_back(batch.RowAt(i));
    }
  }
  return rows;
}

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

TEST(ExecutorDetailDirectPart2Test, FusedGroupDictionaryParallelPaths) {
  using relational_detail::BuildGroupDictionary;

  constexpr size_t kRows = 32768;
  std::vector<uint32_t> subgid;
  uint32_t out_count = 0;
  std::vector<uint32_t> reps;

  // Empty & fill failure early returns.
  EXPECT_TRUE(BuildGroupDictionary(
      0, 16, [](std::vector<uint64_t>&) { return Status::kSuccess; },
      [](size_t a, size_t b) { return a == b; }, &subgid, &out_count, nullptr,
      &reps));
  EXPECT_EQ(out_count, 0U);
  EXPECT_FALSE(BuildGroupDictionary(
      64, 16, [](std::vector<uint64_t>&) { return Status::kInvalidArgument; },
      [](size_t a, size_t b) { return a == b; }, &subgid, &out_count, nullptr,
      &reps));

  // Small bounded parallel dictionary with row_active mask.
  std::vector<uint32_t> keys_small(kRows);
  std::vector<uint8_t> active(kRows, 1);
  for (size_t r = 0; r < kRows; ++r) {
    keys_small[r] = static_cast<uint32_t>(r % 12);
    if ((r % 7) == 0) {
      active[r] = 0;
    }
  }
  EXPECT_TRUE(BuildGroupDictionary(
      kRows, 16,
      [&](std::vector<uint64_t>& hashes) {
        for (size_t r = 0; r < kRows; ++r) {
          hashes[r] =
              static_cast<uint64_t>(keys_small[r]) * 0x9e3779b97f4a7c15ULL;
        }
        return Status::kSuccess;
      },
      [&](size_t a, size_t b) { return keys_small[a] == keys_small[b]; },
      &subgid, &out_count, &active, &reps));
  EXPECT_EQ(out_count, 12U);
  EXPECT_EQ(reps.size(), 12U);

  // Worker local overflow (worker 0 alone sees > 16 keys).
  std::vector<uint32_t> keys_worker_ovf(kRows);
  for (size_t r = 0; r < kRows; ++r) {
    keys_worker_ovf[r] = static_cast<uint32_t>(r % 24);
  }
  EXPECT_FALSE(BuildGroupDictionary(
      kRows, 16,
      [&](std::vector<uint64_t>& hashes) {
        for (size_t r = 0; r < kRows; ++r) {
          hashes[r] = static_cast<uint64_t>(keys_worker_ovf[r]) *
                      11400714819323198485ULL;
        }
        return Status::kSuccess;
      },
      [&](size_t a, size_t b) {
        return keys_worker_ovf[a] == keys_worker_ovf[b];
      },
      &subgid, &out_count, nullptr, &reps));

  // Merge-phase global overflow: each worker <= 12 keys, combined > 16.
  std::vector<uint32_t> keys_merge_ovf(kRows);
  for (size_t r = 0; r < kRows; ++r) {
    keys_merge_ovf[r] = (r < kRows / 2) ? static_cast<uint32_t>(r % 10)
                                        : static_cast<uint32_t>(100 + (r % 10));
  }
  EXPECT_FALSE(BuildGroupDictionary(
      kRows, 16,
      [&](std::vector<uint64_t>& hashes) {
        for (size_t r = 0; r < kRows; ++r) {
          hashes[r] =
              static_cast<uint64_t>(keys_merge_ovf[r]) * 0x517cc1b727220a95ULL;
        }
        return Status::kSuccess;
      },
      [&](size_t a, size_t b) {
        return keys_merge_ovf[a] == keys_merge_ovf[b];
      },
      &subgid, &out_count, nullptr, &reps));

  // Unbounded radix-partitioned parallel dictionary (max_unique == SIZE_MAX).
  std::vector<uint32_t> keys_radix(kRows);
  for (size_t r = 0; r < kRows; ++r) {
    keys_radix[r] = static_cast<uint32_t>(r % 150);
  }
  EXPECT_TRUE(BuildGroupDictionary(
      kRows, std::numeric_limits<size_t>::max(),
      [&](std::vector<uint64_t>& hashes) {
        for (size_t r = 0; r < kRows; ++r) {
          hashes[r] =
              static_cast<uint64_t>(keys_radix[r]) * 0xbf58476d1ce4e5b9ULL;
        }
        return Status::kSuccess;
      },
      [&](size_t a, size_t b) { return keys_radix[a] == keys_radix[b]; },
      &subgid, &out_count, &active, &reps));
  EXPECT_EQ(out_count, 150U);

  // Unbounded path with zero active rows.
  std::vector<uint8_t> none_active(kRows, 0);
  EXPECT_TRUE(BuildGroupDictionary(
      kRows, std::numeric_limits<size_t>::max(),
      [&](std::vector<uint64_t>& hashes) {
        std::fill(hashes.begin(), hashes.end(), 1ULL);
        return Status::kSuccess;
      },
      [](size_t a, size_t b) { return a == b; }, &subgid, &out_count,
      &none_active, &reps));
  EXPECT_EQ(out_count, 0U);
}

TEST(ExecutorDetailDirectPart2Test,
     ColumnarTableColumnAppendSliceAndParallelBuild) {
  using relational_detail::BuildColumnarTableFromRows;
  using relational_detail::ChunkGatherIndex;
  using relational_detail::ChunkStringArena;
  using relational_detail::ColumnarChunk;
  using relational_detail::ColumnarColumn;
  using relational_detail::ColumnarTable;
  using relational_detail::MaterializeColumnarTableToRows;
  using relational_detail::ProjectColumnarTableBySlots;
  using relational_detail::SliceColumnarTable;

  ChunkStringArena arena;

  // AppendConstant across kNull upgrade, NULL resize on typed columns, and
  // fallback.
  for (ValueType vt : {ValueType::kInt64, ValueType::kDate, ValueType::kDouble,
                       ValueType::kVarChar}) {
    ColumnarColumn col;
    col.Init(vt, false, false, 0);
    col.AppendConstant(Value(), 3, &arena, 0);
    EXPECT_TRUE(col.has_null);
    Value sample =
        (vt == ValueType::kVarChar)
            ? Value("abc")
            : (vt == ValueType::kDouble ? Value(2.5) : Value(int64_t{7}));
    if (vt == ValueType::kDate) {
      sample.type = ValueType::kDate;
    }
    col.AppendConstant(sample, 2, &arena, 3);
    EXPECT_TRUE(col.ValueAt(0).IsNull());
    EXPECT_FALSE(col.ValueAt(3).IsNull());
  }

  // Upgrade from kNull + incompatible DemoteToFallback.
  {
    ColumnarColumn col;
    col.AppendConstant(Value(int64_t{9}), 2, &arena, 0);
    col.AppendConstant(Value("mismatch"), 2, &arena, 2);
    EXPECT_FALSE(col.is_uniform);
    EXPECT_EQ(col.fallback.size(), 4U);
  }

  // AppendSliceFrom over non-flat sources (kConstant NULL, non-null,
  // kGathered).
  {
    ColumnarColumn null_src;
    null_src.SetConstantNull(ValueType::kNull, false, false, 4);
    ColumnarColumn flat_null_src;
    flat_null_src.Init(ValueType::kNull, false, false, 4);
    for (ValueType vt : {ValueType::kInt64, ValueType::kDate,
                         ValueType::kDouble, ValueType::kVarChar}) {
      ColumnarColumn dst;
      dst.Init(vt, false, false, 0);
      dst.AppendSliceFrom(null_src, nullptr, 3, &arena, 0);
      EXPECT_TRUE(dst.ValueAt(0).IsNull());
      ColumnarColumn dst_flat;
      dst_flat.Init(vt, false, false, 0);
      dst_flat.AppendSliceFrom(flat_null_src, nullptr, 3, &arena, 0);
      EXPECT_TRUE(dst_flat.ValueAt(0).IsNull());
    }

    auto src_tbl = std::make_shared<ColumnarTable>();
    ColumnarChunk ch;
    ch.rows = 4;
    ch.columns.resize(2);
    ch.columns[0].Init(ValueType::kInt64, false, false, 4);
    ch.columns[0].ints = {10, 20, 30, 40};
    ch.columns[1].Init(ValueType::kVarChar, false, false, 4);
    ch.columns[1].strings = {arena.Store("x"), arena.Store("yy"),
                             arena.Store("zzz"), arena.Store("w")};
    src_tbl->AppendChunk(std::move(ch));

    auto gi = std::make_shared<ChunkGatherIndex>();
    gi->source_table = src_tbl;
    gi->src_chunks = {0, 0, 0, 0};
    gi->src_rows = {1, ChunkGatherIndex::kNullRow, 3, 0};
    gi->has_null = true;

    ColumnarColumn gathered;
    gathered.SetGathered(gi, 1, ValueType::kVarChar, false, false, true, false);
    ColumnarColumn str_dst;
    str_dst.Init(ValueType::kVarChar, false, false, 0);
    constexpr std::array<uint32_t, 3> sel{0, 1, 2};
    str_dst.AppendSliceFrom(gathered, sel.data(), sel.size(), nullptr, 0);
    EXPECT_EQ(str_dst.ValueAt(0).AsStringView(), "yy");
    EXPECT_TRUE(str_dst.ValueAt(1).IsNull());

    // Mixed incompatible slice triggers DemoteToFallback in AppendSliceFrom.
    ColumnarColumn mismatch_dst;
    mismatch_dst.Init(ValueType::kDouble, false, false, 0);
    mismatch_dst.AppendConstant(Value(1.25), 1, &arena, 0);
    mismatch_dst.AppendSliceFrom(gathered, sel.data(), sel.size(), &arena, 1);
    EXPECT_FALSE(mismatch_dst.is_uniform);
  }

  // Parallel BuildColumnarTableFromRows + MaterializeColumnarTableRows + Slice.
  const Schema schema(
      "ct", {Column("id", ValueType::kInt64), Column("val", ValueType::kDouble),
             Column("name", ValueType::kVarChar)});
  constexpr size_t kParallelRows = 9000;
  std::vector<Row> rows;
  rows.reserve(kParallelRows);
  for (size_t i = 0; i < kParallelRows; ++i) {
    rows.emplace_back(
        std::vector<Value>{Value(static_cast<int64_t>(i)),
                           Value(static_cast<double>(i % 50) + 0.5),
                           Value("r_" + std::to_string(i % 20))});
  }
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<ColumnarTable>, built,
                        BuildColumnarTableFromRows(schema, rows));
  EXPECT_EQ(built->total_rows, kParallelRows);

  std::vector<Row> out_rows(kParallelRows);
  bool uniform = false;
  ASSERT_SUCCESS(
      MaterializeColumnarTableToRows(*built, schema, &out_rows, &uniform));
  EXPECT_TRUE(uniform);
  EXPECT_EQ(out_rows.size(), kParallelRows);

  auto sliced = SliceColumnarTable(*built, 4000, 1000);
  EXPECT_EQ(sliced->total_rows, 1000U);
  bool proj_uniform = false;
  std::vector<slot_t> proj_slots{0, 2, 99};
  auto projected =
      ProjectColumnarTableBySlots(*sliced, proj_slots, &proj_uniform);
  EXPECT_EQ(projected->total_rows, 1000U);
}

TEST(ExecutorDetailDirectPart2Test, WindowEvalHaloAndColumnarAggs) {
  using relational_detail::ApplyWindows;
  using relational_detail::ColumnarChunk;
  using relational_detail::ColumnarTable;
  using relational_detail::ExtendColumnarRelationWithWindows;
  using relational_detail::Relation;

  const std::string db_name = "det_win_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  TransactionContext ctx = db->BeginReadOnlyContext();

  const Schema win_schema(
      "w", {Column("grp", ValueType::kInt64), Column("ord", ValueType::kInt64),
            Column("iv", ValueType::kInt64), Column("dv", ValueType::kDouble)});

  auto build_win_col = [&](bool overflow_int) {
    auto tbl = std::make_shared<ColumnarTable>();
    for (int ch_i = 0; ch_i < 2; ++ch_i) {
      ColumnarChunk ch;
      ch.rows = 120;
      ch.columns.resize(4);
      ch.columns[0].Init(ValueType::kInt64, false, false, 120);
      ch.columns[1].Init(ValueType::kInt64, false, false, 120);
      ch.columns[2].Init(ValueType::kInt64, false, false, 120);
      ch.columns[3].Init(ValueType::kDouble, false, false, 120);
      ch.columns[2].EnsureNullBitmap(120);
      ch.columns[3].EnsureNullBitmap(120);
      for (size_t r = 0; r < 120; ++r) {
        const size_t g = (static_cast<size_t>(ch_i) * 120) + r;
        ch.columns[0].ints.push_back(static_cast<int64_t>(g % 4));
        ch.columns[1].ints.push_back(static_cast<int64_t>(g));
        if (r % 5 == 0) {
          ch.columns[2].nulls[r] = 1;
          ch.columns[2].ints.push_back(0);
          ch.columns[3].nulls[r] = 1;
          ch.columns[3].doubles.push_back(0.0);
        } else {
          ch.columns[2].ints.push_back(overflow_int && g > 200
                                           ? std::numeric_limits<int64_t>::max()
                                           : static_cast<int64_t>(g % 17));
          ch.columns[3].doubles.push_back(
              (r == 3 && ch_i == 0) ? std::numeric_limits<double>::quiet_NaN()
                                    : static_cast<double>(g % 19) + 0.5);
        }
      }
      tbl->AppendChunk(std::move(ch));
    }
    return tbl;
  };

  // Halo trimming over multi-chunk ColumnarTable + materialized Relation.
  auto halo_stmt = ParseSelectStmt(
      "SELECT ord, "
      "SUM(dv) OVER (ORDER BY ord ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), "
      "COUNT(iv) OVER (ORDER BY ord ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), "
      "AVG(dv) OVER (ORDER BY ord ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), "
      "MIN(dv) OVER (ORDER BY ord ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), "
      "MAX(dv) OVER (ORDER BY ord ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) "
      "FROM w ORDER BY ord LIMIT 5 OFFSET 10");
  ASSERT_NE(halo_stmt, nullptr);

  {
    Relation col_in(ctx.execution_runtime());
    col_in.schema = win_schema;
    col_in.SetColumnarTable(build_win_col(false), true);
    ASSIGN_OR_ASSERT_FAIL(
        relational_detail::WindowedInput, out_col,
        ApplyWindows(ctx, *halo_stmt, std::move(col_in), nullptr, {}, true));
    EXPECT_LE(out_col.input.TotalRows(), 240U);
    EXPECT_GT(out_col.input.TotalRows(), 0U);
  }
  {
    Relation row_in(ctx.execution_runtime());
    row_in.schema = win_schema;
    row_in.uniform_cell_types = false;
    for (int i = 0; i < 240; ++i) {
      row_in.AddRow(
          Row({Value(int64_t{i % 4}), Value(int64_t{i}), Value(int64_t{i % 7}),
               Value(static_cast<double>(i) + 0.5)}));
    }
    ASSIGN_OR_ASSERT_FAIL(
        relational_detail::WindowedInput, out_row,
        ApplyWindows(ctx, *halo_stmt, std::move(row_in), nullptr, {}, true));
    EXPECT_LE(out_row.input.TotalRows(), 240U);
    EXPECT_GT(out_row.input.TotalRows(), 0U);
  }

  // Columnar prefix aggregates (clean + INT64 overflow + NaN).
  auto prefix_stmt = ParseSelectStmt(
      "SELECT grp, ord, "
      "COUNT(iv) OVER (PARTITION BY grp ORDER BY ord "
      "  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
      "SUM(dv) OVER (PARTITION BY grp ORDER BY ord "
      "  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
      "AVG(dv) OVER (PARTITION BY grp ORDER BY ord "
      "  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
      "MIN(dv) OVER (PARTITION BY grp ORDER BY ord "
      "  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
      "MAX(dv) OVER (PARTITION BY grp ORDER BY ord "
      "  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
      "MIN(iv) OVER (PARTITION BY grp ORDER BY ord "
      "  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
      "MAX(iv) OVER (PARTITION BY grp ORDER BY ord "
      "  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
      "SUM(iv) OVER (PARTITION BY grp ORDER BY ord "
      "  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
      "AVG(iv) OVER (PARTITION BY grp ORDER BY ord "
      "  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) "
      "FROM w");
  ASSERT_NE(prefix_stmt, nullptr);
  {
    Relation col_in(ctx.execution_runtime());
    col_in.schema = win_schema;
    col_in.SetColumnarTable(build_win_col(false), true);
    ASSIGN_OR_ASSERT_FAIL(
        relational_detail::WindowedInput, out_p,
        ApplyWindows(ctx, *prefix_stmt, std::move(col_in), nullptr, {}, false));
    EXPECT_EQ(out_p.input.TotalRows(), 240U);
  }
  {
    Relation col_ovf(ctx.execution_runtime());
    col_ovf.schema = win_schema;
    col_ovf.SetColumnarTable(build_win_col(true), true);
    auto ovf_res =
        ApplyWindows(ctx, *prefix_stmt, std::move(col_ovf), nullptr, {}, false);
    EXPECT_NE(ovf_res.GetStatus(), Status::kSuccess);
  }
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST(ExecutorDetailDirectPart2Test,
     FunctionEvalUtf8DatetimeDenseProfitAndTlcsArith) {
  const std::string db_name = "det_func_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));

  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);

    // UTF-8 multi-byte ASCII() & DATETIME/TIMESTAMP INTERVAL forms.
    for (std::string_view q : {
             "SELECT SAFE.ASCII('é'), SAFE.ASCII('あ'), SAFE.ASCII('😀'), "
             "UNICODE('😀')",
             "SELECT DATETIME_ADD(DATETIME '2024-01-15 00:00:00', INTERVAL 5 "
             "MINUTE), "
             "DATETIME_ADD(DATETIME '2024-01-15 00:00:00', INTERVAL 5 SECOND), "
             "DATETIME_ADD(DATETIME '2024-01-15 00:00:00', INTERVAL 5 "
             "MILLISECOND), "
             "DATETIME_ADD(DATETIME '2024-01-15 00:00:00', INTERVAL 5 "
             "MICROSECOND), "
             "DATETIME_ADD(DATETIME '2024-01-15 00:00:00', INTERVAL 5 "
             "NANOSECOND)",
             "SELECT DATETIME_SUB(DATETIME '2024-01-15 00:00:00', "
             "INTERVAL '2' HOUR), "
             "DATE_ADD(DATE '2024-01-15', INTERVAL '1' MONTH), "
             "DATETIME_ADD(DATETIME '2024-01-15 00:00:00', INTERVAL '3' DAY), "
             "TIMESTAMP_ADD(TIMESTAMP '2024-01-15 00:00:00+00:00', INTERVAL 3 "
             "HOUR)",
         }) {
      ExecSql(engine, ctx, q);
    }
    {
      ASSIGN_OR_ASSERT_FAIL(
          QueryResult, err_iv,
          engine.Execute(ctx,
                         "SELECT DATETIME_SUB(DATETIME '2024-01-15 00:00:00', "
                         "INTERVAL '1 02:03:04' DAY TO SECOND)"));
      (void)err_iv.Collect();
      EXPECT_NE(err_iv.GetStatus(), Status::kSuccess);
    }

    // Q09 dense profit fusion + TLCS arithmetic / derived zone compares + OR
    // split.
    ExecSql(engine, ctx,
            "CREATE TABLE part (p_partkey INT64 PRIMARY KEY, p_name STRING) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE supplier (s_suppkey INT64 PRIMARY KEY, "
            "s_nationkey INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE nation (n_nationkey INT64 PRIMARY KEY, "
            "n_name STRING) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE partsupp (ps_partkey INT64, ps_suppkey INT64, "
            "ps_supplycost DOUBLE) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE orders (o_orderkey INT64 PRIMARY KEY, "
            "o_orderdate DATE) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE lineitem (l_orderkey INT64, l_partkey INT64, "
            "l_suppkey INT64, l_quantity DOUBLE, l_extendedprice DOUBLE, "
            "l_discount DOUBLE) USING LSTABLE");
    ExecSql(engine, ctx,
            "INSERT INTO nation VALUES (1, 'BRAZIL'), (2, 'JAPAN')");
    ExecSql(engine, ctx, "INSERT INTO supplier VALUES (10, 1), (20, 2)");
    ExecSql(engine, ctx,
            "INSERT INTO part VALUES (100, 'shiny green metal'), "
            "(101, 'shiny blue metal')");
    ExecSql(engine, ctx,
            "INSERT INTO partsupp VALUES (100, 10, 5.0), (100, 20, 6.0)");
    ExecSql(engine, ctx,
            "INSERT INTO orders VALUES (1000, DATE '1995-05-01'), "
            "(1001, DATE '1996-06-01')");
    ExecSql(engine, ctx,
            "INSERT INTO lineitem VALUES "
            "(1000, 100, 10, 10.0, 200.0, 0.1), "
            "(1001, 100, 20, 5.0, 150.0, 0.05)");

    ExecSql(engine, ctx,
            "CREATE TABLE tlcs_ar (id INT64 PRIMARY KEY, a DOUBLE, b DOUBLE, "
            "iv INT64, s STRING) USING LSTABLE");
    std::string asql = "INSERT INTO tlcs_ar VALUES ";
    for (int i = 1; i <= 120; ++i) {
      if (i > 1) {
        asql += ",";
      }
      asql += "(" + std::to_string(i) + ", " +
              std::to_string(static_cast<double>(i) + 1.5) + ", " +
              std::to_string(static_cast<double>(i % 10) + 0.5) + ", " +
              std::to_string(i % 6) + ", '" + (i % 15 == 0 ? "" : "ok") + "')";
    }
    ExecSql(engine, ctx, asql);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    for (std::string_view t : {"part", "supplier", "nation", "partsupp",
                               "orders", "lineitem", "tlcs_ar"}) {
      ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, t));
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ro = db->BeginReadOnlyContext();
    for (std::string_view q : {
             "SELECT nation, o_year, SUM(amount) AS sum_profit "
             "FROM ("
             "  SELECT n_name AS nation, EXTRACT(YEAR FROM o_orderdate) AS "
             "o_year, "
             "         l_extendedprice * (1 - l_discount) - ps_supplycost * "
             "l_quantity AS amount "
             "  FROM part, supplier, lineitem, partsupp, orders, nation "
             "  WHERE s_suppkey = l_suppkey AND ps_suppkey = l_suppkey "
             "    AND ps_partkey = l_partkey AND p_partkey = l_partkey "
             "    AND o_orderkey = l_orderkey AND s_nationkey = n_nationkey "
             "    AND p_name LIKE '%green%'"
             ") AS profit "
             "GROUP BY nation, o_year ORDER BY nation, o_year DESC",
             "SELECT iv, SUM(a + b - iv * 2.0), AVG(-a), SUM(a * 1.5) "
             "FROM tlcs_ar "
             "WHERE a + b > 1.0 AND a - b < 200.0 AND a * b > 0.0 "
             "  AND ABS(a - b) < 200.0 AND s != '' AND a <= 200.0 AND a >= 0.0 "
             "GROUP BY iv",
             "SELECT t.iv, SUM(f.l_extendedprice) "
             "FROM tlcs_ar t JOIN lineitem f ON t.id = f.l_partkey "
             "WHERE (t.s = 'ok' OR f.l_discount > 0.02) "
             "GROUP BY t.iv",
         }) {
      auto stmt = ParseSelectStmt(q);
      ASSERT_NE(stmt, nullptr) << q;
      RelationalExecutor rel(ro, stmt);
      (void)DrainRelational(&rel);
      EXPECT_EQ(rel.GetStatus(), Status::kSuccess) << q;
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST(ExecutorDetailDirectPart2Test, SubqueryRuntimeParallelPreaggCompares) {
  const std::string db_name = "det_sub_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));

  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecSql(engine, ctx,
            "CREATE TABLE sq_p (k INT64 PRIMARY KEY, tag INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE sq_c (id INT64 PRIMARY KEY, fk INT64, a INT64, "
            "b INT64, c INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "INSERT INTO sq_p VALUES (1, 10), (2, 20), (3, 30), (4, 40)");
    for (int batch = 0; batch < 4; ++batch) {
      std::string ins = "INSERT INTO sq_c VALUES ";
      for (int i = 0; i < 4200; ++i) {
        if (i > 0) {
          ins += ",";
        }
        const int id = (batch * 4200) + i;
        ins += "(" + std::to_string(id) + ", " + std::to_string((id % 4) + 1) +
               ", " + std::to_string(id % 10) + ", " +
               std::to_string((id + 3) % 10) + ", " +
               std::to_string((id + 5) % 10) + ")";
      }
      ExecSql(engine, ctx, ins);
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ro = db->BeginReadOnlyContext();
    for (std::string_view q : {
             "SELECT k FROM sq_p p WHERE "
             "(SELECT COUNT(*) FROM sq_c c "
             " WHERE c.fk = p.k AND c.a != c.b AND c.a < c.c AND c.b <= c.c "
             "   AND c.c >= 0 AND c.a > -1) > 10",
             "SELECT k FROM sq_p p WHERE "
             "(SELECT COUNT(DISTINCT a) + SUM(b) + AVG(c) + MIN(a) + MAX(c) "
             " FROM sq_c c WHERE c.fk = p.k) > 0",
         }) {
      auto stmt = ParseSelectStmt(q);
      ASSERT_NE(stmt, nullptr) << q;
      RelationalExecutor rel(ro, stmt);
      EXPECT_FALSE(DrainRelational(&rel).empty()) << q;
      EXPECT_EQ(rel.GetStatus(), Status::kSuccess) << q;
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST(ExecutorDetailDirectPart2Test,
     ParallelScanFilterStage3MmapAndFactorizedLeafJoin) {
  const std::string db_name = "det_ps_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));

  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecSql(engine, ctx,
            "CREATE TABLE leaf_t (lid INT64 PRIMARY KEY, ltag STRING) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE dim_t (did INT64 PRIMARY KEY, lfk INT64, "
            "dtag STRING) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE fact_t (id INT64 PRIMARY KEY, fk INT64, iv1 INT64, "
            "iv2 INT64, d1 DOUBLE, d2 DOUBLE, s1 STRING, s2 STRING) "
            "USING LSTABLE");
    ExecSql(engine, ctx, "INSERT INTO leaf_t VALUES (1, 'only'), (2, 'other')");
    ExecSql(engine, ctx,
            "INSERT INTO dim_t VALUES "
            "(10, 1, 'fixed'), (11, 1, 'fixed'), (12, 2, 'varied')");

    std::string fsql = "INSERT INTO fact_t VALUES ";
    for (int i = 0; i < 600; ++i) {
      if (i > 0) {
        fsql += ",";
      }
      const int fk = 10 + (i % 3);
      const std::string iv1 = (i % 20 == 0) ? "NULL" : std::to_string(i % 50);
      const std::string d1 =
          (i % 25 == 0) ? "NULL"
                        : std::to_string(static_cast<double>(i % 30) + 0.5);
      fsql += "(";
      fsql += std::to_string(i);
      fsql += ", ";
      fsql += std::to_string(fk);
      fsql += ", ";
      fsql += iv1;
      fsql += ", ";
      fsql += std::to_string((i + 7) % 50);
      fsql += ", ";
      fsql += d1;
      fsql += ", ";
      fsql += std::to_string(static_cast<double>((i + 3) % 30) + 0.5);
      fsql += ", '";
      fsql += (i % 10 == 0 ? "hit_" : "miss_");
      fsql += std::to_string(i % 8);
      fsql += "', 'pay_";
      fsql += std::to_string(i);
      fsql += "')";
    }
    ExecSql(engine, ctx, fsql);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "fact_t"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ro = db->BeginReadOnlyContext();
    for (std::string_view q : {
             // Column-vs-column compare across INT64 & DOUBLE (null/non-null) +
             // selective Stage 3 payload mmap gather (INT64 + DOUBLE + STRING).
             "SELECT id, iv2, d2, s2 FROM fact_t "
             "WHERE iv1 < iv2 AND d1 <= d2 AND s1 LIKE 'hit_%'",
             "SELECT COUNT(*) FROM fact_t "
             "WHERE iv1 = iv2 OR iv1 != iv2 OR d1 > d2 OR d1 < d2 OR d1 = d2 "
             "   OR d1 != d2",
             "SELECT id FROM fact_t "
             "WHERE (fk = 10 OR fk = 11) AND iv1 IN (1, 2, 3)",
             // Stream runtime filter + FixedGender leaf filter factorized join.
             "SELECT d.dtag, SUM(f.iv2) "
             "FROM fact_t f, dim_t d, leaf_t l "
             "WHERE f.fk = d.did AND d.lfk = l.lid AND l.lid = 1 "
             "GROUP BY d.dtag",
             "SELECT f.fk, SUM(f.iv2) "
             "FROM fact_t f JOIN dim_t d ON f.fk = d.did "
             "WHERE d.dtag = 'varied' "
             "GROUP BY f.fk",
         }) {
      auto stmt = ParseSelectStmt(q);
      ASSERT_NE(stmt, nullptr) << q;
      RelationalExecutor rel(ro, stmt);
      (void)DrainRelational(&rel);
      EXPECT_EQ(rel.GetStatus(), Status::kSuccess) << q;
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

}  // namespace
}  // namespace tinylamb

#include "executor/detail/scan_filter.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"

namespace tinylamb {
namespace {

TEST(ExecutorDetailDirectPart2Test,
     ParallelFilterWindowPartitionsFunctionsAndTlcsQ1Q6) {
  const std::string db_name = "det_b3_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));

  // 1. Parallel FilterRelation over 9000-row ColumnarTable with INT64 & DOUBLE
  // column-vs-column comparisons (nullable and non-null).
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    const Schema sc(
        "pf",
        {Column("i1", ValueType::kInt64), Column("i2", ValueType::kInt64),
         Column("d1", ValueType::kDouble), Column("d2", ValueType::kDouble),
         Column("n1", ValueType::kInt64), Column("nd1", ValueType::kDouble)});
    auto tbl = std::make_shared<relational_detail::ColumnarTable>();
    for (int ch_i = 0; ch_i < 2; ++ch_i) {
      relational_detail::ColumnarChunk ch;
      ch.rows = 4500;
      ch.columns.resize(6);
      for (size_t c : {0U, 1U, 4U}) {
        ch.columns[c].Init(ValueType::kInt64, false, false, 4500);
      }
      for (size_t c : {2U, 3U, 5U}) {
        ch.columns[c].Init(ValueType::kDouble, false, false, 4500);
      }
      ch.columns[4].EnsureNullBitmap(4500);
      ch.columns[5].EnsureNullBitmap(4500);
      for (size_t r = 0; r < 4500; ++r) {
        ch.columns[0].ints.push_back(static_cast<int64_t>(r % 10));
        ch.columns[1].ints.push_back(static_cast<int64_t>((r + 3) % 10));
        ch.columns[2].doubles.push_back(static_cast<double>(r % 10) + 0.5);
        ch.columns[3].doubles.push_back(static_cast<double>((r + 4) % 10) +
                                        0.5);
        if (r % 10 == 0) {
          ch.columns[4].nulls[r] = 1;
          ch.columns[4].ints.push_back(0);
          ch.columns[5].nulls[r] = 1;
          ch.columns[5].doubles.push_back(0.0);
        } else {
          ch.columns[4].ints.push_back(static_cast<int64_t>(r % 10));
          ch.columns[5].doubles.push_back(static_cast<double>(r % 10) + 0.5);
        }
      }
      tbl->AppendChunk(std::move(ch));
    }

    for (BinaryOperation op :
         {BinaryOperation::kEquals, BinaryOperation::kNotEquals,
          BinaryOperation::kLessThan, BinaryOperation::kLessThanEquals,
          BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals}) {
      for (std::pair<std::string_view, std::string_view> pair :
           {std::pair{"i1", "i2"}, std::pair{"d1", "d2"}, std::pair{"n1", "i2"},
            std::pair{"nd1", "d2"}}) {
        relational_detail::Relation rel(ctx.execution_runtime());
        rel.schema = sc;
        rel.SetColumnarTable(tbl, true);
        std::vector<Expression> preds{std::make_shared<BinaryExpression>(
            ColumnValueExp(ColumnName("pf", std::string(pair.first))), op,
            ColumnValueExp(ColumnName("pf", std::string(pair.second))))};
        ASSERT_SUCCESS(
            relational_detail::FilterRelation(ctx, &rel, preds, nullptr, {}));
      }
    }

    // 2. Unordered partitioned window OVER (PARTITION BY n1) + 16500-row
    // parallel partitioned window on ColumnarTable.
    auto unordered_stmt = ParseSelectStmt(
        "SELECT i1, "
        "MIN(d1) OVER (PARTITION BY i1), MAX(d1) OVER (PARTITION BY i1), "
        "SUM(i2) OVER (PARTITION BY i1), AVG(i2) OVER (PARTITION BY i1), "
        "MIN(i2) OVER (PARTITION BY i1), MAX(i2) OVER (PARTITION BY i1) "
        "FROM pf");
    ASSERT_NE(unordered_stmt, nullptr);
    relational_detail::Relation wrel(ctx.execution_runtime());
    wrel.schema = sc;
    wrel.SetColumnarTable(tbl, true);
    ASSIGN_OR_ASSERT_FAIL(
        relational_detail::WindowedInput, wout,
        relational_detail::ApplyWindows(ctx, *unordered_stmt, std::move(wrel),
                                        nullptr, {}, false));
    EXPECT_EQ(wout.input.TotalRows(), 9000U);

    auto big_tbl = relational_detail::SliceColumnarTable(*tbl, 100, 8800);
    auto big_combined = std::make_shared<relational_detail::ColumnarTable>();
    for (const auto& ch : tbl->chunks) {
      big_combined->AppendChunk(relational_detail::ColumnarChunk(ch));
    }
    for (const auto& ch : big_tbl->chunks) {
      big_combined->AppendChunk(relational_detail::ColumnarChunk(ch));
    }
    auto ordered_stmt = ParseSelectStmt(
        "SELECT i1, "
        "SUM(d1) OVER (PARTITION BY i1 ORDER BY i2), "
        "COUNT(n1) OVER (PARTITION BY i1 ORDER BY i2) "
        "FROM pf");
    ASSERT_NE(ordered_stmt, nullptr);
    relational_detail::Relation brel(ctx.execution_runtime());
    brel.schema = sc;
    brel.SetColumnarTable(big_combined, true);
    ASSIGN_OR_ASSERT_FAIL(
        relational_detail::WindowedInput, bout,
        relational_detail::ApplyWindows(ctx, *ordered_stmt, std::move(brel),
                                        nullptr, {}, false));
    EXPECT_EQ(bout.input.TotalRows(), 17800U);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // 3. FunctionEval remaining uncovered SQL paths + TLCS block/Q1/Q6 paths.
  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    for (std::string_view q : {
             "SELECT DATE(TIMESTAMP '2024-03-15 23:30:00+00:00', '+02:00')",
             "SELECT STRING(TIMESTAMP '2024-03-15 23:30:00+00:00', '+02:00')",
             "SELECT MONTHS_BETWEEN('2024-03-15 12:30:00', "
             "'2024-01-10 06:15:00')",
             "SELECT CHAR_LENGTH('éあ😀'), BYTE_LENGTH('éあ😀')",
             "SELECT DATE_FROM_UNIX_DATE(19797), "
             "DATETIME(2024, 3, 15, 10, 20, 30)",
             "SELECT GET_FIELD('{10, 20}', 'value')",
             "SELECT GET_FIELD("
             "[STRUCT(1 AS a, 2.5 AS b), STRUCT(3 AS a, 4.5 AS b)], 'a')",
         }) {
      ASSIGN_OR_ASSERT_FAIL(QueryResult, res, engine.Execute(ctx, q));
      (void)res.Collect();
      if (q.find("DATE(TIMESTAMP") != std::string_view::npos) {
        EXPECT_EQ(res.GetStatus(), Status::kSuccess) << q;
      }
    }

    ExecSql(
        engine, ctx,
        "CREATE TABLE blk_str (id INT64 PRIMARY KEY, s1 STRING) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE ls_q6 (id INT64 PRIMARY KEY, l_shipdate DATE, "
            "l_discount DOUBLE, l_quantity DOUBLE, l_extendedprice DOUBLE) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE tlcs_q1 (id INT64 PRIMARY KEY, grp INT64, iv INT64, "
            "ep DOUBLE, disc DOUBLE, tax DOUBLE) USING LSTABLE");

    std::string bsql = "INSERT INTO blk_str VALUES ";
    std::string q6sql = "INSERT INTO ls_q6 VALUES ";
    std::string q1sql = "INSERT INTO tlcs_q1 VALUES ";
    for (int i = 1; i <= 320; ++i) {
      if (i > 1) {
        bsql += ",";
        q6sql += ",";
        q1sql += ",";
      }
      bsql +=
          "(" + std::to_string(i) + ", '" +
          (i % 4 == 0
               ? "shared_prefix_item_needle_" + std::to_string(i)
               : (i % 10 == 0 ? ""
                              : "shared_prefix_other_" + std::to_string(i))) +
          "')";
      const double disc = 0.05 + (static_cast<double>(i % 3) * 0.01);
      const double qty = 10.0 + (static_cast<double>(i % 3) * 10.0);
      const std::string dt = (i % 2 == 0) ? "1994-06-15" : "1995-06-15";
      q6sql += "(" + std::to_string(i) + ", DATE '" + dt + "', " +
               std::to_string(disc) + ", " + std::to_string(qty) + ", " +
               std::to_string(100.0 + static_cast<double>(i)) + ")";
      q1sql += "(" + std::to_string(i) + ", " + std::to_string(i % 5) + ", " +
               std::to_string(i % 10) + ", " +
               std::to_string(50.0 + static_cast<double>(i)) + ", " +
               std::to_string(disc) + ", " +
               std::to_string(0.02 + (static_cast<double>(i % 4) * 0.01)) + ")";
    }
    ExecSql(engine, ctx, bsql);
    ExecSql(engine, ctx, q6sql);
    ExecSql(engine, ctx, q1sql);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "blk_str"));
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "tlcs_q1"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, lq6, db->GetTable(ro, "ls_q6"));
    ASSERT_NE(lq6.RebuildLSTableStore(ro.txn_), nullptr);
    for (std::string_view q : {
             "SELECT COUNT(*) FROM blk_str WHERE s1 LIKE '%needle%' AND s1 != "
             "''",
             "SELECT SUM(l_extendedprice * l_discount) FROM ls_q6 "
             "WHERE l_shipdate >= DATE '1994-01-01' "
             "  AND l_shipdate < DATE '1995-01-01' "
             "  AND l_discount >= 0.05 AND l_discount <= 0.07 "
             "  AND l_quantity < 25.0",
             "SELECT grp, SUM(ep * (1.0 - disc) * (1.0 + tax)), SUM(ep * "
             "disc), "
             "       SUM(ep * (1.0 - disc)) FROM tlcs_q1 GROUP BY grp",
             "SELECT COUNT(*), SUM(iv) FROM tlcs_q1 "
             "WHERE id IN (1, 2, 3, 4, 5) AND grp >= 0 AND grp <= 4",
         }) {
      auto stmt = ParseSelectStmt(q);
      ASSERT_NE(stmt, nullptr) << q;
      RelationalExecutor rel(ro, stmt);
      EXPECT_FALSE(DrainRelational(&rel).empty()) << q;
      EXPECT_EQ(rel.GetStatus(), Status::kSuccess) << q;
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST(ExecutorDetailDirectPart2Test, RelationalSortLimitTopNAndDistinctWinners) {
  using relational_detail::ApplyOrderBy;
  using relational_detail::BuildColumnarTableFromRows;
  using relational_detail::ColumnarTable;
  using relational_detail::ColumnarTopNKey;
  using relational_detail::DecodeKeyedRunRow;
  using relational_detail::DistinctOf;
  using relational_detail::ExternalKeyedSorter;
  using relational_detail::KeyedRow;
  using relational_detail::LimitedRows;
  using relational_detail::ProjectionExpressionColumn;
  using relational_detail::Relation;
  using relational_detail::TopNOutputSlot;
  using relational_detail::TryColumnarBoundedTopN;
  using relational_detail::TryDistinctOnOrderedWinners;

  struct BudgetRestore {
    size_t prev{QueryMemoryBudget::Global().Limit()};
    BudgetRestore() = default;
    BudgetRestore(const BudgetRestore&) = delete;
    BudgetRestore& operator=(const BudgetRestore&) = delete;
    BudgetRestore(BudgetRestore&&) = delete;
    BudgetRestore& operator=(BudgetRestore&&) = delete;
    ~BudgetRestore() { QueryMemoryBudget::Global().ResetForTest(prev); }
  } restore_budget;

  const std::vector<SortKeyOrder> single_asc{
      SortKeyOrder(true, false, Collation::kNone)};
  {
    ExternalKeyedSorter sorter(single_asc, /*bounded_requested=*/false, 0,
                               /*top1_with_ties=*/false);
    EXPECT_TRUE(sorter.Empty());
    EXPECT_EQ(sorter.Add(KeyedRow{.keys = {}, .row = Row({Value(int64_t{1})})}),
              Status::kInvalidArgument);
    EXPECT_EQ(DecodeKeyedRunRow(Row({Value(int64_t{1})}), 2).GetStatus(),
              Status::kCorrupt);
  }

  {
    ExternalKeyedSorter ties_sorter(single_asc, /*bounded_requested=*/false, 0,
                                    /*top1_with_ties=*/true);
    ASSERT_SUCCESS(ties_sorter.Add(KeyedRow{.keys = {Value(int64_t{5})},
                                            .row = Row({Value(int64_t{5})})}));
    ASSERT_SUCCESS(ties_sorter.Add(KeyedRow{.keys = {Value(int64_t{7})},
                                            .row = Row({Value(int64_t{7})})}));
    ASSERT_SUCCESS(ties_sorter.Add(KeyedRow{.keys = {Value(int64_t{2})},
                                            .row = Row({Value(int64_t{2})})}));
    QueryMemoryBudget::Global().ResetForTest(16);
    ASSERT_SUCCESS(ties_sorter.Add(KeyedRow{.keys = {Value(int64_t{2})},
                                            .row = Row({Value(int64_t{2})})}));
    ASSERT_SUCCESS(ties_sorter.Add(KeyedRow{.keys = {Value(int64_t{3})},
                                            .row = Row({Value(int64_t{3})})}));

    std::vector<int64_t> out;
    ASSERT_SUCCESS(ties_sorter.EmitSorted([&](Row&& r) {
      out.push_back(r[0].AsInt64());
      return Status::kSuccess;
    }));
    ASSERT_GE(out.size(), 2U);
    EXPECT_EQ(out[0], 2);
    EXPECT_EQ(out[1], 2);
    QueryMemoryBudget::Global().ResetForTest(restore_budget.prev);
  }

  {
    ExternalKeyedSorter bounded(single_asc, /*bounded_requested=*/true, 3);
    EXPECT_TRUE(bounded.UsedBoundedHeap());
    EXPECT_EQ(bounded.TopnCapacity(), 3U);
    EXPECT_EQ(bounded.OrderSpecs().size(), 1U);
    ASSERT_SUCCESS(
        bounded.Add(KeyedRow{.keys = {Value(int64_t{10})},
                             .row = Row({Value(std::string(64, 'a'))})}));
    ASSERT_SUCCESS(bounded.Add(
        KeyedRow{.keys = {Value(int64_t{9})}, .row = Row({Value("tiny")})}));
    ASSERT_SUCCESS(bounded.Add(KeyedRow{.keys = {Value(int64_t{8})},
                                        .row = Row({Value("mid_size_str")})}));
    ASSERT_SUCCESS(bounded.Add(
        KeyedRow{.keys = {Value(int64_t{7})}, .row = Row({Value("tiny2")})}));
    ASSERT_SUCCESS(
        bounded.Add(KeyedRow{.keys = {Value(int64_t{1})},
                             .row = Row({Value(std::string(200, 'b'))})}));

    std::vector<int64_t> lengths;
    ASSERT_SUCCESS(bounded.EmitSorted([&](Row&& r) {
      lengths.push_back(static_cast<int64_t>(r[0].value.varchar_value.size()));
      return Status::kSuccess;
    }));
    ASSERT_EQ(lengths.size(), 3U);
    EXPECT_EQ(lengths[0], 200);
  }

  {
    QueryMemoryBudget::Global().ResetForTest(1);
    ExternalKeyedSorter spilled_bounded(single_asc, /*bounded_requested=*/true,
                                        4);
    for (int64_t v = 20; v >= 1; --v) {
      ASSERT_SUCCESS(spilled_bounded.Add(KeyedRow{
          .keys = {Value(v)}, .row = Row({Value(std::string(256, 'z'))})}));
    }

    std::vector<std::string> emitted;
    ASSERT_SUCCESS(spilled_bounded.EmitSorted([&](Row&& r) {
      emitted.emplace_back(r[0].value.varchar_value);
      return Status::kSuccess;
    }));
    EXPECT_EQ(emitted.size(), 4U);

    ExternalKeyedSorter many_runs(single_asc, /*bounded_requested=*/false, 0);
    for (int64_t v = 36; v >= 1; --v) {
      ASSERT_SUCCESS(many_runs.Add(KeyedRow{
          .keys = {Value(v)}, .row = Row({Value(std::string(17000, 'k'))})}));
    }
    size_t count = 0;
    ASSERT_SUCCESS(many_runs.EmitSorted([&](Row&&) {
      ++count;
      return Status::kSuccess;
    }));
    EXPECT_EQ(count, 36U);
    QueryMemoryBudget::Global().ResetForTest(restore_budget.prev);
  }

  const Schema schema(
      "proj", {Column("a", ValueType::kInt64), Column("b", ValueType::kDouble),
               Column("s", ValueType::kVarChar)});
  for (std::string_view ty : {"int8", "uint8", "int16", "uint16", "int32",
                              "uint32", "timestamp", "string", "interval"}) {
    Column col = ProjectionExpressionColumn(
        "c", CastExpressionExp(ColumnValueExp("a"), std::string(ty)), schema);
    EXPECT_EQ(col.Name().name, "c");
  }
  EXPECT_EQ(ProjectionExpressionColumn(
                "c", ConstantValueExp(Value(int64_t{42})), schema)
                .Type(),
            ValueType::kInt64);
  EXPECT_EQ(
      ProjectionExpressionColumn("c", ConstantValueExp(Value()), schema).Type(),
      ValueType::kNull);
  EXPECT_EQ(ProjectionExpressionColumn("c", ColumnValueExp("a"), schema).Type(),
            ValueType::kInt64);

  {
    const Schema topn_schema(
        "t", {Column("k", ValueType::kInt64), Column("fb", ValueType::kInt64),
              Column("s", ValueType::kVarChar)});
    std::vector<Row> rows_a;
    std::vector<Row> rows_b;
    for (int64_t i = 0; i < 120; ++i) {
      const Value k = (i % 4 == 0) ? Value() : Value(200 - i);
      rows_a.push_back(
          Row({k, Value(i),
               Value(std::string(300, static_cast<char>('a' + (i % 10))))}));
      rows_b.push_back(
          Row({Value(i), Value(i + 1), Value(std::string(300, 'm'))}));
    }
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<ColumnarTable>, tbl_a,
                          BuildColumnarTableFromRows(topn_schema, rows_a));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<ColumnarTable>, tbl_b,
                          BuildColumnarTableFromRows(topn_schema, rows_b));
    tbl_a->chunks.push_back(std::move(tbl_b->chunks.front()));
    tbl_a->total_rows += tbl_b->total_rows;

    const std::array<ColumnarTopNKey, 1> empty_key{ColumnarTopNKey::Direct(0)};
    auto empty_res =
        TryColumnarBoundedTopN(*tbl_a, topn_schema, topn_schema, {}, empty_key,
                               single_asc, /*topn_capacity=*/0);
    ASSERT_TRUE(empty_res.HasValue());
    const auto& empty_opt = empty_res.Value();
    if (!empty_opt.has_value()) {
      FAIL();
    }
    EXPECT_EQ(empty_opt->first->total_rows, 0U);

    Expression comp_expr = BinaryExpressionExp(
        FunctionCallExp("coalesce",
                        {ColumnValueExp("k"), ColumnValueExp("fb")}),
        BinaryOperation::kAdd, ConstantValueExp(Value(int64_t{1})));
    auto prog = BytecodeCompiler::CompileRowCached(
        comp_expr, topn_schema, BytecodeCompiler::Context::kValue);
    if (!prog.has_value()) {
      FAIL();
    }
    Column comp_col =
        ProjectionExpressionColumn("comp", comp_expr, topn_schema);
    std::vector<ColumnarTopNKey> col_keys;
    col_keys.push_back(ColumnarTopNKey::Coalesce(0, 1));
    col_keys.push_back(ColumnarTopNKey::Computed(*prog, comp_col));
    col_keys.push_back(ColumnarTopNKey::Direct(2));
    std::vector<SortKeyOrder> col_orders{
        SortKeyOrder(true, true, Collation::kNone),
        SortKeyOrder(false, false, Collation::kNone),
        SortKeyOrder(true, false, Collation::kNone)};
    std::vector<TopNOutputSlot> out_slots{
        TopNOutputSlot{.col = 0, .is_coalesce = true, .fallback_col = 1},
        TopNOutputSlot{.col = 1, .program = &*prog}, TopNOutputSlot{.col = 2}};
    Schema out_schema("out", {Column("c0", ValueType::kInt64),
                              Column("c1", ValueType::kInt64),
                              Column("c2", ValueType::kVarChar)});
    auto topn_res = TryColumnarBoundedTopN(*tbl_a, topn_schema, out_schema,
                                           out_slots, col_keys, col_orders, 15);
    ASSERT_TRUE(topn_res.HasValue());
    const auto& topn_opt = topn_res.Value();
    if (!topn_opt.has_value()) {
      FAIL();
    }
    EXPECT_EQ(topn_opt->first->total_rows, 15U);
  }

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("sort_" + RandomString()));
  TransactionContext ctx = db->BeginContext();
  const Schema rs(
      "r", {Column("g", ValueType::kInt64), Column("d", ValueType::kDouble),
            Column("s", ValueType::kVarChar)});
  const auto make_rel = [&]() {
    Relation rel(ctx.execution_runtime());
    rel.schema = rs;
    for (int64_t i = 0; i < 320; ++i) {
      const double dv = (i == 5) ? -0.0 : static_cast<double>(320 - i) * 0.5;
      std::string sv =
          (i == 0)
              ? "TESTENUMalpha99"
              : (i % 3 == 0
                     ? std::string("a\0b_long_prefix_", 16) + std::to_string(i)
                     : "key_" + std::to_string(i));
      rel.AddRow(Row({Value(i % 25), Value(dv), Value(std::move(sv))}));
    }
    return rel;
  };

  auto dist_stmt = ParseSelectStmt(
      "SELECT DISTINCT ON (g) g, d, s FROM r ORDER BY g ASC, d DESC");
  ASSERT_NE(dist_stmt, nullptr);
  Relation copy_for_winners = make_rel();
  auto winners_res = TryDistinctOnOrderedWinners(
      ctx, *dist_stmt, &copy_for_winners, nullptr, {});
  ASSERT_TRUE(winners_res.HasValue());
  EXPECT_TRUE(winners_res.Value());
  EXPECT_EQ(copy_for_winners.TotalRows(), 25U);

  Relation copy_for_sort = make_rel();
  auto sort_stmt = ParseSelectStmt(
      "SELECT g, d, s FROM r ORDER BY 1 ASC, 2 DESC, 3 ASC LIMIT 12 OFFSET 2");
  ASSERT_NE(sort_stmt, nullptr);
  ASSERT_SUCCESS(
      ApplyOrderBy(ctx, *sort_stmt, &copy_for_sort, nullptr, {}, true));
  auto limited =
      LimitedRows(*sort_stmt, std::move(copy_for_sort), &ctx, nullptr, nullptr);
  ASSERT_TRUE(limited.HasValue());
  EXPECT_EQ(limited.Value().TotalRows(), 12U);

  auto ties_stmt =
      ParseSelectStmt("SELECT g, d, s FROM r ORDER BY 1 ASC LIMIT 5 WITH TIES");
  ASSERT_NE(ties_stmt, nullptr);
  Relation copy_for_ties = make_rel();
  ASSERT_SUCCESS(
      ApplyOrderBy(ctx, *ties_stmt, &copy_for_ties, nullptr, {}, false));
  auto ties_lim =
      LimitedRows(*ties_stmt, std::move(copy_for_ties), &ctx, nullptr, nullptr);
  ASSERT_TRUE(ties_lim.HasValue());
  EXPECT_GE(ties_lim.Value().TotalRows(), 5U);

  auto distinct_only =
      DistinctOf(make_rel(), {ColumnValueExp("g")}, &ctx, nullptr, nullptr);
  ASSERT_TRUE(distinct_only.HasValue());
  EXPECT_EQ(distinct_only.Value().TotalRows(), 25U);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST(ExecutorDetailDirectPart2Test, PlanningColumnarKeysAndRowJoinPaths) {
  using relational_detail::AppendMemcomparableDouble;
  using relational_detail::AppendMemcomparableValue;
  using relational_detail::AppendMemcomparableVarChar;
  using relational_detail::BorrowedJoinKey;
  using relational_detail::BorrowedJoinKeyHash;
  using relational_detail::BuildColumnarTableFromRows;
  using relational_detail::BuildPackedJoinRanges;
  using relational_detail::CanBorrowJoinKeys;
  using relational_detail::ColumnarEncodeCompositeIntKey;
  using relational_detail::ColumnarEncodeJoinKeyInternal;
  using relational_detail::ColumnarHashEstimateKeyTuple;
  using relational_detail::ColumnarHasNullOrNaN;
  using relational_detail::ColumnarTable;
  using relational_detail::EligibleHashedEstimateSchema;
  using relational_detail::EncodeNullSafeJoinKeyInto;
  using relational_detail::HashEstimateKeyTuple;
  using relational_detail::Join;
  using relational_detail::Relation;
  using relational_detail::TryColumnarEncodeJoinKeyNonNull;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("pkeys_" + RandomString()));
  TransactionContext ctx = db->BeginContext();

  const Schema left_schema(
      "l", {Column("id", ValueType::kInt64), Column("dt", ValueType::kDate),
            Column("s", ValueType::kVarChar), Column("d", ValueType::kDouble)});
  const Schema right_schema(
      "r", {Column("id", ValueType::kInt64), Column("dt", ValueType::kDate),
            Column("s", ValueType::kVarChar), Column("d", ValueType::kDouble)});

  constexpr size_t kLargeRows = 17000;
  std::vector<Row> left_rows;
  std::vector<Row> right_rows;
  left_rows.reserve(kLargeRows);
  right_rows.reserve(400);
  for (size_t i = 0; i < kLargeRows; ++i) {
    const Value id_v =
        (i % 97 == 0) ? Value() : Value(static_cast<int64_t>(i % 500));
    const Value dt_v =
        Value::DateFromDays(19000 + static_cast<int64_t>(i % 30));
    const double d_v = (i % 13 == 0) ? -0.0 : static_cast<double>(i % 50);
    left_rows.push_back(
        Row({id_v, dt_v, Value("prefix_long_str_" + std::to_string(i % 200)),
             Value(d_v)}));
    if (i < 400) {
      right_rows.push_back(Row(
          {Value(static_cast<int64_t>(i)), dt_v,
           Value("prefix_long_str_" + std::to_string(i % 200)), Value(d_v)}));
    }
  }
  const auto clone_side = [&](const Schema& sc, const std::vector<Row>& src) {
    Relation rel(ctx.execution_runtime());
    rel.schema = sc;
    for (const Row& row : src) {
      rel.AddRow(row);
    }
    return rel;
  };
  Relation left = clone_side(left_schema, left_rows);
  Relation right = clone_side(right_schema, right_rows);

  const std::vector<slot_t> cols{0, 1};
  const std::vector<int64_t> offsets{10, 0};
  auto packed = BuildPackedJoinRanges(left, cols, offsets);
  if (!packed.has_value()) {
    FAIL();
  }
  EXPECT_NE(packed->Encode(right.rows[0], cols, offsets),
            std::numeric_limits<int64_t>::min());
  const Row oob_row({Value(int64_t{9999999}), Value::DateFromDays(19000),
                     Value("x"), Value(1.0)});
  EXPECT_EQ(packed->Encode(oob_row, cols, offsets),
            std::numeric_limits<int64_t>::min());

  const std::vector<slot_t> str_cols{0, 2};
  const std::vector<int64_t> zero_bias{0, 0};
  EXPECT_TRUE(
      CanBorrowJoinKeys(left, right, str_cols, str_cols, zero_bias, zero_bias));
  const BorrowedJoinKey bk_a{
      .row = &left.rows[1], .columns = &str_cols, .biases = &zero_bias};
  const BorrowedJoinKey bk_b{
      .row = &left.rows[1], .columns = &str_cols, .biases = &zero_bias};
  EXPECT_TRUE(bk_a == bk_b);
  EXPECT_EQ(BorrowedJoinKeyHash{}(bk_a), BorrowedJoinKeyHash{}(bk_b));

  EXPECT_TRUE(EligibleHashedEstimateSchema(left_schema, {0, 1, 2}, right_schema,
                                           {0, 1, 2}));
  EXPECT_FALSE(
      EligibleHashedEstimateSchema(left_schema, {3}, right_schema, {3}));
  EXPECT_TRUE(HashEstimateKeyTuple(right.rows[1], {0, 1, 2}).has_value());

  Value iv = Value("0-0 1 0:0:0").WithInterval();
  const Row interval_row({iv, Value::DateFromDays(1), Value("x"), Value(1.0)});
  EXPECT_FALSE(HashEstimateKeyTuple(interval_row, {0}).has_value());

  std::string buf;
  AppendMemcomparableDouble(-0.0, &buf);
  AppendMemcomparableVarChar("", &buf);
  AppendMemcomparableVarChar("0123456789abcdef", &buf);
  Value arr = Value::Array({Value(int64_t{1}), Value()}, "INT64");
  AppendMemcomparableValue(arr, &buf);
  Value u_val = Value(int64_t{42}).WithUnsigned();
  AppendMemcomparableValue(u_val, &buf);
  EncodeNullSafeJoinKeyInto(left.rows[0], {0, 1, 2, 3}, &buf);
  EXPECT_FALSE(buf.empty());

  ASSIGN_OR_ASSERT_FAIL(
      std::shared_ptr<ColumnarTable>, col_tbl,
      BuildColumnarTableFromRows(left_schema,
                                 std::span<const Row>(left.rows).first(64)));
  Value scratch;
  std::string ckey;
  EXPECT_TRUE(ColumnarHasNullOrNaN(col_tbl->chunks[0],
                                   std::span<const slot_t>{cols}, 0, &scratch));
  (void)ColumnarEncodeCompositeIntKey(
      col_tbl->chunks[0], std::span<const slot_t>{cols}, 1, nullptr);
  ColumnarEncodeJoinKeyInternal(col_tbl->chunks[0],
                                std::span<const slot_t>{str_cols}, 1, true,
                                nullptr, &scratch, &ckey);
  EXPECT_TRUE(TryColumnarEncodeJoinKeyNonNull(
      col_tbl->chunks[0], std::span<const slot_t>{str_cols}, 1, true, nullptr,
      &scratch, &ckey));
  EXPECT_FALSE(TryColumnarEncodeJoinKeyNonNull(
      col_tbl->chunks[0], std::span<const slot_t>{str_cols}, 0, true, nullptr,
      &scratch, &ckey));
  EXPECT_FALSE(ColumnarHashEstimateKeyTuple(col_tbl->chunks[0],
                                            std::span<const slot_t>{cols}, 0,
                                            &scratch)
                   .has_value());
  EXPECT_TRUE(ColumnarHashEstimateKeyTuple(col_tbl->chunks[0],
                                           std::span<const slot_t>{cols}, 1,
                                           &scratch)
                  .has_value());

  const Expression eq_cond = BinaryExpressionExp(
      ColumnValueExp(ColumnName("l", "id")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("r", "id")));
  const Expression full_cond = BinaryExpressionExp(
      eq_cond, BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("l", "d")),
                          BinaryOperation::kLessThan,
                          ConstantValueExp(Value(1000.0))));

  for (JoinType jt :
       {JoinType::kInner, JoinType::kLeft, JoinType::kRight, JoinType::kFull}) {
    SelectSource src;
    src.join_type = jt;
    src.join_condition = full_cond;
    auto joined = Join(ctx, clone_side(left_schema, left_rows),
                       clone_side(right_schema, right_rows), src, nullptr, {});
    ASSERT_TRUE(joined.HasValue()) << joined.GetStatus();
    EXPECT_GT(joined.Value().TotalRows(), 0U);
  }

  SelectSource flip_src;
  flip_src.join_type = JoinType::kInner;
  flip_src.join_condition = eq_cond;
  auto flipped =
      Join(ctx, clone_side(right_schema, right_rows),
           clone_side(left_schema, left_rows), flip_src, nullptr, {});
  ASSERT_TRUE(flipped.HasValue()) << flipped.GetStatus();
  EXPECT_GT(flipped.Value().TotalRows(), 0U);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST(ExecutorDetailDirectPart2Test,
     PartitionedAggregateTopKAndQuotientHeavyHitters) {
  using relational_detail::BuildKeyProjectionMap;
  using relational_detail::ColAggKind;
  using relational_detail::ColAggSpec;
  using relational_detail::ColGroupKeySpec;
  using relational_detail::ColKeyKind;
  using relational_detail::ColumnarOrderBinding;
  using relational_detail::ColumnarPredicateSet;
  using relational_detail::CompilePredicatesFromExpressions;
  using relational_detail::KeyProjectionMap;
  using relational_detail::OutputSlotBinding;
  using relational_detail::PartitionedColumnarAggRequest;
  using relational_detail::Relation;
  using relational_detail::partitioned_detail::
      TryRunKeyFiberUnorderedLimitAggregate;
  using relational_detail::partitioned_detail::
      TryRunQuotientBucketHeavyHittersTopK;

  const auto make_slot = [](OutputSlotBinding::Kind kind, size_t idx) {
    OutputSlotBinding b;
    b.kind = kind;
    b.index = idx;
    return b;
  };

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("partk_" + RandomString()));
  const Schema schema(
      "hits",
      {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64),
       Column("tag", ValueType::kVarChar), Column("w", ValueType::kDouble)});
  constexpr auto kMaxColumnarRows =
      static_cast<int64_t>(RowPage::kMaxColumnarRows);
  constexpr int64_t kRows = kMaxColumnarRows + 128;
  {
    TransactionContext w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, schema));
    for (int64_t r = 0; r < kRows; ++r) {
      const int64_t block_base = (r < kMaxColumnarRows) ? 0 : 1000;
      const int64_t k1 = block_base + (r % 32);
      const int64_t k2 = (r % 17);
      std::string tag = "t_" + std::to_string(r % 11);
      ASSERT_SUCCESS(tbl.Insert(w.txn_, Row({r == 0 ? Value() : Value(k1),
                                             Value(k2), Value(std::move(tag)),
                                             Value(r % 5 == 0 ? -1.0 : 2.0)}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "hits",
                                          /*write_checkpoint=*/false,
                                          /*refresh_statistics=*/false));
    ASSERT_SUCCESS(c.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(ro, "hits"));
  const auto tlcs = table.GetBackingTlcsStore();
  ASSERT_NE(tlcs, nullptr);
  ASSERT_GE(tlcs->BlockCount(), 2U);

  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget parallelism(&active, 3);

  const auto k1_exp = ColumnValueExp("k1");
  const auto tag_exp = ColumnValueExp("tag");
  const auto count_exp =
      AggregateExpressionExp(AggregationType::kCount, nullptr);
  const auto sum_exp =
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("w"));
  const Expression pred_exp =
      BinaryExpressionExp(ColumnValueExp("w"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(0.0)));
  const std::array<slot_t, 4> slots{0, 1, 2, 3};
  ColumnarPredicateSet preds;
  ASSERT_TRUE(CompilePredicatesFromExpressions({pred_exp}, {}, *tlcs, schema,
                                               slots, schema, &preds));

  {
    SelectStatement stmt;
    stmt.SetSelectList(
        {{"k1", k1_exp}, {"tag", tag_exp}, {"c", count_exp}, {"s", sum_exp}});
    stmt.SetGroupBy({k1_exp, tag_exp});
    stmt.SetOffset(1);
    stmt.SetLimit(5);
    std::vector<ColGroupKeySpec> ks(2);
    ks[0].kind = ColKeyKind::kColInt64;
    ks[0].full_col = 0;
    ks[0].original_expr_str = "k1";
    ks[1].kind = ColKeyKind::kColVarChar;
    ks[1].full_col = 2;
    ks[1].original_expr_str = "tag";
    std::vector<ColAggSpec> aggs(2);
    aggs[0].expr = &count_exp->AsAggregateExpression();
    aggs[0].kind = ColAggKind::kCountStar;
    aggs[1].expr = &sum_exp->AsAggregateExpression();
    aggs[1].kind = ColAggKind::kSumDouble;
    aggs[1].full_col = 3;
    const std::vector<OutputSlotBinding> emits{
        make_slot(OutputSlotBinding::Kind::kKey, 0),
        make_slot(OutputSlotBinding::Kind::kKey, 1),
        make_slot(OutputSlotBinding::Kind::kAgg, 0),
        make_slot(OutputSlotBinding::Kind::kAgg, 1)};
    const std::vector<uint32_t> blocks{0, 0, 0, 0, 0, 0, 0, 0, 1, 0};
    ASSIGN_OR_ASSERT_FAIL(KeyProjectionMap, km,
                          BuildKeyProjectionMap(*tlcs, blocks, ks));
    const PartitionedColumnarAggRequest req{
        .stmt = stmt,
        .tlcs = tlcs,
        .qualified_schema = schema,
        .table_schema = schema,
        .preds = preds,
        .candidate_blocks = blocks,
        .key_specs = ks,
        .agg_specs = aggs,
        .positional_having = {},
        .emit_bindings = emits,
        .order_bindings = {},
        .fold_cache_key = "",
        .scan_begin = std::chrono::steady_clock::now()};
    auto res = TryRunKeyFiberUnorderedLimitAggregate(req, km);
    ASSERT_TRUE(res.HasValue());
    const auto& res_opt = res.Value();
    if (!res_opt.has_value()) {
      FAIL();
    }
    EXPECT_EQ(res_opt->TotalRows(), 6U);
  }

  for (size_t mode = 0; mode < 3; ++mode) {
    SelectStatement stmt;
    stmt.SetLimit(5);
    std::vector<ColGroupKeySpec> ks;
    std::vector<OutputSlotBinding> emits;
    std::vector<uint32_t> blocks(mode == 2 ? 512 : 20, 0);
    blocks.back() = 1;
    const auto k2_exp = ColumnValueExp("k2");
    if (mode == 0) {
      stmt.SetSelectList({{"k1", k1_exp}, {"c", count_exp}});
      stmt.SetGroupBy({k1_exp});
      ks.resize(1);
      ks[0].kind = ColKeyKind::kColInt64;
      ks[0].full_col = 0;
      ks[0].original_expr_str = "k1";
      emits = {make_slot(OutputSlotBinding::Kind::kKey, 0),
               make_slot(OutputSlotBinding::Kind::kAgg, 0)};
    } else if (mode == 1) {
      stmt.SetSelectList({{"k1", k1_exp}, {"tag", tag_exp}, {"c", count_exp}});
      stmt.SetGroupBy({k1_exp, tag_exp});
      ks.resize(2);
      ks[0].kind = ColKeyKind::kColInt64;
      ks[0].full_col = 0;
      ks[0].original_expr_str = "k1";
      ks[1].kind = ColKeyKind::kColVarChar;
      ks[1].full_col = 2;
      ks[1].original_expr_str = "tag";
      emits = {make_slot(OutputSlotBinding::Kind::kKey, 0),
               make_slot(OutputSlotBinding::Kind::kKey, 1),
               make_slot(OutputSlotBinding::Kind::kAgg, 0)};
    } else {
      stmt.SetSelectList({{"k1", k1_exp}, {"k2", k2_exp}, {"c", count_exp}});
      stmt.SetGroupBy({k1_exp, k2_exp});
      ks.resize(2);
      ks[0].kind = ColKeyKind::kColInt64;
      ks[0].full_col = 0;
      ks[0].original_expr_str = "k1";
      ks[1].kind = ColKeyKind::kColInt64;
      ks[1].full_col = 1;
      ks[1].original_expr_str = "k2";
      emits = {make_slot(OutputSlotBinding::Kind::kKey, 0),
               make_slot(OutputSlotBinding::Kind::kKey, 1),
               make_slot(OutputSlotBinding::Kind::kAgg, 0)};
    }
    ColAggSpec count_spec;
    count_spec.expr = &count_exp->AsAggregateExpression();
    count_spec.kind = ColAggKind::kCountStar;
    const std::vector<ColAggSpec> aggs{count_spec};
    const std::vector<ColumnarOrderBinding> order_bindings{ColumnarOrderBinding{
        .binding = make_slot(OutputSlotBinding::Kind::kAgg, 0),
        .order = SortKeyOrder(false, false, Collation::kNone)}};
    ASSIGN_OR_ASSERT_FAIL(KeyProjectionMap, km,
                          BuildKeyProjectionMap(*tlcs, blocks, ks));
    const PartitionedColumnarAggRequest req{
        .stmt = stmt,
        .tlcs = tlcs,
        .qualified_schema = schema,
        .table_schema = schema,
        .preds = preds,
        .candidate_blocks = blocks,
        .key_specs = ks,
        .agg_specs = aggs,
        .positional_having = {},
        .emit_bindings = emits,
        .order_bindings = order_bindings,
        .fold_cache_key = "",
        .scan_begin = std::chrono::steady_clock::now()};
    auto res = TryRunQuotientBucketHeavyHittersTopK(req, km);
    ASSERT_TRUE(res.HasValue());
    const auto& res_opt = res.Value();
    if (!res_opt.has_value()) {
      FAIL();
    }
    EXPECT_EQ(res_opt->TotalRows(), 5U);
  }
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart2Test, OocWindowSetOpAndCteUnderTightBudget) {
  struct BudgetRestore {
    size_t prev{QueryMemoryBudget::Global().Limit()};
    BudgetRestore() = default;
    BudgetRestore(const BudgetRestore&) = delete;
    BudgetRestore& operator=(const BudgetRestore&) = delete;
    BudgetRestore(BudgetRestore&&) = delete;
    BudgetRestore& operator=(BudgetRestore&&) = delete;
    ~BudgetRestore() { QueryMemoryBudget::Global().ResetForTest(prev); }
  } restore_budget;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("oocw_" + RandomString()));
  SqlEngine engine(*db);
  {
    TransactionContext ctx = db->BeginContext();
    ExecSql(engine, ctx,
            "CREATE TABLE wt (id INT64, p INT64, v DOUBLE, s VARCHAR)");
    ExecSql(engine, ctx, "CREATE TABLE st (id INT64, k INT64, s VARCHAR)");
    std::string w_ins = "INSERT INTO wt VALUES ";
    std::string s_ins = "INSERT INTO st VALUES ";
    for (int64_t i = 0; i < 600; ++i) {
      if (i > 0) {
        w_ins += ", ";
        s_ins += ", ";
      }
      w_ins += "(" + std::to_string(i) + ", " + std::to_string(i % 25) + ", " +
               std::to_string(static_cast<double>(i % 40)) + ", 'str_" +
               std::to_string(i % 30) + "')";
      s_ins += "(" + std::to_string(i) + ", " + std::to_string(i % 50) +
               ", 'item_" + std::to_string(i % 35) + "')";
    }
    ExecSql(engine, ctx, w_ins);
    ExecSql(engine, ctx, s_ins);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  QueryMemoryBudget::Global().ResetForTest(16384);
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    for (std::string_view sql : {
             "SELECT id, p, ROW_NUMBER() OVER (PARTITION BY p ORDER BY id), "
             "RANK() OVER (PARTITION BY p ORDER BY v), "
             "DENSE_RANK() OVER (PARTITION BY p ORDER BY v), "
             "SUM(v) OVER (PARTITION BY p ORDER BY id ROWS BETWEEN 2 "
             "PRECEDING AND 1 FOLLOWING), "
             "LAG(v, 1, -1.0) OVER (PARTITION BY p ORDER BY id), "
             "FIRST_VALUE(s) OVER (PARTITION BY p ORDER BY id) "
             "FROM wt ORDER BY id LIMIT 25",
             "WITH RECURSIVE r AS ("
             "  SELECT 1 AS n, 'Alpha' AS label "
             "  UNION DISTINCT "
             "  SELECT n + 1, CASE WHEN MOD(n, 2) = 0 "
             "    THEN COLLATE('alpha', 'und:ci') ELSE 'BETA' END "
             "  FROM r WHERE n < 20"
             ") SELECT n, label FROM r ORDER BY n",
             "SELECT k, s FROM st WHERE id < 400 "
             "UNION DISTINCT SELECT p AS k, s FROM wt WHERE id >= 200",
             "SELECT k FROM st WHERE id < 450 "
             "INTERSECT DISTINCT SELECT p AS k FROM wt WHERE id < 300",
             "SELECT k FROM st WHERE id < 450 "
             "EXCEPT DISTINCT SELECT p AS k FROM wt WHERE id < 100",
         }) {
      ASSIGN_OR_ASSERT_FAIL(QueryResult, res, engine.Execute(ro, sql));
      auto rows = res.Collect();
      ASSERT_EQ(res.GetStatus(), Status::kSuccess) << sql;
      EXPECT_FALSE(rows.empty()) << sql;
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST(ExecutorDetailDirectPart2Test,
     UnorderedDictionaryAggregateEmitsColumnarAndFeedsScalar) {
  std::atomic<size_t> outstanding{1};
  ScopedQueryParallelismBudget par(&outstanding, 4);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("uhdict_" + RandomString()));
  SqlEngine engine(*db);
  {
    TransactionContext ctx = db->BeginContext();
    ExecSql(engine, ctx,
            "CREATE TABLE fact (id INT64 PRIMARY KEY, hi_key INT64, "
            "val1 INT64) USING LSTABLE");
    constexpr int64_t kGroups = 20000;
    constexpr int64_t kTotalRows = kGroups * 2;
    for (int64_t base = 0; base < kTotalRows; base += 4000) {
      std::string ins = "INSERT INTO fact VALUES ";
      const int64_t limit = std::min(kTotalRows, base + 4000);
      for (int64_t r = base; r < limit; ++r) {
        if (r > base) {
          ins += ',';
        }
        const int64_t k = r % kGroups;
        ins += "(" + std::to_string(r) + "," + std::to_string(k) + "," +
               std::to_string(k - 5000) + ")";
      }
      ExecSql(engine, ctx, ins);
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  auto outer_stmt = ParseSelectStmt(
      "SELECT COUNT(*) AS n_groups, SUM(s1) AS total_s1, MAX(c) AS max_c "
      "FROM (SELECT hi_key, COUNT(*) AS c, SUM(val1) AS s1 FROM fact "
      "GROUP BY hi_key) g");
  ASSERT_NE(outer_stmt, nullptr);
  RelationalExecutor outer_rel(ro, outer_stmt);
  std::vector<Row> outer_rows = DrainRelational(&outer_rel);
  ASSERT_EQ(outer_rel.GetStatus(), Status::kSuccess);

  ASSERT_EQ(outer_rows.size(), 1U);
  EXPECT_EQ(outer_rows[0][0].AsInt64(), 20000);
  EXPECT_EQ(outer_rows[0][1].AsInt64(), 199980000);
  EXPECT_EQ(outer_rows[0][2].AsInt64(), 2);

  ASSIGN_OR_ASSERT_FAIL(
      QueryResult, eng_res,
      engine.Execute(ro,
                     "SELECT COUNT(*) AS n_groups, SUM(s1) AS total_s1, "
                     "MAX(c) AS max_c FROM (SELECT hi_key, COUNT(*) AS c, "
                     "SUM(val1) AS s1 FROM fact GROUP BY hi_key) g"));
  auto eng_rows = eng_res.Collect();
  ASSERT_EQ(eng_res.GetStatus(), Status::kSuccess);
  ASSERT_EQ(eng_rows.size(), 1U);
  EXPECT_EQ(eng_rows[0][0].AsInt64(), 20000);
  EXPECT_EQ(eng_rows[0][1].AsInt64(), 199980000);
  EXPECT_EQ(eng_rows[0][2].AsInt64(), 2);

  auto inner_stmt = ParseSelectStmt(
      "SELECT hi_key, COUNT(*) AS c, SUM(val1) AS s1 FROM fact GROUP BY "
      "hi_key");
  ASSERT_NE(inner_stmt, nullptr);
  RelationalExecutor inner_rel(ro, inner_stmt);
  std::vector<Row> inner_rows = DrainRelational(&inner_rel);
  ASSERT_EQ(inner_rel.GetStatus(), Status::kSuccess);
  std::ranges::sort(inner_rows, [](const Row& a, const Row& b) {
    return a[0].AsInt64() < b[0].AsInt64();
  });
  ASSERT_EQ(inner_rows.size(), 20000U);
  for (int64_t k = 0; k < 20000; ++k) {
    EXPECT_EQ(inner_rows[static_cast<size_t>(k)][0].AsInt64(), k);
    EXPECT_EQ(inner_rows[static_cast<size_t>(k)][1].AsInt64(), 2);
    EXPECT_EQ(inner_rows[static_cast<size_t>(k)][2].AsInt64(), 2 * (k - 5000));
  }
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart2Test,
     ParallelCompactScalarSumInt64AndOverflowFallback) {
  std::atomic<size_t> outstanding{1};
  ScopedQueryParallelismBudget par(&outstanding, 4);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("pcsum_" + RandomString()));
  auto stmt = ParseSelectStmt("SELECT SUM(v), MAX(v), COUNT(*) FROM t");
  ASSERT_NE(stmt, nullptr);
  std::vector<const AggregateExpression*> aggs;
  for (const auto& item : stmt->SelectList()) {
    ASSERT_EQ(item.expression->Type(), TypeTag::kAggregateExp);
    aggs.push_back(&item.expression->AsAggregateExpression());
  }
  const Schema schema("t", {Column("v", ValueType::kInt64)});
  auto run_case = [&](const std::vector<Value>& vals, bool columnar,
                      std::optional<Row>* out_row,
                      size_t* out_parallel) -> Status {
    TransactionContext ro = db->BeginReadOnlyContext();
    relational_detail::ExecutionRuntime runtime;
    ro.set_execution_runtime(&runtime);
    relational_detail::Relation input(&runtime);
    input.schema = schema;
    if (columnar) {
      std::vector<Row> rows;
      rows.reserve(vals.size());
      for (const Value& v : vals) {
        rows.emplace_back(std::vector<Value>{v});
      }
      ASSIGN_OR_RETURN(
          std::shared_ptr<relational_detail::ColumnarTable>, tbl,
          relational_detail::BuildColumnarTableFromRows(schema, rows));
      input.SetColumnarTable(std::move(tbl), true);
    } else {
      input.rows.reserve(vals.size());
      for (const Value& v : vals) {
        input.rows.emplace_back(std::vector<Value>{v});
      }
      input.uniform_cell_types = true;
    }
    auto res =
        relational_detail::TryCompactRelationAggregate(ro, *stmt, input, aggs);
    if (!res.HasValue()) {
      Status st = res.GetStatus();
      RETURN_IF_FAIL(ro.PreCommit());
      return st;
    }
    EXPECT_TRUE(res.Value().has_value());
    *out_parallel = runtime.typed_parallel_aggregations;
    std::vector<Row> collected;
    RETURN_IF_FAIL(
        res.Value()->ForEachRow([&](const Row& r) { collected.push_back(r); }));
    EXPECT_EQ(collected.size(), 1U);
    if (!collected.empty()) {
      *out_row = std::move(collected[0]);
    }
    RETURN_IF_FAIL(ro.PreCommit());
    return Status::kSuccess;
  };

  constexpr size_t kRows = 40000;
  std::vector<Value> safe_vals;
  safe_vals.reserve(kRows);
  int64_t expected_safe_sum = 0;
  for (size_t i = 0; i < kRows; ++i) {
    if (i % 11 == 0) {
      safe_vals.emplace_back();
    } else {
      const int64_t x = (i % 3 == 0) ? -10 : 7;
      expected_safe_sum += x;
      safe_vals.emplace_back(x);
    }
  }
  std::vector<Value> cancel_overflow_vals(kRows, Value(int64_t{0}));
  cancel_overflow_vals[0] = Value(std::numeric_limits<int64_t>::max());
  cancel_overflow_vals[1] = Value(int64_t{1});
  cancel_overflow_vals[2] = Value(-std::numeric_limits<int64_t>::max());
  std::vector<Value> shard_overflow_vals(kRows, Value(int64_t{0}));
  shard_overflow_vals[0] = Value(std::numeric_limits<int64_t>::min());
  shard_overflow_vals[25000] = Value(std::numeric_limits<int64_t>::max());
  shard_overflow_vals[25001] = Value(std::numeric_limits<int64_t>::max());

  for (bool columnar : {false, true}) {
    std::optional<Row> row;
    size_t parallel_cnt = 0;
    EXPECT_EQ(run_case(safe_vals, columnar, &row, &parallel_cnt),
              Status::kSuccess);
    ASSERT_TRUE(row.has_value());
    EXPECT_EQ((*row)[0].AsInt64(), expected_safe_sum);
    EXPECT_EQ((*row)[1].AsInt64(), 7);
    EXPECT_EQ((*row)[2].AsInt64(), static_cast<int64_t>(kRows));
    EXPECT_GT(parallel_cnt, 0U);

    std::optional<Row> cancel_row;
    size_t cancel_parallel = 0;
    EXPECT_EQ(
        run_case(cancel_overflow_vals, columnar, &cancel_row, &cancel_parallel),
        Status::kIsInfinity);

    std::optional<Row> shard_row;
    size_t shard_parallel = 0;
    EXPECT_EQ(
        run_case(shard_overflow_vals, columnar, &shard_row, &shard_parallel),
        Status::kSuccess);
    ASSERT_TRUE(shard_row.has_value());
    EXPECT_EQ((*shard_row)[0].AsInt64(),
              std::numeric_limits<int64_t>::max() - 1);
    EXPECT_EQ((*shard_row)[1].AsInt64(), std::numeric_limits<int64_t>::max());
    EXPECT_EQ((*shard_row)[2].AsInt64(), static_cast<int64_t>(kRows));
  }
}

}  // namespace
}  // namespace tinylamb
