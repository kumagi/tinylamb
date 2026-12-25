/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <cfenv>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <initializer_list>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/join_kind.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/query_grant.hpp"
#include "common/random_string.hpp"
#include "common/runtime_filter.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/ooc/swc_buffer.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/pipeline/pipeline_p3b_test.hpp"
#include "executor/full_scan.hpp"
#include "executor/index_only_scan.hpp"
#include "executor/pipeline_lowering.hpp"
#include "executor/values.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/data_chunk.hpp"
#include "expression/exact_sum.hpp"
#include "expression/interval_expression.hpp"
#include "expression/jit_runtime.hpp"
#include "expression/named_expression.hpp"
#include "expression/scalar_utils.hpp"
#include "expression/stage_opt.hpp"
#include "expression/state_ir.hpp"
#include "expression/statement.hpp"
#include "expression/table_sample_spec.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/distinct_plan.hpp"
#include "plan/empty_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/limit_plan.hpp"
#include "plan/product_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/sample_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/topn_plan.hpp"
#include "plan/unnest_plan.hpp"
#include "plan/values_plan.hpp"
#include "plan/window_plan.hpp"
#include "query/sql_engine.hpp"
#include "table/tlcs_file.hpp"
#include "type/collation.hpp"
#include "type/interval.hpp"
#include "type/numeric.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {
using namespace pipeline_p3b_test;
using namespace pipeline_tile_test;

TEST(PipelineP3bTest, SqlEngineP3bOperatorsZeroLegacyAndBudgetInvariant) {
  const std::string prefix = "p3b_sql_" + RandomString();
  auto db_or = Database::Create(prefix);
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();

  {
    TransactionContext setup = db->BeginContext();
    SqlEngine eng(*db);
    ASSERT_TRUE(eng.Execute(setup,
                            "CREATE TABLE p3b_t (id INT64 PRIMARY KEY, g "
                            "INT64, k INT64, s STRING(64));")
                    .HasValue());
    ASSERT_TRUE(eng.Execute(setup,
                            "CREATE TABLE p3b_u (id INT64 PRIMARY KEY, g "
                            "INT64, k INT64, s STRING(64));")
                    .HasValue());
    ASSERT_TRUE(eng.Execute(setup, "CREATE INDEX idx_p3b_gk ON p3b_t (g, k);")
                    .HasValue());

    std::string ins_t = "INSERT INTO p3b_t VALUES ";
    std::string ins_u = "INSERT INTO p3b_u VALUES ";
    ins_t.reserve(120);
    ins_u.reserve(120);
    for (int i = 0; i < 120; ++i) {
      if (i > 0) {
        ins_t += ',';
        ins_u += ',';
      }
      const int g = i % 8;
      const int k = (i * 13) % 50;
      ins_t += "(" + std::to_string(i) + "," + std::to_string(g) + "," +
               std::to_string(k) + ",'row_" + std::to_string(i) + "')";
      ins_u += "(" + std::to_string(i + 60) + "," + std::to_string(g) + "," +
               std::to_string(k) + ",'u_" + std::to_string(i) + "')";
    }
    ASSERT_TRUE(eng.Execute(setup, ins_t + ";").HasValue());
    ASSERT_TRUE(eng.Execute(setup, ins_u + ";").HasValue());
    ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
  }

  const std::vector<std::string> queries = {
      // Window functions + ordering
      "SELECT id, ROW_NUMBER() OVER (PARTITION BY g ORDER BY k, id), "
      "SUM(k) OVER (ORDER BY k, id) FROM p3b_t ORDER BY id;",
      // Set operations: UNION / INTERSECT / EXCEPT / ALL
      "SELECT g, k FROM p3b_t UNION DISTINCT SELECT g, k FROM p3b_u "
      "ORDER BY g, k;",
      "SELECT g, k FROM p3b_t INTERSECT ALL SELECT g, k FROM p3b_u "
      "ORDER BY g, k;",
      "SELECT g, k FROM p3b_t EXCEPT DISTINCT SELECT g, k FROM p3b_u "
      "ORDER BY g, k;",
      // DISTINCT ON
      "SELECT DISTINCT ON (g) g, k, id FROM p3b_t ORDER BY g, k, id;",
      // Non-decomposable ordered ARRAY_AGG / STRING_AGG
      "SELECT g, ARRAY_AGG(k ORDER BY id), STRING_AGG(s, '|' ORDER BY id) "
      "FROM p3b_t GROUP BY g ORDER BY g;",
      // BandJoin / non-equi ProductPlan
      "SELECT a.id, b.id FROM p3b_t a LEFT JOIN p3b_u b "
      "ON a.id < b.id AND a.id + 2 >= b.id WHERE a.id < 25 ORDER BY a.id, "
      "b.id;",
      // Recursive CTE (UNION ALL + UNION DISTINCT)
      "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r "
      "WHERE n < 20) SELECT n FROM r ORDER BY n;",
      "WITH RECURSIVE r AS (SELECT 1 AS n UNION DISTINCT "
      "SELECT MOD(n, 7) + 1 FROM r) SELECT COUNT(*) FROM r;",
      // Correlated CROSS JOIN LATERAL (Apply)
      "SELECT a.id, b.mx FROM p3b_t a CROSS JOIN LATERAL "
      "(SELECT MAX(u.k) AS mx FROM p3b_u u WHERE u.g = a.g) b "
      "WHERE a.id < 30 ORDER BY a.id;",
      // MinMax / IndexSkipScan shapes
      "SELECT MIN(g), MAX(g) FROM p3b_t;",
  };

  auto run_all = [&](size_t op_budget, bool always_spill,
                     bool check_zero_legacy) {
    TestKnobsGuard guard(op_budget, always_spill);
    std::vector<std::vector<Row>> results;
    results.reserve(queries.size());
    TransactionContext ctx = db->BeginContext();
    SqlEngine eng(*db);
    for (const std::string& sql : queries) {
      StatusOr<Executor> exec_or = eng.Prepare(ctx, sql);
      EXPECT_TRUE(exec_or.HasValue()) << sql << " err=" << eng.LastError();
      if (!exec_or.HasValue()) {
        results.emplace_back();
        continue;
      }
      Executor exec = exec_or.MoveValue();
      std::vector<Row> rows = DrainExecutor(exec.get());
      EXPECT_EQ(exec->GetStatus().GetCode(), StatusCode::kSuccess) << sql;
      if (check_zero_legacy) {
        if (const auto* pe =
                dynamic_cast<const PipelineExecutor*>(exec.get())) {
          EXPECT_DOUBLE_EQ(pe->Metrics().legacy_source_ms, 0.0)
              << "Legacy fallback observed on SQL: " << sql << "\n"
              << pe->ExplainPipeline();
        }
      }
      results.push_back(std::move(rows));
    }
    EXPECT_EQ(Status::kSuccess, ctx.txn_.Abort());
    return results;
  };

  const auto oracle = run_all(/*op_budget=*/0, /*always_spill=*/false, true);
  const auto tight =
      run_all(/*op_budget=*/64ULL << 10, /*always_spill=*/false, true);
  const auto spilled = run_all(/*op_budget=*/64ULL << 10,
                               /*always_spill=*/true, true);

  ASSERT_EQ(tight.size(), oracle.size());
  ASSERT_EQ(spilled.size(), oracle.size());
  for (size_t i = 0; i < queries.size(); ++i) {
    EXPECT_EQ(tight[i], oracle[i]) << "G2 tight mismatch for: " << queries[i];
    EXPECT_EQ(spilled[i], oracle[i])
        << "G2 always-spill mismatch for: " << queries[i];
  }
}

TEST(PipelineP3bTest, OocRecursiveCteUnionDistinctSpillBoundaryKeepsRow) {
  // Regression: the UNION DISTINCT reached-set spills once `work_index`
  // outgrows `seen_budget`. The row that crosses the budget must be spilled
  // *before* it enters `reached_seg`; inserting it first wrote it into both
  // the spilled reached set and the candidate sorter, and the merge
  // anti-join then dropped it from the output and the next delta.
  // The keys here are integers; the collation-peer variant of the same spill
  // boundary relies on the comparator contract in ooc_join_cte_sources.cpp:
  // the sorter keys carry the static Collation::kNone, but SortKeyOrder::
  // Compare resolves the runtime collation from the operand tags, so the
  // spilled anti-join peer rule matches WorkTableIndex's EqualUnderCollation.
  const std::string prefix = "p3b_rcte_" + RandomString();
  auto db_or = Database::Create(prefix);
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();

  const std::string sql =
      "WITH RECURSIVE r AS (SELECT 1 AS n UNION DISTINCT "
      "SELECT n + 1 FROM r WHERE n < 900) SELECT n FROM r ORDER BY n;";

  auto run = [&](size_t op_budget) -> std::vector<Row> {
    TestKnobsGuard guard(op_budget);
    TransactionContext ctx = db->BeginContext();
    SqlEngine eng(*db);
    StatusOr<Executor> exec_or = eng.Prepare(ctx, sql);
    EXPECT_TRUE(exec_or.HasValue()) << eng.LastError();
    if (!exec_or.HasValue()) {
      EXPECT_EQ(Status::kSuccess, ctx.txn_.Abort());
      return {};
    }
    Executor exec = exec_or.MoveValue();
    std::vector<Row> rows = DrainExecutor(exec.get());
    EXPECT_EQ(exec->GetStatus().GetCode(), StatusCode::kSuccess);
    EXPECT_EQ(Status::kSuccess, ctx.txn_.Abort());
    return rows;
  };

  const auto oracle = run(size_t{64} << 20);
  ASSERT_EQ(oracle.size(), 900U);
  const auto tight = run(64ULL << 10);
  EXPECT_EQ(tight, oracle);
}

TEST(PipelineP3bTest, RecursiveCteSpilledRangeCanOverlapAgainAfterAppend) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3b_ranges_" + RandomString()));
  TestKnobsGuard guard(16ULL << 10, true);
  TransactionContext ctx = db->BeginContext();
  SqlEngine eng(*db);
  // Append two disjoint deltas, then revisit the first and last keys
  // alongside an unseen peer with the same leading key.
  const std::string sql =
      "WITH RECURSIVE r AS (SELECT 1 AS n, 0 AS v UNION DISTINCT "
      "SELECT n + 1, v FROM r WHERE n < 3 UNION DISTINCT "
      "SELECT 1, 0 FROM r WHERE n = 3 UNION DISTINCT "
      "SELECT 3, 1 FROM r WHERE n = 3) SELECT n, v FROM r ORDER BY n, v";

  auto result = eng.Execute(ctx, sql);
  ASSERT_TRUE(result.HasValue()) << eng.LastError();
  const auto rows = result.Value().Collect();

  ASSERT_EQ(result.Value().GetStatus(), Status::kSuccess);
  EXPECT_EQ(rows, (std::vector<Row>{
                      Row({Value(1), Value(0)}), Row({Value(2), Value(0)}),
                      Row({Value(3), Value(0)}), Row({Value(3), Value(1)})}));
  EXPECT_EQ(ctx.txn_.Abort(), Status::kSuccess);
}

TEST(PipelineP3bTest, MergeJoinUsesSortOrderForMixedTypes) {
  Schema input("input", {Column("k", ValueType::kVarChar)});
  Schema output("output", {Column("lk", ValueType::kVarChar),
                           Column("rk", ValueType::kVarChar)});
  OocSetOpInputStream left{
      .source = std::make_shared<RowVectorSource>(
          std::vector<Row>{Row({Value("a")}), Row({Value("b")})}),
      .operators = {},
      .schema = input};
  OocSetOpInputStream right{
      .source = std::make_shared<RowVectorSource>(
          std::vector<Row>{Row({Value(1.0)}), Row({Value("b")})}),
      .operators = {},
      .schema = input};
  auto join = std::make_shared<OocMergeJoinSource>(
      std::move(left), std::move(right), std::vector<slot_t>{0},
      std::vector<slot_t>{0}, JoinKind::kInner, 1, 1, Expression(),
      input + input, output);
  PipelineGraph graph;
  graph.output_schema = output;
  graph.stages.push_back(PipelineStage{.id = 0,
                                       .name = "join",
                                       .source = join,
                                       .operators = {},
                                       .sink = nullptr,
                                       .output_binding = nullptr});
  PipelineExecutor exec(nullptr, std::move(graph));
  const auto rows = DrainExecutor(&exec);
  ASSERT_EQ(exec.GetStatus().GetCode(), StatusCode::kSuccess);
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0], Row({Value("b"), Value("b")}));
}

TEST(PipelineP3bTest, OocMergeBandCrossJoinHandleOverflowRunsAndOuterModes) {
  TestKnobsGuard guard(64ULL << 10, /*always_spill=*/true);

  // 1. OocMergeJoinSource with large equal-key right run overflowing 64 KiB.
  {
    Schema lr_schema("lr", {Column("k", ValueType::kInt64),
                            Column("pad", ValueType::kVarChar)});
    Schema out_schema(
        "mj",
        {Column("lk", ValueType::kInt64), Column("lpad", ValueType::kVarChar),
         Column("rk", ValueType::kInt64), Column("rpad", ValueType::kVarChar)});
    const std::string pad(256, 'M');
    std::vector<Row> lrows{
        Row({Value(int64_t{1}), Value(std::string(pad))}),
        Row({Value(int64_t{2}), Value(std::string(pad))}),
        Row({Value(int64_t{2}), Value(std::string(pad))}),
        Row({Value(int64_t{5}), Value(std::string(pad))}),
    };
    std::vector<Row> rrows;
    rrows.reserve(401);
    for (int i = 0; i < 400; ++i) {
      rrows.push_back(Row({Value(int64_t{2}), Value(std::string(pad))}));
    }
    rrows.push_back(Row({Value(int64_t{9}), Value(std::string(pad))}));

    OocSetOpInputStream left{
        .source = std::make_shared<RowVectorSource>(std::move(lrows)),
        .operators = {},
        .schema = lr_schema};
    OocSetOpInputStream right{
        .source = std::make_shared<RowVectorSource>(std::move(rrows)),
        .operators = {},
        .schema = lr_schema};
    auto mj = std::make_shared<OocMergeJoinSource>(
        std::move(left), std::move(right), std::vector<slot_t>{0},
        std::vector<slot_t>{0}, JoinKind::kFullOuter, 2, 2, Expression(),
        lr_schema + lr_schema, out_schema);
    PipelineGraph g;
    g.output_schema = out_schema;
    g.stages.push_back(PipelineStage{.id = 0,
                                     .name = "MJ",
                                     .source = mj,
                                     .operators = {},
                                     .sink = nullptr,
                                     .output_binding = nullptr});
    PipelineExecutor exec(nullptr, std::move(g));
    std::vector<Row> out = DrainExecutor(&exec);
    ASSERT_EQ(exec.GetStatus().GetCode(), StatusCode::kSuccess);
    // 2 left key=2 * 400 right key=2 = 800 matches
    // + 2 unmatched left (k=1, k=5) + 1 unmatched right (k=9) = 803 rows.
    EXPECT_EQ(out.size(), 803U);
  }

  // 2. OocBandJoinSource kRightOuter & kFullOuter with AlwaysSpill.
  {
    Schema s("bj", {Column("k", ValueType::kInt64),
                    Column("pad", ValueType::kVarChar)});
    Schema out_s(
        "bj_out",
        {Column("lk", ValueType::kInt64), Column("lpad", ValueType::kVarChar),
         Column("rk", ValueType::kInt64), Column("rpad", ValueType::kVarChar)});
    const std::string pad(128, 'B');
    std::vector<Row> lrows{
        Row({Value(int64_t{1}), Value(std::string(pad))}),
        Row({Value(int64_t{4}), Value(std::string(pad))}),
        Row({Value(int64_t{10}), Value(std::string(pad))}),
    };
    std::vector<Row> rrows{
        Row({Value(int64_t{0}), Value(std::string(pad))}),
        Row({Value(int64_t{2}), Value(std::string(pad))}),
        Row({Value(int64_t{5}), Value(std::string(pad))}),
    };
    OocSetOpInputStream l_in{.source = std::make_shared<RowVectorSource>(lrows),
                             .operators = {},
                             .schema = s};
    OocSetOpInputStream r_in{.source = std::make_shared<RowVectorSource>(rrows),
                             .operators = {},
                             .schema = s};
    auto bj = std::make_shared<OocBandJoinSource>(
        std::move(l_in), std::move(r_in), 0, 0, BinaryOperation::kLessThan,
        Expression(), s + s, JoinKind::kFullOuter, 2, 2, out_s);
    PipelineGraph g;
    g.output_schema = out_s;
    g.stages.push_back(PipelineStage{.id = 0,
                                     .name = "BJ",
                                     .source = bj,
                                     .operators = {},
                                     .sink = nullptr,
                                     .output_binding = nullptr});
    PipelineExecutor exec(nullptr, std::move(g));
    std::vector<Row> out = DrainExecutor(&exec);
    ASSERT_EQ(exec.GetStatus().GetCode(), StatusCode::kSuccess);
    // Contract order: matched pairs left-major (right-key order inside one
    // left row), then unmatched left rows padded, then unmatched right rows
    // padded.
    EXPECT_EQ(
        out,
        (std::vector<Row>{
            Row({Value(int64_t{1}), Value(std::string(pad)), Value(int64_t{2}),
                 Value(std::string(pad))}),
            Row({Value(int64_t{1}), Value(std::string(pad)), Value(int64_t{5}),
                 Value(std::string(pad))}),
            Row({Value(int64_t{4}), Value(std::string(pad)), Value(int64_t{5}),
                 Value(std::string(pad))}),
            Row({Value(int64_t{10}), Value(std::string(pad)), Value(),
                 Value()}),
            Row({Value(), Value(), Value(int64_t{0}), Value(std::string(pad))}),
        }));
  }
}

TEST(PipelineP3bTest, JoinPairMatchesAstOnNullAndArithmeticErrors) {
  OocCrossJoinContext ctx;
  ctx.left_width = ctx.right_width = 1;
  ctx.combined_schema = Schema(
      "s", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  ctx.residual = BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kEquals,
      BinaryExpressionExp(ColumnValueExp("b"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(1))));
  ctx.BindResidual(ctx.residual);
  if (StageEvalEnabled()) ASSERT_TRUE(ctx.pair_predicate);
  BatchExpression::RowEvaluator ast(nullptr), bound(ctx.pair_predicate.get());
  const Row left({Value(4)});

  for (auto kind : {JoinKind::kInner, JoinKind::kLeftOuter}) {
    ctx.kind = kind;
    for (const auto& v : {Value(), Value(3), Value(4),
                          Value(std::numeric_limits<int64_t>::max())}) {
      const Row right({v});
      const auto expected = ctx.PairPasses(left, right, ast);
      const auto actual = ctx.PairPasses(left, right, bound);

      ASSERT_EQ(actual.HasValue(), expected.HasValue());
      if (expected.HasValue()) {
        EXPECT_EQ(actual.Value(), expected.Value());
      } else {
        EXPECT_EQ(actual.GetStatus(), expected.GetStatus());
      }
    }
  }
}

TEST(PipelineP3bTest, OocCrossJoinProbeEmitsLeftMajorOrder) {
  TestKnobsGuard guard(64ULL << 10, /*always_spill=*/true);
  const Schema ls("l", {Column("id", ValueType::kInt64)});
  const Schema rs("r", {Column("id", ValueType::kInt64)});
  const Schema out("j", {Column("lid", ValueType::kInt64),
                         Column("rid", ValueType::kInt64)});
  auto ctx = std::make_shared<OocCrossJoinContext>();
  ctx->kind = JoinKind::kInner;
  ctx->left_width = 1;
  ctx->right_width = 1;
  ctx->left_schema = ls;
  ctx->right_schema = rs;
  ctx->combined_schema = ls + rs;
  ctx->output_schema = out;
  ctx->budget_bytes = 64ULL << 10;

  auto build_done = std::make_shared<DeferredPipelineSource>("CrossBuildDone");
  PipelineGraph g;
  g.output_schema = out;
  g.stages.push_back(PipelineStage{
      .id = 0,
      .name = "Build",
      .source = std::make_shared<RowVectorSource>(std::vector<Row>{
          Row({Value(int64_t{10})}), Row({Value(int64_t{20})})}),
      .operators = {},
      .sink = std::make_shared<OocCrossJoinBuildSink>(ctx),
      .output_binding = build_done,
  });
  g.stages.push_back(PipelineStage{
      .id = 1,
      .name = "Probe",
      .source = std::make_shared<OocCrossJoinProbeSource>(
          ctx,
          OocSetOpInputStream{
              .source = std::make_shared<RowVectorSource>(std::vector<Row>{
                  Row({Value(int64_t{1})}), Row({Value(int64_t{2})})}),
              .operators = {},
              .schema = ls}),
      .operators = {},
      .sink = nullptr,
      .output_binding = nullptr,
  });
  PipelineExecutor exec(nullptr, std::move(g));
  const std::vector<Row> rows = DrainExecutor(&exec);
  EXPECT_EQ(exec.GetStatus().GetCode(), StatusCode::kSuccess);
  EXPECT_EQ(rows,
            (std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10})}),
                              Row({Value(int64_t{1}), Value(int64_t{20})}),
                              Row({Value(int64_t{2}), Value(int64_t{10})}),
                              Row({Value(int64_t{2}), Value(int64_t{20})})}));
}

TEST(PipelineP3bTest,
     WindowSkewSupportsCountifNullDynamicLagNthRangeAndPlanPolicy) {
  const std::string prefix = "p3b_win_audit_" + RandomString();
  auto db_or = Database::Create(prefix);
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();
  TransactionContext txn = db->BeginContext();

  Schema in_schema(
      "w", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("off", ValueType::kInt64), Column("cond", ValueType::kInt64),
            Column("pad", ValueType::kVarChar)});
  constexpr int kRows = 1600;
  std::vector<Row> input;
  input.reserve(kRows);
  const std::string pad(256, 'A');
  for (int i = 0; i < kRows; ++i) {
    const int64_t step = (i % 4) + 1;
    input.push_back(
        Row({Value(static_cast<int64_t>(i * 2)),
             Value(static_cast<int64_t>((i * 7) % 101)), Value(step),
             Value(),  // all-NULL cond for C1
             Value(std::string(pad))}));
  }

  std::vector<WindowOrderTerm> order_k{
      WindowOrderTerm{.expression = ColumnValueExp("k"),
                      .ascending = true,
                      .nulls_first = std::nullopt}};
  WindowFrameBound unb_prec{.type = WindowFrameBoundType::kUnboundedPreceding,
                            .offset = nullptr};
  WindowFrameBound unb_foll{.type = WindowFrameBoundType::kUnboundedFollowing,
                            .offset = nullptr};
  WindowFrameBound cur_row{.type = WindowFrameBoundType::kCurrentRow,
                           .offset = nullptr};
  WindowFrameBound two_prec{.type = WindowFrameBoundType::kOffsetPreceding,
                            .offset = ConstantValueExp(Value(int64_t{2}))};
  WindowFrameBound one_prec{.type = WindowFrameBoundType::kOffsetPreceding,
                            .offset = ConstantValueExp(Value(int64_t{1}))};
  WindowFrameBound five_prec{.type = WindowFrameBoundType::kOffsetPreceding,
                             .offset = ConstantValueExp(Value(int64_t{5}))};
  WindowFrameBound one_foll{.type = WindowFrameBoundType::kOffsetFollowing,
                            .offset = ConstantValueExp(Value(int64_t{1}))};
  WindowFrameBound four_foll{.type = WindowFrameBoundType::kOffsetFollowing,
                             .offset = ConstantValueExp(Value(int64_t{4}))};
  Expression one_plus_one = std::make_shared<BinaryExpression>(
      ConstantValueExp(Value(int64_t{1})), BinaryOperation::kAdd,
      ConstantValueExp(Value(int64_t{1})));

  std::vector<NamedExpression> outputs;
  outputs.emplace_back("cif_all",
                       MakeWindowCall("COUNTIF", {ColumnValueExp("cond")}, {}));
  outputs.emplace_back(
      "cif_empty",
      MakeWindowCall("COUNTIF", {ColumnValueExp("cond")}, order_k,
                     WindowFrameUnit::kRows, two_prec, one_prec, true));
  outputs.emplace_back(
      "lag_dyn", MakeWindowCall("LAG",
                                {ColumnValueExp("v"), ColumnValueExp("off"),
                                 ConstantValueExp(Value(int64_t{-1}))},
                                order_k));
  outputs.emplace_back("lead_const_expr",
                       MakeWindowCall("LEAD",
                                      {ColumnValueExp("v"), one_plus_one,
                                       ConstantValueExp(Value(int64_t{-9}))},
                                      order_k));
  outputs.emplace_back(
      "nth_dyn_rows",
      MakeWindowCall("NTH_VALUE", {ColumnValueExp("v"), ColumnValueExp("off")},
                     order_k, WindowFrameUnit::kRows, unb_prec, four_foll,
                     true));
  outputs.emplace_back(
      "range_sum",
      MakeWindowCall("SUM", {ColumnValueExp("v")}, order_k,
                     WindowFrameUnit::kRange, five_prec, cur_row, true));
  outputs.emplace_back(
      "range_max",
      MakeWindowCall("MAX", {ColumnValueExp("v")}, order_k,
                     WindowFrameUnit::kRange, five_prec, one_foll, true));
  outputs.emplace_back(
      "nth_dyn_range",
      MakeWindowCall("NTH_VALUE", {ColumnValueExp("v"), ColumnValueExp("off")},
                     order_k, WindowFrameUnit::kRange, five_prec, four_foll,
                     true));

  Schema out_schema =
      in_schema +
      Schema("wf_out", {Column("cif_all", ValueType::kInt64),
                        Column("cif_empty", ValueType::kInt64),
                        Column("lag_dyn", ValueType::kInt64),
                        Column("lead_const_expr", ValueType::kInt64),
                        Column("nth_dyn_rows", ValueType::kInt64),
                        Column("range_sum", ValueType::kInt64),
                        Column("range_max", ValueType::kInt64),
                        Column("nth_dyn_range", ValueType::kInt64)});

  std::vector<Row> expected;
  {
    TestKnobsGuard oracle_guard(size_t{64} << 20);
    auto sink = std::make_shared<OocWindowSink>(in_schema, out_schema, outputs,
                                                /*preserve_input_order=*/true,
                                                /*spill_capable_plan=*/true);
    Status st;
    expected = ExecuteSink(out_schema, input, sink, &st, nullptr, &txn);
    ASSERT_EQ(st.GetCode(), StatusCode::kSuccess) << st.GetMessage();
    ASSERT_EQ(expected.size(), static_cast<size_t>(kRows));
    EXPECT_FALSE(sink->Spilled());
    // C1: COUNTIF over all-NULL / empty frame must be 0, never NULL.
    EXPECT_EQ(expected[0][in_schema.ColumnCount()], Value(int64_t{0}));
    EXPECT_EQ(expected[0][in_schema.ColumnCount() + 1], Value(int64_t{0}));
  }

  {
    TestKnobsGuard tight_guard(96ULL << 10);
    auto sink = std::make_shared<OocWindowSink>(in_schema, out_schema, outputs,
                                                /*preserve_input_order=*/true,
                                                /*spill_capable_plan=*/true);
    Status st;
    std::vector<Row> actual =
        ExecuteSink(out_schema, input, sink, &st, nullptr, &txn);
    ASSERT_EQ(st.GetCode(), StatusCode::kSuccess) << st.GetMessage();
    EXPECT_TRUE(sink->Spilled());
    ASSERT_EQ(actual.size(), expected.size());
    for (size_t i = 0; i < expected.size(); ++i) {
      ASSERT_TRUE(RowsApproxEqual(expected[i], actual[i]))
          << "Mismatch at row " << i << ": expected=" << expected[i]
          << " actual=" << actual[i];
    }
  }

  // C8: GROUPS sliding frame on skewed partition evaluates identically to the
  // in-memory window evaluator instead of returning kNotImplemented (#38431).
  {
    std::vector<NamedExpression> grp_out;
    grp_out.emplace_back(
        "grp_sum",
        MakeWindowCall("SUM", {ColumnValueExp("v")}, order_k,
                       WindowFrameUnit::kGroups, two_prec, cur_row, true));
    Schema grp_schema =
        in_schema + Schema("g_out", {Column("grp_sum", ValueType::kInt64)});
    std::vector<Row> expected_grp;
    {
      TestKnobsGuard oracle_guard(size_t{64} << 20);
      auto oracle_sink = std::make_shared<OocWindowSink>(
          in_schema, grp_schema, grp_out, /*preserve_input_order=*/true,
          /*spill_capable_plan=*/true);
      Status st;
      expected_grp =
          ExecuteSink(grp_schema, input, oracle_sink, &st, nullptr, &txn);
      ASSERT_EQ(st.GetCode(), StatusCode::kSuccess) << st.GetMessage();
      EXPECT_FALSE(oracle_sink->Spilled());
    }

    TestKnobsGuard tight_guard(96ULL << 10);
    auto sink = std::make_shared<OocWindowSink>(in_schema, grp_schema, grp_out,
                                                /*preserve_input_order=*/true,
                                                /*spill_capable_plan=*/true);
    Status st;
    std::vector<Row> out =
        ExecuteSink(grp_schema, input, sink, &st, nullptr, &txn);
    ASSERT_EQ(st.GetCode(), StatusCode::kSuccess) << st.GetMessage();
    EXPECT_TRUE(sink->Spilled());
    ASSERT_EQ(out.size(), expected_grp.size());
    for (size_t i = 0; i < expected_grp.size(); ++i) {
      ASSERT_TRUE(RowsApproxEqual(expected_grp[i], out[i]))
          << "Mismatch at row " << i << ": expected=" << expected_grp[i]
          << " actual=" << out[i];
    }
  }

  // C7 & C10: Non-spill-capable plan forced by plan budget / tight B_op still
  // spills cleanly via ExternalSorter AND preserves input row order.
  {
    TestKnobsGuard large_op(size_t{64} << 20);
    std::vector<Row> rev_input = input;
    std::reverse(rev_input.begin(), rev_input.end());
    std::vector<NamedExpression> ord_out;
    ord_out.emplace_back("rn", MakeWindowCall("ROW_NUMBER", {}, order_k));
    Schema ord_schema =
        in_schema + Schema("ord_out", {Column("rn", ValueType::kInt64)});
    auto sink = std::make_shared<OocWindowSink>(
        in_schema, ord_schema, ord_out,
        /*preserve_input_order=*/false,
        /*spill_capable_plan=*/false,
        /*plan_memory_budget_bytes=*/64ULL << 10);
    Status st;
    std::vector<Row> actual =
        ExecuteSink(ord_schema, rev_input, sink, &st, nullptr, &txn);
    ASSERT_EQ(st.GetCode(), StatusCode::kSuccess) << st.GetMessage();
    EXPECT_TRUE(sink->Spilled());
    ASSERT_EQ(actual.size(), rev_input.size());
    for (size_t i = 0; i < rev_input.size(); ++i) {
      ASSERT_EQ(actual[i][0], rev_input[i][0])
          << "Input order not restored at row " << i;
    }
  }
  EXPECT_EQ(Status::kSuccess, txn.txn_.Abort());
}

namespace {

Status ConsumeSetOpChunk(OocSetOpCoordinator& coord, PipelineContext* ctx,
                         size_t source_idx, const DataChunk& chunk) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  RETURN_IF_FAIL(TileViewFromDataChunk(chunk, arena, &tile));
  return coord.ConsumeFromSource(ctx, source_idx, tile);
}

}  // namespace

TEST(PipelineP3bTest, SetGroupsMatchPackedKeysAcrossRowAndBatchInputs) {
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  OocSetOpCoordinator coord(SetOperationKind::kIntersectAll, schema,
                            {schema, schema});
  DataChunk left(schema), right(schema);
  for (int i = 0; i < 80; ++i) {
    left.Append(Row({Value(i), Value(i)}));
    right.Append(Row({Value(i), Value(i)}));
    right.Append(Row({Value(i), Value((int64_t{1} << 31) + i)}));
  }
  left.Append(Row({Value(0), Value()}));
  left.Append(Row({Value(1), Value(int64_t{1} << 31)}));
  right.Append(Row({Value(0), Value()}));
  right.Append(Row({Value(1), Value(int64_t{1} << 31)}));

  ASSERT_EQ(ConsumeSetOpChunk(coord, &ctx, 0, left), Status::kSuccess);
  ASSERT_EQ(ConsumeSetOpChunk(coord, &ctx, 1, right), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                        coord.Finalize(&ctx));
  ASSERT_EQ(source->Open(&ctx), Status::kSuccess);

  DataChunk out;
  size_t seen = 0;
  for (;;) {
    ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*source, &ctx, &out, 16));
    if (!got) break;
    for (size_t i = 0; i < out.Size(); ++i) {
      ASSERT_LT(seen, left.Size());
      EXPECT_EQ(out.RowAt(i), left.RowAt(seen++));
    }
  }
  EXPECT_EQ(seen, left.Size());
}

TEST(PipelineP3bTest, SetGroupsProbeSelectedAndConstantKeysBeforeCopying) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("d", ValueType::kDate)});
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  OocSetOpCoordinator coord(SetOperationKind::kIntersectAll, schema,
                            {schema, schema});
  const auto day = Value::DateFromDays(111);
  DataChunk input(schema);
  input.Append(Row({Value(int64_t{-1}), day}));
  input.Append(Row({Value(), day}));
  input.Append(Row({Value(int64_t{7}), day}));
  input.ColumnAt(1).SetConstant(day, 3);
  input.SetSelection(std::array<uint32_t, 5>{1, 2, 0, 2, 1});
  OocQueryMetrics metrics;

  {
    OocQueryScope scope(&metrics);
    ASSERT_EQ(ConsumeSetOpChunk(coord, &ctx, 0, input), Status::kSuccess);
    input.ColumnAt(0).SetUnsigned(true);
    ASSERT_EQ(ConsumeSetOpChunk(coord, &ctx, 1, input), Status::kSuccess);
  }
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                        coord.Finalize(&ctx));

  // -1 and UINT64_MAX share a bit pattern but belong to different groups.
  EXPECT_EQ(metrics.Snapshot().row_conversions, 4U);
  ASSERT_EQ(source->Open(&ctx), Status::kSuccess);
  DataChunk out;
  size_t nulls = 0, sevens = 0;
  for (;;) {
    ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*source, &ctx, &out, 2));
    if (!got) break;
    for (size_t i = 0; i < out.Size(); ++i) {
      const Row row = out.RowAt(i);
      EXPECT_EQ(row[1], day);
      if (row[0].IsNull())
        ++nulls;
      else {
        EXPECT_EQ(row[0], Value(int64_t{7}));
        ++sevens;
      }
    }
  }
  EXPECT_EQ(nulls, 2U);
  EXPECT_EQ(sevens, 2U);
}

TEST(PipelineP3bTest, DistinctPresenceTagsSurviveManySourcesAndSpill) {
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  constexpr size_t inputs = 128;
  DataChunk left, right, last;
  for (int i = 0; i < 128; ++i) left.Append(Row({Value(i)}));
  right.Append(Row({Value(0)}));
  last.Append(Row({Value(1)}));
  last.Append(Row({Value(128)}));

  for (auto op : {SetOperationKind::kUnion, SetOperationKind::kExcept}) {
    for (bool spill : {false, true}) {
      ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                            QueryMemoryCoordinator::Global().AcquireGrant(
                                size_t{4} << 20, size_t{64} << 10));
      PipelineContext ctx(nullptr, std::move(grant));
      OocSetOpCoordinator coord(op, schema,
                                std::vector<Schema>(inputs, schema));
      EXPECT_NE(ConsumeSetOpChunk(coord, &ctx, inputs, right),
                Status::kSuccess);
      ASSERT_EQ(ConsumeSetOpChunk(coord, &ctx, 0, left), Status::kSuccess);
      for (size_t i = 1; i + 1 < inputs; ++i)
        ASSERT_EQ(ConsumeSetOpChunk(coord, &ctx, i, right), Status::kSuccess);
      if (spill) ASSERT_EQ(coord.OnSpillRequested(&ctx), Status::kSuccess);
      ASSERT_EQ(ConsumeSetOpChunk(coord, &ctx, inputs - 1, last),
                Status::kSuccess);
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                            coord.Finalize(&ctx));

      ASSERT_EQ(source->Open(&ctx), Status::kSuccess);
      std::vector<int> seen(129);
      DataChunk out;
      for (;;) {
        ASSIGN_OR_ASSERT_FAIL(bool, got,
                              TestNextChunk(*source, &ctx, &out, 11));
        if (!got) break;
        for (size_t i = 0; i < out.Size(); ++i) {
          const auto key = out.RowAt(i)[0].value.int_value;
          ASSERT_GE(key, 0);
          ASSERT_LT(key, 129);
          ++seen[key];
        }
      }
      for (size_t i = 0; i < seen.size(); ++i)
        EXPECT_EQ(
            seen[i],
            (op == SetOperationKind::kUnion || (i >= 2 && i < 128)) ? 1 : 0);
    }
  }
}

TEST(PipelineP3bTest, SetProbeResizesAndCoercesMixedNumericBatches) {
  const Schema schema("t", {Column("id", ValueType::kInt64),
                            Column("value", ValueType::kDouble)});
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  OocSetOpCoordinator coord(SetOperationKind::kIntersectAll, schema,
                            {schema, schema});
  DataChunk left;
  DataChunk right;
  for (int i = 0; i < 1024; ++i) {
    left.Append(Row({Value(i), Value(i ? static_cast<double>(i) : -0.0)}));
    right.Append(Row({Value(1023 - i), Value(1023 - i)}));
  }

  ASSERT_EQ(ConsumeSetOpChunk(coord, &ctx, 0, left), Status::kSuccess);
  ASSERT_EQ(ConsumeSetOpChunk(coord, &ctx, 1, right), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                        coord.Finalize(&ctx));
  ASSERT_EQ(source->Open(&ctx), Status::kSuccess);

  size_t seen = 0;
  DataChunk out;
  for (;;) {
    ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*source, &ctx, &out, 33));
    if (!got) break;
    for (size_t i = 0; i < out.Size(); ++i) {
      ASSERT_LT(seen, left.Size());
      EXPECT_EQ(out.RowAt(i), left.RowAt(seen++));
    }
  }
  EXPECT_EQ(seen, left.Size());
}

TEST(PipelineP3bTest, SetCountsPreserveAllInputsThroughSpill) {
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  DataChunk input;
  for (int i = 0; i < 100; ++i) input.Append(Row({Value(i)}));
  for (size_t sources : {2U, 3U, 5U}) {
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    OocSetOpCoordinator coord(SetOperationKind::kIntersectAll, schema,
                              std::vector<Schema>(sources, schema));

    for (size_t i = 0; i < sources; ++i) {
      ASSERT_EQ(ConsumeSetOpChunk(coord, &ctx, i, input), Status::kSuccess);
      if (i + 1 != sources)
        ASSERT_EQ(ConsumeSetOpChunk(coord, &ctx, i, input), Status::kSuccess);
    }
    ASSERT_EQ(coord.OnSpillRequested(&ctx), Status::kSuccess);
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                          coord.Finalize(&ctx));
    ASSERT_EQ(source->Open(&ctx), Status::kSuccess);

    std::vector<int> counts(100);
    DataChunk out;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*source, &ctx, &out, 11));
      if (!got) break;
      for (size_t i = 0; i < out.Size(); ++i) {
        auto key = out.RowAt(i)[0].AsInt64();
        ASSERT_GE(key, 0);
        ASSERT_LT(key, 100);
        ++counts[key];
      }
    }
    EXPECT_EQ(counts, std::vector<int>(100, 1));
  }
}

TEST(PipelineP3bTest, SetGroupsRetainCountsAcrossSpillAndBatchBoundaries) {
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  DataChunk input;
  for (int i = 0; i < 64; ++i) input.Append(Row({Value(int64_t{42})}));
  for (const auto op :
       {SetOperationKind::kIntersect, SetOperationKind::kExcept,
        SetOperationKind::kIntersectAll, SetOperationKind::kExceptAll}) {
    for (const bool spill : {false, true}) {
      ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                            QueryMemoryCoordinator::Global().AcquireGrant(
                                size_t{4} << 20, size_t{64} << 10));
      PipelineContext ctx(nullptr, std::move(grant));
      OocSetOpCoordinator coord(op, schema, {schema, schema});
      ASSERT_EQ(ConsumeSetOpChunk(coord, &ctx, 0, input), Status::kSuccess);
      const size_t bytes = ctx.grant.UsedBytes();

      ASSERT_EQ(ConsumeSetOpChunk(coord, &ctx, 0, input), Status::kSuccess);
      EXPECT_EQ(ctx.grant.UsedBytes(), bytes);
      if (spill) ASSERT_EQ(coord.OnSpillRequested(&ctx), Status::kSuccess);
      ASSERT_EQ(ConsumeSetOpChunk(coord, &ctx, 1, input), Status::kSuccess);
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                            coord.Finalize(&ctx));

      ASSERT_EQ(source->Open(&ctx), Status::kSuccess);
      size_t count = 0;
      DataChunk out;
      for (;;) {
        ASSIGN_OR_ASSERT_FAIL(bool, got,
                              TestNextChunk(*source, &ctx, &out, 11));
        if (!got) break;
        count += out.Size();
        ASSERT_LE(count, 64U);
        EXPECT_EQ(out.RowAt(0), input.RowAt(0));
      }
      const size_t expected = op == SetOperationKind::kExcept      ? 0
                              : op == SetOperationKind::kIntersect ? 1
                                                                   : 64;
      EXPECT_EQ(count, expected);
    }
  }
}

TEST(PipelineP3bTest, UnionAllResolvesNullColumnsWithoutRebuildingPayload) {
  const Schema input("n", {Column("key", ValueType::kInt64),
                           Column("data", ValueType::kNull)});
  const Schema output("o", {Column("key", ValueType::kInt64),
                            Column("data", ValueType::kVarChar)});
  auto source = std::make_shared<RowVectorSource>(
      std::vector<Row>{Row({Value(1), Value()}), Row({Value(2), Value()})});
  OocConcatSource concat({{.source = source, .operators = {}, .schema = input},
                          {.source = std::make_shared<RowVectorSource>(
                               std::vector<Row>{Row({Value(3), Value("abc")})}),
                           .operators = {},
                           .schema = output}},
                         output);
  DataChunk batch;

  ASSERT_EQ(concat.Open(nullptr), Status::kSuccess);
  auto first = TestNextChunk(concat, nullptr, &batch, 2);
  ASSERT_TRUE(first.HasValue() && first.Value());
  ASSERT_EQ(batch.Size(), 2U);
  EXPECT_EQ(batch.ColumnAt(1).Type(), ValueType::kVarChar);
  EXPECT_EQ(batch.RowAt(0), Row({Value(1), Value()}));
  EXPECT_EQ(batch.RowAt(1), Row({Value(2), Value()}));

  auto second = TestNextChunk(concat, nullptr, &batch, 2);
  ASSERT_TRUE(second.HasValue() && second.Value());
  EXPECT_EQ(batch.RowAt(0), Row({Value(3), Value("abc")}));
}

TEST(PipelineP3bTest, SetOperationsAcceptEntirelyNullColumns) {
  const Schema schema("n", {Column("x", ValueType::kNull)});
  auto input_stream = [&] {
    return OocSetOpInputStream{.source = std::make_shared<RowVectorSource>(
                                   std::vector<Row>{Row({Value()})}),
                               .operators = {},
                               .schema = schema};
  };
  DataChunk output;
  OocConcatSource concat({input_stream(), input_stream()}, schema);
  ASSERT_EQ(concat.Open(nullptr), Status::kSuccess);
  for (int i = 0; i < 2; ++i) {
    auto next = TestNextChunk(concat, nullptr, &output, 1);
    ASSERT_TRUE(next.HasValue() && next.Value());
    ASSERT_EQ(output.Size(), 1U);
    EXPECT_TRUE(output.RowAt(0)[0].IsNull());
  }

  for (bool always_spill : {false, true}) {
    TestKnobsGuard guard(96ULL << 10, always_spill);
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    OocSetOpCoordinator coord(SetOperationKind::kIntersect, schema,
                              {schema, schema});
    DataChunk input;
    input.Append(Row({Value()}));
    ASSERT_EQ(ConsumeSetOpChunk(coord, &ctx, 0, input), Status::kSuccess);
    ASSERT_EQ(ConsumeSetOpChunk(coord, &ctx, 1, input), Status::kSuccess);
    auto source = coord.Finalize(&ctx);
    ASSERT_TRUE(source.HasValue()) << source.GetStatus();
    ASSERT_EQ(source.Value()->Open(&ctx), Status::kSuccess);
    auto next = TestNextChunk(*source.Value(), &ctx, &output, 2);
    ASSERT_TRUE(next.HasValue() && next.Value());
    ASSERT_EQ(output.Size(), 1U);
    EXPECT_TRUE(output.RowAt(0)[0].IsNull());
  }
}

TEST(PipelineP3bTest,
     DistinctPreserveOrderWithoutKeyColsAndSetOpTypeWideningGrant) {
  // D2: OocDistinctSink with preserve_input_order=true and key_cols={} must
  // ignore internal seq column when extracting partition keys during spill.
  {
    TestKnobsGuard guard(96ULL << 10, /*always_spill=*/true);
    Schema s("d", {Column("k", ValueType::kInt64),
                   Column("pad", ValueType::kVarChar)});
    std::vector<Row> rows;
    const std::string pad(128, 'D');
    rows.reserve(60);
    for (int i = 0; i < 60; ++i) {
      rows.push_back(Row({Value(int64_t{i % 5}), Value(std::string(pad))}));
    }
    auto sink = std::make_shared<OocDistinctSink>(
        s, std::vector<slot_t>{}, "Distinct", std::vector<Expression>{},
        /*preserve_input_order=*/true);
    Status st;
    std::vector<Row> out = ExecuteSink(s, std::move(rows), sink, &st);
    ASSERT_EQ(st.GetCode(), StatusCode::kSuccess) << st.GetMessage();
    ASSERT_EQ(out.size(), 5U);
    for (size_t i = 0; i < 5; ++i) {
      EXPECT_EQ(out[i][0], Value(static_cast<int64_t>(i)));
    }
  }

  // D1 & D3: OocSetOpCoordinator type widening INT64 -> DOUBLE *after* spill
  // re-partitions leaves consistently so UNION/INTERSECT deduce exact equality.
  {
    TestKnobsGuard guard(96ULL << 10, /*always_spill=*/true);
    Schema left_s("l", {Column("x", ValueType::kInt64)});
    Schema right_s("r", {Column("x", ValueType::kDouble)});
    Schema out_s("o", {Column("x", ValueType::kDouble)});
    std::vector<Row> lrows{Row({Value(int64_t{1})}), Row({Value(int64_t{2})})};
    std::vector<Row> rrows{Row({Value(1.0)}), Row({Value(3.0)})};

    auto coord = std::make_shared<OocSetOpCoordinator>(
        SetOperationKind::kIntersect, out_s,
        std::vector<Schema>{left_s, right_s});
    auto binding = std::make_shared<DeferredPipelineSource>("SetOut");
    auto lsrc = std::make_shared<RowVectorSource>(lrows);
    auto rsrc = std::make_shared<RowVectorSource>(rrows);
    PipelineGraph g;
    g.output_schema = out_s;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "L",
        .source = lsrc,
        .operators = {},
        .sink = std::make_shared<OocSetOpInputSink>(coord, 0, false, nullptr),
        .output_binding = nullptr,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "R",
        .source = rsrc,
        .operators = {},
        .sink = std::make_shared<OocSetOpInputSink>(coord, 1, true, nullptr),
        .output_binding = binding,
    });
    g.stages.push_back(PipelineStage{
        .id = 2,
        .name = "Root",
        .source = binding,
        .operators = {},
        .sink = nullptr,
        .output_binding = nullptr,
    });
    PipelineExecutor exec(nullptr, std::move(g));
    std::vector<Row> out = DrainExecutor(&exec);
    ASSERT_EQ(exec.GetStatus().GetCode(), StatusCode::kSuccess)
        << exec.GetStatus().GetMessage();
    EXPECT_EQ(out, (std::vector<Row>{Row({Value(1.0)})}));
  }

  // C2 & D3: Verify grant byte accounting (`UsedBytes > 0` during buffering,
  // `UsedBytes == 0` and `ActiveConsumerCount == 0` after source reaches EOF)
  // and UNION post-spill type widening deduplication (`1` vs `1.0` collapse).
  {
    ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
    // NOLINTNEXTLINE(cppcoreguidelines-special-member-functions) guard type is
    // non-copyable by design
    struct ResetGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
      explicit ResetGuard(ProcessMemoryBudget* b) : budget(b) {}
      ~ResetGuard() {
        budget->ResetTestKnobs();
        budget->ResetForTest(0);
      }
      ProcessMemoryBudget* budget;
    } mb_guard(&mb);
    mb.ResetForTest(64ULL << 20, 64ULL << 20, 64ULL << 20, false);
    mb.SetTestOpMemoryBytes(512ULL << 10);

    const std::string db_prefix = "p3b_grant_" + RandomString();
    auto db_or = Database::Create(db_prefix);
    ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
    auto db = db_or.MoveValue();
    TransactionContext txn = db->BeginContext();

    QueryMemoryCoordinator qmc(&mb);
    auto grant_or = qmc.AcquireGrant(4ULL << 20, 4ULL << 20);
    ASSERT_TRUE(grant_or.HasValue()) << grant_or.GetStatus();
    auto grant = grant_or.MoveValue();
    PipelineContext ctx(&txn, std::move(grant), 1);

    Schema s("w", {Column("k", ValueType::kInt64),
                   Column("pad", ValueType::kVarChar)});
    DataChunk chunk;
    chunk.Reserve(32);
    const std::string pad(2048, 'G');
    for (int i = 0; i < 32; ++i) {
      chunk.Append(Row({Value(int64_t{i}), Value(std::string(pad))}));
    }

    // Window sink holds buffered bytes in grant, releases on source EOF.
    std::vector<WindowOrderTerm> order_k{
        WindowOrderTerm{.expression = ColumnValueExp("k"),
                        .ascending = true,
                        .nulls_first = std::nullopt}};
    std::vector<NamedExpression> win_out;
    win_out.emplace_back("rn", MakeWindowCall("ROW_NUMBER", {}, order_k));
    Schema ws = s + Schema("wo", {Column("rn", ValueType::kInt64)});
    auto wsink = std::make_shared<OocWindowSink>(s, ws, win_out, false, true);
    ASSERT_EQ(wsink->Init(&ctx, 1), Status::kSuccess);
    ASSERT_EQ(TestConsumeChunk(*wsink, &ctx, 0, chunk), Status::kSuccess);
    EXPECT_GT(ctx.grant.UsedBytes(), 0U);
    EXPECT_EQ(ctx.grant.ActiveConsumerCount(), 1U);
    auto wsrc_or = wsink->Finalize(&ctx);
    ASSERT_TRUE(wsrc_or.HasValue()) << wsrc_or.GetStatus();
    auto wsrc = wsrc_or.MoveValue();
    ASSERT_EQ(wsrc->Open(&ctx), Status::kSuccess);
    DataChunk out_c;
    while (true) {
      auto more = TestNextChunk(*wsrc, &ctx, &out_c, kDefaultVectorSize);
      ASSERT_TRUE(more.HasValue()) << more.GetStatus();
      if (!more.Value()) {
        break;
      }
    }
    wsrc.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    EXPECT_EQ(ctx.grant.ActiveConsumerCount(), 0U);

    // OocSetOpCoordinator (UNION): holds grant bytes while buffering in-memory,
    // releases cleanly on EOF, and deduplicates post-spill widened INT64 vs
    // DOUBLE after crossing `in_mem_budget_`.
    Schema left_s("l", {Column("x", ValueType::kInt64),
                        Column("pad", ValueType::kVarChar)});
    Schema right_s("r", {Column("x", ValueType::kDouble),
                         Column("pad", ValueType::kVarChar)});
    Schema out_s("o", {Column("x", ValueType::kDouble),
                       Column("pad", ValueType::kVarChar)});
    const std::string sp(1024, 'U');
    DataChunk lc_small;
    lc_small.Reserve(2);
    lc_small.Append(Row({Value(int64_t{1}), Value(std::string(sp))}));
    lc_small.Append(Row({Value(int64_t{2}), Value(std::string(sp))}));

    DataChunk lc_spill;
    lc_spill.Reserve(400);
    for (int i = 0; i < 400; ++i) {
      lc_spill.Append(
          Row({Value(int64_t{(i % 2) + 1}), Value(std::string(sp))}));
    }
    DataChunk rc;
    rc.Reserve(2);
    rc.Append(Row({Value(1.0), Value(std::string(sp))}));
    rc.Append(Row({Value(3.0), Value(std::string(sp))}));

    auto coord = std::make_shared<OocSetOpCoordinator>(
        SetOperationKind::kUnion, out_s, std::vector<Schema>{left_s, right_s});
    ASSERT_EQ(ConsumeSetOpChunk(*coord, &ctx, 0, lc_small), Status::kSuccess);
    EXPECT_GT(ctx.grant.UsedBytes(), 0U);
    EXPECT_EQ(ctx.grant.ActiveConsumerCount(), 1U);
    ASSERT_EQ(ConsumeSetOpChunk(*coord, &ctx, 0, lc_spill), Status::kSuccess);
    ASSERT_EQ(ConsumeSetOpChunk(*coord, &ctx, 1, rc), Status::kSuccess);
    auto ssrc_or = coord->Finalize(&ctx);
    ASSERT_TRUE(ssrc_or.HasValue()) << ssrc_or.GetStatus();
    auto ssrc = ssrc_or.MoveValue();
    ASSERT_EQ(ssrc->Open(&ctx), Status::kSuccess);
    std::vector<double> vals;
    while (true) {
      auto more = TestNextChunk(*ssrc, &ctx, &out_c, kDefaultVectorSize);
      ASSERT_TRUE(more.HasValue()) << more.GetStatus();
      if (!more.Value()) {
        break;
      }
      for (size_t i = 0; i < out_c.Size(); ++i) {
        vals.push_back(out_c.RowAt(i)[0].AsDouble());
      }
    }
    ssrc.reset();
    std::sort(vals.begin(), vals.end());
    EXPECT_EQ(vals, (std::vector<double>{1.0, 2.0, 3.0}));
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    EXPECT_EQ(ctx.grant.ActiveConsumerCount(), 0U);
  }
}

// The band candidate range must be correct for every comparison, including
// when equal keys are present (lower_bound vs upper_bound) and when a left
// block contains NULL keys that never match.
TEST(PipelineP3bTest, OocBandJoinCandidatePruningMatchesEveryComparison) {
  TestKnobsGuard guard(64ULL << 10, /*always_spill=*/true);
  Schema s("bj", {Column("k", ValueType::kInt64)});
  Schema out_s("out", {Column("lk", ValueType::kInt64),
                       Column("rk", ValueType::kInt64)});
  const std::vector<int64_t> right_keys{0, 1, 2, 7, 7, 9};
  const auto make_rows = [](const std::vector<int64_t>& keys) {
    std::vector<Row> rows;
    rows.reserve(keys.size());
    for (int64_t k : keys) {
      rows.push_back(Row({Value(k)}));
    }
    return rows;
  };
  // Value() is NULL; the helper above cannot express it via int64_t, so build
  // the left rows explicitly.
  std::vector<Row> lrows{Row({Value()})};
  lrows.reserve(5);
  for (int64_t k : {int64_t{1}, int64_t{1}, int64_t{3}, int64_t{7}}) {
    lrows.push_back(Row({Value(k)}));
  }

  for (BinaryOperation op :
       {BinaryOperation::kLessThan, BinaryOperation::kLessThanEquals,
        BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals}) {
    size_t expected = 0;
    // The contract order is left-major: every pair of a left row precedes
    // the next left row's, and pairs inside one left row arrive in right-key
    // order (the right stream is already key-ordered).
    std::vector<Row> expected_rows;
    expected_rows.reserve(lrows.size() * right_keys.size());
    for (const auto& l : lrows) {
      if (l[0].IsNull()) {
        continue;
      }
      for (int64_t r : right_keys) {
        const int64_t lv = l[0].value.int_value;
        bool in_band = false;
        switch (op) {
          case BinaryOperation::kLessThan:
            in_band = (lv < r);
            break;
          case BinaryOperation::kLessThanEquals:
            in_band = (lv <= r);
            break;
          case BinaryOperation::kGreaterThan:
            in_band = (lv > r);
            break;
          case BinaryOperation::kGreaterThanEquals:
            in_band = (lv >= r);
            break;
          default:
            break;
        }
        expected += static_cast<size_t>(in_band);
        if (in_band) {
          expected_rows.push_back(Row({Value(lv), Value(r)}));
        }
      }
    }

    OocSetOpInputStream l_in{.source = std::make_shared<RowVectorSource>(lrows),
                             .operators = {},
                             .schema = s};
    OocSetOpInputStream r_in{
        .source = std::make_shared<RowVectorSource>(make_rows(right_keys)),
        .operators = {},
        .schema = s};
    auto bj = std::make_shared<OocBandJoinSource>(
        std::move(l_in), std::move(r_in), 0, 0, op, Expression(), s + s,
        JoinKind::kInner, 2, 2, out_s);
    PipelineGraph g;
    g.output_schema = out_s;
    g.stages.push_back(PipelineStage{.id = 0,
                                     .name = "BJ",
                                     .source = bj,
                                     .operators = {},
                                     .sink = nullptr,
                                     .output_binding = nullptr});
    PipelineExecutor exec(nullptr, std::move(g));
    const std::vector<Row> out = DrainExecutor(&exec);
    ASSERT_EQ(exec.GetStatus().GetCode(), StatusCode::kSuccess);
    EXPECT_EQ(out.size(), static_cast<size_t>(expected))
        << "op=" << static_cast<int>(op);
    EXPECT_EQ(out, expected_rows) << "op=" << static_cast<int>(op);
  }
}

TEST(PipelineP3bTest, MergeAppendCoercesKeysAndKeepsDuplicatesAcrossBatches) {
  const Schema ints("i", {Column("k", ValueType::kInt64)});
  const Schema doubles("d", {Column("k", ValueType::kDouble)});
  const auto k = ColumnValueExp("k");
  const auto input = [](const Schema& schema,
                        std::initializer_list<std::vector<Value>> groups) {
    std::vector<DataChunk> chunks;
    for (const auto& group : groups) {
      DataChunk chunk;
      chunk.Reset(schema, group.size());
      for (const Value& value : group) {
        chunk.Append(Row({value}), RowPosition());
      }
      chunks.push_back(std::move(chunk));
    }
    return MakeTestTileSource(std::move(chunks));
  };
  const auto filter = std::make_shared<FilterOp>(
      BinaryExpressionExp(k, BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(0))),
      ints);
  auto merge = std::make_shared<OocMergeAppendSource>(
      std::vector<OocSetOpInputStream>{
          {input(ints, {{Value(-1)}, {Value(2), Value(2)}, {Value(4)}}),
           {filter},
           ints},
          {input(doubles, {{Value(1.5)}, {Value(2.0), Value()}}), {}, doubles},
          {std::make_shared<EmptyPipelineSource>(), {}, doubles}},
      std::vector<OocSortSink::KeySpec>{
          {.expression = k, .ascending = true, .nulls_first = false}},
      doubles);
  PipelineGraph graph;
  graph.output_schema = doubles;
  graph.stages.push_back(PipelineStage{.id = 0,
                                       .name = "Root",
                                       .source = merge,
                                       .operators = {},
                                       .sink = nullptr,
                                       .output_binding = {}});
  PipelineExecutor executor(nullptr, std::move(graph));
  const std::vector<Row> expected{Row({Value(1.5)}), Row({Value(2.0)}),
                                  Row({Value(2.0)}), Row({Value(2.0)}),
                                  Row({Value(4.0)}), Row({Value()})};

  const auto rows = DrainExecutor(&executor);
  std::ostringstream explain;
  merge->Explain(explain, 2);

  EXPECT_EQ(executor.GetStatus(), Status::kSuccess);
  EXPECT_EQ(rows, expected);
  EXPECT_NE(explain.str().find("MergeAppend"), std::string::npos);
  EXPECT_NE(explain.str().find("Selection"), std::string::npos);
}

TEST(PipelineP3bTest, IncrementalSortMergesCollatedPeersAndDropsComputedKeys) {
  const TestKnobsGuard budget(64ULL << 10, true);
  const Schema schema(
      "t", {Column("g", ValueType::kVarChar), Column("x", ValueType::kInt64)});
  const auto a = Row({Value("a"), Value(2)});
  const auto upper_a = Row({Value("A"), Value(7)});
  const auto b = Row({Value("b"), Value(4)});
  const auto c = Row({Value("c"), Value(9)});
  const auto upper_c = Row({Value("C"), Value(12)});
  const auto d = Row({Value("d"), Value(1)});
  const auto x = ColumnValueExp("x");
  const auto negative_x = BinaryExpressionExp(ConstantValueExp(Value(0)),
                                              BinaryOperation::kSubtract, x);
  auto sort = std::make_shared<IncrementalSortSource>(
      std::make_shared<RowVectorSource>(
          std::vector<Row>{a, upper_a, b, c, upper_c, d}),
      std::vector<std::shared_ptr<PipelineOperator>>{}, schema,
      std::vector<OocSortSink::KeySpec>{
          {.expression = ColumnValueExp("g"),
           .ascending = true,
           .nulls_first = true,
           .collation = Collation::kCaseInsensitive}},
      std::vector<OocSortSink::KeySpec>{
          {.expression = negative_x, .ascending = true, .nulls_first = false}});
  PipelineGraph graph;
  graph.output_schema = schema;
  graph.stages.push_back(PipelineStage{.id = 0,
                                       .name = "Root",
                                       .source = sort,
                                       .operators = {},
                                       .sink = nullptr,
                                       .output_binding = {}});
  PipelineExecutor executor(nullptr, std::move(graph));

  const auto rows = DrainExecutor(&executor);
  std::ostringstream explain;
  sort->Explain(explain, 2);

  EXPECT_EQ(executor.GetStatus(), Status::kSuccess);
  EXPECT_EQ(rows, (std::vector<Row>{upper_a, a, b, upper_c, c, d}));
  EXPECT_NE(explain.str().find("singleton_runs=2"), std::string::npos);
}

TEST(PipelineP3bTest, MinMaxIndexSourceSkipsNullsAndReturnsNullForEmptyScan) {
  const Schema input_schema(
      "t", {Column("id", ValueType::kInt64), Column("n", ValueType::kInt64)});
  const Schema output_schema("out", {Column("n", ValueType::kInt64)});
  const auto filter = std::make_shared<FilterOp>(
      BinaryExpressionExp(ColumnValueExp("id"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(0))),
      input_schema);
  const std::vector<Row> rows{
      Row({Value(-1), Value(9)}), Row({Value(1), Value()}),
      Row({Value(2), Value(7)}), Row({Value(3), Value(4)})};

  for (const bool empty : {false, true}) {
    auto source = std::make_shared<MinMaxIndexSource>(
        std::make_shared<RowVectorSource>(empty ? std::vector<Row>() : rows),
        std::vector<std::shared_ptr<PipelineOperator>>{filter}, output_schema,
        1);
    PipelineGraph graph;
    graph.output_schema = output_schema;
    graph.stages.push_back(PipelineStage{.id = 0,
                                         .name = "Root",
                                         .source = source,
                                         .operators = {},
                                         .sink = nullptr,
                                         .output_binding = {}});
    PipelineExecutor executor(nullptr, std::move(graph));

    const auto output = DrainExecutor(&executor);
    std::ostringstream explain;
    source->Explain(explain, 2);

    EXPECT_EQ(executor.GetStatus(), Status::kSuccess);
    EXPECT_EQ(output, (std::vector<Row>{Row({empty ? Value() : Value(7)})}));
    EXPECT_NE(explain.str().find("MinMaxIndex limit=1"), std::string::npos);
  }

  auto oob_source = std::make_shared<MinMaxIndexSource>(
      std::make_shared<RowVectorSource>(rows),
      std::vector<std::shared_ptr<PipelineOperator>>{filter}, output_schema,
      /*value_slot=*/99);
  PipelineGraph oob_graph;
  oob_graph.output_schema = output_schema;
  oob_graph.stages.push_back(PipelineStage{.id = 0,
                                           .name = "Root",
                                           .source = oob_source,
                                           .operators = {},
                                           .sink = nullptr,
                                           .output_binding = {}});
  PipelineExecutor oob_exec(nullptr, std::move(oob_graph));

  EXPECT_TRUE(DrainExecutor(&oob_exec).empty());
  EXPECT_EQ(oob_exec.GetStatus(), Status::kCorrupt);
}

TEST(PipelineP3bTest, SpilledWindowAvgKeepsSignedNumeratorThroughCancellation) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("window_avg_" + RandomString()));
  auto reader = db->BeginReadOnlyContext();
  const Schema input(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("pad", ValueType::kVarChar)});
  const Schema output =
      input + Schema("w", {Column("avg_v", ValueType::kDouble)});
  constexpr int64_t kLarge = int64_t{1} << 53;
  const Value padding(std::string(384, 'w'));
  std::vector<Row> rows;
  for (int64_t k = 0; k < 384; ++k) {
    Value v;
    if (k == 1) v = Value(kLarge + 1);
    if (k == 2) v = Value(-kLarge);
    rows.emplace_back(Row({Value(k), v, padding}));
  }
  const std::vector<WindowOrderTerm> order{{.expression = ColumnValueExp("k"),
                                            .ascending = true,
                                            .nulls_first = std::nullopt}};
  const std::vector<NamedExpression> outputs{
      {"avg_v",
       MakeWindowCall(
           "AVG", {ColumnValueExp("v")}, order, WindowFrameUnit::kRows,
           {.type = WindowFrameBoundType::kUnboundedPreceding,
            .offset = nullptr},
           {.type = WindowFrameBoundType::kCurrentRow, .offset = nullptr},
           true)}};
  const TestKnobsGuard budget(32ULL << 10, true);
  auto sink =
      std::make_shared<OocWindowSink>(input, output, outputs, true, true);
  Status status;

  const auto actual =
      ExecuteSink(output, rows, sink, &status, nullptr, &reader);

  ASSERT_EQ(status, Status::kSuccess);
  EXPECT_TRUE(sink->Spilled());
  ASSERT_EQ(actual.size(), rows.size());
  EXPECT_TRUE(actual[0][3].IsNull());
  EXPECT_EQ(actual[1][3], Value(static_cast<double>(kLarge + 1)));
  for (size_t i = 2; i < actual.size(); ++i)
    EXPECT_EQ(actual[i][3], Value(0.5)) << i;
}

TEST(PipelineP3bTest, SlidingIntegerAvgAfterEvictionAndExclusion) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("avg_frame_" + RandomString()));
  auto reader = db->BeginReadOnlyContext();
  const Schema input(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("pad", ValueType::kVarChar)});
  const Schema output =
      input + Schema("w", {Column("avg_v", ValueType::kDouble)});
  constexpr int64_t large = int64_t{1} << 53;
  std::vector<Row> rows;
  const Value pad(std::string(384, 'w'));
  for (int64_t k = 0; k < 384; ++k) {
    Value v;
    if (k % 6 == 0) v = Value(INT64_MAX);
    if (k % 6 == 1) v = Value(large + 1);
    if (k % 6 == 2) v = Value(-large);
    if (k % 6 == 3) v = Value(7);
    rows.emplace_back(Row({Value(k), v, pad}));
  }
  const TestKnobsGuard budget(32ULL << 10, true);
  for (bool exclude : {false, true}) {
    SCOPED_TRACE(exclude);
    auto call = MakeWindowCall(
        "AVG", {ColumnValueExp("v")},
        {{.expression = ColumnValueExp("k"),
          .ascending = true,
          .nulls_first = std::nullopt}},
        WindowFrameUnit::kRows,
        {.type = WindowFrameBoundType::kOffsetPreceding,
         .offset = ConstantValueExp(Value(exclude ? 2 : 1))},
        {.type = WindowFrameBoundType::kCurrentRow, .offset = nullptr}, true);
    if (exclude)
      std::static_pointer_cast<WindowFunctionCallExpression>(call)->exclusion =
          WindowFrameExclusion::kCurrentRow;
    const std::vector<NamedExpression> outputs{{"avg_v", call}};
    auto sink =
        std::make_shared<OocWindowSink>(input, output, outputs, true, true);
    Status status;

    const auto actual =
        ExecuteSink(output, rows, sink, &status, nullptr, &reader);

    ASSERT_EQ(status, Status::kSuccess);
    EXPECT_TRUE(sink->Spilled());
    ASSERT_EQ(actual.size(), rows.size());
    if (exclude) EXPECT_TRUE(actual.front()[3].IsNull());
    for (size_t i = exclude; i < rows.size(); ++i) {
      switch ((i - exclude) % 6) {
        case 0:
          EXPECT_EQ(actual[i][3], Value(0x1p63)) << i;
          break;
        case 1:
          EXPECT_EQ(actual[i][3], Value(0x1.004p62)) << i;
          break;
        case 2:
          EXPECT_EQ(actual[i][3], Value(0.5)) << i;
          break;
        case 3:
          EXPECT_EQ(actual[i][3], Value((7 - large) / 2.0)) << i;
          break;
        case 4:
          EXPECT_EQ(actual[i][3], Value(7.0)) << i;
          break;
        case 5:
          EXPECT_TRUE(actual[i][3].IsNull()) << i;
          break;
      }
    }
  }
}

TEST(PipelineP3bTest, SpilledIntegerWindowsEvictAcrossWideFrames) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("integer_frames_" + RandomString()));
  auto reader = db->BeginReadOnlyContext();
  const Schema input(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("pad", ValueType::kVarChar)});
  const Schema output =
      input + Schema("w", {Column("total", ValueType::kInt64),
                           Column("mean", ValueType::kDouble)});
  const Value pad(std::string(384, 'w'));
  const std::array<Value, 4> cycle{Value(INT64_MAX), Value(INT64_MIN), Value(1),
                                   Value()};
  // Every four rows cancel exactly. Removing INT64_MIN must widen before
  // negation. A full 129-row frame cannot fit in the grant even without keys.
  const std::array<int64_t, 4> prefix{0, INT64_MAX, -1, 0};
  const auto present = [](size_t n) { return n - n / 4; };
  const auto v = ColumnValueExp("v");
  const std::vector<WindowOrderTerm> order{{.expression = ColumnValueExp("k"),
                                            .ascending = true,
                                            .nulls_first = std::nullopt}};
  const TestKnobsGuard budget(32ULL << 10, true);
  enum class Frame { kRows, kPeers, kSuffix };
  for (const auto frame : {Frame::kRows, Frame::kPeers, Frame::kSuffix}) {
    SCOPED_TRACE(static_cast<int>(frame));
    const bool peers = frame == Frame::kPeers;
    const bool suffix = frame == Frame::kSuffix;
    const auto unit = peers ? WindowFrameUnit::kRange : WindowFrameUnit::kRows;
    const WindowFrameBound start{
        .type = suffix ? WindowFrameBoundType::kOffsetFollowing
                       : WindowFrameBoundType::kOffsetPreceding,
        .offset = ConstantValueExp(Value(suffix  ? 1
                                         : peers ? 64
                                                 : 128))};
    const WindowFrameBound end{
        .type = suffix ? WindowFrameBoundType::kUnboundedFollowing
                       : WindowFrameBoundType::kCurrentRow,
        .offset = nullptr};
    const std::vector<NamedExpression> outputs{
        {"total", MakeWindowCall("SUM", {v}, order, unit, start, end, true)},
        {"mean", MakeWindowCall("AVG", {v}, order, unit, start, end, true)}};
    std::vector<Row> rows;
    for (int64_t i = 0; i < 384; ++i)
      rows.emplace_back(Row({Value(peers ? i / 2 : i), cycle[i % 4], pad}));
    auto sink =
        std::make_shared<OocWindowSink>(input, output, outputs, true, true);
    Status status;

    const auto actual =
        ExecuteSink(output, rows, sink, &status, nullptr, &reader);

    ASSERT_EQ(status, Status::kSuccess);
    EXPECT_TRUE(sink->Spilled());
    ASSERT_EQ(actual.size(), rows.size());
    for (size_t i = 0; i < rows.size(); ++i) {
      SCOPED_TRACE(i);
      const size_t hi = suffix ? rows.size() : peers ? (i / 2 + 1) * 2 : i + 1;
      const size_t width = peers ? 130 : 129;
      const size_t lo = suffix ? i + 1 : hi - std::min(hi, width);
      const size_t count = present(hi) - present(lo);
      if (!count) {
        EXPECT_TRUE(actual[i][3].IsNull());
        EXPECT_TRUE(actual[i][4].IsNull());
        continue;
      }
      const auto total = prefix[hi % 4] - prefix[lo % 4];
      EXPECT_EQ(actual[i][3], Value(total));
      ASSERT_EQ(actual[i][4].type, ValueType::kDouble);
      EXPECT_EQ(actual[i][4].AsDouble(),
                static_cast<double>(static_cast<long double>(total) / count));
    }
  }
}

TEST(PipelineP3bTest, SpilledIntegerWindowChecksLateMixedValuesBeforeEviction) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("mixed_frames_" + RandomString()));
  auto reader = db->BeginReadOnlyContext();
  const Schema input(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("pad", ValueType::kVarChar)});
  const Schema output =
      input + Schema("w", {Column("mean", ValueType::kDouble)});
  const Value pad(std::string(384, 'w'));
  std::vector<Row> rows;
  for (int64_t i = 0; i < 384; ++i)
    rows.emplace_back(
        Row({Value(i), i == 350 ? Value(-1).WithUnsigned() : Value(2), pad}));
  const std::vector<NamedExpression> outputs{
      {"mean", MakeWindowCall("AVG", {ColumnValueExp("v")},
                              {{.expression = ColumnValueExp("k"),
                                .ascending = true,
                                .nulls_first = std::nullopt}},
                              WindowFrameUnit::kRows,
                              {.type = WindowFrameBoundType::kOffsetPreceding,
                               .offset = ConstantValueExp(Value(1))},
                              {.type = WindowFrameBoundType::kCurrentRow,
                               .offset = nullptr},
                              true)}};
  const TestKnobsGuard budget(32ULL << 10, true);
  auto sink =
      std::make_shared<OocWindowSink>(input, output, outputs, true, true);
  Status status;

  const auto actual =
      ExecuteSink(output, rows, sink, &status, nullptr, &reader);

  ASSERT_EQ(status, Status::kSuccess);
  EXPECT_TRUE(sink->Spilled());
  ASSERT_EQ(actual.size(), rows.size());
  EXPECT_TRUE(actual[350][1].IsUnsigned());
  for (size_t i = 0; i < actual.size(); ++i)
    EXPECT_EQ(actual[i][3], Value(i == 350 || i == 351 ? 0x1p63 : 2.0)) << i;
}

TEST(PipelineP3bTest, SpilledIntegerSuffixSumChecksOverflowAfterRemoval) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("suffix_overflow_" + RandomString()));
  auto reader = db->BeginReadOnlyContext();
  const Schema input(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("pad", ValueType::kVarChar)});
  const Schema output =
      input + Schema("w", {Column("total", ValueType::kInt64)});
  const Value pad(std::string(384, 'w'));
  std::vector<Row> rows;
  for (int64_t i = 0; i < 384; ++i) {
    // The initial sum fits. The second suffix no longer includes -1.
    const Value v = i == 0   ? Value(-1)
                    : i == 1 ? Value(INT64_MAX)
                    : i == 2 ? Value(1)
                             : Value();
    rows.emplace_back(Row({Value(i), v, pad}));
  }
  const std::vector<NamedExpression> outputs{
      {"total",
       MakeWindowCall(
           "SUM", {ColumnValueExp("v")},
           {{.expression = ColumnValueExp("k"),
             .ascending = true,
             .nulls_first = std::nullopt}},
           WindowFrameUnit::kRows,
           {.type = WindowFrameBoundType::kCurrentRow, .offset = nullptr},
           {.type = WindowFrameBoundType::kUnboundedFollowing,
            .offset = nullptr},
           true)}};
  const TestKnobsGuard budget(32ULL << 10, true);
  auto sink =
      std::make_shared<OocWindowSink>(input, output, outputs, true, true);
  Status status;

  ExecuteSink(output, rows, sink, &status, nullptr, &reader);

  EXPECT_TRUE(sink->Spilled());
  EXPECT_EQ(status.GetCode(), StatusCode::kIsInfinity);
}

TEST(PipelineP3bTest, SpilledWindowKeepsEmptyAndClampedRowsFrames) {
  const std::string prefix = "p3b_window_rows_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  auto reader = db->BeginReadOnlyContext();
  const Schema input_schema("t", {Column("k", ValueType::kInt64),
                                  Column("pad", ValueType::kVarChar)});
  constexpr int64_t kRows = 384;
  const Value padding(std::string(384, 'w'));
  std::vector<Row> inputs;
  std::vector<Row> expected;
  std::vector<int64_t> suffix_xor(static_cast<size_t>(kRows + 1));
  for (int64_t i = kRows; i > 0; --i) {
    suffix_xor[static_cast<size_t>(i - 1)] =
        suffix_xor[static_cast<size_t>(i)] ^ (i - 1);
  }
  for (int64_t i = 0; i < kRows; ++i) {
    inputs.push_back(Row({Value(i), padding}));
    const int64_t prefix_count = std::max<int64_t>(0, i - 1);
    const int64_t through_following = std::min(i + 2, kRows - 1);
    const int64_t suffix_count = std::max<int64_t>(0, kRows - i - 2);
    expected.push_back(Row({
        Value(i),
        padding,
        Value(prefix_count),
        Value(through_following * (through_following + 1) / 2),
        Value(suffix_count),
        suffix_count == 0 ? Value()
                          : Value(suffix_xor[static_cast<size_t>(i + 2)]),
    }));
  }
  const auto k = ColumnValueExp("k");
  const std::vector<WindowOrderTerm> order{
      {.expression = k, .ascending = true, .nulls_first = std::nullopt}};
  const WindowFrameBound beginning{
      .type = WindowFrameBoundType::kUnboundedPreceding, .offset = nullptr};
  const WindowFrameBound end{.type = WindowFrameBoundType::kUnboundedFollowing,
                             .offset = nullptr};
  const WindowFrameBound preceding{
      .type = WindowFrameBoundType::kOffsetPreceding,
      .offset = ConstantValueExp(Value(2))};
  const WindowFrameBound following{
      .type = WindowFrameBoundType::kOffsetFollowing,
      .offset = ConstantValueExp(Value(2))};
  const std::vector<NamedExpression> outputs{
      {"prefix_count",
       MakeWindowCall("COUNT", {k}, order, WindowFrameUnit::kRows, beginning,
                      preceding, true)},
      {"prefix_sum", MakeWindowCall("SUM", {k}, order, WindowFrameUnit::kRows,
                                    beginning, following, true)},
      {"suffix_count",
       MakeWindowCall("COUNT", {k}, order, WindowFrameUnit::kRows, following,
                      end, true)},
      {"suffix_xor",
       MakeWindowCall("BIT_XOR", {k}, order, WindowFrameUnit::kRows, following,
                      end, true)},
  };
  const Schema output_schema =
      input_schema + Schema("w", {Column("prefix_count", ValueType::kInt64),
                                  Column("prefix_sum", ValueType::kInt64),
                                  Column("suffix_count", ValueType::kInt64),
                                  Column("suffix_xor", ValueType::kInt64)});
  const TestKnobsGuard budget(32ULL << 10, true);
  auto sink = std::make_shared<OocWindowSink>(input_schema, output_schema,
                                              outputs, true, true);
  Status status;

  const auto actual =
      ExecuteSink(output_schema, inputs, sink, &status, nullptr, &reader);

  ASSERT_EQ(status, Status::kSuccess);
  EXPECT_TRUE(sink->Spilled());
  ASSERT_EQ(actual.size(), expected.size());
  for (size_t i = 0; i < actual.size(); ++i) {
    ASSERT_EQ(actual[i], expected[i]) << "row " << i;
  }
}

TEST(PipelineP3bTest, SpilledWindowOwnsCallUntilSourceDestruction) {
  const TestKnobsGuard budget(32ULL << 10, true);
  auto db_or = Database::Create("window_owner_" + RandomString());
  ASSERT_TRUE(db_or.HasValue());
  auto db = db_or.MoveValue();
  auto txn = db->BeginContext();
  PipelineContext ctx(&txn, QueryMemoryGrant{}, 32ULL << 10, {});
  const Schema schema("t", {Column("n", ValueType::kInt64)});
  const Schema output = schema + Schema("o", {Column("rn", ValueType::kInt64)});
  Expression call = MakeWindowCall("ROW_NUMBER", {},
                                   {{.expression = ColumnValueExp("n"),
                                     .ascending = true,
                                     .nulls_first = std::nullopt}});
  std::weak_ptr<ExpressionBase> lifetime = call;
  auto sink = std::make_unique<OocWindowSink>(
      schema, output, std::vector<NamedExpression>{{"rn", std::move(call)}},
      false, true);
  DataChunk chunk;
  chunk.Reset(schema, 1024);
  for (int i = 0; i < 1024; ++i) chunk.Append(Row({Value(i)}));
  ASSERT_SUCCESS(sink->Init(&ctx, 1));
  ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, 0, chunk));

  auto result = sink->Finalize(&ctx);
  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto source = result.MoveValue();
  sink.reset();

  ASSERT_FALSE(lifetime.expired());
  ASSERT_SUCCESS(source->Open(&ctx));
  DataChunk batch;
  size_t count = 0;
  for (;;) {
    auto more = TestNextChunk(*source, &ctx, &batch, 73);
    ASSERT_TRUE(more.HasValue()) << more.GetStatus();
    if (!more.Value()) break;
    count += batch.Size();
  }
  EXPECT_EQ(count, 1024U);
  source.reset();
  EXPECT_TRUE(lifetime.expired());
  ASSERT_SUCCESS(txn.txn_.Abort());
}

TEST(PipelineP3bTest, WindowWithoutOutputsStreamsSpilledInputInSmallBatches) {
  const TestKnobsGuard budget(32ULL << 10, true);
  const Schema schema("t", {Column("n", ValueType::kInt64)});
  const std::vector<Row> expected{Row({Value(3)}), Row({Value()}),
                                  Row({Value(2)})};
  auto sink = std::make_shared<OocWindowSink>(
      schema, schema, std::vector<NamedExpression>{}, true, true);
  auto output = std::make_shared<DeferredPipelineSource>("WindowOut");
  PipelineGraph graph;
  graph.output_schema = schema;
  graph.stages.push_back(
      PipelineStage{.id = 0,
                    .name = "WindowInput",
                    .source = std::make_shared<RowVectorSource>(expected),
                    .operators = {},
                    .sink = sink,
                    .output_binding = output});
  graph.stages.push_back(PipelineStage{.id = 1,
                                       .name = "Root",
                                       .source = output,
                                       .operators = {},
                                       .sink = nullptr,
                                       .output_binding = nullptr});
  PipelineExecutor executor(nullptr, std::move(graph));
  std::vector<Row> actual;
  DataChunk batch;

  EXPECT_EQ(executor.NextBatch(&batch, 0), 0U);
  while (executor.NextBatch(&batch, 1) != 0) {
    ASSERT_EQ(batch.Size(), 1U);
    actual.push_back(batch.RowAt(0));
  }

  EXPECT_EQ(executor.GetStatus(), Status::kSuccess);
  EXPECT_TRUE(sink->Spilled());
  EXPECT_EQ(actual, expected);
}

// T3511: a null store is a misconfiguration and must fail Open loudly at
// the Status boundary instead of reporting success and silently yielding
// zero rows from NextBatch.
TEST(PipelineP3bTest, SpillableStoreSourceWithoutStoreFailsOpen) {
  SpillableStoreSource source(nullptr);
  const Status status = source.Open(nullptr);
  EXPECT_NE(status, Status::kSuccess);
  EXPECT_EQ(status.GetCode(), StatusCode::kInvalidArgument);
}

TEST(PipelineP3bTest, PullStreamChunkContinuesFilterAfterLimitExhausts) {
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  std::vector<Row> rows{Row({Value(int64_t{1})}), Row({Value(int64_t{2})}),
                        Row({Value(int64_t{4})}), Row({Value(int64_t{6})})};
  auto limit_op = std::make_shared<LimitOp>(3, 0, true);
  auto filter_op = std::make_shared<FilterOp>(
      BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{1}))),
      schema);
  auto merge = std::make_shared<OocMergeAppendSource>(
      std::vector<OocSetOpInputStream>{
          {std::make_shared<RowVectorSource>(rows),
           std::vector<std::shared_ptr<PipelineOperator>>{limit_op, filter_op},
           schema}},
      std::vector<OocSortSink::KeySpec>{{.expression = nullptr,
                                         .ascending = true,
                                         .nulls_first = std::nullopt,
                                         .collation = Collation::kNone,
                                         .column_slot = 0}},
      schema);
  PipelineGraph graph;
  graph.output_schema = schema;
  graph.stages.push_back(PipelineStage{.id = 0,
                                       .name = "Root",
                                       .source = merge,
                                       .operators = {},
                                       .sink = nullptr,
                                       .output_binding = nullptr});
  PipelineExecutor executor(nullptr, std::move(graph));

  std::vector<Row> out;
  DataChunk chunk;
  while (executor.NextBatch(&chunk, 2) > 0) {
    for (size_t i = 0; i < chunk.Size(); ++i) {
      out.push_back(chunk.RowAt(i));
    }
    chunk.Reset();
  }

  ASSERT_EQ(executor.GetStatus(), Status::kSuccess);
  EXPECT_EQ(out, (std::vector<Row>{Row({Value(int64_t{2})}),
                                   Row({Value(int64_t{4})})}));
}

TEST(PipelineP3bTest, SlidingMinMaxResetsOnEmptyPrecedingPrecedingFrames) {
  const Schema input_schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema output_schema(
      "w", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("mn", ValueType::kInt64), Column("mx", ValueType::kInt64)});
  const Expression k = ColumnValueExp("k");
  const Expression v = ColumnValueExp("v");
  const std::vector<WindowOrderTerm> order{
      WindowOrderTerm{.expression = k, .ascending = true}};
  const WindowFrameBound start{.type = WindowFrameBoundType::kOffsetPreceding,
                               .offset = ConstantValueExp(Value(int64_t{2}))};
  const WindowFrameBound end{.type = WindowFrameBoundType::kOffsetPreceding,
                             .offset = ConstantValueExp(Value(int64_t{1}))};
  const std::vector<NamedExpression> outputs{
      {"mn", MakeWindowCall("MIN", {v}, order, WindowFrameUnit::kRows, start,
                            end, true)},
      {"mx", MakeWindowCall("MAX", {v}, order, WindowFrameUnit::kRows, start,
                            end, true)},
  };
  const std::vector<Row> inputs{
      Row({Value(int64_t{1}), Value(int64_t{10})}),
      Row({Value(int64_t{2}), Value(int64_t{20})}),
      Row({Value(int64_t{3}), Value(int64_t{5})}),
      Row({Value(int64_t{4}), Value(int64_t{30})}),
  };
  auto db_or = Database::Create("p3b_win_minmax_" + RandomString());
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();
  TransactionContext txn = db->BeginContext();
  const TestKnobsGuard budget(32ULL << 10, true);
  auto sink = std::make_shared<OocWindowSink>(input_schema, output_schema,
                                              outputs, true, true);
  Status status;

  const auto actual =
      ExecuteSink(output_schema, inputs, sink, &status, nullptr, &txn);
  EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);

  ASSERT_EQ(status, Status::kSuccess);
  EXPECT_TRUE(sink->Spilled());
  ASSERT_EQ(actual.size(), 4U);
  EXPECT_TRUE(actual[0][2].IsNull());
  EXPECT_TRUE(actual[0][3].IsNull());
  EXPECT_EQ(actual[1][2], Value(int64_t{10}));
  EXPECT_EQ(actual[1][3], Value(int64_t{10}));
  EXPECT_EQ(actual[2][2], Value(int64_t{10}));
  EXPECT_EQ(actual[2][3], Value(int64_t{20}));
  EXPECT_EQ(actual[3][2], Value(int64_t{5}));
  EXPECT_EQ(actual[3][3], Value(int64_t{20}));
}

TEST(PipelineP3bTest,
     WindowSkewRejectsNumericRangeOnDateAndHandlesNthOverflow) {
  const Schema date_schema(
      "t", {Column("d", ValueType::kDate), Column("v", ValueType::kInt64)});
  const Schema date_out(
      "w", {Column("d", ValueType::kDate), Column("v", ValueType::kInt64),
            Column("s", ValueType::kInt64)});
  const Expression d = ColumnValueExp("d");
  const Expression v = ColumnValueExp("v");
  auto db_or = Database::Create("p3b_win_rng_" + RandomString());
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();
  TransactionContext txn = db->BeginContext();
  const TestKnobsGuard budget(32ULL << 10, true);
  auto date_sink = std::make_shared<OocWindowSink>(
      date_schema, date_out,
      std::vector<NamedExpression>{
          {"s",
           MakeWindowCall(
               "SUM", {v},
               {WindowOrderTerm{.expression = d, .ascending = true}},
               WindowFrameUnit::kRange,
               WindowFrameBound{.type = WindowFrameBoundType::kOffsetPreceding,
                                .offset = ConstantValueExp(Value(int64_t{1}))},
               WindowFrameBound{.type = WindowFrameBoundType::kCurrentRow,
                                .offset = nullptr},
               true)}},
      true, true);
  Status date_status;
  (void)ExecuteSink(date_out,
                    {Row({Value::DateFromDays(19000), Value(int64_t{10})})},
                    date_sink, &date_status, nullptr, &txn);
  EXPECT_EQ(date_status.GetCode(), StatusCode::kInvalidArgument);

  const Schema int_schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema nth_out(
      "w", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("nth", ValueType::kInt64)});
  const Expression k = ColumnValueExp("k");
  const int64_t max_i64 = std::numeric_limits<int64_t>::max();
  auto nth_sink = std::make_shared<OocWindowSink>(
      int_schema, nth_out,
      std::vector<NamedExpression>{
          {"nth",
           MakeWindowCall(
               "NTH_VALUE", {v, ConstantValueExp(Value(int64_t{2}))},
               {WindowOrderTerm{.expression = k, .ascending = true}},
               WindowFrameUnit::kRange,
               WindowFrameBound{.type = WindowFrameBoundType::kCurrentRow,
                                .offset = nullptr},
               WindowFrameBound{.type = WindowFrameBoundType::kOffsetFollowing,
                                .offset = ConstantValueExp(Value(max_i64))},
               true)}},
      true, true);
  Status nth_status;
  const auto nth_rows =
      ExecuteSink(nth_out,
                  {Row({Value(max_i64 - 1), Value(int64_t{11})}),
                   Row({Value(max_i64), Value(int64_t{22})})},
                  nth_sink, &nth_status, nullptr, &txn);
  EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);
  ASSERT_EQ(nth_status, Status::kSuccess);
  ASSERT_EQ(nth_rows.size(), 2U);
  EXPECT_EQ(nth_rows[0][2], Value(int64_t{22}));
  EXPECT_TRUE(nth_rows[1][2].IsNull());
}

TEST(PipelineP3bTest, OocMergeJoinRespectsCaseInsensitiveVarcharCollation) {
  const Schema ls("l", {Column("k", ValueType::kVarChar)});
  const Schema rs("r", {Column("k", ValueType::kVarChar)});
  const Schema out_schema("o", {Column("lk", ValueType::kVarChar),
                                Column("rk", ValueType::kVarChar)});
  auto join = std::make_shared<OocMergeJoinSource>(
      OocSetOpInputStream{
          .source = std::make_shared<RowVectorSource>(std::vector<Row>{
              Row({Value("alpha").WithCollation(2)}), Row({Value("beta")})}),
          .operators = {},
          .schema = ls},
      OocSetOpInputStream{
          .source = std::make_shared<RowVectorSource>(
              std::vector<Row>{Row({Value("ALPHA")}), Row({Value("gamma")})}),
          .operators = {},
          .schema = rs},
      std::vector<slot_t>{0}, std::vector<slot_t>{0}, JoinKind::kInner, 1, 1,
      Expression(), out_schema, out_schema);
  PipelineGraph graph;
  graph.output_schema = out_schema;
  graph.stages.push_back(PipelineStage{.id = 0,
                                       .name = "Root",
                                       .source = join,
                                       .operators = {},
                                       .sink = nullptr,
                                       .output_binding = nullptr});
  PipelineExecutor executor(nullptr, std::move(graph));

  const auto rows = DrainExecutor(&executor);

  ASSERT_EQ(executor.GetStatus(), Status::kSuccess);
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0].AsStringView(), "alpha");
  EXPECT_EQ(rows[0][1].AsStringView(), "ALPHA");
}

TEST(PipelineP3bTest, OocCrossJoinSingleModePadsNullsAndRejectsDuplicates) {
  const Schema side("s", {Column("k", ValueType::kInt64)});
  const Schema out_schema(
      "o", {Column("lk", ValueType::kInt64), Column("rk", ValueType::kInt64)});
  auto run_single = [&](std::vector<Row> left_rows, std::vector<Row> right_rows,
                        Status* status_out) -> std::vector<Row> {
    auto cctx = std::make_shared<OocCrossJoinContext>();
    cctx->kind = JoinKind::kSingle;
    cctx->left_width = 1;
    cctx->right_width = 1;
    cctx->left_schema = side;
    cctx->right_schema = side;
    cctx->combined_schema = out_schema;
    cctx->output_schema = out_schema;
    cctx->residual = BinaryExpressionExp(
        ColumnValueExp("lk"), BinaryOperation::kEquals, ColumnValueExp("rk"));
    auto build = std::make_shared<OocCrossJoinBuildSink>(cctx);
    auto binding = std::make_shared<DeferredPipelineSource>("BuildOut");
    auto probe = std::make_shared<OocCrossJoinProbeSource>(
        cctx, OocSetOpInputStream{.source = std::make_shared<RowVectorSource>(
                                      std::move(left_rows)),
                                  .operators = {},
                                  .schema = side});
    PipelineGraph graph;
    graph.output_schema = out_schema;
    graph.stages.push_back(PipelineStage{
        .id = 0,
        .name = "Build",
        .source = std::make_shared<RowVectorSource>(std::move(right_rows)),
        .operators = {},
        .sink = build,
        .output_binding = binding});
    graph.stages.push_back(PipelineStage{.id = 1,
                                         .name = "Probe",
                                         .source = probe,
                                         .operators = {},
                                         .sink = nullptr,
                                         .output_binding = nullptr});
    PipelineExecutor exec(nullptr, std::move(graph));
    auto res = DrainExecutor(&exec);
    *status_out = exec.GetStatus();
    return res;
  };

  Status ok_status;
  const auto ok_rows =
      run_single({Row({Value(int64_t{1})}), Row({Value(int64_t{2})})},
                 {Row({Value(int64_t{1})})}, &ok_status);
  ASSERT_EQ(ok_status, Status::kSuccess);
  ASSERT_EQ(ok_rows.size(), 2U);
  EXPECT_EQ(ok_rows[0], Row({Value(int64_t{1}), Value(int64_t{1})}));
  EXPECT_EQ(ok_rows[1], Row({Value(int64_t{2}), Value()}));

  Status err_status;
  (void)run_single({Row({Value(int64_t{1})})},
                   {Row({Value(int64_t{1})}), Row({Value(int64_t{1})})},
                   &err_status);
  EXPECT_EQ(err_status.GetCode(), StatusCode::kInvalidArgument);
}

TEST(PipelineP3bTest, AttachRuntimeFilterRejectsProjectedOrMultiStageGraph) {
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  auto filter_group = std::make_shared<RuntimeFilterGroup>();
  {
    PipelineGraph projected;
    projected.output_schema = Schema("p", {Column("b", ValueType::kInt64)});
    projected.stages.push_back(PipelineStage{
        .id = 0,
        .name = "Root",
        .source = std::make_shared<RowVectorSource>(std::vector<Row>{}),
        .operators = {std::make_shared<ProjectOp>(
            std::vector<NamedExpression>{{"b", ColumnValueExp("b")}}, schema)},
        .sink = nullptr,
        .output_binding = nullptr});
    PipelineExecutor exec(nullptr, std::move(projected));
    EXPECT_FALSE(exec.AttachRuntimeFilter(filter_group, 0, ValueType::kInt64));
  }
  {
    auto binding = std::make_shared<DeferredPipelineSource>("B");
    PipelineGraph multi;
    multi.output_schema = schema;
    multi.stages.push_back(PipelineStage{
        .id = 0,
        .name = "S0",
        .source = std::make_shared<RowVectorSource>(std::vector<Row>{}),
        .operators = {},
        .sink = std::make_shared<OocDistinctSink>(schema, std::vector<slot_t>{},
                                                  "Distinct"),
        .output_binding = binding});
    multi.stages.push_back(PipelineStage{.id = 1,
                                         .name = "Root",
                                         .source = binding,
                                         .operators = {},
                                         .sink = nullptr,
                                         .output_binding = nullptr});
    PipelineExecutor exec(nullptr, std::move(multi));
    EXPECT_FALSE(exec.AttachRuntimeFilter(filter_group, 0, ValueType::kInt64));
  }
}

class RecordingFilterSource final : public PipelineSource {
 public:
  StatusOr<bool> NextTile(PipelineContext* /*ctx*/, TileArena& /*arena*/,
                          TileView* out, size_t /*max_rows*/) override {
    out->Reset();
    return false;
  }
  bool AttachRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
      ValueType /*type*/) override {
    if (refuse == column) return false;
    if (column < domains.size()) domains[column] = group->DistinctKeys();
    ++single_attached;
    return true;
  }
  bool AttachCompositeRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& /*group*/,
      const std::vector<slot_t>& /*columns*/,
      const std::vector<ValueType>& /*types*/,
      const std::vector<bool>& /*case_insensitive*/) override {
    ++composite_attached;
    return true;
  }
  [[nodiscard]] std::string Describe() const override {
    return "RecordingFilterSource";
  }
  std::optional<slot_t> refuse;
  std::array<size_t, 2> domains{};
  size_t single_attached{0};
  size_t composite_attached{0};
};

TEST(PipelineP3bTest, CompositeFilterUsesPublishedComponentCardinality) {
  constexpr auto limit = StringRuntimeFilterBuilder::kMaxExactStringKeys;
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  struct Case {
    size_t a, b;
    std::optional<slot_t> refuse;
    bool composite;
  };
  for (size_t dop : {1U, 2U}) {
    for (const auto& [a, b, refuse, composite] :
         {Case{limit, 2, {}, true}, Case{limit + 1, 2, {}, false},
          Case{2, limit + 1, {}, false}, Case{2, 3, {}, true},
          Case{limit + 1, 2, 1, true}, Case{2, limit + 1, 1, true}}) {
      SCOPED_TRACE(dop);
      SCOPED_TRACE(a);
      SCOPED_TRACE(b);
      SCOPED_TRACE(refuse.has_value());
      auto target = std::make_shared<RecordingFilterSource>();
      target->refuse = refuse;
      OocHashJoinSpec spec;
      spec.left_schema = spec.right_schema = schema;
      spec.left_cols = spec.right_cols = {0, 1};
      spec.dynamic_filter = true;
      spec.runtime_filter_bindings = {{0, 0, ValueType::kInt64, target},
                                      {1, 1, ValueType::kInt64, target}};
      PipelineContext ctx(nullptr, QueryMemoryGrant{}, dop);
      auto join = std::make_shared<OocHashJoinContext>(spec);
      OocHashBuildSink build(join);
      ASSERT_SUCCESS(build.Init(&ctx, dop));

      for (size_t w = 0; w < dop; ++w) {
        DataChunk input(schema);
        for (size_t i = w; i < limit + 2; i += dop) {
          input.Append(Row({Value(static_cast<int64_t>(i % a)),
                            Value(static_cast<int64_t>(i % b))}));
        }
        ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, w, input));
      }
      ASSERT_SUCCESS(build.Combine(&ctx));
      ASSERT_TRUE(build.Finalize(&ctx).HasValue());

      ASSERT_FALSE(join->spilled);
      EXPECT_EQ(target->single_attached, refuse ? 1U : 2U);
      EXPECT_EQ(target->domains[0], a);
      EXPECT_EQ(target->domains[1], refuse ? 0U : b);
      EXPECT_EQ(target->composite_attached, composite ? 1U : 0U);
    }
  }
}

TEST(PipelineP3bTest,
     AttachRuntimeFilterBlocksLimitOffsetDistinctAndCustomOps) {
  class CustomOpaqueOp final : public PipelineOperator {
   public:
    Status ProcessTile(PipelineContext* /*ctx*/, const TileView& input,
                       TileArena& /*arena*/, TileView* output,
                       bool* /*exhausted*/) override {
      *output = input;
      return Status::kSuccess;
    }
    [[nodiscard]] std::string Describe() const override {
      return "CustomOpaque";
    }
  };

  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  auto filter_group = std::make_shared<RuntimeFilterGroup>();
  auto make_exec = [&](std::shared_ptr<RecordingFilterSource>* src_out,
                       std::vector<std::shared_ptr<PipelineOperator>> ops) {
    auto src = std::make_shared<RecordingFilterSource>();
    *src_out = src;
    PipelineGraph g;
    g.output_schema = schema;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "Root",
        .source = std::move(src),
        .operators = std::move(ops),
        .sink = nullptr,
        .output_binding = nullptr,
    });
    return std::make_unique<PipelineExecutor>(nullptr, std::move(g));
  };

  // Slot- and row-independent operators (FilterOp, RenameOp) allow pushdown.
  {
    std::shared_ptr<RecordingFilterSource> src;
    auto exec =
        make_exec(&src, {std::make_shared<FilterOp>(
                             BinaryExpressionExp(ColumnValueExp("a"),
                                                 BinaryOperation::kGreaterThan,
                                                 ConstantValueExp(Value(0))),
                             schema),
                         std::make_shared<RenameOp>("t", "t_alias")});

    EXPECT_TRUE(exec->AttachRuntimeFilter(filter_group, 0, ValueType::kInt64));
    EXPECT_TRUE(exec->AttachCompositeRuntimeFilter(
        filter_group, {0, 1}, {ValueType::kInt64, ValueType::kInt64},
        {false, false}));
    EXPECT_EQ(src->single_attached, 1U);
    EXPECT_EQ(src->composite_attached, 1U);
  }

  // LimitOp (LIMIT / OFFSET / LIMIT+OFFSET), AdjacentDistinctOp,
  // and unknown custom operators must block pushdown.
  const std::vector<std::shared_ptr<PipelineOperator>> blocking_ops = {
      std::make_shared<LimitOp>(10, 0, true),
      std::make_shared<LimitOp>(0, 5, false),
      std::make_shared<LimitOp>(10, 5, true),
      std::make_shared<AdjacentDistinctOp>(),
      std::make_shared<ProjectOp>(
          std::vector<NamedExpression>{{"a", ColumnValueExp("a")}}, schema),
      std::make_shared<CustomOpaqueOp>(),
  };
  for (const auto& op : blocking_ops) {
    std::shared_ptr<RecordingFilterSource> src;
    auto exec = make_exec(&src, {op});

    EXPECT_FALSE(exec->AttachRuntimeFilter(filter_group, 0, ValueType::kInt64))
        << "Single RF pushed past " << op->Describe();
    EXPECT_FALSE(exec->AttachCompositeRuntimeFilter(
        filter_group, {0, 1}, {ValueType::kInt64, ValueType::kInt64},
        {false, false}))
        << "Composite RF pushed past " << op->Describe();
    EXPECT_EQ(src->single_attached, 0U);
    EXPECT_EQ(src->composite_attached, 0U);
  }
}

TEST(PipelineP3bTest, HashJoinDynamicFilterDoesNotPushBelowLimitOp) {
  const std::string db_name = "pipe09_limit_rf_" + RandomString();
  auto db = Database::Create(db_name).MoveValue();
  const Schema t_schema("t", {Column("id", ValueType::kInt64)});
  const Schema d_schema("d", {Column("id", ValueType::kInt64)});
  {
    auto ctx = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(ctx, t_schema).HasValue());
    ASSERT_TRUE(db->CreateTable(ctx, d_schema).HasValue());
    Table t = db->GetTable(ctx, "t").MoveValue();
    Table d = db->GetTable(ctx, "d").MoveValue();
    for (int64_t i = 0; i < 100; ++i) {
      ASSERT_TRUE(t.Insert(ctx.txn_, Row({Value(i)})).HasValue());
    }
    for (int64_t k : {5, 50, 60}) {
      ASSERT_TRUE(d.Insert(ctx.txn_, Row({Value(k)})).HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  auto rctx = db->BeginReadOnlyContext();
  Table t = db->GetTable(rctx, "t").MoveValue();
  Table d = db->GetTable(rctx, "d").MoveValue();
  PipelineGraph limited_probe_graph;
  limited_probe_graph.output_schema = t_schema;
  limited_probe_graph.stages.push_back(PipelineStage{
      .id = 0,
      .name = "LimitedProbe",
      .source = std::make_shared<StreamingExecutorSource>(
          std::make_shared<FullScan>(rctx.txn_, t), "FullScan(t)"),
      .operators = {std::make_shared<LimitOp>(10, 0, true)},
      .sink = nullptr,
      .output_binding = nullptr,
  });
  Executor probe_exec =
      std::make_shared<PipelineExecutor>(&rctx, std::move(limited_probe_graph));
  auto probe_src = std::make_shared<StreamingExecutorSource>(
      std::move(probe_exec), "LimitedProbePipeline");
  OocHashJoinSpec spec;
  spec.left_cols = {slot_t{0}};
  spec.right_cols = {slot_t{0}};
  spec.left_schema = d_schema;
  spec.right_schema = t_schema;
  spec.kind = JoinKind::kInner;
  spec.build_left = true;
  spec.dynamic_filter = true;
  spec.runtime_filter_probe_target = probe_src;
  spec.runtime_filter_probe_col = 0;
  spec.runtime_filter_probe_type = ValueType::kInt64;
  auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
  auto build_sink = std::make_shared<OocHashBuildSink>(jctx, "HashBuildLeft");

  PipelineGraph join_graph;
  join_graph.output_schema = d_schema + t_schema;
  join_graph.stages.push_back(PipelineStage{
      .id = 0,
      .name = "HashBuildLeft",
      .source = std::make_shared<StreamingExecutorSource>(
          std::make_shared<FullScan>(rctx.txn_, d), "FullScan(d)"),
      .operators = {},
      .sink = std::move(build_sink),
      .output_binding = nullptr,
  });
  join_graph.stages.push_back(PipelineStage{
      .id = 1,
      .name = "HashJoin",
      .source = std::make_shared<OocAdaptiveHashProbeSource>(
          std::move(jctx), std::move(probe_src),
          std::vector<std::shared_ptr<PipelineOperator>>{}, "HashJoin"),
      .operators = {},
      .sink = nullptr,
      .output_binding = nullptr,
  });
  PipelineExecutor join(&rctx, std::move(join_graph));

  const std::vector<Row> rows = DrainExecutor(&join);

  ASSERT_EQ(join.GetStatus(), Status::kSuccess);
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0].value.int_value, 5);
  EXPECT_EQ(rows[0][1].value.int_value, 5);

  db->DeleteAll();
}

TEST(PipelineP3bTest, OocSetOpHandlesMixedCollationAndSpillsOnTightFinalize) {
  const TestKnobsGuard budget(16ULL << 10, false);
  const Schema schema("t", {Column("s", ValueType::kVarChar)});
  std::vector<Row> left_rows{Row({Value("alpha")}), Row({Value("Beta")})};
  std::vector<Row> right_rows{Row({Value("ALPHA").WithCollation(2)}),
                              Row({Value("beta").WithCollation(2)})};
  auto coord = std::make_shared<OocSetOpCoordinator>(
      SetOperationKind::kUnion, schema, std::vector<Schema>{schema, schema});
  auto b0 = std::make_shared<DeferredPipelineSource>("S0Out");
  auto b1 = std::make_shared<DeferredPipelineSource>("S1Out");
  PipelineGraph graph;
  graph.output_schema = schema;
  graph.stages.push_back(PipelineStage{
      .id = 0,
      .name = "Left",
      .source = std::make_shared<RowVectorSource>(left_rows),
      .operators = {},
      .sink = std::make_shared<OocSetOpInputSink>(coord, 0, false, nullptr),
      .output_binding = b0});
  graph.stages.push_back(PipelineStage{
      .id = 1,
      .name = "Right",
      .source = std::make_shared<RowVectorSource>(right_rows),
      .operators = {},
      .sink = std::make_shared<OocSetOpInputSink>(coord, 1, true, nullptr),
      .output_binding = b1});
  graph.stages.push_back(PipelineStage{.id = 2,
                                       .name = "Root",
                                       .source = b1,
                                       .operators = {},
                                       .sink = nullptr,
                                       .output_binding = nullptr});
  PipelineExecutor exec(nullptr, std::move(graph));

  const auto rows = DrainExecutor(&exec);

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  EXPECT_EQ(rows.size(), 2U);
}

TEST(PipelineP3bTest, OocGroupAggSkewEnforcesBudgetForApproxAndCollectionAggs) {
  const std::string table = "p3b_skew_agg_" + RandomString();
  auto created = Database::Create("p3b_skew_agg_db-" + RandomString());
  ASSERT_TRUE(created.HasValue()) << created.GetStatus();
  auto db = created.MoveValue();
  SqlEngine eng(*db);
  {
    auto ctx = db->BeginContext();
    auto create_or =
        eng.Execute(ctx, "CREATE TABLE " + table + " (g INT64, v INT64);");
    ASSERT_TRUE(create_or.HasValue()) << create_or.GetStatus();
    (void)create_or.Value().Collect();
    ASSERT_EQ(create_or.Value().GetStatus(), Status::kSuccess);
    std::string sql = "INSERT INTO " + table + " VALUES ";
    for (int i = 0; i < 64; ++i) {
      if (i > 0) {
        sql += ',';
      }
      sql += "(1, " + std::to_string(i % 7) + ")";
    }
    auto ins_or = eng.Execute(ctx, sql);
    ASSERT_TRUE(ins_or.HasValue()) << ins_or.GetStatus();
    (void)ins_or.Value().Collect();
    ASSERT_EQ(ins_or.Value().GetStatus(), Status::kSuccess);
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  const TestKnobsGuard budget(32ULL << 10, true);
  auto ctx = db->BeginContext();
  auto res =
      eng.Execute(ctx, "SELECT g, APPROX_COUNT_DISTINCT(v), MODE(v) FROM " +
                           table + " GROUP BY g;");
  ASSERT_TRUE(res.HasValue()) << res.GetStatus();
  const auto rows = res.Value().Collect();
  ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess);
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows[0][1], Value(int64_t{7}));
  EXPECT_EQ(rows[0][2], Value(int64_t{0}));
}

TEST(PipelineP3bTest, OocHashJoinHandlesMixedNoneAndCaseInsensitiveVarchars) {
  const Schema l_schema(
      "l", {Column("id", ValueType::kInt64), Column("k", ValueType::kVarChar)});
  const Schema r_schema(
      "r", {Column("id", ValueType::kInt64), Column("k", ValueType::kVarChar)});
  const Schema out_schema(
      "o",
      {Column("lid", ValueType::kInt64), Column("lk", ValueType::kVarChar),
       Column("rid", ValueType::kInt64), Column("rk", ValueType::kVarChar)});

  for (const bool always_spill : {false, true}) {
    for (const bool build_is_ci : {true, false}) {
      const TestKnobsGuard budget(32ULL << 10, always_spill);
      OocHashJoinSpec spec;
      spec.left_cols = {1};
      spec.right_cols = {1};
      spec.left_schema = l_schema;
      spec.right_schema = r_schema;
      spec.kind = JoinKind::kInner;
      spec.build_left = false;
      auto join_ctx = std::make_shared<OocHashJoinContext>(spec);
      std::vector<Row> left_rows{
          Row({Value(int64_t{1}),
               build_is_ci ? Value("Abc") : Value("Abc").WithCollation(2)}),
          Row({Value(int64_t{2}), Value("xyz")}),
      };
      std::vector<Row> right_rows{
          Row({Value(int64_t{10}),
               build_is_ci ? Value("ABC").WithCollation(2) : Value("ABC")}),
      };
      auto build_sink = std::make_shared<OocHashBuildSink>(join_ctx);
      auto binding = std::make_shared<DeferredPipelineSource>("BuildDone");
      auto probe_src = std::make_shared<OocAdaptiveHashProbeSource>(
          join_ctx, std::make_shared<RowVectorSource>(std::move(left_rows)),
          std::vector<std::shared_ptr<PipelineOperator>>{});
      PipelineGraph graph;
      graph.output_schema = out_schema;
      graph.stages.push_back(PipelineStage{
          .id = 0,
          .name = "HashBuild",
          .source = std::make_shared<RowVectorSource>(std::move(right_rows)),
          .operators = {},
          .sink = build_sink,
          .output_binding = binding});
      graph.stages.push_back(PipelineStage{.id = 1,
                                           .name = "HashProbe",
                                           .source = probe_src,
                                           .operators = {},
                                           .sink = nullptr,
                                           .output_binding = nullptr});
      PipelineExecutor exec(nullptr, std::move(graph));

      const auto rows = DrainExecutor(&exec);

      ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
      ASSERT_EQ(rows.size(), 1U)
          << "always_spill=" << always_spill << " build_is_ci=" << build_is_ci;
      EXPECT_EQ(rows[0][0], Value(int64_t{1}));
      EXPECT_EQ(rows[0][2], Value(int64_t{10}));
    }
  }
}

TEST(PipelineP3bTest, StreamingWindowPromotesMixedUint64AndDoubleSum) {
  const Schema input_schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kNull)});
  const Schema output_schema(
      "w", {Column("k", ValueType::kInt64), Column("v", ValueType::kNull),
            Column("s", ValueType::kNull)});
  const Expression k = ColumnValueExp("k");
  const Expression v = ColumnValueExp("v");
  const std::vector<NamedExpression> outputs{
      {"s",
       MakeWindowCall(
           "SUM", {v}, {WindowOrderTerm{.expression = k, .ascending = true}},
           WindowFrameUnit::kRows,
           WindowFrameBound{.type = WindowFrameBoundType::kUnboundedPreceding,
                            .offset = nullptr},
           WindowFrameBound{.type = WindowFrameBoundType::kCurrentRow,
                            .offset = nullptr},
           true)},
  };
  const uint64_t big_u = std::numeric_limits<uint64_t>::max();
  std::vector<Row> inputs{
      Row({Value(int64_t{1}),
           Value(static_cast<int64_t>(big_u)).WithUnsigned()}),
      Row({Value(int64_t{2}), Value(1.5)}),
      Row({Value(int64_t{3}), Value(int64_t{4})}),
  };
  auto db_or = Database::Create("p3b_win_u64_" + RandomString());
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();
  TransactionContext txn = db->BeginContext();
  const TestKnobsGuard budget(32ULL << 10, true);
  auto sink = std::make_shared<OocWindowSink>(input_schema, output_schema,
                                              outputs, true, true);
  Status status;

  const auto rows =
      ExecuteSink(output_schema, inputs, sink, &status, nullptr, &txn);
  EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);

  ASSERT_EQ(status, Status::kSuccess);
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0][2].type, ValueType::kInt64);
  EXPECT_TRUE(rows[0][2].IsUnsigned());
  EXPECT_EQ(rows[1][2].type, ValueType::kDouble);
  EXPECT_EQ(rows[2][2].type, ValueType::kDouble);
  EXPECT_NEAR(rows[2][2].AsDouble(), static_cast<double>(big_u) + 5.5, 1e12);
}

TEST(PipelineP3bTest,
     OocRecursiveCteMixedCiUnderAlwaysSpillAndOpenRetryAfterIoFailure) {
  const std::string prefix = "p3b_rcte_ci_" + RandomString();
  auto db_or = Database::Create(prefix);
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();

  const std::string sql =
      "WITH RECURSIVE r AS ("
      "SELECT 'Abc' AS s "
      "UNION DISTINCT "
      "SELECT COLLATE('ABC', 'und:ci') FROM r "
      "UNION DISTINCT "
      "SELECT 'xyz' FROM r"
      ") SELECT s FROM r;";

  TestKnobsGuard guard(16ULL << 10, true);
  TransactionContext ctx = db->BeginContext();
  SqlEngine eng(*db);

  ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(1);
  auto fail_or = eng.Execute(ctx, sql);
  if (fail_or.HasValue()) {
    (void)fail_or.Value().Collect();
  }
  ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(0);

  auto retry_or = eng.Execute(ctx, sql);
  ASSERT_TRUE(retry_or.HasValue()) << retry_or.GetStatus();
  const auto rows = retry_or.Value().Collect();
  ASSERT_EQ(retry_or.Value().GetStatus(), Status::kSuccess);
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(ctx.txn_.Abort(), Status::kSuccess);
}

TEST(PipelineP3bTest, DisjunctiveCrossJoinSkewSetOpAndWindowEdgeCoverage) {
  const std::string prefix = "p3b_edge_" + RandomString();
  auto db_or = Database::Create(prefix);
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(
        db->CreateTable(ctx, Schema("p3b_t", {Column("id", ValueType::kInt64),
                                              Column("k", ValueType::kInt64)}))
            .GetStatus(),
        Status::kSuccess);
    ASSERT_EQ(db->CreateTable(
                    ctx, Schema("p3b_u", {Column("id", ValueType::kInt64),
                                          Column("k", ValueType::kInt64),
                                          Column("s", ValueType::kVarChar)}))
                  .GetStatus(),
              Status::kSuccess);
    ASSERT_EQ(db->CreateTable(
                    ctx, Schema("p3b_skew", {Column("id", ValueType::kInt64),
                                             Column("k", ValueType::kInt64),
                                             Column("d", ValueType::kDate),
                                             Column("s", ValueType::kVarChar)}))
                  .GetStatus(),
              Status::kSuccess);
    ASSERT_EQ(db->CreateTable(ctx, Schema("p3b_skew2",
                                          {Column("id", ValueType::kInt64),
                                           Column("k", ValueType::kInt64),
                                           Column("d", ValueType::kDate),
                                           Column("s", ValueType::kVarChar)}))
                  .GetStatus(),
              Status::kSuccess);

    auto pt_or = db->GetTable(ctx, "p3b_t");
    auto pu_or = db->GetTable(ctx, "p3b_u");
    auto t1_or = db->GetTable(ctx, "p3b_skew");
    auto t2_or = db->GetTable(ctx, "p3b_skew2");
    ASSERT_EQ(pt_or.GetStatus(), Status::kSuccess);
    ASSERT_EQ(pu_or.GetStatus(), Status::kSuccess);
    ASSERT_EQ(t1_or.GetStatus(), Status::kSuccess);
    ASSERT_EQ(t2_or.GetStatus(), Status::kSuccess);
    Table pt = pt_or.Value();
    Table pu = pu_or.Value();
    Table t1 = t1_or.Value();
    Table t2 = t2_or.Value();

    for (int64_t i = 0; i < 30; ++i) {
      EXPECT_TRUE(
          pt.Insert(ctx.txn_, Row({Value(i), Value(i % 7)})).HasValue());
      EXPECT_TRUE(pu.Insert(ctx.txn_, Row({Value(i * 2), Value(i % 5),
                                           Value("u" + std::to_string(i))}))
                      .HasValue());
    }
    std::string pad(120, 'w');
    for (int64_t i = 0; i < 320; ++i) {
      Value kv = (i % 17 == 0) ? Value() : Value(i % 12);
      EXPECT_TRUE(
          t1.Insert(ctx.txn_,
                    Row({Value(i), kv, Value::DateFromDays(19000 + (i % 15)),
                         Value(pad + std::to_string(i % 5))}))
              .HasValue());
      EXPECT_TRUE(t2.Insert(ctx.txn_, Row({Value(i % 4), Value(1),
                                           Value::DateFromDays(19000 + (i % 5)),
                                           Value(std::string(pad))}))
                      .HasValue());
    }
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  SqlEngine eng(*db);

  // 1. Disjunctive OR LEFT JOIN (lowered via OocLazyCrossJoinSource).
  {
    TestKnobsGuard guard(0, false);
    TransactionContext ro = db->BeginReadOnlyContext();
    auto res_or =
        eng.Execute(ro,
                    "SELECT a.id, b.id FROM p3b_t a LEFT JOIN p3b_u b "
                    "ON a.id = b.id OR a.k = b.k "
                    "WHERE a.id < 20 ORDER BY a.id, b.id;");
    ASSERT_EQ(res_or.GetStatus(), Status::kSuccess) << eng.LastError();
    const auto rows = res_or.Value().Collect();
    ASSERT_EQ(res_or.Value().GetStatus(), Status::kSuccess);
    EXPECT_FALSE(rows.empty());
    EXPECT_EQ(Status::kSuccess, ro.Abort());
  }

  // 2. Heavily skewed INTERSECT / EXCEPT / UNION DISTINCT forcing skew sorter.
  {
    TestKnobsGuard guard(4096, true);
    for (const char* sql : {
             "SELECT k, s FROM p3b_skew2 INTERSECT DISTINCT SELECT k, s FROM "
             "p3b_skew2;",
             "SELECT k, s FROM p3b_skew2 INTERSECT ALL SELECT k, s FROM "
             "p3b_skew2;",
             "SELECT k, s FROM p3b_skew2 EXCEPT ALL SELECT k, s FROM p3b_u;",
         }) {
      TransactionContext ro = db->BeginReadOnlyContext();
      auto res_or = eng.Execute(ro, sql);
      ASSERT_EQ(res_or.GetStatus(), Status::kSuccess) << sql << eng.LastError();
      const auto rows = res_or.Value().Collect();
      (void)rows;
      ASSERT_EQ(res_or.Value().GetStatus(), Status::kSuccess) << sql;
      EXPECT_EQ(Status::kSuccess, ro.Abort());
    }
  }

  // 3. Skew-spilled window partition covering SkewCallStream::Next/Init,
  //    EvalDequeFallbackFrame, ParseRangeBoundSpec (INTERVAL & numeric), and
  //    RangeFrameScanner + OocRecursiveCteSource adopt_column_type.
  {
    // Always-spill forces SkewCallStream; 128 KiB (64 KiB deque cap) fits the
    // ~135-row RANGE sliding frame over 320-row p3b_skew while still spilling.
    TestKnobsGuard guard(128ULL << 10, true);
    for (const char* sql : {
             "SELECT id, "
             "  ROW_NUMBER() OVER (ORDER BY k, id), "
             "  RANK() OVER (ORDER BY k), "
             "  DENSE_RANK() OVER (ORDER BY k), "
             "  PERCENT_RANK() OVER (ORDER BY k), "
             "  CUME_DIST() OVER (ORDER BY k), "
             "  NTILE(4) OVER (ORDER BY id), "
             "  LAG(k, 2, -1) OVER (ORDER BY id), "
             "  LEAD(k, 2, -1) OVER (ORDER BY id), "
             "  LAG(k, 1 + MOD(id, 2), -9) OVER (ORDER BY id), "
             "  LEAD(k, 1 + MOD(id, 2), -9) OVER (ORDER BY id), "
             "  FIRST_VALUE(k) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND "
             "2 FOLLOWING), "
             "  LAST_VALUE(k) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 2 "
             "FOLLOWING), "
             "  NTH_VALUE(k, 2) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND "
             "2 FOLLOWING), "
             "  SUM(k) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 2 "
             "FOLLOWING), "
             "  AVG(k) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 3 "
             "FOLLOWING) "
             "FROM p3b_skew ORDER BY id;",
             "SELECT id, "
             "  SUM(k) OVER (ORDER BY d RANGE BETWEEN INTERVAL 2 DAY PRECEDING "
             "AND INTERVAL 2 DAY FOLLOWING), "
             "  COUNT(k) OVER (ORDER BY k RANGE BETWEEN 2 PRECEDING AND 2 "
             "FOLLOWING), "
             "  MIN(k) OVER (ORDER BY k RANGE BETWEEN 1 PRECEDING AND 1 "
             "FOLLOWING), "
             "  MAX(k) OVER (ORDER BY k RANGE BETWEEN 1 PRECEDING AND 1 "
             "FOLLOWING) "
             "FROM p3b_skew ORDER BY id;",
             "WITH RECURSIVE r AS ("
             "  SELECT 0 AS n, CAST(NULL AS INT64) AS v "
             "  UNION DISTINCT "
             "  SELECT MOD(n + 1, 80), n FROM r WHERE n < 160"
             ") SELECT COUNT(*) FROM r;",
         }) {
      TransactionContext ro = db->BeginReadOnlyContext();
      auto res_or = eng.Execute(ro, sql);
      ASSERT_EQ(res_or.GetStatus(), Status::kSuccess) << sql << eng.LastError();
      const auto rows = res_or.Value().Collect();
      ASSERT_EQ(res_or.Value().GetStatus(), Status::kSuccess) << sql;
      EXPECT_FALSE(rows.empty()) << sql;
      EXPECT_EQ(Status::kSuccess, ro.Abort());
    }
  }

  db->DeleteAll();
}

TEST(PipelineP3bTest, SkewQuantilesFilterBeforeDistinct) {
  TestKnobsGuard guard(16384, true);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(RandomString()));
  auto txn = db->BeginContext();
  const Schema input(
      "t", {Column("x", ValueType::kInt64), Column("keep", ValueType::kInt64)});
  const Schema output(
      "o", {Column("x", ValueType::kInt64), Column("keep", ValueType::kInt64),
            Column("w", ValueType::kNull)});
  std::vector<Row> inputs;
  for (int64_t i = -499; i <= 500; ++i) {
    inputs.emplace_back(Row(
        {Value(std::max<int64_t>(0, i)), Value(i >= 0 && i <= 400 ? 1 : 0)}));
  }
  inputs.emplace_back(Row({Value(0), Value(1)}));
  for (const std::string fn :
       {"PERCENTILE_CONT", "PERCENTILE_DISC", "APPROX_QUANTILES"}) {
    SCOPED_TRACE(fn);
    auto call = std::make_shared<WindowFunctionCallExpression>();
    call->function = fn;
    call->args = {
        ColumnValueExp("x"),
        ConstantValueExp(fn == "APPROX_QUANTILES" ? Value(2) : Value(0.5))};
    call->where_filter = ColumnValueExp("keep");
    call->distinct = true;
    auto sink = std::make_shared<OocWindowSink>(
        input, output, std::vector<NamedExpression>{{"w", call}}, false, true,
        16384);

    Status st;
    const auto rows = ExecuteSink(output, inputs, sink, &st, nullptr, &txn);

    ASSERT_EQ(st, Status::kSuccess);
    ASSERT_EQ(rows.size(), inputs.size());
    const auto& result = rows.front()[2];
    if (fn == "APPROX_QUANTILES") {
      ASSERT_TRUE(result.IsArray());
      EXPECT_EQ(result.ArrayElements(),
                (std::vector<Value>{Value(0), Value(200), Value(400)}));
    } else if (fn == "PERCENTILE_CONT") {
      EXPECT_EQ(result, Value(200.0));
    } else {
      EXPECT_EQ(result, Value(200));
    }
  }
  EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);
}

TEST(PipelineP3bTest, DirectOocWindowAndSetOpSkewCoverage) {
  auto db_or = Database::Create("p3b_dir_skew_" + RandomString());
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();

  // 1. Direct OocWindowSink driving SkewCallStream across modes +
  //    EvalDequeFallbackFrame + ParseRangeBoundSpec.
  {
    const Schema in_schema(
        "w", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
              Column("d", ValueType::kDate), Column("s", ValueType::kVarChar),
              Column("off", ValueType::kInt64)});
    const Schema out_schema(
        "wo",
        {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
         Column("d", ValueType::kDate), Column("s", ValueType::kVarChar),
         Column("off", ValueType::kInt64), Column("w", ValueType::kNull)});
    const Expression k = ColumnValueExp("k");
    const Expression v = ColumnValueExp("v");
    const Expression d = ColumnValueExp("d");
    const Expression off = ColumnValueExp("off");
    const Expression v_expr = BinaryExpressionExp(v, BinaryOperation::kAdd,
                                                  ConstantValueExp(Value(0)));

    std::string big_pad(180, 'p');
    std::vector<Row> inputs;
    inputs.reserve(240);
    for (int64_t i = 0; i < 240; ++i) {
      inputs.push_back(
          Row({Value(i / 4), Value(i + 1), Value::DateFromDays(19000 + (i / 3)),
               Value(big_pad + std::to_string(i)), Value(1 + (i % 3))}));
    }

    const std::vector<Expression> skew_calls{
        MakeWindowCall("SUM", {v_expr},
                       {WindowOrderTerm{.expression = k, .ascending = true}},
                       WindowFrameUnit::kRows,
                       {.type = WindowFrameBoundType::kOffsetPreceding,
                        .offset = ConstantValueExp(Value(int64_t{2}))},
                       {.type = WindowFrameBoundType::kOffsetFollowing,
                        .offset = ConstantValueExp(Value(int64_t{2}))},
                       true),
        MakeWindowCall("FIRST_VALUE", {v_expr},
                       {WindowOrderTerm{.expression = k, .ascending = true}},
                       WindowFrameUnit::kRows,
                       {.type = WindowFrameBoundType::kOffsetPreceding,
                        .offset = ConstantValueExp(Value(int64_t{1}))},
                       {.type = WindowFrameBoundType::kOffsetFollowing,
                        .offset = ConstantValueExp(Value(int64_t{1}))},
                       true),
        MakeWindowCall("NTH_VALUE", {v, ConstantValueExp(Value(int64_t{2}))},
                       {WindowOrderTerm{.expression = k, .ascending = true}},
                       WindowFrameUnit::kRows,
                       {.type = WindowFrameBoundType::kOffsetPreceding,
                        .offset = ConstantValueExp(Value(int64_t{1}))},
                       {.type = WindowFrameBoundType::kOffsetFollowing,
                        .offset = ConstantValueExp(Value(int64_t{1}))},
                       true),
        MakeWindowCall("LAG", {v, off, ConstantValueExp(Value(int64_t{-1}))},
                       {WindowOrderTerm{.expression = k, .ascending = true}}),
        MakeWindowCall("LEAD", {v, off, ConstantValueExp(Value(int64_t{-2}))},
                       {WindowOrderTerm{.expression = k, .ascending = true}}),
        MakeWindowCall("NTILE", {ConstantValueExp(Value(int64_t{4}))},
                       {WindowOrderTerm{.expression = k, .ascending = true}}),
        MakeWindowCall("CUME_DIST", {},
                       {WindowOrderTerm{.expression = k, .ascending = true}}),
        MakeWindowCall("PERCENT_RANK", {},
                       {WindowOrderTerm{.expression = k, .ascending = true}}),
        MakeWindowCall("RANK", {},
                       {WindowOrderTerm{.expression = k, .ascending = true}}),
        MakeWindowCall("ROW_NUMBER", {},
                       {WindowOrderTerm{.expression = k, .ascending = true}}),
        MakeWindowCall(
            "SUM", {v}, {WindowOrderTerm{.expression = d, .ascending = true}},
            WindowFrameUnit::kRange,
            {.type = WindowFrameBoundType::kOffsetPreceding,
             .offset = std::make_shared<IntervalExpression>(2, "day")},
            {.type = WindowFrameBoundType::kOffsetFollowing,
             .offset = std::make_shared<IntervalExpression>(2, "day")},
            true),
        MakeWindowCall("COUNT", {v},
                       {WindowOrderTerm{.expression = k, .ascending = true}},
                       WindowFrameUnit::kRange,
                       {.type = WindowFrameBoundType::kOffsetPreceding,
                        .offset = ConstantValueExp(Value(int64_t{2}))},
                       {.type = WindowFrameBoundType::kOffsetFollowing,
                        .offset = ConstantValueExp(Value(int64_t{2}))},
                       true),
        MakeWindowCall("LAG",
                       {v, ConstantValueExp(Value(int64_t{0})),
                        ConstantValueExp(Value(int64_t{-1}))},
                       {WindowOrderTerm{.expression = k, .ascending = true}}),
        MakeWindowCall("DENSE_RANK", {},
                       {WindowOrderTerm{.expression = k, .ascending = true}}),
        [&]() {
          auto dc = std::dynamic_pointer_cast<WindowFunctionCallExpression>(
              std::const_pointer_cast<ExpressionBase>(MakeWindowCall(
                  "SUM", {v},
                  {WindowOrderTerm{.expression = k, .ascending = true}},
                  WindowFrameUnit::kRows,
                  {.type = WindowFrameBoundType::kOffsetPreceding,
                   .offset = ConstantValueExp(Value(int64_t{2}))},
                  {.type = WindowFrameBoundType::kOffsetFollowing,
                   .offset = ConstantValueExp(Value(int64_t{2}))},
                  true)));
          dc->distinct = true;
          return Expression(dc);
        }(),
    };

    const TestKnobsGuard budget(16ULL << 10, true);
    for (const Expression& call : skew_calls) {
      TransactionContext txn = db->BeginContext();
      auto sink = std::make_shared<OocWindowSink>(
          in_schema, out_schema, std::vector<NamedExpression>{{"w", call}},
          /*preserve_input_order=*/false, /*spill_capable=*/true, 16ULL << 10);
      Status st;
      const auto out =
          ExecuteSink(out_schema, inputs, sink, &st, nullptr, &txn);
      EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);
      ASSERT_EQ(st, Status::kSuccess);
      EXPECT_EQ(out.size(), inputs.size());
    }

    // Empty input + preserve_input_order + PERCENTILE_CONT/DISC under skew.
    {
      TransactionContext txn = db->BeginContext();
      auto empty_sink = std::make_shared<OocWindowSink>(
          in_schema, out_schema,
          std::vector<NamedExpression>{{"w", skew_calls.back()}},
          /*preserve_input_order=*/true, /*spill_capable=*/true, 16ULL << 10);
      Status empty_st;
      const auto empty_out =
          ExecuteSink(out_schema, {}, empty_sink, &empty_st, nullptr, &txn);
      EXPECT_EQ(empty_st, Status::kSuccess);
      EXPECT_TRUE(empty_out.empty());

      auto order_sink = std::make_shared<OocWindowSink>(
          in_schema, out_schema,
          std::vector<NamedExpression>{
              {"w", MakeWindowCall("ROW_NUMBER", {},
                                   {WindowOrderTerm{.expression = k,
                                                    .ascending = true}})}},
          /*preserve_input_order=*/true, /*spill_capable=*/false, 16ULL << 10);
      Status ord_st;
      const auto ord_out =
          ExecuteSink(out_schema, inputs, order_sink, &ord_st, nullptr, &txn);
      EXPECT_EQ(ord_st, Status::kSuccess);
      EXPECT_EQ(ord_out.size(), inputs.size());

      auto pct_cont_sink = std::make_shared<OocWindowSink>(
          in_schema, out_schema,
          std::vector<NamedExpression>{
              {"w",
               MakeWindowCall(
                   "PERCENTILE_CONT", {v, ConstantValueExp(Value(0.5))},
                   {WindowOrderTerm{.expression = k, .ascending = true}})}},
          /*preserve_input_order=*/false, /*spill_capable=*/true, 16ULL << 10);
      Status pct_cont_st;
      const auto pct_cont_out = ExecuteSink(out_schema, inputs, pct_cont_sink,
                                            &pct_cont_st, nullptr, &txn);
      ASSERT_EQ(pct_cont_st, Status::kSuccess);
      ASSERT_EQ(pct_cont_out.size(), inputs.size());
      EXPECT_EQ(pct_cont_out.front()[5].type, ValueType::kDouble);
      EXPECT_DOUBLE_EQ(pct_cont_out.front()[5].value.double_value, 120.5);

      auto pct_disc_sink = std::make_shared<OocWindowSink>(
          in_schema, out_schema,
          std::vector<NamedExpression>{
              {"w",
               MakeWindowCall(
                   "PERCENTILE_DISC", {v, ConstantValueExp(Value(0.5))},
                   {WindowOrderTerm{.expression = k, .ascending = true}})}},
          /*preserve_input_order=*/false, /*spill_capable=*/true, 16ULL << 10);
      Status pct_disc_st;
      const auto pct_disc_out = ExecuteSink(out_schema, inputs, pct_disc_sink,
                                            &pct_disc_st, nullptr, &txn);
      ASSERT_EQ(pct_disc_st, Status::kSuccess);
      ASSERT_EQ(pct_disc_out.size(), inputs.size());
      EXPECT_EQ(pct_disc_out.front()[5].type, ValueType::kInt64);
      EXPECT_EQ(pct_disc_out.front()[5].value.int_value, 120);

      EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);
    }
  }

  // 2. Direct OocSetOpCoordinator with leaf grant exhaustion forcing
  //    PumpSkewSorter in OocSetOpOutputSource.
  {
    const Schema set_schema("s", {Column("id", ValueType::kInt64),
                                  Column("p", ValueType::kVarChar)});
    std::string wide(1500, 'x');
    std::vector<Row> left_rows;
    std::vector<Row> right_rows;
    left_rows.reserve(400);
    right_rows.reserve(200);
    for (int64_t i = 0; i < 400; ++i) {
      left_rows.push_back(Row({Value(i), Value(wide + std::to_string(i))}));
      if (i % 2 == 0) {
        right_rows.push_back(Row({Value(i), Value(wide + std::to_string(i))}));
      }
    }
    const TestKnobsGuard budget(16ULL << 10, true);
    for (SetOperationKind op :
         {SetOperationKind::kIntersect, SetOperationKind::kExceptAll,
          SetOperationKind::kIntersectAll, SetOperationKind::kUnion}) {
      TransactionContext txn = db->BeginContext();
      auto coord = std::make_shared<OocSetOpCoordinator>(
          op, set_schema, std::vector<Schema>{set_schema, set_schema});
      auto b0 = std::make_shared<DeferredPipelineSource>("Set0");
      auto b1 = std::make_shared<DeferredPipelineSource>("Set1");
      PipelineGraph g;
      g.output_schema = set_schema;
      g.min_grant_bytes = 16384;
      g.estimated_grant_bytes = 32768;
      g.stages.push_back(PipelineStage{
          .id = 0,
          .name = "In0",
          .source = std::make_shared<RowVectorSource>(left_rows),
          .operators = {},
          .sink = std::make_shared<OocSetOpInputSink>(coord, 0, false, nullptr),
          .output_binding = b0,
      });
      g.stages.push_back(PipelineStage{
          .id = 1,
          .name = "In1",
          .source = std::make_shared<RowVectorSource>(right_rows),
          .operators = {},
          .sink = std::make_shared<OocSetOpInputSink>(coord, 1, true, nullptr),
          .output_binding = b1,
      });
      g.stages.push_back(PipelineStage{
          .id = 2,
          .name = "Out",
          .source = b1,
          .operators = {},
          .sink = nullptr,
          .output_binding = nullptr,
      });
      PipelineExecutor exec(&txn, std::move(g));
      const auto rows = DrainExecutor(&exec);
      EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
      EXPECT_EQ(rows.size(), op == SetOperationKind::kUnion ? 400U : 200U);
      EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);
    }
  }

  // 3. Direct OocMergeJoinSource and OocBandJoinSource across join kinds.
  {
    const Schema lr_schema(
        "lr", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    const Schema combined = lr_schema + lr_schema;
    std::vector<Row> left_sorted{
        Row({Value(int64_t{1}), Value(int64_t{10})}),
        Row({Value(int64_t{2}), Value(int64_t{20})}),
        Row({Value(int64_t{2}), Value(int64_t{21})}),
        Row({Value(int64_t{4}), Value(int64_t{40})}),
    };
    std::vector<Row> right_sorted{
        Row({Value(int64_t{2}), Value(int64_t{200})}),
        Row({Value(int64_t{2}), Value(int64_t{201})}),
        Row({Value(int64_t{3}), Value(int64_t{300})}),
        Row({Value(), Value(int64_t{999})}),
    };
    const TestKnobsGuard budget(16ULL << 10, true);
    for (JoinKind jk :
         {JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kRightOuter,
          JoinKind::kFullOuter, JoinKind::kSemi, JoinKind::kAnti}) {
      const bool single_side = (jk == JoinKind::kSemi || jk == JoinKind::kAnti);
      const Schema& out_s = single_side ? lr_schema : combined;
      OocSetOpInputStream ls{
          .source = std::make_shared<RowVectorSource>(left_sorted),
          .operators = {},
          .schema = lr_schema};
      OocSetOpInputStream rs{
          .source = std::make_shared<RowVectorSource>(right_sorted),
          .operators = {},
          .schema = lr_schema};
      auto msrc = std::make_shared<OocMergeJoinSource>(
          std::move(ls), std::move(rs), std::vector<slot_t>{0},
          std::vector<slot_t>{0}, jk, 2, 2, nullptr, Schema(), out_s);
      PipelineGraph g;
      g.output_schema = out_s;
      g.stages.push_back(PipelineStage{.id = 0,
                                       .name = "Merge",
                                       .source = msrc,
                                       .operators = {},
                                       .sink = nullptr,
                                       .output_binding = nullptr});
      PipelineExecutor exec(nullptr, std::move(g));
      const auto out = DrainExecutor(&exec);
      EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
      EXPECT_FALSE(out.empty());
    }

    for (JoinKind jk :
         {JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kRightOuter}) {
      OocSetOpInputStream ls{
          .source = std::make_shared<RowVectorSource>(left_sorted),
          .operators = {},
          .schema = lr_schema};
      OocSetOpInputStream rs{
          .source = std::make_shared<RowVectorSource>(right_sorted),
          .operators = {},
          .schema = lr_schema};
      auto bsrc = std::make_shared<OocBandJoinSource>(
          std::move(ls), std::move(rs), 0, 0, BinaryOperation::kLessThanEquals,
          nullptr, combined, jk, 2, 2, combined);
      PipelineGraph g;
      g.output_schema = combined;
      g.stages.push_back(PipelineStage{.id = 0,
                                       .name = "Band",
                                       .source = bsrc,
                                       .operators = {},
                                       .sink = nullptr,
                                       .output_binding = nullptr});
      PipelineExecutor exec(nullptr, std::move(g));
      const auto out = DrainExecutor(&exec);
      EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
      EXPECT_FALSE(out.empty());
    }
  }

  // 4. OocRecursiveCteSource (adopt_column_type + spilled seen) &
  //    OocApplySource LEFT JOIN LATERAL + spill.
  {
    TransactionContext setup = db->BeginContext();
    SqlEngine eng(*db);
    auto ct_or = eng.Execute(
        setup,
        "CREATE TABLE p3b_apply (id INT64 PRIMARY KEY, pad STRING(256));");
    ASSERT_EQ(ct_or.GetStatus(), Status::kSuccess);
    (void)ct_or.Value().AffectedRows();
    {
      std::string ins_sql = "INSERT INTO p3b_apply VALUES ";
      const std::string apad(200, 'a');
      for (int i = 0; i < 120; ++i) {
        if (i > 0) {
          ins_sql += ", ";
        }
        ins_sql += "(" + std::to_string(i) + ", '" + apad + "')";
      }
      ins_sql += ";";
      auto ins = eng.Execute(setup, ins_sql);
      ASSERT_EQ(ins.GetStatus(), Status::kSuccess);
      EXPECT_EQ(ins.Value().AffectedRows(), 120);
    }
    ASSERT_EQ(setup.PreCommit(), Status::kSuccess);

    const TestKnobsGuard budget(8192, true);
    for (const char* sql : {
             "WITH RECURSIVE r AS ("
             "  SELECT 1 AS n, NULL AS v "
             "  UNION ALL "
             "  SELECT n + 1, n FROM r WHERE n < 6"
             ") SELECT n, v FROM r ORDER BY n;",
             "WITH RECURSIVE r AS ("
             "  SELECT 1 AS n, RPAD('x', 400, 'x') AS p "
             "  UNION DISTINCT "
             "  SELECT n + 1, RPAD(CAST(n AS STRING), 400, 'x') FROM r WHERE n "
             "< 45"
             ") SELECT COUNT(*) FROM r;",
             "SELECT a.id, b.cnt FROM p3b_apply a LEFT JOIN LATERAL "
             "(SELECT COUNT(*) AS cnt FROM p3b_apply x WHERE x.id < a.id) b "
             "ON TRUE WHERE a.id < 45 ORDER BY a.id;",
         }) {
      TransactionContext ro = db->BeginReadOnlyContext();
      auto res_or = eng.Execute(ro, sql);
      ASSERT_EQ(res_or.GetStatus(), Status::kSuccess) << sql << eng.LastError();
      const auto rows = res_or.Value().Collect();
      ASSERT_EQ(res_or.Value().GetStatus(), Status::kSuccess) << sql;
      EXPECT_FALSE(rows.empty()) << sql;
      EXPECT_EQ(ro.Abort(), Status::kSuccess);
    }
  }

  db->DeleteAll();
}

TEST(PipelineP3bTest, StreamingWindowAggAndApplySourceCoverage) {
  auto db_or = Database::Create("p3b_win_apply_" + RandomString());
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();

  {
    const Schema in_schema(
        "sw",
        {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
         Column("d", ValueType::kDouble), Column("u", ValueType::kInt64),
         Column("cond", ValueType::kInt64), Column("narg", ValueType::kInt64),
         Column("s", ValueType::kVarChar)});
    const Schema out_schema(
        "swo",
        {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
         Column("d", ValueType::kDouble), Column("u", ValueType::kInt64),
         Column("cond", ValueType::kInt64), Column("narg", ValueType::kInt64),
         Column("s", ValueType::kVarChar), Column("w", ValueType::kNull)});
    const Expression k = ColumnValueExp("k");
    const Expression v = ColumnValueExp("v");
    const Expression d = ColumnValueExp("d");
    const Expression u = ColumnValueExp("u");
    const Expression cond = ColumnValueExp("cond");
    const Expression narg = ColumnValueExp("narg");
    const Expression wf = BinaryExpressionExp(
        cond, BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));

    const std::string pad(280, 'p');
    std::vector<Row> inputs;
    inputs.reserve(260);
    for (int64_t i = 0; i < 260; ++i) {
      Value v_val = (i % 7 == 0) ? Value() : Value(i + 1);
      Value d_val =
          (i % 11 == 0)
              ? Value(std::numeric_limits<double>::quiet_NaN())
              : (i % 9 == 0 ? Value() : Value(static_cast<double>(i) * 1.5));
      inputs.push_back(Row(
          {Value(i / 3), v_val, d_val, Value(i + 10).WithUnsigned(),
           Value(i % 2), Value(1 + (i % 3)), Value(pad + std::to_string(i))}));
    }

    auto with_ignore_nulls = [](const Expression& e) {
      auto wc = std::dynamic_pointer_cast<WindowFunctionCallExpression>(
          std::const_pointer_cast<ExpressionBase>(e));
      wc->ignore_nulls = true;
      return Expression(wc);
    };
    auto with_where = [&](const Expression& e) {
      auto wc = std::dynamic_pointer_cast<WindowFunctionCallExpression>(
          std::const_pointer_cast<ExpressionBase>(e));
      wc->where_filter = wf;
      return Expression(wc);
    };
    const WindowFrameBound p1{.type = WindowFrameBoundType::kOffsetPreceding,
                              .offset = ConstantValueExp(Value(int64_t{1}))};
    const WindowFrameBound f1{.type = WindowFrameBoundType::kOffsetFollowing,
                              .offset = ConstantValueExp(Value(int64_t{1}))};
    const WindowFrameBound ub_p{
        .type = WindowFrameBoundType::kUnboundedPreceding, .offset = nullptr};
    const WindowFrameBound ub_f{
        .type = WindowFrameBoundType::kUnboundedFollowing, .offset = nullptr};
    const WindowFrameBound cur{.type = WindowFrameBoundType::kCurrentRow,
                               .offset = nullptr};
    const std::vector<WindowOrderTerm> ord{
        WindowOrderTerm{.expression = k, .ascending = true}};

    const std::vector<Expression> calls{
        with_where(MakeWindowCall("COUNT", {}, ord, WindowFrameUnit::kRows, p1,
                                  f1, true)),
        MakeWindowCall("COUNTIF", {cond}, ord, WindowFrameUnit::kRows, p1, f1,
                       true),
        MakeWindowCall("LOGICAL_AND", {cond}, ord, WindowFrameUnit::kRows, p1,
                       f1, true),
        MakeWindowCall("LOGICAL_OR", {cond}, ord, WindowFrameUnit::kRows, p1,
                       f1, true),
        MakeWindowCall("BIT_AND", {v}, ord, WindowFrameUnit::kRows, p1, f1,
                       true),
        MakeWindowCall("BIT_OR", {v}, ord, WindowFrameUnit::kRows, p1, f1,
                       true),
        MakeWindowCall("BIT_XOR", {v}, ord, WindowFrameUnit::kRows, p1, f1,
                       true),
        MakeWindowCall("SUM", {u}, ord, WindowFrameUnit::kRows, p1, f1, true),
        MakeWindowCall("AVG", {d}, ord, WindowFrameUnit::kRows, p1, f1, true),
        with_where(MakeWindowCall("MIN", {d}, ord, WindowFrameUnit::kRows, p1,
                                  f1, true)),
        MakeWindowCall("MAX", {d}, ord, WindowFrameUnit::kRows, p1, f1, true),
        with_ignore_nulls(MakeWindowCall("FIRST_VALUE", {v}, ord,
                                         WindowFrameUnit::kRows, p1, f1, true)),
        with_ignore_nulls(MakeWindowCall("LAST_VALUE", {v}, ord,
                                         WindowFrameUnit::kRows, p1, f1, true)),
        with_ignore_nulls(MakeWindowCall(
            "NTH_VALUE", {v, ConstantValueExp(Value(int64_t{2}))}, ord,
            WindowFrameUnit::kRows, p1, f1, true)),
        MakeWindowCall("ANY_VALUE", {v}, ord, WindowFrameUnit::kRows, p1, f1,
                       true),
        MakeWindowCall("NTH_VALUE", {v, narg}, ord, WindowFrameUnit::kRows, p1,
                       f1, true),
        MakeWindowCall("NTH_VALUE", {v, narg}, ord, WindowFrameUnit::kRange, p1,
                       f1, true),
        MakeWindowCall("SUM", {v}, ord, WindowFrameUnit::kRange, ub_p, cur,
                       true),
        MakeWindowCall("COUNTIF", {cond}, ord, WindowFrameUnit::kRange, p1, f1,
                       true),
        MakeWindowCall("MIN", {d}, ord, WindowFrameUnit::kRange, p1, f1, true),
        MakeWindowCall("COUNT", {v}, ord, WindowFrameUnit::kRows, f1, ub_f,
                       true),
        MakeWindowCall("COUNT", {v}, ord, WindowFrameUnit::kRows, ub_p, p1,
                       true),
        MakeWindowCall("SUM", {v}, ord, WindowFrameUnit::kRows, ub_p, f1, true),
    };

    const TestKnobsGuard budget(64ULL << 10, true);
    for (const Expression& call : calls) {
      TransactionContext txn = db->BeginContext();
      auto sink = std::make_shared<OocWindowSink>(
          in_schema, out_schema, std::vector<NamedExpression>{{"w", call}},
          /*preserve_input_order=*/false, /*spill_capable=*/true, 64ULL << 10);
      Status st;
      const auto out =
          ExecuteSink(out_schema, inputs, sink, &st, nullptr, &txn);
      EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);
      ASSERT_EQ(st, Status::kSuccess) << call->ToString();
      EXPECT_EQ(out.size(), inputs.size());
    }

    // Multi-group with preserve_input_order=true + spill_capable=true
    // exercises WindowGroupChainSink and WindowRestoredOrderSource.
    {
      TransactionContext txn = db->BeginContext();
      const Schema mg_out(
          "mgo",
          {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
           Column("d", ValueType::kDouble), Column("u", ValueType::kInt64),
           Column("cond", ValueType::kInt64), Column("narg", ValueType::kInt64),
           Column("s", ValueType::kVarChar), Column("w1", ValueType::kInt64),
           Column("w2", ValueType::kInt64)});
      auto sink = std::make_shared<OocWindowSink>(
          in_schema, mg_out,
          std::vector<NamedExpression>{
              {"w1", MakeWindowCall("ROW_NUMBER", {}, ord)},
              {"w2", MakeWindowCall("SUM", {v},
                                    {WindowOrderTerm{.expression = u,
                                                     .ascending = true}})}},
          /*preserve_input_order=*/true, /*spill_capable=*/true, 64ULL << 10);
      Status st;
      const auto out = ExecuteSink(mg_out, inputs, sink, &st, nullptr, &txn);
      EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);
      ASSERT_EQ(st, Status::kSuccess);
      EXPECT_EQ(out.size(), inputs.size());
    }
  }

  // Direct OocApplySource with static inner_plan_stream_ across JoinKinds +
  // wide static_inner_store spill.
  {
    const Schema outer_s("o", {Column("oid", ValueType::kInt64)});
    const Schema inner_s("i", {Column("iid", ValueType::kInt64),
                               Column("pad", ValueType::kVarChar)});
    const Schema comb_s = outer_s + inner_s;
    std::vector<Row> outer_rows;
    outer_rows.reserve(6);
    for (int64_t i = 0; i < 6; ++i) {
      outer_rows.push_back(Row({Value(i)}));
    }
    const std::string wide_inner(2000, 'i');
    std::vector<Row> inner_rows;
    inner_rows.reserve(20);
    for (int64_t j = 0; j < 20; ++j) {
      inner_rows.push_back(
          Row({Value(j % 4), Value(wide_inner + std::to_string(j))}));
    }
    const Expression pred =
        BinaryExpressionExp(ColumnValueExp("o.oid"), BinaryOperation::kEquals,
                            ColumnValueExp("i.iid"));
    const TestKnobsGuard budget(8192, true);
    for (JoinKind jk : {JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kSemi,
                        JoinKind::kAnti}) {
      const bool single_side = (jk == JoinKind::kSemi || jk == JoinKind::kAnti);
      const Schema& out_s = single_side ? outer_s : comb_s;
      OocSetOpInputStream os{
          .source = std::make_shared<RowVectorSource>(outer_rows),
          .operators = {},
          .schema = outer_s};
      OocSetOpInputStream is{
          .source = std::make_shared<RowVectorSource>(inner_rows),
          .operators = {},
          .schema = inner_s};
      auto apply_src = std::make_shared<OocApplySource>(
          std::move(os), std::move(is), outer_s, nullptr, "i", pred, jk, out_s);
      std::ostringstream exp;
      apply_src->DumpExplain(exp, 0);
      EXPECT_NE(exp.str().find("ApplyExecutor"), std::string::npos);
      PipelineGraph g;
      g.output_schema = out_s;
      g.stages.push_back(PipelineStage{.id = 0,
                                       .name = "Apply",
                                       .source = apply_src,
                                       .operators = {},
                                       .sink = nullptr,
                                       .output_binding = nullptr});
      PipelineExecutor exec(nullptr, std::move(g));
      const auto out = DrainExecutor(&exec);
      EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
      EXPECT_FALSE(out.empty());
    }
  }

  // Correlated LEFT JOIN LATERAL hitting both LRU cache reuse & eviction.
  {
    TransactionContext setup = db->BeginContext();
    SqlEngine eng(*db);
    {
      auto ct_l = eng.Execute(
          setup, "CREATE TABLE app_l (id INT64 PRIMARY KEY, k INT64);");
      ASSERT_EQ(ct_l.GetStatus(), Status::kSuccess);
      (void)ct_l.Value().AffectedRows();
      auto ct_r =
          eng.Execute(setup,
                      "CREATE TABLE app_r (id INT64 PRIMARY KEY, k INT64, "
                      "p STRING(1024));");
      ASSERT_EQ(ct_r.GetStatus(), Status::kSuccess);
      (void)ct_r.Value().AffectedRows();
    }
    std::string ql = "INSERT INTO app_l VALUES ";
    std::string qr = "INSERT INTO app_r VALUES ";
    const std::string rpad(800, 'r');
    for (int i = 0; i < 60; ++i) {
      if (i > 0) {
        ql += ", ";
        qr += ", ";
      }
      ql += "(" + std::to_string(i) + ", " +
            std::to_string(i < 20 ? (i % 3) : i) + ")";
      qr += "(" + std::to_string(i) + ", " + std::to_string(i) + ", '" + rpad +
            "')";
    }
    ql += ";";
    qr += ";";
    {
      auto il = eng.Execute(setup, ql);
      ASSERT_EQ(il.GetStatus(), Status::kSuccess);
      EXPECT_EQ(il.Value().AffectedRows(), 60);
      auto ir = eng.Execute(setup, qr);
      ASSERT_EQ(ir.GetStatus(), Status::kSuccess);
      EXPECT_EQ(ir.Value().AffectedRows(), 60);
    }
    ASSERT_EQ(setup.PreCommit(), Status::kSuccess);

    const TestKnobsGuard budget(64ULL << 10, true);
    TransactionContext ro = db->BeginReadOnlyContext();
    auto res_or =
        eng.Execute(ro,
                    "SELECT l.id, b.p FROM app_l l LEFT JOIN LATERAL "
                    "(SELECT p FROM app_r r WHERE r.k = l.k) b ON TRUE;");
    ASSERT_EQ(res_or.GetStatus(), Status::kSuccess) << eng.LastError();
    const auto rows = res_or.Value().Collect();
    ASSERT_EQ(res_or.Value().GetStatus(), Status::kSuccess);
    EXPECT_EQ(rows.size(), 60U);
    EXPECT_EQ(ro.Abort(), Status::kSuccess);
  }

  db->DeleteAll();
}

TEST(PipelineP3bTest, PipelineOocEdgeCoercionAndExplainCoverage) {
  auto db_or = Database::Create("p3b_edge_cov_" + RandomString());
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();

  // 1. OocDistinctSink with distinct_on_exprs + preserve_input_order + skew
  // spill.
  {
    const Schema d_schema("ds", {Column("k", ValueType::kInt64),
                                 Column("p", ValueType::kVarChar)});
    std::vector<Row> drows;
    const std::string dpad(400, 'd');
    drows.reserve(120);
    for (int64_t i = 0; i < 120; ++i) {
      drows.push_back(Row({Value(i % 15), Value(dpad + std::to_string(i))}));
    }
    const TestKnobsGuard budget(16ULL << 10, true);
    for (bool keep_order : {true, false}) {
      TransactionContext txn = db->BeginContext();
      auto sink = std::make_shared<OocDistinctSink>(
          d_schema, std::vector<slot_t>{}, "DistinctOnCov",
          std::vector<Expression>{ColumnValueExp("k")}, keep_order);
      Status st;
      const auto out = ExecuteSink(d_schema, drows, sink, &st, nullptr, &txn);
      EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);
      ASSERT_EQ(st, Status::kSuccess);
      EXPECT_EQ(out.size(), 15U);
    }
  }

  // 2. OocSetOpCoordinator with type widening AFTER Branch 0 spills +
  //    DumpExplain.
  {
    const Schema left_s("sl", {Column("k", ValueType::kInt64),
                               Column("p", ValueType::kVarChar)});
    const Schema right_s("sr", {Column("k", ValueType::kDouble),
                                Column("p", ValueType::kVarChar)});
    const Schema out_s("so", {Column("k", ValueType::kDouble),
                              Column("p", ValueType::kVarChar)});
    const std::string spad(1200, 's');
    std::vector<Row> lrows;
    std::vector<Row> rrows;
    lrows.reserve(60);
    for (int64_t i = 0; i < 60; ++i) {
      lrows.push_back(Row({Value(i), Value(spad + std::to_string(i))}));
    }
    rrows.reserve(20);
    for (int64_t i = 0; i < 20; ++i) {
      rrows.push_back(Row(
          {Value(static_cast<double>(i)), Value(spad + std::to_string(i))}));
    }
    const TestKnobsGuard budget(16ULL << 10, true);
    TransactionContext txn = db->BeginContext();
    auto coord = std::make_shared<OocSetOpCoordinator>(
        SetOperationKind::kIntersect, out_s,
        std::vector<Schema>{left_s, right_s});
    std::ostringstream exp;
    coord->DumpExplain(exp, 0);
    EXPECT_NE(exp.str().find("SetOperation"), std::string::npos);

    auto b0 = std::make_shared<DeferredPipelineSource>("S0");
    auto b1 = std::make_shared<DeferredPipelineSource>("S1");
    PipelineGraph g;
    g.output_schema = out_s;
    g.min_grant_bytes = 16384;
    g.estimated_grant_bytes = 32768;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "L",
        .source = std::make_shared<RowVectorSource>(lrows),
        .operators = {},
        .sink = std::make_shared<OocSetOpInputSink>(coord, 0, false, nullptr),
        .output_binding = b0,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "R",
        .source = std::make_shared<RowVectorSource>(rrows),
        .operators = {},
        .sink = std::make_shared<OocSetOpInputSink>(coord, 1, true, nullptr),
        .output_binding = b1,
    });
    g.stages.push_back(PipelineStage{
        .id = 2,
        .name = "Out",
        .source = b1,
        .operators = {},
        .sink = nullptr,
        .output_binding = nullptr,
    });
    PipelineExecutor exec(&txn, std::move(g));
    const auto out = DrainExecutor(&exec);
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
    EXPECT_EQ(out.size(), 20U);
    EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);
  }

  // 3. OocWindowSink skewed AVG(INT64)/AVG(UINT64), empty ORDER BY peer range,
  //    and WindowRestoredOrderSource / SkewCallStream DumpExplain.
  {
    const Schema w_in(
        "wi", {Column("v", ValueType::kInt64), Column("u", ValueType::kInt64),
               Column("p", ValueType::kVarChar)});
    const Schema w_out(
        "wo",
        {Column("v", ValueType::kInt64), Column("u", ValueType::kInt64),
         Column("p", ValueType::kVarChar), Column("w", ValueType::kNull)});
    const Expression v = ColumnValueExp("v");
    const Expression u = ColumnValueExp("u");
    const WindowFrameBound p1{.type = WindowFrameBoundType::kOffsetPreceding,
                              .offset = ConstantValueExp(Value(int64_t{1}))};
    const WindowFrameBound f1{.type = WindowFrameBoundType::kOffsetFollowing,
                              .offset = ConstantValueExp(Value(int64_t{1}))};
    const WindowFrameBound ub_p{
        .type = WindowFrameBoundType::kUnboundedPreceding, .offset = nullptr};
    const WindowFrameBound cur{.type = WindowFrameBoundType::kCurrentRow,
                               .offset = nullptr};
    const std::vector<WindowOrderTerm> ord{
        WindowOrderTerm{.expression = v, .ascending = true}};
    const std::string wpad(300, 'w');
    std::vector<Row> wrows;
    wrows.reserve(240);
    for (int64_t i = 0; i < 240; ++i) {
      wrows.push_back(Row({Value(i + 1), Value(i + 10).WithUnsigned(),
                           Value(wpad + std::to_string(i))}));
    }
    const TestKnobsGuard budget(64ULL << 10, true);
    for (const Expression& call : {
             MakeWindowCall("AVG", {v}, ord, WindowFrameUnit::kRows, p1, f1,
                            true),
             MakeWindowCall("AVG", {u}, ord, WindowFrameUnit::kRows, p1, f1,
                            true),
             MakeWindowCall("SUM", {v}, {}, WindowFrameUnit::kRange, ub_p, cur,
                            true),
         }) {
      TransactionContext txn = db->BeginContext();
      auto sink = std::make_shared<OocWindowSink>(
          w_in, w_out, std::vector<NamedExpression>{{"w", call}},
          /*preserve_input_order=*/true, /*spill_capable=*/true, 64ULL << 10);
      PipelineContext pctx(&txn, QueryMemoryGrant{}, 64ULL << 10, {});
      ASSERT_EQ(sink->Init(&pctx, 1), Status::kSuccess);
      DataChunk chunk;
      chunk.Reset(w_in, wrows.size());
      for (const Row& r : wrows) {
        chunk.Append(r, RowPosition());
      }
      ASSERT_EQ(TestConsumeChunk(*sink, &pctx, 0, chunk), Status::kSuccess);
      auto src_or = sink->Finalize(&pctx);
      ASSERT_EQ(src_or.GetStatus(), Status::kSuccess);
      std::ostringstream exp;
      src_or.Value()->DumpExplain(exp, 0);
      EXPECT_NE(exp.str().find("WindowExecutor"), std::string::npos);
      ASSERT_EQ(src_or.Value()->Open(&pctx), Status::kSuccess);
      DataChunk out_c;
      size_t total = 0;
      while (true) {
        auto nb = TestNextChunk(*src_or.Value(), &pctx, &out_c, 64);
        ASSERT_EQ(nb.GetStatus(), Status::kSuccess);
        if (!nb.Value()) {
          break;
        }
        total += out_c.Size();
      }
      EXPECT_EQ(total, wrows.size());
      EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);
    }
  }

  // 4. OocRecursiveCteSource coercions (INT->DOUBLE, STR->DATE, INT->STR) &
  //    late case-insensitive collation promotion under spilled UNION DISTINCT.
  {
    SqlEngine eng(*db);
    const TestKnobsGuard budget(8192, true);
    for (const char* sql : {
             "WITH RECURSIVE r AS ("
             "  SELECT 1 AS a, 1.5 AS b, DATE '1995-01-01' AS d, 'x' AS s "
             "  UNION ALL "
             "  SELECT a + 1, a, '1995-01-02', a FROM r WHERE a < 4"
             ") SELECT COUNT(*) FROM r;",
             "WITH RECURSIVE r AS ("
             "  SELECT 1 AS n, '' AS s "
             "  UNION DISTINCT "
             "  SELECT n + 1, CASE WHEN n > 30 THEN "
             "    COLLATE(RPAD(CAST(n AS STRING), 1200, 'c'), 'und:ci') "
             "    ELSE RPAD(CAST(n AS STRING), 1200, 'x') END "
             "  FROM r WHERE n < 45"
             ") SELECT COUNT(*) FROM r;",
         }) {
      TransactionContext ro = db->BeginReadOnlyContext();
      auto res_or = eng.Execute(ro, sql);
      ASSERT_EQ(res_or.GetStatus(), Status::kSuccess) << sql << eng.LastError();
      const auto rows = res_or.Value().Collect();
      ASSERT_EQ(res_or.Value().GetStatus(), Status::kSuccess) << sql;
      EXPECT_FALSE(rows.empty());
      EXPECT_EQ(ro.Abort(), Status::kSuccess);
    }
  }

  // 5. kDynamicNthRange exclusion/where/ignore_nulls paths (3005-3051),
  //    OocConcatSource Explain/DumpExplain, and OocApplySource IdenticalValue
  //    LRU key equality across DOUBLE/DATE/VARCHAR/NULL.
  {
    const Schema nw_in(
        "nwi",
        {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
         Column("n", ValueType::kInt64), Column("p", ValueType::kVarChar)});
    const Schema nw_out(
        "nwo",
        {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
         Column("n", ValueType::kInt64), Column("p", ValueType::kVarChar),
         Column("w", ValueType::kNull)});
    const Expression k = ColumnValueExp("k");
    const Expression v = ColumnValueExp("v");
    const Expression n = ColumnValueExp("n");
    const WindowFrameBound p1{.type = WindowFrameBoundType::kOffsetPreceding,
                              .offset = ConstantValueExp(Value(int64_t{1}))};
    const WindowFrameBound f1{.type = WindowFrameBoundType::kOffsetFollowing,
                              .offset = ConstantValueExp(Value(int64_t{1}))};
    const std::vector<WindowOrderTerm> ord{
        WindowOrderTerm{.expression = k, .ascending = true}};
    const std::string nw_pad(280, 'n');
    std::vector<Row> nw_rows;
    nw_rows.reserve(240);
    for (int64_t i = 0; i < 240; ++i) {
      nw_rows.push_back(
          Row({Value(i / 3), (i % 5 == 0) ? Value() : Value(i + 1),
               Value(1 + (i % 2)), Value(nw_pad + std::to_string(i))}));
    }
    const TestKnobsGuard budget(64ULL << 10, true);
    for (WindowFrameExclusion excl :
         {WindowFrameExclusion::kCurrentRow, WindowFrameExclusion::kGroup,
          WindowFrameExclusion::kTies}) {
      Expression call = MakeWindowCall("NTH_VALUE", {v, n}, ord,
                                       WindowFrameUnit::kRange, p1, f1, true);
      auto wc = std::dynamic_pointer_cast<WindowFunctionCallExpression>(
          std::const_pointer_cast<ExpressionBase>(call));
      wc->ignore_nulls = true;
      wc->exclusion = excl;
      wc->where_filter = BinaryExpressionExp(
          n, BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));
      TransactionContext txn = db->BeginContext();
      auto sink = std::make_shared<OocWindowSink>(
          nw_in, nw_out, std::vector<NamedExpression>{{"w", Expression(wc)}},
          /*preserve_input_order=*/false, /*spill_capable=*/true, 64ULL << 10);
      Status st;
      const auto out = ExecuteSink(nw_out, nw_rows, sink, &st, nullptr, &txn);
      EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);
      ASSERT_EQ(st, Status::kSuccess);
      EXPECT_EQ(out.size(), nw_rows.size());
    }

    // OocConcatSource Explain/DumpExplain over two streams.
    const Schema cs("cs", {Column("k", ValueType::kInt64)});
    std::vector<OocSetOpInputStream> cinputs;
    cinputs.push_back(
        OocSetOpInputStream{.source = std::make_shared<RowVectorSource>(
                                std::vector<Row>{Row({Value(1)})}),
                            .operators = {},
                            .schema = cs});
    cinputs.push_back(
        OocSetOpInputStream{.source = std::make_shared<RowVectorSource>(
                                std::vector<Row>{Row({Value(2)})}),
                            .operators = {},
                            .schema = cs});
    OocConcatSource concat_src(std::move(cinputs), cs);
    std::ostringstream cexp;
    concat_src.Explain(cexp, 0);
    concat_src.DumpExplain(cexp, 0);
    EXPECT_NE(cexp.str().find("SetOperation"), std::string::npos);

    // Correlated LATERAL over DOUBLE (-0.0, +0.0, NaN), DATE, VARCHAR, NULL
    // with repeating outer tuples hitting EqualRowsExact / IdenticalValue.
    SqlEngine eng(*db);
    {
      TransactionContext setup = db->BeginContext();
      auto cto = eng.Execute(
          setup,
          "CREATE TABLE lru_o (id INT64 PRIMARY KEY, d DOUBLE, dt DATE, "
          "s STRING);");
      ASSERT_EQ(cto.GetStatus(), Status::kSuccess);
      (void)cto.Value().AffectedRows();
      auto ins = eng.Execute(setup,
                             "INSERT INTO lru_o VALUES "
                             "(1, 0.0, DATE '2020-01-01', 'a'), "
                             "(2, 0.0, DATE '2020-01-01', 'a'), "
                             "(3, -0.0, DATE '2020-01-01', 'a'), "
                             "(4, 1.5, DATE '2020-01-02', NULL), "
                             "(5, 1.5, DATE '2020-01-02', NULL), "
                             "(6, CAST('NaN' AS DOUBLE), NULL, 'b');");
      ASSERT_EQ(ins.GetStatus(), Status::kSuccess);
      EXPECT_EQ(ins.Value().AffectedRows(), 6);
      ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
    }
    TransactionContext ro = db->BeginReadOnlyContext();
    auto res = eng.Execute(
        ro,
        "SELECT o.d, b.c FROM (SELECT d, dt, s FROM lru_o) o LEFT JOIN LATERAL "
        "(SELECT COUNT(*) AS c FROM lru_o x "
        " WHERE (x.d = o.d OR x.s = o.s OR o.d IS NULL)) b ON TRUE;");
    ASSERT_EQ(res.GetStatus(), Status::kSuccess) << eng.LastError();
    const auto lrows = res.Value().Collect();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess);
    EXPECT_EQ(lrows.size(), 6U);
    EXPECT_EQ(ro.Abort(), Status::kSuccess);

    // Non-decorrelatable LEFT JOIN LATERAL returning wide rows to force
    // active_inner_spill_ in OocApplySource.
    {
      TransactionContext setup2 = db->BeginContext();
      auto ctw = eng.Execute(
          setup2, "CREATE TABLE lru_w (id INT64 PRIMARY KEY, p STRING);");
      ASSERT_EQ(ctw.GetStatus(), Status::kSuccess);
      (void)ctw.Value().AffectedRows();
      std::string wq = "INSERT INTO lru_w VALUES ";
      const std::string wp(3000, 'w');
      for (int i = 0; i < 12; ++i) {
        if (i > 0) {
          wq += ", ";
        }
        wq += "(" + std::to_string(i) + ", '" + wp + "')";
      }
      wq += ";";
      auto iw = eng.Execute(setup2, wq);
      ASSERT_EQ(iw.GetStatus(), Status::kSuccess);
      EXPECT_EQ(iw.Value().AffectedRows(), 12);
      ASSERT_EQ(setup2.PreCommit(), Status::kSuccess);
    }
    {
      const TestKnobsGuard b2(8192, false);
      TransactionContext ro2 = db->BeginReadOnlyContext();
      auto res2 = eng.Execute(
          ro2,
          "SELECT o.id, b.p FROM lru_w o LEFT JOIN LATERAL "
          "(SELECT p FROM lru_w x WHERE x.id < o.id OR o.id = -1) b ON TRUE "
          "WHERE o.id < 4;");
      ASSERT_EQ(res2.GetStatus(), Status::kSuccess) << eng.LastError();
      const auto r2 = res2.Value().Collect();
      ASSERT_EQ(res2.Value().GetStatus(), Status::kSuccess);
      EXPECT_EQ(r2.size(), 7U);
      EXPECT_EQ(ro2.Abort(), Status::kSuccess);
    }
  }

  // 6. StreamingWindowAggState MIN/MAX prefix + IsStaticScalarExpr AST cases +
  //    OocSetOpOutputSource Explain + OocHashBuildSink semi_seen_keys_.
  {
    const Schema wi(
        "swm", {Column("k", ValueType::kInt64), Column("d", ValueType::kDouble),
                Column("p", ValueType::kVarChar)});
    const Schema wo(
        "swmo",
        {Column("k", ValueType::kInt64), Column("d", ValueType::kDouble),
         Column("p", ValueType::kVarChar), Column("w", ValueType::kNull)});
    const Expression k = ColumnValueExp("k");
    const Expression d = ColumnValueExp("d");
    const WindowFrameBound ub_p{
        .type = WindowFrameBoundType::kUnboundedPreceding, .offset = nullptr};
    const WindowFrameBound p_dyn{
        .type = WindowFrameBoundType::kOffsetPreceding,
        .offset = FunctionCallExp(
            "ABS",
            {CastExpressionExp(ConstantValueExp(Value(int64_t{1})), "INT64")})};
    const WindowFrameBound cur{.type = WindowFrameBoundType::kCurrentRow,
                               .offset = nullptr};
    const std::vector<WindowOrderTerm> ord{
        WindowOrderTerm{.expression = k, .ascending = true}};
    const std::string wpad(280, 'm');
    std::vector<Row> rows;
    for (int64_t i = 0; i < 240; ++i) {
      Value dv = (i == 5 || i == 100)
                     ? Value(std::numeric_limits<double>::quiet_NaN())
                     : Value(100.0 - static_cast<double>(i % 20));
      rows.push_back(Row({Value(i), dv, Value(wpad + std::to_string(i))}));
    }
    const TestKnobsGuard budget(64ULL << 10, true);
    for (const Expression& call : {
             MakeWindowCall("MIN", {d}, ord, WindowFrameUnit::kRows, ub_p, cur,
                            true),
             MakeWindowCall("MAX", {d}, ord, WindowFrameUnit::kRows, ub_p, cur,
                            true),
             MakeWindowCall("SUM", {d}, ord, WindowFrameUnit::kRows, p_dyn, cur,
                            true),
         }) {
      TransactionContext txn = db->BeginContext();
      auto sink = std::make_shared<OocWindowSink>(
          wi, wo, std::vector<NamedExpression>{{"w", call}},
          /*preserve_input_order=*/false, /*spill_capable=*/true, 64ULL << 10);
      Status st;
      const auto out = ExecuteSink(wo, rows, sink, &st, nullptr, &txn);
      EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);
      ASSERT_EQ(st, Status::kSuccess);
      EXPECT_EQ(out.size(), rows.size());
    }

    // OocSetOpOutputSource Explain/DumpExplain + OocHashBuildSink
    // semi_reduction without domain filter (bytes key -> semi_seen_keys_ cap).
    const Schema ks("ks", {Column("k", ValueType::kVarChar)});
    std::vector<Row> b_rows;
    std::vector<Row> p_rows;
    const std::string bpad(900, 'k');
    for (int i = 0; i < 60; ++i) {
      b_rows.push_back(Row({Value(bpad + std::to_string(i % 45))}));
      if (i < 15) {
        p_rows.push_back(Row({Value(bpad + std::to_string(i))}));
      }
    }
    OocHashJoinSpec hspec;
    hspec.left_cols = {0};
    hspec.right_cols = {0};
    hspec.left_schema = ks;
    hspec.right_schema = ks;
    hspec.kind = JoinKind::kSemi;
    hspec.key_null_safe = {false};
    hspec.build_left = false;
    hspec.semi_reduction = true;
    auto hctx = std::make_shared<OocHashJoinContext>(hspec);
    PipelineGraph hg;
    hg.output_schema = ks;
    hg.min_grant_bytes = 65536;
    hg.estimated_grant_bytes = 65536;
    hg.stages.push_back(PipelineStage{
        .id = 0,
        .name = "Build",
        .source = std::make_shared<RowVectorSource>(b_rows),
        .operators = {},
        .sink = std::make_shared<OocHashBuildSink>(hctx, "SemiBuildCov"),
        .output_binding = nullptr,
    });
    hg.stages.push_back(PipelineStage{
        .id = 1,
        .name = "Probe",
        .source = std::make_shared<OocAdaptiveHashProbeSource>(
            hctx, std::make_shared<RowVectorSource>(p_rows),
            std::vector<std::shared_ptr<PipelineOperator>>{}, "SemiProbeCov"),
        .operators = {},
        .sink = nullptr,
        .output_binding = nullptr,
    });
    TransactionContext htxn = db->BeginContext();
    PipelineExecutor hexec(&htxn, std::move(hg));
    const auto hout = DrainExecutor(&hexec);
    EXPECT_EQ(hexec.GetStatus(), Status::kSuccess);
    EXPECT_EQ(hout.size(), 15U);
    EXPECT_EQ(htxn.txn_.Abort(), Status::kSuccess);

    // OocSetOpOutputSource Explain/DumpExplain via OocSetOpCoordinator.
    {
      auto coord = std::make_shared<OocSetOpCoordinator>(
          SetOperationKind::kUnion, ks, std::vector<Schema>{ks, ks});
      PipelineContext sctx(&htxn, QueryMemoryGrant{}, 16384, {});
      OocSetOpInputSink s0(coord, 0, false,
                           std::make_shared<RowVectorSource>(p_rows));
      OocSetOpInputSink s1(coord, 1, true,
                           std::make_shared<RowVectorSource>(p_rows));
      ASSERT_EQ(s0.Init(&sctx, 1), Status::kSuccess);
      ASSERT_EQ(s1.Init(&sctx, 1), Status::kSuccess);
      (void)s0.Finalize(&sctx);
      auto out_src = s1.Finalize(&sctx);
      ASSERT_EQ(out_src.GetStatus(), Status::kSuccess);
      std::ostringstream so_exp;
      out_src.Value()->Explain(so_exp, 0);
      out_src.Value()->DumpExplain(so_exp, 2);
      EXPECT_NE(so_exp.str().find("SetOperation"), std::string::npos);
    }

    // Partitioned OocWindowSink mixing small in-memory partitions and a skewed
    // partition exercises WindowGroupEmitSource active_mem_rows_ (3647-3664),
    // plus empty-frame ROWS BETWEEN 3 PRECEDING AND 2 PRECEDING on MIN.
    {
      const Schema pwi("pwi", {Column("part", ValueType::kInt64),
                               Column("k", ValueType::kInt64),
                               Column("p", ValueType::kVarChar)});
      const Schema pwo(
          "pwo",
          {Column("part", ValueType::kInt64), Column("k", ValueType::kInt64),
           Column("p", ValueType::kVarChar), Column("w", ValueType::kNull)});
      std::vector<Row> prows;
      const std::string ppad(300, 'p');
      prows.reserve(6);
      for (int64_t i = 0; i < 6; ++i) {
        prows.push_back(Row({Value(int64_t{0}), Value(i), Value("sm")}));
      }
      for (int64_t i = 0; i < 200; ++i) {
        prows.push_back(Row(
            {Value(int64_t{1}), Value(i), Value(ppad + std::to_string(i))}));
      }
      const WindowFrameBound p3{.type = WindowFrameBoundType::kOffsetPreceding,
                                .offset = ConstantValueExp(Value(int64_t{3}))};
      const WindowFrameBound p2{.type = WindowFrameBoundType::kOffsetPreceding,
                                .offset = ConstantValueExp(Value(int64_t{2}))};
      Expression pw =
          MakeWindowCall("MIN", {ColumnValueExp("k")},
                         {WindowOrderTerm{.expression = ColumnValueExp("k"),
                                          .ascending = true}},
                         WindowFrameUnit::kRows, p3, p2, true);
      std::dynamic_pointer_cast<WindowFunctionCallExpression>(
          std::const_pointer_cast<ExpressionBase>(pw))
          ->partition_by.push_back(ColumnValueExp("part"));
      TransactionContext ptxn = db->BeginContext();
      auto psink = std::make_shared<OocWindowSink>(
          pwi, pwo, std::vector<NamedExpression>{{"w", pw}},
          /*preserve_input_order=*/false, /*spill_capable=*/true, 32ULL << 10);
      Status pst;
      const auto pout = ExecuteSink(pwo, prows, psink, &pst, nullptr, &ptxn);
      EXPECT_EQ(ptxn.txn_.Abort(), Status::kSuccess);
      ASSERT_EQ(pst, Status::kSuccess);
      EXPECT_EQ(pout.size(), prows.size());
    }

    // OocMergeAppendSource (ordered K-way UNION ALL merge) + Explain.
    {
      const Schema ms("ms", {Column("k", ValueType::kInt64),
                             Column("v", ValueType::kDouble)});
      std::vector<OocSetOpInputStream> m_in;
      m_in.push_back(OocSetOpInputStream{
          .source = std::make_shared<RowVectorSource>(std::vector<Row>{
              Row({Value(), Value(1.0)}), Row({Value(int64_t{1}), Value(1.0)}),
              Row({Value(int64_t{3}), Value(3.0)})}),
          .operators = {},
          .schema = ms});
      m_in.push_back(OocSetOpInputStream{
          .source = std::make_shared<RowVectorSource>(
              std::vector<Row>{Row({Value(int64_t{2}), Value(2.0)}),
                               Row({Value(int64_t{4}), Value(4.0)})}),
          .operators = {},
          .schema = ms});
      OocMergeAppendSource merge_src(
          std::move(m_in),
          {OocSortSink::KeySpec{.expression = ColumnValueExp("k"),
                                .ascending = true,
                                .nulls_first = true,
                                .column_slot = 0}},
          ms);
      std::ostringstream mexp;
      merge_src.Explain(mexp, 0);
      merge_src.DumpExplain(mexp, 2);
      EXPECT_NE(mexp.str().find("MergeAppend"), std::string::npos);
      PipelineContext mctx(nullptr, QueryMemoryGrant{}, 16384, {});
      ASSERT_EQ(merge_src.Open(&mctx), Status::kSuccess);
      DataChunk mchunk;
      size_t mrows = 0;
      while (true) {
        auto mb = TestNextChunk(merge_src, &mctx, &mchunk, 2);
        ASSERT_EQ(mb.GetStatus(), Status::kSuccess);
        if (!mb.Value()) {
          break;
        }
        mrows += mchunk.Size();
      }
      EXPECT_EQ(mrows, 5U);
    }

    // EXPLAIN SELECT COUNT(*) on unindexed/empty table exercises
    // PipelineExecutor stage exact-row fast-path dump
    // (pipeline_ir.cpp:272-292).
    SqlEngine eng(*db);
    TransactionContext ro = db->BeginReadOnlyContext();
    auto ex = eng.Execute(ro, "EXPLAIN SELECT COUNT(*) FROM lru_w;");
    ASSERT_EQ(ex.GetStatus(), Status::kSuccess);
    (void)ex.Value().Collect();
    EXPECT_EQ(ro.Abort(), Status::kSuccess);
  }

  db->DeleteAll();
}

TEST(PipelineP3bTest, OocSetOpCoercionAndSkewSpillCoverage) {
  const std::string prefix = "p3b_setop_cov_" + RandomString();
  auto db_or = Database::Create(prefix);
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();

  {
    TransactionContext txn = db->BeginContext();

    // OocConcatSource with mixed schemas -> CommonSetValueType +
    // CoerceChunkToSchema + max_rows == 0 + Explain.
    const Schema s_int_str(
        "s0", {Column("a", ValueType::kInt64), Column("b", ValueType::kVarChar),
               Column("c", ValueType::kVarChar)});
    const Schema s_dbl_date(
        "s1", {Column("a", ValueType::kDouble), Column("b", ValueType::kDate),
               Column("c", ValueType::kVarChar)});
    const Schema s_out(
        "sout", {Column("a", ValueType::kDouble), Column("b", ValueType::kDate),
                 Column("c", ValueType::kVarChar)});

    std::vector<OocSetOpInputStream> concat_in;
    concat_in.push_back(OocSetOpInputStream{
        .source = std::make_shared<RowVectorSource>(std::vector<Row>{
            Row({Value(static_cast<int64_t>(uint64_t{1} << 63)).WithUnsigned(),
                 Value("2026-01-15"), Value("7")}),
            Row({Value(), Value(), Value()})}),
        .operators = {},
        .schema = s_int_str});
    concat_in.push_back(OocSetOpInputStream{
        .source = std::make_shared<RowVectorSource>(std::vector<Row>{
            Row({Value(1.5), Value::Date("2026-01-16"), Value("tag")})}),
        .operators = {},
        .schema = s_dbl_date});
    OocConcatSource concat(std::move(concat_in), s_out);
    std::ostringstream cexp;
    concat.Explain(cexp, 0);
    concat.DumpExplain(cexp, 2);
    EXPECT_NE(cexp.str().find("SetOperation"), std::string::npos);

    PipelineContext cctx(&txn, QueryMemoryGrant{}, 16384, {});
    DataChunk chunk;
    auto zero_res = TestNextChunk(concat, &cctx, &chunk, 0);
    ASSERT_EQ(zero_res.GetStatus(), Status::kSuccess);
    EXPECT_FALSE(zero_res.Value());

    size_t total = 0;
    while (true) {
      auto step = TestNextChunk(concat, &cctx, &chunk, 2);
      ASSERT_EQ(step.GetStatus(), Status::kSuccess);
      if (!step.Value()) {
        break;
      }
      total += chunk.Size();
    }
    EXPECT_EQ(total, 3U);

    // Incompatible numeric-to-string coercion is rejected (#39099).
    const Schema s_incompat_int("sinc", {Column("a", ValueType::kInt64),
                                         Column("b", ValueType::kVarChar),
                                         Column("c", ValueType::kInt64)});
    std::vector<OocSetOpInputStream> incompat_in;
    incompat_in.push_back(OocSetOpInputStream{
        .source = std::make_shared<RowVectorSource>(std::vector<Row>{
            Row({Value(int64_t{1}), Value("2026-01-15"), Value(int64_t{7})})}),
        .operators = {},
        .schema = s_incompat_int});
    incompat_in.push_back(OocSetOpInputStream{
        .source = std::make_shared<RowVectorSource>(std::vector<Row>{
            Row({Value(1.5), Value::Date("2026-01-16"), Value("tag")})}),
        .operators = {},
        .schema = s_dbl_date});
    OocConcatSource incompat_src(std::move(incompat_in), s_out);
    EXPECT_EQ(incompat_src.Open(&cctx), Status::kInvalidArgument);

    // Coercion error cases: column mismatch and bad date string.
    const Schema s_short("sshort", {Column("a", ValueType::kInt64)});
    std::vector<OocSetOpInputStream> bad_cols;
    bad_cols.push_back(OocSetOpInputStream{
        .source = std::make_shared<RowVectorSource>(std::vector<Row>{
            Row({Value(int64_t{1}), Value("2026-01-01"), Value("2")})}),
        .operators = {},
        .schema = s_int_str});
    bad_cols.push_back(
        OocSetOpInputStream{.source = std::make_shared<RowVectorSource>(
                                std::vector<Row>{Row({Value(int64_t{3})})}),
                            .operators = {},
                            .schema = s_short});
    OocConcatSource bad_col_src(std::move(bad_cols), s_out);
    EXPECT_EQ(bad_col_src.Open(&cctx), Status::kInvalidArgument);

    std::vector<OocSetOpInputStream> bad_date;
    bad_date.push_back(OocSetOpInputStream{
        .source = std::make_shared<RowVectorSource>(std::vector<Row>{
            Row({Value(int64_t{1}), Value("not-a-date"), Value("1")})}),
        .operators = {},
        .schema = s_int_str});
    bad_date.push_back(OocSetOpInputStream{
        .source = std::make_shared<RowVectorSource>(std::vector<Row>{}),
        .operators = {},
        .schema = s_dbl_date});
    OocConcatSource bad_date_src(std::move(bad_date), s_out);
    ASSERT_EQ(bad_date_src.Open(&cctx), Status::kSuccess);
    auto bd_res = TestNextChunk(bad_date_src, &cctx, &chunk, 8);
    EXPECT_FALSE(bd_res.HasValue());

    // OocSetOpCoordinator: forced spill + LoadHashLeaf grant exhaustion ->
    // skew_fallback + PumpSkewSorter, plus Double (-0.0 / NaN), Array,
    // Interval, and case-insensitive VarChar keys.
    const Schema skew_schema(
        "skew",
        {Column("k", ValueType::kVarChar), Column("d", ValueType::kDouble),
         Column("arr", ValueType::kArray), Column("iv", ValueType::kInterval)});
    std::vector<Row> left_rows;
    std::vector<Row> right_rows;
    const std::string pad(1400, 's');
    Value ci_hi("Alpha_" + pad);
    ci_hi.SetCollation(2);
    Value ci_lo("alpha_" + pad);
    ci_lo.SetCollation(2);
    Value arr_v = Value::Array({Value(int64_t{1}), Value(int64_t{2})}, "INT64");
    Value iv_v = Value::Interval({.days = 1});
    left_rows.push_back(Row({ci_hi, Value(-0.0), arr_v, iv_v}));
    right_rows.push_back(Row({ci_lo, Value(0.0), arr_v, iv_v}));
    left_rows.push_back(Row({ci_hi, Value(NAN), arr_v, iv_v}));
    right_rows.push_back(Row({ci_lo, Value(NAN), arr_v, iv_v}));
    for (int i = 0; i < 64; ++i) {
      std::string key = pad + "_item_" + std::to_string(i);
      left_rows.push_back(Row({Value(std::string(key)),
                               Value(static_cast<double>(i)), arr_v, iv_v}));
      if (i % 2 == 0) {
        right_rows.push_back(Row({Value(std::string(key)),
                                  Value(static_cast<double>(i)), arr_v, iv_v}));
      }
    }
    // Heavy-hitter duplicate key triggers RecursivePartitioner skew fallback
    // (`leaf.skew_fallback = true`) and ExternalSorter PumpSkewSorter.
    for (int i = 0; i < 128; ++i) {
      left_rows.push_back(
          Row({Value(pad + "_heavy"), Value(99.0), arr_v, iv_v}));
      if (i < 64) {
        right_rows.push_back(
            Row({Value(pad + "_heavy"), Value(99.0), arr_v, iv_v}));
      }
    }

    for (const SetOperationKind kind :
         {SetOperationKind::kIntersectAll, SetOperationKind::kExceptAll,
          SetOperationKind::kExcept}) {
      auto grant_or = QueryMemoryCoordinator::Global().AcquireGrant(65536, 0);
      ASSERT_EQ(grant_or.GetStatus(), Status::kSuccess);
      PipelineContext sctx(&txn, grant_or.MoveValue(), 16384, {});
      auto coord = std::make_shared<OocSetOpCoordinator>(
          kind, skew_schema, std::vector<Schema>{skew_schema, skew_schema});
      OocSetOpInputSink s0(coord, 0, false,
                           std::make_shared<RowVectorSource>(left_rows));
      OocSetOpInputSink s1(coord, 1, true,
                           std::make_shared<RowVectorSource>(right_rows));
      ASSERT_EQ(s0.Init(&sctx, 1), Status::kSuccess);
      ASSERT_EQ(s1.Init(&sctx, 1), Status::kSuccess);
      auto feed_rows = [&](OocSetOpInputSink* sink,
                           const std::vector<Row>& rows) {
        DataChunk batch;
        for (size_t off = 0; off < rows.size(); off += 8) {
          batch.Reset(skew_schema, 8);
          for (size_t i = off; i < std::min(rows.size(), off + 8); ++i) {
            batch.Append(rows[i], RowPosition());
          }
          ASSERT_EQ(TestConsumeChunk(*sink, &sctx, 0, batch), Status::kSuccess);
        }
      };
      feed_rows(&s0, left_rows);
      feed_rows(&s1, right_rows);
      ASSERT_EQ(s0.Finalize(&sctx).GetStatus(), Status::kSuccess);
      auto out_or = s1.Finalize(&sctx);
      ASSERT_EQ(out_or.GetStatus(), Status::kSuccess);
      size_t emitted = 0;
      DataChunk sc;
      while (true) {
        auto nb = TestNextChunk(*out_or.Value(), &sctx, &sc, 7);
        ASSERT_EQ(nb.GetStatus(), Status::kSuccess);
        if (!nb.Value()) {
          break;
        }
        emitted += sc.Size();
      }
      EXPECT_GT(emitted, 0U);
    }

    // Type-widening after spill (INT64 then DOUBLE in second batch).
    {
      const Schema s_any("sany", {Column("a", ValueType::kNull),
                                  Column("p", ValueType::kVarChar)});
      const Schema s_out_wide("swide", {Column("a", ValueType::kDouble),
                                        Column("p", ValueType::kVarChar)});
      auto grant_or = QueryMemoryCoordinator::Global().AcquireGrant(65536, 0);
      ASSERT_EQ(grant_or.GetStatus(), Status::kSuccess);
      PipelineContext sctx(&txn, grant_or.MoveValue(), 16384, {});
      auto coord = std::make_shared<OocSetOpCoordinator>(
          SetOperationKind::kUnion, s_out_wide,
          std::vector<Schema>{s_any, s_any});
      OocSetOpInputSink s0(coord, 0, false, nullptr);
      OocSetOpInputSink s1(coord, 1, true, nullptr);
      ASSERT_EQ(s0.Init(&sctx, 1), Status::kSuccess);
      ASSERT_EQ(s1.Init(&sctx, 1), Status::kSuccess);
      DataChunk c0;
      c0.Reset(Schema("c0", {Column("a", ValueType::kInt64),
                             Column("p", ValueType::kVarChar)}),
               64);
      const std::string p500(500, 'w');
      for (int i = 0; i < 60; ++i) {
        c0.Append(Row({Value(int64_t{i}), Value(p500 + std::to_string(i))}),
                  RowPosition());
      }
      ASSERT_EQ(TestConsumeChunk(s0, &sctx, 0, c0), Status::kSuccess);
      DataChunk c1;
      c1.Reset(Schema("c1", {Column("a", ValueType::kDouble),
                             Column("p", ValueType::kVarChar)}),
               4);
      c1.Append(Row({Value(1.0), Value(p500 + "1")}), RowPosition());
      ASSERT_EQ(TestConsumeChunk(s1, &sctx, 0, c1), Status::kSuccess);
      (void)s0.Finalize(&sctx);
      auto out_or = s1.Finalize(&sctx);
      ASSERT_EQ(out_or.GetStatus(), Status::kSuccess);
      DataChunk sc;
      size_t rows = 0;
      while (true) {
        auto nb = TestNextChunk(*out_or.Value(), &sctx, &sc, 16);
        ASSERT_EQ(nb.GetStatus(), Status::kSuccess);
        if (!nb.Value()) {
          break;
        }
        rows += sc.Size();
      }
      EXPECT_EQ(rows, 60U);
    }

    // OocGroupAggSink global multi-distinct skew fallback (COUNT(DISTINCT s),
    // SUM(DISTINCT x), SUM(x) with empty group keys under tight budget).
    {
      const Schema ag_in("ag_in", {Column("s", ValueType::kVarChar),
                                   Column("x", ValueType::kInt64)});
      const Schema ag_out("ag_out", {Column("cnt", ValueType::kInt64),
                                     Column("sdist", ValueType::kInt64),
                                     Column("stot", ValueType::kInt64)});
      std::vector<Expression> agg_exps{
          std::make_shared<AggregateExpression>(AggregationType::kCount,
                                                ColumnValueExp("s"),
                                                /*distinct=*/true),
          std::make_shared<AggregateExpression>(AggregationType::kSum,
                                                ColumnValueExp("x"),
                                                /*distinct=*/true),
          std::make_shared<AggregateExpression>(AggregationType::kSum,
                                                ColumnValueExp("x"),
                                                /*distinct=*/false),
      };
      auto grant_or = QueryMemoryCoordinator::Global().AcquireGrant(65536, 0);
      ASSERT_EQ(grant_or.GetStatus(), Status::kSuccess);
      PipelineContext actx(&txn, grant_or.MoveValue(), 16384, {});
      auto sink = std::make_shared<OocGroupAggSink>(
          ag_in, std::vector<Expression>{}, std::move(agg_exps), ag_out);
      ASSERT_EQ(sink->Init(&actx, 1), Status::kSuccess);
      const std::string apad(800, 'a');
      DataChunk ac;
      for (int i = 0; i < 120; ++i) {
        if (i % 16 == 0) {
          if (!ac.Empty()) {
            ASSERT_EQ(TestConsumeChunk(*sink, &actx, 0, ac), Status::kSuccess);
          }
          ac.Reset(ag_in, 16);
        }
        ac.Append(Row({Value(apad + std::to_string(i)),
                       Value(static_cast<int64_t>(i % 10))}),
                  RowPosition());
      }
      if (!ac.Empty()) {
        ASSERT_EQ(TestConsumeChunk(*sink, &actx, 0, ac), Status::kSuccess);
      }
      auto aout_or = sink->Finalize(&actx);
      ASSERT_EQ(aout_or.GetStatus(), Status::kSuccess);
      ASSERT_EQ(aout_or.Value()->Open(&actx), Status::kSuccess);
      DataChunk res_c;
      size_t got_rows = 0;
      while (true) {
        auto nb = TestNextChunk(*aout_or.Value(), &actx, &res_c, 8);
        ASSERT_EQ(nb.GetStatus(), Status::kSuccess);
        if (!nb.Value()) {
          break;
        }
        got_rows += res_c.Size();
      }
      EXPECT_EQ(got_rows, 1U);
    }

    EXPECT_EQ(txn.Abort(), Status::kSuccess);
  }

  db->DeleteAll();
}

TEST(PipelineP3bTest,
     PredicateTransferJoinShapesCompositeStringChainAndSafety) {
  const std::string prefix = "p3b_pt_shapes_" + RandomString();
  auto db_or = Database::Create(prefix);
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();

  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine eng(*db);
    ASSERT_TRUE(eng.Execute(ctx,
                            "CREATE TABLE fact (id INT64, k1 INT64, k2 INT64, "
                            "skey VARCHAR, payload INT64)")
                    .HasValue());
    ASSERT_TRUE(
        eng.Execute(ctx,
                    "CREATE TABLE dim_comp (k1 INT64, k2 INT64, skey VARCHAR, "
                    "w INT64)")
            .HasValue());
    ASSERT_TRUE(
        eng.Execute(ctx, "CREATE TABLE dim1 (id INT64, tag INT64)").HasValue());
    ASSERT_TRUE(
        eng.Execute(ctx, "CREATE TABLE dim2 (id INT64, tag INT64)").HasValue());
    ASSERT_TRUE(eng.Execute(ctx, "CREATE TABLE t_null_a (id INT64, k INT64)")
                    .HasValue());
    ASSERT_TRUE(eng.Execute(ctx, "CREATE TABLE t_null_b (id INT64, k INT64)")
                    .HasValue());
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  constexpr int64_t kFactRows = 2000;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, fact, db->GetTable(ctx, "fact"));
    for (int64_t i = 0; i < kFactRows; ++i) {
      const int64_t k1 = i % 100;
      const int64_t k2 = i % 50;
      const std::string skey = "key_" + std::to_string(i % 200);
      ASSERT_EQ(
          fact.Insert(ctx.txn_, Row({Value(i), Value(k1), Value(k2),
                                     Value(std::string(skey)), Value(i * 3)}))
              .GetStatus(),
          Status::kSuccess);
    }
    ASSIGN_OR_ASSERT_FAIL(Table, dim_comp, db->GetTable(ctx, "dim_comp"));
    for (int64_t i = 0; i < 5; ++i) {
      const std::string skey = "key_" + std::to_string(i);
      ASSERT_EQ(
          dim_comp
              .Insert(ctx.txn_, Row({Value(i), Value(i),
                                     Value(std::string(skey)), Value(10 + i)}))
              .GetStatus(),
          Status::kSuccess);
    }
    ASSIGN_OR_ASSERT_FAIL(Table, dim1, db->GetTable(ctx, "dim1"));
    for (int64_t i = 1; i <= 5; ++i) {
      ASSERT_EQ(
          dim1.Insert(ctx.txn_, Row({Value(i), Value(i * 10)})).GetStatus(),
          Status::kSuccess);
    }
    ASSIGN_OR_ASSERT_FAIL(Table, dim2, db->GetTable(ctx, "dim2"));
    for (int64_t i = 1; i <= 4; ++i) {
      ASSERT_EQ(
          dim2.Insert(ctx.txn_, Row({Value(i), Value(i * 100)})).GetStatus(),
          Status::kSuccess);
    }
    ASSIGN_OR_ASSERT_FAIL(Table, na, db->GetTable(ctx, "t_null_a"));
    ASSIGN_OR_ASSERT_FAIL(Table, nb, db->GetTable(ctx, "t_null_b"));
    ASSERT_EQ(
        na.Insert(ctx.txn_, Row({Value(int64_t{1}), Value()})).GetStatus(),
        Status::kSuccess);
    ASSERT_EQ(na.Insert(ctx.txn_, Row({Value(int64_t{2}), Value(int64_t{7})}))
                  .GetStatus(),
              Status::kSuccess);
    ASSERT_EQ(
        nb.Insert(ctx.txn_, Row({Value(int64_t{10}), Value()})).GetStatus(),
        Status::kSuccess);
    ASSERT_EQ(nb.Insert(ctx.txn_, Row({Value(int64_t{20}), Value(int64_t{7})}))
                  .GetStatus(),
              Status::kSuccess);
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  // Collect table statistics so the Cascades optimizer knows `fact` is much
  // larger than `dim_comp`/`dim1`/`dim2` and enables dynamic filter pushdown.
  auto analyze_tables = [&](std::initializer_list<const char*> names) {
    TransactionContext actx = db->BeginContext();
    for (const char* tname : names) {
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(actx, tname));
      TableStatistics ts(tbl.GetSchema());
      ASSERT_EQ(ts.Update(actx.txn_, tbl), Status::kSuccess);
      ASSERT_EQ(db->UpdateStatistics(actx, tname, ts), Status::kSuccess);
    }
    ASSERT_EQ(actx.PreCommit(), Status::kSuccess);
  };
  analyze_tables({"fact", "dim_comp", "dim1", "dim2"});

  SqlEngine eng(*db);
  auto run_scalar = [&](const std::string& sql) -> std::vector<Row> {
    TransactionContext rctx = db->BeginReadOnlyContext();
    auto qr = eng.Execute(rctx, sql);
    EXPECT_TRUE(qr.HasValue()) << sql << " -> " << qr.GetStatus();
    if (!qr.HasValue()) {
      return {};
    }
    auto rows = qr.Value().Collect();
    EXPECT_EQ(qr.Value().GetStatus(), Status::kSuccess) << sql;
    return rows;
  };

  // 1. Composite-key inner join: (INT64, INT64) and mixed (INT64, VARCHAR)
  {
    int64_t want_cnt = 0;
    int64_t want_sum = 0;
    for (int64_t i = 0; i < kFactRows; ++i) {
      const int64_t k1 = i % 100;
      const int64_t k2 = i % 50;
      if (k1 >= 0 && k1 < 5 && k2 == k1) {
        ++want_cnt;
        want_sum += (i * 3) + (10 + k1);
      }
    }
    const auto rows = run_scalar(
        "SELECT COUNT(*), SUM(f.payload + d.w) "
        "FROM fact f INNER JOIN dim_comp d ON f.k1 = d.k1 AND f.k2 = d.k2");
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0].AsInt64(), want_cnt);
    EXPECT_EQ(rows[0][1].AsInt64(), want_sum);

    int64_t want_mixed_cnt = 0;
    for (int64_t i = 0; i < kFactRows; ++i) {
      const int64_t k1 = i % 100;
      const int64_t s = i % 200;
      if (k1 >= 0 && k1 < 5 && s == k1) {
        ++want_mixed_cnt;
      }
    }
    ResetRuntimeFilterPushdownTelemetry();
    const auto mixed_id_rows = run_scalar(
        "SELECT f.id FROM fact f INNER JOIN dim_comp d "
        "ON f.k1 = d.k1 AND f.skey = d.skey");
    EXPECT_EQ(static_cast<int64_t>(mixed_id_rows.size()), want_mixed_cnt);
    const auto mixed_tel = GetRuntimeFilterPushdownTelemetry();
    bool saw_mixed_str = false;
    bool saw_mixed_comp = false;
    uint64_t mixed_rejected = 0;
    for (const auto& r : mixed_tel) {
      if (r.table_name == "fact") {
        if (r.is_string) {
          saw_mixed_str = true;
        }
        if (r.is_composite) {
          saw_mixed_comp = true;
        }
        mixed_rejected += r.rejected_rows;
      }
    }
    EXPECT_TRUE(saw_mixed_str);
    EXPECT_TRUE(saw_mixed_comp);
    EXPECT_GT(mixed_rejected, 0U);

    const auto mixed_rows = run_scalar(
        "SELECT COUNT(*) FROM fact f INNER JOIN dim_comp d "
        "ON f.k1 = d.k1 AND f.skey = d.skey");
    ASSERT_EQ(mixed_rows.size(), 1U);
    EXPECT_EQ(mixed_rows[0][0].AsInt64(), want_mixed_cnt);
  }

  // 2. String-key inner join: verify pushdown reaches `fact.skey` and rejects
  // non-matching probe rows at the scan.
  {
    int64_t want_str_cnt = 0;
    for (int64_t i = 0; i < kFactRows; ++i) {
      if ((i % 200) < 5) {
        ++want_str_cnt;
      }
    }
    ResetRuntimeFilterPushdownTelemetry();
    const auto id_rows = run_scalar(
        "SELECT f.id FROM fact f INNER JOIN dim_comp d ON f.skey = d.skey");
    EXPECT_EQ(static_cast<int64_t>(id_rows.size()), want_str_cnt);

    const auto tel = GetRuntimeFilterPushdownTelemetry();
    bool saw_fact_skey = false;
    uint64_t str_rejected = 0;
    for (const auto& r : tel) {
      if (r.table_name == "fact" && r.is_string && r.columns.size() == 1 &&
          r.columns[0] == 3U) {
        saw_fact_skey = true;
        str_rejected += r.rejected_rows;
      }
    }
    EXPECT_TRUE(saw_fact_skey);
    EXPECT_EQ(str_rejected, static_cast<uint64_t>(kFactRows - want_str_cnt));

    const auto rows = run_scalar(
        "SELECT COUNT(*) FROM fact f INNER JOIN dim_comp d "
        "ON f.skey = d.skey");
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0].AsInt64(), want_str_cnt);
  }

  // 3. 3-table chain join: (fact JOIN dim1) JOIN dim2 — verify BOTH dim1 and
  // dim2 push dynamic filters down to `fact` (`k1` col 1 and `k2` col 2).
  {
    int64_t want_chain_cnt = 0;
    int64_t want_chain_sum = 0;
    for (int64_t i = 0; i < kFactRows; ++i) {
      const int64_t k1 = i % 100;
      const int64_t k2 = i % 50;
      if (k1 >= 1 && k1 <= 5 && k2 >= 1 && k2 <= 4) {
        ++want_chain_cnt;
        want_chain_sum += (i * 3) + (k1 * 10) + (k2 * 100);
      }
    }
    ResetRuntimeFilterPushdownTelemetry();
    const auto id_rows = run_scalar(
        "SELECT f.id, d1.tag, d2.tag FROM fact f "
        "INNER JOIN dim1 d1 ON f.k1 = d1.id "
        "INNER JOIN dim2 d2 ON f.k2 = d2.id");
    EXPECT_EQ(static_cast<int64_t>(id_rows.size()), want_chain_cnt);

    const auto tel = GetRuntimeFilterPushdownTelemetry();
    std::unordered_set<slot_t> fact_cols_pushed;
    uint64_t chain_rejected = 0;
    for (const auto& r : tel) {
      if (r.table_name == "fact") {
        for (const slot_t c : r.columns) {
          fact_cols_pushed.insert(c);
        }
        chain_rejected += r.rejected_rows;
      }
    }
    EXPECT_TRUE(fact_cols_pushed.contains(1U));
    EXPECT_TRUE(fact_cols_pushed.contains(2U));
    EXPECT_GT(chain_rejected, 0U);

    const auto rows = run_scalar(
        "SELECT COUNT(*), SUM(f.payload + d1.tag + d2.tag) "
        "FROM fact f "
        "INNER JOIN dim1 d1 ON f.k1 = d1.id "
        "INNER JOIN dim2 d2 ON f.k2 = d2.id");
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0].AsInt64(), want_chain_cnt);
    EXPECT_EQ(rows[0][1].AsInt64(), want_chain_sum);
  }

  // 3b. Correlated composite key: per-column sets accept every probe row, so
  // only the tuple-level composite filter rejects the cross-product rows.
  {
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_TRUE(eng.Execute(ctx, "CREATE TABLE corr_dim (a INT64, b INT64);")
                      .HasValue());
      ASSERT_TRUE(
          eng.Execute(ctx,
                      "CREATE TABLE corr_fact (id INT64 PRIMARY KEY, a INT64, "
                      "b INT64);")
              .HasValue());
      ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
    }
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, cdim, db->GetTable(ctx, "corr_dim"));
      ASSERT_EQ(
          cdim.Insert(ctx.txn_, Row({Value(int64_t{1}), Value(int64_t{10})}))
              .GetStatus(),
          Status::kSuccess);
      ASSERT_EQ(
          cdim.Insert(ctx.txn_, Row({Value(int64_t{2}), Value(int64_t{20})}))
              .GetStatus(),
          Status::kSuccess);
      ASSIGN_OR_ASSERT_FAIL(Table, cfact, db->GetTable(ctx, "corr_fact"));
      ASSERT_EQ(cfact
                    .Insert(ctx.txn_, Row({Value(int64_t{0}), Value(int64_t{1}),
                                           Value(int64_t{10})}))
                    .GetStatus(),
                Status::kSuccess);
      ASSERT_EQ(cfact
                    .Insert(ctx.txn_, Row({Value(int64_t{1}), Value(int64_t{2}),
                                           Value(int64_t{20})}))
                    .GetStatus(),
                Status::kSuccess);
      for (int64_t i = 0; i < 200; ++i) {
        const int64_t a = (i % 2 == 0) ? 1 : 2;
        const int64_t b = (i % 2 == 0) ? 20 : 10;
        ASSERT_EQ(
            cfact.Insert(ctx.txn_, Row({Value(i + 2), Value(a), Value(b)}))
                .GetStatus(),
            Status::kSuccess);
      }
      ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
    }
    analyze_tables({"corr_dim", "corr_fact"});

    ResetRuntimeFilterPushdownTelemetry();
    const auto id_rows = run_scalar(
        "SELECT f.id FROM corr_fact f INNER JOIN corr_dim d "
        "ON f.a = d.a AND f.b = d.b");
    EXPECT_EQ(id_rows.size(), 2U);

    const auto tel = GetRuntimeFilterPushdownTelemetry();
    uint64_t comp_rejected = 0;
    bool saw_comp = false;
    for (const auto& r : tel) {
      if (r.table_name == "corr_fact" && r.is_composite) {
        saw_comp = true;
        comp_rejected += r.rejected_rows;
      }
    }
    EXPECT_TRUE(saw_comp);
    EXPECT_EQ(comp_rejected, 200U);

    const auto rows = run_scalar(
        "SELECT COUNT(*) FROM corr_fact f INNER JOIN corr_dim d "
        "ON f.a = d.a AND f.b = d.b");
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0].AsInt64(), 2);
  }

  // 4a. Safety regression: Outer join preserved rows
  {
    const auto left_rows = run_scalar(
        "SELECT COUNT(*), COUNT(d1.id) FROM fact f "
        "LEFT OUTER JOIN dim1 d1 ON f.k1 = d1.id");
    ASSERT_EQ(left_rows.size(), 1U);
    EXPECT_EQ(left_rows[0][0].AsInt64(), kFactRows);
    EXPECT_EQ(left_rows[0][1].AsInt64(), 100);

    const auto right_rows = run_scalar(
        "SELECT COUNT(*), COUNT(d1.id) FROM dim1 d1 "
        "RIGHT OUTER JOIN fact f ON d1.id = f.k1");
    ASSERT_EQ(right_rows.size(), 1U);
    EXPECT_EQ(right_rows[0][0].AsInt64(), kFactRows);
    EXPECT_EQ(right_rows[0][1].AsInt64(), 100);
  }

  // 4b. Safety regression: NULL-safe equality (IS NOT DISTINCT FROM)
  {
    const auto ns_rows = run_scalar(
        "SELECT COUNT(*) FROM t_null_a a INNER JOIN t_null_b b "
        "ON a.k IS NOT DISTINCT FROM b.k");
    ASSERT_EQ(ns_rows.size(), 1U);
    EXPECT_EQ(ns_rows[0][0].AsInt64(), 2);
  }

  // 4c. Safety regression: Aggregate error observability
  {
    // Surviving row has k1 = 3 -> division by zero MUST surface as an error.
    TransactionContext rctx = db->BeginReadOnlyContext();
    auto err_qr = eng.Execute(rctx,
                              "SELECT SUM(1 / (f.k1 - 3)) FROM fact f "
                              "INNER JOIN dim1 d ON f.k1 = d.id");
    if (err_qr.HasValue()) {
      (void)err_qr.Value().Collect();
      EXPECT_NE(err_qr.Value().GetStatus(), Status::kSuccess);
    } else {
      EXPECT_NE(err_qr.GetStatus(), Status::kSuccess);
    }

    // Zero-producing row k1 = 99 is NOT in dim1 (1..5) -> MUST NOT error.
    const auto ok_rows = run_scalar(
        "SELECT COUNT(1 / (f.k1 - 99)) FROM fact f "
        "INNER JOIN dim1 d ON f.k1 = d.id");
    ASSERT_EQ(ok_rows.size(), 1U);
    EXPECT_EQ(ok_rows[0][0].AsInt64(), 100);
  }

  db->DeleteAll();
}

TEST(PipelineP3bTest,
     FilterExpressionProjectionGathersOnlyNeededColsAndPreservesErrors) {
  const std::string prefix = "p3b_expr_proj_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();

  std::vector<Column> cols = {
      Column("k", ValueType::kInt64), Column("a", ValueType::kInt64),
      Column("b", ValueType::kInt64), Column("x", ValueType::kInt64)};
  for (int i = 0; i < 6; ++i) {
    cols.emplace_back("pad_" + std::to_string(i), ValueType::kVarChar);
  }
  const Schema wide_schema("wide_t", cols);
  constexpr int64_t kRows = 200;
  const std::string wide_str(256, 'W');

  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, wide_schema));
    for (int64_t i = 0; i < kRows; ++i) {
      std::vector<Value> row_vals;
      row_vals.reserve(cols.size());
      row_vals.emplace_back(i);
      // 25% NULLs in `a` to verify NULL propagation.
      row_vals.emplace_back((i % 4 == 0) ? Value() : Value(i * 10));
      row_vals.emplace_back(i + 3);
      // Rejected rows (i < 100) have x = 0 so `1 / x` would error if evaluated
      // before filtering.
      row_vals.emplace_back(i < 100 ? int64_t{0} : (i - 99));
      for (int p = 0; p < 6; ++p) {
        row_vals.emplace_back(wide_str + std::to_string(i));
      }
      ASSERT_EQ(tbl.Insert(ctx.txn_, Row(row_vals)).GetStatus(),
                Status::kSuccess);
    }
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  // The scan reads k, a, b. Only a and b survive the filter.
  {
    TransactionContext rctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(rctx, "wide_t"));
    const TableStatistics ts(wide_schema);
    Plan scan = std::make_shared<FullScanPlan>(tbl, ts);
    Expression pred = BinaryExpressionExp(
        ColumnValueExp("k"), BinaryOperation::kGreaterThanEquals,
        ConstantValueExp(Value(int64_t{100})));
    Plan sel = std::make_shared<SelectionPlan>(scan, pred, ts);
    Expression expr_ab = BinaryExpressionExp(
        ColumnValueExp("a"), BinaryOperation::kAdd, ColumnValueExp("b"));
    Plan proj = std::make_shared<ProjectionPlan>(
        sel, std::vector<NamedExpression>{{"s", expr_ab}});

    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                          PipelineLowering::Lower(proj, rctx));

    bool found_projection = false;
    for (const auto& stage : graph.stages) {
      for (const auto& op : stage.operators) {
        if (const auto* ffp = dynamic_cast<const ProjectOp*>(op.get());
            ffp != nullptr && ffp->InputSchema().ColumnCount() == 3) {
          found_projection = true;
          ASSERT_EQ(ffp->InputSchema().ColumnCount(), 3U);
          EXPECT_EQ(ffp->InputSchema().Offset(ColumnName("k")), 0);
          EXPECT_EQ(ffp->InputSchema().Offset(ColumnName("a")), 1);
          EXPECT_EQ(ffp->InputSchema().Offset(ColumnName("b")), 2);
        }
      }
    }
    EXPECT_TRUE(found_projection);
  }

  SqlEngine eng(*db);
  // Sweep selectivities: 0%, 5%, 50%, 100% with NULLs in `a`.
  for (const int64_t threshold :
       {int64_t{200}, int64_t{190}, int64_t{100}, int64_t{0}}) {
    int64_t want_rows = 0;
    int64_t want_non_null = 0;
    int64_t want_sum = 0;
    for (int64_t i = threshold; i < kRows; ++i) {
      ++want_rows;
      if (i % 4 != 0) {
        ++want_non_null;
        want_sum += (i * 10) + (i + 3);
      }
    }

    TransactionContext rctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(
        QueryResult, qr,
        eng.Execute(rctx, "SELECT a + b FROM wide_t WHERE k >= " +
                              std::to_string(threshold)));
    const std::vector<Row> rows = qr.Collect();
    ASSERT_EQ(qr.GetStatus(), Status::kSuccess) << "threshold=" << threshold;
    EXPECT_EQ(static_cast<int64_t>(rows.size()), want_rows);
    int64_t got_non_null = 0;
    int64_t got_sum = 0;
    for (const Row& r : rows) {
      if (!r[0].IsNull()) {
        ++got_non_null;
        got_sum += r[0].AsInt64();
      }
    }
    EXPECT_EQ(got_non_null, want_non_null);
    EXPECT_EQ(got_sum, want_sum);
  }

  // Rejected rows have x = 0: `WHERE x > 0` MUST NOT raise div-by-zero.
  {
    TransactionContext rctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(
        QueryResult, qr,
        eng.Execute(rctx, "SELECT 1000 / x FROM wide_t WHERE x > 0"));
    const std::vector<Row> rows = qr.Collect();
    ASSERT_EQ(qr.GetStatus(), Status::kSuccess);
    EXPECT_EQ(rows.size(), 100U);
  }

  // Surviving row has x = 0: `WHERE k >= 0` MUST raise div-by-zero.
  {
    TransactionContext rctx = db->BeginReadOnlyContext();
    auto qr_or = eng.Execute(rctx, "SELECT 1000 / x FROM wide_t WHERE k >= 0");
    if (qr_or.HasValue()) {
      (void)qr_or.Value().Collect();
      EXPECT_NE(qr_or.Value().GetStatus(), Status::kSuccess);
    } else {
      EXPECT_NE(qr_or.GetStatus(), Status::kSuccess);
    }
  }

  // Zero-column expression projection (constant only).
  {
    TransactionContext rctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(
        QueryResult, qr,
        eng.Execute(rctx, "SELECT 1 + 2 FROM wide_t WHERE k >= 195"));
    const std::vector<Row> rows = qr.Collect();
    ASSERT_EQ(qr.GetStatus(), Status::kSuccess);
    ASSERT_EQ(rows.size(), 5U);
    for (const Row& r : rows) {
      EXPECT_EQ(r[0].AsInt64(), 3);
    }
  }

  db->DeleteAll();
}

TEST(PipelineP3bTest, ParallelStringProbeRequiresStableCollationForEveryKey) {
  const std::string prefix = "p3b_probe_collation_" + RandomString();
  auto db = Database::Create(prefix).MoveValue();
  Column ci("folded", ValueType::kVarChar);
  ci.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema stored("strings", {ci, Column("a", ValueType::kVarChar),
                                  Column("b", ValueType::kVarChar)});
  const Schema keys("keys", {Column("a", ValueType::kVarChar),
                             Column("b", ValueType::kVarChar)});
  {
    auto ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(ctx, stored));
    const auto can_probe = [&](std::vector<slot_t> slots) {
      OocHashJoinSpec spec;
      spec.left_schema = spec.right_schema = keys;
      spec.left_cols = spec.right_cols = {0, 1};
      spec.kind = JoinKind::kInner;
      spec.build_left = true;
      auto join = std::make_shared<OocHashJoinContext>(std::move(spec));
      join->build_rows.emplace_back(Row({Value("first"), Value("second")}));
      join->build_key_ci = {0, 0};
      join->finalized = true;

      auto src = std::make_shared<ParallelTableScanSource>(&table, keys,
                                                           std::move(slots));
      OocAdaptiveHashProbeSource probe(
          join, src, {std::make_shared<RenameOp>("strings", "s")});
      return probe.SupportsParallelPull();
    };

    EXPECT_TRUE(can_probe({1, 2}));
    EXPECT_FALSE(can_probe({0, 2}));
    EXPECT_FALSE(can_probe({1, 0}));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->DeleteAll();
}

TEST(PipelineP3bTest,
     StringAndCompositeDynamicFilterPreserveProbeOnlyCiCollation) {
  const std::string prefix = "p3b_probe_ci_rf_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  const Schema b_schema(
      "b_ci", {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64),
               Column("s", ValueType::kVarChar)});
  const Schema p_schema(
      "p_ci", {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64),
               Column("s", ValueType::kVarChar)});

  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, btbl, db->CreateTable(ctx, b_schema));
    ASSERT_EQ(btbl.Insert(ctx.txn_, Row({Value(int64_t{1}), Value(int64_t{10}),
                                         Value(std::string("ABC"))}))
                  .GetStatus(),
              Status::kSuccess);
    ASSERT_EQ(btbl.Insert(ctx.txn_, Row({Value(int64_t{2}), Value(int64_t{20}),
                                         Value(std::string("DEF"))}))
                  .GetStatus(),
              Status::kSuccess);

    ASSIGN_OR_ASSERT_FAIL(Table, ptbl, db->CreateTable(ctx, p_schema));
    ASSERT_EQ(ptbl.Insert(ctx.txn_, Row({Value(int64_t{0}), Value(int64_t{10}),
                                         Value(std::string("abc"))}))
                  .GetStatus(),
              Status::kSuccess);
    ASSERT_EQ(ptbl.Insert(ctx.txn_, Row({Value(int64_t{1}), Value(int64_t{20}),
                                         Value(std::string("def"))}))
                  .GetStatus(),
              Status::kSuccess);
    for (int64_t i = 2; i < 200; ++i) {
      ASSERT_EQ(ptbl.Insert(ctx.txn_,
                            Row({Value(i), Value(int64_t{10 + ((i % 2) * 10)}),
                                 Value("other_" + std::to_string(i))}))
                    .GetStatus(),
                Status::kSuccess);
    }
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  // Operator that tags probe column 2 (`s`) as case-insensitive (`und:ci`),
  // reproducing the runtime collation promotion after scan.
  class TagProbeCiOp final : public PipelineOperator {
   public:
    explicit TagProbeCiOp(Schema schema) : schema_(std::move(schema)) {}
    Status ProcessTile(PipelineContext* /*ctx*/, const TileView& input,
                       TileArena& arena, TileView* output,
                       bool* /*exhausted*/) override {
      DataChunk tmp;
      tmp.Reset(schema_, input.Size());
      for (uint32_t r = 0; r < input.Size(); ++r) {
        Row row = input.RowAt(r);
        if (row.Count() > 2 && row[2].type == ValueType::kVarChar) {
          row[2].SetCollation(2);
        }
        tmp.Append(std::move(row), input.PositionAt(r));
      }
      return TileViewFromDataChunk(tmp, arena, output);
    }
    [[nodiscard]] bool IsParallelSafe() const noexcept override { return true; }
    [[nodiscard]] std::string Describe() const override { return "TagProbeCi"; }

   private:
    Schema schema_;
  };

  auto run_join = [&](bool composite, bool enable_rf, bool tag_probe_ci,
                      bool parallel_scan = false) {
    TransactionContext rctx = db->BeginReadOnlyContext();
    auto btbl = db->GetTable(rctx, "b_ci").MoveValue();
    auto ptbl = db->GetTable(rctx, "p_ci").MoveValue();
    const TableStatistics bts(b_schema);
    const TableStatistics pts(p_schema);
    auto b_src = std::make_shared<StreamingExecutorSource>(
        std::make_shared<FullScan>(rctx.txn_, btbl), "b_ci");
    std::shared_ptr<PipelineSource> p_src =
        std::make_shared<StreamingExecutorSource>(
            std::make_shared<FullScan>(rctx.txn_, ptbl), "p_ci");

    if (parallel_scan)
      p_src = std::make_shared<ParallelTableScanSource>(&ptbl, p_schema);

    OocHashJoinSpec spec;
    spec.left_schema = b_schema;
    spec.right_schema = p_schema;
    spec.kind = JoinKind::kInner;
    spec.build_left = true;
    spec.dynamic_filter = enable_rf;
    if (composite) {
      spec.left_cols = {1, 2};
      spec.right_cols = {1, 2};
      spec.key_null_safe = {false, false};
      if (enable_rf) {
        spec.runtime_filter_probe_target = p_src;
        spec.runtime_filter_bindings = {
            {.key_index = 0,
             .probe_leaf_col = 1,
             .probe_type = ValueType::kInt64,
             .probe_target = p_src},
            {.key_index = 1,
             .probe_leaf_col = 2,
             .probe_type = ValueType::kVarChar,
             .probe_target = p_src},
        };
      }
    } else {
      spec.left_cols = {2};
      spec.right_cols = {2};
      spec.key_null_safe = {false};
      if (enable_rf) {
        spec.runtime_filter_probe_target = p_src;
        spec.runtime_filter_probe_col = 2;
        spec.runtime_filter_probe_type = ValueType::kVarChar;
      }
    }

    auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
    auto bsink = std::make_shared<OocHashBuildSink>(jctx, "HashBuildLeft");
    std::vector<std::shared_ptr<PipelineOperator>> probe_ops;
    if (tag_probe_ci) {
      probe_ops.push_back(std::make_shared<TagProbeCiOp>(p_schema));
    }
    auto psrc = std::make_shared<OocAdaptiveHashProbeSource>(
        jctx, p_src, std::move(probe_ops), "HashJoin");

    PipelineGraph g;
    g.output_schema = b_schema + p_schema;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "build",
        .source = b_src,
        .operators = {},
        .sink = bsink,
        .output_binding = nullptr,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "probe",
        .source = psrc,
        .operators = {},
        .sink = nullptr,
        .output_binding = nullptr,
    });

    PipelineExecutor exec(&rctx, std::move(g));
    std::vector<int64_t> matched_probe_ids;
    DataChunk chunk;
    while (exec.NextBatch(&chunk) > 0) {
      for (size_t r = 0; r < chunk.Size(); ++r) {
        matched_probe_ids.push_back(chunk.RowAt(r)[3].AsInt64());
      }
    }
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
    if (parallel_scan && !tag_probe_ci)
      EXPECT_TRUE(psrc->SupportsParallelPull());
    std::sort(matched_probe_ids.begin(), matched_probe_ids.end());
    return matched_probe_ids;
  };

  for (const bool composite : {false, true}) {
    // Probe-only CI collation: dynamic filter ON must match OFF exactly.
    const auto want = run_join(composite, /*enable_rf=*/false,
                               /*tag_probe_ci=*/true);
    EXPECT_EQ(want, (std::vector<int64_t>{0, 1})) << "composite=" << composite;

    ResetRuntimeFilterPushdownTelemetry();
    const auto got = run_join(composite, /*enable_rf=*/true,
                              /*tag_probe_ci=*/true);
    EXPECT_EQ(got, want) << "composite=" << composite;

    const auto tel = GetRuntimeFilterPushdownTelemetry();
    uint64_t total_rejected = 0;
    for (const auto& r : tel) {
      if (r.table_name == "p_ci") {
        total_rejected += r.rejected_rows;
      }
    }
    EXPECT_GE(total_rejected, 198U) << "composite=" << composite;

    // Binary probe: exact binary semantics still reject 'abc'/'def' in join.
    const auto bin_got = run_join(composite, /*enable_rf=*/true,
                                  /*tag_probe_ci=*/false);
    EXPECT_TRUE(bin_got.empty()) << "composite=" << composite;
    EXPECT_EQ(run_join(composite, false, true, true), want);
    EXPECT_EQ(run_join(composite, false, false, true), bin_got);
  }

  db->DeleteAll();
}

TEST(PipelineP3bTest, InnerBuildDerivedKeyPushdownInThreeTableChain) {
  // Measure the filter published by the inner hash build in isolation.
  // Standalone RPT scans also report rejected rows for d1_mid.
  ScopedEnvVar disable_rpt("TINYLAMB_DISABLE_RPT", "1");
  const std::string prefix = "p3b_inner_build_pt_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();

  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine eng(*db);
    ASSERT_TRUE(
        eng.Execute(ctx, "CREATE TABLE f3 (id INT64, d1_id INT64, val INT64)")
            .HasValue());
    ASSERT_TRUE(
        eng.Execute(ctx,
                    "CREATE TABLE d1_mid (id INT64, d2_id INT64, tag INT64)")
            .HasValue());
    ASSERT_TRUE(
        eng.Execute(ctx, "CREATE TABLE d2_top (id INT64, label VARCHAR)")
            .HasValue());
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  constexpr int64_t kFactRows = 2000;
  constexpr int64_t kMidRows = 200;
  constexpr int64_t kTopRows = 5;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, f3, db->GetTable(ctx, "f3"));
    for (int64_t i = 0; i < kFactRows; ++i) {
      ASSERT_EQ(f3.Insert(ctx.txn_,
                          Row({Value(i), Value(i % kMidRows), Value(i * 2)}))
                    .GetStatus(),
                Status::kSuccess);
    }
    ASSIGN_OR_ASSERT_FAIL(Table, d1, db->GetTable(ctx, "d1_mid"));
    for (int64_t i = 0; i < kMidRows; ++i) {
      ASSERT_EQ(
          d1.Insert(ctx.txn_, Row({Value(i), Value(i % 100), Value(i * 10)}))
              .GetStatus(),
          Status::kSuccess);
    }
    ASSIGN_OR_ASSERT_FAIL(Table, d2, db->GetTable(ctx, "d2_top"));
    for (int64_t i = 0; i < kTopRows; ++i) {
      ASSERT_EQ(d2.Insert(ctx.txn_,
                          Row({Value(i), Value("top_" + std::to_string(i))}))
                    .GetStatus(),
                Status::kSuccess);
    }
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  {
    TransactionContext actx = db->BeginContext();
    for (const char* tname : {"f3", "d1_mid", "d2_top"}) {
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(actx, tname));
      TableStatistics ts(tbl.GetSchema());
      ASSERT_EQ(ts.Update(actx.txn_, tbl), Status::kSuccess);
      ASSERT_EQ(db->UpdateStatistics(actx, tname, ts), Status::kSuccess);
    }
    ASSERT_EQ(actx.PreCommit(), Status::kSuccess);
  }

  // Expected rows: f3.d1_id = d1.id (0..199) and d1.d2_id = d2.id (0..4).
  // Each d1 row with (id % 100) < 5 matches (10 rows out of 200), and each
  // matches 10 rows of f3 -> 100 output rows.
  SqlEngine eng(*db);
  ResetRuntimeFilterPushdownTelemetry();
  {
    TransactionContext rctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(
        QueryResult, qr,
        eng.Execute(rctx,
                    "SELECT f.id, d1.tag, d2.label "
                    "FROM f3 f "
                    "INNER JOIN d1_mid d1 ON f.d1_id = d1.id "
                    "INNER JOIN d2_top d2 ON d1.d2_id = d2.id"));
    const std::vector<Row> rows = qr.Collect();
    ASSERT_EQ(qr.GetStatus(), Status::kSuccess);
    EXPECT_EQ(rows.size(), 100U);
  }

  const auto tel = GetRuntimeFilterPushdownTelemetry();
  bool saw_d1_pushdown = false;
  uint64_t d1_rejected = 0;
  for (const auto& r : tel) {
    if (r.table_name == "d1_mid") {
      for (const slot_t c : r.columns) {
        if (c == 1U) {
          saw_d1_pushdown = true;
        }
      }
      d1_rejected += r.rejected_rows;
    }
  }
  EXPECT_TRUE(saw_d1_pushdown);
  EXPECT_EQ(d1_rejected, static_cast<uint64_t>(kMidRows - 10));

  db->DeleteAll();
}

TEST(PipelineP3bTest, CompositeTupleFilterRejectsBeforePayloadMaterialization) {
  constexpr int64_t kDim = 20;
  constexpr size_t kPayloadLen = 512;
  auto make_payload = [](int64_t idx) {
    std::string s(kPayloadLen, '\0');
    uint64_t x =
        (static_cast<uint64_t>(idx) * 0x9E3779B97F4A7C15ULL) + 12345ULL;
    for (size_t i = 0; i < kPayloadLen; ++i) {
      x ^= x >> 12;
      x ^= x << 25;
      x ^= x >> 27;
      s[i] = static_cast<char>('!' + ((x * 0x2545F4914F6CDD1DULL) % 90U));
    }
    return s;
  };

  struct ScopedEnv {
    std::string name;
    bool had_prev{false};
    std::string prev;
    ScopedEnv(const char* n, const char* val) : name(n) {
      if (const auto p = platform::GetEnvString(n); p.has_value()) {
        had_prev = true;
        prev = *p;
      }
      if (val != nullptr) {
        platform::SetEnv(n, val, 1);
      } else {
        platform::UnsetEnv(n);
      }
    }
    ScopedEnv(const ScopedEnv&) = delete;
    ScopedEnv& operator=(const ScopedEnv&) = delete;
    ScopedEnv(ScopedEnv&&) = delete;
    ScopedEnv& operator=(ScopedEnv&&) = delete;
    ~ScopedEnv() {
      if (had_prev) {
        platform::SetEnv(name.c_str(), prev.c_str(), 1);
      } else {
        platform::UnsetEnv(name.c_str());
      }
    }
  };

  // Run both a point-readable TLCS encoding (uncompressed `kVarChar`: storage
  // point-decodes ONLY the 20 scattered surviving rows) and a block-compressed
  // encoding (default compression: storage accounts the 400-row block decode
  // separately while row materialization still touches only surviving rows).
  for (const bool point_readable : {true, false}) {
    SCOPED_TRACE(point_readable ? "point_readable_varchar"
                                : "block_compressed_varchar");
    ScopedEnv force_stub("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "1");
    ScopedEnv comp_env("TINYLAMB_DISABLE_TLCS_COMPRESSION",
                       point_readable ? "1" : nullptr);

    const std::string prefix = "p3b_comp_tuple_mat_" + RandomString();
    {
      std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
      {
        TransactionContext ctx = db->BeginContext();
        SqlEngine eng(*db);
        ASSERT_TRUE(eng.Execute(ctx,
                                "CREATE TABLE fact_comp (k1 INT64, k2 VARCHAR, "
                                "payload VARCHAR, val DOUBLE)")
                        .HasValue());
        ASSERT_TRUE(
            eng.Execute(ctx, "CREATE TABLE dim_comp (k1 INT64, k2 VARCHAR)")
                .HasValue());
        ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
      }

      {
        TransactionContext ctx = db->BeginContext();
        ASSIGN_OR_ASSERT_FAIL(Table, fact, db->GetTable(ctx, "fact_comp"));
        for (int64_t a = 0; a < kDim; ++a) {
          for (int64_t b = 0; b < kDim; ++b) {
            const int64_t row_id = (a * kDim) + b;
            ASSERT_EQ(
                fact.Insert(ctx.txn_,
                            Row({Value(a), Value("g" + std::to_string(b)),
                                 Value(make_payload(row_id)),
                                 Value(100.0 +
                                       (static_cast<double>(row_id) * 0.375))}))
                    .GetStatus(),
                Status::kSuccess);
          }
        }
        ASSIGN_OR_ASSERT_FAIL(Table, dim, db->GetTable(ctx, "dim_comp"));
        for (int64_t i = 0; i < kDim; ++i) {
          ASSERT_EQ(dim.Insert(ctx.txn_,
                               Row({Value(i), Value("g" + std::to_string(i))}))
                        .GetStatus(),
                    Status::kSuccess);
        }
        ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
      }

      {
        TransactionContext actx = db->BeginContext();
        for (const char* tname : {"fact_comp", "dim_comp"}) {
          ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(actx, tname));
          TableStatistics ts(tbl.GetSchema());
          ASSERT_EQ(ts.Update(actx.txn_, tbl), Status::kSuccess);
          ASSERT_EQ(db->UpdateStatistics(actx, tname, ts), Status::kSuccess);
        }
        ASSERT_EQ(actx.PreCommit(), Status::kSuccess);
      }

      {
        TransactionContext cctx = db->BeginContext();
        ASSERT_EQ(db->CompactTableToTlcs(cctx, "fact_comp"), Status::kSuccess);
        ASSERT_EQ(cctx.PreCommit(), Status::kSuccess);
      }
      ASSERT_EQ(db->WriteCheckpoint().GetStatus(), Status::kSuccess);
    }

    std::unique_ptr<Database> reopened = Database::Create(prefix).MoveValue();
    SqlEngine eng(*reopened);
    ResetRuntimeFilterPushdownTelemetry();
    FullScanIterator::ResetMaterializeTelemetry();
    TlcsFile::ResetColumnAccessTelemetryForTest();
    {
      TransactionContext rctx = reopened->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(QueryResult, qr,
                            eng.Execute(rctx,
                                        "SELECT f.k1, f.k2, f.payload, f.val "
                                        "FROM fact_comp f "
                                        "INNER JOIN dim_comp d "
                                        "  ON f.k1 = d.k1 AND f.k2 = d.k2 "
                                        "ORDER BY f.k1"));
      const std::vector<Row> rows = qr.Collect();
      ASSERT_EQ(qr.GetStatus(), Status::kSuccess);
      ASSERT_EQ(rows.size(), static_cast<size_t>(kDim));
      for (int64_t i = 0; i < kDim; ++i) {
        const int64_t row_id = (i * kDim) + i;
        EXPECT_EQ(rows[static_cast<size_t>(i)][0].AsInt64(), i);
        EXPECT_EQ(rows[static_cast<size_t>(i)][1].value.varchar_value,
                  "g" + std::to_string(i));
        EXPECT_EQ(rows[static_cast<size_t>(i)][2].value.varchar_value,
                  make_payload(row_id));
        EXPECT_DOUBLE_EQ(rows[static_cast<size_t>(i)][3].AsDouble(),
                         100.0 + (static_cast<double>(row_id) * 0.375));
      }
    }

    const auto rf_tel = GetRuntimeFilterPushdownTelemetry();
    uint64_t composite_rejected = 0;
    for (const auto& r : rf_tel) {
      if (r.table_name == "fact_comp" && r.is_composite) {
        composite_rejected += r.rejected_rows;
      }
    }
    EXPECT_EQ(composite_rejected, static_cast<uint64_t>((kDim * kDim) - kDim));

    const auto mat_tel = FullScanIterator::GetMaterializeTelemetry();
    EXPECT_GE(mat_tel.materialized_rows, static_cast<uint64_t>(kDim));
    EXPECT_LE(mat_tel.materialized_rows, static_cast<uint64_t>(2 * kDim));
    EXPECT_LT(mat_tel.materialized_varchar_bytes,
              static_cast<uint64_t>(kDim) * (kPayloadLen + 32U));

    const auto tlcs_tel = TlcsFile::GetColumnAccessTelemetryForTest();
    const auto& col2 = tlcs_tel.by_col[2];
    const auto& col3 = tlcs_tel.by_col[3];
    if (point_readable) {
      EXPECT_EQ(col2.block_decoded_rows, 0U);
      EXPECT_EQ(col2.point_decoded_rows, static_cast<uint64_t>(kDim));
      EXPECT_EQ(col2.point_decoded_bytes,
                static_cast<uint64_t>(kDim) * kPayloadLen);
      EXPECT_EQ(col3.block_decoded_rows, 0U);
      EXPECT_EQ(col3.point_decoded_rows, static_cast<uint64_t>(kDim));
      EXPECT_EQ(col3.point_decoded_bytes,
                static_cast<uint64_t>(kDim) * sizeof(double));
    } else {
      // Compressed `payload VARCHAR` (kZstdVarChar) and `val DOUBLE`
      // (kPaxNativeNumeric ALP/BitWeave) both use surviving-row point gather:
      // 20 rows decoded, 0 full-block rows.
      EXPECT_EQ(col2.block_decoded_rows, 0U);
      EXPECT_EQ(col2.point_decoded_rows, static_cast<uint64_t>(kDim));
      EXPECT_EQ(col3.block_decoded_rows, 0U);
      EXPECT_EQ(col3.point_decoded_rows, static_cast<uint64_t>(kDim));
      EXPECT_EQ(col3.point_decoded_bytes,
                static_cast<uint64_t>(kDim) * sizeof(double));
    }

    reopened->DeleteAll();
  }
}

TEST(PipelineP3bTest, ReductionBorrowsDistinctMasksAndSelectedFloatingLanes) {
  const Schema schema(
      "t", {Column("g", ValueType::kInt64), Column("i", ValueType::kInt64),
            Column("x", ValueType::kDouble)});
  const auto i = BinaryExpressionExp(
      ColumnValueExp("t.i"), BinaryOperation::kAdd, ConstantValueExp(Value(1)));
  const auto x =
      BinaryExpressionExp(ColumnValueExp("t.x"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(0.5)));
  const std::vector<Expression> aggs{
      AggregateExpressionExp(AggregationType::kCount, i),
      AggregateExpressionExp(AggregationType::kSum, i),
      AggregateExpressionExp(AggregationType::kMin, i),
      AggregateExpressionExp(AggregationType::kMax, i),
      AggregateExpressionExp(AggregationType::kSum, x),
      AggregateExpressionExp(AggregationType::kMax, x)};
  std::vector<LambProjectionStage::Item> stages;
  for (size_t a = 0; a < aggs.size(); ++a) {
    auto item = LambProjectionStage::Match(
        a, aggs[a]->AsAggregateExpression().Child(), schema);
    ASSERT_TRUE(item);
    stages.push_back(*item);
  }
  DataChunk input(schema);
  input.Append(Row({Value(9), Value(4), Value(1.25)}));
  input.Append(Row({Value(9), Value(), Value(3.0)}));
  input.Append(Row({Value(9), Value(7), Value()}));
  std::vector<uint32_t> rows(131);
  rows[0] = rows[63] = rows[128] = 1;
  rows[64] = rows[127] = rows[130] = 2;
  input.SetSelection(rows);

  for (bool grouped : {false, true}) {
    SCOPED_TRACE(grouped);
    std::vector<Expression> keys;
    std::vector<Column> columns;
    if (grouped) {
      keys.push_back(ColumnValueExp("t.g"));
      columns.emplace_back("g", ValueType::kInt64);
    }
    for (size_t a = 0; a < aggs.size(); ++a)
      columns.emplace_back("a" + std::to_string(a),
                           a < 4 ? ValueType::kInt64 : ValueType::kDouble);
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    OocGroupAggSink sink(schema, keys, aggs, Schema("o", columns));
    sink.BindReduction({0}, {0}, nullptr, stages);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));

    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, input));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(source->Open(&ctx));
    DataChunk result;
    ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*source, &ctx, &result, 16));

    ASSERT_TRUE(got);
    ASSERT_EQ(result.Size(), 1U);
    std::vector<Value> expected{Value(128), Value(649),    Value(5),
                                Value(8),   Value(229.25), Value(3.5)};
    if (grouped) expected.insert(expected.begin(), Value(9));
    EXPECT_EQ(result.RowAt(0), Row(expected));
    if (StageEvalEnabled() && JitInt64Kernels::Available() &&
        !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT"))
      EXPECT_EQ(ctx.lamb_agg_fused_batches.load(), 1U);
  }
}

TEST(PipelineP3bTest, ReductionSharesDecimalBeforeFixedWidthTransitions) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  const Schema schema("t", {Column("x", ValueType::kNumeric)});
  const Schema output(
      "o", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble)});
  const auto x = ColumnValueExp("t.x");
  const auto sum = BinaryExpressionExp(x, BinaryOperation::kAdd, x);
  std::vector<Expression> aggs;
  std::vector<LambProjectionStage::Item> stages;
  for (auto target : {"INT64", "DOUBLE"}) {
    auto child = CastExpressionExp(sum, target);
    auto stage = LambProjectionStage::Match(aggs.size(), child, schema);
    ASSERT_TRUE(stage);
    stages.push_back(*stage);
    aggs.push_back(AggregateExpressionExp(AggregationType::kSum, child));
  }
  DataChunk input(schema);
  input.Append(Row({Value::Numeric(Numeric128::FromInt64(-7))}));
  input.Append(Row({Value()}));
  input.Append(Row({Value::Numeric(Numeric128::FromInt64(2))}));
  input.SetSelection(std::array<uint32_t, 4>{2, 1, 0, 2});
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(1 << 20, 0));
  PipelineContext ctx(nullptr, std::move(grant));
  OocGroupAggSink sink(schema, {}, aggs, output);
  sink.BindReduction({0}, {0}, nullptr, stages);
  ASSERT_SUCCESS(sink.Init(&ctx, 1));
  const auto used = ctx.grant.UsedBytes();

  ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, input));
  const auto after_consume = ctx.grant.UsedBytes();
  ASSERT_SUCCESS(sink.Combine(&ctx));
  // Combine releases the shared ChildBatch scratch; only the single O(1)
  // compact scalar-group reservation (no 64 KiB refill slab) stays live until
  // the finalized output source is destroyed.
  EXPECT_LT(ctx.grant.UsedBytes(), after_consume);
  EXPECT_LE(ctx.grant.UsedBytes() - used, 1024U);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                        sink.Finalize(&ctx));
  ASSERT_SUCCESS(source->Open(&ctx));
  DataChunk result;
  ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*source, &ctx, &result, 16));
  source.reset();
  EXPECT_EQ(ctx.grant.UsedBytes(), used);

  ASSERT_TRUE(got);
  ASSERT_EQ(result.Size(), 1U);
  EXPECT_EQ(result.RowAt(0), Row({Value(-6), Value(-6.0)}));
  EXPECT_EQ(ctx.lamb_agg_fused_batches.load(), 1U);
  std::ostringstream explain;
  sink.DumpExplain(explain, 0);
  EXPECT_NE(explain.str().find("lamb_agg_dag_defs=4"), std::string::npos);
}

TEST(PipelineP3bTest,
     DecimalReductionKeepsSelectedWordsUntilAllTransitionsFinish) {
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  if (!StageEvalEnabled()) GTEST_SKIP();
  const Schema schema("t", {Column("x", ValueType::kNumeric)});
  const auto x = ColumnValueExp("t.x");
  const auto twice = BinaryExpressionExp(x, BinaryOperation::kAdd, x);
  const auto negative =
      BinaryExpressionExp(x, BinaryOperation::kSubtract, twice);
  ASSIGN_OR_ASSERT_FAIL(Numeric128, large,
                        Numeric128::Parse("9007199254740993.125", 38, 3));
  ASSIGN_OR_ASSERT_FAIL(Numeric128, small, Numeric128::Parse("-0.0125", 38, 4));
  ASSIGN_OR_ASSERT_FAIL(
      Numeric128, huge,
      Numeric128::Parse("99999999999999999999999999999.999999999"));
  ASSIGN_OR_ASSERT_FAIL(Numeric128, doubled,
                        Numeric128::Parse("18014398509481986.2000", 38, 4));
  ASSIGN_OR_ASSERT_FAIL(Numeric128, negated,
                        Numeric128::Parse("-9007199254740993.1000", 38, 4));
  DataChunk input(schema);
  for (const auto& value : {Value::Numeric(large), Value(),
                            Value::Numeric(small), Value::Numeric(huge)})
    input.Append(Row({value}));
  input.SetSelection(std::array<uint32_t, 4>{2, 1, 0, 2});
  const bool jit = JitInt64Kernels::Available() &&
                   !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT");
  std::vector<Expression> aggs;
  std::vector<LambProjectionStage::Item> stages;
  std::vector<Column> columns;
  for (const auto& child : {twice, negative}) {
    const auto width = aggs.size() + 1;
    SCOPED_TRACE(width);
    auto stage = LambProjectionStage::Match(aggs.size(), child, schema);
    ASSERT_TRUE(stage);
    ASSERT_EQ(stage->program.code.back().type, ValueType::kNumeric);
    stages.push_back(*stage);
    aggs.push_back(AggregateExpressionExp(AggregationType::kSum, child));
    columns.emplace_back(width == 1 ? "a" : "b", ValueType::kNumeric);
    const Schema output("o", columns);
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        QueryMemoryCoordinator::Global().AcquireGrant(1 << 20, 0));
    PipelineContext ctx(nullptr, std::move(grant));
    OocGroupAggSink sink(schema, {}, aggs, output);
    sink.BindReduction({0}, {0}, nullptr, stages);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    const auto used = ctx.grant.UsedBytes();

    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, input));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(source->Open(&ctx));
    DataChunk result;
    ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*source, &ctx, &result, 16));
    source.reset();
    // CompactState charges its 1-group record while live and must release all
    // state and child-stage scratch once finalized output is dropped.
    EXPECT_EQ(ctx.grant.UsedBytes(), used);

    ASSERT_TRUE(got);
    ASSERT_EQ(result.Size(), 1U);
    ASSERT_EQ(result.ColumnCount(), width);
    for (size_t i = 0; i < width; ++i) {
      const auto value = result.ColumnAt(i).ValueAt(0);
      ASSERT_TRUE(value.IsNumeric());
      EXPECT_EQ(value, Value::Numeric(i ? negated : doubled));
      EXPECT_EQ(value.AsNumeric().Scale(), 4);
    }
    EXPECT_EQ(ctx.lamb_agg_batches.load(), width);
    EXPECT_EQ(ctx.lamb_agg_jit_attempts.load(), jit ? width : 0U);
    EXPECT_EQ(ctx.lamb_agg_fused_batches.load(), width == 2 ? 1U : 0U);
    std::ostringstream explain;
    sink.DumpExplain(explain, 0);
    EXPECT_EQ(explain.str().find("lamb_agg_dag_defs=3") != std::string::npos,
              width == 2);
  }
  input.SetSelection(std::array<uint32_t, 2>{1, 3});
  auto expected = twice->TryEvaluate(input.RowAt(1), schema);
  ASSERT_FALSE(expected.HasValue());
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  const Schema output("o", columns);
  OocGroupAggSink sink(schema, {}, aggs, output);
  sink.BindReduction({0}, {0}, nullptr, stages);
  ASSERT_SUCCESS(sink.Init(&ctx, 1));

  auto status = TestConsumeChunk(sink, &ctx, 0, input);

  EXPECT_EQ(status.GetCode(), expected.GetStatus().GetCode());
}

TEST(PipelineP3bTest, DecimalReductionSharesNullableInputsAcrossTransitions) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  const Schema schema("t", {Column("x", ValueType::kNumeric)});
  const Schema output(
      "o",
      {Column("avg", ValueType::kNumeric), Column("min", ValueType::kNumeric),
       Column("max", ValueType::kNumeric), Column("count", ValueType::kInt64)});
  const auto x = ColumnValueExp("t.x");
  const auto twice = BinaryExpressionExp(x, BinaryOperation::kAdd, x);
  const auto negative =
      BinaryExpressionExp(x, BinaryOperation::kSubtract, twice);
  std::vector<Expression> aggs{
      AggregateExpressionExp(AggregationType::kAvg, twice),
      AggregateExpressionExp(AggregationType::kMin, negative),
      AggregateExpressionExp(AggregationType::kMax, negative),
      AggregateExpressionExp(AggregationType::kCount, twice)};
  std::vector<LambProjectionStage::Item> stages;
  for (size_t i = 0; i < aggs.size(); ++i) {
    auto item = LambProjectionStage::Match(
        i, aggs[i]->AsAggregateExpression().Child(), schema);
    ASSERT_TRUE(item);
    stages.push_back(*item);
  }
  auto decimal = [](int64_t value) {
    return Value::Numeric(Numeric128::FromInt64(value));
  };
  DataChunk input(schema);
  input.Append(Row({decimal(5)}));
  input.Append(Row({Value()}));
  input.Append(Row({decimal(-2)}));
  for (bool missing : {false, true}) {
    input.SetSelection(missing ? std::array<uint32_t, 3>{1, 1, 1}
                               : std::array<uint32_t, 3>{2, 1, 0});
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    OocGroupAggSink sink(schema, {}, aggs, output);
    sink.BindReduction({0}, {0}, nullptr, stages);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));

    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, input));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(source->Open(&ctx));
    DataChunk result;
    ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*source, &ctx, &result, 16));

    ASSERT_TRUE(got);
    ASSERT_EQ(result.Size(), 1U);
    EXPECT_EQ(result.RowAt(0),
              missing ? Row({Value(), Value(), Value(), Value(0)})
                      : Row({decimal(3), decimal(-5), decimal(2), Value(2)}));
    EXPECT_EQ(ctx.lamb_agg_fused_batches.load(), 1U);
  }
}

TEST(PipelineP3bTest, ReductionSharesSelectedChildrenWithinOneBatch) {
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  const Schema output(
      "o", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("n", ValueType::kInt64)});
  const auto add = [](int64_t delta) {
    const auto twice = BinaryExpressionExp(
        ColumnValueExp("t.x"), BinaryOperation::kAdd, ColumnValueExp("t.x"));
    return BinaryExpressionExp(twice, BinaryOperation::kAdd,
                               ConstantValueExp(Value(delta)));
  };
  const std::vector<Expression> aggs{
      AggregateExpressionExp(AggregationType::kSum, add(1)),
      AggregateExpressionExp(AggregationType::kSum, add(2)),
      AggregateExpressionExp(AggregationType::kCount, add(1))};
  std::vector<LambProjectionStage::Item> stages;
  for (size_t i = 0; i < aggs.size(); ++i) {
    auto item = LambProjectionStage::Match(
        i, aggs[i]->AsAggregateExpression().Child(), schema);
    ASSERT_TRUE(item);
    stages.push_back(*item);
  }
  DataChunk input(schema);
  input.Append(Row({Value(INT64_MAX / 2)}));
  input.Append(Row({Value(3)}));
  input.Append(Row({Value(5)}));
  input.Append(Row({Value()}));
  for (bool full : {false, true}) {
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        QueryMemoryCoordinator::Global().AcquireGrant(1 << 20, 0));
    PipelineContext ctx(nullptr, std::move(grant));
    OocGroupAggSink sink(schema, {}, aggs, output);
    sink.BindReduction({0}, {0}, nullptr, stages);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    const size_t hold =
        full ? ctx.grant.GrantedBytes() - ctx.grant.UsedBytes() : 0;
    ASSERT_TRUE(ctx.grant.TryConsume(hold));
    const auto used = ctx.grant.UsedBytes();

    input.SetSelection(std::array<uint32_t, 4>{2, 1, 3, 2});
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, input));
    const auto after_first = ctx.grant.UsedBytes();
    if (full) EXPECT_EQ(after_first, used);
    input.SetSelection(std::array<uint32_t, 1>{1});
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, input));
    EXPECT_EQ(ctx.grant.UsedBytes(), after_first);
    ctx.grant.ReleaseConsumed(hold);
    ASSERT_SUCCESS(sink.Combine(&ctx));
    if (full) {
      EXPECT_EQ(ctx.grant.UsedBytes(), used - hold);
    } else {
      EXPECT_LE(ctx.grant.UsedBytes(), after_first);
      EXPECT_LE(ctx.grant.UsedBytes() - (used - hold), 1024U);
    }
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(source->Open(&ctx));
    DataChunk result;
    ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*source, &ctx, &result, 16));
    source.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), used - hold);

    ASSERT_TRUE(got);
    ASSERT_EQ(result.Size(), 1U);
    EXPECT_EQ(result.RowAt(0), Row({Value(36), Value(40), Value(4)}));
    // The two roots share x and x+x, but not their literal slots.
    const bool jit = StageEvalEnabled() && JitInt64Kernels::Available() &&
                     !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT");
    EXPECT_EQ(ctx.lamb_agg_jit_attempts.load(), jit && !full ? 2U : 0U);
    EXPECT_EQ(ctx.lamb_agg_fused_batches.load(),
              StageEvalEnabled() && !full ? 2U : 0U);
    std::ostringstream explain;
    sink.DumpExplain(explain, 0);
    EXPECT_EQ(explain.str().find("lamb_agg_dag_defs=6") != std::string::npos,
              StageEvalEnabled());
    EXPECT_EQ(explain.str().find("lamb_agg_fused_batches=2 outputs=2") !=
                  std::string::npos,
              StageEvalEnabled() && !full);
  }

  // The second child overflows on physical row zero; the checked failure must
  // replay in logical order.
  {
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    OocGroupAggSink sink(schema, {}, aggs, output);
    sink.BindReduction({0}, {0}, nullptr, stages);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    input.SetSelection(std::array<uint32_t, 2>{1, 0});

    const auto status = TestConsumeChunk(sink, &ctx, 0, input);

    EXPECT_EQ(status.GetCode(), StatusCode::kIsInfinity);
  }
}

TEST(PipelineP3bTest, OocGroupAggSinkUngroupedColumnarBulkPath) {
  const std::string prefix = "p3b_bulk_agg_" + RandomString();
  auto db_or = Database::Create(prefix);
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();

  {
    TransactionContext txn = db->BeginContext();
    const Schema in_schema("bulk_in", {Column("i", ValueType::kInt64),
                                       Column("d", ValueType::kDouble),
                                       Column("s", ValueType::kVarChar)});
    const Schema out_schema(
        "bulk_out",
        {Column("cnt_star", ValueType::kInt64),
         Column("cnt_i", ValueType::kInt64), Column("sum_i", ValueType::kInt64),
         Column("avg_i", ValueType::kDouble),
         Column("min_i", ValueType::kInt64), Column("max_i", ValueType::kInt64),
         Column("band_i", ValueType::kInt64),
         Column("bor_i", ValueType::kInt64),
         Column("bxor_i", ValueType::kInt64),
         Column("cnt_d", ValueType::kInt64),
         Column("sum_d", ValueType::kDouble),
         Column("avg_d", ValueType::kDouble),
         Column("min_d", ValueType::kDouble),
         Column("max_d", ValueType::kDouble),
         Column("cnt_s", ValueType::kInt64)});

    std::vector<Expression> agg_exps{
        std::make_shared<AggregateExpression>(AggregationType::kCount,
                                              ColumnValueExp("*"), false),
        std::make_shared<AggregateExpression>(AggregationType::kCount,
                                              ColumnValueExp("i"), false),
        std::make_shared<AggregateExpression>(AggregationType::kSum,
                                              ColumnValueExp("i"), false),
        std::make_shared<AggregateExpression>(AggregationType::kAvg,
                                              ColumnValueExp("i"), false),
        std::make_shared<AggregateExpression>(AggregationType::kMin,
                                              ColumnValueExp("i"), false),
        std::make_shared<AggregateExpression>(AggregationType::kMax,
                                              ColumnValueExp("i"), false),
        std::make_shared<AggregateExpression>(AggregationType::kBitAnd,
                                              ColumnValueExp("i"), false),
        std::make_shared<AggregateExpression>(AggregationType::kBitOr,
                                              ColumnValueExp("i"), false),
        std::make_shared<AggregateExpression>(AggregationType::kBitXor,
                                              ColumnValueExp("i"), false),
        std::make_shared<AggregateExpression>(AggregationType::kCount,
                                              ColumnValueExp("d"), false),
        std::make_shared<AggregateExpression>(AggregationType::kSum,
                                              ColumnValueExp("d"), false),
        std::make_shared<AggregateExpression>(AggregationType::kAvg,
                                              ColumnValueExp("d"), false),
        std::make_shared<AggregateExpression>(AggregationType::kMin,
                                              ColumnValueExp("d"), false),
        std::make_shared<AggregateExpression>(AggregationType::kMax,
                                              ColumnValueExp("d"), false),
        std::make_shared<AggregateExpression>(AggregationType::kCount,
                                              ColumnValueExp("s"), false),
    };

    auto grant_or = QueryMemoryCoordinator::Global().AcquireGrant(1048576, 0);
    ASSERT_EQ(grant_or.GetStatus(), Status::kSuccess);
    PipelineContext pctx(&txn, grant_or.MoveValue(), 65536, {});
    auto sink = std::make_shared<OocGroupAggSink>(
        in_schema, std::vector<Expression>{}, std::move(agg_exps), out_schema);
    ASSERT_EQ(sink->Init(&pctx, 1), Status::kSuccess);

    int64_t exp_cnt_star = 0;
    int64_t exp_cnt_i = 0;
    int64_t exp_sum_i = 0;
    int64_t exp_min_i = std::numeric_limits<int64_t>::max();
    int64_t exp_max_i = std::numeric_limits<int64_t>::min();
    int64_t exp_band_i = ~int64_t{0};
    int64_t exp_bor_i = 0;
    int64_t exp_bxor_i = 0;
    int64_t exp_cnt_d = 0;
    double exp_sum_d = 0.0;
    double exp_min_d = std::numeric_limits<double>::infinity();
    double exp_max_d = -std::numeric_limits<double>::infinity();
    int64_t exp_cnt_s = 0;

    DataChunk dense(in_schema, 137);
    for (int64_t r = 0; r < 137; ++r) {
      const int64_t iv = ((r * 7) % 50) + 1;
      const double dv = (static_cast<double>(r) * 0.5) - 10.0;
      dense.Append(Row({Value(iv), Value(dv), Value("v" + std::to_string(r))}),
                   RowPosition());
      ++exp_cnt_star;
      ++exp_cnt_i;
      exp_sum_i += iv;
      exp_min_i = std::min(exp_min_i, iv);
      exp_max_i = std::max(exp_max_i, iv);
      exp_band_i &= iv;
      exp_bor_i |= iv;
      exp_bxor_i ^= iv;
      ++exp_cnt_d;
      exp_sum_d += dv;
      exp_min_d = std::min(exp_min_d, dv);
      exp_max_d = std::max(exp_max_d, dv);
      ++exp_cnt_s;
    }

    DataChunk sparse(in_schema, 200);
    for (int64_t r = 0; r < 200; ++r) {
      const bool null_i = (r < 64) || (r >= 128 && (r % 3 == 0));
      const bool null_d = (r % 5 == 0);
      const bool null_s = (r % 2 == 0);
      const int64_t iv = (r % 19) + 3;
      const double dv = static_cast<double>(r) * 0.25;
      sparse.Append(
          Row({null_i ? Value() : Value(iv), null_d ? Value() : Value(dv),
               null_s ? Value() : Value("s" + std::to_string(r))}),
          RowPosition());
      ++exp_cnt_star;
      if (!null_i) {
        ++exp_cnt_i;
        exp_sum_i += iv;
        exp_min_i = std::min(exp_min_i, iv);
        exp_max_i = std::max(exp_max_i, iv);
        exp_band_i &= iv;
        exp_bor_i |= iv;
        exp_bxor_i ^= iv;
      }
      if (!null_d) {
        ++exp_cnt_d;
        exp_sum_d += dv;
        exp_min_d = std::min(exp_min_d, dv);
        exp_max_d = std::max(exp_max_d, dv);
      }
      if (!null_s) {
        ++exp_cnt_s;
      }
    }

    ASSERT_EQ(TestConsumeChunk(*sink, &pctx, 0, dense), Status::kSuccess);
    ASSERT_EQ(TestConsumeChunk(*sink, &pctx, 0, sparse), Status::kSuccess);
    auto out_or = sink->Finalize(&pctx);
    ASSERT_EQ(out_or.GetStatus(), Status::kSuccess);
    ASSERT_EQ(out_or.Value()->Open(&pctx), Status::kSuccess);
    DataChunk res;
    auto nb = TestNextChunk(*out_or.Value(), &pctx, &res, 8);
    ASSERT_EQ(nb.GetStatus(), Status::kSuccess);
    ASSERT_TRUE(nb.Value());
    ASSERT_EQ(res.Size(), 1U);

    const Row row = res.RowAt(0);
    EXPECT_EQ(row[0].AsInt64(), exp_cnt_star);
    EXPECT_EQ(row[1].AsInt64(), exp_cnt_i);
    EXPECT_EQ(row[2].AsInt64(), exp_sum_i);
    EXPECT_DOUBLE_EQ(row[3].AsDouble(), static_cast<double>(exp_sum_i) /
                                            static_cast<double>(exp_cnt_i));
    EXPECT_EQ(row[4].AsInt64(), exp_min_i);
    EXPECT_EQ(row[5].AsInt64(), exp_max_i);
    EXPECT_EQ(row[6].AsInt64(), exp_band_i);
    EXPECT_EQ(row[7].AsInt64(), exp_bor_i);
    EXPECT_EQ(row[8].AsInt64(), exp_bxor_i);
    EXPECT_EQ(row[9].AsInt64(), exp_cnt_d);
    EXPECT_DOUBLE_EQ(row[10].AsDouble(), exp_sum_d);
    EXPECT_DOUBLE_EQ(row[11].AsDouble(),
                     exp_sum_d / static_cast<double>(exp_cnt_d));
    EXPECT_DOUBLE_EQ(row[12].AsDouble(), exp_min_d);
    EXPECT_DOUBLE_EQ(row[13].AsDouble(), exp_max_d);
    EXPECT_EQ(row[14].AsInt64(), exp_cnt_s);

    // Overflow check on INT64 SUM in the bulk path.
    const Schema ov_in("ov_in", {Column("i", ValueType::kInt64)});
    const Schema ov_out("ov_out", {Column("sum_i", ValueType::kInt64)});
    std::vector<Expression> ov_aggs{std::make_shared<AggregateExpression>(
        AggregationType::kSum, ColumnValueExp("i"), false)};
    auto ov_sink = std::make_shared<OocGroupAggSink>(
        ov_in, std::vector<Expression>{}, std::move(ov_aggs), ov_out);
    ASSERT_EQ(ov_sink->Init(&pctx, 1), Status::kSuccess);
    DataChunk ov_chunk(ov_in, 2);
    ov_chunk.Append(Row({Value(std::numeric_limits<int64_t>::max())}),
                    RowPosition());
    ov_chunk.Append(Row({Value(int64_t{1})}), RowPosition());
    ASSERT_SUCCESS(TestConsumeChunk(*ov_sink, &pctx, 0, ov_chunk));
    ASSERT_SUCCESS(ov_sink->Combine(&pctx));
    EXPECT_EQ(ov_sink->Finalize(&pctx).GetStatus().GetCode(),
              StatusCode::kIsInfinity);

    EXPECT_EQ(txn.Abort(), Status::kSuccess);
  }

  db->DeleteAll();
}

TEST(PipelineP3bTest, FilterOpAllPassAndEmptyFastPaths) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  DataChunk chunk(schema, 8);
  for (int64_t i = 1; i <= 8; ++i) {
    chunk.Append(Row({Value(i), Value(i * 10)}), RowPosition());
  }
  QueryMemoryGrant grant{};
  PipelineContext pctx(nullptr, std::move(grant));
  DataChunk out;
  bool exhausted = false;

  FilterOp all_pass_op(
      BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{0}))),
      schema);
  ASSERT_EQ(TestProcessChunk(all_pass_op, &pctx, chunk, &out, &exhausted),
            Status::kSuccess);

  EXPECT_EQ(all_pass_op.AllPassBatches(), 1U);
  EXPECT_EQ(all_pass_op.EmptyBatches(), 0U);
  ASSERT_EQ(out.Size(), 8U);
  EXPECT_EQ(out.RowAt(0)[0].AsInt64(), 1);
  EXPECT_EQ(out.RowAt(7)[1].AsInt64(), 80);

  FilterOp none_pass_op(
      BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{100}))),
      schema);
  ASSERT_EQ(TestProcessChunk(none_pass_op, &pctx, chunk, &out, &exhausted),
            Status::kSuccess);

  EXPECT_EQ(none_pass_op.EmptyBatches(), 1U);
  EXPECT_EQ(none_pass_op.AllPassBatches(), 0U);
  EXPECT_TRUE(out.Empty());

  FilterOp partial_op(
      BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{5}))),
      schema);
  ASSERT_EQ(TestProcessChunk(partial_op, &pctx, chunk, &out, &exhausted),
            Status::kSuccess);

  EXPECT_EQ(partial_op.AllPassBatches(), 0U);
  EXPECT_EQ(partial_op.EmptyBatches(), 0U);
  ASSERT_EQ(out.Size(), 3U);
  EXPECT_EQ(out.RowAt(0)[0].AsInt64(), 6);
  EXPECT_EQ(out.RowAt(2)[0].AsInt64(), 8);

  FilterOp const_true_op(ConstantValueExp(Value(int64_t{1})), schema);
  FilterOp const_false_op(ConstantValueExp(Value(int64_t{0})), schema);

  EXPECT_TRUE(const_true_op.IsPassThrough());
  EXPECT_FALSE(const_false_op.IsPassThrough());
  ASSERT_EQ(TestProcessChunk(const_true_op, &pctx, chunk, &out, &exhausted),
            Status::kSuccess);
  EXPECT_EQ(out.Size(), 8U);
  ASSERT_EQ(TestProcessChunk(const_false_op, &pctx, chunk, &out, &exhausted),
            Status::kSuccess);
  EXPECT_TRUE(out.Empty());
  EXPECT_EQ(const_false_op.EmptyBatches(), 1U);
}

TEST(PipelineP3bTest, IntegerAvgCombinesWorkerPartialsAcrossSpill) {
  const Schema input(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema output("out", {Column("k", ValueType::kInt64),
                              Column("avg", ValueType::kDouble)});
  constexpr int64_t large = int64_t{1} << 53;
  DataChunk left(input, 3), right(input, 3);
  for (auto* chunk : {&left, &right}) {
    chunk->Append(Row({Value(1), Value(chunk == &left ? large + 1 : -large)}),
                  RowPosition());
    chunk->Append(Row({Value(2), Value(INT64_MAX)}), RowPosition());
    chunk->Append(Row({Value(3), Value()}), RowPosition());
  }

  for (bool spill : {false, true}) {
    SCOPED_TRACE(spill);
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    OocGroupAggSink sink(
        input, {ColumnValueExp("k")},
        {AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("v"))},
        output);
    ASSERT_SUCCESS(sink.Init(&ctx, 2));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, left));
    if (spill) ASSERT_SUCCESS(sink.OnSpillRequested(&ctx, 0));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 1, right));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, result,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(result->Open(&ctx));
    std::vector<Row> rows;
    DataChunk batch;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, has, TestNextChunk(*result, &ctx, &batch));
      if (!has) break;
      for (size_t i = 0; i < batch.Size(); ++i) rows.push_back(batch.RowAt(i));
    }

    std::sort(rows.begin(), rows.end(),
              [](const Row& a, const Row& b) { return a[0] < b[0]; });
    EXPECT_EQ(rows, (std::vector<Row>{Row({Value(1), Value(0.5)}),
                                      Row({Value(2), Value(0x1p63)}),
                                      Row({Value(3), Value()})}));
  }
}

TEST(PipelineP3bTest, OocGroupAggSingleInt64KeyColumnarPath) {
  const Schema in_schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema out_schema(
      "out", {Column("k", ValueType::kInt64), Column("cnt", ValueType::kInt64),
              Column("s", ValueType::kInt64)});
  std::vector<Expression> keys{ColumnValueExp("k")};
  std::vector<Expression> aggs{
      std::make_shared<AggregateExpression>(AggregationType::kCount,
                                            ColumnValueExp("*"), false),
      std::make_shared<AggregateExpression>(AggregationType::kSum,
                                            ColumnValueExp("v"), false),
  };
  QueryMemoryGrant grant{};
  PipelineContext pctx(nullptr, std::move(grant));
  auto sink = std::make_shared<OocGroupAggSink>(in_schema, keys, aggs,
                                                out_schema, "Int64FastAgg");
  ASSERT_EQ(sink->Init(&pctx, 1), Status::kSuccess);

  DataChunk chunk(in_schema, 12);
  for (int64_t i = 0; i < 10; ++i) {
    chunk.Append(Row({Value(i % 3), Value(i + 1)}), RowPosition());
  }
  chunk.Append(Row({Value(), Value(int64_t{100})}), RowPosition());
  chunk.Append(Row({Value(), Value(int64_t{50})}), RowPosition());
  ASSERT_EQ(TestConsumeChunk(*sink, &pctx, 0, chunk), Status::kSuccess);
  auto src_or = sink->Finalize(&pctx);
  ASSERT_EQ(src_or.GetStatus(), Status::kSuccess);
  ASSERT_EQ(src_or.Value()->Open(&pctx), Status::kSuccess);
  DataChunk out;
  ASSERT_EQ(TestNextChunk(*src_or.Value(), &pctx, &out, 16).GetStatus(),
            Status::kSuccess);

  EXPECT_EQ(sink->Int64FastKeyRows(), 12U);
  ASSERT_EQ(out.Size(), 4U);
  std::unordered_map<int64_t, std::pair<int64_t, int64_t>> by_key;
  std::optional<std::pair<int64_t, int64_t>> null_group;
  for (size_t r = 0; r < out.Size(); ++r) {
    Row row = out.RowAt(r);
    if (row[0].IsNull()) {
      null_group = {row[1].AsInt64(), row[2].AsInt64()};
    } else {
      by_key[row[0].AsInt64()] = {row[1].AsInt64(), row[2].AsInt64()};
    }
  }
  if (!null_group.has_value()) {
    FAIL();
  }
  EXPECT_EQ(*null_group, (std::pair<int64_t, int64_t>{2, 150}));
  EXPECT_EQ(by_key[0], (std::pair<int64_t, int64_t>{4, 22}));
  EXPECT_EQ(by_key[1], (std::pair<int64_t, int64_t>{3, 15}));
  EXPECT_EQ(by_key[2], (std::pair<int64_t, int64_t>{3, 18}));

  Column uk_col("uk", ValueType::kInt64);
  uk_col.SetUnsigned(true);
  const Schema u_in("ut", {uk_col, Column("v", ValueType::kInt64)});
  const Schema u_out("uout", {uk_col, Column("cnt", ValueType::kInt64)});
  auto u_sink = std::make_shared<OocGroupAggSink>(
      u_in, std::vector<Expression>{ColumnValueExp("uk")},
      std::vector<Expression>{std::make_shared<AggregateExpression>(
          AggregationType::kCount, ColumnValueExp("*"), false)},
      u_out, "Uint64FastAgg");
  ASSERT_EQ(u_sink->Init(&pctx, 1), Status::kSuccess);
  const Value big_u =
      Value(static_cast<int64_t>(uint64_t{1} << 63)).WithUnsigned();
  DataChunk u_chunk(u_in, 4);
  u_chunk.Append(Row({big_u, Value(int64_t{1})}), RowPosition());
  u_chunk.Append(Row({big_u, Value(int64_t{2})}), RowPosition());
  ASSERT_EQ(TestConsumeChunk(*u_sink, &pctx, 0, u_chunk), Status::kSuccess);
  auto u_src_or = u_sink->Finalize(&pctx);
  ASSERT_EQ(u_src_or.GetStatus(), Status::kSuccess);
  ASSERT_EQ(u_src_or.Value()->Open(&pctx), Status::kSuccess);
  DataChunk u_res;
  ASSERT_EQ(TestNextChunk(*u_src_or.Value(), &pctx, &u_res, 8).GetStatus(),
            Status::kSuccess);

  EXPECT_EQ(u_sink->Int64FastKeyRows(), 2U);
  ASSERT_EQ(u_res.Size(), 1U);
  EXPECT_TRUE(u_res.RowAt(0)[0].IsUnsigned());
  EXPECT_EQ(static_cast<uint64_t>(u_res.RowAt(0)[0].AsInt64()),
            uint64_t{1} << 63);
  EXPECT_EQ(u_res.RowAt(0)[1].AsInt64(), 2);
}

TEST(PipelineP3bTest, OocGroupAggHavingAndOutputLimit) {
  const Schema in_schema("t", {Column("g", ValueType::kInt64)});
  const Schema out_schema("out", {Column("g", ValueType::kInt64),
                                  Column("cnt", ValueType::kInt64)});
  const Expression having = BinaryExpressionExp(
      ColumnValueExp("cnt"), BinaryOperation::kGreaterThanEquals,
      ConstantValueExp(Value(int64_t{4})));

  auto run = [&](bool always_spill, std::optional<size_t> limit) {
    TestKnobsGuard guard(always_spill ? 16384 : 0, always_spill);
    QueryMemoryGrant grant{};
    PipelineContext pctx(nullptr, std::move(grant));
    auto sink = std::make_shared<OocGroupAggSink>(
        in_schema, std::vector<Expression>{ColumnValueExp("g")},
        std::vector<Expression>{std::make_shared<AggregateExpression>(
            AggregationType::kCount, ColumnValueExp("*"), false)},
        out_schema, "HavingLimitAgg");
    sink->SetHavingPredicate(having);
    if (limit.has_value()) {
      sink->SetOutputLimit(*limit);
    }
    EXPECT_EQ(sink->Init(&pctx, 1), Status::kSuccess);
    DataChunk chunk(in_schema, 64);
    for (int64_t g = 0; g < 10; ++g) {
      for (int64_t r = 0; r < g; ++r) {
        chunk.Append(Row({Value(g)}), RowPosition());
      }
    }
    EXPECT_EQ(TestConsumeChunk(*sink, &pctx, 0, chunk), Status::kSuccess);
    auto src_or = sink->Finalize(&pctx);
    EXPECT_EQ(src_or.GetStatus(), Status::kSuccess);
    EXPECT_EQ(src_or.Value()->Open(&pctx), Status::kSuccess);
    std::vector<Row> rows;
    DataChunk batch;
    while (true) {
      auto has_or = TestNextChunk(*src_or.Value(), &pctx, &batch, 4);
      EXPECT_EQ(has_or.GetStatus(), Status::kSuccess);
      if (!has_or.HasValue() || !has_or.Value()) {
        break;
      }
      for (size_t r = 0; r < batch.Size(); ++r) {
        rows.push_back(batch.RowAt(r));
      }
    }
    return rows;
  };

  const std::vector<Row> in_mem_all = run(false, std::nullopt);
  const std::vector<Row> spill_all = run(true, std::nullopt);
  const std::vector<Row> in_mem_lim = run(false, size_t{2});
  const std::vector<Row> spill_lim = run(true, size_t{2});

  EXPECT_EQ(in_mem_all.size(), 6U);
  EXPECT_EQ(spill_all.size(), 6U);
  for (const Row& r : in_mem_all) {
    EXPECT_GE(r[1].AsInt64(), 4);
  }
  for (const Row& r : spill_all) {
    EXPECT_GE(r[1].AsInt64(), 4);
  }
  EXPECT_EQ(in_mem_lim.size(), 2U);
  EXPECT_EQ(spill_lim.size(), 2U);
  for (const Row& r : in_mem_lim) {
    EXPECT_GE(r[1].AsInt64(), 4);
  }
  for (const Row& r : spill_lim) {
    EXPECT_GE(r[1].AsInt64(), 4);
  }
}

TEST(PipelineP3bTest, PipelineLoweringFusesHavingAndLimitIntoGroupAgg) {
  const std::string prefix = "p3b_agg_fuse_" + RandomString();
  auto db_or = Database::Create(prefix);
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();

  {
    TransactionContext setup = db->BeginContext();
    SqlEngine eng(*db);
    ASSERT_TRUE(eng.Execute(setup,
                            "CREATE TABLE agg_fuse_t (id INT64 PRIMARY KEY, "
                            "g INT64, v INT64);")
                    .HasValue());
    std::string ins = "INSERT INTO agg_fuse_t VALUES ";
    int id = 0;
    for (int g = 0; g < 8; ++g) {
      for (int c = 0; c <= g; ++c) {
        if (id > 0) {
          ins += ',';
        }
        ins += "(" + std::to_string(id++) + "," + std::to_string(g) + "," +
               std::to_string(c + 1) + ")";
      }
    }
    auto ins_or = eng.Execute(setup, ins + ";");
    ASSERT_TRUE(ins_or.HasValue()) << eng.LastError();
    (void)ins_or.Value().Collect();
    ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
  }

  const std::string sql_having =
      "SELECT g, COUNT(*) AS cnt FROM agg_fuse_t GROUP BY g "
      "HAVING COUNT(*) >= 5 ORDER BY g;";
  const std::string sql_having_limit =
      "SELECT g, COUNT(*) AS cnt FROM agg_fuse_t GROUP BY g "
      "HAVING COUNT(*) >= 5 LIMIT 2;";

  auto run_sql = [&](const std::string& sql, bool always_spill) {
    TestKnobsGuard guard(always_spill ? 16384 : 0, always_spill);
    TransactionContext ctx = db->BeginContext();
    SqlEngine eng(*db);
    auto exec_or = eng.Prepare(ctx, sql);
    EXPECT_TRUE(exec_or.HasValue()) << sql << " err=" << eng.LastError();
    std::vector<Row> rows;
    if (exec_or.HasValue()) {
      Executor exec = exec_or.MoveValue();
      rows = DrainExecutor(exec.get());
      EXPECT_EQ(exec->GetStatus().GetCode(), StatusCode::kSuccess) << sql;
    }
    EXPECT_EQ(ctx.txn_.Abort(), Status::kSuccess);
    return rows;
  };

  const std::vector<Row> having_mem = run_sql(sql_having, false);
  const std::vector<Row> having_spill = run_sql(sql_having, true);
  const std::vector<Row> lim_mem = run_sql(sql_having_limit, false);
  const std::vector<Row> lim_spill = run_sql(sql_having_limit, true);

  ASSERT_EQ(having_mem.size(), 4U);
  EXPECT_EQ(having_spill, having_mem);
  EXPECT_EQ(having_mem[0][0].AsInt64(), 4);
  EXPECT_EQ(having_mem[0][1].AsInt64(), 5);
  EXPECT_EQ(having_mem[3][0].AsInt64(), 7);
  EXPECT_EQ(having_mem[3][1].AsInt64(), 8);
  ASSERT_EQ(lim_mem.size(), 2U);
  ASSERT_EQ(lim_spill.size(), 2U);
  for (const Row& r : lim_mem) {
    EXPECT_GE(r[1].AsInt64(), 5);
  }
  for (const Row& r : lim_spill) {
    EXPECT_GE(r[1].AsInt64(), 5);
  }
}

TEST(PipelineP3bTest, PipelineLoweringFusesFilterIntoGroupAggSink) {
  const std::string prefix = "p3b_fuse_filter_agg_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  TransactionContext txn = db->BeginContext();
  const Schema schema(
      "t", {Column("g", ValueType::kInt64), Column("v", ValueType::kInt64)});
  Plan values = std::make_shared<ValuesPlan>(
      schema, std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{5})}),
                               Row({Value(int64_t{1}), Value(int64_t{15})}),
                               Row({Value(int64_t{2}), Value(int64_t{25})})});
  Plan sel = std::make_shared<SelectionPlan>(
      values,
      BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{10}))),
      values->GetStats());
  AggregatePayload payload;
  payload.group_keys = {{"g", ColumnValueExp("g")}};
  payload.aggregates = {
      {"cnt", std::make_shared<AggregateExpression>(AggregationType::kCount,
                                                    ColumnValueExp("*"))}};
  Plan agg = std::make_shared<HashAggregatePlan>(sel, std::move(payload));

  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                        PipelineLowering::Lower(agg, txn));

  ASSERT_GE(graph.stages.size(), 2U);
  ASSERT_EQ(graph.stages[0].operators.size(), 1U);
  EXPECT_NE(dynamic_cast<FilterOp*>(graph.stages[0].operators.front().get()),
            nullptr);
  const auto* agg_sink =
      dynamic_cast<const OocGroupAggSink*>(graph.stages[0].sink.get());
  ASSERT_NE(agg_sink, nullptr);

  PipelineExecutor exec(&txn, std::move(graph));
  std::vector<Row> out = DrainExecutor(&exec);
  EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  ASSERT_EQ(out.size(), 2U);
}

TEST(PipelineP3bTest,
     OocStreamGroupAggSourceStreamsOrderedGroupsWithNullsHavingAndOrderCheck) {
  const Schema input_schema(
      "t", {Column("g", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema output_schema(
      "o", {Column("g", ValueType::kInt64), Column("cnt", ValueType::kInt64),
            Column("sum_v", ValueType::kInt64)});
  const std::vector<Row> ordered_rows{
      Row({Value(), Value(int64_t{3})}),
      Row({Value(), Value(int64_t{7})}),
      Row({Value(int64_t{1}), Value(int64_t{10})}),
      Row({Value(int64_t{2}), Value(int64_t{20})}),
      Row({Value(int64_t{2}), Value(int64_t{30})}),
  };
  auto stream_src = std::make_shared<OocStreamGroupAggSource>(
      std::make_shared<RowVectorSource>(ordered_rows),
      std::vector<std::shared_ptr<PipelineOperator>>{}, input_schema,
      std::vector<Expression>{ColumnValueExp("g")},
      std::vector<Expression>{
          std::make_shared<AggregateExpression>(AggregationType::kCount,
                                                ColumnValueExp("*")),
          std::make_shared<AggregateExpression>(AggregationType::kSum,
                                                ColumnValueExp("v")),
      },
      BinaryExpressionExp(ColumnValueExp("cnt"),
                          BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(Value(int64_t{2}))),
      output_schema, "StreamAggregate", "", /*require_ordered_input=*/true);
  PipelineGraph graph;
  graph.output_schema = output_schema;
  graph.stages.push_back(PipelineStage{.id = 0,
                                       .name = "Root",
                                       .source = stream_src,
                                       .operators = {},
                                       .sink = nullptr,
                                       .output_binding = nullptr});
  PipelineExecutor exec(nullptr, std::move(graph));
  std::vector<Row> out;
  DataChunk batch;

  while (exec.NextBatch(&batch, 1) > 0) {
    ASSERT_EQ(batch.Size(), 1U);
    out.push_back(batch.RowAt(0));
    batch.Reset();
  }

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  ASSERT_EQ(out.size(), 2U);
  EXPECT_EQ(out[0], Row({Value(), Value(int64_t{2}), Value(int64_t{10})}));
  EXPECT_EQ(out[1],
            Row({Value(int64_t{2}), Value(int64_t{2}), Value(int64_t{50})}));

  auto bad_src = std::make_shared<OocStreamGroupAggSource>(
      std::make_shared<RowVectorSource>(
          std::vector<Row>{Row({Value(int64_t{2}), Value(int64_t{1})}),
                           Row({Value(int64_t{1}), Value(int64_t{2})})}),
      std::vector<std::shared_ptr<PipelineOperator>>{}, input_schema,
      std::vector<Expression>{ColumnValueExp("g")},
      std::vector<Expression>{std::make_shared<AggregateExpression>(
          AggregationType::kCount, ColumnValueExp("*"))},
      Expression{},
      Schema("o2", {Column("g", ValueType::kInt64),
                    Column("cnt", ValueType::kInt64)}),
      "StreamAggregate", "", /*require_ordered_input=*/true);
  PipelineGraph bad_graph;
  bad_graph.output_schema = Schema(
      "o2", {Column("g", ValueType::kInt64), Column("cnt", ValueType::kInt64)});
  bad_graph.stages.push_back(PipelineStage{.id = 0,
                                           .name = "Root",
                                           .source = bad_src,
                                           .operators = {},
                                           .sink = nullptr,
                                           .output_binding = nullptr});
  PipelineExecutor bad_exec(nullptr, std::move(bad_graph));
  (void)DrainExecutor(&bad_exec);
  EXPECT_EQ(bad_exec.GetStatus().GetCode(), StatusCode::kInvalidArgument);
}

TEST(PipelineP3bTest,
     PipelineLoweringStreamsOrderedStreamAggregateWithoutHashOrResort) {
  const std::string prefix = "p3b_stream_agg_lower_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  TransactionContext txn = db->BeginContext();
  const Schema schema(
      "t", {Column("g", ValueType::kInt64), Column("v", ValueType::kInt64)});
  Plan values = std::make_shared<ValuesPlan>(
      schema, std::vector<Row>{Row({Value(int64_t{2}), Value(int64_t{20})}),
                               Row({Value(), Value(int64_t{5})}),
                               Row({Value(int64_t{1}), Value(int64_t{10})}),
                               Row({Value(int64_t{2}), Value(int64_t{30})})});
  Plan sorted = std::make_shared<SortPlan>(
      values, std::vector<SortKey>{SortKey{.expression = ColumnValueExp("g"),
                                           .ascending = true,
                                           .nulls_first = true}});
  AggregatePayload payload;
  payload.group_keys = {{"g", ColumnValueExp("g")}};
  payload.aggregates = {
      {"sum_v", std::make_shared<AggregateExpression>(AggregationType::kSum,
                                                      ColumnValueExp("v"))}};
  Plan stream_agg =
      std::make_shared<StreamAggregatePlan>(sorted, std::move(payload));

  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                        PipelineLowering::Lower(stream_agg, txn));

  // Stage 0 is the SortPlan; Stage 1 is the root streaming output driven by
  // OocStreamGroupAggSource (no OocGroupAggSink and no AggregateOrder sort).
  ASSERT_EQ(graph.stages.size(), 2U);
  EXPECT_NE(dynamic_cast<const OocStreamGroupAggSource*>(
                graph.stages.back().source.get()),
            nullptr);

  PipelineExecutor exec(&txn, std::move(graph));
  const std::vector<Row> out = DrainExecutor(&exec);
  EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  ASSERT_EQ(out.size(), 3U);
  EXPECT_EQ(out[0], Row({Value(), Value(int64_t{5})}));
  EXPECT_EQ(out[1], Row({Value(int64_t{1}), Value(int64_t{10})}));
  EXPECT_EQ(out[2], Row({Value(int64_t{2}), Value(int64_t{50})}));
}

TEST(PipelineP3bTest,
     OocWindowSinkPartitionStreamingShortcutFinalizesPerPartition) {
  const std::string prefix = "p3b_win_part_stream_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  TransactionContext txn = db->BeginContext();
  const Schema input_schema(
      "t", {Column("p", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema output_schema(
      "w", {Column("p", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("s", ValueType::kInt64)});
  auto call = std::make_shared<WindowFunctionCallExpression>();
  call->function = "SUM";
  call->args = {ColumnValueExp("v")};
  call->partition_by = {ColumnValueExp("p")};
  const std::vector<NamedExpression> outputs{{"s", call}};
  const std::vector<Row> inputs{
      Row({Value(), Value(int64_t{4})}),
      Row({Value(), Value(int64_t{6})}),
      Row({Value(int64_t{1}), Value(int64_t{10})}),
      Row({Value(int64_t{1}), Value(int64_t{20})}),
      Row({Value(int64_t{2}), Value(int64_t{7})}),
      Row({Value(int64_t{2}), Value(int64_t{8})}),
  };

  for (const bool always_spill : {false, true}) {
    TestKnobsGuard guard(always_spill ? 32768 : 0, always_spill);
    auto sink = std::make_shared<OocWindowSink>(
        input_schema, output_schema, outputs, /*preserve_input_order=*/true,
        /*spill_capable_plan=*/false, /*plan_memory_budget_bytes=*/0,
        /*input_partition_ordered=*/true);
    Status st;

    const std::vector<Row> actual =
        ExecuteSink(output_schema, inputs, sink, &st, nullptr, &txn);

    ASSERT_EQ(st, Status::kSuccess);
    EXPECT_EQ(sink->StreamedPartitionCount(), 3U);
    EXPECT_LE(sink->PeakResidentRows(), 2U);
    ASSERT_EQ(actual.size(), 6U);
    EXPECT_EQ(actual[0][2], Value(int64_t{10}));
    EXPECT_EQ(actual[1][2], Value(int64_t{10}));
    EXPECT_EQ(actual[2][2], Value(int64_t{30}));
    EXPECT_EQ(actual[3][2], Value(int64_t{30}));
    EXPECT_EQ(actual[4][2], Value(int64_t{15}));
    EXPECT_EQ(actual[5][2], Value(int64_t{15}));
  }

  Plan values = std::make_shared<ValuesPlan>(input_schema, inputs);
  Plan sorted = std::make_shared<SortPlan>(
      values, std::vector<SortKey>{SortKey{.expression = ColumnValueExp("p"),
                                           .ascending = true,
                                           .nulls_first = true}});
  Plan win = std::make_shared<WindowPlan>(sorted, outputs);

  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, lowered,
                        PipelineLowering::Lower(win, txn));
  EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);

  ASSERT_GE(lowered.stages.size(), 2U);
  const auto* win_sink =
      dynamic_cast<const OocWindowSink*>(lowered.stages[1].sink.get());
  ASSERT_NE(win_sink, nullptr);
  EXPECT_TRUE(win_sink->InputPartitionOrdered());
}

TEST(PipelineP3bTest,
     OocSortSinkFusesTrailingPureColumnProjectionInMemoryAndSpilled) {
  const std::string prefix = "p3b_sort_proj_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  TransactionContext txn = db->BeginContext();
  const Schema input_schema(
      "t", {Column("v", ValueType::kVarChar), Column("ord", ValueType::kInt64),
            Column("extra", ValueType::kInt64)});
  const Schema out_schema("out", {Column("v", ValueType::kVarChar)});
  const Schema dup_schema("dup", {Column("v1", ValueType::kVarChar),
                                  Column("v2", ValueType::kVarChar)});
  std::vector<Row> rows;
  rows.reserve(64);
  for (int64_t i = 0; i < 64; ++i) {
    const int64_t ord = (i * 17) % 64;
    rows.push_back(
        Row({Value("val_" + std::to_string(ord)), Value(ord), Value(i * 100)}));
  }

  for (const bool always_spill : {false, true}) {
    TestKnobsGuard guard(always_spill ? 16384 : 0, always_spill);
    auto direct_sink = std::make_shared<OocSortSink>(
        std::vector<OocSortSink::KeySpec>{
            OocSortSink::KeySpec{.expression = ColumnValueExp("ord"),
                                 .ascending = true,
                                 .nulls_first = true,
                                 .column_slot = 1}},
        input_schema);
    direct_sink->SetOutputProjection({0}, out_schema);
    Status st;

    const std::vector<Row> direct_out =
        ExecuteSink(out_schema, rows, direct_sink, &st, nullptr, &txn);

    ASSERT_EQ(st, Status::kSuccess);
    ASSERT_EQ(direct_out.size(), 64U);
    for (int64_t i = 0; i < 64; ++i) {
      EXPECT_EQ(direct_out[static_cast<size_t>(i)],
                Row({Value("val_" + std::to_string(i))}));
    }

    auto dup_sink = std::make_shared<OocSortSink>(
        std::vector<OocSortSink::KeySpec>{
            OocSortSink::KeySpec{.expression = ColumnValueExp("ord"),
                                 .ascending = true,
                                 .nulls_first = true,
                                 .column_slot = 1}},
        input_schema);
    dup_sink->SetOutputProjection({0, 0}, dup_schema);

    const std::vector<Row> dup_out =
        ExecuteSink(dup_schema, rows, dup_sink, &st, nullptr, &txn);

    ASSERT_EQ(st, Status::kSuccess);
    ASSERT_EQ(dup_out.size(), 64U);
    EXPECT_EQ(dup_out[0], Row({Value("val_0"), Value("val_0")}));
    EXPECT_EQ(dup_out[63], Row({Value("val_63"), Value("val_63")}));

    Plan values = std::make_shared<ValuesPlan>(input_schema, rows);
    Plan sorted = std::make_shared<SortPlan>(
        values,
        std::vector<SortKey>{SortKey{.expression = ColumnValueExp("ord"),
                                     .ascending = true,
                                     .nulls_first = true}});
    Plan projected = std::make_shared<ProjectionPlan>(
        sorted, std::vector<NamedExpression>{{"v", ColumnValueExp("v")}});

    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                          PipelineLowering::Lower(projected, txn));

    ASSERT_EQ(graph.stages.size(), 2U);
    const auto* sort_sink =
        dynamic_cast<const OocSortSink*>(graph.stages[0].sink.get());
    ASSERT_NE(sort_sink, nullptr);
    EXPECT_FALSE(sort_sink->HasOutputProjection());
    ASSERT_FALSE(graph.stages.back().operators.empty());
    EXPECT_NE(
        dynamic_cast<ProjectOp*>(graph.stages.back().operators.back().get()),
        nullptr);

    PipelineExecutor exec(&txn, std::move(graph));
    const std::vector<Row> actual = DrainExecutor(&exec);

    ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
    ASSERT_EQ(actual.size(), 64U);
    for (int64_t i = 0; i < 64; ++i) {
      EXPECT_EQ(actual[static_cast<size_t>(i)],
                Row({Value("val_" + std::to_string(i))}));
    }
  }

  Plan values = std::make_shared<ValuesPlan>(input_schema, rows);
  PipelineLoweringOptions post_opts;
  post_opts.post_sort_keys = {
      OocSortSink::KeySpec{.expression = ColumnValueExp("ord"),
                           .ascending = true,
                           .nulls_first = true,
                           .column_slot = 1}};
  post_opts.post_projection = {{"v", ColumnValueExp("v")}};
  post_opts.post_projection_schema = out_schema;

  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, post_graph,
                        PipelineLowering::Lower(values, txn, post_opts));

  ASSERT_EQ(post_graph.stages.size(), 2U);
  const auto* post_sort_sink =
      dynamic_cast<const OocSortSink*>(post_graph.stages[0].sink.get());
  ASSERT_NE(post_sort_sink, nullptr);
  EXPECT_FALSE(post_sort_sink->HasOutputProjection());
  ASSERT_FALSE(post_graph.stages.back().operators.empty());
  EXPECT_NE(
      dynamic_cast<ProjectOp*>(post_graph.stages.back().operators.back().get()),
      nullptr);

  PipelineExecutor post_exec(&txn, std::move(post_graph));
  const std::vector<Row> post_actual = DrainExecutor(&post_exec);
  EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);

  ASSERT_EQ(post_exec.GetStatus(), Status::kSuccess);
  ASSERT_EQ(post_actual.size(), 64U);
  EXPECT_EQ(post_actual[0], Row({Value("val_0")}));
  EXPECT_EQ(post_actual[63], Row({Value("val_63")}));
}

TEST(PipelineP3bTest, FoldedProbeDomainKeepsBinaryBuildKeysDistinct) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(RandomString()));
  auto txn = db->BeginContext();
  const Schema schema("t", {Column("k", ValueType::kVarChar)});
  const std::vector<Row> left{Row({Value("A")})};
  const std::vector<Row> right{Row({Value("a")}), Row({Value("A")}),
                               Row({Value("A")})};

  for (const auto kind : {JoinKind::kSemi, JoinKind::kAnti}) {
    OocHashJoinSpec spec;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.left_schema = schema;
    spec.right_schema = schema;
    spec.kind = kind;
    spec.build_left = false;
    spec.semi_reduction = true;
    auto join = std::make_shared<OocHashJoinContext>(spec);
    auto probe = std::make_shared<RowVectorSource>(left);
    PipelineGraph graph;
    graph.output_schema = schema;
    graph.stages.push_back(
        PipelineStage{.id = 0,
                      .name = "Intake",
                      .source = probe,
                      .operators = {},
                      .sink = std::make_shared<OocSemiProbeIntakeSink>(join),
                      .output_binding = nullptr});
    graph.stages.push_back(
        PipelineStage{.id = 1,
                      .name = "Build",
                      .source = std::make_shared<RowVectorSource>(right),
                      .operators = {},
                      .sink = std::make_shared<OocHashBuildSink>(join),
                      .output_binding = nullptr});
    graph.stages.push_back(PipelineStage{
        .id = 2,
        .name = "Output",
        .source = std::make_shared<OocAdaptiveHashProbeSource>(
            join, probe, std::vector<std::shared_ptr<PipelineOperator>>{}),
        .operators = {},
        .sink = nullptr,
        .output_binding = nullptr});

    PipelineExecutor exec(&txn, std::move(graph));
    auto rows = DrainExecutor(&exec);

    ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
    EXPECT_EQ(rows, kind == JoinKind::kSemi ? left : std::vector<Row>{});
    EXPECT_EQ(join->semi_duplicate_keys_pruned, 1U);
  }
}

TEST(PipelineP3bTest,
     SemiReductionRescansResettableProbeSourceWithoutSpillStore) {
  const std::string prefix = "p3b_semi_rescan_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  TransactionContext txn = db->BeginContext();
  const Schema probe_schema(
      "l", {Column("k", ValueType::kInt64), Column("p", ValueType::kVarChar)});
  const Schema build_schema(
      "r", {Column("k", ValueType::kInt64), Column("b", ValueType::kInt64)});
  std::vector<Row> probe_rows;
  probe_rows.reserve(40);
  std::vector<Row> build_rows;
  build_rows.reserve(40);
  for (int64_t i = 0; i < 40; ++i) {
    probe_rows.push_back(Row({Value(i), Value("probe_" + std::to_string(i))}));
  }
  for (int64_t i = 0; i < 80; i += 2) {
    build_rows.push_back(Row({Value(i), Value(i * 10)}));
  }

  for (const bool always_spill : {false, true}) {
    TestKnobsGuard guard(always_spill ? 32768 : 0, always_spill);

    OocHashJoinSpec spec;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.left_schema = probe_schema;
    spec.right_schema = build_schema;
    spec.kind = JoinKind::kSemi;
    spec.build_left = false;
    spec.semi_reduction = true;
    auto join_ctx = std::make_shared<OocHashJoinContext>(spec);
    join_ctx->semi_probe_rescan = true;

    size_t reset_count = 0;
    auto probe_source = std::make_shared<StreamingExecutorSource>(
        std::make_shared<ValuesExecutor>(probe_rows), "ValuesProbe",
        [probe_rows, &reset_count](PipelineContext*) -> Executor {
          ++reset_count;
          return std::make_shared<ValuesExecutor>(probe_rows);
        });
    ASSERT_TRUE(probe_source->CanReset());

    PipelineGraph direct_graph;
    direct_graph.output_schema = probe_schema;
    direct_graph.stages.push_back(PipelineStage{
        .id = 0,
        .name = "SemiProbeIntake",
        .source = probe_source,
        .operators = {},
        .sink = std::make_shared<OocSemiProbeIntakeSink>(join_ctx),
        .output_binding = nullptr,
    });
    direct_graph.stages.push_back(PipelineStage{
        .id = 1,
        .name = "HashBuild",
        .source = std::make_shared<RowVectorSource>(build_rows),
        .operators = {},
        .sink = std::make_shared<OocHashBuildSink>(join_ctx),
        .output_binding = nullptr,
    });
    direct_graph.stages.push_back(PipelineStage{
        .id = 2,
        .name = "Output",
        .source = std::make_shared<OocAdaptiveHashProbeSource>(
            join_ctx, probe_source,
            std::vector<std::shared_ptr<PipelineOperator>>{}),
        .operators = {},
        .sink = nullptr,
        .output_binding = nullptr,
    });

    PipelineExecutor direct_exec(&txn, std::move(direct_graph));
    const std::vector<Row> direct_out = DrainExecutor(&direct_exec);

    ASSERT_EQ(direct_exec.GetStatus(), Status::kSuccess);
    EXPECT_EQ(reset_count, 1U);
    EXPECT_EQ(join_ctx->reduced_probe_store, nullptr);
    ASSERT_EQ(direct_out.size(), 20U);

    Plan left_plan = std::make_shared<ValuesPlan>(probe_schema, probe_rows);
    Plan right_plan = std::make_shared<ValuesPlan>(build_schema, build_rows);
    auto join_plan = std::make_shared<ProductPlan>(
        left_plan, std::vector<ColumnName>{ColumnName("l", "k")}, right_plan,
        std::vector<ColumnName>{ColumnName("r", "k")}, JoinKind::kSemi);
    join_plan->PreferSemiReduction();

    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, lowered,
                          PipelineLowering::Lower(join_plan, txn));

    ASSERT_EQ(lowered.stages.size(), 3U);
    ASSERT_NE(lowered.stages[0].source, nullptr);
    EXPECT_TRUE(lowered.stages[0].source->CanReset());

    PipelineExecutor exec(&txn, std::move(lowered));
    const std::vector<Row> actual = DrainExecutor(&exec);

    ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
    ASSERT_EQ(actual.size(), 20U);
    std::unordered_set<int64_t> seen_keys;
    for (const Row& row : actual) {
      seen_keys.insert(row[0].value.int_value);
    }
    EXPECT_EQ(seen_keys.size(), 20U);
    for (int64_t i = 0; i < 40; i += 2) {
      EXPECT_TRUE(seen_keys.contains(i));
    }
  }

  EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);
}

class ReplayableRowSource final : public PipelineSource {
 public:
  explicit ReplayableRowSource(std::vector<Row> rows)
      : rows_(std::move(rows)) {}
  Status Open(PipelineContext* /*ctx*/) override {
    idx_ = 0;
    return Status::kSuccess;
  }
  StatusOr<bool> NextTile(PipelineContext* /*ctx*/, TileArena& arena,
                          TileView* out, size_t max_rows) override {
    out->Reset();
    if (idx_ >= rows_.size() || max_rows == 0) {
      return false;
    }
    const size_t end = std::min(rows_.size(), idx_ + max_rows);
    DataChunk tmp;
    for (size_t i = idx_; i < end; ++i) {
      tmp.Append(rows_[i]);
    }
    RETURN_IF_FAIL(TileViewFromDataChunk(tmp, arena, out));
    idx_ = end;
    return true;
  }
  [[nodiscard]] std::string Describe() const override {
    return "ReplayableRowSource";
  }

 private:
  std::vector<Row> rows_;
  size_t idx_{0};
};

TEST(PipelineP3bTest, IncrementalSortSourceReopenResetsStreamingState) {
  const Schema schema(
      "t", {Column("p", ValueType::kInt64), Column("s", ValueType::kInt64)});
  const std::vector<Row> input{
      Row({Value(1), Value(30)}),
      Row({Value(1), Value(10)}),
      Row({Value(2), Value(20)}),
      Row({Value(2), Value(5)}),
  };
  const std::vector<Row> expected{
      Row({Value(1), Value(10)}),
      Row({Value(1), Value(30)}),
      Row({Value(2), Value(5)}),
      Row({Value(2), Value(20)}),
  };
  IncrementalSortSource src(
      std::make_shared<ReplayableRowSource>(input), {}, schema,
      {OocSortSink::KeySpec{.expression = ColumnValueExp("p"),
                            .ascending = true,
                            .column_slot = slot_t{0}}},
      {OocSortSink::KeySpec{.expression = ColumnValueExp("s"),
                            .ascending = true,
                            .column_slot = slot_t{1}}});
  PipelineContext ctx(nullptr, QueryMemoryGrant{});

  auto drain_all = [&]() {
    std::vector<Row> rows;
    DataChunk chunk;
    while (true) {
      auto got = TestNextChunk(src, &ctx, &chunk, 2);
      EXPECT_TRUE(got.HasValue()) << got.GetStatus();
      if (!got.HasValue() || !got.Value()) {
        break;
      }
      for (size_t i = 0; i < chunk.Size(); ++i) {
        rows.push_back(chunk.RowAt(i));
      }
    }
    return rows;
  };

  ASSERT_EQ(src.Open(&ctx), Status::kSuccess);
  const std::vector<Row> first = drain_all();
  ASSERT_EQ(src.Open(&ctx), Status::kSuccess);
  const std::vector<Row> second = drain_all();

  EXPECT_EQ(first, expected);
  EXPECT_EQ(second, expected);
}

TEST(PipelineP3bTest, ConcatLeavesWorkersForProducersOpenedDuringPull) {
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  auto first = std::make_shared<DeferredPipelineSource>();
  auto second = std::make_shared<DeferredPipelineSource>();
  OocConcatSource concat({{first, {}, schema}, {second, {}, schema}}, schema);

  first->DeferUntilOpen();
  EXPECT_FALSE(concat.MaxParallelWorkers(nullptr).has_value());

  second->DeferUntilOpen();
  EXPECT_EQ(concat.MaxParallelWorkers(nullptr), 1U);
}

TEST(PipelineP3bTest, OocConcatSourceReopenReplaysAllChildren) {
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  const std::vector<Row> left_rows{Row({Value(1)}), Row({Value(2)})};
  const std::vector<Row> right_rows{Row({Value(3)}), Row({Value(4)})};
  const std::vector<Row> expected{Row({Value(1)}), Row({Value(2)}),
                                  Row({Value(3)}), Row({Value(4)})};
  std::vector<OocSetOpInputStream> inputs;
  inputs.push_back(OocSetOpInputStream{
      .source = std::make_shared<ReplayableRowSource>(left_rows),
      .operators = {},
      .schema = schema,
  });
  inputs.push_back(OocSetOpInputStream{
      .source = std::make_shared<ReplayableRowSource>(right_rows),
      .operators = {},
      .schema = schema,
  });
  OocConcatSource concat(std::move(inputs), schema);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});

  auto drain_all = [&]() {
    std::vector<Row> rows;
    DataChunk chunk;
    while (true) {
      auto got = TestNextChunk(concat, &ctx, &chunk, 2);
      EXPECT_TRUE(got.HasValue()) << got.GetStatus();
      if (!got.HasValue() || !got.Value()) {
        break;
      }
      for (size_t i = 0; i < chunk.Size(); ++i) {
        rows.push_back(chunk.RowAt(i));
      }
    }
    return rows;
  };

  ASSERT_EQ(concat.Open(&ctx), Status::kSuccess);
  const std::vector<Row> first = drain_all();
  ASSERT_EQ(concat.Open(&ctx), Status::kSuccess);
  const std::vector<Row> second = drain_all();

  EXPECT_EQ(first, expected);
  EXPECT_EQ(second, expected);
}

TEST(PipelineP3bTest,
     ExternalSorterOutputSourceMidBatchFailurePreservesPendingRowsOnRetry) {
  const TestKnobsGuard knobs(24ULL << 10, true);
  const Schema schema("t", {Column("k", ValueType::kInt64),
                            Column("pad", ValueType::kVarChar)});
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  OocSortSink sink({OocSortSink::KeySpec{.expression = ColumnValueExp("k"),
                                         .ascending = true,
                                         .column_slot = slot_t{0}}},
                   schema);
  ASSERT_EQ(sink.Init(&ctx, 1), Status::kSuccess);
  constexpr int64_t kRows = 160;
  DataChunk in;
  in.Reset(schema, kRows);
  for (int64_t i = kRows - 1; i >= 0; --i) {
    std::string payload(512, static_cast<char>('a' + (i % 26)));
    for (size_t j = 0; j < payload.size(); j += 17) {
      payload[j] =
          static_cast<char>('A' + ((i * 7 + static_cast<int64_t>(j)) % 26));
    }
    in.Append(Row({Value(i), Value(std::move(payload))}));
  }
  ASSERT_EQ(TestConsumeChunk(sink, &ctx, 0, in), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                        sink.Finalize(&ctx));
  ASSERT_EQ(out_src->Open(&ctx), Status::kSuccess);

  std::vector<int64_t> keys;
  bool injected_hit = false;
  ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(1);
  while (true) {
    DataChunk batch;
    StatusOr<bool> st = TestNextChunk(*out_src, &ctx, &batch, 64);
    if (!st.HasValue()) {
      ASSERT_EQ(st.GetStatus().GetCode(), StatusCode::kIOError);
      injected_hit = true;
      ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(0);
      continue;
    }
    if (!st.Value()) {
      break;
    }
    for (size_t i = 0; i < batch.Size(); ++i) {
      keys.push_back(batch.RowAt(i)[0].AsInt64());
    }
  }
  ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(0);

  EXPECT_TRUE(injected_hit);
  ASSERT_EQ(keys.size(), static_cast<size_t>(kRows));
  for (int64_t i = 0; i < kRows; ++i) {
    EXPECT_EQ(keys[static_cast<size_t>(i)], i);
  }
}

TEST(PipelineP3bTest, DistinctOutputSourceSkewBuildFailureRetriesLeaf) {
  const TestKnobsGuard knobs(16ULL << 10, true);
  const Schema schema("t", {Column("k", ValueType::kInt64),
                            Column("pad", ValueType::kVarChar)});
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  OocDistinctSink sink(schema, {slot_t{0}});
  ASSERT_EQ(sink.Init(&ctx, 1), Status::kSuccess);
  constexpr int64_t kKeys = 64;
  DataChunk in;
  in.Reset(schema, kKeys * 2);
  for (int64_t i = 0; i < kKeys; ++i) {
    in.Append(Row({Value(i), Value(std::string(256, 'd'))}));
    in.Append(Row({Value(i), Value(std::string(256, 'd'))}));
  }
  ASSERT_EQ(TestConsumeChunk(sink, &ctx, 0, in), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                        sink.Finalize(&ctx));
  ASSERT_EQ(out_src->Open(&ctx), Status::kSuccess);

  std::unordered_set<int64_t> seen;
  bool injected_hit = false;
  ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(1);
  while (true) {
    DataChunk batch;
    StatusOr<bool> st = TestNextChunk(*out_src, &ctx, &batch, 32);
    if (!st.HasValue()) {
      ASSERT_EQ(st.GetStatus().GetCode(), StatusCode::kIOError);
      injected_hit = true;
      ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(0);
      continue;
    }
    if (!st.Value()) {
      break;
    }
    for (size_t i = 0; i < batch.Size(); ++i) {
      seen.insert(batch.RowAt(i)[0].AsInt64());
    }
  }
  ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(0);

  EXPECT_TRUE(injected_hit);
  EXPECT_EQ(seen.size(), static_cast<size_t>(kKeys));
}

TEST(PipelineP3bTest, SetOpOutputSourceSkewBuildFailureRetriesLeaf) {
  const TestKnobsGuard knobs(16ULL << 10, true);
  const Schema schema("t", {Column("k", ValueType::kInt64),
                            Column("pad", ValueType::kVarChar)});
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  auto coord = std::make_shared<OocSetOpCoordinator>(
      SetOperationKind::kIntersectAll, schema,
      std::vector<Schema>{schema, schema});
  constexpr int64_t kKeys = 64;
  DataChunk left;
  DataChunk right;
  left.Reset(schema, kKeys);
  right.Reset(schema, kKeys);
  for (int64_t i = 0; i < kKeys; ++i) {
    left.Append(Row({Value(i), Value(std::string(256, 'p'))}));
    right.Append(Row({Value(i), Value(std::string(256, 'p'))}));
  }
  ASSERT_EQ(ConsumeSetOpChunk(*coord, &ctx, 0, left), Status::kSuccess);
  ASSERT_EQ(ConsumeSetOpChunk(*coord, &ctx, 1, right), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                        coord->Finalize(&ctx));
  ASSERT_EQ(out_src->Open(&ctx), Status::kSuccess);

  std::unordered_set<int64_t> seen;
  bool injected_hit = false;
  ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(1);
  while (true) {
    DataChunk batch;
    StatusOr<bool> st = TestNextChunk(*out_src, &ctx, &batch, 32);
    if (!st.HasValue()) {
      ASSERT_EQ(st.GetStatus().GetCode(), StatusCode::kIOError);
      injected_hit = true;
      ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(0);
      continue;
    }
    if (!st.Value()) {
      break;
    }
    for (size_t i = 0; i < batch.Size(); ++i) {
      seen.insert(batch.RowAt(i)[0].AsInt64());
    }
  }
  ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(0);

  EXPECT_TRUE(injected_hit);
  EXPECT_EQ(seen.size(), static_cast<size_t>(kKeys));
}

TEST(PipelineP3bTest,
     DistinctWorkersKeepParentStateFormatUnderSmallLocalBudget) {
  const TestKnobsGuard knobs(1ULL << 20, false);
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  auto count = std::make_shared<AggregateExpression>(AggregationType::kCount,
                                                     ColumnValueExp("v"), true);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  OocGroupAggSink sink(schema, {ColumnValueExp("k")},
                       std::vector<Expression>{count}, schema);
  ASSERT_EQ(sink.Init(&ctx, 8), Status::kSuccess);
  DataChunk input(schema, 2);
  input.Append(Row({Value(1), Value(5)}));
  input.Append(Row({Value(1), Value()}));

  ASSERT_EQ(TestConsumeChunk(sink, &ctx, 0, input), Status::kSuccess);
  ASSERT_EQ(TestConsumeChunk(sink, &ctx, 7, input), Status::kSuccess);
  ASSERT_EQ(sink.Combine(&ctx), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                        sink.Finalize(&ctx));
  ASSERT_EQ(source->Open(&ctx), Status::kSuccess);
  DataChunk result;
  ASSIGN_OR_ASSERT_FAIL(bool, has, TestNextChunk(*source, &ctx, &result, 16));

  ASSERT_TRUE(has);
  ASSERT_EQ(result.Size(), 1U);
  EXPECT_EQ(result.RowAt(0), Row({Value(1), Value(1)}));
}

TEST(PipelineP3bTest, GroupAggSkewAndMultiDistinctRetryPreservesAllGroups) {
  const TestKnobsGuard knobs(16ULL << 10, true);
  const Schema input_schema(
      "t",
      {Column("k", ValueType::kInt64), Column("a", ValueType::kInt64),
       Column("b", ValueType::kInt64), Column("pad", ValueType::kVarChar)});
  const Schema output_schema(
      "t", {Column("k", ValueType::kInt64), Column("ca", ValueType::kInt64),
            Column("sb", ValueType::kInt64)});
  auto cnt_a = std::make_shared<AggregateExpression>(
      AggregationType::kCount, ColumnValueExp("a"), /*distinct=*/true);
  auto sum_b = std::make_shared<AggregateExpression>(
      AggregationType::kSum, ColumnValueExp("b"), /*distinct=*/true);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  OocGroupAggSink sink(input_schema, {ColumnValueExp("k")},
                       std::vector<Expression>{cnt_a, sum_b}, output_schema);
  ASSERT_EQ(sink.Init(&ctx, 1), Status::kSuccess);
  constexpr int64_t kGroups = 4;
  constexpr int64_t kPerGroup = 40;
  DataChunk in;
  in.Reset(input_schema, kGroups * kPerGroup);
  for (int64_t g = 0; g < kGroups; ++g) {
    for (int64_t j = 0; j < kPerGroup; ++j) {
      in.Append(Row({Value(g), Value(j % 5), Value((j % 4) + 1),
                     Value(std::string(512, 'g'))}));
    }
  }
  ASSERT_EQ(TestConsumeChunk(sink, &ctx, 0, in), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                        sink.Finalize(&ctx));
  ASSERT_EQ(out_src->Open(&ctx), Status::kSuccess);

  std::unordered_map<int64_t, std::pair<int64_t, int64_t>> results;
  bool injected_hit = false;
  ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(1);
  while (true) {
    DataChunk batch;
    StatusOr<bool> st = TestNextChunk(*out_src, &ctx, &batch, 2);
    if (!st.HasValue()) {
      ASSERT_EQ(st.GetStatus().GetCode(), StatusCode::kIOError);
      injected_hit = true;
      ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(0);
      continue;
    }
    if (!st.Value()) {
      break;
    }
    for (size_t i = 0; i < batch.Size(); ++i) {
      const Row r = batch.RowAt(i);
      results[r[0].AsInt64()] = {r[1].AsInt64(), r[2].AsInt64()};
    }
  }
  ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(0);

  EXPECT_TRUE(injected_hit);
  ASSERT_EQ(results.size(), static_cast<size_t>(kGroups));
  for (int64_t g = 0; g < kGroups; ++g) {
    EXPECT_EQ(results[g].first, 5);
    EXPECT_EQ(results[g].second, 10);
  }
}

TEST(PipelineP3bTest, OocBandJoinSourcePairSorterFinishFailureRetriesBlock) {
  const TestKnobsGuard knobs(24ULL << 10, true);
  const Schema left_schema("l", {Column("lk", ValueType::kInt64),
                                 Column("lp", ValueType::kVarChar)});
  const Schema right_schema("r", {Column("rk", ValueType::kInt64),
                                  Column("rp", ValueType::kVarChar)});
  const Schema out_schema = left_schema + right_schema;
  std::vector<Row> left_rows;
  std::vector<Row> right_rows;
  for (int64_t i = 0; i < 12; ++i) {
    left_rows.push_back(Row({Value(i), Value(std::string(256, 'l'))}));
    right_rows.push_back(Row({Value(i + 1), Value(std::string(256, 'r'))}));
  }
  OocBandJoinSource join(
      OocSetOpInputStream{
          .source = std::make_shared<RowVectorSource>(left_rows),
          .operators = {},
          .schema = left_schema,
      },
      OocSetOpInputStream{
          .source = std::make_shared<RowVectorSource>(right_rows),
          .operators = {},
          .schema = right_schema,
      },
      slot_t{0}, slot_t{0}, BinaryOperation::kLessThan, nullptr, out_schema,
      JoinKind::kInner, 2, 2, out_schema);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  ASSERT_EQ(join.Open(&ctx), Status::kSuccess);

  std::vector<std::pair<int64_t, int64_t>> emitted_pairs;
  bool injected_hit = false;
  ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(2);
  while (true) {
    DataChunk batch;
    StatusOr<bool> st = TestNextChunk(join, &ctx, &batch, 16);
    if (!st.HasValue()) {
      ASSERT_EQ(st.GetStatus().GetCode(), StatusCode::kIOError);
      injected_hit = true;
      ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(0);
      continue;
    }
    if (!st.Value()) {
      break;
    }
    for (size_t i = 0; i < batch.Size(); ++i) {
      const Row r = batch.RowAt(i);
      emitted_pairs.emplace_back(r[0].value.int_value, r[2].value.int_value);
    }
  }
  ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(0);

  EXPECT_TRUE(injected_hit);
  // lk in [0..11], rk in [1..12], lk < rk => 12 + 11 + ... + 1 = 78 pairs
  // in exact left-major order.
  std::vector<std::pair<int64_t, int64_t>> expected_pairs;
  for (int64_t l = 0; l < 12; ++l) {
    for (int64_t r = l + 1; r <= 12; ++r) {
      expected_pairs.emplace_back(l, r);
    }
  }
  EXPECT_EQ(emitted_pairs, expected_pairs);
}

TEST(PipelineP3bTest, PipelineExecutorRootLoopPollsStatementTimeout) {
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(4096);
  for (int64_t i = 0; i < 4096; ++i) {
    rows.push_back(Row({Value(i)}));
  }
  PipelineGraph graph;
  graph.output_schema = schema;
  graph.stages.push_back(PipelineStage{
      .id = 0,
      .name = "Root",
      .source = std::make_shared<RowVectorSource>(std::move(rows)),
      .operators = {std::make_shared<FilterOp>(
          BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kLessThan,
                              ConstantValueExp(Value(int64_t{-1}))),
          schema)},
      .sink = nullptr,
      .output_binding = nullptr,
  });
  PipelineExecutor exec(nullptr, std::move(graph));
  // Deadline 1 ns in the past triggers CheckThreadStatementTimeout immediately.
  Transaction::ScopedThreadStatementDeadline expired_deadline(1);
  DataChunk out;

  const size_t n = exec.NextBatch(&out, 16);

  EXPECT_EQ(n, 0U);
  EXPECT_EQ(exec.GetStatus().GetCode(), StatusCode::kQueryCanceled);
}

TEST(PipelineP3bTest, OocApplySourceInnerLoadFailureRetriesSameOuterRow) {
  const std::string prefix = "p3b_apply_retry_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  TransactionContext txn = db->BeginContext();
  const TestKnobsGuard knobs(24ULL << 10, true);
  const Schema outer_schema("o", {Column("id", ValueType::kInt64)});
  const Schema out_schema(
      "o", {Column("id", ValueType::kInt64), Column("y", ValueType::kInt64)});
  const std::vector<Row> outer_rows{Row({Value(int64_t{1})}),
                                    Row({Value(int64_t{2})})};
  auto inner_query = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{
          NamedExpression("y", ConstantValueExp(Value(int64_t{10})))},
      std::vector<std::string>{}, nullptr);
  OocApplySource apply(
      OocSetOpInputStream{
          .source = std::make_shared<RowVectorSource>(outer_rows),
          .operators = {},
          .schema = outer_schema,
      },
      std::nullopt, outer_schema, inner_query, "i", nullptr,
      JoinKind::kLeftOuter, out_schema);
  PipelineContext ctx(&txn, QueryMemoryGrant{});
  const Schema inner_schema("i", {Column("y", ValueType::kInt64)});
  ctx.subquery_executor = [&](TransactionContext& /*tx*/,
                              const SelectStatement& /*stmt*/,
                              const relational_detail::Scope* /*outer*/)
      -> StatusOr<relational_detail::Relation> {
    relational_detail::Relation rel;
    rel.schema = inner_schema;
    rel.rows.push_back(Row({Value(int64_t{10})}));
    return rel;
  };
  ASSERT_EQ(apply.Open(&ctx), Status::kSuccess);

  std::vector<Row> actual;
  bool injected_hit = false;
  ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(1);
  while (true) {
    DataChunk batch;
    StatusOr<bool> st = TestNextChunk(apply, &ctx, &batch, 4);
    if (!st.HasValue()) {
      ASSERT_EQ(st.GetStatus().GetCode(), StatusCode::kIOError);
      injected_hit = true;
      ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(0);
      continue;
    }
    if (!st.Value()) {
      break;
    }
    for (size_t i = 0; i < batch.Size(); ++i) {
      actual.push_back(batch.RowAt(i));
    }
  }
  ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(0);

  EXPECT_TRUE(injected_hit);
  ASSERT_EQ(actual.size(), 2U);
  EXPECT_EQ(actual[0], Row({Value(int64_t{1}), Value(int64_t{10})}));
  EXPECT_EQ(actual[1], Row({Value(int64_t{2}), Value(int64_t{10})}));
  EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);
}

TEST(PipelineP3bTest, NullWiringFailsLoudly) {
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  DataChunk out;

  StreamingExecutorSource null_streaming(nullptr, "NullStreaming");
  EXPECT_EQ(TestNextChunk(null_streaming, &ctx, &out, 4).GetStatus().GetCode(),
            StatusCode::kRuntimeError);

  LegacySource null_legacy(nullptr, "NullLegacy");
  EXPECT_EQ(TestNextChunk(null_legacy, &ctx, &out, 4).GetStatus().GetCode(),
            StatusCode::kRuntimeError);

  SpillableStoreSource null_store(nullptr);
  EXPECT_EQ(TestNextChunk(null_store, &ctx, &out, 4).GetStatus().GetCode(),
            StatusCode::kRuntimeError);

  PipelineGraph empty_graph;
  PipelineExecutor empty_exec(nullptr, std::move(empty_graph));
  EXPECT_EQ(empty_exec.NextBatch(&out, 4), 0U);
  EXPECT_EQ(empty_exec.GetStatus().GetCode(), StatusCode::kRuntimeError);

  PipelineGraph null_root_graph;
  null_root_graph.stages.push_back(PipelineStage{
      .id = 0,
      .name = "NullRoot",
      .source = nullptr,
      .operators = {},
      .sink = nullptr,
      .output_binding = nullptr,
  });
  PipelineExecutor null_root_exec(nullptr, std::move(null_root_graph));
  EXPECT_EQ(null_root_exec.NextBatch(&out, 4), 0U);
  EXPECT_EQ(null_root_exec.GetStatus().GetCode(), StatusCode::kRuntimeError);
}

TEST(PipelineP3bTest, LimitAndAdjacentDistinctResetOnReopen) {
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  DataChunk input;
  input.Append(Row({Value(int64_t{1})}));
  input.Append(Row({Value(int64_t{1})}));
  input.Append(Row({Value(int64_t{2})}));

  LimitOp limit_op(/*limit=*/1, /*offset=*/1);
  DataChunk out;
  bool exhausted = false;
  ASSERT_EQ(limit_op.Open(&ctx), Status::kSuccess);
  ASSERT_EQ(TestProcessChunk(limit_op, &ctx, input, &out, &exhausted),
            Status::kSuccess);
  ASSERT_EQ(out.Size(), 1U);
  EXPECT_TRUE(exhausted);

  exhausted = false;
  ASSERT_EQ(limit_op.Open(&ctx), Status::kSuccess);
  ASSERT_EQ(TestProcessChunk(limit_op, &ctx, input, &out, &exhausted),
            Status::kSuccess);
  ASSERT_EQ(out.Size(), 1U);
  EXPECT_EQ(out.RowAt(0), Row({Value(int64_t{1})}));
  EXPECT_TRUE(exhausted);

  AdjacentDistinctOp distinct_op;
  DataChunk single;
  single.Append(Row({Value(int64_t{7})}));
  exhausted = false;
  ASSERT_EQ(distinct_op.Open(&ctx), Status::kSuccess);
  ASSERT_EQ(TestProcessChunk(distinct_op, &ctx, single, &out, &exhausted),
            Status::kSuccess);
  ASSERT_EQ(out.Size(), 1U);

  ASSERT_EQ(distinct_op.Open(&ctx), Status::kSuccess);
  ASSERT_EQ(TestProcessChunk(distinct_op, &ctx, single, &out, &exhausted),
            Status::kSuccess);
  ASSERT_EQ(out.Size(), 1U);
  EXPECT_EQ(out.RowAt(0), Row({Value(int64_t{7})}));
}

TEST(PipelineP3bTest,
     AdjacentDistinctOnKeepsFirstPayloadAcrossSelectedBatches) {
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  AdjacentDistinctOp op(std::vector<slot_t>{1});
  DataChunk input, output;
  const auto nan = std::numeric_limits<double>::quiet_NaN();
  input.Append(Row({Value(0), Value(nan)}));
  input.Append(Row({Value(1), Value(-0.0)}));
  input.Append(Row({Value(2), Value()}));
  input.Append(Row({Value(3), Value(0.0)}));
  input.Append(Row({Value(4), Value(-nan)}));
  input.Append(Row({Value(5), Value()}));
  bool exhausted = false;
  ASSERT_SUCCESS(op.Open(&ctx));

  input.SetSelection(std::array<uint32_t, 3>{5, 2, 4});
  ASSERT_SUCCESS(TestProcessChunk(op, &ctx, input, &output, &exhausted));

  ASSERT_EQ(output.Size(), 2U);
  EXPECT_EQ(output.RowAt(0)[0], Value(5));
  EXPECT_EQ(output.RowAt(1)[0], Value(4));

  input.SetSelection(std::array<uint32_t, 2>{0, 0});
  ASSERT_SUCCESS(TestProcessChunk(op, &ctx, input, &output, &exhausted));
  EXPECT_TRUE(output.Empty());
  input.SetSelection(std::array<uint32_t, 3>{0, 1, 3});
  ASSERT_SUCCESS(TestProcessChunk(op, &ctx, input, &output, &exhausted));
  ASSERT_EQ(output.Size(), 1U);
  EXPECT_EQ(output.RowAt(0)[0], Value(1));
  EXPECT_TRUE(std::signbit(output.RowAt(0)[1].AsDouble()));

  ASSERT_SUCCESS(op.Open(&ctx));
  input.SetSelection(std::array<uint32_t, 1>{3});
  ASSERT_SUCCESS(TestProcessChunk(op, &ctx, input, &output, &exhausted));
  ASSERT_EQ(output.Size(), 1U);
  EXPECT_EQ(output.RowAt(0)[0], Value(3));
}

TEST(PipelineP3bTest, SharedCteReplaysSelectedSlicesAndReleasesGrant) {
  for (const bool spill : {false, true}) {
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          QueryMemoryCoordinator::Global().AcquireGrant(
                              size_t{4} << 20, size_t{64} << 10));
    PipelineContext ctx(nullptr, std::move(grant));
    {
      auto state = std::make_shared<OocSharedCteState>(
          Schema("t", {Column("s", ValueType::kVarChar)}));
      OocSharedCteSink sink(state);
      ASSERT_EQ(sink.Init(&ctx, 2), Status::kSuccess);
      std::array<DataChunk, 2> inputs;
      for (size_t worker : {0U, 1U}) {
        auto& input = inputs[worker];
        input.Append(Row({Value("discard")}));
        input.Append(Row({Value("selected long string for shared reads " +
                                std::to_string(worker))}));
        input.Append(Row({Value()}));
        input.SetSelection(std::array<uint32_t, 3>{1, 2, 1});
      }

      for (size_t worker : {0U, 1U}) {
        ASSERT_EQ(TestConsumeChunk(sink, &ctx, worker, inputs[worker]),
                  Status::kSuccess);
      }
      if (spill) ASSERT_EQ(sink.OnSpillRequested(&ctx, 0), Status::kSuccess);
      ASSERT_EQ(sink.Combine(&ctx), Status::kSuccess);
      ASSERT_TRUE(sink.Finalize(&ctx).HasValue());

      EXPECT_EQ(ctx.grant.UsedBytes() > 0, !spill);
      OocSharedCteSource reader(state);
      EXPECT_TRUE(reader.SupportsParallelPull());
      EXPECT_EQ(reader.MaxParallelWorkers(&ctx), 2U);
      for (size_t pass = 0; pass < 2; ++pass) {
        ASSERT_EQ(reader.Open(&ctx), Status::kSuccess);
        DataChunk out;
        size_t count = 0;
        for (;;) {
          ASSIGN_OR_ASSERT_FAIL(bool, got,
                                TestNextChunk(reader, &ctx, &out, 2));
          if (!got) break;
          ASSERT_LE(out.Size(), 2U);
          for (size_t i = 0; i < out.Size(); ++i) {
            ASSERT_LT(count, 6U);
            EXPECT_EQ(out.RowAt(i), inputs[count / 3].RowAt(count % 3));
            ++count;
          }
        }
        EXPECT_EQ(count, 6U);
      }
      for (size_t pass = 0; pass < 2; ++pass) {
        ASSERT_EQ(reader.OpenParallel(&ctx, 2), Status::kSuccess);
        for (size_t offset : {0U, 2U, 3U}) {
          for (size_t worker : {0U, 1U}) {
            DataChunk out;
            ASSIGN_OR_ASSERT_FAIL(
                bool, got,
                TestNextChunkParallel(reader, &ctx, worker, &out, 2));
            ASSERT_EQ(got, offset < 3);
            ASSERT_EQ(out.Size(), std::min<size_t>(2, 3 - offset));
            for (size_t i = 0; i < out.Size(); ++i)
              EXPECT_EQ(out.RowAt(i), inputs[worker].RowAt(offset + i));
          }
        }
      }
    }
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }
}

TEST(PipelineP3bTest, SemiReductionGathersSelectedBuildKeysAcrossWorkers) {
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  for (auto [kind, workers] : {std::pair{JoinKind::kSemi, 1U},
                               {JoinKind::kSemi, 2U},
                               {JoinKind::kAnti, 1U},
                               {JoinKind::kAnti, 2U}}) {
    SCOPED_TRACE(workers);
    SCOPED_TRACE(static_cast<int>(kind));
    for (const bool spill : {false, true}) {
      ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                            QueryMemoryCoordinator::Global().AcquireGrant(
                                size_t{4} << 20, size_t{64} << 10));
      PipelineContext ctx(nullptr, std::move(grant), workers);
      OocHashJoinSpec spec;
      spec.left_cols = {0};
      spec.right_cols = {0};
      spec.left_schema = schema;
      spec.right_schema = schema;
      spec.kind = kind;
      spec.build_left = false;
      spec.semi_reduction = true;
      auto join = std::make_shared<OocHashJoinContext>(spec);
      OocSemiProbeIntakeSink intake(join);
      ASSERT_SUCCESS(intake.Init(&ctx, 1));
      DataChunk probe(schema);
      for (int key : {1, 2, 3, 1}) probe.Append(Row({Value(key)}));
      probe.Append(Row({Value()}));
      ASSERT_SUCCESS(TestConsumeChunk(intake, &ctx, 0, probe));
      ASSERT_TRUE(intake.Finalize(&ctx).HasValue());
      OocHashBuildSink build(join);
      ASSERT_SUCCESS(build.Init(&ctx, workers));
      DataChunk first(schema), second(schema);
      first.Append(Row({Value(3)}));
      first.Append(Row({Value()}));
      first.Append(Row({Value(1)}));
      first.Append(Row({Value(99)}));
      std::vector<uint32_t> lanes(kDefaultVectorSize, 3);
      lanes[0] = 1;
      lanes.push_back(2);
      lanes.push_back(2);
      first.SetSelection(lanes);
      second.Append(Row({Value(1)}));
      second.Append(Row({Value(2)}));
      OocQueryMetrics metrics;

      {
        OocQueryScope scope(&metrics);
        ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, first));
        ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, workers - 1, second));
      }
      if (spill) ASSERT_SUCCESS(build.OnSpillRequested(&ctx, 0));
      ASSERT_SUCCESS(build.Combine(&ctx));
      ASSERT_TRUE(build.Finalize(&ctx).HasValue());

      EXPECT_EQ(metrics.Snapshot().row_conversions, 0U);
      EXPECT_EQ(join->semi_build_rows, first.Size() + second.Size());
      EXPECT_EQ(join->build_total_rows, join->semi_build_rows);
      EXPECT_EQ(join->semi_build_rows_kept, 2U);
      EXPECT_EQ(join->semi_duplicate_keys_pruned, 2U);
      EXPECT_EQ(join->spilled, spill);
      if (!spill) {
        ASSERT_TRUE(join->build_tile);
        EXPECT_EQ(join->build_tile->Size(), 2U);
      }
      OocAdaptiveHashProbeSource source(join, nullptr, {});
      ASSERT_SUCCESS(source.Open(&ctx));
      DataChunk out;
      std::vector<int64_t> keys;
      size_t nulls = 0;
      OocQueryScope probe_scope(&metrics);
      for (;;) {
        ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(source, &ctx, &out, 2));
        if (!more) break;
        for (size_t i = 0; i < out.Size(); ++i)
          if (out.ColumnAt(0).ValueAt(out.MapRowIndex(i)).IsNull())
            ++nulls;
          else
            keys.push_back(
                out.ColumnAt(0).ValueAt(out.MapRowIndex(i)).AsInt64());
      }
      if (!spill) EXPECT_EQ(metrics.Snapshot().row_conversions, 0U);
      std::ranges::sort(keys);
      EXPECT_EQ(nulls, kind == JoinKind::kAnti ? 1U : 0U);
      EXPECT_EQ(keys, (kind == JoinKind::kSemi ? std::vector<int64_t>{1, 1, 2}
                                               : std::vector<int64_t>{3}));
    }
  }
}

TEST(PipelineP3bTest, SemiProbeIntakeRetainsGrantUntilBuildFinalize) {
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  OocHashJoinSpec spec;
  spec.left_cols = {0};
  spec.right_cols = {0};
  spec.left_schema = schema;
  spec.right_schema = schema;
  spec.kind = JoinKind::kSemi;
  spec.semi_reduction = true;
  auto join_ctx = std::make_shared<OocHashJoinContext>(spec);
  join_ctx->semi_probe_rescan = true;

  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        QueryMemoryCoordinator::Global().AcquireGrant(
                            size_t{4} << 20, size_t{64} << 10));
  PipelineContext ctx(nullptr, std::move(grant));

  OocSemiProbeIntakeSink intake(join_ctx);
  ASSERT_EQ(intake.Init(&ctx, 1), Status::kSuccess);
  DataChunk probe_chunk;
  for (int64_t i = 0; i < 64; ++i) {
    probe_chunk.Append(Row({Value(i)}));
  }
  ASSERT_EQ(TestConsumeChunk(intake, &ctx, 0, probe_chunk), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, intake_out,
                        intake.Finalize(&ctx));
  EXPECT_NE(intake_out, nullptr);

  EXPECT_NE(join_ctx->semi_probe_domain, nullptr);
  EXPECT_TRUE(join_ctx->semi_domain_grant_cache.has_value());
  EXPECT_GT(ctx.grant.UsedBytes(), 0U);

  OocHashBuildSink build(join_ctx);
  ASSERT_EQ(build.Init(&ctx, 1), Status::kSuccess);
  ASSERT_EQ(TestConsumeChunk(build, &ctx, 0, probe_chunk), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, build_out,
                        build.Finalize(&ctx));
  EXPECT_NE(build_out, nullptr);
  EXPECT_EQ(join_ctx->semi_probe_domain, nullptr);
  EXPECT_FALSE(join_ctx->semi_domain_grant_cache.has_value());
  join_ctx->ReleaseResidentMemory();
}

namespace {

class CountingRowSource final : public PipelineSource {
 public:
  CountingRowSource(std::vector<Row> rows, size_t max_batch_rows = 4)
      : rows_(std::move(rows)), max_batch_rows_(max_batch_rows) {}

  Status Open(PipelineContext* /*ctx*/) override {
    ++open_count_;
    cursor_ = 0;
    return Status::kSuccess;
  }

  StatusOr<bool> NextTile(PipelineContext* /*ctx*/, TileArena& arena,
                          TileView* out, size_t max_rows) override {
    out->Reset();
    if (cursor_ >= rows_.size()) {
      return false;
    }
    const size_t n =
        std::min({max_rows, max_batch_rows_, rows_.size() - cursor_});
    if (n == 0) return false;
    DataChunk tmp;
    tmp.Reserve(n);
    for (size_t i = 0; i < n; ++i) {
      tmp.Append(rows_[cursor_ + i], RowPosition());
    }
    RETURN_IF_FAIL(TileViewFromDataChunk(tmp, arena, out));
    cursor_ += n;
    pulled_rows_ += n;
    return true;
  }

  [[nodiscard]] std::string Describe() const override {
    return "CountingRowSource";
  }

  [[nodiscard]] size_t OpenCount() const noexcept { return open_count_; }
  [[nodiscard]] size_t PulledRows() const noexcept { return pulled_rows_; }

 private:
  std::vector<Row> rows_;
  size_t max_batch_rows_{4};
  size_t cursor_{0};
  size_t open_count_{0};
  size_t pulled_rows_{0};
};

}  // namespace

TEST(PipelineP3bTest, OocBandJoinLeftMajorAllComparisonsAndJoinKinds) {
  const Schema side(
      "s", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema combined(
      "c", {Column("lk", ValueType::kInt64), Column("lv", ValueType::kInt64),
            Column("rk", ValueType::kInt64), Column("rv", ValueType::kInt64)});
  const std::vector<Row> lrows{
      Row({Value(), Value(int64_t{10})}),
      Row({Value(int64_t{1}), Value(int64_t{11})}),
      Row({Value(int64_t{1}), Value(int64_t{12})}),
      Row({Value(int64_t{3}), Value(int64_t{13})}),
      Row({Value(int64_t{6}), Value(int64_t{14})}),
  };
  const std::vector<Row> rrows{
      Row({Value(), Value(int64_t{20})}),
      Row({Value(int64_t{0}), Value(int64_t{21})}),
      Row({Value(int64_t{1}), Value(int64_t{22})}),
      Row({Value(int64_t{3}), Value(int64_t{23})}),
      Row({Value(int64_t{3}), Value(int64_t{24})}),
      Row({Value(int64_t{5}), Value(int64_t{25})}),
  };

  auto matches_op = [](BinaryOperation op, int64_t l, int64_t r) {
    switch (op) {
      case BinaryOperation::kLessThan:
        return l < r;
      case BinaryOperation::kLessThanEquals:
        return l <= r;
      case BinaryOperation::kGreaterThan:
        return l > r;
      case BinaryOperation::kGreaterThanEquals:
        return l >= r;
      default:
        return false;
    }
  };

  for (const bool always_spill : {false, true}) {
    const TestKnobsGuard knobs(32ULL << 10, always_spill);
    for (const BinaryOperation op :
         {BinaryOperation::kLessThan, BinaryOperation::kLessThanEquals,
          BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals}) {
      for (const JoinKind kind :
           {JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kRightOuter,
            JoinKind::kFullOuter, JoinKind::kSemi, JoinKind::kAnti}) {
        const bool left_only =
            (kind == JoinKind::kSemi || kind == JoinKind::kAnti);
        const Schema& out_schema = left_only ? side : combined;

        std::vector<Row> expected;
        std::vector<bool> r_matched(rrows.size(), false);
        for (const Row& l : lrows) {
          bool l_matched = false;
          if (!l[0].IsNull()) {
            const int64_t lk = l[0].value.int_value;
            for (size_t ri = 0; ri < rrows.size(); ++ri) {
              const Row& r = rrows[ri];
              if (r[0].IsNull()) {
                continue;
              }
              if (!matches_op(op, lk, r[0].value.int_value)) {
                continue;
              }
              l_matched = true;
              r_matched[ri] = true;
              if (kind == JoinKind::kSemi) {
                expected.push_back(l);
                break;
              }
              if (kind == JoinKind::kAnti) {
                break;
              }
              expected.push_back(l + r);
            }
          }
          if (!l_matched) {
            if (kind == JoinKind::kLeftOuter || kind == JoinKind::kFullOuter) {
              expected.push_back(l + Row({Value(), Value()}));
            } else if (kind == JoinKind::kAnti) {
              expected.push_back(l);
            }
          }
        }
        if (kind == JoinKind::kRightOuter || kind == JoinKind::kFullOuter) {
          for (size_t ri = 0; ri < rrows.size(); ++ri) {
            if (!r_matched[ri]) {
              expected.push_back(Row({Value(), Value()}) + rrows[ri]);
            }
          }
        }

        auto bj = std::make_shared<OocBandJoinSource>(
            OocSetOpInputStream{
                .source = std::make_shared<RowVectorSource>(lrows),
                .operators = {},
                .schema = side},
            OocSetOpInputStream{
                .source = std::make_shared<RowVectorSource>(rrows),
                .operators = {},
                .schema = side},
            slot_t{0}, slot_t{0}, op, Expression(), combined, kind, 2, 2,
            out_schema);
        PipelineGraph g;
        g.output_schema = out_schema;
        g.stages.push_back(PipelineStage{.id = 0,
                                         .name = "BJ",
                                         .source = bj,
                                         .operators = {},
                                         .sink = nullptr,
                                         .output_binding = nullptr});
        PipelineExecutor exec(nullptr, std::move(g));
        const std::vector<Row> actual = DrainExecutor(&exec);

        ASSERT_EQ(exec.GetStatus(), Status::kSuccess)
            << "spill=" << always_spill << " op=" << static_cast<int>(op)
            << " kind=" << static_cast<int>(kind);
        EXPECT_EQ(actual, expected)
            << "spill=" << always_spill << " op=" << static_cast<int>(op)
            << " kind=" << static_cast<int>(kind);
      }

      // Single join: 0 or 1 match succeeds, >1 match returns InvalidArgument.
      {
        const std::vector<Row> single_l{
            Row({Value(int64_t{1}), Value(int64_t{1})}),
            Row({Value(int64_t{5}), Value(int64_t{2})})};
        const std::vector<Row> single_r{
            Row({Value(int64_t{3}), Value(int64_t{30})})};
        auto bj = std::make_shared<OocBandJoinSource>(
            OocSetOpInputStream{
                .source = std::make_shared<RowVectorSource>(single_l),
                .operators = {},
                .schema = side},
            OocSetOpInputStream{
                .source = std::make_shared<RowVectorSource>(single_r),
                .operators = {},
                .schema = side},
            slot_t{0}, slot_t{0}, op, Expression(), combined, JoinKind::kSingle,
            2, 2, combined);
        PipelineGraph g;
        g.output_schema = combined;
        g.stages.push_back(PipelineStage{.id = 0,
                                         .name = "BJ",
                                         .source = bj,
                                         .operators = {},
                                         .sink = nullptr,
                                         .output_binding = nullptr});
        PipelineExecutor exec(nullptr, std::move(g));
        const std::vector<Row> actual = DrainExecutor(&exec);
        ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
        ASSERT_EQ(actual.size(), 2U);
      }
      {
        const std::vector<Row> dup_l{
            Row({Value(int64_t{5}), Value(int64_t{1})})};
        const std::vector<Row> dup_r =
            (op == BinaryOperation::kLessThan ||
             op == BinaryOperation::kLessThanEquals)
                ? std::vector<Row>{Row({Value(int64_t{6}), Value(int64_t{1})}),
                                   Row({Value(int64_t{7}), Value(int64_t{2})})}
                : std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{1})}),
                                   Row({Value(int64_t{2}), Value(int64_t{2})})};
        auto bj = std::make_shared<OocBandJoinSource>(
            OocSetOpInputStream{
                .source = std::make_shared<RowVectorSource>(dup_l),
                .operators = {},
                .schema = side},
            OocSetOpInputStream{
                .source = std::make_shared<RowVectorSource>(dup_r),
                .operators = {},
                .schema = side},
            slot_t{0}, slot_t{0}, op, Expression(), combined, JoinKind::kSingle,
            2, 2, combined);
        PipelineGraph g;
        g.output_schema = combined;
        g.stages.push_back(PipelineStage{.id = 0,
                                         .name = "BJ",
                                         .source = bj,
                                         .operators = {},
                                         .sink = nullptr,
                                         .output_binding = nullptr});
        PipelineExecutor exec(nullptr, std::move(g));
        (void)DrainExecutor(&exec);
        EXPECT_EQ(exec.GetStatus().GetCode(), StatusCode::kInvalidArgument);
      }
    }
  }
}

TEST(PipelineP3bTest, OocBandJoinMonotonicLazyRightDoesNotDrainPastMaxLeft) {
  const Schema side("s", {Column("k", ValueType::kInt64)});
  const Schema out_schema(
      "o", {Column("lk", ValueType::kInt64), Column("rk", ValueType::kInt64)});
  std::vector<Row> right_rows;
  right_rows.reserve(100);
  for (int64_t i = 0; i < 100; ++i) {
    right_rows.push_back(Row({Value(i)}));
  }

  for (const bool always_spill : {false, true}) {
    const TestKnobsGuard knobs(32ULL << 10, always_spill);
    for (const BinaryOperation op :
         {BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals}) {
      auto counting_right = std::make_shared<CountingRowSource>(right_rows, 2);
      const std::vector<Row> left_rows{Row({Value(int64_t{2})}),
                                       Row({Value(int64_t{5})})};
      auto bj = std::make_shared<OocBandJoinSource>(
          OocSetOpInputStream{
              .source = std::make_shared<RowVectorSource>(left_rows),
              .operators = {},
              .schema = side},
          OocSetOpInputStream{
              .source = counting_right, .operators = {}, .schema = side},
          slot_t{0}, slot_t{0}, op, Expression(), out_schema, JoinKind::kInner,
          1, 1, out_schema);
      PipelineGraph g;
      g.output_schema = out_schema;
      g.stages.push_back(PipelineStage{.id = 0,
                                       .name = "BJ",
                                       .source = bj,
                                       .operators = {},
                                       .sink = nullptr,
                                       .output_binding = nullptr});
      PipelineExecutor exec(nullptr, std::move(g));
      const std::vector<Row> actual = DrainExecutor(&exec);

      ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
      const size_t expected_count =
          (op == BinaryOperation::kGreaterThan) ? (2U + 5U) : (3U + 6U);
      EXPECT_EQ(actual.size(), expected_count);
      // Right has 100 rows in 2-row chunks; max(left_key) is 5, so we must stop
      // well before draining the remaining 90+ right rows.
      EXPECT_LE(counting_right->PulledRows(), 10U);
    }

    // Empty left must not touch right at all.
    auto empty_left_right = std::make_shared<CountingRowSource>(right_rows, 2);
    auto bj = std::make_shared<OocBandJoinSource>(
        OocSetOpInputStream{
            .source = std::make_shared<RowVectorSource>(std::vector<Row>{}),
            .operators = {},
            .schema = side},
        OocSetOpInputStream{
            .source = empty_left_right, .operators = {}, .schema = side},
        slot_t{0}, slot_t{0}, BinaryOperation::kGreaterThan, Expression(),
        out_schema, JoinKind::kInner, 1, 1, out_schema);
    PipelineGraph g;
    g.output_schema = out_schema;
    g.stages.push_back(PipelineStage{.id = 0,
                                     .name = "BJ",
                                     .source = bj,
                                     .operators = {},
                                     .sink = nullptr,
                                     .output_binding = nullptr});
    PipelineExecutor exec(nullptr, std::move(g));
    const std::vector<Row> actual = DrainExecutor(&exec);

    ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
    EXPECT_TRUE(actual.empty());
    EXPECT_EQ(empty_left_right->OpenCount(), 0U);
    EXPECT_EQ(empty_left_right->PulledRows(), 0U);
  }
}

TEST(PipelineP3bTest,
     OocLazyCrossJoinStreamsOnDemandAndHandlesEmptyLeftAndLimit) {
  const Schema side("s", {Column("k", ValueType::kInt64)});
  const Schema out_schema(
      "o", {Column("lk", ValueType::kInt64), Column("rk", ValueType::kInt64)});
  std::vector<Row> right_rows;
  right_rows.reserve(100);
  for (int64_t i = 0; i < 100; ++i) {
    right_rows.push_back(Row({Value(i)}));
  }

  auto make_ctx = [&](JoinKind kind, Expression residual = nullptr) {
    auto ctx = std::make_shared<OocCrossJoinContext>();
    ctx->kind = kind;
    ctx->left_width = 1;
    ctx->right_width = 1;
    ctx->left_schema = side;
    ctx->right_schema = side;
    ctx->combined_schema = out_schema;
    ctx->output_schema = (kind == JoinKind::kSemi || kind == JoinKind::kAnti)
                             ? side
                             : out_schema;
    ctx->BindResidual(std::move(residual));
    return ctx;
  };

  for (const bool always_spill : {false, true}) {
    const TestKnobsGuard knobs(32ULL << 10, always_spill);

    for (JoinKind kind :
         {JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kSemi}) {
      const std::vector<Row> left{Row({Value(1)}), Row({Value(93)}),
                                  Row({Value(0)})};
      auto context = make_ctx(
          kind,
          BinaryExpressionExp(
              ColumnValueExp("lk"), BinaryOperation::kEquals,
              BinaryExpressionExp(ColumnValueExp("rk"), BinaryOperation::kAdd,
                                  ConstantValueExp(Value(1)))));
      if (StageEvalEnabled()) ASSERT_TRUE(context->pair_predicate);
      OocLazyCrossJoinSource join(
          context,
          {.source = std::make_shared<RowVectorSource>(left),
           .operators = {},
           .schema = side},
          {.source = std::make_shared<CountingRowSource>(right_rows, 11),
           .operators = {},
           .schema = side});
      PipelineContext pctx(nullptr, QueryMemoryGrant{});
      ASSERT_SUCCESS(join.Open(&pctx));

      DataChunk batch;
      std::vector<Row> expected_rows{Row({Value(1), Value(0)}),
                                     Row({Value(93), Value(92)})};
      if (kind == JoinKind::kLeftOuter)
        expected_rows.emplace_back(Row({Value(0), Value()}));
      if (kind == JoinKind::kSemi) expected_rows = {left[0], left[1]};
      for (const auto& expected : expected_rows) {
        ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(join, &pctx, &batch, 1));
        ASSERT_TRUE(got);
        ASSERT_EQ(batch.Size(), 1U);
        EXPECT_EQ(batch.RowAt(0), expected);
      }
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(join, &pctx, &batch, 1));
      EXPECT_FALSE(more);
    }

    // A complete spilled right frame is decoded once while scanning many
    // nonmatching left rows in one request. Still emit the last match.
    {
      std::vector<Row> left(64, Row({Value(-1)}));
      left.emplace_back(Row({Value(2)}));
      const std::vector<Row> right{Row({Value(1)}), Row({Value(2)})};
      OocLazyCrossJoinSource join(
          make_ctx(JoinKind::kInner,
                   BinaryExpressionExp(ColumnValueExp("lk"),
                                       BinaryOperation::kEquals,
                                       ColumnValueExp("rk"))),
          {.source = std::make_shared<RowVectorSource>(left),
           .operators = {},
           .schema = side},
          {.source = std::make_shared<RowVectorSource>(right),
           .operators = {},
           .schema = side});
      PipelineContext pctx(nullptr, QueryMemoryGrant{});
      ASSERT_SUCCESS(join.Open(&pctx));
      DataChunk batch;

      ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(join, &pctx, &batch, 4));

      ASSERT_TRUE(got);
      ASSERT_EQ(batch.Size(), 1U);
      EXPECT_EQ(batch.RowAt(0), left.back() + right.back());
      EXPECT_EQ(pctx.spill_store.PhysicalReadOps(), always_spill ? 1U : 0U);
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(join, &pctx, &batch, 4));
      EXPECT_FALSE(more);
    }

    // Cross a resident chunk boundary with a partially filled output, then
    // resume in the middle of that chunk on the next request.
    {
      const std::vector<Row> left{Row({Value(1)}), Row({Value(2)}),
                                  Row({Value(3)})};
      auto right = std::make_shared<CountingRowSource>(right_rows, 11);
      OocLazyCrossJoinSource join(
          make_ctx(JoinKind::kInner),
          {.source = std::make_shared<RowVectorSource>(left),
           .operators = {},
           .schema = side},
          {.source = right, .operators = {}, .schema = side});
      PipelineContext pctx(nullptr, QueryMemoryGrant{});
      ASSERT_SUCCESS(join.Open(&pctx));
      size_t ordinal = 0;
      DataChunk batch;
      while (true) {
        auto got = TestNextChunk(join, &pctx, &batch, 7);
        ASSERT_TRUE(got.HasValue());
        if (!got.Value()) break;
        ASSERT_FALSE(batch.Empty());
        ASSERT_LE(batch.Size(), 7U);
        for (size_t i = 0; i < batch.Size(); ++i, ++ordinal) {
          ASSERT_LT(ordinal, left.size() * right_rows.size());
          EXPECT_EQ(batch.RowAt(i),
                    left[ordinal / right_rows.size()] +
                        right_rows[ordinal % right_rows.size()]);
        }
      }
      EXPECT_EQ(ordinal, left.size() * right_rows.size());
      EXPECT_EQ(right->PulledRows(), right_rows.size());
    }

    // 1. Empty left pulls 0 right rows.
    {
      auto counting_right = std::make_shared<CountingRowSource>(right_rows, 2);
      auto join = std::make_shared<OocLazyCrossJoinSource>(
          make_ctx(JoinKind::kInner),
          OocSetOpInputStream{
              .source = std::make_shared<RowVectorSource>(std::vector<Row>{}),
              .operators = {},
              .schema = side},
          OocSetOpInputStream{
              .source = counting_right, .operators = {}, .schema = side});
      PipelineContext pctx(nullptr, QueryMemoryGrant{});
      ASSERT_EQ(join->Open(&pctx), Status::kSuccess);
      DataChunk batch;
      ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*join, &pctx, &batch, 16));
      EXPECT_FALSE(got);
      EXPECT_EQ(counting_right->OpenCount(), 0U);
      EXPECT_EQ(counting_right->PulledRows(), 0U);
    }

    // 2. Early stop (LIMIT 5) pulls only the needed right prefix.
    {
      auto counting_right = std::make_shared<CountingRowSource>(right_rows, 2);
      auto join = std::make_shared<OocLazyCrossJoinSource>(
          make_ctx(JoinKind::kInner),
          OocSetOpInputStream{
              .source = std::make_shared<RowVectorSource>(std::vector<Row>{
                  Row({Value(int64_t{10})}), Row({Value(int64_t{20})})}),
              .operators = {},
              .schema = side},
          OocSetOpInputStream{
              .source = counting_right, .operators = {}, .schema = side});
      PipelineContext pctx(nullptr, QueryMemoryGrant{});
      ASSERT_EQ(join->Open(&pctx), Status::kSuccess);
      std::vector<Row> got_rows;
      while (got_rows.size() < 5) {
        DataChunk batch;
        ASSIGN_OR_ASSERT_FAIL(
            bool, got,
            TestNextChunk(*join, &pctx, &batch, 5 - got_rows.size()));
        ASSERT_TRUE(got);
        for (size_t i = 0; i < batch.Size(); ++i) {
          got_rows.push_back(batch.RowAt(i));
        }
      }
      ASSERT_EQ(got_rows.size(), 5U);
      for (int64_t i = 0; i < 5; ++i) {
        EXPECT_EQ(got_rows[static_cast<size_t>(i)],
                  Row({Value(int64_t{10}), Value(i)}));
      }
      EXPECT_LE(counting_right->PulledRows(), 6U);
    }

    // 3. Semi/Anti short-circuit on row 0, then replay cache + stream more for
    //    row 1.
    {
      const Expression eq = BinaryExpressionExp(
          ColumnValueExp("lk"), BinaryOperation::kEquals, ColumnValueExp("rk"));
      const std::vector<Row> lrows{Row({Value(int64_t{1})}),
                                   Row({Value(int64_t{7})}),
                                   Row({Value(int64_t{999})})};
      auto semi_right = std::make_shared<CountingRowSource>(right_rows, 2);
      auto semi_join = std::make_shared<OocLazyCrossJoinSource>(
          make_ctx(JoinKind::kSemi, eq),
          OocSetOpInputStream{
              .source = std::make_shared<RowVectorSource>(lrows),
              .operators = {},
              .schema = side},
          OocSetOpInputStream{
              .source = semi_right, .operators = {}, .schema = side});
      PipelineGraph g;
      g.output_schema = side;
      g.stages.push_back(PipelineStage{.id = 0,
                                       .name = "Semi",
                                       .source = semi_join,
                                       .operators = {},
                                       .sink = nullptr,
                                       .output_binding = nullptr});
      PipelineExecutor exec(nullptr, std::move(g));
      const std::vector<Row> out = DrainExecutor(&exec);
      ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
      EXPECT_EQ(out, (std::vector<Row>{Row({Value(int64_t{1})}),
                                       Row({Value(int64_t{7})})}));

      auto anti_right = std::make_shared<CountingRowSource>(right_rows, 2);
      auto anti_join = std::make_shared<OocLazyCrossJoinSource>(
          make_ctx(JoinKind::kAnti, eq),
          OocSetOpInputStream{
              .source = std::make_shared<RowVectorSource>(lrows),
              .operators = {},
              .schema = side},
          OocSetOpInputStream{
              .source = anti_right, .operators = {}, .schema = side});
      PipelineGraph ag;
      ag.output_schema = side;
      ag.stages.push_back(PipelineStage{.id = 0,
                                        .name = "Anti",
                                        .source = anti_join,
                                        .operators = {},
                                        .sink = nullptr,
                                        .output_binding = nullptr});
      PipelineExecutor aexec(nullptr, std::move(ag));
      const std::vector<Row> aout = DrainExecutor(&aexec);
      ASSERT_EQ(aexec.GetStatus(), Status::kSuccess);
      EXPECT_EQ(aout, (std::vector<Row>{Row({Value(int64_t{999})})}));
    }

    // 4. Full CrossJoin without LIMIT matches exact Cartesian product in
    //    left-major order.
    {
      const std::vector<Row> small_l{Row({Value(int64_t{1})}),
                                     Row({Value(int64_t{2})}),
                                     Row({Value(int64_t{3})})};
      const std::vector<Row> small_r{
          Row({Value(int64_t{10})}), Row({Value(int64_t{20})}),
          Row({Value(int64_t{30})}), Row({Value(int64_t{40})})};
      auto join = std::make_shared<OocLazyCrossJoinSource>(
          make_ctx(JoinKind::kInner),
          OocSetOpInputStream{
              .source = std::make_shared<RowVectorSource>(small_l),
              .operators = {},
              .schema = side},
          OocSetOpInputStream{
              .source = std::make_shared<CountingRowSource>(small_r, 2),
              .operators = {},
              .schema = side});
      PipelineGraph g;
      g.output_schema = out_schema;
      g.stages.push_back(PipelineStage{.id = 0,
                                       .name = "Cross",
                                       .source = join,
                                       .operators = {},
                                       .sink = nullptr,
                                       .output_binding = nullptr});
      PipelineExecutor exec(nullptr, std::move(g));
      const std::vector<Row> out = DrainExecutor(&exec);
      ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
      std::vector<Row> expected;
      for (const Row& l : small_l) {
        for (const Row& r : small_r) {
          expected.push_back(l + r);
        }
      }
      EXPECT_EQ(out, expected);
    }
  }

  // 5. SQL end-to-end CROSS JOIN with LIMIT 5 and without LIMIT.
  const std::string db_name = "p3b_lazy_cross_sql_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  SqlEngine eng(*db);
  {
    auto ctx = db->BeginContext();
    for (const char* stmt : {
             "CREATE TABLE lc_a (id INT64);",
             "CREATE TABLE lc_b (id INT64);",
             "INSERT INTO lc_a VALUES (1), (2), (3);",
             "INSERT INTO lc_b VALUES (10), (20), (30), (40);",
         }) {
      auto res_or = eng.Execute(ctx, stmt);
      ASSERT_TRUE(res_or.HasValue()) << stmt << ": " << eng.LastError();
      (void)res_or.Value().Collect();
      ASSERT_EQ(res_or.Value().GetStatus(), Status::kSuccess) << stmt;
    }
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  for (const bool always_spill : {false, true}) {
    const TestKnobsGuard knobs(32ULL << 10, always_spill);
    auto ctx = db->BeginReadOnlyContext();
    auto lim_or = eng.Execute(
        ctx, "SELECT a.id, b.id FROM lc_a a CROSS JOIN lc_b b LIMIT 5;");
    ASSERT_TRUE(lim_or.HasValue()) << eng.LastError();
    const auto lim_rows = lim_or.Value().Collect();
    ASSERT_EQ(lim_or.Value().GetStatus(), Status::kSuccess);
    EXPECT_EQ(lim_rows.size(), 5U);

    auto full_or = eng.Execute(
        ctx,
        "SELECT a.id, b.id FROM lc_a a CROSS JOIN lc_b b ORDER BY a.id, b.id;");
    ASSERT_TRUE(full_or.HasValue()) << eng.LastError();
    const auto full_rows = full_or.Value().Collect();
    ASSERT_EQ(full_or.Value().GetStatus(), Status::kSuccess);
    ASSERT_EQ(full_rows.size(), 12U);
    EXPECT_EQ(full_rows.front(), Row({Value(int64_t{1}), Value(int64_t{10})}));
    EXPECT_EQ(full_rows.back(), Row({Value(int64_t{3}), Value(int64_t{40})}));
    EXPECT_EQ(ctx.Abort(), Status::kSuccess);
  }
  db->DeleteAll();
}

TEST(PipelineP3bTest, FilterProjectEndToEndAndErrorSemantics) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(RandomString()));
  SqlEngine eng(*db);

  {
    auto ctx = db->BeginContext();
    for (const char* stmt : {
             "CREATE TABLE sfp_t (a INT64, b INT64);",
             "INSERT INTO sfp_t VALUES "
             "(0, 10), (5, 20), (11, 0), (12, 30), (15, NULL), "
             "(NULL, 7), (20, -4), (25, 50);",
         }) {
      auto res = eng.Execute(ctx, stmt);
      ASSERT_TRUE(res.HasValue()) << stmt << ": " << eng.LastError();
      (void)res.Value().Collect();
      ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess);
    }
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  auto run_query = [&](const char* sql,
                       bool disable_stage) -> std::vector<Row> {
    const ScopedEnvVar no_jit("TINYLAMB_DISABLE_STAGE_JIT",
                              disable_stage ? "1" : nullptr);
    std::optional<ScopedEnvVar> no_stage;
    if (disable_stage) no_stage.emplace("TINYLAMB_JIT_TIER", "ast");
    auto ctx = db->BeginReadOnlyContext();
    auto res = eng.Execute(ctx, sql);
    EXPECT_TRUE(res.HasValue()) << sql << ": " << eng.LastError();
    if (!res.HasValue()) {
      EXPECT_EQ(ctx.Abort(), Status::kSuccess);
      return {};
    }
    auto rows = res.Value().Collect();
    EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    EXPECT_EQ(ctx.Abort(), Status::kSuccess);
    return rows;
  };

  const char* kMainSql =
      "SELECT a * 2 + 1, b - a FROM sfp_t WHERE a > 10 AND b != 0 "
      "ORDER BY 1, 2;";
  const std::vector<Row> pipe_rows = run_query(kMainSql, /*legacy=*/false);
  const std::vector<Row> legacy_rows = run_query(kMainSql, /*legacy=*/true);

  ASSERT_EQ(pipe_rows.size(), 3U);
  EXPECT_EQ(pipe_rows, legacy_rows);

  const char* kSafeDivSql =
      "SELECT 10 / a, a + 1 FROM sfp_t WHERE a != 0 ORDER BY 2;";
  const std::vector<Row> pipe_div = run_query(kSafeDivSql, /*legacy=*/false);
  const std::vector<Row> legacy_div = run_query(kSafeDivSql, /*legacy=*/true);
  EXPECT_EQ(pipe_div, legacy_div);

  const char* kSafeModSql =
      "SELECT MOD(10, a), a * 3 FROM sfp_t WHERE a != 0 ORDER BY 2;";
  const std::vector<Row> pipe_mod = run_query(kSafeModSql, /*legacy=*/false);
  const std::vector<Row> legacy_mod = run_query(kSafeModSql, /*legacy=*/true);
  EXPECT_EQ(pipe_mod, legacy_mod);

  db->DeleteAll();
}

TEST(PipelineP3bTest, FilterAggregateSharesStatelessWorkerFallbacks) {
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  OocGroupAggSink sink(schema, {},
                       std::vector<Expression>{AggregateExpressionExp(
                           AggregationType::kCount, nullptr)},
                       schema);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});

  const auto status = sink.Init(&ctx, 2);

  EXPECT_EQ(status, Status::kSuccess);
  EXPECT_EQ(sink.WorkerCount(), 2U);
}

TEST(PipelineP3bTest, FilterScalarAggEndToEndEmptyOverflowAndParallel) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(RandomString()));
  SqlEngine eng(*db);

  {
    auto ctx = db->BeginContext();
    for (const char* stmt : {
             "CREATE TABLE sfa_t (x INT64, y INT64);",
             "CREATE TABLE sfa_ovf (x INT64);",
         }) {
      auto res = eng.Execute(ctx, stmt);
      ASSERT_TRUE(res.HasValue()) << stmt << ": " << eng.LastError();
      (void)res.Value().Collect();
      ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess);
    }
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "sfa_t"));
    for (int64_t i = 0; i < 300; ++i) {
      Value xv = (i % 13 == 0) ? Value() : Value(i - 20);
      Value yv = (i % 11 == 0) ? Value() : Value((i % 17) - 5);
      ASSERT_EQ(tbl.Insert(ctx.txn_, Row({xv, yv})).GetStatus(),
                Status::kSuccess);
    }
    ASSIGN_OR_ASSERT_FAIL(Table, ovf_tbl, db->GetTable(ctx, "sfa_ovf"));
    ASSERT_EQ(
        ovf_tbl
            .Insert(ctx.txn_,
                    Row({Value(std::numeric_limits<int64_t>::max() - 10)}))
            .GetStatus(),
        Status::kSuccess);
    ASSERT_EQ(ovf_tbl.Insert(ctx.txn_, Row({Value(int64_t{50})})).GetStatus(),
              Status::kSuccess);
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  auto run_query = [&](const char* sql,
                       bool disable_stage) -> std::vector<Row> {
    const ScopedEnvVar no_jit("TINYLAMB_DISABLE_STAGE_JIT",
                              disable_stage ? "1" : nullptr);
    std::optional<ScopedEnvVar> no_stage;
    if (disable_stage) no_stage.emplace("TINYLAMB_JIT_TIER", "ast");
    auto ctx = db->BeginReadOnlyContext();
    auto res = eng.Execute(ctx, sql);
    EXPECT_TRUE(res.HasValue()) << sql << ": " << eng.LastError();
    if (!res.HasValue()) {
      EXPECT_EQ(ctx.Abort(), Status::kSuccess);
      return {};
    }
    auto rows = res.Value().Collect();
    EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    EXPECT_EQ(ctx.Abort(), Status::kSuccess);
    return rows;
  };

  const char* kAggSql =
      "SELECT COUNT(*), COUNT(x), SUM(x * 3 + y), MIN(x - y), MAX(x + y) "
      "FROM sfa_t WHERE x > 5;";
  const std::vector<Row> pipe_rows = run_query(kAggSql, /*legacy=*/false);
  const std::vector<Row> legacy_rows = run_query(kAggSql, /*legacy=*/true);

  ASSERT_EQ(pipe_rows.size(), 1U);
  EXPECT_EQ(pipe_rows, legacy_rows);

  const char* kEmptySql =
      "SELECT COUNT(*), COUNT(x), SUM(x * 3 + y), MIN(x - y), MAX(x + y) "
      "FROM sfa_t WHERE x > 999999;";
  const std::vector<Row> empty_rows = run_query(kEmptySql, /*legacy=*/false);
  ASSERT_EQ(empty_rows.size(), 1U);
  EXPECT_EQ(empty_rows[0][0], Value(int64_t{0}));
  EXPECT_EQ(empty_rows[0][1], Value(int64_t{0}));
  EXPECT_TRUE(empty_rows[0][2].IsNull());
  EXPECT_TRUE(empty_rows[0][3].IsNull());
  EXPECT_TRUE(empty_rows[0][4].IsNull());

  {
    auto ctx = db->BeginReadOnlyContext();
    auto ovf_res = eng.Execute(ctx, "SELECT SUM(x) FROM sfa_ovf WHERE x > 0;");
    if (ovf_res.HasValue()) {
      (void)ovf_res.Value().Collect();
      EXPECT_EQ(ovf_res.Value().GetStatus(), Status::kIsInfinity);
    } else {
      EXPECT_EQ(ovf_res.GetStatus(), Status::kIsInfinity);
    }
    EXPECT_EQ(ctx.Abort(), Status::kSuccess);
  }

  // Exercise filtering before parallel aggregation.
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
  auto pred_expr =
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{5})));
  auto sum_arg = BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kAdd,
                                     ColumnValueExp("y"));
  ASSERT_TRUE(LambProjectionStage::Match(std::nullopt, pred_expr, schema));
  ASSERT_TRUE(LambProjectionStage::Match(0, sum_arg, schema));
  {
    const Schema out_schema(
        "out",
        {Column("c", ValueType::kInt64), Column("s", ValueType::kInt64),
         Column("mn", ValueType::kInt64), Column("mx", ValueType::kInt64)});
    std::vector<Expression> agg_owners{
        AggregateExpressionExp(AggregationType::kCount, nullptr),
        AggregateExpressionExp(AggregationType::kSum, sum_arg),
        AggregateExpressionExp(AggregationType::kMin, sum_arg),
        AggregateExpressionExp(AggregationType::kMax, sum_arg),
    };
    OocGroupAggSink sink(schema, {}, std::move(agg_owners), out_schema);
    EXPECT_TRUE(sink.SupportsParallelConsume());

    PipelineContext pctx(nullptr, QueryMemoryGrant{});
    ASSERT_EQ(sink.Init(&pctx, /*worker_count=*/4), Status::kSuccess);

    int64_t exp_cnt = 0;
    int64_t exp_sum = 0;
    int64_t exp_min = std::numeric_limits<int64_t>::max();
    int64_t exp_max = std::numeric_limits<int64_t>::min();
    for (size_t w = 0; w < 4; ++w) {
      DataChunk chunk(schema, 32);
      for (int64_t i = 0; i < 32; ++i) {
        const int64_t x = static_cast<int64_t>(w * 10) + i;
        const int64_t y = (i * 2) - 5;
        chunk.Append(Row({Value(x), Value(y)}));
        if (x > 5) {
          ++exp_cnt;
          const int64_t v = x + y;
          exp_sum += v;
          exp_min = std::min(exp_min, v);
          exp_max = std::max(exp_max, v);
        }
      }
      DataChunk scratch;
      bool exhausted = false;
      std::array<std::shared_ptr<PipelineOperator>, 1> ops{
          std::make_shared<FilterOp>(pred_expr, schema)};
      ASSERT_SUCCESS(TestApplyOperatorChain(&pctx, ops, &chunk, &scratch,
                                            &exhausted, false));
      ASSERT_EQ(TestConsumeChunk(sink, &pctx, w, chunk), Status::kSuccess);
    }

    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&pctx));
    ASSERT_EQ(src->Open(&pctx), Status::kSuccess);
    DataChunk out_chunk;
    ASSIGN_OR_ASSERT_FAIL(bool, got,
                          TestNextChunk(*src, &pctx, &out_chunk, 16));
    ASSERT_TRUE(got);
    ASSERT_EQ(out_chunk.Size(), 1U);
    EXPECT_EQ(out_chunk.RowAt(0), Row({Value(exp_cnt), Value(exp_sum),
                                       Value(exp_min), Value(exp_max)}));
    EXPECT_EQ(sink.WorkerCount(), 4U);
  }

  db->DeleteAll();
}

TEST(PipelineP3bTest, AdaptiveHashProbeOpenRetryResetsProbeSource) {
  auto db_or = Database::Create("p3b_probe_retry_" + RandomString());
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();

  const Schema s("s", {Column("k", ValueType::kInt64),
                       Column("pad", ValueType::kVarChar)});
  const std::string pad(256, 'p');
  std::vector<Row> build_rows;
  std::vector<Row> probe_rows;
  for (int64_t i = 0; i < 40; ++i) {
    build_rows.push_back(Row({Value(i), Value(std::string(pad))}));
    probe_rows.push_back(Row({Value(i), Value(std::string(pad))}));
  }

  class FailOnceResettableSource final : public PipelineSource {
   public:
    explicit FailOnceResettableSource(std::vector<Row> rows, Schema schema)
        : rows_(std::move(rows)), schema_(std::move(schema)) {}

    Status Open(PipelineContext* /*ctx*/) override { return Status::kSuccess; }
    [[nodiscard]] bool CanReset() const noexcept override { return true; }
    Status Reset(PipelineContext* /*ctx*/) override {
      pos_ = 0;
      return Status::kSuccess;
    }
    StatusOr<bool> NextTile(PipelineContext* /*ctx*/, TileArena& arena,
                            TileView* out, size_t max_rows) override {
      out->Reset();
      if (pos_ >= rows_.size()) {
        return false;
      }
      if (!failed_once_ && pos_ >= 10) {
        failed_once_ = true;
        return StatusError(StatusCode::kIOError, "injected probe failure");
      }
      const auto n =
          std::min<size_t>({max_rows, size_t{10}, rows_.size() - pos_});
      DataChunk tmp;
      tmp.Reset(schema_);
      for (size_t i = 0; i < n; ++i) {
        tmp.Append(rows_[pos_++]);
      }
      RETURN_IF_FAIL(TileViewFromDataChunk(tmp, arena, out));
      return true;
    }
    [[nodiscard]] std::string Describe() const override { return "FailOnce"; }
    void Explain(std::ostream& o, int /*indent*/) const override {
      o << "FailOnce";
    }

   private:
    std::vector<Row> rows_;
    Schema schema_;
    size_t pos_{0};
    bool failed_once_{false};
  };

  const TestKnobsGuard budget(8192, /*always_spill=*/true);
  OocHashJoinSpec spec;
  spec.left_cols = {0};
  spec.right_cols = {0};
  spec.left_schema = s;
  spec.right_schema = s;
  spec.kind = JoinKind::kInner;
  spec.key_null_safe = {false};
  spec.build_left = false;
  auto jctx = std::make_shared<OocHashJoinContext>(spec);

  TransactionContext txn = db->BeginContext();
  PipelineContext pctx(&txn, QueryMemoryGrant{}, 8192, {});
  OocHashBuildSink build_sink(jctx, "RetryBuild");
  ASSERT_EQ(build_sink.Init(&pctx, 1), Status::kSuccess);
  DataChunk bchunk(s, build_rows.size());
  for (const Row& r : build_rows) {
    bchunk.Append(r);
  }
  ASSERT_EQ(TestConsumeChunk(build_sink, &pctx, 0, bchunk), Status::kSuccess);
  ASSERT_EQ(build_sink.Finalize(&pctx).GetStatus(), Status::kSuccess);
  ASSERT_TRUE(jctx->spilled);

  auto probe_src = std::make_shared<FailOnceResettableSource>(probe_rows, s);
  OocAdaptiveHashProbeSource join_src(jctx, probe_src, {}, "RetryProbe");

  // First Open fails mid-way through PrepareGracePartitions after pulling the
  // first 10 probe rows.
  EXPECT_EQ(join_src.Open(&pctx), Status::kIOError);

  // Retry Open must reset probe_src so the prefix 0..9 is not lost.
  ASSERT_EQ(join_src.Open(&pctx), Status::kSuccess);
  DataChunk out;
  size_t total = 0;
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(join_src, &pctx, &out, 32));
    if (!got) {
      break;
    }
    total += out.Size();
  }

  EXPECT_EQ(total, 40U);
  EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(PipelineP3bTest, OocApplyDoesNotCacheVolatileInnerSubquery) {
  auto db_or = Database::Create("p3b_volatile_apply_" + RandomString());
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();

  SqlEngine eng(*db);
  {
    TransactionContext setup = db->BeginContext();
    auto ct = eng.Execute(setup, "CREATE TABLE tv (a INT64)");
    ASSERT_TRUE(ct.HasValue()) << eng.LastError();
    ct.Value().Drain();
    auto ins = eng.Execute(
        setup, "INSERT INTO tv VALUES (1),(1),(1),(1),(1),(1),(1),(1)");
    ASSERT_TRUE(ins.HasValue()) << eng.LastError();
    EXPECT_EQ(ins.Value().AffectedRows(), 8);
    ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  auto res = eng.Execute(
      ro,
      "SELECT a, s.r FROM tv, "
      "LATERAL (SELECT CAST(RAND() * 1000000000 AS INT64) AS r) AS s");
  ASSERT_TRUE(res.HasValue()) << eng.LastError();
  const auto rows = res.Value().Collect();
  ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess);
  ASSERT_EQ(rows.size(), 8U);

  std::unordered_set<int64_t> distinct_r;
  for (const Row& r : rows) {
    distinct_r.insert(r[1].value.int_value);
  }
  EXPECT_GT(distinct_r.size(), 1U);
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(PipelineP3bTest, OocWindowRangeRespectsNullsFirstAndPrecision) {
  auto db_or = Database::Create("p3b_win_range_" + RandomString());
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();

  SqlEngine eng(*db);
  {
    TransactionContext setup = db->BeginContext();
    auto ct1 = eng.Execute(
        setup, "CREATE TABLE wr (g INT64, o INT64, uf DOUBLE, x INT64)");
    ASSERT_TRUE(ct1.HasValue()) << eng.LastError();
    ct1.Value().Drain();
    std::string sql = "INSERT INTO wr VALUES ";
    for (int i = 0; i < 30; ++i) {
      if (i > 0) {
        sql += ",";
      }
      const std::string o_str = (i % 10 == 0) ? "NULL" : std::to_string(i % 5);
      const std::string uf_str =
          (i % 10 == 0) ? "CAST('NaN' AS DOUBLE)" : std::to_string(i % 5);
      sql.append("(1,").append(o_str).append(",").append(uf_str).append(",10)");
    }
    auto ins1 = eng.Execute(setup, sql);
    ASSERT_TRUE(ins1.HasValue()) << eng.LastError();
    EXPECT_EQ(ins1.Value().AffectedRows(), 30);

    auto ct2 =
        eng.Execute(setup, "CREATE TABLE wp (g INT64, k INT64, x INT64)");
    ASSERT_TRUE(ct2.HasValue()) << eng.LastError();
    ct2.Value().Drain();
    auto ins2 = eng.Execute(setup,
                            "INSERT INTO wp VALUES "
                            "(1, 0, 1), (1, 1, 1), (1, 9007199254740993, 1)");
    ASSERT_TRUE(ins2.HasValue()) << eng.LastError();
    EXPECT_EQ(ins2.Value().AffectedRows(), 3);
    ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
  }

  const TestKnobsGuard budget(8192, /*always_spill=*/true);
  TransactionContext ro = db->BeginReadOnlyContext();

  // #39674: ASC NULLS LAST + FOLLOWING past all finite keys includes NULL run.
  {
    auto res = eng.Execute(
        ro,
        "SELECT o, s FROM ("
        "SELECT o, SUM(x) OVER (PARTITION BY g ORDER BY o ASC NULLS LAST "
        "RANGE BETWEEN 100 FOLLOWING AND UNBOUNDED FOLLOWING) AS s FROM wr"
        ") WHERE o IS NOT NULL");
    ASSERT_TRUE(res.HasValue()) << eng.LastError();
    const auto rows = res.Value().Collect();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess);
    ASSERT_EQ(rows.size(), 27U);
    for (const Row& r : rows) {
      EXPECT_EQ(r[1], Value(int64_t{30}));
    }
  }

  // #39674: DESC + FOLLOWING past all finite keys includes NaN run.
  {
    auto res = eng.Execute(
        ro,
        "SELECT uf, s FROM ("
        "SELECT uf, SUM(x) OVER (PARTITION BY g ORDER BY uf DESC "
        "RANGE BETWEEN 10000.0 FOLLOWING AND UNBOUNDED FOLLOWING) AS s FROM wr"
        ") WHERE NOT IS_NAN(uf)");
    ASSERT_TRUE(res.HasValue()) << eng.LastError();
    const auto rows = res.Value().Collect();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess);
    ASSERT_EQ(rows.size(), 27U);
    for (const Row& r : rows) {
      EXPECT_EQ(r[1], Value(int64_t{30}));
    }
  }

  // #39674: ASC NULLS FIRST + UNBOUNDED PRECEDING AND 10 PRECEDING -> NULL run.
  {
    auto res = eng.Execute(
        ro,
        "SELECT o, s FROM ("
        "SELECT o, SUM(x) OVER (PARTITION BY g ORDER BY o ASC NULLS FIRST "
        "RANGE BETWEEN UNBOUNDED PRECEDING AND 10 PRECEDING) AS s FROM wr"
        ") WHERE o IS NOT NULL");
    ASSERT_TRUE(res.HasValue()) << eng.LastError();
    const auto rows = res.Value().Collect();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess);
    ASSERT_EQ(rows.size(), 27U);
    for (const Row& r : rows) {
      EXPECT_EQ(r[1], Value(int64_t{30}));
    }
  }

  // #39675: RANGE offset 2^53+1 keeps full precision (includes k=0).
  {
    auto res = eng.Execute(
        ro,
        "SELECT k, COUNT(x) OVER (PARTITION BY g ORDER BY k "
        "RANGE BETWEEN 9007199254740993 PRECEDING AND CURRENT ROW) AS c "
        "FROM wp ORDER BY k");
    ASSERT_TRUE(res.HasValue()) << eng.LastError();
    const auto rows = res.Value().Collect();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess);
    ASSERT_EQ(rows.size(), 3U);
    EXPECT_EQ(rows[2][0], Value(int64_t{9007199254740993LL}));
    EXPECT_EQ(rows[2][1], Value(int64_t{3}));
  }

  EXPECT_EQ(ro.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(PipelineP3bTest, OocDistinctSpillDeduplicatesCiVarCharAndMixedCollation) {
  const TestKnobsGuard spill_guard(/*op_budget_bytes=*/16ULL << 10,
                                   /*always_spill=*/true);
  const Schema full_schema("t", {Column("s", ValueType::kVarChar)});
  const Schema pair_schema(
      "p", {Column("s", ValueType::kVarChar), Column("v", ValueType::kInt64)});

  // Populate enough distinct CI uppercase keys ('B'..'Z', 'B0'..'Z9') alongside
  // 'a'/'A' so intermediate uppercase bytes ('B'..'Z', strictly between 'A' and
  // 'a' in raw ASCII) deterministically share radix leaves with 'a'/'A'.
  std::vector<Row> ci_rows;
  ci_rows.push_back(Row({Value("a").WithCollation(2)}));
  ci_rows.push_back(Row({Value("B").WithCollation(2)}));
  ci_rows.push_back(Row({Value("A").WithCollation(2)}));
  ci_rows.push_back(Row({Value("b").WithCollation(2)}));
  for (char ch = 'C'; ch <= 'Z'; ++ch) {
    for (int d = 0; d < 10; ++d) {
      std::string upper(1, ch);
      upper.push_back(static_cast<char>('0' + d));
      std::string lower(1, static_cast<char>(ch - 'A' + 'a'));
      lower.push_back(static_cast<char>('0' + d));
      ci_rows.push_back(Row({Value(std::move(upper)).WithCollation(2)}));
      ci_rows.push_back(Row({Value(std::move(lower)).WithCollation(2)}));
    }
  }
  const size_t expected_unique = 2U + (24U * 10U);

  Status st_full = Status::kSuccess;
  auto sink_full = std::make_shared<OocDistinctSink>(
      full_schema, std::vector<slot_t>{}, "DistinctFull");
  const std::vector<Row> out_full =
      ExecuteSink(full_schema, ci_rows, sink_full, &st_full);

  std::vector<Row> pair_rows;
  pair_rows.reserve(ci_rows.size());
  for (size_t i = 0; i < ci_rows.size(); ++i) {
    pair_rows.push_back(Row({ci_rows[i][0], Value(static_cast<int64_t>(i))}));
  }
  Status st_key = Status::kSuccess;
  auto sink_key = std::make_shared<OocDistinctSink>(
      pair_schema, std::vector<slot_t>{slot_t{0}}, "DistinctKey");
  const std::vector<Row> out_key =
      ExecuteSink(pair_schema, pair_rows, sink_key, &st_key);

  // Mixed binary + CI values in the same spilled leaf must neither error with
  // incompatible collations nor emit duplicate peers ('a' bin == 'A' CI).
  std::vector<Row> mixed_rows;
  mixed_rows.push_back(Row({Value("a")}));
  mixed_rows.push_back(Row({Value("B").WithCollation(2)}));
  mixed_rows.push_back(Row({Value("A").WithCollation(2)}));
  for (char ch = 'C'; ch <= 'Z'; ++ch) {
    mixed_rows.push_back(Row({Value(std::string(1, ch)).WithCollation(2)}));
    mixed_rows.push_back(
        Row({Value(std::string(1, static_cast<char>(ch - 'A' + 'a')))}));
  }
  Status st_mixed = Status::kSuccess;
  auto sink_mixed = std::make_shared<OocDistinctSink>(
      full_schema, std::vector<slot_t>{}, "DistinctMixed");
  const std::vector<Row> out_mixed =
      ExecuteSink(full_schema, mixed_rows, sink_mixed, &st_mixed);

  ASSERT_EQ(st_full, Status::kSuccess);
  EXPECT_EQ(out_full.size(), expected_unique);
  ASSERT_EQ(st_key, Status::kSuccess);
  EXPECT_EQ(out_key.size(), expected_unique);
  ASSERT_EQ(st_mixed, Status::kSuccess);
  EXPECT_EQ(out_mixed.size(), 26U);
}

TEST(PipelineP3bTest,
     OocDistinctSpillKeyColsPreservesFirstSeenOrderTieBreaker) {
  const TestKnobsGuard spill_guard(/*op_budget_bytes=*/16ULL << 10,
                                   /*always_spill=*/true);
  const Schema schema("t", {Column("k", ValueType::kVarChar),
                            Column("payload", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.push_back(Row({Value("Alpha").WithCollation(2), Value(int64_t{100})}));
  rows.push_back(Row({Value("Beta").WithCollation(2), Value(int64_t{200})}));
  rows.push_back(Row({Value("ALPHA").WithCollation(2), Value(int64_t{1})}));
  rows.push_back(Row({Value("beta").WithCollation(2), Value(int64_t{2})}));
  rows.push_back(Row({Value("alpha").WithCollation(2), Value(int64_t{3})}));
  // Add enough extra keys to force multi-run / multi-leaf spilling while
  // ensuring later duplicates carry smaller payload integers.
  for (int64_t i = 0; i < 120; ++i) {
    std::string k = "K" + std::to_string(i);
    std::string kl = "k" + std::to_string(i);
    rows.push_back(
        Row({Value(std::move(k)).WithCollation(2), Value(int64_t{1000 + i})}));
    rows.push_back(Row({Value(std::move(kl)).WithCollation(2), Value(i)}));
  }

  Status st = Status::kSuccess;
  auto sink = std::make_shared<OocDistinctSink>(
      schema, std::vector<slot_t>{slot_t{0}}, "DistinctKeyOrder",
      std::vector<Expression>{}, /*preserve_input_order=*/true);
  const std::vector<Row> out = ExecuteSink(schema, rows, sink, &st);

  ASSERT_EQ(st, Status::kSuccess);
  ASSERT_EQ(out.size(), 122U);
  EXPECT_EQ(out[0][0].value.varchar_value, "Alpha");
  EXPECT_EQ(out[0][1].value.int_value, 100);
  EXPECT_EQ(out[1][0].value.varchar_value, "Beta");
  EXPECT_EQ(out[1][1].value.int_value, 200);
  for (int64_t i = 0; i < 120; ++i) {
    EXPECT_EQ(out[static_cast<size_t>(2 + i)][0].value.varchar_value,
              "K" + std::to_string(i));
    EXPECT_EQ(out[static_cast<size_t>(2 + i)][1].value.int_value, 1000 + i);
  }
}

TEST(PipelineP3bTest, LookupFallbackDoesNotDoubleLowerLeftOrLeaveOrphanStage) {
  const std::string db_name = "pipe10_lookup_orphan_" + RandomString();
  auto db = Database::Create(db_name).MoveValue();
  const Schema left_schema(
      "l", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Schema right_schema(
      "r", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  {
    auto ctx = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(ctx, left_schema).HasValue());
    ASSERT_TRUE(db->CreateTable(ctx, right_schema).HasValue());
    ASSERT_EQ(db->CreateIndex(ctx, "r", IndexSchema("idx_r_ab", {0, 1})),
              Status::kSuccess);
    Table ltbl = db->GetTable(ctx, "l").MoveValue();
    Table rtbl = db->GetTable(ctx, "r").MoveValue();
    ASSERT_TRUE(
        ltbl.Insert(ctx.txn_, Row({Value(int64_t{1}), Value(int64_t{5})}))
            .HasValue());
    ASSERT_TRUE(
        ltbl.Insert(ctx.txn_, Row({Value(int64_t{2}), Value(int64_t{8})}))
            .HasValue());
    ASSERT_TRUE(
        rtbl.Insert(ctx.txn_, Row({Value(int64_t{1}), Value(int64_t{3})}))
            .HasValue());
    ASSERT_TRUE(
        rtbl.Insert(ctx.txn_, Row({Value(int64_t{2}), Value(int64_t{4})}))
            .HasValue());
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  auto ro = db->BeginReadOnlyContext();
  Table ltbl = db->GetTable(ro, "l").MoveValue();
  Table rtbl = db->GetTable(ro, "r").MoveValue();
  const Index& ridx = rtbl.GetIndex(0);
  TableStatistics lts(left_schema);
  TableStatistics rts(right_schema);
  // Put a blocking SortPlan on the left side so any double LowerNode(Left)
  // immediately manifests as a duplicate orphaned OocSortSink stage.
  Plan left_scan = std::make_shared<FullScanPlan>(ltbl, lts);
  Plan left_sort = std::make_shared<SortPlan>(
      std::move(left_scan),
      std::vector<SortKey>{
          SortKey{.expression = ColumnValueExp(ColumnName("l", "a")),
                  .ascending = true,
                  .nulls_first = std::nullopt,
                  .collation = Collation::kNone}});
  auto prod = std::make_shared<ProductPlan>(
      std::move(left_sort), std::vector<ColumnName>{ColumnName("l", "a")}, rtbl,
      ridx, std::vector<ColumnName>{ColumnName("r", "a")}, rts);
  // SetLookupRange resolves unqualified "b" against left_schema, while storing
  // the mismatched qualifier "wrong_rel.b" so ResolveKeyOffsets fails during
  // PipelineLowering and triggers the hash-join fallback.
  ASSERT_TRUE(prod->SetLookupRange(
      /*range_key_offset=*/1, ColumnName("wrong_rel", "b"),
      ColumnName("r", "b"), BinaryOperation::kLessThan));

  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                        PipelineLowering::Lower(prod, ro));
  size_t sort_stages = 0;
  size_t hash_build_stages = 0;
  for (const PipelineStage& stage : graph.stages) {
    if (stage.sink != nullptr) {
      if (stage.name.find("Sort") != std::string::npos) {
        ++sort_stages;
      } else if (stage.name.find("HashBuild") != std::string::npos) {
        ++hash_build_stages;
      }
    }
  }
  PipelineExecutor exec(&ro, std::move(graph));
  const std::vector<Row> rows = DrainExecutor(&exec);

  EXPECT_EQ(sort_stages, 1U);
  EXPECT_EQ(hash_build_stages, 1U);
  EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
  EXPECT_EQ(rows.size(), 2U);

  EXPECT_EQ(ro.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(PipelineP3bTest, EstimatePlanMemoryReflectsDeepJoinUnderCountAndLimit) {
  const std::string db_name = "ooc01_grant_est_" + RandomString();
  auto db = Database::Create(db_name).MoveValue();
  const Schema l_schema(
      "l", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("c", ValueType::kVarChar)});
  const Schema r_schema(
      "r", {Column("a", ValueType::kInt64), Column("d", ValueType::kInt64),
            Column("e", ValueType::kVarChar)});
  {
    auto ctx = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(ctx, l_schema).HasValue());
    ASSERT_TRUE(db->CreateTable(ctx, r_schema).HasValue());
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  auto ro = db->BeginReadOnlyContext();
  Table ltbl = db->GetTable(ro, "l").MoveValue();
  Table rtbl = db->GetTable(ro, "r").MoveValue();
  const TableStatistics lts = TableStatistics(l_schema).ScaleToRows(100000);
  const TableStatistics rts = TableStatistics(r_schema).ScaleToRows(50000);
  Plan left = std::make_shared<FullScanPlan>(ltbl, lts);
  Plan right = std::make_shared<FullScanPlan>(rtbl, rts);
  Plan join = std::make_shared<ProductPlan>(
      std::move(left), std::vector<ColumnName>{ColumnName("l", "a")},
      std::move(right), std::vector<ColumnName>{ColumnName("r", "a")},
      JoinKind::kInner);
  std::vector<NamedExpression> aggs;
  aggs.emplace_back(
      "cnt", std::make_shared<AggregateExpression>(AggregationType::kCount,
                                                   ColumnValueExp("*"), false));
  Plan count_over_join = std::make_shared<AggregationPlan>(
      join, std::move(aggs), AggregationStrategy::kHash);
  Plan limit_over_join = std::make_shared<LimitPlan>(join, 10, 0);

  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, count_graph,
                        PipelineLowering::Lower(count_over_join, ro));
  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, limit_graph,
                        PipelineLowering::Lower(limit_over_join, ro));

  // Previously both collapsed to the 256 KiB floor because only the root node
  // (1 row for COUNT(*), 10 rows for LIMIT 10) was inspected.
  constexpr size_t kMinExpectedGrant = size_t{2} << 20;
  EXPECT_GT(count_graph.estimated_grant_bytes, kMinExpectedGrant);
  EXPECT_GT(limit_graph.estimated_grant_bytes, kMinExpectedGrant);

  EXPECT_EQ(ro.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(PipelineP3bTest, NextBatchReusesScratchAndSupportsDeferredExplain) {
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  std::vector<Row> input_rows;
  input_rows.reserve(128);
  for (int64_t i = 0; i < 128; ++i) {
    input_rows.push_back(Row({Value(i)}));
  }
  PipelineGraph graph;
  graph.output_schema = schema;
  graph.capture_explain = false;
  PipelineStage stage;
  stage.id = 0;
  stage.name = "ScanFilterLimit";
  stage.source = std::make_shared<RowVectorSource>(std::move(input_rows));
  stage.operators.push_back(std::make_shared<FilterOp>(
      BinaryExpressionExp(ColumnValueExp("k"),
                          BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(Value(int64_t{0}))),
      schema));
  stage.operators.push_back(std::make_shared<LimitOp>(100, 0, true));
  graph.stages.push_back(std::move(stage));
  PipelineRunner exec(nullptr, std::move(graph));

  TileView out;
  size_t total = 0;
  size_t batches = 0;
  const void* first_ptr = nullptr;
  const void* second_ptr = nullptr;
  bool pointer_reused = false;
  while (const size_t n = exec.NextTile(&out, 32)) {
    total += n;
    ++batches;
    const void* cur = out.Col(0).data;
    if (batches == 1) {
      first_ptr = cur;
    } else if (batches == 2) {
      second_ptr = cur;
    } else if (cur == first_ptr || cur == second_ptr) {
      pointer_reused = true;
    }
  }

  EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
  EXPECT_EQ(total, 100U);
  EXPECT_GE(batches, 3U);
  EXPECT_TRUE(pointer_reused);
  EXPECT_NE(exec.ExplainPipeline().find("Stage 0 (ScanFilterLimit)"),
            std::string::npos);
}

TEST(PipelineP3bTest, CheckCancelledHonorsThreadDeadlineWithNonNullTxn) {
  const std::string db_name = "pipe04_cancel_" + RandomString();
  auto db = Database::Create(db_name).MoveValue();
  auto ro = db->BeginReadOnlyContext();
  PipelineContext pctx(&ro, QueryMemoryGrant{}, 1, {});

  Transaction::ScopedThreadStatementDeadline expired_deadline(1);
  const Status st = pctx.CheckCancelled();

  EXPECT_EQ(st.GetCode(), StatusCode::kQueryCanceled);

  EXPECT_EQ(ro.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(PipelineP3bTest, IncrementalSortRequiresBufferMemoryGrant) {
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  auto src = std::make_shared<IncrementalSortSource>(
      std::make_shared<EmptyPipelineSource>(),
      std::vector<std::shared_ptr<PipelineOperator>>{}, schema,
      std::vector<OocSortSink::KeySpec>{
          OocSortSink::KeySpec{.expression = ColumnValueExp("a"),
                               .ascending = true,
                               .nulls_first = std::nullopt,
                               .collation = Collation::kNone}},
      std::vector<OocSortSink::KeySpec>{
          OocSortSink::KeySpec{.expression = ColumnValueExp("b"),
                               .ascending = true,
                               .nulls_first = std::nullopt,
                               .collation = Collation::kNone}});

  EXPECT_TRUE(src->RequiresBufferMemoryGrant());
}

TEST(PipelineP3bTest, SortSinkDoesNotDoubleCountConsumerGuard) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kVarChar)});
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(size_t{1} << 20, 0));
  PipelineContext pctx(nullptr, std::move(grant), 1, {});
  auto sink = std::make_shared<OocSortSink>(
      std::vector<OocSortSink::KeySpec>{
          OocSortSink::KeySpec{.expression = ColumnValueExp("v"),
                               .ascending = true,
                               .nulls_first = std::nullopt,
                               .collation = Collation::kNone}},
      schema);
  ASSERT_EQ(sink->Init(&pctx, 1), Status::kSuccess);
  DataChunk chunk(schema, 4);
  chunk.Append(Row({Value(int64_t{2}), Value("b")}), RowPosition());
  chunk.Append(Row({Value(int64_t{1}), Value("a")}), RowPosition());

  ASSERT_EQ(TestConsumeChunk(*sink, &pctx, 0, chunk), Status::kSuccess);
  const size_t active_during_sort = pctx.grant.ActiveConsumerCount();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                        sink->Finalize(&pctx));
  const size_t active_during_output = pctx.grant.ActiveConsumerCount();

  EXPECT_EQ(active_during_sort, 1U);
  EXPECT_EQ(active_during_output, 0U);

  out_src.reset();
  sink.reset();
  EXPECT_EQ(pctx.grant.ActiveConsumerCount(), 0U);
}

TEST(PipelineP3bTest, GroupAggNonCombinableFinalizeRetainsGrantAndCorrectness) {
  const Schema in_schema(
      "t", {Column("g", ValueType::kInt64), Column("x", ValueType::kVarChar)});
  const Schema out_schema(
      "out", {Column("g", ValueType::kInt64), Column("cd", ValueType::kInt64)});
  std::vector<Expression> group_keys{ColumnValueExp("g")};
  std::vector<Expression> aggs{std::make_shared<AggregateExpression>(
      AggregationType::kCount, ColumnValueExp("x"), /*distinct=*/true)};
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(size_t{2} << 20, 0));
  PipelineContext pctx(nullptr, std::move(grant), 1, {});
  auto sink = std::make_shared<OocGroupAggSink>(
      in_schema, std::move(group_keys), std::move(aggs), out_schema);
  ASSERT_EQ(sink->Init(&pctx, 1), Status::kSuccess);
  EXPECT_EQ(pctx.grant.ActiveConsumerCount(), 1U);

  DataChunk chunk(in_schema, 64);
  for (int64_t i = 0; i < 64; ++i) {
    chunk.Append(Row({Value(i % 4), Value("v_" + std::to_string(i % 8))}),
                 RowPosition());
  }
  ASSERT_EQ(TestConsumeChunk(*sink, &pctx, 0, chunk), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                        sink->Finalize(&pctx));
  ASSERT_EQ(out_src->Open(&pctx), Status::kSuccess);

  std::vector<Row> rows;
  DataChunk out;
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, has, TestNextChunk(*out_src, &pctx, &out, 16));
    if (!has) {
      break;
    }
    for (size_t r = 0; r < out.Size(); ++r) {
      rows.push_back(out.RowAt(r));
    }
  }

  ASSERT_EQ(rows.size(), 4U);
  for (const Row& r : rows) {
    EXPECT_EQ(r[1].AsInt64(), 2);
  }
  out_src.reset();
  sink.reset();
  EXPECT_EQ(pctx.grant.ActiveConsumerCount(), 0U);
  EXPECT_EQ(pctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3bTest, WindowSinkChargesMaterializedRowBytesAndSpillsTight) {
  const std::string db_name = "ooc04_win_rows_" + RandomString();
  auto db = Database::Create(db_name).MoveValue();
  auto ro = db->BeginReadOnlyContext();
  const Schema in_schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("c", ValueType::kInt64), Column("d", ValueType::kInt64)});
  const Schema out_schema(
      "out", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
              Column("c", ValueType::kInt64), Column("d", ValueType::kInt64),
              Column("rn", ValueType::kInt64)});
  auto wf = std::make_shared<WindowFunctionCallExpression>();
  wf->function = "ROW_NUMBER";
  wf->partition_by = {ColumnValueExp("a")};
  wf->order_by = {WindowOrderTerm{.expression = ColumnValueExp("b"),
                                  .ascending = true,
                                  .nulls_first = std::nullopt}};
  std::vector<NamedExpression> outputs;
  outputs.emplace_back("rn", wf);
  // 256 rows x 4 INT64 cols is only ~8 KiB in columnar DataChunk form, but
  // > 40 KiB as materialized std::vector<Row>; with a 64 KiB budget
  // (in_mem_budget_ = 32 KiB) row-accurate charging must spill to OOC.
  auto sink = std::make_shared<OocWindowSink>(
      in_schema, out_schema, std::move(outputs),
      /*preserve_input_order=*/false, /*spill_capable_plan=*/true,
      /*plan_memory_budget_bytes=*/size_t{64} << 10);
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(size_t{64} << 10, 0));
  PipelineContext pctx(&ro, std::move(grant), 1, {});
  ASSERT_EQ(sink->Init(&pctx, 1), Status::kSuccess);
  DataChunk chunk(in_schema, 256);
  for (int64_t i = 0; i < 256; ++i) {
    chunk.Append(Row({Value(i % 4), Value(256 - i), Value(i), Value(i * 2)}),
                 RowPosition());
  }

  ASSERT_EQ(TestConsumeChunk(*sink, &pctx, 0, chunk), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                        sink->Finalize(&pctx));
  ASSERT_EQ(out_src->Open(&pctx), Status::kSuccess);
  size_t total = 0;
  DataChunk out;
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, has, TestNextChunk(*out_src, &pctx, &out, 64));
    if (!has) {
      break;
    }
    total += out.Size();
  }

  EXPECT_EQ(total, 256U);
  EXPECT_TRUE(sink->Spilled());

  out_src.reset();
  sink.reset();
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(PipelineP3bTest, FilterProjectCloneMatchesResults) {
  const Schema in_schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Schema out_schema("out", {Column("sum_ab", ValueType::kInt64)});
  Expression pred =
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{10})));
  std::vector<NamedExpression> exprs;
  exprs.emplace_back(
      "sum_ab", BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kAdd,
                                    ColumnValueExp("b")));
  std::vector<std::shared_ptr<PipelineOperator>> orig{
      std::make_shared<FilterOp>(pred, in_schema),
      std::make_shared<ProjectOp>(exprs, in_schema)};
  std::vector<std::shared_ptr<PipelineOperator>> clone;
  for (const auto& op : orig) {
    auto worker = op->CloneForWorker();
    ASSERT_NE(worker, nullptr);
    clone.emplace_back(std::move(worker));
  }
  DataChunk input(in_schema, 32);
  for (int64_t i = 0; i < 32; ++i) {
    input.Append(Row({Value(i), Value(i * 3)}), RowPosition());
  }
  DataChunk out_orig;
  DataChunk out_clone;
  bool ex1 = false;
  bool ex2 = false;
  DataChunk scratch;
  out_orig = input;
  out_clone = input;
  ASSERT_SUCCESS(
      TestApplyOperatorChain(nullptr, orig, &out_orig, &scratch, &ex1));
  ASSERT_SUCCESS(
      TestApplyOperatorChain(nullptr, clone, &out_clone, &scratch, &ex2));
  ASSERT_EQ(out_orig.Size(), 21U);
  ASSERT_EQ(out_clone.Size(), 21U);
  for (size_t r = 0; r < out_orig.Size(); ++r) {
    EXPECT_EQ(out_orig.RowAt(r), out_clone.RowAt(r));
  }
}

TEST(PipelineP3bTest, ApplySourceLruCacheLookupPromotionAndEviction) {
  const std::string db_name = "x16_apply_lru_" + RandomString();
  auto db = Database::Create(db_name).MoveValue();
  SqlEngine engine(*db);
  {
    auto ctx = db->BeginContext();
    auto exec_dml = [&](const std::string& sql) {
      auto r = engine.Execute(ctx, sql);
      ASSERT_TRUE(r.HasValue()) << sql << ": " << engine.LastError();
      (void)r.Value().Drain();
      ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    };
    exec_dml("CREATE TABLE outer_t (id INT64, k INT64);");
    exec_dml("CREATE TABLE inner_t (k INT64, payload STRING);");
    std::string ins_outer = "INSERT INTO outer_t VALUES ";
    for (int i = 0; i < 40; ++i) {
      if (i > 0) {
        ins_outer += ',';
      }
      ins_outer +=
          "(" + std::to_string(i) + ", " + std::to_string(i % 10) + ")";
    }
    ins_outer += ";";
    exec_dml(ins_outer);
    std::string ins_inner = "INSERT INTO inner_t VALUES ";
    for (int k = 0; k < 10; ++k) {
      if (k > 0) {
        ins_inner += ',';
      }
      ins_inner += "(" + std::to_string(k) + ", '" +
                   std::string(120, static_cast<char>('a' + k)) + "')";
    }
    ins_inner += ";";
    exec_dml(ins_inner);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  const ScopedEnvVar tight_op_mem("TINYLAMB_OP_MEMORY_BYTES", "4096");
  auto ro = db->BeginReadOnlyContext();
  auto res = engine.Execute(
      ro,
      "SELECT o.id, i.payload FROM outer_t o CROSS JOIN LATERAL "
      "(SELECT payload FROM inner_t WHERE inner_t.k = o.k) i ORDER BY o.id;");

  ASSERT_TRUE(res.HasValue()) << engine.LastError();
  const std::vector<Row> rows = res.Value().Collect();
  ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess);
  ASSERT_EQ(rows.size(), 40U);
  for (int i = 0; i < 40; ++i) {
    EXPECT_EQ(rows[static_cast<size_t>(i)][0].AsInt64(), i);
    EXPECT_EQ(rows[static_cast<size_t>(i)][1].value.varchar_value,
              std::string(120, static_cast<char>('a' + (i % 10))));
  }

  EXPECT_EQ(ro.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(PipelineP3bTest, LockFreeParallelPullAndSmallInputDopScaleDown) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});

  // Small inputs (<= 1024 rows) must scale effective_dop down to 1.
  std::vector<Row> small_rows;
  small_rows.reserve(400);
  for (int64_t i = 0; i < 400; ++i) {
    small_rows.push_back(Row({Value(i % 20), Value(i)}));
  }
  PipelineGraph small_graph;
  small_graph.requested_dop = 16;
  small_graph.output_schema = schema;
  small_graph.stages.push_back(PipelineStage{
      .id = 0,
      .name = "SmallSort",
      .source = std::make_shared<RowVectorSource>(small_rows),
      .operators = {},
      .sink = std::make_shared<OocSortSink>(
          std::vector<OocSortSink::KeySpec>{{.expression = ColumnValueExp("k"),
                                             .ascending = true,
                                             .column_slot = slot_t{0}},
                                            {.expression = ColumnValueExp("v"),
                                             .ascending = true,
                                             .column_slot = slot_t{1}}},
          schema),
      .output_binding = nullptr,
  });
  PipelineExecutor small_exec(nullptr, std::move(small_graph));
  const std::vector<Row> small_out = DrainExecutor(&small_exec);

  ASSERT_EQ(small_exec.GetStatus(), Status::kSuccess);
  EXPECT_EQ(small_exec.Metrics().effective_dop, 1U);
  EXPECT_EQ(small_out.size(), 400U);

  // Larger table scan via ParallelTableScanSource: 1T vs 8T exact parity.
  const std::string db_name = "p2_parallel_scan_" + RandomString();
  auto db = Database::Create(db_name).MoveValue();
  SqlEngine engine(*db);
  {
    auto ctx = db->BeginContext();
    auto r0 = engine.Execute(ctx, "CREATE TABLE p2_t (k INT64, v INT64);");
    ASSERT_TRUE(r0.HasValue());
    (void)r0.Value().Drain();
    for (int base = 0; base < 5000; base += 500) {
      std::string ins = "INSERT INTO p2_t VALUES ";
      for (int i = 0; i < 500; ++i) {
        if (i > 0) {
          ins += ',';
        }
        const int row_id = base + i;
        ins += "(" + std::to_string(row_id % 64) + ", " +
               std::to_string(row_id) + ")";
      }
      ins += ";";
      auto ri = engine.Execute(ctx, ins);
      ASSERT_TRUE(ri.HasValue());
      (void)ri.Value().Drain();
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  auto run_dop = [&](size_t dop, bool stream = false) -> std::vector<Row> {
    auto ro = db->BeginReadOnlyContext();
    auto tbl_or = db->GetTable(ro, "p2_t");
    EXPECT_TRUE(tbl_or.HasValue());
    Table tbl = tbl_or.MoveValue();
    PipelineGraph g;
    g.requested_dop = dop;
    g.output_schema = tbl.GetSchema();
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "ScanSort",
        .source = std::make_shared<ParallelTableScanSource>(
            &tbl, tbl.GetSchema(), std::nullopt,
            std::vector<IntegerPeekCompare>{}, /*pages_per_morsel=*/1, true,
            uint64_t{5000}),
        .operators = {},
        .sink = std::make_shared<OocSortSink>(
            std::vector<OocSortSink::KeySpec>{
                {.expression = ColumnValueExp("k"),
                 .ascending = true,
                 .column_slot = slot_t{0}},
                {.expression = ColumnValueExp("v"),
                 .ascending = true,
                 .column_slot = slot_t{1}}},
            tbl.GetSchema()),
        .output_binding = nullptr,
    });
    std::shared_ptr<FilterOp> filter;
    if (stream) {
      const auto predicate =
          BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kLessThan,
                              ConstantValueExp(Value(2500)));
      filter = std::make_shared<FilterOp>(
          predicate, tbl.GetSchema(),
          LambFilterStage::Match(predicate, tbl.GetSchema()),
          FilterOp::Estimate{{0, 1}, 5000, 2500});
      g.stages.front().sink.reset();
      g.stages.front().operators.push_back(filter);
    }
    PipelineExecutor exec(&ro, std::move(g));
    std::vector<Row> out = DrainExecutor(&exec);
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
    if (filter) {
      const auto observed = filter->ObservedRows();
      EXPECT_TRUE(observed);
      if (observed) {
        EXPECT_TRUE(observed->complete);
        EXPECT_EQ(observed->input, 5000U);
        EXPECT_EQ(observed->output, 2500U);
      }
    }
    EXPECT_EQ(ro.Abort(), Status::kSuccess);
    return out;
  };

  const std::vector<Row> out_1t = run_dop(1);
  const std::vector<Row> out_8t = run_dop(8);

  ASSERT_EQ(out_1t.size(), 5000U);
  EXPECT_EQ(out_8t, out_1t);
  EXPECT_EQ(run_dop(1, true).size(), 2500U);
  EXPECT_EQ(run_dop(8, true).size(), 2500U);
  db->DeleteAll();
}

TEST(PipelineP3bTest, ParallelGroupAggHighCardDistinctAndHashBuildParity) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(12000);
  for (int64_t i = 0; i < 12000; ++i) {
    // 6000 distinct keys (> 4096 triggers parallel radix merge in GroupAgg &
    // Distinct).
    rows.push_back(Row({Value(i % 6000), Value((i * 3) % 97)}));
  }

  auto run_group_agg = [&](size_t dop) -> std::vector<Row> {
    const Schema out_schema(
        "g", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64),
              Column("c", ValueType::kInt64)});
    PipelineGraph g;
    g.requested_dop = dop;
    g.output_schema = out_schema;
    auto agg_out = std::make_shared<DeferredPipelineSource>("AggOut");
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "GroupAgg",
        .source = std::make_shared<RowVectorSource>(rows),
        .operators = {},
        .sink = std::make_shared<OocGroupAggSink>(
            schema, std::vector<Expression>{ColumnValueExp("k")},
            std::vector<Expression>{
                AggregateExpressionExp(AggregationType::kSum,
                                       ColumnValueExp("v")),
                AggregateExpressionExp(AggregationType::kCount, Expression())},
            out_schema),
        .output_binding = agg_out,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "SortOut",
        .source = agg_out,
        .operators = {},
        .sink = std::make_shared<OocSortSink>(
            std::vector<OocSortSink::KeySpec>{
                {.expression = ColumnValueExp("k"),
                 .ascending = true,
                 .column_slot = slot_t{0}}},
            out_schema),
        .output_binding = nullptr,
    });
    PipelineExecutor exec(nullptr, std::move(g));
    std::vector<Row> out = DrainExecutor(&exec);
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
    return out;
  };

  auto run_distinct = [&](size_t dop) -> std::vector<Row> {
    PipelineGraph g;
    g.requested_dop = dop;
    g.output_schema = schema;
    auto dist_out = std::make_shared<DeferredPipelineSource>("DistOut");
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "Distinct",
        .source = std::make_shared<RowVectorSource>(rows),
        .operators = {},
        .sink = std::make_shared<OocDistinctSink>(schema),
        .output_binding = dist_out,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "SortOut",
        .source = dist_out,
        .operators = {},
        .sink = std::make_shared<OocSortSink>(
            std::vector<OocSortSink::KeySpec>{
                {.expression = ColumnValueExp("k"),
                 .ascending = true,
                 .column_slot = slot_t{0}},
                {.expression = ColumnValueExp("v"),
                 .ascending = true,
                 .column_slot = slot_t{1}}},
            schema),
        .output_binding = nullptr,
    });
    PipelineExecutor exec(nullptr, std::move(g));
    std::vector<Row> out = DrainExecutor(&exec);
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
    return out;
  };

  const std::vector<Row> agg_1t = run_group_agg(1);
  const std::vector<Row> agg_8t = run_group_agg(8);
  const std::vector<Row> dist_1t = run_distinct(1);
  const std::vector<Row> dist_8t = run_distinct(8);

  ASSERT_EQ(agg_1t.size(), 6000U);
  EXPECT_EQ(agg_8t, agg_1t);
  ASSERT_EQ(dist_1t.size(), 12000U);
  EXPECT_EQ(dist_8t, dist_1t);
}

TEST(PipelineP3bTest, FilterFilterLimitLazySelectionChainingProducesExactRows) {
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  DataChunk in(schema, 500);
  for (int64_t i = 0; i < 500; ++i) {
    in.Append(Row({Value(i), Value("val_" + std::to_string(i))}),
              RowPosition(2, static_cast<uint16_t>(i)));
  }

  auto f1 = std::make_shared<FilterOp>(
      BinaryExpressionExp(ColumnValueExp("x"),
                          BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(Value(int64_t{100}))),
      schema);
  auto f2 = std::make_shared<FilterOp>(
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(int64_t{200}))),
      schema);
  auto lim = std::make_shared<LimitOp>(/*limit=*/25, /*offset=*/10);

  // Direct in-place selection chaining keeps HasSelection()==true with zero
  // intermediate column copies until final materialization.
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  ASSERT_EQ(f1->Open(&ctx), Status::kSuccess);
  ASSERT_EQ(f2->Open(&ctx), Status::kSuccess);
  ASSERT_EQ(lim->Open(&ctx), Status::kSuccess);
  TileArena chain_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView chained;
  ASSERT_EQ(TileViewFromDataChunk(in, chain_arena, &chained), Status::kSuccess);
  bool exhausted = false;
  bool h1 = false;
  bool h2 = false;
  bool h3 = false;
  ASSERT_EQ(f1->ProcessTileInPlaceSelection(&ctx, chain_arena, &chained,
                                            &exhausted, &h1),
            Status::kSuccess);
  ASSERT_TRUE(h1);
  ASSERT_TRUE(chained.HasSelection());
  EXPECT_EQ(chained.Size(), 100U + 300U);
  ASSERT_EQ(f2->ProcessTileInPlaceSelection(&ctx, chain_arena, &chained,
                                            &exhausted, &h2),
            Status::kSuccess);
  ASSERT_TRUE(h2);
  ASSERT_TRUE(chained.HasSelection());
  EXPECT_EQ(chained.Size(), 100U);
  ASSERT_EQ(lim->ProcessTileInPlaceSelection(&ctx, chain_arena, &chained,
                                             &exhausted, &h3),
            Status::kSuccess);
  ASSERT_TRUE(h3);
  ASSERT_TRUE(chained.HasSelection());
  EXPECT_TRUE(exhausted);
  ASSERT_EQ(chained.Size(), 25U);
  EXPECT_EQ(chained.RowAt(0)[0], Value(int64_t{110}));
  EXPECT_EQ(chained.RowAt(24)[0], Value(int64_t{134}));

  // Same chain executed end-to-end through PipelineExecutor returns dense
  // materialized chunks matching the exact rows.
  PipelineGraph g;
  g.output_schema = schema;
  g.stages.push_back(PipelineStage{
      .id = 0,
      .name = "FilterFilterLimit",
      .source = MakeTestTileSource(std::vector<DataChunk>{in}),
      .operators = {f1, f2, lim},
      .sink = nullptr,
      .output_binding = nullptr,
  });
  PipelineExecutor exec(nullptr, std::move(g));
  const std::vector<Row> rows = DrainExecutor(&exec);

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  ASSERT_EQ(rows.size(), 25U);
  for (size_t i = 0; i < 25; ++i) {
    EXPECT_EQ(rows[i][0].AsInt64(), static_cast<int64_t>(110 + i));
    EXPECT_EQ(rows[i][1], Value("val_" + std::to_string(110 + i)));
  }
}

TEST(PipelineP3bTest, CooperativeOnSpillRequestedFlushesMajorSinksCleanly) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("p", ValueType::kVarChar)});
  DataChunk batch(schema, 200);
  for (int64_t i = 0; i < 200; ++i) {
    batch.Append(Row({Value(i % 40), Value(std::string(128, 'c'))}));
  }

  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(4ULL << 20, 256ULL << 10));
  PipelineContext ctx(nullptr, std::move(grant));

  // OocSortSink cooperative spill on dop=2.
  OocSortSink sort_sink({OocSortSink::KeySpec{.expression = ColumnValueExp("k"),
                                              .ascending = true,
                                              .column_slot = slot_t{0}}},
                        schema);
  ASSERT_EQ(sort_sink.Init(&ctx, 2), Status::kSuccess);
  ASSERT_EQ(TestConsumeChunk(sort_sink, &ctx, 0, batch), Status::kSuccess);
  ASSERT_EQ(TestConsumeChunk(sort_sink, &ctx, 1, batch), Status::kSuccess);
  ASSERT_EQ(sort_sink.OnSpillRequested(&ctx, 0), Status::kSuccess);
  ASSERT_EQ(sort_sink.OnSpillRequested(&ctx, 1), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, sort_out,
                        sort_sink.Finalize(&ctx));
  ASSERT_EQ(sort_out->Open(&ctx), Status::kSuccess);
  size_t sort_rows = 0;
  DataChunk out;
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, has, TestNextChunk(*sort_out, &ctx, &out));
    if (!has) {
      break;
    }
    sort_rows += out.Size();
  }

  EXPECT_TRUE(sort_sink.Spilled());
  EXPECT_EQ(sort_rows, 400U);

  // OocDistinctSink cooperative spill.
  OocDistinctSink dist_sink(schema);
  ASSERT_EQ(dist_sink.Init(&ctx, 2), Status::kSuccess);
  ASSERT_EQ(TestConsumeChunk(dist_sink, &ctx, 0, batch), Status::kSuccess);
  ASSERT_EQ(dist_sink.OnSpillRequested(&ctx, 0), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, dist_out,
                        dist_sink.Finalize(&ctx));
  ASSERT_EQ(dist_out->Open(&ctx), Status::kSuccess);
  size_t dist_rows = 0;
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, has, TestNextChunk(*dist_out, &ctx, &out));
    if (!has) {
      break;
    }
    dist_rows += out.Size();
  }

  EXPECT_EQ(dist_rows, 40U);

  // OocGroupAggSink cooperative spill.
  const Schema agg_out_schema(
      "g", {Column("k", ValueType::kInt64), Column("c", ValueType::kInt64)});
  OocGroupAggSink agg_sink(schema, {ColumnValueExp("k")},
                           std::vector<Expression>{AggregateExpressionExp(
                               AggregationType::kCount, Expression())},
                           agg_out_schema);
  ASSERT_EQ(agg_sink.Init(&ctx, 2), Status::kSuccess);
  ASSERT_EQ(TestConsumeChunk(agg_sink, &ctx, 0, batch), Status::kSuccess);
  ASSERT_EQ(agg_sink.OnSpillRequested(&ctx, 0), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, agg_out,
                        agg_sink.Finalize(&ctx));
  ASSERT_EQ(agg_out->Open(&ctx), Status::kSuccess);
  size_t agg_groups = 0;
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, has, TestNextChunk(*agg_out, &ctx, &out));
    if (!has) {
      break;
    }
    agg_groups += out.Size();
  }

  EXPECT_EQ(agg_groups, 40U);
}

TEST(PipelineP3bTest,
     SingleWorkerHashBuildCarriesSelectedBatchesThroughHybridSpill) {
  const Schema left(
      "b", {Column("k", ValueType::kInt64), Column("tag", ValueType::kInt64),
            Column("pad", ValueType::kVarChar)});
  const Schema right(
      "p", {Column("pk", ValueType::kInt64), Column("pt", ValueType::kInt64)});
  for (bool composite : {false, true}) {
    enum class Mode { kResident, kHybrid, kRetryEviction };
    for (auto mode : {Mode::kResident, Mode::kHybrid, Mode::kRetryEviction}) {
      SCOPED_TRACE(composite);
      SCOPED_TRACE(static_cast<int>(mode));
      const bool spill = mode != Mode::kResident;
      ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                            QueryMemoryCoordinator::Global().AcquireGrant(
                                size_t{8} << 20, size_t{2} << 20));
      PipelineContext ctx(nullptr, std::move(grant), 1);
      OocHashJoinSpec spec;
      spec.build_left = true;
      spec.left_schema = left;
      spec.right_schema = right;
      spec.left_cols = {0};
      if (composite) spec.left_cols.push_back(1);
      spec.right_cols = spec.left_cols;
      auto join = std::make_shared<OocHashJoinContext>(spec);
      join->planned_budget_bytes = size_t{2} << 20;
      OocHashBuildSink build(join);
      ASSERT_SUCCESS(build.Init(&ctx, 1));
      const Value pad(std::string(spill ? 3072 : 4, 'x'));
      DataChunk first(left), middle(left), last(left);
      std::vector<Row> probe;
      for (int64_t key = 0; key < 1024; ++key) {
        auto& batch = key < 64 ? first : key < 1000 ? middle : last;
        batch.Append(Row({Value(key), Value(key % 7), pad}));
        probe.push_back(Row({Value(key), Value(key % 7)}));
      }
      first.SetSelection(std::array<uint32_t, 4>{62, 2, 2, 0});
      last.SetSelection(std::array<uint32_t, 3>{23, 7, 0});
      OocQueryMetrics metrics;

      {
        OocQueryScope scope(&metrics);
        ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, first));
      }
      EXPECT_EQ(metrics.Snapshot().row_conversions, 0U);
      {
        OocQueryScope scope(&metrics);
        ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, middle));
        ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, last));
      }
      if (mode == Mode::kRetryEviction) {
        ASSERT_FALSE(join->build_rows.empty());
        const auto retained = join->build_rows;
        const auto bytes = join->total_build_bytes;
        auto& budget = ProcessMemoryBudget::Global();
        budget.SetTestSpillIoFailCountdown(1);
        const auto failed = build.OnSpillRequested(&ctx, 0);
        budget.SetTestSpillIoFailCountdown(0);

        ASSERT_EQ(failed.GetCode(), StatusCode::kIOError);
        EXPECT_EQ(join->build_rows, retained);
        EXPECT_EQ(join->total_build_bytes, bytes);
        ASSERT_SUCCESS(build.OnSpillRequested(&ctx, 0));
        EXPECT_TRUE(join->build_rows.empty());
      }
      ASSERT_SUCCESS(build.Combine(&ctx));
      ASSERT_TRUE(build.Finalize(&ctx).HasValue());

      EXPECT_EQ(join->build_total_rows,
                first.Size() + middle.Size() + last.Size());
      EXPECT_EQ(join->spilled, spill);
      EXPECT_EQ(join->hybrid_p0_resident, mode == Mode::kHybrid);
      if (!spill) {
        EXPECT_EQ(metrics.Snapshot().row_conversions, 0U);
        EXPECT_TRUE(join->build_rows.empty());
        EXPECT_EQ(join->tuple_index_ready, composite);
        EXPECT_EQ(join->build_tile.has_value(), !composite);
      }
      OocAdaptiveHashProbeSource source(
          join, std::make_shared<RowVectorSource>(std::move(probe)), {});
      ASSERT_SUCCESS(source.Open(&ctx));
      std::array<size_t, 1024> counts{};
      DataChunk out;
      for (;;) {
        ASSIGN_OR_ASSERT_FAIL(bool, more,
                              TestNextChunk(source, &ctx, &out, 17));
        if (!more) break;
        for (size_t i = 0; i < out.Size(); ++i) {
          const Row row = out.RowAt(i);
          ASSERT_EQ(row.Count(), 5U);
          const auto key = static_cast<size_t>(row[0].AsInt64());
          ASSERT_LT(key, counts.size());
          EXPECT_EQ(row[0], row[3]);
          EXPECT_EQ(row[1], row[4]);
          EXPECT_EQ(row[2], pad);
          ++counts[key];
        }
      }
      for (size_t key = 0; key < counts.size(); ++key) {
        const bool selected = key == 0 || key == 2 || key == 62 ||
                              (64 <= key && key <= 1000) || key == 1007 ||
                              key == 1023;
        EXPECT_EQ(counts[key], key == 2 ? 2U : selected ? 1U : 0U) << key;
      }
    }
  }
}

TEST(PipelineP3bTest, SealedGracePairsHaveIndependentResumableOwners) {
  for (bool force : {true, false}) {
    SCOPED_TRACE(force);
    const TestKnobsGuard knobs(2ULL << 20, force);
    const Schema s("t", {Column("k", ValueType::kInt64)});
    OocHashJoinSpec spec;
    spec.left_cols = spec.right_cols = {0};
    spec.left_schema = Schema("b", {Column("k", ValueType::kInt64),
                                    Column("pad", ValueType::kVarChar)});
    spec.right_schema = s;
    spec.kind = JoinKind::kFullOuter;
    spec.build_left = true;
    spec.estimated_build_bytes =
        1;  // Exercise both paths under underestimation.
    auto jc = std::make_shared<OocHashJoinContext>(spec);
    auto grant = QueryMemoryCoordinator::Global().AcquireGrant(8ULL << 20, 0);
    ASSERT_TRUE(grant.HasValue());
    PipelineContext ctx(nullptr, grant.MoveValue(), 2);
    OocHashBuildSink build(jc);
    ASSERT_TRUE(build.Init(&ctx, 1).ok());
    DataChunk input(spec.left_schema, 1024);
    const Value pad(std::string(force ? 4 : 3000, 'x'));
    std::vector<Row> probe;
    for (int64_t i = 0; i < 512; ++i) {
      input.Append(Row({Value(i), pad}));
      input.Append(Row({Value(i), pad}));
      probe.emplace_back(Row({Value(i + 128)}));
    }
    ASSERT_TRUE(TestConsumeChunk(build, &ctx, 0, input).ok());
    ASSERT_TRUE(build.Finalize(&ctx).HasValue());
    ASSERT_TRUE(jc->spilled);
    EXPECT_EQ(jc->hybrid_p0_resident, !force);
    OocAdaptiveHashProbeSource source(
        jc, std::make_shared<RowVectorSource>(std::move(probe)), {});
    ASSERT_TRUE(source.SupportsParallelPull());
    ASSERT_GE(source.MaxParallelWorkers(&ctx).value_or(0), 2U);

    ASSERT_TRUE(source.OpenParallel(&ctx, 2).ok());
    std::array<std::vector<Row>, 2> rows;
    auto drain = [&](size_t id) {
      DataChunk batch;
      while (true) {
        ASSIGN_OR_ASSERT_FAIL(
            bool, has, TestNextChunkParallel(source, &ctx, id, &batch, 7));
        if (!has) break;
        for (size_t i = 0; i < batch.Size(); ++i)
          rows[id].push_back(batch.RowAt(i));
      }
    };
    ASSERT_TRUE(RunParallelTasks(2, drain).ok());

    std::array<size_t, 640> counts{};
    for (auto& shard : rows) {
      ASSERT_FALSE(shard.empty());
      for (const Row& row : shard) {
        const auto key = (row[0].IsNull() ? row[2] : row[0]).value.int_value;
        ASSERT_LT(static_cast<size_t>(key), counts.size());
        EXPECT_EQ(row[0].IsNull(), key >= 512);
        EXPECT_EQ(row[2].IsNull(), key < 128);
        if (key >= 128 && key < 512) EXPECT_EQ(row[0], row[2]);
        ++counts[key];
      }
    }
    for (size_t k = 0; k < counts.size(); ++k)
      EXPECT_EQ(counts[k], k < 512 ? 2U : 1U) << k;
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }
}

TEST(PipelineP3bTest,
     HybridHashJoinKeepsPartitionZeroResidentAndMatchesAllModes) {
  const Schema ls("l", {Column("k", ValueType::kInt64),
                        Column("pad", ValueType::kVarChar)});
  const Schema rs(
      "r", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  std::vector<Row> build_rows;
  build_rows.reserve(600);
  for (int64_t i = 0; i < 600; ++i) {
    build_rows.push_back(Row({Value(i), Value(std::string(800, 'b'))}));
  }
  std::vector<Row> probe_rows;
  probe_rows.reserve(700);
  for (int64_t i = 100; i < 800; ++i) {
    probe_rows.push_back(Row({Value(i), Value(i * 10)}));
  }

  auto run_join = [&](JoinKind kind, bool always_spill,
                      uint64_t* spill_bytes_out,
                      bool* hybrid_p0_out) -> std::vector<Row> {
    TestKnobsGuard knobs(384ULL << 10, always_spill);
    OocHashJoinSpec spec;
    spec.kind = kind;
    spec.build_left = true;
    spec.left_schema = ls;
    spec.right_schema = rs;
    spec.left_cols = {0};
    spec.right_cols = {0};
    auto join_ctx = std::make_shared<OocHashJoinContext>(spec);
    auto build_done = std::make_shared<DeferredPipelineSource>("BuildDone");
    PipelineGraph g;
    g.output_schema =
        (kind == JoinKind::kSemi || kind == JoinKind::kAnti) ? ls : (ls + rs);
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "Build",
        .source = std::make_shared<RowVectorSource>(build_rows),
        .operators = {},
        .sink = std::make_shared<OocHashBuildSink>(join_ctx),
        .output_binding = build_done,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "Probe",
        .source = std::make_shared<OocAdaptiveHashProbeSource>(
            join_ctx, std::make_shared<RowVectorSource>(probe_rows),
            std::vector<std::shared_ptr<PipelineOperator>>{}),
        .operators = {},
        .sink = nullptr,
        .output_binding = nullptr,
    });
    PipelineExecutor exec(nullptr, std::move(g));
    std::vector<Row> out = DrainExecutor(&exec);
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
    if (spill_bytes_out != nullptr) {
      *spill_bytes_out = exec.Metrics().ooc.spill_bytes;
    }
    if (hybrid_p0_out != nullptr) {
      *hybrid_p0_out =
          join_ctx->used_hybrid_p0 && !join_ctx->hybrid_p0_resident;
    }
    std::sort(out.begin(), out.end(), [](const Row& a, const Row& b) {
      for (size_t c = 0; c < a.Count() && c < b.Count(); ++c) {
        const int cmp = CompareForOrderBy(a[c], b[c]);
        if (cmp != 0) {
          return cmp < 0;
        }
      }
      return a.Count() < b.Count();
    });
    return out;
  };

  uint64_t hybrid_spill = 0;
  uint64_t grace_spill = 0;
  bool p0_resident = false;
  for (const JoinKind kind :
       {JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kRightOuter,
        JoinKind::kFullOuter, JoinKind::kSemi, JoinKind::kAnti}) {
    uint64_t hs = 0;
    uint64_t gs = 0;
    bool p0 = false;
    const std::vector<Row> hybrid_rows = run_join(kind, false, &hs, &p0);
    const std::vector<Row> grace_rows = run_join(kind, true, &gs, nullptr);
    EXPECT_EQ(hybrid_rows, grace_rows) << "kind=" << static_cast<int>(kind);
    if (kind == JoinKind::kInner) {
      hybrid_spill = hs;
      grace_spill = gs;
      p0_resident = p0;
    }
  }

  EXPECT_TRUE(p0_resident);
  EXPECT_LT(hybrid_spill, grace_spill);
}

TEST(PipelineP3bTest, CrossJoinBlockNestedLoopBoundsSpilledRightResets) {
  TestKnobsGuard guard(128ULL << 10, /*always_spill=*/true);
  const Schema ls("l", {Column("lid", ValueType::kInt64)});
  const Schema rs("r", {Column("rid", ValueType::kInt64)});
  const Schema out("j", {Column("lid", ValueType::kInt64),
                         Column("rid", ValueType::kInt64)});

  std::vector<Row> left_rows;
  left_rows.reserve(120);
  for (int64_t i = 0; i < 120; ++i) {
    left_rows.push_back(Row({Value(i)}));
  }
  std::vector<Row> right_rows;
  right_rows.reserve(150);
  for (int64_t i = 50; i < 200; ++i) {
    right_rows.push_back(Row({Value(i)}));
  }

  auto ctx = std::make_shared<OocCrossJoinContext>();
  ctx->kind = JoinKind::kFullOuter;
  ctx->left_width = 1;
  ctx->right_width = 1;
  ctx->left_schema = ls;
  ctx->right_schema = rs;
  ctx->combined_schema = ls + rs;
  ctx->output_schema = out;
  ctx->budget_bytes = 128ULL << 10;
  ctx->residual = BinaryExpressionExp(
      ColumnValueExp("lid"), BinaryOperation::kEquals, ColumnValueExp("rid"));

  auto probe_src = std::make_shared<OocCrossJoinProbeSource>(
      ctx, OocSetOpInputStream{
               .source = std::make_shared<RowVectorSource>(left_rows),
               .operators = {},
               .schema = ls});
  auto build_done = std::make_shared<DeferredPipelineSource>("CrossBuildDone");
  PipelineGraph g;
  g.output_schema = out;
  g.stages.push_back(PipelineStage{
      .id = 0,
      .name = "Build",
      .source = std::make_shared<RowVectorSource>(right_rows),
      .operators = {},
      .sink = std::make_shared<OocCrossJoinBuildSink>(ctx),
      .output_binding = build_done,
  });
  g.stages.push_back(PipelineStage{
      .id = 1,
      .name = "Probe",
      .source = probe_src,
      .operators = {},
      .sink = nullptr,
      .output_binding = nullptr,
  });
  PipelineExecutor exec(nullptr, std::move(g));
  const std::vector<Row> rows = DrainExecutor(&exec);

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  // 50 left-only (0..49) + 70 matched (50..119) + 80 right-only (120..199) =
  // 200.
  EXPECT_EQ(rows.size(), 200U);
  // True Block Nested Loop resets right_store once per left block (<= 4),
  // NOT once per left row (120).
  EXPECT_GE(probe_src->SpilledRightResetsForTest(), 1U);
  EXPECT_LE(probe_src->SpilledRightResetsForTest(), 4U);
}

TEST(PipelineP3bTest, WindowSinkStreamingVarianceAndSequentialIndexedSpill) {
  const std::string db_name = "p2_win_stat_" + RandomString();
  auto db = Database::Create(db_name).MoveValue();
  SqlEngine engine(*db);
  {
    auto ctx = db->BeginContext();
    auto r0 = engine.Execute(ctx, "CREATE TABLE ws (k INT64, x DOUBLE);");
    ASSERT_TRUE(r0.HasValue());
    (void)r0.Value().Drain();
    for (int base = 0; base < 1500; base += 300) {
      std::string ins = "INSERT INTO ws VALUES ";
      for (int i = 0; i < 300; ++i) {
        if (i > 0) {
          ins += ',';
        }
        const int id = base + i;
        ins += "(" + std::to_string(id) + ", " +
               std::to_string(static_cast<double>((id % 50) + 1) * 1.5) + ")";
      }
      ins += ";";
      auto ri = engine.Execute(ctx, ins);
      ASSERT_TRUE(ri.HasValue());
      (void)ri.Value().Drain();
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  const std::string sql =
      "SELECT k, "
      "VAR_POP(x) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND "
      "CURRENT ROW), "
      "STDDEV_SAMP(x) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND "
      "CURRENT ROW), "
      "NTH_VALUE(x, 2) OVER (ORDER BY k ROWS BETWEEN 2 PRECEDING AND "
      "CURRENT ROW) "
      "FROM ws ORDER BY k;";

  std::vector<Row> normal_rows;
  {
    auto ro = db->BeginReadOnlyContext();
    auto r = engine.Execute(ro, sql);
    ASSERT_TRUE(r.HasValue()) << engine.LastError();
    normal_rows = r.Value().Collect();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
    EXPECT_EQ(ro.Abort(), Status::kSuccess);
  }

  std::vector<Row> spilled_rows;
  {
    TestKnobsGuard knobs(32ULL << 10, /*always_spill=*/true);
    auto ro = db->BeginReadOnlyContext();
    auto r = engine.Execute(ro, sql);
    ASSERT_TRUE(r.HasValue()) << engine.LastError();
    spilled_rows = r.Value().Collect();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
    EXPECT_EQ(ro.Abort(), Status::kSuccess);
  }

  ASSERT_EQ(normal_rows.size(), 1500U);
  ASSERT_EQ(spilled_rows.size(), 1500U);
  for (size_t i = 0; i < normal_rows.size(); ++i) {
    EXPECT_EQ(spilled_rows[i][0], normal_rows[i][0]);
    if (normal_rows[i][1].IsNull()) {
      EXPECT_TRUE(spilled_rows[i][1].IsNull());
    } else {
      EXPECT_NEAR(spilled_rows[i][1].AsDouble(), normal_rows[i][1].AsDouble(),
                  1e-9);
    }
    if (normal_rows[i][2].IsNull()) {
      EXPECT_TRUE(spilled_rows[i][2].IsNull());
    } else {
      EXPECT_NEAR(spilled_rows[i][2].AsDouble(), normal_rows[i][2].AsDouble(),
                  1e-9);
    }
    EXPECT_EQ(spilled_rows[i][3], normal_rows[i][3]);
  }
  db->DeleteAll();
}

TEST(PipelineP3bTest, ParallelTableScanRowFilterTypedBatchParity) {
  const std::string db_name = "p3_scan_filt_" + RandomString();
  auto db = Database::Create(db_name).MoveValue();
  SqlEngine engine(*db);
  std::vector<std::pair<int64_t, int64_t>> expected;
  {
    auto ctx = db->BeginContext();
    auto r0 =
        engine.Execute(ctx, "CREATE TABLE sf (k INT64, v INT64, s VARCHAR);");
    ASSERT_TRUE(r0.HasValue());
    (void)r0.Value().Drain();
    for (int base = 0; base < 2400; base += 300) {
      std::string ins = "INSERT INTO sf VALUES ";
      for (int i = 0; i < 300; ++i) {
        if (i > 0) {
          ins += ',';
        }
        const int id = base + i;
        if (id % 11 == 0) {
          ins += "(" + std::to_string(id) + ", NULL, 'n')";
        } else {
          const int64_t v = (id * 5) + 3;
          ins += "(" + std::to_string(id) + ", " + std::to_string(v) + ", 'r" +
                 std::to_string(id % 7) + "')";
          if (id > 100 && (v % 3) == 0) {
            expected.emplace_back(id, v);
          }
        }
      }
      ins += ";";
      auto ri = engine.Execute(ctx, ins);
      ASSERT_TRUE(ri.HasValue());
      (void)ri.Value().Drain();
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  std::vector<Row> rows;
  {
    auto ro = db->BeginReadOnlyContext();
    auto r = engine.Execute(
        ro, "SELECT k, v FROM sf WHERE k > 100 AND MOD(v, 3) = 0 ORDER BY k;");
    ASSERT_TRUE(r.HasValue()) << engine.LastError();
    rows = r.Value().Collect();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
    EXPECT_EQ(ro.Abort(), Status::kSuccess);
  }

  ASSERT_EQ(rows.size(), expected.size());
  for (size_t i = 0; i < rows.size(); ++i) {
    EXPECT_EQ(rows[i][0].value.int_value, expected[i].first);
    EXPECT_EQ(rows[i][1].value.int_value, expected[i].second);
  }
  db->DeleteAll();
}

TEST(PipelineP3bTest, NumericJoinKeysPreserveExactScaleAcrossSpill) {
  const Schema left("l", {Column("lk", ValueType::kNumeric)});
  const Schema right("r", {Column("rk", ValueType::kNumeric)});
  const auto key = [](int64_t value, uint8_t scale) {
    return Value::Numeric(Numeric128::FromInt64(value, scale));
  };
  constexpr int64_t large = 9007199254740993LL;
  DataChunk l(left, 4), r(right, 2);
  l.Append(Row({key(large, 9)}));
  l.Append(Row({key(large, 2)}));
  l.Append(Row({key(large - 1, 0)}));
  l.Append(Row({Value()}));
  r.Append(Row({key(large, 0)}));
  r.Append(Row({Value()}));
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("numeric_join_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ro = db->BeginReadOnlyContext();

  for (bool build_left : {false, true})
    for (bool spill : {false, true}) {
      OocHashJoinSpec spec;
      spec.left_cols = spec.right_cols = {0};
      spec.left_schema = left;
      spec.right_schema = right;
      spec.build_left = build_left;
      auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
      PipelineContext ctx(&ro, QueryMemoryGrant(), 2);
      OocHashBuildSink sink(jc, "Build");
      ASSERT_SUCCESS(sink.Init(&ctx, 2));
      ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, build_left ? l : r));
      if (spill) ASSERT_SUCCESS(sink.OnSpillRequested(&ctx, 0));
      ASSERT_SUCCESS(sink.Combine(&ctx));
      ASSERT_TRUE(sink.Finalize(&ctx).HasValue());
      EXPECT_EQ(jc->spilled, spill);
      if (!spill) EXPECT_TRUE(jc->build_tuples.has_value());
      auto input =
          MakeTestTileSource(std::vector<DataChunk>{build_left ? r : l});
      OocAdaptiveHashProbeSource source(jc, input, {}, "Probe");
      ASSERT_SUCCESS(source.Open(&ctx));
      DataChunk output;
      size_t matches = 0;
      for (;;) {
        ASSIGN_OR_ASSERT_FAIL(bool, more,
                              TestNextChunk(source, &ctx, &output, 1));
        if (!more) break;
        for (size_t i = 0; i < output.Size(); ++i) {
          const auto row = output.RowAt(i);
          EXPECT_EQ(row[0], key(large, 9));
          EXPECT_EQ(row[1], key(large, 0));
          ++matches;
        }
      }

      EXPECT_EQ(matches, 2U);
    }
  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3bTest, TupleProbePreservesCollatedPayloadAndSelection) {
  const Schema build_schema(
      "b", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
  const Schema probe_schema(
      "p", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64),
            Column("v", ValueType::kVarChar)});
  for (auto kind : {JoinKind::kInner, JoinKind::kAnti}) {
    OocHashJoinSpec spec;
    spec.kind = kind;
    spec.build_left = false;
    spec.right_schema = build_schema;
    spec.left_schema = probe_schema;
    spec.left_cols = spec.right_cols = {0, 1};
    auto jc = std::make_shared<OocHashJoinContext>(spec);
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    OocHashBuildSink build(jc);
    DataChunk rows(build_schema), keys(probe_schema);
    rows.Append(Row({Value(1), Value(2)}));
    keys.Append(Row({Value(1), Value(2), Value("match").WithCollation(2)}));
    keys.Append(Row({Value(1), Value(3), Value("miss").WithCollation(2)}));
    keys.Append(Row({Value(0), Value(0), Value("unselected")}));
    keys.SetSelection(std::array<uint32_t, 4>{1, 0, 0, 1});
    auto input = MakeTestTileSource(std::vector<DataChunk>{keys});
    OocAdaptiveHashProbeSource source(jc, input, {});

    ASSERT_SUCCESS(build.Init(&ctx, 1));
    ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, rows));
    ASSERT_TRUE(build.Finalize(&ctx).HasValue());
    ASSERT_TRUE(jc->tuple_index_ready);
    ASSERT_TRUE(jc->build_rows.empty());
    ASSERT_SUCCESS(source.Open(&ctx));
    DataChunk out;
    size_t seen = 0;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(source, &ctx, &out, 1));
      if (!more) break;
      ASSERT_EQ(out.Size(), 1U);
      const auto row = out.RowAt(0);
      EXPECT_EQ(row[2].Collation(), 2U);
      EXPECT_EQ(
          row[2],
          Value(kind == JoinKind::kInner ? "match" : "miss").WithCollation(2));
      ++seen;
    }

    EXPECT_EQ(seen, 2U);
  }
}

TEST(PipelineP3bTest, TupleResidualFiltersPairsBeforeProjectionAndAfterSpill) {
  const Schema left(
      "l", {Column("lk", ValueType::kVarChar), Column("lv", ValueType::kInt64),
            Column("payload", ValueType::kInt64)});
  const Schema right("r", {Column("rk", ValueType::kVarChar),
                           Column("rv", ValueType::kInt64)});
  DataChunk l(left, 5), r(right, 4);
  l.Append(Row({Value("a"), Value(3), Value(5)}));
  l.Append(Row({Value("a"), Value(3), Value(7)}));
  l.Append(Row({Value("a"), Value(), Value(11)}));
  l.Append(Row({Value("b"), Value(3), Value(13)}));
  r.Append(Row({Value("a"), Value(2)}));
  r.Append(Row({Value("a"), Value(1)}));
  r.Append(Row({Value("a"), Value()}));
  r.Append(Row({Value("x"), Value(std::numeric_limits<int64_t>::max())}));
  auto predicate = BinaryExpressionExp(
      ColumnValueExp("lv"), BinaryOperation::kEquals,
      BinaryExpressionExp(ColumnValueExp("rv"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(1))));
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("tuple_pred_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ro = db->BeginReadOnlyContext();

  // A bare column uses the shared scalar fallback. Its single input must be
  // rebound to slot zero even when the build and probe sides swap.
  for (bool bare_column : {false, true}) {
    const auto condition = bare_column ? ColumnValueExp("rv") : predicate;
    const std::vector<int64_t> expected =
        bare_column ? std::vector<int64_t>{5, 5, 7, 7, 11, 11}
                    : std::vector<int64_t>{5, 7};
    for (bool build_left : {false, true})
      for (bool spill : {false, true}) {
        OocHashJoinSpec spec;
        spec.left_cols = spec.right_cols = {0};
        spec.left_schema = left;
        spec.right_schema = right;
        spec.build_left = build_left;
        auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
        ASSERT_TRUE(jc->TryBindTupleResidual(condition, left + right));
        PipelineContext ctx(&ro, QueryMemoryGrant(), 2);
        OocHashBuildSink sink(jc, "Build");
        ASSERT_SUCCESS(sink.Init(&ctx, 2));
        ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, build_left ? l : r));
        if (spill) ASSERT_SUCCESS(sink.OnSpillRequested(&ctx, 0));
        ASSERT_SUCCESS(sink.Combine(&ctx));
        ASSERT_TRUE(sink.Finalize(&ctx).HasValue());
        auto input =
            MakeTestTileSource(std::vector<DataChunk>{build_left ? r : l});
        OocAdaptiveHashProbeSource source(jc, input, {}, "Probe");
        ASSERT_TRUE(source.BindOutputColumns({2}, 5));
        ASSERT_SUCCESS(source.Open(&ctx));
        DataChunk output;
        std::vector<int64_t> values;
        for (;;) {
          ASSIGN_OR_ASSERT_FAIL(bool, more,
                                TestNextChunk(source, &ctx, &output, 1));
          if (!more) break;
          ASSERT_EQ(output.ColumnCount(), 1U);
          for (size_t i = 0; i < output.Size(); ++i)
            values.push_back(output.RowAt(i)[0].AsInt64());
        }

        EXPECT_EQ(jc->spilled, spill);
        std::ranges::sort(values);
        EXPECT_EQ(values, expected);
      }
  }
}

TEST(PipelineP3bTest, ResidualProbeKeepsColumnarBuildAcrossChainSplits) {
  const Schema build(
      "b", {Column("bk", ValueType::kInt64), Column("bv", ValueType::kInt64)});
  const Schema probe(
      "p", {Column("pk", ValueType::kInt64), Column("pv", ValueType::kInt64)});
  DataChunk candidates(build, 6);
  for (int64_t value : {1, 2, 3, 4}) {
    candidates.Append(Row({Value(int64_t{10}), Value(value)}));
  }
  candidates.Append(Row({Value(int64_t{10}), Value()}));
  candidates.Append(Row({Value(), Value(int64_t{5})}));
  DataChunk keys(probe, 3);
  keys.Append(Row({Value(int64_t{10}), Value(int64_t{2})}));
  keys.Append(Row({Value(int64_t{10}), Value(int64_t{4})}));
  keys.Append(Row({Value(), Value(int64_t{1})}));

  for (const auto kind : {JoinKind::kInner, JoinKind::kSemi}) {
    OocHashJoinSpec spec;
    spec.kind = kind;
    spec.build_left = kind == JoinKind::kInner;
    spec.left_schema = spec.build_left ? build : probe;
    spec.right_schema = spec.build_left ? probe : build;
    spec.left_cols = spec.right_cols = {0};
    spec.residual_schema = spec.left_schema + spec.right_schema;
    spec.residual_predicate =
        BinaryExpressionExp(ColumnValueExp("bv"), BinaryOperation::kGreaterThan,
                            ColumnValueExp("pv"));
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    OocHashBuildSink sink(jc, "Build");
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    ASSERT_SUCCESS(sink.Init(&ctx, 2));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, candidates));
    ASSERT_TRUE(sink.Finalize(&ctx).HasValue());
    ASSERT_TRUE(jc->build_tile.has_value());
    auto input = MakeTestTileSource(std::vector<DataChunk>{keys});
    OocAdaptiveHashProbeSource source(jc, input, {}, "Probe");
    ASSERT_SUCCESS(source.Open(&ctx));
    std::vector<int64_t> values;

    DataChunk output;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, more,
                            TestNextChunk(source, &ctx, &output, 1));
      if (!more) break;
      ASSERT_EQ(output.Size(), 1U);
      EXPECT_TRUE(jc->build_rows.empty());
      values.push_back(output.RowAt(0)[1].value.int_value);
    }

    EXPECT_EQ(values, kind == JoinKind::kInner ? (std::vector<int64_t>{3, 4})
                                               : (std::vector<int64_t>{2}));
  }
}

TEST(PipelineP3bTest, VectorizedInt64HashProbeInnerSemiAndBuildLeftParity) {
  Schema build_schema("b", {Column("bk", ValueType::kInt64),
                            Column("bval", ValueType::kVarChar)});
  Schema probe_schema("p", {Column("pk", ValueType::kInt64),
                            Column("pval", ValueType::kInt64)});

  std::vector<Row> build_rows;
  build_rows.emplace_back(std::vector<Value>{Value(int64_t{10}), Value("b1")});
  build_rows.emplace_back(std::vector<Value>{Value(int64_t{10}), Value("b2")});
  build_rows.emplace_back(std::vector<Value>{Value(int64_t{10}), Value("b3")});
  build_rows.emplace_back(std::vector<Value>{Value(int64_t{10}), Value("b4")});
  build_rows.emplace_back(std::vector<Value>{Value(int64_t{20}), Value("b5")});
  build_rows.emplace_back(std::vector<Value>{Value(), Value("bnull")});

  std::vector<DataChunk> probe_chunks;
  for (int c = 0; c < 4; ++c) {
    DataChunk ch(probe_schema, 16);
    if (c == 0) {
      ch.Append(Row({Value(int64_t{10}), Value(int64_t{1})}));
      ch.Append(Row({Value(), Value(int64_t{2})}));
      ch.Append(Row({Value(int64_t{99}), Value(int64_t{3})}));
    } else if (c == 1) {
      ch.Append(Row({Value(int64_t{20}), Value(int64_t{4})}));
      ch.Append(Row({Value(int64_t{10}), Value(int64_t{5})}));
    } else {
      ch.Append(Row({Value(int64_t{10}), Value(int64_t{6 + c})}));
      ch.Append(Row({Value(int64_t{30}), Value(int64_t{9 + c})}));
    }
    probe_chunks.push_back(std::move(ch));
  }

  auto run_join = [&](JoinKind kind, bool build_left, bool parallel_pull,
                      size_t max_rows) -> std::vector<Row> {
    OocHashJoinSpec spec;
    spec.kind = kind;
    spec.build_left = build_left;
    spec.left_schema = build_left ? build_schema : probe_schema;
    spec.right_schema = build_left ? probe_schema : build_schema;
    spec.left_cols = {0};
    spec.right_cols = {0};
    auto join_ctx = std::make_shared<OocHashJoinContext>(std::move(spec));
    auto build_sink =
        std::make_shared<OocHashBuildSink>(join_ctx, "VecProbeBuild");
    PipelineContext pctx(nullptr, QueryMemoryGrant{});
    EXPECT_EQ(build_sink->Init(&pctx, 1), Status::kSuccess);
    DataChunk bchunk(build_schema, build_rows.size());
    for (const Row& br : build_rows) {
      bchunk.Append(br);
    }
    EXPECT_EQ(TestConsumeChunk(*build_sink, &pctx, 0, bchunk),
              Status::kSuccess);
    EXPECT_TRUE(build_sink->Finalize(&pctx).HasValue());
    EXPECT_TRUE(join_ctx->build_tile.has_value());
    const bool native =
        join_ctx->key_mode == PipelineJoinHashIndex::KeyMode::kInt64;

    auto probe_src = MakeTestTileSource(probe_chunks);
    OocAdaptiveHashProbeSource join_src(join_ctx, std::move(probe_src), {},
                                        "VecProbeSource");
    std::vector<Row> out;
    if (parallel_pull) {
      EXPECT_TRUE(join_src.SupportsParallelPull());
      EXPECT_EQ(join_src.OpenParallel(&pctx, 3), Status::kSuccess);
      for (size_t w = 0; w < 3; ++w) {
        DataChunk ch;
        while (true) {
          auto has = TestNextChunkParallel(join_src, &pctx, w, &ch, max_rows);
          EXPECT_TRUE(has.HasValue());
          if (!has.Value()) {
            break;
          }
          for (size_t i = 0; i < ch.Size(); ++i) {
            out.push_back(ch.RowAt(i));
          }
        }
      }
    } else {
      EXPECT_EQ(join_src.Open(&pctx), Status::kSuccess);
      DataChunk ch;
      while (true) {
        auto has = TestNextChunk(join_src, &pctx, &ch, max_rows);
        EXPECT_TRUE(has.HasValue());
        if (!has.Value()) {
          break;
        }
        for (size_t i = 0; i < ch.Size(); ++i) {
          out.push_back(ch.RowAt(i));
        }
      }
    }
    if (kind == JoinKind::kInner && max_rows != 1) {
      std::ostringstream first, second;
      join_src.DumpExplain(first, 0);
      join_src.DumpExplain(second, 0);
      EXPECT_EQ(first.str(), second.str());
      EXPECT_EQ(first.str().find("jit_probe_batches=") != std::string::npos,
                native);
      EXPECT_NE(first.str().find("actual_probe_rows=9 join_matches=17"),
                std::string::npos)
          << first.str();
    } else if (native && max_rows == 1) {
      // One matched row, then three pulls only draining its duplicate
      // chain, then a NULL-only chunk. No other window needs a lookup.
      std::ostringstream dump;
      join_src.DumpExplain(dump, 0);
      EXPECT_NE(dump.str().find("jit_probe_batches=1\n"), std::string::npos)
          << dump.str();
    }
    return out;
  };

  auto sort_rows = [](std::vector<Row>& rows) {
    std::sort(rows.begin(), rows.end(), [](const Row& a, const Row& b) {
      for (size_t i = 0; i < std::min(a.Count(), b.Count()); ++i) {
        if (a[i] != b[i]) {
          return a[i] < b[i];
        }
      }
      return a.Count() < b.Count();
    });
  };

  // kInner build_left=false with max_rows=3 forces mid-chain splits on k=10.
  auto inner_serial = run_join(JoinKind::kInner, false, false, 3);
  auto inner_par = run_join(JoinKind::kInner, false, true, 3);
  sort_rows(inner_serial);
  sort_rows(inner_par);
  ASSERT_EQ(inner_serial.size(), 17U);
  EXPECT_EQ(inner_par, inner_serial);

  auto left_build = run_join(JoinKind::kInner, true, true, 3);
  sort_rows(left_build);
  ASSERT_EQ(left_build.size(), 17U);

  auto semi_par = run_join(JoinKind::kSemi, false, true, 2);
  sort_rows(semi_par);
  ASSERT_EQ(semi_par.size(), 5U);

  probe_chunks.clear();
  probe_chunks.emplace_back(probe_schema).Append(Row({Value(10), Value(1)}));
  probe_chunks.emplace_back(probe_schema).Append(Row({Value(), Value(2)}));
  EXPECT_EQ(run_join(JoinKind::kInner, false, false, 1).size(), 4U);
}

TEST(PipelineP3bTest, CompactMultiKeyGroupAggBytecodeChildAndSpillParity) {
  Schema in_schema(
      "in", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64),
             Column("x", ValueType::kInt64), Column("y", ValueType::kInt64),
             Column("d", ValueType::kDouble)});
  Schema out_schema(
      "out",
      {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64),
       Column("cnt", ValueType::kInt64), Column("cx", ValueType::kInt64),
       Column("sum_xy", ValueType::kInt64), Column("avg_d", ValueType::kDouble),
       Column("min_x", ValueType::kInt64), Column("max_y", ValueType::kInt64)});

  std::vector<Expression> group_keys = {
      ColumnValueExp(ColumnName("k1")),
      ColumnValueExp(ColumnName("k2")),
  };
  Expression sum_child = std::make_shared<BinaryExpression>(
      ColumnValueExp(ColumnName("x")), BinaryOperation::kAdd,
      ColumnValueExp(ColumnName("y")));
  std::vector<Expression> agg_exprs = {
      std::make_shared<AggregateExpression>(AggregationType::kCount,
                                            ColumnValueExp(ColumnName("*"))),
      std::make_shared<AggregateExpression>(AggregationType::kCount,
                                            ColumnValueExp(ColumnName("x"))),
      std::make_shared<AggregateExpression>(AggregationType::kSum,
                                            std::move(sum_child)),
      std::make_shared<AggregateExpression>(AggregationType::kAvg,
                                            ColumnValueExp(ColumnName("d"))),
      std::make_shared<AggregateExpression>(AggregationType::kMin,
                                            ColumnValueExp(ColumnName("x"))),
      std::make_shared<AggregateExpression>(AggregationType::kMax,
                                            ColumnValueExp(ColumnName("y"))),
  };

  std::vector<Row> input_rows;
  input_rows.reserve(4000);
  for (int i = 0; i < 4000; ++i) {
    Value k1 = (i % 25 == 0) ? Value() : Value(static_cast<int64_t>(i % 19));
    Value k2 = (i % 17 == 0) ? Value() : Value(static_cast<int64_t>(i % 23));
    Value x = (i % 13 == 0) ? Value() : Value(static_cast<int64_t>(i - 500));
    Value y = Value(static_cast<int64_t>((i * 7) % 100));
    Value d = (i % 9 == 0) ? Value() : Value(static_cast<double>(i) * 0.25);
    input_rows.emplace_back(std::vector<Value>{k1, k2, x, y, d});
  }

  auto run_agg = [&](bool force_spill) -> std::vector<Row> {
    std::optional<TestKnobsGuard> knobs;
    if (force_spill) {
      knobs.emplace(16ULL << 10, /*always_spill=*/true);
    }
    auto sink = std::make_shared<OocGroupAggSink>(
        in_schema, group_keys, agg_exprs, out_schema, "CompactMultiKeyTest");
    Status st = Status::kSuccess;
    std::vector<Row> out =
        ExecuteSink(out_schema, input_rows, std::move(sink), &st);
    EXPECT_EQ(st, Status::kSuccess);
    std::sort(out.begin(), out.end(), [](const Row& a, const Row& b) {
      for (size_t i = 0; i < 2; ++i) {
        if (a[i].IsNull() != b[i].IsNull()) {
          return a[i].IsNull();
        }
        if (!a[i].IsNull() && a[i] != b[i]) {
          return a[i] < b[i];
        }
      }
      return false;
    });
    return out;
  };

  std::vector<Row> resident = run_agg(false);
  std::vector<Row> spilled = run_agg(true);

  ASSERT_FALSE(resident.empty());
  ASSERT_EQ(resident.size(), spilled.size());
  for (size_t i = 0; i < resident.size(); ++i) {
    EXPECT_TRUE(RowsApproxEqual(resident[i], spilled[i])) << "row " << i;
  }
}

TEST(PipelineP3bTest, CompactGroupAggSumInt64OverflowRaisesIsInfinity) {
  Schema in_schema(
      "in", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  Schema out_schema(
      "out", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64)});
  std::vector<Expression> group_keys = {ColumnValueExp(ColumnName("k"))};
  std::vector<Expression> agg_exprs = {std::make_shared<AggregateExpression>(
      AggregationType::kSum, ColumnValueExp(ColumnName("v")))};

  std::vector<Row> input_rows;
  input_rows.reserve(6000);
  for (int i = 0; i < 6000; ++i) {
    input_rows.emplace_back(std::vector<Value>{
        Value(int64_t{7}),
        Value(i % 2 == 0 ? std::numeric_limits<int64_t>::max() : int64_t{1})});
  }

  auto sink = std::make_shared<OocGroupAggSink>(
      in_schema, group_keys, agg_exprs, out_schema, "CompactOverflowTest");
  Status st = Status::kSuccess;
  (void)ExecuteSink(out_schema, std::move(input_rows), std::move(sink), &st);

  EXPECT_EQ(st, Status::kIsInfinity);
}

TEST(PipelineP3bTest, GraceRootUsesEstimatedBytesAndReloadShares) {
  constexpr size_t mib = size_t{1} << 20;
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  auto check = [&](size_t estimate, size_t workers, uint32_t expected_bits) {
    SCOPED_TRACE(testing::Message() << estimate << "/" << workers);
    OocHashJoinSpec spec;
    spec.left_schema = spec.right_schema =
        Schema("t", {Column("k", ValueType::kInt64)});
    spec.left_cols = spec.right_cols = {0};
    spec.estimated_build_bytes = estimate;
    auto join = std::make_shared<OocHashJoinContext>(std::move(spec));
    join->planned_budget_bytes = 8 * mib;
    OocHashBuildSink sink(join);

    ASSERT_SUCCESS(sink.Init(&ctx, workers));

    EXPECT_EQ(join->root_fanout_bits, expected_bits);
    EXPECT_LE(
        workers * (size_t{1} << join->root_fanout_bits) * join->io_buf_bytes,
        4 * mib);
  };

  check(0, 1, 6);
  check(32 * mib, 1, 3);
  check(32 * mib + 1, 1, 4);
  check(8 * mib, 2, 3);
  check(8 * mib + 1, 2, 4);
  check(8 * mib, 8, 5);
  check(1, 16, 4);
  check(SIZE_MAX, 8, 6);
}

TEST(PipelineP3bTest, OocHashBuildSinkSizesRootFanoutByPerWorkerBudget) {
  auto make_ctx = [](size_t planned_budget_bytes) {
    OocHashJoinSpec spec;
    spec.left_schema = Schema("l", {Column("k", ValueType::kInt64)});
    spec.right_schema = Schema("r", {Column("k", ValueType::kInt64)});
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.kind = JoinKind::kInner;
    auto ctx = std::make_shared<OocHashJoinContext>(std::move(spec));
    ctx->planned_budget_bytes = planned_budget_bytes;
    return ctx;
  };
  auto serial_ctx = make_ctx(size_t{2} << 20);
  auto parallel_ctx = make_ctx(size_t{2} << 20);
  auto wide_ctx = make_ctx(size_t{8} << 20);
  auto tiny_ctx = make_ctx(size_t{64} << 10);
  auto unlimited_ctx = make_ctx(0);
  OocHashBuildSink serial_sink(serial_ctx, "SerialBuild");
  OocHashBuildSink parallel_sink(parallel_ctx, "ParallelBuild");
  OocHashBuildSink wide_sink(wide_ctx, "WideBuild");
  OocHashBuildSink tiny_sink(tiny_ctx, "TinyBuild");
  OocHashBuildSink unlimited_sink(unlimited_ctx, "UnlimitedBuild");
  PipelineContext pctx(nullptr, QueryMemoryGrant{});

  ASSERT_EQ(serial_sink.Init(&pctx, 1), Status::kSuccess);
  ASSERT_EQ(parallel_sink.Init(&pctx, 8), Status::kSuccess);
  ASSERT_EQ(wide_sink.Init(&pctx, 32), Status::kSuccess);
  ASSERT_EQ(tiny_sink.Init(&pctx, 8), Status::kSuccess);
  ASSERT_EQ(unlimited_sink.Init(&pctx, 8), Status::kSuccess);

  EXPECT_EQ(serial_ctx->root_fanout_bits, 5U);
  EXPECT_EQ(serial_ctx->io_buf_bytes, 32ULL << 10);
  EXPECT_EQ(serial_ctx->serial_io_buf_bytes, 32ULL << 10);
  EXPECT_EQ(parallel_ctx->root_fanout_bits, 5U);
  EXPECT_EQ(parallel_ctx->io_buf_bytes, 4ULL << 10);
  EXPECT_EQ(parallel_ctx->serial_io_buf_bytes, 32ULL << 10);
  EXPECT_LE(8ULL * (size_t{1} << parallel_ctx->root_fanout_bits) *
                parallel_ctx->io_buf_bytes,
            (size_t{2} << 20) / 2);
  EXPECT_EQ(wide_ctx->root_fanout_bits, 6U);
  EXPECT_EQ(wide_ctx->io_buf_bytes, 2ULL << 10);
  EXPECT_EQ(wide_ctx->serial_io_buf_bytes, 32ULL << 10);
  EXPECT_LE(32ULL * (size_t{1} << wide_ctx->root_fanout_bits) *
                wide_ctx->io_buf_bytes,
            (size_t{8} << 20) / 2);
  EXPECT_EQ(tiny_ctx->root_fanout_bits, 2U);
  EXPECT_EQ(tiny_ctx->io_buf_bytes, 2ULL << 10);
  EXPECT_EQ(tiny_ctx->serial_io_buf_bytes, 8ULL << 10);
  EXPECT_EQ(unlimited_ctx->root_fanout_bits, 6U);
  EXPECT_EQ(unlimited_ctx->io_buf_bytes, 32ULL << 10);
  EXPECT_EQ(unlimited_ctx->serial_io_buf_bytes, 32ULL << 10);
}

TEST(PipelineP3bTest, OocHashBuildSinkFinalizeHonorsCancellation) {
  const std::string db_name = "pipe04_hj_cancel_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  auto ro = db->BeginReadOnlyContext();
  Schema schema("t", {Column("k", ValueType::kInt64)});
  OocHashJoinSpec spec;
  spec.left_schema = schema;
  spec.right_schema = schema;
  spec.left_cols = {0};
  spec.right_cols = {0};
  spec.kind = JoinKind::kInner;
  auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
  jctx->planned_budget_bytes = size_t{16} << 20;
  OocHashBuildSink build_sink(jctx, "CancelBuild");
  PipelineContext pctx(&ro, QueryMemoryGrant{}, 1, {});
  ASSERT_EQ(build_sink.Init(&pctx, 1), Status::kSuccess);
  DataChunk chunk(schema, 1050);
  for (int64_t i = 0; i < 1050; ++i) {
    chunk.Append(Row({Value(i)}));
  }
  ASSERT_EQ(TestConsumeChunk(build_sink, &pctx, 0, chunk), Status::kSuccess);

  Status finalize_status;
  {
    Transaction::ScopedThreadStatementDeadline expired_deadline(1);
    auto out = build_sink.Finalize(&pctx);
    finalize_status = out.GetStatus();
  }

  EXPECT_EQ(finalize_status.GetCode(), StatusCode::kQueryCanceled);
  EXPECT_FALSE(jctx->finalized);
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(PipelineP3bTest, OocWindowSinkArrayAggInfersBytesAndStructElementTypes) {
  const std::string prefix = "ooc18_win_arr_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  auto reader = db->BeginReadOnlyContext();
  const Schema input_schema(
      "t", {Column("k", ValueType::kInt64), Column("pad", ValueType::kVarChar),
            Column("b", ValueType::kBytes), Column("s", ValueType::kStruct)});
  const std::string pad(1024, 'p');
  std::vector<Row> inputs;
  inputs.reserve(32);
  for (int64_t i = 0; i < 32; ++i) {
    inputs.push_back(Row({
        Value(i),
        Value(std::string(pad)),
        Value::Bytes("ab"),
        Value::Struct({{"x", Value(i)}}),
    }));
  }
  const std::vector<WindowOrderTerm> order{{.expression = ColumnValueExp("k"),
                                            .ascending = true,
                                            .nulls_first = std::nullopt}};
  const WindowFrameBound start{
      .type = WindowFrameBoundType::kUnboundedPreceding, .offset = nullptr};
  const WindowFrameBound end{.type = WindowFrameBoundType::kCurrentRow,
                             .offset = nullptr};
  const std::vector<NamedExpression> outputs{
      {"arr_b", MakeWindowCall("ARRAY_AGG", {ColumnValueExp("b")}, order,
                               WindowFrameUnit::kRows, start, end, true)},
      {"arr_s", MakeWindowCall("ARRAY_AGG", {ColumnValueExp("s")}, order,
                               WindowFrameUnit::kRows, start, end, true)},
  };
  const Schema output_schema =
      input_schema + Schema("w", {Column("arr_b", ValueType::kArray),
                                  Column("arr_s", ValueType::kArray)});
  const TestKnobsGuard budget(16ULL << 10, true);
  auto sink = std::make_shared<OocWindowSink>(
      input_schema, output_schema, outputs, /*preserve_input_order=*/false,
      /*spill_capable=*/true, 16ULL << 10);
  Status status;

  const std::vector<Row> actual =
      ExecuteSink(output_schema, inputs, sink, &status, nullptr, &reader);

  ASSERT_EQ(status, Status::kSuccess);
  ASSERT_EQ(actual.size(), inputs.size());
  for (const Row& row : actual) {
    ASSERT_TRUE(row[4].IsArray());
    EXPECT_EQ(row[4].ArrayElementSqlType(), "BYTES");
    ASSERT_TRUE(row[5].IsArray());
    EXPECT_EQ(row[5].ArrayElementSqlType(), "STRUCT");
  }
  EXPECT_EQ(reader.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(PipelineP3bTest, TopNWithTiesLowersNativelyInMemoryAndSpilled) {
  const std::string prefix = "p3b_topn_ties_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  auto ctx = db->BeginReadOnlyContext();
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("pad", ValueType::kVarChar)});
  std::vector<Row> rows;
  rows.reserve(400);
  for (int64_t i = 0; i < 400; ++i) {
    Value key = (i % 40 == 0) ? Value() : Value((i * 17) % 12);
    rows.push_back(
        Row({std::move(key), Value(i), Value(std::string(256, 't'))}));
  }
  auto child = std::make_shared<ValuesPlan>(schema, rows);
  auto plan = std::make_shared<TopNPlan>(
      child,
      std::vector<TopNKey>{{.expression = ColumnValueExp("k"),
                            .ascending = true,
                            .nulls_first = true}},
      /*limit=*/15, /*offset=*/5, /*with_ties=*/true);

  auto legacy_exec = plan->EmitExecutor(ctx);
  const std::vector<Row> expected = DrainExecutor(legacy_exec.get());
  ASSERT_EQ(legacy_exec->GetStatus(), Status::kSuccess);

  auto check_lowered = [&](bool force_spill) {
    TestKnobsGuard knobs(force_spill ? (8ULL << 10) : (16ULL << 20),
                         force_spill);
    PipelineLoweringOptions opts;
    opts.requested_dop = 4;
    opts.capture_explain = true;
    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                          PipelineLowering::Lower(plan, ctx, opts));
    std::ostringstream exp;
    for (const PipelineStage& st : graph.stages) {
      if (st.source != nullptr) {
        st.source->Explain(exp, 0);
      }
      if (st.sink != nullptr) {
        st.sink->Explain(exp, 0);
      }
    }
    EXPECT_EQ(exp.str().find("LegacySource"), std::string::npos) << exp.str();

    PipelineExecutor pipe_exec(&ctx, std::move(graph));
    std::vector<Row> actual = DrainExecutor(&pipe_exec);
    ASSERT_EQ(pipe_exec.GetStatus(), Status::kSuccess);

    auto by_kv = [](const Row& a, const Row& b) {
      const int cmp = CompareForOrderBy(a[0], b[0]);
      if (cmp != 0) {
        return cmp < 0;
      }
      return a[1].AsInt64() < b[1].AsInt64();
    };
    std::vector<Row> norm_expected = expected;
    std::sort(actual.begin(), actual.end(), by_kv);
    std::sort(norm_expected.begin(), norm_expected.end(), by_kv);
    EXPECT_EQ(actual, norm_expected);
  };

  check_lowered(/*force_spill=*/false);
  check_lowered(/*force_spill=*/true);

  OocSortSink overflow_sink(
      {OocSortSink::KeySpec{.expression = ColumnValueExp("k"),
                            .ascending = true}},
      schema, std::numeric_limits<size_t>::max(), 5, "TopNWithTies", true);
  PipelineContext pctx(&ctx, QueryMemoryGrant{}, 1);
  ASSERT_EQ(overflow_sink.Init(&pctx, 1), Status::kSuccess);
  DataChunk tiny(schema, 4);
  tiny.Append(Row({Value(int64_t{1}), Value(int64_t{10}), Value("x")}));
  ASSERT_EQ(TestConsumeChunk(overflow_sink, &pctx, 0, tiny), Status::kSuccess);
  auto overflow_src_or = overflow_sink.Finalize(&pctx);
  ASSERT_TRUE(overflow_src_or.HasValue()) << overflow_src_or.GetStatus();
  EXPECT_EQ(ctx.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(PipelineP3bTest, CrossJoinParallelBuildAndParallelProbeWithWeakExplain) {
  const Schema ls("l", {Column("lk", ValueType::kInt64),
                        Column("lpad", ValueType::kVarChar)});
  const Schema rs("r", {Column("rk", ValueType::kInt64),
                        Column("rpad", ValueType::kVarChar)});
  const Schema out_s = ls + rs;
  std::vector<Row> left_rows;
  left_rows.reserve(4);
  std::vector<Row> right_rows;
  right_rows.reserve(4096);
  for (int64_t i = 0; i < 4; ++i) {
    left_rows.push_back(Row({Value(i), Value(std::string(32, 'l'))}));
  }
  for (int64_t j = 0; j < 4096; ++j) {
    right_rows.push_back(Row({Value(j), Value(std::string(64, 'r'))}));
  }

  auto cross_ctx = std::make_shared<OocCrossJoinContext>();
  cross_ctx->kind = JoinKind::kInner;
  cross_ctx->left_width = 2;
  cross_ctx->right_width = 2;
  cross_ctx->left_schema = ls;
  cross_ctx->right_schema = rs;
  cross_ctx->combined_schema = out_s;
  cross_ctx->output_schema = out_s;
  std::weak_ptr<PipelineSource> weak_right;
  {
    auto tmp_right_src = std::make_shared<RowVectorSource>(right_rows);
    weak_right = tmp_right_src;
    cross_ctx->SetRightExplain(tmp_right_src, {});
  }
  EXPECT_TRUE(weak_right.expired());

  auto right_src = std::make_shared<RowVectorSource>(right_rows);
  auto left_src = std::make_shared<RowVectorSource>(left_rows);
  auto build_sink = std::make_shared<OocCrossJoinBuildSink>(cross_ctx);
  EXPECT_TRUE(build_sink->SupportsParallelConsume());
  EXPECT_GT(build_sink->MinWorkerBudgetBytes(), 0U);
  auto probe_src = std::make_shared<OocCrossJoinProbeSource>(
      cross_ctx,
      OocSetOpInputStream{.source = left_src, .operators = {}, .schema = ls});

  PipelineGraph g;
  g.output_schema = out_s;
  g.requested_dop = 4;
  g.estimated_grant_bytes = size_t{16} << 20;
  g.min_grant_bytes = size_t{1} << 20;
  g.stages.push_back(PipelineStage{.id = 0,
                                   .name = "CrossBuild",
                                   .source = right_src,
                                   .operators = {},
                                   .sink = build_sink,
                                   .output_binding = nullptr});
  g.stages.push_back(PipelineStage{.id = 1,
                                   .name = "CrossProbe",
                                   .source = probe_src,
                                   .operators = {},
                                   .sink = nullptr,
                                   .output_binding = nullptr});

  PipelineExecutor exec(nullptr, std::move(g));
  const std::vector<Row> actual = DrainExecutor(&exec);

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  EXPECT_EQ(actual.size(), left_rows.size() * right_rows.size());
  EXPECT_EQ(exec.Metrics().effective_dop, 4U);

  ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
  mb.ResetForTest(16ULL << 20, 16ULL << 20, 16ULL << 20, false);
  const ScopeExit mb_guard([&mb] { mb.ResetForTest(0); });
  QueryMemoryCoordinator coord(&mb);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(4ULL << 20, 512ULL << 10));
  PipelineContext spill_pctx(nullptr, std::move(grant), 2);
  auto full_ctx = std::make_shared<OocCrossJoinContext>();
  full_ctx->kind = JoinKind::kFullOuter;
  full_ctx->left_width = 2;
  full_ctx->right_width = 2;
  full_ctx->left_schema = ls;
  full_ctx->right_schema = rs;
  full_ctx->combined_schema = out_s;
  full_ctx->output_schema = out_s;
  OocCrossJoinBuildSink spill_sink(full_ctx);
  ASSERT_EQ(spill_sink.Init(&spill_pctx, 2), Status::kSuccess);
  DataChunk rchunk0(rs, 12);
  DataChunk rchunk1(rs, 13);
  for (size_t j = 0; j < 12; ++j) {
    rchunk0.Append(right_rows[j]);
  }
  for (size_t j = 12; j < right_rows.size(); ++j) {
    rchunk1.Append(right_rows[j]);
  }
  ASSERT_EQ(TestConsumeChunk(spill_sink, &spill_pctx, 0, rchunk0),
            Status::kSuccess);
  ASSERT_EQ(TestConsumeChunk(spill_sink, &spill_pctx, 1, rchunk1),
            Status::kSuccess);
  ASSERT_EQ(spill_sink.OnSpillRequested(&spill_pctx, 0), Status::kSuccess);
  ASSERT_EQ(spill_sink.Combine(&spill_pctx), Status::kSuccess);
  auto fin_or = spill_sink.Finalize(&spill_pctx);
  ASSERT_TRUE(fin_or.HasValue()) << fin_or.GetStatus();
  full_ctx->build_guard.reset();
  full_ctx->right_store.reset();
  EXPECT_EQ(spill_pctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3bTest, TupleWindowRangesOwnWholeSkewedPartitionsAndPeers) {
  const TestKnobsGuard knobs(8U << 20);
  const Schema input(
      "t", {Column("p", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const auto output = input + Schema("w", {Column("rank", ValueType::kInt64)});
  auto call = std::make_shared<WindowFunctionCallExpression>();
  call->function = "RANK";
  call->partition_by = {ColumnValueExp("p")};
  call->order_by = {WindowOrderTerm{.expression = ColumnValueExp("v"),
                                    .ascending = true,
                                    .nulls_first = true}};
  constexpr int64_t n = 10000;
  for (auto dop : {1U, 4U}) {
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, dop);
    OocWindowSink sink(input, output, {{"rank", call}}, true, true, 8U << 20);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk data(input);
    for (int64_t i = n - 1; i >= 0; --i) {
      // One NULL partition spans two internal boundaries. Other partitions
      // straddle a range boundary and contain four-row peer groups.
      data.Append(Row({i < 6000 ? Value() : Value(i / 40), Value(i / 4)}));
      if (data.Size() == kDefaultVectorSize || i == 0) {
        ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, data));
        data.Reset(input, kDefaultVectorSize);
      }
    }

    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                          sink.Finalize(&ctx));

    ASSERT_TRUE(std::dynamic_pointer_cast<TupleCollectionSource>(source));
    EXPECT_EQ(sink.PartitionCount(), 101U);
    ASSERT_SUCCESS(source->Open(&ctx));
    int64_t i = n;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, more,
                            TestNextChunk(*source, &ctx, &data, 127));
      if (!more) break;
      for (size_t j = 0; j < data.Size(); ++j) {
        --i;
        const auto row = data.RowAt(j);
        ASSERT_EQ(row[1], Value(i / 4));
        ASSERT_EQ(row[2], Value((i < 6000 ? i : i % 40) / 4 * 4 + 1));
      }
    }
    EXPECT_EQ(i, 0);
    source.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }
}

TEST(PipelineP3bTest, SingleTuplePartitionCarriesPeersAcrossWorkerRanges) {
  const TestKnobsGuard knobs(8U << 20);
  const Schema input(
      "t", {Column("id", ValueType::kInt64), Column("k", ValueType::kVarChar)});
  const auto output = input + Schema("w", {Column("rn", ValueType::kInt64),
                                           Column("r", ValueType::kInt64),
                                           Column("d", ValueType::kInt64),
                                           Column("peers", ValueType::kInt64),
                                           Column("prefix", ValueType::kInt64),
                                           Column("total", ValueType::kInt64)});
  const std::vector<WindowOrderTerm> order{{.expression = ColumnValueExp("k"),
                                            .ascending = true,
                                            .nulls_first = true}};
  const WindowFrameBound start{
      .type = WindowFrameBoundType::kUnboundedPreceding, .offset = nullptr};
  const WindowFrameBound current{.type = WindowFrameBoundType::kCurrentRow,
                                 .offset = nullptr};
  const WindowFrameBound last{.type = WindowFrameBoundType::kUnboundedFollowing,
                              .offset = nullptr};
  const std::vector<NamedExpression> calls{
      {"rn", MakeWindowCall("ROW_NUMBER", {}, order)},
      {"r", MakeWindowCall("RANK", {}, order)},
      {"d", MakeWindowCall("DENSE_RANK", {}, order)},
      {"peers", MakeWindowCall("COUNT", {}, order)},
      {"prefix", MakeWindowCall("COUNT", {}, order, WindowFrameUnit::kRows,
                                start, current, true)},
      {"total", MakeWindowCall("COUNT", {}, order, WindowFrameUnit::kRows,
                               start, last, true)}};
  constexpr int64_t n = 10009, nulls = 1001, tail = 8120;
  for (auto dop : {1U, 4U}) {
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, dop);
    OocWindowSink sink(input, output, calls, true, true, 8U << 20);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk data(input);
    for (int64_t i = n - 1; i >= 0; --i) {
      // All non-NULL keys collide in the radix prefix. The middle peer
      // spans multiple complete ranges, and the final peer is short.
      const auto key =
          i < nulls ? Value()
                    : Value("shared-prefix-" +
                            std::to_string(i < tail ? 10000 : 10000 + i / 7));
      data.Append(Row({Value(i), key}));
      if (data.Size() == kDefaultVectorSize || i == 0) {
        ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, data));
        data.Reset(input, kDefaultVectorSize);
      }
    }

    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                          sink.Finalize(&ctx));

    ASSERT_TRUE(std::dynamic_pointer_cast<TupleCollectionSource>(source));
    EXPECT_EQ(sink.PartitionCount(), 1U);
    ASSERT_SUCCESS(source->Open(&ctx));
    int64_t i = n;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, more,
                            TestNextChunk(*source, &ctx, &data, 127));
      if (!more) break;
      for (size_t j = 0; j < data.Size(); ++j) {
        --i;
        const auto row = data.RowAt(j);
        const int64_t begin = i < nulls ? 0 : i < tail ? nulls : i / 7 * 7;
        const int64_t end = i < nulls  ? nulls
                            : i < tail ? tail
                                       : std::min(n, begin + 7);
        const int64_t dense = i < nulls ? 1 : i < tail ? 2 : 3 + (i - tail) / 7;
        // Reverse input order is retained inside each peer.
        const int64_t ordinal = begin + end - i;
        ASSERT_EQ(row[0], Value(i));
        ASSERT_EQ(row[2], Value(ordinal));
        ASSERT_EQ(row[3], Value(begin + 1));
        ASSERT_EQ(row[4], Value(dense));
        ASSERT_EQ(row[5], Value(end));
        ASSERT_EQ(row[6], Value(ordinal));
        ASSERT_EQ(row[7], Value(n));
      }
    }
    EXPECT_EQ(i, 0);
    source.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }
}

TEST(PipelineP3bTest, TupleWindowRetainsInputAndResultsAcrossPartialPulls) {
  const TestKnobsGuard knobs(8U << 20);
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kDouble),
            Column("text", ValueType::kVarChar)});
  const auto output = schema + Schema("w", {Column("total", ValueType::kDouble),
                                            Column("seen", ValueType::kInt64)});
  const std::vector<WindowOrderTerm> order{{.expression = ColumnValueExp("k"),
                                            .ascending = true,
                                            .nulls_first = std::nullopt}};
  const std::vector<NamedExpression> outputs{
      {"total",
       MakeWindowCall(
           "SUM", {ColumnValueExp("v")}, order, WindowFrameUnit::kRows,
           {.type = WindowFrameBoundType::kUnboundedPreceding,
            .offset = nullptr},
           {.type = WindowFrameBoundType::kCurrentRow, .offset = nullptr},
           true)},
      {"seen",
       MakeWindowCall(
           "COUNT", {ColumnValueExp("v")}, order, WindowFrameUnit::kRows,
           {.type = WindowFrameBoundType::kUnboundedPreceding,
            .offset = nullptr},
           {.type = WindowFrameBoundType::kCurrentRow, .offset = nullptr},
           true)}};
  PipelineContext ctx(nullptr, QueryMemoryGrant{}, 3);
  OocWindowSink sink(schema, output, outputs, true, true, 8U << 20);
  ASSERT_SUCCESS(sink.Init(&ctx, 1));
  ooc::TupleRowLayout layout;
  ASSERT_TRUE(layout.Initialize(schema));
  ooc::TupleDataCollection expected(layout);
  constexpr int64_t n = 6 * 911;
  auto label = [](int64_t k) {
    return Value(std::string("out-of-line string ") + std::to_string(k));
  };
  // This chunk size leaves unused space at the end of interior blocks.
  for (int64_t base = 0; base < n; base += 911) {
    DataChunk input(schema);
    for (int64_t k = n - base - 1; k >= n - base - 911; --k)
      input.Append(Row({Value(k), k ? Value(1.0) : Value(), label(k)}));
    ASSERT_TRUE(expected.AppendChunk(input));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, input));
  }
  ASSERT_SUCCESS(sink.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                        sink.Finalize(&ctx));

  ASSERT_FALSE(sink.Spilled());
  ASSERT_TRUE(std::dynamic_pointer_cast<TupleCollectionSource>(source));
  const size_t held =
      expected.MemoryBytes() +
      2 * (sizeof(TupleCollectionSource::WindowColumns::Column) +
           n * (sizeof(int64_t) + sizeof(uint8_t)));
  EXPECT_EQ(ctx.grant.UsedBytes(), held);
  ASSERT_SUCCESS(source->Open(&ctx));
  DataChunk batch;
  {
    Transaction::ScopedThreadStatementDeadline expired(1);
    EXPECT_EQ(TestNextChunk(*source, &ctx, &batch, 1).GetStatus().GetCode(),
              StatusCode::kQueryCanceled);
  }
  ASSIGN_OR_ASSERT_FAIL(bool, first, TestNextChunk(*source, &ctx, &batch, 1));
  ASSERT_TRUE(first);
  ASSERT_EQ(batch.Size(), 1U);
  EXPECT_EQ(batch.RowAt(0)[0], Value(n - 1));

  for (bool parallel : {false, true, false}) {
    ASSERT_SUCCESS(parallel ? source->OpenParallel(&ctx, 3)
                            : source->Reset(&ctx));
    int64_t key = n;
    for (size_t worker = 0; worker < (parallel ? 3U : 1U); ++worker) {
      for (;;) {
        ASSIGN_OR_ASSERT_FAIL(
            bool, got,
            parallel ? TestNextChunkParallel(*source, &ctx, worker, &batch, 37)
                     : TestNextChunk(*source, &ctx, &batch, 37));
        if (!got) break;
        ASSERT_GT(batch.Size(), 0U);
        ASSERT_LE(batch.Size(), 37U);
        for (size_t i = 0; i < batch.Size(); ++i) {
          const auto row = batch.RowAt(i);
          ASSERT_EQ(row.Count(), 5U);
          --key;
          ASSERT_EQ(row[0], Value(key));
          ASSERT_EQ(row[2], label(key));
          if (key) {
            ASSERT_EQ(row[3], Value(static_cast<double>(key)));
          } else {
            ASSERT_TRUE(row[3].IsNull());
          }
          ASSERT_EQ(row[4], Value(key));
        }
      }
    }
    EXPECT_EQ(key, 0);
    EXPECT_EQ(ctx.grant.UsedBytes(), held);
  }
  source.reset();
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3bTest, WindowSinkSlidingMinMaxBudgetAndParallelPull) {
  const Schema in_schema(
      "t", {Column("p", ValueType::kInt64), Column("o", ValueType::kInt64),
            Column("v", ValueType::kInt64)});
  const Schema out_schema =
      in_schema + Schema("w", {Column("min_v", ValueType::kInt64),
                               Column("arr_v", ValueType::kArray)});
  std::vector<Row> inputs;
  inputs.reserve(120);
  for (int64_t p = 0; p < 6; ++p) {
    for (int64_t o = 0; o < 20; ++o) {
      inputs.push_back(Row({Value(p), Value(o), Value((p * 100) + (19 - o))}));
    }
  }
  const std::vector<WindowOrderTerm> order{{.expression = ColumnValueExp("o"),
                                            .ascending = true,
                                            .nulls_first = std::nullopt}};
  const WindowFrameBound start{.type = WindowFrameBoundType::kOffsetPreceding,
                               .offset = ConstantValueExp(Value(int64_t{2}))};
  const WindowFrameBound end{.type = WindowFrameBoundType::kOffsetFollowing,
                             .offset = ConstantValueExp(Value(int64_t{1}))};
  auto w_min = std::static_pointer_cast<WindowFunctionCallExpression>(
      MakeWindowCall("MIN", {ColumnValueExp("v")}, order,
                     WindowFrameUnit::kRows, start, end, true));
  w_min->partition_by = {ColumnValueExp("p")};
  auto w_arr = std::static_pointer_cast<WindowFunctionCallExpression>(
      MakeWindowCall("ARRAY_AGG", {ColumnValueExp("v")}, order,
                     WindowFrameUnit::kRows, start, end, true));
  w_arr->partition_by = {ColumnValueExp("p")};
  w_arr->exclusion = WindowFrameExclusion::kGroup;
  const std::vector<NamedExpression> outputs{{"min_v", w_min},
                                             {"arr_v", w_arr}};

  const std::string sliding_db_prefix = "p3b_win_sliding_" + RandomString();
  auto sliding_db_or = Database::Create(sliding_db_prefix);
  ASSERT_EQ(sliding_db_or.GetStatus(), Status::kSuccess);
  auto sliding_db = sliding_db_or.MoveValue();
  TransactionContext sliding_txn = sliding_db->BeginContext();

  ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
  mb.ResetForTest(32ULL << 20, 32ULL << 20, 32ULL << 20, false);
  const ScopeExit mb_guard([&mb] { mb.ResetForTest(0); });
  QueryMemoryCoordinator coord(&mb);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(4ULL << 20, 256ULL << 10));
  PipelineContext pctx(&sliding_txn, std::move(grant), 4);
  OocWindowSink sink(in_schema, out_schema, outputs,
                     /*preserve_input_order=*/false,
                     /*spill_capable_plan=*/true,
                     /*plan_memory_budget_bytes=*/size_t{2} << 20);
  EXPECT_GE(sink.MinWorkerBudgetBytes(), size_t{256} << 10);
  ASSERT_EQ(sink.Init(&pctx, 2), Status::kSuccess);
  DataChunk chunk0(in_schema, 60);
  DataChunk chunk1(in_schema, 60);
  for (size_t i = 0; i < 60; ++i) {
    chunk0.Append(inputs[i]);
  }
  for (size_t i = 60; i < inputs.size(); ++i) {
    chunk1.Append(inputs[i]);
  }
  ASSERT_EQ(TestConsumeChunk(sink, &pctx, 0, chunk0), Status::kSuccess);
  ASSERT_EQ(TestConsumeChunk(sink, &pctx, 1, chunk1), Status::kSuccess);
  ASSERT_EQ(sink.Combine(&pctx), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                        sink.Finalize(&pctx));

  ASSERT_TRUE(out_src->SupportsParallelPull());
  ASSERT_EQ(out_src->OpenParallel(&pctx, 2), Status::kSuccess);
  std::vector<Row> actual;
  for (size_t w = 0; w < 2; ++w) {
    DataChunk batch;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(
          bool, has, TestNextChunkParallel(*out_src, &pctx, w, &batch, 16));
      if (!has) {
        break;
      }
      for (size_t r = 0; r < batch.Size(); ++r) {
        actual.push_back(batch.RowAt(r));
      }
    }
  }
  out_src.reset();

  ASSERT_EQ(actual.size(), inputs.size());
  EXPECT_EQ(pctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3bTest, MergeJoinRightBitsetAndCancelBudget) {
  const Schema lr_schema(
      "lr", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema out_schema = lr_schema + lr_schema;
  std::vector<Row> left_rows;
  std::vector<Row> right_rows;
  for (int64_t i = 0; i < 128; ++i) {
    left_rows.push_back(Row({Value(int64_t{1}), Value(i)}));
    right_rows.push_back(Row({Value(int64_t{1}), Value(i * 10)}));
  }
  right_rows.push_back(Row({Value(int64_t{2}), Value(int64_t{999})}));

  ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
  mb.ResetForTest(16ULL << 20, 16ULL << 20, 16ULL << 20, false);
  const ScopeExit mb_guard([&mb] { mb.ResetForTest(0); });
  QueryMemoryCoordinator coord(&mb);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(4ULL << 20, 256ULL << 10));
  PipelineContext pctx(nullptr, std::move(grant), 1);

  OocMergeJoinSource join(
      OocSetOpInputStream{
          .source = std::make_shared<RowVectorSource>(left_rows),
          .operators = {},
          .schema = lr_schema},
      OocSetOpInputStream{
          .source = std::make_shared<RowVectorSource>(right_rows),
          .operators = {},
          .schema = lr_schema},
      std::vector<slot_t>{0}, std::vector<slot_t>{0}, JoinKind::kFullOuter, 2,
      2, Expression(), Schema(), out_schema);
  ASSERT_EQ(join.Open(&pctx), Status::kSuccess);
  DataChunk chunk;
  size_t total = 0;
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, has, TestNextChunk(join, &pctx, &chunk, 64));
    if (!has) {
      break;
    }
    total += chunk.Size();
  }
  EXPECT_EQ(total, (128U * 128U) + 1U);

  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, cancel_grant,
                        coord.AcquireGrant(1ULL << 20, 256ULL << 10));
  PipelineContext cancel_pctx(nullptr, std::move(cancel_grant), 1);
  OocMergeJoinSource canceled_join(
      OocSetOpInputStream{
          .source = std::make_shared<RowVectorSource>(left_rows),
          .operators = {},
          .schema = lr_schema},
      OocSetOpInputStream{
          .source = std::make_shared<RowVectorSource>(right_rows),
          .operators = {},
          .schema = lr_schema},
      std::vector<slot_t>{0}, std::vector<slot_t>{0}, JoinKind::kRightOuter, 2,
      2, Expression(), Schema(), out_schema);
  ASSERT_EQ(canceled_join.Open(&cancel_pctx), Status::kSuccess);
  Status cancel_st;
  {
    Transaction::ScopedThreadStatementDeadline expired_deadline(1);
    DataChunk tmp;
    cancel_st =
        TestNextChunk(canceled_join, &cancel_pctx, &tmp, 64).GetStatus();
  }

  EXPECT_EQ(cancel_st.GetCode(), StatusCode::kQueryCanceled);
}

TEST(PipelineP3bTest, FilterAggregateSpillCallbackAndCombine) {
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  OocGroupAggSink sink(schema, {},
                       std::vector<Expression>{AggregateExpressionExp(
                           AggregationType::kCount, nullptr)},
                       schema);
  PipelineContext ctx(nullptr, QueryMemoryGrant{}, 2);
  ASSERT_EQ(sink.Init(&ctx, 2), Status::kSuccess);
  DataChunk chunk0(schema, 5);
  DataChunk chunk1(schema, 7);
  for (int64_t i = 0; i < 5; ++i) {
    chunk0.Append(Row({Value(i)}));
  }
  for (int64_t i = 0; i < 7; ++i) {
    chunk1.Append(Row({Value(i)}));
  }

  ASSERT_EQ(TestConsumeChunk(sink, &ctx, 0, chunk0), Status::kSuccess);
  ASSERT_EQ(TestConsumeChunk(sink, &ctx, 1, chunk1), Status::kSuccess);
  EXPECT_EQ(sink.OnSpillRequested(&ctx, 0), Status::kSuccess);
  EXPECT_EQ(sink.OnSpillRequested(&ctx), Status::kSuccess);
  EXPECT_GT(sink.MinWorkerBudgetBytes(), 0U);
  ASSERT_EQ(sink.Combine(&ctx), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                        sink.Finalize(&ctx));
  ASSERT_EQ(out_src->Open(&ctx), Status::kSuccess);
  DataChunk out;
  ASSERT_TRUE(TestNextChunk(*out_src, &ctx, &out, 16).Value());

  ASSERT_EQ(out.Size(), 1U);
  EXPECT_EQ(out.RowAt(0)[0].AsInt64(), 12);
}

TEST(PipelineP3bTest, LowerUnknownCardinalityPlanRequestsFloorGrant) {
  const std::string db_name = "ooc01_unknown_card_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const Schema schema(
      "u", {Column("k", ValueType::kInt64), Column("v", ValueType::kVarChar)});
  {
    auto ctx = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(ctx, schema).HasValue());
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "u"));
  const TableStatistics unmeasured_ts(schema);
  ASSERT_EQ(unmeasured_ts.Rows(), 0U);
  Plan scan = std::make_shared<FullScanPlan>(tbl, unmeasured_ts);
  Plan distinct_plan = std::make_shared<DistinctPlan>(scan);
  Plan empty_values = std::make_shared<ValuesPlan>(schema, std::vector<Row>{});
  Plan empty_sort = std::make_shared<SortPlan>(
      empty_values, std::vector<SortKey>{{.expression = ColumnValueExp("k"),
                                          .ascending = true,
                                          .nulls_first = std::nullopt}});

  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, unknown_graph,
                        PipelineLowering::Lower(distinct_plan, ro));
  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, empty_graph,
                        PipelineLowering::Lower(empty_sort, ro));

  EXPECT_GT(unknown_graph.estimated_grant_bytes, size_t{2} << 20);
  EXPECT_LT(empty_graph.estimated_grant_bytes,
            unknown_graph.estimated_grant_bytes);
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(PipelineP3bTest, ProductPlanExplicitBuildLeftHonored) {
  const std::string db_name = "opt03_build_left_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  auto ro = db->BeginReadOnlyContext();
  const Schema ls("l", {Column("lk", ValueType::kInt64)});
  const Schema rs("r", {Column("rk", ValueType::kInt64)});
  Plan left = std::make_shared<ValuesPlan>(
      ls, std::vector<Row>{Row({Value(1)}), Row({Value(2)}), Row({Value(3)})});
  Plan right =
      std::make_shared<ValuesPlan>(rs, std::vector<Row>{Row({Value(1)})});

  auto join_left_build = std::make_shared<ProductPlan>(
      left, std::vector<ColumnName>{ColumnName("lk")}, right,
      std::vector<ColumnName>{ColumnName("rk")}, JoinKind::kInner);
  join_left_build->PreferDynamicFilter(/*build_left=*/true);

  auto join_right_build = std::make_shared<ProductPlan>(
      left, std::vector<ColumnName>{ColumnName("lk")}, right,
      std::vector<ColumnName>{ColumnName("rk")}, JoinKind::kInner);
  join_right_build->PreferDynamicFilter(/*build_left=*/false);

  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, g_left,
                        PipelineLowering::Lower(join_left_build, ro));
  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, g_right,
                        PipelineLowering::Lower(join_right_build, ro));

  ASSERT_FALSE(g_left.stages.empty());
  EXPECT_EQ(g_left.stages[0].name, "HashBuildLeft");
  ASSERT_FALSE(g_right.stages.empty());
  EXPECT_EQ(g_right.stages[0].name, "HashBuild");
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(PipelineP3bTest, SamplePlanBernoulliAndReservoirLowerNatively) {
  const std::string db_name = "pipe13_sample_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  auto ro = db->BeginReadOnlyContext();
  const Schema schema(
      "t", {Column("id", ValueType::kInt64), Column("grp", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(64);
  for (int64_t i = 0; i < 64; ++i) {
    rows.push_back(Row({Value(i), Value(i % 4)}));
  }
  Plan child = std::make_shared<ValuesPlan>(schema, std::move(rows));
  TableSampleSpec bern_spec;
  bern_spec.method = TableSampleMethod::kBernoulli;
  bern_spec.unit = TableSampleUnit::kPercent;
  bern_spec.size = ConstantValueExp(Value(int64_t{50}));
  bern_spec.repeatable_seed = ConstantValueExp(Value(int64_t{42}));
  Plan bern_plan = std::make_shared<SamplePlan>(child, bern_spec);

  TableSampleSpec res_spec;
  res_spec.method = TableSampleMethod::kReservoir;
  res_spec.unit = TableSampleUnit::kRows;
  res_spec.size = ConstantValueExp(Value(int64_t{10}));
  res_spec.repeatable_seed = ConstantValueExp(Value(int64_t{7}));
  Plan res_plan = std::make_shared<SamplePlan>(child, res_spec);

  PipelineLoweringOptions opts;
  opts.capture_explain = true;
  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, bern_graph,
                        PipelineLowering::Lower(bern_plan, ro, opts));
  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, res_graph,
                        PipelineLowering::Lower(res_plan, ro, opts));

  EXPECT_EQ(bern_graph.estimated_grant_bytes, 0U);
  EXPECT_GT(res_graph.estimated_grant_bytes, 0U);
  for (const PipelineGraph* g : {&bern_graph, &res_graph}) {
    std::ostringstream exp;
    for (const PipelineStage& st : g->stages) {
      if (st.source != nullptr) {
        st.source->Explain(exp, 0);
      }
    }
    EXPECT_EQ(exp.str().find("LegacySource"), std::string::npos) << exp.str();
  }

  PipelineExecutor bern_exec(&ro, std::move(bern_graph));
  const std::vector<Row> bern_pipe = DrainExecutor(&bern_exec);
  ASSERT_EQ(bern_exec.GetStatus(), Status::kSuccess);
  auto bern_legacy = bern_plan->EmitExecutor(ro);
  EXPECT_EQ(bern_pipe, DrainExecutor(bern_legacy.get()));

  PipelineExecutor res_exec(&ro, std::move(res_graph));
  const std::vector<Row> res_pipe = DrainExecutor(&res_exec);
  ASSERT_EQ(res_exec.GetStatus(), Status::kSuccess);
  auto res_legacy = res_plan->EmitExecutor(ro);
  EXPECT_EQ(res_pipe, DrainExecutor(res_legacy.get()));
  EXPECT_EQ(res_pipe.size(), 10U);
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(PipelineP3bTest, UnnestPlanCorrelatedAndStandaloneLowerNatively) {
  const std::string db_name = "pipe13_unnest_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  auto ro = db->BeginReadOnlyContext();
  const Schema parent_schema(
      "p", {Column("id", ValueType::kInt64), Column("arr", ValueType::kArray)});
  std::vector<Row> parent_rows{
      Row({Value(int64_t{1}),
           Value::Array({Value(int64_t{10}), Value(int64_t{20})}, "INT64")}),
      Row({Value(int64_t{2}), Value::Array({}, "INT64")}),
      Row({Value(int64_t{3}), Value::Array({Value(int64_t{30})}, "INT64")}),
  };
  Plan parent = std::make_shared<ValuesPlan>(parent_schema, parent_rows);
  const Schema corr_schema("",
                           {Column(ColumnName("p", "id"), ValueType::kInt64),
                            Column(ColumnName("p", "arr"), ValueType::kArray),
                            Column(ColumnName("u", "u"), ValueType::kInt64),
                            Column(ColumnName("u", "pos"), ValueType::kInt64)});
  Plan corr_plan = std::make_shared<UnnestPlan>(parent, ColumnValueExp("arr"),
                                                "u", "pos", corr_schema);
  const Schema standalone_schema(
      "u", {Column("u", ValueType::kInt64), Column("pos", ValueType::kInt64)});
  Plan standalone_plan = std::make_shared<UnnestPlan>(
      nullptr,
      ConstantValueExp(
          Value::Array({Value(int64_t{7}), Value(int64_t{9})}, "INT64")),
      "u", "pos", standalone_schema);

  PipelineLoweringOptions opts;
  opts.capture_explain = true;
  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, corr_graph,
                        PipelineLowering::Lower(corr_plan, ro, opts));
  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, standalone_graph,
                        PipelineLowering::Lower(standalone_plan, ro, opts));

  for (const PipelineGraph* g : {&corr_graph, &standalone_graph}) {
    std::ostringstream exp;
    for (const PipelineStage& st : g->stages) {
      if (st.source != nullptr) {
        st.source->Explain(exp, 0);
      }
    }
    EXPECT_EQ(exp.str().find("LegacySource"), std::string::npos) << exp.str();
  }

  PipelineExecutor corr_exec(&ro, std::move(corr_graph));
  const std::vector<Row> corr_pipe = DrainExecutor(&corr_exec);
  ASSERT_EQ(corr_exec.GetStatus(), Status::kSuccess);
  auto corr_legacy = corr_plan->EmitExecutor(ro);
  EXPECT_EQ(corr_pipe, DrainExecutor(corr_legacy.get()));

  PipelineExecutor standalone_exec(&ro, std::move(standalone_graph));
  const std::vector<Row> standalone_pipe = DrainExecutor(&standalone_exec);
  ASSERT_EQ(standalone_exec.GetStatus(), Status::kSuccess);
  auto standalone_legacy = standalone_plan->EmitExecutor(ro);
  EXPECT_EQ(standalone_pipe, DrainExecutor(standalone_legacy.get()));
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(PipelineP3bTest, ZeroColumnMultiMorselScanPreservesMorselBoundaryRows) {
  const std::string db_name = "p3b_zero_col_morsel_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  TransactionContext setup = db->BeginContext();
  SqlEngine eng(*db);
  auto exec_dml = [&](std::string_view sql) {
    StatusOr<QueryResult> res = eng.Execute(setup, sql);
    ASSERT_TRUE(res.HasValue()) << sql << ": " << eng.LastError();
    (void)res.Value().Drain();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
  };
  exec_dml("CREATE TABLE big (k INT64);");
  constexpr int64_t kTotalRows = 20000;
  constexpr int64_t kInsertBatch = 1000;
  for (int64_t base = 0; base < kTotalRows; base += kInsertBatch) {
    std::string sql = "INSERT INTO big VALUES ";
    sql.reserve(kInsertBatch * 8);
    for (int64_t i = 0; i < kInsertBatch; ++i) {
      if (i > 0) {
        sql += ',';
      }
      sql += '(' + std::to_string(base + i) + ')';
    }
    sql += ';';
    exec_dml(sql);
  }
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, setup.GetTable("big"));
  auto zero_col_src = std::make_shared<ParallelTableScanSource>(
      tbl.get(), Schema("", {}), std::vector<slot_t>{},
      std::vector<IntegerPeekCompare>{}, /*pages_per_morsel=*/1,
      /*explain_as_parallel=*/false);
  PipelineGraph scan_graph;
  scan_graph.output_schema = Schema("", {});
  scan_graph.stages.push_back(PipelineStage{.id = 0,
                                            .name = "Root",
                                            .source = zero_col_src,
                                            .operators = {},
                                            .sink = nullptr,
                                            .output_binding = nullptr});
  PipelineExecutor scan_exec(&setup, std::move(scan_graph));

  size_t direct_rows = 0;
  size_t valid_positions = 0;
  DataChunk chunk;
  while (scan_exec.NextBatch(&chunk, kDefaultVectorSize) > 0) {
    direct_rows += chunk.Size();
    for (size_t i = 0; i < chunk.Size(); ++i) {
      if (chunk.PositionAt(i).IsValid()) {
        ++valid_positions;
      }
    }
    chunk.Reset();
  }
  StatusOr<QueryResult> sample_res = eng.Execute(
      setup, "SELECT COUNT(*) FROM big TABLESAMPLE SYSTEM (100 PERCENT);");

  ASSERT_EQ(scan_exec.GetStatus(), Status::kSuccess);
  EXPECT_EQ(direct_rows, static_cast<size_t>(kTotalRows));
  EXPECT_EQ(valid_positions, static_cast<size_t>(kTotalRows));
  ASSERT_TRUE(sample_res.HasValue()) << eng.LastError();
  const std::vector<Row> count_rows = sample_res.Value().Collect();
  ASSERT_EQ(sample_res.Value().GetStatus(), Status::kSuccess);
  ASSERT_EQ(count_rows.size(), 1U);
  EXPECT_EQ(count_rows[0][0], Value(kTotalRows));
  EXPECT_EQ(setup.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(PipelineP3bTest, HashBuildMultiWorkerEmptyBuildMergeDoesNotCrash) {
  const std::string db_name = "p3b_empty_hash_build_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit db_cleanup([&] { db->DeleteAll(); });
  TransactionContext setup = db->BeginContext();
  const Schema left_schema("l", {Column("k", ValueType::kInt64)});
  const Schema right_schema("r", {Column("k", ValueType::kInt64)});
  auto run_empty_build = [&](size_t budget_override) {
    TestKnobsGuard budget_guard(budget_override);
    OocHashJoinSpec spec;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.left_schema = left_schema;
    spec.right_schema = right_schema;
    spec.kind = JoinKind::kInner;
    spec.build_left = false;
    auto join_ctx = std::make_shared<OocHashJoinContext>(std::move(spec));
    auto build_sink = std::make_shared<OocHashBuildSink>(join_ctx, "HashBuild");
    auto pctx =
        std::make_unique<PipelineContext>(&setup, QueryMemoryGrant(), 4);

    ASSERT_EQ(build_sink->Init(pctx.get(), 4), Status::kSuccess);
    DataChunk empty_chunk(right_schema, 0);
    for (size_t wi = 0; wi < 4; ++wi) {
      ASSERT_EQ(TestConsumeChunk(*build_sink, pctx.get(), wi, empty_chunk),
                Status::kSuccess);
    }
    ASSERT_EQ(build_sink->Combine(pctx.get()), Status::kSuccess);
    auto out_or = build_sink->Finalize(pctx.get());

    ASSERT_TRUE(out_or.HasValue()) << ToString(out_or.GetStatus());
    EXPECT_EQ(join_ctx->build_total_rows, 0U);
    EXPECT_TRUE(join_ctx->build_rows.empty());
  };

  run_empty_build(0);
  run_empty_build(4096);
  EXPECT_EQ(setup.Abort(), Status::kSuccess);
}

TEST(PipelineP3bTest, RankHeapKeepsNullAndDenseIdsWhenKeysBecomeSparse) {
  const Schema schema(
      "t", {Column("p", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema output(
      "w", {Column("p", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("rk", ValueType::kInt64)});
  auto call = std::make_shared<WindowFunctionCallExpression>();
  call->function = "ROW_NUMBER";
  call->partition_by = {ColumnValueExp("p")};
  call->order_by = {WindowOrderTerm{.expression = ColumnValueExp("v"),
                                    .ascending = false,
                                    .nulls_first = false}};
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("heap_ids_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ro = db->BeginReadOnlyContext();
  PipelineContext ctx(&ro, QueryMemoryGrant(), 1);
  OocWindowSink sink(schema, output, {{"rk", call}}, false, true, 16U << 20);
  ASSERT_TRUE(sink.TryEnableRankingLimit(0, 1));
  ASSERT_SUCCESS(sink.Init(&ctx, 1));
  auto key = [](int64_t i) {
    if (i == -1) return Value();
    if (i == 4096) return Value(INT64_MIN);
    if (i == 4097) return Value(INT64_MAX);
    return Value(i);
  };

  for (int pass : {0, 1}) {
    DataChunk input(schema);
    for (int64_t i = -1; i <= 4097; ++i) {
      input.Append(Row({key(i), Value(i + pass)}));
      if (input.Size() == 512 || i == 4097) {
        ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, input));
        input.Reset(schema, 512);
      }
    }
  }
  ASSERT_SUCCESS(sink.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                        sink.Finalize(&ctx));

  ASSERT_SUCCESS(src->Open(&ctx));
  DataChunk batch;
  std::vector<bool> seen(4099);
  for (;;) {
    ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*src, &ctx, &batch, 256));
    if (!got) break;
    for (size_t r = 0; r < batch.Size(); ++r) {
      const Row row = batch.RowAt(r);
      const int64_t v = row[1].AsInt64();
      ASSERT_GE(v, 0);
      ASSERT_LT(v, 4099);
      EXPECT_FALSE(seen[v]);
      seen[v] = true;
      EXPECT_EQ(row[0], key(v - 1));
      EXPECT_EQ(row[2], Value(1));
    }
  }
  EXPECT_EQ(std::ranges::count(seen, true), 4099);
  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3bTest, RankLimitKeepsBoundaryPeersAcrossWorkersAndSpill) {
  const Schema schema(
      "t", {Column("p", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema output(
      "w", {Column("p", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("rk", ValueType::kInt64)});
  auto call = std::make_shared<WindowFunctionCallExpression>();
  call->function = "RANK";
  call->partition_by = {ColumnValueExp("p")};
  call->order_by = {WindowOrderTerm{.expression = ColumnValueExp("v"),
                                    .ascending = false,
                                    .nulls_first = false}};
  const std::string db_name = "p3b_rank_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ro = db->BeginReadOnlyContext();

  for (bool spill : {false, true}) {
    PipelineContext ctx(&ro, QueryMemoryGrant(), 2);
    OocWindowSink sink(schema, output, {{"rk", call}}, false, true, 1U << 20);
    ASSERT_TRUE(sink.TryEnableRankingLimit(0, 3));
    ASSERT_TRUE(sink.SupportsParallelConsume());
    ASSERT_SUCCESS(sink.Init(&ctx, 2));
    for (size_t worker = 0; worker < 2; ++worker) {
      DataChunk input(schema, 32);
      for (int64_t v : {1, 1, 1, 1, 5, 5, 5, 5, 2}) {
        input.Append(Row({Value(0), Value(v)}));
      }
      input.Append(Row({Value(0), Value(9)}));
      input.Append(Row({Value(1), Value(7)}));
      for (int i = 0; i < 4; ++i) input.Append(Row({Value(1), Value()}));
      ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, worker, input));
      if (spill && worker == 0)
        ASSERT_SUCCESS(sink.OnSpillRequested(&ctx, worker));
    }
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    PipelineGraph graph;
    graph.output_schema = output;
    graph.stages.push_back(PipelineStage{.id = 0,
                                         .name = "RankOutput",
                                         .source = src,
                                         .operators = {},
                                         .sink = nullptr,
                                         .output_binding = nullptr});
    PipelineExecutor exec(&ro, std::move(graph));
    auto rows = DrainExecutor(&exec);

    ASSERT_SUCCESS(exec.GetStatus());
    if (!spill) EXPECT_EQ(rows.size(), 20U);
    size_t counts[2][2]{};
    for (const auto& row : rows) {
      const auto rank = row[2].AsInt64();
      if (rank > 3) continue;
      const auto p = row[0].AsInt64();
      ASSERT_TRUE(p == 0 || p == 1);
      ASSERT_TRUE(rank == 1 || rank == 3);
      ++counts[p][rank == 3];
      if (rank == 1)
        EXPECT_EQ(row[1], Value(p == 0 ? 9 : 7));
      else if (p == 0)
        EXPECT_EQ(row[1], Value(5));
      else
        EXPECT_TRUE(row[1].IsNull());
    }
    for (const auto& part : counts) {
      EXPECT_EQ(part[0], 2U);
      EXPECT_EQ(part[1], 8U);
    }
  }
  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3bTest, ParallelRowNumberTopKSupportsRenameAndOocSpill) {
  const std::string db_name = "p3b_par_win_topk_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit db_cleanup([&] { db->DeleteAll(); });
  auto ro = db->BeginReadOnlyContext();
  const Schema schema(
      "t", {Column("p", ValueType::kInt64), Column("v", ValueType::kDouble)});

  auto win_fn = std::make_shared<WindowFunctionCallExpression>();
  win_fn->function = "ROW_NUMBER";
  win_fn->partition_by = {ColumnValueExp("p")};
  win_fn->order_by = {
      WindowOrderTerm{.expression = ColumnValueExp("v"), .ascending = false}};

  std::vector<Row> rows;
  rows.reserve(6000);
  for (int64_t i = 0; i < 6000; ++i) {
    rows.emplace_back(
        std::vector<Value>{Value(i % 100), Value(static_cast<double>(i))});
  }
  auto values = std::make_shared<ValuesPlan>(schema, std::move(rows));
  WindowMemoryPolicy spill_policy;
  spill_policy.memory_budget_bytes = kWindowDefaultMemoryBudgetBytes;
  auto win = std::make_shared<WindowPlan>(
      values, std::vector<NamedExpression>{{"$win0", win_fn}}, spill_policy);
  auto proj = std::make_shared<ProjectionPlan>(
      win, std::vector<NamedExpression>{{"p", ColumnValueExp("p")},
                                        {"v", ColumnValueExp("v")},
                                        {"rn", ColumnValueExp("$win0")}});
  auto rename = std::make_shared<RelationRenamePlan>(
      proj, "w",
      proj->GetSchema().Name().empty() ? ""
                                       : std::string(proj->GetSchema().Name()));
  auto sel = std::make_shared<SelectionPlan>(
      rename,
      BinaryExpressionExp(ColumnValueExp("rn"),
                          BinaryOperation::kLessThanEquals,
                          ConstantValueExp(Value(int64_t{3}))),
      rename->GetStats());

  PipelineLoweringOptions opts;
  opts.requested_dop = 4;
  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                        PipelineLowering::Lower(sel, ro, opts));
  std::shared_ptr<OocWindowSink> win_sink;
  for (const PipelineStage& st : graph.stages) {
    if (auto ws = std::dynamic_pointer_cast<OocWindowSink>(st.sink)) {
      win_sink = ws;
    }
  }
  ASSERT_NE(win_sink, nullptr);
  EXPECT_EQ(win_sink->RankingLimit(), std::optional<size_t>(3));
  EXPECT_TRUE(win_sink->SupportsParallelConsume());

  PipelineExecutor exec(&ro, std::move(graph));
  const std::vector<Row> out = DrainExecutor(&exec);

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  ASSERT_EQ(out.size(), 300U);
  std::unordered_map<int64_t, std::vector<double>> per_part;
  for (const Row& r : out) {
    EXPECT_LE(r[2].AsInt64(), 3);
    per_part[r[0].AsInt64()].push_back(r[1].AsDouble());
  }
  ASSERT_EQ(per_part.size(), 100U);
  for (int64_t p = 0; p < 100; ++p) {
    ASSERT_EQ(per_part[p].size(), 3U);
    std::sort(per_part[p].begin(), per_part[p].end());
    EXPECT_DOUBLE_EQ(per_part[p][0], static_cast<double>(5700 + p));
    EXPECT_DOUBLE_EQ(per_part[p][1], static_cast<double>(5800 + p));
    EXPECT_DOUBLE_EQ(per_part[p][2], static_cast<double>(5900 + p));
  }

  TestKnobsGuard tiny_budget(size_t{2048});
  const Schema out_schema(
      "wo", {Column("p", ValueType::kInt64), Column("v", ValueType::kDouble),
             Column("rn", ValueType::kInt64)});
  auto ooc_sink = std::make_shared<OocWindowSink>(
      schema, out_schema, std::vector<NamedExpression>{{"rn", win_fn}},
      /*preserve_input_order=*/false, /*spill_capable_plan=*/true,
      size_t{2048});
  ASSERT_TRUE(ooc_sink->TryEnableRankingLimit(0, 2));
  PipelineContext ooc_pctx(&ro, QueryMemoryGrant(), 4);
  ASSERT_EQ(ooc_sink->Init(&ooc_pctx, 4), Status::kSuccess);
  for (size_t wi = 0; wi < 4; ++wi) {
    DataChunk dc(schema, 200);
    for (size_t j = 0; j < 200; ++j) {
      const auto val = static_cast<int64_t>((wi * 200) + j);
      dc.Append(Row({Value(val % 25), Value(static_cast<double>(val))}));
    }
    ASSERT_EQ(TestConsumeChunk(*ooc_sink, &ooc_pctx, wi, dc), Status::kSuccess);
    if (wi == 1) {
      ASSERT_EQ(ooc_sink->OnSpillRequested(&ooc_pctx, wi), Status::kSuccess);
    }
  }
  ASSERT_EQ(ooc_sink->Combine(&ooc_pctx), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, ooc_src,
                        ooc_sink->Finalize(&ooc_pctx));
  EXPECT_TRUE(ooc_sink->Spilled());
  PipelineGraph ooc_g;
  ooc_g.output_schema = out_schema;
  ooc_g.stages.push_back(PipelineStage{.id = 0,
                                       .name = "OocWinOut",
                                       .source = ooc_src,
                                       .operators = {},
                                       .sink = nullptr,
                                       .output_binding = nullptr});
  PipelineExecutor ooc_exec(&ro, std::move(ooc_g));
  const std::vector<Row> ooc_out = DrainExecutor(&ooc_exec);

  ASSERT_EQ(ooc_exec.GetStatus(), Status::kSuccess);
  size_t matched = 0;
  for (const Row& r : ooc_out) {
    if (r[2].AsInt64() <= 2) {
      ++matched;
    }
  }
  EXPECT_EQ(matched, 50U);
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
}

TEST(PipelineP3bTest, GroupAggPartialSpillSkewPreservesDistinctCounts) {
  // Regression for OOC-6 (seed 987) and OOC-7 (seed 1203): when partial_mode_
  // spills into PumpSkewSorter with shared strippable DISTINCT aggregates,
  // skew_table_ must retain the original distinct_mode accumulators rather than
  // the DISTINCT-stripped clones used only by raw-row single_cd sorting.
  const Schema in_schema(
      "t",
      {Column("t", ValueType::kVarChar), Column("pad", ValueType::kVarChar),
       Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  std::vector<Row> input_rows;
  input_rows.reserve(256);
  std::unordered_set<std::string> expected_distinct_pads;
  int64_t expected_sum_k = 0;
  int64_t expected_max_k = -1;
  int64_t expected_xor_k = 0;
  for (int64_t i = 0; i < 256; ++i) {
    const std::string pad =
        "p" + std::to_string(i % 51) + "_" + std::string(120, 'x');
    expected_distinct_pads.insert(pad);
    expected_sum_k += i;
    expected_max_k = std::max(expected_max_k, i);
    expected_xor_k ^= i;
    input_rows.push_back(
        Row({Value("dddd"), Value(std::string(pad)), Value(i), Value(1)}));
  }

  auto make_cd_pad = []() {
    return std::make_shared<AggregateExpression>(
        AggregationType::kCount, ColumnValueExp(ColumnName("t", "pad")),
        /*distinct=*/true);
  };
  auto run_case = [&](const std::vector<Expression>& aggs, size_t op_budget,
                      bool force_spill, size_t workers,
                      uint64_t* spill_bytes_out) -> std::vector<Row> {
    const TestKnobsGuard knobs(op_budget, force_spill);
    std::vector<Column> out_cols{Column("t", ValueType::kVarChar)};
    for (size_t i = 0; i < aggs.size(); ++i) {
      out_cols.emplace_back("a" + std::to_string(i), ValueType::kInt64);
    }
    const Schema out_schema("out", std::move(out_cols));
    auto sink = std::make_shared<OocGroupAggSink>(
        in_schema,
        std::vector<Expression>{ColumnValueExp(ColumnName("t", "t"))}, aggs,
        out_schema, "GroupAggPartialDistinct");
    PipelineContext pctx(nullptr, QueryMemoryGrant{});
    EXPECT_EQ(sink->Init(&pctx, workers), Status::kSuccess);
    for (size_t w = 0; w < workers; ++w) {
      DataChunk dc(in_schema, 256);
      for (size_t i = w; i < input_rows.size(); i += workers) {
        dc.Append(input_rows[i]);
      }
      if (dc.Size() > 0) {
        EXPECT_EQ(TestConsumeChunk(*sink, &pctx, w, dc), Status::kSuccess);
      }
      if (force_spill) {
        EXPECT_EQ(sink->OnSpillRequested(&pctx, w), Status::kSuccess);
      }
    }
    EXPECT_EQ(sink->Combine(&pctx), Status::kSuccess);
    auto src_or = sink->Finalize(&pctx);
    EXPECT_TRUE(src_or.HasValue()) << src_or.GetStatus();
    if (!src_or.HasValue()) {
      return {};
    }
    std::shared_ptr<PipelineSource> src = src_or.MoveValue();
    EXPECT_EQ(src->Open(&pctx), Status::kSuccess);
    std::vector<Row> rows;
    DataChunk out_dc(out_schema, 64);
    while (true) {
      auto next = TestNextChunk(*src, &pctx, &out_dc, 64);
      EXPECT_TRUE(next.HasValue()) << next.GetStatus();
      if (!next.HasValue() || !next.Value()) {
        break;
      }
      for (size_t r = 0; r < out_dc.Size(); ++r) {
        rows.push_back(out_dc.RowAt(r));
      }
      out_dc.Reset();
    }
    if (spill_bytes_out != nullptr) {
      *spill_bytes_out = pctx.spill_store.Stats().bytes_written;
    }
    return rows;
  };

  // Both duplicate COUNT(DISTINCT pad) (OOC-7) and single COUNT(DISTINCT pad)
  // (OOC-6) must match the independent expected set cardinality (51) across
  // in-memory, low-budget, and force-spill for 1 worker and 4 workers.
  const std::vector<Expression> dup_aggs{
      make_cd_pad(), make_cd_pad(),
      std::make_shared<AggregateExpression>(
          AggregationType::kSum, ColumnValueExp(ColumnName("t", "k"))),
      std::make_shared<AggregateExpression>(
          AggregationType::kMax, ColumnValueExp(ColumnName("t", "k")))};
  const std::vector<Expression> single_aggs{
      make_cd_pad(),
      std::make_shared<AggregateExpression>(
          AggregationType::kCount, ColumnValueExp(ColumnName("t", "v"))),
      std::make_shared<AggregateExpression>(
          AggregationType::kBitXor, ColumnValueExp(ColumnName("t", "k")))};

  const int64_t expected_cd =
      static_cast<int64_t>(expected_distinct_pads.size());
  for (const size_t workers : {size_t{1}, size_t{4}}) {
    for (const auto& [budget, force] : std::vector<std::pair<size_t, bool>>{
             {0, false}, {65536, false}, {32768, true}}) {
      uint64_t dup_spill_bytes = 0;
      const std::vector<Row> dup_rows =
          run_case(dup_aggs, budget, force, workers, &dup_spill_bytes);
      if (force) {
        EXPECT_GT(dup_spill_bytes, 0U);
      }
      ASSERT_EQ(dup_rows.size(), 1U);
      EXPECT_EQ(dup_rows[0][0], Value("dddd"));
      EXPECT_EQ(dup_rows[0][1], Value(expected_cd));
      EXPECT_EQ(dup_rows[0][2], Value(expected_cd));
      EXPECT_EQ(dup_rows[0][3], Value(expected_sum_k));
      EXPECT_EQ(dup_rows[0][4], Value(expected_max_k));

      uint64_t single_spill_bytes = 0;
      const std::vector<Row> single_rows =
          run_case(single_aggs, budget, force, workers, &single_spill_bytes);
      if (force) {
        EXPECT_GT(single_spill_bytes, 0U);
      }
      ASSERT_EQ(single_rows.size(), 1U);
      EXPECT_EQ(single_rows[0][0], Value("dddd"));
      EXPECT_EQ(single_rows[0][1], Value(expected_cd));
      EXPECT_EQ(single_rows[0][2], Value(int64_t{256}));
      EXPECT_EQ(single_rows[0][3], Value(expected_xor_k));
    }
  }
}

TEST(PipelineP3bTest, Int64HashProbePrefiltersNullAndRuntimeFilterRows) {
  const Schema build_schema(
      "b", {Column("k", ValueType::kInt64), Column("bv", ValueType::kInt64)});
  const Schema probe_schema(
      "p", {Column("k", ValueType::kInt64), Column("pv", ValueType::kInt64)});
  const std::vector<Row> build_rows{
      Row({Value(int64_t{10}), Value(int64_t{100})}),
      Row({Value(int64_t{10}), Value(int64_t{101})}),
      Row({Value(int64_t{20}), Value(int64_t{200})}),
      Row({Value(int64_t{30}), Value(int64_t{300})}),
  };
  const auto rf = RuntimeFilterBuilder::FromKeys({10, 20, 30});

  auto make_join = [&](JoinKind kind, bool build_left, bool attach_rf) {
    OocHashJoinSpec spec;
    spec.kind = kind;
    spec.build_left = build_left;
    spec.left_schema = build_left ? build_schema : probe_schema;
    spec.right_schema = build_left ? probe_schema : build_schema;
    spec.left_cols = {0};
    spec.right_cols = {0};
    auto join_ctx = std::make_shared<OocHashJoinContext>(std::move(spec));
    OocHashBuildSink build_sink(join_ctx, "PrefilterBuild");
    PipelineContext pctx(nullptr, QueryMemoryGrant{});
    EXPECT_EQ(build_sink.Init(&pctx, 1), Status::kSuccess);
    DataChunk bchunk(build_schema, build_rows.size());
    for (const Row& br : build_rows) bchunk.Append(br);
    EXPECT_EQ(TestConsumeChunk(build_sink, &pctx, 0, bchunk), Status::kSuccess);
    EXPECT_TRUE(build_sink.Finalize(&pctx).HasValue());
    if (attach_rf) {
      join_ctx->runtime_filter = rf;
      join_ctx->dynamic_filter_published = false;
    }
    return join_ctx;
  };

  auto drain = [&](const std::shared_ptr<OocHashJoinContext>& join_ctx,
                   std::vector<DataChunk> chunks, size_t max_rows,
                   std::string* explain_out = nullptr) {
    PipelineContext pctx(nullptr, QueryMemoryGrant{});
    auto probe_src = MakeTestTileSource(std::move(chunks));
    OocAdaptiveHashProbeSource src(join_ctx, std::move(probe_src), {},
                                   "PrefilterProbe");
    EXPECT_EQ(src.Open(&pctx), Status::kSuccess);
    std::vector<Row> out;
    DataChunk ch;
    while (true) {
      auto has = TestNextChunk(src, &pctx, &ch, max_rows);
      EXPECT_TRUE(has.HasValue()) << has.GetStatus();
      if (!has.HasValue() || !has.Value()) break;
      for (size_t i = 0; i < ch.Size(); ++i) out.push_back(ch.RowAt(i));
    }
    if (explain_out != nullptr) {
      std::ostringstream oss;
      src.DumpExplain(oss, 0);
      *explain_out = oss.str();
    }
    return out;
  };

  // 200 rows: only 4 survive NULL and RF filtering (at indices 0, 70, 140,
  // 199), so compaction packs all 4 into a single FindBatch call instead of
  // probing 4 separate 64-row windows.
  DataChunk sparse(probe_schema, 200);
  size_t expected_nulls = 0;
  size_t expected_rf_rej = 0;
  for (int64_t i = 0; i < 200; ++i) {
    if (i == 0 || i == 140) {
      sparse.Append(Row({Value(int64_t{10}), Value(i)}));
    } else if (i == 70) {
      sparse.Append(Row({Value(int64_t{20}), Value(i)}));
    } else if (i == 199) {
      sparse.Append(Row({Value(int64_t{30}), Value(i)}));
    } else if (i % 3 == 0) {
      sparse.Append(Row({Value(), Value(i)}));
      ++expected_nulls;
    } else {
      sparse.Append(Row({Value(int64_t{1000 + i}), Value(i)}));
      ++expected_rf_rej;
    }
  }

  auto inner_ctx = make_join(JoinKind::kInner, false, true);
  std::string inner_dump;
  const auto inner_rows = drain(inner_ctx, {sparse}, 1024, &inner_dump);

  ASSERT_EQ(inner_rows.size(), 6U);
  EXPECT_EQ(inner_ctx->probe_stats.actual_probe_rows, 200U);
  EXPECT_EQ(inner_ctx->probe_stats.dynamic_filter_probe_rows, 200U);
  EXPECT_EQ(inner_ctx->probe_stats.dynamic_filter_null_rejected,
            expected_nulls);
  EXPECT_EQ(inner_ctx->probe_stats.dynamic_filter_rejected, expected_rf_rej);
  EXPECT_EQ(inner_ctx->probe_stats.jit_probe_batches, 1U) << inner_dump;

  // Suspending mid duplicate chain with max_rows=1 must keep row results and
  // filter accounting exact without double-counting lookahead rows.
  auto step_ctx = make_join(JoinKind::kInner, false, true);
  const auto step_rows = drain(step_ctx, {sparse}, 1);

  EXPECT_EQ(step_rows, inner_rows);
  EXPECT_EQ(step_ctx->probe_stats.actual_probe_rows, 200U);
  EXPECT_EQ(step_ctx->probe_stats.dynamic_filter_probe_rows, 200U);
  EXPECT_EQ(step_ctx->probe_stats.dynamic_filter_null_rejected, expected_nulls);
  EXPECT_EQ(step_ctx->probe_stats.dynamic_filter_rejected, expected_rf_rej);

  // All-rejected (NULL + RF-rejected) chunk never invokes FindBatch.
  DataChunk rejected(probe_schema, 80);
  for (int64_t i = 0; i < 80; ++i) {
    rejected.Append(i % 2 == 0 ? Row({Value(), Value(i)})
                               : Row({Value(int64_t{500 + i}), Value(i)}));
  }
  auto rej_ctx = make_join(JoinKind::kInner, false, true);
  const auto rej_rows = drain(rej_ctx, {rejected}, 1024);

  EXPECT_TRUE(rej_rows.empty());
  EXPECT_EQ(rej_ctx->probe_stats.jit_probe_batches, 0U);
  EXPECT_EQ(rej_ctx->probe_stats.dynamic_filter_null_rejected, 40U);
  EXPECT_EQ(rej_ctx->probe_stats.dynamic_filter_rejected, 40U);

  // Selection vector with repeated rows across semi, anti, null-aware anti,
  // and build-only outer (LEFT JOIN with build_left=true).
  DataChunk selected(probe_schema, 5);
  selected.Append(Row({Value(), Value(int64_t{0})}));
  selected.Append(Row({Value(int64_t{10}), Value(int64_t{1})}));
  selected.Append(Row({Value(int64_t{99}), Value(int64_t{2})}));
  selected.Append(Row({Value(int64_t{20}), Value(int64_t{3})}));
  selected.Append(Row({Value(), Value(int64_t{4})}));
  selected.SetSelection(std::array<uint32_t, 6>{0, 2, 1, 4, 1, 3});

  const auto semi_rows =
      drain(make_join(JoinKind::kSemi, false, true), {selected}, 1024);
  EXPECT_EQ(semi_rows, (std::vector<Row>{
                           Row({Value(int64_t{10}), Value(int64_t{1})}),
                           Row({Value(int64_t{10}), Value(int64_t{1})}),
                           Row({Value(int64_t{20}), Value(int64_t{3})}),
                       }));

  const auto anti_rows =
      drain(make_join(JoinKind::kAnti, false, true), {selected}, 1024);
  EXPECT_EQ(anti_rows, (std::vector<Row>{
                           Row({Value(), Value(int64_t{0})}),
                           Row({Value(int64_t{99}), Value(int64_t{2})}),
                           Row({Value(), Value(int64_t{4})}),
                       }));

  const auto naa_rows =
      drain(make_join(JoinKind::kNullAwareAnti, false, true), {selected}, 1024);
  EXPECT_EQ(naa_rows, (std::vector<Row>{
                          Row({Value(int64_t{99}), Value(int64_t{2})}),
                      }));

  const auto outer_rows =
      drain(make_join(JoinKind::kLeftOuter, true, true), {selected}, 1024);
  // Two probe rows with k=10 (x2 build) + one k=20 (x1 build) + unmatched
  // build row k=30 padded with NULL probe columns = 6 rows.
  ASSERT_EQ(outer_rows.size(), 6U);
  EXPECT_EQ(std::ranges::count_if(outer_rows,
                                  [](const Row& r) {
                                    return r[0] == Value(int64_t{30}) &&
                                           r[2].IsNull() && r[3].IsNull();
                                  }),
            1);
}

TEST(PipelineP3bTest, GroupAggSamplesMultiplicityWithoutSplittingDistinct) {
  std::vector<uint32_t> distinct_gids(kDefaultVectorSize);
  for (size_t i = 0; i < distinct_gids.size(); ++i) {
    distinct_gids[i] = static_cast<uint32_t>(i);
  }
  size_t eq_calls = 0;
  const auto always_eq = [&](size_t, size_t) {
    ++eq_calls;
    return true;
  };
  EXPECT_FALSE(PipelineStateBatch::HasRepeatedSample(
      distinct_gids.data(), 0, distinct_gids.size(), always_eq));
  EXPECT_EQ(eq_calls, 0U);

  // Same group ID (e.g. global aggregation) with distinct operands stops after
  // at most kSamplePairs probes instead of scanning all 1,024 rows.
  std::vector<uint32_t> zero_gids(kDefaultVectorSize, 0);
  EXPECT_FALSE(PipelineStateBatch::HasRepeatedSample(
      zero_gids.data(), 0, zero_gids.size(), [&](size_t, size_t) {
        ++eq_calls;
        return false;
      }));
  EXPECT_LE(eq_calls, PipelineStateBatch::kSamplePairs);

  // Power-of-two run lengths (2 and 8) must still be detected despite stride.
  std::vector<uint32_t> run2(kDefaultVectorSize);
  std::vector<uint32_t> run8(kDefaultVectorSize);
  for (size_t i = 0; i < kDefaultVectorSize; ++i) {
    run2[i] = static_cast<uint32_t>(i / 2);
    run8[i] = static_cast<uint32_t>(i / 8);
  }
  EXPECT_TRUE(PipelineStateBatch::HasRepeatedSample(
      run2.data(), 0, run2.size(), [](size_t, size_t) { return true; }));
  EXPECT_TRUE(PipelineStateBatch::HasRepeatedSample(
      run8.data(), 0, run8.size(), [](size_t, size_t) { return true; }));
  EXPECT_FALSE(PipelineStateBatch::HasRepeatedSample(
      zero_gids.data(), 0, 1, [](size_t, size_t) { return true; }));
  EXPECT_TRUE(PipelineStateBatch::HasRepeatedSample(
      zero_gids.data(), 0, 2, [](size_t, size_t) { return true; }));

  const Schema in_schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema out_schema(
      "o", {Column("k", ValueType::kInt64), Column("c", ValueType::kInt64),
            Column("s", ValueType::kInt64), Column("mn", ValueType::kInt64),
            Column("mx", ValueType::kInt64)});
  auto run_agg = [&](const DataChunk& chunk, std::string* dump_out) {
    std::vector<Expression> keys{ColumnValueExp(ColumnName("t", "k"))};
    std::vector<Expression> aggs{
        std::make_shared<AggregateExpression>(AggregationType::kCount, nullptr),
        std::make_shared<AggregateExpression>(
            AggregationType::kSum, ColumnValueExp(ColumnName("t", "v"))),
        std::make_shared<AggregateExpression>(
            AggregationType::kMin, ColumnValueExp(ColumnName("t", "v"))),
        std::make_shared<AggregateExpression>(
            AggregationType::kMax, ColumnValueExp(ColumnName("t", "v"))),
    };
    auto bindings = std::make_shared<StateBindings>();
    bindings->Define(&aggs[0]->AsAggregateExpression(), in_schema,
                     std::nullopt);
    for (size_t i = 1; i < aggs.size(); ++i) {
      bindings->Define(&aggs[i]->AsAggregateExpression(), in_schema, size_t{1});
    }
    bindings->Seal();
    OocGroupAggSink sink(in_schema, std::move(keys), std::move(aggs),
                         out_schema, "MultAgg");
    sink.BindReduction(HighRows{0},
                       HighMultiplicity{0, HighMultiplicity::Use::kRuns},
                       std::move(bindings));
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    EXPECT_EQ(sink.Init(&ctx, 1), Status::kSuccess);
    EXPECT_EQ(TestConsumeChunk(sink, &ctx, 0, chunk), Status::kSuccess);
    EXPECT_EQ(sink.Combine(&ctx), Status::kSuccess);
    auto src_or = sink.Finalize(&ctx);
    EXPECT_TRUE(src_or.HasValue()) << src_or.GetStatus();
    std::ostringstream oss;
    sink.DumpExplain(oss, 0);
    *dump_out = oss.str();
    std::vector<Row> rows;
    if (src_or.HasValue()) {
      auto src = src_or.MoveValue();
      EXPECT_EQ(src->Open(&ctx), Status::kSuccess);
      DataChunk out;
      while (true) {
        auto has = TestNextChunk(*src, &ctx, &out, kDefaultVectorSize);
        EXPECT_TRUE(has.HasValue()) << has.GetStatus();
        if (!has.HasValue() || !has.Value()) break;
        for (size_t i = 0; i < out.Size(); ++i) rows.push_back(out.RowAt(i));
      }
    }
    std::ranges::sort(rows, [](const Row& a, const Row& b) {
      return a[0].AsInt64() < b[0].AsInt64();
    });
    return rows;
  };

  DataChunk distinct_chunk(in_schema, kDefaultVectorSize);
  for (int64_t i = 0; i < static_cast<int64_t>(kDefaultVectorSize); ++i) {
    distinct_chunk.Append(Row({Value(i), Value(i * 3)}));
  }
  std::string distinct_dump;
  const auto distinct_rows = run_agg(distinct_chunk, &distinct_dump);

  ASSERT_EQ(distinct_rows.size(), kDefaultVectorSize);
  EXPECT_EQ(distinct_rows[0],
            Row({Value(int64_t{0}), Value(int64_t{1}), Value(int64_t{0}),
                 Value(int64_t{0}), Value(int64_t{0})}));
  EXPECT_EQ(distinct_rows.back(),
            Row({Value(int64_t{1023}), Value(int64_t{1}), Value(int64_t{3069}),
                 Value(int64_t{3069}), Value(int64_t{3069})}));
  EXPECT_NE(distinct_dump.find("folded_rows=0"), std::string::npos)
      << distinct_dump;
  if (JitInt64Kernels::Available() &&
      distinct_dump.find("jit_group_agg=") != std::string::npos) {
    EXPECT_NE(distinct_dump.find("[jit_group_agg=1]"), std::string::npos)
        << distinct_dump;
  }

  // Repeated RLE-like chunk with 4 runs of 256 identical rows (including a
  // NULL-value run) folds in a single 1,024-row window and saves 1,020 rows.
  DataChunk rle_chunk(in_schema, kDefaultVectorSize);
  for (int64_t i = 0; i < static_cast<int64_t>(kDefaultVectorSize); ++i) {
    const int64_t g = i / 256;
    const Value v = g == 2 ? Value() : Value(g * 10 + 5);
    rle_chunk.Append(Row({Value(g), v}));
  }
  std::string rle_dump;
  const auto rle_rows = run_agg(rle_chunk, &rle_dump);

  ASSERT_EQ(rle_rows.size(), 4U);
  EXPECT_EQ(rle_rows[0],
            Row({Value(int64_t{0}), Value(int64_t{256}), Value(int64_t{1280}),
                 Value(int64_t{5}), Value(int64_t{5})}));
  EXPECT_EQ(rle_rows[1],
            Row({Value(int64_t{1}), Value(int64_t{256}), Value(int64_t{3840}),
                 Value(int64_t{15}), Value(int64_t{15})}));
  EXPECT_EQ(rle_rows[2][0], Value(int64_t{2}));
  EXPECT_EQ(rle_rows[2][1], Value(int64_t{256}));
  EXPECT_TRUE(rle_rows[2][2].IsNull());
  EXPECT_TRUE(rle_rows[2][3].IsNull());
  EXPECT_TRUE(rle_rows[2][4].IsNull());
  EXPECT_EQ(rle_rows[3],
            Row({Value(int64_t{3}), Value(int64_t{256}), Value(int64_t{8960}),
                 Value(int64_t{35}), Value(int64_t{35})}));
  EXPECT_NE(rle_dump.find("folded_rows=1020"), std::string::npos) << rle_dump;
  if (JitInt64Kernels::Available() &&
      rle_dump.find("jit_group_agg=") != std::string::npos) {
    EXPECT_NE(rle_dump.find("[jit_group_agg=1]"), std::string::npos)
        << rle_dump;
  }
}

TEST(PipelineP3bTest, IndexOnlyScanAppliesAttachedRuntimeFiltersSoundly) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("ios_rf_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });

  Column ci_tag("ci_tag", ValueType::kVarChar);
  ci_tag.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column u_col("u", ValueType::kInt64);
  u_col.SetUnsigned(true);
  // Table columns intentionally differ from covering-index output positions:
  //   0: pad, 1: k (INT64), 2: d (DATE), 3: s (VARCHAR), 4: ci_tag, 5: u
  const Schema sc(
      "items", {Column("pad", ValueType::kInt64),
                Column("k", ValueType::kInt64), Column("d", ValueType::kDate),
                Column("s", ValueType::kVarChar), ci_tag, u_col});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, sc).GetStatus());
    // Output order of idx_cov: [0]=k(1), [1]=s(3), [2]=d(2), [3]=ci_tag(4),
    // [4]=u(5).
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "items",
        IndexSchema("idx_cov", {1}, {3, 2, 4, 5}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx.GetTable("items"));
    auto ins = [&](int64_t pad, Value k, Value d, Value s, Value ci,
                   uint64_t u) {
      ASSERT_SUCCESS(
          tbl->Insert(ctx.txn_,
                      Row({Value(pad), std::move(k), std::move(d), std::move(s),
                           std::move(ci),
                           Value(static_cast<int64_t>(u)).WithUnsigned()}))
              .GetStatus());
    };
    ins(1, Value(int64_t{10}), Value::DateFromDays(100), Value("alpha"),
        Value("Foo"), 1);
    ins(2, Value(int64_t{10}), Value::DateFromDays(101), Value("beta"),
        Value("BAR"), 2);
    ins(3, Value(int64_t{20}), Value::DateFromDays(200), Value("gamma"),
        Value("foo"), 3);
    ins(4, Value(int64_t{30}), Value::DateFromDays(300), Value(), Value("baz"),
        4);
    ins(5, Value(), Value::DateFromDays(100), Value("alpha"), Value("foo"), 5);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  auto drain_scan = [](IndexOnlyScan& scan) {
    std::vector<Row> rows;
    DataChunk ch;
    while (scan.NextBatch(&ch, 16) > 0) {
      for (size_t i = 0; i < ch.Size(); ++i) rows.push_back(ch.RowAt(i));
    }
    EXPECT_SUCCESS(scan.GetStatus());
    return rows;
  };

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ro.GetTable("items"));
  const Index& idx = tbl->GetIndex(0);

  // Key-column INT64 RF rejects non-matching and NULL keys, and records the
  // underlying table column slot (1, not output slot 0) in telemetry.
  {
    ResetRuntimeFilterPushdownTelemetry();
    const ScopeExit disable_tel(DisableRuntimeFilterPushdownTelemetry);
    auto rf = RuntimeFilterBuilder::FromKeys({10, 30});
    IndexOnlyScan scan(ro.txn_, *tbl, idx, Value(), Value(), true, nullptr, sc);
    EXPECT_FALSE(scan.AttachRuntimeFilter(rf, 0, ValueType::kDate));
    EXPECT_FALSE(scan.AttachRuntimeFilter(rf, 99, ValueType::kInt64));
    EXPECT_FALSE(scan.AttachRuntimeFilter(rf, 4, ValueType::kInt64));
    EXPECT_FALSE(scan.AttachRuntimeFilter(nullptr, 0, ValueType::kInt64));
    ASSERT_TRUE(scan.AttachRuntimeFilter(rf, 0, ValueType::kInt64));

    const auto rows = drain_scan(scan);
    // Late attachment after NextBatch must be refused.
    EXPECT_FALSE(scan.AttachRuntimeFilter(rf, 0, ValueType::kInt64));
    ASSERT_EQ(rows.size(), 3U);
    EXPECT_EQ(rows[0][0], Value(int64_t{10}));
    EXPECT_EQ(rows[1][0], Value(int64_t{10}));
    EXPECT_EQ(rows[2][0], Value(int64_t{30}));
    const auto tel = GetRuntimeFilterPushdownTelemetry();
    ASSERT_EQ(tel.size(), 1U);
    EXPECT_EQ(tel[0].columns, (std::vector<slot_t>{1}));
    EXPECT_EQ(tel[0].rejected_rows, 2U);
  }

  // INCLUDE-column VARCHAR RF combined with a key-only WHERE predicate across
  // duplicate keys (k=10 has "alpha" and "beta") must still filter every row
  // and reject NULLs.
  {
    StringRuntimeFilterBuilder sb(false);
    sb.Observe("beta");
    sb.Observe("gamma");
    auto srf = sb.Build();
    const Expression key_cond = BinaryExpressionExp(
        ColumnValueExp("k"), BinaryOperation::kGreaterThanEquals,
        ConstantValueExp(Value(int64_t{10})));
    IndexOnlyScan scan(ro.txn_, *tbl, idx, Value(), Value(), true, key_cond,
                       sc);
    ASSERT_TRUE(scan.AttachRuntimeFilter(srf, 1, ValueType::kVarChar));

    const auto rows = drain_scan(scan);
    ASSERT_EQ(rows.size(), 2U);
    EXPECT_EQ(rows[0][1], Value("beta"));
    EXPECT_EQ(rows[1][1], Value("gamma"));
  }

  // INCLUDE-column DATE RF at output slot 2 (table slot 2).
  {
    auto drf = RuntimeFilterBuilder::FromKeys({101, 200});
    IndexOnlyScan scan(ro.txn_, *tbl, idx, Value(), Value(), true, nullptr, sc);
    ASSERT_TRUE(scan.AttachRuntimeFilter(drf, 2, ValueType::kDate));

    const auto rows = drain_scan(scan);
    ASSERT_EQ(rows.size(), 2U);
    EXPECT_EQ(rows[0][2], Value::DateFromDays(101));
    EXPECT_EQ(rows[1][2], Value::DateFromDays(200));
  }

  // Case-insensitive column rejects a case-sensitive string RF (avoiding false
  // negatives) and accepts a case-insensitive string RF.
  {
    StringRuntimeFilterBuilder cs_b(false);
    cs_b.Observe("foo");
    StringRuntimeFilterBuilder ci_b(true);
    ci_b.Observe("foo");
    IndexOnlyScan scan(ro.txn_, *tbl, idx, Value(), Value(), true, nullptr, sc);
    EXPECT_FALSE(
        scan.AttachRuntimeFilter(cs_b.Build(), 3, ValueType::kVarChar));
    ASSERT_TRUE(scan.AttachRuntimeFilter(ci_b.Build(), 3, ValueType::kVarChar));

    const auto rows = drain_scan(scan);
    EXPECT_EQ(rows.size(), 3U);
  }

  // RejectAll RF short-circuits cleanly to 0 rows.
  {
    RuntimeFilterBuilder empty_b;
    auto reject_all = empty_b.Build(/*allow_reject_all=*/true);
    ASSERT_TRUE(reject_all && reject_all->RejectsAll());
    IndexOnlyScan scan(ro.txn_, *tbl, idx, Value(), Value(), true, nullptr, sc);
    ASSERT_TRUE(scan.AttachRuntimeFilter(reject_all, 0, ValueType::kInt64));

    EXPECT_TRUE(drain_scan(scan).empty());
  }
  ASSERT_SUCCESS(ro.Abort());

  // SQL-level covering-index join regression test (including NULLs & dupes).
  {
    SqlEngine eng(*db);
    TransactionContext w = db->BeginContext();
    for (const char* stmt : {
             "CREATE TABLE probe_keys (pk INT64);",
             "INSERT INTO probe_keys VALUES (10), (30), (NULL);",
         }) {
      auto stmt_res = eng.Execute(w, stmt);
      ASSERT_SUCCESS(stmt_res.GetStatus()) << stmt << ": " << eng.LastError();
      (void)stmt_res.Value().Collect();
      ASSERT_SUCCESS(stmt_res.Value().GetStatus()) << stmt;
    }
    ASSERT_SUCCESS(w.PreCommit());

    TransactionContext q = db->BeginReadOnlyContext();
    auto res = eng.Execute(
        q,
        "SELECT i.k, i.s FROM items i JOIN probe_keys p ON i.k = p.pk "
        "ORDER BY i.k, i.s;");
    ASSERT_SUCCESS(res.GetStatus()) << eng.LastError();
    const auto rows = res.Value().Collect();
    ASSERT_SUCCESS(res.Value().GetStatus());
    ASSERT_EQ(rows.size(), 3U);
    EXPECT_EQ(rows[0], Row({Value(int64_t{10}), Value("alpha")}));
    EXPECT_EQ(rows[1], Row({Value(int64_t{10}), Value("beta")}));
    EXPECT_EQ(rows[2][0], Value(int64_t{30}));
    EXPECT_TRUE(rows[2][1].IsNull());
    ASSERT_SUCCESS(q.Abort());
  }
}

TEST(PipelineP3bTest, GroupAggAnyValueParallelConsumeAndSpill) {
  constexpr auto kCi = static_cast<uint8_t>(Collation::kCaseInsensitive);
  Column g_col("g", ValueType::kVarChar);
  g_col.SetCollation(kCi);
  Column s_col("s", ValueType::kVarChar);
  s_col.SetCollation(kCi);
  const Schema in_schema("t", {g_col, s_col, Column("v", ValueType::kInt64)});
  const Schema out_schema("o", {g_col, Column("cnt", ValueType::kInt64), s_col,
                                Column("sv", ValueType::kInt64)});
  auto ci_val = [](const char* text) {
    Value v(text);
    v.SetCollation(kCi);
    return v;
  };
  auto check_parallel = [&](std::shared_ptr<AggregateExpression> agg) {
    const Schema one_out("o", {g_col, s_col});
    OocGroupAggSink sink(in_schema, {ColumnValueExp("g")},
                         std::vector<const AggregateExpression*>{agg.get()},
                         one_out);
    return sink.SupportsParallelConsume();
  };

  auto plain = std::make_shared<AggregateExpression>(
      AggregationType::kAnyValue, ColumnValueExp("s"), false);
  auto filtered = std::make_shared<AggregateExpression>(
      AggregationType::kAnyValue, ColumnValueExp("s"), false);
  filtered->SetWhereFilter(
      BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{0}))));
  auto distinct = std::make_shared<AggregateExpression>(
      AggregationType::kAnyValue, ColumnValueExp("s"), true);
  auto having_max = std::make_shared<AggregateExpression>(
      AggregationType::kAnyValue, ColumnValueExp("s"), false);
  having_max->SetHaving(AggregateHavingModifier::kMax, ColumnValueExp("v"));
  auto ordered = std::make_shared<AggregateExpression>(
      AggregationType::kAnyValue, ColumnValueExp("s"), false);
  ordered->SetInnerOrderBy({WindowOrderTerm{.expression = ColumnValueExp("v"),
                                            .ascending = true,
                                            .nulls_first = true}});
  auto limited = std::make_shared<AggregateExpression>(
      AggregationType::kAnyValue, ColumnValueExp("s"), false);
  limited->SetInnerLimit(1);
  auto nested = std::make_shared<AggregateExpression>(
      AggregationType::kAnyValue, ColumnValueExp("s"), false);
  nested->SetInnerGroupBy({ColumnValueExp("v")});

  EXPECT_TRUE(check_parallel(plain));
  EXPECT_TRUE(check_parallel(filtered));
  EXPECT_FALSE(check_parallel(distinct));
  EXPECT_FALSE(check_parallel(having_max));
  EXPECT_FALSE(check_parallel(ordered));
  EXPECT_FALSE(check_parallel(limited));
  EXPECT_FALSE(check_parallel(nested));

  auto drain_source = [](PipelineContext* ctx,
                         const std::shared_ptr<PipelineSource>& src) {
    EXPECT_SUCCESS(src->Open(ctx));
    std::vector<Row> rows;
    DataChunk chunk;
    for (;;) {
      auto more = TestNextChunk(*src, ctx, &chunk, 256);
      EXPECT_SUCCESS(more.GetStatus());
      if (!more.HasValue() || !more.Value()) break;
      for (size_t r = 0; r < chunk.Size(); ++r) rows.push_back(chunk.RowAt(r));
    }
    return rows;
  };

  // Grouped 4-worker merge (in-memory and forced-spill) with NULL-only,
  // mixed-NULL, multi-valued, und:ci collation, and post-merge HAVING.
  auto cnt_star = std::make_shared<AggregateExpression>(AggregationType::kCount,
                                                        nullptr, false);
  auto sum_v = std::make_shared<AggregateExpression>(
      AggregationType::kSum, ColumnValueExp("v"), false);
  for (bool spill : {false, true}) {
    SCOPED_TRACE(spill ? "spill" : "memory");
    const TestKnobsGuard knobs(spill ? (64ULL << 10) : 0, spill);
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 4);
    OocGroupAggSink sink(in_schema, {ColumnValueExp("g")},
                         std::vector<const AggregateExpression*>{
                             cnt_star.get(), plain.get(), sum_v.get()},
                         out_schema);
    sink.SetHavingPredicate(BinaryExpressionExp(
        ColumnValueExp("cnt"), BinaryOperation::kGreaterThanEquals,
        ConstantValueExp(Value(int64_t{2}))));
    ASSERT_TRUE(sink.SupportsParallelConsume());
    ASSERT_SUCCESS(sink.Init(&ctx, 4));

    auto push = [&](size_t wid, std::initializer_list<Row> rows) {
      DataChunk ch(in_schema, rows.size());
      for (const Row& r : rows) ch.Append(r);
      ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, wid, ch));
      if (spill) ASSERT_SUCCESS(sink.OnSpillRequested(&ctx, wid));
    };
    push(0, {Row({ci_val("alpha"), Value(), Value(int64_t{1})}),
             Row({ci_val("beta"), ci_val("Keep"), Value(int64_t{10})}),
             Row({ci_val("nulls"), Value(), Value(int64_t{1})}),
             Row({ci_val("multi"), ci_val("One"), Value(int64_t{2})})});
    push(1, {Row({ci_val("Beta"), Value(), Value(int64_t{20})}),
             Row({ci_val("NULLS"), Value(), Value(int64_t{1})}),
             Row({ci_val("MULTI"), ci_val("Two"), Value(int64_t{3})})});
    push(2, {Row({ci_val("ALPHA"), ci_val("First"), Value(int64_t{2})}),
             Row({ci_val("nulls"), Value(), Value(int64_t{1})}),
             Row({ci_val("multi"), Value(), Value(int64_t{4})})});
    push(3, {Row({ci_val("Alpha"), Value(), Value(int64_t{3})}),
             Row({ci_val("nulls"), Value(), Value(int64_t{1})}),
             Row({ci_val("single"), ci_val("Solo"), Value(int64_t{99})})});

    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    const auto rows = drain_source(&ctx, src);
    if (spill) EXPECT_GT(ctx.spill_store.Stats().bytes_written, 0U);

    ASSERT_EQ(rows.size(), 4U);
    std::unordered_map<std::string, Row> by_key;
    for (const Row& r : rows) {
      std::string k(r[0].value.varchar_value);
      std::ranges::transform(k, k.begin(), [](unsigned char c) {
        return static_cast<char>(std::tolower(c));
      });
      by_key.emplace(std::move(k), r);
    }
    ASSERT_TRUE(by_key.contains("alpha"));
    EXPECT_EQ(by_key.at("alpha")[1], Value(int64_t{3}));
    EXPECT_EQ(by_key.at("alpha")[2].value.varchar_value, "First");
    EXPECT_EQ(by_key.at("alpha")[2].Collation(), kCi);
    EXPECT_EQ(by_key.at("alpha")[3], Value(int64_t{6}));

    ASSERT_TRUE(by_key.contains("beta"));
    EXPECT_EQ(by_key.at("beta")[1], Value(int64_t{2}));
    EXPECT_EQ(by_key.at("beta")[2].value.varchar_value, "Keep");
    EXPECT_EQ(by_key.at("beta")[2].Collation(), kCi);
    EXPECT_EQ(by_key.at("beta")[3], Value(int64_t{30}));

    ASSERT_TRUE(by_key.contains("nulls"));
    EXPECT_EQ(by_key.at("nulls")[1], Value(int64_t{4}));
    EXPECT_TRUE(by_key.at("nulls")[2].IsNull());
    EXPECT_EQ(by_key.at("nulls")[3], Value(int64_t{4}));

    ASSERT_TRUE(by_key.contains("multi"));
    EXPECT_EQ(by_key.at("multi")[1], Value(int64_t{3}));
    ASSERT_FALSE(by_key.at("multi")[2].IsNull());
    const std::string_view mv = by_key.at("multi")[2].value.varchar_value;
    EXPECT_TRUE(mv == "One" || mv == "Two") << mv;
    EXPECT_EQ(by_key.at("multi")[3], Value(int64_t{9}));
  }

  // >4096 partial groups triggers the parallel radix merge path (FD-style).
  {
    constexpr int64_t kGroups = 5000;
    const Schema fd_in("fd", {Column("k", ValueType::kInt64),
                              Column("s", ValueType::kVarChar)});
    const Schema fd_out("o", {Column("k", ValueType::kInt64),
                              Column("s", ValueType::kVarChar)});
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 4);
    OocGroupAggSink sink(fd_in, {ColumnValueExp("k")},
                         std::vector<const AggregateExpression*>{plain.get()},
                         fd_out);
    ASSERT_SUCCESS(sink.Init(&ctx, 4));
    for (size_t wid = 0; wid < 4; ++wid) {
      for (int64_t base = 0; base < kGroups; base += 1000) {
        const int64_t end = std::min<int64_t>(kGroups, base + 1000);
        DataChunk ch(fd_in, static_cast<size_t>(end - base));
        for (int64_t k = base; k < end; ++k) {
          const bool has_val = (wid == 0 && (k % 2 == 1)) ||
                               (wid == 1 && (k % 2 == 0)) ||
                               (wid == 3 && (k % 5 == 0));
          ch.Append(Row(
              {Value(k), has_val ? Value("v_" + std::to_string(k)) : Value()}));
        }
        ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, wid, ch));
      }
    }
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    const auto rows = drain_source(&ctx, src);
    ASSERT_EQ(rows.size(), static_cast<size_t>(kGroups));
    for (const Row& r : rows) {
      EXPECT_EQ(r[1], Value("v_" + std::to_string(r[0].AsInt64())));
    }
  }

  // Ungrouped 4-worker ANY_VALUE: mixed-NULL, all-NULL, and empty input.
  {
    const Schema u_out("o", {s_col});
    for (int mode = 0; mode < 3; ++mode) {
      SCOPED_TRACE(mode);
      PipelineContext ctx(nullptr, QueryMemoryGrant{}, 4);
      OocGroupAggSink sink(in_schema, {},
                           std::vector<const AggregateExpression*>{plain.get()},
                           u_out);
      ASSERT_SUCCESS(sink.Init(&ctx, 4));
      if (mode != 2) {
        for (size_t wid = 0; wid < 4; ++wid) {
          DataChunk ch(in_schema, 1);
          Value val = (mode == 0 && wid == 2) ? ci_val("Only") : Value();
          ch.Append(Row({ci_val("g"), std::move(val), Value(int64_t{1})}));
          ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, wid, ch));
        }
      }
      ASSERT_SUCCESS(sink.Combine(&ctx));
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                            sink.Finalize(&ctx));
      const auto rows = drain_source(&ctx, src);
      ASSERT_EQ(rows.size(), 1U);
      if (mode == 0) {
        EXPECT_EQ(rows[0][0].value.varchar_value, "Only");
      } else {
        EXPECT_TRUE(rows[0][0].IsNull());
      }
    }
  }
}

TEST(PipelineP3bTest, BoundedScalarAggregateSkipsPreReservedGrant) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("scalar_grant_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kDouble)});
  {
    auto w = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(w, schema).GetStatus());
    ASSERT_SUCCESS(w.PreCommit());
  }

  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "t"));
  const TableStatistics ts = TableStatistics(schema).ScaleToRows(17000);
  Plan scan = std::make_shared<FullScanPlan>(tbl, ts);
  auto make_scalar = [&](Plan child, AggregationType type, Expression arg,
                         bool distinct, AggregationStrategy strategy) -> Plan {
    std::vector<NamedExpression> aggs;
    aggs.emplace_back("a", std::make_shared<AggregateExpression>(
                               type, std::move(arg), distinct));
    return std::make_shared<AggregationPlan>(std::move(child), std::move(aggs),
                                             strategy);
  };

  // Pure O(1) ungrouped scalar aggregates (both kHash and kStream, with an
  // outer projection, and on retained HighQuery replay) skip pre-reserving a
  // multi-worker query grant while keeping requested_dop intact.
  for (AggregationStrategy strategy :
       {AggregationStrategy::kHash, AggregationStrategy::kStream}) {
    Plan agg = make_scalar(scan, AggregationType::kSum, ColumnValueExp("t.v"),
                           false, strategy);
    Plan proj = std::make_shared<ProjectionPlan>(
        agg, std::vector<NamedExpression>{
                 {"out", BinaryExpressionExp(ColumnValueExp("a"),
                                             BinaryOperation::kAdd,
                                             ConstantValueExp(Value(0.0)))}});
    PipelineLoweringOptions opts;
    opts.requested_dop = PipelineLoweringOptions::kAutoDop;
    std::optional<HighQuery> retained;
    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                          PipelineLowering::Lower(proj, ro, opts, &retained));
    ASSERT_EQ(graph.stages.size(), 2U);
    EXPECT_EQ(graph.estimated_grant_bytes, 0U);
    EXPECT_EQ(graph.min_grant_bytes, 0U);
    ASSERT_TRUE(retained.has_value());
    PipelineGraph replay;
    replay.SetAutoDop(retained->memory);
    ASSERT_SUCCESS(PipelineLowering::LowerHigh(*retained, ro, &replay));
    EXPECT_EQ(replay.estimated_grant_bytes, 0U);
    EXPECT_EQ(replay.min_grant_bytes, 0U);
    EXPECT_EQ(replay.requested_dop, graph.requested_dop);
  }

  // DISTINCT, collection, and grouped aggregates retain a query grant.
  Plan count_distinct =
      make_scalar(scan, AggregationType::kCount, ColumnValueExp("t.v"), true,
                  AggregationStrategy::kHash);
  Plan array_agg =
      make_scalar(scan, AggregationType::kArrayAgg, ColumnValueExp("t.v"),
                  false, AggregationStrategy::kHash);
  AggregatePayload grouped_payload;
  grouped_payload.group_keys = {{"k", ColumnValueExp("t.k")}};
  grouped_payload.aggregates = {
      {"s", std::make_shared<AggregateExpression>(
                AggregationType::kSum, ColumnValueExp("t.v"), false)}};
  Plan grouped =
      std::make_shared<HashAggregatePlan>(scan, std::move(grouped_payload));

  // Buffering Stage 0 sources (reservoir sample, lazy cross join) also keep
  // their query grant even under a pure scalar COUNT(*).
  TableSampleSpec res_spec;
  res_spec.method = TableSampleMethod::kReservoir;
  res_spec.unit = TableSampleUnit::kRows;
  res_spec.size = ConstantValueExp(Value(int64_t{100}));
  Plan count_over_reservoir = make_scalar(
      std::make_shared<SamplePlan>(scan, res_spec), AggregationType::kCount,
      ColumnValueExp("*"), false, AggregationStrategy::kHash);
  const Schema r_schema("r", {Column("x", ValueType::kInt64)});
  Plan r_vals = std::make_shared<ValuesPlan>(
      r_schema, std::vector<Row>{Row({Value(int64_t{1})})});
  Plan cross = std::make_shared<ProductPlan>(scan, r_vals);
  Plan count_over_cross =
      make_scalar(cross, AggregationType::kCount, ColumnValueExp("*"), false,
                  AggregationStrategy::kHash);

  for (const Plan& plan : {count_distinct, array_agg, grouped,
                           count_over_reservoir, count_over_cross}) {
    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                          PipelineLowering::Lower(plan, ro));
    EXPECT_GT(graph.estimated_grant_bytes, 0U);
    EXPECT_GT(graph.min_grant_bytes, 0U);
  }
  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3bTest, NativeTemporalHashJoinInMemoryAndForcedSpill) {
  const Schema l_schema(
      "l",
      {Column("ts", ValueType::kTimestamp), Column("dt", ValueType::kDatetime),
       Column("tm", ValueType::kTime), Column("iv", ValueType::kInterval),
       Column("lid", ValueType::kInt64)});
  const Schema r_schema(
      "r",
      {Column("ts", ValueType::kTimestamp), Column("dt", ValueType::kDatetime),
       Column("tm", ValueType::kTime), Column("iv", ValueType::kInterval),
       Column("rid", ValueType::kInt64)});
  const auto make_row = [](int64_t id, int kind) {
    if (kind < 0) return Row({Value(), Value(), Value(), Value(), Value(id)});
    const TimestampValue ts{kind == 0 ? -1 : (kind == 1 ? -1 : 100),
                            kind == 0 ? 0 : (kind == 1 ? 999'999'999 : 7), 0};
    const TimestampValue dt{kind == 0 ? -2 : (kind == 1 ? -2 : 200),
                            kind == 0 ? 5 : (kind == 1 ? 6 : 0), 0};
    const int64_t tm = kind == 0 ? 0 : (kind == 1 ? kTimeMaxNanos : 42'000);
    const IntervalValue iv{kind == 2 ? 1 : -1, kind == 0 ? 0 : 1,
                           kind == 1 ? -99 : 0};
    return Row({Value::Timestamp(ts), Value::Datetime(dt),
                Value::TimeFromNanos(tm), Value::Interval(iv), Value(id)});
  };
  const std::vector<Row> left = {make_row(1, 0), make_row(2, 1),
                                 make_row(3, -1), make_row(4, 2)};
  const std::vector<Row> right = {make_row(10, 1), make_row(20, 0),
                                  make_row(30, -1), make_row(40, 0)};

  const auto run_join = [&](std::vector<slot_t> keys, JoinKind kind,
                            bool null_safe, bool spill) {
    TestKnobsGuard knobs(spill ? (64ULL << 10) : 0, spill);
    OocHashJoinSpec spec;
    spec.left_cols = keys;
    spec.right_cols = keys;
    spec.left_schema = l_schema;
    spec.right_schema = r_schema;
    spec.kind = kind;
    spec.key_null_safe.assign(keys.size(), null_safe);
    spec.build_left = false;
    auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
    auto build = std::make_shared<OocHashBuildSink>(jctx, "Build");
    PipelineGraph g;
    g.output_schema = l_schema + r_schema;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "Build",
        .source = std::make_shared<RowVectorSource>(right),
        .operators = {},
        .sink = std::move(build),
        .output_binding = nullptr,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "Probe",
        .source = std::make_shared<OocAdaptiveHashProbeSource>(
            jctx, std::make_shared<RowVectorSource>(left),
            std::vector<std::shared_ptr<PipelineOperator>>{}, "Probe"),
        .operators = {},
        .sink = nullptr,
        .output_binding = nullptr,
    });
    PipelineExecutor exec(nullptr, std::move(g));
    std::vector<Row> out = DrainExecutor(&exec);
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess)
        << exec.GetStatus().GetMessage();
    if (spill) EXPECT_TRUE(jctx->spilled);
    std::vector<std::pair<int64_t, int64_t>> pairs;
    for (const Row& r : out) {
      pairs.emplace_back(r[4].value.int_value,
                         r[9].IsNull() ? -1 : r[9].value.int_value);
    }
    std::sort(pairs.begin(), pairs.end());
    return pairs;
  };

  using Pairs = std::vector<std::pair<int64_t, int64_t>>;
  const Pairs expected_inner{{1, 20}, {1, 40}, {2, 10}};
  const Pairs expected_left{{1, 20}, {1, 40}, {2, 10}, {3, -1}, {4, -1}};
  const Pairs expected_null_safe{{1, 20}, {1, 40}, {2, 10}, {3, 30}};
  for (bool spill : {false, true}) {
    for (slot_t k = 0; k < 4; ++k) {
      SCOPED_TRACE(::testing::Message() << "key=" << k << " spill=" << spill);
      EXPECT_EQ(run_join({k}, JoinKind::kInner, false, spill), expected_inner);
      EXPECT_EQ(run_join({k}, JoinKind::kLeftOuter, false, spill),
                expected_left);
      EXPECT_EQ(run_join({k}, JoinKind::kInner, true, spill),
                expected_null_safe);
    }
    EXPECT_EQ(run_join({0, 1, 2, 3}, JoinKind::kInner, false, spill),
              expected_inner);
  }
}

TEST(PipelineP3bTest, NativeTemporalGroupAggSortDistinctSetOpInMemoryAndSpill) {
  const Schema schema(
      "t",
      {Column("ts", ValueType::kTimestamp), Column("dt", ValueType::kDatetime),
       Column("tm", ValueType::kTime), Column("iv", ValueType::kInterval)});
  const Value ts0 = Value::Timestamp({-1, 0, 0});
  const Value ts1 = Value::Timestamp({-1, 500, 0});
  const Value dt0 = Value::Datetime({0, 0, 0});
  const Value dt1 = Value::Datetime({10, 1, 0});
  const Value tm0 = Value::TimeFromNanos(100);
  const Value tm1 = Value::TimeFromNanos(kTimeMaxNanos);
  const Value iv0 = Value::Interval({-1, 2, -3});
  const Value iv1 = Value::Interval({-1, 2, 4});

  const std::vector<Row> rows = {
      Row({ts1, dt1, tm1, iv1}), Row({ts0, dt0, tm0, iv0}),
      Row({ts1, dt1, tm1, iv1}), Row({Value(), Value(), Value(), Value()}),
      Row({ts0, dt0, tm0, iv0}), Row({Value(), Value(), Value(), Value()}),
  };
  const auto sort_rows = [](std::vector<Row>& v) {
    std::sort(v.begin(), v.end(), [](const Row& a, const Row& b) {
      for (size_t c = 0; c < a.Count(); ++c) {
        if (const int cmp = CompareForOrderBy(a[c], b[c]); cmp != 0)
          return cmp < 0;
      }
      return false;
    });
  };

  // Compact kTime GROUP BY + COUNT/MIN/MAX (2-worker Combine + forced spill).
  const Schema tm_in(
      "t", {Column("k", ValueType::kTime), Column("v", ValueType::kTime)});
  const Schema tm_out(
      "g", {Column("k", ValueType::kTime), Column("c", ValueType::kInt64),
            Column("mn", ValueType::kTime), Column("mx", ValueType::kTime)});
  for (bool spill : {false, true}) {
    TestKnobsGuard knobs(spill ? (64ULL << 10) : 0, spill);
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    OocGroupAggSink sink(
        tm_in, {ColumnValueExp("k")},
        std::vector<Expression>{
            AggregateExpressionExp(AggregationType::kCount,
                                   ColumnValueExp("*")),
            AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("v")),
            AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("v"))},
        tm_out);
    ASSERT_SUCCESS(sink.Init(&ctx, 2));
    DataChunk c0(tm_in), c1(tm_in);
    c0.Append(Row({tm0, Value::TimeFromNanos(500)}));
    c0.Append(Row({tm0, Value::TimeFromNanos(100)}));
    c0.Append(Row({Value(), Value()}));
    c1.Append(Row({tm0, tm1}));
    c1.Append(Row({tm1, Value::TimeFromNanos(0)}));
    c1.Append(Row({Value(), Value::TimeFromNanos(7)}));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, c0));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 1, c1));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(src->Open(&ctx));
    std::vector<Row> actual;
    DataChunk batch;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &batch, 64));
      if (!more) break;
      for (size_t r = 0; r < batch.Size(); ++r)
        actual.push_back(batch.RowAt(r));
      batch.Reset();
    }
    sort_rows(actual);
    const std::vector<Row> expected = {
        Row({Value(), Value(int64_t{2}), Value::TimeFromNanos(7),
             Value::TimeFromNanos(7)}),
        Row({tm0, Value(int64_t{3}), Value::TimeFromNanos(100), tm1}),
        Row({tm1, Value(int64_t{1}), Value::TimeFromNanos(0),
             Value::TimeFromNanos(0)}),
    };
    EXPECT_EQ(actual, expected) << "spill=" << spill;
  }

  // 4-type GROUP BY + COUNT(*), Sort, Distinct, and SetOp (in-mem & spill).
  const Schema g_out(
      "g",
      {Column("ts", ValueType::kTimestamp), Column("dt", ValueType::kDatetime),
       Column("tm", ValueType::kTime), Column("iv", ValueType::kInterval),
       Column("c", ValueType::kInt64)});
  const std::vector<Row> other_rows = {
      Row({ts0, dt0, tm0, iv0}),
      Row({ts1, dt0, tm0, iv1}),
  };
  for (bool spill : {false, true}) {
    SCOPED_TRACE(::testing::Message() << "spill=" << spill);
    TestKnobsGuard knobs(spill ? (64ULL << 10) : 0, spill);

    Status st;
    auto agg = std::make_shared<OocGroupAggSink>(
        schema,
        std::vector<Expression>{ColumnValueExp("ts"), ColumnValueExp("dt"),
                                ColumnValueExp("tm"), ColumnValueExp("iv")},
        std::vector<Expression>{AggregateExpressionExp(AggregationType::kCount,
                                                       ColumnValueExp("*"))},
        g_out);
    auto agg_rows = ExecuteSink(g_out, rows, agg, &st);
    ASSERT_SUCCESS(st);
    sort_rows(agg_rows);
    EXPECT_EQ(agg_rows,
              (std::vector<Row>{
                  Row({Value(), Value(), Value(), Value(), Value(int64_t{2})}),
                  Row({ts0, dt0, tm0, iv0, Value(int64_t{2})}),
                  Row({ts1, dt1, tm1, iv1, Value(int64_t{2})}),
              }));

    auto sort_sink = std::make_shared<OocSortSink>(
        std::vector<OocSortSink::KeySpec>{{.expression = ColumnValueExp("ts"),
                                           .ascending = true,
                                           .nulls_first = true,
                                           .column_slot = 0}},
        schema);
    auto sorted = ExecuteSink(schema, rows, sort_sink, &st);
    ASSERT_SUCCESS(st);
    ASSERT_EQ(sorted.size(), 6U);
    EXPECT_TRUE(sorted[0][0].IsNull());
    EXPECT_EQ(sorted[2][0], ts0);
    EXPECT_EQ(sorted[4][0], ts1);

    auto dist = std::make_shared<OocDistinctSink>(schema);
    auto dist_rows = ExecuteSink(schema, rows, dist, &st);
    ASSERT_SUCCESS(st);
    sort_rows(dist_rows);
    EXPECT_EQ(dist_rows.size(), 3U);

    // 1-col kTime DISTINCT exercises int_seen prefilter.
    const Schema one_tm("t", {Column("tm", ValueType::kTime)});
    auto tm_dist = std::make_shared<OocDistinctSink>(one_tm);
    auto tm_dist_rows = ExecuteSink(
        one_tm,
        {Row({tm0}), Row({tm1}), Row({tm0}), Row({Value()}), Row({Value()})},
        tm_dist, &st);
    ASSERT_SUCCESS(st);
    EXPECT_EQ(tm_dist_rows.size(), 3U);

    auto run_setop = [&](SetOperationKind op, const Schema& sc,
                         const std::vector<Row>& a, const std::vector<Row>& b) {
      auto coord = std::make_shared<OocSetOpCoordinator>(
          op, sc, std::vector<Schema>{sc, sc});
      auto binding = std::make_shared<DeferredPipelineSource>("SetOut");
      PipelineGraph g;
      g.output_schema = sc;
      g.stages.push_back(PipelineStage{
          .id = 0,
          .name = "L",
          .source = std::make_shared<RowVectorSource>(a),
          .operators = {},
          .sink = std::make_shared<OocSetOpInputSink>(coord, 0, false, nullptr),
          .output_binding = nullptr});
      g.stages.push_back(PipelineStage{
          .id = 1,
          .name = "R",
          .source = std::make_shared<RowVectorSource>(b),
          .operators = {},
          .sink = std::make_shared<OocSetOpInputSink>(coord, 1, true, nullptr),
          .output_binding = binding});
      g.stages.push_back(PipelineStage{.id = 2,
                                       .name = "Root",
                                       .source = binding,
                                       .operators = {},
                                       .sink = nullptr,
                                       .output_binding = nullptr});
      PipelineExecutor exec(nullptr, std::move(g));
      auto out = DrainExecutor(&exec);
      EXPECT_EQ(exec.GetStatus(), Status::kSuccess)
          << exec.GetStatus().GetMessage();
      sort_rows(out);
      return out;
    };
    EXPECT_EQ(
        run_setop(SetOperationKind::kUnion, schema, rows, other_rows).size(),
        4U);
    EXPECT_EQ(run_setop(SetOperationKind::kIntersect, schema, rows, other_rows),
              (std::vector<Row>{Row({ts0, dt0, tm0, iv0})}));
    EXPECT_EQ(
        run_setop(SetOperationKind::kExcept, schema, rows, other_rows).size(),
        2U);
    EXPECT_EQ(run_setop(SetOperationKind::kIntersect, one_tm,
                        {Row({tm0}), Row({tm1}), Row({Value()})},
                        {Row({tm1}), Row({Value()})}),
              (std::vector<Row>{Row({Value()}), Row({tm1})}));
  }
}

TEST(PipelineP3bTest, NativeTemporalWindowInMemoryAndForcedSpill) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3b_temporal_win_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ro = db->BeginReadOnlyContext();
  const Schema in_schema(
      "t",
      {Column("id", ValueType::kInt64), Column("iv", ValueType::kInterval),
       Column("ts", ValueType::kTimestamp), Column("dt", ValueType::kDatetime),
       Column("tm", ValueType::kTime)});
  const Schema out_schema(
      "w",
      {Column("id", ValueType::kInt64), Column("iv", ValueType::kInterval),
       Column("ts", ValueType::kTimestamp), Column("dt", ValueType::kDatetime),
       Column("tm", ValueType::kTime), Column("rn", ValueType::kInt64),
       Column("mn", ValueType::kTime), Column("mx", ValueType::kTime)});
  const Value p0 = Value::Interval({0, 1, 0});
  const Value p1 = Value::Interval({0, 1, 1});
  const std::vector<Row> input = {
      Row({Value(int64_t{1}), p0, Value::Timestamp({-1, 500, 0}),
           Value::Datetime({0, 0, 0}), Value::TimeFromNanos(300)}),
      Row({Value(int64_t{2}), p0, Value::Timestamp({-1, 100, 0}),
           Value::Datetime({0, 0, 0}), Value::TimeFromNanos(900)}),
      Row({Value(int64_t{3}), p0, Value::Timestamp({-1, 500, 0}),
           Value::Datetime({0, 9, 0}), Value::TimeFromNanos(100)}),
      Row({Value(int64_t{4}), p1, Value::Timestamp({0, 0, 0}),
           Value::Datetime({0, 0, 0}), Value::TimeFromNanos(kTimeMaxNanos)}),
  };

  auto make_call = [](const char* fn, std::vector<Expression> args) {
    auto c = std::make_shared<WindowFunctionCallExpression>();
    c->function = fn;
    c->args = std::move(args);
    c->partition_by = {ColumnValueExp("iv")};
    c->order_by = {
        WindowOrderTerm{.expression = ColumnValueExp("ts"), .ascending = true},
        WindowOrderTerm{.expression = ColumnValueExp("dt"), .ascending = false},
    };
    return c;
  };
  const std::vector<NamedExpression> outputs = {
      {"rn", make_call("ROW_NUMBER", {})},
      {"mn", make_call("MIN", {ColumnValueExp("tm")})},
      {"mx", make_call("MAX", {ColumnValueExp("tm")})},
  };

  std::vector<Row> in_mem;
  for (bool spill : {false, true}) {
    SCOPED_TRACE(::testing::Message() << "spill=" << spill);
    TestKnobsGuard knobs(spill ? (64ULL << 10) : 0, spill);
    auto sink = std::make_shared<OocWindowSink>(
        in_schema, out_schema, outputs, /*preserve_input_order=*/false,
        /*spill_capable_plan=*/true, spill ? (64ULL << 10) : 0);
    Status st;
    auto actual = ExecuteSink(out_schema, input, sink, &st, nullptr, &ro);
    ASSERT_SUCCESS(st);
    if (spill) EXPECT_TRUE(sink->Spilled());
    std::sort(actual.begin(), actual.end(), [](const Row& a, const Row& b) {
      return a[0].value.int_value < b[0].value.int_value;
    });
    ASSERT_EQ(actual.size(), 4U);
    // Partition p0 order: id=2 (ts=-1.100, tm=900), id=3 (ts=-1.500, dt=.9,
    // tm=100), id=1 (ts=-1.500, dt=.0, tm=300).
    EXPECT_EQ(actual[1][5], Value(int64_t{1}));
    EXPECT_EQ(actual[1][6], Value::TimeFromNanos(900));
    EXPECT_EQ(actual[2][5], Value(int64_t{2}));
    EXPECT_EQ(actual[2][6], Value::TimeFromNanos(100));
    EXPECT_EQ(actual[0][5], Value(int64_t{3}));
    EXPECT_EQ(actual[0][6], Value::TimeFromNanos(100));
    EXPECT_EQ(actual[0][7], Value::TimeFromNanos(900));
    EXPECT_EQ(actual[3][5], Value(int64_t{1}));
    EXPECT_EQ(actual[3][7], Value::TimeFromNanos(kTimeMaxNanos));
    if (!spill) {
      in_mem = actual;
    } else {
      EXPECT_EQ(actual, in_mem);
    }
  }

  // Spilled RANGE frame with a native kInterval constant offset.
  {
    TestKnobsGuard knobs(64ULL << 10, /*always_spill=*/true);
    const Schema d_in("d", {Column("d", ValueType::kDate)});
    const Schema d_out("dw", {Column("d", ValueType::kDate),
                              Column("cnt", ValueType::kInt64)});
    auto cnt = std::make_shared<WindowFunctionCallExpression>();
    cnt->function = "COUNT";
    cnt->args = {ColumnValueExp("*")};
    cnt->order_by = {
        WindowOrderTerm{.expression = ColumnValueExp("d"), .ascending = true}};
    cnt->has_frame = true;
    cnt->frame_unit = WindowFrameUnit::kRange;
    cnt->frame_start = WindowFrameBound{
        .type = WindowFrameBoundType::kOffsetPreceding,
        .offset = ConstantValueExp(Value::Interval({0, 2, 0}))};
    cnt->frame_end = WindowFrameBound{.type = WindowFrameBoundType::kCurrentRow,
                                      .offset = nullptr};
    auto sink = std::make_shared<OocWindowSink>(
        d_in, d_out, std::vector<NamedExpression>{{"cnt", cnt}}, false, true,
        64ULL << 10);
    Status st;
    auto actual = ExecuteSink(
        d_out,
        {Row({Value::DateFromDays(10)}), Row({Value::DateFromDays(11)}),
         Row({Value::DateFromDays(15)})},
        sink, &st, nullptr, &ro);
    ASSERT_SUCCESS(st);
    EXPECT_TRUE(sink->Spilled());
    std::sort(actual.begin(), actual.end(), [](const Row& a, const Row& b) {
      return a[0].DateDays() < b[0].DateDays();
    });
    ASSERT_EQ(actual.size(), 3U);
    EXPECT_EQ(actual[0][1], Value(int64_t{1}));
    EXPECT_EQ(actual[1][1], Value(int64_t{2}));
    EXPECT_EQ(actual[2][1], Value(int64_t{1}));

    // Negative INTERVAL offsets (months, days, nanos) must fail closed across
    // native kInterval, IntervalExpression, and legacy kVarChar literals.
    const std::vector<Expression> bad_offsets{
        ConstantValueExp(Value::Interval({-1, 0, 0})),
        ConstantValueExp(Value::Interval({0, -1, 0})),
        ConstantValueExp(Value::Interval({0, 0, -1})),
        std::make_shared<IntervalExpression>(-2, "day"),
        ConstantValueExp(Value(IntervalValue{0, -1, 0}.ToString())),
    };
    for (size_t i = 0; i < bad_offsets.size(); ++i) {
      SCOPED_TRACE(i);
      auto bad = std::make_shared<WindowFunctionCallExpression>();
      bad->function = "COUNT";
      bad->args = {ColumnValueExp("*")};
      bad->order_by = {WindowOrderTerm{.expression = ColumnValueExp("d"),
                                       .ascending = true}};
      bad->has_frame = true;
      bad->frame_unit = WindowFrameUnit::kRange;
      bad->frame_start =
          WindowFrameBound{.type = WindowFrameBoundType::kOffsetPreceding,
                           .offset = bad_offsets[i]};
      bad->frame_end = WindowFrameBound{
          .type = WindowFrameBoundType::kCurrentRow, .offset = nullptr};
      auto bad_sink = std::make_shared<OocWindowSink>(
          d_in, d_out, std::vector<NamedExpression>{{"cnt", bad}}, false, true,
          64ULL << 10);
      Status bad_st;
      (void)ExecuteSink(d_out, {Row({Value::DateFromDays(10)})}, bad_sink,
                        &bad_st, nullptr, &ro);
      EXPECT_EQ(bad_st.GetCode(), StatusCode::kInvalidArgument);
      EXPECT_NE(bad_st.GetMessage().find("non-negative"), std::string::npos)
          << bad_st.GetMessage();
    }
  }
  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3bTest, HashBuildColumnarGrantSizesNativeTemporalPayloads) {
  const Schema l_schema("l", {Column("k", ValueType::kInt64)});
  const Schema r_schema(
      "r",
      {Column("k", ValueType::kInt64), Column("ts", ValueType::kTimestamp),
       Column("dt", ValueType::kDatetime), Column("iv", ValueType::kInterval)});
  constexpr size_t kBatches = 4;
  constexpr size_t kBatchRows = 1024;
  constexpr size_t kTotalRows = kBatches * kBatchRows;
  constexpr size_t kMinRowBytes = sizeof(RowPosition) + sizeof(int64_t) +
                                  2 * sizeof(TimestampValue) + sizeof(Value) +
                                  sizeof(IntervalValue);

  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(size_t{4} << 20, 0));
  PipelineContext ctx(nullptr, std::move(grant));
  {
    OocHashJoinSpec spec;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.left_schema = l_schema;
    spec.right_schema = r_schema;
    spec.kind = JoinKind::kInner;
    spec.key_null_safe = {false};
    spec.build_left = false;
    auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
    auto build = std::make_shared<OocHashBuildSink>(jctx, "Build");
    ASSERT_SUCCESS(build->Init(&ctx, 1));

    for (size_t b = 0; b < kBatches; ++b) {
      DataChunk chunk(r_schema, kBatchRows);
      for (size_t i = 0; i < kBatchRows; ++i) {
        const auto id = static_cast<int64_t>(b * kBatchRows + i);
        chunk.Append(Row({Value(id), Value::Timestamp({id, 123, 0}),
                          Value::Datetime({id, 456, 0}),
                          Value::Interval({0, id % 30, 7})}));
      }
      ASSERT_SUCCESS(TestConsumeChunk(*build, &ctx, 0, chunk));
    }

    EXPECT_FALSE(jctx->spilled);
    EXPECT_GE(ctx.grant.UsedBytes(), kTotalRows * kMinRowBytes);
  }
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3bTest, TupleBuildUnmatchedDrainKeepsUnsignedProbeColumns) {
  // Composite signed INT64 keys select the direct tuple build (no columnar
  // single-key build and no collation promotion on the probe side).
  Column l_u("u", ValueType::kInt64);
  l_u.SetUnsigned(true);
  const Schema l_schema(
      "l", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64),
            l_u, Column("lid", ValueType::kInt64)});
  const Schema r_schema(
      "r", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64),
            Column("rid", ValueType::kInt64)});
  const uint64_t big = (uint64_t{1} << 63) + 5;
  auto make_left = [&](int64_t first_key) {
    return std::vector<Row>{
        Row({Value(first_key), Value(first_key),
             Value(static_cast<int64_t>(big)).WithUnsigned(),
             Value(int64_t{1})}),
        Row({Value(int64_t{5000}), Value(int64_t{5000}),
             Value(int64_t{7}).WithUnsigned(), Value(int64_t{2})})};
  };
  std::vector<Row> right;
  for (int64_t i = 0; i < 300; ++i) {
    right.push_back(Row({Value(i + 1), Value(i + 1), Value(i)}));
  }

  // Without a probe match, a RIGHT join drains unmatched build tuples into an
  // empty output chunk, so the NULL probe columns define the chunk layout.
  for (const auto& [kind, matches] : {std::pair{JoinKind::kRightOuter, false},
                                      std::pair{JoinKind::kRightOuter, true},
                                      std::pair{JoinKind::kFullOuter, false},
                                      std::pair{JoinKind::kFullOuter, true}}) {
    SCOPED_TRACE(::testing::Message()
                 << (kind == JoinKind::kRightOuter ? "right" : "full")
                 << " matches=" << matches);
    const std::vector<Row> left = make_left(matches ? 1 : 1000);
    OocHashJoinSpec spec;
    spec.left_cols = {0, 1};
    spec.right_cols = {0, 1};
    spec.left_schema = l_schema;
    spec.right_schema = r_schema;
    spec.kind = kind;
    spec.key_null_safe = {false, false};
    spec.build_left = false;
    auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
    PipelineGraph g;
    g.output_schema = l_schema + r_schema;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "Build",
        .source = std::make_shared<RowVectorSource>(right),
        .operators = {},
        .sink = std::make_shared<OocHashBuildSink>(jctx, "Build"),
        .output_binding = nullptr,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "Probe",
        .source = std::make_shared<OocAdaptiveHashProbeSource>(
            jctx, std::make_shared<RowVectorSource>(left),
            std::vector<std::shared_ptr<PipelineOperator>>{}, "Probe"),
        .operators = {},
        .sink = nullptr,
        .output_binding = nullptr,
    });
    PipelineExecutor exec(nullptr, std::move(g));
    DataChunk chunk;
    size_t rows = 0, null_probe_rows = 0;
    int64_t matched_rid = -1;

    while (exec.NextBatch(&chunk, kDefaultVectorSize) > 0) {
      EXPECT_TRUE(chunk.ColumnAt(2).IsUnsigned());
      EXPECT_FALSE(chunk.ColumnAt(3).IsUnsigned());
      for (size_t i = 0; i < chunk.Size(); ++i) {
        const Row r = chunk.RowAt(i);
        ++rows;
        if (r[3].IsNull()) {
          ++null_probe_rows;
          EXPECT_TRUE(r[2].IsNull());
        } else if (r[3].value.int_value == 1) {
          EXPECT_TRUE(r[2].IsUnsigned());
          EXPECT_EQ(static_cast<uint64_t>(r[2].value.int_value), big);
          if (!r[6].IsNull()) matched_rid = r[6].value.int_value;
        }
      }
      chunk.Reset();
    }

    ASSERT_SUCCESS(exec.GetStatus());
    EXPECT_EQ(matched_rid, matches ? 0 : -1);
    EXPECT_EQ(null_probe_rows, matches ? 299U : 300U);
    const size_t unmatched_probe =
        kind == JoinKind::kFullOuter ? (matches ? 1U : 2U) : 0U;
    EXPECT_EQ(rows, 300U + unmatched_probe);
  }
}

struct MarkHashRun {
  std::vector<Row> rows;
  Status status;
  uint64_t spill_bytes{0};
  uint64_t skew_fallbacks{0};
};

// Probes `probe` (left) against `build` (right) through the OOC hash join.
// `spill` forces Grace partitioning under a 64 KiB operator budget.
MarkHashRun RunMarkHashJoin(OocHashJoinSpec spec, std::vector<Row> probe,
                            std::vector<Row> build, bool spill) {
  auto& mb = ProcessMemoryBudget::Global();
  mb.SetTestOpMemoryBytes(spill ? (64ULL << 10) : 0);
  mb.SetTestAlwaysSpill(spill);
  const ScopeExit reset([&mb] {
    mb.SetTestOpMemoryBytes(0);
    mb.SetTestAlwaysSpill(false);
  });
  Schema out_schema = spec.left_schema;
  if (spec.kind == JoinKind::kMark) {
    Column mark("__mark", ValueType::kInt64);
    mark.SetBool(true);
    out_schema = out_schema + Schema("", {mark});
  } else {
    out_schema = out_schema + spec.right_schema;
  }
  auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
  PipelineGraph g;
  g.output_schema = out_schema;
  g.stages.push_back(PipelineStage{
      .id = 0,
      .name = "build",
      .source = std::make_shared<RowVectorSource>(std::move(build)),
      .operators = {},
      .sink = std::make_shared<OocHashBuildSink>(jc),
      .output_binding = nullptr,
  });
  g.stages.push_back(PipelineStage{
      .id = 1,
      .name = "probe",
      .source = std::make_shared<OocAdaptiveHashProbeSource>(
          jc, std::make_shared<RowVectorSource>(std::move(probe)),
          std::vector<std::shared_ptr<PipelineOperator>>{}),
      .operators = {},
      .sink = nullptr,
      .output_binding = nullptr,
  });
  PipelineExecutor exec(nullptr, std::move(g));
  MarkHashRun run;
  Row r;
  while (exec.Next(&r, nullptr)) run.rows.push_back(std::move(r));
  run.status = exec.GetStatus();
  run.spill_bytes = exec.Metrics().ooc.spill_bytes;
  run.skew_fallbacks = exec.Metrics().ooc.skew_fallbacks;
  return run;
}

// Probe rows carry a unique tag in column `tag_col`; maps tag -> mark.
std::unordered_map<std::string, Value> MarksByTag(const std::vector<Row>& rows,
                                                  size_t tag_col) {
  std::unordered_map<std::string, Value> out;
  for (const Row& row : rows) {
    EXPECT_TRUE(out.emplace(std::string(row[tag_col].AsStringView()),
                            row[row.Count() - 1])
                    .second);
  }
  return out;
}

void ExpectMark(const std::unordered_map<std::string, Value>& marks,
                const std::string& tag, std::optional<int64_t> want) {
  const auto it = marks.find(tag);
  ASSERT_NE(it, marks.end()) << tag;
  if (!want.has_value()) {
    EXPECT_TRUE(it->second.IsNull()) << tag;
  } else {
    ASSERT_FALSE(it->second.IsNull()) << tag;
    EXPECT_EQ(it->second.AsInt64(), *want) << tag;
  }
}

TEST(PipelineP3bTest, OocHashMarkJoinThreeValuedInWithPlainKey) {
  const Schema left("l", {Column("lk", ValueType::kInt64),
                          Column("tag", ValueType::kVarChar)});
  const Schema right("r", {Column("rk", ValueType::kInt64),
                           Column("rv", ValueType::kVarChar)});
  const std::vector<Row> probe{
      Row({Value(int64_t{1}), Value("one")}),
      Row({Value(int64_t{2}), Value("two")}),
      Row({Value(int64_t{3}), Value("three")}),
      Row({Value(), Value("null")}),
  };
  const auto make_spec = [&](bool null_aware) {
    OocHashJoinSpec spec;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.left_schema = left;
    spec.right_schema = right;
    spec.kind = JoinKind::kMark;
    spec.key_null_safe = {false};
    spec.mark_null_aware = null_aware;
    return spec;
  };
  const std::string pad(200, 'p');
  std::vector<Row> with_null{Row({Value(int64_t{2}), Value("b2")}),
                             Row({Value(), Value("bnull")})};
  std::vector<Row> no_null{Row({Value(int64_t{1}), Value("b1")}),
                           Row({Value(int64_t{2}), Value("b2")})};
  for (int64_t i = 0; i < 600; ++i) {
    with_null.push_back(
        Row({Value(int64_t{1000} + i), Value(std::string(pad))}));
    no_null.push_back(Row({Value(int64_t{1000} + i), Value(std::string(pad))}));
  }

  for (const bool spill : {false, true}) {
    SCOPED_TRACE(spill);
    const MarkHashRun empty =
        RunMarkHashJoin(make_spec(true), probe, {}, spill);
    const MarkHashRun nulls =
        RunMarkHashJoin(make_spec(true), probe, with_null, spill);
    const MarkHashRun plain =
        RunMarkHashJoin(make_spec(true), probe, no_null, spill);
    const MarkHashRun exists =
        RunMarkHashJoin(make_spec(false), probe, with_null, spill);

    ASSERT_SUCCESS(empty.status);
    ASSERT_SUCCESS(nulls.status);
    ASSERT_SUCCESS(plain.status);
    ASSERT_SUCCESS(exists.status);
    const auto e = MarksByTag(empty.rows, 1);
    ASSERT_EQ(e.size(), 4U);
    for (const char* tag : {"one", "two", "three", "null"}) {
      ExpectMark(e, tag, 0);
    }
    const auto n = MarksByTag(nulls.rows, 1);
    ASSERT_EQ(n.size(), 4U);
    ExpectMark(n, "one", std::nullopt);
    ExpectMark(n, "two", 1);
    ExpectMark(n, "three", std::nullopt);
    ExpectMark(n, "null", std::nullopt);
    const auto p = MarksByTag(plain.rows, 1);
    ASSERT_EQ(p.size(), 4U);
    ExpectMark(p, "one", 1);
    ExpectMark(p, "two", 1);
    ExpectMark(p, "three", 0);
    ExpectMark(p, "null", std::nullopt);
    const auto x = MarksByTag(exists.rows, 1);
    ASSERT_EQ(x.size(), 4U);
    ExpectMark(x, "one", 0);
    ExpectMark(x, "two", 1);
    ExpectMark(x, "three", 0);
    ExpectMark(x, "null", 0);
    if (spill) {
      EXPECT_GT(nulls.spill_bytes, 0U);
      EXPECT_GT(plain.spill_bytes, 0U);
    }
  }
}

TEST(PipelineP3bTest, OocHashMarkJoinCorrelatedNullStaysInItsGroup) {
  const Schema left(
      "l", {Column("lg", ValueType::kInt64), Column("lx", ValueType::kInt64),
            Column("tag", ValueType::kVarChar)});
  const Schema right(
      "r", {Column("rg", ValueType::kInt64), Column("ry", ValueType::kInt64),
            Column("rv", ValueType::kVarChar)});
  OocHashJoinSpec spec;
  spec.left_cols = {0};
  spec.right_cols = {0};
  spec.left_schema = left;
  spec.right_schema = right;
  spec.kind = JoinKind::kMark;
  spec.key_null_safe = {true};
  spec.mark_null_aware = true;
  spec.residual_schema = left + right;
  spec.residual_predicate = BinaryExpressionExp(
      ColumnValueExp("lx"), BinaryOperation::kEquals, ColumnValueExp("ry"));
  const auto b = [](std::optional<int64_t> g, std::optional<int64_t> y,
                    const std::string& v) {
    return Row({g ? Value(*g) : Value(), y ? Value(*y) : Value(),
                Value(std::string(v))});
  };
  const std::vector<Row> probe{
      b(1, 5, "g1_hit"),          b(2, 5, "g2_null"),
      b(3, std::nullopt, "g3_x"), b(4, 5, "g4_miss"),
      b(std::nullopt, 7, "gn"),   b(5, 1, "g5_none"),
      b(6, 100, "g6_late"),       b(6, 9999, "g6_null"),
      b(7, 9999, "g7_miss"),
  };
  std::vector<Row> build{
      b(1, 5, "x"),
      b(1, 6, "x"),
      b(2, 6, "x"),
      b(2, std::nullopt, "x"),
      b(3, 8, "x"),
      b(4, 6, "x"),
      b(std::nullopt, 7, "x"),
  };
  const std::string pad(200, 'p');
  // Groups 6 and 7 each exceed the 64 KiB budget, so spilling falls back to
  // chunked skew probing: group 6's NULL comes first and its TRUE last.
  build.push_back(b(6, std::nullopt, pad));
  for (int64_t i = 0; i < 400; ++i) {
    build.push_back(b(6, 1000 + i, pad));
    build.push_back(b(7, 1000 + i, pad));
  }
  build.push_back(b(6, 100, pad));

  for (const bool spill : {false, true}) {
    SCOPED_TRACE(spill);
    const MarkHashRun run = RunMarkHashJoin(spec, probe, build, spill);

    ASSERT_SUCCESS(run.status);
    const auto m = MarksByTag(run.rows, 2);
    ASSERT_EQ(m.size(), probe.size());
    ExpectMark(m, "g1_hit", 1);
    ExpectMark(m, "g2_null", std::nullopt);
    ExpectMark(m, "g3_x", std::nullopt);
    ExpectMark(m, "g4_miss", 0);
    ExpectMark(m, "gn", 1);
    ExpectMark(m, "g5_none", 0);
    ExpectMark(m, "g6_late", 1);
    ExpectMark(m, "g6_null", std::nullopt);
    ExpectMark(m, "g7_miss", 0);
    if (spill) {
      EXPECT_GT(run.spill_bytes, 0U);
      EXPECT_GT(run.skew_fallbacks, 0U);
    }
  }
}

TEST(PipelineP3bTest, OocHashSingleJoinPadsMissesAndRejectsSecondMatch) {
  const Schema left("l", {Column("lk", ValueType::kInt64),
                          Column("tag", ValueType::kVarChar)});
  const Schema right("r", {Column("rk", ValueType::kInt64),
                           Column("rv", ValueType::kVarChar)});
  OocHashJoinSpec spec;
  spec.left_cols = {0};
  spec.right_cols = {0};
  spec.left_schema = left;
  spec.right_schema = right;
  spec.kind = JoinKind::kSingle;
  spec.key_null_safe = {false};
  const std::vector<Row> probe{Row({Value(int64_t{1}), Value("one")}),
                               Row({Value(int64_t{3}), Value("three")}),
                               Row({Value(), Value("null")})};
  const std::string pad(200, 'p');
  std::vector<Row> unique{Row({Value(int64_t{1}), Value("b1")})};
  for (int64_t i = 0; i < 600; ++i) {
    unique.push_back(Row({Value(int64_t{1000} + i), Value(std::string(pad))}));
  }
  std::vector<Row> dup = unique;
  dup.push_back(Row({Value(int64_t{1}), Value("b1_again")}));

  for (const bool spill : {false, true}) {
    SCOPED_TRACE(spill);
    const MarkHashRun ok = RunMarkHashJoin(spec, probe, unique, spill);
    const MarkHashRun bad = RunMarkHashJoin(spec, probe, dup, spill);

    ASSERT_SUCCESS(ok.status);
    ASSERT_EQ(ok.rows.size(), 3U);
    for (const Row& row : ok.rows) {
      const std::string tag(row[1].AsStringView());
      if (tag == "one") {
        EXPECT_EQ(row[3].AsStringView(), "b1");
      } else {
        EXPECT_TRUE(row[2].IsNull() && row[3].IsNull()) << tag;
      }
    }
    EXPECT_EQ(bad.status.GetCode(), StatusCode::kInvalidArgument);
  }
}

TEST(PipelineP3bTest, OocHashMarkJoinRejectsInexactThreeValuedShapes) {
  const Schema left(
      "l", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Schema right(
      "r", {Column("c", ValueType::kInt64), Column("d", ValueType::kInt64)});
  OocHashJoinSpec two_plain;
  two_plain.left_cols = {0, 1};
  two_plain.right_cols = {0, 1};
  two_plain.key_null_safe = {false, false};
  OocHashJoinSpec plain_residual;
  plain_residual.left_cols = {0};
  plain_residual.right_cols = {0};
  plain_residual.key_null_safe = {false};
  plain_residual.residual_schema = left + right;
  plain_residual.residual_predicate = BinaryExpressionExp(
      ColumnValueExp("b"), BinaryOperation::kEquals, ColumnValueExp("d"));
  OocHashJoinSpec build_left;
  build_left.left_cols = {0};
  build_left.right_cols = {0};
  build_left.key_null_safe = {true};
  build_left.build_left = true;
  OocHashJoinSpec not_mark;
  not_mark.left_cols = {0};
  not_mark.right_cols = {0};
  not_mark.kind = JoinKind::kSemi;
  not_mark.mark_null_aware = true;

  for (OocHashJoinSpec* s : {&two_plain, &plain_residual, &build_left}) {
    s->kind = JoinKind::kMark;
    s->mark_null_aware = true;
  }
  for (OocHashJoinSpec* s :
       {&two_plain, &plain_residual, &build_left, &not_mark}) {
    s->left_schema = left;
    s->right_schema = right;
    auto jc = std::make_shared<OocHashJoinContext>(*s);
    OocHashBuildSink sink(jc, "Build");
    PipelineContext ctx(nullptr, QueryMemoryGrant{});

    const Status st = sink.Init(&ctx, 1);

    EXPECT_EQ(st.GetCode(), StatusCode::kInvalidArgument);
  }
}

// Runs the lazy cross join `probe` (left) x `build` (right). `spill` forces
// the right replay cache to spill under a 64 KiB operator budget.
MarkHashRun RunLazyCrossJoin(JoinKind kind, bool mark_null_aware,
                             const Schema& left, const Schema& right,
                             Expression residual, std::vector<Row> probe,
                             std::vector<Row> build, bool spill) {
  auto& mb = ProcessMemoryBudget::Global();
  mb.SetTestOpMemoryBytes(spill ? (64ULL << 10) : 0);
  mb.SetTestAlwaysSpill(spill);
  const ScopeExit reset([&mb] {
    mb.SetTestOpMemoryBytes(0);
    mb.SetTestAlwaysSpill(false);
  });
  auto cctx = std::make_shared<OocCrossJoinContext>();
  cctx->kind = kind;
  cctx->mark_null_aware = mark_null_aware;
  cctx->left_width = left.ColumnCount();
  cctx->right_width = right.ColumnCount();
  cctx->left_schema = left;
  cctx->right_schema = right;
  cctx->combined_schema = left + right;
  if (kind == JoinKind::kMark) {
    Column mark("__mark", ValueType::kInt64);
    mark.SetBool(true);
    cctx->output_schema = left + Schema("", {mark});
  } else if (kind == JoinKind::kNullAwareAnti) {
    cctx->output_schema = left;
  } else {
    cctx->output_schema = left + right;
  }
  cctx->prefer_bnl = true;
  cctx->BindResidual(std::move(residual));
  const Schema out_schema = cctx->output_schema;
  auto join = std::make_shared<OocLazyCrossJoinSource>(
      cctx,
      OocSetOpInputStream{
          .source = std::make_shared<RowVectorSource>(std::move(probe)),
          .operators = {},
          .schema = left},
      OocSetOpInputStream{
          .source = std::make_shared<RowVectorSource>(std::move(build)),
          .operators = {},
          .schema = right});
  PipelineGraph g;
  g.output_schema = out_schema;
  g.stages.push_back(PipelineStage{.id = 0,
                                   .name = "Root",
                                   .source = join,
                                   .operators = {},
                                   .sink = nullptr,
                                   .output_binding = nullptr});
  PipelineExecutor exec(nullptr, std::move(g));
  MarkHashRun run;
  Row r;
  while (exec.Next(&r, nullptr)) run.rows.push_back(std::move(r));
  run.status = exec.GetStatus();
  run.spill_bytes = exec.Metrics().ooc.spill_bytes;
  return run;
}

std::vector<Row> PaddedBuild(std::vector<Row> rows, size_t width) {
  const std::string pad(200, 'p');
  for (int64_t i = 0; i < 600; ++i) {
    std::vector<Value> vals{Value(int64_t{1000} + i)};
    while (vals.size() + 1 < width) vals.emplace_back(int64_t{1000} + i);
    vals.emplace_back(std::string(pad));
    rows.emplace_back(std::move(vals));
  }
  return rows;
}

TEST(PipelineP3bTest, OocLazyCrossNotInRejectsTrueAndUnknownPairs) {
  const Schema left("l", {Column("x", ValueType::kInt64),
                          Column("tag", ValueType::kVarChar)});
  const Schema right(
      "r", {Column("y", ValueType::kInt64), Column("rv", ValueType::kVarChar)});
  const Expression eq = BinaryExpressionExp(
      ColumnValueExp("x"), BinaryOperation::kEquals, ColumnValueExp("y"));
  const std::vector<Row> probe{Row({Value(int64_t{1}), Value("one")}),
                               Row({Value(int64_t{3}), Value("three")}),
                               Row({Value(), Value("null")})};
  const auto tags = [](const std::vector<Row>& rows) {
    std::vector<std::string> out;
    for (const Row& row : rows) out.emplace_back(row[1].AsStringView());
    std::sort(out.begin(), out.end());
    return out;
  };
  const std::vector<Row> plain =
      PaddedBuild({Row({Value(int64_t{1}), Value("b1")}),
                   Row({Value(int64_t{2}), Value("b2")})},
                  2);
  const std::vector<Row> nulls = PaddedBuild(
      {Row({Value(int64_t{2}), Value("b2")}), Row({Value(), Value("bn")})}, 2);

  for (const bool spill : {false, true}) {
    SCOPED_TRACE(spill);
    const MarkHashRun empty = RunLazyCrossJoin(
        JoinKind::kNullAwareAnti, false, left, right, eq, probe, {}, spill);
    const MarkHashRun hit = RunLazyCrossJoin(
        JoinKind::kNullAwareAnti, false, left, right, eq, probe, plain, spill);
    const MarkHashRun unknown = RunLazyCrossJoin(
        JoinKind::kNullAwareAnti, false, left, right, eq, probe, nulls, spill);
    const MarkHashRun no_pred_empty =
        RunLazyCrossJoin(JoinKind::kNullAwareAnti, false, left, right,
                         Expression(), probe, {}, spill);
    const MarkHashRun no_pred =
        RunLazyCrossJoin(JoinKind::kNullAwareAnti, false, left, right,
                         Expression(), probe, plain, spill);

    ASSERT_SUCCESS(empty.status);
    ASSERT_SUCCESS(hit.status);
    ASSERT_SUCCESS(unknown.status);
    ASSERT_SUCCESS(no_pred_empty.status);
    ASSERT_SUCCESS(no_pred.status);
    EXPECT_EQ(tags(empty.rows),
              (std::vector<std::string>{"null", "one", "three"}));
    EXPECT_EQ(tags(hit.rows), (std::vector<std::string>{"three"}));
    EXPECT_TRUE(unknown.rows.empty());
    EXPECT_EQ(no_pred_empty.rows.size(), 3U);
    EXPECT_TRUE(no_pred.rows.empty());
    if (spill) {
      EXPECT_GT(hit.spill_bytes, 0U);
    }
  }
}

TEST(PipelineP3bTest, OocLazyCrossMarkIsThreeValuedForRowValueIn) {
  const Schema left(
      "l", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("tag", ValueType::kVarChar)});
  const Schema right(
      "r", {Column("c", ValueType::kInt64), Column("d", ValueType::kInt64),
            Column("rv", ValueType::kVarChar)});
  // (a, b) IN (SELECT c, d): two plain comparisons, so the hash join would
  // refuse this shape.
  const Expression row_in = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kEquals,
                          ColumnValueExp("c")),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("b"), BinaryOperation::kEquals,
                          ColumnValueExp("d")));
  const auto v = [](std::optional<int64_t> x) {
    return x ? Value(*x) : Value();
  };
  const auto p = [&](std::optional<int64_t> a, std::optional<int64_t> b,
                     const char* tag) { return Row({v(a), v(b), Value(tag)}); };
  const std::vector<Row> probe{p(1, 1, "hit"),
                               p(std::nullopt, 2, "null_a_false_b"),
                               p(std::nullopt, 7, "null_a_maybe_b"),
                               p(4, 4, "miss"), p(5, std::nullopt, "null_b")};
  const std::vector<Row> build =
      PaddedBuild({Row({Value(int64_t{1}), Value(int64_t{1}), Value("x")}),
                   Row({Value(int64_t{9}), Value(int64_t{7}), Value("x")}),
                   Row({Value(int64_t{5}), Value(int64_t{3}), Value("x")})},
                  3);

  for (const bool spill : {false, true}) {
    SCOPED_TRACE(spill);
    const MarkHashRun in = RunLazyCrossJoin(JoinKind::kMark, true, left, right,
                                            row_in, probe, build, spill);
    const MarkHashRun empty = RunLazyCrossJoin(JoinKind::kMark, true, left,
                                               right, row_in, probe, {}, spill);
    const MarkHashRun exists = RunLazyCrossJoin(
        JoinKind::kMark, false, left, right, row_in, probe, build, spill);

    ASSERT_SUCCESS(in.status);
    ASSERT_SUCCESS(empty.status);
    ASSERT_SUCCESS(exists.status);
    const auto m = MarksByTag(in.rows, 2);
    ASSERT_EQ(m.size(), probe.size());
    ExpectMark(m, "hit", 1);
    ExpectMark(m, "null_a_false_b", 0);
    ExpectMark(m, "null_a_maybe_b", std::nullopt);
    ExpectMark(m, "miss", 0);
    ExpectMark(m, "null_b", std::nullopt);
    const auto e = MarksByTag(empty.rows, 2);
    ASSERT_EQ(e.size(), probe.size());
    for (const auto& [tag, mark] : e) ExpectMark(e, tag, 0);
    const auto x = MarksByTag(exists.rows, 2);
    ASSERT_EQ(x.size(), probe.size());
    ExpectMark(x, "hit", 1);
    ExpectMark(x, "null_a_maybe_b", 0);
    ExpectMark(x, "null_b", 0);
    if (spill) {
      EXPECT_GT(in.spill_bytes, 0U);
    }
  }
}

TEST(PipelineP3bTest, OocLazyCrossSingleJoinUnderSpill) {
  const Schema left("l", {Column("lk", ValueType::kInt64),
                          Column("tag", ValueType::kVarChar)});
  const Schema right("r", {Column("rk", ValueType::kInt64),
                           Column("rv", ValueType::kVarChar)});
  const Expression eq = BinaryExpressionExp(
      ColumnValueExp("lk"), BinaryOperation::kEquals, ColumnValueExp("rk"));
  const std::vector<Row> probe{Row({Value(int64_t{1}), Value("one")}),
                               Row({Value(int64_t{3}), Value("three")})};
  const std::vector<Row> unique =
      PaddedBuild({Row({Value(int64_t{1}), Value("b1")})}, 2);
  std::vector<Row> dup = unique;
  dup.push_back(Row({Value(int64_t{1}), Value("b1_again")}));

  for (const bool spill : {false, true}) {
    SCOPED_TRACE(spill);
    const MarkHashRun ok = RunLazyCrossJoin(JoinKind::kSingle, false, left,
                                            right, eq, probe, unique, spill);
    const MarkHashRun bad = RunLazyCrossJoin(JoinKind::kSingle, false, left,
                                             right, eq, probe, dup, spill);

    ASSERT_SUCCESS(ok.status);
    ASSERT_EQ(ok.rows.size(), 2U);
    for (const Row& row : ok.rows) {
      if (row[1].AsStringView() == "one") {
        EXPECT_EQ(row[3].AsStringView(), "b1");
      } else {
        EXPECT_TRUE(row[2].IsNull() && row[3].IsNull());
      }
    }
    EXPECT_EQ(bad.status.GetCode(), StatusCode::kInvalidArgument);
  }
}

TEST(PipelineP3bTest, OocCrossProbeSourceRejectsMarkAndNotIn) {
  const Schema side("s", {Column("k", ValueType::kInt64)});
  for (const JoinKind kind : {JoinKind::kMark, JoinKind::kNullAwareAnti}) {
    auto cctx = std::make_shared<OocCrossJoinContext>();
    cctx->kind = kind;
    cctx->left_width = cctx->right_width = 1;
    cctx->left_schema = cctx->right_schema = side;
    cctx->combined_schema = side + side;
    OocCrossJoinProbeSource probe(
        cctx, OocSetOpInputStream{.source = std::make_shared<RowVectorSource>(
                                      std::vector<Row>{}),
                                  .operators = {},
                                  .schema = side});
    PipelineContext ctx(nullptr, QueryMemoryGrant{});

    const Status st = probe.Open(&ctx);

    EXPECT_EQ(st.GetCode(), StatusCode::kInvalidArgument);
  }
}

std::shared_ptr<WindowFunctionCallExpression> RankingCall(const std::string& fn,
                                                          bool ascending) {
  auto call = std::make_shared<WindowFunctionCallExpression>();
  call->function = fn;
  call->partition_by = {ColumnValueExp("p")};
  call->order_by = {WindowOrderTerm{.expression = ColumnValueExp("v"),
                                    .ascending = ascending,
                                    .nulls_first = false}};
  return call;
}

std::vector<Row> DrainWindowSink(OocWindowSink& sink, PipelineContext& ctx,
                                 TransactionContext& ro, const Schema& out) {
  EXPECT_SUCCESS(sink.Combine(&ctx));
  auto src = sink.Finalize(&ctx);
  EXPECT_TRUE(src.HasValue());
  if (!src.HasValue()) return {};
  PipelineGraph graph;
  graph.output_schema = out;
  graph.stages.push_back(PipelineStage{.id = 0,
                                       .name = "WindowOutput",
                                       .source = src.Value(),
                                       .operators = {},
                                       .sink = nullptr,
                                       .output_binding = nullptr});
  PipelineExecutor exec(&ro, std::move(graph));
  auto rows = DrainExecutor(&exec);
  EXPECT_SUCCESS(exec.GetStatus());
  return rows;
}

TEST(PipelineP3bTest, DenseRankLimitKeepsWholePeerGroupsAcrossWorkersAndSpill) {
  const Schema schema(
      "t", {Column("p", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema output(
      "w", {Column("p", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("dr", ValueType::kInt64), Column("rk", ValueType::kInt64),
            Column("rn", ValueType::kInt64)});
  const std::vector<NamedExpression> outputs{
      {"dr", RankingCall("DENSE_RANK", false)},
      {"rk", RankingCall("RANK", false)},
      {"rn", RankingCall("ROW_NUMBER", false)}};
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3b_dense_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ro = db->BeginReadOnlyContext();

  for (const bool spill : {false, true}) {
    SCOPED_TRACE(spill);
    PipelineContext ctx(&ro, QueryMemoryGrant(), 2);
    OocWindowSink sink(schema, output, outputs, false, true, 1U << 20);
    ASSERT_TRUE(sink.TryEnableRankingLimit(0, 2));
    ASSERT_TRUE(sink.SupportsParallelConsume());
    ASSERT_SUCCESS(sink.Init(&ctx, 2));
    for (size_t worker = 0; worker < 2; ++worker) {
      DataChunk input(schema, 32);
      for (int64_t v : {1, 1, 1, 1, 5, 5, 5, 5, 2, 9}) {
        input.Append(Row({Value(0), Value(v)}));
      }
      input.Append(Row({Value(1), Value(7)}));
      input.Append(Row({Value(1), Value(3)}));
      input.Append(Row({Value(1), Value()}));
      input.Append(Row({Value(1), Value()}));
      ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, worker, input));
      if (spill && worker == 0) {
        ASSERT_SUCCESS(sink.OnSpillRequested(&ctx, worker));
      }
    }

    const std::vector<Row> rows = DrainWindowSink(sink, ctx, ro, output);

    if (!spill) EXPECT_EQ(rows.size(), 14U);
    std::map<std::pair<int64_t, int64_t>, size_t> by_dense;
    std::set<std::pair<int64_t, int64_t>> row_numbers;
    for (const Row& row : rows) {
      const int64_t dr = row[2].AsInt64();
      if (dr > 2) continue;
      const int64_t p = row[0].AsInt64();
      ++by_dense[{p, dr}];
      EXPECT_TRUE(row_numbers.emplace(p, row[4].AsInt64()).second);
      const int64_t want_v = p == 0 ? (dr == 1 ? 9 : 5) : (dr == 1 ? 7 : 3);
      EXPECT_EQ(row[1], Value(want_v));
      EXPECT_EQ(row[3].AsInt64(), dr == 1 ? 1 : 3);
    }
    EXPECT_EQ(by_dense[std::make_pair(int64_t{0}, int64_t{1})], 2U);
    EXPECT_EQ(by_dense[std::make_pair(int64_t{0}, int64_t{2})], 8U);
    EXPECT_EQ(by_dense[std::make_pair(int64_t{1}, int64_t{1})], 2U);
    EXPECT_EQ(by_dense[std::make_pair(int64_t{1}, int64_t{2})], 2U);
    EXPECT_EQ(row_numbers.size(), 14U);
    EXPECT_TRUE(row_numbers.contains({0, 10}));
    EXPECT_TRUE(row_numbers.contains({1, 4}));
  }
  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3bTest, RankingLimitAdmitsOnlyPrefixClosedRunningAggregates) {
  const Schema schema(
      "t", {Column("p", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const auto running = [](const std::string& fn,
                          std::optional<WindowFrameUnit> unit) {
    auto call = RankingCall(fn, true);
    call->function = fn;
    call->args = {ColumnValueExp("v")};
    if (unit.has_value()) {
      call->has_frame = true;
      call->frame_unit = *unit;
      call->frame_start.type = WindowFrameBoundType::kUnboundedPreceding;
      call->frame_end.type = WindowFrameBoundType::kCurrentRow;
    }
    return call;
  };
  auto whole = running("SUM", std::nullopt);
  whole->order_by.clear();
  const NamedExpression rn{"rn", RankingCall("ROW_NUMBER", true)};
  const NamedExpression rk{"rk", RankingCall("RANK", true)};
  const NamedExpression dr{"dr", RankingCall("DENSE_RANK", true)};
  const NamedExpression rows_sum{"s", running("SUM", WindowFrameUnit::kRows)};
  const NamedExpression peer_count{"c", running("COUNT", std::nullopt)};
  const NamedExpression range_max{"m", running("MAX", WindowFrameUnit::kRange)};
  const NamedExpression lead{"l", running("LEAD", std::nullopt)};
  const NamedExpression whole_sum{"w", whole};
  using Outs = std::vector<NamedExpression>;

  EXPECT_TRUE(HighRankingLimit::Supports(Outs{rn, rows_sum}, 0, 3));
  EXPECT_FALSE(HighRankingLimit::Supports(Outs{rn, peer_count}, 0, 3));
  EXPECT_FALSE(HighRankingLimit::Supports(Outs{rn, range_max}, 0, 3));
  EXPECT_TRUE(
      HighRankingLimit::Supports(Outs{rk, peer_count, range_max}, 0, 3));
  EXPECT_TRUE(HighRankingLimit::Supports(Outs{rn, dr, peer_count}, 1, 3));
  EXPECT_FALSE(HighRankingLimit::Supports(Outs{rn, rows_sum}, 1, 3));
  EXPECT_FALSE(HighRankingLimit::Supports(Outs{rk, lead}, 0, 3));
  EXPECT_FALSE(HighRankingLimit::Supports(Outs{rk, whole_sum}, 0, 3));
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3b_running_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ro = db->BeginReadOnlyContext();

  for (const bool dense_limit : {false, true}) {
    SCOPED_TRACE(dense_limit);
    const Schema output(
        "w", {Column("p", ValueType::kInt64), Column("v", ValueType::kInt64),
              Column("r", ValueType::kInt64), Column("a", ValueType::kInt64)});
    const Outs outs = dense_limit ? Outs{dr, peer_count} : Outs{rn, rows_sum};
    PipelineContext ctx(&ro, QueryMemoryGrant(), 1);
    OocWindowSink sink(schema, output, outs, false, true, 1U << 20);
    ASSERT_TRUE(sink.TryEnableRankingLimit(0, dense_limit ? 2 : 3));
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk input(schema, 16);
    for (int64_t v : {5, 1, 4, 2, 3, 1})
      input.Append(Row({Value(0), Value(v)}));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, input));

    std::vector<Row> rows = DrainWindowSink(sink, ctx, ro, output);

    std::sort(rows.begin(), rows.end(), [](const Row& a, const Row& b) {
      return a[2].AsInt64() < b[2].AsInt64();
    });
    if (dense_limit) {
      // Ascending 1, 1, 2 keeps two peer groups; COUNT spans each group.
      ASSERT_EQ(rows.size(), 3U);
      EXPECT_EQ(rows[0][2].AsInt64(), 1);
      EXPECT_EQ(rows[1][2].AsInt64(), 1);
      EXPECT_EQ(rows[2][2].AsInt64(), 2);
      EXPECT_EQ(rows[0][3].AsInt64(), 2);
      EXPECT_EQ(rows[1][3].AsInt64(), 2);
      EXPECT_EQ(rows[2][3].AsInt64(), 3);
    } else {
      // Ascending 1, 1, 2: running sums 1, 2, 4.
      ASSERT_EQ(rows.size(), 3U);
      for (size_t i = 0; i < 3; ++i) {
        EXPECT_EQ(rows[i][2].AsInt64(), static_cast<int64_t>(i) + 1);
      }
      EXPECT_EQ(rows[0][3].AsInt64(), 1);
      EXPECT_EQ(rows[1][3].AsInt64(), 2);
      EXPECT_EQ(rows[2][3].AsInt64(), 4);
    }
  }
  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3bTest, TransferFilterSpillDemotesToBlockedBloomAcrossWorkers) {
  class CaptureFilterSource final : public PipelineSource {
   public:
    Status Open(PipelineContext*) override { return Status::kSuccess; }
    StatusOr<bool> NextTile(PipelineContext*, TileArena&, TileView*,
                            size_t) override {
      return false;
    }
    bool AttachRuntimeFilter(
        const std::shared_ptr<const RuntimeFilterGroup>& rf, slot_t col,
        ValueType) override {
      single_[col] = rf;
      return true;
    }
    bool AttachCompositeRuntimeFilter(
        const std::shared_ptr<const RuntimeFilterGroup>& rf,
        const std::vector<slot_t>&, const std::vector<ValueType>&,
        const std::vector<bool>&) override {
      composite_ = rf;
      return true;
    }
    std::string Describe() const override { return "CaptureFilter"; }
    std::map<slot_t, std::shared_ptr<const RuntimeFilterGroup>> single_;
    std::shared_ptr<const RuntimeFilterGroup> composite_;
  };

  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        QueryMemoryCoordinator::Global().AcquireGrant(
                            size_t{2} << 20, size_t{64} << 10));
  PipelineContext ctx(nullptr, std::move(grant), 2);
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  auto target = std::make_shared<CaptureFilterSource>();
  {
    OocTransferFilterBuildSink sink(
        std::vector<slot_t>{0, 1},
        std::vector<ValueType>{ValueType::kInt64, ValueType::kVarChar});
    sink.AddTarget(target, std::vector<slot_t>{0, 1});
    ASSERT_SUCCESS(sink.Init(&ctx, 2));

    DataChunk w0_pre(schema, 256);
    for (int64_t i = 1; i <= 150; ++i) {
      w0_pre.Append(Row({Value(i), Value("Pre_" + std::to_string(i))}));
    }
    w0_pre.Append(Row({Value(), Value()}));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, w0_pre));
    // Demote only worker 0 while worker 1 stays exact.
    ASSERT_SUCCESS(sink.OnSpillRequested(&ctx, 0));

    DataChunk w0_post(schema, 128);
    for (int64_t i = 151; i <= 250; ++i) {
      w0_post.Append(Row({Value(i), Value("Post_" + std::to_string(i))}));
    }
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, w0_post));

    DataChunk w1_exact(schema, 128);
    for (int64_t i = 500; i <= 600; ++i) {
      w1_exact.Append(Row({Value(i), Value("Exact_" + std::to_string(i))}));
    }
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 1, w1_exact));

    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, done,
                          sink.Finalize(&ctx));
    EXPECT_NE(sink.FilterDescription().find("bloom"), std::string::npos)
        << sink.FilterDescription();
    EXPECT_NE(sink.FilterDescription().find("string_blocked_bloom(ci)"),
              std::string::npos)
        << sink.FilterDescription();
  }

  ASSERT_TRUE(target->single_.contains(0));
  ASSERT_TRUE(target->single_.contains(1));
  const auto& int_rf = target->single_[0];
  const auto& str_rf = target->single_[1];
  EXPECT_TRUE(int_rf->IsInlineBlockedBloom());
  for (int64_t i = 1; i <= 250; ++i) {
    EXPECT_FALSE(int_rf->Reject(i));
  }
  for (int64_t i = 500; i <= 600; ++i) {
    EXPECT_FALSE(int_rf->Reject(i));
  }
  size_t int_rejected = 0;
  for (int64_t i = 2000; i < 2500; ++i) {
    if (int_rf->Reject(i)) ++int_rejected;
  }
  EXPECT_GT(int_rejected, 450U);

  for (int64_t i = 1; i <= 150; ++i) {
    EXPECT_FALSE(str_rf->RejectString("pre_" + std::to_string(i)));
  }
  for (int64_t i = 151; i <= 250; ++i) {
    EXPECT_FALSE(str_rf->RejectString("POST_" + std::to_string(i)));
  }
  for (int64_t i = 500; i <= 600; ++i) {
    EXPECT_FALSE(str_rf->RejectString("exact_" + std::to_string(i)));
  }
  size_t str_rejected = 0;
  for (int64_t i = 10000; i < 10500; ++i) {
    if (str_rf->RejectString("missing_" + std::to_string(i))) ++str_rejected;
  }
  EXPECT_GT(str_rejected, 450U);

  target.reset();
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3bTest, SharedCteRefCountReleasesPayloadStrictlyOnKDone) {
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        QueryMemoryCoordinator::Global().AcquireGrant(
                            size_t{4} << 20, size_t{64} << 10));
  PipelineContext ctx(nullptr, std::move(grant));
  auto state = std::make_shared<OocSharedCteState>(
      Schema("t", {Column("x", ValueType::kInt64)}));
  state->EnableEagerRelease();
  auto r1 = std::make_unique<OocSharedCteSource>(state);
  auto r2 = std::make_unique<OocSharedCteSource>(state);
  ASSERT_EQ(state->remaining_readers.load(), 2U);

  OocSharedCteSink sink(state);
  ASSERT_SUCCESS(sink.Init(&ctx, 1));
  DataChunk chunk(state->schema, 8);
  for (int64_t i = 0; i < 8; ++i) {
    chunk.Append(Row({Value(i)}));
  }
  ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
  ASSERT_SUCCESS(sink.Combine(&ctx));
  ASSERT_TRUE(sink.Finalize(&ctx).HasValue());

  // kReady (published) must NOT release payload while readers exist.
  EXPECT_FALSE(state->IsPayloadReleased());
  const size_t used_after_ready = ctx.grant.UsedBytes();
  EXPECT_GT(used_after_ready, 0U);

  // First reader kDone drops refcount to 1; payload stays live for r2.
  r1->MarkDone();
  r1->MarkDone();  // idempotent
  EXPECT_EQ(state->remaining_readers.load(), 1U);
  EXPECT_FALSE(state->IsPayloadReleased());
  EXPECT_EQ(ctx.grant.UsedBytes(), used_after_ready);

  // r2 can still open, read, and reset without premature release.
  ASSERT_SUCCESS(r2->Open(&ctx));
  DataChunk out;
  ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*r2, &ctx, &out, 16));
  ASSERT_TRUE(got);
  EXPECT_EQ(out.Size(), 8U);
  EXPECT_FALSE(state->IsPayloadReleased());

  // Last reader kDone releases payload and grant bytes immediately.
  r2.reset();
  EXPECT_EQ(state->remaining_readers.load(), 0U);
  EXPECT_TRUE(state->IsPayloadReleased());
  EXPECT_EQ(state->total_rows, 8U);
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);

  // Pinned states (for nested/sibling calls) must never release eagerly.
  auto pinned = std::make_shared<OocSharedCteState>(state->schema);
  pinned->PinForCalls();
  pinned->EnableEagerRelease();
  auto rp = std::make_unique<OocSharedCteSource>(pinned);
  OocSharedCteSink pinned_sink(pinned);
  ASSERT_SUCCESS(pinned_sink.Init(&ctx, 1));
  ASSERT_SUCCESS(TestConsumeChunk(pinned_sink, &ctx, 0, chunk));
  ASSERT_SUCCESS(pinned_sink.Combine(&ctx));
  ASSERT_TRUE(pinned_sink.Finalize(&ctx).HasValue());
  rp.reset();
  EXPECT_FALSE(pinned->IsPayloadReleased());
  EXPECT_GT(ctx.grant.UsedBytes(), 0U);
  pinned->ReleasePayload();
  EXPECT_TRUE(pinned->IsPayloadReleased());
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3bTest, SharedSnapshotScanBoundsQueueFallsBackAndDetaches) {
  class MultiChunkSource final : public PipelineSource {
   public:
    MultiChunkSource(Schema schema, size_t num_chunks, size_t rows_per_chunk)
        : schema_(std::move(schema)),
          num_chunks_(num_chunks),
          rows_per_chunk_(rows_per_chunk) {}
    bool CanReset() const noexcept override { return true; }
    Status Open(PipelineContext*) override {
      cur_ = 0;
      return Status::kSuccess;
    }
    Status Reset(PipelineContext* ctx) override { return Open(ctx); }
    StatusOr<bool> NextTile(PipelineContext*, TileArena& arena, TileView* out,
                            size_t) override {
      out->Reset();
      if (cur_ >= num_chunks_) return false;
      DataChunk tmp;
      tmp.Initialize(schema_, rows_per_chunk_);
      for (size_t r = 0; r < rows_per_chunk_; ++r) {
        tmp.Append(
            Row({Value(static_cast<int64_t>((cur_ * rows_per_chunk_) + r))}));
      }
      RETURN_IF_FAIL(TileViewFromDataChunk(tmp, arena, out));
      ++cur_;
      return true;
    }
    std::string Describe() const override { return "MultiChunk"; }

   private:
    Schema schema_;
    size_t num_chunks_;
    size_t rows_per_chunk_;
    size_t cur_{0};
  };

  const Schema schema("s", {Column("x", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        QueryMemoryCoordinator::Global().AcquireGrant(
                            size_t{2} << 20, size_t{64} << 10));
  PipelineContext ctx(nullptr, std::move(grant));

  // 1. Single-pass sharing across two readers with different max_rows.
  {
    auto up = std::make_shared<MultiChunkSource>(schema, 4, 8);
    auto hub = std::make_shared<SharedSnapshotScanHub>(up, 2, size_t{256} << 10,
                                                       &ctx.grant);
    auto r0 = hub->CreateReader(0);
    auto r1 = hub->CreateReader(1);
    EXPECT_TRUE(r0->CanReset());
    std::ostringstream exp;
    r0->DumpExplain(exp, 0);
    EXPECT_NE(exp.str().find("SharedSnapshotScan"), std::string::npos);
    EXPECT_NE(exp.str().find("MultiChunk"), std::string::npos);
    ASSERT_SUCCESS(r0->Open(&ctx));
    ASSERT_SUCCESS(r1->Open(&ctx));
    std::vector<int64_t> v0, v1;
    DataChunk c0, c1;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, h0, TestNextChunk(*r0, &ctx, &c0, 3));
      if (!h0) break;
      for (size_t i = 0; i < c0.Size(); ++i)
        v0.push_back(c0.RowAt(i)[0].AsInt64());
    }
    EXPECT_GT(hub->QueuedBytes(), 0U);
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, h1, TestNextChunk(*r1, &ctx, &c1, 10));
      if (!h1) break;
      for (size_t i = 0; i < c1.Size(); ++i)
        v1.push_back(c1.RowAt(i)[0].AsInt64());
    }
    EXPECT_EQ(hub->UpstreamPullCount(), 4U);
    EXPECT_EQ(hub->SoloFallbackCount(), 0U);
    EXPECT_EQ(hub->QueuedBytes(), 0U);
    EXPECT_EQ(v0.size(), 32U);
    EXPECT_EQ(v0, v1);
    r0.reset();
    r1.reset();
    hub.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  // 2. Interleaved eviction with solo_factory while r0 is still active.
  {
    auto up = std::make_shared<MultiChunkSource>(schema, 6, 32);
    auto hub = std::make_shared<SharedSnapshotScanHub>(
        up, 2, /*max_queue_bytes=*/64, &ctx.grant,
        [&]() -> std::shared_ptr<PipelineSource> {
          return std::make_shared<MultiChunkSource>(schema, 6, 32);
        });
    auto r0 = hub->CreateReader(0);
    auto r1 = hub->CreateReader(1);
    ASSERT_SUCCESS(r0->Open(&ctx));
    std::vector<int64_t> v0, v1;
    DataChunk o0, o1;
    ASSIGN_OR_ASSERT_FAIL(bool, h0_first, TestNextChunk(*r0, &ctx, &o0, 64));
    ASSERT_TRUE(h0_first);
    for (size_t i = 0; i < o0.Size(); ++i)
      v0.push_back(o0.RowAt(i)[0].AsInt64());
    EXPECT_EQ(hub->SoloFallbackCount(), 1U);
    EXPECT_EQ(hub->QueuedBytes(), 0U);
    ASSERT_SUCCESS(r1->Open(&ctx));
    bool d0 = false, d1 = false;
    while (!d0 || !d1) {
      if (!d0) {
        ASSIGN_OR_ASSERT_FAIL(bool, h, TestNextChunk(*r0, &ctx, &o0, 64));
        if (!h) d0 = true;
        for (size_t i = 0; i < o0.Size(); ++i)
          v0.push_back(o0.RowAt(i)[0].AsInt64());
      }
      if (!d1) {
        ASSIGN_OR_ASSERT_FAIL(bool, h, TestNextChunk(*r1, &ctx, &o1, 64));
        if (!h) d1 = true;
        for (size_t i = 0; i < o1.Size(); ++i)
          v1.push_back(o1.RowAt(i)[0].AsInt64());
      }
    }
    r0.reset();
    r1.reset();
    EXPECT_EQ(v0.size(), 192U);
    EXPECT_EQ(v0, v1);
    hub.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  // 3. Concurrent eviction without solo_factory waits on cv_ until peer
  //    finishes.
  {
    auto up = std::make_shared<MultiChunkSource>(schema, 6, 32);
    auto hub = std::make_shared<SharedSnapshotScanHub>(
        up, 2, /*max_queue_bytes=*/64, &ctx.grant);
    auto r0 = hub->CreateReader(0);
    auto r1 = hub->CreateReader(1);
    std::vector<int64_t> v0, v1;
    std::atomic<bool> r0_evicted{false};
    ASSERT_SUCCESS(RunParallelTasks(2, [&](size_t tid) {
      if (tid == 0) {
        ASSERT_SUCCESS(r0->Open(&ctx));
        DataChunk out;
        while (true) {
          ASSIGN_OR_ASSERT_FAIL(bool, h, TestNextChunk(*r0, &ctx, &out, 64));
          if (!h) break;
          r0_evicted.store(true, std::memory_order_release);
          for (size_t i = 0; i < out.Size(); ++i)
            v0.push_back(out.RowAt(i)[0].AsInt64());
        }
        r0.reset();
      } else {
        while (!r0_evicted.load(std::memory_order_acquire)) {
          std::this_thread::yield();
        }
        ASSERT_SUCCESS(r1->Open(&ctx));
        DataChunk out;
        while (true) {
          ASSIGN_OR_ASSERT_FAIL(bool, h, TestNextChunk(*r1, &ctx, &out, 64));
          if (!h) break;
          for (size_t i = 0; i < out.Size(); ++i)
            v1.push_back(out.RowAt(i)[0].AsInt64());
        }
        r1.reset();
      }
    }));
    EXPECT_EQ(hub->SoloFallbackCount(), 1U);
    EXPECT_EQ(hub->QueuedBytes(), 0U);
    EXPECT_EQ(v0.size(), 192U);
    EXPECT_EQ(v0, v1);
    hub.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  // 4. Early detach (LIMIT) frees queued chunks without disrupting peer.
  {
    auto up = std::make_shared<MultiChunkSource>(schema, 4, 8);
    auto hub = std::make_shared<SharedSnapshotScanHub>(up, 2, size_t{256} << 10,
                                                       &ctx.grant);
    auto r0 = hub->CreateReader(0);
    auto r1 = hub->CreateReader(1);
    ASSERT_SUCCESS(r0->Open(&ctx));
    ASSERT_SUCCESS(r1->Open(&ctx));
    DataChunk out;
    ASSIGN_OR_ASSERT_FAIL(bool, h0, TestNextChunk(*r0, &ctx, &out, 8));
    ASSERT_TRUE(h0);
    r0.reset();
    std::vector<int64_t> v1;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, h1, TestNextChunk(*r1, &ctx, &out, 16));
      if (!h1) break;
      for (size_t i = 0; i < out.Size(); ++i)
        v1.push_back(out.RowAt(i)[0].AsInt64());
    }
    r1.reset();
    EXPECT_EQ(v1.size(), 32U);
    EXPECT_EQ(hub->QueuedBytes(), 0U);
    hub.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  // 5. Non-resettable upstream without solo_factory records sticky error and
  //    reports CanReset() == false.
  {
    class OneShotSource final : public PipelineSource {
     public:
      explicit OneShotSource(Schema s) : schema_(std::move(s)) {}
      bool CanReset() const noexcept override { return false; }
      Status Open(PipelineContext*) override {
        done_ = false;
        return Status::kSuccess;
      }
      StatusOr<bool> NextTile(PipelineContext*, TileArena& arena, TileView* out,
                              size_t) override {
        out->Reset();
        if (done_) return false;
        done_ = true;
        DataChunk tmp;
        tmp.Initialize(schema_, 32);
        for (int64_t i = 0; i < 32; ++i) tmp.Append(Row({Value(i)}));
        RETURN_IF_FAIL(TileViewFromDataChunk(tmp, arena, out));
        return true;
      }
      std::string Describe() const override { return "OneShot"; }

     private:
      Schema schema_;
      bool done_{false};
    };
    auto up = std::make_shared<OneShotSource>(schema);
    auto hub = std::make_shared<SharedSnapshotScanHub>(
        up, 2, /*max_queue_bytes=*/64, &ctx.grant);
    auto r0 = hub->CreateReader(0);
    auto r1 = hub->CreateReader(1);
    EXPECT_FALSE(r0->CanReset());
    ASSERT_SUCCESS(r0->Open(&ctx));
    ASSERT_SUCCESS(r1->Open(&ctx));
    DataChunk out;
    EXPECT_EQ(TestNextChunk(*r0, &ctx, &out, 64).GetStatus().GetCode(),
              StatusCode::kMemoryLimitExceeded);
    EXPECT_EQ(TestNextChunk(*r1, &ctx, &out, 64).GetStatus().GetCode(),
              StatusCode::kMemoryLimitExceeded);
    r0.reset();
    r1.reset();
    EXPECT_EQ(hub->QueuedBytes(), 0U);
    hub.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }
}

TEST(PipelineP3bTest,
     DistinctOnToTop1OrderedLeafPreservesFirstSeenNullsAndErrors) {
  auto db_or = Database::Create("r8b_distinct_top1_" + RandomString());
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();

  auto expect_same_bits = [](const Value& actual, const Value& expected) {
    if (expected.IsNull()) {
      EXPECT_TRUE(actual.IsNull());
      return;
    }
    EXPECT_EQ(actual.type, expected.type);
    if (expected.type == ValueType::kDouble) {
      if (std::isnan(expected.AsDouble())) {
        EXPECT_TRUE(std::isnan(actual.AsDouble()));
      } else {
        EXPECT_EQ(actual.AsDouble(), expected.AsDouble());
      }
      return;
    }
    EXPECT_EQ(actual, expected);
  };

  // 1. Spilled ordered DISTINCT ON with NULL, -0.0/+0.0, NaN, and und:ci keys:
  //    always_spill=false exercises TryReduceOrderedLeafHash and must match
  //    always_spill=true (BuildSkewSorter fallback) in winner row & order.
  {
    const Schema s(
        "r8b",
        {Column("kd", ValueType::kDouble), Column("ks", ValueType::kVarChar),
         Column("id", ValueType::kInt64), Column("pad", ValueType::kVarChar)});
    const uint8_t ci = static_cast<uint8_t>(Collation::kCaseInsensitive);
    const std::string pad(4000, 'p');
    const double qnan = std::numeric_limits<double>::quiet_NaN();
    std::vector<Row> rows;
    rows.reserve(160);
    for (int64_t i = 0; i < 160; ++i) {
      Value kd;
      switch (i % 5) {
        case 0:
          kd = Value();
          break;
        case 1:
          kd = Value((i % 2 == 0) ? -0.0 : 0.0);
          break;
        case 2:
          kd = Value(qnan);
          break;
        case 3:
          kd = Value(1.5);
          break;
        default:
          kd = Value(2.5);
          break;
      }
      const Value ks =
          (i % 3 == 0) ? Value()
                       : Value(std::string((i % 2 == 0) ? "alpha" : "ALPHA"))
                             .WithCollation(ci);
      rows.push_back(Row({kd, ks, Value(i), Value(pad + std::to_string(i))}));
    }

    const std::vector<Row> expected_winners{rows[0], rows[1], rows[2], rows[3],
                                            rows[4], rows[5], rows[6], rows[8],
                                            rows[9], rows[12]};

    auto run_case = [&](bool always_spill, bool use_exprs) {
      const TestKnobsGuard guard(size_t{32} << 10, always_spill);
      TransactionContext txn = db->BeginContext();
      std::vector<slot_t> key_cols =
          use_exprs ? std::vector<slot_t>{} : std::vector<slot_t>{0, 1};
      std::vector<Expression> exprs =
          use_exprs ? std::vector<Expression>{ColumnValueExp("kd"),
                                              ColumnValueExp("ks")}
                    : std::vector<Expression>{};
      auto sink = std::make_shared<OocDistinctSink>(
          s, std::move(key_cols), "R8bTop1", std::move(exprs),
          /*preserve_input_order=*/true);
      Status st;
      PipelineExecutionMetrics metrics;
      std::vector<Row> out = ExecuteSink(s, rows, sink, &st, &metrics, &txn);
      EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);
      EXPECT_EQ(st, Status::kSuccess) << st.GetMessage();
      EXPECT_GT(metrics.ooc.spill_bytes, 0U);
      ASSERT_EQ(out.size(), expected_winners.size());
      for (size_t i = 0; i < expected_winners.size(); ++i) {
        ASSERT_EQ(out[i].Count(), s.ColumnCount());
        expect_same_bits(out[i][0], expected_winners[i][0]);
        expect_same_bits(out[i][2], expected_winners[i][2]);
      }
    };

    run_case(/*always_spill=*/false, /*use_exprs=*/false);
    run_case(/*always_spill=*/true, /*use_exprs=*/false);
    run_case(/*always_spill=*/false, /*use_exprs=*/true);
    run_case(/*always_spill=*/true, /*use_exprs=*/true);
  }

  // 2. Empty key_cols with preserve_input_order=true must exclude the internal
  //    seq column when hashing/comparing rows inside TryReduceOrderedLeafHash.
  {
    const Schema s("r8b_all", {Column("k", ValueType::kInt64),
                               Column("pad", ValueType::kVarChar)});
    const std::string pad(1200, 'q');
    std::vector<Row> rows;
    rows.reserve(140);
    for (int64_t i = 0; i < 140; ++i) {
      rows.push_back(Row({Value(i % 40), Value(std::string(pad))}));
    }
    const TestKnobsGuard guard(size_t{32} << 10, /*always_spill=*/false);
    TransactionContext txn = db->BeginContext();
    auto sink = std::make_shared<OocDistinctSink>(
        s, std::vector<slot_t>{}, "R8bAllCols", std::vector<Expression>{},
        /*preserve_input_order=*/true);
    Status st;
    PipelineExecutionMetrics metrics;
    std::vector<Row> out =
        ExecuteSink(s, std::move(rows), sink, &st, &metrics, &txn);
    EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);
    ASSERT_EQ(st, Status::kSuccess) << st.GetMessage();
    EXPECT_GT(metrics.ooc.spill_bytes, 0U);
    ASSERT_EQ(out.size(), 40U);
    for (int64_t i = 0; i < 40; ++i) {
      EXPECT_EQ(out[static_cast<size_t>(i)][0], Value(i));
    }
  }

  // 3. Trailing-row error contract: a throwing DISTINCT ON expression on a
  //    later duplicate row must still fail under spilled Top1 reduction.
  {
    const Schema s("r8b_err", {Column("k", ValueType::kInt64),
                               Column("id", ValueType::kInt64),
                               Column("pad", ValueType::kVarChar)});
    const std::string pad(1200, 'e');
    std::vector<Row> rows;
    rows.reserve(120);
    for (int64_t i = 0; i < 120; ++i) {
      rows.push_back(Row({Value(i % 40), Value(i), Value(std::string(pad))}));
    }
    Expression div_expr = BinaryExpressionExp(
        ColumnValueExp("k"), BinaryOperation::kAdd,
        BinaryExpressionExp(
            ConstantValueExp(Value(int64_t{1})), BinaryOperation::kDivide,
            BinaryExpressionExp(ColumnValueExp("id"),
                                BinaryOperation::kSubtract,
                                ConstantValueExp(Value(int64_t{99})))));
    const TestKnobsGuard guard(size_t{32} << 10, /*always_spill=*/false);
    TransactionContext txn = db->BeginContext();
    auto sink = std::make_shared<OocDistinctSink>(
        s, std::vector<slot_t>{}, "R8bErr", std::vector<Expression>{div_expr},
        /*preserve_input_order=*/true);
    Status st;
    (void)ExecuteSink(s, std::move(rows), sink, &st, nullptr, &txn);
    EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);
    EXPECT_FALSE(st.ok());
  }

  // 4. Grant accounting returns to 0 after draining and dropping the source.
  {
    const Schema s("r8b_grant", {Column("k", ValueType::kInt64),
                                 Column("pad", ValueType::kVarChar)});
    const std::string pad(1200, 'g');
    const TestKnobsGuard guard(size_t{32} << 10, /*always_spill=*/false);
    TransactionContext txn = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          QueryMemoryCoordinator::Global().AcquireGrant(
                              size_t{32} << 10, size_t{16} << 10));
    PipelineContext ctx(&txn, std::move(grant));
    auto sink = std::make_shared<OocDistinctSink>(
        s, std::vector<slot_t>{0}, "R8bGrant", std::vector<Expression>{},
        /*preserve_input_order=*/true);
    ASSERT_SUCCESS(sink->Init(&ctx, 1));
    DataChunk in;
    in.Initialize(s, 140);
    for (int64_t i = 0; i < 140; ++i) {
      in.Append(Row({Value(i % 40), Value(std::string(pad))}));
    }
    ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, 0, in));
    ASSERT_SUCCESS(sink->Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink->Finalize(&ctx));
    ASSERT_SUCCESS(src->Open(&ctx));
    DataChunk out;
    size_t count = 0;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, has, TestNextChunk(*src, &ctx, &out, 64));
      if (!has) break;
      count += out.Size();
      out.Reset();
    }
    src.reset();
    sink.reset();
    EXPECT_EQ(count, 40U);
    EXPECT_GT(ctx.spill_store.Stats().bytes_written, 0U);
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);
  }
}

TEST(PipelineP3bTest, UngroupedAggFusedSumDoubleLazyCompileAndMixedSiblingJit) {
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("ng0_agg_jit_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  {
    TransactionContext w = db->BeginContext();
    SqlEngine eng(*db);
    ASSERT_TRUE(eng.Execute(w, "CREATE TABLE t (id INT64, i INT64, d FLOAT64);")
                    .HasValue());
    ASSERT_TRUE(eng.Execute(w, "CREATE TABLE empty_t (id INT64, d FLOAT64);")
                    .HasValue());
    ASSERT_TRUE(eng.Execute(w, "CREATE TABLE nulls_t (id INT64, d FLOAT64);")
                    .HasValue());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(w, "t"));
    for (int64_t r = 1; r <= 64; ++r) {
      ASSERT_SUCCESS(tbl.Insert(w.txn_, Row({Value(r), Value(r * 2),
                                             Value(static_cast<double>(r))}))
                         .GetStatus());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, ntbl, db->GetTable(w, "nulls_t"));
    for (int64_t r = 0; r < 8; ++r) {
      ASSERT_SUCCESS(ntbl.Insert(w.txn_, Row({Value(r), Value()})).GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }

  const bool jit_on = StageEvalEnabled() && JitInt64Kernels::Available() &&
                      !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT");
  auto count_dumps = [](const std::filesystem::path& dir,
                        std::string_view needle) {
    size_t count = 0;
    std::error_code ec;
    if (!std::filesystem::exists(dir, ec)) return count;
    for (const auto& entry : std::filesystem::directory_iterator(dir, ec)) {
      const std::string name = entry.path().filename().string();
      if (name.ends_with(".ll") && !name.ends_with(".pre.ll") &&
          name.find(needle) != std::string::npos) {
        ++count;
      }
    }
    return count;
  };

  if (jit_on) {
    const auto empty_dir = std::filesystem::temp_directory_path() /
                           ("tl_jit_empty_" + RandomString());
    const ScopeExit rm_empty([&] {
      std::error_code ec;
      std::filesystem::remove_all(empty_dir, ec);
    });
    {
      const ScopedEnvVar dump("TINYLAMB_JIT_DUMP_DIR",
                              empty_dir.string().c_str());
      (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
      TransactionContext ro = db->BeginReadOnlyContext();
      SqlEngine eng(*db);
      ASSIGN_OR_ASSERT_FAIL(
          Executor, exec, eng.Prepare(ro, "SELECT SUM(d * 0.5) FROM empty_t;"));
      DataChunk out;
      ASSERT_EQ(exec->NextBatch(&out), 1U);
      EXPECT_TRUE(out.RowAt(0)[0].IsNull());
      ASSERT_SUCCESS(exec->GetStatus());
      ASSERT_SUCCESS(ro.Abort());
    }
    EXPECT_EQ(count_dumps(empty_dir, "tinylamb_reduce_stage"), 0U);
    EXPECT_EQ(count_dumps(empty_dir, "tinylamb_scalar_stage"), 0U);

    const auto fused_dir = std::filesystem::temp_directory_path() /
                           ("tl_jit_fused_" + RandomString());
    const ScopeExit rm_fused([&] {
      std::error_code ec;
      std::filesystem::remove_all(fused_dir, ec);
    });
    {
      const ScopedEnvVar dump("TINYLAMB_JIT_DUMP_DIR",
                              fused_dir.string().c_str());
      (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
      TransactionContext ro = db->BeginReadOnlyContext();
      SqlEngine eng(*db);
      ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                            eng.Prepare(ro, "SELECT SUM(d * 0.5) FROM t;"));
      DataChunk out;
      ASSERT_EQ(exec->NextBatch(&out), 1U);
      EXPECT_DOUBLE_EQ(out.RowAt(0)[0].AsDouble(), 1040.0);
      ASSERT_SUCCESS(exec->GetStatus());
      std::ostringstream ds;
      exec->Dump(ds, 0);
      EXPECT_NE(ds.str().find("lamb_agg_fused_batches="), std::string::npos)
          << ds.str();
      EXPECT_EQ(ds.str().find("lamb_agg_fused_batches=0 "), std::string::npos)
          << ds.str();
      ASSERT_SUCCESS(ro.Abort());
    }
    EXPECT_GE(count_dumps(fused_dir, "tinylamb_reduce_stage"), 1U);
    EXPECT_EQ(count_dumps(fused_dir, "tinylamb_scalar_stage"), 0U);
  }

  {
    TransactionContext ro = db->BeginReadOnlyContext();
    SqlEngine eng(*db);
    ASSIGN_OR_ASSERT_FAIL(
        Executor, null_exec,
        eng.Prepare(ro, "SELECT SUM(d), AVG(d) FROM nulls_t;"));
    DataChunk out;
    ASSERT_EQ(null_exec->NextBatch(&out), 1U);
    EXPECT_TRUE(out.RowAt(0)[0].IsNull());
    EXPECT_TRUE(out.RowAt(0)[1].IsNull());
    ASSERT_SUCCESS(null_exec->GetStatus());

    ASSIGN_OR_ASSERT_FAIL(
        Executor, mixed_exec,
        eng.Prepare(ro, "SELECT COUNT(*), SUM(i), SUM(d), MIN(d) FROM t;"));
    out.Reset();
    ASSERT_EQ(mixed_exec->NextBatch(&out), 1U);
    EXPECT_EQ(out.RowAt(0)[0], Value(int64_t{64}));
    EXPECT_EQ(out.RowAt(0)[1], Value(int64_t{4160}));
    EXPECT_DOUBLE_EQ(out.RowAt(0)[2].AsDouble(), 2080.0);
    EXPECT_DOUBLE_EQ(out.RowAt(0)[3].AsDouble(), 1.0);
    ASSERT_SUCCESS(mixed_exec->GetStatus());
    if (jit_on) {
      std::ostringstream ds;
      mixed_exec->Dump(ds, 0);
      EXPECT_NE(ds.str().find("lamb_agg_fused_batches="), std::string::npos)
          << ds.str();
      EXPECT_EQ(ds.str().find("lamb_agg_fused_batches=0 "), std::string::npos)
          << ds.str();
    }
    ASSERT_SUCCESS(ro.Abort());
  }

  // Edge cases on single-agg dense SUM/AVG(DOUBLE) and mixed ng==0 NaN bailout.
  const Schema d_sc("d", {Column("d", ValueType::kDouble)});
  const Schema s_sc("o", {Column("s", ValueType::kDouble)});
  auto run_sum_d = [&](const std::vector<Value>& vals) -> StatusOr<Value> {
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    OocGroupAggSink sink(
        d_sc, {},
        {AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("d"))},
        s_sc);
    RETURN_IF_FAIL(sink.Init(&ctx, 1));
    DataChunk ch(d_sc, vals.size());
    for (const Value& v : vals) ch.Append(Row({v}));
    RETURN_IF_FAIL(TestConsumeChunk(sink, &ctx, 0, ch));
    RETURN_IF_FAIL(sink.Combine(&ctx));
    ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, src, sink.Finalize(&ctx));
    RETURN_IF_FAIL(src->Open(&ctx));
    DataChunk out;
    ASSIGN_OR_RETURN(bool, has, TestNextChunk(*src, &ctx, &out, 4));
    if (!has || out.Empty()) return Status::kRuntimeError;
    return out.RowAt(0)[0];
  };
  ASSIGN_OR_ASSERT_FAIL(Value, nz, run_sum_d({Value(-0.0), Value(-0.0)}));
  EXPECT_TRUE(std::signbit(nz.AsDouble()));
  ASSIGN_OR_ASSERT_FAIL(
      Value, nan_v,
      run_sum_d({Value(1.0), Value(std::numeric_limits<double>::quiet_NaN())}));
  EXPECT_TRUE(std::isnan(nan_v.AsDouble()));
  ASSIGN_OR_ASSERT_FAIL(
      Value, inf_v,
      run_sum_d({Value(1.0), Value(std::numeric_limits<double>::infinity())}));
  EXPECT_TRUE(std::isinf(inf_v.AsDouble()));
  const auto ovf = run_sum_d({Value(std::numeric_limits<double>::max()),
                              Value(std::numeric_limits<double>::max())});
  EXPECT_FALSE(ovf.HasValue());
  ASSIGN_OR_ASSERT_FAIL(Value, mixed_null,
                        run_sum_d({Value(), Value(2.5), Value(), Value(1.5)}));
  EXPECT_DOUBLE_EQ(mixed_null.AsDouble(), 4.0);
  ASSIGN_OR_ASSERT_FAIL(Value, all_null_d, run_sum_d({Value(), Value()}));
  EXPECT_TRUE(all_null_d.IsNull());

  // Single-agg monomorphic AVG(DOUBLE) with both JIT and scalar fallback
  // (FE_TOWARDZERO disables ExactF64Sum::CanUseTwoSum(), forcing
  // AddDoubleExactLazy while staging into the stack-local ExactF64Sum).
  auto run_avg_d =
      [&](const std::vector<std::pair<std::vector<Value>, bool>>& batches)
      -> StatusOr<Value> {
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    OocGroupAggSink sink(
        d_sc, {},
        {AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("d"))},
        s_sc);
    RETURN_IF_FAIL(sink.Init(&ctx, 1));
    for (const auto& [vals, toward_zero] : batches) {
      DataChunk ch(d_sc, vals.size());
      for (const Value& v : vals) ch.Append(Row({v}));
      const int prev_round = std::fegetround();
      const ScopeExit restore_round([prev_round, toward_zero]() noexcept {
        if (toward_zero) (void)std::fesetround(prev_round);
      });
      if (toward_zero) {
        if (std::fesetround(FE_TOWARDZERO) != 0) return Status::kRuntimeError;
        EXPECT_FALSE(ExactF64Sum::CanUseTwoSum());
      }
      RETURN_IF_FAIL(TestConsumeChunk(sink, &ctx, 0, ch));
    }
    RETURN_IF_FAIL(sink.Combine(&ctx));
    ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, src, sink.Finalize(&ctx));
    RETURN_IF_FAIL(src->Open(&ctx));
    DataChunk out;
    ASSIGN_OR_RETURN(bool, has, TestNextChunk(*src, &ctx, &out, 4));
    if (!has || out.Empty()) return Status::kRuntimeError;
    return out.RowAt(0)[0];
  };
  for (const bool toward_zero : {false, true}) {
    SCOPED_TRACE(testing::Message() << "toward_zero=" << toward_zero);
    ASSIGN_OR_ASSERT_FAIL(
        Value, avg_ok,
        run_avg_d({{{Value(2.0), Value(4.0), Value(6.0)}, toward_zero}}));
    EXPECT_DOUBLE_EQ(avg_ok.AsDouble(), 4.0);
    ASSIGN_OR_ASSERT_FAIL(
        Value, avg_mixed_null,
        run_avg_d({{{Value(), Value(2.0), Value(), Value(6.0)}, toward_zero}}));
    EXPECT_DOUBLE_EQ(avg_mixed_null.AsDouble(), 4.0);
    ASSIGN_OR_ASSERT_FAIL(Value, avg_all_null,
                          run_avg_d({{{Value(), Value()}, toward_zero}}));
    EXPECT_TRUE(avg_all_null.IsNull());
    ASSIGN_OR_ASSERT_FAIL(
        Value, avg_nz, run_avg_d({{{Value(-0.0), Value(-0.0)}, toward_zero}}));
    EXPECT_DOUBLE_EQ(avg_nz.AsDouble(), 0.0);
    EXPECT_TRUE(std::signbit(avg_nz.AsDouble()));
    ASSIGN_OR_ASSERT_FAIL(
        Value, avg_nan,
        run_avg_d(
            {{{Value(1.0), Value(std::numeric_limits<double>::quiet_NaN())},
              toward_zero}}));
    EXPECT_TRUE(std::isnan(avg_nan.AsDouble()));
    ASSIGN_OR_ASSERT_FAIL(
        Value, avg_pinf,
        run_avg_d(
            {{{Value(1.0), Value(std::numeric_limits<double>::infinity())},
              toward_zero}}));
    EXPECT_TRUE(std::isinf(avg_pinf.AsDouble()));
    EXPECT_FALSE(std::signbit(avg_pinf.AsDouble()));
    ASSIGN_OR_ASSERT_FAIL(
        Value, avg_ninf,
        run_avg_d(
            {{{Value(1.0), Value(-std::numeric_limits<double>::infinity())},
              toward_zero}}));
    EXPECT_TRUE(std::isinf(avg_ninf.AsDouble()));
    EXPECT_TRUE(std::signbit(avg_ninf.AsDouble()));
    ASSIGN_OR_ASSERT_FAIL(
        Value, avg_inf_cancel,
        run_avg_d({{{Value(std::numeric_limits<double>::infinity()),
                     Value(-std::numeric_limits<double>::infinity())},
                    toward_zero}}));
    EXPECT_TRUE(std::isnan(avg_inf_cancel.AsDouble()));
  }
  ASSIGN_OR_ASSERT_FAIL(Value, avg_multi_fb,
                        run_avg_d({{{Value(), Value()}, true},
                                   {{Value(2.0), Value(4.0)}, true},
                                   {{Value(6.0), Value(8.0)}, false},
                                   {{Value()}, true}}));
  EXPECT_DOUBLE_EQ(avg_multi_fb.AsDouble(), 5.0);

  const Schema m_sc(
      "m", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble)});
  const Schema mo_sc(
      "mo",
      {Column("c", ValueType::kInt64), Column("si", ValueType::kInt64),
       Column("sd", ValueType::kDouble), Column("md", ValueType::kDouble)});
  PipelineContext mctx(nullptr, QueryMemoryGrant{});
  OocGroupAggSink msink(
      m_sc, {},
      {AggregateExpressionExp(AggregationType::kCount, nullptr),
       AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("i")),
       AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("d")),
       AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("d"))},
      mo_sc);
  ASSERT_SUCCESS(msink.Init(&mctx, 1));
  DataChunk mch(m_sc, 4);
  mch.Append(Row({Value(int64_t{10}), Value(5.0)}));
  mch.Append(Row(
      {Value(int64_t{20}), Value(std::numeric_limits<double>::quiet_NaN())}));
  mch.Append(Row({Value(int64_t{30}), Value(2.0)}));
  ASSERT_SUCCESS(TestConsumeChunk(msink, &mctx, 0, mch));
  ASSERT_SUCCESS(msink.Combine(&mctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, msrc,
                        msink.Finalize(&mctx));
  ASSERT_SUCCESS(msrc->Open(&mctx));
  DataChunk mout;
  ASSIGN_OR_ASSERT_FAIL(bool, mhas, TestNextChunk(*msrc, &mctx, &mout, 4));
  ASSERT_TRUE(mhas);
  EXPECT_EQ(mout.RowAt(0)[0], Value(int64_t{3}));
  EXPECT_EQ(mout.RowAt(0)[1], Value(int64_t{60}));
  EXPECT_TRUE(std::isnan(mout.RowAt(0)[2].AsDouble()));
  EXPECT_TRUE(std::isnan(mout.RowAt(0)[3].AsDouble()));
  if (jit_on) {
    EXPECT_GT(mctx.lamb_group_jit_batches.load(), 0U);
  }
}

TEST(PipelineP3bTest,
     HashJoinNoBytesJitProbeBuildLeftDfDynamicBypassAndTupleResume) {
  const Schema k_sc(
      "k", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  auto check_df = [&](JoinKind kind, bool build_left, bool expect_rf) {
    SCOPED_TRACE(testing::Message() << "kind=" << static_cast<int>(kind)
                                    << " build_left=" << build_left);
    OocHashJoinSpec spec;
    spec.kind = kind;
    spec.build_left = build_left;
    spec.left_schema = k_sc;
    spec.right_schema = k_sc;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.dynamic_filter = true;
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    OocHashBuildSink build(jc, "DfBuild");
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    ASSERT_SUCCESS(build.Init(&ctx, 1));
    DataChunk bc(k_sc, 4);
    for (int64_t i = 0; i < 4; ++i) bc.Append(Row({Value(i), Value(i * 10)}));
    ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bc));
    ASSERT_TRUE(build.Finalize(&ctx).HasValue());
    EXPECT_EQ(jc->runtime_filter != nullptr, expect_rf)
        << jc->dynamic_filter_description;
    if (expect_rf && kind == JoinKind::kInner &&
        !platform::EnvTruthy("TINYLAMB_DISABLE_RPT_DYNAMIC")) {
      ASSERT_NE(jc->runtime_filter, nullptr);
      for (int64_t i = 0; i < 4096; ++i) {
        EXPECT_FALSE(jc->runtime_filter->Reject(i % 4));
      }
      EXPECT_TRUE(jc->runtime_filter->IsDynamicallyBypassed());
    }
  };
  check_df(JoinKind::kInner, false, true);
  check_df(JoinKind::kLeftOuter, true, true);
  check_df(JoinKind::kLeftOuter, false, false);
  check_df(JoinKind::kSemi, true, true);
  check_df(JoinKind::kSemi, false, true);
  check_df(JoinKind::kAnti, true, true);
  check_df(JoinKind::kAnti, false, false);
  // kNullAwareAnti with build_left=true is rejected by ValidateMarkSingleSpec.
  check_df(JoinKind::kNullAwareAnti, false, false);
  check_df(JoinKind::kRightOuter, false, true);
  check_df(JoinKind::kRightOuter, true, false);
  check_df(JoinKind::kFullOuter, false, false);

  const Schema c_sc(
      "c", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64),
            Column("v", ValueType::kInt64)});
  std::vector<DataChunk> probe_chunks;
  for (int c = 0; c < 2; ++c) {
    DataChunk pc(c_sc, 4);
    if (c == 0) {
      pc.Append(
          Row({Value(int64_t{1}), Value(int64_t{10}), Value(int64_t{c})}));
      pc.Append(Row({Value(), Value(int64_t{10}), Value(int64_t{c})}));
      pc.Append(
          Row({Value(int64_t{2}), Value(int64_t{20}), Value(int64_t{c})}));
      pc.Append(
          Row({Value(int64_t{9}), Value(int64_t{90}), Value(int64_t{c})}));
    } else {
      // Permute keys across chunks so stale cached hashes would mis-probe.
      pc.Append(
          Row({Value(int64_t{9}), Value(int64_t{90}), Value(int64_t{c})}));
      pc.Append(
          Row({Value(int64_t{2}), Value(int64_t{20}), Value(int64_t{c})}));
      pc.Append(Row({Value(), Value(int64_t{10}), Value(int64_t{c})}));
      pc.Append(
          Row({Value(int64_t{1}), Value(int64_t{10}), Value(int64_t{c})}));
    }
    probe_chunks.push_back(std::move(pc));
  }
  for (bool parallel : {false, true}) {
    OocHashJoinSpec spec;
    spec.kind = JoinKind::kInner;
    spec.build_left = false;
    spec.left_schema = c_sc;
    spec.right_schema = c_sc;
    spec.left_cols = {0, 1};
    spec.right_cols = {0, 1};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    OocHashBuildSink build(jc, "TupleBuild");
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    ASSERT_SUCCESS(build.Init(&ctx, 1));
    DataChunk bc(c_sc, 10);
    for (int64_t j = 0; j < 5; ++j) {
      bc.Append(Row({Value(int64_t{1}), Value(int64_t{10}), Value(100 + j)}));
      bc.Append(Row({Value(int64_t{2}), Value(int64_t{20}), Value(200 + j)}));
    }
    ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bc));
    ASSERT_TRUE(build.Finalize(&ctx).HasValue());
    ASSERT_TRUE(jc->tuple_index_ready);

    OocAdaptiveHashProbeSource src(jc, MakeTestTileSource(probe_chunks), {},
                                   "TupleProbe");
    std::vector<std::tuple<int64_t, int64_t, int64_t>> got;
    if (parallel) {
      ASSERT_SUCCESS(src.OpenParallel(&ctx, 2));
      for (size_t w = 0; w < 2; ++w) {
        DataChunk out;
        for (;;) {
          ASSIGN_OR_ASSERT_FAIL(bool, has,
                                TestNextChunkParallel(src, &ctx, w, &out, 3));
          if (!has) break;
          for (size_t r = 0; r < out.Size(); ++r) {
            const Row row = out.RowAt(r);
            got.emplace_back(row[0].value.int_value, row[2].value.int_value,
                             row[5].value.int_value);
          }
          out.Reset();
        }
      }
    } else {
      ASSERT_SUCCESS(src.Open(&ctx));
      DataChunk out;
      for (;;) {
        ASSIGN_OR_ASSERT_FAIL(bool, has, TestNextChunk(src, &ctx, &out, 3));
        if (!has) break;
        for (size_t r = 0; r < out.Size(); ++r) {
          const Row row = out.RowAt(r);
          got.emplace_back(row[0].value.int_value, row[2].value.int_value,
                           row[5].value.int_value);
        }
        out.Reset();
      }
    }
    std::ranges::sort(got);

    std::vector<std::tuple<int64_t, int64_t, int64_t>> expected;
    for (int64_t c = 0; c < 2; ++c) {
      for (int64_t j = 0; j < 5; ++j) {
        expected.emplace_back(1, c, 100 + j);
        expected.emplace_back(2, c, 200 + j);
      }
    }
    std::ranges::sort(expected);
    EXPECT_EQ(got, expected) << "parallel=" << parallel;
  }
}

TEST(PipelineP3bTest,
     FullScanKeepsTypedIntRuntimeFiltersAndReattachesOnVarcharFilter) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("fs_rf_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("s", ValueType::kVarChar)});
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, schema));
    for (int64_t i = 0; i < 60; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(w.txn_,
                     Row({Value(i), Value(i % 10),
                          Value(std::string(i % 2 == 0 ? "even" : "odd"))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  const auto rf_a =
      RuntimeFilterBuilder::FromKeys({3, 12, 13, 14, 15, 22, 33, 42});
  const auto rf_b = RuntimeFilterBuilder::FromKeys({2, 3});
  StringRuntimeFilterBuilder sb;
  sb.Observe("even");
  const auto rf_s = sb.Build();
  ASSERT_NE(rf_a, nullptr);
  ASSERT_NE(rf_b, nullptr);
  ASSERT_NE(rf_s, nullptr);

  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "t"));
  auto drain = [](FullScan& scan) {
    std::vector<int64_t> ids;
    DataChunk ch;
    while (scan.NextBatch(&ch, 16) > 0) {
      for (size_t r = 0; r < ch.Size(); ++r) {
        ids.push_back(ch.RowAt(r)[0].value.int_value);
      }
    }
    EXPECT_SUCCESS(scan.GetStatus());
    std::ranges::sort(ids);
    return ids;
  };

  FullScan int_only(ro.txn_, tbl);
  ASSERT_TRUE(int_only.AttachRuntimeFilter(rf_a, 0, ValueType::kInt64));
  ASSERT_TRUE(int_only.AttachRuntimeFilter(rf_b, 1, ValueType::kInt64));
  EXPECT_EQ(drain(int_only), (std::vector<int64_t>{3, 12, 13, 22, 33, 42}));

  const auto rf_b_only2 = RuntimeFilterBuilder::FromKeys({2});
  FullScan int_then_str(ro.txn_, tbl);
  ASSERT_TRUE(int_then_str.AttachRuntimeFilter(rf_a, 0, ValueType::kInt64));
  ASSERT_TRUE(
      int_then_str.AttachRuntimeFilter(rf_b_only2, 1, ValueType::kInt64));
  ASSERT_TRUE(int_then_str.AttachRuntimeFilter(rf_s, 2, ValueType::kVarChar));
  EXPECT_EQ(drain(int_then_str), (std::vector<int64_t>{12, 22, 42}));
  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3bTest, TwoLevelCorrelatedSubqueryPreservesAncestorCaptures) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("subq_cap_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  TransactionContext ctx = db->BeginContext();
  SqlEngine eng(*db);
  auto exec_ok = [&](const std::string& sql) {
    auto res = eng.Execute(ctx, sql);
    ASSERT_TRUE(res.HasValue()) << sql << " err=" << eng.LastError();
    (void)res.Value().Collect();
    ASSERT_SUCCESS(res.Value().GetStatus()) << sql;
  };
  exec_ok("CREATE TABLE g (id INT64);");
  exec_ok("CREATE TABLE m (id INT64);");
  exec_ok("CREATE TABLE c (gid INT64, mid INT64);");
  exec_ok("INSERT INTO g VALUES (1), (2);");
  exec_ok("INSERT INTO m VALUES (10), (20);");
  exec_ok("INSERT INTO c VALUES (1, 10), (1, 10), (2, 20);");

  ASSIGN_OR_ASSERT_FAIL(
      Executor, exec,
      eng.Prepare(ctx,
                  "SELECT g.id, (SELECT SUM((SELECT COUNT(*) FROM c "
                  "WHERE c.gid = g.id AND c.mid = m.id)) FROM m) "
                  "FROM g ORDER BY g.id;"));
  std::vector<Row> got;
  DataChunk ch;
  while (exec->NextBatch(&ch) > 0) {
    for (size_t r = 0; r < ch.Size(); ++r) got.push_back(ch.RowAt(r));
  }

  ASSERT_SUCCESS(exec->GetStatus());
  ASSERT_EQ(got.size(), 2U);
  EXPECT_EQ(got[0], Row({Value(int64_t{1}), Value(int64_t{2})}));
  EXPECT_EQ(got[1], Row({Value(int64_t{2}), Value(int64_t{1})}));
  ASSERT_SUCCESS(ctx.Abort());
}

TEST(PipelineP3bTest, GroupedJitAggExceedingL2PrefetchThresholdMatchesExact) {
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  constexpr size_t kGroups = 5000;
  constexpr size_t kBatch = 1024;
  const std::array<JitGroupAggSpec, 6> layout_specs{{
      {.kind = JitStageAggKind::kCountStar, .needs_count = true},
      {.kind = JitStageAggKind::kSumInt64, .meta_kind_byte = 1},
      {.kind = JitStageAggKind::kSumInt64,
       .meta_kind_byte = 1,
       .nullable = true},
      {.kind = JitStageAggKind::kSumInt64,
       .meta_kind_byte = 1,
       .needs_count = true},
      {.kind = JitStageAggKind::kMinInt64, .meta_kind_byte = 1},
      {.kind = JitStageAggKind::kMaxInt64,
       .meta_kind_byte = 1,
       .nullable = true},
  }};
  const AggStateLayout expected_layout = AggStateLayout::Build(layout_specs);
  ASSERT_GT(expected_layout.record_bytes, 64U);
  ASSERT_GT(kGroups * expected_layout.record_bytes,
            TileSizingOptions::kDefaultL2PerCoreBytes);

  const Schema in_sc(
      "g", {Column("k", ValueType::kInt64), Column("v1", ValueType::kInt64),
            Column("v2", ValueType::kInt64)});
  const Schema out_sc(
      "o", {Column("k", ValueType::kInt64), Column("c", ValueType::kInt64),
            Column("s1", ValueType::kInt64), Column("s2", ValueType::kInt64),
            Column("a1", ValueType::kDouble), Column("mn1", ValueType::kInt64),
            Column("mx2", ValueType::kInt64)});
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  OocGroupAggSink sink(
      in_sc, {ColumnValueExp("k")},
      {AggregateExpressionExp(AggregationType::kCount, nullptr),
       AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v1")),
       AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v2")),
       AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("v1")),
       AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("v1")),
       AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("v2"))},
      out_sc);
  ASSERT_SUCCESS(sink.Init(&ctx, 1));

  // Pass 1 populates all 5000 groups (crossing kDefaultL2PerCoreBytes).
  // Pass 2 probes in a coprime-strided order with tail chunks of 13 and 5 rows
  // (above and below the 8-row prefetch distance) while state_bytes > L2.
  std::vector<int64_t> exp_cnt(kGroups, 0);
  std::vector<int64_t> exp_s1(kGroups, 0);
  std::vector<int64_t> exp_s2(kGroups, 0);
  std::vector<bool> exp_has_v2(kGroups, false);
  std::vector<int64_t> exp_mn1(kGroups, INT64_MAX);
  std::vector<int64_t> exp_mx2(kGroups, INT64_MIN);
  auto feed_row = [&](DataChunk& ch, size_t g, int64_t v1,
                      std::optional<int64_t> v2) {
    ch.Append(Row({Value(static_cast<int64_t>(g)), Value(v1),
                   v2 ? Value(*v2) : Value()}));
    ++exp_cnt[g];
    exp_s1[g] += v1;
    exp_mn1[g] = std::min(exp_mn1[g], v1);
    if (v2) {
      exp_s2[g] += *v2;
      exp_mx2[g] = std::max(exp_mx2[g], *v2);
      exp_has_v2[g] = true;
    }
  };
  for (size_t start = 0; start < kGroups; start += kBatch) {
    const size_t end = std::min(kGroups, start + kBatch);
    DataChunk ch(in_sc, end - start);
    for (size_t g = start; g < end; ++g) {
      const auto v1 = static_cast<int64_t>(g * 3 + 1);
      const std::optional<int64_t> v2 =
          (g % 7 == 0) ? std::nullopt
                       : std::optional<int64_t>(static_cast<int64_t>(g) - 500);
      feed_row(ch, g, v1, v2);
    }
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, ch));
  }
  for (size_t start = 0; start < kGroups; start += kBatch) {
    const size_t end = std::min(kGroups, start + kBatch);
    DataChunk ch(in_sc, end - start);
    for (size_t i = start; i < end; ++i) {
      const size_t g = (i * 997U + 13U) % kGroups;
      const auto v1 = static_cast<int64_t>(g) - 1000;
      const std::optional<int64_t> v2 =
          (g % 7 == 0) ? std::nullopt
                       : std::optional<int64_t>(static_cast<int64_t>(g * 2));
      feed_row(ch, g, v1, v2);
    }
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, ch));
  }
  for (const size_t tail_len : {size_t{13}, size_t{5}}) {
    DataChunk ch(in_sc, tail_len);
    for (size_t i = 0; i < tail_len; ++i) {
      const size_t g = (i * 389U + tail_len) % kGroups;
      feed_row(ch, g, static_cast<int64_t>(i) + 10,
               static_cast<int64_t>(i) * 5);
    }
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, ch));
  }
  ASSERT_SUCCESS(sink.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                        sink.Finalize(&ctx));
  ASSERT_SUCCESS(src->Open(&ctx));
  std::vector<bool> seen(kGroups, false);
  size_t total_rows = 0;
  DataChunk out;
  for (;;) {
    out.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, has, TestNextChunk(*src, &ctx, &out, kBatch));
    if (!has) break;
    for (size_t r = 0; r < out.Size(); ++r) {
      const Row row = out.RowAt(r);
      const auto g = static_cast<size_t>(row[0].AsInt64());
      ASSERT_LT(g, kGroups);
      ASSERT_FALSE(seen[g]);
      seen[g] = true;
      ++total_rows;
      EXPECT_EQ(row[1].AsInt64(), exp_cnt[g]);
      EXPECT_EQ(row[2].AsInt64(), exp_s1[g]);
      if (exp_has_v2[g]) {
        EXPECT_EQ(row[3].AsInt64(), exp_s2[g]);
        EXPECT_EQ(row[6].AsInt64(), exp_mx2[g]);
      } else {
        EXPECT_TRUE(row[3].IsNull());
        EXPECT_TRUE(row[6].IsNull());
      }
      EXPECT_DOUBLE_EQ(row[4].AsDouble(), static_cast<double>(exp_s1[g]) /
                                              static_cast<double>(exp_cnt[g]));
      EXPECT_EQ(row[5].AsInt64(), exp_mn1[g]);
    }
  }

  EXPECT_EQ(total_rows, kGroups);
  if (StageEvalEnabled() && JitInt64Kernels::Available() &&
      !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT")) {
    EXPECT_GE(ctx.lamb_group_jit_batches.load(), 12U);
  }
}

TEST(PipelineP3bTest, R4bGateZeroAndOneRowNoCompileSharedWorkersAndTelemetry) {
  std::atomic<size_t> counter{0};
  EXPECT_FALSE(R4bGate::WouldReach(0, 0, 0));
  EXPECT_FALSE(R4bGate::WouldReach(10, 0, 1));
  EXPECT_FALSE(R4bGate::WouldReach(0, 100, SIZE_MAX));
  EXPECT_TRUE(R4bGate::WouldReach(SIZE_MAX - 2, 10, SIZE_MAX - 1));
  EXPECT_FALSE(R4bGate::ObserveRows(counter, 0, 0));
  EXPECT_FALSE(R4bGate::ObserveRows(counter, 100, SIZE_MAX));
  EXPECT_EQ(counter.load(), 0U);
  counter.store(SIZE_MAX - 2);
  EXPECT_TRUE(R4bGate::ObserveRows(counter, 10, SIZE_MAX - 1));
  EXPECT_EQ(counter.load(), SIZE_MAX);
  EXPECT_TRUE(R4bGate::ObserveRows(counter, 1, SIZE_MAX - 1));

  std::atomic<uint64_t> compile_ns{0};
  std::atomic<uint64_t> compiles{0};
  const JitCompileSink sink{&compile_ns, &compiles};
  sink.RecordMs(std::numeric_limits<double>::quiet_NaN());
  sink.RecordMs(-1.0);
  sink.RecordMs(std::numeric_limits<double>::infinity());
  EXPECT_EQ(compiles.load(), 3U);
  EXPECT_EQ(compile_ns.load(), 0U);
  sink.RecordMs(1e30);
  EXPECT_EQ(compiles.load(), 4U);
  EXPECT_EQ(compile_ns.load(),
            static_cast<uint64_t>(std::numeric_limits<int64_t>::max()));

  const bool jit_on = StageEvalEnabled() && JitInt64Kernels::Available() &&
                      !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT");
  const Schema proj_in("t", {Column("x", ValueType::kInt64)});
  const auto make_eq_expr = [] {
    return std::vector<NamedExpression>{NamedExpression(
        "eq",
        BinaryExpressionExp(ColumnValueExp("t.x"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{1}))))};
  };
  const Schema agg_in(
      "g", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const Schema agg_out(
      "o", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64)});
  const auto make_agg_chunk = [&](size_t rows, int64_t base) {
    DataChunk ch(agg_in, rows);
    for (size_t i = 0; i < rows; ++i) {
      ch.Append(Row({Value(static_cast<int64_t>(i % 2)),
                     Value(base + static_cast<int64_t>(i))}));
    }
    return ch;
  };
  const auto drain_agg = [&](PipelineContext& ctx, OocGroupAggSink& agg) {
    std::vector<Row> rows;
    EXPECT_EQ(agg.Combine(&ctx), Status::kSuccess);
    auto src_or = agg.Finalize(&ctx);
    EXPECT_TRUE(src_or.HasValue());
    if (!src_or.HasValue()) return rows;
    auto src = src_or.MoveValue();
    EXPECT_EQ(src->Open(&ctx), Status::kSuccess);
    DataChunk out;
    for (;;) {
      out.Reset();
      auto has = TestNextChunk(*src, &ctx, &out, 64);
      EXPECT_TRUE(has.HasValue());
      if (!has.HasValue() || !has.Value()) break;
      for (size_t r = 0; r < out.Size(); ++r) rows.push_back(out.RowAt(r));
    }
    return rows;
  };

  {
    const ScopedEnvVar default_thresh("TINYLAMB_JIT_THRESHOLD_ROWS", nullptr);
    (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);

    PipelineContext pctx(nullptr, QueryMemoryGrant{});
    ProjectOp proj(make_eq_expr(), proj_in);
    ASSERT_SUCCESS(proj.Open(&pctx));
    DataChunk empty_in(proj_in, 0);
    DataChunk one_in(proj_in, 1);
    one_in.Append(Row({Value(int64_t{1})}));
    DataChunk out;
    bool exhausted = false;
    ASSERT_SUCCESS(TestProcessChunk(proj, &pctx, empty_in, &out, &exhausted));
    EXPECT_EQ(out.Size(), 0U);
    out.Reset();
    ASSERT_SUCCESS(TestProcessChunk(proj, &pctx, one_in, &out, &exhausted));
    ASSERT_EQ(out.Size(), 1U);
    EXPECT_EQ(out.RowAt(0)[0], Value(int64_t{1}));
    EXPECT_EQ(pctx.jit_compiles.load(), 0U);
    EXPECT_EQ(pctx.jit_compile_ns.load(), 0U);
    EXPECT_EQ(pctx.lamb_project_jit_batches.load(), 0U);

    PipelineContext actx(nullptr, QueryMemoryGrant{});
    OocGroupAggSink agg(
        agg_in, {ColumnValueExp("k")},
        {AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("x"))},
        agg_out);
    ASSERT_SUCCESS(agg.Init(&actx, 1));
    ASSERT_SUCCESS(TestConsumeChunk(agg, &actx, 0, make_agg_chunk(0, 0)));
    ASSERT_SUCCESS(TestConsumeChunk(agg, &actx, 0, make_agg_chunk(1, 7)));
    const auto rows = drain_agg(actx, agg);
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0], Row({Value(int64_t{0}), Value(int64_t{7})}));
    EXPECT_EQ(actx.jit_compiles.load(), 0U);
    EXPECT_EQ(actx.jit_compile_ns.load(), 0U);
    EXPECT_EQ(actx.lamb_group_jit_batches.load(), 0U);
  }

  {
    const ScopedEnvVar zero_thresh("TINYLAMB_JIT_THRESHOLD_ROWS", "0");
    (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);

    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    ProjectOp proj(make_eq_expr(), proj_in);
    ASSERT_SUCCESS(proj.Open(&ctx));
    DataChunk empty_in(proj_in, 0);
    DataChunk out;
    bool exhausted = false;
    ASSERT_SUCCESS(TestProcessChunk(proj, &ctx, empty_in, &out, &exhausted));
    OocGroupAggSink agg(
        agg_in, {ColumnValueExp("k")},
        {AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("x"))},
        agg_out);
    ASSERT_SUCCESS(agg.Init(&ctx, 1));
    ASSERT_SUCCESS(TestConsumeChunk(agg, &ctx, 0, make_agg_chunk(0, 0)));
    EXPECT_TRUE(drain_agg(ctx, agg).empty());
    EXPECT_EQ(ctx.jit_compiles.load(), 0U);
    EXPECT_EQ(ctx.jit_compile_ns.load(), 0U);
  }

  {
    (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
    {
      const ScopedEnvVar shared_thresh("TINYLAMB_JIT_THRESHOLD_ROWS", "8");
      PipelineContext ctx(nullptr, QueryMemoryGrant{});
      OocGroupAggSink agg(
          agg_in, {ColumnValueExp("k")},
          {AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("x"))},
          agg_out);
      ASSERT_SUCCESS(agg.Init(&ctx, 2));
      ASSERT_SUCCESS(TestConsumeChunk(agg, &ctx, 0, make_agg_chunk(5, 1)));
      EXPECT_EQ(ctx.jit_compiles.load(), 0U);
      ASSERT_SUCCESS(TestConsumeChunk(agg, &ctx, 1, make_agg_chunk(5, 10)));
      const auto rows = drain_agg(ctx, agg);
      ASSERT_EQ(rows.size(), 2U);
      int64_t sum0 = 0;
      int64_t sum1 = 0;
      for (const Row& r : rows) {
        (r[0].AsInt64() == 0 ? sum0 : sum1) = r[1].AsInt64();
      }
      EXPECT_EQ(sum0, (1 + 3 + 5) + (10 + 12 + 14));
      EXPECT_EQ(sum1, (2 + 4) + (11 + 13));
      if (jit_on) {
        EXPECT_GE(ctx.jit_compiles.load(), 1U);
        EXPECT_GE(ctx.lamb_group_jit_batches.load(), 1U);
      }
    }
    {
      const ScopedEnvVar high_thresh("TINYLAMB_JIT_THRESHOLD_ROWS", "100000");
      PipelineContext ctx2(nullptr, QueryMemoryGrant{});
      OocGroupAggSink agg(
          agg_in, {ColumnValueExp("k")},
          {AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("x"))},
          agg_out);
      ASSERT_SUCCESS(agg.Init(&ctx2, 1));
      ASSERT_SUCCESS(TestConsumeChunk(agg, &ctx2, 0, make_agg_chunk(1, 42)));
      const auto rows = drain_agg(ctx2, agg);
      ASSERT_EQ(rows.size(), 1U);
      EXPECT_EQ(rows[0], Row({Value(int64_t{0}), Value(int64_t{42})}));
      EXPECT_EQ(ctx2.jit_compiles.load(), 0U);
      EXPECT_EQ(ctx2.jit_compile_ns.load(), 0U);
      if (jit_on) {
        EXPECT_EQ(ctx2.lamb_group_jit_batches.load(), 1U);
      }
    }
  }

  {
    (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
    DataChunk one_in(proj_in, 1);
    one_in.Append(Row({Value(int64_t{2})}));
    {
      const ScopedEnvVar eager_thresh("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
      PipelineContext ctx(nullptr, QueryMemoryGrant{});
      ProjectOp proj(make_eq_expr(), proj_in);
      ASSERT_SUCCESS(proj.Open(&ctx));
      DataChunk out;
      bool exhausted = false;
      ASSERT_SUCCESS(TestProcessChunk(proj, &ctx, one_in, &out, &exhausted));
      ASSERT_EQ(out.Size(), 1U);
      EXPECT_EQ(out.RowAt(0)[0], Value(int64_t{0}));
      if (jit_on) {
        EXPECT_GE(ctx.jit_compiles.load(), 1U);
        EXPECT_EQ(ctx.lamb_project_jit_batches.load(), 1U);
      }
    }
    {
      const ScopedEnvVar high_thresh("TINYLAMB_JIT_THRESHOLD_ROWS", "100000");
      PipelineContext ctx2(nullptr, QueryMemoryGrant{});
      ProjectOp proj(make_eq_expr(), proj_in);
      ASSERT_SUCCESS(proj.Open(&ctx2));
      DataChunk out;
      bool exhausted = false;
      ASSERT_SUCCESS(TestProcessChunk(proj, &ctx2, one_in, &out, &exhausted));
      ASSERT_EQ(out.Size(), 1U);
      EXPECT_EQ(out.RowAt(0)[0], Value(int64_t{0}));
      EXPECT_EQ(ctx2.jit_compiles.load(), 0U);
      EXPECT_EQ(ctx2.jit_compile_ns.load(), 0U);
      if (jit_on) {
        EXPECT_EQ(ctx2.lamb_project_jit_batches.load(), 1U);
      }
    }
  }

  PipelineGraph graph;
  graph.output_schema = proj_in;
  graph.capture_explain = true;
  PipelineStage stage;
  stage.id = 0;
  stage.name = "R4bTelemetry";
  stage.source = std::make_shared<RowVectorSource>(
      std::vector<Row>{Row({Value(int64_t{1})})});
  graph.stages.push_back(std::move(stage));
  PipelineExecutor exec(nullptr, std::move(graph));
  DataChunk out;
  while (exec.NextBatch(&out) > 0) {
  }
  ASSERT_SUCCESS(exec.GetStatus());
  const std::string explain = exec.ExplainPipeline();
  std::ostringstream dumped;
  exec.Dump(dumped, 0);
  EXPECT_NE(explain.find("legacy_source_ms=0 jit_compiles="), std::string::npos)
      << explain;
  EXPECT_NE(explain.find(" jit_compile_ms="), std::string::npos) << explain;
  EXPECT_NE(explain.find(" async_tier_submits="), std::string::npos) << explain;
  EXPECT_NE(dumped.str().find("legacy_source_ms=0 jit_compiles="),
            std::string::npos)
      << dumped.str();
  EXPECT_NE(dumped.str().find(" jit_compile_ms="), std::string::npos)
      << dumped.str();
  EXPECT_NE(dumped.str().find(" async_tier_submits="), std::string::npos)
      << dumped.str();
}

TEST(PipelineP3bTest, TileViewAllFiveEncodingsAndRowRefRejection) {
  constexpr uint32_t kRows = 6;
  const Schema schema(
      "t", {Column("c0", ValueType::kInt64), Column("c1", ValueType::kInt64),
            Column("c2", ValueType::kVarChar), Column("c3", ValueType::kInt64),
            Column("c4", ValueType::kInt64)});
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);

  ASSIGN_OR_ASSERT_FAIL(int64_t*, flat_data,
                        arena.AllocTypedPadded<int64_t>(kRows, false));
  const std::array<int64_t, kRows> flat_vals{1, 2, 0, 4, 2, 5};
  std::memcpy(flat_data, flat_vals.data(), sizeof(flat_vals));
  ASSIGN_OR_ASSERT_FAIL(
      uint64_t*, flat_nbm,
      arena.AllocTypedPadded<uint64_t>(TileNullWords(kRows), true));
  flat_nbm[0] = uint64_t{1} << 2;
  TileColumnView c0;
  c0.data = flat_data;
  c0.null_bm = flat_nbm;
  c0.phys_rows = kRows;
  c0.null_count = 1;
  c0.logical_type = ValueType::kInt64;
  c0.phys_type = PhysType::FromLogical(ValueType::kInt64);
  c0.encoding = TileEncoding::kFlat;
  c0.repr = {.alignment = kTileAlignBytes,
             .tail_padding_bytes = kTileTailPadBytes};

  ASSIGN_OR_ASSERT_FAIL(
      TileColumnView, c1,
      TileColumnView::MakeConstValue(Value(int64_t{10}), kRows, arena));

  ASSIGN_OR_ASSERT_FAIL(StringSlice*, dict_vals,
                        arena.AllocTypedPadded<StringSlice>(2, false));
  dict_vals[0] = StringSlice::MakeInline("alpha");
  ASSIGN_OR_ASSERT_FAIL(
      StringSlice, long_entry,
      arena.StoreSlice("beta_payload_exceeding_inline_twelve_bytes"));
  dict_vals[1] = long_entry;
  ASSIGN_OR_ASSERT_FAIL(uint8_t*, dict_codes,
                        arena.AllocTypedPadded<uint8_t>(kRows, false));
  const std::array<uint8_t, kRows> codes{0, 1, 0, 1, 0, 1};
  std::memcpy(dict_codes, codes.data(), sizeof(codes));
  TileColumnView c2;
  c2.data = dict_codes;
  c2.phys_rows = kRows;
  c2.logical_type = ValueType::kVarChar;
  c2.phys_type = PhysType::FromLogical(ValueType::kVarChar);
  c2.encoding = TileEncoding::kDict;
  c2.repr = {.alignment = kTileAlignBytes,
             .tail_padding_bytes = kTileTailPadBytes,
             .slice_zero_padded = true};
  c2.meta.dict = {.values = dict_vals,
                  .dict_size = 2,
                  .code_bytes = 1,
                  .ordered = false,
                  .dict_id = 42,
                  .gen = 1};

  ASSIGN_OR_ASSERT_FAIL(int64_t*, rle_vals,
                        arena.AllocTypedPadded<int64_t>(2, false));
  rle_vals[0] = 100;
  rle_vals[1] = 200;
  ASSIGN_OR_ASSERT_FAIL(uint32_t*, rle_ends,
                        arena.AllocTypedPadded<uint32_t>(2, false));
  rle_ends[0] = 3;
  rle_ends[1] = 6;
  TileColumnView c3;
  c3.data = rle_vals;
  c3.phys_rows = kRows;
  c3.logical_type = ValueType::kInt64;
  c3.phys_type = PhysType::FromLogical(ValueType::kInt64);
  c3.encoding = TileEncoding::kRle;
  c3.repr = {.alignment = kTileAlignBytes,
             .tail_padding_bytes = kTileTailPadBytes};
  c3.meta.rle = {.run_ends = rle_ends,
                 .run_null_bm = nullptr,
                 .run_count = 2,
                 .run_id = 7};

  ASSIGN_OR_ASSERT_FAIL(uint8_t*, for_bytes,
                        arena.AllocTypedPadded<uint8_t>(kRows, false));
  const std::array<uint8_t, kRows> deltas{1, 2, 3, 4, 5, 6};
  std::memcpy(for_bytes, deltas.data(), sizeof(deltas));
  TileColumnView c4;
  c4.data = for_bytes;
  c4.phys_rows = kRows;
  c4.logical_type = ValueType::kInt64;
  c4.phys_type = PhysType::FromLogical(ValueType::kInt64);
  c4.encoding = TileEncoding::kForBp;
  c4.repr = {.alignment = kTileAlignBytes,
             .tail_padding_bytes = kTileTailPadBytes};
  c4.meta.for_bp = {.base = 50,
                    .first_row = 0,
                    .packed_bytes = kRows,
                    .bit_width = 8,
                    .msb_first = false};

  TileView tile;
  tile.SetColumns(kRows, {c0, c1, c2, c3, c4});
  ASSERT_TRUE(tile.Valid());
  for (const TileColumnView& col : tile.Columns()) {
    EXPECT_EQ((col.null_bm == nullptr), (col.null_count == 0));
    EXPECT_GE(col.repr.alignment, kTileAlignBytes);
    EXPECT_GE(col.repr.tail_padding_bytes, kTileTailPadBytes);
    EXPECT_EQ(reinterpret_cast<uintptr_t>(col.data) % kTileAlignBytes, 0U);
  }
  const auto* flat_tail = reinterpret_cast<const uint8_t*>(flat_data + kRows);
  for (size_t i = 0; i < kTileTailPadBytes; ++i) {
    EXPECT_EQ(flat_tail[i], 0U);
  }

  DataChunk materialized;
  ASSERT_SUCCESS(MaterializeTileToDataChunk(tile, &materialized, &schema));
  ASSERT_EQ(materialized.Size(), kRows);
  EXPECT_TRUE(materialized.RowAt(2)[0].IsNull());
  EXPECT_EQ(materialized.RowAt(3)[0], Value(int64_t{4}));
  EXPECT_EQ(materialized.RowAt(3)[1], Value(int64_t{10}));
  EXPECT_EQ(materialized.RowAt(3)[2],
            Value(std::string("beta_payload_exceeding_inline_twelve_bytes")));
  EXPECT_EQ(materialized.RowAt(3)[3], Value(int64_t{200}));
  EXPECT_EQ(materialized.RowAt(3)[4], Value(int64_t{54}));

  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  FilterOp filter(
      BinaryExpressionExp(ColumnValueExp("c0"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{1}))),
      schema);
  ASSERT_SUCCESS(filter.Open(&ctx));
  TileView filtered;
  bool exhausted = false;
  ASSERT_SUCCESS(filter.ProcessTile(&ctx, tile, arena, &filtered, &exhausted));
  ASSERT_TRUE(filtered.Valid());
  ASSERT_EQ(filtered.Size(), 4U);

  const std::vector<NamedExpression> proj_exprs{
      {"sum01", BinaryExpressionExp(ColumnValueExp("c0"), BinaryOperation::kAdd,
                                    ColumnValueExp("c1"))},
      {"c2", ColumnName("c2")},
      {"c3", ColumnName("c3")},
      {"c4", ColumnName("c4")}};
  const Schema proj_schema(
      "p",
      {Column("sum01", ValueType::kInt64), Column("c2", ValueType::kVarChar),
       Column("c3", ValueType::kInt64), Column("c4", ValueType::kInt64)});
  ProjectOp project(proj_exprs, schema);
  ASSERT_SUCCESS(project.Open(&ctx));
  TileView projected;
  ASSERT_SUCCESS(
      project.ProcessTile(&ctx, filtered, arena, &projected, &exhausted));
  ASSERT_TRUE(projected.Valid());
  ASSERT_EQ(projected.Size(), 4U);
  EXPECT_EQ(projected.RowAt(0)[0], Value(int64_t{12}));
  EXPECT_EQ(projected.RowAt(1)[0], Value(int64_t{14}));
  EXPECT_EQ(projected.RowAt(2)[0], Value(int64_t{12}));
  EXPECT_EQ(projected.RowAt(3)[0], Value(int64_t{15}));

  AdjacentDistinctOp distinct;
  ASSERT_SUCCESS(distinct.Open(&ctx));
  TileView deduped;
  ASSERT_SUCCESS(
      distinct.ProcessTile(&ctx, projected, arena, &deduped, &exhausted));
  ASSERT_TRUE(deduped.Valid());
  EXPECT_EQ(deduped.Size(), 4U);

  OocSortSink sort_sink(
      {OocSortSink::KeySpec{.expression = ColumnValueExp("sum01"),
                            .ascending = false,
                            .column_slot = 0}},
      proj_schema);
  ASSERT_SUCCESS(sort_sink.Init(&ctx, 1));
  ASSERT_SUCCESS(sort_sink.ConsumeTile(&ctx, 0, projected));
  ASSERT_SUCCESS(sort_sink.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, sorted_src,
                        sort_sink.Finalize(&ctx));
  ASSERT_SUCCESS(sorted_src->Open(&ctx));
  TileArena out_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView sorted_tile;
  ASSERT_SUCCESS_AND_EQ(sorted_src->NextTile(&ctx, out_arena, &sorted_tile, 16),
                        true);
  ASSERT_EQ(sorted_tile.Size(), 4U);
  EXPECT_EQ(sorted_tile.RowAt(0)[0], Value(int64_t{15}));
  EXPECT_EQ(sorted_tile.RowAt(3)[0], Value(int64_t{12}));

  OocGroupAggSink agg_sink(
      schema, {ColumnValueExp("c2")},
      {AggregateExpressionExp(
          AggregationType::kSum,
          BinaryExpressionExp(ColumnValueExp("c0"), BinaryOperation::kAdd,
                              ColumnValueExp("c4")))},
      Schema("g", {Column("c2", ValueType::kVarChar),
                   Column("s", ValueType::kInt64)}));
  ASSERT_SUCCESS(agg_sink.Init(&ctx, 1));
  ASSERT_SUCCESS(agg_sink.ConsumeTile(&ctx, 0, tile));
  ASSERT_SUCCESS(agg_sink.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, agg_src,
                        agg_sink.Finalize(&ctx));
  ASSERT_SUCCESS(agg_src->Open(&ctx));
  out_arena.Reset();
  TileView agg_tile;
  ASSERT_SUCCESS_AND_EQ(agg_src->NextTile(&ctx, out_arena, &agg_tile, 16),
                        true);
  ASSERT_EQ(agg_tile.Size(), 2U);
  std::vector<Row> agg_rows{agg_tile.RowAt(0), agg_tile.RowAt(1)};
  std::sort(agg_rows.begin(), agg_rows.end(), [](const Row& a, const Row& b) {
    return a[0].AsString() < b[0].AsString();
  });
  EXPECT_EQ(agg_rows[0], Row({Value("alpha"), Value(int64_t{109})}));
  EXPECT_EQ(agg_rows[1],
            Row({Value("beta_payload_exceeding_inline_twelve_bytes"),
                 Value(int64_t{173})}));

  ASSIGN_OR_ASSERT_FAIL(uint32_t*, refs,
                        arena.AllocTypedPadded<uint32_t>(2, false));
  refs[0] = 0;
  refs[1] = 1;
  TileColumnView rr_col;
  rr_col.data = refs;
  rr_col.phys_rows = 2;
  rr_col.logical_type = ValueType::kInt64;
  rr_col.phys_type = {.kind = PhysTypeKind::kRowRef};
  rr_col.encoding = TileEncoding::kRowRef;
  rr_col.repr = {.alignment = kTileAlignBytes,
                 .tail_padding_bytes = kTileTailPadBytes};
  rr_col.meta.row_ref = {.owner_id = 1, .ref_bytes = 4};
  TileView rr_tile;
  rr_tile.SetColumns(2, {rr_col});
  EXPECT_EQ(
      TileView::FlattenColumn(rr_col, nullptr, 2, arena).GetStatus().GetCode(),
      StatusCode::kInvalidArgument);
  DataChunk rr_out;
  EXPECT_EQ(MaterializeTileToDataChunk(rr_tile, &rr_out).GetCode(),
            StatusCode::kInvalidArgument);
  TileView rr_dedup;
  EXPECT_EQ(distinct.ProcessTile(&ctx, rr_tile, arena, &rr_dedup, &exhausted)
                .GetCode(),
            StatusCode::kInvalidArgument);
  const Schema single_schema("r", {Column("x", ValueType::kInt64)});
  OocGroupAggSink rr_agg(
      single_schema, {},
      {AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("x"))},
      single_schema);
  ASSERT_SUCCESS(rr_agg.Init(&ctx, 1));
  EXPECT_EQ(rr_agg.ConsumeTile(&ctx, 0, rr_tile).GetCode(),
            StatusCode::kInvalidArgument);
}

TEST(PipelineP3bTest, TileViewSharedCtePinSurvivesReleaseZeroColAndTypedRows) {
  const Schema schema("s", {Column("v", ValueType::kVarChar)});
  const std::string long_a = "shared_cte_long_string_alpha_0123456789";
  const std::string long_b = "shared_cte_long_string_beta_0123456789";
  auto state = std::make_shared<OocSharedCteState>(schema);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        QueryMemoryCoordinator::Global().AcquireGrant(
                            size_t{1} << 20, size_t{64} << 10));
  PipelineContext ctx(nullptr, std::move(grant), 1);
  state->owner = &ctx;
  OocSharedCteSink cte_sink(state);
  ASSERT_SUCCESS(cte_sink.Init(&ctx, 1));
  {
    TileArena tmp(nullptr, TileArenaBilling::kExternallyAccounted);
    DataChunk dc(schema, 2);
    dc.Append(Row({Value(std::string(long_a))}));
    dc.Append(Row({Value(std::string(long_b))}));
    TileView t;
    ASSERT_SUCCESS(TileViewFromDataChunk(dc, tmp, &t));
    ASSERT_SUCCESS(cte_sink.ConsumeTile(&ctx, 0, t));
  }
  ASSERT_SUCCESS(cte_sink.Combine(&ctx));
  ASSERT_TRUE(cte_sink.Finalize(&ctx).HasValue());
  auto cte_src = std::make_shared<OocSharedCteSource>(state);
  ASSERT_SUCCESS(cte_src->Open(&ctx));
  TileArena reader_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView held;
  ASSERT_SUCCESS_AND_EQ(cte_src->NextTile(&ctx, reader_arena, &held, 2), true);

  state->ReleasePayload();
  cte_src.reset();

  ASSERT_EQ(held.Size(), 2U);
  EXPECT_EQ(held.RowAt(0)[0], Value(std::string(long_a)));
  EXPECT_EQ(held.RowAt(1)[0], Value(std::string(long_b)));
  held.Reset();

  TileView zero_col;
  zero_col.SetColumns(5, {});
  auto zero_src =
      std::make_shared<TileVectorSource>(std::vector<TileView>{zero_col});
  LimitOp limit(3, 0);
  ASSERT_SUCCESS(zero_src->Open(&ctx));
  ASSERT_SUCCESS(limit.Open(&ctx));
  TileView pulled, limited;
  bool exhausted = false;
  ASSERT_SUCCESS_AND_EQ(zero_src->NextTile(&ctx, reader_arena, &pulled, 16),
                        true);
  ASSERT_SUCCESS(
      limit.ProcessTile(&ctx, pulled, reader_arena, &limited, &exhausted));
  EXPECT_EQ(limited.ColumnCount(), 0U);
  EXPECT_EQ(limited.Size(), 3U);
  EXPECT_TRUE(exhausted);

  OocGroupAggSink count_star(
      Schema("empty", {}), {},
      {AggregateExpressionExp(AggregationType::kCount, nullptr)},
      Schema("cnt", {Column("c", ValueType::kInt64)}));
  ASSERT_SUCCESS(count_star.Init(&ctx, 1));
  ASSERT_SUCCESS(count_star.ConsumeTile(&ctx, 0, limited));
  ASSERT_SUCCESS(count_star.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, cnt_src,
                        count_star.Finalize(&ctx));
  ASSERT_SUCCESS(cnt_src->Open(&ctx));
  TileView cnt_tile;
  ASSERT_SUCCESS_AND_EQ(cnt_src->NextTile(&ctx, reader_arena, &cnt_tile, 4),
                        true);
  ASSERT_EQ(cnt_tile.Size(), 1U);
  EXPECT_EQ(cnt_tile.RowAt(0)[0], Value(int64_t{3}));

  RowVectorSource row_src({Row({Value(int64_t{7})}), Row({Value(int64_t{9})})});
  ASSERT_SUCCESS(row_src.Open(&ctx));
  reader_arena.Reset();
  TileView typed;
  ASSERT_SUCCESS_AND_EQ(row_src.NextTile(&ctx, reader_arena, &typed, 8), true);
  ASSERT_EQ(typed.ColumnCount(), 1U);
  EXPECT_EQ(typed.Col(0).encoding, TileEncoding::kFlat);
  EXPECT_EQ(typed.Col(0).phys_type.kind, PhysTypeKind::kI64);
  const Schema ischema("i", {Column("k", ValueType::kInt64)});
  LambLiteralFrame lit;
  auto item = LambProjectionStage::Match(
      0,
      BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{1}))),
      ischema, &lit);
  ASSERT_TRUE(item.has_value());
  std::vector<LambScalar::Input> views;
  EXPECT_TRUE(BindStageInputs(typed, *item, views));
}

TEST(PipelineP3bTest, TileViewRowPositionsComplexTypesAndTightGrantRetry) {
  const std::string prefix = "p3b_tv_pos_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  const Schema schema("pos_t", {Column("id", ValueType::kInt64),
                                Column("v", ValueType::kInt64)});
  {
    TransactionContext w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, schema));
    for (int64_t i = 0; i < 6; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(w.txn_, Row({Value(i), Value(i * 10)})).GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "pos_t"));
  PipelineContext ctx(&ro, QueryMemoryGrant{});
  std::map<int64_t, RowPosition> expected_pos;
  {
    FullScan scan(ro.txn_, tbl);
    Row r;
    RowPosition p;
    while (scan.Next(&r, &p)) {
      expected_pos[r[0].AsInt64()] = p;
    }
  }
  ParallelTableScanSource pscan(&tbl, schema);
  FilterOp filter(BinaryExpressionExp(ColumnValueExp("id"),
                                      BinaryOperation::kGreaterThanEquals,
                                      ConstantValueExp(Value(int64_t{3}))),
                  schema);
  ProjectOp project(
      {{"id", ColumnName("id")},
       {"v2", BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kAdd,
                                  ConstantValueExp(Value(int64_t{1})))}},
      schema);
  ASSERT_SUCCESS(pscan.Open(&ctx));
  ASSERT_SUCCESS(filter.Open(&ctx));
  ASSERT_SUCCESS(project.Open(&ctx));
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  std::map<int64_t, RowPosition> actual_pos;
  TileView scanned;
  while (true) {
    arena.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, got, pscan.NextTile(&ctx, arena, &scanned, 16));
    if (!got) break;
    TileView filtered, projected;
    bool exhausted = false;
    ASSERT_SUCCESS(
        filter.ProcessTile(&ctx, scanned, arena, &filtered, &exhausted));
    if (filtered.Empty()) continue;
    ASSERT_SUCCESS(
        project.ProcessTile(&ctx, filtered, arena, &projected, &exhausted));
    ASSERT_TRUE(projected.HasPositions());
    for (uint32_t i = 0; i < projected.Size(); ++i) {
      actual_pos[projected.RowAt(i)[0].AsInt64()] = projected.PositionAt(i);
    }
  }

  ASSERT_EQ(actual_pos.size(), 3U);
  for (int64_t id : {3, 4, 5}) {
    EXPECT_EQ(actual_pos[id], expected_pos[id]);
  }
  ASSERT_SUCCESS(ro.Abort());

  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, tight_grant,
      QueryMemoryCoordinator::Global().AcquireGrant(128, 128));
  tight_grant.ReleaseConsumed(0);
  ASSERT_TRUE(tight_grant.TryConsume(tight_grant.GrantedBytes()));
  TileArena tight_arena(&tight_grant, TileArenaBilling::kGrantOrGlobal, 64);
  EXPECT_EQ(tight_arena.AllocPadded(4096, false).GetStatus().GetCode(),
            StatusCode::kMemoryLimitExceeded);
  RowVectorSource retry_src(
      {Row({Value(int64_t{1})}), Row({Value(int64_t{2})})});
  ASSERT_SUCCESS(retry_src.Open(&ctx));
  TileView failed_tile;
  EXPECT_EQ(retry_src.NextTile(&ctx, tight_arena, &failed_tile, 8)
                .GetStatus()
                .GetCode(),
            StatusCode::kMemoryLimitExceeded);
  tight_grant.ReleaseConsumed(tight_grant.UsedBytes());
  TileView retried;
  arena.Reset();
  ASSERT_SUCCESS_AND_EQ(retry_src.NextTile(&ctx, arena, &retried, 8), true);
  ASSERT_EQ(retried.Size(), 2U);
  EXPECT_EQ(retried.RowAt(0)[0], Value(int64_t{1}));
  EXPECT_EQ(retried.RowAt(1)[0], Value(int64_t{2}));

  Column ci_col("s", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column u_col("u", ValueType::kInt64);
  u_col.SetUnsigned(true);
  const Schema complex_schema("cx",
                              {ci_col, u_col, Column("n", ValueType::kNumeric),
                               Column("a", ValueType::kArray)});
  DataChunk complex_dc(complex_schema, 2);
  ASSIGN_OR_ASSERT_FAIL(Numeric128, n1, Numeric128::Parse("12.34"));
  ASSIGN_OR_ASSERT_FAIL(Numeric128, n2,
                        Numeric128::Parse("12345678901234567890.123456"));
  complex_dc.Append(
      Row({Value(std::string("Hi")).WithCollation(2),
           Value(int64_t{-1}).WithUnsigned(), Value::Numeric(n1),
           Value::Array({Value(int64_t{1}), Value(int64_t{2})}, "INT64")}));
  complex_dc.Append(Row({Value(std::string("bye")).WithCollation(2),
                         Value(int64_t{7}).WithUnsigned(), Value::Numeric(n2),
                         Value::Array({Value()}, "INT64")}));
  arena.Reset();
  TileView complex_tile;
  ASSERT_SUCCESS(TileViewFromDataChunk(complex_dc, arena, &complex_tile));
  OocSortSink cx_sort({OocSortSink::KeySpec{.expression = ColumnValueExp("u"),
                                            .ascending = true,
                                            .column_slot = 1}},
                      complex_schema);
  ASSERT_SUCCESS(cx_sort.Init(&ctx, 1));
  ASSERT_SUCCESS(cx_sort.ConsumeTile(&ctx, 0, complex_tile));
  ASSERT_SUCCESS(cx_sort.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, cx_src,
                        cx_sort.Finalize(&ctx));
  ASSERT_SUCCESS(cx_src->Open(&ctx));
  TileView cx_out_tile;
  arena.Reset();
  ASSERT_SUCCESS_AND_EQ(cx_src->NextTile(&ctx, arena, &cx_out_tile, 8), true);
  DataChunk cx_round;
  ASSERT_SUCCESS(
      MaterializeTileToDataChunk(cx_out_tile, &cx_round, &complex_schema));
  ASSERT_EQ(cx_round.Size(), 2U);
  EXPECT_EQ(cx_round.RowAt(0)[1], Value(int64_t{7}).WithUnsigned());
  EXPECT_EQ(cx_round.RowAt(0)[2], Value::Numeric(n2));
  EXPECT_EQ(cx_round.RowAt(1)[1], Value(int64_t{-1}).WithUnsigned());
  EXPECT_EQ(cx_round.RowAt(1)[0].Collation(), 2U);
}

TEST(PipelineP3bTest, TileViewSqlInsertSelectAndCtasEndToEnd) {
  const std::string prefix = "p3b_tv_sql_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  auto exec_dml = [&](TransactionContext& w, const std::string& sql) {
    ASSIGN_OR_ASSERT_FAIL(QueryResult, r, SqlEngine(*db).Execute(w, sql));
    (void)r.Collect();
    ASSERT_SUCCESS(r.GetStatus()) << sql;
  };
  {
    TransactionContext w = db->BeginContext();
    exec_dml(w, "CREATE TABLE src (g STRING(32), v INT64);");
    exec_dml(w, "CREATE TABLE dst (g STRING(32), total INT64);");
    exec_dml(w,
             "INSERT INTO src VALUES ('a', 10), ('b', 5), ('a', 20), "
             "('c', 1), ('b', 15), ('c', 2);");
    ASSERT_SUCCESS(w.PreCommit());
  }

  {
    TransactionContext w = db->BeginContext();
    exec_dml(w,
             "INSERT INTO dst SELECT g, SUM(v) AS total FROM src "
             "WHERE v >= 2 GROUP BY g ORDER BY total DESC LIMIT 2;");
    exec_dml(w,
             "CREATE TABLE ctas AS SELECT g, total FROM dst "
             "UNION ALL SELECT 'z', 99;");
    ASSERT_SUCCESS(w.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  SqlEngine eng(*db);
  ASSIGN_OR_ASSERT_FAIL(
      QueryResult, res,
      eng.Execute(ro, "SELECT g, total FROM ctas ORDER BY total DESC;"));
  const std::vector<Row> rows = res.Collect();
  ASSERT_SUCCESS(res.GetStatus());
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0], Row({Value(std::string("z")), Value(int64_t{99})}));
  EXPECT_EQ(rows[1], Row({Value(std::string("a")), Value(int64_t{30})}));
  EXPECT_EQ(rows[2], Row({Value(std::string("b")), Value(int64_t{20})}));
  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3bTest, TileViewFailedPullRetryPreservesAllSourceFamilies) {
  auto drain_with_retries = [](PipelineSource& src, PipelineContext& ctx,
                               QueryMemoryGrant& tight_grant, size_t max_rows,
                               const char* label, bool sort_result,
                               std::vector<Row>* out_rows,
                               size_t* failures_out) {
    out_rows->clear();
    *failures_out = 0;
    ASSERT_SUCCESS(src.Open(&ctx)) << label;
    TileArena good_arena(nullptr, TileArenaBilling::kExternallyAccounted);
    for (size_t iter = 0; iter < 512; ++iter) {
      TileArena tight_arena(&tight_grant, TileArenaBilling::kGrantOrGlobal, 64);
      TileView failed;
      StatusOr<bool> r1 = src.NextTile(&ctx, tight_arena, &failed, max_rows);
      if (!r1.HasValue()) {
        ASSERT_EQ(r1.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded)
            << label << ": " << r1.GetStatus().GetMessage();
        ++(*failures_out);
        good_arena.Reset();
        TileView ok_tile;
        ASSIGN_OR_ASSERT_FAIL(
            bool, got, src.NextTile(&ctx, good_arena, &ok_tile, max_rows));
        if (!got) break;
        for (uint32_t i = 0; i < ok_tile.Size(); ++i) {
          out_rows->push_back(ok_tile.RowAt(i));
        }
        continue;
      }
      if (!r1.Value()) break;
      for (uint32_t i = 0; i < failed.Size(); ++i) {
        out_rows->push_back(failed.RowAt(i));
      }
    }
    if (sort_result) {
      std::sort(out_rows->begin(), out_rows->end(),
                [](const Row& a, const Row& b) {
                  const size_t n = std::min(a.Count(), b.Count());
                  for (size_t i = 0; i < n; ++i) {
                    if (a[i].IsNull() != b[i].IsNull()) return a[i].IsNull();
                    if (!a[i].IsNull() && !(a[i] == b[i])) return a[i] < b[i];
                  }
                  return a.Count() < b.Count();
                });
    }
  };
  auto run_sink_source = [](PipelineSink& sink, PipelineContext& ctx,
                            const Schema& schema, const std::vector<Row>& rows)
      -> StatusOr<std::shared_ptr<PipelineSource>> {
    DataChunk dc(schema, rows.size());
    for (const Row& r : rows) dc.Append(r);
    TileArena a(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView tv;
    RETURN_IF_FAIL(TileViewFromDataChunk(dc, a, &tv));
    RETURN_IF_FAIL(sink.Init(&ctx, 1));
    RETURN_IF_FAIL(sink.ConsumeTile(&ctx, 0, tv));
    RETURN_IF_FAIL(sink.Combine(&ctx));
    return sink.Finalize(&ctx);
  };

  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, tight_grant,
      QueryMemoryCoordinator::Global().AcquireGrant(128, 128));
  ASSERT_TRUE(tight_grant.TryConsume(tight_grant.GrantedBytes()));
  const ScopeExit release_tight(
      [&]() noexcept { tight_grant.ReleaseConsumed(tight_grant.UsedBytes()); });

  const std::string prefix = "p3b_tv_retry_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  const Schema scan_schema("sc", {Column("id", ValueType::kInt64),
                                  Column("s", ValueType::kVarChar)});
  const Schema arr_schema(
      "sca", {Column("id", ValueType::kInt64), Column("a", ValueType::kArray)});
  std::vector<Row> expected_scan;
  std::vector<Row> expected_arr;
  {
    TransactionContext w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, scan_schema));
    ASSIGN_OR_ASSERT_FAIL(Table, atbl, db->CreateTable(w, arr_schema));
    for (int64_t i = 0; i < 12; ++i) {
      Row r({Value(i), Value("val_" + std::to_string(i))});
      ASSERT_SUCCESS(tbl.Insert(w.txn_, r).GetStatus());
      expected_scan.push_back(std::move(r));
      Row ar({Value(i), Value::Array({Value(i)}, "INT64")});
      ASSERT_SUCCESS(atbl.Insert(w.txn_, ar).GetStatus());
      expected_arr.push_back(std::move(ar));
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  ASSERT_SUCCESS(db->WriteCheckpoint().GetStatus());

  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "sc"));
    ASSIGN_OR_ASSERT_FAIL(Table, atbl, db->GetTable(ro, "sca"));
    PipelineContext ctx(&ro, QueryMemoryGrant{});
    ParallelTableScanSource lstable_scan(&tbl, scan_schema);
    std::vector<Row> got_ls;
    size_t ls_fails = 0;
    drain_with_retries(lstable_scan, ctx, tight_grant, 3, "scan_lstable", true,
                       &got_ls, &ls_fails);
    EXPECT_GT(ls_fails, 0U);
    EXPECT_EQ(got_ls, expected_scan);

    ParallelTableScanSource row_scan(&atbl, arr_schema);
    std::vector<Row> got_row;
    size_t row_fails = 0;
    drain_with_retries(row_scan, ctx, tight_grant, 3, "scan_row", true,
                       &got_row, &row_fails);
    EXPECT_GT(row_fails, 0U);
    EXPECT_EQ(got_row, expected_arr);
    ASSERT_SUCCESS(ro.Abort());
  }

  const Schema kv_schema(
      "kv", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  std::vector<Row> kv_rows;
  for (int64_t i = 0; i < 10; ++i) {
    kv_rows.push_back(Row({Value(i % 4), Value((9 - i) * 10)}));
  }

  {
    TransactionContext ro = db->BeginReadOnlyContext();
    TestKnobsGuard spill_guard(size_t{64} << 10, /*always_spill=*/true);
    PipelineContext ctx(&ro, QueryMemoryGrant{});

    OocSortSink sort_sink(
        {OocSortSink::KeySpec{.expression = ColumnValueExp("v"),
                              .ascending = true,
                              .column_slot = 1}},
        kv_schema);
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, sort_src,
                          run_sink_source(sort_sink, ctx, kv_schema, kv_rows));
    std::vector<Row> got_sort;
    size_t sort_fails = 0;
    drain_with_retries(*sort_src, ctx, tight_grant, 3, "sort_spilled", false,
                       &got_sort, &sort_fails);
    EXPECT_GT(sort_fails, 0U);
    ASSERT_EQ(got_sort.size(), 10U);
    for (int64_t i = 0; i < 10; ++i) {
      EXPECT_EQ(got_sort[static_cast<size_t>(i)][1], Value(i * 10));
    }

    const Schema k_schema("k", {Column("k", ValueType::kInt64)});
    std::vector<Row> dup_rows{
        Row({Value(int64_t{3})}), Row({Value(int64_t{1})}),
        Row({Value(int64_t{3})}), Row({Value(int64_t{2})}),
        Row({Value(int64_t{1})}), Row({Value(int64_t{4})}),
        Row({Value(int64_t{5})}), Row({Value(int64_t{2})}),
    };
    OocDistinctSink dist_ord(k_schema, {}, "DistOrd", {},
                             /*preserve_input_order=*/true);
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, do_src,
                          run_sink_source(dist_ord, ctx, k_schema, dup_rows));
    std::vector<Row> got_do;
    size_t do_fails = 0;
    drain_with_retries(*do_src, ctx, tight_grant, 2, "distinct_ordered", false,
                       &got_do, &do_fails);
    EXPECT_GT(do_fails, 0U);
    EXPECT_EQ(got_do, (std::vector<Row>{
                          Row({Value(int64_t{3})}), Row({Value(int64_t{1})}),
                          Row({Value(int64_t{2})}), Row({Value(int64_t{4})}),
                          Row({Value(int64_t{5})})}));

    OocDistinctSink dist_unord(k_schema);
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, du_src,
                          run_sink_source(dist_unord, ctx, k_schema, dup_rows));
    std::vector<Row> got_du;
    size_t du_fails = 0;
    drain_with_retries(*du_src, ctx, tight_grant, 2, "distinct_unordered", true,
                       &got_du, &du_fails);
    EXPECT_GT(du_fails, 0U);
    EXPECT_EQ(got_du, (std::vector<Row>{
                          Row({Value(int64_t{1})}), Row({Value(int64_t{2})}),
                          Row({Value(int64_t{3})}), Row({Value(int64_t{4})}),
                          Row({Value(int64_t{5})})}));

    const Schema win_out_schema(
        "wo", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
               Column("rn", ValueType::kInt64)});
    const std::vector<NamedExpression> win_outs{
        {"rn",
         MakeWindowCall("ROW_NUMBER", {},
                        {WindowOrderTerm{.expression = ColumnValueExp("v"),
                                         .ascending = true}})}};
    for (bool preserve : {false, true}) {
      OocWindowSink wsink(kv_schema, win_out_schema, win_outs, preserve,
                          /*spill_capable_plan=*/true);
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, wsrc,
                            run_sink_source(wsink, ctx, kv_schema, kv_rows));
      std::vector<Row> got_w;
      size_t w_fails = 0;
      drain_with_retries(*wsrc, ctx, tight_grant, 3,
                         preserve ? "window_restored" : "window_stream", true,
                         &got_w, &w_fails);
      EXPECT_GT(w_fails, 0U);
      EXPECT_EQ(got_w.size(), 10U);
    }

    auto coord = std::make_shared<OocSetOpCoordinator>(
        SetOperationKind::kUnion, k_schema,
        std::vector<Schema>{k_schema, k_schema});
    OocSetOpInputSink s0(coord, 0, false, nullptr);
    OocSetOpInputSink s1(coord, 1, true, nullptr);
    std::vector<Row> left_k{Row({Value(int64_t{1})}), Row({Value(int64_t{2})}),
                            Row({Value(int64_t{3})})};
    std::vector<Row> right_k{Row({Value(int64_t{3})}), Row({Value(int64_t{4})}),
                             Row({Value(int64_t{5})})};
    ASSERT_SUCCESS(run_sink_source(s0, ctx, k_schema, left_k).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, set_src,
                          run_sink_source(s1, ctx, k_schema, right_k));
    std::vector<Row> got_set;
    size_t set_fails = 0;
    drain_with_retries(*set_src, ctx, tight_grant, 2, "setop_union", true,
                       &got_set, &set_fails);
    EXPECT_GT(set_fails, 0U);
    EXPECT_EQ(got_set, (std::vector<Row>{
                           Row({Value(int64_t{1})}), Row({Value(int64_t{2})}),
                           Row({Value(int64_t{3})}), Row({Value(int64_t{4})}),
                           Row({Value(int64_t{5})})}));

    const Schema agg_out("ag", {Column("k", ValueType::kInt64),
                                Column("cnt", ValueType::kInt64)});
    OocGroupAggSink agg_sink(
        kv_schema, {ColumnValueExp("k")},
        {AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*"))},
        agg_out);
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, agg_src,
                          run_sink_source(agg_sink, ctx, kv_schema, kv_rows));
    std::vector<Row> got_agg;
    size_t agg_fails = 0;
    drain_with_retries(*agg_src, ctx, tight_grant, 2, "group_agg_leaf", true,
                       &got_agg, &agg_fails);
    EXPECT_GT(agg_fails, 0U);
    EXPECT_EQ(got_agg,
              (std::vector<Row>{Row({Value(int64_t{0}), Value(int64_t{3})}),
                                Row({Value(int64_t{1}), Value(int64_t{3})}),
                                Row({Value(int64_t{2}), Value(int64_t{2})}),
                                Row({Value(int64_t{3}), Value(int64_t{2})})}));

    ASSERT_SUCCESS(ro.Abort());
  }

  {
    TransactionContext ro = db->BeginReadOnlyContext();
    PipelineContext ctx(&ro, QueryMemoryGrant{});
    const Schema k_schema("k", {Column("k", ValueType::kInt64)});
    OocMergeAppendSource merge_src(
        std::vector<OocSetOpInputStream>{
            {std::make_shared<RowVectorSource>(std::vector<Row>{
                 Row({Value(int64_t{1})}), Row({Value(int64_t{4})})}),
             {},
             k_schema},
            {std::make_shared<RowVectorSource>(std::vector<Row>{
                 Row({Value(int64_t{2})}), Row({Value(int64_t{3})})}),
             {},
             k_schema}},
        {OocSortSink::KeySpec{.expression = ColumnValueExp("k"),
                              .ascending = true,
                              .column_slot = 0}},
        k_schema);
    std::vector<Row> got_merge;
    size_t merge_fails = 0;
    drain_with_retries(merge_src, ctx, tight_grant, 2, "merge_append", false,
                       &got_merge, &merge_fails);
    EXPECT_GT(merge_fails, 0U);
    EXPECT_EQ(
        got_merge,
        (std::vector<Row>{Row({Value(int64_t{1})}), Row({Value(int64_t{2})}),
                          Row({Value(int64_t{3})}), Row({Value(int64_t{4})})}));

    std::vector<Row> inc_rows{
        Row({Value(int64_t{1}), Value(int64_t{30})}),
        Row({Value(int64_t{1}), Value(int64_t{10})}),
        Row({Value(int64_t{2}), Value(int64_t{40})}),
        Row({Value(int64_t{2}), Value(int64_t{20})}),
    };
    IncrementalSortSource inc_src(
        std::make_shared<RowVectorSource>(inc_rows), {}, kv_schema,
        {OocSortSink::KeySpec{.expression = ColumnValueExp("k"),
                              .ascending = true,
                              .column_slot = 0}},
        {OocSortSink::KeySpec{.expression = ColumnValueExp("v"),
                              .ascending = true,
                              .column_slot = 1}});
    std::vector<Row> got_inc;
    size_t inc_fails = 0;
    drain_with_retries(inc_src, ctx, tight_grant, 2, "incremental_sort", false,
                       &got_inc, &inc_fails);
    EXPECT_GT(inc_fails, 0U);
    EXPECT_EQ(got_inc,
              (std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10})}),
                                Row({Value(int64_t{1}), Value(int64_t{30})}),
                                Row({Value(int64_t{2}), Value(int64_t{20})}),
                                Row({Value(int64_t{2}), Value(int64_t{40})})}));

    std::vector<Row> ordered_agg{
        Row({Value(int64_t{1}), Value(int64_t{10})}),
        Row({Value(int64_t{1}), Value(int64_t{20})}),
        Row({Value(int64_t{2}), Value(int64_t{5})}),
        Row({Value(int64_t{3}), Value(int64_t{7})}),
        Row({Value(int64_t{4}), Value(int64_t{9})}),
    };
    const Schema sagg_out("sag", {Column("k", ValueType::kInt64),
                                  Column("s", ValueType::kInt64)});
    OocStreamGroupAggSource stream_agg(
        std::make_shared<RowVectorSource>(ordered_agg), {}, kv_schema,
        {ColumnValueExp("k")},
        {AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"))},
        nullptr, sagg_out);
    std::vector<Row> got_sagg;
    size_t sagg_fails = 0;
    drain_with_retries(stream_agg, ctx, tight_grant, 2, "group_agg_stream",
                       false, &got_sagg, &sagg_fails);
    EXPECT_GT(sagg_fails, 0U);
    EXPECT_EQ(stream_agg.OutputGroups(), 4U);
    EXPECT_EQ(got_sagg,
              (std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{30})}),
                                Row({Value(int64_t{2}), Value(int64_t{5})}),
                                Row({Value(int64_t{3}), Value(int64_t{7})}),
                                Row({Value(int64_t{4}), Value(int64_t{9})})}));

    const Schema ls("l", {Column("lk", ValueType::kInt64)});
    const Schema rs("r", {Column("rk", ValueType::kInt64)});
    std::vector<Row> build_rows{
        Row({Value(int64_t{1})}), Row({Value(int64_t{1})}),
        Row({Value(int64_t{3})}), Row({Value(int64_t{4})})};
    std::vector<Row> probe_rows{Row({Value(int64_t{1})}),
                                Row({Value(int64_t{2})}),
                                Row({Value(int64_t{1})})};
    for (int mode = 0; mode < 3; ++mode) {
      std::optional<TestKnobsGuard> grace_spill;
      if (mode == 2) {
        grace_spill.emplace(size_t{64} << 10, /*always_spill=*/true);
      }
      OocHashJoinSpec spec;
      spec.left_cols = {0};
      spec.right_cols = {0};
      spec.left_schema = ls;
      spec.right_schema = rs;
      spec.build_left = false;
      if (mode == 0 || mode == 2) {
        spec.kind = JoinKind::kFullOuter;
      } else {
        spec.kind = JoinKind::kLeftOuter;
        spec.residual_schema = ls + rs;
        spec.residual_predicate = BinaryExpressionExp(
            ColumnValueExp("lk"), BinaryOperation::kGreaterThan,
            ConstantValueExp(Value(int64_t{0})));
      }
      auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
      OocHashBuildSink bsink(jc);
      ASSERT_SUCCESS(run_sink_source(bsink, ctx, rs, build_rows).GetStatus());
      OocAdaptiveHashProbeSource psrc(
          jc, std::make_shared<RowVectorSource>(probe_rows), {});
      std::vector<Row> got_hj;
      size_t hj_fails = 0;
      const char* hj_label = mode == 0 ? "hash_join_full"
                                       : (mode == 1 ? "hash_join_residual"
                                                    : "hash_join_grace_full");
      drain_with_retries(psrc, ctx, tight_grant, 2, hj_label, true, &got_hj,
                         &hj_fails);
      EXPECT_GT(hj_fails, 0U) << hj_label;
      std::vector<Row> expected_hj{
          Row({Value(int64_t{1}), Value(int64_t{1})}),
          Row({Value(int64_t{1}), Value(int64_t{1})}),
          Row({Value(int64_t{1}), Value(int64_t{1})}),
          Row({Value(int64_t{1}), Value(int64_t{1})}),
          Row({Value(int64_t{2}), Value()}),
      };
      if (mode != 1) {
        expected_hj.insert(expected_hj.begin(),
                           {Row({Value(), Value(int64_t{3})}),
                            Row({Value(), Value(int64_t{4})})});
      }
      EXPECT_EQ(got_hj, expected_hj) << hj_label;
    }
    ASSERT_SUCCESS(ro.Abort());
  }
}

TEST(PipelineP3bTest, TileViewDictBillingTrueUpAndGroupAggBoundsCheck) {
  constexpr uint32_t kRows = 64;
  const std::string big_str(100, 'x');
  TileArena src_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  ASSIGN_OR_ASSERT_FAIL(int64_t*, keys,
                        src_arena.AllocTypedPadded<int64_t>(kRows, false));
  for (uint32_t i = 0; i < kRows; ++i) keys[i] = static_cast<int64_t>(i);
  TileColumnView kcol;
  kcol.data = keys;
  kcol.phys_rows = kRows;
  kcol.logical_type = ValueType::kInt64;
  kcol.phys_type = PhysType::FromLogical(ValueType::kInt64);
  kcol.encoding = TileEncoding::kFlat;
  kcol.repr = {.alignment = kTileAlignBytes,
               .tail_padding_bytes = kTileTailPadBytes};
  ASSIGN_OR_ASSERT_FAIL(StringSlice*, dict_vals,
                        src_arena.AllocTypedPadded<StringSlice>(1, false));
  ASSIGN_OR_ASSERT_FAIL(StringSlice, stored, src_arena.StoreSlice(big_str));
  dict_vals[0] = stored;
  ASSIGN_OR_ASSERT_FAIL(uint8_t*, codes,
                        src_arena.AllocTypedPadded<uint8_t>(kRows, true));
  TileColumnView scol;
  scol.data = codes;
  scol.phys_rows = kRows;
  scol.logical_type = ValueType::kVarChar;
  scol.phys_type = PhysType::FromLogical(ValueType::kVarChar);
  scol.encoding = TileEncoding::kDict;
  scol.repr = {.alignment = kTileAlignBytes,
               .tail_padding_bytes = kTileTailPadBytes,
               .slice_zero_padded = true};
  scol.meta.dict = {.values = dict_vals,
                    .dict_size = 1,
                    .code_bytes = 1,
                    .ordered = false,
                    .dict_id = 7,
                    .gen = 1};
  TileView dict_tile;
  dict_tile.SetColumns(kRows, {kcol, scol});
  const Schema schema(
      "dt", {Column("k", ValueType::kInt64), Column("s", ValueType::kVarChar)});

  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        QueryMemoryCoordinator::Global().AcquireGrant(
                            size_t{256} << 10, size_t{256} << 10));
  PipelineContext ctx(nullptr, std::move(grant));
  OocHashJoinSpec spec;
  spec.left_cols = {0};
  spec.right_cols = {0};
  spec.left_schema = Schema("l", {Column("k", ValueType::kInt64)});
  spec.right_schema = schema;
  spec.kind = JoinKind::kInner;
  spec.build_left = false;
  auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
  OocHashBuildSink bsink(jc);
  ASSERT_SUCCESS(bsink.Init(&ctx, 1));
  ASSERT_SUCCESS(bsink.ConsumeTile(&ctx, 0, dict_tile));
  const size_t charged_after_dict = ctx.grant.UsedBytes();
  ASSERT_SUCCESS(bsink.Combine(&ctx));
  ASSERT_SUCCESS(bsink.Finalize(&ctx).GetStatus());

  EXPECT_GE(charged_after_dict, static_cast<size_t>(kRows) * big_str.size());

  auto cte_state = std::make_shared<OocSharedCteState>(schema);
  OocSharedCteSink cte_sink(cte_state);
  ASSERT_SUCCESS(cte_sink.Init(&ctx, 1));
  ASSERT_SUCCESS(cte_sink.ConsumeTile(&ctx, 0, dict_tile));
  ASSERT_SUCCESS(cte_sink.Combine(&ctx));
  ASSERT_SUCCESS(cte_sink.Finalize(&ctx).GetStatus());
  OocSharedCteSource cte_src(cte_state);
  ASSERT_SUCCESS(cte_src.Open(&ctx));
  TileArena out_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  size_t total_cte = 0;
  while (true) {
    out_arena.Reset();
    TileView chunk;
    ASSIGN_OR_ASSERT_FAIL(bool, got,
                          cte_src.NextTile(&ctx, out_arena, &chunk, 8));
    if (!got) break;
    for (uint32_t i = 0; i < chunk.Size(); ++i) {
      EXPECT_EQ(chunk.RowAt(i)[1], Value(std::string(big_str)));
      ++total_cte;
    }
  }
  EXPECT_EQ(total_cte, static_cast<size_t>(kRows));

  TileView bad_sel = dict_tile;
  const uint32_t oob = 999U;
  bad_sel.SetSelection(&oob, 1);
  OocGroupAggSink agg_sink(
      schema, {ColumnValueExp("k")},
      {AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*"))},
      Schema("g",
             {Column("k", ValueType::kInt64), Column("c", ValueType::kInt64)}));
  ASSERT_SUCCESS(agg_sink.Init(&ctx, 1));
  EXPECT_EQ(agg_sink.ConsumeTile(&ctx, 0, bad_sel).GetCode(),
            StatusCode::kInvalidArgument);
}

TEST(PipelineP3bTest, CompactStatePartialCombineFinalExactAndSpill) {
  auto make_agg = [](AggregationType at, const char* col, PartialAggMode mode) {
    auto expr = std::make_shared<AggregateExpression>(at, ColumnValueExp(col),
                                                      /*distinct=*/false);
    expr->SetPartialMode(mode);
    return Expression(std::move(expr));
  };
  auto run_stage = [&](const Schema& in_schema, const Schema& out_schema,
                       const std::vector<Expression>& aggs,
                       const std::vector<DataChunk>& chunks, size_t dop,
                       bool force_spill) -> StatusOr<std::vector<Row>> {
    TestKnobsGuard guard(size_t{4} << 20, force_spill);
    ASSIGN_OR_RETURN(QueryMemoryGrant, grant,
                     QueryMemoryCoordinator::Global().AcquireGrant(
                         size_t{4} << 20, size_t{64} << 10));
    PipelineContext ctx(nullptr, std::move(grant), dop);
    OocGroupAggSink sink(in_schema, {ColumnValueExp("k")}, aggs, out_schema);
    RETURN_IF_FAIL(sink.Init(&ctx, dop));
    EXPECT_TRUE(sink.CompactCapableForTest());
    for (size_t i = 0; i < chunks.size(); ++i) {
      RETURN_IF_FAIL(TestConsumeChunk(sink, &ctx, i % dop, chunks[i]));
    }
    RETURN_IF_FAIL(sink.Combine(&ctx));
    ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, src, sink.Finalize(&ctx));
    RETURN_IF_FAIL(src->Open(&ctx));
    std::vector<Row> rows;
    while (true) {
      DataChunk out;
      ASSIGN_OR_RETURN(bool, got, TestNextChunk(*src, &ctx, &out, 64));
      if (!got) break;
      for (size_t r = 0; r < out.Size(); ++r) {
        rows.push_back(out.RowAt(r));
      }
    }
    return rows;
  };
  const Schema raw_schema(
      "r", {Column("k", ValueType::kInt64), Column("xi", ValueType::kInt64),
            Column("xd", ValueType::kDouble)});
  const Schema partial_schema(
      "p", {Column("k", ValueType::kInt64), Column("si", ValueType::kBytes),
            Column("ai", ValueType::kBytes), Column("sd", ValueType::kBytes),
            Column("ad", ValueType::kBytes)});
  const Schema final_schema(
      "f", {Column("k", ValueType::kInt64), Column("si", ValueType::kInt64),
            Column("ai", ValueType::kDouble), Column("sd", ValueType::kDouble),
            Column("ad", ValueType::kDouble)});
  const std::vector<Expression> p_aggs = {
      make_agg(AggregationType::kSum, "xi", PartialAggMode::kPartial),
      make_agg(AggregationType::kAvg, "xi", PartialAggMode::kPartial),
      make_agg(AggregationType::kSum, "xd", PartialAggMode::kPartial),
      make_agg(AggregationType::kAvg, "xd", PartialAggMode::kPartial),
  };
  const std::vector<Expression> c_aggs = {
      make_agg(AggregationType::kSum, "si", PartialAggMode::kCombine),
      make_agg(AggregationType::kAvg, "ai", PartialAggMode::kCombine),
      make_agg(AggregationType::kSum, "sd", PartialAggMode::kCombine),
      make_agg(AggregationType::kAvg, "ad", PartialAggMode::kCombine),
  };
  const std::vector<Expression> f_aggs = {
      make_agg(AggregationType::kSum, "si", PartialAggMode::kFinal),
      make_agg(AggregationType::kAvg, "ai", PartialAggMode::kFinal),
      make_agg(AggregationType::kSum, "sd", PartialAggMode::kFinal),
      make_agg(AggregationType::kAvg, "ad", PartialAggMode::kFinal),
  };

  DataChunk c0(raw_schema);
  c0.Append(Row({Value(int64_t{1}), Value(int64_t{10}), Value(1e16)}));
  c0.Append(Row({Value(int64_t{1}), Value(int64_t{20}), Value(1.0)}));
  c0.Append(Row({Value(int64_t{2}), Value(), Value()}));
  c0.Append(Row({Value(int64_t{3}), Value(int64_t{0}), Value(-0.0)}));
  DataChunk c1(raw_schema);
  c1.Append(Row({Value(int64_t{1}), Value(), Value(-1e16)}));
  c1.Append(Row({Value(int64_t{3}), Value(int64_t{4}), Value(-0.0)}));
  c1.Append(Row({Value(int64_t{4}), Value(int64_t{5}),
                 Value(std::numeric_limits<double>::infinity())}));

  for (bool spill : {false, true}) {
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, p_rows,
                          run_stage(raw_schema, partial_schema, p_aggs,
                                    {c0, c1}, /*dop=*/2, spill));
    DataChunk p_chunk(partial_schema);
    for (const Row& r : p_rows) {
      for (size_t ci = 0; ci < r.Count(); ++ci) {
        ASSERT_TRUE(r[ci].IsNull() ||
                    r[ci].type == partial_schema.GetColumn(ci).Type())
            << "spill=" << spill << " col=" << ci
            << " got=" << ValueTypeToString(r[ci].type) << " want="
            << ValueTypeToString(partial_schema.GetColumn(ci).Type());
      }
      p_chunk.Append(r);
    }
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, c_rows,
                          run_stage(partial_schema, partial_schema, c_aggs,
                                    {p_chunk}, /*dop=*/2, spill));
    DataChunk c_chunk(partial_schema);
    for (const Row& r : c_rows) c_chunk.Append(r);
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, f_rows,
                          run_stage(partial_schema, final_schema, f_aggs,
                                    {c_chunk}, /*dop=*/1, spill));
    std::unordered_map<int64_t, Row> by_k;
    for (const Row& r : f_rows) by_k.emplace(r[0].AsInt64(), r);

    ASSERT_EQ(by_k.size(), 4U);
    EXPECT_EQ(by_k.at(1)[1].AsInt64(), 30);
    EXPECT_DOUBLE_EQ(by_k.at(1)[2].AsDouble(), 15.0);
    EXPECT_DOUBLE_EQ(by_k.at(1)[3].AsDouble(), 1.0);
    EXPECT_DOUBLE_EQ(by_k.at(1)[4].AsDouble(), 1.0 / 3.0);
    EXPECT_TRUE(by_k.at(2)[1].IsNull());
    EXPECT_TRUE(by_k.at(2)[2].IsNull());
    EXPECT_TRUE(by_k.at(2)[3].IsNull());
    EXPECT_TRUE(by_k.at(2)[4].IsNull());
    EXPECT_EQ(by_k.at(3)[1].AsInt64(), 4);
    EXPECT_DOUBLE_EQ(by_k.at(3)[2].AsDouble(), 2.0);
    EXPECT_DOUBLE_EQ(by_k.at(3)[3].AsDouble(), 0.0);
    EXPECT_TRUE(std::signbit(by_k.at(3)[3].AsDouble()));
    EXPECT_TRUE(std::isinf(by_k.at(4)[3].AsDouble()));
  }

  // INT64 SUM overflow must be deferred past kPartial and kCombine to kFinal.
  const Schema ovf_in(
      "o", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const Schema ovf_p(
      "op", {Column("k", ValueType::kInt64), Column("s", ValueType::kBytes)});
  const Schema ovf_f(
      "of", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64)});
  DataChunk ovf_chunk(ovf_in);
  ovf_chunk.Append(Row({Value(int64_t{1}), Value(INT64_MAX)}));
  ovf_chunk.Append(Row({Value(int64_t{1}), Value(int64_t{1})}));

  ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, ovf_partial,
                        run_stage(ovf_in, ovf_p,
                                  {make_agg(AggregationType::kSum, "x",
                                            PartialAggMode::kPartial)},
                                  {ovf_chunk}, 1, false));
  DataChunk ovf_p_chunk(ovf_p);
  for (const Row& r : ovf_partial) ovf_p_chunk.Append(r);
  ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, ovf_combined,
                        run_stage(ovf_p, ovf_p,
                                  {make_agg(AggregationType::kSum, "s",
                                            PartialAggMode::kCombine)},
                                  {ovf_p_chunk}, 1, false));
  DataChunk ovf_c_chunk(ovf_p);
  for (const Row& r : ovf_combined) ovf_c_chunk.Append(r);
  auto ovf_final =
      run_stage(ovf_p, ovf_f,
                {make_agg(AggregationType::kSum, "s", PartialAggMode::kFinal)},
                {ovf_c_chunk}, 1, false);

  EXPECT_EQ(ovf_final.GetStatus().GetCode(), StatusCode::kIsInfinity);

  // Truncated/corrupt partial blob must demote cleanly and return kCorrupt.
  DataChunk bad_chunk(ovf_p);
  bad_chunk.Append(Row({Value(int64_t{1}), Value::Bytes("short")}));
  auto bad_final =
      run_stage(ovf_p, ovf_f,
                {make_agg(AggregationType::kSum, "s", PartialAggMode::kFinal)},
                {bad_chunk}, 1, false);

  EXPECT_EQ(bad_final.GetStatus().GetCode(), StatusCode::kCorrupt);
}

TEST(PipelineP3bTest, UniqueReduceOpStreamsRollupFinalAndPreservesSemantics) {
  const std::string prefix = "p3b_uniq_red_" + RandomString();
  auto db_or = Database::Create(prefix);
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();
  ScopeExit cleanup([&]() { db->DeleteAll(); });
  auto run_sql = [&](TransactionContext& tx,
                     const std::string& sql) -> StatusOr<std::vector<Row>> {
    SqlEngine eng(*db);
    ASSIGN_OR_RETURN(Executor, exec, eng.Prepare(tx, sql));
    std::vector<Row> out;
    Row row;
    RowPosition pos;
    while (exec->Next(&row, &pos)) {
      out.push_back(std::move(row));
    }
    RETURN_IF_FAIL(exec->GetStatus());
    return out;
  };
  {
    TransactionContext tx = db->BeginContext();
    ASSERT_TRUE(run_sql(tx,
                        "CREATE TABLE ur_t(a STRING, b STRING, x INT64, "
                        "y DOUBLE, z NUMERIC);")
                    .HasValue());
    ASSERT_TRUE(run_sql(tx,
                        "INSERT INTO ur_t VALUES "
                        "('p1','c1',10,1e16,NUMERIC '1.5'),"
                        "('p1','c1',20,1.0,NUMERIC '2.5'),"
                        "('p1','c1',NULL,-1e16,NULL),"
                        "('p1','c2',5,-0.0,NUMERIC '3.0'),"
                        "(NULL,'c1',7,2.0,NUMERIC '4.0');")
                    .HasValue());
    ASSERT_TRUE(
        run_sql(tx, "CREATE TABLE ur_empty(a STRING, x INT64);").HasValue());
    ASSERT_TRUE(
        run_sql(tx, "CREATE TABLE ur_ovf(a INT64, x INT64);").HasValue());
    ASSERT_TRUE(run_sql(tx,
                        "INSERT INTO ur_ovf VALUES "
                        "(1, 9223372036854775807), (1, 1);")
                    .HasValue());
    ASSERT_EQ(tx.PreCommit(), Status::kSuccess);
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, explain_rows,
      run_sql(ro,
              "EXPLAIN ANALYZE SELECT a, b, SUM(x), AVG(x), AVG(y), "
              "SUM(z), COUNT(*) FROM ur_t GROUP BY ROLLUP(a, b) "
              "ORDER BY a NULLS LAST, b NULLS LAST;"));
  std::string explain;
  for (const Row& r : explain_rows) {
    explain += std::string(r[0].AsStringView()) + "\n";
  }
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, got,
      run_sql(ro,
              "SELECT a, b, SUM(x), AVG(x), AVG(y), SUM(z), COUNT(*) "
              "FROM ur_t GROUP BY ROLLUP(a, b) "
              "ORDER BY a NULLS LAST, b NULLS LAST;"));
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, empty_res,
      run_sql(ro,
              "SELECT a, SUM(x), COUNT(*) FROM ur_empty GROUP BY "
              "ROLLUP(a);"));
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, hav_explain_rows,
      run_sql(ro,
              "EXPLAIN ANALYZE SELECT a, b, SUM(x), AVG(x), AVG(y), "
              "SUM(z), COUNT(*) FROM ur_t GROUP BY ROLLUP(a, b) "
              "HAVING GROUPING(b) = 0 OR GROUPING(b) = 1 "
              "ORDER BY a NULLS LAST, b NULLS LAST;"));
  std::string hav_explain;
  for (const Row& r : hav_explain_rows) {
    hav_explain += std::string(r[0].AsStringView()) + "\n";
  }
  ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, red_explain_rows,
                        run_sql(ro,
                                "EXPLAIN SELECT a, SUM(s) FROM "
                                "(SELECT a, SUM(x) AS s FROM ur_t GROUP BY a) "
                                "GROUP BY a;"));
  std::string red_explain;
  for (const Row& r : red_explain_rows) {
    red_explain += std::string(r[0].AsStringView()) + "\n";
  }
  auto ovf_res =
      run_sql(ro, "SELECT a, SUM(x) FROM ur_ovf GROUP BY ROLLUP(a);");

  EXPECT_NE(explain.find("legacy_source_ms=0"), std::string::npos) << explain;
  // Plain ROLLUP eliminates redundant base-level FINAL re-aggregation; the
  // HAVING GROUPING(...) variant defers finalization and streams via
  // UniqueReduceOp.
  EXPECT_EQ(explain.find("strategy=unique_reduce"), std::string::npos)
      << explain;
  EXPECT_NE(explain.find("FINAL"), std::string::npos) << explain;
  EXPECT_NE(hav_explain.find("strategy=unique_reduce"), std::string::npos)
      << hav_explain;
  EXPECT_NE(red_explain.find("strategy=unique_reduce"), std::string::npos)
      << red_explain;
  ASSERT_EQ(got.size(), 6U) << "explain:\n" << explain;
  EXPECT_EQ(got[0][0], Value("p1"));
  EXPECT_EQ(got[0][1], Value("c1"));
  EXPECT_EQ(got[0][2], Value(int64_t{30}));
  EXPECT_DOUBLE_EQ(got[0][3].AsDouble(), 15.0);
  EXPECT_DOUBLE_EQ(got[0][4].AsDouble(), 1.0 / 3.0);
  EXPECT_EQ(got[0][6], Value(int64_t{3}));
  ASSERT_EQ(empty_res.size(), 1U);
  EXPECT_TRUE(empty_res[0][0].IsNull());
  EXPECT_TRUE(empty_res[0][1].IsNull());
  EXPECT_EQ(empty_res[0][2], Value(int64_t{0}));
  EXPECT_FALSE(ovf_res.HasValue());
  EXPECT_EQ(ovf_res.GetStatus().GetCode(), StatusCode::kIsInfinity);
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
}

TEST(PipelineP3bTest, PartialAggGroupElisionAndUniqueReduceGuards) {
  Column bool_col("b", ValueType::kInt64);
  bool_col.SetBool(true);
  const Schema sc(
      "t", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble),
            Column("n", ValueType::kNumeric), Column("s", ValueType::kVarChar),
            bool_col});
  auto analyze_partial = [&](AggregationType at, Expression child,
                             std::optional<size_t> slot) {
    AggregateExpression agg(at, std::move(child), /*distinct=*/false);
    agg.SetPartialMode(PartialAggMode::kPartial);
    return LambAggregateTraits::Analyze(agg, sc, slot);
  };
  const auto expr_child = BinaryExpressionExp(
      ColumnValueExp("i"), BinaryOperation::kAdd, ConstantValueExp(Value(1)));

  const auto ti =
      analyze_partial(AggregationType::kSum, ColumnValueExp("i"), 0);
  const auto td =
      analyze_partial(AggregationType::kAvg, ColumnValueExp("d"), 1);
  const auto tn =
      analyze_partial(AggregationType::kSum, ColumnValueExp("n"), 2);
  const auto ts =
      analyze_partial(AggregationType::kSum, ColumnValueExp("s"), 3);
  const auto tb =
      analyze_partial(AggregationType::kSum, ColumnValueExp("b"), 4);
  const auto te =
      analyze_partial(AggregationType::kSum, expr_child, std::nullopt);

  EXPECT_TRUE(ti.group_elision);
  EXPECT_TRUE(td.group_elision);
  EXPECT_FALSE(tn.group_elision);
  EXPECT_FALSE(ts.group_elision);
  EXPECT_FALSE(tb.group_elision);
  EXPECT_FALSE(te.group_elision);
  EXPECT_TRUE(tn.needs_count_bound);

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("ur_guard_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto run_sql = [&](TransactionContext& tc,
                     const std::string& sql) -> StatusOr<std::vector<Row>> {
    SqlEngine eng(*db);
    ASSIGN_OR_RETURN(Executor, exec, eng.Prepare(tc, sql));
    std::vector<Row> out;
    Row row;
    RowPosition pos;
    while (exec->Next(&row, &pos)) out.push_back(std::move(row));
    RETURN_IF_FAIL(exec->GetStatus());
    return out;
  };
  {
    auto w = db->BeginContext();
    ASSERT_SUCCESS(
        run_sql(w, "CREATE TABLE g (k INT64, s STRING);").GetStatus());
    ASSERT_SUCCESS(
        run_sql(w, "INSERT INTO g VALUES (1, 'Alpha'), (1, 'alpha');")
            .GetStatus());
    ASSERT_SUCCESS(w.PreCommit());
  }
  auto ro = db->BeginReadOnlyContext();
  const auto arr_min =
      run_sql(ro,
              "SELECT k, MIN(arr) FROM (SELECT k, ARRAY_AGG(s) AS arr FROM g "
              "GROUP BY k) GROUP BY k;");
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, ci_rows,
      run_sql(ro,
              "SELECT COUNT(*) FROM (SELECT DISTINCT s FROM g) "
              "GROUP BY COLLATE(s, 'und:ci');"));

  EXPECT_FALSE(arr_min.HasValue());
  EXPECT_EQ(arr_min.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  ASSERT_EQ(ci_rows.size(), 1U);
  EXPECT_EQ(ci_rows[0][0], Value(int64_t{2}));
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
}

TEST(PipelineP3bTest, UngroupedReduceStageMultiAggFilterAndNullMix) {
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "64");
  const ScopedEnvVar eager_early("TINYLAMB_JIT_EARLY_PROMOTION_ROWS", "64");
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const std::string prefix = "p3b_reduce_a2_" + RandomString();
  auto db_or = Database::Create(prefix);
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();
  const ScopeExit cleanup([&]() { db->DeleteAll(); });
  auto run_sql = [&](TransactionContext& tx,
                     const std::string& sql) -> StatusOr<std::vector<Row>> {
    SqlEngine eng(*db);
    ASSIGN_OR_RETURN(Executor, exec, eng.Prepare(tx, sql));
    std::vector<Row> out;
    Row row;
    RowPosition pos;
    while (exec->Next(&row, &pos)) {
      out.push_back(std::move(row));
    }
    RETURN_IF_FAIL(exec->GetStatus());
    return out;
  };
  {
    TransactionContext tx = db->BeginContext();
    ASSERT_TRUE(run_sql(tx,
                        "CREATE TABLE rs_t(id INT64, p DOUBLE, d DOUBLE, "
                        "i INT64, s STRING);")
                    .HasValue());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(tx, "rs_t"));
    for (int64_t r = 0; r < 128; ++r) {
      Value s = (r % 4 == 0) ? Value() : Value("v" + std::to_string(r));
      Value iv = (r % 5 == 0) ? Value() : Value(r);
      ASSERT_SUCCESS(
          tbl.Insert(tx.txn_, Row({Value(r), Value(static_cast<double>(r + 1)),
                                   Value(0.25), iv, s}))
              .GetStatus());
    }
    ASSERT_EQ(tx.PreCommit(), Status::kSuccess);
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, ex_rows,
      run_sql(ro,
              "EXPLAIN ANALYZE SELECT SUM(p * d), SUM(p * (1.0 - d)), "
              "COUNT(*), COUNT(s), SUM(i), MIN(i), MAX(p), AVG(d) "
              "FROM rs_t WHERE id >= 10;"));
  std::string explain;
  for (const Row& r : ex_rows)
    explain += std::string(r[0].AsStringView()) + "\n";
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, got,
      run_sql(ro,
              "SELECT SUM(p * d), SUM(p * (1.0 - d)), "
              "COUNT(*), COUNT(s), SUM(i), MIN(i), MAX(p), AVG(d) "
              "FROM rs_t WHERE id >= 10;"));
  EXPECT_EQ(ro.Abort(), Status::kSuccess);

  double exp_pd = 0.0;
  double exp_p1d = 0.0;
  int64_t exp_cnt = 0;
  int64_t exp_cs = 0;
  int64_t exp_si = 0;
  int64_t exp_mi = INT64_MAX;
  for (int64_t r = 10; r < 128; ++r) {
    ++exp_cnt;
    exp_pd += static_cast<double>(r + 1) * 0.25;
    exp_p1d += static_cast<double>(r + 1) * 0.75;
    if (r % 4 != 0) ++exp_cs;
    if (r % 5 != 0) {
      exp_si += r;
      exp_mi = std::min(exp_mi, r);
    }
  }
  ASSERT_EQ(got.size(), 1U);
  EXPECT_DOUBLE_EQ(got[0][0].AsDouble(), exp_pd);
  EXPECT_DOUBLE_EQ(got[0][1].AsDouble(), exp_p1d);
  EXPECT_EQ(got[0][2], Value(exp_cnt));
  EXPECT_EQ(got[0][3], Value(exp_cs));
  EXPECT_EQ(got[0][4], Value(exp_si));
  EXPECT_EQ(got[0][5], Value(exp_mi));
  EXPECT_DOUBLE_EQ(got[0][6].AsDouble(), 128.0);
  EXPECT_DOUBLE_EQ(got[0][7].AsDouble(), 0.25);
  if (StageEvalEnabled() && JitInt64Kernels::Available() &&
      !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT")) {
    EXPECT_NE(explain.find("lamb_agg_fused_batches="), std::string::npos)
        << explain;
    EXPECT_EQ(explain.find("lamb_agg_fused_batches=0 "), std::string::npos)
        << explain;
    EXPECT_EQ(explain.find("tinylamb_scalar_stage"), std::string::npos)
        << explain;
  }

  // Batch 1 all-NULL (below JIT threshold) + Batch 2 -0.0 (above JIT threshold)
  // must preserve -0.0 and not inject a spurious +0.0 from uninitialized slot.
  const Schema sc("d", {Column("x", ValueType::kDouble)});
  const Schema out_sc("o", {Column("s", ValueType::kDouble)});
  PipelineContext ctx(nullptr, QueryMemoryGrant(), 1);
  OocGroupAggSink sink(
      sc, {},
      {AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("x"))},
      out_sc);
  ASSERT_SUCCESS(sink.Init(&ctx, 1));
  DataChunk b1(sc);
  for (int i = 0; i < 8; ++i) b1.Append(Row({Value()}));
  DataChunk b2(sc);
  for (int i = 0; i < 128; ++i) b2.Append(Row({Value(-0.0)}));
  ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, b1));
  ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, b2));
  ASSERT_SUCCESS(sink.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                        sink.Finalize(&ctx));
  ASSERT_SUCCESS(src->Open(&ctx));
  DataChunk res;
  ASSERT_TRUE(TestNextChunk(*src, &ctx, &res, 8).Value());
  ASSERT_EQ(res.Size(), 1U);
  EXPECT_DOUBLE_EQ(res.RowAt(0)[0].AsDouble(), 0.0);
  EXPECT_TRUE(std::signbit(res.RowAt(0)[0].AsDouble()));
}

TEST(PipelineP3bTest, UngroupedReduceStageAtomicOomPriorNanPartialAndCancel) {
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "64");
  const ScopedEnvVar eager_early("TINYLAMB_JIT_EARLY_PROMOTION_ROWS", "64");
  const bool jit_on = StageEvalEnabled() && JitInt64Kernels::Available() &&
                      !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT");
  auto finalize_one = [](OocGroupAggSink& sink,
                         PipelineContext& ctx) -> StatusOr<Row> {
    RETURN_IF_FAIL(sink.Combine(&ctx));
    ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, src, sink.Finalize(&ctx));
    RETURN_IF_FAIL(src->Open(&ctx));
    DataChunk out;
    ASSIGN_OR_RETURN(bool, got, TestNextChunk(*src, &ctx, &out, 8));
    if (!got || out.Size() != 1U) {
      return StatusError(StatusCode::kRuntimeError, "expected 1 output row");
    }
    return out.RowAt(0);
  };
  auto consume_external = [](OocGroupAggSink& sink, PipelineContext& ctx,
                             const DataChunk& chunk) -> Status {
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView tile;
    RETURN_IF_FAIL(TileViewFromDataChunk(chunk, arena, &tile));
    return sink.ConsumeTile(&ctx, 0, tile);
  };

  // 1. kPartial SUM/AVG (INT64 + DOUBLE) with mixed NULLs and all-NULLs.
  {
    const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
    auto make_agg = [](AggregationType at, const char* col,
                       PartialAggMode mode) {
      auto expr = std::make_shared<AggregateExpression>(at, ColumnValueExp(col),
                                                        /*distinct=*/false);
      expr->SetPartialMode(mode);
      return Expression(std::move(expr));
    };
    const Schema raw_sc("r", {Column("xi", ValueType::kInt64),
                              Column("xd", ValueType::kDouble)});
    const Schema part_sc(
        "p",
        {Column("si", ValueType::kBytes), Column("ai", ValueType::kBytes),
         Column("sd", ValueType::kBytes), Column("ad", ValueType::kBytes)});
    const Schema fin_sc(
        "f",
        {Column("si", ValueType::kInt64), Column("ai", ValueType::kDouble),
         Column("sd", ValueType::kDouble), Column("ad", ValueType::kDouble)});
    const std::vector<Expression> p_aggs{
        make_agg(AggregationType::kSum, "xi", PartialAggMode::kPartial),
        make_agg(AggregationType::kAvg, "xi", PartialAggMode::kPartial),
        make_agg(AggregationType::kSum, "xd", PartialAggMode::kPartial),
        make_agg(AggregationType::kAvg, "xd", PartialAggMode::kPartial),
    };
    const std::vector<Expression> f_aggs{
        make_agg(AggregationType::kSum, "si", PartialAggMode::kFinal),
        make_agg(AggregationType::kAvg, "ai", PartialAggMode::kFinal),
        make_agg(AggregationType::kSum, "sd", PartialAggMode::kFinal),
        make_agg(AggregationType::kAvg, "ad", PartialAggMode::kFinal),
    };
    for (bool all_null : {false, true}) {
      DataChunk in(raw_sc, 128);
      for (int i = 0; i < 128; ++i) {
        if (all_null || (i % 2 == 1)) {
          in.Append(Row({Value(), Value()}));
        } else {
          in.Append(Row({Value(int64_t{10}), Value(2.5)}));
        }
      }
      PipelineContext pctx(nullptr, QueryMemoryGrant{}, 1);
      OocGroupAggSink psink(raw_sc, {}, p_aggs, part_sc);
      ASSERT_SUCCESS(psink.Init(&pctx, 1));
      ASSERT_SUCCESS(consume_external(psink, pctx, in));
      ASSIGN_OR_ASSERT_FAIL(Row, prow, finalize_one(psink, pctx));
      if (jit_on && !all_null) {
        EXPECT_GE(pctx.lamb_agg_fused_batches.load(), 1U);
      }

      DataChunk pchunk(part_sc, 1);
      pchunk.Append(prow);
      PipelineContext fctx(nullptr, QueryMemoryGrant{}, 1);
      OocGroupAggSink fsink(part_sc, {}, f_aggs, fin_sc);
      ASSERT_SUCCESS(fsink.Init(&fctx, 1));
      ASSERT_SUCCESS(consume_external(fsink, fctx, pchunk));
      ASSIGN_OR_ASSERT_FAIL(Row, frow, finalize_one(fsink, fctx));

      if (all_null) {
        for (size_t c = 0; c < 4; ++c) EXPECT_TRUE(frow[c].IsNull());
      } else {
        EXPECT_EQ(frow[0], Value(int64_t{640}));
        EXPECT_DOUBLE_EQ(frow[1].AsDouble(), 10.0);
        EXPECT_DOUBLE_EQ(frow[2].AsDouble(), 160.0);
        EXPECT_DOUBLE_EQ(frow[3].AsDouble(), 2.5);
      }
    }
  }

  // 2. Multi-SUM(DOUBLE) atomic commit on Wide OOM (both JIT ReduceStage and
  //    non-JIT K5b fallback, non-wide and already-wide first slot): when s=1
  //    fails Wide promotion during merge, s=0 and COUNT(*) stay untouched.
  for (const bool disable_jit : {false, true}) {
    if (!disable_jit && !jit_on) continue;
    const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
    std::optional<ScopedEnvVar> no_jit;
    if (disable_jit) no_jit.emplace("TINYLAMB_DISABLE_STAGE_JIT", "1");
    const Schema sc("d", {Column("a", ValueType::kDouble),
                          Column("b", ValueType::kDouble)});
    const Schema out_sc("o", {Column("sa", ValueType::kDouble),
                              Column("sb", ValueType::kDouble),
                              Column("cnt", ValueType::kInt64)});
    const std::vector<Expression> aggs{
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("a")),
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("b")),
        AggregateExpressionExp(AggregationType::kCount, nullptr),
    };
    for (bool dst0_wide : {false, true}) {
      QueryMemoryCoordinator coord(&ProcessMemoryBudget::Global());
      ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                            coord.AcquireGrant(1U << 20));
      ASSERT_FALSE(grant.Unlimited());
      PipelineContext ctx(nullptr, std::move(grant), 1);
      OocQueryMetrics metrics;
      OocQueryScope scope(&metrics, &ctx.grant);
      OocGroupAggSink sink(sc, {}, aggs, out_sc);
      ASSERT_SUCCESS(sink.Init(&ctx, 1));

      DataChunk b1(sc, 64);
      for (int i = 0; i < 64; ++i) {
        double a = 1.0;
        if (dst0_wide && i == 0) a = 1e100;
        if (dst0_wide && i == 1) a = -1e100;
        b1.Append(Row({Value(a), Value(1.0)}));
      }
      ASSERT_SUCCESS(consume_external(sink, ctx, b1));

      // All b=1e200 rows fit in one inline window inside local_sums[1], so
      // RunReduceStage / StageDoubleWindowK5b succeeds and Wide OOM hits only
      // when merging s=1 into the existing [1.0] ExactF64Sum after s=0 has
      // already been staged.
      DataChunk b2(sc, 64);
      for (int i = 0; i < 64; ++i) {
        b2.Append(Row({Value(2.0), Value(1e200)}));
      }
      QueryMemoryGrant::LocalBatchCache blocker(&ctx.grant, 0);
      const size_t rem = ctx.grant.GrantedBytes() - ctx.grant.UsedBytes();
      ASSERT_TRUE(blocker.Reserve(rem));
      const Status oom_st = consume_external(sink, ctx, b2);
      EXPECT_EQ(oom_st.GetCode(), StatusCode::kMemoryLimitExceeded)
          << "disable_jit=" << disable_jit << " dst0_wide=" << dst0_wide;

      // An in-window batch succeeds with 0 free grant bytes even when dst0 is
      // already wide (no second Wide allocation).
      DataChunk b3(sc, 64);
      for (int i = 0; i < 64; ++i) {
        b3.Append(Row({Value(2.0), Value(3.0)}));
      }
      ASSERT_SUCCESS(consume_external(sink, ctx, b3));
      blocker.Release(rem);

      ASSIGN_OR_ASSERT_FAIL(Row, row, finalize_one(sink, ctx));
      EXPECT_DOUBLE_EQ(row[0].AsDouble(), (dst0_wide ? 62.0 : 64.0) + 128.0);
      EXPECT_DOUBLE_EQ(row[1].AsDouble(), 64.0 + 192.0);
      EXPECT_EQ(row[2].AsInt64(), 128);
    }
  }

  // 3. Prior MIN(DOUBLE) NaN bit skips CompileReduceStage (no dead compile).
  if (jit_on) {
    const auto dump_dir = std::filesystem::temp_directory_path() /
                          ("tl_jit_prior_nan_" + RandomString());
    const ScopeExit rm_dir([&] {
      std::error_code ec;
      std::filesystem::remove_all(dump_dir, ec);
    });
    const ScopedEnvVar dump("TINYLAMB_JIT_DUMP_DIR", dump_dir.string().c_str());
    (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
    const Schema sc("d", {Column("x", ValueType::kDouble)});
    const Schema out_sc("o", {Column("mn", ValueType::kDouble),
                              Column("s", ValueType::kDouble)});
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    OocGroupAggSink sink(
        sc, {},
        {AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("x")),
         AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("x"))},
        out_sc);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));

    DataChunk b1(sc, 4);
    for (int i = 0; i < 4; ++i) {
      b1.Append(Row({Value(std::numeric_limits<double>::quiet_NaN())}));
    }
    DataChunk b2(sc, 128);
    for (int i = 0; i < 128; ++i) b2.Append(Row({Value(5.0)}));
    ASSERT_SUCCESS(consume_external(sink, ctx, b1));
    ASSERT_SUCCESS(consume_external(sink, ctx, b2));
    ASSIGN_OR_ASSERT_FAIL(Row, row, finalize_one(sink, ctx));

    size_t reduce_dumps = 0;
    std::error_code ec;
    if (std::filesystem::exists(dump_dir, ec)) {
      for (const auto& entry :
           std::filesystem::directory_iterator(dump_dir, ec)) {
        const std::string name = entry.path().filename().string();
        if (name.ends_with(".ll") && !name.ends_with(".pre.ll") &&
            name.find("tinylamb_reduce_stage") != std::string::npos) {
          ++reduce_dumps;
        }
      }
    }
    EXPECT_EQ(reduce_dumps, 0U);
    EXPECT_EQ(ctx.lamb_agg_jit_attempts.load(), 0U);
    EXPECT_TRUE(std::isnan(row[0].AsDouble()));
    EXPECT_TRUE(std::isnan(row[1].AsDouble()));
  }
}

TEST(PipelineP3bTest, M12AsyncReduceStagePendingSkipsGroupAggCompile) {
  if (!StageEvalEnabled() || !JitInt64Kernels::Available() ||
      platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT") ||
      ParallelWorkerCount(2) <= 1) {
    GTEST_SKIP();
  }
  const char* prev_dump = platform::GetEnv("TINYLAMB_JIT_DUMP_DIR");
  const std::string saved_dump = prev_dump != nullptr ? prev_dump : "";
  const std::optional<ScopedEnvVar> clear_dump =
      !saved_dump.empty() ? std::optional<ScopedEnvVar>(
                                std::in_place, "TINYLAMB_JIT_DUMP_DIR", "")
                          : std::nullopt;
  const ScopedEnvVar async_env("TINYLAMB_JIT_SYNC", "0");
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "64");
  const ScopedEnvVar eager_early("TINYLAMB_JIT_EARLY_PROMOTION_ROWS", "64");
  const ScopeExit drain_guard([] { DrainBackgroundTasksForTest(); });
  DrainBackgroundTasksForTest();
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);

  const Schema sc("d", {Column("x", ValueType::kInt64)});
  const Schema out_sc(
      "o", {Column("s", ValueType::kInt64), Column("c", ValueType::kInt64)});
  const std::vector<Expression> aggs{
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("x")),
      AggregateExpressionExp(AggregationType::kCount, nullptr),
  };
  const std::array<JitGroupAggSpec, 2> ga_specs{{
      {.kind = JitStageAggKind::kSumInt64,
       .meta_kind_byte = 1U,
       .nullable = false},
      {.kind = JitStageAggKind::kCountStar,
       .meta_kind_byte = 0U,
       .nullable = false,
       .needs_count = true},
  }};
  PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
  OocGroupAggSink sink(sc, {}, aggs, out_sc);
  ASSERT_SUCCESS(sink.Init(&ctx, 1));
  DataChunk b(sc, 64);
  for (int i = 0; i < 64; ++i) b.Append(Row({Value(int64_t{3})}));
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  ASSERT_SUCCESS(TileViewFromDataChunk(b, arena, &tile));

  const std::array<StageAggBinding, 2> r_aggs{{
      {.spec = ga_specs[0], .expr_index = StageAggBinding::kDirectInput},
      {.spec = ga_specs[1], .expr_index = StageAggBinding::kDirectInput},
  }};
  {
    ScopedStatementAsyncTierSubmits submits_guard(&ctx.async_tier_submits);
    ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, tile));
  }
  const auto ga_while_pending =
      JitInt64Kernels::LookupGroupedAggStage(ga_specs);
  const bool ga_skipped = !ga_while_pending.has_value();
  DrainBackgroundTasksForTest();
  ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, tile));
  ASSERT_SUCCESS(sink.Combine(&ctx));
  const auto reduce_after = JitInt64Kernels::LookupReduceStage(r_aggs);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                        sink.Finalize(&ctx));
  ASSERT_SUCCESS(src->Open(&ctx));
  DataChunk out;
  ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*src, &ctx, &out, 8));

  ASSERT_TRUE(got);
  ASSERT_EQ(out.Size(), 1U);
  EXPECT_TRUE(ga_skipped);
  EXPECT_FALSE(JitInt64Kernels::LookupGroupedAggStage(ga_specs).has_value());
  EXPECT_TRUE(reduce_after.has_value());
  EXPECT_GE(ctx.async_tier_submits.load(), 1U);
  EXPECT_GE(ctx.lamb_agg_jit_attempts.load(), 2U);
  EXPECT_EQ(out.RowAt(0)[0].AsInt64(), 384);
  EXPECT_EQ(out.RowAt(0)[1].AsInt64(), 128);
}

TEST(PipelineP3bTest, UngroupedAffineSumFactoringE7bAndSqlE2E) {
  auto consume_tile = [](OocGroupAggSink& sink, PipelineContext& ctx,
                         const DataChunk& chunk, bool with_zm) -> Status {
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView tile;
    RETURN_IF_FAIL(TileViewFromDataChunk(chunk, arena, &tile));
    if (with_zm) {
      std::vector<const ZoneMap*> zms(chunk.ColumnCount(), nullptr);
      for (size_t c = 0; c < chunk.ColumnCount(); ++c) {
        if (chunk.ZoneMapAt(c).EnvelopeTrusted()) {
          zms[c] = &chunk.ZoneMapAt(c);
        }
      }
      tile.SetZoneMaps(std::move(zms));
    } else {
      tile.SetZoneMaps({});
    }
    return sink.ConsumeTile(&ctx, 0, tile);
  };
  auto finalize_one = [](OocGroupAggSink& sink,
                         PipelineContext& ctx) -> StatusOr<Row> {
    RETURN_IF_FAIL(sink.Combine(&ctx));
    ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, src, sink.Finalize(&ctx));
    RETURN_IF_FAIL(src->Open(&ctx));
    DataChunk out;
    ASSIGN_OR_RETURN(bool, got, TestNextChunk(*src, &ctx, &out, 16));
    if (!got || out.Size() != 1U) {
      return StatusError(StatusCode::kRuntimeError, "expected 1 row");
    }
    return out.RowAt(0);
  };
  auto dump_explain = [](const OocGroupAggSink& sink) {
    std::ostringstream os;
    sink.DumpExplain(os, 0);
    return os.str();
  };
  const Schema sc("t", {Column("x", ValueType::kInt64)});
  const Schema out_i64("o", {Column("s", ValueType::kInt64)});
  auto make_affine = [](int64_t a, int64_t c) -> Expression {
    Expression mul =
        BinaryExpressionExp(ConstantValueExp(Value(a)),
                            BinaryOperation::kMultiply, ColumnValueExp("x"));
    if (c == 0) return mul;
    return BinaryExpressionExp(std::move(mul), BinaryOperation::kAdd,
                               ConstantValueExp(Value(c)));
  };
  auto bind_single = [&](OocGroupAggSink& sink, const Expression& child) {
    auto item = LambProjectionStage::Match(0, child, sc);
    ASSERT_TRUE(item.has_value());
    std::vector<LambProjectionStage::Item> items{*item};
    sink.BindReduction({0}, {0}, nullptr, items);
  };

  // 1. kProven SUM(0 * x + 5) fires without any ZoneMap, preserving NULLs.
  {
    const Expression expr = make_affine(0, 5);
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    OocGroupAggSink sink(
        sc, {}, {AggregateExpressionExp(AggregationType::kSum, expr)}, out_i64);
    bind_single(sink, expr);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk b(sc, 4);
    b.Append(Row({Value(INT64_MAX)}));
    b.Append(Row({Value()}));
    b.Append(Row({Value(INT64_MIN)}));
    b.Append(Row({Value(int64_t{7})}));

    ASSERT_SUCCESS(consume_tile(sink, ctx, b, /*with_zm=*/false));
    ASSIGN_OR_ASSERT_FAIL(Row, row, finalize_one(sink, ctx));

    EXPECT_EQ(row[0], Value(int64_t{15}));
    if (StageEvalEnabled()) {
      EXPECT_NE(dump_explain(sink).find("affine_sum_batches=1"),
                std::string::npos)
          << dump_explain(sink);
    }
  }
  {
    const Expression expr = make_affine(0, 5);
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    OocGroupAggSink sink(
        sc, {}, {AggregateExpressionExp(AggregationType::kSum, expr)}, out_i64);
    bind_single(sink, expr);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk b(sc, 3);
    for (int i = 0; i < 3; ++i) b.Append(Row({Value()}));

    ASSERT_SUCCESS(consume_tile(sink, ctx, b, /*with_zm=*/false));
    ASSIGN_OR_ASSERT_FAIL(Row, row, finalize_one(sink, ctx));

    EXPECT_TRUE(row[0].IsNull());
    if (StageEvalEnabled()) {
      EXPECT_NE(dump_explain(sink).find("affine_sum_batches=1"),
                std::string::npos)
          << dump_explain(sink);
    }
  }

  // 2. kGuarded SUM(2 * x + 3) + AVG(2 * x + 3) across selected, tighter
  //    (guard-cache hit), and wider tiles; zero leaked grant bytes.
  {
    const Expression expr = make_affine(2, 3);
    const Schema out_sa(
        "o", {Column("s", ValueType::kInt64), Column("a", ValueType::kDouble)});
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        coord.AcquireGrant(size_t{4} << 20, size_t{64} << 10));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    {
      OocGroupAggSink sink(
          sc, {},
          {AggregateExpressionExp(AggregationType::kSum, expr),
           AggregateExpressionExp(AggregationType::kAvg, expr)},
          out_sa);
      auto i0 = LambProjectionStage::Match(0, expr, sc);
      auto i1 = LambProjectionStage::Match(1, expr, sc);
      ASSERT_TRUE(i0.has_value() && i1.has_value());
      std::vector<LambProjectionStage::Item> items{*i0, *i1};
      sink.BindReduction({0}, {0}, nullptr, items);
      ASSERT_SUCCESS(sink.Init(&ctx, 1));

      DataChunk b1(sc, 4);
      b1.Append(Row({Value(int64_t{-10})}));
      b1.Append(Row({Value(int64_t{5})}));
      b1.Append(Row({Value()}));
      b1.Append(Row({Value(int64_t{10})}));
      b1.SetSelection(std::array<uint32_t, 3>{1, 2, 3});
      DataChunk b2(sc, 2);
      b2.Append(Row({Value(int64_t{0})}));
      b2.Append(Row({Value(int64_t{2})}));
      DataChunk b3(sc, 2);
      b3.Append(Row({Value(int64_t{-50})}));
      b3.Append(Row({Value(int64_t{50})}));

      ASSERT_SUCCESS(consume_tile(sink, ctx, b1, /*with_zm=*/true));
      ASSERT_SUCCESS(consume_tile(sink, ctx, b2, /*with_zm=*/true));
      ASSERT_SUCCESS(consume_tile(sink, ctx, b3, /*with_zm=*/true));
      ASSIGN_OR_ASSERT_FAIL(Row, row, finalize_one(sink, ctx));

      // Non-null x: {5, 10, 0, 2, -50, 50} -> sum_x=17, cnt=6 -> 2*17+3*6=52.
      EXPECT_EQ(row[0], Value(int64_t{52}));
      EXPECT_DOUBLE_EQ(row[1].AsDouble(), 52.0 / 6.0);
      if (StageEvalEnabled()) {
        EXPECT_NE(dump_explain(sink).find("affine_sum_batches=3"),
                  std::string::npos)
            << dump_explain(sink);
      }
    }
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  // 3. Overflow-guarded fallback when ZoneMap spans INT64_MAX (both actual
  //    overflow error and selection-excluded INT64_MAX).
  {
    const Expression expr = make_affine(2, 3);
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    OocGroupAggSink sink(
        sc, {}, {AggregateExpressionExp(AggregationType::kSum, expr)}, out_i64);
    bind_single(sink, expr);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk b(sc, 2);
    b.Append(Row({Value(int64_t{4})}));
    b.Append(Row({Value(INT64_MAX)}));

    const Status st = consume_tile(sink, ctx, b, /*with_zm=*/true);

    EXPECT_FALSE(st.ok());
  }
  {
    const Expression expr = make_affine(2, 3);
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    OocGroupAggSink sink(
        sc, {}, {AggregateExpressionExp(AggregationType::kSum, expr)}, out_i64);
    bind_single(sink, expr);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk b(sc, 2);
    b.Append(Row({Value(int64_t{4})}));
    b.Append(Row({Value(INT64_MAX)}));
    b.SetSelection(std::array<uint32_t, 1>{0});

    ASSERT_SUCCESS(consume_tile(sink, ctx, b, /*with_zm=*/true));
    ASSIGN_OR_ASSERT_FAIL(Row, row, finalize_one(sink, ctx));

    EXPECT_EQ(row[0], Value(int64_t{11}));
    EXPECT_EQ(dump_explain(sink).find("affine_sum_batches="), std::string::npos)
        << dump_explain(sink);
  }

  // 4. Cross-tile INT64 cancellation (per-row 2*x fits INT64, single-tile sum
  //    exceeds INT64) and uncancelled deferred kIsInfinity at Finalize.
  {
    constexpr int64_t kHalf = INT64_MAX / 2;
    const Expression expr = make_affine(2, 0);
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    OocGroupAggSink sink(
        sc, {}, {AggregateExpressionExp(AggregationType::kSum, expr)}, out_i64);
    bind_single(sink, expr);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk pos(sc, 2);
    pos.Append(Row({Value(kHalf)}));
    pos.Append(Row({Value(kHalf)}));
    DataChunk neg(sc, 2);
    neg.Append(Row({Value(-kHalf)}));
    neg.Append(Row({Value(-kHalf)}));

    ASSERT_SUCCESS(consume_tile(sink, ctx, pos, /*with_zm=*/true));
    ASSERT_SUCCESS(consume_tile(sink, ctx, neg, /*with_zm=*/true));
    ASSIGN_OR_ASSERT_FAIL(Row, row, finalize_one(sink, ctx));

    EXPECT_EQ(row[0], Value(int64_t{0}));
    if (StageEvalEnabled()) {
      EXPECT_NE(dump_explain(sink).find("affine_sum_batches=2"),
                std::string::npos)
          << dump_explain(sink);
    }

    PipelineContext octx(nullptr, QueryMemoryGrant{}, 1);
    OocGroupAggSink osink(
        sc, {}, {AggregateExpressionExp(AggregationType::kSum, expr)}, out_i64);
    bind_single(osink, expr);
    ASSERT_SUCCESS(osink.Init(&octx, 1));

    ASSERT_SUCCESS(consume_tile(osink, octx, pos, /*with_zm=*/true));
    const auto ov = finalize_one(osink, octx);

    EXPECT_FALSE(ov.HasValue());
    EXPECT_EQ(ov.GetStatus().GetCode(), StatusCode::kIsInfinity);
  }

  // 5. PartialAggMode::kPartial SUM(2 * x + 3) preserves exact (count, sum).
  {
    const Expression expr = make_affine(2, 3);
    auto p_agg = std::make_shared<AggregateExpression>(
        AggregationType::kSum, expr, /*distinct=*/false);
    p_agg->SetPartialMode(PartialAggMode::kPartial);
    const Schema part_sc("p", {Column("s", ValueType::kBytes)});
    PipelineContext pctx(nullptr, QueryMemoryGrant{}, 1);
    OocGroupAggSink psink(sc, {}, {Expression(p_agg)}, part_sc);
    bind_single(psink, expr);
    ASSERT_SUCCESS(psink.Init(&pctx, 1));
    DataChunk b(sc, 3);
    b.Append(Row({Value(int64_t{10})}));
    b.Append(Row({Value()}));
    b.Append(Row({Value(int64_t{20})}));

    ASSERT_SUCCESS(consume_tile(psink, pctx, b, /*with_zm=*/true));
    ASSIGN_OR_ASSERT_FAIL(Row, prow, finalize_one(psink, pctx));

    if (StageEvalEnabled()) {
      EXPECT_NE(dump_explain(psink).find("affine_sum_batches=1"),
                std::string::npos)
          << dump_explain(psink);
    }
    auto f_agg = std::make_shared<AggregateExpression>(
        AggregationType::kSum, ColumnValueExp("s"), /*distinct=*/false);
    f_agg->SetPartialMode(PartialAggMode::kFinal);
    PipelineContext fctx(nullptr, QueryMemoryGrant{}, 1);
    OocGroupAggSink fsink(part_sc, {}, {Expression(f_agg)}, out_i64);
    ASSERT_SUCCESS(fsink.Init(&fctx, 1));
    DataChunk pc(part_sc, 1);
    pc.Append(prow);
    ASSERT_SUCCESS(TestConsumeChunk(fsink, &fctx, 0, pc));
    ASSIGN_OR_ASSERT_FAIL(Row, frow, finalize_one(fsink, fctx));
    EXPECT_EQ(frow[0], Value(int64_t{66}));
  }

  // 6. Real SQL E2E via SqlEngine (scan-populated ZoneMaps + EXPLAIN ANALYZE).
  {
    const std::string prefix = "p3b_e7b_" + RandomString();
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    const ScopeExit cleanup([&]() { db->DeleteAll(); });
    auto run_sql = [&](TransactionContext& tx,
                       const std::string& sql) -> StatusOr<std::vector<Row>> {
      SqlEngine eng(*db);
      ASSIGN_OR_RETURN(Executor, exec, eng.Prepare(tx, sql));
      std::vector<Row> out;
      Row row;
      RowPosition pos;
      while (exec->Next(&row, &pos)) out.push_back(std::move(row));
      RETURN_IF_FAIL(exec->GetStatus());
      return out;
    };
    auto explain_sql = [&](TransactionContext& tx, const std::string& sql) {
      auto rows = run_sql(tx, "EXPLAIN ANALYZE " + sql);
      EXPECT_TRUE(rows.HasValue()) << rows.GetStatus();
      std::string text;
      if (rows.HasValue()) {
        for (const Row& r : rows.Value()) {
          text += std::string(r[0].AsStringView()) + "\n";
        }
      }
      return text;
    };
    int64_t exp_sum_x = 0;
    int64_t exp_cnt_x = 0;
    {
      TransactionContext tx = db->BeginContext();
      ASSERT_SUCCESS(
          run_sql(tx, "CREATE TABLE e7b_t(id INT64, x INT64);").GetStatus());
      ASSERT_SUCCESS(
          run_sql(tx, "CREATE TABLE e7b_empty(x INT64);").GetStatus());
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(tx, "e7b_t"));
      for (int64_t r = 0; r < 64; ++r) {
        const bool is_null = (r % 5 == 0);
        const int64_t xv = r - 20;
        if (!is_null) {
          exp_sum_x += xv;
          ++exp_cnt_x;
        }
        ASSERT_SUCCESS(
            tbl.Insert(tx.txn_, Row({Value(r), is_null ? Value() : Value(xv)}))
                .GetStatus());
      }
      ASSERT_SUCCESS(tx.PreCommit());
    }

    TransactionContext ro = db->BeginReadOnlyContext();
    const std::string q1 =
        "SELECT SUM(2 * x + 3), AVG(2 * x + 3), COUNT(*) FROM e7b_t;";
    const std::string ex1 = explain_sql(ro, q1);
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r1, run_sql(ro, q1));
    const std::string q2 = "SELECT SUM(x - 7) FROM e7b_t;";
    const std::string ex2 = explain_sql(ro, q2);
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r2, run_sql(ro, q2));
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r3,
                          run_sql(ro, "SELECT SUM(2 * x + 3) FROM e7b_empty;"));
    EXPECT_SUCCESS(ro.Abort());

    const int64_t exp_q1 = 2 * exp_sum_x + 3 * exp_cnt_x;
    ASSERT_EQ(r1.size(), 1U);
    EXPECT_EQ(r1[0][0], Value(exp_q1));
    EXPECT_DOUBLE_EQ(r1[0][1].AsDouble(), static_cast<double>(exp_q1) /
                                              static_cast<double>(exp_cnt_x));
    EXPECT_EQ(r1[0][2], Value(int64_t{64}));
    ASSERT_EQ(r2.size(), 1U);
    EXPECT_EQ(r2[0][0], Value(exp_sum_x - 7 * exp_cnt_x));
    ASSERT_EQ(r3.size(), 1U);
    EXPECT_TRUE(r3[0][0].IsNull());
    if (StageEvalEnabled()) {
      EXPECT_NE(ex1.find("affine_sum_batches="), std::string::npos) << ex1;
      EXPECT_NE(ex2.find("affine_sum_batches="), std::string::npos) << ex2;
    }
  }
}

TEST(PipelineP3bTest, UngroupedConditionalAggMaskK9AndSqlE2E) {
  auto finalize_one = [](OocGroupAggSink& sink,
                         PipelineContext& ctx) -> StatusOr<Row> {
    RETURN_IF_FAIL(sink.Combine(&ctx));
    ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, src, sink.Finalize(&ctx));
    RETURN_IF_FAIL(src->Open(&ctx));
    DataChunk out;
    ASSIGN_OR_RETURN(bool, got, TestNextChunk(*src, &ctx, &out, 16));
    if (!got || out.Size() != 1U) {
      return StatusError(StatusCode::kRuntimeError, "expected 1 row");
    }
    return out.RowAt(0);
  };
  auto dump_explain = [](const OocGroupAggSink& sink) {
    std::ostringstream os;
    sink.DumpExplain(os, 0);
    return os.str();
  };

  // 1. Selected TileView maps SelectStageRows logical positions to physical
  //    rows for SUM(CASE WHEN flag > 0 THEN x ELSE 0 END) and
  //    SUM(CASE WHEN flag > 0 THEN x END), plus kPartial AVG count semantics.
  {
    const Schema sc("t", {Column("flag", ValueType::kInt64),
                          Column("x", ValueType::kInt64)});
    const Expression pred = BinaryExpressionExp(
        ColumnValueExp("flag"), BinaryOperation::kGreaterThan,
        ConstantValueExp(Value(int64_t{0})));
    const Expression case_zero = CaseExpressionExp(
        {{pred, ColumnValueExp("x")}}, ConstantValueExp(Value(int64_t{0})));
    const Expression case_null =
        CaseExpressionExp({{pred, ColumnValueExp("x")}}, nullptr);
    const Schema out_sc("o", {Column("s0", ValueType::kInt64),
                              Column("sn", ValueType::kInt64)});
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    OocGroupAggSink sink(
        sc, {},
        {AggregateExpressionExp(AggregationType::kSum, case_zero),
         AggregateExpressionExp(AggregationType::kSum, case_null)},
        out_sc);
    auto i0 = LambProjectionStage::Match(0, case_zero, sc);
    auto i1 = LambProjectionStage::Match(1, case_null, sc);
    ASSERT_TRUE(i0.has_value() && i1.has_value());
    std::vector<LambProjectionStage::Item> items{*i0, *i1};
    sink.BindReduction({0}, {0}, nullptr, items);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));

    DataChunk b(sc, 5);
    b.Append(Row({Value(int64_t{1}), Value(int64_t{999})}));  // excluded
    b.Append(Row({Value(int64_t{0}), Value(int64_t{50})}));   // false -> 0/NULL
    b.Append(Row({Value(int64_t{1}), Value()}));              // true, NULL
    b.Append(Row({Value(int64_t{1}), Value(int64_t{12})}));   // true, 12
    b.Append(Row({Value(), Value(int64_t{77})}));             // NULL -> 0/NULL
    b.SetSelection(std::array<uint32_t, 4>{3, 1, 2, 4});

    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, b));
    ASSIGN_OR_ASSERT_FAIL(Row, row, finalize_one(sink, ctx));

    EXPECT_EQ(row[0], Value(int64_t{12}));
    EXPECT_EQ(row[1], Value(int64_t{12}));
    if (StageEvalEnabled()) {
      EXPECT_NE(dump_explain(sink).find("cond_agg_batches=1"),
                std::string::npos)
          << dump_explain(sink);
    }

    // kPartial AVG(CASE WHEN flag > 0 THEN x ELSE 0 END): rows {3, 1, 2, 4}
    // yield {12, 0, NULL, 0} -> sum=12, count=3 -> avg=4.0.
    auto p_avg = std::make_shared<AggregateExpression>(
        AggregationType::kAvg, case_zero, /*distinct=*/false);
    p_avg->SetPartialMode(PartialAggMode::kPartial);
    const Schema part_sc("p", {Column("a", ValueType::kBytes)});
    PipelineContext pctx(nullptr, QueryMemoryGrant{}, 1);
    OocGroupAggSink psink(sc, {}, {Expression(p_avg)}, part_sc);
    std::vector<LambProjectionStage::Item> pitems{*i0};
    psink.BindReduction({0}, {0}, nullptr, pitems);
    ASSERT_SUCCESS(psink.Init(&pctx, 1));

    ASSERT_SUCCESS(TestConsumeChunk(psink, &pctx, 0, b));
    ASSIGN_OR_ASSERT_FAIL(Row, prow, finalize_one(psink, pctx));

    if (StageEvalEnabled()) {
      EXPECT_NE(dump_explain(psink).find("cond_agg_batches=1"),
                std::string::npos)
          << dump_explain(psink);
    }
    auto f_avg = std::make_shared<AggregateExpression>(
        AggregationType::kAvg, ColumnValueExp("a"), /*distinct=*/false);
    f_avg->SetPartialMode(PartialAggMode::kFinal);
    const Schema fin_sc("f", {Column("a", ValueType::kDouble)});
    PipelineContext fctx(nullptr, QueryMemoryGrant{}, 1);
    OocGroupAggSink fsink(part_sc, {}, {Expression(f_avg)}, fin_sc);
    ASSERT_SUCCESS(fsink.Init(&fctx, 1));
    DataChunk pc(part_sc, 1);
    pc.Append(prow);
    ASSERT_SUCCESS(TestConsumeChunk(fsink, &fctx, 0, pc));
    ASSIGN_OR_ASSERT_FAIL(Row, frow, finalize_one(fsink, fctx));
    EXPECT_DOUBLE_EQ(frow[0].AsDouble(), 4.0);
  }

  // 2. Cross-tile INT64 cancellation in K9 SUM(CASE WHEN flag > 0 THEN x ...).
  {
    const Schema sc("t", {Column("flag", ValueType::kInt64),
                          Column("x", ValueType::kInt64)});
    const Schema out_sc("o", {Column("s", ValueType::kInt64)});
    const Expression pred = BinaryExpressionExp(
        ColumnValueExp("flag"), BinaryOperation::kGreaterThan,
        ConstantValueExp(Value(int64_t{0})));
    const Expression expr = CaseExpressionExp(
        {{pred, ColumnValueExp("x")}}, ConstantValueExp(Value(int64_t{0})));
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    OocGroupAggSink sink(
        sc, {}, {AggregateExpressionExp(AggregationType::kSum, expr)}, out_sc);
    auto item = LambProjectionStage::Match(0, expr, sc);
    ASSERT_TRUE(item.has_value());
    std::vector<LambProjectionStage::Item> items{*item};
    sink.BindReduction({0}, {0}, nullptr, items);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk b1(sc, 2);
    b1.Append(Row({Value(int64_t{1}), Value(INT64_MAX)}));
    b1.Append(Row({Value(int64_t{1}), Value(INT64_MAX)}));
    DataChunk b2(sc, 1);
    b2.Append(Row({Value(int64_t{1}), Value(-INT64_MAX)}));

    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, b1));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, b2));
    ASSIGN_OR_ASSERT_FAIL(Row, row, finalize_one(sink, ctx));

    EXPECT_EQ(row[0], Value(INT64_MAX));
    if (StageEvalEnabled()) {
      EXPECT_NE(dump_explain(sink).find("cond_agg_batches=2"),
                std::string::npos)
          << dump_explain(sink);
    }
  }

  // 3. Real SQL E2E covering the full K9 truth table, COUNT(CASE ... ELSE 0)
  //    rejection, COUNTIF, mixed E7b + K9 + COUNT(*), and predicate SQL errors.
  {
    const std::string prefix = "p3b_k9_" + RandomString();
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    const ScopeExit cleanup([&]() { db->DeleteAll(); });
    auto run_sql = [&](TransactionContext& tx,
                       const std::string& sql) -> StatusOr<std::vector<Row>> {
      SqlEngine eng(*db);
      ASSIGN_OR_RETURN(Executor, exec, eng.Prepare(tx, sql));
      std::vector<Row> out;
      Row row;
      RowPosition pos;
      while (exec->Next(&row, &pos)) out.push_back(std::move(row));
      RETURN_IF_FAIL(exec->GetStatus());
      return out;
    };
    auto explain_sql = [&](TransactionContext& tx, const std::string& sql) {
      auto rows = run_sql(tx, "EXPLAIN ANALYZE " + sql);
      EXPECT_TRUE(rows.HasValue()) << rows.GetStatus();
      std::string text;
      if (rows.HasValue()) {
        for (const Row& r : rows.Value()) {
          text += std::string(r[0].AsStringView()) + "\n";
        }
      }
      return text;
    };
    {
      TransactionContext tx = db->BeginContext();
      for (const char* name :
           {"k9_mix", "k9_false", "k9_tnull", "k9_tnull_f", "k9_empty"}) {
        ASSERT_SUCCESS(run_sql(tx, std::string("CREATE TABLE ") + name +
                                       "(flag INT64, x INT64);")
                           .GetStatus());
      }
      auto insert_rows = [&](const char* name,
                             std::initializer_list<Row> rows) {
        ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(tx, name));
        for (const Row& r : rows) {
          ASSERT_SUCCESS(tbl.Insert(tx.txn_, r).GetStatus());
        }
      };
      insert_rows("k9_mix", {Row({Value(int64_t{1}), Value(int64_t{10})}),
                             Row({Value(int64_t{1}), Value(int64_t{20})}),
                             Row({Value(int64_t{1}), Value()}),
                             Row({Value(int64_t{0}), Value(int64_t{100})}),
                             Row({Value(), Value(int64_t{200})})});
      insert_rows("k9_false", {Row({Value(int64_t{0}), Value(int64_t{5})}),
                               Row({Value(), Value(int64_t{6})})});
      insert_rows("k9_tnull", {Row({Value(int64_t{1}), Value()}),
                               Row({Value(int64_t{2}), Value()})});
      insert_rows("k9_tnull_f", {Row({Value(int64_t{1}), Value()}),
                                 Row({Value(int64_t{0}), Value(int64_t{9})})});
      ASSERT_SUCCESS(tx.PreCommit());
    }

    TransactionContext ro = db->BeginReadOnlyContext();
    const std::string q_sum =
        "SELECT SUM(CASE WHEN flag > 0 THEN x ELSE 0 END), "
        "SUM(CASE WHEN flag > 0 THEN x END), "
        "SUM(CASE WHEN flag > 0 THEN 1 ELSE 0 END), "
        "SUM(CASE WHEN flag > 0 THEN 1 END), "
        "SUM(CASE WHEN flag > 0 THEN 7 ELSE 0 END), "
        "COUNT(CASE WHEN flag > 0 THEN 1 END) FROM ";
    const std::string ex_mix = explain_sql(ro, q_sum + "k9_mix;");
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r_mix,
                          run_sql(ro, q_sum + "k9_mix;"));
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r_false,
                          run_sql(ro, q_sum + "k9_false;"));
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r_tnull,
                          run_sql(ro, q_sum + "k9_tnull;"));
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r_tnull_f,
                          run_sql(ro, q_sum + "k9_tnull_f;"));
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r_empty,
                          run_sql(ro, q_sum + "k9_empty;"));

    const std::string q_cnt0 =
        "SELECT COUNT(CASE WHEN flag > 0 THEN 1 ELSE 0 END) FROM k9_mix;";
    const std::string ex_cnt0 = explain_sql(ro, q_cnt0);
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r_cnt0, run_sql(ro, q_cnt0));

    const std::string q_inv =
        "SELECT SUM(CASE WHEN flag > 0 THEN 0 ELSE 1 END), "
        "SUM(CASE WHEN flag IS NULL THEN 1 ELSE 0 END) FROM k9_mix;";
    const std::string ex_inv = explain_sql(ro, q_inv);
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r_inv, run_sql(ro, q_inv));

    const std::string q_cif = "SELECT COUNTIF(flag > 0), COUNT(*) FROM k9_mix;";
    const std::string ex_cif = explain_sql(ro, q_cif);
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r_cif, run_sql(ro, q_cif));
    ASSIGN_OR_ASSERT_FAIL(
        std::vector<Row>, r_cif_empty,
        run_sql(ro, "SELECT COUNTIF(flag > 0) FROM k9_empty;"));

    const std::string q_both =
        "SELECT SUM(2 * x + 3), "
        "SUM(CASE WHEN flag > 0 THEN x ELSE 0 END), "
        "AVG(CASE WHEN flag > 0 THEN x ELSE 0 END), "
        "COUNT(*) FROM k9_mix;";
    const std::string ex_both = explain_sql(ro, q_both);
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r_both, run_sql(ro, q_both));

    const auto err_sum =
        run_sql(ro,
                "SELECT SUM(CASE WHEN DIV(10, flag) > 0 THEN 1 ELSE 0 END) "
                "FROM k9_mix;");
    const auto err_cif =
        run_sql(ro, "SELECT COUNTIF(DIV(10, flag) > 0) FROM k9_mix;");
    EXPECT_SUCCESS(ro.Abort());

    ASSERT_EQ(r_mix.size(), 1U);
    EXPECT_EQ(r_mix[0],
              Row({Value(int64_t{30}), Value(int64_t{30}), Value(int64_t{3}),
                   Value(int64_t{3}), Value(int64_t{21}), Value(int64_t{3})}));
    ASSERT_EQ(r_false.size(), 1U);
    EXPECT_EQ(r_false[0], Row({Value(int64_t{0}), Value(), Value(int64_t{0}),
                               Value(), Value(int64_t{0}), Value(int64_t{0})}));
    ASSERT_EQ(r_tnull.size(), 1U);
    EXPECT_EQ(r_tnull[0],
              Row({Value(), Value(), Value(int64_t{2}), Value(int64_t{2}),
                   Value(int64_t{14}), Value(int64_t{2})}));
    ASSERT_EQ(r_tnull_f.size(), 1U);
    EXPECT_EQ(r_tnull_f[0],
              Row({Value(int64_t{0}), Value(), Value(int64_t{1}),
                   Value(int64_t{1}), Value(int64_t{7}), Value(int64_t{1})}));
    ASSERT_EQ(r_empty.size(), 1U);
    EXPECT_EQ(r_empty[0], Row({Value(), Value(), Value(), Value(), Value(),
                               Value(int64_t{0})}));

    ASSERT_EQ(r_cnt0.size(), 1U);
    EXPECT_EQ(r_cnt0[0][0], Value(int64_t{5}));
    EXPECT_EQ(ex_cnt0.find("cond_agg_batches="), std::string::npos) << ex_cnt0;

    ASSERT_EQ(r_inv.size(), 1U);
    EXPECT_EQ(r_inv[0], Row({Value(int64_t{2}), Value(int64_t{1})}));

    ASSERT_EQ(r_cif.size(), 1U);
    EXPECT_EQ(r_cif[0], Row({Value(int64_t{3}), Value(int64_t{5})}));
    ASSERT_EQ(r_cif_empty.size(), 1U);
    EXPECT_EQ(r_cif_empty[0][0], Value(int64_t{0}));

    // x non-null: {10, 20, 100, 200} -> 2*330 + 3*4 = 672.
    // CASE ELSE 0: {10, 20, NULL, 0, 0} -> sum=30, avg=30/4=7.5.
    ASSERT_EQ(r_both.size(), 1U);
    EXPECT_EQ(r_both[0][0], Value(int64_t{672}));
    EXPECT_EQ(r_both[0][1], Value(int64_t{30}));
    EXPECT_DOUBLE_EQ(r_both[0][2].AsDouble(), 7.5);
    EXPECT_EQ(r_both[0][3], Value(int64_t{5}));

    EXPECT_FALSE(err_sum.HasValue());
    EXPECT_FALSE(err_cif.HasValue());

    if (StageEvalEnabled()) {
      EXPECT_NE(ex_mix.find("cond_agg_batches="), std::string::npos) << ex_mix;
      EXPECT_NE(ex_inv.find("cond_agg_batches="), std::string::npos) << ex_inv;
      EXPECT_NE(ex_cif.find("cond_agg_batches="), std::string::npos) << ex_cif;
      EXPECT_NE(ex_both.find("affine_sum_batches="), std::string::npos)
          << ex_both;
      EXPECT_NE(ex_both.find("cond_agg_batches="), std::string::npos)
          << ex_both;
    }
  }
}

TEST(PipelineP3bTest, OocWindowSkewFailureFailsClosedOnPullRetry) {
  const std::string prefix = "p3b_win_skew_retry_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));

  {
    const Schema in_schema("win_in", {Column("k", ValueType::kInt64),
                                      Column("g", ValueType::kInt64),
                                      Column("pad", ValueType::kVarChar)});
    const Schema out_schema(
        "win_out",
        {Column("k", ValueType::kInt64), Column("g", ValueType::kInt64),
         Column("pad", ValueType::kVarChar), Column("c3", ValueType::kInt64)});
    auto call = std::make_shared<WindowFunctionCallExpression>();
    call->function = "SUM";
    call->args = {FunctionCallExp("LENGTH", {ColumnValueExp("pad")})};
    call->partition_by = {ColumnValueExp("g")};
    call->order_by = {
        WindowOrderTerm{.expression = ColumnValueExp("pad"),
                        .ascending = false},
        WindowOrderTerm{.expression = ColumnValueExp("k"), .ascending = true},
    };
    call->has_frame = true;
    call->frame_unit = WindowFrameUnit::kRows;
    call->frame_start = {.type = WindowFrameBoundType::kOffsetPreceding,
                         .offset = ConstantValueExp(Value(int64_t{2}))};
    call->frame_end = {.type = WindowFrameBoundType::kUnboundedFollowing,
                       .offset = nullptr};
    const std::vector<NamedExpression> outputs{{"c3", call}};

    DataChunk dc(in_schema, 15);
    for (int64_t i = 0; i < 13; ++i) {
      std::string pad(10240, static_cast<char>('a' + (i % 26)));
      dc.Append(Row({Value(i), Value(int64_t{0}), Value(std::move(pad))}));
    }
    for (int64_t i = 0; i < 2; ++i) {
      dc.Append(Row(
          {Value(100 + i), Value(int64_t{1}), Value(std::string(1024, 'z'))}));
    }

    TestKnobsGuard tight_budget(size_t{256} << 10, /*always_spill=*/false);
    TransactionContext ro = db->BeginReadOnlyContext();
    PipelineContext ctx(&ro, QueryMemoryGrant{});
    TileArena in_arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView in_tile;
    ASSERT_SUCCESS(TileViewFromDataChunk(dc, in_arena, &in_tile));
    OocWindowSink sink(in_schema, out_schema, outputs,
                       /*preserve_input_order=*/false,
                       /*spill_capable_plan=*/true,
                       /*plan_memory_budget_bytes=*/size_t{256} << 10);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, in_tile));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(src->Open(&ctx));

    TileArena out_arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView out_tile;
    const StatusOr<bool> first =
        src->NextTile(&ctx, out_arena, &out_tile, kDefaultVectorSize);
    out_arena.Reset();
    const StatusOr<bool> retry =
        src->NextTile(&ctx, out_arena, &out_tile, kDefaultVectorSize);
    EXPECT_SUCCESS(ro.Abort());

    ASSERT_FALSE(first.HasValue());
    EXPECT_EQ(first.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
    ASSERT_FALSE(retry.HasValue());
    EXPECT_EQ(retry.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
  }

  {
    const Schema t1_schema(
        "t1", {Column("k", ValueType::kInt64), Column("g", ValueType::kInt64),
               Column("t", ValueType::kInt64), Column("v", ValueType::kInt64),
               Column("pad", ValueType::kVarChar)});
    TransactionContext w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, t1_schema));
    for (int64_t i = 0; i < 13; ++i) {
      std::string pad(10240, static_cast<char>('a' + (i % 26)));
      ASSERT_SUCCESS(
          tbl.Insert(w.txn_, Row({Value(i), Value(int64_t{0}), Value(i % 3),
                                  Value(i * 10), Value(std::move(pad))}))
              .GetStatus());
    }
    for (int64_t i = 0; i < 12; ++i) {
      std::string pad(10240, static_cast<char>('A' + (i % 26)));
      ASSERT_SUCCESS(tbl.Insert(w.txn_, Row({Value(100 + i), Value(int64_t{1}),
                                             Value(i % 3), Value(i * 10),
                                             Value(std::move(pad))}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }

  auto run_sql = [&](TransactionContext& tx,
                     const std::string& sql) -> StatusOr<std::vector<Row>> {
    ASSIGN_OR_RETURN(QueryResult, res, SqlEngine(*db).Execute(tx, sql));
    std::vector<Row> rows = res.Collect();
    RETURN_IF_FAIL(res.GetStatus());
    return rows;
  };
  const std::string q_w12 =
      "SELECT COUNT(*) FROM ("
      "SELECT k AS c1, "
      "COUNT(v) OVER (PARTITION BY g, t ORDER BY g, k "
      "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS c2, "
      "SUM(LENGTH(pad)) OVER (PARTITION BY g ORDER BY pad DESC, k "
      "ROWS BETWEEN 2 PRECEDING AND UNBOUNDED FOLLOWING) AS c3 "
      "FROM t1);";
  const std::string q_w21 =
      "SELECT COUNT(*) FROM ("
      "SELECT k AS c1, "
      "SUM(LENGTH(pad)) OVER (PARTITION BY g ORDER BY pad DESC, k "
      "ROWS BETWEEN 2 PRECEDING AND UNBOUNDED FOLLOWING) AS c3, "
      "COUNT(v) OVER (PARTITION BY g, t ORDER BY g, k "
      "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS c2 "
      "FROM t1);";
  const std::string q_by_g =
      "SELECT g, COUNT(*) FROM ("
      "SELECT g, k AS c1, "
      "COUNT(v) OVER (PARTITION BY g, t ORDER BY g, k "
      "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS c2, "
      "SUM(LENGTH(pad)) OVER (PARTITION BY g ORDER BY pad DESC, k "
      "ROWS BETWEEN 2 PRECEDING AND UNBOUNDED FOLLOWING) AS c3 "
      "FROM t1) GROUP BY g ORDER BY g;";

  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r12, run_sql(ro, q_w12));
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r21, run_sql(ro, q_w21));
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rbg, run_sql(ro, q_by_g));
    EXPECT_SUCCESS(ro.Abort());

    ASSERT_EQ(r12.size(), 1U);
    EXPECT_EQ(r12[0][0], Value(int64_t{25}));
    ASSERT_EQ(r21.size(), 1U);
    EXPECT_EQ(r21[0][0], Value(int64_t{25}));
    ASSERT_EQ(rbg.size(), 2U);
    EXPECT_EQ(rbg[0], Row({Value(int64_t{0}), Value(int64_t{13})}));
    EXPECT_EQ(rbg[1], Row({Value(int64_t{1}), Value(int64_t{12})}));
  }

  {
    TestKnobsGuard tight_budget(size_t{256} << 10, /*always_spill=*/false);
    TransactionContext ro = db->BeginReadOnlyContext();
    const StatusOr<std::vector<Row>> r12 = run_sql(ro, q_w12);
    const StatusOr<std::vector<Row>> r21 = run_sql(ro, q_w21);
    const StatusOr<std::vector<Row>> rbg = run_sql(ro, q_by_g);
    EXPECT_SUCCESS(ro.Abort());

    ASSERT_FALSE(r12.HasValue());
    EXPECT_EQ(r12.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
    ASSERT_FALSE(r21.HasValue());
    EXPECT_EQ(r21.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
    ASSERT_FALSE(rbg.HasValue());
    EXPECT_EQ(rbg.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
  }
}

TEST(PipelineP3bTest, RetryPullSafetyInMergeAppendMinMaxIndexAndIncSort) {
  class InjectOnceOomSource final : public PipelineSource {
   public:
    InjectOnceOomSource(std::vector<Row> rows, Schema schema,
                        size_t fail_on_call)
        : rows_(std::move(rows)),
          schema_(std::move(schema)),
          fail_on_call_(fail_on_call) {}

    Status Open(PipelineContext*) override {
      pos_ = 0;
      calls_ = 0;
      failed_once_ = false;
      return Status::kSuccess;
    }

    StatusOr<bool> NextTile(PipelineContext*, TileArena& arena, TileView* out,
                            size_t) override {
      out->Reset();
      const size_t call = calls_++;
      if (!failed_once_ && call == fail_on_call_) {
        failed_once_ = true;
        return Status::kMemoryLimitExceeded;
      }
      if (pos_ >= rows_.size()) {
        return false;
      }
      DataChunk dc(schema_, 1);
      dc.Append(rows_[pos_++]);
      RETURN_IF_FAIL(TileViewFromDataChunk(dc, arena, out));
      return true;
    }

    std::string Describe() const override { return "InjectOnceOom"; }

   private:
    std::vector<Row> rows_;
    Schema schema_;
    size_t fail_on_call_{0};
    size_t pos_{0};
    size_t calls_{0};
    bool failed_once_{false};
  };

  // 1. OocMergeAppendSource: kMemoryLimitExceeded during RefillMergeCursor
  //    after popping `best` preserves both staged rows and the pending stream.
  {
    const Schema sc("m", {Column("k", ValueType::kInt64)});
    auto s0 = std::make_shared<InjectOnceOomSource>(
        std::vector<Row>{Row({Value(int64_t{1})}), Row({Value(int64_t{3})}),
                         Row({Value(int64_t{5})})},
        sc, /*fail_on_call=*/1);
    auto s1 = std::make_shared<InjectOnceOomSource>(
        std::vector<Row>{Row({Value(int64_t{2})}), Row({Value(int64_t{4})})},
        sc, /*fail_on_call=*/99);
    OocSortSink::KeySpec ks;
    ks.expression = ColumnValueExp("k");
    ks.ascending = true;
    ks.column_slot = 0;

    OocMergeAppendSource merge({{.source = s0, .operators = {}, .schema = sc},
                                {.source = s1, .operators = {}, .schema = sc}},
                               {ks}, sc, {ValueType::kInt64});
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    ASSERT_SUCCESS(merge.Open(&ctx));
    TileArena arena = MakePipelineWireArena();
    TileView tile;
    bool saw_oom = false;
    std::vector<int64_t> got;
    while (true) {
      arena.Reset();
      tile.Reset();
      auto res = merge.NextTile(&ctx, arena, &tile, 16);
      if (!res.HasValue()) {
        ASSERT_EQ(res.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
        saw_oom = true;
        continue;
      }
      if (!res.Value()) break;
      for (uint32_t i = 0; i < tile.Size(); ++i) {
        got.push_back(tile.RowAt(i)[0].AsInt64());
      }
    }

    EXPECT_TRUE(saw_oom);
    EXPECT_EQ(got, (std::vector<int64_t>{1, 2, 3, 4, 5}));
  }

  // 2. MinMaxIndexSource: kMemoryLimitExceeded on initial PullStreamTile leaves
  //    emitted_ == false so retry produces the exact min/max row.
  {
    const Schema sc("mm", {Column("k", ValueType::kInt64)});
    auto child = std::make_shared<InjectOnceOomSource>(
        std::vector<Row>{Row({Value(int64_t{42})}), Row({Value(int64_t{99})})},
        sc, /*fail_on_call=*/0);
    MinMaxIndexSource mm(child, {}, sc, 0);
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    ASSERT_SUCCESS(mm.Open(&ctx));
    TileArena arena = MakePipelineWireArena();
    TileView tile;

    auto first = mm.NextTile(&ctx, arena, &tile, 8);
    ASSERT_FALSE(first.HasValue());
    EXPECT_EQ(first.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);

    arena.Reset();
    tile.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, retried, mm.NextTile(&ctx, arena, &tile, 8));
    ASSERT_TRUE(retried);
    ASSERT_EQ(tile.Size(), 1U);
    EXPECT_EQ(tile.RowAt(0)[0], Value(int64_t{42}));

    arena.Reset();
    tile.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, done, mm.NextTile(&ctx, arena, &tile, 8));
    EXPECT_FALSE(done);
  }

  // 3. IncrementalSortSource: mid-group kMemoryLimitExceeded after consuming
  //    first_row fails closed on retry instead of silently dropping first_row.
  {
    const Schema sc(
        "is", {Column("p", ValueType::kInt64), Column("s", ValueType::kInt64)});
    auto upstream = std::make_shared<InjectOnceOomSource>(
        std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{30})}),
                         Row({Value(int64_t{1}), Value(int64_t{10})}),
                         Row({Value(int64_t{1}), Value(int64_t{20})})},
        sc, /*fail_on_call=*/1);
    OocSortSink::KeySpec pk;
    pk.expression = ColumnValueExp("p");
    pk.ascending = true;
    pk.column_slot = 0;
    OocSortSink::KeySpec sk;
    sk.expression = ColumnValueExp("s");
    sk.ascending = true;
    sk.column_slot = 1;

    IncrementalSortSource inc(upstream, {}, sc, {pk}, {sk});
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    ASSERT_SUCCESS(inc.Open(&ctx));
    TileArena arena = MakePipelineWireArena();
    TileView tile;

    auto first = inc.NextTile(&ctx, arena, &tile, 8);
    ASSERT_FALSE(first.HasValue());
    EXPECT_EQ(first.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);

    arena.Reset();
    tile.Reset();
    auto retry = inc.NextTile(&ctx, arena, &tile, 8);
    ASSERT_FALSE(retry.HasValue());
    EXPECT_EQ(retry.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
  }
}

TEST(PipelineP3bTest, L12PartitionChainRealSqlWindowAndReduce) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("l12_sql_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  SqlEngine eng(*db);
  {
    auto wctx = db->BeginContext();
    auto exec_ddl = [&](const std::string& stmt) {
      auto r = eng.Execute(wctx, stmt);
      ASSERT_TRUE(r.HasValue()) << stmt << ": " << eng.LastError();
      (void)r.Value().Collect();
      ASSERT_SUCCESS(r.Value().GetStatus()) << stmt;
    };
    exec_ddl("CREATE TABLE t (k INT64, v INT64, s STRING);");
    std::string sql = "INSERT INTO t VALUES ";
    for (int i = 0; i < 200; ++i) {
      if (i > 0) sql += ",";
      if (i % 40 == 0) {
        sql += "(NULL," + std::to_string(i) + ",'n')";
      } else {
        sql += "(" + std::to_string(i % 25) + "," + std::to_string(i * 2 - 50) +
               ",'" + ((i % 2 == 0) ? "A" : "a") + "')";
      }
    }
    sql += ";";
    exec_ddl(sql);
    ASSERT_SUCCESS(wctx.PreCommit());
  }

  auto rctx = db->BeginReadOnlyContext();
  const char* q =
      "SELECT k, SUM(v) AS sv, MAX(rn) AS mrn "
      "FROM (SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn "
      "FROM t) GROUP BY k ORDER BY k NULLS FIRST;";
  auto res = eng.Execute(rctx, q);
  ASSERT_TRUE(res.HasValue()) << eng.LastError();
  const std::vector<Row> rows = res.Value().Collect();
  ASSERT_SUCCESS(res.Value().GetStatus());
  ASSERT_EQ(rows.size(), 26U);
  int64_t total_rows = 0;
  for (const Row& r : rows) total_rows += r[2].value.int_value;
  EXPECT_EQ(total_rows, 200);
  ASSERT_SUCCESS(rctx.Abort());

  auto ectx = db->BeginReadOnlyContext();
  auto eres = eng.Execute(ectx, std::string("EXPLAIN ANALYZE ") + q);
  ASSERT_TRUE(eres.HasValue()) << eng.LastError();
  std::string explain_text;
  for (const Row& r : eres.Value().Collect()) {
    explain_text += r.ToString();
    explain_text += "\n";
  }
  ASSERT_SUCCESS(eres.Value().GetStatus());
  ASSERT_SUCCESS(ectx.Abort());
  EXPECT_NE(explain_text.find("l12_chain=0[0/2](keys=1)"), std::string::npos)
      << explain_text;
  EXPECT_NE(explain_text.find("l12_chain=0[1/2](keys=1)"), std::string::npos)
      << explain_text;
  if (ProcessMemoryBudget::Global().AlwaysSpillEnabled()) {
    EXPECT_NE(explain_text.find("PartitionWiseChain("), std::string::npos)
        << explain_text;
  }
}

TEST(PipelineP3bTest, OocMergeJoinDescAndNullSafeAllKindsAndSpill) {
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const Schema sc(
      "t", {Column("k1", ValueType::kDouble), Column("k2", ValueType::kInt64),
            Column("v", ValueType::kInt64)});
  const Schema combined = sc + sc;
  auto cmp_key = [](const Value& a, const Value& b, bool asc) {
    if (a.IsNull() || b.IsNull()) {
      if (a.IsNull() == b.IsNull()) return 0;
      return (a.IsNull() == asc) ? -1 : 1;
    }
    const int c = CompareForOrderBy(a, b);
    return asc ? c : -c;
  };
  auto run_case = [&](std::vector<Row> left_rows, std::vector<Row> right_rows,
                      const std::vector<slot_t>& cols,
                      const std::vector<bool>& asc,
                      const std::vector<bool>& ns) {
    auto row_lt = [&](const Row& a, const Row& b) {
      for (size_t i = 0; i < cols.size(); ++i) {
        const int c = cmp_key(a[cols[i]], b[cols[i]], asc[i]);
        if (c != 0) return c < 0;
      }
      return false;
    };
    std::stable_sort(left_rows.begin(), left_rows.end(), row_lt);
    std::stable_sort(right_rows.begin(), right_rows.end(), row_lt);

    auto keys_match = [&](const Row& l, const Row& r) {
      for (size_t i = 0; i < cols.size(); ++i) {
        const Value& lv = l[cols[i]];
        const Value& rv = r[cols[i]];
        const auto eq =
            TryEvaluateBinary(ns[i] ? BinaryOperation::kIsNotDistinctFrom
                                    : BinaryOperation::kEquals,
                              lv, rv);
        if (!eq.HasValue() || eq.Value().IsNull() || !eq.Value().Truthy()) {
          return false;
        }
      }
      return true;
    };
    const TestKnobsGuard budget(16ULL << 10, true);
    for (JoinKind jk :
         {JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kRightOuter,
          JoinKind::kFullOuter, JoinKind::kSemi, JoinKind::kAnti}) {
      const bool left_only = (jk == JoinKind::kSemi || jk == JoinKind::kAnti);
      const Schema& out_s = left_only ? sc : combined;
      OocSetOpInputStream ls{
          .source = std::make_shared<RowVectorSource>(left_rows),
          .operators = {},
          .schema = sc};
      OocSetOpInputStream rs{
          .source = std::make_shared<RowVectorSource>(right_rows),
          .operators = {},
          .schema = sc};
      auto msrc = std::make_shared<OocMergeJoinSource>(
          std::move(ls), std::move(rs), cols, cols, jk, 3, 3, nullptr, Schema(),
          out_s, asc, ns);
      PipelineGraph g;
      g.output_schema = out_s;
      g.stages.push_back(PipelineStage{.id = 0,
                                       .name = "Merge",
                                       .source = msrc,
                                       .operators = {},
                                       .sink = nullptr,
                                       .output_binding = nullptr});
      PipelineExecutor exec(nullptr, std::move(g));
      const std::vector<Row> got = DrainExecutor(&exec);
      ASSERT_EQ(exec.GetStatus(), Status::kSuccess)
          << "join_kind=" << static_cast<int>(jk);

      size_t expected_rows = 0;
      std::vector<bool> r_matched(right_rows.size(), false);
      for (const Row& l : left_rows) {
        size_t matches = 0;
        for (size_t ri = 0; ri < right_rows.size(); ++ri) {
          if (keys_match(l, right_rows[ri])) {
            ++matches;
            r_matched[ri] = true;
          }
        }
        if (jk == JoinKind::kInner) {
          expected_rows += matches;
        } else if (jk == JoinKind::kLeftOuter || jk == JoinKind::kFullOuter) {
          expected_rows += std::max<size_t>(1, matches);
        } else if (jk == JoinKind::kRightOuter) {
          expected_rows += matches;
        } else if (jk == JoinKind::kSemi) {
          expected_rows += matches > 0 ? 1 : 0;
        } else if (jk == JoinKind::kAnti) {
          expected_rows += matches == 0 ? 1 : 0;
        }
      }
      if (jk == JoinKind::kRightOuter || jk == JoinKind::kFullOuter) {
        for (bool m : r_matched) {
          if (!m) ++expected_rows;
        }
      }
      EXPECT_EQ(got.size(), expected_rows)
          << "join_kind=" << static_cast<int>(jk);
    }
  };

  std::vector<Row> lrows{
      Row({Value(), Value(int64_t{1}), Value(int64_t{10})}),
      Row({Value(), Value(), Value(int64_t{11})}),
      Row({Value(nan), Value(int64_t{1}), Value(int64_t{12})}),
      Row({Value(-0.0), Value(int64_t{2}), Value(int64_t{13})}),
      Row({Value(2.0), Value(int64_t{1}), Value(int64_t{14})}),
      Row({Value(2.0), Value(), Value(int64_t{15})}),
      Row({Value(5.0), Value(int64_t{3}), Value(int64_t{16})}),
  };
  std::vector<Row> rrows{
      Row({Value(), Value(int64_t{1}), Value(int64_t{20})}),
      Row({Value(), Value(), Value(int64_t{21})}),
      Row({Value(nan), Value(int64_t{1}), Value(int64_t{22})}),
      Row({Value(0.0), Value(int64_t{2}), Value(int64_t{23})}),
      Row({Value(2.0), Value(int64_t{1}), Value(int64_t{24})}),
      Row({Value(2.0), Value(int64_t{4}), Value(int64_t{25})}),
      Row({Value(7.0), Value(int64_t{3}), Value(int64_t{26})}),
  };

  run_case(lrows, rrows, {0}, {false}, {false});
  run_case(lrows, rrows, {0}, {false}, {true});
  run_case(lrows, rrows, {0}, {true}, {true});
  run_case(lrows, rrows, {0, 1}, {false, true}, {true, false});
  run_case(lrows, rrows, {0, 1}, {false, false}, {true, true});
}

TEST(PipelineP3bTest,
     OocMergeSetOpAllKindsIncludingNullNanNegZeroAndMultiTile) {
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const Schema sc(
      "s", {Column("k1", ValueType::kDouble), Column("k2", ValueType::kInt64)});
  auto cmp_key = [](const Value& a, const Value& b, bool asc) {
    if (a.IsNull() || b.IsNull()) {
      if (a.IsNull() == b.IsNull()) return 0;
      return (a.IsNull() == asc) ? -1 : 1;
    }
    const int c = CompareForOrderBy(a, b);
    return asc ? c : -c;
  };
  for (bool asc : {true, false}) {
    const std::vector<Row> s0_raw{
        Row({Value(), Value(int64_t{1})}),
        Row({Value(), Value(int64_t{1})}),
        Row({Value(nan), Value(int64_t{2})}),
        Row({Value(-0.0), Value(int64_t{3})}),
        Row({Value(0.0), Value(int64_t{3})}),
        Row({Value(0.0), Value(int64_t{3})}),
        Row({Value(2.0), Value(int64_t{4})}),
        Row({Value(2.0), Value(int64_t{4})}),
        Row({Value(5.0), Value(int64_t{5})}),
    };
    const std::vector<Row> s1_raw{
        Row({Value(), Value(int64_t{1})}),
        Row({Value(nan), Value(int64_t{2})}),
        Row({Value(nan), Value(int64_t{2})}),
        Row({Value(0.0), Value(int64_t{3})}),
        Row({Value(0.0), Value(int64_t{3})}),
        Row({Value(2.0), Value(int64_t{4})}),
        Row({Value(7.0), Value(int64_t{6})}),
    };
    const std::vector<Row> s2_raw{
        Row({Value(), Value(int64_t{1})}),
        Row({Value(0.0), Value(int64_t{3})}),
        Row({Value(2.0), Value(int64_t{4})}),
    };
    auto sort_rows = [&](std::vector<Row> rows) {
      std::stable_sort(rows.begin(), rows.end(),
                       [&](const Row& a, const Row& b) {
                         const int c0 = cmp_key(a[0], b[0], asc);
                         if (c0 != 0) return c0 < 0;
                         return cmp_key(a[1], b[1], asc) < 0;
                       });
      return rows;
    };
    const std::vector<std::vector<Row>> inputs{
        sort_rows(s0_raw), sort_rows(s1_raw), sort_rows(s2_raw)};
    const std::vector<OocSortSink::KeySpec> keys{
        {.column_slot = 0, .ascending = asc, .nulls_first = asc},
        {.column_slot = 1, .ascending = asc, .nulls_first = asc}};
    // Distinct canonical keys in order:
    // (NULL,1): [2,1,1], (NaN,2): [1,2,0], (0.0,3): [3,2,1],
    // (2.0,4): [2,1,1], (5.0,5): [1,0,0], (7.0,6): [0,1,0].
    for (SetOperationKind op :
         {SetOperationKind::kUnion, SetOperationKind::kIntersect,
          SetOperationKind::kIntersectAll, SetOperationKind::kExcept,
          SetOperationKind::kExceptAll}) {
      std::vector<OocSetOpInputStream> streams;
      for (const auto& rows : inputs) {
        streams.push_back(OocSetOpInputStream{
            .source = std::make_shared<RowVectorSource>(rows),
            .operators = {},
            .schema = sc});
      }
      auto src = std::make_shared<OocMergeAppendSource>(
          std::move(streams), keys, sc, std::vector<ValueType>{}, op);
      PipelineContext ctx(nullptr, QueryMemoryGrant{});
      ASSERT_SUCCESS(src->Open(&ctx));
      TileArena arena = MakePipelineWireArena();
      TileView tile;
      std::vector<Row> got;
      while (true) {
        arena.Reset();
        ASSIGN_OR_ASSERT_FAIL(bool, ok, src->NextTile(&ctx, arena, &tile, 1));
        if (!ok) break;
        for (uint32_t i = 0; i < tile.Size(); ++i) {
          got.push_back(tile.RowAt(i));
        }
      }
      size_t expected = 0;
      switch (op) {
        case SetOperationKind::kUnion:
          expected = 6;
          break;
        case SetOperationKind::kIntersect:
        case SetOperationKind::kIntersectAll:
          // min counts across [s0,s1,s2]: (NULL,1)->1, (0.0,3)->1, (2.0,4)->1
          expected = 3;
          break;
        case SetOperationKind::kExcept:
          // present in s0 and absent from s1,s2: (5.0,5)
          expected = 1;
          break;
        case SetOperationKind::kExceptAll:
          // s0 - (s1+s2): (NaN,2)->0, (5.0,5)->1
          expected = 1;
          break;
        default:
          FAIL();
      }
      EXPECT_EQ(got.size(), expected)
          << "asc=" << asc << " op=" << static_cast<int>(op);
      for (size_t i = 1; i < got.size(); ++i) {
        const int c0 = cmp_key(got[i - 1][0], got[i][0], asc);
        const int c = c0 != 0 ? c0 : cmp_key(got[i - 1][1], got[i][1], asc);
        EXPECT_LE(c, 0);
      }
    }
  }
}

TEST(PipelineP3bTest,
     OocCrossJoinProbeSourceKSingleParallelBroadcastAndErrors) {
  const Schema ls("l", {Column("id", ValueType::kInt64),
                        Column("tag", ValueType::kVarChar)});
  const Schema rs("r", {Column("rv", ValueType::kInt64),
                        Column("rs", ValueType::kVarChar)});
  const Schema out_s(
      "o",
      {Column("id", ValueType::kInt64), Column("tag", ValueType::kVarChar),
       Column("rv", ValueType::kInt64), Column("rs", ValueType::kVarChar)});

  auto run_case = [&](std::vector<Row> left_rows, std::vector<Row> right_rows,
                      Expression residual) -> StatusOr<std::vector<Row>> {
    auto cross_ctx = std::make_shared<OocCrossJoinContext>();
    cross_ctx->kind = JoinKind::kSingle;
    cross_ctx->left_width = 2;
    cross_ctx->right_width = 2;
    cross_ctx->left_schema = ls;
    cross_ctx->right_schema = rs;
    cross_ctx->combined_schema = out_s;
    cross_ctx->output_schema = out_s;
    cross_ctx->residual = std::move(residual);
    PipelineContext pctx(nullptr, QueryMemoryGrant{}, 4);
    auto rsrc = std::make_shared<RowVectorSource>(std::move(right_rows));
    auto lsrc = std::make_shared<RowVectorSource>(std::move(left_rows));
    OocCrossJoinBuildSink build(cross_ctx);
    RETURN_IF_FAIL(build.Init(&pctx, 1));
    RETURN_IF_FAIL(rsrc->Open(&pctx));
    TileArena ba = MakePipelineWireArena();
    TileView bt;
    while (true) {
      ASSIGN_OR_RETURN(bool, got, rsrc->NextTile(&pctx, ba, &bt, 64));
      if (!got) break;
      RETURN_IF_FAIL(build.ConsumeTile(&pctx, 0, bt));
    }
    ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, bdone,
                     build.Finalize(&pctx));
    (void)bdone;
    OocCrossJoinProbeSource probe(
        cross_ctx,
        OocSetOpInputStream{.source = lsrc, .operators = {}, .schema = ls});
    if (!probe.SupportsParallelPull()) {
      return StatusError(StatusCode::kRuntimeError,
                         "expected kSingle parallel pull");
    }
    RETURN_IF_FAIL(probe.OpenParallel(&pctx, 4));
    std::vector<Row> actual;
    std::mutex mu;
    std::vector<Status> statuses(4, Status::kSuccess);
    RunParallelTasks(4, [&](size_t wid) {
      while (true) {
        TileArena a = MakePipelineWireArena();
        TileView t;
        auto got = probe.NextTileParallel(&pctx, wid, a, &t, 16);
        if (!got.HasValue()) {
          statuses[wid] = got.GetStatus();
          return;
        }
        if (!got.Value()) break;
        std::scoped_lock lk(mu);
        for (uint32_t r = 0; r < t.Size(); ++r) {
          actual.push_back(t.RowAt(r));
        }
      }
    });
    for (const Status& st : statuses) {
      RETURN_IF_FAIL(st);
    }
    std::ranges::sort(actual, [](const Row& a, const Row& b) {
      return a[0].AsInt64() < b[0].AsInt64();
    });
    return actual;
  };

  std::vector<Row> left_rows;
  for (int64_t i = 0; i < 64; ++i) {
    left_rows.push_back(Row({Value(i), Value("L" + std::to_string(i % 5))}));
  }

  // 1. Empty right: emits left + NULL right columns via zero-copy broadcast.
  ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r0, run_case(left_rows, {}, nullptr));
  ASSERT_EQ(r0.size(), 64U);
  for (size_t i = 0; i < 64; ++i) {
    EXPECT_EQ(r0[i][0].AsInt64(), static_cast<int64_t>(i));
    EXPECT_TRUE(r0[i][2].IsNull());
    EXPECT_TRUE(r0[i][3].IsNull());
  }

  // 2. Single right row with one NULL cell and >12B string: broadcasts.
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, r1,
      run_case(
          left_rows,
          {Row({Value(int64_t{42}), Value("probe_broadcast_string_over_12b")})},
          nullptr));
  ASSERT_EQ(r1.size(), 64U);
  for (size_t i = 0; i < 64; ++i) {
    EXPECT_EQ(r1[i][0].AsInt64(), static_cast<int64_t>(i));
    EXPECT_EQ(r1[i][2].AsInt64(), 42);
    EXPECT_EQ(r1[i][3].AsStringView(), "probe_broadcast_string_over_12b");
  }

  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, r1_null,
      run_case(left_rows, {Row({Value(int64_t{42}), Value()})}, nullptr));
  ASSERT_EQ(r1_null.size(), 64U);
  for (size_t i = 0; i < 64; ++i) {
    EXPECT_EQ(r1_null[i][0].AsInt64(), static_cast<int64_t>(i));
    EXPECT_EQ(r1_null[i][2].AsInt64(), 42);
    EXPECT_TRUE(r1_null[i][3].IsNull());
  }

  // 3. Two right rows: errors on non-empty left, returns empty on empty left.
  const auto r2_err = run_case(left_rows,
                               {Row({Value(int64_t{1}), Value("a")}),
                                Row({Value(int64_t{2}), Value("b")})},
                               nullptr);
  EXPECT_FALSE(r2_err.HasValue());
  EXPECT_EQ(r2_err.GetStatus().GetCode(), StatusCode::kInvalidArgument);

  ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r2_empty,
                        run_case({},
                                 {Row({Value(int64_t{1}), Value("a")}),
                                  Row({Value(int64_t{2}), Value("b")})},
                                 nullptr));
  EXPECT_TRUE(r2_empty.empty());

  // 4. Residual kSingle: 0/1 matches OK, 2 matches errors.
  auto eq_pred = BinaryExpressionExp(
      ColumnValueExp("id"), BinaryOperation::kEquals, ColumnValueExp("rv"));
  ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r_pred_ok,
                        run_case({Row({Value(int64_t{1}), Value("a")}),
                                  Row({Value(int64_t{2}), Value("b")})},
                                 {Row({Value(int64_t{1}), Value("x")}),
                                  Row({Value(int64_t{9}), Value("y")})},
                                 eq_pred));
  ASSERT_EQ(r_pred_ok.size(), 2U);
  EXPECT_EQ(r_pred_ok[0][2].AsInt64(), 1);
  EXPECT_TRUE(r_pred_ok[1][2].IsNull());

  const auto r_pred_dup = run_case({Row({Value(int64_t{1}), Value("a")})},
                                   {Row({Value(int64_t{1}), Value("x")}),
                                    Row({Value(int64_t{1}), Value("y")})},
                                   eq_pred);
  EXPECT_FALSE(r_pred_dup.HasValue());
  EXPECT_EQ(r_pred_dup.GetStatus().GetCode(), StatusCode::kInvalidArgument);
}

TEST(PipelineP3bTest, OocLazyCrossJoinSourceKSingleBroadcastParallelAndSerial) {
  const Schema ls("l", {Column("id", ValueType::kInt64),
                        Column("tag", ValueType::kVarChar)});
  const Schema rs("r", {Column("rv", ValueType::kInt64),
                        Column("rs", ValueType::kVarChar)});
  const Schema out_s(
      "o",
      {Column("id", ValueType::kInt64), Column("tag", ValueType::kVarChar),
       Column("rv", ValueType::kInt64), Column("rs", ValueType::kVarChar)});

  auto run_case = [&](std::vector<Row> left_rows, std::vector<Row> right_rows,
                      bool parallel) -> StatusOr<std::vector<Row>> {
    auto cross_ctx = std::make_shared<OocCrossJoinContext>();
    cross_ctx->kind = JoinKind::kSingle;
    cross_ctx->left_width = 2;
    cross_ctx->right_width = 2;
    cross_ctx->left_schema = ls;
    cross_ctx->right_schema = rs;
    cross_ctx->combined_schema = out_s;
    cross_ctx->output_schema = out_s;
    PipelineContext pctx(nullptr, QueryMemoryGrant{}, 4);
    auto lsrc = std::make_shared<RowVectorSource>(std::move(left_rows));
    auto rsrc = std::make_shared<RowVectorSource>(std::move(right_rows));
    OocLazyCrossJoinSource join(
        cross_ctx,
        OocSetOpInputStream{.source = lsrc, .operators = {}, .schema = ls},
        OocSetOpInputStream{.source = rsrc, .operators = {}, .schema = rs});
    std::vector<Row> actual;
    if (parallel) {
      if (!join.SupportsParallelPull()) {
        return StatusError(StatusCode::kRuntimeError,
                           "expected lazy kSingle parallel pull");
      }
      RETURN_IF_FAIL(join.OpenParallel(&pctx, 4));
      std::mutex mu;
      std::vector<Status> statuses(4, Status::kSuccess);
      RunParallelTasks(4, [&](size_t wid) {
        while (true) {
          TileArena a = MakePipelineWireArena();
          TileView t;
          auto got = join.NextTileParallel(&pctx, wid, a, &t, 16);
          if (!got.HasValue()) {
            statuses[wid] = got.GetStatus();
            return;
          }
          if (!got.Value()) break;
          std::scoped_lock lk(mu);
          for (uint32_t r = 0; r < t.Size(); ++r) {
            actual.push_back(t.RowAt(r));
          }
        }
      });
      for (const Status& st : statuses) {
        RETURN_IF_FAIL(st);
      }
    } else {
      RETURN_IF_FAIL(join.Open(&pctx));
      while (true) {
        TileArena a = MakePipelineWireArena();
        TileView t;
        ASSIGN_OR_RETURN(bool, got, join.NextTile(&pctx, a, &t, 16));
        if (!got) break;
        for (uint32_t r = 0; r < t.Size(); ++r) {
          actual.push_back(t.RowAt(r));
        }
      }
    }
    std::ranges::sort(actual, [](const Row& a, const Row& b) {
      return a[0].AsInt64() < b[0].AsInt64();
    });
    return actual;
  };

  std::vector<Row> left_rows;
  for (int64_t i = 0; i < 64; ++i) {
    left_rows.push_back(Row({Value(i), Value("L" + std::to_string(i % 5))}));
  }

  for (const bool parallel : {false, true}) {
    SCOPED_TRACE(parallel);
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r0,
                          run_case(left_rows, {}, parallel));
    ASSERT_EQ(r0.size(), 64U);
    for (size_t i = 0; i < 64; ++i) {
      EXPECT_EQ(r0[i][0].AsInt64(), static_cast<int64_t>(i));
      EXPECT_TRUE(r0[i][2].IsNull());
      EXPECT_TRUE(r0[i][3].IsNull());
    }

    ASSIGN_OR_ASSERT_FAIL(
        std::vector<Row>, r1,
        run_case(left_rows,
                 {Row({Value(int64_t{42}),
                       Value("scalar_broadcast_value_over_12b")})},
                 parallel));
    ASSERT_EQ(r1.size(), 64U);
    for (size_t i = 0; i < 64; ++i) {
      EXPECT_EQ(r1[i][0].AsInt64(), static_cast<int64_t>(i));
      EXPECT_EQ(r1[i][2].AsInt64(), 42);
      EXPECT_EQ(r1[i][3].AsStringView(), "scalar_broadcast_value_over_12b");
    }

    ASSIGN_OR_ASSERT_FAIL(
        std::vector<Row>, r1_null,
        run_case(left_rows, {Row({Value(int64_t{7}), Value()})}, parallel));
    ASSERT_EQ(r1_null.size(), 64U);
    for (size_t i = 0; i < 64; ++i) {
      EXPECT_EQ(r1_null[i][2].AsInt64(), 7);
      EXPECT_TRUE(r1_null[i][3].IsNull());
    }

    const auto r2_err = run_case(left_rows,
                                 {Row({Value(int64_t{1}), Value("a")}),
                                  Row({Value(int64_t{2}), Value("b")})},
                                 parallel);
    EXPECT_FALSE(r2_err.HasValue());
    EXPECT_EQ(r2_err.GetStatus().GetCode(), StatusCode::kInvalidArgument);

    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r2_empty,
                          run_case({},
                                   {Row({Value(int64_t{1}), Value("a")}),
                                    Row({Value(int64_t{2}), Value("b")})},
                                   parallel));
    EXPECT_TRUE(r2_empty.empty());
  }

  // kNullRowIndex selection entries (including phys_rows == 0) must still
  // broadcast the non-null right row instead of nulling it out.
  {
    class NullSelSource final : public PipelineSource {
     public:
      explicit NullSelSource(Schema s) : schema_(std::move(s)) {}
      Status Open(PipelineContext*) override {
        step_ = 0;
        return Status::kSuccess;
      }
      StatusOr<bool> NextTile(PipelineContext*, TileArena& arena, TileView* out,
                              size_t) override {
        if (step_ == 0) {
          ++step_;
          TileBuilder b;
          b.Reset(arena, schema_, 0, false, true);
          RETURN_IF_FAIL(b.Finish(out));
          ASSIGN_OR_RETURN(uint32_t*, sel,
                           arena.AllocTypedPadded<uint32_t>(2, false));
          sel[0] = kNullRowIndex;
          sel[1] = kNullRowIndex;
          out->SetSelection(sel, 2);
          return true;
        }
        if (step_ == 1) {
          ++step_;
          TileBuilder b;
          b.Reset(arena, schema_, 2, false, true);
          RETURN_IF_FAIL(b.AppendRow(Row({Value(int64_t{10}), Value("ten")})));
          RETURN_IF_FAIL(
              b.AppendRow(Row({Value(int64_t{20}), Value("twenty")})));
          RETURN_IF_FAIL(b.Finish(out));
          ASSIGN_OR_RETURN(uint32_t*, sel,
                           arena.AllocTypedPadded<uint32_t>(3, false));
          sel[0] = 0;
          sel[1] = kNullRowIndex;
          sel[2] = 1;
          out->SetSelection(sel, 3);
          return true;
        }
        return false;
      }
      std::string Describe() const override { return "NullSelSource"; }

     private:
      Schema schema_;
      int step_{0};
    };

    auto cross_ctx = std::make_shared<OocCrossJoinContext>();
    cross_ctx->kind = JoinKind::kSingle;
    cross_ctx->left_width = 2;
    cross_ctx->right_width = 2;
    cross_ctx->left_schema = ls;
    cross_ctx->right_schema = rs;
    cross_ctx->combined_schema = out_s;
    cross_ctx->output_schema = out_s;
    PipelineContext pctx(nullptr, QueryMemoryGrant{}, 1);
    OocLazyCrossJoinSource join(
        cross_ctx,
        OocSetOpInputStream{.source = std::make_shared<NullSelSource>(ls),
                            .operators = {},
                            .schema = ls},
        OocSetOpInputStream{
            .source = std::make_shared<RowVectorSource>(std::vector<Row>{
                Row({Value(int64_t{99}),
                     Value("scalar_broadcast_value_over_12b")})}),
            .operators = {},
            .schema = rs});

    ASSERT_SUCCESS(join.Open(&pctx));
    std::vector<Row> rows;
    while (true) {
      TileArena a = MakePipelineWireArena();
      TileView t;
      ASSIGN_OR_ASSERT_FAIL(bool, got, join.NextTile(&pctx, a, &t, 16));
      if (!got) break;
      for (uint32_t r = 0; r < t.Size(); ++r) rows.push_back(t.RowAt(r));
    }

    ASSERT_EQ(rows.size(), 5U);
    EXPECT_TRUE(rows[0][0].IsNull() && rows[1][0].IsNull());
    EXPECT_EQ(rows[2][0].AsInt64(), 10);
    EXPECT_TRUE(rows[3][0].IsNull());
    EXPECT_EQ(rows[4][0].AsInt64(), 20);
    for (const Row& row : rows) {
      EXPECT_EQ(row[2].AsInt64(), 99);
      EXPECT_EQ(row[3].AsStringView(), "scalar_broadcast_value_over_12b");
    }
  }

  // Tight grant fails EnsureSingleBroadcastRight with kMemoryLimitExceeded.
  {
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, tight_grant,
                          QueryMemoryCoordinator::Global().AcquireGrant(64, 0));
    auto cross_ctx = std::make_shared<OocCrossJoinContext>();
    cross_ctx->kind = JoinKind::kSingle;
    cross_ctx->left_width = 2;
    cross_ctx->right_width = 2;
    cross_ctx->left_schema = ls;
    cross_ctx->right_schema = rs;
    cross_ctx->combined_schema = out_s;
    cross_ctx->output_schema = out_s;
    PipelineContext pctx(nullptr, std::move(tight_grant), 1);
    OocLazyCrossJoinSource join(
        cross_ctx,
        OocSetOpInputStream{
            .source = std::make_shared<RowVectorSource>(
                std::vector<Row>{Row({Value(int64_t{1}), Value("a")})}),
            .operators = {},
            .schema = ls},
        OocSetOpInputStream{
            .source = std::make_shared<RowVectorSource>(std::vector<Row>{
                Row({Value(int64_t{1}), Value(std::string(256, 'x'))})}),
            .operators = {},
            .schema = rs});

    ASSERT_SUCCESS(join.Open(&pctx));
    TileArena a = MakePipelineWireArena();
    TileView t;
    const auto got = join.NextTile(&pctx, a, &t, 16);

    EXPECT_FALSE(got.HasValue());
    EXPECT_EQ(got.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
  }

  // AlwaysSpill() toggled true mid-query after Open() stays on the latched
  // broadcast path instead of stranding EOF and emitting NULL right columns.
  {
    auto& mb = ProcessMemoryBudget::Global();
    ScopeExit restore([&]() { mb.SetTestAlwaysSpill(false); });
    mb.SetTestAlwaysSpill(false);
    auto cross_ctx = std::make_shared<OocCrossJoinContext>();
    cross_ctx->kind = JoinKind::kSingle;
    cross_ctx->left_width = 2;
    cross_ctx->right_width = 2;
    cross_ctx->left_schema = ls;
    cross_ctx->right_schema = rs;
    cross_ctx->combined_schema = out_s;
    cross_ctx->output_schema = out_s;
    PipelineContext pctx(nullptr, QueryMemoryGrant{}, 1);
    OocLazyCrossJoinSource join(
        cross_ctx,
        OocSetOpInputStream{
            .source = std::make_shared<RowVectorSource>(
                std::vector<Row>{Row({Value(int64_t{1}), Value("a")}),
                                 Row({Value(int64_t{2}), Value("b")})}),
            .operators = {},
            .schema = ls},
        OocSetOpInputStream{
            .source = std::make_shared<RowVectorSource>(std::vector<Row>{
                Row({Value(int64_t{55}),
                     Value("scalar_broadcast_value_over_12b")})}),
            .operators = {},
            .schema = rs});

    ASSERT_SUCCESS(join.Open(&pctx));
    std::vector<Row> rows;
    for (int step = 0;; ++step) {
      if (step == 1) mb.SetTestAlwaysSpill(true);
      TileArena a = MakePipelineWireArena();
      TileView t;
      ASSIGN_OR_ASSERT_FAIL(bool, got, join.NextTile(&pctx, a, &t, 1));
      if (!got) break;
      ASSERT_EQ(t.Size(), 1U);
      rows.push_back(t.RowAt(0));
    }

    ASSERT_EQ(rows.size(), 2U);
    for (const Row& row : rows) {
      EXPECT_EQ(row[2].AsInt64(), 55);
      EXPECT_EQ(row[3].AsStringView(), "scalar_broadcast_value_over_12b");
    }

    // AlwaysSpill() true at Open() uses the legacy path and still matches.
    OocLazyCrossJoinSource join_spill(
        cross_ctx,
        OocSetOpInputStream{
            .source = std::make_shared<RowVectorSource>(
                std::vector<Row>{Row({Value(int64_t{1}), Value("a")}),
                                 Row({Value(int64_t{2}), Value("b")})}),
            .operators = {},
            .schema = ls},
        OocSetOpInputStream{
            .source = std::make_shared<RowVectorSource>(std::vector<Row>{
                Row({Value(int64_t{55}),
                     Value("scalar_broadcast_value_over_12b")})}),
            .operators = {},
            .schema = rs});
    ASSERT_SUCCESS(join_spill.Open(&pctx));
    rows.clear();
    while (true) {
      TileArena a = MakePipelineWireArena();
      TileView t;
      ASSIGN_OR_ASSERT_FAIL(bool, got, join_spill.NextTile(&pctx, a, &t, 1));
      if (!got) break;
      ASSERT_EQ(t.Size(), 1U);
      rows.push_back(t.RowAt(0));
    }

    ASSERT_EQ(rows.size(), 2U);
    for (const Row& row : rows) {
      EXPECT_EQ(row[2].AsInt64(), 55);
      EXPECT_EQ(row[3].AsStringView(), "scalar_broadcast_value_over_12b");
    }
  }
}

TEST(PipelineP3bTest, L1aSealedEquiInnerBuildSideFlipExactSemantics) {
  const Schema ls(
      "l", {Column("k", ValueType::kInt64), Column("lv", ValueType::kInt64)});
  const Schema rs(
      "r", {Column("k", ValueType::kInt64), Column("rv", ValueType::kInt64)});
  const Schema out_s = ls + rs;
  std::vector<Row> left_rows;
  left_rows.reserve(300);
  for (int64_t i = 0; i < 296; ++i) {
    left_rows.push_back(Row({Value(i / 2), Value(i)}));
  }
  left_rows.push_back(Row({Value(), Value(int64_t{999})}));
  left_rows.push_back(Row({Value(), Value(int64_t{998})}));
  left_rows.push_back(Row({Value(int64_t{5}), Value(int64_t{5000})}));
  left_rows.push_back(Row({Value(int64_t{5}), Value(int64_t{5001})}));
  std::vector<Row> right_rows;
  right_rows.reserve(20);
  for (int64_t i = 0; i < 18; ++i) {
    right_rows.push_back(Row({Value(i % 9), Value(i * 10)}));
  }
  right_rows.push_back(Row({Value(), Value(int64_t{-1})}));
  right_rows.push_back(Row({Value(int64_t{5}), Value(int64_t{777})}));

  std::vector<Row> expected;
  for (const auto& l : left_rows) {
    if (l[0].IsNull()) continue;
    for (const auto& r : right_rows) {
      if (r[0].IsNull()) continue;
      if (l[0].AsInt64() == r[0].AsInt64()) {
        expected.push_back(Row({l[0], l[1], r[1]}));
      }
    }
  }
  auto by_cols = [](const Row& a, const Row& b) {
    if (a[0].AsInt64() != b[0].AsInt64())
      return a[0].AsInt64() < b[0].AsInt64();
    if (a[1].AsInt64() != b[1].AsInt64())
      return a[1].AsInt64() < b[1].AsInt64();
    return a[2].AsInt64() < b[2].AsInt64();
  };
  std::sort(expected.begin(), expected.end(), by_cols);

  auto left_done = std::make_shared<DeferredPipelineSource>("LeftSealed");
  auto right_done = std::make_shared<DeferredPipelineSource>("RightSealed");
  OocHashJoinSpec spec;
  spec.left_schema = ls;
  spec.right_schema = rs;
  spec.left_cols = {0};
  spec.right_cols = {0};
  spec.kind = JoinKind::kInner;
  spec.build_left = true;
  spec.allow_build_side_flip = true;
  spec.dynamic_filter = true;
  auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
  auto build_sink = std::make_shared<OocHashBuildSink>(jctx, "BuildLeft");
  auto probe_src = std::make_shared<OocAdaptiveHashProbeSource>(
      jctx, right_done, std::vector<std::shared_ptr<PipelineOperator>>{},
      "HashJoin");
  ASSERT_TRUE(probe_src->BindOutputColumns({0, 1, 3}, 4));

  PipelineGraph g;
  g.output_schema = Schema(
      "out", {Column("k", ValueType::kInt64), Column("lv", ValueType::kInt64),
              Column("rv", ValueType::kInt64)});
  g.requested_dop = 1;
  g.stages.push_back(
      PipelineStage{.id = 0,
                    .name = "SealLeft",
                    .source = std::make_shared<RowVectorSource>(left_rows),
                    .operators = {},
                    .sink = std::make_shared<OocDistinctSink>(
                        ls, std::vector<slot_t>{}, "DistinctLeft"),
                    .output_binding = left_done});
  g.stages.push_back(
      PipelineStage{.id = 1,
                    .name = "SealRight",
                    .source = std::make_shared<RowVectorSource>(right_rows),
                    .operators = {},
                    .sink = std::make_shared<OocDistinctSink>(
                        rs, std::vector<slot_t>{}, "DistinctRight"),
                    .output_binding = right_done});
  g.stages.push_back(PipelineStage{.id = 2,
                                   .name = "Build",
                                   .source = left_done,
                                   .operators = {},
                                   .sink = build_sink,
                                   .output_binding = nullptr});
  g.stages.push_back(PipelineStage{.id = 3,
                                   .name = "Probe",
                                   .source = probe_src,
                                   .operators = {},
                                   .sink = nullptr,
                                   .output_binding = nullptr});

  PipelineExecutor exec(nullptr, std::move(g));
  std::vector<Row> actual = DrainExecutor(&exec);
  std::sort(actual.begin(), actual.end(), by_cols);

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  EXPECT_EQ(actual, expected);
  EXPECT_FALSE(jctx->spec.build_left);
  EXPECT_FALSE(jctx->spec.bypass_optional_rf);
  const auto metrics = exec.Metrics();
  EXPECT_GE(metrics.l1a_plan_generation, 2U);
  const bool saw_flip =
      std::ranges::any_of(metrics.l1a_records, [](const L1aReoptRecord& r) {
        return r.action == "flip_build_side" && r.decision == "adopted";
      });
  EXPECT_TRUE(saw_flip);
  const std::string exp = exec.ExplainPipeline();
  EXPECT_NE(exp.find("plan_version=2"), std::string::npos) << exp;
  EXPECT_NE(exp.find("l1a_reopt[gen=2]"), std::string::npos) << exp;
}

TEST(PipelineP3bTest, L1aCostInequalityRejectsTinySkew) {
  const Schema ls("l", {Column("k", ValueType::kInt64),
                        Column("pad", ValueType::kVarChar)});
  const Schema rs("r", {Column("k", ValueType::kInt64),
                        Column("pad", ValueType::kVarChar)});
  std::vector<Row> left_rows;
  for (int64_t i = 0; i < 10; ++i) {
    left_rows.push_back(Row({Value(i), Value(std::string(600, 'l'))}));
  }
  std::vector<Row> right_rows;
  for (int64_t i = 0; i < 5; ++i) {
    right_rows.push_back(Row({Value(i), Value(std::string(100, 'r'))}));
  }
  auto left_done = std::make_shared<DeferredPipelineSource>("LeftSealed");
  auto right_done = std::make_shared<DeferredPipelineSource>("RightSealed");
  OocHashJoinSpec spec;
  spec.left_schema = ls;
  spec.right_schema = rs;
  spec.left_cols = {0};
  spec.right_cols = {0};
  spec.kind = JoinKind::kInner;
  spec.build_left = true;
  spec.allow_build_side_flip = true;
  auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
  auto build_sink = std::make_shared<OocHashBuildSink>(jctx, "BuildLeft");
  auto probe_src = std::make_shared<OocAdaptiveHashProbeSource>(
      jctx, right_done, std::vector<std::shared_ptr<PipelineOperator>>{},
      "HashJoin");

  PipelineGraph g;
  g.output_schema = ls + rs;
  g.requested_dop = 1;
  g.stages.push_back(
      PipelineStage{.id = 0,
                    .name = "SealLeft",
                    .source = std::make_shared<RowVectorSource>(left_rows),
                    .operators = {},
                    .sink = std::make_shared<OocDistinctSink>(
                        ls, std::vector<slot_t>{}, "DistinctLeft"),
                    .output_binding = left_done});
  g.stages.push_back(
      PipelineStage{.id = 1,
                    .name = "SealRight",
                    .source = std::make_shared<RowVectorSource>(right_rows),
                    .operators = {},
                    .sink = std::make_shared<OocDistinctSink>(
                        rs, std::vector<slot_t>{}, "DistinctRight"),
                    .output_binding = right_done});
  g.stages.push_back(PipelineStage{.id = 2,
                                   .name = "Build",
                                   .source = left_done,
                                   .operators = {},
                                   .sink = build_sink,
                                   .output_binding = nullptr});
  g.stages.push_back(PipelineStage{.id = 3,
                                   .name = "Probe",
                                   .source = probe_src,
                                   .operators = {},
                                   .sink = nullptr,
                                   .output_binding = nullptr});

  PipelineExecutor exec(nullptr, std::move(g));
  const std::vector<Row> actual = DrainExecutor(&exec);

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  EXPECT_EQ(actual.size(), 5U);
  EXPECT_TRUE(jctx->spec.build_left);
  const auto metrics = exec.Metrics();
  EXPECT_EQ(metrics.l1a_plan_generation, 1U);
  const bool saw_reject =
      std::ranges::any_of(metrics.l1a_records, [](const L1aReoptRecord& r) {
        return r.action == "flip_build_side" && r.decision == "rejected" &&
               r.reason == "cost_ineq";
      });
  EXPECT_TRUE(saw_reject);
}

TEST(PipelineP3bTest, L1aCardinalityMismatchAdjustsBudgetAndPartitions) {
  const Schema ls("l", {Column("k", ValueType::kInt64),
                        Column("pad", ValueType::kVarChar)});
  const Schema rs(
      "r", {Column("k", ValueType::kInt64), Column("rv", ValueType::kInt64)});
  std::vector<Row> left_rows;
  left_rows.reserve(2000);
  for (int64_t i = 0; i < 2000; ++i) {
    left_rows.push_back(Row({Value(i), Value(std::string(240, 'p'))}));
  }
  std::vector<Row> right_rows;
  for (int64_t i = 0; i < 10; ++i) {
    right_rows.push_back(Row({Value(i * 100), Value(i)}));
  }
  auto left_done = std::make_shared<DeferredPipelineSource>("LeftSealed");
  OocHashJoinSpec spec;
  spec.left_schema = ls;
  spec.right_schema = rs;
  spec.left_cols = {0};
  spec.right_cols = {0};
  spec.kind = JoinKind::kLeftOuter;
  spec.build_left = true;
  auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
  auto build_sink = std::make_shared<OocHashBuildSink>(jctx, "BuildLeft");
  auto probe_src = std::make_shared<OocAdaptiveHashProbeSource>(
      jctx, std::make_shared<RowVectorSource>(right_rows),
      std::vector<std::shared_ptr<PipelineOperator>>{}, "HashJoin");

  PipelineGraph g;
  g.output_schema = ls + rs;
  g.requested_dop = 4;
  g.stages.push_back(
      PipelineStage{.id = 0,
                    .name = "SealLeft",
                    .source = std::make_shared<RowVectorSource>(left_rows),
                    .operators = {},
                    .sink = std::make_shared<OocDistinctSink>(
                        ls, std::vector<slot_t>{}, "DistinctLeft"),
                    .output_binding = left_done});
  g.stages.push_back(PipelineStage{.id = 1,
                                   .name = "Build",
                                   .source = left_done,
                                   .operators = {},
                                   .sink = build_sink,
                                   .output_binding = nullptr,
                                   .estimated_input_rows = 10});
  g.stages.push_back(PipelineStage{.id = 2,
                                   .name = "Probe",
                                   .source = probe_src,
                                   .operators = {},
                                   .sink = nullptr,
                                   .output_binding = nullptr});

  ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
  mb.ResetForTest(16ULL << 20, 16ULL << 20, 16ULL << 20, false);
  const ScopeExit mb_guard([&mb] { mb.ResetForTest(0); });
  QueryMemoryCoordinator coord(&mb);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(1024ULL << 10, 256ULL << 10));
  PipelineRunner runner(nullptr, std::move(g), std::move(grant));
  std::vector<Row> actual;
  while (true) {
    TileView tile;
    if (runner.NextTile(&tile) == 0) break;
    for (size_t i = 0; i < tile.Size(); ++i) {
      actual.push_back(tile.RowAt(i));
    }
  }

  ASSERT_EQ(runner.GetStatus(), Status::kSuccess);
  EXPECT_EQ(actual.size(), 2000U);
  EXPECT_FALSE(jctx->spec.allow_build_side_flip);
  EXPECT_GE(jctx->spec.partition_count_hint, 8U);
  const auto metrics = runner.Metrics();
  EXPECT_GE(metrics.l1a_plan_generation, 2U);
  const bool saw_resize =
      std::ranges::any_of(metrics.l1a_records, [](const L1aReoptRecord& r) {
        return r.action == "resize_stage" && r.decision == "adopted" &&
               r.reason == "card_under_est";
      });
  EXPECT_TRUE(saw_resize);
}

TEST(PipelineP3bTest, L1aSqlEndToEndSkewQueryRecordsReopt) {
  const std::string db_name = "p5_l1a_sql_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit db_cleanup([&db] { db->DeleteAll(); });
  SqlEngine eng(*db);
  auto run = [&](const std::string& sql) {
    TransactionContext tx = db->BeginContext();
    auto exec_or = eng.Prepare(tx, sql);
    ASSERT_TRUE(exec_or.HasValue()) << sql << ": " << exec_or.GetStatus();
    (void)DrainExecutor(exec_or.Value().get());
    ASSERT_EQ(exec_or.Value()->GetStatus(), Status::kSuccess) << sql;
    ASSERT_EQ(tx.PreCommit(), Status::kSuccess) << sql;
  };
  run("CREATE TABLE l1_a (id INT64 PRIMARY KEY, k INT64 NOT NULL, "
      "k1 INT64 NOT NULL, k2 INT64 NOT NULL, v INT64 NOT NULL)");
  run("CREATE TABLE l1_b (id INT64 PRIMARY KEY, k1 INT64 NOT NULL, "
      "k2 INT64 NOT NULL)");
  run("CREATE TABLE l1_right (id INT64 PRIMARY KEY, k INT64 NOT NULL, "
      "r_flag INT64 NOT NULL, w INT64 NOT NULL)");
  constexpr int kNd = 100;
  std::ostringstream ins_a;
  ins_a << "INSERT INTO l1_a VALUES ";
  for (int i = 0; i < 4000; ++i) {
    if (i > 0) ins_a << ",";
    ins_a << "(" << i << "," << i << "," << (i % kNd) << "," << (i % kNd) << ","
          << ((i % 41) + 1) << ")";
  }
  run(ins_a.str());
  std::ostringstream ins_b;
  ins_b << "INSERT INTO l1_b VALUES ";
  for (int j = 0; j < 200; ++j) {
    if (j > 0) ins_b << ",";
    ins_b << "(" << j << "," << (j % kNd) << "," << (j % kNd) << ")";
  }
  run(ins_b.str());
  std::ostringstream ins_r;
  ins_r << "INSERT INTO l1_right VALUES ";
  for (int j = 0; j < 2000; ++j) {
    if (j > 0) ins_r << ",";
    ins_r << "(" << j << "," << j << "," << (j % 2 == 0 ? 1 : 0) << ","
          << ((j % 29) + 1) << ")";
  }
  run(ins_r.str());
  run("ANALYZE TABLE l1_a");
  run("ANALYZE TABLE l1_b");
  run("ANALYZE TABLE l1_right");
  const std::string query =
      "EXPLAIN ANALYZE SELECT COUNT(*), COALESCE(SUM(ls.sv + rs.sw), 0) "
      "FROM (SELECT a.k, SUM(a.v) AS sv FROM l1_a a "
      "JOIN l1_b b ON a.k1 = b.k1 AND a.k2 = b.k2 GROUP BY a.k) ls "
      "JOIN (SELECT k, SUM(w) AS sw FROM l1_right "
      "WHERE r_flag = 1 GROUP BY k) rs ON ls.k = rs.k";

  auto ro = db->BeginReadOnlyContext();
  auto exp_or = eng.Prepare(ro, query);
  ASSERT_TRUE(exp_or.HasValue()) << exp_or.GetStatus();
  const auto explain_rows = DrainExecutor(exp_or.Value().get());
  ASSERT_EQ(exp_or.Value()->GetStatus(), Status::kSuccess);
  auto res_or = eng.Prepare(ro, query.substr(strlen("EXPLAIN ANALYZE ")));
  ASSERT_TRUE(res_or.HasValue()) << res_or.GetStatus();
  const auto result_rows = DrainExecutor(res_or.Value().get());
  ASSERT_EQ(res_or.Value()->GetStatus(), Status::kSuccess);
  ASSERT_EQ(ro.Abort(), Status::kSuccess);

  std::string full_explain;
  for (const auto& r : explain_rows) {
    if (r.Size() > 0 && !r[0].IsNull()) {
      full_explain.append(r[0].AsStringView());
      full_explain.push_back('\n');
    }
  }
  int64_t expected_sum = 0;
  for (int m = 0; m < 1000; ++m) {
    const int k = 2 * m;
    expected_sum += 2 * ((k % 41) + 1) + ((k % 29) + 1);
  }
  ASSERT_EQ(result_rows.size(), 1U);
  EXPECT_EQ(result_rows[0][0].AsInt64(), 1000);
  EXPECT_EQ(result_rows[0][1].AsInt64(), expected_sum);
  EXPECT_NE(full_explain.find("plan_version=2"), std::string::npos)
      << full_explain;
  EXPECT_NE(full_explain.find("l1a_reopt[gen=2]"), std::string::npos)
      << full_explain;
}

TEST(PipelineP3bTest, L1aGuardsRejectIdEmissionResidualAndUnsealedSources) {
  const Schema ls(
      "l", {Column("k", ValueType::kInt64), Column("lv", ValueType::kInt64)});
  const Schema rs(
      "r", {Column("k", ValueType::kInt64), Column("rv", ValueType::kInt64)});
  std::vector<Row> big_rows;
  for (int64_t i = 0; i < 300; ++i) {
    big_rows.push_back(Row({Value(i), Value(i)}));
  }
  std::vector<Row> small_rows;
  for (int64_t i = 0; i < 10; ++i) {
    small_rows.push_back(Row({Value(i), Value(i)}));
  }

  OocHashJoinSpec id_spec;
  id_spec.left_schema = ls;
  id_spec.right_schema = rs;
  id_spec.left_cols = {0};
  id_spec.right_cols = {0};
  id_spec.kind = JoinKind::kInner;
  id_spec.build_left = true;
  id_spec.allow_build_side_flip = true;
  auto id_ctx = std::make_shared<OocHashJoinContext>(std::move(id_spec));
  auto id_probe = std::make_shared<OocAdaptiveHashProbeSource>(
      id_ctx, std::make_shared<RowVectorSource>(small_rows),
      std::vector<std::shared_ptr<PipelineOperator>>{}, "IdJoin");
  id_probe->EnableBuildRowIdEmission(true);
  std::shared_ptr<PipelineSource> build_src =
      std::make_shared<RowVectorSource>(big_rows);
  std::vector<std::shared_ptr<PipelineOperator>> build_ops;
  EXPECT_FALSE(id_probe->FlipSealedEquiInnerBuildSide(build_src, build_ops));
  EXPECT_TRUE(id_ctx->spec.build_left);

  OocHashJoinSpec res_spec;
  res_spec.left_schema = ls;
  res_spec.right_schema = rs;
  res_spec.left_cols = {0};
  res_spec.right_cols = {0};
  res_spec.kind = JoinKind::kInner;
  res_spec.build_left = true;
  res_spec.allow_build_side_flip = true;
  res_spec.residual_predicate =
      BinaryExpressionExp(ColumnValueExp("lv"), BinaryOperation::kGreaterThan,
                          ColumnValueExp("rv"));
  res_spec.residual_schema = ls + rs;
  auto res_ctx = std::make_shared<OocHashJoinContext>(std::move(res_spec));
  auto res_probe = std::make_shared<OocAdaptiveHashProbeSource>(
      res_ctx, std::make_shared<RowVectorSource>(small_rows),
      std::vector<std::shared_ptr<PipelineOperator>>{}, "ResJoin");
  EXPECT_FALSE(res_probe->FlipSealedEquiInnerBuildSide(build_src, build_ops));
  EXPECT_TRUE(res_ctx->spec.build_left);

  auto unsealed = std::make_shared<StreamingExecutorSource>(
      Executor(std::make_shared<ValuesExecutor>(big_rows)), "UnsealedScan",
      StreamingExecutorSource::ResetFactory{}, uint64_t{300});
  OocHashJoinSpec us_spec;
  us_spec.left_schema = ls;
  us_spec.right_schema = rs;
  us_spec.left_cols = {0};
  us_spec.right_cols = {0};
  us_spec.kind = JoinKind::kLeftOuter;
  us_spec.build_left = true;
  auto us_ctx = std::make_shared<OocHashJoinContext>(std::move(us_spec));
  auto us_sink = std::make_shared<OocHashBuildSink>(us_ctx, "UnsealedBuild");
  auto us_probe = std::make_shared<OocAdaptiveHashProbeSource>(
      us_ctx, std::make_shared<RowVectorSource>(small_rows),
      std::vector<std::shared_ptr<PipelineOperator>>{}, "UnsealedJoin");
  PipelineGraph ug;
  ug.output_schema = ls + rs;
  ug.requested_dop = 4;
  ug.stages.push_back(PipelineStage{
      .id = 0,
      .name = "SealDummy",
      .source = std::make_shared<RowVectorSource>(small_rows),
      .operators = {},
      .sink = std::make_shared<OocDistinctSink>(ls, std::vector<slot_t>{},
                                                "DummyDistinct"),
      .output_binding = std::make_shared<DeferredPipelineSource>("DummyOut")});
  ug.stages.push_back(PipelineStage{.id = 0,
                                    .name = "UnsealedBuildStage",
                                    .source = unsealed,
                                    .operators = {},
                                    .sink = us_sink,
                                    .output_binding = nullptr,
                                    .estimated_input_rows = 10});
  ug.stages.push_back(PipelineStage{.id = 0,
                                    .name = "UnsealedProbeStage",
                                    .source = us_probe,
                                    .operators = {},
                                    .sink = nullptr,
                                    .output_binding = nullptr});
  PipelineExecutor uexec(nullptr, std::move(ug));
  (void)DrainExecutor(&uexec);

  ASSERT_EQ(uexec.GetStatus(), Status::kSuccess);
  EXPECT_EQ(uexec.Metrics().l1a_plan_generation, 1U);
  EXPECT_TRUE(uexec.Metrics().l1a_records.empty());
}

TEST(PipelineP3bTest, L1aUnderEstDoesNotShrinkLargeBudgetAndBypassDedup) {
  const Schema ls(
      "l", {Column("k", ValueType::kInt64), Column("lv", ValueType::kInt64)});
  const Schema rs(
      "r", {Column("k", ValueType::kInt64), Column("rv", ValueType::kInt64)});
  std::vector<Row> left_rows;
  for (int64_t i = 0; i < 300; ++i) {
    left_rows.push_back(Row({Value(i), Value(i)}));
  }
  std::vector<Row> right_rows;
  for (int64_t i = 0; i < 100; ++i) {
    right_rows.push_back(Row({Value(i), Value(i)}));
  }
  auto left_done = std::make_shared<DeferredPipelineSource>("LeftSealed");
  auto right_done = std::make_shared<DeferredPipelineSource>("RightSealed");
  auto extra_done = std::make_shared<DeferredPipelineSource>("ExtraSealed");
  OocHashJoinSpec spec;
  spec.left_schema = ls;
  spec.right_schema = rs;
  spec.left_cols = {0};
  spec.right_cols = {0};
  spec.kind = JoinKind::kLeftOuter;
  spec.build_left = true;
  spec.dynamic_filter = true;
  auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
  auto build_sink = std::make_shared<OocHashBuildSink>(jctx, "BuildLeft");
  auto probe_src = std::make_shared<OocAdaptiveHashProbeSource>(
      jctx, right_done, std::vector<std::shared_ptr<PipelineOperator>>{},
      "HashJoin");

  PipelineGraph g;
  g.output_schema = ls + rs;
  g.requested_dop = 4;
  // All stages intentionally leave id=0 to exercise ordinal keying.
  g.stages.push_back(
      PipelineStage{.name = "SealLeft",
                    .source = std::make_shared<RowVectorSource>(left_rows),
                    .operators = {},
                    .sink = std::make_shared<OocDistinctSink>(
                        ls, std::vector<slot_t>{}, "DistinctLeft"),
                    .output_binding = left_done});
  g.stages.push_back(
      PipelineStage{.name = "SealRight",
                    .source = std::make_shared<RowVectorSource>(right_rows),
                    .operators = {},
                    .sink = std::make_shared<OocDistinctSink>(
                        rs, std::vector<slot_t>{}, "DistinctRight"),
                    .output_binding = right_done});
  g.stages.push_back(
      PipelineStage{.name = "SealExtra",
                    .source = std::make_shared<RowVectorSource>(right_rows),
                    .operators = {},
                    .sink = std::make_shared<OocDistinctSink>(
                        rs, std::vector<slot_t>{}, "DistinctExtra"),
                    .output_binding = extra_done});
  g.stages.push_back(PipelineStage{.name = "Build",
                                   .source = left_done,
                                   .operators = {},
                                   .sink = build_sink,
                                   .output_binding = nullptr,
                                   .estimated_input_rows = 10});
  g.stages.push_back(PipelineStage{.name = "Probe",
                                   .source = probe_src,
                                   .operators = {},
                                   .sink = nullptr,
                                   .output_binding = nullptr});

  ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
  mb.ResetForTest(32ULL << 20, 32ULL << 20, 32ULL << 20, false);
  const ScopeExit mb_guard([&mb] { mb.ResetForTest(0); });
  QueryMemoryCoordinator coord(&mb);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(8ULL << 20, 256ULL << 10));
  PipelineRunner runner(nullptr, std::move(g), std::move(grant));
  std::vector<Row> actual;
  while (true) {
    TileView tile;
    if (runner.NextTile(&tile) == 0) break;
    for (size_t i = 0; i < tile.Size(); ++i) {
      actual.push_back(tile.RowAt(i));
    }
  }

  ASSERT_EQ(runner.GetStatus(), Status::kSuccess);
  EXPECT_EQ(actual.size(), 300U);
  EXPECT_TRUE(jctx->spec.bypass_optional_rf);
  EXPECT_EQ(jctx->spec.partition_count_hint, 0U);
  const auto metrics = runner.Metrics();
  EXPECT_GE(metrics.operator_budget_bytes, 4ULL << 20);
  const size_t bypass_count = std::ranges::count_if(
      metrics.l1a_records,
      [](const L1aReoptRecord& r) { return r.action == "bypass_rf"; });
  EXPECT_EQ(bypass_count, 1U);
}

TEST(PipelineP3bTest, L1aDoesNotPrefetchDependentProbeStage) {
  const Schema s(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  std::vector<Row> big_rows;
  for (int64_t i = 0; i < 300; ++i) {
    big_rows.push_back(Row({Value(i), Value(i)}));
  }
  std::vector<Row> small_rows;
  for (int64_t i = 0; i < 20; ++i) {
    small_rows.push_back(Row({Value(i), Value(i * 10)}));
  }
  auto left_done = std::make_shared<DeferredPipelineSource>("LeftSealed");
  auto inner_out = std::make_shared<DeferredPipelineSource>("InnerJoined");
  inner_out->SetUpstreamStageId(3);

  OocHashJoinSpec outer_spec;
  outer_spec.left_schema = s;
  outer_spec.right_schema = s + s;
  outer_spec.left_cols = {0};
  outer_spec.right_cols = {0};
  outer_spec.kind = JoinKind::kInner;
  outer_spec.build_left = true;
  outer_spec.allow_build_side_flip = true;
  outer_spec.estimated_probe_rows = 10;
  auto outer_ctx = std::make_shared<OocHashJoinContext>(std::move(outer_spec));

  OocHashJoinSpec inner_spec;
  inner_spec.left_schema = s;
  inner_spec.right_schema = s;
  inner_spec.left_cols = {0};
  inner_spec.right_cols = {0};
  inner_spec.kind = JoinKind::kInner;
  inner_spec.build_left = false;
  auto inner_ctx = std::make_shared<OocHashJoinContext>(std::move(inner_spec));
  auto inner_probe = std::make_shared<OocAdaptiveHashProbeSource>(
      inner_ctx, std::make_shared<RowVectorSource>(small_rows),
      std::vector<std::shared_ptr<PipelineOperator>>{}, "InnerJoin");
  auto outer_probe = std::make_shared<OocAdaptiveHashProbeSource>(
      outer_ctx, inner_out, std::vector<std::shared_ptr<PipelineOperator>>{},
      "OuterJoin");

  PipelineGraph g;
  g.output_schema = s + s + s;
  g.requested_dop = 1;
  g.stages.push_back(
      PipelineStage{.id = 0,
                    .name = "SealLeft",
                    .source = std::make_shared<RowVectorSource>(big_rows),
                    .operators = {},
                    .sink = std::make_shared<OocDistinctSink>(
                        s, std::vector<slot_t>{}, "DistinctLeft"),
                    .output_binding = left_done});
  g.stages.push_back(PipelineStage{
      .id = 1,
      .name = "OuterBuild",
      .source = left_done,
      .operators = {},
      .sink = std::make_shared<OocHashBuildSink>(outer_ctx, "OuterBuild"),
      .output_binding = nullptr,
      .estimated_input_rows = 10});
  g.stages.push_back(PipelineStage{
      .id = 2,
      .name = "InnerBuild",
      .source = std::make_shared<RowVectorSource>(small_rows),
      .operators = {},
      .sink = std::make_shared<OocHashBuildSink>(inner_ctx, "InnerBuild"),
      .output_binding = nullptr});
  g.stages.push_back(
      PipelineStage{.id = 3,
                    .name = "SealInnerJoin",
                    .source = inner_probe,
                    .operators = {},
                    .sink = std::make_shared<OocDistinctSink>(
                        s + s, std::vector<slot_t>{}, "DistinctInner"),
                    .output_binding = inner_out});
  g.stages.push_back(PipelineStage{.id = 4,
                                   .name = "OuterProbe",
                                   .source = outer_probe,
                                   .operators = {},
                                   .sink = nullptr,
                                   .output_binding = nullptr});

  PipelineExecutor exec(nullptr, std::move(g));
  const std::vector<Row> actual = DrainExecutor(&exec);

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  EXPECT_EQ(actual.size(), 20U);
  EXPECT_TRUE(outer_ctx->spec.build_left);
  EXPECT_FALSE(std::ranges::any_of(
      exec.Metrics().l1a_records,
      [](const L1aReoptRecord& r) { return r.action == "flip_build_side"; }));
}

namespace {

class MockDhjLookupSource final : public PipelineSource {
 public:
  MockDhjLookupSource(std::shared_ptr<PipelineSource> upstream,
                      std::map<int64_t, Row> lookup_rows,
                      std::shared_ptr<size_t> calls)
      : upstream_(std::move(upstream)),
        lookup_rows_(std::move(lookup_rows)),
        calls_(std::move(calls)) {}

  Status Open(PipelineContext* ctx) override { return upstream_->Open(ctx); }

  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override {
    while (true) {
      up_arena_.Reset();
      TileView in;
      ASSIGN_OR_RETURN(bool, got,
                       upstream_->NextTile(ctx, up_arena_, &in, max_rows));
      if (!got) return false;
      std::vector<Row> out_rows;
      for (size_t r = 0; r < in.Size(); ++r) {
        if (calls_ != nullptr) ++(*calls_);
        const Value key_val = in.Col(0).ValueAtPhysical(r);
        if (key_val.IsNull()) continue;
        const auto it = lookup_rows_.find(key_val.value.int_value);
        if (it == lookup_rows_.end()) continue;
        std::vector<Value> vals;
        vals.reserve(in.ColumnCount() + it->second.Count());
        for (size_t c = 0; c < in.ColumnCount(); ++c) {
          vals.push_back(in.Col(c).ValueAtPhysical(r));
        }
        for (size_t c = 0; c < it->second.Count(); ++c) {
          vals.push_back(it->second[c]);
        }
        out_rows.emplace_back(std::move(vals));
      }
      if (out_rows.empty()) continue;
      out_chunk_ = DataChunk();
      for (const Row& row : out_rows) {
        out_chunk_.Append(row);
      }
      RETURN_IF_FAIL(TileViewFromDataChunk(out_chunk_, arena, out));
      return true;
    }
  }

  [[nodiscard]] std::string Describe() const override { return "MockLookup"; }
  void Explain(std::ostream& out, int indent) const override {
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
        << "MockLookup\n";
    if (upstream_) upstream_->Explain(out, indent + 2);
  }
  void DumpExplain(std::ostream& out, int indent) const override {
    Explain(out, indent);
  }

 private:
  std::shared_ptr<PipelineSource> upstream_;
  std::map<int64_t, Row> lookup_rows_;
  std::shared_ptr<size_t> calls_;
  TileArena up_arena_{nullptr, TileArenaBilling::kExternallyAccounted};
  DataChunk out_chunk_;
};

}  // namespace

TEST(PipelineP3bTest, DhjResidentTupleMultiKeyDuplicatesAndNulls) {
  const Schema probe_schema("p", {Column("a_id", ValueType::kInt64),
                                  Column("d_id", ValueType::kInt64),
                                  Column("pv", ValueType::kInt64)});
  const Schema build_schema("b", {Column("a_id", ValueType::kInt64),
                                  Column("d_id", ValueType::kInt64),
                                  Column("bv", ValueType::kInt64)});
  const Schema lookup_schema(
      "a", {Column("id", ValueType::kInt64), Column("av", ValueType::kInt64)});
  std::vector<Row> probe_rows = {
      Row({Value(int64_t{1}), Value(int64_t{10}), Value(int64_t{100})}),
      Row({Value(int64_t{1}), Value(int64_t{10}), Value(int64_t{101})}),
      Row({Value(int64_t{2}), Value(int64_t{20}), Value(int64_t{200})}),
      Row({Value(int64_t{3}), Value(int64_t{30}), Value(int64_t{300})}),
      Row({Value(), Value(int64_t{10}), Value(int64_t{400})}),
      Row({Value(int64_t{1}), Value(), Value(int64_t{500})}),
  };
  std::vector<Row> build_rows;
  for (int64_t i = 0; i < 600; ++i) {
    build_rows.emplace_back(
        std::vector<Value>{Value(int64_t{1}), Value(int64_t{10}), Value(i)});
  }
  build_rows.emplace_back(std::vector<Value>{
      Value(int64_t{2}), Value(int64_t{20}), Value(int64_t{999})});
  build_rows.emplace_back(
      std::vector<Value>{Value(), Value(int64_t{10}), Value(int64_t{888})});
  std::map<int64_t, Row> lookup_rows = {
      {1, Row({Value(int64_t{1}), Value(int64_t{77})})},
      {3, Row({Value(int64_t{3}), Value(int64_t{99})})},
  };
  OocHashJoinSpec spec;
  spec.left_schema = probe_schema;
  spec.right_schema = build_schema;
  spec.left_cols = {0, 1};
  spec.right_cols = {0, 1};
  spec.kind = JoinKind::kInner;
  auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
  auto dhj_state = std::make_shared<OocDhjState>(
      jctx, std::nullopt, probe_schema.ColumnCount(),
      build_schema.ColumnCount(), lookup_schema.ColumnCount());
  auto lookup_calls = std::make_shared<size_t>(0);
  auto dhj_lookup = std::make_shared<OocDhjLookupSource>(
      dhj_state, std::make_shared<RowVectorSource>(probe_rows),
      std::vector<std::shared_ptr<PipelineOperator>>{});
  auto mock_lookup = std::make_shared<MockDhjLookupSource>(
      dhj_lookup, lookup_rows, lookup_calls);
  auto dhj_expand = std::make_shared<OocDhjExpandSource>(
      dhj_state, mock_lookup, probe_schema, build_schema, lookup_schema);
  PipelineGraph g;
  g.output_schema = probe_schema + build_schema + lookup_schema;
  g.requested_dop = 1;
  g.stages.push_back(
      PipelineStage{.id = 0,
                    .name = "Build",
                    .source = std::make_shared<RowVectorSource>(build_rows),
                    .operators = {},
                    .sink = std::make_shared<OocHashBuildSink>(jctx, "Build"),
                    .output_binding = nullptr});
  g.stages.push_back(PipelineStage{.id = 1,
                                   .name = "Probe",
                                   .source = dhj_expand,
                                   .operators = {},
                                   .sink = nullptr,
                                   .output_binding = nullptr});

  PipelineExecutor exec(nullptr, std::move(g));
  const std::vector<Row> actual = DrainExecutor(&exec);

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  EXPECT_TRUE(dhj_state->use_resident_tuple);
  EXPECT_EQ(*lookup_calls, 3U);
  EXPECT_EQ(dhj_state->rows_after_lookup.load(), 3U);
  EXPECT_EQ(dhj_state->rows_before_expand.load(), 2U);
  EXPECT_EQ(dhj_state->rows_expanded.load(), 1200U);
  ASSERT_EQ(actual.size(), 1200U);
  int64_t sum_bv = 0;
  for (const Row& r : actual) {
    ASSERT_EQ(r.Count(), 8U);
    EXPECT_EQ(r[0].AsInt64(), 1);
    EXPECT_EQ(r[1].AsInt64(), 10);
    EXPECT_EQ(r[3].AsInt64(), 1);
    EXPECT_EQ(r[4].AsInt64(), 10);
    EXPECT_EQ(r[6].AsInt64(), 1);
    EXPECT_EQ(r[7].AsInt64(), 77);
    sum_bv += r[5].AsInt64();
  }
  EXPECT_EQ(sum_bv, 2 * (599 * 600 / 2));
}

TEST(PipelineP3bTest, DhjResidentInt64UnsignedAndMismatchFallback) {
  auto run_case = [](bool left_unsigned, bool right_unsigned) {
    Column pk("k", ValueType::kInt64);
    pk.SetUnsigned(left_unsigned);
    Column bk("k", ValueType::kInt64);
    bk.SetUnsigned(right_unsigned);
    const Schema probe_schema("p", {pk, Column("pv", ValueType::kInt64)});
    const Schema build_schema("b", {bk, Column("bv", ValueType::kInt64)});
    const Schema lookup_schema("l", {pk, Column("lv", ValueType::kInt64)});
    const uint64_t hi = (uint64_t{1} << 63) + 5;
    auto mk = [](uint64_t v, bool u) {
      Value out(static_cast<int64_t>(v));
      if (u) out.SetUnsigned();
      return out;
    };
    std::vector<Row> probe_rows = {
        Row({mk(hi, left_unsigned), Value(int64_t{1})}),
        Row({mk(42, left_unsigned), Value(int64_t{2})}),
        Row({Value(), Value(int64_t{3})}),
    };
    std::vector<Row> build_rows = {
        Row({mk(hi, right_unsigned), Value(int64_t{10})}),
        Row({mk(hi, right_unsigned), Value(int64_t{11})}),
        Row({Value(), Value(int64_t{12})}),
    };
    std::map<int64_t, Row> lookup_rows = {
        {static_cast<int64_t>(hi),
         Row({mk(hi, left_unsigned), Value(int64_t{100})})},
    };
    OocHashJoinSpec spec;
    spec.left_schema = probe_schema;
    spec.right_schema = build_schema;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.kind = JoinKind::kInner;
    auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
    auto dhj_state = std::make_shared<OocDhjState>(
        jctx, std::nullopt, probe_schema.ColumnCount(),
        build_schema.ColumnCount(), lookup_schema.ColumnCount());
    auto dhj_lookup = std::make_shared<OocDhjLookupSource>(
        dhj_state, std::make_shared<RowVectorSource>(probe_rows),
        std::vector<std::shared_ptr<PipelineOperator>>{});
    auto mock_lookup =
        std::make_shared<MockDhjLookupSource>(dhj_lookup, lookup_rows, nullptr);
    auto dhj_expand = std::make_shared<OocDhjExpandSource>(
        dhj_state, mock_lookup, probe_schema, build_schema, lookup_schema);
    PipelineGraph g;
    g.output_schema = probe_schema + build_schema + lookup_schema;
    g.requested_dop = 1;
    g.stages.push_back(
        PipelineStage{.id = 0,
                      .name = "Build",
                      .source = std::make_shared<RowVectorSource>(build_rows),
                      .operators = {},
                      .sink = std::make_shared<OocHashBuildSink>(jctx, "Build"),
                      .output_binding = nullptr});
    g.stages.push_back(PipelineStage{.id = 1,
                                     .name = "Probe",
                                     .source = dhj_expand,
                                     .operators = {},
                                     .sink = nullptr,
                                     .output_binding = nullptr});

    PipelineExecutor exec(nullptr, std::move(g));
    const std::vector<Row> actual = DrainExecutor(&exec);

    ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
    EXPECT_EQ(dhj_state->use_resident_tuple || dhj_state->use_resident_int64,
              left_unsigned == right_unsigned);
    const size_t expected_rows = (left_unsigned == right_unsigned) ? 2U : 0U;
    ASSERT_EQ(actual.size(), expected_rows);
    if (expected_rows == 2U) {
      int64_t bv_sum = actual[0][3].AsInt64() + actual[1][3].AsInt64();
      EXPECT_EQ(bv_sum, 21);
      EXPECT_EQ(actual[0][5].AsInt64(), 100);
      EXPECT_EQ(actual[1][5].AsInt64(), 100);
    }
  };

  run_case(/*left_unsigned=*/true, /*right_unsigned=*/true);
  run_case(/*left_unsigned=*/false, /*right_unsigned=*/true);
}

TEST(PipelineP3bTest, DhjFallbackSpilledAndBytesJoin) {
  auto run_fallback = [](bool force_spill, ValueType key_type) {
    const TestKnobsGuard knobs(force_spill ? (8ULL << 10) : (16ULL << 20),
                               force_spill);
    const Schema probe_schema(
        "p", {Column("lk", ValueType::kInt64), Column("k", key_type),
              Column("pv", ValueType::kVarChar)});
    const Schema build_schema(
        "b", {Column("k", key_type), Column("bv", ValueType::kVarChar)});
    const Schema lookup_schema("l", {Column("id", ValueType::kInt64),
                                     Column("lv", ValueType::kInt64)});
    auto key_val = [key_type](int64_t i) {
      return key_type == ValueType::kVarChar
                 ? Value(std::string("k" + std::to_string(i)))
                 : Value(i);
    };
    std::vector<Row> probe_rows;
    std::vector<Row> build_rows;
    std::map<int64_t, Row> lookup_rows;
    for (int64_t i = 0; i < 64; ++i) {
      probe_rows.emplace_back(
          std::vector<Value>{Value(i), key_val(i % 16),
                             Value(std::string("p" + std::to_string(i)))});
      build_rows.emplace_back(std::vector<Value>{
          key_val(i % 16), Value(std::string("b" + std::to_string(i)))});
      if (i % 2 == 0) {
        lookup_rows.emplace(i, Row({Value(i), Value(i * 10)}));
      }
    }
    probe_rows.emplace_back(std::vector<Value>{Value(int64_t{0}), Value(),
                                               Value(std::string("nullp"))});
    build_rows.emplace_back(
        std::vector<Value>{Value(), Value(std::string("nullb"))});
    OocHashJoinSpec spec;
    spec.left_schema = probe_schema;
    spec.right_schema = build_schema;
    spec.left_cols = {1};
    spec.right_cols = {0};
    spec.kind = JoinKind::kInner;
    auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
    auto dhj_state = std::make_shared<OocDhjState>(
        jctx, std::nullopt, probe_schema.ColumnCount(),
        build_schema.ColumnCount(), lookup_schema.ColumnCount());
    auto dhj_lookup = std::make_shared<OocDhjLookupSource>(
        dhj_state, std::make_shared<RowVectorSource>(probe_rows),
        std::vector<std::shared_ptr<PipelineOperator>>{});
    auto mock_lookup =
        std::make_shared<MockDhjLookupSource>(dhj_lookup, lookup_rows, nullptr);
    auto dhj_expand = std::make_shared<OocDhjExpandSource>(
        dhj_state, mock_lookup, probe_schema, build_schema, lookup_schema);
    PipelineGraph g;
    g.output_schema = probe_schema + build_schema + lookup_schema;
    g.requested_dop = 1;
    g.stages.push_back(
        PipelineStage{.id = 0,
                      .name = "Build",
                      .source = std::make_shared<RowVectorSource>(build_rows),
                      .operators = {},
                      .sink = std::make_shared<OocHashBuildSink>(jctx, "Build"),
                      .output_binding = nullptr});
    g.stages.push_back(PipelineStage{.id = 1,
                                     .name = "Probe",
                                     .source = dhj_expand,
                                     .operators = {},
                                     .sink = nullptr,
                                     .output_binding = nullptr});

    PipelineExecutor exec(nullptr, std::move(g));
    const std::vector<Row> actual = DrainExecutor(&exec);

    ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
    EXPECT_FALSE(dhj_state->use_resident_tuple);
    EXPECT_FALSE(dhj_state->use_resident_int64);
    if (force_spill) {
      EXPECT_TRUE(jctx->spilled);
    }
    ASSERT_EQ(actual.size(), 32U * 4U);
    for (const Row& r : actual) {
      ASSERT_EQ(r.Count(), 7U);
      EXPECT_EQ(r[0].AsInt64() % 2, 0);
      EXPECT_EQ(r[1], r[3]);
      EXPECT_EQ(r[2].AsStringView(), "p" + std::to_string(r[0].AsInt64()));
      EXPECT_EQ(r[5].AsInt64(), r[0].AsInt64());
      EXPECT_EQ(r[6].AsInt64(), r[0].AsInt64() * 10);
    }
  };

  run_fallback(/*force_spill=*/true, ValueType::kInt64);
  run_fallback(/*force_spill=*/false, ValueType::kVarChar);
}

TEST(PipelineP3bTest, DhjEmptyBuildShortCircuit) {
  const Schema probe_schema(
      "p", {Column("a_id", ValueType::kInt64), Column("k", ValueType::kInt64)});
  const Schema build_schema("b", {Column("k", ValueType::kInt64)});
  const Schema lookup_schema("l", {Column("id", ValueType::kInt64)});
  std::vector<Row> probe_rows = {
      Row({Value(int64_t{1}), Value(int64_t{1})}),
      Row({Value(int64_t{2}), Value(int64_t{2})}),
  };
  std::map<int64_t, Row> lookup_rows = {
      {1, Row({Value(int64_t{1})})},
      {2, Row({Value(int64_t{2})})},
  };
  OocHashJoinSpec spec;
  spec.left_schema = probe_schema;
  spec.right_schema = build_schema;
  spec.left_cols = {1};
  spec.right_cols = {0};
  spec.kind = JoinKind::kInner;
  auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
  auto dhj_state = std::make_shared<OocDhjState>(
      jctx, std::nullopt, probe_schema.ColumnCount(),
      build_schema.ColumnCount(), lookup_schema.ColumnCount());
  auto lookup_calls = std::make_shared<size_t>(0);
  auto dhj_lookup = std::make_shared<OocDhjLookupSource>(
      dhj_state, std::make_shared<RowVectorSource>(probe_rows),
      std::vector<std::shared_ptr<PipelineOperator>>{});
  auto mock_lookup = std::make_shared<MockDhjLookupSource>(
      dhj_lookup, lookup_rows, lookup_calls);
  auto dhj_expand = std::make_shared<OocDhjExpandSource>(
      dhj_state, mock_lookup, probe_schema, build_schema, lookup_schema);
  PipelineGraph g;
  g.output_schema = probe_schema + build_schema + lookup_schema;
  g.requested_dop = 1;
  g.stages.push_back(PipelineStage{
      .id = 0,
      .name = "Build",
      .source = std::make_shared<RowVectorSource>(std::vector<Row>{}),
      .operators = {},
      .sink = std::make_shared<OocHashBuildSink>(jctx, "Build"),
      .output_binding = nullptr});
  g.stages.push_back(PipelineStage{.id = 1,
                                   .name = "Probe",
                                   .source = dhj_expand,
                                   .operators = {},
                                   .sink = nullptr,
                                   .output_binding = nullptr});

  PipelineExecutor exec(nullptr, std::move(g));
  const std::vector<Row> actual = DrainExecutor(&exec);

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  EXPECT_TRUE(dhj_state->short_circuit_empty);
  EXPECT_FALSE(dhj_state->resident_guard.has_value());
  EXPECT_EQ(*lookup_calls, 0U);
  EXPECT_TRUE(actual.empty());
}

TEST(PipelineP3bTest, DhjSqlEndToEndDiamond) {
  const std::string db_name = "p5_dhj_sql_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit db_cleanup([&db] { db->DeleteAll(); });
  SqlEngine eng(*db);
  auto run = [&](const std::string& sql) {
    TransactionContext tx = db->BeginContext();
    auto exec_or = eng.Prepare(tx, sql);
    ASSERT_TRUE(exec_or.HasValue()) << sql << ": " << exec_or.GetStatus();
    (void)DrainExecutor(exec_or.Value().get());
    ASSERT_EQ(exec_or.Value()->GetStatus(), Status::kSuccess) << sql;
    ASSERT_EQ(tx.PreCommit(), Status::kSuccess) << sql;
  };
  run("CREATE TABLE dhj_a (id INT64 PRIMARY KEY, grp INT64 NOT NULL)");
  run("CREATE TABLE dhj_d (id INT64 PRIMARY KEY, flag INT64 NOT NULL, "
      "dv INT64 NOT NULL)");
  run("CREATE TABLE dhj_b (id INT64 PRIMARY KEY, a_id INT64 NOT NULL, "
      "d_id INT64 NOT NULL, bv INT64 NOT NULL)");
  run("CREATE TABLE dhj_c (id INT64 PRIMARY KEY, a_id INT64 NOT NULL, "
      "d_id INT64 NOT NULL, cv INT64 NOT NULL)");
  constexpr int kNa = 200;
  constexpr int kNd = 100;
  std::ostringstream ins_a;
  ins_a << "INSERT INTO dhj_a VALUES ";
  for (int i = 0; i < kNa; ++i) {
    if (i > 0) ins_a << ",";
    ins_a << "(" << i << "," << (i % 4) << ")";
  }
  run(ins_a.str());
  std::ostringstream ins_d;
  ins_d << "INSERT INTO dhj_d VALUES ";
  for (int i = 0; i < kNd; ++i) {
    if (i > 0) ins_d << ",";
    ins_d << "(" << i << "," << (i % 50 == 0 ? 1 : 0) << "," << (i % 13) << ")";
  }
  run(ins_d.str());
  std::ostringstream ins_b;
  ins_b << "INSERT INTO dhj_b VALUES ";
  for (int a = 0; a < kNa; ++a) {
    for (int r = 0; r < 8; ++r) {
      if (a > 0 || r > 0) ins_b << ",";
      ins_b << "(" << (a * 8 + r) << "," << a << "," << ((a + (r % 2)) % kNd)
            << "," << ((a + r) % 17) << ")";
    }
  }
  run(ins_b.str());
  std::ostringstream ins_c;
  ins_c << "INSERT INTO dhj_c VALUES ";
  for (int a = 0; a < kNa; ++a) {
    for (int r = 0; r < 8; ++r) {
      if (a > 0 || r > 0) ins_c << ",";
      ins_c << "(" << (a * 8 + r) << "," << a << "," << ((a + (r % 2)) % kNd)
            << "," << ((a * 3 + r) % 29) << ")";
    }
  }
  run(ins_c.str());
  run("ANALYZE TABLE dhj_a");
  run("ANALYZE TABLE dhj_d");
  run("ANALYZE TABLE dhj_b");
  run("ANALYZE TABLE dhj_c");
  int64_t expected_cnt = 0;
  int64_t expected_sum = 0;
  for (int a = 0; a < kNa; ++a) {
    if (a % 4 != 1) continue;
    for (int rb = 0; rb < 8; ++rb) {
      const int db_id = (a + (rb % 2)) % kNd;
      if (db_id % 50 != 0) continue;
      for (int rc = 0; rc < 8; ++rc) {
        const int dc_id = (a + (rc % 2)) % kNd;
        if (dc_id != db_id) continue;
        ++expected_cnt;
        expected_sum += ((a + rb) % 17) + ((a * 3 + rc) % 29) + (db_id % 13);
      }
    }
  }
  const std::string q =
      "SELECT COUNT(*), COALESCE(SUM(b.bv + c.cv + d.dv), 0) "
      "FROM dhj_a a "
      "JOIN dhj_b b ON b.a_id = a.id "
      "JOIN dhj_c c ON c.a_id = a.id "
      "JOIN dhj_d d ON d.id = b.d_id AND d.id = c.d_id "
      "WHERE a.grp = 1 AND d.flag = 1";

  TransactionContext tx1 = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Executor, res_exec, eng.Prepare(tx1, q));
  const std::vector<Row> rows = DrainExecutor(res_exec.get());
  ASSERT_EQ(res_exec->GetStatus(), Status::kSuccess);
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0].AsInt64(), expected_cnt);
  EXPECT_EQ(rows[0][1].AsInt64(), expected_sum);

  TransactionContext tx2 = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Executor, ex_exec,
                        eng.Prepare(tx2, "EXPLAIN ANALYZE " + q));
  const std::vector<Row> ex_rows = DrainExecutor(ex_exec.get());
  ASSERT_EQ(ex_exec->GetStatus(), Status::kSuccess);
  std::string explain_text;
  for (const Row& r : ex_rows) {
    explain_text += r[0].AsString();
    explain_text += '\n';
  }
  EXPECT_NE(explain_text.find("DhjExpand (DHJ) domain.expand"),
            std::string::npos)
      << explain_text;
  EXPECT_NE(explain_text.find("DhjLookup (DHJ domain.lookup)"),
            std::string::npos)
      << explain_text;
  EXPECT_NE(explain_text.find("rows_after_lookup="), std::string::npos)
      << explain_text;

  TransactionContext tx3 = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Executor, plan_exec, eng.Prepare(tx3, "EXPLAIN " + q));
  const std::vector<Row> plan_rows = DrainExecutor(plan_exec.get());
  ASSERT_EQ(plan_exec->GetStatus(), Status::kSuccess);
  std::string plan_text;
  for (const Row& r : plan_rows) {
    plan_text += r[0].AsString();
    plan_text += '\n';
  }
  EXPECT_NE(plan_text.find("DhjExpand (DHJ) domain.expand"), std::string::npos)
      << plan_text;
  EXPECT_NE(plan_text.find("DhjLookup (DHJ domain.lookup)"), std::string::npos)
      << plan_text;
}

TEST(PipelineP3bTest, DhjPerTileFallbackAndBuildTileSelectionGuards) {
  class HeterogeneousKeySource final : public PipelineSource {
   public:
    explicit HeterogeneousKeySource(std::shared_ptr<PipelineSource> inner,
                                    size_t key_col)
        : inner_(std::move(inner)), key_col_(key_col) {}
    Status Open(PipelineContext* ctx) override { return inner_->Open(ctx); }
    StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena,
                            TileView* out, size_t max_rows) override {
      ASSIGN_OR_RETURN(bool, got, inner_->NextTile(ctx, arena, out, max_rows));
      if (!got) return false;
      TileColumnView col = out->Col(key_col_);
      col.is_heterogeneous = true;
      out->SetColumn(key_col_, col);
      return true;
    }
    [[nodiscard]] std::string Describe() const override { return "HetKey"; }
    void Explain(std::ostream& out, int /*indent*/) const override {
      out << "HetKey\n";
    }
    void DumpExplain(std::ostream& out, int indent) const override {
      Explain(out, indent);
    }

   private:
    std::shared_ptr<PipelineSource> inner_;
    size_t key_col_{0};
  };

  const Schema probe_schema(
      "p", {Column("k", ValueType::kInt64), Column("pv", ValueType::kInt64)});
  const Schema build_schema(
      "b", {Column("k", ValueType::kInt64), Column("bv", ValueType::kInt64)});
  const Schema lookup_schema(
      "l", {Column("id", ValueType::kInt64), Column("lv", ValueType::kInt64)});
  std::vector<Row> probe_rows = {
      Row({Value(int64_t{1}), Value(int64_t{10})}),
      Row({Value(int64_t{2}), Value(int64_t{20})}),
  };
  std::vector<Row> build_rows = {
      Row({Value(int64_t{1}), Value(int64_t{100})}),
      Row({Value(int64_t{1}), Value(int64_t{101})}),
  };
  std::map<int64_t, Row> lookup_rows = {
      {1, Row({Value(int64_t{1}), Value(int64_t{7})})},
      {2, Row({Value(int64_t{2}), Value(int64_t{8})})},
  };

  // Subcase 1: CanProbeTupleBatch == false per tile routes cleanly to fallback.
  {
    OocHashJoinSpec spec;
    spec.left_schema = probe_schema;
    spec.right_schema = build_schema;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.kind = JoinKind::kInner;
    auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
    auto dhj_state = std::make_shared<OocDhjState>(
        jctx, std::nullopt, probe_schema.ColumnCount(),
        build_schema.ColumnCount(), lookup_schema.ColumnCount());
    auto het_src = std::make_shared<HeterogeneousKeySource>(
        std::make_shared<RowVectorSource>(probe_rows), 0);
    auto dhj_lookup = std::make_shared<OocDhjLookupSource>(
        dhj_state, het_src, std::vector<std::shared_ptr<PipelineOperator>>{});
    auto mock_lookup =
        std::make_shared<MockDhjLookupSource>(dhj_lookup, lookup_rows, nullptr);
    auto dhj_expand = std::make_shared<OocDhjExpandSource>(
        dhj_state, mock_lookup, probe_schema, build_schema, lookup_schema);
    PipelineGraph g;
    g.output_schema = probe_schema + build_schema + lookup_schema;
    g.requested_dop = 1;
    g.stages.push_back(
        PipelineStage{.id = 0,
                      .name = "Build",
                      .source = std::make_shared<RowVectorSource>(build_rows),
                      .operators = {},
                      .sink = std::make_shared<OocHashBuildSink>(jctx, "Build"),
                      .output_binding = nullptr});
    g.stages.push_back(PipelineStage{.id = 1,
                                     .name = "Probe",
                                     .source = dhj_expand,
                                     .operators = {},
                                     .sink = nullptr,
                                     .output_binding = nullptr});

    PipelineExecutor exec(nullptr, std::move(g));
    const std::vector<Row> actual = DrainExecutor(&exec);

    ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
    EXPECT_FALSE(dhj_state->resident_guard.has_value());
    ASSERT_EQ(actual.size(), 2U);
    EXPECT_EQ(actual[0][3].AsInt64() + actual[1][3].AsInt64(), 201);
  }

  // Subcase 2: build_tile with selection disables use_resident_int64.
  {
    OocHashJoinSpec spec;
    spec.left_schema = probe_schema;
    spec.right_schema = build_schema;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.kind = JoinKind::kInner;
    auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
    auto build_sink = std::make_shared<OocHashBuildSink>(jctx, "Build");
    const std::vector<uint32_t> sel = {0, 1};
    class SelBuildTestSource final : public PipelineSource {
     public:
      SelBuildTestSource(std::shared_ptr<OocHashJoinContext> jc,
                         const std::vector<uint32_t>* sel_ptr,
                         std::shared_ptr<PipelineSource> inner)
          : jc_(std::move(jc)), sel_ptr_(sel_ptr), inner_(std::move(inner)) {}
      Status Open(PipelineContext* ctx) override {
        jc_->tuple_index_ready = false;
        if (jc_->build_tile.has_value()) {
          jc_->build_tile->SetSelection(
              sel_ptr_->data(), static_cast<uint32_t>(sel_ptr_->size()));
        }
        return inner_->Open(ctx);
      }
      StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena,
                              TileView* out, size_t max_rows) override {
        return inner_->NextTile(ctx, arena, out, max_rows);
      }
      [[nodiscard]] std::string Describe() const override { return "SelWrap"; }
      void Explain(std::ostream& out, int /*indent*/) const override {
        out << "SelWrap\n";
      }
      void DumpExplain(std::ostream& out, int indent) const override {
        Explain(out, indent);
      }

     private:
      std::shared_ptr<OocHashJoinContext> jc_;
      const std::vector<uint32_t>* sel_ptr_{nullptr};
      std::shared_ptr<PipelineSource> inner_;
    };
    auto dhj_state = std::make_shared<OocDhjState>(
        jctx, std::nullopt, probe_schema.ColumnCount(),
        build_schema.ColumnCount(), lookup_schema.ColumnCount());
    auto dhj_lookup = std::make_shared<OocDhjLookupSource>(
        dhj_state, std::make_shared<RowVectorSource>(probe_rows),
        std::vector<std::shared_ptr<PipelineOperator>>{});
    auto mock_lookup =
        std::make_shared<MockDhjLookupSource>(dhj_lookup, lookup_rows, nullptr);
    auto dhj_expand = std::make_shared<OocDhjExpandSource>(
        dhj_state, mock_lookup, probe_schema, build_schema, lookup_schema);
    PipelineGraph g;
    g.output_schema = probe_schema + build_schema + lookup_schema;
    g.requested_dop = 1;
    g.stages.push_back(
        PipelineStage{.id = 0,
                      .name = "Build",
                      .source = std::make_shared<RowVectorSource>(build_rows),
                      .operators = {},
                      .sink = build_sink,
                      .output_binding = nullptr});
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "Probe",
        .source = std::make_shared<SelBuildTestSource>(jctx, &sel, dhj_expand),
        .operators = {},
        .sink = nullptr,
        .output_binding = nullptr});

    PipelineExecutor exec(nullptr, std::move(g));
    const std::vector<Row> actual = DrainExecutor(&exec);

    ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
    EXPECT_FALSE(dhj_state->use_resident_tuple);
    EXPECT_FALSE(dhj_state->use_resident_int64);
    EXPECT_FALSE(dhj_state->resident_guard.has_value());
    ASSERT_EQ(actual.size(), 2U);
    EXPECT_EQ(actual[0][3].AsInt64() + actual[1][3].AsInt64(), 201);
  }
}

namespace {

OocFreeJoinSpec MakeTriangleFreeJoinSpec(const Schema& edge_schema,
                                         Schema* out_schema) {
  OocFreeJoinSpec spec;
  spec.num_vars = 3;
  spec.atoms.push_back(OocFreeJoinSpec::Atom{
      .schema = edge_schema, .key_slots = {0, 1}, .key_vars = {0, 1}});
  spec.atoms.push_back(OocFreeJoinSpec::Atom{
      .schema = edge_schema, .key_slots = {0, 1}, .key_vars = {1, 2}});
  spec.atoms.push_back(OocFreeJoinSpec::Atom{
      .schema = edge_schema, .key_slots = {1, 0}, .key_vars = {0, 2}});
  spec.levels.push_back(
      OocFreeJoinSpec::Level{.vars = {0}, .cover_atom = 0, .probe_atoms = {2}});
  spec.levels.push_back(
      OocFreeJoinSpec::Level{.vars = {1}, .cover_atom = 0, .probe_atoms = {1}});
  spec.levels.push_back(
      OocFreeJoinSpec::Level{.vars = {2}, .cover_atom = 1, .probe_atoms = {2}});
  spec.output_map = {{0, 0}, {0, 1}, {1, 1}, {0, 2}, {1, 2}, {2, 2}};
  if (out_schema != nullptr) {
    *out_schema = Schema("tri", {Column("a", edge_schema.GetColumn(0).Type()),
                                 Column("b", edge_schema.GetColumn(1).Type()),
                                 Column("c", edge_schema.GetColumn(1).Type()),
                                 Column("w0", ValueType::kInt64),
                                 Column("w1", ValueType::kInt64),
                                 Column("w2", ValueType::kInt64)});
  }
  return spec;
}

}  // namespace

TEST(PipelineP3bTest, FreeJoinResidentTrieDuplicatesNullsStringsAndMultiTile) {
  const Schema edge_schema("e", {Column("src", ValueType::kVarChar),
                                 Column("dst", ValueType::kVarChar),
                                 Column("w", ValueType::kInt64)});
  const std::string s_nul("a\0b", 3);
  std::vector<Row> edges;
  // Hub with 12 duplicates per edge triggers sub-level hash table (> 8) and
  // > 1024 output rows (12^3 = 1728) to exercise multi-tile pause/resume.
  for (int64_t i = 0; i < 12; ++i) {
    edges.emplace_back(std::vector<Value>{Value(std::string("")),
                                          Value(std::string(s_nul)), Value(i)});
    edges.emplace_back(std::vector<Value>{Value(std::string(s_nul)),
                                          Value(std::string("c")), Value(i)});
    edges.emplace_back(std::vector<Value>{Value(std::string("c")),
                                          Value(std::string("")), Value(i)});
  }
  edges.emplace_back(
      std::vector<Value>{Value(), Value(std::string("c")), Value(int64_t{99})});
  edges.emplace_back(std::vector<Value>{Value(std::string("c")), Value(),
                                        Value(int64_t{100})});
  Schema out_schema;
  OocFreeJoinSpec spec = MakeTriangleFreeJoinSpec(edge_schema, &out_schema);
  auto state = std::make_shared<OocFreeJoinState>(spec);
  PipelineGraph g;
  g.output_schema = out_schema;
  g.requested_dop = 1;
  for (size_t a = 0; a < 3; ++a) {
    g.stages.push_back(
        PipelineStage{.id = a,
                      .name = "FjBuild",
                      .source = std::make_shared<RowVectorSource>(edges),
                      .operators = {},
                      .sink = std::make_shared<OocFreeJoinAtomSink>(state, a),
                      .output_binding = nullptr});
  }
  g.stages.push_back(PipelineStage{
      .id = 3,
      .name = "FjProbe",
      .source = std::make_shared<OocFreeJoinSource>(state, "FreeJoin"),
      .operators = {},
      .sink = nullptr,
      .output_binding = nullptr});

  PipelineExecutor exec(nullptr, std::move(g));
  const std::vector<Row> actual = DrainExecutor(&exec);

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  EXPECT_FALSE(state->used_fallback.load());
  // All 3 rotations of the directed 3-cycle match symmetrically (3 * 12^3).
  ASSERT_EQ(actual.size(), 5184U);
  int64_t rot0 = 0;
  int64_t rot1 = 0;
  int64_t rot2 = 0;
  int64_t sum_w = 0;
  for (const Row& r : actual) {
    const std::string_view a = r[0].AsStringView();
    const std::string_view b = r[1].AsStringView();
    const std::string_view c = r[2].AsStringView();
    if (a == "" && b == s_nul && c == "c") {
      ++rot0;
    } else if (a == s_nul && b == "c" && c == "") {
      ++rot1;
    } else if (a == "c" && b == "" && c == s_nul) {
      ++rot2;
    } else {
      ADD_FAILURE() << "unexpected cycle rotation";
    }
    sum_w += r[3].AsInt64() + r[4].AsInt64() + r[5].AsInt64();
  }
  EXPECT_EQ(rot0, 1728);
  EXPECT_EQ(rot1, 1728);
  EXPECT_EQ(rot2, 1728);
  EXPECT_EQ(sum_w, 5184 * 3 * 11 / 2);
}

TEST(PipelineP3bTest, FreeJoinForcedSpillFallbackAndEmptyAtom) {
  const Schema edge_schema(
      "e", {Column("src", ValueType::kInt64), Column("dst", ValueType::kInt64),
            Column("w", ValueType::kInt64)});
  std::vector<Row> edges;
  for (int64_t i = 0; i < 4; ++i) {
    edges.emplace_back(
        std::vector<Value>{Value(int64_t{0}), Value(int64_t{1}), Value(i)});
    edges.emplace_back(
        std::vector<Value>{Value(int64_t{1}), Value(int64_t{2}), Value(i)});
    edges.emplace_back(
        std::vector<Value>{Value(int64_t{2}), Value(int64_t{0}), Value(i)});
  }
  edges.emplace_back(
      std::vector<Value>{Value(), Value(int64_t{1}), Value(int64_t{99})});

  // Subcase 1: forced spill routes seamlessly through OocAdaptiveHashProbe.
  {
    const TestKnobsGuard knobs(8ULL << 10, /*force_spill=*/true);
    Schema out_schema;
    OocFreeJoinSpec spec = MakeTriangleFreeJoinSpec(edge_schema, &out_schema);
    auto state = std::make_shared<OocFreeJoinState>(spec);
    PipelineGraph g;
    g.output_schema = out_schema;
    g.requested_dop = 1;
    for (size_t a = 0; a < 3; ++a) {
      g.stages.push_back(
          PipelineStage{.id = a,
                        .name = "FjBuild",
                        .source = std::make_shared<RowVectorSource>(edges),
                        .operators = {},
                        .sink = std::make_shared<OocFreeJoinAtomSink>(state, a),
                        .output_binding = nullptr});
    }
    g.stages.push_back(PipelineStage{
        .id = 3,
        .name = "FjProbe",
        .source = std::make_shared<OocFreeJoinSource>(state, "FreeJoin"),
        .operators = {},
        .sink = nullptr,
        .output_binding = nullptr});

    PipelineExecutor exec(nullptr, std::move(g));
    const std::vector<Row> actual = DrainExecutor(&exec);

    ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
    EXPECT_TRUE(state->used_fallback.load());
    // All 3 rotations of the directed 3-cycle match symmetrically (3 * 4^3).
    ASSERT_EQ(actual.size(), 192U);
    int64_t rot0 = 0;
    int64_t rot1 = 0;
    int64_t rot2 = 0;
    int64_t sum_w = 0;
    for (const Row& r : actual) {
      const int64_t a = r[0].AsInt64();
      const int64_t b = r[1].AsInt64();
      const int64_t c = r[2].AsInt64();
      if (a == 0 && b == 1 && c == 2) {
        ++rot0;
      } else if (a == 1 && b == 2 && c == 0) {
        ++rot1;
      } else if (a == 2 && b == 0 && c == 1) {
        ++rot2;
      } else {
        ADD_FAILURE() << "unexpected cycle rotation: (" << a << "," << b << ","
                      << c << ")";
      }
      sum_w += r[3].AsInt64() + r[4].AsInt64() + r[5].AsInt64();
    }
    EXPECT_EQ(rot0, 64);
    EXPECT_EQ(rot1, 64);
    EXPECT_EQ(rot2, 64);
    EXPECT_EQ(sum_w, 192 * 3 * 3 / 2);
  }

  // Subcase 2: empty atom short-circuits cleanly.
  {
    Schema out_schema;
    OocFreeJoinSpec spec = MakeTriangleFreeJoinSpec(edge_schema, &out_schema);
    auto state = std::make_shared<OocFreeJoinState>(spec);
    PipelineGraph g;
    g.output_schema = out_schema;
    g.requested_dop = 1;
    for (size_t a = 0; a < 3; ++a) {
      g.stages.push_back(
          PipelineStage{.id = a,
                        .name = "FjBuild",
                        .source = std::make_shared<RowVectorSource>(
                            a == 1 ? std::vector<Row>{} : edges),
                        .operators = {},
                        .sink = std::make_shared<OocFreeJoinAtomSink>(state, a),
                        .output_binding = nullptr});
    }
    g.stages.push_back(PipelineStage{
        .id = 3,
        .name = "FjProbe",
        .source = std::make_shared<OocFreeJoinSource>(state, "FreeJoin"),
        .operators = {},
        .sink = nullptr,
        .output_binding = nullptr});

    PipelineExecutor exec(nullptr, std::move(g));
    const std::vector<Row> actual = DrainExecutor(&exec);

    ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
    EXPECT_TRUE(actual.empty());
    EXPECT_TRUE(state->released.load());
  }
}

TEST(PipelineP3bTest, FreeJoinSqlEndToEndTriangleAnd4Clique) {
  const std::string db_name = "p5_fj_sql_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit db_cleanup([&db] { db->DeleteAll(); });
  SqlEngine eng(*db);
  auto run = [&](const std::string& sql) {
    TransactionContext tx = db->BeginContext();
    auto exec_or = eng.Prepare(tx, sql);
    ASSERT_TRUE(exec_or.HasValue()) << sql << ": " << exec_or.GetStatus();
    (void)DrainExecutor(exec_or.Value().get());
    ASSERT_EQ(exec_or.Value()->GetStatus(), Status::kSuccess) << sql;
    ASSERT_EQ(tx.PreCommit(), Status::kSuccess) << sql;
  };
  run("CREATE TABLE fj_e (id INT64 PRIMARY KEY, src INT64 NOT NULL, "
      "dst INT64 NOT NULL, w INT64 NOT NULL)");
  constexpr int kH = 200;
  constexpr int kT = 100;
  constexpr int kK = 10;
  int eid = 0;
  std::ostringstream ins;
  ins << "INSERT INTO fj_e VALUES ";
  auto emit = [&](int s, int d, int w) {
    if (eid > 0) ins << ",";
    ins << "(" << eid++ << "," << s << "," << d << "," << w << ")";
  };
  for (int i = 0; i < kH; ++i) {
    emit(10000 + i, 0, 1);
    emit(0, 20000 + i, 1);
  }
  int64_t expected_cnt = 0;
  int64_t expected_sum = 0;
  for (int i = 0; i < kT; ++i) {
    const int u = 3 * i + 1;
    const int v = 3 * i + 2;
    const int w = 3 * i + 3;
    const int w0 = (i % 7) + 1;
    const int w1 = (i % 11) + 1;
    const int w2 = (i % 13) + 1;
    emit(u, v, w0);
    emit(v, w, w1);
    emit(w, u, w2);
    expected_cnt += 3;
    expected_sum += 3 * (w0 + w1 + w2);
  }
  for (int i = 0; i < kK; ++i) {
    const int u = 3 * kT + 2 * i;
    const int v = 3 * kT + 2 * i + 1;
    const int w0 = (i % 5) + 1;
    const int w1 = (i % 7) + 1;
    const int w2 = (i % 9) + 1;
    emit(0, u, w0);
    emit(u, v, w1);
    emit(v, 0, w2);
    expected_cnt += 3;
    expected_sum += 3 * (w0 + w1 + w2);
  }
  run(ins.str());
  run("ANALYZE TABLE fj_e");
  const std::string q_tri =
      "SELECT COUNT(*), COALESCE(SUM(e1.w + e2.w + e3.w), 0) "
      "FROM fj_e e1 "
      "JOIN fj_e e2 ON e1.dst = e2.src "
      "JOIN fj_e e3 ON e2.dst = e3.src AND e3.dst = e1.src";

  TransactionContext tx1 = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Executor, exec1, eng.Prepare(tx1, q_tri));
  const std::vector<Row> rows1 = DrainExecutor(exec1.get());
  ASSERT_EQ(exec1->GetStatus(), Status::kSuccess);
  ASSERT_EQ(rows1.size(), 1U);
  EXPECT_EQ(rows1[0][0].AsInt64(), expected_cnt);
  EXPECT_EQ(rows1[0][1].AsInt64(), expected_sum);

  TransactionContext tx2 = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Executor, ex_exec,
                        eng.Prepare(tx2, "EXPLAIN ANALYZE " + q_tri));
  const std::vector<Row> ex_rows = DrainExecutor(ex_exec.get());
  ASSERT_EQ(ex_exec->GetStatus(), Status::kSuccess);
  std::string ex_text;
  for (const Row& r : ex_rows) {
    ex_text += r[0].AsString();
    ex_text += '\n';
  }
  EXPECT_NE(ex_text.find("FreeJoin (atoms=3, levels=3, mode=trie"),
            std::string::npos)
      << ex_text;

  // Oriented 6-edge 4-clique on skewed hub.
  run("CREATE TABLE fc_e (id INT64 PRIMARY KEY, src INT64 NOT NULL, "
      "dst INT64 NOT NULL, w INT64 NOT NULL)");
  int cid = 0;
  std::ostringstream ins_c;
  ins_c << "INSERT INTO fc_e VALUES ";
  auto emit_c = [&](int s, int d, int w) {
    if (cid > 0) ins_c << ",";
    ins_c << "(" << cid++ << "," << s << "," << d << "," << w << ")";
  };
  constexpr int kC = 40;
  constexpr int kH4 = 60;
  constexpr int kK4 = 5;
  int64_t expected_cc = 0;
  int64_t expected_cs = 0;
  for (int i = 0; i < kC; ++i) {
    const int v[4] = {4 * i + 1, 4 * i + 2, 4 * i + 3, 4 * i + 4};
    int64_t wsum = 0;
    for (int a = 0; a < 4; ++a) {
      for (int b = a + 1; b < 4; ++b) {
        const int w = ((i + a + b) % 11) + 1;
        emit_c(v[a], v[b], w);
        wsum += w;
      }
    }
    ++expected_cc;
    expected_cs += wsum;
  }
  for (int i = 0; i < kH4; ++i) {
    emit_c(0, 5000 + i, 1);
    emit_c(5000 + i, 9000 + i, 1);
  }
  for (int i = 0; i < kK4; ++i) {
    const int v[4] = {0, 12000 + 3 * i, 12000 + 3 * i + 1, 12000 + 3 * i + 2};
    int64_t wsum = 0;
    for (int a = 0; a < 4; ++a) {
      for (int b = a + 1; b < 4; ++b) {
        const int w = ((i + a * 2 + b) % 13) + 1;
        emit_c(v[a], v[b], w);
        wsum += w;
      }
    }
    ++expected_cc;
    expected_cs += wsum;
  }
  run(ins_c.str());
  run("ANALYZE TABLE fc_e");
  const std::string q_4c =
      "SELECT COUNT(*), COALESCE(SUM(e12.w + e13.w + e14.w + e23.w + e24.w + "
      "e34.w), 0) "
      "FROM fc_e e12 "
      "JOIN fc_e e13 ON e12.src = e13.src "
      "JOIN fc_e e14 ON e12.src = e14.src "
      "JOIN fc_e e23 ON e12.dst = e23.src AND e13.dst = e23.dst "
      "JOIN fc_e e24 ON e12.dst = e24.src AND e14.dst = e24.dst "
      "JOIN fc_e e34 ON e13.dst = e34.src AND e14.dst = e34.dst";

  TransactionContext tx3 = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Executor, exec3, eng.Prepare(tx3, q_4c));
  const std::vector<Row> rows3 = DrainExecutor(exec3.get());
  ASSERT_EQ(exec3->GetStatus(), Status::kSuccess);
  ASSERT_EQ(rows3.size(), 1U);
  EXPECT_EQ(rows3[0][0].AsInt64(), expected_cc);
  EXPECT_EQ(rows3[0][1].AsInt64(), expected_cs);

  TransactionContext tx4 = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Executor, ex_exec4,
                        eng.Prepare(tx4, "EXPLAIN ANALYZE " + q_4c));
  const std::vector<Row> ex_rows4 = DrainExecutor(ex_exec4.get());
  ASSERT_EQ(ex_exec4->GetStatus(), Status::kSuccess);
  std::string ex_text4;
  for (const Row& r : ex_rows4) {
    ex_text4 += r[0].AsString();
    ex_text4 += '\n';
  }
  EXPECT_NE(ex_text4.find("FreeJoin (atoms="), std::string::npos) << ex_text4;
  EXPECT_NE(ex_text4.find(", mode=trie, output_rows="), std::string::npos)
      << ex_text4;
}

TEST(PipelineP3bTest, FreeJoinNumericDifferentScalesAndValidationErrors) {
  // Subcase 1: Numeric128 values with equal mathematical value but different
  // scales (1.0 vs 1.00) must hash identically and match on the resident trie.
  {
    const Schema edge_schema("en", {Column("src", ValueType::kNumeric),
                                    Column("dst", ValueType::kNumeric),
                                    Column("w", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(Numeric128, n1_s1, Numeric128::Parse("1.0", 18, 1));
    ASSIGN_OR_ASSERT_FAIL(Numeric128, n1_s2, Numeric128::Parse("1.00", 18, 2));
    ASSIGN_OR_ASSERT_FAIL(Numeric128, n2_s1, Numeric128::Parse("2.0", 18, 1));
    ASSIGN_OR_ASSERT_FAIL(Numeric128, n2_s3, Numeric128::Parse("2.000", 18, 3));
    ASSIGN_OR_ASSERT_FAIL(Numeric128, n3_s0, Numeric128::Parse("3", 18, 0));
    ASSIGN_OR_ASSERT_FAIL(Numeric128, n3_s2, Numeric128::Parse("3.00", 18, 2));
    ASSERT_NE(n1_s1.Scale(), n1_s2.Scale());
    ASSERT_EQ(n1_s1, n1_s2);
    const std::vector<Row> e0 = {Row(
        {Value::Numeric(n1_s1), Value::Numeric(n2_s1), Value(int64_t{10})})};
    const std::vector<Row> e1 = {Row(
        {Value::Numeric(n2_s3), Value::Numeric(n3_s0), Value(int64_t{20})})};
    const std::vector<Row> e2 = {Row(
        {Value::Numeric(n3_s2), Value::Numeric(n1_s2), Value(int64_t{30})})};
    const std::vector<std::vector<Row>> inputs = {e0, e1, e2};
    Schema out_schema;
    OocFreeJoinSpec spec = MakeTriangleFreeJoinSpec(edge_schema, &out_schema);
    auto state = std::make_shared<OocFreeJoinState>(spec);
    PipelineGraph g;
    g.output_schema = out_schema;
    g.requested_dop = 1;
    for (size_t a = 0; a < 3; ++a) {
      g.stages.push_back(
          PipelineStage{.id = a,
                        .name = "FjBuild",
                        .source = std::make_shared<RowVectorSource>(inputs[a]),
                        .operators = {},
                        .sink = std::make_shared<OocFreeJoinAtomSink>(state, a),
                        .output_binding = nullptr});
    }
    g.stages.push_back(PipelineStage{
        .id = 3,
        .name = "FjProbe",
        .source = std::make_shared<OocFreeJoinSource>(state, "FreeJoin"),
        .operators = {},
        .sink = nullptr,
        .output_binding = nullptr});

    PipelineExecutor exec(nullptr, std::move(g));
    const std::vector<Row> actual = DrainExecutor(&exec);

    ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
    EXPECT_FALSE(state->used_fallback.load());
    ASSERT_EQ(actual.size(), 1U);
    EXPECT_EQ(actual[0][3].AsInt64(), 10);
    EXPECT_EQ(actual[0][4].AsInt64(), 20);
    EXPECT_EQ(actual[0][5].AsInt64(), 30);
  }

  const Schema i_schema(
      "ei", {Column("src", ValueType::kInt64), Column("dst", ValueType::kInt64),
             Column("w", ValueType::kInt64)});
  const std::vector<Row> one_row = {
      Row({Value(int64_t{1}), Value(int64_t{2}), Value(int64_t{3})})};
  auto run_expect_invalid = [&](OocFreeJoinSpec bad_spec,
                                const Schema& out_schema) {
    auto state = std::make_shared<OocFreeJoinState>(std::move(bad_spec));
    PipelineGraph g;
    g.output_schema = out_schema;
    g.requested_dop = 1;
    for (size_t a = 0; a < 3; ++a) {
      g.stages.push_back(
          PipelineStage{.id = a,
                        .name = "FjBuild",
                        .source = std::make_shared<RowVectorSource>(one_row),
                        .operators = {},
                        .sink = std::make_shared<OocFreeJoinAtomSink>(state, a),
                        .output_binding = nullptr});
    }
    g.stages.push_back(PipelineStage{
        .id = 3,
        .name = "FjProbe",
        .source = std::make_shared<OocFreeJoinSource>(state, "FreeJoin"),
        .operators = {},
        .sink = nullptr,
        .output_binding = nullptr});

    PipelineExecutor exec(nullptr, std::move(g));
    (void)DrainExecutor(&exec);

    EXPECT_EQ(exec.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  };

  // Subcase 2: OOB output_map column fails closed.
  {
    Schema out_schema;
    OocFreeJoinSpec spec = MakeTriangleFreeJoinSpec(i_schema, &out_schema);
    spec.output_map[0] = {.atom = 0, .col = 99};
    run_expect_invalid(std::move(spec), out_schema);
  }

  // Subcase 3: duplicate key_vars within an atom fails closed.
  {
    Schema out_schema;
    OocFreeJoinSpec spec = MakeTriangleFreeJoinSpec(i_schema, &out_schema);
    spec.atoms[0].key_vars = {0, 0};
    run_expect_invalid(std::move(spec), out_schema);
  }
}

TEST(PipelineP3bTest, L1aUnderestimatedInputRowsDoesNotClampStageDop) {
  class UnknownCountParallelSource final : public PipelineSource {
   public:
    Status Open(PipelineContext* /*ctx*/) override { return Status::kSuccess; }
    Status OpenParallel(PipelineContext* /*ctx*/, size_t /*w*/) override {
      return Status::kSuccess;
    }
    [[nodiscard]] bool SupportsParallelPull() const noexcept override {
      return true;
    }
    [[nodiscard]] std::optional<size_t> MaxParallelWorkers(
        PipelineContext* /*ctx*/) override {
      return size_t{4};
    }
    StatusOr<bool> NextTile(PipelineContext* /*ctx*/, TileArena& /*arena*/,
                            TileView* /*out*/, size_t /*max_rows*/) override {
      return false;
    }
    [[nodiscard]] std::string Describe() const override {
      return "UnknownCountParallelSource";
    }
  };
  class RecordingParallelSink final : public PipelineSink {
   public:
    size_t observed_dop{0};
    Status Init(PipelineContext* /*ctx*/, size_t worker_count) override {
      observed_dop = worker_count;
      return Status::kSuccess;
    }
    [[nodiscard]] bool SupportsParallelConsume() const noexcept override {
      return true;
    }
    Status ConsumeTile(PipelineContext* /*ctx*/, size_t /*worker_id*/,
                       const TileView& /*input*/) override {
      return Status::kSuccess;
    }
    StatusOr<std::shared_ptr<PipelineSource>> Finalize(
        PipelineContext* /*ctx*/) override {
      return std::make_shared<UnknownCountParallelSource>();
    }
    [[nodiscard]] std::string Describe() const override {
      return "RecordingParallelSink";
    }
  };

  const Schema schema("s", {Column("k", ValueType::kInt64)});
  auto sink = std::make_shared<RecordingParallelSink>();
  PipelineGraph g;
  g.output_schema = schema;
  g.requested_dop = 4;
  g.stages.push_back(
      PipelineStage{.id = 0,
                    .name = "UnderestimatedBuild",
                    .source = std::make_shared<UnknownCountParallelSource>(),
                    .operators = {},
                    .sink = sink,
                    .output_binding = nullptr,
                    .estimated_input_rows = 10});
  g.stages.push_back(
      PipelineStage{.id = 1,
                    .name = "Output",
                    .source = std::make_shared<UnknownCountParallelSource>(),
                    .operators = {},
                    .sink = nullptr,
                    .output_binding = nullptr});

  PipelineExecutor exec(nullptr, std::move(g));
  (void)DrainExecutor(&exec);

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  EXPECT_EQ(sink->observed_dop, ParallelWorkerCount(4));
}

TEST(PipelineP3bTest,
     LazyCrossJoinOpenParallelMultiTileSerialFallbackKeepsRightRows) {
  class MultiTileRowSource final : public PipelineSource {
   public:
    explicit MultiTileRowSource(std::vector<std::vector<Row>> batches)
        : batches_(std::move(batches)) {}
    Status Open(PipelineContext* /*ctx*/) override {
      idx_ = 0;
      return Status::kSuccess;
    }
    StatusOr<bool> NextTile(PipelineContext* /*ctx*/, TileArena& arena,
                            TileView* out, size_t /*max_rows*/) override {
      if (idx_ >= batches_.size()) return false;
      const auto& rows = batches_[idx_++];
      const Schema s("l", {Column("a", ValueType::kInt64)});
      TileBuilder b;
      b.Reset(arena, s, static_cast<uint32_t>(rows.size()), false, true);
      for (const Row& r : rows) {
        RETURN_IF_FAIL(b.AppendRow(r, RowPosition{}));
      }
      RETURN_IF_FAIL(b.Finish(out));
      return true;
    }
    [[nodiscard]] std::string Describe() const override {
      return "MultiTileRowSource";
    }

   private:
    std::vector<std::vector<Row>> batches_;
    size_t idx_{0};
  };

  // Left yields [1, 16] rows across two tiles (total 17 > 16 broadcast cap,
  // hitting EOF during OpenParallel); right yields 3 rows.
  std::vector<Row> tile0 = {Row({Value(int64_t{0})})};
  std::vector<Row> tile1;
  for (int64_t i = 1; i <= 16; ++i) {
    tile1.emplace_back(std::vector<Value>{Value(i)});
  }
  std::vector<Row> right_rows;
  for (int64_t i = 100; i < 103; ++i) {
    right_rows.emplace_back(std::vector<Value>{Value(i)});
  }
  const Schema ls("l", {Column("a", ValueType::kInt64)});
  const Schema rs("r", {Column("b", ValueType::kInt64)});
  auto ctx_j = std::make_shared<OocCrossJoinContext>();
  ctx_j->kind = JoinKind::kInner;
  ctx_j->left_width = 1;
  ctx_j->right_width = 1;
  ctx_j->left_schema = ls;
  ctx_j->right_schema = rs;
  ctx_j->combined_schema = ls + rs;
  ctx_j->output_schema = ls + rs;
  auto src = std::make_shared<OocLazyCrossJoinSource>(
      ctx_j,
      OocSetOpInputStream{.source = std::make_shared<MultiTileRowSource>(
                              std::vector<std::vector<Row>>{tile0, tile1}),
                          .operators = {},
                          .schema = ls},
      OocSetOpInputStream{
          .source = std::make_shared<RowVectorSource>(right_rows),
          .operators = {},
          .schema = rs});
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  ASSERT_EQ(src->OpenParallel(&ctx, 2), Status::kSuccess);

  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  size_t total = 0;
  while (true) {
    arena.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, got, src->NextTile(&ctx, arena, &tile, 1024));
    if (!got) break;
    total += tile.Size();
  }

  EXPECT_EQ(total, 51U);
}

TEST(PipelineP3bTest,
     IEJoinOpenPropagatesNonPredicateErrorAndRejectsNonInnerResidual) {
  class FixedStatusExpr final : public ExpressionBase {
   public:
    explicit FixedStatusExpr(Status st) : st_(st) {}
    [[nodiscard]] TypeTag NodeKind() const override {
      return TypeTag::kInvalid;
    }
    [[nodiscard]] Value Evaluate(const Row& /*row*/,
                                 const Schema& /*schema*/) const override {
      return {};
    }
    [[nodiscard]] StatusOr<Value> TryEvaluate(
        const Row& /*row*/, const Schema& /*schema*/) const override {
      return st_;
    }
    [[nodiscard]] std::string ToString() const override { return "ERR()"; }
    void Dump(std::ostream& /*output*/) const override {}

   private:
    Status st_;
  };

  const Schema ls(
      "l", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Schema rs(
      "r", {Column("c", ValueType::kInt64), Column("d", ValueType::kInt64)});
  const Schema combined = ls + rs;
  const std::vector<Row> one_row = {
      Row({Value(int64_t{1}), Value(int64_t{2})})};

  // Subcase 1: non-predicate EvalKey2 error propagates even with empty left.
  {
    auto src = std::make_shared<OocIEJoinSource>(
        OocSetOpInputStream{
            .source = std::make_shared<RowVectorSource>(std::vector<Row>{}),
            .operators = {},
            .schema = ls},
        OocSetOpInputStream{
            .source = std::make_shared<RowVectorSource>(one_row),
            .operators = {},
            .schema = rs},
        0, 0, BinaryOperation::kLessThan,
        std::make_shared<ColumnValue>(ColumnName("l", "b")),
        std::make_shared<FixedStatusExpr>(Status::kQueryCanceled),
        BinaryOperation::kGreaterThan, Expression{}, ls, rs, combined,
        JoinKind::kInner, 2, 2, combined, /*has_extra_residual=*/false);
    PipelineContext ctx(nullptr, QueryMemoryGrant{});

    EXPECT_EQ(src->Open(&ctx), Status::kQueryCanceled);
  }

  // Subcase 2: non-INNER IEJoin with extra residual fails closed.
  {
    auto src = std::make_shared<OocIEJoinSource>(
        OocSetOpInputStream{
            .source = std::make_shared<RowVectorSource>(one_row),
            .operators = {},
            .schema = ls},
        OocSetOpInputStream{
            .source = std::make_shared<RowVectorSource>(one_row),
            .operators = {},
            .schema = rs},
        0, 0, BinaryOperation::kLessThan,
        std::make_shared<ColumnValue>(ColumnName("l", "b")),
        std::make_shared<ColumnValue>(ColumnName("r", "d")),
        BinaryOperation::kGreaterThan, Expression{}, ls, rs, combined,
        JoinKind::kLeftOuter, 2, 2, combined, /*has_extra_residual=*/true);
    PipelineContext ctx(nullptr, QueryMemoryGrant{});

    EXPECT_EQ(src->Open(&ctx).GetCode(), StatusCode::kNotImplemented);
  }
}

TEST(PipelineP3bTest, IncrementalSortRetryAfterFirstRowErrorDoesNotSkipRow) {
  class FailOnceExpr final : public ExpressionBase {
   public:
    FailOnceExpr(std::atomic<bool>* should_fail, ColumnName col)
        : should_fail_(should_fail), col_(std::move(col)) {}
    [[nodiscard]] TypeTag NodeKind() const override {
      return TypeTag::kInvalid;
    }
    [[nodiscard]] Value Evaluate(const Row& row,
                                 const Schema& schema) const override {
      const int off = schema.Offset(col_);
      return off >= 0 ? row[static_cast<size_t>(off)] : Value();
    }
    [[nodiscard]] StatusOr<Value> TryEvaluate(
        const Row& row, const Schema& schema) const override {
      if (should_fail_->exchange(false)) {
        return Status::kMemoryLimitExceeded;
      }
      return Evaluate(row, schema);
    }
    [[nodiscard]] tinylamb::Type ResultType(
        const Schema& /*schema*/) const override {
      return {TypeTag::kBigInt};
    }
    [[nodiscard]] std::string ToString() const override {
      return "FAIL_ONCE()";
    }
    void Dump(std::ostream& /*output*/) const override {}

   private:
    std::atomic<bool>* should_fail_;
    ColumnName col_;
  };

  const Schema schema(
      "t", {Column("p", ValueType::kInt64), Column("s", ValueType::kInt64)});
  const std::vector<Row> rows = {
      Row({Value(int64_t{1}), Value(int64_t{20})}),
      Row({Value(int64_t{1}), Value(int64_t{10})}),
      Row({Value(int64_t{2}), Value(int64_t{30})}),
  };
  std::atomic<bool> fail_once{true};
  std::vector<OocSortSink::KeySpec> prefix = {
      OocSortSink::KeySpec{.expression = {}, .column_slot = 0}};
  std::vector<OocSortSink::KeySpec> suffix = {OocSortSink::KeySpec{
      .expression =
          std::make_shared<FailOnceExpr>(&fail_once, ColumnName("t", "s")),
      .ascending = true}};
  auto src = std::make_shared<IncrementalSortSource>(
      std::make_shared<RowVectorSource>(rows),
      std::vector<std::shared_ptr<PipelineOperator>>{}, schema, prefix, suffix);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  ASSERT_EQ(src->Open(&ctx), Status::kSuccess);

  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  const StatusOr<bool> first = src->NextTile(&ctx, arena, &tile, 1024);
  ASSERT_FALSE(first.HasValue());
  EXPECT_EQ(first.GetStatus(), Status::kMemoryLimitExceeded);

  std::vector<std::pair<int64_t, int64_t>> out;
  while (true) {
    arena.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, got, src->NextTile(&ctx, arena, &tile, 1024));
    if (!got) break;
    for (uint32_t i = 0; i < tile.Size(); ++i) {
      const Row r = tile.RowAt(i);
      out.emplace_back(r[0].AsInt64(), r[1].AsInt64());
    }
  }

  ASSERT_EQ(out.size(), 3U);
  EXPECT_EQ(out[0], (std::pair<int64_t, int64_t>{1, 10}));
  EXPECT_EQ(out[1], (std::pair<int64_t, int64_t>{1, 20}));
  EXPECT_EQ(out[2], (std::pair<int64_t, int64_t>{2, 30}));
}

TEST(PipelineP3bTest, ValidateMarkSingleSpecRejectsInvalidNullAwareAnti) {
  const Schema s2(
      "s", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  auto make_bad_spec = [&]() {
    OocHashJoinSpec spec;
    spec.kind = JoinKind::kNullAwareAnti;
    spec.left_schema = s2;
    spec.right_schema = s2;
    spec.left_cols = {0};
    spec.right_cols = {0};
    return spec;
  };
  auto check_invalid = [&](OocHashJoinSpec spec) {
    auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
    OocHashBuildSink sink(jctx, "BadNaa");
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    EXPECT_EQ(sink.Init(&ctx, 1).GetCode(), StatusCode::kInvalidArgument);
  };

  {
    auto spec = make_bad_spec();
    spec.left_cols = {0, 1};
    spec.right_cols = {0, 1};
    check_invalid(std::move(spec));
  }
  {
    auto spec = make_bad_spec();
    spec.key_null_safe = {true};
    check_invalid(std::move(spec));
  }
  {
    auto spec = make_bad_spec();
    spec.residual_predicate = ConstantValueExp(Value(int64_t{1}));
    check_invalid(std::move(spec));
  }
  {
    auto spec = make_bad_spec();
    spec.build_left = true;
    check_invalid(std::move(spec));
  }
}

TEST(PipelineP3bTest, GraceChunkedSkewSemiMarkSingleUnderTightSpill) {
  const TestKnobsGuard knobs(8ULL << 10, /*force_spill=*/true);
  const Schema ls(
      "l", {Column("k", ValueType::kInt64), Column("p", ValueType::kInt64)});
  const Schema rs(
      "r", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  std::vector<Row> left_rows;
  for (int64_t i = 0; i < 16; ++i) {
    left_rows.emplace_back(std::vector<Value>{Value(int64_t{1}), Value(i)});
  }
  std::vector<Row> right_rows;
  for (int64_t i = 0; i < 64; ++i) {
    right_rows.emplace_back(std::vector<Value>{Value(int64_t{1}), Value(i)});
  }
  auto run_join = [&](JoinKind kind) {
    OocHashJoinSpec spec;
    spec.kind = kind;
    spec.left_schema = ls;
    spec.right_schema = rs;
    spec.left_cols = {0};
    spec.right_cols = {0};
    auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
    PipelineGraph g;
    g.requested_dop = 1;
    g.stages.push_back(
        PipelineStage{.id = 0,
                      .name = "Build",
                      .source = std::make_shared<RowVectorSource>(right_rows),
                      .operators = {},
                      .sink = std::make_shared<OocHashBuildSink>(jctx, "Build"),
                      .output_binding = nullptr});
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "Probe",
        .source = std::make_shared<OocAdaptiveHashProbeSource>(
            jctx, std::make_shared<RowVectorSource>(left_rows),
            std::vector<std::shared_ptr<PipelineOperator>>{}, "Probe"),
        .operators = {},
        .sink = nullptr,
        .output_binding = nullptr});
    PipelineExecutor exec(nullptr, std::move(g));
    auto rows = DrainExecutor(&exec);
    return std::pair{exec.GetStatus(), std::move(rows)};
  };

  auto [semi_st, semi_rows] = run_join(JoinKind::kSemi);
  ASSERT_EQ(semi_st, Status::kSuccess);
  EXPECT_EQ(semi_rows.size(), 16U);

  auto [mark_st, mark_rows] = run_join(JoinKind::kMark);
  ASSERT_EQ(mark_st, Status::kSuccess);
  ASSERT_EQ(mark_rows.size(), 16U);
  for (const Row& r : mark_rows) {
    EXPECT_EQ(r[2].AsInt64(), 1);
  }

  auto [single_st, single_rows] = run_join(JoinKind::kSingle);
  EXPECT_EQ(single_st.GetCode(), StatusCode::kInvalidArgument);
  (void)single_rows;
}

TEST(PipelineP3bTest, SemiProbeIntakeRespectsTightGrant) {
  const Schema s("s", {Column("k", ValueType::kVarChar)});
  std::vector<Row> rows;
  for (int i = 0; i < 64; ++i) {
    rows.emplace_back(
        std::vector<Value>{Value(std::string(64, 'a') + std::to_string(i))});
  }
  OocHashJoinSpec spec;
  spec.kind = JoinKind::kInner;
  spec.left_schema = s;
  spec.right_schema = s;
  spec.left_cols = {0};
  spec.right_cols = {0};
  spec.semi_reduction = true;
  auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        QueryMemoryCoordinator::Global().AcquireGrant(
                            size_t{4096}, size_t{1024}));
  PipelineContext ctx(nullptr, std::move(grant));
  OocSemiProbeIntakeSink sink(jctx, "SemiIntake");
  ASSERT_EQ(sink.Init(&ctx, 1), Status::kSuccess);
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  TileBuilder b;
  b.Reset(arena, s, static_cast<uint32_t>(rows.size()), false, true);
  for (const Row& r : rows) {
    ASSERT_EQ(b.AppendRow(r, RowPosition{}), Status::kSuccess);
  }
  ASSERT_EQ(b.Finish(&tile), Status::kSuccess);
  ASSERT_EQ(sink.ConsumeTile(&ctx, 0, tile), Status::kSuccess);
  ASSERT_TRUE(sink.Finalize(&ctx).HasValue());
  EXPECT_TRUE(jctx->semi_intake_completed);
  EXPECT_EQ(jctx->semi_reduction_description, "fallback=domain_cap");
  EXPECT_EQ(jctx->semi_probe_domain, nullptr);

  // Also hit the Finalize Reserve(domain_keys_) branch: 70 distinct <=8B
  // keys consume 70 * (10 + 48) = 4060B <= 4096B during ConsumeTile, then
  // Finalize requires 70B more (4130B > 4096B) and must reset domain_.
  OocHashJoinSpec fspec;
  fspec.kind = JoinKind::kInner;
  fspec.left_schema = s;
  fspec.right_schema = s;
  fspec.left_cols = {0};
  fspec.right_cols = {0};
  fspec.semi_reduction = true;
  auto fjctx = std::make_shared<OocHashJoinContext>(std::move(fspec));
  fjctx->semi_probe_rescan = true;
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, fgrant,
                        QueryMemoryCoordinator::Global().AcquireGrant(
                            size_t{4096}, size_t{1024}));
  PipelineContext fctx(nullptr, std::move(fgrant));
  OocSemiProbeIntakeSink fsink(fjctx, "SemiIntakeFinalize");
  ASSERT_EQ(fsink.Init(&fctx, 1), Status::kSuccess);
  TileBuilder fb;
  TileView ftile;
  fb.Reset(arena, s, 70, false, true);
  for (int i = 0; i < 70; ++i) {
    ASSERT_EQ(
        fb.AppendRow(Row({Value("k" + std::to_string(i))}), RowPosition{}),
        Status::kSuccess);
  }
  ASSERT_EQ(fb.Finish(&ftile), Status::kSuccess);
  ASSERT_EQ(fsink.ConsumeTile(&fctx, 0, ftile), Status::kSuccess);
  ASSERT_TRUE(fsink.Finalize(&fctx).HasValue());
  EXPECT_TRUE(fjctx->semi_intake_completed);
  EXPECT_EQ(fjctx->semi_reduction_description, "fallback=domain_cap");
  EXPECT_EQ(fjctx->semi_probe_domain, nullptr);
  EXPECT_EQ(fjctx->semi_reduction_probe_keys, 0U);
}

TEST(PipelineP3bTest, TupleJoinIndexBuildHonorsCancellation) {
  const Schema schema("t", {Column("k", ValueType::kVarChar)});
  OocHashJoinSpec spec;
  spec.left_schema = schema;
  spec.right_schema = schema;
  spec.left_cols = {0};
  spec.right_cols = {0};
  spec.kind = JoinKind::kInner;
  auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
  jctx->planned_budget_bytes = size_t{16} << 20;
  OocHashBuildSink build_sink(jctx, "CancelTupleBuild");
  PipelineContext pctx(nullptr, QueryMemoryGrant{}, 2, {});
  ASSERT_EQ(build_sink.Init(&pctx, 1), Status::kSuccess);
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  TileBuilder b;
  b.Reset(arena, schema, 32, false, true);
  for (int i = 0; i < 32; ++i) {
    ASSERT_EQ(b.AppendRow(Row({Value("k" + std::to_string(i))}), RowPosition{}),
              Status::kSuccess);
  }
  ASSERT_EQ(b.Finish(&tile), Status::kSuccess);
  ASSERT_EQ(build_sink.ConsumeTile(&pctx, 0, tile), Status::kSuccess);

  Status finalize_status;
  {
    Transaction::ScopedThreadStatementDeadline expired_deadline(1);
    finalize_status = build_sink.Finalize(&pctx).GetStatus();
  }

  EXPECT_EQ(finalize_status.GetCode(), StatusCode::kQueryCanceled);
  EXPECT_FALSE(jctx->tuple_index_ready);
}

TEST(PipelineP3bTest, IEJoinMultiBlockUnderTightGrantMatchesOracle) {
  const Schema ls(
      "l", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("p", ValueType::kVarChar)});
  const Schema rs(
      "r", {Column("c", ValueType::kInt64), Column("d", ValueType::kInt64),
            Column("q", ValueType::kVarChar)});
  const Schema combined = ls + rs;
  std::vector<Row> left_rows;
  std::vector<Row> right_rows;
  for (int64_t i = 0; i < 20; ++i) {
    left_rows.emplace_back(std::vector<Value>{Value(i), Value(i * 2),
                                              Value(std::string(32, 'l'))});
  }
  for (int64_t j = 0; j < 120; ++j) {
    right_rows.emplace_back(std::vector<Value>{
        Value(j % 25), Value((j * 3) % 45), Value(std::string(512, 'r'))});
  }
  int64_t expected = 0;
  for (const Row& l : left_rows) {
    for (const Row& r : right_rows) {
      if (l[0].AsInt64() < r[0].AsInt64() && l[1].AsInt64() > r[1].AsInt64()) {
        ++expected;
      }
    }
  }
  auto src = std::make_shared<OocIEJoinSource>(
      OocSetOpInputStream{
          .source = std::make_shared<RowVectorSource>(left_rows),
          .operators = {},
          .schema = ls},
      OocSetOpInputStream{
          .source = std::make_shared<RowVectorSource>(right_rows),
          .operators = {},
          .schema = rs},
      0, 0, BinaryOperation::kLessThan,
      std::make_shared<ColumnValue>(ColumnName("l", "b")),
      std::make_shared<ColumnValue>(ColumnName("r", "d")),
      BinaryOperation::kGreaterThan, Expression{}, ls, rs, combined,
      JoinKind::kInner, 3, 3, combined, /*has_extra_residual=*/false);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        QueryMemoryCoordinator::Global().AcquireGrant(
                            size_t{40} << 10, size_t{36} << 10, 50));
  PipelineContext ctx(nullptr, std::move(grant));
  ASSERT_EQ(src->Open(&ctx), Status::kSuccess);
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  int64_t got_rows = 0;
  while (true) {
    arena.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, got, src->NextTile(&ctx, arena, &tile, 1024));
    if (!got) {
      break;
    }
    got_rows += static_cast<int64_t>(tile.Size());
  }
  EXPECT_EQ(got_rows, expected);
}

TEST(PipelineP3bTest, IEJoinKeepsPendingRowAcrossMemoryLimitRetry) {
  const Schema ls(
      "l", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Schema rs(
      "r", {Column("c", ValueType::kInt64), Column("d", ValueType::kInt64),
            Column("p", ValueType::kVarChar)});
  const Schema combined = ls + rs;
  std::vector<Row> left_rows;
  std::vector<Row> right_rows;
  for (int64_t i = 0; i < 16; ++i) {
    left_rows.emplace_back(std::vector<Value>{Value(i), Value(i * 2)});
  }
  for (int64_t j = 0; j < 24; ++j) {
    right_rows.emplace_back(std::vector<Value>{Value(j), Value((j * 3) % 30),
                                               Value(std::string(3072, 'r'))});
  }
  int64_t expected = 0;
  for (const Row& l : left_rows) {
    for (const Row& r : right_rows) {
      if (l[0].AsInt64() < r[0].AsInt64() && l[1].AsInt64() > r[1].AsInt64()) {
        ++expected;
      }
    }
  }
  ASSERT_GT(expected, 0);

  // Exhaust the grant right after Open() so LoadNextRightBlock
  // deterministically hits 53200 while block_r_ is empty: once on cap_delta
  // (hold == avail) and once on row 0's entry_charge (leaving just enough for
  // cap_delta only).
  for (bool fail_on_entry_charge : {false, true}) {
    const TestKnobsGuard knobs(size_t{256} << 10);
    auto src = std::make_shared<OocIEJoinSource>(
        OocSetOpInputStream{
            .source = std::make_shared<RowVectorSource>(left_rows),
            .operators = {},
            .schema = ls},
        OocSetOpInputStream{
            .source = std::make_shared<RowVectorSource>(right_rows),
            .operators = {},
            .schema = rs},
        0, 0, BinaryOperation::kLessThan,
        std::make_shared<ColumnValue>(ColumnName("l", "b")),
        std::make_shared<ColumnValue>(ColumnName("r", "d")),
        BinaryOperation::kGreaterThan, Expression{}, ls, rs, combined,
        JoinKind::kInner, 2, 3, combined, /*has_extra_residual=*/false);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          QueryMemoryCoordinator::Global().AcquireGrant(
                              size_t{256} << 10, size_t{64} << 10, 50));
    PipelineContext ctx(nullptr, std::move(grant));
    ASSERT_EQ(src->Open(&ctx), Status::kSuccess);
    const size_t avail = ctx.grant.GrantedBytes() - ctx.grant.UsedBytes();
    // On entry_charge test, leave room for the initial 16-entry capacity bump
    // (16 * sizeof(RightEntry) <= 2 KiB) but not the 3 KiB row payload charge.
    const size_t leave = fail_on_entry_charge ? size_t{2048} : size_t{0};
    const size_t hold = avail > leave ? (avail - leave) : 0;
    if (hold > 0) {
      ASSERT_TRUE(ctx.grant.TryConsume(hold));
    }
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView tile;
    const StatusOr<bool> first = src->NextTile(&ctx, arena, &tile, 1024);
    ASSERT_FALSE(first.HasValue()) << "entry=" << fail_on_entry_charge;
    EXPECT_EQ(first.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded)
        << "entry=" << fail_on_entry_charge;
    if (hold > 0) {
      ctx.grant.ReleaseConsumed(hold);
    }

    int64_t got_rows = 0;
    while (true) {
      arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, got, src->NextTile(&ctx, arena, &tile, 1024));
      if (!got) {
        break;
      }
      got_rows += static_cast<int64_t>(tile.Size());
    }
    EXPECT_EQ(got_rows, expected) << "entry=" << fail_on_entry_charge;
  }
}

TEST(PipelineP3bTest, SortAndDistinctShareOpBudgetAcrossSkewedWorkers) {
  constexpr size_t kOpBudget = size_t{256} << 10;
  constexpr size_t kDop = 8;
  const Schema schema("SkewBudget", {Column("k", ValueType::kInt64),
                                     Column("v", ValueType::kInt64)});
  std::vector<Row> sort_rows;
  // ~3000 rows exceeds the old 32 KiB (256 KiB / 8) per-worker slice while
  // keeping tuple bytes + TryFinalizeTupleSort scratch under the 256 KiB op
  // budget.
  sort_rows.reserve(3000);
  for (int64_t i = 0; i < 3000; ++i) {
    sort_rows.emplace_back(std::vector<Value>{Value(3000 - i), Value(i)});
  }
  {
    const TestKnobsGuard knobs(kOpBudget);
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, kDop);
    OocSortSink sink({OocSortSink::KeySpec{.expression = nullptr,
                                           .ascending = true,
                                           .nulls_first = std::nullopt,
                                           .collation = Collation::kNone,
                                           .column_slot = 0}},
                     schema);
    ASSERT_SUCCESS(sink.Init(&ctx, kDop));
    RowVectorSource src(sort_rows);
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView tile;
    while (true) {
      arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, got, src.NextTile(&ctx, arena, &tile, 1024));
      if (!got) {
        break;
      }
      ASSERT_SUCCESS(sink.ConsumeTile(&ctx, /*worker_id=*/0, tile));
    }
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out,
                          sink.Finalize(&ctx));
    EXPECT_FALSE(sink.Spilled());
    EXPECT_EQ(ctx.spill_store.Stats().bytes_written, 0U);
    size_t got_rows = 0;
    while (true) {
      arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, got, out->NextTile(&ctx, arena, &tile, 1024));
      if (!got) {
        break;
      }
      got_rows += tile.Size();
    }
    EXPECT_EQ(got_rows, sort_rows.size());
  }

  // 2-worker OocSortSink Top-N (ExternalSorter path) must enforce the shared
  // op budget across workers even on an unlimited grant.
  {
    const TestKnobsGuard sort_knobs(size_t{128} << 10);
    std::vector<Row> w0_sort;
    std::vector<Row> w1_sort;
    w0_sort.reserve(900);
    w1_sort.reserve(900);
    for (int64_t i = 0; i < 900; ++i) {
      w0_sort.emplace_back(std::vector<Value>{Value(900 - i), Value(i)});
      w1_sort.emplace_back(std::vector<Value>{Value(1800 - i), Value(i)});
    }
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 4);
    OocSortSink sink({OocSortSink::KeySpec{.expression = nullptr,
                                           .ascending = true,
                                           .nulls_first = std::nullopt,
                                           .collation = Collation::kNone,
                                           .column_slot = 0}},
                     schema, /*limit=*/2000);
    ASSERT_SUCCESS(sink.Init(&ctx, 4));
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView tile;
    auto feed = [&](size_t worker_id, const std::vector<Row>& rows) {
      TileArena local_arena(nullptr, TileArenaBilling::kExternallyAccounted);
      TileView local_tile;
      RowVectorSource src(rows);
      while (true) {
        local_arena.Reset();
        ASSIGN_OR_ASSERT_FAIL(
            bool, got, src.NextTile(&ctx, local_arena, &local_tile, 1024));
        if (!got) {
          break;
        }
        ASSERT_SUCCESS(sink.ConsumeTile(&ctx, worker_id, local_tile));
      }
    };
    ASSERT_SUCCESS(RunParallelTasks(2, [&](size_t tid) {
      if (tid == 0) {
        feed(0, w0_sort);
      } else {
        feed(1, w1_sort);
      }
    }));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out,
                          sink.Finalize(&ctx));
    EXPECT_TRUE(sink.Spilled());
    EXPECT_GT(ctx.spill_store.Stats().bytes_written, 0U);
    std::vector<int64_t> got_keys;
    while (true) {
      arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, got, out->NextTile(&ctx, arena, &tile, 1024));
      if (!got) {
        break;
      }
      for (uint32_t r = 0; r < tile.Size(); ++r) {
        got_keys.push_back(tile.RowAt(r)[0].AsInt64());
      }
    }
    EXPECT_EQ(got_keys.size(), w0_sort.size() + w1_sort.size());
    EXPECT_TRUE(std::ranges::is_sorted(got_keys));
  }

  // Multi-block tuple-sort abort/drain via OnSpillRequested must release tuple
  // bytes before AddTile reserves (SORT-D1) and emit exact sorted order.
  {
    const TestKnobsGuard knobs(size_t{256} << 10);
    std::vector<Row> drain_rows;
    drain_rows.reserve(6000);
    for (int64_t i = 0; i < 6000; ++i) {
      drain_rows.emplace_back(std::vector<Value>{Value(6000 - i), Value(i)});
    }
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 2);
    OocSortSink sink({OocSortSink::KeySpec{.expression = nullptr,
                                           .ascending = true,
                                           .nulls_first = std::nullopt,
                                           .collation = Collation::kNone,
                                           .column_slot = 0}},
                     schema);
    ASSERT_SUCCESS(sink.Init(&ctx, 2));
    RowVectorSource src(drain_rows);
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView tile;
    bool drained_once = false;
    while (true) {
      arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, got, src.NextTile(&ctx, arena, &tile, 512));
      if (!got) {
        break;
      }
      ASSERT_SUCCESS(sink.ConsumeTile(&ctx, /*worker_id=*/0, tile));
      if (!drained_once) {
        ASSERT_SUCCESS(sink.OnSpillRequested(&ctx, /*worker_id=*/0));
        drained_once = true;
      }
    }
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out,
                          sink.Finalize(&ctx));
    std::vector<int64_t> got_keys;
    while (true) {
      arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, got, out->NextTile(&ctx, arena, &tile, 1024));
      if (!got) {
        break;
      }
      for (uint32_t r = 0; r < tile.Size(); ++r) {
        got_keys.push_back(tile.RowAt(r)[0].AsInt64());
      }
    }
    ASSERT_EQ(got_keys.size(), drain_rows.size());
    EXPECT_TRUE(std::ranges::is_sorted(got_keys));
    EXPECT_EQ(got_keys.front(), 1);
    EXPECT_EQ(got_keys.back(), 6000);
  }

  // Destroying OocSortSink after Finalize() must remain safe while an
  // in-memory ExternalSorter inside SortedOutputSource still holds shared op
  // budget bytes.
  {
    const TestKnobsGuard knobs(kOpBudget);
    std::vector<Row> rows;
    rows.reserve(64);
    for (int64_t i = 0; i < 64; ++i) {
      rows.emplace_back(std::vector<Value>{Value(64 - i), Value(i)});
    }
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 2);
    auto sink = std::make_unique<OocSortSink>(
        std::vector<OocSortSink::KeySpec>{
            OocSortSink::KeySpec{.expression = nullptr,
                                 .ascending = true,
                                 .nulls_first = std::nullopt,
                                 .collation = Collation::kNone,
                                 .column_slot = 0}},
        schema, /*limit=*/16);
    ASSERT_SUCCESS(sink->Init(&ctx, 2));
    RowVectorSource src(rows);
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView tile;
    ASSERT_TRUE(src.NextTile(&ctx, arena, &tile, 1024).Value());
    ASSERT_SUCCESS(sink->ConsumeTile(&ctx, /*worker_id=*/0, tile));
    ASSERT_SUCCESS(sink->Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out,
                          sink->Finalize(&ctx));
    EXPECT_FALSE(sink->Spilled());
    sink.reset();
    size_t got_rows = 0;
    while (true) {
      arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, got, out->NextTile(&ctx, arena, &tile, 1024));
      if (!got) {
        break;
      }
      got_rows += tile.Size();
    }
    EXPECT_EQ(got_rows, 16U);
  }

  std::vector<Row> distinct_rows;
  distinct_rows.reserve(1000);
  for (int64_t i = 0; i < 1000; ++i) {
    distinct_rows.emplace_back(std::vector<Value>{Value(i), Value(i * 3)});
  }
  {
    const TestKnobsGuard knobs(kOpBudget);
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, kDop);
    OocDistinctSink sink(schema, {0, 1});
    ASSERT_SUCCESS(sink.Init(&ctx, kDop));
    RowVectorSource src(distinct_rows);
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView tile;
    while (true) {
      arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, got, src.NextTile(&ctx, arena, &tile, 1024));
      if (!got) {
        break;
      }
      ASSERT_SUCCESS(sink.ConsumeTile(&ctx, /*worker_id=*/0, tile));
    }
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out,
                          sink.Finalize(&ctx));
    EXPECT_EQ(ctx.spill_store.Stats().bytes_written, 0U);
    size_t got_rows = 0;
    while (true) {
      arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, got, out->NextTile(&ctx, arena, &tile, 1024));
      if (!got) {
        break;
      }
      got_rows += tile.Size();
    }
    EXPECT_EQ(got_rows, distinct_rows.size());
  }

  std::vector<Row> worker0_rows;
  std::vector<Row> worker1_rows;
  // ~2000 rows per worker fits individually under 256 KiB but exceeds it
  // combined even with the tighter 8 KiB op-budget refill chunk.
  worker0_rows.reserve(2000);
  worker1_rows.reserve(2000);
  for (int64_t i = 0; i < 2000; ++i) {
    worker0_rows.emplace_back(std::vector<Value>{Value(i), Value(i)});
    worker1_rows.emplace_back(std::vector<Value>{Value(2000 + i), Value(i)});
  }
  {
    const TestKnobsGuard knobs(kOpBudget);
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, kDop);
    OocDistinctSink sink(schema, {0, 1});
    ASSERT_SUCCESS(sink.Init(&ctx, kDop));
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView tile;
    auto feed = [&](size_t worker_id, const std::vector<Row>& rows) {
      RowVectorSource src(rows);
      while (true) {
        arena.Reset();
        ASSIGN_OR_ASSERT_FAIL(bool, got,
                              src.NextTile(&ctx, arena, &tile, 1024));
        if (!got) {
          break;
        }
        ASSERT_SUCCESS(sink.ConsumeTile(&ctx, worker_id, tile));
      }
    };
    feed(0, worker0_rows);
    feed(1, worker1_rows);
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out,
                          sink.Finalize(&ctx));
    EXPECT_GT(ctx.spill_store.Stats().bytes_written, 0U);
    size_t got_rows = 0;
    while (true) {
      arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, got, out->NextTile(&ctx, arena, &tile, 1024));
      if (!got) {
        break;
      }
      got_rows += tile.Size();
    }
    EXPECT_EQ(got_rows, worker0_rows.size() + worker1_rows.size());
  }
}

TEST(PipelineP3bTest, FreeJoinParallelIngestPullSpillAndMinRowFallback) {
  const Schema edge_schema(
      "ep", {Column("src", ValueType::kInt64), Column("dst", ValueType::kInt64),
             Column("w", ValueType::kInt64)});
  Schema out_schema;
  const OocFreeJoinSpec spec =
      MakeTriangleFreeJoinSpec(edge_schema, &out_schema);

  // 1. Parallel ingest (4 workers) + parallel root trie pull (4 workers).
  {
    std::vector<std::vector<Row>> atom_rows(3);
    for (int64_t i = 0; i < 64; ++i) {
      atom_rows[0].push_back(Row({Value(i), Value(i + 1), Value(i)}));
      atom_rows[1].push_back(Row({Value(i + 1), Value(i + 2), Value(i * 10)}));
      atom_rows[2].push_back(Row({Value(i + 2), Value(i), Value(i * 100)}));
    }
    auto state = std::make_shared<OocFreeJoinState>(spec);
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    for (size_t a = 0; a < 3; ++a) {
      OocFreeJoinAtomSink sink(state, a);
      ASSERT_TRUE(sink.SupportsParallelConsume());
      ASSERT_SUCCESS(sink.Init(&ctx, 4));
      ASSERT_SUCCESS(RunParallelTasks(4, [&](size_t wid) -> Status {
        std::vector<Row> slice;
        for (size_t r = wid; r < atom_rows[a].size(); r += 4) {
          slice.push_back(atom_rows[a][r]);
        }
        RowVectorSource src(slice);
        RETURN_IF_FAIL(src.Open(&ctx));
        TileArena arena(nullptr);
        TileView tile;
        while (true) {
          arena.Reset();
          ASSIGN_OR_RETURN(bool, got, src.NextTile(&ctx, arena, &tile, 8));
          if (!got) break;
          RETURN_IF_FAIL(sink.ConsumeTile(&ctx, wid, tile));
        }
        return Status::kSuccess;
      }));
      ASSERT_SUCCESS(sink.Finalize(&ctx).GetStatus());
    }
    OocFreeJoinSource src(state, "FreeJoinPar");
    ASSERT_TRUE(src.SupportsParallelPull());
    ASSERT_TRUE(src.SupportsParallelRoot());
    ASSERT_SUCCESS(src.OpenParallel(&ctx, 4));
    std::atomic<uint64_t> total_rows{0};
    std::atomic<uint64_t> sum_w0{0};
    ASSERT_SUCCESS(RunParallelTasks(4, [&](size_t wid) -> Status {
      TileArena arena(nullptr);
      TileView tile;
      while (true) {
        arena.Reset();
        ASSIGN_OR_RETURN(bool, got,
                         src.NextTileParallel(&ctx, wid, arena, &tile, 16));
        if (!got) break;
        total_rows.fetch_add(tile.Size(), std::memory_order_relaxed);
        for (uint32_t r = 0; r < tile.Size(); ++r) {
          sum_w0.fetch_add(static_cast<uint64_t>(tile.ValueAt(3, r).AsInt64()),
                           std::memory_order_relaxed);
        }
      }
      return Status::kSuccess;
    }));

    EXPECT_FALSE(state->used_fallback.load());
    EXPECT_EQ(total_rows.load(), 64U);
    EXPECT_EQ(sum_w0.load(), 63U * 64U / 2U);
  }

  // 2. Cooperative OnSpillRequested forces spill fallback with skewed atoms
  //    (atom 1 smallest -> start_atom=1, build_left=true on step 1).
  {
    std::vector<std::vector<Row>> atom_rows(3);
    for (int64_t i = 0; i < 40; ++i) {
      atom_rows[0].push_back(Row({Value(i), Value(i + 1), Value(i)}));
    }
    atom_rows[1].push_back(
        Row({Value(int64_t{8}), Value(int64_t{9}), Value(int64_t{80})}));
    atom_rows[1].push_back(
        Row({Value(int64_t{12}), Value(int64_t{13}), Value(int64_t{120})}));
    for (int64_t i = 0; i < 30; ++i) {
      atom_rows[2].push_back(Row({Value(i + 2), Value(i), Value(i * 100)}));
    }
    auto state = std::make_shared<OocFreeJoinState>(spec);
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    for (size_t a = 0; a < 3; ++a) {
      OocFreeJoinAtomSink sink(state, a);
      ASSERT_SUCCESS(sink.Init(&ctx, 1));
      RowVectorSource src(atom_rows[a]);
      ASSERT_SUCCESS(src.Open(&ctx));
      TileArena arena(nullptr);
      TileView tile;
      while (true) {
        arena.Reset();
        ASSIGN_OR_ASSERT_FAIL(bool, got,
                              src.NextTile(&ctx, arena, &tile, 1024));
        if (!got) break;
        ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, tile));
      }
      if (a == 0) {
        ASSERT_SUCCESS(sink.OnSpillRequested(&ctx, 0));
      }
      ASSERT_SUCCESS(sink.Finalize(&ctx).GetStatus());
    }
    OocFreeJoinSource src(state, "FreeJoinSpill");
    ASSERT_SUCCESS(src.OpenParallel(&ctx, 2));
    std::vector<std::pair<int64_t, int64_t>> got_pairs;
    TileArena arena(nullptr);
    TileView tile;
    while (true) {
      arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, got,
                            src.NextTileParallel(&ctx, 0, arena, &tile, 1024));
      if (!got) break;
      for (uint32_t r = 0; r < tile.Size(); ++r) {
        got_pairs.emplace_back(tile.ValueAt(0, r).AsInt64(),
                               tile.ValueAt(4, r).AsInt64());
      }
    }
    std::ranges::sort(got_pairs);

    EXPECT_TRUE(state->force_fallback.load());
    EXPECT_TRUE(state->used_fallback.load());
    EXPECT_EQ(got_pairs,
              (std::vector<std::pair<int64_t, int64_t>>{{7, 80}, {11, 120}}));
  }
}

TEST(PipelineP3bTest,
     SemiProbeIntakeParallelSpillReleasesOnlyCallerAndCapsRfKeys) {
  const Schema ls(
      "L", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema rs(
      "R", {Column("k", ValueType::kInt64), Column("d", ValueType::kInt64)});
  OocHashJoinSpec spec;
  spec.kind = JoinKind::kSemi;
  spec.left_schema = ls;
  spec.right_schema = rs;
  spec.left_cols = {0};
  spec.right_cols = {0};
  spec.semi_reduction = true;
  spec.semi_reduction_max_domain_keys = 10000;

  auto& budget = ProcessMemoryBudget::Global();
  const size_t orig_op = budget.OpMemoryOverrideBytes();
  budget.SetTestOpMemoryBytes(size_t{256} << 10);
  const ScopeExit restore([&] { budget.SetTestOpMemoryBytes(orig_op); });

  auto jc = std::make_shared<OocHashJoinContext>(spec);
  OocSemiProbeIntakeSink sink(jc, "SemiProbeIntake");
  PipelineContext ctx(nullptr, QueryMemoryGrant{}, /*permitted_dop=*/2);
  ASSERT_SUCCESS(sink.Init(&ctx, 2));

  std::vector<Row> rows0;
  std::vector<Row> rows1;
  for (int64_t i = 0; i < 64; ++i) {
    rows0.emplace_back(std::vector<Value>{Value(i), Value(i)});
    rows1.emplace_back(std::vector<Value>{Value(1000 + i), Value(i)});
  }
  TileArena arena0(nullptr, TileArenaBilling::kExternallyAccounted);
  TileArena arena1(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile0;
  TileView tile1;
  RowVectorSource src0(rows0);
  RowVectorSource src1(rows1);
  ASSERT_TRUE(src0.NextTile(&ctx, arena0, &tile0, 64).Value());
  ASSERT_TRUE(src1.NextTile(&ctx, arena1, &tile1, 64).Value());

  // Concurrent worker 1 ConsumeTile while worker 0 triggers per-worker spill:
  // OnSpillRequested(ctx, 0) must only mutate workers_[0] plus any_capped_ /
  // reduced_probe_store (locked), never touching workers_[1] concurrently.
  std::atomic<bool> w1_done{false};
  std::atomic<int> err_count{0};
  std::vector<Row> w1_more;
  for (int64_t i = 0; i < 200; ++i) {
    w1_more.emplace_back(std::vector<Value>{Value(2000 + i), Value(i)});
  }
  ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, tile0));
  ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 1, tile1));
  ASSERT_SUCCESS(RunParallelTasks(2, [&](size_t tid) {
    if (tid == 0) {
      if (!sink.OnSpillRequested(&ctx, 0).ok()) {
        err_count.fetch_add(1, std::memory_order_relaxed);
      }
      return;
    }
    TileArena local_arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView local_tile;
    RowVectorSource local_src(w1_more);
    for (int iter = 0; iter < 8; ++iter) {
      local_arena.Reset();
      auto got = local_src.NextTile(&ctx, local_arena, &local_tile, 32);
      if (!got.HasValue()) {
        err_count.fetch_add(1, std::memory_order_relaxed);
        break;
      }
      if (!got.Value()) {
        break;
      }
      if (!sink.ConsumeTile(&ctx, 1, local_tile).ok()) {
        err_count.fetch_add(1, std::memory_order_relaxed);
        break;
      }
    }
    w1_done.store(true, std::memory_order_release);
  }));
  EXPECT_EQ(err_count.load(), 0);
  EXPECT_TRUE(w1_done.load());
  // Next ConsumeTile on worker 1 sees any_capped_ and releases its own state.
  ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 1, tile1));
  ASSERT_TRUE(sink.Finalize(&ctx).HasValue());
  EXPECT_EQ(jc->semi_reduction_description, "fallback=domain_cap");
  EXPECT_EQ(jc->semi_reduction_probe_keys, 0U);
  EXPECT_EQ(jc->semi_probe_runtime_filter, nullptr);
  ASSERT_NE(jc->reduced_probe_store, nullptr);
  EXPECT_TRUE(jc->reduced_probe_store->Spilled());
}

TEST(PipelineP3bTest, MarkBuildLeftTwoValuedResidentSpillAndDynamicFilter) {
  const Schema ls(
      "L", {Column("k", ValueType::kInt64), Column("tag", ValueType::kInt64)});
  const Schema rs(
      "R", {Column("k", ValueType::kInt64), Column("d", ValueType::kInt64)});
  const Schema out_sc(
      "Out", {Column("k", ValueType::kInt64), Column("tag", ValueType::kInt64),
              Column("__mark", ValueType::kInt64)});
  const std::vector<Row> left_rows{
      Row({Value(int64_t{1}), Value(int64_t{10})}),
      Row({Value(int64_t{1}), Value(int64_t{11})}),
      Row({Value(int64_t{2}), Value(int64_t{20})}),
      Row({Value(), Value(int64_t{30})}),
      Row({Value(int64_t{3}), Value(int64_t{40})}),
  };
  const std::vector<Row> right_rows{
      Row({Value(int64_t{1}), Value(int64_t{100})}),
      Row({Value(int64_t{1}), Value(int64_t{101})}),
      Row({Value(int64_t{3}), Value(int64_t{300})}),
      Row({Value(), Value(int64_t{999})}),
      Row({Value(int64_t{9}), Value(int64_t{900})}),
  };
  const std::vector<std::tuple<int64_t, int64_t>> expected{
      {10, 1}, {11, 1}, {20, 0}, {30, 0}, {40, 1}};
  for (bool force_spill : {false, true}) {
    SCOPED_TRACE(force_spill);
    const TestKnobsGuard knobs(
        /*op_budget_bytes=*/force_spill ? (16ULL << 10) : 0,
        /*always_spill=*/force_spill);
    OocHashJoinSpec spec;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.left_schema = ls;
    spec.right_schema = rs;
    spec.kind = JoinKind::kMark;
    spec.build_left = true;
    spec.mark_null_aware = false;
    spec.dynamic_filter = true;
    auto jc = std::make_shared<OocHashJoinContext>(spec);
    auto build_sink = std::make_shared<OocHashBuildSink>(jc, "HashBuildLeft");
    auto probe_src = std::make_shared<OocAdaptiveHashProbeSource>(
        jc, std::make_shared<RowVectorSource>(right_rows),
        std::vector<std::shared_ptr<PipelineOperator>>{}, "HashProbe",
        std::nullopt);
    PipelineGraph g;
    g.output_schema = out_sc;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "Build",
        .source = std::make_shared<RowVectorSource>(left_rows),
        .operators = {},
        .sink = build_sink,
        .output_binding = nullptr,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "Probe",
        .source = probe_src,
        .operators = {},
        .sink = nullptr,
        .output_binding = nullptr,
    });
    PipelineExecutor exec(nullptr, std::move(g));
    const std::vector<Row> got_rows = DrainExecutor(&exec);
    ASSERT_SUCCESS(exec.GetStatus());
    std::vector<std::tuple<int64_t, int64_t>> got;
    for (const Row& r : got_rows) {
      ASSERT_EQ(r.Count(), 3U);
      got.emplace_back(r[1].value.int_value, r[2].value.int_value);
    }
    std::sort(got.begin(), got.end());
    EXPECT_EQ(got, expected);
    if (force_spill) {
      EXPECT_TRUE(jc->spilled);
    }
  }

  // Three-valued kMark with build_left=true must still be rejected.
  OocHashJoinSpec bad_spec;
  bad_spec.left_cols = {0};
  bad_spec.right_cols = {0};
  bad_spec.left_schema = ls;
  bad_spec.right_schema = rs;
  bad_spec.kind = JoinKind::kMark;
  bad_spec.build_left = true;
  bad_spec.mark_null_aware = true;
  auto bad_jc = std::make_shared<OocHashJoinContext>(bad_spec);
  OocHashBuildSink bad_sink(bad_jc, "HashBuildLeft");
  PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
  EXPECT_EQ(bad_sink.Init(&ctx, 1).GetCode(), StatusCode::kInvalidArgument);
}

TEST(PipelineP3bTest, PullStreamTileCapsWideStringWireBatches) {
  const TestKnobsGuard knobs(size_t{1} << 20);  // wire_cap = 256 KiB
  const Schema sc("Wide", {Column("s", ValueType::kVarChar)});
  const std::string payload(20000, 'x');
  std::vector<Row> rows;
  rows.reserve(128);
  for (int i = 0; i < 128; ++i) {
    rows.emplace_back(std::vector<Value>{Value(std::string(payload))});
  }
  RowVectorSource src(rows);
  PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
  TileArena arena = MakePipelineWireArena();
  TileView out;
  bool eof = false;

  ASSIGN_OR_ASSERT_FAIL(
      bool, got1, PullStreamTile(&ctx, &src, {}, arena, &out, 1024, &eof));
  ASSERT_TRUE(got1);
  EXPECT_EQ(out.Size(), 64U);

  arena.Reset();
  out.Reset();
  ASSIGN_OR_ASSERT_FAIL(
      bool, got2, PullStreamTile(&ctx, &src, {}, arena, &out, 1024, &eof));
  ASSERT_TRUE(got2);
  EXPECT_LT(out.Size(), 32U);
  EXPECT_GT(out.Size(), 0U);
}

TEST(PipelineP3bTest, FilterOpGuardedSelectionFallsBackOnBoundViolation) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const ScopedEnvVar thr("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  const Expression x = ColumnValueExp(ColumnName("t", "x"));
  const Expression pred = BinaryExpressionExp(
      BinaryExpressionExp(x, BinaryOperation::kAdd, x),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{10})));
  const auto fstage = LambFilterStage::Match(pred, schema);
  ASSERT_TRUE(fstage && fstage->predicate);
  FilterOp op(pred, schema, fstage);
  auto make_tile = [&](const std::vector<std::optional<int64_t>>& vals,
                       TileArena& arena, ZoneMap* zm, TileView* out) {
    DataChunk chunk;
    for (const auto& v : vals) {
      chunk.Append(Row({v ? Value(*v) : Value()}));
      if (v) {
        zm->Add(Value(*v));
      } else {
        zm->AddNulls(1);
      }
    }
    ASSERT_SUCCESS(TileViewFromDataChunk(chunk, arena, out));
    out->SetZoneMaps({zm});
  };

  bool exhausted = false;
  TileArena a1(nullptr, TileArenaBilling::kExternallyAccounted);
  ZoneMap zm1;
  TileView t1, out1;
  make_tile({1, 5, 6, 10}, a1, &zm1, &t1);
  PipelineContext ctx1(nullptr, QueryMemoryGrant{}, 1);
  ASSERT_SUCCESS(op.ProcessTile(&ctx1, t1, a1, &out1, &exhausted));

  TileArena a2(nullptr, TileArenaBilling::kExternallyAccounted);
  ZoneMap zm2;
  TileView t2, out2;
  make_tile({std::nullopt, 4, 8, 1000}, a2, &zm2, &t2);
  PipelineContext ctx2(nullptr, QueryMemoryGrant{}, 1);
  ASSERT_SUCCESS(op.ProcessTile(&ctx2, t2, a2, &out2, &exhausted));

  TileArena a3(nullptr, TileArenaBilling::kExternallyAccounted);
  ZoneMap zm3;
  TileView t3, out3;
  make_tile({1, std::numeric_limits<int64_t>::max()}, a3, &zm3, &t3);
  PipelineContext ctx3(nullptr, QueryMemoryGrant{}, 1);
  const Status st3 = op.ProcessTile(&ctx3, t3, a3, &out3, &exhausted);

  ASSERT_EQ(out1.Size(), 2U);
  EXPECT_EQ(out1.ValueAt(0, 0), Value(int64_t{6}));
  EXPECT_EQ(out1.ValueAt(0, 1), Value(int64_t{10}));
  EXPECT_GT(ctx1.lamb_select_jit_batches.load(), 0U);
  ASSERT_EQ(out2.Size(), 2U);
  EXPECT_EQ(out2.ValueAt(0, 0), Value(int64_t{8}));
  EXPECT_EQ(out2.ValueAt(0, 1), Value(int64_t{1000}));
  EXPECT_FALSE(st3.ok());
}

TEST(PipelineP3bTest,
     CompactPartialAggColumnarUint64NumericWideSpillAndCombinedFinal) {
  auto make_agg = [](AggregationType at, const char* col, PartialAggMode mode) {
    auto expr = std::make_shared<AggregateExpression>(at, ColumnValueExp(col),
                                                      /*distinct=*/false);
    expr->SetPartialMode(mode);
    return Expression(std::move(expr));
  };
  auto run_stage = [&](const Schema& in_schema, const Schema& out_schema,
                       const std::vector<Expression>& aggs,
                       const std::vector<DataChunk>& chunks, size_t dop,
                       bool force_spill) -> StatusOr<std::vector<Row>> {
    TestKnobsGuard guard(size_t{4} << 20, force_spill);
    ASSIGN_OR_RETURN(QueryMemoryGrant, grant,
                     QueryMemoryCoordinator::Global().AcquireGrant(
                         size_t{4} << 20, size_t{64} << 10));
    PipelineContext ctx(nullptr, std::move(grant), dop);
    OocGroupAggSink sink(in_schema, {ColumnValueExp("k")}, aggs, out_schema);
    RETURN_IF_FAIL(sink.Init(&ctx, dop));
    EXPECT_TRUE(sink.CompactCapableForTest());
    for (size_t i = 0; i < chunks.size(); ++i) {
      RETURN_IF_FAIL(TestConsumeChunk(sink, &ctx, i % dop, chunks[i]));
    }
    RETURN_IF_FAIL(sink.Combine(&ctx));
    ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, src, sink.Finalize(&ctx));
    RETURN_IF_FAIL(src->Open(&ctx));
    std::vector<Row> rows;
    while (true) {
      DataChunk out;
      ASSIGN_OR_RETURN(bool, got, TestNextChunk(*src, &ctx, &out, 64));
      if (!got) break;
      for (size_t r = 0; r < out.Size(); ++r) {
        rows.push_back(out.RowAt(r));
      }
    }
    return rows;
  };

  Column u_col("xu", ValueType::kInt64);
  u_col.SetUnsigned(true);
  const Schema raw_schema("r", {Column("k", ValueType::kInt64), u_col,
                                Column("xn", ValueType::kNumeric),
                                Column("xd", ValueType::kDouble)});
  const Schema partial_schema(
      "p", {Column("k", ValueType::kInt64), Column("su", ValueType::kBytes),
            Column("sn", ValueType::kBytes), Column("an", ValueType::kBytes),
            Column("sd", ValueType::kBytes)});
  Column su_out("su", ValueType::kInt64);
  su_out.SetUnsigned(true);
  const Schema final_schema("f", {Column("k", ValueType::kInt64), su_out,
                                  Column("sn", ValueType::kNumeric),
                                  Column("an", ValueType::kNumeric),
                                  Column("sd", ValueType::kDouble)});
  const Schema dual_schema(
      "d",
      {Column("k", ValueType::kInt64), Column("sn_c", ValueType::kBytes),
       Column("sn_f", ValueType::kNumeric), Column("sd_c", ValueType::kBytes),
       Column("sd_f", ValueType::kDouble)});

  const auto n_big =
      Numeric128::Parse("90000000000000000000000000000.000000001").Value();
  const auto n_neg =
      Numeric128::Parse("-90000000000000000000000000000.000000001").Value();
  const auto n_small = Numeric128::Parse("5.25").Value();

  DataChunk c0(raw_schema);
  c0.Append(Row({Value(int64_t{1}),
                 Value(static_cast<int64_t>(UINT64_C(9223372036854775808)))
                     .WithUnsigned(),
                 Value::Numeric(n_big), Value(1e16)}));
  c0.Append(Row({Value(int64_t{1}),
                 Value(static_cast<int64_t>(UINT64_C(5))).WithUnsigned(),
                 Value::Numeric(n_big), Value(1.0)}));
  c0.Append(Row({Value(int64_t{2}), Value(), Value(), Value()}));
  DataChunk c1(raw_schema);
  c1.Append(Row({Value(int64_t{1}),
                 Value(static_cast<int64_t>(UINT64_C(7))).WithUnsigned(),
                 Value::Numeric(n_neg), Value(-1e16)}));
  c1.Append(Row({Value(int64_t{1}), Value(), Value::Numeric(n_neg), Value()}));
  c1.Append(Row({Value(int64_t{3}),
                 Value(static_cast<int64_t>(UINT64_C(11))).WithUnsigned(),
                 Value::Numeric(n_small), Value(-0.0)}));

  const std::vector<Expression> p_aggs = {
      make_agg(AggregationType::kSum, "xu", PartialAggMode::kPartial),
      make_agg(AggregationType::kSum, "xn", PartialAggMode::kPartial),
      make_agg(AggregationType::kAvg, "xn", PartialAggMode::kPartial),
      make_agg(AggregationType::kSum, "xd", PartialAggMode::kPartial),
  };
  const std::vector<Expression> c_aggs = {
      make_agg(AggregationType::kSum, "su", PartialAggMode::kCombine),
      make_agg(AggregationType::kSum, "sn", PartialAggMode::kCombine),
      make_agg(AggregationType::kAvg, "an", PartialAggMode::kCombine),
      make_agg(AggregationType::kSum, "sd", PartialAggMode::kCombine),
  };
  const std::vector<Expression> f_aggs = {
      make_agg(AggregationType::kSum, "su", PartialAggMode::kFinal),
      make_agg(AggregationType::kSum, "sn", PartialAggMode::kFinal),
      make_agg(AggregationType::kAvg, "an", PartialAggMode::kFinal),
      make_agg(AggregationType::kSum, "sd", PartialAggMode::kFinal),
  };
  const std::vector<Expression> dual_aggs = {
      make_agg(AggregationType::kSum, "sn", PartialAggMode::kCombine),
      make_agg(AggregationType::kSum, "sn", PartialAggMode::kFinal),
      make_agg(AggregationType::kSum, "sd", PartialAggMode::kCombine),
      make_agg(AggregationType::kSum, "sd", PartialAggMode::kFinal),
  };

  for (bool spill : {false, true}) {
    ASSIGN_OR_ASSERT_FAIL(
        std::vector<Row>, p0,
        run_stage(raw_schema, partial_schema, p_aggs, {c0}, /*dop=*/2, spill));
    ASSIGN_OR_ASSERT_FAIL(
        std::vector<Row>, p1,
        run_stage(raw_schema, partial_schema, p_aggs, {c1}, /*dop=*/2, spill));
    DataChunk p0_chunk(partial_schema);
    for (const Row& r : p0) p0_chunk.Append(r);
    DataChunk p1_chunk(partial_schema);
    for (const Row& r : p1) p1_chunk.Append(r);

    // Combine + Final in the same sink shares one CompactState transition slot.
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, dual_rows,
                          run_stage(partial_schema, dual_schema, dual_aggs,
                                    {p0_chunk, p1_chunk}, /*dop=*/2, spill));
    std::unordered_map<int64_t, Row> dual_by_k;
    for (const Row& r : dual_rows) dual_by_k.emplace(r[0].AsInt64(), r);
    ASSERT_EQ(dual_by_k.size(), 3U) << "spill=" << spill;
    EXPECT_EQ(dual_by_k.at(1)[2].AsNumeric().ToString(), "0");
    EXPECT_DOUBLE_EQ(dual_by_k.at(1)[4].AsDouble(), 1.0);
    EXPECT_TRUE(dual_by_k.at(2)[1].IsNull());
    EXPECT_TRUE(dual_by_k.at(2)[2].IsNull());
    EXPECT_EQ(dual_by_k.at(3)[2].AsNumeric().ToString(), "5.25");
    EXPECT_DOUBLE_EQ(dual_by_k.at(3)[4].AsDouble(), 0.0);
    EXPECT_TRUE(std::signbit(dual_by_k.at(3)[4].AsDouble()));

    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, c_rows,
                          run_stage(partial_schema, partial_schema, c_aggs,
                                    {p0_chunk, p1_chunk}, /*dop=*/2, spill));
    DataChunk c_chunk(partial_schema);
    for (const Row& r : c_rows) c_chunk.Append(r);
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, f_rows,
                          run_stage(partial_schema, final_schema, f_aggs,
                                    {c_chunk}, /*dop=*/2, spill));
    std::unordered_map<int64_t, Row> by_k;
    for (const Row& r : f_rows) by_k.emplace(r[0].AsInt64(), r);

    ASSERT_EQ(by_k.size(), 3U) << "spill=" << spill;
    EXPECT_TRUE(by_k.at(1)[1].IsUnsigned());
    EXPECT_EQ(static_cast<uint64_t>(by_k.at(1)[1].AsInt64()),
              UINT64_C(9223372036854775820));
    EXPECT_EQ(by_k.at(1)[2].AsNumeric().ToString(), "0");
    EXPECT_EQ(by_k.at(1)[3].AsNumeric().ToString(), "0");
    EXPECT_DOUBLE_EQ(by_k.at(1)[4].AsDouble(), 1.0);
    EXPECT_TRUE(by_k.at(2)[1].IsNull());
    EXPECT_TRUE(by_k.at(2)[2].IsNull());
    EXPECT_TRUE(by_k.at(2)[3].IsNull());
    EXPECT_TRUE(by_k.at(2)[4].IsNull());
    EXPECT_EQ(static_cast<uint64_t>(by_k.at(3)[1].AsInt64()), UINT64_C(11));
    EXPECT_EQ(by_k.at(3)[2].AsNumeric().ToString(), "5.25");
    EXPECT_EQ(by_k.at(3)[3].AsNumeric().ToString(), "5.25");
    EXPECT_DOUBLE_EQ(by_k.at(3)[4].AsDouble(), 0.0);
    EXPECT_TRUE(std::signbit(by_k.at(3)[4].AsDouble()));
  }

  // UINT64 SUM overflow must defer through kPartial and fail at kFinal.
  DataChunk u_ovf_c(raw_schema);
  u_ovf_c.Append(Row({Value(int64_t{1}),
                      Value(static_cast<int64_t>(UINT64_MAX)).WithUnsigned(),
                      Value::Numeric(n_small), Value(1.0)}));
  u_ovf_c.Append(Row({Value(int64_t{1}),
                      Value(static_cast<int64_t>(UINT64_C(1))).WithUnsigned(),
                      Value::Numeric(n_small), Value(1.0)}));
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, u_part,
      run_stage(raw_schema, partial_schema, p_aggs, {u_ovf_c}, 1, false));
  DataChunk u_part_chunk(partial_schema);
  for (const Row& r : u_part) u_part_chunk.Append(r);
  const auto u_fin =
      run_stage(partial_schema, final_schema, f_aggs, {u_part_chunk}, 1, false);
  EXPECT_EQ(u_fin.GetStatus().GetCode(), StatusCode::kIsInfinity);
}

TEST(PipelineP3bTest, GraceParallelTightGrantFirstRowReservationStress) {
  const Schema build_schema(
      "b",
      {Column("id", ValueType::kInt64), Column("hi_key", ValueType::kInt64),
       Column("val", ValueType::kInt64), Column("pad", ValueType::kVarChar)});
  const Schema probe_schema(
      "p", {Column("id", ValueType::kInt64), Column("pval", ValueType::kInt64),
            Column("ppad", ValueType::kVarChar)});
  const Schema join_schema = build_schema + probe_schema;
  const Schema agg_out_schema("out", {Column("hi_key", ValueType::kInt64),
                                      Column("cnt", ValueType::kInt64),
                                      Column("sum_v", ValueType::kInt64)});

  constexpr int64_t kRows = 12000;
  constexpr int64_t kGroups = 4000;
  std::vector<Row> build_rows;
  std::vector<Row> probe_rows;
  build_rows.reserve(kRows);
  probe_rows.reserve(kRows);
  int64_t expected_total_val = 0;
  for (int64_t i = 0; i < kRows; ++i) {
    const int64_t gk = i % kGroups;
    const int64_t bv = (i % 97) + 1;
    const int64_t pv = (i % 53) + 2;
    expected_total_val += bv + pv;
    build_rows.push_back(
        Row({Value(i), Value(gk), Value(bv),
             Value(std::string(240, static_cast<char>('a' + (i % 26))))}));
    probe_rows.push_back(
        Row({Value(i), Value(pv),
             Value(std::string(240, static_cast<char>('A' + (i % 26))))}));
  }

  for (int iter = 0; iter < 3; ++iter) {
    OocHashJoinSpec spec;
    spec.left_schema = build_schema;
    spec.right_schema = probe_schema;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.kind = JoinKind::kInner;
    spec.build_left = true;
    auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
    auto build_sink = std::make_shared<OocHashBuildSink>(jctx, "StressBuild");
    auto probe_src = std::make_shared<OocAdaptiveHashProbeSource>(
        jctx, std::make_shared<RowVectorSource>(probe_rows),
        std::vector<std::shared_ptr<PipelineOperator>>{}, "StressProbe");

    std::vector<Expression> group_keys;
    group_keys.push_back(ColumnValueExp("hi_key"));
    std::vector<Expression> agg_exprs;
    agg_exprs.push_back(AggregateExpressionExp(
        AggregationType::kCount, ConstantValueExp(Value(int64_t{1}))));
    agg_exprs.push_back(AggregateExpressionExp(
        AggregationType::kSum,
        BinaryExpressionExp(ColumnValueExp("val"), BinaryOperation::kAdd,
                            ColumnValueExp("pval"))));
    auto agg_sink = std::make_shared<OocGroupAggSink>(
        join_schema, std::move(group_keys), std::move(agg_exprs),
        agg_out_schema, "StressGroupAgg");
    auto agg_out = std::make_shared<DeferredPipelineSource>("AggOut");

    PipelineGraph g;
    g.output_schema = agg_out_schema;
    g.requested_dop = 8;
    g.stages.push_back(
        PipelineStage{.id = 0,
                      .name = "Build",
                      .source = std::make_shared<RowVectorSource>(build_rows),
                      .operators = {},
                      .sink = build_sink,
                      .output_binding = nullptr});
    g.stages.push_back(PipelineStage{.id = 1,
                                     .name = "ProbeAndAgg",
                                     .source = probe_src,
                                     .operators = {},
                                     .sink = agg_sink,
                                     .output_binding = agg_out});
    g.stages.push_back(PipelineStage{.id = 2,
                                     .name = "Root",
                                     .source = agg_out,
                                     .operators = {},
                                     .sink = nullptr,
                                     .output_binding = nullptr});

    ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
    mb.ResetForTest(32ULL << 20, 32ULL << 20, 32ULL << 20, false);
    const ScopeExit mb_guard([&mb] { mb.ResetForTest(0); });
    QueryMemoryCoordinator coord(&mb);
    // Tight 4 MiB grant under 8 parallel workers forces Grace build spill,
    // concurrent slice reloads, and concurrent downstream GroupAgg spill.
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(4ULL << 20, 256ULL << 10));
    PipelineRunner runner(nullptr, std::move(g), std::move(grant));
    std::vector<Row> actual;
    while (true) {
      TileView tile;
      if (runner.NextTile(&tile) == 0) break;
      for (uint32_t i = 0; i < tile.Size(); ++i) {
        actual.push_back(tile.RowAt(i));
      }
    }

    ASSERT_EQ(runner.GetStatus(), Status::kSuccess) << "iter=" << iter;
    EXPECT_TRUE(jctx->spilled) << "iter=" << iter;
    EXPECT_GE(runner.Metrics().effective_dop, 2U) << "iter=" << iter;
    EXPECT_EQ(actual.size(), static_cast<size_t>(kGroups)) << "iter=" << iter;
    int64_t total_cnt = 0;
    int64_t total_val = 0;
    for (const Row& r : actual) {
      total_cnt += r[1].AsInt64();
      total_val += r[2].AsInt64();
    }
    EXPECT_EQ(total_cnt, kRows) << "iter=" << iter;
    EXPECT_EQ(total_val, expected_total_val) << "iter=" << iter;
  }

  // Also stress 8T tight-grant Grace HashJoin as a parallel root stage.
  for (int iter = 0; iter < 2; ++iter) {
    OocHashJoinSpec spec;
    spec.left_schema = build_schema;
    spec.right_schema = probe_schema;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.kind = JoinKind::kInner;
    spec.build_left = true;
    auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
    auto build_sink = std::make_shared<OocHashBuildSink>(jctx, "RootBuild");
    auto probe_src = std::make_shared<OocAdaptiveHashProbeSource>(
        jctx, std::make_shared<RowVectorSource>(probe_rows),
        std::vector<std::shared_ptr<PipelineOperator>>{}, "RootProbe");

    PipelineGraph g;
    g.output_schema = join_schema;
    g.requested_dop = 8;
    g.stages.push_back(
        PipelineStage{.id = 0,
                      .name = "Build",
                      .source = std::make_shared<RowVectorSource>(build_rows),
                      .operators = {},
                      .sink = build_sink,
                      .output_binding = nullptr});
    g.stages.push_back(PipelineStage{.id = 1,
                                     .name = "RootProbe",
                                     .source = probe_src,
                                     .operators = {},
                                     .sink = nullptr,
                                     .output_binding = nullptr});

    ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
    mb.ResetForTest(32ULL << 20, 32ULL << 20, 32ULL << 20, false);
    const ScopeExit mb_guard([&mb] { mb.ResetForTest(0); });
    QueryMemoryCoordinator coord(&mb);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(4ULL << 20, 256ULL << 10));
    PipelineRunner runner(nullptr, std::move(g), std::move(grant));
    size_t row_count = 0;
    int64_t val_sum = 0;
    while (true) {
      TileView tile;
      if (runner.NextTile(&tile) == 0) break;
      for (uint32_t i = 0; i < tile.Size(); ++i) {
        const Row r = tile.RowAt(i);
        ++row_count;
        val_sum += r[2].AsInt64() + r[5].AsInt64();
      }
    }

    ASSERT_EQ(runner.GetStatus(), Status::kSuccess) << "root_iter=" << iter;
    EXPECT_TRUE(jctx->spilled) << "root_iter=" << iter;
    EXPECT_EQ(row_count, static_cast<size_t>(kRows)) << "root_iter=" << iter;
    EXPECT_EQ(val_sum, expected_total_val) << "root_iter=" << iter;
  }
}

TEST(PipelineP3bTest,
     L1aFlipWithDynamicFilterAndRptBindingsDetachesStaleRfAndMatchesOracle) {
  struct RfSpySource final : public PipelineSource {
    size_t attach_calls{0};
    Status Open(PipelineContext*) override { return Status::kSuccess; }
    StatusOr<bool> NextTile(PipelineContext*, TileArena&, TileView*,
                            size_t) override {
      return false;
    }
    bool AttachRuntimeFilter(const std::shared_ptr<const RuntimeFilterGroup>&,
                             slot_t, ValueType) override {
      ++attach_calls;
      return true;
    }
    std::string Describe() const override { return "RfSpy"; }
  };

  const Schema ls(
      "l", {Column("k", ValueType::kInt64), Column("lv", ValueType::kInt64),
            Column("pad", ValueType::kVarChar)});
  const Schema rs(
      "r", {Column("k", ValueType::kInt64), Column("rv", ValueType::kInt64)});
  std::vector<Row> left_rows;
  for (int64_t i = 0; i < 600; ++i) {
    left_rows.push_back(
        Row({Value(i), Value(i * 3), Value(std::string(64, 'l'))}));
  }
  std::vector<Row> right_rows;
  for (int64_t i = 0; i < 20; ++i) {
    right_rows.push_back(Row({Value(i * 10), Value(i * 7)}));
  }
  auto by_cols = [](const Row& a, const Row& b) {
    for (size_t i = 0; i < std::min(a.Size(), b.Size()); ++i) {
      if (a[i] != b[i]) return a[i] < b[i];
    }
    return a.Size() < b.Size();
  };

  auto run_join = [&](bool allow_flip, bool attach_rf, bool* flipped_out,
                      std::shared_ptr<RfSpySource>* spy_out,
                      std::shared_ptr<OocHashJoinContext>* ctx_out) {
    auto left_done = std::make_shared<DeferredPipelineSource>("LeftSealed");
    auto right_done = std::make_shared<DeferredPipelineSource>("RightSealed");
    auto spy = std::make_shared<RfSpySource>();
    OocHashJoinSpec spec;
    spec.left_schema = ls;
    spec.right_schema = rs;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.kind = JoinKind::kInner;
    spec.build_left = true;
    spec.allow_build_side_flip = allow_flip;
    spec.dynamic_filter = attach_rf;
    if (attach_rf) {
      spec.runtime_filter_probe_target = spy;
      spec.runtime_filter_probe_col = 0;
      spec.runtime_filter_bindings.push_back(
          OocHashJoinSpec::RuntimeFilterBinding{
              .key_index = 0,
              .probe_leaf_col = 0,
              .probe_type = ValueType::kInt64,
              .probe_target = spy,
          });
      spec.semi_build_rf_target = spy;
      spec.semi_build_rf_col = 0;
    }
    auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
    auto build_sink = std::make_shared<OocHashBuildSink>(jctx, "BuildLeft");
    auto probe_src = std::make_shared<OocAdaptiveHashProbeSource>(
        jctx, right_done, std::vector<std::shared_ptr<PipelineOperator>>{},
        "HashJoin");
    EXPECT_TRUE(probe_src->BindOutputColumns({0, 1, 4}, 5));

    PipelineGraph g;
    g.output_schema = Schema(
        "out", {Column("k", ValueType::kInt64), Column("lv", ValueType::kInt64),
                Column("rv", ValueType::kInt64)});
    g.requested_dop = 1;
    g.stages.push_back(
        PipelineStage{.id = 0,
                      .name = "SealLeft",
                      .source = std::make_shared<RowVectorSource>(left_rows),
                      .operators = {},
                      .sink = std::make_shared<OocDistinctSink>(
                          ls, std::vector<slot_t>{}, "DistinctLeft"),
                      .output_binding = left_done});
    g.stages.push_back(
        PipelineStage{.id = 1,
                      .name = "SealRight",
                      .source = std::make_shared<RowVectorSource>(right_rows),
                      .operators = {},
                      .sink = std::make_shared<OocDistinctSink>(
                          rs, std::vector<slot_t>{}, "DistinctRight"),
                      .output_binding = right_done});
    g.stages.push_back(PipelineStage{.id = 2,
                                     .name = "Build",
                                     .source = left_done,
                                     .operators = {},
                                     .sink = build_sink,
                                     .output_binding = nullptr});
    g.stages.push_back(PipelineStage{.id = 3,
                                     .name = "Probe",
                                     .source = probe_src,
                                     .operators = {},
                                     .sink = nullptr,
                                     .output_binding = nullptr});
    PipelineExecutor exec(nullptr, std::move(g));
    std::vector<Row> rows = DrainExecutor(&exec);
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
    std::sort(rows.begin(), rows.end(), by_cols);
    if (flipped_out) {
      *flipped_out = std::ranges::any_of(
          exec.Metrics().l1a_records, [](const L1aReoptRecord& r) {
            return r.action == "flip_build_side" && r.decision == "adopted";
          });
    }
    if (spy_out) *spy_out = spy;
    if (ctx_out) *ctx_out = jctx;
    return rows;
  };

  bool oracle_flipped = false;
  const std::vector<Row> oracle =
      run_join(/*allow_flip=*/false, /*attach_rf=*/false, &oracle_flipped,
               nullptr, nullptr);
  EXPECT_FALSE(oracle_flipped);

  bool rf_flipped = false;
  std::shared_ptr<RfSpySource> spy;
  std::shared_ptr<OocHashJoinContext> rf_ctx;
  const std::vector<Row> flipped_rows = run_join(
      /*allow_flip=*/true, /*attach_rf=*/true, &rf_flipped, &spy, &rf_ctx);

  EXPECT_TRUE(rf_flipped);
  EXPECT_EQ(flipped_rows, oracle);
  ASSERT_NE(rf_ctx, nullptr);
  EXPECT_FALSE(rf_ctx->spec.build_left);
  EXPECT_FALSE(rf_ctx->spec.dynamic_filter);
  EXPECT_EQ(rf_ctx->spec.runtime_filter_probe_target, nullptr);
  EXPECT_TRUE(rf_ctx->spec.runtime_filter_bindings.empty());
  EXPECT_EQ(rf_ctx->spec.semi_build_rf_target, nullptr);
  ASSERT_NE(spy, nullptr);
  EXPECT_EQ(spy->attach_calls, 0U);

  // SurrogateDim and GroupJoinFuse must stay fail-closed even with DF targets.
  OocHashJoinSpec sdim_spec;
  sdim_spec.left_schema = ls;
  sdim_spec.right_schema = rs;
  sdim_spec.left_cols = {0};
  sdim_spec.right_cols = {0};
  sdim_spec.kind = JoinKind::kInner;
  sdim_spec.build_left = true;
  sdim_spec.allow_build_side_flip = true;
  sdim_spec.dynamic_filter = true;
  sdim_spec.runtime_filter_probe_target = spy;
  sdim_spec.runtime_filter_probe_col = 0;
  sdim_spec.surrogate_dim_spec = OocHashJoinSpec::SurrogateDimSpec{};
  auto sdim_ctx = std::make_shared<OocHashJoinContext>(std::move(sdim_spec));
  auto sdim_probe = std::make_shared<OocAdaptiveHashProbeSource>(
      sdim_ctx, std::make_shared<RowVectorSource>(right_rows),
      std::vector<std::shared_ptr<PipelineOperator>>{}, "SdimJoin");
  std::shared_ptr<PipelineSource> bsrc =
      std::make_shared<RowVectorSource>(left_rows);
  std::vector<std::shared_ptr<PipelineOperator>> bops;
  EXPECT_FALSE(sdim_probe->FlipSealedEquiInnerBuildSide(bsrc, bops));
  EXPECT_TRUE(sdim_ctx->spec.build_left);
  sdim_ctx->spec.surrogate_dim_spec.reset();
  sdim_probe->EnableSurrogateIdEmission(true);
  EXPECT_FALSE(sdim_probe->FlipSealedEquiInnerBuildSide(bsrc, bops));
  EXPECT_TRUE(sdim_ctx->spec.build_left);
  sdim_probe->EnableSurrogateIdEmission(false);
  sdim_probe->EnableBuildRowIdEmission(true);
  EXPECT_FALSE(sdim_probe->FlipSealedEquiInnerBuildSide(bsrc, bops));
  EXPECT_TRUE(sdim_ctx->spec.build_left);
}

TEST(PipelineP3bTest, L1aSqlEndToEndFlipWithDynamicFilterMatchesOracle) {
  const std::string db_name = "p5_l1a_df_sql_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit db_cleanup([&db] { db->DeleteAll(); });
  SqlEngine eng(*db);
  auto run = [&](const std::string& sql) {
    TransactionContext tx = db->BeginContext();
    auto exec_or = eng.Prepare(tx, sql);
    ASSERT_TRUE(exec_or.HasValue()) << sql << ": " << exec_or.GetStatus();
    (void)DrainExecutor(exec_or.Value().get());
    ASSERT_EQ(exec_or.Value()->GetStatus(), Status::kSuccess) << sql;
    ASSERT_EQ(tx.PreCommit(), Status::kSuccess) << sql;
  };
  run("CREATE TABLE df_a (id INT64 PRIMARY KEY, k INT64 NOT NULL, "
      "k1 INT64 NOT NULL, k2 INT64 NOT NULL, v INT64 NOT NULL)");
  run("CREATE TABLE df_b (id INT64 PRIMARY KEY, k1 INT64 NOT NULL, "
      "k2 INT64 NOT NULL)");
  run("CREATE TABLE df_r (id INT64 PRIMARY KEY, k INT64 NOT NULL, "
      "tag INT64 NOT NULL, w INT64 NOT NULL)");
  constexpr int kNd = 100;
  std::ostringstream ins_a;
  ins_a << "INSERT INTO df_a VALUES ";
  for (int i = 0; i < 4000; ++i) {
    if (i > 0) ins_a << ",";
    ins_a << "(" << i << "," << i << "," << (i % kNd) << "," << (i % kNd) << ","
          << ((i % 37) + 1) << ")";
  }
  run(ins_a.str());
  std::ostringstream ins_b;
  ins_b << "INSERT INTO df_b VALUES ";
  for (int j = 0; j < 200; ++j) {
    if (j > 0) ins_b << ",";
    ins_b << "(" << j << "," << (j % kNd) << "," << (j % kNd) << ")";
  }
  run(ins_b.str());
  std::ostringstream ins_r;
  ins_r << "INSERT INTO df_r VALUES ";
  for (int j = 0; j < 2000; ++j) {
    if (j > 0) ins_r << ",";
    ins_r << "(" << j << "," << j << "," << (j % 2 == 0 ? 1 : 0) << ","
          << ((j % 23) + 1) << ")";
  }
  run(ins_r.str());
  run("ANALYZE TABLE df_a");
  run("ANALYZE TABLE df_b");
  run("ANALYZE TABLE df_r");

  const std::string sql =
      "SELECT ls.k, ls.sv, rs.sw "
      "FROM (SELECT a.k, SUM(a.v) AS sv FROM df_a a "
      "JOIN df_b b ON a.k1 = b.k1 AND a.k2 = b.k2 GROUP BY a.k) ls "
      "JOIN (SELECT k, SUM(w) AS sw FROM df_r WHERE tag = 1 GROUP BY k) rs "
      "ON ls.k = rs.k ORDER BY ls.k";

  auto ro = db->BeginReadOnlyContext();
  auto exp_or = eng.Prepare(ro, "EXPLAIN ANALYZE " + sql);
  ASSERT_TRUE(exp_or.HasValue()) << exp_or.GetStatus();
  const auto exp_rows = DrainExecutor(exp_or.Value().get());
  ASSERT_EQ(exp_or.Value()->GetStatus(), Status::kSuccess);
  auto res_or = eng.Prepare(ro, sql);
  ASSERT_TRUE(res_or.HasValue()) << res_or.GetStatus();
  const auto actual = DrainExecutor(res_or.Value().get());
  ASSERT_EQ(res_or.Value()->GetStatus(), Status::kSuccess);
  ASSERT_EQ(ro.Abort(), Status::kSuccess);

  std::string full_explain;
  for (const auto& r : exp_rows) {
    if (r.Size() > 0 && !r[0].IsNull()) {
      full_explain.append(r[0].AsStringView());
      full_explain.push_back('\n');
    }
  }
  ASSERT_EQ(actual.size(), 1000U);
  for (int m = 0; m < 1000; ++m) {
    const int k = m * 2;
    EXPECT_EQ(actual[m][0].AsInt64(), k);
    EXPECT_EQ(actual[m][1].AsInt64(), 2 * ((k % 37) + 1));
    EXPECT_EQ(actual[m][2].AsInt64(), (k % 23) + 1);
  }
  EXPECT_NE(full_explain.find("plan_version=2"), std::string::npos)
      << full_explain;
  EXPECT_NE(full_explain.find("l1a_reopt[gen=2]"), std::string::npos)
      << full_explain;
}

TEST(PipelineP3bTest, A5FanoutCoExecutionSingleReadParityLimitAndSpill) {
  struct CountingRowSource final : public PipelineSource {
    std::vector<Row> rows;
    std::unique_ptr<RowVectorSource> inner;
    std::atomic<size_t> open_count{0};
    std::atomic<size_t> row_reads{0};

    explicit CountingRowSource(std::vector<Row> r) : rows(std::move(r)) {}
    Status Open(PipelineContext* ctx) override {
      open_count.fetch_add(1, std::memory_order_relaxed);
      inner = std::make_unique<RowVectorSource>(rows);
      return inner->Open(ctx);
    }
    bool CanReset() const noexcept override { return true; }
    Status Reset(PipelineContext* ctx) override { return Open(ctx); }
    StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena,
                            TileView* out, size_t max_rows) override {
      out->Reset();
      if (!inner) return false;
      ASSIGN_OR_RETURN(bool, got, inner->NextTile(ctx, arena, out, max_rows));
      if (got) {
        row_reads.fetch_add(out->Size(), std::memory_order_relaxed);
      }
      return got;
    }
    std::string Describe() const override { return "CountingRowSource"; }
  };

  const Schema in_schema(
      "t",
      {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
       Column("v", ValueType::kInt64), Column("pad", ValueType::kVarChar)});
  const Schema agg_schema(
      "agg", {Column("a", ValueType::kInt64), Column("cnt", ValueType::kInt64),
              Column("s", ValueType::kInt64)});
  constexpr int64_t kRows = 2000;
  std::vector<Row> rows;
  rows.reserve(kRows);
  int64_t exp_b1_sum = 0, exp_b2_sum = 0;
  int64_t exp_b1_cnt = 0, exp_b2_cnt = 0;
  for (int64_t i = 0; i < kRows; ++i) {
    const int64_t a = i % 10;
    const int64_t b = (i % 3) + 1;
    const int64_t v = (i % 41) + 1;
    if (b == 1) {
      exp_b1_sum += v;
      ++exp_b1_cnt;
    } else if (b == 2) {
      exp_b2_sum += v;
      ++exp_b2_cnt;
    }
    rows.push_back(
        Row({Value(a), Value(b), Value(v), Value(std::string(64, 'x'))}));
  }

  for (bool force_spill : {false, true}) {
    auto shared_src = std::make_shared<CountingRowSource>(rows);
    auto out0 = std::make_shared<DeferredPipelineSource>("OutB1");
    auto out1 = std::make_shared<DeferredPipelineSource>("OutB2");
    auto out2 = std::make_shared<DeferredPipelineSource>("OutLim");

    auto pred_eq = [&](int64_t rhs) {
      return BinaryExpressionExp(ColumnValueExp("b"), BinaryOperation::kEquals,
                                 ConstantValueExp(Value(rhs)));
    };
    auto make_agg_sink = [&](const std::string& label) {
      std::vector<Expression> gkeys{ColumnValueExp("a")};
      std::vector<Expression> aggs{
          AggregateExpressionExp(AggregationType::kCount,
                                 ConstantValueExp(Value(int64_t{1}))),
          AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"))};
      return std::make_shared<OocGroupAggSink>(
          in_schema, std::move(gkeys), std::move(aggs), agg_schema, label);
    };

    PipelineGraph g;
    g.output_schema = agg_schema;
    g.requested_dop = 1;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "AggB1",
        .source = shared_src,
        .operators = {std::make_shared<FilterOp>(pred_eq(1), in_schema)},
        .sink = make_agg_sink("AggB1"),
        .output_binding = out0});
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "AggB2",
        .source = shared_src,
        .operators = {std::make_shared<FilterOp>(pred_eq(2), in_schema)},
        .sink = make_agg_sink("AggB2"),
        .output_binding = out1});
    // Branch 2 stops early via LimitOp(5) without truncating branches 0 and 1.
    g.stages.push_back(PipelineStage{
        .id = 2,
        .name = "LimB3",
        .source = shared_src,
        .operators = {std::make_shared<FilterOp>(pred_eq(3), in_schema),
                      std::make_shared<LimitOp>(5)},
        .sink = make_agg_sink("AggLim"),
        .output_binding = out2});
    std::vector<OocSetOpInputStream> union_inputs;
    union_inputs.push_back(OocSetOpInputStream{out0, {}, agg_schema});
    union_inputs.push_back(OocSetOpInputStream{out1, {}, agg_schema});
    union_inputs.push_back(OocSetOpInputStream{out2, {}, agg_schema});
    g.stages.push_back(
        PipelineStage{.id = 3,
                      .name = "UnionRoot",
                      .source = std::make_shared<OocConcatSource>(
                          std::move(union_inputs), agg_schema),
                      .operators = {},
                      .sink = nullptr,
                      .output_binding = nullptr});

    ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
    mb.ResetForTest(32ULL << 20, 32ULL << 20, 32ULL << 20, false);
    const ScopeExit mb_guard([&mb] { mb.ResetForTest(0); });
    QueryMemoryCoordinator coord(&mb);
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        coord.AcquireGrant(force_spill ? (256ULL << 10) : (8ULL << 20),
                           64ULL << 10));
    PipelineRunner runner(nullptr, std::move(g), std::move(grant));
    std::vector<Row> actual;
    while (true) {
      TileView tile;
      if (runner.NextTile(&tile) == 0) break;
      for (uint32_t i = 0; i < tile.Size(); ++i) {
        actual.push_back(tile.RowAt(i));
      }
    }

    ASSERT_EQ(runner.GetStatus(), Status::kSuccess) << "spill=" << force_spill;
    EXPECT_EQ(shared_src->open_count.load(), 1U) << "spill=" << force_spill;
    EXPECT_EQ(shared_src->row_reads.load(), static_cast<size_t>(kRows))
        << "spill=" << force_spill;
    EXPECT_EQ(runner.Metrics().multi_consumer_fanout_groups, 1U);
    EXPECT_EQ(runner.Metrics().multi_consumer_fanout_branches, 3U);
    int64_t total_cnt = 0;
    int64_t total_sum = 0;
    for (const Row& r : actual) {
      total_cnt += r[1].AsInt64();
      total_sum += r[2].AsInt64();
    }
    EXPECT_EQ(total_cnt, exp_b1_cnt + exp_b2_cnt + 5)
        << "spill=" << force_spill;
    EXPECT_GT(total_sum, exp_b1_sum + exp_b2_sum);
  }
}

TEST(PipelineP3bTest, A5SqlEndToEndMultiBranchCteRollupAndSharedScan) {
  const std::string db_name = "p5_a5_sql_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit db_cleanup([&db] { db->DeleteAll(); });
  SqlEngine eng(*db);
  auto run = [&](const std::string& sql) {
    TransactionContext tx = db->BeginContext();
    auto exec_or = eng.Prepare(tx, sql);
    ASSERT_TRUE(exec_or.HasValue()) << sql << ": " << exec_or.GetStatus();
    (void)DrainExecutor(exec_or.Value().get());
    ASSERT_EQ(exec_or.Value()->GetStatus(), Status::kSuccess) << sql;
    ASSERT_EQ(tx.PreCommit(), Status::kSuccess) << sql;
  };
  run("CREATE TABLE a5_t (id INT64 PRIMARY KEY, a INT64 NOT NULL, "
      "b INT64 NOT NULL, v INT64 NOT NULL)");
  std::ostringstream ins;
  ins << "INSERT INTO a5_t VALUES ";
  constexpr int kRows = 1200;
  for (int i = 0; i < kRows; ++i) {
    if (i > 0) ins << ",";
    ins << "(" << i << "," << (i % 6) << "," << ((i % 3) + 1) << ","
        << ((i % 17) + 1) << ")";
  }
  run(ins.str());
  run("ANALYZE TABLE a5_t");

  auto query_rows_and_explain = [&](const std::string& sql,
                                    std::string* explain_out) {
    auto ro = db->BeginReadOnlyContext();
    std::vector<Row> rows;
    auto exp_or = eng.Prepare(ro, "EXPLAIN ANALYZE " + sql);
    EXPECT_TRUE(exp_or.HasValue())
        << sql << ": " << exp_or.GetStatus() << " err=" << eng.LastError();
    if (exp_or.HasValue()) {
      const auto exp_rows = DrainExecutor(exp_or.Value().get());
      EXPECT_EQ(exp_or.Value()->GetStatus(), Status::kSuccess)
          << sql << " err=" << eng.LastError();
      std::string exp_text;
      for (const auto& r : exp_rows) {
        if (r.Size() > 0 && !r[0].IsNull()) {
          exp_text.append(r[0].AsStringView());
          exp_text.push_back('\n');
        }
      }
      if (explain_out) *explain_out = std::move(exp_text);
    }
    auto res_or = eng.Prepare(ro, sql);
    EXPECT_TRUE(res_or.HasValue())
        << sql << ": " << res_or.GetStatus() << " err=" << eng.LastError();
    if (res_or.HasValue()) {
      rows = DrainExecutor(res_or.Value().get());
      EXPECT_EQ(res_or.Value()->GetStatus(), Status::kSuccess)
          << sql << " err=" << eng.LastError();
    }
    EXPECT_EQ(ro.Abort(), Status::kSuccess);
    return rows;
  };

  // 1. Multi-branch CTE: SharedCteSink bypassed into a single Fanout pass.
  std::string cte_exp;
  const auto cte_rows = query_rows_and_explain(
      "WITH c AS (SELECT id, a, b, v FROM a5_t) "
      "SELECT 1 AS br, a, COUNT(*) AS cnt, SUM(v) AS sv FROM c "
      "WHERE b = 1 GROUP BY a "
      "UNION ALL "
      "SELECT 2 AS br, a, COUNT(*) AS cnt, SUM(v) AS sv FROM c "
      "WHERE b = 2 GROUP BY a "
      "UNION ALL "
      "SELECT 3 AS br, a, COUNT(*) AS cnt, SUM(v) AS sv FROM c "
      "WHERE b = 3 GROUP BY a "
      "ORDER BY br, a",
      &cte_exp);
  EXPECT_NE(cte_exp.find("fanout_groups=1"), std::string::npos) << cte_exp;
  EXPECT_NE(cte_exp.find("fanout_branches=3"), std::string::npos) << cte_exp;

  // 2. Shared base-table filtered scan UNION ALL: single
  // ParallelTableScanSource.
  std::string scan_exp;
  const auto scan_rows = query_rows_and_explain(
      "SELECT 1 AS br, a, COUNT(*) AS cnt, SUM(v) AS sv FROM a5_t "
      "WHERE b = 1 GROUP BY a "
      "UNION ALL "
      "SELECT 2 AS br, a, COUNT(*) AS cnt, SUM(v) AS sv FROM a5_t "
      "WHERE b = 2 GROUP BY a "
      "UNION ALL "
      "SELECT 3 AS br, a, COUNT(*) AS cnt, SUM(v) AS sv FROM a5_t "
      "WHERE b = 3 GROUP BY a "
      "ORDER BY br, a",
      &scan_exp);
  EXPECT_NE(scan_exp.find("fanout_groups=1"), std::string::npos) << scan_exp;
  EXPECT_NE(scan_exp.find("fanout_branches=3"), std::string::npos) << scan_exp;
  EXPECT_EQ(cte_rows, scan_rows);

  // Reference check via single-pass GROUP BY b, a.
  const auto ref_rows = query_rows_and_explain(
      "SELECT b AS br, a, COUNT(*) AS cnt, SUM(v) AS sv FROM a5_t "
      "GROUP BY b, a ORDER BY br, a",
      nullptr);
  EXPECT_EQ(scan_rows, ref_rows);

  // 3. ROLLUP parity check (also exercises A5 fan-out on ROLLUP CTE lattice).
  std::string rollup_exp;
  const auto rollup_rows = query_rows_and_explain(
      "SELECT a, b, COUNT(*) AS cnt, SUM(v) AS sv FROM a5_t "
      "GROUP BY ROLLUP(a, b) ORDER BY a NULLS LAST, b NULLS LAST",
      &rollup_exp);
  const auto rollup_oracle = query_rows_and_explain(
      "SELECT a, b, cnt, sv FROM ("
      "  SELECT a, b, COUNT(*) AS cnt, SUM(v) AS sv FROM a5_t GROUP BY a, b "
      "  UNION ALL "
      "  SELECT a, CAST(NULL AS INT64) AS b, COUNT(*) AS cnt, SUM(v) AS sv "
      "  FROM a5_t GROUP BY a "
      "  UNION ALL "
      "  SELECT CAST(NULL AS INT64) AS a, CAST(NULL AS INT64) AS b, "
      "  COUNT(*) AS cnt, SUM(v) AS sv FROM a5_t"
      ") u ORDER BY a NULLS LAST, b NULLS LAST",
      nullptr);
  EXPECT_EQ(rollup_rows, rollup_oracle);
  EXPECT_NE(rollup_exp.find("fanout_groups="), std::string::npos) << rollup_exp;

  // 4. Unordered UNION ALL over shared CTE (E5 shape, no ORDER BY): must
  // promote OnDemand branch bindings into FanoutPipelineSink and eliminate
  // SharedCteMaterialize.
  std::string e5_exp;
  const auto e5_rows = query_rows_and_explain(
      "WITH base AS (SELECT a, b, v FROM a5_t WHERE v > 10) "
      "SELECT SUM(v) AS s FROM base WHERE b < 2 "
      "UNION ALL "
      "SELECT SUM(CAST(a AS DOUBLE)) AS s FROM base WHERE b >= 2",
      &e5_exp);
  EXPECT_NE(e5_exp.find("fanout_groups=1"), std::string::npos) << e5_exp;
  EXPECT_NE(e5_exp.find("fanout_branches=2"), std::string::npos) << e5_exp;
  EXPECT_NE(e5_exp.find("-> Fanout(2)"), std::string::npos) << e5_exp;
  EXPECT_EQ(e5_exp.find("-> SharedCteMaterialize"), std::string::npos)
      << e5_exp;
  const auto e5_oracle = query_rows_and_explain(
      "SELECT SUM(v) AS s FROM a5_t WHERE v > 10 AND b < 2 "
      "UNION ALL "
      "SELECT SUM(CAST(a AS DOUBLE)) AS s FROM a5_t WHERE v > 10 AND b >= 2",
      nullptr);
  ASSERT_EQ(e5_rows.size(), 2U);
  EXPECT_EQ(e5_rows, e5_oracle);

  // 5. LIMIT 1 over unordered UNION ALL with a failing second branch must keep
  // OnDemand lazy evaluation so the second branch's error is not triggered.
  const auto lim_rows = query_rows_and_explain(
      "WITH base AS (SELECT a, b, v FROM a5_t WHERE v > 10) "
      "SELECT SUM(v) AS s FROM base WHERE b < 2 "
      "UNION ALL "
      "SELECT SUM(DIV(a, 0)) AS s FROM base WHERE b >= 2 "
      "LIMIT 1",
      nullptr);
  ASSERT_EQ(lim_rows.size(), 1U);
  EXPECT_EQ(lim_rows[0], e5_oracle[0]);
}

TEST(PipelineP3bTest, L20TileRefillBufferTypesNullsPositionsAndPinOwnership) {
  const Schema schema(
      "r", {Column("k", ValueType::kInt64), Column("d", ValueType::kDouble),
            Column("s", ValueType::kVarChar), Column("n", ValueType::kNull)});
  TileRefillBuffer buf;
  std::vector<Row> expected;
  std::vector<RowPosition> expected_pos;
  const std::array<uint32_t, 5> piece_sizes{13, 64, 51, 17, 100};
  int64_t next_id = 0;

  for (size_t pi = 0; pi < piece_sizes.size(); ++pi) {
    TileArena src_arena = MakePipelineWireArena();
    DataChunk dc(schema);
    std::vector<RowPosition> pos_vec;
    for (uint32_t j = 0; j < piece_sizes[pi]; ++j) {
      const int64_t id = next_id++;
      Value kv = (id % 7 == 0) ? Value() : Value(id);
      Value dv;
      if (id % 11 == 0) {
        dv = Value();
      } else if (id % 13 == 0) {
        dv = Value(-0.0);
      } else if (id % 19 == 0) {
        dv = Value(std::numeric_limits<double>::quiet_NaN());
      } else {
        dv = Value(static_cast<double>(id) * 0.5);
      }
      Value sv;
      if (id % 5 == 0) {
        sv = Value();
      } else if (id % 2 == 0) {
        sv = Value("short_" + std::to_string(id % 100));
      } else {
        sv = Value("long_indirect_payload_string_" + std::to_string(id));
      }
      Row row({kv, dv, sv, Value()});
      const RowPosition rp{static_cast<page_id_t>(10 + pi),
                           static_cast<slot_t>(j)};
      dc.Append(row);
      pos_vec.push_back(rp);
      expected.push_back(std::move(row));
      expected_pos.push_back(rp);
    }
    TileView tile;
    ASSERT_SUCCESS(TileViewFromDataChunk(dc, src_arena, &tile));
    ASSIGN_OR_ASSERT_FAIL(
        RowPosition*, raw_pos,
        src_arena.AllocTypedPadded<RowPosition>(pos_vec.size()));
    std::memcpy(raw_pos, pos_vec.data(), pos_vec.size() * sizeof(RowPosition));
    tile.SetPositions(raw_pos);
    ASSIGN_OR_ASSERT_FAIL(bool, added, buf.AppendOrNeedsFlush(tile));
    ASSERT_TRUE(added);
    // Destroy src_arena immediately after each piece to prove copied payloads
    // do not dangle.
    src_arena.ReleaseAll();
  }

  EXPECT_EQ(buf.StagedTileCount(), piece_sizes.size());
  EXPECT_EQ(buf.BufferedRows(), expected.size());
  TileArena out_arena = MakePipelineWireArena();
  TileView out;
  uint64_t coalesced = 0;
  ASSERT_SUCCESS(buf.Flush(out_arena, &out, &coalesced));
  EXPECT_TRUE(buf.Empty());
  EXPECT_EQ(coalesced, piece_sizes.size());
  ASSERT_EQ(out.Size(), expected.size());
  ASSERT_TRUE(out.HasPositions());
  for (uint32_t i = 0; i < out.Size(); ++i) {
    const Row got = out.RowAt(i);
    EXPECT_EQ(out.PositionAt(i), expected_pos[i]) << "row " << i;
    EXPECT_EQ(got[0], expected[i][0]) << "row " << i;
    if (expected[i][1].IsNull()) {
      EXPECT_TRUE(got[1].IsNull()) << "row " << i;
    } else if (std::isnan(expected[i][1].AsDouble())) {
      EXPECT_TRUE(std::isnan(got[1].AsDouble())) << "row " << i;
    } else {
      EXPECT_EQ(std::bit_cast<uint64_t>(got[1].AsDouble()),
                std::bit_cast<uint64_t>(expected[i][1].AsDouble()))
          << "row " << i;
    }
    EXPECT_EQ(got[2], expected[i][2]) << "row " << i;
    EXPECT_TRUE(got[3].IsNull()) << "row " << i;
  }

  // Zero-column tiles and single-piece zero-copy pin path.
  {
    TileRefillBuffer zbuf;
    TileView z1, z2;
    z1.SetColumns(17, {});
    z2.SetColumns(29, {});
    ASSIGN_OR_ASSERT_FAIL(bool, a1, zbuf.AppendOrNeedsFlush(z1));
    ASSIGN_OR_ASSERT_FAIL(bool, a2, zbuf.AppendOrNeedsFlush(z2));
    ASSERT_TRUE(a1 && a2);
    TileArena za = MakePipelineWireArena();
    TileView zout;
    uint64_t zc = 0;
    ASSERT_SUCCESS(zbuf.Flush(za, &zout, &zc));
    EXPECT_EQ(zout.Size(), 46U);
    EXPECT_EQ(zout.ColumnCount(), 0U);
    EXPECT_EQ(zc, 2U);
  }
}

TEST(PipelineP3bTest,
     L20MorselOuterLoopAndSparseFilterRefillParityAndTelemetry) {
  // Part 1: Direct PipelineRunner test verifying sparse filtered tiles coalesce
  // before downstream dense sink, reducing ConsumeTile calls while preserving
  // exact FIFO order and LIMIT non-overpull.
  const Schema schema(
      "s", {Column("id", ValueType::kInt64), Column("v", ValueType::kInt64)});
  class CountingSink final : public PipelineSink {
   public:
    Status Init(PipelineContext*, size_t) override { return Status::kSuccess; }
    Status ConsumeTile(PipelineContext*, size_t, const TileView& in) override {
      consume_calls.fetch_add(1, std::memory_order_relaxed);
      for (uint32_t i = 0; i < in.Size(); ++i) {
        rows.push_back(in.RowAt(i));
      }
      return Status::kSuccess;
    }
    Status OnSpillRequested(PipelineContext*) override {
      return Status::kSuccess;
    }
    Status Combine(PipelineContext*) override { return Status::kSuccess; }
    StatusOr<std::shared_ptr<PipelineSource>> Finalize(
        PipelineContext*) override {
      return std::make_shared<RowVectorSource>(rows, "Counted");
    }
    [[nodiscard]] bool SupportsSelectionInput() const noexcept override {
      return false;
    }
    [[nodiscard]] std::string Describe() const override { return "Counting"; }

    std::atomic<uint64_t> consume_calls{0};
    std::vector<Row> rows;
  };

  constexpr int64_t kTiles = 16;
  constexpr int64_t kRowsPerTile = 1024;
  std::vector<Row> input_rows;
  input_rows.reserve(kTiles * kRowsPerTile);
  std::vector<Row> expected_sparse;
  for (int64_t i = 0; i < kTiles * kRowsPerTile; ++i) {
    Row r({Value(i), Value(i % 50)});
    if ((i % 50) == 0) {
      expected_sparse.push_back(r);
    }
    input_rows.push_back(std::move(r));
  }
  auto pred = BinaryExpressionExp(ColumnValueExp(ColumnName("s", "v")),
                                  BinaryOperation::kEquals,
                                  ConstantValueExp(Value(int64_t{0})));
  {
    auto sink = std::make_shared<CountingSink>();
    auto def = std::make_shared<DeferredPipelineSource>("out");
    PipelineGraph graph;
    graph.stages.push_back(PipelineStage{
        .id = 0,
        .name = "SparseRefillStage",
        .source = std::make_shared<RowVectorSource>(input_rows, "Input"),
        .operators = {std::make_shared<FilterOp>(pred, schema)},
        .sink = sink,
        .output_binding = def,
    });
    graph.stages.push_back(PipelineStage{
        .id = 1,
        .name = "Root",
        .source = def,
        .operators = {},
        .sink = nullptr,
        .output_binding = nullptr,
    });
    ASSERT_SUCCESS(graph.Verify());
    PipelineRunner runner(nullptr, std::move(graph), QueryMemoryGrant{});
    std::vector<Row> got;
    while (true) {
      TileView tile;
      if (runner.NextTile(&tile) == 0) break;
      for (uint32_t i = 0; i < tile.Size(); ++i) {
        got.push_back(tile.RowAt(i));
      }
    }
    ASSERT_EQ(runner.GetStatus(), Status::kSuccess);
    EXPECT_EQ(got, expected_sparse);
    // 16 sparse ~20-row tiles (~328 rows total) coalesce into 1 dense sink
    // call.
    EXPECT_LE(sink->consume_calls.load(), 2U);
    const auto metrics = runner.Metrics();
    EXPECT_GE(metrics.morsel_refill_flushes, 1U);
    EXPECT_GE(metrics.morsel_refill_tiles_coalesced, 10U);
  }

  // Part 2: Live SQL E2E across 0%, 1%, 10%, 50%, 100% selectivity, NULLs,
  // LIMIT, and tight-grant OOC spill.
  const std::string db_name = "p5_l20_sql_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit db_cleanup([&db] { db->DeleteAll(); });
  SqlEngine eng(*db);
  auto exec_dml = [&](const std::string& sql) {
    TransactionContext tx = db->BeginContext();
    auto ex_or = eng.Prepare(tx, sql);
    ASSERT_TRUE(ex_or.HasValue()) << sql << ": " << eng.LastError();
    (void)DrainExecutor(ex_or.Value().get());
    ASSERT_EQ(ex_or.Value()->GetStatus(), Status::kSuccess) << sql;
    ASSERT_EQ(tx.PreCommit(), Status::kSuccess) << sql;
  };
  exec_dml(
      "CREATE TABLE l20_t (id INT64 PRIMARY KEY, k INT64, g INT64, "
      "v INT64, tag STRING)");
  constexpr int kSqlRows = 16000;
  for (int base = 0; base < kSqlRows; base += 1000) {
    std::ostringstream ins;
    ins << "INSERT INTO l20_t VALUES ";
    for (int i = base; i < base + 1000; ++i) {
      if (i > base) ins << ",";
      if (i % 97 == 0) {
        ins << "(" << i << ",NULL," << (i % 8) << ",NULL,NULL)";
      } else {
        ins << "(" << i << "," << (i % 100) << "," << (i % 8) << ","
            << ((i % 23) + 1) << ",'payload_string_" << (i % 37) << "')";
      }
    }
    exec_dml(ins.str());
  }
  exec_dml("ANALYZE TABLE l20_t");

  auto run_q = [&](const std::string& sql, std::string* exp_out) {
    auto ro = db->BeginReadOnlyContext();
    if (exp_out != nullptr) {
      auto eor = eng.Prepare(ro, "EXPLAIN ANALYZE " + sql);
      EXPECT_TRUE(eor.HasValue()) << sql << ": " << eng.LastError();
      if (eor.HasValue()) {
        std::string txt;
        for (const auto& r : DrainExecutor(eor.Value().get())) {
          if (r.Size() > 0 && !r[0].IsNull()) {
            txt.append(r[0].AsStringView());
            txt.push_back('\n');
          }
        }
        *exp_out = std::move(txt);
      }
    }
    auto qor = eng.Prepare(ro, sql);
    EXPECT_TRUE(qor.HasValue()) << sql << ": " << eng.LastError();
    std::vector<Row> rows;
    if (qor.HasValue()) {
      rows = DrainExecutor(qor.Value().get());
      EXPECT_EQ(qor.Value()->GetStatus(), Status::kSuccess) << sql;
    }
    EXPECT_EQ(ro.Abort(), Status::kSuccess);
    return rows;
  };

  // Compute reference answers in C++ for 0%, 1%, 10%, 50%, 100% selectivity.
  for (const int cutoff : {0, 1, 10, 50, 100}) {
    std::map<int64_t, std::pair<int64_t, int64_t>> expected_agg;
    for (int i = 0; i < kSqlRows; ++i) {
      if (i % 97 == 0) continue;  // k IS NULL -> filtered out by k < cutoff
      if ((i % 100) < cutoff) {
        auto& entry = expected_agg[i % 8];
        entry.first += 1;
        entry.second +=
            ((i % 23) + 1) * 2 +
            static_cast<int64_t>(
                std::string("payload_string_" + std::to_string(i % 37)).size());
      }
    }
    const std::string sql =
        "SELECT g, COUNT(*) AS c, SUM(v * 2 + LENGTH(tag)) AS s "
        "FROM l20_t WHERE k < " +
        std::to_string(cutoff) + " GROUP BY g ORDER BY g";
    std::string exp;
    const auto got = run_q(sql, &exp);
    ASSERT_EQ(got.size(), expected_agg.size()) << "cutoff=" << cutoff;
    size_t idx = 0;
    for (const auto& [g, cs] : expected_agg) {
      EXPECT_EQ(got[idx][0].AsInt64(), g) << "cutoff=" << cutoff;
      EXPECT_EQ(got[idx][1].AsInt64(), cs.first) << "cutoff=" << cutoff;
      EXPECT_EQ(got[idx][2].AsInt64(), cs.second) << "cutoff=" << cutoff;
      ++idx;
    }
  }

  // Sparse non-pushed FilterOp on aggregate output over 16k grouped rows (~2.5%
  // selectivity across 16 tiles): verifies L20 sparse-filter refill triggers
  // live in SQL and matches exact reference aggregation.
  {
    std::map<int64_t, std::pair<int64_t, int64_t>> expected_mod;
    for (int i = 0; i < kSqlRows; ++i) {
      if (i % 97 == 0) continue;  // v IS NULL -> SUM(v) IS NULL
      const int64_t s = (i % 23) + 1;
      if (((s + i) % 40) == 0) {
        auto& entry = expected_mod[i % 8];
        entry.first += 1;
        entry.second += s;
      }
    }
    std::string mod_exp;
    const auto mod_got = run_q(
        "SELECT g, COUNT(*) AS c, SUM(s) AS tot FROM ("
        "  SELECT id, g, SUM(v) AS s FROM l20_t GROUP BY id, g"
        ") sub WHERE MOD(s + id, 40) = 0 GROUP BY g ORDER BY g",
        &mod_exp);
    ASSERT_EQ(mod_got.size(), expected_mod.size());
    size_t idx = 0;
    for (const auto& [g, cs] : expected_mod) {
      EXPECT_EQ(mod_got[idx][0].AsInt64(), g);
      EXPECT_EQ(mod_got[idx][1].AsInt64(), cs.first);
      EXPECT_EQ(mod_got[idx][2].AsInt64(), cs.second);
      ++idx;
    }
    EXPECT_NE(mod_exp.find("morsel_refills="), std::string::npos) << mod_exp;
  }

  // Tight-grant forced spill parity on sparse filtered aggregation.
  {
    TestKnobsGuard spill_guard(size_t{256} << 10, /*always_spill=*/true);
    const auto spilled = run_q(
        "SELECT g, COUNT(*) AS c, SUM(v * 2 + LENGTH(tag)) AS s "
        "FROM l20_t WHERE k < 10 GROUP BY g ORDER BY g",
        nullptr);
    EXPECT_EQ(spilled.size(), 8U);
  }

  // LIMIT parity check.
  const auto lim_rows = run_q(
      "SELECT id, k FROM l20_t WHERE k < 10 ORDER BY id LIMIT 7", nullptr);
  ASSERT_EQ(lim_rows.size(), 7U);
  for (size_t i = 0; i < lim_rows.size(); ++i) {
    EXPECT_LT(lim_rows[i][1].AsInt64(), 10);
  }
}

TEST(PipelineP3bTest, F3L23ColumnarSwcSpillAcrossJoinDistinctAndGroupAgg) {
  // 1. Direct verification of shared 64B SWC radix scatter primitive
  // (`ScatterRowIndicesWithSwc`) with skip sentinels and tight-grant fallback.
  {
    constexpr size_t kFanout = 16;
    constexpr uint32_t kRows = 1024;
    std::vector<uint32_t> bucket_ids(kRows);
    std::vector<uint32_t> phys_rows(kRows);
    std::vector<std::vector<uint32_t>> expected(kFanout);
    for (uint32_t i = 0; i < kRows; ++i) {
      phys_rows[i] = i * 2U + 1U;
      if ((i % 13U) == 0U) {
        bucket_ids[i] = ooc::kSwcSkipBucket;
      } else {
        const uint32_t b = (i * 7U + 3U) % kFanout;
        bucket_ids[i] = b;
        expected[b].push_back(phys_rows[i]);
      }
    }
    std::array<size_t, kFanout + 1> counts{};
    std::array<size_t, kFanout + 1> cursor{};
    std::vector<uint32_t> scattered(kRows);
    bool used_swc = false;
    const size_t kept = ooc::ScatterRowIndicesWithSwc(
        kFanout, bucket_ids, phys_rows, nullptr, counts.data(), cursor.data(),
        scattered.data(), &used_swc);
    EXPECT_TRUE(used_swc);
    size_t exp_total = 0;
    for (size_t b = 0; b < kFanout; ++b) {
      exp_total += expected[b].size();
      const size_t len = counts[b + 1] - counts[b];
      ASSERT_EQ(len, expected[b].size()) << "bucket=" << b;
      for (size_t j = 0; j < len; ++j) {
        EXPECT_EQ(scattered[counts[b] + j], expected[b][j])
            << "bucket=" << b << " idx=" << j;
      }
    }
    EXPECT_EQ(kept, exp_total);
  }

  // 2. End-to-end forced-spill parity across Grace HashJoin (int64 + varchar +
  // composite keys + NULLs + repartition), OocDistinctSink, and non-combinable
  // OocGroupAggSink (COUNT(DISTINCT ...)) under tight budget.
  const std::string db_name = "p5_f3_swc_sql_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit db_cleanup([&db] { db->DeleteAll(); });
  SqlEngine eng(*db);
  auto exec_dml = [&](const std::string& sql) {
    TransactionContext tx = db->BeginContext();
    auto ex_or = eng.Prepare(tx, sql);
    ASSERT_TRUE(ex_or.HasValue()) << sql << ": " << eng.LastError();
    (void)DrainExecutor(ex_or.Value().get());
    ASSERT_EQ(ex_or.Value()->GetStatus(), Status::kSuccess) << sql;
    ASSERT_EQ(tx.PreCommit(), Status::kSuccess) << sql;
  };
  exec_dml(
      "CREATE TABLE f3_l (id INT64 PRIMARY KEY, k INT64, sk STRING, "
      "v INT64)");
  exec_dml(
      "CREATE TABLE f3_r (id INT64 PRIMARY KEY, k INT64, sk STRING, "
      "w INT64)");
  constexpr int kRows = 2400;
  for (int base = 0; base < kRows; base += 600) {
    std::ostringstream il, ir;
    il << "INSERT INTO f3_l VALUES ";
    ir << "INSERT INTO f3_r VALUES ";
    for (int i = base; i < base + 600; ++i) {
      if (i > base) {
        il << ",";
        ir << ",";
      }
      if (i % 41 == 0) {
        il << "(" << i << ",NULL,NULL," << i << ")";
        ir << "(" << i << ",NULL,NULL," << (i * 2) << ")";
      } else {
        const int64_t k = (i % 150) - 50;
        il << "(" << i << "," << k << ",'key_payload_" << (i % 90) << "',"
           << ((i % 19) + 1) << ")";
        ir << "(" << i << "," << k << ",'key_payload_" << ((i * 3) % 90) << "',"
           << ((i % 11) + 1) << ")";
      }
    }
    exec_dml(il.str());
    exec_dml(ir.str());
  }
  exec_dml("ANALYZE TABLE f3_l");
  exec_dml("ANALYZE TABLE f3_r");

  auto run_q = [&](const std::string& sql) {
    auto ro = db->BeginReadOnlyContext();
    auto qor = eng.Prepare(ro, sql);
    EXPECT_TRUE(qor.HasValue()) << sql << ": " << eng.LastError();
    std::vector<Row> rows;
    if (qor.HasValue()) {
      rows = DrainExecutor(qor.Value().get());
      EXPECT_EQ(qor.Value()->GetStatus(), Status::kSuccess) << sql;
    }
    EXPECT_EQ(ro.Abort(), Status::kSuccess);
    return rows;
  };

  const std::vector<std::string> queries = {
      // INT64 equi-join (includes negative keys and NULLs).
      "SELECT COUNT(*), SUM(l.v + r.w) FROM f3_l l JOIN f3_r r ON l.k = r.k",
      // Composite INT64 + STRING equi-join.
      "SELECT COUNT(*), SUM(l.v * r.w) FROM f3_l l JOIN f3_r r "
      "ON l.k = r.k AND l.sk = r.sk",
      // SELECT DISTINCT on multi-column keys.
      "SELECT DISTINCT k, sk FROM f3_l ORDER BY k NULLS LAST, sk NULLS LAST",
      // Non-combinable grouped aggregate (COUNT(DISTINCT ...)) hitting
      // RecursivePartitioner columnar tile spill.
      "SELECT k, COUNT(DISTINCT sk) AS dsk, COUNT(DISTINCT v) AS dv "
      "FROM f3_l GROUP BY k ORDER BY k NULLS LAST",
  };
  for (const std::string& q : queries) {
    const auto mem_rows = run_q(q);
    TestKnobsGuard spill_guard(size_t{96} << 10, /*always_spill=*/true);
    const auto spilled_rows = run_q(q);
    EXPECT_EQ(spilled_rows, mem_rows) << q;
  }
}

TEST(PipelineP3bTest, A4L12JoinPartitionChainAndConsecutiveBlockingChainE2E) {
  const std::string db_name = "p5_a4_l12_join_chain_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit db_cleanup([&db] { db->DeleteAll(); });
  SqlEngine eng(*db);
  auto exec_dml = [&](const std::string& sql) {
    TransactionContext tx = db->BeginContext();
    auto ex_or = eng.Prepare(tx, sql);
    ASSERT_TRUE(ex_or.HasValue()) << sql << ": " << eng.LastError();
    (void)DrainExecutor(ex_or.Value().get());
    ASSERT_EQ(ex_or.Value()->GetStatus(), Status::kSuccess) << sql;
    ASSERT_EQ(tx.PreCommit(), Status::kSuccess) << sql;
  };
  exec_dml(
      "CREATE TABLE a4_l (id INT64 PRIMARY KEY, k INT64, tag STRING, "
      "v INT64)");
  exec_dml(
      "CREATE TABLE a4_r (id INT64 PRIMARY KEY, k INT64, tag STRING, "
      "w INT64)");
  exec_dml("CREATE TABLE a4_empty (id INT64 PRIMARY KEY, k INT64, w INT64)");
  constexpr int kRows = 800;
  for (int base = 0; base < kRows; base += 200) {
    std::ostringstream il, ir;
    il << "INSERT INTO a4_l VALUES ";
    ir << "INSERT INTO a4_r VALUES ";
    for (int i = base; i < base + 200; ++i) {
      if (i > base) {
        il << ",";
        ir << ",";
      }
      if (i % 37 == 0) {
        il << "(" << i << ",NULL,'null_tag'," << (i % 13) << ")";
        ir << "(" << i << ",NULL,'null_tag'," << (i % 7) << ")";
      } else {
        // Skewed hot key 0 for 25% of rows + distributed keys -30..79.
        const int64_t kl = (i % 4 == 0) ? 0 : ((i % 110) - 30);
        const int64_t kr = (i % 4 == 0) ? 0 : ((i % 90) - 30);
        il << "(" << i << "," << kl << ",'t" << (i % 7) << "',"
           << ((i % 23) + 1) << ")";
        ir << "(" << i << "," << kr << ",'t" << (i % 5) << "',"
           << ((i % 17) + 1) << ")";
      }
    }
    exec_dml(il.str());
    exec_dml(ir.str());
  }
  exec_dml("ANALYZE TABLE a4_l");
  exec_dml("ANALYZE TABLE a4_r");

  auto run_q = [&](const std::string& sql, std::string* explain_out = nullptr) {
    auto ro = db->BeginReadOnlyContext();
    auto qor = eng.Prepare(ro, sql);
    EXPECT_TRUE(qor.HasValue()) << sql << ": " << eng.LastError();
    std::vector<Row> rows;
    if (qor.HasValue()) {
      rows = DrainExecutor(qor.Value().get());
      EXPECT_EQ(qor.Value()->GetStatus(), Status::kSuccess) << sql;
    }
    EXPECT_EQ(ro.Abort(), Status::kSuccess);
    if (explain_out != nullptr) {
      auto eo = db->BeginReadOnlyContext();
      auto eor = eng.Prepare(eo, "EXPLAIN ANALYZE " + sql);
      EXPECT_TRUE(eor.HasValue()) << sql << ": " << eng.LastError();
      if (eor.HasValue()) {
        std::ostringstream oss;
        for (const Row& r : DrainExecutor(eor.Value().get())) {
          oss << r.ToString() << "\n";
        }
        EXPECT_EQ(eor.Value()->GetStatus(), Status::kSuccess) << sql;
        *explain_out = oss.str();
      }
      EXPECT_EQ(eo.Abort(), Status::kSuccess);
    }
    return rows;
  };
  auto sorted_rows = [](std::vector<Row> rows) {
    std::sort(rows.begin(), rows.end(), [](const Row& a, const Row& b) {
      return a.ToString() < b.ToString();
    });
    return rows;
  };

  struct Case {
    std::string sql;
    bool expect_join_chain;
    bool ordered;
  };
  const std::vector<Case> cases = {
      // Root-stage GroupAgg after INNER JOIN (no ORDER BY).
      {"SELECT l.k, COUNT(*), SUM(l.v + r.w) FROM a4_l l JOIN a4_r r "
       "ON l.k = r.k GROUP BY l.k",
       true, false},
      // Non-root GroupAgg after INNER JOIN (with ORDER BY + HAVING +
      // COUNT(DISTINCT ...)).
      {"SELECT l.k, COUNT(*), SUM(l.v * r.w), COUNT(DISTINCT r.tag) "
       "FROM a4_l l JOIN a4_r r ON l.k = r.k "
       "GROUP BY l.k HAVING COUNT(*) > 5 ORDER BY l.k",
       true, true},
      // Grouping on the RIGHT join key of an INNER JOIN.
      {"SELECT r.k, SUM(l.v + r.w) FROM a4_l l JOIN a4_r r "
       "ON l.k = r.k GROUP BY r.k ORDER BY r.k",
       true, true},
      // Superset GROUP BY (K_join ⊂ K_down) with post-join WHERE filter.
      {"SELECT l.k, l.tag, SUM(l.v + r.w) FROM a4_l l JOIN a4_r r "
       "ON l.k = r.k WHERE l.v + r.w > 12 "
       "GROUP BY l.k, l.tag ORDER BY l.k, l.tag",
       true, true},
      // LEFT OUTER JOIN grouped by LEFT key (NULL keys + unmatched left rows).
      {"SELECT l.k, COUNT(*), SUM(COALESCE(r.w, 0)) FROM a4_l l "
       "LEFT OUTER JOIN a4_r r ON l.k = r.k "
       "GROUP BY l.k ORDER BY l.k NULLS FIRST",
       true, true},
      // LEFT OUTER JOIN grouped by RIGHT key: must fail closed and still match.
      {"SELECT r.k, COUNT(*), SUM(l.v) FROM a4_l l "
       "LEFT OUTER JOIN a4_r r ON l.k = r.k "
       "GROUP BY r.k ORDER BY r.k NULLS FIRST",
       false, true},
      // HashJoin -> SELECT DISTINCT (K_join ⊆ K_down).
      {"SELECT DISTINCT l.k, r.tag FROM a4_l l JOIN a4_r r ON l.k = r.k "
       "ORDER BY l.k, r.tag",
       true, true},
      // Empty build table INNER JOIN (fast short-circuit) and LEFT OUTER JOIN.
      {"SELECT l.k, COUNT(*) FROM a4_l l JOIN a4_empty r ON l.k = r.k "
       "GROUP BY l.k ORDER BY l.k",
       true, true},
      {"SELECT l.k, COUNT(*), SUM(COALESCE(r.w, 0)) FROM a4_l l "
       "LEFT OUTER JOIN a4_empty r ON l.k = r.k "
       "GROUP BY l.k ORDER BY l.k NULLS FIRST",
       true, true},
  };

  for (const Case& tc : cases) {
    const auto mem_rows = run_q(tc.sql);
    std::string explain_text;
    std::vector<Row> chain_rows;
    {
      TestKnobsGuard spill_guard(size_t{96} << 10, /*always_spill=*/true);
      chain_rows = run_q(tc.sql, &explain_text);
    }
    if (tc.ordered) {
      EXPECT_EQ(chain_rows, mem_rows) << tc.sql;
    } else {
      EXPECT_EQ(sorted_rows(chain_rows), sorted_rows(mem_rows)) << tc.sql;
    }
    if (tc.expect_join_chain) {
      EXPECT_NE(explain_text.find("JoinPartitionChain("), std::string::npos)
          << tc.sql << "\n"
          << explain_text;
      EXPECT_NE(explain_text.find("partition_chains=1/"), std::string::npos)
          << tc.sql << "\n"
          << explain_text;
    } else {
      EXPECT_EQ(explain_text.find("JoinPartitionChain("), std::string::npos)
          << tc.sql << "\n"
          << explain_text;
    }
  }

  // Pass 2: Consecutive GroupAgg -> Distinct manual PipelineGraph (without
  // pre-populated graph.partition_chains) auto-wires under tight memory.
  const Schema in_s(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema agg_s(
      "a", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64)});
  std::vector<Row> input_rows;
  input_rows.reserve(400);
  for (int i = 0; i < 400; ++i) {
    input_rows.emplace_back(
        std::vector<Value>{Value(static_cast<int64_t>(i % 40)), Value(i)});
  }
  auto run_manual_chain = [&](bool constrained, std::string* explain_out) {
    PipelineGraph g;
    g.output_schema = agg_s;
    g.requested_dop = 1;
    auto def0 = std::make_shared<DeferredPipelineSource>("AggOut");
    def0->SetUpstreamStageId(0);
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "Agg",
        .source = std::make_shared<RowVectorSource>(input_rows),
        .operators = {},
        .sink = std::make_shared<OocGroupAggSink>(
            in_s, std::vector<Expression>{ColumnValueExp("k")},
            std::vector<Expression>{AggregateExpressionExp(
                AggregationType::kSum, ColumnValueExp("v"))},
            agg_s, "GroupAgg"),
        .output_binding = def0,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "Dist",
        .source = def0,
        .operators = {},
        .sink = std::make_shared<OocDistinctSink>(
            agg_s, std::vector<slot_t>{0, 1}, "Distinct"),
        .output_binding = nullptr,
    });
    auto ro = db->BeginReadOnlyContext();
    std::optional<TestKnobsGuard> guard;
    if (constrained) {
      guard.emplace(size_t{64} << 10, /*always_spill=*/true);
    }
    PipelineExecutor exec(&ro, std::move(g));
    std::vector<Row> out = DrainExecutor(&exec);
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
    if (explain_out != nullptr) *explain_out = exec.ExplainPipeline();
    EXPECT_EQ(ro.Abort(), Status::kSuccess);
    return sorted_rows(std::move(out));
  };

  const auto manual_mem = run_manual_chain(false, nullptr);
  std::string manual_explain;
  const auto manual_chained = run_manual_chain(true, &manual_explain);

  EXPECT_EQ(manual_chained, manual_mem);
  EXPECT_EQ(manual_chained.size(), 40U);
  EXPECT_NE(manual_explain.find("partition_chains=1/"), std::string::npos)
      << manual_explain;
  EXPECT_NE(manual_explain.find("PartitionWiseChain("), std::string::npos)
      << manual_explain;

  // Fail-closed guard: OocGroupAggSink with SurrogateDim or GroupJoin bindings
  // must decline DescribePartitionChainParticipant().
  auto make_plain_agg = [&]() {
    return std::make_unique<OocGroupAggSink>(
        in_s, std::vector<Expression>{ColumnValueExp("k")},
        std::vector<Expression>{
            AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"))},
        agg_s, "GroupAgg");
  };
  OocHashJoinSpec jspec;
  jspec.left_cols = {0};
  jspec.right_cols = {0};
  jspec.left_schema = in_s;
  jspec.right_schema = in_s;
  auto jc = std::make_shared<OocHashJoinContext>(jspec);
  auto other_jc = std::make_shared<OocHashJoinContext>(jspec);
  auto probe = std::make_shared<OocAdaptiveHashProbeSource>(
      jc, std::make_shared<RowVectorSource>(input_rows),
      std::vector<std::shared_ptr<PipelineOperator>>{});

  auto plain_agg = make_plain_agg();
  auto surr_agg = make_plain_agg();
  surr_agg->SetSurrogateDimSource(jc, probe);
  auto gj_agg = make_plain_agg();
  gj_agg->SetGroupJoinSource(jc, probe, {0}, /*is_inner=*/true,
                             /*allow_null_pad=*/false);

  EXPECT_TRUE(plain_agg->DescribePartitionChainParticipant().has_value());
  EXPECT_FALSE(surr_agg->DescribePartitionChainParticipant().has_value());
  EXPECT_FALSE(
      surr_agg->DescribePartitionChainParticipant(jc.get()).has_value());
  EXPECT_FALSE(gj_agg->DescribePartitionChainParticipant().has_value());
  EXPECT_FALSE(
      gj_agg->DescribePartitionChainParticipant(other_jc.get()).has_value());
  EXPECT_TRUE(gj_agg->DescribePartitionChainParticipant(jc.get()).has_value());
}

}  // namespace
}  // namespace tinylamb
