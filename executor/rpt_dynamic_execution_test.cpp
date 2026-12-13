/**
 * Copyright 2026 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <random>
#include <string>
#include <unordered_set>
#include <vector>

#include "common/decision_trace.hpp"
#include "common/random_string.hpp"
#include "common/runtime_filter.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "executor/detail/rpt_transfer_graph.hpp"
#include "query/sql_engine.hpp"

namespace tinylamb {
namespace {

TEST(RptDynamicExecutionTest, ZeroFalseNegativesAndZeroRowShortCircuit) {
  // Star join: Fact (node 0, 20k rows) joined with D1 (unselective, 95% pass)
  // and D2 (selective, 5% pass).
  constexpr size_t kFactRows = 20000;
  // NOLINTNEXTLINE(cert-msc32-c,cert-msc51-cpp): repeatable test data.
  std::mt19937_64 rng(2026);

  RptRelationColumnar fact;
  fact.num_rows = kFactRows;
  fact.key_columns.resize(2);
  fact.key_columns[0].resize(kFactRows);
  fact.key_columns[1].resize(kFactRows);
  for (size_t i = 0; i < kFactRows; ++i) {
    fact.key_columns[0][i] = rng() % 1000;
    fact.key_columns[1][i] = rng() % 1000;
  }

  // D1 keeps 950/1000 keys (unselective -> should be aborted dynamically).
  RptRelationColumnar d1;
  d1.num_rows = 950;
  d1.key_columns.resize(1);
  for (uint64_t k = 0; k < 950; ++k) {
    d1.key_columns[0].push_back(k);
  }

  // D2 keeps 50/1000 keys (highly selective -> should run first).
  RptRelationColumnar d2;
  d2.num_rows = 50;
  d2.key_columns.resize(1);
  for (uint64_t k = 0; k < 50; ++k) {
    d2.key_columns[0].push_back(k);
  }

  std::vector<RptGraphNode> nodes = {
      {kFactRows, false, true, true},
      {950, true, true, true},
      {50, true, true, true},
  };
  std::vector<RptGraphEdge> edges = {
      {0, 1, {0}, {0}, {ValueType::kInt64}, false, false, false, false},
      {0, 2, {1}, {0}, {ValueType::kInt64}, false, false, false, false},
  };
  RptGraphSolveOptions solve_opts;
  solve_opts.enable_backward = false;
  const auto plan = SolveRptTransferGraph(nodes, edges, solve_opts);

  RptDynamicOptions dyn_opts;
  dyn_opts.enable_dynamic_adaptation = true;
  const auto dyn_res = ExecuteDynamicRpt({fact, d1, d2}, plan, dyn_opts);

  EXPECT_GE(dyn_res.filters_aborted_unselective, 1U);
  EXPECT_GT(dyn_res.probe_checks_saved, 0U);

  // Verify 0% false negatives: every exact join match must survive in dyn_res.
  std::unordered_set<uint32_t> survived(dyn_res.surviving_rows[0].begin(),
                                        dyn_res.surviving_rows[0].end());
  for (uint32_t r = 0; r < kFactRows; ++r) {
    if (fact.key_columns[0][r] < 950 && fact.key_columns[1][r] < 50) {
      ASSERT_TRUE(survived.contains(r)) << "False negative at fact row " << r;
    }
  }

  // Zero-row short-circuit check: empty D2 should yield 0 surviving fact rows.
  RptRelationColumnar empty_d2;
  empty_d2.num_rows = 0;
  empty_d2.key_columns.resize(1);
  const auto empty_res =
      ExecuteDynamicRpt({fact, d1, empty_d2}, plan, dyn_opts);
  EXPECT_TRUE(empty_res.surviving_rows[0].empty());
}

TEST(RptDynamicExecutionTest, MicrobenchmarkStaticRptVsDynamicRptPlus) {
  // 5-way star join with stale optimizer estimates:
  // Fact table: 500,000 rows, 4 dimension foreign keys.
  // Optimizer thinks D1, D2, D3 are small/selective (est=2,000) and D4 is
  // larger (est=10,000), so static RPT runs D1 -> D2 -> D3 -> D4.
  // At runtime:
  //   D1, D2, D3 are actually non-selective (~95% pass rate, 9,500/10,000 keys)
  //   D4 is actually ultra-selective (~1% pass rate, 100/10,000 keys)!
  constexpr size_t kFactRows = 500000;
  constexpr uint64_t kDomain = 10000;
  // NOLINTNEXTLINE(cert-msc32-c,cert-msc51-cpp): repeatable test data.
  std::mt19937_64 rng(20260901ULL);

  RptRelationColumnar fact;
  fact.num_rows = kFactRows;
  fact.key_columns.resize(4);
  for (size_t c = 0; c < 4; ++c) {
    fact.key_columns[c].resize(kFactRows);
    for (size_t r = 0; r < kFactRows; ++r) {
      fact.key_columns[c][r] = rng() % kDomain;
    }
  }

  auto make_dim = [&](size_t keep_keys) {
    RptRelationColumnar d;
    d.num_rows = keep_keys;
    d.key_columns.resize(1);
    d.key_columns[0].resize(keep_keys);
    for (size_t k = 0; k < keep_keys; ++k) {
      d.key_columns[0][k] = k;
    }
    return d;
  };

  const auto d1 = make_dim(9500);
  const auto d2 = make_dim(9500);
  const auto d3 = make_dim(9500);
  const auto d4 = make_dim(100);  // 1% true selectivity!

  // SolveRptTransferGraph emits Forward edges in reverse-BFS order (highest
  // est_rows leaves first). Giving D1..D3 est=10,000 and D4 est=2,000 makes
  // Static RPT schedule the 3 stale unselective dims before selective D4.
  std::vector<RptGraphNode> nodes = {
      {kFactRows, false, true, true},
      {10000, true, true, true},  // D1 (stale est -> scheduled early)
      {10000, true, true, true},  // D2 (stale est -> scheduled early)
      {10000, true, true, true},  // D3 (stale est -> scheduled early)
      {2000, true, true, true},   // D4 (scheduled last in static RPT)
  };
  std::vector<RptGraphEdge> edges = {
      {0, 1, {0}, {0}, {ValueType::kInt64}, false, false, false, false},
      {0, 2, {1}, {0}, {ValueType::kInt64}, false, false, false, false},
      {0, 3, {2}, {0}, {ValueType::kInt64}, false, false, false, false},
      {0, 4, {3}, {0}, {ValueType::kInt64}, false, false, false, false},
  };
  RptGraphSolveOptions solve_opts;
  solve_opts.enable_backward = false;
  const auto plan = SolveRptTransferGraph(nodes, edges, solve_opts);
  ASSERT_EQ(plan.forward_edges, 4U);
  ASSERT_EQ(plan.edges.back().src_node, 4U);

  const std::vector<RptRelationColumnar> rels = {fact, d1, d2, d3, d4};

  RptDynamicOptions static_opts;
  static_opts.enable_dynamic_adaptation = false;
  auto t0 = std::chrono::steady_clock::now();
  const auto static_res = ExecuteDynamicRpt(rels, plan, static_opts);
  auto t1 = std::chrono::steady_clock::now();

  RptDynamicOptions dyn_opts;
  dyn_opts.enable_dynamic_adaptation = true;
  const auto dyn_res = ExecuteDynamicRpt(rels, plan, dyn_opts);
  auto t2 = std::chrono::steady_clock::now();

  const double static_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count();
  const double dyn_ms =
      std::chrono::duration<double, std::milli>(t2 - t1).count();

  std::printf(
      "[RptPlusBench] 5-way star (500k fact, 3 stale unselective + 1 selective "
      "dim):\n"
      "  Static RPT : time=%.2f ms, probes=%llu, surviving=%zu\n"
      "  Dynamic RPT+: time=%.2f ms, probes=%llu (saved=%llu, aborted=%zu), "
      "surviving=%zu\n"
      "  Speedup=%.2fx, probe_reduction=%.2fx\n",
      static_ms,
      static_cast<unsigned long long>(static_res.probe_checks_performed),
      static_res.surviving_rows[0].size(), dyn_ms,
      static_cast<unsigned long long>(dyn_res.probe_checks_performed),
      static_cast<unsigned long long>(dyn_res.probe_checks_saved),
      dyn_res.filters_aborted_unselective, dyn_res.surviving_rows[0].size(),
      static_ms / dyn_ms,
      static_cast<double>(static_res.probe_checks_performed) /
          static_cast<double>(dyn_res.probe_checks_performed));

  EXPECT_EQ(dyn_res.filters_aborted_unselective, 3U);
  EXPECT_LT(dyn_ms * 1.5, static_ms);
}

TEST(RptDynamicExecutionTest, RuntimeFilterGroupDynamicBypassAndRealSqlParity) {
  // 1. Direct RuntimeFilterGroup::EnableDynamicBypass verification.
  RuntimeFilterBuilder unsel_builder;
  for (int64_t k = 0; k < 950; ++k) {
    unsel_builder.Observe(k);
  }
  auto unsel_rf = unsel_builder.Build();
  ASSERT_NE(unsel_rf, nullptr);
  unsel_rf->EnableDynamicBypass(/*sample_window=*/2048,
                                /*max_useful_pass_rate=*/0.80);

  RuntimeFilterBuilder sel_builder;
  for (int64_t k = 0; k < 50; ++k) {
    sel_builder.Observe(k);
  }
  auto sel_rf = sel_builder.Build();
  ASSERT_NE(sel_rf, nullptr);
  sel_rf->EnableDynamicBypass(/*sample_window=*/2048,
                              /*max_useful_pass_rate=*/0.80);

  for (int64_t i = 0; i < 10000; ++i) {
    const int64_t key = i % 1000;
    const bool u_rej = unsel_rf->Reject(key);
    const bool s_rej = sel_rf->Reject(key);
    // Soundness invariant: never reject a matching key (0% false negatives).
    if (key < 950) {
      ASSERT_FALSE(u_rej);
    }
    if (key < 50) {
      ASSERT_FALSE(s_rej);
    }
  }
  EXPECT_TRUE(unsel_rf->IsDynamicallyBypassed());
  EXPECT_GT(unsel_rf->DynamicBypassSavedProbes(), 7000U);
  EXPECT_FALSE(sel_rf->IsDynamicallyBypassed());
  EXPECT_EQ(sel_rf->DynamicBypassSavedProbes(), 0U);

  // 2. End-to-end real SQL 3-way join parity with RPT+ dynamic adaptation.
  const std::string prefix =
      "rpt_plus_e2e_" +
      std::to_string(
          std::chrono::steady_clock::now().time_since_epoch().count());
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  SqlEngine engine(*db);
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(engine
                       .Execute(ctx,
                                "CREATE TABLE fact (k1 BIGINT, k2 BIGINT, "
                                "val BIGINT)")
                       .GetStatus());
    ASSERT_SUCCESS(
        engine.Execute(ctx, "CREATE TABLE d_unsel (k BIGINT, tag BIGINT)")
            .GetStatus());
    ASSERT_SUCCESS(
        engine.Execute(ctx, "CREATE TABLE d_sel (k BIGINT, tag BIGINT)")
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, fact, db->GetTable(ctx, "fact"));
    ASSIGN_OR_ASSERT_FAIL(Table, d_unsel, db->GetTable(ctx, "d_unsel"));
    ASSIGN_OR_ASSERT_FAIL(Table, d_sel, db->GetTable(ctx, "d_sel"));
    for (int64_t i = 0; i < 6000; ++i) {
      ASSERT_SUCCESS(
          fact.Insert(ctx.txn_,
                      Row({Value(i % 1000), Value(i % 1000), Value(i % 17)}))
              .GetStatus());
    }
    for (int64_t k = 0; k < 950; ++k) {
      ASSERT_SUCCESS(
          d_unsel.Insert(ctx.txn_, Row({Value(k), Value(1)})).GetStatus());
    }
    for (int64_t k = 0; k < 40; ++k) {
      ASSERT_SUCCESS(
          d_sel.Insert(ctx.txn_, Row({Value(k), Value(2)})).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "fact"));
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "d_unsel"));
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "d_sel"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  const std::string sql =
      "SELECT COUNT(*), SUM(f.val) "
      "FROM fact f "
      "JOIN d_unsel u ON f.k1 = u.k "
      "JOIN d_sel s ON f.k2 = s.k";

  int64_t expected_cnt = 0;
  int64_t expected_sum = 0;
  for (int64_t i = 0; i < 6000; ++i) {
    if ((i % 1000) < 40) {
      ++expected_cnt;
      expected_sum += (i % 17);
    }
  }

  for (const bool disable_dyn : {false, true}) {
    ScopedEnvVar dyn_guard("TINYLAMB_DISABLE_RPT_DYNAMIC",
                           disable_dyn ? "1" : nullptr);
    TransactionContext rctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, qr, engine.Execute(rctx, sql));
    const std::vector<Row> rows = qr.Collect();
    ASSERT_SUCCESS(qr.GetStatus());
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0].value.int_value, expected_cnt);
    EXPECT_EQ(rows[0][1].value.int_value, expected_sum);
  }

  db->DeleteAll();
}

TEST(RptDynamicExecutionTest,
     BlockHysteresisRecoversOnClusteredPrefixThenNonMatchingTail) {
  RuntimeFilterBuilder builder;
  for (int64_t k = 0; k < 50; ++k) {
    builder.Observe(k);
  }
  auto rf = builder.Build();
  ASSERT_NE(rf, nullptr);

  PlanDecisionTrace trace;
  rf->EnableDynamicBypass(/*sample_window=*/256,
                          /*max_useful_pass_rate=*/0.80,
                          /*reengage_pass_rate=*/0.60,
                          /*cooldown_blocks=*/3);

  // Prefix block (256 rows): 96% matching keys -> transitions to kBypassed.
  for (int64_t i = 0; i < 256; ++i) {
    const int64_t key = (i % 25 == 0) ? 999 : (i % 50);
    const bool rej = rf->Reject(key);
    if (key < 50) {
      ASSERT_FALSE(rej);
    }
  }
  EXPECT_TRUE(rf->IsDynamicallyBypassed());
  EXPECT_EQ(rf->AdaptiveTransitionCount(), 1U);

  // Cooldown (3 * 256 = 768 bypassed rows) + 1 resample block (256 rows) +
  // 2048 tail rows where 0% of keys match (key = 5000 + i).
  size_t tail_rejected = 0;
  for (int64_t i = 0; i < (3 * 256) + 256 + 2048; ++i) {
    if (rf->Reject(5000 + i)) {
      ++tail_rejected;
    }
  }

  EXPECT_FALSE(rf->IsDynamicallyBypassed());
  EXPECT_EQ(rf->CurrentAdaptiveMode(),
            RuntimeFilterGroup::AdaptiveMode::kActive);
  EXPECT_EQ(rf->AdaptiveTransitionCount(), 2U);
  EXPECT_GE(tail_rejected, 2048U);
  ASSERT_GE(trace.Filters().size(), 2U);
  EXPECT_EQ(trace.Filters()[0].outcome, "bypassed");
  EXPECT_EQ(trace.Filters()[1].outcome, "reengaged");

  // Also verify ExecuteDynamicRpt recovers on a clustered matching prefix
  // followed by a non-matching tail.
  constexpr size_t kPrefix = 2048;
  constexpr size_t kTail = 30000;
  RptRelationColumnar fact;
  fact.num_rows = kPrefix + kTail;
  fact.key_columns.resize(1);
  fact.key_columns[0].resize(fact.num_rows);
  for (size_t i = 0; i < kPrefix; ++i) {
    fact.key_columns[0][i] = i % 50;
  }
  for (size_t i = kPrefix; i < fact.num_rows; ++i) {
    fact.key_columns[0][i] = 100000 + i;
  }
  RptRelationColumnar dim;
  dim.num_rows = 50;
  dim.key_columns.resize(1);
  for (uint64_t k = 0; k < 50; ++k) {
    dim.key_columns[0].push_back(k);
  }

  const std::vector<RptGraphNode> nodes = {
      {fact.num_rows, false, true, true},
      {dim.num_rows, true, true, true},
  };
  const std::vector<RptGraphEdge> edges = {
      {0, 1, {0}, {0}, {ValueType::kInt64}, false, false, false, false},
  };
  RptGraphSolveOptions solve_opts;
  solve_opts.enable_backward = false;
  const auto plan = SolveRptTransferGraph(nodes, edges, solve_opts);

  RptDynamicOptions dyn_opts;
  dyn_opts.probe_sample_rows = 1024;
  dyn_opts.cooldown_blocks = 3;
  const auto dyn_res = ExecuteDynamicRpt({fact, dim}, plan, dyn_opts);

  EXPECT_EQ(dyn_res.filters_aborted_unselective, 1U);
  EXPECT_GE(dyn_res.filters_reengaged, 1U);
  EXPECT_LT(dyn_res.surviving_rows[0].size(), 8000U);
  for (size_t i = 0; i < kPrefix; ++i) {
    ASSERT_LT(dyn_res.surviving_rows[0][i], kPrefix);
  }
}

TEST(RptDynamicExecutionTest,
     BlockHysteresisBypassesMatchingTailAndAvoidsDeadBandThrashing) {
  RuntimeFilterBuilder builder;
  for (int64_t k = 0; k < 100; ++k) {
    builder.Observe(k);
  }
  auto rf = builder.Build();
  ASSERT_NE(rf, nullptr);
  rf->EnableDynamicBypass(/*sample_window=*/256,
                          /*max_useful_pass_rate=*/0.80,
                          /*reengage_pass_rate=*/0.60,
                          /*cooldown_blocks=*/3);

  // 1. Selective prefix (10% pass) -> stays kActive; then 100%-matching tail ->
  // transitions kActive -> kBypassed at block boundary.
  EXPECT_EQ(rf->ObserveBlockBoundary(/*block_probed=*/256, /*block_passed=*/25,
                                     /*remaining_rows=*/4096),
            RuntimeFilterGroup::AdaptiveMode::kActive);
  EXPECT_EQ(rf->AdaptiveTransitionCount(), 0U);

  EXPECT_EQ(rf->ObserveBlockBoundary(/*block_probed=*/256, /*block_passed=*/256,
                                     /*remaining_rows=*/4096),
            RuntimeFilterGroup::AdaptiveMode::kBypassed);
  EXPECT_EQ(rf->AdaptiveTransitionCount(), 1U);

  // 2. Noisy 70%..78% dead-band stream: once active, never oscillates to
  // bypassed; once bypassed, never oscillates back to active.
  auto active_band_rf = builder.Build();
  active_band_rf->EnableDynamicBypass(256, 0.80, 0.60, 2);
  for (int blk = 0; blk < 20; ++blk) {
    const size_t passed = (blk % 2 == 0) ? 180 : 199;  // 70.3% .. 77.7%
    EXPECT_EQ(active_band_rf->ObserveBlockBoundary(256, passed, 4096),
              RuntimeFilterGroup::AdaptiveMode::kActive);
  }
  EXPECT_EQ(active_band_rf->AdaptiveTransitionCount(), 0U);

  auto bypassed_band_rf = builder.Build();
  bypassed_band_rf->EnableDynamicBypass(256, 0.80, 0.60, 2);
  EXPECT_EQ(bypassed_band_rf->ObserveBlockBoundary(256, 240, 8192),
            RuntimeFilterGroup::AdaptiveMode::kBypassed);
  ASSERT_EQ(bypassed_band_rf->AdaptiveTransitionCount(), 1U);
  for (int blk = 0; blk < 18; ++blk) {
    if (bypassed_band_rf->CurrentAdaptiveMode() ==
        RuntimeFilterGroup::AdaptiveMode::kBypassed) {
      (void)bypassed_band_rf->ObserveBlockBoundary(256, 0, 8192);
    } else {
      // 72% pass rate is inside [60%, 80%] dead-band -> returns to kBypassed.
      EXPECT_EQ(bypassed_band_rf->ObserveBlockBoundary(256, 185, 8192),
                RuntimeFilterGroup::AdaptiveMode::kBypassed);
    }
  }
  EXPECT_EQ(bypassed_band_rf->AdaptiveTransitionCount(), 1U);
}

TEST(RptDynamicExecutionTest, EarlyCursorCloseAndEmptyInputsStaySafe) {
  const std::string db_path = "rpt_early_close-" + RandomString();
  std::unique_ptr<Database> db = Database::Create(db_path).MoveValue();
  SqlEngine engine(*db);
  {
    TransactionContext ctx = db->BeginContext();
    auto exec_stmt = [&](const std::string& stmt_sql) {
      ASSIGN_OR_ASSERT_FAIL(QueryResult, qr, engine.Execute(ctx, stmt_sql));
      qr.Drain();
      ASSERT_SUCCESS(qr.GetStatus());
    };
    exec_stmt("CREATE TABLE probe_t(k INT64, v INT64)");
    exec_stmt("CREATE TABLE build_t(k INT64, w INT64)");
    exec_stmt("CREATE TABLE empty_t(k INT64, w INT64)");

    std::string ins_probe = "INSERT INTO probe_t VALUES ";
    for (int64_t i = 0; i < 400; ++i) {
      if (i > 0) {
        ins_probe += ", ";
      }
      ins_probe +=
          "(" + std::to_string(i % 40) + ", " + std::to_string(i) + ")";
    }
    exec_stmt(ins_probe);
    exec_stmt(
        "INSERT INTO build_t VALUES (0, 10), (1, 10), (2, 10), (3, 10), "
        "(4, 10)");
    exec_stmt("ANALYZE");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext rctx = db->BeginReadOnlyContext();
    // Early cursor close: pull a single row via QueryResult::Next and destroy
    // the live streaming cursor before exhausting the join probe.
    {
      ASSIGN_OR_ASSERT_FAIL(
          QueryResult, partial_res,
          engine.Execute(rctx,
                         "SELECT probe_t.v FROM probe_t JOIN build_t "
                         "ON probe_t.k = build_t.k"));
      Row first_row;
      EXPECT_TRUE(partial_res.Next(&first_row));
      ASSERT_SUCCESS(partial_res.GetStatus());
    }

    // Empty build table short-circuits cleanly to 0 rows.
    ASSIGN_OR_ASSERT_FAIL(
        QueryResult, empty_res,
        engine.Execute(rctx,
                       "SELECT probe_t.v FROM probe_t JOIN empty_t "
                       "ON probe_t.k = empty_t.k"));
    const std::vector<Row> empty_rows = empty_res.Collect();
    ASSERT_SUCCESS(empty_res.GetStatus());
    EXPECT_TRUE(empty_rows.empty());
  }

  db->DeleteAll();
}

}  // namespace
}  // namespace tinylamb
