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

#include "common/runtime_filter.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "executor/detail/relational_rpt_transfer.hpp"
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

TEST(RptDynamicExecutionTest, BuildScanBindingSortSatisfiesStrictWeakOrdering) {
  auto make_group = [](size_t distinct, bool sample, double target_pass_rate,
                       bool bypass) {
    RuntimeFilterBuilder builder;
    for (size_t k = 0; k < distinct; ++k) {
      builder.Observe(static_cast<int64_t>(k));
    }
    auto g = builder.Build();
    if (sample && g != nullptr) {
      g->EnableDynamicBypass(/*sample_window=*/100,
                             /*max_useful_pass_rate=*/bypass ? 0.50 : 0.99);
      const size_t passes = static_cast<size_t>(target_pass_rate * 100.0);
      for (size_t i = 0; i < 100; ++i) {
        const int64_t key =
            (i < passes)
                ? static_cast<int64_t>(i % std::max<size_t>(1, distinct))
                : static_cast<int64_t>(1'000'000 + i);
        (void)g->Reject(key);
      }
    }
    return g;
  };

  // Classic non-transitive cycle under the old comparator:
  //   A(sampled pass=0.10, distinct=100), B(sampled pass=0.50, distinct=10),
  //   C(unsampled, distinct=50) -> A < B < C < A.
  // Replicate across 32 filters with RejectAll and bypassed entries to force
  // introsort (quicksort + insertion sort).
  std::vector<relational_detail::RelationalRptFilter> filters;
  std::vector<slot_t> proj;
  slot_t col = 0;

  auto push_filter = [&](std::shared_ptr<const RuntimeFilterGroup> g) {
    filters.push_back(relational_detail::RelationalRptFilter{
        .full_col = col,
        .type = ValueType::kInt64,
        .group = std::move(g),
        .direction = RptTransferDirection::kForward,
    });
    proj.push_back(col);
    ++col;
  };

  auto reject_all = RuntimeFilterBuilder{}.Build(/*allow_reject_all=*/true);
  ASSERT_NE(reject_all, nullptr);
  ASSERT_TRUE(reject_all->RejectsAll());

  auto g_unsampled_50 = make_group(50, /*sample=*/false, 0.0, false);
  auto g_sampled_50pct = make_group(10, /*sample=*/true, 0.50, false);
  auto g_sampled_10pct = make_group(100, /*sample=*/true, 0.10, false);
  auto g_unsampled_20 = make_group(20, /*sample=*/false, 0.0, false);
  auto g_bypassed = make_group(90, /*sample=*/true, 0.90, /*bypass=*/true);
  ASSERT_TRUE(g_bypassed->IsDynamicallyBypassed());

  for (int rep = 0; rep < 6; ++rep) {
    push_filter(g_unsampled_50);
    push_filter(g_sampled_50pct);
    push_filter(g_sampled_10pct);
    push_filter(g_unsampled_20);
    push_filter(g_bypassed);
  }
  push_filter(reject_all);
  push_filter(nullptr);

  const ScanRuntimeFilter binding =
      relational_detail::BuildScanBindingFromRptFilters(filters, proj);

  ASSERT_TRUE(binding.enabled());
  EXPECT_EQ(binding.group, reject_all);
  ASSERT_EQ(binding.extra.size(), 7U);
  for (size_t i = 0; i < 6; ++i) {
    EXPECT_EQ(binding.extra[i].group, g_sampled_10pct) << "i=" << i;
  }
  EXPECT_EQ(binding.extra[6].group, g_sampled_50pct);

  // Without duplicates or RejectAll, verify sampled < unsampled and
  // unsampled ordered by DistinctKeys, with bypassed skipped.
  std::vector<relational_detail::RelationalRptFilter> distinct_filters = {
      {.full_col = 0, .type = ValueType::kInt64, .group = g_unsampled_50},
      {.full_col = 1, .type = ValueType::kInt64, .group = g_sampled_50pct},
      {.full_col = 2, .type = ValueType::kInt64, .group = g_bypassed},
      {.full_col = 3, .type = ValueType::kInt64, .group = g_sampled_10pct},
      {.full_col = 4, .type = ValueType::kInt64, .group = g_unsampled_20},
  };
  const ScanRuntimeFilter ordered =
      relational_detail::BuildScanBindingFromRptFilters(distinct_filters,
                                                        {0, 1, 2, 3, 4});

  ASSERT_TRUE(ordered.enabled());
  EXPECT_EQ(ordered.group, g_sampled_10pct);
  ASSERT_EQ(ordered.extra.size(), 3U);
  EXPECT_EQ(ordered.extra[0].group, g_sampled_50pct);
  EXPECT_EQ(ordered.extra[1].group, g_unsampled_20);
  EXPECT_EQ(ordered.extra[2].group, g_unsampled_50);
}

}  // namespace
}  // namespace tinylamb
