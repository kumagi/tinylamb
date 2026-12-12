/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/polar_adaptive_router.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <random>
#include <string>
#include <vector>

#include "common/random_string.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "query/sql_engine.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

TEST(PolarAdaptiveRouterTest, ConvergesToOptimalOrderAndAdaptsToDrift) {
  // 3 predicates -> 6 arms:
  // Phase 1 (batches 0..199): pred 2 is cheap & selective (cost=1, sel=0.02),
  //   pred 1 is medium (cost=4, sel=0.50), pred 0 is expensive & unselective
  //   (cost=30, sel=0.95). Optimal order is {2, 1, 0}.
  // Phase 2 (batches 200..499): selectivity flips! pred 0 becomes cheap &
  //   selective (cost=1, sel=0.02), pred 2 becomes expensive (cost=30,
  //   sel=0.95). Optimal order flips to {0, 1, 2}.
  PolarAdaptiveRouter router(3);
  ASSERT_EQ(router.NumArms(), 6U);

  auto simulate_cost = [](const std::vector<size_t>& order,
                          const std::array<double, 3>& costs,
                          const std::array<double, 3>& sels,
                          size_t batch_rows) {
    double alive = static_cast<double>(batch_rows);
    double total = 0.0;
    for (size_t p : order) {
      total += alive * costs[p];
      alive *= sels[p];
    }
    return total;
  };

  const std::array<double, 3> c1{30.0, 4.0, 1.0};
  const std::array<double, 3> s1{0.95, 0.50, 0.02};
  for (int b = 0; b < 200; ++b) {
    const size_t arm = router.SelectArm();
    const double cost = simulate_cost(router.ArmOrder(arm), c1, s1, 2048);
    router.RecordFeedback(arm, 2048, cost);
  }
  const auto& best_p1 = router.ArmOrder(router.BestArm());
  EXPECT_EQ(best_p1[0], 2U);

  // Phase 2: concept drift reverses predicate resistance.
  const std::array<double, 3> c2{1.0, 4.0, 30.0};
  const std::array<double, 3> s2{0.02, 0.50, 0.95};
  for (int b = 0; b < 300; ++b) {
    const size_t arm = router.SelectArm();
    const double cost = simulate_cost(router.ArmOrder(arm), c2, s2, 2048);
    router.RecordFeedback(arm, 2048, cost);
  }
  const auto& best_p2 = router.ArmOrder(router.BestArm());
  EXPECT_EQ(best_p2[0], 0U);
}

TEST(PolarAdaptiveRouterTest, DynamicLeastResistanceArmForFourPredicates) {
  PolarAdaptiveRouter router(4);
  ASSERT_EQ(router.NumArms(), 5U);  // 4 lead-rotations + 1 dynamic L-R arm.
  // Feed predicate observations where pred 3 has lowest resistance, then 1,
  // then 2, then 0.
  for (int i = 0; i < 10; ++i) {
    router.RecordPredicateObservation(0, 1000, 950, 20000.0);
    router.RecordPredicateObservation(1, 1000, 200, 2000.0);
    router.RecordPredicateObservation(2, 1000, 600, 5000.0);
    router.RecordPredicateObservation(3, 1000, 10, 500.0);
  }
  const auto& dyn = router.ArmOrder(4);
  EXPECT_EQ(dyn, (std::vector<size_t>{3, 1, 2, 0}));
}

TEST(PolarAdaptiveRouterTest, Microbenchmark500KRowsSkewedPredicatesVsStatic) {
  constexpr size_t kRows = 500'000;
  constexpr size_t kBatch = 2048;
  std::vector<std::string> texts(kRows);
  std::vector<int64_t> col_a(kRows);
  std::vector<int64_t> col_b(kRows);

  std::mt19937_64 rng(20240601);
  for (size_t i = 0; i < kRows; ++i) {
    // p0: expensive substring scan matching 95% of rows.
    texts[i] = (i % 20 == 0)
                   ? "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz_miss"
                   : "alpha_beta_gamma_delta_epsilon_zeta_eta_hit_payload";
    // p1: moderate modular/arithmetic check matching 50% of rows.
    col_a[i] = static_cast<int64_t>(rng() % 100);
    // p2: cheap equality check matching 1% of rows (optimal first predicate!).
    col_b[i] = static_cast<int64_t>(rng() % 100);
  }

  auto eval_pred = [&](size_t pred, size_t row) -> bool {
    switch (pred) {
      case 0:
        return texts[row].find("hit_payload") != std::string::npos;
      case 1:
        return (col_a[row] * 7 + 13) % 2 == 0;
      case 2:
        return col_b[row] == 42;
      default:
        return true;
    }
  };

  // Baseline: static worst-case order {0, 1, 2}.
  auto t0 = std::chrono::steady_clock::now();
  size_t static_hits = 0;
  for (size_t base = 0; base < kRows; base += kBatch) {
    const size_t end = std::min(kRows, base + kBatch);
    for (size_t r = base; r < end; ++r) {
      if (eval_pred(0, r) && eval_pred(1, r) && eval_pred(2, r)) {
        ++static_hits;
      }
    }
  }
  auto t1 = std::chrono::steady_clock::now();

  // POLAR adaptive multiplexer across batches.
  auto t2 = std::chrono::steady_clock::now();
  PolarAdaptiveRouter router(3);
  size_t polar_hits = 0;
  for (size_t base = 0; base < kRows; base += kBatch) {
    const size_t end = std::min(kRows, base + kBatch);
    const size_t arm = router.SelectArm();
    const auto& ord = router.ArmOrder(arm);
    const size_t p0 = ord[0];
    const size_t p1 = ord[1];
    const size_t p2 = ord[2];
    const auto bt0 = std::chrono::steady_clock::now();
    for (size_t r = base; r < end; ++r) {
      if (eval_pred(p0, r) && eval_pred(p1, r) && eval_pred(p2, r)) {
        ++polar_hits;
      }
    }
    const double batch_ns =
        std::chrono::duration<double, std::nano>(
            std::chrono::steady_clock::now() - bt0)
            .count();
    router.RecordFeedback(arm, end - base, batch_ns);
  }
  auto t3 = std::chrono::steady_clock::now();

  EXPECT_EQ(polar_hits, static_hits);
  const auto& chosen = router.ArmOrder(router.BestArm());
  EXPECT_EQ(chosen[0], 2U);

  const double static_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count();
  const double polar_ms =
      std::chrono::duration<double, std::milli>(t3 - t2).count();
  const double speedup = static_ms / std::max(polar_ms, 1e-6);
  std::printf(
      "[PolarRouterBench] 500K rows (3 preds, 1%% selective p2 vs 95%% LIKE "
      "p0): static=%.2f ms -> POLAR=%.2f ms (%.2fx faster, best={%zu,%zu,%zu}, "
      "hits=%zu)\n",
      static_ms, polar_ms, speedup, chosen[0], chosen[1], chosen[2],
      polar_hits);
  EXPECT_GT(speedup, 2.0);
}

TEST(PolarAdaptiveRouterTest, EndToEndSqlSelectionParityAndActivation) {
  const std::string db_name = "polar_router_e2e_" + RandomString();
  auto db = Database::Create(db_name).MoveValue();

  Schema schema(
      "logs",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kNotNull)),
       Column("code", ValueType::kInt64, Constraint(Constraint::kNotNull)),
       Column("payload", ValueType::kVarChar, Constraint(Constraint::kNotNull)),
       Column("tag", ValueType::kVarChar, Constraint(Constraint::kNotNull))});
  {
    auto ctx = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(ctx, schema).HasValue());
    Table tbl = db->GetTable(ctx, "logs").MoveValue();
    for (int64_t i = 0; i < 12000; ++i) {
      std::string payload =
          (i % 10 == 0)
              ? "prefix_skip_payload_row"
              : "prefix_common_event_payload_body_data_common_marker";
      std::string tag = (i % 100 == 7) ? "rare_target_tag" : "ordinary_tag";
      Row row({Value(i), Value(i % 50), Value(std::move(payload)),
               Value(std::move(tag))});
      ASSERT_TRUE(tbl.Insert(ctx.txn_, row).HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  auto run_sql = [&](const std::string& query) -> std::vector<Row> {
    auto ctx = db->BeginReadOnlyContext();
    SqlEngine engine(*db);
    auto prepared = engine.Prepare(ctx, query);
    if (!prepared.HasValue()) {
      ADD_FAILURE() << "Prepare failed: " << engine.LastError()
                    << "\nSQL: " << query;
      return {};
    }
    std::vector<Row> rows;
    Row row;
    while (prepared.Value()->Next(&row, nullptr)) {
      rows.push_back(std::move(row));
      row = Row();
    }
    EXPECT_EQ(prepared.Value()->GetStatus(), Status::kSuccess);
    return rows;
  };

  // Two LIKE conjuncts + two integer conjuncts -> exercises both Tier-1
  // compiled POLAR router and Tier-2 per-row POLAR router inside Selection!
  const std::string q_mixed =
      "SELECT id FROM logs "
      "WHERE payload LIKE '%common_marker%' "
      "AND tag LIKE '%rare_target%' "
      "AND code = 7 "
      "AND id >= 100 "
      "ORDER BY id ASC";

  ::unsetenv("TINYLAMB_DISABLE_POLAR_ROUTER");
  ResetPolarRouterActivationsForTest();
  const auto polar_rows = run_sql(q_mixed);
  const uint64_t activations = PolarRouterActivationsForTest();

  ::setenv("TINYLAMB_DISABLE_POLAR_ROUTER", "1", 1);
  const auto base_rows = run_sql(q_mixed);
  ::unsetenv("TINYLAMB_DISABLE_POLAR_ROUTER");

  ASSERT_FALSE(polar_rows.empty());
  EXPECT_EQ(polar_rows, base_rows);
  EXPECT_GT(activations, 0U);

  db->DeleteAll();
}

}  // namespace
}  // namespace tinylamb
