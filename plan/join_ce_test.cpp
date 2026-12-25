/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/join_ce.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "index/index_schema.hpp"
#include "plan/cascades.hpp"
#include "plan/implementation_rules.hpp"
#include "table/table_statistics.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

TEST(JoinCeRangeConditionalLpTest, TightensBoundForRangeBetweenEqAndDisjoint) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "join_ce_range_lp_" + RandomString(12);
  const int64_t base_day = Value::Date("2020-01-01").value.int_value;
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));

  const Schema sc_dim("dim", {Column("k", ValueType::kInt64)});
  const Schema sc_fact(
      "fact", {Column("k", ValueType::kInt64), Column("dt", ValueType::kDate),
               Column("amt", ValueType::kInt64)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, td, db->CreateTable(ctx, sc_dim));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "dim", IndexSchema("idx_dim_k", {0}, {}, IndexMode::kUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, td2, db->GetTable(ctx, "dim"));
    // Duplicate k=7 twice in dim? No, unique dim so join cardinality ==
    // matching fact rows (all fact.k exist in dim.k).
    ASSERT_SUCCESS(td2.Insert(ctx.txn_, Row({Value(int64_t{7})})).GetStatus());
    for (int64_t k = 10000; k < 12000; ++k) {
      ASSERT_SUCCESS(td2.Insert(ctx.txn_, Row({Value(k)})).GetStatus());
    }

    ASSIGN_OR_ASSERT_FAIL(Table, tf, db->CreateTable(ctx, sc_fact));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "fact",
        IndexSchema("idx_fact_k", {0}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tf2, db->GetTable(ctx, "fact"));
    // Early skewed dates (days 0..9): 50 rows/day on k=7 -> 500 rows, linf=500.
    for (int64_t d = 0; d < 10; ++d) {
      for (int64_t r = 0; r < 50; ++r) {
        ASSERT_SUCCESS(
            tf2.Insert(ctx.txn_, Row({Value(int64_t{7}),
                                      Value::DateFromDays(base_day + d),
                                      Value(d * 10 + r)}))
                .GetStatus());
      }
    }
    // Later uniform dates (days 10..119): 10 rows/day with distinct k in
    // [10100..11199] -> 1100 rows, linf=1.
    for (int64_t d = 10; d < 120; ++d) {
      for (int64_t r = 0; r < 10; ++r) {
        ASSERT_SUCCESS(
            tf2.Insert(ctx.txn_, Row({Value(10000 + d * 10 + r),
                                      Value::DateFromDays(base_day + d),
                                      Value(d * 10 + r)}))
                .GetStatus());
      }
    }
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "dim"));
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "fact"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  auto eval_lp_with_filter =
      [&](const Expression& fact_filter,
          const std::shared_ptr<TableStatistics>& override_fact_stats =
              nullptr) -> std::optional<double> {
    TransactionContext ro = db->BeginReadOnlyContext();
    auto td_or = ro.GetTable("dim");
    auto tf_or = ro.GetTable("fact");
    auto sd_or = ro.GetStats("dim");
    auto sf_or = ro.GetStats("fact");
    if (!td_or.HasValue() || !tf_or.HasValue() || !sd_or.HasValue() ||
        !sf_or.HasValue()) {
      (void)ro.Abort();
      return std::nullopt;
    }
    const Expression eq =
        BinaryExpressionExp(ColumnValueExp("dim.k"), BinaryOperation::kEquals,
                            ColumnValueExp("fact.k"));
    std::vector<cascades::ConjunctInfo> preds = {{eq, {"dim", "fact"}}};
    if (fact_filter) {
      preds.push_back({fact_filter, {"fact"}});
    }
    cascades::Memo memo;
    if (!memo.TryBuild({"dim", "fact"}, preds).HasValue()) {
      (void)ro.Abort();
      return std::nullopt;
    }
    cascades::RuleContext rctx;
    rctx.tables = {{"dim", td_or.Value()}, {"fact", tf_or.Value()}};
    rctx.statistics = {
        {"dim", sd_or.Value()},
        {"fact", override_fact_stats ? override_fact_stats : sf_or.Value()}};
    rctx.transaction = &ro;
    auto cache = MakeJoinCeCache();
    const JoinCeOutcome out = TryEvalCachedOrLocalJoinCeAndLpBound(
        cache, memo, {"dim", "fact"}, {eq}, memo.RelBits({"dim", "fact"}),
        /*untagged=*/true, /*want_ce=*/false, /*want_lp=*/true, rctx);
    (void)ro.PreCommit();
    return out.lp_bound;
  };

  // Unfiltered baseline: 1600 matching rows.
  const auto ub_unfiltered = eval_lp_with_filter(nullptr);
  ASSERT_TRUE(ub_unfiltered.has_value());
  EXPECT_GE(*ub_unfiltered, 1600.0);

  // BETWEEN (fact.dt >= day+40 AND fact.dt <= day+60): exact join rows = 210.
  const Expression between_dt = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("fact.dt"),
                          BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(Value::DateFromDays(base_day + 40))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(
          ColumnValueExp("fact.dt"), BinaryOperation::kLessThanEquals,
          ConstantValueExp(Value::DateFromDays(base_day + 60))));
  const auto ub_between = eval_lp_with_filter(between_dt);
  ASSERT_TRUE(ub_between.has_value());
  EXPECT_GE(*ub_between, 210.0);
  EXPECT_LT(*ub_between, 600.0);

  // Strict inequality on amt (fact.amt > 800): exact join rows = 399.
  const Expression gt_amt = BinaryExpressionExp(
      ColumnValueExp("fact.amt"), BinaryOperation::kGreaterThan,
      ConstantValueExp(Value(int64_t{800})));
  const auto ub_gt_amt = eval_lp_with_filter(gt_amt);
  ASSERT_TRUE(ub_gt_amt.has_value());
  EXPECT_GE(*ub_gt_amt, 399.0);
  EXPECT_LT(*ub_gt_amt, 800.0);

  // Equality on range-bucketed dt (fact.dt = day+50): exact join rows = 10.
  const Expression eq_dt =
      BinaryExpressionExp(ColumnValueExp("fact.dt"), BinaryOperation::kEquals,
                          ConstantValueExp(Value::DateFromDays(base_day + 50)));
  const auto ub_eq_dt = eval_lp_with_filter(eq_dt);
  ASSERT_TRUE(ub_eq_dt.has_value());
  EXPECT_GE(*ub_eq_dt, 10.0);
  EXPECT_LT(*ub_eq_dt, 300.0);

  // Disjoint future date range -> exact 0.0 upper bound.
  const Expression disjoint_dt = BinaryExpressionExp(
      ColumnValueExp("fact.dt"), BinaryOperation::kGreaterThan,
      ConstantValueExp(Value::DateFromDays(base_day + 500)));
  const auto ub_disjoint = eval_lp_with_filter(disjoint_dt);
  ASSERT_TRUE(ub_disjoint.has_value());
  EXPECT_DOUBLE_EQ(*ub_disjoint, 0.0);

  // Contradictory range predicate -> exact 0.0 upper bound.
  const Expression contra_amt = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("fact.amt"),
                          BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{500}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("fact.amt"),
                          BinaryOperation::kLessThan,
                          ConstantValueExp(Value(int64_t{100}))));
  const auto ub_contra = eval_lp_with_filter(contra_amt);
  ASSERT_TRUE(ub_contra.has_value());
  EXPECT_DOUBLE_EQ(*ub_contra, 0.0);

  // Fail-closed: stripping the residual (cond_kind=2) bucket must prevent
  // tightening (falls back to unfiltered upper bound >= 1600).
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sf,
                          ro.GetStats("fact"));
    ASSERT_SUCCESS(ro.PreCommit());
    TableStatistics mod = *sf;
    ASSERT_NE(mod.ExtendedStats(), nullptr);
    std::vector<ExtendedStatEntry> exts = *mod.ExtendedStats();
    for (ExtendedStatEntry& e : exts) {
      if (auto* lp = std::get_if<ConditionalLpNorms>(&e.payload)) {
        std::erase_if(lp->buckets, [](const ConditionalLpBucket& b) {
          return b.cond_kind == 2;
        });
      }
    }
    mod.SetExtendedStats(std::move(exts));
    const auto ub_no_res = eval_lp_with_filter(
        between_dt, std::make_shared<TableStatistics>(std::move(mod)));
    ASSERT_TRUE(ub_no_res.has_value());
    EXPECT_GE(*ub_no_res, 1600.0);
  }

  // TLCS compaction preserves range ConditionalLpNorms tightening.
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "fact", true, false));
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "fact"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  const auto ub_tlcs_between = eval_lp_with_filter(between_dt);
  ASSERT_TRUE(ub_tlcs_between.has_value());
  EXPECT_GE(*ub_tlcs_between, 210.0);
  EXPECT_LT(*ub_tlcs_between, 600.0);

  db->DeleteAll();
}

}  // namespace
}  // namespace tinylamb
