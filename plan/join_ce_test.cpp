/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/join_ce.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <variant>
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
#include "plan/output_statistics.hpp"
#include "table/table.hpp"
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

TEST(JoinCeIbjsCompositePrefixTest,
     ProbesLeadingPrefixOfUniqueAndNonUniqueCompositeIndexes) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "join_ce_ibjs_prefix_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));

  const Schema sc_outer("outer_t", {Column("a", ValueType::kInt64),
                                    Column("b", ValueType::kInt64),
                                    Column("tag", ValueType::kInt64)});
  const Schema sc_iu(
      "inner_u",
      {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
       Column("c", ValueType::kInt64), Column("payload", ValueType::kInt64)});
  const Schema sc_inu("inner_nu", {Column("a", ValueType::kInt64),
                                   Column("b", ValueType::kInt64),
                                   Column("c", ValueType::kInt64)});
  {
    TransactionContext ctx = db->BeginContext();
    // outer_t has no index so CS2 is skipped and IBJS probes inner's index.
    ASSIGN_OR_ASSERT_FAIL(Table, to, db->CreateTable(ctx, sc_outer));
    for (int64_t a = 0; a < 40; ++a) {
      ASSERT_SUCCESS(
          to.Insert(ctx.txn_, Row({Value(a), Value(a % 4), Value(a % 2)}))
              .GetStatus());
    }

    ASSIGN_OR_ASSERT_FAIL(Table, tiu, db->CreateTable(ctx, sc_iu));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "inner_u",
        IndexSchema("idx_u_abc", {0, 1, 2}, {}, IndexMode::kUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tiu2, db->GetTable(ctx, "inner_u"));
    for (int64_t a = 0; a < 20; ++a) {
      for (int64_t c = 0; c < 5; ++c) {
        ASSERT_SUCCESS(tiu2.Insert(ctx.txn_, Row({Value(a), Value(a % 4),
                                                  Value(c), Value(a + c)}))
                           .GetStatus());
      }
    }
    // Include one NULL suffix row on a=0 to verify prefix scan counts it too.
    ASSERT_SUCCESS(
        tiu2.Insert(ctx.txn_, Row({Value(int64_t{0}), Value(int64_t{0}),
                                   Value{}, Value(int64_t{999})}))
            .GetStatus());

    ASSIGN_OR_ASSERT_FAIL(Table, tinu, db->CreateTable(ctx, sc_inu));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "inner_nu",
        IndexSchema("idx_nu_abc", {0, 1, 2}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tinu2, db->GetTable(ctx, "inner_nu"));
    for (int64_t a = 0; a < 20; ++a) {
      for (int64_t c = 0; c < 2; ++c) {
        for (int64_t dup = 0; dup < 3; ++dup) {
          ASSERT_SUCCESS(
              tinu2.Insert(ctx.txn_, Row({Value(a), Value(a % 4), Value(c)}))
                  .GetStatus());
        }
      }
    }

    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "outer_t"));
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "inner_u"));
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "inner_nu"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  auto eval_pair = [&](const std::string& inner_name,
                       const std::vector<Expression>& join_eqs,
                       const Expression& inner_filter, size_t* probes_out) {
    TransactionContext ro = db->BeginReadOnlyContext();
    auto to = ro.GetTable("outer_t").Value();
    auto ti = ro.GetTable(inner_name).Value();
    auto so = ro.GetStats("outer_t").Value();
    auto si = ro.GetStats(inner_name).Value();
    std::vector<cascades::ConjunctInfo> conjs;
    for (const Expression& eq : join_eqs) {
      conjs.push_back({eq, {"outer_t", inner_name}});
    }
    if (inner_filter) {
      conjs.push_back({inner_filter, {inner_name}});
    }
    cascades::Memo memo;
    EXPECT_TRUE(memo.TryBuild({"outer_t", inner_name}, conjs).HasValue());
    cascades::RuleContext rctx;
    rctx.tables = {{"outer_t", to}, {inner_name, ti}};
    rctx.statistics = {{"outer_t", so}, {inner_name, si}};
    rctx.transaction = &ro;
    auto cache = MakeJoinCeCache();
    EXPECT_TRUE(PrimeJoinCeCache(*cache, memo, {"outer_t", inner_name},
                                 join_eqs, rctx, /*want_lp=*/false));
    const JoinCeOutcome out = EvalCachedJoinCeAndLpBound(
        *cache, memo.RelBits({"outer_t", inner_name}), /*want_ce=*/true,
        /*want_lp=*/false);
    if (probes_out != nullptr) {
      *probes_out = cache->ibjs_probes_used;
    }
    (void)ro.PreCommit();
    return out.ce;
  };

  // 1-col leading prefix of 3-col UNIQUE index: exact = 20*5 + 1 = 101.
  {
    const Expression eq_a = BinaryExpressionExp(ColumnValueExp("outer_t.a"),
                                                BinaryOperation::kEquals,
                                                ColumnValueExp("inner_u.a"));
    size_t probes = 0;
    const JoinCeResult res = eval_pair("inner_u", {eq_a}, nullptr, &probes);
    EXPECT_EQ(res.source, JoinCeSource::kIbjs);
    EXPECT_GT(probes, 0U);
    EXPECT_NEAR(res.rows, 101.0, 18.0);
  }

  // 2-col leading prefix in reversed order (b, a) on UNIQUE (a, b, c).
  {
    const Expression eq_b = BinaryExpressionExp(ColumnValueExp("outer_t.b"),
                                                BinaryOperation::kEquals,
                                                ColumnValueExp("inner_u.b"));
    const Expression eq_a = BinaryExpressionExp(ColumnValueExp("outer_t.a"),
                                                BinaryOperation::kEquals,
                                                ColumnValueExp("inner_u.a"));
    size_t probes = 0;
    const JoinCeResult res =
        eval_pair("inner_u", {eq_b, eq_a}, nullptr, &probes);
    EXPECT_EQ(res.source, JoinCeSource::kIbjs);
    EXPECT_GT(probes, 0U);
    EXPECT_NEAR(res.rows, 101.0, 18.0);
  }

  // Suffix-column filter (inner_u.c >= 3) must NOT be treated as an
  // inner_key_pred (exact = 20*2 = 40).
  {
    const Expression eq_a = BinaryExpressionExp(ColumnValueExp("outer_t.a"),
                                                BinaryOperation::kEquals,
                                                ColumnValueExp("inner_u.a"));
    const Expression filt_c = BinaryExpressionExp(
        ColumnValueExp("inner_u.c"), BinaryOperation::kGreaterThanEquals,
        ConstantValueExp(Value(int64_t{3})));
    size_t probes = 0;
    const JoinCeResult res = eval_pair("inner_u", {eq_a}, filt_c, &probes);
    EXPECT_EQ(res.source, JoinCeSource::kIbjs);
    EXPECT_GT(probes, 0U);
    EXPECT_NEAR(res.rows, 40.0, 10.0);
  }

  // 1-col leading prefix of 3-col NON-UNIQUE index: exact = 20*6 = 120.
  {
    const Expression eq_a = BinaryExpressionExp(ColumnValueExp("outer_t.a"),
                                                BinaryOperation::kEquals,
                                                ColumnValueExp("inner_nu.a"));
    size_t probes = 0;
    const JoinCeResult res = eval_pair("inner_nu", {eq_a}, nullptr, &probes);
    EXPECT_EQ(res.source, JoinCeSource::kIbjs);
    EXPECT_GT(probes, 0U);
    EXPECT_NEAR(res.rows, 120.0, 22.0);
  }

  // Non-leading column b alone cannot use composite index (a, b, c) for IBJS.
  {
    const Expression eq_b = BinaryExpressionExp(ColumnValueExp("outer_t.b"),
                                                BinaryOperation::kEquals,
                                                ColumnValueExp("inner_nu.b"));
    size_t probes = 0;
    const JoinCeResult res = eval_pair("inner_nu", {eq_b}, nullptr, &probes);
    EXPECT_NE(res.source, JoinCeSource::kIbjs);
    EXPECT_EQ(probes, 0U);
  }

  db->DeleteAll();
}

TEST(JoinCeResidualNonEqTest,
     PreservesCs2IbjsAndFactorJoinWithResidualPredicates) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "join_ce_residual_neq_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));

  // Case A: CS2 correlated residual (ca.k = cb.k AND ca.x < cb.y vs >).
  const Schema sc_ca(
      "ca", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const Schema sc_cb(
      "cb", {Column("k", ValueType::kInt64), Column("y", ValueType::kInt64)});
  // Case B: IBJS residual (ia has no index, ib has index on k).
  const Schema sc_ia(
      "ia", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const Schema sc_ib(
      "ib", {Column("k", ValueType::kInt64), Column("y", ValueType::kInt64),
             Column("hi", ValueType::kInt64)});
  // Case C: 3-way FactorJoin residual (no indexes).
  const Schema sc_fa(
      "fa", {Column("k1", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const Schema sc_fb(
      "fb", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64)});
  const Schema sc_fc(
      "fc", {Column("k2", ValueType::kInt64), Column("y", ValueType::kInt64)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tca, db->CreateTable(ctx, sc_ca));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "ca", IndexSchema("idx_ca_k", {0}, {}, IndexMode::kUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tca2, db->GetTable(ctx, "ca"));
    ASSIGN_OR_ASSERT_FAIL(Table, tcb, db->CreateTable(ctx, sc_cb));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "cb", IndexSchema("idx_cb_k", {0}, {}, IndexMode::kUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tcb2, db->GetTable(ctx, "cb"));
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_SUCCESS(
          tca2.Insert(ctx.txn_, Row({Value(i), Value(i)})).GetStatus());
      ASSERT_SUCCESS(
          tcb2.Insert(ctx.txn_, Row({Value(i), Value(i + 10)})).GetStatus());
    }

    ASSIGN_OR_ASSERT_FAIL(Table, tia, db->CreateTable(ctx, sc_ia));
    ASSIGN_OR_ASSERT_FAIL(Table, tib, db->CreateTable(ctx, sc_ib));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "ib", IndexSchema("idx_ib_k", {0}, {}, IndexMode::kUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tib2, db->GetTable(ctx, "ib"));
    for (int64_t i = 0; i < 100; ++i) {
      ASSERT_SUCCESS(
          tia.Insert(ctx.txn_, Row({Value(i), Value(i)})).GetStatus());
      ASSERT_SUCCESS(
          tib2.Insert(ctx.txn_, Row({Value(i), Value(99 - i), Value(1000 + i)}))
              .GetStatus());
    }

    ASSIGN_OR_ASSERT_FAIL(Table, tfa, db->CreateTable(ctx, sc_fa));
    ASSIGN_OR_ASSERT_FAIL(Table, tfb, db->CreateTable(ctx, sc_fb));
    ASSIGN_OR_ASSERT_FAIL(Table, tfc, db->CreateTable(ctx, sc_fc));
    for (int64_t i = 0; i < 120; ++i) {
      ASSERT_SUCCESS(
          tfa.Insert(ctx.txn_, Row({Value(i), Value(i)})).GetStatus());
      ASSERT_SUCCESS(
          tfb.Insert(ctx.txn_, Row({Value(i), Value(i)})).GetStatus());
      ASSERT_SUCCESS(
          tfc.Insert(ctx.txn_, Row({Value(i), Value(i)})).GetStatus());
    }

    for (const char* name : {"ca", "cb", "ia", "ib", "fa", "fb", "fc"}) {
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, name));
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  auto eval_join = [&](const std::vector<std::string>& rels,
                       const std::vector<cascades::ConjunctInfo>& conjs,
                       const std::vector<Expression>& join_preds) {
    TransactionContext ro = db->BeginReadOnlyContext();
    cascades::Memo memo;
    EXPECT_TRUE(memo.TryBuild(rels, conjs).HasValue());
    cascades::RuleContext rctx;
    for (const std::string& r : rels) {
      rctx.tables.emplace(r, ro.GetTable(r).Value());
      rctx.statistics.emplace(r, ro.GetStats(r).Value());
    }
    rctx.transaction = &ro;
    auto cache = MakeJoinCeCache();
    EXPECT_TRUE(PrimeJoinCeCache(*cache, memo, rels, join_preds, rctx,
                                 /*want_lp=*/false));
    const JoinCeOutcome out = EvalCachedJoinCeAndLpBound(
        *cache, memo.RelBits(rels), /*want_ce=*/true, /*want_lp=*/false);
    (void)ro.PreCommit();
    return out.ce;
  };

  // Case A1: CS2 captures exact 100% key-to-residual correlation (x < y).
  {
    const Expression eq =
        BinaryExpressionExp(ColumnValueExp("ca.k"), BinaryOperation::kEquals,
                            ColumnValueExp("cb.k"));
    const Expression lt =
        BinaryExpressionExp(ColumnValueExp("ca.x"), BinaryOperation::kLessThan,
                            ColumnValueExp("cb.y"));
    const JoinCeResult res = eval_join(
        {"ca", "cb"}, {{eq, {"ca", "cb"}}, {lt, {"ca", "cb"}}}, {eq, lt});
    EXPECT_EQ(res.source, JoinCeSource::kCs2);
    EXPECT_NEAR(res.rows, 200.0, 1.0);
  }

  // Case A2: CS2 captures exact 0% correlated residual (x > y).
  {
    const Expression eq =
        BinaryExpressionExp(ColumnValueExp("ca.k"), BinaryOperation::kEquals,
                            ColumnValueExp("cb.k"));
    const Expression gt = BinaryExpressionExp(ColumnValueExp("ca.x"),
                                              BinaryOperation::kGreaterThan,
                                              ColumnValueExp("cb.y"));
    const JoinCeResult res = eval_join(
        {"ca", "cb"}, {{eq, {"ca", "cb"}}, {gt, {"ca", "cb"}}}, {eq, gt});
    EXPECT_EQ(res.source, JoinCeSource::kCs2);
    EXPECT_DOUBLE_EQ(res.rows, 0.0);
  }

  // Case B1: IBJS + sample two-pointer residual (ia.x < ib.y -> ~49.5 rows).
  {
    const Expression eq =
        BinaryExpressionExp(ColumnValueExp("ia.k"), BinaryOperation::kEquals,
                            ColumnValueExp("ib.k"));
    const Expression lt =
        BinaryExpressionExp(ColumnValueExp("ia.x"), BinaryOperation::kLessThan,
                            ColumnValueExp("ib.y"));
    const JoinCeResult res = eval_join(
        {"ia", "ib"}, {{eq, {"ia", "ib"}}, {lt, {"ia", "ib"}}}, {eq, lt});
    EXPECT_EQ(res.source, JoinCeSource::kIbjs);
    EXPECT_NEAR(res.rows, 49.5, 5.0);
  }

  // Case B2: IBJS + general arithmetic residual ((ia.x + ib.y) < 100).
  {
    const Expression eq =
        BinaryExpressionExp(ColumnValueExp("ia.k"), BinaryOperation::kEquals,
                            ColumnValueExp("ib.k"));
    const Expression arith = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp("ia.x"), BinaryOperation::kAdd,
                            ColumnValueExp("ib.y")),
        BinaryOperation::kLessThan, ConstantValueExp(Value(int64_t{100})));
    const JoinCeResult res = eval_join(
        {"ia", "ib"}, {{eq, {"ia", "ib"}}, {arith, {"ia", "ib"}}}, {eq, arith});
    EXPECT_EQ(res.source, JoinCeSource::kIbjs);
    EXPECT_NEAR(res.rows, 50.0, 12.0);
  }

  // Case B3: IBJS + disjoint MinMax residual (ia.x > ib.hi -> exact 0.0).
  {
    const Expression eq =
        BinaryExpressionExp(ColumnValueExp("ia.k"), BinaryOperation::kEquals,
                            ColumnValueExp("ib.k"));
    const Expression gt_hi = BinaryExpressionExp(ColumnValueExp("ia.x"),
                                                 BinaryOperation::kGreaterThan,
                                                 ColumnValueExp("ib.hi"));
    const JoinCeResult res = eval_join(
        {"ia", "ib"}, {{eq, {"ia", "ib"}}, {gt_hi, {"ia", "ib"}}}, {eq, gt_hi});
    EXPECT_EQ(res.source, JoinCeSource::kIbjs);
    EXPECT_DOUBLE_EQ(res.rows, 0.0);
  }

  // Case C: 3-way FactorJoin preserved with residual non-equi predicate.
  {
    const Expression eq1 =
        BinaryExpressionExp(ColumnValueExp("fa.k1"), BinaryOperation::kEquals,
                            ColumnValueExp("fb.k1"));
    const Expression eq2 =
        BinaryExpressionExp(ColumnValueExp("fb.k2"), BinaryOperation::kEquals,
                            ColumnValueExp("fc.k2"));
    const Expression filt_a = BinaryExpressionExp(
        ColumnValueExp("fa.x"), BinaryOperation::kGreaterThanEquals,
        ConstantValueExp(Value(int64_t{20})));
    const Expression res_lt =
        BinaryExpressionExp(ColumnValueExp("fa.x"), BinaryOperation::kLessThan,
                            ColumnValueExp("fc.y"));
    const JoinCeResult res = eval_join({"fa", "fb", "fc"},
                                       {{eq1, {"fa", "fb"}},
                                        {eq2, {"fb", "fc"}},
                                        {filt_a, {"fa"}},
                                        {res_lt, {"fa", "fc"}}},
                                       {eq1, eq2, res_lt});
    EXPECT_EQ(res.source, JoinCeSource::kFactorJoin);
    EXPECT_GT(res.rows, 15.0);
    EXPECT_LT(res.rows, 90.0);
  }

  db->DeleteAll();
}

TEST(JoinCeTest, TightenRangeConditionalLpRelaxesByUnanalyzedDelta) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "jce_range_delta_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  const Schema sc(
      "r_lp", {Column("k", ValueType::kInt64), Column("d", ValueType::kInt64)});
  RowPosition upd_pos;
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(ctx, sc).HasValue());
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "r_lp", IndexSchema("idx_rlp_k", {0}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "r_lp"));
    for (int64_t i = 0; i < 200; ++i) {
      ASSIGN_OR_ASSERT_FAIL(
          RowPosition, p,
          tbl.Insert(ctx.txn_, Row({Value(i % 5), Value(i % 10)})));
      if (i == 0) upd_pos = p;
    }
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "r_lp"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Post-ANALYZE in-place UPDATE + 2 INSERTs targeting d = 150 (outside prior
  // range [0..19]), without re-ANALYZE: delta == 3.
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx.GetTable("r_lp"));
    ASSERT_SUCCESS(tbl->Update(ctx.txn_, upd_pos,
                               Row({Value(int64_t{0}), Value(int64_t{150})}))
                       .GetStatus());
    ASSERT_SUCCESS(
        tbl->Insert(ctx.txn_, Row({Value(int64_t{0}), Value(int64_t{150})}))
            .GetStatus());
    ASSERT_SUCCESS(
        tbl->Insert(ctx.txn_, Row({Value(int64_t{0}), Value(int64_t{150})}))
            .GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ro.GetTable("r_lp"));
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ro, "r_lp"));
  ASSERT_TRUE(tbl->RowsRewrittenInPlace());
  const auto delta = tbl->UnanalyzedMutationUpperBound(st.LayoutGeneration());
  ASSERT_EQ(delta, std::optional<uint64_t>(3U));
  const stats::JoinKeyNorms base_relaxed =
      st.ExtractSoundJoinKeyNorms(0, *tbl, delta);
  ASSERT_TRUE(base_relaxed.exact_upper);

  auto run_tighten = [&](const Expression& filter) {
    cascades::Memo memo;
    const Status st_build =
        memo.TryBuild({"r_lp"}, {{filter, {"r_lp"}}}).GetStatus();
    EXPECT_EQ(st_build, Status::kSuccess);
    cascades::RuleContext rctx;
    rctx.tables.emplace("r_lp", tbl);
    rctx.statistics.emplace("r_lp", std::make_shared<TableStatistics>(st));

    LpBoundSnapshot snap;
    LpBoundRelSnap rs;
    rs.rel_bit = *memo.RelBits({"r_lp"}).MinBit();
    rs.valid = true;
    rs.base_rows = static_cast<double>(st.Rows() + *delta);
    rs.cols.push_back(LpBoundRelSnap::ColNorm{
        .slot = 0,
        .l1 = base_relaxed.l1,
        .l2 = base_relaxed.l2,
        .l4 = base_relaxed.l4,
        .linf = base_relaxed.linf,
        .exact_upper = base_relaxed.exact_upper,
        .linf_exact_upper = base_relaxed.linf_exact_upper});
    snap.rels.push_back(std::move(rs));
    plan_detail::TightenLpBoundSnapshotWithRangeConditionalLp(memo, {"r_lp"},
                                                              rctx, &snap);
    return snap.rels[0].cols[0];
  };

  // Range d >= 100 matched 0 rows at ANALYZE time, now matches 3 rows:
  // Minkowski relaxation must yield l1 == 3.0 (never under-bounding to 0).
  const auto empty_prior = run_tighten(BinaryExpressionExp(
      ColumnValueExp("r_lp.d"), BinaryOperation::kGreaterThanEquals,
      ConstantValueExp(Value(int64_t{100}))));
  EXPECT_TRUE(empty_prior.exact_upper);
  EXPECT_DOUBLE_EQ(empty_prior.l1, 3.0);
  EXPECT_DOUBLE_EQ(empty_prior.linf, 3.0);

  // Range d >= 7 matched 60 rows at ANALYZE time (d in {7, 8, 9}), plus 3
  // post-ANALYZE rows at d = 150 => actual 63 rows; tightened bound stays
  // sound (>= 63) and strictly tighter than unfiltered 203.
  const auto upper_range = run_tighten(BinaryExpressionExp(
      ColumnValueExp("r_lp.d"), BinaryOperation::kGreaterThanEquals,
      ConstantValueExp(Value(int64_t{7}))));
  EXPECT_TRUE(upper_range.exact_upper);
  EXPECT_GE(upper_range.l1, 63.0);
  EXPECT_LE(upper_range.l1, 64.0);
  EXPECT_LT(upper_range.l1, base_relaxed.l1);

  // Logical contradiction (d > 10 AND d < 5) always yields exact 0 regardless
  // of unanalyzed mutations.
  const auto contra = run_tighten(BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("r_lp.d"),
                          BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{10}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("r_lp.d"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(int64_t{5})))));
  EXPECT_TRUE(contra.exact_upper);
  EXPECT_DOUBLE_EQ(contra.l1, 0.0);

  ASSERT_SUCCESS(ro.PreCommit());
  db->DeleteAll();
}

TEST(JoinCeTest, FilteredSampleCannotOverrideJoinWithInsertsAfterEmptyAnalyze) {
  const Schema lsc(
      "l", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema rsc("r", {Column("k", ValueType::kInt64)});
  const Schema tsc("t", {Column("k", ValueType::kInt64)});
  auto lst = std::make_shared<TableStatistics>(lsc);
  auto rst = std::make_shared<TableStatistics>(rsc);
  auto tst = std::make_shared<TableStatistics>(tsc);
  const auto keys = plan_detail::MakeUniformIntRangeStats(1, 32, 32, 0);
  lst->Assign(32, {keys, plan_detail::MakeUniformIntRangeStats(0, 1, 32, 0)});
  std::vector<Row> sample;
  for (int64_t i = 1; i <= 32; ++i) {
    sample.emplace_back(Row({Value(i), Value(i % 2)}));
  }
  lst->SetRowSampleForTesting(std::move(sample));
  rst->Assign(0, {ColumnStats::FromRawParts(ValueType::kInt64, 0, 0, 0, {}, {},
                                            {}, {}, 0.0)});
  rst->SetModificationCount(16);
  tst->Assign(32, {keys});
  cascades::RuleContext ctx;
  ctx.tables = {{"l", std::make_shared<Table>(lsc, 1)},
                {"r", std::make_shared<Table>(rsc, 2)},
                {"t", std::make_shared<Table>(tsc, 3)}};
  ctx.statistics = {{"l", lst}, {"r", rst}, {"t", tst}};
  const auto lr = BinaryExpressionExp(
      ColumnValueExp("l.k"), BinaryOperation::kEquals, ColumnValueExp("r.k"));
  const auto lt = BinaryExpressionExp(
      ColumnValueExp("l.k"), BinaryOperation::kEquals, ColumnValueExp("t.k"));
  const auto filter =
      BinaryExpressionExp(ColumnValueExp("l.v"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1})));
  const auto residual = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("l.k"), BinaryOperation::kAdd,
                          ColumnValueExp("r.k")),
      BinaryOperation::kGreaterThan, ColumnValueExp("t.k"));
  const std::vector<std::string> rels{"l", "r", "t"};
  cascades::Memo memo;
  ASSERT_SUCCESS(memo.TryBuild(rels, {{lr, {"l", "r"}},
                                      {lt, {"l", "t"}},
                                      {filter, {"l"}},
                                      {residual, rels}})
                     .GetStatus());
  auto cache = MakeJoinCeCache();
  ASSERT_TRUE(
      PrimeJoinCeCache(*cache, memo, rels, {lr, lt, residual}, ctx, false));

  const auto cached = [&](const std::vector<std::string>& subset) {
    return EvalCachedJoinCeAndLpBound(*cache, memo.RelBits(subset), true, false)
        .ce;
  };
  const auto local = TryEvalCachedOrLocalJoinCeAndLpBound(
      nullptr, memo, {"l", "r"}, {lr}, memo.RelBits({"l", "r"}), true, true,
      false, ctx);
  const auto clean = cached({"l", "t"});

  EXPECT_EQ(local.ce.source, JoinCeSource::kNone);
  EXPECT_EQ(cached({"l", "r"}).source, JoinCeSource::kNone);
  EXPECT_EQ(cached(rels).source, JoinCeSource::kNone);
  // The unaffected subset still gets its sample estimate, without the
  // three-table residual whose r.k is unavailable.
  EXPECT_EQ(clean.source, JoinCeSource::kFactorJoin);
  EXPECT_NEAR(clean.rows, 16.0, 0.01);
}

TEST(JoinCeTest, BuildSnapshotDeduplicatesNonEqsAndDropsConstTrue) {
  const std::string path = "jce_dedup_noneq_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("ra", {Column("k", ValueType::kInt64),
                                           Column("dt", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("rb", {Column("k", ValueType::kInt64),
                                           Column("dt", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "ra", IndexSchema("idx_ra_k", {0}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "rb", IndexSchema("idx_rb_k", {0}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, ra, db->GetTable(ctx, "ra"));
    ASSIGN_OR_ASSERT_FAIL(Table, rb, db->GetTable(ctx, "rb"));
    for (int64_t i = 0; i < 20; ++i) {
      ASSERT_SUCCESS(
          ra.Insert(ctx.txn_, Row({Value(i), Value(i * 2)})).GetStatus());
      ASSERT_SUCCESS(
          rb.Insert(ctx.txn_, Row({Value(i), Value((i * 2) + 1)})).GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "ra"));
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "rb"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ra, ro.GetTable("ra"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, rb, ro.GetTable("rb"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sra,
                        ro.GetStats("ra"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, srb,
                        ro.GetStats("rb"));
  // Strip CS2 so residual non-equi predicates go through
  // EstimateResidualNonEqSelectivity, where duplicates would square sel.
  TableStatistics no_cs2_a = *sra;
  no_cs2_a.SetExtendedStats({});
  const auto sa_ptr = std::make_shared<TableStatistics>(no_cs2_a);

  const Expression eq = BinaryExpressionExp(
      ColumnValueExp("ra.k"), BinaryOperation::kEquals, ColumnValueExp("rb.k"));
  const Expression lt =
      BinaryExpressionExp(ColumnValueExp("ra.dt"), BinaryOperation::kLessThan,
                          ColumnValueExp("rb.dt"));
  const Expression lt_clone =
      BinaryExpressionExp(ColumnValueExp("ra.dt"), BinaryOperation::kLessThan,
                          ColumnValueExp("rb.dt"));
  const Expression ctrue = ConstantValueExp(Value(true));
  const Expression nested =
      BinaryExpressionExp(BinaryExpressionExp(lt, BinaryOperation::kAnd, ctrue),
                          BinaryOperation::kAnd, lt_clone);

  cascades::Memo memo;
  ASSERT_SUCCESS(
      memo.TryBuild({"ra", "rb"}, {{eq, {"ra", "rb"}}, {lt, {"ra", "rb"}}})
          .GetStatus());
  cascades::RuleContext rctx;
  rctx.transaction = &ro;
  rctx.tables = {{"ra", ra}, {"rb", rb}};
  rctx.statistics = {{"ra", sa_ptr}, {"rb", srb}};
  const plan_ir::RelBitSet all_bits = memo.RelBits({"ra", "rb"});

  auto eval_primed = [&](const std::vector<Expression>& conjs) {
    auto cache = MakeJoinCeCache();
    EXPECT_TRUE(
        PrimeJoinCeCache(*cache, memo, {"ra", "rb"}, conjs, rctx, false));
    return EvalCachedJoinCeAndLpBound(*cache, all_bits, true, false);
  };

  const JoinCeOutcome base = eval_primed({eq, lt});
  const JoinCeOutcome duped =
      eval_primed({eq, lt, lt_clone, ctrue, nested, ctrue});
  const JoinCeOutcome local = TryEvalCachedOrLocalJoinCeAndLpBound(
      nullptr, memo, {"ra", "rb"}, {eq, lt, lt_clone, ctrue, nested}, all_bits,
      true, true, false, rctx);

  EXPECT_NE(base.ce.source, JoinCeSource::kNone);
  EXPECT_GT(base.ce.rows, 8.5);
  EXPECT_LT(base.ce.rows, 12.5);
  EXPECT_DOUBLE_EQ(duped.ce.rows, base.ce.rows);
  EXPECT_DOUBLE_EQ(local.ce.rows, base.ce.rows);

  ASSERT_SUCCESS(ro.PreCommit());
  db->DeleteAll();
}

TEST(JoinCeTest, SampledCs2LaplaceSmoothsZeroHitDirectNonEqResidual) {
  const std::string path = "jce_cs2_laplace_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("sa", {Column("k", ValueType::kInt64),
                                           Column("dt", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("sb", {Column("k", ValueType::kInt64),
                                           Column("dt", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "sa", IndexSchema("idx_sa_k", {0}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "sb", IndexSchema("idx_sb_k", {0}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, sa, db->GetTable(ctx, "sa"));
    ASSIGN_OR_ASSERT_FAIL(Table, sb, db->GetTable(ctx, "sb"));
    for (int64_t i = 0; i < 20; ++i) {
      ASSERT_SUCCESS(
          sa.Insert(ctx.txn_, Row({Value(i), Value(i * 2)})).GetStatus());
      ASSERT_SUCCESS(
          sb.Insert(ctx.txn_, Row({Value(i), Value((i * 2) + 1)})).GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "sa"));
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "sb"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, sa, ro.GetTable("sa"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, sb, ro.GetTable("sb"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, ssa,
                        ro.GetStats("sa"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, ssb,
                        ro.GetStats("sb"));
  ASSERT_NE(ssa->ExtendedStats(), nullptr);
  ASSERT_NE(ssb->ExtendedStats(), nullptr);

  auto make_sampled_stats = [&](const TableStatistics& src, uint64_t thresh) {
    TableStatistics copy = src;
    std::vector<ExtendedStatEntry> entries = *src.ExtendedStats();
    size_t patched = 0;
    for (ExtendedStatEntry& e : entries) {
      if (auto* cs2 = std::get_if<Cs2CorrelatedSample>(&e.payload)) {
        cs2->threshold_u64 = thresh;
        for (Cs2SampleRow& row : cs2->rows) {
          const int64_t kv =
              row.values.empty() ? 0 : row.values[0].value.int_value;
          row.key_hash = (kv < 10) ? static_cast<uint64_t>(kv + 1)
                                   : std::numeric_limits<uint64_t>::max();
        }
        ++patched;
      }
    }
    EXPECT_GT(patched, 0U);
    copy.SetExtendedStats(std::move(entries));
    return std::make_shared<TableStatistics>(std::move(copy));
  };

  const Expression eq = BinaryExpressionExp(
      ColumnValueExp(ColumnName("sa", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("sb", "k")));
  const Expression gt = BinaryExpressionExp(
      ColumnValueExp(ColumnName("sa", "dt")), BinaryOperation::kGreaterThan,
      ColumnValueExp(ColumnName("sb", "dt")));
  const Expression lt = BinaryExpressionExp(
      ColumnValueExp(ColumnName("sa", "dt")), BinaryOperation::kLessThan,
      ColumnValueExp(ColumnName("sb", "dt")));

  auto run_ce = [&](const std::shared_ptr<TableStatistics>& sta,
                    const std::shared_ptr<TableStatistics>& stb,
                    const Expression& non_eq) {
    cascades::Memo memo;
    EXPECT_TRUE(memo.TryBuild({"sa", "sb"},
                              {{eq, {"sa", "sb"}}, {non_eq, {"sa", "sb"}}})
                    .HasValue());
    cascades::RuleContext rctx;
    rctx.transaction = &ro;
    rctx.tables = {{"sa", sa}, {"sb", sb}};
    rctx.statistics = {{"sa", sta}, {"sb", stb}};
    return TryEvalCachedOrLocalJoinCeAndLpBound(
        nullptr, memo, {"sa", "sb"}, {eq, non_eq}, memo.RelBits({"sa", "sb"}),
        true, true, false, rctx);
  };

  // Unsampled CS2 (thresh == UINT64_MAX) keeps exact 0.0.
  const JoinCeOutcome exact_zero = run_ce(ssa, ssb, gt);
  EXPECT_EQ(exact_zero.ce.source, JoinCeSource::kCs2);
  EXPECT_DOUBLE_EQ(exact_zero.ce.rows, 0.0);

  // Sampled CS2 (p = 0.25 and p = 0.5) applies 0.5 / direct_eval_w * total_w.
  const uint64_t t_quarter = (uint64_t{1} << 62U) - 1U;
  const auto sa_q = make_sampled_stats(*ssa, t_quarter);
  const auto sb_q = make_sampled_stats(*ssb, t_quarter);
  const JoinCeOutcome sampled_q = run_ce(sa_q, sb_q, gt);
  EXPECT_EQ(sampled_q.ce.source, JoinCeSource::kCs2);
  EXPECT_NEAR(sampled_q.ce.rows, 0.5 / 0.25, 1e-6);

  const uint64_t t_tenth = std::numeric_limits<uint64_t>::max() / 10U;
  const auto sa_t = make_sampled_stats(*ssa, t_tenth);
  const auto sb_t = make_sampled_stats(*ssb, t_tenth);
  const JoinCeOutcome sampled_t = run_ce(sa_t, sb_t, gt);
  EXPECT_EQ(sampled_t.ce.source, JoinCeSource::kCs2);
  EXPECT_NEAR(sampled_t.ce.rows, 0.5 / 0.1, 1e-3);

  // Non-zero passing pairs stay unsmoothed.
  const JoinCeOutcome sampled_pass = run_ce(sa_q, sb_q, lt);
  EXPECT_EQ(sampled_pass.ce.source, JoinCeSource::kCs2);
  EXPECT_NEAR(sampled_pass.ce.rows, 10.0 / 0.25, 1e-6);

  ASSERT_SUCCESS(ro.PreCommit());
  db->DeleteAll();
}

}  // namespace
}  // namespace tinylamb
