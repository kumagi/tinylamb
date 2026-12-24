/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/in_expression.hpp"

#include <chrono>
#include <cstdint>
#include <iostream>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/query_grant.hpp"
#include "common/scope_exit.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "gtest/gtest.h"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

TEST(FastInExpressionTest, MaterializedIntegersKeepNullAndDomainRules) {
  std::vector<Value> values{Value(-5), Value(1), Value(1), Value()};
  auto dense = CompiledInConstantSet::CompileIntegers(values);
  values.emplace_back(std::numeric_limits<int64_t>::max());
  auto sparse = CompiledInConstantSet::CompileIntegers(values);

  for (const auto& set : {dense, sparse}) {
    ASSERT_NE(set, nullptr);
    EXPECT_EQ(set->Probe(Value(-5)), Value(true));
    EXPECT_EQ(set->Probe(Value(2)), Value());
    EXPECT_EQ(set->Probe(Value()), Value());
    EXPECT_FALSE(set->Probe(Value(1).WithUnsigned()).has_value());
  }
  EXPECT_EQ(sparse->Probe(values.back()), Value(true));
  values.emplace_back(1.0);
  EXPECT_FALSE(CompiledInConstantSet::CompileIntegers(values));
}

TEST(FastInExpressionTest, DenseSubqueryIndexFitsReclaimedGrant) {
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(4U << 20);
  const ScopeExit reset([&] { budget.ResetForTest(0); });
  QueryMemoryCoordinator coord(&budget);
  auto acquired = coord.AcquireGrant(2U << 20, 512U << 10, 50);
  ASSERT_TRUE(acquired.HasValue());
  auto grant = acquired.MoveValue();
  std::vector<Value> values;
  for (int64_t i = -65536; i < 65536; ++i)
    if (i != 3) values.emplace_back(i);
  values.emplace_back();
  values.emplace_back(-1);
  const std::vector<Value> sparse{Value(-1), Value(1), Value(3),
                                  Value(INT64_MAX)};
  auto hash = CompiledInConstantSet::CompileIntegers(sparse, &grant);
  ASSERT_TRUE(hash);
  EXPECT_EQ(hash->kind, CompiledInConstantSet::Kind::kIntHash);
  EXPECT_GE(grant.UsedBytes(), hash->EstimatedBytes());
  hash.reset();
  ASSERT_EQ(grant.UsedBytes(), 0U);
  // Hold resident bytes so MB-1 Phase 0 cannot satisfy pressure by trimming
  // idle credit alone and Phase 1 flags SpillRequested(); retain >64 KiB so
  // ReleaseUnusedGrantForReclaim(64 KiB) below still reclaims unused slack.
  constexpr size_t kPinnedResident = 256U << 10;
  ASSERT_TRUE(grant.TryConsume(kPinnedResident));
  Status oom;
  ASSERT_FALSE(budget.TryReserveWithReclaim(
      MemoryPoolKind::kQuery,
      budget.EffectivePoolMaxBytes(MemoryPoolKind::kQuery), &oom));
  ASSERT_TRUE(grant.SpillRequested());
  grant.ReleaseConsumed(kPinnedResident);
  ASSERT_EQ(grant.UsedBytes(), 0U);
  ASSERT_TRUE(grant.SpillRequested());
  ASSERT_FALSE(CompiledInConstantSet::CompileIntegers(sparse, &grant));
  ASSERT_EQ(grant.UsedBytes(), 0U);
  ASSERT_TRUE(grant.SpillRequested());
  auto compact = CompiledInConstantSet::CompileIntegers(values, &grant);
  ASSERT_TRUE(compact);
  EXPECT_EQ(compact->kind, CompiledInConstantSet::Kind::kIntBitset);
  compact.reset();
  ASSERT_GT(grant.ReleaseUnusedGrantForReclaim(64U << 10), 0U);
  ASSERT_GE(grant.GrantedBytes(), 64U << 10);
  const size_t occupied = grant.GrantedBytes() - 4096;
  ASSERT_TRUE(grant.TryConsume(occupied));
  EXPECT_FALSE(CompiledInConstantSet::CompileIntegers(values, &grant));
  EXPECT_EQ(grant.UsedBytes(), occupied);
  grant.ReleaseConsumed(occupied);

  auto index = CompiledInConstantSet::CompileIntegers(values, &grant);

  ASSERT_TRUE(index);
  EXPECT_EQ(index->kind, CompiledInConstantSet::Kind::kIntBitset);
  EXPECT_EQ(index->bitset.size() * sizeof(uint64_t), 16U << 10);
  EXPECT_TRUE(index->ValidForSize(values.size()));
  EXPECT_EQ(index->Probe(Value(-65536)), Value(true));
  EXPECT_EQ(index->Probe(Value(65535)), Value(true));
  EXPECT_EQ(index->Probe(Value(3)), Value());
  EXPECT_EQ(index->Probe(Value(INT64_MAX)), Value());
  const auto held = grant.UsedBytes();
  EXPECT_GE(held, index->EstimatedBytes());
  EXPECT_LT(held, 17U << 10);
  auto reader = index;
  index.reset();
  EXPECT_EQ(grant.UsedBytes(), held);
  reader.reset();
  EXPECT_EQ(grant.UsedBytes(), 0U);
}

TEST(FastInExpressionTest, DenseDomainLimitAndInvalidKeysUseNoScratchGrant) {
  using Kind = CompiledInConstantSet::Kind;
  QueryMemoryGrant grant;
  std::vector<Value> values;
  for (int64_t i = 0; i < 8192; ++i) values.emplace_back(INT64_MIN + 64 * i);
  values.emplace_back(INT64_MIN + 524287);

  auto index = CompiledInConstantSet::CompileIntegers(values, &grant);

  ASSERT_TRUE(index);
  EXPECT_EQ(index->kind, Kind::kIntBitset);
  EXPECT_EQ(index->bitset.size() * sizeof(uint64_t), 64U << 10);
  EXPECT_EQ(index->Probe(Value(INT64_MIN)), Value(true));
  EXPECT_EQ(index->Probe(values.back()), Value(true));
  EXPECT_EQ(index->Probe(Value(INT64_MIN + 1)), Value(false));
  index.reset();
  values.emplace_back(INT64_MIN + 524288);
  index = CompiledInConstantSet::CompileIntegers(values, &grant);
  ASSERT_TRUE(index);
  EXPECT_EQ(index->kind, Kind::kIntHash);
  EXPECT_EQ(index->Probe(values.back()), Value(true));
  index.reset();
  values.emplace_back(Value(1).WithUnsigned());
  EXPECT_FALSE(CompiledInConstantSet::CompileIntegers(values, &grant));
  EXPECT_EQ(grant.UsedBytes(), 0U);
}

TEST(FastInExpressionTest, ShortListsBindOnlyHomogeneousConstants) {
  const auto x = ColumnValueExp("x");
  const auto one = ConstantValueExp(Value(1));
  const auto other = ConstantValueExp(Value(INT64_MIN));
  const auto missing = ConstantValueExp(Value());

  const InExpression dense(x, {one});
  const InExpression sparse(x, {other, one, missing});
  const InExpression text(x, {ConstantValueExp(Value("a")), missing});

  ASSERT_TRUE(dense.CompiledSetPtr());
  EXPECT_EQ(dense.CompiledSetPtr()->Probe(Value(1)), Value(true));
  EXPECT_EQ(dense.CompiledSetPtr()->Probe(Value(0)), Value(false));
  ASSERT_TRUE(sparse.CompiledSetPtr());
  EXPECT_EQ(sparse.CompiledSetPtr()->Probe(Value(INT64_MIN)), Value(true));
  EXPECT_EQ(sparse.CompiledSetPtr()->Probe(Value(2)), Value());
  ASSERT_TRUE(text.CompiledSetPtr());
  EXPECT_EQ(text.CompiledSetPtr()->Probe(Value("a")), Value(true));
  EXPECT_EQ(text.CompiledSetPtr()->Probe(Value("b")), Value());
  EXPECT_FALSE(InExpression(x, {}).CompiledSetPtr());
  EXPECT_FALSE(InExpression(x, {one, x}).CompiledSetPtr());
  EXPECT_FALSE(
      InExpression(x, {one, ConstantValueExp(Value(1.5))}).CompiledSetPtr());
  EXPECT_FALSE(CompiledInConstantSet::CompileIntegers(
      std::vector<Value>{Value(1), Value(2), Value(3)}));
}

TEST(FastInExpressionTest, TimestampTextUsesInstantEquality) {
  const Schema str_schema("t", {Column("s", ValueType::kVarChar)});
  InExpression str_in(ColumnValueExp("s"),
                      {ConstantValueExp(Value("a")), ConstantValueExp(Value()),
                       ConstantValueExp(Value("2020-01-01T01:00:00+01:00")),
                       ConstantValueExp(Value("b"))});

  const auto diff_spelling =
      str_in.TryEvaluate(Row({Value("2020-01-01T00:00:00Z")}), str_schema);
  const auto exact_hit =
      str_in.TryEvaluate(Row({Value("2020-01-01T01:00:00+01:00")}), str_schema);

  ASSERT_TRUE(diff_spelling.HasValue());
  EXPECT_TRUE(diff_spelling.Value().IsNull());
  ASSERT_TRUE(exact_hit.HasValue());
  EXPECT_EQ(exact_hit.Value(), Value(true));
  EXPECT_TRUE(str_in.CompiledSetPtr());

  const Schema ts_schema("t", {Column("ts", ValueType::kTimestamp)});
  InExpression ts_in(ColumnValueExp("ts"),
                     {ConstantValueExp(Value("2020-01-01T01:00:00+01:00")),
                      ConstantValueExp(Value()),
                      ConstantValueExp(Value("2020-01-03T00:00:00Z")),
                      ConstantValueExp(Value("2020-01-04T00:00:00Z"))});
  const Value ts_2020 = Value::Timestamp(
      {.seconds = ParseDateDays("2020-01-01") * kSecondsPerDay});
  const Value ts_2020_02 = Value::Timestamp(
      {.seconds = ParseDateDays("2020-01-02") * kSecondsPerDay});

  const auto ts_hit = ts_in.TryEvaluate(Row({ts_2020}), ts_schema);
  const auto ts_miss = ts_in.TryEvaluate(Row({ts_2020_02}), ts_schema);

  ASSERT_TRUE(ts_hit.HasValue());
  EXPECT_EQ(ts_hit.Value(), Value(true));
  ASSERT_TRUE(ts_miss.HasValue());
  EXPECT_TRUE(ts_miss.Value().IsNull());
}

TEST(FastInExpressionTest, ExactThreeValuedSemanticsParity) {
  const Schema schema("t", {Column(ColumnName("t", "k"), ValueType::kInt64),
                            Column(ColumnName("t", "s"), ValueType::kVarChar)});

  auto make_int_list = [](const std::vector<Value>& vals) {
    std::vector<Expression> list;
    list.reserve(vals.size());
    for (const Value& v : vals) {
      list.push_back(ConstantValueExp(v));
    }
    return list;
  };

  // Dense bitset with NULL
  auto dense_in = std::make_shared<InExpression>(
      ColumnValueExp(ColumnName("t", "k")),
      make_int_list({Value(10), Value(20), Value(), Value(30), Value(40)}));
  // Sparse hash with NULL beyond the dense bitset limit
  auto sparse_in = std::make_shared<InExpression>(
      ColumnValueExp(ColumnName("t", "k")),
      make_int_list(
          {Value(-1000000), Value(0), Value(), Value(500000), Value(2000000)}));
  // String set with NULL
  auto str_in = std::make_shared<InExpression>(
      ColumnValueExp(ColumnName("t", "s")),
      make_int_list({Value("alpha"), Value("beta"), Value(), Value("gamma"),
                     Value("delta")}));

  auto check_parity = [&](const InExpression& expr, const Row& row) {
    InExpression::SetFastInDisabledForTest(true);
    const StatusOr<Value> slow = expr.TryEvaluate(row, schema);
    InExpression::SetFastInDisabledForTest(false);
    const StatusOr<Value> fast = expr.TryEvaluate(row, schema);
    ASSERT_EQ(slow.HasValue(), fast.HasValue());
    if (slow.HasValue()) {
      EXPECT_EQ(slow.Value().IsNull(), fast.Value().IsNull());
      if (!slow.Value().IsNull()) {
        EXPECT_EQ(slow.Value(), fast.Value());
      }
    }
  };

  for (const Value& probe : {Value(10), Value(25), Value(-1000000),
                             Value(9999999), Value(), Value(10.0)}) {
    check_parity(*dense_in, Row({probe, Value("alpha")}));
    check_parity(*sparse_in, Row({probe, Value("alpha")}));
  }
  for (const Value& probe :
       {Value("alpha"), Value("missing"), Value(), Value("DELTA")}) {
    check_parity(*str_in, Row({Value(10), probe}));
  }

  // Short-circuit preservation: -1 IN (-1, 1/0) must stay TRUE (non-constant
  // list bypasses compiled set).
  std::vector<Expression> sc_list = {
      ConstantValueExp(Value(-1)),
      BinaryExpressionExp(ConstantValueExp(Value(1)), BinaryOperation::kDivide,
                          ConstantValueExp(Value(0))),
      ConstantValueExp(Value(2)),
      ConstantValueExp(Value(3)),
  };
  InExpression sc_expr(ColumnValueExp(ColumnName("t", "k")),
                       std::move(sc_list));
  const StatusOr<Value> sc_res =
      sc_expr.TryEvaluate(Row({Value(-1), Value("")}), schema);
  ASSERT_TRUE(sc_res.HasValue());
  EXPECT_TRUE(sc_res.Value().Truthy());
}

TEST(FastInExpressionTest, MicrobenchmarkDenseBitsetAndSparseHashVsLinear) {
  const Schema schema("t", {Column(ColumnName("t", "k"), ValueType::kInt64),
                            Column(ColumnName("t", "s"), ValueType::kVarChar)});

  constexpr size_t kRows = 100'000;
  constexpr size_t kListSize = 128;

  // Build dense integer IN list (128 values in [0, 4096]).
  std::vector<Expression> dense_list;
  dense_list.reserve(kListSize);
  for (size_t i = 0; i < kListSize; ++i) {
    dense_list.push_back(ConstantValueExp(Value(static_cast<int64_t>(i * 32))));
  }
  InExpression dense_expr(ColumnValueExp(ColumnName("t", "k")),
                          std::move(dense_list));

  // Build sparse integer IN list (128 values spread across 10^9).
  std::vector<Expression> sparse_list;
  sparse_list.reserve(kListSize);
  for (size_t i = 0; i < kListSize; ++i) {
    sparse_list.push_back(
        ConstantValueExp(Value(static_cast<int64_t>(i * 10'000'000LL))));
  }
  InExpression sparse_expr(ColumnValueExp(ColumnName("t", "k")),
                           std::move(sparse_list));

  std::vector<Row> rows;
  rows.reserve(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    rows.emplace_back(std::vector<Value>{
        Value(static_cast<int64_t>((i * 131U) % 5000U)), Value("x")});
  }

  auto bench = [&](const InExpression& expr, bool disable_fast,
                   size_t* hits_out) -> double {
    InExpression::SetFastInDisabledForTest(disable_fast);
    size_t hits = 0;
    const auto t0 = std::chrono::steady_clock::now();
    for (const Row& r : rows) {
      const StatusOr<Value> v = expr.TryEvaluate(r, schema);
      if (v.HasValue() && v.Value().Truthy()) {
        ++hits;
      }
    }
    const auto t1 = std::chrono::steady_clock::now();
    *hits_out = hits;
    return std::chrono::duration<double, std::milli>(t1 - t0).count();
  };

  size_t dense_slow_hits = 0;
  size_t dense_fast_hits = 0;
  const double dense_slow_ms = bench(dense_expr, true, &dense_slow_hits);
  const double dense_fast_ms = bench(dense_expr, false, &dense_fast_hits);
  EXPECT_EQ(dense_slow_hits, dense_fast_hits);

  size_t sparse_slow_hits = 0;
  size_t sparse_fast_hits = 0;
  const double sparse_slow_ms = bench(sparse_expr, true, &sparse_slow_hits);
  const double sparse_fast_ms = bench(sparse_expr, false, &sparse_fast_hits);
  EXPECT_EQ(sparse_slow_hits, sparse_fast_hits);

  InExpression::SetFastInDisabledForTest(false);

  std::cout << "[CIDR'26 IN Microbench 100k rows x 128 items]\n"
            << "  dense_bitset: linear=" << dense_slow_ms
            << " ms, fast=" << dense_fast_ms
            << " ms, speedup=" << (dense_slow_ms / dense_fast_ms) << "x\n"
            << "  sparse_hash:  linear=" << sparse_slow_ms
            << " ms, fast=" << sparse_fast_ms
            << " ms, speedup=" << (sparse_slow_ms / sparse_fast_ms) << "x\n";
}

TEST(FastInExpressionTest, EnvToggleAndSparseBitsetDensityGuard) {
  const Schema schema("t", {Column(ColumnName("t", "k"), ValueType::kInt64)});

  platform::SetEnv("TINYLAMB_DISABLE_FAST_IN", "false");
  EXPECT_FALSE(InExpression::FastInDisabled());

  platform::SetEnv("TINYLAMB_DISABLE_FAST_IN", "0");
  EXPECT_FALSE(InExpression::FastInDisabled());

  platform::SetEnv("TINYLAMB_DISABLE_FAST_IN", "1");
  EXPECT_TRUE(InExpression::FastInDisabled());

  platform::UnsetEnv("TINYLAMB_DISABLE_FAST_IN");
  EXPECT_FALSE(InExpression::FastInDisabled());

  std::vector<Expression> sparse_within_64k;
  sparse_within_64k.push_back(ConstantValueExp(Value(int64_t{0})));
  sparse_within_64k.push_back(ConstantValueExp(Value(int64_t{10000})));
  sparse_within_64k.push_back(ConstantValueExp(Value(int64_t{20000})));
  sparse_within_64k.push_back(ConstantValueExp(Value(int64_t{65535})));
  InExpression sparse_expr(ColumnValueExp(ColumnName("t", "k")),
                           std::move(sparse_within_64k));
  ASSERT_NE(sparse_expr.CompiledSetPtr(), nullptr);
  EXPECT_EQ(sparse_expr.CompiledSetPtr()->kind,
            CompiledInConstantSet::Kind::kIntHash);
  EXPECT_EQ(sparse_expr.List().size(), 4U);

  std::vector<Expression> extremes;
  extremes.push_back(
      ConstantValueExp(Value(std::numeric_limits<int64_t>::min())));
  extremes.push_back(ConstantValueExp(Value(int64_t{-1})));
  extremes.push_back(ConstantValueExp(Value(int64_t{0})));
  extremes.push_back(
      ConstantValueExp(Value(std::numeric_limits<int64_t>::max())));
  InExpression extreme_expr(ColumnValueExp(ColumnName("t", "k")),
                            std::move(extremes));
  ASSERT_NE(extreme_expr.CompiledSetPtr(), nullptr);
  EXPECT_EQ(extreme_expr.CompiledSetPtr()->kind,
            CompiledInConstantSet::Kind::kIntHash);

  const Row min_row(
      std::vector<Value>{Value(std::numeric_limits<int64_t>::min())});
  const Row miss_row(std::vector<Value>{Value(int64_t{42})});
  EXPECT_EQ(extreme_expr.TryEvaluate(min_row, schema).Value(), Value(true));
  EXPECT_EQ(extreme_expr.TryEvaluate(miss_row, schema).Value(), Value(false));
}

TEST(FastInExpressionTest, NativeTimeUsesCompiledIntSet) {
  const Schema schema("t", {Column(ColumnName("t", "tm"), ValueType::kTime)});
  const Value t1 = Value::TimeFromNanos(0);
  const Value t2 = Value::TimeFromNanos(3600LL * kNanosPerSecond);
  const Value t3 = Value::TimeFromNanos(kTimeMaxNanos);
  const Value t_miss = Value::TimeFromNanos(60LL * kNanosPerSecond);
  InExpression in(ColumnValueExp(ColumnName("t", "tm")),
                  {ConstantValueExp(t1), ConstantValueExp(t2),
                   ConstantValueExp(Value()), ConstantValueExp(t3)});

  ASSERT_NE(in.CompiledSetPtr(), nullptr);
  EXPECT_EQ(in.CompiledSetPtr()->domain_type, ValueType::kTime);
  EXPECT_EQ(in.TryEvaluate(Row({t1}), schema).Value(), Value(true));
  EXPECT_EQ(in.TryEvaluate(Row({t3}), schema).Value(), Value(true));
  EXPECT_TRUE(in.TryEvaluate(Row({t_miss}), schema).Value().IsNull());
  EXPECT_TRUE(in.TryEvaluate(Row({Value()}), schema).Value().IsNull());
  EXPECT_FALSE(in.CompiledSetPtr()->Probe(Value(int64_t{0})).has_value());
  EXPECT_FALSE(in.CompiledSetPtr()
                   ->LinearFallbackForIntSet(Value(int64_t{0}))
                   .HasValue());
}

}  // namespace
}  // namespace tinylamb
