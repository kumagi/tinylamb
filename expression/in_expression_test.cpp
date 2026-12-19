/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/in_expression.hpp"

#include <chrono>
#include <cstdint>
#include <iostream>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "common/platform/process.hpp"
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
  // Sparse hash with NULL (span > 65535)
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

}  // namespace
}  // namespace tinylamb
