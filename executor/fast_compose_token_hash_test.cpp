/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <gtest/gtest.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include "common/platform/process.hpp"
#include "common/random_string.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "executor/detail/columnar_table.hpp"
#include "expression/binary_expression.hpp"
#include "expression/bytecode.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/jit.hpp"
#include "query/sql_engine.hpp"
#include "type/column.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

TEST(FastComposeTest, StructuralStencilCacheReusesCompiledNativeCode) {
  Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});

  // Prepare 1024 input rows.
  constexpr size_t kRows = 1024;
  std::vector<int64_t> col_a(kRows);
  std::vector<int64_t> col_b(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    col_a[i] = static_cast<int64_t>(i);
    col_b[i] = static_cast<int64_t>((i * 7U) % 500U);
  }
  const std::array<JitColumnInput, 2> inputs{{
      JitColumnInput{.values = col_a.data(),
                     .nulls = nullptr,
                     .has_nulls = false,
                     .has_bounds = true,
                     .min_value = 0,
                     .max_value = static_cast<int64_t>(kRows - 1)},
      JitColumnInput{.values = col_b.data(),
                     .nulls = nullptr,
                     .has_nulls = false,
                     .has_bounds = true,
                     .min_value = 0,
                     .max_value = 499},
  }};

  // Compile 20 structurally identical predicates `(a >= C1) AND (b < C2)` with
  // 20 completely different constant pairs!
  JitBranchlessProgram::ResetFastComposeStats();
  std::vector<uint8_t> keep(kRows, 0);

  auto t0 = std::chrono::steady_clock::now();
  for (int64_t k = 0; k < 20; ++k) {
    const int64_t c1 = 100 + (k * 25);
    const int64_t c2 = 50 + (k * 15);
    Expression expr = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("t", "a")),
                            BinaryOperation::kGreaterThanEquals,
                            ConstantValueExp(Value(c1))),
        BinaryOperation::kAnd,
        BinaryExpressionExp(ColumnValueExp(ColumnName("t", "b")),
                            BinaryOperation::kLessThan,
                            ConstantValueExp(Value(c2))));
    auto bc = BytecodeCompiler::Compile(expr, schema);
    if (!bc.has_value()) {
      FAIL() << "Predicate compilation failed";
    }
    auto jit = JitBranchlessProgram::Compile(*bc, schema);
    if (!jit.has_value()) {
      FAIL() << "Predicate compilation failed";
    }
    ASSERT_TRUE(jit->Filter(inputs, kRows, keep.data()));

    size_t matched = 0;
    size_t expected = 0;
    for (size_t i = 0; i < kRows; ++i) {
      const bool exp = (col_a[i] >= c1 && col_b[i] < c2);
      ASSERT_EQ(keep[i] != 0, exp) << "k=" << k << " i=" << i;
      matched += (keep[i] != 0) ? 1U : 0U;
      expected += exp ? 1U : 0U;
    }
    EXPECT_EQ(matched, expected);
  }
  auto t1 = std::chrono::steady_clock::now();
  const auto fc_stats = JitBranchlessProgram::GetFastComposeStats();
  EXPECT_GE(fc_stats.stencil_hits, 19U);

  // Compare against FastCompose disabled (each unique constant pair compiles
  // a brand new LLVM module).
  auto t2 = std::chrono::steady_clock::now();
  {
    const ScopedEnvVar disable("TINYLAMB_DISABLE_FAST_COMPOSE", "1");
    for (int64_t k = 0; k < 20; ++k) {
      const int64_t c1 = 100 + (k * 25);
      const int64_t c2 = 50 + (k * 15);
      Expression expr = BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp(ColumnName("t", "a")),
                              BinaryOperation::kGreaterThanEquals,
                              ConstantValueExp(Value(c1))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(ColumnValueExp(ColumnName("t", "b")),
                              BinaryOperation::kLessThan,
                              ConstantValueExp(Value(c2))));
      auto bc = BytecodeCompiler::Compile(expr, schema);
      if (!bc.has_value()) {
        FAIL() << "Predicate compilation failed";
      }
      auto jit = JitBranchlessProgram::Compile(*bc, schema);
      if (!jit.has_value()) {
        FAIL() << "Predicate compilation failed";
      }
    }
  }
  auto t3 = std::chrono::steady_clock::now();
  const double fc_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count();
  const double off_ms =
      std::chrono::duration<double, std::milli>(t3 - t2).count();
  std::cout << "[FastCompose Microbench 20 distinct-constant JIT compiles] "
            << "FastCompose=" << fc_ms << "ms vs Cold LLVM=" << off_ms << "ms ("
            << (off_ms / std::max(0.001, fc_ms))
            << "x speedup, hits=" << fc_stats.stencil_hits
            << " misses=" << fc_stats.stencil_misses << ")\n";
}

}  // namespace
}  // namespace tinylamb
