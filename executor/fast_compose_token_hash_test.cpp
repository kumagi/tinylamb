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
#include "executor/detail/columnar_join.hpp"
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

TEST(TokenHashJoinTest, SameAndCrossDictDirectTokenHashParityAndSpeed) {
  std::string db_path = "token_hash_test-" + RandomString(12);
  auto db = Database::Create(db_path).MoveValue();
  TransactionContext ctx = db->BeginContext();

  // Build shared dictionary of 256 long-ish strings (32 bytes each).
  auto dict = std::make_shared<LSTableColumnDictionary>();
  dict->active = true;
  dict->value_type = ValueType::kVarChar;
  for (uint32_t d = 0; d < 256U; ++d) {
    dict->entries.push_back("item_category_token_string_" + std::to_string(d) +
                            "_xyz");
  }

  auto make_dict_rel = [&](const std::string& name, size_t nrows,
                           bool share_dict) {
    relational_detail::Relation rel(ctx.execution_runtime());
    rel.schema =
        Schema(name, {Column(ColumnName(name, "k"), ValueType::kVarChar),
                      Column(ColumnName(name, "v"), ValueType::kInt64)});
    auto tbl = std::make_shared<relational_detail::ColumnarTable>();
    relational_detail::ColumnarChunk ch;
    ch.rows = nrows;
    ch.columns.resize(2);

    auto& kcol = ch.columns[0];
    kcol.type = ValueType::kVarChar;
    kcol.is_uniform = true;
    kcol.encoding = relational_detail::ColumnarColumn::Encoding::kDictionary;
    kcol.has_null = true;
    if (share_dict) {
      kcol.dict = dict.get();
      kcol.encoding_owner = dict;
    } else {
      auto d2 = std::make_shared<LSTableColumnDictionary>();
      d2->active = true;
      d2->value_type = ValueType::kVarChar;
      // Reverse order so dict codes differ completely from `dict`!
      for (int d = 255; d >= 0; --d) {
        d2->entries.push_back("item_category_token_string_" +
                              std::to_string(d) + "_xyz");
      }
      kcol.dict = d2.get();
      kcol.encoding_owner = d2;
    }
    kcol.dict_codes.resize(nrows);
    auto& vcol = ch.columns[1];
    vcol.type = ValueType::kInt64;
    vcol.is_uniform = true;
    vcol.encoding = relational_detail::ColumnarColumn::Encoding::kFlat;
    vcol.ints.resize(nrows);
    for (size_t r = 0; r < nrows; ++r) {
      if (r % 53U == 0U) {
        kcol.dict_codes[r] = relational_detail::ColumnarColumn::kNullDictCode;
      } else {
        kcol.dict_codes[r] = static_cast<uint32_t>(r % 256U);
      }
      vcol.ints[r] = static_cast<int64_t>(r);
    }
    tbl->AppendChunk(std::move(ch));
    rel.SetColumnarTable(std::move(tbl), false);
    return rel;
  };

  auto run_join = [&](size_t nb, size_t np, bool same_dict) {
    auto left = make_dict_rel("p", np, true);
    auto right = make_dict_rel("b", nb, same_dict);
    relational_detail::Relation seed(ctx.execution_runtime());
    auto res = relational_detail::TryColumnarHashJoin(
        ctx, left, right, /*flip=*/false, false, false, false, false, {0}, {0},
        {0}, {0}, {}, std::nullopt, nullptr, seed);
    EXPECT_TRUE(res.HasValue());
    EXPECT_TRUE(res.Value().has_value());
    return res.Value()->TotalRows();
  };

  // Parity: same-dictionary and cross-dictionary (reversed codes).
  const size_t same_on = run_join(1024, 4096, true);
  const size_t cross_on = run_join(1024, 4096, false);
  size_t same_off = 0;
  size_t cross_off = 0;
  {
    const ScopedEnvVar disable("TINYLAMB_DISABLE_TOKEN_HASH", "1");
    same_off = run_join(1024, 4096, true);
    cross_off = run_join(1024, 4096, false);
  }
  EXPECT_EQ(same_on, same_off);
  EXPECT_EQ(cross_on, cross_off);
  EXPECT_GT(same_on, 0U);

  // Microbenchmark: realistic TPC-DS-sized dictionary (16,384 distinct 32-byte
  // string keys, e.g., i_item_id / c_customer_id), 16K build x 131K probe.
  auto big_dict = std::make_shared<LSTableColumnDictionary>();
  big_dict->active = true;
  big_dict->value_type = ValueType::kVarChar;
  constexpr uint32_t kBigNd = 16384U;
  big_dict->entries.reserve(kBigNd);
  for (uint32_t d = 0; d < kBigNd; ++d) {
    big_dict->entries.push_back("AAAAAAAABBBBBBBB_" + std::to_string(d) +
                                "_item_id");
  }
  auto make_big_rel = [&](const std::string& name, size_t nrows) {
    relational_detail::Relation rel(ctx.execution_runtime());
    rel.schema =
        Schema(name, {Column(ColumnName(name, "k"), ValueType::kVarChar),
                      Column(ColumnName(name, "v"), ValueType::kInt64)});
    auto tbl = std::make_shared<relational_detail::ColumnarTable>();
    relational_detail::ColumnarChunk ch;
    ch.rows = nrows;
    ch.columns.resize(2);
    auto& kcol = ch.columns[0];
    kcol.type = ValueType::kVarChar;
    kcol.is_uniform = true;
    kcol.encoding = relational_detail::ColumnarColumn::Encoding::kDictionary;
    kcol.has_null = false;
    kcol.dict = big_dict.get();
    kcol.encoding_owner = big_dict;
    kcol.dict_codes.resize(nrows);
    auto& vcol = ch.columns[1];
    vcol.type = ValueType::kInt64;
    vcol.is_uniform = true;
    vcol.encoding = relational_detail::ColumnarColumn::Encoding::kFlat;
    vcol.ints.resize(nrows);
    for (size_t r = 0; r < nrows; ++r) {
      kcol.dict_codes[r] = static_cast<uint32_t>(r % kBigNd);
      vcol.ints[r] = static_cast<int64_t>(r);
    }
    tbl->AppendChunk(std::move(ch));
    rel.SetColumnarTable(std::move(tbl), false);
    return rel;
  };
  auto bench_probe = make_big_rel("p", 131072);
  auto bench_build = make_big_rel("b", 16384);
  auto run_bench = [&]() {
    relational_detail::Relation seed(ctx.execution_runtime());
    auto res = relational_detail::TryColumnarHashJoin(
        ctx, bench_probe, bench_build, /*flip=*/false, false, false, false,
        false, {0}, {0}, {0}, {0}, {}, std::nullopt, nullptr, seed);
    EXPECT_TRUE(res.HasValue());
    EXPECT_TRUE(res.Value().has_value());
    return res.Value()->TotalRows();
  };
  const size_t warm_on = run_bench();
  size_t warm_off = 0;
  {
    const ScopedEnvVar disable("TINYLAMB_DISABLE_TOKEN_HASH", "1");
    warm_off = run_bench();
  }
  EXPECT_EQ(warm_on, warm_off);

  constexpr int kIters = 5;
  auto t0 = std::chrono::steady_clock::now();
  for (int i = 0; i < kIters; ++i) {
    EXPECT_EQ(run_bench(), warm_on);
  }
  auto t1 = std::chrono::steady_clock::now();
  {
    const ScopedEnvVar disable("TINYLAMB_DISABLE_TOKEN_HASH", "1");
    for (int i = 0; i < kIters; ++i) {
      EXPECT_EQ(run_bench(), warm_off);
    }
  }
  auto t2 = std::chrono::steady_clock::now();

  const double on_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count() / kIters;
  const double off_ms =
      std::chrono::duration<double, std::milli>(t2 - t1).count() / kIters;
  std::cout << "[Compressed-Token Direct Hash Microbench 16Kx131K nd=16384] "
            << "TokenHash=" << on_ms << "ms vs StringHash=" << off_ms << "ms ("
            << (off_ms / std::max(0.001, on_ms)) << "x speedup)\n";

  EXPECT_EQ(ctx.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(TokenHashJoinTest, ParallelSameDictBuildAndOutOfRangeCodeSafety) {
  const std::string db_path = "token_hash_par_oob-" + RandomString(12);
  auto db = Database::Create(db_path).MoveValue();
  TransactionContext ctx = db->BeginContext();

  auto shared_dict = std::make_shared<LSTableColumnDictionary>();
  shared_dict->active = true;
  shared_dict->value_type = ValueType::kVarChar;
  constexpr uint32_t kNd = 256U;
  for (uint32_t d = 0; d < kNd; ++d) {
    shared_dict->entries.push_back("shared_token_key_" + std::to_string(d));
  }

  auto make_rel = [&](const std::string& name, size_t nrows,
                      std::shared_ptr<LSTableColumnDictionary> dict_owner,
                      bool has_null_flag, bool inject_oob_codes) {
    relational_detail::Relation rel(ctx.execution_runtime());
    rel.schema =
        Schema(name, {Column(ColumnName(name, "k"), ValueType::kVarChar),
                      Column(ColumnName(name, "v"), ValueType::kInt64)});
    auto tbl = std::make_shared<relational_detail::ColumnarTable>();
    relational_detail::ColumnarChunk ch;
    ch.rows = nrows;
    ch.columns.resize(2);

    auto& kcol = ch.columns[0];
    kcol.type = ValueType::kVarChar;
    kcol.is_uniform = true;
    kcol.encoding = relational_detail::ColumnarColumn::Encoding::kDictionary;
    kcol.has_null = has_null_flag;
    kcol.dict = dict_owner.get();
    kcol.encoding_owner = std::move(dict_owner);
    kcol.dict_codes.resize(nrows);

    auto& vcol = ch.columns[1];
    vcol.type = ValueType::kInt64;
    vcol.is_uniform = true;
    vcol.encoding = relational_detail::ColumnarColumn::Encoding::kFlat;
    vcol.ints.resize(nrows);

    for (size_t r = 0; r < nrows; ++r) {
      if (inject_oob_codes && (r % 97U == 0U)) {
        kcol.dict_codes[r] = kNd + 5U;
      } else if (inject_oob_codes && (r % 101U == 0U)) {
        kcol.dict_codes[r] = relational_detail::ColumnarColumn::kNullDictCode;
      } else {
        kcol.dict_codes[r] = static_cast<uint32_t>(r % kNd);
      }
      vcol.ints[r] = static_cast<int64_t>(r);
    }
    tbl->AppendChunk(std::move(ch));
    rel.SetColumnarTable(std::move(tbl), false);
    return rel;
  };

  auto run_join = [&](relational_detail::Relation& probe,
                      relational_detail::Relation& build) -> size_t {
    relational_detail::Relation seed(ctx.execution_runtime());
    auto res = relational_detail::TryColumnarHashJoin(
        ctx, probe, build, /*flip=*/false, false, false, false, false, {0}, {0},
        {0}, {0}, {}, std::nullopt, nullptr, seed);
    EXPECT_TRUE(res.HasValue());
    EXPECT_TRUE(res.Value().has_value());
    return res.Value()->TotalRows();
  };

  // Large build (>= 16384) exercises parallel sharded token_heads build and
  // verifies out-of-range dict codes are rejected even when has_null == false.
  constexpr size_t kLargeRows = 20000;
  auto probe_same =
      make_rel("p", kLargeRows, shared_dict, /*has_null_flag=*/false,
               /*inject_oob_codes=*/true);
  auto build_same =
      make_rel("b", kLargeRows, shared_dict, /*has_null_flag=*/false,
               /*inject_oob_codes=*/true);

  const size_t par_token_rows = run_join(probe_same, build_same);
  size_t par_str_rows = 0;
  {
    const ScopedEnvVar disable("TINYLAMB_DISABLE_TOKEN_HASH", "1");
    par_str_rows = run_join(probe_same, build_same);
  }

  EXPECT_GT(par_token_rows, 0U);
  EXPECT_EQ(par_token_rows, par_str_rows);

  // Large cross-dictionary join must keep parity with
  // TINYLAMB_DISABLE_TOKEN_HASH.
  auto other_dict = std::make_shared<LSTableColumnDictionary>();
  other_dict->active = true;
  other_dict->value_type = ValueType::kVarChar;
  for (int d = static_cast<int>(kNd) - 1; d >= 0; --d) {
    other_dict->entries.push_back("shared_token_key_" + std::to_string(d));
  }
  auto build_cross =
      make_rel("bc", kLargeRows, other_dict, /*has_null_flag=*/false,
               /*inject_oob_codes=*/true);

  const size_t cross_on_rows = run_join(probe_same, build_cross);
  size_t cross_off_rows = 0;
  {
    const ScopedEnvVar disable("TINYLAMB_DISABLE_TOKEN_HASH", "1");
    cross_off_rows = run_join(probe_same, build_cross);
  }

  EXPECT_GT(cross_on_rows, 0U);
  EXPECT_EQ(cross_on_rows, cross_off_rows);

  EXPECT_EQ(ctx.Abort(), Status::kSuccess);
  db->DeleteAll();
}

}  // namespace
}  // namespace tinylamb
